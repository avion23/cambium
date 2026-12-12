"""One usage interpretation and one provider SSE/tool-argument decoding path."""

from __future__ import annotations

import io
import json
from collections.abc import Mapping
from dataclasses import replace
from types import MappingProxyType
from typing import Any

import pytest

from cambium.branch_state import inspect_state
from cambium.diffundo_errors import ProviderError
from cambium.diffundo_types import (
    MAX_PROVIDER_RESPONSE_BYTES,
    ProviderConfig,
    ProviderTier,
    cached_tokens,
    estimate_cost,
    provider_cache_hit,
    tool_call_arguments,
)
from cambium.diffundo_wire import parse_codex_sse, read_provider_sse
from cambium.lm import _CambiumLMMixin
from cambium.stats import (
    reported_cached,
    reported_input,
    reported_output,
    reported_total,
    usage_breakdown_from_events,
    valid_usage_count,
)
from cambium.worker_actions import (
    usage_budget_charge,
    usage_cached_tokens,
    usage_completion_tokens,
    usage_prompt_tokens,
    usage_total,
)


@pytest.mark.parametrize(
    ("usage", "expected"),
    [
        (None, (None, None, None, None)),
        ({}, (None, None, None, None)),
        ({"total_tokens": 9}, (None, None, None, 9)),
        ({"input_tokens": 10, "output_tokens": 2}, (10, 2, None, 12)),
        ({"input_tokens": 10, "output_tokens": 2, "total_tokens": 0}, (10, 2, None, 0)),
        ({"input_tokens": 0, "output_tokens": 0, "cached_tokens": 0}, (0, 0, 0, 0)),
        (
            {
                "input_tokens": 10,
                "prompt_tokens": 99,
                "output_tokens": 2,
                "completion_tokens": 88,
                "cached_input_tokens": 4,
                "cached_tokens": 9,
            },
            (10, 2, 4, 12),
        ),
        (
            {
                "prompt_tokens": 10,
                "completion_tokens": 2,
                "prompt_tokens_details": {"cached_tokens": 0},
                "input_tokens_details": {"cached_tokens": 3},
                "cache_read_input_tokens": 4,
                "cached_input_tokens": 5,
                "cached_tokens": 6,
            },
            (10, 2, 0, 12),
        ),
        (
            {"input_tokens": 0, "prompt_tokens": 99, "output_tokens": 0, "completion_tokens": 88},
            (0, 0, None, 0),
        ),
        (
            {
                "input_tokens": 10,
                "output_tokens": 2,
                "prompt_tokens_details": None,
                "input_tokens_details": {"cached_tokens": None},
                "cache_read_input_tokens": 0,
                "cached_tokens": 6,
            },
            (10, 2, 0, 12),
        ),
        (
            {
                "input_tokens": 10.9,
                "output_tokens": 2.9,
                "input_tokens_details": {"cached_tokens": 3.9},
            },
            (10, 2, 3, 12),
        ),
    ],
)
def test_usage_consumers_agree(
    usage: dict[str, Any] | None, expected: tuple[int | None, ...]
) -> None:
    prompt, completion, cached, total = expected
    assert reported_input(usage) == usage_prompt_tokens(usage) == prompt
    assert reported_output(usage) == usage_completion_tokens(usage) == completion
    assert reported_cached(usage) == cached_tokens(usage) == usage_cached_tokens(usage) == cached
    assert provider_cache_hit(usage) == (None if cached is None else cached > 0)
    assert usage_total(usage) == total
    _assert_projection(usage, tuple(value or 0 for value in expected))


def _assert_projection(usage: dict[str, Any] | None, expected: tuple[int, ...]) -> None:
    events = [{"seq": 1, "kind": "usage_event", "task_id": "root", "payload": {"usage": usage}}]
    branch = inspect_state(events).usage
    breakdown = usage_breakdown_from_events(events)
    assert breakdown is not None
    for result in (branch, breakdown.total):
        assert (
            result.input_tokens,
            result.output_tokens,
            result.cached_tokens,
            result.total_tokens,
        ) == expected


@pytest.mark.parametrize(
    "invalid", [None, "10", True, False, -1, -0.5, float("nan"), float("inf"), -float("inf")]
)
def test_invalid_counts_preserve_projection_fallbacks_but_fail_closed_for_budgets(
    invalid: Any, provider: ProviderConfig
) -> None:
    assert not valid_usage_count(invalid)
    usage = {
        "input_tokens": invalid,
        "prompt_tokens": 10,
        "output_tokens": invalid,
        "completion_tokens": 2,
        "total_tokens": invalid,
        "prompt_tokens_details": {"cached_tokens": invalid},
        "input_tokens_details": {"cached_tokens": invalid},
        "cache_read_input_tokens": invalid,
        "cached_input_tokens": invalid,
        "cached_tokens": 0,
    }
    assert reported_input(usage) == usage_prompt_tokens(usage) == 10
    assert reported_output(usage) == usage_completion_tokens(usage) == 2
    assert reported_total(usage) is None
    assert reported_cached(usage) == cached_tokens(usage) == usage_cached_tokens(usage) == 0
    _assert_projection(usage, (10, 2, 0, 12))
    assert usage_total(usage) is None
    assert usage_budget_charge(usage, 0) == (0, 0)
    if invalid is not None:
        with pytest.raises(ValueError):
            estimate_cost(provider, usage)
    for key in ("cached_tokens", "cache_read_input_tokens", "cached_input_tokens"):
        cache_only = {key: invalid}
        assert (
            reported_cached(cache_only)
            is cached_tokens(cache_only)
            is usage_cached_tokens(cache_only)
            is None
        )
        assert provider_cache_hit(cache_only) is None
        _assert_projection(cache_only, (0, 0, 0, 0))


@pytest.mark.parametrize("usage", [{"input_tokens": 10}, {"output_tokens": 10}])
def test_partial_usage_can_be_displayed_but_cannot_be_charged(usage: dict[str, Any]) -> None:
    assert usage_total(usage) is None
    assert reported_total(usage) is None
    _assert_projection(usage, (usage.get("input_tokens", 0), usage.get("output_tokens", 0), 0, 10))


def test_tariff_and_marginal_budget_remain_distinct(provider: ProviderConfig) -> None:
    provider = replace(provider, price_per_1m_in=2, price_per_1m_cached_in=0.5, price_per_1m_out=8)
    usage = {
        "input_tokens": 10,
        "prompt_tokens": 99,
        "output_tokens": 2,
        "completion_tokens": 88,
        "prompt_tokens_details": {"cached_tokens": 3},
        "input_tokens_details": {"cached_tokens": 4},
        "cached_tokens": 5,
    }
    assert usage_budget_charge(usage, previous_prompt_tokens=5) == (9, 10)
    assert estimate_cost(provider, usage) == pytest.approx((7 * 2 + 3 * 0.5 + 2 * 8) / 1_000_000)
    # Tariff arithmetic preserves provider fractions; discrete token projections truncate.
    assert estimate_cost(provider, {"input_tokens": 0.5}) == pytest.approx(0.000001)
    assert valid_usage_count(0.5)
    assert reported_input({"input_tokens": 0.5}) == 0


@pytest.fixture
def provider() -> ProviderConfig:
    return ProviderConfig(
        name="test",
        tier=ProviderTier.FAST,
        base_url="https://example.invalid",
        api_key_env="UNUSED",
    )


@pytest.mark.parametrize("bad", ["not-json", "[]", "null", "42"])
def test_codex_sse_rejects_the_same_invalid_events_as_production(
    provider: ProviderConfig, bad: str
) -> None:
    stream = f'data: {bad}\n\ndata: {{"type":"response.completed"}}\n\n'
    with pytest.raises(ProviderError, match="invalid event data"):
        read_provider_sse(io.BytesIO(stream.encode()), provider.name)
    with pytest.raises(ProviderError, match="invalid event data"):
        parse_codex_sse(provider, stream, "unused")


def test_codex_sse_rejects_data_after_done(provider: ProviderConfig) -> None:
    stream = 'data: [DONE]\n\ndata: {"type":"response.completed"}\n\n'
    with pytest.raises(ProviderError, match=r"data after terminal \[DONE\]"):
        parse_codex_sse(provider, stream, "unused")


@pytest.mark.parametrize("arguments", [None, "", " \t\n"])
def test_lm_empty_arguments_remain_value_errors(arguments: Any) -> None:
    with pytest.raises(ValueError, match="no arguments object"):
        _CambiumLMMixin._tool_call_part(
            {"name": "read_batch", "arguments": arguments}, provider="test"
        )


@pytest.mark.parametrize(
    "arguments", ["{", "[]", "null", [], 4, True, pytest.param("[" * 10_000, id="deep-json")]
)
def test_lm_malformed_arguments_remain_provider_errors(arguments: Any) -> None:
    with pytest.raises(ProviderError, match="malformed tool call arguments"):
        _CambiumLMMixin._tool_call_part(
            {"name": "read_batch", "arguments": arguments}, provider="test"
        )


def test_codex_sse_enforces_production_size_limit(provider: ProviderConfig) -> None:
    with pytest.raises(ProviderError, match="byte limit"):
        parse_codex_sse(provider, ":" + "x" * MAX_PROVIDER_RESPONSE_BYTES, "unused")


@pytest.mark.parametrize("separator", ["\n", "\r\n"])
def test_codex_sse_preserves_framing_and_final_unterminated_line(
    provider: ProviderConfig, separator: str
) -> None:
    event = {
        "type": "response.completed",
        "response": {
            "output": [
                {"type": "message", "content": [{"type": "output_text", "text": "café\u2028next"}]}
            ]
        },
    }
    stream = separator.join(
        [
            ": comment",
            "event: response.completed",
            "data:",
            "data: " + json.dumps(event, ensure_ascii=False),
        ]
    )
    payload, text, error = parse_codex_sse(provider, stream, "unused")
    assert payload == event
    assert text == "café\u2028next"
    assert error is None


def test_codex_sse_missing_completion_remains_an_error(provider: ProviderConfig) -> None:
    payload, text, error = parse_codex_sse(provider, "data: [DONE]\n", "unused")
    assert (payload, text) == ({}, "")
    assert error is not None
    assert "no response.completed event" in str(error)


@pytest.mark.parametrize("arguments", [{}, '{"paths":["a"]}', MappingProxyType({"paths": ["a"]})])
@pytest.mark.parametrize("nested", [False, True])
def test_lm_uses_shared_object_parser(arguments: Any, nested: bool) -> None:
    function = {"name": "read_batch", "arguments": arguments}
    call: Mapping[str, Any] = MappingProxyType({"function": function} if nested else function)
    expected = tool_call_arguments(call)
    part = _CambiumLMMixin._tool_call_part(call, provider="test")
    assert part["args"] == expected
    assert part["name"] == "read_batch"


def test_lm_nested_empty_arguments_do_not_fall_back_to_top_level() -> None:
    with pytest.raises(ValueError, match="no arguments object"):
        _CambiumLMMixin._tool_call_part(
            {"function": {"name": "read_batch", "arguments": None}, "arguments": {}},
            provider="test",
        )
