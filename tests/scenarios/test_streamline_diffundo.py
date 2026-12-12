"""Targeted regression tests for Slice C (Diffundo, Providers, OAuth, Routing & Tools)."""

from __future__ import annotations

import asyncio
import http.client
import json
import time
import urllib.error
import urllib.request
from dataclasses import replace
from pathlib import Path
from types import MappingProxyType
from typing import Any

import pytest

from cambium import checkpoints, diffundo_errors, diffundo_wire, oauth, provider_config
from cambium.diffundo import (
    CallAdmissionDeadlineExceeded,
    Diffundo,
    NoRedirectHandler,
    ProviderConfig,
    ProviderError,
    ProviderOutcome,
    ProviderTier,
)
from cambium.diffundo_runtime import CascadeState, PauseTracker, quota_tokens_used
from cambium.diffundo_wire import RawResponse, chat_stream_progress
from cambium.provider_config import (
    AuthMode,
    Protocol,
    build_fail_closed_opener,
    load_providers,
    normalize_protocol_reasoning_effort,
    validate_transport_url,
)
from cambium.routing import (
    LaneState,
    ProviderDebt,
    RoutingRequest,
    resolve_assignment,
    select_lane,
)
from cambium.schemas import INSPECTION_GIT_OPS, exposed_tool_schemas
from cambium.tools import _WindowScanState, is_parallel_shell_command


def _provider(name: str = "p1", **overrides: Any) -> ProviderConfig:
    defaults: dict[str, Any] = {
        "name": name,
        "tier": ProviderTier.FAST,
        "base_url": "http://127.0.0.1:8080/v1",
        "api_key_env": "CAMBIUM_PROVIDER_P1_API_KEY",
        "api_key": "secret-key-123",
        "model": "m1",
    }
    defaults.update(overrides)
    return ProviderConfig(**defaults)


# --------------------------------------------------------------------------- #
# 1. Unified fail-closed HTTP transport & HTTPException handling
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("https://api.openai.com/v1", "https"),
        ("http://127.0.0.1:8080/v1", "http"),
        ("http://localhost:8080/v1", "http"),
        ("http://[::1]:8080/v1", "http"),
    ],
)
def test_validate_transport_url_accepts_https_and_loopback_http(url: str, expected: str) -> None:
    assert validate_transport_url(url) == expected


@pytest.mark.parametrize(
    "bad_url",
    [
        "ftp://example.com/v1",
        "https://",
        "https://user:pass@example.com/v1",
        "http://example.com/v1",
        "http://127.0.0.2:8080/v1",
        "https://example.com/v1?x=1",
        "https://example.com/v1#frag",
    ],
)
def test_validate_transport_url_rejects_unsafe_urls(bad_url: str) -> None:
    with pytest.raises(ValueError):
        validate_transport_url(bad_url)


def test_validate_transport_url_optional_query_fragment_and_shared_opener(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert validate_transport_url("https://example.com/v1?x=1#f", allow_query_fragment=True) == (
        "https"
    )
    assert diffundo_wire.NoRedirectHandler is provider_config.NoRedirectHandler
    assert NoRedirectHandler is provider_config.NoRedirectHandler

    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9")
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:9")
    http_opener = build_fail_closed_opener("http", redirect_message="no oauth redirect")
    https_opener = build_fail_closed_opener("https")
    assert not any(
        isinstance(h, urllib.request.ProxyHandler) and h.proxies for h in http_opener.handlers
    )
    assert any(
        isinstance(h, urllib.request.ProxyHandler) and h.proxies for h in https_opener.handlers
    )
    assert any(isinstance(h, provider_config.NoRedirectHandler) for h in http_opener.handlers)
    assert any(isinstance(h, provider_config.NoRedirectHandler) for h in https_opener.handlers)

    handler = provider_config.NoRedirectHandler("no oauth redirect")
    req = urllib.request.Request("https://example.com/token")
    with pytest.raises(urllib.error.HTTPError) as exc_info:
        handler.redirect_request(req, None, 302, "Found", {}, "https://evil.example/")
    assert exc_info.value.code == 302
    assert "no oauth redirect" in exc_info.value.msg


def test_oauth_and_wire_catch_http_client_httpexception(monkeypatch: pytest.MonkeyPatch) -> None:
    class _BrokenOpener:
        def open(self, *_args: Any, **_kwargs: Any) -> Any:
            raise http.client.BadStatusLine("corrupt status line")

    monkeypatch.setattr(oauth, "build_fail_closed_opener", lambda *_a, **_kw: _BrokenOpener())
    with pytest.raises(oauth.OAuthError, match="oauth request failed"):
        oauth._request(
            "https://auth.openai.com",
            "/oauth/token",
            payload={"grant_type": "refresh_token"},
            form=True,
            timeout_s=1.0,
        )

    provider = _provider()
    router = Diffundo((provider,))
    req = urllib.request.Request("http://127.0.0.1:8080/v1/chat/completions")
    with pytest.raises(ProviderError) as exc_info:
        diffundo_wire._exchange(
            router,
            provider,
            _BrokenOpener(),  # type: ignore[arg-type]
            req,
            1.0,
            "secret-key-123",
            lambda _resp: {},
        )
    assert exc_info.value.outcome is ProviderOutcome.ERROR
    assert isinstance(exc_info.value.cause, http.client.BadStatusLine)


def test_oauth_import_codex_cli_rejects_duplicate_token_keys_and_oversized_file(
    tmp_path: Path,
) -> None:
    dup_file = tmp_path / "dup.json"
    dup_file.write_text(
        '{"auth_mode":"chatgpt","tokens":{"access_token":"a","access_token":"b","refresh_token":"r"}}',
        encoding="utf-8",
    )
    with pytest.raises(oauth.OAuthSchemaError, match="duplicate"):
        oauth.import_codex_cli_session(dup_file)

    big_file = tmp_path / "big.json"
    big_file.write_bytes(b" " * (oauth.MAX_OAUTH_DOC_BYTES + 1))
    with pytest.raises(oauth.OAuthError, match="maximum document size"):
        oauth.import_codex_cli_session(big_file)


def test_normalize_protocol_reasoning_effort() -> None:
    assert normalize_protocol_reasoning_effort(Protocol.CHAT_COMPLETIONS, " xhigh ") == "high"
    assert normalize_protocol_reasoning_effort(Protocol.CHAT_COMPLETIONS, " medium ") == "medium"
    assert normalize_protocol_reasoning_effort(Protocol.CODEX_RESPONSES, " xhigh ") == "xhigh"


# --------------------------------------------------------------------------- #
# 2. Usage-counter unification & None-shadowing fixes
# --------------------------------------------------------------------------- #


def test_provider_debt_and_quota_tokens_ignore_none_shadowing() -> None:
    usage = {
        "total_tokens": None,
        "input_tokens": None,
        "prompt_tokens": 120,
        "output_tokens": None,
        "completion_tokens": 30,
    }
    debt = ProviderDebt()
    debt.record({"usage": usage, "latency_s": 2.0}, now=100.0)
    assert debt.tokens == 150
    assert debt.tokens_per_s == pytest.approx(15.0)

    assert quota_tokens_used(usage, 999) == 150
    assert quota_tokens_used({"total_tokens": 0, "input_tokens": 10, "output_tokens": 5}, 999) == 0
    assert quota_tokens_used({"input_tokens": 10}, 999) == 999


def test_chat_stream_progress_does_not_shadow_reasoning_with_none_or_empty() -> None:
    deltas: list[tuple[str, str]] = []
    for raw_rc in (None, ""):
        chat_stream_progress(
            {"choices": [{"delta": {"reasoning_content": raw_rc, "reasoning": "step"}}]},
            lambda phase, text: deltas.append((phase, text)),
        )
    assert deltas == [("thinking", "step"), ("thinking", "step")]


def test_raw_response_to_result_computes_prompt_prefix_bytes_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = 0
    original = diffundo_wire.prompt_prefix_bytes

    def counting(prompt: dict[str, Any]) -> int | None:
        nonlocal calls
        calls += 1
        return original(prompt)

    monkeypatch.setattr(diffundo_wire, "prompt_prefix_bytes", counting)
    provider = _provider()
    raw = RawResponse(
        {
            "model": "m1",
            "choices": [
                {"message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}
            ],
        },
        0.1,
    )
    result = raw.to_result(
        provider,
        {
            "messages": [
                {"role": "system", "content": "abcdefgh"},
                {"role": "user", "content": "hi"},
            ]
        },
    )
    assert calls == 1
    assert result.prompt_prefix_bytes == 8
    assert result.prompt_prefix_tokens_estimate == 2


# --------------------------------------------------------------------------- #
# 3. Single-pass error parsing & on_provider_error probe-race ordering
# --------------------------------------------------------------------------- #


def test_account_quota_owner_accepts_mapping_and_classify_http_parses_json_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    provider = _provider()
    payload = {
        "error": {
            "code": "insufficient_quota",
            "message": "quota exceeded",
            "retry_after": 12,
            "rate_limit": {"scope": "team-alpha-secret-key-123"},
        }
    }
    assert diffundo_errors.account_quota_owner(payload, "secret-key-123") == "team-alpha-[REDACTED]"

    loads_calls = 0
    real_loads = json.loads

    def counting_loads(*args: Any, **kwargs: Any) -> Any:
        nonlocal loads_calls
        loads_calls += 1
        return real_loads(*args, **kwargs)

    monkeypatch.setattr(diffundo_errors.json, "loads", counting_loads)

    chat_err = diffundo_errors.chat_stream_error(provider, payload, api_key="secret-key-123")
    codex_err = diffundo_errors.codex_stream_error(provider, payload, "secret-key-123")
    assert loads_calls == 0
    assert chat_err.outcome is ProviderOutcome.QUOTA
    assert chat_err.account_quota_owner == "team-alpha-[REDACTED]"
    assert codex_err.account_quota_owner == "team-alpha-[REDACTED]"

    body = json.dumps(payload)
    for status in (400, 403, 429, 503):
        loads_calls = 0
        err = diffundo_errors.classify_http(provider, status, body)
        assert loads_calls == 1
        assert err.http_status == status


def test_candidate_failed_skips_on_provider_error_for_probe_race_even_when_admission_expired() -> (
    None
):
    provider = _provider()
    router = Diffundo((provider,))
    observed: list[ProviderError] = []

    def make_cascade() -> CascadeState:
        return CascadeState(
            prompt={"messages": [{"role": "user", "content": "hi"}]},
            tier=ProviderTier.FAST,
            requested_model=None,
            selection_model=None,
            request=None,
            deadline=time.monotonic() + 10.0,
            call_budget_s=10.0,
            allow_model_substitution=False,
            admission_deadline=time.monotonic() - 1.0,
            budget_usd=None,
            on_delta=None,
            on_status=None,
            on_provider_error=observed.append,
        )

    probe_exc = ProviderError(
        provider.name,
        ProviderOutcome.ERROR,
        "probe already in flight",
        probe_already_in_flight=True,
    )
    with pytest.raises(CallAdmissionDeadlineExceeded):
        asyncio.run(router._candidate_failed(make_cascade(), provider, "m1", probe_exc, []))
    assert observed == []

    real_exc = ProviderError(
        provider.name, ProviderOutcome.ERROR, "HTTP 500: boom", http_status=500
    )
    with pytest.raises(CallAdmissionDeadlineExceeded):
        asyncio.run(router._candidate_failed(make_cascade(), provider, "m1", real_exc, []))
    assert observed == [real_exc]


# --------------------------------------------------------------------------- #
# 4. Canonical schemas & precomputed summary embedded schemas
# --------------------------------------------------------------------------- #


def test_schemas_exposed_tool_schemas_matches_checkpoints_and_strips_without_deepcopy() -> None:
    assert INSPECTION_GIT_OPS == frozenset({"status", "diff", "log"})
    assert exposed_tool_schemas(True) == checkpoints.exposed_tool_schemas(True)
    assert exposed_tool_schemas(False) == checkpoints.exposed_tool_schemas(False)

    for shell_perm in (True, False):
        embedded = json.dumps(exposed_tool_schemas(shell_perm), sort_keys=True)
        prompt = {
            "messages": [
                {"role": "system", "content": f"Header\n{embedded}"},
                {"role": "user", "content": "<cambium-summary-control>\nsummarize"},
            ]
        }
        stripped = diffundo_wire._strip_embedded_tool_schema(prompt)
        assert embedded not in stripped["messages"][0]["content"]
        assert stripped["messages"][0]["content"].startswith("Header")


# --------------------------------------------------------------------------- #
# 5. RoutingRequest.from_requirements, LaneState.next_request_slot_at,
#    single-snapshot exclusion, ProviderConfig.with_model & Diffundo O(1) maps
# --------------------------------------------------------------------------- #


def test_routing_request_from_requirements_and_lane_next_slot_at() -> None:
    req = RoutingRequest.from_requirements(
        {"min_context_window": 32000, "quality": "high", "needs_python_tool": True},
        model="m1",
        allow_model_substitution=True,
    )
    assert req.model == "m1"
    assert req.required_context_tokens == 32000
    assert req.quality == "high"
    assert req.needs_python_tool is True
    assert req.allow_model_substitution is True

    with pytest.raises(ValueError, match="unknown requirement"):
        RoutingRequest.from_requirements({"bogus": 1})

    lane = LaneState(requests_per_minute=60.0, request_slots=0.25)
    assert lane.next_request_slot_at(1000.0) == pytest.approx(1000.75)

    ready_lane = LaneState(requests_per_minute=60.0, request_slots=1.0)
    assert ready_lane.next_request_slot_at(1000.0) is None

    untracked_lane = LaneState()
    assert untracked_lane.next_request_slot_at(1000.0) is None

    no_rate_lane = LaneState(request_slots=0.0)
    assert no_rate_lane.next_request_slot_at(1000.0) is None

    object.__setattr__(no_rate_lane, "requests_per_minute", 0.0)
    assert no_rate_lane.next_request_slot_at(1000.0) is None


def test_resolve_assignment_and_select_lane_use_single_timestamp_snapshot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    provider = _provider("p1", model="m1")
    debt = {"p1": ProviderDebt(disable_reason="auth_error:401", disable_at=100.0)}
    # Advance clock across the 900s quarantine expiry boundary between calls.
    ticks = iter([999.0, 1001.0, 1002.0])
    monkeypatch.setattr("cambium.routing.time.time", lambda: next(ticks))
    with pytest.raises(ValueError, match="active auth_error quarantine"):
        resolve_assignment([provider], ["m1"], debt, {})

    ticks_select = iter([999.0, 1001.0])
    monkeypatch.setattr("cambium.routing.time.time", lambda: next(ticks_select))
    with pytest.raises(ValueError, match="active auth_error quarantine"):
        select_lane([provider], ["m1"], debt, {})


def test_provider_config_with_model_preserves_independent_capacity_model() -> None:
    legacy = _provider("legacy", rpm=60)
    assert legacy._independent_capacity_model is False
    assert replace(legacy, model="m2")._independent_capacity_model is True
    updated = legacy.with_model("m2")
    assert updated.model == "m2"
    assert updated._independent_capacity_model is False
    assert legacy.with_model("m1") is legacy

    explicit = _provider("explicit", requests_per_minute=60, max_in_flight=2)
    assert explicit._independent_capacity_model is True
    assert explicit.with_model("m2")._independent_capacity_model is True


def test_diffundo_immutable_debt_and_summary_runtime_map() -> None:
    p = _provider("p1")
    router = Diffundo((p,), debt={"p1": ProviderDebt(tokens=10)})
    assert isinstance(router._debt, MappingProxyType)
    summary = router._summary_router()
    assert summary._runtime("p1") is not router._runtime("p1")
    assert summary._runtime("p1").provider.reasoning_effort == "low"


# --------------------------------------------------------------------------- #
# 6. PauseTracker lost-wakeup fix, async await_ready, tools & provider_config
# --------------------------------------------------------------------------- #


def test_pause_tracker_wait_does_not_lose_wakeup_during_ready_check() -> None:
    async def scenario() -> float:
        tracker = PauseTracker()
        ready = False
        checks = 0

        def check_ready() -> bool:
            nonlocal ready, checks
            checks += 1
            if checks == 1:
                # Simulate another thread completing and waking right after the check begins.
                ready = True
                tracker.wake()
                return False
            return ready

        return await tracker.wait(5.0, ready=check_ready, next_delay=lambda: 60.0)

    elapsed = asyncio.run(scenario())
    assert elapsed < 0.5


def test_pause_tracker_await_ready_supports_async_select_and_unrecoverable_exit() -> None:
    lane = _provider("p1")
    calls = 0

    async def async_select() -> list[ProviderConfig]:
        nonlocal calls
        calls += 1
        await asyncio.sleep(0)
        return [lane] if calls >= 2 else []

    async def run_async_select() -> list[ProviderConfig]:
        return await PauseTracker().await_ready(
            async_select,
            pause_timeout_s=1.0,
            deadline=time.monotonic() + 5.0,
            admission_deadline=None,
            next_delay=lambda: 0.01,
        )

    assert asyncio.run(run_async_select()) == [lane]

    async def empty_select() -> list[ProviderConfig]:
        return []

    started = time.monotonic()
    result = asyncio.run(
        PauseTracker().await_ready(
            empty_select,
            pause_timeout_s=10.0,
            deadline=time.monotonic() + 10.0,
            admission_deadline=None,
            next_delay=lambda: None,
        )
    )
    assert result == []
    assert time.monotonic() - started < 0.5


def test_tools_parallel_mutation_flags_and_window_scan() -> None:
    assert is_parallel_shell_command(["pytest", "-q"]) is True
    assert is_parallel_shell_command(["pytest", "--junitxml", "out.xml"]) is False
    assert is_parallel_shell_command(["pytest", "--junitxml=out.xml"]) is False
    assert is_parallel_shell_command(["pytest", "--cov=src"]) is False

    scan = _WindowScanState(start_line=1, end_line=3, cap=5)
    scan.feed("abc\néé\n")
    scan.finish()
    assert scan.selected_chunks is not None
    joined = "".join(scan.selected_chunks)
    assert len(joined.encode("utf-8")) <= 5
    assert scan.selected_bytes == len(joined.encode("utf-8"))


def test_provider_config_cached_in_pricing_still_accepted_without_default(tmp_path: Path) -> None:
    assert "price_per_1m_cached_in" not in provider_config._DEFAULTS
    cfg = tmp_path / "providers.json"
    cfg.write_text(
        json.dumps(
            {
                "providers": [
                    {
                        "name": "p1",
                        "tier": "fast",
                        "auth": AuthMode.NONE.value,
                        "base_url": "http://127.0.0.1:8080/v1",
                        "model": "m1",
                        "price_per_1m_in": 2.0,
                        "price_per_1m_cached_in": 0.5,
                        "price_per_1m_out": 4.0,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    loaded = load_providers(cfg)
    assert len(loaded) == 1
    assert loaded[0].price_per_1m_cached_in == 0.5
    assert loaded[0].cache_capability.cache_read_price == 0.5
