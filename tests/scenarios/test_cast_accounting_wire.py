"""Wave 1B: CAST disjoint cache accounting, wire cache controls, summary effort, eval & doctor."""

from __future__ import annotations

import asyncio
import copy
import json
import math
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from threading import Thread
from typing import Any

import pytest

from cambium.benchmark import EventCounts, write_json_report
from cambium.diffundo import (
    CacheCapability,
    ChatCompletionsTransport,
    CredentialSource,
    Diffundo,
    HealthState,
    Protocol,
    ProviderConfig,
    ProviderTier,
    RawResponse,
    codex_request_body,
    estimate_cost,
    inject_anthropic_cache_control,
    summary_reasoning_effort,
    supports_anthropic_cache_control,
)
from cambium.doctor import CacheProviderStats, format_cache_provider_detail, record_cache_event
from cambium.eval_harness import LOW_N_VERDICT, compare_runs, inspect_session
from cambium.provider_config import AuthMode
from cambium.stats import (
    TokenUsageBreakdown,
    reported_cache_creation,
    row_total,
    usage_breakdown,
)
from cambium.store import EventStore
from cambium.summary_trunk import SUMMARY_ENTRY_CLOSE, SUMMARY_ENTRY_OPEN


def _write_events(db_path: Path, events: list[dict[str, Any]]) -> None:
    store = EventStore(db_path)
    try:
        for event in events:
            store.append(event)
    finally:
        store.close()


class _CaptureServer:
    """Minimal loopback HTTP server that records JSON request bodies."""

    def __init__(self, response_body: bytes, *, content_type: str = "application/json") -> None:
        self.response_body = response_body
        self.content_type = content_type
        self.bodies: list[dict[str, Any]] = []
        self.headers: list[dict[str, str]] = []
        self._server: HTTPServer | None = None
        self._thread: Thread | None = None

    @property
    def base_url(self) -> str:
        assert self._server is not None
        host, port = self._server.server_address[:2]
        return f"http://{host}:{port}"

    def __enter__(self) -> _CaptureServer:
        parent = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length)
                parent.bodies.append(json.loads(raw.decode("utf-8")))
                parent.headers.append({k.lower(): v for k, v in self.headers.items()})
                self.send_response(200)
                self.send_header("Content-Type", parent.content_type)
                self.send_header("Content-Length", str(len(parent.response_body)))
                self.end_headers()
                self.wfile.write(parent.response_body)

            def log_message(self, format: str, *args: Any) -> None:
                del format, args

        self._server = HTTPServer(("127.0.0.1", 0), Handler)
        self._thread = Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        return self

    def __exit__(self, *exc: object) -> None:
        assert self._server is not None and self._thread is not None
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2)


# --------------------------------------------------------------------------- #
# 1. Canonical inclusive vs. disjoint cache accounting in stats.py
# --------------------------------------------------------------------------- #


def test_usage_breakdown_distinguishes_anthropic_disjoint_from_openai_inclusive() -> None:
    anthropic = {
        "input_tokens": 50,
        "cache_read_input_tokens": 12_500,
        "cache_creation_input_tokens": 500,
        "output_tokens": 200,
    }
    b_anth = usage_breakdown(anthropic)
    assert b_anth == TokenUsageBreakdown(
        uncached_input=50,
        cache_read=12_500,
        cache_write=500,
        output=200,
        total_input=13_050,
        total_tokens=13_250,
        cache_known=True,
        disjoint=True,
        reported_total=None,
    )
    assert reported_cache_creation(anthropic) == 500
    assert row_total(anthropic) == 13_250

    # Cache creation only (no cache read key) is still disjoint.
    write_only = {"input_tokens": 100, "cache_creation_input_tokens": 400, "output_tokens": 50}
    b_write = usage_breakdown(write_only)
    assert (b_write.disjoint, b_write.cache_known) == (True, True)
    assert (b_write.uncached_input, b_write.cache_read, b_write.cache_write) == (100, 0, 400)
    assert (b_write.total_input, b_write.total_tokens) == (500, 550)

    # OpenAI inclusive shape clamps cache_read to raw_input and keeps cache_write=0.
    openai = {
        "prompt_tokens": 1_000,
        "completion_tokens": 200,
        "prompt_tokens_details": {"cached_tokens": 600},
    }
    b_oai = usage_breakdown(openai)
    assert b_oai == TokenUsageBreakdown(
        uncached_input=400,
        cache_read=600,
        cache_write=0,
        output=200,
        total_input=1_000,
        total_tokens=1_200,
        cache_known=True,
        disjoint=False,
        reported_total=None,
    )

    # Absent cache fields stay unknown rather than claiming 0% hit rate.
    no_cache = {"input_tokens": 800, "output_tokens": 100}
    b_unknown = usage_breakdown(no_cache)
    assert (b_unknown.cache_known, b_unknown.disjoint) == (False, False)
    assert (b_unknown.uncached_input, b_unknown.cache_read, b_unknown.total_input) == (800, 0, 800)

    # Explicit zero cache is known zero.
    zero_cache = {"input_tokens": 800, "output_tokens": 100, "cached_tokens": 0}
    b_zero = usage_breakdown(zero_cache)
    assert (b_zero.cache_known, b_zero.disjoint, b_zero.cache_read) == (True, False, 0)

    # None / empty usage fail softly to zero/unknown.
    assert usage_breakdown(None) == TokenUsageBreakdown(0, 0, 0, 0, 0, 0, False, False, None)


def test_raw_response_preserves_anthropic_disjoint_usage_without_synthetic_cached_tokens() -> None:
    provider = ProviderConfig(
        name="claude",
        tier=ProviderTier.STRONG,
        base_url="https://api.anthropic.com/v1",
        api_key_env="ANTHROPIC_KEY",
        model="claude-sonnet-4-6",
        price_per_1m_in=3.0,
        price_per_1m_out=15.0,
        cache_capability=CacheCapability(cache_read_price=0.3, cache_write_price=3.75),
    )
    payload = {
        "model": "claude-sonnet-4-6",
        "choices": [{"message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}],
        "usage": {
            "input_tokens": 50,
            "cache_read_input_tokens": 12_500,
            "cache_creation_input_tokens": 500,
            "output_tokens": 200,
        },
    }
    result = RawResponse(payload, 0.5).to_result(provider, {"messages": []})
    assert result.usage is not None
    assert "cached_tokens" not in result.usage
    assert usage_breakdown(result.usage).disjoint is True
    assert result.provider_cache_hit is True
    expected_cost = (50 * 3.0 + 12_500 * 0.3 + 500 * 3.75 + 200 * 15.0) / 1_000_000
    assert result.estimated_cost_usd == pytest.approx(expected_cost)


# --------------------------------------------------------------------------- #
# 2. Disjoint accounting in estimate_cost, eval_harness, and doctor
# --------------------------------------------------------------------------- #


def test_estimate_cost_bills_anthropic_disjoint_without_clamping_and_fails_closed() -> None:
    provider = ProviderConfig(
        name="anthropic",
        tier=ProviderTier.STRONG,
        base_url="https://api.anthropic.com/v1",
        api_key_env="K_ANTH",
        price_per_1m_in=3.0,
        price_per_1m_out=15.0,
        cache_capability=CacheCapability(cache_read_price=0.3, cache_write_price=3.75),
    )
    usage = {
        "input_tokens": 100_000,
        "cache_read_input_tokens": 2_000_000,
        "cache_creation_input_tokens": 400_000,
        "output_tokens": 200_000,
    }
    expected = 0.1 * 3.0 + 2.0 * 0.3 + 0.4 * 3.75 + 0.2 * 15.0
    assert estimate_cost(provider, usage) == pytest.approx(expected)

    # Fallback: absent cache_write_price / cache_read_price fall back to price_per_1m_in.
    fallback_provider = ProviderConfig(
        name="anthropic_default_prices",
        tier=ProviderTier.STRONG,
        base_url="https://api.anthropic.com/v1",
        api_key_env="K_ANTH",
        price_per_1m_in=3.0,
        price_per_1m_out=15.0,
    )
    assert estimate_cost(fallback_provider, usage) == pytest.approx(
        (0.1 + 2.0 + 0.4) * 3.0 + 0.2 * 15.0
    )

    for bad in (
        {"input_tokens": 10, "cache_creation_input_tokens": -5},
        {"input_tokens": 10, "cache_creation_input_tokens": float("nan")},
        {"input_tokens": 10, "cache_creation_input_tokens": True},
        {"input_tokens": 10, "cache_read_input_tokens": float("inf")},
    ):
        with pytest.raises(ValueError):
            estimate_cost(provider, bad)


def test_eval_harness_disjoint_effective_tokens_and_unknown_cache_isolation(tmp_path: Path) -> None:
    session_dir = tmp_path / "sess_disjoint"
    _write_events(
        session_dir / ".cambium" / "events.db",
        [
            {"kind": "task_assigned", "task_id": "t", "monotonic_ms": 1_000, "payload": {}},
            {
                "kind": "usage_event",
                "task_id": "t",
                "monotonic_ms": 2_000,
                "payload": {
                    "turn": 1,
                    "provider": "anthropic",
                    "model": "claude-sonnet-4-6",
                    "usage": {
                        "input_tokens": 50,
                        "cache_read_input_tokens": 12_500,
                        "cache_creation_input_tokens": 500,
                        "output_tokens": 200,
                    },
                },
            },
            {
                "kind": "usage_event",
                "task_id": "t",
                "monotonic_ms": 3_000,
                "payload": {
                    "turn": 2,
                    "provider": "generic",
                    "model": "m1",
                    "usage": {"input_tokens": 1_000, "output_tokens": 100},
                },
            },
            {
                "kind": "result",
                "task_id": "t",
                "monotonic_ms": 4_000,
                "payload": {"status": "succeeded"},
            },
        ],
    )
    m = inspect_session(session_dir)
    assert m["input_tokens"] == 14_050
    assert m["uncached_input_tokens"] == 1_050
    assert m["cached_tokens"] == 12_500
    assert m["cache_write_tokens"] == 500
    assert m["output_tokens"] == 300
    assert m["cache_known_input_tokens"] == 13_050
    assert m["cache_unknown_calls"] == 1
    # Cache hit rate is computed strictly over known-cache calls (12500 / 13050).
    assert m["cache_hit_rate"] == pytest.approx(12_500 / 13_050)
    assert m["turn_rows"][0]["cache_hit_rate"] == pytest.approx(12_500 / 13_050)
    assert m["turn_rows"][1]["cache_hit_rate"] is None
    # 10*1050 + 12500 + 13*500 + 10*300 = 10500 + 12500 + 6500 + 3000 = 32500
    assert m["effective_tokens_d10"] == 32_500
    assert m["effective_tokens_d"] == 3_250.0

    # All-unknown session returns cache_hit_rate=None (never collapses UNKNOWN into 0.0).
    unknown_dir = tmp_path / "sess_unknown"
    _write_events(
        unknown_dir / ".cambium" / "events.db",
        [
            {"kind": "task_assigned", "task_id": "t", "monotonic_ms": 1_000, "payload": {}},
            {
                "kind": "usage_event",
                "task_id": "t",
                "monotonic_ms": 2_000,
                "payload": {"turn": 1, "usage": {"input_tokens": 500, "output_tokens": 50}},
            },
            {
                "kind": "result",
                "task_id": "t",
                "monotonic_ms": 3_000,
                "payload": {"status": "succeeded"},
            },
        ],
    )
    m_unk = inspect_session(unknown_dir)
    assert m_unk["cache_hit_rate"] is None
    assert m_unk["cache_known_input_tokens"] == 0
    assert m_unk["cache_unknown_calls"] == 1


def test_doctor_cache_report_never_exceeds_100_percent_on_anthropic_disjoint() -> None:
    providers: dict[str, CacheProviderStats] = {}
    record_cache_event(
        providers,
        {
            "kind": "usage_event",
            "payload": {
                "provider": "anthropic",
                "provider_cache_hit": True,
                "usage": {
                    "input_tokens": 50,
                    "cache_read_input_tokens": 12_500,
                    "cache_creation_input_tokens": 500,
                    "output_tokens": 200,
                },
            },
        },
    )
    stats = providers["anthropic"]
    assert stats.input_token_total == 13_050
    assert stats.cached_token_total == 12_500
    assert stats.cached_token_total <= stats.input_token_total
    detail = format_cache_provider_detail(stats)
    assert "95.8% (12500 cached/13050 input)" in detail
    assert "25000" not in detail


# --------------------------------------------------------------------------- #
# 3. Summary reasoning_effort & prefix cache preservation
# --------------------------------------------------------------------------- #


def test_summary_reasoning_effort_preserves_none_and_minimal() -> None:
    assert summary_reasoning_effort(None) is None
    assert summary_reasoning_effort("") is None
    assert summary_reasoning_effort("   ") is None
    assert summary_reasoning_effort("none") == "none"
    assert summary_reasoning_effort("minimal") == "minimal"
    assert summary_reasoning_effort(" MINIMAL ") == "minimal"
    assert summary_reasoning_effort("low") == "low"
    assert summary_reasoning_effort("medium") == "low"
    assert summary_reasoning_effort("high") == "low"
    assert summary_reasoning_effort("xhigh") == "low"

    # Codex in-band lowering also preserves "minimal" without raising it to "low".
    codex_min = ProviderConfig(
        name="codex",
        tier=ProviderTier.STRONG,
        base_url="",
        api_key_env="",
        auth=AuthMode.CODEX_CHATGPT,
        protocol=Protocol.CODEX_RESPONSES,
        model="gpt-5.4",
        reasoning_effort="minimal",
    )
    prompt = {"messages": [{"role": "system", "content": "H"}, {"role": "user", "content": "u"}]}
    body = codex_request_body(codex_min, prompt, summary_low_effort=True)
    assert body["reasoning"] == {"effort": "minimal"}
    assert all(item.get("type") != "configuration_update" for item in body["input"])


# --------------------------------------------------------------------------- #
# 4. Capability-gated Anthropic cache_control & opt-in prompt_cache_key
# --------------------------------------------------------------------------- #


def test_anthropic_cache_control_breakpoints_and_immutability() -> None:
    generic = ProviderConfig(
        name="openai",
        tier=ProviderTier.STRONG,
        base_url="https://api.openai.com/v1",
        api_key_env="OPENAI_KEY",
        model="gpt-5.4",
        supports_native_tools=True,
    )
    anthropic = ProviderConfig(
        name="claude",
        tier=ProviderTier.STRONG,
        base_url="https://api.anthropic.com/v1",
        api_key_env="ANTHROPIC_KEY",
        model="claude-sonnet-4-6",
        supports_native_tools=True,
    )
    claude_via_gateway = ProviderConfig(
        name="openrouter",
        tier=ProviderTier.STRONG,
        base_url="https://openrouter.ai/api/v1",
        api_key_env="OR_KEY",
        model="anthropic/claude-opus-4-6",
    )
    explicit_opt_in = ProviderConfig(
        name="proxy",
        tier=ProviderTier.STRONG,
        base_url="http://127.0.0.1:9999/v1",
        api_key_env="PROXY_KEY",
        model="custom-model",
        supports_cache_control=True,
    )
    codex = ProviderConfig(
        name="codex",
        tier=ProviderTier.STRONG,
        base_url="",
        api_key_env="",
        auth=AuthMode.CODEX_CHATGPT,
        protocol=Protocol.CODEX_RESPONSES,
        model="claude-like",
        supports_cache_control=True,
    )

    assert not supports_anthropic_cache_control(generic)
    assert supports_anthropic_cache_control(anthropic)
    assert supports_anthropic_cache_control(claude_via_gateway)
    assert supports_anthropic_cache_control(explicit_opt_in)
    assert not supports_anthropic_cache_control(codex)

    s1 = f'{SUMMARY_ENTRY_OPEN}{{"sequence":1}}{SUMMARY_ENTRY_CLOSE}'
    s2 = f'{SUMMARY_ENTRY_OPEN}{{"sequence":2}}{SUMMARY_ENTRY_CLOSE}'
    prompt: dict[str, Any] = {
        "messages": [
            {"role": "system", "content": "H system head"},
            {"role": "user", "content": "M immutable mission"},
            {"role": "user", "content": s1},
            {"role": "user", "content": s2},
            {"role": "assistant", "content": "a1 working step"},
            {"role": "user", "content": "u1 tool observation"},
            {"role": "user", "content": "u2 current turn"},
        ],
        "tools": [
            {"name": "tool_a", "description": "a", "parameters": {"type": "object"}},
            {"name": "tool_b", "description": "b", "parameters": {"type": "object"}},
        ],
    }
    original = copy.deepcopy(prompt)

    # Generic provider gets ZERO cache_control and ZERO prompt_cache_key.
    generic_body = ChatCompletionsTransport._build_body(generic, prompt)
    assert "prompt_cache_key" not in generic_body
    assert "cache_control" not in json.dumps(generic_body)

    # Anthropic provider gets exactly 4 ephemeral breakpoints:
    # last tool, system H (idx 0), last S_n (idx 3), penultimate R (idx 5).
    anth_body = ChatCompletionsTransport._build_body(anthropic, prompt)
    assert prompt == original  # Input prompt was never mutated.
    assert "cache_control" not in anth_body["tools"][0]
    assert anth_body["tools"][-1]["cache_control"] == {"type": "ephemeral"}

    msgs = anth_body["messages"]
    assert msgs[0]["content"] == [
        {"type": "text", "text": "H system head", "cache_control": {"type": "ephemeral"}}
    ]
    assert isinstance(msgs[1]["content"], str)
    assert isinstance(msgs[2]["content"], str)
    assert msgs[3]["content"] == [
        {"type": "text", "text": s2, "cache_control": {"type": "ephemeral"}}
    ]
    assert isinstance(msgs[4]["content"], str)
    assert msgs[5]["content"] == [
        {"type": "text", "text": "u1 tool observation", "cache_control": {"type": "ephemeral"}}
    ]
    assert isinstance(msgs[6]["content"], str)
    assert json.dumps(anth_body).count('"cache_control"') == 4

    # Empty-content assistant tool-call penultimate message is skipped cleanly.
    tool_call_body = {
        "messages": [
            {"role": "system", "content": "H"},
            {"role": "user", "content": "M"},
            {"role": "user", "content": "obs"},
            {"role": "assistant", "content": "", "tool_calls": [{"id": "c1"}]},
            {"role": "tool", "tool_call_id": "c1", "content": "result"},
        ]
    }
    marked = inject_anthropic_cache_control(tool_call_body)
    assert marked["messages"][3]["content"] == ""
    assert marked["messages"][2]["content"] == [
        {"type": "text", "text": "obs", "cache_control": {"type": "ephemeral"}}
    ]
    assert json.dumps(marked).count('"cache_control"') == 2


def test_opt_in_prompt_cache_key_on_chat_and_codex_transports() -> None:
    ok_chat = json.dumps(
        {
            "model": "m1",
            "choices": [
                {"message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}
            ],
        }
    ).encode("utf-8")
    prompt = {"messages": [{"role": "system", "content": "H"}, {"role": "user", "content": "u"}]}

    with _CaptureServer(ok_chat) as server:
        prov_opt_in = ProviderConfig(
            name="p_key",
            tier=ProviderTier.FAST,
            base_url=server.base_url,
            api_key_env="UNUSED",
            auth=AuthMode.NONE,
            model="m1",
            supports_prompt_cache_key=True,
        )
        router = Diffundo((prov_opt_in,))
        asyncio.run(router.call(ProviderTier.FAST, prompt))
        asyncio.run(router.summary_call(ProviderTier.FAST, prompt))
        coding_body, summary_body = server.bodies
        assert coding_body["prompt_cache_key"] == router.opencode_session_id
        assert summary_body["prompt_cache_key"] == router.opencode_session_id

    ok_sse = (
        b'data: {"type":"response.completed","response":{"model":"gpt-5.4","output":'
        b'[{"type":"message","phase":"final_answer","content":'
        b'[{"type":"output_text","text":"ok"}]}],'
        b'"usage":{"input_tokens":5,"output_tokens":2,"total_tokens":7}}}\n\n'
    )
    with _CaptureServer(ok_sse, content_type="text/event-stream") as server:
        codex_opt_in = ProviderConfig(
            name="codex_key",
            tier=ProviderTier.STRONG,
            base_url="",
            api_key_env="",
            auth=AuthMode.CODEX_CHATGPT,
            protocol=Protocol.CODEX_RESPONSES,
            model="gpt-5.4",
            supports_prompt_cache_key=True,
        )
        router = Diffundo(
            (codex_opt_in,),
            credential_source=CredentialSource("tok"),
            codex_profile={"api_origin": server.base_url, "api_path": "/responses"},
        )
        asyncio.run(router.call(ProviderTier.STRONG, prompt))
        assert server.bodies[0]["prompt_cache_key"] == router.codex_session_id

    # Default (supports_prompt_cache_key=False) omits prompt_cache_key on Codex too.
    codex_default = ProviderConfig(
        name="codex_no_key",
        tier=ProviderTier.STRONG,
        base_url="",
        api_key_env="",
        auth=AuthMode.CODEX_CHATGPT,
        protocol=Protocol.CODEX_RESPONSES,
        model="gpt-5.4",
    )
    assert "prompt_cache_key" not in codex_request_body(
        codex_default, prompt, prompt_cache_key="ignored"
    )


# --------------------------------------------------------------------------- #
# 5. merge_retry_after never escalates parent health to OPEN
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "initial", [HealthState.UNKNOWN, HealthState.HEALTHY, HealthState.COOLDOWN]
)
def test_merge_retry_after_never_promotes_parent_to_open(initial: HealthState) -> None:
    prov = ProviderConfig(
        name="p",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1:1/v1",
        api_key_env="UNUSED",
        auth=AuthMode.NONE,
        cooldown_s=10.0,
    )
    parent = Diffundo((prov,))
    parent_rt = parent._runtime("p")
    parent_rt.health = initial
    parent_rt.cooldown_until = time.monotonic() + 1.0

    summary = parent._summary_router()
    summary_rt = summary._runtime("p")
    summary_rt.health = HealthState.OPEN
    summary_rt.open_until = time.monotonic() + 120.0
    summary_rt.cooldown_until = time.monotonic() + 5.0

    parent.merge_summary_retry_after(prov, 8.0, summary_rt)
    assert parent_rt.health is HealthState.COOLDOWN
    assert parent_rt.cooldown_until - time.monotonic() >= 7.0
    assert parent_rt.open_until == 0.0


def test_merge_retry_after_preserves_existing_open_or_disabled_parent() -> None:
    prov = ProviderConfig(
        name="p",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1:1/v1",
        api_key_env="UNUSED",
        auth=AuthMode.NONE,
    )
    parent = Diffundo((prov,))
    parent_rt = parent._runtime("p")
    summary_rt = parent._summary_router()._runtime("p")
    summary_rt.health = HealthState.OPEN

    parent_rt.health = HealthState.OPEN
    parent_rt.open_until = time.monotonic() + 2.0
    parent.merge_summary_retry_after(prov, 12.0, summary_rt)
    assert parent_rt.health is HealthState.OPEN
    assert parent_rt.open_until - time.monotonic() >= 11.0

    parent_rt.health = HealthState.DISABLED
    parent.merge_summary_retry_after(prov, 20.0, summary_rt)
    assert parent_rt.health is HealthState.DISABLED


# --------------------------------------------------------------------------- #
# 6. eval_harness LOW_N_VERDICT, wall_s per-store sum, benchmark folds_succeeded
# --------------------------------------------------------------------------- #


def _summary_payload(tag: str, case_trials: dict[str, list[float]]) -> dict[str, Any]:
    cases: dict[str, Any] = {}
    for cid, d_values in case_trials.items():
        trials = [
            {
                "repeat": idx,
                "passed": True,
                "wall_s": 10.0,
                "calls": 3,
                "effective_tokens_d": d_val,
                "cache_hit_rate": 0.5,
                "folds_succeeded": 0,
                "invalid_actions": 0,
            }
            for idx, d_val in enumerate(d_values, 1)
        ]
        cases[cid] = {
            "case_id": cid,
            "passed": len(trials),
            "total": len(trials),
            "pass_rate": 1.0,
            "median_wall_s": 10.0,
            "median_calls": 3.0,
            "median_effective_tokens_d": sorted(d_values)[len(d_values) // 2],
            "median_cache_hit_rate": 0.5,
            "total_folds_succeeded": 0,
            "total_invalid_actions": 0,
            "trials": trials,
        }
    return {"tag": tag, "cases": cases}


def test_eval_compare_requires_min_case_repeats_3_even_across_many_cases(tmp_path: Path) -> None:
    base_dir = tmp_path / "base_r1"
    cand_dir = tmp_path / "cand_r1"
    base_dir.mkdir()
    cand_dir.mkdir()
    write_json_report(
        base_dir / "summary.json",
        _summary_payload("base", {"c1": [1000.0], "c2": [1000.0], "c3": [1000.0], "c4": [1000.0]}),
    )
    write_json_report(
        cand_dir / "summary.json",
        _summary_payload("cand", {"c1": [600.0], "c2": [600.0], "c3": [600.0], "c4": [600.0]}),
    )
    report = compare_runs(base_dir, cand_dir)
    assert report["paired_observations"] == 4
    assert report["min_case_repeats"] == 1
    assert report["ci_lower"] is None and report["ci_upper"] is None
    assert report["verdict"] == LOW_N_VERDICT

    # Mixed repeats (one case with n=1) also stays LOW_N_VERDICT.
    base_mix = tmp_path / "base_mix"
    cand_mix = tmp_path / "cand_mix"
    base_mix.mkdir()
    cand_mix.mkdir()
    write_json_report(
        base_mix / "summary.json",
        _summary_payload("base", {"c1": [1000.0] * 3, "c2": [1000.0] * 3, "c3": [1000.0]}),
    )
    write_json_report(
        cand_mix / "summary.json",
        _summary_payload("cand", {"c1": [600.0] * 3, "c2": [600.0] * 3, "c3": [600.0]}),
    )
    mix_report = compare_runs(base_mix, cand_mix)
    assert mix_report["min_case_repeats"] == 1
    assert mix_report["verdict"] == LOW_N_VERDICT

    # Once every shared case has >= 3 repeats, efficiency verdict activates.
    base_r3 = tmp_path / "base_r3"
    cand_r3 = tmp_path / "cand_r3"
    base_r3.mkdir()
    cand_r3.mkdir()
    write_json_report(
        base_r3 / "summary.json",
        _summary_payload("base", {"c1": [1000.0] * 3, "c2": [1000.0] * 3, "c3": [1000.0] * 3}),
    )
    write_json_report(
        cand_r3 / "summary.json",
        _summary_payload("cand", {"c1": [700.0] * 3, "c2": [700.0] * 3, "c3": [700.0] * 3}),
    )
    r3_report = compare_runs(base_r3, cand_r3)
    assert r3_report["min_case_repeats"] == 3
    assert r3_report["verdict"] == "BETTER (efficiency)"


def test_eval_harness_wall_s_sums_per_store_ignoring_idle_gaps_and_reboots(tmp_path: Path) -> None:
    session_dir = tmp_path / "interactive_sess"
    # Turn 1 ran at monotonic_ms 100_000..103_500 (3.5s).
    _write_events(
        session_dir / "turn-0001" / ".cambium" / "events.db",
        [
            {"kind": "task_assigned", "task_id": "t1", "monotonic_ms": 100_000, "payload": {}},
            {
                "kind": "result",
                "task_id": "t1",
                "monotonic_ms": 103_500,
                "payload": {"status": "succeeded"},
            },
        ],
    )
    # Turn 2 ran 2 hours later (idle gap): monotonic_ms 7_300_000..7_302_250 (2.25s).
    _write_events(
        session_dir / "turn-0002" / ".cambium" / "events.db",
        [
            {"kind": "task_assigned", "task_id": "t2", "monotonic_ms": 7_300_000, "payload": {}},
            {
                "kind": "result",
                "task_id": "t2",
                "monotonic_ms": 7_302_250,
                "payload": {"status": "succeeded"},
            },
        ],
    )
    # Turn 3 ran after host reboot (monotonic clock reset!): 500..2_000 (1.5s).
    _write_events(
        session_dir / "turn-0003" / ".cambium" / "events.db",
        [
            {"kind": "task_assigned", "task_id": "t3", "monotonic_ms": 500, "payload": {}},
            {
                "kind": "result",
                "task_id": "t3",
                "monotonic_ms": 2_000,
                "payload": {"status": "succeeded"},
            },
        ],
    )
    metrics = inspect_session(session_dir)
    assert metrics["db_count"] == 3
    assert math.isclose(metrics["wall_s"], 7.25)


def test_benchmark_event_counts_counts_every_context_epoch_advance_as_fold() -> None:
    counts = EventCounts()
    counts.observe("context_epoch_advanced", {"reason": "rolling threshold"})
    counts.observe("context_epoch_advanced", {"reason": "k0_rollover"})
    counts.observe("context_epoch_advanced", {"reason": "manual K0 rollover"})
    assert counts.folds_succeeded == 3
    assert counts.k0_rollovers == 2
    assert counts.manual_rollovers == 1
