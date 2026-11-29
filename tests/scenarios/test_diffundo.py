"""Loopback HTTP redirect and proxy credential containment."""

from __future__ import annotations

import ast
import asyncio
import json
import socket
import ssl
import threading
import time
import urllib.error
import urllib.request
from dataclasses import FrozenInstanceError
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any, cast

import pytest
from diffundo_helpers import PROMPT, FakeServer, _config, _ok_payload

from cambium.diffundo import (
    AllProvidersFailed,
    CredentialSource,
    Diffundo,
    HealthState,
    ProviderConfig,
    ProviderError,
    ProviderOutcome,
    ProviderTier,
    RouterConfigSnapshot,
    _chat_stream_progress,
    _codex_request_body,
    _codex_stream_progress,
    _CodexRawResponse,
    _estimate_cost,
    _parse_codex_sse,
    _parse_retry_after,
    _structured_error_outcome,
    summary_reasoning_effort,
    tool_call_arguments,
)
from cambium.lm import _CambiumLMMixin
from cambium.provider_config import AuthMode, Protocol
from cambium.schemas import TOOL_SCHEMAS
from cambium.worker import _parse_provider_action


@pytest.mark.parametrize("hard_exclusion", ["auth_quarantine", "disabled"])
def test_real_death_fallback_skips_hard_excluded_lanes(hard_exclusion: str) -> None:
    primary = FakeServer([(404, {"error": {"type": "not_found", "message": "dead"}}, 0.0)])
    excluded = FakeServer([(200, _ok_payload("must not be called"), 0.0)])
    fallback = FakeServer([(200, _ok_payload("fallback"), 0.0)])
    blocked_overrides = {"enabled": False} if hard_exclusion == "disabled" else {}
    providers = (
        _config("pinned", primary, "PINNED", model="m", priority=0),
        _config("excluded", excluded, "EXCLUDED", model="m", priority=1, **blocked_overrides),
        _config("fallback", fallback, "FALLBACK", model="m", priority=2),
    )
    debt = (
        {"excluded": {"disable_reason": "auth_error: stale credential", "disable_at": time.time()}}
        if hard_exclusion == "auth_quarantine"
        else None
    )
    router = Diffundo(
        providers,
        primary_provider="pinned",
        debt=debt,
        pause_timeout_s=0.01,
    )
    try:
        result = asyncio.run(router.call(ProviderTier.FAST, PROMPT, model="m"))
        assert result.provider == "fallback"
        assert len(primary.calls) == 1
        assert excluded.calls == []
        assert len(fallback.calls) == 1
    finally:
        primary.close()
        excluded.close()
        fallback.close()


def test_all_providers_failed_reports_hard_exclusion_reasons() -> None:
    primary = FakeServer([(404, {"error": {"type": "not_found", "message": "dead"}}, 0.0)])
    excluded = FakeServer([(200, _ok_payload("must not be called"), 0.0)])
    router = Diffundo(
        (
            _config("pinned", primary, "PINNED", model="m", priority=0),
            _config("excluded", excluded, "EXCLUDED", model="m", priority=1),
        ),
        primary_provider="pinned",
        debt={
            "excluded": {
                "disable_reason": "auth_error: stale credential",
                "disable_at": time.time(),
            }
        },
        pause_timeout_s=0.01,
    )
    try:
        with pytest.raises(AllProvidersFailed) as exc:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT, model="m"))
        assert exc.value.excluded == (("excluded", "active auth_error quarantine"),)
        assert "excluded candidates: excluded (active auth_error quarantine)" in str(exc.value)
        assert excluded.calls == []
    finally:
        primary.close()
        excluded.close()

# --------------------------------------------------------------------------- #
# 1. cascade fallback
# --------------------------------------------------------------------------- #


# --------------------------------------------------------------------------- #
# 2. tier filtering + model pin
# --------------------------------------------------------------------------- #


# --------------------------------------------------------------------------- #
# 3. circuit breaker
# --------------------------------------------------------------------------- #


# --------------------------------------------------------------------------- #
# 4. token bucket
# --------------------------------------------------------------------------- #


# --------------------------------------------------------------------------- #
# 5. all providers exhausted
# --------------------------------------------------------------------------- #


# --------------------------------------------------------------------------- #
# 5b. wall-clock budget (cascade-design §2.2)
# --------------------------------------------------------------------------- #


# --------------------------------------------------------------------------- #
# 9. transport hardening: redirects and proxies must never leak the key
# --------------------------------------------------------------------------- #


def _can_bind_host(host: str) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        try:
            probe.bind((host, 0))
        except OSError:
            return False
    return True


def test_loopback_redirect_to_non_loopback_http_never_contacts_target() -> None:
    # A provider completion endpoint must never redirect: urllib replays the
    # original request headers — including Authorization — against the redirect
    # target, which bypasses the loopback/https transport guard entirely. The
    # redirect must be rejected before any follow-up request is made.
    # 127.0.0.2 is reachable on the loopback interface but is NOT in the
    # transport allowlist (only localhost/127.0.0.1/::1), so it is a genuine
    # non-loopback http origin for the redirect target. Some hosts (macOS)
    # refuse to bind addresses other than 127.0.0.1 on loopback; skip there
    # rather than fake the geometry.
    if not _can_bind_host("127.0.0.2"):
        pytest.skip("host cannot bind an alternate loopback address")
    target = FakeServer([(200, _ok_payload("must never arrive"), 0.0)], host="127.0.0.2")
    redirector = FakeServer([(302, {}, 0.0, {"Location": f"{target.base_url}/chat/completions"})])
    router = Diffundo(
        (_config("p_redirect", redirector, "K_REDIRECT"),),
        pause_timeout_s=0.01,
    )
    try:
        with pytest.raises(AllProvidersFailed) as exc:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert len(redirector.calls) == 1
        assert target.calls == []  # the redirect target was never contacted
        assert target.request_headers == []  # ... so it never saw the key either
        failure = cast(AllProvidersFailed, exc.value)
        error = failure.last_error
        assert error is not None
        error = cast(ProviderError, error)
        assert error.outcome is ProviderOutcome.AUTH_ERROR
        assert "redirect" in error.message
        assert "sk-test-K_REDIRECT" not in str(exc.value)
        assert router.health("p_redirect") is HealthState.DISABLED
    finally:
        redirector.close()
        target.close()


def test_loopback_http_request_bypasses_proxy_and_proxy_never_sees_key(monkeypatch) -> None:
    # A loopback http provider carries the Authorization Bearer in the clear;
    # honoring HTTP_PROXY would forward the request (and the key) to the proxy.
    # Loopback requests must go straight to the address, never via a proxy.
    server = FakeServer([(200, _ok_payload("direct"), 0.0)])
    proxy = FakeServer([(200, _ok_payload("via proxy"), 0.0)])
    for var in (
        "ALL_PROXY",
        "all_proxy",
        "HTTP_PROXY",
        "http_proxy",
        "HTTPS_PROXY",
        "https_proxy",
        "FTP_PROXY",
        "ftp_proxy",
        "NO_PROXY",
        "no_proxy",
    ):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("HTTP_PROXY", proxy.base_url)
    monkeypatch.setenv("http_proxy", proxy.base_url)
    # urllib caches its default opener (with the proxies dict read at build
    # time); reset it so the pre-fix urlopen path re-reads HTTP_PROXY and the
    # canary actually routes through the proxy before the fix.
    monkeypatch.setattr(urllib.request, "_opener", None)
    router = Diffundo((_config("p_proxy", server, "K_PROXY"),))
    try:
        result = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert result.content == "direct"
        assert len(server.calls) == 1  # reached the loopback provider directly
        assert proxy.calls == []  # the proxy never saw the request ...
        assert proxy.request_headers == []  # ... nor the Authorization header
    finally:
        server.close()
        proxy.close()


# --------------------------------------------------------------------------- #
# 10. usage/quota evidence (implementation plan step 3)
# --------------------------------------------------------------------------- #


def test_codex_prose_reply_on_native_tool_lane_is_repairable_not_disabled() -> None:
    provider = ProviderConfig(
        name="codex",
        tier=ProviderTier.FAST,
        base_url="https://example.invalid",
        api_key_env="CODEX_KEY",
        protocol=Protocol.CODEX_RESPONSES,
        model="gpt-5-codex",
        supports_native_tools=True,
    )
    events = [
        {
            "type": "response.output_item.done",
            "item": {
                "type": "message",
                "phase": "commentary",
                "content": [{"type": "output_text", "text": "Let me inspect the repo first."}],
            },
        },
        {
            "type": "response.completed",
            "response": {"usage": {"input_tokens": 10, "output_tokens": 6, "total_tokens": 16}},
        },
    ]
    payload, text, error = _parse_codex_sse(
        provider,
        "\n".join("data: " + json.dumps(e) for e in events),
        "unused",
    )
    assert error is None
    prompt = {
        "messages": [{"role": "user", "content": "check"}],
        "tools": [
            {"name": schema["name"], "parameters": schema["parameters"]} for schema in TOOL_SCHEMAS
        ],
        "tool_choice": "required",
    }
    result = _CodexRawResponse(payload, 0.1, text).to_result(provider, prompt)
    assert result.tool_calls is None
    assert "Let me inspect" in result.content
    with pytest.raises(ValueError):
        _parse_provider_action(result)

    # Through Diffundo.call, a codex prose reply must never trip CONFIG_ERROR / DISABLED.
    router = Diffundo((provider,))
    raw_transport = router._transports[Protocol.CODEX_RESPONSES]

    class _ProseCodexTransport:
        classify_error = staticmethod(raw_transport.classify_error)

        @staticmethod
        def post_sync(*_args: Any, **_kwargs: Any) -> _CodexRawResponse:
            return _CodexRawResponse(payload, 0.1, text)

    router._transports = {
        **router._transports,
        Protocol.CODEX_RESPONSES: cast(Any, _ProseCodexTransport),
    }
    called = asyncio.run(router.call(ProviderTier.FAST, prompt))
    assert called.tool_calls is None
    assert router.health("codex") is HealthState.HEALTHY


def test_consecutive_all_provider_failures_do_not_brick_router() -> None:
    server = FakeServer(
        [
            (500, {"error": {"message": "boom 1"}}, 0.0),
            (500, {"error": {"message": "boom 2"}}, 0.0),
            (500, {"error": {"message": "boom 3"}}, 0.0),
            (500, {"error": {"message": "boom 4"}}, 0.0),
            (200, _ok_payload("recovered"), 0.0),
        ]
    )
    router = Diffundo(
        (_config("p_recover", server, "K_RECOVER", cooldown_s=0.0),),
        pause_timeout_s=0.01,
    )
    try:
        for _ in range(4):
            with pytest.raises(AllProvidersFailed):
                asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        result = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert result.content == "recovered"
        assert len(server.calls) == 5
    finally:
        server.close()


@pytest.mark.parametrize("status", [500, 502, 503, 504])
def test_http_5xx_is_not_real_death_and_recovers_after_cooldown(status: int) -> None:
    err = ProviderError("p", ProviderOutcome.ERROR, f"HTTP {status}: server_error unavailable")
    assert err.is_real_death is False

    server = FakeServer(
        [
            (status, {"error": {"type": "server_error", "message": "Service Unavailable"}}, 0.0),
            (200, _ok_payload("back"), 0.0),
        ]
    )
    router = Diffundo(
        (_config("p_5xx", server, "K_5XX", cooldown_s=0.0),),
        pause_timeout_s=0.01,
    )
    try:
        with pytest.raises(AllProvidersFailed):
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert "p_5xx" not in router._terminal_death_providers
        recovered = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert recovered.content == "back"
        assert len(server.calls) == 2
    finally:
        server.close()


def test_real_death_remains_true_for_dead_endpoint_and_transport_failures() -> None:
    assert ProviderError("p", ProviderOutcome.ERROR, "HTTP 404: not found").is_real_death is True
    assert ProviderError("p", ProviderOutcome.ERROR, "HTTP 410: gone").is_real_death is True
    assert ProviderError("p", ProviderOutcome.AUTH_ERROR, "HTTP 401: bad key").is_real_death is True
    assert ProviderError("p", ProviderOutcome.CONFIG_ERROR, "bad model").is_real_death is True
    assert (
        ProviderError(
            "p", ProviderOutcome.ERROR, "connect failed", ConnectionRefusedError("refused")
        ).is_real_death
        is True
    )
    assert (
        ProviderError(
            "p", ProviderOutcome.ERROR, "dns failed", socket.gaierror("unknown host")
        ).is_real_death
        is True
    )
    assert (
        ProviderError(
            "p", ProviderOutcome.ERROR, "tls failed", ssl.SSLError("verify failed")
        ).is_real_death
        is True
    )


def test_incumbent_timeout_triggers_fallback_without_permanent_terminal_blacklist() -> None:
    pinned = FakeServer([(200, _ok_payload("slow"), 0.15), (200, _ok_payload("recovered"), 0.0)])
    sibling = FakeServer([(200, _ok_payload("sibling", model="m-sib"), 0.0)])
    router = Diffundo(
        (
            _config("pinned", pinned, "K_PIN", model="m-pin", timeout_s=0.04, cooldown_s=0.0),
            _config("sibling", sibling, "K_SIB", model="m-sib", timeout_s=1.0, cooldown_s=0.0),
        ),
        primary_provider="pinned",
        pause_timeout_s=0.01,
    )
    try:
        result = asyncio.run(router.call(ProviderTier.FAST, PROMPT, model="m-pin"))
        assert result.provider == "sibling"
        assert result.fell_back_from == "pinned"
        assert "pinned" not in router._terminal_death_providers
    finally:
        pinned.close()
        sibling.close()


def test_socket_timeout_scales_with_reasoning_effort_and_summary_headroom() -> None:
    server = FakeServer([(200, _ok_payload("ok"), 0.0)])
    seen_timeouts: list[float] = []
    provider = _config(
        "p_max",
        server,
        "K_MAX",
        timeout_s=30.0,
        reasoning_effort="max",
    )
    router = Diffundo((provider,), call_budget_s=360.0)
    base_transport = router._transports[Protocol.CHAT_COMPLETIONS]

    class _SpyTransport:
        classify_error = staticmethod(base_transport.classify_error)

        @staticmethod
        def post_sync(
            owner: Diffundo,
            prov: ProviderConfig,
            prompt: dict[str, Any],
            timeout_s: float,
            on_delta: Any = None,
        ) -> Any:
            seen_timeouts.append(timeout_s)
            if on_delta is None:
                return base_transport.post_sync(owner, prov, prompt, timeout_s)
            return base_transport.post_sync(owner, prov, prompt, timeout_s, on_delta)

    router._transports = {**router._transports, Protocol.CHAT_COMPLETIONS: cast(Any, _SpyTransport)}
    try:
        asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        normal_timeout = seen_timeouts[-1]
        assert normal_timeout == pytest.approx(60.0, abs=1.0)

        # Even with a 30s default timeout (without reasoning_effort), summary_call gets >= 120s.
        plain_provider = _config("p_plain", server, "K_PLAIN", timeout_s=30.0)
        summary_router = Diffundo((plain_provider,), call_budget_s=180.0)
        summary_router._transports = {
            **summary_router._transports,
            Protocol.CHAT_COMPLETIONS: cast(Any, _SpyTransport),
        }
        asyncio.run(summary_router.summary_call(ProviderTier.FAST, PROMPT))
        assert seen_timeouts[-1] == pytest.approx(120.0, abs=1.0)

        asyncio.run(summary_router.summary_call(ProviderTier.FAST, PROMPT, max_call_budget_s=45.0))
        assert seen_timeouts[-1] <= 45.0
        assert seen_timeouts[-1] > 40.0
    finally:
        server.close()


def test_estimate_cost_uses_cached_input_price_and_fallbacks() -> None:
    provider = ProviderConfig(
        name="p_cost",
        tier=ProviderTier.FAST,
        base_url="https://example.invalid",
        api_key_env="K_COST",
        price_per_1m_in=2.0,
        price_per_1m_cached_in=0.5,
        price_per_1m_out=8.0,
    )
    # prompt_tokens + completion_tokens + cached_tokens
    assert _estimate_cost(
        provider,
        {"prompt_tokens": 1_000_000, "completion_tokens": 500_000, "cached_tokens": 600_000},
    ) == pytest.approx(0.4 * 2.0 + 0.6 * 0.5 + 0.5 * 8.0)

    # input_tokens / output_tokens + cached_input_tokens fallback, clamped to prompt
    assert _estimate_cost(
        provider,
        {"input_tokens": 500_000, "output_tokens": 250_000, "cached_input_tokens": 900_000},
    ) == pytest.approx(0.5 * 0.5 + 0.25 * 8.0)

    # prompt_tokens_details.cached_tokens fallback
    assert _estimate_cost(
        provider,
        {
            "prompt_tokens": 1_000_000,
            "completion_tokens": 0,
            "prompt_tokens_details": {"cached_tokens": 250_000},
        },
    ) == pytest.approx(0.75 * 2.0 + 0.25 * 0.5)

    for bad_usage in (
        {"prompt_tokens": 100, "cached_tokens": -1},
        {"prompt_tokens": 100, "cached_tokens": float("nan")},
        {"input_tokens": float("inf"), "output_tokens": 10},
    ):
        with pytest.raises(ValueError):
            _estimate_cost(provider, bad_usage)


def test_tool_call_arguments_deep_recursion_and_lm_missing_arguments_fail_closed() -> None:
    with pytest.raises(ValueError, match="not valid JSON"):
        tool_call_arguments({"function": {"name": "read_batch", "arguments": "[" * 100_000}})

    with pytest.raises(ValueError, match="no arguments object"):
        _CambiumLMMixin._tool_call_part(
            {"id": "c1", "type": "function", "function": {"name": "read_batch"}},
            provider="p",
        )

    part = _CambiumLMMixin._tool_call_part(
        {"id": "c2", "type": "function", "function": {"name": "read_batch", "arguments": "{}"}},
        provider="p",
    )
    assert part["args"] == {}


def test_classify_http_401_retry_after_and_structured_policy_codes() -> None:
    server = FakeServer([(200, _ok_payload("ok"), 0.0)])
    provider = _config("p_http", server, "K_HTTP")
    router = Diffundo((provider,))
    try:
        err = router._classify_http(provider, 401, "unauthorized")
        assert err.outcome is ProviderOutcome.AUTH_ERROR
        assert _parse_retry_after({"Retry-After": "12"}) == 12.0
        assert (
            _structured_error_outcome(
                {"error": {"code": "content_policy_violation"}},
                policy_outcome=ProviderOutcome.REFUSAL,
            )
            is ProviderOutcome.CONTENT_FLAGGED
        )
        assert (
            _structured_error_outcome(
                {"error": {"code": "content_policy"}},
                policy_outcome=ProviderOutcome.REFUSAL,
            )
            is ProviderOutcome.REFUSAL
        )
    finally:
        server.close()


def test_pinned_provider_honors_explicit_model_override_and_lease() -> None:
    server = FakeServer(
        [
            (200, _ok_payload("turn 1"), 0.0),
            (200, _ok_payload("turn 2", model="glm-5.3-flash"), 0.0),
        ]
    )
    providers = (_config("zai", server, "ZAI_KEY", model="glm-4.7"),)
    router = Diffundo(providers, primary_provider="zai", pause_timeout_s=0.01)
    try:
        res1 = asyncio.run(router.call(ProviderTier.FAST, PROMPT, model="glm-5.3-flash"))
        assert server.calls[0]["model"] == "glm-5.3-flash"
        assert res1.provider == "zai"
        assert res1.model == "glm-5.3-flash"
        assert router.declared_model("zai") == "glm-5.3-flash"

        router.bind_provider("zai", res1.model, root_task_id="t1")
        assert router.provider_lease is not None
        assert router.provider_lease.model == "glm-5.3-flash"

        res2 = asyncio.run(router.call(ProviderTier.FAST, PROMPT, model="glm-5.3-flash"))
        assert server.calls[1]["model"] == "glm-5.3-flash"
        assert res2.model == "glm-5.3-flash"
    finally:
        server.close()

    # Codex Responses wire body + transport honor explicit model override when pinned.
    codex_provider = ProviderConfig(
        name="codex",
        tier=ProviderTier.FAST,
        base_url="https://example.invalid",
        api_key_env="CODEX_KEY",
        protocol=Protocol.CODEX_RESPONSES,
        model="gpt-5-codex",
    )
    assert _codex_request_body(codex_provider, PROMPT, model="gpt-5.3-codex")["model"] == (
        "gpt-5.3-codex"
    )
    codex_router = Diffundo((codex_provider,), primary_provider="codex", pause_timeout_s=0.01)
    seen_codex_bodies: list[dict[str, Any]] = []
    raw_codex_transport = codex_router._transports[Protocol.CODEX_RESPONSES]

    class _RecordingCodexTransport:
        classify_error = staticmethod(raw_codex_transport.classify_error)

        @staticmethod
        def post_sync(
            _owner: Diffundo,
            prov: ProviderConfig,
            prompt: dict[str, Any],
            _timeout_s: float,
            _on_delta: Any = None,
        ) -> _CodexRawResponse:
            body = _codex_request_body(prov, prompt)
            seen_codex_bodies.append(body)
            return _CodexRawResponse(
                {
                    "response": {
                        "model": body["model"],
                        "output": [
                            {
                                "type": "message",
                                "phase": "final_answer",
                                "content": [{"type": "output_text", "text": "ok"}],
                            }
                        ],
                        "usage": {"input_tokens": 5, "output_tokens": 2, "total_tokens": 7},
                    }
                },
                0.05,
                "ok",
            )

    codex_router._transports = {
        **codex_router._transports,
        Protocol.CODEX_RESPONSES: cast(Any, _RecordingCodexTransport),
    }
    codex_res = asyncio.run(
        codex_router.call(ProviderTier.FAST, PROMPT, model="gpt-5.3-codex")
    )
    assert seen_codex_bodies[0]["model"] == "gpt-5.3-codex"
    assert codex_res.model == "gpt-5.3-codex"

    # Without a pinned provider and allow_model_substitution=False, strict matching still fails.
    unpinned_server = FakeServer([(200, _ok_payload("unused"), 0.0)])
    unpinned = Diffundo(
        (_config("zai", unpinned_server, "ZAI_KEY", model="glm-4.7"),),
        pause_timeout_s=0.01,
    )
    try:
        with pytest.raises(AllProvidersFailed):
            asyncio.run(unpinned.call(ProviderTier.FAST, PROMPT, model="glm-5.3-flash"))
        assert unpinned_server.calls == []
    finally:
        unpinned_server.close()


@pytest.mark.parametrize(
    ("effort", "expected_timeout"),
    [
        (None, 30.0),
        ("low", 30.0),
        ("medium", 45.0),
        ("high", 60.0),
        ("max", 60.0),
        ("xhigh", 90.0),
        (" XHIGH ", 90.0),
    ],
)
def test_reasoning_effort_timeout_scaling_covers_xhigh_and_case_folding(
    effort: str | None, expected_timeout: float
) -> None:
    server = FakeServer([(200, _ok_payload("ok"), 0.0)])
    seen_timeouts: list[float] = []
    provider = _config(
        "p_effort",
        server,
        "K_EFFORT",
        timeout_s=30.0,
        reasoning_effort=effort,
    )
    router = Diffundo((provider,), call_budget_s=360.0)
    base_transport = router._transports[Protocol.CHAT_COMPLETIONS]

    class _SpyTransport:
        classify_error = staticmethod(base_transport.classify_error)

        @staticmethod
        def post_sync(
            owner: Diffundo,
            prov: ProviderConfig,
            prompt: dict[str, Any],
            timeout_s: float,
            on_delta: Any = None,
        ) -> Any:
            seen_timeouts.append(timeout_s)
            if on_delta is None:
                return base_transport.post_sync(owner, prov, prompt, timeout_s)
            return base_transport.post_sync(owner, prov, prompt, timeout_s, on_delta)

    router._transports = {**router._transports, Protocol.CHAT_COMPLETIONS: cast(Any, _SpyTransport)}
    try:
        asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert seen_timeouts[-1] == pytest.approx(expected_timeout, abs=1.0)
    finally:
        server.close()


def test_streaming_idle_vs_total_timeout_semantics() -> None:
    """Active SSE streams survive past timeout_s; stalled sockets and hard budgets still cut off."""
    mode = ["active"]
    stop_drip = threading.Event()

    class _SSEHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length") or 0)
            if length:
                self.rfile.read(length)
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Connection", "close")
            self.end_headers()
            try:
                if mode[0] == "active":
                    chunks = [
                        {"choices": [{"index": 0, "delta": {"content": "hel"}}]},
                        {"choices": [{"index": 0, "delta": {"content": "lo"}}]},
                        {"choices": [{"index": 0, "delta": {"content": " "}}]},
                        {"choices": [{"index": 0, "delta": {"content": "world"}}]},
                        {
                            "choices": [
                                {"index": 0, "delta": {}, "finish_reason": "stop"}
                            ]
                        },
                    ]
                    for chunk in chunks:
                        self.wfile.write(f"data: {json.dumps(chunk)}\n\n".encode())
                        self.wfile.flush()
                        time.sleep(0.04)
                    self.wfile.write(b"data: [DONE]\n\n")
                    self.wfile.flush()
                elif mode[0] == "stall":
                    first = {"choices": [{"index": 0, "delta": {"content": "partial"}}]}
                    self.wfile.write(f"data: {json.dumps(first)}\n\n".encode())
                    self.wfile.flush()
                    stop_drip.wait(timeout=0.35)
                else:
                    for _ in range(20):
                        if stop_drip.is_set():
                            break
                        chunk = {"choices": [{"index": 0, "delta": {"content": "."}}]}
                        self.wfile.write(f"data: {json.dumps(chunk)}\n\n".encode())
                        self.wfile.flush()
                        time.sleep(0.03)
            except OSError:
                pass

        def log_message(self, format: str, *args: object) -> None:
            pass

    httpd = HTTPServer(("127.0.0.1", 0), _SSEHandler)
    thread = threading.Thread(
        target=httpd.serve_forever, kwargs={"poll_interval": 0.005}, daemon=True
    )
    thread.start()
    base_url = f"http://127.0.0.1:{httpd.server_port}"

    def _provider(timeout_s: float) -> ProviderConfig:
        return ProviderConfig(
            name="sse",
            tier=ProviderTier.FAST,
            base_url=base_url,
            api_key_env="K_SSE",
            api_key="test-key",
            timeout_s=timeout_s,
            max_retries=0,
            cooldown_s=0.0,
            model="m-sse",
        )

    try:
        # 1. Active stream (~0.20s total) succeeds even though timeout_s is 0.09s.
        mode[0] = "active"
        router_ok = Diffundo((_provider(0.09),), call_budget_s=2.0, pause_timeout_s=0.01)
        result = asyncio.run(router_ok.call(ProviderTier.FAST, PROMPT))
        assert result.content == "hello world"

        # 2. Mid-stream silent stall fails fast near idle timeout (~0.08s), well before 2.0s budget.
        mode[0] = "stall"
        stop_drip.clear()
        router_stall = Diffundo((_provider(0.08),), call_budget_s=2.0, pause_timeout_s=0.01)

        async def _call_and_release(router: Diffundo) -> Any:
            try:
                return await router.call(ProviderTier.FAST, PROMPT)
            finally:
                stop_drip.set()

        started = time.monotonic()
        with pytest.raises(AllProvidersFailed) as exc_stall:
            asyncio.run(_call_and_release(router_stall))
        elapsed = time.monotonic() - started
        assert elapsed < 0.6
        assert isinstance(exc_stall.value.last_error, ProviderError)
        assert exc_stall.value.last_error.outcome is ProviderOutcome.TIMEOUT

        # 3. Endless slow-drip stream still hits the hard call_budget_s deadline.
        mode[0] = "drip"
        stop_drip.clear()
        router_drip = Diffundo((_provider(0.10),), call_budget_s=0.18, pause_timeout_s=0.01)
        with pytest.raises(AllProvidersFailed) as exc_drip:
            asyncio.run(_call_and_release(router_drip))
        assert isinstance(exc_drip.value.last_error, ProviderError)
        assert exc_drip.value.last_error.outcome is ProviderOutcome.TIMEOUT
        assert exc_drip.value.last_error.budget_exhausted is True
    finally:
        stop_drip.set()
        httpd.shutdown()
        httpd.server_close()
        thread.join()


def test_stream_progress_reports_function_call_argument_deltas() -> None:
    seen: list[tuple[str, str]] = []
    _codex_stream_progress(
        {"type": "response.function_call_arguments.delta", "delta": '{"path":"a.py"}'},
        lambda phase, text: seen.append((phase, text)),
    )
    _chat_stream_progress(
        {
            "choices": [
                {
                    "delta": {
                        "tool_calls": [{"index": 0, "function": {"arguments": '{"x":1}'}}]
                    }
                }
            ]
        },
        lambda phase, text: seen.append((phase, text)),
    )
    assert seen == [("streaming", '{"path":"a.py"}'), ("streaming", '{"x":1}')]


def test_summary_call_preserves_session_id_on_same_provider_and_mints_on_fallback() -> None:
    codex_a = ProviderConfig(
        name="codex-a",
        tier=ProviderTier.FAST,
        base_url="",
        api_key_env="",
        auth=AuthMode.CODEX_CHATGPT,
        protocol=Protocol.CODEX_RESPONSES,
        model="gpt-6-luna",
        priority=0,
        cooldown_s=0.0,
    )
    codex_b = ProviderConfig(
        name="codex-b",
        tier=ProviderTier.FAST,
        base_url="",
        api_key_env="",
        auth=AuthMode.CODEX_CHATGPT,
        protocol=Protocol.CODEX_RESPONSES,
        model="gpt-6-mini",
        priority=1,
        cooldown_s=0.0,
    )
    router = Diffundo(
        (codex_a, codex_b),
        primary_provider="codex-a",
        credential_source=CredentialSource("tok"),
        pause_timeout_s=0.01,
    )
    seen_calls: list[tuple[str, str]] = []
    fail_primary_summary = [False]
    raw_codex_transport = router._transports[Protocol.CODEX_RESPONSES]

    class _SessionSpyTransport:
        classify_error = staticmethod(raw_codex_transport.classify_error)

        @staticmethod
        def post_sync(
            owner: Diffundo,
            prov: ProviderConfig,
            _prompt: dict[str, Any],
            _timeout_s: float,
            _on_delta: Any = None,
        ) -> _CodexRawResponse:
            seen_calls.append((prov.name, owner._codex_session_id))
            if fail_primary_summary[0] and prov.name == "codex-a":
                raise ProviderError(prov.name, ProviderOutcome.ERROR, "primary busy")
            return _CodexRawResponse(
                {
                    "response": {
                        "model": prov.model,
                        "output": [
                            {
                                "type": "message",
                                "phase": "final_answer",
                                "content": [{"type": "output_text", "text": "ok"}],
                            }
                        ],
                        "usage": {"input_tokens": 5, "output_tokens": 2, "total_tokens": 7},
                    }
                },
                0.01,
                "ok",
            )

    router._transports = {
        **router._transports,
        Protocol.CODEX_RESPONSES: cast(Any, _SessionSpyTransport),
    }

    asyncio.run(router.call(ProviderTier.FAST, PROMPT))
    asyncio.run(router.summary_call(ProviderTier.FAST, PROMPT, allow_model_substitution=True))
    assert seen_calls[0][0] == "codex-a"
    assert seen_calls[1] == seen_calls[0]
    parent_session = router._codex_session_id

    fail_primary_summary[0] = True
    fallback_result = asyncio.run(
        router.summary_call(ProviderTier.FAST, PROMPT, allow_model_substitution=True)
    )
    assert fallback_result.provider == "codex-b"
    assert seen_calls[-1][0] == "codex-b"
    assert seen_calls[-1][1] != parent_session
    assert router._codex_session_id == parent_session


def test_chat_completions_provider_config_accepts_and_validates_reasoning_effort(
    tmp_path: Any,
) -> None:
    from cambium.provider_config import load_providers

    valid_path = tmp_path / "valid.json"
    valid_path.write_text(
        json.dumps(
            {
                "providers": [
                    {
                        "name": "zai",
                        "tier": "strong",
                        "protocol": "chat_completions",
                        "base_url": "http://127.0.0.1:8080/v1",
                        "api_key_env": "CAMBIUM_PROVIDER_ZAI_API_KEY",
                        "model": "glm-5.4",
                        "reasoning_effort": "  low  ",
                    },
                    {
                        "name": "codex",
                        "tier": "strong",
                        "auth": "codex_chatgpt",
                        "protocol": "codex_responses",
                        "model": "gpt-6-luna",
                        "reasoning_effort": "max",
                    },
                ]
            }
        ),
        encoding="utf-8",
    )
    providers = load_providers(valid_path)
    by_name = {provider.name: provider for provider in providers}
    assert by_name["zai"].protocol is Protocol.CHAT_COMPLETIONS
    assert by_name["zai"].reasoning_effort == "low"
    assert by_name["codex"].protocol is Protocol.CODEX_RESPONSES
    assert by_name["codex"].reasoning_effort == "max"

    for bad_effort in ("", "   ", 123, True):
        invalid_path = tmp_path / "invalid.json"
        invalid_path.write_text(
            json.dumps(
                {
                    "providers": [
                        {
                            "name": "zai",
                            "tier": "strong",
                            "protocol": "chat_completions",
                            "base_url": "http://127.0.0.1:8080/v1",
                            "api_key_env": "CAMBIUM_PROVIDER_ZAI_API_KEY",
                            "model": "glm-5.4",
                            "reasoning_effort": bad_effort,
                        }
                    ]
                }
            ),
            encoding="utf-8",
        )
        loaded_invalid = load_providers(invalid_path)
        assert list(loaded_invalid) == []
        quarantine_file = tmp_path / "invalid.json.quarantine"
        assert quarantine_file.is_file()
        assert "reasoning_effort" in quarantine_file.read_text(encoding="utf-8")


def test_chat_completions_and_codex_reasoning_effort_wire_serialization() -> None:
    from cambium.diffundo import _ChatCompletionsTransport

    chat_default = ProviderConfig(
        name="zai",
        tier=ProviderTier.STRONG,
        base_url="http://127.0.0.1:8080/v1",
        api_key_env="KEY",
        model="glm-5.4",
        protocol=Protocol.CHAT_COMPLETIONS,
    )
    body_without_effort = _ChatCompletionsTransport._build_body(chat_default, PROMPT)
    assert "reasoning_effort" not in body_without_effort
    assert "reasoning" not in body_without_effort

    chat_low = chat_default.with_reasoning_effort("low")
    assert chat_default.reasoning_effort is None
    assert chat_low.reasoning_effort == "low"
    body_with_effort = _ChatCompletionsTransport._build_body(chat_low, PROMPT)
    assert body_with_effort["reasoning_effort"] == "low"
    assert "reasoning" not in body_with_effort

    codex_low = ProviderConfig(
        name="codex",
        tier=ProviderTier.STRONG,
        base_url="",
        api_key_env="",
        auth=AuthMode.CODEX_CHATGPT,
        protocol=Protocol.CODEX_RESPONSES,
        model="gpt-6-luna",
        reasoning_effort="low",
    )
    codex_body = _codex_request_body(codex_low, PROMPT)
    assert codex_body["reasoning"] == {"effort": "low"}
    assert "reasoning_effort" not in codex_body


def test_apply_fanout_reasoning_effort_overrides_provider_config() -> None:
    from cambium.worker_config import apply_fanout_reasoning_effort

    base = ProviderConfig(
        name="zai",
        tier=ProviderTier.STRONG,
        base_url="http://127.0.0.1:8080/v1",
        api_key_env="KEY",
        model="glm-5.4",
        protocol=Protocol.CHAT_COMPLETIONS,
    )
    assert apply_fanout_reasoning_effort([base], None) == [base]
    assert apply_fanout_reasoning_effort([base], {"tier": "strong", "model": "glm-5.4"}) == [base]

    overridden = apply_fanout_reasoning_effort(
        [base],
        {"tier": "strong", "model": "glm-5.4", "reasoning_effort": "  low  "},
    )
    assert len(overridden) == 1
    assert overridden[0].reasoning_effort == "low"
    assert base.reasoning_effort is None

    with pytest.raises(ValueError, match="fanout_config.reasoning_effort"):
        apply_fanout_reasoning_effort([base], {"reasoning_effort": "   "})


@pytest.mark.parametrize(
    ("configured", "capped"),
    [
        (None, "low"),
        ("", "low"),
        ("low", "low"),
        ("medium", "low"),
        ("max", "low"),
        ("xhigh", "low"),
        ("none", "none"),
        (" NONE ", "none"),
    ],
)
def test_summary_reasoning_effort_caps_at_low_and_never_raises_none(
    configured: str | None, capped: str
) -> None:
    assert summary_reasoning_effort(configured) == capped
    assert summary_reasoning_effort(capped) == capped


@pytest.mark.parametrize(
    ("configured", "summary_effort"),
    [(None, "low"), ("max", "low"), ("xhigh", "low"), ("none", "none")],
)
def test_summary_call_chat_caps_reasoning_effort_and_leaves_coding_calls_unchanged(
    configured: str | None, summary_effort: str
) -> None:
    server = FakeServer([(200, _ok_payload("ok"), 0.0)])
    provider = _config("zai", server, "K_SUMMARY_EFFORT", reasoning_effort=configured)
    router = Diffundo((provider,))
    try:
        asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        asyncio.run(router.summary_call(ProviderTier.FAST, PROMPT))
        asyncio.run(router.call(ProviderTier.FAST, PROMPT))
    finally:
        server.close()

    coding_body, summary_body, next_coding_body = server.calls
    assert coding_body.get("reasoning_effort") == configured
    assert summary_body["reasoning_effort"] == summary_effort
    assert next_coding_body == coding_body
    # Effort is the only wire difference, and the parent's config is untouched.
    assert {k: v for k, v in summary_body.items() if k != "reasoning_effort"} == {
        k: v for k, v in coding_body.items() if k != "reasoning_effort"
    }
    assert router.router_config_snapshot().providers == (provider,)


_CODEX_COMPLETED_SSE = (
    b'data: {"type":"response.completed","response":{"model":"gpt-6-luna","output":'
    b'[{"type":"message","phase":"final_answer","content":'
    b'[{"type":"output_text","text":"ok"}]}],'
    b'"usage":{"input_tokens":5,"output_tokens":2,"total_tokens":7}}}\n\n'
)
_CODEX_LOW_EFFORT_UPDATE = {"type": "configuration_update", "reasoning": {"effort": "low"}}


@pytest.mark.parametrize(
    ("configured", "lowered"),
    [("xhigh", True), (None, True), ("low", False), ("none", False)],
)
def test_summary_call_codex_lowers_effort_in_band_on_the_parent_session(
    configured: str | None, lowered: bool
) -> None:
    server = FakeServer(
        [(200, _CODEX_COMPLETED_SSE, 0.0, {"Content-Type": "text/event-stream"})]
    )

    def codex(name: str, priority: int) -> ProviderConfig:
        return ProviderConfig(
            name=name,
            tier=ProviderTier.FAST,
            base_url="",
            api_key_env="",
            auth=AuthMode.CODEX_CHATGPT,
            protocol=Protocol.CODEX_RESPONSES,
            model="gpt-6-luna",
            priority=priority,
            cooldown_s=0.0,
            max_retries=0,
            reasoning_effort=configured,
        )

    router = Diffundo(
        (codex("codex-a", 0), codex("codex-b", 1)),
        primary_provider="codex-a",
        credential_source=CredentialSource("tok"),
        codex_profile={"api_origin": server.base_url, "api_path": "/responses"},
        pause_timeout_s=0.01,
    )
    sessions: list[tuple[str, str]] = []
    fail_primary = [False]
    wire_transport = router._transports[Protocol.CODEX_RESPONSES]

    class _SessionSpyTransport:
        classify_error = staticmethod(wire_transport.classify_error)

        @staticmethod
        def post_sync(
            owner: Diffundo,
            prov: ProviderConfig,
            prompt: dict[str, Any],
            timeout_s: float,
            on_delta: Any = None,
        ) -> Any:
            sessions.append((prov.name, owner.codex_session_id))
            if fail_primary[0] and prov.name == "codex-a":
                raise ProviderError(prov.name, ProviderOutcome.ERROR, "primary busy")
            return wire_transport.post_sync(owner, prov, prompt, timeout_s, on_delta)

    router._transports = {
        **router._transports,
        Protocol.CODEX_RESPONSES: cast(Any, _SessionSpyTransport),
    }
    prompt = {
        "messages": [
            {"role": "system", "content": "stable head"},
            {"role": "user", "content": "first"},
            {"role": "assistant", "content": "reply"},
            {"role": "user", "content": "summarize"},
        ]
    }
    try:
        asyncio.run(router.call(ProviderTier.FAST, prompt))
        coding_body = server.calls[-1]
        asyncio.run(router.summary_call(ProviderTier.FAST, prompt))
        summary_body = server.calls[-1]
        parent_session = router.codex_session_id

        fail_primary[0] = True
        fallback = asyncio.run(router.summary_call(ProviderTier.FAST, prompt))
        fail_primary[0] = False
        asyncio.run(router.call(ProviderTier.FAST, prompt))
        next_coding_body = server.calls[-1]
    finally:
        server.close()

    expected_reasoning = {"effort": configured} if configured else None
    assert coding_body.get("reasoning") == expected_reasoning
    # The top-level reasoning field (part of the cached request head) is unchanged.
    assert summary_body.get("reasoning") == expected_reasoning
    if lowered:
        assert summary_body["input"][-2] == _CODEX_LOW_EFFORT_UPDATE
        assert summary_body["input"][-1] == coding_body["input"][-1]
        without_update = {
            **summary_body,
            "input": summary_body["input"][:-2] + summary_body["input"][-1:],
        }
        assert without_update == coding_body
    else:
        assert summary_body == coding_body
    assert _CODEX_LOW_EFFORT_UPDATE not in coding_body["input"]
    assert next_coding_body == coding_body

    # Same provider: the summary reuses the parent's warm session id.
    assert sessions[0] == sessions[1] == ("codex-a", parent_session)
    # Fallback: a fresh id is minted on the clone only.
    assert fallback.provider == "codex-b"
    assert sessions[3][0] == "codex-b"
    assert sessions[3][1] != parent_session
    assert router.codex_session_id == parent_session
    assert sessions[4] == ("codex-a", parent_session)


def test_codex_summary_low_effort_with_empty_input_uses_top_level_reasoning() -> None:
    provider = ProviderConfig(
        name="codex",
        tier=ProviderTier.STRONG,
        base_url="",
        api_key_env="",
        auth=AuthMode.CODEX_CHATGPT,
        protocol=Protocol.CODEX_RESPONSES,
        model="gpt-6-luna",
        reasoning_effort="xhigh",
    )
    empty = {"messages": []}
    assert _codex_request_body(provider, empty)["reasoning"] == {"effort": "xhigh"}
    body = _codex_request_body(provider, empty, summary_low_effort=True)
    assert body["input"] == []
    assert body["reasoning"] == {"effort": "low"}
    # Without the flag a non-empty request carries no configuration_update.
    assert _CODEX_LOW_EFFORT_UPDATE not in _codex_request_body(provider, PROMPT)["input"]


def test_router_config_snapshot_returns_exact_config_fields() -> None:
    providers = (
        ProviderConfig(
            name="a",
            tier=ProviderTier.FAST,
            base_url="http://127.0.0.1:1/v1",
            api_key_env="K_SNAPSHOT_A",
            reasoning_effort="xhigh",
        ),
        ProviderConfig(
            name="b",
            tier=ProviderTier.STRONG,
            base_url="http://127.0.0.1:1/v1",
            api_key_env="K_SNAPSHOT_B",
        ),
    )
    router = Diffundo(
        providers,
        call_budget_s=42.0,
        pause_timeout_s=0.25,
        breaker_window_size=7,
        breaker_failure_threshold=0.75,
        open_backoff_base=3.0,
        retry_base_delay_s=0.5,
    )
    snapshot = router.router_config_snapshot()
    assert snapshot == RouterConfigSnapshot(
        providers=providers,
        call_budget_s=42.0,
        pause_timeout_s=0.25,
        breaker_window_size=7,
        breaker_failure_threshold=0.75,
        open_backoff_base=3.0,
        retry_base_delay_s=0.5,
    )
    with pytest.raises(FrozenInstanceError):
        snapshot.call_budget_s = 1.0  # type: ignore[misc]


# Each layer may import only the Diffundo layers listed for it.
_DIFFUNDO_LAYERS = {
    "diffundo_types": frozenset(),
    "diffundo_errors": frozenset({"diffundo_types"}),
    "diffundo_wire": frozenset({"diffundo_types", "diffundo_errors"}),
    "diffundo": frozenset({"diffundo_types", "diffundo_errors", "diffundo_wire"}),
    "lm": frozenset({"diffundo"}),
}


def _is_private(name: str) -> bool:
    return name.startswith("_") and not name.startswith("__")


def _private_access(node: ast.AST) -> tuple[str, str] | None:
    """Return (object name, private attribute) for ``obj._x`` or ``getattr(obj, "_x")``."""
    if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name):
        owner, attribute = node.value.id, node.attr
    elif (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "getattr"
        and len(node.args) >= 2
        and isinstance(node.args[0], ast.Name)
        and isinstance(node.args[1], ast.Constant)
        and isinstance(node.args[1].value, str)
    ):
        owner, attribute = node.args[0].id, node.args[1].value
    else:
        return None
    if owner in {"self", "cls"} or not _is_private(attribute):
        return None
    return owner, attribute


def test_diffundo_layers_are_acyclic_and_cross_only_public_seams() -> None:
    import cambium.diffundo as diffundo_module

    package = Path(diffundo_module.__file__).parent
    layered = set(_DIFFUNDO_LAYERS)
    private_accesses: set[tuple[str, str, str]] = set()
    for name, allowed in _DIFFUNDO_LAYERS.items():
        tree = ast.parse((package / f"{name}.py").read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported = [alias.name.removeprefix("cambium.") for alias in node.names]
                assert not layered.intersection(imported), (name, imported)
                assert not any(item.split(".")[0] == "ui" for item in imported), (name, imported)
            elif isinstance(node, ast.ImportFrom):
                if node.level == 0 and not (node.module or "").startswith("cambium"):
                    continue
                module = (node.module or "").removeprefix("cambium.")
                names = [alias.name for alias in node.names]
                assert module.split(".")[0] != "ui", (name, module)
                assert not (layered - allowed).intersection({module, *names}), (name, module, names)
                assert not [item for item in names if _is_private(item)], (name, module, names)
            else:
                access = _private_access(node)
                # lm.py is in scope only for how it reads its router.
                if access is not None and (name != "lm" or access[0] == "diffundo"):
                    private_accesses.add((name, *access))
    # The summary clone initializes itself; that call is the one sanctioned seam.
    assert private_accesses == {("diffundo", "summary", "_init_as_summary_clone")}
def test_default_pause_timeout_waits_out_shared_transient_429_cooldown(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from cambium.provider_scheduler import QuotaLedger

    monkeypatch.setenv("TEST_ZAI_KEY", "sk-test-zai")
    ledger = QuotaLedger(tmp_path / "provider-quota.db")
    server = FakeServer([{"status": 200, "body": _ok_payload("ok")}])
    try:
        prov = _config("zai-shared", server, "TEST_ZAI_KEY")
        # Simulate Worker 1 recording a 0.65s shared SQLite cooldown (> old 0.5s cliff).
        ledger.record_cooldown(
            "zai-shared", cooldown_until=time.time() + 0.65, reason="rate_limited"
        )
        sibling = Diffundo((prov,), quota_ledger=ledger)
        result = asyncio.run(sibling.call(ProviderTier.FAST, PROMPT, call_budget_s=5.0))
        assert result.text == "ok"
        assert len(server.requests) == 1
    finally:
        server.close()
