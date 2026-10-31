"""Loopback transport, retry/pinning, summary ownership and HTTP containment."""

from __future__ import annotations

import asyncio
import json
import socket
import time
import urllib.error
import urllib.request
from typing import Any, cast

import pytest
from diffundo_helpers import PROMPT, FakeServer, _config, _error_payload, _ok_payload

from cambium import diffundo as diffundo_module
from cambium.diffundo import (
    AllProvidersFailed,
    CallResult,
    Diffundo,
    HealthState,
    ProviderConfig,
    ProviderError,
    ProviderOutcome,
    ProviderTier,
)


def _sse(*events: dict[str, Any]) -> bytes:
    return (
        b"".join(b"data: " + json.dumps(event).encode("utf-8") + b"\n\n" for event in events)
        + b"data: [DONE]\n\n"
    )


def _sse_without_done(*events: dict[str, Any]) -> bytes:
    return b"".join(b"data: " + json.dumps(event).encode("utf-8") + b"\n\n" for event in events)


STATIC_HEAD = {
    "messages": [{"role": "system", "content": "You are a coding assistant.\nBe précis.\n"}]
}


def test_chat_completions_stream_eof_before_terminal_is_rejected() -> None:
    stream = _sse_without_done(
        {
            "model": "m-partial",
            "choices": [{"index": 0, "delta": {"content": "partial"}}],
        }
    )
    server = FakeServer([(200, stream, 0.0, {"Content-Type": "text/event-stream"})])
    router = Diffundo((_config("p_partial", server, "K_PARTIAL", model="m-partial"),))
    statuses: list[dict[str, Any]] = []
    try:
        with pytest.raises(AllProvidersFailed) as raised:
            asyncio.run(
                router.call(
                    ProviderTier.FAST,
                    PROMPT,
                    on_status=lambda event: statuses.append(dict(event)),
                )
            )
        error = cast(ProviderError, raised.value.last_error)
        assert error.outcome is ProviderOutcome.ERROR
        assert "malformed" in error.message.casefold()
        assert "stream" in error.message.casefold()
        assert router.health("p_partial") is HealthState.COOLDOWN
        assert len(server.calls) == 1
        assert [event["kind"] for event in statuses] == [
            "provider_attempt",
            "provider_failed",
        ]
        assert statuses[-1]["outcome"] == ProviderOutcome.ERROR.value
    finally:
        server.close()


def test_chat_completions_stream_with_terminal_reason_succeeds() -> None:
    stream = _sse(
        {
            "model": "m-complete",
            "choices": [{"index": 0, "delta": {"content": "complete"}}],
        },
        {
            "model": "m-complete",
            "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
        },
    )
    server = FakeServer([(200, stream, 0.0, {"Content-Type": "text/event-stream"})])
    router = Diffundo((_config("p_complete", server, "K_COMPLETE", model="m-complete"),))
    try:
        result = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert result.provider == "p_complete"
        assert result.model == "m-complete"
        assert result.content == "complete"
        assert result.tool_calls is None
        assert router.health("p_complete") is HealthState.HEALTHY
    finally:
        server.close()


# --------------------------------------------------------------------------- #
# 1. cascade fallback
# --------------------------------------------------------------------------- #


def test_pinned_429_retry_after_does_not_trigger_fallback() -> None:
    limited = FakeServer([(429, _error_payload("busy"), 0.0, {"Retry-After": "60"})])
    sibling = FakeServer([(200, _ok_payload("must not serve", model="m-sibling"), 0.0)])
    router = Diffundo(
        (
            _config("p_limited", limited, "K_LIMITED_PIN", model="m-pinned"),
            _config("p_sibling", sibling, "K_429_SIBLING", model="m-sibling"),
        ),
        primary_provider="p_limited",
        pause_timeout_s=0.01,
    )
    try:
        with pytest.raises(AllProvidersFailed) as raised:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT, model="m-pinned"))
        error = cast(ProviderError, raised.value.last_error)
        assert error.retry_after_s == 60.0
        assert error.is_real_death is False
        assert sibling.calls == []
    finally:
        limited.close()
        sibling.close()


# --------------------------------------------------------------------------- #
# 2. tier filtering + model pin
# --------------------------------------------------------------------------- #


def test_model_pin_does_not_authorize_provider_global_substitution() -> None:
    """A provider opt-in cannot override a task's exact-model pin."""
    bad = FakeServer([(500, _error_payload("boom"), 0.0)])
    sibling = FakeServer([(200, _ok_payload("must not serve", model="m-other"), 0.0)])
    router = Diffundo(
        (
            _config("p_pinned", bad, "K_PINNED", model="m2"),
            _config(
                "p_substitute",
                sibling,
                "K_SUBSTITUTE",
                model="m-other",
                allow_model_substitution=True,
            ),
        ),
        pause_timeout_s=0.01,
    )
    try:
        with pytest.raises(AllProvidersFailed):
            asyncio.run(router.call(ProviderTier.FAST, PROMPT, model="m2"))
        assert len(bad.calls) == 1
        assert sibling.calls == []
    finally:
        bad.close()
        sibling.close()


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


def test_summary_call_keeps_headroom_and_honors_wall_cap(monkeypatch) -> None:
    provider = ProviderConfig(
        name="p_summary_budget",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1:1",
        api_key_env="K_SUMMARY_BUDGET",
        api_key="sk-test-summary-budget",
        model="summary-model",
    )
    router = Diffundo(
        (provider,),
        call_budget_s=0.05,
        summary_call_budget_s=0.2,
        pause_timeout_s=0.0,
    )
    observed: list[float] = []
    monkeypatch.setattr(diffundo_module.time, "monotonic", lambda: 100.0)

    async def capture_attempt(
        _self: Diffundo,
        _provider: ProviderConfig,
        _prompt: dict[str, Any],
        *,
        deadline: float | None = None,
        on_delta: Any = None,
    ) -> CallResult:
        del on_delta
        assert deadline is not None
        observed.append(deadline - time.monotonic())
        return CallResult(
            provider=_provider.name,
            model=_provider.model,
            tier=_provider.tier,
            content="ok",
            latency_s=0.0,
            usage={"total_tokens": 1},
        )

    monkeypatch.setattr(Diffundo, "_attempt", capture_attempt)
    asyncio.run(router.summary_call(ProviderTier.FAST, PROMPT, max_call_budget_s=1.0))
    asyncio.run(router.summary_call(ProviderTier.FAST, PROMPT, max_call_budget_s=0.07))

    assert len(observed) == 2
    # Summary calls retain their configured headroom when the cap permits it.
    assert observed[0] == pytest.approx(0.2)
    # A short worker-wall cap bounds the larger summary budget.
    assert observed[1] == pytest.approx(0.07)


def test_summary_fallback_does_not_rebind_coding_provider(monkeypatch) -> None:
    primary = ProviderConfig(
        name="summary-primary",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1:1",
        api_key_env="K_SUMMARY_PRIMARY",
        api_key="sk-test-summary-primary",
        model="primary-model",
    )
    sibling = ProviderConfig(
        name="summary-sibling",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1:2",
        api_key_env="K_SUMMARY_SIBLING",
        api_key="sk-test-summary-sibling",
        model="sibling-model",
        allow_model_substitution=True,
    )
    router = Diffundo(
        (primary, sibling),
        primary_provider=primary.name,
        pause_timeout_s=0.0,
    )
    attempts: list[str] = []

    async def scripted_attempt(
        _self: Diffundo,
        provider: ProviderConfig,
        _prompt: dict[str, Any],
        *,
        deadline: float | None = None,
        on_delta: Any = None,
    ) -> CallResult:
        del deadline, on_delta
        attempts.append(provider.name)
        if provider.name == primary.name and attempts.count(primary.name) == 2:
            _self._record_failure(provider)
            raise ProviderError(
                provider.name,
                ProviderOutcome.ERROR,
                "connection refused",
                ConnectionRefusedError("summary endpoint unavailable"),
            )
        _self._record_success(provider)
        return CallResult(
            provider=provider.name,
            model=provider.model,
            tier=provider.tier,
            content="ok",
            latency_s=0.0,
            usage={"total_tokens": 1},
        )

    monkeypatch.setattr(Diffundo, "_attempt", scripted_attempt)

    async def scenario() -> None:
        first = await router.call(ProviderTier.FAST, PROMPT, model=primary.model)
        router.bind_provider(first.provider, first.model)
        summary = await router.summary_call(
            ProviderTier.FAST,
            PROMPT,
            model=primary.model,
            allow_model_substitution=True,
        )
        assert summary.provider == sibling.name
        assert summary.fell_back_from == primary.name
        assert router.provider_lease is not None
        assert router.provider_lease.provider == primary.name
        assert router.provider_lease.model == primary.model
        assert router.health(primary.name) is HealthState.HEALTHY
        later = await router.call(ProviderTier.FAST, PROMPT, model=primary.model)
        assert later.provider == primary.name

    asyncio.run(scenario())
    assert attempts == [primary.name, primary.name, sibling.name, primary.name]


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
