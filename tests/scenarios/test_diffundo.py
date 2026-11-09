"""Loopback HTTP redirect and proxy credential containment."""

from __future__ import annotations

import asyncio
import socket
import time
import urllib.error
import urllib.request
from typing import cast

import pytest
from diffundo_helpers import PROMPT, FakeServer, _config, _ok_payload

from cambium.diffundo import (
    AllProvidersFailed,
    Diffundo,
    HealthState,
    ProviderError,
    ProviderOutcome,
    ProviderTier,
)


@pytest.mark.parametrize("hard_exclusion", ["auth_quarantine", "disabled"])
def test_real_death_fallback_skips_hard_excluded_lanes(hard_exclusion: str) -> None:
    primary = FakeServer([(500, {"error": {"type": "server_error", "message": "dead"}}, 0.0)])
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
    primary = FakeServer([(500, {"error": {"type": "server_error", "message": "dead"}}, 0.0)])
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
