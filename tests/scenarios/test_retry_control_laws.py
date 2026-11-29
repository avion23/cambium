"""Regression tests for retry, backoff, 429/overload, quota, lease, and OAuth control laws."""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import threading
import time
from email.utils import formatdate
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, cast

import pytest

from cambium.diffundo import (
    DEFAULT_RETRY_BASE_DELAY_S,
    DEFAULT_RETRY_MAX_DELAY_S,
    AllProvidersFailed,
    CallAdmissionDeadlineExceeded,
    CredentialSource,
    Diffundo,
    HealthState,
    ProviderConfig,
    ProviderError,
    ProviderOutcome,
    ProviderTier,
    _body_retry_after,
    _chat_stream_error,
    _codex_stream_error,
    _parse_retry_after,
)
from cambium.oauth import InvalidGrantError, refresh_access_token
from cambium.provider_config import AuthMode, Protocol
from cambium.provider_scheduler import QuotaLedger, QuotaWindowSpec
from cambium.routing import DebtStore
from cambium.supervisor import _Runtime
from cambium.worker_actions import provider_call_failure_reason
from cambium.worker_context import _is_deferrable_summary_provider_error

PROMPT: dict[str, Any] = {
    "messages": [
        {"role": "system", "content": "Static system header."},
        {"role": "user", "content": "Return ok."},
    ]
}


def _ok_payload(content: str = "ok", model: str = "m1") -> dict[str, Any]:
    return {
        "model": model,
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": content},
                "finish_reason": "stop",
            }
        ],
        "usage": {"prompt_tokens": 10, "completion_tokens": 4, "total_tokens": 14},
    }


def _codex_sse_ok(text: str = "ok", model: str = "gpt-codex") -> bytes:
    completed = {
        "type": "response.completed",
        "response": {
            "model": model,
            "output": [
                {
                    "type": "message",
                    "phase": "final_answer",
                    "content": [{"type": "output_text", "text": text}],
                }
            ],
            "usage": {"input_tokens": 10, "output_tokens": 3, "total_tokens": 13},
        },
    }
    return f"data: {json.dumps(completed)}\n\ndata: [DONE]\n\n".encode()


class _ScriptedServer:
    """Loopback HTTP server supporting custom status, headers, raw body, and delay."""

    def __init__(self, responses: list[dict[str, Any]]) -> None:
        self._responses = list(responses)
        self.calls: list[dict[str, Any]] = []
        self._lock = threading.Lock()
        server = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.0"

            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(length)
                with server._lock:
                    server.calls.append(
                        {
                            "path": self.path,
                            "auth": self.headers.get("Authorization", ""),
                            "body": raw.decode("utf-8", errors="replace"),
                            "started": time.monotonic(),
                        }
                    )
                    spec = (
                        server._responses.pop(0)
                        if server._responses
                        else {"status": 200, "body": _ok_payload()}
                    )
                delay = float(spec.get("delay", 0.0))
                if delay > 0:
                    time.sleep(delay)
                barrier = spec.get("barrier")
                if barrier is not None:
                    barrier.wait(timeout=2.0)
                body = spec.get("body", {})
                if isinstance(body, bytes):
                    encoded = body
                elif isinstance(body, str):
                    encoded = body.encode("utf-8")
                else:
                    encoded = json.dumps(body).encode("utf-8")
                self.send_response(int(spec.get("status", 200)))
                headers = spec.get("headers", {})
                content_type = spec.get("content_type", "application/json")
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(encoded)))
                for k, v in headers.items():
                    self.send_header(k, v)
                self.end_headers()
                try:
                    self.wfile.write(encoded)
                except (BrokenPipeError, ConnectionResetError):
                    pass

            def log_message(self, format: str, *args: object) -> None:
                pass

        self._httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._thread = threading.Thread(
            target=self._httpd.serve_forever, kwargs={"poll_interval": 0.005}, daemon=True
        )
        self._thread.start()

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self._httpd.server_port}"

    def close(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()
        self._thread.join()


def _provider(
    name: str,
    server: _ScriptedServer,
    *,
    model: str = "m1",
    tier: ProviderTier = ProviderTier.FAST,
    max_retries: int = 2,
    timeout_s: float = 2.0,
    cooldown_s: float = 60.0,
    priority: int = 0,
    rpm: int = 120,
    quota_windows: tuple[QuotaWindowSpec, ...] = (),
) -> ProviderConfig:
    env_name = f"CAMBIUM_TEST_KEY_{name.upper().replace('-', '_')}"
    os.environ[env_name] = f"secret-key-{name}"
    return ProviderConfig(
        name=name,
        tier=tier,
        base_url=server.base_url,
        api_key_env=env_name,
        model=model,
        max_retries=max_retries,
        timeout_s=timeout_s,
        cooldown_s=cooldown_s,
        priority=priority,
        rpm=rpm,
        quota_windows=quota_windows,
    )


# --------------------------------------------------------------------------- #
# Group 1: Error taxonomy, full-body parsing, headers & stream errors
# --------------------------------------------------------------------------- #


def test_large_error_body_classifies_quota_and_reset_before_display_truncation() -> None:
    secret = "secret-key-bigbody"
    big_payload = {
        "error": {
            "padding": "x" * 700,
            "leak": f"token={secret}",
            "code": "usage_limit_reached",
            "message": "5-hour plan usage limit reached",
            "resets_in_seconds": 7200,
            "quota_owner": "team-omega",
        }
    }
    server = _ScriptedServer([{"status": 429, "body": big_payload}])
    try:
        prov = _provider("bigbody", server, max_retries=2)
        router = Diffundo((prov,), pause_timeout_s=0.01, retry_base_delay_s=0.01)
        with pytest.raises(AllProvidersFailed) as exc_info:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        err = exc_info.value.last_error
        assert isinstance(err, ProviderError)
        assert err.outcome is ProviderOutcome.QUOTA
        assert err.retry_after_s is not None and err.retry_after_s >= 7190.0
        assert err.account_quota_owner == "team-omega"
        assert secret not in err.message
        assert len(err.message) <= 560
        assert len(server.calls) == 1
    finally:
        server.close()


@pytest.mark.parametrize(
    ("status", "expected_outcome", "expected_real_death", "expected_health"),
    [
        (402, ProviderOutcome.QUOTA, False, HealthState.COOLDOWN),
        (413, ProviderOutcome.REFUSAL, False, HealthState.UNKNOWN),
        (422, ProviderOutcome.REFUSAL, False, HealthState.UNKNOWN),
        (404, ProviderOutcome.CONFIG_ERROR, True, HealthState.DISABLED),
        (410, ProviderOutcome.CONFIG_ERROR, True, HealthState.DISABLED),
    ],
)
def test_http_status_taxonomy_402_404_410_413_422_and_zero_retries(
    status: int,
    expected_outcome: ProviderOutcome,
    expected_real_death: bool,
    expected_health: HealthState,
) -> None:
    server = _ScriptedServer(
        [{"status": status, "body": {"error": {"message": f"status {status}"}}}] * 4
    )
    try:
        prov = _provider(f"st-{status}", server, max_retries=3, cooldown_s=0.05)
        router = Diffundo((prov,), pause_timeout_s=0.01, retry_base_delay_s=0.01)
        with pytest.raises(AllProvidersFailed) as exc_info:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        err = exc_info.value.last_error
        assert isinstance(err, ProviderError)
        assert err.outcome is expected_outcome
        assert err.http_status == status
        assert err.is_real_death is expected_real_death
        assert router.health(prov.name) is expected_health
        assert len(server.calls) == 1
    finally:
        server.close()


def test_retry_after_and_rate_limit_header_parsing() -> None:
    assert _parse_retry_after({"Retry-After": "0"}) == 0.0
    assert _parse_retry_after({"retry-after": "1.5"}) == 1.5
    future_http_date = formatdate(time.time() + 30.0, usegmt=True)
    parsed_date = _parse_retry_after({"Retry-After": future_http_date})
    assert parsed_date is not None and 25.0 <= parsed_date <= 32.0

    # OpenAI x-ratelimit-reset-* prioritizes the exhausted remaining==0 bucket.
    assert _parse_retry_after(
        {
            "x-ratelimit-remaining-requests": "0",
            "x-ratelimit-reset-requests": "1m30s",
            "x-ratelimit-remaining-tokens": "50000",
            "x-ratelimit-reset-tokens": "500ms",
        }
    ) == pytest.approx(90.0)
    assert _parse_retry_after({"x-ratelimit-reset-requests": "250ms"}) == pytest.approx(0.25)

    # Anthropic ISO-8601 ratelimit reset header.
    future_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + 45))
    anth = _parse_retry_after(
        {
            "anthropic-ratelimit-tokens-remaining": "0",
            "anthropic-ratelimit-tokens-reset": future_iso,
        }
    )
    assert anth is not None and 40.0 <= anth <= 47.0

    # Codex headers (relative seconds and epoch-ms).
    assert _parse_retry_after(
        {
            "x-codex-primary-used-percent": "100",
            "x-codex-primary-reset-after-seconds": "180",
            "x-codex-secondary-used-percent": "20",
            "x-codex-secondary-reset-after-seconds": "3600",
        }
    ) == pytest.approx(180.0)
    future_ms = str(int((time.time() + 90) * 1000))
    codex_ms = _parse_retry_after({"x-codex-primary-reset-at": future_ms})
    assert codex_ms is not None and 85.0 <= codex_ms <= 92.0

    # Retry-After preserved on 503 and 529 over real HTTP.
    for status in (503, 529):
        server = _ScriptedServer(
            [
                {
                    "status": status,
                    "headers": {"Retry-After": "1.25"},
                    "body": {"error": {"message": "overloaded"}},
                }
            ]
        )
        try:
            prov = _provider(f"ov-{status}", server, max_retries=0)
            router = Diffundo((prov,), pause_timeout_s=0.01, retry_base_delay_s=0.01)
            with pytest.raises(AllProvidersFailed) as exc_info:
                asyncio.run(router.call(ProviderTier.FAST, PROMPT))
            err = exc_info.value.last_error
            assert isinstance(err, ProviderError)
            assert err.http_status == status
            assert err.retry_after_s == pytest.approx(1.25)
        finally:
            server.close()


def test_body_retry_after_handles_codex_iso8601_and_epoch_ms() -> None:
    assert _body_retry_after({"error": {"resets_in_seconds": 42.5}}) == pytest.approx(42.5)
    epoch_ms = int((time.time() + 120) * 1000)
    ms_delay = _body_retry_after({"error": {"resets_at": epoch_ms}})
    assert ms_delay is not None and 115.0 <= ms_delay <= 122.0
    epoch_s = int(time.time() + 65)
    s_delay = _body_retry_after({"error": {"resets_at": epoch_s}})
    assert s_delay is not None and 60.0 <= s_delay <= 67.0
    iso_s = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + 75))
    iso_delay = _body_retry_after(json.dumps({"error": {"reset_at": iso_s}}))
    assert iso_delay is not None and 70.0 <= iso_delay <= 77.0


def test_zai_1113_429_freeform_quota_and_403_rate_limit_separation() -> None:
    server = _ScriptedServer([])
    try:
        prov = _provider("zai-cls", server)
        router = Diffundo((prov,), pause_timeout_s=0.01)
        # ZAI 1113 on both 429 and 400 -> QUOTA.
        err_429_1113 = router._classify_http(
            prov, 429, json.dumps({"error": {"code": "1113", "message": "Insufficient balance"}})
        )
        assert err_429_1113.outcome is ProviderOutcome.QUOTA
        err_400_1113 = router._classify_http(
            prov, 400, json.dumps({"error": {"code": "1113", "message": "Insufficient balance"}})
        )
        assert err_400_1113.outcome is ProviderOutcome.QUOTA

        # 429 freeform quota fallback vs transient rate limit.
        err_429_quota = router._classify_http(
            prov, 429, json.dumps({"error": {"message": "You exceeded your current quota"}})
        )
        assert err_429_quota.outcome is ProviderOutcome.QUOTA
        err_429_rl = router._classify_http(
            prov, 429, json.dumps({"error": {"message": "Too many requests per second"}})
        )
        assert err_429_rl.outcome is ProviderOutcome.RATE_LIMITED

        # 403 with "rate_limit" is RATE_LIMITED, NOT QUOTA.
        err_403_rl = router._classify_http(prov, 403, "request rate_limit exceeded")
        assert err_403_rl.outcome is ProviderOutcome.RATE_LIMITED
        err_403_quota = router._classify_http(prov, 403, "insufficient credit balance")
        assert err_403_quota.outcome is ProviderOutcome.QUOTA
    finally:
        server.close()


def test_stream_errors_preserve_quota_rate_limit_reset_and_owner() -> None:
    server = _ScriptedServer([])
    try:
        prov = _provider("stream-p", server)
        codex_quota = _codex_stream_error(
            prov,
            {
                "code": "usage_limit_reached",
                "message": "limit reached for secret-tok",
                "resets_in_seconds": 3600,
                "quota_owner": "acct-codex",
            },
            "secret-tok",
        )
        assert codex_quota.outcome is ProviderOutcome.QUOTA
        assert codex_quota.retry_after_s == pytest.approx(3600.0)
        assert codex_quota.account_quota_owner == "acct-codex"
        assert "secret-tok" not in codex_quota.message

        codex_rl = _codex_stream_error(
            prov,
            {"code": "rate_limit_exceeded", "message": "slow down", "retry_after": 3.5},
            "secret-tok",
        )
        assert codex_rl.outcome is ProviderOutcome.RATE_LIMITED
        assert codex_rl.retry_after_s == pytest.approx(3.5)

        chat_quota = _chat_stream_error(
            prov,
            {
                "code": "1308",
                "message": "5-hour usage limit reached",
                "resets_in_seconds": 900,
                "account_quota_owner": "acct-zai",
            },
        )
        assert chat_quota.outcome is ProviderOutcome.QUOTA
        assert chat_quota.retry_after_s == pytest.approx(900.0)
        assert chat_quota.account_quota_owner == "acct-zai"
    finally:
        server.close()


# --------------------------------------------------------------------------- #
# Group 2: Backoff math, jitter, deadlines, locking, quota requests & monitor
# --------------------------------------------------------------------------- #


def test_transient_429_decoupled_from_cooldown_and_retry_after_zero_and_jitter() -> None:
    # Default backoff constants are decoupled from 50ms and 60s.
    assert DEFAULT_RETRY_BASE_DELAY_S == pytest.approx(1.0)
    assert 15.0 <= DEFAULT_RETRY_MAX_DELAY_S <= 30.0
    dummy = ProviderConfig(
        name="d",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1:9",
        api_key_env="K_D",
        cooldown_s=60.0,
    )
    default_router = Diffundo((dummy,))
    delays = [default_router._retry_delay(0) for _ in range(25)]
    assert all(1.0 <= d <= 2.0 for d in delays)
    assert len(set(delays)) > 1
    assert default_router._retry_delay(10, prev_delay=50.0) <= DEFAULT_RETRY_MAX_DELAY_S

    # Positive jitter on server Retry-After; Retry-After: 0 stays 0.0.
    assert Diffundo._jittered_retry_after(0.0) == 0.0
    jittered_2s = [Diffundo._jittered_retry_after(2.0) for _ in range(25)]
    assert all(2.0 <= d <= 2.4 for d in jittered_2s)
    assert len(set(jittered_2s)) > 1
    jittered_10s = [Diffundo._jittered_retry_after(10.0) for _ in range(25)]
    assert all(10.0 <= d <= 11.0 for d in jittered_10s)

    # ZAI 1302 without Retry-After and cooldown_s=60s retries quickly (NOT 60s).
    server = _ScriptedServer(
        [
            {"status": 429, "body": {"error": {"code": "1302", "message": "concurrency burst"}}},
            {"status": 200, "body": _ok_payload("recovered")},
        ]
    )
    try:
        prov = _provider("zai-burst", server, cooldown_s=60.0, max_retries=2)
        router = Diffundo((prov,), call_budget_s=5.0, retry_base_delay_s=0.01)
        start = time.monotonic()
        res = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        elapsed = time.monotonic() - start
        assert res.content == "recovered"
        assert len(server.calls) == 2
        assert elapsed < 0.5
    finally:
        server.close()

    # Retry-After: 0 works immediately (is None check, not falsy check).
    zero_server = _ScriptedServer(
        [
            {"status": 429, "headers": {"Retry-After": "0"}, "body": {"error": {"code": "1302"}}},
            {"status": 200, "body": _ok_payload("zero-ok")},
        ]
    )
    try:
        prov = _provider("rl-zero", zero_server, cooldown_s=60.0, max_retries=1)
        router = Diffundo((prov,), call_budget_s=5.0, retry_base_delay_s=5.0)
        start = time.monotonic()
        res = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert res.content == "zero-ok"
        assert time.monotonic() - start < 0.5
    finally:
        zero_server.close()

    # Exhausted RATE_LIMITED with Retry-After: 2.0 sets ~2s cooldown, NOT 60s.
    cd_server = _ScriptedServer(
        [{"status": 429, "headers": {"Retry-After": "2"}, "body": {"error": {"code": "1302"}}}]
    )
    try:
        prov = _provider("rl-cd", cd_server, cooldown_s=60.0, max_retries=0)
        router = Diffundo((prov,), pause_timeout_s=0.01, retry_base_delay_s=0.01)
        with pytest.raises(AllProvidersFailed) as exc_info:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        err = exc_info.value.last_error
        assert isinstance(err, ProviderError)
        assert err.outcome is ProviderOutcome.RATE_LIMITED
        assert err.retry_after_s is not None and 1.5 <= err.retry_after_s <= 2.5
        remaining_cd = router._runtime(prov.name).cooldown_until - time.monotonic()
        assert 1.5 <= remaining_cd <= 2.5
    finally:
        cd_server.close()


def test_backoff_never_sleeps_past_admission_deadline() -> None:
    server = _ScriptedServer(
        [
            {"status": 429, "headers": {"Retry-After": "5"}, "body": {"error": {"code": "1302"}}},
            {"status": 200, "body": _ok_payload("late")},
        ]
    )
    try:
        prov = _provider("adm-p", server, max_retries=2)
        router = Diffundo((prov,), call_budget_s=30.0, pause_timeout_s=0.01)
        start = time.monotonic()
        with pytest.raises(CallAdmissionDeadlineExceeded):
            asyncio.run(
                router.call(
                    ProviderTier.FAST,
                    PROMPT,
                    admission_deadline=start + 0.2,
                )
            )
        elapsed = time.monotonic() - start
        assert elapsed < 0.18
        assert len(server.calls) == 1
    finally:
        server.close()


def test_runtime_lock_released_during_http_io_and_backoff_sleep() -> None:
    # Deterministic rendezvous proof: both requests must be in-flight inside HTTP I/O
    # simultaneously to pass the barrier (impossible if runtime.lock were held).
    barrier = threading.Barrier(2)
    server = _ScriptedServer(
        [
            {"status": 200, "body": _ok_payload("one"), "barrier": barrier},
            {"status": 200, "body": _ok_payload("two"), "barrier": barrier},
        ]
    )
    try:
        prov = _provider("conc-p", server, rpm=120)
        router = Diffundo((prov,), call_budget_s=5.0)

        async def run_both() -> tuple[str, str]:
            r1, r2 = await asyncio.gather(
                router.call(ProviderTier.FAST, PROMPT),
                router.summary_call(ProviderTier.FAST, PROMPT),
            )
            return r1.content, r2.content

        c1, c2 = asyncio.run(run_both())
        assert {c1, c2} == {"one", "two"}
    finally:
        server.close()

    # Backoff sleep also releases runtime.lock: coroutine 2 completes while coroutine 1 sleeps.
    sleep_server = _ScriptedServer(
        [
            {
                "status": 503,
                "headers": {"Retry-After": "0.25"},
                "body": {"error": {"message": "overloaded"}},
            },
            {"status": 200, "body": _ok_payload("fast-c2")},
            {"status": 200, "body": _ok_payload("retried-c1")},
        ]
    )
    try:
        prov2 = _provider("conc-sleep", sleep_server, rpm=120, max_retries=1)
        router2 = Diffundo((prov2,), call_budget_s=5.0)
        order: list[str] = []
        backoff_started = asyncio.Event()

        async def run_sleep_concurrency() -> tuple[str, str]:
            def on_status(ev: dict[str, Any]) -> None:
                if ev.get("kind") == "provider_backoff":
                    order.append("c1_backoff")
                    backoff_started.set()

            async def call1() -> str:
                res = await router2.call(
                    ProviderTier.FAST, PROMPT, on_status=on_status  # type: ignore[arg-type]
                )
                order.append("c1_done")
                return res.content

            async def call2() -> str:
                await asyncio.wait_for(backoff_started.wait(), timeout=2.0)
                # Use _attempt directly so coroutine 2 does not get skipped by shared cooldown;
                # this proves runtime.lock is NOT held during coroutine 1's asyncio.sleep.
                res = await router2._attempt(prov2, PROMPT, deadline=time.monotonic() + 5.0)
                order.append("c2_done")
                return res.content

            return await asyncio.gather(call1(), call2())

        res1, res2 = asyncio.run(run_sleep_concurrency())
        assert res1 == "retried-c1"
        assert res2 == "fast-c2"
        assert order == ["c1_backoff", "c2_done", "c1_done"]
    finally:
        sleep_server.close()


def test_quota_ledger_reconciles_actual_requests_zero_on_failed_attempt(tmp_path: Path) -> None:
    db_path = tmp_path / "quota-fail.db"
    ledger = QuotaLedger(db_path)
    window = QuotaWindowSpec(
        name="rpm", duration_s=60.0, request_allowance=5, token_allowance=100_000
    )
    server = _ScriptedServer(
        [{"status": 500, "body": {"error": {"message": "internal server error"}}}]
    )
    try:
        prov = _provider("qfail", server, max_retries=0, cooldown_s=0.0, quota_windows=(window,))
        router = Diffundo((prov,), pause_timeout_s=0.01, quota_ledger=ledger)
        with pytest.raises(AllProvidersFailed):
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        snapshots = ledger.snapshots("qfail")
        assert len(snapshots) == 1
        assert snapshots[0].used_requests == 0
        assert snapshots[0].used_tokens == 0
    finally:
        server.close()


def test_recovery_monitor_no_busy_spin_when_pinned_provider_cooling_down() -> None:
    s1 = _ScriptedServer([{"status": 200, "body": _ok_payload("p1")}])
    s2 = _ScriptedServer([{"status": 200, "body": _ok_payload("p2")}])
    try:
        p1 = _provider("pin-cool", s1, cooldown_s=30.0)
        p2 = _provider("sib-ok", s2, cooldown_s=30.0)
        router = Diffundo((p1, p2), primary_provider="pin-cool", pause_timeout_s=0.12)
        rt1 = router._runtime("pin-cool")
        rt1.health = HealthState.COOLDOWN
        rt1.cooldown_until = time.monotonic() + 30.0

        candidate_checks = 0
        orig_candidates = router._candidates

        def spy_candidates(*args: Any, **kwargs: Any) -> list[ProviderConfig]:
            nonlocal candidate_checks
            candidate_checks += 1
            return orig_candidates(*args, **kwargs)

        router._candidates = spy_candidates  # type: ignore[method-assign]
        with pytest.raises(AllProvidersFailed):
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        # Without the fix, _recovery_monitor woke immediately because sib-ok was
        # healthy and spun thousands of times in 0.12s.
        assert candidate_checks <= 6
        assert s2.calls == []
    finally:
        s1.close()
        s2.close()


# --------------------------------------------------------------------------- #
# Group 3: Shared cross-process SQLite cooldowns & debt merge
# --------------------------------------------------------------------------- #


def test_shared_sqlite_cooldown_coordinates_independent_routers(tmp_path: Path) -> None:
    db_path = tmp_path / "shared-cooldown.db"
    s_primary = _ScriptedServer(
        [{"status": 429, "headers": {"Retry-After": "15"}, "body": {"error": {"code": "1302"}}}]
    )
    s_backup = _ScriptedServer([{"status": 200, "body": _ok_payload("backup-served")}])
    try:
        p_primary = _provider("shared-a", s_primary, priority=0, max_retries=0)
        p_backup = _provider("shared-b", s_backup, priority=1, max_retries=0)

        # Neither provider declares static quota_windows; SQLite cooldown sharing still works.
        router_a = Diffundo(
            (p_primary,),
            pause_timeout_s=0.01,
            quota_ledger=QuotaLedger(db_path),
        )
        with pytest.raises(AllProvidersFailed):
            asyncio.run(router_a.call(ProviderTier.FAST, PROMPT))
        assert len(s_primary.calls) == 1

        # Independent second router/process sees shared cooldown and skips shared-a immediately.
        router_b = Diffundo(
            (p_primary, p_backup),
            pause_timeout_s=0.01,
            quota_ledger=QuotaLedger(db_path),
        )
        res = asyncio.run(router_b.call(ProviderTier.FAST, PROMPT))
        assert res.provider == "shared-b"
        assert res.content == "backup-served"
        assert len(s_primary.calls) == 1  # Never stampeded!

        # Longer quota cooldown is never shortened by a shorter rate-limit write.
        ledger = QuotaLedger(db_path)
        now = time.time()
        ledger.record_cooldown(
            "shared-a", cooldown_until=now + 18000.0, reason="quota", reset_at=now + 18000.0
        )
        ledger.record_cooldown(
            "shared-a", cooldown_until=now + 5.0, reason="rate_limited", reset_at=now + 5.0
        )
        active = ledger.active_cooldown("shared-a", now=now)
        assert active is not None
        assert active.cooldown_until >= now + 17999.0
        assert active.reason == "quota"
        # clear_cooldown with older as_of does not erase a newer cooldown.
        ledger.clear_cooldown("shared-a", as_of=now - 10.0)
        assert ledger.active_cooldown("shared-a", now=now) is not None
    finally:
        s_primary.close()
        s_backup.close()


def test_debt_merge_preserves_longer_on_disk_retry_at_and_sqlite_retry_has_jitter(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    debt_path = tmp_path / "debt.json"
    now = time.time()
    store_a = DebtStore(debt_path)
    store_b = DebtStore(debt_path)
    store_a.load()
    store_b.load()

    # Session A records a 1-hour quota retry_at and saves.
    store_a.record(
        {"provider": "zai", "failure_reason": "quota: exhausted", "retry_after_s": 3600.0},
    )
    store_a.save()

    # Session B records a later failure with retry_after_s=None and saves.
    store_b.record(
        {"provider": "zai", "failure_reason": "error: timeout"},
    )
    store_b.save()

    reloaded = DebtStore(debt_path)
    reloaded.load()
    entry = reloaded.as_mapping().get("zai")
    assert entry is not None
    assert entry.retry_at is not None
    assert entry.retry_at >= now + 3590.0

    # SQLite busy retry sleeps with jitter instead of deterministic fixed steps.
    ledger = QuotaLedger(tmp_path / "busy.db")
    sleeps: list[float] = []
    attempts = 0

    def flaky_action(_conn: sqlite3.Connection) -> str:
        nonlocal attempts
        attempts += 1
        if attempts < 5:
            raise sqlite3.OperationalError("database is locked")
        return "ok"

    monkeypatch.setattr("cambium.provider_scheduler.time.sleep", sleeps.append)
    assert ledger._run_with_retry("busy_test", flaky_action) == "ok"
    assert len(sleeps) == 4
    # Deterministic doubling would be [0.01, 0.02, 0.04, 0.08]; jittered stays within bounds.
    expected_caps = [0.01, 0.02, 0.04, 0.08]
    assert all(
        cap * 0.25 <= actual <= cap for actual, cap in zip(sleeps, expected_caps, strict=True)
    )
    assert any(actual < cap for actual, cap in zip(sleeps, expected_caps, strict=True))


# --------------------------------------------------------------------------- #
# Group 4: KV-cache lease vs failover, strict pin, user errors & summary defer
# --------------------------------------------------------------------------- #


def test_warm_kv_lease_retries_once_on_timeout_then_fails_over_on_second_timeout() -> None:
    s1 = _ScriptedServer(
        [
            {"status": 200, "body": _ok_payload("turn1", model="m1")},
            # Turn 2: first attempt times out, single warm-lease retry succeeds.
            {"status": 200, "body": _ok_payload("slow", model="m1"), "delay": 0.4},
            {"status": 200, "body": _ok_payload("turn2-retry-ok", model="m1")},
            # Turn 3: both attempts time out -> soft lease released & fails over to p2.
            {"status": 200, "body": _ok_payload("slow1", model="m1"), "delay": 0.4},
            {"status": 200, "body": _ok_payload("slow2", model="m1"), "delay": 0.4},
        ]
    )
    s2 = _ScriptedServer([{"status": 200, "body": _ok_payload("turn3-fallback", model="m2")}])
    try:
        p1 = _provider("warm1", s1, model="m1", timeout_s=0.15, cooldown_s=0.0, priority=0)
        p2 = _provider("warm2", s2, model="m2", timeout_s=2.0, cooldown_s=0.0, priority=1)
        router = Diffundo(
            (p1, p2), call_budget_s=5.0, pause_timeout_s=0.01, retry_base_delay_s=0.01
        )

        r1 = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert r1.provider == "warm1"
        router.bind_provider("warm1", "m1", root_task_id="t1")

        # Turn 2: warm lease survives single TIMEOUT via 1 bounded retry.
        r2 = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert r2.provider == "warm1"
        assert r2.content == "turn2-retry-ok"
        assert router.provider_lease is not None and router.provider_lease.provider == "warm1"
        assert s2.calls == []

        # Turn 3: persistent TIMEOUT (2/2) releases soft lease and fails over to warm2.
        r3 = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert r3.provider == "warm2"
        assert r3.content == "turn3-fallback"
        assert r3.fell_back_from == "warm1"
    finally:
        s1.close()
        s2.close()


def test_soft_lease_fails_over_immediately_on_quota_without_inline_sleep() -> None:
    s1 = _ScriptedServer(
        [
            {"status": 200, "body": _ok_payload("turn1", model="m1")},
            {
                "status": 429,
                "body": {
                    "error": {
                        "code": "1308",
                        "message": "5-hour usage limit reached",
                        "resets_in_seconds": 120,
                    }
                },
            },
        ]
    )
    s2 = _ScriptedServer([{"status": 200, "body": _ok_payload("sibling-ok", model="m2")}])
    try:
        p1 = _provider("q-soft1", s1, model="m1", priority=0, max_retries=2)
        p2 = _provider("q-soft2", s2, model="m2", priority=1, max_retries=2)
        router = Diffundo((p1, p2), call_budget_s=180.0, pause_timeout_s=0.01)

        r1 = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert r1.provider == "q-soft1"
        router.bind_provider("q-soft1", "m1", root_task_id="t-quota")

        start = time.monotonic()
        r2 = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        elapsed = time.monotonic() - start
        assert r2.provider == "q-soft2"
        assert r2.content == "sibling-ok"
        assert r2.fell_back_from == "q-soft1"
        assert router.provider_lease is None
        assert elapsed < 0.5  # Never slept 120s inline!
        assert len(s1.calls) == 2
    finally:
        s1.close()
        s2.close()


def test_strict_pin_never_silently_switches_provider_or_model() -> None:
    s1 = _ScriptedServer(
        [
            {
                "status": 429,
                "body": {
                    "error": {
                        "code": "1308",
                        "message": "quota exhausted",
                        "resets_in_seconds": 3600,
                    }
                },
            }
        ]
    )
    s2 = _ScriptedServer([{"status": 200, "body": _ok_payload("must-not-use", model="m2")}])
    try:
        p1 = _provider("strict1", s1, model="m1", priority=0)
        p2 = _provider("strict2", s2, model="m2", priority=1)
        router = Diffundo(
            (p1, p2),
            primary_provider="strict1",
            strict_pin=True,
            pause_timeout_s=0.01,
        )
        with pytest.raises(AllProvidersFailed) as exc_info:
            asyncio.run(
                router.call(ProviderTier.FAST, PROMPT, model="m1", allow_model_substitution=True)
            )
        err = exc_info.value.last_error
        assert isinstance(err, ProviderError)
        assert err.outcome is ProviderOutcome.QUOTA
        assert s2.calls == []
    finally:
        s1.close()
        s2.close()


def test_provider_call_failure_reason_surfaces_quota_reset_owner_and_message() -> None:
    cause = ProviderError(
        "zai",
        ProviderOutcome.QUOTA,
        "HTTP 429: 5-hour subscription quota exhausted",
        retry_after_s=17940.0,
        account_quota_owner="acct-42",
    )
    reason = provider_call_failure_reason(AllProvidersFailed(["zai"], cause))
    assert "[zai: quota; resets in 4h 59m; account=acct-42]" in reason
    assert "5-hour subscription quota exhausted" in reason


def test_summary_defers_on_rate_limited_and_merge_does_not_double_escalate() -> None:
    rl_err = ProviderError("zai", ProviderOutcome.RATE_LIMITED, "HTTP 429: burst", http_status=429)
    assert _is_deferrable_summary_provider_error(AllProvidersFailed(["zai"], rl_err), force=False)
    assert not _is_deferrable_summary_provider_error(rl_err, force=True)
    quota_err = ProviderError("zai", ProviderOutcome.QUOTA, "HTTP 429: quota", http_status=429)
    assert not _is_deferrable_summary_provider_error(quota_err, force=False)

    # _merge_summary_retry_after must not double-escalate parent COOLDOWN -> OPEN.
    server = _ScriptedServer([])
    try:
        prov = _provider("merge-p", server, cooldown_s=10.0)
        parent = Diffundo((prov,))
        parent_rt = parent._runtime("merge-p")
        parent_rt.health = HealthState.COOLDOWN
        parent_rt.cooldown_until = time.monotonic() + 2.0

        summary = parent._summary_router()
        summary_rt = summary._runtime("merge-p")
        summary_rt.health = HealthState.COOLDOWN
        summary_rt.cooldown_until = time.monotonic() + 8.0

        parent._merge_summary_retry_after(prov, 8.0, summary_rt)
        assert parent_rt.health is HealthState.COOLDOWN
        assert parent_rt.cooldown_until - time.monotonic() >= 7.0
    finally:
        server.close()


# --------------------------------------------------------------------------- #
# Group 5: OAuth refresh retry, mid-session 401 refresh & debt serialization
# --------------------------------------------------------------------------- #


def test_oauth_refresh_retries_transient_429_and_5xx_not_invalid_grant() -> None:
    server = _ScriptedServer(
        [
            {"status": 429, "body": {"error": "rate_limited"}},
            {"status": 503, "body": {"error": "temporarily_unavailable"}},
            {
                "status": 200,
                "body": {
                    "access_token": "fresh-access-token",
                    "refresh_token": "fresh-refresh-token",
                    "expires_in": 3600,
                    "account_id": "acct-99",
                },
            },
        ]
    )
    sleeps: list[float] = []
    try:
        tokens = refresh_access_token(
            server.base_url,
            "client-id",
            "old-refresh-token",
            max_retries=2,
            retry_base_delay_s=0.02,
            sleep=sleeps.append,
        )
        assert tokens.access_token == "fresh-access-token"
        assert tokens.account_id == "acct-99"
        assert len(server.calls) == 3
        assert len(sleeps) == 2
        assert all(d > 0 for d in sleeps)
    finally:
        server.close()

    # invalid_grant fails immediately with 0 retries.
    bad_server = _ScriptedServer(
        [{"status": 400, "body": {"error": "invalid_grant"}}] * 3
    )
    bad_sleeps: list[float] = []
    try:
        with pytest.raises(InvalidGrantError):
            refresh_access_token(
                bad_server.base_url,
                "client-id",
                "revoked-refresh-token",
                max_retries=2,
                retry_base_delay_s=0.02,
                sleep=bad_sleeps.append,
            )
        assert len(bad_server.calls) == 1
        assert bad_sleeps == []
    finally:
        bad_server.close()


def test_codex_mid_session_401_refreshes_once_before_quarantining() -> None:
    server = _ScriptedServer(
        [
            {"status": 401, "body": {"error": {"message": "token expired"}}},
            {
                "status": 200,
                "body": _codex_sse_ok("refreshed-ok"),
                "content_type": "text/event-stream",
            },
        ]
    )
    refresh_calls: list[tuple[str, str]] = []

    def refresher(provider_name: str, rejected: str) -> CredentialSource:
        refresh_calls.append((provider_name, rejected))
        return CredentialSource(access_token="fresh-tok", account_id="acct-1")

    try:
        codex_prov = ProviderConfig(
            name="codex-auth",
            tier=ProviderTier.STRONG,
            base_url="",
            api_key_env="",
            model="gpt-codex",
            auth=AuthMode.CODEX_CHATGPT,
            protocol=Protocol.CODEX_RESPONSES,
        )
        router = Diffundo(
            (codex_prov,),
            credential_source=CredentialSource(access_token="stale-tok", account_id="acct-1"),
            credential_refresh=refresher,
            codex_profile={"api_origin": server.base_url, "api_path": "/responses"},
            pause_timeout_s=0.01,
        )
        res = asyncio.run(router.call(ProviderTier.STRONG, PROMPT))
        assert res.content == "refreshed-ok"
        assert refresh_calls == [("codex-auth", "stale-tok")]
        assert router.health("codex-auth") is HealthState.HEALTHY
        assert server.calls[0]["auth"] == "Bearer stale-tok"
        assert server.calls[1]["auth"] == "Bearer fresh-tok"
    finally:
        server.close()

    # If the refreshed token also returns 401, stop after 1 refresh and disable.
    fail_server = _ScriptedServer(
        [
            {"status": 401, "body": {"error": {"message": "expired"}}},
            {"status": 401, "body": {"error": {"message": "still invalid"}}},
        ]
    )
    fail_refreshes = 0

    def failing_refresher(provider_name: str, rejected: str) -> CredentialSource:
        nonlocal fail_refreshes
        fail_refreshes += 1
        return CredentialSource(access_token=f"tok-{fail_refreshes}", account_id="acct-1")

    try:
        codex_prov = ProviderConfig(
            name="codex-fail",
            tier=ProviderTier.STRONG,
            base_url="",
            api_key_env="",
            model="gpt-codex",
            auth=AuthMode.CODEX_CHATGPT,
            protocol=Protocol.CODEX_RESPONSES,
        )
        router = Diffundo(
            (codex_prov,),
            credential_source=CredentialSource(access_token="stale-tok", account_id="acct-1"),
            credential_refresh=failing_refresher,
            codex_profile={"api_origin": fail_server.base_url, "api_path": "/responses"},
            pause_timeout_s=0.01,
        )
        with pytest.raises(AllProvidersFailed) as exc_info:
            asyncio.run(router.call(ProviderTier.STRONG, PROMPT))
        err = exc_info.value.last_error
        assert isinstance(err, ProviderError)
        assert err.outcome is ProviderOutcome.AUTH_ERROR
        assert fail_refreshes == 1
        assert len(fail_server.calls) == 2
        assert router.health("codex-fail") is HealthState.DISABLED
    finally:
        fail_server.close()


def test_supervisor_serialize_worker_debt_preserves_all_quality_fields(tmp_path: Path) -> None:
    store = DebtStore(tmp_path / "debt.json")
    now = time.time()
    store.record(
        {
            "provider": "zai",
            "usage": {"prompt_tokens": 100, "completion_tokens": 50, "total_tokens": 150},
            "estimated_cost_usd": 0.0125,
            "latency_s": 2.0,
            "provider_cache_hit": True,
        }
    )
    store.record(
        {
            "provider": "zai",
            "failure_reason": "rate_limited: HTTP 429",
            "retry_after_s": 30.0,
            "request_rate_status": "cooldown",
        }
    )
    runtime = object.__new__(_Runtime)
    runtime._debt_store = store
    serialized = _Runtime._serialize_worker_debt(cast(_Runtime, runtime))
    assert serialized is not None
    entry = serialized["zai"]
    assert entry["requests"] == 2
    assert entry["failed_requests"] == 1
    assert entry["retry_after_count"] == 1
    assert entry["cost"] == pytest.approx(0.0125)
    assert entry["cache_hit_count"] == 1
    assert entry["cache_report_count"] == 1
    assert entry["tokens_per_s"] == pytest.approx(25.0)
    assert entry["tokens_per_s_count"] == 1
    assert entry["retry_at"] >= now + 29.0
