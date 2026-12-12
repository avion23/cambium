"""Wave 4 regression tests for QuotaLedger, Routing/Selection, Diffundo, OAuth/Auth,
Benchmark, PromptOptimize, Prompts, and CambiumLM."""

from __future__ import annotations

import asyncio
import errno
import io
import json
import os
import sqlite3
import stat
import subprocess
import threading
import time
import urllib.error
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from cambium import auth, benchmark, oauth, prompt_optimize, prompts
from cambium.diffundo import (
    AllProvidersFailed,
    CostBudgetExceeded,
    Diffundo,
    HealthState,
    ProviderConfig,
    ProviderError,
    ProviderOutcome,
    ProviderStatus,
    ProviderTier,
    cached_tokens,
    chat_stream_payload,
    classify_http,
    codex_config_400,
    estimate_cost,
    parse_codex_sse,
    sandbox_restriction_detected,
)
from cambium.diffundo_errors import _epoch_to_delay
from cambium.diffundo_runtime import (
    PauseTracker,
    ProviderRuntime,
    estimated_prompt_tokens,
    quota_tokens_used,
)
from cambium.diffundo_wire import _classified_http_failure, _exchange
from cambium.lm import CambiumLM, _CambiumLMMixin
from cambium.provider_config import AuthMode, Protocol, load_providers, provider_quarantine_path
from cambium.provider_scheduler import QuotaLedger, QuotaWindowSpec, usable_allowance
from cambium.routing import (
    DebtStore,
    LaneState,
    ProviderDebt,
    RoutingRequest,
    provider_satisfies_request,
    quota_status,
    score_providers,
)
from cambium.selection import order_candidates, quality_score


def _provider(name: str = "p1", **overrides: Any) -> ProviderConfig:
    defaults: dict[str, Any] = {
        "name": name,
        "tier": ProviderTier.FAST,
        "base_url": "https://api.example.invalid/v1",
        "api_key_env": f"CAMBIUM_PROVIDER_{name.upper().replace('-', '_')}_API_KEY",
        "model": "m1",
        "rpm": 60,
        "cooldown_s": 0.0,
    }
    defaults.update(overrides)
    return ProviderConfig(**defaults)


# --------------------------------------------------------------------------- #
# 1. QuotaLedger
# --------------------------------------------------------------------------- #


def test_quota_ledger_decimal_reserve_exactness(tmp_path: Path) -> None:
    for reserve_fraction, expected_usable in (
        (0.1, 9),
        (0.2, 8),
        (0.3, 7),
        (0.7, 3),
        (0.9, 1),
    ):
        assert usable_allowance(10, reserve_fraction) == expected_usable

    ledger = QuotaLedger(tmp_path / "quota.db")
    win = QuotaWindowSpec("req", duration_s=60.0, request_allowance=10, reserve_fraction=0.9)
    res = ledger.reserve("p1", (win,), estimated_tokens=0, requests=1, now=100.0)
    assert res is not None
    # Second request exceeds usable=1.
    assert ledger.reserve("p1", (win,), estimated_tokens=0, requests=1, now=100.0) is None
    snaps = ledger.snapshots("p1")
    util, blocked, _reset = quota_status("p1", snaps, now=100.0)
    assert util == pytest.approx(1.0)
    assert blocked is not None


def test_quota_ledger_strict_int64_validation(tmp_path: Path) -> None:
    ledger = QuotaLedger(tmp_path / "quota.db")
    win = QuotaWindowSpec("tok", duration_s=60.0, token_allowance=1000, request_allowance=10)
    for bad in (True, False, 1.5, float("nan"), -1, 1 << 63):
        with pytest.raises(ValueError):
            ledger.reserve("p1", (win,), bad, now=100.0)  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            ledger.reserve("p1", (win,), 10, requests=bad, now=100.0)  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            ledger.observe(
                "p1",
                "tok",
                reset_at=200.0,
                allowance_tokens=bad,
                now=100.0,  # type: ignore[arg-type]
            )
    res = ledger.reserve("p1", (win,), 10, now=100.0)
    assert res is not None
    for bad in (True, 1.5, float("nan"), -1, 1 << 63):
        with pytest.raises(ValueError):
            ledger.reconcile(res, (win,), bad, now=101.0)  # type: ignore[arg-type]


def test_quota_ledger_prunes_expired_unreconciled_reservations_and_clears_stale_reset_at(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "quota.db"
    ledger = QuotaLedger(db_path)
    win = QuotaWindowSpec("short", duration_s=60.0, token_allowance=1000)
    res = ledger.reserve("p1", (win,), 100, now=100.0)
    assert res is not None
    # Never reconciled (simulating SIGKILL); after reset_at=120 passes, next write prunes it.
    res2 = ledger.reserve("p1", (win,), 50, now=200.0)
    assert res2 is not None
    with sqlite3.connect(db_path) as conn:
        ids = {row[0] for row in conn.execute("SELECT reservation_id FROM quota_reservations")}
    assert res.reservation_id not in ids
    assert res2.reservation_id in ids

    # Stale reset_at on expired cooldown is cleared when overwritten with reset_at=None.
    ledger.record_cooldown("p1", cooldown_until=200.0, reason="quota", reset_at=200.0, now=100.0)
    ledger.record_cooldown(
        "p1", cooldown_until=360.0, reason="rate_limited", reset_at=None, now=300.0
    )
    active = ledger.active_cooldown("p1", now=310.0)
    assert active is not None
    assert active.reset_at is None
    assert active.reason == "rate_limited"


def test_quota_ledger_does_not_chmod_existing_parent_dir_and_connect_skips_wal_pragma(
    tmp_path: Path,
) -> None:
    existing_dir = tmp_path / "existing"
    existing_dir.mkdir(mode=0o755)
    os.chmod(existing_dir, 0o755)
    ledger = QuotaLedger(existing_dir / "quota.db")
    assert stat.S_IMODE(existing_dir.stat().st_mode) == 0o755

    # Verify newly created parent gets 0o700.
    new_dir = tmp_path / "created_parent"
    QuotaLedger(new_dir / "quota.db")
    assert stat.S_IMODE(new_dir.stat().st_mode) == 0o700

    # Verify read path does not issue PRAGMA journal_mode=WAL.
    assert ledger.snapshots() == ()


# --------------------------------------------------------------------------- #
# 2. Routing & Selection
# --------------------------------------------------------------------------- #


def test_routing_needs_native_tools_and_debt_last_success_at(tmp_path: Path) -> None:
    plain = _provider("plain", supports_native_tools=False)
    native = _provider("native", supports_native_tools=True)
    req = RoutingRequest(model="m1", needs_native_tools=True)
    assert not provider_satisfies_request(plain, req)
    assert provider_satisfies_request(native, req)
    ranked = score_providers(
        [plain, native], ["m1"], None, requirements={"needs_native_tools": True}
    )
    assert [name for name, _, _ in ranked] == ["native"]

    # Concurrent transient failure in Session B must NOT drop Session A's brand-new quarantine.
    ledger_path = tmp_path / "routing-state.json"
    seed = DebtStore(ledger_path)
    seed.record({"provider": "p1", "usage": {"total_tokens": 100}})
    seed._debts["p1"].last_seen = 100.0
    seed._debts["p1"].last_success_at = 100.0
    seed.save()

    session_a = DebtStore(ledger_path)
    session_a.load()
    session_b = DebtStore(ledger_path)
    session_b.load()

    session_b.record({"provider": "p1", "failure_reason": "error: HTTP 503"})
    session_b._debts["p1"].last_seen = 160.0
    session_b.save()

    session_a.record({"provider": "p1", "failure_reason": "auth_error: bad key"})
    session_a._debts["p1"].disable_at = 150.0
    session_a._debts["p1"].last_seen = 150.0
    session_a.save()

    reloaded = DebtStore(ledger_path)
    reloaded.load()
    assert reloaded.as_mapping()["p1"].disable_reason == "auth_error: bad key"
    assert reloaded.as_mapping()["p1"].disable_at == 150.0


def test_lane_state_refill_uses_now_and_retry_after_and_guards_none_rpm() -> None:
    lane = LaneState(requests_per_minute=60.0, max_in_flight=4, request_slots=1.0)
    lane._request_slots_updated_at = 1000.0
    # With retry_after_count=25, effective rate is 30 rpm (0.5/s), so 1s refills +0.5.
    assert lane.reserve(retry_after_count=25, now=1001.0) is True
    assert lane.request_slots == pytest.approx(0.5)
    assert lane.has_request_slot(retry_after_count=25, now=1001.5) is False
    assert lane.has_request_slot(retry_after_count=25, now=1002.0) is True

    # configure_from_provider guards requests_per_minute=None.
    lane2 = LaneState()
    lane2.configure_from_provider(
        SimpleNamespace(requests_per_minute=None, max_in_flight=2, rpm=30)
    )
    assert lane2.requests_per_minute == 30.0
    assert lane2.max_in_flight == 2

    # estimated_prompt_tokens guards non-dict messages.
    assert estimated_prompt_tokens({"messages": ["raw", None, 42, {"content": "hello"}]}) >= 4096


def test_selection_unmeasured_hint_never_outranks_measured_and_dimensionless_tie_break() -> None:
    now = 10_000.0
    measured = _provider("measured", priority=0, throughput_hint_tps=0.0)
    unmeasured_hint = _provider("hinted", priority=0, throughput_hint_tps=200.0)
    debt = {
        "measured": ProviderDebt(
            requests=10,
            failed_requests=0,
            cost=0.50,
            latency_total_s=10.0,
            latency_count=10,
            tokens_per_s=80.0,
            tokens_per_s_total=800.0,
            tokens_per_s_count=10,
            last_seen=now,
        )
    }
    ordered = order_candidates(
        [measured, unmeasured_hint],
        debt=debt,
        incumbent=None,
        rotation_offset=0,
        now=now,
    )
    assert [p.name for p in ordered] == ["measured", "hinted"]

    # Dimensionless throughput must not swamp latency difference (e.g. 1s vs 9s latency).
    fast_low_lat = quality_score(
        {
            "requests": 5,
            "cost": 0.0,
            "latency_total_s": 5.0,
            "latency_count": 5,
            "tokens_per_s": 40.0,
            "last_seen": now,
        },
        now=now,
    )
    high_lat_high_tps = quality_score(
        {
            "requests": 5,
            "cost": 0.0,
            "latency_total_s": 45.0,
            "latency_count": 5,
            "tokens_per_s": 200.0,
            "last_seen": now,
        },
        now=now,
    )
    assert fast_low_lat is not None and high_lat_high_tps is not None
    assert fast_low_lat < high_lat_high_tps


# --------------------------------------------------------------------------- #
# 3. Diffundo Types & ProviderConfig
# --------------------------------------------------------------------------- #


def test_cached_tokens_and_zero_cached_price_vs_unset_and_provider_config(tmp_path: Path) -> None:
    free_cache = _provider("free_c", price_per_1m_in=2.0, price_per_1m_cached_in=0.0)
    unset_cache = _provider("unset_c", price_per_1m_in=2.0)
    assert unset_cache.price_per_1m_cached_in is None
    for usage in (
        {
            "input_tokens": 1_000_000,
            "output_tokens": 0,
            "input_tokens_details": {"cached_tokens": 500_000},
        },
        {"input_tokens": 1_000_000, "output_tokens": 0, "cached_input_tokens": 500_000},
        {"input_tokens": 1_000_000, "output_tokens": 0, "cached_tokens": 500_000},
    ):
        assert cached_tokens(usage) == 500_000
        assert estimate_cost(free_cache, usage) == pytest.approx(1.0)
        assert estimate_cost(unset_cache, usage) == pytest.approx(2.0)

    # Disjoint Anthropic usage bills input_tokens and cache_read_input_tokens separately.
    disjoint_usage = {
        "input_tokens": 1_000_000,
        "output_tokens": 0,
        "cache_read_input_tokens": 500_000,
    }
    assert cached_tokens(disjoint_usage) == 500_000
    assert estimate_cost(free_cache, disjoint_usage) == pytest.approx(2.0)
    assert estimate_cost(unset_cache, disjoint_usage) == pytest.approx(3.0)

    # provider_config reconciles cache_read_price/price_per_1m_cached_in and sanitizes quarantine.
    cfg = tmp_path / "providers.json"
    cfg.write_text(
        json.dumps(
            {
                "providers": [
                    {
                        "name": "good",
                        "tier": "fast",
                        "base_url": "https://api.example.invalid/v1",
                        "model": "m1",
                        "price_per_1m_in": 2.0,
                        "cache": {"cache_read_price": 0.25},
                    },
                    {
                        "name": "conflict",
                        "tier": "fast",
                        "base_url": "https://api.example.invalid/v1",
                        "model": "m1",
                        "price_per_1m_in": 2.0,
                        "price_per_1m_cached_in": 0.5,
                        "cache": {"cache_read_price": 0.25},
                    },
                    {
                        "name": "leak",
                        "tier": "sk-supersecret123456",
                        "base_url": "https://alice:topsecretpw@api.example.invalid/v1",
                        "model": "m1",
                    },
                ]
            }
        ),
        encoding="utf-8",
    )
    loaded = load_providers(cfg)
    assert [p.name for p in loaded] == ["good"]
    assert loaded[0].price_per_1m_cached_in == 0.25
    assert loaded[0].cache_capability.cache_read_price == 0.25

    q_text = provider_quarantine_path(cfg).read_text(encoding="utf-8")
    assert "topsecretpw" not in q_text
    assert "alice:" not in q_text
    assert "sk-supersecret123456" not in q_text
    assert "price_per_1m_cached_in and cache_read_price must agree" in q_text


# --------------------------------------------------------------------------- #
# 4. Diffundo Errors & Wire
# --------------------------------------------------------------------------- #


def test_sandbox_restricted_local_only_and_codex_config_400_param() -> None:
    p = _provider("p1")
    err_403 = classify_http(
        p, 403, json.dumps({"error": {"type": "permission_denied", "message": "API key denied"}})
    )
    assert err_403.outcome is ProviderOutcome.AUTH_ERROR
    err_401 = classify_http(p, 401, "permission_denied in sandbox org")
    assert err_401.outcome is ProviderOutcome.AUTH_ERROR
    err_400 = classify_http(p, 400, "sandbox prompt rejected")
    assert err_400.outcome is ProviderOutcome.REFUSAL
    assert not sandbox_restriction_detected("permission_denied")

    local_cause = urllib.error.URLError(PermissionError(errno.EPERM, "Operation not permitted"))
    local_err = ProviderError("p1", ProviderOutcome.ERROR, "transport error", local_cause)
    assert local_err.outcome is ProviderOutcome.SANDBOX_RESTRICTED

    # codex_config_400 must not treat non-empty param on context_length_exceeded as CONFIG_ERROR.
    assert not codex_config_400(
        json.dumps(
            {
                "error": {
                    "type": "invalid_request_error",
                    "code": "context_length_exceeded",
                    "param": "input",
                    "message": "Your input exceeds the context window",
                }
            }
        )
    )
    assert not codex_config_400(
        json.dumps(
            {
                "error": {
                    "type": "invalid_request_error",
                    "code": "invalid_prompt",
                    "param": "input",
                    "message": "Violates usage policy",
                }
            }
        )
    )
    assert codex_config_400(
        json.dumps({"error": {"code": "unsupported_parameter", "param": "reasoning.effort"}})
    )


def test_codex_sse_flat_error_and_null_guards_and_chat_stream_tool_calls() -> None:
    codex = _provider("codex", auth=AuthMode.CODEX_CHATGPT, protocol=Protocol.CODEX_RESPONSES)
    flat_sse = (
        'data: {"type": "error", "code": "server_error", "message": "backend overloaded"}\n\n'
    )
    _payload, _text, stream_err = parse_codex_sse(codex, flat_sse, "tok")
    assert stream_err is not None
    assert stream_err.outcome is ProviderOutcome.ERROR

    null_sse = 'data: {"type": "response.completed", "response": {"output": null}}\n\n'
    payload, text, stream_err = parse_codex_sse(codex, null_sse, "tok")
    assert stream_err is None
    assert text == ""

    null_content_sse = (
        'data: {"type": "response.completed", "response": {"output": ['
        '{"type": "message", "content": null}, '
        '{"type": "message", "content": [{"type": "output_text", "text": null}]}]}}\n\n'
    )
    payload, text, stream_err = parse_codex_sse(codex, null_content_sse, "tok")
    assert stream_err is None
    assert text == ""

    # Chat stream tool call assembly: repeated prefix deltas, type=None, O(N) args.
    events = [
        {
            "choices": [
                {
                    "index": 0,
                    "delta": {
                        "tool_calls": [
                            {
                                "index": 0,
                                "id": "call_1",
                                "type": None,
                                "function": {"name": "get_", "arguments": '{"a":'},
                            }
                        ]
                    },
                }
            ]
        },
        {
            "choices": [
                {
                    "index": 0,
                    "delta": {
                        "tool_calls": [
                            {
                                "index": 0,
                                "function": {"name": "get_status", "arguments": '"ok"}'},
                            }
                        ]
                    },
                    "finish_reason": "tool_calls",
                }
            ]
        },
    ]
    assembled = chat_stream_payload(_provider("p1"), events)
    tool_call = assembled["choices"][0]["message"]["tool_calls"][0]
    assert tool_call["type"] == "function"
    assert tool_call["function"]["name"] == "get_get_status"
    assert tool_call["function"]["arguments"] == '{"a":"ok"}'


def test_epoch_ns_retry_after_402_400_and_exchange_redaction() -> None:
    future_ns = (time.time() + 30.0) * 1_000_000_000.0
    delay = _epoch_to_delay(future_ns, allow_relative=False)
    assert delay is not None and 20.0 <= delay <= 35.0

    p = _provider("p1")
    router = Diffundo((p,))
    for status, body in (
        (402, b'{"error":{"message":"billing limit"}}'),
        (400, b'{"error":{"code":"insufficient_quota","message":"no credits"}}'),
    ):
        http_err = urllib.error.HTTPError(
            "https://api.example.invalid/v1/chat/completions",
            status,
            "Err",
            hdrs={"Retry-After": "45"},  # type: ignore[arg-type]
            fp=io.BytesIO(body),
        )
        classified, _cause = _classified_http_failure(router, p, http_err, "sk-secret")
        assert classified.outcome is ProviderOutcome.QUOTA
        assert classified.retry_after_s == pytest.approx(45.0)

    class _BoomOpener:
        def open(self, *_args: Any, **_kwargs: Any) -> Any:
            raise urllib.error.URLError("failed https://u:pw@host with sk-secret")

    with pytest.raises(ProviderError) as exc_info:
        _exchange(
            router,
            p,
            _BoomOpener(),  # type: ignore[arg-type]
            SimpleNamespace(),  # type: ignore[arg-type]
            1.0,
            "sk-secret",
            lambda r: r,
        )
    assert "sk-secret" not in str(exc_info.value)
    assert "u:pw@" not in str(exc_info.value)


# --------------------------------------------------------------------------- #
# 5. Diffundo Concurrency, Pause & Pinning
# --------------------------------------------------------------------------- #


def test_diffundo_concurrency_status_pause_fast_fail_and_validation() -> None:
    p = _provider("p1", rpm=1)
    rt = ProviderRuntime(p, 5)
    assert isinstance(rt.lock, type(threading.Lock()))

    # ProviderRuntime.status() agrees with admit() on elapsed COOLDOWN + probe/empty bucket.
    rt.health = HealthState.COOLDOWN
    rt.cooldown_until = time.monotonic() - 1.0
    rt.probe_in_flight = True
    assert not rt.admit(time.monotonic(), None)
    assert rt.status(None, lambda: False) is ProviderStatus.HALF_OPEN
    rt.probe_in_flight = False
    assert rt.bucket.try_take() is True
    assert not rt.admit(time.monotonic(), None)
    assert rt.status(None, lambda: False) is ProviderStatus.RATE_LIMITED

    # PauseTracker.wake() wakes a waiter on a DIFFERENT event loop / thread.
    tracker = PauseTracker()
    ready = False
    started_wait = threading.Event()
    result_box: list[float] = []

    def waiter_thread() -> None:
        async def run_wait() -> None:
            started_wait.set()
            elapsed = await tracker.wait(5.0, ready=lambda: ready, next_delay=lambda: 5.0)
            result_box.append(elapsed)

        asyncio.run(run_wait())

    thread = threading.Thread(target=waiter_thread)
    thread.start()
    assert started_wait.wait(timeout=2.0)
    time.sleep(0.05)
    ready = True
    tracker.wake()
    thread.join(timeout=2.0)
    assert not thread.is_alive()
    assert result_box and result_box[0] < 1.0

    # _await_candidates returns [] immediately (no 15s spin) when all candidates are excluded.
    quarantined = _provider("q1")
    debt = {"q1": ProviderDebt(disable_reason="auth_error: bad", disable_at=time.time())}
    router = Diffundo((quarantined,), pause_timeout_s=15.0, debt=debt)
    t0 = time.monotonic()
    with pytest.raises(AllProvidersFailed):
        asyncio.run(
            router.call(ProviderTier.FAST, {"messages": [{"role": "user", "content": "hi"}]})
        )
    assert time.monotonic() - t0 < 1.0

    # Validation: breaker_window_size >= 1 and finite budget_usd >= 0.
    with pytest.raises(ValueError, match="breaker_window_size"):
        Diffundo((p,), breaker_window_size=0)
    router_ok = Diffundo((p,))
    for bad_budget in (float("nan"), float("inf"), -0.01):
        with pytest.raises(ValueError, match="budget_usd"):
            asyncio.run(
                router_ok.call(
                    ProviderTier.FAST,
                    {"messages": [{"role": "user", "content": "hi"}]},
                    budget_usd=bad_budget,
                )
            )

    # rotate_cache_identity works even when _provider_lease is None.
    old_codex = router_ok.codex_session_id
    old_opencode = router_ok.opencode_session_id
    router_ok.rotate_cache_identity()
    assert router_ok.codex_session_id != old_codex
    assert router_ok.opencode_session_id != old_opencode

    # None-safe quota_tokens_used.
    assert (
        quota_tokens_used(
            {
                "input_tokens": None,
                "prompt_tokens": 100,
                "output_tokens": None,
                "completion_tokens": 50,
            },
            999,
        )
        == 150
    )


def test_attempt_failed_records_disabled_before_admission_deadline_return() -> None:
    p = _provider("p1")
    router = Diffundo((p,))
    rt = router._runtime("p1")
    state = SimpleNamespace(
        last_exc=None,
        admission_deadline=time.monotonic() - 1.0,
        auth_refreshed=False,
        note_evidence=lambda _exc: None,
    )
    exc = ProviderError("p1", ProviderOutcome.AUTH_ERROR, "HTTP 401: invalid key", http_status=401)
    asyncio.run(router._attempt_failed(p, rt, state, exc))  # type: ignore[arg-type]
    assert rt.health is HealthState.DISABLED
    assert rt.auth_quarantine_fingerprint is not None


# --------------------------------------------------------------------------- #
# 6. OAuth & Auth
# --------------------------------------------------------------------------- #


def test_oauth_ensure_fresh_checks_expiry_on_rejected_and_cas_and_parent_symlink(
    tmp_path: Path,
) -> None:
    store_dir = tmp_path / "oauth_store"
    store = oauth.OAuthStore(store_dir / "oauth.json")
    now = 1_000.0
    expired_doc = oauth.OAuthDoc("codex", "disk-expired", "ref-1", now - 10.0, "acct-1")
    store.save_provider(expired_doc)

    refreshed_calls = 0

    def fake_refresh(_refresh_token: str) -> oauth.RefreshedTokens:
        nonlocal refreshed_calls
        refreshed_calls += 1
        return oauth.RefreshedTokens("brand-new", 3600.0, "ref-2", "acct-1")

    manager = oauth.TokenManager(
        "codex",
        store,
        issuer="http://127.0.0.1:9",
        refresh=fake_refresh,
        clock=lambda: now,
    )
    token, acct = manager.ensure_fresh(rejected="other-old-token")
    assert token == "brand-new"
    assert acct == "acct-1"
    assert refreshed_calls == 1

    # Symlinked / non-dir parent fails closed with OAuthStoreError.
    file_parent = tmp_path / "not_a_dir"
    file_parent.write_text("x", encoding="utf-8")
    bad_store = oauth.OAuthStore(file_parent / "oauth.json")
    with pytest.raises(oauth.OAuthStoreError):
        bad_store.remove_provider("codex")
    with pytest.raises(oauth.OAuthStoreError):
        bad_store.mark_disabled("codex")

    symlink_parent = tmp_path / "symlink_dir"
    symlink_parent.symlink_to(store_dir)
    sym_store = oauth.OAuthStore(symlink_parent / "oauth.json")
    with pytest.raises(oauth.OAuthStoreError):
        sym_store.remove_provider("codex")


def test_oauth_device_flow_poll_and_auth_read_stdin_key(monkeypatch: pytest.MonkeyPatch) -> None:
    flow = oauth.DeviceFlow("codex", issuer="http://127.0.0.1:9", http_timeout_s=30.0)
    code = oauth.UserCode("http://127.0.0.1:9/codex/device", "ABCD-1234", "dev-1", interval=10.0)
    seen_timeouts: list[float] = []

    def slow_approve(
        _issuer: str, _dev_id: str, _uc: str, timeout_s: float
    ) -> oauth.AuthorizationCode:
        seen_timeouts.append(timeout_s)
        time.sleep(0.05)
        return oauth.AuthorizationCode("auth-code", "verifier")

    monkeypatch.setattr(oauth, "poll_device_token", slow_approve)
    # Approval arrives slightly past deadline; approved code must still be returned.
    approved = flow.poll(code, max_wait_s=0.02)
    assert approved.code == "auth-code"
    assert seen_timeouts and seen_timeouts[0] <= 0.02

    # Cancel wakes immediately instead of sleeping code.interval=10.0s.
    cancel = threading.Event()
    monkeypatch.setattr(oauth, "poll_device_token", lambda *_a: None)
    threading.Timer(0.05, cancel.set).start()
    t0 = time.monotonic()
    with pytest.raises(oauth.DeviceFlowCanceled):
        flow.poll(code, cancel=cancel, max_wait_s=5.0)
    assert time.monotonic() - t0 < 1.0

    # auth.read_stdin_key rejects oversized key instead of truncating.
    exact = ("a" * auth.MAX_API_KEY_BYTES) + "\r\n"
    assert len(auth.read_stdin_key(io.StringIO(exact))) == auth.MAX_API_KEY_BYTES
    oversized = ("a" * auth.MAX_API_KEY_BYTES) + "\r\nEXTRA"
    with pytest.raises(auth.AuthSchemaError, match="too long"):
        auth.read_stdin_key(io.StringIO(oversized))


# --------------------------------------------------------------------------- #
# 7. Benchmark, PromptOptimize, Prompts & LM
# --------------------------------------------------------------------------- #


def test_benchmark_env_scrubbing_validation_and_trace_counts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "sk-do-not-leak")
    monkeypatch.setenv("CUSTOM_SECRET_TOKEN", "top-secret-canary")
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "-C", str(repo), "init", "-q", "-b", "main"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "t"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@invalid"], check=True)
    (repo / "a.txt").write_text("hi\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-qm", "init"], check=True)
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()

    check_cmd = [
        "{python}",
        "-c",
        (
            "import os, sys; "
            "sys.exit(1 if 'OPENAI_API_KEY' in os.environ "
            "or 'CUSTOM_SECRET_TOKEN' in os.environ else 0)"
        ),
    ]
    res = benchmark._verify_accepted({"check": check_cmd}, repo, tmp_path, base)
    assert res.checked is True

    # load_cases rejects string followups / providers.
    bad_followups = tmp_path / "bad_f.jsonl"
    bad_followups.write_text(
        json.dumps(
            {"id": "c1", "split": "train", "task": "do it", "check": ["true"], "followups": "nope"}
        )
        + "\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="followups"):
        benchmark.load_cases(bad_followups)

    bad_providers = tmp_path / "bad_p.jsonl"
    bad_providers.write_text(
        json.dumps(
            {
                "id": "c1",
                "split": "train",
                "task": "do it",
                "check": ["true"],
                "providers": "openai",
            }
        )
        + "\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="providers"):
        benchmark.load_cases(bad_providers)

    # _trace_event_counts removes failed/rejected children from pending and active.
    events = [
        {
            "kind": "child_admitted",
            "task_id": "root",
            "payload": {"child_task_id": "c1", "parent_task_id": "root"},
        },
        {"kind": "run_task", "task_id": "c1", "generation": 1, "payload": {}},
        {
            "kind": "child_failed",
            "task_id": "c1",
            "generation": 1,
            "payload": {"child_task_id": "c1", "parent_task_id": "root"},
        },
        {
            "kind": "child_admitted",
            "task_id": "root",
            "payload": {"child_task_id": "c2", "parent_task_id": "root"},
        },
        {"kind": "run_task", "task_id": "c2", "generation": 1, "payload": {}},
        {
            "kind": "child_rejected",
            "task_id": "c2",
            "generation": 1,
            "payload": {"child_task_id": "c2", "parent_task_id": "root"},
        },
    ]
    _counts, peak_pending, peak_active, _tools = benchmark._trace_event_counts(events)
    assert peak_pending == 1
    assert peak_active == 1

    # ExperimentBudget.record guards NaN/negative/bool usage.
    budget = benchmark.ExperimentBudget(max_calls=10, max_tokens=1000, max_usd=1.0)
    tokens, cost = budget.record(
        {"total_tokens": float("nan"), "input_tokens": -5, "output_tokens": 12}, 0.1
    )
    assert tokens == 12
    assert cost == pytest.approx(0.1)


def test_benchmark_run_case_propagates_mid_rollout_budget_exceeded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    budget = benchmark.ExperimentBudget(max_calls=1, max_tokens=1000, max_usd=1.0)

    async def fake_execute_rollout(
        _case: Any,
        _config: Any,
        _repo: Any,
        _root: Any,
        tracker: benchmark._RolloutUsageTracker,
        *_args: Any,
    ) -> tuple[int, str]:
        tracker.owner = asyncio.current_task()
        tracker.observe(
            {
                "kind": "usage_event",
                "payload": {"usage": {"total_tokens": 50}, "estimated_cost_usd": 0.01},
            }
        )
        await asyncio.sleep(5.0)
        return 0, ""

    monkeypatch.setattr(benchmark, "_execute_rollout", fake_execute_rollout)
    case = {
        "id": "mid-cancel",
        "split": "train",
        "task": "do work",
        "check": ["true"],
        "files": {"a.txt": "x\n"},
    }
    policy = {"coding": "coding rules", "summary": "summary rules"}
    with pytest.raises(benchmark.ExperimentBudgetExceeded):
        benchmark.run_case(case, policy, output=tmp_path / "out", budget=budget)


def test_prompt_optimize_tracking_diffundo_should_promote_and_prompts(tmp_path: Path) -> None:
    # _TrackingDiffundo catches CostBudgetExceeded, records spend, raises ExperimentBudgetExceeded.
    seen_kwargs: list[dict[str, Any]] = []

    class _ExpensiveDelegate:
        async def call(self, _tier: Any, _prompt: Any, **kwargs: Any) -> Any:
            seen_kwargs.append(kwargs)
            raise CostBudgetExceeded("p1", 0.75, 0.50)

    budget = benchmark.ExperimentBudget(max_calls=10, max_tokens=1000, max_usd=0.50)
    ledger = prompt_optimize._CostLedger(budget)
    wrapped = prompt_optimize._wrap_tracking_diffundo(_ExpensiveDelegate(), ledger)
    with pytest.raises(benchmark.ExperimentBudgetExceeded):
        asyncio.run(wrapped.call(ProviderTier.FAST, {}, call_budget_s=12.0))
    assert seen_kwargs and seen_kwargs[0]["call_budget_s"] == 12.0
    assert budget.spent_usd() == pytest.approx(0.75)

    # should_promote rejects held-out test regression and NaN even when val pass count improves.
    base = {"coding": "base", "summary": "s"}
    cand = {"coding": "cand", "summary": "s"}
    assert not prompt_optimize.should_promote(
        base,
        cand,
        [{"passed": False, "score": 0.0}, {"passed": True, "score": 0.9}],
        [{"passed": True, "score": 0.95}, {"passed": True, "score": 0.95}],
        [{"passed": True, "score": 0.95}],
        [{"passed": True, "score": 0.50}],
    )
    assert not prompt_optimize.should_promote(
        base,
        cand,
        [{"passed": False, "score": 0.0}],
        [{"passed": True, "score": float("nan")}],
        [{"passed": True, "score": 0.9}],
        [{"passed": True, "score": 0.9}],
    )

    # grounded_feedback tolerates NaN floats via json_finite.
    fb = prompt_optimize.grounded_feedback(
        "coding",
        {"coding": "c", "summary": "s"},
        {"passed": True, "score": float("nan"), "cost_usd": float("inf")},
    )
    assert "<raw-row>" in fb

    # _effective_search_evals guards NaN cost_usd and run() rejects unknown --case IDs.
    eval_budget = benchmark.ExperimentBudget(max_calls=100, max_tokens=100_000, max_usd=10.0)
    assert (
        prompt_optimize._effective_search_evals(
            5,
            eval_budget,
            [{"tokens": 100, "calls": 1, "cost_usd": float("nan")}],
            evaluation_cases=2,
        )
        == 5
    )
    ds = tmp_path / "cases.jsonl"
    ds.write_text(
        json.dumps({"id": "known-case", "split": "train", "task": "t", "check": ["true"]}) + "\n",
        encoding="utf-8",
    )
    args = SimpleNamespace(
        dataset=ds,
        component="coding",
        optimizer="zero",
        max_evals=1,
        max_calls=10,
        max_tokens=1000,
        max_turns=2,
        max_workers=1,
        max_wall_s=10.0,
        budget_usd=1.0,
        output=tmp_path / "out",
        case=["known-case", "does-not-exist"],
        dry_run=True,
        no_deploy=True,
        provider=None,
        reflection_provider=None,
        tier="fast",
        seed=0,
    )
    with pytest.raises(ValueError, match="unknown benchmark case"):
        prompt_optimize.run(args)

    # prompts.py rejects bool/float version and empty {} policy.
    for bad_version in (True, 1.0):
        artifact = tmp_path / f"prompts_{type(bad_version).__name__}.json"
        artifact.write_text(
            json.dumps({"version": bad_version, "policy": {"coding": "a", "summary": "b"}}),
            encoding="utf-8",
        )
        with pytest.raises(ValueError, match="unsupported prompt artifact"):
            prompts.load_policy(artifact)

    with pytest.raises(ValueError):
        prompts.coding_prompt({})


def test_lm_copy_schema_scan_and_serialization() -> None:
    p = _provider("p1", price_per_1m_in=2.0, price_per_1m_cached_in=0.0, price_per_1m_out=4.0)
    router = Diffundo((p,))
    serialized = _CambiumLMMixin._serialize_diffundo(router)
    assert serialized is not None
    rebuilt = _CambiumLMMixin._deserialize_diffundo(serialized)
    assert rebuilt is not None
    assert rebuilt.router_config_snapshot().providers[0].price_per_1m_cached_in == 0.0

    # _deserialize_diffundo rejects non-dict root, NaN, and credentialed base_url.
    for bad_payload in (
        "[]",
        '{"providers": [], "call_budget_s": NaN}',
        json.dumps(
            {
                "providers": [
                    {
                        "name": "p1",
                        "tier": "fast",
                        "base_url": "https://user:secret@api.example.invalid/v1",
                        "api_key_env": "K",
                        "timeout_s": 10.0,
                        "max_retries": 0,
                        "rpm": 10,
                        "enabled": True,
                        "model": "m1",
                        "priority": 0,
                        "cooldown_s": 0.0,
                        "price_per_1m_in": 0.0,
                        "price_per_1m_out": 0.0,
                    }
                ]
            }
        ),
    ):
        with pytest.raises(RuntimeError, match="invalid serialized Diffundo state"):
            _CambiumLMMixin._deserialize_diffundo(bad_payload)

    # _safe_kwargs allows response_format schema with secret-like field names and empty callbacks.
    safe = _CambiumLMMixin._safe_kwargs(
        {
            "callbacks": [],
            "response_format": {
                "type": "json_schema",
                "json_schema": {
                    "schema": {
                        "properties": {
                            "author": {"type": "string"},
                            "token_count": {"type": "integer"},
                            "session_dir": {"type": "string"},
                        }
                    }
                },
            },
        }
    )
    assert "callbacks" not in safe
    assert "response_format" in safe

    # _message rejects NaN in part.args.
    msg = SimpleNamespace(
        role="assistant",
        name=None,
        parts=[SimpleNamespace(type="tool_call", id="c1", name="fn", args={"x": float("nan")})],
    )
    with pytest.raises(ValueError):
        _CambiumLMMixin._message(msg)

    # _request_parts allows tool parameter schemas naming session_dir / token_count / author.
    fake_request = SimpleNamespace(
        config=SimpleNamespace(model_dump=lambda exclude_none=True: {}),
        messages=[
            SimpleNamespace(
                role="user",
                name=None,
                parts=[SimpleNamespace(type="text", text="hello")],
            )
        ],
        tools=[
            SimpleNamespace(
                name="inspect_session",
                description="inspect",
                strict=None,
                parameters={
                    "type": "object",
                    "properties": {
                        "session_dir": {"type": "string"},
                        "token_count": {"type": "integer"},
                        "author": {"type": "string"},
                    },
                },
            )
        ],
    )
    mixin = object.__new__(_CambiumLMMixin)
    mixin._provider_model = None
    mixin._budget_usd = None
    built_prompt, _m, _b = mixin._request_parts(fake_request)
    assert built_prompt["tools"][0]["name"] == "inspect_session"

    # CambiumLM.copy accepts rollout_id, generation fields, and empty callbacks=[].
    pytest.importorskip("dspy")
    lm = CambiumLM(router, ProviderTier.FAST, callbacks=[])
    copied = lm.copy(rollout_id=1, top_p=0.9, callbacks=[])
    assert copied.callbacks == []

    # prompt_optimize.metric guards NaN/Inf scores when dspy is installed.
    pred_nan = prompt_optimize.metric(
        None, SimpleNamespace(score=float("nan"), report="nan report")
    )
    assert pred_nan.score == 0.0
