"""Regression tests for Slice 5 Diffundo, routing, scheduler, wire, and OAuth fixes."""

from __future__ import annotations

import asyncio
import http.server
import json
import os
import stat
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from cambium import diffundo_runtime, oauth
from cambium.diffundo import Diffundo
from cambium.diffundo_errors import ProviderError, classify_http, redact_error_text
from cambium.diffundo_runtime import (
    ProviderRuntime,
    credential_fingerprint,
    quota_tokens_used,
)
from cambium.diffundo_types import (
    CredentialSource,
    HealthState,
    ProviderConfig,
    ProviderOutcome,
    ProviderTier,
)
from cambium.diffundo_wire import (
    CodexResponsesTransport,
    RawResponse,
    inject_anthropic_cache_control,
    parse_codex_sse,
)
from cambium.oauth import (
    DEFAULT_HTTP_TIMEOUT_S,
    DEFAULT_LOCK_TIMEOUT_S,
    OAuthStoreError,
    RefreshUnavailableError,
    TokenManager,
    _validate_lock_file_stat,
    refresh_access_token,
)
from cambium.provider_config import AuthMode, Protocol
from cambium.provider_scheduler import QuotaLedger, QuotaWindowSpec
from cambium.routing import DebtStore, LaneState, ProviderDebt


def _chat_provider(
    name: str,
    *,
    model: str = "m1",
    priority: int = 0,
    max_retries: int = 0,
    cooldown_s: float = 10.0,
    supports_prompt_cache_key: bool = False,
) -> ProviderConfig:
    return ProviderConfig(
        name=name,
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1:1/v1",
        api_key_env="UNUSED",
        auth=AuthMode.NONE,
        model=model,
        priority=priority,
        max_retries=max_retries,
        cooldown_s=cooldown_s,
        supports_prompt_cache_key=supports_prompt_cache_key,
    )


def _codex_provider(name: str = "codex", *, max_retries: int = 0) -> ProviderConfig:
    return ProviderConfig(
        name=name,
        tier=ProviderTier.STRONG,
        base_url="",
        api_key_env="",
        model="gpt-5-codex",
        auth=AuthMode.CODEX_CHATGPT,
        protocol=Protocol.CODEX_RESPONSES,
        max_retries=max_retries,
    )


# --------------------------------------------------------------------------- #
# 1. Disjoint cache token conservation
# --------------------------------------------------------------------------- #


def test_disjoint_cache_tokens_conserved_in_quota_and_debt() -> None:
    disjoint_usage = {
        "input_tokens": 100,
        "cache_read_input_tokens": 500,
        "cache_creation_input_tokens": 50,
        "output_tokens": 40,
    }
    assert quota_tokens_used(disjoint_usage, 9999) == 690

    inclusive_usage = {
        "prompt_tokens": 600,
        "prompt_tokens_details": {"cached_tokens": 500},
        "completion_tokens": 40,
    }
    assert quota_tokens_used(inclusive_usage, 9999) == 640

    explicit_total_usage = {**disjoint_usage, "total_tokens": 700}
    assert quota_tokens_used(explicit_total_usage, 9999) == 700

    assert quota_tokens_used({"input_tokens": 100}, 4321) == 4321
    assert quota_tokens_used(None, 4321) == 4321

    debt = ProviderDebt()
    debt.record({"usage": disjoint_usage})
    assert debt.tokens == 690
    debt.record({"usage": inclusive_usage})
    assert debt.tokens == 690 + 640


# --------------------------------------------------------------------------- #
# 2. QuotaLedger.observe() / reconcile() window alignment
# --------------------------------------------------------------------------- #


def test_quota_ledger_observe_realigns_active_reservations_for_reconcile(tmp_path: Path) -> None:
    ledger = QuotaLedger(tmp_path / "quota.sqlite")
    spec = QuotaWindowSpec(name="hourly", duration_s=3600, token_allowance=20000)
    now = time.time()
    reservation = ledger.reserve("p1", (spec,), 4096, now=now)
    assert reservation is not None

    shifted_reset = now + 3615.0
    ledger.observe(
        "p1",
        "hourly",
        reset_at=shifted_reset,
        allowance_tokens=20000,
        remaining_tokens=19000,
        now=now + 1.0,
    )
    snap_after_observe = ledger.snapshots("p1")[0]
    assert snap_after_observe.reset_at == pytest.approx(shifted_reset)
    assert snap_after_observe.used_tokens == 1000 + 4096

    ledger.reconcile(reservation, (spec,), 250, now=now + 2.0)
    snap_after_reconcile = ledger.snapshots("p1")[0]
    assert snap_after_reconcile.reset_at == pytest.approx(shifted_reset)
    assert snap_after_reconcile.used_tokens == 1000 + 250


# --------------------------------------------------------------------------- #
# 3. Circuit-breaker admit_attempt & probe failure attribution
# --------------------------------------------------------------------------- #


def test_admit_attempt_rechecks_disabled_open_and_cooldown() -> None:
    codex = _codex_provider()
    runtime = ProviderRuntime(codex, window_size=5)
    cred_a = CredentialSource(access_token="tok-a")
    cred_b = CredentialSource(access_token="tok-b")

    # Disabled with auth quarantine: blocks same credential, releases on new credential.
    runtime.health = HealthState.DISABLED
    runtime.auth_quarantine_fingerprint = credential_fingerprint(codex, cred_a)
    with pytest.raises(ProviderError) as exc_info:
        asyncio.run(runtime.admit_attempt(codex, None, credential=cred_a))
    assert exc_info.value.outcome is ProviderOutcome.AUTH_ERROR

    assert asyncio.run(runtime.admit_attempt(codex, None, credential=cred_b)) is False
    assert runtime.health is HealthState.UNKNOWN

    # Disabled without auth quarantine: config error fails closed.
    runtime.health = HealthState.DISABLED
    runtime.auth_quarantine_fingerprint = None
    with pytest.raises(ProviderError) as cfg_exc:
        asyncio.run(runtime.admit_attempt(codex, None, credential=cred_b))
    assert cfg_exc.value.outcome is ProviderOutcome.CONFIG_ERROR

    # OPEN unexpired blocks with probe_already_in_flight=True; elapsed OPEN -> HALF_OPEN probe.
    runtime.health = HealthState.OPEN
    runtime.open_until = time.monotonic() + 30.0
    with pytest.raises(ProviderError) as open_exc:
        asyncio.run(runtime.admit_attempt(codex, None, credential=cred_b))
    assert open_exc.value.probe_already_in_flight is True

    runtime.open_until = time.monotonic() - 1.0
    assert asyncio.run(runtime.admit_attempt(codex, None, credential=cred_b)) is True
    assert runtime.health is HealthState.HALF_OPEN
    assert runtime.probe_in_flight is True
    runtime.probe_in_flight = False

    # COOLDOWN unexpired blocks with probe_already_in_flight=True.
    runtime.health = HealthState.COOLDOWN
    runtime.cooldown_until = time.monotonic() + 30.0
    with pytest.raises(ProviderError) as cd_exc:
        asyncio.run(runtime.admit_attempt(codex, None, credential=cred_b))
    assert cd_exc.value.probe_already_in_flight is True


def test_concurrent_healthy_failures_do_not_falsely_trip_open() -> None:
    provider = _chat_provider("p1")
    router = Diffundo((provider,), breaker_window_size=20, breaker_failure_threshold=0.5)
    runtime = router._runtime("p1")
    runtime.health = HealthState.HEALTHY

    async def run() -> None:
        both_in = asyncio.Event()
        entered = 0

        class _SyncFailTransport:
            def classify_error(self, status: int, message: str) -> ProviderOutcome | None:
                return None

            def post_sync(
                self,
                _router: Any,
                prov: ProviderConfig,
                _prompt: dict[str, Any],
                _timeout_s: float,
                _on_delta: Any = None,
            ) -> RawResponse:
                nonlocal entered
                entered += 1
                if entered == 2:
                    loop.call_soon_threadsafe(both_in.set)
                # Wait briefly so both calls are admitted while HEALTHY before failing.
                deadline = time.monotonic() + 2.0
                while entered < 2 and time.monotonic() < deadline:
                    time.sleep(0.005)
                raise ProviderError(prov.name, ProviderOutcome.ERROR, "HTTP 500: boom")

        loop = asyncio.get_running_loop()
        router._transports = {Protocol.CHAT_COMPLETIONS: _SyncFailTransport()}
        prompt = {"messages": [{"role": "user", "content": "hi"}]}
        results = await asyncio.gather(
            router._quota_wrapped_attempt(provider, prompt),
            router._quota_wrapped_attempt(provider, prompt),
            return_exceptions=True,
        )
        assert all(isinstance(item, ProviderError) for item in results)

    asyncio.run(run())
    assert runtime.health is HealthState.COOLDOWN

    # Direct unit caller omitting failed_probe still honors self.probing.
    direct = ProviderRuntime(provider, window_size=20)
    direct.health = HealthState.COOLDOWN
    direct.record_failure(10.0, open_backoff_base=2.0, breaker_threshold=0.5)
    assert direct.health is HealthState.OPEN


# --------------------------------------------------------------------------- #
# 4. Multi-hop fallback origin, stale-401 race & cache rotation
# --------------------------------------------------------------------------- #


def test_multi_hop_fallback_preserves_original_provider() -> None:
    p1 = _chat_provider("p1", model="m1", priority=0)
    p2 = _chat_provider("p2", model="m2", priority=1)
    p3 = _chat_provider("p3", model="m3", priority=2)
    router = Diffundo((p1, p2, p3), primary_provider="p1")

    class _HopTransport:
        def classify_error(self, status: int, message: str) -> ProviderOutcome | None:
            return None

        def post_sync(
            self,
            _router: Any,
            prov: ProviderConfig,
            _prompt: dict[str, Any],
            _timeout_s: float,
            _on_delta: Any = None,
        ) -> RawResponse:
            if prov.name in {"p1", "p2"}:
                raise ProviderError(prov.name, ProviderOutcome.QUOTA, "quota exhausted")
            return RawResponse(
                {
                    "model": prov.model,
                    "choices": [
                        {"message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}
                    ],
                },
                0.01,
            )

    router._transports = {Protocol.CHAT_COMPLETIONS: _HopTransport()}
    result = asyncio.run(
        router.call(ProviderTier.FAST, {"messages": [{"role": "user", "content": "go"}]})
    )
    assert result.provider == "p3"
    assert result.fell_back_from == "p1"


def test_stale_401_skips_refresh_and_does_not_quarantine_rotated_credential() -> None:
    codex = _codex_provider()
    cred_a = CredentialSource(access_token="tok-old")
    cred_b = CredentialSource(access_token="tok-new")
    refresh_calls: list[str] = []

    def refresher(_name: str, rejected: str) -> CredentialSource | None:
        refresh_calls.append(rejected)
        return None

    router = Diffundo((codex,), credential_source=cred_a, credential_refresh=refresher)
    # Simulate another concurrent task already rotating to cred_b.
    router._credential_source = cred_b
    assert asyncio.run(router._refresh_codex_credential("codex", sent_credential=cred_a)) is True
    assert refresh_calls == []

    # Refresh failure when credential rotated mid-refresh must NOT disable provider.
    router._credential_source = cred_a

    def rotating_fail_refresher(_name: str, rejected: str) -> CredentialSource | None:
        refresh_calls.append(rejected)
        router._credential_source = cred_b
        return None

    router._credential_refresh = rotating_fail_refresher
    state = diffundo_runtime.AttemptState(
        started_wall=time.time(),
        warm_lease_active=False,
        deadline=None,
        admission_deadline=None,
        on_status=None,
        sent_credential=cred_a,
    )
    runtime = router._runtime("codex")
    err_401 = ProviderError(
        "codex", ProviderOutcome.AUTH_ERROR, "HTTP 401: expired", http_status=401
    )
    step = asyncio.run(router._attempt_failed(codex, runtime, state, err_401))
    assert step is diffundo_runtime.RetryStep.STOP
    assert refresh_calls == ["tok-old"]
    assert runtime.health is not HealthState.DISABLED

    # When current credential still matches sent_credential, AUTH_ERROR disables/quarantines.
    state_same = diffundo_runtime.AttemptState(
        started_wall=time.time(),
        warm_lease_active=False,
        deadline=None,
        admission_deadline=None,
        on_status=None,
        sent_credential=cred_b,
        auth_refreshed=True,
    )
    asyncio.run(router._attempt_failed(codex, runtime, state_same, err_401))
    assert runtime.health is HealthState.DISABLED
    assert runtime.auth_quarantine_fingerprint == credential_fingerprint(codex, cred_b)


def test_rotate_cache_identity_adopts_supplied_value_and_validates() -> None:
    p1 = _chat_provider("p1", model="m1", supports_prompt_cache_key=True)
    router = Diffundo((p1,))
    router.bind_provider("p1", "m1", cache_identity="id-initial")

    adopted = router.rotate_cache_identity("id-adopted")
    assert adopted == "id-adopted"
    assert router.cache_identity == "id-adopted"
    assert router.provider_lease is not None
    assert router.provider_lease.cache_identity == "id-adopted"

    minted = router.rotate_cache_identity()
    assert minted.startswith("cambium-")
    assert minted != "id-adopted"

    with pytest.raises(ValueError, match="non-empty"):
        router.rotate_cache_identity("")

    unleased = Diffundo((p1,))
    assert unleased.rotate_cache_identity("id-unleased") == "id-unleased"
    assert unleased.opencode_session_id == "id-unleased"


# --------------------------------------------------------------------------- #
# 5. Errors, lane pacing, wire codecs & OAuth
# --------------------------------------------------------------------------- #


def test_error_classification_and_redaction() -> None:
    provider = _chat_provider("p1")
    err_429_billing = classify_http(provider, 429, '{"error":{"message":"billing team throttled"}}')
    assert err_429_billing.outcome is ProviderOutcome.RATE_LIMITED

    err_429_hard = classify_http(
        provider, 429, '{"error":{"message":"billing_hard_limit reached"}}'
    )
    assert err_429_hard.outcome is ProviderOutcome.QUOTA

    err_403_billing = classify_http(provider, 403, '{"error":{"message":"billing issue"}}')
    assert err_403_billing.outcome is ProviderOutcome.QUOTA

    err_402 = classify_http(provider, 402, "payment required")
    assert err_402.outcome is ProviderOutcome.QUOTA

    raw = (
        "connect failed https://user:p@ss/w0rd@api.example.com/v1/chat "
        "Authorization: Bearer sk-1234567890abcdef and Basic dXNlcjpwYXNz "
        "short Bearer abc"
    )
    redacted = redact_error_text(raw, "")
    assert "p@ss/w0rd" not in redacted
    assert "https://[REDACTED]@api.example.com/v1/chat" in redacted
    assert "Bearer [REDACTED]" in redacted
    assert "Basic [REDACTED]" in redacted
    assert "sk-1234567890abcdef" not in redacted
    assert "dXNlcjpwYXNz" not in redacted
    assert "short Bearer abc" in redacted

    assert (
        redact_error_text("https://registry.npmjs.org/@scope/pkg", "")
        == "https://registry.npmjs.org/@scope/pkg"
    )
    assert (
        redact_error_text("https://api.example.com:8443/v1/users/alice@example.com/profile", "")
        == "https://api.example.com:8443/v1/users/alice@example.com/profile"
    )
    assert (
        redact_error_text("https://token@api.example.com/v1/@scope/pkg", "")
        == "https://[REDACTED]@api.example.com/v1/@scope/pkg"
    )
    assert (
        redact_error_text(
            "https://user:pass@api.example.com/v1/users/alice@example.com/profile", ""
        )
        == "https://[REDACTED]@api.example.com/v1/users/alice@example.com/profile"
    )
    assert redact_error_text("Authorization: Basic YTpi", "") == "Authorization: Basic [REDACTED]"
    assert (
        redact_error_text("Authorization: Basic secretpw", "") == "Authorization: Basic [REDACTED]"
    )
    assert (
        redact_error_text("Authorization: Bearer abc123", "") == "Authorization: Bearer [REDACTED]"
    )
    assert redact_error_text("Basic authentication failed", "") == "Basic authentication failed"
    assert redact_error_text("short Bearer abc", "") == "short Bearer abc"


def test_debt_store_env_normalization_and_effective_home(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fake_home = tmp_path / "home"
    fake_home.mkdir()
    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setenv("CAMBIUM_ROUTING_STATE", "~/custom/../routing-state.json")
    store = DebtStore()
    assert store.path == (fake_home / "routing-state.json").resolve()

    monkeypatch.delenv("CAMBIUM_ROUTING_STATE")
    monkeypatch.setattr("cambium.routing.effective_home", lambda: fake_home)
    monkeypatch.setattr(
        "cambium.routing.DEFAULT_ROUTING_STATE_PATH",
        __import__(
            "cambium.routing", fromlist=["_IMPORT_DEFAULT_ROUTING_STATE_PATH"]
        )._IMPORT_DEFAULT_ROUTING_STATE_PATH,
    )
    default_store = DebtStore()
    assert default_store.path == fake_home / ".config" / "cambium" / "routing-state.json"


def test_lane_next_request_slot_at_refills_and_uses_retry_after_rate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    base_mono = 100.0
    monkeypatch.setattr("cambium.routing.time.monotonic", lambda: base_mono)
    lane = LaneState(requests_per_minute=60.0, request_slots=0.0)

    # With retry_after_count=25, effective rate drops from 60 -> 30 rpm (2s per slot).
    assert lane.next_request_slot_at(1000.0, retry_after_count=25) == pytest.approx(1002.0)

    # After 1.5s at 30 rpm, 0.75 slots have refilled, leaving 0.5s until 1.0 slot.
    base_mono = 101.5
    assert lane.next_request_slot_at(1001.5, retry_after_count=25) == pytest.approx(1002.0)

    # After 2.5s at 30 rpm, >= 1 slot is available.
    base_mono = 102.5
    assert lane.next_request_slot_at(1002.5, retry_after_count=25) is None


def test_anthropic_cache_control_ignores_schema_keys_and_skips_tool_messages() -> None:
    body = {
        "tools": [
            {
                "type": "function",
                "function": {
                    "name": "t1",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "cache_control": {"type": "string"},
                            "a": {"cache_control": {"type": "string"}},
                            "b": {"cache_control": {"type": "string"}},
                            "c": {"cache_control": {"type": "string"}},
                        },
                    },
                },
            }
        ],
        "messages": [
            {"role": "system", "content": "sys"},
            {"role": "user", "content": "u1"},
            {"role": "tool", "tool_call_id": "c1", "content": "tool-output"},
            {"role": "user", "content": "u2"},
        ],
    }
    marked = inject_anthropic_cache_control(body)
    assert marked["tools"][0]["cache_control"] == {"type": "ephemeral"}
    assert isinstance(marked["messages"][0]["content"], list)
    assert marked["messages"][2]["content"] == "tool-output"
    assert isinstance(marked["messages"][1]["content"], list)
    assert marked["messages"][1]["content"][0]["cache_control"] == {"type": "ephemeral"}


def test_codex_sse_null_ids_and_non_empty_output_backfill() -> None:
    provider = _codex_provider()
    events = [
        {
            "type": "response.output_text.delta",
            "item_id": None,
            "output_index": 0,
            "delta": "hello ",
        },
        {
            "type": "response.output_text.delta",
            "item_id": None,
            "output_index": 0,
            "delta": "world",
        },
        {
            "type": "response.completed",
            "response": {
                "output": [{"type": "message", "id": None, "content": []}],
                "usage": {"input_tokens": 5, "output_tokens": 2, "total_tokens": 7},
            },
        },
    ]
    stream = "\n".join(f"data: {json.dumps(ev)}" for ev in events)
    completed, text, err = parse_codex_sse(provider, stream, "tok")
    assert err is None
    assert text == "hello world"
    assert completed["response"]["output"][0]["content"] == [
        {"type": "output_text", "text": "hello world"}
    ]


def test_codex_transport_validates_path_and_concatenated_url() -> None:
    provider = _codex_provider()
    transport = CodexResponsesTransport()
    prompt = {"messages": [{"role": "user", "content": "hi"}]}

    for bad_path in ("@evil.example/v1", "backend-api/codex/responses", ""):
        router = Diffundo(
            (provider,),
            credential_source=CredentialSource(access_token="tok"),
            codex_profile={"api_origin": "https://chatgpt.com", "api_path": bad_path},
        )
        with pytest.raises(ProviderError) as exc_info:
            transport.post_sync(router, provider, prompt, 1.0)
        assert exc_info.value.outcome is ProviderOutcome.AUTH_ERROR


def test_oauth_deadline_and_lock_file_stat_validation(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    assert DEFAULT_LOCK_TIMEOUT_S > DEFAULT_HTTP_TIMEOUT_S

    class _Slow503Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            self.send_response(503)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"error":"unavailable"}')

        def log_message(self, format: str, *args: object) -> None:
            return

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Slow503Handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with pytest.raises(RefreshUnavailableError, match="deadline exceeded"):
            refresh_access_token(
                f"http://127.0.0.1:{port}",
                "client-id",
                "refresh-tok",
                timeout_s=1.0,
                max_retries=2,
                retry_base_delay_s=5.0,
                deadline=time.monotonic() + 0.2,
            )
    finally:
        server.shutdown()
        server.server_close()

    # TokenManager default refresh passes deadline strictly below lock_timeout_s.
    captured: dict[str, float] = {}

    def fake_refresh(
        issuer: str,
        client_id: str,
        refresh_token: str,
        timeout_s: float = DEFAULT_HTTP_TIMEOUT_S,
        *,
        deadline: float | None = None,
        **_kwargs: Any,
    ) -> Any:
        assert deadline is not None
        captured["budget"] = deadline - time.monotonic()
        raise RefreshUnavailableError("stop")

    monkeypatch.setattr(oauth, "refresh_access_token", fake_refresh)
    manager = TokenManager(
        "codex",
        store=oauth.OAuthStore(tmp_path / "oauth.json"),
        lock_timeout_s=5.0,
        refresh_timeout_s=30.0,
    )
    with pytest.raises(RefreshUnavailableError):
        manager._refresh("rt")
    assert 0.0 < captured["budget"] < 5.0

    # _validate_lock_file_stat rejects wrong uid and hard links.
    bad_uid = SimpleNamespace(
        st_mode=stat.S_IFREG | 0o600,
        st_uid=os.geteuid() + 1,
        st_nlink=1,
    )
    with pytest.raises(OAuthStoreError, match="owner"):
        _validate_lock_file_stat(bad_uid)  # type: ignore[arg-type]

    bad_nlink = SimpleNamespace(
        st_mode=stat.S_IFREG | 0o600,
        st_uid=os.geteuid(),
        st_nlink=2,
    )
    with pytest.raises(OAuthStoreError, match="hard links"):
        _validate_lock_file_stat(bad_nlink)  # type: ignore[arg-type]


def test_redact_error_text_handles_single_label_slash_pw_and_quoted_auth() -> None:
    assert (
        redact_error_text("https://user:p@ss/w0rd@internal/v1", "")
        == "https://[REDACTED]@internal/v1"
    )
    assert (
        redact_error_text("https://user:1234/pass@api.example.com/v1", "")
        == "https://[REDACTED]@api.example.com/v1"
    )
    assert (
        redact_error_text('Authorization: Bearer "sk-secret-123456"', "")
        == 'Authorization: Bearer "[REDACTED]"'
    )
    assert redact_error_text("Bearer 'secret123456'", "") == "Bearer '[REDACTED]'"
    for safe in (
        "https://api.example.com/@scope/pkg",
        "https://api.example.com:8080/users/alice@example.com",
        "http://internal:8080/@scope/pkg",
        "short Bearer abc",
        "Basic authentication failed",
    ):
        assert redact_error_text(safe, "") == safe
