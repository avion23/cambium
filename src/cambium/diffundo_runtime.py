"""Diffundo runtime — admission, retry state and provider selection.

The router orchestrates ProviderRuntime, AttemptState, CascadeState,
loop-local tier pauses, shared SQLite cooldown/quota evidence, and lane filters.
Health transitions: UNKNOWN/HEALTHY -> COOLDOWN on retryable failure,
COOLDOWN/HALF_OPEN probe failure -> OPEN, elapsed OPEN -> HALF_OPEN, and
successful probes -> HEALTHY. A full sliding failure window is a secondary
OPEN trip. Non-retryable auth/config failures disable; a changed credential
releases only an auth quarantine. Request-level outcomes never alter health.

Imports flow from runtime to diffundo_types/diffundo_errors and provider
scheduler/selection helpers, never back into Diffundo or its callers.
"""

from __future__ import annotations

import asyncio
import copy
import hashlib
import inspect
import math
import os
import random
import threading
import time
import uuid
import weakref
from collections import deque
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from enum import Enum
from typing import Any, cast

from .diffundo_errors import CallAdmissionDeadlineExceeded, ProviderError
from .diffundo_types import (
    DEFAULT_RETRY_MAX_DELAY_S,
    DEFAULT_SUMMARY_CALL_BUDGET_S,
    CallResult,
    CredentialSource,
    HealthState,
    ProviderConfig,
    ProviderOutcome,
    ProviderStatus,
    ProviderTier,
    is_opencode_destination,
)
from .provider_config import AuthMode, Protocol
from .provider_scheduler import (
    ProviderCooldown,
    ProviderLease,
    QuotaLedger,
    QuotaLedgerBusyError,
    QuotaLedgerError,
    QuotaWindowSpec,
    quota_snapshot_json,
)
from .selection import Candidate, order_candidates
from .stats import reported_input, reported_output, reported_total, usage_breakdown

__all__ = [
    "transient_shared_delay",
    "surfaced_error",
    "select_lanes",
    "failover_plan",
    "earliest_recovery",
    "COOLDOWN_EXEMPT_OUTCOMES",
    "REQUEST_LEVEL_OUTCOMES",
    "AttemptState",
    "CascadeState",
    "FailoverPlan",
    "LanePins",
    "LoopLocal",
    "PauseState",
    "PauseTracker",
    "ProviderRuntime",
    "RetryStep",
    "SharedQuota",
    "TierPauses",
    "TokenBucket",
    "budget_timeout",
    "credential_fingerprint",
    "effective_call_budget",
    "ensure_admission",
    "estimated_prompt_tokens",
    "failure_cooldown_s",
    "find_lane",
    "finite_retry_after",
    "is_finite_real",
    "jittered_retry_after",
    "model_lane_filter",
    "new_transport_cache_identity",
    "order_by_quality",
    "order_pinned_model",
    "pin_lane_filter",
    "quota_tokens_used",
    "recovery_lane_matches",
    "relaxed_request",
    "seconds_left",
    "reset_at",
    "retry_delay",
    "summary_call_budget",
    "terminal_pin_origin",
]


# --------------------------------------------------------------------------- #
# Scalar rules
# --------------------------------------------------------------------------- #


def is_finite_real(value: Any) -> bool:
    """Whether ``value`` is a finite int/float (bool excluded)."""
    return (
        not isinstance(value, bool)
        and isinstance(value, int | float)
        and math.isfinite(float(value))
    )


def effective_call_budget(
    default_s: float, call_budget_s: float | None, max_call_budget_s: float | None
) -> float:
    """Validate the per-call budget and apply the caller's outer cap."""
    budget = default_s if call_budget_s is None else call_budget_s
    if not is_finite_real(budget) or budget <= 0:
        raise ValueError("call_budget_s must be a finite positive number")
    if max_call_budget_s is None:
        return float(budget)
    if not is_finite_real(max_call_budget_s) or max_call_budget_s <= 0:
        raise ValueError("max_call_budget_s must be a finite positive number")
    return min(float(budget), float(max_call_budget_s))


def summary_call_budget(call_budget_s: float, summary_call_budget_s: float | None) -> float:
    """Summary budget: an explicit finite positive value, else twice the call budget."""
    if summary_call_budget_s is None:
        return max(DEFAULT_SUMMARY_CALL_BUDGET_S, float(call_budget_s) * 2.0)
    if not is_finite_real(summary_call_budget_s) or summary_call_budget_s <= 0:
        raise ValueError("summary_call_budget_s must be a finite positive number")
    return float(summary_call_budget_s)


def seconds_left(deadline: float | None) -> float | None:
    """Seconds left before ``deadline`` (None when unbounded)."""
    if deadline is None:
        return None
    return deadline - time.monotonic()


def ensure_admission(admission_deadline: float | None) -> None:
    """Raise once the caller's provider admission deadline has passed."""
    if admission_deadline is not None and time.monotonic() >= admission_deadline:
        raise CallAdmissionDeadlineExceeded("provider admission deadline exceeded")


def budget_timeout(provider: ProviderConfig, cause: BaseException | None = None) -> ProviderError:
    """The TIMEOUT error raised once the logical call budget is spent."""
    return ProviderError(
        provider.name,
        ProviderOutcome.TIMEOUT,
        "call budget exhausted",
        cause,
        budget_exhausted=True,
    )


def reset_at(retry_after_s: float | None) -> float | None:
    """Wall-clock reset time for a positive server Retry-After, else None."""
    if retry_after_s is not None and retry_after_s > 0:
        return time.time() + retry_after_s
    return None


def finite_retry_after(retry_after_s: float | None) -> float | None:
    """A usable non-negative finite Retry-After, else None."""
    if retry_after_s is not None and math.isfinite(retry_after_s) and retry_after_s >= 0:
        return float(retry_after_s)
    return None


def retry_delay(base_delay_s: float, attempt_no: int, *, prev_delay: float | None = None) -> float:
    """Decorrelated-jitter backoff, decoupled from ``provider.cooldown_s``.

    Starts at ``base_delay_s`` (~1.0s) and caps at ``DEFAULT_RETRY_MAX_DELAY_S`` (20s).
    """
    base = max(0.0, float(base_delay_s))
    if base == 0.0:
        return 0.0
    cap = max(base, DEFAULT_RETRY_MAX_DELAY_S)
    if prev_delay is None:
        upper = min(cap, base * (2.0 ** (attempt_no + 1)))
    else:
        upper = min(cap, max(base, prev_delay) * 3.0)
    return random.uniform(base, max(base, upper))


def jittered_retry_after(retry_after_s: float) -> float:
    """Honor server Retry-After with positive jitter to break thundering herds."""
    delay = max(0.0, float(retry_after_s))
    if delay == 0.0:
        return 0.0
    return delay + random.uniform(0.0, min(1.0, 0.2 * delay))


def failure_cooldown_s(
    provider: ProviderConfig,
    outcome: ProviderOutcome | None,
    retry_after_s: float | None,
    *,
    fallback_delay_s: float | None,
    retry_base_delay_s: float,
) -> float:
    """Local cooldown for one failure; ``retry_after_s`` is finite or None."""
    if outcome is ProviderOutcome.RATE_LIMITED:
        if retry_after_s is not None:
            # Transient rate limits honor the server's actual Retry-After
            # instead of inflating a 2s burst into a 60s cooldown.
            return retry_after_s
        short_base = max(fallback_delay_s or 0.0, retry_base_delay_s * 2.0, 60.0 / provider.rpm)
        return min(provider.cooldown_s, short_base)
    if outcome is ProviderOutcome.ERROR and retry_after_s is not None:
        # Server Retry-After on 503/529 governs cooldown directly.
        return retry_after_s
    return max(provider.cooldown_s, retry_after_s or 0.0)


def transient_shared_delay(provider: ProviderConfig, exc: ProviderError, delay: float) -> float:
    """Cooldown to publish for a transient 429 / 503 / 529 while this worker backs off."""
    if exc.retry_after_s is not None and exc.retry_after_s > 0:
        return exc.retry_after_s
    if provider.cooldown_s > 0:
        return min(provider.cooldown_s, delay)
    return 0.0


def surfaced_error(
    provider: ProviderConfig,
    last_exc: ProviderError,
    *,
    request_rate_status: str,
    message: str | None = None,
    budget_exhausted: bool | None = None,
    retry_after_s: float | None = None,
    account_quota_owner: str | None = None,
) -> ProviderError:
    """Re-raise an attempt sequence's last failure with its final bookkeeping.

    Unset overrides keep the value carried by ``last_exc``.
    """
    return ProviderError(
        provider.name,
        last_exc.outcome,
        last_exc.message if message is None else message,
        last_exc.cause,
        budget_exhausted=(
            last_exc.budget_exhausted if budget_exhausted is None else budget_exhausted
        ),
        retry_after_s=last_exc.retry_after_s if retry_after_s is None else retry_after_s,
        request_rate_status=request_rate_status,
        account_quota_owner=(
            last_exc.account_quota_owner if account_quota_owner is None else account_quota_owner
        ),
        http_status=last_exc.http_status,
    )


def estimated_prompt_tokens(prompt: Any) -> int:
    """Quota reservation estimate: UTF-8 bytes / 4 plus response headroom."""
    messages = prompt.get("messages", []) if isinstance(prompt, Mapping) else []
    if not isinstance(messages, Sequence) or isinstance(messages, str | bytes):
        messages = []
    total_bytes = sum(
        len(str(message.get("content", "")).encode("utf-8"))
        if isinstance(message, Mapping)
        else len(str(message).encode("utf-8"))
        for message in messages
    )
    return max(1, total_bytes // 4 + 4096)


def quota_tokens_used(usage: Any, estimated_tokens: int) -> int:
    """Tokens to reconcile: the reported total, canonical breakdown total, else the estimate."""
    if reported_total(usage) is not None or (
        reported_input(usage) is not None and reported_output(usage) is not None
    ):
        return usage_breakdown(usage).total_tokens
    return estimated_tokens


def credential_fingerprint(provider: ProviderConfig, credential: CredentialSource | None) -> str:
    """Return a non-secret identity for the credential a provider currently uses."""
    if provider.protocol is Protocol.CODEX_RESPONSES:
        if credential is None:
            material = b"codex:missing"
        else:
            material = (
                b"codex:"
                + credential.access_token.encode("utf-8")
                + b"\0"
                + (credential.account_id or "").encode("utf-8")
            )
    else:
        api_key = provider.api_key
        if api_key is None:
            api_key = os.environ.get(provider.api_key_env, "")
        material = b"api-key:" + api_key.encode("utf-8")
    return hashlib.sha256(material).hexdigest()


def new_transport_cache_identity(provider: ProviderConfig) -> str:
    """Mint a cache/session identity only for transports that expose one."""
    if provider.auth is AuthMode.CODEX_CHATGPT:
        return str(uuid.uuid4())
    if is_opencode_destination(provider.base_url) or provider.supports_prompt_cache_key:
        return f"cambium-{uuid.uuid4().hex}"
    return ""


# --------------------------------------------------------------------------- #
# Per-provider runtime state
# --------------------------------------------------------------------------- #


class LoopLocal:
    """Keep an asyncio primitive separate for every running event loop.

    ``CambiumLM.forward`` is a synchronous DSPy seam and uses ``asyncio.run``
    when GEPA invokes it.  A single ``Diffundo`` can therefore serve many
    short-lived loops, including loops running concurrently in GEPA worker
    threads.  asyncio synchronization primitives cannot be shared between
    those loops once they have waiters, so the lookup itself is protected by a
    small thread lock while the returned primitive remains loop-local.
    """

    __slots__ = ("_factory", "_guard", "_values")

    def __init__(self, factory: Callable[[], Any]) -> None:
        self._factory = factory
        self._guard = threading.Lock()
        self._values: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, Any] = (
            weakref.WeakKeyDictionary()
        )

    def get(self) -> Any:
        loop = asyncio.get_running_loop()
        with self._guard:
            primitive = self._values.get(loop)
            if primitive is None:
                primitive = self._factory()
                self._values[loop] = primitive
            return primitive

    def items(self) -> list[tuple[asyncio.AbstractEventLoop, Any]]:
        with self._guard:
            return list(self._values.items())


class TokenBucket:
    """Leaky token bucket refilled at ``rpm`` tokens per minute (D8f)."""

    __slots__ = ("capacity", "_tokens_per_s", "_tokens", "_last_refill", "_lock")

    def __init__(self, rpm: int) -> None:
        self.capacity = max(int(rpm), 1)
        self._tokens_per_s = self.capacity / 60.0
        self._tokens = float(self.capacity)
        self._last_refill = time.monotonic()
        self._lock = threading.Lock()

    def _refill(self) -> None:
        now = time.monotonic()
        elapsed = now - self._last_refill
        if elapsed > 0:
            self._tokens = min(self.capacity, self._tokens + elapsed * self._tokens_per_s)
            self._last_refill = now

    def has_token(self) -> bool:
        with self._lock:
            self._refill()
            return self._tokens >= 1.0

    def seconds_until_token(self) -> float:
        with self._lock:
            self._refill()
            return max(0.0, (1.0 - self._tokens) / self._tokens_per_s)

    def try_take(self) -> bool:
        with self._lock:
            self._refill()
            if self._tokens >= 1.0:
                self._tokens -= 1.0
                return True
            return False


class ProviderRuntime:
    """Mutable per-provider state: health, timers, bucket, probe guard."""

    __slots__ = (
        "provider",
        "health",
        "cooldown_until",
        "open_until",
        "bucket",
        "lock",
        "outcomes",
        "probe_in_flight",
        "auth_quarantine_fingerprint",
    )

    def __init__(self, provider: ProviderConfig, window_size: int) -> None:
        if isinstance(window_size, bool) or not isinstance(window_size, int) or window_size < 1:
            raise ValueError("breaker_window_size must be a positive integer")
        self.provider = provider
        self.health = HealthState.UNKNOWN
        self.cooldown_until = 0.0
        self.open_until = 0.0
        self.bucket = TokenBucket(provider.rpm)
        self.lock = threading.Lock()
        self.outcomes: deque[bool] = deque(maxlen=window_size)
        self.probe_in_flight = False
        # An auth failure is quarantined for this credential identity. A
        # replacement credential is allowed to probe the provider again; a
        # config error has no fingerprint and remains disabled.
        self.auth_quarantine_fingerprint: str | None = None

    @property
    def probing(self) -> bool:
        """Whether the next dispatch is a single probe (COOLDOWN or HALF_OPEN)."""
        return self.health in (HealthState.HALF_OPEN, HealthState.COOLDOWN)

    def _release_auth_quarantine_unlocked(self, credential: CredentialSource | None) -> None:
        fingerprint = self.auth_quarantine_fingerprint
        if fingerprint is None or credential_fingerprint(self.provider, credential) == fingerprint:
            return
        self.auth_quarantine_fingerprint = None
        self.health = HealthState.UNKNOWN
        self.cooldown_until = 0.0
        self.open_until = 0.0
        self.probe_in_flight = False

    def release_auth_quarantine(self, credential: CredentialSource | None) -> None:
        """Re-admit a disabled provider only after its credential changes."""
        with self.lock:
            self._release_auth_quarantine_unlocked(credential)

    def _disabled_unlocked(self, credential: CredentialSource | None) -> bool:
        if self.health is HealthState.DISABLED:
            self._release_auth_quarantine_unlocked(credential)
        return self.health is HealthState.DISABLED

    def disabled(self, credential: CredentialSource | None) -> bool:
        """Whether health is DISABLED after releasing a stale auth quarantine."""
        with self.lock:
            return self._disabled_unlocked(credential)

    def local_status(self, credential: CredentialSource | None) -> ProviderStatus | None:
        """Return a definitive local status without querying shared SQLite cooldowns."""
        with self.lock:
            return self._local_status_unlocked(credential)

    def _local_status_unlocked(self, credential: CredentialSource | None) -> ProviderStatus | None:
        if not self.provider.enabled or self._disabled_unlocked(credential):
            return ProviderStatus.DISABLED
        now = time.monotonic()
        if self.health is HealthState.OPEN:
            return ProviderStatus.HALF_OPEN if self.open_until <= now else ProviderStatus.OPEN
        if self.health is HealthState.HALF_OPEN:
            return ProviderStatus.HALF_OPEN
        if self.health is HealthState.COOLDOWN and self.cooldown_until > now:
            return ProviderStatus.COOLDOWN
        if self.probing and self.probe_in_flight:
            return ProviderStatus.HALF_OPEN
        return None

    def status_unlocked(
        self, credential: CredentialSource | None, *, shared_cooldown_active: bool = False
    ) -> ProviderStatus:
        """Selection-filter status when ``self.lock`` is already held (no I/O)."""
        local = self._local_status_unlocked(credential)
        if local is not None:
            return local
        if shared_cooldown_active:
            return ProviderStatus.COOLDOWN
        return ProviderStatus.AVAILABLE if self.bucket.has_token() else ProviderStatus.RATE_LIMITED

    def status(
        self, credential: CredentialSource | None, shared_cooldown_active: Callable[[], bool]
    ) -> ProviderStatus:
        """Selection-filter status; the shared cooldown is read outside ``self.lock``."""
        with self.lock:
            local = self._local_status_unlocked(credential)
        if local is not None:
            return local
        if shared_cooldown_active():
            return ProviderStatus.COOLDOWN
        with self.lock:
            return self.status_unlocked(credential, shared_cooldown_active=False)

    def admit(self, now: float, credential: CredentialSource | None) -> bool:
        """Whether health, probe guard and bucket admit a dispatch right now.

        Selection is where an elapsed OPEN interval becomes HALF_OPEN and where
        a changed credential releases an auth quarantine.
        """
        with self.lock:
            if self._disabled_unlocked(credential):
                return False
            if self.health is HealthState.OPEN:
                if self.open_until > now:
                    return False
                self.health = HealthState.HALF_OPEN
            if self.health is HealthState.COOLDOWN and self.cooldown_until > now:
                return False
            if self.probing and self.probe_in_flight:
                return False
            return self.bucket.has_token()

    def recovery_wait(
        self,
        now: float,
        wall_now: float,
        persisted_until: float | None,
        shared_until: float | None,
    ) -> float:
        """Seconds until every gate (breaker, cooldowns, bucket) clears."""
        with self.lock:
            gates = [0.0]
            if self.health is HealthState.OPEN:
                gates.append(self.open_until - now)
            if self.health is HealthState.COOLDOWN:
                gates.append(self.cooldown_until - now)
            if persisted_until is not None:
                gates.append(persisted_until - wall_now)
            if shared_until is not None:
                gates.append(shared_until - wall_now)
            gates.append(self.bucket.seconds_until_token())
            wait_s = max(gates)
            if self.probing and self.probe_in_flight:
                wait_s = max(wait_s, 0.05) if wait_s == 0.0 else min(wait_s, 0.05)
            return wait_s

    def failure_retry_after(self, reset: float | None) -> float:
        """Effective local cooldown, including failures without a server hint."""
        now = time.monotonic()
        return max(reset or 0.0, self.cooldown_until - now, self.open_until - now)

    def exported_retry_after(self, outcome: ProviderOutcome, reset: float | None) -> float | None:
        """Retry-After surfaced to callers: the local cooldown for RATE_LIMITED/QUOTA."""
        if outcome in (ProviderOutcome.RATE_LIMITED, ProviderOutcome.QUOTA):
            return self.failure_retry_after(reset)
        return reset

    async def admit_attempt(
        self,
        provider: ProviderConfig,
        admission_deadline: float | None,
        credential: CredentialSource | None = None,
    ) -> bool:
        """Take the probe guard and one bucket token; returns whether this call probes."""
        with self.lock:
            ensure_admission(admission_deadline)
            if self._disabled_unlocked(credential):
                raise ProviderError(
                    provider.name,
                    ProviderOutcome.AUTH_ERROR
                    if self.auth_quarantine_fingerprint is not None
                    else ProviderOutcome.CONFIG_ERROR,
                    "provider is disabled",
                )
            now = time.monotonic()
            if self.health is HealthState.OPEN:
                if self.open_until > now:
                    raise ProviderError(
                        provider.name,
                        ProviderOutcome.ERROR,
                        "circuit breaker is open",
                        retry_after_s=self.open_until - now,
                        probe_already_in_flight=True,
                    )
                self.health = HealthState.HALF_OPEN
            if self.health is HealthState.COOLDOWN and self.cooldown_until > now:
                raise ProviderError(
                    provider.name,
                    ProviderOutcome.ERROR,
                    "provider is in cooldown",
                    retry_after_s=self.cooldown_until - now,
                    probe_already_in_flight=True,
                )
            probing = self.probing
            if probing and self.probe_in_flight:
                raise ProviderError(
                    provider.name,
                    ProviderOutcome.ERROR,
                    "probe already in flight",
                    probe_already_in_flight=True,
                )
            if not self.bucket.try_take():
                raise ProviderError(
                    provider.name,
                    ProviderOutcome.RATE_LIMITED,
                    "token bucket empty",
                    retry_after_s=60.0 / provider.rpm,
                )
            if probing:
                self.probe_in_flight = True
            return probing

    def record_success(self) -> None:
        self.outcomes.append(True)
        self.auth_quarantine_fingerprint = None
        if self.health in (HealthState.UNKNOWN, HealthState.COOLDOWN, HealthState.HALF_OPEN):
            self.health = HealthState.HEALTHY

    def record_failure(
        self,
        cooldown_s: float,
        *,
        open_backoff_base: float,
        breaker_threshold: float,
        failed_probe: bool | None = None,
    ) -> None:
        self.outcomes.append(False)
        now = time.monotonic()
        is_failed_probe = self.probing if failed_probe is None else failed_probe
        if self.health in (HealthState.UNKNOWN, HealthState.HEALTHY):
            self.health = HealthState.COOLDOWN
            self.cooldown_until = now + cooldown_s
        # Failed probes trip OPEN; a full failure window is the secondary safety net.
        if is_failed_probe or (
            self.health is HealthState.COOLDOWN
            and len(self.outcomes) == self.outcomes.maxlen
            and sum(not ok for ok in self.outcomes) / len(self.outcomes) >= breaker_threshold
        ):
            self.health = HealthState.OPEN
            self.open_until = now + cooldown_s * open_backoff_base

    def merge_retry_after(self, source: ProviderRuntime, retry_after_s: float) -> None:
        """Carry a summary lane's Retry-After without double-escalating this health."""
        if not (is_finite_real(retry_after_s) and float(retry_after_s) > 0):
            return
        with self.lock:
            if self.health is HealthState.DISABLED:
                return
            now = time.monotonic()
            if self.health is HealthState.OPEN:
                self.open_until = max(self.open_until, now + retry_after_s)
                return
            self.health = HealthState.COOLDOWN
            self.cooldown_until = max(
                self.cooldown_until, source.cooldown_until, now + retry_after_s
            )

    def summary_copy(self, provider: ProviderConfig) -> ProviderRuntime:
        """Share admission capacity, not health or probe ownership, with the summary."""
        with self.lock:
            target = copy.copy(self)
            target.provider = provider
            target.outcomes = self.outcomes.copy()
            target.probe_in_flight = False
            target.lock = threading.Lock()
            return target


class RetryStep(Enum):
    """What the retry loop does after one failed provider request."""

    RETRY = "retry"
    STOP = "stop"


# Request-level outcomes never drive provider health; auth/config failures
# disable the provider instead of cooling it down.
REQUEST_LEVEL_OUTCOMES = (
    ProviderOutcome.CONTENT_FLAGGED,
    ProviderOutcome.SANDBOX_RESTRICTED,
    ProviderOutcome.REFUSAL,
)
COOLDOWN_EXEMPT_OUTCOMES = (
    *REQUEST_LEVEL_OUTCOMES,
    ProviderOutcome.AUTH_ERROR,
    ProviderOutcome.CONFIG_ERROR,
)


@dataclass(slots=True)
class AttemptState:
    """Retry bookkeeping for one provider's attempt sequence."""

    started_wall: float
    warm_lease_active: bool
    deadline: float | None
    admission_deadline: float | None
    on_status: Callable[[Mapping[str, Any]], None] | None
    timeout_retries: int = 0
    auth_refreshed: bool = False
    prev_backoff_delay: float | None = None
    last_exc: ProviderError | None = None
    last_retry_after: float | None = None
    last_quota_owner: str | None = None
    attempt_no: int = 0
    owns_probe: bool = False
    sent_credential: CredentialSource | None = None

    def note_evidence(self, exc: ProviderError) -> None:
        """Keep the latest server Retry-After and account-quota owner seen."""
        if exc.retry_after_s is not None:
            self.last_retry_after = exc.retry_after_s
        if exc.account_quota_owner is not None:
            self.last_quota_owner = exc.account_quota_owner


@dataclass(slots=True)
class CascadeState:
    """Bookkeeping for one ``Diffundo.call`` cascade over tier candidates."""

    prompt: dict[str, Any]
    tier: ProviderTier
    requested_model: str | None
    selection_model: str | None
    request: Any | None
    deadline: float
    call_budget_s: float
    allow_model_substitution: bool
    admission_deadline: float | None
    budget_usd: float | None
    on_delta: Callable[[str, str], None] | None
    on_status: Callable[[Mapping[str, Any]], None] | None
    on_provider_error: Callable[[ProviderError], None] | None
    tried: list[str] = field(default_factory=list)
    last_error: BaseException | None = None
    fallback_triggered: bool = False
    fallback_origin: str | None = None


# --------------------------------------------------------------------------- #
# Pause / recovery (D8f)
# --------------------------------------------------------------------------- #


class PauseState:
    """One loop's dispatch-pause event and its waiter count."""

    __slots__ = ("event", "waiters")

    def __init__(self) -> None:
        self.event = asyncio.Event()
        self.waiters = 0


class PauseTracker:
    """Pause state for one tier, isolated by the loop that owns each Event."""

    __slots__ = ("_state",)

    def __init__(self) -> None:
        self._state = LoopLocal(PauseState)

    def current(self) -> PauseState:
        return cast(PauseState, self._state.get())

    def wake(self) -> None:
        """Notify paused dispatches across all active event loops."""
        for loop, state in self._state.items():
            if state.waiters <= 0 or loop.is_closed():
                continue
            try:
                loop.call_soon_threadsafe(state.event.set)
            except RuntimeError:
                pass

    async def wait(
        self,
        max_wait: float,
        *,
        ready: Callable[[], bool],
        next_delay: Callable[[], float | None],
        exit_when_unrecoverable: bool = False,
    ) -> float:
        """Block up to ``max_wait`` until ``ready()``; returns the seconds paused.

        Clears the wakeup event before evaluating ``ready()`` so concurrent
        ``wake()`` calls cannot be lost between the check and the wait.
        Sleeps until the earliest matching provider's recovery hint or a
        ``wake``, never busy-spinning when an unrelated sibling is healthy.
        """
        start = time.monotonic()
        if max_wait <= 0:
            return 0.0
        state = self.current()
        state.waiters += 1
        try:
            pause_deadline = start + max_wait
            while True:
                state.event.clear()
                if ready():
                    break
                left = pause_deadline - time.monotonic()
                if left <= 0:
                    break
                hint = next_delay()
                if hint is None:
                    if exit_when_unrecoverable:
                        break
                    sleep_s = min(left, 0.05)
                elif hint <= 0:
                    sleep_s = min(left, 0.01)
                else:
                    sleep_s = min(left, hint)
                try:
                    await asyncio.wait_for(state.event.wait(), timeout=sleep_s)
                except TimeoutError:
                    pass
        finally:
            state.waiters -= 1
            if state.waiters == 0:
                state.event.clear()
        return time.monotonic() - start

    async def await_ready(
        self,
        select: Callable[[], list[ProviderConfig] | Awaitable[list[ProviderConfig]]],
        *,
        pause_timeout_s: float,
        deadline: float,
        admission_deadline: float | None,
        next_delay: Callable[[], float | None],
        exit_when_unrecoverable: bool = True,
    ) -> list[ProviderConfig]:
        """Return ``select()``, pausing while it is empty until it is not, the
        cumulative pause reaches ``pause_timeout_s``, nothing can recover, or a
        deadline passes."""
        state = self.current()
        paused_total = 0.0
        state.waiters += 1
        try:
            while True:
                state.event.clear()
                now = time.monotonic()
                ensure_admission(admission_deadline)
                if now >= deadline:
                    return []
                selected = select()
                candidates = await selected if inspect.isawaitable(selected) else selected
                if candidates:
                    return candidates
                if paused_total >= pause_timeout_s:
                    return []
                hint = next_delay()
                if hint is None:
                    if exit_when_unrecoverable:
                        return []
                    hint = 0.05
                admission_end = (
                    deadline if admission_deadline is None else min(deadline, admission_deadline)
                )
                max_wait = min(pause_timeout_s - paused_total, admission_end - now)
                if max_wait <= 0:
                    return []
                sleep_s = min(max_wait, max(hint, 0.01))
                wait_start = time.monotonic()
                try:
                    await asyncio.wait_for(state.event.wait(), timeout=sleep_s)
                except TimeoutError:
                    pass
                paused_total += time.monotonic() - wait_start
        finally:
            state.waiters -= 1
            if state.waiters == 0:
                state.event.clear()


class TierPauses:
    """One ``PauseTracker`` per ``ProviderTier``."""

    __slots__ = ("_trackers",)

    def __init__(self) -> None:
        self._trackers = {tier: PauseTracker() for tier in ProviderTier}

    def tracker(self, tier: ProviderTier) -> PauseTracker:
        return self._trackers[tier]

    def wake(self, tier: ProviderTier) -> None:
        self.tracker(tier).wake()


# --------------------------------------------------------------------------- #
# Shared cooldown and subscription quota (SQLite WAL ledger)
# --------------------------------------------------------------------------- #


class SharedQuota:
    """Cross-process cooldowns and quota reservations over one optional ledger.

    Cooldown read/publish failures degrade to "no shared evidence"; quota
    reservation and reconciliation failures surface to the caller.
    """

    __slots__ = ("ledger",)

    def __init__(self, ledger: QuotaLedger | None) -> None:
        self.ledger = ledger

    @classmethod
    def open(cls, ledger: QuotaLedger | None, providers: Sequence[ProviderConfig]) -> SharedQuota:
        """Use ``ledger``, else the default ledger; it is optional only without quota windows."""
        if ledger is None:
            try:
                ledger = QuotaLedger()
            except (OSError, QuotaLedgerError):
                if any(provider.quota_windows for provider in providers):
                    raise
        return cls(ledger)

    def active_cooldowns(self) -> dict[str, ProviderCooldown]:
        """Read unexpired cross-process provider cooldowns."""
        if self.ledger is None:
            return {}
        try:
            return self.ledger.active_cooldowns()
        except QuotaLedgerError:
            return {}

    async def active_cooldowns_async(self) -> dict[str, ProviderCooldown]:
        """Offload cross-process cooldown snapshot reads from the event loop."""
        if self.ledger is None:
            return {}
        return await asyncio.to_thread(self.active_cooldowns)

    def cooldown_until(self, provider_name: str) -> float | None:
        """Unexpired shared cooldown epoch timestamp for ``provider_name``."""
        if self.ledger is None:
            return None
        try:
            entry = self.ledger.active_cooldown(provider_name)
        except QuotaLedgerError:
            return None
        return None if entry is None else entry.cooldown_until

    def cooldown_active(self, provider_name: str) -> bool:
        until = self.cooldown_until(provider_name)
        return until is not None and until > time.time()

    async def cooldown_active_async(self, provider_name: str) -> bool:
        """Offload single-provider cooldown reads from the event loop."""
        if self.ledger is None:
            return False
        return await asyncio.to_thread(self.cooldown_active, provider_name)

    async def record_cooldown(
        self,
        provider_name: str,
        *,
        delay_s: float,
        reason: str,
        reset_at: float | None = None,
    ) -> None:
        """Publish an active cooldown/quota reset to the shared ledger."""
        ledger = self.ledger
        if ledger is None or not math.isfinite(delay_s) or delay_s <= 0:
            return
        wall_now = time.time()
        try:
            await asyncio.to_thread(
                ledger.record_cooldown,
                provider_name,
                cooldown_until=wall_now + delay_s,
                reason=reason,
                reset_at=reset_at,
                now=wall_now,
            )
        except QuotaLedgerError:
            pass

    async def clear_cooldown(self, provider_name: str, *, as_of: float) -> None:
        """Clear a shared cooldown older than a confirmed recovery attempt."""
        if self.ledger is None:
            return
        try:
            await asyncio.to_thread(self.ledger.clear_cooldown, provider_name, as_of=as_of)
        except QuotaLedgerError:
            pass

    async def metered(
        self,
        provider: ProviderConfig,
        prompt: Any,
        *,
        deadline: float | None,
        admission_deadline: float | None,
        attempt: Callable[[], Awaitable[CallResult]],
    ) -> CallResult:
        """Run ``attempt`` inside a quota reservation when the provider meters quota."""
        ledger = self.ledger
        if ledger is None or not provider.quota_windows:
            return await attempt()
        estimated_tokens = estimated_prompt_tokens(prompt)
        reservation = await self._reserve(
            ledger, provider, estimated_tokens, deadline, admission_deadline
        )
        try:
            result = await attempt()
        except BaseException:
            await self._release(ledger, reservation, provider)
            raise
        await self._reconcile(
            ledger,
            reservation,
            provider.quota_windows,
            quota_tokens_used(result.usage, estimated_tokens),
        )
        # Reconciliation is correctness-critical and may finish after the
        # logical budget, but a late cleanup cannot turn an expired call
        # into success. Snapshot projection is observability-only.
        if _expired(deadline):
            raise budget_timeout(provider)
        try:
            snapshots = await asyncio.to_thread(ledger.snapshots, provider.name, deadline=deadline)
        except QuotaLedgerBusyError:
            snapshots = ()
        if _expired(deadline):
            raise budget_timeout(provider)
        return replace(
            result,
            quota_windows=tuple(quota_snapshot_json(snapshot) for snapshot in snapshots),
        )

    @staticmethod
    async def _reconcile(
        ledger: QuotaLedger,
        reservation: Any,
        windows: Sequence[QuotaWindowSpec],
        actual_tokens: int,
        *,
        actual_requests: int | None = None,
    ) -> None:
        """Complete one quota reconciliation before surfacing cancellation."""
        kwargs = {} if actual_requests is None else {"actual_requests": actual_requests}
        reconcile_task = asyncio.create_task(
            asyncio.to_thread(ledger.reconcile, reservation, windows, actual_tokens, **kwargs)
        )
        try:
            await asyncio.shield(reconcile_task)
        except asyncio.CancelledError:
            # Accounting failure takes precedence over cancellation.
            await asyncio.shield(reconcile_task)
            raise

    async def _release(
        self, ledger: QuotaLedger, reservation: Any, provider: ProviderConfig
    ) -> None:
        """Return an unused reservation: zero tokens, zero requests."""
        await self._reconcile(ledger, reservation, provider.quota_windows, 0, actual_requests=0)

    async def _reserve(
        self,
        ledger: QuotaLedger,
        provider: ProviderConfig,
        estimated_tokens: int,
        deadline: float | None,
        admission_deadline: float | None,
    ) -> Any:
        """Reserve subscription quota for one attempt, or raise why it cannot start."""
        reserve_cancel = threading.Event()
        reserve_task = asyncio.create_task(
            asyncio.to_thread(
                ledger.reserve,
                provider.name,
                provider.quota_windows,
                estimated_tokens,
                deadline=deadline,
                cancel_event=reserve_cancel,
            )
        )
        try:
            # ``to_thread`` cannot interrupt an SQLite statement already
            # executing. Shield the transaction, but let cancellation wake
            # its bounded busy-retry loop so cleanup is not needlessly held
            # for the ledger's independent two-second window.
            reservation = await asyncio.shield(reserve_task)
        except asyncio.CancelledError:
            reserve_cancel.set()
            try:
                reservation = await asyncio.shield(reserve_task)
            except BaseException:
                reservation = None
            if reservation is not None:
                await self._release(ledger, reservation, provider)
            raise
        except QuotaLedgerBusyError as exc:
            exhausted = _expired(deadline)
            raise ProviderError(
                provider.name,
                ProviderOutcome.TIMEOUT if exhausted else ProviderOutcome.ERROR,
                "quota ledger reservation deadline exceeded"
                if exhausted
                else "quota ledger reservation is busy",
                exc,
                budget_exhausted=exhausted,
            ) from exc
        if reservation is None:
            raise ProviderError(
                provider.name,
                ProviderOutcome.QUOTA,
                "configured subscription quota window is exhausted",
            )
        if _expired(deadline):
            await self._release(ledger, reservation, provider)
            raise budget_timeout(provider)
        try:
            ensure_admission(admission_deadline)
        except CallAdmissionDeadlineExceeded:
            await self._release(ledger, reservation, provider)
            raise
        return reservation


def _expired(deadline: float | None) -> bool:
    return deadline is not None and time.monotonic() >= deadline


# --------------------------------------------------------------------------- #
# Candidate ordering and filtering
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class LanePins:
    """Snapshot of the router's provider association for one selection pass."""

    lease: ProviderLease | None
    pinned_provider: str | None
    strict_pin: bool
    fallback_origin: str | None
    terminal_deaths: frozenset[str]
    pinned_model_override: str | None = None
    # A summary clone serves its coding parent's pinned lane and model.
    parent_pinned_provider: str | None = None
    parent_pinned_model_override: str | None = None

    @property
    def override_provider(self) -> str | None:
        """Provider whose lane serves a pinned model regardless of its declared one."""
        return self.pinned_provider or self.parent_pinned_provider

    def effective_model(self, provider: ProviderConfig, requested_model: str | None) -> str:
        """Resolve the wire/result model for an attempt, honoring pinned overrides."""
        lease = self.lease
        leased = lease is not None and lease.provider == provider.name
        if (
            isinstance(requested_model, str)
            and requested_model
            and (
                leased
                or provider.name == self.pinned_provider
                or provider.name == self.parent_pinned_provider
            )
        ):
            return requested_model
        if lease is not None and leased:
            return lease.model
        return provider.model

    def declared_model(self, name: str) -> str | None:
        """Model the lease or a pin makes ``name`` serve; None means its configured one."""
        if self.lease is not None and self.lease.provider == name:
            return self.lease.model
        if self.pinned_provider == name and self.pinned_model_override:
            return self.pinned_model_override
        if self.parent_pinned_provider == name and self.parent_pinned_model_override:
            return self.parent_pinned_model_override
        return None

    def lease_admits(self, provider: ProviderConfig) -> bool:
        """Whether ``provider`` is the leased lane (the pin may override the model)."""
        lease = self.lease
        return (
            lease is not None
            and provider.name == lease.provider
            and (provider.model == lease.model or provider.name == self.pinned_provider)
        )

    def serves_model(self, provider: ProviderConfig, model: str) -> bool:
        """Exact model match, or the pinned provider serving any requested model."""
        return provider.model == model or (
            self.pinned_provider is not None and provider.name == self.pinned_provider
        )


@dataclass(frozen=True, slots=True)
class FailoverPlan:
    """What one real candidate failure does to the router's provider association."""

    release_lease: bool
    queue_fallback: bool


def failover_plan(
    provider: ProviderConfig,
    exc: ProviderError,
    pins: LanePins,
    *,
    breaker_open: bool,
    requested_model: str | None,
    allow_model_substitution: bool,
) -> FailoverPlan:
    """Decide lease release and fallback queuing after a real failure on ``provider``.

    A soft lease keeps a healthy incumbent sticky through transient retries,
    but hard quota/auth/config/death, an incumbent timeout or repeated
    overload behind an OPEN breaker releases the branch to fail over. A
    strict pin never releases or falls back.
    """
    if pins.strict_pin:
        return FailoverPlan(release_lease=False, queue_fallback=False)
    lease_matches = pins.lease_admits(provider)
    incumbent = provider.name == pins.pinned_provider or lease_matches
    hard = (
        exc.is_real_death
        or exc.outcome is ProviderOutcome.QUOTA
        or (exc.outcome is ProviderOutcome.TIMEOUT and incumbent)
        or (breaker_open and exc.outcome in (ProviderOutcome.ERROR, ProviderOutcome.RATE_LIMITED))
    )
    substitutable = (
        (exc.is_real_death or exc.outcome is ProviderOutcome.QUOTA)
        and requested_model is not None
        and allow_model_substitution
    )
    return FailoverPlan(
        release_lease=lease_matches and hard,
        queue_fallback=(incumbent and hard) or substitutable,
    )


def select_lanes(
    runtimes: Sequence[ProviderRuntime],
    tier: ProviderTier,
    model: str | None,
    *,
    override_provider: str | None,
    available: Callable[[ProviderConfig], bool],
    satisfies: Callable[[ProviderConfig], bool],
    credential: CredentialSource | None,
    terminal_deaths: frozenset[str],
    order: Callable[[list[ProviderConfig]], list[ProviderConfig]],
) -> list[ProviderConfig]:
    """Tier-matching, available, request-satisfying, health-admitted lanes, ordered.

    ``available`` (hard exclusions, durable Retry-After, shared cooldowns)
    gates whether a lane declares the pinned model; ``satisfies`` (request
    capabilities) and runtime admission gate dispatch. Terminally-dead lanes
    are dropped whenever a live lane remains.
    """
    now = time.monotonic()
    eligible: list[ProviderConfig] = []
    model_declared = model is None
    for runtime in runtimes:
        provider = runtime.provider
        if provider.tier is not tier or not available(provider):
            continue
        if model is not None and (provider.model == model or provider.name == override_provider):
            model_declared = True
        if satisfies(provider) and runtime.admit(now, credential):
            eligible.append(provider)
    live = [provider for provider in eligible if provider.name not in terminal_deaths]
    if live:
        eligible = live
    if model is None:
        return order(eligible)
    return order_pinned_model(
        eligible,
        model,
        override_provider,
        model_declared,
        terminal_deaths=terminal_deaths,
        order=order,
    )


def earliest_recovery(
    runtimes: Sequence[ProviderRuntime],
    tier: ProviderTier,
    *,
    serves: Callable[[ProviderConfig], bool],
    credential: CredentialSource | None,
    persisted_until: Callable[[str], float | None],
    shared_cooldowns: Mapping[str, ProviderCooldown],
    terminal_deaths: frozenset[str],
    available: Callable[[ProviderConfig], bool] | None = None,
    satisfies: Callable[[ProviderConfig], bool] | None = None,
) -> float | None:
    """Seconds until the earliest lane that could serve this call recovers."""
    now = time.monotonic()
    wall_now = time.time()
    earliest: float | None = None
    for runtime in runtimes:
        provider = runtime.provider
        if (
            provider.tier is not tier
            or not provider.enabled
            or provider.name in terminal_deaths
            or not serves(provider)
            or (available is not None and not available(provider))
            or (satisfies is not None and not satisfies(provider))
            or runtime.disabled(credential)
        ):
            continue
        shared = shared_cooldowns.get(provider.name)
        wait_s = runtime.recovery_wait(
            now,
            wall_now,
            persisted_until(provider.name),
            None if shared is None else shared.cooldown_until,
        )
        earliest = wait_s if earliest is None else min(earliest, wait_s)
    return earliest


def find_lane(
    providers: Sequence[ProviderConfig],
    name: str,
    model: str,
    pinned_provider: str | None,
    *,
    enabled_only: bool = False,
) -> ProviderConfig | None:
    """The configured provider serving ``name``/``model`` (the pin overrides model)."""
    return next(
        (
            item
            for item in providers
            if item.name == name
            and (item.enabled or not enabled_only)
            and (item.model == model or item.name == pinned_provider)
        ),
        None,
    )


def pin_lane_filter(
    candidates: Sequence[ProviderConfig],
    pins: LanePins,
    pinned_waiting: Callable[[], bool],
) -> list[ProviderConfig]:
    """Restrict candidates to the lease, away from a fallback origin, or to the pin."""
    if pins.lease is not None:
        return [provider for provider in candidates if pins.lease_admits(provider)]
    if pins.fallback_origin is not None:
        return [provider for provider in candidates if provider.name != pins.fallback_origin]
    if pins.pinned_provider is None:
        return list(candidates)
    pinned = [provider for provider in candidates if provider.name == pins.pinned_provider]
    if pinned:
        return pinned
    if pins.strict_pin or pinned_waiting():
        # A strict pin or soft circuit state is not permission to spend
        # on a sibling. Under strict_pin, never fall back to siblings.
        return []
    return list(candidates)


def model_lane_filter(
    candidates: list[ProviderConfig],
    requested_model: str | None,
    *,
    tier: ProviderTier,
    allow_model_substitution: bool,
    pins: LanePins,
    providers: Sequence[ProviderConfig],
) -> list[ProviderConfig]:
    """Keep exact model lanes; substitutes only when no live exact lane is declared."""
    if not (isinstance(requested_model, str) and requested_model):
        return candidates
    exact = [provider for provider in candidates if pins.serves_model(provider, requested_model)]
    if exact:
        # ponytail: exact lane wins; a sibling serves only via the
        # hard-death fallback in call(), never by silent switch.
        return exact
    declared = any(
        item.tier is tier
        and item.enabled
        and item.model == requested_model
        and item.name not in pins.terminal_deaths
        for item in providers
    )
    if declared or pins.strict_pin or not allow_model_substitution:
        # ponytail: exact lane exists but is softly unavailable
        # (cooldown/open/rate-limit) -> wait, don't spend on Luna.
        return []
    return [
        provider
        for provider in candidates
        if provider.model != requested_model and provider.allow_model_substitution
    ]


def recovery_lane_matches(
    provider: ProviderConfig,
    model: str | None,
    allow_model_substitution: bool,
    pins: LanePins,
    pinned_waiting: Callable[[], bool],
) -> bool:
    """Whether ``provider`` could serve this call once it recovers."""
    if pins.lease is not None:
        if not pins.lease_admits(provider):
            return False
    elif pins.fallback_origin is not None:
        if provider.name == pins.fallback_origin:
            return False
    elif pins.pinned_provider is not None and (pins.strict_pin or pinned_waiting()):
        if provider.name != pins.pinned_provider:
            return False
    if not (isinstance(model, str) and model) or pins.serves_model(provider, model):
        return True
    return not pins.strict_pin and allow_model_substitution and provider.allow_model_substitution


def order_by_quality(
    candidates: list[ProviderConfig],
    *,
    debt: Mapping[str, Any] | None,
    incumbent: str | None,
    rotation_offset: int,
) -> list[ProviderConfig]:
    """Config priority first, refined by measured quality within equal priority."""
    ordered = order_candidates(
        cast(Sequence[Candidate], candidates),
        debt=debt,
        incumbent=incumbent,
        rotation_offset=rotation_offset,
        now=time.time(),
    )
    return cast(list[ProviderConfig], ordered)


def order_pinned_model(
    eligible: list[ProviderConfig],
    model: str,
    override_provider: str | None,
    model_declared: bool,
    *,
    terminal_deaths: frozenset[str],
    order: Callable[[list[ProviderConfig]], list[ProviderConfig]],
) -> list[ProviderConfig]:
    """Order strict matches for a pinned model ahead of sibling fallbacks."""
    # A terminally-dead lane must never anchor a pinned model partition:
    # a 404-dead strict match would keep winning selection (and burning
    # the call) even though its death is already proven. Drop dead lanes
    # from the strict set so an empty strict list triggers exactly-pinned
    # relaxation instead of re-dialing a corpse.
    strict: list[ProviderConfig] = []
    fallback: list[ProviderConfig] = []
    for provider in eligible:
        if provider.model != model and provider.name != override_provider:
            fallback.append(provider)
        elif provider.name not in terminal_deaths:
            strict.append(provider)
    if strict:
        return order(strict) + order(fallback)
    if model_declared:
        return order(fallback)
    return []


def terminal_pin_origin(
    providers: Sequence[ProviderConfig],
    tier: ProviderTier,
    model: str | None,
    pins: LanePins,
    satisfies: Callable[[ProviderConfig], bool],
) -> str | None:
    """Return a dead strict lane's provider when model relaxation is safe."""
    if model is None or pins.strict_pin:
        return None
    pinned = [
        provider
        for provider in providers
        if provider.tier is tier
        and provider.enabled
        and provider.model == model
        and satisfies(provider)
    ]
    if not pinned or not all(provider.name in pins.terminal_deaths for provider in pinned):
        return None
    if any(provider.name == pins.pinned_provider for provider in pinned):
        return pins.pinned_provider
    return pinned[0].name


def relaxed_request(request: Any | None) -> Any | None:
    """Drop the model pin and lease from a routing request for fallback selection."""
    if request is None:
        return None
    try:
        return replace(request, model="", allow_model_substitution=True, lease=None)
    except TypeError:
        return request
