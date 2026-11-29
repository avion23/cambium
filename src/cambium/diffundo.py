"""Diffundo — stateless, tiered, multi-provider LLM router.

Implements the provider-cascade contract of docs/architecture/architecture.md §9.
Current cascade behavior is defined by this module and
tests/scenarios/test_diffundo.py; research drafts provide historical context
only:

- **D1 — no local cache.** ``Diffundo`` is a stateless router; the only state is
  per-provider cooldown timers, circuit-breaker health, and token buckets
  (architecture §8.1, §9.2). There is no response store anywhere in the module.
- **D8c — prompt prefix layout.** ``validate_prompt_structure`` lints the
  immutable message header for volatile timestamps, epoch stamps, request or
  trace IDs, and UUIDs that would churn a provider's exact-prefix cache key.
- **D8f — token bucket + pause-on-exhaustion.** Each provider carries a token
  bucket refilled at ``rpm`` tokens/minute; an empty bucket marks the provider
  ``RATE_LIMITED`` and the cascade skips it. When every provider in a tier is
  unavailable, ``call`` pauses the dispatch on an ``asyncio.Event`` and a
  per-tier recovery monitor wakes it when any provider's bucket/cooldown/breaker
  recovers.
- **D11 — durable usage events (implementation plan step 3).** Every router
  call surfaces per-call usage evidence on the ``CallResult`` (success) or the
  terminal ``ProviderError`` (failure): provider, model, token fields,
  estimated cost, latency, the honored ``Retry-After``, the provider's
  request-rate status after the call, the provider-reported account-quota
  owner, the stable prompt-prefix byte length, the provider-reported
  cache-hit flag, and the failure reason. The worker persists these as
  redacted ``usage_event`` records through the EventStore. When a provider
  does not report a value the field is omitted from the event — a missing
  field never breaks the event or the session. These are metrics, not
  evidence of a local response cache (D1): the router always requests
  ``cache=False`` and ``provider_cache_hit`` records only what the provider
  reports.
- **Measured-quality ordering.** A ``Diffundo`` may be given a
  usage-debt snapshot (``ProviderDebt`` counters as folded by
  ``routing.DebtStore``). Config priority stays the primary cascade ordering
  key; ``selection.order_candidates`` uses success confidence, latency-SLO
  compliance, expected cost per successful turn, then a normalized tie-break
  to refine order only WITHIN an equal-priority run,
  so the measured evidence (e.g. codex's 12.5% cache-hit / p50 7.21s latency)
  moves it below better providers. A provider with no fresh debt scores a
  neutral weight and keeps its config-priority position instead of being
  pinned to the bottom permanently. Health states are untouched: the weight
  affects only ORDER among healthy available providers.

Provider health transitions implemented here are: UNKNOWN -> HEALTHY on first
success; UNKNOWN/HEALTHY -> COOLDOWN on retryable failure; COOLDOWN (probe) ->
OPEN on probe failure; OPEN -> HALF_OPEN after the open interval; HALF_OPEN ->
HEALTHY on probe success / OPEN on probe failure; any state -> DISABLED on a
non-retryable auth/config error, first call included. Refusals, content flags,
and sandbox restrictions are request-level fall-throughs that never drive
health transitions. A content flag is separately surfaced so the caller can
transform context once before allowing normal cascade failover. The **probe
path is the primary OPEN trip** (a failed probe after a cooldown or on a
half-open probe);
the sliding-window failure-rate escalation is a secondary safety net that only
fires once the window is full.

Every ``call`` is bounded by a wall-clock deadline (``call_budget_s``), and
each provider wire request/stream is wall-bounded by its reasoning-adjusted
``timeout_s``. Retry backoff still uses the whole call budget, and the cascade
aborts only once that budget is spent — the deadline is not just a
candidate-waiting bound.

Stdlib only. HTTP calls use urllib against an OpenAI-compatible
``/chat/completions`` endpoint; the API key is read from the environment (name
from ``ProviderConfig.api_key_env``) at call time. A provider tagged protocol
``codex_responses`` (codex_chatgpt auth) instead targets the pinned
``CODEX_CHATGPT_PROFILE`` endpoint with the OpenAI Responses-API shape over
SSE; its bearer token and optional ChatGPT account id come only from an
injected ``CredentialSource`` (a codex provider without one fails closed).
All blocking I/O runs off the event loop via ``asyncio.to_thread``.

**Codex cache continuity includes the complete conversation.** A stable
developer message alone is insufficient: replacing the previous request's
loop-state suffix capped observed hits at 1,920 tokens in no-summary turns.
Keeping those sent frames in the bounded raw history restored growing-prefix
hits in a controlled live replay. The worker retains them until the range is
folded, and renders a fresh current frame on every action. Cache availability
still belongs to the provider; only reported usage proves a hit.

The transport already owns a stable ``session-id`` header. Exact replays can
cache essentially the complete input without a body ``prompt_cache_key``;
adding that field is not an established fix for conversation rewrites. The
consumer endpoint also differs from the standard Responses API: earlier probes
rejected ``prompt_cache_options`` and ``prompt_cache_breakpoint``. Do not infer
that all request-shape changes are cache-neutral from those older probes.

The router state machine lives here. Its lower layers are separate modules
imported in one direction only — ``diffundo_types`` (value types, prompt lint),
``diffundo_errors`` (failure classification) and ``diffundo_wire`` (transports)
— and their public names are re-exported from this module.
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
import urllib.request
import uuid
import weakref
from collections import deque
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from enum import Enum
from typing import Any, NoReturn, cast

from .diffundo_errors import (
    AllProvidersFailed,
    CallAdmissionDeadlineExceeded,
    CostBudgetExceeded,
    DiffundoError,
    ProviderError,
    SanitizedHTTPError,
    account_quota_owner,
    body_retry_after,
    chat_stream_error,
    classify_http,
    codex_config_400,
    codex_stream_error,
    error_message_text,
    parse_rate_limit_headers,
    parse_retry_after,
    redact_error_text,
    sandbox_restriction_detected,
    structured_error_outcome,
    structured_http_outcome,
)
from .diffundo_types import (
    CODEX_ORIGINATOR,
    CODEX_USER_AGENT,
    DEFAULT_PAUSE_TIMEOUT_S,
    DEFAULT_RETRY_BASE_DELAY_S,
    DEFAULT_RETRY_MAX_DELAY_S,
    DEFAULT_SUMMARY_CALL_BUDGET_S,
    MAX_PROVIDER_RESPONSE_BYTES,
    REASONING_EFFORT_MULTIPLIERS,
    USER_AGENT,
    CallResult,
    CredentialSource,
    HealthState,
    PromptStructureError,
    ProviderConfig,
    ProviderOutcome,
    ProviderStatus,
    ProviderTier,
    RouterConfigSnapshot,
    attempt_budget,
    cached_tokens,
    estimate_cost,
    is_opencode_destination,
    prompt_prefix_bytes,
    prompt_prefix_estimate_tokens,
    provider_cache_hit,
    summary_reasoning_effort,
    tool_call_arguments,
    tool_call_name,
    validate_prompt_structure,
)
from .diffundo_wire import (
    PROVIDER_TRANSPORTS,
    STREAM_ACTIVITY_TOUCH,
    ChatCompletionsTransport,
    CodexRawResponse,
    CodexResponsesTransport,
    NoRedirectHandler,
    ProviderTransport,
    RawResponse,
    RouterTransportContext,
    chat_stream_payload,
    chat_stream_progress,
    chat_wire_messages,
    chat_wire_tools,
    codex_request_body,
    codex_stream_progress,
    codex_tools,
    codex_usage,
    notify_observer,
    notify_provider_error,
    parse_codex_sse,
    read_provider_response,
    read_provider_sse,
    touch_stream_activity,
)
from .provider_config import CODEX_CHATGPT_PROFILE, AuthMode, Protocol
from .provider_scheduler import (
    BillingMode,
    CacheCapability,
    ProviderCooldown,
    ProviderLease,
    QuotaLedger,
    QuotaLedgerBusyError,
    QuotaLedgerError,
    QuotaWindowSpec,
    quota_snapshot_json,
)
from .selection import Candidate, order_candidates

__all__ = [
    "AllProvidersFailed",
    "AuthMode",
    "BillingMode",
    "CODEX_CHATGPT_PROFILE",
    "CODEX_ORIGINATOR",
    "CODEX_USER_AGENT",
    "CacheCapability",
    "CallAdmissionDeadlineExceeded",
    "CallResult",
    "ChatCompletionsTransport",
    "CodexRawResponse",
    "CodexResponsesTransport",
    "CostBudgetExceeded",
    "CredentialSource",
    "DEFAULT_PAUSE_TIMEOUT_S",
    "DEFAULT_RETRY_BASE_DELAY_S",
    "DEFAULT_RETRY_MAX_DELAY_S",
    "DEFAULT_SUMMARY_CALL_BUDGET_S",
    "Diffundo",
    "DiffundoError",
    "HealthState",
    "MAX_PROVIDER_RESPONSE_BYTES",
    "NoRedirectHandler",
    "PROVIDER_TRANSPORTS",
    "PromptStructureError",
    "Protocol",
    "ProviderConfig",
    "ProviderCooldown",
    "ProviderError",
    "ProviderLease",
    "ProviderOutcome",
    "ProviderStatus",
    "ProviderTier",
    "ProviderTransport",
    "QuotaLedger",
    "QuotaLedgerBusyError",
    "QuotaLedgerError",
    "QuotaWindowSpec",
    "REASONING_EFFORT_MULTIPLIERS",
    "RawResponse",
    "RouterConfigSnapshot",
    "RouterTransportContext",
    "STREAM_ACTIVITY_TOUCH",
    "SanitizedHTTPError",
    "USER_AGENT",
    "account_quota_owner",
    "attempt_budget",
    "body_retry_after",
    "cached_tokens",
    "chat_stream_error",
    "chat_stream_payload",
    "chat_stream_progress",
    "chat_wire_messages",
    "chat_wire_tools",
    "classify_http",
    "codex_config_400",
    "codex_request_body",
    "codex_stream_error",
    "codex_stream_progress",
    "codex_tools",
    "codex_usage",
    "error_message_text",
    "estimate_cost",
    "is_opencode_destination",
    "notify_observer",
    "notify_provider_error",
    "parse_codex_sse",
    "parse_rate_limit_headers",
    "parse_retry_after",
    "prompt_prefix_bytes",
    "prompt_prefix_estimate_tokens",
    "provider_cache_hit",
    "read_provider_response",
    "read_provider_sse",
    "redact_error_text",
    "sandbox_restriction_detected",
    "structured_error_outcome",
    "structured_http_outcome",
    "summary_reasoning_effort",
    "tool_call_arguments",
    "tool_call_name",
    "touch_stream_activity",
    "urllib",
    "validate_prompt_structure",
]


# --------------------------------------------------------------------------- #
# Per-provider runtime state
# --------------------------------------------------------------------------- #


class _LoopLocal:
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


class _TokenBucket:
    """Leaky token bucket refilled at ``rpm`` tokens per minute (D8f)."""

    __slots__ = ("capacity", "_tokens_per_s", "_tokens", "_last_refill")

    def __init__(self, rpm: int) -> None:
        self.capacity = max(int(rpm), 1)
        self._tokens_per_s = max(int(rpm), 1) / 60.0
        self._tokens = float(self.capacity)
        self._last_refill = time.monotonic()

    def _refill(self) -> None:
        now = time.monotonic()
        elapsed = now - self._last_refill
        if elapsed > 0:
            self._tokens = min(self.capacity, self._tokens + elapsed * self._tokens_per_s)
            self._last_refill = now

    def has_token(self) -> bool:
        self._refill()
        return self._tokens >= 1.0

    def seconds_until_token(self) -> float:
        self._refill()
        if self._tokens >= 1.0:
            return 0.0
        return max(0.0, (1.0 - self._tokens) / self._tokens_per_s)

    def try_take(self) -> bool:
        self._refill()
        if self._tokens >= 1.0:
            self._tokens -= 1.0
            return True
        return False


class _ProviderRuntime:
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
        self.provider = provider
        self.health = HealthState.UNKNOWN
        self.cooldown_until = 0.0
        self.open_until = 0.0
        self.bucket = _TokenBucket(provider.rpm)
        self.lock = _LoopLocal(asyncio.Lock)
        self.outcomes: deque[bool] = deque(maxlen=window_size)
        self.probe_in_flight = False
        # An auth failure is quarantined for this credential identity. A
        # replacement credential is allowed to probe the provider again; a
        # config error has no fingerprint and remains disabled.
        self.auth_quarantine_fingerprint: str | None = None


class _PauseState:
    """One loop's dispatch-pause event and recovery monitor state."""

    __slots__ = ("event", "monitor", "waiters")

    def __init__(self) -> None:
        self.event = asyncio.Event()
        self.waiters = 0
        self.monitor: asyncio.Task | None = None


class _PauseTracker:
    """Per-tier pause state, isolated by the loop that owns each Event."""

    __slots__ = ("_state",)

    def __init__(self) -> None:
        self._state = _LoopLocal(_PauseState)

    def current(self) -> _PauseState:
        return cast(_PauseState, self._state.get())


class _RetryStep(Enum):
    """What the retry loop does after one failed provider request."""

    RETRY = "retry"
    STOP = "stop"


# Request-level outcomes never drive provider health; auth/config failures
# disable the provider instead of cooling it down.
_REQUEST_LEVEL_OUTCOMES = (
    ProviderOutcome.CONTENT_FLAGGED,
    ProviderOutcome.SANDBOX_RESTRICTED,
    ProviderOutcome.REFUSAL,
)
_COOLDOWN_EXEMPT_OUTCOMES = (
    *_REQUEST_LEVEL_OUTCOMES,
    ProviderOutcome.AUTH_ERROR,
    ProviderOutcome.CONFIG_ERROR,
)


@dataclass(slots=True)
class _AttemptState:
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


@dataclass(slots=True)
class _CascadeState:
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


class _StreamActivity:
    """Monotonic timestamp of the last byte or delta seen on one request."""

    __slots__ = ("last",)

    def __init__(self) -> None:
        self.last = time.monotonic()

    def touch(self) -> None:
        self.last = time.monotonic()


def _is_finite_real(value: Any) -> bool:
    """Whether ``value`` is a finite int/float (bool excluded)."""
    return (
        not isinstance(value, bool)
        and isinstance(value, int | float)
        and math.isfinite(float(value))
    )


def _estimated_prompt_tokens(prompt: Any) -> int:
    """Quota reservation estimate: UTF-8 bytes / 4 plus response headroom."""
    messages = prompt.get("messages", []) if isinstance(prompt, dict) else []
    return max(
        1,
        sum(len(str(message.get("content", "")).encode("utf-8")) for message in messages) // 4
        + 4096,
    )


def _quota_tokens_used(usage: Any, estimated_tokens: int) -> int:
    """Tokens to reconcile: the reported total, its components, else the estimate."""
    usage = usage if isinstance(usage, dict) else {}
    total = usage.get("total_tokens")
    if _is_finite_real(total) and total >= 0:
        return int(total)
    counts = (
        usage.get("input_tokens", usage.get("prompt_tokens")),
        usage.get("output_tokens", usage.get("completion_tokens")),
    )
    # A missing total is not missing usage when both components
    # were reported. Cached input remains part of quota consumption.
    if not all(_is_finite_real(value) and value >= 0 for value in counts):
        return estimated_tokens
    return sum(int(value) for value in counts)


def _reset_at(retry_after_s: float | None) -> float | None:
    """Wall-clock reset time for a positive server Retry-After, else None."""
    if retry_after_s is not None and retry_after_s > 0:
        return time.time() + retry_after_s
    return None


# --------------------------------------------------------------------------- #
# Diffundo router
# --------------------------------------------------------------------------- #


class Diffundo:
    """Tiered provider router with a per-subagent primary association (D1).

    Per-instance state is limited to per-provider cooldown timers, circuit
    breaker health, token buckets, terminal-death routing memory, per-tier
    pause events (architecture §8.1/§9, D8f), and the task's primary provider
    association: one worker process runs one task, so the router binds to one
    provider and keeps sending the task's growing context to it, preserving
    per-provider prompt-prefix caching. The association moves only when that
    provider fails and a fallback serves. No attribute is a mutable mapping;
    there is no response store anywhere.
    """

    def __init__(
        self,
        providers: Sequence[ProviderConfig],
        *,
        call_budget_s: float = 180.0,
        pause_timeout_s: float = DEFAULT_PAUSE_TIMEOUT_S,
        breaker_window_size: int = 20,
        breaker_failure_threshold: float = 0.5,
        open_backoff_base: float = 2.0,
        retry_base_delay_s: float = DEFAULT_RETRY_BASE_DELAY_S,
        summary_call_budget_s: float | None = None,
        rotation_seed: int = 0,
        primary_provider: str | None = None,
        strict_pin: bool = False,
        credential_source: CredentialSource | None = None,
        credential_refresh: (
            Callable[[str, str], CredentialSource | None | Awaitable[CredentialSource | None]]
            | None
        ) = None,
        codex_profile: Mapping[str, object] | None = None,
        debt: Mapping[str, Any] | None = None,
        task_id: str | None = None,
        requirements: Mapping[str, Any] | None = None,
        quota_ledger: QuotaLedger | None = None,
    ) -> None:
        self._providers = tuple(providers)
        # OpenCode Go requires a stable per-conversation x-opencode-session;
        # a missing header may fail. Never share one id across conversations.
        # Exact resumes replace this value from their persisted lease; every
        # fresh router gets a new identity even when its task id is reused.
        self._task_id = task_id if task_id else f"task-{uuid.uuid4().hex[:12]}"
        # Per-router transport table (defaults to the shared registry) so
        # callers can observe or substitute one protocol's transport without
        # touching global state.
        self._transports: Mapping[Protocol, ProviderTransport] = PROVIDER_TRANSPORTS
        # Keep task requirements immutable on the router. Validation happens
        # at the routing boundary so malformed requirements fail before any
        # provider transport is attempted.
        self._requirements: tuple[tuple[str, Any], ...] = (
            tuple(requirements.items()) if requirements else ()
        )
        self._provider_lease: ProviderLease | None = None
        if quota_ledger is not None:
            self._quota_ledger: QuotaLedger | None = quota_ledger
        else:
            requires_quota_windows = any(provider.quota_windows for provider in self._providers)
            try:
                self._quota_ledger = QuotaLedger()
            except (OSError, QuotaLedgerError):
                if requires_quota_windows:
                    raise
                self._quota_ledger = None
        self._runtimes = tuple(
            _ProviderRuntime(provider, breaker_window_size) for provider in self._providers
        )
        self._pauses = tuple(_PauseTracker() for _ in ProviderTier)
        # Per-subagent primary association: the provider this task is bound
        # to. The first pick comes from the lowest-priority eligible run,
        # rotated by ``rotation_seed`` (the worker seeds it from the task id)
        # so concurrent subagents spread across providers at task granularity.
        # The binding leads every subsequent candidate list while eligible and
        # moves to whichever provider actually serves, so a task's context
        # stays on one provider (prompt-prefix caching) and never bounces
        # back to a recovered provider.
        self._rotation = rotation_seed
        self._primary_provider: str | None = None
        if primary_provider is not None:
            # An explicit task provider is a pin, not a preference.  Fail
            # closed if the name is stale instead of silently seeding another
            # provider and spending against the wrong account.
            if not any(provider.name == primary_provider for provider in self._providers):
                raise ValueError(f"primary provider {primary_provider!r} is not configured")
            self._primary_provider = primary_provider
        self._pinned_provider = self._primary_provider
        self._strict_pin = bool(strict_pin)
        self._pinned_model_override: str | None = None
        self._fallback_origin: str | None = None
        self._active_tier: ProviderTier | None = None
        # Endpoint-death evidence is stronger than ordinary cooldown state for
        # routing order. Keep it local to this router/process: a fresh Diffundo
        # instance is the explicit recovery/probe boundary.
        self._terminal_death_providers: frozenset[str] = frozenset()
        self._call_budget_s = call_budget_s
        if summary_call_budget_s is None:
            self._summary_call_budget_s = max(
                DEFAULT_SUMMARY_CALL_BUDGET_S,
                float(call_budget_s) * 2.0,
            )
        elif (
            isinstance(summary_call_budget_s, bool)
            or not isinstance(summary_call_budget_s, int | float)
            or not math.isfinite(float(summary_call_budget_s))
            or summary_call_budget_s <= 0
        ):
            raise ValueError("summary_call_budget_s must be a finite positive number")
        else:
            self._summary_call_budget_s = float(summary_call_budget_s)
        self._pause_timeout_s = pause_timeout_s
        self._breaker_window = breaker_window_size
        self._breaker_threshold = breaker_failure_threshold
        self._open_backoff_base = open_backoff_base
        self._retry_base_delay_s = retry_base_delay_s
        # Codex-ChatGPT responses adapter: the bearer credential is injected
        # (never read from the environment or config) and the endpoint profile
        # is pinned by default — the constructor override is a test/DI seam
        # only, providers.json can never set it.
        self._credential_source = credential_source
        self._credential_refresh = credential_refresh
        self._codex_profile = (
            dict(CODEX_CHATGPT_PROFILE) if codex_profile is None else dict(codex_profile)
        )
        # Stable per-instance session identity for the codex ``session-id``
        # header: one worker process runs one task, so a per-instance UUID is
        # a per-session id and must not rotate per request. Exact context
        # resumes replace this value from the persisted provider lease before
        # the first request; semantic/fresh contexts keep this new value.
        self._opencode_session_id = f"cambium-{uuid.uuid4().hex}"
        self._codex_session_id = str(uuid.uuid4())
        self._cache_identity_owner: tuple[str, str] | None = None
        # Measured-usage debt snapshot (weighted routing): provider name ->
        # ProviderDebt-like counters (requests, cache_hit_count/cache_report_count,
        # latency_total_s/latency_count, last_seen) used to order the cascade
        # within an equal-priority run by measured quality. None/empty keeps
        # the pure config-priority order. Stored as an immutable item tuple so
        # no attribute is a mutable mapping (D1).
        self._debt: tuple[tuple[str, Any], ...] | None = tuple(debt.items()) if debt else None
        # Set only on the isolated clone that serves ``summary_call``.
        self._summary_parent: Diffundo | None = None

    # -- public API --------------------------------------------------------- #

    async def call(
        self,
        tier: ProviderTier,
        prompt: dict[str, Any],
        *,
        model: str | None = None,
        budget_usd: float | None = None,
        allow_model_substitution: bool = False,
        requirements: Mapping[str, Any] | None = None,
        call_budget_s: float | None = None,
        max_call_budget_s: float | None = None,
        admission_deadline: float | None = None,
        on_delta: Callable[[str, str], None] | None = None,
        on_status: Callable[[Mapping[str, Any]], None] | None = None,
        on_provider_error: Callable[[ProviderError], None] | None = None,
    ) -> CallResult:
        """Ordered cascade over tier-matching providers (arch §9.2).

        Falls through on timeout/error/quota/refusal/content-flagged/
        sandbox-restricted outcomes; content flags and sandbox restrictions
        remain request-level signals for the caller and do not alter provider
        health. Providers in cooldown, OPEN, DISABLED, or
        rate-limited are skipped by the selection filter.
        A pinned ``model`` is strict unless this request explicitly sets
        ``allow_model_substitution``; provider configuration alone never
        authorizes a task to switch models. When every tier provider is
        unavailable the dispatch pauses on an ``asyncio.Event`` and a recovery
        monitor wakes it (D8f); if nothing recovers within the bounded pause
        window, raises ``AllProvidersFailed``. ``max_call_budget_s`` can impose
        an outer cap without extending the configured logical budget.
        ``on_provider_error`` observes each real attempted provider failure;
        probe-admission races are excluded and observer errors never affect routing.
        """
        validate_prompt_structure(prompt)
        if admission_deadline is not None and not _is_finite_real(admission_deadline):
            raise ValueError("admission_deadline must be a finite monotonic timestamp")
        self._ensure_admission(admission_deadline)
        effective_call_budget_s = self._effective_call_budget(call_budget_s, max_call_budget_s)
        routing_model = None if self._fallback_origin is not None else model
        request = self._routing_request(
            prompt,
            routing_model,
            allow_model_substitution=allow_model_substitution,
            requirements=requirements,
        )
        cascade = _CascadeState(
            prompt=prompt,
            tier=self._active_tier or tier,
            requested_model=model,
            selection_model=routing_model,
            request=request,
            deadline=time.monotonic() + effective_call_budget_s,
            call_budget_s=effective_call_budget_s,
            allow_model_substitution=allow_model_substitution,
            admission_deadline=admission_deadline,
            budget_usd=budget_usd,
            on_delta=on_delta,
            on_status=on_status,
            on_provider_error=on_provider_error,
        )
        if self._pinned_provider is not None and self._fallback_origin is None:
            self._pinned_model_override = (
                routing_model if isinstance(routing_model, str) and routing_model else None
            )
        while True:
            (
                candidates,
                cascade.selection_model,
                cascade.request,
                terminal_origin,
            ) = await self._await_candidates_with_fallback(
                cascade.tier,
                cascade.selection_model,
                cascade.deadline,
                allow_model_substitution=allow_model_substitution,
                request=cascade.request,
                admission_deadline=admission_deadline,
            )
            self._ensure_admission(admission_deadline)
            cascade.fallback_origin = terminal_origin or cascade.fallback_origin
            cascade.fallback_triggered = cascade.fallback_triggered or terminal_origin is not None
            if not candidates:
                raise self._cascade_failed(cascade)
            result, probe_rejected = await self._run_candidates(cascade, candidates)
            if result is not None:
                return result
            if not probe_rejected:
                raise self._cascade_failed(cascade)

    def _effective_call_budget(
        self, call_budget_s: float | None, max_call_budget_s: float | None
    ) -> float:
        """Validate the per-call budget and apply the caller's outer cap."""
        budget = self._call_budget_s if call_budget_s is None else call_budget_s
        if not _is_finite_real(budget) or budget <= 0:
            raise ValueError("call_budget_s must be a finite positive number")
        if max_call_budget_s is None:
            return float(budget)
        if not _is_finite_real(max_call_budget_s) or max_call_budget_s <= 0:
            raise ValueError("max_call_budget_s must be a finite positive number")
        return min(float(budget), float(max_call_budget_s))

    def _cascade_failed(self, cascade: _CascadeState) -> AllProvidersFailed:
        return self._all_providers_failed(
            cascade.tried,
            cascade.last_error,
            tier=cascade.tier,
            model=cascade.selection_model,
        )

    async def _run_candidates(
        self, cascade: _CascadeState, candidates: Sequence[ProviderConfig]
    ) -> tuple[CallResult | None, bool]:
        """Try candidates in order; returns (result, probe_rejected).

        ``probe_rejected`` reports that a candidate was skipped only because
        another HALF_OPEN probe held it, so the caller should reselect.
        """
        probe_rejected = False
        pending = list(candidates)
        while pending:
            self._ensure_admission(cascade.admission_deadline)
            provider = pending.pop(0)
            effective_model = self._effective_model(provider, cascade.selection_model)
            try:
                result = await self._attempt_candidate(cascade, provider, effective_model)
            except ProviderError as exc:
                if self._candidate_failed(cascade, provider, effective_model, exc, pending):
                    probe_rejected = True
                continue
            return self._candidate_succeeded(cascade, provider, result), probe_rejected
        return None, probe_rejected

    async def _attempt_candidate(
        self, cascade: _CascadeState, provider: ProviderConfig, effective_model: str
    ) -> CallResult:
        effective_provider = (
            replace(provider, model=effective_model)
            if effective_model != provider.model
            else provider
        )
        self._prepare_transport_cache_identity(effective_provider)
        attempt_deadline = min(
            cascade.deadline,
            time.monotonic() + attempt_budget(cascade.call_budget_s, effective_provider),
        )
        result = await self._attempt(
            effective_provider,
            cascade.prompt,
            deadline=attempt_deadline,
            admission_deadline=cascade.admission_deadline,
            on_delta=cascade.on_delta,
            on_status=cascade.on_status,
        )
        if effective_model != provider.model:
            result = replace(result, model=effective_model)
        return result

    def _candidate_failed(
        self,
        cascade: _CascadeState,
        provider: ProviderConfig,
        effective_model: str,
        exc: ProviderError,
        pending: list[ProviderConfig],
    ) -> bool:
        """Fold one failed candidate into the cascade.

        Returns True when the failure was only a probe-admission race (not a
        real attempt). May extend ``pending`` with fallback candidates.
        """
        admission_expired = (
            cascade.admission_deadline is not None
            and time.monotonic() >= cascade.admission_deadline
        )
        notify_observer(
            cascade.on_status,
            {
                "kind": "provider_failed",
                "provider": provider.name,
                "model": effective_model,
                "outcome": exc.outcome.value,
                "retry_after_s": exc.retry_after_s,
            },
        )
        if admission_expired:
            notify_provider_error(cascade.on_provider_error, exc)
            raise CallAdmissionDeadlineExceeded("provider admission deadline exceeded") from exc
        if exc.probe_already_in_flight:
            return True
        notify_provider_error(cascade.on_provider_error, exc)
        lease_matches_provider, hard_lease_failover = self._failover_evidence(provider, exc)
        if exc.is_real_death:
            # Once terminal death moves this semantic branch away
            # from a provider, do not bounce back to it merely
            # because its local cooldown later expires. A fresh
            # router remains the recovery boundary for
            # reconsidering that lane.
            self._terminal_death_providers = self._terminal_death_providers | {provider.name}
        if not self._strict_pin and lease_matches_provider and hard_lease_failover:
            # A soft lease keeps a healthy incumbent sticky through
            # transient retries, but hard quota/auth/config/death
            # or persistent timeout releases the branch to fail over.
            self._provider_lease = None
        cascade.tried.append(provider.name)
        cascade.last_error = exc
        pinned_fallback = (not self._strict_pin) and (
            (
                (provider.name == self._pinned_provider or lease_matches_provider)
                and hard_lease_failover
            )
            or (
                (exc.is_real_death or exc.outcome is ProviderOutcome.QUOTA)
                and cascade.requested_model is not None
                and cascade.allow_model_substitution
            )
        )
        if pinned_fallback:
            self._extend_pinned_fallback(cascade, provider, pending)
        if (
            exc.budget_exhausted
            and self._remaining(cascade.deadline) <= 0
            and not cascade.fallback_triggered
        ):
            raise self._cascade_failed(cascade) from exc
        return False

    def _failover_evidence(
        self, provider: ProviderConfig, exc: ProviderError
    ) -> tuple[bool, bool]:
        """Return (lease matches provider, failure is hard enough to release it)."""
        lease = self._provider_lease
        lease_matches_provider = (
            lease is not None
            and lease.provider == provider.name
            and (lease.model == provider.model or provider.name == self._pinned_provider)
        )
        incumbent_timeout = exc.outcome is ProviderOutcome.TIMEOUT and (
            provider.name == self._pinned_provider or lease_matches_provider
        )
        breaker_open = self._runtime(provider.name).health is HealthState.OPEN
        repeated_overload = breaker_open and exc.outcome in (
            ProviderOutcome.ERROR,
            ProviderOutcome.RATE_LIMITED,
        )
        hard_lease_failover = (
            exc.is_real_death
            or exc.outcome is ProviderOutcome.QUOTA
            or incumbent_timeout
            or repeated_overload
        )
        return lease_matches_provider, hard_lease_failover

    def _extend_pinned_fallback(
        self,
        cascade: _CascadeState,
        provider: ProviderConfig,
        pending: list[ProviderConfig],
    ) -> None:
        """Queue substitutes after a hard failure on the pinned/leased lane."""
        cascade.fallback_origin = provider.name
        existing = {item.name for item in pending}
        if existing:
            cascade.fallback_triggered = True
        fallback_candidates = self._real_death_fallback_candidates(
            cascade.tier,
            request=cascade.request,
            excluded={*cascade.tried, *existing},
        )
        if fallback_candidates:
            pending.extend(fallback_candidates)
            cascade.fallback_triggered = True

    def _candidate_succeeded(
        self, cascade: _CascadeState, provider: ProviderConfig, result: CallResult
    ) -> CallResult:
        """Enforce the cost budget and move the primary association to the server."""
        notify_observer(
            cascade.on_status,
            {
                "kind": "provider_succeeded",
                "provider": result.provider,
                "model": result.model,
                "provider_cache_hit": result.provider_cache_hit,
            },
        )
        budget_usd = cascade.budget_usd
        if budget_usd is not None and result.estimated_cost_usd > budget_usd:
            raise CostBudgetExceeded(result.provider, result.estimated_cost_usd, budget_usd)
        self._primary_provider = provider.name
        if cascade.fallback_triggered:
            self._fallback_origin = cascade.fallback_origin
            self._active_tier = provider.tier
        if self._fallback_origin is not None:
            result = replace(result, fell_back_from=self._fallback_origin)
        return result

    def _summary_router(self) -> Diffundo:
        """Build a provider-neutral router without sharing mutable routing state."""
        summary = copy.copy(self)
        summary._init_as_summary_clone(
            self, tuple(self._summary_runtime(runtime) for runtime in self._runtimes)
        )
        return summary

    def _init_as_summary_clone(
        self, parent: Diffundo, runtimes: tuple[_ProviderRuntime, ...]
    ) -> None:
        """Reset this shallow copy of ``parent`` into an isolated summary router."""
        self._runtimes = runtimes
        self._pauses = tuple(_PauseTracker() for _ in ProviderTier)
        # A semantic summary may fall back to any eligible sibling without
        # acquiring or releasing the coding branch's lease. The copied
        # session ids and cache-identity owner are kept so the summary prefers
        # the coding branch's warm provider/session identity and its prefix
        # hits the prompt cache; if it falls back to another provider/model,
        # ``_prepare_transport_cache_identity`` mints a fresh identity on this
        # copy without mutating the parent router.
        self._provider_lease = None
        self._pinned_provider = None
        self._strict_pin = False
        self._pinned_model_override = None
        self._fallback_origin = None
        self._active_tier = None
        self._terminal_death_providers = frozenset()
        self._summary_parent = parent

    async def summary_call(
        self,
        tier: ProviderTier,
        prompt: dict[str, Any],
        *,
        model: str | None = None,
        budget_usd: float | None = None,
        allow_model_substitution: bool = False,
        requirements: Mapping[str, Any] | None = None,
        max_call_budget_s: float | None = None,
        admission_deadline: float | None = None,
        on_delta: Callable[[str, str], None] | None = None,
        on_status: Callable[[Mapping[str, Any]], None] | None = None,
        on_provider_error: Callable[[ProviderError], None] | None = None,
    ) -> CallResult:
        """Run a semantic summary with extra provider response headroom.

        Summary prompts contain the complete execution tail and the model must
        produce a structured entry, so they can take materially longer than
        the short action calls that precede them. A provider-neutral summary
        may fall back to a sibling, but it must not acquire or release the
        coding branch's provider/model lease. The summary uses a shallow copy
        with isolated routing health/circuit state; provider rate admission,
        quota accounting and transport seams remain shared. A caller-supplied
        maximum acts as an upper bound so a worker task wall deadline can cap
        the extra summary headroom without removing it when the wall budget is
        ample. Provider-error observation remains accounting-only and cannot
        rebind the coding branch.
        """
        summary_router = self._summary_router()
        return await summary_router.call(
            tier,
            prompt,
            model=model,
            budget_usd=budget_usd,
            allow_model_substitution=allow_model_substitution,
            requirements=requirements,
            call_budget_s=self._summary_call_budget_s,
            max_call_budget_s=max_call_budget_s,
            admission_deadline=admission_deadline,
            on_delta=on_delta,
            on_status=on_status,
            on_provider_error=on_provider_error,
        )

    def merge_summary_retry_after(
        self,
        provider: ProviderConfig,
        retry_after_s: float,
        source_runtime: _ProviderRuntime,
    ) -> None:
        """Carry summary Retry-After cooldown without double-escalating parent health."""
        target = self._runtime(provider.name)
        if target.health is HealthState.DISABLED:
            return
        now = time.monotonic()
        if source_runtime.health is HealthState.OPEN:
            target.health = HealthState.OPEN
            target.open_until = max(
                target.open_until, source_runtime.open_until, now + retry_after_s
            )
            return
        if target.health is HealthState.OPEN:
            target.open_until = max(target.open_until, now + retry_after_s)
            return
        target.health = HealthState.COOLDOWN
        target.cooldown_until = max(
            target.cooldown_until,
            source_runtime.cooldown_until,
            now + retry_after_s,
        )

    _merge_summary_retry_after = merge_summary_retry_after

    def adopt_refreshed_credential(self, credential: CredentialSource) -> None:
        """Accept a credential refreshed by this router's summary clone."""
        self._credential_source = credential

    @staticmethod
    def _summary_runtime(source: _ProviderRuntime) -> _ProviderRuntime:
        """Copy provider admission state for one isolated summary router.

        A chat-completions summary runs at capped reasoning effort: the copy
        carries its own ``ProviderConfig``, so the parent's configured effort
        is untouched. A codex summary keeps the provider unchanged and lowers
        effort in-band (see ``codex_request_body``), because changing the
        top-level reasoning field would miss the coding session's cached prefix.
        """
        provider = source.provider
        if provider.protocol is Protocol.CHAT_COMPLETIONS:
            provider = provider.with_reasoning_effort(
                summary_reasoning_effort(provider.reasoning_effort)
            )
        target = _ProviderRuntime(provider, source.outcomes.maxlen or 1)
        target.health = source.health
        target.cooldown_until = source.cooldown_until
        target.open_until = source.open_until
        # The request-rate bucket is shared: a summary request consumes the
        # same provider capacity as a coding request.
        target.bucket = source.bucket
        target.lock = source.lock
        target.outcomes = deque(source.outcomes, maxlen=source.outcomes.maxlen)
        target.auth_quarantine_fingerprint = source.auth_quarantine_fingerprint
        # The shared lock serializes a summary attempt with any in-flight
        # coding probe. Do not copy the guard by value: a stale ``True`` would
        # strand the summary lane after the coding probe releases it.
        target.probe_in_flight = False
        return target

    def _all_providers_failed(
        self,
        providers_tried: Sequence[str],
        last_error: BaseException | None,
        reason: str | None = None,
        *,
        tier: ProviderTier | None = None,
        model: str | None = None,
    ) -> AllProvidersFailed:
        """Build an AllProvidersFailed error with configured exclusion details."""
        return AllProvidersFailed(
            providers_tried,
            last_error,
            reason=reason,
            excluded=self._candidate_exclusions(tier, model),
        )

    def _candidate_exclusions(
        self,
        tier: ProviderTier | None,
        model: str | None,
    ) -> list[tuple[str, str]]:
        """Report configured hard exclusions without exposing stored failure text."""
        from .routing import provider_exclusion_reason

        debt = dict(self._debt) if self._debt is not None else None
        return [
            (provider.name, reason)
            for provider in self._providers
            if (tier is None or provider.tier is tier)
            and (model is None or provider.model == model)
            and (reason := provider_exclusion_reason(provider, debt)) is not None
        ]

    def health(self, name: str) -> HealthState:
        """Current circuit-breaker health state for a provider."""
        return self._runtime(name).health

    def _effective_model(self, provider: ProviderConfig, requested_model: str | None) -> str:
        """Resolve the wire/result model for an attempt, honoring pinned overrides."""
        summary_parent = self._summary_parent
        if (
            isinstance(requested_model, str)
            and requested_model
            and (
                provider.name == self._pinned_provider
                or (
                    self._provider_lease is not None
                    and self._provider_lease.provider == provider.name
                )
                or (
                    summary_parent is not None
                    and summary_parent.pinned_provider == provider.name
                )
            )
        ):
            return requested_model
        if self._provider_lease is not None and self._provider_lease.provider == provider.name:
            return self._provider_lease.model
        return provider.model

    def declared_model(self, name: str) -> str:
        """The model id the named provider is configured to serve.

        Trust reference for response validation: a CallResult from this
        router must report exactly this id for its serving provider. This
        — not the caller's pinned model — is what sibling fallback must
        satisfy when providers in one tier declare different models.
        """
        if self._provider_lease is not None and self._provider_lease.provider == name:
            return self._provider_lease.model
        if self._pinned_provider == name and self._pinned_model_override:
            return self._pinned_model_override
        summary_parent = self._summary_parent
        if (
            summary_parent is not None
            and summary_parent.pinned_provider == name
            and summary_parent.pinned_model_override
        ):
            return summary_parent.pinned_model_override
        return self._runtime(name).provider.model

    def supports_native_tools(self, name: str) -> bool:
        """Return whether the named provider uses native function tool calling."""
        try:
            return bool(self._runtime(name).provider.supports_native_tools)
        except KeyError:
            return False

    def status(self, name: str) -> ProviderStatus:
        """Current selection-filter status for a provider."""
        runtime = self._runtime(name)
        provider = runtime.provider
        if not provider.enabled:
            return ProviderStatus.DISABLED
        if runtime.health is HealthState.DISABLED:
            self._release_auth_quarantine(runtime)
            if runtime.health is HealthState.DISABLED:
                return ProviderStatus.DISABLED
        if runtime.health is HealthState.OPEN:
            if runtime.open_until <= time.monotonic():
                return ProviderStatus.HALF_OPEN
            return ProviderStatus.OPEN
        if runtime.health is HealthState.COOLDOWN:
            if runtime.cooldown_until <= time.monotonic():
                shared = self._shared_cooldown_until(name)
                if shared is not None and shared > time.time():
                    return ProviderStatus.COOLDOWN
                return ProviderStatus.AVAILABLE
            return ProviderStatus.COOLDOWN
        if runtime.health is HealthState.HALF_OPEN:
            return ProviderStatus.HALF_OPEN
        shared = self._shared_cooldown_until(name)
        if shared is not None and shared > time.time():
            return ProviderStatus.COOLDOWN
        if runtime.health is HealthState.UNKNOWN:
            if runtime.bucket.has_token():
                return ProviderStatus.AVAILABLE
            return ProviderStatus.RATE_LIMITED
        if not runtime.bucket.has_token():
            return ProviderStatus.RATE_LIMITED
        return ProviderStatus.AVAILABLE

    # -- candidate selection ------------------------------------------------- #

    @property
    def pinned_provider(self) -> str | None:
        """Provider this router's task is pinned to, if any."""
        return self._pinned_provider

    @property
    def pinned_model_override(self) -> str | None:
        """Model the pinned provider serves in place of its configured one."""
        return self._pinned_model_override

    @property
    def opencode_session_id(self) -> str:
        """Per-conversation ``x-opencode-session`` header value."""
        return self._opencode_session_id

    @property
    def codex_session_id(self) -> str:
        """Codex ``session-id`` header value of the active lane."""
        return self._codex_session_id

    @property
    def codex_profile(self) -> Mapping[str, object]:
        """Pinned codex endpoint profile."""
        return self._codex_profile

    @property
    def credential_source(self) -> CredentialSource | None:
        """Injected codex bearer credential, if any."""
        return self._credential_source

    @property
    def is_summary_router(self) -> bool:
        """Whether this is the isolated clone that serves ``summary_call``."""
        return self._summary_parent is not None

    def router_config_snapshot(self) -> RouterConfigSnapshot:
        """Static configuration needed to reconstruct an equivalent router."""
        return RouterConfigSnapshot(
            providers=self._providers,
            call_budget_s=self._call_budget_s,
            pause_timeout_s=self._pause_timeout_s,
            breaker_window_size=self._breaker_window,
            breaker_failure_threshold=self._breaker_threshold,
            open_backoff_base=self._open_backoff_base,
            retry_base_delay_s=self._retry_base_delay_s,
        )

    @property
    def provider_lease(self) -> ProviderLease | None:
        """Current strict semantic-branch lease, if the first call has succeeded."""

        return self._provider_lease

    @property
    def cache_identity(self) -> str:
        """Provider-specific cache/session identity of the active lane."""

        lease = self._provider_lease
        if lease is not None:
            return lease.cache_identity
        owner = self._cache_identity_owner
        if owner is None:
            return ""
        configured = next(
            (
                item
                for item in self._providers
                if item.name == owner[0]
                and (item.model == owner[1] or item.name == self._pinned_provider)
            ),
            None,
        )
        if configured is None:
            return ""
        if configured.auth is AuthMode.CODEX_CHATGPT:
            return self._codex_session_id
        if is_opencode_destination(configured.base_url):
            return self._opencode_session_id
        return ""

    @staticmethod
    def _new_transport_cache_identity(provider: ProviderConfig) -> str:
        """Mint an identity only for transports that expose one."""

        if provider.auth is AuthMode.CODEX_CHATGPT:
            return str(uuid.uuid4())
        if is_opencode_destination(provider.base_url):
            return f"cambium-{uuid.uuid4().hex}"
        return ""

    def _prepare_transport_cache_identity(self, provider: ProviderConfig) -> None:
        """Own one transport identity per provider/model lane."""

        owner = (provider.name, provider.model)
        if self._cache_identity_owner == owner:
            return
        identity = self._new_transport_cache_identity(provider)
        if provider.auth is AuthMode.CODEX_CHATGPT:
            self._codex_session_id = identity
        elif is_opencode_destination(provider.base_url):
            self._opencode_session_id = identity
        self._cache_identity_owner = owner

    def rotate_cache_identity(self) -> None:
        """Start a new provider cache/session lineage without changing routing."""

        lease = self._provider_lease
        if lease is None:
            return
        configured = next(
            (
                item
                for item in self._providers
                if item.name == lease.provider
                and (item.model == lease.model or item.name == self._pinned_provider)
            ),
            None,
        )
        if configured is None:
            raise ValueError("provider lease does not match a configured lane")
        identity = self._new_transport_cache_identity(configured)
        if configured.auth is AuthMode.CODEX_CHATGPT:
            self._codex_session_id = identity
        elif is_opencode_destination(configured.base_url):
            self._opencode_session_id = identity
        self._cache_identity_owner = (lease.provider, lease.model)
        self._provider_lease = replace(lease, cache_identity=identity)

    def bind_provider(
        self,
        provider: str,
        model: str,
        *,
        root_task_id: str = "task",
        cache_identity: str = "",
        lease: ProviderLease | None = None,
    ) -> None:
        """Pin every later call on this router to one provider/model branch.

        ``lease`` is accepted for child/context inheritance. Reusing the
        immutable object preserves its root and cache identity instead of
        silently creating a fresh cache namespace for the child.
        """

        if lease is not None:
            if lease.provider != provider or lease.model != model:
                raise ValueError("inherited provider lease does not match provider/model")
            root_task_id = lease.root_task_id
            cache_identity = lease.cache_identity
        if not provider or not model:
            raise ValueError("provider lease requires provider and model")
        existing = self._provider_lease
        if existing is not None:
            if existing.provider != provider or existing.model != model:
                raise RuntimeError(
                    "provider continuity violation: attempted to move a live semantic branch"
                )
            # Existing ownership is authoritative. In particular, an
            # inherited non-empty cache identity must never be replaced by a
            # later bind with the child's default empty identity.
            return
        configured = next(
            (
                item
                for item in self._providers
                if item.name == provider
                and item.enabled
                and (item.model == model or item.name == self._pinned_provider)
            ),
            None,
        )
        if configured is None:
            raise ValueError("provider lease does not match an enabled configured lane")
        if not isinstance(cache_identity, str):
            raise ValueError("provider cache identity must be a string")
        owner = (provider, model)
        if cache_identity:
            if configured.auth is AuthMode.CODEX_CHATGPT:
                self._codex_session_id = cache_identity
            elif is_opencode_destination(configured.base_url):
                self._opencode_session_id = cache_identity
            else:
                raise ValueError("provider does not support a cache identity")
            self._cache_identity_owner = owner
        else:
            self._prepare_transport_cache_identity(configured)
            if configured.auth is AuthMode.CODEX_CHATGPT:
                cache_identity = self._codex_session_id
            elif is_opencode_destination(configured.base_url):
                cache_identity = self._opencode_session_id
        if self._pinned_provider is None:
            # A caller that binds after an unassigned first call still makes
            # this incumbent the origin for terminal-death fallback.
            self._pinned_provider = provider
        if provider == self._pinned_provider:
            self._pinned_model_override = model
        self._provider_lease = (
            lease
            if lease is not None
            else ProviderLease(
                provider,
                model,
                root_task_id,
                cache_identity=cache_identity,
            )
        )

    def clear_provider_lease(self) -> None:
        """Clear task-local state when a warm worker is rebound to another task."""

        self._provider_lease = None
        self._cache_identity_owner = None
        self._primary_provider = None
        self._pinned_provider = None
        self._pinned_model_override = None
        self._fallback_origin = None
        self._active_tier = None
        self._terminal_death_providers = frozenset()

    def _routing_request(
        self,
        prompt: Mapping[str, Any],
        model: str | None,
        *,
        allow_model_substitution: bool,
        requirements: Mapping[str, Any] | None,
    ) -> Any:
        """Build the immutable hard-admission request for one live call.

        The pure request predicates live in :mod:`cambium.routing`; importing
        them lazily avoids a module cycle because routing names ProviderTier.
        Native tools are an optional provider transport mode, not a hard task
        requirement: tool-bearing prompts use the universal textual JSON
        action protocol when the selected provider does not declare native
        support. Task requirements supply the remaining admission boundaries.
        """
        from .routing import RoutingRequest, validate_requirements

        raw = dict(requirements) if requirements is not None else dict(self._requirements)
        validated = validate_requirements(raw)
        return RoutingRequest(
            model=model or "",
            required_context_tokens=validated.get("min_context_window", 0),
            needs_native_tools=validated.get("needs_native_tools", False),
            needs_python_tool=validated.get("needs_python_tool", False),
            allow_model_substitution=allow_model_substitution,
            allow_paid=validated.get("allow_paid", True),
            allow_free=validated.get("allow_free", True),
            quality=validated.get("quality"),
            lease=self._provider_lease,
        )

    def _candidates(
        self,
        tier: ProviderTier,
        model: str | None,
        allow_model_substitution: bool = False,
        *,
        request: Any | None = None,
    ) -> list[ProviderConfig]:
        candidates = list(self._candidates_unleased(tier, model, request=request))
        lease = self._provider_lease
        if lease is not None:
            candidates = [
                provider
                for provider in candidates
                if provider.name == lease.provider
                and (provider.model == lease.model or provider.name == self._pinned_provider)
            ]
        elif self._fallback_origin is not None:
            candidates = [
                provider for provider in candidates if provider.name != self._fallback_origin
            ]
        elif self._pinned_provider is not None:
            pinned = [provider for provider in candidates if provider.name == self._pinned_provider]
            if pinned:
                candidates = pinned
            elif self._strict_pin or self._pinned_provider_is_waiting():
                # A strict pin or soft circuit state is not permission to spend
                # on a sibling. Under strict_pin, never fall back to siblings.
                candidates = []
        requested_model = model
        if isinstance(requested_model, str) and requested_model:
            exact = [
                provider
                for provider in candidates
                if provider.model == requested_model
                or (self._pinned_provider is not None and provider.name == self._pinned_provider)
            ]
            substitutes = [
                provider
                for provider in candidates
                if not self._strict_pin
                and allow_model_substitution
                and provider.model != requested_model
                and provider.allow_model_substitution
            ]
            if exact:
                # ponytail: exact lane wins; a sibling serves only via the
                # hard-death fallback in call(), never by silent switch.
                return exact
            declared = any(
                item.tier is tier
                and item.enabled
                and item.model == requested_model
                and item.name not in self._terminal_death_providers
                for item in self._providers
            )
            if declared or self._strict_pin:
                # ponytail: exact lane exists but is softly unavailable
                # (cooldown/open/rate-limit) -> wait, don't spend on Luna.
                return []
            return substitutes
        return candidates

    def _shared_cooldowns(self) -> dict[str, ProviderCooldown]:
        """Read unexpired cross-process provider cooldowns from SQLite WAL."""
        ledger = self._quota_ledger
        if ledger is None:
            return {}
        try:
            return ledger.active_cooldowns()
        except QuotaLedgerError:
            return {}

    def _shared_cooldown_until(self, provider_name: str) -> float | None:
        """Return the unexpired shared cooldown epoch timestamp for *provider_name*."""
        ledger = self._quota_ledger
        if ledger is None:
            return None
        try:
            entry = ledger.active_cooldown(provider_name)
        except QuotaLedgerError:
            return None
        return None if entry is None else entry.cooldown_until

    def _persisted_retry_until(self, provider_name: str) -> float | None:
        """Return the active persisted Retry-After epoch timestamp, if any."""
        if self._debt is None:
            return None
        from .routing import retry_at

        value = retry_at(dict(self._debt).get(provider_name))
        if value is not None and value > time.time():
            return value
        return None

    def _persisted_retry_blocked(self, provider_name: str) -> bool:
        """Whether durable Retry-After evidence still excludes this provider."""
        return self._persisted_retry_until(provider_name) is not None

    def _pinned_provider_is_waiting(self) -> bool:
        """Whether the explicit provider pin is only temporarily unavailable."""
        if self._pinned_provider is None:
            return False
        if self._pinned_provider in self._terminal_death_providers:
            return False
        if self._persisted_retry_blocked(self._pinned_provider):
            return True
        shared_until = self._shared_cooldown_until(self._pinned_provider)
        if shared_until is not None and shared_until > time.time():
            return True
        return self.status(self._pinned_provider) in {
            ProviderStatus.OPEN,
            ProviderStatus.COOLDOWN,
            ProviderStatus.HALF_OPEN,
            ProviderStatus.RATE_LIMITED,
        }

    def _candidates_unleased(
        self,
        tier: ProviderTier,
        model: str | None,
        *,
        request: Any | None = None,
    ) -> list[ProviderConfig]:
        """Tier-matching, capability-filtered, health/bucket-eligible providers,
        sorted by priority ascending, refined by measured quality within an
        equal-priority run (arch §9.1/§9.2 step 1, weighted routing).

        When ``model`` is pinned, providers in the same tier that declare a
        different model are kept as ordered fallback candidates behind the
        strict model matches. ``_candidates`` admits those substitutes only
        when the request explicitly authorizes substitution and the sibling's
        provider-global opt-in is true. If no provider declares the pinned
        model, the pin is a configuration error and no candidate is returned.
        """
        from .routing import provider_exclusion_reason, provider_satisfies_request

        now = time.monotonic()
        wall_now = time.time()
        shared_cooldowns = self._shared_cooldowns()
        eligible: list[ProviderConfig] = []
        model_declared = model is None
        routing_debt = dict(self._debt) if self._debt is not None else None
        override_provider = self._override_provider()
        for runtime in self._runtimes:
            provider = runtime.provider
            if provider.tier is not tier:
                continue
            if provider_exclusion_reason(provider, routing_debt) is not None:
                continue
            if self._persisted_retry_blocked(provider.name):
                continue
            shared_entry = shared_cooldowns.get(provider.name)
            if shared_entry is not None and shared_entry.cooldown_until > wall_now:
                continue
            if model is not None and (
                provider.model == model
                or (override_provider is not None and provider.name == override_provider)
            ):
                model_declared = True
            effective_request = request
            if (
                request is not None
                and override_provider is not None
                and provider.name == override_provider
                and (request.lease is None or request.lease.provider == provider.name)
            ):
                effective_request = replace(request, model="", lease=None)
            if effective_request is not None and not provider_satisfies_request(
                provider, effective_request
            ):
                continue
            if self._admit_runtime_health(runtime, now):
                eligible.append(provider)
        live = [
            provider for provider in eligible if provider.name not in self._terminal_death_providers
        ]
        if live:
            eligible = live
        if model is None:
            return self._order_candidates(eligible)
        return self._order_pinned_model(eligible, model, override_provider, model_declared)

    def _override_provider(self) -> str | None:
        """Provider whose lane serves a pinned model regardless of its declared one."""
        summary_parent = self._summary_parent
        return self._pinned_provider or (
            summary_parent.pinned_provider if summary_parent is not None else None
        )

    def _admit_runtime_health(self, runtime: _ProviderRuntime, now: float) -> bool:
        """Whether health, probe guard and bucket admit a dispatch right now.

        Selection is where an elapsed OPEN interval becomes HALF_OPEN and where
        a changed credential releases an auth quarantine.
        """
        if runtime.health is HealthState.DISABLED:
            self._release_auth_quarantine(runtime)
            if runtime.health is HealthState.DISABLED:
                return False
        if runtime.health is HealthState.OPEN:
            if runtime.open_until > now:
                return False
            runtime.health = HealthState.HALF_OPEN
        if runtime.health is HealthState.COOLDOWN and runtime.cooldown_until > now:
            return False
        probing = runtime.health in (HealthState.HALF_OPEN, HealthState.COOLDOWN)
        if probing and runtime.probe_in_flight:
            return False
        return runtime.bucket.has_token()

    def _order_pinned_model(
        self,
        eligible: list[ProviderConfig],
        model: str,
        override_provider: str | None,
        model_declared: bool,
    ) -> list[ProviderConfig]:
        """Order strict matches for a pinned model ahead of sibling fallbacks."""
        # A terminally-dead lane must never anchor a pinned model partition:
        # a 404-dead strict match would keep winning selection (and burning
        # the call) even though its death is already proven. Drop dead lanes
        # from the strict set so an empty strict list triggers exactly-pinned
        # relaxation instead of re-dialing a corpse.
        strict_live = [
            provider for provider in eligible if provider.name not in self._terminal_death_providers
        ]
        strict = [
            provider
            for provider in strict_live
            if provider.model == model
            or (override_provider is not None and provider.name == override_provider)
        ]
        fallback = [
            provider
            for provider in eligible
            if provider.model != model and provider.name != override_provider
        ]
        if strict:
            return self._order_candidates(strict) + self._order_candidates(fallback)
        if model_declared:
            return self._order_candidates(fallback)
        return []

    def _order_candidates(self, candidates: list[ProviderConfig]) -> list[ProviderConfig]:
        routing_debt = dict(self._debt) if self._debt is not None else None
        ordered = order_candidates(
            cast(Sequence[Candidate], candidates),
            debt=routing_debt,
            incumbent=self._primary_provider,
            rotation_offset=self._rotation,
            now=time.time(),
        )
        return cast(list[ProviderConfig], ordered)

    def _real_death_fallback_candidates(
        self,
        tier: ProviderTier,
        *,
        request: Any,
        excluded: set[str],
    ) -> list[ProviderConfig]:
        """Return enabled substitutes, same tier first, then other tiers."""
        tiers = [tier, *(candidate for candidate in ProviderTier if candidate is not tier)]
        result: list[ProviderConfig] = []
        seen = set(excluded)
        candidate_request = self._relaxed_request(request)
        for candidate_tier in tiers:
            for provider in self._candidates_unleased(
                candidate_tier, None, request=candidate_request
            ):
                if provider.name in seen:
                    continue
                seen.add(provider.name)
                result.append(provider)
        return result

    def _terminal_pin_origin(
        self,
        tier: ProviderTier,
        model: str | None,
        request: Any | None,
    ) -> str | None:
        """Return a dead strict lane's provider when model relaxation is safe."""
        if model is None or self._strict_pin:
            return None
        pinned = [
            provider
            for provider in self._providers
            if provider.tier is tier and provider.enabled and provider.model == model
        ]
        if request is not None:
            from .routing import provider_satisfies_request

            pinned = [
                provider for provider in pinned if provider_satisfies_request(provider, request)
            ]
        if not pinned or not all(
            provider.name in self._terminal_death_providers for provider in pinned
        ):
            return None
        names = {provider.name for provider in pinned}
        if self._pinned_provider in names:
            return self._pinned_provider
        return pinned[0].name

    @staticmethod
    def _relaxed_request(request: Any | None) -> Any | None:
        if request is None:
            return None
        try:
            return replace(request, model="", allow_model_substitution=True, lease=None)
        except TypeError:
            return request

    async def _await_candidates_with_fallback(
        self,
        tier: ProviderTier,
        model: str | None,
        deadline: float,
        *,
        allow_model_substitution: bool,
        request: Any | None,
        admission_deadline: float | None = None,
    ) -> tuple[list[ProviderConfig], str | None, Any | None, str | None]:
        candidates = await self._await_candidates(
            tier,
            model,
            deadline,
            allow_model_substitution=allow_model_substitution,
            request=request,
            admission_deadline=admission_deadline,
        )
        self._ensure_admission(admission_deadline)
        if candidates or model is None:
            return candidates, model, request, None
        origin = self._terminal_pin_origin(tier, model, request)
        if origin is None:
            return candidates, model, request, None
        self._ensure_admission(admission_deadline)
        relaxed_request = self._relaxed_request(request)
        candidates = await self._await_candidates(
            tier,
            None,
            deadline,
            allow_model_substitution=allow_model_substitution,
            request=relaxed_request,
            admission_deadline=admission_deadline,
        )
        return candidates, None, relaxed_request, origin

    def _next_recovery_delay(
        self,
        tier: ProviderTier,
        model: str | None = None,
        *,
        allow_model_substitution: bool = False,
        request: Any | None = None,
    ) -> float | None:
        """Compute the earliest time until any candidate matching this call can recover."""
        now = time.monotonic()
        wall_now = time.time()
        shared_cooldowns = self._shared_cooldowns()
        earliest: float | None = None
        for runtime in self._runtimes:
            provider = runtime.provider
            if provider.tier is not tier or not provider.enabled:
                continue
            if provider.name in self._terminal_death_providers:
                continue
            if not self._recovery_lane_matches(provider, model, allow_model_substitution):
                continue
            if runtime.health is HealthState.DISABLED:
                self._release_auth_quarantine(runtime)
                if runtime.health is HealthState.DISABLED:
                    continue
            wait_s = self._runtime_recovery_wait(runtime, now, wall_now, shared_cooldowns)
            earliest = wait_s if earliest is None else min(earliest, wait_s)
        return earliest

    def _recovery_lane_matches(
        self, provider: ProviderConfig, model: str | None, allow_model_substitution: bool
    ) -> bool:
        """Whether ``provider`` could serve this call once it recovers."""
        lease = self._provider_lease
        if lease is not None:
            if provider.name != lease.provider or (
                provider.model != lease.model and provider.name != self._pinned_provider
            ):
                return False
        elif self._fallback_origin is not None and provider.name == self._fallback_origin:
            return False
        elif self._pinned_provider is not None and (
            self._strict_pin or self._pinned_provider_is_waiting()
        ):
            if provider.name != self._pinned_provider:
                return False
        if isinstance(model, str) and model:
            matches_exact = provider.model == model or (
                self._pinned_provider is not None and provider.name == self._pinned_provider
            )
            matches_sub = (
                not self._strict_pin
                and allow_model_substitution
                and provider.allow_model_substitution
            )
            if not matches_exact and not matches_sub:
                return False
        return True

    def _runtime_recovery_wait(
        self,
        runtime: _ProviderRuntime,
        now: float,
        wall_now: float,
        shared_cooldowns: Mapping[str, ProviderCooldown],
    ) -> float:
        """Seconds until every gate on one provider (breaker, cooldowns, bucket) clears."""
        name = runtime.provider.name
        wait_s = 0.0
        if runtime.health is HealthState.OPEN and runtime.open_until > now:
            wait_s = max(wait_s, runtime.open_until - now)
        if runtime.health is HealthState.COOLDOWN and runtime.cooldown_until > now:
            wait_s = max(wait_s, runtime.cooldown_until - now)
        persisted_until = self._persisted_retry_until(name)
        if persisted_until is not None and persisted_until > wall_now:
            wait_s = max(wait_s, persisted_until - wall_now)
        shared_entry = shared_cooldowns.get(name)
        if shared_entry is not None and shared_entry.cooldown_until > wall_now:
            wait_s = max(wait_s, shared_entry.cooldown_until - wall_now)
        if not runtime.bucket.has_token():
            wait_s = max(wait_s, runtime.bucket.seconds_until_token())
        if runtime.health in (HealthState.HALF_OPEN, HealthState.COOLDOWN) and (
            runtime.probe_in_flight
        ):
            wait_s = max(wait_s, 0.05) if wait_s == 0.0 else min(wait_s, 0.05)
        return wait_s

    def _wake_tier_waiters(self, tier: ProviderTier) -> None:
        """Notify any paused dispatch in *tier* that provider state changed."""
        try:
            state = self._pauses[self._tier_index(tier)].current()
        except RuntimeError:
            return
        if state.waiters > 0:
            state.event.set()

    async def _await_candidates(
        self,
        tier: ProviderTier,
        model: str | None,
        deadline: float,
        *,
        allow_model_substitution: bool = False,
        request: Any | None = None,
        admission_deadline: float | None = None,
    ) -> list[ProviderConfig]:
        """Return candidates, pausing on exhaustion (D8f) until a provider
        recovers or the pause window / deadline is spent."""
        paused_total = 0.0
        while True:
            now = time.monotonic()
            self._ensure_admission(admission_deadline)
            if now >= deadline:
                return []
            candidates = self._candidates(
                tier,
                model,
                allow_model_substitution=allow_model_substitution,
                request=request,
            )
            if candidates:
                return candidates
            if paused_total >= self._pause_timeout_s:
                return []
            admission_end = (
                deadline if admission_deadline is None else min(deadline, admission_deadline)
            )
            max_wait = min(self._pause_timeout_s - paused_total, admission_end - now)
            paused_total += await self._pause_for(
                tier,
                max_wait,
                ready=lambda: bool(
                    self._candidates(
                        tier,
                        model,
                        allow_model_substitution=allow_model_substitution,
                        request=request,
                    )
                ),
                next_delay=lambda: self._next_recovery_delay(
                    tier,
                    model,
                    allow_model_substitution=allow_model_substitution,
                    request=request,
                ),
            )

    def _is_available(self, name: str) -> bool:
        """True when a provider could serve a dispatch right now."""
        runtime = self._runtime(name)
        provider = runtime.provider
        now = time.monotonic()
        if not provider.enabled:
            return False
        if self._persisted_retry_blocked(name):
            return False
        shared_until = self._shared_cooldown_until(name)
        if shared_until is not None and shared_until > time.time():
            return False
        if runtime.health is HealthState.DISABLED:
            self._release_auth_quarantine(runtime)
            if runtime.health is HealthState.DISABLED:
                return False
        if runtime.health is HealthState.OPEN and runtime.open_until > now:
            return False
        if runtime.health is HealthState.COOLDOWN and runtime.cooldown_until > now:
            return False
        if runtime.health in (HealthState.HALF_OPEN, HealthState.COOLDOWN):
            if runtime.probe_in_flight:
                return False
        return runtime.bucket.has_token()

    # -- pause / recovery monitor (D8f) -------------------------------------- #

    @staticmethod
    def _tier_index(tier: ProviderTier) -> int:
        return list(ProviderTier).index(tier)

    async def _pause_for(
        self,
        tier: ProviderTier,
        max_wait: float,
        *,
        ready: Callable[[], bool] | None = None,
        next_delay: Callable[[], float | None] | None = None,
    ) -> float:
        """Block up to ``max_wait`` for a matching provider candidate to recover.

        When ``ready`` is supplied, checks the exact candidate predicate and
        sleeps until the earliest matching provider's recovery time (never
        busy-spinning when an unrelated sibling in the same tier is healthy).
        """
        start = time.monotonic()
        if max_wait <= 0:
            return 0.0
        state = self._pauses[self._tier_index(tier)].current()
        state.waiters += 1
        try:
            if ready is None:
                if state.monitor is None or state.monitor.done():
                    state.monitor = asyncio.create_task(self._recovery_monitor(tier))
                try:
                    state.event.clear()
                    await asyncio.wait_for(state.event.wait(), timeout=max_wait)
                except TimeoutError:
                    pass
            else:
                pause_deadline = start + max_wait
                while True:
                    if ready():
                        break
                    remaining = pause_deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    hint = next_delay() if next_delay is not None else 0.05
                    if hint is None:
                        sleep_s = min(remaining, 0.05)
                    elif hint <= 0:
                        sleep_s = min(remaining, 0.01)
                    else:
                        sleep_s = min(remaining, hint)
                    state.event.clear()
                    try:
                        await asyncio.wait_for(state.event.wait(), timeout=sleep_s)
                    except TimeoutError:
                        pass
        finally:
            state.waiters -= 1
            if state.waiters == 0:
                state.event.clear()
                monitor = state.monitor
                if monitor is not None and not monitor.done():
                    monitor.cancel()
                state.monitor = None
        return time.monotonic() - start

    async def _recovery_monitor(self, tier: ProviderTier) -> None:
        """Wake the paused dispatch of ``tier`` when any matching provider recovers."""
        while True:
            state = self._pauses[self._tier_index(tier)].current()
            if state.waiters == 0:
                return
            hint = self._next_recovery_delay(tier)
            if hint is not None and hint <= 0:
                state.event.set()
                return
            sleep_s = 0.05 if hint is None else max(0.01, min(hint, 0.05))
            await asyncio.sleep(sleep_s)

    # -- provider attempt ---------------------------------------------------- #

    @staticmethod
    async def _reconcile_quota(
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
            try:
                await asyncio.shield(reconcile_task)
            except BaseException as exc:
                # Accounting failure is more important than reporting a clean
                # cancellation with an unreconciled shared reservation.
                raise exc
            raise

    @staticmethod
    def _budget_timeout(
        provider: ProviderConfig, cause: BaseException | None = None
    ) -> ProviderError:
        return ProviderError(
            provider.name,
            ProviderOutcome.TIMEOUT,
            "call budget exhausted",
            cause,
            budget_exhausted=True,
        )

    async def _attempt(
        self,
        provider: ProviderConfig,
        prompt: dict[str, Any],
        *,
        deadline: float | None = None,
        admission_deadline: float | None = None,
        on_delta: Callable[[str, str], None] | None = None,
        on_status: Callable[[Mapping[str, Any]], None] | None = None,
    ) -> CallResult:
        self._ensure_admission(admission_deadline)
        ledger = self._quota_ledger
        if ledger is None or not provider.quota_windows:
            return await self._quota_wrapped_attempt(
                provider,
                prompt,
                deadline=deadline,
                admission_deadline=admission_deadline,
                on_delta=on_delta,
                on_status=on_status,
            )
        estimated_tokens = _estimated_prompt_tokens(prompt)
        reservation = await self._reserve_quota(
            ledger, provider, estimated_tokens, deadline, admission_deadline
        )
        try:
            result = await self._quota_wrapped_attempt(
                provider,
                prompt,
                deadline=deadline,
                admission_deadline=admission_deadline,
                on_delta=on_delta,
                on_status=on_status,
            )
        except BaseException:
            await self._reconcile_quota(
                ledger, reservation, provider.quota_windows, 0, actual_requests=0
            )
            raise
        return await self._settle_quota(
            ledger, reservation, provider, result, estimated_tokens, deadline
        )

    async def _reserve_quota(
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
                await self._reconcile_quota(
                    ledger, reservation, provider.quota_windows, 0, actual_requests=0
                )
            raise
        except QuotaLedgerBusyError as exc:
            exhausted = deadline is not None and self._remaining(deadline) <= 0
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
        if deadline is not None and self._remaining(deadline) <= 0:
            await self._reconcile_quota(
                ledger, reservation, provider.quota_windows, 0, actual_requests=0
            )
            raise self._budget_timeout(provider)
        try:
            self._ensure_admission(admission_deadline)
        except CallAdmissionDeadlineExceeded:
            await self._reconcile_quota(
                ledger, reservation, provider.quota_windows, 0, actual_requests=0
            )
            raise
        return reservation

    async def _settle_quota(
        self,
        ledger: QuotaLedger,
        reservation: Any,
        provider: ProviderConfig,
        result: CallResult,
        estimated_tokens: int,
        deadline: float | None,
    ) -> CallResult:
        """Reconcile a served attempt's reservation and attach quota snapshots."""
        await self._reconcile_quota(
            ledger,
            reservation,
            provider.quota_windows,
            _quota_tokens_used(result.usage, estimated_tokens),
        )
        # Reconciliation is correctness-critical and may finish after the
        # logical budget, but a late cleanup cannot turn an expired call
        # into success. Snapshot projection is observability-only.
        if deadline is not None and self._remaining(deadline) <= 0:
            raise self._budget_timeout(provider)
        try:
            snapshots = await asyncio.to_thread(ledger.snapshots, provider.name, deadline=deadline)
        except QuotaLedgerBusyError:
            snapshots = ()
        if deadline is not None and self._remaining(deadline) <= 0:
            raise self._budget_timeout(provider)
        return replace(
            result,
            quota_windows=tuple(quota_snapshot_json(snapshot) for snapshot in snapshots),
        )

    async def _record_shared_cooldown(
        self,
        provider_name: str,
        *,
        delay_s: float,
        reason: str,
        reset_at: float | None = None,
    ) -> None:
        """Publish an active cooldown/quota reset to the shared SQLite WAL ledger."""
        ledger = self._quota_ledger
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

    async def _clear_shared_cooldown(self, provider_name: str, *, as_of: float) -> None:
        """Clear a shared cooldown older than a confirmed recovery attempt."""
        ledger = self._quota_ledger
        if ledger is None:
            return
        try:
            await asyncio.to_thread(ledger.clear_cooldown, provider_name, as_of=as_of)
        except QuotaLedgerError:
            pass

    async def _refresh_codex_credential(self, provider_name: str) -> bool:
        """Attempt one bounded OAuth refresh after a mid-session HTTP 401."""
        refresher = self._credential_refresh
        current = self._credential_source
        if refresher is None or current is None or not current.access_token:
            return False
        rejected = current.access_token
        try:
            if inspect.iscoroutinefunction(refresher):
                refreshed = await refresher(provider_name, rejected)
            else:
                outcome = await asyncio.to_thread(refresher, provider_name, rejected)
                refreshed = await outcome if inspect.isawaitable(outcome) else outcome
        except Exception:
            return False
        if (
            not isinstance(refreshed, CredentialSource)
            or not refreshed.access_token
            or refreshed.access_token == rejected
        ):
            return False
        self._credential_source = refreshed
        if self._summary_parent is not None:
            self._summary_parent.adopt_refreshed_credential(refreshed)
        runtime = self._runtime(provider_name)
        self._release_auth_quarantine(runtime)
        return True

    async def _quota_wrapped_attempt(
        self,
        provider: ProviderConfig,
        prompt: dict[str, Any],
        *,
        deadline: float | None = None,
        admission_deadline: float | None = None,
        on_delta: Callable[[str, str], None] | None = None,
        on_status: Callable[[Mapping[str, Any]], None] | None = None,
    ) -> CallResult:
        """One provider attempt: the full retry sequence, then health bookkeeping.

        Locks only admission (probe guard + token bucket) and health state
        transitions; HTTP I/O and retry sleeps run outside ``runtime.lock`` so
        concurrent callers sharing a router are never serialized behind one
        in-flight stream or backoff sleep.
        """
        runtime = self._runtime(provider.name)
        owns_probe = await self._admit_provider_attempt(runtime, provider, admission_deadline)
        state = _AttemptState(
            started_wall=time.time(),
            warm_lease_active=(
                self._provider_lease is not None
                and self._provider_lease.provider == provider.name
            ),
            deadline=deadline,
            admission_deadline=admission_deadline,
            on_status=on_status,
        )
        try:
            while True:
                self._ensure_admission(admission_deadline)
                remaining = self._remaining(deadline)
                if remaining is not None and remaining <= 0:
                    await self._raise_budget_exhausted(provider, runtime, state)
                try:
                    result = await self._post_attempt(provider, prompt, state, remaining, on_delta)
                except ProviderError as exc:
                    step = await self._attempt_failed(provider, runtime, state, exc)
                    if step is _RetryStep.STOP:
                        break
                    continue
                async with runtime.lock.get():
                    request_rate_status = self._record_success(provider)
                await self._clear_shared_cooldown(provider.name, as_of=state.started_wall)
                return replace(result, request_rate_status=request_rate_status)
            await self._raise_attempt_failure(provider, runtime, state)
        except asyncio.CancelledError:
            last_exc = state.last_exc
            if last_exc is not None and last_exc.outcome in (
                ProviderOutcome.RATE_LIMITED,
                ProviderOutcome.QUOTA,
            ):
                self._record_failure(
                    provider,
                    retry_after_s=state.last_retry_after,
                    outcome=last_exc.outcome,
                    fallback_delay_s=state.prev_backoff_delay,
                )
            raise
        finally:
            if owns_probe:
                runtime.probe_in_flight = False
                self._wake_tier_waiters(provider.tier)

    async def _admit_provider_attempt(
        self,
        runtime: _ProviderRuntime,
        provider: ProviderConfig,
        admission_deadline: float | None,
    ) -> bool:
        """Take the probe guard and one bucket token; returns whether this call probes."""
        async with runtime.lock.get():
            self._ensure_admission(admission_deadline)
            probing = runtime.health in (HealthState.HALF_OPEN, HealthState.COOLDOWN)
            if probing and runtime.probe_in_flight:
                raise ProviderError(
                    provider.name,
                    ProviderOutcome.ERROR,
                    "probe already in flight",
                    probe_already_in_flight=True,
                )
            if not runtime.bucket.try_take():
                raise ProviderError(
                    provider.name,
                    ProviderOutcome.RATE_LIMITED,
                    "token bucket empty",
                    retry_after_s=60.0 / provider.rpm,
                )
            if probing:
                runtime.probe_in_flight = True
            return probing

    async def _raise_budget_exhausted(
        self, provider: ProviderConfig, runtime: _ProviderRuntime, state: _AttemptState
    ) -> NoReturn:
        """Surface the last failure (or a bare timeout) once the call budget is spent."""
        last_exc = state.last_exc
        if last_exc is None:
            raise ProviderError(
                provider.name,
                ProviderOutcome.TIMEOUT,
                "call budget exhausted",
                budget_exhausted=True,
            )
        if last_exc.outcome in _COOLDOWN_EXEMPT_OUTCOMES:
            request_rate_status = self.status(provider.name).value
        else:
            async with runtime.lock.get():
                request_rate_status = self._record_failure(
                    provider,
                    retry_after_s=state.last_retry_after,
                    outcome=last_exc.outcome,
                    fallback_delay_s=state.prev_backoff_delay,
                )
        raise ProviderError(
            provider.name,
            last_exc.outcome,
            "call budget exhausted",
            last_exc.cause,
            budget_exhausted=True,
            retry_after_s=self._failure_retry_after(provider, state.last_retry_after)
            if last_exc.outcome in (ProviderOutcome.RATE_LIMITED, ProviderOutcome.QUOTA)
            else state.last_retry_after,
            request_rate_status=request_rate_status,
            account_quota_owner=state.last_quota_owner,
            http_status=last_exc.http_status,
        ) from last_exc

    async def _post_attempt(
        self,
        provider: ProviderConfig,
        prompt: dict[str, Any],
        state: _AttemptState,
        remaining: float | None,
        on_delta: Callable[[str, str], None] | None,
    ) -> CallResult:
        """Send one wire request under the reasoning-adjusted timeout."""
        timeout_s = attempt_budget(provider.timeout_s, provider)
        if self._summary_parent is not None:
            timeout_s = max(timeout_s, 120.0)
        if remaining is not None:
            timeout_s = min(timeout_s, remaining)
        notify_observer(
            state.on_status,
            {
                "kind": "provider_attempt",
                "provider": provider.name,
                "model": provider.model,
            },
        )
        raw = await self._post_with_deadline(
            provider,
            prompt,
            timeout_s=timeout_s,
            deadline=state.deadline,
            idle_timeout_s=timeout_s,
            on_delta=on_delta,
        )
        return raw.to_result(
            provider,
            prompt,
            retry_after_s=state.last_retry_after,
            account_quota_owner=state.last_quota_owner,
        )

    async def _attempt_failed(
        self,
        provider: ProviderConfig,
        runtime: _ProviderRuntime,
        state: _AttemptState,
        exc: ProviderError,
    ) -> _RetryStep:
        """Decide whether one failed request is retried on the same provider."""
        state.last_exc = exc
        admission_deadline = state.admission_deadline
        if admission_deadline is not None and time.monotonic() >= admission_deadline:
            return _RetryStep.STOP
        if exc.retry_after_s is not None:
            state.last_retry_after = exc.retry_after_s
        if exc.account_quota_owner is not None:
            state.last_quota_owner = exc.account_quota_owner

        # Attempt one bounded OAuth token refresh on mid-session 401
        # before disabling/quarantining Codex.
        if (
            exc.outcome is ProviderOutcome.AUTH_ERROR
            and exc.http_status == 401
            and provider.auth is AuthMode.CODEX_CHATGPT
            and self._credential_refresh is not None
            and not state.auth_refreshed
        ):
            state.auth_refreshed = True
            if await self._refresh_codex_credential(provider.name):
                return _RetryStep.RETRY

        if exc.outcome in _REQUEST_LEVEL_OUTCOMES:
            return _RetryStep.STOP
        if exc.outcome in (ProviderOutcome.AUTH_ERROR, ProviderOutcome.CONFIG_ERROR):
            async with runtime.lock.get():
                self._record_disable(
                    provider,
                    auth_quarantine=exc.outcome is ProviderOutcome.AUTH_ERROR,
                )
            return _RetryStep.STOP
        if exc.outcome is ProviderOutcome.QUOTA:
            # Exhausted quota/billing must never sleep inline in the
            # retry loop: publish reset to SQLite WAL and exit so soft
            # leases fail over immediately or strict pins report reset.
            await self._record_shared_cooldown(
                provider.name,
                delay_s=max(
                    provider.cooldown_s,
                    exc.retry_after_s if exc.retry_after_s is not None else 0.0,
                ),
                reason=exc.outcome.value,
                reset_at=_reset_at(exc.retry_after_s),
            )
            return _RetryStep.STOP
        if exc.outcome is ProviderOutcome.TIMEOUT:
            return await self._timeout_failed(provider, runtime, state, exc)
        return await self._transient_failed(provider, runtime, state, exc)

    async def _timeout_failed(
        self,
        provider: ProviderConfig,
        runtime: _ProviderRuntime,
        state: _AttemptState,
        exc: ProviderError,
    ) -> _RetryStep:
        """Preserve a warm KV-cache lease across a single transient timeout.

        One bounded retry when budget allows; cold calls or a second timeout
        fail through immediately.
        """
        if not state.warm_lease_active or exc.budget_exhausted or state.timeout_retries >= 1:
            return _RetryStep.STOP
        state.timeout_retries += 1
        delay = self._retry_delay(0, prev_delay=state.prev_backoff_delay)
        state.prev_backoff_delay = delay
        return await self._backoff(provider, runtime, state, exc, delay)

    async def _transient_failed(
        self,
        provider: ProviderConfig,
        runtime: _ProviderRuntime,
        state: _AttemptState,
        exc: ProviderError,
    ) -> _RetryStep:
        """Back off after RATE_LIMITED / 5xx / overload / disconnect.

        The delay is decoupled from ``provider.cooldown_s``.
        """
        if exc.retry_after_s is not None:
            delay = self._jittered_retry_after(exc.retry_after_s)
        else:
            delay = self._retry_delay(state.attempt_no, prev_delay=state.prev_backoff_delay)
            state.prev_backoff_delay = delay
        if exc.outcome is ProviderOutcome.RATE_LIMITED or exc.http_status in (503, 529):
            await self._publish_transient_backoff(provider, exc, delay)
        if state.attempt_no >= provider.max_retries:
            return _RetryStep.STOP
        step = await self._backoff(provider, runtime, state, exc, delay)
        if step is _RetryStep.RETRY:
            state.attempt_no += 1
        return step

    async def _publish_transient_backoff(
        self, provider: ProviderConfig, exc: ProviderError, delay: float
    ) -> None:
        """Publish transient 429 / 503 / 529 backoff to the shared SQLite WAL.

        Published immediately so concurrent workers coordinate instead of
        stampeding while this worker backs off.
        """
        if exc.retry_after_s is not None and exc.retry_after_s > 0:
            shared_delay = exc.retry_after_s
        elif provider.cooldown_s > 0:
            shared_delay = min(provider.cooldown_s, delay)
        else:
            shared_delay = 0.0
        if shared_delay > 0:
            await self._record_shared_cooldown(
                provider.name,
                delay_s=shared_delay,
                reason=exc.outcome.value,
                reset_at=_reset_at(exc.retry_after_s),
            )

    async def _backoff(
        self,
        provider: ProviderConfig,
        runtime: _ProviderRuntime,
        state: _AttemptState,
        exc: ProviderError,
        delay: float,
    ) -> _RetryStep:
        """Sleep one retry delay, never past the admission or call deadline."""
        admission_deadline = state.admission_deadline
        if admission_deadline is not None and (admission_deadline - time.monotonic()) <= delay:
            async with runtime.lock.get():
                self._record_failure(
                    provider,
                    retry_after_s=state.last_retry_after,
                    outcome=exc.outcome,
                    fallback_delay_s=state.prev_backoff_delay,
                )
            raise CallAdmissionDeadlineExceeded("provider admission deadline exceeded") from exc
        remaining = self._remaining(state.deadline)
        if remaining is not None and remaining <= delay:
            exc.budget_exhausted = True
            return _RetryStep.STOP
        notify_observer(
            state.on_status,
            {
                "kind": "provider_backoff",
                "provider": provider.name,
                "model": provider.model,
                "outcome": exc.outcome.value,
                "retry_after_s": delay,
            },
        )
        await asyncio.sleep(delay)
        self._ensure_admission(admission_deadline)
        return _RetryStep.RETRY

    async def _raise_attempt_failure(
        self, provider: ProviderConfig, runtime: _ProviderRuntime, state: _AttemptState
    ) -> NoReturn:
        """Record the terminal failure of one attempt sequence and re-raise it."""
        last_exc = state.last_exc
        assert last_exc is not None
        if last_exc.outcome in _COOLDOWN_EXEMPT_OUTCOMES:
            request_rate_status = self.status(provider.name).value
            raise ProviderError(
                provider.name,
                last_exc.outcome,
                last_exc.message,
                last_exc.cause,
                budget_exhausted=last_exc.budget_exhausted,
                retry_after_s=last_exc.retry_after_s,
                request_rate_status=request_rate_status,
                account_quota_owner=last_exc.account_quota_owner,
                http_status=last_exc.http_status,
            ) from last_exc
        async with runtime.lock.get():
            request_rate_status = self._record_failure(
                provider,
                retry_after_s=last_exc.retry_after_s,
                outcome=last_exc.outcome,
                fallback_delay_s=state.prev_backoff_delay,
            )
        if last_exc.outcome in (
            ProviderOutcome.RATE_LIMITED,
            ProviderOutcome.QUOTA,
        ) or last_exc.http_status in (503, 529):
            effective_cd = self._failure_retry_after(provider, last_exc.retry_after_s)
            if effective_cd > 0:
                await self._record_shared_cooldown(
                    provider.name,
                    delay_s=effective_cd,
                    reason=last_exc.outcome.value,
                    reset_at=_reset_at(last_exc.retry_after_s),
                )
        raise ProviderError(
            provider.name,
            last_exc.outcome,
            last_exc.message,
            last_exc.cause,
            budget_exhausted=last_exc.budget_exhausted,
            retry_after_s=self._failure_retry_after(provider, last_exc.retry_after_s)
            if last_exc.outcome in (ProviderOutcome.RATE_LIMITED, ProviderOutcome.QUOTA)
            else last_exc.retry_after_s,
            request_rate_status=request_rate_status,
            account_quota_owner=last_exc.account_quota_owner,
            http_status=last_exc.http_status,
        ) from last_exc

    def _retry_delay(self, attempt_no: int, *, prev_delay: float | None = None) -> float:
        # Decorrelated jitter decoupled from provider.cooldown_s: starts at
        # retry_base_delay_s (~1.0s) and caps at DEFAULT_RETRY_MAX_DELAY_S (20s).
        base = max(0.0, float(self._retry_base_delay_s))
        if base == 0.0:
            return 0.0
        cap = max(base, DEFAULT_RETRY_MAX_DELAY_S)
        if prev_delay is None:
            upper = min(cap, base * (2.0 ** (attempt_no + 1)))
        else:
            upper = min(cap, max(base, prev_delay) * 3.0)
        return random.uniform(base, max(base, upper))

    @staticmethod
    def _jittered_retry_after(retry_after_s: float) -> float:
        """Honor server Retry-After with positive jitter to break thundering herds."""
        delay = max(0.0, float(retry_after_s))
        if delay == 0.0:
            return 0.0
        return delay + random.uniform(0.0, min(1.0, 0.2 * delay))

    def _failure_retry_after(self, provider: ProviderConfig, reset: float | None) -> float:
        """Export the effective local cooldown, including failures without a server hint."""
        runtime = self._runtime(provider.name)
        return max(
            reset or 0.0,
            runtime.cooldown_until - time.monotonic(),
            runtime.open_until - time.monotonic(),
        )

    @staticmethod
    def _remaining(deadline: float | None) -> float | None:
        """Seconds left before ``deadline`` (None when unbounded)."""
        if deadline is None:
            return None
        return deadline - time.monotonic()

    @staticmethod
    def _ensure_admission(admission_deadline: float | None) -> None:
        if admission_deadline is not None and time.monotonic() >= admission_deadline:
            raise CallAdmissionDeadlineExceeded("provider admission deadline exceeded")

    async def _post(
        self,
        provider: ProviderConfig,
        prompt: dict[str, Any],
        *,
        timeout_s: float,
        on_delta: Callable[[str, str], None] | None = None,
    ) -> RawResponse:
        if on_delta is None:
            return await asyncio.to_thread(self._post_sync, provider, prompt, timeout_s)
        return await asyncio.to_thread(self._post_sync, provider, prompt, timeout_s, on_delta)

    @staticmethod
    def _consume_post_task(task: asyncio.Task[Any]) -> None:
        """Retrieve a timed-out worker task's eventual exception.

        ``asyncio.to_thread`` cannot interrupt a blocking urllib call. The
        router must still return at its wall deadline, so the timed-out task is
        allowed to finish in the executor and its result is consumed here.
        """
        if task.cancelled():
            return
        try:
            task.exception()
        except BaseException:
            # Retrieving the exception is best-effort cleanup only.
            pass

    async def _post_with_deadline(
        self,
        provider: ProviderConfig,
        prompt: dict[str, Any],
        *,
        timeout_s: float,
        deadline: float | None,
        idle_timeout_s: float | None = None,
        on_delta: Callable[[str, str], None] | None = None,
    ) -> RawResponse:
        """Run one threaded HTTP operation under idle and hard wall deadlines.

        ``idle_timeout_s`` bounds silence (connect, first-byte reasoning, or a
        stalled mid-stream socket) and extends whenever streaming chunks or
        deltas arrive. ``deadline`` remains the hard total call ceiling.
        """
        if deadline is None and idle_timeout_s is None:
            return await self._post(provider, prompt, timeout_s=timeout_s, on_delta=on_delta)
        if deadline is not None:
            remaining = self._remaining(deadline)
            if remaining is None or remaining <= 0:
                raise self._budget_timeout(provider)
        activity = _StreamActivity()
        post_task = self._start_post_task(provider, prompt, timeout_s, on_delta, activity)
        while True:
            now = time.monotonic()
            wait_until = deadline
            if idle_timeout_s is not None:
                idle_deadline = activity.last + idle_timeout_s
                wait_until = idle_deadline if wait_until is None else min(wait_until, idle_deadline)
            assert wait_until is not None
            wait_s = wait_until - now
            if wait_s <= 0:
                post_task.add_done_callback(self._consume_post_task)
                if deadline is not None and now >= deadline:
                    raise self._budget_timeout(provider)
                raise ProviderError(
                    provider.name,
                    ProviderOutcome.TIMEOUT,
                    f"timeout after {idle_timeout_s}s",
                )
            try:
                # Shield the task so wait_for returns at the deadline even though
                # cancellation cannot stop the underlying executor thread.
                result = await asyncio.wait_for(asyncio.shield(post_task), timeout=wait_s)
                break
            except asyncio.CancelledError:
                # The blocking transport may outlive its logical asyncio caller.
                # Consume any late failure so cancellation never leaves an
                # unobserved task exception; the subprocess remains the hard kill
                # boundary for the underlying thread/socket.
                post_task.add_done_callback(self._consume_post_task)
                raise
            except TimeoutError as exc:
                now = time.monotonic()
                if deadline is not None and now >= deadline:
                    post_task.add_done_callback(self._consume_post_task)
                    raise self._budget_timeout(provider, exc) from exc
                if idle_timeout_s is not None and now >= activity.last + idle_timeout_s:
                    post_task.add_done_callback(self._consume_post_task)
                    raise ProviderError(
                        provider.name,
                        ProviderOutcome.TIMEOUT,
                        f"timeout after {idle_timeout_s}s",
                        exc,
                    ) from exc
        remaining = self._remaining(deadline)
        if remaining is not None and remaining <= 0:
            raise self._budget_timeout(provider)
        return result

    def _start_post_task(
        self,
        provider: ProviderConfig,
        prompt: dict[str, Any],
        timeout_s: float,
        on_delta: Callable[[str, str], None] | None,
        activity: _StreamActivity,
    ) -> asyncio.Task[RawResponse]:
        """Start the threaded post with stream activity wired to ``activity``."""
        wrapped_on_delta: Callable[[str, str], None] | None
        if on_delta is None:
            wrapped_on_delta = None
        else:

            def wrapped_on_delta(phase: str, fragment: str) -> None:
                activity.touch()
                on_delta(phase, fragment)

        token = STREAM_ACTIVITY_TOUCH.set(activity.touch)
        try:
            return asyncio.create_task(
                self._post(provider, prompt, timeout_s=timeout_s, on_delta=wrapped_on_delta)
            )
        finally:
            STREAM_ACTIVITY_TOUCH.reset(token)

    def _post_sync(
        self,
        provider: ProviderConfig,
        prompt: dict[str, Any],
        timeout_s: float,
        on_delta: Callable[[str, str], None] | None = None,
    ) -> RawResponse:
        transport = self._transports[provider.protocol]
        if on_delta is None:
            return transport.post_sync(self, provider, prompt, timeout_s)
        return transport.post_sync(self, provider, prompt, timeout_s, on_delta)

    def classify_http(
        self,
        provider: ProviderConfig,
        status: int,
        message: str,
        *,
        cause: BaseException | None = None,
        retry_after_s: float | None = None,
        account_quota_owner: str | None = None,
    ) -> ProviderError:
        """Classify an HTTP error response using this router's protocol transport."""
        return classify_http(
            provider,
            status,
            message,
            transport_outcome=self._transports[provider.protocol].classify_error(status, message),
            cause=cause,
            retry_after_s=retry_after_s,
            account_quota_owner=account_quota_owner,
        )

    _classify_http = classify_http

    # -- health bookkeeping -------------------------------------------------- #

    def _record_success(self, provider: ProviderConfig) -> str:
        """Record one success; returns the provider's request-rate status."""
        runtime = self._runtime(provider.name)
        runtime.outcomes.append(True)
        runtime.auth_quarantine_fingerprint = None
        if runtime.health in (HealthState.UNKNOWN, HealthState.COOLDOWN, HealthState.HALF_OPEN):
            runtime.health = HealthState.HEALTHY
        self._wake_tier_waiters(provider.tier)
        return self.status(provider.name).value

    def _record_failure(
        self,
        provider: ProviderConfig,
        *,
        retry_after_s: float | None = None,
        outcome: ProviderOutcome | None = None,
        fallback_delay_s: float | None = None,
    ) -> str:
        """Record one failure; returns the provider's request-rate status."""
        runtime = self._runtime(provider.name)
        runtime.outcomes.append(False)
        now = time.monotonic()
        has_retry_after = (
            retry_after_s is not None and math.isfinite(retry_after_s) and retry_after_s >= 0
        )
        if outcome is ProviderOutcome.RATE_LIMITED:
            if has_retry_after:
                # Transient rate limits honor the server's actual Retry-After
                # instead of inflating a 2s burst into a 60s cooldown.
                cooldown_s = float(retry_after_s)
            else:
                short_base = max(
                    fallback_delay_s or 0.0,
                    self._retry_base_delay_s * 2.0,
                    60.0 / provider.rpm,
                )
                cooldown_s = min(provider.cooldown_s, short_base)
        elif outcome is ProviderOutcome.QUOTA:
            cooldown_s = max(
                provider.cooldown_s,
                float(retry_after_s) if has_retry_after else 0.0,
            )
        elif outcome is ProviderOutcome.ERROR and has_retry_after:
            # Server Retry-After on 503/529 governs cooldown directly.
            cooldown_s = float(retry_after_s)
        else:
            cooldown_s = provider.cooldown_s
            if has_retry_after:
                cooldown_s = max(cooldown_s, float(retry_after_s))
        if runtime.health in (HealthState.UNKNOWN, HealthState.HEALTHY):
            runtime.health = HealthState.COOLDOWN
            runtime.cooldown_until = now + cooldown_s
        elif runtime.health in (HealthState.COOLDOWN, HealthState.HALF_OPEN):
            # PRIMARY OPEN trip: a failed probe. A provider in COOLDOWN is only
            # ever dispatched as one probe once its cooldown elapsed; HALF_OPEN
            # is itself a probe state. A failure here means persistence -> OPEN.
            runtime.health = HealthState.OPEN
            runtime.open_until = now + cooldown_s * self._open_backoff_base
        # SECONDARY safety net (cascade-design §2.3): the sliding-window failure
        # rate can escalate COOLDOWN -> OPEN before the probe fires. It is almost
        # unreachable in practice — a full window of failures implies probes that
        # already tripped OPEN via the branch above — but it bounds the case
        # where probes never get admitted.
        if (
            runtime.health is HealthState.COOLDOWN
            and len(runtime.outcomes) == runtime.outcomes.maxlen
            and sum(not ok for ok in runtime.outcomes) / len(runtime.outcomes)
            >= self._breaker_threshold
        ):
            runtime.health = HealthState.OPEN
            runtime.open_until = now + cooldown_s * self._open_backoff_base
        if has_retry_after:
            if self._summary_parent is not None:
                self._summary_parent.merge_summary_retry_after(
                    provider,
                    float(retry_after_s),
                    runtime,
                )
        return self.status(provider.name).value

    def _record_disable(self, provider: ProviderConfig, *, auth_quarantine: bool = False) -> None:
        runtime = self._runtime(provider.name)
        runtime.health = HealthState.DISABLED
        runtime.auth_quarantine_fingerprint = (
            self._credential_fingerprint(provider) if auth_quarantine else None
        )

    # -- helpers ------------------------------------------------------------- #

    def _credential_fingerprint(self, provider: ProviderConfig) -> str:
        """Return a non-secret identity for the credential currently in use."""
        if provider.protocol is Protocol.CODEX_RESPONSES:
            credential = self._credential_source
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

    def _release_auth_quarantine(self, runtime: _ProviderRuntime) -> None:
        """Re-admit a disabled provider only after its credential changes."""
        fingerprint = runtime.auth_quarantine_fingerprint
        if fingerprint is None or self._credential_fingerprint(runtime.provider) == fingerprint:
            return
        runtime.auth_quarantine_fingerprint = None
        runtime.health = HealthState.UNKNOWN
        runtime.cooldown_until = 0.0
        runtime.open_until = 0.0
        runtime.probe_in_flight = False

    def _runtime(self, name: str) -> _ProviderRuntime:
        for runtime in self._runtimes:
            if runtime.provider.name == name:
                return runtime
        raise KeyError(f"unknown provider: {name!r}")


# Underscore names predate the layer split; scripts and tests still import them.
_ChatCompletionsTransport = ChatCompletionsTransport
_CodexResponsesTransport = CodexResponsesTransport
_CodexRawResponse = CodexRawResponse
_RawResponse = RawResponse
_ProviderTransport = ProviderTransport
_PROVIDER_TRANSPORTS = PROVIDER_TRANSPORTS
_STREAM_ACTIVITY_TOUCH = STREAM_ACTIVITY_TOUCH
_SanitizedHTTPError = SanitizedHTTPError
_NoRedirectHandler = NoRedirectHandler
_attempt_budget = attempt_budget
_body_retry_after = body_retry_after
_cached_tokens = cached_tokens
_chat_stream_error = chat_stream_error
_chat_stream_payload = chat_stream_payload
_chat_stream_progress = chat_stream_progress
_chat_wire_messages = chat_wire_messages
_chat_wire_tools = chat_wire_tools
_codex_config_400 = codex_config_400
_codex_request_body = codex_request_body
_codex_stream_error = codex_stream_error
_codex_stream_progress = codex_stream_progress
_codex_tools = codex_tools
_codex_usage = codex_usage
_estimate_cost = estimate_cost
_is_opencode_destination = is_opencode_destination
_notify_observer = notify_observer
_notify_provider_error = notify_provider_error
_parse_codex_sse = parse_codex_sse
_parse_rate_limit_headers = parse_rate_limit_headers
_parse_retry_after = parse_retry_after
_provider_cache_hit = provider_cache_hit
_read_provider_response = read_provider_response
_read_provider_sse = read_provider_sse
_redact_error_text = redact_error_text
_sandbox_restriction_detected = sandbox_restriction_detected
_structured_error_outcome = structured_error_outcome
_structured_http_outcome = structured_http_outcome
_tool_call_arguments = tool_call_arguments
_tool_call_name = tool_call_name
_touch_stream_activity = touch_stream_activity
