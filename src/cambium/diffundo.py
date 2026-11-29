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
  unavailable, ``call`` pauses the dispatch on a per-tier ``asyncio.Event``
  until a matching provider's bucket/cooldown/breaker recovers (its earliest
  recovery hint elapses or a success/probe release wakes the tier).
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

Provider health transitions are implemented by ``diffundo_runtime.ProviderRuntime``
and documented there. A content flag is separately surfaced so the caller can
transform context once before allowing normal cascade failover.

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

The router orchestration lives here. Its lower layers are separate modules
imported in one direction only — ``diffundo_types`` (value types, prompt lint),
``diffundo_errors`` (failure classification), ``diffundo_runtime`` (per-provider
health state, token buckets, pause/cooldown/quota coordination, candidate lane
filters) and ``diffundo_wire`` (transports) — and the public names of the
types, errors and wire layers are re-exported from this module.
"""

from __future__ import annotations

import asyncio
import copy
import inspect
import time
import urllib.request
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import replace
from typing import Any, NoReturn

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
from .diffundo_runtime import (
    COOLDOWN_EXEMPT_OUTCOMES,
    REQUEST_LEVEL_OUTCOMES,
    AttemptState,
    CascadeState,
    LanePins,
    ProviderRuntime,
    RetryStep,
    SharedQuota,
    TierPauses,
    budget_timeout,
    credential_fingerprint,
    earliest_recovery,
    effective_call_budget,
    ensure_admission,
    failover_plan,
    failure_cooldown_s,
    find_lane,
    finite_retry_after,
    is_finite_real,
    jittered_retry_after,
    model_lane_filter,
    new_transport_cache_identity,
    order_by_quality,
    pin_lane_filter,
    recovery_lane_matches,
    relaxed_request,
    reset_at,
    retry_delay,
    seconds_left,
    select_lanes,
    summary_call_budget,
    surfaced_error,
    terminal_pin_origin,
    transient_shared_delay,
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
)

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


class _StreamActivity:
    """Monotonic timestamp of the last byte or delta seen on one request."""

    __slots__ = ("last",)

    def __init__(self) -> None:
        self.last = time.monotonic()

    def touch(self) -> None:
        self.last = time.monotonic()


def _summary_provider(provider: ProviderConfig) -> ProviderConfig:
    """The provider configuration an isolated summary router serves.

    A chat-completions summary runs at capped reasoning effort: the copy
    carries its own ``ProviderConfig``, so the parent's configured effort
    is untouched. A codex summary keeps the provider unchanged and lowers
    effort in-band (see ``codex_request_body``), because changing the
    top-level reasoning field would miss the coding session's cached prefix.
    """
    if provider.protocol is Protocol.CHAT_COMPLETIONS:
        return provider.with_reasoning_effort(summary_reasoning_effort(provider.reasoning_effort))
    return provider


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
        self._quota = SharedQuota.open(quota_ledger, self._providers)
        self._runtimes = tuple(
            ProviderRuntime(provider, breaker_window_size) for provider in self._providers
        )
        self._pauses = TierPauses()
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
        self._summary_call_budget_s = summary_call_budget(call_budget_s, summary_call_budget_s)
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
        if admission_deadline is not None and not is_finite_real(admission_deadline):
            raise ValueError("admission_deadline must be a finite monotonic timestamp")
        ensure_admission(admission_deadline)
        effective_call_budget_s = effective_call_budget(
            self._call_budget_s, call_budget_s, max_call_budget_s
        )
        routing_model = None if self._fallback_origin is not None else model
        request = self._routing_request(
            prompt,
            routing_model,
            allow_model_substitution=allow_model_substitution,
            requirements=requirements,
        )
        cascade = CascadeState(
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
            ensure_admission(admission_deadline)
            cascade.fallback_origin = terminal_origin or cascade.fallback_origin
            cascade.fallback_triggered = cascade.fallback_triggered or terminal_origin is not None
            if not candidates:
                raise self._cascade_failed(cascade)
            result, probe_rejected = await self._run_candidates(cascade, candidates)
            if result is not None:
                return result
            if not probe_rejected:
                raise self._cascade_failed(cascade)

    def _cascade_failed(self, cascade: CascadeState) -> AllProvidersFailed:
        return self._all_providers_failed(
            cascade.tried,
            cascade.last_error,
            tier=cascade.tier,
            model=cascade.selection_model,
        )

    async def _run_candidates(
        self, cascade: CascadeState, candidates: Sequence[ProviderConfig]
    ) -> tuple[CallResult | None, bool]:
        """Try candidates in order; returns (result, probe_rejected).

        ``probe_rejected`` reports that a candidate was skipped only because
        another HALF_OPEN probe held it, so the caller should reselect.
        """
        probe_rejected = False
        pending = list(candidates)
        while pending:
            ensure_admission(cascade.admission_deadline)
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
        self, cascade: CascadeState, provider: ProviderConfig, effective_model: str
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
        cascade: CascadeState,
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
        plan = failover_plan(
            provider,
            exc,
            self._lane_pins(),
            breaker_open=self._runtime(provider.name).health is HealthState.OPEN,
            requested_model=cascade.requested_model,
            allow_model_substitution=cascade.allow_model_substitution,
        )
        if exc.is_real_death:
            # Once terminal death moves this semantic branch away
            # from a provider, do not bounce back to it merely
            # because its local cooldown later expires. A fresh
            # router remains the recovery boundary for
            # reconsidering that lane.
            self._terminal_death_providers = self._terminal_death_providers | {provider.name}
        if plan.release_lease:
            self._provider_lease = None
        cascade.tried.append(provider.name)
        cascade.last_error = exc
        if plan.queue_fallback:
            self._extend_pinned_fallback(cascade, provider, pending)
        if (
            exc.budget_exhausted
            and seconds_left(cascade.deadline) <= 0
            and not cascade.fallback_triggered
        ):
            raise self._cascade_failed(cascade) from exc
        return False

    def _extend_pinned_fallback(
        self,
        cascade: CascadeState,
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
        self, cascade: CascadeState, provider: ProviderConfig, result: CallResult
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
            self,
            tuple(
                runtime.summary_copy(_summary_provider(runtime.provider))
                for runtime in self._runtimes
            ),
        )
        return summary

    def _init_as_summary_clone(
        self, parent: Diffundo, runtimes: tuple[ProviderRuntime, ...]
    ) -> None:
        """Reset this shallow copy of ``parent`` into an isolated summary router."""
        self._runtimes = runtimes
        self._pauses = TierPauses()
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
        source_runtime: ProviderRuntime,
    ) -> None:
        """Carry summary Retry-After cooldown without double-escalating parent health."""
        self._runtime(provider.name).merge_retry_after(source_runtime, retry_after_s)

    _merge_summary_retry_after = merge_summary_retry_after

    def adopt_refreshed_credential(self, credential: CredentialSource) -> None:
        """Accept a credential refreshed by this router's summary clone."""
        self._credential_source = credential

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
        return self._lane_pins().effective_model(provider, requested_model)

    def declared_model(self, name: str) -> str:
        """The model id the named provider is configured to serve.

        Trust reference for response validation: a CallResult from this
        router must report exactly this id for its serving provider. This
        — not the caller's pinned model — is what sibling fallback must
        satisfy when providers in one tier declare different models.
        """
        declared = self._lane_pins().declared_model(name)
        return declared if declared is not None else self._runtime(name).provider.model

    def supports_native_tools(self, name: str) -> bool:
        """Return whether the named provider uses native function tool calling."""
        try:
            return bool(self._runtime(name).provider.supports_native_tools)
        except KeyError:
            return False

    def status(self, name: str) -> ProviderStatus:
        """Current selection-filter status for a provider."""
        return self._runtime(name).status(
            self._credential_source, lambda: self._quota.cooldown_active(name)
        )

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
        configured = find_lane(self._providers, owner[0], owner[1], self._pinned_provider)
        return "" if configured is None else self._lane_identity(configured)

    def _lane_identity(self, provider: ProviderConfig) -> str:
        """The transport's current cache/session identity; empty when it has none."""
        if provider.auth is AuthMode.CODEX_CHATGPT:
            return self._codex_session_id
        if is_opencode_destination(provider.base_url):
            return self._opencode_session_id
        return ""

    def _assign_cache_identity(self, provider: ProviderConfig, identity: str) -> bool:
        """Install ``identity`` on the provider's transport; False when it has none."""
        if provider.auth is AuthMode.CODEX_CHATGPT:
            self._codex_session_id = identity
        elif is_opencode_destination(provider.base_url):
            self._opencode_session_id = identity
        else:
            return False
        return True

    def _prepare_transport_cache_identity(self, provider: ProviderConfig) -> None:
        """Own one transport identity per provider/model lane."""
        owner = (provider.name, provider.model)
        if self._cache_identity_owner == owner:
            return
        self._assign_cache_identity(provider, new_transport_cache_identity(provider))
        self._cache_identity_owner = owner

    def rotate_cache_identity(self) -> None:
        """Start a new provider cache/session lineage without changing routing."""

        lease = self._provider_lease
        if lease is None:
            return
        configured = find_lane(self._providers, lease.provider, lease.model, self._pinned_provider)
        if configured is None:
            raise ValueError("provider lease does not match a configured lane")
        identity = new_transport_cache_identity(configured)
        self._assign_cache_identity(configured, identity)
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
        configured = find_lane(
            self._providers, provider, model, self._pinned_provider, enabled_only=True
        )
        if configured is None:
            raise ValueError("provider lease does not match an enabled configured lane")
        if not isinstance(cache_identity, str):
            raise ValueError("provider cache identity must be a string")
        owner = (provider, model)
        if cache_identity:
            if not self._assign_cache_identity(configured, cache_identity):
                raise ValueError("provider does not support a cache identity")
            self._cache_identity_owner = owner
        else:
            self._prepare_transport_cache_identity(configured)
            cache_identity = self._lane_identity(configured)
        if self._pinned_provider is None:
            # A caller that binds after an unassigned first call still makes
            # this incumbent the origin for terminal-death fallback.
            self._pinned_provider = provider
        if provider == self._pinned_provider:
            self._pinned_model_override = model
        self._provider_lease = (
            lease
            if lease is not None
            else ProviderLease(provider, model, root_task_id, cache_identity=cache_identity)
        )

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

    def _lane_pins(self) -> LanePins:
        parent = self._summary_parent
        return LanePins(
            lease=self._provider_lease,
            pinned_provider=self._pinned_provider,
            strict_pin=self._strict_pin,
            fallback_origin=self._fallback_origin,
            terminal_deaths=self._terminal_death_providers,
            pinned_model_override=self._pinned_model_override,
            parent_pinned_provider=None if parent is None else parent.pinned_provider,
            parent_pinned_model_override=None if parent is None else parent.pinned_model_override,
        )

    def _candidates(
        self,
        tier: ProviderTier,
        model: str | None,
        allow_model_substitution: bool = False,
        *,
        request: Any | None = None,
    ) -> list[ProviderConfig]:
        pins = self._lane_pins()
        candidates = pin_lane_filter(
            self._candidates_unleased(tier, model, request=request),
            pins,
            self._pinned_provider_is_waiting,
        )
        return model_lane_filter(
            candidates,
            model,
            tier=tier,
            allow_model_substitution=allow_model_substitution,
            pins=pins,
            providers=self._providers,
        )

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
        if self._quota.cooldown_active(self._pinned_provider):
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

        wall_now = time.time()
        shared_cooldowns = self._quota.active_cooldowns()
        routing_debt = dict(self._debt) if self._debt is not None else None
        override_provider = self._lane_pins().override_provider

        def available(provider: ProviderConfig) -> bool:
            shared = shared_cooldowns.get(provider.name)
            return (
                provider_exclusion_reason(provider, routing_debt) is None
                and not self._persisted_retry_blocked(provider.name)
                and (shared is None or shared.cooldown_until <= wall_now)
            )

        def satisfies(provider: ProviderConfig) -> bool:
            if request is None:
                return True
            effective_request = request
            if provider.name == override_provider and (
                request.lease is None or request.lease.provider == provider.name
            ):
                effective_request = replace(request, model="", lease=None)
            return provider_satisfies_request(provider, effective_request)

        return select_lanes(
            self._runtimes,
            tier,
            model,
            override_provider=override_provider,
            available=available,
            satisfies=satisfies,
            credential=self._credential_source,
            terminal_deaths=self._terminal_death_providers,
            order=self._order_candidates,
        )

    def _order_candidates(self, candidates: list[ProviderConfig]) -> list[ProviderConfig]:
        return order_by_quality(
            candidates,
            debt=dict(self._debt) if self._debt is not None else None,
            incumbent=self._primary_provider,
            rotation_offset=self._rotation,
        )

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
        candidate_request = relaxed_request(request)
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
        from .routing import provider_satisfies_request

        return terminal_pin_origin(
            self._providers,
            tier,
            model,
            self._lane_pins(),
            lambda provider: request is None or provider_satisfies_request(provider, request),
        )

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
        ensure_admission(admission_deadline)
        if candidates or model is None:
            return candidates, model, request, None
        origin = self._terminal_pin_origin(tier, model, request)
        if origin is None:
            return candidates, model, request, None
        ensure_admission(admission_deadline)
        relaxed = relaxed_request(request)
        candidates = await self._await_candidates(
            tier,
            None,
            deadline,
            allow_model_substitution=allow_model_substitution,
            request=relaxed,
            admission_deadline=admission_deadline,
        )
        return candidates, None, relaxed, origin

    def _next_recovery_delay(
        self,
        tier: ProviderTier,
        model: str | None = None,
        *,
        allow_model_substitution: bool = False,
    ) -> float | None:
        """Compute the earliest time until any candidate matching this call can recover."""
        pins = self._lane_pins()
        return earliest_recovery(
            self._runtimes,
            tier,
            serves=lambda provider: recovery_lane_matches(
                provider, model, allow_model_substitution, pins, self._pinned_provider_is_waiting
            ),
            credential=self._credential_source,
            persisted_until=self._persisted_retry_until,
            shared_cooldowns=self._quota.active_cooldowns(),
            terminal_deaths=self._terminal_death_providers,
        )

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
        return await self._pauses.tracker(tier).await_ready(
            lambda: self._candidates(
                tier, model, allow_model_substitution=allow_model_substitution, request=request
            ),
            pause_timeout_s=self._pause_timeout_s,
            deadline=deadline,
            admission_deadline=admission_deadline,
            next_delay=lambda: self._next_recovery_delay(
                tier, model, allow_model_substitution=allow_model_substitution
            ),
        )

    # -- pause / recovery monitor (D8f) -------------------------------------- #

    # -- provider attempt ---------------------------------------------------- #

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
        ensure_admission(admission_deadline)
        return await self._quota.metered(
            provider,
            prompt,
            deadline=deadline,
            admission_deadline=admission_deadline,
            attempt=lambda: self._quota_wrapped_attempt(
                provider,
                prompt,
                deadline=deadline,
                admission_deadline=admission_deadline,
                on_delta=on_delta,
                on_status=on_status,
            ),
        )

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
        self._runtime(provider_name).release_auth_quarantine(refreshed)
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
        owns_probe = await runtime.admit_attempt(provider, admission_deadline)
        state = AttemptState(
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
                ensure_admission(admission_deadline)
                remaining = seconds_left(deadline)
                if remaining is not None and remaining <= 0:
                    await self._raise_budget_exhausted(provider, runtime, state)
                try:
                    result = await self._post_attempt(provider, prompt, state, remaining, on_delta)
                except ProviderError as exc:
                    step = await self._attempt_failed(provider, runtime, state, exc)
                    if step is RetryStep.STOP:
                        break
                    continue
                async with runtime.lock.get():
                    request_rate_status = self._record_success(provider)
                await self._quota.clear_cooldown(provider.name, as_of=state.started_wall)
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
                self._pauses.wake(provider.tier)

    async def _raise_budget_exhausted(
        self, provider: ProviderConfig, runtime: ProviderRuntime, state: AttemptState
    ) -> NoReturn:
        """Surface the last failure (or a bare timeout) once the call budget is spent."""
        last_exc = state.last_exc
        if last_exc is None:
            raise budget_timeout(provider)
        if last_exc.outcome in COOLDOWN_EXEMPT_OUTCOMES:
            request_rate_status = self.status(provider.name).value
        else:
            async with runtime.lock.get():
                request_rate_status = self._record_failure(
                    provider,
                    retry_after_s=state.last_retry_after,
                    outcome=last_exc.outcome,
                    fallback_delay_s=state.prev_backoff_delay,
                )
        raise surfaced_error(
            provider,
            last_exc,
            message="call budget exhausted",
            budget_exhausted=True,
            retry_after_s=runtime.exported_retry_after(last_exc.outcome, state.last_retry_after),
            request_rate_status=request_rate_status,
            account_quota_owner=state.last_quota_owner,
        ) from last_exc

    async def _post_attempt(
        self,
        provider: ProviderConfig,
        prompt: dict[str, Any],
        state: AttemptState,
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
        runtime: ProviderRuntime,
        state: AttemptState,
        exc: ProviderError,
    ) -> RetryStep:
        """Decide whether one failed request is retried on the same provider."""
        state.last_exc = exc
        admission_deadline = state.admission_deadline
        if admission_deadline is not None and time.monotonic() >= admission_deadline:
            return RetryStep.STOP
        state.note_evidence(exc)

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
                return RetryStep.RETRY

        if exc.outcome in REQUEST_LEVEL_OUTCOMES:
            return RetryStep.STOP
        if exc.outcome in (ProviderOutcome.AUTH_ERROR, ProviderOutcome.CONFIG_ERROR):
            async with runtime.lock.get():
                self._record_disable(
                    provider,
                    auth_quarantine=exc.outcome is ProviderOutcome.AUTH_ERROR,
                )
            return RetryStep.STOP
        if exc.outcome is ProviderOutcome.QUOTA:
            # Exhausted quota/billing must never sleep inline in the
            # retry loop: publish reset to SQLite WAL and exit so soft
            # leases fail over immediately or strict pins report reset.
            await self._quota.record_cooldown(
                provider.name,
                delay_s=max(provider.cooldown_s, exc.retry_after_s or 0.0),
                reason=exc.outcome.value,
                reset_at=reset_at(exc.retry_after_s),
            )
            return RetryStep.STOP
        if exc.outcome is ProviderOutcome.TIMEOUT:
            return await self._timeout_failed(provider, runtime, state, exc)
        return await self._transient_failed(provider, runtime, state, exc)

    async def _timeout_failed(
        self,
        provider: ProviderConfig,
        runtime: ProviderRuntime,
        state: AttemptState,
        exc: ProviderError,
    ) -> RetryStep:
        """Preserve a warm KV-cache lease across a single transient timeout.

        One bounded retry when budget allows; cold calls or a second timeout
        fail through immediately.
        """
        if not state.warm_lease_active or exc.budget_exhausted or state.timeout_retries >= 1:
            return RetryStep.STOP
        state.timeout_retries += 1
        delay = self._retry_delay(0, prev_delay=state.prev_backoff_delay)
        state.prev_backoff_delay = delay
        return await self._backoff(provider, runtime, state, exc, delay)

    async def _transient_failed(
        self,
        provider: ProviderConfig,
        runtime: ProviderRuntime,
        state: AttemptState,
        exc: ProviderError,
    ) -> RetryStep:
        """Back off after RATE_LIMITED / 5xx / overload / disconnect.

        The delay is decoupled from ``provider.cooldown_s``.
        """
        if exc.retry_after_s is not None:
            delay = self._jittered_retry_after(exc.retry_after_s)
        else:
            delay = self._retry_delay(state.attempt_no, prev_delay=state.prev_backoff_delay)
            state.prev_backoff_delay = delay
        if exc.outcome is ProviderOutcome.RATE_LIMITED or exc.http_status in (503, 529):
            # Publish transient 429 / 503 / 529 backoff to the shared ledger
            # immediately so concurrent workers coordinate instead of stampeding.
            await self._quota.record_cooldown(
                provider.name,
                delay_s=transient_shared_delay(provider, exc, delay),
                reason=exc.outcome.value,
                reset_at=reset_at(exc.retry_after_s),
            )
        if state.attempt_no >= provider.max_retries:
            return RetryStep.STOP
        step = await self._backoff(provider, runtime, state, exc, delay)
        if step is RetryStep.RETRY:
            state.attempt_no += 1
        return step

    async def _backoff(
        self,
        provider: ProviderConfig,
        runtime: ProviderRuntime,
        state: AttemptState,
        exc: ProviderError,
        delay: float,
    ) -> RetryStep:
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
        remaining = seconds_left(state.deadline)
        if remaining is not None and remaining <= delay:
            exc.budget_exhausted = True
            return RetryStep.STOP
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
        ensure_admission(admission_deadline)
        return RetryStep.RETRY

    async def _raise_attempt_failure(
        self, provider: ProviderConfig, runtime: ProviderRuntime, state: AttemptState
    ) -> NoReturn:
        """Record the terminal failure of one attempt sequence and re-raise it."""
        last_exc = state.last_exc
        assert last_exc is not None
        if last_exc.outcome in COOLDOWN_EXEMPT_OUTCOMES:
            request_rate_status = self.status(provider.name).value
            raise surfaced_error(
                provider, last_exc, request_rate_status=request_rate_status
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
            await self._quota.record_cooldown(
                provider.name,
                delay_s=runtime.failure_retry_after(last_exc.retry_after_s),
                reason=last_exc.outcome.value,
                reset_at=reset_at(last_exc.retry_after_s),
            )
        raise surfaced_error(
            provider,
            last_exc,
            retry_after_s=runtime.exported_retry_after(last_exc.outcome, last_exc.retry_after_s),
            request_rate_status=request_rate_status,
        ) from last_exc

    def _retry_delay(self, attempt_no: int, *, prev_delay: float | None = None) -> float:
        return retry_delay(self._retry_base_delay_s, attempt_no, prev_delay=prev_delay)

    _jittered_retry_after = staticmethod(jittered_retry_after)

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
            remaining = seconds_left(deadline)
            if remaining is None or remaining <= 0:
                raise budget_timeout(provider)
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
                    raise budget_timeout(provider)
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
                    raise budget_timeout(provider, exc) from exc
                if idle_timeout_s is not None and now >= activity.last + idle_timeout_s:
                    post_task.add_done_callback(self._consume_post_task)
                    raise ProviderError(
                        provider.name,
                        ProviderOutcome.TIMEOUT,
                        f"timeout after {idle_timeout_s}s",
                        exc,
                    ) from exc
        remaining = seconds_left(deadline)
        if remaining is not None and remaining <= 0:
            raise budget_timeout(provider)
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
        self._runtime(provider.name).record_success()
        self._pauses.wake(provider.tier)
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
        retry_after = finite_retry_after(retry_after_s)
        cooldown_s = failure_cooldown_s(
            provider,
            outcome,
            retry_after,
            fallback_delay_s=fallback_delay_s,
            retry_base_delay_s=self._retry_base_delay_s,
        )
        runtime.record_failure(
            cooldown_s,
            open_backoff_base=self._open_backoff_base,
            breaker_threshold=self._breaker_threshold,
        )
        if retry_after is not None and self._summary_parent is not None:
            self._summary_parent.merge_summary_retry_after(provider, retry_after, runtime)
        return self.status(provider.name).value

    def _record_disable(self, provider: ProviderConfig, *, auth_quarantine: bool = False) -> None:
        runtime = self._runtime(provider.name)
        runtime.health = HealthState.DISABLED
        runtime.auth_quarantine_fingerprint = (
            credential_fingerprint(provider, self._credential_source) if auth_quarantine else None
        )

    # -- helpers ------------------------------------------------------------- #

    def _runtime(self, name: str) -> ProviderRuntime:
        for runtime in self._runtimes:
            if runtime.provider.name == name:
                return runtime
        raise KeyError(f"unknown provider: {name!r}")


# Underscore names predate the layer split; scripts and tests still import them.
_ChatCompletionsTransport = ChatCompletionsTransport
_CodexRawResponse = CodexRawResponse
_NoRedirectHandler = NoRedirectHandler
_body_retry_after = body_retry_after
_cached_tokens = cached_tokens
_chat_stream_error = chat_stream_error
_chat_stream_progress = chat_stream_progress
_chat_wire_tools = chat_wire_tools
_codex_request_body = codex_request_body
_codex_stream_error = codex_stream_error
_codex_stream_progress = codex_stream_progress
_codex_tools = codex_tools
_estimate_cost = estimate_cost
_notify_observer = notify_observer
_parse_codex_sse = parse_codex_sse
_parse_retry_after = parse_retry_after
_structured_error_outcome = structured_error_outcome
