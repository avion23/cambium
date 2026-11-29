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
"""

from __future__ import annotations

import asyncio
import contextvars
import copy
import errno
import hashlib
import http.client
import inspect
import json
import math
import os
import random
import re
import socket
import ssl
import threading
import time
import urllib.error
import urllib.request
import uuid
import weakref
from collections import deque
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from enum import Enum
from typing import Any, cast
from typing import Protocol as TypingProtocol
from urllib.parse import urlparse, urlsplit

from . import __version__
from .prompts import adapt_system_prompt_for_native_tools
from .provider_config import CODEX_CHATGPT_PROFILE, AuthMode, Protocol, is_loopback_host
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
from .schemas import NATIVE_CONTROL_TOOL_SCHEMAS, TOOL_SCHEMAS
from .selection import Candidate, order_candidates

_TIMESTAMP_PATTERN = (
    r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}"
    r"(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:?\d{2})?"
)
_EPOCH_PATTERN = r"(?<!\d)(?:\d{10}|\d{13}|\d{16}|\d{19})(?:\.\d+)?(?!\d)"
_REQUEST_TRACE_ID_PATTERN = r"\b(?:request|trace)[ _-]?id\b"
_UUID_PATTERN = (
    r"(?<![0-9a-f])"
    r"[0-9a-f]{8}-?[0-9a-f]{4}-?[0-9a-f]{4}-?"
    r"[0-9a-f]{4}-?[0-9a-f]{12}"
    r"(?![0-9a-f])"
)
_VOLATILE_TOKEN_RE = re.compile(
    rf"(?P<timestamp>{_TIMESTAMP_PATTERN})"
    rf"|(?P<epoch>{_EPOCH_PATTERN})"
    rf"|(?P<request_trace_id>{_REQUEST_TRACE_ID_PATTERN})"
    rf"|(?P<uuid>{_UUID_PATTERN})",
    re.IGNORECASE,
)
_LINE_BREAK_RE = re.compile(r"\r\n|\r|\n")
_URL_CREDENTIALS_RE = re.compile(
    r"(?P<scheme>\b[a-z][a-z0-9+.-]*://)[^/\s?#@]*@",
    re.IGNORECASE,
)
_REDACTED = "[REDACTED]"
MAX_PROVIDER_RESPONSE_BYTES = 4 * 1024 * 1024
DEFAULT_SUMMARY_CALL_BUDGET_S = 120.0
DEFAULT_RETRY_BASE_DELAY_S = 1.0
DEFAULT_RETRY_MAX_DELAY_S = 20.0
_REASONING_EFFORT_MULTIPLIERS: Mapping[str, float] = {
    "medium": 1.5,
    "high": 2.0,
    "max": 2.0,
    "xhigh": 3.0,
}
_STREAM_ACTIVITY_TOUCH: contextvars.ContextVar[Callable[[], None] | None] = (
    contextvars.ContextVar("_cambium_stream_activity_touch", default=None)
)


def _touch_stream_activity() -> None:
    """Signal that the active streaming transport received fresh data."""
    callback = _STREAM_ACTIVITY_TOUCH.get()
    if callback is not None:
        callback()
_CLOUDFLARE_1010_RE = re.compile(
    r"(?=.*\b1010\b)(?=.*(?:cloudflare|cf[- ]error|"
    r"error\s*(?:code\s*)?[:#-]?\s*1010|browser(?:['’]s)?\s+signature))",
    re.IGNORECASE | re.DOTALL,
)
_WAF_403_RE = re.compile(
    r"(?:cloudflare|cf[- ]?(?:ray|error)|web application firewall|\bwaf\b|"
    r"akamai|imperva|sucuri|bot (?:detected|detection|protection)|"
    r"automated (?:traffic|request)|browser(?:['’]s)? signature|"
    r"browser integrity|captcha|security (?:challenge|rule)|"
    r"\b(?:1006|1009|1010|1015|1020)\b)",
    re.IGNORECASE,
)
_HTTP_403_AUTH_MARKERS = (
    "invalid_api_key",
    "invalid api key",
    "invalid_api_token",
    "invalid api token",
    "invalid token",
    "token expired",
    "token has expired",
    "expired token",
    "credential revoked",
    "credentials revoked",
    "revoked credential",
    "invalid credential",
    "authentication failed",
    "authentication error",
    "auth failed",
    "not authenticated",
    "api key is invalid",
    "api key not valid",
)
_ERROR_DISPLAY_MAX_CHARS = 500
_HTTP_403_QUOTA_MARKERS = (
    "insufficient_quota",
    "insufficient quota",
    "insufficient balance",
    "no resource package",
    "quota_exceeded",
    "quota exceeded",
    "exceeded your current quota",
    "billing_hard_limit",
    "billing hard limit",
    "billing",
    "payment_required",
    "payment required",
    "credit balance",
    "out of credits",
    "credits exhausted",
    "spend limit",
    "usage limit",
    "usage limit reached",
    "subscription limit",
    "plan limit",
    "weekly limit",
    "5-hour limit",
    "daily limit",
)
_QUOTA_TEXT_MARKERS = _HTTP_403_QUOTA_MARKERS
_RATE_LIMIT_TEXT_MARKERS = (
    "rate_limit",
    "rate limit",
    "too many requests",
    "requests per minute",
    "tokens per minute",
)
_HTTP_403_MODEL_MARKERS = (
    "model_not_found",
    "model not found",
    "model_not_allowed",
    "model not allowed",
    "model_not_available",
    "model not available",
    "model_not_enabled",
    "model not enabled",
    "model_access_denied",
    "model access denied",
    "model_not_entitled",
    "model not entitled",
    "unsupported model",
    "unknown model",
    "not entitled",
    "entitlement",
    "does not have access to model",
    "do not have access to model",
    "no access to model",
    "permission to use model",
    "model is not permitted",
    "model forbidden",
)
_HTTP_403_REFUSAL_MARKERS = (
    "content_policy",
    "content policy",
    "content_policy_violation",
    "content filter",
    "content_filter",
    "policy violation",
    "blocked by policy",
    "due to policy",
    "safety violation",
    "safety filter",
    "blocked by safety",
    "prompt violates",
    "disallowed content",
    "moderation",
    "responsible ai",
    "acceptable use",
)
_REAL_DEATH_TRANSPORT_RE = re.compile(
    r"(?:connection\s+refused|name\s+or\s+service\s+not\s+known|"
    r"temporary\s+failure\s+in\s+name\s+resolution|"
    r"nodename\s+nor\s+servname|certificate\s+verify\s+failed|"
    r"tls\s+(?:handshake|error)|ssl\s+(?:error|handshake))",
    re.IGNORECASE,
)
USER_AGENT = f"cambium/{__version__}"
# Codex-ChatGPT transport identity headers, matching the codex CLI wire shape:
# the backend expects the CLI originator tag and a codex-shaped User-Agent.
CODEX_ORIGINATOR = "codex_cli_rs"
CODEX_USER_AGENT = "codex_cli_rs/1.0 (cambium; cambium)"


class ProviderTier(Enum):
    """Capability tier; the cascade's primary routing key (arch §9.2)."""

    FAST = "fast"
    BALANCED = "balanced"
    STRONG = "strong"
    REASONING = "reasoning"


class HealthState(Enum):
    """Per-provider circuit-breaker health (cascade-design §2.4)."""

    UNKNOWN = "unknown"
    HEALTHY = "healthy"
    COOLDOWN = "cooldown"
    OPEN = "open"
    HALF_OPEN = "half_open"
    DISABLED = "disabled"


class ProviderStatus(Enum):
    """Current selection-filter status of a provider (for observability)."""

    UNKNOWN = "unknown"
    AVAILABLE = "available"
    RATE_LIMITED = "rate_limited"
    COOLDOWN = "cooldown"
    OPEN = "open"
    HALF_OPEN = "half_open"
    DISABLED = "disabled"


class ProviderOutcome(Enum):
    """Outcome classes that decide fall-through and health transitions (§1.2).

    ``CONTENT_FLAGGED`` is a request-level, caller-recoverable policy signal;
    unlike ``REFUSAL`` it is not a terminal semantic refusal and never changes
    provider health. ``CONFIG_ERROR`` is the non-retryable configuration class:
    an unsupported
    model/parameter or a machine-readable model/parameter 400 quarantines the
    provider exactly like ``AUTH_ERROR`` (disable, never retry), it just names
    the cause (codex responses adapter). ``SANDBOX_RESTRICTED`` is an
    environment-level, caller-recoverable signal and never changes provider
    health. ``RATE_LIMITED`` waits for request capacity; ``QUOTA`` requires an
    observed reset before retrying exhausted usage/billing.
    """

    TIMEOUT = "timeout"
    ERROR = "error"
    RATE_LIMITED = "rate_limited"
    QUOTA = "quota"
    REFUSAL = "refusal"
    CONTENT_FLAGGED = "content_flagged"
    SANDBOX_RESTRICTED = "sandbox_restricted"
    AUTH_ERROR = "auth_error"
    CONFIG_ERROR = "config_error"


_STRUCTURED_CONTENT_FLAG_CODES = frozenset(
    {
        "invalid_prompt",
        "invalid_prompt_error",
        "prompt_flagged",
        "prompt_blocked",
        "blocked_prompt",
        "content_policy_violation",
        "content_filter_violation",
    }
)
_STRUCTURED_POLICY_REFUSAL_CODES = frozenset(
    {
        "content_policy",
        "content_policy_error",
        "content_filter",
        "content_filter_error",
    }
)
_INVALID_PROMPT_POLICY_TYPES = frozenset(
    {
        "invalid_request_error",
        "invalid_request",
        "content_policy",
        "content_policy_error",
        "content_filter",
        "content_filter_error",
        "policy_error",
        "policy_violation",
        "prompt_policy_error",
        "safety_error",
    }
)
_INVALID_PROMPT_POLICY_MARKERS = frozenset(
    {
        "usage policy",
        "usage policies",
        "policy",
        "policies",
        "disallowed",
        "safety",
        "system",
        "moderation",
        "content filter",
        "content filtering",
        "content_filter",
        "blocked",
        "violation",
    }
)
_STRUCTURED_POLICY_FLAG_CODES = frozenset({"content_policy_violation", "content_filter_violation"})
_STRUCTURED_CODEX_OUTCOMES = {
    "model_not_found": ProviderOutcome.CONFIG_ERROR,
    "unsupported_model": ProviderOutcome.CONFIG_ERROR,
    "invalid_parameter": ProviderOutcome.CONFIG_ERROR,
    "unsupported_parameter": ProviderOutcome.CONFIG_ERROR,
    "service_unavailable_error": ProviderOutcome.ERROR,
    "server_is_overloaded": ProviderOutcome.ERROR,
    "server_error": ProviderOutcome.ERROR,
}
_CODEX_CONFIG_CODES = frozenset(
    {
        "model_not_found",
        "unsupported_model",
        "invalid_parameter",
        "unsupported_parameter",
    }
)
_CODEX_CONFIG_FIELD_MARKERS = frozenset({"unsupported", "parameter", "not_found"})
_STRUCTURED_HTTP_OUTCOMES = {
    "invalid_api_key": ProviderOutcome.AUTH_ERROR,
    "invalid_api_token": ProviderOutcome.AUTH_ERROR,
    "invalid_token": ProviderOutcome.AUTH_ERROR,
    "authentication_error": ProviderOutcome.AUTH_ERROR,
    "unauthorized": ProviderOutcome.AUTH_ERROR,
    "account_deactivated": ProviderOutcome.AUTH_ERROR,
    "insufficient_quota": ProviderOutcome.QUOTA,
    "insufficient_balance": ProviderOutcome.QUOTA,
    "credit_balance_too_low": ProviderOutcome.QUOTA,
    "billing_not_active": ProviderOutcome.QUOTA,
    "quota_exceeded": ProviderOutcome.QUOTA,
    "usage_limit_reached": ProviderOutcome.QUOTA,
    "rate_limit": ProviderOutcome.RATE_LIMITED,
    "rate_limit_error": ProviderOutcome.RATE_LIMITED,
    "rate_limit_exceeded": ProviderOutcome.RATE_LIMITED,
    "too_many_requests": ProviderOutcome.RATE_LIMITED,
    "overloaded_error": ProviderOutcome.ERROR,
    "1113": ProviderOutcome.QUOTA,
    "1302": ProviderOutcome.RATE_LIMITED,
    "1308": ProviderOutcome.QUOTA,
    "billing_hard_limit": ProviderOutcome.QUOTA,
    "payment_required": ProviderOutcome.QUOTA,
    "model_not_found": ProviderOutcome.CONFIG_ERROR,
    "model_not_allowed": ProviderOutcome.CONFIG_ERROR,
    "model_not_available": ProviderOutcome.CONFIG_ERROR,
    "model_not_enabled": ProviderOutcome.CONFIG_ERROR,
    "model_access_denied": ProviderOutcome.CONFIG_ERROR,
    "model_not_entitled": ProviderOutcome.CONFIG_ERROR,
}

_SANDBOX_RESTRICTION_RE = re.compile(
    r"(?:\bsandbox(?:ed|ing)?\b|"
    r"\bpermission(?:\s+(?:denied|blocked|restricted)|error)\b|"
    r"\boperation\s+not\s+permitted\b|\b(?:eacces|eperm)\b|"
    r"\berrno\s*(?:=|:)?\s*(?:1|13)\b|"
    r"\b(?:tool|network|worktree)"
    r"(?:\s+(?:access|connection|creation|execution|use))?"
    r"(?:\s+is)?\s+(?:blocked|denied|restricted|disabled)\b|"
    r"\b(?:exit(?:ed)?|status|return(?:ed)?|rc)"
    r"(?:\s+(?:with\s+)?(?:code|status))?\s*(?:=|:)?\s*(?:126|127)\b|"
    r"\bcode\s*(?:=|:)?\s*(?:126|127)\b|"
    r"\b(?:126|127)\s+(?:exit|status|return(?:ed)?)\b)",
    re.IGNORECASE,
)
_SANDBOX_RESTRICTION_TOKENS = frozenset(
    {
        "sandbox",
        "sandboxed",
        "sandboxing",
        "sandbox_error",
        "sandbox_denied",
        "sandbox_restricted",
        "sandbox_violation",
        "permission_denied",
        "permission_error",
        "operation_not_permitted",
        "eacces",
        "eperm",
        "tool_blocked",
        "network_restricted",
        "worktree_restricted",
        "126",
        "127",
    }
)


def _error_body_objects(body: str | Mapping[str, Any]) -> tuple[Mapping[str, Any], ...] | None:
    """Return the JSON error envelope and nested error object, if present."""
    if isinstance(body, Mapping):
        payload: Any = body
    else:
        try:
            payload = json.loads(body)
        except (json.JSONDecodeError, TypeError, ValueError):
            return None
    if not isinstance(payload, Mapping):
        return None
    nested = payload.get("error")
    if isinstance(nested, Mapping):
        return (payload, nested)
    return (payload,)


def _error_tokens(body: str | Mapping[str, Any]) -> tuple[str, ...] | None:
    """Extract normalized type/code/status values without scanning messages."""
    objects = _error_body_objects(body)
    if objects is None:
        return None
    tokens: list[str] = []
    for field_name in ("code", "type", "status"):
        for item in objects:
            value = item.get(field_name)
            if isinstance(value, str):
                token = _ERROR_TOKEN_RE.sub("_", value.casefold()).strip("_")
            elif type(value) is int:
                token = str(value)
            else:
                token = ""
            if token:
                tokens.append(token)
    return tuple(tokens)


def _error_message_text(body: str | Mapping[str, Any]) -> str:
    """Return freeform error text for the legacy marker fallback."""
    objects = _error_body_objects(body)
    if objects is None:
        return str(body)
    messages = [
        value
        for item in objects
        for key in ("message", "detail", "error")
        if isinstance(value := item.get(key), str)
    ]
    if messages:
        return " ".join(messages)
    return json.dumps(body, default=str) if isinstance(body, Mapping) else str(body)


def _sandbox_restriction_detected(
    body: str | Mapping[str, Any], cause: BaseException | None = None
) -> bool:
    """Recognize environment/OS restrictions without treating them as outages."""
    text = _error_message_text(body)
    normalized_text = text.replace("_", " ").replace("-", " ")
    if _SANDBOX_RESTRICTION_RE.search(text) or _SANDBOX_RESTRICTION_RE.search(normalized_text):
        return True
    tokens = _error_tokens(body)
    if tokens is not None and _SANDBOX_RESTRICTION_TOKENS.intersection(tokens):
        return True
    seen: set[int] = set()
    while cause is not None and id(cause) not in seen:
        seen.add(id(cause))
        if getattr(cause, "errno", None) in (errno.EACCES, errno.EPERM):
            return True
        if any(
            type(getattr(cause, field_name, None)) is int
            and getattr(cause, field_name) in (126, 127)
            for field_name in ("returncode", "exit_code")
        ):
            return True
        if _SANDBOX_RESTRICTION_RE.search(str(cause)):
            return True
        if isinstance(cause, urllib.error.URLError) and isinstance(cause.reason, BaseException):
            cause = cause.reason
        else:
            cause = cause.__cause__
    return False


def _codex_prompt_flagged(error: str | Mapping[str, Any]) -> bool:
    """Require the narrow policy evidence for a recoverable codex prompt flag."""
    objects = _error_body_objects(error)
    if objects is None:
        return False
    codes = {
        _ERROR_TOKEN_RE.sub("_", value.casefold()).strip("_")
        for item in objects
        for value in (item.get("code"),)
        if isinstance(value, str)
    }
    types = {
        _ERROR_TOKEN_RE.sub("_", value.casefold()).strip("_")
        for item in objects
        for value in (item.get("type"),)
        if isinstance(value, str)
    }
    types.discard("error")
    if not types.issubset(_INVALID_PROMPT_POLICY_TYPES):
        return False
    if "invalid_prompt" not in codes and "invalid_request_error" not in types:
        return False
    message = _error_message_text(error).casefold()
    return any(marker in message for marker in _INVALID_PROMPT_POLICY_MARKERS)


def _structured_error_outcome(
    body: str | Mapping[str, Any],
    *,
    policy_outcome: ProviderOutcome,
    strict_prompt_flag: bool = False,
) -> ProviderOutcome | None:
    """Classify known structured fields before looking at freeform text."""
    if _sandbox_restriction_detected(body):
        return ProviderOutcome.SANDBOX_RESTRICTED
    tokens = _error_tokens(body)
    if tokens is None:
        return None
    objects = _error_body_objects(body)
    prompt_flagged = objects is not None if not strict_prompt_flag else _codex_prompt_flagged(body)
    if any(token in _CODEX_CONFIG_CODES for token in tokens):
        return ProviderOutcome.CONFIG_ERROR
    if strict_prompt_flag and prompt_flagged:
        return ProviderOutcome.CONTENT_FLAGGED
    for token in tokens:
        if token in _STRUCTURED_CONTENT_FLAG_CODES:
            if not strict_prompt_flag and prompt_flagged:
                return ProviderOutcome.CONTENT_FLAGGED
            if token == "invalid_prompt" and prompt_flagged:
                return ProviderOutcome.CONTENT_FLAGGED
            if token in _STRUCTURED_POLICY_FLAG_CODES:
                return ProviderOutcome.CONTENT_FLAGGED
            continue
        outcome = _STRUCTURED_CODEX_OUTCOMES.get(token)
        if outcome is not None:
            return outcome
        if token in _STRUCTURED_POLICY_REFUSAL_CODES:
            return policy_outcome
    return None


def _structured_http_outcome(body: str | Mapping[str, Any]) -> ProviderOutcome | None:
    """Map known HTTP error codes without searching serialized JSON text."""
    if _sandbox_restriction_detected(body):
        return ProviderOutcome.SANDBOX_RESTRICTED
    tokens = _error_tokens(body)
    if tokens is None:
        return None
    return next(
        (
            outcome
            for token in tokens
            if (outcome := _STRUCTURED_HTTP_OUTCOMES.get(token)) is not None
        ),
        None,
    )


def _keyword_codex_outcome(text: str) -> ProviderOutcome:
    """Apply legacy markers only to unstructured/freeform error text."""
    if _sandbox_restriction_detected(text):
        return ProviderOutcome.SANDBOX_RESTRICTED
    lowered = text.casefold()
    if any(marker in lowered for marker in _RETRYABLE_CODEX_ERROR_MARKERS):
        return ProviderOutcome.ERROR
    if any(marker in lowered for marker in _CONFIG_CODEX_ERROR_MARKERS):
        return ProviderOutcome.CONFIG_ERROR
    if any(marker in lowered for marker in _REFUSAL_CODEX_ERROR_MARKERS):
        return ProviderOutcome.REFUSAL
    return ProviderOutcome.ERROR


@dataclass(frozen=True, slots=True)
class ProviderConfig:
    """Static provider description. ``api_key_env`` is an env-var NAME, never a
    key value; the value is resolved from the environment at call time (D7).

    ``auth``/``protocol`` tag the provider mode: the legacy ``API_KEY`` +
    ``CHAT_COMPLETIONS`` pair is unchanged; ``NONE`` chat providers send no
    credential; a ``CODEX_CHATGPT`` provider is pinned to
    ``CODEX_CHATGPT_PROFILE`` and carries empty ``base_url``/``api_key_env``
    (the transport derives the endpoint from the profile).
    ``reasoning_effort`` is a normal (non-secret) config field emitted as the
    Responses-API ``reasoning: {effort}`` body field on ``codex_responses`` and
    as top-level ``reasoning_effort`` on ``chat_completions``.
    ``requests_per_minute`` and ``max_in_flight`` are independent admission
    dimensions; ``rpm`` and ``max_concurrency`` remain accepted aliases for
    older provider files. ``tokens_per_s`` is only a configured hint—measured
    throughput comes from routing.ProviderDebt usage evidence.
    ``throughput_hint_tps`` and ``interactive_wall_budget_s`` are optional
    operator hints used by the interactive frontend when it chooses a turn
    deadline; they never alter provider transport timeouts.
    """

    name: str
    tier: ProviderTier
    base_url: str
    api_key_env: str
    api_key: str | None = field(default=None, repr=False)
    timeout_s: float = 30.0
    max_retries: int = 2
    # ``rpm`` is the legacy transport-rate spelling.  New routing code uses
    # ``requests_per_minute`` so request rate cannot be mistaken for a
    # concurrency limit.  ``__post_init__`` keeps the two values in sync for
    # the transport while accepting either spelling from callers.
    rpm: int = 60
    requests_per_minute: int | None = None
    enabled: bool = True
    model: str = ""
    priority: int = 0
    cooldown_s: float = 60.0
    price_per_1m_in: float = 0.0
    price_per_1m_out: float = 0.0
    # Optional per-provider admission-balancing window (solution C): token
    # allowance for one balancing window; 0/absent falls back to the
    # routing.DEFAULT_TOKEN_WINDOW_ALLOWANCE placeholder.
    token_window_allowance: float = 0.0
    auth: AuthMode = AuthMode.API_KEY
    protocol: Protocol = Protocol.CHAT_COMPLETIONS
    # Optional provider context-window capacity in tokens (H2 capability
    # boundary): 0/absent means the provider declares no capacity, so a task
    # that requires ``min_context_window`` is never assigned to it.
    context_window: int = 0
    # Optional reasoning effort (supported on codex_responses and
    # chat_completions providers): absent -> the request body carries no
    # reasoning field; codex_responses emits reasoning={effort}, while
    # chat_completions emits top-level reasoning_effort.
    reasoning_effort: str | None = None
    # Optional per-provider User-Agent override (config `user_agent`); None
    # means the shared USER_AGENT default.
    user_agent: str | None = None
    # ``max_concurrency`` is the historical spelling.  ``max_in_flight`` is
    # the independent admission capacity; legacy configurations derive it
    # conservatively from the old field (normally one slot).
    max_concurrency: int = 1
    max_in_flight: int | None = None
    billing_mode: BillingMode = BillingMode.METERED
    quota_windows: tuple[QuotaWindowSpec, ...] = ()
    price_per_1m_cached_in: float = 0.0
    cache_capability: CacheCapability = field(default_factory=CacheCapability)
    pricing_known: bool = False
    throughput_hint_tps: float = 0.0
    # Optional configured throughput hint. Measured throughput is folded from
    # usage events into routing.ProviderDebt and takes precedence over this
    # hint during quality ordering.
    tokens_per_s: float | None = None
    interactive_wall_budget_s: float | None = None
    # Native function-call wire support is an explicit provider capability;
    # absent config/direct construction stays on the universal textual JSON
    # action protocol.
    supports_native_tools: bool = False
    supports_python_tool: bool = True
    allow_model_substitution: bool = False
    # This marker lets routing distinguish an explicitly separated capacity
    # declaration from an rpm-only legacy provider without changing the
    # public dataclass shape or equality of existing provider values.
    _independent_capacity_model: bool = field(default=False, init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        """Normalize legacy aliases without coupling rate to concurrency.

        A provider file that only declares ``rpm`` remains valid.  Its
        effective in-flight capacity is conservatively one (or the explicitly
        supplied legacy ``max_concurrency``), while a provider that declares
        either new capacity field opts into the independent lane model.
        """
        explicit_rate = self.requests_per_minute is not None
        rate = self.rpm if self.requests_per_minute is None else self.requests_per_minute
        if isinstance(rate, bool) or not isinstance(rate, int) or rate <= 0:
            raise ValueError("requests_per_minute must be a positive integer")
        object.__setattr__(self, "requests_per_minute", rate)
        # The HTTP token bucket still reads ``rpm``.  Make its rate agree with
        # the canonical field when a new-style config is used.
        object.__setattr__(self, "rpm", rate)

        explicit_in_flight = self.max_in_flight is not None
        in_flight = self.max_in_flight
        if in_flight is None:
            legacy = self.max_concurrency
            if isinstance(legacy, bool) or not isinstance(legacy, int) or legacy <= 0:
                raise ValueError("max_in_flight must be a positive integer")
            in_flight = max(1, legacy)
        elif isinstance(in_flight, bool) or not isinstance(in_flight, int) or in_flight <= 0:
            raise ValueError("max_in_flight must be a positive integer")
        object.__setattr__(self, "max_in_flight", in_flight)
        # Keep the old attribute useful to integrations that still inspect it.
        object.__setattr__(self, "max_concurrency", in_flight)

        configured_tps = self.tokens_per_s
        if configured_tps is None:
            configured_tps = self.throughput_hint_tps
        elif (
            isinstance(self.throughput_hint_tps, int | float)
            and not isinstance(self.throughput_hint_tps, bool)
            and self.throughput_hint_tps not in (0, configured_tps)
        ):
            raise ValueError("tokens_per_s and throughput_hint_tps disagree")
        if (
            isinstance(configured_tps, bool)
            or not isinstance(configured_tps, int | float)
            or not math.isfinite(float(configured_tps))
            or configured_tps < 0
        ):
            raise ValueError("tokens_per_s must be a finite non-negative number")
        object.__setattr__(self, "tokens_per_s", float(configured_tps))
        object.__setattr__(self, "throughput_hint_tps", float(configured_tps))
        object.__setattr__(
            self,
            "_independent_capacity_model",
            explicit_rate or explicit_in_flight or self.max_concurrency != 1,
        )

    def with_reasoning_effort(self, reasoning_effort: str | None) -> ProviderConfig:
        """Return a copy with ``reasoning_effort`` updated, preserving capacity metadata."""
        if self.reasoning_effort == reasoning_effort:
            return self
        cloned = replace(self, reasoning_effort=reasoning_effort)
        object.__setattr__(cloned, "_independent_capacity_model", self._independent_capacity_model)
        return cloned


def _attempt_budget(base: float, provider: ProviderConfig) -> float:
    """Return the per-attempt budget for a provider's reasoning effort."""
    effort = (provider.reasoning_effort or "").strip().casefold()
    return base * _REASONING_EFFORT_MULTIPLIERS.get(effort, 1.0)


@dataclass(frozen=True, slots=True)
class CredentialSource:
    """Injected bearer credential for a ``codex_chatgpt`` provider.

    The adapter never reads a token itself: the caller injects the access
    token (and the optional ChatGPT account id) at construction. ``account_id``
    is sent as the ``ChatGPT-Account-Id`` header only when set. A
    ``codex_chatgpt`` provider without an injected source fails closed with
    ``ProviderOutcome.AUTH_ERROR``.
    """

    access_token: str
    account_id: str | None = None


@dataclass(frozen=True, slots=True)
class CallResult:
    """A successful completion plus provenance.

    ``tool_calls`` carries the raw OpenAI-shaped tool-call dicts when the
    provider returned them; a text completion leaves it ``None``.
    """

    provider: str
    model: str
    tier: ProviderTier
    content: str
    latency_s: float
    usage: dict[str, Any] | None = None
    estimated_cost_usd: float = 0.0
    tool_calls: tuple[dict[str, Any], ...] | None = None
    retry_after_s: float | None = None
    request_rate_status: str | None = None
    account_quota_owner: str | None = None
    prompt_prefix_bytes: int | None = None
    prompt_prefix_tokens_estimate: int | None = None
    provider_cache_hit: bool | None = None
    quota_windows: tuple[dict[str, Any], ...] | None = None
    fell_back_from: str | None = None
    assistant_phase: str | None = None
    assistant_messages: tuple[dict[str, str], ...] = ()


class DiffundoError(Exception):
    """Base class for Diffundo failures."""


class CallAdmissionDeadlineExceeded(DiffundoError):
    """No new provider request may start after the caller's admission deadline."""


class AllProvidersFailed(DiffundoError):
    """Every tier candidate failed (arch §9.2, cascade-design §5.1)."""

    def __init__(
        self,
        providers_tried: Sequence[str],
        last_error: BaseException | None,
        reason: str | None = None,
        excluded: Sequence[tuple[str, str]] = (),
    ) -> None:
        self.excluded = tuple(excluded)
        exclusions = (
            "; excluded candidates: "
            + ", ".join(f"{name} ({detail})" for name, detail in self.excluded)
            if self.excluded
            else ""
        )
        message = reason or (
            f"all providers failed: tried {list(providers_tried)}; "
            f"last error: {last_error!r}"
        )
        super().__init__(message + exclusions)
        self.providers_tried = tuple(providers_tried)
        self.last_error = last_error
        self.reason = reason


class ProviderError(DiffundoError):
    """One provider attempt failed; the outcome class drives fall-through."""

    def __init__(
        self,
        provider: str,
        outcome: ProviderOutcome,
        message: str = "",
        cause: BaseException | None = None,
        *,
        budget_exhausted: bool = False,
        retry_after_s: float | None = None,
        request_rate_status: str | None = None,
        account_quota_owner: str | None = None,
        probe_already_in_flight: bool = False,
        http_status: int | None = None,
    ) -> None:
        if _sandbox_restriction_detected(message, cause):
            outcome = ProviderOutcome.SANDBOX_RESTRICTED
        super().__init__(f"provider {provider!r} {outcome.value}: {message}".rstrip())
        self.provider = provider
        self.outcome = outcome
        self.message = message
        self.cause = cause
        self.budget_exhausted = budget_exhausted
        self.retry_after_s = retry_after_s
        self.request_rate_status = request_rate_status
        self.account_quota_owner = account_quota_owner
        if http_status is None:
            match = re.search(r"\bHTTP\s+(\d{3})\b", message, re.IGNORECASE)
            http_status = int(match.group(1)) if match is not None else None
        self.http_status = http_status
        # A stale candidate list can race with another HALF_OPEN probe. This
        # rejection is admission control, not provider health evidence.
        self.probe_already_in_flight = probe_already_in_flight

    @property
    def is_real_death(self) -> bool:
        """Whether this run has terminal evidence that the endpoint is dead."""
        status = self.http_status
        cause: BaseException | None = self.cause
        seen: set[int] = set()
        while cause is not None and id(cause) not in seen:
            seen.add(id(cause))
            if status is None:
                candidate_status = getattr(cause, "status", getattr(cause, "code", None))
                if type(candidate_status) is int:
                    status = candidate_status
            if isinstance(cause, urllib.error.URLError):
                reason = cause.reason
                if isinstance(reason, BaseException):
                    cause = reason
                    continue
            cause = cause.__cause__
        if self.outcome in (ProviderOutcome.AUTH_ERROR, ProviderOutcome.CONFIG_ERROR):
            return True
        if self.outcome is ProviderOutcome.SANDBOX_RESTRICTED:
            return False
        if type(status) is int and 500 <= status <= 599:
            return False
        if type(status) is int and status in (404, 410):
            return True
        if self.outcome is not ProviderOutcome.ERROR:
            return False
        if "malformed response" in self.message.casefold():
            return False
        cause = self.cause
        seen.clear()
        while cause is not None and id(cause) not in seen:
            seen.add(id(cause))
            if isinstance(cause, ConnectionRefusedError | socket.gaierror | ssl.SSLError):
                return True
            if isinstance(cause, OSError) and getattr(cause, "errno", None) in {
                errno.ECONNREFUSED,
                errno.ENETUNREACH,
                errno.EHOSTUNREACH,
            }:
                return True
            if isinstance(cause, urllib.error.URLError):
                reason = cause.reason
                if isinstance(reason, BaseException):
                    cause = reason
                    continue
            cause = cause.__cause__
        return bool(_REAL_DEATH_TRANSPORT_RE.search(self.message))


class CostBudgetExceeded(DiffundoError):
    """The winning response exceeded the per-call ``budget_usd``."""

    def __init__(self, provider: str, cost_usd: float, budget_usd: float) -> None:
        super().__init__(
            f"provider {provider!r} cost {cost_usd:.6f} USD exceeds budget {budget_usd} USD"
        )
        self.provider = provider
        self.cost_usd = cost_usd
        self.budget_usd = budget_usd


class PromptStructureError(ValueError):
    """A volatile token sits in the immutable prompt header."""


# --------------------------------------------------------------------------- #
# Prompt-structure lint (D8c)
# --------------------------------------------------------------------------- #


def _prompt_header(prompt: dict[str, Any]) -> Iterator[tuple[int, str]]:
    """Yield string content in messages before the first user-role tail."""
    messages = prompt.get("messages")
    if isinstance(messages, list) and messages:
        for index, message in enumerate(messages):
            if not isinstance(message, dict):
                continue
            if message.get("role") == "user":
                return
            content = message.get("content")
            if isinstance(content, str):
                yield index, content
        return
    content = prompt.get("prompt")
    if isinstance(content, str):
        yield 0, content


def validate_prompt_structure(prompt: dict[str, Any]) -> None:
    """Raise when volatile tokens appear in the immutable prompt header (D8c).

    Provider-side prefix caches are exact-prefix content-addressed; timestamps
    and request or trace IDs at the top churn the prefix key. Static, byte-stable
    content must sit at the top and dynamic user content at the bottom.
    """
    offending_indexes: list[int] = []
    first_detail: tuple[int, str] | None = None
    for message_index, content in _prompt_header(prompt):
        match = _VOLATILE_TOKEN_RE.search(content)
        if match is None:
            continue
        offending_indexes.append(message_index)
        if first_detail is None:
            line = len(_LINE_BREAK_RE.findall(content, 0, match.start())) + 1
            if match.lastgroup == "timestamp":
                token_description = "timestamp"
            elif match.lastgroup == "epoch":
                token_description = "epoch stamp"
            elif match.lastgroup == "request_trace_id":
                token_description = repr(match.group())
            else:
                token_description = "UUID"
            first_detail = line, token_description
    if first_detail is None:
        return
    line, token_description = first_detail
    raise PromptStructureError(
        f"message indexes {offending_indexes}; line {line}: volatile "
        f"{token_description} token in the static prefix; "
        "dynamic content belongs after the first user message (D8c)"
    )


def prompt_prefix_bytes(prompt: dict[str, Any]) -> int | None:
    """Stable byte prefix length of the leading system message (plan step 3).

    The byte length of the leading ``role: system`` message content, the
    fixed prefix that provider exact-prefix caches address. Returns ``None``
    when the prompt has no leading system message; a missing prefix is omitted
    from usage events, never an error. The metric is evidence for routing
    decisions, not evidence that a local response cache exists (D1).
    """
    messages = prompt.get("messages")
    if isinstance(messages, list) and messages:
        first = messages[0]
        if isinstance(first, dict) and first.get("role") == "system":
            content = first.get("content")
            if isinstance(content, str):
                return len(content.encode("utf-8"))
    return None


def prompt_prefix_estimate_tokens(prompt: dict[str, Any]) -> int | None:
    """Estimated tokens in the leading system prefix using UTF-8 bytes / 4.

    This standard heuristic is routing evidence, not tokenizer output.
    """
    prefix_bytes = prompt_prefix_bytes(prompt)
    if prefix_bytes is None:
        return None
    return prefix_bytes // 4


def _read_provider_response(response: Any, provider: str) -> bytes:
    try:
        body = response.read(MAX_PROVIDER_RESPONSE_BYTES + 1)
    except http.client.IncompleteRead as exc:
        raise ProviderError(
            provider,
            ProviderOutcome.ERROR,
            "incomplete provider response",
            exc,
        ) from exc
    if len(body) > MAX_PROVIDER_RESPONSE_BYTES:
        raise ProviderError(
            provider,
            ProviderOutcome.ERROR,
            f"response exceeds {MAX_PROVIDER_RESPONSE_BYTES} byte limit",
        )
    return body


def _notify_observer(
    callback: Callable[[Mapping[str, Any]], None] | None,
    event: Mapping[str, Any],
) -> None:
    """Keep read-only progress observers outside provider call correctness."""
    if callback is None:
        return
    try:
        callback(event)
    except Exception:
        pass


def _notify_provider_error(
    callback: Callable[[ProviderError], None] | None,
    error: ProviderError,
) -> None:
    """Keep provider-error observers outside provider call correctness."""
    if callback is None:
        return
    try:
        callback(error)
    except Exception:
        pass


def _read_provider_sse(
    response: Any,
    provider: str,
    on_event: Callable[[Mapping[str, Any]], None] | None = None,
) -> tuple[bytes, tuple[dict[str, Any], ...]]:
    """Read one bounded SSE body while exposing complete JSON events as they arrive."""
    body = bytearray()
    pending = bytearray()
    events: list[dict[str, Any]] = []
    saw_done = False
    saw_invalid_event = False
    saw_post_done_data = False
    reader = getattr(response, "read1", None)
    if not callable(reader):
        reader = response.read

    def observe(line: bytes) -> None:
        nonlocal saw_done, saw_invalid_event, saw_post_done_data
        if not line.startswith(b"data:"):
            return
        data = line[len(b"data:") :].strip()
        if not data:
            return
        if data == b"[DONE]":
            saw_done = True
            return
        if saw_done:
            saw_post_done_data = True
            return
        try:
            value = json.loads(data)
        except (UnicodeDecodeError, json.JSONDecodeError):
            saw_invalid_event = True
            return
        if not isinstance(value, dict):
            saw_invalid_event = True
            return
        events.append(value)
        _notify_observer(on_event, value)

    while True:
        try:
            chunk = cast(bytes, reader(min(16 * 1024, MAX_PROVIDER_RESPONSE_BYTES + 1 - len(body))))
        except http.client.IncompleteRead as exc:
            raise ProviderError(
                provider,
                ProviderOutcome.ERROR,
                "incomplete provider response",
                exc,
            ) from exc
        if not chunk:
            break
        _touch_stream_activity()
        body.extend(chunk)
        if len(body) > MAX_PROVIDER_RESPONSE_BYTES:
            raise ProviderError(
                provider,
                ProviderOutcome.ERROR,
                f"response exceeds {MAX_PROVIDER_RESPONSE_BYTES} byte limit",
            )
        pending.extend(chunk)
        while b"\n" in pending:
            index = pending.index(b"\n")
            observe(bytes(pending[:index]).rstrip(b"\r"))
            del pending[: index + 1]
    if pending:
        observe(bytes(pending).rstrip(b"\r"))
    if saw_post_done_data:
        raise ProviderError(
            provider,
            ProviderOutcome.ERROR,
            "malformed response: chat SSE stream contains data after terminal [DONE] event",
        )
    if saw_invalid_event:
        raise ProviderError(
            provider,
            ProviderOutcome.ERROR,
            "malformed response: chat SSE stream contains invalid event data",
        )
    return bytes(body), tuple(events)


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


# Providers without structural refusal fields pass refusal-like prose through as valid content.
class _RawResponse:
    """Parsed /chat/completions response before it becomes a CallResult."""

    __slots__ = ("payload", "latency_s")

    def __init__(self, payload: dict[str, Any], latency_s: float) -> None:
        self.payload = payload
        self.latency_s = latency_s

    def to_result(
        self,
        provider: ProviderConfig,
        prompt: dict[str, Any],
        *,
        retry_after_s: float | None = None,
        account_quota_owner: str | None = None,
    ) -> CallResult:
        try:
            choices = self.payload["choices"]
            choice = choices[0]
            if not isinstance(choice, Mapping):
                raise TypeError("choice must be an object")
            if choice.get("finish_reason") == "content_filter":
                raise ProviderError(
                    provider.name, ProviderOutcome.REFUSAL, "provider content filter refusal"
                )
            message = choice["message"]
            if not isinstance(message, Mapping):
                raise TypeError("message must be an object")
            if message.get("refusal"):
                raise ProviderError(
                    provider.name, ProviderOutcome.REFUSAL, "model refusal marker in response"
                )
            content = message.get("content")
            raw_tool_calls = message.get("tool_calls")
            tool_calls: tuple[dict[str, Any], ...] | None = None
            if isinstance(raw_tool_calls, list) and raw_tool_calls:
                for tool_call in raw_tool_calls:
                    if _tool_call_name(tool_call) is None:
                        raise ProviderError(
                            provider.name,
                            ProviderOutcome.ERROR,
                            "malformed response: tool call without a function name",
                        )
                    try:
                        _tool_call_arguments(tool_call)
                    except ValueError as exc:
                        raise ProviderError(
                            provider.name,
                            ProviderOutcome.ERROR,
                            f"malformed response: {exc}",
                        ) from exc
                tool_calls = tuple(raw_tool_calls)
            if not isinstance(content, str):
                if tool_calls is None:
                    raise ProviderError(
                        provider.name, ProviderOutcome.ERROR, "malformed response: content missing"
                    )
                content = ""
            usage = self.payload.get("usage")
            if not isinstance(usage, dict):
                usage = None
            else:
                cached_tokens = _cached_tokens(usage)
                usage = dict(usage)
                usage.pop("cached_tokens", None)
                if cached_tokens is not None:
                    usage["cached_tokens"] = cached_tokens
            model = self.payload.get("model") or provider.model
            if not isinstance(model, str):
                raise TypeError("model must be a string")
            return CallResult(
                provider=provider.name,
                model=model,
                tier=provider.tier,
                content=content,
                latency_s=self.latency_s,
                usage=usage,
                estimated_cost_usd=_estimate_cost(provider, usage),
                tool_calls=tool_calls,
                retry_after_s=retry_after_s,
                account_quota_owner=account_quota_owner,
                prompt_prefix_bytes=prompt_prefix_bytes(prompt),
                prompt_prefix_tokens_estimate=prompt_prefix_estimate_tokens(prompt),
                provider_cache_hit=_provider_cache_hit(usage),
            )
        except ProviderError:
            raise
        except (AttributeError, IndexError, KeyError, TypeError, ValueError) as exc:
            raise ProviderError(
                provider.name,
                ProviderOutcome.ERROR,
                "malformed response: invalid response fields",
            ) from exc


class _CodexRawResponse(_RawResponse):
    """Parsed codex responses stream: the completed event plus the
    delta-assembled output text (``response.output_text.delta`` events)."""

    __slots__ = ("text",)

    def __init__(self, payload: dict[str, Any], latency_s: float, text: str) -> None:
        super().__init__(payload, latency_s)
        self.text = text

    def to_result(
        self,
        provider: ProviderConfig,
        prompt: dict[str, Any],
        *,
        retry_after_s: float | None = None,
        account_quota_owner: str | None = None,
    ) -> CallResult:
        try:
            usage = _codex_usage(self.payload)
            response = self.payload.get("response")
            answer = _codex_answer(self.payload)
            phase = answer.get("phase") if answer is not None else None
            messages = tuple(
                {
                    "content": "".join(
                        part.get("text", "")
                        for part in item.get("content", [])
                        if isinstance(part, dict) and part.get("type") == "output_text"
                    ),
                    **({"phase": item["phase"]} if "phase" in item else {}),
                }
                for item in (response.get("output", []) if isinstance(response, dict) else [])
                if isinstance(item, dict) and item.get("type") == "message"
            )
            calls = tuple(
                {
                    "id": item.get("call_id", item.get("id")),
                    "type": "function",
                    "function": {
                        "name": item.get("name"),
                        "arguments": item.get("arguments"),
                    },
                }
                for item in (response.get("output", []) if isinstance(response, dict) else [])
                if isinstance(item, dict) and item.get("type") == "function_call"
            )
            for call in calls:
                if _tool_call_name(call) is None:
                    raise ValueError("function call has no name")
                _tool_call_arguments(call)
            model = provider.model
            if isinstance(response, dict) and isinstance(response.get("model"), str):
                model = response["model"]
            return CallResult(
                provider=provider.name,
                model=model,
                tier=provider.tier,
                content=self.text,
                assistant_phase=phase if phase in {"commentary", "final_answer"} else None,
                assistant_messages=messages,
                tool_calls=calls or None,
                latency_s=self.latency_s,
                usage=usage,
                estimated_cost_usd=_estimate_cost(provider, usage),
                retry_after_s=retry_after_s,
                account_quota_owner=account_quota_owner,
                prompt_prefix_bytes=prompt_prefix_bytes(prompt),
                prompt_prefix_tokens_estimate=prompt_prefix_estimate_tokens(prompt),
                provider_cache_hit=_provider_cache_hit(usage),
            )
        except ProviderError:
            raise
        except (AttributeError, IndexError, KeyError, TypeError, ValueError) as exc:
            raise ProviderError(
                provider.name,
                ProviderOutcome.ERROR,
                "malformed response: invalid response fields",
            ) from exc


def _provider_cache_hit(usage: dict[str, Any] | None) -> bool | None:
    """Provider-reported cache-hit for one completion, or None when unknown.

    True when the normalized cached-token count is positive; False when the
    provider reports a zero count; None when cache evidence is absent. This
    records what the provider reports, the router always requests
    ``cache=False`` and never serves from a local response cache (D1).
    """
    if not isinstance(usage, dict):
        return None
    cached_tokens = _cached_tokens(usage)
    if cached_tokens is None:
        return None
    return cached_tokens > 0


def _cached_tokens(usage: dict[str, Any] | None) -> int | None:
    """Return the first valid cached-token count in provider-shape order."""
    if not isinstance(usage, dict):
        return None
    for details_key in ("prompt_tokens_details", "input_tokens_details"):
        details = usage.get(details_key)
        if isinstance(details, dict):
            cached_tokens = details.get("cached_tokens")
            if (
                isinstance(cached_tokens, int)
                and not isinstance(cached_tokens, bool)
                and cached_tokens >= 0
            ):
                return cached_tokens
    for key in ("cache_read_input_tokens", "cached_tokens"):
        cached_tokens = usage.get(key)
        if (
            isinstance(cached_tokens, int)
            and not isinstance(cached_tokens, bool)
            and cached_tokens >= 0
        ):
            return cached_tokens
    return None


_ACCOUNT_QUOTA_OWNER_KEYS = ("quota_owner", "account_quota_owner", "account_quota")


def _account_quota_owner(body: str, api_key: str) -> str | None:
    """Provider-reported account-quota owner from an error body, else None.

    Parses an OpenAI-compatible error payload for allowlisted quota-owner
    fields at the top level, under ``error``, or under ``error.rate_limit``
    (``quota_owner`` / ``account_quota_owner`` / ``account_quota``, plus
    ``rate_limit.scope``). The extracted value is redacted like any other
    provider text. Returns ``None`` when the provider does not report one; a
    missing owner never breaks the call or the usage event (plan step 3).
    """
    try:
        payload = json.loads(body)
    except (json.JSONDecodeError, ValueError):
        return None
    if not isinstance(payload, dict):
        return None
    candidates: list[dict[str, Any]] = [payload]
    error = payload.get("error")
    if isinstance(error, dict):
        candidates.append(error)
        rate_limit = error.get("rate_limit")
        if isinstance(rate_limit, dict):
            candidates.append(rate_limit)
    for candidate in candidates:
        keys: tuple[str, ...] = _ACCOUNT_QUOTA_OWNER_KEYS
        if candidate is not error and candidate is not payload:
            keys = (*keys, "scope")
        for key in keys:
            value = candidate.get(key)
            if isinstance(value, str) and value.strip():
                owner = _redact_error_text(value.strip(), api_key)
                return owner if owner != _REDACTED else None
    return None


def _usage_token_count(value: Any, key: str) -> float:
    if value is None:
        return 0.0
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ValueError(f"usage.{key} must be numeric")
    if not math.isfinite(value) or value < 0:
        raise ValueError(f"usage.{key} must be finite and non-negative")
    return float(value)


def _estimate_cost(provider: ProviderConfig, usage: dict[str, Any] | None) -> float:
    if not usage:
        return 0.0
    prompt = 0.0
    for key in ("prompt_tokens", "input_tokens"):
        if key in usage and usage[key] is not None:
            prompt = _usage_token_count(usage[key], key)
            break
    completion = 0.0
    for key in ("completion_tokens", "output_tokens"):
        if key in usage and usage[key] is not None:
            completion = _usage_token_count(usage[key], key)
            break
    cached = 0.0
    raw_cached: tuple[str, Any] | None = None
    for key in ("cached_tokens", "cached_input_tokens"):
        if key in usage and usage[key] is not None:
            raw_cached = (key, usage[key])
            break
    if raw_cached is None:
        details = usage.get("prompt_tokens_details")
        if (
            isinstance(details, Mapping)
            and "cached_tokens" in details
            and details["cached_tokens"] is not None
        ):
            raw_cached = ("prompt_tokens_details.cached_tokens", details["cached_tokens"])
    if raw_cached is not None:
        cached = min(_usage_token_count(raw_cached[1], raw_cached[0]), prompt)
    if provider.price_per_1m_cached_in > 0 and cached > 0:
        return (
            (prompt - cached) / 1_000_000 * provider.price_per_1m_in
            + cached / 1_000_000 * provider.price_per_1m_cached_in
            + completion / 1_000_000 * provider.price_per_1m_out
        )
    return (
        prompt / 1_000_000 * provider.price_per_1m_in
        + completion / 1_000_000 * provider.price_per_1m_out
    )


def _tool_call_name(tool_call: Any) -> str | None:
    """Return the function name of an OpenAI-shaped tool call, else None."""
    if not isinstance(tool_call, dict):
        return None
    function = tool_call.get("function")
    if isinstance(function, dict) and type(function.get("name")) is str:
        name = function["name"]
    elif type(tool_call.get("name")) is str:
        name = tool_call["name"]
    else:
        return None
    return name if name.strip() else None


def tool_call_arguments(tool_call: Any) -> dict[str, Any] | None:
    """Return parsed tool-call arguments, or None when empty or missing.

    Only genuinely empty/missing arguments map to ``{}`` at the DSPy boundary;
    present-but-malformed arguments raise ``ValueError`` so the caller rejects
    the tool call fail-closed instead of silently dropping them.
    """
    if not isinstance(tool_call, Mapping):
        raise ValueError("tool call must be an object")
    function = tool_call.get("function")
    function = function if isinstance(function, Mapping) else {}
    raw = function.get("arguments", tool_call.get("arguments", ""))
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return None
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except (json.JSONDecodeError, RecursionError) as exc:
            raise ValueError(f"tool call arguments are not valid JSON: {raw[:80]!r}") from exc
    elif isinstance(raw, Mapping):
        parsed = dict(raw)
    else:
        raise ValueError(f"tool call arguments must be a JSON object, got {type(raw).__name__}")
    if not isinstance(parsed, dict):
        raise ValueError(f"tool call arguments must be a JSON object, got {type(parsed).__name__}")
    return parsed


_tool_call_arguments = tool_call_arguments


def _redact_error_text(message: str, api_key: str) -> str:
    """Remove credentials while retaining safe provider diagnostics."""
    redacted = message.replace(api_key, _REDACTED) if api_key else message
    return _URL_CREDENTIALS_RE.sub(r"\g<scheme>" + _REDACTED + "@", redacted)


_DURATION_TOKEN_RE = re.compile(r"(\d+(?:\.\d+)?)(ms|s|m|h|d)", re.IGNORECASE)
_DURATION_FULL_RE = re.compile(r"^(?:\d+(?:\.\d+)?(?:ms|s|m|h|d))+$", re.IGNORECASE)
_DURATION_UNITS_S: Mapping[str, float] = {
    "ms": 0.001,
    "s": 1.0,
    "m": 60.0,
    "h": 3600.0,
    "d": 86400.0,
}
_NUMERIC_DELAY_RE = re.compile(r"^\d+(?:\.\d+)?$")


def _header_values(headers: Any, name: str) -> list[str]:
    """Read all string values for *name* case-insensitively."""
    raw_values: Sequence[Any] | None
    get_all = getattr(headers, "get_all", None)
    if callable(get_all):
        raw_values = cast(Sequence[Any] | None, get_all(name))
    elif isinstance(headers, Mapping):
        folded = name.casefold()
        matched = [v for k, v in headers.items() if isinstance(k, str) and k.casefold() == folded]
        raw_values = matched if matched else None
    else:
        raw_values = None
    if not raw_values:
        return []
    return [value for value in raw_values if isinstance(value, str)]


def _parse_http_date_delay(value: str) -> float | None:
    comma_count = value.count(",")
    if comma_count > 1 or (comma_count == 1 and not re.match(r"^[A-Za-z]+,\s", value)):
        return None
    try:
        retry_at = parsedate_to_datetime(value)
    except (IndexError, OverflowError, TypeError, ValueError):
        return None
    if retry_at.tzinfo is None:
        retry_at = retry_at.replace(tzinfo=UTC)
    delay = retry_at.timestamp() - time.time()
    if not math.isfinite(delay):
        return None
    return max(0.0, delay)


def _parse_iso_timestamp_delay(value: str) -> float | None:
    if "T" not in value and "t" not in value and "-" not in value:
        return None
    normalized = value[:-1] + "+00:00" if value.endswith(("Z", "z")) else value
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    delay = parsed.timestamp() - time.time()
    if not math.isfinite(delay):
        return None
    return max(0.0, delay)


def _parse_duration_seconds(value: str) -> float | None:
    stripped = value.strip()
    if not stripped:
        return None
    if _NUMERIC_DELAY_RE.match(stripped):
        return _finite_nonnegative_float(stripped)
    if _DURATION_FULL_RE.match(stripped):
        total = 0.0
        for amount_str, unit in _DURATION_TOKEN_RE.findall(stripped):
            amount = _finite_nonnegative_float(amount_str)
            if amount is None:
                return None
            total += amount * _DURATION_UNITS_S[unit.lower()]
        return total if math.isfinite(total) else None
    return None


def _epoch_to_delay(raw_epoch: float, *, allow_relative: bool) -> float | None:
    if not math.isfinite(raw_epoch) or raw_epoch < 0:
        return None
    if raw_epoch >= 1e14:
        return max(0.0, raw_epoch / 1_000_000.0 - time.time())
    if raw_epoch >= 1e11:
        return max(0.0, raw_epoch / 1_000.0 - time.time())
    if allow_relative and raw_epoch < 1e9:
        return raw_epoch
    return max(0.0, raw_epoch - time.time())


def _parse_reset_value(candidate: Any, *, allow_relative: bool = False) -> float | None:
    if isinstance(candidate, bool):
        return None
    if isinstance(candidate, int | float):
        parsed = _finite_nonnegative_float(candidate)
        if parsed is None:
            return None
        if not allow_relative and parsed == 0:
            return None
        return _epoch_to_delay(parsed, allow_relative=allow_relative)
    if not isinstance(candidate, str):
        return None
    stripped = candidate.strip()
    if not stripped:
        return None
    if _NUMERIC_DELAY_RE.match(stripped):
        parsed = _finite_nonnegative_float(stripped)
        if parsed is None or (not allow_relative and parsed == 0):
            return None
        return _epoch_to_delay(parsed, allow_relative=allow_relative)
    if allow_relative:
        duration = _parse_duration_seconds(stripped)
        if duration is not None:
            return duration
    iso_delay = _parse_iso_timestamp_delay(stripped)
    if iso_delay is not None:
        return iso_delay
    return _parse_http_date_delay(stripped)


def _header_single(headers: Any, name: str) -> str | None:
    values = _header_values(headers, name)
    if len(values) != 1:
        return None
    stripped = values[0].strip()
    return stripped or None


def _header_zero_remaining(headers: Any, name: str) -> bool:
    raw = _header_single(headers, name)
    if raw is None:
        return False
    parsed = _finite_nonnegative_float(raw)
    return parsed is not None and parsed == 0.0


def _header_full_used(headers: Any, name: str) -> bool:
    raw = _header_single(headers, name)
    if raw is None:
        return False
    parsed = _finite_nonnegative_float(raw)
    return parsed is not None and parsed >= 100.0


def _parse_rate_limit_headers(headers: Any) -> float | None:
    """Extract reset delay from provider rate-limit headers when Retry-After is absent."""
    # 1. Codex headers (primary/secondary windows).
    codex_exhausted: list[float] = []
    codex_any: list[float] = []
    for scope in ("primary", "secondary"):
        raw_after = _header_single(headers, f"x-codex-{scope}-reset-after-seconds")
        delay = _parse_duration_seconds(raw_after) if raw_after is not None else None
        if delay is None:
            raw_at = _header_single(headers, f"x-codex-{scope}-reset-at")
            if raw_at is not None:
                delay = _parse_reset_value(raw_at, allow_relative=False)
        if delay is not None:
            codex_any.append(delay)
            if _header_full_used(headers, f"x-codex-{scope}-used-percent"):
                codex_exhausted.append(delay)
    if codex_exhausted:
        return max(codex_exhausted)
    if codex_any:
        return max(codex_any)

    # 2. Anthropic ratelimit headers.
    anthropic_pairs = (
        ("anthropic-ratelimit-requests-reset", "anthropic-ratelimit-requests-remaining"),
        ("anthropic-ratelimit-tokens-reset", "anthropic-ratelimit-tokens-remaining"),
        ("anthropic-ratelimit-input-tokens-reset", "anthropic-ratelimit-input-tokens-remaining"),
        ("anthropic-ratelimit-output-tokens-reset", "anthropic-ratelimit-output-tokens-remaining"),
        ("anthropic-ratelimit-unified-reset", None),
    )
    exhausted: list[float] = []
    fallback: list[float] = []
    for reset_hdr, remaining_hdr in anthropic_pairs:
        raw = _header_single(headers, reset_hdr)
        if raw is None:
            continue
        delay = _parse_reset_value(raw, allow_relative=True)
        if delay is None:
            continue
        fallback.append(delay)
        if remaining_hdr is not None and _header_zero_remaining(headers, remaining_hdr):
            exhausted.append(delay)
    if exhausted:
        return max(exhausted)
    if fallback:
        return max(fallback)

    # 3. Standard / OpenAI / OpenRouter x-ratelimit-reset-* headers.
    standard_pairs = (
        ("x-ratelimit-reset-requests", "x-ratelimit-remaining-requests"),
        ("x-ratelimit-reset-tokens", "x-ratelimit-remaining-tokens"),
        ("x-ratelimit-reset", "x-ratelimit-remaining"),
        ("ratelimit-reset", "ratelimit-remaining"),
    )
    for reset_hdr, remaining_hdr in standard_pairs:
        raw = _header_single(headers, reset_hdr)
        if raw is None:
            continue
        delay = _parse_reset_value(raw, allow_relative=True)
        if delay is None:
            continue
        fallback.append(delay)
        if _header_zero_remaining(headers, remaining_hdr):
            exhausted.append(delay)
    if exhausted:
        return max(exhausted)
    if fallback:
        return max(fallback)
    return None


def _parse_retry_after(headers: Any) -> float | None:
    """Parse Retry-After (int/float seconds or HTTP-date) or rate-limit reset headers."""
    values = _header_values(headers, "Retry-After")
    if values:
        if len(values) != 1:
            return None
        value = values[0].strip()
        if not value:
            return None
        if _NUMERIC_DELAY_RE.match(value):
            return _finite_nonnegative_float(value)
        return _parse_http_date_delay(value)
    return _parse_rate_limit_headers(headers)


_BODY_RETRY_AFTER_RELATIVE_KEYS = (
    "retry_after",
    "retry_after_s",
    "reset_after",
    "reset_after_s",
    "resets_in_seconds",
    "reset_in_seconds",
    "retryAfter",
    "retryAfterSeconds",
    "resetAfterSeconds",
)
_BODY_RETRY_AFTER_AT_KEYS = (
    "reset_at",
    "resets_at",
    "resetAt",
    "resetsAt",
    "reset_time",
    "resetTime",
)


def _body_retry_after(message: str | Mapping[str, Any]) -> float | None:
    """Read a bounded reset delay from a provider's structured error body."""
    if isinstance(message, Mapping):
        payload: Any = message
    else:
        try:
            payload = json.loads(message)
        except (json.JSONDecodeError, ValueError, TypeError):
            return None

    pending: list[Any] = [payload]
    while pending:
        value = pending.pop()
        if isinstance(value, Mapping):
            for key in _BODY_RETRY_AFTER_RELATIVE_KEYS:
                candidate = value.get(key)
                if isinstance(candidate, bool):
                    continue
                if isinstance(candidate, int | float):
                    delay = _finite_nonnegative_float(candidate)
                    if delay is not None:
                        return delay
                elif isinstance(candidate, str) and candidate.strip():
                    delay = _parse_duration_seconds(candidate)
                    if delay is not None:
                        return delay
            for key in _BODY_RETRY_AFTER_AT_KEYS:
                candidate = value.get(key)
                if candidate is None:
                    continue
                delay = _parse_reset_value(candidate, allow_relative=False)
                if delay is not None:
                    return delay
            pending.extend(value.values())
        elif isinstance(value, list):
            pending.extend(value)
    return None


def _finite_nonnegative_float(value: Any) -> float | None:
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(parsed) or parsed < 0:
        return None
    return parsed


class _SanitizedHTTPError(Exception):
    """HTTP failure cause without a request URL or response body."""

    def __init__(self, status: int, reason: str) -> None:
        super().__init__(f"HTTP Error {status}: {reason}")
        self.status = status


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Fail-closed: a provider completion endpoint must never redirect.

    urllib would otherwise replay the original request headers — including the
    Authorization Bearer — against the redirect target, bypassing the
    loopback/https transport guard. ``redirect_request`` raises an ``HTTPError``
    carrying the 3xx status so the caller classifies it as a ``ProviderError``
    and no follow-up request is ever made.
    """

    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: Any,
        code: int,
        msg: str,
        headers: Any,
        newurl: str,
    ) -> urllib.request.Request:
        raise urllib.error.HTTPError(
            req.full_url,
            code,
            "provider completion endpoints must not redirect",
            headers,
            fp,
        )


# --------------------------------------------------------------------------- #
# Codex-ChatGPT responses adapter (protocol CODEX_RESPONSES)
# --------------------------------------------------------------------------- #

# In-stream error-event classification (probed live against
# https://chatgpt.com/backend-api/codex/responses): service outages are
# retryable (existing cooldown machinery); model/parameter problems are
# permanent config errors (disable the provider, never retry); a narrowly
# evidenced invalid_prompt policy flag is caller-recoverable, while ordinary
# content refusals fall through like any other refusal.
_RETRYABLE_CODEX_ERROR_MARKERS = (
    "service_unavailable",
    "server_is_overloaded",
    "overloaded",
    "unavailable",
    "rate_limit",
    "429",
)
_CONFIG_CODEX_ERROR_MARKERS = (
    "model_not_found",
    "model not found",
    "not found",
    "unsupported_model",
    "unsupported model",
    "unknown model",
    "unsupported_parameter",
    "unsupported parameter",
    "invalid_parameter",
    "invalid parameter",
)
_CODEX_CONFIG_TEXT_MARKERS = (
    "model_not_found",
    "model not found",
    "not found",
    "model does not exist",
    "unsupported model",
    "unknown model",
    "unsupported parameter",
    "invalid parameter",
)
_REFUSAL_CODEX_ERROR_MARKERS = ("content_policy", "refus")
_ERROR_TOKEN_RE = re.compile(r"[^a-z0-9]+")


def _codex_input_item(message: Mapping[str, Any]) -> dict[str, Any]:
    """One chat message -> one Responses-API input item (input_text parts).

    The system role maps to ``developer``; string content becomes an
    ``input_text`` part; list content (already OpenAI-shaped parts) passes
    through unchanged.
    """
    role = message.get("role", "user")
    if role == "system":
        role = "developer"
    content = message.get("content")
    if isinstance(content, str):
        part_type = "output_text" if role == "assistant" else "input_text"
        parts = [{"type": part_type, "text": content}]
    elif isinstance(content, list):
        # Normalize chat-shaped parts: the responses endpoint requires
        # ``input_text`` on user/developer turns and ``output_text`` on
        # assistant turns (live-verified: the backend rejects input_text on
        # assistant items). Non-dict parts are dropped so a malformed item
        # can never poison the request.
        part_type = "output_text" if role == "assistant" else "input_text"
        parts = []
        for part in content:
            if not isinstance(part, Mapping):
                continue
            if part.get("type") in ("text", "output_text", "input_text"):
                parts.append({"type": part_type, "text": part.get("text", "")})
            else:
                parts.append(dict(part))
    else:
        parts = []
    item = {"role": role, "content": parts}
    if role == "assistant" and message.get("phase") in {"commentary", "final_answer"}:
        item["phase"] = message["phase"]
    return item


def _is_summary_control_prompt(messages: Any) -> bool:
    if not isinstance(messages, list) or not messages:
        return False
    final = messages[-1]
    return (
        isinstance(final, Mapping)
        and final.get("role") == "user"
        and isinstance(final.get("content"), str)
        and final["content"].startswith("<cambium-summary-control>\n")
    )


def _should_replay_native_tools(prompt: Mapping[str, Any]) -> bool:
    tools = prompt.get("tools")
    return (isinstance(tools, list) and bool(tools)) or _is_summary_control_prompt(
        prompt.get("messages")
    )


def _parse_canonical_tool_call_message(message: Mapping[str, Any]) -> list[dict[str, Any]] | None:
    if message.get("role") != "assistant" or message.get("tool_calls"):
        return None
    content = message.get("content")
    if not isinstance(content, str) or not content.startswith("{"):
        return None
    try:
        parsed = json.loads(content)
    except (json.JSONDecodeError, RecursionError):
        return None
    if (
        not isinstance(parsed, dict)
        or parsed.get("type") != "tool_call"
        or not isinstance(parsed.get("calls"), list)
        or not parsed["calls"]
    ):
        return None
    calls: list[dict[str, Any]] = []
    for entry in parsed["calls"]:
        if (
            not isinstance(entry, dict)
            or not isinstance(entry.get("name"), str)
            or not entry["name"]
            or not isinstance(entry.get("arguments"), dict)
        ):
            return None
        calls.append(entry)
    return calls


def _paired_tool_observations(
    messages: Sequence[Any], start_index: int, calls: Sequence[Mapping[str, Any]]
) -> list[str] | None:
    if start_index + len(calls) > len(messages):
        return None
    observations: list[str] = []
    for offset, call in enumerate(calls):
        obs = messages[start_index + offset]
        if not isinstance(obs, Mapping) or obs.get("role") != "user":
            return None
        obs_content = obs.get("content")
        if not isinstance(obs_content, str):
            return None
        expected_prefix = f"tool {call['name']} ok="
        if not (obs_content.startswith(expected_prefix) or obs_content.startswith("not executed:")):
            return None
        observations.append(obs_content)
    return observations


def _unwrap_canonical_finish_content(message: Mapping[str, Any]) -> str | None:
    if message.get("role") != "assistant":
        return None
    content = message.get("content")
    if not isinstance(content, str) or not content.startswith("{"):
        return None
    try:
        parsed = json.loads(content)
    except (json.JSONDecodeError, RecursionError):
        return None
    if (
        isinstance(parsed, dict)
        and parsed.get("type") == "finish"
        and isinstance(parsed.get("summary"), str)
        and parsed["summary"].strip()
    ):
        return parsed["summary"]
    return None


def _chat_wire_messages(messages: list[Any], *, replay_native_tools: bool) -> list[Any]:
    result: list[Any] = []
    index = 0
    total = len(messages)
    while index < total:
        message = messages[index]
        if not isinstance(message, Mapping):
            result.append(message)
            index += 1
            continue
        if replay_native_tools:
            calls = _parse_canonical_tool_call_message(message)
            if calls is not None:
                observations = _paired_tool_observations(messages, index + 1, calls)
                if observations is not None:
                    wire_calls = []
                    tool_messages = []
                    for call_idx, (call, obs_text) in enumerate(
                        zip(calls, observations, strict=True)
                    ):
                        call_id = f"call_{index}_{call_idx}"
                        wire_calls.append(
                            {
                                "id": call_id,
                                "type": "function",
                                "function": {
                                    "name": call["name"],
                                    "arguments": json.dumps(
                                        call["arguments"],
                                        separators=(",", ":"),
                                        sort_keys=True,
                                    ),
                                },
                            }
                        )
                        tool_messages.append(
                            {
                                "role": "tool",
                                "tool_call_id": call_id,
                                "content": obs_text,
                            }
                        )
                    result.append({"role": "assistant", "content": "", "tool_calls": wire_calls})
                    result.extend(tool_messages)
                    index += 1 + len(calls)
                    continue
            finish_text = _unwrap_canonical_finish_content(message)
            if finish_text is not None:
                cleaned = {key: value for key, value in message.items() if key != "phase"}
                cleaned["content"] = finish_text
                result.append(cleaned)
                index += 1
                continue
        result.append({key: value for key, value in message.items() if key != "phase"})
        index += 1
    return result


def _codex_wire_input_items(
    messages: list[Any], *, replay_native_tools: bool
) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    index = 0
    total = len(messages)
    while index < total:
        message = messages[index]
        if not isinstance(message, Mapping):
            index += 1
            continue
        if replay_native_tools:
            calls = _parse_canonical_tool_call_message(message)
            if calls is not None:
                observations = _paired_tool_observations(messages, index + 1, calls)
                if observations is not None:
                    for call_idx, call in enumerate(calls):
                        items.append(
                            {
                                "type": "function_call",
                                "call_id": f"call_{index}_{call_idx}",
                                "name": call["name"],
                                "arguments": json.dumps(
                                    call["arguments"],
                                    separators=(",", ":"),
                                    sort_keys=True,
                                ),
                            }
                        )
                    for call_idx, obs_text in enumerate(observations):
                        items.append(
                            {
                                "type": "function_call_output",
                                "call_id": f"call_{index}_{call_idx}",
                                "output": obs_text,
                            }
                        )
                    index += 1 + len(calls)
                    continue
            finish_text = _unwrap_canonical_finish_content(message)
            if finish_text is not None:
                items.append(_codex_input_item({**message, "content": finish_text}))
                index += 1
                continue
        items.append(_codex_input_item(message))
        index += 1
    return items


def _strip_embedded_tool_schema(prompt: Mapping[str, Any]) -> dict[str, Any]:
    """Remove the textual schema and JSON fallback prose from a native-tool request copy.

    Worker prompts retain the schema and textual fallback for text-only
    providers. Native providers receive the same schemas through the top-level
    function tools, so sending the serialized copy or JSON fallback instructions
    in the system message would duplicate schemas and teach JSON-text tool calls.
    The input prompt stays unchanged because one router call can retry it on a
    text-only fallback provider. Tool-less CAST summary requests may also carry
    the worker's embedded schema. Other tool-less requests retain that schema
    for textual action replay.
    """
    tools = prompt.get("tools")
    messages = prompt.get("messages")
    if not isinstance(messages, list) or not messages:
        return dict(prompt)
    first = messages[0]
    if not isinstance(first, Mapping) or first.get("role") not in {"system", "developer"}:
        return dict(prompt)
    content = first.get("content")
    if not isinstance(content, str):
        return dict(prompt)
    if isinstance(tools, list):
        schemas = [json.dumps(tools, sort_keys=True)]
    elif "tools" not in prompt:
        if not _is_summary_control_prompt(messages):
            return dict(prompt)
        # CAST summaries omit top-level tools but inherit the worker system
        # head. Match only the worker's current permission-filtered schemas.
        worker_schemas = copy.deepcopy(TOOL_SCHEMAS)
        git_tool = next((tool for tool in worker_schemas if tool.get("name") == "git_op"), None)
        if git_tool is None:
            return dict(prompt)
        try:
            op_enum = git_tool["parameters"]["properties"]["op"]["enum"]
        except (KeyError, TypeError):
            return dict(prompt)
        if not isinstance(op_enum, list):
            return dict(prompt)
        # Mirrors worker.INSPECTION_GIT_OPS; a schema drift merely stops matching.
        git_tool["parameters"]["properties"]["op"]["enum"] = [
            operation for operation in op_enum if operation in {"status", "diff", "log"}
        ]
        schema_variants = (
            worker_schemas,
            [tool for tool in worker_schemas if tool.get("name") != "run_shell"],
        )
        schemas = [json.dumps(schema, sort_keys=True) for schema in schema_variants]
    else:
        return dict(prompt)
    updated = content
    for schema in schemas:
        suffix = f"\n{schema}"
        if updated.endswith(suffix):
            updated = updated[: -len(suffix)]
            break
        if updated == schema:
            updated = ""
            break
    if (isinstance(tools, list) and tools) or updated != content:
        updated = adapt_system_prompt_for_native_tools(updated)
    if updated == content:
        return dict(prompt)
    first_copy = dict(first)
    first_copy["content"] = updated
    copied_messages = list(messages)
    copied_messages[0] = first_copy
    return {**prompt, "messages": copied_messages}


def _codex_tools(tools: Any) -> list[dict[str, Any]]:
    """Convert Cambium's canonical flat tool schema to Responses function tools."""
    if not isinstance(tools, list):
        return []
    converted: list[dict[str, Any]] = []
    for index, tool in enumerate(tools):
        if not isinstance(tool, Mapping) or not isinstance(tool.get("name"), str):
            # A dropped definition would silently shrink the advertised action
            # surface; corruption must fail the request instead.
            raise ValueError(f"malformed tool definition at index {index}")
        item: dict[str, Any] = {"type": "function", "name": tool["name"]}
        for key in ("description", "parameters"):
            value = tool.get(key)
            if value is not None:
                item[key] = value
        converted.append(item)
    return converted


def _chat_wire_tools(tools: list[Any]) -> list[dict[str, Any]]:
    """Convert the canonical flat tool schema to chat-completions tools.

    The chat counterpart of :func:`_codex_tools`: same fail-closed rule for
    malformed definitions.
    """
    wire_tools: list[dict[str, Any]] = []
    for index, tool in enumerate(tools):
        if not isinstance(tool, dict) or not isinstance(tool.get("name"), str):
            raise ValueError(f"malformed tool definition at index {index}")
        wire_tools.append(
            {
                "type": "function",
                "function": {
                    "name": tool["name"],
                    "description": tool.get("description", ""),
                    "parameters": tool.get(
                        "parameters", {"type": "object", "properties": {}}
                    ),
                },
            }
        )
    return wire_tools


_CODEX_AGENT_TOOL_NAMES = frozenset(
    schema["name"] for schema in TOOL_SCHEMAS if schema["name"] != "run_shell"
)


def _codex_agent_tools(tools: list[dict[str, Any]]) -> bool:
    """Return whether ``tools`` is Cambium's worker action surface.

    ``run_shell`` is the only permission-dependent schema. The remaining
    canonical tools are always exposed together by the worker, so exact name
    matching keeps native control actions scoped to Cambium agent turns rather
    than every generic Codex request that happens to define a function.
    """
    names = frozenset(tool.get("name") for tool in tools)
    return names in {_CODEX_AGENT_TOOL_NAMES, _CODEX_AGENT_TOOL_NAMES | {"run_shell"}}


def _codex_request_body(
    provider: ProviderConfig, prompt: dict[str, Any], *, model: str | None = None
) -> dict[str, Any]:
    """Convert a chat-completions prompt to the codex Responses-API request body.

    The endpoint requires the Responses shape — ``input`` as a list of
    ``{role, content: [{type: "input_text", text}]}`` items, ``store: false``,
    ``stream: true`` — and rejects chat extras (``max_output_tokens``, bare
    string input). Only the documented fields are emitted: prompt extras
    (``max_tokens`` etc.) never leak into the body.

    The body serializes deterministically: fixed insertion order, no per-call
    timestamps or request ids, and a byte-stable leading ``developer`` item
    for the system prompt, so the request head cannot churn the provider's
    exact-prefix cache key (D8c). The caller must also preserve already-sent
    conversation items between context folds; a stable head alone is not proof
    of growing-prefix cache continuity (see module docstring).
    """
    if provider.supports_native_tools:
        prompt = _strip_embedded_tool_schema(prompt)
    body: dict[str, Any] = {
        "model": model or provider.model,
        "input": [],
        "store": False,
        "stream": True,
    }
    messages = prompt.get("messages")
    if isinstance(messages, list):
        replay_native = provider.supports_native_tools and _should_replay_native_tools(prompt)
        body["input"] = _codex_wire_input_items(messages, replay_native_tools=replay_native)
    if provider.supports_native_tools:
        tools = _codex_tools(prompt.get("tools"))
        if tools:
            body["tools"] = tools
            if _codex_agent_tools(tools):
                controls = [
                    {**tool, "strict": True}
                    for tool in _codex_tools(list(NATIVE_CONTROL_TOOL_SCHEMAS))
                ]
                body["tools"] = [*tools, *controls]
                body["tool_choice"] = prompt.get("tool_choice", "required")
            elif prompt.get("tool_choice") is not None:
                body["tool_choice"] = prompt["tool_choice"]
    if provider.reasoning_effort:
        body["reasoning"] = {"effort": provider.reasoning_effort}
    return body


def _codex_usage(completed: dict[str, Any]) -> dict[str, Any] | None:
    """Normalize Responses-API usage to the chat-shape usage used downstream.

    The ``response.completed`` payload reports ``input_tokens``/``output_tokens``
    with ``input_tokens_details``/``output_tokens_details``; the cost estimate
    and cache-hit extraction read the chat shape (``prompt_tokens``/
    ``completion_tokens``, ``prompt_tokens_details.cached_tokens``), so the
    normalized dict carries both plus top-level ``cached_tokens``.
    """
    response = completed.get("response")
    usage = response.get("usage") if isinstance(response, dict) else completed.get("usage")
    if not isinstance(usage, dict):
        return None
    cached_tokens = _cached_tokens(usage)
    normalized: dict[str, Any] = {
        "prompt_tokens": usage.get("input_tokens"),
        "completion_tokens": usage.get("output_tokens"),
    }
    input_details = usage.get("input_tokens_details")
    if isinstance(input_details, dict):
        normalized["prompt_tokens_details"] = dict(input_details)
        if cached_tokens is not None:
            normalized["prompt_tokens_details"]["cached_tokens"] = cached_tokens
        normalized["input_tokens_details"] = dict(input_details)
    output_details = usage.get("output_tokens_details")
    if isinstance(output_details, dict):
        normalized["output_tokens_details"] = dict(output_details)
    if usage.get("total_tokens") is not None:
        normalized["total_tokens"] = usage["total_tokens"]
    if cached_tokens is not None:
        normalized["cached_tokens"] = cached_tokens
    return normalized


def _codex_stream_error(
    provider: ProviderConfig, error: Mapping[str, Any], access_token: str
) -> ProviderError:
    """Classify one in-stream codex error object into a ProviderError."""
    raw_text = json.dumps(error, default=str)
    redacted_text = _redact_error_text(raw_text, access_token)
    retry_after_s = _body_retry_after(error)
    account_quota_owner = _account_quota_owner(raw_text, access_token)
    if _sandbox_restriction_detected(error):
        outcome: ProviderOutcome | None = ProviderOutcome.SANDBOX_RESTRICTED
    elif _codex_config_400(error):
        outcome = ProviderOutcome.CONFIG_ERROR
    else:
        outcome = _structured_http_outcome(error)
        if outcome is None:
            outcome = _structured_error_outcome(
                error,
                policy_outcome=ProviderOutcome.REFUSAL,
                strict_prompt_flag=True,
            )
    if outcome is None:
        lowered = _error_message_text(error).casefold()
        if any(marker in lowered for marker in _QUOTA_TEXT_MARKERS):
            outcome = ProviderOutcome.QUOTA
        elif any(marker in lowered for marker in _RATE_LIMIT_TEXT_MARKERS):
            outcome = ProviderOutcome.RATE_LIMITED
        else:
            outcome = _keyword_codex_outcome(_error_message_text(error))
    return ProviderError(
        provider.name,
        outcome,
        f"codex stream error: {redacted_text[:300]}",
        retry_after_s=retry_after_s,
        account_quota_owner=account_quota_owner,
    )


def _codex_answer(payload: Mapping[str, Any]) -> dict[str, Any] | None:
    """Select the answer item, not a concatenation of commentary and answer."""
    response = payload.get("response", {})
    output = response.get("output", []) if isinstance(response, dict) else []
    messages = [item for item in output if isinstance(item, dict) and item.get("type") == "message"]
    final = [item for item in messages if item.get("phase") == "final_answer"]
    return (final or messages)[-1] if messages else None


def _parse_codex_sse(
    provider: ProviderConfig, stream: str, access_token: str
) -> tuple[dict[str, Any], str, ProviderError | None]:
    """Parse a codex SSE stream into (completed event, assembled text, error).

    Text is assembled from ``response.output_text.delta`` events; the final
    ``response.completed`` event carries the full response incl. usage. An
    in-stream ``error`` or ``response.failed`` event short-circuits with a
    classified ``ProviderError``; a stream that ends without completion is
    malformed.
    """
    text_parts: dict[str, list[str]] = {}
    output_items: dict[str, dict[str, Any]] = {}
    completed: dict[str, Any] | None = None
    stream_error: ProviderError | None = None
    for line in stream.splitlines():
        if not line.startswith("data:"):
            continue
        data = line[len("data:") :].strip()
        if not data or data == "[DONE]":
            continue
        try:
            event = json.loads(data)
        except json.JSONDecodeError:
            continue
        if not isinstance(event, dict):
            continue
        event_type = event.get("type")
        if event_type == "response.output_text.delta":
            delta = event.get("delta")
            if isinstance(delta, str):
                key = str(event.get("item_id", event.get("output_index", 0)))
                text_parts.setdefault(key, []).append(delta)
        elif event_type in {"response.output_item.added", "response.output_item.done"}:
            item = event.get("item")
            if isinstance(item, dict) and item.get("type") in {"message", "function_call"}:
                key = str(item.get("id", event.get("output_index", 0)))
                output_items[key] = item
        elif event_type == "response.function_call_arguments.done":
            key = str(event.get("item_id", event.get("output_index", 0)))
            if key in output_items:
                output_items[key] = {**output_items[key], "arguments": event.get("arguments")}
        elif event_type == "response.completed":
            completed = event
        elif event_type == "error":
            error = event.get("error")
            if isinstance(error, dict):
                stream_error = stream_error or _codex_stream_error(provider, error, access_token)
        elif event_type == "response.failed":
            response = event.get("response")
            if isinstance(response, dict):
                error = response.get("error")
                if isinstance(error, dict):
                    stream_error = stream_error or _codex_stream_error(
                        provider, error, access_token
                    )
    # A response can contain several assistant messages. Joining across item
    # boundaries turns separate commentary/actions into malformed JSON.
    text = "".join(next(reversed(text_parts.values()), []))
    if stream_error is not None:
        return {}, text, stream_error
    if completed is None:
        return (
            {},
            text,
            ProviderError(
                provider.name,
                ProviderOutcome.ERROR,
                "malformed codex stream: no response.completed event",
            ),
        )
    response = completed.get("response")
    if isinstance(response, dict) and not response.get("output") and output_items:
        response["output"] = [
            item
            if item.get("content") or item.get("type") == "function_call"
            else {
                **item,
                "content": [
                    {
                        "type": "output_text",
                        "text": "".join(text_parts.get(key, [])),
                    }
                ],
            }
            for key, item in output_items.items()
        ]
    answer = _codex_answer(completed)
    if answer is not None:
        text = "".join(
            part.get("text", "")
            for part in answer.get("content", [])
            if isinstance(part, dict) and part.get("type") == "output_text"
        )
    return completed, text, None


def _codex_stream_progress(
    event: Mapping[str, Any], on_delta: Callable[[str, str], None] | None
) -> None:
    if on_delta is None:
        return
    event_type = str(event.get("type", "")).casefold().replace("-", "_")
    delta = event.get("delta")
    if not isinstance(delta, str) or not delta:
        return
    if "reason" in event_type or "think" in event_type:
        on_delta("thinking", delta)
    elif ("text" in event_type or "arguments" in event_type) and "delta" in event_type:
        on_delta("streaming", delta)


def _chat_stream_progress(
    event: Mapping[str, Any], on_delta: Callable[[str, str], None] | None
) -> None:
    if on_delta is None:
        return
    choices = event.get("choices")
    if not isinstance(choices, list):
        return
    for choice in choices:
        if not isinstance(choice, Mapping):
            continue
        delta = choice.get("delta")
        if not isinstance(delta, Mapping):
            continue
        reasoning = delta.get("reasoning_content", delta.get("reasoning"))
        if isinstance(reasoning, str) and reasoning:
            on_delta("thinking", reasoning)
        content = delta.get("content")
        if isinstance(content, str) and content:
            on_delta("streaming", content)
        tool_calls = delta.get("tool_calls")
        if isinstance(tool_calls, list):
            for call in tool_calls:
                if not isinstance(call, Mapping):
                    continue
                function = call.get("function")
                if isinstance(function, Mapping):
                    arguments = function.get("arguments")
                    if isinstance(arguments, str) and arguments:
                        on_delta("streaming", arguments)


def _chat_stream_error(
    provider: ProviderConfig, error: Mapping[str, Any], *, api_key: str = ""
) -> ProviderError:
    raw_text = json.dumps(error, default=str)
    retry_after_s = _body_retry_after(error)
    account_quota_owner = _account_quota_owner(raw_text, api_key)
    outcome = _structured_http_outcome(error)
    if outcome is None:
        outcome = _structured_error_outcome(
            error,
            policy_outcome=ProviderOutcome.REFUSAL,
            strict_prompt_flag=True,
        )
    if outcome is None:
        lowered = _error_message_text(error).casefold()
        if any(marker in lowered for marker in _QUOTA_TEXT_MARKERS):
            outcome = ProviderOutcome.QUOTA
        elif any(marker in lowered for marker in _RATE_LIMIT_TEXT_MARKERS):
            outcome = ProviderOutcome.RATE_LIMITED
    display = _redact_error_text(_error_message_text(error), api_key)[:300]
    return ProviderError(
        provider.name,
        outcome or ProviderOutcome.ERROR,
        f"chat stream error: {display or 'unknown provider error'}",
        retry_after_s=retry_after_s,
        account_quota_owner=account_quota_owner,
    )


def _chat_stream_payload(
    provider: ProviderConfig, events: Sequence[Mapping[str, Any]], *, api_key: str = ""
) -> dict[str, Any]:
    """Assemble one explicitly completed chat choice into the response shape."""
    content: list[str] = []
    tool_calls: dict[int, dict[str, Any]] = {}
    usage: dict[str, Any] | None = None
    model: str | None = None
    finish_reason: str | None = None
    refusal: str | None = None
    saw_choice = False
    choice_index: int | None = None

    for event in events:
        error = event.get("error")
        if isinstance(error, Mapping):
            raise _chat_stream_error(provider, error, api_key=api_key)
        if isinstance(event.get("model"), str):
            model = cast(str, event["model"])
        if isinstance(event.get("usage"), dict):
            usage = dict(cast(dict[str, Any], event["usage"]))
        if "choices" not in event:
            continue
        choices = event["choices"]
        if not isinstance(choices, list):
            raise ProviderError(
                provider.name,
                ProviderOutcome.ERROR,
                "malformed response: chat stream has invalid choices",
            )
        if any(not isinstance(choice, Mapping) for choice in choices):
            raise ProviderError(
                provider.name,
                ProviderOutcome.ERROR,
                "malformed response: chat stream contains an invalid completion choice",
            )
        event_choices = [choice for choice in choices if isinstance(choice, Mapping)]
        if len(event_choices) > 1:
            raise ProviderError(
                provider.name,
                ProviderOutcome.ERROR,
                "malformed response: chat stream contains multiple completion choices",
            )
        for choice in event_choices:
            saw_choice = True
            if "index" not in choice:
                current_choice_index = 0
            else:
                raw_choice_index = choice["index"]
                if type(raw_choice_index) is not int or raw_choice_index < 0:
                    raise ProviderError(
                        provider.name,
                        ProviderOutcome.ERROR,
                        "malformed response: chat stream has an invalid choice index",
                    )
                current_choice_index = raw_choice_index
            if choice_index is None:
                choice_index = current_choice_index
            elif current_choice_index != choice_index:
                raise ProviderError(
                    provider.name,
                    ProviderOutcome.ERROR,
                    ("malformed response: chat stream contains multiple completion choice indexes"),
                )
            raw_finish_reason = choice.get("finish_reason")
            has_delta = "delta" in choice
            delta = choice.get("delta")
            if has_delta and not isinstance(delta, Mapping):
                raise ProviderError(
                    provider.name,
                    ProviderOutcome.ERROR,
                    "malformed response: chat stream has an invalid choice delta",
                )
            if finish_reason is not None:
                if raw_finish_reason is not None or (has_delta and delta):
                    raise ProviderError(
                        provider.name,
                        ProviderOutcome.ERROR,
                        (
                            "malformed response: chat stream contains data after terminal "
                            "finish_reason"
                        ),
                    )
                continue
            if raw_finish_reason is not None:
                if not isinstance(raw_finish_reason, str) or not raw_finish_reason.strip():
                    raise ProviderError(
                        provider.name,
                        ProviderOutcome.ERROR,
                        "malformed response: chat stream has an invalid finish_reason",
                    )
                finish_reason = raw_finish_reason
            if not has_delta:
                continue
            piece = delta.get("content")
            if "content" in delta and piece is not None and not isinstance(piece, str):
                raise ProviderError(
                    provider.name,
                    ProviderOutcome.ERROR,
                    "malformed response: chat stream has invalid content delta",
                )
            if isinstance(piece, str):
                content.append(piece)
            refusal_piece = delta.get("refusal")
            if (
                "refusal" in delta
                and refusal_piece is not None
                and not isinstance(refusal_piece, str)
            ):
                raise ProviderError(
                    provider.name,
                    ProviderOutcome.ERROR,
                    "malformed response: chat stream has invalid refusal delta",
                )
            if isinstance(refusal_piece, str) and refusal_piece:
                refusal = (refusal or "") + refusal_piece
            if "tool_calls" not in delta or delta["tool_calls"] is None:
                continue
            raw_calls = delta["tool_calls"]
            if not isinstance(raw_calls, list):
                raise ProviderError(
                    provider.name,
                    ProviderOutcome.ERROR,
                    "malformed response: chat stream has invalid tool_calls",
                )
            seen_call_indexes: set[int] = set()
            for position, raw_call in enumerate(raw_calls):
                if not isinstance(raw_call, Mapping):
                    raise ProviderError(
                        provider.name,
                        ProviderOutcome.ERROR,
                        "malformed response: chat stream has an invalid tool call",
                    )
                if "index" not in raw_call:
                    index = position
                else:
                    raw_index = raw_call["index"]
                    if type(raw_index) is not int or raw_index < 0:
                        raise ProviderError(
                            provider.name,
                            ProviderOutcome.ERROR,
                            "malformed response: chat stream has an invalid tool call index",
                        )
                    index = raw_index
                if index in seen_call_indexes:
                    raise ProviderError(
                        provider.name,
                        ProviderOutcome.ERROR,
                        "malformed response: chat stream has duplicate tool call indexes",
                    )
                seen_call_indexes.add(index)
                call = tool_calls.setdefault(
                    index,
                    {
                        "id": raw_call.get("id"),
                        "type": raw_call.get("type", "function"),
                        "function": {"name": "", "arguments": ""},
                    },
                )
                if raw_call.get("id"):
                    call["id"] = raw_call["id"]
                if "function" not in raw_call:
                    continue
                function = raw_call["function"]
                if function is None:
                    continue
                if not isinstance(function, Mapping):
                    raise ProviderError(
                        provider.name,
                        ProviderOutcome.ERROR,
                        "malformed response: chat stream has an invalid tool call function",
                    )
                name = function.get("name")
                if "name" in function and name is not None and not isinstance(name, str):
                    raise ProviderError(
                        provider.name,
                        ProviderOutcome.ERROR,
                        "malformed response: chat stream has an invalid tool call name",
                    )
                if isinstance(name, str) and name:
                    current = str(call["function"].get("name", ""))
                    call["function"]["name"] = (
                        name if not current or name.startswith(current) else current + name
                    )
                arguments = function.get("arguments")
                if (
                    "arguments" in function
                    and arguments is not None
                    and not isinstance(arguments, str)
                ):
                    raise ProviderError(
                        provider.name,
                        ProviderOutcome.ERROR,
                        "malformed response: chat stream has invalid tool call arguments",
                    )
                if isinstance(arguments, str):
                    call["function"]["arguments"] += arguments

    if not saw_choice:
        raise ProviderError(
            provider.name,
            ProviderOutcome.ERROR,
            "malformed response: chat stream has no completion choices",
        )
    if finish_reason is None:
        raise ProviderError(
            provider.name,
            ProviderOutcome.ERROR,
            "malformed response: chat stream has no terminal finish_reason",
        )
    if finish_reason in {"tool_calls", "function_call"} and not tool_calls:
        raise ProviderError(
            provider.name,
            ProviderOutcome.ERROR,
            "malformed response: chat stream tool-call finish_reason has no tool calls",
        )
    message: dict[str, Any] = {
        "role": "assistant",
        "content": "".join(content) if content else (None if tool_calls else ""),
    }
    if refusal:
        message["refusal"] = refusal
    if tool_calls:
        message["tool_calls"] = [tool_calls[index] for index in sorted(tool_calls)]
    payload: dict[str, Any] = {
        "model": model or provider.model,
        "choices": [
            {
                "index": 0,
                "message": message,
                "finish_reason": finish_reason,
            }
        ],
    }
    if usage is not None:
        payload["usage"] = usage
    return payload


def _codex_config_400(message: str | Mapping[str, Any]) -> bool:
    """True when a codex error body names a model/parameter problem.

    Configuration indicators in structured ``code``, ``model``, or ``param``
    fields take precedence over policy-flag evidence. Freeform text retains
    only the established model/parameter phrases.
    """
    tokens = _error_tokens(message)
    if tokens is None:
        return False
    if any(token in _CODEX_CONFIG_CODES for token in tokens):
        return True
    objects = _error_body_objects(message)
    if objects is not None and any(
        isinstance(value, str) and bool(value.strip())
        for item in objects
        for value in (item.get("param"),)
    ):
        return True
    if objects is not None and any(
        isinstance(value, str)
        and any(
            marker in _ERROR_TOKEN_RE.sub("_", value.casefold()).strip("_")
            for marker in _CODEX_CONFIG_FIELD_MARKERS
        )
        for item in objects
        for field_name in ("code", "model", "param")
        for value in (item.get(field_name),)
    ):
        return True
    lowered = _error_message_text(message).casefold()
    return any(marker in lowered for marker in _CODEX_CONFIG_TEXT_MARKERS)


def _classify_http_403(
    provider: ProviderConfig,
    message: str,
    *,
    cause: BaseException | None,
    retry_after_s: float | None,
    account_quota_owner: str | None,
    structured_http: ProviderOutcome | None,
    content_flagged: bool,
) -> ProviderError:
    """Classify the provider-specific meanings carried by HTTP 403."""
    display = message[:_ERROR_DISPLAY_MAX_CHARS]
    if retry_after_s is None:
        retry_after_s = _body_retry_after(message)
    if _WAF_403_RE.search(message) or _CLOUDFLARE_1010_RE.search(message):
        # A WAF/browser block says nothing about the provider credential. Keep
        # it retryable with bounded backoff.
        return ProviderError(
            provider.name,
            ProviderOutcome.ERROR,
            f"HTTP 403 WAF/network block: {display}",
            cause,
            retry_after_s=retry_after_s,
            http_status=403,
        )
    lowered = _error_message_text(message).casefold()
    if structured_http is ProviderOutcome.RATE_LIMITED:
        return ProviderError(
            provider.name,
            ProviderOutcome.RATE_LIMITED,
            f"HTTP 403 request rate limit: {display}",
            cause,
            retry_after_s=retry_after_s,
            http_status=403,
        )
    if structured_http is ProviderOutcome.QUOTA or any(
        marker in lowered for marker in _HTTP_403_QUOTA_MARKERS
    ):
        return ProviderError(
            provider.name,
            ProviderOutcome.QUOTA,
            f"HTTP 403 quota/billing: {display}",
            cause,
            retry_after_s=retry_after_s,
            account_quota_owner=account_quota_owner,
            http_status=403,
        )
    if any(marker in lowered for marker in _RATE_LIMIT_TEXT_MARKERS):
        return ProviderError(
            provider.name,
            ProviderOutcome.RATE_LIMITED,
            f"HTTP 403 request rate limit: {display}",
            cause,
            retry_after_s=retry_after_s,
            http_status=403,
        )
    if structured_http is ProviderOutcome.CONFIG_ERROR or any(
        marker in lowered for marker in _HTTP_403_MODEL_MARKERS
    ):
        return ProviderError(
            provider.name,
            ProviderOutcome.CONFIG_ERROR,
            f"HTTP 403 model entitlement: {display}",
            cause,
            http_status=403,
        )
    if content_flagged:
        return ProviderError(
            provider.name,
            ProviderOutcome.CONTENT_FLAGGED,
            f"HTTP 403 policy/content flag: {display}",
            cause,
            http_status=403,
        )
    if structured_http is ProviderOutcome.AUTH_ERROR:
        return ProviderError(
            provider.name,
            ProviderOutcome.AUTH_ERROR,
            f"HTTP 403 credential rejected: {display}",
            cause,
            http_status=403,
        )
    if any(marker in lowered for marker in _HTTP_403_REFUSAL_MARKERS):
        return ProviderError(
            provider.name,
            ProviderOutcome.REFUSAL,
            f"HTTP 403 policy/content refusal: {display}",
            cause,
            http_status=403,
        )
    if any(marker in lowered for marker in _HTTP_403_AUTH_MARKERS):
        return ProviderError(
            provider.name,
            ProviderOutcome.AUTH_ERROR,
            f"HTTP 403 credential rejected: {display}",
            cause,
            http_status=403,
        )
    # An unlabelled 403 remains fail-closed as an auth failure. Known
    # provider/WAF, entitlement, quota, and policy shapes above avoid
    # damaging provider health for their respective non-auth causes.
    return ProviderError(
        provider.name,
        ProviderOutcome.AUTH_ERROR,
        f"HTTP 403: {display}",
        cause,
        http_status=403,
    )


# --------------------------------------------------------------------------- #
# Provider transports
# --------------------------------------------------------------------------- #


class _ProviderTransport(TypingProtocol):
    """Synchronous protocol transport used by the router's I/O boundary."""

    def post_sync(
        self,
        router: Diffundo,
        provider: ProviderConfig,
        prompt: dict[str, Any],
        timeout_s: float,
        on_delta: Callable[[str, str], None] | None = None,
    ) -> _RawResponse: ...

    def classify_error(self, status: int, message: str) -> ProviderOutcome | None: ...


def is_opencode_destination(base_url: str) -> bool:
    hostname = urlsplit(base_url).hostname
    return hostname is not None and "opencode" in hostname.casefold()


_is_opencode_destination = is_opencode_destination


class _ChatCompletionsTransport:
    """OpenAI-compatible chat-completions transport."""

    def classify_error(self, status: int, message: str) -> ProviderOutcome | None:
        return None

    @staticmethod
    def _build_body(
        provider: ProviderConfig, prompt: dict[str, Any], *, model: str | None = None
    ) -> dict[str, Any]:
        wire_prompt = (
            _strip_embedded_tool_schema(prompt) if provider.supports_native_tools else prompt
        )
        body: dict[str, Any] = {
            **wire_prompt,
            "model": model or provider.model,
            "stream": True,
            "stream_options": {"include_usage": True},
        }
        if isinstance(body.get("messages"), list):
            replay_native = provider.supports_native_tools and _should_replay_native_tools(prompt)
            body["messages"] = _chat_wire_messages(
                body["messages"], replay_native_tools=replay_native
            )
        if provider.supports_native_tools and isinstance(body.get("tools"), list):
            # Internal tool schemas carry {name, description, parameters}; the
            # chat-completions wire format requires the function wrapper.
            raw_tools = cast(list[dict[str, Any]], body["tools"])
            if _codex_agent_tools(raw_tools):
                raw_tools = [*raw_tools, *NATIVE_CONTROL_TOOL_SCHEMAS]
            body["tools"] = _chat_wire_tools(raw_tools)
        elif not provider.supports_native_tools:
            # The textual JSON action protocol is provider-neutral. Keep the
            # messages byte-identical while omitting native-only wire fields.
            body.pop("tools", None)
            body.pop("tool_choice", None)
        if provider.reasoning_effort:
            effort = provider.reasoning_effort.strip()
            if effort:
                body["reasoning_effort"] = effort
        return body

    def post_sync(
        self,
        router: Diffundo,
        provider: ProviderConfig,
        prompt: dict[str, Any],
        timeout_s: float,
        on_delta: Callable[[str, str], None] | None = None,
    ) -> _RawResponse:
        # Defensive transport guard: a ProviderConfig constructed without going
        # through the config loader must still never send the Authorization
        # header over plaintext http to a non-loopback host (security audit).
        parsed = urlparse(provider.base_url)
        scheme = parsed.scheme.lower()
        if scheme not in ("http", "https"):
            raise ProviderError(
                provider.name,
                ProviderOutcome.AUTH_ERROR,
                "provider URL scheme must be http or https",
            )
        if scheme == "http" and not is_loopback_host(parsed.hostname or ""):
            raise ProviderError(
                provider.name,
                ProviderOutcome.AUTH_ERROR,
                "http transport is allowed only for loopback hosts; remote providers require https",
            )
        api_key = (
            provider.api_key
            if provider.api_key is not None
            else os.environ.get(provider.api_key_env, "")
        )
        if provider.auth is not AuthMode.NONE and not api_key:
            raise ProviderError(
                provider.name,
                ProviderOutcome.AUTH_ERROR,
                f"env var {provider.api_key_env!r} not set",
            )
        url = f"{provider.base_url.rstrip('/')}/chat/completions"
        body = self._build_body(provider, prompt)
        data = json.dumps(body).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "User-Agent": provider.user_agent or USER_AGENT,
        }
        if _is_opencode_destination(provider.base_url):
            headers["x-opencode-session"] = router._opencode_session_id
        if provider.auth is not AuthMode.NONE:
            headers["Authorization"] = f"Bearer {api_key}"
        request = urllib.request.Request(url, data=data, method="POST", headers=headers)
        # Fail-closed transport: never follow a provider redirect (urllib would
        # replay the Authorization header against the redirect target), and
        # never route loopback http through a proxy (HTTP_PROXY would capture
        # the Authorization Bearer). https remote providers keep normal proxy
        # behavior.
        handlers: list[urllib.request.BaseHandler] = [_NoRedirectHandler()]
        if scheme == "http":
            handlers.append(urllib.request.ProxyHandler({}))
        opener = urllib.request.build_opener(*handlers)
        start = time.monotonic()
        http_error: ProviderError | None = None
        http_cause: _SanitizedHTTPError | None = None
        payload: Any = None
        try:
            with opener.open(request, timeout=timeout_s) as response:
                content_type = str(response.headers.get("Content-Type", "")).casefold()
                if "text/event-stream" in content_type:
                    _body, events = _read_provider_sse(
                        response,
                        provider.name,
                        lambda event: _chat_stream_progress(event, on_delta),
                    )
                    payload = _chat_stream_payload(provider, events, api_key=api_key)
                else:
                    response_body = _read_provider_response(response, provider.name)
                    payload = json.loads(response_body.decode("utf-8"))
        except urllib.error.HTTPError as exc:
            status = exc.code
            try:
                error_body = _read_provider_response(exc, provider.name).decode(
                    "utf-8", errors="replace"
                )
            except ProviderError as read_error:
                if not isinstance(read_error.cause, http.client.IncompleteRead):
                    raise
                # A truncated error body cannot provide reliable provider
                # details; preserve the HTTP status classification instead.
                error_body = ""
            except Exception as read_error:
                read_cause = _SanitizedHTTPError(
                    status,
                    _redact_error_text(
                        f"{type(read_error).__name__}: {read_error}", api_key
                    ),
                )
                raise ProviderError(
                    provider.name,
                    ProviderOutcome.ERROR,
                    f"HTTP {status} error response body read failed",
                    read_cause,
                ) from read_cause
            redacted_body = _redact_error_text(error_body, api_key)
            http_cause = _SanitizedHTTPError(status, _redact_error_text(str(exc.reason), api_key))
            http_error = router._classify_http(
                provider,
                status,
                redacted_body,
                cause=http_cause,
                retry_after_s=(
                    _parse_retry_after(exc.headers) if status in (403, 429, 503, 529) else None
                ),
                account_quota_owner=_account_quota_owner(error_body, api_key),
            )
        except urllib.error.URLError as exc:
            reason = exc.reason
            if isinstance(reason, TimeoutError):
                outcome = ProviderOutcome.TIMEOUT
            else:
                outcome = ProviderOutcome.ERROR
            raise ProviderError(provider.name, outcome, f"transport error: {reason}", exc) from exc
        except TimeoutError as exc:
            raise ProviderError(
                provider.name,
                ProviderOutcome.TIMEOUT,
                f"timeout after {timeout_s}s",
                exc,
            ) from exc
        except (OSError, ValueError) as exc:
            raise ProviderError(
                provider.name, ProviderOutcome.ERROR, f"request failed: {exc}", exc
            ) from exc
        if http_error is not None:
            assert http_cause is not None
            raise http_error from http_cause
        if not isinstance(payload, dict):
            raise ProviderError(
                provider.name, ProviderOutcome.ERROR, "malformed response: not a JSON object"
            )
        return _RawResponse(payload, time.monotonic() - start)


class _CodexResponsesTransport:
    """Codex-ChatGPT Responses-API transport, including SSE decoding."""

    def classify_error(self, status: int, message: str) -> ProviderOutcome | None:
        if status == 400 and _codex_config_400(message):
            return ProviderOutcome.CONFIG_ERROR
        return None

    def post_sync(
        self,
        router: Diffundo,
        provider: ProviderConfig,
        prompt: dict[str, Any],
        timeout_s: float,
        on_delta: Callable[[str, str], None] | None = None,
    ) -> _RawResponse:
        """Codex-ChatGPT ``/backend-api/codex/responses`` transport (SSE).

        The endpoint is pinned to ``CODEX_CHATGPT_PROFILE`` (constructor-
        injectable for tests only; providers.json can never set it). The bearer
        token and optional account id come from the injected
        ``CredentialSource`` only — without one a codex provider fails closed
        with ``AUTH_ERROR``. The same fail-closed transport guards apply as on
        the chat path: no redirects, no plaintext http off loopback, no proxy
        on loopback.
        """
        profile = router._codex_profile
        origin = str(profile.get("api_origin") or "").rstrip("/")
        path = str(profile.get("api_path") or "")
        parsed = urlparse(origin)
        scheme = parsed.scheme.lower()
        if scheme not in ("https", "http"):
            raise ProviderError(
                provider.name,
                ProviderOutcome.AUTH_ERROR,
                "codex responses endpoint origin must be an absolute http(s) URL",
            )
        if scheme == "http" and not is_loopback_host(parsed.hostname or ""):
            raise ProviderError(
                provider.name,
                ProviderOutcome.AUTH_ERROR,
                "http transport is allowed only for loopback hosts; remote providers require https",
            )
        credential = router._credential_source
        if credential is None:
            raise ProviderError(
                provider.name,
                ProviderOutcome.AUTH_ERROR,
                "provider requires auth 'codex_chatgpt' but no credential source is injected",
            )
        if not credential.access_token:
            raise ProviderError(
                provider.name,
                ProviderOutcome.AUTH_ERROR,
                "injected credential source carries an empty access token",
            )
        access_token = credential.access_token
        url = f"{origin}{path}"
        body = _codex_request_body(provider, prompt)
        data = json.dumps(body).encode("utf-8")
        headers: dict[str, str] = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {access_token}",
            "User-Agent": CODEX_USER_AGENT,
            "originator": CODEX_ORIGINATOR,
            "session-id": router._codex_session_id,
        }
        if credential.account_id:
            headers["ChatGPT-Account-Id"] = credential.account_id
        request = urllib.request.Request(url, data=data, method="POST", headers=headers)
        # Fail-closed transport, same rationale as the chat path.
        handlers: list[urllib.request.BaseHandler] = [_NoRedirectHandler()]
        if scheme == "http":
            handlers.append(urllib.request.ProxyHandler({}))
        opener = urllib.request.build_opener(*handlers)
        start = time.monotonic()
        http_error: ProviderError | None = None
        http_cause: _SanitizedHTTPError | None = None
        stream = ""
        try:
            with opener.open(request, timeout=timeout_s) as response:
                body, _events = _read_provider_sse(
                    response,
                    provider.name,
                    lambda event: _codex_stream_progress(event, on_delta),
                )
                stream = body.decode("utf-8")
        except urllib.error.HTTPError as exc:
            status = exc.code
            try:
                error_body = _read_provider_response(exc, provider.name).decode(
                    "utf-8", errors="replace"
                )
            except ProviderError as read_error:
                if not isinstance(read_error.cause, http.client.IncompleteRead):
                    raise
                # A truncated error body cannot provide reliable provider
                # details; preserve the HTTP status classification instead.
                error_body = ""
            except Exception as read_error:
                read_cause = _SanitizedHTTPError(
                    status,
                    _redact_error_text(
                        f"{type(read_error).__name__}: {read_error}", access_token
                    ),
                )
                raise ProviderError(
                    provider.name,
                    ProviderOutcome.ERROR,
                    f"HTTP {status} error response body read failed",
                    read_cause,
                ) from read_cause
            redacted_body = _redact_error_text(error_body, access_token)
            http_cause = _SanitizedHTTPError(
                status, _redact_error_text(str(exc.reason), access_token)
            )
            http_error = router._classify_http(
                provider,
                status,
                redacted_body,
                cause=http_cause,
                retry_after_s=(
                    _parse_retry_after(exc.headers) if status in (403, 429, 503, 529) else None
                ),
                account_quota_owner=_account_quota_owner(error_body, access_token),
            )
        except urllib.error.URLError as exc:
            reason = exc.reason
            if isinstance(reason, TimeoutError):
                outcome = ProviderOutcome.TIMEOUT
            else:
                outcome = ProviderOutcome.ERROR
            raise ProviderError(provider.name, outcome, f"transport error: {reason}", exc) from exc
        except TimeoutError as exc:
            raise ProviderError(
                provider.name,
                ProviderOutcome.TIMEOUT,
                f"timeout after {timeout_s}s",
                exc,
            ) from exc
        except (OSError, ValueError) as exc:
            raise ProviderError(
                provider.name, ProviderOutcome.ERROR, f"request failed: {exc}", exc
            ) from exc
        if http_error is not None:
            assert http_cause is not None
            raise http_error from http_cause
        payload, text, stream_error = _parse_codex_sse(provider, stream, access_token)
        if stream_error is not None:
            raise stream_error
        return _CodexRawResponse(payload, time.monotonic() - start, text)


_PROVIDER_TRANSPORTS: Mapping[Protocol, _ProviderTransport] = {
    Protocol.CHAT_COMPLETIONS: _ChatCompletionsTransport(),
    Protocol.CODEX_RESPONSES: _CodexResponsesTransport(),
}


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
        pause_timeout_s: float = 0.5,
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
        self._transports: Mapping[Protocol, _ProviderTransport] = _PROVIDER_TRANSPORTS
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
        if admission_deadline is not None and (
            isinstance(admission_deadline, bool)
            or not isinstance(admission_deadline, int | float)
            or not math.isfinite(float(admission_deadline))
        ):
            raise ValueError("admission_deadline must be a finite monotonic timestamp")
        self._ensure_admission(admission_deadline)
        effective_call_budget_s = self._call_budget_s if call_budget_s is None else call_budget_s
        if (
            isinstance(effective_call_budget_s, bool)
            or not isinstance(effective_call_budget_s, int | float)
            or not math.isfinite(float(effective_call_budget_s))
            or effective_call_budget_s <= 0
        ):
            raise ValueError("call_budget_s must be a finite positive number")
        if max_call_budget_s is not None:
            if (
                isinstance(max_call_budget_s, bool)
                or not isinstance(max_call_budget_s, int | float)
                or not math.isfinite(float(max_call_budget_s))
                or max_call_budget_s <= 0
            ):
                raise ValueError("max_call_budget_s must be a finite positive number")
            effective_call_budget_s = min(float(effective_call_budget_s), float(max_call_budget_s))
        routing_model = None if self._fallback_origin is not None else model
        request = self._routing_request(
            prompt,
            routing_model,
            allow_model_substitution=allow_model_substitution,
            requirements=requirements,
        )
        selection_tier = self._active_tier or tier
        deadline = time.monotonic() + float(effective_call_budget_s)
        tried: list[str] = []
        last_error: BaseException | None = None
        selection_model = None if self._fallback_origin is not None else model
        if self._pinned_provider is not None and self._fallback_origin is None:
            self._pinned_model_override = (
                selection_model if isinstance(selection_model, str) and selection_model else None
            )
        fallback_triggered = False
        fallback_origin: str | None = None
        while True:
            (
                candidates,
                selection_model,
                request,
                terminal_origin,
            ) = await self._await_candidates_with_fallback(
                selection_tier,
                selection_model,
                deadline,
                allow_model_substitution=allow_model_substitution,
                request=request,
                admission_deadline=admission_deadline,
            )
            self._ensure_admission(admission_deadline)
            fallback_origin = terminal_origin or fallback_origin
            fallback_triggered = fallback_triggered or terminal_origin is not None
            if not candidates:
                raise self._all_providers_failed(
                    tried, last_error, tier=selection_tier, model=selection_model
                )
            probe_rejected = False
            pending = list(candidates)
            while pending:
                self._ensure_admission(admission_deadline)
                provider = pending.pop(0)
                effective_model = self._effective_model(provider, selection_model)
                effective_provider = (
                    replace(provider, model=effective_model)
                    if effective_model != provider.model
                    else provider
                )
                try:
                    self._prepare_transport_cache_identity(effective_provider)
                    attempt_deadline = min(
                        deadline,
                        time.monotonic()
                        + _attempt_budget(float(effective_call_budget_s), effective_provider),
                    )
                    result = await self._attempt(
                        effective_provider,
                        prompt,
                        deadline=attempt_deadline,
                        admission_deadline=admission_deadline,
                        on_delta=on_delta,
                        on_status=on_status,
                    )
                    if effective_model != provider.model:
                        result = replace(result, model=effective_model)
                except CallAdmissionDeadlineExceeded:
                    raise
                except ProviderError as exc:
                    if admission_deadline is not None and time.monotonic() >= admission_deadline:
                        _notify_observer(
                            on_status,
                            {
                                "kind": "provider_failed",
                                "provider": provider.name,
                                "model": effective_model,
                                "outcome": exc.outcome.value,
                                "retry_after_s": exc.retry_after_s,
                            },
                        )
                        _notify_provider_error(on_provider_error, exc)
                        raise CallAdmissionDeadlineExceeded(
                            "provider admission deadline exceeded"
                        ) from exc
                    _notify_observer(
                        on_status,
                        {
                            "kind": "provider_failed",
                            "provider": provider.name,
                            "model": effective_model,
                            "outcome": exc.outcome.value,
                            "retry_after_s": exc.retry_after_s,
                        },
                    )
                    if exc.probe_already_in_flight:
                        probe_rejected = True
                        continue
                    _notify_provider_error(on_provider_error, exc)
                    lease = self._provider_lease
                    lease_matches_provider = (
                        lease is not None
                        and lease.provider == provider.name
                        and (
                            lease.model == provider.model
                            or provider.name == self._pinned_provider
                        )
                    )
                    incumbent_timeout = exc.outcome is ProviderOutcome.TIMEOUT and (
                        provider.name == self._pinned_provider or lease_matches_provider
                    )
                    repeated_overload = (
                        self._runtime(provider.name).health is HealthState.OPEN
                        and exc.outcome in (ProviderOutcome.ERROR, ProviderOutcome.RATE_LIMITED)
                    )
                    hard_lease_failover = (
                        exc.is_real_death
                        or exc.outcome is ProviderOutcome.QUOTA
                        or incumbent_timeout
                        or repeated_overload
                    )
                    if exc.is_real_death:
                        # Once terminal death moves this semantic branch away
                        # from a provider, do not bounce back to it merely
                        # because its local cooldown later expires. A fresh
                        # router remains the recovery boundary for
                        # reconsidering that lane.
                        self._terminal_death_providers = self._terminal_death_providers | {
                            provider.name
                        }
                    if not self._strict_pin and lease_matches_provider and hard_lease_failover:
                        # A soft lease keeps a healthy incumbent sticky through
                        # transient retries, but hard quota/auth/config/death
                        # or persistent timeout releases the branch to fail over.
                        self._provider_lease = None
                    tried.append(provider.name)
                    last_error = exc
                    pinned_fallback = (not self._strict_pin) and (
                        (
                            (provider.name == self._pinned_provider or lease_matches_provider)
                            and hard_lease_failover
                        )
                        or (
                            (exc.is_real_death or exc.outcome is ProviderOutcome.QUOTA)
                            and model is not None
                            and allow_model_substitution
                        )
                    )
                    if pinned_fallback:
                        fallback_origin = provider.name
                        existing = {item.name for item in pending}
                        if existing:
                            fallback_triggered = True
                        fallback_candidates = self._real_death_fallback_candidates(
                            selection_tier,
                            request=request,
                            excluded={*tried, *existing},
                        )
                        if fallback_candidates:
                            pending.extend(fallback_candidates)
                            fallback_triggered = True
                    if (
                        exc.budget_exhausted
                        and self._remaining(deadline) <= 0
                        and not fallback_triggered
                    ):
                        raise self._all_providers_failed(
                            tried, last_error, tier=selection_tier, model=selection_model
                        ) from exc
                    continue
                _notify_observer(
                    on_status,
                    {
                        "kind": "provider_succeeded",
                        "provider": result.provider,
                        "model": result.model,
                        "provider_cache_hit": result.provider_cache_hit,
                    },
                )
                if budget_usd is not None and result.estimated_cost_usd > budget_usd:
                    raise CostBudgetExceeded(result.provider, result.estimated_cost_usd, budget_usd)
                self._primary_provider = provider.name
                if fallback_triggered:
                    self._fallback_origin = fallback_origin
                    self._active_tier = provider.tier
                if self._fallback_origin is not None:
                    result = replace(result, fell_back_from=self._fallback_origin)
                return result
            if probe_rejected:
                continue
            raise self._all_providers_failed(
                tried, last_error, tier=selection_tier, model=selection_model
            )

    def _summary_router(self) -> Diffundo:
        """Build a provider-neutral router without sharing mutable routing state."""
        summary = copy.copy(self)
        summary._runtimes = tuple(self._summary_runtime(runtime) for runtime in self._runtimes)
        summary._pauses = tuple(_PauseTracker() for _ in ProviderTier)
        # A semantic summary may fall back to any eligible sibling without
        # acquiring or releasing the coding branch's lease. Prefer the coding
        # branch's warm provider/session identity first so the summary prefix
        # hits its prompt cache; if it falls back to another provider/model,
        # ``_prepare_transport_cache_identity`` mints a fresh identity on this
        # copy without mutating the parent router.
        summary._provider_lease = None
        summary._pinned_provider = None
        summary._strict_pin = False
        summary._pinned_model_override = None
        summary._fallback_origin = None
        summary._active_tier = None
        summary._terminal_death_providers = frozenset()
        summary._summary_parent = self
        return summary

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

    def _merge_summary_retry_after(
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

    @staticmethod
    def _summary_runtime(source: _ProviderRuntime) -> _ProviderRuntime:
        """Copy provider admission state for one isolated summary router."""
        target = _ProviderRuntime(source.provider, source.outcomes.maxlen or 1)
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
        summary_parent = getattr(self, "_summary_parent", None)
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
                    and summary_parent._pinned_provider == provider.name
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
        summary_parent = getattr(self, "_summary_parent", None)
        if (
            summary_parent is not None
            and summary_parent._pinned_provider == name
            and summary_parent._pinned_model_override
        ):
            return summary_parent._pinned_model_override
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
        if _is_opencode_destination(configured.base_url):
            return self._opencode_session_id
        return ""

    @staticmethod
    def _new_transport_cache_identity(provider: ProviderConfig) -> str:
        """Mint an identity only for transports that expose one."""

        if provider.auth is AuthMode.CODEX_CHATGPT:
            return str(uuid.uuid4())
        if _is_opencode_destination(provider.base_url):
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
        elif _is_opencode_destination(provider.base_url):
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
        elif _is_opencode_destination(configured.base_url):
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
            elif _is_opencode_destination(configured.base_url):
                self._opencode_session_id = cache_identity
            else:
                raise ValueError("provider does not support a cache identity")
            self._cache_identity_owner = owner
        else:
            self._prepare_transport_cache_identity(configured)
            if configured.auth is AuthMode.CODEX_CHATGPT:
                cache_identity = self._codex_session_id
            elif _is_opencode_destination(configured.base_url):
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
        now = time.monotonic()
        wall_now = time.time()
        shared_cooldowns = self._shared_cooldowns()
        eligible: list[ProviderConfig] = []
        model_declared = model is None
        provider_satisfies_request = None
        from .routing import provider_exclusion_reason

        routing_debt = dict(self._debt) if self._debt is not None else None
        summary_parent = getattr(self, "_summary_parent", None)
        override_provider = self._pinned_provider or (
            summary_parent._pinned_provider if summary_parent is not None else None
        )
        if request is not None:
            from .routing import provider_satisfies_request as satisfies_request

            provider_satisfies_request = satisfies_request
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
            if (
                effective_request is not None
                and provider_satisfies_request is not None
                and not provider_satisfies_request(provider, effective_request)
            ):
                continue
            if runtime.health is HealthState.DISABLED:
                self._release_auth_quarantine(runtime)
                if runtime.health is HealthState.DISABLED:
                    continue
            if runtime.health is HealthState.OPEN:
                if runtime.open_until > now:
                    continue
                runtime.health = HealthState.HALF_OPEN
            if runtime.health is HealthState.COOLDOWN and runtime.cooldown_until > now:
                continue
            probing = runtime.health in (HealthState.HALF_OPEN, HealthState.COOLDOWN)
            if probing and runtime.probe_in_flight:
                continue
            if not runtime.bucket.has_token():
                continue
            eligible.append(provider)
        live = [
            provider for provider in eligible if provider.name not in self._terminal_death_providers
        ]
        if live:
            eligible = live
        if model is None:
            return self._order_candidates(eligible)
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
        lease = self._provider_lease
        earliest: float | None = None
        for runtime in self._runtimes:
            provider = runtime.provider
            if provider.tier is not tier or not provider.enabled:
                continue
            if provider.name in self._terminal_death_providers:
                continue
            if lease is not None:
                if provider.name != lease.provider or (
                    provider.model != lease.model and provider.name != self._pinned_provider
                ):
                    continue
            elif self._fallback_origin is not None and provider.name == self._fallback_origin:
                continue
            elif self._pinned_provider is not None and (
                self._strict_pin or self._pinned_provider_is_waiting()
            ):
                if provider.name != self._pinned_provider:
                    continue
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
                    continue
            if runtime.health is HealthState.DISABLED:
                self._release_auth_quarantine(runtime)
                if runtime.health is HealthState.DISABLED:
                    continue
            wait_s = 0.0
            if runtime.health is HealthState.OPEN and runtime.open_until > now:
                wait_s = max(wait_s, runtime.open_until - now)
            if runtime.health is HealthState.COOLDOWN and runtime.cooldown_until > now:
                wait_s = max(wait_s, runtime.cooldown_until - now)
            persisted_until = self._persisted_retry_until(provider.name)
            if persisted_until is not None and persisted_until > wall_now:
                wait_s = max(wait_s, persisted_until - wall_now)
            shared_entry = shared_cooldowns.get(provider.name)
            if shared_entry is not None and shared_entry.cooldown_until > wall_now:
                wait_s = max(wait_s, shared_entry.cooldown_until - wall_now)
            if not runtime.bucket.has_token():
                wait_s = max(wait_s, runtime.bucket.seconds_until_token())
            if runtime.health in (HealthState.HALF_OPEN, HealthState.COOLDOWN) and (
                runtime.probe_in_flight
            ):
                wait_s = max(wait_s, 0.05) if wait_s == 0.0 else min(wait_s, 0.05)
            earliest = wait_s if earliest is None else min(earliest, wait_s)
        return earliest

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
    def _quota_timeout(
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
        policy = provider
        ledger = self._quota_ledger
        reservation = None
        estimated_tokens = 0
        if ledger is not None and policy.quota_windows:
            messages = prompt.get("messages", []) if isinstance(prompt, dict) else []
            estimated_tokens = max(
                1,
                sum(len(str(message.get("content", "")).encode("utf-8")) for message in messages)
                // 4
                + 4096,
            )
            reserve_cancel = threading.Event()
            reserve_task = asyncio.create_task(
                asyncio.to_thread(
                    ledger.reserve,
                    policy.name,
                    policy.quota_windows,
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
                        ledger, reservation, policy.quota_windows, 0, actual_requests=0
                    )
                raise
            except QuotaLedgerBusyError as exc:
                exhausted = deadline is not None and self._remaining(deadline) <= 0
                raise ProviderError(
                    policy.name,
                    ProviderOutcome.TIMEOUT if exhausted else ProviderOutcome.ERROR,
                    "quota ledger reservation deadline exceeded"
                    if exhausted
                    else "quota ledger reservation is busy",
                    exc,
                    budget_exhausted=exhausted,
                ) from exc
            if reservation is None:
                raise ProviderError(
                    policy.name,
                    ProviderOutcome.QUOTA,
                    "configured subscription quota window is exhausted",
                )
            if deadline is not None and self._remaining(deadline) <= 0:
                await self._reconcile_quota(
                    ledger, reservation, policy.quota_windows, 0, actual_requests=0
                )
                raise self._quota_timeout(policy)
            try:
                self._ensure_admission(admission_deadline)
            except CallAdmissionDeadlineExceeded:
                await self._reconcile_quota(
                    ledger, reservation, policy.quota_windows, 0, actual_requests=0
                )
                reservation = None
                raise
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
            if reservation is not None and ledger is not None:
                await self._reconcile_quota(
                    ledger, reservation, policy.quota_windows, 0, actual_requests=0
                )
            raise
        if reservation is not None and ledger is not None:
            usage = result.usage if isinstance(result.usage, dict) else {}
            total = usage.get("total_tokens")
            if (
                isinstance(total, bool)
                or not isinstance(total, int | float)
                or not math.isfinite(total)
                or total < 0
            ):
                counts = (
                    usage.get("input_tokens", usage.get("prompt_tokens")),
                    usage.get("output_tokens", usage.get("completion_tokens")),
                )
                # A missing total is not missing usage when both components
                # were reported. Cached input remains part of quota consumption.
                total = 0
                for value in counts:
                    if (
                        isinstance(value, bool)
                        or not isinstance(value, int | float)
                        or not math.isfinite(value)
                        or value < 0
                    ):
                        total = estimated_tokens
                        break
                    total += int(value)
            await self._reconcile_quota(
                ledger,
                reservation,
                policy.quota_windows,
                int(total),
            )
            # Reconciliation is correctness-critical and may finish after the
            # logical budget, but a late cleanup cannot turn an expired call
            # into success. Snapshot projection is observability-only.
            if deadline is not None and self._remaining(deadline) <= 0:
                raise self._quota_timeout(policy)
            try:
                snapshots = await asyncio.to_thread(
                    ledger.snapshots, policy.name, deadline=deadline
                )
            except QuotaLedgerBusyError:
                snapshots = ()
            if deadline is not None and self._remaining(deadline) <= 0:
                raise self._quota_timeout(policy)
            result = replace(
                result,
                quota_windows=tuple(quota_snapshot_json(snapshot) for snapshot in snapshots),
            )
        return result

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
        summary_parent = getattr(self, "_summary_parent", None)
        if isinstance(summary_parent, Diffundo):
            summary_parent._credential_source = refreshed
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
        owns_probe = False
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
                owns_probe = True

        attempt_started_wall = time.time()
        warm_lease_active = (
            self._provider_lease is not None and self._provider_lease.provider == provider.name
        )
        timeout_retries = 0
        auth_refreshed = False
        prev_backoff_delay: float | None = None
        last_exc: ProviderError | None = None
        last_retry_after: float | None = None
        last_quota_owner: str | None = None
        attempt_no = 0
        try:
            while True:
                self._ensure_admission(admission_deadline)
                remaining = self._remaining(deadline)
                if remaining is not None and remaining <= 0:
                    if last_exc is not None:
                        if last_exc.outcome in (
                            ProviderOutcome.CONTENT_FLAGGED,
                            ProviderOutcome.SANDBOX_RESTRICTED,
                            ProviderOutcome.REFUSAL,
                            ProviderOutcome.AUTH_ERROR,
                            ProviderOutcome.CONFIG_ERROR,
                        ):
                            request_rate_status = self.status(provider.name).value
                        else:
                            async with runtime.lock.get():
                                request_rate_status = self._record_failure(
                                    provider,
                                    retry_after_s=last_retry_after,
                                    outcome=last_exc.outcome,
                                    fallback_delay_s=prev_backoff_delay,
                                )
                        raise ProviderError(
                            provider.name,
                            last_exc.outcome,
                            "call budget exhausted",
                            last_exc.cause,
                            budget_exhausted=True,
                            retry_after_s=self._failure_retry_after(provider, last_retry_after)
                            if last_exc.outcome
                            in (ProviderOutcome.RATE_LIMITED, ProviderOutcome.QUOTA)
                            else last_retry_after,
                            request_rate_status=request_rate_status,
                            account_quota_owner=last_quota_owner,
                            http_status=last_exc.http_status,
                        ) from last_exc
                    raise ProviderError(
                        provider.name,
                        ProviderOutcome.TIMEOUT,
                        "call budget exhausted",
                        budget_exhausted=True,
                    )
                timeout_s = _attempt_budget(provider.timeout_s, provider)
                if getattr(self, "_summary_parent", None) is not None:
                    timeout_s = max(timeout_s, 120.0)
                if remaining is not None:
                    timeout_s = min(timeout_s, remaining)
                try:
                    _notify_observer(
                        on_status,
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
                        deadline=deadline,
                        idle_timeout_s=timeout_s,
                        on_delta=on_delta,
                    )
                    result = raw.to_result(
                        provider,
                        prompt,
                        retry_after_s=last_retry_after,
                        account_quota_owner=last_quota_owner,
                    )
                except ProviderError as exc:
                    last_exc = exc
                    if (
                        admission_deadline is not None
                        and time.monotonic() >= admission_deadline
                    ):
                        break
                    if exc.retry_after_s is not None:
                        last_retry_after = exc.retry_after_s
                    if exc.account_quota_owner is not None:
                        last_quota_owner = exc.account_quota_owner

                    # Attempt one bounded OAuth token refresh on mid-session 401
                    # before disabling/quarantining Codex.
                    if (
                        exc.outcome is ProviderOutcome.AUTH_ERROR
                        and exc.http_status == 401
                        and provider.auth is AuthMode.CODEX_CHATGPT
                        and self._credential_refresh is not None
                        and not auth_refreshed
                    ):
                        auth_refreshed = True
                        if await self._refresh_codex_credential(provider.name):
                            continue

                    if exc.outcome in (
                        ProviderOutcome.CONTENT_FLAGGED,
                        ProviderOutcome.SANDBOX_RESTRICTED,
                        ProviderOutcome.REFUSAL,
                    ):
                        break
                    if exc.outcome in (
                        ProviderOutcome.AUTH_ERROR,
                        ProviderOutcome.CONFIG_ERROR,
                    ):
                        async with runtime.lock.get():
                            self._record_disable(
                                provider,
                                auth_quarantine=exc.outcome is ProviderOutcome.AUTH_ERROR,
                            )
                        break

                    # Exhausted quota/billing must never sleep inline in the
                    # retry loop: publish reset to SQLite WAL and exit so soft
                    # leases fail over immediately or strict pins report reset.
                    if exc.outcome is ProviderOutcome.QUOTA:
                        shared_delay = max(
                            provider.cooldown_s,
                            exc.retry_after_s if exc.retry_after_s is not None else 0.0,
                        )
                        reset_at = (
                            time.time() + exc.retry_after_s
                            if exc.retry_after_s is not None and exc.retry_after_s > 0
                            else None
                        )
                        await self._record_shared_cooldown(
                            provider.name,
                            delay_s=shared_delay,
                            reason=exc.outcome.value,
                            reset_at=reset_at,
                        )
                        break

                    # Preserve a warm KV-cache lease across a single transient
                    # timeout via 1 bounded retry when budget allows; cold calls
                    # or a second timeout fail through immediately.
                    if exc.outcome is ProviderOutcome.TIMEOUT:
                        if warm_lease_active and not exc.budget_exhausted and timeout_retries < 1:
                            timeout_retries += 1
                            delay = self._retry_delay(0, prev_delay=prev_backoff_delay)
                            prev_backoff_delay = delay
                            if (
                                admission_deadline is not None
                                and (admission_deadline - time.monotonic()) <= delay
                            ):
                                async with runtime.lock.get():
                                    self._record_failure(
                                        provider,
                                        retry_after_s=last_retry_after,
                                        outcome=exc.outcome,
                                        fallback_delay_s=prev_backoff_delay,
                                    )
                                raise CallAdmissionDeadlineExceeded(
                                    "provider admission deadline exceeded"
                                ) from exc
                            remaining = self._remaining(deadline)
                            if remaining is not None and remaining <= delay:
                                exc.budget_exhausted = True
                                break
                            _notify_observer(
                                on_status,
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
                            continue
                        break

                    # Compute transient backoff delay for RATE_LIMITED / 5xx /
                    # overload / disconnect, decoupled from provider.cooldown_s.
                    if exc.retry_after_s is not None:
                        delay = self._jittered_retry_after(exc.retry_after_s)
                    else:
                        delay = self._retry_delay(attempt_no, prev_delay=prev_backoff_delay)
                        prev_backoff_delay = delay

                    # Publish transient 429 / 503 / 529 backoff to SQLite WAL
                    # immediately so concurrent workers coordinate instead of
                    # stampeding while this worker backs off.
                    if exc.outcome is ProviderOutcome.RATE_LIMITED or exc.http_status in (
                        503,
                        529,
                    ):
                        if exc.retry_after_s is not None and exc.retry_after_s > 0:
                            shared_delay = exc.retry_after_s
                            reset_at = time.time() + exc.retry_after_s
                        elif provider.cooldown_s > 0:
                            shared_delay = min(provider.cooldown_s, delay)
                            reset_at = None
                        else:
                            shared_delay = 0.0
                            reset_at = None
                        if shared_delay > 0:
                            await self._record_shared_cooldown(
                                provider.name,
                                delay_s=shared_delay,
                                reason=exc.outcome.value,
                                reset_at=reset_at,
                            )

                    if attempt_no >= provider.max_retries:
                        break
                    # Never sleep past admission_deadline or call deadline.
                    if (
                        admission_deadline is not None
                        and (admission_deadline - time.monotonic()) <= delay
                    ):
                        async with runtime.lock.get():
                            self._record_failure(
                                provider,
                                retry_after_s=last_retry_after,
                                outcome=exc.outcome,
                                fallback_delay_s=prev_backoff_delay,
                            )
                        raise CallAdmissionDeadlineExceeded(
                            "provider admission deadline exceeded"
                        ) from exc
                    remaining = self._remaining(deadline)
                    if remaining is not None and remaining <= delay:
                        exc.budget_exhausted = True
                        break
                    _notify_observer(
                        on_status,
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
                    attempt_no += 1
                    continue

                async with runtime.lock.get():
                    request_rate_status = self._record_success(provider)
                await self._clear_shared_cooldown(provider.name, as_of=attempt_started_wall)
                return replace(result, request_rate_status=request_rate_status)

            assert last_exc is not None
            if last_exc.outcome in (
                ProviderOutcome.CONTENT_FLAGGED,
                ProviderOutcome.SANDBOX_RESTRICTED,
                ProviderOutcome.REFUSAL,
                ProviderOutcome.AUTH_ERROR,
                ProviderOutcome.CONFIG_ERROR,
            ):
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
                    fallback_delay_s=prev_backoff_delay,
                )
            if last_exc.outcome in (
                ProviderOutcome.RATE_LIMITED,
                ProviderOutcome.QUOTA,
            ) or last_exc.http_status in (503, 529):
                effective_cd = self._failure_retry_after(provider, last_exc.retry_after_s)
                if effective_cd > 0:
                    reset_at = (
                        time.time() + last_exc.retry_after_s
                        if last_exc.retry_after_s is not None and last_exc.retry_after_s > 0
                        else None
                    )
                    await self._record_shared_cooldown(
                        provider.name,
                        delay_s=effective_cd,
                        reason=last_exc.outcome.value,
                        reset_at=reset_at,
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
        except asyncio.CancelledError:
            if last_exc is not None and last_exc.outcome in (
                ProviderOutcome.RATE_LIMITED,
                ProviderOutcome.QUOTA,
            ):
                self._record_failure(
                    provider,
                    retry_after_s=last_retry_after,
                    outcome=last_exc.outcome,
                    fallback_delay_s=prev_backoff_delay,
                )
            raise
        finally:
            if owns_probe:
                runtime.probe_in_flight = False
                self._wake_tier_waiters(provider.tier)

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
    ) -> _RawResponse:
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
    ) -> _RawResponse:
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
                raise ProviderError(
                    provider.name,
                    ProviderOutcome.TIMEOUT,
                    "call budget exhausted",
                    budget_exhausted=True,
                )
        last_activity = [time.monotonic()]

        def _mark_activity() -> None:
            last_activity[0] = time.monotonic()

        wrapped_on_delta: Callable[[str, str], None] | None
        if on_delta is None:
            wrapped_on_delta = None
        else:

            def wrapped_on_delta(phase: str, fragment: str) -> None:
                _mark_activity()
                on_delta(phase, fragment)

        token = _STREAM_ACTIVITY_TOUCH.set(_mark_activity)
        try:
            post_task = asyncio.create_task(
                self._post(provider, prompt, timeout_s=timeout_s, on_delta=wrapped_on_delta)
            )
        finally:
            _STREAM_ACTIVITY_TOUCH.reset(token)

        while True:
            now = time.monotonic()
            wait_until = deadline
            if idle_timeout_s is not None:
                idle_deadline = last_activity[0] + idle_timeout_s
                wait_until = idle_deadline if wait_until is None else min(wait_until, idle_deadline)
            assert wait_until is not None
            wait_s = wait_until - now
            if wait_s <= 0:
                post_task.add_done_callback(self._consume_post_task)
                if deadline is not None and now >= deadline:
                    raise ProviderError(
                        provider.name,
                        ProviderOutcome.TIMEOUT,
                        "call budget exhausted",
                        budget_exhausted=True,
                    )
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
                    raise ProviderError(
                        provider.name,
                        ProviderOutcome.TIMEOUT,
                        "call budget exhausted",
                        exc,
                        budget_exhausted=True,
                    ) from exc
                if idle_timeout_s is not None and now >= last_activity[0] + idle_timeout_s:
                    post_task.add_done_callback(self._consume_post_task)
                    raise ProviderError(
                        provider.name,
                        ProviderOutcome.TIMEOUT,
                        f"timeout after {idle_timeout_s}s",
                        exc,
                    ) from exc
        remaining = self._remaining(deadline)
        if remaining is not None and remaining <= 0:
            raise ProviderError(
                provider.name,
                ProviderOutcome.TIMEOUT,
                "call budget exhausted",
                budget_exhausted=True,
            )
        return result

    def _post_sync(
        self,
        provider: ProviderConfig,
        prompt: dict[str, Any],
        timeout_s: float,
        on_delta: Callable[[str, str], None] | None = None,
    ) -> _RawResponse:
        transport = self._transports[provider.protocol]
        if on_delta is None:
            return transport.post_sync(self, provider, prompt, timeout_s)
        return transport.post_sync(self, provider, prompt, timeout_s, on_delta)

    def _classify_http(
        self,
        provider: ProviderConfig,
        status: int,
        message: str,
        *,
        cause: BaseException | None = None,
        retry_after_s: float | None = None,
        account_quota_owner: str | None = None,
    ) -> ProviderError:
        display = message[:_ERROR_DISPLAY_MAX_CHARS]
        transport_outcome = self._transports[provider.protocol].classify_error(status, message)
        structured = _structured_error_outcome(
            message,
            policy_outcome=ProviderOutcome.CONTENT_FLAGGED,
            strict_prompt_flag=True,
        )
        structured_http = _structured_http_outcome(message)
        content_flagged = structured is ProviderOutcome.CONTENT_FLAGGED
        if structured is ProviderOutcome.SANDBOX_RESTRICTED:
            return ProviderError(
                provider.name,
                ProviderOutcome.SANDBOX_RESTRICTED,
                f"HTTP {status} sandbox restriction: {display}",
                cause,
                http_status=status,
            )
        if status in (301, 302, 303, 307, 308):
            # Reached only via _NoRedirectHandler: a completion endpoint that
            # redirects is a contract violation that could replay the
            # Authorization header elsewhere; disable the provider fail-closed.
            return ProviderError(
                provider.name,
                ProviderOutcome.AUTH_ERROR,
                f"HTTP {status} redirect: provider completion endpoints must not redirect",
                cause,
                http_status=status,
            )
        if status in (401, 429) and content_flagged:
            return ProviderError(
                provider.name,
                ProviderOutcome.CONTENT_FLAGGED,
                f"HTTP {status} policy/content flag: {display}",
                cause,
                http_status=status,
            )
        if status == 402:
            if retry_after_s is None:
                retry_after_s = _body_retry_after(message)
            return ProviderError(
                provider.name,
                ProviderOutcome.QUOTA,
                f"HTTP 402 quota/billing: {display}",
                cause,
                retry_after_s=retry_after_s,
                account_quota_owner=account_quota_owner,
                http_status=402,
            )
        if status in (404, 410):
            return ProviderError(
                provider.name,
                ProviderOutcome.CONFIG_ERROR,
                f"HTTP {status}: {display}",
                cause,
                http_status=status,
            )
        if status in (413, 422):
            if content_flagged:
                return ProviderError(
                    provider.name,
                    ProviderOutcome.CONTENT_FLAGGED,
                    f"HTTP {status} prompt/content flag: {display}",
                    cause,
                    http_status=status,
                )
            return ProviderError(
                provider.name,
                ProviderOutcome.REFUSAL,
                f"HTTP {status}: {display}",
                cause,
                http_status=status,
            )
        if status == 429:
            if retry_after_s is None:
                retry_after_s = _body_retry_after(message)
            outcome = structured_http
            if outcome is None:
                lowered = _error_message_text(message).casefold()
                if any(marker in lowered for marker in _QUOTA_TEXT_MARKERS):
                    outcome = ProviderOutcome.QUOTA
                else:
                    outcome = ProviderOutcome.RATE_LIMITED
            return ProviderError(
                provider.name,
                outcome,
                f"HTTP 429: {display}",
                cause,
                retry_after_s=retry_after_s,
                account_quota_owner=account_quota_owner,
                http_status=429,
            )
        if status == 403:
            return _classify_http_403(
                provider,
                message,
                cause=cause,
                retry_after_s=retry_after_s,
                account_quota_owner=account_quota_owner,
                structured_http=structured_http,
                content_flagged=content_flagged,
            )
        if status == 401:
            return ProviderError(
                provider.name,
                ProviderOutcome.AUTH_ERROR,
                f"HTTP {status}: {display}",
                cause,
                http_status=401,
            )
        if status == 400:
            if transport_outcome is not None:
                return ProviderError(
                    provider.name,
                    transport_outcome,
                    f"HTTP 400: {display}",
                    cause,
                    http_status=400,
                )
            if structured_http is ProviderOutcome.QUOTA:
                if retry_after_s is None:
                    retry_after_s = _body_retry_after(message)
                return ProviderError(
                    provider.name,
                    ProviderOutcome.QUOTA,
                    f"HTTP 400 quota/billing: {display}",
                    cause,
                    retry_after_s=retry_after_s,
                    account_quota_owner=account_quota_owner,
                    http_status=400,
                )
            if content_flagged:
                return ProviderError(
                    provider.name,
                    ProviderOutcome.CONTENT_FLAGGED,
                    f"HTTP 400 prompt/content flag: {display}",
                    cause,
                    http_status=400,
                )
            # Deterministic HTTP 400s are permanent request-level rejections
            # (verified live: zai 1214 'messages illegal' was retried then
            # cooled down). A generic 400 used to fall to the retryable ERROR
            # class; classify it as REFUSAL so it is never retried and never
            # drives a health transition.
            return ProviderError(
                provider.name,
                ProviderOutcome.REFUSAL,
                f"HTTP 400: {display}",
                cause,
                http_status=400,
            )
        if content_flagged:
            return ProviderError(
                provider.name,
                ProviderOutcome.CONTENT_FLAGGED,
                f"HTTP {status} prompt/content flag: {display}",
                cause,
                http_status=status,
            )
        if status in (503, 529):
            if retry_after_s is None:
                retry_after_s = _body_retry_after(message)
            return ProviderError(
                provider.name,
                ProviderOutcome.ERROR,
                f"HTTP {status}: {display}",
                cause,
                retry_after_s=retry_after_s,
                http_status=status,
            )
        return ProviderError(
            provider.name,
            ProviderOutcome.ERROR,
            f"HTTP {status}: {display}",
            cause,
            http_status=status,
        )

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
            summary_parent = getattr(self, "_summary_parent", None)
            if isinstance(summary_parent, Diffundo):
                summary_parent._merge_summary_retry_after(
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
