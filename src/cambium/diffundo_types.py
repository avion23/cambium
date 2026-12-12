"""Diffundo leaf domain types.

Value types, enums, constants, the prompt-prefix lint (D8c) and pure
usage/tool-call helpers shared by every Diffundo layer. This module is the
bottom of the ``diffundo_types -> diffundo_errors -> diffundo_wire -> diffundo``
import order and imports none of the layers above it.
"""

from __future__ import annotations

import json
import math
import re
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field, replace
from enum import Enum
from typing import Any
from urllib.parse import urlsplit

from . import __version__
from .provider_config import AuthMode, Protocol
from .provider_scheduler import BillingMode, CacheCapability, QuotaWindowSpec
from .stats import (
    INPUT_TOKEN_FIELDS,
    OUTPUT_TOKEN_FIELDS,
    cached_token_fields,
    usage_breakdown,
    valid_usage_count,
)
from .stats import reported_cached as cached_tokens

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


MAX_PROVIDER_RESPONSE_BYTES = 4 * 1024 * 1024
DEFAULT_SUMMARY_CALL_BUDGET_S = 120.0
DEFAULT_PAUSE_TIMEOUT_S = 15.0
DEFAULT_RETRY_BASE_DELAY_S = 1.0
DEFAULT_RETRY_MAX_DELAY_S = 20.0
REASONING_EFFORT_MULTIPLIERS: Mapping[str, float] = {
    "medium": 1.5,
    "high": 2.0,
    "max": 2.0,
    "xhigh": 3.0,
}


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
    price_per_1m_cached_in: float | None = None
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
    supports_cache_control: bool = False
    supports_prompt_cache_key: bool = False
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
        in_flight = self.max_concurrency if self.max_in_flight is None else self.max_in_flight
        if isinstance(in_flight, bool) or not isinstance(in_flight, int) or in_flight <= 0:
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
        if self.price_per_1m_cached_in is not None:
            if (
                isinstance(self.price_per_1m_cached_in, bool)
                or not isinstance(self.price_per_1m_cached_in, int | float)
                or not math.isfinite(float(self.price_per_1m_cached_in))
                or float(self.price_per_1m_cached_in) < 0
            ):
                raise ValueError("price_per_1m_cached_in must be a finite non-negative number")
            object.__setattr__(self, "price_per_1m_cached_in", float(self.price_per_1m_cached_in))
        object.__setattr__(
            self,
            "_independent_capacity_model",
            explicit_rate or explicit_in_flight or self.max_concurrency != 1,
        )

    def _replace_preserving_capacity(self, **changes: Any) -> ProviderConfig:
        cloned = replace(self, **changes)
        object.__setattr__(cloned, "_independent_capacity_model", self._independent_capacity_model)
        return cloned

    def with_reasoning_effort(self, reasoning_effort: str | None) -> ProviderConfig:
        """Return a copy with ``reasoning_effort`` updated, preserving capacity metadata."""
        if self.reasoning_effort == reasoning_effort:
            return self
        return self._replace_preserving_capacity(reasoning_effort=reasoning_effort)

    def with_model(self, model: str) -> ProviderConfig:
        """Return a copy with ``model`` updated, preserving capacity metadata."""
        if self.model == model:
            return self
        return self._replace_preserving_capacity(model=model)


def attempt_budget(base: float, provider: ProviderConfig) -> float:
    """Return the per-attempt budget for a provider's reasoning effort."""
    effort = (provider.reasoning_effort or "").strip().casefold()
    return base * REASONING_EFFORT_MULTIPLIERS.get(effort, 1.0)


def summary_reasoning_effort(effort: str | None) -> str | None:
    """Cap an explicit summary call's reasoning effort at ``low``.

    Absent effort (``None`` or blank) stays ``None`` so non-reasoning providers
    never receive a synthetic ``reasoning_effort`` field. Explicit ``none``,
    ``minimal``, and ``low`` efforts are preserved unchanged rather than raised.
    """
    if effort is None:
        return None
    normalized = effort.strip().casefold()
    if not normalized:
        return None
    if normalized in {"none", "minimal", "low"}:
        return normalized
    return "low"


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


@dataclass(frozen=True, slots=True)
class RouterConfigSnapshot:
    """Read-only reconstruction view of a router's static configuration."""

    providers: tuple[ProviderConfig, ...]
    call_budget_s: float
    pause_timeout_s: float
    breaker_window_size: int
    breaker_failure_threshold: float
    open_backoff_base: float
    retry_base_delay_s: float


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


def provider_cache_hit(usage: dict[str, Any] | None) -> bool | None:
    """Provider-reported cache-hit for one completion, or None when unknown.

    True when the normalized cached-token count is positive; False when the
    provider reports a zero count; None when cache evidence is absent. This
    records what the provider reports, the router always requests
    ``cache=False`` and never serves from a local response cache (D1).
    """
    cached = cached_tokens(usage)
    return None if cached is None else cached > 0


def _usage_token_count(value: Any, key: str) -> float:
    if value is None:
        return 0.0
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ValueError(f"usage.{key} must be numeric")
    if not valid_usage_count(value):
        raise ValueError(f"usage.{key} must be finite and non-negative")
    return float(value)


def _first_usage_count(usage: Mapping[str, Any], *keys: str) -> float:
    for key in keys:
        if usage.get(key) is not None:
            return _usage_token_count(usage[key], key)
    return 0.0


def estimate_cost(provider: ProviderConfig, usage: dict[str, Any] | None) -> float:
    if not usage:
        return 0.0
    prompt = _first_usage_count(usage, *INPUT_TOKEN_FIELDS)
    completion = _first_usage_count(usage, *OUTPUT_TOKEN_FIELDS)
    raw_cached = next(cached_token_fields(usage), None)
    cached_raw_count = (
        _usage_token_count(raw_cached[1], raw_cached[0]) if raw_cached is not None else 0.0
    )
    cache_read_raw = usage.get("cache_read_input_tokens")
    cache_read_raw_count = (
        _usage_token_count(cache_read_raw, "cache_read_input_tokens")
        if cache_read_raw is not None
        else 0.0
    )
    cache_creation_raw = usage.get("cache_creation_input_tokens")
    cache_write_raw_count = (
        _usage_token_count(cache_creation_raw, "cache_creation_input_tokens")
        if cache_creation_raw is not None
        else 0.0
    )
    breakdown = usage_breakdown(usage)
    cache_read_price = (
        provider.price_per_1m_cached_in
        if provider.price_per_1m_cached_in is not None
        else (
            provider.cache_capability.cache_read_price
            if provider.cache_capability.cache_read_price > 0
            else provider.price_per_1m_in
        )
    )
    cache_write_price = (
        provider.cache_capability.cache_write_price
        if provider.cache_capability.cache_write_price > 0
        else provider.price_per_1m_in
    )
    if breakdown.disjoint:
        uncached_in = prompt
        cache_read = cache_read_raw_count
        cache_write = cache_write_raw_count
    else:
        cache_read = min(cached_raw_count, prompt)
        uncached_in = max(0.0, prompt - cache_read)
        cache_write = 0.0
    return (
        uncached_in / 1_000_000 * provider.price_per_1m_in
        + cache_read / 1_000_000 * cache_read_price
        + cache_write / 1_000_000 * cache_write_price
        + completion / 1_000_000 * provider.price_per_1m_out
    )


def tool_call_name(tool_call: Any) -> str | None:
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


def is_opencode_destination(base_url: str) -> bool:
    hostname = urlsplit(base_url).hostname
    return hostname is not None and "opencode" in hostname.casefold()
