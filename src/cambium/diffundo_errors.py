"""Diffundo failure vocabulary and provider-error classification.

Exceptions, structured/HTTP/SSE error classification, Retry-After and
rate-limit header/body parsing, and credential redaction. Everything here is
a pure function of the error evidence; it imports only ``diffundo_types``.
"""

from __future__ import annotations

import errno
import json
import math
import re
import socket
import ssl
import time
import urllib.error
from collections.abc import Iterator, Mapping, Sequence
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any, cast

from .diffundo_types import (
    ProviderConfig,
    ProviderOutcome,
)

_URL_SPAN_RE = re.compile(r"\b([a-z][a-z0-9+.-]*://)([^\s\"'<>]+)", re.IGNORECASE)
_IPV4_RE = re.compile(r"\d{1,3}(?:\.\d{1,3}){3}\Z")
_IPV6_HOSTPORT_RE = re.compile(r"\[[0-9a-fA-F:]+\](?::(\d+))?\Z")
_AUTH_HEADER_CREDENTIALS_RE = re.compile(
    r"(\bauthorization\s*[:=]\s*(?:bearer|basic)\s+)([\"']?)([^\s,;\"']+)\2"
    r"|(\bbearer\s+)([\"']?)([^\s,;\"']{6,})\5"
    r"|(\bbasic\s+)([\"']?)(?=[A-Za-z0-9._~+/:=-]*[0-9=:+/]"
    r"|(?-i:(?=[^\s\"']*[a-z])(?=[^\s\"']*[A-Z])))"
    r"([^\s,;\"']{4,})\8",
    re.IGNORECASE,
)
_REDACTED = "[REDACTED]"


def _split_authority_tail(body: str) -> tuple[str, str]:
    for idx, ch in enumerate(body):
        if ch in "/?#":
            return body[:idx], body[idx:]
    return body, ""


def _is_valid_port(port_text: str | None) -> bool:
    if port_text is None:
        return True
    if not port_text.isascii() or not port_text.isdigit():
        return False
    port = int(port_text)
    return 1 <= port <= 65535


def _host_and_valid(text: str) -> tuple[str, bool]:
    if not text or "@" in text or "/" in text:
        return "", False
    if text.startswith("["):
        match = _IPV6_HOSTPORT_RE.fullmatch(text)
        if match is None or not _is_valid_port(match.group(1)):
            return "", False
        return text.split("]", 1)[0] + "]", True
    if ":" in text:
        host, sep, port_text = text.partition(":")
        if not host or ":" in port_text or not sep or not _is_valid_port(port_text):
            return "", False
        return host, True
    return text, True


def _is_valid_hostport(text: str) -> bool:
    return _host_and_valid(text)[1]


def _is_explicit_host(hostport: str) -> bool:
    host, valid = _host_and_valid(hostport)
    if not valid:
        return False
    if host.startswith("[") or host.casefold() == "localhost":
        return True
    if _IPV4_RE.fullmatch(host) is not None:
        return True
    return "." in host


def _redact_url_match(match: re.Match[str]) -> str:
    scheme = match.group(1)
    raw_body = match.group(2)
    body = raw_body.rstrip(".,;)")
    suffix = raw_body[len(body) :]
    authority, tail = _split_authority_tail(body)
    if "@" in authority:
        _, hostport = authority.rsplit("@", 1)
        if _is_explicit_host(hostport) or (_is_valid_hostport(hostport) and "@" not in tail):
            return f"{scheme}{_REDACTED}@{hostport}{tail}{suffix}"
    valid_authority = _is_valid_hostport(authority)
    has_malformed_slash_pw = ":" in authority and (
        not valid_authority
        or (not authority.startswith("[") and not _is_explicit_host(authority) and "@" in tail)
    )
    if has_malformed_slash_pw:
        require_explicit = valid_authority
        idx = body.rfind("@")
        while idx >= 0:
            after_at = body[idx + 1 :]
            seg, _ = _split_authority_tail(after_at)
            ok = _is_explicit_host(seg) if require_explicit else _is_valid_hostport(seg)
            if ok:
                return f"{scheme}{_REDACTED}@{after_at}{suffix}"
            idx = body.rfind("@", 0, idx)
    return match.group(0)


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
_QUOTA_TEXT_MARKERS = tuple(marker for marker in _HTTP_403_QUOTA_MARKERS if marker != "billing")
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
_CODEX_CONFIG_CODES = frozenset(
    {
        "model_not_found",
        "unsupported_model",
        "invalid_parameter",
        "unsupported_parameter",
    }
)
_STRUCTURED_CODEX_OUTCOMES = {
    **dict.fromkeys(_CODEX_CONFIG_CODES, ProviderOutcome.CONFIG_ERROR),
    "service_unavailable_error": ProviderOutcome.ERROR,
    "server_is_overloaded": ProviderOutcome.ERROR,
    "server_error": ProviderOutcome.ERROR,
}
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


def _parse_json_body(body: str | Mapping[str, Any]) -> Any:
    if isinstance(body, Mapping):
        return body
    try:
        return json.loads(body)
    except (json.JSONDecodeError, TypeError, ValueError):
        return None


def _objects_from_payload(payload: Any) -> tuple[Mapping[str, Any], ...] | None:
    if not isinstance(payload, Mapping):
        return None
    nested = payload.get("error")
    if isinstance(nested, Mapping):
        return (payload, nested)
    return (payload,)


def _error_body_objects(body: str | Mapping[str, Any]) -> tuple[Mapping[str, Any], ...] | None:
    """Return the JSON error envelope and nested error object, if present."""
    return _objects_from_payload(_parse_json_body(body))


def _tokens_from_objects(objects: tuple[Mapping[str, Any], ...]) -> tuple[str, ...]:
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


def _error_tokens(body: str | Mapping[str, Any]) -> tuple[str, ...] | None:
    """Extract normalized type/code/status values without scanning messages."""
    objects = _error_body_objects(body)
    return None if objects is None else _tokens_from_objects(objects)


def _message_text_from_objects(
    objects: tuple[Mapping[str, Any], ...] | None, fallback: str | Mapping[str, Any]
) -> str:
    if objects is None:
        return str(fallback)
    messages = [
        value
        for item in objects
        for key in ("message", "detail", "error")
        if isinstance(value := item.get(key), str)
    ]
    if messages:
        return " ".join(messages)
    return json.dumps(fallback, default=str) if isinstance(fallback, Mapping) else str(fallback)


def error_message_text(body: str | Mapping[str, Any]) -> str:
    """Return freeform error text for the legacy marker fallback."""
    return _message_text_from_objects(_error_body_objects(body), body)


def _is_http_cause(cause: BaseException | None) -> bool:
    for item in _cause_chain(cause):
        if isinstance(item, urllib.error.HTTPError | SanitizedHTTPError):
            return True
    return _cause_http_status(cause) is not None


def _local_sandbox_cause(cause: BaseException | None) -> bool:
    """Return True only when *cause* proves a local OS/process restriction."""
    if cause is None or _is_http_cause(cause):
        return False
    for item in _cause_chain(cause):
        if getattr(item, "errno", None) in (errno.EACCES, errno.EPERM):
            return True
        if any(
            type(getattr(item, field_name, None)) is int and getattr(item, field_name) in (126, 127)
            for field_name in ("returncode", "exit_code")
        ):
            return True
        if isinstance(item, OSError) and _SANDBOX_RESTRICTION_RE.search(str(item)):
            return True
    return False


def sandbox_restriction_detected(
    body: str | Mapping[str, Any], cause: BaseException | None = None
) -> bool:
    """Recognize local OS/process restrictions without misclassifying remote API errors."""
    del body
    return _local_sandbox_cause(cause)


def _codex_prompt_flagged_objects(
    objects: tuple[Mapping[str, Any], ...], message_text: str
) -> bool:
    """Require the narrow policy evidence for a recoverable codex prompt flag."""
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
    lowered = message_text.casefold()
    return any(marker in lowered for marker in _INVALID_PROMPT_POLICY_MARKERS)


def _structured_error_outcome_parsed(
    objects: tuple[Mapping[str, Any], ...] | None,
    tokens: tuple[str, ...] | None,
    message_text: str,
    *,
    policy_outcome: ProviderOutcome,
    strict_prompt_flag: bool = False,
) -> ProviderOutcome | None:
    if objects is None or tokens is None:
        return None
    prompt_flagged = (
        True if not strict_prompt_flag else _codex_prompt_flagged_objects(objects, message_text)
    )
    if any(token in _CODEX_CONFIG_CODES for token in tokens):
        return ProviderOutcome.CONFIG_ERROR
    if strict_prompt_flag and prompt_flagged:
        return ProviderOutcome.CONTENT_FLAGGED
    for token in tokens:
        if token in _STRUCTURED_CONTENT_FLAG_CODES:
            if not strict_prompt_flag and prompt_flagged:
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


def structured_error_outcome(
    body: str | Mapping[str, Any],
    *,
    policy_outcome: ProviderOutcome,
    strict_prompt_flag: bool = False,
) -> ProviderOutcome | None:
    """Classify known structured fields before looking at freeform text."""
    objects = _error_body_objects(body)
    if objects is None:
        return None
    return _structured_error_outcome_parsed(
        objects,
        _tokens_from_objects(objects),
        _message_text_from_objects(objects, body),
        policy_outcome=policy_outcome,
        strict_prompt_flag=strict_prompt_flag,
    )


def _structured_http_outcome_tokens(tokens: tuple[str, ...] | None) -> ProviderOutcome | None:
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


def structured_http_outcome(body: str | Mapping[str, Any]) -> ProviderOutcome | None:
    """Map known HTTP error codes without searching serialized JSON text."""
    return _structured_http_outcome_tokens(_error_tokens(body))


def _keyword_codex_outcome(text: str) -> ProviderOutcome:
    """Apply legacy markers only to unstructured/freeform error text."""
    lowered = text.casefold()
    if any(marker in lowered for marker in _RETRYABLE_CODEX_ERROR_MARKERS):
        return ProviderOutcome.ERROR
    if any(marker in lowered for marker in _CONFIG_CODEX_ERROR_MARKERS):
        return ProviderOutcome.CONFIG_ERROR
    if any(marker in lowered for marker in _REFUSAL_CODEX_ERROR_MARKERS):
        return ProviderOutcome.REFUSAL
    return ProviderOutcome.ERROR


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
            f"all providers failed: tried {list(providers_tried)}; last error: {last_error!r}"
        )
        super().__init__(message + exclusions)
        self.providers_tried = tuple(providers_tried)
        self.last_error = last_error
        self.reason = reason


def _cause_chain(cause: BaseException | None) -> Iterator[BaseException]:
    """Walk an exception's causes once, descending into a URLError's reason."""
    seen: set[int] = set()
    while cause is not None and id(cause) not in seen:
        seen.add(id(cause))
        yield cause
        if isinstance(cause, urllib.error.URLError) and isinstance(cause.reason, BaseException):
            cause = cause.reason
        else:
            cause = cause.__cause__


def _cause_http_status(cause: BaseException | None) -> int | None:
    """Return the first integer HTTP status carried by the cause chain."""
    for item in _cause_chain(cause):
        status = getattr(item, "status", getattr(item, "code", None))
        if type(status) is int:
            return status
    return None


def _is_dead_endpoint_cause(cause: BaseException) -> bool:
    """Whether one transport failure proves the endpoint cannot be reached."""
    if isinstance(cause, ConnectionRefusedError | socket.gaierror | ssl.SSLError):
        return True
    return isinstance(cause, OSError) and getattr(cause, "errno", None) in {
        errno.ECONNREFUSED,
        errno.ENETUNREACH,
        errno.EHOSTUNREACH,
    }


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
        if http_status is None:
            match = re.search(r"\bHTTP\s+(\d{3})\b", message, re.IGNORECASE)
            http_status = int(match.group(1)) if match is not None else None
        if http_status is None and _local_sandbox_cause(cause):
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
        self.http_status = http_status
        # A stale candidate list can race with another HALF_OPEN probe. This
        # rejection is admission control, not provider health evidence.
        self.probe_already_in_flight = probe_already_in_flight

    @property
    def is_real_death(self) -> bool:
        """Whether this run has terminal evidence that the endpoint is dead."""
        status = self.http_status
        if status is None:
            status = _cause_http_status(self.cause)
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
        if any(_is_dead_endpoint_cause(cause) for cause in _cause_chain(self.cause)):
            return True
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


_ACCOUNT_QUOTA_OWNER_KEYS = ("quota_owner", "account_quota_owner", "account_quota")


def account_quota_owner(body: str | Mapping[str, Any], api_key: str) -> str | None:
    """Provider-reported account-quota owner from an error body, else None.

    Parses an OpenAI-compatible error payload for allowlisted quota-owner
    fields at the top level, under ``error``, or under ``error.rate_limit``
    (``quota_owner`` / ``account_quota_owner`` / ``account_quota``, plus
    ``rate_limit.scope``). The extracted value is redacted like any other
    provider text. Returns ``None`` when the provider does not report one; a
    missing owner never breaks the call or the usage event (plan step 3).
    """
    payload = _parse_json_body(body)
    if not isinstance(payload, Mapping):
        return None
    candidates: list[Mapping[str, Any]] = [payload]
    error = payload.get("error")
    if isinstance(error, Mapping):
        candidates.append(error)
        rate_limit = error.get("rate_limit")
        if isinstance(rate_limit, Mapping):
            candidates.append(rate_limit)
    for candidate in candidates:
        keys: tuple[str, ...] = _ACCOUNT_QUOTA_OWNER_KEYS
        if candidate is not error and candidate is not payload:
            keys = (*keys, "scope")
        for key in keys:
            value = candidate.get(key)
            if isinstance(value, str) and value.strip():
                owner = redact_error_text(value.strip(), api_key)
                return owner if owner != _REDACTED else None
    return None


def redact_error_text(message: str, api_key: str) -> str:
    """Remove credentials while retaining safe provider diagnostics."""
    redacted = message.replace(api_key, _REDACTED) if api_key else message
    redacted = _URL_SPAN_RE.sub(_redact_url_match, redacted)

    def _replace_auth(match: re.Match[str]) -> str:
        prefix = match.group(1) or match.group(4) or match.group(7) or ""
        quote = match.group(2) or match.group(5) or match.group(8) or ""
        return f"{prefix}{quote}{_REDACTED}{quote}"

    return _AUTH_HEADER_CREDENTIALS_RE.sub(_replace_auth, redacted)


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
    return _timestamp_delay(retry_at)


def _parse_iso_timestamp_delay(value: str) -> float | None:
    if "T" not in value and "t" not in value and "-" not in value:
        return None
    normalized = value[:-1] + "+00:00" if value.endswith(("Z", "z")) else value
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    return _timestamp_delay(parsed)


def _timestamp_delay(value: datetime) -> float | None:
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    delay = value.timestamp() - time.time()
    return max(0.0, delay) if math.isfinite(delay) else None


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
    if raw_epoch >= 1e17:
        return max(0.0, raw_epoch / 1_000_000_000.0 - time.time())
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
    if isinstance(candidate, str):
        candidate = candidate.strip()
    if isinstance(candidate, int | float) or (
        isinstance(candidate, str) and _NUMERIC_DELAY_RE.match(candidate)
    ):
        parsed = _finite_nonnegative_float(candidate)
        if parsed is None or (not allow_relative and parsed == 0):
            return None
        return _epoch_to_delay(parsed, allow_relative=allow_relative)
    if not isinstance(candidate, str) or not candidate:
        return None
    stripped = candidate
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
    return _finite_nonnegative_float(_header_single(headers, name)) == 0.0


def _header_full_used(headers: Any, name: str) -> bool:
    parsed = _finite_nonnegative_float(_header_single(headers, name))
    return parsed is not None and parsed >= 100.0


def _codex_reset_delay(headers: Any) -> float | None:
    """Reset delay from the codex primary/secondary window headers."""
    exhausted: list[float] = []
    reported: list[float] = []
    for scope in ("primary", "secondary"):
        raw_after = _header_single(headers, f"x-codex-{scope}-reset-after-seconds")
        delay = _parse_duration_seconds(raw_after) if raw_after is not None else None
        if delay is None:
            raw_at = _header_single(headers, f"x-codex-{scope}-reset-at")
            if raw_at is not None:
                delay = _parse_reset_value(raw_at, allow_relative=False)
        if delay is not None:
            reported.append(delay)
            if _header_full_used(headers, f"x-codex-{scope}-used-percent"):
                exhausted.append(delay)
    return max(exhausted or reported, default=None)


_ANTHROPIC_RESET_HEADERS: tuple[tuple[str, str | None], ...] = (
    ("anthropic-ratelimit-requests-reset", "anthropic-ratelimit-requests-remaining"),
    ("anthropic-ratelimit-tokens-reset", "anthropic-ratelimit-tokens-remaining"),
    ("anthropic-ratelimit-input-tokens-reset", "anthropic-ratelimit-input-tokens-remaining"),
    ("anthropic-ratelimit-output-tokens-reset", "anthropic-ratelimit-output-tokens-remaining"),
    ("anthropic-ratelimit-unified-reset", None),
)
# Standard / OpenAI / OpenRouter x-ratelimit-reset-* headers.
_STANDARD_RESET_HEADERS: tuple[tuple[str, str | None], ...] = (
    ("x-ratelimit-reset-requests", "x-ratelimit-remaining-requests"),
    ("x-ratelimit-reset-tokens", "x-ratelimit-remaining-tokens"),
    ("x-ratelimit-reset", "x-ratelimit-remaining"),
    ("ratelimit-reset", "ratelimit-remaining"),
)


def _paired_reset_delay(headers: Any, pairs: tuple[tuple[str, str | None], ...]) -> float | None:
    """Longest reset among exhausted (reset, remaining) pairs, else among all."""
    exhausted: list[float] = []
    reported: list[float] = []
    for reset_header, remaining_header in pairs:
        raw = _header_single(headers, reset_header)
        if raw is None:
            continue
        delay = _parse_reset_value(raw, allow_relative=True)
        if delay is None:
            continue
        reported.append(delay)
        if remaining_header is not None and _header_zero_remaining(headers, remaining_header):
            exhausted.append(delay)
    return max(exhausted or reported, default=None)


def parse_rate_limit_headers(headers: Any) -> float | None:
    """Extract reset delay from provider rate-limit headers when Retry-After is absent."""
    delay = _codex_reset_delay(headers)
    if delay is None:
        delay = _paired_reset_delay(headers, _ANTHROPIC_RESET_HEADERS)
    if delay is None:
        delay = _paired_reset_delay(headers, _STANDARD_RESET_HEADERS)
    return delay


def parse_retry_after(headers: Any) -> float | None:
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
    return parse_rate_limit_headers(headers)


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


def _body_retry_after_value(payload: Any) -> float | None:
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


def body_retry_after(message: str | Mapping[str, Any]) -> float | None:
    """Read a bounded reset delay from a provider's structured error body."""
    payload = _parse_json_body(message)
    return None if payload is None else _body_retry_after_value(payload)


def _finite_nonnegative_float(value: Any) -> float | None:
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(parsed) or parsed < 0:
        return None
    return parsed


class SanitizedHTTPError(Exception):
    """HTTP failure cause without a request URL or response body."""

    def __init__(self, status: int, reason: str) -> None:
        super().__init__(f"HTTP Error {status}: {reason}")
        self.status = status


# --------------------------------------------------------------------------- #
# Codex-ChatGPT responses error classification (protocol CODEX_RESPONSES)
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


def _stream_error_outcome(error: Mapping[str, Any]) -> ProviderOutcome | None:
    """Shared structured-first classification for provider stream errors."""
    outcome = structured_http_outcome(error)
    if outcome is None:
        outcome = structured_error_outcome(
            error,
            policy_outcome=ProviderOutcome.REFUSAL,
            strict_prompt_flag=True,
        )
    if outcome is None:
        lowered = error_message_text(error).casefold()
        if any(marker in lowered for marker in _QUOTA_TEXT_MARKERS):
            return ProviderOutcome.QUOTA
        if any(marker in lowered for marker in _RATE_LIMIT_TEXT_MARKERS):
            return ProviderOutcome.RATE_LIMITED
    return outcome


def codex_stream_error(
    provider: ProviderConfig, error: Mapping[str, Any], access_token: str
) -> ProviderError:
    """Classify one in-stream codex error object into a ProviderError."""
    raw_text = json.dumps(error, default=str)
    redacted_text = redact_error_text(raw_text, access_token)
    retry_after_s = body_retry_after(error)
    quota_owner = account_quota_owner(error, access_token)
    if codex_config_400(error):
        outcome: ProviderOutcome | None = ProviderOutcome.CONFIG_ERROR
    else:
        outcome = _stream_error_outcome(error)
    if outcome is None:
        outcome = _keyword_codex_outcome(error_message_text(error))
    return ProviderError(
        provider.name,
        outcome,
        f"codex stream error: {redacted_text[:300]}",
        retry_after_s=retry_after_s,
        account_quota_owner=quota_owner,
    )


def chat_stream_error(
    provider: ProviderConfig, error: Mapping[str, Any], *, api_key: str = ""
) -> ProviderError:
    retry_after_s = body_retry_after(error)
    quota_owner = account_quota_owner(error, api_key)
    outcome = _stream_error_outcome(error)
    display = redact_error_text(error_message_text(error), api_key)[:300]
    return ProviderError(
        provider.name,
        outcome or ProviderOutcome.ERROR,
        f"chat stream error: {display or 'unknown provider error'}",
        retry_after_s=retry_after_s,
        account_quota_owner=quota_owner,
    )


def codex_config_400(message: str | Mapping[str, Any]) -> bool:
    """True when a codex error body names a model/parameter problem.

    Configuration indicators in structured ``code``, ``model``, or ``param``
    fields take precedence over policy-flag evidence. Freeform text retains
    only the established model/parameter phrases.
    """
    objects = _error_body_objects(message)
    if objects is None:
        return False
    tokens = _tokens_from_objects(objects)
    if any(token in _CODEX_CONFIG_CODES for token in tokens):
        return True
    if any(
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
    lowered = _message_text_from_objects(objects, message).casefold()
    return any(marker in lowered for marker in _CODEX_CONFIG_TEXT_MARKERS)


def _classify_http_403(
    provider: ProviderConfig,
    message: str,
    *,
    error_text: str,
    parsed_body: Any,
    cause: BaseException | None,
    retry_after_s: float | None,
    account_quota_owner: str | None,
    structured_http: ProviderOutcome | None,
    content_flagged: bool,
) -> ProviderError:
    """Classify the provider-specific meanings carried by HTTP 403."""
    retry_after_s = _retry_hint(retry_after_s, parsed_body)
    if _WAF_403_RE.search(message) or _CLOUDFLARE_1010_RE.search(message):
        # A WAF/browser block is not evidence against the provider credential.
        outcome, label = ProviderOutcome.ERROR, " WAF/network block"
    else:
        lowered = error_text.casefold()
        if structured_http is ProviderOutcome.RATE_LIMITED:
            outcome, label = ProviderOutcome.RATE_LIMITED, " request rate limit"
        elif structured_http is ProviderOutcome.QUOTA or any(
            marker in lowered for marker in _HTTP_403_QUOTA_MARKERS
        ):
            outcome, label = ProviderOutcome.QUOTA, " quota/billing"
        elif any(marker in lowered for marker in _RATE_LIMIT_TEXT_MARKERS):
            outcome, label = ProviderOutcome.RATE_LIMITED, " request rate limit"
        elif structured_http is ProviderOutcome.CONFIG_ERROR or any(
            marker in lowered for marker in _HTTP_403_MODEL_MARKERS
        ):
            outcome, label = ProviderOutcome.CONFIG_ERROR, " model entitlement"
        elif content_flagged:
            outcome, label = ProviderOutcome.CONTENT_FLAGGED, " policy/content flag"
        elif structured_http is ProviderOutcome.AUTH_ERROR:
            outcome, label = ProviderOutcome.AUTH_ERROR, " credential rejected"
        elif any(marker in lowered for marker in _HTTP_403_REFUSAL_MARKERS):
            outcome, label = ProviderOutcome.REFUSAL, " policy/content refusal"
        elif any(marker in lowered for marker in _HTTP_403_AUTH_MARKERS):
            outcome, label = ProviderOutcome.AUTH_ERROR, " credential rejected"
        else:
            # An unlabelled 403 remains fail-closed as an auth failure.
            outcome, label = ProviderOutcome.AUTH_ERROR, ""
    return ProviderError(
        provider.name,
        outcome,
        f"HTTP 403{label}: {message[:_ERROR_DISPLAY_MAX_CHARS]}",
        cause,
        retry_after_s=(
            retry_after_s
            if outcome
            in (ProviderOutcome.ERROR, ProviderOutcome.RATE_LIMITED, ProviderOutcome.QUOTA)
            else None
        ),
        account_quota_owner=account_quota_owner if outcome is ProviderOutcome.QUOTA else None,
        http_status=403,
    )


def _retry_hint(retry_after_s: float | None, parsed_body: Any) -> float | None:
    """Prefer the header delay; otherwise read one from the parsed error body."""
    if retry_after_s is not None:
        return retry_after_s
    return None if parsed_body is None else _body_retry_after_value(parsed_body)


def _classify_http_429(
    provider: ProviderConfig,
    message: str,
    *,
    error_text: str,
    parsed_body: Any,
    cause: BaseException | None,
    retry_after_s: float | None,
    quota_owner: str | None,
    structured_http: ProviderOutcome | None,
) -> ProviderError:
    """Separate exhausted quota from a transient request-rate limit."""
    outcome = structured_http
    if outcome is None:
        lowered = error_text.casefold()
        if any(marker in lowered for marker in _QUOTA_TEXT_MARKERS):
            outcome = ProviderOutcome.QUOTA
        else:
            outcome = ProviderOutcome.RATE_LIMITED
    return ProviderError(
        provider.name,
        outcome,
        f"HTTP 429: {message[:_ERROR_DISPLAY_MAX_CHARS]}",
        cause,
        retry_after_s=_retry_hint(retry_after_s, parsed_body),
        account_quota_owner=quota_owner,
        http_status=429,
    )


def _classify_http_400(
    provider: ProviderConfig,
    message: str,
    *,
    parsed_body: Any,
    cause: BaseException | None,
    retry_after_s: float | None,
    quota_owner: str | None,
    structured_http: ProviderOutcome | None,
    content_flagged: bool,
    transport_outcome: ProviderOutcome | None,
) -> ProviderError:
    """Classify the request-level meanings carried by HTTP 400."""
    display = message[:_ERROR_DISPLAY_MAX_CHARS]
    if transport_outcome is None and structured_http is ProviderOutcome.QUOTA:
        return ProviderError(
            provider.name,
            ProviderOutcome.QUOTA,
            f"HTTP 400 quota/billing: {display}",
            cause,
            retry_after_s=_retry_hint(retry_after_s, parsed_body),
            account_quota_owner=quota_owner,
            http_status=400,
        )
    # Deterministic generic 400s are permanent request-level refusals, not
    # retryable endpoint errors. A transport-specific verdict takes precedence.
    outcome = transport_outcome
    label = ""
    if outcome is None:
        if content_flagged:
            outcome, label = ProviderOutcome.CONTENT_FLAGGED, " prompt/content flag"
        else:
            outcome = ProviderOutcome.REFUSAL
    return ProviderError(
        provider.name, outcome, f"HTTP 400{label}: {display}", cause, http_status=400
    )


def classify_http(
    provider: ProviderConfig,
    status: int,
    message: str,
    *,
    transport_outcome: ProviderOutcome | None = None,
    cause: BaseException | None = None,
    retry_after_s: float | None = None,
    account_quota_owner: str | None = None,
) -> ProviderError:
    """Classify one HTTP error response into the outcome that drives the cascade.

    ``transport_outcome`` is the protocol transport's own verdict for this
    status/body (only consulted for HTTP 400).
    """
    display = message[:_ERROR_DISPLAY_MAX_CHARS]
    parsed_body = _parse_json_body(message)
    objects = _objects_from_payload(parsed_body)
    tokens = None if objects is None else _tokens_from_objects(objects)
    error_text = _message_text_from_objects(objects, message)
    structured = _structured_error_outcome_parsed(
        objects,
        tokens,
        error_text,
        policy_outcome=ProviderOutcome.CONTENT_FLAGGED,
        strict_prompt_flag=True,
    )
    structured_http = _structured_http_outcome_tokens(tokens)
    content_flagged = structured is ProviderOutcome.CONTENT_FLAGGED
    if status in (301, 302, 303, 307, 308):
        # A redirect could replay Authorization elsewhere: disable fail-closed.
        outcome, label = ProviderOutcome.AUTH_ERROR, " redirect"
        display = "provider completion endpoints must not redirect"
    elif status in (401, 429) and content_flagged:
        outcome, label = ProviderOutcome.CONTENT_FLAGGED, " policy/content flag"
    elif status == 402:
        outcome, label = ProviderOutcome.QUOTA, " quota/billing"
    elif status in (404, 410):
        outcome, label = ProviderOutcome.CONFIG_ERROR, ""
    elif status in (413, 422):
        outcome, label = (
            (ProviderOutcome.CONTENT_FLAGGED, " prompt/content flag")
            if content_flagged
            else (ProviderOutcome.REFUSAL, "")
        )
    elif status == 429:
        return _classify_http_429(
            provider,
            message,
            error_text=error_text,
            parsed_body=parsed_body,
            cause=cause,
            retry_after_s=retry_after_s,
            quota_owner=account_quota_owner,
            structured_http=structured_http,
        )
    elif status == 403:
        return _classify_http_403(
            provider,
            message,
            error_text=error_text,
            parsed_body=parsed_body,
            cause=cause,
            retry_after_s=retry_after_s,
            account_quota_owner=account_quota_owner,
            structured_http=structured_http,
            content_flagged=content_flagged,
        )
    elif status == 401:
        outcome, label = ProviderOutcome.AUTH_ERROR, ""
    elif status == 400:
        return _classify_http_400(
            provider,
            message,
            parsed_body=parsed_body,
            cause=cause,
            retry_after_s=retry_after_s,
            quota_owner=account_quota_owner,
            structured_http=structured_http,
            content_flagged=content_flagged,
            transport_outcome=transport_outcome,
        )
    elif content_flagged:
        outcome, label = ProviderOutcome.CONTENT_FLAGGED, " prompt/content flag"
    else:
        outcome, label = ProviderOutcome.ERROR, ""
    return ProviderError(
        provider.name,
        outcome,
        f"HTTP {status}{label}: {display}",
        cause,
        retry_after_s=_retry_hint(retry_after_s, parsed_body)
        if (
            outcome is ProviderOutcome.QUOTA
            or (outcome is ProviderOutcome.ERROR and status in (503, 529))
        )
        else None,
        account_quota_owner=account_quota_owner if outcome is ProviderOutcome.QUOTA else None,
        http_status=status,
    )
