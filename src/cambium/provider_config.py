"""Env-keyed provider configuration loading for Diffundo.

File/document structure remains strict, while individual invalid provider
entries are quarantined to a sidecar so one typo does not disable every
provider.

Provider entries carry a tagged ``auth``/``protocol`` mode: the legacy
``api_key`` + ``chat_completions`` pair is unchanged, ``none`` entries send no
credential, and ``codex_chatgpt`` entries are pinned to
``CODEX_CHATGPT_PROFILE`` and must not carry ``base_url``/``api_key_env`` (the
profile fixes the endpoint and token flow).

``DEFAULT_SAMPLE`` documents the JSON shape without creating or writing a
configuration file. Provider files contain API-key environment variable names
only. The values are deliberately not inspected while loading; Diffundo reads
them from the environment when it makes a call. The optional ``required`` flag
is doctor metadata: it defaults to ``False`` so a missing key is a warning;
``cambium doctor`` reports a missing key as a failure only when it is ``True``.
``select_provider`` is a stateless one-shot picker: it chooses one enabled
configured provider by explicit name or by existing priority/tier order and
never reads the environment or a key value.
"""

from __future__ import annotations

import errno
import json
import logging
import math
import os
import re
import stat
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import Enum
from itertools import chain
from pathlib import Path
from typing import TYPE_CHECKING, Any, assert_never, cast
from urllib.parse import urlparse

from .atomic_file import replace_bytes
from .auth import effective_home, validate_derived_env_name, validate_provider_id
from .jsonutil import reject_duplicate_keys, reject_json_constant
from .provider_scheduler import BillingMode, CacheCapability, QuotaWindowSpec

if TYPE_CHECKING:
    from .diffundo_types import ProviderConfig, ProviderTier

logger = logging.getLogger(__name__)


class AuthMode(Enum):
    """How a provider authenticates; ``API_KEY`` is the unchanged default."""

    API_KEY = "api_key"
    NONE = "none"
    CODEX_CHATGPT = "codex_chatgpt"


class Protocol(Enum):
    """Wire protocol spoken with a provider; ``CHAT_COMPLETIONS`` is the default."""

    CHAT_COMPLETIONS = "chat_completions"
    CODEX_RESPONSES = "codex_responses"


# Pinned Codex-ChatGPT OAuth profile. A provider tagged ``auth=codex_chatgpt``
# always targets this endpoint; providers.json must not override it so a
# modified provider file can never redirect the bearer token to another URL.
# Refresh tokens are bound to the official shared public OAuth client_id below.
CODEX_CHATGPT_PROFILE: dict[str, object] = {
    "issuer": "https://auth.openai.com",
    "api_origin": "https://chatgpt.com",
    "api_path": "/backend-api/codex/responses",
    "scopes": ["openid", "profile", "email", "offline_access"],
    "client_id": "app_EMoamEEZ73f0CkXaXp7hrann",
}

DEFAULT_PROVIDER_PATH = effective_home() / ".config" / "cambium" / "providers.json"
_ENV_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
_TOP_LEVEL_FIELDS = frozenset({"providers"})
_CACHE_CAPABILITY_KEYS = frozenset(
    {
        "minimum_cacheable_tokens",
        "min_cacheable_tokens",
        "min_cacheable_block_tokens",
        "cache_ttl_s",
        "ttl_s",
        "ttl_seconds",
        "cache_ttl_seconds",
        "cache_granularity_tokens",
        "granularity",
        "granularity_tokens",
        "cache_block_granularity_tokens",
        "cache_read_price",
        "cache_read_price_per_1m",
        "cache_write_price",
        "cache_write_price_per_1m",
    }
)
_DEFAULTS: dict[str, object] = {
    "timeout_s": 30.0,
    "max_retries": 2,
    "rpm": 60,
    # Canonical routing rate spelling; ``None`` defers to legacy ``rpm``.
    "requests_per_minute": None,
    "enabled": True,
    "required": False,
    "model": "",
    "priority": 0,
    "cooldown_s": 60.0,
    "price": 0.0,
    # Admission-balancing window; 0/absent falls back to DEFAULT_TOKEN_WINDOW_ALLOWANCE.
    "token_window_allowance": 0.0,
    # Context capacity in tokens; 0/absent means undeclared (excluded by min_context_window).
    "context_window": 0,
    "max_concurrency": 1,
    # Independent concurrency cap; ``None`` preserves legacy derivation in ProviderConfig.
    "max_in_flight": None,
    "billing_mode": "metered",
    "user_agent": None,
    "quota_windows": (),
    "price_per_1m_in": 0.0,
    "price_per_1m_out": 0.0,
    "pricing_known": False,
    "throughput_hint_tps": 0.0,
    "tokens_per_s": None,
    "interactive_wall_budget_s": None,
    # Native function-call wire support is opt-in; textual JSON actions are universal.
    "supports_native_tools": False,
    "supports_python_tool": True,
    "allow_model_substitution": False,
    "supports_cache_control": False,
    "supports_prompt_cache_key": False,
    "cache_capability": None,
}
_PROVIDER_FIELDS = frozenset(
    {
        "name",
        "tier",
        "base_url",
        "api_key",
        "api_key_env",
        "auth",
        "protocol",
        "reasoning_effort",
        "price_per_1m_cached_in",
        "cache_capabilities",
        "cache",
        *_DEFAULTS,
        *_CACHE_CAPABILITY_KEYS,
    }
)
_BOOL_FIELDS = (
    "enabled",
    "required",
    "supports_native_tools",
    "supports_python_tool",
    "allow_model_substitution",
    "supports_cache_control",
    "supports_prompt_cache_key",
)
_NONNEG_NUM_FIELDS = ("cooldown_s", "price", "token_window_allowance")


class _LoadedProviders(list[Any]):
    """List-compatible provider result carrying quarantine metadata."""

    def __init__(
        self,
        providers: Sequence[object],
        *,
        quarantine_path: Path | None,
        quarantined_count: int,
    ) -> None:
        super().__init__(providers)
        self._quarantine_path = quarantine_path
        self._quarantined_count = quarantined_count


DEFAULT_SAMPLE: dict[str, list[dict[str, object]]] = {
    "providers": [
        {
            "name": "openai",
            "tier": "strong",
            "base_url": "https://api.openai.com/v1",
            "api_key_env": "CAMBIUM_PROVIDER_OPENAI_API_KEY",
            "required": False,
            "timeout_s": 30.0,
            "max_retries": 2,
            "rpm": 60,
            "enabled": True,
            "model": "gpt-5.6",
            "priority": 0,
            "cooldown_s": 60.0,
            "price": 0.0,
        },
        {
            "name": "llama-cpp",
            "tier": "fast",
            "base_url": "http://127.0.0.1:8080/v1",
            "api_key_env": "CAMBIUM_PROVIDER_LLAMA_CPP_API_KEY",
            "required": False,
            "timeout_s": 30.0,
            "max_retries": 0,
            "rpm": 120,
            "enabled": True,
            "model": "local-model",
            "priority": 1,
            "cooldown_s": 10.0,
            "price": 0.0,
        },
    ]
}

_VALID_TIERS = frozenset({"fast", "balanced", "strong", "reasoning"})
# Plaintext http transport is permitted only for loopback hosts; every remote
# provider must use https so Authorization: Bearer keys stay encrypted in transit.
_LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})

# Quarantine sidecars are bounded diagnostics, never a second configuration store.
MAX_QUARANTINE_RECORD_BYTES = 64 * 1024
MAX_QUARANTINE_SIDECAR_BYTES = 1024 * 1024
_MAX_QUARANTINE_ENTRY_DEPTH = 128
_MAX_QUARANTINE_ENTRY_NODES = 100_000
_QUARANTINE_SECRET_KEY_RE = re.compile(r"(?:key|token|secret|credential)", re.IGNORECASE)
_QUARANTINE_LONG_ALNUM_RE = re.compile(r"[A-Za-z0-9]{60,}")
_QUARANTINE_SECRET_PREFIXES = ("sk-", "ghp_", "AKIA")
_QUARANTINE_MARKER_RE = re.compile(r"<(?:redacted:\d+|oversized: \d+ bytes)>")
_QUARANTINE_URL_CREDENTIAL_RE = re.compile(r"([A-Za-z][A-Za-z0-9+.-]*://)([^/\s@]+)@")
_QUARANTINE_EMBEDDED_SECRET_RE = re.compile(
    r"(?:(?:sk-|ghp_|AKIA)[A-Za-z0-9._-]*|[A-Za-z0-9]{60,})"
)


def is_loopback_host(hostname: str) -> bool:
    """True for the loopback host names that may use plaintext http transport."""
    return hostname in _LOOPBACK_HOSTS


class NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Fail-closed: authenticated endpoints must never follow redirects.

    urllib would otherwise replay the original request — including Authorization
    headers or refresh tokens — against the redirect target, bypassing the
    loopback/https transport guard. ``redirect_request`` raises an ``HTTPError``
    carrying the 3xx status so the caller classifies it and no follow-up request
    is ever made.
    """

    def __init__(self, message: str = "provider completion endpoints must not redirect") -> None:
        self._message = message

    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: Any,
        code: int,
        msg: str,
        headers: Any,
        newurl: str,
    ) -> urllib.request.Request:
        raise urllib.error.HTTPError(req.full_url, code, self._message, headers, fp)


def validate_transport_url(url: str, *, allow_query_fragment: bool = False) -> str:
    """Validate a transport URL and return its lowercase scheme (``http`` or ``https``).

    Rejects non-http(s) schemes, invalid ports, empty hostnames, embedded URL
    credentials, non-loopback plaintext ``http``, and (unless opted in) query
    parameters or fragments.
    """
    if not isinstance(url, str):
        raise ValueError("must be an absolute http(s) URL")
    try:
        parsed = urlparse(url)
        hostname = parsed.hostname
        _port = parsed.port
    except ValueError as exc:
        raise ValueError("must be an absolute http(s) URL") from exc
    scheme = parsed.scheme.lower()
    if scheme not in {"http", "https"} or not hostname:
        raise ValueError("must be an absolute http(s) URL")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("must not contain URL credentials")
    if not allow_query_fragment and (parsed.query or parsed.fragment):
        raise ValueError("must not contain query parameters or a fragment")
    if scheme == "http" and not is_loopback_host(hostname):
        raise ValueError(
            "http transport is allowed only for loopback hosts "
            "(localhost, 127.0.0.1, ::1); remote providers require https"
        )
    return scheme


def build_fail_closed_opener(
    scheme: str,
    *,
    redirect_message: str = "provider completion endpoints must not redirect",
) -> urllib.request.OpenerDirector:
    """Build a fail-closed urllib opener: never follow redirects, and bypass proxies for http.

    Loopback ``http`` traffic must never traverse ``HTTP_PROXY`` (which would
    capture bearer credentials); ``https`` remote endpoints keep normal proxy
    behavior.
    """
    handlers: list[urllib.request.BaseHandler] = [NoRedirectHandler(redirect_message)]
    if scheme.lower() == "http":
        handlers.append(urllib.request.ProxyHandler({}))
    return urllib.request.build_opener(*handlers)


@dataclass(frozen=True, slots=True)
class ProviderEnvSpec:
    """Validated provider fields needed by environment diagnostics."""

    name: str
    api_key_env: str
    required: bool
    api_key: str | None = None


def _error(location: str, message: str) -> ValueError:
    return ValueError(f"provider config {location}: {message}")


def _config_path(source: str | Path | None) -> Path:
    if source is None:
        configured = os.environ.get("CAMBIUM_PROVIDERS")
        return Path(configured) if configured else DEFAULT_PROVIDER_PATH
    return Path(source)


def _loads_strict_json(text: str) -> Any:
    return json.loads(
        text,
        object_pairs_hook=reject_duplicate_keys(
            lambda _key: ValueError("provider config contains duplicate JSON fields")
        ),
        parse_constant=reject_json_constant(
            lambda value: ValueError(f"provider config root: non-standard JSON constant {value!r}")
        ),
    )


def provider_quarantine_path(source: str | Path) -> Path:
    """Return the sidecar path used for invalid entries from ``source``."""
    path = Path(source)
    return path.with_name(path.name + ".quarantine")


def _quarantine_byte_length(value: str) -> int:
    return len(value.encode("utf-8", errors="surrogatepass"))


def _redact_embedded_secrets(value: str) -> str:
    redacted = _QUARANTINE_URL_CREDENTIAL_RE.sub(r"\1<redacted>@", value)
    return _QUARANTINE_EMBEDDED_SECRET_RE.sub(
        lambda match: f"<redacted:{_quarantine_byte_length(match.group(0))}>",
        redacted,
    )


def _quarantine_string(value: str, key: str | None) -> str:
    if _QUARANTINE_MARKER_RE.fullmatch(value) is not None:
        return value
    secret_key = key is not None and _QUARANTINE_SECRET_KEY_RE.search(key) is not None
    secret_shape = value.startswith(_QUARANTINE_SECRET_PREFIXES) or (
        _QUARANTINE_LONG_ALNUM_RE.search(value) is not None
    )
    if secret_key or secret_shape:
        return f"<redacted:{_quarantine_byte_length(value)}>"
    return _redact_embedded_secrets(value)


def _sanitize_quarantine_reason(reason: str) -> str:
    sanitized = _redact_embedded_secrets(reason)
    if _quarantine_byte_length(sanitized) > MAX_QUARANTINE_RECORD_BYTES:
        return f"<oversized: {_quarantine_byte_length(sanitized)} bytes>"
    return sanitized


def _quarantine_size_hint(value: object) -> int:
    """Return a bounded, non-sensitive byte-size estimate for a deep value."""
    pending: list[object] = [value]
    seen: set[int] = set()
    total = 0
    nodes = 0
    while pending and nodes < _MAX_QUARANTINE_ENTRY_NODES:
        candidate = pending.pop()
        nodes += 1
        if isinstance(candidate, str):
            total += _quarantine_byte_length(candidate)
        elif isinstance(candidate, dict | list):
            identity = id(candidate)
            if identity in seen:
                total += 9
                continue
            seen.add(identity)
            total += 2
            if isinstance(candidate, dict):
                for key, child in candidate.items():
                    if isinstance(key, str):
                        total += _quarantine_byte_length(key) + 3
                    pending.append(child)
            else:
                pending.extend(candidate)
        else:
            total += 8
    return max(total + len(pending) * 8, 1)


def _sanitize_quarantine_scalar(value: object, key: str | None) -> object:
    if isinstance(value, str):
        return _quarantine_string(value, key)
    if value is None or isinstance(value, bool | int):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else "<non-finite>"
    return "<unserializable>"


def _sanitize_quarantine_entry(entry: object) -> object:
    """Copy an entry iteratively, redacting secret-shaped string values."""
    if not isinstance(entry, dict | list):
        return _sanitize_quarantine_scalar(entry, None)

    def _emit(container: object, key: object, item: object) -> None:
        if isinstance(container, dict):
            container[key] = item
        else:
            cast(list[object], container).append(item)

    root: object = {} if isinstance(entry, dict) else []
    active = {id(entry)}
    frames: list[tuple[object, object, Any, int, int]] = [
        (
            entry,
            root,
            iter(entry.items()) if isinstance(entry, dict) else iter(enumerate(entry)),
            0,
            id(entry),
        )
    ]
    nodes = 1
    while frames:
        original, output, iterator, depth, identity = frames[-1]
        try:
            raw_key, child = next(iterator)
        except StopIteration:
            active.discard(identity)
            frames.pop()
            continue

        key = raw_key if isinstance(original, dict) and isinstance(raw_key, str) else None
        safe_key = (
            _quarantine_string(raw_key, None)
            if isinstance(raw_key, str)
            else f"<key:{type(raw_key).__name__}>"
        )
        if not isinstance(child, dict | list):
            _emit(output, safe_key, _sanitize_quarantine_scalar(child, key))
            continue
        if depth >= _MAX_QUARANTINE_ENTRY_DEPTH or nodes >= _MAX_QUARANTINE_ENTRY_NODES:
            _emit(output, safe_key, f"<oversized: {_quarantine_size_hint(child)} bytes>")
        elif id(child) in active:
            _emit(output, safe_key, "<cyclic>")
        else:
            safe_child: object = {} if isinstance(child, dict) else []
            _emit(output, safe_key, safe_child)
            active.add(id(child))
            nodes += 1
            frames.append(
                (
                    child,
                    safe_child,
                    iter(child.items()) if isinstance(child, dict) else iter(enumerate(child)),
                    depth + 1,
                    id(child),
                )
            )
    return root


def _quarantine_json_bytes(value: object, *, indent: int | None = None) -> bytes:
    """Serialize quarantine data as ASCII-safe, finite JSON bytes."""
    if indent is None:
        rendered = json.dumps(
            value, ensure_ascii=True, allow_nan=False, sort_keys=True, separators=(",", ":")
        )
    else:
        rendered = json.dumps(
            value, ensure_ascii=True, allow_nan=False, sort_keys=True, indent=indent
        )
    return rendered.encode("ascii")


def _bounded_quarantine_entry(entry: object) -> object:
    safe_entry = _sanitize_quarantine_entry(entry)
    try:
        serialized_entry = _quarantine_json_bytes(safe_entry)
    except (OverflowError, RecursionError, TypeError, UnicodeEncodeError, ValueError):
        safe_entry = "<unserializable>"
        serialized_entry = _quarantine_json_bytes(safe_entry)
    if len(serialized_entry) > MAX_QUARANTINE_RECORD_BYTES:
        return f"<oversized: {len(serialized_entry)} bytes>"
    return safe_entry


def _quarantine_record(entry: object, reason: str) -> dict[str, object]:
    return {
        "entry": _bounded_quarantine_entry(entry),
        "reason": _sanitize_quarantine_reason(reason),
        "quarantined_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
    }


def _quarantine_record_key(record: object) -> tuple[str, str] | None:
    if not isinstance(record, dict) or not isinstance(reason := record.get("reason"), str):
        return None
    try:
        return _quarantine_json_bytes(record.get("entry")).decode("ascii"), reason
    except (OverflowError, RecursionError, TypeError, UnicodeEncodeError, ValueError):
        return None


def _read_quarantine_sidecar(path: Path) -> tuple[list[object], bool]:
    """Read a regular sidecar without following a replaceable final symlink."""
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    descriptor: int | None = None
    try:
        try:
            descriptor = os.open(path, flags)
        except FileNotFoundError:
            return [], False
        except OSError as exc:
            if exc.errno in {errno.ELOOP, getattr(errno, "EMLINK", -1)}:
                raise OSError(f"provider quarantine path must not be a symlink: {path}") from exc
            raise

        sidecar_stat = os.fstat(descriptor)
        if not stat.S_ISREG(sidecar_stat.st_mode):
            raise OSError(f"provider quarantine path is not a file: {path}")
        raw = b""
        oversized = sidecar_stat.st_size > MAX_QUARANTINE_SIDECAR_BYTES
        if not oversized:
            sidecar = os.fdopen(descriptor, "rb")
            descriptor = None
            with sidecar:
                raw = sidecar.read(MAX_QUARANTINE_SIDECAR_BYTES + 1)
            oversized = len(raw) > MAX_QUARANTINE_SIDECAR_BYTES
        if oversized:
            logger.warning(
                "provider quarantine sidecar %s exceeds the %d-byte limit; "
                "new records were not appended",
                path,
                MAX_QUARANTINE_SIDECAR_BYTES,
            )
            return [], True
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ValueError(f"invalid provider quarantine JSON in {path}: {exc}") from exc
    finally:
        if descriptor is not None:
            os.close(descriptor)

    try:
        existing_raw = _loads_strict_json(text)
    except (json.JSONDecodeError, RecursionError) as exc:
        raise ValueError(f"invalid provider quarantine JSON in {path}: {exc}") from exc
    if not isinstance(existing_raw, list):
        raise ValueError(f"provider quarantine file {path}: must be a list")
    return existing_raw, False


def _sanitize_record_dict(item: dict[str, object]) -> dict[str, object]:
    updated = dict(item)
    if "entry" in updated:
        updated["entry"] = _bounded_quarantine_entry(updated["entry"])
    if isinstance(reason := updated.get("reason"), str):
        updated["reason"] = _sanitize_quarantine_reason(reason)
    return updated


def _append_quarantine(source: Path, records: Sequence[dict[str, object]]) -> Path | None:
    """Merge newly quarantined entries into the source's JSON-list sidecar."""
    if not records:
        return None
    path = provider_quarantine_path(source)
    existing, sidecar_limited = _read_quarantine_sidecar(path)
    if sidecar_limited:
        return path
    existing = [
        _sanitize_record_dict(item) if isinstance(item, dict) else item for item in existing
    ]
    existing_keys = {key for item in existing if (key := _quarantine_record_key(item)) is not None}

    additions: list[dict[str, object]] = []
    for raw_record in records:
        record = _sanitize_record_dict(raw_record)
        key = _quarantine_record_key(record)
        if key is None or key not in existing_keys:
            additions.append(record)
            if key is not None:
                existing_keys.add(key)
    if not additions:
        return path

    chunks: list[bytes] = []
    payload_size = 3  # Empty array plus newline; each item adds its bytes and two separators.
    for index, item in enumerate(chain(existing, additions)):
        remaining = len(additions) - max(0, index - len(existing))
        try:
            # A singleton array gives exactly the indentation of an item in the final array.
            chunk = _quarantine_json_bytes([item], indent=2)[2:-2]
        except (OverflowError, RecursionError, TypeError, UnicodeEncodeError, ValueError):
            logger.warning(
                "provider quarantine sidecar %s could not safely serialize %d new record(s); "
                "remaining records were not appended",
                path,
                remaining,
            )
            break
        if payload_size + len(chunk) + 2 > MAX_QUARANTINE_SIDECAR_BYTES:
            logger.warning(
                "provider quarantine sidecar %s reached the %d-byte limit; "
                "%d new record(s) were not appended",
                path,
                MAX_QUARANTINE_SIDECAR_BYTES,
                remaining,
            )
            break
        chunks.append(chunk)
        payload_size += len(chunk) + 2
    if len(chunks) <= len(existing):
        return path

    replace_bytes(path, b"[\n" + b",\n".join(chunks) + b"\n]\n")
    return path


def _log_quarantine(
    source: Path, quarantine_path: Path, records: Sequence[dict[str, object]]
) -> None:
    logger.warning(
        "provider config warning: quarantined %d invalid provider entr%s to %s",
        len(records),
        "y" if len(records) == 1 else "ies",
        quarantine_path,
        extra={
            "event": "provider_config_quarantined",
            "config_path": str(source),
            "quarantine_path": str(quarantine_path),
            "quarantined_count": len(records),
            "reasons": tuple(
                reason for record in records if isinstance(reason := record.get("reason"), str)
            ),
        },
    )


def provider_quarantine_notice(providers: Sequence[object]) -> str | None:
    """Return a content-free warning for a load that quarantined entries."""
    count = getattr(providers, "_quarantined_count", 0)
    path = getattr(providers, "_quarantine_path", None)
    if not isinstance(count, int) or count <= 0 or not isinstance(path, Path):
        return None
    noun = "entry" if count == 1 else "entries"
    return (
        f"quarantined {count} invalid provider {noun} to {path}; "
        "valid provider entries remain available"
    )


def all_providers_quarantined_path(providers: Sequence[object]) -> Path | None:
    """Return the sidecar path when a load produced no live providers."""
    path = getattr(providers, "_quarantine_path", None)
    count = getattr(providers, "_quarantined_count", 0)
    if not providers and isinstance(count, int) and count > 0 and isinstance(path, Path):
        return path
    return None


def _require_string(value: object, location: str) -> str:
    if not isinstance(value, str):
        raise _error(location, "must be a string")
    return value


def _require_bool(value: object, location: str) -> bool:
    if type(value) is not bool:
        raise _error(location, "must be a boolean")
    return value


def _require_number(
    value: object,
    location: str,
    *,
    positive: bool = False,
    nonnegative: bool = False,
) -> float:
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise _error(location, "must be a number")
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        raise _error(location, "must be a number") from None
    if not math.isfinite(number):
        raise _error(location, "must be a finite number")
    if positive and number <= 0:
        raise _error(location, "must be greater than 0")
    if nonnegative and number < 0:
        raise _error(location, "must not be negative")
    return number


def _require_integer(
    value: object,
    location: str,
    *,
    positive: bool = False,
    nonnegative: bool = False,
) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise _error(location, "must be an integer")
    if positive and value <= 0:
        raise _error(location, "must be greater than 0")
    if nonnegative and value < 0:
        raise _error(location, "must not be negative")
    return value


def _parse_enum[EnumT: Enum](
    value: object,
    enum_cls: type[EnumT],
    location: str,
    type_msg: str,
    label: str,
    *,
    sort_choices: bool = True,
) -> EnumT:
    if not isinstance(value, str):
        raise _error(location, type_msg)
    try:
        return enum_cls(value)
    except ValueError as exc:
        members = [member.value for member in enum_cls]
        choices = ", ".join(sorted(members) if sort_choices else members)
        raise _error(location, f"invalid {label} {value!r}; expected {choices}") from exc


def _validate_base_url(value: object, location: str) -> str:
    base_url = _require_string(value, location)
    try:
        validate_transport_url(base_url, allow_query_fragment=False)
    except ValueError as exc:
        raise _error(location, str(exc)) from exc
    return base_url


def _validate_api_key_env(value: object, location: str, provider: str) -> str:
    api_key_env = _require_string(value, location)
    if _ENV_NAME.fullmatch(api_key_env) is None:
        raise _error(location, "must be a non-empty environment-variable NAME")
    try:
        return validate_derived_env_name(provider, api_key_env)
    except ValueError as exc:
        raise _error(location, "must be the derived CAMBIUM provider environment name") from exc


def _parse_quota_windows(value: object, location: str) -> tuple[QuotaWindowSpec, ...]:
    if value in (None, ()):
        return ()
    if not isinstance(value, list):
        raise _error(location, "must be a list")
    windows: list[QuotaWindowSpec] = []
    names: set[str] = set()
    for index, item in enumerate(value):
        if not isinstance(item, dict):
            raise _error(f"{location}[{index}]", "must be an object")
        try:
            window = QuotaWindowSpec.from_mapping(item)
        except ValueError as exc:
            raise _error(f"{location}[{index}]", str(exc)) from exc
        if window.name in names:
            raise _error(f"{location}[{index}].name", "must be unique per provider")
        names.add(window.name)
        windows.append(window)
    return tuple(windows)


def _parse_cache_capability(raw: Mapping[str, object], location: str) -> CacheCapability:
    """Parse nested or flat provider cache capability metadata.

    Accepts ``cache`` / ``cache_capability`` / ``cache_capabilities`` or flat
    keys at the config boundary while normalizing into one typed object and
    rejecting conflicting or duplicate declarations.
    """
    nested_values: list[Mapping[str, object]] = []
    for key in ("cache_capability", "cache_capabilities", "cache"):
        if (value := raw.get(key)) is not None:
            if not isinstance(value, dict):
                raise _error(f"{location}.{key}", "must be an object")
            nested_values.append(value)
    if len(nested_values) > 1:
        first = dict(nested_values[0])
        if any(dict(value) != first for value in nested_values[1:]):
            raise _error(location, "cache capability aliases disagree")

    flat_values = {key: raw[key] for key in _CACHE_CAPABILITY_KEYS if key in raw}
    nested = dict(nested_values[0]) if nested_values else {}
    overlap = set(flat_values) & set(nested)
    if overlap:
        raise _error(
            location,
            "cache capability fields are declared both nested and flat: "
            + ", ".join(sorted(overlap)),
        )
    values = {**nested, **flat_values}
    if not values:
        return CacheCapability()
    try:
        return CacheCapability.from_mapping(values)
    except (TypeError, ValueError) as exc:
        raise _error(f"{location}.cache_capability", str(exc)) from exc


def _has_explicit_cache_read_price(raw: Mapping[str, object]) -> bool:
    return (
        "cache_read_price" in raw
        or "cache_read_price_per_1m" in raw
        or any(
            isinstance(nested := raw.get(key), dict)
            and ("cache_read_price" in nested or "cache_read_price_per_1m" in nested)
            for key in ("cache_capability", "cache_capabilities", "cache")
        )
    )


def _resolve_provider_cache_capability(
    raw: dict[str, object], location: str
) -> tuple[CacheCapability, bool]:
    # Preserve legacy ``price_per_1m_cached_in`` as the effective cache-read
    # tariff when no explicit ``cache_read_price`` was supplied in the cache block,
    # and reject conflicting declarations when both are supplied.
    cache_capability = _parse_cache_capability(raw, location)
    has_explicit_read_price = _has_explicit_cache_read_price(raw)
    if "price_per_1m_cached_in" not in raw:
        return cache_capability, has_explicit_read_price
    cached_in = _require_number(
        raw["price_per_1m_cached_in"], f"{location}.price_per_1m_cached_in", nonnegative=True
    )
    if has_explicit_read_price:
        if cached_in != cache_capability.cache_read_price:
            raise _error(
                location,
                "price_per_1m_cached_in and cache_read_price must agree when both are declared",
            )
        return cache_capability, True
    try:
        return (
            CacheCapability(
                minimum_cacheable_tokens=cache_capability.minimum_cacheable_tokens,
                cache_ttl_s=cache_capability.cache_ttl_s,
                cache_granularity_tokens=cache_capability.cache_granularity_tokens,
                cache_read_price=cached_in,
                cache_write_price=cache_capability.cache_write_price,
            ),
            False,
        )
    except ValueError as exc:
        raise _error(f"{location}.price_per_1m_cached_in", str(exc)) from exc


def _validate_identity_and_transport(raw: dict[str, object], location: str) -> dict[str, Any]:
    unknown = sorted(set(raw) - _PROVIDER_FIELDS)
    if unknown:
        raise _error(location, f"unknown field(s): {', '.join(map(repr, unknown))}")
    missing = sorted(field for field in ("name", "tier") if field not in raw)
    if missing:
        raise _error(location, f"missing required field(s): {', '.join(missing)}")

    name = _require_string(raw["name"], f"{location}.name")
    try:
        validate_provider_id(name)
    except ValueError as exc:
        raise _error(f"{location}.name", "must be a valid provider id") from exc

    tier_value = raw["tier"]
    if not isinstance(tier_value, str):
        raise _error(f"{location}.tier", "must be a tier name")
    if tier_value not in _VALID_TIERS:
        raise _error(
            f"{location}.tier",
            f"invalid tier {tier_value!r}; expected {', '.join(sorted(_VALID_TIERS))}",
        )

    auth = _parse_enum(
        raw.get("auth", AuthMode.API_KEY.value),
        AuthMode,
        f"{location}.auth",
        "must be an auth mode name",
        "auth mode",
    )
    protocol = _parse_enum(
        raw.get("protocol", Protocol.CHAT_COMPLETIONS.value),
        Protocol,
        f"{location}.protocol",
        "must be a protocol name",
        "protocol",
    )
    api_key = _require_string(raw["api_key"], f"{location}.api_key") if "api_key" in raw else None

    if protocol is Protocol.CODEX_RESPONSES and auth is not AuthMode.CODEX_CHATGPT:
        raise _error(
            f"{location}.auth",
            f"protocol {Protocol.CODEX_RESPONSES.value!r} requires auth "
            f"{AuthMode.CODEX_CHATGPT.value!r}",
        )
    if auth is AuthMode.CODEX_CHATGPT:
        if protocol is not Protocol.CODEX_RESPONSES:
            raise _error(
                f"{location}.protocol",
                f"auth {AuthMode.CODEX_CHATGPT.value!r} requires protocol "
                f"{Protocol.CODEX_RESPONSES.value!r}",
            )
        for forbidden in ("base_url", "api_key_env"):
            if forbidden in raw:
                raise _error(
                    f"{location}.{forbidden}",
                    f"must not be set with auth {AuthMode.CODEX_CHATGPT.value!r}: "
                    "the pinned CODEX_CHATGPT_PROFILE fixes the endpoint and token flow",
                )
        base_url, api_key_env = "", ""
    else:
        if "base_url" not in raw:
            raise _error(location, "missing required field(s): base_url")
        base_url = _validate_base_url(raw["base_url"], f"{location}.base_url")
        api_key_env = (
            _validate_api_key_env(raw["api_key_env"], f"{location}.api_key_env", name)
            if "api_key_env" in raw
            else ""
        )

    return {
        "name": name,
        "tier": tier_value,
        "auth": auth,
        "protocol": protocol,
        "api_key": api_key,
        "base_url": base_url,
        "api_key_env": api_key_env,
    }


def _paired_positive_int(
    raw: dict[str, object],
    values: dict[str, object],
    legacy_key: str,
    canonical_key: str,
    location: str,
) -> tuple[int, int | None]:
    legacy = _require_integer(values[legacy_key], f"{location}.{legacy_key}", positive=True)
    raw_canonical = raw.get(canonical_key)
    if raw_canonical is None:
        return legacy, None
    canonical = _require_integer(raw_canonical, f"{location}.{canonical_key}", positive=True)
    if legacy_key in raw and canonical != legacy:
        raise _error(
            location, f"{legacy_key} and {canonical_key} must agree when both are declared"
        )
    return legacy, canonical


def _validate_pricing(
    raw: dict[str, object],
    legacy_price: float,
    location: str,
    *,
    cache_capability: CacheCapability,
    has_explicit_read_price: bool,
) -> dict[str, Any]:
    price_in = _require_number(
        raw.get("price_per_1m_in", legacy_price), f"{location}.price_per_1m_in", nonnegative=True
    )
    if "price_per_1m_cached_in" in raw or has_explicit_read_price:
        price_cached = cache_capability.cache_read_price
    else:
        price_cached = price_in
    price_out = _require_number(
        raw.get("price_per_1m_out", legacy_price), f"{location}.price_per_1m_out", nonnegative=True
    )
    pricing_known = _require_bool(
        raw.get(
            "pricing_known",
            has_explicit_read_price
            or any(
                k in raw
                for k in ("price", "price_per_1m_in", "price_per_1m_cached_in", "price_per_1m_out")
            ),
        ),
        f"{location}.pricing_known",
    )
    return {
        "price_per_1m_in": price_in,
        "price_per_1m_cached_in": price_cached,
        "price_per_1m_out": price_out,
        "pricing_known": pricing_known,
    }


def normalize_protocol_reasoning_effort(protocol: Protocol, effort: str) -> str:
    """Normalize ``effort`` onto values accepted by ``protocol``."""
    stripped = effort.strip()
    match protocol:
        case Protocol.CHAT_COMPLETIONS:
            return "high" if stripped.casefold() == "xhigh" else stripped
        case Protocol.CODEX_RESPONSES:
            return stripped
        case _:
            assert_never(protocol)


def _validate_throughput_and_strings(
    raw: dict[str, object], values: dict[str, object], protocol: Protocol, location: str
) -> dict[str, Any]:
    throughput_hint_tps = _require_number(
        values["throughput_hint_tps"], f"{location}.throughput_hint_tps", nonnegative=True
    )
    raw_tps = raw.get("tokens_per_s")
    tokens_per_s = (
        None
        if raw_tps is None
        else _require_number(raw_tps, f"{location}.tokens_per_s", nonnegative=True)
    )
    if (
        tokens_per_s is not None
        and "throughput_hint_tps" in raw
        and throughput_hint_tps
        not in (
            0,
            tokens_per_s,
        )
    ):
        raise _error(
            location, "throughput_hint_tps and tokens_per_s must agree when both are declared"
        )
    wall_raw = values["interactive_wall_budget_s"]
    interactive_wall_budget_s = (
        None
        if wall_raw is None
        else _require_number(wall_raw, f"{location}.interactive_wall_budget_s", positive=True)
    )

    reasoning_effort = raw.get("reasoning_effort")
    if reasoning_effort is not None:
        if not isinstance(reasoning_effort, str) or not reasoning_effort.strip():
            raise _error(f"{location}.reasoning_effort", "must be a non-empty string")
        reasoning_effort = normalize_protocol_reasoning_effort(protocol, reasoning_effort)

    user_agent = raw.get("user_agent")
    if user_agent is not None:
        if not isinstance(user_agent, str) or not user_agent.strip():
            raise _error(f"{location}.user_agent", "must be a non-empty string")
        user_agent = user_agent.strip()

    return {
        "throughput_hint_tps": throughput_hint_tps,
        "tokens_per_s": tokens_per_s,
        "interactive_wall_budget_s": interactive_wall_budget_s,
        "reasoning_effort": reasoning_effort,
        "user_agent": user_agent,
    }


def _validate_provider_mapping(raw: object, index: int) -> dict[str, Any]:
    location = f"providers[{index}]"
    if not isinstance(raw, dict):
        raise _error(location, "must be an object")

    result = _validate_identity_and_transport(raw, location)
    values = {**_DEFAULTS, **raw}
    result["timeout_s"] = _require_number(
        values["timeout_s"], f"{location}.timeout_s", positive=True
    )
    result["max_retries"] = _require_integer(
        values["max_retries"], f"{location}.max_retries", nonnegative=True
    )
    result["rpm"], result["requests_per_minute"] = _paired_positive_int(
        raw, values, "rpm", "requests_per_minute", location
    )
    result["max_concurrency"], result["max_in_flight"] = _paired_positive_int(
        raw, values, "max_concurrency", "max_in_flight", location
    )
    for key in _BOOL_FIELDS:
        result[key] = _require_bool(values[key], f"{location}.{key}")
    model = _require_string(values["model"], f"{location}.model")
    if not model.strip():
        raise _error(f"{location}.model", "must not be blank")
    result["model"] = model
    result["priority"] = _require_integer(values["priority"], f"{location}.priority")
    for key in _NONNEG_NUM_FIELDS:
        result[key] = _require_number(values[key], f"{location}.{key}", nonnegative=True)
    result["context_window"] = _require_integer(
        values["context_window"], f"{location}.context_window", nonnegative=True
    )
    result["billing_mode"] = _parse_enum(
        values["billing_mode"],
        BillingMode,
        f"{location}.billing_mode",
        "must be a billing-mode string",
        "billing mode",
        sort_choices=False,
    )
    result["quota_windows"] = _parse_quota_windows(
        raw.get("quota_windows", []), f"{location}.quota_windows"
    )
    cache_capability, has_explicit_read_price = _resolve_provider_cache_capability(raw, location)
    result["cache_capability"] = cache_capability
    result.update(
        _validate_pricing(
            raw,
            result["price"],
            location,
            cache_capability=cache_capability,
            has_explicit_read_price=has_explicit_read_price,
        )
    )
    result.update(_validate_throughput_and_strings(raw, values, result["protocol"], location))
    return result


def _validated_provider_mappings(
    raw: object,
    *,
    source: Path | None = None,
    quarantined: list[dict[str, object]] | None = None,
) -> list[dict[str, Any]]:
    if not isinstance(raw, dict):
        raise _error("root", "must be an object with a 'providers' field")
    unknown = sorted(set(raw) - _TOP_LEVEL_FIELDS)
    if unknown:
        raise _error("root", f"unknown field(s): {', '.join(map(repr, unknown))}")
    if "providers" not in raw:
        raise _error("root", "missing required field(s): providers")
    entries = raw.get("providers")
    if not isinstance(entries, list):
        raise _error("providers", "must be a list")

    seen_raw_names: set[str] = set()
    for index, entry in enumerate(entries):
        if isinstance(entry, dict) and isinstance(name := entry.get("name"), str):
            if name in seen_raw_names:
                raise _error(f"providers[{index}].name", f"duplicate provider name {name!r}")
            seen_raw_names.add(name)

    mappings: list[dict[str, Any]] = []
    env_names: dict[str, str] = {}
    records = quarantined if quarantined is not None else []
    for index, entry in enumerate(entries):
        try:
            mapping = _validate_provider_mapping(entry, index)
        except ValueError as exc:
            if source is None:
                raise
            records.append(_quarantine_record(entry, str(exc)))
            continue
        env_name = mapping["api_key_env"]
        if env_name:
            previous = env_names.get(env_name)
            if previous is not None:
                raise _error(
                    f"providers[{index}].name",
                    f"provider mapping collides with provider {previous!r}",
                )
            env_names[env_name] = mapping["name"]
        mappings.append(mapping)

    if source is not None and records:
        quarantine_path = _append_quarantine(source, records)
        if quarantine_path is not None:
            _log_quarantine(source, quarantine_path, records)
    return mappings


def _to_env_specs(mappings: Sequence[dict[str, Any]]) -> tuple[ProviderEnvSpec, ...]:
    return tuple(
        ProviderEnvSpec(
            name=m["name"],
            api_key_env=m["api_key_env"],
            required=m["required"],
            api_key=m["api_key"],
        )
        for m in mappings
    )


def validate_provider_specs(raw: object) -> tuple[ProviderEnvSpec, ...]:
    """Validate a provider document without importing the Diffundo router."""
    return _to_env_specs(_validated_provider_mappings(raw))


def _provider_from_values(values: dict[str, Any]) -> ProviderConfig:
    from .diffundo_types import ProviderConfig, ProviderTier

    kwargs = {k: v for k, v in values.items() if k not in ("required", "price")}
    kwargs["tier"] = ProviderTier(values["tier"])
    provider_constructor = cast(Callable[..., "ProviderConfig"], ProviderConfig)
    return provider_constructor(**kwargs)


def _read_config(source: str | Path | None) -> object:
    path = _config_path(source)
    if not path.is_file():
        raise FileNotFoundError(
            f"provider config file not found: {path} "
            f"(set CAMBIUM_PROVIDERS or create {DEFAULT_PROVIDER_PATH})"
        )
    try:
        return _loads_strict_json(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError(f"invalid provider config JSON in {path}: {exc}") from exc


def load_provider_specs(source: str | Path | None = None) -> tuple[ProviderEnvSpec, ...]:
    """Load and validate provider environment metadata without Diffundo."""
    path = _config_path(source)
    records: list[dict[str, object]] = []
    return _to_env_specs(
        _validated_provider_mappings(_read_config(path), source=path, quarantined=records)
    )


def load_providers(source: str | Path | None = None) -> list[ProviderConfig]:
    """Load providers, quarantining invalid entries from a JSON config file.

    ``source`` overrides ``CAMBIUM_PROVIDERS``; with neither set, reads
    :data:`DEFAULT_PROVIDER_PATH` under the effective user's home. Presence of
    each ``api_key_env`` variable is checked at call time by Diffundo.
    Document-level structural errors remain fatal; individual entry schema
    errors are recorded in ``<source>.quarantine`` and omitted.
    """
    path = _config_path(source)
    records: list[dict[str, object]] = []
    mappings = _validated_provider_mappings(_read_config(path), source=path, quarantined=records)
    providers = [_provider_from_values(mapping) for mapping in mappings]
    return _LoadedProviders(
        providers,
        quarantine_path=provider_quarantine_path(path) if records else None,
        quarantined_count=len(records),
    )


class ProviderSelectionError(ValueError):
    """A requested provider cannot be selected from the configured set."""


def select_provider(
    providers: Sequence[ProviderConfig],
    *,
    name: str | None = None,
    tier: ProviderTier | None = None,
) -> ProviderConfig:
    """Deterministically select one enabled configured provider.

    With an explicit ``name``, returns that provider when configured and
    enabled; otherwise selects the first enabled provider by ascending
    ``priority`` (optionally restricted to ``tier``). Pure over config fields;
    never reads the environment or secret values.
    """
    quarantine_path = all_providers_quarantined_path(providers)
    if quarantine_path is not None:
        raise ProviderSelectionError(
            f"all providers quarantined to {quarantine_path}; fix or remove entries"
        )
    if name is not None:
        for provider in providers:
            if provider.name != name:
                continue
            if not provider.enabled:
                raise ProviderSelectionError(f"provider selection: provider {name!r} is disabled")
            return provider
        raise ProviderSelectionError(
            f"provider selection: no provider named {name!r} is configured"
        )

    candidates = sorted(
        (p for p in providers if p.enabled and (tier is None or p.tier is tier)),
        key=lambda p: p.priority,
    )
    if not candidates:
        if tier is not None:
            raise ProviderSelectionError(
                f"provider selection: no enabled provider configured for tier {tier.value!r}"
            )
        raise ProviderSelectionError("provider selection: no enabled provider is configured")
    return candidates[0]


__all__ = [
    "AuthMode",
    "CODEX_CHATGPT_PROFILE",
    "DEFAULT_PROVIDER_PATH",
    "DEFAULT_SAMPLE",
    "NoRedirectHandler",
    "Protocol",
    "ProviderEnvSpec",
    "ProviderSelectionError",
    "all_providers_quarantined_path",
    "build_fail_closed_opener",
    "is_loopback_host",
    "load_provider_specs",
    "load_providers",
    "provider_quarantine_notice",
    "provider_quarantine_path",
    "select_provider",
    "validate_provider_specs",
    "validate_transport_url",
]
