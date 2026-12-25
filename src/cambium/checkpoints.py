"""Shared checkpoint, hashing/chunking, and provider-boundary primitives.

Lower-layer module shared by :mod:`cambium.worker`, :mod:`cambium.supervisor`,
and :mod:`cambium.interactive` with zero upward imports.
"""

from __future__ import annotations

import copy
import hashlib
import json
import math
import os
import re
import stat
import subprocess
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from typing import Any, TypeGuard, cast

from cambium.atomic_file import replace_text
from cambium.auth import scrub_environment
from cambium.diffundo import (
    MAX_PROVIDER_RESPONSE_BYTES,
    is_opencode_destination,
    prompt_prefix_bytes,
)
from cambium.fencing import FENCE_FILE, GENERATION_LOCK_FILE
from cambium.ipc import MAX_LINE_BYTES
from cambium.jsonutil import reject_duplicate_keys, reject_json_constant
from cambium.provider_config import AuthMode, Protocol, normalize_protocol_reasoning_effort
from cambium.results import (
    BUDGET_SUSPENSION_REASONS as BUDGET_SUSPENSION_REASONS,
)
from cambium.results import (
    SUSPENSION_REASONS as SUSPENSION_REASONS,
)
from cambium.schemas import (
    INSPECTION_GIT_OPS as INSPECTION_GIT_OPS,
)
from cambium.schemas import (
    exposed_tool_schemas as exposed_tool_schemas,
)

MAX_ENVELOPE_ITEMS = 16
MAX_OBSERVATION_BYTES = 64 * 1024
MAX_CONTEXT_MESSAGES = 512
MAX_TOOL_CALLS_PER_BATCH = 16
MAX_CONSECUTIVE_COMPACTION_DEFERRALS = 2
MAX_CHECKPOINT_BYTES = MAX_LINE_BYTES * 4

# A chunk is deliberately far below the 1 MiB IPC line cap. The provider's
# response ingress cap is the resource guard for one finish response; it is
# not a product answer-size ceiling.
MAX_RESPONSE_CHUNK_BYTES = 32 * 1024
MAX_RESPONSE_TOTAL_BYTES = MAX_PROVIDER_RESPONSE_BYTES
# A UTF-8 boundary can move a nominal chunk edge back by at most three bytes
# (the longest encoded code point). Size the count guard for that worst case so
# every response at the provider limit remains representable.
_RESPONSE_CHUNK_WORST_CASE_BYTES = MAX_RESPONSE_CHUNK_BYTES - 3
MAX_RESPONSE_CHUNKS = (
    MAX_RESPONSE_TOTAL_BYTES + _RESPONSE_CHUNK_WORST_CASE_BYTES - 1
) // _RESPONSE_CHUNK_WORST_CASE_BYTES
MAX_RESPONSE_DURABLE_TOTAL_BYTES = MAX_RESPONSE_TOTAL_BYTES * 4
MAX_RESPONSE_DURABLE_CHUNKS = (
    MAX_RESPONSE_DURABLE_TOTAL_BYTES + _RESPONSE_CHUNK_WORST_CASE_BYTES - 1
) // _RESPONSE_CHUNK_WORST_CASE_BYTES

CHECKPOINT_SCHEMA = 2
CHECKPOINT_EPOCH_SCHEMA = 6
_LEGACY_CHECKPOINT_EPOCH_SCHEMA = 4
_CHECKPOINT_CONTENT_KEYS = frozenset({"provider_messages", "continuation_suffix"})

SHA256_HEX_RE = re.compile(r"[0-9a-f]{64}\Z")
_EPOCH_REF_RE = re.compile(
    r"epoch-(?P<epoch>[0-9]{3,})-(?P<pre>[0-9a-f]{16})-"
    r"(?P<persisted>[0-9a-f]{16})\.json\Z"
)
_TURN_REF_RE = re.compile(r"turn-(?P<turn>[0-9]{3,})\.json\Z")
OBSERVATION_HEADER_RE = re.compile(r"\Atool (?P<name>[a-z_]+) ok=(?P<ok>True|False)\n")
FENCED_ACTION_RE = re.compile(r"^```[A-Za-z0-9_-]*\r?\n(.*)\r?\n?```\s*$", re.DOTALL)

_PROVIDER_BOUNDARY_KEYS = frozenset(
    {
        "provider",
        "endpoint",
        "authmode",
        "api_key_env",
        "provider_env_keys",
        "authorized_providers",
        "authorized_providers_explicit",
        "protocol",
        "model",
        "tier",
        "reasoning_effort",
        "provider_config_path",
        "supports_native_tools",
    }
)
_LEGACY_PROVIDER_BOUNDARY_KEYS = _PROVIDER_BOUNDARY_KEYS - {"supports_native_tools"}
_PROVIDER_BOUNDARY_REQUIRED_STRINGS = (
    "provider",
    "endpoint",
    "authmode",
    "protocol",
    "model",
    "tier",
    "provider_config_path",
)
_LEGACY_CACHE_KEY_FIELDS = frozenset(
    {
        "provider",
        "model",
        "protocol",
        "reasoning_effort",
        "system_sha256",
        "tools_sha256",
        "prefix_sha256",
        "suffix_sha256",
        "full_sha256",
        "prefix_bytes",
        "message_count",
        "redacted",
        "provider_boundary",
    }
)
_CACHE_KEY_FIELDS = _LEGACY_CACHE_KEY_FIELDS | {"cache_identity"}
_CACHE_KEY_INT_FIELDS = ("prefix_bytes", "message_count")
_CACHE_KEY_DIGEST_FIELDS = (
    "system_sha256",
    "tools_sha256",
    "prefix_sha256",
    "suffix_sha256",
    "full_sha256",
)
_EPOCH_CHECKPOINT_KEYS = frozenset(
    {
        "schema",
        "task_id",
        "generation",
        "epoch",
        "turn",
        "created_at",
        "cache_key",
        "provider_messages",
        "continuation_suffix",
        "admitted_child_task_ids",
        "checkpoint_ref",
        "code_changed",
        "verified_after_change",
        "verification_failed",
        "no_progress_actions",
        "budget_new_tokens",
        "previous_prompt_tokens",
        "cumulative_usage",
        "wall_deadline",
    }
)
_TURN_CHECKPOINT_REQUIRED_KEYS = frozenset(
    {
        "schema",
        "task_id",
        "task",
        "generation",
        "turn",
        "transcript",
        "usage",
        "commits_so_far",
        "workspace_hash",
        "no_progress_actions",
    }
)
_TURN_CHECKPOINT_OPTIONAL_KEYS = frozenset(
    {
        "compaction_deferred",
        "consecutive_compaction_deferrals",
        "code_changed",
        "suspension_reason",
        "budget_window",
        "context_epoch",
        "verified_after_change",
        "verification_failed",
        "epoch_checkpoint_ref",
    }
)


class ContextForkError(ValueError):
    """A context fork or resume could not be constructed safely."""


@dataclass(frozen=True, slots=True)
class CacheKeyDescriptor:
    """Compatibility contract for forking one epoch checkpoint (plan §5.2)."""

    provider: str | None
    model: str
    cache_identity: str
    protocol: str
    reasoning_effort: str | None
    system_sha256: str
    tools_sha256: str
    prefix_sha256: str
    suffix_sha256: str
    full_sha256: str
    prefix_bytes: int
    message_count: int
    redacted: bool
    provider_boundary: dict[str, Any]


@dataclass(frozen=True, slots=True)
class ContextCheckpoint:
    """Immutable content-addressed epoch checkpoint (plan §5.2)."""

    schema: int
    task_id: str
    generation: int
    epoch: int
    turn: int
    created_at: float
    cache_key: CacheKeyDescriptor
    provider_messages: list[dict[str, Any]]
    continuation_suffix: list[dict[str, Any]]
    admitted_child_task_ids: list[str]
    checkpoint_ref: str
    code_changed: bool
    verified_after_change: bool
    verification_failed: bool
    no_progress_actions: int
    budget_new_tokens: int
    # Historical wire name; stores the previous uncached prompt baseline.
    previous_prompt_tokens: int
    cumulative_usage: dict[str, int]
    wall_deadline: float

    @property
    def transcript(self) -> list[dict[str, Any]]:
        """First-pass compatibility view without the continuation suffix."""
        return self.provider_messages[1:]

    @property
    def full_messages(self) -> list[dict[str, Any]]:
        """The immutable checkpoint context before a fork/resume envelope."""
        return [*self.provider_messages, *self.continuation_suffix]


def cap_utf8(text: str, limit: int) -> str:
    """Truncate ``text`` so its UTF-8 encoding does not exceed ``limit`` bytes."""
    raw = text.encode("utf-8")
    if len(raw) <= limit:
        return text
    return raw[:limit].decode("utf-8", errors="ignore")


def safe_task_id(task_id: str) -> str:
    """Sanitize a task identifier for use as a single checkpoint directory name."""
    safe = re.sub(r"[^A-Za-z0-9_.-]", "_", task_id)
    return safe or "task"


def sha256_hex(data: bytes) -> str:
    """Return the lowercase hexadecimal SHA-256 digest of ``data``."""
    return hashlib.sha256(data).hexdigest()


def canonical_json_bytes(value: Any) -> bytes:
    """Encode JSON deterministically and reject non-finite values."""
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def messages_sha256(messages: list[dict[str, Any]]) -> str:
    """Return the canonical SHA-256 digest of a list of chat messages."""
    return sha256_hex(canonical_json_bytes(messages))


def split_checkpoint_payload(payload: dict[str, Any]) -> dict[str, Any]:
    """Nest a flat checkpoint payload into ``{schema, content, meta}`` for disk."""
    content = {key: payload[key] for key in ("provider_messages", "continuation_suffix")}
    meta = {
        key: value
        for key, value in payload.items()
        if key != "schema" and key not in _CHECKPOINT_CONTENT_KEYS
    }
    return {
        "schema": payload.get("schema", CHECKPOINT_EPOCH_SCHEMA),
        "content": content,
        "meta": meta,
    }


def join_checkpoint_payload(data: dict[str, Any]) -> dict[str, Any]:
    """Flatten a disk checkpoint into the internal flat layout."""
    if "provider_messages" in data:
        return dict(data)
    validate_exact_keys(
        data,
        frozenset({"schema", "content", "meta"}),
        "checkpoint",
        ContextForkError,
    )
    content = data["content"]
    meta = data["meta"]
    if not isinstance(content, dict) or not isinstance(meta, dict):
        raise ContextForkError("checkpoint content and meta must be objects")
    validate_exact_keys(content, _CHECKPOINT_CONTENT_KEYS, "checkpoint content", ContextForkError)
    if (set(meta) & _CHECKPOINT_CONTENT_KEYS) or "schema" in meta:
        raise ContextForkError("checkpoint meta shadows reserved keys")
    joined = dict(meta)
    joined["schema"] = data["schema"]
    joined.update(content)
    return joined


def checkpoint_address(payload: Mapping[str, Any]) -> str:
    """Return the short address for a payload with its ref removed."""
    return sha256_hex(canonical_json_bytes({**payload, "checkpoint_ref": ""}))[:16]


def atomic_json_write(path: Path, content: str) -> None:
    """Write ``content`` to ``path`` atomically with fsync."""
    replace_text(path, content, create_parent=True)


def _resolve_chunk_limits(total_limit: int | None, max_chunks: int | None) -> tuple[int, int]:
    resolved_total = MAX_RESPONSE_TOTAL_BYTES if total_limit is None else total_limit
    if type(resolved_total) is not int or resolved_total <= 0:
        raise ValueError("response total limit must be a positive integer")
    resolved_chunks = (
        (resolved_total + _RESPONSE_CHUNK_WORST_CASE_BYTES - 1) // _RESPONSE_CHUNK_WORST_CASE_BYTES
        if max_chunks is None
        else max_chunks
    )
    if type(resolved_chunks) is not int or resolved_chunks <= 0:
        raise ValueError("response chunk limit must be a positive integer")
    return resolved_total, resolved_chunks


def split_response_chunks(
    text: str,
    *,
    total_limit: int | None = None,
    max_chunks: int | None = None,
) -> tuple[str, ...]:
    """Split one finish response into UTF-8-safe, bounded wire chunks."""
    if not isinstance(text, str):
        raise TypeError("response must be a string")
    resolved_total, resolved_chunks = _resolve_chunk_limits(total_limit, max_chunks)
    raw = text.encode("utf-8")
    if len(raw) > resolved_total:
        raise ValueError(f"response exceeds the resource limit ({resolved_total} bytes)")
    if not raw:
        return ()
    chunks: list[str] = []
    offset = 0
    while offset < len(raw):
        end = min(offset + MAX_RESPONSE_CHUNK_BYTES, len(raw))
        while end > offset and end < len(raw) and (raw[end] & 0xC0) == 0x80:
            end -= 1
        if end <= offset:
            raise ValueError("response chunk boundary is not UTF-8 safe")
        chunks.append(raw[offset:end].decode("utf-8"))
        offset = end
    if len(chunks) > resolved_chunks:
        raise ValueError("response exceeds the chunk-count resource limit")
    return tuple(chunks)


def _git_bytes(worktree: Path | str, *args: str) -> bytes | None:
    try:
        proc = subprocess.run(
            ["git", "-c", "core.hooksPath=/dev/null", *args],
            cwd=worktree,
            capture_output=True,
            env=scrub_environment(),
        )
    except OSError:
        return None
    return proc.stdout if proc.returncode == 0 else None


def _add_digest_field(digest: Any, value: bytes) -> None:
    digest.update(len(value).to_bytes(8, "big"))
    digest.update(value)


def _hash_untracked_path(worktree: Path | str, digest: Any, raw_path: bytes) -> bool:
    path = Path(worktree) / os.fsdecode(raw_path)
    try:
        info = path.lstat()
        if stat.S_ISREG(info.st_mode):
            file_type = b"regular"
            content = hashlib.sha256()
            with path.open("rb") as stream:
                while chunk := stream.read(1024 * 1024):
                    content.update(chunk)
            identity = content.digest()
        elif stat.S_ISLNK(info.st_mode):
            file_type = b"symlink"
            identity = os.fsencode(os.readlink(path))
        else:
            return False
    except (OSError, ValueError):
        return False
    _add_digest_field(digest, raw_path)
    _add_digest_field(digest, file_type)
    _add_digest_field(digest, stat.S_IMODE(info.st_mode).to_bytes(4, "big"))
    _add_digest_field(digest, info.st_size.to_bytes(8, "big"))
    _add_digest_field(digest, identity)
    return True


def workspace_hash(worktree: Path | str | None) -> str | None:
    """Return a versioned identity for all non-ignored workspace content."""
    if worktree is None:
        return None
    head = _git_bytes(worktree, "rev-parse", "--verify", "HEAD")
    diff = _git_bytes(
        worktree, "diff", "HEAD", "--no-ext-diff", "--no-color", "--binary", "--full-index"
    )
    untracked = _git_bytes(worktree, "ls-files", "--others", "--exclude-standard", "-z")
    if head is None or diff is None or untracked is None:
        return None
    head = head.strip()
    if len(head) not in {40, 64} or any(byte not in b"0123456789abcdefABCDEF" for byte in head):
        return None

    paths = untracked.split(b"\0")
    if paths[-1:] == [b""]:
        paths.pop()
    paths = sorted(set(paths))
    if any(not path for path in paths):
        return None
    fence_paths = {os.fsencode(FENCE_FILE), os.fsencode(GENERATION_LOCK_FILE)}
    paths = [path for path in paths if path not in fence_paths]

    digest = hashlib.sha256()
    _add_digest_field(digest, b"cambium-workspace-v2")
    _add_digest_field(digest, head)
    _add_digest_field(digest, diff)
    for raw_path in paths:
        if not _hash_untracked_path(worktree, digest, raw_path):
            return None
    return digest.hexdigest()


def validate_exact_keys(
    value: Mapping[str, Any],
    expected: frozenset[str],
    label: str,
    exc_type: type[Exception],
) -> None:
    """Require ``value`` to carry ``expected`` keys with no omissions or extras."""
    if set(value) == expected:
        return
    missing = sorted(expected - set(value))
    unknown = sorted(set(value) - expected)
    details: list[str] = []
    if missing:
        details.append(f"missing keys: {missing}")
    if unknown:
        details.append(f"unknown keys: {unknown}")
    suffix = f" ({'; '.join(details)})" if details else ""
    raise exc_type(f"{label} has an invalid key set{suffix}")


def _validate_boundary_keys(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ContextForkError("provider_boundary must be an object")
    if set(value) == _LEGACY_PROVIDER_BOUNDARY_KEYS:
        return value
    validate_exact_keys(value, _PROVIDER_BOUNDARY_KEYS, "provider_boundary", ContextForkError)
    return value


def _validate_unique_strings(
    value: Any, error_message: str, *, max_items: int | None = None
) -> list[str]:
    if (
        not isinstance(value, list)
        or not all(isinstance(item, str) and item for item in value)
        or len(set(value)) != len(value)
        or (max_items is not None and len(value) > max_items)
    ):
        raise ContextForkError(error_message)
    return list(value)


def validate_provider_boundary(value: Any) -> dict[str, Any]:
    """Validate the non-secret provider boundary carried by a context fork."""
    boundary = _validate_boundary_keys(value)
    for key in _PROVIDER_BOUNDARY_REQUIRED_STRINGS:
        item = boundary.get(key)
        if not isinstance(item, str) or not item:
            raise ContextForkError(f"provider_boundary {key!r} must be a non-empty string")
    api_key_env = boundary.get("api_key_env")
    if not isinstance(api_key_env, str):
        raise ContextForkError("provider_boundary 'api_key_env' must be a string")
    env_keys = _validate_unique_strings(
        boundary.get("provider_env_keys"),
        "provider_boundary 'provider_env_keys' must be unique strings",
    )
    authorized_raw = boundary.get("authorized_providers")
    authorized = (
        None
        if authorized_raw is None
        else _validate_unique_strings(
            authorized_raw,
            "provider_boundary 'authorized_providers' must be a string list or null",
            max_items=MAX_ENVELOPE_ITEMS,
        )
    )
    explicit = boundary.get("authorized_providers_explicit")
    if type(explicit) is not bool:
        raise ContextForkError(
            "provider_boundary 'authorized_providers_explicit' must be a boolean"
        )
    reasoning = boundary.get("reasoning_effort")
    if reasoning is not None and (not isinstance(reasoning, str) or not reasoning):
        raise ContextForkError("provider_boundary 'reasoning_effort' must be a string or null")
    supports_native_tools = boundary.get("supports_native_tools", False)
    if type(supports_native_tools) is not bool:
        raise ContextForkError("provider_boundary 'supports_native_tools' must be a boolean")
    return {
        "provider": boundary["provider"],
        "endpoint": boundary["endpoint"],
        "authmode": boundary["authmode"],
        "api_key_env": api_key_env,
        "provider_env_keys": env_keys,
        "authorized_providers": authorized,
        "authorized_providers_explicit": explicit,
        "protocol": boundary["protocol"],
        "model": boundary["model"],
        "tier": boundary["tier"],
        "reasoning_effort": reasoning,
        "provider_config_path": boundary["provider_config_path"],
        "supports_native_tools": supports_native_tools,
    }


def provider_boundary_supports_cache_identity(boundary: Mapping[str, Any]) -> bool:
    """Return whether the provider transport exposes a reusable session identity."""
    return boundary.get("authmode") == AuthMode.CODEX_CHATGPT.value or is_opencode_destination(
        str(boundary.get("endpoint", ""))
    )


def new_cache_identity_for_boundary(boundary: Mapping[str, Any]) -> str:
    """Mint a fresh provider-specific identity for a semantic lineage boundary."""
    if boundary.get("authmode") == AuthMode.CODEX_CHATGPT.value:
        return str(uuid.uuid4())
    if is_opencode_destination(str(boundary.get("endpoint", ""))):
        return f"cambium-{uuid.uuid4().hex}"
    return ""


def default_provider_boundary(
    config: Any,
    provider: str | None,
    model: str,
    protocol: str,
    reasoning_effort: str | None,
) -> dict[str, Any]:
    """Build a conservative boundary for in-process/test routers."""
    return {
        "provider": provider or "unknown-provider",
        "endpoint": "unknown-endpoint",
        "authmode": "unknown-auth",
        "api_key_env": "",
        "provider_env_keys": list(config.provider_env_keys),
        "authorized_providers": (
            list(config.authorized_providers) if config.authorized_providers_explicit else None
        ),
        "authorized_providers_explicit": config.authorized_providers_explicit,
        "protocol": protocol or "unknown-protocol",
        "model": model,
        "tier": "unknown-tier",
        "reasoning_effort": reasoning_effort,
        "provider_config_path": "unknown-provider-config",
        "supports_native_tools": False,
    }


def _normalized_endpoint(provider: Any) -> Any:
    raw = getattr(provider, "base_url", None)
    if raw is None or raw == "":
        return "codex-profile"
    if isinstance(raw, str):
        return raw.rstrip("/")
    return raw


def provider_boundary(
    config: Any,
    provider: Any,
    *,
    provider_config_path: Path,
) -> dict[str, Any]:
    """Describe the exact provider boundary without carrying credentials."""
    auth = getattr(provider, "auth", None)
    protocol = getattr(provider, "protocol", None)
    tier = getattr(provider, "tier", None)
    boundary = {
        "provider": getattr(provider, "name", None),
        "endpoint": _normalized_endpoint(provider),
        "authmode": getattr(auth, "value", auth),
        "api_key_env": getattr(provider, "api_key_env", None) or "",
        "provider_env_keys": list(config.provider_env_keys),
        "authorized_providers": (
            list(config.authorized_providers) if config.authorized_providers_explicit else None
        ),
        "authorized_providers_explicit": config.authorized_providers_explicit,
        "protocol": getattr(protocol, "value", protocol),
        "model": getattr(provider, "model", None),
        "tier": getattr(tier, "value", tier),
        "reasoning_effort": getattr(provider, "reasoning_effort", None),
        "provider_config_path": str(provider_config_path),
        "supports_native_tools": bool(getattr(provider, "supports_native_tools", False)),
    }
    return validate_provider_boundary(boundary)


def _validate_checkpoint_ref_parts(checkpoint_ref: str) -> tuple[str, str]:
    if type(checkpoint_ref) is not str or not checkpoint_ref:
        raise ContextForkError("invalid checkpoint_ref")
    relative = Path(checkpoint_ref)
    if (
        relative.is_absolute()
        or len(relative.parts) != 2
        or any(part in {"", ".", ".."} for part in relative.parts)
    ):
        raise ContextForkError("invalid checkpoint_ref path")
    task_component, filename = relative.parts
    if task_component != safe_task_id(task_component):
        raise ContextForkError("invalid checkpoint_ref task path")
    return task_component, filename


def validate_checkpoint_ref_shape(checkpoint_ref: str) -> tuple[str, int, str, str]:
    """Validate the relative two-component epoch reference without resolving it."""
    task_component, filename = _validate_checkpoint_ref_parts(checkpoint_ref)
    match = _EPOCH_REF_RE.fullmatch(filename)
    if match is None:
        raise ContextForkError("invalid checkpoint_ref filename")
    return (
        task_component,
        int(match.group("epoch")),
        match.group("pre"),
        match.group("persisted"),
    )


def validate_turn_checkpoint_ref_shape(checkpoint_ref: str) -> tuple[str, int]:
    """Validate a relative ordinary turn checkpoint reference."""
    task_component, filename = _validate_checkpoint_ref_parts(checkpoint_ref)
    match = _TURN_REF_RE.fullmatch(filename)
    if match is None:
        raise ContextForkError("invalid checkpoint_ref filename")
    return task_component, int(match.group("turn"))


def context_message(value: Any, location: str, *, enforce_cap: bool = True) -> dict[str, Any]:
    """Validate one message stored in a turn or epoch checkpoint."""
    if not isinstance(value, dict) or set(value) not in (
        {"role", "content"},
        {"role", "content", "phase"},
    ):
        raise ContextForkError(f"checkpoint {location} must have role/content and optional phase")
    role = value.get("role")
    content = value.get("content")
    if role not in {"system", "user", "assistant", "tool"}:
        raise ContextForkError(f"checkpoint {location}.role is invalid")
    if not isinstance(content, str):
        raise ContextForkError(f"checkpoint {location}.content must be a string")
    if enforce_cap:
        cap = MAX_OBSERVATION_BYTES
        if OBSERVATION_HEADER_RE.match(content) and content.endswith("\n... [truncated]"):
            cap += len(b"\n... [truncated]")
        if len(content.encode("utf-8")) > cap:
            raise ContextForkError(f"checkpoint {location}.content exceeds the field cap")
    if "phase" in value and (
        role != "assistant" or value["phase"] not in {"commentary", "final_answer"}
    ):
        raise ContextForkError(f"checkpoint {location}.phase is invalid")
    return dict(value)


def _context_messages(
    messages: Sequence[Any], field: str, *, enforce_cap: bool = True
) -> list[dict[str, Any]]:
    return [
        context_message(message, f"{field}[{i}]", enforce_cap=enforce_cap)
        for i, message in enumerate(messages)
    ]


def ensure_private_directory(path: Path) -> None:
    """Create a directory tree without following a symlink component."""
    if not path.is_absolute():
        path = path.absolute()
    current = Path(path.anchor)
    for component in path.parts[1:]:
        current /= component
        try:
            info = current.lstat()
        except FileNotFoundError:
            try:
                current.mkdir(mode=0o700)
            except FileExistsError:
                info = current.lstat()
            else:
                continue
        if stat.S_ISLNK(info.st_mode):
            raise ContextForkError(f"checkpoint directory is a symlink: {current}")
        if not stat.S_ISDIR(info.st_mode):
            raise ContextForkError(f"checkpoint directory is not a directory: {current}")


def fsync_directory(path: Path) -> None:
    """Fsync a checkpoint directory after exclusive file creation."""
    try:
        descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    except OSError as exc:
        raise ContextForkError("checkpoint directory fsync failed") from exc
    try:
        os.fsync(descriptor)
    except OSError as exc:
        raise ContextForkError("checkpoint directory fsync failed") from exc
    finally:
        os.close(descriptor)


def create_epoch_checkpoint(path: Path, content: str) -> None:
    """Publish one private checkpoint with an exclusive create operation."""
    encoded = content.encode("utf-8")
    ensure_private_directory(path.parent)
    try:
        info = path.lstat()
    except FileNotFoundError:
        info = None
    if info is not None:
        if stat.S_ISLNK(info.st_mode):
            raise ContextForkError("checkpoint path is a symlink")
        if not stat.S_ISREG(info.st_mode):
            raise ContextForkError("checkpoint path is not a regular file")
        raise ContextForkError("checkpoint path collision")
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    try:
        descriptor = os.open(path, flags, 0o600)
    except FileExistsError as exc:
        raise ContextForkError("checkpoint path collision") from exc
    try:
        view = memoryview(encoded)
        while view:
            written = os.write(descriptor, view)
            if written <= 0:
                raise OSError("checkpoint write made no progress")
            view = view[written:]
        os.fchmod(descriptor, 0o600)
        os.fsync(descriptor)
    except OSError as exc:
        raise ContextForkError("checkpoint file write failed") from exc
    finally:
        os.close(descriptor)
    fsync_directory(path.parent)


def tools_sha256(tools: Sequence[Mapping[str, Any]]) -> str:
    """Return the canonical SHA-256 digest of one tool-schema sequence."""
    return sha256_hex(json.dumps(tools, sort_keys=True).encode("utf-8"))


def provider_task_tools_hash(*, shell_permission: bool = True) -> str:
    """Return the canonical tools-JSON hash for provider tasks."""
    return tools_sha256(exposed_tool_schemas(shell_permission=shell_permission))


def _child_shell_permission(child_spec: Mapping[str, Any]) -> bool:
    permissions = child_spec.get("permissions")
    if isinstance(permissions, Mapping) and isinstance(permissions.get("shell"), bool):
        return permissions["shell"]
    shell = child_spec.get("shell_permission")
    if isinstance(shell, bool):
        return shell
    return True


def _normalized_reasoning(protocol_raw: Any, effort: Any) -> Any:
    if not isinstance(effort, str) or not isinstance(protocol_raw, str):
        return effort
    try:
        proto = Protocol(protocol_raw)
    except ValueError:
        return effort
    return normalize_protocol_reasoning_effort(proto, effort)


def _check_fork_cache_ttl(
    epoch: Mapping[str, Any], max_age_s: float | None, now: float | None
) -> str | None:
    if max_age_s is None:
        return None
    if not _is_finite_number(max_age_s) or max_age_s < 0:
        return "checkpoint cache TTL expired"
    created_at = epoch.get("created_at")
    if created_at is None and isinstance(epoch.get("meta"), Mapping):
        created_at = epoch["meta"].get("created_at")
    if created_at is None:
        return None
    if not _is_finite_number(created_at):
        return "checkpoint cache TTL expired"
    current_time = time.time() if now is None else now
    if not _is_finite_number(current_time):
        return "checkpoint cache TTL expired"
    if float(current_time) - float(created_at) > float(max_age_s):
        return "checkpoint cache TTL expired"
    return None


def _check_fork_boundary_fields(
    fanout: Mapping[str, Any],
    cache_key: Mapping[str, Any],
    provider: str,
    model: str,
) -> str | None:
    boundary = cache_key.get("provider_boundary")
    if not isinstance(boundary, dict):
        return "epoch provider boundary is missing"
    if boundary.get("provider") != provider or boundary.get("model") != model:
        return "provider boundary differs from the epoch"
    child_endpoint = fanout.get("endpoint")
    epoch_endpoint = boundary.get("endpoint")
    if child_endpoint is not None and epoch_endpoint is not None:
        norm_child = (
            child_endpoint.rstrip("/") if isinstance(child_endpoint, str) else child_endpoint
        )
        norm_epoch = (
            epoch_endpoint.rstrip("/") if isinstance(epoch_endpoint, str) else epoch_endpoint
        )
        if norm_child != norm_epoch:
            return "provider boundary differs from the epoch"
    child_authmode = fanout.get("authmode")
    epoch_authmode = boundary.get("authmode")
    if (
        child_authmode is not None
        and epoch_authmode is not None
        and child_authmode != epoch_authmode
    ):
        return "provider boundary differs from the epoch"
    child_protocol = fanout.get("protocol")
    if child_protocol is not None and child_protocol != cache_key.get("protocol"):
        return "child provider protocol differs from the epoch"
    proto_raw = cache_key.get("protocol")
    child_reasoning = _normalized_reasoning(proto_raw, fanout.get("reasoning_effort"))
    epoch_reasoning = _normalized_reasoning(proto_raw, cache_key.get("reasoning_effort"))
    if child_reasoning is not None and child_reasoning != epoch_reasoning:
        return "child reasoning effort differs from the epoch"
    epoch_native = boundary.get("supports_native_tools")
    if epoch_native is not None and type(epoch_native) is not bool:
        return "provider boundary differs from the epoch"
    child_native = fanout.get("supports_native_tools")
    if child_native is not None:
        if type(child_native) is not bool:
            return "child native tool mode differs from the epoch"
        effective_epoch_native = False if epoch_native is None else epoch_native
        if child_native != effective_epoch_native:
            return "child native tool mode differs from the epoch"
    return None


def fork_cache_compatible(
    child_spec: dict[str, Any],
    epoch: Mapping[str, Any],
    authorized_providers: frozenset[str],
    max_age_s: float | None = None,
    now: float | None = None,
) -> tuple[bool, str | None]:
    """Check cache-key compatibility of one child with one epoch (plan §5.5)."""
    cache_key = epoch.get("cache_key")
    if not isinstance(cache_key, dict):
        return False, "epoch has no cache_key"
    if set(cache_key) < {
        "provider",
        "model",
        "cache_identity",
        "protocol",
        "reasoning_effort",
        "tools_sha256",
        "redacted",
        "provider_boundary",
    }:
        return False, "epoch cache_key is incomplete"
    if cache_key.get("redacted") is True:
        return False, "checkpoint redacted"
    ttl_reason = _check_fork_cache_ttl(epoch, max_age_s, now)
    if ttl_reason is not None:
        return False, ttl_reason
    provider = cache_key.get("provider")
    if isinstance(provider, str) and authorized_providers and provider not in authorized_providers:
        return False, f"provider {provider!r} not authorized"
    if not isinstance(provider, str) or not provider:
        return False, "epoch cache_key has no provider"
    model = cache_key.get("model")
    fanout = child_spec.get("fanout_config") or {}
    if not isinstance(model, str) or model != fanout.get("model"):
        return False, "child model differs from the epoch model"
    shell_permission = _child_shell_permission(child_spec)
    if cache_key.get("tools_sha256") != provider_task_tools_hash(shell_permission=shell_permission):
        return False, "child tool schema differs from the epoch"
    boundary_reason = _check_fork_boundary_fields(fanout, cache_key, provider, model)
    if boundary_reason is not None:
        return False, boundary_reason
    return True, None


def task_message(task: str) -> dict[str, str]:
    """Render the dynamic task text as delimited user-role data (plan §9.1.6)."""
    return {
        "role": "user",
        "content": f"<cambium-task>\nTask: {task}\n</cambium-task>",
    }


def map_prose_values(value: Any, transform: Callable[[str], str]) -> Any:
    """Project data leaves, never JSON field names or container structure."""
    if isinstance(value, str):
        return transform(value)
    if isinstance(value, list):
        return [map_prose_values(item, transform) for item in value]
    if isinstance(value, dict):
        return {key: map_prose_values(item, transform) for key, item in value.items()}
    return value


def map_action_prose(
    action: Mapping[str, Any],
    transform: Callable[[str], str],
) -> dict[str, Any]:
    """Visit current action body fields, not routing policy or reference fields."""
    result = copy.deepcopy(dict(action))
    if isinstance(result.get("summary"), str):
        result["summary"] = transform(result["summary"])
    if isinstance(result.get("calls"), list):
        result["calls"] = [map_action_prose(call, transform) for call in result["calls"]]
    arguments = result.get("arguments")
    if not isinstance(arguments, dict):
        return result
    name = result.get("name")
    prose_fields = {
        "write_file": ("content",),
        "edit_file": ("old_string", "new_string"),
        "run_shell": ("cmd",),
        "git_op": ("args",),
        "repo_query": ("query",),
    }
    for field in prose_fields.get(cast(str, name), ()):
        if field in arguments:
            arguments[field] = map_prose_values(arguments[field], transform)
    if name == "delegate" and isinstance(arguments.get("spec"), dict):
        spec = arguments["spec"]
        if isinstance(spec.get("task"), str):
            spec["task"] = transform(spec["task"])
    return result


def map_envelope_prose(content: str, transform: Callable[[str], str]) -> str:
    """Project the existing parent/child text renderers without touching refs."""
    structural_prefixes = (
        "status: ",
        "parent status: ",
        "parent: ",
        "commits: ",
        "parent commits: ",
        "files changed: ",
        "parent files changed: ",
    )
    structural_lines = {
        "Child task result:",
        "Parent task context:",
        "<cambium-parent-context>",
        "</cambium-parent-context>",
    }
    rows = []
    for row in content.splitlines(keepends=True):
        text = row.removesuffix("\n")
        if text in structural_lines or row.startswith(structural_prefixes):
            rows.append(row)
            continue
        prefix = next(
            (p for p in ("summary: ", "parent summary: ", "Child task: ") if row.startswith(p)),
            "",
        )
        rows.append(prefix + transform(text[len(prefix) :]) + ("\n" if row.endswith("\n") else ""))
    return "".join(rows)


def _decode_assistant_json(content: str) -> dict[str, Any] | None:
    try:
        decoded = json.loads(content)
    except (ValueError, RecursionError):
        return None
    return decoded if isinstance(decoded, dict) else None


def _render_fitted_content(
    content: str,
    action: dict[str, Any] | None,
    text_limit: int,
    marker: str,
) -> str:
    def bound(text: str) -> str:
        if len(text.encode("utf-8")) <= text_limit:
            return text
        return cap_utf8(text, text_limit - len(marker.encode("utf-8"))) + marker

    if action is not None:
        return json.dumps(
            map_action_prose(action, bound), ensure_ascii=False, separators=(",", ":")
        )
    if match := OBSERVATION_HEADER_RE.match(content):
        return match[0] + bound(content[match.end() :])
    if content.startswith("<cambium-task>\nTask: ") and content.endswith("\n</cambium-task>"):
        return task_message(
            bound(content[len("<cambium-task>\nTask: ") : -len("\n</cambium-task>")])
        )["content"]
    if content.startswith(("Child task result:\n", "Child task: ", "<cambium-parent-context>\n")):
        return map_envelope_prose(content, bound)
    if content.startswith("<cambium-"):
        raise ContextForkError("projected structured message exceeds its rendered byte cap")
    return bound(content)


def fit_checkpoint_message(message: dict[str, Any]) -> dict[str, Any]:
    """Fit only durable prose, then enforce the reader's exact message contract."""
    content = message["content"]
    limit = MAX_OBSERVATION_BYTES
    action = _decode_assistant_json(content) if message.get("role") == "assistant" else None
    if len(content.encode("utf-8")) <= limit:
        return context_message(message, "projected message")
    if OBSERVATION_HEADER_RE.match(content) and content.endswith("\n... [truncated]"):
        if len(content.encode("utf-8")) <= limit + len(b"\n... [truncated]"):
            return context_message(message, "projected message")
    marker = "…[truncated]"
    low, high = len(marker.encode("utf-8")), limit
    fitted = _render_fitted_content(content, action, low, marker)
    if len(fitted.encode("utf-8")) > limit:
        raise ContextForkError("projected message controls exceed the field cap")
    while low <= high:
        middle = (low + high) // 2
        candidate = _render_fitted_content(content, action, middle, marker)
        if len(candidate.encode("utf-8")) <= limit:
            fitted, low = candidate, middle + 1
        else:
            high = middle - 1
    return context_message({**message, "content": fitted}, "projected message")


def fit_checkpoint_messages(messages: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Fit each message in ``messages`` to durable checkpoint size caps."""
    return [
        fit_checkpoint_message(dict(message))
        if isinstance(message.get("content"), str)
        else dict(message)
        for message in messages
    ]


def _decode_json_lenient(text: str) -> Any:
    for strict in (True, False):
        try:
            return json.loads(text, strict=strict)
        except (ValueError, RecursionError):
            continue
    return None


def _parse_delegate_message_calls(message: Mapping[str, Any]) -> list[Any]:
    if message.get("role") != "assistant" or not isinstance(message.get("content"), str):
        return []
    text = message["content"].strip()
    if not text or len(text.encode("utf-8")) > MAX_RESPONSE_TOTAL_BYTES:
        return []
    if fence := FENCED_ACTION_RE.match(text):
        text = fence.group(1)
    parsed = _decode_json_lenient(text)
    if isinstance(parsed, list) and len(parsed) == 1:
        parsed = parsed[0]
    if not isinstance(parsed, dict) or parsed.get("type") not in (None, "tool_call"):
        return []
    raw_calls = parsed.get("calls") if "calls" in parsed else [parsed]
    return raw_calls if isinstance(raw_calls, list) else []


def extract_delegate_child_task_ids(messages: Sequence[Mapping[str, Any]]) -> list[str]:
    """Recover proposed child task ids from assistant delegate actions."""
    child_ids: list[str] = []
    for message in messages:
        for call in _parse_delegate_message_calls(message):
            if not isinstance(call, dict) or call.get("name") != "delegate":
                continue
            arguments = call.get("arguments")
            child_task_id = arguments.get("child_task_id") if isinstance(arguments, dict) else None
            if isinstance(child_task_id, str) and child_task_id:
                child_ids.append(child_task_id)
    return child_ids


def is_non_negative_int(value: Any) -> TypeGuard[int]:
    return not isinstance(value, bool) and isinstance(value, int) and value >= 0


def _is_positive_int(value: Any) -> TypeGuard[int]:
    return not isinstance(value, bool) and isinstance(value, int) and value > 0


def _is_finite_number(value: Any) -> TypeGuard[int | float]:
    if isinstance(value, bool) or not isinstance(value, int | float):
        return False
    try:
        return math.isfinite(float(value))
    except OverflowError:
        return False


def _valid_usage_counts(value: Any) -> TypeGuard[Mapping[str, int]]:
    return isinstance(value, Mapping) and all(
        isinstance(key, str) and is_non_negative_int(count) for key, count in value.items()
    )


def _validate_epoch_write_scalars(
    turn: int,
    epoch: int,
    budget_new_tokens: int,
    previous_prompt_tokens: int,
    no_progress_actions: int,
    cumulative_usage: Mapping[str, int],
    wall_deadline: float,
) -> None:
    for name, value in (("turn", turn), ("epoch", epoch)):
        if not _is_positive_int(value):
            raise ContextForkError(f"checkpoint {name} must be positive")
    for name, value in (
        ("budget_new_tokens", budget_new_tokens),
        ("previous_prompt_tokens", previous_prompt_tokens),
        ("no_progress_actions", no_progress_actions),
    ):
        if not is_non_negative_int(value):
            raise ContextForkError(f"checkpoint {name} must be a non-negative integer")
    if not _valid_usage_counts(cumulative_usage):
        raise ContextForkError("checkpoint cumulative_usage has invalid counts")
    if not _is_finite_number(wall_deadline) or wall_deadline <= 0:
        raise ContextForkError("checkpoint wall_deadline must be finite and positive")


def _validate_epoch_write_children(
    admitted_child_task_ids: Sequence[str] | None,
    full_messages: list[dict[str, Any]],
) -> list[str]:
    if admitted_child_task_ids is None:
        resolved = list(dict.fromkeys(extract_delegate_child_task_ids(full_messages)))[
            -MAX_ENVELOPE_ITEMS:
        ]
    elif isinstance(admitted_child_task_ids, str) or any(
        not isinstance(child_id, str) or not child_id for child_id in admitted_child_task_ids
    ):
        raise ContextForkError("checkpoint admitted_child_task_ids invalid")
    else:
        resolved = list(admitted_child_task_ids)
    if len(resolved) > MAX_ENVELOPE_ITEMS:
        raise ContextForkError("checkpoint admitted_child_task_ids exceeds the item cap")
    return resolved


def _message_fingerprints(
    provider_messages: list[dict[str, Any]], continuation_suffix: list[dict[str, Any]]
) -> dict[str, Any]:
    """Compute the same byte identity for publication, fitting and validation."""
    return {
        "system_sha256": sha256_hex(provider_messages[0]["content"].encode("utf-8")),
        "prefix_sha256": messages_sha256(provider_messages),
        "suffix_sha256": messages_sha256(continuation_suffix),
        "full_sha256": messages_sha256([*provider_messages, *continuation_suffix]),
        "prefix_bytes": prompt_prefix_bytes({"messages": provider_messages}),
        "message_count": len(provider_messages),
    }


def _apply_checkpoint_redaction(
    checkpoint: ContextCheckpoint,
    placeholder_ref: str,
) -> tuple[dict[str, Any], CacheKeyDescriptor]:
    payload = asdict(replace(checkpoint, checkpoint_ref=placeholder_ref))
    redacted_provider = fit_checkpoint_messages(checkpoint.provider_messages)
    redacted_suffix = fit_checkpoint_messages(checkpoint.continuation_suffix)
    if (
        redacted_provider == payload["provider_messages"]
        and redacted_suffix == payload["continuation_suffix"]
    ):
        return payload, checkpoint.cache_key
    payload["provider_messages"] = redacted_provider
    payload["continuation_suffix"] = redacted_suffix
    redacted_key = payload["cache_key"]
    redacted_key.update(_message_fingerprints(redacted_provider, redacted_suffix), redacted=True)
    redacted_key["provider_boundary"] = validate_provider_boundary(
        redacted_key["provider_boundary"]
    )
    return payload, CacheKeyDescriptor(**redacted_key)


def publish_immutable_checkpoint(path: Path, content: str) -> None:
    """Publish one immutable content-addressed artifact; tolerate identical re-publish."""
    try:
        create_epoch_checkpoint(path, content)
    except ContextForkError as exc:
        try:
            info = path.lstat()
        except OSError:
            raise exc from None
        if not stat.S_ISREG(info.st_mode) or stat.S_ISLNK(info.st_mode):
            raise
        try:
            existing = path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            raise exc from None
        if existing != content:
            raise


def _serialize_epoch_checkpoint(payload: dict[str, Any]) -> str:
    content = json.dumps(
        split_checkpoint_payload(payload),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    if len(content.encode("utf-8")) > MAX_CHECKPOINT_BYTES:
        raise ContextForkError("checkpoint exceeds the size cap")
    return content


def write_epoch_checkpoint(
    config: Any,
    *,
    turn: int,
    epoch: int,
    messages: list[dict[str, Any]] | None = None,
    provider_messages: list[dict[str, Any]] | None = None,
    continuation_suffix: list[dict[str, Any]] | None = None,
    admitted_child_task_ids: Sequence[str] | None = None,
    provider: str | None,
    model: str,
    tools_sha256: str,
    cache_identity: str = "",
    provider_compat: Mapping[str, tuple[str, str | None]] | None = None,
    provider_boundary: Mapping[str, Any] | None = None,
    code_changed: bool = False,
    verified_after_change: bool = False,
    verification_failed: bool = False,
    no_progress_actions: int = 0,
    budget_new_tokens: int = 0,
    previous_prompt_tokens: int = 0,
    cumulative_usage: Mapping[str, int] | None = None,
    wall_deadline: float | None = None,
    created_at: float | None = None,
    inherited_redacted: bool = False,
) -> ContextCheckpoint | None:
    """Write one immutable content-addressed epoch checkpoint (plan §5.2-5.3)."""
    if config.checkpoint_root is None:
        return None
    raw_provider = (
        provider_messages
        if provider_messages is not None
        else (messages if messages is not None else [])
    )
    raw_suffix = [] if continuation_suffix is None else continuation_suffix
    validated_provider = _context_messages(raw_provider, "provider_messages", enforce_cap=False)
    validated_suffix = _context_messages(raw_suffix, "continuation_suffix", enforce_cap=False)
    if not validated_provider or validated_provider[0]["role"] != "system":
        raise ContextForkError("checkpoint provider_messages must start with system")
    resolved_usage = {} if cumulative_usage is None else cumulative_usage
    resolved_deadline = time.time() + config.max_wall_s if wall_deadline is None else wall_deadline
    _validate_epoch_write_scalars(
        turn,
        epoch,
        budget_new_tokens,
        previous_prompt_tokens,
        no_progress_actions,
        resolved_usage,
        resolved_deadline,
    )
    if not isinstance(cache_identity, str):
        raise ContextForkError("checkpoint cache_identity must be a string")
    compat = {} if provider_compat is None else provider_compat
    protocol, reasoning_effort = compat.get(provider or "", ("unknown", None))
    boundary = validate_provider_boundary(
        dict(
            provider_boundary
            or default_provider_boundary(config, provider, model, protocol, reasoning_effort)
        )
    )
    if not cache_identity and provider_boundary_supports_cache_identity(boundary):
        raise ContextForkError("checkpoint cache_identity is required for this provider")
    child_ids = _validate_epoch_write_children(
        admitted_child_task_ids, [*validated_provider, *validated_suffix]
    )
    cache_key = CacheKeyDescriptor(
        provider=provider,
        model=model,
        cache_identity=cache_identity,
        protocol=protocol,
        reasoning_effort=reasoning_effort,
        tools_sha256=tools_sha256,
        redacted=inherited_redacted,
        provider_boundary=boundary,
        **_message_fingerprints(validated_provider, validated_suffix),
    )
    checkpoint = ContextCheckpoint(
        schema=CHECKPOINT_EPOCH_SCHEMA,
        task_id=config.task_id,
        generation=config.generation,
        epoch=epoch,
        turn=turn,
        created_at=created_at if created_at is not None else time.time(),
        cache_key=cache_key,
        provider_messages=validated_provider,
        continuation_suffix=validated_suffix,
        admitted_child_task_ids=child_ids,
        checkpoint_ref="",
        code_changed=code_changed,
        verified_after_change=verified_after_change,
        verification_failed=verification_failed,
        no_progress_actions=no_progress_actions,
        budget_new_tokens=budget_new_tokens,
        previous_prompt_tokens=previous_prompt_tokens,
        cumulative_usage=dict(resolved_usage),
        wall_deadline=float(resolved_deadline),
    )
    address_pre = checkpoint_address(asdict(checkpoint))
    safe_task = safe_task_id(config.task_id)
    prefix = f"epoch-{epoch:03d}-{address_pre}"
    placeholder_ref = f"{safe_task}/{prefix}-{'0' * 16}.json"
    payload, persisted_cache_key = _apply_checkpoint_redaction(checkpoint, placeholder_ref)
    address_persisted = checkpoint_address(payload)
    checkpoint_ref = f"{safe_task}/{prefix}-{address_persisted}.json"
    payload["checkpoint_ref"] = checkpoint_ref
    path = config.checkpoint_root / safe_task / f"{prefix}-{address_persisted}.json"
    publish_immutable_checkpoint(path, _serialize_epoch_checkpoint(payload))
    return replace(
        checkpoint,
        checkpoint_ref=checkpoint_ref,
        cache_key=persisted_cache_key,
        provider_messages=payload["provider_messages"],
        continuation_suffix=payload["continuation_suffix"],
    )


def _validate_epoch_header(
    data: dict[str, Any],
    checkpoint_ref: str,
    expected_task_id: str | None,
    expected_generation: int | None,
) -> tuple[dict[str, Any], int, int, int, int]:
    if not isinstance(data, dict):
        raise ContextForkError("checkpoint is not an object")
    task_component, ref_epoch, _pre, address_persisted = validate_checkpoint_ref_shape(
        checkpoint_ref
    )
    if expected_task_id is not None and task_component != safe_task_id(expected_task_id):
        raise ContextForkError("invalid checkpoint_ref path")
    joined = join_checkpoint_payload(data)
    if checkpoint_address(joined) != address_persisted:
        raise ContextForkError("checkpoint persisted-address mismatch")
    if joined.get("epoch") != ref_epoch:
        raise ContextForkError("checkpoint epoch does not match its filename")
    if set(joined) != _EPOCH_CHECKPOINT_KEYS:
        raise ContextForkError("checkpoint has an invalid key set")
    schema = joined.get("schema")
    if schema not in (CHECKPOINT_EPOCH_SCHEMA, _LEGACY_CHECKPOINT_EPOCH_SCHEMA):
        raise ContextForkError("checkpoint schema mismatch")
    if not isinstance(joined.get("task_id"), str) or not joined["task_id"]:
        raise ContextForkError("checkpoint task_id invalid")
    if expected_task_id is not None and joined.get("task_id") != expected_task_id:
        raise ContextForkError("checkpoint task_id mismatch")
    if joined.get("checkpoint_ref") != checkpoint_ref:
        raise ContextForkError("checkpoint_ref mismatch")
    generation = joined.get("generation")
    if not _is_positive_int(generation):
        raise ContextForkError("checkpoint generation invalid")
    if expected_generation is not None and generation != expected_generation:
        raise ContextForkError("checkpoint generation mismatch")
    for key in ("epoch", "turn"):
        if not _is_positive_int(joined.get(key)):
            raise ContextForkError(f"checkpoint {key} invalid")
    return joined, schema, generation, joined["epoch"], joined["turn"]


def _validate_epoch_messages(
    data: Mapping[str, Any],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[str]]:
    provider_raw = data.get("provider_messages")
    suffix_raw = data.get("continuation_suffix")
    admitted_raw = data.get("admitted_child_task_ids")
    if not isinstance(provider_raw, list) or not provider_raw:
        raise ContextForkError("checkpoint provider_messages invalid")
    if not isinstance(suffix_raw, list):
        raise ContextForkError("checkpoint continuation_suffix invalid")
    if (
        not isinstance(admitted_raw, list)
        or len(admitted_raw) > MAX_ENVELOPE_ITEMS
        or any(not isinstance(child_id, str) or not child_id for child_id in admitted_raw)
    ):
        raise ContextForkError("checkpoint admitted_child_task_ids invalid")
    provider_messages = _context_messages(provider_raw, "provider_messages")
    continuation_suffix = _context_messages(suffix_raw, "continuation_suffix")
    if provider_messages[0]["role"] != "system":
        raise ContextForkError("checkpoint provider_messages must start with system")
    return provider_messages, continuation_suffix, list(admitted_raw)


def _invalid_cache_key_strings(cache_key: Mapping[str, Any]) -> list[str]:
    invalid: list[str] = []
    for field_name in ("provider", "model", "cache_identity", "protocol", "reasoning_effort"):
        if field_name not in cache_key:
            invalid.append(f"cache_key.{field_name}")
            continue
        value = cache_key.get(field_name)
        if field_name in ("provider", "reasoning_effort"):
            valid = value is None or (isinstance(value, str) and bool(value))
        else:
            valid = isinstance(value, str) and (field_name == "cache_identity" or bool(value))
        if not valid:
            invalid.append(f"cache_key.{field_name}")
    return invalid


def _invalid_cache_key_boundary(cache_key: Mapping[str, Any]) -> list[str]:
    if "provider_boundary" not in cache_key:
        return ["cache_key.provider_boundary"]
    try:
        boundary = validate_provider_boundary(cache_key["provider_boundary"])
    except ValueError:
        return ["cache_key.provider_boundary"]
    if not cache_key.get("cache_identity") and provider_boundary_supports_cache_identity(boundary):
        return ["cache_key.cache_identity"]
    return []


def _invalid_cache_key_values(cache_key: Mapping[str, Any]) -> list[str]:
    invalid: list[str] = []
    for field_name in _CACHE_KEY_INT_FIELDS:
        if not is_non_negative_int(cache_key.get(field_name)):
            invalid.append(f"cache_key.{field_name}")
    invalid.extend(_invalid_cache_key_strings(cache_key))
    for field_name in _CACHE_KEY_DIGEST_FIELDS:
        value = cache_key.get(field_name)
        if (
            field_name not in cache_key
            or not isinstance(value, str)
            or not SHA256_HEX_RE.match(value)
        ):
            invalid.append(f"cache_key.{field_name}")
    if type(cache_key.get("redacted")) is not bool:
        invalid.append("cache_key.redacted")
    return invalid


def invalid_cache_key_fields(cache_key: Mapping[str, Any]) -> list[str]:
    """Return malformed current-schema cache fields in wire rejection order."""
    return [
        *(f"cache_key.{key}" for key in sorted(set(cache_key) - _CACHE_KEY_FIELDS, key=str)),
        *_invalid_cache_key_values(cache_key),
        *_invalid_cache_key_boundary(cache_key),
    ]


def _validate_epoch_cache_key_fields(
    cache_key: Mapping[str, Any],
    schema: int,
) -> CacheKeyDescriptor:
    cache_identity = cache_key["cache_identity"] if schema == CHECKPOINT_EPOCH_SCHEMA else ""
    invalid = _invalid_cache_key_values({**cache_key, "cache_identity": cache_identity})
    for key in (
        "provider",
        "cache_identity",
        "model",
        "protocol",
        "reasoning_effort",
        *_CACHE_KEY_DIGEST_FIELDS,
        *_CACHE_KEY_INT_FIELDS,
        "redacted",
    ):
        if f"cache_key.{key}" in invalid:
            raise ContextForkError(f"checkpoint cache_key {key} invalid")
    boundary = validate_provider_boundary(cache_key.get("provider_boundary"))
    if (
        schema == CHECKPOINT_EPOCH_SCHEMA
        and not cache_identity
        and provider_boundary_supports_cache_identity(boundary)
    ):
        raise ContextForkError("checkpoint cache_identity is required for this provider")
    return CacheKeyDescriptor(
        **{**cache_key, "cache_identity": cache_identity, "provider_boundary": boundary}
    )


def _validate_epoch_cache_key(
    data: Mapping[str, Any],
    schema: int,
    provider_messages: list[dict[str, Any]],
    continuation_suffix: list[dict[str, Any]],
) -> CacheKeyDescriptor:
    cache_key = data.get("cache_key")
    if not isinstance(cache_key, dict):
        raise ContextForkError("checkpoint cache_key missing")
    expected_keys = (
        _CACHE_KEY_FIELDS if schema == CHECKPOINT_EPOCH_SCHEMA else _LEGACY_CACHE_KEY_FIELDS
    )
    if set(cache_key) != expected_keys:
        raise ContextForkError("checkpoint cache_key has an invalid key set")
    for key, value in _message_fingerprints(provider_messages, continuation_suffix).items():
        if cache_key.get(key) != value:
            raise ContextForkError(f"checkpoint {key} mismatch")
    try:
        return _validate_epoch_cache_key_fields(cache_key, schema)
    except (KeyError, TypeError) as exc:
        raise ContextForkError(f"checkpoint cache_key invalid: {exc}") from exc


def _validate_epoch_runtime_state(data: Mapping[str, Any]) -> tuple[dict[str, int], float, float]:
    for key in ("code_changed", "verified_after_change", "verification_failed"):
        if type(data.get(key)) is not bool:
            raise ContextForkError(f"checkpoint {key} invalid")
    for key in ("budget_new_tokens", "previous_prompt_tokens", "no_progress_actions"):
        if not is_non_negative_int(data.get(key)):
            raise ContextForkError(f"checkpoint {key} invalid")
    usage = data.get("cumulative_usage")
    if not isinstance(usage, dict) or not _valid_usage_counts(usage):
        raise ContextForkError("checkpoint cumulative_usage invalid")
    created_at = data.get("created_at")
    wall_deadline = data.get("wall_deadline")
    if (
        not _is_finite_number(created_at)
        or not _is_finite_number(wall_deadline)
        or wall_deadline <= 0
    ):
        raise ContextForkError("checkpoint time state invalid")
    return dict(usage), float(created_at), float(wall_deadline)


def validate_epoch_checkpoint_data(
    data: dict[str, Any],
    checkpoint_ref: str,
    *,
    expected_task_id: str | None = None,
    expected_generation: int | None = None,
) -> ContextCheckpoint:
    """Validate one flat or nested epoch checkpoint for every runtime boundary."""
    joined, schema, generation, epoch, turn = _validate_epoch_header(
        data, checkpoint_ref, expected_task_id, expected_generation
    )
    provider_messages, continuation_suffix, admitted_child_task_ids = _validate_epoch_messages(
        joined
    )
    cache_key_descriptor = _validate_epoch_cache_key(
        joined, schema, provider_messages, continuation_suffix
    )
    usage, created_at, wall_deadline = _validate_epoch_runtime_state(joined)
    # The header enforces the exact dataclass key set; normalize only fields
    # whose validated representation differs from the persisted JSON.
    return ContextCheckpoint(
        **{
            **joined,
            "schema": CHECKPOINT_EPOCH_SCHEMA,
            "generation": generation,
            "epoch": epoch,
            "turn": turn,
            "created_at": created_at,
            "cache_key": cache_key_descriptor,
            "provider_messages": provider_messages,
            "continuation_suffix": continuation_suffix,
            "admitted_child_task_ids": admitted_child_task_ids,
            "cumulative_usage": usage,
            "wall_deadline": wall_deadline,
        }
    )


def checkpoint_path(root: Path, checkpoint_ref: str) -> Path:
    """Resolve a checkpoint path without traversing symlinks or leaving its root."""
    resolved_root = root.resolve()
    relative = Path(checkpoint_ref)
    current = resolved_root
    for part in relative.parts:
        current = current / part
        if current.is_symlink():
            raise ContextForkError("checkpoint path is a symlink")
    path = resolved_root / relative
    if ".." in relative.parts or not path.is_relative_to(resolved_root):
        raise ContextForkError("checkpoint_ref escapes the checkpoint root")
    return path


def _read_checkpoint_file(path: Path) -> Any:
    try:
        if path.stat().st_size > MAX_CHECKPOINT_BYTES:
            raise ContextForkError("checkpoint exceeds the size cap")
        return json.loads(
            path.read_text(encoding="utf-8"),
            object_pairs_hook=reject_duplicate_keys(
                lambda _key: ValueError("checkpoint contains duplicate JSON fields")
            ),
            parse_constant=reject_json_constant(
                lambda value: ValueError(
                    f"checkpoint contains non-standard JSON constant {value!r}"
                )
            ),
        )
    except ContextForkError:
        raise
    except (OSError, ValueError) as exc:
        raise ContextForkError(f"checkpoint unreadable: {exc.__class__.__name__}") from exc


def read_checkpoint_json(root: Path, checkpoint_ref: str) -> Any:
    """Read bounded strict JSON from a symlink-free, root-contained checkpoint."""
    return _read_checkpoint_file(checkpoint_path(root, checkpoint_ref))


def epoch_checkpoint_path(session_dir: Path, task_id: str, checkpoint_ref: str) -> Path:
    """Return one session-owned epoch checkpoint path after strict validation."""
    try:
        task_component, _epoch, _address_pre, _address_persisted = validate_checkpoint_ref_shape(
            checkpoint_ref
        )
    except ValueError as exc:
        raise ValueError("invalid checkpoint_ref path") from exc
    if task_component != safe_task_id(task_id):
        raise ValueError("checkpoint_ref task mismatch")

    root = Path(session_dir).resolve() / ".cambium" / "checkpoints"
    return checkpoint_path(root, checkpoint_ref)


def load_epoch_checkpoint_data(
    session_dir: Path, task_id: str, checkpoint_ref: str
) -> dict[str, Any]:
    """Load one epoch checkpoint JSON document with duplicate/NaN rejection."""
    path = epoch_checkpoint_path(session_dir, task_id, checkpoint_ref)
    try:
        data = _read_checkpoint_file(path)
    except (OSError, ValueError) as exc:
        raise ValueError("checkpoint unreadable") from exc
    if not isinstance(data, dict):
        raise ValueError("checkpoint is not an object")
    return data


def load_epoch_checkpoint(
    config: Any, checkpoint_ref: str, *, expect_task_id: bool
) -> ContextCheckpoint:
    """Load an epoch checkpoint and map validation failures to ``ContextForkError``."""
    root = config.checkpoint_root
    if root is None:
        raise ContextForkError("no checkpoint root configured")
    if not isinstance(checkpoint_ref, str) or not checkpoint_ref:
        raise ContextForkError("invalid checkpoint_ref")
    task_component, _ref_epoch, _pre, _persisted = validate_checkpoint_ref_shape(checkpoint_ref)
    if expect_task_id and task_component != safe_task_id(config.task_id):
        raise ContextForkError("invalid checkpoint_ref path")
    data = read_checkpoint_json(root, checkpoint_ref)
    return validate_epoch_checkpoint_data(
        data,
        checkpoint_ref,
        expected_task_id=config.task_id if expect_task_id else None,
        expected_generation=config.generation if expect_task_id else None,
    )


def budget_window_descriptor(value: Any, source: str) -> dict[str, Any]:
    """Validate an allocation identity and its absolute completed-turn ceiling."""
    if not isinstance(value, Mapping) or set(value) != {"id", "turn_limit"}:
        raise ValueError(f"{source} budget_window must contain id and turn_limit")
    window_id = value["id"]
    turn_limit = value["turn_limit"]
    if type(window_id) is not str or not window_id:
        raise ValueError(f"{source} budget_window id must be a non-empty string")
    if not is_non_negative_int(turn_limit):
        raise ValueError(f"{source} budget_window turn_limit must be a non-negative integer")
    return {"id": window_id, "turn_limit": turn_limit}


def _validate_turn_budget_window(budget_window: Any) -> dict[str, Any]:
    if not isinstance(budget_window, dict) or set(budget_window) != {
        "id",
        "turn_limit",
        "new_tokens",
        "previous_prompt_tokens",
        "usage_source",
    }:
        raise ContextForkError("checkpoint budget_window invalid")
    try:
        budget_window_descriptor(
            {key: budget_window[key] for key in ("id", "turn_limit")}, "checkpoint"
        )
    except ValueError as exc:
        raise ContextForkError(str(exc)) from exc
    for key in ("new_tokens", "previous_prompt_tokens"):
        if not is_non_negative_int(budget_window[key]):
            raise ContextForkError("checkpoint budget_window token count invalid")
    usage_source = budget_window["usage_source"]
    if usage_source is not None and (
        not isinstance(usage_source, list)
        or len(usage_source) != 2
        or any(not isinstance(value, str) or not value for value in usage_source)
    ):
        raise ContextForkError("checkpoint budget_window usage_source invalid")
    return dict(budget_window)


def _validate_turn_header(data: Any, config: Any, ref_turn: int) -> tuple[bool, str | None]:
    if not isinstance(data, dict):
        raise ContextForkError("checkpoint is not an object")
    checkpoint_keys = set(data)
    if (
        not _TURN_CHECKPOINT_REQUIRED_KEYS <= checkpoint_keys
        or not (checkpoint_keys - _TURN_CHECKPOINT_REQUIRED_KEYS) <= _TURN_CHECKPOINT_OPTIONAL_KEYS
    ):
        raise ContextForkError("checkpoint has an invalid key set")
    if data.get("schema") != CHECKPOINT_SCHEMA:
        raise ContextForkError("checkpoint schema mismatch")
    if data.get("task_id") != config.task_id:
        raise ContextForkError("checkpoint task_id mismatch")
    if not isinstance(data.get("task"), str):
        raise ContextForkError("checkpoint task invalid")
    if not _is_positive_int(data.get("generation")):
        raise ContextForkError("checkpoint generation invalid")
    if data.get("turn") != ref_turn:
        raise ContextForkError("checkpoint turn does not match its filename")
    compaction_deferred = data.get("compaction_deferred", False)
    if type(compaction_deferred) is not bool:
        raise ContextForkError("checkpoint compaction_deferred invalid")
    suspension_reason = data.get("suspension_reason")
    if "suspension_reason" in data and (
        not isinstance(suspension_reason, str)
        or suspension_reason not in SUSPENSION_REASONS
        or (suspension_reason == "compaction" and not compaction_deferred)
    ):
        raise ContextForkError("checkpoint suspension_reason invalid")
    return compaction_deferred, suspension_reason


def _validate_turn_body(
    data: Mapping[str, Any],
    compaction_deferred: bool,
    suspension_reason: str | None,
) -> dict[str, Any]:
    raw_transcript = data.get("transcript")
    transcript_cap = MAX_CONTEXT_MESSAGES
    if suspension_reason is not None:
        transcript_cap += MAX_TOOL_CALLS_PER_BATCH + 3
    if not isinstance(raw_transcript, list) or len(raw_transcript) > transcript_cap:
        raise ContextForkError("checkpoint transcript invalid")
    transcript = _context_messages(raw_transcript, "transcript")
    usage = data.get("usage")
    if not isinstance(usage, dict) or not _valid_usage_counts(usage):
        raise ContextForkError("checkpoint usage invalid")
    commits = data.get("commits_so_far")
    if not isinstance(commits, list) or not all(isinstance(commit, str) for commit in commits):
        raise ContextForkError("checkpoint commits_so_far invalid")
    ws_hash = data.get("workspace_hash")
    if not isinstance(ws_hash, str) or SHA256_HEX_RE.fullmatch(ws_hash) is None:
        raise ContextForkError("checkpoint workspace_hash invalid")
    no_progress = data.get("no_progress_actions")
    if not is_non_negative_int(no_progress):
        raise ContextForkError("checkpoint no_progress_actions invalid")
    deferrals = data.get("consecutive_compaction_deferrals", int(compaction_deferred))
    if (
        not is_non_negative_int(deferrals)
        or deferrals > MAX_CONSECUTIVE_COMPACTION_DEFERRALS
        or (compaction_deferred and deferrals < 1)
    ):
        raise ContextForkError("checkpoint consecutive compaction deferral count invalid")
    code_changed = data.get("code_changed", False)
    if type(code_changed) is not bool:
        raise ContextForkError("checkpoint code_changed invalid")
    return {
        "transcript": transcript,
        "usage": dict(usage),
        "commits_so_far": list(commits),
        "workspace_hash": ws_hash,
        "no_progress_actions": no_progress,
        "compaction_deferred": compaction_deferred,
        "consecutive_compaction_deferrals": deferrals,
        "code_changed": code_changed,
    }


def _validate_turn_metadata(data: Mapping[str, Any]) -> dict[str, Any]:
    context_epoch = data.get("context_epoch", 0)
    if not is_non_negative_int(context_epoch):
        raise ContextForkError("checkpoint context_epoch invalid")
    verified_after_change = data.get("verified_after_change", False)
    if type(verified_after_change) is not bool:
        raise ContextForkError("checkpoint verified_after_change invalid")
    verification_failed = data.get("verification_failed", False)
    if type(verification_failed) is not bool:
        raise ContextForkError("checkpoint verification_failed invalid")
    epoch_checkpoint_ref = data.get("epoch_checkpoint_ref")
    if epoch_checkpoint_ref is not None:
        validate_checkpoint_ref_shape(epoch_checkpoint_ref)
    return {
        "context_epoch": context_epoch,
        "verified_after_change": verified_after_change,
        "verification_failed": verification_failed,
        "epoch_checkpoint_ref": epoch_checkpoint_ref,
    }


def load_turn_checkpoint(config: Any, checkpoint_ref: str) -> dict[str, Any]:
    """Load one ordinary turn checkpoint for a checkpoint-bound restart."""
    root = config.checkpoint_root
    if root is None:
        raise ContextForkError("no checkpoint root configured")
    task_component, ref_turn = validate_turn_checkpoint_ref_shape(checkpoint_ref)
    if task_component != safe_task_id(config.task_id):
        raise ContextForkError("invalid checkpoint_ref path")
    data = read_checkpoint_json(root, checkpoint_ref)
    compaction_deferred, suspension_reason = _validate_turn_header(data, config, ref_turn)
    state = {
        "turn": ref_turn,
        **_validate_turn_body(data, compaction_deferred, suspension_reason),
        **_validate_turn_metadata(data),
    }
    if suspension_reason is not None:
        state["suspension_reason"] = suspension_reason
    if "budget_window" in data:
        state["budget_window"] = _validate_turn_budget_window(data.get("budget_window"))
    return state


__all__ = [
    "BUDGET_SUSPENSION_REASONS",
    "CHECKPOINT_EPOCH_SCHEMA",
    "CHECKPOINT_SCHEMA",
    "CacheKeyDescriptor",
    "ContextCheckpoint",
    "ContextForkError",
    "FENCED_ACTION_RE",
    "INSPECTION_GIT_OPS",
    "OBSERVATION_HEADER_RE",
    "SHA256_HEX_RE",
    "SUSPENSION_REASONS",
    "cap_utf8",
    "checkpoint_path",
    "epoch_checkpoint_path",
    "extract_delegate_child_task_ids",
    "fork_cache_compatible",
    "invalid_cache_key_fields",
    "load_epoch_checkpoint",
    "load_epoch_checkpoint_data",
    "load_turn_checkpoint",
    "new_cache_identity_for_boundary",
    "provider_boundary",
    "provider_boundary_supports_cache_identity",
    "publish_immutable_checkpoint",
    "read_checkpoint_json",
    "safe_task_id",
    "split_response_chunks",
    "tools_sha256",
    "validate_checkpoint_ref_shape",
    "validate_epoch_checkpoint_data",
    "validate_exact_keys",
    "validate_provider_boundary",
    "workspace_hash",
    "write_epoch_checkpoint",
]
