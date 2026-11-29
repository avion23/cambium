"""Nuntius worker wire validation, response reconstruction, and envelope bounds.

Strictly lower-layer module used by :mod:`cambium.supervisor` (and replay
consumers such as :func:`reconstruct_response`) with zero upward imports.
"""

from __future__ import annotations

import json
import math
import os
import re
import time
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, cast

from .checkpoints import (
    MAX_ENVELOPE_ITEMS,
    MAX_RESPONSE_CHUNK_BYTES,
    MAX_RESPONSE_CHUNKS,
    MAX_RESPONSE_DURABLE_CHUNKS,
    MAX_RESPONSE_DURABLE_TOTAL_BYTES,
    MAX_RESPONSE_TOTAL_BYTES,
    SHA256_HEX_RE,
    cap_utf8,
    provider_boundary_supports_cache_identity,
    safe_task_id,
    validate_checkpoint_ref_shape,
    validate_epoch_checkpoint_data,
    validate_provider_boundary,
)
from .ipc import MAX_LINE_BYTES
from .jsonutil import reject_duplicate_keys, reject_json_constant
from .situation import SECTION_ORDER
from .worker_config import MAX_ENVELOPE_FIELD_CHARS, MAX_REJECTION_FEEDBACK_CHARS

PROTO = 1
DEFAULT_WALL_BUDGET_S = 18_000.0
DEFAULT_MAX_TURNS = 2_000
DEFAULT_MAX_TOKENS = 10_000_000

# Finish responses are transported as bounded ``response_chunk`` frames.  The
# worker's per-generation ingress cap is also the response cap; this cumulative
# session guard limits accepted chunk volume without constraining a single
# answer below that cap. Every chunk is critical in the event store.
MAX_RESPONSE_SESSION_BYTES = MAX_RESPONSE_TOTAL_BYTES * 16
# Session-wide guard on durably published response bytes.
MAX_RESPONSE_DURABLE_SESSION_BYTES = MAX_RESPONSE_SESSION_BYTES * 4

HEARTBEAT_PHASES = frozenset({"waiting", "thinking", "streaming"})

# Reflection remedy for a fully-rejected delegate batch. ``fresh`` children
# have no checkpoint precondition (_pin_fork_child), while ``trunk`` needs an
# exact compatible parent checkpoint and ``semantic`` a persisted summary-only
# checkpoint.
_REJECTION_REMEDY_TEXT = (
    "Remedy: independent children should declare context_mode=fresh with "
    "placement=inherit (no parent-checkpoint precondition); context_mode=trunk "
    "requires an exact compatible parent checkpoint and context_mode=semantic "
    "a persisted summary-only checkpoint; a retry must use a fresh child_task_id and file "
    "ownership disjoint from every admitted task."
)

_MAX_REJECTION_FEEDBACK_REASONS = 4
_MAX_REJECTION_FEEDBACK_MESSAGE_CHARS = 160

_CONTEXT_CHECKPOINT_FIELDS = frozenset(
    {
        "type",
        "request_id",
        "task_id",
        "generation",
        "epoch",
        "turn",
        "checkpoint_ref",
        "cache_key",
    }
)
_CACHE_KEY_FIELDS = frozenset(
    {
        "provider",
        "model",
        "cache_identity",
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
_CACHE_KEY_INT_FIELDS = ("prefix_bytes", "message_count")
_CACHE_KEY_DIGEST_FIELDS = (
    "system_sha256",
    "tools_sha256",
    "prefix_sha256",
    "suffix_sha256",
    "full_sha256",
)
_CONTEXT_EPOCH_ADVANCED_FIELDS = frozenset(
    {
        "type",
        "request_id",
        "task_id",
        "generation",
        "epoch",
        "turn",
        "checkpoint_ref",
        "cache_key",
        "folded_from_epoch",
        "reason",
    }
)
_COMPACTION_NOTICE_FIELDS = frozenset(
    {
        "type",
        "request_id",
        "task_id",
        "generation",
        "epoch",
        "reason",
    }
)
_PROVIDER_BOUNDARY_DEGRADED_FIELDS = frozenset(
    {"type", "request_id", "task_id", "generation", "error_type"}
)

_RESULT_TERMINAL_STATUSES = (
    "succeeded",
    "failed",
    "cancelled",
    "suspended",
    "unresolvable",
)
_RESULT_IDENTITY_FIELDS = ("task_id", "generation", "request_id")
_LIFECYCLE_FAILURE_KINDS = frozenset(
    {
        "worker_failed",
        "task_failed",
        "worker_terminated",
        "join_invariant_failed",
        "merge_failed",
    }
)

_TOOL_EVENT_INT_FIELDS = ("batch_index", "batch_size", "turn", "output_bytes")
_TOOL_EVENT_DURATION_FIELDS = ("duration_ms",)
TOOL_OUTPUT_ARTIFACT_FIELDS = ("output_ref", "output_sha256", "output_bytes")
_TOOL_OUTPUT_REF_RE = re.compile(r"\.cambium/spill/run-[0-9]+-[0-9]+\.txt\Z")
_TOOL_OUTPUT_SHA256_RE = re.compile(r"[0-9a-f]{64}\Z")
TOOL_OUTPUT_DELTA_MAX_BYTES = 2048
_TOOL_OUTPUT_STREAMS = frozenset({"stdout", "stderr"})
_TOOL_LIFECYCLE_TOOL_ID_RE = re.compile(r"[0-9a-f]{64}\Z")
TOOL_LIFECYCLE_KINDS = frozenset({"tool_started", "tool_finished"})

USAGE_EVENT_FORWARD_FIELDS = frozenset(
    {
        "turn",
        "provider",
        "fell_back_from",
        "model",
        "usage",
        "estimated_cost_usd",
        "latency_s",
        "retry_after_s",
        "request_rate_status",
        "account_quota_owner",
        "prompt_prefix_bytes",
        "provider_cache_hit",
        "failure_reason",
        "call_kind",
        "active_context_bytes",
        "active_context_messages",
        "summary_trunk_bytes",
        "summary_segments",
        "raw_tail_bytes",
        "epoch",
        "fork_of",
        "quota_windows",
        "situation_frame_version",
        "situation_frame_source_watermark",
        "situation_frame_sha256",
        "situation_frame_bytes",
        "situation_frame_truncated_sections",
    }
)
_USAGE_EVENT_INT_FIELDS = (
    "turn",
    "prompt_prefix_bytes",
    "active_context_bytes",
    "active_context_messages",
    "summary_trunk_bytes",
    "summary_segments",
    "raw_tail_bytes",
    "epoch",
    "situation_frame_version",
    "situation_frame_source_watermark",
    "situation_frame_bytes",
)
_USAGE_EVENT_FLOAT_FIELDS = ("estimated_cost_usd", "latency_s", "retry_after_s")
_USAGE_EVENT_STR_FIELDS = (
    "provider",
    "model",
    "request_rate_status",
    "account_quota_owner",
    "failure_reason",
    "fell_back_from",
)
_QUOTA_WINDOW_ALLOWED_FIELDS = frozenset(
    {
        "provider",
        "name",
        "reset_at",
        "allowance_tokens",
        "used_tokens",
        "allowance_requests",
        "used_requests",
        "reserve_fraction",
        "remaining_tokens",
        "remaining_requests",
    }
)
_MAX_TRUNCATED_SECTIONS = 16
_SITUATION_SECTIONS = frozenset(SECTION_ORDER)

_PROVIDER_METADATA_USAGE_FIELDS = frozenset(
    {
        "prompt_tokens",
        "completion_tokens",
        "total_tokens",
        "input_tokens",
        "output_tokens",
        "cached_tokens",
    }
)
_USAGE_EVENT_COUNT_FIELDS = _PROVIDER_METADATA_USAGE_FIELDS | {
    "cache_read_input_tokens",
    "cache_creation_input_tokens",
}


def cfg_float(task_spec: Mapping[str, Any], key: str, env: str, default: float) -> float:
    """Resolve one finite float config value from ``task_spec``, env, or default."""
    spec_value = task_spec.get(key)
    value = spec_value if spec_value is not None else os.environ.get(env, default)
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        raise ValueError(f"invalid {key}: {value!r}") from None
    if not math.isfinite(parsed):
        raise ValueError(f"invalid {key}: value must be finite")
    return parsed


def make_sequenced_request_id(seq: int) -> str:
    """Monotonic-ish request id. Not a ULID (no deps in the slice)."""
    return f"{time.time_ns():x}-{seq:04x}"


def invalid_propose_child_fields(msg: dict[str, Any]) -> list[str]:
    """Return propose_child fields whose values cannot be admitted."""
    invalid: list[str] = []
    for field_name in ("request_id", "parent_task_id", "child_task_id", "kind"):
        value = msg.get(field_name)
        if not isinstance(value, str) or not value:
            invalid.append(field_name)
    if not isinstance(msg.get("spec"), dict):
        invalid.append("spec")
    return invalid


def batch_rejection_feedback(
    proposal_count: int,
    admitted_count: int,
    rejections: Sequence[tuple[str, str]],
) -> str | None:
    """Build the one bounded correction a parent sees for a rejected batch.

    Feedback only: admission verdicts are never changed. Returns None unless
    every proposal of the batch was rejected, so partially-admitted and clean
    batches add nothing to the parent context.
    """
    if proposal_count < 1 or admitted_count > 0:
        return None
    distinct: list[str] = []
    for reason, message in rejections:
        entry = f"{reason} ({message[:_MAX_REJECTION_FEEDBACK_MESSAGE_CHARS]})"
        if entry not in distinct:
            distinct.append(entry)
    reasons = "; ".join(distinct[:_MAX_REJECTION_FEEDBACK_REASONS])
    omitted = len(distinct) - _MAX_REJECTION_FEEDBACK_REASONS
    if omitted > 0:
        reasons += f"; (+{omitted} distinct reasons omitted)"
    text = (
        f"Delegation feedback: all {proposal_count} children proposed in the "
        f"last delegate batch were rejected before spawn; none ran. "
        f"Reasons: {reasons}. {_REJECTION_REMEDY_TEXT}"
    )
    return cap_utf8(text, MAX_REJECTION_FEEDBACK_CHARS)


def validate_child_budget_fields(spec: Mapping[str, Any]) -> None:
    """Validate optional model-requested child budget fields at admission."""
    max_turns = spec.get("max_turns")
    if "max_turns" in spec and (type(max_turns) is not int or max_turns < 0):
        raise ValueError("child max_turns must be an integer >= 0")
    max_wall_s = spec.get("max_wall_s")
    if "max_wall_s" in spec and (type(max_wall_s) is not int or max_wall_s < 30):
        raise ValueError("child max_wall_s must be an integer >= 30")


def parent_budget_limits(
    parent_spec: Mapping[str, Any], proposal: Mapping[str, Any]
) -> dict[str, int | float | None]:
    """Return the parent's remaining turn and wall budgets for one proposal.

    ``None`` represents an unlimited turn budget; zero remains a distinct,
    exhausted finite budget in proposal snapshots.
    """
    configured_turns = parent_spec.get("max_turns", DEFAULT_MAX_TURNS)
    if type(configured_turns) is not int or configured_turns < 0:
        configured_turns = DEFAULT_MAX_TURNS
    configured_wall = cfg_float(
        parent_spec, "max_wall_s", "CAMBIUM_WALL_BUDGET_S", DEFAULT_WALL_BUDGET_S
    )
    limits: dict[str, int | float | None] = {
        "max_turns": configured_turns if configured_turns > 0 else None,
        "max_wall_s": max(0.0, configured_wall),
    }
    snapshot = proposal.get("_parent_budget")
    if isinstance(snapshot, dict):
        for field_name in limits:
            value = snapshot.get(field_name)
            if field_name == "max_turns" and value is None:
                limits[field_name] = None
            elif type(value) in (int, float) and math.isfinite(value) and value >= 0:
                limits[field_name] = value
    return limits


def prepare_child_budget(
    parent_spec: Mapping[str, Any], proposal: dict[str, Any]
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    """Clamp requested child budgets and return the admission decision."""
    raw_spec = proposal.get("spec")
    if not isinstance(raw_spec, dict):
        return proposal, None
    validate_child_budget_fields(raw_spec)
    requested = {
        field_name: raw_spec[field_name]
        for field_name in ("max_turns", "max_wall_s")
        if field_name in raw_spec
    }
    prepared = {**proposal, "_parent_budget": None}
    if not requested:
        prepared.pop("_parent_budget", None)
        return prepared, None

    limits = parent_budget_limits(parent_spec, proposal)
    admitted: dict[str, int | float] = {}
    clamped: list[str] = []
    for field_name, value in requested.items():
        limit = limits[field_name]
        if field_name == "max_turns" and limit is None:
            admitted[field_name] = value
            continue
        if limit is None or limit < 1:
            raise ValueError(f"child {field_name} has no remaining parent budget")
        effective = limit if field_name == "max_turns" and value == 0 else min(value, limit)
        if effective != value:
            clamped.append(field_name)
        admitted[field_name] = effective
    prepared["spec"] = {**raw_spec, **admitted}
    prepared.pop("_parent_budget", None)
    return prepared, {
        "requested": requested,
        "admitted": admitted,
        "parent_remaining": {field_name: limits[field_name] for field_name in requested},
        "clamped": clamped,
    }


def proposal_parent_budget(state: Any) -> dict[str, int | float | None]:
    """Snapshot a generation's remaining budget before buffering its proposal.

    ``None`` represents an unlimited turn budget; finite exhaustion is retained
    as zero so child admission can distinguish it from unlimited.
    """
    configured_turns = state.spec.get("max_turns", DEFAULT_MAX_TURNS)
    if type(configured_turns) is not int or configured_turns < 0:
        configured_turns = DEFAULT_MAX_TURNS
    if configured_turns == 0:
        remaining_turns = None
    else:
        current_turn = state.turn
        if type(current_turn) is not int or current_turn < 0:
            current_turn = 0
        if current_turn == 0 and isinstance(state.envelope, dict):
            result_turn = state.envelope.get("turn")
            if type(result_turn) is int and result_turn >= 0:
                current_turn = result_turn
        remaining_turns = max(0, configured_turns - current_turn)
    admission_deadline = getattr(state, "wall_admission_deadline", state.wall_deadline)
    return {
        "max_turns": remaining_turns,
        "max_wall_s": max(0.0, admission_deadline - state.loop.time()),
    }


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


def _invalid_cache_key_fields(cache_key: Mapping[str, Any]) -> list[str]:
    invalid = [
        f"cache_key.{field_name}"
        for field_name in sorted(set(cache_key) - _CACHE_KEY_FIELDS, key=str)
    ]
    for field_name in _CACHE_KEY_INT_FIELDS:
        value = cache_key.get(field_name)
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            invalid.append(f"cache_key.{field_name}")
    invalid.extend(_invalid_cache_key_strings(cache_key))
    for field_name in _CACHE_KEY_DIGEST_FIELDS:
        value = cache_key.get(field_name)
        if field_name not in cache_key or not isinstance(value, str) or not SHA256_HEX_RE.match(
            value
        ):
            invalid.append(f"cache_key.{field_name}")
    if type(cache_key.get("redacted")) is not bool:
        invalid.append("cache_key.redacted")
    invalid.extend(_invalid_cache_key_boundary(cache_key))
    return invalid


def invalid_context_checkpoint_fields(msg: dict[str, Any]) -> list[str]:
    """Return context_checkpoint fields whose values must not enter the runtime.

    Field names only; values are never echoed back. The checkpoint is the
    fork/resume trust anchor, so unknown fields and malformed cache-key
    values fail the whole message instead of being trimmed.
    """
    unknown = sorted(set(msg) - _CONTEXT_CHECKPOINT_FIELDS, key=str)
    if unknown:
        return unknown
    cache_key = msg.get("cache_key")
    if not isinstance(cache_key, dict):
        return ["cache_key"]
    invalid: list[str] = []
    for field_name in ("epoch", "turn"):
        if not (type(msg.get(field_name)) is int and cast(int, msg.get(field_name)) > 0):
            invalid.append(field_name)
    checkpoint_ref = msg.get("checkpoint_ref")
    if not isinstance(checkpoint_ref, str) or not checkpoint_ref:
        invalid.append("checkpoint_ref")
    invalid.extend(_invalid_cache_key_fields(cache_key))
    return invalid


def invalid_context_epoch_advanced_fields(msg: dict[str, Any]) -> list[str]:
    """Return context_epoch_advanced fields whose values are invalid."""
    unknown = sorted(set(msg) - _CONTEXT_EPOCH_ADVANCED_FIELDS, key=str)
    if unknown:
        return unknown
    checkpoint = {
        "type": "context_checkpoint",
        "request_id": msg.get("request_id"),
        "task_id": msg.get("task_id"),
        "generation": msg.get("generation"),
        "epoch": msg.get("epoch"),
        "turn": msg.get("turn"),
        "checkpoint_ref": msg.get("checkpoint_ref"),
        "cache_key": msg.get("cache_key"),
    }
    invalid = invalid_context_checkpoint_fields(checkpoint)
    if msg.get("type") != "context_epoch_advanced":
        invalid.append("type")
    for field_name in ("request_id", "task_id", "checkpoint_ref"):
        value = msg.get(field_name)
        if not isinstance(value, str) or not value:
            invalid.append(field_name)
    for field_name in ("generation", "epoch", "turn", "folded_from_epoch"):
        value = msg.get(field_name)
        if type(value) is not int or value <= 0:
            invalid.append(field_name)
    if "reason" not in msg:
        invalid.append("reason")
    elif msg["reason"] is not None and not isinstance(msg["reason"], str):
        invalid.append("reason")
    return invalid


def invalid_compaction_notice_fields(msg: dict[str, Any], expected_type: str) -> list[str]:
    """Return compaction notice fields whose values are invalid."""
    unknown = sorted(set(msg) - _COMPACTION_NOTICE_FIELDS, key=str)
    if unknown:
        return unknown
    invalid: list[str] = []
    if msg.get("type") != expected_type:
        invalid.append("type")
    for field_name in ("request_id", "task_id"):
        value = msg.get(field_name)
        if not isinstance(value, str) or not value:
            invalid.append(field_name)
    for field_name in ("generation", "epoch"):
        value = msg.get(field_name)
        if type(value) is not int or value <= 0:
            invalid.append(field_name)
    reason = msg.get("reason")
    if not isinstance(reason, str) or not reason:
        invalid.append("reason")
    return invalid


def invalid_provider_boundary_degraded_fields(msg: dict[str, Any]) -> list[str]:
    """Return malformed provider-boundary degradation event fields."""
    unknown = sorted(set(msg) - _PROVIDER_BOUNDARY_DEGRADED_FIELDS, key=str)
    if unknown:
        return unknown
    invalid: list[str] = []
    if msg.get("type") != "provider_boundary_degraded":
        invalid.append("type")
    for field_name in ("task_id", "error_type"):
        if not isinstance(msg.get(field_name), str) or not msg[field_name]:
            invalid.append(field_name)
    if type(msg.get("generation")) is not int or msg["generation"] <= 0:
        invalid.append("generation")
    if (
        "request_id" in msg
        and msg["request_id"] is not None
        and not isinstance(msg["request_id"], str)
    ):
        invalid.append("request_id")
    return invalid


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

    root = (Path(session_dir).resolve() / ".cambium" / "checkpoints").resolve()
    relative = Path(checkpoint_ref)
    current = root
    for part in relative.parts:
        current /= part
        if current.is_symlink():
            raise ValueError("checkpoint path is a symlink")
    path = root / relative
    if not path.is_relative_to(root):
        raise ValueError("checkpoint_ref escapes the checkpoint root")
    return path


def _valid_checkpoint_message(message: Any) -> bool:
    if not isinstance(message, dict):
        return False
    if set(message) not in ({"role", "content"}, {"role", "content", "phase"}):
        return False
    if message.get("role") not in {"system", "user", "assistant", "tool"}:
        return False
    if "phase" in message and (
        message.get("role") != "assistant"
        or message["phase"] not in {"commentary", "final_answer"}
    ):
        return False
    return isinstance(message.get("content"), str)


def load_epoch_checkpoint_messages(
    session_dir: Path, task_id: str, checkpoint_ref: str
) -> dict[str, list[dict[str, str]]]:
    """Load the raw message lists from one immutable epoch checkpoint."""
    path = epoch_checkpoint_path(session_dir, task_id, checkpoint_ref)
    try:
        if path.stat().st_size > MAX_LINE_BYTES * 4:
            raise ValueError("checkpoint exceeds the size cap")
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ValueError("checkpoint unreadable") from exc
    if not isinstance(data, dict):
        raise ValueError("checkpoint is not an object")

    loaded: dict[str, list[dict[str, str]]] = {}
    for field_name in ("provider_messages", "continuation_suffix"):
        raw_messages = data.get(field_name)
        if not isinstance(raw_messages, list):
            raise ValueError(f"checkpoint {field_name} is invalid")
        messages: list[dict[str, str]] = []
        for message in raw_messages:
            if not _valid_checkpoint_message(message):
                raise ValueError(f"checkpoint {field_name} contains an invalid message")
            messages.append(dict(message))
        loaded[field_name] = messages
    if not loaded["provider_messages"]:
        raise ValueError("checkpoint provider_messages is empty")
    return loaded


def load_epoch_checkpoint_data(
    session_dir: Path, task_id: str, checkpoint_ref: str
) -> dict[str, Any]:
    """Load one epoch checkpoint JSON document with duplicate/NaN rejection."""
    path = epoch_checkpoint_path(session_dir, task_id, checkpoint_ref)
    try:
        if path.stat().st_size > MAX_LINE_BYTES * 4:
            raise ValueError("checkpoint exceeds the size cap")
        data = json.loads(
            path.read_text(encoding="utf-8"),
            object_pairs_hook=reject_duplicate_keys(
                lambda _key: ValueError("checkpoint contains duplicate JSON fields")
            ),
            parse_constant=reject_json_constant(
                lambda _value: ValueError("checkpoint contains non-standard JSON constant")
            ),
        )
    except (OSError, ValueError) as exc:
        raise ValueError("checkpoint unreadable") from exc
    if not isinstance(data, dict):
        raise ValueError("checkpoint is not an object")
    return data


def imported_context_epoch(
    session_dir: Path, descriptor: Mapping[str, Any]
) -> dict[str, Any] | None:
    """Recover the immutable epoch already imported for a new worker turn."""
    checkpoint_ref = descriptor.get("checkpoint_ref")
    if not isinstance(checkpoint_ref, str) or not checkpoint_ref:
        return None
    try:
        source_task, _epoch, _pre, _persisted = validate_checkpoint_ref_shape(checkpoint_ref)
        data = load_epoch_checkpoint_data(session_dir, source_task, checkpoint_ref)
        checkpoint = validate_epoch_checkpoint_data(data, checkpoint_ref)
    except (OSError, TypeError, ValueError):
        return None
    cache_key = asdict(checkpoint.cache_key)
    for field_name in (
        "provider",
        "model",
        "cache_identity",
        "system_sha256",
        "tools_sha256",
        "prefix_sha256",
        "suffix_sha256",
        "full_sha256",
        "prefix_bytes",
        "provider_boundary",
    ):
        if descriptor.get(field_name) != cache_key.get(field_name):
            return None
    return {
        "epoch": checkpoint.epoch,
        "turn": checkpoint.turn,
        "checkpoint_ref": checkpoint_ref,
        "cache_key": cache_key,
    }


def validate_advanced_epoch_checkpoint(
    session_dir: Path,
    task_id: str,
    generation: int,
    msg: Mapping[str, Any],
) -> None:
    """Verify an epoch-advanced checkpoint matches the durable file on disk."""
    checkpoint_ref = msg["checkpoint_ref"]
    data = load_epoch_checkpoint_data(session_dir, task_id, checkpoint_ref)
    checkpoint = validate_epoch_checkpoint_data(
        data,
        checkpoint_ref,
        expected_task_id=task_id,
        expected_generation=generation,
    )
    if (
        checkpoint.epoch != msg["epoch"]
        or checkpoint.turn != msg["turn"]
        or asdict(checkpoint.cache_key) != msg["cache_key"]
    ):
        raise ValueError("checkpoint descriptor mismatch")


def wire_str(value: Any) -> str | None:
    """Coerce an unvalidated wire value for a JSON-safe event payload."""
    return value if isinstance(value, str) else None


def bounded_result_string(value: Any) -> str | None:
    """Return a bounded UTF-8 string for rejected result metadata."""
    if type(value) is not str:
        return None
    try:
        return cap_utf8(value, MAX_ENVELOPE_FIELD_CHARS)
    except UnicodeEncodeError:
        return None


def protocol_version_mismatch(msg: dict[str, Any]) -> bool:
    """Return whether a worker message declares an unsupported protocol version."""
    if msg.get("type") == "ready":
        return msg.get("proto") != PROTO
    return "proto" in msg and msg["proto"] != PROTO


def result_identity_note(msg: Mapping[str, Any], task_id: str, generation: int) -> str | None:
    """Return why a result envelope fails worker identity, or None."""
    claimed_task = msg.get("task_id")
    if type(claimed_task) is not str or claimed_task != task_id:
        return "result task_id mismatch"
    claimed_generation = msg.get("generation")
    if type(claimed_generation) is not int or claimed_generation != generation:
        return "result generation mismatch"
    return None


def _invalid_result_response_meta(msg: Mapping[str, Any]) -> list[str]:
    invalid: list[str] = []
    if "response" in msg:
        invalid.append("response")
    if "response_valid" in msg:
        invalid.append("response_valid")
    caps = (
        ("response_chunk_count", MAX_RESPONSE_CHUNKS),
        ("response_bytes", MAX_RESPONSE_TOTAL_BYTES),
    )
    for field_name, cap in caps:
        value = msg.get(field_name)
        if field_name in msg and (type(value) is not int or value < 0 or value > cap):
            invalid.append(field_name)
    return invalid


def _invalid_result_suspension_meta(msg: Mapping[str, Any]) -> list[str]:
    invalid: list[str] = []
    if "suspension_reason" in msg and (
        msg.get("status") != "suspended"
        or msg["suspension_reason"]
        not in {"compaction", "turn_limit", "token_budget", "wall_clock"}
    ):
        invalid.append("suspension_reason")
    checkpoint_ref = msg.get("checkpoint_ref")
    if "checkpoint_ref" in msg and (not isinstance(checkpoint_ref, str) or not checkpoint_ref):
        invalid.append("checkpoint_ref")
    epoch = msg.get("epoch")
    if "epoch" in msg and (type(epoch) is not int or epoch < 0):
        invalid.append("epoch")
    return invalid


def invalid_result_envelope_fields(msg: Mapping[str, Any]) -> list[str]:
    """Validate only terminal fields consumed after the worker wire boundary.

    Optional fields may be omitted, but every present field must have the
    canonical type so malformed worker output cannot survive into merge/result
    construction and fail later at a less precise boundary.
    """
    invalid: list[str] = []
    if msg.get("status") not in _RESULT_TERMINAL_STATUSES:
        invalid.append("status")
    for field_name in ("summary", "diff", "unified_diff"):
        if field_name in msg and not isinstance(msg[field_name], str):
            invalid.append(field_name)
    invalid.extend(_invalid_result_response_meta(msg))
    if "failure_reason" in msg and not (
        msg["failure_reason"] is None or isinstance(msg["failure_reason"], str)
    ):
        invalid.append("failure_reason")
    for field_name in ("diff_truncated", "requires_commit"):
        if field_name in msg and type(msg[field_name]) is not bool:
            invalid.append(field_name)
    for field_name in ("commits", "files_changed"):
        value = msg.get(field_name)
        if field_name in msg and (
            not isinstance(value, list) or not all(isinstance(item, str) for item in value)
        ):
            invalid.append(field_name)
    invalid.extend(_invalid_result_suspension_meta(msg))
    return sorted(set(invalid))


def response_chunk_identity_matches(
    msg: Mapping[str, Any], task_id: str, generation: int, request_id: str | None
) -> bool:
    """Return whether a response chunk claims this exact run identity."""
    return (
        isinstance(request_id, str)
        and bool(request_id)
        and msg.get("task_id") == task_id
        and type(msg.get("generation")) is int
        and msg.get("generation") == generation
        and msg.get("request_id") == request_id
    )


def response_chunk_values(
    msg: Mapping[str, Any],
    task_id: str,
    generation: int,
    request_id: str | None,
    *,
    max_chunks: int | None = None,
) -> tuple[int, str, bool] | str:
    """Validate one wire/event response chunk and return its bounded fields.

    Identity is intentionally strict for this protocol. A response chunk
    without all three identity fields is never admitted to assembly.
    """
    if not response_chunk_identity_matches(msg, task_id, generation, request_id):
        return "identity mismatch"
    if max_chunks is None:
        max_chunks = MAX_RESPONSE_CHUNKS
    index = msg.get("chunk_index")
    if type(index) is not int or index < 0 or index >= max_chunks:
        return "chunk_index invalid"
    text = msg.get("text")
    if not isinstance(text, str) or not text:
        return "text invalid"
    try:
        chunk_bytes = len(text.encode("utf-8"))
    except UnicodeEncodeError:
        return "text is not valid UTF-8"
    if chunk_bytes > MAX_RESPONSE_CHUNK_BYTES:
        return "text exceeds chunk cap"
    final = msg.get("final")
    if type(final) is not bool:
        return "final invalid"
    return index, text, final


def _result_replay_signature(data: Mapping[str, Any]) -> tuple[tuple[Any, ...], bool]:
    """Return terminal fields and whether any replay field is malformed."""
    status = data.get("status")
    response_valid_present = "response_valid" in data
    response_valid = data.get("response_valid")
    count_present = "response_chunk_count" in data
    raw_count = data.get("response_chunk_count")
    bytes_present = "response_bytes" in data
    raw_bytes = data.get("response_bytes")
    malformed = status not in _RESULT_TERMINAL_STATUSES
    malformed |= response_valid_present and type(response_valid) is not bool
    malformed |= count_present and not (
        type(raw_count) is int and 0 <= raw_count <= MAX_RESPONSE_DURABLE_CHUNKS
    )
    malformed |= bytes_present and not (
        type(raw_bytes) is int and 0 <= raw_bytes <= MAX_RESPONSE_DURABLE_TOTAL_BYTES
    )
    return (
        (
            status,
            response_valid_present,
            response_valid,
            count_present,
            raw_count,
            bytes_present,
            raw_bytes,
        ),
        malformed,
    )


@dataclass(slots=True)
class _ResponseReplayState:
    task_id: str
    generation: int
    request_id: str
    chunks: dict[int, tuple[str, bool]] = field(default_factory=dict)
    expected_index: int = 0
    total_bytes: int = 0
    final_index: int | None = None
    blocked: bool = False
    terminal_status: str | None = None
    expected_count: int | None = None
    expected_bytes: int | None = None
    lifecycle_blocked: bool = False
    terminal_signature: tuple[Any, ...] | None = None

    def _lifecycle_targets(self, event: Mapping[str, Any]) -> bool:
        if event.get("task_id") != self.task_id:
            return False
        event_generation = event.get("generation")
        if event_generation is not None and (
            type(event_generation) is not int or event_generation != self.generation
        ):
            return False
        event_request_id = event.get("request_id")
        return event_request_id is None or event_request_id == self.request_id

    def _lifecycle_clear_targets(self, event: Mapping[str, Any]) -> bool:
        return self._lifecycle_targets(event) and type(event.get("generation")) is int

    def _admit_chunk(self, candidate: Mapping[str, Any]) -> None:
        parsed = response_chunk_values(
            candidate,
            self.task_id,
            self.generation,
            self.request_id,
            max_chunks=MAX_RESPONSE_DURABLE_CHUNKS,
        )
        if isinstance(parsed, str):
            if response_chunk_identity_matches(
                candidate, self.task_id, self.generation, self.request_id
            ):
                self.blocked = True
            return
        index, text, final = parsed
        if index < self.expected_index:
            if self.chunks.get(index) != (text, final):
                self.blocked = True
            return
        if index != self.expected_index or self.final_index is not None:
            self.blocked = True
            return
        chunk_bytes = len(text.encode("utf-8"))
        if self.total_bytes + chunk_bytes > MAX_RESPONSE_DURABLE_TOTAL_BYTES:
            self.blocked = True
            return
        self.chunks[index] = (text, final)
        self.expected_index += 1
        self.total_bytes += chunk_bytes
        if final:
            self.final_index = index

    def _on_response_chunk(self, event: Mapping[str, Any]) -> None:
        payload = event.get("payload")
        fields: Mapping[str, Any] = payload if isinstance(payload, Mapping) else event
        candidate = dict(fields)
        envelope_present = all(event.get(key) is not None for key in _RESULT_IDENTITY_FIELDS)
        envelope_matches = envelope_present and response_chunk_identity_matches(
            event, self.task_id, self.generation, self.request_id
        )
        if envelope_present and any(
            key in fields and fields[key] != event.get(key) for key in _RESULT_IDENTITY_FIELDS
        ):
            if envelope_matches:
                self.blocked = True
            return
        if envelope_present:
            for key in _RESULT_IDENTITY_FIELDS:
                candidate[key] = event[key]
        if self.terminal_status is not None or self.blocked:
            if self.terminal_status is not None and envelope_matches:
                parsed = response_chunk_values(
                    candidate,
                    self.task_id,
                    self.generation,
                    self.request_id,
                    max_chunks=MAX_RESPONSE_DURABLE_CHUNKS,
                )
                if not isinstance(parsed, str):
                    index, text, final = parsed
                    if index < self.expected_index and self.chunks.get(index) == (text, final):
                        return
                self.blocked = True
            return
        if not envelope_present:
            if response_chunk_identity_matches(
                candidate, self.task_id, self.generation, self.request_id
            ):
                self.blocked = True
            return
        self._admit_chunk(candidate)

    def _on_lifecycle_failure(self, event: Mapping[str, Any], kind: str) -> None:
        payload = event.get("payload")
        recoverable = (
            kind == "merge_failed"
            and isinstance(payload, Mapping)
            and payload.get("internal") is True
            and payload.get("recoverable") is True
        )
        if self._lifecycle_targets(event) and not recoverable:
            self.lifecycle_blocked = True

    def _on_exit(self, event: Mapping[str, Any]) -> None:
        if not self._lifecycle_targets(event):
            return
        payload = event.get("payload")
        reason = payload.get("reason") if isinstance(payload, Mapping) else None
        if reason not in {"done", "succeeded", "success"}:
            self.lifecycle_blocked = True

    def _on_session_ended(self, event: Mapping[str, Any]) -> None:
        payload = event.get("payload")
        if isinstance(payload, Mapping) and payload.get("session_status") == "cancelled":
            self.lifecycle_blocked = True
        statuses = payload.get("results") if isinstance(payload, Mapping) else None
        if isinstance(statuses, Mapping) and self.task_id in statuses:
            if statuses[self.task_id] != "succeeded":
                self.lifecycle_blocked = True

    def _on_result(self, event: Mapping[str, Any]) -> None:
        if (
            event.get("task_id") != self.task_id
            or type(event.get("generation")) is not int
            or event.get("generation") != self.generation
            or event.get("request_id") != self.request_id
        ):
            return
        payload = event.get("payload")
        data: Mapping[str, Any] = payload if isinstance(payload, Mapping) else event
        if any(key in data and data[key] != event.get(key) for key in _RESULT_IDENTITY_FIELDS):
            self.blocked = True
            if self.terminal_status is None:
                self.terminal_status = "invalid"
            return
        signature, malformed = _result_replay_signature(data)
        if self.terminal_status is not None:
            is_duplicate = (
                not self.blocked
                and not malformed
                and self.terminal_signature is not None
                and signature == self.terminal_signature
            )
            if not is_duplicate:
                self.blocked = True
            return
        if malformed:
            self.blocked = True
            self.terminal_status = "invalid"
            self.terminal_signature = signature
            return
        self.terminal_status = cast(str, signature[0])
        self.terminal_signature = signature
        if signature[1] and signature[2] is False:
            self.blocked = True
        if signature[3]:
            self.expected_count = signature[4]
        if signature[5]:
            self.expected_bytes = signature[6]

    def process(self, event: Mapping[str, Any]) -> None:
        kind = event.get("kind")
        if kind == "response_chunk":
            self._on_response_chunk(event)
        elif kind in _LIFECYCLE_FAILURE_KINDS:
            self._on_lifecycle_failure(event, cast(str, kind))
        elif kind in {"merge_committed", "resolver_succeeded"}:
            if self._lifecycle_clear_targets(event):
                self.lifecycle_blocked = False
        elif kind == "exit":
            self._on_exit(event)
        elif kind == "session_ended":
            self._on_session_ended(event)
        elif kind == "result":
            self._on_result(event)

    def finalize(self) -> tuple[str, bool]:
        text = "".join(self.chunks[index][0] for index in range(self.expected_index))
        complete = (
            self.terminal_status == "succeeded" and not self.blocked and not self.lifecycle_blocked
        )
        if complete and self.chunks:
            complete = (
                self.final_index == self.expected_index - 1
                and self.expected_count is not None
                and self.expected_count == self.expected_index
                and self.expected_bytes is not None
                and self.expected_bytes == self.total_bytes
                and self.expected_bytes > 0
            )
        elif complete and (self.expected_count is not None or self.expected_bytes is not None):
            complete = self.expected_count == 0 and self.expected_bytes == self.total_bytes == 0
        return text, complete


def reconstruct_response(
    events: Iterable[Mapping[str, Any]],
    task_id: str,
    generation: int,
    request_id: str,
) -> tuple[str, bool]:
    """Rebuild the valid durable response prefix for one correlated run.

    Events are accepted only in zero-based contiguous order.  Exact duplicate
    chunks are harmless; conflicting duplicates, gaps, malformed matching
    chunks, and chunks after a terminal result stop assembly at the last valid
    prefix.  ``complete`` is true only when a correlated successful ``result``
    follows a contiguous final chunk sequence that was not later rejected by
    supervisor lifecycle events. Result metadata must match the durable
    sequence exactly, including its UTF-8 byte count.
    """
    if not isinstance(task_id, str) or not task_id:
        return "", False
    if type(generation) is not int or generation <= 0:
        return "", False
    if not isinstance(request_id, str) or not request_id:
        return "", False
    state = _ResponseReplayState(task_id=task_id, generation=generation, request_id=request_id)
    for event in events:
        if isinstance(event, Mapping):
            state.process(event)
    return state.finalize()


def ensure_response_state(state: Any) -> None:
    """Populate response fields for lightweight protocol-test state objects."""
    defaults = (
        ("response_chunks", dict),
        ("response_next_index", lambda: 0),
        ("response_bytes", lambda: 0),
        ("response_final_index", lambda: None),
        ("response_expected_count", lambda: None),
        ("response_expected_bytes", lambda: None),
        ("response_durable_chunks", dict),
        ("response_durable_next_index", lambda: 0),
        ("response_durable_bytes", lambda: 0),
        ("response_durable_final_index", lambda: None),
        ("response_flushed", lambda: False),
    )
    for attr, factory in defaults:
        if not hasattr(state, attr):
            setattr(state, attr, factory())


def claimed_identity_mismatch(msg: Mapping[str, Any], task_id: str, generation: int) -> str | None:
    """Return a claimed identity field that does not match this generation.

    Worker identity fields are optional for compatibility with older/custom
    workers. A non-null claim must still be exact; malformed generation values
    are claims too and fail closed.
    """
    claimed_task = msg.get("task_id")
    if claimed_task is not None and claimed_task != task_id:
        return "task_id"
    claimed_generation = msg.get("generation")
    if claimed_generation is not None and (
        isinstance(claimed_generation, bool)
        or not isinstance(claimed_generation, int)
        or claimed_generation != generation
    ):
        return "generation"
    return None


def terminal_action_for_event(value: Any) -> dict[str, Any] | None:
    """Project a worker terminal action into a small, bounded event payload."""
    if not isinstance(value, Mapping):
        return None
    if value.get("type") != "finish" or type(value.get("objective_met")) is not bool:
        return None
    summary = value.get("summary")
    if not isinstance(summary, str):
        summary = ""
    summary = bounded_result_string(summary) or ""
    summary_present = value.get("summary_present")
    if type(summary_present) is not bool:
        summary_present = bool(summary)
    return {
        "type": "finish",
        "objective_met": value["objective_met"],
        "summary_present": summary_present,
        "summary": summary,
    }


def invalid_tool_event_fields(msg: dict[str, Any]) -> list[str]:
    """Return worker tool_event fields whose values must not enter durable events.

    Only field names are reported; invalid values are never echoed back.
    """
    invalid: list[str] = []
    for field_name in _TOOL_EVENT_INT_FIELDS:
        if field_name in msg and not (type(msg[field_name]) is int and msg[field_name] >= 0):
            invalid.append(field_name)
    if "ok" in msg and type(msg["ok"]) is not bool:
        invalid.append("ok")
    for field_name in _TOOL_EVENT_DURATION_FIELDS:
        value = msg.get(field_name)
        if field_name in msg and not (
            type(value) in (int, float)
            and cast(int | float, value) >= 0
            and math.isfinite(cast(int | float, value))
        ):
            invalid.append(field_name)
    artifact_present = [field_name in msg for field_name in TOOL_OUTPUT_ARTIFACT_FIELDS]
    if any(artifact_present) and not all(artifact_present):
        invalid.extend(
            field_name
            for field_name, present in zip(
                TOOL_OUTPUT_ARTIFACT_FIELDS, artifact_present, strict=True
            )
            if not present
        )
    if "output_ref" in msg and (
        not isinstance(msg["output_ref"], str)
        or _TOOL_OUTPUT_REF_RE.fullmatch(msg["output_ref"]) is None
    ):
        invalid.append("output_ref")
    if "output_sha256" in msg and (
        not isinstance(msg["output_sha256"], str)
        or _TOOL_OUTPUT_SHA256_RE.fullmatch(msg["output_sha256"]) is None
    ):
        invalid.append("output_sha256")
    return sorted(set(invalid))


def invalid_tool_lifecycle_fields(msg: dict[str, Any]) -> list[str]:
    """Validate the bounded worker-to-supervisor lifecycle envelope."""
    expected = {
        "type",
        "task_id",
        "generation",
        "tool_id",
        "batch_id",
        "tool",
        "turn",
        "batch_index",
        "batch_size",
        "ok",
        "duration_ms",
    }
    invalid = sorted(set(msg) - expected)
    if not isinstance(msg.get("type"), str) or msg.get("type") not in TOOL_LIFECYCLE_KINDS:
        invalid.append("type")
    for field_name in ("task_id", "tool", "tool_id", "batch_id"):
        value = msg.get(field_name)
        if not isinstance(value, str) or not value:
            invalid.append(field_name)
    for field_name in ("tool_id", "batch_id"):
        value = msg.get(field_name)
        if not isinstance(value, str) or _TOOL_LIFECYCLE_TOOL_ID_RE.fullmatch(value) is None:
            invalid.append(field_name)
    for field_name in ("generation", "turn", "batch_index", "batch_size"):
        value = msg.get(field_name)
        if type(value) is not int or value < 0 or (field_name == "generation" and value <= 0):
            invalid.append(field_name)
    if type(msg.get("batch_size")) is int and msg["batch_size"] < 1:
        invalid.append("batch_size")
    if type(msg.get("batch_index")) is int and type(msg.get("batch_size")) is int:
        if msg["batch_index"] >= msg["batch_size"]:
            invalid.append("batch_index")
    if msg.get("type") == "tool_finished":
        if type(msg.get("ok")) is not bool:
            invalid.append("ok")
        duration = msg.get("duration_ms")
        if (
            type(duration) not in (int, float)
            or not math.isfinite(cast(int | float, duration))
            or cast(int | float, duration) < 0
        ):
            invalid.append("duration_ms")
    elif "ok" in msg or "duration_ms" in msg:
        invalid.extend(field_name for field_name in ("ok", "duration_ms") if field_name in msg)
    return sorted(set(invalid))


def invalid_tool_output_delta_fields(msg: dict[str, Any]) -> list[str]:
    """Validate the bounded, non-terminal process-output wire message."""
    allowed = {
        "type",
        "task_id",
        "generation",
        "tool",
        "turn",
        "stream",
        "delta",
        "monotonic_ms",
    }
    invalid = sorted(set(msg) - allowed)
    for field_name in ("turn", "monotonic_ms"):
        value = msg.get(field_name)
        if field_name in msg and not (type(value) is int and value >= 0):
            invalid.append(field_name)
    tool = msg.get("tool")
    if not isinstance(tool, str) or not tool:
        invalid.append("tool")
    if msg.get("stream") not in _TOOL_OUTPUT_STREAMS:
        invalid.append("stream")
    delta = msg.get("delta")
    if (
        not isinstance(delta, str)
        or not delta
        or len(delta.encode("utf-8", errors="replace")) > TOOL_OUTPUT_DELTA_MAX_BYTES
    ):
        invalid.append("delta")
    return sorted(set(invalid))


def valid_usage_count(value: Any) -> bool:
    """Return whether a provider token count is finite and non-negative."""
    if isinstance(value, bool):
        return False
    if isinstance(value, int):
        return value >= 0
    return isinstance(value, float) and math.isfinite(value) and value >= 0


def _invalid_usage_scalars(msg: Mapping[str, Any]) -> list[str]:
    invalid: list[str] = []
    for field_name in _USAGE_EVENT_INT_FIELDS:
        if field_name in msg and not (type(msg[field_name]) is int and msg[field_name] >= 0):
            invalid.append(field_name)
    for field_name in _USAGE_EVENT_FLOAT_FIELDS:
        value = msg.get(field_name)
        if field_name in msg and not (
            type(value) in (int, float)
            and cast(int | float, value) >= 0
            and math.isfinite(cast(int | float, value))
        ):
            invalid.append(field_name)
    for field_name in _USAGE_EVENT_STR_FIELDS:
        if field_name in msg and not (type(msg[field_name]) is str and msg[field_name]):
            invalid.append(field_name)
    if "fork_of" in msg and not (type(msg["fork_of"]) is str and msg["fork_of"]):
        invalid.append("fork_of")
    if "call_kind" in msg and msg["call_kind"] not in {"agent", "summary"}:
        invalid.append("call_kind")
    if "provider_cache_hit" in msg and type(msg["provider_cache_hit"]) is not bool:
        invalid.append("provider_cache_hit")
    return invalid


def _invalid_usage_structured_fields(msg: Mapping[str, Any]) -> list[str]:
    invalid: list[str] = []
    sha256 = msg.get("situation_frame_sha256")
    if "situation_frame_sha256" in msg and not (
        type(sha256) is str and SHA256_HEX_RE.fullmatch(sha256)
    ):
        invalid.append("situation_frame_sha256")
    truncated = msg.get("situation_frame_truncated_sections")
    if "situation_frame_truncated_sections" in msg and (
        not isinstance(truncated, list)
        or len(truncated) > _MAX_TRUNCATED_SECTIONS
        or any(item not in _SITUATION_SECTIONS for item in truncated)
        or len(set(truncated)) != len(truncated)
    ):
        invalid.append("situation_frame_truncated_sections")
    quota_windows = msg.get("quota_windows")
    if "quota_windows" in msg and (
        not isinstance(quota_windows, list)
        or len(quota_windows) > 16
        or any(
            not isinstance(item, dict)
            or set(item) - _QUOTA_WINDOW_ALLOWED_FIELDS
            or not isinstance(item.get("provider"), str)
            or not isinstance(item.get("name"), str)
            for item in quota_windows
        )
    ):
        invalid.append("quota_windows")
    usage = msg.get("usage")
    if "usage" in msg and (
        not isinstance(usage, dict)
        or any(
            key not in _USAGE_EVENT_COUNT_FIELDS or not valid_usage_count(value)
            for key, value in usage.items()
        )
    ):
        invalid.append("usage")
    return invalid


def invalid_usage_event_fields(msg: dict[str, Any]) -> list[str]:
    """Return worker usage_event fields whose values must not enter durable events.

    Field names only; values are never echoed back. Unknown fields fail the
    whole event so a schema drift cannot smuggle data into the log. Known
    usage counts must be finite and non-negative; rejecting the whole event
    keeps invalid values out of the routing-debt ledger.
    """
    unknown = sorted(set(msg) - ({"type", "task_id", "generation"} | USAGE_EVENT_FORWARD_FIELDS))
    if unknown:
        return unknown
    return [*_invalid_usage_scalars(msg), *_invalid_usage_structured_fields(msg)]


def redacted_provider_metadata(value: Any) -> dict[str, Any] | None:
    """Keep only scalar provider provenance safe for event serialization.

    Invalid known usage counts are omitted at this untrusted result boundary;
    no negative or non-finite count is serialized.
    """
    if not isinstance(value, dict):
        return None
    provider = value.get("provider")
    model = value.get("model")
    latency = value.get("latency_s")
    if not isinstance(provider, str) or not isinstance(model, str):
        return None
    if isinstance(latency, bool) or not isinstance(latency, int | float):
        return None
    usage = value.get("usage")
    if not isinstance(usage, dict):
        usage = {}
    usage_counts = {
        key: count
        for key, count in usage.items()
        if key in _PROVIDER_METADATA_USAGE_FIELDS and valid_usage_count(count)
    }
    metadata = {
        "provider": provider,
        "model": model,
        "usage": usage_counts,
        "latency_s": max(0.0, float(latency)),
    }
    fell_back_from = value.get("fell_back_from")
    if isinstance(fell_back_from, str) and fell_back_from:
        metadata["fell_back_from"] = fell_back_from
    return metadata


def envelope_text(envelope: Mapping[str, Any] | None, key: str) -> str | None:
    """Return one non-empty, already-redacted worker envelope string."""
    value = envelope.get(key) if envelope is not None else None
    return value if isinstance(value, str) and value else None


def worker_failure_reason(
    envelope: Mapping[str, Any] | None,
    fallback: str | None,
    stderr_tail: str | None,
) -> str | None:
    """Prefer the worker's reason and retain the last redacted stderr line."""
    reason = envelope_text(envelope, "failure_reason") or fallback
    if not stderr_tail:
        return reason
    detail = f"stderr: {stderr_tail}"
    return f"{reason}; {detail}" if reason else detail


def sandbox_usage_reason(value: Any) -> str | None:
    """Return a worker usage reason that carries the sandbox outcome."""
    if not isinstance(value, str):
        return None
    return value if "sandbox_restricted" in value.casefold() else None


def finite_metric_score(value: Any) -> int | float | None:
    """Return a JSON-safe metric score, never a non-finite number."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float) and math.isfinite(value):
        return value
    return None


def bounded_metric_value(value: Any, depth: int = 0) -> tuple[Any, bool]:
    """Bound one JSON-like metric value without accepting NaN or infinity."""
    if isinstance(value, str):
        capped = cap_utf8(value, MAX_ENVELOPE_FIELD_CHARS)
        return capped, capped != value
    if value is None or isinstance(value, bool) or isinstance(value, int):
        return value, False
    if isinstance(value, float):
        return (value, False) if math.isfinite(value) else (None, True)
    if depth >= 3:
        return None, True
    if isinstance(value, list):
        bounded: list[Any] = []
        truncated = len(value) > MAX_ENVELOPE_ITEMS
        for item in value[:MAX_ENVELOPE_ITEMS]:
            safe, item_truncated = bounded_metric_value(item, depth + 1)
            bounded.append(safe)
            truncated = truncated or item_truncated
        return bounded, truncated
    if isinstance(value, dict):
        bounded_dict: dict[str, Any] = {}
        truncated = len(value) > MAX_ENVELOPE_ITEMS
        for raw_key in sorted(value, key=lambda key: str(key))[:MAX_ENVELOPE_ITEMS]:
            if not isinstance(raw_key, str):
                truncated = True
                continue
            key = cap_utf8(raw_key, MAX_ENVELOPE_FIELD_CHARS)
            safe, item_truncated = bounded_metric_value(value[raw_key], depth + 1)
            bounded_dict[key] = safe
            truncated = truncated or item_truncated or key != raw_key
        return bounded_dict, truncated
    return None, True


def _encoded_json_size(payload: Mapping[str, Any]) -> int | None:
    try:
        return len(
            json.dumps(
                payload,
                sort_keys=True,
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        )
    except (TypeError, ValueError, UnicodeEncodeError):
        return None


def bounded_metric_breakdown(value: Any) -> dict[str, Any]:
    """Deterministically cap metric breakdowns to the envelope field budget.

    ``metric_breakdown`` is part of the fixed nine-key envelope, so the
    truncation marker lives inside the mapping instead of adding a tenth key.
    Entries are considered in lexical key order and the marker is retained
    whenever any entry or value was dropped.
    """
    if not isinstance(value, dict):
        return {}
    bounded: dict[str, Any] = {}
    truncated = False
    for raw_key in sorted(value, key=lambda key: str(key)):
        if len(bounded) >= MAX_ENVELOPE_ITEMS - 1:
            truncated = True
            break
        if not isinstance(raw_key, str):
            truncated = True
            continue
        key = cap_utf8(raw_key, MAX_ENVELOPE_FIELD_CHARS)
        safe, item_truncated = bounded_metric_value(value[raw_key])
        candidate = {**bounded, key: safe}
        encoded_size = _encoded_json_size({**candidate, "_truncated": True})
        if encoded_size is None or encoded_size > MAX_ENVELOPE_FIELD_CHARS:
            truncated = True
            continue
        bounded = candidate
        truncated = truncated or item_truncated or key != raw_key
    if not truncated:
        return bounded
    bounded["_truncated"] = True
    while len(bounded) > 1:
        encoded_size = _encoded_json_size(bounded)
        if encoded_size is not None and encoded_size <= MAX_ENVELOPE_FIELD_CHARS:
            break
        removable = next((key for key in reversed(list(bounded)) if key != "_truncated"), None)
        if removable is None:
            break
        del bounded[removable]
    return bounded if len(bounded) > 1 else {"_truncated": True}


def bounded_strict_envelope(envelope: Mapping[str, Any]) -> dict[str, Any]:
    """Produce the bounded, exact nine-key parent-result envelope."""
    raw_diff = envelope.get("unified_diff", envelope.get("diff", ""))
    diff = raw_diff if isinstance(raw_diff, str) else ""
    bounded_diff = cap_utf8(diff, MAX_ENVELOPE_FIELD_CHARS)
    raw_summary = envelope.get("summary", "")
    summary = raw_summary if isinstance(raw_summary, str) else ""
    raw_status = envelope.get("status", "failed")
    status = raw_status if isinstance(raw_status, str) else "failed"

    def bounded_strings(value: Any) -> list[str]:
        if not isinstance(value, list):
            return []
        return [
            cap_utf8(item, MAX_ENVELOPE_FIELD_CHARS)
            for item in value[:MAX_ENVELOPE_ITEMS]
            if isinstance(item, str)
        ]

    parent_task_id = envelope.get("parent_task_id")
    if not (parent_task_id is None or isinstance(parent_task_id, str)):
        parent_task_id = None
    return {
        "parent_task_id": parent_task_id,
        "unified_diff": bounded_diff,
        "diff_truncated": bool(envelope.get("diff_truncated", False)) or bounded_diff != diff,
        "summary": cap_utf8(summary, MAX_ENVELOPE_FIELD_CHARS),
        "metric_score": finite_metric_score(envelope.get("metric_score")),
        "metric_breakdown": bounded_metric_breakdown(envelope.get("metric_breakdown")),
        "commits": bounded_strings(envelope.get("commits")),
        "files_changed": bounded_strings(envelope.get("files_changed")),
        "status": cap_utf8(status, MAX_ENVELOPE_FIELD_CHARS),
    }


def bounded_resume_envelope(envelope: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize one child-result envelope to the strict parent-envelope caps."""
    return bounded_strict_envelope(envelope)


def success_invariant_violation(
    spec: Mapping[str, Any], envelope: Mapping[str, Any], actual_head: str
) -> bool:
    """Return whether a successful envelope disagrees with its worktree."""
    requires_commit = envelope.get("requires_commit", False)
    if type(requires_commit) is not bool:
        return True
    commits = envelope.get("commits", [])
    files_changed = envelope.get("files_changed", [])
    unified_diff = envelope.get("diff", envelope.get("unified_diff", ""))
    if (
        not isinstance(commits, list)
        or not all(isinstance(commit, str) for commit in commits)
        or not isinstance(files_changed, list)
        or not all(isinstance(path, str) for path in files_changed)
        or not isinstance(unified_diff, str)
    ):
        return True
    base_head = spec.get("base_commit")
    if actual_head != base_head:
        return not commits or commits[-1] != actual_head
    return bool(commits) or bool(files_changed) or unified_diff != "" or requires_commit


def _record_tool_lifecycle_event(
    lifecycle: dict[str, dict[str, Any]],
    kind: str,
    seq: int,
    payload: Mapping[str, Any],
) -> bool:
    """Apply one tool lifecycle row; return False if malformed or duplicate."""
    tool_id = payload.get("tool_id")
    turn = payload.get("turn")
    if (
        not isinstance(tool_id, str)
        or _TOOL_LIFECYCLE_TOOL_ID_RE.fullmatch(tool_id) is None
        or type(turn) is not int
        or turn < 0
    ):
        return False
    state = lifecycle.get(tool_id)
    if kind == "tool_started":
        if state is not None:
            return False
        lifecycle[tool_id] = {"turn": turn, "started_seq": seq, "finished_seq": None}
        return True
    if state is None or state["finished_seq"] is not None:
        return False
    state["finished_seq"] = seq
    state["finished_turn"] = turn
    return True


def tool_lifecycle_recovery_reason(
    events: Sequence[Mapping[str, Any]], task_id: str
) -> str | None:
    """Return a fail-closed reason for an effectful lifecycle past a checkpoint.

    A finished operation is replay-safe only when a later durable turn
    checkpoint covers its turn.  Any malformed, duplicate, unfinished, or
    checkpoint-less lifecycle is ambiguous and blocks automatic recovery.
    """
    lifecycle: dict[str, dict[str, Any]] = {}
    checkpoints: list[tuple[int, int]] = []
    for event in events:
        if event.get("task_id") != task_id:
            continue
        kind = event.get("kind")
        seq = event.get("seq")
        payload = event.get("payload")
        if type(seq) is not int or seq <= 0 or not isinstance(payload, Mapping):
            if kind in TOOL_LIFECYCLE_KINDS:
                return "ambiguous_effectful_tool_lifecycle"
            continue
        if kind == "checkpoint":
            turn = payload.get("turn")
            if type(turn) is int and turn >= 0:
                checkpoints.append((seq, turn))
        elif kind in TOOL_LIFECYCLE_KINDS:
            if not _record_tool_lifecycle_event(lifecycle, cast(str, kind), seq, payload):
                return "ambiguous_effectful_tool_lifecycle"
    for state in lifecycle.values():
        finished_seq = state["finished_seq"]
        if finished_seq is None:
            return "ambiguous_effectful_tool_lifecycle"
        turn = state.get("finished_turn", state["turn"])
        if not any(
            seq > finished_seq and checkpoint_turn >= turn for seq, checkpoint_turn in checkpoints
        ):
            return "ambiguous_effectful_tool_lifecycle"
    return None
