"""Worker configuration, wire payload validation, provider routing, and fenced git.

Lower-layer module owned by :mod:`cambium.worker` with zero upward imports.
"""

from __future__ import annotations

import copy
import json
import math
import os
import subprocess
import time
import zlib
from collections.abc import Mapping
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from enum import IntEnum, StrEnum
from pathlib import Path
from typing import Any, assert_never, cast

from cambium.auth import oauth_env_suffix, scrub_environment
from cambium.branch_state import Usage
from cambium.checkpoints import (
    MAX_ENVELOPE_ITEMS,
    MAX_RESPONSE_TOTAL_BYTES,
    SHA256_HEX_RE,
    ContextForkError,
    budget_window_descriptor,
    provider_boundary_supports_cache_identity,
    validate_checkpoint_ref_shape,
    validate_provider_boundary,
    validate_turn_checkpoint_ref_shape,
)
from cambium.context_policy import CastPolicy
from cambium.diffundo import (
    AllProvidersFailed,
    CredentialSource,
    Diffundo,
    ProviderConfig,
    ProviderTier,
)
from cambium.fencing import read_generation, validate_worker_generation
from cambium.prompts import validate_policy
from cambium.provider_config import AuthMode, Protocol, load_providers

PROTO = 1
HEARTBEAT_INTERVAL_S = 1.0
PHASE_HEARTBEAT_INTERVAL_S = 1.0
TOOL_OUTPUT_DELTA_INTERVAL_S = 0.1
INIT_TIMEOUT_S = 30.0
IDLE_TIMEOUT_S = 300.0
# Consecutive non-novel actions (valid plans, tool calls, and
# invalid/unparseable actions) before the agent loop fails fast.
# Invalid provider output is a separate bound from content-based stall
# detection: changing malformed text must not reset this counter.
MAX_CONSECUTIVE_INVALID_ACTIONS = 3
# Do not defer indefinitely after invalid summaries or transient provider failures.
MAX_CONSECUTIVE_COMPACTION_DEFERRALS = 2
# A provider-boundary lookup may fall back to the unknown boundary, but never
# indefinitely within one provider turn.
MAX_CONSECUTIVE_PROVIDER_BOUNDARY_DEGRADATIONS = 3
DEFAULT_PROGRESS_WINDOW = 3
MAX_DIFF_BYTES = 64 * 1024  # 64 KiB bounded upward diff envelope.
DEFAULT_MAX_TURNS = 2000
DEFAULT_MAX_TOKENS = 10_000_000
DEFAULT_MAX_WALL_S = 18_000.0
WALL_STOP_GRACE_S = 120.0
MAX_ACTION_CONTENT_BYTES = 16 * 1024
MAX_CMD_BYTES = 512
MAX_TRANSCRIPT_CHARS = 120_000
TRANSCRIPT_KEEP_TURNS = 6
MAX_ENVELOPE_FIELD_CHARS = 2_000
# User-facing completion text can use the full existing result-envelope field.
MAX_SUMMARY_CHARS = MAX_ENVELOPE_FIELD_CHARS
# Supervisor-authored correction appended to a resumed parent's context when
# every child of one delegate batch was rejected before spawn. Bounded so a
# pathological reject-retry loop cannot bloat the parent context.
MAX_REJECTION_FEEDBACK_CHARS = 1_200


class TaskStatus(StrEnum):
    """Terminal task outcome reported in the result envelope ``status`` field."""

    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"
    SUSPENDED = "suspended"


class WorkerExitCode(IntEnum):
    """Worker process exit codes for the result envelope and ``exit_message``.

    The worker reports ``status`` as the domain verdict; ``exit_code`` is the
    numeric encoding the supervisor reads off the wire. ``SUCCEEDED`` is 0 and
    ``FAILED`` is 1; ``CANCELLED`` is 4 and ``SUSPENDED`` is 3 (distinct
    non-success codes so the supervisor never misreads a suspended or
    cancelled task as a plain failure).
    """

    SUCCEEDED = 0
    FAILED = 1
    SUSPENDED = 3
    CANCELLED = 4


_EXIT_CODE_BY_STATUS: Mapping[str, int] = {
    TaskStatus.SUCCEEDED.value: WorkerExitCode.SUCCEEDED,
    TaskStatus.FAILED.value: WorkerExitCode.FAILED,
    TaskStatus.SUSPENDED.value: WorkerExitCode.SUSPENDED,
    TaskStatus.CANCELLED.value: WorkerExitCode.CANCELLED,
}


def exit_code_for(status: str) -> int:
    """Resolve one envelope status to its numeric exit code (fail-closed)."""
    code = _EXIT_CODE_BY_STATUS.get(status)
    return code if code is not None else WorkerExitCode.FAILED


class GenerationFenceError(RuntimeError):
    """The worker no longer owns the persisted worktree generation."""


class ParentEnvelopeError(ValueError):
    """The parent envelope failed strict schema validation on the worker side."""


class ChildProposalError(ValueError):
    """A declared child proposal set failed schema validation."""


_MISSING = object()

_FORK_DESCRIPTOR_KEYS = frozenset(
    {
        "checkpoint_ref",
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
    }
)
_RESUME_KEYS = frozenset(
    {
        "checkpoint_ref",
        "epoch",
        "child_ids",
        "child_usage",
        "child_results",
        "child_results_truncated",
        "workspace_changed",
        "rejection_feedback",
    }
)
_ENVELOPE_TEXT_KEYS = ("unified_diff", "summary", "status")
_ENVELOPE_LIST_KEYS = ("files_changed", "commits")
_ENVELOPE_KEYS = frozenset(
    _ENVELOPE_TEXT_KEYS
    + _ENVELOPE_LIST_KEYS
    + ("parent_task_id", "diff_truncated", "metric_score", "metric_breakdown")
)
_DIFFUNDO_OPTIONS = frozenset(
    {
        "call_budget_s",
        "pause_timeout_s",
        "breaker_window_size",
        "breaker_failure_threshold",
        "open_backoff_base",
        "retry_base_delay_s",
        "strict_pin",
        "summary_call_budget_s",
    }
)
_ROUTING_REQUIREMENT_KEYS = frozenset(
    {
        "quality",
        "min_context_window",
        "needs_native_tools",
        "needs_python_tool",
        "allow_paid",
        "allow_free",
    }
)


def _validate_exact_keys(
    value: dict[str, Any],
    expected: frozenset[str],
    label: str,
    exc_type: type[Exception],
) -> None:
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


def resume_checkpoint_kind(checkpoint_ref: str) -> str:
    """Return whether a resume reference names an epoch or turn checkpoint."""
    try:
        validate_checkpoint_ref_shape(checkpoint_ref)
    except ContextForkError:
        validate_turn_checkpoint_ref_shape(checkpoint_ref)
        return "turn"
    return "epoch"


def bounded_text(text: str, limit: int) -> str:
    raw = text.encode("utf-8")
    if len(raw) <= limit:
        return text
    return raw[:limit].decode("utf-8", errors="ignore") + "\n... [truncated]"


def bounded_user_text(text: str, limit: int) -> str:
    clean = text.strip()
    raw = clean.encode("utf-8")
    if len(raw) <= limit:
        return clean
    clipped = raw[: limit - 3].decode("utf-8", errors="ignore").rstrip()
    boundary = max(clipped.rfind("\n"), clipped.rfind(". "))
    if boundary >= max(80, len(clipped) // 2):
        clipped = clipped[: boundary + 1].rstrip()
    return clipped + "…"


def user_summary(text: str) -> str:
    """Return the compact result/envelope summary derived from a final response."""
    return bounded_user_text(text, MAX_SUMMARY_CHARS)


def user_response(text: str) -> str:
    """Return the full operator-facing finish response at the action boundary."""
    if not isinstance(text, str):
        raise TypeError("finish summary must be a string")
    clean = text.strip()
    if len(clean.encode("utf-8")) > MAX_RESPONSE_TOTAL_BYTES:
        raise ValueError(
            f"finish summary exceeds the resource limit ({MAX_RESPONSE_TOTAL_BYTES} bytes)"
        )
    return clean


def env_float(name: str, default: float) -> float:
    value = os.environ.get(name)
    if value is None:
        return default
    try:
        parsed = float(value)
    except ValueError:
        raise ValueError(f"invalid {name}: expected a finite number") from None
    if not math.isfinite(parsed):
        raise ValueError(f"invalid {name}: expected a finite number")
    return parsed


def validate_context_fork(value: Any) -> dict[str, Any] | None:
    """Strictly validate the init ``context_fork`` descriptor, or return None.

    Exactly the context-fork key set is accepted; any unknown key or malformed
    value is fatal (mirrors ``validate_parent_envelope`` posture). A child
    that receives an invalid descriptor must never guess at a prefix.
    """
    if value is None:
        return None
    if not isinstance(value, dict):
        raise ContextForkError("context_fork must be an object")
    _validate_exact_keys(value, _FORK_DESCRIPTOR_KEYS, "context_fork", ContextForkError)
    checkpoint_ref = value.get("checkpoint_ref")
    if not isinstance(checkpoint_ref, str) or not checkpoint_ref:
        raise ContextForkError("context_fork 'checkpoint_ref' must be a non-empty string")
    validate_checkpoint_ref_shape(checkpoint_ref)
    provider = value.get("provider")
    if provider is not None and not (isinstance(provider, str) and provider):
        raise ContextForkError("context_fork 'provider' must be a string or null")
    model = value.get("model")
    if not isinstance(model, str) or not model:
        raise ContextForkError("context_fork 'model' must be a non-empty string")
    cache_identity = value.get("cache_identity")
    if not isinstance(cache_identity, str):
        raise ContextForkError("context_fork 'cache_identity' must be a string")
    for key in (
        "system_sha256",
        "tools_sha256",
        "prefix_sha256",
        "suffix_sha256",
        "full_sha256",
    ):
        digest = value.get(key)
        if not isinstance(digest, str) or SHA256_HEX_RE.match(digest) is None:
            raise ContextForkError(f"context_fork {key!r} must be a sha256 hex digest")
    prefix_bytes = value.get("prefix_bytes")
    if isinstance(prefix_bytes, bool) or not isinstance(prefix_bytes, int) or prefix_bytes < 0:
        raise ContextForkError("context_fork 'prefix_bytes' must be a non-negative integer")
    boundary = validate_provider_boundary(value.get("provider_boundary"))
    if not cache_identity and provider_boundary_supports_cache_identity(boundary):
        raise ContextForkError("context_fork 'cache_identity' is required for this provider")
    return {
        "checkpoint_ref": checkpoint_ref,
        "provider": provider,
        "model": model,
        "cache_identity": cache_identity,
        "system_sha256": value["system_sha256"],
        "tools_sha256": value["tools_sha256"],
        "prefix_sha256": value["prefix_sha256"],
        "suffix_sha256": value["suffix_sha256"],
        "full_sha256": value["full_sha256"],
        "prefix_bytes": prefix_bytes,
        "provider_boundary": boundary,
    }


def validate_summary_trunk_ref(value: Any) -> str | None:
    """Validate a cold-provider semantic summary checkpoint reference."""
    if value is None:
        return None
    if not isinstance(value, str) or not value:
        raise ContextForkError("summary_trunk_ref must be a non-empty string")
    validate_checkpoint_ref_shape(value)
    return value


def validate_required_context_mode(value: Any, source: str) -> str | None:
    """Validate the supervisor's resolved context requirement, if present."""
    if value is None:
        return None
    if not isinstance(value, str) or value not in {"trunk", "semantic", "fresh"}:
        raise ContextForkError(
            f"{source} required_context_mode must be trunk, semantic, fresh, or null"
        )
    return value


def _validate_resume_child_results(child_results: Any) -> list[dict[str, Any]]:
    if not isinstance(child_results, list):
        raise ContextForkError("resume 'child_results' must be a list")
    if len(child_results) > MAX_ENVELOPE_ITEMS:
        raise ContextForkError("resume 'child_results' exceeds the item cap")
    validated_results: list[dict[str, Any]] = []
    for index, result in enumerate(child_results):
        try:
            validated = validate_parent_envelope(result)
        except ParentEnvelopeError as exc:
            raise ContextForkError(
                f"resume 'child_results[{index}]' is not a strict envelope: {exc}"
            ) from exc
        if validated is None:
            raise ContextForkError(f"resume 'child_results[{index}]' must be a strict envelope")
        validated_results.append(validated)
    return validated_results


def _validate_resume_child_ids(child_ids: Any, result_count: int) -> list[str]:
    if not isinstance(child_ids, list):
        raise ContextForkError("resume 'child_ids' must be a list")
    if len(child_ids) > MAX_ENVELOPE_ITEMS:
        raise ContextForkError("resume 'child_ids' exceeds the item cap")
    for index, child_id in enumerate(child_ids):
        if not isinstance(child_id, str) or not child_id:
            raise ContextForkError(f"resume 'child_ids[{index}]' must be a non-empty string")
    if len(child_ids) < result_count:
        raise ContextForkError("resume 'child_ids' must cover every child result")
    if len(set(child_ids)) != len(child_ids):
        raise ContextForkError("resume 'child_ids' must be unique")
    return child_ids


def _validate_resume_child_usage(child_usage: Any, expected_len: int) -> list[Any]:
    if not isinstance(child_usage, list) or len(child_usage) != expected_len:
        raise ContextForkError("resume 'child_usage' must parallel child_ids")
    for snapshot in child_usage:
        if snapshot is None:
            continue
        try:
            if not isinstance(snapshot, dict) or len(json.dumps(snapshot).encode("utf-8")) > 2048:
                raise ValueError("usage snapshot exceeds byte cap or is not an object")
            Usage.from_dict(snapshot)
        except (ValueError, TypeError, OverflowError) as exc:
            raise ContextForkError(f"invalid resume child usage: {exc}") from exc
    return child_usage


def validate_resume(value: Any) -> dict[str, Any] | None:
    """Strictly validate the run_task ``resume`` payload, or return None.

    Exactly the internal supervisor key set is accepted. Each child envelope is validated
    as a strict parent envelope and the list is bounded by
    ``MAX_ENVELOPE_ITEMS``; anything else is a supervisor/corruption defect
    and fails closed.
    """
    if value is None:
        return None
    if not isinstance(value, dict):
        raise ContextForkError("resume must be an object")
    _validate_exact_keys(value, _RESUME_KEYS, "resume", ContextForkError)
    checkpoint_ref = value.get("checkpoint_ref")
    if not isinstance(checkpoint_ref, str) or not checkpoint_ref:
        raise ContextForkError("resume 'checkpoint_ref' must be a non-empty string")
    resume_checkpoint_kind(checkpoint_ref)
    epoch = value.get("epoch")
    if isinstance(epoch, bool) or not isinstance(epoch, int) or epoch <= 0:
        raise ContextForkError("resume 'epoch' must be a positive integer")
    validated_results = _validate_resume_child_results(value.get("child_results"))
    child_ids = _validate_resume_child_ids(value.get("child_ids"), len(validated_results))
    child_usage = _validate_resume_child_usage(value.get("child_usage"), len(child_ids))
    truncated = value.get("child_results_truncated")
    if type(truncated) is not bool:
        raise ContextForkError("resume 'child_results_truncated' must be a boolean")
    workspace_changed = value.get("workspace_changed")
    if type(workspace_changed) is not bool:
        raise ContextForkError("resume 'workspace_changed' must be a boolean")
    feedback = value.get("rejection_feedback")
    if feedback is not None and (
        not isinstance(feedback, str)
        or not feedback
        or len(feedback) > MAX_REJECTION_FEEDBACK_CHARS
    ):
        raise ContextForkError(
            "resume 'rejection_feedback' must be None or a non-empty string "
            f"of at most {MAX_REJECTION_FEEDBACK_CHARS} characters"
        )
    return {
        "checkpoint_ref": checkpoint_ref,
        "epoch": epoch,
        "child_ids": child_ids,
        "child_usage": child_usage,
        "child_results": validated_results,
        "child_results_truncated": truncated,
        "workspace_changed": workspace_changed,
        "rejection_feedback": feedback,
    }


def validate_finite_json(value: Any, location: str, *, depth: int = 0) -> None:
    """Validate bounded JSON data without accepting NaN, infinity, or bool ints."""
    if depth > 8:
        raise ParentEnvelopeError(f"{location} is nested too deeply")
    if value is None or type(value) is bool or type(value) is str or type(value) is int:
        return
    if type(value) is float:
        if not math.isfinite(value):
            raise ParentEnvelopeError(f"{location} must be finite")
        return
    if type(value) is list:
        if len(value) > MAX_ENVELOPE_ITEMS:
            raise ParentEnvelopeError(f"{location} exceeds the item cap")
        for index, item in enumerate(value):
            validate_finite_json(item, f"{location}[{index}]", depth=depth + 1)
        return
    if type(value) is dict:
        if len(value) > MAX_ENVELOPE_ITEMS:
            raise ParentEnvelopeError(f"{location} exceeds the item cap")
        for key, item in value.items():
            if type(key) is not str:
                raise ParentEnvelopeError(f"{location} keys must be strings")
            validate_finite_json(item, f"{location}.{key}", depth=depth + 1)
        return
    raise ParentEnvelopeError(f"{location} contains an unsupported JSON value")


def _validate_envelope_text_fields(value: dict[str, Any]) -> dict[str, str]:
    result: dict[str, str] = {}
    for key in _ENVELOPE_TEXT_KEYS:
        field = value.get(key, _MISSING)
        if field is _MISSING:
            raise ParentEnvelopeError(f"parent_envelope missing required key {key!r}")
        if type(field) is not str:
            raise ParentEnvelopeError(
                f"parent_envelope {key!r} must be a string, got {type(field).__name__}"
            )
        if len(field.encode("utf-8")) > MAX_ENVELOPE_FIELD_CHARS:
            raise ParentEnvelopeError(f"parent_envelope {key!r} exceeds the field cap")
        result[key] = field
    return result


def _validate_envelope_list_fields(value: dict[str, Any]) -> dict[str, list[str]]:
    result: dict[str, list[str]] = {}
    for key in _ENVELOPE_LIST_KEYS:
        field = value.get(key, _MISSING)
        if field is _MISSING:
            raise ParentEnvelopeError(f"parent_envelope missing required key {key!r}")
        if not isinstance(field, list):
            raise ParentEnvelopeError(
                f"parent_envelope {key!r} must be a list, got {type(field).__name__}"
            )
        if len(field) > MAX_ENVELOPE_ITEMS:
            raise ParentEnvelopeError(f"parent_envelope {key!r} exceeds the item cap")
        for item in field:
            if type(item) is not str:
                raise ParentEnvelopeError(f"parent_envelope {key!r} must contain only strings")
            if len(item.encode("utf-8")) > MAX_ENVELOPE_FIELD_CHARS:
                raise ParentEnvelopeError(f"parent_envelope {key!r} item exceeds the field cap")
        result[key] = list(field)
    return result


def _validate_metric_breakdown(metric_breakdown: Any) -> dict[str, Any]:
    if type(metric_breakdown) is not dict:
        raise ParentEnvelopeError("parent_envelope 'metric_breakdown' must be an object")
    validate_finite_json(metric_breakdown, "parent_envelope.metric_breakdown")
    try:
        encoded_breakdown = json.dumps(
            metric_breakdown, sort_keys=True, allow_nan=False, separators=(",", ":")
        ).encode("utf-8")
    except (TypeError, ValueError, UnicodeEncodeError) as exc:
        raise ParentEnvelopeError(
            "parent_envelope 'metric_breakdown' must contain JSON values"
        ) from exc
    if len(encoded_breakdown) > MAX_ENVELOPE_FIELD_CHARS:
        raise ParentEnvelopeError("parent_envelope 'metric_breakdown' exceeds the field cap")
    return copy.deepcopy(metric_breakdown)


def validate_parent_envelope(value: Any) -> dict[str, Any] | None:
    """Validate a strict-key parent envelope, or return None for no parent.

    The supervisor sends the strict ``_ENVELOPE_KEYS`` set with exact types
    and fields bounded to ``MAX_ENVELOPE_FIELD_CHARS`` / ``MAX_ENVELOPE_ITEMS``.
    A ``None`` or absent value means the task has no parent (valid). A present
    dict must match the schema exactly: every expected key present with the
    declared type, list items all strings, no unknown keys, and no overlong
    field. Any deviation is a supervisor/corruption defect and raises
    :class:`ParentEnvelopeError` rather than being silently trimmed.
    """
    if value is None:
        return None
    if not isinstance(value, dict):
        raise ParentEnvelopeError(f"parent_envelope must be an object, got {type(value).__name__}")
    _validate_exact_keys(value, _ENVELOPE_KEYS, "parent_envelope", ParentEnvelopeError)
    parent_task_id = value.get("parent_task_id", _MISSING)
    if parent_task_id is _MISSING or not (
        parent_task_id is None or (type(parent_task_id) is str and bool(parent_task_id))
    ):
        raise ParentEnvelopeError("parent_envelope 'parent_task_id' must be a string or null")
    diff_truncated = value.get("diff_truncated", _MISSING)
    if type(diff_truncated) is not bool:
        raise ParentEnvelopeError("parent_envelope 'diff_truncated' must be a boolean")
    metric_score = value.get("metric_score", _MISSING)
    if metric_score is _MISSING or not (
        metric_score is None
        or (
            type(metric_score) in (int, float)
            and not isinstance(metric_score, bool)
            and (type(metric_score) is int or math.isfinite(metric_score))
        )
    ):
        raise ParentEnvelopeError("parent_envelope 'metric_score' must be a number or null")
    validated: dict[str, Any] = {
        "parent_task_id": parent_task_id,
        **_validate_envelope_text_fields(value),
        **_validate_envelope_list_fields(value),
        "diff_truncated": diff_truncated,
        "metric_score": metric_score,
        "metric_breakdown": _validate_metric_breakdown(value.get("metric_breakdown", _MISSING)),
    }
    if not any(validated.values()):
        return None
    return validated


def git(*args: str, cwd: str | Path | None = None) -> tuple[int, str, str]:
    proc = subprocess.run(
        ["git", "-c", "core.hooksPath=/dev/null", *args],
        cwd=cwd,
        capture_output=True,
        text=True,
        env=scrub_environment(),
    )
    return proc.returncode, proc.stdout.strip(), proc.stderr.strip()


def require_generation(worktree: Path, generation: int) -> None:
    if not validate_worker_generation(read_generation(worktree), generation):
        raise GenerationFenceError(
            f"generation mismatch for {worktree}: worker={generation}, "
            "persisted generation is different or missing"
        )


def fenced_git(
    worktree: Path,
    generation: int,
    *args: str,
    cwd: str | Path | None = None,
) -> tuple[int, str, str]:
    """Run mutating git while continuously enforcing the generation fence."""
    require_generation(worktree, generation)
    proc = subprocess.Popen(
        ["git", "-c", "core.hooksPath=/dev/null", *args],
        cwd=cwd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=scrub_environment(),
        start_new_session=True,
    )
    while proc.poll() is None:
        if validate_worker_generation(read_generation(worktree), generation):
            time.sleep(0.001)
            continue
        try:
            os.killpg(proc.pid, 9)
        except ProcessLookupError:
            pass
        proc.communicate()
        raise GenerationFenceError(
            f"generation mismatch for {worktree}: worker={generation}, "
            "persisted generation is different or missing"
        )
    stdout, stderr = proc.communicate()
    require_generation(worktree, generation)
    return proc.returncode, stdout.strip(), stderr.strip()


def cap_diff(diff: str) -> tuple[str, bool]:
    """Cap ``diff`` to ``MAX_DIFF_BYTES`` UTF-8 bytes, never splitting a
    codepoint; returns ``(diff, truncated)``."""
    raw = diff.encode("utf-8")
    if len(raw) <= MAX_DIFF_BYTES:
        return diff, False
    truncated = raw[:MAX_DIFF_BYTES].decode("utf-8", errors="ignore")
    return truncated + "\n... [diff truncated]", True


def provider_fanout_config(run: dict[str, Any]) -> dict[str, Any] | None:
    config = run.get("fanout_config")
    if not isinstance(config, dict) or not config:
        return None
    return config


def provider_env_keys(value: Any) -> tuple[str, ...]:
    if value is None:
        return ()
    if type(value) not in (list, tuple):
        raise ValueError("provider environment keys must be a list")
    if len(value) > MAX_ENVELOPE_ITEMS:
        raise ValueError("provider environment keys exceed the item cap")
    if not all(type(key) is str and key for key in value):
        raise ValueError("provider environment keys must contain non-empty strings")
    if len(set(value)) != len(value):
        raise ValueError("provider environment keys must be unique")
    return tuple(value)


def provider_path() -> Path:
    configured = os.environ.get("CAMBIUM_PROVIDERS")
    if not configured:
        raise RuntimeError("provider configuration is not set in CAMBIUM_PROVIDERS")
    path = Path(configured).expanduser()
    if not path.is_absolute():
        path = Path.cwd() / path
    return path.resolve()


def fanout_section(config: dict[str, Any]) -> dict[str, Any]:
    for key in ("diffundo", "router"):
        section = config.get(key)
        if isinstance(section, dict):
            return section
    return config


def fanout_value(config: dict[str, Any], section: dict[str, Any], key: str) -> Any:
    value = config.get(key)
    if value is not None:
        return value
    return section.get(key)


def fanout_budget_usd(config: dict[str, Any] | None) -> float | None:
    if not isinstance(config, dict):
        return None
    value = config.get("budget_usd")
    if isinstance(value, bool) or type(value) not in (int, float):
        return None
    numeric_value = cast(int | float, value)
    if not math.isfinite(float(numeric_value)) or numeric_value < 0:
        return None
    return float(numeric_value)


def task_requirements(
    source: Mapping[str, Any] | None,
    fanout_config: dict[str, Any] | None,
) -> dict[str, Any] | None:
    """Combine task requirements with the equivalent fanout declarations.

    Plan/task requirements are authoritative, while the nested/direct fanout
    form keeps direct worker callers compatible with the provider config shape.
    Every value is validated before it reaches Diffundo so malformed input
    fails closed at the worker boundary as well as at supervisor admission.
    """
    from cambium.routing import validate_requirements

    merged: dict[str, Any] = {}
    if isinstance(fanout_config, dict):
        section = fanout_section(fanout_config)
        nested = fanout_value(fanout_config, section, "requirements")
        if nested is not None:
            merged.update(validate_requirements(nested))
        for key in _ROUTING_REQUIREMENT_KEYS:
            value = fanout_value(fanout_config, section, key)
            if value is not None:
                merged[key] = value
    if source is not None and source.get("requirements") is not None:
        merged.update(validate_requirements(source["requirements"]))
    validated = validate_requirements(merged)
    return validated or None


def model_identity(
    providers: list[Any],
    tier: ProviderTier,
    model: str,
    *,
    assigned_provider: str | None,
) -> str:
    """Resolve the truthful model identity for the agent system prompt.

    ``assigned_provider`` (supervisor admission balancing) is authoritative;
    without one, the provider name is included only when exactly one configured
    provider serves the resolved tier+model, so the identity never invents a
    provider. The model name always comes from the resolved fanout config.
    """
    provider = assigned_provider
    if provider is None:
        serving = [
            candidate.name
            for candidate in providers
            if candidate.enabled and candidate.tier is tier and candidate.model == model
        ]
        if len(serving) == 1:
            provider = serving[0]
    if provider:
        return f"{provider}/{model}"
    return model


def _codex_credential_source(providers: list[Any]) -> CredentialSource | None:
    codex_providers = [
        provider
        for provider in providers
        if getattr(provider, "auth", None) is AuthMode.CODEX_CHATGPT
    ]
    if not codex_providers:
        return None
    # The supervisor injected CAMBIUM_OAUTH_ACCESS_/ACCOUNT_<SUFFIX> into
    # the worker env at spawn (access token ONLY — the refresh token never
    # leaves the supervisor). Diffundo carries one CredentialSource, so
    # more than one codex provider is unsupported until a per-provider
    # mapping exists: fail closed rather than silently share a credential.
    if len(codex_providers) > 1:
        raise ValueError(
            "multiple codex_chatgpt providers require per-provider "
            "credential sources (unsupported)"
        )
    codex = codex_providers[0]
    suffix = oauth_env_suffix(codex.name)
    access = os.environ.get(f"CAMBIUM_OAUTH_ACCESS_{suffix}")
    account = os.environ.get(f"CAMBIUM_OAUTH_ACCOUNT_{suffix}")
    if not access:
        raise ValueError(
            f"codex provider {codex.name!r}: CAMBIUM_OAUTH_ACCESS_{suffix} "
            "is not set in the worker environment"
        )
    return CredentialSource(access_token=access, account_id=account or None)


def _router_options(
    config: dict[str, Any],
    section: dict[str, Any],
    providers: list[Any],
    *,
    assigned_provider: str | None,
    debt: Mapping[str, Any] | None,
    task_id: str | None,
    requirements: Mapping[str, Any] | None,
) -> dict[str, Any]:
    options: dict[str, Any] = {}
    for key in _DIFFUNDO_OPTIONS:
        value = fanout_value(config, section, key)
        if value is not None:
            options[key] = value
    # Seed the per-subagent sticky primary from the task id: separate worker
    # processes (separate Diffundo instances, one task each) pick different
    # primary providers, spreading requests across providers at task
    # granularity while each task keeps its context on one provider (per-
    # provider prompt-prefix caching preserved).
    resolved_task_id = task_id
    if resolved_task_id is None:
        configured_task_id = config.get("task_id") if isinstance(config, dict) else None
        resolved_task_id = configured_task_id if isinstance(configured_task_id, str) else None
    if isinstance(resolved_task_id, str) and resolved_task_id:
        options.setdefault("rotation_seed", zlib.crc32(resolved_task_id.encode("utf-8")))
        options["task_id"] = resolved_task_id
    if assigned_provider is not None:
        if not any(provider.name == assigned_provider for provider in providers):
            raise ValueError(
                f"assigned_provider {assigned_provider!r} is not an authorized configured provider"
            )
        options["primary_provider"] = assigned_provider
    if debt:
        options["debt"] = debt
    credential_source = _codex_credential_source(providers)
    if credential_source is not None:
        options["credential_source"] = credential_source
    resolved_requirements = (
        task_requirements(None, config) if requirements is None else requirements
    )
    if resolved_requirements:
        options["requirements"] = dict(resolved_requirements)
    return options


def apply_fanout_reasoning_effort(
    providers: list[ProviderConfig],
    fanout_config: Mapping[str, Any] | None,
) -> list[ProviderConfig]:
    """Apply an explicit ``fanout_config`` reasoning_effort override across providers."""
    if not isinstance(fanout_config, Mapping):
        return providers
    mapping = dict(fanout_config)
    raw = fanout_value(mapping, fanout_section(mapping), "reasoning_effort")
    if raw is None:
        return providers
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError("fanout_config.reasoning_effort must be a non-empty string")
    effort = raw.strip()
    return [
        provider.with_reasoning_effort(protocol_reasoning_effort(provider.protocol, effort))
        for provider in providers
    ]


def protocol_reasoning_effort(protocol: Protocol, effort: str) -> str:
    """Map a fanout reasoning effort onto what ``protocol`` accepts.

    ``xhigh`` is Codex-specific; chat_completions endpoints reject it with
    HTTP 400, so those providers get ``high`` instead.
    """
    match protocol:
        case Protocol.CODEX_RESPONSES:
            return effort
        case Protocol.CHAT_COMPLETIONS:
            return "high" if effort.casefold() == "xhigh" else effort
        case _:
            assert_never(protocol)


def provider_router(
    config: dict[str, Any],
    *,
    assigned_provider: str | None = None,
    authorized_providers: tuple[str, ...] = (),
    authorized_providers_explicit: bool = False,
    debt: Mapping[str, Any] | None = None,
    task_id: str | None = None,
    requirements: Mapping[str, Any] | None = None,
) -> tuple[Diffundo, ProviderTier, str, str]:
    if (
        authorized_providers_explicit
        and authorized_providers is not None
        and not authorized_providers
    ):
        raise AllProvidersFailed([], ValueError("authorized_providers explicitly empty"))
    providers = load_providers(provider_path())
    if authorized_providers:
        authorized = frozenset(authorized_providers)
        providers = [provider for provider in providers if provider.name in authorized]
    providers = apply_fanout_reasoning_effort(providers, config)
    section = fanout_section(config)
    tier_value = fanout_value(config, section, "tier")
    model = fanout_value(config, section, "model")
    if not isinstance(tier_value, str) or not tier_value:
        raise ValueError("fanout_config requires a provider tier")
    if not isinstance(model, str) or not model:
        raise ValueError("fanout_config requires a provider model")
    try:
        tier = ProviderTier(tier_value)
    except ValueError as exc:
        raise ValueError(f"unsupported provider tier {tier_value!r}") from exc
    options = _router_options(
        config,
        section,
        providers,
        assigned_provider=assigned_provider,
        debt=debt,
        task_id=task_id,
        requirements=requirements,
    )
    return (
        Diffundo(providers, **options),
        tier,
        model,
        model_identity(providers, tier, model, assigned_provider=assigned_provider),
    )


def _positive_int(
    value: Any, name: str, default: int, *, allow_zero: bool = False
) -> int:
    if value is None:
        return default
    minimum = 0 if allow_zero else 1
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        qualifier = "non-negative" if allow_zero else "positive"
        raise ValueError(f"{name} must be a {qualifier} integer")
    return value


def _progress_window(values: Mapping[str, Any], source: str) -> int:
    """Parse the recent-action window used to recognize repeated evidence."""
    return _positive_int(
        values.get("progress_window"), f"{source} progress_window", DEFAULT_PROGRESS_WINDOW
    )


def _strict_bool(value: Any, name: str) -> bool:
    if value is None:
        return False
    if type(value) is not bool:
        raise ValueError(f"{name} must be a boolean")
    return value


def _positive_float(value: Any, name: str, default: float) -> float:
    if value is None:
        return default
    if (
        isinstance(value, bool)
        or type(value) not in (int, float)
        or not math.isfinite(float(value))
        or value <= 0
    ):
        raise ValueError(f"{name} must be a positive number")
    return float(value)


def _wall_deadline_pair(values: Mapping[str, Any], source: str) -> tuple[float, float] | None:
    """Validate the supervisor's paired Unix-epoch admission and hard deadlines."""
    admission_present = "wall_admission_deadline" in values
    hard_present = "wall_hard_deadline" in values
    if admission_present != hard_present:
        raise ValueError(f"{source} wall deadlines must be supplied together")
    if not admission_present:
        return None
    admission = _positive_float(
        values["wall_admission_deadline"],
        f"{source} wall_admission_deadline",
        0.0,
    )
    hard = _positive_float(values["wall_hard_deadline"], f"{source} wall_hard_deadline", 0.0)
    maximum_hard_deadline = admission + WALL_STOP_GRACE_S
    if hard < admission or (
        hard > maximum_hard_deadline
        and not math.isclose(hard, maximum_hard_deadline, rel_tol=0.0, abs_tol=1e-6)
    ):
        raise ValueError(
            f"{source} wall_hard_deadline must be between admission deadline and "
            f"admission deadline + {WALL_STOP_GRACE_S:g} seconds"
        )
    return admission, hard


def _rolling_compact_threshold(
    values: Mapping[str, Any],
    max_transcript_chars: int,
    source: str,
) -> int:
    """Parse the rolling-fold character threshold."""
    return _positive_int(
        values.get("rolling_compact_threshold_high"),
        f"{source} rolling_compact_threshold_high",
        max_transcript_chars,
    )


def _cast_policy(value: Any, source: str) -> CastPolicy:
    if value is None:
        return CastPolicy()
    if not isinstance(value, Mapping):
        raise ValueError(f"{source} cast_policy must be a mapping")
    try:
        return CastPolicy.from_mapping(value)
    except ValueError as exc:
        raise ValueError(f"{source} cast_policy: {exc}") from exc


@dataclass(frozen=True, slots=True)
class AgentConfig:
    """Immutable per-task agent configuration parsed from init (init is authoritative)."""

    task_id: str
    generation: int
    task: str
    worktree: Path | None
    base_commit: str | None
    fanout_config: dict[str, Any] | None
    max_turns: int
    max_tokens: int
    shell_permission: bool
    network_permission: bool
    heartbeat_interval_s: float
    max_wall_s: float
    checkpoint_root: Path | None
    wall_admission_deadline: float | None = None
    wall_hard_deadline: float | None = None
    fresh_budget_window: bool = False
    budget_window: dict[str, Any] | None = None
    cast_policy: CastPolicy = dataclass_field(default_factory=CastPolicy)
    requirements: dict[str, Any] | None = None
    requires_commit: bool = False
    max_transcript_chars: int = MAX_TRANSCRIPT_CHARS
    # Supervisor-level admission balancing (solution C): the provider this
    # task was assigned at admission; presets Diffundo's sticky primary.
    assigned_provider: str | None = None
    authorized_providers: tuple[str, ...] = ()
    authorized_providers_explicit: bool = False
    debt: Mapping[str, Any] | None = None
    provider_env_keys: tuple[str, ...] = ()
    # Dynamic child admission: the parent's strict-key envelope (summary,
    # files_changed, commits, ...) rendered as a bounded prompt block so a
    # child starts from the parent's outcome without inheriting its session.
    parent_envelope: dict[str, Any] | None = None
    # Cache-first context reuse (plan phase 1): ``context_reuse`` opts the
    # task into suspending at delegate boundaries; ``context_fork`` (init,
    # supervisor to child) carries the strict fork descriptor of the epoch a
    # compatible child reuses; ``resume`` (run_task) carries the checkpoint
    # ref and bounded child-result envelopes a suspended parent continues from.
    context_reuse: bool = True
    # Rolling compaction is the default context-reuse policy. Internal callers
    # can disable it explicitly. The character threshold defaults to the
    # transcript budget.
    rolling_compact: bool = True
    rolling_compact_threshold_high: int = 0
    # Supervisor-resolved context policy.  ``None`` preserves automatic
    # compatibility behavior; an explicit trunk/semantic mode is mandatory.
    required_context_mode: str | None = None
    context_fork: dict[str, Any] | None = None
    # Provider-neutral summary history used when an exact cache fork is illegal.
    summary_trunk_ref: str | None = None
    resume: dict[str, Any] | None = None
    # Stall detection is based on repeated/empty assistant output rather than
    # whether a turn happened to invoke a tool.  The window is the number of
    # recent action signatures retained for novelty checks.
    progress_window: int = 0
    prompt_policy: dict[str, str] | None = None

    def __post_init__(self) -> None:
        """Derive threshold defaults for direct in-process configurations."""
        if not isinstance(self.cast_policy, CastPolicy):
            raise ValueError("cast_policy must be a CastPolicy")
        if type(self.requires_commit) is not bool:
            raise ValueError("requires_commit must be a boolean")
        threshold_high = self.rolling_compact_threshold_high
        if threshold_high == 0:
            threshold_high = self.max_transcript_chars
        if threshold_high <= 0:
            raise ValueError("invalid rolling compaction threshold")
        object.__setattr__(self, "rolling_compact_threshold_high", threshold_high)
        progress_window = self.progress_window
        if progress_window == 0:
            progress_window = DEFAULT_PROGRESS_WINDOW
        if (
            isinstance(progress_window, bool)
            or not isinstance(progress_window, int)
            or progress_window <= 0
        ):
            raise ValueError("invalid progress window")
        object.__setattr__(self, "progress_window", progress_window)

    @classmethod
    def from_init(cls, init: dict[str, Any]) -> AgentConfig:
        """Parse and validate the init message; raises ``ValueError`` on bad input."""
        permissions = init.get("permissions")
        if not isinstance(permissions, dict):
            permissions = {}
        shell_permission = permissions.get("shell", False)
        network_permission = permissions.get("network", False)
        if not all(
            isinstance(permission, bool) for permission in (shell_permission, network_permission)
        ):
            raise ValueError("init permissions.shell/network must be strict booleans")
        heartbeat = init.get("heartbeat")
        heartbeat_interval_s = heartbeat.get("interval_s") if isinstance(heartbeat, dict) else None
        budget = init.get("budget")
        budget_values = budget if isinstance(budget, Mapping) else {}
        max_wall_s = budget_values.get("max_wall_s")
        wall_deadlines = _wall_deadline_pair(budget_values, "init.budget")
        worktree = init.get("worktree")
        base_commit = init.get("base_commit")
        task = init.get("spec")
        task_id = init.get("task_id", "unknown")
        if type(task_id) is not str or not task_id:
            raise ValueError("init task_id must be a non-empty string")
        assigned_provider = init.get("assigned_provider")
        if assigned_provider is not None and (
            type(assigned_provider) is not str or not assigned_provider
        ):
            raise ValueError("init assigned_provider must be a string")
        env_keys = provider_env_keys(init.get("provider_env_keys"))
        authorized_raw = init.get("authorized_providers")
        authorized_providers = provider_env_keys(authorized_raw)
        authorized_explicit = init.get("authorized_providers_explicit")
        if authorized_explicit is None:
            authorized_explicit = authorized_raw is not None and "authorized_providers" in init
        elif authorized_raw is None:
            authorized_explicit = False
        if type(authorized_explicit) is not bool:
            raise ValueError("init authorized_providers_explicit must be a boolean")
        debt = init.get("debt")
        if debt is not None and not isinstance(debt, dict):
            raise ValueError("init debt must be a mapping")
        session_id = os.environ.get("CAMBIUM_SESSION_ID")
        checkpoint_root = (
            Path(session_id).resolve() / ".cambium" / "checkpoints" if session_id else None
        )
        max_transcript_chars = _positive_int(
            init.get("max_transcript_chars"),
            "init max_transcript_chars",
            MAX_TRANSCRIPT_CHARS,
        )
        rolling_threshold_high = _rolling_compact_threshold(init, max_transcript_chars, "init")
        progress_window = _progress_window(init, "init")
        budget_window = (
            budget_window_descriptor(init["budget_window"], "init")
            if "budget_window" in init
            else None
        )
        fanout = provider_fanout_config(init)
        return cls(
            task_id=task_id,
            generation=_positive_int(init.get("generation"), "init generation", 1),
            task=task if isinstance(task, str) else "",
            worktree=Path(worktree) if isinstance(worktree, str) else None,
            base_commit=base_commit if isinstance(base_commit, str) else None,
            fanout_config=fanout,
            assigned_provider=assigned_provider,
            authorized_providers=authorized_providers,
            authorized_providers_explicit=authorized_explicit,
            debt=debt or None,
            max_turns=_positive_int(
                init.get("max_turns"), "init max_turns", DEFAULT_MAX_TURNS, allow_zero=True
            ),
            max_tokens=_positive_int(
                init.get("max_tokens"), "init max_tokens", DEFAULT_MAX_TOKENS, allow_zero=True
            ),
            shell_permission=shell_permission,
            network_permission=network_permission,
            heartbeat_interval_s=_positive_float(
                heartbeat_interval_s, "init heartbeat.interval_s", HEARTBEAT_INTERVAL_S
            ),
            max_wall_s=_positive_float(max_wall_s, "init budget.max_wall_s", DEFAULT_MAX_WALL_S),
            checkpoint_root=checkpoint_root,
            wall_admission_deadline=(
                wall_deadlines[0] if wall_deadlines is not None else None
            ),
            wall_hard_deadline=(wall_deadlines[1] if wall_deadlines is not None else None),
            fresh_budget_window=_strict_bool(
                init.get("fresh_budget_window"), "init fresh_budget_window"
            ),
            budget_window=budget_window,
            cast_policy=_cast_policy(init.get("cast_policy"), "init"),
            requirements=task_requirements(init, fanout),
            requires_commit=_strict_bool(init.get("requires_commit"), "init requires_commit"),
            max_transcript_chars=max_transcript_chars,
            provider_env_keys=env_keys,
            parent_envelope=validate_parent_envelope(init.get("parent_envelope")),
            prompt_policy=(
                validate_policy(init["prompt_policy"]) if "prompt_policy" in init else None
            ),
            context_reuse=_strict_bool(init.get("context_reuse"), "init context_reuse"),
            rolling_compact=_strict_bool(init.get("rolling_compact", True), "init rolling_compact"),
            rolling_compact_threshold_high=rolling_threshold_high,
            required_context_mode=validate_required_context_mode(
                init.get("required_context_mode"), "init"
            ),
            context_fork=validate_context_fork(init.get("context_fork")),
            summary_trunk_ref=validate_summary_trunk_ref(init.get("summary_trunk_ref")),
            progress_window=progress_window,
        )


def merge_task_config(
    config: AgentConfig, init: dict[str, Any], run: dict[str, Any]
) -> AgentConfig:
    """Fill execution fields from run_task only when init omitted them (init authoritative)."""
    init_budget = init.get("budget")
    init_wall_deadlines = _wall_deadline_pair(
        init_budget if isinstance(init_budget, Mapping) else {}, "init.budget"
    )
    run_wall_deadlines = _wall_deadline_pair(run, "run_task")
    if init_wall_deadlines is not None:
        wall_admission_deadline, wall_hard_deadline = init_wall_deadlines
    elif run_wall_deadlines is not None:
        wall_admission_deadline, wall_hard_deadline = run_wall_deadlines
    else:
        wall_admission_deadline = config.wall_admission_deadline
        wall_hard_deadline = config.wall_hard_deadline
    max_turns = config.max_turns
    if "max_turns" not in init:
        max_turns = _positive_int(
            run.get("max_turns"), "run_task max_turns", DEFAULT_MAX_TURNS, allow_zero=True
        )
    max_tokens = config.max_tokens
    if "max_tokens" not in init:
        max_tokens = _positive_int(
            run.get("max_tokens"), "run_task max_tokens", DEFAULT_MAX_TOKENS, allow_zero=True
        )
    max_wall_s = config.max_wall_s
    init_provided_wall = isinstance(init_budget, dict) and "max_wall_s" in init_budget
    if not init_provided_wall:
        max_wall_s = _positive_float(
            run.get("max_wall_s"), "run_task max_wall_s", DEFAULT_MAX_WALL_S
        )
    worktree = config.worktree
    if worktree is None and isinstance(run.get("worktree_path"), str):
        worktree = Path(run["worktree_path"])
    base_commit = config.base_commit or run.get("base_commit")
    task = config.task if config.task.strip() else str(run.get("task", ""))
    fanout_config = config.fanout_config or provider_fanout_config(run)
    requirements = config.requirements
    if requirements is None:
        requirements = task_requirements(run, fanout_config)
    requires_commit = config.requires_commit
    if "requires_commit" not in init:
        requires_commit = _strict_bool(run.get("requires_commit"), "run_task requires_commit")
    parent_envelope = config.parent_envelope or validate_parent_envelope(
        run.get("parent_envelope")
    )
    resume = config.resume or validate_resume(run.get("resume"))
    summary_trunk_ref = config.summary_trunk_ref or validate_summary_trunk_ref(
        run.get("summary_trunk_ref")
    )
    cast_policy = config.cast_policy
    if "cast_policy" not in init and "cast_policy" in run:
        cast_policy = _cast_policy(run.get("cast_policy"), "run_task")
    rolling_compact = config.rolling_compact
    if "rolling_compact" not in init and "rolling_compact" in run:
        rolling_compact = _strict_bool(run.get("rolling_compact"), "run_task rolling_compact")
    threshold_values: dict[str, Any] = {
        "rolling_compact_threshold_high": config.rolling_compact_threshold_high,
    }
    if "rolling_compact_threshold_high" not in init:
        threshold_values["rolling_compact_threshold_high"] = run.get(
            "rolling_compact_threshold_high"
        )
    rolling_threshold_high = _rolling_compact_threshold(
        threshold_values, config.max_transcript_chars, "run_task"
    )
    progress_window = config.progress_window
    if "progress_window" not in init:
        progress_window = _positive_int(
            run.get("progress_window"),
            "run_task progress_window",
            DEFAULT_PROGRESS_WINDOW,
        )
    return AgentConfig(
        task_id=config.task_id,
        generation=config.generation,
        task=task,
        worktree=worktree,
        base_commit=base_commit if isinstance(base_commit, str) else None,
        fanout_config=fanout_config,
        assigned_provider=config.assigned_provider,
        authorized_providers=config.authorized_providers,
        authorized_providers_explicit=config.authorized_providers_explicit,
        debt=config.debt,
        max_turns=max_turns,
        max_tokens=max_tokens,
        shell_permission=config.shell_permission,
        network_permission=config.network_permission,
        heartbeat_interval_s=config.heartbeat_interval_s,
        max_wall_s=max_wall_s,
        checkpoint_root=config.checkpoint_root,
        wall_admission_deadline=wall_admission_deadline,
        wall_hard_deadline=wall_hard_deadline,
        fresh_budget_window=config.fresh_budget_window,
        budget_window=config.budget_window,
        cast_policy=cast_policy,
        requirements=requirements,
        requires_commit=requires_commit,
        max_transcript_chars=config.max_transcript_chars,
        provider_env_keys=config.provider_env_keys,
        parent_envelope=parent_envelope,
        prompt_policy=config.prompt_policy,
        context_reuse=config.context_reuse,
        rolling_compact=rolling_compact,
        rolling_compact_threshold_high=rolling_threshold_high,
        required_context_mode=config.required_context_mode,
        context_fork=config.context_fork,
        summary_trunk_ref=summary_trunk_ref,
        resume=resume,
        progress_window=progress_window,
    )


def config_from_run(run: dict[str, Any]) -> AgentConfig:
    """Fallback config when do_work is invoked directly (no init message)."""
    env_keys = provider_env_keys(run.get("provider_env_keys"))
    task_id = run.get("task_id", "unknown")
    if type(task_id) is not str or not task_id:
        raise ValueError("run_task task_id must be a non-empty string")
    authorized_raw = run.get("authorized_providers")
    authorized_explicit = run.get("authorized_providers_explicit")
    if authorized_explicit is None:
        authorized_explicit = authorized_raw is not None and "authorized_providers" in run
    elif authorized_raw is None:
        authorized_explicit = False
    if type(authorized_explicit) is not bool:
        raise ValueError("run_task authorized_providers_explicit must be a boolean")
    max_transcript_chars = _positive_int(
        run.get("max_transcript_chars"),
        "run_task max_transcript_chars",
        MAX_TRANSCRIPT_CHARS,
    )
    rolling_threshold_high = _rolling_compact_threshold(run, max_transcript_chars, "run_task")
    progress_window = _progress_window(run, "run_task")
    wall_deadlines = _wall_deadline_pair(run, "run_task")
    fanout = provider_fanout_config(run)
    return AgentConfig(
        task_id=task_id,
        generation=_positive_int(run.get("generation"), "run_task generation", 1),
        task=str(run.get("task", "")),
        worktree=(
            Path(run["worktree_path"]) if isinstance(run.get("worktree_path"), str) else None
        ),
        base_commit=run.get("base_commit"),
        fanout_config=fanout,
        assigned_provider=None,
        authorized_providers=provider_env_keys(run.get("authorized_providers")),
        authorized_providers_explicit=authorized_explicit,
        debt=None,
        max_turns=_positive_int(
            run.get("max_turns"), "run_task max_turns", DEFAULT_MAX_TURNS, allow_zero=True
        ),
        max_tokens=_positive_int(
            run.get("max_tokens"), "run_task max_tokens", DEFAULT_MAX_TOKENS, allow_zero=True
        ),
        shell_permission=False,
        network_permission=False,
        heartbeat_interval_s=HEARTBEAT_INTERVAL_S,
        max_wall_s=_positive_float(
            run.get("max_wall_s"), "run_task max_wall_s", DEFAULT_MAX_WALL_S
        ),
        checkpoint_root=None,
        wall_admission_deadline=wall_deadlines[0] if wall_deadlines is not None else None,
        wall_hard_deadline=wall_deadlines[1] if wall_deadlines is not None else None,
        cast_policy=_cast_policy(run.get("cast_policy"), "run_task"),
        requirements=task_requirements(run, fanout),
        requires_commit=_strict_bool(run.get("requires_commit"), "run_task requires_commit"),
        max_transcript_chars=max_transcript_chars,
        provider_env_keys=env_keys,
        parent_envelope=validate_parent_envelope(run.get("parent_envelope")),
        prompt_policy=(validate_policy(run["prompt_policy"]) if "prompt_policy" in run else None),
        context_reuse=_strict_bool(run.get("context_reuse"), "run_task context_reuse"),
        rolling_compact=_strict_bool(run.get("rolling_compact", True), "run_task rolling_compact"),
        rolling_compact_threshold_high=rolling_threshold_high,
        required_context_mode=validate_required_context_mode(
            run.get("required_context_mode"), "run_task"
        ),
        context_fork=validate_context_fork(run.get("context_fork")),
        summary_trunk_ref=validate_summary_trunk_ref(run.get("summary_trunk_ref")),
        resume=validate_resume(run.get("resume")),
        progress_window=progress_window,
    )
