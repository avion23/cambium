"""Pure renderers for Cambium results, events, and usage stats lines.

The seven public functions are side-effect free and deterministic.  They
accept the canonical ``cambium.results.Result``, the supervisor result
dataclasses (``TaskResult``, ``SliceResult``, ``PlanResult``), or a
JSON-like mapping holding one of those records.  Untyped mappings are
fail-closed: only the union of the canonical result boundaries
(``ROOT_RESULT_KEYS``, ``CHILD_RESULT_KEYS``, and the supervisor result
fields) is emitted, so provider metadata, wire envelopes, stdout/stderr,
scratchpads, and reasoning never cross a renderer.

This module adds no observability and no dependencies beyond the standard
library.  JSON output is deterministic: stable key order, compact
separators, no NaN, and UTF-8 without ASCII escaping.
"""

from __future__ import annotations

import json
import math
import os
import sys
from collections.abc import Callable, Mapping
from dataclasses import asdict, is_dataclass
from itertools import chain
from pathlib import Path
from typing import Any

from .results import (
    CHILD_RESULT_KEYS,
    ROOT_RESULT_KEYS,
    Result,
    final_diff,
    result_to_dict,
    validate_recovery_fields,
)
from .textutil import (
    ansi_color_depth,
    format_human_count,
    pad_terminal_text,
    sanitize_terminal_text,
    terminal_display_width,
)

_SUPERVISOR_RESULT_FIELDS = frozenset(
    {
        "task_id",
        "reason",
        "merge_sha",
        "restarts",
        "worker_exit_code",
        "worker_status",
        "timed_out",
        "timeout_phase",
        "provider",
        "fell_back_from",
        "is_dynamic_child",
        "results",
    }
)

_SAFE_KEYS = frozenset(ROOT_RESULT_KEYS) | frozenset(CHILD_RESULT_KEYS) | _SUPERVISOR_RESULT_FIELDS

_EVENT_ENVELOPE_KEYS = frozenset(
    {
        "event_id",
        "seq",
        "kind",
        "ts",
        "monotonic_ms",
        "task_id",
        "worker_id",
        "generation",
        "request_id",
        "schema_version",
    }
)


def _dumps(value: Any) -> str:
    return json.dumps(
        value,
        sort_keys=True,
        ensure_ascii=True,
        allow_nan=False,
        separators=(",", ":"),
    )


_RESET = "\x1b[0m"
_OK_GREEN = "\x1b[32m"
_FAIL_RED = "\x1b[31m"


def should_color(stream: Any = None) -> bool:
    """Apply the shared TERM/NO_COLOR policy without importing cambium.ui."""
    target = sys.stdout if stream is None else stream
    try:
        tty = bool(getattr(target, "isatty", lambda: False)())
    except (AttributeError, OSError, ValueError):
        return False
    return (
        ansi_color_depth(
            tty=tty,
            term=os.environ.get("TERM", "").strip().casefold(),
            colorterm=os.environ.get("COLORTERM", "").strip().casefold(),
            no_color="NO_COLOR" in os.environ,
        )
        > 0
    )


def _accent(text: str, code: str, stream: Any = None) -> str:
    safe_text = _sanitize_field(text)
    if stream is None or not should_color(stream):
        return safe_text
    return f"{code}{safe_text}{_RESET}"


def _filter_safe(record: Mapping[str, Any]) -> dict[str, Any]:
    """Keep only canonical result fields, recursing into ``PlanResult.results``.

    ``results`` must be a sequence of mappings; a non-sequence value is dropped
    wholesale and every non-mapping entry of a sequence is rejected, so a
    mapping-, scalar-, or nested-list-valued ``results`` field cannot carry
    arbitrary data through the renderer.
    """
    filtered: dict[str, Any] = {}
    for key, item in record.items():
        if key not in _SAFE_KEYS:
            continue
        if key == "results":
            if not isinstance(item, list | tuple):
                continue
            item = [_filter_safe(entry) for entry in item if isinstance(entry, Mapping)]
        filtered[key] = item
    return filtered


def _result_record(result: Any) -> dict[str, Any]:
    record: Mapping[str, Any]
    if isinstance(result, Result):
        record = result_to_dict(result)
    elif is_dataclass(result) and not isinstance(result, type):
        record = asdict(result)
    elif isinstance(result, Mapping):
        record = result
        root_markers = {"session_id", "event_log_ref", "started_at", "ended_at"}
        if root_markers.intersection(record):
            if set(record) != set(ROOT_RESULT_KEYS):
                raise ValueError("canonical root result has an invalid key set")
            record = result_to_dict(Result(**record))
    else:
        raise TypeError(
            "render requires a cambium.results.Result, a supervisor result "
            "dataclass, or a JSON-like mapping"
        )
    filtered = _filter_safe(record)

    def validate_recovery(value: Mapping[str, Any]) -> None:
        diff = value.get("unified_diff")
        if diff is not None:
            if not isinstance(diff, str):
                raise TypeError("unified_diff must be a string")
            final_diff(diff)
        if "diff_truncated" in value and type(value["diff_truncated"]) is not bool:
            raise TypeError("diff_truncated must be a boolean")
        if set(value) == set(CHILD_RESULT_KEYS):
            return
        if value.get("status") == "suspended" or _RECOVERY_RESULT_FIELDS.intersection(value):
            session_id = value.get("session_id")
            validate_recovery_fields(
                status=value.get("status"),
                suspension_reason=value.get("suspension_reason"),
                resumable=value.get("resumable"),
                checkpoint_ref=value.get("checkpoint_ref"),
                salvage_ref=value.get("salvage_ref"),
                worktree_path=value.get("worktree_path"),
                progress=value.get("progress"),
                resume_command=value.get("resume_command"),
                session_id=session_id if isinstance(session_id, str) else None,
            )
        children = value.get("results")
        if isinstance(children, list | tuple):
            for child in children:
                if isinstance(child, Mapping):
                    validate_recovery(child)

    validate_recovery(filtered)
    return filtered


_RECOVERY_RESULT_FIELDS = frozenset(
    {
        "suspension_reason",
        "resumable",
        "checkpoint_ref",
        "salvage_ref",
        "worktree_path",
        "progress",
        "resume_command",
    }
)


def render_json_result(result: Any) -> str:
    """Render one result record as deterministic, valid, compact JSON."""
    return _dumps(_result_record(result))


_RECOVERY_REF_FIELDS: tuple[tuple[str, str], ...] = (
    ("checkpoint", "checkpoint_ref"),
    ("salvage", "salvage_ref"),
    ("worktree", "worktree_path"),
    ("resume", "resume_command"),
)


def _append_recovery_refs(target: list[str], mapping: Mapping[str, Any]) -> None:
    for label, key in _RECOVERY_REF_FIELDS:
        value = mapping.get(key)
        if isinstance(value, str) and value:
            target.append(f"{label}={_sanitize_field(value)}")


def _append_progress_fields(target: list[str], mapping: Mapping[str, Any]) -> None:
    progress = mapping.get("progress")
    if not isinstance(progress, Mapping):
        return
    turns = progress.get("turns_used")
    tokens = progress.get("tokens_used")
    commits_so_far = progress.get("commits_so_far")
    if (
        type(turns) is int
        and turns >= 0
        and (tokens is None or (type(tokens) is int and tokens >= 0))
        and isinstance(commits_so_far, list | tuple)
    ):
        token_text = "unknown" if tokens is None else str(tokens)
        target.append(f"progress=turns:{turns},tokens:{token_text},commits:{len(commits_so_far)}")
    next_action = progress.get("next_action")
    if isinstance(next_action, str) and next_action:
        target.append(f"next_action={_sanitize_field(next_action)}")


def _render_plan_entry_recovery(entry: Mapping[str, Any], task: str) -> str | None:
    recovery: list[str] = []
    suspension_reason = entry.get("suspension_reason")
    if isinstance(suspension_reason, str):
        recovery.append(f"{task}:suspension={_sanitize_field(suspension_reason)}")
    if type(entry.get("resumable")) is bool:
        recovery.append(f"resumable={str(entry['resumable']).lower()}")
    _append_recovery_refs(recovery, entry)
    _append_progress_fields(recovery, entry)
    if not recovery:
        return None
    return f"plan_recovery={task}:" + ",".join(recovery)


def _render_plan_entry_salvage(entry: Mapping[str, Any], task: str) -> str | None:
    salvage_ref = entry.get("salvage_ref")
    if not salvage_ref:
        return None
    diff = entry.get("unified_diff")
    truncated = entry.get("diff_truncated") is True
    suffix = "; diff_truncated=true" if truncated else ""
    heading = f"--- salvage {task} ({_sanitize_field(salvage_ref)}){suffix} ---"
    if isinstance(diff, str) and diff:
        return f"{heading}\n{sanitize_terminal_text(diff)}"
    return f"{heading}\n[salvage diff unavailable in result record]"


def _append_plan_results(parts: list[str], results: list[Any] | tuple[Any, ...]) -> list[str]:
    def safe(value: Any) -> str:
        return _sanitize_field(str(value))

    planned = [
        entry
        for entry in results
        if isinstance(entry, Mapping) and not entry.get("is_dynamic_child", False)
    ]
    effective = planned if planned else results
    parts.append(f"plan=tasks:{len(effective)}")
    statuses, failures, summaries = [], [], []
    recovery_sections, salvage_sections = [], []
    for index, entry in enumerate(effective):
        if not isinstance(entry, Mapping):
            continue
        task = safe(entry.get("task_id") or index)
        status = entry.get("status")
        statuses.append(safe(status))
        reason, summary = entry.get("reason"), entry.get("summary")
        if status != "succeeded" and isinstance(reason, str) and reason:
            failures.append(f"{task}:{_sanitize_field(reason)!r}")
        if isinstance(summary, str) and summary:
            summaries.append(f"{task}:{_sanitize_field(summary)!r}")
        if recovery_text := _render_plan_entry_recovery(entry, task):
            recovery_sections.append(recovery_text)
        if salvage_section := _render_plan_entry_salvage(entry, task):
            salvage_sections.append(salvage_section)
    for label, values in (
        ("plan_status", statuses),
        ("plan_failures", failures),
        ("plan_summaries", summaries),
    ):
        if values:
            parts.append(f"{label}={{{', '.join(values)}}}")
    parts.extend(recovery_sections)
    return salvage_sections


def _append_top_level_result_fields(parts: list[str], record: Mapping[str, Any]) -> None:
    status = record.get("status")
    if isinstance(status, str) and status:
        parts.append(f"status={_sanitize_field(status)}")
    exit_code = record.get("exit_code")
    if isinstance(exit_code, int) and not isinstance(exit_code, bool):
        parts.append(f"exit={exit_code}")
    for label, value in (
        ("summary", record.get("summary")),
        ("reason", record.get("failure_reason") or record.get("reason")),
    ):
        if isinstance(value, str) and value:
            parts.append(f"{label}={_sanitize_field(value)!r}")
    suspension_reason = record.get("suspension_reason")
    if isinstance(suspension_reason, str) and suspension_reason:
        parts.append(f"suspension={_sanitize_field(suspension_reason)}")
    resumable = record.get("resumable")
    if type(resumable) is bool:
        parts.append(f"resumable={str(resumable).lower()}")
    if record.get("diff_truncated") is True:
        parts.append("diff_truncated=true")


def _append_result_metrics(parts: list[str], record: Mapping[str, Any]) -> None:
    for label, key in (("commits", "commits"), ("files", "files_changed")):
        items = record.get(key)
        if isinstance(items, list | tuple) and items:
            parts.append(f"{label}={len(items)}")
    metric = record.get("metric_score")
    if (
        isinstance(metric, int | float)
        and not isinstance(metric, bool)
        and math.isfinite(metric)
        and metric != 0
    ):
        parts.append(f"metric={metric:g}")
    merge_sha = record.get("merge_sha")
    if isinstance(merge_sha, str) and merge_sha:
        parts.append(f"merge={_sanitize_field(merge_sha)[:12]}")


def _format_result_output(line: str, record: Mapping[str, Any], salvage_sections: list[str]) -> str:
    salvage_diff = record.get("unified_diff")
    if isinstance(salvage_diff, str) and salvage_diff:
        salvage_ref = record.get("salvage_ref")
        heading = (
            f"--- salvage ({_sanitize_field(salvage_ref)}) ---" if salvage_ref else "--- diff ---"
        )
        return f"{line}\n{heading}\n{sanitize_terminal_text(salvage_diff)}"
    if record.get("salvage_ref"):
        return f"{line}\nsalvage diff unavailable in result record"
    if salvage_sections:
        return "\n".join((line, *salvage_sections))
    return line


def render_text_result(result: Any) -> str:
    """Render one result record as one concise human-readable line.

    Nested plan entries surface their non-succeeded ``reason`` values and any
    non-empty worker ``summary`` values without widening the safe field set.
    """
    record = _result_record(result)
    parts: list[str] = []
    _append_top_level_result_fields(parts, record)
    _append_recovery_refs(parts, record)
    _append_progress_fields(parts, record)
    _append_result_metrics(parts, record)
    results = record.get("results")
    salvage_sections = (
        _append_plan_results(parts, results)
        if isinstance(results, list | tuple) and results
        else []
    )
    return _format_result_output(" ".join(parts), record, salvage_sections)


def _short_worktree(worktree: str) -> str:
    """Shorten a worktree path to its last two segments (``…/run-x/wt``)."""
    parts = [p for p in Path(worktree.replace("\\", "/")).parts if p != "/"]
    if len(parts) <= 1:
        return worktree
    return "…/" + "/".join(parts[-2:])


def _coerce_usage_mapping(stats: Any) -> Mapping[str, Any]:
    if is_dataclass(stats) and not isinstance(stats, type):
        return asdict(stats)
    if isinstance(stats, Mapping):
        return stats
    raise TypeError(
        "render_usage_stats_line requires a cambium.stats.UsageStats "
        "dataclass or a JSON-like mapping"
    )


def _usage_count(record: Mapping[str, Any], key: str) -> int | None:
    value = record.get(key)
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return int(value)


def _render_usage_tokens_group(record: Mapping[str, Any]) -> str | None:
    tokens_group: list[str] = []
    total = _usage_count(record, "total_tokens")
    if total is not None:
        tokens_group.append(f"tokens={format_human_count(total)}")
    inner: list[str] = []
    for key, label in (
        ("input_tokens", "in"),
        ("output_tokens", "out"),
        ("cached_tokens", "cached"),
    ):
        value = _usage_count(record, key)
        if value is not None:
            inner.append(f"{label}={format_human_count(value)}")
    if inner:
        tokens_group.append(f"({' '.join(inner)})")
    return " ".join(tokens_group) if tokens_group else None


def render_usage_stats_line(stats: Any, *, worktree: str | None = None) -> str:
    """Render usage stats or a mapping; skip invalid fields and abbreviate counts."""
    if stats is None:
        return ""
    record = _coerce_usage_mapping(stats)
    groups: list[str] = []
    calls = _usage_count(record, "calls")
    if calls is not None:
        groups.append(f"calls={calls}")
    tokens_text = _render_usage_tokens_group(record)
    if tokens_text is not None:
        groups.append(tokens_text)
    turns = record.get("turns")
    if isinstance(turns, int) and not isinstance(turns, bool):
        last_turn = _usage_count(record, "last_turn_tokens")
        if last_turn is not None:
            groups.append(f"last_turn=+{format_human_count(last_turn)}")
    model = record.get("model")
    if isinstance(model, str) and model:
        groups.append(f"model={_sanitize_field(model)}")
    if not (isinstance(worktree, str) and worktree):
        worktree = record.get("worktree")
    if isinstance(worktree, str) and worktree:
        clean_worktree = _sanitize_field(worktree)
        groups.append(f"worktree={_sanitize_field(_short_worktree(clean_worktree))}")
    return "stats: " + " · ".join(groups) if groups else "stats:"


def _positive_usd_amount(value: Any) -> float:
    if isinstance(value, bool) or not isinstance(value, int | float):
        return 0.0
    amount = float(value)
    if not math.isfinite(amount) or amount <= 0:
        return 0.0
    return amount


def _stats_cost_usd(stats: Any) -> float:
    if is_dataclass(stats) and not isinstance(stats, type):
        return _positive_usd_amount(getattr(stats, "estimated_cost_usd", None))
    if isinstance(stats, Mapping):
        return _positive_usd_amount(stats.get("estimated_cost_usd"))
    return 0.0


def _breakdown_entries(value: Any) -> Any:
    if isinstance(value, Mapping):
        return tuple(value.items())
    return value or ()


def _usage_breakdown_parts(breakdown: Any) -> tuple[Any, Any, Any]:
    if is_dataclass(breakdown) and not isinstance(breakdown, type):
        return (
            getattr(breakdown, "total", None),
            _breakdown_entries(getattr(breakdown, "by_task", ())),
            _breakdown_entries(getattr(breakdown, "by_provider", ())),
        )
    if isinstance(breakdown, Mapping):
        return (
            breakdown.get("total"),
            _breakdown_entries(breakdown.get("by_task")),
            _breakdown_entries(breakdown.get("by_provider")),
        )
    raise TypeError(
        "render_usage_breakdown requires a cambium.stats.UsageBreakdown "
        "dataclass or a JSON-like mapping"
    )


def _usage_line_with_cost(prefix: str, stats: Any) -> str:
    line = render_usage_stats_line(stats)
    cost = _stats_cost_usd(stats)
    if cost > 0:
        line = f"{line} · cost=${cost:.6f}"
    return f"{prefix}: {line}"


def render_usage_breakdown(breakdown: Any) -> str:
    """Render session totals followed by each task and provider usage group."""
    if breakdown is None:
        return ""
    total, by_task, by_provider = _usage_breakdown_parts(breakdown)
    lines: list[str] = [_usage_line_with_cost("usage", total)]
    for name, stats in chain(by_task, by_provider):
        lines.append(_usage_line_with_cost(_sanitize_field(str(name)), stats))
    return "\n".join(lines)


def _sanitize_field(text: str) -> str:
    """Sanitize model-controlled fields before single-line interpolation."""
    return sanitize_terminal_text(text, single_line=True)


def _scalar(value: Any) -> str:
    if isinstance(value, str):
        return _sanitize_field(value)
    if isinstance(value, bool):
        return str(value)
    if isinstance(value, float):
        return f"{value:g}" if math.isfinite(value) else "?"
    if isinstance(value, list | tuple | dict):
        try:
            return _dumps(value)
        except (TypeError, ValueError):
            return _sanitize_field(repr(value))
    return _sanitize_field(str(value))


def _pair(payload: Mapping[str, Any], key: str, label: str | None = None) -> str | None:
    value = payload.get(key)
    if value is None or value == "":
        return None
    return f"{label or key}={_scalar(value)}"


def _text(payload: Mapping[str, Any], key: str) -> str | None:
    value = payload.get(key)
    if not isinstance(value, str) or not value:
        return None
    return _sanitize_field(value)


def _join(*parts: str | None) -> str:
    return " ".join(part for part in parts if part)


_TOOL_CMD_MAX_CHARS = 60


def _format_tool_event(payload: Mapping[str, Any], stream: Any = None) -> str:
    cmd = _text(payload, "cmd") or ""
    cmd = cmd[:_TOOL_CMD_MAX_CHARS]
    duration = payload.get("duration_ms")
    duration_text = (
        f"{duration}ms"
        if isinstance(duration, int | float)
        and not isinstance(duration, bool)
        and math.isfinite(duration)
        else "?"
    )
    status = (
        _accent("OK", _OK_GREEN, stream)
        if payload.get("ok") is True
        else _accent("FAIL", _FAIL_RED, stream)
    )
    return f"{_text(payload, 'tool') or '?'} {cmd} {status} {duration_text}"


def _format_tool_output_delta(payload: Mapping[str, Any]) -> str:
    return _join(
        _text(payload, "tool"),
        _text(payload, "stream"),
        _text(payload, "delta"),
    )


def _format_context_checkpoint(payload: Mapping[str, Any]) -> str:
    return _join(
        _pair(payload, "epoch"),
        _pair(payload, "turn"),
        _text(payload, "checkpoint_ref"),
    )


def _format_context_epoch_advanced(payload: Mapping[str, Any]) -> str:
    return _join(
        _format_context_checkpoint(payload),
        _pair(payload, "reason"),
        _pair(payload, "folded_from_epoch", label="folded_from"),
    )


def _format_checkpoint(payload: Mapping[str, Any]) -> str:
    turn = _pair(payload, "turn")
    return "ckpt" if turn is None else f"ckpt {turn}"


def _format_usage_event(payload: Mapping[str, Any]) -> str:
    failure_reason = _text(payload, "failure_reason")
    if failure_reason is None:
        return ""
    provider = _text(payload, "provider")
    head = f"provider {provider}" if provider else ""
    return _join(head, "FAILED", failure_reason)


def _format_result(payload: Mapping[str, Any], stream: Any = None) -> str:
    reason = _text(payload, "reason") or _text(payload, "failure_reason")
    status = payload.get("status")
    if not isinstance(status, str) or not status:
        status_part = None
    else:
        code = {"succeeded": _OK_GREEN, "failed": _FAIL_RED}.get(status)
        status_part = f"status={_accent(status, code, stream) if code else _sanitize_field(status)}"
    return _join(status_part, f"reason={reason}" if reason else None)


_STREAM_FORMATTERS = frozenset({_format_tool_event, _format_result})


def _format_spawned(payload: Mapping[str, Any]) -> str:
    worker = (_text(payload, "worker") or "")[:_TOOL_CMD_MAX_CHARS]
    return f"worker={worker}" if worker else ""


def _format_merge_committed(payload: Mapping[str, Any]) -> str:
    old = _text(payload, "old")
    new = _text(payload, "new")
    return _join(
        _pair(payload, "branch"),
        f"old={old[:12]}" if old else None,
        f"new={new[:12]}" if new else None,
    )


_EventFormatter = Callable[..., str]


_EVENT_FORMATTERS: dict[str, _EventFormatter] = {
    "tool_event": _format_tool_event,
    "tool_output_delta": _format_tool_output_delta,
    "context_checkpoint": _format_context_checkpoint,
    "context_epoch_advanced": _format_context_epoch_advanced,
    "checkpoint": _format_checkpoint,
    "usage_event": _format_usage_event,
    "spawned": _format_spawned,
    "result": _format_result,
    "merge_committed": _format_merge_committed,
}

_EVENT_FIELDS: dict[str, tuple[str | tuple[str, str], ...]] = {
    **dict.fromkeys(("heartbeat", "log", "ping", "pong"), ()),
    **dict.fromkeys(("init", "run_task"), ("request_id",)),
    **dict.fromkeys(("ready", "reuse_ready"), ("pid",)),
    **dict.fromkeys(("exit", "worker_failed", "task_failed", "context_resume_failed"), ("reason",)),
    **dict.fromkeys(("merge_started", "worktree_created", "worktree_pruned"), ("branch",)),
    "worker_terminated": ("reason", "status"),
    "session_ended": (("session_status", "status"),),
    "task_assigned": ("branch", "assigned_provider"),
    "context_fork": (("child_task_id", "child"), "epoch"),
    "context_resume": ("epoch", ("child_count", "children")),
    "child_admitted": (("child_task_id", "child"), "branch"),
    "protocol": ("error_type", "note", ("message", "msg")),
    "parse_error": (("message", "msg"),),
    "compaction_failed": ("epoch", "reason"),
    "child_rejected": (("child_task_id", "child"), "reason", ("message", "msg")),
}


def render_event_line(event: Mapping[str, Any], *, stream: Any = None) -> str:
    """Render a safe event line with JSON fallback and stream-dependent color."""
    if not isinstance(event, Mapping):
        raise TypeError("render_event_line requires an event mapping")
    kind = event.get("kind")
    if not isinstance(kind, str) or not kind:
        kind = "event"
    payload = event.get("payload")
    if not isinstance(payload, Mapping):
        payload = {key: value for key, value in event.items() if key not in _EVENT_ENVELOPE_KEYS}
    formatter = _EVENT_FORMATTERS.get(kind)
    if kind in _EVENT_FIELDS:
        body = _join(
            *(
                _pair(payload, field) if isinstance(field, str) else _pair(payload, *field)
                for field in _EVENT_FIELDS[kind]
            )
        )
    elif formatter is None:
        body = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    elif formatter in _STREAM_FORMATTERS:
        body = formatter(payload, stream)
    else:
        body = formatter(payload)
    if not body:
        return ""
    clean_kind = _sanitize_field(kind)
    prefix = f"{' ' * max(0, 16 - terminal_display_width(clean_kind))}{clean_kind}"
    seq = event.get("seq")
    if isinstance(seq, int) and not isinstance(seq, bool):
        prefix = f"{seq:>6} {prefix}"
    task_id = event.get("task_id")
    if isinstance(task_id, str) and task_id:
        prefix = f"{prefix} {_sanitize_field(task_id)}"
    return f"{prefix}  {body}"


def agent_model(agent: Any) -> str:
    provider = sanitize_terminal_text(agent.provider, single_line=True) if agent.provider else ""
    model = sanitize_terminal_text(agent.model, single_line=True) if agent.model else ""
    return "/".join(filter(None, (provider, model))) or "?"


def agent_rate(agent: Any) -> str:
    value = agent.output_tokens_per_s
    return "?" if value is None else f"{value:.1f}"


def render_agent_lines(snapshot: Any) -> list[str]:
    """Stable non-boxed agent report used by CLI status, TUI commands, and tests."""

    lines: list[str] = []
    for agent in snapshot.agents:
        parent = agent.parent_task_id or "-"
        state = {
            "active": "running",
            "succeeded": "done",
        }.get(agent.state, agent.state)
        lines.append(
            sanitize_terminal_text(
                f"{pad_terminal_text(agent.task_id, 24)} "
                f"{pad_terminal_text(state, 9)} role={agent.role} "
                f"parent={parent} gen={agent.generation} turn={agent.turn} "
                f"epoch={agent.epoch} model={agent_model(agent)} calls={agent.calls} "
                f"tokens={agent.total_tokens} in={agent.input_tokens} "
                f"out={agent.output_tokens} cached={agent.cached_tokens} "
                f"out/s={agent_rate(agent)} cost=${agent.estimated_cost_usd:.6f}",
                single_line=True,
            )
        )
    lines.append(
        f"totals: tokens={snapshot.total_tokens} in={snapshot.input_tokens} "
        f"out={snapshot.output_tokens} cached={snapshot.cached_tokens} "
        f"calls={snapshot.calls} summaries={snapshot.summary_calls} "
        f"out/s={snapshot.output_tokens_per_s:.1f} "
        f"cost=${snapshot.estimated_cost_usd:.6f}"
    )
    return lines


def render_subagent_status(events: Any) -> str:
    """Render one deterministic per-agent status report from durable events."""

    if events is None:
        return ""
    records = [event for event in events if isinstance(event, Mapping)]
    from .observability import snapshot_from_events

    snapshot = snapshot_from_events(records)
    if not snapshot.agents:
        return ""
    return "\n".join(render_agent_lines(snapshot))


__all__ = [
    "render_agent_lines",
    "render_event_line",
    "render_json_result",
    "render_subagent_status",
    "render_text_result",
    "render_usage_breakdown",
    "render_usage_stats_line",
]
