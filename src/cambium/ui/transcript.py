"""Bounded transcript projection from durable and streaming events."""

from __future__ import annotations

import json
import re
from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from ..textutil import sanitize_terminal_text
from .event_kinds import (
    ASSISTANT_STREAM_KINDS,
    CHILD_RESULT_KINDS,
    CHILD_START_KINDS,
    FAILURE_BLOCK_LIMIT,
    FAILURE_CONTEXT_PREFIX,
    FAILURE_EVENT_KINDS,
    FAILURE_STATUSES,
    PARENT_RESUME_KINDS,
    PARENT_WAIT_KINDS,
    PRIVATE_CONTENT_TYPES,
    PRIVATE_PAYLOAD_KEYS,
    RESPONSE_CHUNK_LIMIT_BYTES,
    STREAM_DELTA_KINDS,
    STREAM_TEXT_LIMIT,
    TOOL_DETAIL_KEYS,
    TOOL_STREAM_KINDS,
)
from .formatting import ROLE_LABELS, clip, single_line, usage_float


def event_data(record: Mapping[str, Any]) -> Mapping[str, Any]:
    payload = record.get("payload")
    return payload if isinstance(payload, Mapping) else record


def _message_role(kind: str, data: Mapping[str, Any]) -> str | None:
    role = data.get("role")
    if role not in {"assistant", "tool"}:
        message = data.get("message")
        if isinstance(message, Mapping):
            role = message.get("role")
    if role in {"assistant", "tool"}:
        return role
    if kind == "tool_event" or kind in TOOL_STREAM_KINDS:
        return "tool"
    if kind in ASSISTANT_STREAM_KINDS and kind != "message":
        return "assistant"
    return None


def _text_value(value: Any, *, depth: int = 0) -> str | None:
    """Extract text from the small set of provider message shapes we display."""
    if depth > 4:
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, Mapping):
        for key in ("delta", "text", "content", "output_text", "partial", "chunk"):
            if key in value:
                text = _text_value(value[key], depth=depth + 1)
                if text is not None:
                    return text
        message = value.get("message")
        if message is not None:
            return _text_value(message, depth=depth + 1)
        return None
    if isinstance(value, list | tuple):
        parts: list[str] = []
        for item in value:
            text = _text_value(item, depth=depth + 1)
            if text is not None:
                parts.append(text)
        return "".join(parts) if parts else None
    return None


def _result_text(data: Mapping[str, Any]) -> str | None:
    parts: list[str] = []
    for key in ("summary", "assistant_text", "output_text"):
        value = data.get(key)
        if isinstance(value, str) and value:
            parts.append(value)
    results = data.get("results")
    if isinstance(results, list | tuple):
        for result in results:
            if not isinstance(result, Mapping):
                continue
            summary = result.get("summary")
            if isinstance(summary, str) and summary:
                parts.append(summary)
    return "\n\n".join(parts) if parts else None


def is_private_runtime_text(value: str) -> bool:
    """Reject reasoning and raw action envelopes at the terminal boundary."""
    clean = value.strip()
    if not clean:
        return False
    if re.search(
        r'"type"\s*:\s*"(?:action|apply_patch|delegate|finish|function(?:_call)?|'
        r'plan|read_file|run_shell|shell|tool_(?:call|use)|write_file)"',
        clean,
        re.IGNORECASE,
    ) or re.search(
        r'"(?:analysis|arguments|calls|chain[_ -]?of[_ -]?thought|reasoning|thought|'
        r'tool[_ -]?call|function[_ -]?call)"\s*:',
        clean,
        re.IGNORECASE,
    ):
        return True
    if not clean.startswith(("{", "[")):
        return False
    try:
        parsed = json.loads(clean)
    except (TypeError, ValueError, json.JSONDecodeError):
        return False
    return _is_private_payload(parsed)


def _is_private_payload(value: Any) -> bool:
    """Return whether a payload contains private reasoning or an action envelope."""
    if isinstance(value, Mapping):
        keys = {str(key).casefold().replace("-", "_") for key in value}
        if keys & PRIVATE_PAYLOAD_KEYS:
            return True
        for key in ("type", "kind", "event"):
            kind = value.get(key)
            if (
                isinstance(kind, str)
                and kind.casefold().replace("-", "_") in PRIVATE_CONTENT_TYPES
            ):
                return True
        return any(_is_private_payload(item) for item in value.values())
    if isinstance(value, list | tuple):
        return any(_is_private_payload(item) for item in value)
    return isinstance(value, str) and is_private_runtime_text(value)


def stream_update(
    record: Mapping[str, Any],
) -> tuple[str, str, bool, str | None] | None:
    """Return ``(role, text, append, message_id)`` for displayable output."""
    kind = record.get("kind")
    if not isinstance(kind, str):
        return None
    data = event_data(record)
    if kind == "result":
        if data.get("status") in FAILURE_STATUSES or data.get("status") == "suspended":
            return None
        if _is_private_payload(data):
            return None
        text = _result_text(data)
        if text is None or is_private_runtime_text(text):
            return None
        return "assistant", text, False, None
    if kind in ASSISTANT_STREAM_KINDS or kind in TOOL_STREAM_KINDS:
        tool_status = _tool_status(data)
        if kind == "tool_event" and tool_status is not None and not tool_status:
            return None
        role = _message_role(kind, data)
        if role is None:
            return None
        if _is_private_payload(data):
            return None
        text = _text_value(data)
        if not text or is_private_runtime_text(text):
            return None
        append = kind in STREAM_DELTA_KINDS
        if data.get("cumulative") or data.get("replace"):
            append = False
        if data.get("append"):
            append = True
        message_id = data.get("message_id") or data.get("id") or record.get("request_id")
        return role, text, append, message_id if isinstance(message_id, str) else None
    return None


def _response_stream_key(record: Mapping[str, Any]) -> str | None:
    """Return a bounded internal key for one response stream identity."""
    task_id = record.get("task_id")
    generation = record.get("generation")
    request_id = record.get("request_id")
    if (
        isinstance(task_id, str)
        and task_id
        and type(generation) is int
        and generation > 0
        and isinstance(request_id, str)
        and request_id
    ):
        return repr((task_id, generation, request_id))
    return request_id if isinstance(request_id, str) and request_id else None


def _duration_ms(value: Any) -> int | float | None:
    if type(value) not in (int, float):
        return None
    return value


def _tool_status(data: Mapping[str, Any]) -> bool | None:
    status = data.get("ok")
    if type(status) is bool:
        return status
    status_name = data.get("status")
    if isinstance(status_name, str):
        normalized = status_name.casefold()
        if normalized in {"failed", "failure", "error"}:
            return False
        if normalized in {"ok", "success", "succeeded"}:
            return True
    for key in ("error", "failure_reason"):
        value = data.get(key)
        if isinstance(value, str) and value:
            return False
    return None


def _tool_detail_value(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        if is_private_runtime_text(value):
            return None
        return value
    if _is_private_payload(value):
        return None
    text = _text_value(value)
    if text is not None:
        if is_private_runtime_text(text):
            return None
        return text
    if isinstance(value, list | tuple):
        parts = [part for item in value if (part := _tool_detail_value(item))]
        return " ".join(parts) if parts else None
    if isinstance(value, Mapping):
        return None
    return sanitize_terminal_text(value)


def _tool_entry_text(
    data: Mapping[str, Any],
    tool: str,
    ok: bool | None,
    duration_ms: int | float | None,
) -> str:
    tool = safe_bounded_text(tool, 72) or "tool"
    state = "ok" if ok else "failed" if ok is not None else "done"
    duration = f" · {_format_duration(duration_ms)}" if duration_ms is not None else ""
    lines = [f"{tool}: {state}{duration}"]
    for key in TOOL_DETAIL_KEYS:
        detail = _tool_detail_value(data.get(key))
        if detail:
            lines.append(f"{key}: {clip(single_line(detail), 512)}")
    return "\n".join(lines)


def safe_bounded_text(value: Any, limit: int) -> str | None:
    """Classify the complete value before clipping it for a terminal field."""
    if not isinstance(value, str) or not value.strip():
        return None
    clean = single_line(value)
    if not clean or is_private_runtime_text(clean):
        return None
    return clip(clean, limit)


def _format_duration(duration_ms: int | float | None) -> str:
    """Format milliseconds as integer milliseconds or truncated seconds.

    Durations at or above one second intentionally truncate fractional seconds
    (for example, ``1500ms`` renders as ``1s``).
    """
    if duration_ms is None:
        return ""
    milliseconds = max(0.0, usage_float(duration_ms))
    if milliseconds < 1_000:
        return f"{int(milliseconds)}ms"
    return f"{int(milliseconds / 1_000)}s"


def tool_line(
    entry: TranscriptEntry,
    *,
    count: int = 1,
    last_duration_ms: int | float | None = None,
) -> str:
    glyph = "✓" if entry.tool_ok else "✗" if entry.tool_ok is not None else "•"
    name = safe_bounded_text(entry.tool_name, 72) or "?"
    owner = safe_bounded_text(entry.owner_task_id, 72)
    if owner:
        name = f"{owner}/{name}"
    if count > 1:
        duration = _format_duration(last_duration_ms) if usage_float(last_duration_ms) > 0 else ""
        prefix = f"{duration:>7} " if duration else ""
        line = f"{prefix}{glyph} {name} ×{count}"
    else:
        duration = (
            _format_duration(entry.duration_ms) if usage_float(entry.duration_ms) > 0 else ""
        )
        prefix = f"{duration:>7} " if duration else ""
        line = f"{prefix}{glyph} {name}"
    return line


@dataclass(frozen=True, slots=True)
class TranscriptEntry:
    """One bounded, terminal-only transcript item."""

    role: str
    text: str
    tool_name: str | None = None
    tool_ok: bool | None = None
    duration_ms: int | float | None = None
    owner_task_id: str | None = None


@dataclass(slots=True)
class _FailureBlock:
    """Presentation state for one task failure within one turn."""

    task_id: str
    turn: int | None
    cause: str | None
    context: list[str]
    entry: TranscriptEntry | None = None


def _task_id(record: Mapping[str, Any], data: Mapping[str, Any]) -> str | None:
    for value in (record.get("task_id"), data.get("task_id")):
        task_id = safe_bounded_text(value, 72)
        if task_id:
            return task_id
    return None


def _event_turn(data: Mapping[str, Any]) -> int | None:
    value = data.get("turn")
    return value if type(value) is int and value >= 0 else None


def _event_field(data: Mapping[str, Any], *keys: str, limit: int = 96) -> str | None:
    """Return one bounded scalar event field; nested payloads stay private."""
    for key in keys:
        value = data.get(key)
        clean = safe_bounded_text(value, limit)
        if clean:
            return clean
        if type(value) in (int, float) and not isinstance(value, bool):
            return clip(single_line(value), limit)
    return None


def _event_metadata(data: Mapping[str, Any]) -> dict[str, str]:
    """Collect safe status metadata without copying reasoning or action JSON."""
    metadata: dict[str, str] = {}
    aliases = {
        "provider": ("assigned_provider", "provider"),
        "model": ("model",),
        "tool": ("tool", "tool_name"),
        "cmd": ("cmd", "command"),
        "path": ("path", "file_path"),
        "rate": ("output_tokens_per_s", "tokens_per_s", "out_per_s"),
        "phase": ("phase",),
    }
    for name, keys in aliases.items():
        value = _event_field(data, *keys)
        if value is not None:
            metadata[name] = value
    if "path" not in metadata:
        paths = data.get("paths")
        if isinstance(paths, list | tuple):
            for path in paths:
                clean = safe_bounded_text(path, 96)
                if clean:
                    metadata["path"] = clean
                    break
    duration = _event_field(data, "duration_ms")
    if duration is not None:
        metadata["elapsed"] = _format_duration(usage_float(duration))
    else:
        elapsed = _event_field(data, "elapsed_s", "elapsed")
        if elapsed is not None:
            number = usage_float(elapsed, default=-1.0)
            metadata["elapsed"] = f"{number:g}s" if number >= 0 else elapsed
    return metadata


def _child_id(record: Mapping[str, Any], data: Mapping[str, Any]) -> str:
    value = data.get("child_task_id") or data.get("child_id")
    child_id = safe_bounded_text(value, 72)
    if child_id:
        return child_id
    value = record.get("task_id") or data.get("task_id")
    child_id = safe_bounded_text(value, 72)
    if child_id:
        return child_id
    return "child"


def _child_descriptor(record: Mapping[str, Any], data: Mapping[str, Any]) -> str:
    child = _child_id(record, data)
    parts = [child]
    task = _event_field(data, "task", "description", "child_task", limit=120)
    if task:
        parts.append(f"task={task}")
    provider = _event_field(data, "assigned_provider", "provider")
    model = _event_field(data, "model")
    if provider or model:
        parts.append(f"provider={provider or '?'}" if not model else f"{provider or '?'}/{model}")
    return " · ".join(parts)


def _failure_context_line(kind: str, data: Mapping[str, Any]) -> str | None:
    """Return a short, safe line for a failure's preceding-event context."""
    tool_status = _tool_status(data)
    if kind == "tool_event" and tool_status is not None and not tool_status:
        tool = data.get("tool") or data.get("tool_name")
        clean_tool = safe_bounded_text(tool, 72)
        if not clean_tool:
            return "tool failed"
        line = f"{clean_tool}: failed"
        for key in TOOL_DETAIL_KEYS:
            detail = _tool_detail_value(data.get(key))
            if detail:
                line += f" · {key}: {detail}"
        return sanitize_terminal_text(line)

    if kind == "timeout":
        phase = _event_field(data, "phase")
        return f"timeout: {phase}" if phase else "timeout"

    if kind == "restart_scheduled":
        count = data.get("restart_count")
        maximum = data.get("max_restarts")
        if type(count) is int and type(maximum) is int:
            return f"restart scheduled: {count}/{maximum}"
        return "restart scheduled"

    if kind == "usage_event":
        reason = _event_field(data, "failure_reason", limit=160)
        if reason:
            return f"provider call failed: {reason}"

    if kind == "protocol":
        detail = _event_field(data, "note", "error_type", limit=160)
        if detail:
            return f"protocol: {detail}"

    if kind == "log" and data.get("stream") == "worker-error":
        detail = _event_field(data, "message", "error_type", limit=160)
        if detail:
            return f"worker error: {detail}"
    return None


def _failure_cause(kind: str, data: Mapping[str, Any]) -> str | None:
    """Extract the most actionable failure cause from one terminal event."""
    cause: str | None = None
    for key in ("failure_reason", "reason", "message", "error"):
        value = data.get(key)
        if isinstance(value, str) and value.strip() and not is_private_runtime_text(value):
            cause = sanitize_terminal_text(value).strip()
            break
    maximum = data.get("max_restarts")
    if (
        kind == "worker_failed"
        and type(maximum) is int
        and maximum >= 0
        and cause
        and not cause.startswith("max_restarts (")
    ):
        cause = f"max_restarts ({maximum}): {cause}"
    if cause:
        return cause
    if kind == "result":
        status = data.get("status")
        if isinstance(status, str) and status:
            return sanitize_terminal_text(f"worker reported {status}")
    return sanitize_terminal_text(kind.replace("_", " ")) if kind else None


def _failure_summary(text: str) -> tuple[str | None, str | None] | None:
    """Parse a rendered result summary without exposing its detail twice."""
    clean = sanitize_terminal_text(text)
    if not clean:
        return None
    failed = bool(
        re.search(r"\bstatus=(?:error|failed|timeout)\b", clean)
        or re.search(r"\bplan_status=\{[^}]*\b(?:error|failed|timeout)\b", clean)
        or "plan_failures={" in clean
    )
    if not failed:
        return None

    task_id: str | None = None
    cause: str | None = None
    plan_failures = re.search(r"\bplan_failures=\{([^}]*)\}", clean)
    if plan_failures is not None:
        pair = re.search(r"([^,\s:{}]+)\s*:\s*(['\"])(.*?)\2", plan_failures.group(1))
        if pair is not None:
            task_id = safe_bounded_text(pair.group(1), 72)
            cause = pair.group(3)

    if task_id is None:
        task_match = re.search(r"\btask(?:_id)?=([^\s]+)", clean)
        if task_match is not None:
            task_id = safe_bounded_text(task_match.group(1).strip("'\""), 72)
    if cause is None:
        reason = re.search(r"\b(?:failure_reason|reason)=((['\"])(.*?)\2|[^\s]+)", clean)
        if reason is not None:
            cause = reason.group(3) if reason.group(3) is not None else reason.group(1)
            if cause is not None:
                cause = cause.strip("'\"")
    if cause:
        cause = sanitize_terminal_text(cause).strip()
        if is_private_runtime_text(cause):
            cause = None
    return task_id, cause or None


class Transcript:
    """Bounded semantic transcript for the current interactive frontend."""

    def __init__(self, *, max_entries: int = 160) -> None:
        if max_entries < 8:
            raise ValueError("max_entries must be at least 8")
        self._entries: deque[TranscriptEntry] = deque(maxlen=max_entries)
        self._stream_role: str | None = None
        self._stream_text = ""
        self._stream_message_id: str | None = None
        self._stream_truncated = False
        self._stream_tool_key: str | None = None
        self._stream_owner_task_id: str | None = None
        self._stream_tool_name: str | None = None
        self._turn_serial = 0
        self._turn_by_task: dict[str, int] = {}
        self._failure_context: dict[tuple[str, int | None, int], list[str]] = {}
        self._failure_blocks: dict[tuple[str, int | None, int], _FailureBlock] = {}
        self._failure_order: deque[tuple[str, int | None, int]] = deque()
        self._tool_failure_key: int | None = None
        self._tool_failure_count = 0
        self._tool_error_total = 0
        self._tool_count = 0
        self._turn_tool_count = 0
        self._last_tool_name: str | None = None
        self._last_tool_duration_ms: int | float | None = None
        self._tool_details_expanded = False
        self._last_event_task_id: str | None = None
        self._last_event_metadata: dict[str, str] = {}

    @property
    def capacity(self) -> int:
        """Maximum retained transcript entries."""
        return self._entries.maxlen or 160

    @property
    def streaming_tool_name(self) -> str | None:
        return self._stream_tool_name

    @property
    def streaming_owner_task_id(self) -> str | None:
        return self._stream_owner_task_id

    @property
    def entries(self) -> tuple[TranscriptEntry, ...]:
        return tuple(self._entries)

    def clear(self) -> None:
        self._entries.clear()
        self._clear_stream()
        self._turn_serial = 0
        self._turn_by_task.clear()
        self._failure_context.clear()
        self._failure_blocks.clear()
        self._failure_order.clear()
        self._tool_failure_key = None
        self._tool_failure_count = 0
        self._tool_error_total = 0
        self._tool_count = 0
        self._turn_tool_count = 0
        self._last_tool_name = None
        self._last_tool_duration_ms = None
        self._last_event_task_id = None
        self._last_event_metadata.clear()

    @property
    def tool_details_expanded(self) -> bool:
        """Whether tool command/output details are shown instead of compact lines."""
        return self._tool_details_expanded

    def toggle_tool_details(self) -> bool:
        """Toggle the presentation-only expand-all tool detail view."""
        self._tool_details_expanded = not self._tool_details_expanded
        return self._tool_details_expanded

    def add(self, role: str, text: str) -> None:
        if role not in ROLE_LABELS:
            raise ValueError(f"unknown transcript role: {role}")
        clean = sanitize_terminal_text(text).strip("\n")
        if clean and not is_private_runtime_text(clean):
            self._entries.append(TranscriptEntry(role=role, text=clean))

    def user(self, text: str) -> None:
        self._turn_serial += 1
        self._turn_by_task.clear()
        self._tool_failure_key = None
        self._tool_failure_count = 0
        self._turn_tool_count = 0
        self._last_tool_name = None
        self._last_tool_duration_ms = None
        self._last_event_task_id = None
        self._last_event_metadata.clear()
        self._clear_stream()
        self.add("user", text)

    def assistant(self, text: str) -> None:
        self.add("assistant", text)

    def system(self, text: str) -> None:
        clean = sanitize_terminal_text(text).strip("\n")
        if (
            clean.startswith("queued:")
            and self._entries
            and self._entries[-1].role == "system"
            and self._entries[-1].text == clean
        ):
            return
        self.add("system", text)

    def error(self, text: str) -> None:
        self.add("error", text)

    @property
    def streaming_text(self) -> str:
        """The bounded in-flight model text, if a turn is still generating."""
        return self._stream_text

    @property
    def streaming_role(self) -> str | None:
        return self._stream_role

    @property
    def streaming_key(self) -> str | None:
        """Return the identity of the in-flight stream, when one is known."""
        return self._stream_tool_key or self._stream_message_id

    @property
    def tool_error_count(self) -> int:
        """Return routine tool failures observed during this session."""
        return self._tool_error_total

    @property
    def current_tool_error_count(self) -> int:
        """Return routine tool failures observed in the current turn."""
        return self._tool_failure_count

    @property
    def tool_count(self) -> int:
        """Return tool calls observed during this session."""
        return self._tool_count

    @property
    def current_tool_count(self) -> int:
        """Return tool calls observed in the current turn."""
        return self._turn_tool_count

    @property
    def last_tool_name(self) -> str | None:
        return self._last_tool_name

    @property
    def last_tool_duration_ms(self) -> int | float | None:
        return self._last_tool_duration_ms

    @property
    def status_metadata(self) -> Mapping[str, str]:
        """Return the latest safe event metadata for the transient status row."""
        return self._last_event_metadata

    @property
    def status_task_id(self) -> str | None:
        return self._last_event_task_id

    @staticmethod
    def _event_tool(data: Mapping[str, Any]) -> str | None:
        # ``tool=None`` is a deliberate wire signal (a heartbeat that reports
        # the next provider phase, not a completed tool) and must clear the
        # previous tool instead of being ignored like an absent key.
        if "tool" not in data and "tool_name" not in data:
            return None
        value = data.get("tool")
        if value is None:
            value = data.get("tool_name")
        if value is None:
            return ""
        return safe_bounded_text(value, 72) or ""

    @staticmethod
    def _event_tool_id(data: Mapping[str, Any]) -> str | None:
        """Return the wire identity for one tool stream when it is present."""
        for key in ("tool_call_id", "tool_id", "call_id", "request_id", "id"):
            value = data.get(key)
            tool_id = safe_bounded_text(value, 72)
            if tool_id:
                return tool_id
        return None

    def _clear_stream(self) -> None:
        self._stream_role = None
        self._stream_text = ""
        self._stream_message_id = None
        self._stream_truncated = False
        self._stream_tool_key = None
        self._stream_owner_task_id = None
        self._stream_tool_name = None

    def _commit_stream(self) -> None:
        if (
            self._stream_role is not None
            and self._stream_text
            and not is_private_runtime_text(self._stream_text)
        ):
            text = self._stream_text
            if self._stream_role == "tool" and self._stream_tool_name:
                text = f"[{self._stream_tool_name}] {text}"
            self._entries.append(
                TranscriptEntry(
                    role=self._stream_role,
                    text=sanitize_terminal_text(text).strip("\n"),
                    owner_task_id=self._stream_owner_task_id,
                )
            )
        self._clear_stream()

    def _bounded_stream_text(self, text: str) -> str:
        if len(text) <= STREAM_TEXT_LIMIT:
            self._stream_truncated = False
            return text
        self._stream_truncated = True
        return "…\n" + text[-(STREAM_TEXT_LIMIT - 2) :]

    def _append_response_chunk(
        self, role: str, text: str, *, stream_key: str | None = None
    ) -> None:
        """Append one bounded durable response frame to normal timeline history.

        Durable response chunks are already split by the
        supervisor.  Keep their frame boundaries instead of joining them into
        the 16 KiB transient stream tail; the transcript deque still bounds
        total retained memory.
        """
        try:
            if len(text.encode("utf-8")) > RESPONSE_CHUNK_LIMIT_BYTES:
                return
        except UnicodeEncodeError:
            return
        clean = sanitize_terminal_text(text)
        if not clean or is_private_runtime_text(clean):
            return
        self._append_response_entry(role, clean, stream_key=stream_key)

    def _append_response_entry(
        self, role: str, text: str, *, stream_key: str | None = None
    ) -> None:
        if self._stream_role == "tool":
            self._commit_stream()
        elif self._stream_role is not None:
            # A durable response is canonical for its assistant stream. Keep a
            # concurrent unrelated stream instead of dropping its transient
            # text when response identities overlap in one replayed turn.
            same_stream = stream_key is None or self._stream_message_id == stream_key
            if role == "assistant" and not same_stream:
                self._commit_stream()
            else:
                self._clear_stream()
        self._entries.append(TranscriptEntry(role=role, text=text))

    def append_validated_response(self, text: str, *, stream_key: str | None = None) -> None:
        """Append one supervisor-validated durable response prefix to history."""
        clean = sanitize_terminal_text(text)
        if clean and not is_private_runtime_text(clean):
            self._append_response_entry("assistant", clean, stream_key=stream_key)

    def _update_stream(
        self,
        role: str,
        text: str,
        *,
        append: bool,
        message_id: str | None,
        tool_key: str | None = None,
        owner_task_id: str | None = None,
        tool_name: str | None = None,
    ) -> None:
        if self._stream_role != role or (
            message_id is not None
            and self._stream_message_id is not None
            and message_id != self._stream_message_id
        ):
            self._commit_stream()
        elif tool_key is not None and tool_key != self._stream_tool_key:
            # Tool output streams are per-tool: a second tool's first delta
            # commits the previous tool's tail so history can never hold a
            # cross-tool mixture ("OLD-ANEW-B").
            self._commit_stream()
        self._stream_role = role
        self._stream_message_id = message_id
        self._stream_tool_key = tool_key
        self._stream_owner_task_id = owner_task_id
        self._stream_tool_name = tool_name

        current = self._stream_text
        if not current:
            merged = text
        elif text == current or (append and current.endswith(text)):
            merged = current
        elif text.startswith(current):
            # Some transports call a cumulative snapshot a delta.  Prefer the
            # longer snapshot so a redraw never duplicates the existing tail.
            merged = text
        elif not append:
            merged = text
        else:
            merged = current + text
        self._stream_text = self._bounded_stream_text(sanitize_terminal_text(merged))

    def finish_stream(self, final_text: str | None = None) -> None:
        """Commit the active stream and optionally replace it with final text."""
        current = self._stream_text
        role = self._stream_role
        tool_name = self._stream_tool_name
        owner_task_id = self._stream_owner_task_id
        truncated = self._stream_truncated
        self._clear_stream()
        final = (
            sanitize_terminal_text(final_text).strip("\n") if isinstance(final_text, str) else ""
        )
        if final and is_private_runtime_text(final):
            return
        summary_failure = _failure_summary(final) if final else None
        if summary_failure is not None:
            task_id, cause = summary_failure
            self._record_failure(task_id, None, cause)
            # The detailed task/cause/context is already in the red failure
            # block. Never render the worker's failure summary as model text.
            return
        if not final:
            if current and role is not None and not is_private_runtime_text(current):
                text = f"[{tool_name}] {current}" if role == "tool" and tool_name else current
                self._entries.append(
                    TranscriptEntry(role=role, text=text, owner_task_id=owner_task_id)
                )
            return
        if current and role == "assistant" and not truncated:
            if final.startswith(current) or current.startswith(final):
                final = final if len(final) >= len(current) else current
            elif current != final:
                final = f"{current}\n{final}"
        elif current and role is not None:
            if not is_private_runtime_text(current):
                text = f"[{tool_name}] {current}" if role == "tool" and tool_name else current
                self._entries.append(
                    TranscriptEntry(role=role, text=text, owner_task_id=owner_task_id)
                )
        self.assistant(final)

    def _failure_key(self, task_id: str | None, turn: int | None) -> tuple[str, int | None, int]:
        return task_id or "?", turn, self._turn_serial

    def _remember_turn(self, task_id: str | None, turn: int | None) -> None:
        if task_id is not None and turn is not None:
            self._turn_by_task[task_id] = turn

    def _context_key(self, task_id: str | None, turn: int | None) -> tuple[str, int | None, int]:
        if turn is None and task_id is not None:
            turn = self._turn_by_task.get(task_id)
        return self._failure_key(task_id, turn)

    def _failure_block_for(
        self, task_id: str | None, turn: int | None
    ) -> tuple[tuple[str, int | None, int], _FailureBlock] | None:
        key = self._context_key(task_id, turn)
        block = self._failure_blocks.get(key)
        if block is not None:
            return key, block
        wanted = task_id or "?"
        for candidate_key in reversed(self._failure_order):
            candidate = self._failure_blocks.get(candidate_key)
            if (
                candidate is not None
                and candidate_key[2] == self._turn_serial
                and candidate.task_id == wanted
            ):
                return candidate_key, candidate
        return None

    @staticmethod
    def _selected_failure_context(context: list[str]) -> list[str]:
        relevant = [
            line for line in context if "failed" in line.lower() or "timeout" in line.lower()
        ]
        selected = relevant if relevant else context
        return selected[-3:]

    def _failure_text(self, block: _FailureBlock) -> str:
        lines = [
            "turn failed",
            f"task_id={block.task_id}",
            f"cause={block.cause or 'unknown failure'}",
        ]
        lines.extend(
            f"{FAILURE_CONTEXT_PREFIX}{line}"
            for line in self._selected_failure_context(block.context)
        )
        return "\n".join(lines)

    def _remember_tool_failure(
        self,
        task_id: str | None,
        turn: int | None,
        tool: Any,
    ) -> None:
        del turn
        self._tool_error_total += 1
        key = self._turn_serial
        if self._tool_failure_key != key:
            self._tool_failure_key = key
            self._tool_failure_count = 0
        self._tool_failure_count += 1
        name = safe_bounded_text(tool, 72) or "tool"
        self._entries.append(
            TranscriptEntry(
                role="tool",
                text=f"{name}: failed",
                tool_name=name,
                tool_ok=False,
                owner_task_id=task_id,
            )
        )

    def _remember_tool_activity(self, tool: Any, duration: int | float | None) -> None:
        self._tool_count += 1
        self._turn_tool_count += 1
        self._last_tool_name = safe_bounded_text(tool, 72) or "tool"
        self._last_tool_duration_ms = duration

    def _clear_tool_failure_notice(self, task_id: str | None, turn: int | None) -> None:
        del task_id, turn
        self._tool_failure_key = None
        self._tool_failure_count = 0

    @staticmethod
    def _prefer_failure_cause(current: str | None, candidate: str | None) -> bool:
        if not candidate or not current or candidate == current:
            return bool(candidate) and not current
        if current.startswith("worker reported "):
            return True
        return candidate.startswith("max_restarts (") and not current.startswith("max_restarts (")

    def _refresh_failure_entry(self, block: _FailureBlock) -> None:
        entry = TranscriptEntry(role="error", text=self._failure_text(block))
        if block.entry is not None:
            for index, current in enumerate(self._entries):
                if current is block.entry:
                    self._entries[index] = entry
                    block.entry = entry
                    return
        self._entries.append(entry)
        block.entry = entry

    def _record_failure(
        self,
        task_id: str | None,
        turn: int | None,
        cause: str | None,
    ) -> None:
        self._clear_tool_failure_notice(task_id, turn)
        found = self._failure_block_for(task_id, turn)
        if found is None:
            key = self._context_key(task_id, turn)
            block = _FailureBlock(
                task_id=key[0],
                turn=key[1],
                cause=cause,
                context=list(self._failure_context.get(key, ())),
            )
            self._failure_blocks[key] = block
            self._failure_order.append(key)
            while len(self._failure_order) > FAILURE_BLOCK_LIMIT:
                expired = self._failure_order.popleft()
                self._failure_blocks.pop(expired, None)
                self._failure_context.pop(expired, None)
        else:
            key, block = found
            if self._prefer_failure_cause(block.cause, cause):
                block.cause = cause
            block.context = list(self._failure_context.get(key, block.context))
        self._refresh_failure_entry(block)

    def _remember_failure_context(self, task_id: str | None, turn: int | None, line: str) -> None:
        key = self._context_key(task_id, turn)
        context = self._failure_context.setdefault(key, [])
        if line not in context:
            context.append(line)
        if len(context) > 12:
            del context[:-12]
        found = self._failure_blocks.get(key)
        if found is not None:
            found.context = list(context)
            self._refresh_failure_entry(found)

    def _update_event_metadata(self, data: Mapping[str, Any]) -> None:
        metadata = _event_metadata(data)
        for name, keys in (
            ("provider", ("provider", "assigned_provider")),
            ("model", ("model",)),
            ("tool", ("tool", "tool_name")),
            ("cmd", ("cmd", "command")),
            ("path", ("path", "file_path", "paths")),
            ("elapsed", ("elapsed_s", "elapsed", "duration_ms")),
            ("rate", ("output_tokens_per_s", "tokens_per_s", "out_per_s")),
            ("phase", ("phase",)),
        ):
            if not any(key in data for key in keys):
                if name in {"tool", "cmd", "path", "elapsed"}:
                    self._last_event_metadata.pop(name, None)
                continue
            value = metadata.get(name)
            if value:
                self._last_event_metadata[name] = value
            else:
                self._last_event_metadata.pop(name, None)

    def _apply_stream_event(
        self,
        kind: str,
        record: Mapping[str, Any],
        data: Mapping[str, Any],
        task_id: str | None,
        *,
        suppress_assistant_stream: bool,
    ) -> bool:
        if kind == "tool_event" and self._stream_role == "tool":
            owner = task_id or "?"
            tool_name = self._event_tool(data) or ""
            tool_id = self._event_tool_id(data) or ""
            active_tool_key = f"{owner}:run:{tool_name}:{tool_id}"
            if self._stream_tool_key == active_tool_key:
                self._commit_stream()

        update = stream_update(record)
        if kind == "response_chunk":
            if update is not None:
                role, text, _, _ = update
                self._append_response_chunk(
                    role,
                    text,
                    stream_key=_response_stream_key(record),
                )
            return True
        if suppress_assistant_stream and update is not None and update[0] == "assistant":
            return False
        if update is None:
            return False
        role, text, append, message_id = update
        if role == "assistant":
            message_id = _response_stream_key(record) or message_id
        tool_key: str | None = None
        if role == "tool":
            # One stream identity per task/tool operation: concurrent
            # children running the same tool must never share one tail.
            owner = task_id or "?"
            tool_name = self._event_tool(data) or ""
            tool_id = self._event_tool_id(data) or ""
            phase = "end" if kind == "tool_event" else "run"
            tool_key = f"{owner}:{phase}:{tool_name}:{tool_id}"
        self._update_stream(
            role,
            text,
            append=append,
            message_id=message_id,
            tool_key=tool_key,
            owner_task_id=task_id if role == "tool" else None,
            tool_name=self._event_tool(data) if role == "tool" else None,
        )
        return False

    def _observe_tool_event(
        self, kind: str, data: Mapping[str, Any], task_id: str | None, turn: int | None
    ) -> None:
        tool = self._event_tool(data)
        ok = _tool_status(data)
        duration = _duration_ms(data.get("duration_ms"))
        self._remember_tool_activity(tool, duration)
        if ok is not None and not ok:
            context_line = _failure_context_line(kind, data)
            if context_line is not None:
                self._remember_failure_context(task_id, turn, context_line)
            self._remember_tool_failure(task_id, turn, tool)
            return
        if not tool:
            return
        text = sanitize_terminal_text(_tool_entry_text(data, tool, ok, duration)).strip("\n")
        if text:
            self._entries.append(
                TranscriptEntry(
                    role="tool",
                    text=text,
                    tool_name=tool,
                    tool_ok=ok,
                    duration_ms=duration,
                    owner_task_id=task_id,
                )
            )

    def _observe_child_event(
        self,
        kind: str,
        record: Mapping[str, Any],
        data: Mapping[str, Any],
        task_id: str | None,
        turn: int | None,
    ) -> bool:
        if kind in {"child_admitted", "child_rejected"}:
            message = f"{kind.replace('_', ' ')}: {_child_descriptor(record, data)}"
            reason = _event_field(data, "reason", limit=96)
            if reason:
                message += f" · {reason}"
            detail = _event_field(data, "message", limit=160)
            if detail:
                message += f" · {detail}"
            self.system(clip(message, 320))
            return True
        if kind in CHILD_START_KINDS and (
            data.get("child_task_id") is not None
            or data.get("parent_task_id") is not None
            or kind.startswith("child")
        ):
            self.system(clip(f"child task started: {_child_descriptor(record, data)}", 320))
            return True
        if kind in CHILD_RESULT_KINDS:
            status = _event_field(data, "status") or "done"
            message = f"child {_child_id(record, data)}: {status}"
            summary = _event_field(data, "summary", "failure_reason", "reason", limit=160)
            if summary:
                message += f" · {summary}"
            self.system(clip(message, 320))
            return True
        if kind == "child_failed":
            reason = _event_field(data, "reason", "failure_reason", limit=160)
            message = f"child {_child_id(record, data)} failed"
            if reason:
                message += f" · {reason}"
            self.system(clip(message, 320))
            self._remember_failure_context(task_id, turn, sanitize_terminal_text(message))
            return True
        return False

    def _observe_parent_or_context_event(
        self, kind: str, data: Mapping[str, Any], task_id: str | None
    ) -> bool:
        if kind in PARENT_WAIT_KINDS or (
            kind == "result" and (_event_field(data, "status") or "").casefold() == "suspended"
        ):
            child_count = _event_field(data, "child_count")
            message = "parent waiting for children"
            if task_id:
                message += f" · task={task_id}"
            if child_count:
                message += f" · children={child_count}"
            self.system(clip(message, 240))
            return True
        if kind in PARENT_RESUME_KINDS:
            child_count = _event_field(data, "child_count")
            message = "parent resumed"
            if task_id:
                message += f" · task={task_id}"
            if child_count:
                message += f" · children={child_count}"
            epoch = _event_field(data, "epoch")
            if epoch:
                message += f" · epoch={epoch}"
            self.system(clip(message, 240))
            return True
        if kind in {"context_epoch_advanced", "context_checkpoint"}:
            epoch = data.get("epoch")
            segments = data.get("summary_segments")
            message = f"context checkpoint · epoch={epoch if isinstance(epoch, int) else '?'}"
            if isinstance(segments, int):
                message += f" · summaries={segments}"
            self.system(message)
            return True
        return False

    def observe_event(
        self, record: Mapping[str, Any], *, suppress_assistant_stream: bool = False
    ) -> None:
        """Promote only operator-relevant runtime events into the transcript."""
        kind = record.get("kind")
        if not isinstance(kind, str):
            return
        data = event_data(record)
        task_id = _task_id(record, data)
        turn = _event_turn(data)
        self._remember_turn(task_id, turn)
        self._last_event_task_id = task_id
        self._update_event_metadata(data)

        if self._apply_stream_event(
            kind,
            record,
            data,
            task_id,
            suppress_assistant_stream=suppress_assistant_stream,
        ):
            return

        if kind == "tool_event":
            self._observe_tool_event(kind, data, task_id, turn)
            return
        if self._observe_child_event(kind, record, data, task_id, turn):
            return
        if self._observe_parent_or_context_event(kind, data, task_id):
            return

        context_line = _failure_context_line(kind, data)
        if context_line is not None:
            self._remember_failure_context(task_id, turn, context_line)

        failed_result = kind == "result" and data.get("status") in FAILURE_STATUSES
        if kind in FAILURE_EVENT_KINDS or failed_result:
            self._record_failure(task_id, turn, _failure_cause(kind, data))
            return

        if kind in {"merge_committed", "merge_published"}:
            sha = _event_field(data, "merge_sha", "commit", "sha", limit=12)
            self.system(f"repository integrated{f' · {sha}' if sha else ''}")
