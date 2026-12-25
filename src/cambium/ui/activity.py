"""Project live event activity into a compact status description."""

from __future__ import annotations

import math
import time
from collections.abc import Mapping
from typing import Any

from ..event_replay import is_recoverable_merge_failure
from ..textutil import sanitize_terminal_text
from .event_kinds import (
    ACTIVITY_PHASE_GLYPHS,
    ACTIVITY_TAIL_MAX_CHARS,
    ACTIVITY_TOOL_NAME_LIMIT,
    ACTIVITY_TOOL_PREVIEW_LIMIT,
    CACHE_HIT_LABEL,
    CACHE_MISS_LABEL,
    COOLDOWN_STATUSES,
    FAILURE_EVENT_KINDS,
    FAILURE_STATUSES,
    FIRST_TOKEN_KINDS,
    SPINNER_FRAMES,
    STALL_AFTER_S,
    TOOL_END_KINDS,
    TOOL_PHASE_ENDS,
    TOOL_PHASE_STARTS,
    TOOL_START_KINDS,
    TURN_DONE_KINDS,
    TURN_ERROR_KINDS,
)
from .formatting import clip, fmt_secs
from .transcript import (
    event_data,
    event_tool_id,
    is_private_runtime_text,
    safe_bounded_text,
    stream_update,
)

_FINAL_STATUS = {"DONE": "✓ DONE", "ERROR": "✗ ERROR", "IDLE": "IDLE"}
_NON_TERMINAL_FAILURE_KINDS = frozenset({"child_failed", "compaction_failed"})


def _activity_tail(value: Any) -> str:
    if not isinstance(value, str):
        return ""
    clean = sanitize_terminal_text(value, single_line=True).strip()
    if is_private_runtime_text(clean):
        return ""
    return clip(clean, ACTIVITY_TAIL_MAX_CHARS) if clean else ""


class ActivityState:
    """Small mutable view of the work currently keeping a turn busy."""

    def __init__(self, *, root_task_id: str = "interactive-main") -> None:
        self._root_task_id = root_task_id
        self._reset(None)

    def _reset(self, started_at: float | None) -> None:
        self._active = started_at is not None
        self._finished = False
        self._state = "WAITING" if self._active else "IDLE"
        self._turn_started_at = started_at if started_at is not None else 0.0
        self._spinner_index = 0
        self._responding = False
        self._stream_tokens = 0
        self._stream_rate = 0.0
        self._cooldown: tuple[str | None, float | None] | None = None
        self._provider: str | None = None
        self._model: str | None = None
        self._cache_hit: bool | None = None
        self._next_tool_id = 0
        self._tools: dict[str, tuple[str, float]] = {}
        self._heartbeat_tool: tuple[str, float] | None = None
        self._heartbeat_phase: str | None = None
        self._heartbeat_tail = ""
        self._last_progress_at = self._turn_started_at
        self._progress_signature: tuple[Any, ...] | None = None

    @property
    def active(self) -> bool:
        return self._active

    @property
    def state(self) -> str:
        """Return the explicit operator-facing turn state."""
        return self._state

    def start(self, *, now: float | None = None) -> None:
        """Start a fresh turn clock and reset any previous in-flight work."""
        self._reset(time.monotonic() if now is None else now)

    def stop(self) -> None:
        """Stop the line without leaving stale tool state for a later turn."""
        self._active = False
        self._finished = True
        if self._state not in {"DONE", "ERROR"}:
            self._state = "IDLE"
        self._responding = False
        self._tools.clear()
        self._heartbeat_tool = None

    def complete(self, *, succeeded: bool = True) -> None:
        self._state = "DONE" if succeeded else "ERROR"
        self.stop()

    def cancel(self) -> None:
        self._state = "IDLE"
        self.stop()

    def status_line(self) -> str:
        """Return a final status label suitable for the bottom status pane."""
        label = _FINAL_STATUS.get(self._state)
        return label if label is not None else self.render()

    @staticmethod
    def _tool_name(data: Mapping[str, Any]) -> str:
        for key in ("tool", "tool_name", "name"):
            value = data.get(key)
            clean = safe_bounded_text(value, 72)
            if clean:
                return clean
        function = data.get("function")
        if isinstance(function, Mapping):
            value = function.get("name")
            clean = safe_bounded_text(value, 72)
            if clean:
                return clean
        return "tool"

    @staticmethod
    def _phase(data: Mapping[str, Any]) -> str | None:
        for key in ("phase", "state", "status", "event"):
            value = data.get(key)
            if isinstance(value, str) and value:
                return value.lower().replace("_", "-")
        return None

    def _is_tool_start(self, kind: str, data: Mapping[str, Any]) -> bool:
        phase = self._phase(data)
        if kind in TOOL_START_KINDS:
            return True
        return phase in TOOL_PHASE_STARTS and kind.startswith("tool")

    def _is_tool_end(self, kind: str, data: Mapping[str, Any]) -> bool:
        phase = self._phase(data)
        if kind == "tool_event":
            error = data.get("error")
            has_error = isinstance(error, str) and bool(error)
            return (
                isinstance(data.get("ok"), bool)
                or isinstance(data.get("duration_ms"), int | float)
                or has_error
                or phase in TOOL_PHASE_ENDS
            )
        if kind in TOOL_END_KINDS:
            return phase not in TOOL_PHASE_STARTS
        return phase in TOOL_PHASE_ENDS and kind.startswith("tool")

    def _mark_progress(self, signature: tuple[Any, ...], now: float) -> None:
        if signature != self._progress_signature:
            self._progress_signature = signature
            self._last_progress_at = now

    def _start_tool(self, data: Mapping[str, Any], now: float) -> None:
        tool_id = event_tool_id(data)
        if tool_id is None:
            self._next_tool_id += 1
            key = f"anonymous:{self._next_tool_id}"
        else:
            key = f"id:{tool_id}"
        tool_name = self._tool_name(data)
        self._tools[key] = (tool_name, now)
        self._responding = False
        self._mark_progress(("tool", tool_name), now)

    def _finish_tool(self, data: Mapping[str, Any], now: float) -> None:
        tool_id = event_tool_id(data)
        normalized_name = self._tool_name(data)
        if tool_id is not None:
            key, label = f"id:{tool_id}", tool_id
        else:
            label = normalized_name
            key = next(
                (
                    k
                    for k in reversed(self._tools)
                    if self._tools[k][0] == normalized_name and not k.startswith("id:")
                ),
                "",
            )
        removed = self._tools.pop(key, None) is not None
        had_heartbeat = self._heartbeat_tool is not None
        self._heartbeat_tool = None
        if not removed and not had_heartbeat:
            return
        self._responding = False
        if not self._tools:
            self._state = "WAITING"
        self._mark_progress(("tool-finished", label), now)

    def _render_multiple_tools(self, current: float) -> str:
        tools = tuple(reversed(self._tools.values()))
        parts = [f"TOOLS · {len(tools)} running"]
        for tool_name, started_at in tools[:ACTIVITY_TOOL_PREVIEW_LIMIT]:
            name = clip(sanitize_terminal_text(tool_name), ACTIVITY_TOOL_NAME_LIMIT)
            elapsed = fmt_secs(max(0.0, current - started_at))
            parts.append(f"{name} {elapsed}")
        omitted = len(tools) - ACTIVITY_TOOL_PREVIEW_LIMIT
        if omitted > 0:
            parts.append(f"+{omitted} more")
        return " · ".join(parts)

    @staticmethod
    def _number(data: Mapping[str, Any], *keys: str) -> float | None:
        usage = data.get("usage")
        for source in (data, usage):
            if not isinstance(source, Mapping):
                continue
            for key in keys:
                value = source.get(key)
                if isinstance(value, bool) or not isinstance(value, int | float):
                    continue
                try:
                    number = float(value)
                except (OverflowError, ValueError):
                    continue
                if math.isfinite(number) and number >= 0:
                    return number
        return None

    def _observe_provider(self, data: Mapping[str, Any]) -> None:
        if provider := safe_bounded_text(data.get("provider"), 96):
            self._provider = provider
        if model := safe_bounded_text(data.get("model"), 96):
            self._model = model
        cache_hit = data.get("provider_cache_hit")
        if type(cache_hit) is bool:
            self._cache_hit = cache_hit

    def _observe_cooldown(self, data: Mapping[str, Any]) -> None:
        status = data.get("request_rate_status")
        if not isinstance(status, str):
            return
        normalized = status.casefold().replace(" ", "_")
        if normalized in COOLDOWN_STATUSES:
            retry_after = self._number(data, "retry_after_s")
            provider = data.get("provider") or data.get("assigned_provider")
            self._cooldown = (
                safe_bounded_text(provider, 96),
                retry_after,
            )
        else:
            self._cooldown = None

    def _observe_stream_rate(
        self,
        data: Mapping[str, Any],
        text: str,
        event_now: float,
    ) -> None:
        direct_rate = self._number(
            data,
            "output_tokens_per_s",
            "tokens_per_s",
            "out_per_s",
        )
        if direct_rate is not None:
            self._stream_rate = direct_rate
        else:
            tokens = self._number(data, "output_tokens", "completion_tokens")
            self._stream_tokens += int(tokens if tokens is not None else max(1, len(text) // 4))
            elapsed = max(0.001, event_now - self._turn_started_at)
            self._stream_rate = self._stream_tokens / elapsed

    def _observe_heartbeat(self, data: Mapping[str, Any], event_now: float) -> None:
        phase = data.get("phase")
        tool = data.get("tool")
        if phase == "waiting" and type(data.get("provider_cache_hit")) is not bool:
            # A new provider attempt has no cache result yet. Do not carry the
            # previous request's HIT/MISS into this one.
            self._cache_hit = None
        if isinstance(tool, str) and tool.strip():
            tool_name = sanitize_terminal_text(tool).strip() or "tool"
            if self._heartbeat_tool is None or self._heartbeat_tool[0] != tool_name:
                self._heartbeat_tool = (tool_name, event_now)
        else:
            self._heartbeat_tool = None
        phase = phase.casefold().replace("_", "-") if isinstance(phase, str) else None
        if phase not in ACTIVITY_PHASE_GLYPHS:
            self._heartbeat_phase = None
            self._heartbeat_tail = ""
            self._mark_progress(("heartbeat", None, self._heartbeat_tool), event_now)
            self._state = "RUNNING" if self._heartbeat_tool is not None else "WAITING"
            self._responding = False
            return
        self._heartbeat_phase = phase
        self._heartbeat_tail = _activity_tail(data.get("tail"))
        revision = data.get("phase_revision")
        revision = revision if type(revision) is int else None
        self._mark_progress(
            ("heartbeat", phase, revision, self._heartbeat_tool, self._heartbeat_tail), event_now
        )
        self._state = "STREAMING" if phase == "streaming" else "WAITING"
        if self._heartbeat_tool is not None:
            self._state = "RUNNING"
        self._responding = phase == "streaming"

    @staticmethod
    def _event_task_id(record: Mapping[str, Any], data: Mapping[str, Any]) -> str | None:
        for value in (record.get("task_id"), data.get("task_id")):
            if isinstance(value, str) and value:
                return value
        return None

    def _is_root_or_session_event(self, record: Mapping[str, Any], data: Mapping[str, Any]) -> bool:
        task_id = self._event_task_id(record, data)
        return task_id is None or task_id == self._root_task_id

    def _enter_suspended(self) -> None:
        self._state = "SUSPENDED"
        self._responding = False
        self._cooldown = None
        self._tools.clear()
        self._heartbeat_tool = None
        self._heartbeat_phase = None
        self._heartbeat_tail = ""

    def _observe_terminal_event(
        self, kind: str, record: Mapping[str, Any], data: Mapping[str, Any]
    ) -> bool:
        if not self._is_root_or_session_event(record, data):
            return False
        if kind in _NON_TERMINAL_FAILURE_KINDS:
            return True
        if is_recoverable_merge_failure(kind, data):
            return True
        if kind == "session_ended":
            if self._event_task_id(record, data) is not None:
                return False
            session_status = data.get("session_status")
            results = data.get("results")
            root_failed = (
                isinstance(results, Mapping) and results.get(self._root_task_id) in FAILURE_STATUSES
            )
            if session_status in FAILURE_STATUSES or root_failed:
                self.complete(succeeded=False)
            elif session_status == "cancelled":
                self.cancel()
            else:
                self.complete(succeeded=True)
            return True
        if kind in TURN_ERROR_KINDS or kind in FAILURE_EVENT_KINDS:
            self.complete(succeeded=False)
            return True
        if kind in TURN_DONE_KINDS:
            status = data.get("status")
            if status in FAILURE_STATUSES:
                self.complete(succeeded=False)
            elif status == "suspended":
                self._enter_suspended()
            else:
                self.complete(succeeded=True)
            return True
        return False

    def _observe_stream_event(
        self, kind: str, record: Mapping[str, Any], data: Mapping[str, Any], event_now: float
    ) -> None:
        update = stream_update(record)
        if update is not None and update[0] == "assistant" and update[1]:
            if self._heartbeat_phase != "streaming":
                self._heartbeat_tail = ""
            self._responding = True
            self._state = "STREAMING"
            self._heartbeat_phase = "streaming"
            self._heartbeat_tool = None
            self._mark_progress(("assistant", update[1][-80:]), event_now)
            self._observe_stream_rate(data, update[1], event_now)
        elif update is not None and update[0] == "tool" and update[1]:
            tool_name = self._tool_name(data)
            if not any(name == tool_name for name, _started in self._tools.values()):
                self._start_tool(data, event_now)
            self._state = "RUNNING"
            self._responding = False
            self._mark_progress(("tool-output", tool_name, update[1][-80:]), event_now)
        elif kind in FIRST_TOKEN_KINDS:
            self._state = "STREAMING"
            self._responding = True
            self._heartbeat_phase = "streaming"
            self._heartbeat_tool = None
            self._heartbeat_tail = ""
            self._mark_progress(("first-token",), event_now)

    def observe_event(self, record: Mapping[str, Any], *, now: float | None = None) -> None:
        """Fold one synthetic or durable event into the activity view."""
        if not self._active:
            if self._finished:
                return
            self.start(now=now)
        kind = record.get("kind")
        if not isinstance(kind, str):
            return
        data = event_data(record)
        event_now = time.monotonic() if now is None else now
        is_root = self._is_root_or_session_event(record, data)
        if not is_root:
            return
        self._observe_provider(data)
        self._observe_cooldown(data)

        if self._is_tool_start(kind, data):
            self._start_tool(data, event_now)
            return
        if self._is_tool_end(kind, data):
            self._finish_tool(data, event_now)
            return
        if kind in {"task_suspended", "compaction_paused"}:
            self._enter_suspended()
            return
        if kind in {"context_resume", "ready", "run_task"} and self._state == "SUSPENDED":
            self._state = "WAITING"
            self._mark_progress((kind,), event_now)
            return
        if self._observe_terminal_event(kind, record, data):
            return
        if kind == "heartbeat":
            self._observe_heartbeat(data, event_now)
            return
        self._observe_stream_event(kind, record, data, event_now)

    def _render_tool_row(
        self, current: float, quiet_for: float, spinner: str, turn_elapsed: float
    ) -> str | None:
        if len(self._tools) >= 2:
            label = self._render_multiple_tools(current)
        else:
            tool = self._heartbeat_tool or next(reversed(self._tools.values()), None)
            if tool is None:
                return None
            tool_name, started_at = tool
            elapsed = fmt_secs(max(0.0, current - started_at))
            label = f"TOOL · {sanitize_terminal_text(tool_name)} {elapsed}"
        if quiet_for >= STALL_AFTER_S:
            label += f" · no output {fmt_secs(quiet_for)}"
        return f"{spinner} {label} · turn {fmt_secs(turn_elapsed)}"

    def _render_phase_row(
        self,
        provider: str,
        owner: str,
        cache: str,
        turn_elapsed: float,
        quiet_for: float,
    ) -> str | None:
        if self._heartbeat_phase == "waiting":
            detail = self._heartbeat_tail
            if detail == "selecting provider":
                label = f"ROUTING · {fmt_secs(turn_elapsed)}"
            else:
                label = f"PROVIDER{owner} · waiting {fmt_secs(turn_elapsed)}"
                if detail and provider and detail.startswith(provider + " · "):
                    label += " · " + detail[len(provider) + 3 :]
            if quiet_for >= STALL_AFTER_S:
                label += f" · silent {fmt_secs(quiet_for)}"
            return f"{ACTIVITY_PHASE_GLYPHS['waiting']} {label}{cache}"
        if self._heartbeat_phase == "thinking":
            label = f"THINKING{owner} · {fmt_secs(turn_elapsed)}"
            if quiet_for >= STALL_AFTER_S:
                label += f" · stalled {fmt_secs(quiet_for)}"
            return f"{ACTIVITY_PHASE_GLYPHS['thinking']} {label}{cache}"
        if self._heartbeat_phase == "streaming" or self._state == "STREAMING" or self._responding:
            elapsed = max(0.001, turn_elapsed)
            rate = self._stream_rate or self._stream_tokens / elapsed
            label = f"STREAMING{owner} · {fmt_secs(turn_elapsed)}"
            if rate >= 0.1:
                label += f" · {rate:5.1f} tok/s"
            if quiet_for >= STALL_AFTER_S:
                label += f" · stalled {fmt_secs(quiet_for)}"
            if self._heartbeat_tail:
                label += f" · {self._heartbeat_tail}"
            return f"{ACTIVITY_PHASE_GLYPHS['streaming']} {label}{cache}"
        return None

    def render(self, *, now: float | None = None, advance: bool = False) -> str:
        """Render the concrete resource currently blocking or producing progress."""
        if not self._active:
            return ""
        if advance:
            self._spinner_index = (self._spinner_index + 1) % len(SPINNER_FRAMES)
        current = time.monotonic() if now is None else now
        turn_elapsed = max(0.0, current - self._turn_started_at)
        quiet_for = max(0.0, current - self._last_progress_at)
        spinner = SPINNER_FRAMES[self._spinner_index]

        tool_row = self._render_tool_row(current, quiet_for, spinner, turn_elapsed)
        if tool_row is not None:
            return tool_row

        if self._cooldown is not None:
            provider, retry_after = self._cooldown
            owner = f" · {provider}" if provider else ""
            delay = f" · retry {fmt_secs(retry_after)}" if retry_after is not None else ""
            return f"{spinner} COOLDOWN{owner}{delay} · turn {fmt_secs(turn_elapsed)}"

        provider = "/".join(part for part in (self._provider, self._model) if part)
        cache = (
            f" · {CACHE_HIT_LABEL}"
            if self._cache_hit is True
            else f" · {CACHE_MISS_LABEL}"
            if self._cache_hit is False
            else ""
        )
        owner = f" · {provider}" if provider else ""
        phase_row = self._render_phase_row(provider, owner, cache, turn_elapsed, quiet_for)
        if phase_row is not None:
            return phase_row

        if self._state in {"DONE", "ERROR"}:
            return _FINAL_STATUS[self._state]
        if self._state == "SUSPENDED":
            return f"{spinner} CHILDREN · waiting {fmt_secs(turn_elapsed)}"
        return f"{spinner} ORCHESTRATING · {fmt_secs(turn_elapsed)}"

    def tick(self, *, now: float | None = None) -> str:
        """Advance the spinner once and return the resulting row."""
        return self.render(now=now, advance=True)
