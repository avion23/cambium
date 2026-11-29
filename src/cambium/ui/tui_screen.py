"""Terminal I/O for the linear timeline; public presentation API."""

from __future__ import annotations

import os
import shutil
import signal
import threading
from dataclasses import dataclass, replace
from typing import Any, TextIO

from ..textutil import sanitize_terminal_text, terminal_display_width, terminal_grapheme_spans
from .activity import ActivityState
from .event_kinds import (
    ASSISTANT_STREAM_KINDS,
    CHILD_RESULT_KINDS,
    CHILD_START_KINDS,
    FAILURE_EVENT_KINDS,
    PARENT_RESUME_KINDS,
    PARENT_WAIT_KINDS,
    TOOL_STREAM_KINDS,
)
from .formatting import CLEAR_LINE, DIM_CYAN, clip, paint, role_color, safe_rendered
from .layout import entry_lines, render_markdown_lines, transcript_block_kind, transcript_blocks
from .status import render_quota_rows, status_line
from .terminal import supports_cursor_controls, terminal_color_depth
from .transcript import Transcript, TranscriptEntry

try:
    import readline as _readline
except ImportError:  # pragma: no cover - platform dependent
    _readline = None


def _suffix_prefix_overlap(previous: str, current: str) -> int:
    """Return the longest prefix of ``current`` matching ``previous``'s suffix."""
    if not previous or not current:
        return 0
    pattern = current
    prefix = [0] * len(pattern)
    for index in range(1, len(pattern)):
        length = prefix[index - 1]
        while length and pattern[index] != pattern[length]:
            length = prefix[length - 1]
        if pattern[index] == pattern[length]:
            length += 1
        prefix[index] = length

    length = 0
    for char in previous[-len(pattern) :]:
        while length and (length == len(pattern) or char != pattern[length]):
            length = prefix[length - 1]
        if char == pattern[length]:
            length += 1
    return length


def _stream_entry_content(entry: TranscriptEntry) -> str:
    """Return stream content without the presentation-only tool label."""
    text = entry.text
    if entry.role == "tool" and text.startswith("["):
        separator = text.find("] ")
        if separator > 0:
            return text[separator + 2 :]
    return text


@dataclass(frozen=True, slots=True)
class _TimelineRequest:
    snapshot: Any
    transcript: Transcript
    session_description: str
    branch_line: str
    cumulative_line: str
    input_label: str
    activity: str


class LinearTimeline:
    """Append-only primary-buffer terminal presentation.

    The terminal owns the timeline and its scrollback.  Only the final two
    rows are transient: one status row and one input row.  A redraw replaces
    those rows in place, then leaves the cursor on the input row so new output
    follows the terminal's normal bottom-scroll behaviour.
    """

    def __init__(self, stream: TextIO, *, enabled: bool = True) -> None:
        self.stream = stream
        # Keep the line renderer usable for direct draws to pipes and dumb
        # terminals, but reserve cursor choreography for terminals that expose
        # it explicitly.  The interactive TUI only constructs this class for
        # capable terminals; direct callers still get safe plain lines.
        self.enabled = bool(enabled)
        self._cursor_controls = self.enabled and supports_cursor_controls(stream)
        self.color = terminal_color_depth(stream) if self.enabled else 0
        self._entered = False
        self._previous_sigterm_handler: Any = None
        self._last_size = os.terminal_size((120, 40))
        self._input_active = False
        self._native_input = False
        self._input_owner: int | None = None
        self._input_prompt_label = "›"
        self._managed_input: tuple[str, int] = ("", 0)
        self._managed_input_active = False
        self._last_restored_input_text: str | None = None
        self._last_restored_input_label = "›"
        self._pending_draw: _TimelineRequest | None = None
        self._last_request: _TimelineRequest | None = None
        self._timeline_initialized = False
        self._last_history_entries: tuple[TranscriptEntry, ...] = ()
        self._last_stream_text = ""
        self._last_stream_role: str | None = None
        self._last_stream_key: str | None = None
        self._stream_emitted_text = ""
        self._last_status_line = ""
        self._last_rendered_width: int | None = None
        self._draw_in_flight = False
        self._show_detail = False

    @property
    def has_pending_draw(self) -> bool:
        return self._pending_draw is not None

    @property
    def input_prompt_label(self) -> str:
        return self._input_prompt_label

    @property
    def size(self) -> os.terminal_size:
        return self._last_size

    @property
    def show_detail(self) -> bool:
        return self._show_detail

    def toggle_detail(self) -> bool:
        """Toggle the denser single-row status suffix."""
        self._show_detail = not self._show_detail
        return self._show_detail

    def __enter__(self) -> LinearTimeline:
        if self.enabled and self._cursor_controls:
            self._previous_sigterm_handler = signal.getsignal(signal.SIGTERM)
            try:
                signal.signal(signal.SIGTERM, self._handle_sigterm)
            except (OSError, ValueError):
                self._previous_sigterm_handler = None
            self._entered = True
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        del exc_type, exc, traceback
        self.close()

    def _handle_sigterm(self, signum: int, frame: Any) -> None:
        del frame
        self.close()
        raise SystemExit(128 + signum)

    def close(self) -> None:
        # Restore process state before terminal writes, which can fail on disconnect.
        self._entered = False
        if self._previous_sigterm_handler is not None:
            try:
                signal.signal(signal.SIGTERM, self._previous_sigterm_handler)
            except (OSError, ValueError):
                pass
            self._previous_sigterm_handler = None
        if self.enabled and self._timeline_initialized:
            if self._input_active:
                self.hide_cursor(commit=True)
                # Hiding the managed draft releases the deferred-draw gate;
                # flush the latest timeline before leaving the terminal row.
                self.flush()
                self.stream.write("\r\n" if self._cursor_controls else "\n")
                self.stream.flush()
            else:
                self.flush()
                # Commit the blank input row and return to the next prompt or
                # shell line.  No alternate screen or full-frame cleanup is
                # needed because all history already belongs to scrollback.
                self.stream.write("\r\n" if self._cursor_controls else "\n")
                self.stream.flush()
            self._timeline_initialized = False

    def _stream_delta_rows(
        self,
        transcript: Transcript,
        width: int,
        previous_text: str,
        previous_role: str | None,
        previous_key: str | None,
        color: bool | int,
    ) -> tuple[tuple[tuple[str, str], ...], str]:
        text = transcript.streaming_text
        role = transcript.streaming_role
        key = transcript.streaming_key
        if not text or role is None:
            return (), ""

        same_stream = key == previous_key and role == previous_role
        emitted = self._stream_emitted_text if same_stream else ""
        if emitted and not text.startswith(emitted):
            # A bounded snapshot starts with an ellipsis and retains only the
            # stream tail.  Keep the already-emitted overlap out of scrollback
            # instead of replaying that retained tail after rollover.
            candidate = text[2:] if text.startswith("…\n") else text
            overlap = _suffix_prefix_overlap(emitted, candidate)
            if overlap:
                pending = candidate[overlap:]
            else:
                # An unrelated replacement is a new baseline.  Wait for a
                # complete line before appending it to normal scrollback.
                emitted = ""
                pending = text
        else:
            pending = text[len(emitted) :] if emitted else text
        newline = pending.rfind("\n")
        if newline < 0:
            # Keep partial words/lines out of scrollback. They are rendered
            # once the provider supplies a newline or commits the result.
            return (), emitted
        complete = pending[: newline + 1]
        rendered_complete = complete
        if role == "tool" and transcript.streaming_tool_name:
            rendered_complete = f"[{transcript.streaming_tool_name}] {complete}"
        rows = tuple(
            entry_lines(
                TranscriptEntry(
                    role=role,
                    text=rendered_complete,
                    owner_task_id=transcript.streaming_owner_task_id,
                ),
                width,
                color=color,
            )
        )
        return rows, emitted + complete

    @staticmethod
    def _entry_rows(
        entries: tuple[TranscriptEntry, ...], width: int, color: bool | int
    ) -> tuple[tuple[str, str], ...]:
        rows: list[tuple[str, str]] = []
        previous_kind = ""
        for block in transcript_blocks(entries, width, expanded=False, color=color):
            kind = transcript_block_kind(block)
            if rows and kind == "tool" and previous_kind != "tool":
                rows.append(("system", ""))
            rows.extend(block)
            previous_kind = kind
        return tuple(rows)

    @classmethod
    def _entry_delta_rows(
        cls,
        current: tuple[TranscriptEntry, ...],
        previous: tuple[TranscriptEntry, ...],
        width: int,
        color: bool | int,
    ) -> tuple[tuple[str, str], ...]:
        if current[: len(previous)] == previous:
            return cls._entry_rows(current[len(previous) :], width, color)
        maximum = min(len(previous), len(current))
        for size in range(maximum, 0, -1):
            if previous[-size:] == current[:size]:
                return cls._entry_rows(current[size:], width, color)
        return cls._entry_rows(current, width, color)

    def _input_line_text(self) -> str | None:
        if not self._input_active:
            return ""
        # The POSIX TerminalInput editor is event-loop managed even though its
        # caller marks the row ``native``.  Only the legacy readline path must
        # read editor-owned storage here.
        if self._managed_input_active:
            return sanitize_terminal_text(self._managed_input[0])
        if not self._native_input or _readline is None:
            return ""
        if self._input_owner != threading.get_ident():
            # Never inspect native editor storage from the event-loop thread.
            return None
        try:
            value = _readline.get_line_buffer()
        except (AttributeError, OSError, RuntimeError):
            return ""
        value = sanitize_terminal_text(value)
        if value.endswith("\n"):
            return ""
        return value.replace("\r", " ").replace("\n", " ").replace("\t", " ")

    def _restore_input_line(self, text: str, *, force: bool = False) -> None:
        if not self._input_active:
            return
        managed = getattr(self, "_managed_input", None)
        cursor = managed[1] if managed is not None and self._managed_input_active else len(text)
        label = sanitize_terminal_text(self._input_prompt_label)
        if "\n" in text:
            label += f" {text.count(chr(10), 0, cursor) + 1}/{text.count(chr(10)) + 1}"
            start = text.rfind("\n", 0, cursor) + 1
            end = text.find("\n", cursor)
            text, cursor = text[start : len(text) if end < 0 else end], cursor - start

        def display(value: str) -> str:
            return (sanitize_terminal_text(value).replace("\r", " ")
                    .replace("\n", "↵").replace("\t", " "))

        before = display(text[:cursor])
        text = display(text)
        cursor = len(before)
        room = max(1, self._last_size.columns - terminal_display_width(label) - 3)
        spans = terminal_grapheme_spans(text)
        # The editor normally keeps the cursor on a grapheme boundary. Clamp
        # defensively when display sanitization changes a code-point index.
        cursor = min(cursor, len(text))
        for span_start, span_end, _span_width in spans:
            if span_start < cursor < span_end:
                cursor = span_start
                break
        start, cells = cursor, 0
        for span_start, span_end, span_width in reversed(spans):
            if span_end > cursor:
                continue
            if cells + span_width >= room - 1:
                break
            start = span_start
            cells += span_width
        marker = "‹" if start else ""
        rendered = clip(marker + text[start:], room)
        cursor_cells = terminal_display_width(marker + text[start:cursor])
        if (
            not force
            and self._last_restored_input_text == text
            and self._last_restored_input_label == label
        ):
            return
        if not self._cursor_controls:
            # Without cursor addressing, input is line-oriented.  Keep each
            # draft readable and avoid carriage-return/erase sequences.
            self.stream.write(f"{label} {rendered}\n")
            self._last_restored_input_text = text
            self._last_restored_input_label = label
            return
        self.stream.write(f"\r{CLEAR_LINE}{label} {rendered}")
        back = terminal_display_width(rendered) - cursor_cells
        if back > 0:
            self.stream.write(f"\x1b[{back}D")
        self._last_restored_input_text = text
        self._last_restored_input_label = label

    def _write_input_blank(self) -> None:
        if not self._cursor_controls:
            return
        self.stream.write(f"\r{CLEAR_LINE}")

    def _move_to_status(self) -> None:
        if self._cursor_controls and self._timeline_initialized:
            self.stream.write("\r\x1b[1A")

    def _write_status_and_input(self, status: str, input_text: str = "") -> None:
        rendered = paint(status, DIM_CYAN, self.color)
        if self._cursor_controls:
            self.stream.write(f"\r{CLEAR_LINE}{rendered}\n")
        else:
            self.stream.write(f"{rendered}\n")
        self._write_input_blank()
        if self._input_active:
            self._restore_input_line(input_text, force=True)

    def _redraw_status_only(self, status: str) -> None:
        if not self._timeline_initialized:
            return
        if not self._cursor_controls:
            self.stream.write(f"{paint(status, DIM_CYAN, self.color)}\n")
            return
        # Preserve a native editor's exact cursor column while replacing the
        # row above it.  This is needed for wrapped/mid-line readline drafts.
        self.stream.write("\x1b[s")
        self._move_to_status()
        self.stream.write(f"\r{CLEAR_LINE}{paint(status, DIM_CYAN, self.color)}")
        self.stream.write("\x1b[1B\r\x1b[u")

    def _append_timeline(self, rows: tuple[tuple[str, str], ...]) -> None:
        for role, text in rows:
            clean = clip(safe_rendered(text), max(1, self._last_size.columns))
            rendered = paint(clean, role_color(role, self.color), self.color)
            if self._cursor_controls:
                self.stream.write(f"\r{CLEAR_LINE}{rendered}\n")
            else:
                self.stream.write(f"{rendered}\n")

    def draw(
        self,
        snapshot: Any,
        transcript: Transcript,
        *,
        session_description: str,
        branch_line: str,
        cumulative_line: str,
        input_label: str = "›",
        activity_line: str = "",
        turn_active: bool = False,
        force: bool = False,
    ) -> None:
        """Append new timeline rows and refresh only status/input rows."""
        if not self.enabled:
            return
        self._last_size = shutil.get_terminal_size((120, 40))
        label = clip(sanitize_terminal_text(input_label).replace(chr(10), " "), 8)
        request = _TimelineRequest(
            snapshot,
            transcript,
            sanitize_terminal_text(session_description).replace(chr(10), " "),
            sanitize_terminal_text(branch_line).replace(chr(10), " "),
            sanitize_terminal_text(cumulative_line).replace(chr(10), " "),
            label,
            sanitize_terminal_text(activity_line).replace(chr(10), " "),
        )
        if self._draw_in_flight:
            self._pending_draw = request
            return
        if (
            self._input_active
            and not force
            and (
                self._input_line_text() is None
                or (not self._native_input and not self._managed_input_active)
            )
        ):
            # Native readline owns its mutable line.  Keep the newest event
            # until Enter/Ctrl-C releases that storage.
            self._pending_draw = request
            return
        self._draw_in_flight = True
        try:
            self._draw_now(request, force=force)
        finally:
            self._draw_in_flight = False

    def _deduplicate_committed_stream(
        self,
        history_new: tuple[str, ...],
        current_entries: tuple[TranscriptEntry, ...],
        previous_stream_emitted: str,
        width: int,
    ) -> tuple[str, ...]:
        role = self._last_stream_role
        if role is None:
            return history_new
        emitted_text = previous_stream_emitted.rstrip("\n")
        streamed_entry = next(
            (
                entry
                for entry in reversed(current_entries)
                if entry.role == role
                and (
                    entry.text.startswith(self._last_stream_text)
                    or self._last_stream_text.startswith(entry.text)
                    or _stream_entry_content(entry).startswith(emitted_text)
                    or emitted_text.startswith(_stream_entry_content(entry))
                )
            ),
            None,
        )
        if streamed_entry is None:
            return history_new
        rendered_stream = tuple(entry_lines(streamed_entry, width, color=self.color))
        block_size = len(rendered_stream)
        for index in range(len(history_new) - block_size + 1):
            if history_new[index : index + block_size] != rendered_stream:
                continue
            committed_text = _stream_entry_content(streamed_entry)
            if committed_text.startswith(emitted_text):
                suffix = committed_text[len(emitted_text) :].lstrip("\n")
                replacement_rows = (
                    tuple(
                        entry_lines(
                            TranscriptEntry(
                                role=role,
                                text=suffix,
                                owner_task_id=streamed_entry.owner_task_id,
                            ),
                            width,
                            color=self.color,
                        )
                    )
                    if suffix
                    else ()
                )
            elif emitted_text.startswith(committed_text):
                replacement_rows = ()
            else:
                continue
            return (
                *history_new[:index],
                *replacement_rows,
                *history_new[index + block_size :],
            )
        return history_new

    def _draw_now(self, request: _TimelineRequest, *, force: bool = False) -> None:
        transcript = request.transcript
        width = max(1, self._last_size.columns)
        current_entries = transcript.entries
        width_changed = self._last_rendered_width not in {None, width}
        entries_changed = current_entries != self._last_history_entries

        # Never render retained rows for a status-only update.  New rows are
        # rendered from only the entries added since the last draw.  A resize
        # changes the width of future rows, not the already committed timeline.
        if not self._timeline_initialized:
            history_new = self._entry_rows(current_entries, width, self.color)
        elif entries_changed:
            history_new = self._entry_delta_rows(
                current_entries,
                self._last_history_entries,
                width,
                self.color,
            )
        else:
            history_new = ()

        stream_new, stream_emitted = self._stream_delta_rows(
            transcript,
            width,
            self._last_stream_text,
            self._last_stream_role,
            self._last_stream_key,
            self.color,
        )
        current_stream_text = transcript.streaming_text
        current_stream_role = transcript.streaming_role
        current_stream_key = transcript.streaming_key
        previous_stream_emitted = self._stream_emitted_text
        stream_ended_or_switched = (
            not current_stream_text
            or current_stream_role != self._last_stream_role
            or current_stream_key != self._last_stream_key
        )

        # finish_stream() promotes streamed text into history.  It was already
        # emitted line-by-line, so append only a genuine suffix of the commit.
        if history_new and previous_stream_emitted and stream_ended_or_switched:
            history_new = self._deduplicate_committed_stream(
                history_new, current_entries, previous_stream_emitted, width
            )

        status = status_line(
            request.snapshot,
            transcript,
            session_description=request.session_description,
            branch_line=request.branch_line,
            cumulative_line=request.cumulative_line,
            width=width,
            activity_line=request.activity,
            show_detail=self._show_detail,
            color=self.color,
            prefix=False,
        )
        input_text = self._input_line_text()
        if input_text is None:
            if self._timeline_initialized and (
                status != self._last_status_line or force or width_changed
            ):
                self._redraw_status_only(status)
            self._last_request = request
            self._last_status_line = status
            self._last_rendered_width = width
            return

        timeline_new = (*history_new, *stream_new)
        if not self._timeline_initialized:
            self._append_timeline(timeline_new)
            self.stream.write(f"{paint(status, DIM_CYAN, self.color)}\n")
            self._write_input_blank()
            self._timeline_initialized = True
        elif timeline_new:
            self._move_to_status()
            self._append_timeline(timeline_new)
            self._write_status_and_input(status, input_text)
        elif status != self._last_status_line or width_changed or force:
            self._move_to_status()
            self._write_status_and_input(status, input_text)

        if self._input_active:
            self._restore_input_line(input_text, force=False)
        self.stream.flush()
        self._last_request = request
        self._last_status_line = status
        self._last_history_entries = current_entries
        self._last_stream_text = current_stream_text
        self._last_stream_role = current_stream_role
        self._last_stream_key = current_stream_key
        self._stream_emitted_text = stream_emitted
        self._last_rendered_width = width

    def set_input(self, text: str, cursor: int, *, paint: bool = True) -> None:
        """Update the event-loop-owned draft; native memory is never read."""
        self._managed_input = (text, cursor)
        self._managed_input_active = True
        if paint:
            self._restore_input_line(text, force=True)
            self.stream.flush()

    def flush(self) -> None:
        """Flush a deferred draw after input ownership ends."""
        if (
            not self.enabled
            or self._input_active
            or self._pending_draw is None
            or self._draw_in_flight
        ):
            return
        request = self._pending_draw
        self._pending_draw = None
        self._draw_in_flight = True
        try:
            self._draw_now(request, force=True)
        finally:
            self._draw_in_flight = False

    def draw_activity(self, activity_line: str) -> None:
        """Refresh the transient status row without touching timeline history."""
        if not self.enabled or self._last_request is None or self._draw_in_flight:
            return
        previous_size = self._last_size
        self._last_size = shutil.get_terminal_size((120, 40))
        activity = sanitize_terminal_text(activity_line).replace(chr(10), " ")
        request = replace(self._last_request, activity=activity)
        if self._input_active and (
            self._input_line_text() is None
            or (not self._native_input and not self._managed_input_active)
        ):
            self._pending_draw = request
            return
        self._draw_in_flight = True
        try:
            self._draw_now(request, force=previous_size != self._last_size)
        finally:
            self._draw_in_flight = False

    def move_to_input(self, *, label: str = "›", native: bool = False) -> None:
        if not self.enabled:
            return
        self._input_active = True
        self._input_owner = threading.get_ident()
        self._native_input = native
        label_text = clip(sanitize_terminal_text(label).replace(chr(10), " "), 8)
        self._input_prompt_label = label_text
        self._last_restored_input_text = None
        self._last_restored_input_label = label_text
        if self._timeline_initialized:
            self._write_input_blank()
            self._restore_input_line("", force=True)
        else:
            if self._cursor_controls:
                self.stream.write(f"{label_text} ")
            else:
                self._restore_input_line("", force=True)
        self.stream.flush()

    def hide_cursor(self, *, commit: bool = False) -> None:
        # POSIX ``TerminalInput`` uses a managed draft while the legacy
        # readline path owns an echoed native line.  Only the latter leaves
        # the cursor one row below the prompt after Enter.
        readline_echoed = self._native_input and not self._managed_input_active
        self._input_active = False
        self._managed_input_active = False
        self._last_restored_input_text = None
        if not self.enabled:
            return
        if not self._cursor_controls:
            if commit:
                self.stream.write("\n")
            self.stream.flush()
            return
        if readline_echoed:
            # readline echoes Enter and leaves the cursor one row below the
            # input.  Return to that row before clearing the stale prompt.
            self.stream.write(f"\x1b[1A\r{CLEAR_LINE}")
        elif self._timeline_initialized:
            self._write_input_blank()
        else:
            self.stream.write("\r\x1b[2K")
        self.stream.flush()


__all__ = [
    "ASSISTANT_STREAM_KINDS",
    "CHILD_RESULT_KINDS",
    "CHILD_START_KINDS",
    "FAILURE_EVENT_KINDS",
    "PARENT_RESUME_KINDS",
    "PARENT_WAIT_KINDS",
    "TOOL_STREAM_KINDS",
    "ActivityState",
    "LinearTimeline",
    "Transcript",
    "TranscriptEntry",
    "render_quota_rows",
    "render_markdown_lines",
]
