"""Terminal I/O for the linear timeline; public presentation API."""

from __future__ import annotations

import os
import re
import shutil
import signal
import textwrap
import threading
from collections.abc import Sequence
from dataclasses import dataclass, replace
from functools import lru_cache
from itertools import groupby
from typing import Any, TextIO

from ..textutil import sanitize_terminal_text, terminal_display_width, terminal_grapheme_spans
from .activity import ActivityState
from .event_kinds import (
    ASSISTANT_STREAM_KINDS,
    CHILD_RESULT_KINDS,
    CHILD_START_KINDS,
    FAILURE_CONTEXT_PREFIX,
    FAILURE_EVENT_KINDS,
    PARENT_RESUME_KINDS,
    PARENT_WAIT_KINDS,
    TOOL_DETAIL_RENDER_LIMIT,
    TOOL_STREAM_KINDS,
)
from .formatting import (
    CLEAR_LINE,
    CYAN,
    DIM_CYAN,
    ROLE_LABELS,
    clip,
    paint,
    role_color,
    safe_rendered,
    take_display_width,
    take_first_grapheme,
    visible,
)
from .render_markdown import render_markdown_lines as _shared_markdown_lines
from .status import render_quota_rows, status_line
from .terminal import supports_cursor_controls, terminal_color_depth
from .transcript import (
    Transcript,
    TranscriptEntry,
    is_private_runtime_text,
    safe_bounded_text,
    tool_line,
)

_readline: Any
try:
    import readline as _readline
except ImportError:  # pragma: no cover - platform dependent
    _readline = None


_MD_FENCE_RE = re.compile(r"^\s*```([^`]*)\s*$")


def _split_display_cells(chunk: str, width: int) -> list[str]:
    pieces: list[str] = []
    while terminal_display_width(chunk) > width:
        head, tail = take_display_width(chunk, width)
        if not head:
            _, tail = take_first_grapheme(chunk)
            if tail == chunk:
                tail = chunk[1:]
            head = "?"
        pieces.append(head)
        chunk = tail
    if chunk and pieces and terminal_display_width(chunk) == 0:
        pieces[-1] += chunk
        return pieces
    return [*pieces, chunk] if chunk or not pieces else pieces


def _wrap_display_cells(line: str, width: int) -> list[str]:
    """Wrap one line without treating wide code points as one cell."""
    width = max(1, width)
    chunks = re.findall(r"\s+|\S+", sanitize_terminal_text(line).replace("\t", " "))
    output: list[str] = []
    current = ""
    current_width = 0

    for chunk in chunks:
        chunk_width = terminal_display_width(chunk)
        if chunk.isspace():
            if not current:
                continue
            if current_width + chunk_width <= width:
                current += chunk
                current_width += chunk_width
            else:
                output.append(current.rstrip())
                current = ""
                current_width = 0
            continue

        if current and current_width + chunk_width <= width:
            current += chunk
            current_width += chunk_width
            continue
        if current:
            output.append(current.rstrip())
            current = ""
            current_width = 0

        if chunk_width <= width:
            current = chunk
            current_width = chunk_width
            continue

        pieces = _split_display_cells(chunk, width)
        output.extend(pieces[:-1])
        current = pieces[-1]
        current_width = terminal_display_width(current)

    if current or not output:
        output.append(current.rstrip())
    return output


_MD_TABLE_DELIMITER_RE = re.compile(r"^:?-{3,}:?$")


def _markdown_table_cells(line: str) -> tuple[str, ...] | None:
    stripped = line.strip()
    if stripped.count("|") < 2 or not (stripped.startswith("|") or stripped.endswith("|")):
        return None
    if stripped.startswith("|"):
        stripped = stripped[1:]
    if stripped.endswith("|"):
        stripped = stripped[:-1]
    return tuple(cell.strip() for cell in stripped.split("|"))


def _render_narrow_table_lines(text: str, width: int, color: bool | int) -> list[str]:
    """Flatten only tables that Rich cannot fit; preserve every cell."""
    output: list[str] = []
    for row_index, line in enumerate(text.splitlines()):
        cells = _markdown_table_cells(line)
        if cells is None:
            continue
        if row_index == 1 and all(
            _MD_TABLE_DELIMITER_RE.fullmatch(cell.replace(" ", "")) for cell in cells
        ):
            continue
        prefix = "▸ " if row_index == 0 else "  "
        for part in _wrap_display_cells(" · ".join(cells), max(1, width - 2)):
            style = CYAN if row_index == 0 else ""
            output.append(paint(clip(prefix + part, width), style, color))
            prefix = "  "
    return output


def _narrow_table_ranges(text: str, width: int) -> list[tuple[int, int]]:
    """Find tables whose natural Rich width would silently clip cells."""
    lines = text.splitlines()
    ranges: list[tuple[int, int]] = []
    in_fence = False
    index = 0
    while index + 1 < len(lines):
        if _MD_FENCE_RE.match(lines[index]) is not None:
            in_fence = not in_fence
            index += 1
            continue
        if in_fence:
            index += 1
            continue
        header = _markdown_table_cells(lines[index])
        delimiter = _markdown_table_cells(lines[index + 1])
        if (
            header is None
            or delimiter is None
            or len(header) != len(delimiter)
            or not all(
                _MD_TABLE_DELIMITER_RE.fullmatch(cell.replace(" ", "")) for cell in delimiter
            )
        ):
            index += 1
            continue

        end = index + 2
        rows = [header, delimiter]
        while end < len(lines):
            row = _markdown_table_cells(lines[end])
            if row is None:
                break
            rows.append(row)
            end += 1
        column_widths = [0] * len(header)
        for row in rows:
            for column, cell in enumerate(row):
                if column < len(column_widths):
                    column_widths[column] = max(column_widths[column], terminal_display_width(cell))
        # ponytail: conservative width estimate; use Rich's measure API if its
        # table layout changes and this starts falling back too early.
        minimum_width = sum(column_width + 2 for column_width in column_widths)
        if width < minimum_width:
            ranges.append((index, end))
        index = end
    return ranges


def _render_markdown_lines_rich_document(text: str, width: int, color: bool | int) -> list[str]:
    """Use the shared Rich renderer at the caller's actual terminal color depth."""
    color_depth = color if type(color) is int else (16 if color else 0)
    return _shared_markdown_lines(text, width=width, color_depth=color_depth)


def _render_markdown_lines_rich(text: str, width: int, color: bool | int) -> list[str]:
    """Render sanitized Markdown through Rich, falling back for narrow tables."""
    table_ranges = _narrow_table_ranges(text, width)
    if not table_ranges:
        return _render_markdown_lines_rich_document(text, width, color)

    lines = text.splitlines()
    rendered: list[str] = []
    cursor = 0
    for start, end in (*table_ranges, (len(lines), len(lines))):
        prefix = "\n".join(lines[cursor:start])
        if prefix.strip():
            rendered.extend(_render_markdown_lines_rich_document(prefix, width, color))
        if start < end:
            rendered.extend(_render_narrow_table_lines("\n".join(lines[start:end]), width, color))
        cursor = end
    while rendered and not visible(rendered[-1]).strip():
        rendered.pop()
    return rendered


@lru_cache(maxsize=512)
def _render_markdown_lines_cached(text: str, width: int, color: bool | int) -> tuple[str, ...]:
    """Cache immutable per-entry Markdown rows by source, width, and color."""
    return tuple(_render_markdown_lines_rich(text, width, color))


def render_markdown_lines(
    text: str,
    width: int = 80,
    *,
    color: bool | int = True,
) -> list[str]:
    """Render sanitized Markdown through the shared Rich theme and narrow-table adapter."""
    width = max(1, width)
    clean = sanitize_terminal_text(text)
    if not clean:
        return []
    return [clip(line, width) for line in _render_markdown_lines_cached(clean, width, color)]


def _wrap_markdown(text: str, width: int) -> list[str]:
    """Render Markdown structure as safe plain terminal lines before coloring."""
    width = max(1, width)
    output: list[str] = []
    in_fence = False

    def wrap(line: str, line_width: int) -> list[str]:
        line_width = max(1, line_width)
        clean = sanitize_terminal_text(line).replace("\t", " ")
        if any(terminal_display_width(char) != 1 for char in clean):
            wrapped = _wrap_display_cells(clean, line_width)
        else:
            wrapped = textwrap.wrap(
                clean,
                width=line_width,
                replace_whitespace=False,
                drop_whitespace=True,
                break_long_words=False,
                break_on_hyphens=False,
            ) or [""]
        return [piece for chunk in wrapped for piece in _split_display_cells(chunk, line_width)]

    for raw_line in sanitize_terminal_text(text).splitlines() or [""]:
        stripped = raw_line.strip()
        if stripped.startswith("```"):
            in_fence = not in_fence
            output.extend(wrap(raw_line, width))
            continue
        if in_fence:
            output.extend(wrap("  " + raw_line, width))
            continue
        if stripped.startswith("#"):
            heading = stripped.lstrip("#").strip()
            output.extend(wrap(heading, width))
            continue
        prefix = ""
        body = raw_line
        if stripped.startswith(("- ", "* ")):
            prefix, body = "• ", stripped[2:]
        elif stripped.startswith(">"):
            prefix, body = "│ ", stripped[1:].lstrip()
        prefix_width = terminal_display_width(prefix)
        visible_prefix_width = min(prefix_width, width)
        continuation = " " * visible_prefix_width
        wrapped = wrap(body, max(1, width - visible_prefix_width))
        output.append(clip(prefix + wrapped[0], width))
        output.extend(clip(continuation + line, width) for line in wrapped[1:])
    return output


def _bounded_markdown_lines(
    text: str,
    width: int,
    limit: int,
    *,
    color: bool | int,
) -> list[str]:
    """Bound source detail and then wrapped rows without changing entry state."""
    limit = max(1, limit)
    source_lines = text.splitlines()
    hidden_source = 0
    if len(source_lines) > limit:
        keep = max(1, limit - 1)
        hidden_source = len(source_lines) - keep
        text = "\n".join(source_lines[-keep:])

    rendered = render_markdown_lines(text, width, color=color)
    if hidden_source or len(rendered) > limit:
        keep = max(1, limit - 1)
        hidden_rendered = max(0, len(rendered) - keep)
        hidden = hidden_source + hidden_rendered
        return [f"… {hidden} lines hidden", *rendered[-keep:]]
    return rendered


def _dense_rendered_lines(lines: list[str]) -> list[str]:
    """Remove markdown's visual spacer rows from the transcript view."""
    return [line for line in lines if visible(line).strip()]


def entry_lines(
    entry: TranscriptEntry,
    width: int,
    *,
    detail_limit: int | None = None,
    color: bool | int = False,
) -> list[tuple[str, str]]:
    width = max(1, width)
    if is_private_runtime_text(entry.text):
        return []
    label = ROLE_LABELS[entry.role]
    owner = safe_bounded_text(entry.owner_task_id, 72)
    if entry.role == "tool" and owner and entry.tool_name is None:
        label = f"{label}[{owner}]"
    label_prefix = f"{label} ▸ "
    # At very narrow widths the semantic label competes with the body.  A
    # clipped body would still be marked emitted by stream bookkeeping, so
    # drop the label below the normal 20-cell layout (or when it fills a row).
    # The terminal then receives every body grapheme instead of an ellipsis.
    if width < 20 or terminal_display_width(label_prefix) >= width:
        label_prefix = ""
    continuation_prefix = "    " if label_prefix else ""
    body_width = max(1, width - terminal_display_width(label_prefix))

    def detail_lines(text: str) -> list[str]:
        if detail_limit is not None:
            return _bounded_markdown_lines(text, body_width, detail_limit, color=color)
        return render_markdown_lines(text, body_width, color=color)

    if entry.tool_name is not None:
        lines = _dense_rendered_lines(_wrap_markdown(tool_line(entry), body_width)) or [""]
        detail = entry.text
        if detail.startswith(f"{entry.tool_name}: "):
            detail = detail.partition("\n")[2]
        if detail:
            lines.extend(_dense_rendered_lines(detail_lines(detail)))
    else:
        long_field = any(
            "=" in word and terminal_display_width(word) > body_width for word in entry.text.split()
        )
        lines = _dense_rendered_lines(
            _wrap_markdown(entry.text, body_width)
            if entry.role == "system" and detail_limit is None and long_field
            else detail_lines(entry.text)
        ) or [""]
    rendered = [(entry.role, clip(label_prefix + lines[0], width))]
    for line in lines[1:]:
        role = (
            "dim"
            if entry.role == "error"
            and entry.tool_name is None
            and line.lstrip().startswith(FAILURE_CONTEXT_PREFIX)
            else entry.role
        )
        rendered.append((role, clip(continuation_prefix + line, width)))
    return rendered


def transcript_blocks(
    entries: tuple[TranscriptEntry, ...],
    width: int,
    *,
    color: bool | int = False,
    expand_tool_details: bool = False,
) -> list[list[tuple[str, str]]]:
    if expand_tool_details:
        return [
            entry_lines(
                entry,
                width,
                detail_limit=TOOL_DETAIL_RENDER_LIMIT if entry.role in {"error", "tool"} else None,
                color=color,
            )
            for entry in entries
        ]
    blocks: list[list[tuple[str, str]]] = []
    for name, group in groupby(
        entries,
        key=lambda entry: entry.tool_name if entry.role == "tool" and entry.tool_ok else None,
    ):
        if name is None:
            for entry in group:
                detail_limit = TOOL_DETAIL_RENDER_LIMIT if entry.role == "error" else None
                blocks.append(entry_lines(entry, width, detail_limit=detail_limit, color=color))
        else:
            run = list(group)
            line = tool_line(run[0], count=len(run), last_duration_ms=run[-1].duration_ms)
            blocks.append([("dim", clip("  " + line, max(1, width)))])
    return blocks


def transcript_block_kind(block: list[tuple[str, str]]) -> str:
    if not block:
        return ""
    role, text = block[0]
    if role in {"tool", "dim"} or text.lstrip().startswith(("✓ ", "✗ ", "• ")):
        return "tool"
    return role


def _suffix_prefix_overlap(previous: Sequence[Any], current: Sequence[Any]) -> int:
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
        self.selected_task_id: str | None = None
        # Keep the line renderer usable for direct draws to pipes and dumb
        # terminals, but reserve cursor choreography for terminals that expose
        # it explicitly.  The interactive TUI only constructs this class for
        # capable terminals; direct callers still get safe plain lines.
        self.enabled = bool(enabled)
        self._cursor_controls = self.enabled and supports_cursor_controls(stream)
        self.color = terminal_color_depth(stream) if self.enabled else 0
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
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        del exc_type, exc, traceback
        self.close()

    def _handle_sigterm(self, signum: int, frame: Any) -> None:
        del frame
        # Never perform non-reentrant terminal I/O inside a POSIX signal
        # handler; unwinding through __exit__ calls close() safely.
        raise SystemExit(128 + signum)

    def close(self) -> None:
        # Restore process state before terminal writes, which can fail on disconnect.
        if self._previous_sigterm_handler is not None:
            try:
                signal.signal(signal.SIGTERM, self._previous_sigterm_handler)
            except (OSError, ValueError):
                pass
            self._previous_sigterm_handler = None
        if self.enabled and self._timeline_initialized:
            try:
                if self._input_active:
                    self.hide_cursor(commit=True)
                self.flush()
                self.stream.write("\r\n" if self._cursor_controls else "\n")
                self.stream.flush()
            except (BrokenPipeError, OSError, ValueError):
                pass
            finally:
                self._timeline_initialized = False

    def _stream_delta_rows(
        self,
        transcript: Transcript,
        width: int,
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
        entries: tuple[TranscriptEntry, ...],
        width: int,
        color: bool | int,
        *,
        expand_tool_details: bool = False,
    ) -> tuple[tuple[str, str], ...]:
        rows: list[tuple[str, str]] = []
        previous_kind = ""
        for block in transcript_blocks(
            entries, width, color=color, expand_tool_details=expand_tool_details
        ):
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
        *,
        expand_tool_details: bool = False,
    ) -> tuple[tuple[str, str], ...]:
        if not current:
            return ()
        if not previous:
            return cls._entry_rows(current, width, color, expand_tool_details=expand_tool_details)
        if all(entry.entry_id > 0 for entry in previous) and all(
            entry.entry_id > 0 for entry in current
        ):
            last_emitted_id = max(entry.entry_id for entry in previous)
            delta = tuple(entry for entry in current if entry.entry_id > last_emitted_id)
            return cls._entry_rows(delta, width, color, expand_tool_details=expand_tool_details)
        if current[: len(previous)] == previous:
            return cls._entry_rows(
                current[len(previous) :], width, color, expand_tool_details=expand_tool_details
            )
        common_prefix = 0
        for prev_entry, cur_entry in zip(previous, current, strict=False):
            if prev_entry != cur_entry:
                break
            common_prefix += 1
        overlap = max(common_prefix, _suffix_prefix_overlap(previous, current))
        return cls._entry_rows(
            current[overlap:], width, color, expand_tool_details=expand_tool_details
        )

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
        cursor = self._managed_input[1] if self._managed_input_active else len(text)
        label = sanitize_terminal_text(self._input_prompt_label)
        if "\n" in text:
            label += f" {text.count(chr(10), 0, cursor) + 1}/{text.count(chr(10)) + 1}"
            start = text.rfind("\n", 0, cursor) + 1
            end = text.find("\n", cursor)
            text, cursor = text[start : len(text) if end < 0 else end], cursor - start

        def display(value: str) -> str:
            return (
                sanitize_terminal_text(value)
                .replace("\r", " ")
                .replace("\n", "↵")
                .replace("\t", " ")
            )

        before = display(text[:cursor])
        text = display(text)
        cursor = len(before)
        cols = max(1, self._last_size.columns)
        max_label = max(0, cols - 4)
        if terminal_display_width(label) > max_label:
            label = clip(label, max_label)
        room = max(1, cols - terminal_display_width(label) - 3)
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
        else:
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
        self.stream.write(("\r" + CLEAR_LINE if self._cursor_controls else "") + rendered + "\n")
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
            prefix = "\r" + CLEAR_LINE if self._cursor_controls else ""
            self.stream.write(f"{prefix}{rendered}\n")

    def _render_request(self, request: _TimelineRequest, *, force: bool = False) -> None:
        self._draw_in_flight = True
        try:
            self._draw_now(request, force=force)
        finally:
            self._draw_in_flight = False

    def draw(
        self,
        snapshot: Any,
        transcript: Transcript,
        *,
        session_description: str,
        branch_line: str,
        cumulative_line: str,
        activity_line: str = "",
        force: bool = False,
    ) -> None:
        """Append new timeline rows and refresh only status/input rows."""
        if not self.enabled:
            return
        self._last_size = shutil.get_terminal_size((120, 40))
        request = _TimelineRequest(
            snapshot,
            transcript,
            sanitize_terminal_text(session_description).replace(chr(10), " "),
            sanitize_terminal_text(branch_line).replace(chr(10), " "),
            sanitize_terminal_text(cumulative_line).replace(chr(10), " "),
            sanitize_terminal_text(activity_line).replace(chr(10), " "),
        )
        if self._draw_in_flight or self._input_owns_line():
            # Native readline owns its mutable line.  Keep the newest event
            # until Enter/Ctrl-C releases that storage.
            self._pending_draw = request
            return
        self._render_request(request, force=force)

    def _deduplicate_committed_stream(
        self,
        history_new: tuple[tuple[str, str], ...],
        current_entries: tuple[TranscriptEntry, ...],
        previous_stream_emitted: str,
        width: int,
    ) -> tuple[tuple[str, str], ...]:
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
        expand_details = transcript.tool_details_expanded
        if not self._timeline_initialized:
            history_new = self._entry_rows(
                current_entries, width, self.color, expand_tool_details=expand_details
            )
        elif entries_changed:
            history_new = self._entry_delta_rows(
                current_entries,
                self._last_history_entries,
                width,
                self.color,
                expand_tool_details=expand_details,
            )
        else:
            history_new = ()

        stream_new, stream_emitted = self._stream_delta_rows(
            transcript,
            width,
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
            selected_task_id=self.selected_task_id,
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
        elif timeline_new or status != self._last_status_line or width_changed or force:
            self._move_to_status()
            self._append_timeline(timeline_new)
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
        self._render_request(request, force=True)

    def _input_owns_line(self) -> bool:
        return self._input_active and (
            self._input_line_text() is None
            or (not self._native_input and not self._managed_input_active)
        )

    def draw_activity(self, activity_line: str) -> None:
        """Refresh the transient status row without touching timeline history."""
        if not self.enabled or self._last_request is None or self._draw_in_flight:
            return
        previous_size = self._last_size
        self._last_size = shutil.get_terminal_size((120, 40))
        activity = sanitize_terminal_text(activity_line).replace(chr(10), " ")
        request = replace(self._last_request, activity=activity)
        if self._input_owns_line():
            self._pending_draw = request
            return
        self._render_request(request, force=previous_size != self._last_size)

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
        elif self._cursor_controls:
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
