"""Pure Markdown and transcript layout for terminal-width rows."""

from __future__ import annotations

import re
import textwrap
from functools import lru_cache

from ..textutil import sanitize_terminal_text, terminal_display_width
from .event_kinds import FAILURE_CONTEXT_PREFIX, TOOL_DETAIL_RENDER_LIMIT
from .formatting import (
    CYAN,
    ROLE_LABELS,
    clip,
    paint,
    take_display_width,
    take_first_grapheme,
    visible,
)
from .render_markdown import render_markdown_lines as _shared_markdown_lines
from .transcript import TranscriptEntry, is_private_runtime_text, safe_bounded_text, tool_line

_MD_FENCE_RE = re.compile(r"^\s*```([^`]*)\s*$")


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

        pieces: list[str] = []
        remaining = chunk
        while remaining:
            head, tail = take_display_width(remaining, width)
            if not head:
                _, tail = take_first_grapheme(remaining)
                if tail == remaining:
                    tail = remaining[1:]
                head = "?"
            pieces.append(head)
            remaining = tail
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
    for start, end in table_ranges:
        prefix = "\n".join(lines[cursor:start])
        if prefix.strip():
            rendered.extend(_render_markdown_lines_rich_document(prefix, width, color))
        rendered.extend(_render_narrow_table_lines("\n".join(lines[start:end]), width, color))
        cursor = end
    suffix = "\n".join(lines[cursor:])
    if suffix.strip():
        rendered.extend(_render_markdown_lines_rich_document(suffix, width, color))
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
        output_lines: list[str] = []
        for chunk in wrapped:
            while terminal_display_width(chunk) > line_width:
                head, tail = take_display_width(chunk, line_width)
                if not head:
                    # Keep this helper bounded for direct callers too.
                    _, tail = take_first_grapheme(chunk)
                    if tail == chunk:
                        tail = chunk[1:]
                    head = "?"
                output_lines.append(head)
                chunk = tail
            output_lines.append(chunk)
        return output_lines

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
    if entry.tool_name is not None:
        summary_lines = _dense_rendered_lines(_wrap_markdown(tool_line(entry), body_width))
        rendered = [
            (entry.role, clip(label_prefix + (summary_lines[0] if summary_lines else ""), width))
        ]
        rendered.extend(
            (entry.role, clip(continuation_prefix + line, width)) for line in summary_lines[1:]
        )
        summary = f"{entry.tool_name}: "
        detail = entry.text
        if detail.startswith(summary):
            detail = detail.split("\n", 1)[1] if "\n" in detail else ""
        if detail:
            detail_lines = (
                _bounded_markdown_lines(detail, body_width, detail_limit, color=color)
                if detail_limit is not None
                else render_markdown_lines(detail, body_width, color=color)
            )
            rendered.extend(
                (entry.role, clip(continuation_prefix + line, width))
                for line in _dense_rendered_lines(detail_lines)
            )
    else:
        long_field = any(
            "=" in word and terminal_display_width(word) > body_width for word in entry.text.split()
        )
        if entry.role == "system" and detail_limit is None and long_field:
            lines = _wrap_markdown(entry.text, body_width)
        else:
            lines = (
                _bounded_markdown_lines(entry.text, body_width, detail_limit, color=color)
                if detail_limit is not None
                else render_markdown_lines(entry.text, body_width, color=color)
            )
        lines = _dense_rendered_lines(lines)
        rendered = [(entry.role, clip(label_prefix + (lines[0] if lines else ""), width))]
        for line in lines[1:]:
            role = (
                "dim"
                if entry.role == "error" and line.lstrip().startswith(FAILURE_CONTEXT_PREFIX)
                else entry.role
            )
            rendered.append((role, clip(continuation_prefix + line, width)))
    return rendered


def _tool_compact_lines(
    entry: TranscriptEntry,
    width: int,
    *,
    count: int = 1,
    last_duration_ms: int | float | None = None,
) -> list[tuple[str, str]]:
    width = max(1, width)
    line = tool_line(entry, count=count, last_duration_ms=last_duration_ms)
    return [("dim", clip("  " + line, width))]


def transcript_blocks(
    entries: tuple[TranscriptEntry, ...],
    width: int,
    *,
    expanded: bool = False,
    color: bool | int = False,
) -> list[list[tuple[str, str]]]:
    blocks: list[list[tuple[str, str]]] = []
    index = 0
    while index < len(entries):
        entry = entries[index]
        if entry.role != "tool" or entry.tool_name is None:
            detail_limit = TOOL_DETAIL_RENDER_LIMIT if entry.role == "error" else None
            blocks.append(entry_lines(entry, width, detail_limit=detail_limit, color=color))
            index += 1
            continue

        if expanded:
            blocks.append(
                entry_lines(
                    entry,
                    width,
                    detail_limit=TOOL_DETAIL_RENDER_LIMIT,
                    color=color,
                )
            )
            index += 1
            continue

        if not entry.tool_ok:
            blocks.append(entry_lines(entry, width, color=color))
            index += 1
            continue

        end = index + 1
        while (
            end < len(entries)
            and entries[end].role == "tool"
            and entries[end].tool_name == entry.tool_name
            and entries[end].tool_ok
        ):
            end += 1
        last = entries[end - 1]
        blocks.append(
            _tool_compact_lines(
                entry,
                width,
                count=end - index,
                last_duration_ms=last.duration_ms,
            )
        )
        index = end
    return blocks


def transcript_block_kind(block: list[tuple[str, str]]) -> str:
    if not block:
        return ""
    role, text = block[0]
    if role in {"tool", "dim"} or text.lstrip().startswith(("✓ ", "✗ ", "• ")):
        return "tool"
    return role
