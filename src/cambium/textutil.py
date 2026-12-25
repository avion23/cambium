"""Pure text formatting, sanitization, and display-width helpers.

Zero UI, terminal-stream, or runtime dependencies.  Both headless core modules
and ``cambium.ui`` share these helpers so untrusted text is sanitized and
measured consistently across CLI, supervisor, tools, doctor, and TUI paths.
"""

from __future__ import annotations

import re
import unicodedata
from typing import Any

# CSI sequences cover common styling and cursor controls such as ``ESC[31m``.
# Include the 8-bit CSI introducer as well because it is another terminal
# escape form that can arrive in decoded provider text.
_CSI = re.compile(r"(?:\x1b\[|\x9b)[0-?]*[ -/]*[@-~]")

# OSC sequences can set terminal titles or access clipboard integrations.  The
# standard terminators are BEL, ST (ESC + backslash), and the 8-bit ST.  The
# end-of-input alternative fails closed for a truncated sequence: once an OSC
# introducer is seen, none of its remaining payload should be rendered as
# terminal input.
_OSC = re.compile(r"(?:\x1b\]|\x9d)(?s:.*?)(?:\x07|\x1b\\|\x9c|\Z)")

# DCS, SOS, PM, and APC control strings terminate at ST (ESC \ or 0x9C) or end
# of input.  Strip them before single-byte C0/C1 removal so payloads never leak.
_CONTROL_STRING = re.compile(r"(?:\x1b[PX^_]|\x90|\x98|\x9e|\x9f)(?s:.*?)(?:\x1b\\|\x9c|\Z)")

# Preserve the fact that an explicit bidi-format control was present without
# letting it reorder paths, source snippets, diagnostics, or neighbouring UI
# labels.  ASCII escapes are visible, searchable, and stable in logs.
_BIDI_CONTROL = re.compile("[\u061c\u200e\u200f\u202a-\u202e\u2066-\u2069]")

# Python strings may contain UTF-16 surrogate code points even though they are
# not valid Unicode scalar values. Keep them visible as ASCII escapes so a
# strict UTF-8 terminal stream cannot fail while rendering provider text.
_SURROGATE = re.compile("[\ud800-\udfff]")

# Unicode NEL, LINE SEPARATOR, and PARAGRAPH SEPARATOR are line boundaries even
# though ``str.splitlines`` and terminal renderers do not all treat them alike.
# Normalize them before removing C1 controls so every output path agrees.
_UNICODE_LINE_SEPARATOR = re.compile("[\u0085\u2028\u2029]")

# Keep tabs/newlines available to multiline renderers, but remove every other
# C0/C1 control and DEL.  Single-line renderers collapse the two remaining
# layout controls below.
_CONTROLS = re.compile(r"[\x00-\x08\x0b-\x1f\x7f-\x9f]")
_LINE_WHITESPACE = re.compile(r"[\t\n\r]+")

_COLOR_TERMINALS = frozenset(
    {
        "alacritty",
        "ansi",
        "cygwin",
        "foot",
        "konsole",
        "linux",
        "mintty",
        "putty",
        "rxvt",
        "screen",
        "st",
        "tmux",
        "wezterm",
        "xterm",
    }
)


def format_human_count(value: int) -> str:
    """Format a count with compact ``k`` and ``m`` suffixes."""
    if value < 1_000:
        return str(value)
    if value < 1_000_000:
        rendered = f"{value / 1_000:.1f}".rstrip("0").rstrip(".")
        return f"{rendered}k"
    rendered = f"{value / 1_000_000:.1f}".rstrip("0").rstrip(".")
    return f"{rendered}m"


def format_cache_percentage(numerator: float, denominator: int | float) -> str:
    """Format a percentage, using ``n/a`` when its denominator is not positive."""
    if denominator <= 0:
        return "n/a"
    return f"{100.0 * numerator / denominator:.1f}%"


def _escape_bidi_control(match: re.Match[str]) -> str:
    return f"\\u{ord(match.group(0)):04X}"


def _escape_surrogate(match: re.Match[str]) -> str:
    return f"\\u{ord(match.group(0)):04x}"


def sanitize_terminal_text(value: Any, *, single_line: bool = False) -> str:
    """Return readable text that cannot inject terminal or bidi controls.

    CSI and OSC sequences are removed as complete sequences, rather than only
    deleting their introducer.  Explicit bidirectional-format controls become
    visible ``\\uXXXX`` escapes so logical text order remains inspectable.
    Unicode line separators are normalized to newlines, then collapsed with
    tabs when ``single_line`` is requested.
    """

    text = str(value)
    text = _UNICODE_LINE_SEPARATOR.sub("\n", text)
    text = _OSC.sub("", text)
    text = _CONTROL_STRING.sub("", text)
    text = _CSI.sub("", text)
    text = _BIDI_CONTROL.sub(_escape_bidi_control, text)
    text = _SURROGATE.sub(_escape_surrogate, text)
    text = _CONTROLS.sub("", text).replace("\r", "")
    if single_line:
        text = _LINE_WHITESPACE.sub(" ", text)
    return text


def ansi_color_depth(
    tty: bool,
    term: str,
    colorterm: str,
    no_color: bool,
) -> int:
    """Return supported ANSI color depth (0, 16, 256, or 24) from normalized env values."""
    if not tty or not term or no_color or term == "dumb":
        return 0
    if colorterm in {"24bit", "truecolor"} or term.endswith(("-direct", "-truecolor")):
        return 24
    if "256color" in term:
        return 256
    if term in _COLOR_TERMINALS or "color" in term:
        return 16
    return 0


def _fallback_cell_width(char: str) -> int:
    if unicodedata.combining(char) or unicodedata.category(char) == "Cf":
        return 0
    return 2 if unicodedata.east_asian_width(char) in {"W", "F"} else 1


def _cell_len(text: str) -> int:
    """Use Rich cell metrics when installed without making sanitization depend on Rich."""
    try:
        from rich.cells import cell_len
    except ImportError:
        return sum(_fallback_cell_width(char) for char in text)
    return cell_len(text)


def _is_regional_indicator(char: str) -> bool:
    return "\U0001f1e6" <= char <= "\U0001f1ff"


def _grapheme_spans(text: str) -> list[tuple[int, int, int]]:
    """Return Rich grapheme spans, with a dependency-light code-point fallback."""
    try:
        from rich.cells import split_graphemes
    except ImportError:
        spans = [(index, index + 1, _fallback_cell_width(char)) for index, char in enumerate(text)]
    else:
        spans = split_graphemes(text)[0]
    # Rich's splitter does not pair regional indicators (the two symbols in a
    # flag) even though UAX #29 treats each pair as one extended grapheme.
    # Merge adjacent one-code-point RI spans in pairs so clipping cannot place
    # half a flag on the next terminal row.
    merged: list[tuple[int, int, int]] = []
    for start, end, width in spans:
        if (
            merged
            and end == start + 1
            and merged[-1][1] == start
            and merged[-1][1] == merged[-1][0] + 1
            and _is_regional_indicator(text[merged[-1][0]])
            and _is_regional_indicator(text[start])
        ):
            previous_start, _previous_end, previous_width = merged.pop()
            merged.append((previous_start, end, previous_width + width))
        else:
            merged.append((start, end, width))
    return merged


def terminal_grapheme_spans(value: Any) -> list[tuple[int, int, int]]:
    """Return grapheme spans and cell widths for sanitized single-line text.

    Each span is ``(start, end, width)`` using code-point offsets in the
    returned value of :func:`sanitize_terminal_text` with ``single_line=True``.
    Sanitizing before splitting keeps terminal controls and lone surrogates out
    of the grapheme metric implementation.
    """

    return _grapheme_spans(sanitize_terminal_text(value, single_line=True))


def terminal_grapheme_spans_raw(text: str) -> list[tuple[int, int, int]]:
    """Return grapheme spans for ``text`` without sanitizing its contents.

    Spans use code-point offsets into the original value.  This is intended
    for the editable input buffer, where sanitizing first would invalidate
    cursor indexes (for example when lone surrogates are escaped).
    """

    return _grapheme_spans(text)


def terminal_display_width(value: Any) -> int:
    """Return the terminal-cell width of sanitized single-line plain text."""

    text = sanitize_terminal_text(value, single_line=True)
    return _cell_len(text)


def clip_terminal_text(value: Any, width: int) -> str:
    """Clip plain text to ``width`` cells without splitting grapheme clusters."""

    if width <= 0:
        return ""
    text = sanitize_terminal_text(value, single_line=True)
    if _cell_len(text) <= width:
        return text

    ellipsis = "…"
    ellipsis_width = _cell_len(ellipsis)
    if width <= ellipsis_width:
        return ellipsis
    limit = width - ellipsis_width
    used = 0
    clipped_end = 0
    for _start, end, span_width in _grapheme_spans(text):
        if used + span_width > limit:
            break
        clipped_end = end
        used += span_width
    return text[:clipped_end] + ellipsis


def pad_terminal_text(value: Any, width: int) -> str:
    """Clip and right-pad plain text to exactly ``width`` terminal cells."""

    if width <= 0:
        return ""
    text = clip_terminal_text(value, width)
    return text + " " * max(0, width - terminal_display_width(text))


__all__ = [
    "ansi_color_depth",
    "clip_terminal_text",
    "format_cache_percentage",
    "format_human_count",
    "pad_terminal_text",
    "sanitize_terminal_text",
    "terminal_display_width",
    "terminal_grapheme_spans",
    "terminal_grapheme_spans_raw",
]
