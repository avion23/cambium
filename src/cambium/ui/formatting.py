"""Shared terminal presentation formatting, including safe renderer-owned SGR."""

from __future__ import annotations

import math
import re
from typing import Any

from ..textutil import (
    sanitize_terminal_text,
    terminal_display_width,
    terminal_grapheme_spans_raw,
)

_RESET = "\x1b[0m"
_DIM = "\x1b[2m"
CYAN = "\x1b[1;36m"
DIM_CYAN = "\x1b[2;36m"
CLEAR_LINE = "\x1b[2K"
_BLUE = "\x1b[1;34m"
_GREEN = "\x1b[1;32m"
_YELLOW = "\x1b[1;33m"
_RED = "\x1b[1;31m"
_MAGENTA = "\x1b[1;35m"
_WHITE = "\x1b[1;37m"
_SKY = "\x1b[38;5;81m"
_TEAL = "\x1b[38;5;44m"
_VIOLET = "\x1b[38;5;141m"
_AMBER = "\x1b[38;5;179m"
_CORAL = "\x1b[38;5;203m"
_PINK = "\x1b[38;5;213m"
_MINT = "\x1b[38;5;84m"
_STEEL = "\x1b[38;5;110m"
_BRIGHT = "\x1b[38;5;255m"

# Model/provider text is sanitized before Rich adds terminal styling. Keep only
# harmless SGR text attributes/foreground colors after that boundary; cursor,
# background, OSC, and other control sequences remain forbidden.
_MD_BOLD = "\x1b[1m"
_SAFE_SGR_ATTRIBUTES = frozenset({1, 2, 3, 4, 9, 21, 53})
_STATUS_PALETTE = {
    "cyan": (CYAN, _TEAL),
    "dim": (_DIM, _DIM),
    "blue": (_BLUE, _SKY),
    "green": (_GREEN, _MINT),
    "yellow": (_YELLOW, _AMBER),
    "red": (_RED, _CORAL),
    "magenta": (_MAGENTA, _VIOLET),
    "white": (_WHITE, _BRIGHT),
    "pink": (_MAGENTA, _PINK),
    "bold": (_MD_BOLD, _MD_BOLD),
}
_ANSI_STYLE = re.compile(r"\x1b\[[0-9;]*m")

_ROLE_COLORS = {
    "user": _BLUE,
    "assistant": _WHITE,
    "tool": _YELLOW,
    "system": DIM_CYAN,
    "error": _RED,
    "dim": _DIM,
    "live": CYAN,
}
_ROLE_VIVID = {
    "user": _SKY,
    "assistant": _TEAL,
    "tool": _AMBER,
    "system": _STEEL,
    "error": _CORAL,
    "dim": _DIM,
    "live": _MINT,
}
ROLE_LABELS = {
    "user": "YOU",
    "assistant": "CAMBIUM",
    "tool": "TOOL",
    "system": "SYSTEM",
    "error": "ERROR",
}


def single_line(value: Any) -> str:
    return sanitize_terminal_text(value, single_line=True).strip()


def _safe_sgr(code: str) -> bool:
    """Accept only text-style/foreground SGR emitted after source sanitization."""
    if code == _RESET:
        return True
    match = _ANSI_STYLE.fullmatch(code)
    if match is None:
        return False
    try:
        values = [int(value) for value in code[2:-1].split(";")]
    except ValueError:
        return False
    while values and values[0] in _SAFE_SGR_ATTRIBUTES:
        values.pop(0)
    if not values:
        return True
    if len(values) == 1:
        return values[0] == 39 or 30 <= values[0] <= 37 or 90 <= values[0] <= 97
    if len(values) == 3 and values[:2] == [38, 5]:
        return 0 <= values[2] <= 255
    if len(values) == 5 and values[:2] == [38, 2]:
        return all(0 <= component <= 255 for component in values[2:])
    return False


def safe_rendered(text: Any) -> str:
    """Sanitize text while retaining safe renderer-owned foreground styling."""
    parts: list[str] = []
    for part in re.split(r"(\x1b\[[0-9;]*m)", str(text)):
        parts.append(part if _safe_sgr(part) else sanitize_terminal_text(part))
    return "".join(parts)


def visible(text: str) -> str:
    return _ANSI_STYLE.sub("", safe_rendered(text))


def _rendered_visible_offsets(rendered: str) -> tuple[str, list[int]]:
    """Return visible text and rendered offsets for each visible code point."""
    visible_chars: list[str] = []
    visible_offsets: list[int] = []
    index = 0
    while index < len(rendered):
        match = _ANSI_STYLE.match(rendered, index)
        if match is not None and _safe_sgr(match.group(0)):
            index = match.end()
            continue
        visible_chars.append(rendered[index])
        visible_offsets.append(index)
        index += 1
    return "".join(visible_chars), visible_offsets


def take_first_grapheme(text: str) -> tuple[str, str]:
    """Split styled text after its first grapheme, retaining renderer SGR."""
    rendered = safe_rendered(text)
    visible_text, visible_offsets = _rendered_visible_offsets(rendered)
    spans = terminal_grapheme_spans_raw(visible_text)
    if not spans:
        return rendered, ""
    end = visible_offsets[spans[0][1] - 1] + 1
    return rendered[:end], rendered[end:]


def take_display_width(text: str, width: int) -> tuple[str, str]:
    """Split styled text at a terminal column boundary without splitting graphemes."""
    rendered = safe_rendered(text)
    if width <= 0:
        return "", rendered

    # Keep renderer-owned SGR sequences in the returned halves while asking
    # the shared terminal helper for grapheme boundaries and cell widths on
    # the already-sanitized visible text so code-point offsets always match.
    visible_text, visible_offsets = _rendered_visible_offsets(rendered)
    spans = terminal_grapheme_spans_raw(visible_text)
    if not spans:
        return rendered, ""
    if sum(span_width for _, _, span_width in spans) <= width:
        return rendered, ""

    used = 0
    split = 0
    for start, end, span_width in spans:
        if used and used + span_width > width:
            split = visible_offsets[start]
            return rendered[:split], rendered[split:]
        if not used and span_width > width:
            # Keep any leading SGR with the tail.  The caller can then render
            # the grapheme as a whole instead of receiving a partial cluster.
            return "", rendered
        used += span_width
        split = visible_offsets[end - 1] + 1
    return rendered[:split], rendered[split:]


def clip(text: str, width: int) -> str:
    clean = safe_rendered(text)
    if width <= 0:
        return ""
    if terminal_display_width(clean) <= width:
        return clean
    if width == 1:
        return sanitize_terminal_text("…")
    head, _ = take_display_width(clean, width - 1)
    reset = _RESET if _ANSI_STYLE.search(head) and not head.endswith(_RESET) else ""
    return head + sanitize_terminal_text("…") + reset


def format_duration(value: Any, *, precision: int = 2) -> str | None:
    if isinstance(value, bool):
        return None
    try:
        seconds = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(seconds) or seconds < 0:
        return None
    if seconds >= 60:
        minutes, remainder = divmod(int(seconds), 60)
        if minutes >= 60:
            hours, minutes = divmod(minutes, 60)
            return f"{hours}h{minutes:02d}m"
        return f"{minutes}m{remainder:02d}s"
    if precision == 0:
        return f"{int(seconds)}s"
    return f"{seconds:.{precision}f}".rstrip("0").rstrip(".") + "s"


def phase_duration_parts(
    timings: Any,
    labels: tuple[str, ...],
    *,
    precision: int = 2,
) -> list[str]:
    fields = (
        "provider_time_s",
        "summary_time_s",
        "child_admission_to_ready_s",
        "child_runtime_s",
        "child_integration_s",
        "join_resume_s",
    )
    parts = []
    for field, label in zip(fields, labels, strict=True):
        if not label or (
            field in {"provider_time_s", "summary_time_s"}
            and not getattr(timings, field.removesuffix("_s") + "_samples", 0)
        ):
            continue
        if rendered := format_duration(getattr(timings, field, None), precision=precision):
            parts.append(f"{label}={rendered}")
    return parts


def fmt_secs(seconds: float) -> str:
    """Whole-second duration label; durations never render decimal delimiters."""
    return f"{int(seconds)}s"


def paint(text: str, color: str, enabled: bool | int) -> str:
    clean = safe_rendered(text)
    return f"{color}{clean}{_RESET}" if enabled else clean


def _vivid_color(enabled: bool | int) -> bool:
    return type(enabled) is int and (enabled == 24 or enabled >= 256)


def _status_color(style: str, enabled: bool | int) -> str:
    standard, vivid = _STATUS_PALETTE[style]
    return vivid if _vivid_color(enabled) else standard


def status_paint(text: str, style: str, enabled: bool | int) -> str:
    """Apply one semantic palette entry at the terminal's available color depth."""
    return paint(text, _status_color(style, enabled), enabled)


def role_color(role: str, enabled: bool | int) -> str:
    palette = _ROLE_VIVID if _vivid_color(enabled) else _ROLE_COLORS
    return palette.get(role, "")


def usage_float(value: Any, default: float = 0.0) -> float:
    if isinstance(value, bool):
        return default
    if isinstance(value, str):
        value = value.strip().lstrip("$")
    try:
        number = float(value)
    except (TypeError, ValueError):
        return default
    return number if math.isfinite(number) else default
