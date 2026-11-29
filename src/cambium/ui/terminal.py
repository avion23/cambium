"""Terminal stream capability probes and synchronized frame output."""

from __future__ import annotations

import os
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from functools import lru_cache
from threading import RLock
from typing import Any

from ..textutil import ansi_color_depth

SYNCHRONIZED_UPDATE_BEGIN = "\x1b[?2026h"
SYNCHRONIZED_UPDATE_END = "\x1b[?2026l"
_FRAME_CURSOR_REPOSITION = "\x1b[1A\r"


@dataclass(frozen=True, slots=True)
class TerminalCapabilities:
    """Capabilities that are safe to use for one terminal stream."""

    color_depth: int = 0
    cursor_controls: bool = False
    synchronized_output: bool = False


def is_tty(stream: Any) -> bool:
    """Return whether ``stream`` reports an interactive terminal."""

    try:
        return bool(getattr(stream, "isatty", lambda: False)())
    except (AttributeError, OSError, ValueError):
        return False


def supports_cursor_controls(stream: Any) -> bool:
    """Return whether Cambium may use cursor-addressing control sequences.

    ``NO_COLOR`` intentionally has no effect: it is a color preference, not a
    request to disable interactive cursor movement.  An explicit ``TERM=dumb``
    or an unset ``TERM`` disables screen-oriented rendering.
    """

    term = os.environ.get("TERM", "").strip().casefold()
    return is_tty(stream) and bool(term) and term != "dumb"


_SYNCHRONIZED_TERMINAL_PREFIXES = (
    "alacritty",
    "contour",
    "foot",
    "kitty",
    "konsole",
    "rxvt",
    "screen",
    "st-",
    "tmux",
    "wezterm",
    "xterm",
)
_SYNCHRONIZED_TERMINAL_PROGRAMS = frozenset(
    {
        "alacritty",
        "apple_terminal",
        "contour",
        "foot",
        "hyper",
        "iterm.app",
        "kitty",
        "konsole",
        "rio",
        "tabby",
        "vscode",
        "warpterminal",
        "wezterm",
        "windows terminal",
    }
)
_SYNC_OVERRIDE_TRUE = frozenset({"1", "on", "true", "yes"})
_SYNC_OVERRIDE_FALSE = frozenset({"0", "off", "false", "no"})


def _synchronized_output_supported(
    tty: bool,
    term: str,
    term_program: str,
    override: str,
) -> bool:
    if not tty or not term or term == "dumb":
        return False
    if override in _SYNC_OVERRIDE_FALSE:
        return False
    if override in _SYNC_OVERRIDE_TRUE:
        return True
    if term_program in _SYNCHRONIZED_TERMINAL_PROGRAMS:
        return True
    return any(term.startswith(prefix) for prefix in _SYNCHRONIZED_TERMINAL_PREFIXES)


@lru_cache(maxsize=32)
def _probe_terminal_capabilities(
    tty: bool,
    term: str,
    colorterm: str,
    no_color: bool,
    term_program: str,
    sync_override: str,
) -> TerminalCapabilities:
    """Probe environment-derived terminal capabilities once per environment."""
    return TerminalCapabilities(
        color_depth=ansi_color_depth(tty, term, colorterm, no_color),
        cursor_controls=tty and bool(term) and term != "dumb",
        synchronized_output=_synchronized_output_supported(
            tty,
            term,
            term_program,
            sync_override,
        ),
    )


def terminal_capabilities(stream: Any) -> TerminalCapabilities:
    """Return cached terminal capabilities for ``stream`` and its environment."""
    return _probe_terminal_capabilities(
        is_tty(stream),
        os.environ.get("TERM", "").strip().casefold(),
        os.environ.get("COLORTERM", "").strip().casefold(),
        "NO_COLOR" in os.environ,
        os.environ.get("TERM_PROGRAM", "").strip().casefold(),
        os.environ.get("CAMBIUM_SYNCHRONIZED_OUTPUT", "").strip().casefold(),
    )


def terminal_color_depth(stream: Any) -> int:
    """Return the supported color level: 0, 16, 256, or 24-bit truecolor."""
    return terminal_capabilities(stream).color_depth


def supports_synchronized_output(stream: Any) -> bool:
    """Return whether DECSET 2026 is safe for the terminal stream."""
    return terminal_capabilities(stream).synchronized_output


@contextmanager
def synchronized_update(stream: Any, *, enabled: bool | None = None) -> Iterator[None]:
    """Batch one terminal update with DECSET 2026 when the capability is known."""
    use_sync = supports_synchronized_output(stream) if enabled is None else enabled
    if not use_sync:
        yield
        return

    stream.write(SYNCHRONIZED_UPDATE_BEGIN)
    try:
        yield
    finally:
        stream.write(SYNCHRONIZED_UPDATE_END)
        stream.flush()


class SynchronizedOutput:
    """Text stream proxy that brackets explicitly marked frame updates."""

    def __init__(self, stream: Any, *, enabled: bool = False) -> None:
        self.stream = stream
        self.enabled = enabled
        self._active = False
        self._lock = RLock()

    def isatty(self) -> bool:
        return is_tty(self.stream)

    def write(self, value: str) -> int:
        with self._lock:
            if self._active and value == _FRAME_CURSOR_REPOSITION:
                try:
                    self.stream.write(SYNCHRONIZED_UPDATE_END)
                finally:
                    self._active = False
            return self.stream.write(value)

    def flush(self) -> None:
        with self._lock:
            self.stream.flush()

    @contextmanager
    def frame(self) -> Iterator[None]:
        """Bracket one renderer frame while leaving prompts and edits untouched."""
        if not self.enabled:
            yield
            return
        with self._lock:
            self.stream.write(SYNCHRONIZED_UPDATE_BEGIN)
            self._active = True
        try:
            yield
        finally:
            with self._lock:
                if self._active:
                    try:
                        self.stream.write(SYNCHRONIZED_UPDATE_END)
                    finally:
                        self._active = False
                self.stream.flush()

    def __getattr__(self, name: str) -> Any:
        return getattr(self.stream, name)


__all__ = [
    "SynchronizedOutput",
    "SYNCHRONIZED_UPDATE_BEGIN",
    "SYNCHRONIZED_UPDATE_END",
    "TerminalCapabilities",
    "is_tty",
    "synchronized_update",
    "supports_cursor_controls",
    "supports_synchronized_output",
    "terminal_capabilities",
    "terminal_color_depth",
]
