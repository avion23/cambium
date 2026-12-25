"""Terminal stream capability probes and synchronized frame output."""

from __future__ import annotations

import asyncio
import codecs
import os
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from threading import RLock
from typing import Any

from ..atomic_file import replace_text
from ..textutil import ansi_color_depth, terminal_grapheme_spans_raw

SYNCHRONIZED_UPDATE_BEGIN = "\x1b[?2026h"
SYNCHRONIZED_UPDATE_END = "\x1b[?2026l"
_FRAME_CURSOR_REPOSITION = "\x1b[1A\r"
_ESCAPE_TIMEOUT_S = 0.03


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


def _previous_boundary(text: str, cursor: int) -> int:
    return next(
        (start for start, end, _ in terminal_grapheme_spans_raw(text) if end >= cursor),
        len(text),
    )


def _next_boundary(text: str, cursor: int) -> int:
    return next(
        (end for _, end, _ in terminal_grapheme_spans_raw(text) if end > cursor),
        len(text),
    )


def _line_cell_width(text: str) -> int:
    return sum(width for _, _, width in terminal_grapheme_spans_raw(text))


def _index_at_cell(text: str, cells: int) -> int:
    """Return a grapheme boundary at or before ``cells`` terminal cells."""

    if cells <= 0:
        return 0
    used = 0
    index = 0
    for _boundary, next_boundary, width in terminal_grapheme_spans_raw(text):
        if used + width > cells:
            break
        used += width
        index = next_boundary
    return index


def _line_bounds(text: str, cursor: int) -> tuple[int, int]:
    """Return start/end indexes of the line containing ``cursor``."""

    start = text.rfind("\n", 0, cursor) + 1
    end = text.find("\n", cursor)
    return start, len(text) if end < 0 else end


def _is_text_character(char: str) -> bool:
    """Accept printable text and the joiner needed by emoji graphemes."""

    return char.isprintable() or char == "\u200d"


class TerminalInput:
    def __init__(
        self,
        fd: int,
        timeline: Any,
        history_path: Path,
        interrupt: Callable[[], str | None],
        focus: Callable[[], None],
    ) -> None:
        import termios

        self.fd, self.timeline = fd, timeline
        self.history_path, self.interrupt, self.focus = history_path, interrupt, focus
        self.loop = asyncio.get_running_loop()
        self.queue: asyncio.Queue[str | None] = asyncio.Queue()
        self.decoder = codecs.getincrementaldecoder("utf-8")("replace")
        self.pending = ""
        self._escape_timer: asyncio.TimerHandle | None = None
        self.text, self.cursor = "", 0
        self.pasting = False
        self._suppress_lf = False
        self._bracketed_paste = supports_cursor_controls(timeline.stream)
        self.reading = False
        self.block: list[str] | None = None
        self.continued: list[str] = []
        self.saved = termios.tcgetattr(fd)
        try:
            self.history = history_path.read_text().splitlines()[-1000:]
        except (OSError, UnicodeError):
            self.history = []
        self.history_index = len(self.history)
        self.draft = ""
        mode = termios.tcgetattr(fd)
        input_flags = "IXON IXOFF IXANY IGNBRK IGNPAR ICRNL INLCR IGNCR BRKINT PARMRK INPCK ISTRIP"
        local_flags = "ECHO ECHONL ECHOE ECHOK ECHOKE ECHOCTL ECHOPRT ICANON ISIG IEXTEN"
        for index, flags in ((0, input_flags), (3, local_flags)):
            for flag_name in flags.split():
                mode[index] &= ~getattr(termios, flag_name, 0)
        mode[6][termios.VMIN], mode[6][termios.VTIME] = 1, 0
        termios.tcsetattr(fd, termios.TCSANOW, mode)
        try:
            self.loop.add_reader(fd, self._read_ready)
            if self._bracketed_paste:
                self.timeline.stream.write("\x1b[?2004h")
                self.timeline.stream.flush()
        except BaseException:
            self._safe_remove_reader()
            try:
                termios.tcsetattr(fd, termios.TCSANOW, self.saved)
            except (OSError, termios.error):
                pass
            raise

    def _safe_remove_reader(self) -> None:
        try:
            self.loop.remove_reader(self.fd)
        except (OSError, RuntimeError, ValueError):
            pass

    def _cancel_escape_timer(self) -> None:
        if self._escape_timer is not None:
            self._escape_timer.cancel()
            self._escape_timer = None

    def _schedule_escape_timer(self) -> None:
        self._cancel_escape_timer()
        self._escape_timer = self.loop.call_later(_ESCAPE_TIMEOUT_S, self._flush_pending_escape)

    def _flush_pending_escape(self) -> None:
        self._escape_timer = None
        if self.pending == "\x1b":
            self.pending = ""
            if not self.pasting:
                self._key("\x1b")
            self._paint()
        elif self.pending.startswith(("\x1b[", "\x1bO")):
            self.pending = ""

    def _write_history(self) -> None:
        if not self.history:
            return
        self.history_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        replace_text(
            self.history_path, "\n".join(self.history[-1000:]) + "\n", newline="", mode=0o600
        )

    def close(self) -> None:
        import termios

        self._cancel_escape_timer()
        self._safe_remove_reader()
        try:
            termios.tcsetattr(self.fd, termios.TCSANOW, self.saved)
        except (OSError, termios.error):
            pass
        if self._bracketed_paste:
            try:
                self.timeline.stream.write("\x1b[?2004l")
                self.timeline.stream.flush()
            except (OSError, ValueError):
                pass  # Output may already be disconnected during frontend teardown.
        try:
            self._write_history()
        except OSError:
            pass  # Optional editor history must not prevent terminal restoration or exit.

    async def read(self) -> str | None:
        if not self.queue.empty():
            return self.queue.get_nowait()
        self.reading = True
        label = "…" if self.block is not None or self.continued else "›"
        self.timeline.move_to_input(label=label)
        self._paint()
        try:
            return await self.queue.get()
        finally:
            self.reading = False

    def _paint(self) -> None:
        self.timeline.set_input(self.text, self.cursor, paint=self.reading)

    def _insert(self, text: str) -> None:
        self.text = self.text[: self.cursor] + text + self.text[self.cursor :]
        self.cursor += len(text)

    def _submit(self, value: str | None) -> None:
        if value:
            # Native history is line-oriented. Keep multiline prompts in durable
            # session history instead of splitting them into executable lines.
            if "\n" not in value and (not self.history or value != self.history[-1]):
                self.history.append(value)
        self.text, self.cursor, self.draft = "", 0, ""
        self.history_index = len(self.history)
        self._paint()
        self.timeline.hide_cursor(commit=True)
        self.reading = False
        self.queue.put_nowait(value)

    def _enter(self) -> None:
        value = self.text
        self.text, self.cursor = "", 0
        if self.block is not None:
            if value.strip() == ">>>":
                value, self.block = "\n".join(self.block), None
            else:
                self.block.append(value)
                if self.reading:
                    self.timeline.move_to_input(label="…")
                return
        elif value.strip() == "<<<":
            self.block = []
            if self.reading:
                self.timeline.move_to_input(label="…")
            return
        elif value.endswith("\\"):
            self.continued.append(value[:-1])
            if self.reading:
                self.timeline.move_to_input(label="…")
            return
        elif self.continued:
            value = "\n".join([*self.continued, value])
            self.continued.clear()
        self._submit(value)

    def _delete_word(self) -> None:
        start, _ = _line_bounds(self.text, self.cursor)
        end = self.cursor
        skipping_space = True
        spans = terminal_grapheme_spans_raw(self.text)
        for previous, following, _ in reversed(spans):
            if previous >= end:
                continue
            if end <= start:
                break
            space = self.text[previous : min(following, end)].isspace()
            if not space:
                skipping_space = False
            elif not skipping_space:
                break
            end = previous
        self.text = self.text[:end] + self.text[self.cursor :]
        self.cursor = end

    def _move_vertical(self, key: str) -> None:
        # Arrow keys edit a multiline draft instead of replacing it with history.
        start, current_end = _line_bounds(self.text, self.cursor)
        column = _line_cell_width(self.text[start : self.cursor])
        if key == "\x1b[A" and start:
            previous_end = start - 1
            previous = self.text.rfind("\n", 0, previous_end) + 1
            self.cursor = previous + _index_at_cell(self.text[previous:previous_end], column)
        elif key == "\x1b[B":
            if current_end < len(self.text):
                following = self.text.find("\n", current_end + 1)
                following_end = len(self.text) if following < 0 else following
                following_start = current_end + 1
                self.cursor = following_start + _index_at_cell(
                    self.text[following_start:following_end], column
                )

    def _edit_key(self, key: str) -> bool:
        if key in {"\x1b[D", "\x02"}:
            self.cursor = _previous_boundary(self.text, self.cursor)
        elif key in {"\x1b[C", "\x06"}:
            self.cursor = _next_boundary(self.text, self.cursor)
        elif key in {
            "\x1b[H",
            "\x1bOH",
            "\x1b[1~",
            "\x01",
        }:
            self.cursor = self.text.rfind("\n", 0, self.cursor) + 1
        elif key in {
            "\x1b[F",
            "\x1bOF",
            "\x1b[4~",
            "\x05",
        }:
            end = self.text.find("\n", self.cursor)
            self.cursor = len(self.text) if end < 0 else end
        elif key in {"\x7f", "\x08"} and self.cursor:
            start = _previous_boundary(self.text, self.cursor)
            self.text = self.text[:start] + self.text[self.cursor :]
            self.cursor = start
        elif key == "\x1b[3~" or (key == "\x04" and self.text):
            end = _next_boundary(self.text, self.cursor)
            self.text = self.text[: self.cursor] + self.text[end:]
        elif key == "\x15":
            start, _ = _line_bounds(self.text, self.cursor)
            self.text = self.text[:start] + self.text[self.cursor :]
            self.cursor = start
        elif key == "\x0b":
            _, end = _line_bounds(self.text, self.cursor)
            self.text = self.text[: self.cursor] + self.text[end:]
        elif key == "\x17":
            self._delete_word()
        elif key in {"\x1b[A", "\x1b[B"} and "\n" in self.text:
            self._move_vertical(key)
        elif key in {"\x1b[A", "\x1b[B"}:
            if self.history_index == len(self.history):
                self.draft = self.text
            change = -1 if key == "\x1b[A" else 1
            self.history_index = min(len(self.history), max(0, self.history_index + change))
            self.text = (
                self.history[self.history_index]
                if self.history_index < len(self.history)
                else self.draft
            )
            self.cursor = len(self.text)
        else:
            return False
        return True

    def _key(self, key: str) -> None:
        # POSIX terminals commonly report Enter as CRLF.  We process CR as
        # the submit event and discard only its immediately following LF,
        # including when the pair is split across separate reads.
        if key == "\n" and self._suppress_lf:
            self._suppress_lf = False
            return
        self._suppress_lf = key in {"\r", "\x1b\r"}
        if key == "\x1b[200~":
            self.pasting = True
        elif key == "\x1b[201~":
            self.pasting = False
        elif key == "\x1b[17~":  # F6 selects another lane without submitting the draft.
            self.focus()
        elif self._edit_key(key):
            return
        elif key == "\x03":
            self.block, self.continued = None, []
            self._submit(self.interrupt())
        elif key == "\x04":
            self._submit(None)
        elif key in {"\r", "\n"}:
            self._enter()
        elif key in {"\x1b\r", "\x1b\n"}:
            self._insert("\n")
        elif key == "\t" or (len(key) == 1 and _is_text_character(key)):
            self._insert("    " if key == "\t" else key)

    @staticmethod
    def _control_string_end(text: str, *, allow_bel: bool) -> int | None:
        start = 2 if text.startswith("\x1b") else 1
        index = start
        while index < len(text):
            char = text[index]
            if allow_bel and char == "\x07":
                return index + 1
            if char == "\x9c":
                return index + 1
            if char == "\x1b":
                if index + 1 >= len(text):
                    return None
                if text[index + 1] == "\\":
                    return index + 2
            index += 1
        return None

    def _consume_escape_sequence(self) -> tuple[bool, str | None]:
        """Advance past one escape/control sequence; return (need_more, key)."""
        if self.pending.startswith(("\x90", "\x98", "\x9d", "\x9e", "\x9f")):
            end = self._control_string_end(self.pending, allow_bel=self.pending[0] == "\x9d")
            if end is None:
                return True, None
            self.pending = self.pending[end:]
            return False, None
        if len(self.pending) == 1:
            self._schedule_escape_timer()
            return True, None
        introducer = self.pending[1]
        if introducer in "]P^_X":
            end = self._control_string_end(self.pending, allow_bel=introducer == "]")
            if end is None:
                return True, None
            self.pending = self.pending[end:]
            return False, None
        if introducer in "[O":
            sequence_end = next(
                (i for i in range(2, len(self.pending)) if "@" <= self.pending[i] <= "~"),
                None,
            )
            if sequence_end is None:
                self._schedule_escape_timer()
                return True, None
            key = self.pending[: sequence_end + 1]
            self.pending = self.pending[sequence_end + 1 :]
            return False, key
        key, self.pending = self.pending[:2], self.pending[2:]
        return False, key

    def _read_ready(self) -> None:
        self._cancel_escape_timer()
        try:
            data = os.read(self.fd, 65536)
            if not data:
                self._safe_remove_reader()
                self._submit(None)
                return
            self.pending += self.decoder.decode(data)
            while self.pending:
                introducers = ("\x1b", "\x90", "\x98", "\x9d", "\x9e", "\x9f")
                if self.pasting and not self.pending.startswith(introducers):
                    # Insert a paste chunk once, not by repeatedly copying the
                    # whole draft for each character. Leave split CRLF intact.
                    positions = [
                        pos for token in introducers if (pos := self.pending.find(token)) >= 0
                    ]
                    end = min(positions) if positions else -1
                    if end < 0:
                        end = len(self.pending) - int(self.pending.endswith("\r"))
                    if not end:
                        break
                    text, self.pending = self.pending[:end], self.pending[end:]
                    text = text.replace("\r\n", "\n").replace("\r", "\n")
                    self._insert(
                        "".join(char for char in text if _is_text_character(char) or char in "\n\t")
                    )
                    continue
                if self.pending.startswith(introducers):
                    need_more, maybe_key = self._consume_escape_sequence()
                    if need_more:
                        break
                    if maybe_key is None:
                        continue
                    key = maybe_key
                else:
                    key, self.pending = self.pending[0], self.pending[1:]
                if self.pasting and key != "\x1b[201~":
                    if len(key) == 1 and (_is_text_character(key) or key in "\r\n\t"):
                        self._insert("\n" if key == "\r" else key)
                else:
                    self._key(key)
            self._paint()
        except OSError:
            self._safe_remove_reader()
            self._submit(None)


__all__ = [
    "SynchronizedOutput",
    "SYNCHRONIZED_UPDATE_BEGIN",
    "SYNCHRONIZED_UPDATE_END",
    "TerminalCapabilities",
    "TerminalInput",
    "is_tty",
    "supports_cursor_controls",
    "terminal_capabilities",
    "terminal_color_depth",
]
