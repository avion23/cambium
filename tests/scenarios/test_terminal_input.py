"""Deterministic POSIX terminal-input and capability regressions."""

from __future__ import annotations

import asyncio
import io
import os
import pty
import termios
from pathlib import Path
from typing import Any

from cambium.terminal_input import TerminalInput


class _Tty(io.StringIO):
    def isatty(self) -> bool:
        return True


class _Timeline:
    def __init__(self, stream: _Tty) -> None:
        self.stream = stream
        self.inputs: list[tuple[str, int, bool]] = []
        self.moves: list[str] = []
        self.hidden = 0

    def set_input(self, text: str, cursor: int, *, paint: bool) -> None:
        self.inputs.append((text, cursor, paint))

    def move_to_input(self, *, label: str) -> None:
        self.moves.append(label)

    def hide_cursor(self, *, commit: bool) -> None:
        del commit
        self.hidden += 1


def _run(coro: Any) -> Any:
    return asyncio.run(coro)


def test_terminal_input_restores_pty_mode_and_disables_bracketed_paste_for_dumb(
    tmp_path: Path,
) -> None:
    async def scenario() -> None:
        master, slave = pty.openpty()
        before = termios.tcgetattr(slave)
        stream = _Tty()
        timeline = _Timeline(stream)
        old_term = os.environ.get("TERM")
        os.environ["TERM"] = "dumb"
        try:
            editor = TerminalInput(
                slave,
                timeline,
                tmp_path / "history",
                interrupt=lambda: None,
                focus=lambda: None,
            )
            try:
                mode = termios.tcgetattr(slave)
                for flag_name in (
                    "IXON",
                    "IXOFF",
                    "IXANY",
                    "IGNBRK",
                    "IGNPAR",
                    "ICRNL",
                    "INLCR",
                    "IGNCR",
                    "BRKINT",
                    "PARMRK",
                    "INPCK",
                    "ISTRIP",
                ):
                    assert mode[0] & getattr(termios, flag_name, 0) == 0
                for flag_name in (
                    "ECHO",
                    "ECHONL",
                    "ICANON",
                    "ISIG",
                    "IEXTEN",
                ):
                    assert mode[3] & getattr(termios, flag_name, 0) == 0
                assert "\x1b[?2004h" not in stream.getvalue()
            finally:
                editor.close()
            assert termios.tcgetattr(slave) == before
            assert "\x1b[?2004l" not in stream.getvalue()
        finally:
            if old_term is None:
                os.environ.pop("TERM", None)
            else:
                os.environ["TERM"] = old_term
            os.close(master)
            os.close(slave)

    _run(scenario())
