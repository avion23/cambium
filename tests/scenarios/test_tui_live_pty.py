"""PTY helpers imported by unchanged acceptance tests; no offline PTY tests."""

from __future__ import annotations

import errno
import fcntl
import os
import pty
import select
import signal
import struct
import subprocess
import sys
import termios
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
SRC_DIR = REPO_ROOT / "src"
# The live timeline uses a normal-buffer timeline.  Its managed input prompt
# starts after a clear-line operation; there is no fixed frame to move over.
_PROMPT_REPAINT = b"\x1b[2K\xe2\x80\xba "


def _set_size(fd: int, columns: int, rows: int = 30) -> None:
    fcntl.ioctl(fd, termios.TIOCSWINSZ, struct.pack("HHHH", rows, columns, 0, 0))


def _spawn_tui(repo: Path, provider_file: Path, *args: str) -> tuple[subprocess.Popen[bytes], int]:
    env = os.environ.copy()
    env["PYTHONPATH"] = os.pathsep.join(filter(None, [str(SRC_DIR), env.get("PYTHONPATH")]))
    env.update(
        {
            "CAMBIUM_PROVIDERS": str(provider_file),
            "PYTHONFAULTHANDLER": "1",
            "TERM": "xterm-256color",
            "NO_PROXY": "127.0.0.1,localhost",
            "no_proxy": "127.0.0.1,localhost",
        }
    )
    master_fd, slave_fd = pty.openpty()
    _set_size(slave_fd, 110)

    def _claim_tty() -> None:
        fcntl.ioctl(0, termios.TIOCSCTTY, 0)

    try:
        process = subprocess.Popen(
            [sys.executable, "-m", "cambium", "tui", "--repo", str(repo), *args],
            stdin=slave_fd,
            stdout=slave_fd,
            stderr=slave_fd,
            cwd=repo,
            env=env,
            start_new_session=True,
            preexec_fn=_claim_tty,
        )
    finally:
        os.close(slave_fd)
    _set_size(master_fd, 110)
    return process, master_fd


def _read_into(fd: int, output: bytearray, timeout: float) -> bool:
    ready, _, _ = select.select([fd], [], [], max(0.0, timeout))
    if not ready:
        return False
    try:
        data = os.read(fd, 65536)
    except OSError as exc:
        if exc.errno != errno.EIO:
            raise
        return False
    output.extend(data)
    return bool(data)


def _read_until(
    fd: int, output: bytearray, marker: bytes, timeout: float, *, after: int = 0
) -> None:
    deadline = time.monotonic() + timeout
    while marker not in output[after:] and time.monotonic() < deadline:
        _read_into(fd, output, deadline - time.monotonic())
    assert marker in output[after:], output[-1000:].decode("utf-8", "replace")


def _wait_exit(process: subprocess.Popen[bytes], fd: int, output: bytearray, timeout: float) -> int:
    deadline = time.monotonic() + timeout
    while process.poll() is None and time.monotonic() < deadline:
        _read_into(fd, output, 0.05)
    if process.poll() is None:
        raise AssertionError("TUI did not exit before the deadline")
    while _read_into(fd, output, 0):
        pass
    return process.returncode


def _kill_child(process: subprocess.Popen[bytes]) -> None:
    if process.poll() is not None:
        return
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        return
    process.wait()
