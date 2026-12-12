"""Ordinary same-directory atomic replacement; credential hardening lives in auth."""

from __future__ import annotations

import os
import tempfile
from pathlib import Path


def fsync_directory(directory: Path) -> None:
    """Sync directory entries, propagating errors to the caller's durability policy."""
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_CLOEXEC", 0)
    fd = os.open(directory, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def replace_bytes(
    path: Path,
    data: bytes,
    *,
    mode: int | None = None,
    create_parent: bool = False,
    parent_mode: int | None = None,
    fsync_dir: bool = False,
    prefix: str | None = None,
) -> None:
    """Sync and replace a file, cleaning up its temporary file on failure."""
    if create_parent:
        path.parent.mkdir(
            parents=True, exist_ok=True, mode=0o777 if parent_mode is None else parent_mode
        )
    fd, name = tempfile.mkstemp(
        prefix=f".{path.name}." if prefix is None else prefix, suffix=".tmp", dir=path.parent
    )
    try:
        if mode is not None:
            os.fchmod(fd, mode)
        stream = os.fdopen(fd, "wb")
        fd = -1
        with stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, path)
        if fsync_dir:
            fsync_directory(path.parent)
    finally:
        try:
            if fd >= 0:
                os.close(fd)
        finally:
            Path(name).unlink(missing_ok=True)


def replace_text(
    path: Path,
    content: str,
    *,
    encoding: str = "utf-8",
    newline: str | None = "\n",
    mode: int | None = None,
    create_parent: bool = False,
    parent_mode: int | None = None,
    fsync_dir: bool = False,
    prefix: str | None = None,
) -> None:
    """Replace text using the same newline translation as a text-mode file write."""
    if newline not in (None, "", "\n", "\r", "\r\n"):
        raise ValueError(f"illegal newline value: {newline!r}")
    translated = os.linesep if newline is None else newline
    if translated and translated != "\n":
        content = content.replace("\n", translated)
    replace_bytes(
        path,
        content.encode(encoding),
        mode=mode,
        create_parent=create_parent,
        parent_mode=parent_mode,
        fsync_dir=fsync_dir,
        prefix=prefix,
    )
