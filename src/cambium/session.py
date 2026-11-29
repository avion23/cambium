"""Read-only view of completed Cambium supervisor sessions.

A session is one caller-owned directory whose artifacts live in its
``.cambium/`` state directory: the canonical root result at
``.cambium/result.json`` (written by :func:`cambium.results.write_result`) and
the durable event log at ``.cambium/events.db`` (written by
:class:`cambium.store.EventStore`). Interactive roots keep those artifacts in
``turn-NNNN/`` children; readers expose the newest completed turn as the root
session view.

Sessions for one repository live in ``<repo>/.cambium/sessions/``
(:func:`session_root`). This module never creates or writes the artifacts it
inspects. The durable event log is not part of the result view; readers that
need it stream it through ``cambium.supervisor.read_events``.
"""

from __future__ import annotations

import json
import math
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

_TURN_DIR_RE = re.compile(r"turn-(\d{4,})")


@dataclass(frozen=True, slots=True)
class SessionView:
    """One completed session's root result record, or its newest turn's."""

    path: Path
    result: dict[str, Any]


def session_root(repo: Path) -> Path:
    """Return the directory that holds the sessions for ``repo``."""
    return Path(repo).resolve() / ".cambium" / "sessions"


def _result_paths(path: Path) -> list[Path]:
    """The root result file, else completed interactive turn results oldest first.

    Empty when ``path`` holds neither, i.e. it is not a completed session.
    Turn directories must be canonical (``turn-NNNN``) and not symlinks.
    """
    root_result = path / ".cambium" / "result.json"
    if root_result.is_file():
        return [root_result]
    try:
        children = tuple(path.iterdir())
    except OSError:
        return []
    turns: list[tuple[int, Path]] = []
    for child in children:
        match = _TURN_DIR_RE.fullmatch(child.name)
        if match is None or child.name != f"turn-{int(match[1]):04d}":
            continue
        result = child / ".cambium" / "result.json"
        if not child.is_symlink() and child.is_dir() and result.is_file():
            turns.append((int(match[1]), result))
    return [result for _number, result in sorted(turns)]


def _read_result(path: Path) -> dict[str, Any]:
    """Read one result record, preserving its path in errors."""
    with open(path, encoding="utf-8") as stream:
        record = json.load(stream)
    if not isinstance(record, dict):
        raise ValueError(f"session result is not a JSON object: {path}")
    return record


def _timestamp(value: Any) -> float:
    if isinstance(value, bool) or not isinstance(value, int | float):
        return float("-inf")
    try:
        number = float(value)
    except OverflowError:
        return float("-inf")
    return number if math.isfinite(number) else float("-inf")


def list_sessions(root: Path) -> list[Path]:
    """Return completed sessions under ``root``, oldest first.

    Ordering is ascending ``(ended_at, started_at, name)`` from each session's
    current result. Strict: every result of a session (each turn of an
    interactive root) must parse to a JSON object; otherwise a ValueError
    names the invalid sessions instead of hiding them.
    """
    sessions_root = Path(root).resolve()
    if not sessions_root.is_dir():
        return []
    valid: list[tuple[tuple[float, float, str], Path]] = []
    invalid: list[Path] = []
    for child in sessions_root.iterdir():
        paths = _result_paths(child) if child.is_dir() else []
        if not paths:
            continue
        try:
            record = [_read_result(path) for path in paths][-1]
        except (OSError, ValueError):
            invalid.append(child)
            continue
        key = (_timestamp(record.get("ended_at")), _timestamp(record.get("started_at")), child.name)
        valid.append((key, child))
    if invalid:
        shown = ", ".join(str(path) for path in sorted(invalid, key=lambda path: path.name)[:3])
        raise ValueError(f"{len(invalid)} invalid session(s) under the session root: {shown}")
    return [path for _key, path in sorted(valid)]


def latest_session(root: Path) -> Path | None:
    """Return the most recent completed session under ``root``, or ``None``."""
    sessions = list_sessions(root)
    return sessions[-1] if sessions else None


def show_session(path: Path) -> SessionView:
    """Read one session's current result: the root result, else the newest turn's.

    Only the displayed result is read; a missing session raises the ordinary
    missing-root-result ``FileNotFoundError``.
    """
    session_path = Path(path)
    paths = _result_paths(session_path)
    result = paths[-1] if paths else session_path / ".cambium" / "result.json"
    return SessionView(path=session_path.resolve(), result=_read_result(result))


__all__ = ["SessionView", "latest_session", "list_sessions", "session_root", "show_session"]
