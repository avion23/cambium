"""Stable printable branch and tool-call references."""

from __future__ import annotations

import re
from typing import Any
from urllib.parse import quote, unquote


class BranchHistoryError(ValueError):
    """A branch-history query or referenced artifact is invalid."""


def branch_ref(task_id: str) -> str:
    """Stable printable reference for one task branch."""
    return f"branch:{quote(task_id, safe='')}"


def tool_ref(
    task_id: str, generation: int, turn: int, batch_index: int = 0, *, session: str = ""
) -> str:
    """Identify a call, including its interactive turn when counters can repeat."""
    suffix = f"@{session}" if session else ""
    return f"tool:{quote(task_id, safe='')}:{generation}:{turn}:{batch_index}{suffix}"


def parse_tool_ref(value: Any) -> tuple[str, int, int, int, str | None]:
    if not isinstance(value, str):
        raise BranchHistoryError("branch_history action=tool requires ref")
    identity, separator, session = value.partition("@")
    if separator and not re.fullmatch(r"turn-[0-9]+", session):
        raise BranchHistoryError("tool ref session must be turn-<number>")
    parts = identity.split(":")
    if len(parts) != 5 or parts[0] != "tool":
        raise BranchHistoryError("tool ref must be tool:<task>:<generation>:<turn>:<index>")
    try:
        task_id = unquote(parts[1])
        generation = int(parts[2])
        turn = int(parts[3])
        batch_index = int(parts[4])
    except ValueError:
        raise BranchHistoryError("tool ref generation, turn, and index must be integers") from None
    if not task_id or generation < 0 or turn < 1 or batch_index < 0:
        raise BranchHistoryError("tool ref contains an invalid task, generation, turn, or index")
    return task_id, generation, turn, batch_index, session if separator else None
