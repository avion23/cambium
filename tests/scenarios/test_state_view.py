"""Model and operator inspection share one turn-local, read-only projection."""

from __future__ import annotations

import pytest

from cambium.branch_history import BranchHistoryError, query_branch_history
from cambium.state_view import load_state
from cambium.store import EventStore


def test_projected_tool_reference_is_scoped_and_reopenable_across_turns(tmp_path):
    root = tmp_path / "session"
    for turn in (1, 2):
        path = root / f"turn-{turn:04d}" / ".cambium" / "events.db"
        path.parent.mkdir(parents=True)
        store = EventStore(path)
        try:
            store.append(
                {
                    "kind": "tool_event",
                    "task_id": "root",
                    "payload": {
                        "tool": "shell",
                        "cmd": "ls",
                        "generation": 1,
                        "turn": 2,
                        "batch_index": 0,
                        "ok": True,
                    },
                }
            )
        finally:
            store.close()

    state = load_state(tmp_path / "session")

    # The projection carries the source turn. The identical identity exists
    # in both turns, so the unscoped form is exactly the ambiguity
    # branch_history rejects: the projected scope is what makes the
    # reference reopenable.
    ref = state.tool_events[0].evidence_ref
    assert ref == "tool:root:1:2:0@turn-0002"
    with pytest.raises(BranchHistoryError, match="ambiguous"):
        query_branch_history(root, {"action": "tool", "ref": "tool:root:1:2:0"})
