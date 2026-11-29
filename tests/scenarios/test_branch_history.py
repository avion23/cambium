from __future__ import annotations

import asyncio
import hashlib
import json
from pathlib import Path

import pytest

from cambium import branch_history
from cambium.tools import ToolContext, run_tool


def test_paged_artifact_returns_cut_provenance_without_another_query(tmp_path, monkeypatch):
    secret = "SYNTHETIC-HISTORY-ONLY-93827"
    session = _write_session(tmp_path, evidence="available " + secret)
    monkeypatch.setenv("CAMBIUM_SESSION_ID", str(session))
    artifact = (secret + "\nend\n").encode()
    spill = session / ".cambium/spill/available.txt"
    spill.parent.mkdir()
    spill.write_bytes(artifact)
    events_path = session / ".cambium/events.db"
    with events_path.open("a") as handle:
        handle.write(
            json.dumps(
                {
                    "seq": 6,
                    "kind": "tool_output_artifact",
                    "task_id": "child",
                    "payload": {
                        "task_id": "child",
                        "generation": 1,
                        "turn": 2,
                        "batch_index": 0,
                        "output_ref": ".cambium/spill/available.txt",
                        "output_sha256": hashlib.sha256(artifact).hexdigest(),
                        "output_bytes": len(artifact),
                    },
                }
            )
            + "\n"
        )
    counts = {"_events": 0, "_regular_json": 0, "_artifact_page": 0}
    for name in counts:
        original = getattr(branch_history, name)

        def counted(*args, _name=name, _original=original, **kwargs):
            counts[_name] += 1
            return _original(*args, **kwargs)

        monkeypatch.setattr(branch_history, name, counted)
    result = asyncio.run(
        run_tool(
            "branch_history",
            {"action": "tool", "ref": "tool:child:1:2:0", "output_offset": 4, "output_limit": 7},
            ToolContext(tmp_path),
        )
    )
    assert result.ok and counts == {"_events": 1, "_regular_json": 1, "_artifact_page": 1}
    assert secret[4:11] in result.output
    assert spill.read_bytes() == artifact


@pytest.mark.parametrize(
    ("observation", "error"),
    [
        ("tool read_batch ok=True\nparser evidence", None),
        ("tool read_batch ok=false\n", "disagrees with the tool event"),
        ("tool write_file ok=true\n", "does not match the tool event"),
        ("tool read_batch\n", "missing its exact header"),
    ],
)
def test_tool_replay_validates_recorded_observation_header(tmp_path, observation, error):
    session = _write_session(tmp_path)
    checkpoint = session / ".cambium/checkpoints/child/turn-002.json"
    document = json.loads(checkpoint.read_text(encoding="utf-8"))
    document["transcript"][-1]["content"] = observation
    checkpoint.write_text(json.dumps(document), encoding="utf-8")
    query = {"action": "tool", "ref": "tool:child:1:2:0"}
    if error is None:
        assert "tool_observation:\n" + observation in branch_history.query_branch_history(
            session, query
        )
        return
    with pytest.raises(branch_history.BranchHistoryError, match=error):
        branch_history.query_branch_history(session, query)


def _write_session(
    tmp_path: Path, *, name: str = "session", evidence: str = "parser evidence"
) -> Path:
    session = tmp_path / name
    event_dir = session / ".cambium"
    event_dir.mkdir(parents=True)
    checkpoint = event_dir / "checkpoints" / "child" / "turn-002.json"
    checkpoint.parent.mkdir(parents=True)
    checkpoint.write_text(
        json.dumps(
            {
                "generation": 1,
                "turn": 2,
                "transcript": [
                    {"role": "user", "content": "inspect parser"},
                    {
                        "role": "assistant",
                        "content": json.dumps(
                            {
                                "type": "tool_call",
                                "name": "read_batch",
                                "arguments": {"paths": ["src/parser.py"]},
                            }
                        ),
                    },
                    {
                        "role": "user",
                        "content": f"tool read_batch ok=True\n{evidence}",
                    },
                ],
            }
        ),
        encoding="utf-8",
    )
    events = [
        {
            "seq": 1,
            "kind": "child_admitted",
            "payload": {
                "task_id": "root",
                "parent_task_id": "root",
                "child_task_id": "child",
                "context_mode": "semantic",
                "placement": "spread",
            },
            "task_id": "root",
        },
        {
            "seq": 2,
            "kind": "tool_event",
            "payload": {
                "task_id": "child",
                "generation": 1,
                "turn": 2,
                "tool": "read_batch",
                "cmd": 'read_batch {"paths": ["src/parser.py"]}',
                "ok": True,
                "duration_ms": 7,
            },
            "task_id": "child",
            "generation": 1,
        },
        {
            "seq": 3,
            "kind": "checkpoint",
            "payload": {
                "task_id": "child",
                "generation": 1,
                "turn": 2,
                "state_ref": str(checkpoint),
            },
            "task_id": "child",
            "generation": 1,
        },
        {
            "seq": 4,
            "kind": "usage_event",
            "payload": {"task_id": "child", "provider": "provider-b", "turn": 2},
            "task_id": "child",
        },
        {
            "seq": 5,
            "kind": "result",
            "payload": {"task_id": "child", "status": "succeeded"},
            "task_id": "child",
        },
    ]
    (event_dir / "events.db").write_text(
        "".join(json.dumps(event) + "\n" for event in events),
        encoding="utf-8",
    )
    return session
