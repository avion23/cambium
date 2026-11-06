from __future__ import annotations

import asyncio
import hashlib
import json
from pathlib import Path

import pytest

from cambium import branch_history
from cambium.branch_history import query_branch_history
from cambium.redact import Redactor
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
        handle.write(json.dumps({
            "seq": 6, "kind": "tool_output_artifact", "task_id": "child",
            "payload": {"task_id": "child", "generation": 1, "turn": 2, "batch_index": 0,
                        "output_ref": ".cambium/spill/available.txt",
                        "output_sha256": hashlib.sha256(artifact).hexdigest(),
                        "output_bytes": len(artifact)},
        }) + "\n")
    counts = {"_events": 0, "_regular_json": 0, "_artifact_pages": 0}
    for name in counts:
        original = getattr(branch_history, name)

        def counted(*args, _name=name, _original=original, **kwargs):
            counts[_name] += 1
            return _original(*args, **kwargs)

        monkeypatch.setattr(branch_history, name, counted)
    result = asyncio.run(run_tool(
        "branch_history",
        {"action": "tool", "ref": "tool:child:1:2:0", "output_offset": 4, "output_limit": 7},
        ToolContext(tmp_path, redactor=Redactor(secret_values=[secret])),
    ))
    assert result.ok and counts == {"_events": 1, "_regular_json": 1, "_artifact_pages": 1}
    assert secret in result.output and secret not in result.safe_output
    assert secret[4:11] in result.fragments
    assert secret[4:11] not in result.safe_output
    assert spill.read_bytes() == artifact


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


def test_history_redacts_legacy_artifacts_before_pagination(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    shaped = "sk-" + "SYNTHETICONLY" * 3
    registered = "SYNTHETIC-REGISTERED-ONLY-93827"
    redactor = Redactor(secret_values=[registered])
    raw = f"start\n{shaped}\n{registered}\nend\n".encode()
    session = _write_session(tmp_path, evidence=raw.decode())
    monkeypatch.setenv("CAMBIUM_SESSION_ID", str(session))
    event_reads: list[Path] = []
    original_events = branch_history._events

    def count_event_reads(root: Path):
        event_reads.append(root)
        yield from original_events(root)

    monkeypatch.setattr(branch_history, "_events", count_event_reads)
    artifact_reads = 0
    original_artifact_pages = branch_history._artifact_pages

    def count_artifact_reads(*args, **kwargs):
        nonlocal artifact_reads
        artifact_reads += 1
        return original_artifact_pages(*args, **kwargs)

    monkeypatch.setattr(branch_history, "_artifact_pages", count_artifact_reads)
    spill = session / ".cambium/spill/legacy.txt"
    spill.parent.mkdir()
    spill.write_bytes(raw)
    events_path = session / ".cambium/events.db"
    with events_path.open("a") as handle:
        handle.write(
            json.dumps(
                {
                    "seq": 6,
                    "kind": "tool_output_artifact",
                    "task_id": "child",
                    "generation": 1,
                    "payload": {
                        "turn": 2,
                        "output_ref": ".cambium/spill/legacy.txt",
                        "output_bytes": len(raw),
                        "output_sha256": hashlib.sha256(raw).hexdigest(),
                    },
                }
            )
            + "\n"
        )
    expected = redactor.redact_escaped(raw.decode()).encode()
    for offset in range(len(expected)):
        result = asyncio.run(
            run_tool(
                "branch_history",
                {
                    "action": "tool",
                    "ref": "tool:child:1:2:0",
                    "output_offset": offset,
                    "output_limit": 7,
                },
                ToolContext(tmp_path, redactor=redactor),
            )
        )
        assert result.ok, result.error
        assert shaped in result.output and registered in result.output
        assert result.safe_output is not None
        assert shaped not in result.safe_output and registered not in result.safe_output
        artifact = result.safe_output.split("tool_output_artifact:\n", 1)[1].split("\n", 1)[1]
        page = artifact.split("\nnext_output_offset=", 1)[0]
        assert page == expected[offset : offset + 7].decode()
    assert len(event_reads) == len(expected)
    assert artifact_reads == len(expected)
    operator_result = query_branch_history(
        session,
        {"action": "tool", "ref": "tool:child:1:2:0", "output_offset": 0, "output_limit": 7},
        redactor=redactor,
    )
    assert shaped not in operator_result and registered not in operator_result
    # Retrieval redacts its projection without rewriting historical evidence.
    assert spill.read_bytes() == raw


def test_model_history_does_not_unmask_redacted_checkpoints(tmp_path: Path) -> None:
    marker = "SYNTHETIC-PERSISTED-HISTORY-93827"
    session = _write_session(tmp_path, evidence="quote: ***")
    model_result, safe_result = query_branch_history(
        session,
        {"action": "transcript", "task_id": "child"},
        redactor=Redactor(secret_values=[marker]),
        model_context=True,
    )
    assert "quote: ***" in model_result and marker not in model_result
    assert "quote: ***" in safe_result and marker not in safe_result
