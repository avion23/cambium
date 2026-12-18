"""Accepted result-boundary contract scenarios."""

from __future__ import annotations

import json
import shlex
from pathlib import Path

import pytest

from cambium.results import (
    Result,
    status_from_wire,
    wire_to_child_result,
)
from cambium.supervisor import (
    MAX_ENVELOPE_FIELD_CHARS,
    MAX_ENVELOPE_ITEMS,
    TaskResult,
    _build_session_result,
    _Runtime,
)
from cambium.worker_config import MAX_SUMMARY_CHARS


def _wire(**overrides: object) -> dict[str, object]:
    wire: dict[str, object] = {
        "type": "result_envelope",
        "request_id": "request-1",
        "generation": 4,
        "status": "succeeded",
        "exit_code": 0,
        "commits": ["abc123"],
        "files_changed": ["src/example.py"],
        "diff": "diff --git a/src/example.py b/src/example.py",
        "diff_truncated": False,
        "summary": "updated the example",
        "metrics": {"metric_score": 0.84, "metric_breakdown": {"tests": 1.0}},
        "failure_reason": "wire-only failure detail",
        "started_at": 10.0,
        "ended_at": 11.0,
        "stdout": "wire stdout",
        "stderr": "wire stderr",
        "scratchpad": "CANARY scratchpad",
        "reasoning": "CANARY reasoning",
        "trajectory": [{"tool": "CANARY"}],
    }
    wire.update(overrides)
    return wire


def test_child_mapper_allowlist_and_scratchpad_canary() -> None:
    child = wire_to_child_result(_wire(parent_task_id="parent-1"))
    assert child["parent_task_id"] == "parent-1"
    assert child["unified_diff"].startswith("diff --git")
    assert set(child) == {
        "parent_task_id",
        "unified_diff",
        "diff_truncated",
        "summary",
        "metric_score",
        "metric_breakdown",
        "commits",
        "files_changed",
        "status",
    }
    assert "CANARY" not in json.dumps(child)


@pytest.mark.parametrize(
    ("fields", "expected"),
    [
        ({"merge_status": "Complete"}, "done"),
        ({"merge_status": {"exit_code": 0}}, "done"),
        ({"merge_status": "unknown"}, "failed"),
        ({"evaluator_status": "approved"}, "done"),
        ({"evaluator_status": {"rejected": "yes"}}, "rejected"),
        ({"evaluator_status": "unknown", "timeout": True}, "rejected"),
    ],
)
def test_result_verdicts_fail_closed(fields, expected) -> None:
    assert status_from_wire(_wire(**fields)) == expected


def test_child_result_sequences_are_validated_and_copied() -> None:
    commits = ["a", "b"]
    child = wire_to_child_result(_wire(commits=commits, files_changed=("file",)))
    assert child["commits"] == commits and child["commits"] is not commits
    assert child["files_changed"] == ["file"]
    with pytest.raises(TypeError, match="must contain strings"):
        wire_to_child_result(_wire(commits=[1]))


def test_compaction_suspension_keeps_status_when_reason_mentions_provider_timeout() -> None:
    wire = _wire(status="suspended", failure_reason="summary provider timeout; work preserved")
    assert status_from_wire(wire) == "suspended"
    assert wire_to_child_result(wire)["status"] == "suspended"
    assert status_from_wire({**wire, "timeout": True}) == "timeout"


def test_child_result_producer_caps_non_ascii_resume_envelope(tmp_path: Path) -> None:
    huge = "😀" * (MAX_SUMMARY_CHARS // 4 + 1)
    runtime = _Runtime(tmp_path, None)
    runtime._child_result_by_task["child"] = _wire(
        parent_task_id="root",
        unified_diff=huge,
        summary=huge,
        commits=[huge] * (MAX_ENVELOPE_ITEMS + 1),
        files_changed=[huge] * (MAX_ENVELOPE_ITEMS + 1),
    )

    payload = runtime._child_results_for_resume("root", ["child"], checkpoint_ref="ref", epoch=1)
    envelope = payload["child_results"][0]

    assert set(envelope) == {
        "parent_task_id",
        "unified_diff",
        "diff_truncated",
        "summary",
        "metric_score",
        "metric_breakdown",
        "commits",
        "files_changed",
        "status",
    }
    assert envelope["parent_task_id"] == "root"
    assert envelope["summary"] and envelope["unified_diff"]
    assert MAX_ENVELOPE_FIELD_CHARS < len(envelope["summary"].encode("utf-8")) <= MAX_SUMMARY_CHARS
    assert len(envelope["unified_diff"].encode("utf-8")) <= MAX_ENVELOPE_FIELD_CHARS
    assert envelope["diff_truncated"] is True
    assert len(envelope["commits"]) == len(envelope["files_changed"]) == MAX_ENVELOPE_ITEMS
    assert len(envelope["commits"][0].encode("utf-8")) <= MAX_ENVELOPE_FIELD_CHARS
    assert len(envelope["files_changed"][0].encode("utf-8")) <= MAX_ENVELOPE_FIELD_CHARS


def _supervisor_recovery(tmp_path: Path) -> dict[str, object]:
    session_dir = tmp_path / "session"
    return {
        "suspension_reason": "token_budget",
        "resumable": True,
        "checkpoint_ref": "worker/turn-001.json",
        "salvage_ref": "salvage/worker/1/workspace.diff",
        "worktree_path": str(session_dir / "worker-wt"),
        "progress": {
            "turns_used": 1,
            "tokens_used": 26,
            "commits_so_far": [],
            "next_action": "resume_from_checkpoint",
        },
        "resume_command": f"cambium session resume {session_dir.resolve()}",
    }


def test_root_result_rejects_worker_asserted_recovery_fields(tmp_path: Path) -> None:
    session_dir = tmp_path / "session"
    wire = _wire(
        status="suspended",
        exit_code=5,
        failure_reason=None,
        **_supervisor_recovery(tmp_path),
    )
    recovery = _supervisor_recovery(tmp_path)

    with pytest.raises((TypeError, ValueError)):
        Result.from_wire(
            wire,
            session_dir,
            session_id=str(session_dir.resolve()),
            supervisor_recovery=recovery,
        )


def test_root_result_maps_supervisor_recovery_fields(tmp_path: Path) -> None:
    session_dir = tmp_path / "session"
    recovery = _supervisor_recovery(tmp_path)
    result = Result.from_wire(
        _wire(status="suspended", exit_code=5, failure_reason=None),
        session_dir,
        session_id=str(session_dir.resolve()),
        supervisor_recovery=recovery,
    )
    record = result.to_dict()
    for field, value in recovery.items():
        assert record[field] == value


def test_root_resumable_result_requires_valid_supervisor_checkpoint(tmp_path: Path) -> None:
    session_dir = tmp_path / "session"
    with pytest.raises(ValueError):
        Result.from_wire(
            _wire(status="suspended", exit_code=5, failure_reason=None),
            session_dir,
            session_id=str(session_dir.resolve()),
            supervisor_recovery={
                "suspension_reason": "token_budget",
                "resumable": True,
                "checkpoint_ref": None,
            },
        )


def test_mixed_root_result_keeps_the_single_suspended_task_recovery(tmp_path: Path) -> None:
    session = tmp_path / "session"
    session.mkdir()
    worktree = session / "paused-task-wt"
    checkpoint_ref = "paused-task/turn-001.json"
    salvage_ref = "salvage/paused-task/1/workspace.diff"
    resume_command = shlex.join(["cambium", "session", "resume", str(session.resolve())])
    runtime = _Runtime(session, None)
    runtime._results["done-task"] = TaskResult(task_id="done-task", status="succeeded", exit_code=0)
    runtime._results["paused-task"] = TaskResult(
        task_id="paused-task",
        status="suspended",
        exit_code=5,
        suspension_reason="turn_limit",
        resumable=True,
        checkpoint_ref=checkpoint_ref,
        salvage_ref=salvage_ref,
        worktree_path=str(worktree),
        progress={
            "turns_used": 1,
            "tokens_used": 10,
            "commits_so_far": [],
            "next_action": "resume_from_checkpoint",
        },
        resume_command=resume_command,
    )

    result = _build_session_result(runtime, session, 1.0, cancelled=False)

    assert result.status == "suspended"
    assert result.exit_code == 5
    assert result.suspension_reason == "turn_limit"
    assert result.resumable is True
    assert result.checkpoint_ref == checkpoint_ref
    assert result.salvage_ref == salvage_ref
    assert result.worktree_path == str(worktree)
    assert result.progress == {
        "turns_used": 1,
        "tokens_used": 10,
        "commits_so_far": (),
        "next_action": "resume_from_checkpoint",
    }
    assert result.resume_command == resume_command
