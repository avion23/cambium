"""Accepted result-boundary contract scenarios."""

from __future__ import annotations

import json
from pathlib import Path

from cambium.results import (
    status_from_wire,
    wire_to_child_result,
)
from cambium.supervisor import MAX_ENVELOPE_FIELD_CHARS, MAX_ENVELOPE_ITEMS, _Runtime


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


def test_compaction_suspension_keeps_status_when_reason_mentions_provider_timeout() -> None:
    wire = _wire(status="suspended", failure_reason="summary provider timeout; work preserved")
    assert status_from_wire(wire) == "suspended"
    assert wire_to_child_result(wire)["status"] == "suspended"
    assert status_from_wire({**wire, "timeout": True}) == "timeout"


def test_child_result_producer_caps_non_ascii_resume_envelope(tmp_path: Path) -> None:
    huge = "😀" * (MAX_ENVELOPE_FIELD_CHARS // 4 + 1)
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
    assert len(envelope["summary"].encode("utf-8")) <= MAX_ENVELOPE_FIELD_CHARS
    assert len(envelope["unified_diff"].encode("utf-8")) <= MAX_ENVELOPE_FIELD_CHARS
    assert envelope["diff_truncated"] is True
    assert len(envelope["commits"]) == len(envelope["files_changed"]) == MAX_ENVELOPE_ITEMS
    assert len(envelope["commits"][0].encode("utf-8")) <= MAX_ENVELOPE_FIELD_CHARS
    assert len(envelope["files_changed"][0].encode("utf-8")) <= MAX_ENVELOPE_FIELD_CHARS
