"""Focused deterministic and bounded SituationFrame scenarios."""

from __future__ import annotations

from dataclasses import replace

from cambium.branch_state import BranchState, Usage, inspect_state
from cambium.situation import SECTION_ORDER, render_situation_frame


def _events() -> list[dict]:
    return [
        {
            "seq": 1,
            "kind": "task_assigned",
            "task_id": "root",
            "payload": {
                "session_id": "session-1",
                "task": "repair the parser",
                "repo": "/repo",
                "worktree": "/session/wt",
                "branch": "cambium/root",
                "constraints": ["keep the public API stable"],
                "done_when": ["focused test passes"],
                "verification": ["python -m pytest tests/test_parser.py -q"],
                "writable_scope": ["src/parser.py", "tests/test_parser.py"],
                "tools": ["read_batch", "edit_file", "run_shell"],
            },
        },
        {
            "seq": 2,
            "kind": "child_admitted",
            "task_id": "root",
            "payload": {
                "child_task_id": "review-1",
                "parent_task_id": "root",
                "child_kind": "review",
                "context_mode": "fresh",
                "placement": "spread",
                "critical": True,
            },
        },
        {
            "seq": 3,
            "kind": "context_checkpoint",
            "task_id": "root",
            "payload": {
                "epoch": 2,
                "checkpoint_ref": "root/epoch-002.json",
                "cache_key": {"provider": "provider-a", "model": "model-a"},
            },
        },
        {
            "seq": 4,
            "kind": "tool_event",
            "task_id": "root",
            "payload": {
                "tool": "read_batch",
                "turn": 1,
                "batch_index": 0,
                "ok": True,
            },
        },
    ]


def test_same_replayed_state_renders_byte_identically() -> None:
    state = inspect_state(_events())
    replayed = BranchState.from_json(state.to_json())

    first = render_situation_frame(state)
    second = render_situation_frame(replayed)

    assert first == second
    assert [line for line in first.splitlines() if line in SECTION_ORDER] == list(SECTION_ORDER)
    assert 'frame_sha256="' in first.splitlines()[0]


def _usage_event() -> dict:
    return {
        "seq": 5,
        "kind": "usage_event",
        "task_id": "review-1",
        "payload": {
            "provider": "provider-b",
            "model": "model-b",
            "call_kind": "action",
            "usage": {
                "input_tokens": 1200,
                "output_tokens": 450,
                "input_tokens_details": {"cached_tokens": 800},
                "total_tokens": 1650,
            },
            "latency_s": 2.5,
            "estimated_cost_usd": 0.0042,
        },
    }


def test_child_row_carries_recorded_usage_evidence() -> None:
    state = inspect_state([*_events(), _usage_event()])

    frame = render_situation_frame(state)
    replayed = render_situation_frame(BranchState.from_json(state.to_json()))
    assert frame == replayed

    row = next(
        line
        for line in frame.splitlines()
        if line.startswith("  child: ") and "branch_id=review-1" in line
    )
    assert "calls=1" in row
    assert "input_tokens=1200" in row
    assert "output_tokens=450" in row
    assert "cached_tokens=800" in row
    assert "estimated_cost_usd=0.0042" in row


def test_child_row_omits_usage_before_any_recorded_call() -> None:
    frame = render_situation_frame(inspect_state(_events()))

    assert "calls=" not in frame
    row = next(line for line in frame.splitlines() if "branch_id=review-1" in line)
    assert row.endswith("model=unknown")


def test_zero_estimate_is_recorded_but_missing_estimate_is_unknown() -> None:
    zero = _usage_event()
    zero["payload"]["estimated_cost_usd"] = 0.0
    row = next(
        line
        for line in render_situation_frame(inspect_state([*_events(), zero])).splitlines()
        if "branch_id=review-1" in line
    )
    assert "estimated_cost_usd=0" in row
    assert "cost_estimate_coverage=1/1" in row
    assert "cost_estimate_status=unknown" not in row

    del zero["payload"]["estimated_cost_usd"]
    row = next(
        line
        for line in render_situation_frame(inspect_state([*_events(), zero])).splitlines()
        if "branch_id=review-1" in line
    )
    assert "estimated_cost_usd=" not in row
    assert "cost_estimate_coverage=0/1" in row
    assert "cost_estimate_status=unknown" in row
    # These rows describe estimate-field coverage, not tariffs or billing.
    assert "billing" not in row and "tariff" not in row and "free" not in row


def test_resources_recorded_values_survive_item_cap() -> None:
    state = BranchState(
        usage=Usage(
            calls=9,
            input_tokens=5000,
            output_tokens=800,
            cached_tokens=2000,
            estimated_cost_usd=0.013,
        )
    )

    frame = render_situation_frame(state)

    assert "  input_tokens: 5000" in frame
    assert "  output_tokens: 800" in frame
    assert "  cached_tokens: 2000" in frame
    assert "  estimated_cost_usd: 0.013" in frame
    # Unknown placeholders still render after recorded values.
    assert "  remaining_wall_s: unknown" in frame


def test_recorded_child_attempt_rows_obey_frame_and_section_caps() -> None:
    state = inspect_state([*_events(), _usage_event()])
    child = state.children[0]
    state = replace(
        state, children=tuple(replace(child, branch_id=f"review-{index}") for index in range(16))
    )
    frame = render_situation_frame(state)
    children = frame.split("\nCHILDREN\n", 1)[1].split("\nRESOURCES\n", 1)[0]
    assert len(frame.encode("utf-8")) <= 12 * 1024
    assert len(("CHILDREN\n" + children + "\n").encode("utf-8")) <= 2 * 1024
    assert children.count("  child:") <= 12
    assert "calls=1" in children and "estimated_cost_usd=0.0042" in children
    assert "truncated CHILDREN" in children and "branch_history(action=branches)" in children


def test_assignment_lane_availability_reaches_frame_without_usage() -> None:
    state = inspect_state(
        [
            {
                "seq": 1,
                "kind": "task_assigned",
                "task_id": "root",
                "payload": {"task": "repair", "alternative_lane_available": True},
            }
        ]
    )

    assert state.resources.alternative_lane_available is True
    assert "alternative_lane_available: true" in render_situation_frame(state)
