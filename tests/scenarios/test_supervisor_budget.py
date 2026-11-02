"""Supervisor budget forwarding and child-admission scenarios."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest

from cambium.schemas import TOOL_SCHEMAS, validate_tool_call
from cambium.supervisor import (
    _prepare_child_budget,
    _proposal_parent_budget,
    _Runtime,
)


def _delegate_schema() -> dict[str, object]:
    return next(schema for schema in TOOL_SCHEMAS if schema.get("name") == "delegate")


def test_zero_budgets_are_forwarded_by_both_worker_payload_builders(tmp_path: Path) -> None:
    runtime = _Runtime(tmp_path, None)
    spec = {
        "task_id": "task-1",
        "task": "run without limits",
        "repo": str(tmp_path),
        "worktree_path": str(tmp_path),
        "branch": "task-1",
        "base_commit": "base",
        "max_turns": 0,
        "max_tokens": 0,
    }

    run_payload = runtime._run_payload(spec, wall_budget=120, generation=1)
    _, init_message = runtime._build_generation_init_message(
        spec,
        tmp_path,
        "task-1",
        1,
        heartbeat_interval=5,
        heartbeat_timeout=30,
        remaining_wall_budget=120,
    )

    assert run_payload["max_turns"] == run_payload["max_tokens"] == 0
    assert init_message["max_turns"] == init_message["max_tokens"] == 0


def test_zero_max_turns_validates_and_flows_through_child_budget() -> None:
    schema = _delegate_schema()
    request = {
        "name": "delegate",
        "arguments": {
            "child_task_id": "child-1",
            "spec": {"task": "run", "max_turns": 0},
        },
    }
    assert validate_tool_call(schema, request) == []

    prepared, decision = _prepare_child_budget(
        {"max_turns": 0},
        {
            "child_task_id": "child-1",
            "spec": dict(request["arguments"]["spec"]),
            "_parent_budget": {"max_turns": None, "max_wall_s": 120},
        },
    )
    assert prepared["spec"]["max_turns"] == 0
    assert decision is not None
    assert decision["admitted"]["max_turns"] == 0
    assert decision["parent_remaining"]["max_turns"] is None
    assert decision["clamped"] == []

    prepared, decision = _prepare_child_budget({"max_turns": 10}, _proposal(0, 4))
    assert prepared["spec"]["max_turns"] == 4
    assert decision is not None
    assert decision["admitted"]["max_turns"] == 4
    assert decision["parent_remaining"]["max_turns"] == 4
    assert decision["clamped"] == ["max_turns"]

    with pytest.raises(ValueError, match="child max_turns must be an integer >= 0"):
        _prepare_child_budget(
            {"max_turns": 0},
            {"child_task_id": "child-1", "spec": {"task": "run", "max_turns": -1}},
        )


def _proposal(max_turns: int, snapshot: int | None) -> dict[str, object]:
    return {
        "child_task_id": "child-1",
        "spec": {"max_turns": max_turns},
        "_parent_budget": {"max_turns": snapshot, "max_wall_s": 120},
    }


def test_unlimited_parent_keeps_unlimited_snapshot_and_child_requests() -> None:
    state = SimpleNamespace(
        spec={"max_turns": 0},
        turn=900,
        envelope={"turn": 901},
        wall_deadline=200,
        loop=SimpleNamespace(time=lambda: 100),
    )
    snapshot = _proposal_parent_budget(state)
    assert snapshot == {"max_turns": None, "max_wall_s": 100}

    for child_turns in (0, 12):
        prepared, decision = _prepare_child_budget(
            {"max_turns": 0},
            {
                "child_task_id": "child-1",
                "spec": {"max_turns": child_turns},
                "_parent_budget": snapshot,
            },
        )
        assert prepared["spec"]["max_turns"] == child_turns
        assert decision is not None
        assert decision["admitted"]["max_turns"] == child_turns
        assert decision["parent_remaining"]["max_turns"] is None


def test_finite_parent_clamps_unlimited_and_positive_child_requests() -> None:
    parent = {"max_turns": 10}
    for requested, remaining in ((0, 4), (8, 4), (2, 4)):
        proposal = _proposal(requested, remaining)
        prepared, decision = _prepare_child_budget(parent, proposal)
        assert prepared["spec"]["max_turns"] == min(requested or remaining, remaining)
        assert decision is not None
        assert decision["parent_remaining"]["max_turns"] == remaining
        assert ("max_turns" in decision["clamped"]) == (requested in (0, 8))


def test_finite_parent_exhaustion_is_not_unlimited() -> None:
    state = SimpleNamespace(
        spec={"max_turns": 5},
        turn=5,
        envelope=None,
        wall_deadline=200,
        loop=SimpleNamespace(time=lambda: 100),
    )
    snapshot = _proposal_parent_budget(state)
    assert snapshot["max_turns"] == 0

    with pytest.raises(ValueError, match="no remaining parent budget"):
        _prepare_child_budget(
            {"max_turns": 5},
            {"child_task_id": "child-1", "spec": {"max_turns": 0}, "_parent_budget": snapshot},
        )
