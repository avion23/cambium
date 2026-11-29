"""Pure append-only summary trunk invariants."""

from __future__ import annotations

import json

import pytest

import cambium.summary_trunk as summary_trunk
from cambium.summary_trunk import (
    SummaryTrunkError,
    append_summary_entry,
    build_summary_request,
    parse_summary_response,
    summary_entries,
)

HEAD = [
    {"role": "system", "content": "stable system"},
    {"role": "user", "content": "<cambium-task>task</cambium-task>"},
]


def test_corrections_and_closed_work_survive_folds_and_k0() -> None:
    trunk = list(HEAD)
    deltas = [
        {
            "facts_added": ["F1: old conclusion"],
            "decisions_added": ["D1: old design"],
            "open_items": ["O1: recheck joined code", "O2: inspect quota reset"],
            "verification_results": ["V1: check passed at head abc"],
        },
        {
            "facts_invalidated": ["F1"],
            "facts_added": ["F1: corrected conclusion"],
            "decisions_superseded": ["D1"],
            "decisions_added": ["D1: direct implementation"],
            "open_items_resolved": ["O1"],
            "verification_invalidated": ["V1"],
        },
        {"open_items_resolved": ["O1"], "verification_results": ["V2: joined check at head def"]},
    ]
    history = []
    for turn, delta in enumerate(deltas, 1):
        raw = [{"role": "user", "content": f"observed transition {turn}"}]
        _, expected = build_summary_request(trunk, raw, through_turn=turn)
        entry = parse_summary_response(
            json.dumps(
                {
                    "objective": "complete review",
                    "outcome": "recorded",
                    **delta,
                }
            ),
            expected,
        )
        trunk = append_summary_entry(trunk, entry)
        history.append(trunk[-1]["content"])
    rolled, state, sources = summary_trunk.rollover_summary_trunk(trunk)
    assert state.facts == ("F1: corrected conclusion",)
    assert state.decisions == ("D1: direct implementation",)
    assert state.open_work == ("O2: inspect quota reset",)
    assert state.verification_state == ("V2: joined check at head def",)
    assert [m["content"] for m in trunk[2:]] == history
    assert len(sources) == 3
    assert summary_trunk.compile_k0_projection(summary_entries(rolled)) == state


def test_identical_raw_tail_across_distinct_turns_folds_and_rolls_over() -> None:
    """Repeating an identical read/check at a later turn must not fail as duplicate."""
    trunk = list(HEAD)
    repeated_raw = [
        {
            "role": "assistant",
            "content": (
                '{"type":"tool_call","calls":[{"name":"read_batch",'
                '"arguments":{"paths":["a.txt"]}}]}'
            ),
        },
        {"role": "user", "content": "tool read_batch ok=True\n--- a.txt ---\nhello\n"},
    ]
    for turn in (2, 4):
        _, expected = build_summary_request(trunk, repeated_raw, through_turn=turn)
        entry = parse_summary_response(
            json.dumps({"objective": "inspect a.txt", "outcome": f"read at turn {turn}"}),
            expected,
            raw_tail=repeated_raw,
        )
        trunk = append_summary_entry(trunk, entry)

    entries = summary_entries(trunk)
    assert len(entries) == 2
    assert entries[0].source_sha256 == entries[1].source_sha256
    assert [e.through_turn for e in entries] == [2, 4]

    # Non-increasing through_turn remains rejected.
    with pytest.raises(SummaryTrunkError, match="through_turn must increase monotonically"):
        build_summary_request(trunk, repeated_raw, through_turn=4)

    rolled, _state, sources = summary_trunk.rollover_summary_trunk(trunk)
    assert len(sources) == 2
    assert len(summary_entries(rolled)) == 1


def test_build_summary_request_preserves_tools_with_tool_choice_none() -> None:
    """Passing tools keeps native-tool prefix alignment while disabling tool calls."""
    raw = [{"role": "user", "content": "observed output"}]
    without_tools, _ = build_summary_request(HEAD, raw, through_turn=1)
    assert "tools" not in without_tools
    assert "tool_choice" not in without_tools

    tools = [{"name": "read_batch", "description": "read files", "parameters": {"type": "object"}}]
    with_tools, _ = build_summary_request(HEAD, raw, through_turn=1, tools=tools)
    assert with_tools["tools"] == tools
    assert with_tools["tool_choice"] == "none"
