"""Pure append-only summary trunk invariants."""

from __future__ import annotations

import json

import cambium.summary_trunk as summary_trunk
from cambium.summary_trunk import (
    append_summary_entry,
    build_summary_request,
    parse_summary_response,
    summary_entries,
)

HEAD = [
    {"role": "system", "content": "stable system"},
    {"role": "user", "content": "<cambium-task>task</cambium-task>"},
]
TAIL_1 = [
    {"role": "assistant", "content": '{"type":"plan","steps":["inspect"]}'},
    {"role": "user", "content": "tool read_batch ok=True\nlarge output"},
]
TAIL_2 = [
    {"role": "assistant", "content": '{"type":"tool_call","name":"edit_file"}'},
    {"role": "user", "content": "tool edit_file ok=True\nchanged a.py"},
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
