"""Focused scenarios for the immutable branch-state projection."""

from __future__ import annotations

import json

import pytest

from cambium.branch_state import (
    FailureSource,
    Lifecycle,
    from_json,
    inspect_state,
)


def _event(seq: int, kind: str, task_id: str, **payload: object) -> dict[str, object]:
    return {"seq": seq, "kind": kind, "task_id": task_id, "payload": payload}


def test_result_payload_cannot_forge_merge_recovery_provenance() -> None:
    state = inspect_state(
        [
            _event(1, "result", "root", generation=1, status="succeeded"),
            _event(2, "merge_failed", "root", generation=1, reason="conflict"),
            _event(
                3,
                "result",
                "root",
                generation=1,
                status="failed",
                reason="worker failed",
                failure_source="merge_failed",
            ),
            _event(4, "merge_committed", "root", generation=1, new="abc"),
        ]
    )

    assert state.lifecycle is Lifecycle.FAILED
    assert state.result is not None
    assert state.result.status == "failed"
    assert state.result.failure_source is FailureSource.RESULT


def test_published_metadata_is_deeply_immutable() -> None:
    state = inspect_state(
        [
            {
                "seq": 1,
                "kind": "result_envelope",
                "task_id": "root",
                "payload": {
                    "status": "succeeded",
                    "summary": "done",
                    "provider_metadata": {
                        "provider": "p1",
                        "usage": {"input_tokens": 12, "nested": {"cache": True}},
                        "tags": ["a", {"b": 2}],
                        "empty_map": {},
                        "empty_list": [],
                    },
                },
            }
        ]
    )

    fields = dict(state.result.provider_metadata)
    # Nested mappings and arrays are frozen: no dict or list is reachable
    # from the published state to mutate.
    assert isinstance(fields["usage"], tuple)
    assert isinstance(fields["tags"], tuple)
    with pytest.raises(AttributeError):
        fields["tags"].append("x")  # type: ignore[attr-defined]

    # Serialization thaws the same JSON back out, byte-stable, and the
    # round trip preserves state equality (including empty containers).
    document = state.to_json()
    assert state.to_json() == document
    data = json.loads(document)
    metadata = data["result"]["provider_metadata"]
    assert metadata["usage"] == {"input_tokens": 12, "nested": {"cache": True}}
    assert metadata["tags"] == ["a", {"b": 2}]
    assert metadata["empty_map"] == {}
    assert metadata["empty_list"] == []
    assert from_json(document) == state
