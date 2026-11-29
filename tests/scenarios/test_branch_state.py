"""Focused scenarios for the immutable branch-state projection."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

import cambium
from cambium.branch_state import (
    BranchState,
    FailureSource,
    Lifecycle,
    from_json,
    inspect_state,
    reduce,
)
from cambium.situation import render_situation_frame
from cambium.store import CRITICAL_KINDS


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


def test_critical_kinds_and_suspension_lifecycle_keep_unknown_events_zero() -> None:
    state = BranchState()
    for seq, kind in enumerate(sorted(CRITICAL_KINDS), start=1):
        state = reduce(state, _event(seq, kind, "root", generation=1))
    assert state.unknown_events == 0
    assert state.unknown_event_kinds == ()

    paused = inspect_state(
        [
            _event(1, "run_task", "root", generation=1),
            _event(2, "compaction_deferred", "root", generation=1),
            _event(3, "response_chunk", "root", generation=1, index=0, text="hi", final=True),
            _event(4, "tool_output_artifact", "root", generation=1, sha256="abc"),
            _event(5, "compaction_paused", "root", generation=1),
        ]
    )
    assert paused.unknown_events == 0
    assert paused.lifecycle is Lifecycle.SUSPENDED

    suspended = inspect_state(
        [
            _event(1, "run_task", "root", generation=1),
            _event(2, "task_suspended", "root", generation=1, reason="turn_limit"),
        ]
    )
    assert suspended.unknown_events == 0
    assert suspended.lifecycle is Lifecycle.SUSPENDED


def test_usage_event_cached_tokens_none_falls_back_cleanly() -> None:
    from_prompt_details = inspect_state(
        [
            _event(
                1,
                "usage_event",
                "root",
                generation=1,
                usage={
                    "input_tokens": 100,
                    "output_tokens": 10,
                    "input_tokens_details": {"cached_tokens": None},
                    "prompt_tokens_details": {"cached_tokens": 17},
                },
            )
        ]
    )
    assert from_prompt_details.usage.cached_tokens == 17

    from_top_level = inspect_state(
        [
            _event(
                1,
                "usage_event",
                "root",
                generation=1,
                usage={
                    "input_tokens": 100,
                    "output_tokens": 10,
                    "input_tokens_details": {"cached_tokens": None},
                    "cache_read_input_tokens": 29,
                },
            )
        ]
    )
    assert from_top_level.usage.cached_tokens == 29

    explicit_zero = inspect_state(
        [
            _event(
                1,
                "usage_event",
                "root",
                generation=1,
                usage={
                    "input_tokens": 100,
                    "output_tokens": 10,
                    "input_tokens_details": {"cached_tokens": 0},
                    "cache_read_input_tokens": 29,
                },
            )
        ]
    )
    assert explicit_zero.usage.cached_tokens == 0


def test_situation_frame_emits_provider_lease_once() -> None:
    state = inspect_state(
        [
            _event(
                1,
                "task_assigned",
                "root",
                generation=1,
                provider="openai",
                model="gpt-5",
            )
        ]
    )
    assert state.resources.provider_lease == "openai/gpt-5"
    frame = render_situation_frame(state)
    assert frame.count("provider_lease") == 1
    assert "  provider_lease: openai/gpt-5" in frame


def test_public_api_exports_and_lazy_imports() -> None:
    expected = [
        "__version__",
        "OneShotConfig",
        "run_oneshot",
        "run_plan",
        "InteractiveSession",
        "inspect_state",
        "inspect_session",
        "compare_runs",
    ]
    assert cambium.__all__ == expected
    for name in expected:
        assert getattr(cambium, name) is not None
    with pytest.raises(AttributeError):
        _ = cambium.nonexistent_public_symbol

    src_root = str(Path(__file__).resolve().parents[2] / "src")
    env = dict(os.environ)
    env["PYTHONPATH"] = (
        f"{src_root}{os.pathsep}{env['PYTHONPATH']}" if env.get("PYTHONPATH") else src_root
    )
    script = (
        "import sys, cambium, cambium.oneshot, cambium.supervisor, cambium.worker, "
        "cambium.eval_harness, cambium.render, cambium.doctor, cambium.tools; "
        "assert not any(m.startswith('cambium.ui') for m in sys.modules); "
        "assert 'dspy' not in sys.modules; "
        "from cambium import OneShotConfig, run_oneshot, run_plan, InteractiveSession, "
        "inspect_state, inspect_session, compare_runs, __version__; "
        "assert all([OneShotConfig, run_oneshot, run_plan, InteractiveSession, "
        "inspect_state, inspect_session, compare_runs, __version__]); "
        "assert not any(m.startswith('cambium.ui') for m in sys.modules)"
    )
    subprocess.run([sys.executable, "-c", script], env=env, check=True)
