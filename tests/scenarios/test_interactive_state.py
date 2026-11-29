"""Exercise interactive state against real files, locks and durable event stores."""

from __future__ import annotations

import os
from dataclasses import asdict
from pathlib import Path
from typing import Any

import pytest

from cambium import interactive, oneshot
from cambium.checkpoints import write_epoch_checkpoint
from cambium.interactive_state import (
    BRANCH_GENERATION_FIELD,
    BRANCH_START_TURN_FIELD,
    INTERACTIVE_TASK_ID,
    ContextSeed,
    InteractiveSessionBusyError,
    InteractiveSessionError,
    InteractiveSessionLock,
    atomic_json,
    checkpoint_path,
    context_seed_from_event,
    copy_seed,
    default_session_branch,
    durable_turn_evidence,
    interactive_history_dirs,
    is_reconnectable,
    iter_durable_context_seeds,
    listed_turn_dirs,
    parse_manifest_counters,
    parse_manifest_seed,
    read_interactive_manifest,
    read_manifest_document,
)
from cambium.store import EventStore
from cambium.worker_config import AgentConfig


def test_lock_recovers_stale_metadata_and_excludes_another_owner(tmp_path: Path) -> None:
    path = tmp_path / ".cambium" / "session.lock"
    atomic_json(path, {"pid": -1, "released": False})
    first = InteractiveSessionLock(path)
    second = InteractiveSessionLock(path)

    with first:
        assert first.recovered_stale
        assert read_manifest_document(path)["pid"] == os.getpid()
        with pytest.raises(InteractiveSessionBusyError):
            second.acquire()

    assert read_manifest_document(path)["released"] is True
    with second:
        assert not second.recovered_stale


def test_manifest_and_turn_directory_policy(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    root = repo / ".cambium" / "sessions" / "run-example"
    turn1 = root / "turn-0001"
    turn2 = root / "turn-0002"
    turn3 = root / "turn-0003"
    for path in (turn1, turn2, turn3, root / "turn-4", root / "unrelated"):
        path.mkdir(parents=True)
    (root / "turn-0004").symlink_to(turn3, target_is_directory=True)
    manifest = root / ".cambium" / "interactive.json"
    document = {
        "schema": 1,
        "repo": str(repo),
        "turn": 2,
        "branch_generation": 2,
        "branch_start_turn": 1,
    }
    atomic_json(manifest, document)
    assert read_interactive_manifest(manifest, repo) == document
    assert parse_manifest_counters(document, 3) == (2, 2, 1)
    assert listed_turn_dirs(root) == ((1, turn1), (2, turn2), (3, turn3))
    assert interactive_history_dirs(turn3) == (turn2, turn3)
    assert not is_reconnectable(root, repo)

    store = EventStore(turn2 / ".cambium" / "events.db")
    store.close()
    assert is_reconnectable(root, repo)
    with pytest.raises(InteractiveSessionError, match="another repository"):
        read_interactive_manifest(manifest, tmp_path)
    with pytest.raises(InteractiveSessionError, match="implausibly ahead"):
        parse_manifest_counters({**document, "turn": 100}, 3)
    with pytest.raises(InteractiveSessionError, match="turn is invalid"):
        parse_manifest_counters({**document, "turn": True}, 3)
    with pytest.raises(ValueError):
        atomic_json(manifest, {**document, "bad": float("nan")})
    assert read_manifest_document(manifest) == document


def _write_turn_plan(
    turn_dir: Path, repo: Path, *, context_reuse: bool = False
) -> dict[str, Any]:
    task = {
        "task_id": INTERACTIVE_TASK_ID,
        "task": "inspect source",
        "repo": str(repo),
        "worktree_path": str(turn_dir / "wt"),
        "branch": default_session_branch(turn_dir),
        BRANCH_GENERATION_FIELD: 1,
        BRANCH_START_TURN_FIELD: 0,
        "context_reuse": context_reuse,
    }
    atomic_json(turn_dir / "plan.json", {"tasks": [task]})
    return task


def _event(
    kind: str, payload: dict[str, Any], *, generation: int = 1
) -> dict[str, Any]:
    if kind == "session_ended":
        return {"kind": kind, "payload": payload}
    return {
        "kind": kind,
        "task_id": INTERACTIVE_TASK_ID,
        "generation": generation,
        "payload": payload,
    }


def _write_events(turn_dir: Path, events: list[dict[str, Any]]) -> None:
    store = EventStore(turn_dir / ".cambium" / "events.db")
    try:
        for event in events:
            assert store.append(event) is not None
    finally:
        store.close()


def _successful_events(task: dict[str, Any]) -> list[dict[str, Any]]:
    return [
        _event("task_assigned", task),
        _event("result", {"status": "succeeded", "response_valid": True}),
        _event("exit", {"reason": "done"}),
        _event(
            "session_ended",
            {"session_status": "ended", "results": {INTERACTIVE_TASK_ID: "succeeded"}},
        ),
    ]


@pytest.mark.parametrize(
    ("variant", "valid"),
    [
        ("success", True),
        ("missing-session-end", False),
        ("wrong-generation", False),
        ("foreign-assignment", False),
        ("late-failure", False),
        ("recoverable-merge", True),
        ("required-context", False),
    ],
)
def test_durable_evidence_needs_ordered_root_success(
    tmp_path: Path, variant: str, valid: bool
) -> None:
    repo = tmp_path / "repo"
    turn_dir = tmp_path / "turn-0001"
    task = _write_turn_plan(turn_dir, repo, context_reuse=variant == "required-context")
    events = _successful_events(task)
    if variant == "missing-session-end":
        events.pop()
    elif variant == "wrong-generation":
        events[2]["generation"] = 2
    elif variant == "foreign-assignment":
        events[0]["payload"] = {**task, "repo": str(tmp_path / "foreign")}
    elif variant == "late-failure":
        events.append(_event("worker_failed", {}))
    elif variant == "recoverable-merge":
        events.insert(1, _event("merge_failed", {"internal": True, "recoverable": True}))
    _write_events(turn_dir, events)
    assert durable_turn_evidence(
        turn_dir, branch_generation=1, branch_start_turn=0, turn=1, expected_repo=repo
    ) == (valid, None)
    assert durable_turn_evidence(turn_dir, branch_generation=2) == (False, None)
    assert durable_turn_evidence(turn_dir, expected_repo=tmp_path) == (False, None)


def test_checkpoint_seed_is_validated_and_copied_from_durable_turn(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    turn_dir = tmp_path / "turn-0001"
    task = _write_turn_plan(turn_dir, repo, context_reuse=True)
    config = AgentConfig(
        task_id=INTERACTIVE_TASK_ID,
        generation=1,
        task=task["task"],
        worktree=None,
        base_commit=None,
        fanout_config=None,
        max_turns=5,
        max_tokens=1000,
        shell_permission=False,
        network_permission=False,
        heartbeat_interval_s=0.1,
        max_wall_s=60.0,
        checkpoint_root=turn_dir / ".cambium" / "checkpoints",
    )
    checkpoint = write_epoch_checkpoint(
        config,
        turn=1,
        epoch=1,
        provider_messages=[{"role": "system", "content": "system"}],
        continuation_suffix=[{"role": "user", "content": "prompt"}],
        provider="test-provider",
        model="test-model",
        tools_sha256="0" * 64,
    )
    assert checkpoint is not None
    context = _event(
        "context_checkpoint",
        {
            "checkpoint_ref": checkpoint.checkpoint_ref,
            "epoch": checkpoint.epoch,
            "cache_key": asdict(checkpoint.cache_key),
        },
    )
    events = _successful_events(task)
    events.insert(1, context)
    _write_events(turn_dir, events)
    valid, seed = durable_turn_evidence(turn_dir, expected_repo=repo)
    assert valid and isinstance(seed, ContextSeed)
    assert seed.checkpoint_ref == checkpoint.checkpoint_ref
    assert seed.provider == "test-provider"
    assert seed.descriptor["model"] == "test-model"
    assert [item[2] for item in iter_durable_context_seeds(turn_dir)] == [seed]

    manifest_seed = {**asdict(seed), "source_session": str(seed.source_session)}
    assert parse_manifest_seed(manifest_seed) == seed
    destination = tmp_path / "turn-0002"
    copy_seed(seed, destination)
    source_path = checkpoint_path(turn_dir, seed.checkpoint_ref)
    copied = checkpoint_path(destination, seed.checkpoint_ref)
    assert copied.read_bytes() == source_path.read_bytes()
    with pytest.raises(InteractiveSessionError, match="already exists"):
        copy_seed(seed, destination)
    with pytest.raises(InteractiveSessionError, match="confined relative"):
        checkpoint_path(turn_dir, "../escape")

    wrong_generation = {**context, "generation": 2}
    assert context_seed_from_event(turn_dir, wrong_generation, strict=True) is None
    source_path.write_text("{}", encoding="utf-8")
    assert durable_turn_evidence(turn_dir, expected_repo=repo) == (False, None)


def test_extracted_public_types_and_branch_name_are_reexported() -> None:
    assert interactive.ContextSeed is ContextSeed
    assert interactive.InteractiveSessionError is InteractiveSessionError
    assert interactive.InteractiveSessionBusyError is InteractiveSessionBusyError
    assert oneshot.default_session_branch is default_session_branch
