"""Persistent interactive branch and TUI input scenarios."""

from __future__ import annotations

import json
from dataclasses import asdict
from pathlib import Path

import pytest

from cambium import oneshot, worker
from cambium.interactive import InteractiveSession, InteractiveSessionError
from cambium.oneshot import OneShotConfig
from cambium.results import Result, write_result
from cambium.store import EventStore


def _checkpoint_event_from_checkpoint(
    checkpoint: worker.ContextCheckpoint,
    *,
    kind: str = "context_checkpoint",
    folded_from_epoch: int | None = None,
) -> dict[str, object]:
    payload: dict[str, object] = {
        "checkpoint_ref": checkpoint.checkpoint_ref,
        "epoch": checkpoint.epoch,
        "cache_key": asdict(checkpoint.cache_key),
    }
    if folded_from_epoch is not None:
        payload["folded_from_epoch"] = folded_from_epoch
    return {
        "kind": kind,
        "task_id": "interactive-main",
        "generation": checkpoint.generation,
        "payload": payload,
    }


def _write_success_result(turn_dir: Path) -> None:
    session_id = str(turn_dir.resolve())
    result = Result(
        status="done",
        exit_code=0,
        commits=(),
        files_changed=(),
        unified_diff="",
        diff_truncated=False,
        summary="completed",
        metric_score=0.0,
        metric_breakdown={},
        parent_task_id=None,
        event_log_ref=f"sqlite:{turn_dir.resolve() / '.cambium' / 'events.db'}",
        session_id=session_id,
        started_at=1.0,
        ended_at=2.0,
        failure_reason=None,
    )
    write_result(result, turn_dir, session_id=session_id)


def _write_branch_plan(turn) -> None:
    identity = {
        "repo": str(Path(turn.config.repo).resolve()),
        "worktree_path": str((turn.session_dir / "wt").resolve()),
        "branch": oneshot._default_branch(turn.session_dir),
        "task": turn.config.task,
    }
    (turn.session_dir / "plan.json").write_text(
        json.dumps(
            {
                "tasks": [
                    {
                        "task_id": "interactive-main",
                        **identity,
                        "interactive_branch_generation": turn.branch_generation,
                        "interactive_branch_start_turn": turn.branch_start_turn,
                        "context_reuse": True,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )


def _write_valid_context_checkpoint(
    turn_dir: Path,
    *,
    generation: int,
    epoch: int,
    provider: str = "provider-a",
    model: str = "model-a",
) -> worker.ContextCheckpoint:
    config = worker.AgentConfig(
        task_id="interactive-main",
        generation=generation,
        task="interactive checkpoint",
        worktree=None,
        base_commit=None,
        fanout_config=None,
        max_turns=1,
        max_tokens=100,
        shell_permission=False,
        network_permission=False,
        heartbeat_interval_s=1.0,
        max_wall_s=60.0,
        checkpoint_root=turn_dir / ".cambium" / "checkpoints",
    )
    checkpoint = worker._write_epoch_checkpoint(
        config,
        turn=1,
        epoch=epoch,
        messages=[
            {"role": "system", "content": "interactive checkpoint"},
            {"role": "user", "content": "branch history"},
        ],
        provider=provider,
        model=model,
        tools_sha256="a" * 64,
        provider_compat={"provider-a": ("chat_completions", None)},
    )
    assert checkpoint is not None
    return checkpoint


def test_reconnect_promotes_durable_compaction_successor(tmp_path: Path) -> None:
    root = tmp_path / "interactive"
    session = InteractiveSession(OneShotConfig(repo=tmp_path, session_root=root))
    first = session.prepare_turn("inspect")
    old_checkpoint = _write_valid_context_checkpoint(first.session_dir, generation=1, epoch=3)
    old_event = _checkpoint_event_from_checkpoint(old_checkpoint)
    store = EventStore(first.session_dir / ".cambium" / "events.db")
    try:
        store.append(old_event)
    finally:
        store.close()
    session.observe_event(first, old_event)
    session.complete_turn(first, succeeded=True)

    new_checkpoint = _write_valid_context_checkpoint(first.session_dir, generation=1, epoch=4)
    advanced = _checkpoint_event_from_checkpoint(
        new_checkpoint,
        kind="context_epoch_advanced",
        folded_from_epoch=old_checkpoint.epoch,
    )
    store = EventStore(first.session_dir / ".cambium" / "events.db")
    try:
        store.append(advanced)
    finally:
        store.close()

    reloaded = InteractiveSession(OneShotConfig(repo=tmp_path, session_root=root))

    assert reloaded.seed is not None
    assert reloaded.seed.checkpoint_ref == new_checkpoint.checkpoint_ref
    assert reloaded.seed.epoch == 4
    assert reloaded.last_checkpoint == new_checkpoint.checkpoint_ref


def test_interactive_reset_starts_fresh_branch(tmp_path: Path) -> None:
    session = InteractiveSession(
        OneShotConfig(repo=tmp_path, session_root=tmp_path / "interactive")
    )
    session.reset()
    assert session.seed is None
    assert "branch=2" in session.describe()


def test_reconnect_refuses_result_json_without_durable_lifecycle(tmp_path: Path) -> None:
    root = tmp_path / "interactive"
    session = InteractiveSession(OneShotConfig(repo=tmp_path, session_root=root))
    orphan = session.prepare_turn("result only")
    _write_branch_plan(orphan)
    store = EventStore(orphan.session_dir / ".cambium" / "events.db")
    try:
        store.append({"kind": "session_started", "task_id": None, "payload": {}})
    finally:
        store.close()
    _write_success_result(orphan.session_dir)

    reloaded = InteractiveSession(OneShotConfig(repo=tmp_path, session_root=root))
    reloaded.acquire()
    try:
        assert reloaded.turn == 0
        with pytest.raises(InteractiveSessionError, match="unreconciled durable turn directory"):
            reloaded.prepare_turn("must not skip")
    finally:
        reloaded.release()
