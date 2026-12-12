"""Targeted regression tests for Slice A supervisor and merge streamlining."""

from __future__ import annotations

import asyncio
import json
import subprocess
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

import cambium.supervisor_generation as supervisor_generation
import cambium.supervisor_merge as supervisor_merge
import cambium.supervisor_plan as supervisor_plan
import cambium.supervisor_wire as supervisor_wire
from cambium.checkpoints import CHECKPOINT_SCHEMA, workspace_hash
from cambium.fencing import write_generation
from cambium.merge import GIT_OP_MARKER_ARGS, UNMERGED_STATUS_PAIRS, run_git
from cambium.results import EXIT_CODES, SUSPENSION_REASONS, Result
from cambium.routing import LaneState
from cambium.store import EventStore
from cambium.supervisor import _dispatch_static_waves, _Runtime
from cambium.supervisor_children import reserve_assigned_lane, strict_envelope
from cambium.supervisor_generation import (
    GenerationOutcome,
    GenerationState,
    WorkerHandle,
    _finalize_generation,
    _stdin_write_timeout_s,
)
from cambium.supervisor_merge import (
    _finalize_merge_attempt,
    durable_event_timeout_s,
    flush_sequencer_events,
    reconcile,
    staging_worktree_path,
)
from cambium.supervisor_plan import (
    _earliest_lane_reset,
    lane_slot_reset_at,
    merged_provider_env,
    validate_plan_task,
)
from cambium.supervisor_wire import (
    bounded_strict_envelope,
    invalid_context_epoch_advanced_fields,
    invalid_tool_lifecycle_fields,
)
from cambium.supervisor_worktree import (
    _branch_in_use_elsewhere,
    _check_active_git_operation,
    _preflight_prune_registration,
    _terminate_task_processes_for_prune,
    guard_unpublished_history,
    normalize_branch_ref,
    parse_worktree_porcelain_z,
    registered_worktree_paths,
)
from cambium.tasktree import build_tree
from cambium.worker_config import (
    MAX_ENVELOPE_FIELD_CHARS,
    MAX_ENVELOPE_ITEMS,
    validate_parent_envelope,
)


def _init_git_repo(repo: Path, files: dict[str, str] | None = None) -> str:
    repo.mkdir(parents=True, exist_ok=True)
    run_git(repo, "init", "-b", "main")
    run_git(repo, "config", "user.email", "test@example.com")
    run_git(repo, "config", "user.name", "Test")
    for rel, content in (files or {"README.md": "hello\n"}).items():
        target = repo / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    run_git(repo, "add", "-A")
    run_git(repo, "commit", "-m", "init")
    return run_git(repo, "rev-parse", "HEAD").stdout.strip()


# ---------------------------------------------------------------------------
# 1. Envelope bounds & unification
# ---------------------------------------------------------------------------


def test_bounded_strict_envelope_normalizes_empty_parent_id_and_bounds_static_waves(
    tmp_path: Path,
) -> None:
    assert not hasattr(supervisor_plan, "strict_parent_envelope")
    assert not hasattr(supervisor_wire, "bounded_resume_envelope")

    empty_parent = bounded_strict_envelope(
        {"parent_task_id": "", "summary": "ok", "status": "succeeded"}
    )
    assert empty_parent["parent_task_id"] is None
    assert validate_parent_envelope(empty_parent) == empty_parent

    root_env = bounded_strict_envelope({"parent_task_id": None}, default_status="")
    assert validate_parent_envelope(root_env) is None

    session, repo = tmp_path / "session", tmp_path / "repo"
    session.mkdir()
    _init_git_repo(repo)
    root_spec = validate_plan_task(
        session,
        {
            "task_id": "root",
            "task": "root task",
            "repo": str(repo),
            "worktree_path": str(session / "wt-root"),
            "branch": "task/root",
        },
    )
    child_spec = validate_plan_task(
        session,
        {
            "task_id": "child",
            "task": "child task",
            "repo": str(repo),
            "worktree_path": str(session / "wt-child"),
            "branch": "task/child",
            "depends_on": ["root"],
        },
    )
    tree = build_tree(
        {
            "tasks": [
                {"task_id": "root", "kind": "feature", "depends_on": [], "spec": root_spec},
                {
                    "task_id": "child",
                    "kind": "feature",
                    "depends_on": ["root"],
                    "spec": child_spec,
                },
            ]
        }
    )
    runtime = _Runtime(session, None, context_reuse=False)
    runtime.set_session_tasks([root_spec, child_spec])

    captured: dict[str, dict[str, Any]] = {}

    async def fake_supervise(spec: dict[str, Any]) -> None:
        captured[spec["task_id"]] = dict(spec)
        if spec["task_id"] == "root":
            runtime._record_accepted_envelope(
                "root",
                {
                    "unified_diff": "x" * (MAX_ENVELOPE_FIELD_CHARS * 2),
                    "summary": "s" * (MAX_ENVELOPE_FIELD_CHARS * 2),
                    "metric_score": float("nan"),
                    "metric_breakdown": {f"k{i}": "v" * 200 for i in range(MAX_ENVELOPE_ITEMS + 5)},
                    "commits": [f"c{i}" for i in range(MAX_ENVELOPE_ITEMS + 5)],
                    "files_changed": [f"f{i}.py" for i in range(MAX_ENVELOPE_ITEMS + 5)],
                    "status": "succeeded",
                    "transcript": "secret-must-not-leak",
                },
            )
        runtime._results[spec["task_id"]] = supervisor_plan.TaskResult(
            task_id=spec["task_id"], status="succeeded", exit_code=0
        )

    runtime.supervise_task = fake_supervise  # type: ignore[method-assign]
    asyncio.run(_dispatch_static_waves(runtime, tree, width_limit=None))

    assert validate_parent_envelope(captured["root"]["parent_envelope"]) is None
    child_parent_env = captured["child"]["parent_envelope"]
    validated_child_env = validate_parent_envelope(child_parent_env)
    assert validated_child_env is not None
    assert validated_child_env["parent_task_id"] == "root"
    assert validated_child_env["diff_truncated"] is True
    assert len(validated_child_env["unified_diff"].encode("utf-8")) <= MAX_ENVELOPE_FIELD_CHARS
    assert len(validated_child_env["commits"]) == MAX_ENVELOPE_ITEMS
    assert validated_child_env["metric_score"] is None
    assert "transcript" not in validated_child_env


def test_strict_envelope_preserves_unified_diff_when_diff_absent() -> None:
    env_unified = strict_envelope(
        {"parent_task_id": "p1"},
        {"unified_diff": "diff --git a/x b/x\n", "status": "succeeded"},
    )
    assert env_unified["unified_diff"] == "diff --git a/x b/x\n"

    env_diff = strict_envelope(
        {"parent_task_id": "p1"},
        {"diff": "diff --git a/y b/y\n", "status": "succeeded"},
    )
    assert env_diff["unified_diff"] == "diff --git a/y b/y\n"


# ---------------------------------------------------------------------------
# 2. DB scan short-circuit, 1-call git op probe, --porcelain -z, bounded wait
# ---------------------------------------------------------------------------


def test_flush_sequencer_events_and_reconcile_short_circuit_db_scans(tmp_path: Path) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    session.mkdir()
    _init_git_repo(repo)
    store = EventStore(session / ".cambium" / "events.db")
    try:
        calls = 0
        real_events_after = store.events_after

        def counting_events_after(seq: int) -> list[dict[str, Any]]:
            nonlocal calls
            calls += 1
            return real_events_after(seq)

        store.events_after = counting_events_after  # type: ignore[method-assign]
        runtime = _Runtime(session, store)
        host = runtime._merge_host()

        class FakeSeq:
            def __init__(self, events: list[tuple[str, dict[str, Any]]]) -> None:
                self._events = list(events)

            def drain_events(self) -> list[tuple[str, dict[str, Any]]]:
                out, self._events = self._events, []
                return out

        # Empty drain performs zero DB scans.
        assert asyncio.run(flush_sequencer_events(host, FakeSeq([]))) == set()
        assert calls == 0

        # Non-quarantine event performs zero DB scans.
        emitted = asyncio.run(
            flush_sequencer_events(
                host,
                FakeSeq([("merge_staging_prune_started", {"entries": 1})]),
            )
        )
        assert emitted == {"merge_staging_prune_started"}
        assert calls == 0

        # Quarantine event triggers a single DB scan for deduplication.
        emitted_q = asyncio.run(
            flush_sequencer_events(
                host,
                FakeSeq([("merge_staging_quarantined", {"quarantine_id": "merge/task-a/1"})]),
            )
        )
        assert emitted_q == {"merge_staging_quarantined"}
        assert calls == 1

        # Reconcile over multiple specs reuses initial snapshot when nothing is emitted.
        calls = 0
        specs = [
            validate_plan_task(
                session,
                {
                    "task_id": f"t{i}",
                    "task": "noop",
                    "repo": str(repo),
                    "worktree_path": str(session / f"wt-t{i}"),
                    "branch": f"task/t{i}",
                },
            )
            for i in (1, 2, 3)
        ]
        asyncio.run(reconcile(host, specs))
        assert calls == 1
    finally:
        store.close()


def test_check_active_git_operation_uses_single_git_spawn(tmp_path: Path) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    session.mkdir()
    _init_git_repo(repo)
    runtime = _Runtime(session, None)

    git_calls: list[tuple[str, ...]] = []
    real_git = runtime._git

    async def recording_git(
        path: Path, *args: str, check: bool = True
    ) -> subprocess.CompletedProcess[str]:
        git_calls.append(args)
        return await real_git(path, *args, check=check)

    host = replace(runtime._worktree_host(), git=recording_git)
    assert asyncio.run(_check_active_git_operation(host, repo)) is None
    assert len(git_calls) == 1
    assert git_calls[0] == ("rev-parse", "--path-format=absolute", *GIT_OP_MARKER_ARGS)

    merge_head = repo / ".git" / "MERGE_HEAD"
    merge_head.write_text("0" * 40 + "\n", encoding="utf-8")
    git_calls.clear()
    assert asyncio.run(_check_active_git_operation(host, repo)) == "git_operation"
    assert len(git_calls) == 1


def test_porcelain_z_handles_quoted_worktree_paths_and_branch_in_use(tmp_path: Path) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    session.mkdir()
    head = _init_git_repo(repo)
    # Path with quotes and spaces is C-quoted by `--porcelain` without `-z`.
    tricky_wt = session / 'wt "quoted" café'
    run_git(repo, "worktree", "add", "-b", "task/tricky", str(tricky_wt), head)

    raw_z = run_git(repo, "worktree", "list", "--porcelain", "-z").stdout
    parsed = parse_worktree_porcelain_z(raw_z)
    assert (tricky_wt.resolve(), "refs/heads/task/tricky") in parsed
    assert tricky_wt.resolve() in registered_worktree_paths(raw_z)
    assert _branch_in_use_elsewhere(raw_z, repo.resolve(), "task/tricky") is True
    assert _branch_in_use_elsewhere(raw_z, tricky_wt.resolve(), "task/tricky") is False

    runtime = _Runtime(session, None)
    host = runtime._worktree_host()
    spec = {
        "task_id": "tricky",
        "repo": str(repo),
        "worktree_path": str(tricky_wt),
        "branch": "task/tricky",
    }
    deferred: list[tuple[dict[str, Any], bool]] = []
    ok = asyncio.run(
        _preflight_prune_registration(
            host, spec, repo.resolve(), tricky_wt.resolve(), "task/tricky", deferred
        )
    )
    assert ok is True


def test_terminate_task_processes_for_prune_bounds_proc_wait(tmp_path: Path) -> None:
    runtime = _Runtime(tmp_path, None)
    killed: list[Any] = []

    class HangingProc:
        pid = 999_999
        returncode = None

        async def wait(self) -> int:
            await asyncio.sleep(60)
            return 0

    async def fake_kill(proc: Any) -> None:
        killed.append(proc)

    runtime._handles["t1"] = WorkerHandle(task_id="t1", generation=1, proc=cast(Any, HangingProc()))
    host = replace(
        runtime._worktree_host(),
        worker_exit_wait_s=0.05,
        kill_worker_fn=fake_kill,
        kill_process_groups_fn=lambda _wt, _skip: None,
    )
    asyncio.run(asyncio.wait_for(_terminate_task_processes_for_prune(host, "t1", tmp_path), 1.0))
    assert len(killed) == 1


# ---------------------------------------------------------------------------
# 3. Unified durable-pause verification & canonical SUSPENSION_REASONS
# ---------------------------------------------------------------------------


def test_suspension_reasons_exported_and_result_recovery_validation_preserved(
    tmp_path: Path,
) -> None:
    assert SUSPENSION_REASONS == frozenset(
        {"compaction", "turn_limit", "token_budget", "wall_clock"}
    )
    with pytest.raises(ValueError):
        Result(
            status="done",
            exit_code=EXIT_CODES["done"],
            commits=(),
            files_changed=(),
            unified_diff="",
            diff_truncated=False,
            summary="ok",
            metric_score=0.0,
            metric_breakdown={},
            parent_task_id=None,
            event_log_ref=f"sqlite:{tmp_path / '.cambium' / 'events.db'}",
            session_id=str(tmp_path),
            started_at=1.0,
            ended_at=2.0,
            failure_reason=None,
            checkpoint_ref="",
        )


def test_pause_verification_scans_checkpoint_and_generation_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    session.mkdir()
    head = _init_git_repo(repo)
    worktree = session / "wt-t1"
    run_git(repo, "worktree", "add", "-b", "task/t1", str(worktree), head)
    write_generation(worktree, 1)

    spec = validate_plan_task(
        session,
        {
            "task_id": "t1",
            "task": "do work",
            "repo": str(repo),
            "worktree_path": str(worktree),
            "branch": "task/t1",
            "base_commit": head,
        },
    )
    ws_hash = workspace_hash(worktree)
    assert ws_hash is not None
    checkpoint_ref = "t1/turn-002.json"
    checkpoint_path = session / ".cambium" / "checkpoints" / checkpoint_ref
    checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
    checkpoint_path.write_text(
        json.dumps(
            {
                "schema": CHECKPOINT_SCHEMA,
                "task_id": "t1",
                "task": "do work",
                "generation": 1,
                "turn": 2,
                "transcript": [{"role": "user", "content": "hi"}],
                "usage": {"total_tokens": 10},
                "commits_so_far": [],
                "workspace_hash": ws_hash,
                "no_progress_actions": 0,
                "suspension_reason": "turn_limit",
            }
        ),
        encoding="utf-8",
    )

    store = EventStore(session / ".cambium" / "events.db")
    try:
        runtime = _Runtime(session, store, context_reuse=True)
        scan_count = 0
        gen_read_count = 0
        orig_latest = runtime._latest_turn_checkpoint

        def counted_latest(s: Any) -> tuple[str, dict[str, Any]] | None:
            nonlocal scan_count
            scan_count += 1
            return orig_latest(s)

        import cambium.supervisor as sup_mod

        orig_read_gen = sup_mod.read_generation

        def counted_read_gen(wt: Path) -> int:
            nonlocal gen_read_count
            gen_read_count += 1
            return orig_read_gen(wt)

        runtime._latest_turn_checkpoint = counted_latest  # type: ignore[method-assign]
        monkeypatch.setattr(sup_mod, "read_generation", counted_read_gen)

        payload, ref, turn, err = asyncio.run(
            runtime._validate_pause_outcome(
                spec,
                {"checkpoint_ref": checkpoint_ref, "turn": 2, "epoch": 2},
                generation=1,
                suspension_reason="turn_limit",
            )
        )
        assert err is None and payload is not None and ref == checkpoint_ref and turn == 2
        assert scan_count == 1
        assert gen_read_count == 1

        scan_count = 0
        gen_read_count = 0
        pause_record = (
            "task_suspended",
            {
                "reason": "turn_limit",
                "checkpoint_ref": checkpoint_ref,
                "generation": 1,
                "turn": 2,
                "resumable": True,
                "branch": "task/t1",
                "base": head,
                "worktree": str(worktree.resolve()),
            },
        )
        next_gen = asyncio.run(
            runtime._resume_from_durable_pause(spec, worktree, pause_record, 1, [], 5)
        )
        assert next_gen == 2
        assert scan_count == 1
        assert gen_read_count == 1
    finally:
        store.close()


# ---------------------------------------------------------------------------
# 4. Shared helpers: normalize_branch_ref, staging_worktree_path, guard, finalize
# ---------------------------------------------------------------------------


def test_branch_ref_staging_path_guard_and_finalize_merge_attempt(tmp_path: Path) -> None:
    assert normalize_branch_ref("task/a") == "refs/heads/task/a"
    assert normalize_branch_ref("refs/heads/task/a") == "refs/heads/task/a"
    assert "UU" in UNMERGED_STATUS_PAIRS

    session, repo = tmp_path / "session", tmp_path / "repo"
    session.mkdir()
    p = staging_worktree_path(session, "t1")
    assert p.parent == session / ".cambium" / "merge-wt"
    assert p.name.startswith("task-") and len(p.name) == len("task-") + 16

    head = _init_git_repo(repo)
    worktree = session / "wt-t1"
    run_git(repo, "worktree", "add", "-b", "task/t1", str(worktree), head)
    (worktree / "new.txt").write_text("unaccepted\n", encoding="utf-8")
    run_git(worktree, "add", "new.txt")
    run_git(worktree, "commit", "-m", "unaccepted")

    events: list[dict[str, Any]] = []
    runtime = _Runtime(session, None, on_event=events.append)
    spec = validate_plan_task(
        session,
        {
            "task_id": "t1",
            "task": "work",
            "repo": str(repo),
            "worktree_path": str(worktree),
            "branch": "task/t1",
            "base_commit": head,
        },
    )
    reason = asyncio.run(
        guard_unpublished_history(
            runtime._worktree_host(),
            spec,
            repo=repo.resolve(),
            worktree=worktree.resolve(),
            salvage_generation=1,
        )
    )
    assert reason == "unaccepted_commit"
    assert spec.get("_defer_cleanup") is True
    assert any(e["kind"] == "worktree_cleanup_deferred" for e in events)

    # _finalize_merge_attempt marks observer errors recoverable when persisted=True.
    emitted_merge: list[dict[str, Any]] = []
    runtime2 = _Runtime(session, None, on_event=emitted_merge.append)

    async def failing_observers(_deferred: Any) -> None:
        raise RuntimeError("observer exploded")

    merge_host = replace(runtime2._merge_host(), notify_deferred_observers=failing_observers)
    tip = asyncio.run(
        _finalize_merge_attempt(
            merge_host,
            task_id="t1",
            generation=1,
            staging_tip="a" * 40,
            persisted=True,
            merge_failed=False,
            cleanup_failed=False,
            deferred=[],
        )
    )
    assert tip == "a" * 40
    assert emitted_merge[-1]["kind"] == "merge_failed"
    assert emitted_merge[-1]["payload"]["recoverable"] is True

    emitted_merge.clear()
    tip_unpersisted = asyncio.run(
        _finalize_merge_attempt(
            merge_host,
            task_id="t1",
            generation=1,
            staging_tip="a" * 40,
            persisted=False,
            merge_failed=False,
            cleanup_failed=False,
            deferred=[],
        )
    )
    assert tip_unpersisted is None
    assert "recoverable" not in emitted_merge[-1]["payload"]


# ---------------------------------------------------------------------------
# 5. Wire validators, timeout finiteness, rpm<=0 guard, generation finalizer
# ---------------------------------------------------------------------------


def test_wire_validators_timeout_finiteness_rpm_guard_and_finalize_generation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Deduplicated & sorted invalid_context_epoch_advanced_fields.
    bad_epoch = invalid_context_epoch_advanced_fields(
        {
            "type": "wrong",
            "request_id": "",
            "task_id": "",
            "generation": 0,
            "epoch": 0,
            "turn": 0,
            "checkpoint_ref": "",
            "cache_key": {},
            "folded_from_epoch": 0,
            "reason": 123,
        }
    )
    assert bad_epoch == sorted(set(bad_epoch))
    assert "epoch" in bad_epoch and "turn" in bad_epoch and "folded_from_epoch" in bad_epoch

    # invalid_tool_lifecycle_fields rejects NaN / Inf / negative / bool durations.
    base_lifecycle = {
        "type": "tool_finished",
        "task_id": "t1",
        "generation": 1,
        "tool_id": "a" * 64,
        "batch_id": "b" * 64,
        "tool": "shell",
        "turn": 1,
        "batch_index": 0,
        "batch_size": 1,
        "ok": True,
        "duration_ms": 1.5,
    }
    assert invalid_tool_lifecycle_fields(base_lifecycle) == []
    for bad_dur in (float("nan"), float("inf"), -1, True):
        assert "duration_ms" in invalid_tool_lifecycle_fields(
            {**base_lifecycle, "duration_ms": bad_dur}
        )

    # Non-finite timeout env vars fall back to finite defaults.
    for raw in ("nan", "inf", "-inf"):
        monkeypatch.setenv("CAMBIUM_WRITE_TIMEOUT_S", raw)
        assert _stdin_write_timeout_s() == supervisor_generation.STDIN_WRITE_TIMEOUT_S
        monkeypatch.setenv("CAMBIUM_DURABLE_EVENT_TIMEOUT_S", raw)
        assert durable_event_timeout_s() == supervisor_merge.DURABLE_EVENT_TIMEOUT_S

    # requests_per_minute <= 0 or NaN never raises ZeroDivisionError.
    for bad_rpm in (0.0, -10.0, float("nan")):
        lane = LaneState(max_concurrency=1, request_slots=0.0)
        lane.requests_per_minute = bad_rpm
        assert lane_slot_reset_at(lane, 100.0) is None
        provider = SimpleNamespace(name="p1", model="m1")
        assert _earliest_lane_reset([provider], ["m1"], {}, {"p1": lane}, ()) is None

    # reserve_assigned_lane also guards rpm <= 0 without ZeroDivisionError.
    runtime = _Runtime(tmp_path, None)
    mutated_lane = LaneState(max_concurrency=1, request_slots=0.0)
    mutated_lane.requests_per_minute = 0.0
    runtime._lanes["p1"] = mutated_lane
    with pytest.raises(supervisor_plan.LaneCapacityExhausted) as exc_info:
        reserve_assigned_lane(runtime._child_host(), {"assigned_provider": "p1"})
    assert exc_info.value.retry_at is None

    # merged_provider_env overlays without mutating os.environ.
    merged = merged_provider_env({"CAMBIUM_TEST_OVERLAY_KEY": "val"})
    assert merged["CAMBIUM_TEST_OVERLAY_KEY"] == "val"

    # _finalize_generation short-circuits on protocol_failure without calling worker_failure_reason.
    def fail_if_called(*_a: Any, **_kw: Any) -> str:
        raise AssertionError("worker_failure_reason should not run when protocol_failure is set")

    monkeypatch.setattr(supervisor_generation, "worker_failure_reason", fail_if_called)

    async def check_finalize() -> GenerationOutcome:
        loop = asyncio.get_running_loop()
        proc = SimpleNamespace(returncode=1)
        state = GenerationState(
            task_id="t1",
            spec={},
            handle=WorkerHandle("t1", 1),
            worktree=tmp_path,
            generation=1,
            loop=loop,
            wall_admission_deadline=loop.time() + 60,
            wall_deadline=loop.time() + 70,
            cmd=[],
            env={},
            init_rid="i1",
            init_msg={},
            proc=cast(asyncio.subprocess.Process, proc),
            messages=asyncio.Queue(),
            heartbeat_timeout=30.0,
            protocol_failure="PROTO_VERSION_MISMATCH",
        )
        return await _finalize_generation(runtime._generation_host(), state)

    outcome = asyncio.run(check_finalize())
    assert outcome.clean is False
    assert outcome.fatal is True
    assert outcome.reason == "PROTO_VERSION_MISMATCH"


def test_supervisor_main_validates_empty_plan_once_without_duplication(tmp_path: Path) -> None:
    import cambium.supervisor as sup_mod

    plan_path = tmp_path / "plan.json"
    plan_path.write_text(json.dumps({"tasks": []}), encoding="utf-8")
    rc = sup_mod.main(["--session-dir", str(tmp_path / "session"), "--plan", str(plan_path)])
    assert rc == 2
