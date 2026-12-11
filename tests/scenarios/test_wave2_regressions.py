"""Regression tests for Wave 2 (Supervisor, Worktree, Merge, Fencing, IPC)."""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from cambium import fencing, ipc
from cambium.merge import (
    MergeConflictError,
    MergeSequencer,
    NonFastForwardError,
    StagingCleanupError,
)
from cambium.store import EventStore
from cambium.supervisor import _dispatch_static_waves, _Runtime
from cambium.supervisor_children import (
    child_results_for_resume,
    complete_child,
    pin_fork_child,
    reserve_assigned_lane,
    validate_child_admission,
)
from cambium.supervisor_generation import (
    MAX_PARSE_ERRORS,
    MAX_PENDING_CHILDREN_PER_GENERATION,
    GenerationHost,
    GenerationIO,
    GenerationOutcome,
    GenerationState,
    PooledWorker,
    ResponseHost,
    WorkerHandle,
    _finalize_generation,
    _handle_context_checkpoint_message,
    _handle_exit_message,
    _handle_generation_eof,
    _handle_generation_event_message,
    _handle_propose_child_message,
    _handle_usage_event_message,
    _read_generation_stderr,
    _read_generation_stdout,
    admit_generation,
    drive_generation,
    handle_checkpoint_message,
)
from cambium.supervisor_merge import (
    _try_publish_resolver_attempt,
    build_resolver_spec,
    merge_task,
    resolve_merge_conflict,
)
from cambium.supervisor_plan import (
    TaskResult,
    build_session_result,
    resolve_hierarchy,
    resolve_model_candidates,
    resolve_width,
    validate_plan_task,
    worker_environment,
)
from cambium.supervisor_wire import (
    invalid_usage_event_fields,
    prepare_child_budget,
    proposal_parent_budget,
    reconstruct_response,
    redacted_provider_metadata,
)
from cambium.supervisor_worktree import (
    _remove_worktree_and_branch,
    discard_cache_artifacts,
    porcelain_path,
    reclaim_orphaned_worktrees,
    status_line_is_fence,
)


def _git(repo: Path, *args: str) -> str:
    proc = subprocess.run(
        ["git", "-C", str(repo), *args],
        check=True,
        capture_output=True,
        text=True,
    )
    return proc.stdout.strip()


def _init_repo(repo: Path) -> str:
    repo.mkdir(parents=True, exist_ok=True)
    _git(repo, "init", "-b", "main")
    _git(repo, "config", "user.email", "test@example.com")
    _git(repo, "config", "user.name", "Test")
    (repo / "app.txt").write_text("base\n", encoding="utf-8")
    _git(repo, "add", "app.txt")
    _git(repo, "commit", "-m", "initial")
    return _git(repo, "rev-parse", "HEAD")


def _task_spec(
    session: Path,
    repo: Path,
    task_id: str = "root",
    **extra: Any,
) -> dict[str, Any]:
    return validate_plan_task(
        session,
        {
            "task_id": task_id,
            "task": f"do {task_id}",
            "repo": str(repo),
            "worktree_path": str(session / f"wt-{task_id}"),
            "branch": f"branch-{task_id}",
            **extra,
        },
    )


def _make_state(
    session: Path,
    *,
    task_id: str = "t1",
    generation: int = 1,
    run_rid: str | None = "run-1",
    proc: Any = None,
    spec: dict[str, Any] | None = None,
) -> GenerationState:
    loop = asyncio.get_running_loop()
    handle = WorkerHandle(task_id=task_id, generation=generation, proc=proc)
    return GenerationState(
        task_id=task_id,
        spec=spec or {"task_id": task_id, "max_turns": 10},
        handle=handle,
        worktree=session / "wt",
        generation=generation,
        loop=loop,
        wall_admission_deadline=loop.time() + 60.0,
        wall_deadline=loop.time() + 70.0,
        cmd=[sys.executable],
        env={},
        init_rid="init-1",
        init_msg={"type": "init"},
        proc=proc or SimpleNamespace(pid=12345, returncode=None),
        messages=asyncio.Queue(),
        heartbeat_timeout=30.0,
        run_rid=run_rid,
    )


# ---------------------------------------------------------------------------
# 1. is_dynamic_child & planned tasks
# ---------------------------------------------------------------------------


def test_dynamic_child_and_resolver_stay_dynamic_in_plan_and_session_result(
    tmp_path: Path,
) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    session.mkdir()
    _init_repo(repo)
    runtime = _Runtime(session, None)
    root = _task_spec(session, repo, "root")
    child = _task_spec(session, repo, "child-1", parent_task_id="root")
    resolver = _task_spec(session, repo, "root-resolver-1", _resolver_child=True)

    runtime.set_session_tasks([root])
    # Simulate admit_child and resolve_merge_conflict appending to _session_tasks.
    runtime._session_tasks.append(
        {"task_id": "child-1", "kind": "feature", "depends_on": ["root"], "spec": child}
    )
    runtime._session_tasks.append(
        {"task_id": "root-resolver-1", "kind": "resolver", "depends_on": ["root"], "spec": resolver}
    )
    runtime._results["root"] = TaskResult(task_id="root", status="succeeded", exit_code=0)
    runtime._results["child-1"] = TaskResult(
        task_id="child-1", status="failed", exit_code=1, reason="child failed"
    )
    runtime._results["root-resolver-1"] = TaskResult(
        task_id="root-resolver-1", status="failed", exit_code=1, reason="attempt 1 failed"
    )
    runtime._task_envelopes["root"] = {"summary": "root summary", "status": "succeeded"}
    runtime._task_envelopes["child-1"] = {"summary": "child summary", "status": "failed"}
    runtime._last_envelope = runtime._task_envelopes["child-1"]

    plan_res = runtime.plan_result()
    by_id = {r.task_id: r for r in plan_res.results}
    assert by_id["root"].is_dynamic_child is False
    assert by_id["child-1"].is_dynamic_child is True
    assert by_id["root-resolver-1"].is_dynamic_child is True
    assert plan_res.exit_code == 0

    session_res = build_session_result(runtime, session, started_at=1.0, cancelled=False)
    assert session_res.status == "done"
    assert session_res.exit_code == 0
    assert session_res.summary == "root summary"


# ---------------------------------------------------------------------------
# 2. Resolver 'kind': 'resolver' in session_tasks
# ---------------------------------------------------------------------------


def test_resolver_in_session_tasks_does_not_break_child_admission(tmp_path: Path) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    session.mkdir()
    _init_repo(repo)
    runtime = _Runtime(session, None)
    root = _task_spec(session, repo, "root")
    resolver = _task_spec(session, repo, "root-resolver-1", _resolver_child=True, kind="resolver")
    runtime.set_session_tasks([root])
    runtime._session_tasks.append(
        {"task_id": "root-resolver-1", "kind": "resolver", "depends_on": ["root"], "spec": resolver}
    )

    async def _run() -> None:
        async with asyncio.TaskGroup() as tg:
            with runtime.task_group_scope(tg):
                validated, rejection = validate_child_admission(
                    runtime._child_host(),
                    root,
                    {
                        "child_task_id": "c1",
                        "kind": "feature",
                        "spec": {"task": "follow-up work"},
                    },
                    {"summary": "parent"},
                    private_integration_base=None,
                )
                assert rejection is None
                assert validated is not None
                assert validated[0]["task_id"] == "c1"

                # Duplicate worktree/branch ownership against the resolver is still blocked.
                dup_validated, dup_rejection = validate_child_admission(
                    runtime._child_host(),
                    root,
                    {
                        "child_task_id": "c2",
                        "kind": "feature",
                        "spec": {
                            "task": "collide",
                            "worktree_path": resolver["worktree_path"],
                        },
                    },
                    {"summary": "parent"},
                    private_integration_base=None,
                )
                assert dup_validated is None
                assert dup_rejection is not None

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 3. Resolver explicit_unresolvable, join invariant consume=False, restart
# ---------------------------------------------------------------------------


def test_resolver_explicit_unresolvable_stops_immediately(tmp_path: Path) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    session.mkdir()
    head = _init_repo(repo)
    events: list[dict[str, Any]] = []
    runtime = _Runtime(
        session, None, on_event=events.append, resolver_child_enabled=True, resolver_max_attempts=3
    )
    spec = _task_spec(session, repo, "task-a", base_commit=head)
    runtime.set_session_tasks([spec])
    attempts_run: list[str] = []

    async def fake_supervise(resolver_spec: dict[str, Any]) -> None:
        tid = resolver_spec["task_id"]
        attempts_run.append(tid)
        assert resolver_spec["max_restarts"] == 0
        runtime._results[tid] = TaskResult(
            task_id=tid, status="failed", exit_code=1, reason="unresolvable"
        )
        runtime._task_envelopes[tid] = {"status": "unresolvable", "summary": "incompatible changes"}

    runtime.supervise_task = fake_supervise  # type: ignore[method-assign]
    merged = asyncio.run(
        resolve_merge_conflict(
            runtime._merge_host(),
            spec,
            WorkerHandle(task_id="task-a", generation=1),
            {"integration_head": head, "conflicted_files": ["app.txt"], "diff_evidence": "diff"},
            {"summary": "task-a"},
            {"summary": "task-a"},
        )
    )
    assert merged is None
    assert len(attempts_run) == 1
    assert runtime._resolver_failures["task-a"] == "resolver_unresolvable"


def test_try_publish_resolver_preserves_accepted_integration_head_for_parent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    session.mkdir()
    head = _init_repo(repo)
    parent = _task_spec(session, repo, "parent", base_commit=head)
    child = _task_spec(session, repo, "child", parent_task_id="parent", base_commit=head)
    _git(repo, "worktree", "add", "-b", parent["branch"], parent["worktree_path"], head)

    runtime = _Runtime(session, None, resolver_child_enabled=True)
    runtime.set_session_tasks([parent, child])
    runtime._accepted_integration_heads["parent"] = head
    resolver_spec = build_resolver_spec(
        runtime._merge_host(),
        child,
        {"integration_head": head, "conflicted_files": ["app.txt"], "diff_evidence": ""},
        {"summary": "child"},
        attempt=1,
        max_attempts=1,
    )
    resolver_tid = resolver_spec["task_id"]
    runtime._handles[resolver_tid] = WorkerHandle(task_id=resolver_tid, generation=1)

    async def fake_merge_task(host: Any, spec: dict[str, Any], handle: Any) -> str:
        return head

    monkeypatch.setattr("cambium.supervisor_merge.merge_task", fake_merge_task)
    merged, done = asyncio.run(
        _try_publish_resolver_attempt(
            runtime._merge_host(),
            child,
            resolver_spec,
            TaskResult(task_id=resolver_tid, status="succeeded", exit_code=0),
            WorkerHandle(task_id="child", generation=1),
            parent,
            {"summary": "child"},
            parent_task_id="parent",
            attempt=1,
            max_attempts=1,
        )
    )
    assert done is True
    assert merged == head
    # Parent resume barrier must still see and verify accepted_integration_heads["parent"].
    assert runtime._accepted_integration_heads["parent"] == head


# ---------------------------------------------------------------------------
# 4. Orphan worktree reclamation & static-tree canonical spec
# ---------------------------------------------------------------------------


def test_reclaim_orphaned_worktrees_resolves_base_without_poisoning_spec_and_skips_suspended(
    tmp_path: Path,
) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    session.mkdir()
    head = _init_repo(repo)
    store = EventStore(session / ".cambium" / "events.db")
    try:
        clean_spec = _task_spec(session, repo, "orphan-clean")
        dirty_commit_spec = _task_spec(session, repo, "orphan-unaccepted")
        suspended_spec = _task_spec(session, repo, "suspended-task")
        assert clean_spec["base_commit"] is None
        assert dirty_commit_spec["base_commit"] is None

        for spec in (clean_spec, dirty_commit_spec, suspended_spec):
            _git(repo, "worktree", "add", "-b", spec["branch"], spec["worktree_path"], head)
            fencing.write_generation(Path(spec["worktree_path"]), 1)

        # Unaccepted commit in orphan-unaccepted
        unaccepted_wt = Path(dirty_commit_spec["worktree_path"])
        (unaccepted_wt / "new.txt").write_text("keep me\n", encoding="utf-8")
        _git(unaccepted_wt, "add", "new.txt")
        _git(unaccepted_wt, "commit", "-m", "unaccepted work")

        # Mark suspended-task as cleanly suspended in durable store.
        store.append(
            {
                "kind": "task_suspended",
                "task_id": "suspended-task",
                "generation": 1,
                "payload": {"reason": "turn_limit", "checkpoint_ref": "suspended-task/turn-1.json"},
            }
        )

        events: list[dict[str, Any]] = []
        runtime = _Runtime(session, store, on_event=events.append)
        dead_pid = 999_999_999
        asyncio.run(
            reclaim_orphaned_worktrees(
                runtime._worktree_host(),
                [clean_spec, dirty_commit_spec, suspended_spec],
                dead_pid,
            )
        )

        # Clean orphan with base_commit=None was pruned cleanly and live spec untouched.
        assert not Path(clean_spec["worktree_path"]).exists()
        assert "_defer_cleanup" not in clean_spec
        assert clean_spec["base_commit"] is None

        # Unaccepted commit was preserved, but _defer_cleanup was NOT mutated onto live spec.
        assert unaccepted_wt.exists()
        assert "_defer_cleanup" not in dirty_commit_spec

        # Cleanly suspended worktree was NOT pruned and NOT terminated.
        assert Path(suspended_spec["worktree_path"]).exists()
        assert not any(
            e["kind"] == "worker_terminated" and e["task_id"] == "suspended-task" for e in events
        )
    finally:
        store.close()


def test_static_tree_waves_share_canonical_spec_object(tmp_path: Path) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    session.mkdir()
    head = _init_repo(repo)
    root = _task_spec(session, repo, "root")
    child = _task_spec(session, repo, "child", depends_on=["root"])
    specs = [root, child]
    tree, width = resolve_hierarchy(specs, {"tasks": specs}, None)
    assert tree is not None

    runtime = _Runtime(session, None)
    runtime.set_session_tasks(specs)
    seen_specs: dict[str, dict[str, Any]] = {}

    async def fake_supervise(spec: dict[str, Any]) -> None:
        tid = spec["task_id"]
        seen_specs[tid] = spec
        spec["base_commit"] = head
        runtime._results[tid] = TaskResult(task_id=tid, status="succeeded", exit_code=0)

    runtime.supervise_task = fake_supervise  # type: ignore[method-assign]
    asyncio.run(_dispatch_static_waves(runtime, tree, width))

    assert seen_specs["root"] is runtime.session_spec("root")
    assert seen_specs["child"] is runtime.session_spec("child")
    assert runtime.session_spec("root")["base_commit"] == head  # type: ignore[index]


# ---------------------------------------------------------------------------
# 5. Delegate suspend/resume & _handle_generation_eof
# ---------------------------------------------------------------------------


def test_handle_generation_eof_kills_survivor_promptly_without_pong(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("cambium.supervisor_generation.EOF_GRACE_S", 0.05)

    async def _run() -> None:
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-c",
            "import sys, time; sys.stdout.close(); time.sleep(60)",
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=True,
        )
        events: list[tuple[str, dict[str, Any]]] = []
        killed: list[int] = []

        async def emit(kind: str, **payload: Any) -> None:
            events.append((kind, payload))

        async def kill_worker(p: asyncio.subprocess.Process) -> None:
            killed.append(p.pid)
            p.kill()
            await p.wait()

        io = GenerationIO(emit=emit, kill_worker=kill_worker, write_json=lambda *a, **k: None)  # type: ignore[arg-type]
        host = SimpleNamespace(io=io, response=ResponseHost(io, lambda *_: None))
        state = _make_state(tmp_path, proc=proc)
        start = time.monotonic()
        await _handle_generation_eof(host, state)  # type: ignore[arg-type]
        elapsed = time.monotonic() - start
        assert elapsed < 2.0
        assert killed == [proc.pid]
        assert not any(kind == "ping" for kind, _ in events)

    asyncio.run(_run())


def test_exit_event_carries_run_rid_and_does_not_poison_resumed_response(
    tmp_path: Path,
) -> None:
    events: list[dict[str, Any]] = []

    async def _run() -> None:
        async def emit(
            kind: str,
            *,
            task_id: str | None = None,
            generation: int | None = None,
            request_id: str | None = None,
            **payload: Any,
        ) -> None:
            events.append(
                {
                    "kind": kind,
                    "task_id": task_id,
                    "generation": generation,
                    "request_id": request_id,
                    "payload": payload,
                }
            )

        io = GenerationIO(emit=emit, kill_worker=lambda *_: asyncio.sleep(0), write_json=None)  # type: ignore[arg-type]
        host = SimpleNamespace(io=io)
        state1 = _make_state(tmp_path, task_id="t1", generation=1, run_rid="req-suspend")
        await _handle_exit_message(host, state1, {"type": "exit", "reason": "suspended"})  # type: ignore[arg-type]

        events.extend(
            [
                {
                    "kind": "response_chunk",
                    "task_id": "t1",
                    "generation": 1,
                    "request_id": "req-resume",
                    "payload": {"chunk_index": 0, "text": "final answer", "final": True},
                },
                {
                    "kind": "result",
                    "task_id": "t1",
                    "generation": 1,
                    "request_id": "req-resume",
                    "payload": {
                        "status": "succeeded",
                        "response_chunk_count": 1,
                        "response_bytes": len(b"final answer"),
                    },
                },
            ]
        )
        state2 = _make_state(tmp_path, task_id="t1", generation=1, run_rid="req-resume")
        await _handle_exit_message(host, state2, {"type": "exit", "reason": "done"})  # type: ignore[arg-type]

    asyncio.run(_run())
    assert events[0]["request_id"] == "req-suspend"
    text, complete = reconstruct_response(events, "t1", 1, "req-resume")
    assert text == "final answer"
    assert complete is True


def test_schedule_restart_preserves_delegate_epoch_resume_and_caps_sleep(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    session.mkdir()
    head = _init_repo(repo)
    spec = _task_spec(session, repo, "p1", base_commit=head)
    _git(repo, "worktree", "add", "-b", spec["branch"], spec["worktree_path"], head)
    fencing.write_generation(Path(spec["worktree_path"]), 1)

    store = EventStore(session / ".cambium" / "events.db")
    try:
        runtime = _Runtime(session, store)
        delegate_resume = {
            "checkpoint_ref": "p1/epoch-0001-aaaaaaaaaaaaaaaa.json",
            "epoch": 1,
            "child_ids": ["c1"],
            "child_usage": [None],
            "child_results": [{"status": "succeeded"}],
            "child_results_truncated": False,
            "workspace_changed": False,
            "rejection_feedback": None,
        }
        spec["resume"] = dict(delegate_resume)
        spec["_delegate_resume_min_turn"] = 2

        async def stale_turn_ckpt(_spec: dict[str, Any]) -> dict[str, Any]:
            return {"checkpoint_ref": "p1/turn-0002.json", "epoch": 2}

        runtime._checkpoint_resume_payload = stale_turn_ckpt  # type: ignore[method-assign]
        slept: list[float] = []

        async def fake_sleep(seconds: float) -> None:
            slept.append(seconds)

        monkeypatch.setattr("cambium.supervisor.asyncio.sleep", fake_sleep)
        monkeypatch.setattr("cambium.supervisor.random.uniform", lambda _a, _b: 0.05)

        # Preserve delegate epoch-* resume over stale pre-delegation turn checkpoint.
        should_continue, next_gen, next_restarts = asyncio.run(
            runtime._schedule_generation_restart(
                spec,
                Path(spec["worktree_path"]),
                GenerationOutcome(clean=False, reason="crash"),
                generation=1,
                restarts=0,
                max_restarts=3,
                worker_summary=None,
                wall_budget=10.0,
                admission_deadline=time.monotonic() + 10.0,
                reason="crash",
            )
        )
        assert should_continue is True
        assert next_gen == 2
        assert next_restarts == 1
        assert spec["resume"] == delegate_resume

        # Backoff sleep must be capped to remaining admission_deadline.
        slept.clear()
        monkeypatch.setattr("cambium.supervisor.random.uniform", lambda _a, _b: 25.0)
        should_continue2, _g2, _r2 = asyncio.run(
            runtime._schedule_generation_restart(
                spec,
                Path(spec["worktree_path"]),
                GenerationOutcome(clean=False, reason="crash"),
                generation=2,
                restarts=1,
                max_restarts=3,
                worker_summary=None,
                wall_budget=10.0,
                admission_deadline=time.monotonic() + 0.5,
                reason="crash",
            )
        )
        assert should_continue2 is False
        assert slept and slept[0] <= 0.51
    finally:
        store.close()


def test_delegate_suspension_join_failure_no_re_reject_and_reacquire_before_context_resume(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    session.mkdir()
    head = _init_repo(repo)
    spec = _task_spec(session, repo, "p1", base_commit=head, assigned_provider="prov-a")
    _git(repo, "worktree", "add", "-b", spec["branch"], spec["worktree_path"], head)
    fencing.write_generation(Path(spec["worktree_path"]), 1)

    events: list[dict[str, Any]] = []
    runtime = _Runtime(session, None, on_event=events.append)
    runtime.set_session_tasks([spec])
    proposal = {"child_task_id": "c1", "kind": "feature", "spec": {"task": "sub"}}

    async def fake_admit(*_a: Any, **_k: Any) -> tuple[list[str], list[tuple[str, str]]]:
        return ["c1"], []

    async def fake_wait(*_a: Any, **_k: Any) -> None:
        return None

    async def fail_join(*_a: Any, **_k: Any) -> bool:
        return False

    monkeypatch.setattr("cambium.supervisor.admit_generation_children", fake_admit)
    monkeypatch.setattr("cambium.supervisor.await_suspend_children", fake_wait)
    monkeypatch.setattr("cambium.supervisor.assert_parent_join_invariant", fail_join)

    ok = asyncio.run(
        runtime._handle_delegate_suspension(
            spec,
            Path(spec["worktree_path"]),
            GenerationOutcome(
                clean=True,
                envelope={"status": "suspended", "checkpoint_ref": "p1/epoch-1.json", "epoch": 1},
                proposals=(proposal,),
            ),
            {"summary": "p1"},
            generation=1,
            restarts=0,
            worker_summary=None,
            wall_budget=30.0,
            admission_deadline=time.monotonic() + 30.0,
            deadline=time.monotonic() + 40.0,
        )
    )
    assert ok is False
    assert not any(e["kind"] == "child_rejected" for e in events)

    # Now verify await_reacquire_lane runs against admission_deadline BEFORE context_resume.
    events.clear()
    spec["_lane_reserved"] = True
    runtime._lanes["prov-a"] = SimpleNamespace(in_flight=1)  # type: ignore[assignment]
    seen_reacquire_deadline: list[float] = []

    async def pass_join(*_a: Any, **_k: Any) -> bool:
        return True

    async def fail_reacquire(_host: Any, _spec: dict[str, Any], dl: float) -> None:
        seen_reacquire_deadline.append(dl)
        raise TimeoutError("lane full")

    monkeypatch.setattr("cambium.supervisor.assert_parent_join_invariant", pass_join)
    monkeypatch.setattr("cambium.supervisor.await_reacquire_lane", fail_reacquire)
    adm_dl = time.monotonic() + 10.0
    hard_dl = adm_dl + 15.0
    with pytest.raises(TimeoutError, match="lane full"):
        asyncio.run(
            runtime._handle_delegate_suspension(
                spec,
                Path(spec["worktree_path"]),
                GenerationOutcome(
                    clean=True,
                    envelope={
                        "status": "suspended",
                        "checkpoint_ref": "p1/epoch-1.json",
                        "epoch": 1,
                    },
                    proposals=(proposal,),
                ),
                {"summary": "p1"},
                generation=1,
                restarts=0,
                worker_summary=None,
                wall_budget=10.0,
                admission_deadline=adm_dl,
                deadline=hard_dl,
            )
        )
    assert seen_reacquire_deadline == [adm_dl]
    assert not any(e["kind"] == "context_resume" for e in events)


# ---------------------------------------------------------------------------
# 6. Generation I/O, warm-pool, and wire hardening
# ---------------------------------------------------------------------------


def test_stderr_reader_handles_over_1mib_single_line(tmp_path: Path) -> None:
    async def _run() -> None:
        reader = asyncio.StreamReader(limit=ipc.MAX_LINE_BYTES)
        huge_line = b"X" * (ipc.MAX_LINE_BYTES + 100_000) + b"\nsecond line\n"
        reader.feed_data(huge_line)
        reader.feed_eof()
        events: list[dict[str, Any]] = []

        async def emit(kind: str, **payload: Any) -> None:
            events.append({"kind": kind, **payload})

        io = GenerationIO(emit=emit, kill_worker=lambda *_: asyncio.sleep(0), write_json=None)  # type: ignore[arg-type]
        host = SimpleNamespace(io=io)
        state = _make_state(tmp_path)
        await _read_generation_stderr(host, state, reader)  # type: ignore[arg-type]
        assert len(events) == 2
        assert events[0]["message"] == "X" * 512
        assert events[1]["message"] == "second line"
        assert state.stderr_tail == "second line"

    asyncio.run(_run())


def test_ipc_and_stdout_reject_nan_infinity_recursion_and_cap_parse_errors(
    tmp_path: Path,
) -> None:
    async def _run() -> None:
        reader = asyncio.StreamReader(limit=ipc.MAX_LINE_BYTES)
        deep = "[" * 2000 + "]" * 2000
        reader.feed_data(
            b'{"a": NaN}\n{"b": Infinity}\n' + deep.encode("ascii") + b'\n{"ok": true}\n'
        )
        reader.feed_eof()
        msg = await ipc.read_message(reader)
        assert msg == {"ok": True}

        # _read_generation_stdout breaks after MAX_PARSE_ERRORS and guards returncode is None.
        stdout = asyncio.StreamReader(limit=ipc.MAX_LINE_BYTES)
        for _ in range(MAX_PARSE_ERRORS + 20):
            stdout.feed_data(b'{"bad": NaN}\n')
        stdout.feed_eof()
        kills: list[int] = []

        async def emit(kind: str, **payload: Any) -> None:
            return None

        async def kill_worker(proc: Any) -> None:
            kills.append(proc.pid)

        io = GenerationIO(emit=emit, kill_worker=kill_worker, write_json=None)  # type: ignore[arg-type]
        host = SimpleNamespace(io=io)
        proc = SimpleNamespace(pid=777, returncode=None)
        state = _make_state(tmp_path, proc=proc)
        await _read_generation_stdout(host, state, stdout)  # type: ignore[arg-type]
        assert state.parse_errors == MAX_PARSE_ERRORS + 1
        assert kills == [777]

    asyncio.run(_run())


def test_provider_metadata_and_quota_windows_enforce_finite_and_strict_types() -> None:
    assert (
        redacted_provider_metadata({"provider": "p", "model": "m", "latency_s": float("nan")})
        is None
    )
    assert (
        redacted_provider_metadata({"provider": "p", "model": "m", "latency_s": float("inf")})
        is None
    )
    assert redacted_provider_metadata({"provider": "p", "model": "m", "latency_s": True}) is None
    assert redacted_provider_metadata({"provider": "p", "model": "m", "latency_s": 0.5}) is not None

    base = {"type": "usage_event", "task_id": "t1", "generation": 1}
    assert "quota_windows" in invalid_usage_event_fields(
        {
            **base,
            "quota_windows": [{"provider": "p", "name": "w", "reset_at": float("nan")}],
        }
    )
    assert "quota_windows" in invalid_usage_event_fields(
        {
            **base,
            "quota_windows": [{"provider": "p", "name": "w", "reserve_fraction": 1.5}],
        }
    )
    assert "quota_windows" in invalid_usage_event_fields(
        {
            **base,
            "quota_windows": [{"provider": "p", "name": "w", "used_tokens": True}],
        }
    )
    assert (
        invalid_usage_event_fields(
            {
                **base,
                "quota_windows": [
                    {
                        "provider": "p",
                        "name": "w",
                        "reset_at": 100.0,
                        "allowance_tokens": 1000,
                        "used_tokens": 10,
                        "reserve_fraction": 0.1,
                        "remaining_tokens": 990,
                        "remaining_requests": None,
                    }
                ],
            }
        )
        == []
    )


def test_warm_pool_pop_kills_on_emit_failure_and_admit_rechecks_deadline(
    tmp_path: Path,
) -> None:
    session = tmp_path / "session"
    session.mkdir()
    spec = {
        "task_id": "t1",
        "worktree_path": str(session / "wt"),
        "base_commit": "a" * 40,
    }

    async def _run() -> None:
        kills: list[int] = []

        async def failing_emit(kind: str, **payload: Any) -> None:
            if kind == "worker_reused":
                raise RuntimeError("store full")

        async def kill_worker(proc: Any) -> None:
            kills.append(proc.pid)
            proc.returncode = -9

        async def wait_proc() -> int:
            return -9

        pooled_proc = SimpleNamespace(pid=4242, returncode=None, wait=wait_proc)
        io = GenerationIO(emit=failing_emit, kill_worker=kill_worker, write_json=None)  # type: ignore[arg-type]
        host = GenerationHost(
            io=io,
            response=ResponseHost(io, lambda *_: None),
            session_dir=session,
            pool=[PooledWorker(proc=pooled_proc, cmd=("py",), env_key=frozenset())],  # type: ignore[arg-type]
            warm_pool_size=2,
            context_reuse=False,
            debt_store=None,
            task_epochs={},
            pending_children={},
            lanes={},
            lane_changed=asyncio.Event(),
            wall_stop_grace_s=5.0,
            next_rid=lambda: "rid-1",
            child_host=lambda: SimpleNamespace(),  # type: ignore[arg-type,return-value]
            worker_command=lambda _s: ["py"],
            worker_env=lambda _s, _g: {},
            run_payload=lambda *_a: {},
            build_generation_init_message=lambda *_a, **_k: ("rid-1", {"type": "init"}),
            admit_generation=admit_generation,  # type: ignore[arg-type]
        )
        handle = WorkerHandle(task_id="t1", generation=1)
        with pytest.raises(RuntimeError, match="store full"):
            await admit_generation(
                host,
                spec,
                handle,
                ready_timeout=5.0,
                heartbeat_interval=5.0,
                heartbeat_timeout=30.0,
                wall_budget=10.0,
                wall_deadline=None,
            )
        assert kills == [4242]
        assert handle.proc is None

        # Blocking worker_env exceeding wall_budget returns fatal wall timeout, not ValueError.
        def slow_env(_s: dict[str, Any], _g: int) -> dict[str, str]:
            time.sleep(0.08)
            return {}

        slow_host = GenerationHost(
            **{
                **{f: getattr(host, f) for f in host.__slots__},
                "worker_env": slow_env,
                "pool": [],
            }
        )
        outcome = await admit_generation(
            slow_host,
            spec,
            WorkerHandle(task_id="t1", generation=1),
            ready_timeout=5.0,
            heartbeat_interval=5.0,
            heartbeat_timeout=30.0,
            wall_budget=0.02,
            wall_deadline=None,
        )
        assert isinstance(outcome, GenerationOutcome)
        assert outcome.clean is False and outcome.fatal is True
        assert outcome.timeout_phase == "wall"

    asyncio.run(_run())


def test_reuse_ready_hardening_and_lifecycle_and_checkpoint_validation(tmp_path: Path) -> None:
    session = tmp_path / "session"
    session.mkdir()

    async def _run() -> None:
        events: list[tuple[str, dict[str, Any]]] = []
        kills: list[int] = []

        async def emit(kind: str, **payload: Any) -> None:
            events.append((kind, payload))

        async def kill_worker(proc: Any) -> None:
            kills.append(proc.pid)
            proc.returncode = -9

        async def wait_proc() -> int:
            return -9

        io = GenerationIO(emit=emit, kill_worker=kill_worker, write_json=None)  # type: ignore[arg-type]
        host = GenerationHost(
            io=io,
            response=ResponseHost(io, lambda *_: None),
            session_dir=session,
            pool=[],
            warm_pool_size=2,
            context_reuse=True,
            debt_store=None,
            task_epochs={},
            pending_children={},
            lanes={},
            lane_changed=asyncio.Event(),
            wall_stop_grace_s=5.0,
            next_rid=lambda: "rid",
            child_host=lambda: SimpleNamespace(pending_children={}),  # type: ignore[arg-type,return-value]
            worker_command=lambda _s: ["py"],
            worker_env=lambda _s, _g: {},
            run_payload=lambda *_a: {},
            build_generation_init_message=lambda *_a, **_k: ("rid", {"type": "init"}),
            admit_generation=admit_generation,  # type: ignore[arg-type]
        )

        # 1. reuse_ready populates failure reason on non-succeeded terminal envelope.
        proc1 = SimpleNamespace(pid=101, returncode=None, wait=wait_proc)
        state1 = _make_state(session, proc=proc1)
        state1.reuse_ready = True
        state1.keep_alive = True
        state1.correlated = True
        state1.envelope = {"status": "failed", "failure_reason": "model_error"}
        outcome1 = await _finalize_generation(host, state1)
        assert outcome1.clean is True
        assert outcome1.reuse_ready is True
        assert outcome1.reason == "model_error"
        assert len(host.pool) == 1

        # 2. reuse_ready with non-terminal envelope is NOT pooled and IS killed.
        proc2 = SimpleNamespace(pid=102, returncode=None, wait=wait_proc)
        state2 = _make_state(session, proc=proc2)
        state2.reuse_ready = True
        state2.keep_alive = True
        state2.correlated = True
        state2.envelope = {"status": "bogus"}
        outcome2 = await _finalize_generation(host, state2)
        assert outcome2.reuse_ready is False
        assert 102 in kills
        assert len(host.pool) == 1

        # 3. CancelledError during drive_generation sets keep_alive=False and reaps proc.
        proc3 = SimpleNamespace(
            pid=103,
            returncode=None,
            wait=wait_proc,
            stdout=asyncio.StreamReader(),
            stderr=asyncio.StreamReader(),
            stdin=None,
        )
        state3 = _make_state(session, proc=proc3)
        state3.keep_alive = True

        async def cancel_admit(*_a: Any, **_k: Any) -> GenerationState:
            return state3

        async def cancel_emit(kind: str, **payload: Any) -> None:
            raise asyncio.CancelledError

        cancel_io = GenerationIO(emit=cancel_emit, kill_worker=kill_worker, write_json=None)  # type: ignore[arg-type]
        cancel_host = GenerationHost(
            **{
                **{f: getattr(host, f) for f in host.__slots__},
                "io": cancel_io,
                "admit_generation": cancel_admit,
            }
        )
        with pytest.raises(asyncio.CancelledError):
            await drive_generation(
                cancel_host,
                {"task_id": "t1", "worktree_path": str(session / "wt")},
                state3.handle,
                ready_timeout=1.0,
                heartbeat_interval=1.0,
                heartbeat_timeout=5.0,
                wall_budget=10.0,
            )
        assert state3.keep_alive is False
        assert 103 in kills

        # 4. handle_tool_lifecycle_message dispatch returns True on protocol_failure.
        state4 = _make_state(session, proc=SimpleNamespace(pid=104, returncode=None))
        stopped = await _handle_generation_event_message(
            host, state4, {"type": "tool_started", "bogus": 1}
        )
        assert stopped is True
        assert state4.protocol_failure == "TOOL_LIFECYCLE_INVALID"

        # 5. _handle_context_checkpoint_message validates request_id/ref and emits before mutating.
        valid_cache_key = {
            "provider": "p",
            "model": "m",
            "cache_identity": "cid",
            "protocol": "chat",
            "reasoning_effort": None,
            "system_sha256": "a" * 64,
            "tools_sha256": "b" * 64,
            "prefix_sha256": "c" * 64,
            "suffix_sha256": "d" * 64,
            "full_sha256": "e" * 64,
            "prefix_bytes": 10,
            "message_count": 2,
            "redacted": False,
            "provider_boundary": {
                "provider_name": "p",
                "provider_class": "http",
                "protocol": "chat",
                "auth_mode": "api_key",
                "base_url": "https://example.test",
                "model": "m",
                "api_key_env": "TEST_KEY",
                "provider_config_sha256": "f" * 64,
                "provider_env_keys": ["TEST_KEY"],
                "authorized_providers": ["p"],
                "authorized_providers_explicit": True,
                "supports_prompt_cache_key": True,
                "supports_prompt_cache_retention": False,
            },
        }
        ckpt_ref = f"t1/epoch-0001-{'a' * 16}-{'b' * 16}.json"
        state5 = _make_state(session, task_id="t1", generation=1, run_rid="run-1")
        await _handle_context_checkpoint_message(
            host,
            state5,
            {
                "type": "context_checkpoint",
                "request_id": "wrong-rid",
                "task_id": "t1",
                "generation": 1,
                "epoch": 1,
                "turn": 1,
                "checkpoint_ref": ckpt_ref,
                "cache_key": valid_cache_key,
            },
        )
        assert "t1" not in host.task_epochs

        # Emit failure must not mutate task_epochs.
        async def boom_emit(kind: str, **payload: Any) -> None:
            raise RuntimeError("db error")

        boom_host = GenerationHost(
            **{
                **{f: getattr(host, f) for f in host.__slots__},
                "io": GenerationIO(emit=boom_emit, kill_worker=kill_worker, write_json=None),  # type: ignore[arg-type]
            }
        )
        with pytest.raises(RuntimeError, match="db error"):
            await _handle_context_checkpoint_message(
                boom_host,
                state5,
                {
                    "type": "context_checkpoint",
                    "request_id": "run-1",
                    "task_id": "t1",
                    "generation": 1,
                    "epoch": 1,
                    "turn": 1,
                    "checkpoint_ref": ckpt_ref,
                    "cache_key": valid_cache_key,
                },
            )
        assert "t1" not in boom_host.task_epochs

        # 6. handle_checkpoint_message validates turn, state_ref, commits_so_far.
        events.clear()
        await handle_checkpoint_message(
            emit,
            state5,
            {"turn": -1, "state_ref": "/etc/passwd", "commits_so_far": [123]},
            session_dir=session,
        )
        assert events[-1][0] == "protocol"
        assert set(events[-1][1]["fields"]) == {"turn", "state_ref", "commits_so_far"}

        valid_state_ref = str(session / ".cambium" / "checkpoints" / "t1" / "turn-0001.json")
        await handle_checkpoint_message(
            emit,
            state5,
            {"turn": 3, "state_ref": valid_state_ref, "commits_so_far": ["abc123"]},
            session_dir=session,
        )
        assert events[-1][0] == "checkpoint"
        assert state5.turn == 3

        # 7. usage_event does not overwrite sandbox_failure_reason with None.
        await _handle_usage_event_message(
            host,
            state5,
            {
                "type": "usage_event",
                "task_id": "t1",
                "generation": 1,
                "failure_reason": "sandbox_restricted: blocked",
            },
        )
        assert state5.sandbox_failure_reason == "sandbox_restricted: blocked"
        await _handle_usage_event_message(
            host,
            state5,
            {"type": "usage_event", "task_id": "t1", "generation": 1},
        )
        assert state5.sandbox_failure_reason == "sandbox_restricted: blocked"

        # 8. pending_children buffer is capped per generation.
        for idx in range(MAX_PENDING_CHILDREN_PER_GENERATION + 5):
            await _handle_propose_child_message(
                host,
                state5,
                {
                    "type": "propose_child",
                    "request_id": f"r-{idx}",
                    "parent_task_id": "t1",
                    "child_task_id": f"c-{idx}",
                    "kind": "feature",
                    "spec": {"task": "sub"},
                },
            )
        assert len(host.pending_children["t1"]) == MAX_PENDING_CHILDREN_PER_GENERATION

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 7. Children & budgets
# ---------------------------------------------------------------------------


def test_complete_child_resolves_future_on_publish_error_and_none_reason_guarded(
    tmp_path: Path,
) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    session.mkdir()
    _init_repo(repo)
    child = _task_spec(session, repo, "c1", parent_task_id="root")

    async def _run() -> None:
        async def failing_emit(kind: str, **payload: Any) -> None:
            if kind == "child_result":
                raise RuntimeError("store down")

        runtime = _Runtime(session, None)
        runtime.emit = failing_emit  # type: ignore[method-assign]
        fut: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        runtime._child_parent["c1"] = "root"
        runtime._child_completion["c1"] = fut
        runtime._results["c1"] = TaskResult(task_id="c1", status="failed", exit_code=1, reason=None)

        with pytest.raises(RuntimeError, match="store down"):
            await complete_child(runtime._child_host(), child, cancelled=False)
        assert fut.done()

        # child_results_for_resume must tolerate result.reason is None when envelope is missing.
        runtime._child_result_by_task.pop("c1", None)
        resume = child_results_for_resume(
            runtime._child_host(), "root", ["c1"], checkpoint_ref="ref", epoch=1
        )
        assert resume["child_results"][0]["summary"] == "child result missing"

    asyncio.run(_run())


def test_child_budget_resumed_window_omitted_clamping_and_tokens_restarts() -> None:
    resumed_state = SimpleNamespace(
        spec={"max_turns": 10, "_budget_window": {"id": "w1", "turn_limit": 20}},
        turn=14,
        envelope=None,
        wall_admission_deadline=500.0,
        wall_deadline=510.0,
        loop=SimpleNamespace(time=lambda: 100.0),
    )
    snap = proposal_parent_budget(resumed_state)
    assert snap == {"max_turns": 6, "max_wall_s": 400.0}

    # Omitted child budgets clamp to remaining parent budget.
    prepared, decision = prepare_child_budget(
        resumed_state.spec,
        {"child_task_id": "c1", "spec": {"task": "sub"}, "_parent_budget": snap},
    )
    assert decision is None
    assert prepared["spec"]["max_turns"] == 6
    assert prepared["spec"]["max_wall_s"] == 400.0

    # Validate & cap max_tokens and max_restarts (including parent max_restarts=0).
    prepared2, decision2 = prepare_child_budget(
        {"max_turns": 10, "max_tokens": 5000, "max_restarts": 0},
        {
            "child_task_id": "c2",
            "spec": {"task": "sub", "max_tokens": 99999, "max_restarts": 5},
            "_parent_budget": {"max_turns": 5, "max_wall_s": 100.0},
        },
    )
    assert prepared2["spec"]["max_tokens"] == 5000
    assert prepared2["spec"]["max_restarts"] == 0
    assert decision2 is not None
    assert set(decision2["clamped"]) == {"max_tokens", "max_restarts"}

    with pytest.raises(ValueError, match="child max_tokens must be an integer >= 0"):
        prepare_child_budget({}, {"child_task_id": "c3", "spec": {"max_tokens": -1}})
    with pytest.raises(ValueError, match="child max_restarts must be an integer >= 0"):
        prepare_child_budget({}, {"child_task_id": "c4", "spec": {"max_restarts": True}})


def test_context_reuse_false_fresh_spread_calls_apply_spread(tmp_path: Path) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    session.mkdir()
    _init_repo(repo)
    runtime = _Runtime(session, None, context_reuse=False)
    parent = _task_spec(session, repo, "root", assigned_provider="prov-a")
    runtime.set_session_tasks([parent])
    child = _task_spec(
        session,
        repo,
        "c1",
        parent_task_id="root",
        assigned_provider="prov-a",
        context_mode="fresh",
        placement="spread",
    )
    asyncio.run(pin_fork_child(runtime._child_host(), child, "root", "c1", "feature"))
    assert "assigned_provider" not in child
    assert child["spread_from_provider"] == "prov-a"


def test_provider_environment_overrides_and_resolve_width_validation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    providers_file = tmp_path / "providers.json"
    providers_file.write_text(
        json.dumps(
            {
                "providers": [
                    {
                        "name": "custom-prov",
                        "tier": "fast",
                        "auth": "none",
                        "base_url": "http://127.0.0.1:9999/v1",
                        "model": "custom-model",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.delenv("CAMBIUM_PROVIDERS", raising=False)
    provider_env = {
        "CAMBIUM_PROVIDERS": str(providers_file),
        "CUSTOM_PROV_KEY": "secret-key-value",
    }
    session, repo = tmp_path / "session", tmp_path / "repo"
    session.mkdir()
    _init_repo(repo)
    spec = _task_spec(
        session,
        repo,
        "t1",
        fanout_config={},
        model_candidates=["custom-model"],
        authorized_providers=["custom-prov"],
        provider_env_keys=["CUSTOM_PROV_KEY"],
    )
    env = worker_environment(spec, 1, session_dir=session, provider_environment=provider_env)
    assert env["CAMBIUM_PROVIDERS"] == str(providers_file.resolve())

    lanes: dict[str, Any] = {}
    assert resolve_model_candidates(spec, {}, lanes, provider_environment=provider_env) is True
    assert spec["assigned_provider"] == "custom-prov"

    runtime = _Runtime(session, None, provider_environment=provider_env)
    spec2 = _task_spec(session, repo, "t2", assigned_provider="custom-prov")
    reserve_assigned_lane(runtime._child_host(), spec2)
    assert spec2["_lane_reserved"] is True
    assert "custom-prov" in runtime._lanes

    for bad in (0, -1, True, "4"):
        with pytest.raises(ValueError, match="max_width must be a positive integer"):
            resolve_width(bad, {})  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="plan max_width must be a positive integer"):
            resolve_width(None, {"max_width": bad})


# ---------------------------------------------------------------------------
# 8. Merge & Fencing
# ---------------------------------------------------------------------------


def test_merge_sequencer_detached_rebase_cleanup_prepare_reconcile_and_hex_oid(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    session.mkdir()
    base = _init_repo(repo)

    # Create conflicting worker branch and advance main.
    _git(repo, "checkout", "-b", "worker-conflict")
    (repo / "app.txt").write_text("worker change\n", encoding="utf-8")
    _git(repo, "add", "app.txt")
    _git(repo, "commit", "-m", "worker edit")
    _git(repo, "checkout", "main")
    (repo / "app.txt").write_text("main change\n", encoding="utf-8")
    _git(repo, "add", "app.txt")
    _git(repo, "commit", "-m", "main edit")
    main_head = _git(repo, "rev-parse", "main")

    # publish_merge rejects symbolic refs and all-zero OIDs.
    seq_check = MergeSequencer(task_id="t0", session_dir=session)
    for bad_old in ("HEAD", "main", "refs/heads/main", "0" * 40, ""):
        with pytest.raises(NonFastForwardError):
            seq_check.publish_merge(repo, main_head, bad_old)

    # Trigger conflict so throwaway worktree is mid-rebase (detached HEAD), then quarantine & prune.
    throwaway = session / ".cambium" / "merge-wt" / "task-conflict"
    seq1 = MergeSequencer(task_id="t1", session_dir=session, quarantine_max_entries=1)
    with pytest.raises(MergeConflictError):
        seq1.prepare_staging(repo, throwaway, "worker-conflict", main_head)
    branch1 = seq1.staging_branch
    ref1 = seq1.staging_ref
    assert branch1 is not None and ref1 is not None
    seq1.cleanup_staging(repo)
    assert branch1 in _git(repo, "branch", "--list", branch1)

    # Deleting the quarantined mid-rebase entry must also remove its cambium-merge/* branch & ref.
    entries = seq1._quarantine_entries(seq1._quarantine_root())
    assert len(entries) == 1
    seq1._delete_quarantine_entry(entries[0])
    assert _git(repo, "branch", "--list", branch1) == ""
    assert _git(repo, "for-each-ref", ref1) == ""

    # prepare_staging over an existing clean throwaway cleans up its old staging branch/ref.
    _git(repo, "checkout", "-b", "worker-clean", main_head)
    (repo / "clean.txt").write_text("clean\n", encoding="utf-8")
    _git(repo, "add", "clean.txt")
    _git(repo, "commit", "-m", "clean edit")
    _git(repo, "checkout", "main")

    seq2 = MergeSequencer(task_id="t2", session_dir=session)
    seq2.prepare_staging(repo, throwaway, "worker-clean", main_head)
    old_branch, old_ref = seq2.staging_branch, seq2.staging_ref
    assert old_branch is not None and old_ref is not None

    seq3 = MergeSequencer(task_id="t2", session_dir=session)
    seq3.prepare_staging(repo, throwaway, "worker-clean", main_head)
    assert _git(repo, "branch", "--list", old_branch) == ""
    assert _git(repo, "for-each-ref", old_ref) == ""

    # reconcile tolerates a missing staging_ref without raising GitError.
    assert seq3.staging_ref is not None
    _git(repo, "update-ref", "-d", seq3.staging_ref)
    seq4 = MergeSequencer(task_id="t2", session_dir=session)
    assert seq4.reconcile(repo, throwaway, scan_quarantine=False) == main_head

    # _prune_quarantine must NOT emit merge_staging_pruned if _delete_quarantine_entry fails.
    seq5 = MergeSequencer(
        task_id="t5", session_dir=session, quarantine_max_entries=0, quarantine_retention_ns=0
    )
    with pytest.raises(MergeConflictError):
        seq5.prepare_staging(repo, throwaway, "worker-conflict", main_head)
    # Quarantine with max_entries=5 first so it lands cleanly.
    seq5._quarantine_max_entries = 5
    seq5._quarantine_retention_ns = 10**18
    seq5.cleanup_staging(repo)
    seq5.drain_events()

    seq5._quarantine_retention_ns = 0

    def fail_delete(_entry: Path) -> None:
        raise StagingCleanupError("simulated delete failure")

    monkeypatch.setattr(seq5, "_delete_quarantine_entry", fail_delete)
    with pytest.raises(StagingCleanupError, match="simulated delete failure"):
        seq5._prune_quarantine()
    assert not any(kind == "merge_staging_pruned" for kind, _ in seq5.drain_events())
    assert base != main_head


def test_merge_task_observer_failure_after_commit_returns_tip_with_recoverable(
    tmp_path: Path,
) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    session.mkdir()
    base = _init_repo(repo)
    spec = _task_spec(session, repo, "m1", base_commit=base)
    _git(repo, "worktree", "add", "-b", spec["branch"], spec["worktree_path"], base)
    wt = Path(spec["worktree_path"])
    (wt / "feature.txt").write_text("hello\n", encoding="utf-8")
    _git(wt, "add", "feature.txt")
    _git(wt, "commit", "-m", "add feature")

    store = EventStore(session / ".cambium" / "events.db")
    try:
        runtime = _Runtime(session, store)
        host = runtime._merge_host()

        async def fail_observers(_deferred: list[tuple[dict[str, Any], bool]]) -> None:
            raise RuntimeError("observer boom")

        host = type(host)(
            **{
                **{f: getattr(host, f) for f in host.__slots__},
                "notify_deferred_observers": fail_observers,
            }
        )
        merged = asyncio.run(merge_task(host, spec, WorkerHandle(task_id="m1", generation=1)))
        assert merged is not None
        assert merged == _git(repo, "rev-parse", "refs/heads/main")
        events = store.events_after(0)
        diag = [e for e in events if e["kind"] == "merge_failed"]
        assert diag and diag[-1]["payload"].get("recoverable") is True
    finally:
        store.close()


def test_worktree_fence_helpers_and_generation_restored_on_remove_failure(
    tmp_path: Path,
) -> None:
    # status_line_is_fence restricts to untracked/ignored lines.
    assert status_line_is_fence("?? .cambium/generation") is True
    assert status_line_is_fence("!! __pycache__/mod.pyc") is True
    assert status_line_is_fence(" M .cambium/generation") is False
    assert status_line_is_fence(" M __pycache__/mod.pyc") is False
    assert status_line_is_fence("D  .coverage") is False

    # porcelain_path handles RM/RD/CM/CD.
    assert porcelain_path("RM old.py -> new.py") == "new.py"
    assert porcelain_path("RD old.py -> new.py") == "new.py"
    assert porcelain_path("CM a.py -> b.py") == "b.py"
    assert porcelain_path("CD a.py -> b.py") == "b.py"

    # discard_cache_artifacts deletes only untracked/ignored cache artifacts.
    wt = tmp_path / "wt"
    (wt / "__pycache__").mkdir(parents=True)
    tracked_pyc = wt / "__pycache__" / "tracked.pyc"
    untracked_pyc = wt / "__pycache__" / "untracked.pyc"
    tracked_pyc.write_bytes(b"1")
    untracked_pyc.write_bytes(b"2")
    discard_cache_artifacts(
        wt,
        [" M __pycache__/tracked.pyc", "?? __pycache__/untracked.pyc"],
    )
    assert tracked_pyc.exists()
    assert not untracked_pyc.exists()

    # _remove_worktree_and_branch restores .cambium/generation if git worktree remove fails.
    session, repo = tmp_path / "session", tmp_path / "repo"
    session.mkdir()
    head = _init_repo(repo)
    spec = _task_spec(session, repo, "r1", base_commit=head)
    _git(repo, "worktree", "add", "-b", spec["branch"], spec["worktree_path"], head)
    wt_r1 = Path(spec["worktree_path"])
    fencing.write_generation(wt_r1, 7)

    runtime = _Runtime(session, None)

    async def fail_remove(path: Path, *args: str, check: bool = True) -> Any:
        if args and args[0] == "worktree" and args[1] == "remove":
            return subprocess.CompletedProcess(args, 1, "", "locked")
        return await runtime._git(path, *args, check=check)

    host = runtime._worktree_host()
    host = type(host)(**{**{f: getattr(host, f) for f in host.__slots__}, "git": fail_remove})
    asyncio.run(
        _remove_worktree_and_branch(
            host,
            spec,
            repo,
            wt_r1,
            spec["branch"],
            force=False,
            status_lines=(),
            salvage_generation=7,
            deferred=[],
        )
    )
    assert fencing.read_generation(wt_r1) == 7


def test_process_is_alive_handles_non_ascii_proc_stat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_proc = tmp_path / "proc" / "4242"
    fake_proc.mkdir(parents=True)
    # Invalid UTF-8 + non-ASCII bytes in comm field, followed by zombie state 'Z'.
    (fake_proc / "stat").write_bytes(b"4242 (w\xc3\xa9\xffrk) Z 1 1 1 0\n")

    real_path = fencing.Path

    def patched_path(arg: str | Path) -> Path:
        if arg == "/proc":
            return tmp_path / "proc"
        return real_path(arg)

    monkeypatch.setattr(fencing, "Path", patched_path)
    monkeypatch.setattr(fencing.os, "kill", lambda _pid, _sig: None)
    assert fencing.process_is_alive(4242) is False
