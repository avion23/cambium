"""Regression tests for Slice 2 supervisor DAG, merge, resume, budget, and wire fixes."""

from __future__ import annotations

import asyncio
import json
import subprocess
import time
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

import cambium.supervisor as supervisor_module
from cambium.results import EXIT_CODES
from cambium.routing import LaneCapacityExhausted, LaneState
from cambium.store import EventStore
from cambium.supervisor import _dispatch_static_waves, _Runtime
from cambium.supervisor_children import (
    _await_lane,
    admit_child,
    child_results_for_resume,
)
from cambium.supervisor_generation import (
    GenerationIO,
    GenerationState,
    _handle_usage_event_message,
    _read_generation_stdout,
)
from cambium.supervisor_merge import build_resolver_spec, resolve_merge_conflict
from cambium.supervisor_plan import (
    InvalidBaseCommitError,
    NoCredentialFeasibleProvidersError,
    PlanResult,
    TaskResult,
    WorktreeRecoveryError,
    build_session_result,
    iter_store_events,
    read_store_events,
    task_canonical_status,
    validate_plan_task,
)
from cambium.supervisor_wire import (
    prepare_child_budget,
    proposal_parent_budget,
    terminal_action_for_event,
)
from cambium.tasktree import build_tree
from cambium.worker_config import MAX_ENVELOPE_FIELD_CHARS, MAX_SUMMARY_CHARS


def _init_git_repo(repo: Path) -> str:
    repo.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "-C", str(repo), "init", "-b", "main"], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo), "config", "user.email", "test@example.com"],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "-C", str(repo), "config", "user.name", "Test"],
        check=True,
        capture_output=True,
    )
    (repo / "README.md").write_text("hello\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "-A"], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo), "commit", "-m", "init"], check=True, capture_output=True
    )
    return subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()


def _spec(session: Path, repo: Path, task_id: str = "root", **extra: Any) -> dict[str, Any]:
    session.mkdir(parents=True, exist_ok=True)
    return validate_plan_task(
        session,
        {
            "task_id": task_id,
            "task": f"task {task_id}",
            "repo": str(repo),
            "worktree_path": str(session / f"wt-{task_id}"),
            "branch": f"task/{task_id}",
            **extra,
        },
    )


def test_build_resolver_spec_strips_transient_parent_keys(tmp_path: Path) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    head = _init_git_repo(repo)
    runtime = _Runtime(session, None, resolver_child_enabled=True, resolver_max_attempts=1)
    spec = {
        **_spec(session, repo, "p1"),
        "base_commit": head,
        "resume": {"epoch": 2},
        "_base_is_published": False,
        "_provider_infeasible": [("codex", "missing")],
        "_turn_resume_ref": "p1/turn-2.json",
        "_delegate_resume_min_turn": 2,
        "_fresh_budget_window": True,
        "_defer_cleanup": True,
        "_lane_reserved": True,
    }
    runtime.set_session_tasks([spec])
    resolver = build_resolver_spec(
        runtime._merge_host(),
        spec,
        {"integration_head": head, "conflicted_files": ["README.md"], "diff_evidence": "diff"},
        {"summary": "parent"},
        attempt=1,
        max_attempts=1,
    )
    for key in (
        "resume",
        "_base_is_published",
        "_provider_infeasible",
        "_turn_resume_ref",
        "_delegate_resume_min_turn",
        "_fresh_budget_window",
        "_defer_cleanup",
    ):
        assert key not in resolver
    assert resolver["_lane_reserved"] is False


def test_resolve_merge_conflict_cancels_and_awaits_resolver_before_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    head = _init_git_repo(repo)
    runtime = _Runtime(session, None, resolver_child_enabled=True, resolver_max_attempts=1)
    spec = {**_spec(session, repo, "p1"), "base_commit": head}
    runtime.set_session_tasks([spec])
    order: list[str] = []
    started = asyncio.Event()

    async def hanging_resolver(_resolver_spec: dict[str, Any]) -> None:
        started.set()
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            order.append("resolver_cancelled")
            await asyncio.sleep(0)
            order.append("resolver_exited")
            raise

    async def fake_cleanup(_host: Any, _spec: dict[str, Any]) -> None:
        order.append("cleanup")

    monkeypatch.setattr("cambium.supervisor_merge._cleanup_resolver_worktree", fake_cleanup)

    async def scenario() -> None:
        async with asyncio.TaskGroup() as tg:
            host = replace(
                runtime._merge_host(),
                task_group=tg,
                supervise_task=hanging_resolver,
            )
            outer = asyncio.create_task(
                resolve_merge_conflict(
                    host,
                    spec,
                    SimpleNamespace(generation=1),
                    {"integration_head": head, "conflicted_files": ["README.md"]},
                    {"summary": "parent"},
                    {"summary": "parent"},
                )
            )
            await started.wait()
            outer.cancel()
            with pytest.raises(asyncio.CancelledError):
                await outer

    asyncio.run(scenario())
    assert order == ["resolver_cancelled", "resolver_exited", "cleanup"]


def test_parent_releases_lane_before_resolve_merge_conflict(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    head = _init_git_repo(repo)
    runtime = _Runtime(session, None, resolver_child_enabled=True, resolver_max_attempts=1)
    spec = {
        **_spec(session, repo, "p1"),
        "base_commit": head,
        "assigned_provider": "codex",
        "_lane_reserved": True,
    }
    runtime._lanes["codex"] = LaneState(in_flight=1)
    runtime._merge_conflicts["p1"] = {"integration_head": head, "conflicted_files": ["README.md"]}
    runtime.set_session_tasks([spec])
    observed: list[tuple[int, bool, bool]] = []

    async def fake_merge(_host: Any, _spec: dict[str, Any], _handle: Any) -> str | None:
        return None

    async def fake_resolve(
        _host: Any,
        _spec: dict[str, Any],
        _handle: Any,
        _conflict: dict[str, Any],
        _envelope: Any,
        _sanitized: Any,
    ) -> str | None:
        observed.append(
            (
                runtime._lanes["codex"].in_flight,
                spec.get("_lane_reserved", False),
                runtime._lane_changed.is_set(),
            )
        )
        return None

    async def fake_integrity(_spec: dict[str, Any], _worktree: Path) -> str | None:
        return None

    monkeypatch.setattr(supervisor_module, "merge_task", fake_merge)
    monkeypatch.setattr(supervisor_module, "resolve_merge_conflict", fake_resolve)
    monkeypatch.setattr(runtime, "_worker_success_integrity", fake_integrity)
    monkeypatch.setattr(supervisor_module, "git_commit", lambda *_a, **_kw: _async_val("f" * 40))
    monkeypatch.setattr(supervisor_module, "success_invariant_violation", lambda *_a: None)

    async def scenario() -> None:
        await runtime._publish_clean_success(
            spec,
            repo,
            SimpleNamespace(generation=1),  # type: ignore[arg-type]
            SimpleNamespace(envelope={"status": "succeeded"}, proposals=()),  # type: ignore[arg-type]
            {"summary": "parent"},
            {"summary": "parent"},
            generation=1,
            restarts=0,
            worker_summary="done",
        )

    asyncio.run(scenario())
    assert observed == [(0, False, True)]


async def _async_val(value: Any) -> Any:
    return value


def test_await_lane_rechecks_immediately_after_task_queued_emit(tmp_path: Path) -> None:
    runtime = _Runtime(tmp_path, None)
    spec = {"task_id": "t1"}
    emitted: list[str] = []
    attempts = 0
    released = False

    async def emit(kind: str, **_payload: Any) -> None:
        nonlocal released
        emitted.append(kind)
        released = True
        runtime._lane_changed.set()

    def reserve(_host: Any, _spec: dict[str, Any]) -> None:
        nonlocal attempts
        attempts += 1
        if not released:
            raise LaneCapacityExhausted("busy", retry_at=time.time() + 10)

    host = replace(runtime._child_host(), emit=emit)
    asyncio.run(_await_lane(host, spec, time.monotonic() + 1.0, reserve, announce_queue=True))
    assert emitted == ["task_queued"]
    assert attempts == 2


def test_static_dag_suspended_ancestor_preserves_unstarted_descendants(tmp_path: Path) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    head = _init_git_repo(repo)
    plan = {
        "tasks": [
            {**_spec(session, repo, "root"), "kind": "feature", "base_commit": head},
            {
                **_spec(session, repo, "child"),
                "kind": "feature",
                "base_commit": head,
                "depends_on": ["root"],
            },
            {
                **_spec(session, repo, "grand"),
                "kind": "feature",
                "base_commit": head,
                "depends_on": ["child"],
            },
        ]
    }
    tree = build_tree(plan)
    store = EventStore(session / ".cambium" / "events.db")
    runtime = _Runtime(session, store)
    runtime.set_session_tasks(plan["tasks"])
    spawned: list[str] = []

    async def fake_supervise(spec: dict[str, Any]) -> None:
        spawned.append(spec["task_id"])
        runtime._results["root"] = TaskResult(
            task_id="root",
            status="suspended",
            exit_code=EXIT_CODES["suspended"],
            reason="turn_limit",
            suspension_reason="turn_limit",
            resumable=True,
            checkpoint_ref="root/turn-001.json",
            worktree_path=spec["worktree_path"],
            resume_command=f"cambium session resume {session}",
            progress={
                "turns_used": 1,
                "tokens_used": 0,
                "commits_so_far": (),
                "next_action": "resume_from_checkpoint",
            },
        )

    runtime.supervise_task = fake_supervise  # type: ignore[method-assign]

    async def scenario() -> None:
        await _dispatch_static_waves(runtime, tree, None)
        assert runtime.plan_result().exit_code == EXIT_CODES["suspended"]
        await runtime.shutdown(session_status="suspended")

    asyncio.run(scenario())
    assert spawned == ["root"]
    assert list(runtime.results) == ["root"]
    result = build_session_result(runtime, session, time.time(), cancelled=False)
    assert result.status == "suspended"
    assert result.exit_code == EXIT_CODES["suspended"]
    assert result.resume_command == f"cambium session resume {session}"
    assert result.checkpoint_ref == "root/turn-001.json"


def test_cancelled_exit_code_and_precedence() -> None:
    cancelled = TaskResult(task_id="c", status="cancelled", exit_code=EXIT_CODES["cancelled"])
    suspended = TaskResult(task_id="s", status="suspended", exit_code=EXIT_CODES["suspended"])
    succeeded = TaskResult(task_id="ok", status="succeeded", exit_code=0)
    timed_out = TaskResult(
        task_id="to", status="failed", exit_code=EXIT_CODES["timeout"], timeout_phase="wall"
    )
    failed = TaskResult(task_id="f", status="failed", exit_code=EXIT_CODES["failed"])

    assert task_canonical_status(cancelled) == "cancelled"
    assert PlanResult(results=(cancelled,)).exit_code == EXIT_CODES["cancelled"]
    assert (
        PlanResult(results=(succeeded, suspended, cancelled)).exit_code == EXIT_CODES["cancelled"]
    )
    assert PlanResult(results=(cancelled, timed_out)).exit_code == EXIT_CODES["timeout"]
    assert PlanResult(results=(cancelled, timed_out, failed)).exit_code == EXIT_CODES["failed"]


def test_replayed_task_base_seeds_from_task_assigned_event() -> None:
    events = [
        {
            "kind": "task_assigned",
            "task_id": "root",
            "payload": {"branch": "task/root", "base_commit": "a" * 40},
        },
        {
            "kind": "parent_snapshot",
            "task_id": "root",
            "payload": {"branch": "task/root", "old": "a" * 40, "new": "b" * 40},
        },
        {
            "kind": "child_integrated",
            "task_id": "child-1",
            "payload": {
                "parent_task_id": "root",
                "parent_branch": "task/root",
                "old": "b" * 40,
                "new": "c" * 40,
            },
        },
    ]
    effective, published = _Runtime._replayed_task_base(events, "root", "task/root", "m" * 40, True)
    assert effective == "c" * 40
    assert published is False


def test_find_durable_pause_record_guards_malformed_and_clears_stale(tmp_path: Path) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    _init_git_repo(repo)
    runtime = _Runtime(session, None)
    spec = _spec(session, repo, "root")
    # Write a stale suspended checkpoint on disk.
    cp_dir = session / ".cambium" / "checkpoints" / "root"
    cp_dir.mkdir(parents=True)
    (cp_dir / "turn-1.json").write_text(
        json.dumps(
            {
                "task_id": "root",
                "turn": 1,
                "generation": 1,
                "workspace_hash": "0" * 64,
                "suspension_reason": "turn_limit",
            }
        ),
        encoding="utf-8",
    )

    malformed_events: list[dict[str, Any]] = [
        {"kind": "task_suspended", "task_id": "root", "generation": 1, "payload": {"turn": 1}},
        {"kind": "session_ended", "task_id": None, "payload": "not-a-mapping"},
        {"kind": "session_ended", "task_id": None, "payload": {"results": ["bad"]}},
    ]
    record, gen = runtime._find_durable_pause_record(malformed_events, spec, "root")
    assert record is not None and record[0] == "task_suspended" and gen == 1

    for clear_kind in ("worker_failed", "task_failed", "worktree_pruned"):
        cleared_events: list[dict[str, Any]] = [
            {"kind": "task_suspended", "task_id": "root", "generation": 1, "payload": {"turn": 1}},
            {"kind": clear_kind, "task_id": "root", "generation": 2, "payload": {}},
        ]
        record, gen = runtime._find_durable_pause_record(cleared_events, spec, "root")
        if clear_kind == "worktree_pruned":
            assert record is None and gen is None, clear_kind
        else:
            # Event pause record is invalidated, while unpruned crash fallback remains available
            # (verified against worktree generation by _verify_pause_checkpoint).
            assert record is not None and record[0] == "checkpoint_pause", clear_kind


def test_iter_and_read_store_events_real_and_fake_stores(tmp_path: Path) -> None:
    store = EventStore(tmp_path / "events.db")
    try:
        store.append({"kind": "task_assigned", "task_id": "t1", "payload": {"n": 1}})
        store.append({"kind": "task_assigned", "task_id": "t1", "payload": {"n": 2}})
        assert [e["payload"]["n"] for e in iter_store_events(store)] == [1, 2]
        assert [e["payload"]["n"] for e in read_store_events(store)] == [1, 2]
    finally:
        store.close()

    class FakeStore:
        def events_after(self, seq: int) -> list[dict[str, Any]]:
            assert seq == 0
            return [{"kind": "log", "payload": {"n": 9}}]

    assert read_store_events(FakeStore()) == [{"kind": "log", "payload": {"n": 9}}]


def test_terminal_action_uses_max_summary_chars() -> None:
    long_summary = "s" * (MAX_SUMMARY_CHARS + 500)
    event = terminal_action_for_event(
        {"type": "finish", "objective_met": True, "summary": long_summary}
    )
    assert event is not None
    assert len(event["summary"].encode("utf-8")) > MAX_ENVELOPE_FIELD_CHARS
    assert len(event["summary"].encode("utf-8")) == MAX_SUMMARY_CHARS


def test_child_results_for_resume_enforces_cumulative_byte_cap(tmp_path: Path) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    runtime = _Runtime(session, None)
    child_ids = [f"c{i}" for i in range(15)]
    specs = [_spec(session, repo, "root")]
    for cid in child_ids:
        cspec = _spec(session, repo, cid, parent_task_id="root")
        cspec["_private_parent_integration"] = True
        specs.append(cspec)
        runtime._child_result_by_task[cid] = {
            "parent_task_id": "root",
            "unified_diff": "d" * 2000,
            "summary": "x" * MAX_SUMMARY_CHARS,
            "status": "succeeded",
        }
    runtime._results["c14"] = TaskResult(
        task_id="c14", status="succeeded", exit_code=0, merge_sha="f" * 40
    )
    runtime.set_session_tasks(specs)
    payload = child_results_for_resume(
        runtime._child_host(), "root", child_ids, checkpoint_ref="ref", epoch=1
    )
    assert payload["child_results_truncated"] is True
    assert payload["workspace_changed"] is True
    assert payload["child_ids"] == child_ids[: len(payload["child_results"])]
    total_bytes = sum(
        len(json.dumps(item, ensure_ascii=False).encode("utf-8"))
        for item in payload["child_results"]
    )
    assert total_bytes <= 192 * 1024
    assert len(payload["child_results"]) < len(child_ids)


def test_read_generation_stdout_rejects_duplicate_json_keys(tmp_path: Path) -> None:
    events: list[tuple[str, dict[str, Any]]] = []

    async def emit(kind: str, **payload: Any) -> None:
        events.append((kind, payload))

    async def kill_worker(_proc: Any) -> None:
        pass

    async def write_json(*_args: Any, **_kwargs: Any) -> bool:
        return True

    async def scenario() -> tuple[int, list[dict[str, Any]]]:
        reader = asyncio.StreamReader()
        reader.feed_data(b'{"type":"heartbeat","type":"ready"}\n{"type":"heartbeat"}\n')
        reader.feed_eof()
        state = GenerationState(
            task_id="t1",
            spec={},
            handle=SimpleNamespace(),  # type: ignore[arg-type]
            worktree=tmp_path,
            generation=1,
            loop=asyncio.get_running_loop(),
            wall_admission_deadline=10.0,
            wall_deadline=10.0,
            cmd=[],
            env={},
            init_rid="r1",
            init_msg={},
            proc=SimpleNamespace(returncode=None),  # type: ignore[arg-type]
            messages=asyncio.Queue(),
            heartbeat_timeout=5.0,
        )
        runtime = _Runtime(tmp_path, None)
        host = replace(
            runtime._generation_host(),
            io=GenerationIO(emit=emit, kill_worker=kill_worker, write_json=write_json),
        )
        await _read_generation_stdout(host, state, reader)
        msgs: list[dict[str, Any]] = []
        while not state.messages.empty():
            item = state.messages.get_nowait()
            if item is not None:
                msgs.append(item)
        return state.parse_errors, msgs

    parse_errors, msgs = asyncio.run(scenario())
    assert parse_errors == 1
    assert msgs == [{"type": "heartbeat"}]
    assert any(
        kind == "parse_error" and "duplicate JSON key" in str(payload.get("message", ""))
        for kind, payload in events
    )


def test_omitted_child_max_tokens_clamped_against_parent_remaining(tmp_path: Path) -> None:
    emitted: list[str] = []

    async def emit(kind: str, **_payload: Any) -> None:
        emitted.append(kind)

    async def kill_worker(_proc: Any) -> None:
        pass

    async def write_json(*_args: Any, **_kwargs: Any) -> bool:
        return True

    async def scenario() -> dict[str, int | float | None]:
        state = GenerationState(
            task_id="root",
            spec={"max_turns": 10, "max_tokens": 5000},
            handle=SimpleNamespace(),  # type: ignore[arg-type]
            worktree=tmp_path,
            generation=1,
            loop=asyncio.get_running_loop(),
            wall_admission_deadline=asyncio.get_running_loop().time() + 100.0,
            wall_deadline=asyncio.get_running_loop().time() + 100.0,
            cmd=[],
            env={},
            init_rid="r1",
            init_msg={},
            proc=SimpleNamespace(returncode=None),  # type: ignore[arg-type]
            messages=asyncio.Queue(),
            heartbeat_timeout=5.0,
        )
        runtime = _Runtime(tmp_path, None)
        host = replace(
            runtime._generation_host(),
            io=GenerationIO(emit=emit, kill_worker=kill_worker, write_json=write_json),
        )
        await _handle_usage_event_message(
            host,
            state,
            {
                "type": "usage_event",
                "task_id": "root",
                "generation": 1,
                "usage": {"input_tokens": 1200, "output_tokens": 300},
            },
        )
        assert state.tokens_used == 1500
        return proposal_parent_budget(state)

    snapshot = asyncio.run(scenario())
    assert snapshot["max_tokens"] == 3500

    prepared, _decision = prepare_child_budget(
        {"max_turns": 10, "max_tokens": 5000},
        {"child_task_id": "c1", "spec": {"task": "sub"}, "_parent_budget": snapshot},
    )
    assert prepared["spec"]["max_tokens"] == 3500

    prepared_direct, _ = prepare_child_budget(
        {"max_turns": 10, "max_tokens": 5000},
        {"child_task_id": "c1", "spec": {"task": "sub"}},
        used_tokens=4200,
    )
    assert prepared_direct["spec"]["max_tokens"] == 800

    with pytest.raises(ValueError, match="child max_tokens has no remaining parent budget"):
        prepare_child_budget(
            {"max_turns": 10, "max_tokens": 5000},
            {"child_task_id": "c1", "spec": {"task": "sub"}},
            used_tokens=5000,
        )


def test_admit_child_create_task_failure_keeps_session_task_entry(tmp_path: Path) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    root = _spec(session, repo, "root")
    runtime = _Runtime(session, None, context_reuse=False)
    runtime.set_session_tasks([root])
    emitted: list[str] = []

    async def record_emit(kind: str, **_payload: Any) -> None:
        emitted.append(kind)

    class FailingTaskGroup:
        def create_task(self, _coro: Any) -> Any:
            raise RuntimeError("boom")

    proposal = {
        "request_id": "w1",
        "parent_task_id": "root",
        "child_task_id": "c1",
        "kind": "feature",
        "spec": {"task": "sub"},
    }

    async def scenario() -> tuple[list[str], list[tuple[str, str]], list[tuple[str, str]]]:
        host = replace(
            runtime._child_host(),
            task_group=FailingTaskGroup(),  # type: ignore[arg-type]
            emit=record_emit,
        )
        rejections1: list[tuple[str, str]] = []
        admitted1 = await admit_child(host, root, proposal, {}, rejections=rejections1)
        rejections2: list[tuple[str, str]] = []
        await admit_child(host, root, proposal, {}, rejections=rejections2)
        return admitted1, rejections1, rejections2

    admitted1, rejections1, rejections2 = asyncio.run(scenario())
    assert admitted1 == []
    assert rejections1 == [("ChildSpawnFailed", "boom")]
    assert emitted[:2] == ["child_admitted", "child_failed"]
    assert "c1" in [task["task_id"] for task in runtime._session_tasks]
    assert "c1" not in runtime._child_completion
    assert "c1" not in runtime._child_runners
    assert "c1" not in runtime._child_parent
    assert rejections2 and rejections2[0][0] == "DuplicateTaskError"


def test_emit_typed_task_failure_emits_provider_infeasible_only_for_no_creds(
    tmp_path: Path,
) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    events: list[str] = []

    async def record_emit(kind: str, **_payload: Any) -> None:
        events.append(kind)

    runtime = _Runtime(session, None)
    runtime.emit = record_emit  # type: ignore[method-assign]

    async def scenario() -> None:
        for exc in (
            InvalidBaseCommitError("bad base"),
            WorktreeRecoveryError("bad wt"),
        ):
            spec = {**_spec(session, repo, "t1"), "_provider_infeasible": [("codex", "no key")]}
            await runtime._emit_typed_task_failure(spec, "t1", exc)
        assert "provider_infeasible" not in events
        spec = {**_spec(session, repo, "t2"), "_provider_infeasible": [("codex", "no key")]}
        await runtime._emit_typed_task_failure(spec, "t2", NoCredentialFeasibleProvidersError())
        assert events.count("provider_infeasible") == 1

    asyncio.run(scenario())


def test_unpinned_pool_evicts_oauth_provider_when_refresh_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from cambium import supervisor_children, supervisor_plan
    from cambium.oauth import OAuthDoc, OAuthStore, RefreshUnavailableError
    from cambium.routing import DebtStore, LaneState
    from cambium.supervisor_children import ChildAdmissionHost

    cfg = tmp_path / "providers.json"
    cfg.write_text(
        json.dumps(
            {
                "providers": [
                    {
                        "name": "codex",
                        "tier": "fast",
                        "auth": "codex_chatgpt",
                        "protocol": "codex_responses",
                        "model": "gpt-6-luna",
                        "priority": 0,
                        "enabled": True,
                    },
                    {
                        "name": "zai",
                        "tier": "fast",
                        "auth": "api_key",
                        "protocol": "chat_completions",
                        "base_url": "https://api.z.ai/api/coding/paas/v4",
                        "api_key_env": "CAMBIUM_PROVIDER_ZAI_API_KEY",
                        "model": "glm-5.3",
                        "priority": 2,
                        "enabled": True,
                    },
                ]
            }
        ),
        encoding="utf-8",
    )
    store = OAuthStore(tmp_path / "oauth.json")
    store.save_provider(
        OAuthDoc(
            provider="codex",
            access_token="expired-access",
            refresh_token="expired-refresh",
            expires_at=1.0,
            account_id="acct-1",
        )
    )
    lanes = {"codex": LaneState(), "zai": LaneState()}
    lanes["codex"].in_flight = 1
    spec: dict[str, Any] = {
        "task_id": "pool-failover",
        "task": "hello",
        "provider_config_path": str(cfg),
        "_provider_pinned": False,
        "assigned_provider": "codex",
        "_lane_reserved": True,
        "authorized_providers": ["codex", "zai"],
        "authorized_providers_explicit": True,
        "model_candidates": ["gpt-6-luna", "glm-5.3"],
        "fanout_config": {"tier": "fast", "model": "gpt-6-luna"},
        "provider_env_keys": ["CAMBIUM_PROVIDER_ZAI_API_KEY"],
    }

    async def noop_emit(*_args: Any, **_kwargs: Any) -> None:
        return None

    host = ChildAdmissionHost(
        session_dir=tmp_path,
        store=None,
        debt_store=DebtStore(tmp_path / "routing.json"),
        oauth_store=store,
        provider_environment={"CAMBIUM_PROVIDER_ZAI_API_KEY": "zai-test-key-123456"},
        context_reuse=False,
        session_tasks=[{"task_id": "pool-failover", "spec": spec}],
        pending_children={},
        child_envelopes={},
        task_epochs={},
        child_tasks={},
        child_runners={},
        child_completion={},
        child_parent={},
        admitted_children={},
        child_result_by_task={},
        child_result_meta={},
        child_result_by_generation={},
        child_result_emitted=set(),
        results={},
        lanes=lanes,
        lane_changed=asyncio.Event(),
        task_group=None,
        next_rid=lambda: "rid-1",
        emit=noop_emit,
        supervise_task=lambda _s: asyncio.sleep(0),  # type: ignore[arg-type]
    )

    def fail_refresh(*_args: Any, **_kwargs: Any) -> Any:
        raise RefreshUnavailableError("simulated issuer 503")

    monkeypatch.setattr(supervisor_plan.TokenManager, "ensure_fresh", fail_refresh)
    asyncio.run(supervisor_children.await_assignment(host, spec, deadline=time.monotonic() + 30.0))

    assert spec["assigned_provider"] == "zai"
    assert spec["authorized_providers"] == ["zai"]
    assert lanes["codex"].in_flight == 0
    assert lanes["zai"].in_flight == 1
    assert any(item[0] == "codex" for item in spec["_provider_infeasible"])
