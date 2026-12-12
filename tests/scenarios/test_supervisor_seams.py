"""Focused seam and regression tests for carved supervisor lower-layer modules."""

from __future__ import annotations

import ast
import asyncio
import os
import subprocess
import sys
from dataclasses import fields, replace
from pathlib import Path
from typing import Any

import pytest

import cambium.supervisor as supervisor_module
from cambium.event_replay import (
    EventCursor,
    read_events_with_cursor,
    read_status_events,
    snapshot_event_positions,
)
from cambium.results import EXIT_CODES
from cambium.routing import LaneState
from cambium.store import EventStore
from cambium.supervisor import _Runtime, reject_reused_session, run_plan
from cambium.supervisor_children import (
    ChildAdmissionHost,
    admit_child,
    apply_spread,
    capture_child_result,
    child_results_for_resume,
    complete_child,
    rollback_child_admission,
    session_spec,
    strict_envelope,
    take_generation_proposals,
    validate_child_admission,
)
from cambium.supervisor_merge import (
    MergeHost,
    assert_parent_join_invariant,
    build_resolver_spec,
    prepare_resolver_worktree,
    reconcile,
    resolver_attempt_limit,
    resolver_enabled_for,
    resolver_intent_summaries,
)
from cambium.supervisor_plan import (
    PlanResult,
    TaskResult,
    build_child_spec,
    validate_plan_task,
    worker_environment,
)
from cambium.supervisor_wire import (
    bounded_metric_breakdown,
    invalid_context_checkpoint_fields,
    invalid_result_envelope_fields,
    invalid_usage_event_fields,
    reconstruct_response,
)
from cambium.supervisor_worktree import (
    WorktreeHost,
    bounded_salvage_diff,
    porcelain_path,
    registered_worktree_paths,
    status_line_is_fence,
)


def _init_git_repo(repo: Path, files: dict[str, str] | None = None) -> str:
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
    for rel, content in (files or {"README.md": "hello\n"}).items():
        target = repo / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "-A"], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo), "commit", "-m", "init"], check=True, capture_output=True
    )
    return subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()


def test_run_plan_reject_reused_session_does_not_shadow_function(tmp_path: Path) -> None:
    """Regression: run_plan(..., reject_reused_session=True) must not raise TypeError."""
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    session = tmp_path / "session"
    session.mkdir()
    (session / "plan.json").write_text("{}\n", encoding="utf-8")

    plan = {
        "tasks": [
            {
                "task_id": "t1",
                "task": "noop",
                "repo": str(repo),
                "worktree_path": str(session / "wt-t1"),
                "branch": "task/t1",
            }
        ]
    }
    with pytest.raises(ValueError, match="one-shot session directory has already been used"):
        asyncio.run(run_plan(session, plan, reject_reused_session=True))

    # Re-exported helper remains callable directly.
    with pytest.raises(ValueError, match="one-shot session directory has already been used"):
        reject_reused_session(session)


def test_worker_spawn_safe_path_avoids_target_repo_stdlib_shadowing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Regression: target-repo queue.py must not shadow stdlib queue in cambium.worker."""
    repo = tmp_path / "repo"
    _init_git_repo(
        repo,
        {
            "queue.py": 'raise RuntimeError("target repo queue.py must not be imported")\n',
            "hello.txt": "ok\n",
        },
    )
    session = tmp_path / "session"
    session.mkdir()
    worktree = session / "wt-t1"

    # Simulate a dirty host PYTHONPATH with empty and relative entries.
    monkeypatch.setenv("PYTHONPATH", f":.:rel/path:{os.pathsep}")

    spec = {
        "task_id": "t1",
        "task": "write marker",
        "repo": str(repo),
        "worktree_path": str(worktree),
        "branch": "task/t1",
        "write_marker": True,
        "target_file": "marker.txt",
        "marker": "done",
    }

    runtime = _Runtime(session, None)
    cmd = runtime._worker_command(spec)
    assert cmd[:4] == [sys.executable, "-P", "-u", "-m"]
    assert cmd[4] == "cambium.worker"

    env = worker_environment(spec, 1, session_dir=session)
    py_entries = env["PYTHONPATH"].split(os.pathsep)
    assert py_entries
    assert all(entry and entry != "." and Path(entry).is_absolute() for entry in py_entries)

    observed: list[dict[str, object]] = []
    result = asyncio.run(
        run_plan(session, {"tasks": [spec]}, on_event=observed.append, reject_reused_session=True)
    )
    # Worker must boot cleanly past stdlib imports (reaching `ready`) despite
    # the target repo's poisonous `queue.py`, failing only because no provider
    # config was supplied in this offline test.
    assert any(event.get("kind") == "ready" for event in observed)
    assert len(result.results) == 1
    assert "task has no provider configuration" in (result.results[0].reason or "")

    # Now that the session contains run artifacts, reject_reused_session=True rejects it.
    with pytest.raises(ValueError, match="one-shot session directory has already been used"):
        asyncio.run(run_plan(session, {"tasks": [spec]}, reject_reused_session=True))


def test_event_replay_cursor_and_status_projection(tmp_path: Path) -> None:
    session = tmp_path / "session"
    t1_db = session / "turn-0001" / ".cambium" / "events.db"
    t2_db = session / "turn-0002" / ".cambium" / "events.db"
    t1_db.parent.mkdir(parents=True)
    t2_db.parent.mkdir(parents=True)

    s1 = EventStore(t1_db)
    s1.append({"kind": "usage_event", "task_id": "interactive-main", "payload": {"turn": 1}})
    s1.append(
        {
            "kind": "session_ended",
            "task_id": None,
            "payload": {"results": {"interactive-main": "succeeded", "child-a": "succeeded"}},
        }
    )
    s1.close()

    s2 = EventStore(t2_db)
    s2.append({"kind": "result", "task_id": "interactive-main", "payload": {"status": "succeeded"}})
    s2.close()

    endpoints = snapshot_event_positions(session)
    events, cursor = read_events_with_cursor(session, EventCursor(), max_positions=endpoints)
    assert len(events) == 3
    assert cursor.watermark == 3

    more, cursor2 = read_events_with_cursor(session, cursor, max_positions=endpoints)
    assert more == []
    assert cursor2 == cursor

    projected = read_status_events(session)
    historical_usage = [e for e in projected if e.get("_status_historical") is True]
    assert len(historical_usage) == 1
    assert any(e.get("task_id") == "child-a" and e.get("kind") == "result" for e in projected)


def test_supervisor_wire_validators_and_response_replay() -> None:
    events = [
        {
            "kind": "response_chunk",
            "task_id": "t1",
            "generation": 1,
            "request_id": "req-1",
            "payload": {"chunk_index": 0, "text": "hello ", "final": False},
        },
        {
            "kind": "response_chunk",
            "task_id": "t1",
            "generation": 1,
            "request_id": "req-1",
            "payload": {"chunk_index": 1, "text": "world", "final": True},
        },
        {
            "kind": "result",
            "task_id": "t1",
            "generation": 1,
            "request_id": "req-1",
            "payload": {
                "status": "succeeded",
                "response_chunk_count": 2,
                "response_bytes": len(b"hello world"),
            },
        },
    ]
    text, complete = reconstruct_response(events, "t1", 1, "req-1")
    assert text == "hello world"
    assert complete is True

    assert invalid_context_checkpoint_fields({"type": "context_checkpoint", "bogus": 1}) == [
        "bogus"
    ]
    assert "response" in invalid_result_envelope_fields({"status": "succeeded", "response": "raw"})
    assert "usage" in invalid_usage_event_fields({"usage": {"input_tokens": -5}})
    breakdown = bounded_metric_breakdown({"ok": 1, "bad": float("nan")})
    assert breakdown["ok"] == 1
    assert breakdown["bad"] is None
    assert breakdown["_truncated"] is True


def test_supervisor_plan_and_worktree_pure_helpers(tmp_path: Path) -> None:
    session = tmp_path / "session"
    session.mkdir()
    repo = tmp_path / "repo"
    repo.mkdir()

    spec = validate_plan_task(
        session,
        {
            "task_id": "root",
            "task": "implement feature",
            "repo": str(repo),
            "worktree_path": str(session / "wt-root"),
            "branch": "task/root",
            "authorized_providers": ["codex"],
        },
    )
    child = build_child_spec(
        session,
        spec,
        {
            "child_task_id": "c1",
            "kind": "feature",
            "spec": {"task": "subtask"},
        },
        parent_envelope={"summary": "parent"},
    )
    assert child["parent_task_id"] == "root"
    assert child["authorized_providers"] == ["codex"]

    with pytest.raises(ValueError, match="widen parent authorization"):
        build_child_spec(
            session,
            spec,
            {
                "child_task_id": "c2",
                "kind": "feature",
                "spec": {"task": "subtask", "authorized_providers": ["codex", "zai"]},
            },
            parent_envelope={},
        )

    assert PlanResult(results=(TaskResult("t1", "succeeded", 0),)).exit_code == 0
    assert status_line_is_fence("?? .cambium/gen") is True
    assert status_line_is_fence(" M src/app.py") is False
    assert porcelain_path("R  old.py -> new.py") == "new.py"
    clipped, truncated = bounded_salvage_diff(b"a" * 10)
    assert clipped == b"a" * 10 and truncated is False
    assert registered_worktree_paths(f"worktree {session}\0HEAD abc\0") == {session.resolve()}


# ---------------------------------------------------------------------------
# Layering invariants across src/cambium/supervisor*.py
# ---------------------------------------------------------------------------

_SRC_DIR = Path(supervisor_module.__file__).resolve().parent
# Lower layers first: a module may import only from layers listed before it.
_LAYERS = (
    "supervisor_plan",
    "supervisor_wire",
    "supervisor_worktree",
    "supervisor_children",
    "supervisor_merge",
    "supervisor_generation",
    "supervisor",
)


def _supervisor_sources() -> list[Path]:
    return sorted(_SRC_DIR.glob("supervisor*.py"))


def _imports(path: Path) -> list[tuple[str, str | None]]:
    """Every (absolute module, imported name) in a file, at any nesting depth."""
    found: list[tuple[str, str | None]] = []
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            found.extend((alias.name, None) for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            assert node.level <= 1, f"{path.name}:{node.lineno}: unexpected parent-relative import"
            module = node.module or ""
            if node.level:
                module = ".".join(part for part in ("cambium", module) if part)
            found.extend((module, alias.name) for alias in node.names)
    return found


def test_supervisor_modules_form_an_acyclic_layered_dag() -> None:
    sources = _supervisor_sources()
    assert {path.stem for path in sources} == set(_LAYERS)
    for path in sources:
        rank = _LAYERS.index(path.stem)
        for module, name in _imports(path):
            where = f"{path.name}: from {module} import {name}"
            targets = {module} if name is None else {module, f"{module}.{name}"}
            assert "cambium.worker" not in targets, where
            assert not any(
                target == "cambium.ui" or target.startswith("cambium.ui.") for target in targets
            ), where
            for target in targets:
                layer = target.removeprefix("cambium.")
                if layer in _LAYERS:
                    assert _LAYERS.index(layer) < rank, f"upward or cyclic import: {where}"
            if name is not None and module.removeprefix("cambium.") in _LAYERS:
                assert not name.startswith("_"), f"cross-module private import: {where}"


def test_supervisor_dispatch_uses_only_the_public_runtime_surface() -> None:
    tree = ast.parse((_SRC_DIR / "supervisor.py").read_text(encoding="utf-8"))
    private = [
        f"{node.lineno}: runtime.{node.attr}"
        for node in ast.walk(tree)
        if isinstance(node, ast.Attribute)
        and isinstance(node.value, ast.Name)
        and node.value.id == "runtime"
        and node.attr.startswith("_")
    ]
    assert private == []
    for path in _supervisor_sources():
        assert "noqa: C901" not in path.read_text(encoding="utf-8"), path.name


# ---------------------------------------------------------------------------
# Host wiring: every host field aliases the runtime's own state
# ---------------------------------------------------------------------------


def _root_spec(session: Path, repo: Path, **extra: Any) -> dict[str, Any]:
    session.mkdir(parents=True, exist_ok=True)
    repo.mkdir(parents=True, exist_ok=True)
    return validate_plan_task(
        session,
        {
            "task_id": "root",
            "task": "implement feature",
            "repo": str(repo),
            "worktree_path": str(session / "wt-root"),
            "branch": "task/root",
            **extra,
        },
    )


def _proposal(child_task_id: str = "c1") -> dict[str, Any]:
    return {
        "request_id": "wire-1",
        "parent_task_id": "root",
        "child_task_id": child_task_id,
        "kind": "feature",
        "spec": {"task": "subtask"},
    }


def _settled_runtime(
    session: Path, repo: Path, statuses: dict[str, str], **timeout: str
) -> PlanResult:
    """Record terminal ``TaskResult`` entries for one planned ``root`` plus dynamic children."""
    runtime = _Runtime(session, None, context_reuse=False)
    runtime.set_session_tasks([_root_spec(session, repo)])
    for task_id, status in statuses.items():
        runtime._results[task_id] = TaskResult(
            task_id=task_id,
            status=status,
            exit_code=0 if status == "succeeded" else 1,
            timeout_phase=timeout.get(task_id),
        )
    return runtime.plan_result()


def test_exit_code_ignores_failed_dynamic_child_recovered_by_root(tmp_path: Path) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    for child_status, phase, child_id in (("failed", None, "c1"), ("failed", "wall", "c2")):
        result = _settled_runtime(
            session,
            repo,
            {"root": "succeeded", child_id: child_status},
            **{child_id: phase} if phase else {},
        )
        assert result.exit_code == 0
        # The dynamic child stays observable in the aggregated results.
        assert [r.task_id for r in result.results] == ["root", child_id]
        assert [r.is_dynamic_child for r in result.results] == [False, True]
        assert result.results[1].status == "failed"


def test_exit_code_failed_root_is_not_rescued_by_succeeded_dynamic_child(tmp_path: Path) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    result = _settled_runtime(session, repo, {"root": "failed", "c1": "succeeded"})
    assert result.exit_code == EXIT_CODES["failed"]
    assert result.results[1].is_dynamic_child is True
    suspended = _settled_runtime(session, repo, {"root": "suspended", "c1": "succeeded"})
    assert suspended.exit_code == EXIT_CODES["suspended"]


def test_exit_code_dynamic_only_results_still_fail(tmp_path: Path) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    # No planned task recorded yet: fall back to every result rather than reporting success.
    result = _settled_runtime(session, repo, {"c1": "failed"})
    assert result.exit_code == EXIT_CODES["failed"]
    assert result.results[0].is_dynamic_child is True


def test_exit_code_static_plan_failure_is_failed(tmp_path: Path) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    runtime = _Runtime(session, None, context_reuse=False)
    runtime.set_session_tasks(
        [
            _root_spec(session, repo),
            _root_spec(session, repo, task_id="t2", worktree_path=str(session / "wt-t2")),
        ]
    )
    runtime._results["root"] = TaskResult(task_id="root", status="succeeded", exit_code=0)
    runtime._results["t2"] = TaskResult(task_id="t2", status="failed", exit_code=1)
    result = runtime.plan_result()
    assert [r.is_dynamic_child for r in result.results] == [False, False]
    assert result.exit_code == EXIT_CODES["failed"]
    runtime._results["t2"] = TaskResult(
        task_id="t2", status="failed", exit_code=EXIT_CODES["timeout"], timeout_phase="wall"
    )
    assert runtime.plan_result().exit_code == EXIT_CODES["timeout"]
    runtime._results["t2"] = TaskResult(
        task_id="t2", status="suspended", exit_code=EXIT_CODES["suspended"]
    )
    assert runtime.plan_result().exit_code == EXIT_CODES["suspended"]


def test_runtime_hosts_alias_runtime_state_and_callbacks(tmp_path: Path) -> None:
    runtime = _Runtime(tmp_path, None, resolver_child_enabled=True, resolver_max_attempts=2)
    runtime.set_session_tasks([{"task_id": "root"}])
    callbacks = {
        "emit": runtime.emit,
        "supervise_task": runtime.supervise_task,
        "next_rid": runtime._next_rid,
        "record_accepted_envelope": runtime._record_accepted_envelope,
    }
    for host in (runtime._child_host(), runtime._merge_host()):
        assert isinstance(host, ChildAdmissionHost | MergeHost)
        for field in fields(host):
            value = getattr(host, field.name)
            if field.name == "worktree_host":
                assert isinstance(value, WorktreeHost)
                assert value.session_tasks is runtime._session_tasks
                continue
            expected = callbacks.get(field.name, getattr(runtime, f"_{field.name}", None))
            assert value == expected, field.name
            if isinstance(value, dict | list | set):
                assert value is expected, field.name

    # The merge layer cannot assign the runtime's scalar; the callback does.
    envelope = {"status": "succeeded"}
    runtime._merge_host().record_accepted_envelope("root", envelope)
    assert runtime.last_envelope is envelope
    assert runtime.task_envelopes["root"] is envelope


# ---------------------------------------------------------------------------
# supervisor_children
# ---------------------------------------------------------------------------


def test_strict_envelope_and_apply_spread_are_pure() -> None:
    envelope = strict_envelope(
        {"parent_task_id": "root"},
        {
            "diff": "d" * 5000,
            "summary": "done",
            "commits": ["abc"],
            "files_changed": ["a.py", 7],
            "transcript": "must never travel upward",
        },
    )
    assert tuple(envelope) == (
        "parent_task_id",
        "unified_diff",
        "diff_truncated",
        "summary",
        "metric_score",
        "metric_breakdown",
        "commits",
        "files_changed",
        "status",
    )
    assert envelope["parent_task_id"] == "root"
    assert envelope["status"] == "failed"
    assert envelope["diff_truncated"] is True
    assert len(envelope["unified_diff"].encode("utf-8")) < 5000
    assert envelope["files_changed"] == ["a.py"]

    pinned = {"_provider_pinned": True, "assigned_provider": "codex"}
    apply_spread(pinned, "codex")
    assert pinned == {
        "_provider_pinned": True,
        "assigned_provider": "codex",
        "_supervisor_pinned_lane": True,
    }

    child = {
        "assigned_provider": "codex",
        "fanout_config": {"provider": "codex", "assigned_provider": "codex", "tier": "strong"},
    }
    apply_spread(child, "codex")
    assert child == {"fanout_config": {"tier": "strong"}, "spread_from_provider": "codex"}

    # The _Runtime delegator stays usable without any runtime state.
    unbound = {"assigned_provider": "zai"}
    object.__new__(_Runtime)._apply_spread(unbound, None)
    assert unbound == {}


def test_child_admission_validation_rejects_and_fences_private_base(tmp_path: Path) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    root = _root_spec(session, repo)
    runtime = _Runtime(session, None)
    runtime.set_session_tasks([root])
    host = runtime._child_host()
    assert session_spec(host.session_tasks, "root") is root
    assert session_spec(host.session_tasks, "missing") is None

    validated, rejection = validate_child_admission(
        host, root, _proposal(), {}, private_integration_base=None
    )
    assert validated is None
    assert rejection is not None and rejection[0] == "NoActiveTaskGroup"

    active = replace(host, task_group=asyncio.TaskGroup())
    validated, rejection = validate_child_admission(
        active, root, _proposal("root"), {}, private_integration_base=None
    )
    assert validated is None
    assert rejection is not None and rejection[0] == "DuplicateTaskError"

    validated, rejection = validate_child_admission(
        active, root, _proposal(), {}, private_integration_base="a" * 40
    )
    assert rejection is None and validated is not None
    child_spec, _prepared, budget_decision = validated
    assert budget_decision is None
    assert child_spec["task_id"] == "c1"
    assert child_spec["parent_task_id"] == "root"
    assert child_spec["base_commit"] == "a" * 40
    assert child_spec["_private_parent_integration"] is True
    # Validation alone admits nothing.
    assert [task["task_id"] for task in host.session_tasks] == ["root"]


def test_child_admission_rolls_back_when_the_durable_event_fails(tmp_path: Path) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    root = _root_spec(session, repo)
    runtime = _Runtime(session, None, context_reuse=False)
    runtime.set_session_tasks([root])
    emitted: list[str] = []

    async def failing_emit(kind: str, **payload: Any) -> None:
        emitted.append(kind)
        if kind == "child_admitted":
            raise RuntimeError("event store unavailable")

    async def never_supervised(spec: dict[str, Any]) -> None:
        raise AssertionError("a child must not spawn before its durable admission")

    async def scenario() -> list[tuple[str, str]]:
        host = replace(
            runtime._child_host(),
            task_group=asyncio.TaskGroup(),
            emit=failing_emit,
            supervise_task=never_supervised,
        )
        rejections: list[tuple[str, str]] = []
        with pytest.raises(RuntimeError, match="event store unavailable"):
            await admit_child(host, root, _proposal(), {}, rejections=rejections)
        return rejections

    rejections = asyncio.run(scenario())
    assert rejections == [("AdmissionPersistenceFailed", "event store unavailable")]
    assert emitted == ["child_admitted", "child_rejected"]
    assert [task["task_id"] for task in runtime._session_tasks] == ["root"]
    assert not runtime._child_completion and not runtime._child_parent
    assert not runtime._admitted_children.get("root")
    assert runtime._lane_changed.is_set()


def test_rollback_child_admission_clears_registration_and_releases_lane(tmp_path: Path) -> None:
    runtime = _Runtime(tmp_path, None)
    child_spec = {"task_id": "c1", "assigned_provider": "codex", "_lane_reserved": True}
    runtime.set_session_tasks([{"task_id": "root"}])
    runtime._session_tasks.append(
        {"task_id": "c1", "kind": "feature", "depends_on": ["root"], "spec": child_spec}
    )
    runtime._lanes["codex"] = LaneState(in_flight=1)

    async def scenario() -> asyncio.Future[dict[str, Any]]:
        completion: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        runtime._child_tasks["root"] = [completion]
        runtime._child_completion["c1"] = completion
        runtime._child_parent["c1"] = "root"
        runtime._admitted_children["root"] = ["c0", "c1"]
        rollback_child_admission(runtime._child_host(), "root", "c1", child_spec)
        return completion

    completion = asyncio.run(scenario())
    assert completion.cancelled()
    assert [task["task_id"] for task in runtime._session_tasks] == ["root"]
    assert runtime._child_tasks["root"] == []
    assert runtime._admitted_children["root"] == ["c0"]
    assert "c1" not in runtime._child_completion and "c1" not in runtime._child_parent
    assert runtime._lanes["codex"].in_flight == 0
    assert child_spec["_lane_reserved"] is False
    assert runtime._lane_changed.is_set()


def test_admitted_child_result_is_captured_published_and_resumed(tmp_path: Path) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    root = _root_spec(session, repo)
    events: list[dict[str, Any]] = []
    runtime = _Runtime(session, None, on_event=events.append, context_reuse=False)
    runtime.set_session_tasks([root])
    supervised: list[dict[str, Any]] = []

    async def record_supervised(spec: dict[str, Any]) -> None:
        supervised.append(spec)

    async def scenario() -> tuple[list[str], dict[str, Any]]:
        async with asyncio.TaskGroup() as tg:
            host = replace(runtime._child_host(), task_group=tg, supervise_task=record_supervised)
            admitted = await admit_child(host, root, _proposal(), {"summary": "parent"})
        child_spec = supervised[0]
        # A restarted generation supersedes the earlier provisional envelope.
        capture_child_result(host, child_spec, {"status": "failed"}, generation=1)
        capture_child_result(
            host,
            child_spec,
            {"status": "succeeded", "summary": "child done"},
            request_id="req-2",
            generation=2,
        )
        capture_child_result(host, root, {"status": "succeeded"}, generation=1)
        await complete_child(host, child_spec, cancelled=False)
        await complete_child(host, child_spec, cancelled=False)
        return admitted, await runtime._child_completion["c1"]

    admitted, resolved = asyncio.run(scenario())
    assert admitted == ["c1"]
    assert runtime._admitted_children == {"root": ["c1"]}
    assert resolved["status"] == "succeeded" and resolved["summary"] == "child done"
    assert runtime._child_envelopes == {"root": [resolved]}
    assert "root" not in runtime._child_result_by_task
    kinds = [event["kind"] for event in events]
    assert kinds == ["child_admitted", "child_result"]
    assert events[0]["request_id"] != "wire-1"
    assert events[1]["request_id"] == "req-2" and events[1]["generation"] == 2

    payload = child_results_for_resume(
        runtime._child_host(), "root", ["c1", "never-ran"], checkpoint_ref="ref", epoch=3
    )
    assert payload == runtime._child_results_for_resume(
        "root", ["c1", "never-ran"], checkpoint_ref="ref", epoch=3
    )
    assert payload["child_ids"] == ["c1", "never-ran"]
    assert [result["status"] for result in payload["child_results"]] == ["succeeded", "failed"]
    assert payload["child_results"][1]["summary"] == "child result missing"
    assert payload["child_usage"] == [None, None]
    assert payload["epoch"] == 3 and payload["workspace_changed"] is False


def test_take_generation_proposals_never_crosses_a_restart(tmp_path: Path) -> None:
    runtime = _Runtime(tmp_path, None)
    first, second = {"child_task_id": "a"}, {"child_task_id": "b"}
    runtime._pending_children["root"] = [(1, first), (2, second)]
    host = runtime._child_host()
    assert take_generation_proposals(host, "root", 1) == (first,)
    assert runtime._pending_children == {"root": [(2, second)]}
    assert take_generation_proposals(host, "root", 2) == (second,)
    assert runtime._pending_children == {}


# ---------------------------------------------------------------------------
# supervisor_merge
# ---------------------------------------------------------------------------


def test_resolver_policy_intent_and_spec_builder(tmp_path: Path) -> None:
    session, repo = tmp_path / "session", tmp_path / "repo"
    parent = _root_spec(session, repo)
    runtime = _Runtime(session, None, resolver_child_enabled=True, resolver_max_attempts=2)
    runtime.set_session_tasks([parent])
    host = runtime._merge_host()
    spec = {
        **parent,
        "task_id": "child",
        "task": "edit the parser",
        "branch": "task/child",
        "worktree_path": str(session / "wt-child"),
        "parent_task_id": "root",
        "resume": {"epoch": 1},
        "context_fork": {"checkpoint_ref": "ref"},
    }

    assert resolver_enabled_for(host, spec) is True
    assert resolver_enabled_for(host, {**spec, "resolver_child_enabled": False}) is False
    assert resolver_enabled_for(host, {**spec, "_resolver_child": True}) is False
    assert resolver_enabled_for(replace(host, resolver_child_enabled=False), spec) is False
    with pytest.raises(ValueError, match="resolver_child_enabled must be a boolean"):
        resolver_enabled_for(host, {**spec, "resolver_child_enabled": 1})
    assert resolver_attempt_limit(host, spec) == 2
    assert resolver_attempt_limit(host, {**spec, "resolver_max_attempts": 0}) == 0
    assert resolver_attempt_limit(host, {**spec, "resolver_attempts": 5}) == 5
    with pytest.raises(ValueError, match="resolver_max_attempts must be a non-negative int"):
        resolver_attempt_limit(host, {**spec, "resolver_max_attempts": -1})

    assert resolver_intent_summaries(host, spec, {"summary": "rewrote parser"}, "abc") == {
        "worker": "rewrote parser",
        "integration": "implement feature",
    }
    assert resolver_intent_summaries(host, {"branch": "task/x"}, None, "abc") == {
        "worker": "worker branch task/x",
        "integration": "integrate onto refs/heads/main at abc",
    }

    conflict = {
        "integration_head": "b" * 40,
        "conflicted_files": ["src/parser.py", 3],
        "diff_evidence": "<<<<<<< ours",
        "diff_truncated": True,
    }
    resolver = build_resolver_spec(
        host, spec, conflict, {"summary": "rewrote parser"}, attempt=1, max_attempts=2
    )
    assert resolver["task_id"].startswith("child-resolver-1-")
    assert resolver["kind"] == "resolver"
    assert resolver["base_commit"] == "b" * 40
    assert resolver["branch"].startswith("cambium-resolver/")
    assert Path(resolver["worktree_path"]).is_relative_to(
        (session / ".cambium" / "resolver-wt").resolve()
    )
    assert resolver["conflicted_files"] == ["src/parser.py"]
    assert resolver["diff_evidence"] == "<<<<<<< ours" and resolver["diff_truncated"] is True
    assert resolver["parent_task_id"] == "root"
    assert resolver["parent_envelope"]["summary"] == "rewrote parser"
    assert resolver["parent_intent_summaries"]["integration"] == "implement feature"
    assert resolver["_resolver_child"] is True
    assert resolver["_resolver_source_branch"] == "task/child"
    assert resolver["resolver_child_enabled"] is False
    assert resolver["resolver_max_attempts"] == 2
    assert "resume" not in resolver and "context_fork" not in resolver
    assert spec["resume"] == {"epoch": 1}

    with pytest.raises(ValueError, match="merge conflict has no integration head"):
        build_resolver_spec(host, spec, {}, None, attempt=1, max_attempts=2)


def test_prepare_resolver_worktree_seeds_two_parent_conflict(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    base_head = _init_git_repo(repo, {"shared.txt": "base\n"})
    subprocess.run(
        ["git", "-C", str(repo), "checkout", "-b", "task/child", base_head],
        check=True,
        capture_output=True,
    )
    (repo / "shared.txt").write_text("worker side\n", encoding="utf-8")
    subprocess.run(
        ["git", "-C", str(repo), "commit", "-am", "worker"], check=True, capture_output=True
    )
    subprocess.run(["git", "-C", str(repo), "checkout", "main"], check=True, capture_output=True)
    (repo / "shared.txt").write_text("main side\n", encoding="utf-8")
    subprocess.run(
        ["git", "-C", str(repo), "commit", "-am", "main"], check=True, capture_output=True
    )
    main_head = subprocess.check_output(
        ["git", "-C", str(repo), "rev-parse", "refs/heads/main"], text=True
    ).strip()

    session = tmp_path / "session"
    events: list[dict[str, Any]] = []
    runtime = _Runtime(session, None, on_event=events.append, resolver_child_enabled=True)
    child_spec = validate_plan_task(
        session,
        {
            "task_id": "child",
            "task": "update shared.txt",
            "repo": str(repo),
            "worktree_path": str(session / "wt-child"),
            "branch": "task/child",
        },
    )
    resolver_spec = build_resolver_spec(
        runtime._merge_host(),
        child_spec,
        {"integration_head": main_head, "conflicted_files": []},
        {"summary": "worker edit"},
        attempt=1,
        max_attempts=1,
    )

    async def scenario() -> None:
        await runtime._ensure_worktree(resolver_spec)
        await prepare_resolver_worktree(runtime._merge_host(), resolver_spec)

    asyncio.run(scenario())
    assert resolver_spec["_resolver_prepared"] is True
    assert resolver_spec["resolver_integration_head"] == main_head
    assert resolver_spec["conflicted_files"] == ["shared.txt"]
    assert "worker side" in resolver_spec["diff_evidence"]
    assert [event["kind"] for event in events if event["kind"] == "resolver_staging_prepared"] == [
        "resolver_staging_prepared"
    ]


def test_reconcile_recovers_a_durably_committed_publication(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    head = _init_git_repo(repo)
    session = tmp_path / "session"
    session.mkdir()
    store = EventStore(session / ".cambium" / "events.db")
    try:
        runtime = _Runtime(session, store)
        specs = [
            {"task_id": task_id, "repo": str(repo), "branch": f"task/{task_id}"}
            for task_id in ("published", "pending")
        ]

        async def scenario() -> None:
            await runtime.emit(
                "merge_committed", task_id="published", old="0" * 40, new=head, repo=str(repo)
            )
            await reconcile(runtime._merge_host(), specs)

        asyncio.run(scenario())
        assert runtime.results == {
            "published": TaskResult(
                task_id="published", status="succeeded", exit_code=0, merge_sha=head
            )
        }
        # The _Runtime delegator is idempotent over the same durable evidence.
        asyncio.run(runtime.reconcile(specs))
        assert set(runtime.results) == {"published"}
        kinds = [event["kind"] for event in store.events_after(0)]
        assert kinds == ["merge_committed"]
    finally:
        store.close()


def test_parent_join_invariant_checks_and_consumes_the_accepted_head(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    head = _init_git_repo(repo)
    events: list[dict[str, Any]] = []
    runtime = _Runtime(tmp_path / "session", None, on_event=events.append)
    parent = {"task_id": "root", "worktree_path": str(repo), "branch": "main"}

    async def scenario() -> list[bool]:
        host = runtime._merge_host()
        verdicts = [await assert_parent_join_invariant(host, parent, ["c1"], 1)]
        runtime._accepted_integration_heads["root"] = head
        verdicts.append(await assert_parent_join_invariant(host, parent, ["c1"], 1, consume=False))
        assert runtime._accepted_integration_heads == {"root": head}
        verdicts.append(await assert_parent_join_invariant(host, parent, ["c1"], 1))
        assert runtime._accepted_integration_heads == {}
        runtime._accepted_integration_heads["root"] = "f" * 40
        verdicts.append(await assert_parent_join_invariant(host, parent, ["c1", "c2"], 4))
        return verdicts

    assert asyncio.run(scenario()) == [True, True, True, False]
    assert runtime._accepted_integration_heads == {"root": "f" * 40}
    assert [event["kind"] for event in events] == ["join_invariant_failed"]
    failure = events[0]
    assert failure["task_id"] == "root" and failure["generation"] == 4
    assert failure["payload"]["reason"] == "parent_worktree_head_mismatch"
    assert failure["payload"]["parent_head"] == head
    assert failure["payload"]["expected_head"] == "f" * 40
    assert failure["payload"]["child_task_ids"] == ["c1", "c2"]


# ---------------------------------------------------------------------------
# _Runtime public dispatch surface
# ---------------------------------------------------------------------------


def test_runtime_public_dispatch_surface(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    runtime = _Runtime(tmp_path, None)

    async def scoped() -> None:
        tg = asyncio.TaskGroup()
        with runtime.task_group_scope(tg) as active:
            assert active is tg
            assert runtime._child_host().task_group is tg
            assert runtime._merge_host().task_group is tg
        assert runtime._child_host().task_group is None
        with pytest.raises(RuntimeError, match="boom"), runtime.task_group_scope(tg):
            raise RuntimeError("boom")
        assert runtime._merge_host().task_group is None

    asyncio.run(scoped())

    assert runtime.results == {}
    runtime.record_dependency_failed("leaf", "root")
    assert runtime.results["leaf"] == TaskResult(
        task_id="leaf", status="failed", exit_code=1, reason="dependency_failed:root"
    )
    assert runtime.results is runtime._results

    calls: list[tuple[Any, ...]] = []

    def record_preassign(specs: Any, debt: Any, lanes: Any, **options: Any) -> None:
        calls.append((specs, debt, lanes, options))

    monkeypatch.setattr(supervisor_module, "preassign_lanes", record_preassign)
    debt: dict[str, Any] = {}
    pending = {"task_id": "pending"}
    runtime.preassign_plan_lanes(
        [{"task_id": "leaf"}, pending],
        debt,
        provider_environment={"KEY": "value"},
        oauth_store=None,
    )
    assert len(calls) == 1
    specs, seen_debt, lanes, options = calls[0]
    assert specs == [pending] and specs[0] is pending
    assert seen_debt is debt and lanes is runtime._lanes
    assert options == {"provider_environment": {"KEY": "value"}, "oauth_store": None}


def test_adversarial_wave4_regressions(tmp_path: Path) -> None:
    from cambium import checkpoints as cp_mod
    from cambium import supervisor_generation as sg_mod
    from cambium import supervisor_worktree as sw_mod

    # 1. Tracked symlink inside removed directory passes _only_removed; untracked symlink fails.
    repo = tmp_path / "repo"
    (repo / "x" / "real").mkdir(parents=True)
    (repo / "x" / "real" / "f.txt").write_text("hi", encoding="utf-8")
    (repo / "x" / "link").symlink_to("real")
    assert sw_mod._only_removed(repo, repo / "x", frozenset({"x/real/f.txt", "x/link"})) is True
    assert sw_mod._only_removed(repo, repo / "x", frozenset({"x/real/f.txt"})) is False

    # 2. Legacy xhigh epoch cache_key remains fork-cache-compatible for openai_chat.
    epoch = {
        "cache_key": {
            "provider": "zai",
            "model": "glm-5.4",
            "cache_identity": "zai:glm-5.4",
            "protocol": "chat_completions",
            "reasoning_effort": "xhigh",
            "tools_sha256": cp_mod.provider_task_tools_hash(),
            "redacted": False,
            "provider_boundary": {"provider": "zai", "model": "glm-5.4"},
        }
    }
    child = {
        "fanout_config": {
            "model": "glm-5.4",
            "protocol": "chat_completions",
            "reasoning_effort": "high",
        }
    }
    assert cp_mod.fork_cache_compatible(child, epoch, frozenset({"zai"})) == (True, None)

    # 3. Second CancelledError during _cleanup_generation still cancels reader tasks.
    async def check_double_cancel() -> None:
        never_finishes = asyncio.Event()

        class FakeProc:
            async def wait(self) -> int:
                await never_finishes.wait()
                return 0

        class FakeIO:
            async def kill_worker(self, _proc: Any) -> None:
                return None

        class FakeHost:
            io = FakeIO()

        stdout_task = asyncio.create_task(never_finishes.wait())
        stderr_task = asyncio.create_task(never_finishes.wait())
        state = type(
            "FakeState",
            (),
            {
                "keep_alive": False,
                "proc": FakeProc(),
                "stdout_task": stdout_task,
                "stderr_task": stderr_task,
            },
        )()
        cleanup_task = asyncio.create_task(sg_mod._cleanup_generation(FakeHost(), state))  # type: ignore[arg-type]
        await asyncio.sleep(0)
        cleanup_task.cancel()
        await asyncio.sleep(0)
        cleanup_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await cleanup_task
        assert stdout_task.done() and stdout_task.cancelled()
        assert stderr_task.done() and stderr_task.cancelled()

    asyncio.run(check_double_cancel())
