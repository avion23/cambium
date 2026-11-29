"""Focused seam and regression tests for carved supervisor lower-layer modules."""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
from pathlib import Path

import pytest

from cambium.event_replay import (
    EventCursor,
    read_events_with_cursor,
    read_status_events,
    snapshot_event_positions,
)
from cambium.store import EventStore
from cambium.supervisor import _Runtime, reject_reused_session, run_plan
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
    return subprocess.check_output(
        ["git", "-C", str(repo), "rev-parse", "HEAD"], text=True
    ).strip()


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
