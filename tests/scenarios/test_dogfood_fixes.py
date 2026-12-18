"""Regression tests for dogfooding fixes (routing path, fallbacks, resume, prompts, monitor)."""

from __future__ import annotations

import argparse
import asyncio
import json
import sqlite3
from pathlib import Path

import pytest

from cambium import (
    cli,
    eval_harness,
    observability,
    oneshot,
    prompts,
    routing,
    schemas,
    supervisor_plan,
    worker_actions,
    worker_config,
)


def _write_events_db(db_path: Path, events: list[tuple[str, str, dict[str, object]]]) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(db_path)
    try:
        con.execute(
            "CREATE TABLE events ("
            "seq INTEGER PRIMARY KEY AUTOINCREMENT, "
            "kind TEXT NOT NULL, "
            "payload TEXT NOT NULL, "
            "ts REAL NOT NULL, "
            "monotonic_ms INTEGER NOT NULL, "
            "task_id TEXT, "
            "worker_id TEXT, "
            "generation INTEGER, "
            "request_id TEXT)"
        )
        for idx, (task_id, kind, payload) in enumerate(events, start=1):
            con.execute(
                "INSERT INTO events (kind, payload, ts, monotonic_ms, task_id, generation) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (kind, json.dumps(payload), 1000.0 + idx, idx * 100, task_id, 1),
            )
        con.commit()
    finally:
        con.close()


def test_routing_state_path_never_pollutes_target_repo(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    monkeypatch.delenv("CAMBIUM_ROUTING_STATE", raising=False)
    config = oneshot.OneShotConfig(prompt="audit", repo=repo)
    resolved = oneshot.routing_state_path(config, repo)
    assert resolved == routing.DEFAULT_ROUTING_STATE_PATH
    assert not str(resolved).startswith(str(repo))

    env_target = tmp_path / "state" / "routing.json"
    monkeypatch.setenv("CAMBIUM_ROUTING_STATE", str(env_target))
    assert oneshot.routing_state_path(config, repo) == env_target.resolve()


def test_inspect_session_counts_fallback_transitions_not_sticky_turns(tmp_path: Path) -> None:
    session_dir = tmp_path / "sess"
    events: list[tuple[str, str, dict[str, object]]] = [
        ("oneshot", "task_assigned", {}),
        ("oneshot", "usage_event", {"call_kind": "agent", "provider": "zai", "model": "glm-5.4"}),
    ]
    for turn in range(1, 6):
        events.append(
            (
                "oneshot",
                "usage_event",
                {
                    "turn": turn,
                    "call_kind": "agent",
                    "provider": "codex",
                    "model": "gpt-6-luna",
                    "fell_back_from": "zai",
                    "usage": {"prompt_tokens": 100, "completion_tokens": 20},
                },
            )
        )
    events.append(
        (
            "oneshot",
            "usage_event",
            {
                "turn": 6,
                "call_kind": "agent",
                "provider": "opencode-go",
                "model": "deepseek-v4-flash",
                "fell_back_from": "codex",
                "usage": {"prompt_tokens": 100, "completion_tokens": 20},
            },
        )
    )
    _write_events_db(session_dir / ".cambium" / "events.db", events)
    metrics = eval_harness.inspect_session(session_dir)
    assert metrics["fallbacks"] == 2


def test_monitor_projection_transitions_from_suspended_to_running_on_resume() -> None:
    projection = observability.ObservabilityState()
    projection.apply({"kind": "task_assigned", "task_id": "oneshot", "payload": {}})
    projection.apply(
        {
            "kind": "session_ended",
            "payload": {"session_status": "suspended", "results": {"oneshot": "suspended"}},
        }
    )
    assert projection.snapshot().session_status == "suspended"

    projection.apply({"kind": "worktree_salvaged", "task_id": "oneshot", "payload": {"bytes": 0}})
    assert projection.snapshot().session_status == "suspended"

    projection.apply({"kind": "spawned", "task_id": "oneshot", "payload": {}})
    assert projection.snapshot().session_status == "running"


def test_pinned_provider_fallback_emits_stderr_warning(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    session_dir = tmp_path / "sess"
    session_dir.mkdir()
    entry = supervisor_plan.TaskResult(
        task_id="oneshot",
        status="succeeded",
        exit_code=0,
        summary="Audit report body.",
        provider="codex",
        fell_back_from="zai",
    )
    fake_result = supervisor_plan.PlanResult(results=(entry,))

    async def fake_run_oneshot(_config: object) -> object:
        return fake_result

    monkeypatch.setattr(oneshot, "run_oneshot", fake_run_oneshot)
    args = argparse.Namespace(
        prompt="audit",
        repo=str(tmp_path),
        session_dir=str(session_dir),
        provider="zai:glm-5.4",
        model=None,
        reasoning_effort=None,
        max_wall_s=None,
        max_tokens=None,
        max_turns=None,
        max_restarts=1,
        max_workers=0,
        json=False,
    )
    code = asyncio.run(cli._run_oneshot(args))
    assert code == 0
    captured = capsys.readouterr()
    assert "WARNING: pinned provider 'zai' fell back to 'codex'" in captured.err
    assert "Audit report body." in captured.out


def test_session_resume_supports_json_and_prints_summary(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    session_dir = tmp_path / "sess"
    session_dir.mkdir()
    (session_dir / "plan.json").write_text('{"tasks": []}\n', encoding="utf-8")
    (session_dir / ".cambium").mkdir()
    (session_dir / ".cambium" / "result.json").write_text(
        json.dumps(
            {
                "status": "done",
                "exit_code": 0,
                "summary": "Full audit findings here.",
                "session_id": str(session_dir),
            }
        )
        + "\n",
        encoding="utf-8",
    )
    entry = supervisor_plan.TaskResult(
        task_id="oneshot",
        status="succeeded",
        exit_code=0,
        summary="Full audit findings here.",
    )
    fake_plan_result = supervisor_plan.PlanResult(results=(entry,))

    async def fake_run_plan(*_a: object, **_k: object) -> object:
        return fake_plan_result

    from cambium import supervisor

    monkeypatch.setattr(supervisor, "run_plan", fake_run_plan)
    monkeypatch.setattr(cli, "_resume_provider_environment", lambda _plan: {})

    args_text = argparse.Namespace(session_dir=None, session_id=str(session_dir), json=False)
    assert cli._run_session_resume(args_text) == 0
    out_text = capsys.readouterr().out
    assert "Full audit findings here." in out_text

    args_json = argparse.Namespace(session_dir=None, session_id=str(session_dir), json=True)
    assert cli._run_session_resume(args_json) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["exit_code"] == 0
    assert payload["summary"] == "Full audit findings here."


def test_finish_prompt_and_threshold_preserve_read_only_reports() -> None:
    assert worker_config.MAX_TRANSCRIPT_CHARS == 240_000
    assert (
        "read-only audits, reviews, or questions"
        in schemas.FINISH_ACTION_SCHEMA["properties"]["summary"]["description"]
    )
    assert "read-only audits/reviews" in prompts._ACTION_PROTOCOL_BODY
    assert "read-only audits, reviews, or questions" in worker_actions.FINAL_SYNTHESIS_DIRECTIVE
