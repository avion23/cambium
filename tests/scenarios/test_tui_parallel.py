"""FIFO turn coverage for queued interactive TUI prompts."""

from __future__ import annotations

import asyncio
import io
from pathlib import Path

from cambium import oneshot, tui
from cambium.oneshot import OneShotConfig
from cambium.supervisor import PlanResult, TaskResult


class _Tty(io.StringIO):
    def isatty(self) -> bool:
        return True


def test_queued_tui_prompts_run_as_successive_turns(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setenv("TERM", "xterm-256color")
    monkeypatch.setattr(oneshot, "preflight", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(oneshot, "admit_session", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(
        oneshot,
        "_resolve_provider",
        lambda config, _repo: (config, {}),
    )
    calls: list[tuple[Path, dict, dict]] = []

    async def fake_run_plan(session_dir, plan, on_event=None, **kwargs):
        calls.append((Path(session_dir), plan, kwargs))
        if len(calls) == 1:
            await asyncio.sleep(0.1)
        assert on_event is not None
        prompt = plan["tasks"][0]["task"]
        on_event(
            {
                "kind": "tool_output_delta",
                "task_id": plan["tasks"][0]["task_id"],
                "payload": {"tool": "read_batch", "delta": f"event-for-{prompt}\n"},
            }
        )
        return PlanResult(
            tuple(
                TaskResult(task_id=task["task_id"], status="succeeded", exit_code=0)
                for task in plan["tasks"]
            )
        )

    monkeypatch.setattr(oneshot.supervisor, "run_plan", fake_run_plan)
    source = _Tty("first\nsecond\nthird\n/exit\n")
    output = _Tty()

    code = asyncio.run(
        tui.run_tui(
            OneShotConfig(repo=tmp_path, session_root=tmp_path / "interactive", provider="test"),
            input_stream=source,
            output_stream=output,
            error_stream=io.StringIO(),
            max_workers=2,
        )
    )

    assert code == 0
    assert [len(plan["tasks"]) for _session, plan, _kwargs in calls] == [1, 1, 1]
    assert [plan["tasks"][0]["task"] for _session, plan, _kwargs in calls] == [
        "first",
        "second",
        "third",
    ]
    assert [session.name for session, _plan, _kwargs in calls] == [
        "turn-0001",
        "turn-0002",
        "turn-0003",
    ]
    assert all(kwargs["max_concurrent_tasks"] == 2 for _session, _plan, kwargs in calls)
    rendered = output.getvalue()
    assert "event-for-first" in rendered
    assert "event-for-second" in rendered
    assert "event-for-third" in rendered
