"""Real tool evidence/redaction, served summary calls, budgets and cancellation."""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys
import threading
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from cambium import worker
from cambium.branch_history import query_branch_history
from cambium.diffundo import (
    ProviderTier,
)
from cambium.fencing import write_generation
from cambium.redact import Redactor
from cambium.store import EventStore
from cambium.supervisor import _Runtime


class _FakeWriter:
    def __init__(self) -> None:
        self.lines: list[bytes] = []

    def write(self, data: bytes) -> None:
        self.lines.append(data)

    async def drain(self) -> None:
        pass

    def messages(self) -> list[dict[str, Any]]:
        return [json.loads(line) for line in self.lines if line.strip()]


class _FakeCallResult:
    def __init__(
        self,
        content: str,
        *,
        model: str = "loopback-model",
        usage: dict[str, int] | None = None,
        provider: str = "loopback-provider",
        latency_s: float = 0.01,
        fell_back_from: str | None = None,
    ) -> None:
        self.content = content
        self.model = model
        self.usage = usage or {"prompt_tokens": 7, "completion_tokens": 3, "total_tokens": 10}
        self.provider = provider
        self.latency_s = latency_s
        self.estimated_cost_usd = 0.0
        self.retry_after_s: float | None = None
        self.request_rate_status: str | None = None
        self.account_quota_owner: str | None = None
        self.prompt_prefix_bytes: int | None = None
        self.provider_cache_hit: bool | None = None
        self.fell_back_from = fell_back_from


class _ScriptedRouter:
    def declared_model(self, name: str) -> str:
        return ""

    def __init__(self, responses: list[str]) -> None:
        self.responses = list(responses)
        self.prompts: list[dict[str, Any]] = []

    async def call(
        self,
        tier: ProviderTier,
        prompt: dict[str, Any],
        *,
        model: str | None = None,
        budget_usd: float | None = None,
        allow_model_substitution: bool = False,
    ) -> _FakeCallResult:
        self.prompts.append(prompt)
        if not self.responses:
            raise AssertionError("router call with no scripted response")
        return _FakeCallResult(self.responses.pop(0))


class _SummaryFlushRouter:
    """Router double that requires substitution authorization for summaries."""

    def __init__(
        self,
        *,
        all_providers_dead: bool = False,
        malformed_summaries: int = 0,
        responses: list[str] | None = None,
    ) -> None:
        self.all_providers_dead = all_providers_dead
        self.malformed_summaries = malformed_summaries
        self.responses = (
            list(responses)
            if responses is not None
            else ['{"type":"finish","summary":"done","objective_met":true}']
        )
        self.prompts: list[dict[str, Any]] = []
        self.max_call_budget_s: list[float | None] = []

    def declared_model(self, name: str) -> str:
        return ""

    async def call(
        self,
        tier: ProviderTier,
        prompt: dict[str, Any],
        *,
        model: str | None = None,
        budget_usd: float | None = None,
        allow_model_substitution: bool = False,
        max_call_budget_s: float | None = None,
    ) -> _FakeCallResult:
        del tier, model, budget_usd
        self.prompts.append(prompt)
        self.max_call_budget_s.append(max_call_budget_s)
        messages = prompt.get("messages")
        control_content = None
        if isinstance(messages, list):
            for message in reversed(messages):
                if (
                    isinstance(message, dict)
                    and isinstance(message.get("content"), str)
                    and message["content"].startswith("<cambium-summary-control>\n")
                ):
                    control_content = message["content"]
                    break
        if control_content is not None:
            if not allow_model_substitution:
                raise AssertionError("summary calls must authorize model substitution")
            if self.all_providers_dead:
                raise RuntimeError("all summary providers failed")
            if self.malformed_summaries:
                self.malformed_summaries -= 1
                return _FakeCallResult(
                    "{}{}",
                    model="healthy-model",
                    provider="healthy-substitute",
                    fell_back_from="dead-primary",
                )
            control = json.loads(
                control_content.removeprefix("<cambium-summary-control>\n").removesuffix(
                    "\n</cambium-summary-control>"
                )
            )
            summary = {
                "type": "summary_entry",
                "sequence": control["sequence"],
                "source_sha256": control["source_sha256"],
                "source_message_count": control["source_message_count"],
                "through_turn": control["through_turn"],
                "objective": "preserve the current coding objective",
                "outcome": "captured the completed work segment",
                "decisions_added": [],
                "decisions_superseded": [],
                "facts_added": [],
                "facts_invalidated": [],
                "files_and_symbols_changed": [],
                "verification_results": [],
                "relevant_failed_approaches": [],
                "open_items": [],
            }
            return _FakeCallResult(
                json.dumps(summary, sort_keys=True, separators=(",", ":")),
                model="healthy-model",
                provider="healthy-substitute",
                fell_back_from="dead-primary",
            )
        if not self.responses:
            raise AssertionError("router call with no scripted response")
        return _FakeCallResult(
            self.responses.pop(0),
            model="dead-model",
            provider="dead-primary",
        )


def _make_worktree(repo: Path, branch: str = "agent-loop") -> Path:
    repo.mkdir(parents=True)
    subprocess.run(["git", "init", "-b", "main", str(repo)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "agent-loop-test"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "agent-loop@test"], check=True)
    (repo / "alpha.txt").write_text("alpha-content\n", encoding="utf-8")
    (repo / "beta.txt").write_text("beta-content\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "-A"], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo), "commit", "-m", "initial"], check=True, capture_output=True
    )
    worktree = repo.parent / "wt"
    subprocess.run(
        ["git", "-C", str(repo), "worktree", "add", "-b", branch, str(worktree), "main"],
        check=True,
        capture_output=True,
    )
    write_generation(worktree, 1)
    return worktree


def _agent_config(worktree: Path, **overrides: Any) -> worker.AgentConfig:
    values: dict[str, Any] = dict(
        task_id="loop-agent",
        generation=1,
        task="read the files and finish",
        worktree=worktree,
        base_commit=None,
        fanout_config={},
        max_turns=10,
        max_tokens=200_000,
        shell_permission=True,
        network_permission=False,
        heartbeat_interval_s=0.05,
        max_wall_s=60.0,
        checkpoint_root=None,
    )
    values.update(overrides)
    return worker.AgentConfig(**values)


async def _drive_loop(
    config: worker.AgentConfig,
    worktree: Path,
    router: _ScriptedRouter,
    writer: _FakeWriter | None = None,
    run_request_id: str | None = None,
) -> dict[str, Any]:
    return await worker._run_agent_loop(
        config=config,
        router=router,  # type: ignore[arg-type]  # duck-typed Diffundo
        tier=ProviderTier.FAST,
        model="loopback-model",
        worktree=worktree,
        writer=writer,  # type: ignore[arg-type]
        stop=threading.Event(),
        progress=worker.AgentProgress(),
        run_request_id=run_request_id,
    )


async def _persist_loop_history(session: Path, writer: _FakeWriter) -> None:
    """Persist actual worker messages through their supervisor event handlers."""
    store = EventStore(session / ".cambium" / "events.db")

    async def emit(kind: str, **payload: Any) -> None:
        store.append(
            {
                "kind": kind,
                "payload": payload,
                "task_id": payload.get("task_id"),
                "generation": payload.get("generation"),
            }
        )

    runtime = cast(Any, SimpleNamespace(emit=emit))
    state = cast(Any, SimpleNamespace(task_id="loop-agent", generation=1, turn=0))
    try:
        for message in writer.messages():
            if message["type"] == "tool_event":
                await _Runtime._handle_tool_or_pong_message(runtime, state, message)
            elif message["type"] == "checkpoint":
                await _Runtime._handle_checkpoint_message(runtime, state, message)
    finally:
        store.close()


@pytest.mark.parametrize("timeout", [False, True])
def test_failed_shell_diagnostics_survive_request_checkpoint_and_history(
    tmp_path: Path, timeout: bool
) -> None:
    worktree = _make_worktree(tmp_path / "repo")
    diagnostic = "FAILED test_add: expected2 got3"
    (worktree / "check.py").write_text(
        f"import sys,time\nprint({diagnostic!r}, flush=True)\n"
        "print('assertion stderr detail', file=sys.stderr, flush=True)\n"
        + ("time.sleep(5)\n" if timeout else "sys.exit(1)\n")
    )
    config = _agent_config(worktree, checkpoint_root=tmp_path / ".cambium/checkpoints")
    router = _ScriptedRouter(
        [
            json.dumps(
                {
                    "name": "run_shell",
                    "arguments": {"cmd": [sys.executable, "check.py"], "timeout_s": 1},
                }
            ),
            '{"type":"finish","summary":"check failed","objective_met":false}',
        ]
    )
    writer = _FakeWriter()
    asyncio.run(_drive_loop(config, worktree, router, writer))
    asyncio.run(_persist_loop_history(tmp_path, writer))

    error = "run_shell timed out after 1s" if timeout else "run_shell exited with status 1"
    checkpoint = (tmp_path / ".cambium/checkpoints/loop-agent/turn-001.json").read_text()
    history = query_branch_history(tmp_path, {"action": "tool", "ref": "tool:loop-agent:1:1:0"})
    transcript = query_branch_history(tmp_path, {"action": "transcript", "task_id": "loop-agent"})
    for text in (json.dumps(router.prompts[1]), checkpoint, history, transcript):
        assert diagnostic in text
        assert "assertion stderr detail" in text
        assert error in text
    assert not list((tmp_path / ".cambium/spill").glob("*.txt"))


@pytest.mark.parametrize("parallel", [False, True])
def test_session_redactor_reaches_shell_spills_and_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, parallel: bool
) -> None:
    worktree = _make_worktree(tmp_path / "repo")
    monkeypatch.setenv("CAMBIUM_SESSION_ID", str(tmp_path))
    marker = "SYNTHETIC-REGISTERED-ONLY-93827"
    assert Redactor().redact(marker) == marker
    redactor = Redactor(secret_values=[marker])
    (worktree / "emit_check.py").write_text(
        "import unittest\nclass Check(unittest.TestCase):\n"
        f" def test_output(self):\n  print('head ' + {marker!r})\n"
        f"  print('z'*18000)\n  print('tail ' + {marker!r})\n"
    )
    config = _agent_config(
        worktree, checkpoint_root=tmp_path / ".cambium/checkpoints", redactor=redactor
    )
    call = {
        "name": "run_shell",
        "arguments": {
            "cmd": [sys.executable, "-m", "unittest", "emit_check"],
            "parallel": parallel,
        },
    }
    writer = _FakeWriter()

    class HistoryRouter(_ScriptedRouter):
        async def call(
            self,
            tier: ProviderTier,
            prompt: dict[str, Any],
            *,
            model: str | None = None,
            budget_usd: float | None = None,
            allow_model_substitution: bool = False,
        ) -> _FakeCallResult:
            if len(self.prompts) == 1:
                await _persist_loop_history(tmp_path, writer)
                # Legacy checkpoints may contain unredacted registered values.
                path = tmp_path / ".cambium/checkpoints/loop-agent/turn-001.json"
                payload = json.loads(path.read_text())
                observation = next(
                    message
                    for message in payload["transcript"]
                    if message["content"].startswith("tool run_shell")
                )
                observation["content"] = observation["content"].replace(
                    "\n", f"\nlegacy evidence: {marker}\n", 1
                )
                path.write_text(json.dumps(payload))
            return await super().call(
                tier,
                prompt,
                model=model,
                budget_usd=budget_usd,
                allow_model_substitution=allow_model_substitution,
            )

    router = HistoryRouter(
        [
            json.dumps({"type": "tool_call", "calls": [call, call] if parallel else [call]}),
            json.dumps(
                {
                    "name": "branch_history",
                    "arguments": {"action": "tool", "ref": "tool:loop-agent:1:1:0"},
                }
            ),
            '{"type":"finish","summary":"evidence retrieved","objective_met":true}',
        ]
    )
    outcome = asyncio.run(_drive_loop(config, worktree, router, writer))

    assert outcome["status"] == "succeeded", outcome
    artifacts = list((tmp_path / ".cambium/spill").glob("*.txt"))
    assert len(artifacts) == (2 if parallel else 1)
    for artifact in artifacts:
        raw = artifact.read_bytes()
        assert marker.encode() not in raw
        assert b"head ***" in raw and b"tail ***" in raw
    for prompt in router.prompts[1:]:
        assert marker not in json.dumps(prompt)
    history_observation = next(
        message["content"]
        for message in router.prompts[2]["messages"]
        if message["content"].startswith("tool branch_history")
    )
    assert "tool branch_history ok=True" in history_observation
    assert "legacy evidence: ***" in history_observation
    assert "tool_output_artifact:" in history_observation


def test_summary_retry_records_every_served_call(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    worktree = _make_worktree(repo)
    config = _agent_config(
        worktree,
        context_reuse=True,
        rolling_compact=True,
        rolling_compact_threshold_high=1,
        checkpoint_root=tmp_path / "checkpoints",
        max_turns=10,
    )
    writer = _FakeWriter()
    router = _SummaryFlushRouter(
        malformed_summaries=2,
        responses=[
            '{"type":"tool_call","name":"read_batch","arguments":{"paths":["alpha.txt"]}}',
            '{"type":"finish","summary":"done","objective_met":true}',
        ],
    )

    outcome = asyncio.run(
        _drive_loop(config, worktree, router, writer, "summary-usage")  # type: ignore[arg-type]
    )

    assert outcome["status"] == "succeeded"

    def _is_summary_prompt(prompt: dict[str, Any]) -> bool:
        messages = prompt.get("messages")
        if not isinstance(messages, list):
            return False
        return any(
            isinstance(message, dict)
            and isinstance(message.get("content"), str)
            and message["content"].startswith("<cambium-summary-control>\n")
            for message in messages
        )

    summary_calls = sum(1 for prompt in router.prompts if _is_summary_prompt(prompt))
    usage_events = [message for message in writer.messages() if message["type"] == "usage_event"]
    summary_usage_events = [event for event in usage_events if event.get("call_kind") == "summary"]

    # The malformed first summary response is served and then retried; both
    # attempts were paid for, so both must be recorded exactly once.
    assert summary_calls == 2
    assert len(summary_usage_events) == summary_calls
    assert len(usage_events) == len(router.prompts)
    deferred = [
        message for message in writer.messages() if message["type"] == "compaction_deferred"
    ]
    assert deferred == [
        {
            "type": "compaction_deferred",
            "request_id": "summary-usage",
            "task_id": "loop-agent",
            "generation": 1,
            "epoch": 1,
            "reason": "summary response must be exactly one JSON object",
        }
    ]
    assert not any(message["type"] == "compaction_failed" for message in writer.messages())


# ---------------------------------------------------------------------------
# Direct tool action reaches completion without a plan-only turn
# ---------------------------------------------------------------------------


def test_three_turn_budget_allows_edit_verify_finish(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    worktree = _make_worktree(repo)
    config = _agent_config(worktree, max_turns=3)
    router = _ScriptedRouter(
        [
            json.dumps(
                {
                    "type": "tool_call",
                    "name": "write_file",
                    "arguments": {"path": "alpha.txt", "content": "changed"},
                }
            ),
            json.dumps(
                {
                    "type": "tool_call",
                    "name": "run_shell",
                    "arguments": {
                        "cmd": [
                            "python3",
                            "-c",
                            "from pathlib import Path; "
                            "assert Path('alpha.txt').read_text() == 'changed'",
                        ]
                    },
                }
            ),
            '{"type":"finish","summary":"changed and verified alpha.txt","objective_met":true}',
        ]
    )

    outcome = asyncio.run(_drive_loop(config, worktree, router))

    assert outcome["status"] == "succeeded"
    assert outcome["failure_reason"] is None
    assert len(router.prompts) == 3
    assert not any(
        message.get("content") == worker.FINAL_SYNTHESIS_DIRECTIVE
        for prompt in router.prompts[:2]
        for message in prompt["messages"]
    )
    assert any(
        message.get("content") == worker.FINAL_SYNTHESIS_DIRECTIVE
        for message in router.prompts[2]["messages"]
    )


def test_cancellation_mid_batch_persists_remaining_calls_as_unexecuted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "repo"
    worktree = _make_worktree(repo)
    checkpoint_root = tmp_path / "checkpoints"
    config = _agent_config(worktree, checkpoint_root=checkpoint_root)
    stop = threading.Event()
    calls: list[str] = []

    async def run_tool(name: str, _arguments: dict[str, Any], _ctx: Any) -> worker.ToolResult:
        calls.append(name)
        stop.set()
        return worker.ToolResult(ok=True, output="first result", duration_ms=1)

    monkeypatch.setattr(worker, "run_tool", run_tool)
    router = _ScriptedRouter(
        [
            json.dumps(
                {
                    "type": "tool_call",
                    "calls": [
                        {"name": "write_file", "arguments": {"path": "one", "content": "1"}},
                        {"name": "write_file", "arguments": {"path": "two", "content": "2"}},
                        {"name": "run_shell", "arguments": {"cmd": ["echo", "three"]}},
                    ],
                }
            )
        ]
    )
    writer = _FakeWriter()

    outcome = asyncio.run(
        worker._run_agent_loop(
            config=config,
            router=router,  # type: ignore[arg-type]
            tier=ProviderTier.FAST,
            model="loopback-model",
            worktree=worktree,
            writer=writer,  # type: ignore[arg-type]
            stop=stop,
            progress=worker.AgentProgress(),
        )
    )

    assert outcome["status"] == "cancelled"
    assert outcome["turn"] == 0
    assert calls == ["write_file"]
    assert [message["content"] for message in outcome["transcript"][-3:]] == [
        "tool write_file ok=True\nfirst result",
        "not executed: batch cancelled",
        "not executed: batch cancelled",
    ]
    checkpoint = checkpoint_root / "loop-agent" / "turn-001.json"
    assert checkpoint.exists()
    persisted = json.loads(checkpoint.read_text(encoding="utf-8"))
    assert persisted["transcript"] == outcome["transcript"]
    tool_events = [message for message in writer.messages() if message["type"] == "tool_event"]
    assert len(tool_events) == 1
    assert tool_events[0]["batch_index"] == 0


# ---------------------------------------------------------------------------
# Transcript summarization (pure function)
# ---------------------------------------------------------------------------


def test_agent_loop_bounds_transcript_before_every_provider_call(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    worktree = _make_worktree(repo)
    (worktree / "large.txt").write_text("x" * 20_000, encoding="utf-8")
    budget = 5_000
    config = replace(_agent_config(worktree, max_turns=20), max_transcript_chars=budget)
    # Distinct contents keep every action novel while still growing the
    # transcript past the budget.
    for index in range(8):
        (worktree / f"large{index}.txt").write_text(
            f"file-{index}\n" + "x" * 20_000, encoding="utf-8"
        )
    router = _ScriptedRouter(
        ['{"type":"tool_call","name":"read_batch","arguments":{"paths":["large0.txt"]}}']
        + [
            '{"type":"tool_call","name":"read_batch","arguments":{"paths":'
            f'["large{index}.txt"]}}}}'
            for index in range(7)
        ]
        + ['{"type":"finish","summary":"bounded transcript","objective_met":true}']
    )

    outcome = asyncio.run(_drive_loop(config, worktree, router))

    assert outcome["status"] == "succeeded"
    assert len(router.prompts) == 9
    for prompt in router.prompts:
        transcript = prompt["messages"][1:]
        # The task text is fixed user-role data added at build time; the
        # budget bounds the growing transcript, not the static task block.
        if transcript and transcript[0].get("content", "").startswith("<cambium-task>"):
            transcript = transcript[1:]
        if transcript and transcript[-1].get("content") in {"Begin.", "Continue."}:
            transcript = transcript[:-1]
        if transcript and str(transcript[-1].get("content", "")).startswith("<cambium-loop-state>"):
            transcript = transcript[:-1]
        assert worker._transcript_chars(transcript) <= budget


# ---------------------------------------------------------------------------
# Feedback loop: lint diagnostics from write_file reach the transcript
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Heartbeat drain: _run_task does not block on a heartbeat that sleeps long
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Publish scan: incidental cache/build artifacts never block or enter the commit
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Tool progress delivery: a backpressured consumer never blocks or fails
# the tool, and the newest tail is always the last emitted delta
# ---------------------------------------------------------------------------
