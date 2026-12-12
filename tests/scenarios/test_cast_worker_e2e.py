"""End-to-end tests for Wave 3A worker CAST lifecycle, fork/delegate, and accounting."""

from __future__ import annotations

import asyncio
import json
import subprocess
import threading
import time
from collections.abc import Mapping
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

import cambium.checkpoints as cp_mod
import cambium.worker as worker
import cambium.worker_actions as worker_actions
import cambium.worker_context as worker_context
import cambium.worker_wire as worker_wire
from cambium.context_policy import CastLineage, CastPauseReason, CastPhase, CastPolicy
from cambium.diffundo import CallResult, ProviderTier
from cambium.fencing import write_generation
from cambium.summary_trunk import (
    SummaryEntry,
    append_summary_entry,
    partition_summary_trunk,
    raw_tail_sha256,
)
from cambium.worker_config import AgentConfig


class _FakeWriter:
    def __init__(self) -> None:
        self.lines: list[bytes] = []

    def write(self, data: bytes) -> None:
        self.lines.append(data)

    async def drain(self) -> None:
        return None

    def messages(self) -> list[dict[str, Any]]:
        return [json.loads(line.decode("utf-8")) for line in self.lines]


class _ScriptedRouter:
    """Minimal duck-typed router for deterministic worker loop tests."""

    def __init__(
        self,
        responses: list[str],
        *,
        summary_responses: list[str] | None = None,
        provider: str = "loopback",
        model: str = "loopback-model",
        usage: dict[str, int] | None = None,
        summary_usage: dict[str, int] | None = None,
        fell_back_from: str | None = None,
        context_window: int | None = None,
        providers_snapshot: tuple[Any, ...] | None = None,
        fail_summary: Exception | None = None,
    ) -> None:
        self._responses = list(responses)
        self._summary_responses = list(summary_responses or [])
        self.provider = provider
        self.model = model
        self.usage = usage or {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}
        self.summary_usage = summary_usage or {
            "prompt_tokens": 10,
            "completion_tokens": 5,
            "total_tokens": 15,
        }
        self.fell_back_from = fell_back_from
        if context_window is not None:
            self.context_window = context_window
        self._providers_snapshot = providers_snapshot
        self._fail_summary = fail_summary
        self.prompts: list[dict[str, Any]] = []
        self.summary_prompts: list[dict[str, Any]] = []
        self.bound_calls: list[dict[str, Any]] = []
        self.cache_identity = "cid-initial"
        self.rotations = 0
        self.provider_lease: Any = None

    def declared_model(self, provider: str) -> str:
        return self.model if provider == self.provider else ""

    def bind_provider(
        self,
        provider: str,
        model: str,
        *,
        root_task_id: str = "",
        cache_identity: str = "",
        strict_pin: bool = False,
    ) -> None:
        self.bound_calls.append(
            {
                "provider": provider,
                "model": model,
                "root_task_id": root_task_id,
                "cache_identity": cache_identity,
                "strict_pin": strict_pin,
            }
        )
        self.cache_identity = cache_identity or self.cache_identity
        self.provider_lease = SimpleNamespace(
            provider=provider, model=model, cache_identity=self.cache_identity
        )

    def rotate_cache_identity(self, *, cache_identity: str | None = None) -> None:
        self.rotations += 1
        self.cache_identity = cache_identity or f"cid-rot-{self.rotations}"
        if self.provider_lease is not None:
            self.provider_lease = replace(self.provider_lease, cache_identity=self.cache_identity)

    def router_config_snapshot(self) -> Any:
        if self._providers_snapshot is None:
            return SimpleNamespace(providers=())
        return SimpleNamespace(providers=self._providers_snapshot)

    async def call(
        self,
        tier: ProviderTier,
        prompt: dict[str, Any],
        *,
        model: str | None = None,
        **kwargs: Any,
    ) -> CallResult:
        del kwargs
        self.prompts.append(prompt)
        if not self._responses:
            raise AssertionError("unexpected extra agent provider call")
        content = self._responses.pop(0)
        return CallResult(
            content=content,
            provider=self.provider,
            model=model or self.model,
            tier=tier,
            usage=dict(self.usage),
            estimated_cost_usd=0.0,
            latency_s=0.01,
            fell_back_from=self.fell_back_from,
        )

    async def summary_call(
        self,
        tier: ProviderTier,
        prompt: dict[str, Any],
        *,
        model: str | None = None,
        **kwargs: Any,
    ) -> CallResult:
        del kwargs
        self.summary_prompts.append(prompt)
        if self._fail_summary is not None:
            raise self._fail_summary
        content = (
            self._summary_responses.pop(0)
            if self._summary_responses
            else json.dumps(
                {
                    "objective": "summarize work",
                    "outcome": "folded turn",
                    "facts_added": ["F1: folded fact"],
                    "open_items": ["O1: continue"],
                }
            )
        )
        return CallResult(
            content=content,
            provider=self.provider,
            model=model or self.model,
            tier=tier,
            usage=dict(self.summary_usage),
            estimated_cost_usd=0.0,
            latency_s=0.01,
        )


def _make_worktree(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-b", "main"], cwd=path, check=True, capture_output=True)
    subprocess.run(
        ["git", "config", "user.email", "test@example.com"],
        cwd=path,
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "config", "user.name", "Test"],
        cwd=path,
        check=True,
        capture_output=True,
    )
    (path / "README.md").write_text("hello\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=path, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=path, check=True, capture_output=True)
    write_generation(path, 1)
    return path


def _agent_config(worktree: Path, **overrides: Any) -> AgentConfig:
    values: dict[str, Any] = dict(
        task_id="task-e2e",
        generation=1,
        task="complete the task",
        worktree=worktree,
        base_commit=None,
        fanout_config={},
        max_turns=6,
        max_tokens=100_000,
        shell_permission=True,
        network_permission=False,
        heartbeat_interval_s=0.05,
        max_wall_s=60.0,
        context_reuse=True,
        checkpoint_root=None,
    )
    values.update(overrides)
    return AgentConfig(**values)


def _make_runner(
    config: AgentConfig,
    router: _ScriptedRouter,
    worktree: Path,
    *,
    writer: _FakeWriter | None = None,
    provider_boundaries: Mapping[str, Mapping[str, Any]] | None = None,
) -> worker._AgentLoopRunner:
    return worker._AgentLoopRunner(
        config=config,
        router=router,  # type: ignore[arg-type]
        tier=ProviderTier.BALANCED,
        model=router.model,
        model_identity=f"{router.provider}/{router.model}",
        worktree=worktree,
        writer=writer,  # type: ignore[arg-type]
        stop=threading.Event(),
        progress=worker_context.AgentProgress(),
        provider_compat={router.provider: ("openai", None)},
        provider_boundaries=provider_boundaries,
        run_request_id="req-e2e",
        defer_terminal_checkpoint=False,
        lifecycle_ack_waiters=None,
    )


def _tool_action(name: str, **arguments: Any) -> str:
    return json.dumps({"type": "tool_call", "calls": [{"name": name, "arguments": arguments}]})


def _finish_action(summary: str = "done", *, objective_met: bool = True) -> str:
    return json.dumps({"type": "finish", "summary": summary, "objective_met": objective_met})


def _delegate_call(child_id: str, context_mode: str | None) -> dict[str, Any]:
    spec: dict[str, Any] = {"task": f"work for {child_id}"}
    if context_mode is not None:
        spec["context_mode"] = context_mode
        if context_mode == "fresh":
            spec["placement"] = "spread"
    return {
        "name": "delegate",
        "arguments": {
            "child_task_id": child_id,
            "kind": "feature",
            "spec": spec,
        },
    }


def _sample_summary_entry(
    raw_tail: list[dict[str, Any]], *, seq: int = 1, through_turn: int = 1
) -> SummaryEntry:
    return SummaryEntry(
        type="summary_entry",
        sequence=seq,
        source_sha256=raw_tail_sha256(raw_tail),
        source_message_count=len(raw_tail),
        through_turn=through_turn,
        objective="investigate",
        outcome="found key fact",
        decisions_added=("D1: keep simple",),
        decisions_superseded=(),
        facts_added=("F1: readme says hello",),
        facts_invalidated=(),
        files_and_symbols_changed=(),
        verification_results=(),
        relevant_failed_approaches=(),
        open_items=("O1: finish",),
    )


# ---------------------------------------------------------------------------
# 1. Unified trunk ContinuationState (no continuation_suffix / base_messages=None)
# ---------------------------------------------------------------------------


def test_unified_trunk_initializes_without_context_reuse_or_checkpoint_root(
    tmp_path: Path,
) -> None:
    wt = _make_worktree(tmp_path / "wt")
    cfg = _agent_config(
        wt,
        context_reuse=False,
        checkpoint_root=None,
        max_transcript_chars=10_000,
    )
    router = _ScriptedRouter(
        [
            _tool_action("read_file", path="README.md"),
            _finish_action("completed cleanly"),
        ],
        fell_back_from="primary-down",
    )
    runner = _make_runner(cfg, router, wt)
    assert not hasattr(runner, "continuation_suffix")

    outcome = asyncio.run(runner.run())
    assert outcome["status"] == "succeeded", outcome
    assert runner.state.base_messages is not None
    assert len(runner.state.base_messages) == 2
    assert runner.state.cast_state.phase is CastPhase.CLOSED
    # Fallback note is preserved directly in continuation state without post_call_messages.
    assert any(
        "serving this turn is loopback/loopback-model" in m.get("content", "")
        for m in runner.state.context_continuation
    )


# ---------------------------------------------------------------------------
# 2. CAST FSM lifecycle, BudgetPause handling, and redaction clearing on K0
# ---------------------------------------------------------------------------


def test_prepare_turn_context_maps_budget_pause_to_token_budget_suspension(
    tmp_path: Path,
) -> None:
    wt = _make_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"
    # max_tokens=20 -> soft_cap=18, finalization_cap=4020.
    # Turn 1 spends 15 tokens (below 20). Turn 2 summary call spends 5000 tokens ->
    # crosses finalization_cap -> bound_context_continuation returns BudgetPause!
    cfg = _agent_config(
        wt,
        checkpoint_root=cp_root,
        context_reuse=True,
        rolling_compact=True,
        rolling_compact_threshold_high=1,
        max_tokens=20,
        max_turns=5,
    )
    router = _ScriptedRouter(
        [
            _tool_action("read_file", path="README.md"),
            _tool_action("read_file", path="README.md"),
            _finish_action("done"),
        ],
        usage={"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7},
        summary_usage={"prompt_tokens": 3000, "completion_tokens": 2000, "total_tokens": 5000},
    )
    writer = _FakeWriter()
    runner = _make_runner(cfg, router, wt, writer=writer)

    outcome = asyncio.run(runner.run())
    assert outcome["status"] == "suspended", outcome
    assert outcome["suspension_reason"] == "token_budget"
    assert runner.state.cast_state.phase is CastPhase.PAUSED
    assert runner.state.cast_state.pause_reason is CastPauseReason.TOKEN_BUDGET


def test_inherited_redacted_clears_after_non_redacted_k0_rollover(tmp_path: Path) -> None:
    wt = _make_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"
    cfg = _agent_config(
        wt,
        checkpoint_root=cp_root,
        context_reuse=True,
        rolling_compact=True,
        rolling_compact_threshold_high=1,
        cast_policy=CastPolicy(max_segments=1),
    )
    # Build a turn checkpoint that already carries 1 summary segment + raw tail.
    prompt = worker_actions.build_agent_prompt(
        cfg.task, worker_actions.exposed_tool_schemas(cfg), []
    )
    trunk, _ = partition_summary_trunk(prompt["messages"])
    prior_raw = [
        {"role": "assistant", "content": _tool_action("read_file", path="README.md")},
        {"role": "user", "content": "tool read_file ok=True\nhello\n"},
    ]
    trunk_with_s1 = append_summary_entry(
        trunk, _sample_summary_entry(prior_raw, seq=1, through_turn=1)
    )
    turn_transcript = [
        *trunk_with_s1[1:],
        {"role": "assistant", "content": _tool_action("read_file", path="README.md")},
        {"role": "user", "content": "tool read_file ok=True\nhello\n"},
    ]
    ckpt_path = worker_context.write_checkpoint_file(
        cfg,
        turn=2,
        transcript=turn_transcript,
        usage={"prompt_tokens": 20, "completion_tokens": 10, "total_tokens": 30},
        commits_so_far=[],
        code_changed=False,
        no_progress_actions=0,
        context_epoch=1,
    )
    assert ckpt_path is not None
    ckpt_ref = ckpt_path.relative_to(cp_root).as_posix()

    resumed_cfg = replace(
        cfg,
        resume={
            "epoch": 2,
            "checkpoint_ref": ckpt_ref,
            "child_ids": [],
            "child_results": [],
            "child_usage": [],
            "child_results_truncated": False,
            "workspace_changed": False,
            "rejection_feedback": None,
        },
    )
    router = _ScriptedRouter(
        [_finish_action("finished after k0")],
        summary_responses=[
            json.dumps(
                {
                    "objective": "fold turn 2",
                    "outcome": "folded",
                    "facts_added": ["F2: second fact"],
                }
            )
        ],
    )
    runner = _make_runner(resumed_cfg, router, wt, writer=_FakeWriter())
    assert asyncio.run(runner._initialize_context()) is None
    # Before K0 rollover, turn-checkpoint resume marks cast_state.redacted=True.
    assert runner.inherited_redacted is True
    assert runner.state.cast_state.redacted is True
    assert runner.state.cast_state.epoch == 1
    with pytest.raises(AttributeError):
        runner.inherited_redacted = False  # type: ignore[misc]

    # Force fold triggers S2 append -> max_segments=1 -> K0 rollover -> clears redacted!
    folded, failure = asyncio.run(runner._bound_context(3, force=True))
    assert failure is None
    assert folded is True
    assert runner.state.cast_state.redacted is False
    assert runner.inherited_redacted is False
    assert runner.state.cast_state.lineage is CastLineage.EXACT


# ---------------------------------------------------------------------------
# 3. _apply_semantic_summary_trunk & _apply_context_fork
# ---------------------------------------------------------------------------


def test_apply_semantic_summary_trunk_extracts_summaries_even_with_raw_tail(
    tmp_path: Path,
) -> None:
    wt = _make_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"
    parent_cfg = _agent_config(wt, task_id="parent-sem", checkpoint_root=cp_root)
    tools = worker_actions.exposed_tool_schemas(parent_cfg)
    prompt = worker_actions.build_agent_prompt(parent_cfg.task, tools, [])
    trunk, _ = partition_summary_trunk(prompt["messages"])
    prior_raw = [{"role": "user", "content": "raw observation"}]
    trunk_with_s1 = append_summary_entry(
        trunk, _sample_summary_entry(prior_raw, seq=1, through_turn=1)
    )

    # Persist an epoch checkpoint that has BOTH S1 AND a non-empty continuation_suffix raw tail.
    parent_cp = cp_mod.write_epoch_checkpoint(
        parent_cfg,
        turn=2,
        epoch=1,
        provider_messages=trunk_with_s1,
        continuation_suffix=[
            {"role": "assistant", "content": _tool_action("read_file", path="README.md")},
            {"role": "user", "content": "tool read_file ok=True\nhello\n"},
        ],
        provider="loopback",
        model="loopback-model",
        tools_sha256=cp_mod.tools_sha256(tools),
        cache_identity="cid-parent",
    )
    assert parent_cp is not None

    child_cfg = _agent_config(
        wt,
        task_id="child-sem",
        checkpoint_root=cp_root,
        summary_trunk_ref=parent_cp.checkpoint_ref,
        required_context_mode="semantic",
    )
    runner = _make_runner(child_cfg, _ScriptedRouter([_finish_action("ok")]), wt)
    assert asyncio.run(runner._initialize_context()) is None
    assert runner.state.base_messages is not None
    # Summary entry S1 was extracted into the child's semantic trunk; raw tail was excluded.
    assert len(runner.state.base_messages) == 3
    assert "F1: readme says hello" in runner.state.base_messages[2]["content"]
    assert runner.state.cast_state.lineage is CastLineage.SEMANTIC
    assert runner.state.cast_state.epoch == 1


def test_apply_semantic_summary_trunk_rejects_summaryless_checkpoint(tmp_path: Path) -> None:
    wt = _make_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"
    parent_cfg = _agent_config(wt, task_id="parent-raw", checkpoint_root=cp_root)
    tools = worker_actions.exposed_tool_schemas(parent_cfg)
    prompt = worker_actions.build_agent_prompt(parent_cfg.task, tools, [])
    trunk, _ = partition_summary_trunk(prompt["messages"])
    # No summary entries at all — only head + raw tail.
    parent_cp = cp_mod.write_epoch_checkpoint(
        parent_cfg,
        turn=1,
        epoch=1,
        provider_messages=trunk,
        continuation_suffix=[{"role": "user", "content": "raw only"}],
        provider="loopback",
        model="loopback-model",
        tools_sha256=cp_mod.tools_sha256(tools),
        cache_identity="cid-raw",
    )
    assert parent_cp is not None

    # Required semantic mode fails closed.
    req_cfg = _agent_config(
        wt,
        task_id="child-req-sem",
        checkpoint_root=cp_root,
        summary_trunk_ref=parent_cp.checkpoint_ref,
        required_context_mode="semantic",
    )
    req_runner = _make_runner(req_cfg, _ScriptedRouter([]), wt)
    early = asyncio.run(req_runner._initialize_context())
    assert early is not None
    assert early["status"] == "failed"
    assert "checkpoint has no semantic summary entries" in (early["failure_reason"] or "")

    # Non-required semantic mode skips and emits context_fork_skipped.
    opt_cfg = _agent_config(
        wt,
        task_id="child-opt-sem",
        checkpoint_root=cp_root,
        summary_trunk_ref=parent_cp.checkpoint_ref,
        required_context_mode=None,
    )
    writer = _FakeWriter()
    opt_runner = _make_runner(opt_cfg, _ScriptedRouter([]), wt, writer=writer)
    assert asyncio.run(opt_runner._initialize_context()) is None
    skipped = [m for m in writer.messages() if m.get("type") == "context_fork_skipped"]
    assert len(skipped) == 1
    assert "checkpoint has no semantic summary entries" in skipped[0]["reason"]


def test_apply_context_fork_forwards_boundaries_policy_and_strict_pin(tmp_path: Path) -> None:
    wt = _make_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"
    parent_cfg = _agent_config(wt, task_id="parent-fork", checkpoint_root=cp_root)
    tools = worker_actions.exposed_tool_schemas(parent_cfg)
    prompt = worker_actions.build_agent_prompt(parent_cfg.task, tools, [])
    boundary = {
        "provider": "loopback",
        "endpoint": "https://api.example.test/v1",
        "authmode": "api_key",
        "api_key_env": "TEST_KEY",
        "provider_env_keys": [],
        "authorized_providers": None,
        "authorized_providers_explicit": False,
        "protocol": "openai",
        "model": "loopback-model",
        "tier": "balanced",
        "reasoning_effort": None,
        "provider_config_path": "/tmp/providers.json",
        "supports_native_tools": False,
    }
    parent_cp = cp_mod.write_epoch_checkpoint(
        parent_cfg,
        turn=1,
        epoch=1,
        provider_messages=prompt["messages"],
        continuation_suffix=[],
        provider="loopback",
        model="loopback-model",
        tools_sha256=cp_mod.tools_sha256(tools),
        cache_identity="cid-fork",
        provider_compat={"loopback": ("openai", None)},
        provider_boundary=boundary,
    )
    assert parent_cp is not None
    ck = parent_cp.cache_key
    fork_descriptor = {
        "checkpoint_ref": parent_cp.checkpoint_ref,
        "provider": ck.provider,
        "model": ck.model,
        "cache_identity": ck.cache_identity,
        "protocol": ck.protocol,
        "system_sha256": ck.system_sha256,
        "tools_sha256": ck.tools_sha256,
        "prefix_sha256": ck.prefix_sha256,
        "suffix_sha256": ck.suffix_sha256,
        "full_sha256": ck.full_sha256,
        "prefix_bytes": ck.prefix_bytes,
        "provider_boundary": ck.provider_boundary,
    }

    # 1. Matching active boundary + required_context_mode="trunk" -> strict_pin=True.
    ok_router = _ScriptedRouter([_finish_action("done")])
    ok_cfg = _agent_config(
        wt,
        task_id="child-trunk-ok",
        checkpoint_root=cp_root,
        context_fork=fork_descriptor,
        required_context_mode="trunk",
    )
    ok_runner = _make_runner(
        ok_cfg, ok_router, wt, provider_boundaries={"loopback": dict(boundary)}
    )
    assert asyncio.run(ok_runner._initialize_context()) is None
    assert ok_router.bound_calls[-1]["strict_pin"] is True
    assert ok_runner.state.cast_state.lineage is CastLineage.EXACT

    # 2. Mismatched active endpoint boundary fails closed under required_context_mode="trunk".
    bad_boundary = {**boundary, "endpoint": "https://other.example.test/v1"}
    bad_runner = _make_runner(
        ok_cfg,
        _ScriptedRouter([]),
        wt,
        provider_boundaries={"loopback": bad_boundary},
    )
    early = asyncio.run(bad_runner._initialize_context())
    assert early is not None
    assert early["status"] == "failed"
    assert "active provider boundary endpoint mismatch" in (early["failure_reason"] or "")

    # 3. expected_prompt_policy is forwarded to resolve_fork_prefix.
    captured_policy: list[Any] = []
    real_resolve = worker.resolve_fork_prefix

    def spy_resolve(*args: Any, **kwargs: Any) -> Any:
        captured_policy.append(kwargs.get("expected_prompt_policy"))
        return real_resolve(*args, **kwargs)

    policy = {"coding": "be minimal", "summary": "preserve facts"}
    policy_cfg = replace(ok_cfg, prompt_policy=policy)
    orig = worker.resolve_fork_prefix
    worker.resolve_fork_prefix = spy_resolve  # type: ignore[assignment]
    try:
        policy_runner = _make_runner(
            policy_cfg,
            _ScriptedRouter([]),
            wt,
            provider_boundaries={"loopback": dict(boundary)},
        )
        assert asyncio.run(policy_runner._initialize_context()) is None
    finally:
        worker.resolve_fork_prefix = orig  # type: ignore[assignment]
    assert captured_policy == [policy]


# ---------------------------------------------------------------------------
# 4. Terminal epoch checkpoint keeps already-sent FINAL_SYNTHESIS_DIRECTIVE
# ---------------------------------------------------------------------------


def test_finish_preserves_already_sent_final_synthesis_directive_in_terminal_epoch(
    tmp_path: Path,
) -> None:
    wt = _make_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"
    # max_turns=2: turn 1 reads README.md and arms finalization -> turn 2 sees
    # FINAL_SYNTHESIS_DIRECTIVE and returns finish.
    cfg = _agent_config(wt, checkpoint_root=cp_root, max_turns=2)
    writer = _FakeWriter()
    router = _ScriptedRouter(
        [
            _tool_action("read_file", path="README.md"),
            _finish_action("finalized cleanly"),
        ]
    )
    runner = _make_runner(cfg, router, wt, writer=writer)
    outcome = asyncio.run(runner.run())
    assert outcome["status"] == "succeeded", outcome

    ckpts = [m for m in writer.messages() if m.get("type") == "context_checkpoint"]
    assert len(ckpts) == 1
    saved = cp_mod.load_epoch_checkpoint(cfg, ckpts[0]["checkpoint_ref"], expect_task_id=True)
    assert any(
        m.get("content") == worker_actions.FINAL_SYNTHESIS_DIRECTIVE
        for m in saved.continuation_suffix
    )


# ---------------------------------------------------------------------------
# 5. Turn-checkpoint metadata persistence & cold-session accounting restore
# ---------------------------------------------------------------------------


def test_turn_checkpoint_persists_and_restores_epoch_verification_and_cold_budget(
    tmp_path: Path,
) -> None:
    wt = _make_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"
    cfg = _agent_config(
        wt,
        checkpoint_root=cp_root,
        budget_window={"id": "win-1", "turn_limit": 6},
    )
    writer = _FakeWriter()
    runner = _make_runner(cfg, _ScriptedRouter([]), wt, writer=writer)
    assert asyncio.run(runner._initialize_context()) is None

    # Simulate state after epoch 2 + failing verification + warm prompt baseline.
    runner.state.adopt_epoch(2)
    runner.code_changed = True
    runner.verified_after_change = False
    runner.verification_failed = True
    runner.state.budget_new_tokens = 120
    runner.state.previous_prompt_tokens = 90
    runner.state.previous_usage_source = ("loopback", "loopback-model")
    runner.state.cumulative_usage = {
        "prompt_tokens": 500,
        "completion_tokens": 100,
        "total_tokens": 600,
    }

    ckpt_path = asyncio.run(runner._persist_turn_checkpoint(2, suspension_reason="turn_limit"))
    assert ckpt_path is not None
    ckpt_ref = ckpt_path.relative_to(cp_root).as_posix()
    loaded = cp_mod.load_turn_checkpoint(cfg, ckpt_ref)
    assert loaded["context_epoch"] == 2
    assert loaded["verified_after_change"] is False
    assert loaded["verification_failed"] is True

    # Restore in SAME budget window: keeps new_tokens=120, ALWAYS resets cold baseline to 0/None.
    same_window_cfg = replace(
        cfg,
        fresh_budget_window=False,
        resume={
            "epoch": 2,
            "checkpoint_ref": ckpt_ref,
            "child_ids": [],
            "child_results": [],
            "child_usage": [],
            "child_results_truncated": False,
            "workspace_changed": False,
            "rejection_feedback": None,
        },
    )
    restored = _make_runner(same_window_cfg, _ScriptedRouter([]), wt)
    assert asyncio.run(restored._initialize_context()) is None
    assert restored.state.cast_state.epoch == 2
    assert restored.state.epoch_count == 2
    assert restored.verified_after_change is False
    assert restored.verification_failed is True
    assert restored.state.budget_new_tokens == 120
    assert restored.state.previous_prompt_tokens == 0
    assert restored.state.previous_usage_source is None
    assert restored.state.cast_state.phase is CastPhase.ACTIVE
    assert restored.state.cast_state.last_event == "ResumePause"

    # Restore with workspace_changed=True clears verification_failed / verified_after_change.
    changed_cfg = replace(
        same_window_cfg,
        resume={**same_window_cfg.resume, "workspace_changed": True},  # type: ignore[dict-item]
    )
    restored_changed = _make_runner(changed_cfg, _ScriptedRouter([]), wt)
    assert asyncio.run(restored_changed._initialize_context()) is None
    assert restored_changed.verified_after_change is False
    assert restored_changed.verification_failed is False

    # Legacy turn checkpoint (no budget_window, no suspension_reason): NEVER derives
    # previous_prompt_tokens from cumulative_usage.
    legacy_path = worker_context.write_checkpoint_file(
        replace(cfg, budget_window=None),
        turn=1,
        transcript=runner.state.transcript,
        usage={"prompt_tokens": 400, "completion_tokens": 50, "total_tokens": 450},
        commits_so_far=[],
        no_progress_actions=0,
        context_epoch=1,
        verified_after_change=True,
        verification_failed=False,
    )
    assert legacy_path is not None
    legacy_runner = _make_runner(replace(cfg, budget_window=None), _ScriptedRouter([]), wt)
    legacy_cp = cp_mod.load_turn_checkpoint(
        replace(cfg, budget_window=None), legacy_path.relative_to(cp_root).as_posix()
    )
    legacy_runner.state.cumulative_usage = dict(legacy_cp["usage"])
    legacy_runner._restore_turn_budget_accounting(legacy_cp, standalone_resume=False)
    assert legacy_runner.state.budget_new_tokens == 450
    assert legacy_runner.state.previous_prompt_tokens == 0
    assert legacy_runner.state.previous_usage_source is None


def test_turn_checkpoint_resume_resets_deferrals_on_compaction_only(tmp_path: Path) -> None:
    wt = _make_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"
    cfg = _agent_config(wt, checkpoint_root=cp_root)

    for reason, expected_deferrals in (("compaction", 0), ("turn_limit", 2)):
        path = worker_context.write_checkpoint_file(
            cfg,
            turn=1,
            transcript=[{"role": "user", "content": "hi"}],
            usage={"total_tokens": 10},
            commits_so_far=[],
            compaction_deferred=True,
            consecutive_compaction_deferrals=2,
            suspension_reason=reason,
            no_progress_actions=0,
            context_epoch=1,
        )
        assert path is not None
        resumed_cfg = replace(
            cfg,
            resume={
                "epoch": 1,
                "checkpoint_ref": path.relative_to(cp_root).as_posix(),
                "child_ids": [],
                "child_results": [],
                "child_usage": [],
                "child_results_truncated": False,
                "workspace_changed": False,
                "rejection_feedback": None,
            },
        )
        runner = _make_runner(resumed_cfg, _ScriptedRouter([]), wt)
        assert asyncio.run(runner._initialize_context()) is None
        assert runner.state.cast_state.deferrals == expected_deferrals
        assert runner.state.consecutive_compaction_deferrals == expected_deferrals
        assert runner.state.compaction_deferred is (expected_deferrals > 0)


# ---------------------------------------------------------------------------
# 6. Delegate guards & mixed trunk+semantic batch split
# ---------------------------------------------------------------------------


def test_delegate_denied_at_final_synthesis_and_at_turn_limit(tmp_path: Path) -> None:
    wt = _make_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"

    # Case A: max_turns=1, turn=1 (final_synthesis_call=False) -> denied -> turn_limit pause.
    cfg_limit = _agent_config(wt, checkpoint_root=cp_root, max_turns=1)
    writer_limit = _FakeWriter()
    delegate_json = json.dumps(
        {"type": "tool_call", "calls": [_delegate_call("c-at-limit", "fresh")]}
    )
    runner_limit = _make_runner(
        cfg_limit, _ScriptedRouter([delegate_json]), wt, writer=writer_limit
    )
    out_limit = asyncio.run(runner_limit.run())
    assert out_limit["status"] == "suspended", out_limit
    assert out_limit["suspension_reason"] == "turn_limit"
    assert not any(m.get("type") == "propose_child" for m in writer_limit.messages())
    assert any(
        "permission_denied:delegate_at_turn_limit" in m.get("content", "")
        for m in runner_limit.state.transcript
    )

    # Case B: max_turns=2 -> turn 1 read arms finalization -> turn 2 delegate denied as
    # delegate_during_final_synthesis -> resumable turn_limit pause.
    cfg_final = _agent_config(wt, checkpoint_root=cp_root, max_turns=2)
    writer_final = _FakeWriter()
    runner_final = _make_runner(
        cfg_final,
        _ScriptedRouter([_tool_action("read_file", path="README.md"), delegate_json]),
        wt,
        writer=writer_final,
    )
    out_final = asyncio.run(runner_final.run())
    assert out_final["status"] == "suspended", out_final
    assert out_final["suspension_reason"] == "turn_limit"
    assert not any(m.get("type") == "propose_child" for m in writer_final.messages())
    assert any(
        "permission_denied:delegate_during_final_synthesis" in m.get("content", "")
        for m in runner_final.state.transcript
    )


def test_emit_child_proposal_checkpoint_ref_wire_compatibility() -> None:
    writer = _FakeWriter()
    proposal = {
        "child_task_id": "c1",
        "kind": "feature",
        "spec": {"task": "subtask"},
    }
    asyncio.run(worker_wire.emit_child_proposal(writer, "p1", proposal))  # type: ignore[arg-type]
    asyncio.run(
        worker_wire.emit_child_proposal(
            writer,  # type: ignore[arg-type]
            "p1",
            proposal,
            checkpoint_ref="p1/epoch-001-aaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb.json",
        )
    )
    msgs = writer.messages()
    assert len(msgs) == 2
    assert "checkpoint_ref" not in msgs[0]
    assert msgs[1]["checkpoint_ref"] == "p1/epoch-001-aaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb.json"


def test_mixed_trunk_and_semantic_delegate_batch_splits_checkpoints_atomically(
    tmp_path: Path,
) -> None:
    wt = _make_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"
    cfg = _agent_config(wt, checkpoint_root=cp_root, max_turns=4)
    mixed_action = json.dumps(
        {
            "type": "tool_call",
            "calls": [
                _delegate_call("c-trunk", "trunk"),
                _delegate_call("c-semantic", "semantic"),
                _delegate_call("c-fresh", "fresh"),
            ],
        }
    )
    writer = _FakeWriter()
    router = _ScriptedRouter([mixed_action])
    runner = _make_runner(cfg, router, wt, writer=writer)

    outcome = asyncio.run(runner.run())
    assert outcome["status"] == "suspended", outcome
    assert "suspension_reason" not in outcome
    assert runner.state.cast_state.phase is CastPhase.PAUSED
    assert runner.state.cast_state.pause_reason is CastPauseReason.DELEGATE

    msgs = writer.messages()
    pre_ckpts = [m for m in msgs if m.get("type") == "context_checkpoint"]
    post_ckpts = [m for m in msgs if m.get("type") == "context_epoch_advanced"]
    proposals = [m for m in msgs if m.get("type") == "propose_child"]
    assert len(pre_ckpts) == 1
    assert len(post_ckpts) == 1
    pre_ref = pre_ckpts[0]["checkpoint_ref"]
    post_ref = post_ckpts[0]["checkpoint_ref"]
    assert pre_ref != post_ref
    assert pre_ckpts[0]["epoch"] == 1
    assert post_ckpts[0]["epoch"] == 2
    assert post_ckpts[0]["folded_from_epoch"] == 1
    assert outcome["checkpoint_ref"] == post_ref
    assert outcome["epoch"] == 2

    # Both checkpoints must be emitted BEFORE any propose_child.
    last_ckpt_idx = max(
        i
        for i, m in enumerate(msgs)
        if m.get("type") in {"context_checkpoint", "context_epoch_advanced"}
    )
    first_prop_idx = min(i for i, m in enumerate(msgs) if m.get("type") == "propose_child")
    assert last_ckpt_idx < first_prop_idx

    by_child = {m["child_task_id"]: m for m in proposals}
    assert by_child["c-trunk"]["checkpoint_ref"] == pre_ref
    assert by_child["c-semantic"]["checkpoint_ref"] == post_ref
    assert "checkpoint_ref" not in by_child["c-fresh"]

    # Atomicity: if the semantic fold fails, ZERO propose_child messages are emitted!
    fail_writer = _FakeWriter()
    fail_router = _ScriptedRouter(
        [mixed_action],
        fail_summary=RuntimeError("summary backend down"),
    )
    fail_runner = _make_runner(cfg, fail_router, wt, writer=fail_writer)
    fail_outcome = asyncio.run(fail_runner.run())
    assert fail_outcome["status"] == "failed"
    assert "compaction_failed" in (fail_outcome["failure_reason"] or "")
    assert not any(m.get("type") == "propose_child" for m in fail_writer.messages())

    # Undeclared context_mode (None) mixed with semantic also routes to pre_fold_checkpoint.
    undeclared_writer = _FakeWriter()
    undeclared_router = _ScriptedRouter([])
    undeclared_runner = _make_runner(cfg, undeclared_router, wt, writer=undeclared_writer)
    assert asyncio.run(undeclared_runner._initialize_context()) is None
    undeclared_runner.state.append_messages(
        [
            {"role": "assistant", "content": _tool_action("read_file", path="README.md")},
            {"role": "user", "content": "tool read_file ok=True\nhello\n"},
        ]
    )
    dummy_result = CallResult(
        content="{}",
        provider="loopback",
        model="loopback-model",
        tier=ProviderTier.BALANCED,
        latency_s=0.01,
    )
    undeclared_outcome = asyncio.run(
        undeclared_runner._suspend_for_delegate(
            1,
            dummy_result,
            [
                _delegate_call("c-undeclared", None)["arguments"],
                _delegate_call("c-sem2", "semantic")["arguments"],
            ],
        )
    )
    assert undeclared_outcome is not None
    assert undeclared_outcome["status"] == "suspended"
    u_msgs = undeclared_writer.messages()
    u_pre = next(m["checkpoint_ref"] for m in u_msgs if m.get("type") == "context_checkpoint")
    u_post = next(m["checkpoint_ref"] for m in u_msgs if m.get("type") == "context_epoch_advanced")
    u_props = {m["child_task_id"]: m for m in u_msgs if m.get("type") == "propose_child"}
    assert u_props["c-undeclared"]["checkpoint_ref"] == u_pre
    assert u_props["c-sem2"]["checkpoint_ref"] == u_post


# ---------------------------------------------------------------------------
# 7. Async git snapshot & CompactionEnv amortization / context_window inputs
# ---------------------------------------------------------------------------


def test_build_turn_prompt_uses_async_git_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    wt = _make_worktree(tmp_path / "wt")
    cfg = _agent_config(wt, checkpoint_root=tmp_path / "cp")
    runner = _make_runner(cfg, _ScriptedRouter([]), wt)
    assert asyncio.run(runner._initialize_context()) is None

    async_calls: list[Path] = []
    sync_calls: list[Path] = []

    async def fake_async_snapshot(path: Path) -> tuple[str | None, bool | None]:
        async_calls.append(path)
        return ("deadbeef" * 5, False)

    def forbid_sync_snapshot(path: Path) -> tuple[str | None, bool | None]:
        sync_calls.append(path)
        raise AssertionError("sync situation_git_snapshot should not be called directly")

    monkeypatch.setattr(worker, "async_situation_git_snapshot", fake_async_snapshot)
    monkeypatch.setattr(worker_context, "situation_git_snapshot", forbid_sync_snapshot)

    prompt, _sent, _prov = asyncio.run(runner._build_turn_prompt(1))
    assert async_calls == [wt]
    assert sync_calls == []
    assert "deadbeef" * 5 in prompt["messages"][-1]["content"]


def test_compaction_env_passes_remaining_turns_and_context_window(tmp_path: Path) -> None:
    wt = _make_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"

    # Snapshot-based context_window lookup + large threshold (>=2400) passes remaining_turns.
    providers = (
        SimpleNamespace(name="loopback", tier=ProviderTier.BALANCED, context_window=32_768),
        SimpleNamespace(name="other", tier=ProviderTier.BALANCED, context_window=16_384),
    )
    router = _ScriptedRouter([], providers_snapshot=providers)
    cfg_large = _agent_config(
        wt,
        checkpoint_root=cp_root,
        max_turns=5,
        rolling_compact_threshold_high=4_000,
    )
    runner_large = _make_runner(cfg_large, router, wt)
    # Before lease, picks conservative min(windows) across tier -> 16_384.
    env_t2 = runner_large._compaction_env(2)
    assert env_t2.remaining_turns == 4
    assert env_t2.context_window == 16_384

    # Once provider_lease is bound to loopback, resolves exact active provider's window -> 32_768.
    router.bind_provider("loopback", "loopback-model")
    assert runner_large._compaction_env(5).context_window == 32_768
    assert runner_large._compaction_env(5).remaining_turns == 1

    # Small threshold (<2400) suppresses only on N <= 1 (leaves remaining_turns=None earlier).
    cfg_small = _agent_config(
        wt,
        checkpoint_root=cp_root,
        max_turns=5,
        rolling_compact_threshold_high=200,
    )
    runner_small = _make_runner(cfg_small, _ScriptedRouter([], context_window=8_192), wt)
    assert runner_small._compaction_env(2).remaining_turns is None
    assert runner_small._compaction_env(5).remaining_turns == 1
    assert runner_small._compaction_env(5).context_window == 8_192

    # Final-turn suppression actually prevents an unamortizable rolling fold on turn == max_turns.
    suppress_router = _ScriptedRouter(
        [
            _tool_action("read_file", path="README.md"),
            _finish_action("done on final turn"),
        ]
    )
    cfg_suppress = _agent_config(
        wt,
        checkpoint_root=cp_root,
        rolling_compact=True,
        rolling_compact_threshold_high=1,
        max_turns=2,
    )
    suppress_runner = _make_runner(cfg_suppress, suppress_router, wt)
    out = asyncio.run(suppress_runner.run())
    assert out["status"] == "succeeded", out
    assert suppress_router.summary_prompts == []


def test_wall_clock_pause_on_compaction_steps_cast_state_paused(tmp_path: Path) -> None:
    wt = _make_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"
    cfg = _agent_config(
        wt,
        checkpoint_root=cp_root,
        rolling_compact=True,
        rolling_compact_threshold_high=1,
        max_turns=5,
    )
    runner = _make_runner(cfg, _ScriptedRouter([]), wt, writer=_FakeWriter())
    assert asyncio.run(runner._initialize_context()) is None
    runner.state.append_messages(
        [
            {"role": "assistant", "content": _tool_action("read_file", path="README.md")},
            {"role": "user", "content": "tool read_file ok=True\nhello\n"},
            {"role": "assistant", "content": _tool_action("read_file", path="README.md")},
            {"role": "user", "content": "tool read_file ok=True\nhello\n"},
        ]
    )
    runner.last_turn_checkpoint = 2
    runner.admission_deadline = time.monotonic() - 1.0
    runner.wall_deadline = time.monotonic() + 60.0
    early = asyncio.run(runner._prepare_turn_context(3))
    assert early is not None
    assert early["status"] == "suspended"
    assert early["suspension_reason"] == "wall_clock"
    assert runner.state.cast_state.phase is CastPhase.PAUSED
    assert runner.state.cast_state.pause_reason is CastPauseReason.WALL_CLOCK
