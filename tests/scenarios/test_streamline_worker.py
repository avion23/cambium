"""Regression tests for Slice B (Worker & Context Engine streamlining)."""

from __future__ import annotations

import asyncio
import json
import os
import threading
import time
from dataclasses import FrozenInstanceError
from pathlib import Path
from typing import Any

import pytest

from cambium import checkpoints as cp_mod
from cambium import worker, worker_actions, worker_config, worker_context, worker_wire
from cambium.diffundo import CallResult, ProviderTier
from cambium.fencing import write_generation
from cambium.provider_config import Protocol, normalize_protocol_reasoning_effort
from cambium.situation import extract_epoch_snapshot
from cambium.worker_config import AgentConfig, git


class _FakeWriter:
    def __init__(self) -> None:
        self.buffer = bytearray()

    def write(self, data: bytes) -> None:
        self.buffer.extend(data)

    async def drain(self) -> None:
        return None

    def messages(self) -> list[dict[str, Any]]:
        return [
            json.loads(line) for line in self.buffer.decode("utf-8").splitlines() if line.strip()
        ]


class _ScriptedRouter:
    def __init__(
        self,
        responses: list[str | CallResult],
        *,
        provider: str = "loopback",
        model: str = "loopback-model",
        mutate_prompt: bool = False,
    ) -> None:
        self._responses = list(responses)
        self.provider = provider
        self.model = model
        self.mutate_prompt = mutate_prompt
        self.prompts: list[dict[str, Any]] = []
        self.bound: list[tuple[str, str, str, str]] = []
        self.cache_identity = ""

    def declared_model(self, _provider: str) -> str | None:
        return self.model

    def bind_provider(
        self, provider: str, model: str, *, root_task_id: str, cache_identity: str
    ) -> None:
        self.bound.append((provider, model, root_task_id, cache_identity))
        self.cache_identity = cache_identity

    async def call(self, tier: ProviderTier, prompt: dict[str, Any], **_kwargs: Any) -> CallResult:
        self.prompts.append(json.loads(json.dumps(prompt)))
        if self.mutate_prompt:
            prompt["messages"][0]["content"] = "MUTATED_BY_ADAPTER"
            prompt["messages"].append({"role": "user", "content": "INJECTED"})
        item = self._responses.pop(0)
        if isinstance(item, CallResult):
            return item
        return CallResult(
            content=item,
            provider=self.provider,
            model=self.model,
            tier=tier,
            usage={"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
            latency_s=0.01,
        )


def _make_worktree(path: Path, *, generation: int = 1) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    assert git("init", "-b", "main", cwd=path)[0] == 0
    assert (
        git(
            "-c",
            "user.name=agent-local",
            "-c",
            "user.email=agent-local@example.invalid",
            "commit",
            "--allow-empty",
            "-m",
            "init",
            cwd=path,
        )[0]
        == 0
    )
    write_generation(path, generation)
    return path


def _agent_config(worktree: Path, **overrides: Any) -> AgentConfig:
    defaults: dict[str, Any] = {
        "task_id": "t1",
        "generation": 1,
        "task": "verify slice B",
        "worktree": worktree,
        "base_commit": None,
        "fanout_config": {"tier": "balanced", "model": "loopback-model"},
        "max_turns": 6,
        "max_tokens": 10_000,
        "shell_permission": False,
        "network_permission": False,
        "heartbeat_interval_s": 0.1,
        "max_wall_s": 60.0,
        "checkpoint_root": None,
        "context_reuse": True,
    }
    defaults.update(overrides)
    return AgentConfig(**defaults)


def _fork_descriptor_from_checkpoint(cp: cp_mod.ContextCheckpoint) -> dict[str, Any]:
    ck = cp.cache_key
    return {
        "checkpoint_ref": cp.checkpoint_ref,
        "provider": ck.provider,
        "model": ck.model,
        "cache_identity": ck.cache_identity,
        "system_sha256": ck.system_sha256,
        "tools_sha256": ck.tools_sha256,
        "prefix_sha256": ck.prefix_sha256,
        "suffix_sha256": ck.suffix_sha256,
        "full_sha256": ck.full_sha256,
        "prefix_bytes": ck.prefix_bytes,
        "provider_boundary": dict(ck.provider_boundary),
    }


def test_single_load_fork_resolution_eliminates_second_disk_load_and_toctou(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    wt = _make_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"
    parent_cfg = _agent_config(wt, task_id="parent", checkpoint_root=cp_root)
    tools = worker_actions.exposed_tool_schemas(parent_cfg)
    parent_cp = cp_mod.write_epoch_checkpoint(
        parent_cfg,
        turn=1,
        epoch=1,
        provider_messages=[
            {"role": "system", "content": "system prompt"},
            cp_mod.task_message("parent task"),
        ],
        continuation_suffix=[{"role": "user", "content": "obs"}],
        provider="loopback",
        model="loopback-model",
        tools_sha256=cp_mod.tools_sha256(tools),
    )
    assert parent_cp is not None
    descriptor = _fork_descriptor_from_checkpoint(parent_cp)
    child_cfg = _agent_config(
        wt,
        task_id="child-1",
        task="child objective",
        checkpoint_root=cp_root,
        context_fork=descriptor,
        required_context_mode="trunk",
    )

    loads = 0
    real_load = cp_mod.load_epoch_checkpoint

    def counting_load(*args: Any, **kwargs: Any) -> cp_mod.ContextCheckpoint:
        nonlocal loads
        loads += 1
        return real_load(*args, **kwargs)

    monkeypatch.setattr(worker_actions, "load_epoch_checkpoint", counting_load)
    monkeypatch.setattr(
        worker,
        "load_epoch_checkpoint",
        lambda *_a, **_kw: (_ for _ in ()).throw(AssertionError("second disk load must not occur")),
    )

    router = _ScriptedRouter([])
    runner = worker._AgentLoopRunner(
        config=child_cfg,
        router=router,  # type: ignore[arg-type]
        tier=ProviderTier.BALANCED,
        model="loopback-model",
        model_identity="loopback/loopback-model",
        worktree=wt,
        writer=None,
        stop=threading.Event(),
        progress=worker_context.AgentProgress(),
        provider_compat=None,
        provider_boundaries=None,
        run_request_id="req-fork",
        defer_terminal_checkpoint=False,
        lifecycle_ack_waiters=None,
    )
    early = asyncio.run(runner._apply_context_fork())
    assert early is None
    assert loads == 1
    assert runner.state.current_epoch_checkpoint == parent_cp
    assert runner.state.base_messages == tuple(parent_cp.full_messages)
    assert len(runner.state.context_continuation) == 1
    assert "child objective" in runner.state.context_continuation[0]["content"]
    assert runner.usage_fork_of == parent_cp.checkpoint_ref

    # Compatibility mismatch still fails closed against cached descriptor fields.
    bad_descriptor = {**descriptor, "prefix_bytes": descriptor["prefix_bytes"] + 1}
    bad_cfg = _agent_config(
        wt, task_id="child-2", checkpoint_root=cp_root, context_fork=bad_descriptor
    )
    cp_out, msg_out, skip_reason = worker_actions.resolve_fork_prefix(
        bad_cfg, tools, "loopback-model"
    )
    assert cp_out is None and msg_out is None
    assert skip_reason == "fork descriptor prefix_bytes mismatch"


def test_delegate_not_dropped_when_finalization_arms_same_turn(tmp_path: Path) -> None:
    wt = _make_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"
    # max_turns=2 means turn 1 hits max_turns - 1 and arms finalization after tool execution.
    cfg = _agent_config(wt, checkpoint_root=cp_root, max_turns=2, max_tokens=10_000)
    delegate_action = json.dumps(
        {
            "type": "tool_call",
            "calls": [
                {
                    "name": "delegate",
                    "arguments": {
                        "child_task_id": "c-same-turn",
                        "kind": "feature",
                        "spec": {
                            "task": "subtask",
                            "context_mode": "fresh",
                            "max_turns": 2,
                            "max_tokens": 500,
                        },
                    },
                }
            ],
        }
    )
    writer = _FakeWriter()
    outcome = asyncio.run(
        worker._run_agent_loop(
            config=cfg,
            router=_ScriptedRouter([delegate_action]),  # type: ignore[arg-type]
            tier=ProviderTier.BALANCED,
            model="loopback-model",
            worktree=wt,
            writer=writer,  # type: ignore[arg-type]
            stop=threading.Event(),
            progress=worker_context.AgentProgress(),
        )
    )
    assert outcome["status"] == "suspended"
    assert "suspension_reason" not in outcome
    assert isinstance(outcome.get("checkpoint_ref"), str)
    proposals = [m for m in writer.messages() if m.get("type") == "propose_child"]
    assert len(proposals) == 1
    assert proposals[0]["child_task_id"] == "c-same-turn"

    # Transient finalization directive must not leak into the durable delegate epoch checkpoint.
    saved = cp_mod.load_epoch_checkpoint(cfg, outcome["checkpoint_ref"], expect_task_id=True)
    assert all(
        m.get("content") != worker_actions.FINAL_SYNTHESIS_DIRECTIVE for m in saved.full_messages
    )


def test_wall_clock_suspension_excludes_compaction_deferral_bump(tmp_path: Path) -> None:
    wt = _make_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"
    cfg = _agent_config(wt, checkpoint_root=cp_root)

    wall_path = worker_context.write_checkpoint_file(
        cfg,
        turn=1,
        transcript=[{"role": "user", "content": "hi"}],
        usage={"total_tokens": 10},
        commits_so_far=[],
        compaction_deferred=True,
        consecutive_compaction_deferrals=0,
        suspension_reason="wall_clock",
        no_progress_actions=0,
    )
    assert wall_path is not None
    wall_data = json.loads(wall_path.read_text(encoding="utf-8"))
    assert wall_data["consecutive_compaction_deferrals"] == 0

    plain_path = worker_context.write_checkpoint_file(
        cfg,
        turn=2,
        transcript=[{"role": "user", "content": "hi"}],
        usage={"total_tokens": 10},
        commits_so_far=[],
        compaction_deferred=True,
        consecutive_compaction_deferrals=0,
        suspension_reason=None,
        no_progress_actions=0,
    )
    assert plain_path is not None
    plain_data = json.loads(plain_path.read_text(encoding="utf-8"))
    assert plain_data["consecutive_compaction_deferrals"] == 1


def test_turn_checkpoint_resume_preserves_child_results_truncated_and_inlines_restore(
    tmp_path: Path,
) -> None:
    assert not hasattr(worker._AgentLoopRunner, "_restore_turn_context")
    wt = _make_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"
    base_cfg = _agent_config(wt, checkpoint_root=cp_root)
    turn_cp = worker_context.write_checkpoint_file(
        base_cfg,
        turn=1,
        transcript=[{"role": "user", "content": "seed"}],
        usage={"total_tokens": 10},
        commits_so_far=[],
        no_progress_actions=0,
    )
    assert turn_cp is not None
    ref = turn_cp.relative_to(cp_root).as_posix()
    resume_payload = {
        "checkpoint_ref": ref,
        "epoch": 1,
        "child_ids": ["c1"],
        "child_usage": [None],
        "child_results": [
            {
                "parent_task_id": "t1",
                "status": "succeeded",
                "summary": "child done",
                "files_changed": [],
                "commits": [],
                "unified_diff": "",
                "diff_truncated": False,
                "metric_score": None,
                "metric_breakdown": {},
            }
        ],
        "child_results_truncated": True,
        "workspace_changed": False,
        "rejection_feedback": "adjust scope",
    }
    resumed_cfg = _agent_config(wt, checkpoint_root=cp_root, resume=resume_payload)
    runner = worker._AgentLoopRunner(
        config=resumed_cfg,
        router=_ScriptedRouter([]),  # type: ignore[arg-type]
        tier=ProviderTier.BALANCED,
        model="loopback-model",
        model_identity="loopback/loopback-model",
        worktree=wt,
        writer=None,
        stop=threading.Event(),
        progress=worker_context.AgentProgress(),
        provider_compat=None,
        provider_boundaries=None,
        run_request_id=None,
        defer_terminal_checkpoint=False,
        lifecycle_ack_waiters=None,
    )
    early = asyncio.run(runner._initialize_context())
    assert early is None
    assert runner.state.base_messages is not None
    assert runner.inherited_redacted is True
    contents = [m["content"] for m in runner.state.transcript]
    assert "[note: some child results were truncated and omitted]" in contents
    assert "adjust scope" in contents


def test_hot_path_optimizations_preserve_isolation_and_exactness(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 1. checkpoint_address does not mutate caller payload.
    payload: dict[str, Any] = {"checkpoint_ref": "t1/epoch-001.json", "nested": {"k": [1, 2]}}
    addr1 = cp_mod.checkpoint_address(payload)
    assert payload["checkpoint_ref"] == "t1/epoch-001.json"
    assert addr1 == cp_mod.checkpoint_address({**payload, "checkpoint_ref": "other"})

    # 2. ContinuationState incremental appends match full sync and isolate dicts.
    wt = _make_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"
    cfg = _agent_config(wt, checkpoint_root=cp_root)
    base = ({"role": "system", "content": "sys"}, cp_mod.task_message("task"))
    state = worker_context.ContinuationState(base_messages=base)
    state.sync_transcript()
    m1 = {"role": "user", "content": "u1"}
    state.append_message(m1, cfg)
    m1["content"] = "mutated"
    assert state.context_continuation[-1]["content"] == "u1"
    assert state.transcript[-1]["content"] == "u1"
    batch = [{"role": "assistant", "content": "a1"}, {"role": "user", "content": "u2"}]
    state.append_messages(batch)
    batch[0]["content"] = "mutated-batch"
    assert state.transcript == [*base[1:], *state.context_continuation]
    assert state.transcript[-2]["content"] == "a1"

    # Out-of-sync initial transcript auto-recovers on append.
    stale_state = worker_context.ContinuationState(
        base_messages=base, context_continuation=[{"role": "user", "content": "existing"}]
    )
    stale_state.append_message({"role": "assistant", "content": "next"}, cfg)
    assert stale_state.transcript == [*base[1:], *stale_state.context_continuation]

    # 3. _build_turn_prompt isolates sent_prompt without copying read-only tool schemas,
    #    and SituationTracker incremental snapshot matches extract_epoch_snapshot on every turn.
    read_action = json.dumps(
        {"type": "tool_call", "calls": [{"name": "read_file", "arguments": {"path": "README.md"}}]}
    )
    finish_action = json.dumps({"type": "finish", "summary": "done", "objective_met": True})
    (wt / "README.md").write_text("hello\n", encoding="utf-8")
    router = _ScriptedRouter(
        [read_action, read_action, finish_action],
        mutate_prompt=True,
    )
    runner = worker._AgentLoopRunner(
        config=cfg,
        router=router,  # type: ignore[arg-type]
        tier=ProviderTier.BALANCED,
        model="loopback-model",
        model_identity="loopback/loopback-model",
        worktree=wt,
        writer=None,
        stop=threading.Event(),
        progress=worker_context.AgentProgress(),
        provider_compat=None,
        provider_boundaries=None,
        run_request_id=None,
        defer_terminal_checkpoint=False,
        lifecycle_ack_waiters=None,
    )
    assert asyncio.run(runner._initialize_context()) is None

    extract_calls = 0
    real_extract = extract_epoch_snapshot

    def counting_extract(*args: Any, **kwargs: Any) -> Any:
        nonlocal extract_calls
        extract_calls += 1
        return real_extract(*args, **kwargs)

    monkeypatch.setattr(worker_context, "extract_epoch_snapshot", counting_extract)

    # Turn 1: epoch frame rendered; prompt shares tools, isolates messages from sent_prompt.
    prompt1, sent1, _prov1 = asyncio.run(runner._build_turn_prompt(1))
    assert prompt1 == sent1
    assert prompt1["tools"] is sent1["tools"] is runner.tools
    prompt1["messages"][0]["content"] = "TAMPERED"
    prompt1["messages"].append({"role": "user", "content": "EXTRA"})
    assert sent1["messages"][0]["content"] != "TAMPERED"
    assert len(sent1["messages"]) == len(prompt1["messages"]) - 1
    assert runner.situation_tracker._epoch_snapshot == real_extract(
        runner.state.context_continuation,
        branch_id=cfg.task_id,
        context_epoch=runner.state.epoch_count,
    )
    calls_after_turn1 = extract_calls

    # Turns 2..4: delta frames hit tracker cache with ZERO extra extract_epoch_snapshot scans,
    # and cached snapshot stays identical to full re-extraction even as worktree/events mutate.
    for turn_num in (2, 3, 4):
        if turn_num == 3:
            (wt / "dirty.txt").write_text("changed\n", encoding="utf-8")
        worker_context.append_situation_event(
            runner.situation_events,
            "tool_event",
            cfg.task_id,
            tool="read_file",
            turn=turn_num - 1,
            batch_index=0,
            ok=True,
            duration_ms=5,
        )
        runner._append_batch_messages(
            [
                {"role": "assistant", "content": read_action},
                {"role": "user", "content": "tool read_file ok=True\nhello"},
            ]
        )
        asyncio.run(runner._build_turn_prompt(turn_num))
        assert extract_calls == calls_after_turn1
        assert runner.situation_tracker._epoch_snapshot == real_extract(
            runner.state.context_continuation,
            branch_id=cfg.task_id,
            context_epoch=runner.state.epoch_count,
        )


def test_shared_primitives_dead_code_and_compaction_env(tmp_path: Path) -> None:
    # Shared primitives exported from checkpoints.
    assert cp_mod.BUDGET_SUSPENSION_REASONS == frozenset(
        {"token_budget", "turn_limit", "wall_clock"}
    )
    assert cp_mod.SUSPENSION_REASONS == cp_mod.BUDGET_SUSPENSION_REASONS | {"compaction"}

    cp_mod.validate_exact_keys({"a": 1, "b": 2}, frozenset({"a", "b"}), "obj", ValueError)
    with pytest.raises(ValueError, match="missing keys"):
        cp_mod.validate_exact_keys({"a": 1}, frozenset({"a", "b"}), "obj", ValueError)

    # publish_immutable_checkpoint: idempotent on equal content, fails on mismatch.
    artifact = tmp_path / "immutable.json"
    cp_mod.publish_immutable_checkpoint(artifact, '{"ok":true}')
    cp_mod.publish_immutable_checkpoint(artifact, '{"ok":true}')
    with pytest.raises(cp_mod.ContextForkError):
        cp_mod.publish_immutable_checkpoint(artifact, '{"ok":false}')

    # extract_delegate_child_task_ids handles fenced, batched, and single calls.
    messages = [
        {
            "role": "assistant",
            "content": (
                "```json\n"
                + json.dumps(
                    {
                        "type": "tool_call",
                        "calls": [
                            {"name": "read_file", "arguments": {"path": "x"}},
                            {"name": "delegate", "arguments": {"child_task_id": "c-1"}},
                        ],
                    }
                )
                + "\n```"
            ),
        },
        {
            "role": "assistant",
            "content": json.dumps({"name": "delegate", "arguments": {"child_task_id": "c-2"}}),
        },
    ]
    assert cp_mod.extract_delegate_child_task_ids(messages) == ["c-1", "c-2"]

    # protocol_reasoning_effort delegates to normalize_protocol_reasoning_effort.
    for proto in Protocol:
        for effort in ("low", "xhigh", " high "):
            assert worker_config.protocol_reasoning_effort(
                proto, effort
            ) == normalize_protocol_reasoning_effort(proto, effort)

    # Dead symbols deleted.
    assert not hasattr(worker_context, "send_wire")
    assert not hasattr(worker_context, "resume_child_task_ids")
    assert not hasattr(worker_actions, "_plan_message")

    # CompactionEnv is frozen and slotted.
    wt = _make_worktree(tmp_path / "wt")
    cfg = _agent_config(wt)
    env = worker_context.CompactionEnv(
        config=cfg,
        router=_ScriptedRouter([]),  # type: ignore[arg-type]
        tier=ProviderTier.BALANCED,
        model="loopback-model",
        writer=None,
        progress=worker_context.AgentProgress(),
        tools=[],
        provider_compat={},
        provider_boundaries={},
        absolute_wall_deadline=time.time() + 60.0,
        admission_deadline=time.monotonic() + 60.0,
        wall_deadline=time.monotonic() + 60.0,
    )
    with pytest.raises(FrozenInstanceError):
        env.model = "other"  # type: ignore[misc]


def test_progress_detector_restore_and_heartbeat_loop() -> None:
    detector = worker_actions.ProgressDetector(progress_window=3)
    call_msg = json.dumps(
        {"type": "tool_call", "calls": [{"name": "read_file", "arguments": {"path": "a.py"}}]}
    )
    detector.restore(
        [
            {"role": "assistant", "content": call_msg},
            {"role": "user", "content": "tool read_file ok=True\nprint(1)\n"},
            {"role": "user", "content": worker_actions.REPEATED_EVIDENCE_DIRECTIVE},
        ]
    )
    assert detector._repeat_warning_sent is True
    assert detector.repeated_evidence is False

    # _heartbeat_loop emits phase/provider metadata and stops promptly.
    writer = _FakeWriter()
    progress = worker_context.AgentProgress()
    progress.turn = 3
    progress.observe_provider_status(
        {
            "kind": "provider_attempt",
            "provider": "loopback",
            "model": "loopback-model",
            "provider_cache_hit": True,
        }
    )
    stop = threading.Event()

    async def _run_hb() -> None:
        task = asyncio.create_task(
            worker_wire._heartbeat_loop(
                writer,  # type: ignore[arg-type]
                "t1",
                1,
                stop,
                progress,
                interval_s=0.05,
            )
        )
        await asyncio.sleep(0.06)
        stop.set()
        await asyncio.wait_for(task, timeout=1.0)

    asyncio.run(_run_hb())
    heartbeats = [m for m in writer.messages() if m.get("type") == "heartbeat"]
    assert heartbeats
    assert heartbeats[0]["provider"] == "loopback"
    assert heartbeats[0]["model"] == "loopback-model"
    assert heartbeats[0]["provider_cache_hit"] is True
    assert heartbeats[0]["phase"] == "waiting"
    assert os.getpid() > 0
