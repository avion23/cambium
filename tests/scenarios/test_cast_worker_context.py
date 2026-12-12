"""Focused CAST worker-context tests covering FSM, accounting, rollover, resilience, and tracker."""

from __future__ import annotations

import asyncio
import json
import subprocess
import time
from pathlib import Path
from typing import Any

import pytest

from cambium import worker_context
from cambium.branch_state import inspect_state
from cambium.checkpoints import (
    MAX_ENVELOPE_ITEMS,
    MAX_OBSERVATION_BYTES,
    ContextForkError,
    load_epoch_checkpoint,
    load_turn_checkpoint,
    tools_sha256,
    write_epoch_checkpoint,
)
from cambium.context_policy import CastPauseReason, CastPhase, CastPolicy
from cambium.diffundo import (
    AuthMode,
    CallResult,
    Diffundo,
    Protocol,
    ProviderConfig,
    ProviderError,
    ProviderOutcome,
    ProviderTier,
)
from cambium.ipc import MAX_LINE_BYTES
from cambium.summary_trunk import (
    SummaryEntry,
    append_summary_entry,
    partition_summary_trunk,
    raw_tail_sha256,
)
from cambium.supervisor_wire import invalid_context_epoch_advanced_fields
from cambium.worker_actions import build_agent_prompt
from cambium.worker_config import AgentConfig


class _CaptureWriter:
    """Minimal asyncio.StreamWriter stand-in collecting NDJSON wire events."""

    def __init__(self) -> None:
        self._buf = bytearray()

    def write(self, data: bytes) -> None:
        self._buf.extend(data)

    async def drain(self) -> None:
        return None

    def messages(self) -> list[dict[str, Any]]:
        return [json.loads(line) for line in self._buf.decode("utf-8").splitlines() if line.strip()]


class _ScriptedSummaryRouter:
    """Minimal summary-capable router supporting scripted results and exceptions."""

    def __init__(
        self,
        responses: list[Any],
        *,
        provider: str = "loopback",
        model: str = "loopback-model",
    ) -> None:
        self._responses = list(responses)
        self.provider = provider
        self.model = model
        self.prompts: list[dict[str, Any]] = []
        self.provider_lease: Any = None
        self.cache_identity: str = ""
        self.rotate_calls: int = 0

    def declared_model(self, _provider: str) -> str | None:
        return self.model

    def rotate_cache_identity(self) -> None:
        self.rotate_calls += 1
        self.cache_identity = f"rotated-{self.rotate_calls}"

    async def call(
        self,
        tier: ProviderTier,
        prompt: dict[str, Any],
        **_kwargs: Any,
    ) -> CallResult:
        self.prompts.append(json.loads(json.dumps(prompt)))
        item = self._responses.pop(0)
        if isinstance(item, BaseException):
            raise item
        if isinstance(item, CallResult):
            return item
        return CallResult(
            content=item,
            provider=self.provider,
            model=self.model,
            tier=tier,
            usage={"prompt_tokens": 200, "completion_tokens": 50, "total_tokens": 250},
            latency_s=0.1,
        )


def _valid_summary_json(objective: str = "read files", outcome: str = "observed state") -> str:
    return json.dumps(
        {
            "objective": objective,
            "outcome": outcome,
            "decisions_added": ["D1: keep raw tail bounded"],
            "decisions_superseded": [],
            "facts_added": ["F1: alpha.txt inspected"],
            "facts_invalidated": [],
            "files_and_symbols_changed": [],
            "verification_results": [],
            "relevant_failed_approaches": [],
            "open_items": ["O1: finish task"],
            "open_items_resolved": [],
            "verification_invalidated": [],
            "verbatim_evidence": [],
        },
        sort_keys=True,
        separators=(",", ":"),
    )


def _make_git_worktree(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-b", "main"], cwd=path, check=True, capture_output=True)
    subprocess.run(
        ["git", "config", "user.email", "test@example.com"],
        cwd=path,
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "config", "user.name", "Test User"],
        cwd=path,
        check=True,
        capture_output=True,
    )
    (path / "alpha.txt").write_text("alpha\n", encoding="utf-8")
    subprocess.run(["git", "add", "alpha.txt"], cwd=path, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "initial"], cwd=path, check=True, capture_output=True)
    return path


def _make_config(
    worktree: Path,
    checkpoint_root: Path,
    *,
    task: str = "inspect repository",
    rolling_compact_threshold_high: int = 100,
    max_transcript_chars: int = 8_000,
    cast_policy: CastPolicy | None = None,
    max_tokens: int = 0,
    max_turns: int = 10,
) -> AgentConfig:
    return AgentConfig(
        task_id="cast-w5-task",
        task=task,
        worktree=worktree,
        base_commit="",
        generation=1,
        fanout_config={"tier": "balanced", "model": "loopback-model"},
        shell_permission=True,
        network_permission=False,
        heartbeat_interval_s=30.0,
        max_wall_s=300.0,
        context_reuse=True,
        rolling_compact=True,
        rolling_compact_threshold_high=rolling_compact_threshold_high,
        max_transcript_chars=max_transcript_chars,
        checkpoint_root=checkpoint_root,
        cast_policy=cast_policy or CastPolicy(),
        max_tokens=max_tokens,
        max_turns=max_turns,
    )


def _initial_base_messages(config: AgentConfig) -> tuple[dict[str, Any], ...]:
    prompt = build_agent_prompt(config.task, [], [], "loopback-model")
    trunk, _tail = partition_summary_trunk(prompt["messages"])
    return tuple(trunk)


def _two_turn_tail(
    *,
    first_obs: str = "A" * 160,
    second_obs: str = "B" * 160,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    turn1 = [
        {
            "role": "user",
            "content": "<cambium-loop-state>budget=90% turn=1 epoch=0</cambium-loop-state>",
        },
        {
            "role": "assistant",
            "content": json.dumps(
                {
                    "type": "tool_call",
                    "calls": [{"name": "read_batch", "arguments": {"paths": ["alpha.txt"]}}],
                }
            ),
        },
        {"role": "user", "content": f"tool read_batch ok=True\n--- alpha.txt ---\n{first_obs}"},
    ]
    turn2 = [
        {
            "role": "assistant",
            "content": json.dumps(
                {
                    "type": "tool_call",
                    "calls": [{"name": "read_batch", "arguments": {"paths": ["beta.txt"]}}],
                }
            ),
        },
        {"role": "user", "content": f"tool read_batch ok=True\n--- beta.txt ---\n{second_obs}"},
    ]
    return turn1, turn2


def _make_env(
    config: AgentConfig,
    router: Any,
    *,
    writer: _CaptureWriter | None = None,
    provider_compat: dict[str, tuple[str, str | None]] | None = None,
    provider_boundaries: dict[str, dict[str, Any]] | None = None,
    soft_cap: int | None = None,
    finalization_cap: int | None = None,
    remaining_turns: int | None = None,
    context_window: int | None = None,
    max_context_messages: int = 512,
) -> worker_context.CompactionEnv:
    return worker_context.CompactionEnv(
        config=config,
        router=router,
        tier=ProviderTier.BALANCED,
        model=getattr(router, "model", "loopback-model"),
        writer=writer,  # type: ignore[arg-type]
        progress=worker_context.AgentProgress(),
        tools=[],
        provider_compat=provider_compat or {},
        provider_boundaries=provider_boundaries or {},
        absolute_wall_deadline=time.time() + 120.0,
        admission_deadline=time.monotonic() + 120.0,
        wall_deadline=time.monotonic() + 180.0,
        run_request_id="req-cast-w5",
        soft_cap=soft_cap,
        finalization_cap=finalization_cap,
        max_context_messages=max_context_messages,
        remaining_turns=remaining_turns,
        context_window=context_window,
    )


def _summary_entry(through_turn: int, label: str) -> SummaryEntry:
    return SummaryEntry(
        type="summary_entry",
        sequence=through_turn,
        source_sha256=raw_tail_sha256([{"role": "user", "content": f"raw-{through_turn}"}]),
        source_message_count=2,
        through_turn=through_turn,
        objective=f"obj-{label}",
        outcome=f"out-{label}",
        decisions_added=(f"D{through_turn}: decision-{label}",),
        decisions_superseded=(),
        facts_added=(f"F{through_turn}: fact-{label}",),
        facts_invalidated=(),
        files_and_symbols_changed=(),
        verification_results=(),
        relevant_failed_approaches=(),
        open_items=(f"O{through_turn}: open-{label}",),
        open_items_resolved=(),
        verification_invalidated=(),
        verbatim_evidence=(),
    )


# ---------------------------------------------------------------------------
# 1. Option 16 — Embedded CastState FSM lifecycle & attribute synchronization
# ---------------------------------------------------------------------------


def test_cast_fsm_lifecycle_fold_defer_clear_and_pause(tmp_path: Path) -> None:
    worktree = _make_git_worktree(tmp_path / "wt")
    config = _make_config(worktree, tmp_path / "cp", rolling_compact_threshold_high=80)
    base = _initial_base_messages(config)
    turn1, turn2 = _two_turn_tail()

    # 1) Defer on retryable bad-JSON contract failure (2 attempts -> defer #1).
    writer = _CaptureWriter()
    router = _ScriptedSummaryRouter(["not-json-1", "not-json-2"])
    state = worker_context.ContinuationState(
        base_messages=base,
        context_continuation=[*turn1, *turn2],
    )
    state.sync_transcript()
    assert state.cast_state.phase is CastPhase.UNINITIALIZED

    folded, pause, state = asyncio.run(
        worker_context.bound_context_continuation(
            turn=3,
            env=_make_env(config, router, writer=writer),
            state=state,
            commits_so_far=[],
            last_turn_checkpoint=2,
        )
    )
    assert folded is False and pause is None
    assert state.cast_state.phase is CastPhase.ACTIVE
    assert state.cast_state.deferrals == 1
    assert state.compaction_deferred is True
    assert state.consecutive_compaction_deferrals == 1

    # 2) Below-threshold check clears compaction_deferred and consecutive deferrals via FSM.
    small_state = worker_context.ContinuationState(
        base_messages=base,
        context_continuation=[{"role": "user", "content": "tiny"}],
        compaction_deferred=True,
        consecutive_compaction_deferrals=1,
        cast_state=state.cast_state,
    )
    folded_small, pause_small, small_state = asyncio.run(
        worker_context.bound_context_continuation(
            turn=4,
            env=_make_env(config, _ScriptedSummaryRouter([])),
            state=small_state,
            commits_so_far=[],
            last_turn_checkpoint=3,
        )
    )
    assert folded_small is False and pause_small is None
    assert small_state.cast_state.last_event == "TurnBelowFoldThreshold"
    assert small_state.cast_state.deferrals == 0
    assert small_state.compaction_deferred is False
    assert small_state.consecutive_compaction_deferrals == 0

    # 3) Second consecutive deferral pauses compaction via CastState -> PAUSED(COMPACTION).
    router2 = _ScriptedSummaryRouter(["still-bad-1", "still-bad-2"])
    folded2, pause2, paused_state = asyncio.run(
        worker_context.bound_context_continuation(
            turn=4,
            env=_make_env(config, router2, writer=writer),
            state=state,
            commits_so_far=[],
            last_turn_checkpoint=3,
        )
    )
    assert folded2 is False
    assert isinstance(pause2, worker_context.CompactionPause)
    assert paused_state.cast_state.phase is CastPhase.PAUSED
    assert paused_state.cast_state.pause_reason is CastPauseReason.COMPACTION
    assert paused_state.consecutive_compaction_deferrals == 2

    # 4) Successful fold advances epoch and resets deferrals.
    router3 = _ScriptedSummaryRouter([_valid_summary_json()])
    folded3, pause3, committed_state = asyncio.run(
        worker_context.bound_context_continuation(
            turn=4,
            env=_make_env(config, router3, writer=writer),
            state=state,
            commits_so_far=[],
            last_turn_checkpoint=3,
        )
    )
    assert folded3 is True and pause3 is None
    assert committed_state.cast_state.phase is CastPhase.ACTIVE
    assert committed_state.cast_state.epoch == 1
    assert committed_state.epoch_count == 1
    assert committed_state.compaction_deferred is False
    assert committed_state.consecutive_compaction_deferrals == 0


# ---------------------------------------------------------------------------
# 2. Option 1 & 2 — Summary account_usage isolation & ordinary fold baseline reset
# ---------------------------------------------------------------------------


def test_account_usage_summary_isolates_coding_baseline_and_ordinary_fold_resets_it(
    tmp_path: Path,
) -> None:
    state = worker_context.ContinuationState()
    coding_turn1 = CallResult(
        content="ok",
        provider="anthropic",
        model="claude-sonnet",
        tier=ProviderTier.BALANCED,
        usage={"prompt_tokens": 5_000, "completion_tokens": 200, "total_tokens": 5_200},
        latency_s=0.1,
    )
    worker_context.account_usage(state, coding_turn1)
    assert state.previous_prompt_tokens == 5_000
    assert state.previous_usage_source == ("anthropic", "claude-sonnet")
    assert state.budget_new_tokens == 5_200

    # Summary call on a different provider/model with cached prefix tokens charges
    # its own uncached prompt + completion without clobbering the coding baseline.
    summary_call = CallResult(
        content="{}",
        provider="summary-provider",
        model="summary-fast",
        tier=ProviderTier.FAST,
        usage={
            "prompt_tokens": 4_500,
            "cached_tokens": 4_000,
            "completion_tokens": 150,
            "total_tokens": 4_650,
        },
        latency_s=0.1,
    )
    worker_context.account_usage(state, summary_call, is_summary=True)
    assert state.previous_prompt_tokens == 5_000
    assert state.previous_usage_source == ("anthropic", "claude-sonnet")
    assert state.budget_new_tokens == 5_200 + 500 + 150
    assert state.cumulative_usage["total_tokens"] == 5_200 + 4_650

    # Now commit an ordinary fold and verify coding baseline resets to (0, None).
    worktree = _make_git_worktree(tmp_path / "wt")
    config = _make_config(worktree, tmp_path / "cp", rolling_compact_threshold_high=80)
    turn1, turn2 = _two_turn_tail()
    state.base_messages = _initial_base_messages(config)
    state.context_continuation = [*turn1, *turn2]
    state.sync_transcript()
    router = _ScriptedSummaryRouter([_valid_summary_json()])
    folded, failure, post_fold = asyncio.run(
        worker_context.bound_context_continuation(
            turn=3,
            env=_make_env(config, router),
            state=state,
            commits_so_far=[],
            last_turn_checkpoint=2,
        )
    )
    assert folded is True and failure is None
    assert post_fold.previous_prompt_tokens == 0
    assert post_fold.previous_usage_source is None
    assert post_fold.current_epoch_checkpoint is not None
    assert post_fold.current_epoch_checkpoint.previous_prompt_tokens == 0

    # Post-fold smaller prompt (e.g. 2_000 < old 5_000) charges full 2_000 re-prefill.
    coding_turn2 = CallResult(
        content="ok",
        provider="anthropic",
        model="claude-sonnet",
        tier=ProviderTier.BALANCED,
        usage={"prompt_tokens": 2_000, "completion_tokens": 100, "total_tokens": 2_100},
        latency_s=0.1,
    )
    budget_before = post_fold.budget_new_tokens
    worker_context.account_usage(post_fold, coding_turn2)
    assert post_fold.budget_new_tokens == budget_before + 2_100


# ---------------------------------------------------------------------------
# 3. Option 7 & 17 — Non-fatal rollover_decision, amortization gate, kept_tail
# ---------------------------------------------------------------------------


def test_rollover_decision_non_fatal_on_irreducible_bounds_and_unmet_savings(
    tmp_path: Path,
) -> None:
    worktree = _make_git_worktree(tmp_path / "wt")
    turn1, turn2 = _two_turn_tail()

    # Case A: token-only overflow with unmeetable min_rollover_savings_tokens -> skip K0, no crash.
    token_policy = CastPolicy(
        max_segments=16,
        max_trunk_tokens=1,
        min_rollover_savings_tokens=999_999,
    )
    cfg_skip = _make_config(
        worktree, tmp_path / "cp_skip", rolling_compact_threshold_high=80, cast_policy=token_policy
    )
    base_skip = tuple(
        append_summary_entry(list(_initial_base_messages(cfg_skip)), _summary_entry(1, "s1"))
    )
    writer_skip = _CaptureWriter()
    router_skip = _ScriptedSummaryRouter([_valid_summary_json()])
    state_skip = worker_context.ContinuationState(
        base_messages=base_skip,
        context_continuation=[*turn1, *turn2],
        epoch_count=1,
    )
    folded_skip, err_skip, out_skip = asyncio.run(
        worker_context.bound_context_continuation(
            turn=3,
            env=_make_env(cfg_skip, router_skip, writer=writer_skip),
            state=state_skip,
            commits_so_far=[],
            last_turn_checkpoint=2,
        )
    )
    assert folded_skip is True and err_skip is None
    assert router_skip.rotate_calls == 0
    assert out_skip.base_messages is not None and len(out_skip.base_messages) == 4  # S+M+2 entries
    assert any(
        m.get("type") == "log" and "cast_k0_rollover_skipped" in m.get("message", "")
        for m in writer_skip.messages()
    )

    # Case B: hard segment overflow with unmeetable min_rollover_savings_tokens -> apply K0 + warn.
    seg_policy = CastPolicy(
        max_segments=1,
        max_trunk_tokens=1,
        min_rollover_savings_tokens=999_999,
    )
    cfg_apply = _make_config(
        worktree, tmp_path / "cp_apply", rolling_compact_threshold_high=80, cast_policy=seg_policy
    )
    base_apply = tuple(
        append_summary_entry(list(_initial_base_messages(cfg_apply)), _summary_entry(1, "s1"))
    )
    writer_apply = _CaptureWriter()
    router_apply = _ScriptedSummaryRouter([_valid_summary_json()])
    state_apply = worker_context.ContinuationState(
        base_messages=base_apply,
        context_continuation=[*turn1, *turn2],
        epoch_count=1,
    )
    folded_apply, err_apply, out_apply = asyncio.run(
        worker_context.bound_context_continuation(
            turn=3,
            env=_make_env(cfg_apply, router_apply, writer=writer_apply),
            state=state_apply,
            commits_so_far=[],
            last_turn_checkpoint=2,
        )
    )
    assert folded_apply is True and err_apply is None
    assert router_apply.rotate_calls == 1
    assert out_apply.base_messages is not None and len(out_apply.base_messages) == 3  # S+M+K0
    assert any(
        m.get("type") == "log" and "cast_k0_rollover_warning" in m.get("message", "")
        for m in writer_apply.messages()
    )


def test_select_fold_range_preserves_oversized_kept_tail_when_fold_tail_non_empty(
    tmp_path: Path,
) -> None:
    worktree = _make_git_worktree(tmp_path / "wt")
    turn1, turn2 = _two_turn_tail(first_obs="X" * 200, second_obs="Y" * 2_000)
    config = _make_config(
        worktree,
        tmp_path / "cp",
        rolling_compact_threshold_high=100,
        max_transcript_chars=1_000,
    )
    base = _initial_base_messages(config)
    state = worker_context.ContinuationState(
        base_messages=base,
        context_continuation=[*turn1, *turn2],
    )
    router = _ScriptedSummaryRouter([_valid_summary_json()])
    folded, err, out = asyncio.run(
        worker_context.bound_context_continuation(
            turn=3,
            env=_make_env(config, router),
            state=state,
            commits_so_far=[],
            last_turn_checkpoint=2,
        )
    )
    assert folded is True and err is None
    # kept_tail (turn2 with oversized tool output) MUST survive for the model to read!
    assert out.context_continuation == turn2
    assert out.current_epoch_checkpoint is not None
    assert out.current_epoch_checkpoint.continuation_suffix == turn2


def test_amortization_gate_respects_finalized_remaining_turns_and_context_window(
    tmp_path: Path,
) -> None:
    worktree = _make_git_worktree(tmp_path / "wt")
    turn1, turn2 = _two_turn_tail(first_obs="A" * 5_000, second_obs="B" * 5_000)
    config = _make_config(worktree, tmp_path / "cp", rolling_compact_threshold_high=400)
    base = _initial_base_messages(config)

    # 1) finalized=True skips non-capacity fold.
    fin_state = worker_context.ContinuationState(
        base_messages=base,
        context_continuation=[*turn1, *turn2],
        finalized=True,
    )
    folded_fin, err_fin, _ = asyncio.run(
        worker_context.bound_context_continuation(
            turn=5,
            env=_make_env(config, _ScriptedSummaryRouter([])),
            state=fin_state,
            commits_so_far=[],
        )
    )
    assert folded_fin is False and err_fin is None

    # 2) remaining_turns=1 skips non-capacity fold.
    last_turn_state = worker_context.ContinuationState(
        base_messages=base,
        context_continuation=[*turn1, *turn2],
    )
    folded_rem, err_rem, _ = asyncio.run(
        worker_context.bound_context_continuation(
            turn=5,
            env=_make_env(config, _ScriptedSummaryRouter([]), remaining_turns=1),
            state=last_turn_state,
            commits_so_far=[],
        )
    )
    assert folded_rem is False and err_rem is None

    # 3) context_window hard capacity overrides finalized & remaining_turns=1.
    router_cap = _ScriptedSummaryRouter([_valid_summary_json()])
    folded_cap, err_cap, out_cap = asyncio.run(
        worker_context.bound_context_continuation(
            turn=5,
            env=_make_env(
                config,
                router_cap,
                remaining_turns=1,
                context_window=2_000,
            ),
            state=fin_state,
            commits_so_far=[],
            last_turn_checkpoint=4,
        )
    )
    assert folded_cap is True and err_cap is None
    assert out_cap.epoch_count == 1


# ---------------------------------------------------------------------------
# 4. Option 9 & 10 — Commit-before-rotate, content_flagged, finalization_cap,
#    first-fold event, turn-0 deferral, truncated M, child id cap, compact JSON
# ---------------------------------------------------------------------------


def test_k0_commit_before_rotate_preserves_router_on_checkpoint_failure_and_rotates_after_verify(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    worktree = _make_git_worktree(tmp_path / "wt")
    codex_provider = ProviderConfig(
        name="codex",
        base_url="https://chatgpt.com/backend-api/codex/responses",
        api_key_env="",
        model="gpt-5-codex",
        tier=ProviderTier.BALANCED,
        protocol=Protocol.CODEX_RESPONSES,
        auth=AuthMode.CODEX_CHATGPT,
    )
    codex_boundary = {
        "provider": "codex",
        "endpoint": "codex-profile",
        "authmode": "codex_chatgpt",
        "api_key_env": "",
        "provider_env_keys": [],
        "authorized_providers": None,
        "authorized_providers_explicit": False,
        "protocol": "codex_responses",
        "model": "gpt-5-codex",
        "tier": "balanced",
        "reasoning_effort": "medium",
        "provider_config_path": "codex.toml",
    }
    router = Diffundo([codex_provider], task_id="cast-w5-task")
    router.bind_provider(
        "codex", "gpt-5-codex", root_task_id="cast-w5-task", cache_identity="old-id"
    )
    assert router.cache_identity == "old-id"

    async def fake_summary_call(
        tier: ProviderTier, _prompt: dict[str, Any], **_kw: Any
    ) -> CallResult:
        return CallResult(
            content=_valid_summary_json(),
            provider="codex",
            model="gpt-5-codex",
            tier=tier,
            usage={"prompt_tokens": 100, "completion_tokens": 30, "total_tokens": 130},
            latency_s=0.1,
        )

    monkeypatch.setattr(router, "summary_call", fake_summary_call)

    cfg = _make_config(
        worktree,
        tmp_path / "cp",
        rolling_compact_threshold_high=80,
        cast_policy=CastPolicy(max_segments=1),
    )
    base = tuple(append_summary_entry(list(_initial_base_messages(cfg)), _summary_entry(1, "s1")))
    turn1, turn2 = _two_turn_tail()

    # Part 1: verification fails -> router.cache_identity MUST remain "old-id"!
    real_load = worker_context.load_epoch_checkpoint

    def failing_load(*_args: Any, **_kwargs: Any) -> Any:
        raise ContextForkError("simulated verify failure")

    monkeypatch.setattr(worker_context, "load_epoch_checkpoint", failing_load)
    env_fail = _make_env(
        cfg,
        router,
        provider_compat={"codex": ("codex_responses", "medium")},
        provider_boundaries={"codex": codex_boundary},
    )
    state_fail = worker_context.ContinuationState(
        base_messages=base,
        context_continuation=[*turn1, *turn2],
        epoch_count=1,
    )
    folded_fail, err_fail, _ = asyncio.run(
        worker_context.bound_context_continuation(
            turn=3,
            env=env_fail,
            state=state_fail,
            commits_so_far=[],
            last_turn_checkpoint=2,
        )
    )
    assert folded_fail is False and isinstance(err_fail, str)
    assert "simulated verify failure" in err_fail
    assert router.cache_identity == "old-id"

    # Part 2: verification succeeds -> router rotates AFTER verify to exact checkpoint identity.
    monkeypatch.setattr(worker_context, "load_epoch_checkpoint", real_load)
    state_ok = worker_context.ContinuationState(
        base_messages=base,
        context_continuation=[*turn1, *turn2],
        epoch_count=1,
    )
    folded_ok, err_ok, out_ok = asyncio.run(
        worker_context.bound_context_continuation(
            turn=3,
            env=env_fail,
            state=state_ok,
            commits_so_far=[],
            last_turn_checkpoint=2,
        )
    )
    assert folded_ok is True and err_ok is None
    assert out_ok.current_epoch_checkpoint is not None
    new_id = out_ok.current_epoch_checkpoint.cache_key.cache_identity
    assert new_id and new_id != "old-id"
    assert router.cache_identity == new_id


def test_second_content_flagged_defers_when_unforced_and_fails_when_forced(tmp_path: Path) -> None:
    worktree = _make_git_worktree(tmp_path / "wt")
    cfg = _make_config(worktree, tmp_path / "cp", rolling_compact_threshold_high=80)
    base = _initial_base_messages(cfg)
    turn1, turn2 = _two_turn_tail()

    flagged = ProviderError(
        "loopback",
        ProviderOutcome.CONTENT_FLAGGED,
        "content_flagged",
    )

    # Unforced: 2nd content_flagged routes to _defer_compaction instead of failing.
    writer = _CaptureWriter()
    router_unforced = _ScriptedSummaryRouter([flagged, flagged])
    state_unforced = worker_context.ContinuationState(
        base_messages=base,
        context_continuation=[*turn1, *turn2],
    )
    state_unforced.sync_transcript()
    folded, pause, out = asyncio.run(
        worker_context.bound_context_continuation(
            turn=3,
            env=_make_env(cfg, router_unforced, writer=writer),
            state=state_unforced,
            commits_so_far=[],
            force=False,
            last_turn_checkpoint=2,
        )
    )
    assert folded is False and pause is None
    assert out.compaction_deferred is True
    assert out.consecutive_compaction_deferrals == 1
    assert any(m.get("type") == "compaction_deferred" for m in writer.messages())
    assert not any(m.get("type") == "compaction_failed" for m in writer.messages())

    # Forced: 2nd content_flagged still fails closed.
    writer_forced = _CaptureWriter()
    router_forced = _ScriptedSummaryRouter([flagged, flagged])
    state_forced = worker_context.ContinuationState(
        base_messages=base,
        context_continuation=[*turn1, *turn2],
    )
    folded_f, err_f, _ = asyncio.run(
        worker_context.bound_context_continuation(
            turn=3,
            env=_make_env(cfg, router_forced, writer=writer_forced),
            state=state_forced,
            commits_so_far=[],
            force=True,
            last_turn_checkpoint=2,
        )
    )
    assert folded_f is False
    assert isinstance(err_f, str) and "content filter" in err_f
    assert any(m.get("type") == "compaction_failed" for m in writer_forced.messages())


def test_finalization_cap_during_summary_flush_returns_budget_pause_without_double_wrap(
    tmp_path: Path,
) -> None:
    worktree = _make_git_worktree(tmp_path / "wt")
    cfg = _make_config(worktree, tmp_path / "cp", rolling_compact_threshold_high=80, max_tokens=500)
    base = _initial_base_messages(cfg)
    turn1, turn2 = _two_turn_tail()

    big_summary_result = CallResult(
        content=_valid_summary_json(),
        provider="loopback",
        model="loopback-model",
        tier=ProviderTier.BALANCED,
        usage={"prompt_tokens": 700, "completion_tokens": 100, "total_tokens": 800},
        latency_s=0.1,
    )
    writer = _CaptureWriter()
    router = _ScriptedSummaryRouter([big_summary_result])
    state = worker_context.ContinuationState(
        base_messages=base,
        context_continuation=[*turn1, *turn2],
        budget_new_tokens=300,
    )
    folded, pause, out = asyncio.run(
        worker_context.bound_context_continuation(
            turn=3,
            env=_make_env(cfg, router, writer=writer, soft_cap=400, finalization_cap=600),
            state=state,
            commits_so_far=[],
            last_turn_checkpoint=2,
        )
    )
    assert folded is False
    assert isinstance(pause, worker_context.BudgetPause)
    assert pause.turn == 3
    assert "final synthesis failed" not in str(pause)
    assert out.cast_state.phase is CastPhase.PAUSED
    assert out.cast_state.pause_reason is CastPauseReason.TOKEN_BUDGET
    assert not any(m.get("type") == "compaction_failed" for m in writer.messages())


def test_first_fold_emits_context_epoch_advanced_with_folded_from_zero(tmp_path: Path) -> None:
    worktree = _make_git_worktree(tmp_path / "wt")
    cfg = _make_config(worktree, tmp_path / "cp", rolling_compact_threshold_high=80)
    base = _initial_base_messages(cfg)
    turn1, turn2 = _two_turn_tail()
    writer = _CaptureWriter()
    router = _ScriptedSummaryRouter([_valid_summary_json()])
    state = worker_context.ContinuationState(
        base_messages=base,
        context_continuation=[*turn1, *turn2],
        epoch_count=0,
    )
    folded, err, out = asyncio.run(
        worker_context.bound_context_continuation(
            turn=3,
            env=_make_env(cfg, router, writer=writer),
            state=state,
            commits_so_far=[],
            last_turn_checkpoint=2,
        )
    )
    assert folded is True and err is None
    assert out.epoch_count == 1
    advanced = [m for m in writer.messages() if m.get("type") == "context_epoch_advanced"]
    assert len(advanced) == 1
    assert advanced[0]["epoch"] == 1
    assert advanced[0]["folded_from_epoch"] == 0
    assert invalid_context_epoch_advanced_fields(advanced[0]) == []


def test_pre_turn_one_deferral_writes_turn_zero_checkpoint(tmp_path: Path) -> None:
    worktree = _make_git_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"
    cfg = _make_config(worktree, cp_root, rolling_compact_threshold_high=80)
    base = _initial_base_messages(cfg)
    turn1, turn2 = _two_turn_tail()
    router = _ScriptedSummaryRouter(["bad-1", "bad-2"])
    state = worker_context.ContinuationState(
        base_messages=base,
        context_continuation=[*turn1, *turn2],
        compaction_deferred=True,
        consecutive_compaction_deferrals=1,
    )
    state.sync_transcript()
    folded, pause, _ = asyncio.run(
        worker_context.bound_context_continuation(
            turn=1,
            env=_make_env(cfg, router),
            state=state,
            commits_so_far=[],
            last_turn_checkpoint=None,
        )
    )
    assert folded is False
    assert isinstance(pause, worker_context.CompactionPause)
    assert pause.turn == 0
    assert pause.checkpoint_ref.endswith("turn-000.json")
    loaded = load_turn_checkpoint(cfg, pause.checkpoint_ref)
    assert loaded["turn"] == 0
    assert loaded["suspension_reason"] == "compaction"


def test_restore_turn_context_matches_fitted_truncated_task_without_duplicating_m(
    tmp_path: Path,
) -> None:
    worktree = _make_git_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"
    huge_task = "Analyze module invariants: " + ("Q" * (MAX_OBSERVATION_BYTES + 2_000))
    cfg = _make_config(worktree, cp_root, task=huge_task)
    initial_prompt = build_agent_prompt(cfg.task, [], [], "loopback-model")
    task_msg = initial_prompt["messages"][1]
    transcript = [
        task_msg,
        {"role": "assistant", "content": '{"type":"tool_call","calls":[]}'},
        {"role": "user", "content": "tool read_batch ok=True\nhello"},
    ]
    cp_path = worker_context.write_checkpoint_file(
        cfg,
        turn=1,
        transcript=transcript,
        usage={"total_tokens": 10},
        commits_so_far=[],
        no_progress_actions=0,
    )
    assert cp_path is not None
    loaded = load_turn_checkpoint(cfg, cp_path.relative_to(cp_root).as_posix())
    assert loaded["transcript"][0] != task_msg  # Confirmed truncated by fit_checkpoint_messages.

    trunk, tail, synced = worker_context.restore_turn_context(
        loaded["transcript"], cfg, [], "loopback-model"
    )
    assert len(trunk) == 2
    assert trunk[1] == task_msg
    assert not any(
        isinstance(m.get("content"), str) and m["content"].startswith("<cambium-task>")
        for m in tail
    )
    assert len(tail) == 2
    assert synced[0] == task_msg


def test_compaction_fold_bounds_and_deduplicates_admitted_child_task_ids(tmp_path: Path) -> None:
    worktree = _make_git_worktree(tmp_path / "wt")
    cfg = _make_config(worktree, tmp_path / "cp", rolling_compact_threshold_high=50)
    base = _initial_base_messages(cfg)
    delegate_msgs: list[dict[str, Any]] = []
    # Emit 20 distinct delegate child ids plus duplicates across the epoch tail.
    for idx in range(20):
        cid = f"child-{idx:02d}"
        delegate_msgs.append(
            {
                "role": "assistant",
                "content": json.dumps(
                    {
                        "type": "tool_call",
                        "calls": [{"name": "delegate", "arguments": {"child_task_id": cid}}],
                    }
                ),
            }
        )
        delegate_msgs.append({"role": "user", "content": f"tool delegate ok=True\n{cid}"})
    # Duplicate an early child id to verify deduplication.
    delegate_msgs.append(
        {
            "role": "assistant",
            "content": json.dumps(
                {
                    "type": "tool_call",
                    "calls": [{"name": "delegate", "arguments": {"child_task_id": "child-00"}}],
                }
            ),
        }
    )
    delegate_msgs.append({"role": "user", "content": "tool delegate ok=True\nchild-00-dup"})

    router = _ScriptedSummaryRouter([_valid_summary_json()])
    state = worker_context.ContinuationState(
        base_messages=base,
        context_continuation=delegate_msgs,
    )
    folded, err, out = asyncio.run(
        worker_context.bound_context_continuation(
            turn=21,
            env=_make_env(cfg, router),
            state=state,
            commits_so_far=[],
            last_turn_checkpoint=20,
        )
    )
    assert folded is True and err is None
    assert out.current_epoch_checkpoint is not None
    child_ids = list(out.current_epoch_checkpoint.admitted_child_task_ids)
    assert len(child_ids) == MAX_ENVELOPE_ITEMS
    assert len(set(child_ids)) == MAX_ENVELOPE_ITEMS
    assert child_ids == [f"child-{i:02d}" for i in range(4, 20)]


def test_write_checkpoint_file_uses_compact_json_for_512_messages(tmp_path: Path) -> None:
    worktree = _make_git_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"
    cfg = _make_config(worktree, cp_root)
    transcript = [
        {"role": "user" if i % 2 == 0 else "assistant", "content": f"msg-{i}-" + ("x" * 120)}
        for i in range(512)
    ]
    cp_path = worker_context.write_checkpoint_file(
        cfg,
        turn=10,
        transcript=transcript,
        usage={"total_tokens": 5_000},
        commits_so_far=[],
        no_progress_actions=0,
    )
    assert cp_path is not None
    raw = cp_path.read_text(encoding="utf-8")
    assert "\n" not in raw
    assert len(raw.encode("utf-8")) < MAX_LINE_BYTES * 4
    loaded = load_turn_checkpoint(cfg, cp_path.relative_to(cp_root).as_posix())
    assert len(loaded["transcript"]) == 512


# ---------------------------------------------------------------------------
# 5. Option 4 & 11 — strict_pin lineage binding, SituationTracker fixes, async git
# ---------------------------------------------------------------------------


def test_bind_router_checkpoint_lineage_propagates_strict_pin(tmp_path: Path) -> None:
    worktree = _make_git_worktree(tmp_path / "wt")
    cfg = _make_config(worktree, tmp_path / "cp")
    base = _initial_base_messages(cfg)
    provider_cfg = ProviderConfig(
        name="codex",
        base_url="https://chatgpt.com/backend-api/codex/responses",
        api_key_env="",
        model="gpt-5-codex",
        tier=ProviderTier.BALANCED,
        protocol=Protocol.CODEX_RESPONSES,
        auth=AuthMode.CODEX_CHATGPT,
    )
    boundary = {
        "provider": "codex",
        "endpoint": "codex-profile",
        "authmode": "codex_chatgpt",
        "api_key_env": "",
        "provider_env_keys": [],
        "authorized_providers": None,
        "authorized_providers_explicit": False,
        "protocol": "codex_responses",
        "model": "gpt-5-codex",
        "tier": "balanced",
        "reasoning_effort": "medium",
        "provider_config_path": "codex.toml",
    }
    cp = write_epoch_checkpoint(
        cfg,
        turn=1,
        epoch=1,
        provider_messages=list(base),
        continuation_suffix=[],
        provider="codex",
        model="gpt-5-codex",
        cache_identity="pin-cache-id",
        tools_sha256=tools_sha256([]),
        provider_compat={"codex": ("codex_responses", "medium")},
        provider_boundary=boundary,
    )
    assert cp is not None
    verified = load_epoch_checkpoint(cfg, cp.checkpoint_ref, expect_task_id=True)

    # Real Diffundo: strict_pin=True sets router._strict_pin; strict_pin=False leaves it False.
    router_loose = Diffundo([provider_cfg], task_id="cast-w5-task", strict_pin=False)
    worker_context.bind_router_checkpoint_lineage(
        router_loose, verified, "cast-w5-task", strict_pin=False
    )
    assert router_loose._strict_pin is False

    router_strict = Diffundo([provider_cfg], task_id="cast-w5-task", strict_pin=False)
    worker_context.bind_router_checkpoint_lineage(
        router_strict, verified, "cast-w5-task", strict_pin=True
    )
    assert router_strict._strict_pin is True
    assert router_strict.cache_identity == "pin-cache-id"

    # Custom router exposing strict_pin kwarg receives it directly.
    captured: dict[str, Any] = {}

    class _KwargPinRouter:
        def bind_provider(
            self,
            provider: str,
            model: str,
            *,
            root_task_id: str = "",
            cache_identity: str = "",
            strict_pin: bool = False,
        ) -> None:
            captured.update(
                provider=provider,
                model=model,
                root_task_id=root_task_id,
                cache_identity=cache_identity,
                strict_pin=strict_pin,
            )

    worker_context.bind_router_checkpoint_lineage(
        _KwargPinRouter(), verified, "cast-w5-task", strict_pin=True
    )
    assert captured["strict_pin"] is True
    assert captured["cache_identity"] == "pin-cache-id"


def test_situation_tracker_tuple_cache_key_and_multi_attempt_turn1_prior_usage(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Part 1: cache key is (branch_id, context_epoch, base_messages) tuple reference.
    tracker = worker_context.SituationTracker()
    base_a = ({"role": "system", "content": "sys"}, {"role": "user", "content": "task-a"})
    base_b = ({"role": "system", "content": "sys"}, {"role": "user", "content": "task-b"})
    calls = 0
    real_extract = worker_context.extract_epoch_snapshot

    def counting_extract(*args: Any, **kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        return real_extract(*args, **kwargs)

    monkeypatch.setattr(worker_context, "extract_epoch_snapshot", counting_extract)
    tail = [{"role": "user", "content": "hello"}]
    tracker.resolve_epoch_snapshot(
        base_messages=base_a, context_continuation=tail, branch_id="b1", context_epoch=0
    )
    assert calls == 1
    # Same (branch_id, epoch, base_messages) hits cache.
    tracker.resolve_epoch_snapshot(
        base_messages=base_a, context_continuation=tail, branch_id="b1", context_epoch=0
    )
    assert calls == 1
    # Changing branch_id misses cache.
    tracker.resolve_epoch_snapshot(
        base_messages=base_a, context_continuation=tail, branch_id="b2", context_epoch=0
    )
    assert calls == 2
    # Changing base_messages tuple reference misses cache.
    tracker.resolve_epoch_snapshot(
        base_messages=base_b, context_continuation=tail, branch_id="b2", context_epoch=0
    )
    assert calls == 3

    # Part 2: multi-attempt Turn 1 failures do not drift prior_usage_state.
    worktree = _make_git_worktree(tmp_path / "wt")
    cfg = _make_config(worktree, tmp_path / "cp")
    events = worker_context.initial_situation_events(cfg, worktree, worktree, "main", [])
    pre_turn1_state = inspect_state(events)

    # Attempt 1 failed, attempt 2 failed, attempt 3 succeeded — all on turn=1.
    worker_context.append_situation_event(
        events,
        "usage_event",
        cfg.task_id,
        turn=1,
        provider="p1",
        model="m1",
        usage={},
        outcome="rate_limited",
    )
    worker_context.append_situation_event(
        events,
        "usage_event",
        cfg.task_id,
        turn=1,
        provider="p1",
        model="m1",
        usage={},
        outcome="timeout",
    )
    worker_context.append_situation_event(
        events,
        "usage_event",
        cfg.task_id,
        turn=1,
        provider="p1",
        model="m1",
        usage={"input_tokens": 100, "output_tokens": 20, "total_tokens": 120},
        call_kind="agent",
    )

    t2 = worker_context.SituationTracker(events=events)
    t2.sync(cfg.task_id)
    assert t2.prior_usage_state == pre_turn1_state

    # Fallback non-tracker worker_situation_state agrees on prior snapshot too.
    sit_from_tracker = worker_context.worker_situation_state(
        config=cfg,
        worktree=worktree,
        repository=worktree,
        branch="main",
        tools=[],
        events=events,
        model="m1",
        last_provider="p1",
        turn=2,
        epoch_count=0,
        current_epoch_checkpoint=None,
        base_messages=None,
        context_continuation=[],
        wall_deadline=time.monotonic() + 60.0,
        reduced_state=t2.state,
        prior_usage_state=t2.prior_usage_state,
    )
    sit_from_fallback = worker_context.worker_situation_state(
        config=cfg,
        worktree=worktree,
        repository=worktree,
        branch="main",
        tools=[],
        events=events,
        model="m1",
        last_provider="p1",
        turn=2,
        epoch_count=0,
        current_epoch_checkpoint=None,
        base_messages=None,
        context_continuation=[],
        wall_deadline=time.monotonic() + 60.0,
    )
    assert isinstance(sit_from_tracker, worker_context.WorkerSituationState)
    assert isinstance(sit_from_fallback, worker_context.WorkerSituationState)
    assert sit_from_tracker.prior_epoch_snapshot == sit_from_fallback.prior_epoch_snapshot


def test_async_situation_git_snapshot_matches_sync_on_real_worktree(tmp_path: Path) -> None:
    worktree = _make_git_worktree(tmp_path / "wt")
    sync_clean = worker_context.situation_git_snapshot(worktree)
    async_clean = asyncio.run(worker_context.async_situation_git_snapshot(worktree))
    assert async_clean == sync_clean
    assert async_clean[0] is not None and async_clean[1] is False

    (worktree / "alpha.txt").write_text("modified\n", encoding="utf-8")
    sync_dirty = worker_context.situation_git_snapshot(worktree)
    async_dirty = asyncio.run(worker_context.async_situation_git_snapshot(worktree))
    assert async_dirty == sync_dirty
    assert async_dirty[0] == async_clean[0] and async_dirty[1] is True

    cfg = _make_config(worktree, tmp_path / "cp")
    events = worker_context.initial_situation_events(cfg, worktree, worktree, "main", [])
    sit = worker_context.worker_situation_state(
        config=cfg,
        worktree=worktree,
        repository=worktree,
        branch="main",
        tools=[],
        events=events,
        model="m1",
        last_provider=None,
        turn=1,
        epoch_count=0,
        current_epoch_checkpoint=None,
        base_messages=None,
        context_continuation=[],
        wall_deadline=time.monotonic() + 60.0,
        git_snapshot=async_dirty,
    )
    assert sit.artifacts.worktree_head == async_dirty[0]
    assert sit.artifacts.dirty is True
