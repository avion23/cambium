"""Provider-backed worker entry point (python -m cambium.worker).

The bounded agent loop owns action execution, budget accounting and delegation.
Wire lifecycle, reuse and fenced commit finalization live in worker_wire;
context checkpoints and CAST folding live in worker_context. See
docs/architecture/architecture.md for the protocol and ownership boundaries.
"""

from __future__ import annotations

import asyncio
import copy
import logging
import secrets
import sys
import threading
import time
from collections.abc import Mapping, Sequence
from dataclasses import replace
from itertools import count
from pathlib import Path
from typing import Any, Literal, cast

from cambium.checkpoints import (
    BUDGET_SUSPENSION_REASONS,
    MAX_CONTEXT_MESSAGES,
    MAX_OBSERVATION_BYTES,
    SUSPENSION_REASONS,
    ContextCheckpoint,
    ContextForkError,
    cap_utf8,
    load_epoch_checkpoint,
    load_turn_checkpoint,
    provider_boundary,
    tools_sha256,
    workspace_hash,
    write_epoch_checkpoint,
)
from cambium.checkpoints import (
    MAX_ENVELOPE_ITEMS as MAX_ENVELOPE_ITEMS,
)
from cambium.checkpoints import (
    MAX_RESPONSE_CHUNK_BYTES as MAX_RESPONSE_CHUNK_BYTES,
)
from cambium.checkpoints import (
    MAX_RESPONSE_CHUNKS as MAX_RESPONSE_CHUNKS,
)
from cambium.checkpoints import (
    MAX_RESPONSE_DURABLE_CHUNKS as MAX_RESPONSE_DURABLE_CHUNKS,
)
from cambium.checkpoints import (
    MAX_RESPONSE_DURABLE_TOTAL_BYTES as MAX_RESPONSE_DURABLE_TOTAL_BYTES,
)
from cambium.checkpoints import (
    MAX_RESPONSE_TOTAL_BYTES as MAX_RESPONSE_TOTAL_BYTES,
)
from cambium.context_policy import (
    BudgetExceeded,
    CastLineage,
    CastPauseReason,
    CastPhase,
    CloseContext,
    DelegateSuspended,
    InitContext,
    ResumePause,
)
from cambium.diffundo import (
    AllProvidersFailed,
    Diffundo,
    ProviderError,
    ProviderTier,
)
from cambium.lint_diag import LintDiag
from cambium.prompts import FINISH_ACTION_EXAMPLE
from cambium.provider_config import load_providers
from cambium.summary_trunk import (
    SummaryTrunkError,
    partition_summary_trunk,
    semantic_continuation_messages,
)
from cambium.tools import (
    ToolContext,
    ToolPermissionPolicy,
    ToolResult,
    is_parallel_shell_call,
    run_shell_batch,
    run_tool,
)
from cambium.worker_actions import (
    CONCURRENT_TOOL_NAMES,
    FINAL_SYNTHESIS_DIRECTIVE,
    FINAL_SYNTHESIS_HEADROOM_RATIO,
    FINAL_SYNTHESIS_MIN_HEADROOM_TOKENS,
    SOFT_TOKEN_CAP_RATIO,
    ProgressDetector,
    attempt_failure_usage_events,
    build_agent_prompt,
    canonical_action_message,
    child_result_lines,
    cumulative_provider_metadata,
    exposed_tool_schemas,
    final_synthesis_message,
    fork_prompt,
    is_evidence_read_call,
    parent_envelope_message,
    parse_provider_action,
    permission_denied,
    phase_failure,
    prose_finish_action,
    provider_call_failure_reason,
    resolve_fork_prefix,
    success_usage_event,
    tool_observation,
    usage_error,
    usage_total,
)
from cambium.worker_actions import (
    REPEATED_EVIDENCE_DIRECTIVE as REPEATED_EVIDENCE_DIRECTIVE,
)
from cambium.worker_actions import (
    REPEATED_EVIDENCE_FINALIZATION_DIRECTIVE as REPEATED_EVIDENCE_FINALIZATION_DIRECTIVE,
)
from cambium.worker_config import (
    DEFAULT_MAX_TOKENS as DEFAULT_MAX_TOKENS,
)
from cambium.worker_config import (
    DEFAULT_MAX_TURNS as DEFAULT_MAX_TURNS,
)
from cambium.worker_config import (
    DEFAULT_MAX_WALL_S as DEFAULT_MAX_WALL_S,
)
from cambium.worker_config import (
    DEFAULT_PROGRESS_WINDOW as DEFAULT_PROGRESS_WINDOW,
)
from cambium.worker_config import (
    HEARTBEAT_INTERVAL_S as HEARTBEAT_INTERVAL_S,
)
from cambium.worker_config import (
    MAX_ACTION_CONTENT_BYTES,
    MAX_CONSECUTIVE_PROVIDER_BOUNDARY_DEGRADATIONS,
    MAX_SUMMARY_CHARS,
    AgentConfig,
    GenerationFenceError,
    TaskStatus,
    apply_fanout_reasoning_effort,
    bounded_text,
    config_from_run,
    fanout_budget_usd,
    provider_fanout_config,
    provider_path,
    provider_router,
    require_generation,
    resume_checkpoint_kind,
    user_summary,
)
from cambium.worker_config import (
    MAX_CONSECUTIVE_INVALID_ACTIONS as MAX_CONSECUTIVE_INVALID_ACTIONS,
)
from cambium.worker_config import (
    MAX_ENVELOPE_FIELD_CHARS as MAX_ENVELOPE_FIELD_CHARS,
)
from cambium.worker_config import (
    MAX_REJECTION_FEEDBACK_CHARS as MAX_REJECTION_FEEDBACK_CHARS,
)
from cambium.worker_config import (
    WALL_STOP_GRACE_S as WALL_STOP_GRACE_S,
)
from cambium.worker_config import (
    git as git,
)
from cambium.worker_context import (
    AgentProgress,
    BudgetPause,
    CompactionEnv,
    CompactionPause,
    ContinuationState,
    SituationTracker,
    WallPause,
    account_usage,
    append_resume_situation_events,
    append_situation_event,
    arm_finalization,
    async_situation_git_snapshot,
    bind_router_checkpoint_lineage,
    bind_router_provider,
    bound_context_continuation,
    call_provider,
    context_state_message,
    emit_checkpoint,
    emit_context_checkpoint,
    emit_provider_boundary_degraded,
    emit_usage_event,
    finalization_due,
    initial_situation_events,
    persist_checkpoint,
    record_situation_tool,
    record_situation_usage,
    restore_turn_context,
    router_cache_identity,
    situation_frame_provenance,
    situation_git_identity,
    situation_message,
    worker_situation_state,
    write_checkpoint_file,
)
from cambium.worker_wire import (
    await_tool_lifecycle_ack,
    cancel_terminal_if_requested,
    emit_child_proposal,
    emit_tool_event,
    finalize_worktree,
    finish_tool_lifecycle,
    loop_result_envelope,
    open_stdio,
    run_task,
    run_tool_with_lifecycle,
    run_wire,
    send_task_event,
    terminal_action_record,
    tool_progress_callback,
)
from cambium.worker_wire import (
    send as send,
)


def _loop_failure_outcome(loop_outcome: dict[str, Any]) -> dict[str, Any]:
    outcome = loop_result_envelope(
        loop_outcome,
        status=loop_outcome.get("status", "failed"),
        failure_reason=loop_outcome.get("failure_reason"),
        requires_commit=bool(loop_outcome.get("requires_commit", False)),
    )
    if outcome["status"] == TaskStatus.SUSPENDED.value:
        outcome["epoch"] = loop_outcome.get("epoch")
        outcome["checkpoint_ref"] = loop_outcome.get("checkpoint_ref")
        if loop_outcome.get("suspension_reason") in SUSPENSION_REASONS:
            outcome["suspension_reason"] = loop_outcome["suspension_reason"]
    return outcome


async def do_work(
    run: dict[str, Any],
    stop: threading.Event,
    *,
    config: AgentConfig | None = None,
    writer: asyncio.StreamWriter | None = None,
    progress: AgentProgress | None = None,
    lifecycle_ack_waiters: dict[tuple[str, str], asyncio.Future[dict[str, Any]]] | None = None,
) -> dict[str, Any]:
    """Execute one task and return the outcome dict (result-envelope shape).

    Tasks without ``fanout_config`` fail closed; provider-backed tasks run the
    bounded agent loop and then ``finalize_worktree``.
    """
    if provider_fanout_config(run) is None:
        return {
            "status": "failed",
            "failure_reason": (
                "task has no provider configuration (fanout_config); "
                "the deterministic marker worker was removed"
            ),
            "commits": [],
            "files_changed": [],
            "diff": "",
            "diff_truncated": False,
            "summary": "",
        }
    if config is None:
        config = config_from_run(run)
    if progress is None:
        progress = AgentProgress()
    return await _do_provider_work(
        run,
        config,
        stop,
        writer,
        progress,
        lifecycle_ack_waiters,
    )


def _resume_continuation_messages(resume: Mapping[str, Any]) -> list[dict[str, Any]]:
    messages: list[dict[str, Any]] = [
        {"role": "user", "content": child_result_lines(child_result)}
        for child_result in resume["child_results"]
    ]
    if resume["child_results_truncated"]:
        messages.append(
            {
                "role": "user",
                "content": "[note: some child results were truncated and omitted]",
            }
        )
    if resume["rejection_feedback"]:
        messages.append({"role": "user", "content": resume["rejection_feedback"]})
    return messages


def _copy_message(message: dict[str, Any]) -> dict[str, Any]:
    if all(type(value) is str for value in message.values()):
        return dict(message)
    return copy.deepcopy(message)


def _transcript_has_completed_work(messages: Sequence[Mapping[str, Any]]) -> bool:
    """Return whether prior transcript messages record at least one completed tool/child result."""
    for message in messages:
        if message.get("role") != "user":
            continue
        content = message.get("content")
        if not isinstance(content, str):
            continue
        if (content.startswith("tool ") and " ok=True\n" in content) or content.startswith(
            "Child task result:"
        ):
            return True
    return False


def _delegate_context_mode(delegate_args: Mapping[str, Any]) -> str | None:
    spec = delegate_args.get("spec")
    mode = spec.get("context_mode") if isinstance(spec, Mapping) else None
    return mode if isinstance(mode, str) else None


class _AgentLoopRunner:
    """State holder and phase driver for one bounded worker agent loop."""

    def __init__(
        self,
        *,
        config: AgentConfig,
        router: Diffundo,
        tier: ProviderTier,
        model: str,
        model_identity: str,
        worktree: Path,
        writer: asyncio.StreamWriter | None,
        stop: threading.Event,
        progress: AgentProgress,
        provider_compat: Mapping[str, tuple[str, str | None]] | None,
        provider_boundaries: Mapping[str, Mapping[str, Any]] | None,
        run_request_id: str | None,
        defer_terminal_checkpoint: bool,
        lifecycle_ack_waiters: dict[tuple[str, str], asyncio.Future[dict[str, Any]]] | None,
    ) -> None:
        if config.budget_window is not None:
            config = replace(config, max_turns=config.budget_window["turn_limit"])
        self.config = config
        self.router = router
        self.tier = tier
        self.model = model
        self.model_identity = model_identity
        self.worktree = worktree
        self.writer = writer
        self.stop = stop
        self.progress = progress
        self.provider_compat = provider_compat or {}
        self.provider_boundaries = provider_boundaries or {}
        self.run_request_id = run_request_id
        self.defer_terminal_checkpoint = defer_terminal_checkpoint
        self.lifecycle_ack_waiters = lifecycle_ack_waiters

        self.outcome: dict[str, Any] = {
            "status": "failed",
            "failure_reason": None,
            "requires_commit": config.requires_commit,
            "summary": "",
            "turn": 0,
            "usage": {},
            "provider": None,
            "model": model,
            "latency_s": 0.0,
            "transcript": [],
            "commits_so_far": [],
        }
        wall_now_epoch = time.time()
        wall_now_monotonic = time.monotonic()
        absolute_wall_deadline = config.wall_admission_deadline
        if absolute_wall_deadline is None:
            absolute_wall_deadline = wall_now_epoch + config.max_wall_s
        absolute_hard_wall_deadline = config.wall_hard_deadline
        if absolute_hard_wall_deadline is None:
            absolute_hard_wall_deadline = absolute_wall_deadline + WALL_STOP_GRACE_S
        self.absolute_wall_deadline = absolute_wall_deadline
        self.admission_deadline = wall_now_monotonic + max(
            0.0, absolute_wall_deadline - wall_now_epoch
        )
        self.wall_deadline = wall_now_monotonic + max(
            0.0, absolute_hard_wall_deadline - wall_now_epoch
        )

        self.state = ContinuationState()
        self.soft_cap = (
            int(config.max_tokens * SOFT_TOKEN_CAP_RATIO) if config.max_tokens > 0 else None
        )
        self.finalization_cap = (
            config.max_tokens
            + max(
                FINAL_SYNTHESIS_MIN_HEADROOM_TOKENS,
                int(config.max_tokens * FINAL_SYNTHESIS_HEADROOM_RATIO),
            )
            if config.max_tokens > 0
            else None
        )
        self.final_synthesis_call = False
        self._final_synthesis_attempted = False
        self.tools = exposed_tool_schemas(config)
        self.repository, self.branch = situation_git_identity(worktree)
        self.situation_events = initial_situation_events(
            config, worktree, self.repository, self.branch, self.tools
        )
        self.situation_tracker = SituationTracker(events=self.situation_events)
        self.lint_diag = LintDiag()
        self.budget_usd = fanout_budget_usd(config.fanout_config)
        self.progress_detector = ProgressDetector(config.progress_window)
        self.verified_after_change = False
        self.verification_failed = False
        self.code_changed = False
        self.had_successful_tool_call = False
        self.last_tool_batch_ok = True
        self.consecutive_invalid_actions = 0
        self.usage_fork_of: str | None = None
        self.first_turn = 1
        self.last_provider: str | None = None
        self.turn_checkpoint_resumed = False
        self.last_turn_checkpoint: int | None = None
        self.turn_checkpoint: dict[str, Any] | None = None

    @property
    def inherited_redacted(self) -> bool:
        return self.state.cast_state.redacted

    def _result(
        self,
        status: str,
        failure_reason: str | None,
        turn: int,
        *,
        outcome: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if status != TaskStatus.SUSPENDED.value:
            self.state.step_cast(CloseContext(reason=failure_reason or status))
        return {
            **(outcome if outcome is not None else self.outcome),
            "status": status,
            "failure_reason": failure_reason,
            "turn": max(0, int(turn)),
            "usage": dict(self.state.cumulative_usage),
            "transcript": self.state.transcript,
            "no_progress_actions": self.progress_detector.no_progress_actions,
            "context_epoch": self.state.cast_state.epoch,
            "verified_after_change": self.verified_after_change,
            "verification_failed": self.verification_failed,
        }

    async def _persist_turn_checkpoint(
        self,
        turn: int,
        *,
        commits: list[str] | None = None,
        suspension_reason: str | None = None,
    ) -> Path | None:
        assert self.writer is not None
        return await persist_checkpoint(
            self.writer,
            self.config,
            turn,
            self.state.transcript,
            self.state.cumulative_usage,
            [] if commits is None else commits,
            compaction_deferred=self.state.compaction_deferred,
            consecutive_compaction_deferrals=self.state.consecutive_compaction_deferrals,
            suspension_reason=suspension_reason,
            code_changed=self.code_changed,
            no_progress_actions=self.progress_detector.no_progress_actions,
            budget_new_tokens=self.state.budget_new_tokens,
            previous_prompt_tokens=self.state.previous_prompt_tokens,
            previous_usage_source=self.state.previous_usage_source,
            context_epoch=self.state.cast_state.epoch,
            verified_after_change=self.verified_after_change,
            verification_failed=self.verification_failed,
        )

    async def _suspended_budget_checkpoint(
        self, reason: str, completed_turn: int
    ) -> dict[str, Any] | None:
        if self.stop.is_set():
            return self._result("cancelled", None, completed_turn)
        if time.monotonic() >= self.wall_deadline:
            return self._result(
                "failed",
                phase_failure(
                    "wall hard deadline exceeded", final_synthesis=self.final_synthesis_call
                ),
                completed_turn,
            )
        if (
            self.writer is None
            or self.config.checkpoint_root is None
            or completed_turn <= 0
            or reason not in BUDGET_SUSPENSION_REASONS
        ):
            return None
        commits_so_far = self.outcome.get("commits_so_far", [])
        if not isinstance(commits_so_far, list) or not all(
            isinstance(commit, str) for commit in commits_so_far
        ):
            return None
        require_generation(self.worktree, self.config.generation)
        path = await self._persist_turn_checkpoint(
            completed_turn, commits=commits_so_far, suspension_reason=reason
        )
        if self.stop.is_set():
            return self._result("cancelled", None, completed_turn)
        if time.monotonic() >= self.wall_deadline:
            return self._result(
                "failed",
                phase_failure(
                    "wall hard deadline exceeded", final_synthesis=self.final_synthesis_call
                ),
                completed_turn,
            )
        if path is None:
            return None
        if self.state.cast_state.phase in {CastPhase.ACTIVE, CastPhase.SUMMARIZING}:
            self.state.step_cast(
                BudgetExceeded(pause_reason=CastPauseReason(reason), reason=reason)
            )
        checkpoint_ref = (
            path.resolve().relative_to(self.config.checkpoint_root.resolve()).as_posix()
        )
        return {
            **self._result(TaskStatus.SUSPENDED.value, None, completed_turn),
            "suspension_reason": reason,
            "checkpoint_ref": checkpoint_ref,
            "epoch": completed_turn,
        }

    async def _pause_or_fail_budget(
        self,
        reason: Literal["token_budget", "wall_clock"],
        fallback_turn: int,
        *,
        completed_turn: int | None = None,
        fallback_message: str | None = None,
    ) -> dict[str, Any]:
        paused = await self._suspended_budget_checkpoint(
            reason, fallback_turn if completed_turn is None else completed_turn
        )
        if paused is not None:
            return paused
        if fallback_message is None:
            fallback_message = {
                "token_budget": "token budget exhausted without a resumable checkpoint",
                "wall_clock": "wall admission deadline exceeded without a resumable checkpoint",
            }[reason]
        return self._result("failed", fallback_message, fallback_turn)

    def _arm_finalization(self, turn: int, *, turn_limit: bool = True) -> None:
        arm_finalization(
            turn,
            state=self.state,
            config=self.config,
            soft_cap=self.soft_cap,
            turn_limit=turn_limit,
        )

    def _active_context_window(self) -> int | None:
        direct = getattr(self.router, "context_window", None)
        if type(direct) is int and direct > 0:
            return direct
        snapshot_fn = getattr(self.router, "router_config_snapshot", None)
        if not callable(snapshot_fn):
            return None
        try:
            snapshot = snapshot_fn()
        except Exception:
            return None
        providers = getattr(snapshot, "providers", ())
        lease = getattr(self.router, "provider_lease", None)
        active_name = (
            getattr(lease, "provider", None) or self.last_provider or self.config.assigned_provider
        )
        if isinstance(active_name, str) and active_name:
            for provider in providers:
                if getattr(provider, "name", None) == active_name:
                    window = getattr(provider, "context_window", 0)
                    return window if type(window) is int and window > 0 else None
        windows = [
            window
            for provider in providers
            if getattr(provider, "tier", None) == self.tier
            and type(window := getattr(provider, "context_window", 0)) is int
            and window > 0
        ]
        return min(windows) if windows else None

    def _compaction_env(self, turn: int | None = None) -> CompactionEnv:
        remaining_turns: int | None = None
        if turn is not None and self.config.max_turns > 0:
            remaining = max(0, self.config.max_turns - turn + 1)
            if remaining <= 1 or self.config.rolling_compact_threshold_high >= 2400:
                remaining_turns = remaining
        return CompactionEnv(
            config=self.config,
            router=self.router,
            tier=self.tier,
            model=self.model,
            writer=self.writer,
            progress=self.progress,
            tools=self.tools,
            provider_compat=self.provider_compat,
            provider_boundaries=self.provider_boundaries,
            absolute_wall_deadline=self.absolute_wall_deadline,
            admission_deadline=self.admission_deadline,
            wall_deadline=self.wall_deadline,
            run_request_id=self.run_request_id,
            budget_usd=self.budget_usd,
            inherited_redacted=self.inherited_redacted,
            usage_fork_of=self.usage_fork_of,
            finalization_cap=self.finalization_cap,
            soft_cap=self.soft_cap,
            max_context_messages=MAX_CONTEXT_MESSAGES,
            remaining_turns=remaining_turns,
            context_window=self._active_context_window(),
        )

    async def _bound_context(self, turn: int, *, force: bool = False) -> tuple[bool, Any]:
        assert self.state.base_messages is not None
        folded, compaction_failure, self.state = await bound_context_continuation(
            turn,
            env=self._compaction_env(turn),
            state=self.state,
            commits_so_far=self.outcome["commits_so_far"],
            force=force,
            no_progress_actions=self.progress_detector.no_progress_actions,
            code_changed=self.code_changed,
            verified_after_change=self.verified_after_change,
            verification_failed=self.verification_failed,
            last_turn_checkpoint=self.last_turn_checkpoint,
        )
        if folded:
            self.progress_detector.clear_read_evidence()
            self.situation_tracker.reset_epoch_snapshot()
        return folded, compaction_failure

    def _restore_turn_budget_accounting(
        self, turn_checkpoint: dict[str, Any], standalone_resume: bool
    ) -> None:
        # Turn-checkpoint resumes always start a cold provider session with no
        # live prefix cache baseline; never restore previous_prompt_tokens or
        # derive it from cumulative_usage.
        self.state.previous_prompt_tokens = 0
        self.state.previous_usage_source = None
        checkpoint_budget_window = turn_checkpoint.get("budget_window")
        if self.config.fresh_budget_window or standalone_resume:
            # Cumulative usage is retained across fresh budget windows.
            self.state.budget_new_tokens = 0
            if self.config.max_turns > 0 and self.config.budget_window is None:
                # Standalone resumes have no supervisor allocation id or
                # absolute ceiling, so this invocation opens its own turn window.
                self.config = replace(
                    self.config, max_turns=self.config.max_turns + turn_checkpoint["turn"]
                )
            return
        window = self.config.budget_window
        if checkpoint_budget_window is not None and (
            window is None or checkpoint_budget_window["id"] == window["id"]
        ):
            self.state.budget_new_tokens = checkpoint_budget_window["new_tokens"]
            return
        if window is not None or turn_checkpoint.get("suspension_reason") in SUSPENSION_REASONS:
            # Historical checkpoints do not carry active-window usage.
            self.state.budget_new_tokens = 0
            return
        self.state.budget_new_tokens = usage_total(self.state.cumulative_usage) or 0

    def _load_progress(self, messages: list[dict[str, Any]], no_progress_actions: int) -> None:
        self.progress_detector.restore(messages)
        self.progress_detector.no_progress_actions = no_progress_actions

    def _restore_from_turn_checkpoint(
        self, resume: dict[str, Any], standalone_resume: bool
    ) -> dict[str, Any] | None:
        try:
            turn_checkpoint = load_turn_checkpoint(self.config, resume["checkpoint_ref"])
            if resume["epoch"] != turn_checkpoint["turn"]:
                raise ContextForkError("resume turn does not match checkpoint")
            if workspace_hash(self.worktree) != turn_checkpoint["workspace_hash"]:
                raise ContextForkError("workspace hash does not match checkpoint")
            self.turn_checkpoint = turn_checkpoint
            self.state.transcript = copy.deepcopy(turn_checkpoint["transcript"])
            self.state.cumulative_usage = dict(turn_checkpoint["usage"])
            self._restore_turn_budget_accounting(turn_checkpoint, standalone_resume)
            workspace_changed = bool(resume.get("workspace_changed", False))
            self.code_changed = turn_checkpoint["code_changed"] or workspace_changed
            self.verified_after_change = (
                turn_checkpoint["verified_after_change"] and not workspace_changed
            )
            self.verification_failed = (
                False if workspace_changed else turn_checkpoint["verification_failed"]
            )
            self.had_successful_tool_call = self.code_changed or _transcript_has_completed_work(
                self.state.transcript
            )
            self._load_progress(self.state.transcript, turn_checkpoint["no_progress_actions"])
            self.first_turn = turn_checkpoint["turn"] + 1
            self.last_turn_checkpoint = turn_checkpoint["turn"]
            self.turn_checkpoint_resumed = True
            append_resume_situation_events(
                self.situation_events,
                self.config,
                resume["child_results"],
                resume["child_ids"],
            )
            self.state.transcript.extend(_resume_continuation_messages(resume))
            context_epoch = turn_checkpoint["context_epoch"]
            # Turn checkpoints do not carry an exact cache descriptor. Never
            # relabel their persisted text as an exact fork; cast_state.redacted
            # clears cleanly only after a subsequent non-redacted fold/K0.
            self.state.step_cast(
                InitContext(
                    epoch=context_epoch,
                    lineage=CastLineage.SEMANTIC,
                    redacted=True,
                )
            )
            if context_epoch > 0:
                self.state.adopt_epoch(context_epoch)
            saved_deferrals = max(
                turn_checkpoint["consecutive_compaction_deferrals"],
                1 if turn_checkpoint["compaction_deferred"] else 0,
            )
            if saved_deferrals:
                self.state.cast_state = replace(self.state.cast_state, deferrals=saved_deferrals)
                self.state.consecutive_compaction_deferrals = saved_deferrals
                self.state.compaction_deferred = True
            suspension_reason = turn_checkpoint.get("suspension_reason")
            if suspension_reason in SUSPENSION_REASONS:
                self.state.cast_state = replace(
                    self.state.cast_state,
                    phase=CastPhase.PAUSED,
                    pause_reason=CastPauseReason(suspension_reason),
                )
                self.state.step_cast(
                    ResumePause(epoch=context_epoch, reason=f"resume:{suspension_reason}")
                )
            self.outcome["commits_so_far"] = turn_checkpoint["commits_so_far"]
        except ContextForkError as exc:
            return self._result("failed", f"context_resume_failed: {exc}", 0)
        return None

    def _restore_from_epoch_checkpoint(
        self, resume: dict[str, Any], standalone_resume: bool
    ) -> dict[str, Any] | None:
        try:
            resume_checkpoint = load_epoch_checkpoint(
                self.config, resume["checkpoint_ref"], expect_task_id=True
            )
            if resume["epoch"] != resume_checkpoint.epoch:
                raise ContextForkError("resume epoch does not match checkpoint")
            if resume_checkpoint.cache_key.redacted:
                # Its persisted text is safe for semantic continuation, but
                # its original provider prefix cannot be restored exactly.
                rotate_cache_identity = getattr(self.router, "rotate_cache_identity", None)
                if callable(rotate_cache_identity):
                    try:
                        rotate_cache_identity()
                    except (RuntimeError, ValueError) as exc:
                        raise ContextForkError(
                            f"redacted checkpoint cache lineage unavailable: {exc}"
                        ) from exc
            else:
                bind_router_checkpoint_lineage(self.router, resume_checkpoint, self.config.task_id)
        except ContextForkError as exc:
            return self._result("failed", f"context_resume_failed: {exc}", 0)

        redacted = resume_checkpoint.cache_key.redacted
        lineage = CastLineage.SEMANTIC if redacted else CastLineage.EXACT
        self.state.current_epoch_checkpoint = resume_checkpoint
        self.state.base_messages = tuple(copy.deepcopy(resume_checkpoint.full_messages))
        self.state.context_continuation = _resume_continuation_messages(resume)
        workspace_changed = resume["workspace_changed"]
        self.code_changed = resume_checkpoint.code_changed or workspace_changed
        self.had_successful_tool_call = (
            self.code_changed
            or bool(resume["child_results"])
            or _transcript_has_completed_work(resume_checkpoint.full_messages)
        )
        self.verified_after_change = (
            resume_checkpoint.verified_after_change and not workspace_changed
        )
        self.verification_failed = (
            False if workspace_changed else resume_checkpoint.verification_failed
        )
        self._load_progress(resume_checkpoint.full_messages, resume_checkpoint.no_progress_actions)
        self._restore_epoch_budget_accounting(resume_checkpoint, standalone_resume)
        self.first_turn = resume_checkpoint.turn + 1
        self.state.step_cast(
            InitContext(
                epoch=resume_checkpoint.epoch,
                lineage=lineage,
                redacted=redacted,
            )
        )
        if resume["child_ids"]:
            self.state.step_cast(DelegateSuspended(reason="delegate"))
            self.state.step_cast(
                ResumePause(
                    epoch=resume_checkpoint.epoch,
                    lineage=lineage,
                    reason="resume:delegate",
                )
            )
        self.state.adopt_epoch(resume_checkpoint.epoch)
        self.state.sync_transcript()
        append_resume_situation_events(
            self.situation_events,
            self.config,
            resume["child_results"],
            resume["child_ids"],
        )
        return None

    def _restore_epoch_budget_accounting(
        self, resume_checkpoint: ContextCheckpoint, standalone_resume: bool
    ) -> None:
        fresh_resume = self.config.fresh_budget_window or standalone_resume
        self.state.budget_new_tokens = 0 if fresh_resume else resume_checkpoint.budget_new_tokens
        self.state.previous_prompt_tokens = (
            0 if fresh_resume else resume_checkpoint.previous_prompt_tokens
        )
        resume_provider = resume_checkpoint.cache_key.provider
        if fresh_resume or resume_checkpoint.cache_key.redacted:
            # Do not charge this semantic continuation against the prior
            # provider-prefix baseline; exact cache reuse is unavailable.
            self.state.previous_prompt_tokens = 0
            self.state.previous_usage_source = None
        else:
            self.state.previous_usage_source = (
                (resume_provider, resume_checkpoint.cache_key.model)
                if isinstance(resume_provider, str) and resume_provider
                else None
            )
        self.state.cumulative_usage = dict(resume_checkpoint.cumulative_usage)
        # The worker invocation's RPC deadlines are fresh. Checkpoint timing is
        # historical evidence and never replaces these supervisor deadlines.
        if fresh_resume and self.config.budget_window is None and self.config.max_turns > 0:
            self.config = replace(
                self.config, max_turns=self.config.max_turns + resume_checkpoint.turn
            )

    def _completed_turn_before(self, turn: int) -> int:
        return turn - 1 if self.last_turn_checkpoint is None else self.last_turn_checkpoint

    def _token_budget_exhausted_for_turn(self, *, at_prepare: bool = False) -> bool:
        if self.config.max_tokens <= 0:
            return False
        if (
            self.state.cast_state.finalization_armed
            and self.finalization_cap is not None
            and (at_prepare or not self._final_synthesis_attempted)
        ):
            return self.state.budget_new_tokens > self.finalization_cap
        return self.state.budget_new_tokens >= self.config.max_tokens

    def _check_initial_turn_limit(self, resume: dict[str, Any] | None) -> dict[str, Any] | None:
        if not (self.config.max_turns > 0 and self.first_turn > self.config.max_turns):
            return None
        checkpoint_budget_window = (
            self.turn_checkpoint.get("budget_window") if self.turn_checkpoint is not None else None
        )
        window = self.config.budget_window
        matching_window = (
            self.turn_checkpoint_resumed
            and resume is not None
            and self.last_turn_checkpoint == self.config.max_turns
            and isinstance(checkpoint_budget_window, dict)
            and isinstance(window, dict)
            and checkpoint_budget_window.get("id") == window.get("id")
            and checkpoint_budget_window.get("turn_limit") == window.get("turn_limit")
            and window.get("turn_limit") == self.config.max_turns
        )
        if not matching_window:
            return self._result(
                "failed",
                "turn limit exhausted without a matching resumable checkpoint",
                self.first_turn - 1
                if self.last_turn_checkpoint is None
                else self.last_turn_checkpoint,
            )
        assert self.last_turn_checkpoint is not None
        assert resume is not None
        if self.stop.is_set():
            return self._result("cancelled", None, self.last_turn_checkpoint)
        if time.monotonic() >= self.wall_deadline:
            return self._result(
                "failed",
                phase_failure("wall hard deadline exceeded", final_synthesis=False),
                self.last_turn_checkpoint,
            )
        require_generation(self.worktree, self.config.generation)
        self.progress.turn = self.last_turn_checkpoint
        if self.state.cast_state.phase is CastPhase.ACTIVE:
            self.state.step_cast(
                BudgetExceeded(pause_reason=CastPauseReason.TURN_LIMIT, reason="turn_limit")
            )
        return {
            **self._result(TaskStatus.SUSPENDED.value, None, self.last_turn_checkpoint),
            "suspension_reason": "turn_limit",
            "checkpoint_ref": resume["checkpoint_ref"],
            "epoch": self.last_turn_checkpoint,
        }

    async def _emit_context_fork_skipped(self, reason: str) -> None:
        if self.writer is not None:
            await send_task_event(
                self.writer,
                self.config,
                "context_fork_skipped",
                request_id=self.run_request_id,
                reason=reason,
            )

    async def _apply_context_fork(self) -> dict[str, Any] | None:
        required_context_mode = self.config.required_context_mode
        if self.config.context_fork is None or required_context_mode not in {None, "trunk"}:
            return None
        fork_checkpoint, child_message, fork_skip = resolve_fork_prefix(
            self.config,
            self.tools,
            self.model,
            active_boundaries=self.provider_boundaries,
            expected_prompt_policy=self.config.prompt_policy,
        )
        if fork_checkpoint is not None and child_message is not None:
            try:
                bind_router_checkpoint_lineage(
                    self.router,
                    fork_checkpoint,
                    self.config.task_id,
                    strict_pin=(required_context_mode == "trunk"),
                )
            except ContextForkError as exc:
                fork_skip = str(exc)
            else:
                self.state.current_epoch_checkpoint = fork_checkpoint
                self.state.base_messages = tuple(copy.deepcopy(fork_checkpoint.full_messages))
                self.state.context_continuation = [copy.deepcopy(child_message)]
                self.state.step_cast(
                    InitContext(
                        epoch=fork_checkpoint.epoch,
                        lineage=CastLineage.EXACT,
                        redacted=False,
                    )
                )
                self.state.adopt_epoch(fork_checkpoint.epoch)
                self.usage_fork_of = fork_checkpoint.checkpoint_ref
                self.state.sync_transcript()
        if required_context_mode == "trunk" and fork_skip is not None:
            return self._result(
                "failed", f"required context_mode=trunk unavailable: {fork_skip}", 0
            )
        if fork_skip is not None:
            await self._emit_context_fork_skipped(fork_skip)
        return None

    async def _apply_semantic_summary_trunk(self) -> dict[str, Any] | None:
        required_context_mode = self.config.required_context_mode
        if (
            self.state.base_messages is not None
            or self.config.summary_trunk_ref is None
            or required_context_mode == "fresh"
        ):
            return None
        try:
            semantic_checkpoint = load_epoch_checkpoint(
                self.config, self.config.summary_trunk_ref, expect_task_id=False
            )
            # Semantic summaries are provider-neutral context.  Extract valid
            # summary entries even when the checkpoint carries a raw working tail.
            summaries = semantic_continuation_messages(semantic_checkpoint.full_messages)
            if not summaries:
                raise SummaryTrunkError("checkpoint has no semantic summary entries")
            semantic_prompt = build_agent_prompt(
                self.config.task,
                self.tools,
                summaries,
                self.model_identity,
                parent_envelope=None,
                prompt_policy=self.config.prompt_policy,
            )
            semantic_trunk, semantic_tail = partition_summary_trunk(semantic_prompt["messages"])
            if self.config.parent_envelope:
                semantic_tail.append(parent_envelope_message(self.config.parent_envelope))
            self.state.base_messages = tuple(copy.deepcopy(semantic_trunk))
            self.state.context_continuation = copy.deepcopy(semantic_tail)
            self.state.step_cast(
                InitContext(
                    epoch=semantic_checkpoint.epoch,
                    lineage=CastLineage.SEMANTIC,
                    redacted=False,
                )
            )
            self.state.adopt_epoch(semantic_checkpoint.epoch)
            self.usage_fork_of = self.config.summary_trunk_ref
            self.state.sync_transcript()
        except (ContextForkError, SummaryTrunkError) as exc:
            if required_context_mode == "semantic":
                return self._result(
                    "failed", f"required context_mode=semantic unavailable: {exc}", 0
                )
            await self._emit_context_fork_skipped(f"semantic summary reuse failed: {exc}")
        return None

    async def _apply_initial_context_modes(self) -> dict[str, Any] | None:
        required_context_mode = self.config.required_context_mode
        if required_context_mode == "trunk" and self.config.context_fork is None:
            return self._result(
                "failed",
                "required context_mode=trunk unavailable: context_fork is missing",
                0,
            )
        if required_context_mode == "semantic" and self.config.summary_trunk_ref is None:
            return self._result(
                "failed",
                "required context_mode=semantic unavailable: summary_trunk_ref is missing",
                0,
            )
        early = await self._apply_context_fork()
        if early is not None:
            return early
        return await self._apply_semantic_summary_trunk()

    def _init_fresh_trunk(self) -> None:
        initial_prompt = build_agent_prompt(
            self.config.task,
            self.tools,
            [],
            self.model_identity,
            parent_envelope=self.config.parent_envelope,
            prompt_policy=self.config.prompt_policy,
        )
        initial_trunk, initial_tail = partition_summary_trunk(initial_prompt["messages"])
        self.state.base_messages = tuple(copy.deepcopy(initial_trunk))
        self.state.context_continuation = copy.deepcopy(initial_tail)
        if self.state.cast_state.phase is CastPhase.UNINITIALIZED:
            self.state.step_cast(InitContext(epoch=0, lineage=CastLineage.FRESH, redacted=False))
        self.state.sync_transcript()

    async def _initialize_context(self) -> dict[str, Any] | None:
        resume = self.config.resume
        standalone_resume = self.config.budget_window is None and resume is not None
        try:
            resume_kind = (
                resume_checkpoint_kind(resume["checkpoint_ref"]) if resume is not None else None
            )
        except ContextForkError as exc:
            return self._result("failed", f"context_resume_failed: {exc}", 0)
        if resume is not None:
            restore = (
                self._restore_from_turn_checkpoint
                if resume_kind == "turn"
                else self._restore_from_epoch_checkpoint
            )
            early = restore(resume, standalone_resume)
            if early is not None:
                return early

        early = self._check_initial_turn_limit(resume)
        if early is not None:
            return early

        # A resumed task has already loaded its own checkpoint.  The supervisor
        # removes the admission-only fork descriptor before restarting it, so the
        # one-shot required mode must not reject that valid continuation.
        if resume is None:
            early = await self._apply_initial_context_modes()
            if early is not None:
                return early

        # Every session runs in unified trunk mode (even when context_reuse is
        # disabled or checkpoint_root is None): stable head frozen once, raw
        # working tail kept separate.
        if self.turn_checkpoint_resumed and self.state.base_messages is None:
            (
                self.state.base_messages,
                self.state.context_continuation,
                self.state.transcript,
            ) = await asyncio.to_thread(
                restore_turn_context,
                self.state.transcript,
                self.config,
                self.tools,
                self.model_identity,
            )
        elif self.state.base_messages is None:
            self._init_fresh_trunk()
        return None

    async def _check_turn_entry_budgets(self, turn: int) -> dict[str, Any] | None:
        if self.stop.is_set():
            return self._result("cancelled", None, turn - 1)
        if self._token_budget_exhausted_for_turn(at_prepare=False):
            return await self._pause_or_fail_budget(
                "token_budget", turn - 1, completed_turn=self._completed_turn_before(turn)
            )
        if time.monotonic() >= self.wall_deadline:
            return self._result(
                "failed",
                phase_failure(
                    "wall hard deadline exceeded", final_synthesis=self.final_synthesis_call
                ),
                turn - 1,
            )
        if time.monotonic() >= self.admission_deadline:
            return await self._pause_or_fail_budget(
                "wall_clock",
                turn - 1,
                completed_turn=self._completed_turn_before(turn),
                fallback_message=phase_failure(
                    "wall admission deadline exceeded", final_synthesis=self.final_synthesis_call
                ),
            )
        require_generation(self.worktree, self.config.generation)
        return None

    async def _prepare_turn_context(self, turn: int) -> dict[str, Any] | None:
        assert self.state.base_messages is not None
        # The tuple is immutable and every message is deep-copied at the prompt
        # boundary. No later turn can rewrite the epoch prefix in place.
        _folded, compaction_failure = await self._bound_context(turn)
        if isinstance(compaction_failure, CompactionPause):
            resumed_turn0_compaction = (
                self.turn_checkpoint_resumed
                and self.turn_checkpoint is not None
                and self.turn_checkpoint.get("turn") == 0
                and self.turn_checkpoint.get("suspension_reason") == "compaction"
            )
            if (
                resumed_turn0_compaction
                and compaction_failure.turn == 0
                and compaction_failure.at_message_cap
            ):
                return self._result(
                    "failed",
                    phase_failure(
                        f"compaction_failed: {compaction_failure.reason}",
                        final_synthesis=self.final_synthesis_call,
                    ),
                    0,
                )
            return self._result(
                "suspended",
                compaction_failure.reason,
                compaction_failure.turn,
                outcome={
                    **self.outcome,
                    "suspension_reason": "compaction",
                    "checkpoint_ref": compaction_failure.checkpoint_ref,
                    "epoch": compaction_failure.turn,
                    "summary": "Work preserved; compaction needs a valid summary.",
                },
            )
        if isinstance(compaction_failure, BudgetPause):
            return await self._pause_or_fail_budget(
                "token_budget", turn - 1, completed_turn=self._completed_turn_before(turn)
            )
        if isinstance(compaction_failure, WallPause):
            return await self._pause_or_fail_budget(
                "wall_clock", turn - 1, completed_turn=self._completed_turn_before(turn)
            )
        if compaction_failure is not None:
            return self._result(
                "failed",
                phase_failure(
                    f"compaction_failed: {compaction_failure}",
                    final_synthesis=self.final_synthesis_call,
                ),
                turn - 1,
            )
        if self._token_budget_exhausted_for_turn(at_prepare=True):
            return await self._pause_or_fail_budget(
                "token_budget", turn - 1, completed_turn=self._completed_turn_before(turn)
            )
        if self.state.cast_state.finalization_armed and not any(
            message.get("content") == FINAL_SYNTHESIS_DIRECTIVE
            for message in self.state.context_continuation
        ):
            self.state.append_message(final_synthesis_message(), self.config)
        return None

    def _state_message(self, turn: int, situation_frame: str | None = None) -> dict[str, Any]:
        return context_state_message(
            code_changed=self.code_changed,
            verified_after_change=self.verified_after_change,
            verification_failed=self.verification_failed,
            no_progress_actions=self.progress_detector.no_progress_actions,
            budget_new_tokens=self.state.budget_new_tokens,
            previous_prompt_tokens=self.state.previous_prompt_tokens,
            turn=turn,
            context_epoch=self.state.epoch_count,
            max_tokens=self.config.max_tokens,
            situation_frame=situation_frame,
        )

    async def _build_turn_prompt(
        self, turn: int
    ) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
        assert self.state.base_messages is not None
        self._arm_finalization(turn, turn_limit=False)
        sent_prompt = fork_prompt(
            self.state.base_messages,
            self.state.context_continuation,
            self.tools,
            copy_messages=False,
        )
        reduced_state = self.situation_tracker.sync(self.config.task_id)
        prior_snapshot = self.situation_tracker.resolve_epoch_snapshot(
            base_messages=self.state.base_messages,
            context_continuation=self.state.context_continuation,
            branch_id=self.config.task_id,
            context_epoch=self.state.epoch_count,
        )
        git_snapshot = await async_situation_git_snapshot(self.worktree)
        situation_state = worker_situation_state(
            config=self.config,
            worktree=self.worktree,
            repository=self.repository,
            branch=self.branch,
            tools=self.tools,
            events=self.situation_events,
            model=self.model,
            last_provider=self.last_provider,
            turn=turn,
            epoch_count=self.state.epoch_count,
            current_epoch_checkpoint=self.state.current_epoch_checkpoint,
            base_messages=self.state.base_messages,
            context_continuation=self.state.context_continuation,
            wall_deadline=self.wall_deadline,
            reduced_state=reduced_state,
            prior_usage_state=self.situation_tracker.prior_usage_state,
            prior_snapshot=prior_snapshot,
            git_snapshot=git_snapshot,
        )
        situation_frame = situation_message(situation_state)["content"]
        situation_provenance = situation_frame_provenance(situation_state, situation_frame)
        state_message = self._state_message(turn, situation_frame)
        sent_prompt["messages"].append(state_message)
        # Keep everything already sent until the raw range is folded.
        # Removing the old frame breaks Codex growing-prefix caching even
        # when the messages preceding that frame remain byte-identical.
        self.state.append_message(state_message, self.config)
        self.situation_tracker.record_frame(
            state=situation_state,
            state_message=state_message,
            truncated=bool(situation_provenance["situation_frame_truncated_sections"]),
            base_messages=self.state.base_messages,
            context_continuation=self.state.context_continuation,
            branch_id=self.config.task_id,
            context_epoch=self.state.epoch_count,
        )
        self.final_synthesis_call = self.state.cast_state.finalization_armed
        if self.final_synthesis_call:
            self._final_synthesis_attempted = True
        # Keep the object handed to the router isolated from sent_prompt and
        # durable state without deep-copying read-only tool schemas each turn.
        prompt: dict[str, Any] = {
            "messages": [_copy_message(message) for message in sent_prompt["messages"]],
            "tools": self.tools,
        }
        return prompt, sent_prompt, situation_provenance

    async def _handle_provider_call_error(
        self,
        exc: Exception,
        turn: int,
        provider_errors: list[ProviderError],
        sent_prompt: dict[str, Any],
        situation_provenance: dict[str, Any],
    ) -> dict[str, Any]:
        failure_events = attempt_failure_usage_events(
            provider_errors,
            turn=turn,
            router=self.router,
            prompt=sent_prompt,
            call_kind="agent",
            situation_provenance=situation_provenance,
            exc=exc,
            model=self.model,
        )
        budget_failure = (
            self.config.max_tokens > 0
            and self.final_synthesis_call
            and self.state.budget_new_tokens >= self.config.max_tokens
        )
        wall_failure = time.monotonic() >= self.wall_deadline
        failure_reason = (
            "wall hard deadline exceeded"
            if wall_failure
            else "token budget exceeded"
            if budget_failure
            else provider_call_failure_reason(exc)
        )
        for durable_failure in failure_events:
            if self.writer is not None:
                await emit_usage_event(
                    self.writer,
                    self.config,
                    durable_failure,
                    epoch=self.state.usage_epoch,
                    fork_of=self.usage_fork_of,
                )
            append_situation_event(
                self.situation_events,
                "usage_event",
                self.config.task_id,
                **durable_failure,
            )
        if self.stop.is_set():
            return self._result("cancelled", None, turn - 1)
        if not wall_failure and time.monotonic() >= self.admission_deadline:
            return await self._pause_or_fail_budget(
                "wall_clock",
                turn - 1,
                completed_turn=self._completed_turn_before(turn),
                fallback_message=phase_failure(
                    "wall admission deadline exceeded without a resumable checkpoint",
                    final_synthesis=self.final_synthesis_call,
                ),
            )
        return self._result(
            "failed",
            phase_failure(failure_reason, final_synthesis=self.final_synthesis_call),
            turn - 1,
        )

    async def _invoke_provider(
        self,
        turn: int,
        prompt: dict[str, Any],
        sent_prompt: dict[str, Any],
        situation_provenance: dict[str, Any],
    ) -> tuple[Any | None, list[ProviderError], dict[str, Any] | None]:
        remaining_wall_s = self.wall_deadline - time.monotonic()
        if remaining_wall_s <= 0:
            return (
                None,
                [],
                self._result(
                    "failed",
                    phase_failure(
                        "wall hard deadline exceeded", final_synthesis=self.final_synthesis_call
                    ),
                    turn - 1,
                ),
            )
        if time.monotonic() >= self.admission_deadline:
            paused = await self._pause_or_fail_budget(
                "wall_clock", turn - 1, completed_turn=self._completed_turn_before(turn)
            )
            return None, [], paused
        provider_errors: list[ProviderError] = []
        try:
            result = await call_provider(
                self.router.call,
                self.progress,
                self.tier,
                prompt,
                model=self.model,
                budget_usd=self.budget_usd,
                remaining_wall_s=remaining_wall_s,
                admission_deadline=self.admission_deadline,
                provider_errors=provider_errors,
            )
        except Exception as exc:
            error_outcome = await self._handle_provider_call_error(
                exc, turn, provider_errors, sent_prompt, situation_provenance
            )
            return None, provider_errors, error_outcome
        return result, provider_errors, None

    async def _record_provider_response(
        self,
        turn: int,
        result: Any,
        provider_errors: list[ProviderError],
        sent_prompt: dict[str, Any],
        situation_provenance: dict[str, Any],
    ) -> dict[str, Any] | None:
        declared_model = self.router.declared_model(result.provider)
        if declared_model and result.model != declared_model:
            return self._result(
                "failed",
                phase_failure(
                    "provider response model mismatch",
                    final_synthesis=self.final_synthesis_call,
                ),
                turn - 1,
            )
        bind_router_provider(self.router, result, self.config.task_id)
        fallback_origin = getattr(result, "fell_back_from", None)
        if isinstance(fallback_origin, str) and result.provider != self.last_provider:
            self.outcome["fell_back_from"] = fallback_origin
            self.outcome["model"] = result.model
            correction = {
                "role": "user",
                "content": bounded_text(
                    f"Note: the assigned provider was unavailable; the provider "
                    f"serving this turn is {result.provider}/{result.model}.",
                    MAX_OBSERVATION_BYTES,
                ),
            }
            self.state.append_message(correction, self.config)
        if (error := usage_error(result.usage)) is not None:
            return self._result(
                "failed",
                phase_failure(f"provider {error}", final_synthesis=self.final_synthesis_call),
                turn - 1,
            )
        await self._emit_and_account_usage(
            turn, result, provider_errors, sent_prompt, situation_provenance
        )
        if self.stop.is_set():
            return self._result("cancelled", None, turn - 1)
        self.last_provider = result.provider
        return None

    async def _emit_and_account_usage(
        self,
        turn: int,
        result: Any,
        provider_errors: list[ProviderError],
        sent_prompt: dict[str, Any],
        situation_provenance: dict[str, Any],
    ) -> None:
        attempt_failure_events = attempt_failure_usage_events(
            provider_errors,
            turn=turn,
            router=self.router,
            prompt=sent_prompt,
            call_kind="agent",
            situation_provenance=situation_provenance,
        )
        if self.writer is not None:
            for failure_event in attempt_failure_events:
                await emit_usage_event(
                    self.writer,
                    self.config,
                    failure_event,
                    epoch=self.state.usage_epoch,
                    fork_of=self.usage_fork_of,
                )
            await emit_usage_event(
                self.writer,
                self.config,
                success_usage_event(
                    result,
                    turn,
                    prompt=sent_prompt,
                    call_kind="agent",
                    situation_provenance=situation_provenance,
                ),
                epoch=self.state.usage_epoch,
                fork_of=self.usage_fork_of,
            )
        for failure_event in attempt_failure_events:
            append_situation_event(
                self.situation_events,
                "usage_event",
                self.config.task_id,
                **failure_event,
            )
        record_situation_usage(
            self.situation_events,
            self.config,
            result,
            turn,
            situation_provenance=situation_provenance,
        )
        account_usage(self.state, result)

    def _can_accept_prose_finish(self) -> bool:
        if (
            self.state.cast_state.finalization_armed
            or self.state.finalized
            or self.verification_failed
            or not self.last_tool_batch_ok
        ):
            return False
        if self.code_changed:
            return self.verified_after_change or not self.config.shell_permission
        return self.had_successful_tool_call and not self.config.requires_commit

    async def _handle_invalid_action(
        self, turn: int, result: Any, exc: ValueError
    ) -> dict[str, Any] | None:
        response_content = result.content if isinstance(result.content, str) else ""
        assistant_content = bounded_text(response_content, MAX_ACTION_CONTENT_BYTES)
        if not assistant_content:
            assistant_content = "[invalid action omitted]"
        checker = getattr(self.router, "supports_native_tools", None)
        provider = getattr(result, "provider", None)
        if callable(checker) and isinstance(provider, str) and checker(provider):
            repair_text = (
                f"invalid action: {exc}. Call one of the exposed native function tools "
                "(or call the native finish tool with summary and objective_met when done). "
                "Do not write JSON tool calls as text."
            )
        else:
            repair_text = (
                f"invalid action: {exc}. If native function tools are present, call "
                "them through the native tool channel instead of writing a tool JSON "
                "object. Otherwise return exactly one JSON object. Textual tool "
                "actions use "
                '{"calls":[{"name":"TOOL","arguments":{}}]}; put every tool '
                "field inside arguments. Batch only independent work. JSON-escape "
                "string values. For completion, use the native finish control when "
                "present (summary and objective_met arguments); otherwise return "
                f"exactly {FINISH_ACTION_EXAMPLE}, not a tool call or calls envelope. "
                "No prose or markdown."
            )
        invalid_messages: list[dict[str, Any]] = [
            {"role": "assistant", "content": assistant_content},
            {
                "role": "user",
                "content": bounded_text(repair_text, MAX_OBSERVATION_BYTES),
            },
        ]
        phase = getattr(result, "assistant_phase", None)
        if phase in {"commentary", "final_answer"}:
            invalid_messages[0]["phase"] = phase
        for invalid_message in invalid_messages:
            self.state.append_message(invalid_message, self.config)
        self._arm_finalization(turn)
        self.consecutive_invalid_actions += 1
        self.progress_detector.observe(response_content)
        if self.writer is not None:
            # Preserve the failed response and repair feedback too, not
            # only the last valid tool call. This is existing history,
            # not a new trace store or another model request.
            await self._persist_turn_checkpoint(turn)
            self.last_turn_checkpoint = turn
            await send_task_event(
                self.writer,
                self.config,
                "invalid_action",
                turn=turn,
                error=cap_utf8(str(exc), MAX_ENVELOPE_FIELD_CHARS),
                consecutive_invalid_actions=self.consecutive_invalid_actions,
            )
        if self.consecutive_invalid_actions >= MAX_CONSECUTIVE_INVALID_ACTIONS:
            return self._result(
                "failed",
                f"agent emitted {self.consecutive_invalid_actions} consecutive invalid actions",
                turn,
            )
        if self.config.max_tokens > 0 and self.state.budget_new_tokens >= self.config.max_tokens:
            return await self._pause_or_fail_budget("token_budget", turn)
        return None

    async def _handle_finish_action(
        self,
        turn: int,
        result: Any,
        action: dict[str, Any],
        action_message: dict[str, Any],
    ) -> dict[str, Any]:
        self._append_batch_messages([action_message])
        response_text = action["summary"]
        summary_text = user_summary(response_text)
        if not action["objective_met"]:
            incomplete = {
                **self.outcome,
                "summary": summary_text,
                "response": response_text,
                "terminal_action": terminal_action_record(action),
            }
            reason = (
                "forced finalization: investigation incomplete, no changes made"
                if self.state.cast_state.finalization_armed and not self.code_changed
                else "finish declared objective_met=false"
            )
            return self._result("failed", reason, turn, outcome=incomplete)
        # Tool exit status is evidence, not a proof of task correctness.
        # Keep it in the transcript; do not require a ritual shell call.
        # Already-sent FINAL_SYNTHESIS_DIRECTIVE stays immutable in terminal
        # epoch checkpoints so cache prefixes are never rewritten in place.
        # Finishing saves an exact checkpoint, not another paid summary.
        # The next consumer folds only if its working set needs it.
        terminal_provider = result.provider
        if self.config.context_reuse:
            await self._persist_terminal_epoch_checkpoint(turn, result)
        return {
            **self._result("succeeded", None, turn),
            "summary": summary_text,
            "response": response_text,
            "terminal_action": terminal_action_record(action),
            "provider": terminal_provider,
            "latency_s": max(0.0, float(result.latency_s)),
            "compaction_deferred": self.state.compaction_deferred,
            "consecutive_compaction_deferrals": self.state.consecutive_compaction_deferrals,
        }

    async def _persist_terminal_epoch_checkpoint(
        self,
        turn: int,
        result: Any,
    ) -> None:
        assert self.state.base_messages is not None
        terminal_messages = copy.deepcopy(list(self.state.base_messages))
        terminal_suffix = copy.deepcopy(self.state.context_continuation)
        next_epoch = self.state.epoch_count + 1
        self.state.adopt_epoch(next_epoch)
        terminal_epoch = self._epoch_payload(
            turn, result, terminal_messages, terminal_suffix, epoch=next_epoch
        )
        if self.defer_terminal_checkpoint:
            self.outcome["_terminal_epoch"] = terminal_epoch
            return
        terminal_checkpoint = await asyncio.to_thread(
            write_epoch_checkpoint, self.config, **terminal_epoch
        )
        if terminal_checkpoint is not None and self.writer is not None:
            await emit_context_checkpoint(
                self.writer,
                self.config,
                terminal_checkpoint,
                request_id=self.run_request_id,
            )

    def _epoch_payload(
        self,
        turn: int,
        result: Any,
        messages: list[dict[str, Any]],
        suffix: list[dict[str, Any]],
        *,
        epoch: int | None = None,
    ) -> dict[str, Any]:
        return {
            "turn": turn,
            "epoch": self.state.epoch_count if epoch is None else epoch,
            "provider_messages": messages,
            "continuation_suffix": suffix,
            "provider": result.provider,
            "model": result.model,
            "cache_identity": router_cache_identity(self.router),
            "tools_sha256": tools_sha256(self.tools),
            "provider_compat": self.provider_compat,
            "provider_boundary": self.provider_boundaries.get(result.provider),
            "inherited_redacted": self.inherited_redacted,
            "code_changed": self.code_changed,
            "verified_after_change": self.verified_after_change,
            "verification_failed": self.verification_failed,
            "no_progress_actions": self.progress_detector.no_progress_actions,
            "budget_new_tokens": self.state.budget_new_tokens,
            "previous_prompt_tokens": self.state.previous_prompt_tokens,
            "cumulative_usage": self.state.cumulative_usage,
            "wall_deadline": self.absolute_wall_deadline,
        }

    async def _handle_denied_tool_batch(
        self,
        turn: int,
        action: dict[str, Any],
        action_message: dict[str, Any],
        tool_calls: list[dict[str, Any]],
        denials: list[str | None],
    ) -> dict[str, Any] | None:
        self.last_tool_batch_ok = False
        if self.writer is not None:
            for index, (call, denial) in enumerate(zip(tool_calls, denials, strict=True)):
                await emit_tool_event(
                    self.writer,
                    self.config,
                    call["name"],
                    call["arguments"],
                    turn,
                    ToolResult(ok=False, error=denial or "batch contained a denied action"),
                    batch_index=index,
                )
        batch_messages: list[dict[str, Any]] = [action_message]
        for call, denial in zip(tool_calls, denials, strict=True):
            tool_result = ToolResult(
                ok=False,
                error=denial or "not executed: batch contained a denied action",
            )
            batch_messages.append(
                {"role": "user", "content": tool_observation(call["name"], tool_result)}
            )
        self._append_batch_messages(batch_messages)
        if any(not is_evidence_read_call(call) for call in tool_calls):
            self.progress_detector.observe(
                action=action,
                tool_results=[
                    (call, False, denial or "not executed: batch contained a denied action")
                    for call, denial in zip(tool_calls, denials, strict=True)
                ],
            )
        self._arm_finalization(turn)
        if self.writer is not None and time.monotonic() < self.wall_deadline:
            await self._persist_turn_checkpoint(turn)
            self.last_turn_checkpoint = turn
        early = await self._check_post_batch_budgets(
            turn,
            batch_cancelled=False,
            batch_deadline_exceeded=time.monotonic() >= self.wall_deadline,
        )
        if early is None:
            self.progress.tool = None
        return early

    def _tool_context(self, *, progress_sink: Any = None) -> ToolContext:
        return ToolContext(
            self.worktree,
            lint=self.lint_diag,
            hard_deadline=self.wall_deadline,
            policy=ToolPermissionPolicy(
                shell=self.config.shell_permission,
                network=self.config.network_permission,
            ),
            progress=progress_sink,
            task_id=self.config.task_id,
        )

    async def _execute_parallel_shell_batch(
        self, turn: int, tool_calls: list[dict[str, Any]]
    ) -> list[tuple[str, dict[str, Any], ToolResult]]:
        self.progress.tool = f"parallel×{len(tool_calls)}"
        with self._tool_context() as ctx:
            try:
                if self.writer is not None and self.lifecycle_ack_waiters is not None:
                    for batch_index, tool_call in enumerate(tool_calls):
                        await await_tool_lifecycle_ack(
                            self.writer,
                            self.config,
                            tool_call["name"],
                            turn,
                            batch_index,
                            len(tool_calls),
                            "started",
                            self.lifecycle_ack_waiters,
                        )
                shell_results = await run_shell_batch(tool_calls, ctx)
            finally:
                self.progress.tool = None
        batch_results = [
            (tool_call["name"], tool_call["arguments"], tool_result)
            for tool_call, tool_result in zip(tool_calls, shell_results, strict=True)
        ]
        self.verification_failed = any(not tool_result.ok for tool_result in shell_results)
        self.verified_after_change = not self.verification_failed
        return batch_results

    async def _execute_sequential_tool_batch(
        self, turn: int, tool_calls: list[dict[str, Any]]
    ) -> tuple[list[tuple[str, dict[str, Any], ToolResult]], list[dict[str, Any]], bool, bool]:
        batch_results: list[tuple[str, dict[str, Any], ToolResult]] = []
        successful_delegates: list[dict[str, Any]] = []
        for tool_call in tool_calls:
            if self.stop.is_set():
                self.progress.tool = None
                return batch_results, successful_delegates, True, False
            if time.monotonic() >= self.wall_deadline:
                self.progress.tool = None
                return batch_results, successful_delegates, False, True
            name = tool_call["name"]
            arguments = tool_call["arguments"]
            self.progress.tool = name
            progress_sink = (
                tool_progress_callback(self.writer, self.config, name, turn)
                if self.writer is not None and name in {"run_shell", "git_op"}
                else None
            )
            with self._tool_context(progress_sink=progress_sink) as ctx:
                try:
                    tool_result = await run_tool_with_lifecycle(
                        name,
                        arguments,
                        ctx,
                        writer=self.writer,
                        config=self.config,
                        turn=turn,
                        batch_index=len(batch_results),
                        batch_size=len(tool_calls),
                        ack_waiters=self.lifecycle_ack_waiters,
                    )
                finally:
                    self.progress.tool = None
                    if progress_sink is not None:
                        await cast(Any, progress_sink).flush()
            if name == "delegate" and tool_result.ok:
                successful_delegates.append(arguments)
            if name in ("write_file", "edit_file") and tool_result.ok:
                self.code_changed = True
                self.verified_after_change = False
                self.verification_failed = False
            elif name == "run_shell":
                self.verified_after_change = tool_result.ok
                self.verification_failed = not tool_result.ok
            batch_results.append((name, arguments, tool_result))
        return batch_results, successful_delegates, False, False

    async def _execute_concurrent_tool_batch(
        self, tool_calls: list[dict[str, Any]]
    ) -> list[tuple[str, dict[str, Any], ToolResult]]:
        self.progress.tool = (
            tool_calls[0]["name"] if len(tool_calls) == 1 else f"parallel×{len(tool_calls)}"
        )
        with self._tool_context() as ctx:
            try:
                gathered = await asyncio.gather(
                    *(
                        run_tool(tool_call["name"], tool_call["arguments"], ctx)
                        for tool_call in tool_calls
                    ),
                    return_exceptions=True,
                )
            finally:
                self.progress.tool = None
        batch_results: list[tuple[str, dict[str, Any], ToolResult]] = []
        for tool_call, gathered_result in zip(tool_calls, gathered, strict=True):
            name = tool_call["name"]
            arguments = tool_call["arguments"]
            if isinstance(gathered_result, asyncio.CancelledError):
                raise gathered_result
            if isinstance(gathered_result, Exception):
                tool_result = ToolResult(ok=False, error=f"{name} failed: {gathered_result}")
            else:
                tool_result = cast(ToolResult, gathered_result)
            batch_results.append((name, arguments, tool_result))
        return batch_results

    async def _dispatch_tool_batch(
        self, turn: int, tool_calls: list[dict[str, Any]]
    ) -> tuple[list[tuple[str, dict[str, Any], ToolResult]], list[dict[str, Any]], bool, bool]:
        if time.monotonic() >= self.wall_deadline:
            return [], [], False, True
        parallel_shell_batch = len(tool_calls) > 1 and all(
            is_parallel_shell_call(tool_call) for tool_call in tool_calls
        )
        if parallel_shell_batch:
            results = await self._execute_parallel_shell_batch(turn, tool_calls)
            return results, [], False, False
        if not all(tool_call["name"] in CONCURRENT_TOOL_NAMES for tool_call in tool_calls):
            return await self._execute_sequential_tool_batch(turn, tool_calls)
        results = await self._execute_concurrent_tool_batch(tool_calls)
        return results, [], False, False

    def _record_batch_observations(
        self,
        turn: int,
        action: dict[str, Any],
        action_message: dict[str, Any],
        tool_calls: list[dict[str, Any]],
        batch_results: list[tuple[str, dict[str, Any], ToolResult]],
        *,
        batch_cancelled: bool,
        batch_deadline_exceeded: bool,
    ) -> None:
        for batch_index, (name, _arguments, tool_result) in enumerate(batch_results):
            if tool_result.ok:
                self.had_successful_tool_call = True
            record_situation_tool(
                self.situation_events,
                self.config,
                name,
                tool_result,
                turn,
                batch_index=batch_index,
            )
        self.last_tool_batch_ok = (
            bool(batch_results)
            and all(tool_result.ok for _, _, tool_result in batch_results)
            and not batch_cancelled
            and not batch_deadline_exceeded
        )
        batch_messages = [action_message]
        progress_tool_results: list[tuple[Mapping[str, Any], bool, str]] = []
        for name, arguments, tool_result in batch_results:
            observation_content = tool_observation(name, tool_result)
            # Match restore(): evidence is the bounded observation the
            # model sees, including its visible truncation/artifact data.
            result_content = observation_content.partition("\n")[2]
            progress_tool_results.append(
                ({"name": name, "arguments": arguments}, tool_result.ok, result_content)
            )
            batch_messages.append({"role": "user", "content": observation_content})
        if batch_cancelled or batch_deadline_exceeded:
            reason = "batch cancelled" if batch_cancelled else "task hard wall deadline exceeded"
            batch_messages.extend(
                {"role": "user", "content": f"not executed: {reason}"}
                for _tool_call in tool_calls[len(batch_results) :]
            )
        self._append_batch_messages(batch_messages)
        self.progress_detector.observe(action=action, tool_results=progress_tool_results)

    def _append_batch_messages(self, batch_messages: list[dict[str, Any]]) -> None:
        self.state.append_messages(batch_messages)

    async def _check_post_batch_budgets(
        self,
        turn: int,
        *,
        batch_cancelled: bool,
        batch_deadline_exceeded: bool,
    ) -> dict[str, Any] | None:
        if self.stop.is_set() or batch_cancelled:
            return self._result("cancelled", None, turn - 1)
        if batch_deadline_exceeded:
            return self._result(
                "failed",
                phase_failure(
                    "wall hard deadline exceeded", final_synthesis=self.final_synthesis_call
                ),
                turn,
            )
        if self.config.max_tokens > 0 and self.state.budget_new_tokens >= self.config.max_tokens:
            return await self._pause_or_fail_budget("token_budget", turn)
        if time.monotonic() >= self.admission_deadline:
            return await self._pause_or_fail_budget("wall_clock", turn)
        return None

    async def _emit_batch_events_and_checkpoint(
        self,
        turn: int,
        tool_calls: list[dict[str, Any]],
        batch_results: list[tuple[str, dict[str, Any], ToolResult]],
        *,
        batch_cancelled: bool,
        batch_deadline_exceeded: bool,
    ) -> bool:
        if self.writer is None:
            return batch_deadline_exceeded or (time.monotonic() >= self.wall_deadline)
        for batch_index, (name, arguments, tool_result) in enumerate(batch_results):
            await emit_tool_event(
                self.writer,
                self.config,
                name,
                arguments,
                turn,
                tool_result,
                batch_index=batch_index,
            )
            await finish_tool_lifecycle(
                self.writer,
                self.config,
                name,
                turn,
                batch_index,
                len(tool_calls),
                tool_result,
                self.lifecycle_ack_waiters,
            )
        batch_deadline_exceeded = batch_deadline_exceeded or (
            time.monotonic() >= self.wall_deadline
        )
        if (batch_results or batch_cancelled) and not batch_deadline_exceeded:
            await self._persist_turn_checkpoint(turn)
            self.last_turn_checkpoint = turn
            batch_deadline_exceeded = time.monotonic() >= self.wall_deadline
        return batch_deadline_exceeded

    async def _fold_for_semantic_delegate(
        self, turn: int
    ) -> tuple[ContextCheckpoint | None, dict[str, Any] | None]:
        pre_fold_checkpoint = self.state.current_epoch_checkpoint
        folded, compaction_failure = await self._bound_context(turn, force=True)
        if isinstance(compaction_failure, BudgetPause) or (
            self.config.max_tokens > 0 and self.state.budget_new_tokens >= self.config.max_tokens
        ):
            return None, await self._pause_or_fail_budget("token_budget", turn)
        if isinstance(compaction_failure, WallPause):
            return None, await self._pause_or_fail_budget("wall_clock", turn)
        if compaction_failure is not None:
            return None, self._result("failed", f"compaction_failed: {compaction_failure}", turn)
        batch_checkpoint = self.state.current_epoch_checkpoint
        missing_new_checkpoint = (
            not folded
            or batch_checkpoint is None
            or (
                pre_fold_checkpoint is not None
                and batch_checkpoint.checkpoint_ref == pre_fold_checkpoint.checkpoint_ref
            )
        )
        if missing_new_checkpoint:
            return None, self._result(
                "failed",
                "compaction_failed: semantic delegate requires a new context checkpoint",
                turn,
            )
        return batch_checkpoint, None

    async def _write_delegate_pre_fold_checkpoint(
        self, turn: int, result: Any, *, emit_event: bool = True
    ) -> ContextCheckpoint | None:
        assert self.state.base_messages is not None
        next_epoch = self.state.epoch_count + 1
        checkpoint = await asyncio.to_thread(
            write_epoch_checkpoint,
            self.config,
            **self._epoch_payload(
                turn,
                result,
                copy.deepcopy(list(self.state.base_messages)),
                copy.deepcopy(self.state.context_continuation),
                epoch=next_epoch,
            ),
        )
        if checkpoint is None:
            return None
        self.state.current_epoch_checkpoint = checkpoint
        self.state.adopt_epoch(checkpoint.epoch)
        if checkpoint.cache_key.redacted and not self.state.cast_state.redacted:
            self.state.cast_state = replace(self.state.cast_state, redacted=True)
        # The checkpoint event records whether persistence had to fit the
        # content; exact fork/cache paths keep rejecting that flag independently.
        if emit_event and self.writer is not None:
            await emit_context_checkpoint(
                self.writer, self.config, checkpoint, request_id=self.run_request_id
            )
        return checkpoint

    async def _emit_delegate_proposals(
        self,
        successful_delegates: Sequence[dict[str, Any]],
        *,
        pre_fold_ref: str | None,
        post_fold_ref: str | None,
        is_mixed: bool,
    ) -> None:
        if self.writer is None:
            return
        for delegate_args in successful_delegates:
            checkpoint_ref: str | None = None
            if is_mixed:
                mode = _delegate_context_mode(delegate_args)
                if mode == "semantic":
                    checkpoint_ref = post_fold_ref
                elif mode in {None, "trunk"}:
                    checkpoint_ref = pre_fold_ref
            await emit_child_proposal(
                self.writer,
                self.config.task_id,
                delegate_args,
                checkpoint_ref=checkpoint_ref,
            )

    async def _suspend_for_delegate(
        self,
        turn: int,
        result: Any,
        successful_delegates: list[dict[str, Any]],
    ) -> dict[str, Any] | None:
        if self.config.checkpoint_root is None:
            return None
        has_semantic = any(_delegate_context_mode(d) == "semantic" for d in successful_delegates)
        has_trunk = any(_delegate_context_mode(d) in {None, "trunk"} for d in successful_delegates)
        is_mixed = has_semantic and has_trunk
        pre_fold_checkpoint: ContextCheckpoint | None = None
        post_fold_checkpoint: ContextCheckpoint | None = None
        prior_checkpoint = self.state.current_epoch_checkpoint
        prior_epoch = self.state.epoch_count
        prior_cast_state = self.state.cast_state
        if not has_semantic or is_mixed:
            pre_fold_checkpoint = await self._write_delegate_pre_fold_checkpoint(
                turn, result, emit_event=not is_mixed
            )
            if pre_fold_checkpoint is None:
                return None
        if has_semantic:
            post_fold_checkpoint, fold_outcome = await self._fold_for_semantic_delegate(turn)
            if fold_outcome is not None:
                if (
                    is_mixed
                    and pre_fold_checkpoint is not None
                    and self.state.current_epoch_checkpoint == pre_fold_checkpoint
                ):
                    self.state.current_epoch_checkpoint = prior_checkpoint
                    self.state.epoch_count = prior_epoch
                    self.state.cast_state = prior_cast_state
                return fold_outcome
            if is_mixed and pre_fold_checkpoint is not None and self.writer is not None:
                await emit_context_checkpoint(
                    self.writer, self.config, pre_fold_checkpoint, request_id=self.run_request_id
                )
        batch_checkpoint = (
            post_fold_checkpoint if post_fold_checkpoint is not None else pre_fold_checkpoint
        )
        if batch_checkpoint is None:
            return None
        if self.state.cast_state.phase is CastPhase.ACTIVE:
            self.state.step_cast(DelegateSuspended(reason="delegate"))
        await self._emit_delegate_proposals(
            successful_delegates,
            pre_fold_ref=(
                pre_fold_checkpoint.checkpoint_ref if pre_fold_checkpoint is not None else None
            ),
            post_fold_ref=(
                post_fold_checkpoint.checkpoint_ref if post_fold_checkpoint is not None else None
            ),
            is_mixed=is_mixed,
        )
        return {
            **self._result(TaskStatus.SUSPENDED.value, None, turn),
            "provider": batch_checkpoint.cache_key.provider or result.provider,
            "latency_s": max(0.0, float(result.latency_s)),
            "epoch": batch_checkpoint.epoch,
            "checkpoint_ref": batch_checkpoint.checkpoint_ref,
            "compaction_deferred": self.state.compaction_deferred,
            "consecutive_compaction_deferrals": self.state.consecutive_compaction_deferrals,
        }

    def _tool_call_denial(self, call: Mapping[str, Any], turn: int) -> str | None:
        denial = permission_denied(
            call["name"],
            call["arguments"],
            self.config,
            final_synthesis=self.final_synthesis_call,
        )
        if denial is not None:
            return denial
        if (
            call["name"] == "delegate"
            and self.config.max_turns > 0
            and turn >= self.config.max_turns
        ):
            return "permission_denied:delegate_at_turn_limit"
        return None

    async def _handle_tool_calls(
        self,
        turn: int,
        result: Any,
        action: dict[str, Any],
        action_message: dict[str, Any],
        tool_calls: list[dict[str, Any]],
    ) -> dict[str, Any] | None:
        denials = [self._tool_call_denial(call, turn) for call in tool_calls]
        if any(denial is not None for denial in denials):
            return await self._handle_denied_tool_batch(
                turn, action, action_message, tool_calls, denials
            )
        if self.stop.is_set():
            return self._result("cancelled", None, turn - 1)
        (
            batch_results,
            successful_delegates,
            batch_cancelled,
            batch_deadline_exceeded,
        ) = await self._dispatch_tool_batch(turn, tool_calls)
        batch_deadline_exceeded = batch_deadline_exceeded or any(
            tool_result.deadline_exceeded for _, _, tool_result in batch_results
        )
        self._record_batch_observations(
            turn,
            action,
            action_message,
            tool_calls,
            batch_results,
            batch_cancelled=batch_cancelled,
            batch_deadline_exceeded=batch_deadline_exceeded,
        )
        if self.progress_detector.repeated_evidence:
            repeat_directive = (
                REPEATED_EVIDENCE_FINALIZATION_DIRECTIVE
                if finalization_due(
                    turn,
                    self.state.cast_state.finalization_armed,
                    self.state.budget_new_tokens,
                    self.soft_cap,
                    self.config,
                )
                else REPEATED_EVIDENCE_DIRECTIVE
            )
            self.state.append_message({"role": "user", "content": repeat_directive}, self.config)
            self.progress_detector.mark_repeat_warning_sent()
        will_suspend_delegate = (
            self.config.context_reuse
            and self.config.checkpoint_root is not None
            and bool(successful_delegates)
            and not self.final_synthesis_call
        )
        if not will_suspend_delegate:
            self._arm_finalization(turn)
        batch_deadline_exceeded = await self._emit_batch_events_and_checkpoint(
            turn,
            tool_calls,
            batch_results,
            batch_cancelled=batch_cancelled,
            batch_deadline_exceeded=batch_deadline_exceeded,
        )
        early = await self._check_post_batch_budgets(
            turn,
            batch_cancelled=batch_cancelled,
            batch_deadline_exceeded=batch_deadline_exceeded,
        )
        if early is not None:
            return early
        if will_suspend_delegate:
            suspended = await self._suspend_for_delegate(turn, result, successful_delegates)
            if suspended is not None:
                return suspended
            self._arm_finalization(turn)
            return None
        if (
            (not self.config.context_reuse or self.config.checkpoint_root is None)
            and successful_delegates
            and self.writer is not None
        ):
            for delegate_args in successful_delegates:
                await emit_child_proposal(self.writer, self.config.task_id, delegate_args)
        return None

    async def _run_single_turn(self, turn: int) -> dict[str, Any] | None:
        self.progress.turn = turn
        self.progress.status = "working"
        self.final_synthesis_call = self.state.cast_state.finalization_armed
        for check in (self._check_turn_entry_budgets, self._prepare_turn_context):
            early = await check(turn)
            if early is not None:
                return early
        prompt, sent_prompt, situation_provenance = await self._build_turn_prompt(turn)
        result, provider_errors, early = await self._invoke_provider(
            turn, prompt, sent_prompt, situation_provenance
        )
        if early is not None:
            return early
        assert result is not None
        early = await self._record_provider_response(
            turn, result, provider_errors, sent_prompt, situation_provenance
        )
        if early is not None:
            return early
        try:
            result, action = parse_provider_action(result)
        except ValueError as exc:
            fallback = prose_finish_action(
                result, can_finish_from_prose=self._can_accept_prose_finish()
            )
            if fallback is None:
                return await self._handle_invalid_action(turn, result, exc)
            action = fallback
        self.consecutive_invalid_actions = 0
        action_message = canonical_action_message(action)
        phase = getattr(result, "assistant_phase", None)
        if phase in {"commentary", "final_answer"}:
            action_message["phase"] = phase
        # Budget pressure is advice, not a finish-only tool gate. The bounded
        # loop and wall/token limits still own termination.
        tool_calls = action["calls"] if action["type"] == "tool_call" else []
        if action["type"] != "tool_call":
            self.progress_detector.observe(action=action)
        if action["type"] == "finish":
            return await self._handle_finish_action(turn, result, action, action_message)
        if tool_calls:
            return await self._handle_tool_calls(turn, result, action, action_message, tool_calls)
        return None

    async def _finish_turn_limit_exhausted(self, last_turn: int) -> dict[str, Any]:
        paused = await self._suspended_budget_checkpoint("turn_limit", last_turn)
        if paused is not None:
            return paused
        return self._result(
            "failed",
            f"no terminal action before turn limit ({self.config.max_turns})",
            self.progress.turn,
        )

    async def run(self) -> dict[str, Any]:
        early = await self._initialize_context()
        if early is not None:
            return early
        try:
            # ``max_turns`` is a hard provider-call limit unless zero requests
            # an unbounded turn count. Finalization must fit within the same
            # bounded turns when a positive limit is configured.
            turn_range = (
                count(self.first_turn)
                if self.config.max_turns == 0
                else range(self.first_turn, self.config.max_turns + 1)
            )
            last_turn = self.first_turn - 1
            for turn in turn_range:
                last_turn = turn
                terminal = await self._run_single_turn(turn)
                if terminal is not None:
                    return terminal
            if self.config.max_turns > 0:
                return await self._finish_turn_limit_exhausted(last_turn)
            raise AssertionError("unbounded agent loop exited without a terminal condition")
        except ContextForkError as exc:
            reason = str(exc).strip() or "context continuation failed"
            return self._result(
                "failed",
                phase_failure(reason, final_synthesis=self.final_synthesis_call),
                self.progress.turn,
            )
        except GenerationFenceError as exc:
            return self._result("failed", str(exc), self.progress.turn)


async def _run_agent_loop(  # pyright: ignore[reportGeneralTypeIssues]
    *,
    config: AgentConfig,
    router: Diffundo,
    tier: ProviderTier,
    model: str,
    model_identity: str = "",
    worktree: Path,
    writer: asyncio.StreamWriter | None,
    stop: threading.Event,
    progress: AgentProgress,
    provider_compat: Mapping[str, tuple[str, str | None]] | None = None,
    provider_boundaries: Mapping[str, Mapping[str, Any]] | None = None,
    run_request_id: str | None = None,
    defer_terminal_checkpoint: bool = False,
    lifecycle_ack_waiters: dict[tuple[str, str], asyncio.Future[dict[str, Any]]] | None = None,
) -> dict[str, Any]:
    """Bounded provider-backed tool loop: one router call per turn, strict
    action parsing, permission checks, tool dispatch, tool_event + checkpoint.

    With ``config.context_fork`` the first prompt reuses a checkpointed epoch
    prefix; with ``config.resume`` the transcript is seeded from a checkpoint
    plus bounded child-result envelopes. A ``context_reuse`` task suspends at
    a successful ``delegate`` boundary with a durable epoch checkpoint.

    Returns a loop outcome dict: status / failure_reason / summary / turn /
    cumulative usage / provider / latency_s / bounded transcript, plus
    ``epoch``/``checkpoint_ref`` for the suspended status.
    """
    return await _AgentLoopRunner(
        config=config,
        router=router,
        tier=tier,
        model=model,
        model_identity=model_identity,
        worktree=worktree,
        writer=writer,
        stop=stop,
        progress=progress,
        provider_compat=provider_compat,
        provider_boundaries=provider_boundaries,
        run_request_id=run_request_id,
        defer_terminal_checkpoint=defer_terminal_checkpoint,
        lifecycle_ack_waiters=lifecycle_ack_waiters,
    ).run()


async def _load_provider_boundaries(
    writer: asyncio.StreamWriter | None,
    config: AgentConfig,
    run: dict[str, Any],
) -> tuple[dict[str, tuple[str, str | None]], dict[str, dict[str, Any]]] | None:
    """Resolve provider compatibility and boundaries with bounded degradation retries."""
    provider_compat: dict[str, tuple[str, str | None]] = {}
    provider_boundaries: dict[str, dict[str, Any]] = {}
    consecutive_degradations = 0
    for _attempt in range(MAX_CONSECUTIVE_PROVIDER_BOUNDARY_DEGRADATIONS):
        try:
            configured_provider_path = provider_path()
            configured_providers = apply_fanout_reasoning_effort(
                load_providers(configured_provider_path),
                config.fanout_config,
            )
        except Exception as exc:
            consecutive_degradations += 1
            provider_compat = {}
            provider_boundaries = {}
            if writer is not None:
                await emit_provider_boundary_degraded(writer, config, run, exc)
            if consecutive_degradations >= MAX_CONSECUTIVE_PROVIDER_BOUNDARY_DEGRADATIONS:
                return None
            continue
        for provider in configured_providers:
            try:
                name = provider.name
                compatibility = (provider.protocol.value, provider.reasoning_effort)
                boundary = provider_boundary(
                    config, provider, provider_config_path=configured_provider_path
                )
            except Exception as exc:
                consecutive_degradations += 1
                if writer is not None:
                    await emit_provider_boundary_degraded(writer, config, run, exc)
                if consecutive_degradations >= MAX_CONSECUTIVE_PROVIDER_BOUNDARY_DEGRADATIONS:
                    return None
                continue
            provider_compat[name] = compatibility
            provider_boundaries[name] = boundary
            consecutive_degradations = 0
        break
    return provider_compat, provider_boundaries


def _apply_suspended_outcome(
    outcome: dict[str, Any], loop_outcome: dict[str, Any]
) -> dict[str, Any]:
    epoch = loop_outcome.get("epoch")
    checkpoint_ref = loop_outcome.get("checkpoint_ref")
    if type(epoch) is not int or epoch <= 0 or not isinstance(checkpoint_ref, str):
        return _loop_failure_outcome(
            {
                "status": "failed",
                "failure_reason": "suspension snapshot has no context checkpoint",
            }
        )
    outcome.update(
        status=TaskStatus.SUSPENDED.value,
        failure_reason=None,
        epoch=epoch,
        checkpoint_ref=checkpoint_ref,
        summary=cap_utf8(loop_outcome.get("summary", "") or "", MAX_SUMMARY_CHARS),
    )
    response = loop_outcome.get("response")
    if isinstance(response, str) and response:
        outcome["response"] = response
    return outcome


async def _publish_finalized_outcome(
    *,
    writer: asyncio.StreamWriter | None,
    config: AgentConfig,
    run: dict[str, Any],
    stop: threading.Event,
    loop_status: str,
    loop_outcome: dict[str, Any],
    outcome: dict[str, Any],
) -> dict[str, Any]:
    # ``stop`` may be set while the synchronous finalizer is staging or
    # committing.  Re-check before publishing the outcome so a cancellation
    # racing finalization can never become a successful terminal result.
    if stop.is_set() and outcome.get("status") == TaskStatus.SUCCEEDED.value:
        outcome["status"] = TaskStatus.CANCELLED.value
        outcome["failure_reason"] = "task cancelled during finalization"
    if loop_status == TaskStatus.SUSPENDED.value and outcome["status"] == "succeeded":
        outcome = _apply_suspended_outcome(outcome, loop_outcome)
        if outcome["status"] == "failed":
            return outcome
    if stop.is_set() and outcome.get("status") in {
        TaskStatus.SUCCEEDED.value,
        TaskStatus.SUSPENDED.value,
    }:
        outcome["status"] = TaskStatus.CANCELLED.value
        outcome["failure_reason"] = "task cancelled during finalization"
    final_checkpoint = outcome.pop("_checkpoint_path", None)
    terminal_checkpoint = outcome.pop("_context_checkpoint", None)
    if writer is not None and final_checkpoint is not None:
        await emit_checkpoint(
            writer,
            config,
            loop_outcome.get("turn", 0),
            Path(final_checkpoint),
            outcome.get("commits", []),
        )
    if writer is not None and terminal_checkpoint is not None:
        await emit_context_checkpoint(
            writer, config, terminal_checkpoint, request_id=run.get("request_id")
        )
    cancel_terminal_if_requested(outcome, stop.is_set())
    return outcome


async def _do_provider_work(
    run: dict[str, Any],
    config: AgentConfig,
    stop: threading.Event,
    writer: asyncio.StreamWriter | None,
    progress: AgentProgress,
    lifecycle_ack_waiters: dict[tuple[str, str], asyncio.Future[dict[str, Any]]] | None = None,
) -> dict[str, Any]:
    worktree = Path(run["worktree_path"]).resolve()
    if not worktree.exists():
        return _loop_failure_outcome(
            {
                "status": "failed",
                "failure_reason": f"worker worktree is missing: {worktree}",
                "requires_commit": config.requires_commit,
            }
        )
    try:
        fanout_config = cast(dict[str, Any], config.fanout_config)
        router, tier, model, model_identity = provider_router(
            fanout_config,
            assigned_provider=config.assigned_provider,
            authorized_providers=config.authorized_providers,
            authorized_providers_explicit=config.authorized_providers_explicit,
            debt=config.debt,
            task_id=config.task_id,
            requirements=config.requirements,
        )
    except Exception as exc:
        failure_reason = f"provider routing failed: {exc.__class__.__name__}"
        if isinstance(exc, AllProvidersFailed) and str(exc.last_error) == (
            "authorized_providers explicitly empty"
        ):
            failure_reason = "authorized_providers explicitly empty"
        return _loop_failure_outcome(
            {
                "status": "failed",
                "failure_reason": failure_reason,
                "requires_commit": config.requires_commit,
            }
        )
    loaded_boundaries = await _load_provider_boundaries(writer, config, run)
    if loaded_boundaries is None:
        return _loop_failure_outcome(
            {
                "status": "failed",
                "failure_reason": "provider boundary degraded too many times",
                "requires_commit": config.requires_commit,
            }
        )
    provider_compat, provider_boundaries = loaded_boundaries
    worker_identity = secrets.token_hex(16)
    loop_outcome = await _run_agent_loop(
        config=config,
        router=router,
        tier=tier,
        model=model,
        model_identity=model_identity,
        worktree=worktree,
        writer=writer,
        stop=stop,
        progress=progress,
        provider_compat=provider_compat,
        provider_boundaries=provider_boundaries,
        run_request_id=run.get("request_id"),
        defer_terminal_checkpoint=True,
        lifecycle_ack_waiters=lifecycle_ack_waiters,
    )
    loop_status = loop_outcome["status"]
    if loop_status == "suspended" and loop_outcome.get("suspension_reason") in SUSPENSION_REASONS:
        # Do not stage/commit a partially completed task. Its checkpoint binds
        # the intact workspace; only explicit continuation may run it again.
        outcome = _loop_failure_outcome(loop_outcome)
        metadata = cumulative_provider_metadata(loop_outcome)
        if metadata is not None:
            outcome["provider_metadata"] = metadata
        return outcome
    if loop_status not in {"succeeded", TaskStatus.SUSPENDED.value}:
        return _loop_failure_outcome(loop_outcome)

    def write_final_checkpoint(sha: str) -> Path | None:
        return write_checkpoint_file(
            config,
            loop_outcome.get("turn", 0),
            loop_outcome.get("transcript", []),
            loop_outcome.get("usage", {}),
            [sha],
            compaction_deferred=bool(loop_outcome.get("compaction_deferred", False)),
            consecutive_compaction_deferrals=int(
                loop_outcome.get("consecutive_compaction_deferrals", 0)
            ),
            code_changed=True,
            no_progress_actions=int(loop_outcome.get("no_progress_actions", 0)),
            context_epoch=int(loop_outcome.get("context_epoch", 0)),
            verified_after_change=bool(loop_outcome.get("verified_after_change", False)),
            verification_failed=bool(loop_outcome.get("verification_failed", False)),
        )

    outcome = await asyncio.to_thread(
        finalize_worktree,
        run=run,
        config=config,
        worktree=worktree,
        generation=config.generation,
        worker_identity=worker_identity,
        stop=stop,
        loop_outcome=loop_outcome,
        write_final_checkpoint=write_final_checkpoint,
    )
    return await _publish_finalized_outcome(
        writer=writer,
        config=config,
        run=run,
        stop=stop,
        loop_status=loop_status,
        loop_outcome=loop_outcome,
        outcome=outcome,
    )


async def _run_task(
    writer: asyncio.StreamWriter,
    run: dict[str, Any],
    task_id: str,
    generation: int,
    stop: threading.Event,
    config: AgentConfig,
    lifecycle_ack_waiters: dict[tuple[str, str], asyncio.Future[dict[str, Any]]] | None = None,
) -> dict[str, Any]:
    return await run_task(
        writer,
        run,
        task_id,
        generation,
        stop,
        config,
        lifecycle_ack_waiters,
        progress=AgentProgress(),
        do_work_fn=do_work,
    )


async def run(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> int:
    """Run the worker wire session with the provider task runner."""
    return await run_wire(reader, writer, _run_task)


async def _amain() -> int:
    reader, writer = await open_stdio()
    try:
        return await run(reader, writer)
    finally:
        writer.close()
        await writer.wait_closed()


def main() -> int:
    logging.basicConfig(
        stream=sys.stderr,
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    try:
        return asyncio.run(_amain())
    except KeyboardInterrupt:
        return 1


if __name__ == "__main__":
    sys.exit(main())
