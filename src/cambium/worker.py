"""Worker runtime (Opifex seed) — ``python -m cambium.worker``.

Speaks the Nuntius JSON-Lines wire protocol over stdio
(`docs/architecture/architecture.md` §5). By default
one worker executes one task and then exits; when the init carries
``worker_reuse: true`` the worker stays alive after the task and waits for a
rebind init on stdin (eval-3 ADOPT warm pool):

    init                        ->  ready (echoes the init request_id and the
                                    generation fencing token)
    run_task                    ->  heartbeat(s) every ~1s while working
                                ->  response_chunk(s) when finish returns a
                                    user-facing response -> result_envelope
                                    (echoes the run_task request_id, task_id,
                                    and generation) ->
                                    exit_message (connection level; carries
                                    NO request_id)
                                ->  with ``worker_reuse``: result_envelope
                                    then reuse_ready (keeps the process alive)
    init (rebind, reuse only)   ->  clears ALL per-task state (agent loop,
                                    transcript, tool state, LM clients), chdir
                                    to the new worktree, then ready; the
                                    single-init exit behavior is unchanged
                                    when ``worker_reuse`` is absent
    check_health                ->  ok (echoes the request_id, generation)
    steer                       ->  {"action": "cancel"} aborts the current
                                    task (status cancelled); anything else is
                                    logged and ignored (v2.1 hook)
    propose_child (outbound)    ->  after the task body, one message per
                                    entry in the run payload's
                                    ``proposed_children`` list, or during the
                                    agent loop, one message per successful
                                    ``delegate`` tool call; both shapes are
                                    {request_id, parent_task_id,
                                    child_task_id, kind, spec}. The
                                    supervisor validates the revision and
                                    replies with durable ``child_admitted`` /
                                    ``child_rejected`` events (no wire ack)
    cancel                      ->  ok (ack) then abort the current task with
                                    status "cancelled"
    shutdown                    ->  ok (ack), abort the current task, then
                                    exit_message (reason "shutdown") + exit 0

A reuse-enabled worker exits cleanly (code 0) when stdin closes while it is
idle between tasks.

Defensive timeouts (worker self-protection if the supervisor dies):
    - init deadline: no init message within ``INIT_TIMEOUT_S`` (default 30 s,
      env ``CAMBIUM_INIT_TIMEOUT_S``) -> ``fatal_error`` + exit 1.
    - idle deadline: no message from the supervisor within ``IDLE_TIMEOUT_S``
      (default 300 s, env ``CAMBIUM_IDLE_TIMEOUT_S``) after ``ready`` -> the
      worker aborts any current task and exits gracefully (``exit_message``
      reason "idle", exit 0). No ``result_envelope`` is emitted for the
      aborted task — the supervisor is presumed gone.

Task spec (the ``run_task`` body) carries the task and worktree context:

    task_id         stable task id (echoed everywhere)
    scratch_repo    git repo the throwaway worktree is branched from
    worktree_path   where the throwaway worktree is created (must stay under
                    the scratch repo's parent — path safety)
    branch          name of the throwaway branch

The worker runs the provider-backed agent loop: it loads the provider file
named by the worker's absolute
``CAMBIUM_PROVIDERS`` environment variable and iterates bounded
``Diffundo.call`` turns, each accepting exactly one JSON action:

    {"type": "tool_call", "calls": [{"name": <schema name>, "arguments": {...}}, ...]}
    {"type": "finish", "summary": <non-empty summary>, "objective_met": <boolean>}

Legacy tool actions with top-level ``name``/``arguments`` remain accepted and
are normalized to a one-call batch.

The agent acts directly through tool calls and finishes when the objective is
met. With durable context reuse,
completed raw tails become strict immutable semantic deltas. A typed CAST policy
rolls an overgrown delta sequence into a deterministic K0 materialized view while
retaining an immutable rollover manifest outside the active prompt. Without
context reuse, the legacy bounded transcript projection remains available.

Tool calls use the worktree as cwd (with shell/git permissions from
``init.permissions``); file-tool paths may be absolute anywhere on the system
and relative paths resolve against cwd. They emit ``tool_event`` messages and persist
``checkpoint`` state under ``$CAMBIUM_SESSION_ID/.cambium/checkpoints/``.
Every router call also emits one ``usage_event`` (implementation
plan step 3): provider/model/turn, token fields, estimated cost, latency,
Retry-After, request-rate status, account-quota owner, stable prompt-prefix
bytes, provider-reported cache-hit, and failure reason; fields the provider
did not report are omitted, never an error. Every tool result, including lint
feedback from ``write_file``, is appended to the transcript so the agent sees
success or failure.
The worker owns at most one fenced commit of the resulting changes; a
successful provider loop that leaves no non-``.cambium`` changes owns none.
A true no-op succeeds only when ``requires_commit`` is false and the worktree
HEAD still resolves to the base commit; it writes no final transcript
checkpoint. An advanced HEAD is reported as a failure so no unfenced commit
is ever merged.

Malformed wire input is fatal: the worker emits ``fatal_error``, then
``exit_message`` (reason "fatal"), and exits nonzero (let-it-crash). The
process exit code is 0 when the worker delivered a terminal result envelope
(the task outcome lives in the envelope ``status``) or when the exit is a
graceful supervisor- or worker-initiated close (shutdown, idle).
"""

from __future__ import annotations

import asyncio
import copy
import json
import logging
import secrets
import sys
import threading
import time
from collections.abc import Mapping, Sequence
from dataclasses import replace
from itertools import count
from pathlib import Path
from typing import Any, cast

from cambium.checkpoints import (
    MAX_CONTEXT_MESSAGES,
    MAX_OBSERVATION_BYTES,
    ContextCheckpoint,
    ContextForkError,
    cap_utf8,
    load_epoch_checkpoint,
    load_turn_checkpoint,
    messages_sha256,
    provider_boundary,
    safe_task_id,
    sha256_hex,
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
    semantic_summary_messages,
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
    accumulate_usage,
    attempt_failure_usage_events,
    build_agent_prompt,
    canonical_action_message,
    child_result_lines,
    cumulative_provider_metadata,
    exposed_tool_schemas,
    failure_usage_event,
    final_synthesis_message,
    fork_prompt,
    invalid_usage_fields,
    is_evidence_read_call,
    native_tool_action,
    normalize_tool_calls,
    parse_provider_action,
    permission_denied,
    phase_failure,
    prose_finish_action,
    provider_call_failure_reason,
    resolve_fork_prefix,
    strip_finalization_directive,
    success_usage_event,
    summarize_transcript,
    tool_observation,
    usage_budget_charge,
    usage_prompt_tokens,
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
    validate_resume,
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
    CompactionPause,
    WallPause,
    append_context_message,
    append_resume_situation_events,
    append_situation_event,
    arm_finalization,
    bind_router_checkpoint_lineage,
    bind_router_provider,
    bound_context_continuation,
    call_provider,
    context_state_message,
    drop_finalization_directive,
    emit_checkpoint,
    emit_context_checkpoint,
    emit_provider_boundary_degraded,
    emit_usage_event,
    finalization_due,
    initial_situation_events,
    maybe_restore_turn_context,
    persist_checkpoint,
    record_situation_tool,
    record_situation_usage,
    router_cache_identity,
    situation_frame_provenance,
    situation_git_identity,
    situation_message,
    sync_context_transcript,
    worker_situation_state,
    write_checkpoint_file,
)
from cambium.worker_wire import (
    await_tool_lifecycle_ack,
    emit_delegated_child,
    emit_terminal_outcome,
    emit_tool_event,
    finalize_worktree,
    finish_tool_lifecycle,
    open_stdio,
    run_task,
    run_tool_with_lifecycle,
    run_wire,
    terminal_action_record,
    tool_progress_callback,
)
from cambium.worker_wire import (
    send as send,
)

# Re-exports retained for existing test callers.
_workspace_hash = workspace_hash
_load_turn_checkpoint = load_turn_checkpoint
_write_epoch_checkpoint = write_epoch_checkpoint
_load_epoch_checkpoint = load_epoch_checkpoint
_messages_sha256 = messages_sha256
_validate_resume = validate_resume
_native_tool_action = native_tool_action
_parse_provider_action = parse_provider_action
_ProgressDetector = ProgressDetector
_phase_failure = phase_failure
_normalize_tool_calls = normalize_tool_calls
_write_checkpoint_file = write_checkpoint_file
_emit_terminal_outcome = emit_terminal_outcome


def _loop_failure_outcome(loop_outcome: dict[str, Any]) -> dict[str, Any]:
    outcome = {
        "status": loop_outcome.get("status", "failed"),
        "failure_reason": loop_outcome.get("failure_reason"),
        "requires_commit": bool(loop_outcome.get("requires_commit", False)),
        "commits": [],
        "files_changed": [],
        "diff": "",
        "diff_truncated": False,
        "summary": loop_outcome.get("summary", "")[:MAX_SUMMARY_CHARS],
    }
    response = loop_outcome.get("response")
    if isinstance(response, str) and response:
        outcome["response"] = response
    if outcome["status"] == TaskStatus.SUSPENDED.value:
        outcome["epoch"] = loop_outcome.get("epoch")
        outcome["checkpoint_ref"] = loop_outcome.get("checkpoint_ref")
        if loop_outcome.get("suspension_reason") in {
            "compaction",
            "turn_limit",
            "token_budget",
            "wall_clock",
        }:
            outcome["suspension_reason"] = loop_outcome["suspension_reason"]
    terminal_action = loop_outcome.get("terminal_action")
    if isinstance(terminal_action, dict):
        outcome["terminal_action"] = dict(terminal_action)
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


def _loop_result(
    outcome: dict[str, Any],
    status: str,
    failure_reason: str | None,
    turn: int,
    cumulative_usage: dict[str, int],
    transcript: list[dict[str, Any]],
) -> dict[str, Any]:
    return {
        **outcome,
        "status": status,
        "failure_reason": failure_reason,
        "turn": max(0, int(turn)),
        "usage": dict(cumulative_usage),
        "transcript": transcript,
    }


def _observe_progress(
    progress_detector: ProgressDetector,
    content: str | None = None,
    action: Mapping[str, Any] | None = None,
    tool_results: Sequence[tuple[Mapping[str, Any], bool, str]] | None = None,
) -> None:
    progress_detector.observe(content, action, tool_results)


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
            "no_progress_actions": 0,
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
        self.hard_deadline = wall_now_monotonic + max(
            0.0, absolute_hard_wall_deadline - wall_now_epoch
        )
        self.wall_deadline = self.hard_deadline

        self.cumulative_usage: dict[str, int] = {}
        self.budget_new_tokens = 0
        self.previous_prompt_tokens = 0
        self.previous_usage_source: tuple[str, str] | None = None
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
        self.finalized = False
        self.forced_finalization = False
        self.finalization_grace_used = False
        self.final_synthesis_call = False
        self.transcript: list[dict[str, Any]] = []
        self.tools = exposed_tool_schemas(config)
        self.repository, self.branch = situation_git_identity(worktree)
        self.situation_events = initial_situation_events(
            config, worktree, self.repository, self.branch, self.tools
        )
        self.lint_diag = LintDiag()
        self.budget_usd = fanout_budget_usd(config.fanout_config)
        self.progress_detector = ProgressDetector(config.progress_window)
        self.no_progress_actions = 0
        self.verified_after_change = False
        self.verification_failed = False
        self.code_changed = False
        self.had_successful_tool_call = False
        self.last_tool_batch_ok = True
        self.base_messages: tuple[dict[str, Any], ...] | None = None
        self.context_continuation: list[dict[str, Any]] = []
        self.continuation_suffix: list[dict[str, Any]] = []
        self.epoch_count = 0
        self.current_epoch_checkpoint: ContextCheckpoint | None = None
        self.compaction_deferred = False
        self.consecutive_compaction_deferrals = 0
        self.consecutive_invalid_actions = 0
        self.usage_epoch: int | None = None
        self.usage_fork_of: str | None = None
        self.first_turn = 1
        self.last_provider: str | None = None
        self.turn_checkpoint_resumed = False
        self.inherited_redacted = False
        self.last_turn_checkpoint: int | None = None
        self.turn_checkpoint: dict[str, Any] | None = None

    def _result(
        self,
        status: str,
        failure_reason: str | None,
        turn: int,
        *,
        outcome: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        return _loop_result(
            outcome if outcome is not None else self.outcome,
            status,
            failure_reason,
            turn,
            self.cumulative_usage,
            self.transcript,
        )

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
            self.transcript,
            self.cumulative_usage,
            [] if commits is None else commits,
            compaction_deferred=self.compaction_deferred,
            consecutive_compaction_deferrals=self.consecutive_compaction_deferrals,
            suspension_reason=suspension_reason,
            code_changed=self.code_changed,
            no_progress_actions=self.no_progress_actions,
            budget_new_tokens=self.budget_new_tokens,
            previous_prompt_tokens=self.previous_prompt_tokens,
            previous_usage_source=self.previous_usage_source,
        )

    async def _suspended_budget_checkpoint(
        self, reason: str, completed_turn: int
    ) -> dict[str, Any] | None:
        if self.stop.is_set():
            return self._result("cancelled", None, completed_turn)
        if time.monotonic() >= self.wall_deadline:
            return self._result("failed", "wall hard deadline exceeded", completed_turn)
        if (
            self.writer is None
            or self.config.checkpoint_root is None
            or completed_turn <= 0
            or reason not in {"token_budget", "wall_clock"}
        ):
            return None
        commits_so_far = self.outcome.get("commits_so_far", [])
        if not isinstance(commits_so_far, list) or not all(
            isinstance(commit, str) for commit in commits_so_far
        ):
            return None
        path = await self._persist_turn_checkpoint(
            completed_turn, commits=commits_so_far, suspension_reason=reason
        )
        if self.stop.is_set():
            return self._result("cancelled", None, completed_turn)
        if time.monotonic() >= self.wall_deadline:
            return self._result("failed", "wall hard deadline exceeded", completed_turn)
        if path is None:
            return None
        checkpoint_ref = (
            path.resolve().relative_to(self.config.checkpoint_root.resolve()).as_posix()
        )
        return {
            **self.outcome,
            "status": TaskStatus.SUSPENDED.value,
            "failure_reason": None,
            "suspension_reason": reason,
            "checkpoint_ref": checkpoint_ref,
            "epoch": completed_turn,
            "turn": completed_turn,
            "usage": self.cumulative_usage,
            "transcript": self.transcript,
        }

    async def _pause_or_fail_budget(
        self,
        reason: str,
        *,
        completed_turn: int,
        fallback_turn: int,
        fallback_message: str,
    ) -> dict[str, Any]:
        paused = await self._suspended_budget_checkpoint(reason, completed_turn)
        if paused is not None:
            return paused
        return self._result("failed", fallback_message, fallback_turn)

    async def _restore_turn_context(self) -> None:
        (
            self.base_messages,
            self.context_continuation,
            self.transcript,
        ) = await maybe_restore_turn_context(
            turn_checkpoint_resumed=self.turn_checkpoint_resumed,
            compaction_deferred=self.compaction_deferred,
            base_messages=self.base_messages,
            context_continuation=self.context_continuation,
            transcript=self.transcript,
            config=self.config,
            tools=self.tools,
            model_identity=self.model_identity,
        )

    def _arm_finalization(self, turn: int, *, turn_limit: bool = True) -> None:
        (
            self.finalized,
            self.forced_finalization,
            self.finalization_grace_used,
            self.context_continuation,
            self.transcript,
        ) = arm_finalization(
            turn,
            turn_limit=turn_limit,
            base_messages=self.base_messages,
            context_continuation=self.context_continuation,
            transcript=self.transcript,
            config=self.config,
            budget_new_tokens=self.budget_new_tokens,
            soft_cap=self.soft_cap,
            finalized=self.finalized,
            forced_finalization=self.forced_finalization,
            finalization_grace_used=self.finalization_grace_used,
        )

    async def _bound_context(self, turn: int, *, force: bool = False) -> tuple[bool, Any]:
        assert self.base_messages is not None
        folded, compaction_failure, updated = await bound_context_continuation(
            turn,
            force=force,
            config=self.config,
            router=self.router,
            tier=self.tier,
            model=self.model,
            writer=self.writer,
            progress=self.progress,
            run_request_id=self.run_request_id,
            outcome=self.outcome,
            tools=self.tools,
            budget_usd=self.budget_usd,
            absolute_wall_deadline=self.absolute_wall_deadline,
            admission_deadline=self.admission_deadline,
            wall_deadline=self.wall_deadline,
            base_messages=self.base_messages,
            context_continuation=self.context_continuation,
            current_epoch_checkpoint=self.current_epoch_checkpoint,
            inherited_redacted=self.inherited_redacted,
            epoch_count=self.epoch_count,
            compaction_deferred=self.compaction_deferred,
            consecutive_compaction_deferrals=self.consecutive_compaction_deferrals,
            usage_epoch=self.usage_epoch,
            usage_fork_of=self.usage_fork_of,
            cumulative_usage=self.cumulative_usage,
            budget_new_tokens=self.budget_new_tokens,
            previous_prompt_tokens=self.previous_prompt_tokens,
            previous_usage_source=self.previous_usage_source,
            no_progress_actions=self.no_progress_actions,
            code_changed=self.code_changed,
            verified_after_change=self.verified_after_change,
            verification_failed=self.verification_failed,
            provider_compat=self.provider_compat,
            provider_boundaries=self.provider_boundaries,
            finalization_cap=self.finalization_cap,
            soft_cap=self.soft_cap,
            finalized=self.finalized,
            forced_finalization=self.forced_finalization,
            finalization_grace_used=self.finalization_grace_used,
            last_turn_checkpoint=self.last_turn_checkpoint,
            transcript=self.transcript,
            max_context_messages=MAX_CONTEXT_MESSAGES,
        )
        (
            self.base_messages,
            self.context_continuation,
            self.current_epoch_checkpoint,
            self.epoch_count,
            self.compaction_deferred,
            self.usage_epoch,
            self.cumulative_usage,
            self.budget_new_tokens,
            self.previous_prompt_tokens,
            self.previous_usage_source,
            self.consecutive_compaction_deferrals,
            self.finalized,
            self.forced_finalization,
            self.finalization_grace_used,
            self.transcript,
        ) = updated
        if folded:
            self.progress_detector.clear_read_evidence()
        return folded, compaction_failure

    def _restore_turn_budget_accounting(
        self, turn_checkpoint: dict[str, Any], standalone_resume: bool
    ) -> None:
        checkpoint_budget_window = turn_checkpoint.get("budget_window")
        if self.config.fresh_budget_window or standalone_resume:
            # A budget-suspension resume gets a fresh window: cumulative
            # usage stays reported, but this invocation restarts its
            # new-token accounting from zero.
            self.budget_new_tokens = 0
            self.previous_prompt_tokens = 0
            self.previous_usage_source = None
            if self.config.max_turns > 0 and self.config.budget_window is None:
                # Standalone resumes have no supervisor allocation id or
                # absolute ceiling, so this invocation opens its own turn window.
                self.config = replace(
                    self.config, max_turns=self.config.max_turns + turn_checkpoint["turn"]
                )
            return
        if self.config.budget_window is not None:
            if (
                checkpoint_budget_window is not None
                and checkpoint_budget_window["id"] == self.config.budget_window["id"]
            ):
                self._apply_checkpoint_budget_window(checkpoint_budget_window)
            else:
                self.budget_new_tokens = 0
                self.previous_prompt_tokens = 0
                self.previous_usage_source = None
            return
        if checkpoint_budget_window is not None:
            self._apply_checkpoint_budget_window(checkpoint_budget_window)
            return
        if turn_checkpoint.get("suspension_reason") in (
            "compaction",
            "turn_limit",
            "token_budget",
            "wall_clock",
        ):
            # Historical checkpoints do not carry active-window usage.
            self.budget_new_tokens = 0
            self.previous_prompt_tokens = 0
            self.previous_usage_source = None
            return
        restored_total = usage_total(self.cumulative_usage)
        self.budget_new_tokens = restored_total if restored_total is not None else 0
        restored_prompt = usage_prompt_tokens(self.cumulative_usage)
        self.previous_prompt_tokens = restored_prompt if restored_prompt is not None else 0

    def _apply_checkpoint_budget_window(self, checkpoint_budget_window: dict[str, Any]) -> None:
        self.budget_new_tokens = checkpoint_budget_window["new_tokens"]
        self.previous_prompt_tokens = checkpoint_budget_window["previous_prompt_tokens"]
        source = checkpoint_budget_window["usage_source"]
        self.previous_usage_source = tuple(source) if source is not None else None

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
            self.transcript = copy.deepcopy(turn_checkpoint["transcript"])
            self.cumulative_usage = dict(turn_checkpoint["usage"])
            self._restore_turn_budget_accounting(turn_checkpoint, standalone_resume)
            self.code_changed = turn_checkpoint["code_changed"]
            self.had_successful_tool_call = self.code_changed or _transcript_has_completed_work(
                self.transcript
            )
            self.progress_detector.restore(self.transcript)
            self.no_progress_actions = turn_checkpoint["no_progress_actions"]
            self.progress_detector.no_progress_actions = self.no_progress_actions
            self.outcome["no_progress_actions"] = self.no_progress_actions
            self.first_turn = turn_checkpoint["turn"] + 1
            self.last_turn_checkpoint = turn_checkpoint["turn"]
            self.turn_checkpoint_resumed = True
            append_resume_situation_events(
                self.situation_events,
                self.config,
                resume["child_results"],
                resume["child_ids"],
            )
            for child_result in resume["child_results"]:
                self.transcript.append(
                    {"role": "user", "content": child_result_lines(child_result)}
                )
            if resume["rejection_feedback"]:
                self.transcript.append({"role": "user", "content": resume["rejection_feedback"]})
            self.compaction_deferred = turn_checkpoint["compaction_deferred"]
            self.consecutive_compaction_deferrals = turn_checkpoint[
                "consecutive_compaction_deferrals"
            ]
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
            self.inherited_redacted = resume_checkpoint.cache_key.redacted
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
                bind_router_checkpoint_lineage(
                    self.router, resume_checkpoint, self.config.task_id
                )
        except ContextForkError as exc:
            return self._result("failed", f"context_resume_failed: {exc}", 0)

        self.current_epoch_checkpoint = resume_checkpoint
        self.base_messages = tuple(copy.deepcopy(resume_checkpoint.full_messages))
        self.context_continuation = [
            {"role": "user", "content": child_result_lines(child_result)}
            for child_result in resume["child_results"]
        ]
        if resume["child_results_truncated"]:
            self.context_continuation.append(
                {
                    "role": "user",
                    "content": "[note: some child results were truncated and omitted]",
                }
            )
        if resume["rejection_feedback"]:
            self.context_continuation.append(
                {"role": "user", "content": resume["rejection_feedback"]}
            )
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
        self.no_progress_actions = resume_checkpoint.no_progress_actions
        self.outcome["no_progress_actions"] = self.no_progress_actions
        self.progress_detector.restore(resume_checkpoint.full_messages)
        self.progress_detector.no_progress_actions = self.no_progress_actions
        self._restore_epoch_budget_accounting(resume_checkpoint, standalone_resume)
        self.first_turn = resume_checkpoint.turn + 1
        self.epoch_count = resume_checkpoint.epoch
        self.usage_epoch = resume_checkpoint.epoch
        self.transcript = sync_context_transcript(
            self.base_messages, self.context_continuation, self.transcript
        )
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
        self.budget_new_tokens = 0 if fresh_resume else resume_checkpoint.budget_new_tokens
        self.previous_prompt_tokens = (
            0 if fresh_resume else resume_checkpoint.previous_prompt_tokens
        )
        resume_provider = resume_checkpoint.cache_key.provider
        if fresh_resume or resume_checkpoint.cache_key.redacted:
            # Do not charge this semantic continuation against the prior
            # provider-prefix baseline; exact cache reuse is unavailable.
            self.previous_prompt_tokens = 0
            self.previous_usage_source = None
        else:
            self.previous_usage_source = (
                (resume_provider, resume_checkpoint.cache_key.model)
                if isinstance(resume_provider, str) and resume_provider
                else None
            )
        self.cumulative_usage = dict(resume_checkpoint.cumulative_usage)
        # The worker invocation's RPC deadlines are fresh. Checkpoint timing is
        # historical evidence and never replaces these supervisor deadlines.
        if fresh_resume and self.config.budget_window is None and self.config.max_turns > 0:
            self.config = replace(
                self.config, max_turns=self.config.max_turns + resume_checkpoint.turn
            )

    def _check_initial_turn_limit(self, resume: dict[str, Any] | None) -> dict[str, Any] | None:
        if not (self.config.max_turns > 0 and self.first_turn > self.config.max_turns):
            return None
        checkpoint_budget_window = (
            self.turn_checkpoint.get("budget_window")
            if self.turn_checkpoint is not None
            else None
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
                self.last_turn_checkpoint or self.first_turn - 1,
            )
        assert self.last_turn_checkpoint is not None
        assert resume is not None
        if self.stop.is_set():
            return self._result("cancelled", None, self.last_turn_checkpoint)
        if time.monotonic() >= self.hard_deadline:
            return self._result(
                "failed",
                phase_failure("wall hard deadline exceeded", final_synthesis=False),
                self.last_turn_checkpoint,
            )
        require_generation(self.worktree, self.config.generation)
        self.progress.turn = self.last_turn_checkpoint
        return {
            **self._result(TaskStatus.SUSPENDED.value, None, self.last_turn_checkpoint),
            "suspension_reason": "turn_limit",
            "checkpoint_ref": resume["checkpoint_ref"],
            "epoch": self.last_turn_checkpoint,
        }

    async def _emit_context_fork_skipped(self, reason: str) -> None:
        if self.writer is not None:
            await send(
                self.writer,
                {
                    "type": "context_fork_skipped",
                    "request_id": self.run_request_id,
                    "task_id": self.config.task_id,
                    "generation": self.config.generation,
                    "reason": reason,
                },
            )

    async def _apply_context_fork(self) -> dict[str, Any] | None:
        required_context_mode = self.config.required_context_mode
        if self.config.context_fork is None or required_context_mode not in {None, "trunk"}:
            return None
        fork_messages, fork_skip = resolve_fork_prefix(self.config, self.tools, self.model)
        if required_context_mode == "trunk" and fork_skip is not None:
            return self._result(
                "failed", f"required context_mode=trunk unavailable: {fork_skip}", 0
            )
        if fork_messages is not None:
            try:
                fork_checkpoint = load_epoch_checkpoint(
                    self.config, self.config.context_fork["checkpoint_ref"], expect_task_id=False
                )
                bind_router_checkpoint_lineage(self.router, fork_checkpoint, self.config.task_id)
            except ContextForkError as exc:
                fork_skip = str(exc)
            else:
                self.current_epoch_checkpoint = fork_checkpoint
                self.base_messages = tuple(copy.deepcopy(fork_checkpoint.full_messages))
                self.context_continuation = [copy.deepcopy(fork_messages[-1])]
                self.epoch_count = fork_checkpoint.epoch
                self.usage_epoch = fork_checkpoint.epoch
                self.usage_fork_of = fork_checkpoint.checkpoint_ref
                self.transcript = sync_context_transcript(
                    self.base_messages, self.context_continuation, self.transcript
                )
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
            self.base_messages is not None
            or self.config.summary_trunk_ref is None
            or required_context_mode == "fresh"
        ):
            return None
        try:
            semantic_checkpoint = load_epoch_checkpoint(
                self.config, self.config.summary_trunk_ref, expect_task_id=False
            )
            # Semantic summaries are provider-neutral context.  The loader
            # returns the persisted checkpoint, so a fitted (non-exact)
            # checkpoint can still contribute its summary entries.  Exact
            # cache-compatible forks remain rejected above.
            summaries = semantic_summary_messages(semantic_checkpoint.full_messages)
            semantic_prompt = build_agent_prompt(
                self.config.task,
                self.tools,
                summaries,
                self.model_identity,
                parent_envelope=self.config.parent_envelope,
                prompt_policy=self.config.prompt_policy,
            )
            semantic_trunk, semantic_tail = partition_summary_trunk(semantic_prompt["messages"])
            self.base_messages = tuple(copy.deepcopy(semantic_trunk))
            self.context_continuation = copy.deepcopy(semantic_tail)
            self.epoch_count = semantic_checkpoint.epoch
            self.usage_epoch = semantic_checkpoint.epoch
            self.usage_fork_of = self.config.summary_trunk_ref
            self.transcript = sync_context_transcript(
                self.base_messages, self.context_continuation, self.transcript
            )
        except (ContextForkError, SummaryTrunkError) as exc:
            if required_context_mode == "semantic":
                return self._result(
                    "failed", f"required context_mode=semantic unavailable: {exc}", 0
                )
            await self._emit_context_fork_skipped(f"semantic summary reuse failed: {exc}")
        return None

    async def _initialize_context(self) -> dict[str, Any] | None:
        resume = self.config.resume
        standalone_resume = self.config.budget_window is None and resume is not None
        try:
            resume_kind = (
                resume_checkpoint_kind(resume["checkpoint_ref"]) if resume is not None else None
            )
        except ContextForkError as exc:
            return self._result("failed", f"context_resume_failed: {exc}", 0)
        if resume is not None and resume_kind == "turn":
            early = self._restore_from_turn_checkpoint(resume, standalone_resume)
            if early is not None:
                return early
        elif resume is not None:
            early = self._restore_from_epoch_checkpoint(resume, standalone_resume)
            if early is not None:
                return early

        early = self._check_initial_turn_limit(resume)
        if early is not None:
            return early

        required_context_mode = self.config.required_context_mode
        # A resumed task has already loaded its own checkpoint.  The supervisor
        # removes the admission-only fork descriptor before restarting it, so the
        # one-shot required mode must not reject that valid continuation.
        if resume is None:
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
            early = await self._apply_semantic_summary_trunk()
            if early is not None:
                return early

        # The main agent starts in trunk mode too. The stable head is frozen once;
        # later summaries extend it and the raw working tail remains separate.
        if (
            self.base_messages is None
            and not self.turn_checkpoint_resumed
            and self.config.context_reuse
            and self.config.checkpoint_root is not None
        ):
            initial_prompt = build_agent_prompt(
                self.config.task,
                self.tools,
                [],
                self.model_identity,
                parent_envelope=self.config.parent_envelope,
                prompt_policy=self.config.prompt_policy,
            )
            initial_trunk, initial_tail = partition_summary_trunk(initial_prompt["messages"])
            self.base_messages = tuple(copy.deepcopy(initial_trunk))
            self.context_continuation = copy.deepcopy(initial_tail)
            self.transcript = sync_context_transcript(
                self.base_messages, self.context_continuation, self.transcript
            )

        # A deferred turn checkpoint owns the whole raw range. Restore it before
        # the first call, rather than truncating it through the legacy prompt path.
        await self._restore_turn_context()
        if self.turn_checkpoint_resumed and self.compaction_deferred:
            # Turn checkpoints do not carry an exact cache descriptor. Never
            # relabel their persisted text as an exact fork.
            self.inherited_redacted = True
        return None

    async def _check_turn_entry_budgets(self, turn: int) -> dict[str, Any] | None:
        if self.stop.is_set():
            return self._result("cancelled", None, turn - 1)
        if self.config.max_tokens > 0 and self.budget_new_tokens >= self.config.max_tokens:
            return await self._pause_or_fail_budget(
                "token_budget",
                completed_turn=self.last_turn_checkpoint or turn - 1,
                fallback_turn=turn - 1,
                fallback_message="token budget exhausted without a resumable checkpoint",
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
                completed_turn=self.last_turn_checkpoint or turn - 1,
                fallback_turn=turn - 1,
                fallback_message=phase_failure(
                    "wall admission deadline exceeded", final_synthesis=self.final_synthesis_call
                ),
            )
        require_generation(self.worktree, self.config.generation)
        return None

    async def _prepare_turn_context(self, turn: int) -> dict[str, Any] | None:
        if self.base_messages is None:
            bounded_transcript = summarize_transcript(
                self.transcript, self.config.max_transcript_chars
            )
            if bounded_transcript != self.transcript:
                self.progress_detector.clear_read_evidence()
            self.transcript = bounded_transcript
            return None
        if self.finalized:
            self.context_continuation, self.transcript = drop_finalization_directive(
                self.context_continuation, self.transcript, self.base_messages
            )
        # The tuple is immutable and every message is deep-copied at the prompt
        # boundary. No later turn can rewrite the epoch prefix in place.
        if self.config.context_reuse:
            _folded, compaction_failure = await self._bound_context(turn)
            if isinstance(compaction_failure, CompactionPause):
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
            if isinstance(compaction_failure, WallPause):
                return await self._pause_or_fail_budget(
                    "wall_clock",
                    completed_turn=self.last_turn_checkpoint or turn - 1,
                    fallback_turn=turn - 1,
                    fallback_message=(
                        "wall admission deadline exceeded without a resumable checkpoint"
                    ),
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
        if self.config.max_tokens > 0 and self.budget_new_tokens >= self.config.max_tokens:
            return await self._pause_or_fail_budget(
                "token_budget",
                completed_turn=self.last_turn_checkpoint or turn - 1,
                fallback_turn=turn - 1,
                fallback_message="token budget exhausted without a resumable checkpoint",
            )
        if self.finalized and not any(
            message.get("content") == FINAL_SYNTHESIS_DIRECTIVE
            for message in self.context_continuation
        ):
            self.context_continuation, self.transcript = append_context_message(
                final_synthesis_message(),
                self.base_messages,
                self.context_continuation,
                self.transcript,
                self.config,
            )
        return None

    def _build_turn_prompt(
        self, turn: int
    ) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
        self._arm_finalization(turn, turn_limit=False)
        if self.base_messages is None:
            prompt = build_agent_prompt(
                self.config.task,
                self.tools,
                self.transcript,
                self.model_identity,
                parent_envelope=self.config.parent_envelope,
                prompt_policy=self.config.prompt_policy,
            )
        else:
            prompt = fork_prompt(self.base_messages, self.context_continuation, self.tools)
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
            epoch_count=self.epoch_count,
            current_epoch_checkpoint=self.current_epoch_checkpoint,
            base_messages=self.base_messages,
            context_continuation=self.context_continuation,
            wall_deadline=self.wall_deadline,
        )
        situation_frame = situation_message(situation_state)["content"]
        situation_provenance = situation_frame_provenance(situation_state, situation_frame)
        state_message = context_state_message(
            code_changed=self.code_changed,
            verified_after_change=self.verified_after_change,
            verification_failed=self.verification_failed,
            no_progress_actions=self.no_progress_actions,
            budget_new_tokens=self.budget_new_tokens,
            previous_prompt_tokens=self.previous_prompt_tokens,
            turn=turn,
            context_epoch=self.epoch_count,
            max_tokens=self.config.max_tokens,
            situation_frame=situation_frame,
        )
        prompt["messages"].append(state_message)
        # Keep everything already sent until the raw range is folded.
        # Removing the old frame breaks Codex growing-prefix caching even
        # when the messages preceding that frame remain byte-identical.
        self.context_continuation, self.transcript = append_context_message(
            state_message,
            self.base_messages,
            self.context_continuation,
            self.transcript,
            self.config,
        )
        self.final_synthesis_call = self.finalized
        # Keep the object handed to the router immutable for checkpointing.
        # A provider adapter is allowed to normalize its local request, but
        # the epoch must describe the exact object Cambium submitted.
        return prompt, copy.deepcopy(prompt), situation_provenance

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
        )
        if not failure_events:
            failure_events = [
                failure_usage_event(
                    exc,
                    turn=turn,
                    model=self.model,
                    router=self.router,
                    prompt=sent_prompt,
                    call_kind="agent",
                    situation_provenance=situation_provenance,
                )
            ]
        budget_failure = (
            self.soft_cap is not None
            and self.final_synthesis_call
            and self.budget_new_tokens >= self.soft_cap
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
                    epoch=self.usage_epoch,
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
        if wall_failure:
            return self._result(
                "failed",
                phase_failure(failure_reason, final_synthesis=self.final_synthesis_call),
                turn - 1,
            )
        if time.monotonic() >= self.admission_deadline:
            return await self._pause_or_fail_budget(
                "wall_clock",
                completed_turn=self.last_turn_checkpoint or turn - 1,
                fallback_turn=turn - 1,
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
                "wall_clock",
                completed_turn=self.last_turn_checkpoint or turn - 1,
                fallback_turn=turn - 1,
                fallback_message=(
                    "wall admission deadline exceeded without a resumable checkpoint"
                ),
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
        post_call_messages: list[dict[str, Any]],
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
            if self.base_messages is None:
                self.transcript.append(correction)
                post_call_messages.append(copy.deepcopy(correction))
            else:
                self.context_continuation.append(correction)
                self.transcript = sync_context_transcript(
                    self.base_messages, self.context_continuation, self.transcript
                )
        if invalid_usage_fields(result.usage):
            return self._result(
                "failed",
                phase_failure(
                    "provider usage contains invalid token counts",
                    final_synthesis=self.final_synthesis_call,
                ),
                turn - 1,
            )
        if usage_total(result.usage) is None:
            return self._result(
                "failed",
                phase_failure(
                    "provider usage missing usable token counts",
                    final_synthesis=self.final_synthesis_call,
                ),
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
                    epoch=self.usage_epoch,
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
                epoch=self.usage_epoch,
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
        self.cumulative_usage = accumulate_usage(self.cumulative_usage, result.usage)
        usage_source = (result.provider, result.model)
        if self.previous_usage_source != usage_source:
            self.previous_prompt_tokens = 0
        usage_charge, self.previous_prompt_tokens = usage_budget_charge(
            result.usage, self.previous_prompt_tokens
        )
        self.previous_usage_source = usage_source
        self.budget_new_tokens += usage_charge

    def _provider_supports_native_tools(self, result: Any) -> bool:
        checker = getattr(self.router, "supports_native_tools", None)
        provider = getattr(result, "provider", None)
        return callable(checker) and isinstance(provider, str) and bool(checker(provider))

    def _can_accept_prose_finish(self) -> bool:
        if self.verification_failed or not self.last_tool_batch_ok:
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
        if self._provider_supports_native_tools(result):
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
            self.context_continuation, self.transcript = append_context_message(
                invalid_message,
                self.base_messages,
                self.context_continuation,
                self.transcript,
                self.config,
            )
        await self._restore_turn_context()
        self._arm_finalization(turn)
        self.consecutive_invalid_actions += 1
        _observe_progress(self.progress_detector, response_content)
        self.no_progress_actions = self.progress_detector.no_progress_actions
        self.outcome["no_progress_actions"] = self.no_progress_actions
        if self.writer is not None:
            # Preserve the failed response and repair feedback too, not
            # only the last valid tool call. This is existing history,
            # not a new trace store or another model request.
            await self._persist_turn_checkpoint(turn)
            self.last_turn_checkpoint = turn
            await send(
                self.writer,
                {
                    "type": "invalid_action",
                    "task_id": self.config.task_id,
                    "generation": self.config.generation,
                    "turn": turn,
                    "error": cap_utf8(str(exc), MAX_ENVELOPE_FIELD_CHARS),
                    "consecutive_invalid_actions": self.consecutive_invalid_actions,
                },
            )
        if self.consecutive_invalid_actions >= MAX_CONSECUTIVE_INVALID_ACTIONS:
            return self._result(
                "failed",
                f"agent emitted {self.consecutive_invalid_actions} consecutive invalid actions",
                turn,
            )
        if self.config.max_tokens > 0 and self.budget_new_tokens >= self.config.max_tokens:
            return await self._pause_or_fail_budget(
                "token_budget",
                completed_turn=turn,
                fallback_turn=turn,
                fallback_message="token budget exhausted without a resumable checkpoint",
            )
        return None

    async def _handle_finish_action(
        self,
        turn: int,
        result: Any,
        action: dict[str, Any],
        action_message: dict[str, Any],
        sent_prompt: dict[str, Any],
        post_call_messages: list[dict[str, Any]],
    ) -> dict[str, Any]:
        if self.base_messages is None:
            self.transcript.append(action_message)
        else:
            self.context_continuation.append(action_message)
            self.transcript = sync_context_transcript(
                self.base_messages, self.context_continuation, self.transcript
            )
        await self._restore_turn_context()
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
                if self.forced_finalization and not self.code_changed
                else "finish declared objective_met=false"
            )
            return self._result("failed", reason, turn, outcome=incomplete)
        # Tool exit status is evidence, not a proof of task correctness.
        # Keep it in the transcript; do not require a ritual shell call.
        if self.finalized:
            self.context_continuation, self.transcript = drop_finalization_directive(
                self.context_continuation, self.transcript, self.base_messages
            )
        # Finishing saves an exact checkpoint, not another paid summary.
        # The next consumer folds only if its working set needs it.
        terminal_provider = result.provider
        if self.config.context_reuse:
            await self._persist_terminal_epoch_checkpoint(
                turn, result, action_message, sent_prompt, post_call_messages
            )
        return {
            **self.outcome,
            "status": "succeeded",
            "summary": summary_text,
            "response": response_text,
            "terminal_action": terminal_action_record(action),
            "turn": turn,
            "usage": self.cumulative_usage,
            "provider": terminal_provider,
            "latency_s": max(0.0, float(result.latency_s)),
            "transcript": self.transcript,
            "compaction_deferred": self.compaction_deferred,
            "consecutive_compaction_deferrals": self.consecutive_compaction_deferrals,
        }

    async def _persist_terminal_epoch_checkpoint(
        self,
        turn: int,
        result: Any,
        action_message: dict[str, Any],
        sent_prompt: dict[str, Any],
        post_call_messages: list[dict[str, Any]],
    ) -> None:
        if self.base_messages is not None:
            terminal_messages = copy.deepcopy(list(self.base_messages))
            terminal_suffix = copy.deepcopy(self.context_continuation)
        else:
            terminal_messages = strip_finalization_directive(
                copy.deepcopy(sent_prompt["messages"])
            )
            terminal_suffix = [
                *copy.deepcopy(post_call_messages),
                copy.deepcopy(action_message),
            ]
        self.epoch_count += 1
        terminal_epoch = {
            "turn": turn,
            "epoch": self.epoch_count,
            "provider_messages": terminal_messages,
            "continuation_suffix": terminal_suffix,
            "provider": result.provider,
            "model": result.model,
            "cache_identity": router_cache_identity(self.router),
            "tools_sha256": sha256_hex(json.dumps(self.tools, sort_keys=True).encode("utf-8")),
            "provider_compat": self.provider_compat,
            "provider_boundary": self.provider_boundaries.get(result.provider),
            "inherited_redacted": self.inherited_redacted,
            "code_changed": self.code_changed,
            "verified_after_change": self.verified_after_change,
            "verification_failed": self.verification_failed,
            "no_progress_actions": self.no_progress_actions,
            "budget_new_tokens": self.budget_new_tokens,
            "previous_prompt_tokens": self.previous_prompt_tokens,
            "cumulative_usage": self.cumulative_usage,
            "wall_deadline": self.absolute_wall_deadline,
        }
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

    def _check_tool_denials(self, tool_calls: list[dict[str, Any]]) -> list[str | None]:
        denials: list[str | None] = []
        for tool_call in tool_calls:
            name = tool_call["name"]
            arguments = tool_call["arguments"]
            denial = permission_denied(name, arguments, self.config)
            if denial is None and name == "run_shell" and not self.config.shell_permission:
                denial = "permission_denied:shell"
            denials.append(denial)
        return denials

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
        if self.base_messages is None:
            self.transcript.extend(batch_messages)
        else:
            self.context_continuation.extend(copy.deepcopy(batch_messages))
            self.transcript = sync_context_transcript(
                self.base_messages, self.context_continuation, self.transcript
            )
        if any(not is_evidence_read_call(call) for call in tool_calls):
            _observe_progress(
                self.progress_detector,
                action=action,
                tool_results=[
                    (call, False, denial or "not executed: batch contained a denied action")
                    for call, denial in zip(tool_calls, denials, strict=True)
                ],
            )
            self.no_progress_actions = self.progress_detector.no_progress_actions
            self.outcome["no_progress_actions"] = self.no_progress_actions
        await self._restore_turn_context()
        self._arm_finalization(turn)
        if self.writer is not None and time.monotonic() < self.wall_deadline:
            await self._persist_turn_checkpoint(turn)
            self.last_turn_checkpoint = turn
        early = await self._check_post_batch_budgets(
            turn,
            batch_cancelled=False,
            batch_deadline_exceeded=time.monotonic() >= self.wall_deadline,
        )
        if early is not None:
            return early
        self.progress.tool = None
        return None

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
    ) -> tuple[list[tuple[str, dict[str, Any], ToolResult]], dict[str, Any] | None, bool, bool]:
        batch_results: list[tuple[str, dict[str, Any], ToolResult]] = []
        successful_delegate: dict[str, Any] | None = None
        for tool_call in tool_calls:
            if self.stop.is_set():
                self.progress.tool = None
                return batch_results, successful_delegate, True, False
            if time.monotonic() >= self.wall_deadline:
                self.progress.tool = None
                return batch_results, successful_delegate, False, True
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
                successful_delegate = arguments
                if self.writer is not None:
                    await emit_delegated_child(
                        self.writer, self.config, arguments, request_id=self.run_request_id
                    )
            self._update_verification_flags(name, tool_result.ok)
            batch_results.append((name, arguments, tool_result))
        return batch_results, successful_delegate, False, False

    def _update_verification_flags(self, name: str, ok: bool) -> None:
        if ok:
            if name in ("write_file", "edit_file"):
                self.code_changed = True
                self.verified_after_change = False
                self.verification_failed = False
            elif name == "run_shell":
                self.verified_after_change = True
                self.verification_failed = False
        elif name == "run_shell":
            self.verification_failed = True
            self.verified_after_change = False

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
    ) -> tuple[list[tuple[str, dict[str, Any], ToolResult]], dict[str, Any] | None, bool, bool]:
        if time.monotonic() >= self.wall_deadline:
            return [], None, False, True
        parallel_shell_batch = len(tool_calls) > 1 and all(
            is_parallel_shell_call(tool_call) for tool_call in tool_calls
        )
        if parallel_shell_batch:
            results = await self._execute_parallel_shell_batch(turn, tool_calls)
            return results, None, False, False
        if not all(tool_call["name"] in CONCURRENT_TOOL_NAMES for tool_call in tool_calls):
            return await self._execute_sequential_tool_batch(turn, tool_calls)
        results = await self._execute_concurrent_tool_batch(tool_calls)
        return results, None, False, False

    def _record_batch_observations(
        self,
        turn: int,
        action: dict[str, Any],
        action_message: dict[str, Any],
        tool_calls: list[dict[str, Any]],
        batch_results: list[tuple[str, dict[str, Any], ToolResult]],
        post_call_messages: list[dict[str, Any]],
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
        if batch_cancelled:
            batch_messages.extend(
                {"role": "user", "content": "not executed: batch cancelled"}
                for _tool_call in tool_calls[len(batch_results) :]
            )
        elif batch_deadline_exceeded:
            batch_messages.extend(
                {
                    "role": "user",
                    "content": "not executed: task hard wall deadline exceeded",
                }
                for _tool_call in tool_calls[len(batch_results) :]
            )
        self.continuation_suffix = [
            *copy.deepcopy(post_call_messages),
            *copy.deepcopy(batch_messages),
        ]
        if self.base_messages is None:
            self.transcript.extend(batch_messages)
        else:
            self.context_continuation.extend(copy.deepcopy(batch_messages))
            self.transcript = sync_context_transcript(
                self.base_messages, self.context_continuation, self.transcript
            )
        _observe_progress(
            self.progress_detector, action=action, tool_results=progress_tool_results
        )
        self.no_progress_actions = self.progress_detector.no_progress_actions
        self.outcome["no_progress_actions"] = self.no_progress_actions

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
        if self.config.max_tokens > 0 and self.budget_new_tokens >= self.config.max_tokens:
            return await self._pause_or_fail_budget(
                "token_budget",
                completed_turn=turn,
                fallback_turn=turn,
                fallback_message="token budget exhausted without a resumable checkpoint",
            )
        if time.monotonic() >= self.admission_deadline:
            return await self._pause_or_fail_budget(
                "wall_clock",
                completed_turn=turn,
                fallback_turn=turn,
                fallback_message=(
                    "wall admission deadline exceeded without a resumable checkpoint"
                ),
            )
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
        pre_fold_checkpoint = self.current_epoch_checkpoint
        folded, compaction_failure = await self._bound_context(turn, force=True)
        if self.config.max_tokens > 0 and self.budget_new_tokens >= self.config.max_tokens:
            return None, await self._pause_or_fail_budget(
                "token_budget",
                completed_turn=turn,
                fallback_turn=turn,
                fallback_message="token budget exhausted without a resumable checkpoint",
            )
        if isinstance(compaction_failure, WallPause):
            return None, await self._pause_or_fail_budget(
                "wall_clock",
                completed_turn=turn,
                fallback_turn=turn,
                fallback_message=(
                    "wall admission deadline exceeded without a resumable checkpoint"
                ),
            )
        if compaction_failure is not None:
            return None, self._result("failed", f"compaction_failed: {compaction_failure}", turn)
        batch_checkpoint = self.current_epoch_checkpoint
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

    async def _suspend_for_delegate(
        self,
        turn: int,
        result: Any,
        sent_prompt: dict[str, Any],
        batch_results: list[tuple[str, dict[str, Any], ToolResult]],
    ) -> dict[str, Any] | None:
        batch_checkpoint: ContextCheckpoint | None = None
        batch_checkpoint_was_emitted = False
        needs_semantic_fold = (
            self.base_messages is not None
            and self.config.checkpoint_root is not None
            and any(
                name == "delegate"
                and value.ok
                and args["spec"]["context_mode"] == "semantic"
                for name, args, value in batch_results
            )
        )
        if needs_semantic_fold:
            batch_checkpoint, fold_outcome = await self._fold_for_semantic_delegate(turn)
            if fold_outcome is not None:
                return fold_outcome
            batch_checkpoint_was_emitted = True
        if batch_checkpoint is None:
            self.epoch_count += 1
            if self.base_messages is None:
                self.continuation_suffix = [
                    *self.continuation_suffix,
                    context_state_message(
                        code_changed=self.code_changed,
                        verified_after_change=self.verified_after_change,
                        verification_failed=self.verification_failed,
                        no_progress_actions=self.no_progress_actions,
                        budget_new_tokens=self.budget_new_tokens,
                        previous_prompt_tokens=self.previous_prompt_tokens,
                        turn=turn,
                        context_epoch=self.epoch_count,
                        max_tokens=self.config.max_tokens,
                    ),
                ]
            batch_checkpoint = await asyncio.to_thread(
                write_epoch_checkpoint,
                self.config,
                turn=turn,
                epoch=self.epoch_count,
                provider_messages=copy.deepcopy(
                    list(self.base_messages)
                    if self.base_messages is not None
                    else sent_prompt["messages"]
                ),
                continuation_suffix=copy.deepcopy(
                    self.context_continuation
                    if self.base_messages is not None
                    else self.continuation_suffix
                ),
                provider=result.provider,
                model=result.model,
                tools_sha256=sha256_hex(
                    json.dumps(self.tools, sort_keys=True).encode("utf-8")
                ),
                cache_identity=router_cache_identity(self.router),
                provider_compat=self.provider_compat,
                provider_boundary=self.provider_boundaries.get(result.provider),
                inherited_redacted=self.inherited_redacted,
                code_changed=self.code_changed,
                verified_after_change=self.verified_after_change,
                verification_failed=self.verification_failed,
                no_progress_actions=self.no_progress_actions,
                budget_new_tokens=self.budget_new_tokens,
                previous_prompt_tokens=self.previous_prompt_tokens,
                cumulative_usage=self.cumulative_usage,
                wall_deadline=self.absolute_wall_deadline,
            )
        if batch_checkpoint is None:
            return None
        # The checkpoint event records whether persistence had to fit the
        # content; exact fork/cache paths keep rejecting that flag independently.
        if self.writer is not None and not batch_checkpoint_was_emitted:
            await emit_context_checkpoint(
                self.writer, self.config, batch_checkpoint, request_id=self.run_request_id
            )
        return {
            **self.outcome,
            "status": TaskStatus.SUSPENDED.value,
            "turn": turn,
            "usage": self.cumulative_usage,
            "provider": batch_checkpoint.cache_key.provider or result.provider,
            "latency_s": max(0.0, float(result.latency_s)),
            "transcript": self.transcript,
            "epoch": batch_checkpoint.epoch,
            "checkpoint_ref": batch_checkpoint.checkpoint_ref,
            "compaction_deferred": self.compaction_deferred,
            "consecutive_compaction_deferrals": self.consecutive_compaction_deferrals,
        }

    async def _handle_tool_calls(
        self,
        turn: int,
        result: Any,
        action: dict[str, Any],
        action_message: dict[str, Any],
        tool_calls: list[dict[str, Any]],
        sent_prompt: dict[str, Any],
        post_call_messages: list[dict[str, Any]],
    ) -> dict[str, Any] | None:
        denials = self._check_tool_denials(tool_calls)
        if any(denial is not None for denial in denials):
            return await self._handle_denied_tool_batch(
                turn, action, action_message, tool_calls, denials
            )
        if self.stop.is_set():
            return self._result("cancelled", None, turn - 1)
        (
            batch_results,
            successful_delegate,
            batch_cancelled,
            batch_deadline_exceeded,
        ) = await self._dispatch_tool_batch(turn, tool_calls)
        batch_deadline_exceeded = batch_deadline_exceeded or any(
            "hard wall deadline" in (tool_result.error or "")
            for _, _, tool_result in batch_results
        )
        self._record_batch_observations(
            turn,
            action,
            action_message,
            tool_calls,
            batch_results,
            post_call_messages,
            batch_cancelled=batch_cancelled,
            batch_deadline_exceeded=batch_deadline_exceeded,
        )
        await self._restore_turn_context()
        if self.progress_detector.repeated_evidence:
            repeat_directive = (
                REPEATED_EVIDENCE_FINALIZATION_DIRECTIVE
                if finalization_due(
                    turn, self.finalized, self.budget_new_tokens, self.soft_cap, self.config
                )
                else REPEATED_EVIDENCE_DIRECTIVE
            )
            self.context_continuation, self.transcript = append_context_message(
                {"role": "user", "content": repeat_directive},
                self.base_messages,
                self.context_continuation,
                self.transcript,
                self.config,
            )
            self.progress_detector.mark_repeat_warning_sent()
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
        if self.config.context_reuse and successful_delegate is not None and not self.finalized:
            return await self._suspend_for_delegate(turn, result, sent_prompt, batch_results)
        return None

    async def _run_single_turn(self, turn: int) -> dict[str, Any] | None:
        self.progress.turn = turn
        self.progress.status = "working"
        self.final_synthesis_call = self.finalized
        # Messages learned only after the provider response (notably the
        # serving-provider fallback correction) are absent from ``sent_prompt``.
        # Preserve them in any checkpoint created from that prompt so exact
        # children/resume never inherit stale routing context after a
        # turn-checkpoint restart.
        post_call_messages: list[dict[str, Any]] = []
        for check in (self._check_turn_entry_budgets, self._prepare_turn_context):
            early = await check(turn)
            if early is not None:
                return early
        prompt, sent_prompt, situation_provenance = self._build_turn_prompt(turn)
        result, provider_errors, early = await self._invoke_provider(
            turn, prompt, sent_prompt, situation_provenance
        )
        if early is not None:
            return early
        early = await self._record_provider_response(
            turn, result, provider_errors, sent_prompt, situation_provenance, post_call_messages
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
            _observe_progress(self.progress_detector, action=action)
            self.no_progress_actions = self.progress_detector.no_progress_actions
            self.outcome["no_progress_actions"] = self.no_progress_actions
        if action["type"] == "finish":
            return await self._handle_finish_action(
                turn, result, action, action_message, sent_prompt, post_call_messages
            )
        if tool_calls:
            return await self._handle_tool_calls(
                turn, result, action, action_message, tool_calls, sent_prompt, post_call_messages
            )
        return None

    async def _finish_turn_limit_exhausted(self, last_turn: int) -> dict[str, Any]:
        if self.writer is not None and self.config.checkpoint_root is not None:
            await self._persist_turn_checkpoint(
                last_turn,
                commits=self.outcome.get("commits_so_far", []),
                suspension_reason="turn_limit",
            )
            return {
                **self.outcome,
                "status": TaskStatus.SUSPENDED.value,
                "failure_reason": None,
                "suspension_reason": "turn_limit",
                "checkpoint_ref": f"{safe_task_id(self.config.task_id)}/turn-{last_turn:03d}.json",
                "epoch": last_turn,
                "turn": last_turn,
                "usage": self.cumulative_usage,
                "transcript": self.transcript,
            }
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
        summary=loop_outcome.get("summary", "")[:MAX_SUMMARY_CHARS],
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
    if stop.is_set() and outcome.get("status") in {
        TaskStatus.SUCCEEDED.value,
        TaskStatus.SUSPENDED.value,
    }:
        outcome["status"] = TaskStatus.CANCELLED.value
        outcome["failure_reason"] = "task cancelled before terminal result"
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
    session_root = Path(run["scratch_repo"]).resolve().parent
    if not worktree.is_relative_to(session_root):
        return _loop_failure_outcome(
            {
                "status": "failed",
                "failure_reason": (
                    f"worktree_path {worktree} outside session scratch root {session_root}"
                ),
                "requires_commit": config.requires_commit,
            }
        )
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
    if (
        loop_status == "suspended"
        and loop_outcome.get("suspension_reason")
        in {"compaction", "turn_limit", "token_budget", "wall_clock"}
    ):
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
