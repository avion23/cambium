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
import hashlib
import inspect
import json
import logging
import os
import secrets
import stat
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass, replace
from itertools import count
from pathlib import Path
from typing import Any, cast

from cambium.auth import scrub_environment
from cambium.branch_state import BranchState, Usage, inspect_state
from cambium.checkpoints import (
    CHECKPOINT_EPOCH_SCHEMA,
    CHECKPOINT_SCHEMA,
    MAX_CONTEXT_MESSAGES,
    MAX_ENVELOPE_ITEMS,
    MAX_OBSERVATION_BYTES,
    MAX_RESPONSE_CHUNKS,
    MAX_RESPONSE_TOTAL_BYTES,
    ContextCheckpoint,
    ContextForkError,
    atomic_json_write,
    budget_window_descriptor,
    cap_utf8,
    create_epoch_checkpoint,
    fit_checkpoint_messages,
    load_epoch_checkpoint,
    load_turn_checkpoint,
    messages_sha256,
    provider_boundary,
    provider_boundary_supports_cache_identity,
    safe_task_id,
    sha256_hex,
    split_response_chunks,
    workspace_hash,
    write_epoch_checkpoint,
)
from cambium.checkpoints import (
    MAX_RESPONSE_CHUNK_BYTES as MAX_RESPONSE_CHUNK_BYTES,
)
from cambium.checkpoints import (
    MAX_RESPONSE_DURABLE_CHUNKS as MAX_RESPONSE_DURABLE_CHUNKS,
)
from cambium.checkpoints import (
    MAX_RESPONSE_DURABLE_TOTAL_BYTES as MAX_RESPONSE_DURABLE_TOTAL_BYTES,
)
from cambium.diffundo import (
    AllProvidersFailed,
    CallResult,
    Diffundo,
    ProviderError,
    ProviderOutcome,
    ProviderTier,
)
from cambium.fencing import is_cache_artifact_path
from cambium.ipc import (
    MAX_LINE_BYTES,
    MessageTooLong,
    make_request_id,
    read_message,
    write_message,
)
from cambium.lint_diag import LintDiag
from cambium.prompts import FINISH_ACTION_EXAMPLE
from cambium.provider_config import load_providers
from cambium.situation import (
    SECTION_ORDER,
    SITUATION_PROJECTION_VERSION,
    SituationFrameLimits,
    render_situation_frame,
)
from cambium.summary_trunk import (
    InvalidVerbatimEvidence,
    SummaryEntry,
    SummaryTrunkError,
    append_summary_entry,
    build_summary_request,
    entry_mapping,
    parse_summary_response,
    partition_summary_trunk,
    rollover_summary_trunk,
    semantic_summary_messages,
    summary_contract_reason,
    summary_entries,
    summary_trunk_tokens,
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
    EFFECTFUL_TOOL_NAMES,
    FINAL_SYNTHESIS_DIRECTIVE,
    FINAL_SYNTHESIS_HEADROOM_RATIO,
    FINAL_SYNTHESIS_MIN_HEADROOM_TOKENS,
    SOFT_TOKEN_CAP_RATIO,
    ProgressDetector,
    accumulate_usage,
    attempt_failure_usage_events,
    build_agent_prompt,
    canonical_action_message,
    canonical_message_list_bytes,
    child_result_lines,
    correct_summary_contract_prompt,
    cumulative_provider_metadata,
    exposed_tool_schemas,
    failure_usage_event,
    final_synthesis_message,
    fork_prompt,
    invalid_usage_fields,
    is_content_flagged,
    is_evidence_read_call,
    native_tool_action,
    normalize_tool_calls,
    omit_verbatim_evidence_item,
    parse_agent_action,
    parse_provider_action,
    permission_denied,
    phase_failure,
    provider_call_failure_reason,
    resolve_fork_prefix,
    strip_finalization_directive,
    success_usage_event,
    summarize_transcript,
    tool_observation,
    transcript_chars,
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
    IDLE_TIMEOUT_S,
    INIT_TIMEOUT_S,
    MAX_ACTION_CONTENT_BYTES,
    MAX_CMD_BYTES,
    MAX_CONSECUTIVE_COMPACTION_DEFERRALS,
    MAX_CONSECUTIVE_PROVIDER_BOUNDARY_DEGRADATIONS,
    MAX_SUMMARY_CHARS,
    PHASE_HEARTBEAT_INTERVAL_S,
    PROTO,
    TOOL_OUTPUT_DELTA_INTERVAL_S,
    AgentConfig,
    ChildProposalError,
    GenerationFenceError,
    TaskStatus,
    bounded_text,
    cap_diff,
    config_from_run,
    env_float,
    exit_code_for,
    fanout_budget_usd,
    fenced_git,
    git,
    merge_task_config,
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

_HEARTBEAT_DRAIN_TIMEOUT_S = 0.25
SITUATION_FRAME_LIMITS = SituationFrameLimits()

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


logger = logging.getLogger(__name__)


def _monotonic_ms() -> int:
    return time.monotonic_ns() // 1_000_000


async def send(writer: asyncio.StreamWriter, msg: dict[str, Any]) -> None:
    # Write synchronously; never await drain inline. drain() backpressure
    # must not slow (or fail) the tool path or the heartbeat cadence — the
    # transport flushes buffered bytes as the pipe becomes writable, and the
    # heartbeat loop performs the only capped, guarded drain.
    write_message(writer, msg)


def _request_stop(stop: threading.Event) -> None:
    """Record an external cancellation before setting the shared stop flag."""
    stop._cambium_cancel_requested = True  # type: ignore[attr-defined]
    stop.set()


def _external_stop_requested(stop: threading.Event) -> bool:
    """Return whether a stop flag came from an external control message."""
    return bool(getattr(stop, "_cambium_cancel_requested", False))


def _cancel_control_message(msg: Any) -> bool:
    """Return whether a ready wire message requests task cancellation."""
    if not isinstance(msg, dict):
        return False
    mtype = msg.get("type")
    if mtype in {"cancel", "shutdown"}:
        return True
    payload = msg.get("payload")
    return mtype == "steer" and isinstance(payload, dict) and payload.get("action") == "cancel"


class AgentProgress:
    """Current turn/tool/status shared with the heartbeat loop."""

    __slots__ = (
        "turn",
        "tool",
        "status",
        "phase",
        "tail",
        "provider",
        "model",
        "provider_cache_hit",
        "_phase_lock",
        "_phase_revision",
    )

    def __init__(self) -> None:
        self.turn = 0
        self.tool: str | None = None
        self.status = "working"
        self.phase: str | None = None
        self.tail: str | None = None
        self.provider: str | None = None
        self.model: str | None = None
        self.provider_cache_hit: bool | None = None
        self._phase_lock = threading.Lock()
        self._phase_revision = 0

    def begin_provider_call(self) -> None:
        """Publish routing before the concrete provider attempt is known."""
        with self._phase_lock:
            self.provider = None
            self.model = None
            self.provider_cache_hit = None
            self.phase = "waiting"
            self.tail = "selecting provider"
            self._phase_revision += 1

    def observe_delta(self, phase: str, fragment: str) -> None:
        """Publish provider activity without exposing the internal JSON action stream."""
        del fragment
        if phase in {"thinking", "streaming"}:
            self._set_phase(phase, None)

    def observe_provider_status(self, event: Mapping[str, Any]) -> None:
        """Track the concrete provider attempt without waiting for the final usage event."""
        kind = event.get("kind")
        provider = event.get("provider")
        model = event.get("model")
        if kind not in {
            "provider_attempt",
            "provider_failed",
            "provider_succeeded",
            "provider_backoff",
        }:
            return
        with self._phase_lock:
            if isinstance(provider, str) and provider:
                self.provider = provider
            if isinstance(model, str) and model:
                self.model = model
            cache_hit = event.get("provider_cache_hit")
            if type(cache_hit) is bool:
                self.provider_cache_hit = cache_hit
            identity = "/".join(part for part in (self.provider, self.model) if part)
            outcome = event.get("outcome")
            if kind == "provider_backoff":
                delay = event.get("retry_after_s")
                self.tail = (
                    f"{identity} · retry in {delay:.1f}s"
                    if isinstance(delay, int | float)
                    else identity
                )
            elif kind == "provider_failed" and isinstance(outcome, str) and outcome:
                self.tail = f"{identity} · {outcome}" if identity else outcome
            elif identity:
                self.tail = identity
            self.phase = "waiting"
            self._phase_revision += 1

    def phase_snapshot(
        self,
    ) -> tuple[str | None, str | None, int, str | None, str | None, bool | None]:
        """Return provider phase state for the heartbeat publisher."""
        with self._phase_lock:
            return (
                self.phase,
                self.tail,
                self._phase_revision,
                self.provider,
                self.model,
                self.provider_cache_hit,
            )

    def _set_phase(self, phase: str, tail: str | None) -> None:
        with self._phase_lock:
            self.phase = phase
            self.tail = tail
            self._phase_revision += 1


def _delta_phase(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    kind = value.casefold().replace("-", "_")
    if "reason" in kind or "think" in kind:
        return "thinking"
    if kind in {"text", "content", "output", "output_text", "streaming"} or (
        "text" in kind and "delta" in kind
    ):
        return "streaming"
    return None


def _progress_delta_callback(progress: AgentProgress) -> Callable[..., None]:
    """Adapt common provider delta callback shapes to ``AgentProgress``."""

    def _on_delta(*args: Any, **kwargs: Any) -> None:
        event_type: Any = kwargs.get("type") or kwargs.get("kind") or kwargs.get("phase")
        fragment: Any = kwargs.get("delta") or kwargs.get("text") or kwargs.get("content")
        values = list(args)
        if values and isinstance(values[0], Mapping):
            event = values[0]
            event_type = event.get("type") or event.get("kind") or event_type
            fragment = event.get("delta") or event.get("text") or event.get("content")
        elif values:
            if len(values) > 1 and _delta_phase(values[0]) is not None:
                event_type, fragment = values[0], values[1]
            elif len(values) > 1 and _delta_phase(values[1]) is not None:
                event_type, fragment = values[1], values[0]
            elif len(values) == 1:
                fragment = values[0]
            else:
                event_type, fragment = values[0], values[1]
        phase = "thinking" if kwargs.get("reasoning") is True else _delta_phase(event_type)
        if phase is None and event_type is None:
            phase = "streaming"
        if phase is not None and isinstance(fragment, str):
            progress.observe_delta(phase, fragment)

    return _on_delta


def _progress_status_callback(progress: AgentProgress) -> Callable[[Mapping[str, Any]], None]:
    return progress.observe_provider_status


def _callback_keyword(caller: Callable[..., Any], name: str) -> str | None:
    try:
        parameters = inspect.signature(caller).parameters.values()
    except (TypeError, ValueError):
        return None
    names = {parameter.name for parameter in parameters}
    if name in names:
        return name
    if any(parameter.kind is inspect.Parameter.VAR_KEYWORD for parameter in parameters):
        return name
    return None


def _delta_callback_keyword(caller: Callable[..., Any]) -> str | None:
    for name in ("on_delta", "on_stream_delta", "delta_callback"):
        if keyword := _callback_keyword(caller, name):
            return keyword
    return None


async def _call_provider(
    caller: Callable[..., Any],
    progress: AgentProgress,
    *args: Any,
    remaining_wall_s: float | None = None,
    admission_deadline: float | None = None,
    provider_errors: list[ProviderError] | None = None,
    **kwargs: Any,
) -> Any:
    progress.begin_provider_call()
    callback_keyword = _delta_callback_keyword(caller)
    if callback_keyword is not None:
        kwargs[callback_keyword] = _progress_delta_callback(progress)
    status_keyword = _callback_keyword(caller, "on_status")
    if status_keyword is not None:
        kwargs[status_keyword] = _progress_status_callback(progress)
    provider_error_keyword = _callback_keyword(caller, "on_provider_error")
    if provider_error_keyword is not None and provider_errors is not None:
        kwargs[provider_error_keyword] = provider_errors.append
    max_budget_keyword = _callback_keyword(caller, "max_call_budget_s")
    if max_budget_keyword is not None and remaining_wall_s is not None:
        kwargs[max_budget_keyword] = remaining_wall_s
    admission_keyword = _callback_keyword(caller, "admission_deadline")
    if admission_keyword is not None and admission_deadline is not None:
        kwargs[admission_keyword] = admission_deadline
    return await caller(*args, **kwargs)


def _bind_router_provider(router: Any, result: CallResult, task_id: str) -> None:
    """Bind provider continuity when the concrete router exposes the lease port."""

    binder = getattr(router, "bind_provider", None)
    if callable(binder):
        cache_identity = getattr(router, "cache_identity", "")
        if not isinstance(cache_identity, str):
            cache_identity = ""
        binder(
            result.provider,
            result.model,
            root_task_id=task_id,
            cache_identity=cache_identity,
        )


def _bind_router_checkpoint_lineage(
    router: Any, checkpoint: ContextCheckpoint, task_id: str
) -> None:
    """Bind a validated exact checkpoint before its first provider request."""

    if checkpoint.schema != CHECKPOINT_EPOCH_SCHEMA:
        raise ContextForkError("legacy checkpoint cannot preserve provider cache lineage")
    binder = getattr(router, "bind_provider", None)
    if not callable(binder):
        return
    cache_key = checkpoint.cache_key
    provider = cache_key.provider
    if not isinstance(provider, str) or not provider:
        raise ContextForkError("exact checkpoint has no provider identity")
    if not cache_key.cache_identity and provider_boundary_supports_cache_identity(
        cache_key.provider_boundary
    ):
        raise ContextForkError("exact checkpoint has no provider cache identity")
    try:
        binder(
            provider,
            cache_key.model,
            root_task_id=task_id,
            cache_identity=cache_key.cache_identity,
        )
    except (RuntimeError, ValueError) as exc:
        raise ContextForkError(f"exact checkpoint provider lineage unavailable: {exc}") from exc


def _router_cache_identity(router: Any) -> str:
    """Read the active provider lease identity without requiring a concrete router."""

    value = getattr(router, "cache_identity", "")
    return value if isinstance(value, str) else ""


def _context_state_message(
    *,
    code_changed: bool,
    verified_after_change: bool,
    verification_failed: bool,
    no_progress_actions: int,
    budget_new_tokens: int,
    previous_prompt_tokens: int,
    turn: int,
    context_epoch: int = 0,
    max_tokens: int = 1,
    situation_frame: str | None = None,
) -> dict[str, str]:
    """Render one deterministic loop-status line as user-role tail data."""
    if max_tokens > 0:
        budget_remaining_pct = max(
            0, 100 - min(100, budget_new_tokens * 100 // max_tokens)
        )
        budget_status = f"{budget_remaining_pct}%"
    else:
        # max_tokens == 0 means "no token limit"; say so instead of 0%.
        budget_status = "unlimited"
    content = (
        "<cambium-loop-state>"
        f"budget={budget_status} turn={turn} epoch={context_epoch} "
        f"code_changed={str(code_changed).lower()} "
        f"verified_after_change={str(verified_after_change).lower()} "
        f"verification_failed={str(verification_failed).lower()} "
        f"no_progress={no_progress_actions} budget_new_tokens={budget_new_tokens} "
        f"previous_prompt_tokens={previous_prompt_tokens}"
    )
    if situation_frame:
        frame = situation_frame.rstrip("\n")
        content += f"\n{frame}\n"
    return {"role": "user", "content": content + "</cambium-loop-state>"}


def _situation_git_snapshot(worktree: Path) -> tuple[str | None, bool | None]:
    """Read the validated Git facts used by the worker's current projection."""
    head_rc, head, _head_error = git("rev-parse", "--verify", "HEAD^{commit}", cwd=worktree)
    status_rc, status, _status_error = git(
        "status", "--porcelain=v1", "--untracked-files=all", cwd=worktree
    )
    return (head if head_rc == 0 else None, bool(status) if status_rc == 0 else None)


def _situation_git_identity(worktree: Path) -> tuple[Path | None, str | None]:
    """Read the repository root and branch once at the worker boundary."""
    repo_rc, repository, _repo_error = git("rev-parse", "--show-toplevel", cwd=worktree)
    branch_rc, branch, _branch_error = git("symbolic-ref", "--short", "HEAD", cwd=worktree)
    return (
        Path(repository) if repo_rc == 0 and repository else None,
        branch if branch_rc == 0 and branch else None,
    )


def _append_situation_event(
    events: list[dict[str, Any]], kind: str, task_id: str, **payload: Any
) -> None:
    """Append one bounded local prefix record with deterministic sequence order."""
    events.append(
        {
            "seq": len(events) + 1,
            "kind": kind,
            "task_id": task_id,
            "payload": payload,
        }
    )


def _initial_situation_events(
    config: AgentConfig,
    worktree: Path,
    repository: Path | None,
    branch: str | None,
    tools: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Seed the worker projection with the admitted task and ready boundary."""
    events: list[dict[str, Any]] = []
    _append_situation_event(
        events,
        "task_assigned",
        config.task_id,
        session_id=os.environ.get("CAMBIUM_SESSION_ID"),
        task=config.task,
        repo=str(repository) if repository is not None else None,
        worktree=str(worktree),
        branch=branch,
        base_commit=config.base_commit,
        tools=[tool["name"] for tool in tools if isinstance(tool.get("name"), str)],
        authorized_providers=list(config.authorized_providers),
    )
    _append_situation_event(
        events,
        "ready",
        config.task_id,
        generation=config.generation,
        turn=0,
    )
    return events


def _resume_child_task_ids(messages: Sequence[Mapping[str, Any]]) -> list[str]:
    """Recover proposed child identities from the immutable delegate actions.

    The supervisor owns admission; these transcript-derived identities only
    seed checkpoint bookkeeping and never attribute resume results.
    """
    child_ids: list[str] = []
    for message in messages:
        if message.get("role") != "assistant" or not isinstance(message.get("content"), str):
            continue
        try:
            action = parse_agent_action(message["content"])
            calls = normalize_tool_calls(action) if action.get("type") == "tool_call" else []
        except ValueError:
            continue
        for call in calls:
            if call["name"] != "delegate":
                continue
            child_task_id = call["arguments"].get("child_task_id")
            if isinstance(child_task_id, str) and child_task_id:
                child_ids.append(child_task_id)
    return child_ids


def _append_resume_situation_events(
    events: list[dict[str, Any]],
    config: AgentConfig,
    child_results: Sequence[Mapping[str, Any]],
    admitted_child_task_ids: Sequence[str],
) -> None:
    """Project bounded resume results into the local child-state event prefix.

    The supervisor owns admission identity: ``admitted_child_task_ids``
    arrives in the resume payload parallel to ``child_results``, and each
    result is attributed to the admitted child at the same index. A result
    beyond the admitted ids is a producer bug and fails loudly instead of
    inventing a fallback identity.
    """
    child_ids = list(admitted_child_task_ids)
    if len(child_ids) < len(child_results):
        raise ContextForkError("resume child results exceed admitted child ids")
    for index, child_result in enumerate(child_results):
        child_id = child_ids[index]
        _append_situation_event(
            events,
            "child_admitted",
            config.task_id,
            parent_task_id=config.task_id,
            child_task_id=child_id,
            child_kind="resumed",
        )
        _append_situation_event(
            events,
            "child_result",
            child_id,
            **{
                **dict(child_result),
                "parent_task_id": config.task_id,
            },
        )


def _worker_situation_state(
    *,
    config: AgentConfig,
    worktree: Path,
    repository: Path | None,
    branch: str | None,
    tools: Sequence[Mapping[str, Any]],
    events: list[dict[str, Any]],
    model: str,
    last_provider: str | None,
    turn: int,
    epoch_count: int,
    current_epoch_checkpoint: ContextCheckpoint | None,
    base_messages: tuple[dict[str, Any], ...] | None,
    context_continuation: Sequence[Mapping[str, Any]],
    wall_deadline: float,
) -> BranchState:
    """Project the latest local event prefix plus the validated Git snapshot."""
    state = inspect_state(events)
    if config.resume is not None:
        # Snapshots are supervisor-correlated child facts, not new calls or
        # charges against this parent's usage/budget. Replacing is idempotent.
        child_usage = dict(
            zip(config.resume["child_ids"], config.resume["child_usage"], strict=True)
        )
        state = replace(
            state,
            children=tuple(
                replace(child, usage=Usage.from_dict(child_usage[child.branch_id]))
                if child_usage.get(child.branch_id) is not None
                else child
                for child in state.children
            ),
        )
    head, dirty = _situation_git_snapshot(worktree)
    checkpoint_ref = (
        current_epoch_checkpoint.checkpoint_ref if current_epoch_checkpoint is not None else None
    )
    lineage = "exact" if current_epoch_checkpoint is not None else state.context.lineage
    tool_names = tuple(
        tool["name"] for tool in tools if isinstance(tool.get("name"), str) and tool["name"]
    )
    provider_lease = (
        f"{last_provider}/{model}" if last_provider is not None else state.resources.provider_lease
    )
    anchors = list(state.anchors)
    if head is not None:
        anchors.append(f"commit:{head}")
    if current_epoch_checkpoint is not None:
        anchors.append(f"checkpoint:{config.task_id}:{epoch_count}")
    anchors = list(dict.fromkeys(anchors))
    summary_segment_count: int | None = None
    raw_tail = list(context_continuation)
    if base_messages is not None:
        summary_trunk, checkpoint_raw_tail = partition_summary_trunk(base_messages)
        summary_segment_count = len(summary_trunk) - 2
        raw_tail = [*checkpoint_raw_tail, *raw_tail]
    context = replace(
        state.context,
        epoch=epoch_count,
        checkpoint_ref=checkpoint_ref,
        lineage=lineage,
        summary_segments=summary_segment_count,
        raw_tail_messages=len(raw_tail),
        raw_tail_bytes=canonical_message_list_bytes(raw_tail),
    )
    authority = replace(
        state.authority,
        repo=str(repository) if repository is not None else state.authority.repo,
        worktree=str(worktree),
        branch=branch or state.authority.branch,
        tools=tool_names,
        authorized_providers=config.authorized_providers,
    )
    artifacts = replace(
        state.artifacts,
        base_head=config.base_commit or state.artifacts.base_head,
        worktree_head=head if head is not None else state.artifacts.worktree_head,
        accepted_integration_head=(config.base_commit or state.artifacts.accepted_integration_head),
        dirty=dirty if dirty is not None else state.artifacts.dirty,
    )
    resources = replace(
        state.resources,
        remaining_turns=(
            max(0, config.max_turns - turn + 1) if config.max_turns > 0 else None
        ),
        remaining_wall_s=max(0.0, wall_deadline - time.monotonic()),
        provider=last_provider or state.resources.provider,
        model=model,
        provider_lease=provider_lease,
    )
    return replace(
        state,
        identity=replace(
            state.identity,
            session_id=os.environ.get("CAMBIUM_SESSION_ID") or state.identity.session_id,
            branch_id=config.task_id,
            generation=config.generation,
            lifecycle=state.lifecycle,
            turn=turn,
        ),
        mission=replace(state.mission, objective=config.task),
        authority=authority,
        context=context,
        artifacts=artifacts,
        resources=resources,
        anchors=tuple(anchors),
    )


def _situation_message(state: BranchState) -> dict[str, str]:
    return {"role": "user", "content": render_situation_frame(state, SITUATION_FRAME_LIMITS)}


def _situation_frame_provenance(state: BranchState, frame: str) -> dict[str, Any]:
    """Return bounded identity facts for the frame delivered to the provider."""
    frame = frame.rstrip("\n")
    lines = frame.splitlines()
    payload_lines = lines[1:-1] if len(lines) >= 2 else []
    truncated_sections = [
        section
        for section in SECTION_ORDER
        if any(line.startswith(f"  [truncated {section};") for line in payload_lines)
    ]
    return {
        "situation_frame_version": SITUATION_PROJECTION_VERSION,
        "situation_frame_source_watermark": state.source_watermark,
        "situation_frame_sha256": sha256_hex("\n".join(payload_lines).encode("utf-8")),
        "situation_frame_bytes": len(frame.encode("utf-8")),
        "situation_frame_truncated_sections": truncated_sections,
    }


def _record_situation_usage(
    events: list[dict[str, Any]],
    config: AgentConfig,
    result: Any,
    turn: int,
    situation_provenance: Mapping[str, Any] | None = None,
) -> None:
    usage = result.usage if isinstance(result.usage, Mapping) else {}
    _append_situation_event(
        events,
        "usage_event",
        config.task_id,
        turn=turn,
        provider=result.provider,
        model=result.model,
        usage=dict(usage),
        estimated_cost_usd=max(0.0, float(result.estimated_cost_usd)),
        latency_s=max(0.0, float(result.latency_s)),
        provider_cache_hit=result.provider_cache_hit,
        call_kind="agent",
        **(dict(situation_provenance) if situation_provenance is not None else {}),
    )


def _record_situation_tool(
    events: list[dict[str, Any]],
    config: AgentConfig,
    name: str,
    result: ToolResult,
    turn: int,
    batch_index: int = 0,
) -> None:
    _append_situation_event(
        events,
        "tool_event",
        config.task_id,
        tool=name,
        turn=turn,
        batch_index=batch_index,
        ok=result.ok,
        duration_ms=result.duration_ms,
    )


def _display_cmd(name: str, args: dict[str, Any]) -> str:
    """Return the bounded shell command shown to observers."""
    if name != "run_shell":
        return ""
    cmd = args.get("cmd")
    if isinstance(cmd, list):
        raw = " ".join(str(token) for token in cmd)
        return cap_utf8(raw, MAX_CMD_BYTES)
    if isinstance(cmd, str):
        return cap_utf8(cmd, MAX_CMD_BYTES)
    return ""


async def _emit_tool_event(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    name: str,
    args: dict[str, Any],
    turn: int,
    tool_result: ToolResult,
    batch_index: int = 0,
) -> None:
    message: dict[str, Any] = {
        "type": "tool_event",
        "task_id": config.task_id,
        "generation": config.generation,
        "tool": name,
        "cmd": _display_cmd(name, args),
        "turn": turn,
        "batch_index": batch_index,
        "ok": bool(tool_result.ok),
        "duration_ms": int(tool_result.duration_ms),
    }
    if (
        tool_result.output_ref is not None
        and tool_result.output_sha256 is not None
        and tool_result.output_bytes is not None
    ):
        message.update(
            output_ref=tool_result.output_ref,
            output_sha256=tool_result.output_sha256,
            output_bytes=tool_result.output_bytes,
        )
    await send(writer, message)


def _tool_lifecycle_identity(
    config: AgentConfig,
    name: str,
    turn: int,
    batch_index: int,
) -> tuple[str, str]:
    """Return opaque batch/tool ids for one effectful invocation.

    The identity includes only protocol coordinates, never command or
    argument data.  Repeating the same call in a later turn therefore gets a
    distinct id while a generation restart can still recognise a persisted
    lifecycle row by its stable coordinates.
    """
    batch_identity = {
        "task_id": config.task_id,
        "generation": config.generation,
        "turn": turn,
    }
    batch_id = hashlib.sha256(
        json.dumps(batch_identity, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    tool_identity = {
        **batch_identity,
        "batch_index": batch_index,
        "tool": name,
    }
    tool_id = hashlib.sha256(
        json.dumps(tool_identity, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    return batch_id, tool_id


async def _await_tool_lifecycle_ack(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    name: str,
    turn: int,
    batch_index: int,
    batch_size: int,
    phase: str,
    ack_waiters: dict[tuple[str, str], asyncio.Future[dict[str, Any]]],
    tool_result: ToolResult | None = None,
) -> tuple[str, str]:
    """Durably gate one effectful call on its supervisor lifecycle row."""
    if phase not in {"started", "finished"}:
        raise ValueError("invalid tool lifecycle phase")
    batch_id, tool_id = _tool_lifecycle_identity(config, name, turn, batch_index)
    loop = asyncio.get_running_loop()
    key = (phase, tool_id)
    if key in ack_waiters:
        raise RuntimeError("duplicate tool lifecycle identity")
    waiter = loop.create_future()
    ack_waiters[key] = waiter
    message: dict[str, Any] = {
        "type": f"tool_{phase}",
        "task_id": config.task_id,
        "generation": config.generation,
        "tool_id": tool_id,
        "batch_id": batch_id,
        "tool": name,
        "turn": turn,
        "batch_index": batch_index,
        "batch_size": batch_size,
    }
    if phase == "finished":
        # Result metadata is bounded and contains no command, arguments, or
        # tool output.  Output remains on the existing tool_event path.
        message["ok"] = bool(tool_result.ok) if tool_result is not None else False
        message["duration_ms"] = (
            max(0, int(tool_result.duration_ms)) if tool_result is not None else 0
        )
    await send(writer, message)
    try:
        ack = await waiter
    finally:
        ack_waiters.pop(key, None)
    if ack.get("ok") is not True:
        raise RuntimeError(f"tool lifecycle {phase} was not durably acknowledged")
    return batch_id, tool_id


async def _run_tool_with_lifecycle(
    name: str,
    arguments: dict[str, Any],
    ctx: ToolContext,
    *,
    writer: asyncio.StreamWriter | None,
    config: AgentConfig,
    turn: int,
    batch_index: int,
    batch_size: int,
    ack_waiters: dict[tuple[str, str], asyncio.Future[dict[str, Any]]] | None,
) -> ToolResult:
    """Run one tool and bracket effectful calls with durable lifecycle rows."""
    if name not in EFFECTFUL_TOOL_NAMES:
        return await run_tool(name, arguments, ctx)
    if writer is None or ack_waiters is None:
        # Direct unit callers do not have a supervisor transport.  Keep their
        # existing execution seam; real worker runs always supply both.
        return await run_tool(name, arguments, ctx)
    await _await_tool_lifecycle_ack(
        writer,
        config,
        name,
        turn,
        batch_index,
        batch_size,
        "started",
        ack_waiters,
    )
    if ctx.hard_deadline is not None and time.monotonic() >= ctx.hard_deadline:
        return ToolResult(ok=False, error="tool not started: task hard wall deadline exceeded")
    try:
        tool_result = await run_tool(name, arguments, ctx)
    except asyncio.CancelledError:
        raise
    except GenerationFenceError:
        raise
    except Exception as exc:
        tool_result = ToolResult(ok=False, error=f"{name} failed: {exc}")
    return tool_result


async def _finish_tool_lifecycle(
    writer: asyncio.StreamWriter | None,
    config: AgentConfig,
    name: str,
    turn: int,
    batch_index: int,
    batch_size: int,
    tool_result: ToolResult,
    ack_waiters: dict[tuple[str, str], asyncio.Future[dict[str, Any]]] | None,
) -> None:
    """Persist the terminal lifecycle row after the existing tool event."""
    if name not in EFFECTFUL_TOOL_NAMES or writer is None or ack_waiters is None:
        return
    # The supervisor handles stdout frames in order. Callers invoke this only
    # after `_emit_tool_event`, so large-output artifacts remain ahead of the
    # critical finished row and the following checkpoint.
    await _await_tool_lifecycle_ack(
        writer,
        config,
        name,
        turn,
        batch_index,
        batch_size,
        "finished",
        ack_waiters,
        tool_result,
    )


def _emit_tool_output_delta(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    name: str,
    turn: int,
    stream_name: str,
    delta: str,
) -> None:
    """Forward one already-bounded process-output tail to the supervisor."""
    write_message(
        writer,
        {
            "type": "tool_output_delta",
            "task_id": config.task_id,
            "generation": config.generation,
            "tool": name,
            "turn": turn,
            "stream": stream_name,
            "delta": delta,
            "monotonic_ms": _monotonic_ms(),
        },
    )


def _tool_progress_callback(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    name: str,
    turn: int,
) -> Callable[[str, str], Any]:
    """Throttle process tails to at most ten wire updates per second.

    Delivery must never block or fail the tool: the callback is synchronous
    and only writes to the transport buffer (no ``drain``). Tails arriving
    inside the throttle window go into a bounded pending slot per stream
    (drop-oldest); the agent loop flushes that pending tail before the
    tool's completion event, so the newest content is always the last
    emitted delta and history never shows a cross-tool mixture.
    """
    last_emit = float("-inf")
    pending: dict[str, str] = {}

    def _progress(stream_name: str, delta: str) -> None:
        nonlocal last_emit
        now = time.monotonic()
        if now - last_emit < TOOL_OUTPUT_DELTA_INTERVAL_S:
            pending[stream_name] = delta
            return
        last_emit = now
        stale = pending.pop(stream_name, None)
        if stale is not None:
            # The held tail is older than this delta: emit it first so the
            # last emitted delta is always the newest content.
            _emit_tool_output_delta(writer, config, name, turn, stream_name, stale)
        _emit_tool_output_delta(writer, config, name, turn, stream_name, delta)

    async def flush() -> None:
        for stream_name in list(pending):
            delta = pending.pop(stream_name)
            _emit_tool_output_delta(writer, config, name, turn, stream_name, delta)

    _progress.flush = flush  # type: ignore[attr-defined]
    return _progress


async def _emit_usage_event(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    event: dict[str, Any],
    *,
    epoch: int | None = None,
    fork_of: str | None = None,
) -> None:
    payload: dict[str, Any] = {
        "type": "usage_event",
        "task_id": config.task_id,
        "generation": config.generation,
        **event,
    }
    if epoch is not None:
        payload["epoch"] = epoch
    if fork_of is not None:
        payload["fork_of"] = fork_of
    await send(writer, payload)


def _write_checkpoint_file(
    config: AgentConfig,
    turn: int,
    transcript: list[dict[str, Any]],
    usage: dict[str, int],
    commits_so_far: list[str],
    *,
    compaction_deferred: bool = False,
    consecutive_compaction_deferrals: int = 0,
    suspension_reason: str | None = None,
    code_changed: bool = False,
    no_progress_actions: int,
    budget_new_tokens: int | None = None,
    previous_prompt_tokens: int | None = None,
    previous_usage_source: tuple[str, str] | None = None,
) -> Path | None:
    if config.checkpoint_root is None:
        return None
    if (
        isinstance(no_progress_actions, bool)
        or not isinstance(no_progress_actions, int)
        or no_progress_actions < 0
    ):
        raise ValueError("invalid no-progress action count")
    if (
        isinstance(consecutive_compaction_deferrals, bool)
        or not isinstance(consecutive_compaction_deferrals, int)
        or consecutive_compaction_deferrals < 0
        or consecutive_compaction_deferrals > MAX_CONSECUTIVE_COMPACTION_DEFERRALS
    ):
        raise ValueError("invalid consecutive compaction deferral count")
    if (budget_new_tokens is None) != (previous_prompt_tokens is None):
        raise ValueError("incomplete token budget state")
    if budget_new_tokens is not None and any(
        isinstance(value, bool) or not isinstance(value, int) or value < 0
        for value in (budget_new_tokens, previous_prompt_tokens)
    ):
        raise ValueError("invalid token budget state")
    if previous_usage_source is not None and (
        len(previous_usage_source) != 2
        or any(not isinstance(value, str) or not value for value in previous_usage_source)
    ):
        raise ValueError("invalid token usage source")
    budget_window = (
        budget_window_descriptor(config.budget_window, "config")
        if config.budget_window is not None
        else None
    )
    if suspension_reason is not None and (
        not isinstance(suspension_reason, str)
        or suspension_reason not in ("compaction", "token_budget", "turn_limit", "wall_clock")
        or (suspension_reason == "compaction" and not compaction_deferred)
    ):
        raise ValueError("invalid checkpoint suspension reason")
    if (
        compaction_deferred
        and consecutive_compaction_deferrals == 0
        and suspension_reason not in ("token_budget", "turn_limit")
    ):
        consecutive_compaction_deferrals = 1
    directory = config.checkpoint_root / safe_task_id(config.task_id)
    path = directory / f"turn-{turn:03d}.json"
    payload: dict[str, Any] = {
        "schema": CHECKPOINT_SCHEMA,
        "task_id": config.task_id,
        "task": config.task,
        "generation": config.generation,
        "turn": turn,
        "transcript": fit_checkpoint_messages(strip_finalization_directive(transcript)),
        "usage": usage,
        "commits_so_far": commits_so_far,
        "workspace_hash": workspace_hash(config.worktree),
        "compaction_deferred": compaction_deferred,
        "consecutive_compaction_deferrals": consecutive_compaction_deferrals,
        "code_changed": code_changed,
        "no_progress_actions": no_progress_actions,
    }
    if (
        budget_window is not None
        and budget_new_tokens is not None
        and previous_prompt_tokens is not None
    ):
        payload["budget_window"] = {
            **budget_window,
            "new_tokens": budget_new_tokens,
            "previous_prompt_tokens": previous_prompt_tokens,
            "usage_source": (
                list(previous_usage_source) if previous_usage_source is not None else None
            ),
        }
    if suspension_reason is not None:
        payload["suspension_reason"] = suspension_reason
    content = json.dumps(payload, sort_keys=True, indent=2)
    if len(content.encode("utf-8")) > MAX_LINE_BYTES * 4:
        raise ContextForkError("checkpoint exceeds the size cap")
    atomic_json_write(path, content)
    return path


async def _emit_checkpoint(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    turn: int,
    state_ref: Path,
    commits_so_far: list[str],
) -> None:
    await send(
        writer,
        {
            "type": "checkpoint",
            "task_id": config.task_id,
            "generation": config.generation,
            "turn": turn,
            "state_ref": str(state_ref),
            "commits_so_far": commits_so_far,
        },
    )


async def _persist_checkpoint(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    turn: int,
    transcript: list[dict[str, Any]],
    usage: dict[str, int],
    commits_so_far: list[str],
    *,
    compaction_deferred: bool = False,
    consecutive_compaction_deferrals: int = 0,
    suspension_reason: str | None = None,
    code_changed: bool = False,
    no_progress_actions: int,
    budget_new_tokens: int,
    previous_prompt_tokens: int,
    previous_usage_source: tuple[str, str] | None,
) -> Path | None:
    path = await asyncio.to_thread(
        _write_checkpoint_file,
        config,
        turn,
        transcript,
        usage,
        commits_so_far,
        compaction_deferred=compaction_deferred,
        consecutive_compaction_deferrals=consecutive_compaction_deferrals,
        suspension_reason=suspension_reason,
        code_changed=code_changed,
        no_progress_actions=no_progress_actions,
        budget_new_tokens=budget_new_tokens,
        previous_prompt_tokens=previous_prompt_tokens,
        previous_usage_source=previous_usage_source,
    )
    if path is not None:
        await _emit_checkpoint(writer, config, turn, path, commits_so_far)
    return path


def _write_cast_rollover_manifest(
    config: AgentConfig,
    k0: SummaryEntry,
    source_entries: Sequence[SummaryEntry],
) -> Path | None:
    """Durably retain the exact source projection before publishing K0.

    K0 is a materialized read view, not the authority. The manifest is written
    first with exclusive-create semantics so a crash cannot publish a compacted
    checkpoint whose source projection never became durable.
    """
    if config.checkpoint_root is None:
        return None
    payload: dict[str, Any] = {
        "schema": "cambium.cast-rollover.v1",
        "task_id": config.task_id,
        "generation": config.generation,
        "source_sha256": k0.source_sha256,
        "through_turn": k0.through_turn,
        "entries": [entry_mapping(entry) for entry in source_entries],
        "redacted": False,
    }
    content = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )
    content_digest = sha256_hex(content.encode("utf-8"))[:16]
    safe_task = safe_task_id(config.task_id)
    path = (
        config.checkpoint_root
        / safe_task
        / "rollovers"
        / (f"k0-{k0.through_turn:06d}-{k0.source_sha256[:16]}-{content_digest}.json")
    )
    try:
        create_epoch_checkpoint(path, content)
    except ContextForkError:
        try:
            info = path.lstat()
            existing = path.read_text(encoding="utf-8")
        except (FileNotFoundError, OSError, UnicodeDecodeError):
            raise
        if stat.S_ISREG(info.st_mode) and not stat.S_ISLNK(info.st_mode) and existing == content:
            return path
        raise
    return path


async def _emit_context_checkpoint(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    checkpoint: ContextCheckpoint,
    request_id: str | None = None,
) -> None:
    cache_key = checkpoint.cache_key
    await send(
        writer,
        {
            "type": "context_checkpoint",
            "request_id": request_id,
            "task_id": config.task_id,
            "generation": config.generation,
            "epoch": checkpoint.epoch,
            "turn": checkpoint.turn,
            "checkpoint_ref": checkpoint.checkpoint_ref,
            "cache_key": {
                "provider": cache_key.provider,
                "model": cache_key.model,
                "cache_identity": cache_key.cache_identity,
                "protocol": cache_key.protocol,
                "reasoning_effort": cache_key.reasoning_effort,
                "system_sha256": cache_key.system_sha256,
                "tools_sha256": cache_key.tools_sha256,
                "prefix_sha256": cache_key.prefix_sha256,
                "suffix_sha256": cache_key.suffix_sha256,
                "full_sha256": cache_key.full_sha256,
                "prefix_bytes": cache_key.prefix_bytes,
                "message_count": cache_key.message_count,
                "redacted": cache_key.redacted,
                "provider_boundary": cache_key.provider_boundary,
            },
        },
    )


async def _emit_context_epoch_advanced(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    *,
    request_id: str,
    checkpoint: ContextCheckpoint,
    folded_from_epoch: int,
    reason: str | None,
) -> None:
    await send(
        writer,
        {
            "type": "context_epoch_advanced",
            "request_id": request_id,
            "task_id": config.task_id,
            "generation": config.generation,
            "epoch": checkpoint.epoch,
            "turn": checkpoint.turn,
            "checkpoint_ref": checkpoint.checkpoint_ref,
            "cache_key": asdict(checkpoint.cache_key),
            "folded_from_epoch": folded_from_epoch,
            "reason": reason,
        },
    )


async def _emit_compaction_failed(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    *,
    request_id: str,
    epoch: int,
    reason: str,
) -> None:
    safe_reason = cap_utf8(reason, MAX_ENVELOPE_FIELD_CHARS)
    await send(
        writer,
        {
            "type": "compaction_failed",
            "request_id": request_id,
            "task_id": config.task_id,
            "generation": config.generation,
            "epoch": epoch,
            "reason": safe_reason,
        },
    )


async def _emit_compaction_deferred(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    *,
    request_id: str,
    epoch: int,
    reason: str,
) -> None:
    safe_reason = cap_utf8(reason, MAX_ENVELOPE_FIELD_CHARS)
    await send(
        writer,
        {
            "type": "compaction_deferred",
            "request_id": request_id,
            "task_id": config.task_id,
            "generation": config.generation,
            "epoch": epoch,
            "reason": safe_reason,
        },
    )


async def _emit_provider_boundary_degraded(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    run: Mapping[str, Any],
    exc: BaseException,
) -> None:
    await send(
        writer,
        {
            "type": "provider_boundary_degraded",
            "request_id": run.get("request_id"),
            "task_id": config.task_id,
            "generation": config.generation,
            "error_type": exc.__class__.__name__,
        },
    )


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
    bounded agent loop and then ``_finalize_worktree``.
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


def _terminal_action_record(action: Mapping[str, Any]) -> dict[str, Any]:
    """Return the bounded terminal action metadata sent to the supervisor."""
    summary = action.get("summary")
    if not isinstance(summary, str):
        summary = ""
    return {
        "type": "finish",
        "objective_met": action.get("objective_met") is True,
        "summary_present": bool(summary),
        "summary": cap_utf8(summary, MAX_SUMMARY_CHARS),
    }


def _sync_context_transcript(
    base_messages: tuple[dict[str, Any], ...] | None,
    context_continuation: list[dict[str, Any]],
    transcript: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    if base_messages is not None:
        return copy.deepcopy([*base_messages[1:], *context_continuation])
    return transcript


def _restore_turn_context(
    transcript_snapshot: list[dict[str, Any]],
    config: AgentConfig,
    tools: list[dict[str, Any]],
    model_identity: str,
) -> tuple[tuple[dict[str, Any], ...], list[dict[str, Any]], list[dict[str, Any]]]:
    initial_prompt = build_agent_prompt(
        config.task,
        tools,
        [],
        model_identity,
        parent_envelope=config.parent_envelope,
        prompt_policy=config.prompt_policy,
    )
    initial_trunk, _initial_tail = partition_summary_trunk(initial_prompt["messages"])
    context_continuation = copy.deepcopy(transcript_snapshot)
    if (
        len(initial_trunk) > 1
        and context_continuation
        and context_continuation[0] == initial_trunk[1]
    ):
        context_continuation = context_continuation[1:]
    return (
        tuple(copy.deepcopy(initial_trunk)),
        context_continuation,
        copy.deepcopy([*initial_trunk[1:], *context_continuation]),
    )


async def _maybe_restore_turn_context(
    *,
    turn_checkpoint_resumed: bool,
    compaction_deferred: bool,
    base_messages: tuple[dict[str, Any], ...] | None,
    context_continuation: list[dict[str, Any]],
    transcript: list[dict[str, Any]],
    config: AgentConfig,
    tools: list[dict[str, Any]],
    model_identity: str,
) -> tuple[tuple[dict[str, Any], ...] | None, list[dict[str, Any]], list[dict[str, Any]]]:
    if (
        turn_checkpoint_resumed
        and compaction_deferred
        and base_messages is None
        and config.context_reuse
        and config.checkpoint_root is not None
    ):
        return await asyncio.to_thread(
            _restore_turn_context,
            transcript,
            config,
            tools,
            model_identity,
        )
    return base_messages, context_continuation, transcript


def _append_context_message(
    message: dict[str, str],
    base_messages: tuple[dict[str, Any], ...] | None,
    context_continuation: list[dict[str, Any]],
    transcript: list[dict[str, Any]],
    config: AgentConfig,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    if base_messages is None:
        transcript.append(message)
        if message.get("content") == FINAL_SYNTHESIS_DIRECTIVE:
            transcript = summarize_transcript(
                transcript, config.max_transcript_chars
            )
        return context_continuation, transcript
    context_continuation.append(message)
    return context_continuation, _sync_context_transcript(
        base_messages, context_continuation, transcript
    )


def _finalization_due(
    turn: int,
    finalized: bool,
    budget_new_tokens: int,
    soft_cap: int | None,
    config: AgentConfig,
) -> bool:
    return (
        finalized
        or (soft_cap is not None and budget_new_tokens >= soft_cap)
        or (config.max_turns > 0 and turn >= config.max_turns - 1)
    )


def _arm_finalization(
    turn: int,
    *,
    turn_limit: bool = True,
    base_messages: tuple[dict[str, Any], ...] | None,
    context_continuation: list[dict[str, Any]],
    transcript: list[dict[str, Any]],
    config: AgentConfig,
    budget_new_tokens: int,
    soft_cap: int | None,
    finalized: bool,
    forced_finalization: bool,
    finalization_grace_used: bool,
) -> tuple[bool, bool, bool, list[dict[str, Any]], list[dict[str, Any]]]:
    if finalized:
        return (
            finalized,
            forced_finalization,
            finalization_grace_used,
            context_continuation,
            transcript,
        )
    # Reserve one final answer, not two: small tasks still need room to verify.
    if (soft_cap is None or budget_new_tokens < soft_cap) and (
        not turn_limit or config.max_turns == 0 or turn < config.max_turns - 1
    ):
        return (
            finalized,
            forced_finalization,
            finalization_grace_used,
            context_continuation,
            transcript,
        )
    finalized = True
    forced_finalization = True
    finalization_grace_used = False
    context_continuation, transcript = _append_context_message(
        final_synthesis_message(),
        base_messages,
        context_continuation,
        transcript,
        config,
    )
    return (
        finalized,
        forced_finalization,
        finalization_grace_used,
        context_continuation,
        transcript,
    )


def _drop_finalization_directive(
    context_continuation: list[dict[str, Any]],
    transcript: list[dict[str, Any]],
    base_messages: tuple[dict[str, Any], ...] | None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    context_continuation = strip_finalization_directive(context_continuation)
    transcript = strip_finalization_directive(transcript)
    transcript = _sync_context_transcript(base_messages, context_continuation, transcript)
    return context_continuation, transcript


def _observe_progress(
    progress_detector: ProgressDetector,
    content: str | None = None,
    action: Mapping[str, Any] | None = None,
    tool_results: Sequence[tuple[Mapping[str, Any], bool, str]] | None = None,
) -> None:
    progress_detector.observe(content, action, tool_results)


@dataclass(frozen=True)
class _CompactionPause:
    reason: str
    checkpoint_ref: str
    turn: int


@dataclass(frozen=True)
class _WallPause:
    turn: int



async def _bound_context_continuation(
    turn: int,
    *,
    force: bool = False,
    config: AgentConfig,
    router: Diffundo,
    tier: ProviderTier,
    model: str,
    writer: asyncio.StreamWriter | None,
    progress: AgentProgress,
    run_request_id: str | None,
    outcome: dict[str, Any],
    tools: list[dict[str, Any]],
    budget_usd: float | None,
    absolute_wall_deadline: float,
    admission_deadline: float,
    wall_deadline: float,
    base_messages: tuple[dict[str, Any], ...] | None,
    context_continuation: list[dict[str, Any]],
    current_epoch_checkpoint: ContextCheckpoint | None,
    inherited_redacted: bool,
    epoch_count: int,
    compaction_deferred: bool,
    consecutive_compaction_deferrals: int,
    usage_epoch: int | None,
    usage_fork_of: str | None,
    cumulative_usage: dict[str, int],
    budget_new_tokens: int,
    previous_prompt_tokens: int,
    previous_usage_source: tuple[str, str] | None,
    no_progress_actions: int,
    code_changed: bool,
    verified_after_change: bool,
    verification_failed: bool,
    provider_compat: Mapping[str, tuple[str, str | None]],
    provider_boundaries: Mapping[str, Mapping[str, Any]],
    finalization_cap: int | None,
    soft_cap: int | None,
    finalized: bool,
    forced_finalization: bool,
    finalization_grace_used: bool,
    last_turn_checkpoint: int | None,
    transcript: list[dict[str, Any]],
) -> tuple[bool, str | _CompactionPause | _WallPause | None, tuple[Any, ...]]:
    """Flush only the raw tail into one immutable semantic summary entry.

    Existing summary entries remain byte-identical and are never model
    input to the summarized range. Legacy checkpoint transcript material
    is treated as raw tail once, then replaced by the first summary entry.
    """
    def continuation_state() -> tuple[Any, ...]:
        return (
            base_messages,
            context_continuation,
            current_epoch_checkpoint,
            epoch_count,
            compaction_deferred,
            usage_epoch,
            cumulative_usage,
            budget_new_tokens,
            previous_prompt_tokens,
            previous_usage_source,
            consecutive_compaction_deferrals,
            finalized,
            forced_finalization,
            finalization_grace_used,
            transcript,
        )

    if base_messages is None:
        return (
            False,
            None,
            (
                base_messages,
                context_continuation,
                current_epoch_checkpoint,
                epoch_count,
                compaction_deferred,
                usage_epoch,
                cumulative_usage,
                budget_new_tokens,
                previous_prompt_tokens,
                previous_usage_source,
                consecutive_compaction_deferrals,
                finalized,
                forced_finalization,
                finalization_grace_used,
                transcript,
            ),
        )
    try:
        trunk_messages, legacy_tail = partition_summary_trunk(base_messages)
    except SummaryTrunkError as exc:
        return (
            False,
            str(exc),
            (
                base_messages,
                context_continuation,
                current_epoch_checkpoint,
                epoch_count,
                compaction_deferred,
                usage_epoch,
                cumulative_usage,
                budget_new_tokens,
                previous_prompt_tokens,
                previous_usage_source,
                consecutive_compaction_deferrals,
                finalized,
                forced_finalization,
                finalization_grace_used,
                transcript,
            ),
        )
    raw_tail = [*legacy_tail, *copy.deepcopy(context_continuation)]
    rolling_gate = (
        config.rolling_compact and config.context_reuse and config.checkpoint_root is not None
    )
    raw_size = transcript_chars(raw_tail)
    if not force:
        if not rolling_gate:
            bounded = summarize_transcript(
                context_continuation,
                config.max_transcript_chars,
                max_messages=MAX_CONTEXT_MESSAGES,
            )
            if bounded == context_continuation:
                return (
                    False,
                    None,
                    (
                        base_messages,
                        context_continuation,
                        current_epoch_checkpoint,
                        epoch_count,
                        compaction_deferred,
                        usage_epoch,
                        cumulative_usage,
                        budget_new_tokens,
                        previous_prompt_tokens,
                        previous_usage_source,
                        consecutive_compaction_deferrals,
                        finalized,
                        forced_finalization,
                        finalization_grace_used,
                        transcript,
                    ),
                )
            context_continuation = bounded
            transcript = _sync_context_transcript(base_messages, context_continuation, transcript)
            return (
                True,
                None,
                (
                    base_messages,
                    context_continuation,
                    current_epoch_checkpoint,
                    epoch_count,
                    compaction_deferred,
                    usage_epoch,
                    cumulative_usage,
                    budget_new_tokens,
                    previous_prompt_tokens,
                    previous_usage_source,
                    consecutive_compaction_deferrals,
                    finalized,
                    forced_finalization,
                    finalization_grace_used,
                    transcript,
                ),
            )
        if not (
            raw_size > config.rolling_compact_threshold_high
            or len(trunk_messages) + len(raw_tail) >= MAX_CONTEXT_MESSAGES
        ):
            return (
                False,
                None,
                (
                    base_messages,
                    context_continuation,
                    current_epoch_checkpoint,
                    epoch_count,
                    compaction_deferred,
                    usage_epoch,
                    cumulative_usage,
                    budget_new_tokens,
                    previous_prompt_tokens,
                    previous_usage_source,
                    consecutive_compaction_deferrals,
                    finalized,
                    forced_finalization,
                    finalization_grace_used,
                    transcript,
                ),
            )
    elif not config.context_reuse or config.checkpoint_root is None:
        return (
            False,
            None,
            (
                base_messages,
                context_continuation,
                current_epoch_checkpoint,
                epoch_count,
                compaction_deferred,
                usage_epoch,
                cumulative_usage,
                budget_new_tokens,
                previous_prompt_tokens,
                previous_usage_source,
                consecutive_compaction_deferrals,
                finalized,
                forced_finalization,
                finalization_grace_used,
                transcript,
            ),
        )
    if not raw_tail:
        return (
            False,
            None,
            (
                base_messages,
                context_continuation,
                current_epoch_checkpoint,
                epoch_count,
                compaction_deferred,
                usage_epoch,
                cumulative_usage,
                budget_new_tokens,
                previous_prompt_tokens,
                previous_usage_source,
                consecutive_compaction_deferrals,
                finalized,
                forced_finalization,
                finalization_grace_used,
                transcript,
            ),
        )

    request_id = (
        run_request_id
        if isinstance(run_request_id, str) and run_request_id
        else make_request_id("run")
    )
    prior_epoch = epoch_count
    local_checkpoint = (
        current_epoch_checkpoint is not None
        and current_epoch_checkpoint.task_id == config.task_id
        and current_epoch_checkpoint.generation == config.generation
    )
    rollover_reason: str | None = None
    try:
        summary_through_turn = turn
        existing_entries = summary_entries(trunk_messages)
        if existing_entries:
            summary_through_turn = max(
                summary_through_turn,
                existing_entries[-1].through_turn + 1,
            )
        summary_prompt, expectation = build_summary_request(
            trunk_messages,
            [
                message for message in raw_tail
                if not (
                    message.get("role") == "user"
                    and isinstance(message.get("content"), str)
                    and message["content"].startswith("<cambium-loop-state>")
                )
            ],
            through_turn=summary_through_turn,
            summary_policy=(config.prompt_policy or {}).get("summary"),
        )
        summary_result: CallResult | None = None
        summary_entry: SummaryEntry | None = None
        deferred_reason: str | None = None
        for summary_attempt in range(2):
            sent_summary_prompt = summary_prompt
            provider_errors: list[ProviderError] = []
            if time.monotonic() >= wall_deadline:
                raise ContextForkError("wall hard deadline exceeded during summary flush")
            if time.monotonic() >= admission_deadline:
                return False, _WallPause(turn), continuation_state()
            remaining_wall_s = wall_deadline - time.monotonic()
            if remaining_wall_s <= 0:
                raise ContextForkError("wall hard deadline exceeded during summary flush")
            try:
                summary_caller = getattr(router, "summary_call", None)
                if callable(summary_caller):
                    assert summary_caller is not None
                    summary_result = await _call_provider(
                        cast(Callable[..., Any], summary_caller),
                        progress,
                        tier,
                        summary_prompt,
                        model=model,
                        budget_usd=budget_usd,
                        remaining_wall_s=remaining_wall_s,
                        admission_deadline=admission_deadline,
                        provider_errors=provider_errors,
                        # Summary entries are provider-neutral semantic state;
                        # unlike the agent transcript, they may be generated
                        # by a configured sibling when the pinned endpoint is
                        # unavailable.
                        allow_model_substitution=True,
                    )
                else:
                    summary_result = await _call_provider(
                        router.call,
                        progress,
                        tier,
                        summary_prompt,
                        model=model,
                        budget_usd=budget_usd,
                        remaining_wall_s=remaining_wall_s,
                        admission_deadline=admission_deadline,
                        provider_errors=provider_errors,
                        allow_model_substitution=True,
                    )
            except Exception as exc:
                failure_events = attempt_failure_usage_events(
                    provider_errors,
                    turn=turn,
                    router=router,
                    prompt=sent_summary_prompt,
                    call_kind="summary",
                )
                if not failure_events:
                    failure_events = [
                        failure_usage_event(
                            exc,
                            turn=turn,
                            model=model,
                            router=router,
                            prompt=sent_summary_prompt,
                            call_kind="summary",
                        )
                    ]
                if writer is not None:
                    for failure_event in failure_events:
                        await _emit_usage_event(
                            writer,
                            config,
                            failure_event,
                            epoch=usage_epoch,
                            fork_of=usage_fork_of,
                        )
                if time.monotonic() >= wall_deadline:
                    raise ContextForkError(
                        "wall hard deadline exceeded during summary flush"
                    ) from exc
                if time.monotonic() >= admission_deadline:
                    return False, _WallPause(turn), continuation_state()
                content_flagged = is_content_flagged(exc)
                if content_flagged and summary_attempt == 0:
                    continue
                if content_flagged:
                    raise ContextForkError("summary flagged by provider content filter") from exc
                detail = exc.__class__.__name__
                provider_error = exc.last_error if isinstance(exc, AllProvidersFailed) else exc
                if isinstance(provider_error, ProviderError):
                    inner = provider_error
                    inner_message = str(inner).strip() or "<no message>"
                    detail = (
                        f"{detail}: {inner.__class__.__name__}: "
                        f"{cap_utf8(inner_message, MAX_ENVELOPE_FIELD_CHARS)}"
                    )
                deferred_reason = f"summary provider call failed: {detail}"
                # Only ordinary folds may retain the unchanged raw range
                # after a transport failure. Mandatory semantic folds and
                # policy/quota/configuration failures remain fail-closed.
                if (
                    not force
                    and isinstance(provider_error, ProviderError)
                    and provider_error.outcome in (ProviderOutcome.TIMEOUT, ProviderOutcome.ERROR)
                    and (
                        provider_error.http_status is None
                        or provider_error.http_status == 408
                        or provider_error.http_status >= 500
                    )
                ):
                    break
                raise ContextForkError(deferred_reason) from exc
            if writer is not None:
                for failure_event in attempt_failure_usage_events(
                    provider_errors,
                    turn=turn,
                    router=router,
                    prompt=sent_summary_prompt,
                    call_kind="summary",
                ):
                    await _emit_usage_event(
                        writer,
                        config,
                        failure_event,
                        epoch=usage_epoch,
                        fork_of=usage_fork_of,
                    )
            try:
                if summary_result is None:  # narrowing aid: captured by closures below
                    raise ContextForkError("summary provider call returned no result")
                # A served call was paid for even when its content is about to
                # be rejected: validate, emit, and accumulate this attempt's
                # usage before the semantic parse, or a retried first
                # attempt's cost would never be recorded (conservation of
                # provider calls).
                bad_usage_fields = invalid_usage_fields(summary_result.usage)
                if bad_usage_fields:
                    raise ContextForkError("summary usage contains invalid token counts")
                if usage_total(summary_result.usage) is None:
                    raise ContextForkError("summary usage missing usable token counts")
                if writer is not None:
                    await _emit_usage_event(
                        writer,
                        config,
                        success_usage_event(
                            summary_result,
                            turn,
                            prompt=sent_summary_prompt,
                            call_kind="summary",
                        ),
                        epoch=usage_epoch,
                        fork_of=usage_fork_of,
                    )
                cumulative_usage = accumulate_usage(cumulative_usage, summary_result.usage)
                summary_source = (summary_result.provider, summary_result.model)
                if previous_usage_source != summary_source:
                    previous_prompt_tokens = 0
                summary_charge, previous_prompt_tokens = usage_budget_charge(
                    summary_result.usage, previous_prompt_tokens
                )
                previous_usage_source = summary_source
                budget_new_tokens += summary_charge
                (
                    finalized,
                    forced_finalization,
                    finalization_grace_used,
                    context_continuation,
                    transcript,
                ) = _arm_finalization(
                    turn,
                    turn_limit=False,
                    base_messages=base_messages,
                    context_continuation=context_continuation,
                    transcript=transcript,
                    config=config,
                    budget_new_tokens=budget_new_tokens,
                    soft_cap=soft_cap,
                    finalized=finalized,
                    forced_finalization=forced_finalization,
                    finalization_grace_used=finalization_grace_used,
                )
                if (
                    finalization_cap is not None
                    and finalized
                    and budget_new_tokens > finalization_cap
                ):
                    raise ContextForkError(
                        phase_failure(
                            "token budget exceeded during summary flush", final_synthesis=True
                        )
                    )
                declared_summary_model = router.declared_model(summary_result.provider)
                if declared_summary_model and summary_result.model != declared_summary_model:
                    raise ContextForkError("summary response model mismatch")
                summary_entry = parse_summary_response(summary_result.content, expectation)
                break
            except SummaryTrunkError as exc:
                if isinstance(exc, InvalidVerbatimEvidence) and summary_result is not None:
                    evidence_content = summary_result.content
                    try:
                        original_response = json.loads(evidence_content)
                    except (json.JSONDecodeError, RecursionError):
                        original_response = None
                    original_evidence = (
                        original_response.get("verbatim_evidence")
                        if isinstance(original_response, dict)
                        else None
                    )
                    original_indices = (
                        list(range(len(original_evidence)))
                        if isinstance(original_evidence, list)
                        else []
                    )
                    omitted_indices: list[int] = []
                    evidence_error: SummaryTrunkError = exc
                    while isinstance(evidence_error, InvalidVerbatimEvidence):
                        if not 0 <= evidence_error.index < len(original_indices):
                            break
                        corrected_content = omit_verbatim_evidence_item(
                            evidence_content, evidence_error.index
                        )
                        if corrected_content is None:
                            break
                        omitted_indices.append(original_indices.pop(evidence_error.index))
                        evidence_content = corrected_content
                        try:
                            summary_entry = parse_summary_response(
                                evidence_content, expectation
                            )
                        except SummaryTrunkError as next_error:
                            evidence_error = next_error
                        else:
                            if writer is not None:
                                safe_omission = bounded_text(
                                    "summary_optional_evidence_omitted: "
                                    "field=verbatim_evidence; original_item_indices="
                                    + ",".join(map(str, omitted_indices))
                                    + "; reason=not present in raw tail",
                                    256,
                                )
                                await send(
                                    writer,
                                    {
                                        "type": "log",
                                        "task_id": config.task_id,
                                        "generation": config.generation,
                                        "message": safe_omission,
                                    },
                                )
                            break
                    if summary_entry is not None:
                        break
                    exc = evidence_error
                # Share the validator's allowlisted schema/rule diagnosis with
                # durable logging and the existing one-correction retry. Never
                # expose raw exception text or rejected model content.
                reason = summary_contract_reason(exc)
                safe_reason = bounded_text(reason, 256)
                if writer is not None:
                    await send(
                        writer,
                        {
                            "type": "log",
                            "task_id": config.task_id,
                            "generation": config.generation,
                            "message": f"summary_contract_failure: attempt={summary_attempt + 1}; "
                            f"{safe_reason}",
                        },
                    )
                if time.monotonic() >= wall_deadline:
                    raise ContextForkError(
                        "wall hard deadline exceeded during summary flush"
                    ) from exc
                if time.monotonic() >= admission_deadline:
                    return False, _WallPause(turn), continuation_state()
                if summary_attempt == 0:
                    summary_prompt = correct_summary_contract_prompt(summary_prompt, reason)
                    continue
                deferred_reason = safe_reason
                break
        if time.monotonic() >= wall_deadline:
            raise ContextForkError("wall hard deadline exceeded during summary flush")
        if summary_entry is None:
            assert deferred_reason is not None
            if force:
                # A semantic delegate cannot use the unflushed raw range.
                raise ContextForkError(deferred_reason)
            compaction_deferred = True
            consecutive_compaction_deferrals = min(
                consecutive_compaction_deferrals + 1, MAX_CONSECUTIVE_COMPACTION_DEFERRALS
            )
            should_pause = (
                consecutive_compaction_deferrals >= MAX_CONSECUTIVE_COMPACTION_DEFERRALS
                or len(trunk_messages) + len(raw_tail) >= MAX_CONTEXT_MESSAGES
            )
            checkpoint_turn = last_turn_checkpoint if last_turn_checkpoint is not None else turn
            state_ref = await asyncio.to_thread(
                _write_checkpoint_file,
                config,
                checkpoint_turn,
                transcript,
                cumulative_usage,
                outcome["commits_so_far"],
                compaction_deferred=True,
                consecutive_compaction_deferrals=consecutive_compaction_deferrals,
                suspension_reason="compaction" if should_pause else None,
                code_changed=code_changed,
                no_progress_actions=no_progress_actions,
                budget_new_tokens=budget_new_tokens,
                previous_prompt_tokens=previous_prompt_tokens,
                previous_usage_source=previous_usage_source,
            )
            pause = None
            if should_pause:
                if state_ref is None or config.checkpoint_root is None:
                    raise ContextForkError("compaction pause has no checkpoint")
                pause = _CompactionPause(
                    deferred_reason,
                    state_ref.relative_to(config.checkpoint_root).as_posix(),
                    checkpoint_turn,
                )
            if writer is not None:
                await _emit_compaction_deferred(
                    writer,
                    config,
                    request_id=request_id,
                    epoch=max(1, prior_epoch),
                    reason=deferred_reason,
                )
            return (
                False,
                pause,
                (
                    base_messages,
                    context_continuation,
                    current_epoch_checkpoint,
                    epoch_count,
                    compaction_deferred,
                    usage_epoch,
                    cumulative_usage,
                    budget_new_tokens,
                    previous_prompt_tokens,
                    previous_usage_source,
                    consecutive_compaction_deferrals,
                    finalized,
                    forced_finalization,
                    finalization_grace_used,
                    transcript,
                ),
            )
        new_trunk = append_summary_entry(trunk_messages, summary_entry)
        before_entries = summary_entries(new_trunk)
        before_tokens = summary_trunk_tokens(new_trunk)
        if config.cast_policy.rollover_due(len(before_entries), before_tokens):
            rolled_trunk, _projection, source_entries = rollover_summary_trunk(new_trunk)
            after_entries = summary_entries(rolled_trunk)
            after_tokens = summary_trunk_tokens(rolled_trunk)
            config.cast_policy.validate_rollover(
                before_segments=len(before_entries),
                before_tokens=before_tokens,
                after_segments=len(after_entries),
                after_tokens=after_tokens,
            )
            k0 = after_entries[0]
            await asyncio.to_thread(
                _write_cast_rollover_manifest,
                config,
                k0,
                source_entries,
            )
            new_trunk = rolled_trunk
            # K0 starts a new cache lineage. The next provider call must
            # account its complete prompt instead of subtracting the old
            # lineage's prompt length.
            previous_prompt_tokens = 0
            rollover_reason = "cast_k0_rollover"
            rotate_cache_identity = getattr(router, "rotate_cache_identity", None)
            if callable(rotate_cache_identity):
                rotate_cache_identity()
        # The summary result is provider-neutral semantic state.  Preserve
        # the coding route's cache affinity in the checkpoint instead of
        # persisting a sibling that only served this summary.  A concrete
        # router lease is authoritative; a prior checkpoint is the fallback
        # for resumed workers that have not made their first call yet.  When
        # neither exists, leave the provider unset rather than inventing a
        # coding pin from the summary provider.
        coding_lease = getattr(router, "provider_lease", None)
        coding_provider = getattr(coding_lease, "provider", None)
        coding_model = getattr(coding_lease, "model", None)
        coding_cache_identity = getattr(coding_lease, "cache_identity", "")
        if not isinstance(coding_cache_identity, str):
            coding_cache_identity = ""
        if not isinstance(coding_provider, str) or not coding_provider:
            coding_provider = None
        if not isinstance(coding_model, str) or not coding_model:
            coding_model = None
        if coding_provider is None and current_epoch_checkpoint is not None:
            prior_cache_key = current_epoch_checkpoint.cache_key
            prior_provider = prior_cache_key.provider
            if isinstance(prior_provider, str) and prior_provider:
                coding_provider = prior_provider
                if coding_model is None and isinstance(prior_cache_key.model, str):
                    coding_model = prior_cache_key.model
                if rollover_reason is None:
                    coding_cache_identity = prior_cache_key.cache_identity
        checkpoint_model = coding_model or model
        checkpoint_boundary = (
            provider_boundaries.get(coding_provider) if coding_provider is not None else None
        )
        checkpoint = await asyncio.to_thread(
            write_epoch_checkpoint,
            config,
            turn=turn,
            epoch=prior_epoch + 1,
            provider_messages=copy.deepcopy(new_trunk),
            continuation_suffix=[],
            admitted_child_task_ids=_resume_child_task_ids(raw_tail),
            provider=coding_provider,
            model=checkpoint_model,
            tools_sha256=sha256_hex(json.dumps(tools, sort_keys=True).encode("utf-8")),
            cache_identity=coding_cache_identity,
            provider_compat=provider_compat,
            provider_boundary=checkpoint_boundary,
            inherited_redacted=inherited_redacted,
            code_changed=code_changed,
            verified_after_change=verified_after_change,
            verification_failed=verification_failed,
            no_progress_actions=no_progress_actions,
            budget_new_tokens=budget_new_tokens,
            previous_prompt_tokens=previous_prompt_tokens,
            cumulative_usage=cumulative_usage,
            wall_deadline=absolute_wall_deadline,
        )
        if checkpoint is None:
            raise ContextForkError("summary flush has no checkpoint root")
        checkpoint = load_epoch_checkpoint(config, checkpoint.checkpoint_ref, expect_task_id=True)
    except Exception as exc:
        failure_reason = str(exc).strip() or exc.__class__.__name__
        failure_reason = cap_utf8(failure_reason, MAX_ENVELOPE_FIELD_CHARS)
        if writer is not None:
            await _emit_compaction_failed(
                writer,
                config,
                request_id=request_id,
                epoch=max(1, prior_epoch),
                reason=failure_reason,
            )
        return (
            False,
            failure_reason,
            (
                base_messages,
                context_continuation,
                current_epoch_checkpoint,
                epoch_count,
                compaction_deferred,
                usage_epoch,
                cumulative_usage,
                budget_new_tokens,
                previous_prompt_tokens,
                previous_usage_source,
                consecutive_compaction_deferrals,
                finalized,
                forced_finalization,
                finalization_grace_used,
                transcript,
            ),
        )

    # Publish only after durable checkpoint creation. Prior summary bytes
    # are shared verbatim; the raw tail disappears from the active prompt.
    # Continue with the live raw trunk held in memory. The checkpoint object
    # and its cache descriptor remain the validated persisted view.
    base_messages = tuple(copy.deepcopy(new_trunk))
    context_continuation = []
    current_epoch_checkpoint = checkpoint
    epoch_count = checkpoint.epoch
    usage_epoch = checkpoint.epoch
    compaction_deferred = False
    consecutive_compaction_deferrals = 0
    transcript = _sync_context_transcript(base_messages, context_continuation, transcript)
    if writer is not None:
        if local_checkpoint:
            await _emit_context_epoch_advanced(
                writer,
                config,
                request_id=request_id,
                checkpoint=checkpoint,
                folded_from_epoch=prior_epoch,
                reason=rollover_reason,
            )
        else:
            await _emit_context_checkpoint(
                writer,
                config,
                checkpoint,
                request_id=request_id,
            )
    return (
        True,
        None,
        (
            base_messages,
            context_continuation,
            current_epoch_checkpoint,
            epoch_count,
            compaction_deferred,
            usage_epoch,
            cumulative_usage,
            budget_new_tokens,
            previous_prompt_tokens,
            previous_usage_source,
            consecutive_compaction_deferrals,
            finalized,
            forced_finalization,
            finalization_grace_used,
            transcript,
        ),
    )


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
    if config.budget_window is not None:
        config = replace(config, max_turns=config.budget_window["turn_limit"])
    outcome: dict[str, Any] = {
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
    admission_deadline = wall_now_monotonic + max(0.0, absolute_wall_deadline - wall_now_epoch)
    hard_deadline = wall_now_monotonic + max(
        0.0, absolute_hard_wall_deadline - wall_now_epoch
    )
    cumulative_usage: dict[str, int] = {}
    budget_new_tokens = 0
    previous_prompt_tokens = 0
    previous_usage_source: tuple[str, str] | None = None
    soft_cap = (
        int(config.max_tokens * SOFT_TOKEN_CAP_RATIO) if config.max_tokens > 0 else None
    )
    finalization_cap = (
        config.max_tokens
        + max(
            FINAL_SYNTHESIS_MIN_HEADROOM_TOKENS,
            int(config.max_tokens * FINAL_SYNTHESIS_HEADROOM_RATIO),
        )
        if config.max_tokens > 0
        else None
    )
    finalized = False
    forced_finalization = False
    finalization_grace_used = False
    final_synthesis_call = False
    transcript: list[dict[str, Any]] = []
    tools = exposed_tool_schemas(config)
    repository, branch = _situation_git_identity(worktree)
    situation_events = _initial_situation_events(config, worktree, repository, branch, tools)
    lint_diag = LintDiag()
    budget_usd = fanout_budget_usd(config.fanout_config)
    progress_detector = ProgressDetector(
        config.progress_window,
    )
    no_progress_actions = 0
    verified_after_change = False
    verification_failed = False
    code_changed = False
    base_messages: tuple[dict[str, Any], ...] | None = None
    context_continuation: list[dict[str, Any]] = []
    continuation_suffix: list[dict[str, Any]] = []
    epoch_count = 0
    current_epoch_checkpoint: ContextCheckpoint | None = None
    compaction_deferred = False
    consecutive_compaction_deferrals = 0
    consecutive_invalid_actions = 0
    usage_epoch: int | None = None
    usage_fork_of: str | None = None
    first_turn = 1
    last_provider: str | None = None
    turn_checkpoint_resumed = False
    inherited_redacted = False
    last_turn_checkpoint: int | None = None
    provider_compat = provider_compat or {}
    provider_boundaries = provider_boundaries or {}

    async def suspended_budget_checkpoint(
        reason: str,
        completed_turn: int,
    ) -> dict[str, Any] | None:
        if stop.is_set():
            return _loop_result(
                outcome, "cancelled", None, completed_turn, cumulative_usage, transcript
            )
        if time.monotonic() >= wall_deadline:
            return _loop_result(
                outcome,
                "failed",
                "wall hard deadline exceeded",
                completed_turn,
                cumulative_usage,
                transcript,
            )
        if (
            writer is None
            or config.checkpoint_root is None
            or completed_turn <= 0
            or reason not in {"token_budget", "wall_clock"}
        ):
            return None
        commits_so_far = outcome.get("commits_so_far", [])
        if not isinstance(commits_so_far, list) or not all(
            isinstance(commit, str) for commit in commits_so_far
        ):
            return None
        path = await _persist_checkpoint(
            writer,
            config,
            completed_turn,
            transcript,
            cumulative_usage,
            commits_so_far,
            compaction_deferred=compaction_deferred,
            consecutive_compaction_deferrals=consecutive_compaction_deferrals,
            suspension_reason=reason,
            code_changed=code_changed,
            no_progress_actions=no_progress_actions,
            budget_new_tokens=budget_new_tokens,
            previous_prompt_tokens=previous_prompt_tokens,
            previous_usage_source=previous_usage_source,
        )
        if stop.is_set():
            return _loop_result(
                outcome, "cancelled", None, completed_turn, cumulative_usage, transcript
            )
        if time.monotonic() >= wall_deadline:
            return _loop_result(
                outcome,
                "failed",
                "wall hard deadline exceeded",
                completed_turn,
                cumulative_usage,
                transcript,
            )
        if path is None:
            return None
        checkpoint_ref = path.resolve().relative_to(config.checkpoint_root.resolve()).as_posix()
        return {
            **outcome,
            "status": TaskStatus.SUSPENDED.value,
            "failure_reason": None,
            "suspension_reason": reason,
            "checkpoint_ref": checkpoint_ref,
            "epoch": completed_turn,
            "turn": completed_turn,
            "usage": cumulative_usage,
            "transcript": transcript,
        }

    resume = config.resume
    standalone_resume = config.budget_window is None and resume is not None
    turn_checkpoint: dict[str, Any] | None = None
    try:
        resume_kind = (
            resume_checkpoint_kind(resume["checkpoint_ref"]) if resume is not None else None
        )
    except ContextForkError as exc:
        return _loop_result(
            outcome,
            "failed",
            f"context_resume_failed: {exc}",
            0,
            cumulative_usage,
            transcript,
        )
    if resume is not None and resume_kind == "turn":
        try:
            turn_checkpoint = load_turn_checkpoint(config, resume["checkpoint_ref"])
            if resume["epoch"] != turn_checkpoint["turn"]:
                raise ContextForkError("resume turn does not match checkpoint")
            current_hash = workspace_hash(worktree)
            if current_hash != turn_checkpoint["workspace_hash"]:
                raise ContextForkError("workspace hash does not match checkpoint")
            transcript = copy.deepcopy(turn_checkpoint["transcript"])
            cumulative_usage = dict(turn_checkpoint["usage"])
            checkpoint_budget_window = turn_checkpoint.get("budget_window")
            if config.fresh_budget_window or standalone_resume:
                # A budget-suspension resume gets a fresh window: cumulative
                # usage stays reported, but this invocation restarts its
                # new-token accounting from zero.
                budget_new_tokens = 0
                previous_prompt_tokens = 0
                previous_usage_source = None
                if config.max_turns > 0 and config.budget_window is None:
                    # Standalone resumes have no supervisor allocation id or
                    # absolute ceiling, so this invocation opens its own turn window.
                    config = replace(
                        config, max_turns=config.max_turns + turn_checkpoint["turn"]
                    )
            elif config.budget_window is not None:
                if (
                    checkpoint_budget_window is not None
                    and checkpoint_budget_window["id"] == config.budget_window["id"]
                ):
                    budget_new_tokens = checkpoint_budget_window["new_tokens"]
                    previous_prompt_tokens = checkpoint_budget_window["previous_prompt_tokens"]
                    source = checkpoint_budget_window["usage_source"]
                    previous_usage_source = tuple(source) if source is not None else None
                else:
                    budget_new_tokens = 0
                    previous_prompt_tokens = 0
                    previous_usage_source = None
            elif checkpoint_budget_window is not None:
                budget_new_tokens = checkpoint_budget_window["new_tokens"]
                previous_prompt_tokens = checkpoint_budget_window["previous_prompt_tokens"]
                source = checkpoint_budget_window["usage_source"]
                previous_usage_source = tuple(source) if source is not None else None
            elif turn_checkpoint.get("suspension_reason") in (
                "compaction",
                "turn_limit",
                "token_budget",
                "wall_clock",
            ):
                # Historical checkpoints do not carry active-window usage.
                budget_new_tokens = 0
                previous_prompt_tokens = 0
                previous_usage_source = None
            else:
                restored_total = usage_total(cumulative_usage)
                budget_new_tokens = restored_total if restored_total is not None else 0
                restored_prompt = usage_prompt_tokens(cumulative_usage)
                previous_prompt_tokens = (
                    restored_prompt if restored_prompt is not None else 0
                )
            code_changed = turn_checkpoint["code_changed"]
            progress_detector.restore(transcript)
            no_progress_actions = turn_checkpoint["no_progress_actions"]
            progress_detector.no_progress_actions = no_progress_actions
            outcome["no_progress_actions"] = no_progress_actions
            first_turn = turn_checkpoint["turn"] + 1
            last_turn_checkpoint = turn_checkpoint["turn"]
            turn_checkpoint_resumed = True
            _append_resume_situation_events(
                situation_events,
                config,
                resume["child_results"],
                resume["child_ids"],
            )
            for child_result in resume["child_results"]:
                transcript.append({"role": "user", "content": child_result_lines(child_result)})
            if resume["rejection_feedback"]:
                transcript.append({"role": "user", "content": resume["rejection_feedback"]})
            compaction_deferred = turn_checkpoint["compaction_deferred"]
            consecutive_compaction_deferrals = turn_checkpoint["consecutive_compaction_deferrals"]
            outcome["commits_so_far"] = turn_checkpoint["commits_so_far"]
        except ContextForkError as exc:
            return _loop_result(
                outcome,
                "failed",
                f"context_resume_failed: {exc}",
                0,
                cumulative_usage,
                transcript,
            )
    elif resume is not None:
        try:
            resume_checkpoint = load_epoch_checkpoint(
                config, resume["checkpoint_ref"], expect_task_id=True
            )
            if resume["epoch"] != resume_checkpoint.epoch:
                raise ContextForkError("resume epoch does not match checkpoint")
            inherited_redacted = resume_checkpoint.cache_key.redacted
            if resume_checkpoint.cache_key.redacted:
                # Its persisted text is safe for semantic continuation, but
                # its original provider prefix cannot be restored exactly.
                rotate_cache_identity = getattr(router, "rotate_cache_identity", None)
                if callable(rotate_cache_identity):
                    try:
                        rotate_cache_identity()
                    except (RuntimeError, ValueError) as exc:
                        raise ContextForkError(
                            f"redacted checkpoint cache lineage unavailable: {exc}"
                        ) from exc
            else:
                _bind_router_checkpoint_lineage(router, resume_checkpoint, config.task_id)
        except ContextForkError as exc:
            return _loop_result(
                outcome,
                "failed",
                f"context_resume_failed: {exc}",
                0,
                cumulative_usage,
                transcript,
            )
        current_epoch_checkpoint = resume_checkpoint
        base_messages = tuple(copy.deepcopy(resume_checkpoint.full_messages))
        context_continuation = [
            {"role": "user", "content": child_result_lines(child_result)}
            for child_result in resume["child_results"]
        ]
        if resume["child_results_truncated"]:
            context_continuation.append(
                {
                    "role": "user",
                    "content": "[note: some child results were truncated and omitted]",
                }
            )
        if resume["rejection_feedback"]:
            context_continuation.append({"role": "user", "content": resume["rejection_feedback"]})
        workspace_changed = resume["workspace_changed"]
        code_changed = resume_checkpoint.code_changed or workspace_changed
        verified_after_change = resume_checkpoint.verified_after_change and not workspace_changed
        verification_failed = False if workspace_changed else resume_checkpoint.verification_failed
        no_progress_actions = resume_checkpoint.no_progress_actions
        outcome["no_progress_actions"] = no_progress_actions
        progress_detector.restore(resume_checkpoint.full_messages)
        progress_detector.no_progress_actions = no_progress_actions
        fresh_resume = config.fresh_budget_window or standalone_resume
        budget_new_tokens = 0 if fresh_resume else resume_checkpoint.budget_new_tokens
        previous_prompt_tokens = 0 if fresh_resume else resume_checkpoint.previous_prompt_tokens
        resume_provider = resume_checkpoint.cache_key.provider
        if fresh_resume or resume_checkpoint.cache_key.redacted:
            # Do not charge this semantic continuation against the prior
            # provider-prefix baseline; exact cache reuse is unavailable.
            previous_prompt_tokens = 0
            previous_usage_source = None
        else:
            previous_usage_source = (
                (resume_provider, resume_checkpoint.cache_key.model)
                if isinstance(resume_provider, str) and resume_provider
                else None
            )
        cumulative_usage = dict(resume_checkpoint.cumulative_usage)
        # The worker invocation's RPC deadlines are fresh. Checkpoint timing is
        # historical evidence and never replaces these supervisor deadlines.
        if (
            fresh_resume
            and config.budget_window is None
            and config.max_turns > 0
        ):
            config = replace(
                config, max_turns=config.max_turns + resume_checkpoint.turn
            )
        first_turn = resume_checkpoint.turn + 1
        epoch_count = resume_checkpoint.epoch
        usage_epoch = resume_checkpoint.epoch
        transcript = _sync_context_transcript(base_messages, context_continuation, transcript)
        _append_resume_situation_events(
            situation_events,
            config,
            resume["child_results"],
            resume["child_ids"],
        )
    if config.max_turns > 0 and first_turn > config.max_turns:
        checkpoint_budget_window = (
            turn_checkpoint.get("budget_window") if turn_checkpoint is not None else None
        )
        window = config.budget_window
        if (
            turn_checkpoint_resumed
            and resume is not None
            and last_turn_checkpoint == config.max_turns
            and isinstance(checkpoint_budget_window, dict)
            and isinstance(window, dict)
            and checkpoint_budget_window.get("id") == window.get("id")
            and checkpoint_budget_window.get("turn_limit") == window.get("turn_limit")
            and window.get("turn_limit") == config.max_turns
        ):
            if stop.is_set():
                return _loop_result(
                    outcome,
                    "cancelled",
                    None,
                    last_turn_checkpoint,
                    cumulative_usage,
                    transcript,
                )
            if time.monotonic() >= hard_deadline:
                return _loop_result(
                    outcome,
                    "failed",
                    phase_failure("wall hard deadline exceeded", final_synthesis=False),
                    last_turn_checkpoint,
                    cumulative_usage,
                    transcript,
                )
            require_generation(worktree, config.generation)
            progress.turn = last_turn_checkpoint
            return {
                **_loop_result(
                    outcome,
                    TaskStatus.SUSPENDED.value,
                    None,
                    last_turn_checkpoint,
                    cumulative_usage,
                    transcript,
                ),
                "suspension_reason": "turn_limit",
                "checkpoint_ref": resume["checkpoint_ref"],
                "epoch": last_turn_checkpoint,
            }
        return _loop_result(
            outcome,
            "failed",
            "turn limit exhausted without a matching resumable checkpoint",
            last_turn_checkpoint or first_turn - 1,
            cumulative_usage,
            transcript,
        )
    required_context_mode = config.required_context_mode
    # A resumed task has already loaded its own checkpoint.  The supervisor
    # removes the admission-only fork descriptor before restarting it, so the
    # one-shot required mode must not reject that valid continuation.
    if resume is None and required_context_mode == "trunk" and config.context_fork is None:
        return _loop_result(
            outcome,
            "failed",
            "required context_mode=trunk unavailable: context_fork is missing",
            0,
            cumulative_usage,
            transcript,
        )
    if resume is None and required_context_mode == "semantic" and config.summary_trunk_ref is None:
        return _loop_result(
            outcome,
            "failed",
            "required context_mode=semantic unavailable: summary_trunk_ref is missing",
            0,
            cumulative_usage,
            transcript,
        )

    if (
        resume is None
        and config.context_fork is not None
        and required_context_mode
        in {
            None,
            "trunk",
        }
    ):
        fork_messages, fork_skip = resolve_fork_prefix(config, tools, model)
        if required_context_mode == "trunk" and fork_skip is not None:
            return _loop_result(
                outcome,
                "failed",
                f"required context_mode=trunk unavailable: {fork_skip}",
                0,
                cumulative_usage,
                transcript,
            )
        if fork_messages is not None:
            try:
                fork_checkpoint = load_epoch_checkpoint(
                    config, config.context_fork["checkpoint_ref"], expect_task_id=False
                )
            except ContextForkError as exc:  # pragma: no cover - already validated
                fork_skip = str(exc)
            else:
                try:
                    _bind_router_checkpoint_lineage(router, fork_checkpoint, config.task_id)
                except ContextForkError as exc:
                    fork_skip = str(exc)
                else:
                    current_epoch_checkpoint = fork_checkpoint
                    base_messages = tuple(copy.deepcopy(fork_checkpoint.full_messages))
                    context_continuation = [copy.deepcopy(fork_messages[-1])]
                    epoch_count = fork_checkpoint.epoch
                    usage_epoch = fork_checkpoint.epoch
                    usage_fork_of = fork_checkpoint.checkpoint_ref
                    transcript = _sync_context_transcript(
                        base_messages, context_continuation, transcript
                    )
        if required_context_mode == "trunk" and fork_skip is not None:
            return _loop_result(
                outcome,
                "failed",
                f"required context_mode=trunk unavailable: {fork_skip}",
                0,
                cumulative_usage,
                transcript,
            )
        if fork_skip is not None and writer is not None:
            await send(
                writer,
                {
                    "type": "context_fork_skipped",
                    "request_id": run_request_id,
                    "task_id": config.task_id,
                    "generation": config.generation,
                    "reason": fork_skip,
                },
            )

    if (
        resume is None
        and base_messages is None
        and config.summary_trunk_ref is not None
        and required_context_mode != "fresh"
    ):
        try:
            semantic_checkpoint = load_epoch_checkpoint(
                config, config.summary_trunk_ref, expect_task_id=False
            )
            # Semantic summaries are provider-neutral context.  The loader
            # returns the persisted checkpoint, so a fitted (non-exact)
            # checkpoint can still contribute its summary entries.  Exact
            # cache-compatible forks remain rejected above.
            summaries = semantic_summary_messages(semantic_checkpoint.full_messages)
            semantic_prompt = build_agent_prompt(
                config.task,
                tools,
                summaries,
                model_identity,
                parent_envelope=config.parent_envelope,
                prompt_policy=config.prompt_policy,
            )
            semantic_trunk, semantic_tail = partition_summary_trunk(semantic_prompt["messages"])
            base_messages = tuple(copy.deepcopy(semantic_trunk))
            context_continuation = copy.deepcopy(semantic_tail)
            epoch_count = semantic_checkpoint.epoch
            usage_epoch = semantic_checkpoint.epoch
            usage_fork_of = config.summary_trunk_ref
            transcript = _sync_context_transcript(base_messages, context_continuation, transcript)
        except (ContextForkError, SummaryTrunkError) as exc:
            if required_context_mode == "semantic":
                return _loop_result(
                    outcome,
                    "failed",
                    f"required context_mode=semantic unavailable: {exc}",
                    0,
                    cumulative_usage,
                    transcript,
                )
            if writer is not None:
                await send(
                    writer,
                    {
                        "type": "context_fork_skipped",
                        "request_id": run_request_id,
                        "task_id": config.task_id,
                        "generation": config.generation,
                        "reason": f"semantic summary reuse failed: {exc}",
                    },
                )

    # The main agent starts in trunk mode too. The stable head is frozen once;
    # later summaries extend it and the raw working tail remains separate.
    if (
        base_messages is None
        and not turn_checkpoint_resumed
        and config.context_reuse
        and config.checkpoint_root is not None
    ):
        initial_prompt = build_agent_prompt(
            config.task,
            tools,
            [],
            model_identity,
            parent_envelope=config.parent_envelope,
            prompt_policy=config.prompt_policy,
        )
        initial_trunk, initial_tail = partition_summary_trunk(initial_prompt["messages"])
        base_messages = tuple(copy.deepcopy(initial_trunk))
        context_continuation = copy.deepcopy(initial_tail)
        transcript = _sync_context_transcript(base_messages, context_continuation, transcript)

    wall_deadline = hard_deadline
    # A deferred turn checkpoint owns the whole raw range. Restore it before
    # the first call, rather than truncating it through the legacy prompt path.
    base_messages, context_continuation, transcript = await _maybe_restore_turn_context(
        turn_checkpoint_resumed=turn_checkpoint_resumed,
        compaction_deferred=compaction_deferred,
        base_messages=base_messages,
        context_continuation=context_continuation,
        transcript=transcript,
        config=config,
        tools=tools,
        model_identity=model_identity,
    )
    if turn_checkpoint_resumed and compaction_deferred:
        # Turn checkpoints do not carry an exact cache descriptor. Never
        # relabel their persisted text as an exact fork.
        inherited_redacted = True
    try:
        # ``max_turns`` is a hard provider-call limit unless zero requests
        # an unbounded turn count. Finalization must fit within the same
        # bounded turns when a positive limit is configured.
        turn_range = (
            count(first_turn)
            if config.max_turns == 0
            else range(first_turn, config.max_turns + 1)
        )
        for turn in turn_range:
            progress.turn = turn
            progress.status = "working"
            final_synthesis_call = finalized
            # Messages learned only after the provider response (notably the
            # serving-provider fallback correction) are absent from
            # ``sent_prompt``. Preserve them in any checkpoint created from
            # that prompt so exact children/resume never inherit stale routing
            # context after a turn-checkpoint restart.
            post_call_messages: list[dict[str, Any]] = []
            if stop.is_set():
                return _loop_result(
                    outcome, "cancelled", None, turn - 1, cumulative_usage, transcript
                )
            if config.max_tokens > 0 and budget_new_tokens >= config.max_tokens:
                paused = await suspended_budget_checkpoint(
                    "token_budget", last_turn_checkpoint or turn - 1
                )
                if paused is not None:
                    return paused
                return _loop_result(
                    outcome,
                    "failed",
                    "token budget exhausted without a resumable checkpoint",
                    turn - 1,
                    cumulative_usage,
                    transcript,
                )
            if time.monotonic() >= wall_deadline:
                return _loop_result(
                    outcome,
                    "failed",
                    phase_failure(
                        "wall hard deadline exceeded", final_synthesis=final_synthesis_call
                    ),
                    turn - 1,
                    cumulative_usage,
                    transcript,
                )
            if time.monotonic() >= admission_deadline:
                paused = await suspended_budget_checkpoint(
                    "wall_clock", last_turn_checkpoint or turn - 1
                )
                if paused is not None:
                    return paused
                return _loop_result(
                    outcome,
                    "failed",
                    phase_failure(
                        "wall admission deadline exceeded", final_synthesis=final_synthesis_call
                    ),
                    turn - 1,
                    cumulative_usage,
                    transcript,
                )
            require_generation(worktree, config.generation)
            if base_messages is None:
                bounded_transcript = summarize_transcript(
                    transcript, config.max_transcript_chars
                )
                if bounded_transcript != transcript:
                    progress_detector.clear_read_evidence()
                transcript = bounded_transcript
            else:
                if finalized:
                    context_continuation, transcript = _drop_finalization_directive(
                        context_continuation, transcript, base_messages
                    )
                # The tuple is immutable and every message is deep-copied at
                # the prompt boundary. No later turn can rewrite the epoch
                # prefix in place.
                if config.context_reuse:
                    (
                        _folded,
                        compaction_failure,
                        (
                            base_messages,
                            context_continuation,
                            current_epoch_checkpoint,
                            epoch_count,
                            compaction_deferred,
                            usage_epoch,
                            cumulative_usage,
                            budget_new_tokens,
                            previous_prompt_tokens,
                            previous_usage_source,
                            consecutive_compaction_deferrals,
                            finalized,
                            forced_finalization,
                            finalization_grace_used,
                            transcript,
                        ),
                    ) = await _bound_context_continuation(
                        turn,
                        config=config,
                        router=router,
                        tier=tier,
                        model=model,
                        writer=writer,
                        progress=progress,
                        run_request_id=run_request_id,
                        outcome=outcome,
                        tools=tools,
                        budget_usd=budget_usd,
                        absolute_wall_deadline=absolute_wall_deadline,
                        admission_deadline=admission_deadline,
                        wall_deadline=wall_deadline,
                        base_messages=base_messages,
                        context_continuation=context_continuation,
                        current_epoch_checkpoint=current_epoch_checkpoint,
                        inherited_redacted=inherited_redacted,
                        epoch_count=epoch_count,
                        compaction_deferred=compaction_deferred,
                        consecutive_compaction_deferrals=consecutive_compaction_deferrals,
                        usage_epoch=usage_epoch,
                        usage_fork_of=usage_fork_of,
                        cumulative_usage=cumulative_usage,
                        budget_new_tokens=budget_new_tokens,
                        previous_prompt_tokens=previous_prompt_tokens,
                        previous_usage_source=previous_usage_source,
                        no_progress_actions=no_progress_actions,
                        code_changed=code_changed,
                        verified_after_change=verified_after_change,
                        verification_failed=verification_failed,
                        provider_compat=provider_compat,
                        provider_boundaries=provider_boundaries,
                        finalization_cap=finalization_cap,
                        soft_cap=soft_cap,
                        finalized=finalized,
                        forced_finalization=forced_finalization,
                        finalization_grace_used=finalization_grace_used,
                        last_turn_checkpoint=last_turn_checkpoint,
                        transcript=transcript,
                    )
                    if _folded:
                        progress_detector.clear_read_evidence()
                    if isinstance(compaction_failure, _CompactionPause):
                        return _loop_result(
                            {
                                **outcome,
                                "suspension_reason": "compaction",
                                "checkpoint_ref": compaction_failure.checkpoint_ref,
                                "epoch": compaction_failure.turn,
                                "summary": "Work preserved; compaction needs a valid summary.",
                            },
                            "suspended",
                            compaction_failure.reason,
                            compaction_failure.turn,
                            cumulative_usage,
                            transcript,
                        )
                    if isinstance(compaction_failure, _WallPause):
                        paused = await suspended_budget_checkpoint(
                            "wall_clock", last_turn_checkpoint or turn - 1
                        )
                        if paused is not None:
                            return paused
                        return _loop_result(
                            outcome,
                            "failed",
                            "wall admission deadline exceeded without a resumable checkpoint",
                            turn - 1,
                            cumulative_usage,
                            transcript,
                        )
                    if compaction_failure is not None:
                        return _loop_result(
                            outcome,
                            "failed",
                            phase_failure(
                                f"compaction_failed: {compaction_failure}",
                                final_synthesis=final_synthesis_call,
                            ),
                            turn - 1,
                            cumulative_usage,
                            transcript,
                        )
                if config.max_tokens > 0 and budget_new_tokens >= config.max_tokens:
                    paused = await suspended_budget_checkpoint(
                        "token_budget", last_turn_checkpoint or turn - 1
                    )
                    if paused is not None:
                        return paused
                    return _loop_result(
                        outcome,
                        "failed",
                        "token budget exhausted without a resumable checkpoint",
                        turn - 1,
                        cumulative_usage,
                        transcript,
                    )
                if finalized and not any(
                    message.get("content") == FINAL_SYNTHESIS_DIRECTIVE
                    for message in context_continuation
                ):
                    context_continuation, transcript = _append_context_message(
                        final_synthesis_message(),
                        base_messages,
                        context_continuation,
                        transcript,
                        config,
                    )
            (
                finalized,
                forced_finalization,
                finalization_grace_used,
                context_continuation,
                transcript,
            ) = _arm_finalization(
                turn,
                turn_limit=False,
                base_messages=base_messages,
                context_continuation=context_continuation,
                transcript=transcript,
                config=config,
                budget_new_tokens=budget_new_tokens,
                soft_cap=soft_cap,
                finalized=finalized,
                forced_finalization=forced_finalization,
                finalization_grace_used=finalization_grace_used,
            )
            if base_messages is None:
                prompt = build_agent_prompt(
                    config.task,
                    tools,
                    transcript,
                    model_identity,
                    parent_envelope=config.parent_envelope,
                    prompt_policy=config.prompt_policy,
                )
            else:
                prompt = fork_prompt(base_messages, context_continuation, tools)
            situation_state = _worker_situation_state(
                config=config,
                worktree=worktree,
                repository=repository,
                branch=branch,
                tools=tools,
                events=situation_events,
                model=model,
                last_provider=last_provider,
                turn=turn,
                epoch_count=epoch_count,
                current_epoch_checkpoint=current_epoch_checkpoint,
                base_messages=base_messages,
                context_continuation=context_continuation,
                wall_deadline=wall_deadline,
            )
            situation_frame = _situation_message(situation_state)["content"]
            situation_provenance = _situation_frame_provenance(
                situation_state, situation_frame
            )
            state_message = _context_state_message(
                code_changed=code_changed,
                verified_after_change=verified_after_change,
                verification_failed=verification_failed,
                no_progress_actions=no_progress_actions,
                budget_new_tokens=budget_new_tokens,
                previous_prompt_tokens=previous_prompt_tokens,
                turn=turn,
                context_epoch=epoch_count,
                max_tokens=config.max_tokens,
                situation_frame=situation_frame,
            )
            prompt["messages"].append(state_message)
            # Keep everything already sent until the raw range is folded.
            # Removing the old frame breaks Codex growing-prefix caching even
            # when the messages preceding that frame remain byte-identical.
            context_continuation, transcript = _append_context_message(
                state_message,
                base_messages,
                context_continuation,
                transcript,
                config,
            )
            final_synthesis_call = finalized
            # Keep the object handed to the router immutable for checkpointing.
            # A provider adapter is allowed to normalize its local request, but
            # the epoch must describe the exact object Cambium submitted.
            sent_prompt = copy.deepcopy(prompt)
            remaining_wall_s = wall_deadline - time.monotonic()
            if remaining_wall_s <= 0:
                return _loop_result(
                    outcome,
                    "failed",
                    phase_failure(
                        "wall hard deadline exceeded", final_synthesis=final_synthesis_call
                    ),
                    turn - 1,
                    cumulative_usage,
                    transcript,
                )
            if time.monotonic() >= admission_deadline:
                paused = await suspended_budget_checkpoint(
                    "wall_clock", last_turn_checkpoint or turn - 1
                )
                if paused is not None:
                    return paused
                return _loop_result(
                    outcome,
                    "failed",
                    "wall admission deadline exceeded without a resumable checkpoint",
                    turn - 1,
                    cumulative_usage,
                    transcript,
                )
            provider_errors: list[ProviderError] = []
            try:
                result = await _call_provider(
                    router.call,
                    progress,
                    tier,
                    prompt,
                    model=model,
                    budget_usd=budget_usd,
                    remaining_wall_s=remaining_wall_s,
                    admission_deadline=admission_deadline,
                    provider_errors=provider_errors,
                )
            except Exception as exc:
                failure_events = attempt_failure_usage_events(
                    provider_errors,
                    turn=turn,
                    router=router,
                    prompt=sent_prompt,
                    call_kind="agent",
                    situation_provenance=situation_provenance,
                )
                if not failure_events:
                    failure_events = [
                        failure_usage_event(
                            exc,
                            turn=turn,
                            model=model,
                            router=router,
                            prompt=sent_prompt,
                            call_kind="agent",
                            situation_provenance=situation_provenance,
                        )
                    ]
                budget_failure = (
                    soft_cap is not None
                    and final_synthesis_call
                    and budget_new_tokens >= soft_cap
                )
                wall_failure = time.monotonic() >= wall_deadline
                failure_reason = (
                    "wall hard deadline exceeded"
                    if wall_failure
                    else "token budget exceeded"
                    if budget_failure
                    else provider_call_failure_reason(exc)
                )
                if writer is not None:
                    for durable_failure in failure_events:
                        await _emit_usage_event(
                            writer,
                            config,
                            durable_failure,
                            epoch=usage_epoch,
                            fork_of=usage_fork_of,
                        )
                for durable_failure in failure_events:
                    _append_situation_event(
                        situation_events,
                        "usage_event",
                        config.task_id,
                        **durable_failure,
                    )
                if stop.is_set():
                    return _loop_result(
                        outcome, "cancelled", None, turn - 1, cumulative_usage, transcript
                    )
                if wall_failure:
                    return _loop_result(
                        outcome,
                        "failed",
                        phase_failure(failure_reason, final_synthesis=final_synthesis_call),
                        turn - 1,
                        cumulative_usage,
                        transcript,
                    )
                if time.monotonic() >= admission_deadline:
                    paused = await suspended_budget_checkpoint(
                        "wall_clock", last_turn_checkpoint or turn - 1
                    )
                    if paused is not None:
                        return paused
                    failure_reason = (
                        "wall admission deadline exceeded without a resumable checkpoint"
                    )
                return _loop_result(
                    outcome,
                    "failed",
                    phase_failure(failure_reason, final_synthesis=final_synthesis_call),
                    turn - 1,
                    cumulative_usage,
                    transcript,
                )
            declared_model = router.declared_model(result.provider)
            if declared_model and result.model != declared_model:
                return _loop_result(
                    outcome,
                    "failed",
                    phase_failure(
                        "provider response model mismatch",
                        final_synthesis=final_synthesis_call,
                    ),
                    turn - 1,
                    cumulative_usage,
                    transcript,
                )
            _bind_router_provider(router, result, config.task_id)
            fallback_origin = getattr(result, "fell_back_from", None)
            if isinstance(fallback_origin, str) and result.provider != last_provider:
                outcome["fell_back_from"] = fallback_origin
                outcome["model"] = result.model
                correction = {
                    "role": "user",
                    "content": bounded_text(
                        f"Note: the assigned provider was unavailable; the provider "
                        f"serving this turn is {result.provider}/{result.model}.",
                        MAX_OBSERVATION_BYTES,
                    ),
                }
                if base_messages is None:
                    transcript.append(correction)
                    post_call_messages.append(copy.deepcopy(correction))
                else:
                    context_continuation.append(correction)
                    transcript = _sync_context_transcript(
                        base_messages, context_continuation, transcript
                    )
            bad_usage_fields = invalid_usage_fields(result.usage)
            if bad_usage_fields:
                return _loop_result(
                    outcome,
                    "failed",
                    phase_failure(
                        "provider usage contains invalid token counts",
                        final_synthesis=final_synthesis_call,
                    ),
                    turn - 1,
                    cumulative_usage,
                    transcript,
                )
            total = usage_total(result.usage)
            if total is None:
                return _loop_result(
                    outcome,
                    "failed",
                    phase_failure(
                        "provider usage missing usable token counts",
                        final_synthesis=final_synthesis_call,
                    ),
                    turn - 1,
                    cumulative_usage,
                    transcript,
                )
            attempt_failure_events = attempt_failure_usage_events(
                provider_errors,
                turn=turn,
                router=router,
                prompt=sent_prompt,
                call_kind="agent",
                situation_provenance=situation_provenance,
            )
            if writer is not None:
                for failure_event in attempt_failure_events:
                    await _emit_usage_event(
                        writer,
                        config,
                        failure_event,
                        epoch=usage_epoch,
                        fork_of=usage_fork_of,
                    )
                await _emit_usage_event(
                    writer,
                    config,
                    success_usage_event(
                        result,
                        turn,
                        prompt=sent_prompt,
                        call_kind="agent",
                        situation_provenance=situation_provenance,
                    ),
                    epoch=usage_epoch,
                    fork_of=usage_fork_of,
                )
            for failure_event in attempt_failure_events:
                _append_situation_event(
                    situation_events,
                    "usage_event",
                    config.task_id,
                    **failure_event,
                )
            _record_situation_usage(
                situation_events,
                config,
                result,
                turn,
                situation_provenance=situation_provenance,
            )
            cumulative_usage = accumulate_usage(cumulative_usage, result.usage)
            usage_source = (result.provider, result.model)
            if previous_usage_source != usage_source:
                previous_prompt_tokens = 0
            usage_charge, previous_prompt_tokens = usage_budget_charge(
                result.usage, previous_prompt_tokens
            )
            previous_usage_source = usage_source
            budget_new_tokens += usage_charge
            if stop.is_set():
                return _loop_result(
                    outcome, "cancelled", None, turn - 1, cumulative_usage, transcript
                )
            last_provider = result.provider
            try:
                result, action = parse_provider_action(result)
            except ValueError as exc:
                response_content = result.content if isinstance(result.content, str) else ""
                assistant_content = bounded_text(response_content, MAX_ACTION_CONTENT_BYTES)
                if not assistant_content:
                    assistant_content = "[invalid action omitted]"
                invalid_messages = [
                    {"role": "assistant", "content": assistant_content},
                    {
                        "role": "user",
                        "content": bounded_text(
                            f"invalid action: {exc}. If native function tools are present, call "
                            "them through the native tool channel instead of writing a tool JSON "
                            "object. Otherwise return exactly one JSON object. Textual tool "
                            "actions use "
                            '{"calls":[{"name":"TOOL","arguments":{}}]}; put every tool '
                            "field inside arguments. Batch only independent work. JSON-escape "
                            "string values. For completion, use the native finish control when "
                            "present (summary and objective_met arguments); otherwise return "
                            f"exactly {FINISH_ACTION_EXAMPLE}, not a tool call or calls envelope. "
                            "No prose or markdown.",
                            MAX_OBSERVATION_BYTES,
                        ),
                    },
                ]
                phase = getattr(result, "assistant_phase", None)
                if phase in {"commentary", "final_answer"}:
                    invalid_messages[0]["phase"] = phase
                for invalid_message in invalid_messages:
                    context_continuation, transcript = _append_context_message(
                        invalid_message,
                        base_messages,
                        context_continuation,
                        transcript,
                        config,
                    )
                base_messages, context_continuation, transcript = await _maybe_restore_turn_context(
                    turn_checkpoint_resumed=turn_checkpoint_resumed,
                    compaction_deferred=compaction_deferred,
                    base_messages=base_messages,
                    context_continuation=context_continuation,
                    transcript=transcript,
                    config=config,
                    tools=tools,
                    model_identity=model_identity,
                )
                (
                    finalized,
                    forced_finalization,
                    finalization_grace_used,
                    context_continuation,
                    transcript,
                ) = _arm_finalization(
                    turn,
                    base_messages=base_messages,
                    context_continuation=context_continuation,
                    transcript=transcript,
                    config=config,
                    budget_new_tokens=budget_new_tokens,
                    soft_cap=soft_cap,
                    finalized=finalized,
                    forced_finalization=forced_finalization,
                    finalization_grace_used=finalization_grace_used,
                )
                consecutive_invalid_actions += 1
                _observe_progress(progress_detector, response_content)
                no_progress_actions = progress_detector.no_progress_actions
                outcome["no_progress_actions"] = no_progress_actions
                if writer is not None:
                    # Preserve the failed response and repair feedback too, not
                    # only the last valid tool call. This is existing history,
                    # not a new trace store or another model request.
                    await _persist_checkpoint(
                        writer,
                        config,
                        turn,
                        transcript,
                        cumulative_usage,
                        [],
                        compaction_deferred=compaction_deferred,
                        consecutive_compaction_deferrals=consecutive_compaction_deferrals,
                        code_changed=code_changed,
                        no_progress_actions=no_progress_actions,
                        budget_new_tokens=budget_new_tokens,
                        previous_prompt_tokens=previous_prompt_tokens,
                        previous_usage_source=previous_usage_source,
                    )
                    last_turn_checkpoint = turn
                    await send(
                        writer,
                        {
                            "type": "invalid_action",
                            "task_id": config.task_id,
                            "generation": config.generation,
                            "turn": turn,
                            "error": cap_utf8(str(exc), MAX_ENVELOPE_FIELD_CHARS),
                            "consecutive_invalid_actions": consecutive_invalid_actions,
                        },
                    )
                if consecutive_invalid_actions >= MAX_CONSECUTIVE_INVALID_ACTIONS:
                    return _loop_result(
                        outcome,
                        "failed",
                        f"agent emitted {consecutive_invalid_actions} consecutive invalid actions",
                        turn,
                        cumulative_usage,
                        transcript,
                    )
                if config.max_tokens > 0 and budget_new_tokens >= config.max_tokens:
                    paused = await suspended_budget_checkpoint("token_budget", turn)
                    if paused is not None:
                        return paused
                    return _loop_result(
                        outcome,
                        "failed",
                        "token budget exhausted without a resumable checkpoint",
                        turn,
                        cumulative_usage,
                        transcript,
                    )
                continue
            consecutive_invalid_actions = 0
            action_message = canonical_action_message(action)
            phase = getattr(result, "assistant_phase", None)
            if phase in {"commentary", "final_answer"}:
                action_message["phase"] = phase
            # Budget pressure is advice, not a finish-only tool gate. The
            # bounded loop and wall/token limits still own termination.
            tool_calls = action["calls"] if action["type"] == "tool_call" else []
            if action["type"] != "tool_call":
                _observe_progress(progress_detector, action=action)
                no_progress_actions = progress_detector.no_progress_actions
                outcome["no_progress_actions"] = no_progress_actions
            if action["type"] == "finish":
                if base_messages is None:
                    transcript.append(action_message)
                else:
                    context_continuation.append(action_message)
                    transcript = _sync_context_transcript(
                        base_messages, context_continuation, transcript
                    )
                base_messages, context_continuation, transcript = await _maybe_restore_turn_context(
                    turn_checkpoint_resumed=turn_checkpoint_resumed,
                    compaction_deferred=compaction_deferred,
                    base_messages=base_messages,
                    context_continuation=context_continuation,
                    transcript=transcript,
                    config=config,
                    tools=tools,
                    model_identity=model_identity,
                )
                response_text = action["summary"]
                summary_text = user_summary(response_text)
                if not action["objective_met"]:
                    incomplete = {
                        **outcome,
                        "summary": summary_text,
                        "response": response_text,
                        "terminal_action": _terminal_action_record(action),
                    }
                    reason = (
                        "forced finalization: investigation incomplete, no changes made"
                        if forced_finalization and not code_changed
                        else "finish declared objective_met=false"
                    )
                    return _loop_result(
                        incomplete,
                        "failed",
                        reason,
                        turn,
                        cumulative_usage,
                        transcript,
                    )
                # Tool exit status is evidence, not a proof of task correctness.
                # Keep it in the transcript; do not require a ritual shell call.
                if finalized:
                    context_continuation, transcript = _drop_finalization_directive(
                        context_continuation, transcript, base_messages
                    )

                # Finishing saves an exact checkpoint, not another paid summary.
                # The next consumer folds only if its working set needs it.
                terminal_provider = result.provider
                terminal_boundary = provider_boundaries.get(result.provider)
                terminal_compat = provider_compat
                terminal_messages = strip_finalization_directive(
                    copy.deepcopy(sent_prompt["messages"])
                )
                terminal_suffix = [
                    *copy.deepcopy(post_call_messages),
                    copy.deepcopy(action_message),
                ]
                if base_messages is not None:
                    terminal_messages = copy.deepcopy(list(base_messages))
                    terminal_suffix = copy.deepcopy(context_continuation)
                if config.context_reuse:
                    epoch_count += 1
                    terminal_epoch = {
                        "turn": turn,
                        "epoch": epoch_count,
                        "provider_messages": terminal_messages,
                        "continuation_suffix": terminal_suffix,
                        "provider": terminal_provider,
                        "model": result.model,
                        "cache_identity": _router_cache_identity(router),
                        "tools_sha256": sha256_hex(
                            json.dumps(tools, sort_keys=True).encode("utf-8")
                        ),
                        "provider_compat": terminal_compat,
                        "provider_boundary": terminal_boundary,
                        "inherited_redacted": inherited_redacted,
                        "code_changed": code_changed,
                        "verified_after_change": verified_after_change,
                        "verification_failed": verification_failed,
                        "no_progress_actions": no_progress_actions,
                        "budget_new_tokens": budget_new_tokens,
                        "previous_prompt_tokens": previous_prompt_tokens,
                        "cumulative_usage": cumulative_usage,
                        "wall_deadline": absolute_wall_deadline,
                    }
                    if defer_terminal_checkpoint:
                        outcome["_terminal_epoch"] = terminal_epoch
                    else:
                        terminal_checkpoint = await asyncio.to_thread(
                            write_epoch_checkpoint, config, **terminal_epoch
                        )
                        if terminal_checkpoint is not None and writer is not None:
                            await _emit_context_checkpoint(
                                writer,
                                config,
                                terminal_checkpoint,
                                request_id=run_request_id,
                            )
                return {
                    **outcome,
                    "status": "succeeded",
                    "summary": summary_text,
                    "response": response_text,
                    "terminal_action": _terminal_action_record(action),
                    "turn": turn,
                    "usage": cumulative_usage,
                    "provider": terminal_provider,
                    "latency_s": max(0.0, float(result.latency_s)),
                    "transcript": transcript,
                    "compaction_deferred": compaction_deferred,
                    "consecutive_compaction_deferrals": consecutive_compaction_deferrals,
                }
            if tool_calls:
                denials: list[str | None] = []
                for tool_call in tool_calls:
                    name = tool_call["name"]
                    arguments = tool_call["arguments"]
                    denial = permission_denied(name, arguments, config)
                    if denial is None and name == "run_shell" and not config.shell_permission:
                        denial = "permission_denied:shell"
                    denials.append(denial)
                if any(denial is not None for denial in denials):
                    if writer is not None:
                        for index, (call, denial) in enumerate(
                            zip(tool_calls, denials, strict=True)
                        ):
                            await _emit_tool_event(
                                writer,
                                config,
                                call["name"],
                                call["arguments"],
                                turn,
                                ToolResult(
                                    ok=False,
                                    error=denial or "batch contained a denied action",
                                ),
                                batch_index=index,
                            )
                    batch_messages: list[dict[str, Any]] = [action_message]
                    for call, denial in zip(tool_calls, denials, strict=True):
                        tool_result = ToolResult(
                            ok=False,
                            error=denial or "not executed: batch contained a denied action",
                        )
                        batch_messages.append(
                            {
                                "role": "user",
                                "content": tool_observation(call["name"], tool_result),
                            }
                        )
                    if base_messages is None:
                        transcript.extend(batch_messages)
                    else:
                        context_continuation.extend(copy.deepcopy(batch_messages))
                        transcript = _sync_context_transcript(
                            base_messages, context_continuation, transcript
                        )
                    if any(not is_evidence_read_call(call) for call in tool_calls):
                        _observe_progress(
                            progress_detector,
                            action=action,
                            tool_results=[
                                (
                                    call,
                                    False,
                                    denial or "not executed: batch contained a denied action",
                                )
                                for call, denial in zip(tool_calls, denials, strict=True)
                            ],
                        )
                        no_progress_actions = progress_detector.no_progress_actions
                        outcome["no_progress_actions"] = no_progress_actions
                    (
                        base_messages,
                        context_continuation,
                        transcript,
                ) = await _maybe_restore_turn_context(
                        turn_checkpoint_resumed=turn_checkpoint_resumed,
                        compaction_deferred=compaction_deferred,
                        base_messages=base_messages,
                        context_continuation=context_continuation,
                        transcript=transcript,
                        config=config,
                        tools=tools,
                        model_identity=model_identity,
                    )
                    (
                        finalized,
                        forced_finalization,
                        finalization_grace_used,
                        context_continuation,
                        transcript,
                    ) = _arm_finalization(
                        turn,
                        base_messages=base_messages,
                        context_continuation=context_continuation,
                        transcript=transcript,
                        config=config,
                        budget_new_tokens=budget_new_tokens,
                        soft_cap=soft_cap,
                        finalized=finalized,
                        forced_finalization=forced_finalization,
                        finalization_grace_used=finalization_grace_used,
                    )
                    if writer is not None and time.monotonic() < wall_deadline:
                        await _persist_checkpoint(
                            writer,
                            config,
                            turn,
                            transcript,
                            cumulative_usage,
                            [],
                            compaction_deferred=compaction_deferred,
                            consecutive_compaction_deferrals=consecutive_compaction_deferrals,
                            code_changed=code_changed,
                            no_progress_actions=no_progress_actions,
                            budget_new_tokens=budget_new_tokens,
                            previous_prompt_tokens=previous_prompt_tokens,
                            previous_usage_source=previous_usage_source,
                        )
                        last_turn_checkpoint = turn
                    if stop.is_set():
                        return _loop_result(
                            outcome, "cancelled", None, turn - 1, cumulative_usage, transcript
                        )
                    if time.monotonic() >= wall_deadline:
                        return _loop_result(
                            outcome,
                            "failed",
                            phase_failure(
                                "wall hard deadline exceeded",
                                final_synthesis=final_synthesis_call,
                            ),
                            turn,
                            cumulative_usage,
                            transcript,
                        )
                    if config.max_tokens > 0 and budget_new_tokens >= config.max_tokens:
                        paused = await suspended_budget_checkpoint("token_budget", turn)
                        if paused is not None:
                            return paused
                        return _loop_result(
                            outcome,
                            "failed",
                            "token budget exhausted without a resumable checkpoint",
                            turn,
                            cumulative_usage,
                            transcript,
                        )
                    if time.monotonic() >= admission_deadline:
                        paused = await suspended_budget_checkpoint("wall_clock", turn)
                        if paused is not None:
                            return paused
                        return _loop_result(
                            outcome,
                            "failed",
                            "wall admission deadline exceeded without a resumable checkpoint",
                            turn,
                            cumulative_usage,
                            transcript,
                        )
                    progress.tool = None
                    continue
                if stop.is_set():
                    return _loop_result(
                        outcome, "cancelled", None, turn - 1, cumulative_usage, transcript
                    )

                batch_results: list[tuple[str, dict[str, Any], ToolResult]] = []
                successful_delegate: dict[str, Any] | None = None
                batch_cancelled = False
                batch_deadline_exceeded = False
                parallel_shell_batch = len(tool_calls) > 1 and all(
                    is_parallel_shell_call(tool_call) for tool_call in tool_calls
                )
                if time.monotonic() >= wall_deadline:
                    batch_deadline_exceeded = True
                if not batch_deadline_exceeded and parallel_shell_batch:
                    progress.tool = f"parallel×{len(tool_calls)}"
                    with ToolContext(
                        worktree,
                        lint=lint_diag,
                        hard_deadline=wall_deadline,
                        policy=ToolPermissionPolicy(
                            shell=config.shell_permission,
                            network=config.network_permission,
                        ),
                        progress=None,
                    ) as ctx:
                        try:
                            if writer is not None and lifecycle_ack_waiters is not None:
                                for batch_index, tool_call in enumerate(tool_calls):
                                    await _await_tool_lifecycle_ack(
                                        writer,
                                        config,
                                        tool_call["name"],
                                        turn,
                                        batch_index,
                                        len(tool_calls),
                                        "started",
                                        lifecycle_ack_waiters,
                                    )
                            shell_results = await run_shell_batch(tool_calls, ctx)
                        finally:
                            progress.tool = None
                    for tool_call, tool_result in zip(tool_calls, shell_results, strict=True):
                        name = tool_call["name"]
                        arguments = tool_call["arguments"]
                        batch_results.append((name, arguments, tool_result))
                    verification_failed = any(not tool_result.ok for tool_result in shell_results)
                    verified_after_change = not verification_failed
                elif not batch_deadline_exceeded and not all(
                    tool_call["name"] in CONCURRENT_TOOL_NAMES for tool_call in tool_calls
                ):
                    for tool_call in tool_calls:
                        if stop.is_set():
                            batch_cancelled = True
                            progress.tool = None
                            break
                        if time.monotonic() >= wall_deadline:
                            batch_deadline_exceeded = True
                            progress.tool = None
                            break
                        name = tool_call["name"]
                        arguments = tool_call["arguments"]
                        progress.tool = name
                        progress_sink = (
                            _tool_progress_callback(writer, config, name, turn)
                            if writer is not None and name in {"run_shell", "git_op"}
                            else None
                        )
                        with ToolContext(
                            worktree,
                            lint=lint_diag,
                            hard_deadline=wall_deadline,
                            policy=ToolPermissionPolicy(
                                shell=config.shell_permission,
                                network=config.network_permission,
                            ),
                            progress=progress_sink,
                        ) as ctx:
                            try:
                                tool_result = await _run_tool_with_lifecycle(
                                    name,
                                    arguments,
                                    ctx,
                                    writer=writer,
                                    config=config,
                                    turn=turn,
                                    batch_index=len(batch_results),
                                    batch_size=len(tool_calls),
                                    ack_waiters=lifecycle_ack_waiters,
                                )
                            finally:
                                progress.tool = None
                                if progress_sink is not None:
                                    await cast(Any, progress_sink).flush()
                        if name == "delegate" and tool_result.ok:
                            successful_delegate = arguments
                            if writer is not None:
                                await _emit_delegated_child(
                                    writer, config, arguments, request_id=run_request_id
                                )
                        if tool_result.ok:
                            if name in ("write_file", "edit_file"):
                                code_changed = True
                                verified_after_change = False
                                verification_failed = False
                            elif name == "run_shell":
                                verified_after_change = True
                                verification_failed = False
                        elif name == "run_shell":
                            verification_failed = True
                            verified_after_change = False
                        batch_results.append((name, arguments, tool_result))
                elif not batch_deadline_exceeded:
                    progress.tool = (
                        tool_calls[0]["name"]
                        if len(tool_calls) == 1
                        else f"parallel×{len(tool_calls)}"
                    )
                    with ToolContext(
                        worktree,
                        lint=lint_diag,
                        hard_deadline=wall_deadline,
                        policy=ToolPermissionPolicy(
                            shell=config.shell_permission,
                            network=config.network_permission,
                        ),
                        progress=None,
                    ) as ctx:
                        try:
                            gathered = await asyncio.gather(
                                *(
                                    run_tool(tool_call["name"], tool_call["arguments"], ctx)
                                    for tool_call in tool_calls
                                ),
                                return_exceptions=True,
                            )
                        finally:
                            progress.tool = None
                    for tool_call, gathered_result in zip(tool_calls, gathered, strict=True):
                        name = tool_call["name"]
                        arguments = tool_call["arguments"]
                        if isinstance(gathered_result, asyncio.CancelledError):
                            raise gathered_result
                        if isinstance(gathered_result, Exception):
                            tool_result = ToolResult(
                                ok=False,
                                error=f"{name} failed: {gathered_result}",
                            )
                        else:
                            tool_result = cast(ToolResult, gathered_result)
                        batch_results.append((name, arguments, tool_result))

                batch_deadline_exceeded = batch_deadline_exceeded or any(
                    "hard wall deadline" in (tool_result.error or "")
                    for _, _, tool_result in batch_results
                )
                for batch_index, (name, _arguments, tool_result) in enumerate(batch_results):
                    _record_situation_tool(
                        situation_events,
                        config,
                        name,
                        tool_result,
                        turn,
                        batch_index=batch_index,
                    )
                batch_messages = [action_message]
                progress_tool_results: list[tuple[Mapping[str, Any], bool, str]] = []
                for name, _arguments, tool_result in batch_results:
                    observation_content = tool_observation(name, tool_result)
                    # Match restore(): evidence is the bounded observation the
                    # model sees, including its visible truncation/artifact data.
                    result_content = observation_content.partition("\n")[2]
                    progress_tool_results.append(
                        ({"name": name, "arguments": _arguments}, tool_result.ok, result_content)
                    )
                    observation = {"role": "user", "content": observation_content}
                    batch_messages.append(observation)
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
                continuation_suffix = [
                    *copy.deepcopy(post_call_messages),
                    *copy.deepcopy(batch_messages),
                ]
                if base_messages is None:
                    transcript.extend(batch_messages)
                else:
                    context_continuation.extend(copy.deepcopy(batch_messages))
                    transcript = _sync_context_transcript(
                        base_messages, context_continuation, transcript
                    )
                _observe_progress(
                    progress_detector,
                    action=action,
                    tool_results=progress_tool_results,
                )
                no_progress_actions = progress_detector.no_progress_actions
                outcome["no_progress_actions"] = no_progress_actions
                base_messages, context_continuation, transcript = await _maybe_restore_turn_context(
                    turn_checkpoint_resumed=turn_checkpoint_resumed,
                    compaction_deferred=compaction_deferred,
                    base_messages=base_messages,
                    context_continuation=context_continuation,
                    transcript=transcript,
                    config=config,
                    tools=tools,
                    model_identity=model_identity,
                )
                if progress_detector.repeated_evidence:
                    repeat_directive = (
                        REPEATED_EVIDENCE_FINALIZATION_DIRECTIVE
                        if _finalization_due(
                            turn, finalized, budget_new_tokens, soft_cap, config
                        )
                        else REPEATED_EVIDENCE_DIRECTIVE
                    )
                    context_continuation, transcript = _append_context_message(
                        {"role": "user", "content": repeat_directive},
                        base_messages,
                        context_continuation,
                        transcript,
                        config,
                    )
                    progress_detector.mark_repeat_warning_sent()
                (
                    finalized,
                    forced_finalization,
                    finalization_grace_used,
                    context_continuation,
                    transcript,
                ) = _arm_finalization(
                    turn,
                    base_messages=base_messages,
                    context_continuation=context_continuation,
                    transcript=transcript,
                    config=config,
                    budget_new_tokens=budget_new_tokens,
                    soft_cap=soft_cap,
                    finalized=finalized,
                    forced_finalization=forced_finalization,
                    finalization_grace_used=finalization_grace_used,
                )
                if writer is not None:
                    for batch_index, (name, arguments, tool_result) in enumerate(batch_results):
                        await _emit_tool_event(
                            writer,
                            config,
                            name,
                            arguments,
                            turn,
                            tool_result,
                            batch_index=batch_index,
                        )
                        await _finish_tool_lifecycle(
                            writer,
                            config,
                            name,
                            turn,
                            batch_index,
                            len(tool_calls),
                            tool_result,
                            lifecycle_ack_waiters,
                        )
                    batch_deadline_exceeded = batch_deadline_exceeded or (
                        time.monotonic() >= wall_deadline
                    )
                    if (batch_results or batch_cancelled) and not batch_deadline_exceeded:
                        await _persist_checkpoint(
                            writer,
                            config,
                            turn,
                            transcript,
                            cumulative_usage,
                            [],
                            compaction_deferred=compaction_deferred,
                            consecutive_compaction_deferrals=consecutive_compaction_deferrals,
                            code_changed=code_changed,
                            no_progress_actions=no_progress_actions,
                            budget_new_tokens=budget_new_tokens,
                            previous_prompt_tokens=previous_prompt_tokens,
                            previous_usage_source=previous_usage_source,
                        )
                        last_turn_checkpoint = turn
                        batch_deadline_exceeded = time.monotonic() >= wall_deadline
                else:
                    batch_deadline_exceeded = batch_deadline_exceeded or (
                        time.monotonic() >= wall_deadline
                    )
                if stop.is_set() or batch_cancelled:
                    return _loop_result(
                        outcome, "cancelled", None, turn - 1, cumulative_usage, transcript
                    )
                if batch_deadline_exceeded:
                    return _loop_result(
                        outcome,
                        "failed",
                        phase_failure(
                            "wall hard deadline exceeded", final_synthesis=final_synthesis_call
                        ),
                        turn,
                        cumulative_usage,
                        transcript,
                    )
                if config.max_tokens > 0 and budget_new_tokens >= config.max_tokens:
                    paused = await suspended_budget_checkpoint("token_budget", turn)
                    if paused is not None:
                        return paused
                    return _loop_result(
                        outcome,
                        "failed",
                        "token budget exhausted without a resumable checkpoint",
                        turn,
                        cumulative_usage,
                        transcript,
                    )
                if time.monotonic() >= admission_deadline:
                    paused = await suspended_budget_checkpoint("wall_clock", turn)
                    if paused is not None:
                        return paused
                    return _loop_result(
                        outcome,
                        "failed",
                        "wall admission deadline exceeded without a resumable checkpoint",
                        turn,
                        cumulative_usage,
                        transcript,
                    )
                if config.context_reuse and successful_delegate is not None and not finalized:
                    batch_checkpoint: ContextCheckpoint | None = None
                    batch_checkpoint_was_emitted = False
                    if (
                        base_messages is not None
                        and config.checkpoint_root is not None
                        and any(
                            name == "delegate"
                            and value.ok
                            and args["spec"]["context_mode"] == "semantic"
                            for name, args, value in batch_results
                        )
                    ):
                        pre_fold_checkpoint = current_epoch_checkpoint
                        (
                            _folded,
                            compaction_failure,
                            (
                                base_messages,
                                context_continuation,
                                current_epoch_checkpoint,
                                epoch_count,
                                compaction_deferred,
                                usage_epoch,
                                cumulative_usage,
                                budget_new_tokens,
                                previous_prompt_tokens,
                                previous_usage_source,
                                consecutive_compaction_deferrals,
                                finalized,
                                forced_finalization,
                                finalization_grace_used,
                                transcript,
                            ),
                        ) = await _bound_context_continuation(
                            turn,
                            force=True,
                            config=config,
                            router=router,
                            tier=tier,
                            model=model,
                            writer=writer,
                            progress=progress,
                            run_request_id=run_request_id,
                            outcome=outcome,
                            tools=tools,
                            budget_usd=budget_usd,
                            absolute_wall_deadline=absolute_wall_deadline,
                            admission_deadline=admission_deadline,
                            wall_deadline=wall_deadline,
                            base_messages=base_messages,
                            context_continuation=context_continuation,
                            current_epoch_checkpoint=current_epoch_checkpoint,
                            inherited_redacted=inherited_redacted,
                            epoch_count=epoch_count,
                            compaction_deferred=compaction_deferred,
                            consecutive_compaction_deferrals=consecutive_compaction_deferrals,
                            usage_epoch=usage_epoch,
                            usage_fork_of=usage_fork_of,
                            cumulative_usage=cumulative_usage,
                            budget_new_tokens=budget_new_tokens,
                            previous_prompt_tokens=previous_prompt_tokens,
                            previous_usage_source=previous_usage_source,
                            no_progress_actions=no_progress_actions,
                            code_changed=code_changed,
                            verified_after_change=verified_after_change,
                            verification_failed=verification_failed,
                            provider_compat=provider_compat,
                            provider_boundaries=provider_boundaries,
                            finalization_cap=finalization_cap,
                            soft_cap=soft_cap,
                            finalized=finalized,
                            forced_finalization=forced_finalization,
                            finalization_grace_used=finalization_grace_used,
                            last_turn_checkpoint=last_turn_checkpoint,
                            transcript=transcript,
                        )
                        if _folded:
                            progress_detector.clear_read_evidence()
                        if config.max_tokens > 0 and budget_new_tokens >= config.max_tokens:
                            paused = await suspended_budget_checkpoint("token_budget", turn)
                            if paused is not None:
                                return paused
                            return _loop_result(
                                outcome,
                                "failed",
                                "token budget exhausted without a resumable checkpoint",
                                turn,
                                cumulative_usage,
                                transcript,
                            )
                        if isinstance(compaction_failure, _WallPause):
                            paused = await suspended_budget_checkpoint("wall_clock", turn)
                            if paused is not None:
                                return paused
                            return _loop_result(
                                outcome,
                                "failed",
                                "wall admission deadline exceeded without a resumable checkpoint",
                                turn,
                                cumulative_usage,
                                transcript,
                            )
                        if compaction_failure is not None:
                            return _loop_result(
                                outcome,
                                "failed",
                                f"compaction_failed: {compaction_failure}",
                                turn,
                                cumulative_usage,
                                transcript,
                            )
                        if not _folded:
                            return _loop_result(
                                outcome,
                                "failed",
                                "compaction_failed: semantic delegate requires a new context "
                                "checkpoint",
                                turn,
                                cumulative_usage,
                                transcript,
                            )
                        batch_checkpoint = current_epoch_checkpoint
                        if batch_checkpoint is None or (
                            pre_fold_checkpoint is not None
                            and batch_checkpoint.checkpoint_ref
                            == pre_fold_checkpoint.checkpoint_ref
                        ):
                            return _loop_result(
                                outcome,
                                "failed",
                                "compaction_failed: semantic delegate requires a new context "
                                "checkpoint",
                                turn,
                                cumulative_usage,
                                transcript,
                            )
                        batch_checkpoint_was_emitted = True
                    if batch_checkpoint is None:
                        epoch_count += 1
                        if base_messages is None:
                            continuation_suffix = [
                                *continuation_suffix,
                                _context_state_message(
                                    code_changed=code_changed,
                                    verified_after_change=verified_after_change,
                                    verification_failed=verification_failed,
                                    no_progress_actions=no_progress_actions,
                                    budget_new_tokens=budget_new_tokens,
                                    previous_prompt_tokens=previous_prompt_tokens,
                                    turn=turn,
                                    context_epoch=epoch_count,
                                    max_tokens=config.max_tokens,
                                ),
                            ]
                        batch_checkpoint = await asyncio.to_thread(
                            write_epoch_checkpoint,
                            config,
                            turn=turn,
                            epoch=epoch_count,
                            provider_messages=copy.deepcopy(
                                list(base_messages)
                                if base_messages is not None
                                else sent_prompt["messages"]
                            ),
                            continuation_suffix=copy.deepcopy(
                                context_continuation
                                if base_messages is not None
                                else continuation_suffix
                            ),
                            provider=result.provider,
                            model=result.model,
                            tools_sha256=sha256_hex(
                                json.dumps(tools, sort_keys=True).encode("utf-8")
                            ),
                            cache_identity=_router_cache_identity(router),
                            provider_compat=provider_compat,
                            provider_boundary=provider_boundaries.get(result.provider),
                            inherited_redacted=inherited_redacted,
                            code_changed=code_changed,
                            verified_after_change=verified_after_change,
                            verification_failed=verification_failed,
                            no_progress_actions=no_progress_actions,
                            budget_new_tokens=budget_new_tokens,
                            previous_prompt_tokens=previous_prompt_tokens,
                            cumulative_usage=cumulative_usage,
                            wall_deadline=absolute_wall_deadline,
                        )
                    if batch_checkpoint is not None:
                        # The checkpoint event records whether persistence
                        # had to fit the content; exact fork/cache paths keep
                        # rejecting that flag independently.
                        if writer is not None and not batch_checkpoint_was_emitted:
                            await _emit_context_checkpoint(
                                writer, config, batch_checkpoint, request_id=run_request_id
                            )
                        return {
                            **outcome,
                            "status": TaskStatus.SUSPENDED.value,
                            "turn": turn,
                            "usage": cumulative_usage,
                            "provider": batch_checkpoint.cache_key.provider or result.provider,
                            "latency_s": max(0.0, float(result.latency_s)),
                            "transcript": transcript,
                            "epoch": batch_checkpoint.epoch,
                            "checkpoint_ref": batch_checkpoint.checkpoint_ref,
                            "compaction_deferred": compaction_deferred,
                            "consecutive_compaction_deferrals": consecutive_compaction_deferrals,
                        }
                continue

        if config.max_turns > 0:
            if writer is not None and config.checkpoint_root is not None:
                await _persist_checkpoint(
                    writer,
                    config,
                    turn,
                    transcript,
                    cumulative_usage,
                    outcome.get("commits_so_far", []),
                    compaction_deferred=compaction_deferred,
                    consecutive_compaction_deferrals=consecutive_compaction_deferrals,
                    suspension_reason="turn_limit",
                    code_changed=code_changed,
                    no_progress_actions=no_progress_actions,
                    budget_new_tokens=budget_new_tokens,
                    previous_prompt_tokens=previous_prompt_tokens,
                    previous_usage_source=previous_usage_source,
                )
                return {
                    **outcome,
                    "status": TaskStatus.SUSPENDED.value,
                    "failure_reason": None,
                    "suspension_reason": "turn_limit",
                    "checkpoint_ref": f"{safe_task_id(config.task_id)}/turn-{turn:03d}.json",
                    "epoch": turn,
                    "turn": turn,
                    "usage": cumulative_usage,
                    "transcript": transcript,
                }
            return _loop_result(
                outcome,
                "failed",
                f"no terminal action before turn limit ({config.max_turns})",
                progress.turn,
                cumulative_usage,
                transcript,
            )
        raise AssertionError("unbounded agent loop exited without a terminal condition")
    except ContextForkError as exc:
        reason = str(exc).strip() or "context continuation failed"
        return _loop_result(
            outcome,
            "failed",
            phase_failure(reason, final_synthesis=final_synthesis_call),
            progress.turn,
            cumulative_usage,
            transcript,
        )
    except GenerationFenceError as exc:
        return _loop_result(
            outcome, "failed", str(exc), progress.turn, cumulative_usage, transcript
        )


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
    provider_compat: dict[str, tuple[str, str | None]] = {}
    provider_boundaries: dict[str, dict[str, Any]] = {}
    consecutive_degradations = 0
    for _attempt in range(MAX_CONSECUTIVE_PROVIDER_BOUNDARY_DEGRADATIONS):
        try:
            configured_provider_path = provider_path()
            configured_providers = load_providers(configured_provider_path)
        except Exception as exc:
            consecutive_degradations += 1
            provider_compat = {}
            provider_boundaries = {}
            if writer is not None:
                await _emit_provider_boundary_degraded(writer, config, run, exc)
            if consecutive_degradations >= MAX_CONSECUTIVE_PROVIDER_BOUNDARY_DEGRADATIONS:
                return _loop_failure_outcome(
                    {
                        "status": "failed",
                        "failure_reason": "provider boundary degraded too many times",
                        "requires_commit": config.requires_commit,
                    }
                )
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
                    await _emit_provider_boundary_degraded(writer, config, run, exc)
                if consecutive_degradations >= MAX_CONSECUTIVE_PROVIDER_BOUNDARY_DEGRADATIONS:
                    return _loop_failure_outcome(
                        {
                            "status": "failed",
                            "failure_reason": "provider boundary degraded too many times",
                            "requires_commit": config.requires_commit,
                        }
                    )
                continue
            provider_compat[name] = compatibility
            provider_boundaries[name] = boundary
            consecutive_degradations = 0
        break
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
    outcome = await asyncio.to_thread(
        _finalize_worktree,
        run=run,
        config=config,
        worktree=worktree,
        generation=config.generation,
        worker_identity=worker_identity,
        stop=stop,
        loop_outcome=loop_outcome,
    )
    # ``stop`` may be set while the synchronous finalizer is staging or
    # committing.  Re-check before publishing the outcome so a cancellation
    # racing finalization can never become a successful terminal result.
    if stop.is_set() and outcome.get("status") == TaskStatus.SUCCEEDED.value:
        outcome["status"] = TaskStatus.CANCELLED.value
        outcome["failure_reason"] = "task cancelled during finalization"
    if loop_status == TaskStatus.SUSPENDED.value and outcome["status"] == "succeeded":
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
    if stop.is_set() and outcome.get("status") in {
        TaskStatus.SUCCEEDED.value,
        TaskStatus.SUSPENDED.value,
    }:
        outcome["status"] = TaskStatus.CANCELLED.value
        outcome["failure_reason"] = "task cancelled during finalization"
    final_checkpoint = outcome.pop("_checkpoint_path", None)
    terminal_checkpoint = outcome.pop("_context_checkpoint", None)
    if writer is not None and final_checkpoint is not None:
        await _emit_checkpoint(
            writer,
            config,
            loop_outcome.get("turn", 0),
            Path(final_checkpoint),
            outcome.get("commits", []),
        )
    if writer is not None and terminal_checkpoint is not None:
        await _emit_context_checkpoint(
            writer, config, terminal_checkpoint, request_id=run.get("request_id")
        )
    if stop.is_set() and outcome.get("status") in {
        TaskStatus.SUCCEEDED.value,
        TaskStatus.SUSPENDED.value,
    }:
        outcome["status"] = TaskStatus.CANCELLED.value
        outcome["failure_reason"] = "task cancelled before terminal result"
    return outcome


def _finalize_worktree(
    *,
    run: dict[str, Any],
    config: AgentConfig,
    worktree: Path,
    generation: int,
    worker_identity: str,
    stop: threading.Event,
    loop_outcome: dict[str, Any],
) -> dict[str, Any]:
    """Stage the agent's changed files (excluding ``.cambium/``) and make at
    most ONE fenced worker-owned commit with generation + identity trailers.
    A clean worktree succeeds as a no-op only when ``requires_commit`` is false
    and HEAD still resolves to the base commit; such a true no-op receives no
    empty commit and writes no ordinary final checkpoint. Returns the
    result-envelope shape: model summary +
    cumulative safe provider metadata.

    The commit message, envelope, state paths, and provider metadata are all
    worker-authored; no model-controlled value reaches any of them.
    """
    outcome: dict[str, Any] = {
        "status": "failed",
        "failure_reason": None,
        "requires_commit": config.requires_commit,
        "commits": [],
        "files_changed": [],
        "diff": "",
        "diff_truncated": False,
        "summary": loop_outcome.get("summary", "")[:MAX_SUMMARY_CHARS],
    }
    response = loop_outcome.get("response")
    if isinstance(response, str) and response:
        outcome["response"] = response
    provider_metadata = cumulative_provider_metadata(loop_outcome)
    if provider_metadata is not None:
        outcome["provider_metadata"] = provider_metadata
    terminal_action = loop_outcome.get("terminal_action")
    if isinstance(terminal_action, dict):
        outcome["terminal_action"] = dict(terminal_action)

    def _write_terminal_epoch() -> ContextCheckpoint | None:
        terminal_epoch = loop_outcome.get("_terminal_epoch")
        if not config.context_reuse or not isinstance(terminal_epoch, dict):
            return None
        return write_epoch_checkpoint(config, **terminal_epoch)

    try:
        if stop.is_set():
            outcome["status"] = "cancelled"
            return outcome
        require_generation(worktree, generation)
        scratch = Path(run["scratch_repo"]).resolve()
        base_commit = config.base_commit
        if not base_commit:
            rc, base, err = git("rev-parse", "main", cwd=scratch)
            if rc != 0:
                outcome["failure_reason"] = f"no main branch in scratch repo: {err}"
                return outcome
            base_commit = base
        rc, head_sha, err = git("rev-parse", "HEAD", cwd=worktree)
        if rc != 0:
            outcome["failure_reason"] = f"cannot resolve worktree HEAD: {err}"
            return outcome
        require_generation(worktree, generation)
        status_proc = subprocess.run(
            [
                "git",
                "-c",
                "core.hooksPath=/dev/null",
                "status",
                "--porcelain=v1",
                "--untracked-files=all",
                "-z",
            ],
            cwd=worktree,
            capture_output=True,
            text=True,
            env=scrub_environment(),
        )
        if status_proc.returncode != 0:
            outcome["failure_reason"] = f"git status failed: {status_proc.stderr.strip()}"
            return outcome
        changed: list[str] = []
        unstaged: list[str] = []
        records = iter(status_proc.stdout.split("\0"))
        for record in records:
            if not record:
                continue
            path = record[3:] if len(record) > 3 else ""
            paths = [path]
            if any(code in {"R", "C"} for code in record[:2]):
                paths.append(next(records, ""))
            excluded = any(
                item == ".cambium" or item.startswith(".cambium/") or is_cache_artifact_path(item)
                for item in paths
            )
            # Commit consumes the entire index, including paths skipped below.
            # Fail without resetting the index or deleting the worker's data.
            if excluded and record[0] not in {" ", "?"}:
                outcome["failure_reason"] = (
                    "worktree contains a staged excluded artifact; refusing to publish"
                )
                return outcome
            if not path or excluded:
                continue
            changed.append(path)
            # Already-staged deletions have no remaining path for git add.
            if record[1] != " ":
                unstaged.append(path)
        # A provider can commit directly (e.g. via permitted shell): HEAD then
        # no longer matches the base commit, whether or not the worktree is
        # dirty. Never publish such unfenced commits — the fenced-commit path
        # would stack a fenced commit on top of them and the supervisor would
        # merge both. Resolve the base once and require worktree HEAD to equal
        # it on every publish path.
        rc, resolved_base, err = git(
            "rev-parse", "--verify", f"{base_commit}^{{commit}}", cwd=worktree
        )
        if rc != 0:
            outcome["failure_reason"] = f"cannot resolve base_commit {base_commit}: {err}"
            return outcome
        if head_sha != resolved_base:
            outcome["failure_reason"] = (
                f"worktree HEAD {head_sha} advanced beyond base_commit "
                f"{resolved_base}; refusing to publish unverified changes"
            )
            return outcome
        workspace_differs = bool(changed)
        if not workspace_differs and config.requires_commit:
            for diff_args in (
                ("diff", "--quiet", resolved_base),
                ("diff", "--cached", "--quiet", resolved_base),
            ):
                diff_rc, _diff, diff_err = git(*diff_args, cwd=worktree)
                if diff_rc == 1:
                    workspace_differs = True
                elif diff_rc != 0:
                    outcome["failure_reason"] = (
                        f"git diff failed while checking base_commit: {diff_err}"
                    )
                    return outcome
        if not changed:
            if config.requires_commit:
                outcome["failure_reason"] = (
                    "requires_commit unmet"
                    if workspace_differs
                    else "requires_commit unmet: no changes"
                )
                return outcome
            require_generation(worktree, generation)
            terminal_checkpoint = _write_terminal_epoch()
            # True no-op: no ordinary final checkpoint is written. The summary
            # stays in the envelope, while context reuse still records the
            # terminal provider-turn boundary.
            outcome.update(
                status="succeeded",
                failure_reason=None,
                commits=[],
                files_changed=[],
                diff="",
                diff_truncated=False,
                summary=(loop_outcome.get("summary") or f"completed {config.task_id}")[
                    :MAX_SUMMARY_CHARS
                ],
            )
            if terminal_checkpoint is not None:
                outcome["_context_checkpoint"] = terminal_checkpoint
            return outcome
        for path in unstaged:
            require_generation(worktree, generation)
            rc, _out, err = fenced_git(worktree, generation, "add", "--", path, cwd=worktree)
            if rc != 0:
                outcome["failure_reason"] = (
                    "requires_commit unmet"
                    if config.requires_commit
                    else f"git add failed for {path}: {err}"
                )
                return outcome
        require_generation(worktree, generation)
        rc, _out, err = fenced_git(
            worktree,
            generation,
            "commit",
            "-m",
            f"cambium-agent: {config.task_id}",
            "-m",
            f"Cambium-Worker-Generation: {generation}\nCambium-Worker-Identity: {worker_identity}",
            cwd=worktree,
        )
        if rc != 0:
            outcome["failure_reason"] = (
                "requires_commit unmet" if config.requires_commit else f"commit failed: {err}"
            )
            return outcome
        sha_rc, sha, sha_err = git("rev-parse", "HEAD", cwd=worktree)
        if sha_rc != 0 or sha == resolved_base:
            outcome["failure_reason"] = (
                "requires_commit unmet"
                if config.requires_commit
                else f"cannot resolve committed HEAD: {sha_err}"
            )
            return outcome
        _rc, diff, _err = git("diff", f"{resolved_base}..HEAD", cwd=worktree)
        diff, diff_truncated = cap_diff(diff)
        require_generation(worktree, generation)
        final_checkpoint = _write_checkpoint_file(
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
        terminal_checkpoint = _write_terminal_epoch()
        outcome.update(
            status="succeeded",
            failure_reason=None,
            commits=[sha],
            files_changed=changed,
            diff=diff,
            diff_truncated=diff_truncated,
            summary=(loop_outcome.get("summary") or f"completed {config.task_id}")[
                :MAX_SUMMARY_CHARS
            ],
        )
        if final_checkpoint is not None:
            outcome["_checkpoint_path"] = str(final_checkpoint)
        if terminal_checkpoint is not None:
            outcome["_context_checkpoint"] = terminal_checkpoint
        return outcome
    except GenerationFenceError as exc:
        outcome["failure_reason"] = str(exc)
        return outcome
    except (OSError, subprocess.SubprocessError) as exc:
        outcome["failure_reason"] = f"task crashed: {exc}"
        return outcome


async def _heartbeat_loop(
    writer: asyncio.StreamWriter,
    task_id: str,
    generation: int,
    stop: threading.Event,
    progress: AgentProgress | None = None,
    interval_s: float = HEARTBEAT_INTERVAL_S,
) -> None:
    next_heartbeat = 0.0
    published_phase: str | None = None
    published_tail: str | None = None
    published_revision = 0
    published_progress: tuple[Any, ...] | None = None
    last_phase_emit = float("-inf")
    drain_ok = True
    while not stop.is_set():
        now = time.monotonic()
        heartbeat_due = now >= next_heartbeat
        progress_due = False
        provider = model = None
        cache_hit: bool | None = None
        tool = progress.tool if progress is not None else None
        if progress is not None:
            phase, tail, revision, provider, model, cache_hit = progress.phase_snapshot()
            visible_progress = (phase, tail, provider, model, cache_hit, tool)
            changed = visible_progress != published_progress
            repeated_phase_due = (
                phase is not None
                and revision > published_revision
                and now - last_phase_emit >= PHASE_HEARTBEAT_INTERVAL_S
            )
            progress_due = changed or repeated_phase_due
            if progress_due:
                published_progress = visible_progress
                published_phase, published_tail = phase, tail
                published_revision = revision
                last_phase_emit = now
        if not heartbeat_due and not progress_due:
            await asyncio.sleep(min(0.05, next_heartbeat - now))
            continue
        turn = progress.turn if progress is not None else 0
        status = progress.status if progress is not None else "working"
        heartbeat: dict[str, Any] = {
            "type": "heartbeat",
            "task_id": task_id,
            "generation": generation,
            "turn": turn,
            "tool": tool,
            "status": status,
            "monotonic_ms": _monotonic_ms(),
        }
        if published_phase is not None:
            heartbeat["phase"] = published_phase
            heartbeat["phase_revision"] = published_revision
            if published_tail:
                heartbeat["tail"] = published_tail
        if provider:
            heartbeat["provider"] = provider
        if model:
            heartbeat["model"] = model
        if type(cache_hit) is bool:
            heartbeat["provider_cache_hit"] = cache_hit
        write_message(writer, heartbeat)
        try:
            if drain_ok:
                # The only guarded drain: a backpressured transport pauses
                # the heartbeat at most once for this bound, then the loop
                # keeps writing without waiting. Never inside a tool's
                # timeout path.
                await asyncio.wait_for(writer.drain(), _HEARTBEAT_DRAIN_TIMEOUT_S)
        except (TimeoutError, OSError, ConnectionError):
            drain_ok = False
        if heartbeat_due:
            next_heartbeat = time.monotonic() + interval_s
        if stop.is_set():
            # Observed the stop flag right after this send: exit at the safe
            # point (between iterations) instead of starting another send.
            break
        # Sleep in short slices so stop is observed promptly even when the
        # configured interval is large; the send cadence stays ~interval_s.
        if heartbeat_due:
            await asyncio.sleep(min(0.05, max(0.0, next_heartbeat - time.monotonic())))


async def _emit_proposed_children(
    writer: asyncio.StreamWriter, run: dict[str, Any], task_id: str
) -> None:
    """Emit one ``propose_child`` wire message per declared child proposal.

    The proposal set is read from the run payload's ``proposed_children``
    (declared by the caller in the plan spec; deterministic, no model
    autonomy): each entry is ``{"child_task_id", "kind", "spec"}``. Every
    message carries a fresh ``request_id`` so the supervisor can correlate the
    resulting ``child_admitted`` / ``child_rejected`` events. Emitted after
    the task body finishes and before the result envelope, so the supervisor
    can admit children as soon as the parent's terminal envelope is known.

    A malformed proposal set is a plan-spec defect, not silently skippable:
    it raises :class:`ChildProposalError` so the task fails closed instead of
    dropping revisions.
    """
    proposals = run.get("proposed_children")
    if proposals is None:
        return
    if not isinstance(proposals, list):
        raise ChildProposalError(
            f"proposed_children must be a list, got {type(proposals).__name__}"
        )
    for index, proposal in enumerate(proposals):
        if not isinstance(proposal, dict):
            raise ChildProposalError(
                f"proposed_children[{index}] must be an object, got {type(proposal).__name__}"
            )
        child_task_id = proposal.get("child_task_id")
        kind = proposal.get("kind")
        child_spec = proposal.get("spec")
        if not isinstance(child_task_id, str) or not child_task_id:
            raise ChildProposalError(
                f"proposed_children[{index}].child_task_id must be a non-empty string"
            )
        if not isinstance(kind, str) or not kind:
            raise ChildProposalError(f"proposed_children[{index}].kind must be a non-empty string")
        if not isinstance(child_spec, dict):
            raise ChildProposalError(f"proposed_children[{index}].spec must be an object")
        await send(
            writer,
            {
                "type": "propose_child",
                "request_id": make_request_id("propose"),
                "parent_task_id": task_id,
                "child_task_id": child_task_id,
                "kind": kind,
                "spec": child_spec,
            },
        )


async def _emit_delegated_child(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    arguments: dict[str, Any],
    *,
    request_id: str | None = None,
) -> None:
    """Emit the ``propose_child`` wire message for one model ``delegate`` call.

    Mirrors ``_emit_proposed_children``'s message shape exactly (type,
    fresh ``request_id``, parent_task_id, child_task_id, kind, spec). The
    supervisor buffers the proposal per parent and validates/admits it at
    this task's terminal envelope; the tool result is emitted before this
    message so the model's observation stays bounded and independent.
    """
    await send(
        writer,
        {
            "type": "propose_child",
            "request_id": make_request_id("propose"),
            "parent_task_id": config.task_id,
            "child_task_id": arguments["child_task_id"],
            "kind": arguments["kind"],
            "spec": arguments["spec"],
        },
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
    """Run the task body with heartbeats; returns the terminal outcome."""
    started_at = time.time()
    run_rid = run["request_id"]
    progress = AgentProgress()

    hb = asyncio.create_task(
        _heartbeat_loop(writer, task_id, generation, stop, progress, config.heartbeat_interval_s)
    )
    cancellation_requested = False
    try:
        outcome = await do_work(
            run,
            stop,
            config=config,
            writer=writer,
            progress=progress,
            lifecycle_ack_waiters=lifecycle_ack_waiters,
        )
        cancellation_requested = bool(getattr(stop, "_cambium_cancel_requested", False))
    finally:
        stop.set()
        # Heartbeat stop: the write is enqueued synchronously and atomically,
        # but cancel() between the write and its drain could leave the next
        # (result) message written against a mid-drain heartbeat. Never cancel
        # mid-send: set the stop flag and let the loop observe it at its safe
        # point (after the in-flight send completes, before the next one).
        # A hard cancel is only a fallback if the loop fails to drain promptly.
        try:
            await asyncio.wait_for(hb, timeout=config.heartbeat_interval_s + 1.0)
        except (TimeoutError, asyncio.CancelledError):
            hb.cancel()
            try:
                await hb
            except asyncio.CancelledError:
                pass
    if cancellation_requested and outcome.get("status") in {
        TaskStatus.SUCCEEDED.value,
        TaskStatus.SUSPENDED.value,
    }:
        outcome["status"] = TaskStatus.CANCELLED.value
        outcome["failure_reason"] = "task cancelled before terminal result"
    outcome["request_id"] = run_rid
    outcome["task_id"] = task_id
    outcome["generation"] = generation
    outcome["requires_commit"] = config.requires_commit
    outcome["started_at"] = started_at
    outcome["ended_at"] = time.time()
    await _emit_proposed_children(writer, run, task_id)
    if _external_stop_requested(stop) and outcome.get("status") in {
        TaskStatus.SUCCEEDED.value,
        TaskStatus.SUSPENDED.value,
    }:
        outcome["status"] = TaskStatus.CANCELLED.value
        outcome["failure_reason"] = "task cancelled before terminal result"
    return outcome


def _exit_reason(status: str) -> str:
    return {
        "succeeded": "done",
        "failed": "failed",
        "cancelled": "cancelled",
        TaskStatus.SUSPENDED.value: "suspended",
    }.get(status, "failed")


def _bounded_result_strings(value: Any) -> list[str]:
    """Bound result list items before they cross the worker wire boundary."""
    if not isinstance(value, list | tuple):
        return []
    return [
        cap_utf8(item, MAX_ENVELOPE_FIELD_CHARS)
        for item in value[:MAX_ENVELOPE_ITEMS]
        if isinstance(item, str)
    ]


async def _emit_result_envelope(writer: asyncio.StreamWriter, outcome: dict[str, Any]) -> None:
    status = outcome["status"]
    raw_diff = outcome.get("diff", "")
    diff, diff_truncated = cap_diff(raw_diff) if isinstance(raw_diff, str) else ("", False)
    raw_summary = outcome.get("summary", "")
    summary = cap_utf8(raw_summary, MAX_SUMMARY_CHARS) if isinstance(raw_summary, str) else ""
    raw_failure_reason = outcome.get("failure_reason")
    failure_reason = (
        cap_utf8(raw_failure_reason, MAX_ENVELOPE_FIELD_CHARS)
        if isinstance(raw_failure_reason, str)
        else None
    )
    envelope = {
        "type": "result_envelope",
        "request_id": outcome["request_id"],
        "task_id": outcome["task_id"],
        "generation": outcome["generation"],
        "status": status,
        "exit_code": exit_code_for(status),
        "commits": _bounded_result_strings(outcome.get("commits", [])),
        "files_changed": _bounded_result_strings(outcome.get("files_changed", [])),
        "diff": diff,
        "diff_truncated": bool(outcome.get("diff_truncated", False)) or diff_truncated,
        "summary": summary,
        "failure_reason": failure_reason,
        "started_at": outcome.get("started_at"),
        "ended_at": outcome.get("ended_at"),
    }
    response_chunk_count = outcome.get("response_chunk_count")
    response_bytes = outcome.get("response_bytes")
    if (
        isinstance(response_chunk_count, int)
        and not isinstance(response_chunk_count, bool)
        and 0 < response_chunk_count <= MAX_RESPONSE_CHUNKS
        and isinstance(response_bytes, int)
        and not isinstance(response_bytes, bool)
        and 0 < response_bytes <= MAX_RESPONSE_TOTAL_BYTES
    ):
        envelope["response_chunk_count"] = response_chunk_count
        envelope["response_bytes"] = response_bytes
    if status == TaskStatus.SUSPENDED.value:
        epoch = outcome.get("epoch")
        checkpoint_ref = outcome.get("checkpoint_ref")
        if epoch is not None:
            envelope["epoch"] = epoch
        if checkpoint_ref is not None:
            envelope["checkpoint_ref"] = checkpoint_ref
        if outcome.get("suspension_reason") in {
            "compaction",
            "turn_limit",
            "token_budget",
            "wall_clock",
        }:
            envelope["suspension_reason"] = outcome["suspension_reason"]
    salvage_ref = outcome.get("salvage_ref")
    if isinstance(salvage_ref, str) and salvage_ref:
        envelope["salvage_ref"] = cap_utf8(salvage_ref, MAX_ENVELOPE_FIELD_CHARS)
    if status == TaskStatus.SUCCEEDED.value or "requires_commit" in outcome:
        envelope["requires_commit"] = bool(outcome.get("requires_commit", False))
    provider_metadata = outcome.get("provider_metadata")
    if isinstance(provider_metadata, dict):
        envelope["provider_metadata"] = provider_metadata
    terminal_action = outcome.get("terminal_action")
    if isinstance(terminal_action, Mapping):
        envelope["terminal_action"] = _terminal_action_record(terminal_action)
    await send(writer, envelope)


async def _emit_response_chunks(writer: asyncio.StreamWriter, outcome: dict[str, Any]) -> None:
    """Emit a finish response before its bounded terminal result envelope.

    Chunk identity is the run request plus task/generation fence.  Chunks are
    contiguous and zero-based; only the final chunk carries ``final=true``.
    The result envelope receives count/byte metadata after all chunks queue so
    the supervisor can reject gaps, duplicates, and incomplete responses.
    """
    response = outcome.get("response")
    if not isinstance(response, str) or not response:
        return
    chunks = split_response_chunks(response)
    if not chunks:
        return
    request_id = outcome.get("request_id")
    task_id = outcome.get("task_id")
    generation = outcome.get("generation")
    if not isinstance(request_id, str) or not request_id:
        raise ValueError("response chunk request_id is missing")
    if not isinstance(task_id, str) or not task_id:
        raise ValueError("response chunk task_id is missing")
    if isinstance(generation, bool) or not isinstance(generation, int) or generation <= 0:
        raise ValueError("response chunk generation is invalid")
    response_bytes = len(response.encode("utf-8"))
    for index, text in enumerate(chunks):
        await send(
            writer,
            {
                "type": "response_chunk",
                "task_id": task_id,
                "generation": generation,
                "request_id": request_id,
                "chunk_index": index,
                "text": text,
                "final": index == len(chunks) - 1,
            },
        )
    outcome["response_chunk_count"] = len(chunks)
    outcome["response_bytes"] = response_bytes


async def _emit_terminal_outcome(
    writer: asyncio.StreamWriter,
    outcome: dict[str, Any],
    *,
    stop: threading.Event | None = None,
) -> None:
    """Chunk a terminal response, then emit its bounded result envelope."""

    def _cancel_terminal_if_requested() -> None:
        if (
            stop is not None
            and _external_stop_requested(stop)
            and outcome.get("status") in {TaskStatus.SUCCEEDED.value, TaskStatus.SUSPENDED.value}
        ):
            outcome["status"] = TaskStatus.CANCELLED.value
            outcome["failure_reason"] = "task cancelled before terminal result"

    _cancel_terminal_if_requested()
    try:
        await _emit_response_chunks(writer, outcome)
    except (TypeError, ValueError) as exc:
        # A response that cannot be chunked must not cross the wire or
        # produce a false successful completion. Keep the bounded result
        # envelope and fail closed.
        outcome.pop("response", None)
        outcome.pop("response_chunk_count", None)
        outcome.pop("response_bytes", None)
        outcome["status"] = TaskStatus.FAILED.value
        outcome["failure_reason"] = f"response chunking failed: {exc}"
    _cancel_terminal_if_requested()
    await _emit_result_envelope(writer, outcome)


async def _await_on_shutdown(
    task: asyncio.Task[dict[str, Any]],
    task_id: str,
    generation: int,
    request_id: str | None,
) -> dict[str, Any]:
    """Wait for the active task and preserve its terminal shutdown outcome."""
    started_at = time.time()
    try:
        return await task
    except asyncio.CancelledError:
        failure_reason = "task cancelled during worker shutdown"
        status = TaskStatus.CANCELLED.value
    except Exception as exc:
        failure_reason = f"task failed during worker shutdown: {exc.__class__.__name__}"
        status = TaskStatus.FAILED.value
    return {
        "request_id": request_id,
        "task_id": task_id,
        "generation": generation,
        "status": status,
        "failure_reason": failure_reason,
        "started_at": started_at,
        "ended_at": time.time(),
    }


async def _send_ok(
    writer: asyncio.StreamWriter,
    msg: dict[str, Any],
    task_id: str,
    generation: int,
) -> None:
    await send(
        writer,
        {
            "type": "ok",
            "request_id": msg.get("request_id") if isinstance(msg, dict) else None,
            "task_id": task_id,
            "generation": generation,
            "monotonic_ms": _monotonic_ms(),
        },
    )


async def _send_pong(
    writer: asyncio.StreamWriter,
    msg: dict[str, Any],
    task_id: str,
    generation: int,
) -> None:
    await send(
        writer,
        {
            "type": "pong",
            "request_id": msg.get("request_id"),
            "task_id": task_id,
            "generation": generation,
            "monotonic_ms": _monotonic_ms(),
        },
    )


async def _fatal(writer: asyncio.StreamWriter, msg: Any, message: str) -> int:
    context = msg if isinstance(msg, dict) else {}
    await send(
        writer,
        {
            "type": "fatal_error",
            "request_id": context.get("request_id"),
            "task_id": context.get("task_id"),
            "generation": context.get("generation"),
            "error_type": "invalid_message",
            "message": message[:500],
            "recoverable": False,
        },
    )
    await send(
        writer,
        {
            "type": "exit_message",
            "task_id": context.get("task_id"),
            "generation": context.get("generation"),
            "reason": "fatal",
            "monotonic_ms": _monotonic_ms(),
        },
    )
    return 1


async def run(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> int:
    """The worker wire loop. Returns the process exit code."""
    init_timeout = env_float("CAMBIUM_INIT_TIMEOUT_S", INIT_TIMEOUT_S)
    idle_timeout = env_float("CAMBIUM_IDLE_TIMEOUT_S", IDLE_TIMEOUT_S)

    try:
        first = await asyncio.wait_for(read_message(reader), timeout=init_timeout)
    except TimeoutError:
        return await _fatal(writer, {}, "init timeout: no init message within deadline")
    except MessageTooLong:
        return await _fatal(writer, {}, "wire line exceeded the length cap")
    if first is None:
        return 1
    if not isinstance(first, dict) or first.get("type") != "init" or "request_id" not in first:
        return await _fatal(writer, first, "expected init as the first message")

    init_rid = first["request_id"]
    task_id = first.get("task_id", "unknown")
    generation = first.get("generation", 1)
    init_fanout_config = first.get("fanout_config")
    if isinstance(generation, bool) or not isinstance(generation, int) or generation <= 0:
        return await _fatal(writer, first, "init generation must be a positive integer")
    try:
        init_config = AgentConfig.from_init(first)
    except ValueError as exc:
        return await _fatal(writer, first, f"invalid init config: {exc}")
    await send(
        writer,
        {
            "type": "ready",
            "request_id": init_rid,
            "task_id": task_id,
            "pid": os.getpid(),
            "generation": generation,
            "proto": first.get("proto", PROTO),
            "monotonic_ms": _monotonic_ms(),
        },
    )
    # Worker-reuse opt-in (eval-3 ADOPT): when the init asks for it, the
    # worker stays alive after the task and waits for a rebind init on stdin
    # instead of exiting. The single-init exit behavior below is unchanged
    # when this flag is absent.
    worker_reuse = bool(first.get("worker_reuse"))

    current: asyncio.Task[dict[str, Any]] | None = None
    current_request_id: str | None = None
    lifecycle_ack_waiters: dict[tuple[str, str], asyncio.Future[dict[str, Any]]] = {}
    stop = threading.Event()

    while True:
        # The idle deadline only applies BETWEEN tasks: while a task runs the
        # supervisor sends no steering messages, and a slow model (e.g. max-
        # reasoning luna) can legitimately run far past the idle timeout. A
        # timeout mid-task would abort the run and exit "idle" with no result
        # envelope. With a task in flight the read simply waits.
        read_timeout = None if current is not None else idle_timeout
        read_task = asyncio.create_task(
            asyncio.wait_for(read_message(reader), timeout=read_timeout)
        )
        pending = {read_task}
        if current is not None:
            pending.add(current)
        done, _ = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)

        if current is not None and current in done:
            task = current
            current = None
            current_request_id = None
            ready_control: dict[str, Any] | None = None
            if read_task in done:
                try:
                    candidate = read_task.result()
                except BaseException:
                    candidate = None
                if isinstance(candidate, dict):
                    if candidate.get("type") == "tool_lifecycle_ack":
                        phase = candidate.get("phase")
                        tool_id = candidate.get("tool_id")
                        if not isinstance(phase, str) or not isinstance(tool_id, str):
                            return await _fatal(
                                writer,
                                candidate,
                                "malformed tool lifecycle acknowledgement",
                            )
                        waiter = lifecycle_ack_waiters.get((phase, tool_id))
                        if (
                            waiter is None
                            or candidate.get("task_id") != task_id
                            or candidate.get("generation") != generation
                        ):
                            return await _fatal(
                                writer,
                                candidate,
                                "unknown or stale tool lifecycle acknowledgement",
                            )
                        if not waiter.done():
                            waiter.set_result(candidate)
                    else:
                        ready_control = candidate
                    if _cancel_control_message(candidate):
                        # A control message and the task can complete in the
                        # same event-loop turn. Record cancellation before
                        # terminal serialization so success cannot win the
                        # race merely because ``current`` was checked first.
                        _request_stop(stop)
            read_task.cancel()
            try:
                await read_task
            except BaseException:
                pass
            try:
                outcome = task.result()
            except Exception as exc:
                return await _fatal(writer, {}, f"task crashed: {exc}")
            if ready_control is not None and ready_control.get("type") in {"cancel", "shutdown"}:
                await _send_ok(writer, ready_control, task_id, generation)
            # ``_run_task`` sets this event in its heartbeat cleanup even on a
            # normal success. ``_emit_terminal_outcome`` checks only the
            # explicit external-cancellation marker, so ordinary heartbeat
            # shutdown does not turn a successful task into a cancellation.
            await _emit_terminal_outcome(writer, outcome, stop=stop)
            if ready_control is not None and ready_control.get("type") == "shutdown":
                await send(
                    writer,
                    {
                        "type": "exit_message",
                        "task_id": outcome["task_id"],
                        "generation": outcome["generation"],
                        "reason": "shutdown",
                        "monotonic_ms": _monotonic_ms(),
                    },
                )
                return 0
            if not worker_reuse:
                await send(
                    writer,
                    {
                        "type": "exit_message",
                        "task_id": outcome["task_id"],
                        "generation": outcome["generation"],
                        "reason": _exit_reason(outcome["status"]),
                        "monotonic_ms": _monotonic_ms(),
                    },
                )
                return 0
            # Reuse path: report ready-for-reuse and loop back to read the
            # next init instead of exiting. All per-task state (agent loop,
            # transcript, tool state, LM clients) is rebuilt from the new
            # init's config on rebind.
            await send(
                writer,
                {
                    "type": "reuse_ready",
                    "task_id": outcome["task_id"],
                    "generation": outcome["generation"],
                    "pid": os.getpid(),
                    "monotonic_ms": _monotonic_ms(),
                },
            )
            continue

        try:
            msg = read_task.result()
        except TimeoutError:
            # No message from the supervisor within the idle deadline: the
            # supervisor is presumed gone. Abort any current task and exit
            # gracefully (documented in the module docstring).
            _request_stop(stop)
            if current is not None:
                task = current
                current = None
                try:
                    await task
                except BaseException:
                    pass
            await send(
                writer,
                {
                    "type": "exit_message",
                    "task_id": task_id,
                    "generation": generation,
                    "reason": "idle",
                    "monotonic_ms": _monotonic_ms(),
                },
            )
            return 0
        except MessageTooLong:
            return await _fatal(writer, {}, "wire line exceeded the length cap")
        except OSError as exc:
            return await _fatal(writer, {}, f"wire read failed: {exc}")

        if msg is None:
            if worker_reuse and current is None:
                # stdin closed while idle between tasks (supervisor closed the
                # pipe or exited): a pooled worker exits cleanly.
                return 0
            # stdin closed: no further requests can arrive.
            await send(
                writer,
                {
                    "type": "exit_message",
                    "task_id": task_id,
                    "generation": generation,
                    "reason": "crash",
                    "monotonic_ms": _monotonic_ms(),
                },
            )
            return 1

        mtype = msg.get("type") if isinstance(msg, dict) else None
        if mtype == "tool_lifecycle_ack":
            phase = msg.get("phase")
            tool_id = msg.get("tool_id")
            if not isinstance(phase, str) or not isinstance(tool_id, str):
                return await _fatal(writer, msg, "malformed tool lifecycle acknowledgement")
            waiter = lifecycle_ack_waiters.get((phase, tool_id))
            if (
                current is None
                or waiter is None
                or msg.get("task_id") != task_id
                or msg.get("generation") != generation
            ):
                return await _fatal(writer, msg, "unknown or stale tool lifecycle acknowledgement")
            if not waiter.done():
                waiter.set_result(msg)
            continue
        if mtype == "init":
            # Rebind: only a reuse-enabled worker accepts a second init. The
            # rebind re-sends the FULL init (worktree, spec, fanout_config,
            # assigned_provider, budgets, permissions), so every per-task
            # client is rebuilt from the new config; nothing is carried over.
            if not worker_reuse:
                return await _fatal(writer, msg, "init after init (reuse not enabled)")
            if current is not None:
                return await _fatal(writer, msg, "init while a task is already running")
            if "request_id" not in msg:
                return await _fatal(writer, msg, "init without a request_id")
            new_generation = msg.get("generation", 1)
            if (
                isinstance(new_generation, bool)
                or not isinstance(new_generation, int)
                or new_generation <= 0
            ):
                return await _fatal(writer, msg, "init generation must be a positive integer")
            try:
                new_config = AgentConfig.from_init(msg)
            except ValueError as exc:
                return await _fatal(writer, msg, f"invalid init config: {exc}")
            if new_config.worktree is not None:
                try:
                    os.chdir(new_config.worktree)
                except OSError as exc:
                    return await _fatal(writer, msg, f"worktree chdir failed: {exc}")
            first = msg
            init_rid = msg["request_id"]
            task_id = msg.get("task_id", "unknown")
            generation = new_generation
            init_fanout_config = msg.get("fanout_config")
            init_config = new_config
            worker_reuse = bool(msg.get("worker_reuse"))
            stop = threading.Event()
            lifecycle_ack_waiters = {}
            await send(
                writer,
                {
                    "type": "ready",
                    "request_id": init_rid,
                    "task_id": task_id,
                    "pid": os.getpid(),
                    "generation": generation,
                    "proto": msg.get("proto", PROTO),
                    "monotonic_ms": _monotonic_ms(),
                },
            )
            continue
        if mtype == "run_task":
            if current is not None:
                return await _fatal(writer, msg, "run_task while a task is already running")
            if "request_id" not in msg:
                return await _fatal(writer, msg, "run_task without a request_id")
            claimed_generation = msg.get("generation", generation)
            if claimed_generation != generation:
                return await _fatal(writer, msg, "run_task generation does not match init")
            msg = {**msg, "generation": generation}
            stop = threading.Event()
            task_run = dict(msg)
            if init_fanout_config is not None:
                # Provider configuration belongs to init. It is kept in the
                # worker's local task context and never sent back over IPC.
                task_run["fanout_config"] = init_fanout_config
            task_config = merge_task_config(init_config, first, task_run)
            current_request_id = msg["request_id"]
            current = asyncio.create_task(
                _run_task(
                    writer,
                    task_run,
                    task_id,
                    generation,
                    stop,
                    task_config,
                    lifecycle_ack_waiters,
                )
            )
        elif mtype == "check_health":
            await _send_ok(writer, msg, task_id, generation)
        elif mtype == "ping":
            await _send_pong(writer, msg, task_id, generation)
        elif mtype == "steer":
            payload = msg.get("payload") or {}
            # Structured parse: only an exact {"action": "cancel"} aborts.
            # Free text containing the word "cancel" must NOT abort.
            if isinstance(payload, dict) and payload.get("action") == "cancel":
                logger.info("steer: cancel requested")
                _request_stop(stop)
            else:
                logger.info("steer (v2.1 hook; continuing)")
        elif mtype == "cancel":
            logger.info("cancel: aborting current task")
            await _send_ok(writer, msg, task_id, generation)
            _request_stop(stop)
        elif mtype == "shutdown":
            await _send_ok(writer, msg, task_id, generation)
            if current is not None:
                _request_stop(stop)
                task = current
                current = None
                request_id = current_request_id
                current_request_id = None
                outcome = await _await_on_shutdown(task, task_id, generation, request_id)
                await _emit_terminal_outcome(writer, outcome, stop=stop)
            await send(
                writer,
                {
                    "type": "exit_message",
                    "task_id": task_id,
                    "generation": generation,
                    "reason": "shutdown",
                    "monotonic_ms": _monotonic_ms(),
                },
            )
            return 0
        else:
            return await _fatal(writer, msg, f"unknown message type {mtype!r}")


class _WriterProtocol(asyncio.streams.FlowControlMixin):
    """Flow-control protocol for the stdout write transport.

    ``StreamWriter.wait_closed`` resolves the protocol's ``_closed`` future,
    so it must be tied to THIS transport's ``connection_lost`` — not the
    reader's (whose stdin pipe stays open for the worker's lifetime).
    """

    def __init__(self) -> None:
        super().__init__()
        self._closed = asyncio.get_running_loop().create_future()

    def connection_lost(self, exc: Exception | None) -> None:
        if not self._closed.done():
            self._closed.set_result(exc)
        super().connection_lost(exc)

    def _get_close_waiter(self, stream: asyncio.StreamWriter) -> asyncio.Future:
        return self._closed


async def _open_stdio() -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    """Wrap stdin/stdout in asyncio streams (protocol stream = stdout)."""
    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader(limit=MAX_LINE_BYTES)
    read_protocol = asyncio.StreamReaderProtocol(reader)
    await loop.connect_read_pipe(lambda: read_protocol, sys.stdin.buffer)
    write_protocol = _WriterProtocol()
    transport, _ = await loop.connect_write_pipe(lambda: write_protocol, sys.stdout.buffer)
    writer = asyncio.StreamWriter(transport, write_protocol, reader, loop)
    return reader, writer


async def _amain() -> int:
    reader, writer = await _open_stdio()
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
