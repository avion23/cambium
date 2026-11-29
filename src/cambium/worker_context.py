"""Worker provider progress bridge, situation projection, checkpoints, and CAST folding.

Lower-layer module owned by :mod:`cambium.worker` with zero upward imports.
Depends only on stdlib, :mod:`cambium.worker_config`, :mod:`cambium.worker_actions`,
and lower-layer core modules.
"""

from __future__ import annotations

import asyncio
import copy
import inspect
import json
import os
import stat
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass, fields, replace
from pathlib import Path
from typing import Any, cast

from cambium.branch_state import BranchState, Usage, inspect_state
from cambium.checkpoints import (
    CHECKPOINT_EPOCH_SCHEMA,
    CHECKPOINT_SCHEMA,
    MAX_CONTEXT_MESSAGES,
    ContextCheckpoint,
    ContextForkError,
    atomic_json_write,
    budget_window_descriptor,
    cap_utf8,
    create_epoch_checkpoint,
    fit_checkpoint_messages,
    load_epoch_checkpoint,
    provider_boundary_supports_cache_identity,
    safe_task_id,
    sha256_hex,
    workspace_hash,
    write_epoch_checkpoint,
)
from cambium.diffundo import (
    AllProvidersFailed,
    CallResult,
    Diffundo,
    ProviderError,
    ProviderOutcome,
    ProviderTier,
)
from cambium.ipc import MAX_LINE_BYTES, make_request_id, write_message
from cambium.situation import (
    SECTION_ORDER,
    SITUATION_PROJECTION_VERSION,
    SituationFrameLimits,
    SituationSnapshot,
    extract_epoch_snapshot,
    render_delta_situation_frame,
    render_epoch_situation_frame,
    render_situation_frame,
    snapshot_from_state,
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
    summary_contract_reason,
    summary_entries,
    summary_trunk_tokens,
)
from cambium.tools import ToolResult
from cambium.worker_actions import (
    FINAL_SYNTHESIS_DIRECTIVE,
    accumulate_usage,
    attempt_failure_usage_events,
    build_agent_prompt,
    canonical_message_list_bytes,
    correct_summary_contract_prompt,
    failure_usage_event,
    final_synthesis_message,
    invalid_usage_fields,
    is_content_flagged,
    normalize_tool_calls,
    omit_verbatim_evidence_item,
    parse_agent_action,
    phase_failure,
    strip_finalization_directive,
    success_usage_event,
    summarize_transcript,
    transcript_chars,
    usage_budget_charge,
    usage_total,
)
from cambium.worker_config import (
    MAX_CONSECUTIVE_COMPACTION_DEFERRALS,
    MAX_ENVELOPE_FIELD_CHARS,
    AgentConfig,
    bounded_text,
    git,
)

SITUATION_FRAME_LIMITS = SituationFrameLimits()


async def send_wire(writer: asyncio.StreamWriter, msg: dict[str, Any]) -> None:
    """Write one Nuntius wire message synchronously without inline drain backpressure."""
    write_message(writer, msg)


# ---------------------------------------------------------------------------
# Provider call & progress streaming bridge
# ---------------------------------------------------------------------------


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


async def call_provider(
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
        kwargs[status_keyword] = progress.observe_provider_status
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


def bind_router_provider(router: Any, result: CallResult, task_id: str) -> None:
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


def bind_router_checkpoint_lineage(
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


def router_cache_identity(router: Any) -> str:
    """Read the active provider lease identity without requiring a concrete router."""
    value = getattr(router, "cache_identity", "")
    return value if isinstance(value, str) else ""


# ---------------------------------------------------------------------------
# Worker situation-frame projection
# ---------------------------------------------------------------------------


def context_state_message(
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


def situation_git_snapshot(worktree: Path) -> tuple[str | None, bool | None]:
    """Read the validated Git facts used by the worker's current projection."""
    head_rc, head, _head_error = git("rev-parse", "--verify", "HEAD^{commit}", cwd=worktree)
    status_rc, status, _status_error = git(
        "status", "--porcelain=v1", "--untracked-files=all", cwd=worktree
    )
    return (head if head_rc == 0 else None, bool(status) if status_rc == 0 else None)


def situation_git_identity(worktree: Path) -> tuple[Path | None, str | None]:
    """Read the repository root and branch once at the worker boundary."""
    repo_rc, repository, _repo_error = git("rev-parse", "--show-toplevel", cwd=worktree)
    branch_rc, branch, _branch_error = git("symbolic-ref", "--short", "HEAD", cwd=worktree)
    return (
        Path(repository) if repo_rc == 0 and repository else None,
        branch if branch_rc == 0 and branch else None,
    )


def append_situation_event(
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


def initial_situation_events(
    config: AgentConfig,
    worktree: Path,
    repository: Path | None,
    branch: str | None,
    tools: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Seed the worker projection with the admitted task and ready boundary."""
    events: list[dict[str, Any]] = []
    append_situation_event(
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
    append_situation_event(
        events,
        "ready",
        config.task_id,
        generation=config.generation,
        turn=0,
    )
    return events


def resume_child_task_ids(messages: Sequence[Mapping[str, Any]]) -> list[str]:
    """Recover proposed child identities from the immutable delegate actions."""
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


def append_resume_situation_events(
    events: list[dict[str, Any]],
    config: AgentConfig,
    child_results: Sequence[Mapping[str, Any]],
    admitted_child_task_ids: Sequence[str],
) -> None:
    """Project bounded resume results into the local child-state event prefix."""
    child_ids = list(admitted_child_task_ids)
    if len(child_ids) < len(child_results):
        raise ContextForkError("resume child results exceed admitted child ids")
    for index, child_result in enumerate(child_results):
        child_id = child_ids[index]
        append_situation_event(
            events,
            "child_admitted",
            config.task_id,
            parent_task_id=config.task_id,
            child_task_id=child_id,
            child_kind="resumed",
        )
        append_situation_event(
            events,
            "child_result",
            child_id,
            **{
                **dict(child_result),
                "parent_task_id": config.task_id,
            },
        )


@dataclass(frozen=True, slots=True)
class WorkerSituationState(BranchState):
    """Immutable BranchState carrying prior-epoch context for worker delta frames."""

    prior_epoch_snapshot: SituationSnapshot | None = None
    emit_git_in_delta: bool = False


def _prior_worker_epoch_snapshot(
    *,
    config: AgentConfig,
    repository: Path | None,
    worktree: Path,
    branch: str | None,
    events: Sequence[Mapping[str, Any]],
    epoch_count: int,
    base_messages: tuple[dict[str, Any], ...] | None,
    context_continuation: Sequence[Mapping[str, Any]],
) -> tuple[SituationSnapshot | None, bool]:
    """Return ``(prior_snapshot, emit_git_in_delta)`` for this worker turn."""
    if base_messages is not None:
        return (
            extract_epoch_snapshot(
                context_continuation,
                branch_id=config.task_id,
                context_epoch=epoch_count,
            ),
            False,
        )
    last_usage_index = next(
        (
            index
            for index in range(len(events) - 1, -1, -1)
            if events[index].get("kind") == "usage_event"
            and events[index].get("task_id") == config.task_id
        ),
        None,
    )
    if last_usage_index is None:
        return None, False
    prior_state = inspect_state(events[:last_usage_index])
    prior_anchors = list(prior_state.anchors)
    if config.base_commit:
        prior_anchors.append(f"commit:{config.base_commit}")
    prior_state = replace(
        prior_state,
        authority=replace(
            prior_state.authority,
            repo=str(repository) if repository is not None else prior_state.authority.repo,
            worktree=str(worktree),
            branch=branch or prior_state.authority.branch,
            authorized_providers=config.authorized_providers,
        ),
        context=replace(prior_state.context, epoch=epoch_count),
        artifacts=replace(
            prior_state.artifacts,
            base_head=config.base_commit or prior_state.artifacts.base_head,
            accepted_integration_head=(
                config.base_commit or prior_state.artifacts.accepted_integration_head
            ),
        ),
        anchors=tuple(dict.fromkeys(prior_anchors)),
    )
    return snapshot_from_state(prior_state), True


def _as_worker_situation_state(
    state: BranchState,
    *,
    prior_epoch_snapshot: SituationSnapshot | None,
    emit_git_in_delta: bool = False,
) -> WorkerSituationState:
    return WorkerSituationState(
        **{field.name: getattr(state, field.name) for field in fields(BranchState)},
        prior_epoch_snapshot=prior_epoch_snapshot,
        emit_git_in_delta=emit_git_in_delta,
    )


def worker_situation_state(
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
    head, dirty = situation_git_snapshot(worktree)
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
    projected = replace(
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
    prior_snapshot, emit_git_in_delta = _prior_worker_epoch_snapshot(
        config=config,
        repository=repository,
        worktree=worktree,
        branch=branch,
        events=events,
        epoch_count=epoch_count,
        base_messages=base_messages,
        context_continuation=context_continuation,
    )
    return _as_worker_situation_state(
        projected,
        prior_epoch_snapshot=prior_snapshot,
        emit_git_in_delta=emit_git_in_delta,
    )


def situation_message(state: BranchState) -> dict[str, str]:
    if isinstance(state, WorkerSituationState):
        if state.prior_epoch_snapshot is None:
            content = render_epoch_situation_frame(state, SITUATION_FRAME_LIMITS)
        else:
            content = render_delta_situation_frame(
                state,
                state.prior_epoch_snapshot,
                SITUATION_FRAME_LIMITS,
                include_git_state=state.emit_git_in_delta,
            )
        return {"role": "user", "content": content}
    return {"role": "user", "content": render_situation_frame(state, SITUATION_FRAME_LIMITS)}


def situation_frame_provenance(state: BranchState, frame: str) -> dict[str, Any]:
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


def record_situation_usage(
    events: list[dict[str, Any]],
    config: AgentConfig,
    result: Any,
    turn: int,
    situation_provenance: Mapping[str, Any] | None = None,
) -> None:
    usage = result.usage if isinstance(result.usage, Mapping) else {}
    append_situation_event(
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


def record_situation_tool(
    events: list[dict[str, Any]],
    config: AgentConfig,
    name: str,
    result: ToolResult,
    turn: int,
    batch_index: int = 0,
) -> None:
    append_situation_event(
        events,
        "tool_event",
        config.task_id,
        tool=name,
        turn=turn,
        batch_index=batch_index,
        ok=result.ok,
        duration_ms=result.duration_ms,
    )


# ---------------------------------------------------------------------------
# Checkpoint, CAST rollover manifest, and context wire emitters
# ---------------------------------------------------------------------------


async def emit_usage_event(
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
    await send_wire(writer, payload)


def write_checkpoint_file(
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


async def emit_checkpoint(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    turn: int,
    state_ref: Path,
    commits_so_far: list[str],
) -> None:
    await send_wire(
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


async def persist_checkpoint(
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
        write_checkpoint_file,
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
        await emit_checkpoint(writer, config, turn, path, commits_so_far)
    return path


def write_cast_rollover_manifest(
    config: AgentConfig,
    k0: SummaryEntry,
    source_entries: Sequence[SummaryEntry],
) -> Path | None:
    """Durably retain the exact source projection before publishing K0."""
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


async def emit_context_checkpoint(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    checkpoint: ContextCheckpoint,
    request_id: str | None = None,
) -> None:
    cache_key = checkpoint.cache_key
    await send_wire(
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


async def emit_context_epoch_advanced(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    *,
    request_id: str,
    checkpoint: ContextCheckpoint,
    folded_from_epoch: int,
    reason: str | None,
) -> None:
    await send_wire(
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


async def emit_compaction_failed(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    *,
    request_id: str,
    epoch: int,
    reason: str,
) -> None:
    safe_reason = cap_utf8(reason, MAX_ENVELOPE_FIELD_CHARS)
    await send_wire(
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


async def emit_compaction_deferred(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    *,
    request_id: str,
    epoch: int,
    reason: str,
) -> None:
    safe_reason = cap_utf8(reason, MAX_ENVELOPE_FIELD_CHARS)
    await send_wire(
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


async def emit_provider_boundary_degraded(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    run: Mapping[str, Any],
    exc: BaseException,
) -> None:
    await send_wire(
        writer,
        {
            "type": "provider_boundary_degraded",
            "request_id": run.get("request_id"),
            "task_id": config.task_id,
            "generation": config.generation,
            "error_type": exc.__class__.__name__,
        },
    )


# ---------------------------------------------------------------------------
# Context transcript & finalization state helpers
# ---------------------------------------------------------------------------


def sync_context_transcript(
    base_messages: tuple[dict[str, Any], ...] | None,
    context_continuation: list[dict[str, Any]],
    transcript: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    if base_messages is not None:
        return copy.deepcopy([*base_messages[1:], *context_continuation])
    return transcript


def restore_turn_context(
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


async def maybe_restore_turn_context(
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
            restore_turn_context,
            transcript,
            config,
            tools,
            model_identity,
        )
    return base_messages, context_continuation, transcript


def append_context_message(
    message: dict[str, str],
    base_messages: tuple[dict[str, Any], ...] | None,
    context_continuation: list[dict[str, Any]],
    transcript: list[dict[str, Any]],
    config: AgentConfig,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    if base_messages is None:
        transcript.append(message)
        if message.get("content") == FINAL_SYNTHESIS_DIRECTIVE:
            transcript = summarize_transcript(transcript, config.max_transcript_chars)
        return context_continuation, transcript
    context_continuation.append(message)
    return context_continuation, sync_context_transcript(
        base_messages, context_continuation, transcript
    )


def finalization_due(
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


def arm_finalization(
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
    context_continuation, transcript = append_context_message(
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


def drop_finalization_directive(
    context_continuation: list[dict[str, Any]],
    transcript: list[dict[str, Any]],
    base_messages: tuple[dict[str, Any], ...] | None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    context_continuation = strip_finalization_directive(context_continuation)
    transcript = strip_finalization_directive(transcript)
    transcript = sync_context_transcript(base_messages, context_continuation, transcript)
    return context_continuation, transcript


# ---------------------------------------------------------------------------
# CAST context-continuation compaction & epoch advancement
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class CompactionPause:
    reason: str
    checkpoint_ref: str
    turn: int


@dataclass(frozen=True)
class WallPause:
    turn: int


@dataclass
class _ContinuationState:
    base_messages: tuple[dict[str, Any], ...] | None
    context_continuation: list[dict[str, Any]]
    current_epoch_checkpoint: ContextCheckpoint | None
    epoch_count: int
    compaction_deferred: bool
    usage_epoch: int | None
    cumulative_usage: dict[str, int]
    budget_new_tokens: int
    previous_prompt_tokens: int
    previous_usage_source: tuple[str, str] | None
    consecutive_compaction_deferrals: int
    finalized: bool
    forced_finalization: bool
    finalization_grace_used: bool
    transcript: list[dict[str, Any]]

    def as_tuple(self) -> tuple[Any, ...]:
        return (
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
        )


def _is_deferrable_summary_provider_error(exc: BaseException, *, force: bool) -> bool:
    if force:
        return False
    provider_error = exc.last_error if isinstance(exc, AllProvidersFailed) else exc
    if not isinstance(provider_error, ProviderError):
        return False
    if provider_error.outcome is ProviderOutcome.RATE_LIMITED:
        return True
    if provider_error.outcome not in (ProviderOutcome.TIMEOUT, ProviderOutcome.ERROR):
        return False
    return (
        provider_error.http_status is None
        or provider_error.http_status == 408
        or provider_error.http_status >= 500
    )


def _summary_provider_error_detail(exc: BaseException) -> str:
    detail = exc.__class__.__name__
    provider_error = exc.last_error if isinstance(exc, AllProvidersFailed) else exc
    if isinstance(provider_error, ProviderError):
        inner_message = str(provider_error).strip() or "<no message>"
        detail = (
            f"{detail}: {provider_error.__class__.__name__}: "
            f"{cap_utf8(inner_message, MAX_ENVELOPE_FIELD_CHARS)}"
        )
    return f"summary provider call failed: {detail}"


async def _emit_summary_failure_events(
    *,
    writer: asyncio.StreamWriter | None,
    config: AgentConfig,
    router: Diffundo,
    model: str,
    turn: int,
    prompt: dict[str, Any],
    provider_errors: Sequence[ProviderError],
    exc: BaseException | None,
    usage_epoch: int | None,
    usage_fork_of: str | None,
) -> None:
    if writer is None:
        return
    failure_events = attempt_failure_usage_events(
        provider_errors,
        turn=turn,
        router=router,
        prompt=prompt,
        call_kind="summary",
    )
    if exc is not None and not failure_events:
        failure_events = [
            failure_usage_event(
                exc,
                turn=turn,
                model=model,
                router=router,
                prompt=prompt,
                call_kind="summary",
            )
        ]
    for failure_event in failure_events:
        await emit_usage_event(
            writer,
            config,
            failure_event,
            epoch=usage_epoch,
            fork_of=usage_fork_of,
        )


async def _invoke_summary_call(
    *,
    router: Diffundo,
    progress: AgentProgress,
    tier: ProviderTier,
    summary_prompt: dict[str, Any],
    model: str,
    budget_usd: float | None,
    remaining_wall_s: float,
    admission_deadline: float,
    provider_errors: list[ProviderError],
) -> CallResult:
    summary_caller = getattr(router, "summary_call", None)
    caller: Callable[..., Any] = (
        cast(Callable[..., Any], summary_caller) if callable(summary_caller) else router.call
    )
    return await call_provider(
        caller,
        progress,
        tier,
        summary_prompt,
        model=model,
        budget_usd=budget_usd,
        remaining_wall_s=remaining_wall_s,
        admission_deadline=admission_deadline,
        provider_errors=provider_errors,
        # Summary entries are provider-neutral semantic state; unlike the agent
        # transcript, they may be generated by a configured sibling when the
        # pinned endpoint is unavailable.
        allow_model_substitution=True,
    )


async def _repair_invalid_verbatim_evidence(
    *,
    summary_content: str,
    exc: InvalidVerbatimEvidence,
    expectation: Any,
    writer: asyncio.StreamWriter | None,
    config: AgentConfig,
) -> tuple[SummaryEntry | None, SummaryTrunkError]:
    evidence_content = summary_content
    try:
        original_response = json.loads(evidence_content)
    except (json.JSONDecodeError, RecursionError):
        original_response = None
    original_evidence = (
        original_response.get("verbatim_evidence") if isinstance(original_response, dict) else None
    )
    original_indices = (
        list(range(len(original_evidence))) if isinstance(original_evidence, list) else []
    )
    omitted_indices: list[int] = []
    evidence_error: SummaryTrunkError = exc
    while isinstance(evidence_error, InvalidVerbatimEvidence):
        if not 0 <= evidence_error.index < len(original_indices):
            break
        corrected_content = omit_verbatim_evidence_item(evidence_content, evidence_error.index)
        if corrected_content is None:
            break
        omitted_indices.append(original_indices.pop(evidence_error.index))
        evidence_content = corrected_content
        try:
            entry = parse_summary_response(evidence_content, expectation)
        except SummaryTrunkError as next_error:
            evidence_error = next_error
            continue
        if writer is not None:
            safe_omission = bounded_text(
                "summary_optional_evidence_omitted: "
                "field=verbatim_evidence; original_item_indices="
                + ",".join(map(str, omitted_indices))
                + "; reason=not present in raw tail",
                256,
            )
            await send_wire(
                writer,
                {
                    "type": "log",
                    "task_id": config.task_id,
                    "generation": config.generation,
                    "message": safe_omission,
                },
            )
        return entry, evidence_error
    return None, evidence_error


async def _record_summary_usage_and_parse(
    *,
    summary_result: CallResult | None,
    sent_summary_prompt: dict[str, Any],
    expectation: Any,
    turn: int,
    config: AgentConfig,
    router: Diffundo,
    writer: asyncio.StreamWriter | None,
    state: _ContinuationState,
    usage_fork_of: str | None,
    soft_cap: int | None,
    finalization_cap: int | None,
) -> SummaryEntry:
    if summary_result is None:
        raise ContextForkError("summary provider call returned no result")
    # A served call was paid for even when its content is about to be rejected:
    # validate, emit, and accumulate usage before parsing so retried attempts
    # are never dropped from accounting (conservation of provider calls).
    if invalid_usage_fields(summary_result.usage):
        raise ContextForkError("summary usage contains invalid token counts")
    if usage_total(summary_result.usage) is None:
        raise ContextForkError("summary usage missing usable token counts")
    if writer is not None:
        await emit_usage_event(
            writer,
            config,
            success_usage_event(
                summary_result,
                turn,
                prompt=sent_summary_prompt,
                call_kind="summary",
            ),
            epoch=state.usage_epoch,
            fork_of=usage_fork_of,
        )
    state.cumulative_usage = accumulate_usage(state.cumulative_usage, summary_result.usage)
    summary_source = (summary_result.provider, summary_result.model)
    if state.previous_usage_source != summary_source:
        state.previous_prompt_tokens = 0
    summary_charge, state.previous_prompt_tokens = usage_budget_charge(
        summary_result.usage, state.previous_prompt_tokens
    )
    state.previous_usage_source = summary_source
    state.budget_new_tokens += summary_charge
    (
        state.finalized,
        state.forced_finalization,
        state.finalization_grace_used,
        state.context_continuation,
        state.transcript,
    ) = arm_finalization(
        turn,
        turn_limit=False,
        base_messages=state.base_messages,
        context_continuation=state.context_continuation,
        transcript=state.transcript,
        config=config,
        budget_new_tokens=state.budget_new_tokens,
        soft_cap=soft_cap,
        finalized=state.finalized,
        forced_finalization=state.forced_finalization,
        finalization_grace_used=state.finalization_grace_used,
    )
    if (
        finalization_cap is not None
        and state.finalized
        and state.budget_new_tokens > finalization_cap
    ):
        raise ContextForkError(
            phase_failure("token budget exceeded during summary flush", final_synthesis=True)
        )
    declared_summary_model = router.declared_model(summary_result.provider)
    if declared_summary_model and summary_result.model != declared_summary_model:
        raise ContextForkError("summary response model mismatch")
    return parse_summary_response(summary_result.content, expectation)


async def _handle_summary_contract_error(
    *,
    exc: SummaryTrunkError,
    summary_result: CallResult | None,
    summary_attempt: int,
    expectation: Any,
    writer: asyncio.StreamWriter | None,
    config: AgentConfig,
    admission_deadline: float,
    wall_deadline: float,
    turn: int,
) -> tuple[SummaryEntry | None, str | None, str | None, WallPause | None]:
    """Handle one summary contract failure; returns ``(entry, retry_reason, deferred, pause)``."""
    if isinstance(exc, InvalidVerbatimEvidence) and summary_result is not None:
        repaired_entry, exc = await _repair_invalid_verbatim_evidence(
            summary_content=summary_result.content,
            exc=exc,
            expectation=expectation,
            writer=writer,
            config=config,
        )
        if repaired_entry is not None:
            return repaired_entry, None, None, None
    reason = summary_contract_reason(exc)
    safe_reason = bounded_text(reason, 256)
    if writer is not None:
        await send_wire(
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
        raise ContextForkError("wall hard deadline exceeded during summary flush") from exc
    if time.monotonic() >= admission_deadline:
        return None, None, None, WallPause(turn)
    if summary_attempt == 0:
        return None, reason, None, None
    return None, None, safe_reason, None


async def _run_summary_attempts(
    *,
    summary_prompt: dict[str, Any],
    expectation: Any,
    turn: int,
    force: bool,
    config: AgentConfig,
    router: Diffundo,
    tier: ProviderTier,
    model: str,
    writer: asyncio.StreamWriter | None,
    progress: AgentProgress,
    budget_usd: float | None,
    admission_deadline: float,
    wall_deadline: float,
    state: _ContinuationState,
    usage_fork_of: str | None,
    soft_cap: int | None,
    finalization_cap: int | None,
) -> tuple[SummaryEntry | None, str | None, WallPause | None]:
    deferred_reason: str | None = None
    for summary_attempt in range(2):
        sent_summary_prompt = summary_prompt
        provider_errors: list[ProviderError] = []
        if time.monotonic() >= wall_deadline:
            raise ContextForkError("wall hard deadline exceeded during summary flush")
        if time.monotonic() >= admission_deadline:
            return None, None, WallPause(turn)
        remaining_wall_s = wall_deadline - time.monotonic()
        if remaining_wall_s <= 0:
            raise ContextForkError("wall hard deadline exceeded during summary flush")
        try:
            summary_result = await _invoke_summary_call(
                router=router,
                progress=progress,
                tier=tier,
                summary_prompt=summary_prompt,
                model=model,
                budget_usd=budget_usd,
                remaining_wall_s=remaining_wall_s,
                admission_deadline=admission_deadline,
                provider_errors=provider_errors,
            )
        except Exception as exc:
            await _emit_summary_failure_events(
                writer=writer,
                config=config,
                router=router,
                model=model,
                turn=turn,
                prompt=sent_summary_prompt,
                provider_errors=provider_errors,
                exc=exc,
                usage_epoch=state.usage_epoch,
                usage_fork_of=usage_fork_of,
            )
            if time.monotonic() >= wall_deadline:
                raise ContextForkError(
                    "wall hard deadline exceeded during summary flush"
                ) from exc
            if time.monotonic() >= admission_deadline:
                return None, None, WallPause(turn)
            if is_content_flagged(exc):
                if summary_attempt == 0:
                    continue
                raise ContextForkError("summary flagged by provider content filter") from exc
            deferred_reason = _summary_provider_error_detail(exc)
            if _is_deferrable_summary_provider_error(exc, force=force):
                break
            raise ContextForkError(deferred_reason) from exc

        await _emit_summary_failure_events(
            writer=writer,
            config=config,
            router=router,
            model=model,
            turn=turn,
            prompt=sent_summary_prompt,
            provider_errors=provider_errors,
            exc=None,
            usage_epoch=state.usage_epoch,
            usage_fork_of=usage_fork_of,
        )
        try:
            entry = await _record_summary_usage_and_parse(
                summary_result=summary_result,
                sent_summary_prompt=sent_summary_prompt,
                expectation=expectation,
                turn=turn,
                config=config,
                router=router,
                writer=writer,
                state=state,
                usage_fork_of=usage_fork_of,
                soft_cap=soft_cap,
                finalization_cap=finalization_cap,
            )
            return entry, None, None
        except SummaryTrunkError as exc:
            entry, retry_reason, deferred, wall_pause = await _handle_summary_contract_error(
                exc=exc,
                summary_result=summary_result,
                summary_attempt=summary_attempt,
                expectation=expectation,
                writer=writer,
                config=config,
                admission_deadline=admission_deadline,
                wall_deadline=wall_deadline,
                turn=turn,
            )
            if entry is not None or wall_pause is not None:
                return entry, None, wall_pause
            if retry_reason is not None:
                summary_prompt = correct_summary_contract_prompt(summary_prompt, retry_reason)
                continue
            deferred_reason = deferred
            break
    return None, deferred_reason, None


async def _defer_compaction(
    *,
    deferred_reason: str,
    turn: int,
    last_turn_checkpoint: int | None,
    trunk_len: int,
    raw_tail_len: int,
    max_context_messages: int,
    config: AgentConfig,
    outcome: dict[str, Any],
    code_changed: bool,
    no_progress_actions: int,
    writer: asyncio.StreamWriter | None,
    request_id: str,
    prior_epoch: int,
    state: _ContinuationState,
) -> CompactionPause | None:
    state.compaction_deferred = True
    state.consecutive_compaction_deferrals = min(
        state.consecutive_compaction_deferrals + 1, MAX_CONSECUTIVE_COMPACTION_DEFERRALS
    )
    should_pause = (
        state.consecutive_compaction_deferrals >= MAX_CONSECUTIVE_COMPACTION_DEFERRALS
        or trunk_len + raw_tail_len >= max_context_messages
    )
    checkpoint_turn = last_turn_checkpoint if last_turn_checkpoint is not None else turn
    state_ref = await asyncio.to_thread(
        write_checkpoint_file,
        config,
        checkpoint_turn,
        state.transcript,
        state.cumulative_usage,
        outcome["commits_so_far"],
        compaction_deferred=True,
        consecutive_compaction_deferrals=state.consecutive_compaction_deferrals,
        suspension_reason="compaction" if should_pause else None,
        code_changed=code_changed,
        no_progress_actions=no_progress_actions,
        budget_new_tokens=state.budget_new_tokens,
        previous_prompt_tokens=state.previous_prompt_tokens,
        previous_usage_source=state.previous_usage_source,
    )
    pause = None
    if should_pause:
        if state_ref is None or config.checkpoint_root is None:
            raise ContextForkError("compaction pause has no checkpoint")
        pause = CompactionPause(
            deferred_reason,
            state_ref.relative_to(config.checkpoint_root).as_posix(),
            checkpoint_turn,
        )
    if writer is not None:
        await emit_compaction_deferred(
            writer,
            config,
            request_id=request_id,
            epoch=max(1, prior_epoch),
            reason=deferred_reason,
        )
    return pause


def _resolve_coding_lease(
    router: Diffundo,
    current_epoch_checkpoint: ContextCheckpoint | None,
    rollover_reason: str | None,
    fallback_model: str,
) -> tuple[str | None, str, str]:
    """Preserve the coding route's cache affinity instead of a summary sibling."""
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
    return coding_provider, coding_model or fallback_model, coding_cache_identity


async def _apply_cast_rollover_if_due(
    *,
    new_trunk: list[dict[str, Any]],
    config: AgentConfig,
    router: Diffundo,
    state: _ContinuationState,
) -> tuple[list[dict[str, Any]], str | None]:
    before_entries = summary_entries(new_trunk)
    before_tokens = summary_trunk_tokens(new_trunk)
    if not config.cast_policy.rollover_due(len(before_entries), before_tokens):
        return new_trunk, None
    rolled_trunk, _projection, source_entries = rollover_summary_trunk(new_trunk)
    after_entries = summary_entries(rolled_trunk)
    after_tokens = summary_trunk_tokens(rolled_trunk)
    config.cast_policy.validate_rollover(
        before_segments=len(before_entries),
        before_tokens=before_tokens,
        after_segments=len(after_entries),
        after_tokens=after_tokens,
    )
    await asyncio.to_thread(write_cast_rollover_manifest, config, after_entries[0], source_entries)
    # K0 starts a new cache lineage. The next provider call must account its
    # complete prompt instead of subtracting the old lineage's prompt length.
    state.previous_prompt_tokens = 0
    rotate_cache_identity = getattr(router, "rotate_cache_identity", None)
    if callable(rotate_cache_identity):
        rotate_cache_identity()
    return rolled_trunk, "cast_k0_rollover"


def _check_compaction_gate(
    *,
    force: bool,
    config: AgentConfig,
    trunk_messages: list[dict[str, Any]],
    raw_tail: list[dict[str, Any]],
    max_context_messages: int,
    state: _ContinuationState,
) -> tuple[bool, bool]:
    """Return ``(proceed_with_flush, legacy_trimmed)`` before calling the summary model."""
    rolling_gate = (
        config.rolling_compact and config.context_reuse and config.checkpoint_root is not None
    )
    if not force:
        if not rolling_gate:
            bounded = summarize_transcript(
                state.context_continuation,
                config.max_transcript_chars,
                max_messages=max_context_messages,
            )
            if bounded == state.context_continuation:
                return False, False
            state.context_continuation = bounded
            state.transcript = sync_context_transcript(
                state.base_messages, state.context_continuation, state.transcript
            )
            return False, True
        raw_size = transcript_chars(raw_tail)
        if not (
            raw_size > config.rolling_compact_threshold_high
            or len(trunk_messages) + len(raw_tail) >= max_context_messages
        ):
            return False, False
    elif not config.context_reuse or config.checkpoint_root is None:
        return False, False
    return bool(raw_tail), False


def _strip_loop_state_messages(messages: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    return [
        message
        for message in messages
        if not (
            message.get("role") == "user"
            and isinstance(message.get("content"), str)
            and message["content"].startswith("<cambium-loop-state>")
        )
    ]


def _select_fold_range(
    raw_tail: list[dict[str, Any]],
    *,
    force: bool,
    trunk_len: int,
    max_context_messages: int,
    max_transcript_chars: int,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Split ``raw_tail`` into ``(fold_tail, kept_tail)``.

    During ordinary rolling compaction (``force=False``), preserve the latest
    turn starting at the last assistant message so the model always sees the
    tool observations from turn ``t`` before they can be folded away. Mandatory
    semantic delegate folds (``force=True``) and hard context-ceiling breaches
    fall back to folding the complete raw tail when keeping the latest turn
    would still exceed the hard ceiling.
    """
    if force:
        return raw_tail, []
    last_assistant_idx = next(
        (
            index
            for index in range(len(raw_tail) - 1, -1, -1)
            if raw_tail[index].get("role") == "assistant"
        ),
        None,
    )
    if last_assistant_idx is None:
        fold_tail: list[dict[str, Any]] = []
        kept_tail = raw_tail
    else:
        fold_tail = raw_tail[:last_assistant_idx]
        kept_tail = raw_tail[last_assistant_idx:]

    at_hard_ceiling = (
        trunk_len + len(raw_tail) >= max_context_messages
        or transcript_chars(raw_tail) > max_transcript_chars
    )
    if not at_hard_ceiling:
        return fold_tail, kept_tail
    kept_fits_ceiling = (
        bool(_strip_loop_state_messages(fold_tail))
        and trunk_len + 1 + len(kept_tail) < max_context_messages
        and transcript_chars(kept_tail) <= max_transcript_chars
    )
    if kept_fits_ceiling:
        return fold_tail, kept_tail
    return raw_tail, []


def _fold_tail_ready(
    fold_tail: Sequence[dict[str, Any]],
    raw_tail: Sequence[dict[str, Any]],
    *,
    force: bool,
    trunk_len: int,
    max_context_messages: int,
    config: AgentConfig,
) -> bool:
    """Return True when ``fold_tail`` has real content and warrants a summary fold."""
    substantive_fold = _strip_loop_state_messages(fold_tail)
    if not substantive_fold:
        return False
    if force:
        return True
    at_hard_ceiling = (
        trunk_len + len(raw_tail) >= max_context_messages
        or transcript_chars(raw_tail) > config.max_transcript_chars
    )
    return (
        at_hard_ceiling
        or transcript_chars(substantive_fold) > config.rolling_compact_threshold_high
    )


async def bound_context_continuation(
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
    max_context_messages: int = MAX_CONTEXT_MESSAGES,
) -> tuple[bool, str | CompactionPause | WallPause | None, tuple[Any, ...]]:
    """Flush only the raw tail into one immutable semantic summary entry."""
    state = _ContinuationState(
        base_messages=base_messages,
        context_continuation=context_continuation,
        current_epoch_checkpoint=current_epoch_checkpoint,
        epoch_count=epoch_count,
        compaction_deferred=compaction_deferred,
        usage_epoch=usage_epoch,
        cumulative_usage=cumulative_usage,
        budget_new_tokens=budget_new_tokens,
        previous_prompt_tokens=previous_prompt_tokens,
        previous_usage_source=previous_usage_source,
        consecutive_compaction_deferrals=consecutive_compaction_deferrals,
        finalized=finalized,
        forced_finalization=forced_finalization,
        finalization_grace_used=finalization_grace_used,
        transcript=transcript,
    )
    if state.base_messages is None:
        return False, None, state.as_tuple()
    try:
        trunk_messages, legacy_tail = partition_summary_trunk(state.base_messages)
    except SummaryTrunkError as exc:
        return False, str(exc), state.as_tuple()
    raw_tail = [*legacy_tail, *copy.deepcopy(state.context_continuation)]
    proceed, legacy_trimmed = _check_compaction_gate(
        force=force,
        config=config,
        trunk_messages=trunk_messages,
        raw_tail=raw_tail,
        max_context_messages=max_context_messages,
        state=state,
    )
    if not proceed:
        return legacy_trimmed, None, state.as_tuple()

    fold_tail, kept_tail = _select_fold_range(
        raw_tail,
        force=force,
        trunk_len=len(trunk_messages),
        max_context_messages=max_context_messages,
        max_transcript_chars=config.max_transcript_chars,
    )
    if not _fold_tail_ready(
        fold_tail,
        raw_tail,
        force=force,
        trunk_len=len(trunk_messages),
        max_context_messages=max_context_messages,
        config=config,
    ):
        return False, None, state.as_tuple()

    request_id = (
        run_request_id
        if isinstance(run_request_id, str) and run_request_id
        else make_request_id("run")
    )
    prior_epoch = state.epoch_count
    local_checkpoint = (
        state.current_epoch_checkpoint is not None
        and state.current_epoch_checkpoint.task_id == config.task_id
        and state.current_epoch_checkpoint.generation == config.generation
    )
    try:
        summary_through_turn = turn
        existing_entries = summary_entries(trunk_messages)
        if existing_entries:
            summary_through_turn = max(summary_through_turn, existing_entries[-1].through_turn + 1)
        summary_prompt, expectation = build_summary_request(
            trunk_messages,
            fold_tail,
            through_turn=summary_through_turn,
            summary_policy=(config.prompt_policy or {}).get("summary"),
            tools=tools,
        )
        summary_entry, deferred_reason, wall_pause = await _run_summary_attempts(
            summary_prompt=summary_prompt,
            expectation=expectation,
            turn=turn,
            force=force,
            config=config,
            router=router,
            tier=tier,
            model=model,
            writer=writer,
            progress=progress,
            budget_usd=budget_usd,
            admission_deadline=admission_deadline,
            wall_deadline=wall_deadline,
            state=state,
            usage_fork_of=usage_fork_of,
            soft_cap=soft_cap,
            finalization_cap=finalization_cap,
        )
        if wall_pause is not None:
            return False, wall_pause, state.as_tuple()
        if time.monotonic() >= wall_deadline:
            raise ContextForkError("wall hard deadline exceeded during summary flush")
        if summary_entry is None:
            assert deferred_reason is not None
            if force:
                raise ContextForkError(deferred_reason)
            pause = await _defer_compaction(
                deferred_reason=deferred_reason,
                turn=turn,
                last_turn_checkpoint=last_turn_checkpoint,
                trunk_len=len(trunk_messages),
                raw_tail_len=len(raw_tail),
                max_context_messages=max_context_messages,
                config=config,
                outcome=outcome,
                code_changed=code_changed,
                no_progress_actions=no_progress_actions,
                writer=writer,
                request_id=request_id,
                prior_epoch=prior_epoch,
                state=state,
            )
            return False, pause, state.as_tuple()
        new_trunk, rollover_reason = await _apply_cast_rollover_if_due(
            new_trunk=append_summary_entry(trunk_messages, summary_entry),
            config=config,
            router=router,
            state=state,
        )
        coding_provider, checkpoint_model, coding_cache_identity = _resolve_coding_lease(
            router, state.current_epoch_checkpoint, rollover_reason, model
        )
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
            admitted_child_task_ids=resume_child_task_ids(fold_tail),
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
            budget_new_tokens=state.budget_new_tokens,
            previous_prompt_tokens=state.previous_prompt_tokens,
            cumulative_usage=state.cumulative_usage,
            wall_deadline=absolute_wall_deadline,
        )
        if checkpoint is None:
            raise ContextForkError("summary flush has no checkpoint root")
        checkpoint = load_epoch_checkpoint(config, checkpoint.checkpoint_ref, expect_task_id=True)
    except Exception as exc:
        failure_reason = cap_utf8(
            str(exc).strip() or exc.__class__.__name__, MAX_ENVELOPE_FIELD_CHARS
        )
        if writer is not None:
            await emit_compaction_failed(
                writer,
                config,
                request_id=request_id,
                epoch=max(1, prior_epoch),
                reason=failure_reason,
            )
        return False, failure_reason, state.as_tuple()

    state.base_messages = tuple(copy.deepcopy(new_trunk))
    state.context_continuation = copy.deepcopy(kept_tail)
    state.current_epoch_checkpoint = checkpoint
    state.epoch_count = checkpoint.epoch
    state.usage_epoch = checkpoint.epoch
    state.compaction_deferred = False
    state.consecutive_compaction_deferrals = 0
    state.transcript = sync_context_transcript(
        state.base_messages, state.context_continuation, state.transcript
    )
    if writer is not None:
        if local_checkpoint:
            await emit_context_epoch_advanced(
                writer,
                config,
                request_id=request_id,
                checkpoint=checkpoint,
                folded_from_epoch=prior_epoch,
                reason=rollover_reason,
            )
        else:
            await emit_context_checkpoint(writer, config, checkpoint, request_id=request_id)
    return True, None, state.as_tuple()
