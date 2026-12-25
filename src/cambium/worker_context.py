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
import re
import threading
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass, field, fields, replace
from pathlib import Path
from typing import Any

from cambium.branch_state import BranchState, Usage, inspect_state, reduce
from cambium.checkpoints import (
    BUDGET_SUSPENSION_REASONS,
    CHECKPOINT_EPOCH_SCHEMA,
    CHECKPOINT_SCHEMA,
    MAX_CONTEXT_MESSAGES,
    MAX_ENVELOPE_ITEMS,
    SUSPENSION_REASONS,
    ContextCheckpoint,
    ContextForkError,
    atomic_json_write,
    budget_window_descriptor,
    canonical_json_bytes,
    cap_utf8,
    default_provider_boundary,
    extract_delegate_child_task_ids,
    fit_checkpoint_messages,
    is_non_negative_int,
    load_epoch_checkpoint,
    new_cache_identity_for_boundary,
    provider_boundary_supports_cache_identity,
    publish_immutable_checkpoint,
    safe_task_id,
    sha256_hex,
    tools_sha256,
    workspace_hash,
    write_epoch_checkpoint,
)
from cambium.context_policy import (
    ArmFinalization,
    BudgetExceeded,
    CastEffect,
    CastEffectKind,
    CastEvent,
    CastLineage,
    CastPauseReason,
    CastPhase,
    CastState,
    InitContext,
    ResumePause,
    StartFold,
    SummaryDeferrableError,
    SummaryFatalError,
    SummaryRetryableError,
    SummarySucceeded,
    TurnBelowFoldThreshold,
    cast_step,
    should_fold_amortized,
)
from cambium.diffundo import (
    AllProvidersFailed,
    CallResult,
    Diffundo,
    ProviderError,
    ProviderOutcome,
    ProviderTier,
)
from cambium.ipc import MAX_LINE_BYTES, make_request_id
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
    estimate_message_tokens,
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
    final_synthesis_message,
    is_content_flagged,
    omit_verbatim_evidence_item,
    strip_finalization_directive,
    success_usage_event,
    summarize_transcript,
    transcript_chars,
    usage_budget_charge,
    usage_error,
)
from cambium.worker_config import (
    MAX_CONSECUTIVE_COMPACTION_DEFERRALS,
    MAX_ENVELOPE_FIELD_CHARS,
    AgentConfig,
    bounded_text,
    git,
)
from cambium.worker_wire import send_task_event

SITUATION_FRAME_LIMITS = SituationFrameLimits()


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
    for name in ("on_delta", "on_stream_delta", "delta_callback"):
        if keyword := _callback_keyword(caller, name):
            kwargs[keyword] = _progress_delta_callback(progress)
            break
    for name, value in (
        ("on_status", progress.observe_provider_status),
        ("on_provider_error", provider_errors.append if provider_errors is not None else None),
        ("max_call_budget_s", remaining_wall_s),
        ("admission_deadline", admission_deadline),
    ):
        if value is not None and (keyword := _callback_keyword(caller, name)):
            kwargs[keyword] = value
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
    router: Any,
    checkpoint: ContextCheckpoint,
    task_id: str,
    *,
    strict_pin: bool = False,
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
    bind_kwargs: dict[str, Any] = {
        "root_task_id": task_id,
        "cache_identity": cache_key.cache_identity,
    }
    strict_pin_supported = _callback_keyword(binder, "strict_pin") is not None
    if strict_pin_supported:
        bind_kwargs["strict_pin"] = strict_pin
    try:
        binder(provider, cache_key.model, **bind_kwargs)
    except (RuntimeError, ValueError) as exc:
        raise ContextForkError(f"exact checkpoint provider lineage unavailable: {exc}") from exc
    if strict_pin and not strict_pin_supported and hasattr(router, "_strict_pin"):
        router._strict_pin = True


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
        budget_remaining_pct = max(0, 100 - min(100, budget_new_tokens * 100 // max_tokens))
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


async def async_situation_git_snapshot(worktree: Path) -> tuple[str | None, bool | None]:
    """Read the validated Git facts off the event loop."""
    return await asyncio.to_thread(situation_git_snapshot, worktree)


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


_COMPACT_ACCEPTED_KEYS = (
    "lifecycle",
    "context_epoch",
    "checkpoint_ref",
    "context_lineage",
    "task_base",
    "base_head",
    "worktree_head",
    "accepted_integration_head",
    "dirty",
)
_CHILD_BRANCH_ID_RE = re.compile(r"^  child: branch_id=(\S+)")


def _has_loop_state_message(messages: Sequence[Mapping[str, Any]]) -> bool:
    return any(
        message.get("role") == "user"
        and isinstance(message.get("content"), str)
        and message["content"].startswith("<cambium-loop-state>")
        for message in messages
    )


def _merge_snapshot_children(
    previous: tuple[str, ...], current: tuple[str, ...]
) -> tuple[str, ...]:
    if current == previous:
        return previous
    if not current:
        return ()
    ordered = list(previous)
    positions: dict[str, int] = {}
    for index, row in enumerate(ordered):
        if match := _CHILD_BRANCH_ID_RE.match(row):
            positions[match.group(1)] = index
    for row in current:
        match = _CHILD_BRANCH_ID_RE.match(row)
        branch_id = match.group(1) if match is not None else None
        if branch_id is not None and branch_id in positions:
            ordered[positions[branch_id]] = row
            continue
        if branch_id is not None:
            positions[branch_id] = len(ordered)
        ordered.append(row)
    return tuple(ordered)


def _advance_epoch_snapshot(previous: SituationSnapshot, state: BranchState) -> SituationSnapshot:
    """Fold one non-truncated delta frame's state into the cached epoch snapshot."""
    current = snapshot_from_state(state)
    prev_accepted = dict(previous.accepted_scalars)
    curr_accepted = dict(current.accepted_scalars)
    task_base = previous.task_base or prev_accepted.get("base_head")
    curr_base = curr_accepted.get("base_head")
    if curr_base is not None and task_base is not None and curr_base != task_base:
        curr_accepted["task_base"] = task_base
    ordered_accepted = tuple(
        (key, curr_accepted[key]) for key in _COMPACT_ACCEPTED_KEYS if key in curr_accepted
    )
    return SituationSnapshot(
        mission_rows=current.mission_rows,
        authority_rows=current.authority_rows,
        accepted_scalars=ordered_accepted,
        verifications=current.verifications,
        open_rows=current.open_rows,
        children_rows=_merge_snapshot_children(previous.children_rows, current.children_rows),
        resource_scalars=current.resource_scalars,
        anchors=tuple(dict.fromkeys((*previous.anchors, *current.anchors))),
        task_base=curr_accepted.get("task_base")
        or previous.task_base
        or curr_accepted.get("base_head"),
    )


def _usage_event_turn(event: Mapping[str, Any]) -> int | None:
    payload = event.get("payload")
    turn = payload.get("turn") if isinstance(payload, Mapping) else None
    if turn is None:
        turn = event.get("turn")
    return turn if type(turn) is int else None


@dataclass
class SituationTracker:
    """Incremental BranchState reducer and epoch snapshot cache."""

    events: list[dict[str, Any]] = field(default_factory=list)
    state: BranchState = field(default_factory=BranchState)
    prior_usage_state: BranchState | None = None
    _reduced_count: int = 0
    _last_usage_turn: int | None = None
    _epoch_snapshot: SituationSnapshot | None = None
    _snapshot_key: tuple[str, int, tuple[dict[str, Any], ...]] | None = None
    _snapshot_tail_len: int = 0

    def sync(self, task_id: str) -> BranchState:
        """Fold only newly appended events since the last sync."""
        if self._reduced_count > len(self.events):
            self.state = BranchState()
            self.prior_usage_state = None
            self._reduced_count = 0
            self._last_usage_turn = None
        while self._reduced_count < len(self.events):
            event = self.events[self._reduced_count]
            if event.get("kind") == "usage_event" and event.get("task_id") == task_id:
                event_turn = _usage_event_turn(event)
                if event_turn is None or event_turn != self._last_usage_turn:
                    self.prior_usage_state = self.state
                    self._last_usage_turn = event_turn
            self.state = reduce(self.state, event)
            self._reduced_count += 1
        return self.state

    def reset_epoch_snapshot(self) -> None:
        self._epoch_snapshot = None
        self._snapshot_key = None
        self._snapshot_tail_len = 0

    def resolve_epoch_snapshot(
        self,
        *,
        base_messages: tuple[dict[str, Any], ...] | None,
        context_continuation: Sequence[Mapping[str, Any]],
        branch_id: str,
        context_epoch: int,
    ) -> SituationSnapshot | None:
        """Return the cached folded epoch snapshot, re-scanning only on epoch/tail reset."""
        if base_messages is None:
            self.reset_epoch_snapshot()
            return None
        tail_len = len(context_continuation)
        cache_valid = (
            self._snapshot_key is not None
            and self._snapshot_key[0] == branch_id
            and self._snapshot_key[1] == context_epoch
            and self._snapshot_key[2] is base_messages
            and tail_len >= self._snapshot_tail_len
            and not _has_loop_state_message(context_continuation[self._snapshot_tail_len :])
        )
        if cache_valid:
            self._snapshot_tail_len = tail_len
            return self._epoch_snapshot
        self._epoch_snapshot = extract_epoch_snapshot(
            context_continuation,
            branch_id=branch_id,
            context_epoch=context_epoch,
        )
        self._snapshot_key = (branch_id, context_epoch, base_messages)
        self._snapshot_tail_len = tail_len
        return self._epoch_snapshot

    def record_frame(
        self,
        *,
        state: BranchState,
        state_message: Mapping[str, Any],
        truncated: bool,
        base_messages: tuple[dict[str, Any], ...] | None,
        context_continuation: Sequence[Mapping[str, Any]],
        branch_id: str,
        context_epoch: int,
    ) -> None:
        """Incrementally advance the cached epoch snapshot for one newly appended frame."""
        if base_messages is None:
            return
        if truncated:
            self.reset_epoch_snapshot()
            return
        if self._epoch_snapshot is None:
            self._epoch_snapshot = extract_epoch_snapshot(
                (state_message,),
                branch_id=branch_id,
                context_epoch=context_epoch,
            )
        else:
            self._epoch_snapshot = _advance_epoch_snapshot(self._epoch_snapshot, state)
        self._snapshot_key = (branch_id, context_epoch, base_messages)
        self._snapshot_tail_len = len(context_continuation)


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
    prior_usage_state: BranchState | None = None,
    prior_snapshot: SituationSnapshot | None = None,
) -> tuple[SituationSnapshot | None, bool]:
    """Return ``(prior_snapshot, emit_git_in_delta)`` for this worker turn."""
    if base_messages is not None:
        if prior_snapshot is not None:
            return prior_snapshot, False
        return (
            extract_epoch_snapshot(
                context_continuation,
                branch_id=config.task_id,
                context_epoch=epoch_count,
            ),
            False,
        )
    if prior_usage_state is not None:
        prior_state = prior_usage_state
    else:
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
        last_turn = _usage_event_turn(events[last_usage_index])
        if last_turn is not None:
            for index in range(last_usage_index - 1, -1, -1):
                ev = events[index]
                if ev.get("kind") == "usage_event" and ev.get("task_id") == config.task_id:
                    if _usage_event_turn(ev) == last_turn:
                        last_usage_index = index
                        continue
                    break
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
    reduced_state: BranchState | None = None,
    prior_usage_state: BranchState | None = None,
    prior_snapshot: SituationSnapshot | None = None,
    git_snapshot: tuple[str | None, bool | None] | None = None,
) -> BranchState:
    """Project the latest local event prefix plus the validated Git snapshot."""
    state = reduced_state if reduced_state is not None else inspect_state(events)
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
    head, dirty = git_snapshot if git_snapshot is not None else situation_git_snapshot(worktree)
    checkpoint_ref = (
        current_epoch_checkpoint.checkpoint_ref if current_epoch_checkpoint is not None else None
    )
    if current_epoch_checkpoint is not None:
        lineage = "semantic" if current_epoch_checkpoint.cache_key.redacted else "exact"
    else:
        lineage = state.context.lineage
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
        remaining_turns=(max(0, config.max_turns - turn + 1) if config.max_turns > 0 else None),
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
    resolved_snapshot, emit_git_in_delta = _prior_worker_epoch_snapshot(
        config=config,
        repository=repository,
        worktree=worktree,
        branch=branch,
        events=events,
        epoch_count=epoch_count,
        base_messages=base_messages,
        context_continuation=context_continuation,
        prior_usage_state=prior_usage_state,
        prior_snapshot=prior_snapshot,
    )
    return WorkerSituationState(
        **{field.name: getattr(projected, field.name) for field in fields(BranchState)},
        prior_epoch_snapshot=resolved_snapshot,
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
    payload = dict(event)
    if epoch is not None:
        payload["epoch"] = epoch
    if fork_of is not None:
        payload["fork_of"] = fork_of
    await send_task_event(writer, config, "usage_event", **payload)


def _apply_optional_turn_metadata(
    payload: dict[str, Any],
    *,
    context_epoch: int | None,
    verified_after_change: bool | None,
    verification_failed: bool | None,
) -> None:
    if context_epoch is not None:
        if not is_non_negative_int(context_epoch):
            raise ValueError("invalid context epoch")
        payload["context_epoch"] = context_epoch
    if verified_after_change is not None:
        if type(verified_after_change) is not bool:
            raise ValueError("invalid verified_after_change")
        payload["verified_after_change"] = verified_after_change
    if verification_failed is not None:
        if type(verification_failed) is not bool:
            raise ValueError("invalid verification_failed")
        payload["verification_failed"] = verification_failed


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
    context_epoch: int | None = None,
    verified_after_change: bool | None = None,
    verification_failed: bool | None = None,
) -> Path | None:
    if config.checkpoint_root is None:
        return None
    if not is_non_negative_int(no_progress_actions):
        raise ValueError("invalid no-progress action count")
    if (
        not is_non_negative_int(consecutive_compaction_deferrals)
        or consecutive_compaction_deferrals > MAX_CONSECUTIVE_COMPACTION_DEFERRALS
    ):
        raise ValueError("invalid consecutive compaction deferral count")
    if (budget_new_tokens is None) != (previous_prompt_tokens is None):
        raise ValueError("incomplete token budget state")
    if budget_new_tokens is not None and any(
        not is_non_negative_int(value) for value in (budget_new_tokens, previous_prompt_tokens)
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
        or suspension_reason not in SUSPENSION_REASONS
        or (suspension_reason == "compaction" and not compaction_deferred)
    ):
        raise ValueError("invalid checkpoint suspension reason")
    if (
        compaction_deferred
        and consecutive_compaction_deferrals == 0
        and suspension_reason not in BUDGET_SUSPENSION_REASONS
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
    _apply_optional_turn_metadata(
        payload,
        context_epoch=context_epoch,
        verified_after_change=verified_after_change,
        verification_failed=verification_failed,
    )
    content = json.dumps(payload, sort_keys=True, separators=(",", ":"))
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
    await send_task_event(
        writer,
        config,
        "checkpoint",
        turn=turn,
        state_ref=str(state_ref),
        commits_so_far=commits_so_far,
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
    context_epoch: int | None = None,
    verified_after_change: bool | None = None,
    verification_failed: bool | None = None,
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
        context_epoch=context_epoch,
        verified_after_change=verified_after_change,
        verification_failed=verification_failed,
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
    content_bytes = canonical_json_bytes(payload)
    content = content_bytes.decode("utf-8")
    content_digest = sha256_hex(content_bytes)[:16]
    safe_task = safe_task_id(config.task_id)
    path = (
        config.checkpoint_root
        / safe_task
        / "rollovers"
        / (f"k0-{k0.through_turn:06d}-{k0.source_sha256[:16]}-{content_digest}.json")
    )
    publish_immutable_checkpoint(path, content)
    return path


async def emit_context_checkpoint(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    checkpoint: ContextCheckpoint,
    request_id: str | None = None,
) -> None:
    await send_task_event(
        writer,
        config,
        "context_checkpoint",
        request_id=request_id,
        **_checkpoint_event_fields(checkpoint),
    )


def _checkpoint_event_fields(checkpoint: ContextCheckpoint) -> dict[str, Any]:
    return {
        "epoch": checkpoint.epoch,
        "turn": checkpoint.turn,
        "checkpoint_ref": checkpoint.checkpoint_ref,
        "cache_key": asdict(checkpoint.cache_key),
    }


async def emit_context_epoch_advanced(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    *,
    request_id: str,
    checkpoint: ContextCheckpoint,
    folded_from_epoch: int,
    reason: str | None,
) -> None:
    await send_task_event(
        writer,
        config,
        "context_epoch_advanced",
        request_id=request_id,
        **_checkpoint_event_fields(checkpoint),
        folded_from_epoch=folded_from_epoch,
        reason=reason,
    )


async def _emit_compaction_event(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    event_type: str,
    *,
    request_id: str,
    epoch: int,
    reason: str,
) -> None:
    await send_task_event(
        writer,
        config,
        event_type,
        request_id=request_id,
        epoch=epoch,
        reason=cap_utf8(reason, MAX_ENVELOPE_FIELD_CHARS),
    )


async def emit_provider_boundary_degraded(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    run: Mapping[str, Any],
    exc: BaseException,
) -> None:
    await send_task_event(
        writer,
        config,
        "provider_boundary_degraded",
        request_id=run.get("request_id"),
        error_type=exc.__class__.__name__,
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


def _is_task_mission_message(
    message: Mapping[str, Any],
    expected: Mapping[str, Any],
) -> bool:
    """Match ``M`` even when ``fit_checkpoint_messages`` truncated its prose."""
    if message == expected:
        return True
    if message.get("role") != "user" or expected.get("role") != "user":
        return False
    content = message.get("content")
    expected_content = expected.get("content")
    if not isinstance(content, str) or not isinstance(expected_content, str):
        return False
    prefix = "<cambium-task>\nTask: "
    suffix = "\n</cambium-task>"
    if not (
        content.startswith(prefix)
        and content.endswith(suffix)
        and expected_content.startswith(prefix)
        and expected_content.endswith(suffix)
    ):
        return False
    if message == fit_checkpoint_messages([expected])[0]:
        return True
    marker = "…[truncated]"
    body = content[len(prefix) : -len(suffix)]
    expected_body = expected_content[len(prefix) : -len(suffix)]
    return body.endswith(marker) and expected_body.startswith(body[: -len(marker)])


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
    initial_trunk, initial_tail = partition_summary_trunk(initial_prompt["messages"])
    rest = copy.deepcopy(transcript_snapshot)
    if len(initial_trunk) > 1 and rest and _is_task_mission_message(rest[0], initial_trunk[1]):
        rest = rest[1:]
    else:
        rest = [*copy.deepcopy(initial_tail), *rest]
    trunk, tail = partition_summary_trunk([*initial_trunk[:2], *rest])
    return (
        tuple(copy.deepcopy(trunk)),
        copy.deepcopy(tail),
        copy.deepcopy([*trunk[1:], *tail]),
    )


def append_context_message(
    message: dict[str, Any],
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
    in_sync = len(transcript) == max(0, len(base_messages) - 1) + len(context_continuation)
    context_continuation.append(copy.deepcopy(message))
    if in_sync:
        transcript.append(copy.deepcopy(message))
        return context_continuation, transcript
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
    state: ContinuationState,
    config: AgentConfig,
    soft_cap: int | None,
    turn_limit: bool = True,
) -> None:
    if state.finalized:
        return
    if (soft_cap is None or state.budget_new_tokens < soft_cap) and (
        not turn_limit or config.max_turns == 0 or turn < config.max_turns - 1
    ):
        return
    state.append_message(final_synthesis_message(), config)
    if state.cast_state.phase is CastPhase.UNINITIALIZED:
        state.ensure_cast_active()
    if state.cast_state.phase in {CastPhase.ACTIVE, CastPhase.SUMMARIZING}:
        reason = (
            "soft_cap"
            if soft_cap is not None and state.budget_new_tokens >= soft_cap
            else "turn_limit"
        )
        state.step_cast(ArmFinalization(reason=reason))
    else:
        state.finalized = True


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
    at_message_cap: bool = False


@dataclass(frozen=True)
class WallPause:
    turn: int


@dataclass(frozen=True)
class BudgetPause:
    turn: int
    reason: str = "token budget exceeded during summary flush"

    def __str__(self) -> str:
        return self.reason


@dataclass(frozen=True, slots=True)
class CompactionEnv:
    """Loop-invariant execution environment shared across compaction attempts."""

    config: AgentConfig
    router: Diffundo
    tier: ProviderTier
    model: str
    writer: asyncio.StreamWriter | None
    progress: AgentProgress
    tools: list[dict[str, Any]]
    provider_compat: Mapping[str, tuple[str, str | None]]
    provider_boundaries: Mapping[str, Mapping[str, Any]]
    absolute_wall_deadline: float
    admission_deadline: float
    wall_deadline: float
    run_request_id: str | None = None
    budget_usd: float | None = None
    inherited_redacted: bool = False
    usage_fork_of: str | None = None
    finalization_cap: int | None = None
    soft_cap: int | None = None
    max_context_messages: int = MAX_CONTEXT_MESSAGES
    remaining_turns: int | None = None
    context_window: int | None = None


@dataclass
class ContinuationState:
    base_messages: tuple[dict[str, Any], ...] | None = None
    context_continuation: list[dict[str, Any]] = field(default_factory=list)
    current_epoch_checkpoint: ContextCheckpoint | None = None
    epoch_count: int = 0
    compaction_deferred: bool = False
    usage_epoch: int | None = None
    cumulative_usage: dict[str, int] = field(default_factory=dict)
    budget_new_tokens: int = 0
    previous_prompt_tokens: int = 0
    previous_usage_source: tuple[str, str] | None = None
    consecutive_compaction_deferrals: int = 0
    finalized: bool = False
    transcript: list[dict[str, Any]] = field(default_factory=list)
    cast_state: CastState = field(default_factory=CastState)

    def _sync_fields_from_cast(self) -> None:
        self.epoch_count = self.cast_state.epoch
        self.consecutive_compaction_deferrals = min(
            self.cast_state.deferrals, MAX_CONSECUTIVE_COMPACTION_DEFERRALS
        )
        self.compaction_deferred = self.cast_state.deferrals > 0
        self.finalized = self.cast_state.finalization_armed

    def ensure_cast_active(
        self,
        *,
        lineage: CastLineage | None = None,
        redacted: bool = False,
    ) -> CastState:
        """Ensure ``cast_state`` is ACTIVE and synchronized with legacy attributes."""
        if self.cast_state.phase is CastPhase.UNINITIALIZED:
            resolved_lineage = (
                lineage
                if lineage is not None
                else (
                    CastLineage.SEMANTIC
                    if redacted
                    else CastLineage.EXACT
                    if self.current_epoch_checkpoint is not None
                    else CastLineage.FRESH
                )
            )
            self.cast_state, _ = cast_step(
                self.cast_state,
                InitContext(
                    epoch=self.epoch_count,
                    lineage=resolved_lineage,
                    redacted=redacted,
                ),
            )
        elif self.cast_state.phase is CastPhase.PAUSED:
            self.cast_state, _ = cast_step(self.cast_state, ResumePause(epoch=self.epoch_count))
        if self.cast_state.phase is CastPhase.ACTIVE:
            deferrals = max(
                self.consecutive_compaction_deferrals,
                1 if self.compaction_deferred else 0,
            )
            if (
                self.cast_state.epoch != self.epoch_count
                or self.cast_state.deferrals != deferrals
                or self.cast_state.finalization_armed != self.finalized
            ):
                self.cast_state = replace(
                    self.cast_state,
                    epoch=self.epoch_count,
                    deferrals=deferrals,
                    finalization_armed=self.finalized,
                )
        return self.cast_state

    def step_cast(
        self,
        event: CastEvent,
        *,
        max_deferrals: int = MAX_CONSECUTIVE_COMPACTION_DEFERRALS,
        max_summary_attempts: int = 2,
    ) -> tuple[CastEffect, ...]:
        """Advance ``cast_state`` through :func:`cast_step` and sync legacy fields."""
        self.cast_state, effects = cast_step(
            self.cast_state,
            event,
            max_deferrals=max_deferrals,
            max_summary_attempts=max_summary_attempts,
        )
        self._sync_fields_from_cast()
        return effects

    def sync_transcript(self) -> None:
        self.transcript = sync_context_transcript(
            self.base_messages, self.context_continuation, self.transcript
        )

    def append_message(self, message: dict[str, Any], config: AgentConfig) -> None:
        self.context_continuation, self.transcript = append_context_message(
            message, self.base_messages, self.context_continuation, self.transcript, config
        )

    def append_messages(self, messages: Sequence[dict[str, Any]]) -> None:
        if self.base_messages is None:
            self.transcript.extend(messages)
            return
        in_sync = len(self.transcript) == max(0, len(self.base_messages) - 1) + len(
            self.context_continuation
        )
        self.context_continuation.extend(copy.deepcopy(message) for message in messages)
        if in_sync:
            self.transcript.extend(copy.deepcopy(message) for message in messages)
            return
        self.sync_transcript()

    def drop_finalization(self) -> None:
        self.context_continuation, self.transcript = drop_finalization_directive(
            self.context_continuation, self.transcript, self.base_messages
        )

    def reset_budget(self) -> None:
        self.budget_new_tokens = 0
        self.previous_prompt_tokens = 0
        self.previous_usage_source = None

    def adopt_epoch(self, epoch: int) -> None:
        self.epoch_count = self.usage_epoch = epoch
        if self.cast_state.phase is CastPhase.UNINITIALIZED:
            self.cast_state, _ = cast_step(self.cast_state, InitContext(epoch=epoch))
        elif self.cast_state.epoch != epoch:
            self.cast_state = replace(self.cast_state, epoch=epoch)


def account_usage(
    state: ContinuationState, result: CallResult, *, is_summary: bool = False
) -> None:
    state.cumulative_usage = accumulate_usage(state.cumulative_usage, result.usage)
    if is_summary:
        charge, _ = usage_budget_charge(result.usage, 0)
        state.budget_new_tokens += charge
        return
    source = (result.provider, result.model)
    if state.previous_usage_source != source:
        state.previous_prompt_tokens = 0
    charge, state.previous_prompt_tokens = usage_budget_charge(
        result.usage, state.previous_prompt_tokens
    )
    state.previous_usage_source = source
    state.budget_new_tokens += charge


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
    env: CompactionEnv,
    turn: int,
    prompt: dict[str, Any],
    provider_errors: Sequence[ProviderError],
    exc: BaseException | None,
    usage_epoch: int | None,
) -> None:
    if env.writer is None:
        return
    failure_events = attempt_failure_usage_events(
        provider_errors,
        turn=turn,
        router=env.router,
        prompt=prompt,
        call_kind="summary",
        exc=exc,
        model=env.model,
    )
    for failure_event in failure_events:
        await emit_usage_event(
            env.writer,
            env.config,
            failure_event,
            epoch=usage_epoch,
            fork_of=env.usage_fork_of,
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
            await send_task_event(writer, config, "log", message=safe_omission)
        return entry, evidence_error
    return None, evidence_error


async def _record_summary_usage_and_parse(
    *,
    env: CompactionEnv,
    summary_result: CallResult | None,
    sent_summary_prompt: dict[str, Any],
    expectation: Any,
    turn: int,
    state: ContinuationState,
) -> tuple[SummaryEntry | None, BudgetPause | None]:
    if summary_result is None:
        raise ContextForkError("summary provider call returned no result")
    # A served call was paid for even when its content is about to be rejected:
    # validate, emit, and accumulate usage before parsing so retried attempts
    # are never dropped from accounting (conservation of provider calls).
    if (error := usage_error(summary_result.usage)) is not None:
        raise ContextForkError(f"summary {error}")
    if env.writer is not None:
        await emit_usage_event(
            env.writer,
            env.config,
            success_usage_event(
                summary_result,
                turn,
                prompt=sent_summary_prompt,
                call_kind="summary",
            ),
            epoch=state.usage_epoch,
            fork_of=env.usage_fork_of,
        )
    account_usage(state, summary_result, is_summary=True)
    arm_finalization(turn, state=state, config=env.config, soft_cap=env.soft_cap, turn_limit=False)
    if (
        env.finalization_cap is not None
        and state.finalized
        and state.budget_new_tokens > env.finalization_cap
    ):
        budget_reason = "token budget exceeded during summary flush"
        state.step_cast(
            BudgetExceeded(pause_reason=CastPauseReason.TOKEN_BUDGET, reason=budget_reason)
        )
        return None, BudgetPause(turn, budget_reason)
    declared_summary_model = env.router.declared_model(summary_result.provider)
    if declared_summary_model and summary_result.model != declared_summary_model:
        raise ContextForkError("summary response model mismatch")
    return parse_summary_response(summary_result.content, expectation), None


async def _handle_summary_contract_error(
    *,
    env: CompactionEnv,
    exc: SummaryTrunkError,
    summary_result: CallResult | None,
    summary_attempt: int,
    expectation: Any,
    turn: int,
    at_message_cap: bool,
    state: ContinuationState,
) -> tuple[SummaryEntry | None, str | None, str | None, WallPause | None]:
    """Handle one summary contract failure; returns ``(entry, retry_reason, deferred, pause)``."""
    if isinstance(exc, InvalidVerbatimEvidence) and summary_result is not None:
        repaired_entry, exc = await _repair_invalid_verbatim_evidence(
            summary_content=summary_result.content,
            exc=exc,
            expectation=expectation,
            writer=env.writer,
            config=env.config,
        )
        if repaired_entry is not None:
            return repaired_entry, None, None, None
    reason = summary_contract_reason(exc)
    safe_reason = bounded_text(reason, 256)
    if env.writer is not None:
        await send_task_event(
            env.writer,
            env.config,
            "log",
            message=f"summary_contract_failure: attempt={summary_attempt + 1}; {safe_reason}",
        )
    if time.monotonic() >= env.wall_deadline:
        wall_reason = "wall hard deadline exceeded during summary flush"
        state.step_cast(SummaryFatalError(reason=wall_reason))
        raise ContextForkError(wall_reason) from exc
    if time.monotonic() >= env.admission_deadline:
        state.step_cast(
            BudgetExceeded(
                pause_reason=CastPauseReason.WALL_CLOCK,
                reason="wall admission deadline exceeded during summary flush",
            )
        )
        return None, None, None, WallPause(turn)
    effects = state.step_cast(
        SummaryRetryableError(reason=safe_reason, at_message_cap=at_message_cap)
    )
    if any(effect.kind is CastEffectKind.RETRY_SUMMARY for effect in effects):
        return None, reason, None, None
    return None, None, safe_reason, None


def _classify_summary_call_error(
    call_error: Exception,
    *,
    env: CompactionEnv,
    turn: int,
    force: bool,
    at_message_cap: bool,
    state: ContinuationState,
) -> tuple[bool, str | None, WallPause | None]:
    """Return ``(retry_attempt, deferred_reason, wall_pause)`` or raise ``ContextForkError``."""
    if time.monotonic() >= env.wall_deadline:
        wall_reason = "wall hard deadline exceeded during summary flush"
        state.step_cast(SummaryFatalError(reason=wall_reason))
        raise ContextForkError(wall_reason) from call_error
    if time.monotonic() >= env.admission_deadline:
        state.step_cast(
            BudgetExceeded(
                pause_reason=CastPauseReason.WALL_CLOCK,
                reason="wall admission deadline exceeded during summary flush",
            )
        )
        return False, None, WallPause(turn)
    if is_content_flagged(call_error):
        flagged_reason = "summary flagged by provider content filter"
        effects = state.step_cast(
            SummaryRetryableError(reason=flagged_reason, at_message_cap=at_message_cap)
        )
        if any(effect.kind is CastEffectKind.RETRY_SUMMARY for effect in effects):
            return True, None, None
        if force:
            raise ContextForkError(flagged_reason) from call_error
        return False, flagged_reason, None
    deferred_reason = _summary_provider_error_detail(call_error)
    if _is_deferrable_summary_provider_error(call_error, force=force):
        state.step_cast(
            SummaryDeferrableError(reason=deferred_reason, at_message_cap=at_message_cap)
        )
        return False, deferred_reason, None
    state.step_cast(SummaryFatalError(reason=deferred_reason))
    raise ContextForkError(deferred_reason) from call_error


async def _run_summary_attempts(
    *,
    env: CompactionEnv,
    summary_prompt: dict[str, Any],
    expectation: Any,
    turn: int,
    force: bool,
    at_message_cap: bool,
    state: ContinuationState,
) -> tuple[SummaryEntry | None, str | None, WallPause | BudgetPause | None]:
    deferred_reason: str | None = None
    summary_caller = getattr(env.router, "summary_call", None)
    caller = summary_caller if callable(summary_caller) else env.router.call
    for summary_attempt in range(2):
        sent_summary_prompt = copy.deepcopy(summary_prompt)
        provider_errors: list[ProviderError] = []
        now = time.monotonic()
        remaining_wall_s = env.wall_deadline - now
        if remaining_wall_s <= 0:
            wall_reason = "wall hard deadline exceeded during summary flush"
            state.step_cast(SummaryFatalError(reason=wall_reason))
            raise ContextForkError(wall_reason)
        if now >= env.admission_deadline:
            state.step_cast(
                BudgetExceeded(
                    pause_reason=CastPauseReason.WALL_CLOCK,
                    reason="wall admission deadline exceeded during summary flush",
                )
            )
            return None, None, WallPause(turn)
        summary_result: CallResult | None = None
        call_error: Exception | None = None
        try:
            summary_result = await call_provider(
                caller,
                env.progress,
                env.tier,
                summary_prompt,
                model=env.model,
                budget_usd=env.budget_usd,
                remaining_wall_s=remaining_wall_s,
                admission_deadline=env.admission_deadline,
                provider_errors=provider_errors,
                allow_model_substitution=True,
            )
        except Exception as exc:
            call_error = exc
        await _emit_summary_failure_events(
            env=env,
            turn=turn,
            prompt=sent_summary_prompt,
            provider_errors=provider_errors,
            exc=call_error,
            usage_epoch=state.usage_epoch,
        )
        if call_error is not None:
            retry, deferred_reason, wall_pause = _classify_summary_call_error(
                call_error,
                env=env,
                turn=turn,
                force=force,
                at_message_cap=at_message_cap,
                state=state,
            )
            if wall_pause is not None:
                return None, None, wall_pause
            if retry:
                continue
            break
        try:
            entry, budget_pause = await _record_summary_usage_and_parse(
                env=env,
                summary_result=summary_result,
                sent_summary_prompt=sent_summary_prompt,
                expectation=expectation,
                turn=turn,
                state=state,
            )
            if budget_pause is not None:
                return None, None, budget_pause
            return entry, None, None
        except SummaryTrunkError as exc:
            repaired, retry_reason, deferred, wall_pause = await _handle_summary_contract_error(
                env=env,
                exc=exc,
                summary_result=summary_result,
                summary_attempt=summary_attempt,
                expectation=expectation,
                turn=turn,
                at_message_cap=at_message_cap,
                state=state,
            )
            if repaired is not None or wall_pause is not None:
                return repaired, None, wall_pause
            if retry_reason is not None:
                summary_prompt = correct_summary_contract_prompt(summary_prompt, retry_reason)
                continue
            deferred_reason = deferred
            break
    return None, deferred_reason, None


async def _defer_compaction(
    *,
    env: CompactionEnv,
    deferred_reason: str,
    turn: int,
    last_turn_checkpoint: int | None,
    trunk_len: int,
    raw_tail_len: int,
    commits_so_far: list[str],
    code_changed: bool,
    verified_after_change: bool = False,
    verification_failed: bool = False,
    no_progress_actions: int,
    request_id: str,
    prior_epoch: int,
    state: ContinuationState,
) -> CompactionPause | None:
    if state.cast_state.phase is CastPhase.SUMMARIZING:
        state.step_cast(
            SummaryDeferrableError(
                reason=deferred_reason,
                at_message_cap=trunk_len + raw_tail_len >= env.max_context_messages,
            )
        )
    should_pause = (
        state.cast_state.phase is CastPhase.PAUSED
        or state.consecutive_compaction_deferrals >= MAX_CONSECUTIVE_COMPACTION_DEFERRALS
        or trunk_len + raw_tail_len >= env.max_context_messages
    )
    checkpoint_turn = last_turn_checkpoint if last_turn_checkpoint is not None else max(0, turn - 1)
    state_ref = await asyncio.to_thread(
        write_checkpoint_file,
        env.config,
        checkpoint_turn,
        state.transcript,
        state.cumulative_usage,
        commits_so_far,
        compaction_deferred=True,
        consecutive_compaction_deferrals=state.consecutive_compaction_deferrals,
        suspension_reason="compaction" if should_pause else None,
        code_changed=code_changed,
        no_progress_actions=no_progress_actions,
        budget_new_tokens=state.budget_new_tokens,
        previous_prompt_tokens=state.previous_prompt_tokens,
        previous_usage_source=state.previous_usage_source,
        context_epoch=state.cast_state.epoch,
        verified_after_change=verified_after_change,
        verification_failed=verification_failed,
    )
    pause = None
    if should_pause:
        if state_ref is None or env.config.checkpoint_root is None:
            raise ContextForkError("compaction pause has no checkpoint")
        pause = CompactionPause(
            deferred_reason,
            state_ref.relative_to(env.config.checkpoint_root).as_posix(),
            checkpoint_turn,
            at_message_cap=(trunk_len + raw_tail_len >= env.max_context_messages),
        )
    if env.writer is not None:
        await _emit_compaction_event(
            env.writer,
            env.config,
            "compaction_deferred",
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
    writer: asyncio.StreamWriter | None = None,
) -> tuple[list[dict[str, Any]], str | None]:
    before_entries = summary_entries(new_trunk)
    before_tokens = summary_trunk_tokens(new_trunk)
    if not config.cast_policy.rollover_due(len(before_entries), before_tokens):
        return new_trunk, None
    rolled_trunk, _projection, source_entries = rollover_summary_trunk(new_trunk)
    after_entries = summary_entries(rolled_trunk)
    after_tokens = summary_trunk_tokens(rolled_trunk)
    should_apply, warning = config.cast_policy.rollover_decision(
        before_segments=len(before_entries),
        before_tokens=before_tokens,
        after_segments=len(after_entries),
        after_tokens=after_tokens,
    )
    if warning and writer is not None:
        prefix = "cast_k0_rollover_warning" if should_apply else "cast_k0_rollover_skipped"
        await send_task_event(
            writer,
            config,
            "log",
            message=bounded_text(f"{prefix}: {warning}", 256),
        )
    if not should_apply:
        return new_trunk, None
    await asyncio.to_thread(write_cast_rollover_manifest, config, after_entries[0], source_entries)
    return rolled_trunk, "cast_k0_rollover"


def _check_compaction_gate(
    *,
    force: bool,
    config: AgentConfig,
    trunk_messages: list[dict[str, Any]],
    raw_tail: list[dict[str, Any]],
    max_context_messages: int,
    state: ContinuationState,
    remaining_turns: int | None = None,
    context_window: int | None = None,
) -> tuple[bool, bool, str]:
    """Return ``(proceed_with_flush, legacy_trimmed, gate_reason)`` before summarizing."""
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
                return False, False, "legacy_within_bounds"
            state.context_continuation = bounded
            state.sync_transcript()
            return False, True, "legacy_trimmed"
        raw_size = transcript_chars(raw_tail)
        raw_tokens = estimate_message_tokens(raw_tail)
        trunk_tokens = (
            summary_trunk_tokens(trunk_messages)
            if len(trunk_messages) >= 2
            else estimate_message_tokens(trunk_messages)
        )
        should_fold, gate_reason = should_fold_amortized(
            raw_tail_chars=raw_size,
            raw_tail_tokens=raw_tokens,
            threshold_chars=config.rolling_compact_threshold_high,
            total_messages=len(trunk_messages) + len(raw_tail),
            max_messages=max_context_messages,
            remaining_turns=remaining_turns,
            finalized=state.finalized,
            context_window=context_window,
            active_trunk_tokens=trunk_tokens,
            force=False,
        )
        if not should_fold:
            if gate_reason == "below_threshold" or (
                raw_size <= config.rolling_compact_threshold_high
                and len(trunk_messages) + len(raw_tail) < max_context_messages
            ):
                state.step_cast(TurnBelowFoldThreshold(reason=gate_reason))
            return False, False, gate_reason
        return bool(raw_tail), False, gate_reason
    if not config.context_reuse or config.checkpoint_root is None:
        return False, False, "context_reuse_disabled"
    return bool(raw_tail), False, "forced"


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
    tool observations from turn ``t`` before they can be folded away—even when
    ``kept_tail`` alone exceeds ``max_transcript_chars``, provided ``fold_tail``
    is non-empty and keeping ``kept_tail`` fits ``max_context_messages``.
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
    split = last_assistant_idx if last_assistant_idx is not None else 0
    fold_tail, kept_tail = raw_tail[:split], raw_tail[split:]

    has_substantive_fold = bool(_strip_loop_state_messages(fold_tail))
    kept_fits_messages = trunk_len + 1 + len(kept_tail) < max_context_messages
    if has_substantive_fold and kept_fits_messages:
        return fold_tail, kept_tail
    at_hard_ceiling = (
        trunk_len + len(raw_tail) >= max_context_messages
        or transcript_chars(raw_tail) > max_transcript_chars
    )
    if at_hard_ceiling:
        return raw_tail, []
    return fold_tail, kept_tail


def _fold_tail_ready(
    fold_tail: Sequence[dict[str, Any]],
    raw_tail: Sequence[dict[str, Any]],
    *,
    force: bool,
    trunk_len: int,
    max_context_messages: int,
    config: AgentConfig,
    hard_capacity: bool = False,
) -> bool:
    """Return True when ``fold_tail`` has real content and warrants a summary fold."""
    substantive_fold = _strip_loop_state_messages(fold_tail)
    if not substantive_fold:
        return False
    if force or hard_capacity:
        return True
    at_hard_ceiling = (
        trunk_len + len(raw_tail) >= max_context_messages
        or transcript_chars(raw_tail) > config.max_transcript_chars
    )
    return (
        at_hard_ceiling
        or transcript_chars(substantive_fold) > config.rolling_compact_threshold_high
    )


_LOOP_STATE_TURN_RE = re.compile(r"\A<cambium-loop-state>[^\n]*\bturn=([0-9]+)\b")


def _compute_summary_through_turn(
    fold_tail: Sequence[Mapping[str, Any]],
    kept_tail: Sequence[Mapping[str, Any]],
    existing_entries: Sequence[SummaryEntry],
    turn: int,
) -> int:
    observed_turn: int | None = None
    for message in fold_tail:
        content = message.get("content")
        if message.get("role") == "user" and isinstance(content, str):
            match = _LOOP_STATE_TURN_RE.match(content)
            if match is not None:
                parsed = int(match.group(1))
                if parsed > 0:
                    observed_turn = parsed if observed_turn is None else max(observed_turn, parsed)
    if observed_turn is not None:
        candidate = min(observed_turn, max(1, turn))
    else:
        candidate = max(1, turn - 1) if kept_tail else max(1, turn)
    if existing_entries and candidate <= existing_entries[-1].through_turn:
        return existing_entries[-1].through_turn + 1
    return candidate


def _router_supports_prompt_cache_key(
    router: Any, coding_provider: str | None, checkpoint_model: str
) -> bool:
    if router is None:
        return False
    providers: Sequence[Any] = ()
    snapshot_fn = getattr(router, "router_config_snapshot", None)
    if callable(snapshot_fn):
        try:
            snapshot = snapshot_fn()
            providers = getattr(snapshot, "providers", ()) or ()
        except Exception:
            providers = ()
    if not providers:
        providers = getattr(router, "_providers", ()) or ()
    for provider in providers:
        name = getattr(provider, "name", None)
        model = getattr(provider, "model", None)
        if coding_provider is not None and name != coding_provider:
            continue
        if model == checkpoint_model or coding_provider is not None:
            if bool(getattr(provider, "supports_prompt_cache_key", False)):
                return True
    return False


def _compute_rollover_cache_identity(
    *,
    config: AgentConfig,
    coding_provider: str | None,
    checkpoint_model: str,
    prior_cache_identity: str,
    checkpoint_boundary: Mapping[str, Any] | None,
    provider_compat: Mapping[str, tuple[str, str | None]],
    router: Any = None,
) -> str:
    """Mint a fresh cache identity for a K0 checkpoint without mutating the live router."""
    protocol, reasoning_effort = provider_compat.get(coding_provider or "", ("unknown", None))
    effective_boundary = checkpoint_boundary or default_provider_boundary(
        config, coding_provider, checkpoint_model, protocol, reasoning_effort
    )
    if provider_boundary_supports_cache_identity(effective_boundary):
        for _ in range(4):
            candidate = new_cache_identity_for_boundary(effective_boundary)
            if candidate != prior_cache_identity:
                return candidate
        return new_cache_identity_for_boundary(effective_boundary)
    if _router_supports_prompt_cache_key(router, coding_provider, checkpoint_model):
        for _ in range(4):
            candidate = f"cambium-{uuid.uuid4().hex}"
            if candidate != prior_cache_identity:
                return candidate
        return f"cambium-{uuid.uuid4().hex}"
    return ""


def _rotate_router_cache_identity(router: Any, expected_identity: str) -> None:
    """Rotate the live router cache identity only after K0 verification succeeds."""
    rotate = getattr(router, "rotate_cache_identity", None)
    if callable(rotate):
        if expected_identity and (keyword := _callback_keyword(rotate, "cache_identity")):
            rotate(**{keyword: expected_identity})
            return
        rotate()
    if not expected_identity or router_cache_identity(router) == expected_identity:
        return
    if isinstance(router, Diffundo):
        if expected_identity.startswith("cambium-"):
            router._opencode_session_id = expected_identity
        else:
            router._codex_session_id = expected_identity
        lease = router.provider_lease
        if lease is not None:
            router._provider_lease = replace(lease, cache_identity=expected_identity)


def _bounded_admitted_child_task_ids(
    messages: Sequence[Mapping[str, Any]],
    *,
    prior_ids: Sequence[str] = (),
) -> list[str]:
    """Deduplicate preserving order and retain the most recent ``MAX_ENVELOPE_ITEMS`` ids."""
    deduped = list(dict.fromkeys([*prior_ids, *extract_delegate_child_task_ids(messages)]))
    return deduped[-MAX_ENVELOPE_ITEMS:]


async def _commit_compaction_epoch(
    *,
    env: CompactionEnv,
    turn: int,
    prior_epoch: int,
    trunk_messages: list[dict[str, Any]],
    fold_tail: list[dict[str, Any]],
    kept_tail: list[dict[str, Any]],
    summary_entry: SummaryEntry,
    code_changed: bool,
    verified_after_change: bool,
    verification_failed: bool,
    no_progress_actions: int,
    state: ContinuationState,
) -> tuple[list[dict[str, Any]], ContextCheckpoint, str | None]:
    """Append the new summary entry, roll over if due, and publish/verify the epoch."""
    new_trunk, rollover_reason = await _apply_cast_rollover_if_due(
        new_trunk=append_summary_entry(trunk_messages, summary_entry),
        config=env.config,
        writer=env.writer,
    )
    coding_provider, checkpoint_model, coding_cache_identity = _resolve_coding_lease(
        env.router, state.current_epoch_checkpoint, rollover_reason, env.model
    )
    checkpoint_boundary = (
        env.provider_boundaries.get(coding_provider) if coding_provider is not None else None
    )
    if rollover_reason is not None:
        prior_cache_identity = coding_cache_identity or (
            state.current_epoch_checkpoint.cache_key.cache_identity
            if state.current_epoch_checkpoint is not None
            else ""
        )
        coding_cache_identity = _compute_rollover_cache_identity(
            config=env.config,
            coding_provider=coding_provider,
            checkpoint_model=checkpoint_model,
            prior_cache_identity=prior_cache_identity,
            checkpoint_boundary=checkpoint_boundary,
            provider_compat=env.provider_compat,
            router=env.router,
        )
    prior_child_ids = (
        state.current_epoch_checkpoint.admitted_child_task_ids
        if state.current_epoch_checkpoint is not None
        else ()
    )
    inherited_redacted = (
        env.inherited_redacted
        or state.cast_state.redacted
        or (
            state.current_epoch_checkpoint is not None
            and state.current_epoch_checkpoint.cache_key.redacted
        )
    )
    checkpoint = await asyncio.to_thread(
        write_epoch_checkpoint,
        env.config,
        turn=turn,
        epoch=prior_epoch + 1,
        provider_messages=copy.deepcopy(new_trunk),
        continuation_suffix=copy.deepcopy(kept_tail),
        admitted_child_task_ids=_bounded_admitted_child_task_ids(
            [*fold_tail, *kept_tail], prior_ids=prior_child_ids
        ),
        provider=coding_provider,
        model=checkpoint_model,
        tools_sha256=tools_sha256(env.tools),
        cache_identity=coding_cache_identity,
        provider_compat=env.provider_compat,
        provider_boundary=checkpoint_boundary,
        inherited_redacted=False if rollover_reason is not None else inherited_redacted,
        code_changed=code_changed,
        verified_after_change=verified_after_change,
        verification_failed=verification_failed,
        no_progress_actions=no_progress_actions,
        budget_new_tokens=state.budget_new_tokens,
        previous_prompt_tokens=0,
        cumulative_usage=state.cumulative_usage,
        wall_deadline=env.absolute_wall_deadline,
    )
    if checkpoint is None:
        raise ContextForkError("summary flush has no checkpoint root")
    verified = await asyncio.to_thread(
        load_epoch_checkpoint, env.config, checkpoint.checkpoint_ref, expect_task_id=True
    )
    return new_trunk, verified, rollover_reason


async def _emit_compaction_published(
    env: CompactionEnv,
    *,
    emit_epoch_advanced: bool,
    request_id: str,
    checkpoint: ContextCheckpoint,
    prior_epoch: int,
    rollover_reason: str | None,
) -> None:
    if env.writer is None:
        return
    if emit_epoch_advanced:
        await emit_context_epoch_advanced(
            env.writer,
            env.config,
            request_id=request_id,
            checkpoint=checkpoint,
            folded_from_epoch=prior_epoch,
            reason=rollover_reason,
        )
    else:
        await emit_context_checkpoint(env.writer, env.config, checkpoint, request_id=request_id)


async def _execute_compaction_fold(
    *,
    env: CompactionEnv,
    turn: int,
    force: bool,
    prior_epoch: int,
    request_id: str,
    trunk_messages: list[dict[str, Any]],
    raw_tail_len: int,
    fold_tail: list[dict[str, Any]],
    kept_tail: list[dict[str, Any]],
    commits_so_far: list[str],
    code_changed: bool,
    verified_after_change: bool,
    verification_failed: bool,
    no_progress_actions: int,
    last_turn_checkpoint: int | None,
    state: ContinuationState,
) -> tuple[
    tuple[list[dict[str, Any]], ContextCheckpoint, str | None] | None,
    CompactionPause | WallPause | BudgetPause | None,
]:
    existing_entries = summary_entries(trunk_messages)
    summary_through_turn = _compute_summary_through_turn(
        fold_tail, kept_tail, existing_entries, turn
    )
    summary_prompt, expectation = build_summary_request(
        trunk_messages,
        fold_tail,
        through_turn=summary_through_turn,
        summary_policy=(env.config.prompt_policy or {}).get("summary"),
        tools=env.tools,
    )
    at_message_cap = len(trunk_messages) + raw_tail_len >= env.max_context_messages
    summary_entry, deferred_reason, pause = await _run_summary_attempts(
        env=env,
        summary_prompt=summary_prompt,
        expectation=expectation,
        turn=turn,
        force=force,
        at_message_cap=at_message_cap,
        state=state,
    )
    if pause is not None:
        return None, pause
    if time.monotonic() >= env.wall_deadline:
        wall_reason = "wall hard deadline exceeded during summary flush"
        if state.cast_state.phase is CastPhase.SUMMARIZING:
            state.step_cast(SummaryFatalError(reason=wall_reason))
        raise ContextForkError(wall_reason)
    if summary_entry is None:
        assert deferred_reason is not None
        if force:
            raise ContextForkError(deferred_reason)
        compaction_pause = await _defer_compaction(
            env=env,
            deferred_reason=deferred_reason,
            turn=turn,
            last_turn_checkpoint=last_turn_checkpoint,
            trunk_len=len(trunk_messages),
            raw_tail_len=raw_tail_len,
            commits_so_far=commits_so_far,
            code_changed=code_changed,
            verified_after_change=verified_after_change,
            verification_failed=verification_failed,
            no_progress_actions=no_progress_actions,
            request_id=request_id,
            prior_epoch=prior_epoch,
            state=state,
        )
        return None, compaction_pause
    committed = await _commit_compaction_epoch(
        env=env,
        turn=turn,
        prior_epoch=prior_epoch,
        trunk_messages=trunk_messages,
        fold_tail=fold_tail,
        kept_tail=kept_tail,
        summary_entry=summary_entry,
        code_changed=code_changed,
        verified_after_change=verified_after_change,
        verification_failed=verification_failed,
        no_progress_actions=no_progress_actions,
        state=state,
    )
    return committed, None


async def bound_context_continuation(
    turn: int,
    *,
    env: CompactionEnv,
    state: ContinuationState,
    commits_so_far: list[str],
    force: bool = False,
    no_progress_actions: int = 0,
    code_changed: bool = False,
    verified_after_change: bool = False,
    verification_failed: bool = False,
    last_turn_checkpoint: int | None = None,
) -> tuple[bool, str | CompactionPause | WallPause | BudgetPause | None, ContinuationState]:
    """Flush only the raw tail into one immutable semantic summary entry."""
    # Keep field reassignment local until the fold returns; preserve shared message objects.
    state = replace(state)
    if state.base_messages is None:
        return False, None, state
    try:
        trunk_messages, legacy_tail = partition_summary_trunk(state.base_messages)
    except SummaryTrunkError as exc:
        return False, str(exc), state
    inherited_redacted = env.inherited_redacted or (
        state.current_epoch_checkpoint is not None
        and state.current_epoch_checkpoint.cache_key.redacted
    )
    state.ensure_cast_active(redacted=inherited_redacted)
    raw_tail = [*legacy_tail, *copy.deepcopy(state.context_continuation)]
    proceed, legacy_trimmed, gate_reason = _check_compaction_gate(
        force=force,
        config=env.config,
        trunk_messages=trunk_messages,
        raw_tail=raw_tail,
        max_context_messages=env.max_context_messages,
        state=state,
        remaining_turns=env.remaining_turns,
        context_window=env.context_window,
    )
    if not proceed:
        return legacy_trimmed, None, state

    fold_tail, kept_tail = _select_fold_range(
        raw_tail,
        force=force,
        trunk_len=len(trunk_messages),
        max_context_messages=env.max_context_messages,
        max_transcript_chars=env.config.max_transcript_chars,
    )
    if not _fold_tail_ready(
        fold_tail,
        raw_tail,
        force=force,
        trunk_len=len(trunk_messages),
        max_context_messages=env.max_context_messages,
        config=env.config,
        hard_capacity=gate_reason == "hard_capacity",
    ):
        return False, None, state

    request_id = (
        env.run_request_id
        if isinstance(env.run_request_id, str) and env.run_request_id
        else make_request_id("run")
    )
    prior_epoch = state.epoch_count
    local_checkpoint = (
        state.current_epoch_checkpoint is not None
        and state.current_epoch_checkpoint.task_id == env.config.task_id
        and state.current_epoch_checkpoint.generation == env.config.generation
    )
    emit_epoch_advanced = local_checkpoint or (
        state.current_epoch_checkpoint is None and prior_epoch == 0
    )
    state.step_cast(StartFold(forced=force, reason=gate_reason))
    try:
        committed, pause = await _execute_compaction_fold(
            env=env,
            turn=turn,
            force=force,
            prior_epoch=prior_epoch,
            request_id=request_id,
            trunk_messages=trunk_messages,
            raw_tail_len=len(raw_tail),
            fold_tail=fold_tail,
            kept_tail=kept_tail,
            commits_so_far=commits_so_far,
            code_changed=code_changed,
            verified_after_change=verified_after_change,
            verification_failed=verification_failed,
            no_progress_actions=no_progress_actions,
            last_turn_checkpoint=last_turn_checkpoint,
            state=state,
        )
    except Exception as exc:
        failure_reason = cap_utf8(
            str(exc).strip() or exc.__class__.__name__, MAX_ENVELOPE_FIELD_CHARS
        )
        if state.cast_state.phase is CastPhase.SUMMARIZING:
            state.step_cast(SummaryFatalError(reason=failure_reason))
        if env.writer is not None:
            await _emit_compaction_event(
                env.writer,
                env.config,
                "compaction_failed",
                request_id=request_id,
                epoch=max(1, prior_epoch),
                reason=failure_reason,
            )
        return False, failure_reason, state

    if committed is None:
        return False, pause, state
    new_trunk, checkpoint, rollover_reason = committed
    effects = state.step_cast(
        SummarySucceeded(
            k0_rollover=rollover_reason is not None,
            redacted=checkpoint.cache_key.redacted,
            lineage=(CastLineage.SEMANTIC if checkpoint.cache_key.redacted else CastLineage.EXACT),
        )
    )
    if any(effect.kind is CastEffectKind.ROTATE_CACHE_IDENTITY for effect in effects):
        _rotate_router_cache_identity(env.router, checkpoint.cache_key.cache_identity)
    state.base_messages = tuple(copy.deepcopy(new_trunk))
    state.context_continuation = copy.deepcopy(kept_tail)
    state.current_epoch_checkpoint = checkpoint
    state.adopt_epoch(checkpoint.epoch)
    state.previous_prompt_tokens = 0
    state.previous_usage_source = None
    state.sync_transcript()
    await _emit_compaction_published(
        env,
        emit_epoch_advanced=emit_epoch_advanced,
        request_id=request_id,
        checkpoint=checkpoint,
        prior_epoch=prior_epoch,
        rollover_reason=rollover_reason,
    )
    return True, None, state
