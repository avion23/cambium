"""Canonical, read-only branch state projection.

The supervisor event log is the authority.  This module only folds event
records into immutable values; it does not open a session, inspect Git, or
perform any other I/O.  ``inspect_state`` is the small read path used by the
CLI and by later model/operator projections.

``reduce`` is the explicit ``(BranchState, Event) -> BranchState`` transition:
each recognized kind maps to one reducer, metadata-only kinds advance only the
durable watermark, and unknown kinds are counted rather than absorbed.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable, Mapping
from dataclasses import replace
from typing import Any

from .branch_model import (
    SCHEMA_VERSION,
    TERMINAL_LIFECYCLES,
    Artifacts,
    Authority,
    BranchState,
    CacheDescriptor,
    Child,
    Context,
    Control,
    FailureSource,
    Identity,
    Knowledge,
    Lifecycle,
    Mission,
    Resources,
    ResultEnvelope,
    TerminalAction,
    ToolObservation,
    Usage,
    cache_from_value,
    finite_nonnegative,
    mapping_pairs,
    optional_bool,
    optional_string,
    parse_failure_source,
    terminal_action_from_value,
)
from .branch_refs import tool_ref
from .event_replay import is_recoverable_merge_failure
from .stats import row_cached, row_input, row_output, row_total

_LIFECYCLE_RANK = {
    **{
        lifecycle: rank
        for rank, lifecycle in enumerate(
            (
                Lifecycle.UNKNOWN,
                Lifecycle.QUEUED,
                Lifecycle.STARTING,
                Lifecycle.ACTIVE,
                Lifecycle.SUSPENDED,
                Lifecycle.JOINING,
                Lifecycle.VERIFYING,
                Lifecycle.PUBLISHING,
            )
        )
    },
    **dict.fromkeys(TERMINAL_LIFECYCLES, 8),
}
_FAILED_LIFECYCLES = frozenset({Lifecycle.FAILED, Lifecycle.CANCELLED, Lifecycle.REJECTED})
_RESULT_LIFECYCLES = {
    Lifecycle.SUCCEEDED.value: Lifecycle.SUCCEEDED,
    Lifecycle.CANCELLED.value: Lifecycle.CANCELLED,
    Lifecycle.REJECTED.value: Lifecycle.REJECTED,
    Lifecycle.SUSPENDED.value: Lifecycle.SUSPENDED,
    Lifecycle.FAILED.value: Lifecycle.FAILED,
    "timeout": Lifecycle.FAILED,
    "unresolvable": Lifecycle.FAILED,
}


def _status_lifecycle(status: str | None) -> Lifecycle | None:
    return None if status is None else _RESULT_LIFECYCLES.get(status)


_TERMINAL_RESULT_STATUSES = frozenset(
    status for status, lifecycle in _RESULT_LIFECYCLES.items() if lifecycle in _FAILED_LIFECYCLES
)
# Lifecycle target of each event kind that moves a branch along its lifecycle.
_LIFECYCLE_EVENTS = {
    "task_queued": Lifecycle.QUEUED,
    "spawned": Lifecycle.STARTING,
    "init": Lifecycle.STARTING,
    "ready": Lifecycle.ACTIVE,
    "run_task": Lifecycle.ACTIVE,
    "worker_reused": Lifecycle.STARTING,
    "reuse_ready": Lifecycle.SUCCEEDED,
    "heartbeat": Lifecycle.ACTIVE,
    "checkpoint": Lifecycle.ACTIVE,
    "provider_boundary_degraded": Lifecycle.ACTIVE,
    "compaction_failed": Lifecycle.ACTIVE,
    "compaction_deferred": Lifecycle.ACTIVE,
    "compaction_paused": Lifecycle.SUSPENDED,
    "task_suspended": Lifecycle.SUSPENDED,
    "context_resume": Lifecycle.ACTIVE,
    "context_checkpoint": Lifecycle.ACTIVE,
    "context_epoch_advanced": Lifecycle.ACTIVE,
    "k0_rollover": Lifecycle.ACTIVE,
    "context_fork": Lifecycle.ACTIVE,
    "context_fork_skipped": Lifecycle.ACTIVE,
    "restart_scheduled": Lifecycle.STARTING,
    "recover": Lifecycle.STARTING,
    "timeout": Lifecycle.FAILED,
    "fatal_error": Lifecycle.FAILED,
    "provider_infeasible": Lifecycle.FAILED,
    "resource_denied": Lifecycle.FAILED,
    "worker_failed": Lifecycle.FAILED,
    "worker_terminated": Lifecycle.FAILED,
    "task_failed": Lifecycle.FAILED,
    "cancelled": Lifecycle.CANCELLED,
    "task_cancelled": Lifecycle.CANCELLED,
}
_EXIT_SUCCESS_REASONS = frozenset({"done", "succeeded", "success"})
_AUTHORITATIVE_FAILURE_KINDS = frozenset(
    {
        "worker_failed",
        "worker_terminated",
        "task_failed",
        "fatal_error",
        "cancelled",
        "task_cancelled",
    }
)
_BLOCKING_FAILURE_KINDS = frozenset(
    {
        "timeout",
        "fatal_error",
        "provider_infeasible",
        "resource_denied",
        "worker_failed",
        "worker_terminated",
        "task_failed",
    }
)
_INTEGRATION_KINDS = frozenset(
    {"child_integrated", "merge_committed", "merge_reconciled", "resolver_succeeded"}
)
_ARTIFACT_LIFECYCLES = {
    "merge_started": Lifecycle.PUBLISHING,
    "child_integration_prepared": Lifecycle.JOINING,
    "child_integrated": Lifecycle.JOINING,
    "merge_committed": Lifecycle.SUCCEEDED,
    "merge_reconciled": Lifecycle.SUCCEEDED,
    "resolver_succeeded": Lifecycle.SUCCEEDED,
    "merge_failed": Lifecycle.FAILED,
    "join_invariant_failed": Lifecycle.FAILED,
}
_RESOURCE_SIGNALS = (
    "context_pressure",
    "uncached_token_pressure",
    "cache_affinity",
    "cache_warmth",
    "quota_pressure",
    "cash_pressure",
    "delegation_overhead",
)
_CONTEXT_METRICS = ("summary_segments", "raw_tail_tokens", "raw_tail_bytes", "raw_tail_messages")
_ENVELOPE_KEYS = frozenset({"kind", "type", "seq", "payload", "ts", "monotonic_ms"})
_BLOCKER_LIMIT = 256
_UNKNOWN_EVENT_KIND_LIMIT = 256
_DEFERRAL_COUNT_RE = re.compile(r"\Adeferred \(count=([0-9]+)\)")
_MISSING = object()


def _nonnegative_int(value: Any) -> int | None:
    number = finite_nonnegative(value)
    return None if number is None else int(number)


def _value(values: Mapping[str, Any], *keys: str, default: Any = None) -> Any:
    """Return the value of the first present key, even when it is null."""
    for key in keys:
        if key in values:
            return values[key]
    return default


def _strings_value(values: Mapping[str, Any], *keys: str) -> tuple[str, ...] | None:
    value = _value(values, *keys, default=_MISSING)
    if value is _MISSING:
        return None
    if isinstance(value, str):
        return (value,) if value else ()
    if isinstance(value, list | tuple):
        return tuple(item for item in value if isinstance(item, str) and item)
    return ()


def _task_id(values: Mapping[str, Any]) -> str | None:
    return optional_string(values.get("task_id"))


def _parent_id(values: Mapping[str, Any]) -> str | None:
    return optional_string(_value(values, "parent_task_id", "parent_branch_id"))


def _present(value: Any, **fields: Any) -> Any:
    """Replace only the fields an event actually recorded."""
    updates = {key: item for key, item in fields.items() if item is not None}
    return replace(value, **updates) if updates else value


def _prepare_identity(
    state: BranchState, values: Mapping[str, Any], *, prefer_parent: bool = False
) -> BranchState:
    task_id = _task_id(values)
    parent_id = _parent_id(values)
    candidate = optional_string(values.get("branch_id")) or task_id
    if prefer_parent and parent_id is not None:
        candidate = parent_id
    identity = state.identity
    branch_id = identity.branch_id or candidate
    parent_branch_id = identity.parent_branch_id
    if parent_id is not None and parent_id != task_id and branch_id == task_id:
        parent_branch_id = parent_id
    updated = replace(
        identity,
        session_id=optional_string(values.get("session_id")) or identity.session_id,
        branch_id=branch_id,
        parent_branch_id=parent_branch_id,
    )
    return state if updated == identity else replace(state, identity=updated)


def _child(state: BranchState, task_id: str | None) -> Child | None:
    """Return the named child; the root identity shadows a same-named child."""
    if task_id is None or task_id == state.identity.branch_id:
        return None
    return next((child for child in state.children if child.branch_id == task_id), None)


def _is_root(state: BranchState, task_id: str | None) -> bool:
    return task_id is None or task_id == state.identity.branch_id


def _branch(state: BranchState, task_id: str) -> Child | BranchState | None:
    """Return the child or root a branch-scoped event names; None when foreign."""
    child = _child(state, task_id)
    return child if child is not None else state if _is_root(state, task_id) else None


def _put_child(state: BranchState, child: Child) -> BranchState:
    children = tuple(child if old.branch_id == child.branch_id else old for old in state.children)
    return replace(state, children=children)


def _set_branch(state: BranchState, branch: Child | BranchState, **changes: Any) -> BranchState:
    """Apply lifecycle/result changes to a child, or to the root identity and result."""
    if isinstance(branch, Child):
        return _put_child(state, replace(branch, **changes))
    if "lifecycle" in changes:
        changes["identity"] = replace(state.identity, lifecycle=changes.pop("lifecycle"))
    return replace(state, **changes)


def _ensure_child(
    state: BranchState, child_id: str, parent_id: str | None, *, kind: str | None = None
) -> tuple[BranchState, Child]:
    existing = next((child for child in state.children if child.branch_id == child_id), None)
    if existing is not None:
        return state, existing
    child = Child(
        branch_id=child_id,
        parent_branch_id=parent_id,
        admission_index=len(state.children),
        kind=kind,
    )
    return replace(state, children=(*state.children, child)), child


_SUSPENDED_RESUMABLE = frozenset(
    {
        Lifecycle.STARTING,
        Lifecycle.ACTIVE,
        Lifecycle.JOINING,
        Lifecycle.VERIFYING,
        Lifecycle.PUBLISHING,
    }
)


def _transition(
    current: Lifecycle,
    desired: Lifecycle,
    *,
    allow_regression: bool = False,
    restart: bool = False,
    terminal_authoritative: bool = False,
) -> Lifecycle:
    if restart or (terminal_authoritative and desired in TERMINAL_LIFECYCLES):
        return desired
    if current in TERMINAL_LIFECYCLES:
        return current
    if current is Lifecycle.SUSPENDED and desired in _SUSPENDED_RESUMABLE:
        return desired
    if allow_regression or _LIFECYCLE_RANK[desired] >= _LIFECYCLE_RANK[current]:
        return desired
    return current


def _provider_values(values: Mapping[str, Any]) -> tuple[str | None, str | None]:
    metadata = values.get("provider_metadata")
    metadata = metadata if isinstance(metadata, Mapping) else {}
    provider = optional_string(values.get("provider")) or optional_string(metadata.get("provider"))
    model = optional_string(values.get("model")) or optional_string(metadata.get("model"))
    return provider, model


def _assignment_values(values: Mapping[str, Any]) -> tuple[str | None, str | None]:
    """Return provider/model admitted as the coding assignment."""
    provider = optional_string(values.get("assigned_provider")) or optional_string(
        values.get("provider")
    )
    return provider, optional_string(values.get("model"))


def _assign_resources(resources: Resources, provider: str | None, model: str | None) -> Resources:
    assigned_provider = provider or resources.assigned_provider
    assigned_model = model or resources.assigned_model
    lease = assigned_provider
    if assigned_provider is not None and assigned_model is not None:
        lease = f"{assigned_provider}/{assigned_model}"
    return replace(
        resources,
        provider=assigned_provider or resources.provider,
        model=assigned_model or resources.model,
        assigned_provider=assigned_provider,
        assigned_model=assigned_model,
        provider_lease=lease,
    )


def _assign_child(child: Child, provider: str | None, model: str | None) -> Child:
    return replace(
        child,
        provider=provider or child.provider,
        model=model or child.model,
        assigned_provider=provider or child.assigned_provider,
        assigned_model=model or child.assigned_model,
    )


def _update_serving(value: Any, provider: str | None, model: str | None) -> Any:
    return replace(
        value,
        serving_provider=provider or value.serving_provider,
        serving_model=model or value.serving_model,
    )


def _accepts_assignment(
    value: Resources | Child, values: Mapping[str, Any], provider: str | None
) -> bool:
    """A non-summary call confirms the incumbent or a successful agent fallback."""
    if values.get("call_kind") == "summary":
        return False
    incumbent = value.assigned_provider or value.provider
    if incumbent is None or provider == incumbent:
        return True
    return bool(
        provider
        and values.get("call_kind") == "agent"
        and not optional_string(values.get("failure_reason"))
        and optional_string(values.get("fell_back_from")) == incumbent
    )


def _progress(
    state: BranchState,
    values: Mapping[str, Any],
    desired: Lifecycle | None = None,
    **transition: bool,
) -> BranchState:
    task_id = _task_id(values)
    child = _child(state, task_id)
    if task_id is None or (child is None and not _is_root(state, task_id)):
        return state
    current = child if child is not None else state.identity
    generation = _nonnegative_int(values.get("generation"))
    if generation is not None:
        generation = max(current.generation or 0, generation)
    turn = _nonnegative_int(values.get("turn"))
    if turn is not None:
        turn = max(current.turn or 0, turn)
    lifecycle = current.lifecycle
    if desired is not None:
        lifecycle = _transition(lifecycle, desired, **transition)
    current_tool = child.current_tool if child is not None else state.current_tool
    if "tool" in values:
        current_tool = optional_string(values.get("tool"))
    provider, model = (None, None)
    if values.get("kind") == "usage_event":
        provider, model = _provider_values(values)
    changes: dict[str, Any] = {
        "generation": current.generation if generation is None else generation,
        "turn": current.turn if turn is None else turn,
        "lifecycle": lifecycle,
    }
    if child is not None:
        child = replace(child, current_tool=current_tool, **changes)
        return _put_child(state, _update_serving(child, provider, model))
    return replace(
        state,
        identity=replace(state.identity, **changes),
        current_tool=current_tool,
        resources=_update_serving(state.resources, provider, model),
    )


def _tool_anchor(state: BranchState, values: Mapping[str, Any]) -> str | None:
    task_id = _task_id(values)
    if task_id is None:
        return None
    branch = _branch(state, task_id)
    if branch is None:
        return None
    generation = _nonnegative_int(values.get("generation")) or branch.generation
    turn = _nonnegative_int(values.get("turn"))
    if turn is None:
        turn = branch.turn
    if generation is None or generation < 1 or turn is None or turn < 1:
        return None
    batch_index = _nonnegative_int(values.get("batch_index")) or 0
    # One owner for the reference format: branch_history parses and resolves
    # these refs, and its tool_ref carries the interactive-turn scope without
    # which a repeated identity is ambiguous across turns.
    session = optional_string(values.get("session")) or ""
    return tool_ref(task_id, generation, turn, batch_index, session=session)


def _set_delta(state: BranchState, delta: str) -> BranchState:
    return replace(state, control=replace(state.control, last_meaningful_delta=delta[:512]))


def _add_blocker(state: BranchState, blocker: Any) -> BranchState:
    if not isinstance(blocker, str) or not blocker:
        return state
    trimmed = blocker[:512]
    if trimmed in state.control.blockers:
        return state
    blockers = (*state.control.blockers, trimmed)[-_BLOCKER_LIMIT:]
    return replace(state, control=replace(state.control, blockers=blockers))


def _capped_blockers(values: Mapping[str, Any]) -> tuple[str, ...] | None:
    blockers = _strings_value(values, "blockers")
    if blockers is None:
        return None
    return tuple(item[:512] for item in blockers[-_BLOCKER_LIMIT:])


def _failure_reason(values: Mapping[str, Any], default: Any) -> Any:
    return (
        optional_string(_value(values, "failure_reason", "reason", "message", "error_type"))
        or default
    )


def _failure_result(
    result: ResultEnvelope | None,
    *,
    source: str,
    reason: str,
    summary: str | None = None,
    status: str = Lifecycle.FAILED.value,
) -> ResultEnvelope:
    """Override only terminal status/failure fields on a prior result.

    A late supervisor verdict must not discard result evidence that was already
    durable (summary, commits, files and provider metadata). Preserve the
    provenance of an earlier non-merge failure so a later merge acceptance
    cannot incorrectly revive it.
    """

    failure_source = parse_failure_source(source)
    if result is None:
        return ResultEnvelope(
            status=status, summary=summary, failure_reason=reason, failure_source=failure_source
        )
    failure_reason = reason or result.failure_reason
    if result.status in _TERMINAL_RESULT_STATUSES and failure_source is FailureSource.MERGE_FAILED:
        # A merge diagnostic after another terminal failure must not hide the
        # earlier non-recoverable verdict from a later merge acceptance.
        failure_source = (
            FailureSource.UNKNOWN
            if result.failure_source is FailureSource.NONE
            else result.failure_source
        )
        failure_reason = result.failure_reason or reason
    return replace(
        result,
        status=status,
        failure_reason=failure_reason,
        failure_source=failure_source,
        summary=result.summary if result.summary is not None else summary,
    )


def _inherit_failure_evidence(
    result: ResultEnvelope, prior: ResultEnvelope | None
) -> ResultEnvelope:
    """Keep explicit failure evidence when a later envelope omits it."""

    if prior is None or result.status not in _TERMINAL_RESULT_STATUSES:
        return result
    failure_reason = result.failure_reason or prior.failure_reason
    failure_source = result.failure_source
    if prior.failure_source is not FailureSource.MERGE_FAILED and failure_source in {
        FailureSource.RESULT,
        FailureSource.CHILD_RESULT,
    }:
        failure_source = (
            FailureSource.UNKNOWN
            if prior.failure_source is FailureSource.NONE
            else prior.failure_source
        )
        failure_reason = prior.failure_reason or failure_reason
    return replace(result, failure_reason=failure_reason, failure_source=failure_source)


def _record_terminal_failure(
    state: BranchState,
    values: Mapping[str, Any],
    *,
    source: str,
    status: str = Lifecycle.FAILED.value,
    reason: str | None = None,
) -> BranchState:
    """Project a supervisor-owned terminal failure onto its branch result."""

    task_id = _task_id(values)
    branch = _branch(state, task_id) if task_id is not None else None
    if branch is None:
        return state
    result = _failure_result(
        branch.result,
        source=source,
        reason=reason or _failure_reason(values, source),
        summary=optional_string(values.get("message")),
        status=status,
    )
    return _set_branch(state, branch, result=result)


def _merge_marker_head(task_id: str) -> str:
    return f"merge_failed[{task_id}]: generation="


def _merge_marker_prefix(task_id: str, generation: int | None) -> str:
    return f"{_merge_marker_head(task_id)}{'unknown' if generation is None else generation}: "


def _reduce_task_assigned(state: BranchState, values: Mapping[str, Any]) -> BranchState:
    task_id = _task_id(values)
    parent_id = _parent_id(values)
    if task_id is None:
        return state
    if parent_id is not None and parent_id != task_id:
        state = _prepare_identity(state, values, prefer_parent=True)
        kind = optional_string(values.get("kind"))
        state, child = _ensure_child(state, task_id, parent_id, kind=kind)
        child = replace(
            child,
            parent_branch_id=parent_id,
            lifecycle=_transition(child.lifecycle, Lifecycle.QUEUED),
            kind=kind or child.kind,
        )
        return _put_child(state, _assign_child(child, *_assignment_values(values)))

    state = _prepare_identity(state, values)
    contract = values.get("spec")
    contract = {**(contract if isinstance(contract, Mapping) else {}), **values}
    provider, model = _assignment_values(contract)
    resources = _present(
        state.resources,
        remaining_turns=_nonnegative_int(contract.get("max_turns")),
        remaining_wall_s=finite_nonnegative(contract.get("max_wall_s")),
    )
    if provider is not None or model is not None:
        resources = _assign_resources(resources, provider, model)
    resources = _present(
        resources,
        alternative_lane_available=optional_bool(values.get("alternative_lane_available")),
    )
    state = replace(
        state,
        identity=replace(
            state.identity,
            generation=_nonnegative_int(values.get("generation")) or state.generation,
            parent_branch_id=None,
            lifecycle=_transition(state.lifecycle, Lifecycle.QUEUED),
        ),
        mission=_present(
            state.mission,
            objective=optional_string(_value(contract, "objective", "task", "goal")),
            constraints=_strings_value(contract, "constraints", "requirements"),
            done_when=_strings_value(contract, "done_when", "done_criteria", "done"),
            verification_contract=_strings_value(
                contract, "verification_contract", "verification", "verification_commands"
            ),
        ),
        authority=_present(
            state.authority,
            repo=optional_string(_value(contract, "repo", "repository")),
            worktree=optional_string(_value(contract, "worktree", "worktree_path")),
            branch=optional_string(contract.get("branch")),
            writable_scope=_strings_value(contract, "writable_scope", "write_scope"),
            tools=_strings_value(contract, "tools", "tool_allowlist"),
            authorized_providers=_strings_value(
                contract, "authorized_providers", "provider_allowlist"
            ),
        ),
        artifacts=_present(
            state.artifacts,
            base_head=optional_string(_value(contract, "base_commit", "base_head")),
        ),
        control=_present(
            state.control,
            plan=_strings_value(contract, "plan", "steps"),
            open_obligations=_strings_value(
                contract, "open_obligations", "obligations", "open_items"
            ),
            blockers=_capped_blockers(contract),
            current_step=_nonnegative_int(contract.get("current_step")),
        ),
        resources=resources,
    )
    return _set_delta(state, "task admitted")


def _reduce_child_admitted(state: BranchState, values: Mapping[str, Any]) -> BranchState:
    child_id = optional_string(values.get("child_task_id"))
    parent_id = _parent_id(values) or _task_id(values)
    if child_id is None:
        return state
    state = _prepare_identity(state, values, prefer_parent=True)
    kind = optional_string(values.get("child_kind"))
    state, child = _ensure_child(state, child_id, parent_id, kind=kind)
    critical = optional_bool(values.get("critical"))
    result = child.result
    if result is not None and optional_string(values.get("result_ref")) is not None:
        result = replace(result, status="admitted")
    child = replace(
        child,
        parent_branch_id=parent_id or child.parent_branch_id,
        kind=kind or child.kind,
        lifecycle=_transition(child.lifecycle, Lifecycle.QUEUED),
        context_mode=optional_string(values.get("context_mode")) or child.context_mode,
        placement=optional_string(values.get("placement")) or child.placement,
        critical=child.critical if critical is None else critical,
        result=result,
    )
    state = _put_child(state, _assign_child(child, *_assignment_values(values)))
    return _set_delta(state, f"child admitted: {child_id}")


def _result_from_values(values: Mapping[str, Any]) -> ResultEnvelope:
    return ResultEnvelope(
        status=optional_string(values.get("status")),
        summary=optional_string(values.get("summary")),
        failure_reason=optional_string(_value(values, "failure_reason", "reason")),
        # Failure provenance comes from the durable event kind.  Do not let an
        # untrusted envelope relabel a result as recoverable merge evidence and
        # then bypass a later terminal failure.
        failure_source=FailureSource.NONE,
        commits=_strings_value(values, "commits") or (),
        files_changed=_strings_value(values, "files_changed", "files") or (),
        diff_truncated=optional_bool(values.get("diff_truncated")),
        requires_commit=optional_bool(values.get("requires_commit")),
        checkpoint_ref=optional_string(values.get("checkpoint_ref")),
        epoch=_nonnegative_int(values.get("epoch")),
        terminal_action=terminal_action_from_value(values.get("terminal_action")),
        provider_metadata=mapping_pairs(values.get("provider_metadata")),
    )


def _result_lifecycle(
    current: Lifecycle, lifecycle: Lifecycle | None, failed: bool
) -> Lifecycle | None:
    """Return the next lifecycle, or None when a terminal branch ignores the result."""
    if lifecycle is None:
        return current
    following = _transition(current, lifecycle, terminal_authoritative=failed)
    if current in TERMINAL_LIFECYCLES and following is not lifecycle:
        return None
    return following


def _reduce_root_result(
    state: BranchState, values: Mapping[str, Any], result: ResultEnvelope, failed: bool
) -> BranchState:
    lifecycle = _result_lifecycle(state.lifecycle, _status_lifecycle(result.status), failed)
    if lifecycle is None:
        return state
    result = _inherit_failure_evidence(result, state.result)
    state = replace(state, result=result)
    state = _progress(state, values, lifecycle, terminal_authoritative=failed)
    if result.status == Lifecycle.SUSPENDED.value:
        context = state.context
        state = replace(
            state,
            context=replace(
                context,
                epoch=context.epoch if result.epoch is None else result.epoch,
                checkpoint_ref=result.checkpoint_ref or context.checkpoint_ref,
            ),
        )
    control = _present(
        state.control,
        open_obligations=_strings_value(values, "open_obligations", "obligations", "open_items"),
        blockers=_capped_blockers(values),
    )
    state = _add_blocker(replace(state, control=control), result.failure_reason)
    return _set_delta(state, f"result: {result.status or 'unknown'}")


def _reduce_result(state: BranchState, values: Mapping[str, Any]) -> BranchState:
    owner_task_id = _task_id(values)
    if owner_task_id is None:
        return state
    state = _prepare_identity(state, values)
    task_id = owner_task_id
    child_task_id = optional_string(values.get("child_task_id"))
    child_result = values.get("kind") == "child_result"
    if child_result and child_task_id is not None:
        task_id = child_task_id
        if task_id != state.identity.branch_id:
            state, _ = _ensure_child(state, task_id, _parent_id(values) or owner_task_id)
        values = {**values, "task_id": task_id}
    result = _result_from_values(values)
    result_lifecycle = _status_lifecycle(result.status)
    failed = result_lifecycle is not None and result_lifecycle in _FAILED_LIFECYCLES
    if failed:
        source = FailureSource.CHILD_RESULT if child_result else FailureSource.RESULT
        result = replace(result, failure_source=source)
    child = _child(state, task_id)
    if child is None and _is_root(state, task_id):
        return _reduce_root_result(state, values, result, failed)
    if child is None:
        return state
    lifecycle = _result_lifecycle(child.lifecycle, result_lifecycle, failed)
    if lifecycle is None:
        return state
    result = _inherit_failure_evidence(result, child.result)
    child = replace(
        child,
        result=result,
        lifecycle=lifecycle,
        checkpoint_ref=result.checkpoint_ref or child.checkpoint_ref,
        epoch=child.epoch if result.epoch is None else result.epoch,
    )
    return _put_child(state, child)


def _usage_counts(value: Any) -> tuple[int, int, int, int]:
    usage = value if isinstance(value, Mapping) else {}

    return row_input(usage), row_output(usage), row_cached(usage), row_total(usage)


def _usage_update(usage: Usage, values: Mapping[str, Any]) -> Usage:
    input_tokens, output_tokens, cached_tokens, total_tokens = _usage_counts(values.get("usage"))
    latency = finite_nonnegative(values.get("latency_s"))
    cost = finite_nonnegative(values.get("estimated_cost_usd"))
    return replace(
        usage,
        calls=usage.calls + 1,
        summary_calls=usage.summary_calls + (values.get("call_kind") == "summary"),
        failed_calls=usage.failed_calls + bool(optional_string(values.get("failure_reason"))),
        input_tokens=usage.input_tokens + input_tokens,
        output_tokens=usage.output_tokens + output_tokens,
        cached_tokens=usage.cached_tokens + cached_tokens,
        total_tokens=usage.total_tokens + total_tokens,
        estimated_cost_usd=round(usage.estimated_cost_usd + (cost or 0.0), 12),
        cost_estimate_calls=usage.cost_estimate_calls + (cost is not None),
        last_latency_s=latency,
        last_output_tokens_per_s=output_tokens / latency if latency else None,
        provider_cache_hits=usage.provider_cache_hits + (values.get("provider_cache_hit") is True),
    )


def _update_resources_from_usage(resources: Resources, values: Mapping[str, Any]) -> Resources:
    provider, model = _provider_values(values)
    updated = _present(
        resources,
        remaining_turns=_nonnegative_int(values.get("remaining_turns")),
        remaining_wall_s=finite_nonnegative(values.get("remaining_wall_s")),
    )
    if provider is not None or model is not None:
        updated = _update_serving(updated, provider, model)
        if _accepts_assignment(updated, values, provider):
            updated = _assign_resources(updated, provider, model)
    updated = _present(
        updated,
        **{name: optional_string(values.get(name)) for name in _RESOURCE_SIGNALS},
        alternative_lane_available=optional_bool(values.get("alternative_lane_available")),
    )
    if values.get("provider_cache_hit") is True:
        updated = replace(updated, cache_affinity="exact")
    return updated


def _update_context_metrics(context: Context, values: Mapping[str, Any]) -> Context:
    metrics = {key: _nonnegative_int(values.get(key)) for key in _CONTEXT_METRICS}
    return _present(context, **metrics)


def _reduce_usage(state: BranchState, values: Mapping[str, Any]) -> BranchState:
    task_id = _task_id(values)
    if task_id is None:
        return state
    state = _prepare_identity(state, values)
    child = _child(state, task_id)
    if child is not None:
        usage = _usage_update(child.usage, values)
        provider, model = _provider_values(values)
        child = _update_serving(child, provider, model)
        if _accepts_assignment(child, values, provider):
            child = _assign_child(child, provider, model)
        generation = _nonnegative_int(values.get("generation")) or 0
        turn = _nonnegative_int(values.get("turn")) or 0
        child = replace(
            child,
            usage=usage,
            generation=max(child.generation or 0, generation) or child.generation,
            turn=max(child.turn or 0, turn) or child.turn,
            lifecycle=_transition(child.lifecycle, Lifecycle.ACTIVE),
        )
        return _put_child(state, child)
    if not _is_root(state, task_id):
        return state
    state = _progress(state, values, Lifecycle.ACTIVE)
    context = _update_context_metrics(state.context, values)
    state = replace(
        state,
        usage=_usage_update(state.usage, values),
        resources=_update_resources_from_usage(state.resources, values),
        context=_present(context, epoch=_nonnegative_int(values.get("epoch"))),
    )
    return _set_delta(state, "provider usage recorded")


def _reduce_tool(
    state: BranchState,
    values: Mapping[str, Any],
    *,
    tool_buffers: dict[str | None, list[ToolObservation]] | None = None,
) -> BranchState:
    task_id = _task_id(values)
    if task_id is None:
        return state
    state = _progress(_prepare_identity(state, values), values, Lifecycle.ACTIVE)
    observation = ToolObservation(
        tool=optional_string(values.get("tool")),
        command=optional_string(_value(values, "cmd", "command")),
        turn=_nonnegative_int(values.get("turn")),
        batch_index=_nonnegative_int(values.get("batch_index")),
        batch_size=_nonnegative_int(values.get("batch_size")),
        ok=optional_bool(values.get("ok")),
        duration_ms=finite_nonnegative(values.get("duration_ms")),
        evidence_ref=_tool_anchor(state, values),
        error=optional_string(values.get("error")),
    )
    branch = _branch(state, task_id)
    if branch is None:
        return state
    if tool_buffers is not None:
        buffer_key = branch.branch_id if isinstance(branch, Child) else None
        tool_buffers.setdefault(buffer_key, []).append(observation)
        state = _set_branch(state, branch, current_tool=observation.tool)
    else:
        state = _set_branch(
            state,
            branch,
            tool_events=(*branch.tool_events, observation),
            current_tool=observation.tool,
        )
    if isinstance(branch, Child):
        return state
    outcome = {True: "ok", False: "failed", None: "unknown"}[observation.ok]
    return _set_delta(state, f"tool {observation.tool or 'unknown'}: {outcome}")


def _reduce_tool_output(state: BranchState, values: Mapping[str, Any]) -> BranchState:
    task_id = _task_id(values)
    if task_id is None:
        return state
    state = _progress(_prepare_identity(state, values), values, Lifecycle.ACTIVE)
    child = _child(state, task_id)
    if child is not None:
        tool = optional_string(values.get("tool")) or child.current_tool
        return _put_child(state, replace(child, current_tool=tool))
    if not _is_root(state, task_id):
        return state
    return replace(state, last_tool_output=optional_string(values.get("delta")))


def _reduce_context_fork(state: BranchState, values: Mapping[str, Any]) -> BranchState:
    child_id = optional_string(values.get("child_task_id"))
    parent_id = _parent_id(values) or _task_id(values)
    if child_id is None:
        return state
    state = _prepare_identity(state, values, prefer_parent=True)
    state, child = _ensure_child(state, child_id, parent_id)
    context_mode = optional_string(values.get("resolved_context_mode")) or optional_string(
        values.get("context_mode")
    )
    if values.get("compatible") is True:
        lineage = "exact"
    elif values.get("semantic_reuse") is True:
        lineage = "semantic"
    else:
        lineage = "fresh" if context_mode == "fresh" else "unknown"
    placement = optional_string(values.get("resolved_placement")) or optional_string(
        values.get("placement")
    )
    epoch = _nonnegative_int(values.get("epoch"))
    child = replace(
        child,
        parent_branch_id=parent_id or child.parent_branch_id,
        epoch=child.epoch if epoch is None else epoch,
        lifecycle=_transition(child.lifecycle, Lifecycle.QUEUED),
        context_mode=context_mode or child.context_mode,
        placement=placement or child.placement,
        lineage=lineage,
    )
    return _put_child(state, child)


def _compaction_deferred_error(prior_error: str | None, values: Mapping[str, Any]) -> str:
    prior_count = 0
    if prior_error is not None:
        match = _DEFERRAL_COUNT_RE.match(prior_error)
        if match is not None:
            prior_count = int(match.group(1))
    explicit_count = _nonnegative_int(
        _value(values, "consecutive_compaction_deferrals", "deferral_count")
    )
    count = max(prior_count + 1, explicit_count or 0)
    reason = optional_string(values.get("reason"))
    return (
        f"deferred (count={count}): {reason}" if reason is not None else f"deferred (count={count})"
    )


def _reduce_root_context(
    state: BranchState, values: Mapping[str, Any], kind: Any, cache_key: CacheDescriptor | None
) -> BranchState:
    state = _progress(state, values, Lifecycle.ACTIVE, allow_regression=kind == "context_resume")
    checkpoint_ref = optional_string(values.get("checkpoint_ref"))
    if kind == "checkpoint" and checkpoint_ref is None:
        checkpoint_ref = optional_string(values.get("state_ref"))
    context = _present(
        state.context,
        epoch=_nonnegative_int(values.get("epoch")),
        checkpoint_ref=checkpoint_ref,
        cache_key=cache_key,
    )
    if kind in {"context_checkpoint", "context_epoch_advanced"}:
        lineage = "semantic" if (cache_key is not None and cache_key.redacted) else "exact"
        context = replace(context, lineage=lineage, last_error=None)
    if kind == "context_epoch_advanced":
        folded_from = _nonnegative_int(values.get("folded_from_epoch"))
        context = replace(context, folded_from_epoch=folded_from)
    if kind == "compaction_failed":
        context = replace(context, last_error=optional_string(values.get("reason")))
    elif kind == "compaction_deferred":
        context = replace(
            context, last_error=_compaction_deferred_error(context.last_error, values)
        )
    state = replace(state, context=_update_context_metrics(context, values))
    return _set_delta(state, f"context {kind}")


def _reduce_context(state: BranchState, values: Mapping[str, Any]) -> BranchState:
    kind = values.get("kind")
    task_id = _task_id(values)
    if task_id is None:
        return state
    state = _prepare_identity(state, values)
    if kind == "context_fork_skipped":
        fresh = {"semantic_reuse": False, "compatible": False, "resolved_context_mode": "fresh"}
        return _reduce_context_fork(state, {**values, **fresh})
    if kind == "context_resume_failed":
        reason = _failure_reason(values, kind)
        state = _progress(state, values, Lifecycle.FAILED, terminal_authoritative=True)
        state = _record_terminal_failure(
            state, values, source="context_resume_failed", reason=reason
        )
        return _add_blocker(state, reason)
    # Validate the cache descriptor before choosing the branch it describes.
    cache_key = cache_from_value(values.get("cache_key"))
    child = _child(state, task_id)
    if child is not None:
        epoch = _nonnegative_int(values.get("epoch"))
        exact_kind = kind in {"context_checkpoint", "context_epoch_advanced"}
        child_lineage = (
            ("semantic" if (cache_key is not None and cache_key.redacted) else "exact")
            if exact_kind
            else child.lineage
        )
        child = replace(
            child,
            epoch=child.epoch if epoch is None else epoch,
            checkpoint_ref=optional_string(values.get("checkpoint_ref")) or child.checkpoint_ref,
            lineage=child_lineage,
        )
        return _put_child(state, child)
    if not _is_root(state, task_id):
        return state
    return _reduce_root_context(state, values, kind, cache_key)


def _merge_recovery_matches(state: BranchState, task_id: str, generation: int | None) -> bool:
    branch = _branch(state, task_id)
    if branch is None or branch.generation != generation:
        return False
    prefix = _merge_marker_prefix(task_id, generation)
    return any(blocker.startswith(prefix) for blocker in state.control.blockers)


def _recover_merge_failure(state: BranchState, task_id: str, generation: int | None) -> BranchState:
    """Clear a merge episode only when it owns the current failure result."""

    if not _merge_recovery_matches(state, task_id, generation):
        return state
    prefix = _merge_marker_prefix(task_id, generation)
    blockers = tuple(item for item in state.control.blockers if not item.startswith(prefix))
    state = replace(state, control=replace(state.control, blockers=blockers))
    branch = _branch(state, task_id)
    if branch is None or branch.result is None:
        return state
    result = branch.result
    if result.failure_source is not FailureSource.MERGE_FAILED:
        return state
    result = replace(
        result,
        status=Lifecycle.SUCCEEDED.value,
        failure_reason=None,
        failure_source=FailureSource.NONE,
    )
    return _set_branch(state, branch, lifecycle=Lifecycle.SUCCEEDED, result=result)


def _progress_artifact(
    state: BranchState, values: Mapping[str, Any], task_id: str, reason: Any
) -> BranchState:
    kind: Any = values.get("kind")
    merge_failure = kind == "merge_failed"
    recoverable_diagnostic = is_recoverable_merge_failure(kind, values)
    merge_recovery = kind in {"merge_committed", "resolver_succeeded"}
    generation = _nonnegative_int(values.get("generation"))
    desired = _ARTIFACT_LIFECYCLES.get(kind)
    # A recovery/reconciliation advances only the failed merge episode it owns.
    if (merge_recovery or kind == "merge_reconciled") and any(
        blocker.startswith(_merge_marker_head(task_id)) for blocker in state.control.blockers
    ):
        if not (merge_recovery and _merge_recovery_matches(state, task_id, generation)):
            desired = None
    terminal_source = None
    if merge_failure and not recoverable_diagnostic:
        terminal_source = "merge_failed"
    elif kind == "join_invariant_failed":
        terminal_source = "join_invariant_failed"
    state = _progress(
        state,
        values,
        None if recoverable_diagnostic else desired,
        terminal_authoritative=terminal_source is not None,
    )
    if terminal_source is not None:
        state = _record_terminal_failure(state, values, source=terminal_source, reason=reason)
    if merge_failure and not recoverable_diagnostic:
        prefix = _merge_marker_prefix(task_id, generation)
        return _add_blocker(state, prefix + reason[: max(0, 512 - len(prefix))])
    if merge_recovery:
        return _recover_merge_failure(state, task_id, generation)
    return state


def _stale_result(result: ResultEnvelope, values: Mapping[str, Any]) -> ResultEnvelope:
    files = _strings_value(values, "files_changed", "dirty_paths", "files")
    return _present(result, files_changed=files, summary=optional_string(values.get("summary")))


def _reduce_child_artifact(
    state: BranchState, values: Mapping[str, Any], child: Child, new_head: str | None
) -> BranchState:
    kind = values.get("kind")
    status = child.artifact_status
    if kind == "child_integrated":
        status = "integrated"
    elif kind in _INTEGRATION_KINDS:
        status = "published"
    result = child.result
    if kind == "main_worktree_stale" and result is not None:
        result = _stale_result(result, values)
    child = replace(
        child,
        artifact_status=status,
        accepted_artifact_head=new_head or child.accepted_artifact_head,
        result=result,
    )
    state = _put_child(state, child)
    # Integration advances only the named parent's private worktree.
    if (
        kind == "child_integrated"
        and new_head is not None
        and (_parent_id(values) or child.parent_branch_id) == state.identity.branch_id
    ):
        state = replace(
            state, artifacts=replace(state.artifacts, accepted_integration_head=new_head)
        )
    return state


def _reduce_artifact(state: BranchState, values: Mapping[str, Any]) -> BranchState:
    kind = values.get("kind")
    task_id = _task_id(values)
    if task_id is None:
        return state
    state = _prepare_identity(state, values)
    reason = _failure_reason(values, kind or "artifact failure")
    state = _progress_artifact(state, values, task_id, reason)
    new_head = optional_string(
        _value(values, "accepted_integration_head", "artifact_head", "new", "head", "merge_sha")
    )
    worktree_head = optional_string(_value(values, "worktree_head", "parent_head", "current_head"))
    dirty = optional_bool(values.get("dirty"))
    if dirty is None and "clean" in values:
        clean = optional_bool(values.get("clean"))
        dirty = None if clean is None else not clean
    blocker = reason if kind == "join_invariant_failed" else None
    child = _child(state, task_id)
    if child is not None:
        return _add_blocker(_reduce_child_artifact(state, values, child, new_head), blocker)
    if not _is_root(state, task_id):
        return state
    artifacts = state.artifacts
    if kind == "parent_snapshot":
        artifacts = replace(
            artifacts,
            base_head=new_head or artifacts.base_head,
            worktree_head=new_head or artifacts.worktree_head,
            dirty=False if dirty is None else dirty,
        )
    else:
        if kind in _INTEGRATION_KINDS:
            artifacts = _present(artifacts, accepted_integration_head=new_head)
        artifacts = _present(artifacts, worktree_head=worktree_head, dirty=dirty)
    if kind == "worktree_salvaged":
        artifacts = replace(artifacts, dirty=True)
    state = replace(state, artifacts=artifacts)
    if kind == "main_worktree_stale" and state.result is not None:
        state = replace(state, result=_stale_result(state.result, values))
    return _set_delta(_add_blocker(state, blocker), f"artifact event: {kind}")


def _reduce_child_failure(state: BranchState, values: Mapping[str, Any]) -> BranchState:
    rejected = values.get("kind") == "child_rejected"
    child_id = optional_string(values.get("child_task_id"))
    if child_id is None and values.get("kind") == "child_failed":
        child_id = _task_id(values)
    parent_id = _parent_id(values)
    if child_id is None:
        return state
    state = _prepare_identity(state, values, prefer_parent=parent_id is not None)
    lifecycle = Lifecycle.REJECTED if rejected else Lifecycle.FAILED
    reason = _failure_reason(values, lifecycle.value)
    branch = _branch(state, child_id)
    result = _failure_result(
        branch.result if branch is not None else None,
        source="child_rejected" if rejected else "child_failed",
        reason=reason,
        summary=optional_string(values.get("message")),
        status=lifecycle.value,
    )
    if branch is None:
        state, branch = _ensure_child(state, child_id, parent_id)
        branch = replace(branch, parent_branch_id=parent_id or branch.parent_branch_id)
    elif isinstance(branch, Child):
        branch = replace(branch, parent_branch_id=parent_id or branch.parent_branch_id)
    # Supervisor verdicts are terminal-authoritative for the named branch.
    state = _set_branch(state, branch, lifecycle=lifecycle, result=result)
    return _add_blocker(state, f"child {child_id}: {reason}")


def _reduce_exit(state: BranchState, values: Mapping[str, Any]) -> BranchState:
    state = _prepare_identity(state, values)
    reason_raw = optional_string(values.get("reason"))
    reason = reason_raw.casefold() if reason_raw is not None else ""
    if reason in _EXIT_SUCCESS_REASONS:
        desired = Lifecycle.SUCCEEDED
    elif reason == "suspended":
        desired = Lifecycle.SUSPENDED
    elif reason == "cancelled":
        desired = Lifecycle.CANCELLED
    else:
        desired = Lifecycle.FAILED
    state = _progress(state, values, desired)
    return _set_delta(state, "lifecycle event: exit")


def _reduce_generic_lifecycle(state: BranchState, values: Mapping[str, Any]) -> BranchState:
    kind: Any = values.get("kind")
    desired = _LIFECYCLE_EVENTS.get(kind)
    state = _prepare_identity(state, values)
    terminal_failure = kind in _AUTHORITATIVE_FAILURE_KINDS
    state = _progress(
        state,
        values,
        desired,
        restart=kind in {"restart_scheduled", "recover"},
        terminal_authoritative=terminal_failure,
    )
    if terminal_failure and desired is not None:
        state = _record_terminal_failure(state, values, source=kind, status=desired.value)
    if kind in _BLOCKING_FAILURE_KINDS:
        state = _add_blocker(
            state, optional_string(_value(values, "reason", "message", "error_type"))
        )
    return _set_delta(state, f"lifecycle event: {kind}")


_CONTEXT_KINDS = frozenset(
    {
        "checkpoint",
        "context_checkpoint",
        "context_epoch_advanced",
        "k0_rollover",
        "context_fork_skipped",
        "context_resume",
        "context_resume_failed",
        "compaction_deferred",
        "compaction_failed",
    }
)
_Reducer = Callable[[BranchState, Mapping[str, Any]], BranchState]
# (kind) -> reducer: each recognized semantic kind has exactly one owner.
_EVENT_HANDLERS: dict[str, _Reducer] = {
    **dict.fromkeys(
        _LIFECYCLE_EVENTS.keys() - _CONTEXT_KINDS - {"context_fork"}, _reduce_generic_lifecycle
    ),
    **dict.fromkeys(_CONTEXT_KINDS, _reduce_context),
    **dict.fromkeys(_ARTIFACT_LIFECYCLES, _reduce_artifact),
    **dict.fromkeys(
        (
            "worktree_salvaged",
            "worktree_pruned",
            "worktree_cleanup_deferred",
            "main_worktree_stale",
            "parent_snapshot",
        ),
        _reduce_artifact,
    ),
    **dict.fromkeys(("result", "result_envelope", "child_result"), _reduce_result),
    **dict.fromkeys(("child_rejected", "child_failed"), _reduce_child_failure),
    "exit": _reduce_exit,
    "context_fork": _reduce_context_fork,
    "task_assigned": _reduce_task_assigned,
    "child_admitted": _reduce_child_admitted,
    "tool_event": _reduce_tool,
    "tool_output_delta": _reduce_tool_output,
    "usage_event": _reduce_usage,
}
# Recognized kinds that carry no branch semantics beyond the durable watermark.
_METADATA_KINDS = frozenset(
    {
        "ping",
        "pong",
        "protocol",
        "parse_error",
        "log",
        "tool_started",
        "tool_finished",
        "tool_output_artifact",
        "merge_staging_prune_started",
        "merge_staging_pruned",
        "merge_staging_quarantined",
        "merge_staging_cleanup_failed",
        "resolver_staging_prepared",
        "resolver_child_admitted",
        "resolver_failed",
        "resolver_cleanup_failed",
        "response_chunk",
        "session_ended",
        "session_started",
        "session_resumed",
        "session_cancelled",
        "shutdown",
        "worker_exit",
        "merge_progress",
    }
)


def _reduce_event(
    state: BranchState,
    event: Mapping[str, Any],
    *,
    tool_buffers: dict[str | None, list[ToolObservation]] | None = None,
) -> BranchState:
    kind = None
    if isinstance(event, Mapping):
        kind = event.get("kind", event.get("type"))
        kind = kind if isinstance(kind, str) and kind else None
        sequence = _nonnegative_int(event.get("seq")) or None
        state = replace(
            state,
            source_watermark=max(state.source_watermark, sequence or 0),
            last_event_kind=kind,
            last_event_seq=state.last_event_seq if sequence is None else sequence,
        )
    if kind in _METADATA_KINDS:
        return state
    handler = _EVENT_HANDLERS.get(kind) if kind is not None else None
    if handler is None:
        kinds = (*state.unknown_event_kinds, kind or "<missing>")[-_UNKNOWN_EVENT_KIND_LIMIT:]
        return replace(state, unknown_events=state.unknown_events + 1, unknown_event_kinds=kinds)
    payload = event.get("payload")
    values = dict(payload) if isinstance(payload, Mapping) else {}
    for key, value in event.items():
        if key not in _ENVELOPE_KEYS:
            values.setdefault(key, value)
    values.setdefault("kind", kind)
    if kind == "tool_event" and tool_buffers is not None:
        return _reduce_tool(state, values, tool_buffers=tool_buffers)
    return handler(state, values)


def reduce(state: BranchState, event: Mapping[str, Any]) -> BranchState:
    """Fold one event into ``state`` without performing I/O.

    Unknown kinds do not affect branch semantics.  They do advance the durable
    watermark and increment ``unknown_events`` (with the most recent kinds
    retained in ``unknown_event_kinds``, bounded), so schema drift stays
    visible rather than silent while folding stays bounded.
    """
    return _reduce_event(state, event)


def inspect_state(events: Iterable[Mapping[str, Any]]) -> BranchState:
    """Fold an ordered event iterable into one immutable ``BranchState``."""

    state = BranchState()
    tool_buffers: dict[str | None, list[ToolObservation]] = {}
    for event in events:
        state = _reduce_event(state, event, tool_buffers=tool_buffers)
    if not tool_buffers:
        return state
    root_tools = tool_buffers.get(None)
    children = tuple(
        replace(child, tool_events=(*child.tool_events, *child_tools))
        if (child_tools := tool_buffers.get(child.branch_id))
        else child
        for child in state.children
    )
    return replace(
        state,
        tool_events=(*state.tool_events, *root_tools) if root_tools else state.tool_events,
        children=children,
    )


def from_json(document: str | bytes | bytearray | Mapping[str, Any]) -> BranchState:
    """Module-level deserialization helper."""

    return BranchState.from_json(document)


__all__ = [
    "SCHEMA_VERSION",
    "TERMINAL_LIFECYCLES",
    "Lifecycle",
    "FailureSource",
    "Identity",
    "Mission",
    "Authority",
    "CacheDescriptor",
    "Context",
    "Artifacts",
    "Control",
    "Knowledge",
    "Usage",
    "Resources",
    "TerminalAction",
    "ResultEnvelope",
    "ToolObservation",
    "Child",
    "BranchState",
    "reduce",
    "inspect_state",
    "from_json",
]
