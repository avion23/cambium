"""Dynamic child admission, provider-lane reservation, and upward child results.

Strictly lower-layer module used by :mod:`cambium.supervisor` and
:mod:`cambium.supervisor_merge` with zero upward imports. Runtime state and
callbacks (event emission, request ids, task supervision) are passed explicitly
through :class:`ChildAdmissionHost`.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from collections.abc import Awaitable, Callable, Coroutine, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

from cambium.child_policy import ChildPolicyError, parse_child_policy
from cambium.provider_config import load_providers

from .branch_state import BranchState, Identity, reduce
from .checkpoints import MAX_ENVELOPE_ITEMS, cap_utf8, validate_epoch_checkpoint_data
from .conversations import ConversationStoreError
from .oauth import OAuthStore
from .routing import DebtStore, LaneCapacityExhausted, LaneState
from .summary_trunk import semantic_summary_messages
from .supervisor_plan import (
    ConversationAppendError,
    TaskResult,
    build_child_spec,
    declared_child_policy,
    ensure_lanes,
    fork_cache_compatible_supervisor,
    provider_config_path,
    reject_duplicate_task_ownership,
    release_lane,
    resolve_model_candidates,
)
from .supervisor_wire import (
    bounded_resume_envelope,
    bounded_strict_envelope,
    load_epoch_checkpoint_data,
    load_epoch_checkpoint_messages,
    prepare_child_budget,
    wire_str,
)
from .tasktree import ENVELOPE_KEYS, TaskTreeError, build_tree
from .worker_config import MAX_ENVELOPE_FIELD_CHARS


@dataclass(frozen=True, slots=True)
class ChildAdmissionHost:
    """Explicit state and callback boundary between supervisor and child admission."""

    session_dir: Path
    store: Any
    conversations: Any
    debt_store: DebtStore | None
    oauth_store: OAuthStore | None
    provider_environment: Mapping[str, str] | None
    context_reuse: bool
    session_tasks: list[dict[str, Any]]
    pending_children: dict[str, list[tuple[int, dict[str, Any]]]]
    child_envelopes: dict[str, list[dict[str, Any]]]
    task_epochs: dict[str, dict[str, Any]]
    child_tasks: dict[str, list[asyncio.Future[dict[str, Any]]]]
    child_runners: dict[str, asyncio.Task[None]]
    child_completion: dict[str, asyncio.Future[dict[str, Any]]]
    child_parent: dict[str, str]
    admitted_children: dict[str, list[str]]
    child_result_by_task: dict[str, dict[str, Any]]
    child_result_meta: dict[str, tuple[str | None, int | None]]
    child_result_by_generation: dict[
        str, dict[int, tuple[dict[str, Any], tuple[str | None, int | None]]]
    ]
    child_result_emitted: set[str]
    results: dict[str, TaskResult]
    lanes: dict[str, LaneState]
    lane_changed: asyncio.Event
    task_group: asyncio.TaskGroup | None
    next_rid: Callable[[], str]
    emit: Callable[..., Awaitable[None]]
    supervise_task: Callable[[dict[str, Any]], Coroutine[Any, Any, None]]


# ---------------------------------------------------------------------------
# Strict envelopes, session lookup, admission, placement, lanes, and results
# ---------------------------------------------------------------------------


def session_spec(session_tasks: Sequence[Mapping[str, Any]], task_id: str) -> dict[str, Any] | None:
    """Return an admitted task spec by id, if it is still in the session."""
    for entry in session_tasks:
        if entry.get("task_id") == task_id and isinstance(entry.get("spec"), dict):
            return cast(dict[str, Any], entry["spec"])
    return None


def strict_envelope(spec: dict[str, Any], msg: dict[str, Any]) -> dict[str, Any]:
    """The strict upward envelope for a worker result (I2.7 key set).

    Exactly the nine ``tasktree.upward_result`` keys — parent_task_id,
    unified_diff, diff_truncated, summary, metric_score,
    metric_breakdown, commits, files_changed, status. There is no
    transcript/scratchpad field to send, so a parent can never receive
    one. Used both for the parent envelope admitted into a child's
    context and for a dynamic child's own upward result.
    """
    values = bounded_strict_envelope(
        {
            "parent_task_id": spec.get("parent_task_id"),
            "unified_diff": msg.get("diff", ""),
            "diff_truncated": msg.get("diff_truncated", False),
            "summary": msg.get("summary", ""),
            "metric_score": msg.get("metric_score"),
            "metric_breakdown": msg.get("metric_breakdown", {}),
            "commits": msg.get("commits", []),
            "files_changed": msg.get("files_changed", []),
            "status": msg.get("status", "failed"),
        }
    )
    return {key: values[key] for key in ENVELOPE_KEYS}


async def _reject_child_proposal(
    host: ChildAdmissionHost,
    *,
    parent_task_id: str,
    child_task_id: str,
    kind: str,
    request_id: str,
    reason: str,
    message: str,
    proposal: dict[str, Any],
    rejections: list[tuple[str, str]] | None,
) -> list[str]:
    if rejections is not None:
        rejections.append((reason, message))
    await host.emit(
        "child_rejected",
        task_id=parent_task_id,
        request_id=request_id,
        parent_task_id=parent_task_id,
        child_task_id=child_task_id,
        child_kind=kind,
        reason=reason,
        message=message[:512],
    )
    await record_revision_conversation(
        host,
        outcome="rejected",
        parent_task_id=parent_task_id,
        child_task_id=child_task_id,
        child_kind=kind,
        request_id=request_id,
        reason=reason,
        proposal=proposal,
    )
    return []


def validate_child_admission(
    host: ChildAdmissionHost,
    parent_spec: dict[str, Any],
    proposal: dict[str, Any],
    parent_envelope: dict[str, Any],
    *,
    private_integration_base: str | None,
) -> tuple[
    tuple[dict[str, Any], dict[str, Any], dict[str, Any] | None] | None,
    tuple[str, str, dict[str, Any]] | None,
]:
    parent_task_id = parent_spec["task_id"]
    child_task_id = proposal["child_task_id"]
    kind = proposal["kind"]
    original_proposal = proposal
    try:
        proposal, budget_decision = prepare_child_budget(parent_spec, proposal)
        parse_child_policy(proposal.get("spec", {}))
    except (ValueError, ChildPolicyError) as exc:
        return None, (exc.__class__.__name__, str(exc), original_proposal)
    candidate = {
        "task_id": child_task_id,
        "kind": kind,
        "depends_on": [parent_task_id],
        "spec": proposal.get("spec", {}),
    }
    try:
        build_tree({"tasks": [*host.session_tasks, candidate]})
        child_spec = build_child_spec(host.session_dir, parent_spec, proposal, parent_envelope)
        if private_integration_base is not None:
            if Path(child_spec["repo"]).resolve() != Path(parent_spec["repo"]).resolve():
                raise ValueError("a suspended parent and its child must share one repository")
            child_spec["base_commit"] = private_integration_base
            child_spec["_private_parent_integration"] = True
        reject_duplicate_task_ownership(
            [*(task["spec"] for task in host.session_tasks), child_spec]
        )
    except (TaskTreeError, KeyError, TypeError, ValueError) as exc:
        return None, (exc.__class__.__name__, str(exc), proposal)
    if host.task_group is None:
        return None, ("NoActiveTaskGroup", "no active task group", proposal)
    return (child_spec, proposal, budget_decision), None


async def admit_child(
    host: ChildAdmissionHost,
    parent_spec: dict[str, Any],
    proposal: dict[str, Any],
    parent_envelope: dict[str, Any],
    *,
    private_integration_base: str | None = None,
    rejections: list[tuple[str, str]] | None = None,
) -> list[str]:
    """Validate one child revision, record it durably, then spawn it.

    Returns the admitted child task ids in admission order (one per
    proposal). A compatible cached-epoch child is pinned to the epoch's
    (provider, model) and carries the ``context_fork`` descriptor; an
    incompatible one runs the legacy summary-passing path.

    When ``rejections`` is a list, every rejection appends one bounded
    ``(reason, message)`` pair so the caller can reflect the batch outcome
    to the parent; admission verdicts themselves are never changed.

    The revision is validated with ``tasktree.build_tree`` over the
    accumulated session tasks plus the proposed child. A duplicate,
    cyclic, multi-parent, over-depth, or over-width revision (or an
    invalid child spec) is durably rejected with ``child_rejected`` and
    spawns nothing. A valid revision is appended to the session tree,
    durably recorded as ``child_admitted`` through the existing
    EventStore path (redacted), and spawned as a new session task with
    context limited to its own spec plus the parent's envelope — never
    sibling context or a parent transcript.
    """
    # The worker's run request identifies the whole model turn, so several
    # delegate calls can legitimately carry the same wire id.  Admission
    # is the durable identity boundary: allocate one supervisor id for
    # every proposal that crosses it, including rejected revisions.
    proposal = {**proposal, "request_id": host.next_rid()}
    request_id = proposal["request_id"]
    parent_task_id = parent_spec["task_id"]
    child_task_id = proposal["child_task_id"]
    kind = proposal["kind"]
    original_proposal = proposal
    validated, rejection = validate_child_admission(
        host,
        parent_spec,
        proposal,
        parent_envelope,
        private_integration_base=private_integration_base,
    )
    if rejection is not None:
        reason, message, rejected_proposal = rejection
        return await _reject_child_proposal(
            host,
            parent_task_id=parent_task_id,
            child_task_id=child_task_id,
            kind=kind,
            request_id=request_id,
            reason=reason,
            message=message,
            proposal=rejected_proposal,
            rejections=rejections,
        )
    assert validated is not None
    child_spec, proposal, budget_decision = validated

    # Append synchronously before the first await so concurrent proposals
    # observe this child and duplicate detection stays exact.  Everything
    # below has a rollback path until the durable admission event and the
    # task creation both succeed.
    host.session_tasks.append(
        {
            "task_id": child_task_id,
            "kind": kind,
            "depends_on": [parent_task_id],
            "spec": child_spec,
        }
    )
    try:
        await pin_fork_child(host, child_spec, parent_task_id, child_task_id, kind)
        await record_revision_conversation(
            host,
            outcome="admitted",
            parent_task_id=parent_task_id,
            child_task_id=child_task_id,
            child_kind=kind,
            request_id=request_id,
            proposal=original_proposal,
        )
        # This is the durable-before-spawn barrier.  A child is not an
        # admitted runtime object until this critical event succeeds.
        admitted_payload: dict[str, Any] = {
            "task_id": parent_task_id,
            "request_id": request_id,
            "parent_task_id": parent_task_id,
            "child_task_id": child_task_id,
            "child_kind": kind,
            "branch": child_spec.get("branch"),
        }
        if budget_decision is not None:
            admitted_payload["budget"] = budget_decision
        await host.emit("child_admitted", **admitted_payload)
    except ChildPolicyError as admission_error:
        rollback_child_admission(host, parent_task_id, child_task_id, child_spec)
        return await _reject_child_proposal(
            host,
            parent_task_id=parent_task_id,
            child_task_id=child_task_id,
            kind=kind,
            request_id=request_id,
            reason=admission_error.__class__.__name__,
            message=str(admission_error),
            proposal=proposal,
            rejections=rejections,
        )
    except BaseException as admission_error:
        rollback_child_admission(host, parent_task_id, child_task_id, child_spec)
        if rejections is not None:
            rejections.append(("AdmissionPersistenceFailed", str(admission_error)))
        try:
            await _reject_child_proposal(
                host,
                parent_task_id=parent_task_id,
                child_task_id=child_task_id,
                kind=kind,
                request_id=request_id,
                reason="AdmissionPersistenceFailed",
                message=str(admission_error),
                proposal=proposal,
                rejections=None,
            )
        except BaseException:
            pass
        raise

    # Register the completion future synchronously immediately before the
    # create_task call.  The future is the parent-facing terminality
    # signal; supervise_task resolves it exactly once in its finally.
    loop = asyncio.get_running_loop()
    completion = loop.create_future()
    host.child_tasks.setdefault(parent_task_id, []).append(completion)
    host.child_completion[child_task_id] = completion
    host.child_parent[child_task_id] = parent_task_id
    child_coroutine = host.supervise_task(child_spec)
    try:
        host.child_runners[child_task_id] = host.task_group.create_task(child_coroutine)
    except BaseException as create_error:
        child_coroutine.close()
        reason = str(create_error)[:512]
        if rejections is not None:
            rejections.append(("ChildSpawnFailed", str(create_error)))
        try:
            # Admission is already durable. Close it with a durability-critical
            # child terminal event before removing in-memory state so replay
            # never leaves a failed spawn looking queued.
            await host.emit(
                "child_failed",
                task_id=child_task_id,
                request_id=request_id,
                parent_task_id=parent_task_id,
                child_task_id=child_task_id,
                child_kind=kind,
                reason="ChildSpawnFailed",
                message=reason,
            )
            await record_revision_conversation(
                host,
                outcome="failed",
                parent_task_id=parent_task_id,
                child_task_id=child_task_id,
                child_kind=kind,
                request_id=request_id,
                reason="ChildSpawnFailed",
                proposal=proposal,
            )
        finally:
            rollback_child_admission(host, parent_task_id, child_task_id, child_spec)
        return []
    host.admitted_children.setdefault(parent_task_id, []).append(child_task_id)
    return [child_task_id]


def rollback_child_admission(
    host: ChildAdmissionHost, parent_task_id: str, child_task_id: str, child_spec: dict[str, Any]
) -> None:
    """Remove every in-memory child admission artifact before spawn."""
    host.session_tasks[:] = [
        task for task in host.session_tasks if task.get("spec") is not child_spec
    ]
    admitted = host.admitted_children.get(parent_task_id)
    if admitted is not None:
        host.admitted_children[parent_task_id] = [
            task_id for task_id in admitted if task_id != child_task_id
        ]
    completion = host.child_completion.pop(child_task_id, None)
    host.child_parent.pop(child_task_id, None)
    if completion is not None and not completion.done():
        completion.cancel()
    futures = host.child_tasks.get(parent_task_id)
    if futures is not None and completion is not None:
        host.child_tasks[parent_task_id] = [
            future for future in futures if future is not completion
        ]
    release_lane(host.lanes, child_spec)
    host.lane_changed.set()


def child_results_for_resume(
    host: ChildAdmissionHost,
    parent_task_id: str,
    child_ids: list[str],
    *,
    checkpoint_ref: Any,
    epoch: Any,
    rejection_feedback: str | None = None,
) -> dict[str, Any]:
    """One bounded resume payload: every admitted child's strict envelope.

    Children are ordered by admission (deterministic); ``child_ids``
    carries those admitted identities parallel to ``child_results`` (same
    order, same truncation) so the worker attributes each envelope by
    admission, never by proposal order. ``child_usage`` carries recorded
    reducer snapshots in that same order, not envelope accounting claims.
    A child with no
    terminal envelope yet synthesizes a bounded failure envelope so the
    resume never blocks on a missing result. Every envelope is normalized
    to the strict parent-envelope caps (the worker re-validates each
    child result as a strict envelope), and the list is capped at
    ``MAX_ENVELOPE_ITEMS`` with ``child_results_truncated`` set when
    dropped. ``rejection_feedback`` carries the one bounded per-batch
    correction for a fully-rejected delegate batch (None otherwise).
    """
    # Replay the existing durable owner; worker result usage is not the
    # accounting source and may omit summary or failed attempts.
    recorded = BranchState(identity=Identity(branch_id=parent_task_id))
    admitted_ids = set(child_ids)
    if host.store is not None and admitted_ids:
        for event in host.store.events_after(0):
            if (
                event.get("kind") == "child_admitted" and event.get("task_id") == parent_task_id
            ) or (event.get("kind") == "usage_event" and event.get("task_id") in admitted_ids):
                recorded = reduce(recorded, event)
    usage_by_child = {child.branch_id: child.usage for child in recorded.children}
    child_results: list[dict[str, Any]] = []
    child_usage: list[dict[str, Any] | None] = []
    emitted_child_ids: list[str] = []
    truncated = False
    workspace_changed = False
    for child_id in child_ids:
        child_spec = session_spec(host.session_tasks, child_id)
        result = host.results.get(child_id)
        if (
            child_spec is not None
            and child_spec.get("_private_parent_integration") is True
            and result is not None
            and result.status == "succeeded"
            and result.merge_sha is not None
        ):
            workspace_changed = True
        envelope = host.child_result_by_task.get(child_id)
        if envelope is None:
            result = host.results.get(child_id)
            summary = result.reason if result is not None else "child result missing"
            envelope = {
                "parent_task_id": parent_task_id,
                "unified_diff": "",
                "diff_truncated": False,
                "summary": cap_utf8(cast(str, summary), MAX_ENVELOPE_FIELD_CHARS),
                "metric_score": None,
                "metric_breakdown": {},
                "commits": [],
                "files_changed": [],
                "status": (
                    "cancelled"
                    if result is not None and result.reason == "cancelled"
                    else "failed"
                ),
            }
        if len(child_results) >= MAX_ENVELOPE_ITEMS:
            truncated = True
            continue
        child_results.append(bounded_resume_envelope(envelope))
        emitted_child_ids.append(child_id)
        usage = usage_by_child.get(child_id)
        snapshot = usage.to_dict() if usage is not None and usage.calls else None
        if snapshot is not None and len(json.dumps(snapshot).encode("utf-8")) > 2048:
            raise ValueError("recorded child usage exceeds resume byte cap")
        child_usage.append(snapshot)
    return {
        "checkpoint_ref": checkpoint_ref,
        "epoch": epoch,
        "child_ids": emitted_child_ids,
        "child_usage": child_usage,
        "child_results": child_results,
        "child_results_truncated": truncated,
        "workspace_changed": workspace_changed,
        "rejection_feedback": rejection_feedback,
    }


async def await_suspend_children(
    host: ChildAdmissionHost, parent_task_id: str, remaining: float
) -> None:
    """Wait within the parent budget; its terminal path owns cancellation."""
    pending = [
        future
        for future in host.child_tasks.get(parent_task_id, ())
        if future is not None and not future.done()
    ]
    if pending:
        await asyncio.wait(pending, timeout=max(0.0, remaining))


async def cancel_running_children(host: ChildAdmissionHost, parent_task_id: str) -> None:
    children = [
        task
        for task_id, task in host.child_runners.items()
        if host.child_parent.get(task_id) == parent_task_id and not task.done()
    ]
    for task in children:
        task.cancel()
    if children:
        await asyncio.gather(*children, return_exceptions=True)


def validate_semantic_checkpoint(
    host: ChildAdmissionHost, parent_task_id: str, checkpoint_ref: Any
) -> str:
    if not isinstance(checkpoint_ref, str) or not checkpoint_ref:
        raise ChildPolicyError(
            "child context_mode=semantic requires a persisted summary-only "
            "parent checkpoint: parent checkpoint reference is missing"
        )
    try:
        checkpoint_data = load_epoch_checkpoint_data(
            host.session_dir, parent_task_id, checkpoint_ref
        )
        checkpoint = validate_epoch_checkpoint_data(
            checkpoint_data,
            checkpoint_ref,
            expected_task_id=parent_task_id,
        )
        semantic_summary_messages(checkpoint.full_messages)
    except (OSError, TypeError, ValueError) as exc:
        detail = str(exc) or exc.__class__.__name__
        raise ChildPolicyError(
            "child context_mode=semantic requires a persisted summary-only "
            f"parent checkpoint: {detail}"
        ) from exc
    return checkpoint_ref


def _apply_child_placement(
    child_spec: dict[str, Any],
    placement: str,
    parent_provider: Any,
    cache_key: Any,
    *,
    inherit_provider: bool,
) -> None:
    if placement == "spread":
        apply_spread(child_spec, parent_provider)
    elif inherit_provider:
        pin_parent_provider(child_spec, parent_provider, cache_key)


async def _pin_declared_child(
    host: ChildAdmissionHost,
    child_spec: dict[str, Any],
    parent_task_id: str,
    child_task_id: str,
    kind: str | None,
    declared: tuple[str, str],
    epoch: dict[str, Any] | None,
    cache_key: Any,
) -> None:
    context_mode, placement = declared
    parent_provider = cache_key.get("provider") if isinstance(cache_key, dict) else None
    if context_mode == "trunk":
        if not pin_exact_fork(child_spec, epoch, parent_task_id, child_task_id, kind):
            raise ChildPolicyError(
                "child context_mode=trunk requires an exact compatible "
                "parent checkpoint (unredacted required); use semantic or fresh instead "
                "(semantic needs a persisted summary-only checkpoint; fresh needs none)"
            )
        compatible, semantic_reuse, inherit_provider = True, False, False
    elif context_mode == "semantic":
        checkpoint_ref = epoch.get("checkpoint_ref") if isinstance(epoch, dict) else None
        child_spec["summary_trunk_ref"] = validate_semantic_checkpoint(
            host,
            parent_task_id, checkpoint_ref
        )
        compatible, semantic_reuse, inherit_provider = False, True, True
    else:
        # context_mode == "fresh": remove all parent context.
        child_spec.pop("summary_trunk_ref", None)
        child_spec.pop("context_fork", None)
        child_spec.pop("parent_envelope", None)
        compatible, semantic_reuse, inherit_provider = False, False, True
    child_spec["_required_context_mode"] = context_mode
    _apply_child_placement(
        child_spec,
        placement,
        parent_provider,
        cache_key,
        inherit_provider=inherit_provider,
    )
    await _emit_child_fork_event(
        host,
        parent_task_id,
        child_task_id,
        kind,
        epoch,
        compatible=compatible,
        semantic_reuse=semantic_reuse,
        context_mode=context_mode,
        placement=placement,
        spread_from_provider=(parent_provider if placement == "spread" else None),
    )


async def pin_fork_child(
    host: ChildAdmissionHost,
    child_spec: dict[str, Any],
    parent_task_id: str,
    child_task_id: str,
    kind: str | None,
) -> None:
    """Resolve one child's context representation and placement.

    When the child declares ``context_mode``/``placement``, that policy is
    authoritative (owner spec): trunk requires an exact compatible parent
    checkpoint and is REJECTED (raised) when impossible; semantic imports
    only the immutable summary trunk; fresh removes all parent context.
    ``placement=spread`` prefers another feasible provider lane and falls
    back to the full feasible set; ``inherit`` keeps the parent
    provider/model. An undeclared child keeps the automatic
    compatibility resolution (exact fork when legal, otherwise semantic).
    """
    declared = declared_child_policy(child_spec)
    if not host.context_reuse:
        if declared is not None and declared[0] in {"trunk", "semantic"}:
            raise ChildPolicyError(
                f"child context_mode={declared[0]} requires context reuse to be enabled"
            )
        if declared is not None:
            if declared[0] == "fresh":
                child_spec.pop("summary_trunk_ref", None)
                child_spec.pop("context_fork", None)
                child_spec.pop("parent_envelope", None)
            child_spec["_required_context_mode"] = declared[0]
        return
    epoch = host.task_epochs.get(parent_task_id)
    cache_key = epoch.get("cache_key") if isinstance(epoch, dict) else None
    if declared is not None:
        await _pin_declared_child(
            host,
            child_spec, parent_task_id, child_task_id, kind, declared, epoch, cache_key
        )
        return

    # Undeclared: automatic compatibility resolution (legacy path).
    if not isinstance(epoch, dict):
        return
    authorized = frozenset(child_spec.get("authorized_providers") or ())
    compatible, reason = fork_cache_compatible_supervisor(child_spec, epoch, authorized)
    semantic_reuse = (
        not compatible
        and isinstance(cache_key, dict)
        and type(cache_key.get("redacted")) is bool
        and isinstance(epoch.get("checkpoint_ref"), str)
        and bool(epoch.get("checkpoint_ref"))
    )
    fork_payload: dict[str, Any] = {
        "parent_task_id": parent_task_id,
        "child_task_id": child_task_id,
        "child_kind": kind,
        "epoch": epoch.get("epoch"),
        "compatible": compatible,
        "semantic_reuse": semantic_reuse,
    }
    if reason is not None:
        fork_payload["reason"] = reason
    await host.emit(
        "context_fork",
        task_id=parent_task_id,
        **fork_payload,
    )
    if semantic_reuse:
        # Cold semantic children choose an independent provider lane. Only
        # exact cache-compatible forks inherit the parent provider/model.
        child_spec.pop("assigned_provider", None)
        fanout = child_spec.get("fanout_config")
        if isinstance(fanout, dict):
            fanout.pop("provider", None)
            fanout.pop("assigned_provider", None)
        child_spec["summary_trunk_ref"] = epoch["checkpoint_ref"]
        return
    if not compatible or not isinstance(cache_key, dict):
        await host.emit(
            "context_fork_skipped",
            task_id=parent_task_id,
            parent_task_id=parent_task_id,
            child_task_id=child_task_id,
            epoch=epoch.get("epoch"),
            reason=reason or "incompatible epoch",
        )
        return
    apply_exact_fork(child_spec, epoch, parent_task_id, child_task_id, kind, cache_key)


def pin_exact_fork(
    child_spec: dict[str, Any],
    epoch: dict[str, Any] | None,
    parent_task_id: str,
    child_task_id: str,
    kind: str | None,
) -> bool:
    """Pin an exact cache-compatible fork; return False when impossible."""
    if not isinstance(epoch, dict):
        return False
    cache_key = epoch.get("cache_key")
    if not isinstance(cache_key, dict):
        return False
    authorized = frozenset(child_spec.get("authorized_providers") or ())
    compatible, _reason = fork_cache_compatible_supervisor(child_spec, epoch, authorized)
    if not compatible:
        return False
    apply_exact_fork(child_spec, epoch, parent_task_id, child_task_id, kind, cache_key)
    return True


def apply_exact_fork(
    child_spec: dict[str, Any],
    epoch: dict[str, Any],
    parent_task_id: str,
    child_task_id: str,
    kind: str | None,
    cache_key: dict[str, Any],
) -> None:
    """Pin the child to the epoch's provider/model with a context fork."""
    provider = cache_key.get("provider")
    if not isinstance(provider, str):
        return
    boundary = cache_key.get("provider_boundary")
    if not isinstance(boundary, dict):
        return
    descriptor = {
        "checkpoint_ref": epoch["checkpoint_ref"],
        "provider": provider,
        "model": cache_key["model"],
        "cache_identity": cache_key["cache_identity"],
        "system_sha256": cache_key["system_sha256"],
        "tools_sha256": cache_key["tools_sha256"],
        "prefix_sha256": cache_key["prefix_sha256"],
        "suffix_sha256": cache_key["suffix_sha256"],
        "full_sha256": cache_key["full_sha256"],
        "prefix_bytes": cache_key["prefix_bytes"],
        "provider_boundary": boundary,
    }
    fanout = child_spec.get("fanout_config")
    if not isinstance(fanout, dict):
        fanout = child_spec["fanout_config"] = {}
    fanout["model"] = descriptor["model"]
    child_spec["assigned_provider"] = provider
    child_spec["context_fork"] = descriptor
    # The exact-fork provider pin is supervisor-owned. Admission must
    # still pass through the provider lane; pinning context compatibility
    # is not permission to exceed concurrent or request-slot capacity.
    child_spec["_supervisor_pinned_lane"] = True


def pin_parent_provider(
    child_spec: dict[str, Any],
    parent_provider: Any,
    cache_key: dict[str, Any] | None,
) -> None:
    """Pin the parent provider/model (semantic/fresh + inherit)."""
    if not isinstance(parent_provider, str) or not isinstance(cache_key, dict):
        return
    model = cache_key.get("model")
    if not isinstance(model, str):
        return
    child_spec["assigned_provider"] = parent_provider
    child_spec["_supervisor_pinned_lane"] = True
    fanout = child_spec.get("fanout_config")
    if not isinstance(fanout, dict):
        fanout = child_spec["fanout_config"] = {}
    fanout["model"] = model


def apply_spread(child_spec: dict[str, Any], parent_provider: Any) -> None:
    """Prefer another feasible provider; parent remains the fallback."""
    if child_spec.get("_provider_pinned"):
        return
    child_spec.pop("assigned_provider", None)
    fanout = child_spec.get("fanout_config")
    if isinstance(fanout, dict):
        fanout.pop("provider", None)
        fanout.pop("assigned_provider", None)
    if isinstance(parent_provider, str):
        child_spec["spread_from_provider"] = parent_provider


async def _emit_child_fork_event(
    host: ChildAdmissionHost,
    parent_task_id: str,
    child_task_id: str,
    kind: str | None,
    epoch: dict[str, Any] | None,
    *,
    compatible: bool,
    semantic_reuse: bool,
    context_mode: str,
    placement: str,
    spread_from_provider: str | None,
    resolved_context_mode: str | None = None,
    reason: str | None = None,
) -> None:
    """Emit one context_fork event with requested and resolved policy."""
    payload: dict[str, Any] = {
        "task_id": parent_task_id,
        "parent_task_id": parent_task_id,
        "child_task_id": child_task_id,
        "child_kind": kind,
        "epoch": epoch.get("epoch") if isinstance(epoch, dict) else None,
        "compatible": compatible,
        "semantic_reuse": semantic_reuse,
        "context_mode": context_mode,
        "placement": placement,
        "resolved_context_mode": resolved_context_mode or context_mode,
        "resolved_placement": placement,
        "spread_from_provider": spread_from_provider,
    }
    if reason is not None:
        payload["reason"] = reason
    await host.emit(
        "context_fork",
        **payload,
    )


async def record_revision_conversation(
    host: ChildAdmissionHost,
    *,
    outcome: str,
    parent_task_id: str,
    child_task_id: str,
    child_kind: str | None,
    request_id: str | None,
    reason: str | None = None,
    proposal: dict[str, Any],
) -> None:
    """Durably append one conversation row per admitted/rejected revision.

    One ``kind="system"`` row per revision, keyed by ``node_id`` = child
    task id; the parent task is recorded in ``meta`` (the schema's
    ``parent_id`` column is a row id, not a task id). A
    store failure raises — the boundary never silently succeeds.
    """
    if host.conversations is None:
        return
    record: dict[str, Any] = {
        "outcome": outcome,
        "parent_task_id": parent_task_id,
        "child_task_id": child_task_id,
        "child_kind": child_kind,
        "request_id": request_id,
    }
    if reason is not None:
        record["reason"] = reason
    record["proposal"] = dict(proposal)
    try:
        await asyncio.to_thread(
            host.conversations.append,
            child_task_id,
            "system",
            json.dumps(record, sort_keys=True, default=str),
            kind="system",
            meta={"parent_task_id": parent_task_id},
        )
    except (ConversationStoreError, RuntimeError) as exc:
        raise ConversationAppendError("conversation store append failed") from exc


def take_generation_proposals(
    host: ChildAdmissionHost, task_id: str, generation: int
) -> tuple[dict[str, Any], ...]:
    """Detach only one generation's buffered child proposals."""
    entries = host.pending_children.pop(task_id, [])
    selected: list[dict[str, Any]] = []
    remaining: list[tuple[int, dict[str, Any]]] = []
    for entry_generation, proposal in entries:
        if entry_generation == generation:
            selected.append(proposal)
        else:
            remaining.append((entry_generation, proposal))
    if remaining:
        host.pending_children[task_id] = remaining
    return tuple(selected)


async def reject_child_proposals(
    host: ChildAdmissionHost,
    parent_task_id: str,
    proposals: Sequence[dict[str, Any]],
    *,
    reason: str,
    message: str,
) -> None:
    """Durably reject proposals that cannot cross a terminal boundary."""
    for proposal in proposals:
        proposal = {**proposal, "request_id": host.next_rid()}
        child_task_id = wire_str(proposal.get("child_task_id"))
        child_kind = wire_str(proposal.get("kind"))
        await host.emit(
            "child_rejected",
            task_id=parent_task_id,
            request_id=wire_str(proposal.get("request_id")),
            parent_task_id=parent_task_id,
            child_task_id=child_task_id,
            child_kind=child_kind,
            reason=reason,
            message=message,
        )
        if child_task_id is not None:
            await record_revision_conversation(
                host,
                outcome="rejected",
                parent_task_id=parent_task_id,
                child_task_id=child_task_id,
                child_kind=child_kind,
                request_id=wire_str(proposal.get("request_id")),
                reason=reason,
                proposal=proposal,
            )


async def admit_generation_children(
    host: ChildAdmissionHost,
    parent_spec: dict[str, Any],
    parent_envelope: dict[str, Any],
    proposals: Sequence[dict[str, Any]],
    *,
    private_integration_base: str | None = None,
) -> tuple[list[str], list[tuple[str, str]]]:
    """Admit proposals after the permitted parent lifecycle verdict.

    Returns the admitted child ids plus the batch's bounded rejection
    ``(reason, message)`` pairs (feedback only; verdicts are unchanged).
    """
    admitted: list[str] = []
    rejections: list[tuple[str, str]] = []
    for proposal in proposals:
        admitted.extend(
            await admit_child(
                host,
                parent_spec,
                proposal,
                parent_envelope,
                private_integration_base=private_integration_base,
                rejections=rejections,
            )
        )
    return admitted, rejections


async def emit_provider_infeasible(host: ChildAdmissionHost, spec: Mapping[str, Any]) -> None:
    """Persist each credential-infeasible provider once for this task."""
    records = spec.get("_provider_infeasible", ())
    if not isinstance(records, list | tuple):
        return
    if isinstance(spec, dict):
        spec.pop("_provider_infeasible", None)
    for record in records:
        if not isinstance(record, tuple) or len(record) != 2:
            continue
        provider, reason = record
        if isinstance(provider, str) and isinstance(reason, str):
            await host.emit(
                "provider_infeasible",
                task_id=spec.get("task_id"),
                provider=provider,
                reason=reason,
            )


def reserve_assigned_lane(host: ChildAdmissionHost, spec: dict[str, Any]) -> None:
    """Reserve the task's already-selected provider lane or raise temporary capacity."""
    if spec.get("_lane_reserved"):
        return
    provider_name = spec.get("assigned_provider")
    if not isinstance(provider_name, str) or not provider_name:
        raise ValueError("assigned provider lane reservation requires a provider")
    lane = host.lanes.get(provider_name)
    if lane is None:
        providers = load_providers(provider_config_path(os.environ, spec))
        configured = next(
            (provider for provider in providers if provider.name == provider_name),
            None,
        )
        if configured is None:
            # Custom/external workers can carry provider identities that
            # are intentionally outside Cambium's configured lane set.
            # There is no supervisor-owned capacity contract to enforce
            # for those identities, so preserve that compatibility path
            # instead of inventing a lane from incomplete information.
            spec.pop("_supervisor_pinned_lane", None)
            return
        ensure_lanes(host.lanes, [configured])
        lane = host.lanes[provider_name]
    retry_after_count = 0
    if host.debt_store is not None:
        current = host.debt_store.as_mapping().get(provider_name)
        if current is not None:
            retry_after_count = current.retry_after_count
    if lane.reserve(retry_after_count):
        spec["_lane_reserved"] = True
        return
    retry_at: float | None = None
    lane.has_request_slot(retry_after_count)
    if (
        lane.request_slots is not None
        and lane.requests_per_minute is not None
        and lane.requests_per_minute > 0
        and lane.request_slots < 1.0
    ):
        retry_at = time.time() + (1.0 - lane.request_slots) * 60.0 / lane.requests_per_minute
    raise LaneCapacityExhausted(
        f"waiting for assigned provider lane {provider_name!r}",
        retry_at=retry_at,
    )


async def await_reacquire_lane(
    host: ChildAdmissionHost, spec: dict[str, Any], deadline: float
) -> None:
    """Reacquire a lane released by a suspended parent without exceeding capacity."""
    while True:
        host.lane_changed.clear()
        try:
            reserve_assigned_lane(host, spec)
            return
        except LaneCapacityExhausted as exc:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("provider capacity wait exceeded task wall budget") from exc
            delay = remaining
            if exc.retry_at is not None:
                delay = min(delay, max(0.001, exc.retry_at - time.time()))
            try:
                await asyncio.wait_for(host.lane_changed.wait(), timeout=delay)
            except TimeoutError:
                if time.monotonic() >= deadline:
                    raise TimeoutError(
                        "provider capacity wait exceeded task wall budget"
                    ) from exc


def resolve_assignment(host: ChildAdmissionHost, spec: dict[str, Any]) -> None:
    """Admission-time (provider, model) selection for un-pinned tasks.

    Mutates ``spec`` when it declares ``model_candidates`` and its
    fanout_config has no pinned model (solution C), and books the chosen
    provider's lane +1 in_flight (H1). Supervisor-owned exact/inherit pins
    reserve their already-selected provider through the same lane before
    worker admission. Tasks pre-assigned by ``preassign_lanes`` already
    hold their lane reservation.
    """
    if spec.get("_supervisor_pinned_lane"):
        reserve_assigned_lane(host, spec)
        return
    if host.debt_store is None:
        return
    if resolve_model_candidates(
        spec,
        host.debt_store.as_mapping(),
        host.lanes,
        provider_environment=host.provider_environment,
        oauth_store=host.oauth_store,
    ):
        host.lanes[spec["assigned_provider"]].in_flight += 1
        spec["_lane_reserved"] = True


async def await_assignment(host: ChildAdmissionHost, spec: dict[str, Any], deadline: float) -> None:
    """Queue on actual capacity; wake on release, usage, or a known reset."""
    queued = False
    while True:
        host.lane_changed.clear()
        try:
            resolve_assignment(host, spec)
            return
        except LaneCapacityExhausted as exc:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("provider capacity wait exceeded task wall budget") from exc
            if not queued:
                await host.emit("task_queued", task_id=spec["task_id"], reason=str(exc))
                queued = True
            delay = remaining
            if exc.retry_at is not None:
                delay = min(delay, max(0.001, exc.retry_at - time.time()))
            try:
                await asyncio.wait_for(host.lane_changed.wait(), timeout=delay)
            except TimeoutError:
                if time.monotonic() >= deadline:
                    raise TimeoutError(
                        "provider capacity wait exceeded task wall budget"
                    ) from exc


async def record_context_checkpoint_conversation(
    host: ChildAdmissionHost, task_id: str, checkpoint_ref: str, epoch: int
) -> None:
    """Append one redacted raw row for every message in an epoch checkpoint."""
    if host.conversations is None:
        return
    try:
        checkpoint = await asyncio.to_thread(
            load_epoch_checkpoint_messages,
            host.session_dir,
            task_id,
            checkpoint_ref,
        )
    except (OSError, ValueError) as exc:
        raise ConversationAppendError("conversation checkpoint load failed") from exc

    meta = {"checkpoint_ref": checkpoint_ref, "epoch": epoch}
    for message in (
        *checkpoint["provider_messages"],
        *checkpoint["continuation_suffix"],
    ):
        try:
            await asyncio.to_thread(
                host.conversations.append,
                task_id,
                message["role"],
                message["content"],
                kind="turn",
                meta=meta,
            )
        except (ConversationStoreError, RuntimeError) as exc:
            raise ConversationAppendError("conversation store append failed") from exc


def capture_child_result(
    host: ChildAdmissionHost,
    spec: dict[str, Any],
    msg: Mapping[str, Any],
    *,
    request_id: str | None = None,
    generation: int | None = None,
) -> None:
    """Capture the latest terminal-generation envelope for one child.

    A worker may emit a correlated envelope and then crash, causing a
    restart. The envelope is provisional until the supervisor accepts that
    generation's integrity/merge verdict, so never use a first-envelope
    rule here. Keep the generation-indexed record as an audit/debug seam
    and expose only the greatest terminal generation to the parent.
    """
    task_id = spec["task_id"]
    parent_task_id = host.child_parent.get(task_id)
    if parent_task_id is None:
        return
    terminal_generation = generation if isinstance(generation, int) else 0
    envelope = strict_envelope(spec, dict(msg))
    by_generation = host.child_result_by_generation.setdefault(task_id, {})
    by_generation[terminal_generation] = (envelope, (request_id, generation))
    latest_generation = max(by_generation)
    latest_envelope, latest_meta = by_generation[latest_generation]
    previous = host.child_result_by_task.get(task_id)
    host.child_result_by_task[task_id] = latest_envelope
    host.child_result_meta[task_id] = latest_meta
    siblings = host.child_envelopes.setdefault(parent_task_id, [])
    if previous is not None:
        siblings[:] = [item for item in siblings if item is not previous]
    if latest_envelope not in siblings:
        siblings.append(latest_envelope)


def synthetic_child_result(
    host: ChildAdmissionHost, spec: dict[str, Any], *, cancelled: bool = False
) -> dict[str, Any]:
    """Build a bounded terminal envelope when a child has no wire result."""
    task_id = spec["task_id"]
    parent_task_id = host.child_parent.get(task_id, spec.get("parent_task_id"))
    result = host.results.get(task_id)
    if cancelled:
        status = "cancelled"
        reason = "child cancelled"
    elif result is None:
        status = "failed"
        reason = "child supervision ended without a result"
    else:
        status = "failed" if result.status != "succeeded" else "succeeded"
        reason = result.reason or "child failed"
    return bounded_strict_envelope(
        {
            "parent_task_id": parent_task_id,
            "unified_diff": "",
            "diff_truncated": False,
            "summary": reason,
            "metric_score": None,
            "metric_breakdown": {},
            "commits": [],
            "files_changed": [],
            "status": status,
        }
    )


async def publish_child_result(
    host: ChildAdmissionHost, task_id: str, envelope: dict[str, Any]
) -> None:
    """Publish one correlated child result event, first result wins."""
    if task_id in host.child_result_emitted:
        return
    parent_task_id = host.child_parent.get(task_id)
    if parent_task_id is None:
        return
    host.child_result_emitted.add(task_id)
    request_id, generation = host.child_result_meta.get(task_id, (None, None))
    await host.emit(
        "child_result",
        task_id=task_id,
        request_id=request_id,
        generation=generation,
        **bounded_resume_envelope(envelope),
    )


async def complete_child(
    host: ChildAdmissionHost, spec: dict[str, Any], *, cancelled: bool
) -> None:
    """Resolve an admitted child's completion future exactly once."""
    task_id = spec["task_id"]
    if task_id not in host.child_parent:
        return
    result = host.results.get(task_id)
    envelope = host.child_result_by_task.get(task_id)
    # A worker can report success and then fail supervisor-owned integrity
    # or merge checks.  The upward result follows the final supervisor
    # verdict, not the provisional wire status.
    if envelope is None or (
        result is not None
        and result.status != "succeeded"
        and envelope.get("status") == "succeeded"
    ):
        previous = envelope
        envelope = synthetic_child_result(host, spec, cancelled=cancelled)
        host.child_result_by_task[task_id] = envelope
        parent_task_id = host.child_parent[task_id]
        host.child_envelopes[parent_task_id] = [
            item
            for item in host.child_envelopes.get(parent_task_id, ())
            if item is not previous
        ]
        host.child_envelopes[parent_task_id].append(envelope)
        host.child_result_meta.setdefault(task_id, (None, None))
    await publish_child_result(host, task_id, envelope)
    future = host.child_completion.get(task_id)
    if future is not None and not future.done():
        future.set_result(envelope)
