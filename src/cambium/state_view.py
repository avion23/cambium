"""One read-only current-state view for the model, CLI and terminal."""

from __future__ import annotations

import re
from collections.abc import Iterator, Mapping
from dataclasses import replace
from pathlib import Path
from typing import Any

from .branch_history import session_event_stores
from .branch_model import Lifecycle
from .branch_state import BranchState, Identity, reduce
from .situation import render_situation_frame
from .store import iter_event_pages

_EVENT_PAGE_SIZE = 4096
_PARENT_KEYS = ("parent_task_id", "parent_branch_id")
_PARENT_CHILD_EVENT_KINDS = frozenset(
    {
        "child_admitted",
        "child_rejected",
        "child_failed",
        "context_fork",
        "context_fork_skipped",
        "child_result",
    }
)


def _iter_store_events(store: Path) -> Iterator[Mapping[str, Any]]:
    """Yield one durable store's rows stamped with their interactive-turn scope.

    The reducer folds a pure event stream; the reader owns where each event
    was recorded. Stamping the source turn lets projected tool references
    carry the scope branch_history needs to resolve identities that repeat
    across interactive turns.
    """

    name = store.parent.parent.name
    scope = name if re.fullmatch(r"turn-[0-9]+", name) else ""
    for page in iter_event_pages(store, page_size=_EVENT_PAGE_SIZE):
        for event in page:
            yield {**event, "session": scope} if scope else event


def _event_parent_id(event: Mapping[str, Any]) -> str | None:
    """Return the durable parent identity carried by one child-owned event."""
    payload = event.get("payload")
    for source in (payload if isinstance(payload, Mapping) else {}, event):
        for key in _PARENT_KEYS:
            value = source.get(key)
            if isinstance(value, str) and value:
                return value
    return None


def _project_parent_child_event(
    state: BranchState, event: Mapping[str, Any], task_id: str
) -> BranchState:
    """Promote one parent-owned child event into the focused child state."""
    parent_id = _event_parent_id(event) or (
        event.get("task_id") if isinstance(event.get("task_id"), str) else None
    )
    reduced = reduce(state, event)
    child = next((item for item in reduced.children if item.branch_id == task_id), None)
    if child is None:
        resolved_parent = reduced.identity.parent_branch_id or (
            parent_id if parent_id != task_id else None
        )
        if resolved_parent != reduced.identity.parent_branch_id:
            return replace(
                reduced,
                identity=replace(reduced.identity, parent_branch_id=resolved_parent),
            )
        return reduced

    lifecycle = (
        child.lifecycle
        if reduced.identity.lifecycle is Lifecycle.UNKNOWN
        else reduced.identity.lifecycle
    )
    assigned_provider = child.assigned_provider or reduced.resources.assigned_provider
    assigned_model = child.assigned_model or reduced.resources.assigned_model
    provider_lease = reduced.resources.provider_lease
    if assigned_provider is not None and assigned_model is not None:
        provider_lease = f"{assigned_provider}/{assigned_model}"
    elif assigned_provider is not None and provider_lease is None:
        provider_lease = assigned_provider
    resources = replace(
        reduced.resources,
        provider=child.provider or assigned_provider or reduced.resources.provider,
        model=child.model or assigned_model or reduced.resources.model,
        assigned_provider=assigned_provider,
        assigned_model=assigned_model,
        provider_lease=provider_lease,
    )
    context = replace(
        reduced.context,
        epoch=child.epoch if child.epoch is not None else reduced.context.epoch,
        checkpoint_ref=child.checkpoint_ref or reduced.context.checkpoint_ref,
        lineage=child.lineage if child.lineage != "unknown" else reduced.context.lineage,
    )
    artifacts = replace(
        reduced.artifacts,
        accepted_integration_head=(
            child.accepted_artifact_head or reduced.artifacts.accepted_integration_head
        ),
    )
    return replace(
        reduced,
        identity=replace(
            reduced.identity,
            branch_id=task_id,
            parent_branch_id=(
                child.parent_branch_id
                or reduced.identity.parent_branch_id
                or (parent_id if parent_id != task_id else None)
            ),
            generation=(
                child.generation if child.generation is not None else reduced.identity.generation
            ),
            lifecycle=lifecycle,
            turn=child.turn if child.turn is not None else reduced.identity.turn,
        ),
        resources=resources,
        context=context,
        artifacts=artifacts,
        result=child.result if child.result is not None else reduced.result,
        children=tuple(item for item in reduced.children if item is not child),
    )


def _task_state(store: Path, task_id: str) -> BranchState | None:
    """Fold one task and its descendants; None when the store never names it."""
    descendants = {task_id}
    state = BranchState(identity=Identity(branch_id=task_id))
    found = False
    for event in _iter_store_events(store):
        raw_payload = event.get("payload")
        payload = dict(raw_payload) if isinstance(raw_payload, Mapping) else {}
        owner = event.get("task_id")
        if (
            owner != task_id
            and event.get("kind") in _PARENT_CHILD_EVENT_KINDS
            and isinstance(raw_payload, Mapping)
            and payload.get("child_task_id") == task_id
        ):
            found = True
            state = _project_parent_child_event(state, event, task_id)
            continue
        found = found or owner == task_id
        parent_ref = payload.get("parent_task_id") or owner
        if parent_ref in descendants:
            child = payload.get("child_task_id")
            if isinstance(child, str) and child:
                descendants.add(child)
        if owner not in descendants:
            continue
        if owner != task_id:
            state = reduce(state, event)
            continue
        # The focused task is the root of this view: its own parent link is
        # identity, not a reason to project it as somebody's child.
        parent_id = _event_parent_id(event) or state.identity.parent_branch_id
        for key in _PARENT_KEYS:
            payload.pop(key, None)
        state = reduce(state, {**event, **dict.fromkeys(_PARENT_KEYS), "payload": payload})
        if parent_id is not None:
            state = replace(state, identity=replace(state.identity, parent_branch_id=parent_id))
    return state if found else None


def _session_state(store: Path) -> BranchState | None:
    state = BranchState()
    for event in _iter_store_events(store):
        state = reduce(state, event)
    return state if state.source_watermark else None


def load_state(session_dir: str | Path, task_id: str | None = None) -> BranchState:
    """Replay the latest relevant turn, never interleave turn-local sequence IDs."""
    for store in reversed(session_event_stores(Path(session_dir))):
        state = _session_state(store) if task_id is None else _task_state(store, task_id)
        if state is not None:
            session_id = str(store.parent.parent)
            return replace(state, identity=replace(state.identity, session_id=session_id))
    raise ValueError(f"no recorded state for {task_id or 'session'} under {session_dir}")


def state_text(session_dir: str | Path, task_id: str | None = None) -> str:
    """Use the same bounded projection as the worker; full JSON remains CLI-owned."""
    return render_situation_frame(load_state(session_dir, task_id))
