"""Cambium supervisor — the canonical asyncio runtime.

Speaks the Nuntius JSON-Lines wire protocol (docs/architecture.md §5) with N
worker subprocesses under one ``asyncio.TaskGroup``: spawn ``python -m
cambium.worker`` (or a task's ``worker`` script) inside a git worktree,
correlate ``init`` -> ``ready`` -> ``run_task`` -> ``result_envelope`` ->
``exit_message`` by request IDs, with result envelopes fenced by exact
task/generation identity, and publish a changed worker branch onto
``refs/heads/main`` atomically through
``cambium.merge.MergeSequencer``. A
successful clean worker already at the resolved base is a no-op; otherwise a
successful worker must merge. There is no pre-merge gate.

Every event is persisted to ``<session_dir>/.cambium/events.db`` through the
canonical ``cambium.store.EventStore`` (readable via ``read_events``).
Event records are stored and observed as emitted; nothing is masked.

Workers additionally emit one ``usage_event`` per provider call
(implementation plan step 3); the supervisor validates the field allowlist
(``invalid_usage_event_fields``) and persists the record through the same
EventStore path, so provider usage/quota evidence is durable.

``run_plan`` drives a multi-task plan and returns a ``PlanResult``.
``cambium.store`` and ``cambium.merge`` are
hard runtime dependency contracts: import failure fails at load.

Dynamic child admission (implementation-plan step 2): a worker may propose a
child task with the ``propose_child`` wire message ({request_id,
parent_task_id, child_task_id, kind, spec}), correlated by request_id like
the other wire messages. The supervisor validates each revision against the
session task tree — ``tasktree.build_tree`` over the accumulated tasks list,
root = the single plan root. A duplicate, cyclic, multi-parent, over-depth,
or over-width revision is durably rejected with a ``child_rejected`` event
(reason + spawn nothing); a valid revision is durably recorded as
``child_admitted`` through the existing EventStore path and then
spawned as a new session task through the same ``supervise_task`` machinery,
with context limited to its own spec plus the parent's strict-key envelope
(the ``tasktree.ENVELOPE_KEYS`` key set). The child's upward envelope uses
that same strict key set and reaches only its parent. Top-level flat fan-out
is unchanged; plan tasks without an explicit ``kind`` default to the session
kind for tree validation only.

Conversation persistence (implementation-plan step 2, item 24): ``run_plan``
accepts an optional ``conversations`` flag that opens ``ConversationStore`` at
``<session_dir>/.cambium/conversations.db`` with the same session lifecycle as
the event store. Every admitted/rejected revision is also appended to the
conversation store (one row per revision, ``node_id`` = child task id, parent
task in ``meta``); a store open failure raises and a store append failure is
never silent. With conversations disabled, ``run_plan`` is byte-for-byte the
historical behavior.
"""

from __future__ import annotations

import argparse
import asyncio
import importlib.util
import json
import os
import random
import re
import shlex
import signal
import subprocess
import sys
import time
import uuid
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from typing import Any, cast

from cambium.fencing import (
    read_generation,
)

from .auth import scrub_environment
from .checkpoints import (
    MAX_ENVELOPE_ITEMS,
    SHA256_HEX_RE,
    ContextForkError,
    cap_utf8,
    load_turn_checkpoint,
    safe_task_id,
    workspace_hash,
)
from .conversations import ConversationStore
from .event_replay import (
    EventCursor as EventCursor,
)
from .event_replay import (
    read_events as read_events,
)
from .event_replay import (
    read_events_with_cursor as read_events_with_cursor,
)
from .event_replay import (
    read_status_events as read_status_events,
)
from .event_replay import (
    snapshot_event_positions as snapshot_event_positions,
)
from .oauth import (
    OAuthStore,
)
from .results import EXIT_CODES, write_result
from .routing import (
    DebtStore,
    LaneState,
)
from .store import CRITICAL_KINDS, EventStore, StoreError
from .supervisor_children import (
    ChildAdmissionHost,
    admit_generation_children,
    apply_spread,
    await_assignment,
    await_reacquire_lane,
    await_suspend_children,
    cancel_running_children,
    capture_child_result,
    child_results_for_resume,
    complete_child,
    emit_provider_infeasible,
    reject_child_proposals,
    strict_envelope,
)
from .supervisor_generation import (
    DEFAULT_MAX_RESTARTS,
    WORKER_EXIT_WAIT_S,
    GenerationHost,
    GenerationIO,
    GenerationOutcome,
    GenerationState,
    PooledWorker,
    ResponseHost,
    WorkerHandle,
    admit_generation,
    build_generation_init_message,
    drive_generation,
    handle_checkpoint_message,
    handle_response_chunk_message,
    handle_result_message,
    handle_tool_lifecycle_message,
    handle_tool_or_pong_message,
    serialize_worker_debt,
    write_json,
)
from .supervisor_merge import (
    MergeHost,
    accept_parent_suspension_snapshot,
    assert_parent_join_invariant,
    merge_task,
    prepare_resolver_worktree,
    reconcile,
    resolve_merge_conflict,
)
from .supervisor_plan import (
    MAX_SALVAGE_BYTES as MAX_SALVAGE_BYTES,
)
from .supervisor_plan import (
    DuplicateTaskIDError as DuplicateTaskIDError,
)
from .supervisor_plan import (
    InvalidBaseCommitError,
    NoCredentialFeasibleProvidersError,
    PlanResult,
    SessionAdmission,
    TaskResult,
    WorktreeRecoveryError,
    build_child_spec,
    build_session_result,
    plan_tasks,
    preassign_lanes,
    reject_duplicate_task_ids,
    reject_duplicate_task_ownership,
    release_lane,
    resolve_hierarchy,
    slice_to_plan_task,
    strict_parent_envelope,
    strip_sensitive_env,
    validate_plan_task,
    validate_provider_environment,
    validate_task_repositories,
    worker_environment,
    write_plan,
)
from .supervisor_plan import (
    SessionAlreadyRunningError as SessionAlreadyRunningError,
)
from .supervisor_plan import (
    reject_reused_session as check_unused_session,
)
from .supervisor_wire import (
    DEFAULT_MAX_TOKENS as DEFAULT_MAX_TOKENS,
)
from .supervisor_wire import (
    DEFAULT_MAX_TURNS,
    DEFAULT_WALL_BUDGET_S,
    MAX_RESPONSE_DURABLE_SESSION_BYTES,
    MAX_RESPONSE_SESSION_BYTES,
    batch_rejection_feedback,
    cfg_float,
    envelope_text,
    make_sequenced_request_id,
    prepare_child_budget,
    proposal_parent_budget,
    success_invariant_violation,
    tool_lifecycle_recovery_reason,
)
from .supervisor_wire import (
    reconstruct_response as reconstruct_response,
)
from .supervisor_worktree import (
    WorktreeHost,
    ensure_worktree,
    git_sync,
    kill_worker,
    kill_worktree_process_groups,
    prune_worktree,
    reclaim_orphaned_worktrees,
    recover_worktree,
    resync_primary_worktree,
    reuse_worktree,
    salvage_worktree,
    snapshot_primary_worktree,
    status_line_is_fence,
    verify_worktree_identity,
    worktree_history_guard,
)
from .tasktree import (
    TaskKind,
    TaskTree,
    ready_tasks,
)
from .worker_config import (
    MAX_ENVELOPE_FIELD_CHARS,
    WALL_STOP_GRACE_S,
    AgentConfig,
)

EventSink = Callable[[dict[str, Any]], None | Awaitable[None]]

_prepare_child_budget = prepare_child_budget
_proposal_parent_budget = proposal_parent_budget
_child_spec = build_child_spec
_build_session_result = build_session_result
_worker_environment = worker_environment
reject_reused_session = check_unused_session
_kill_worker = kill_worker
_kill_worktree_process_groups = kill_worktree_process_groups

# Session-tree kind for plan tasks that do not declare one. ``build_tree``
# requires a kind per node; flat run_plan specs are code-editing tasks, so
# FEATURE is the schema default. The proposal's own ``kind`` is always used
# for admitted children.
_DEFAULT_SESSION_KIND = TaskKind.FEATURE.value


def _wall_timeout_detail(wall_budget: float, wall_deadline: float, restarts: int) -> str:
    elapsed = max(0.0, time.monotonic() - (wall_deadline - wall_budget))
    return f"timeout: wall (elapsed={elapsed:g}s > budget={wall_budget:g}s, restarts={restarts})"


async def _write_json(
    proc: asyncio.subprocess.Process,
    msg: dict[str, Any],
    *,
    deadline: float | None = None,
) -> bool:
    return await write_json(proc, msg, deadline=deadline, kill_worker=_kill_worker)


# =====================================================================
# Multi-worker supervisor runtime
# (docs/architecture/architecture.md §5.3, §7.1-§7.8)
#
# Drives N worker subprocesses concurrently under an asyncio.TaskGroup.
# Each worker runs in its own process group (start_new_session) inside a
# git worktree; liveness is the four-layer model (process exit, exit
# message, heartbeat watchdog, EOF-as-advisory); restarts use full-jitter
# backoff with a per-task cap; worktrees are hard-reset before every
# respawn; a clean worker whose branch differs from its resolved base and whose
# envelope reports "succeeded" is merged atomically onto refs/heads/main (no
# pre-merge gate).
#
# cambium.store and cambium.merge are runtime dependency contracts.
# =====================================================================

DEFAULT_READY_TIMEOUT_S = 10.0
DEFAULT_HEARTBEAT_INTERVAL_S = 15.0
DEFAULT_HEARTBEAT_TIMEOUT_S = 90.0
RESTART_BASE_DELAY_S = 1.0
RESTART_MAX_DELAY_S = 30.0
TERM_GRACE_S = 5.0
_CRITICAL_EVENT_KINDS = CRITICAL_KINDS | {"worktree_salvaged"}


class _Runtime:
    """Multi-worker supervisor. One instance per run_plan session.

    All WorkerHandle mutation happens on the event loop from the supervise
    tasks; disk I/O (event store writes, git calls) escapes via asyncio.to_thread.
    """

    def __init__(
        self,
        session_dir: Path,
        store: Any,
        on_event: EventSink | None = None,
        *,
        provider_environment: Mapping[str, str] | None = None,
        max_concurrent_tasks: int | None = 0,
        debt_store: DebtStore | None = None,
        oauth_store: OAuthStore | None = None,
        conversations: Any = None,
        warm_pool_size: int = 0,
        context_reuse: bool = True,
        resolver_child_enabled: bool = False,
        resolver_max_attempts: int = 1,
        orphan_owner_pid: int | None = None,
    ) -> None:
        self._session_dir = Path(session_dir)
        self._store = store
        self._on_event = on_event
        self._provider_environment = (
            None if provider_environment is None else dict(provider_environment)
        )
        self._debt_store = debt_store
        self._oauth_store = oauth_store
        self._event_append_lock = asyncio.Lock()
        # max_concurrent_tasks=0 (and None for direct callers) disables the
        # cap; a positive value creates the admission semaphore.
        self._admission_semaphore = (
            None if not max_concurrent_tasks else asyncio.Semaphore(max_concurrent_tasks)
        )
        self._handles: dict[str, WorkerHandle] = {}
        self._results: dict[str, TaskResult] = {}
        self._task_envelopes: dict[str, dict[str, Any]] = {}
        self._salvage_refs: dict[str, str] = {}
        self._salvaged_generations: set[tuple[str, int]] = set()
        self._worktree_lock = asyncio.Lock()
        self._merge_lock = asyncio.Lock()
        self._rid = 0
        self._last_envelope: dict[str, Any] | None = None
        self._primary_worktree_states: dict[str, dict[str, Any]] = {}
        # Dynamic child admission state (implementation-plan step 2).
        self._session_tasks: list[dict[str, Any]] = []
        # Each proposal is tagged with the generation that emitted it. A
        # proposal must never cross a restart boundary, and rejected terminal
        # envelopes must explicitly reject rather than silently dropping it.
        self._pending_children: dict[str, list[tuple[int, dict[str, Any]]]] = {}
        self._child_envelopes: dict[str, list[dict[str, Any]]] = {}
        self._task_group: asyncio.TaskGroup | None = None
        # Per-provider concurrency lanes (H1): in-flight admission counts and
        # rpm-derived caps; incremented at admission, released in
        # ``supervise_task``'s finally on every exit path.
        self._lanes: dict[str, LaneState] = {}
        self._lane_changed = asyncio.Event()
        # Eval-3 ADOPT warm pool: idle reuse-ready worker processes. The pool
        # is bounded by ``_warm_pool_size`` (0 disables) and never survives
        # this runtime (shutdown kills every pooled process).
        self._warm_pool_size = warm_pool_size
        self._pool: list[PooledWorker] = []
        self._conversations = conversations
        self._orphan_owner_pid = orphan_owner_pid
        # Cache-first context reuse (step 2): session-level flag; per-parent
        # epoch checkpoints keyed by task id, the admitted child ids per
        # parent in admission order, and the strict child-result envelope per
        # child task, captured at the child's terminal result envelope.
        self._context_reuse = context_reuse
        if type(resolver_child_enabled) is not bool:
            raise ValueError("resolver_child_enabled must be a boolean")
        if type(resolver_max_attempts) is not int or resolver_max_attempts < 0:
            raise ValueError("resolver_max_attempts must be a non-negative int")
        # Conflict resolution is deliberately opt-in.  The attempt budget is
        # session-scoped, with an optional per-task override validated at
        # admission; a fresh resolver worktree is created for every attempt.
        self._resolver_child_enabled = resolver_child_enabled
        self._resolver_max_attempts = resolver_max_attempts
        self._task_epochs: dict[str, dict[str, Any]] = {}
        # Completion futures are registered before dynamic child tasks are
        # created.  A suspended parent waits on these futures, not on a
        # post-spawn task lookup, so a child cannot finish between admission
        # and registration.
        self._child_tasks: dict[str, list[asyncio.Future[dict[str, Any]]]] = {}
        self._child_runners: dict[str, asyncio.Task[None]] = {}
        self._child_completion: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._child_parent: dict[str, str] = {}
        self._admitted_children: dict[str, list[str]] = {}
        self._child_result_by_task: dict[str, dict[str, Any]] = {}
        self._child_result_meta: dict[str, tuple[str | None, int | None]] = {}
        self._child_result_by_generation: dict[
            str, dict[int, tuple[dict[str, Any], tuple[str | None, int | None]]]
        ] = {}
        # Accepted child publication heads, keyed by the suspended parent.
        # These are consumed by the join barrier immediately before a parent
        # resume; retaining only the latest head makes repeated child joins
        # deterministic while avoiding a stale check on a later epoch.
        self._accepted_integration_heads: dict[str, str] = {}
        # Conflict envelopes are retained until _supervise has had a chance to
        # route an opt-in resolver child.  The merge API still returns None on
        # conflict for compatibility with direct callers.
        self._merge_conflicts: dict[str, dict[str, Any]] = {}
        self._resolver_failures: dict[str, str] = {}
        self._cancelled_tasks: set[str] = set()
        # A task's normal finally block owns its first cleanup attempt.  The
        # shutdown pass only retries cancellation cleanup for admitted child
        # coroutines that never reached that block; otherwise ordinary deferred
        # cleanup would be reported twice.
        self._cleanup_attempted: set[str] = set()
        self._child_result_emitted: set[str] = set()
        # Aggregate accepted response bytes across this session. This is a
        # resource/backpressure guard only; one answer may still use the full
        # provider ingress cap in a single generation.
        self._response_session_bytes = 0
        self._response_session_durable_bytes = 0

    @property
    def last_envelope(self) -> dict[str, Any] | None:
        """The terminal correlated worker envelope.

        Retained from ``GenerationOutcome.envelope`` until after shutdown so the
        session result can reuse its commits/files/diff/summary
        while the supervisor verdict stays authoritative.
        """
        return self._last_envelope

    @property
    def task_envelopes(self) -> Mapping[str, dict[str, Any]]:
        return self._task_envelopes

    @property
    def primary_worktree_states(self) -> Mapping[str, dict[str, Any]]:
        return self._primary_worktree_states

    # -- event path ---------------------------------------------------------

    def _next_rid(self) -> str:
        self._rid += 1
        return make_sequenced_request_id(self._rid)

    async def emit(
        self,
        kind: str,
        *,
        task_id: str | None = None,
        generation: int | None = None,
        request_id: str | None = None,
        _observer_failure_is_fatal: bool | None = None,
        _deferred_observers: list[tuple[dict[str, Any], bool]] | None = None,
        **payload: Any,
    ) -> None:
        record: dict[str, Any] = {
            "kind": kind,
            "task_id": task_id,
            "worker_id": f"{task_id}:{generation}" if generation is not None else task_id,
            "generation": generation,
            "request_id": request_id,
            "ts": time.time(),
            "monotonic_ms": time.monotonic_ns() // 1_000_000,
            "payload": dict(payload),
        }
        durable_record = self._copy_event(record)
        if self._store is not None:
            try:
                async with self._event_append_lock:
                    await asyncio.to_thread(self._store.append, durable_record)
            except (OSError, RuntimeError, StoreError, TypeError, ValueError) as exc:
                if kind in _CRITICAL_EVENT_KINDS:
                    raise
                print(f"cambium: event store error: {exc}", file=sys.stderr)
        if self._on_event is None:
            return
        observer_failure_is_fatal = (
            _observer_failure_is_fatal
            if _observer_failure_is_fatal is not None
            else kind not in _CRITICAL_EVENT_KINDS
        )
        observer_record = self._copy_event(record)
        if _deferred_observers is not None:
            _deferred_observers.append((observer_record, observer_failure_is_fatal))
            return
        await self._notify_observer(observer_record, observer_failure_is_fatal)

    @staticmethod
    def _copy_event(record: dict[str, Any]) -> dict[str, Any]:
        copied = dict(record)
        payload = record.get("payload")
        if isinstance(payload, dict):
            copied["payload"] = dict(payload)
        return copied

    async def _notify_observer(
        self, record: dict[str, Any], observer_failure_is_fatal: bool
    ) -> None:
        if self._on_event is None:
            return
        try:
            result = self._on_event(record)
            if asyncio.iscoroutine(result):
                await result
        except asyncio.CancelledError:
            task = asyncio.current_task()
            if task is not None and task.cancelling():
                raise
            if observer_failure_is_fatal:
                raise
        except BaseException:
            if observer_failure_is_fatal:
                raise

    async def _notify_deferred_observers(self, deferred: list[tuple[dict[str, Any], bool]]) -> None:
        for record, observer_failure_is_fatal in deferred:
            await self._notify_observer(record, observer_failure_is_fatal)

    def _worktree_host(self) -> WorktreeHost:
        return WorktreeHost(
            session_dir=self._session_dir,
            store=self._store,
            handles=self._handles,
            results=self._results,
            salvage_refs=self._salvage_refs,
            salvaged_generations=self._salvaged_generations,
            primary_worktree_states=self._primary_worktree_states,
            session_tasks=self._session_tasks,
            pool=self._pool,
            worktree_lock=self._worktree_lock,
            worker_exit_wait_s=WORKER_EXIT_WAIT_S,
            emit=self.emit,
            notify_deferred_observers=self._notify_deferred_observers,
            retain_salvage_ref=self._retain_salvage_ref,
            git=self._git,
            git_stdout=self._git_stdout,
            kill_worker_fn=_kill_worker,
            kill_process_groups_fn=_kill_worktree_process_groups,
        )

    def _child_host(self) -> ChildAdmissionHost:
        return ChildAdmissionHost(
            session_dir=self._session_dir,
            store=self._store,
            conversations=self._conversations,
            debt_store=self._debt_store,
            oauth_store=self._oauth_store,
            provider_environment=self._provider_environment,
            context_reuse=self._context_reuse,
            session_tasks=self._session_tasks,
            pending_children=self._pending_children,
            child_envelopes=self._child_envelopes,
            task_epochs=self._task_epochs,
            child_tasks=self._child_tasks,
            child_runners=self._child_runners,
            child_completion=self._child_completion,
            child_parent=self._child_parent,
            admitted_children=self._admitted_children,
            child_result_by_task=self._child_result_by_task,
            child_result_meta=self._child_result_meta,
            child_result_by_generation=self._child_result_by_generation,
            child_result_emitted=self._child_result_emitted,
            results=self._results,
            lanes=self._lanes,
            lane_changed=self._lane_changed,
            task_group=self._task_group,
            next_rid=self._next_rid,
            emit=self.emit,
            supervise_task=self.supervise_task,
        )

    def _merge_host(self) -> MergeHost:
        return MergeHost(
            session_dir=self._session_dir,
            store=self._store,
            results=self._results,
            handles=self._handles,
            session_tasks=self._session_tasks,
            task_envelopes=self._task_envelopes,
            accepted_integration_heads=self._accepted_integration_heads,
            merge_conflicts=self._merge_conflicts,
            resolver_failures=self._resolver_failures,
            cleanup_attempted=self._cleanup_attempted,
            merge_lock=self._merge_lock,
            resolver_child_enabled=self._resolver_child_enabled,
            resolver_max_attempts=self._resolver_max_attempts,
            task_group=self._task_group,
            worktree_host=self._worktree_host(),
            emit=self.emit,
            notify_deferred_observers=self._notify_deferred_observers,
            record_accepted_envelope=self._record_accepted_envelope,
            git=self._git,
            git_stdout=self._git_stdout,
            worker_success_integrity=self._worker_success_integrity,
            worktree_history_guard=self._worktree_history_guard,
            snapshot_primary_worktree=self._snapshot_primary_worktree,
            resync_primary_worktree=self._resync_primary_worktree,
            prune_worktree=self._prune_worktree,
            supervise_task=self.supervise_task,
        )

    def _record_accepted_envelope(self, task_id: str, envelope: dict[str, Any]) -> None:
        self._last_envelope = envelope
        self._task_envelopes[task_id] = envelope

    async def reclaim_orphaned_worktrees(self, specs: list[dict[str, Any]]) -> None:
        """Reclaim worktrees left by a supervisor that died without cleanup."""
        owner_pid = self._orphan_owner_pid
        self._orphan_owner_pid = None
        await reclaim_orphaned_worktrees(self._worktree_host(), specs, owner_pid)

    async def start(self) -> None:
        return

    async def _terminate_live_workers(self) -> None:
        alive = [
            h.proc
            for h in self._handles.values()
            if h.proc is not None and h.proc.returncode is None
        ]
        # Eval-3 ADOPT pool hygiene: idle pooled workers are killed with the
        # session; a pooled process that already died is dropped silently.
        alive += [entry.proc for entry in self._pool if entry.proc.returncode is None]
        self._pool.clear()
        unique_alive = list({id(proc): proc for proc in alive}.values())
        for proc in unique_alive:
            try:
                os.killpg(proc.pid, signal.SIGTERM)
            except (ProcessLookupError, PermissionError, OSError):
                pass
        if not unique_alive:
            return
        try:
            await asyncio.wait_for(
                asyncio.gather(*(proc.wait() for proc in unique_alive), return_exceptions=True),
                TERM_GRACE_S,
            )
        except TimeoutError:
            for proc in unique_alive:
                if proc.returncode is not None:
                    continue
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except (ProcessLookupError, PermissionError, OSError):
                    pass
                try:
                    proc.kill()
                except ProcessLookupError:
                    pass
            await asyncio.gather(*(proc.wait() for proc in unique_alive), return_exceptions=True)

    async def _finalize_shutdown_tasks(self, session_status: str) -> None:
        # A task can be cancelled before its coroutine gets a chance to enter
        # supervise_task (especially a dynamically admitted child). Account for
        # every admitted spec before publishing the session terminal event.
        task_specs = {
            spec["task_id"]: spec
            for entry in self._session_tasks
            if isinstance((spec := entry.get("spec")), dict)
        }
        for task_id in task_specs:
            if task_id in self._results:
                continue
            status = "cancelled" if session_status == "cancelled" else "failed"
            if status == "cancelled":
                self._cancelled_tasks.add(task_id)
            self._results[task_id] = TaskResult(
                task_id=task_id,
                status=status,
                exit_code=1,
                reason="cancelled" if status == "cancelled" else "supervision ended",
            )

        # Cleanup is normally attempted by each task's finally block.  Only
        # retry cancellation cleanup for an admitted task whose coroutine never
        # reached that block; re-running ordinary terminal cleanup would emit a
        # second deferred record for retained evidence trees.
        for spec in task_specs.values():
            task_id = spec["task_id"]
            result = self._results.get(task_id)
            is_cancelled = task_id in self._cancelled_tasks or (
                result is not None and result.status == "cancelled"
            )
            if not is_cancelled or task_id in self._cleanup_attempted:
                continue
            try:
                await self._prune_worktree(spec, force=True)
                self._cleanup_attempted.add(task_id)
            except (OSError, RuntimeError, TypeError, ValueError):
                pass

    async def shutdown(self, session_status: str = "ended") -> None:
        """Steps 2-8 of the custos shutdown sequence (design §4)."""
        await self._terminate_live_workers()
        await self._finalize_shutdown_tasks(session_status)
        try:
            await self.emit(
                "session_ended",
                task_id=None,
                session_status=session_status,
                results={tid: r.status for tid, r in self._results.items()},
            )
        except BaseException:
            pass
        await asyncio.to_thread(self._store.close)
        if self._conversations is not None:
            await asyncio.to_thread(self._conversations.close)

    def plan_result(self) -> PlanResult:
        results: list[TaskResult] = []
        planned = {spec["task_id"] for spec in self._session_tasks}
        for task_id, result in self._results.items():
            salvage_ref = self._salvage_refs.get(task_id)
            if salvage_ref is not None and result.salvage_ref != salvage_ref:
                result = replace(result, salvage_ref=salvage_ref)
            if salvage_ref is not None:
                root = self._session_dir.resolve()
                relative = Path(salvage_ref)
                preview = root / relative
                metadata_path = preview.parent / "salvage.json"
                if (
                    not relative.is_absolute()
                    and ".." not in relative.parts
                    and preview.resolve().is_relative_to(root)
                    and not preview.is_symlink()
                ):
                    try:
                        diff = preview.read_text(encoding="utf-8", errors="replace")
                        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
                    except (OSError, ValueError, UnicodeDecodeError):
                        diff = ""
                        metadata = {}
                    if isinstance(metadata, dict):
                        files_changed = metadata.get("files_changed", ())
                        if not isinstance(files_changed, list) or not all(
                            isinstance(path, str) for path in files_changed
                        ):
                            files_changed = ()
                        result = replace(
                            result,
                            unified_diff=diff,
                            diff_truncated=metadata.get("truncated") is True,
                            files_changed=tuple(files_changed),
                        )
            envelope = self._task_envelopes.get(task_id)
            metadata = envelope.get("provider_metadata") if isinstance(envelope, dict) else None
            if isinstance(metadata, dict):
                provider = metadata.get("provider")
                fell_back_from = metadata.get("fell_back_from")
                if isinstance(provider, str) or isinstance(fell_back_from, str):
                    result = replace(
                        result,
                        provider=provider if isinstance(provider, str) else result.provider,
                        fell_back_from=(
                            fell_back_from
                            if isinstance(fell_back_from, str)
                            else result.fell_back_from
                        ),
                    )
            results.append(replace(result, is_dynamic_child=task_id not in planned))
        return PlanResult(results=tuple(results))

    # -- git plumbing (off the loop) -----------------------------------------

    def _git_sync(
        self, path: Path, args: tuple[str, ...], check: bool
    ) -> subprocess.CompletedProcess[str]:
        return git_sync(path, args, check)

    async def _git(
        self, path: Path, *args: str, check: bool = True
    ) -> subprocess.CompletedProcess[str]:
        return await asyncio.to_thread(self._git_sync, path, args, check)

    async def _git_stdout(self, path: Path, *args: str, check: bool = True) -> str | None:
        result = await self._git(path, *args, check=check)
        return result.stdout.strip() or None

    async def _verify_worktree_identity(self, spec: Mapping[str, Any]) -> None:
        await verify_worktree_identity(self._worktree_host(), spec)

    async def _worktree_history_guard(
        self,
        repo: Path,
        worktree: Path,
        branch: str,
        base_commit: str,
        *,
        allow_missing_branch: bool = False,
        base_is_published: bool = True,
    ) -> str | None:
        return await worktree_history_guard(
            self._worktree_host(),
            repo,
            worktree,
            branch,
            base_commit,
            allow_missing_branch=allow_missing_branch,
            base_is_published=base_is_published,
        )

    async def _snapshot_primary_worktree(self, repo: Path) -> dict[str, Any] | None:
        return await snapshot_primary_worktree(self._worktree_host(), repo)

    async def _resync_primary_worktree(
        self,
        repo: Path,
        old_ref: str,
        new_ref: str,
        *,
        snapshot: dict[str, Any] | None,
        task_id: str,
        generation: int,
        deferred_observers: list[tuple[dict[str, Any], bool]],
    ) -> None:
        await resync_primary_worktree(
            self._worktree_host(),
            repo,
            old_ref,
            new_ref,
            snapshot=snapshot,
            task_id=task_id,
            generation=generation,
            deferred_observers=deferred_observers,
        )

    def _retain_salvage_ref(self, task_id: str, salvage_ref: str) -> None:
        self._salvage_refs[task_id] = salvage_ref
        result = self._results.get(task_id)
        if result is not None and result.salvage_ref != salvage_ref:
            self._results[task_id] = replace(result, salvage_ref=salvage_ref)
        envelope = self._task_envelopes.get(task_id)
        if envelope is None:
            envelope = {
                "task_id": task_id,
                "status": result.status if result is not None else "failed",
            }
            self._task_envelopes[task_id] = envelope
            if self._last_envelope is None:
                self._last_envelope = envelope
        envelope["salvage_ref"] = salvage_ref

    async def _salvage_worktree(
        self,
        spec: dict[str, Any],
        *,
        generation: int | None = None,
        deferred_observers: list[tuple[dict[str, Any], bool]] | None = None,
        include_empty: bool = False,
    ) -> str | None:
        return await salvage_worktree(
            self._worktree_host(),
            spec,
            generation=generation,
            deferred_observers=deferred_observers,
            include_empty=include_empty,
        )

    def _latest_turn_checkpoint(self, spec: Mapping[str, Any]) -> tuple[str, dict[str, Any]] | None:
        """Return the newest usable ordinary turn checkpoint for a task."""
        task_id = spec.get("task_id")
        if not isinstance(task_id, str) or not task_id:
            return None
        directory = (
            self._session_dir.resolve() / ".cambium" / "checkpoints" / safe_task_id(task_id)
        )
        try:
            candidates = sorted(
                (path for path in directory.iterdir() if path.is_file() and not path.is_symlink()),
                key=lambda path: int(path.stem.removeprefix("turn-"))
                if re.fullmatch(r"turn-[0-9]+", path.stem)
                else -1,
                reverse=True,
            )
        except (FileNotFoundError, OSError, ValueError):
            return None
        for path in candidates:
            match = re.fullmatch(r"turn-(?P<turn>[0-9]+)\.json", path.name)
            if match is None:
                continue
            try:
                payload = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, ValueError, UnicodeDecodeError):
                continue
            if not isinstance(payload, dict):
                continue
            turn = payload.get("turn")
            workspace_hash = payload.get("workspace_hash")
            if (
                payload.get("task_id") != task_id
                or isinstance(turn, bool)
                or not isinstance(turn, int)
                or turn != int(match.group("turn"))
                or not isinstance(workspace_hash, str)
                or SHA256_HEX_RE.fullmatch(workspace_hash) is None
            ):
                continue
            ref = Path(safe_task_id(task_id)) / path.name
            return ref.as_posix(), payload
        return None

    @staticmethod
    def _checkpoint_is_exhausted_window(
        checkpoint: Mapping[str, Any], window: Any = None
    ) -> bool:
        turn = checkpoint.get("turn")
        budget_window = checkpoint.get("budget_window")
        if (
            type(turn) is not int
            or not isinstance(budget_window, Mapping)
            or type(budget_window.get("turn_limit")) is not int
            or budget_window["turn_limit"] <= 0
            or turn != budget_window["turn_limit"]
            or checkpoint.get("suspension_reason")
            not in (None, "compaction", "turn_limit")
        ):
            return False
        if window is None:
            return True
        return (
            isinstance(window, Mapping)
            and budget_window.get("id") == window.get("id")
            and budget_window.get("turn_limit") == window.get("turn_limit")
        )

    def _validated_suspended_checkpoint(
        self,
        spec: Mapping[str, Any],
        checkpoint_ref: str,
        generation: int,
        reason: str,
    ) -> dict[str, Any] | None:
        """Validate the worker's complete durable pause checkpoint before replay."""
        checkpoint = self._latest_turn_checkpoint(spec)
        task_id = spec.get("task_id")
        stale_exhausted = (
            checkpoint is not None
            and type(checkpoint[1].get("generation")) is int
            and checkpoint[1]["generation"] < generation
            and self._checkpoint_is_exhausted_window(
                checkpoint[1], spec.get("_budget_window")
            )
        )
        if (
            checkpoint is None
            or not isinstance(task_id, str)
            or checkpoint[0] != checkpoint_ref
            or checkpoint[1].get("task_id") != task_id
            or checkpoint[1].get("task") != spec.get("task")
            or (
                checkpoint[1].get("generation") != generation
                and not stale_exhausted
            )
            or (
                checkpoint[1].get("suspension_reason") != reason
                and not (stale_exhausted and reason == "turn_limit")
            )
        ):
            return None
        try:
            load_turn_checkpoint(
                AgentConfig(
                    task_id=task_id,
                    generation=1,
                    task=str(spec.get("task", "")),
                    worktree=Path(spec["worktree_path"]),
                    base_commit=None,
                    fanout_config=None,
                    max_turns=0,
                    max_tokens=0,
                    shell_permission=True,
                    network_permission=False,
                    heartbeat_interval_s=1.0,
                    max_wall_s=1.0,
                    checkpoint_root=(
                        self._session_dir.resolve() / ".cambium" / "checkpoints"
                    ),
                ),
                checkpoint_ref,
            )
        except (ContextForkError, OSError, ValueError):
            return None
        return checkpoint[1]

    async def reject_ambiguous_tool_recovery(self, specs: Sequence[Mapping[str, Any]]) -> None:
        """Block persisted tasks whose effectful tool result lacks a checkpoint."""
        events = await asyncio.to_thread(self._store.events_after, 0)
        for spec in specs:
            task_id = spec.get("task_id")
            if not isinstance(task_id, str) or task_id in self._results:
                continue
            reason = tool_lifecycle_recovery_reason(events, task_id)
            if reason is None:
                continue
            await self.emit("worker_failed", task_id=task_id, reason=reason)
            self._results[task_id] = TaskResult(
                task_id=task_id,
                status="failed",
                exit_code=1,
                reason=reason,
            )

    async def _checkpoint_resume_payload(
        self,
        spec: dict[str, Any],
        *,
        expected_checkpoint_ref: str | None = None,
        expected_generation: int | None = None,
        suspension_reason: str | None = None,
    ) -> dict[str, Any] | None:
        """Build a resume envelope only when the worktree matches its checkpoint."""
        worktree = Path(spec["worktree_path"]).resolve()
        current_branch = await self._git_stdout(
            worktree, "symbolic-ref", "--short", "HEAD", check=False
        )
        expected_branch = spec.get("branch")
        if not isinstance(expected_branch, str) or not expected_branch:
            return None
        if current_branch != expected_branch:
            return None
        current_hash = await asyncio.to_thread(workspace_hash, worktree)
        checkpoint = self._latest_turn_checkpoint(spec)
        if current_hash is None or checkpoint is None:
            return None
        checkpoint_ref, payload = checkpoint
        if expected_checkpoint_ref is not None and checkpoint_ref != expected_checkpoint_ref:
            return None
        if expected_generation is not None and (
            payload.get("generation") != expected_generation
            or await asyncio.to_thread(read_generation, worktree) != expected_generation
        ):
            return None
        if suspension_reason is not None and payload.get("suspension_reason") != suspension_reason:
            return None
        if payload.get("task") != spec.get("task"):
            return None
        if payload.get("workspace_hash") != current_hash:
            return None
        turn = payload["turn"]
        return {
            "checkpoint_ref": checkpoint_ref,
            "epoch": turn,
            "child_ids": [],
            "child_usage": [],
            "child_results": [],
            "child_results_truncated": False,
            "workspace_changed": False,
            "rejection_feedback": None,
        }

    async def _reuse_worktree(self, spec: dict[str, Any], generation: int) -> int:
        return await reuse_worktree(self._worktree_host(), spec, generation)

    async def _ensure_worktree(self, spec: dict[str, Any]) -> int:
        return await ensure_worktree(self._worktree_host(), spec)

    async def _recover_worktree(self, spec: dict[str, Any], generation: int | None = None) -> int:
        return await recover_worktree(self._worktree_host(), spec, generation)

    async def _prune_worktree(self, spec: dict[str, Any], *, force: bool = False) -> None:
        await prune_worktree(self._worktree_host(), spec, force=force)

    # -- spawn environment ---------------------------------------------------

    def _worker_command(self, spec: dict[str, Any]) -> list[str]:
        worker = spec.get("worker")
        if worker is None or worker == "cambium.worker":
            if importlib.util.find_spec("cambium.worker") is None:
                raise ValueError(
                    f"task {spec.get('task_id')!r} has no 'worker' and the "
                    "cambium.worker module is not installed; add 'worker' (a script "
                    "path or the literal 'cambium.worker') to the plan task"
                )
            return [sys.executable, "-P", "-u", "-m", "cambium.worker"]
        return [sys.executable, "-P", "-u", str(worker)]

    def _worker_env(self: _Runtime | None, spec: dict[str, Any], generation: int) -> dict[str, str]:
        session_dir = self._session_dir if self is not None else None
        provider_environment = self._provider_environment if self is not None else None
        oauth_store = self._oauth_store if self is not None else None
        return worker_environment(
            spec,
            generation,
            session_dir=session_dir,
            provider_environment=provider_environment,
            oauth_store=oauth_store,
        )

    def _run_payload(
        self, spec: dict[str, Any], wall_budget: float, generation: int
    ) -> dict[str, Any]:
        repo = Path(spec["repo"])
        payload = {
            "task_id": spec["task_id"],
            "task": spec.get("task", ""),
            "repo": str(repo),
            "scratch_repo": str(repo),
            "worktree_path": str(Path(spec["worktree_path"]).resolve()),
            "branch": spec["branch"],
            "base_commit": spec["base_commit"],
            "generation": generation,
            "max_turns": int(spec.get("max_turns", DEFAULT_MAX_TURNS)),
            "max_tokens": int(spec.get("max_tokens", DEFAULT_MAX_TOKENS)),
            "max_wall_s": wall_budget,
        }
        for name in (
            "max_transcript_chars",
            "rolling_compact",
            "rolling_compact_threshold_high",
            "cast_policy",
        ):
            if name in spec:
                payload[name] = spec[name]
        if isinstance(spec.get("requirements"), dict) and spec["requirements"]:
            payload["requirements"] = dict(spec["requirements"])
        if spec.get("requires_commit") is not None:
            payload["requires_commit"] = bool(spec["requires_commit"])
        if spec.get("fanout_config") is None:
            write_marker = spec.get("write_marker", True)
            if not isinstance(write_marker, bool):
                raise ValueError(f"task {spec['task_id']} write_marker must be a boolean")
            payload.update(
                target_file=spec.get("target_file"),
                marker=spec.get("marker"),
                write_marker=write_marker,
            )
        # Dynamic child admission: the child's context is its own spec plus
        # the parent's envelope; a child may itself declare proposals.
        if spec.get("parent_envelope") is not None:
            payload["parent_envelope"] = spec["parent_envelope"]
        if spec.get("proposed_children") is not None:
            payload["proposed_children"] = spec["proposed_children"]
        # Cache-first resume: the payload carries the bounded resume dict so a
        # restarted (or resumed) parent re-seeds its transcript from the epoch.
        if spec.get("resume") is not None:
            payload["resume"] = spec["resume"]
        if isinstance(spec.get("summary_trunk_ref"), str):
            payload["summary_trunk_ref"] = spec["summary_trunk_ref"]
        required_context_mode = spec.get("_required_context_mode")
        if required_context_mode is not None:
            payload["required_context_mode"] = required_context_mode
        if spec.get("_resolver_child"):
            # Resolver context is explicit and bounded.  Do not rely on the
            # worker inferring the conflict from a dirty index: the dedicated
            # child receives the two parent intents and the evidence that led
            # to its admission, while the staged worktree grants it the only
            # write authority it needs.
            resolver = {
                "conflicted_files": list(spec.get("conflicted_files", ()))[:MAX_ENVELOPE_ITEMS],
                "diff_evidence": cap_utf8(
                    spec.get("diff_evidence", "")
                    if isinstance(spec.get("diff_evidence", ""), str)
                    else "",
                    MAX_ENVELOPE_FIELD_CHARS,
                ),
                "diff_truncated": bool(spec.get("diff_truncated", False)),
                "parent_intent_summaries": dict(
                    spec.get("parent_intent_summaries", {})
                    if isinstance(spec.get("parent_intent_summaries"), dict)
                    else {}
                ),
                "source_branch": spec.get("_resolver_source_branch"),
                "integration_head": spec.get("resolver_integration_head"),
                "attempt": spec.get("resolver_attempt"),
                "max_attempts": spec.get("resolver_max_attempts"),
            }
            payload["resolver"] = resolver
            # Keep the fields available to small resolver workers that do not
            # consume the nested object yet; all values have the same caps.
            payload["conflicted_files"] = resolver["conflicted_files"]
            payload["diff_evidence"] = resolver["diff_evidence"]
            payload["parent_intent_summaries"] = resolver["parent_intent_summaries"]
        return payload

    # -- dynamic child admission (implementation-plan step 2) ----------------

    def set_session_tasks(self, specs: list[dict[str, Any]]) -> None:
        """Seed the accumulated session task list used for revision validation.

        Plan tasks are the session roots (``depends_on`` empty). The list
        grows with every admitted child, so ``tasktree.build_tree`` over it
        reproduces the session tree (root = the single plan root). A flat
        multi-root plan has no single session tree: proposals are then
        rejected with the build_tree root-count reason.
        """
        self._session_tasks = [
            {
                "task_id": spec["task_id"],
                "kind": spec.get("kind") or _DEFAULT_SESSION_KIND,
                "depends_on": list(spec.get("depends_on") or []),
                "spec": spec,
            }
            for spec in specs
        ]

    def _child_results_for_resume(
        self,
        parent_task_id: str,
        child_ids: list[str],
        *,
        checkpoint_ref: Any,
        epoch: Any,
        rejection_feedback: str | None = None,
    ) -> dict[str, Any]:
        """One bounded resume payload: every admitted child's strict envelope."""
        return child_results_for_resume(
            self._child_host(),
            parent_task_id,
            child_ids,
            checkpoint_ref=checkpoint_ref,
            epoch=epoch,
            rejection_feedback=rejection_feedback,
        )

    def _apply_spread(self, child_spec: dict[str, Any], parent_provider: Any) -> None:
        """Prefer another feasible provider; parent remains the fallback."""
        apply_spread(child_spec, parent_provider)

    # -- per-task supervision ------------------------------------------------

    async def supervise_task(self, spec: dict[str, Any]) -> None:
        task_id = spec["task_id"]
        cancelled = False
        try:
            if task_id in self._results:
                return
            try:
                await self._supervise(spec)
            except NoCredentialFeasibleProvidersError:
                reason = "no credential-feasible providers"
                await emit_provider_infeasible(self._child_host(), spec)
                await self.emit("worker_failed", task_id=task_id, reason=reason)
                self._results[task_id] = TaskResult(
                    task_id=task_id, status="failed", exit_code=1, reason=reason
                )
            except InvalidBaseCommitError:
                reason = "invalid_base_commit"
                await emit_provider_infeasible(self._child_host(), spec)
                await self.emit("worker_failed", task_id=task_id, reason=reason)
                self._results[task_id] = TaskResult(
                    task_id=task_id, status="failed", exit_code=1, reason=reason
                )
            except WorktreeRecoveryError:
                reason = "worktree_recovery_failed"
                await emit_provider_infeasible(self._child_host(), spec)
                await self.emit("worker_failed", task_id=task_id, reason=reason)
                self._results[task_id] = TaskResult(
                    task_id=task_id, status="failed", exit_code=1, reason=reason
                )
            except TimeoutError as exc:
                reason = str(exc).strip().replace("\n", " ")[:512] or "wall admission timed out"
                await self.emit(
                    "timeout", task_id=task_id, phase="wall", detail=reason
                )
                await self.emit("worker_failed", task_id=task_id, reason=reason)
                self._results[task_id] = TaskResult(
                    task_id=task_id,
                    status="failed",
                    exit_code=EXIT_CODES["timeout"],
                    reason=reason,
                    timeout_phase="wall",
                )
            except Exception as exc:
                # Configuration, provider-routing, worktree, and spawn errors
                # belong to this task. Never let one malformed task escape its
                # coroutine and have TaskGroup cancel unrelated siblings.
                detail = str(exc).strip().replace("\n", " ")[:512]
                reason = f"{exc.__class__.__name__}: {detail}" if detail else exc.__class__.__name__
                await emit_provider_infeasible(self._child_host(), spec)
                await self.emit("worker_failed", task_id=task_id, reason=reason, internal=True)
                self._results[task_id] = TaskResult(
                    task_id=task_id, status="failed", exit_code=1, reason=reason
                )
        except asyncio.CancelledError:
            cancelled = True
            self._cancelled_tasks.add(task_id)
            self._results.setdefault(
                task_id,
                TaskResult(
                    task_id=task_id,
                    status="cancelled",
                    exit_code=1,
                    reason="cancelled",
                ),
            )
            raise
        finally:
            try:
                # Lane release (H1): only an explicit ownership token may
                # decrement a lane.  Provider identity alone does not prove
                # ownership.
                release_lane(self._lanes, spec)
                self._lane_changed.set()
                result = self._results.get(task_id)
                if cancelled or (result is not None and result.status != "succeeded"):
                    await cancel_running_children(self._child_host(), task_id)
                self._child_runners.pop(task_id, None)
                retain_resolver_worktree = spec.get("_retain_worktree") is True
                if result is not None and not retain_resolver_worktree:
                    try:
                        await self._prune_worktree(
                            spec,
                            force=cancelled
                            or task_id in self._cancelled_tasks
                            or result.status == "cancelled",
                        )
                        self._cleanup_attempted.add(task_id)
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        # Cleanup is best effort and must not cancel sibling
                        # task supervision after a task-local failure.
                        await self.emit(
                            "worktree_cleanup_deferred",
                            task_id=task_id,
                            reason=f"cleanup_exception:{exc.__class__.__name__}",
                        )
                result = self._results.get(task_id)
                worktree = Path(spec["worktree_path"]).resolve()
                salvage_ref = self._salvage_refs.get(task_id)
                if (
                    result is not None
                    and result.status != "succeeded"
                    and result.resumable is not True
                    and worktree.is_dir()
                    and (spec.get("_retain_worktree") is True or salvage_ref is not None)
                ):
                    self._results[task_id] = replace(
                        result,
                        salvage_ref=salvage_ref or result.salvage_ref,
                        worktree_path=str(worktree),
                        resumable=False,
                    )
                # Proposals buffered but never processed are durably rejected.
                pending = self._pending_children.pop(task_id, [])
                pending_proposals = tuple(proposal for _generation, proposal in pending)
                if pending_proposals:
                    await reject_child_proposals(
                        self._child_host(),
                        task_id,
                        pending_proposals,
                        reason="ParentTerminatedWithoutResult",
                        message="parent ended without a usable result envelope",
                    )
                parent_task_id = spec.get("parent_task_id")
                child_result = self._results.get(task_id)
                if (
                    parent_task_id is not None
                    and child_result is not None
                    and child_result.status != "succeeded"
                ):
                    await self.emit(
                        "child_failed",
                        task_id=task_id,
                        parent_task_id=parent_task_id,
                        reason=child_result.reason or child_result.status,
                    )
            finally:
                # This is deliberately the last lifecycle step: parent
                # suspension can proceed only after the final result (or a
                # synthesized failure/cancellation envelope) is published.
                await complete_child(self._child_host(), spec, cancelled=cancelled)

    async def _resolve_task_base_commit(self, spec: dict[str, Any], repo: Path) -> None:
        task_id = spec["task_id"]
        if spec.get("base_commit") is None:
            base = await self._git_stdout(repo, "rev-parse", "refs/heads/main", check=False)
            if not base:
                raise ValueError(
                    f"task {task_id}: no 'base_commit' in plan and {repo} has no refs/heads/main"
                )
            spec["base_commit"] = base
        requested_base = str(spec["base_commit"])
        resolved_base = await self._git_stdout(
            repo,
            "rev-parse",
            "--verify",
            "--end-of-options",
            f"{requested_base}^{{commit}}",
            check=False,
        )
        if not resolved_base:
            raise InvalidBaseCommitError(
                f"task {task_id}: base_commit {requested_base!r} does not resolve "
                f"to a commit in {repo}"
            )
        spec["base_commit"] = resolved_base

    def _find_durable_pause_record(
        self,
        events: list[dict[str, Any]],
        spec: dict[str, Any],
        task_id: str,
    ) -> tuple[tuple[str, Mapping[str, Any]] | None, Any]:
        pause_record: tuple[str, Mapping[str, Any]] | None = None
        pause_generation: Any = None
        completed_session = False
        pause_reasons = {"compaction", "turn_limit", "token_budget", "wall_clock"}
        for event in events:
            kind = event.get("kind")
            if event.get("task_id") == task_id and kind in {"compaction_paused", "task_suspended"}:
                payload = event.get("payload")
                pause_record = (kind, payload if isinstance(payload, Mapping) else {})
                pause_generation = event.get("generation")
                completed_session = False
            elif event.get("task_id") == task_id and kind == "result":
                payload = event.get("payload")
                if (
                    isinstance(payload, Mapping)
                    and payload.get("status") == "suspended"
                    and payload.get("response_valid") is not False
                    and payload.get("suspension_reason") in pause_reasons
                    and isinstance(payload.get("checkpoint_ref"), str)
                ):
                    pause_record = ("result", payload)
                    pause_generation = event.get("generation")
                    completed_session = False
            elif (
                kind == "session_ended"
                and event.get("payload", {}).get("results", {}).get(task_id) == "succeeded"
            ):
                pause_record = None
                pause_generation = None
                completed_session = True
        if pause_record is None and not completed_session:
            checkpoint = self._latest_turn_checkpoint(spec)
            if checkpoint is not None and checkpoint[1].get("suspension_reason") in pause_reasons:
                pause = dict(checkpoint[1])
                pause["checkpoint_ref"] = checkpoint[0]
                pause_record = ("checkpoint_pause", pause)
                pause_generation = pause.get("generation")
        return pause_record, pause_generation

    def _validate_pause_coordinates(
        self,
        spec: dict[str, Any],
        worktree: Path,
        kind: str,
        pause: Mapping[str, Any],
        pause_generation: Any,
    ) -> tuple[str, str, int, int | None]:
        reason = (
            "compaction"
            if kind == "compaction_paused"
            else pause.get("suspension_reason")
            if kind in {"result", "checkpoint_pause"}
            else pause.get("reason")
        )
        allowed_reasons = {"compaction", "turn_limit", "token_budget", "wall_clock"}
        checkpoint_ref = pause.get("checkpoint_ref")
        generation_at_pause = pause.get("generation", pause_generation)
        paused_turn = pause.get("turn")
        worktree_at_pause = pause.get("worktree")
        invalid_task_suspended = kind == "task_suspended" and (
            pause.get("resumable") is not True
            or pause.get("branch") != spec.get("branch")
            or pause.get("base") != spec.get("base_commit")
            or not isinstance(worktree_at_pause, str)
            or Path(worktree_at_pause).resolve() != worktree.resolve()
        )
        if (
            not isinstance(reason, str)
            or reason not in allowed_reasons
            or not isinstance(checkpoint_ref, str)
            or not checkpoint_ref
            or type(generation_at_pause) is not int
            or generation_at_pause <= 0
            or type(pause_generation) is not int
            or pause_generation != generation_at_pause
            or (paused_turn is not None and (type(paused_turn) is not int or paused_turn < 0))
            or invalid_task_suspended
        ):
            raise WorktreeRecoveryError(
                f"durable pause coordinates are invalid; worktree retained at {worktree}"
            )
        return reason, checkpoint_ref, generation_at_pause, paused_turn

    async def _resume_from_durable_pause(
        self,
        spec: dict[str, Any],
        worktree: Path,
        pause_record: tuple[str, Mapping[str, Any]],
        pause_generation: Any,
        events: list[dict[str, Any]],
        configured_turns: int,
    ) -> int:
        kind, pause = pause_record
        spec["_retain_worktree"] = True
        if not self._context_reuse or not worktree.is_dir():
            raise WorktreeRecoveryError(
                f"durable pause requires its retained workspace and context reuse: {worktree}"
            )
        reason, checkpoint_ref, generation_at_pause, paused_turn = self._validate_pause_coordinates(
            spec, worktree, kind, pause, pause_generation
        )
        checkpoint = self._latest_turn_checkpoint(spec)
        stale_exhausted = (
            checkpoint is not None
            and type(checkpoint[1].get("generation")) is int
            and checkpoint[1]["generation"] < generation_at_pause
            and self._checkpoint_is_exhausted_window(checkpoint[1])
        )
        if (
            checkpoint is None
            or checkpoint[0] != checkpoint_ref
            or checkpoint[1].get("task") != spec.get("task")
            or (
                checkpoint[1].get("suspension_reason") != reason
                and not (stale_exhausted and reason == "turn_limit")
            )
            or (checkpoint[1].get("generation") != generation_at_pause and not stale_exhausted)
            or (paused_turn is not None and checkpoint[1].get("turn") != paused_turn)
        ):
            raise WorktreeRecoveryError(
                f"durable pause checkpoint mismatch; worktree retained at {worktree}"
            )
        validated_checkpoint = self._validated_suspended_checkpoint(
            spec, checkpoint_ref, generation_at_pause, reason
        )
        if validated_checkpoint is None:
            raise WorktreeRecoveryError(
                f"durable pause checkpoint failed validation; worktree retained at {worktree}"
            )
        await self._verify_worktree_identity(spec)
        if await asyncio.to_thread(read_generation, worktree) != generation_at_pause:
            raise WorktreeRecoveryError(
                f"durable pause generation mismatch; worktree retained at {worktree}"
            )
        resume_payload = await self._checkpoint_resume_payload(
            spec,
            expected_checkpoint_ref=checkpoint_ref,
            expected_generation=None if stale_exhausted else generation_at_pause,
            suspension_reason=None if stale_exhausted else reason,
        )
        if resume_payload is None:
            raise WorktreeRecoveryError(
                f"durable pause checkpoint/workspace mismatch; retained at {worktree}"
            )
        lifecycle_reason = tool_lifecycle_recovery_reason(events, spec["task_id"])
        if lifecycle_reason is not None:
            raise WorktreeRecoveryError(
                f"durable pause has {lifecycle_reason}; worktree retained at {worktree}"
            )
        spec["resume"] = resume_payload
        spec["_fresh_budget_window"] = True
        spec["_budget_window"] = {
            "id": uuid.uuid4().hex,
            "turn_limit": (
                configured_turns + validated_checkpoint["turn"] if configured_turns > 0 else 0
            ),
        }
        generation = await self._reuse_worktree(spec, generation_at_pause + 1)
        spec.pop("_retain_worktree", None)
        return generation

    async def _emit_task_assigned(
        self, spec: dict[str, Any], repo: Path, worktree: Path
    ) -> None:
        assigned_payload: dict[str, Any] = {
            "task_id": spec["task_id"],
            "parent_task_id": spec.get("parent_task_id"),
            "repo": str(repo),
            "worktree_path": str(worktree),
            "branch": spec["branch"],
            "base_commit": spec["base_commit"],
            "task": spec.get("task", ""),
        }
        fanout_config = spec.get("fanout_config")
        if isinstance(fanout_config, dict) and isinstance(fanout_config.get("model"), str):
            assigned_payload["model"] = fanout_config["model"]
        if isinstance(spec.get("assigned_provider"), str):
            assigned_payload["assigned_provider"] = spec["assigned_provider"]
        alternative_lane_available = spec.get("_alternative_lane_available")
        if type(alternative_lane_available) is bool:
            assigned_payload["alternative_lane_available"] = alternative_lane_available
        if isinstance(spec.get("requirements"), dict) and spec["requirements"]:
            assigned_payload["requirements"] = spec["requirements"]
        await self.emit("task_assigned", **assigned_payload)

    async def _finish_wall_timeout(
        self,
        spec: dict[str, Any],
        worktree: Path,
        *,
        generation: int,
        restarts: int,
        worker_summary: str | None,
        detail: str,
        timeout_event_emitted: bool = False,
    ) -> None:
        task_id = spec["task_id"]
        if not timeout_event_emitted:
            await self.emit(
                "timeout",
                task_id=task_id,
                generation=generation,
                phase="wall",
                detail=detail,
            )
        spec["_retain_worktree"] = True
        salvage_ref = await self._salvage_worktree(spec, generation=generation)
        self._results[task_id] = TaskResult(
            task_id=task_id,
            status="failed",
            exit_code=EXIT_CODES["timeout"],
            reason=f"wall ({detail})",
            restarts=restarts,
            summary=worker_summary,
            salvage_ref=salvage_ref,
            resumable=False,
            worktree_path=str(worktree.resolve()),
            timeout_phase="wall",
        )

    async def _validate_pause_outcome(
        self,
        spec: dict[str, Any],
        envelope: dict[str, Any],
        *,
        generation: int,
        suspension_reason: str,
    ) -> tuple[dict[str, Any] | None, str | None, int | None, str | None]:
        task_id = spec["task_id"]
        checkpoint_ref = envelope.get("checkpoint_ref")
        checkpoint = self._latest_turn_checkpoint(spec)
        stale_exhausted = (
            checkpoint is not None
            and type(checkpoint[1].get("generation")) is int
            and checkpoint[1]["generation"] < generation
            and self._checkpoint_is_exhausted_window(checkpoint[1], spec.get("_budget_window"))
        )
        envelope_turn = envelope.get("turn", envelope.get("epoch"))
        identity_ok = (
            isinstance(checkpoint_ref, str)
            and type(envelope_turn) is int
            and envelope_turn >= 0
            and checkpoint is not None
            and checkpoint[0] == checkpoint_ref
            and checkpoint[1].get("task_id") == task_id
            and checkpoint[1].get("turn") == envelope_turn
            and ("epoch" not in envelope or envelope.get("epoch") == checkpoint[1].get("turn"))
            and (checkpoint[1].get("generation") == generation or stale_exhausted)
            and (
                checkpoint[1].get("suspension_reason") == suspension_reason
                or (stale_exhausted and suspension_reason == "turn_limit")
            )
            and checkpoint[1].get("task") == spec.get("task")
        )
        checkpoint_payload = (
            self._validated_suspended_checkpoint(
                spec, cast(str, checkpoint_ref), generation, suspension_reason
            )
            if identity_ok
            else None
        )
        resume_payload = (
            await self._checkpoint_resume_payload(
                spec,
                expected_checkpoint_ref=checkpoint_ref,
                expected_generation=None if stale_exhausted else generation,
                suspension_reason=None if stale_exhausted else suspension_reason,
            )
            if checkpoint_payload is not None
            else None
        )
        lifecycle_events = await asyncio.to_thread(self._store.events_after, 0)
        lifecycle_reason = tool_lifecycle_recovery_reason(lifecycle_events, task_id)
        if checkpoint_payload is None or resume_payload is None or lifecycle_reason is not None:
            return None, None, None, lifecycle_reason or "checkpoint/workspace mismatch"
        return checkpoint_payload, cast(str, checkpoint_ref), cast(int, envelope_turn), None

    async def _handle_durable_pause_outcome(
        self,
        spec: dict[str, Any],
        worktree: Path,
        outcome: GenerationOutcome,
        sanitized_envelope: dict[str, Any] | None,
        *,
        generation: int,
        restarts: int,
        worker_summary: str | None,
        decision_failure_reason: str | None,
    ) -> None:
        # A pause is publishable only after its full checkpoint, workspace, and
        # acknowledged tool lifecycle agree.
        task_id = spec["task_id"]
        spec["_retain_worktree"] = True
        envelope = cast(dict[str, Any], outcome.envelope)
        suspension_reason = cast(str, envelope["suspension_reason"])
        (
            checkpoint_payload,
            checkpoint_ref,
            envelope_turn,
            validation_error,
        ) = await self._validate_pause_outcome(
            spec, envelope, generation=generation, suspension_reason=suspension_reason
        )
        if validation_error is not None or checkpoint_payload is None or checkpoint_ref is None:
            await self._salvage_worktree(spec, generation=generation)
            self._results[task_id] = TaskResult(
                task_id=task_id,
                status="failed",
                exit_code=1,
                reason=f"unsafe {suspension_reason} pause ({validation_error}); "
                f"worktree retained at {worktree}",
                restarts=restarts,
                summary=worker_summary,
            )
            return

        checkpoint_usage = checkpoint_payload.get("usage")
        tokens_used = (
            checkpoint_usage.get("total_tokens") if isinstance(checkpoint_usage, dict) else None
        )
        if type(tokens_used) is not int or tokens_used < 0:
            tokens_used = None
        raw_commits = checkpoint_payload.get("commits_so_far")
        if not isinstance(raw_commits, list) or not all(
            isinstance(commit, str) and commit for commit in raw_commits
        ):
            await self._salvage_worktree(spec, generation=generation)
            self._results[task_id] = TaskResult(
                task_id=task_id,
                status="failed",
                exit_code=1,
                reason=f"invalid {suspension_reason} checkpoint commits; "
                f"worktree retained at {worktree}",
                restarts=restarts,
                summary=worker_summary,
            )
            return
        commits_so_far = [cap_utf8(commit, 80) for commit in raw_commits[-MAX_ENVELOPE_ITEMS:]]
        salvage_ref = await self._salvage_worktree(spec, generation=generation, include_empty=True)
        if not isinstance(salvage_ref, str):
            self._results[task_id] = TaskResult(
                task_id=task_id,
                status="failed",
                exit_code=1,
                reason=f"{suspension_reason} salvage could not be retained; "
                f"worktree retained at {worktree}",
                restarts=restarts,
                summary=worker_summary,
            )
            return
        await reject_child_proposals(
            self._child_host(),
            task_id,
            outcome.proposals,
            reason=f"{suspension_reason.title()}Suspended",
            message="parent suspended before publication",
        )
        if sanitized_envelope is not None:
            sanitized_envelope["suspension_reason"] = suspension_reason
            sanitized_envelope["checkpoint_ref"] = checkpoint_ref
            sanitized_envelope["commits_so_far"] = commits_so_far
            sanitized_envelope["tokens_used"] = tokens_used
            sanitized_envelope["salvage_ref"] = salvage_ref

        resume_command = shlex.join(
            ["cambium", "session", "resume", str(self._session_dir.resolve())]
        )
        if suspension_reason == "compaction":
            await self.emit(
                "compaction_paused",
                task_id=task_id,
                generation=generation,
                checkpoint_ref=checkpoint_ref,
                reason=decision_failure_reason,
            )
        await self.emit(
            "task_suspended",
            task_id=task_id,
            generation=generation,
            reason=suspension_reason,
            checkpoint_ref=checkpoint_ref,
            turn=envelope_turn,
            tokens_used=tokens_used,
            commits_so_far=commits_so_far,
            branch=spec["branch"],
            base=spec["base_commit"],
            worktree=str(worktree.resolve()),
            salvage_ref=salvage_ref,
            resumable=True,
            next_action=resume_command,
        )
        # The durable event is the pause's commit point.
        if sanitized_envelope is not None:
            sanitized_envelope["resumable"] = True
        self._results[task_id] = TaskResult(
            task_id=task_id,
            status="suspended",
            exit_code=EXIT_CODES["suspended"],
            reason=(
                f"{suspension_reason} reached: "
                f"{decision_failure_reason or suspension_reason}; "
                f"checkpoint={checkpoint_ref}; worktree={worktree}; "
                f"resume with: {resume_command}"
            ),
            restarts=restarts,
            summary=worker_summary,
            salvage_ref=salvage_ref,
            suspension_reason=suspension_reason,
            resumable=True,
            checkpoint_ref=checkpoint_ref,
            worktree_path=str(worktree.resolve()),
            progress={
                "turns_used": envelope_turn,
                "tokens_used": tokens_used,
                "commits_so_far": commits_so_far,
                "next_action": "resume_from_checkpoint",
            },
            resume_command=resume_command,
        )

    async def _handle_delegate_suspension(
        self,
        spec: dict[str, Any],
        worktree: Path,
        outcome: GenerationOutcome,
        parent_envelope: dict[str, Any],
        *,
        generation: int,
        restarts: int,
        worker_summary: str | None,
        wall_budget: float,
        admission_deadline: float,
        deadline: float,
    ) -> bool:
        # Snapshot isolation: the worker owns the suspension commit; children
        # integrate privately; only the resumed and verified parent may publish
        # to main.
        task_id = spec["task_id"]
        snapshot_head, snapshot_error = await accept_parent_suspension_snapshot(
            self._merge_host(), spec, worktree, generation
        )
        if snapshot_error is not None or snapshot_head is None:
            reason = snapshot_error or "parent_snapshot_failed"
            await self.emit("worker_failed", task_id=task_id, generation=generation, reason=reason)
            await reject_child_proposals(
                self._child_host(),
                task_id,
                outcome.proposals,
                reason="ParentSnapshotFailed",
                message="parent suspension snapshot failed integrity checks",
            )
            self._results[task_id] = TaskResult(
                task_id=task_id,
                status="failed",
                exit_code=1,
                reason=reason,
                restarts=restarts,
                summary=worker_summary,
            )
            return False
        leased_lane = (
            self._lanes.get(spec.get("assigned_provider")) if spec.get("_lane_reserved") else None
        )
        release_lane(self._lanes, spec)
        self._lane_changed.set()
        child_ids, batch_rejections = await admit_generation_children(
            self._child_host(),
            spec,
            parent_envelope,
            outcome.proposals,
            private_integration_base=snapshot_head,
        )
        # Per-batch reflection: when every proposal of this delegate batch was
        # rejected, the resumed parent gets one bounded correction naming the
        # reasons and the applicable remedy. Feedback only — the verdicts and
        # the emitted events above are unchanged.
        rejection_feedback = batch_rejection_feedback(
            len(outcome.proposals), len(child_ids), batch_rejections
        )
        remaining = deadline - time.monotonic()
        if remaining > 0:
            await await_suspend_children(self._child_host(), task_id, remaining)
            remaining = deadline - time.monotonic()
        if remaining <= 0:
            detail = _wall_timeout_detail(wall_budget, admission_deadline, restarts)
            await self.emit(
                "context_resume_failed",
                task_id=task_id,
                generation=generation,
                reason=f"wall ({detail})",
            )
            await self._finish_wall_timeout(
                spec,
                worktree,
                generation=generation,
                restarts=restarts,
                worker_summary=worker_summary,
                detail=detail,
            )
            return False
        if not await assert_parent_join_invariant(self._merge_host(), spec, child_ids, generation):
            await reject_child_proposals(
                self._child_host(),
                task_id,
                outcome.proposals,
                reason="ParentJoinInvariantFailed",
                message="parent worktree was not at the accepted child integration head",
            )
            self._results[task_id] = TaskResult(
                task_id=task_id,
                status="failed",
                exit_code=1,
                reason="join_invariant_failed",
                restarts=restarts,
                summary=worker_summary,
            )
            return False
        envelope = cast(dict[str, Any], outcome.envelope)
        resume_payload = self._child_results_for_resume(
            task_id,
            child_ids,
            checkpoint_ref=envelope.get("checkpoint_ref"),
            epoch=envelope.get("epoch"),
            rejection_feedback=rejection_feedback,
        )
        # This critical lifecycle event is the last durable barrier before the
        # next worker spawn.  A store failure raises and the resume is not
        # attempted.
        await self.emit(
            "context_resume",
            task_id=task_id,
            generation=generation,
            epoch=envelope.get("epoch"),
            checkpoint_ref=envelope.get("checkpoint_ref"),
            child_count=len(child_ids),
            workspace_changed=resume_payload["workspace_changed"],
        )
        if leased_lane is not None:
            await await_reacquire_lane(self._child_host(), spec, deadline)
        spec["resume"] = resume_payload
        spec.pop("context_fork", None)
        return True

    async def _publish_clean_success(
        self,
        spec: dict[str, Any],
        worktree: Path,
        handle: WorkerHandle,
        outcome: GenerationOutcome,
        parent_envelope: dict[str, Any],
        sanitized_envelope: dict[str, Any] | None,
        *,
        generation: int,
        restarts: int,
        worker_summary: str | None,
    ) -> None:
        task_id = spec["task_id"]
        head: str | None = None
        integrity = await self._worker_success_integrity(spec, worktree)
        if integrity is None or integrity == "worker_tree_dirty":
            head = await self._git_stdout(
                worktree, "rev-parse", "--verify", "HEAD^{commit}", check=False
            )
            if head is None:
                integrity = "worker_head_failed"
        envelope = cast(dict[str, Any], outcome.envelope)
        if (
            integrity in {None, "worker_tree_dirty"}
            and head is not None
            and success_invariant_violation(spec, envelope, head)
        ):
            integrity = "success invariant violated"
            spec["_defer_cleanup"] = True
        if integrity is not None:
            await self.emit(
                "worker_failed", task_id=task_id, generation=generation, reason=integrity
            )
            await reject_child_proposals(
                self._child_host(),
                task_id,
                outcome.proposals,
                reason="ParentIntegrityFailed",
                message="parent success was rejected by supervisor integrity checks",
            )
            self._results[task_id] = TaskResult(
                task_id=task_id,
                status="failed",
                exit_code=1,
                reason=integrity,
                restarts=restarts,
                summary=worker_summary,
            )
            return
        if spec.get("_resolver_child"):
            # The parent task owns publication ordering for a resolver. Keep
            # this clean, committed branch alive until _resolve_merge_conflict
            # has checked the join invariant immediately before publishing it.
            spec["_retain_worktree"] = True
            await reject_child_proposals(
                self._child_host(),
                task_id,
                outcome.proposals,
                reason="ResolverResultRejected",
                message="resolver children cannot admit nested children",
            )
            self._results[task_id] = TaskResult(
                task_id=task_id,
                status="succeeded",
                exit_code=0,
                reason=None,
                merge_sha=None,
                restarts=restarts,
                summary=worker_summary,
            )
            return
        if head == spec["base_commit"] and bool(spec.get("_base_is_published", True)):
            await self._record_published_success(
                spec,
                outcome,
                parent_envelope,
                merge_sha=None,
                generation=generation,
                restarts=restarts,
                worker_summary=worker_summary,
            )
            return
        merged = await self._merge_task(spec, handle)
        if merged is None:
            conflict = self._merge_conflicts.get(task_id)
            if conflict is not None:
                merged = await resolve_merge_conflict(
                    self._merge_host(),
                    spec,
                    handle,
                    conflict,
                    sanitized_envelope,
                    sanitized_envelope,
                )
        if merged is not None:
            spec["base_commit"] = merged
            spec["_base_is_published"] = True
            await self._record_published_success(
                spec,
                outcome,
                parent_envelope,
                merge_sha=merged,
                generation=generation,
                restarts=restarts,
                worker_summary=worker_summary,
            )
            return
        await reject_child_proposals(
            self._child_host(),
            task_id,
            outcome.proposals,
            reason="ParentMergeFailed",
            message="parent success was not accepted by the merge sequencer",
        )
        failure_reason = self._resolver_failures.get(task_id, "merge_failed")
        self._results[task_id] = TaskResult(
            task_id=task_id,
            status="failed",
            exit_code=1,
            reason=failure_reason,
            restarts=restarts,
            summary=worker_summary,
        )

    async def _record_published_success(
        self,
        spec: dict[str, Any],
        outcome: GenerationOutcome,
        parent_envelope: dict[str, Any],
        *,
        merge_sha: str | None,
        generation: int,
        restarts: int,
        worker_summary: str | None,
    ) -> None:
        task_id = spec["task_id"]
        await admit_generation_children(
            self._child_host(), spec, parent_envelope, outcome.proposals
        )
        if spec.get("parent_task_id") is not None:
            capture_child_result(
                self._child_host(),
                spec,
                outcome.envelope or {},
                request_id=(outcome.envelope or {}).get("request_id"),
                generation=generation,
            )
        self._results[task_id] = TaskResult(
            task_id=task_id,
            status="succeeded",
            exit_code=0,
            reason=None,
            merge_sha=merge_sha,
            restarts=restarts,
            summary=worker_summary,
        )

    async def _handle_clean_generation(
        self,
        spec: dict[str, Any],
        worktree: Path,
        handle: WorkerHandle,
        outcome: GenerationOutcome,
        sanitized_envelope: dict[str, Any] | None,
        *,
        generation: int,
        restarts: int,
        worker_summary: str | None,
        wall_budget: float,
        admission_deadline: float,
        deadline: float,
    ) -> bool:
        task_id = spec["task_id"]
        envelope_status = outcome.envelope.get("status") if outcome.envelope is not None else None
        parent_envelope = (
            dict(strict_envelope(spec, cast(dict[str, Any], outcome.envelope)))
            if outcome.envelope is not None
            else {}
        )
        decision_failure_reason = envelope_text(sanitized_envelope, "failure_reason")
        if (
            envelope_status == "suspended"
            and self._context_reuse
            and outcome.envelope is not None
            and outcome.envelope.get("suspension_reason")
            in {"compaction", "turn_limit", "token_budget", "wall_clock"}
        ):
            await self._handle_durable_pause_outcome(
                spec,
                worktree,
                outcome,
                sanitized_envelope,
                generation=generation,
                restarts=restarts,
                worker_summary=worker_summary,
                decision_failure_reason=decision_failure_reason,
            )
            return False
        if envelope_status == "suspended" and not self._context_reuse:
            # Fail closed: without the flag a suspended verdict is an
            # unsupported status, never a resume loop.
            await reject_child_proposals(
                self._child_host(),
                task_id,
                outcome.proposals,
                reason="UnsupportedSuspension",
                message="context reuse is disabled for this parent",
            )
            envelope_status = None
        if envelope_status == "suspended":
            return await self._handle_delegate_suspension(
                spec,
                worktree,
                outcome,
                parent_envelope,
                generation=generation,
                restarts=restarts,
                worker_summary=worker_summary,
                wall_budget=wall_budget,
                admission_deadline=admission_deadline,
                deadline=deadline,
            )
        if envelope_status != "succeeded":
            failure_reason = (
                outcome.reason
                or envelope_text(sanitized_envelope, "failure_reason")
                or "worker_verdict_failed"
            )
            await reject_child_proposals(
                self._child_host(),
                task_id,
                outcome.proposals,
                reason="ParentResultRejected",
                message="parent result did not report succeeded",
            )
            if spec.get("resume") is not None:
                await self.emit(
                    "context_resume_failed",
                    task_id=task_id,
                    generation=generation,
                    reason=failure_reason,
                )
            self._results[task_id] = TaskResult(
                task_id=task_id,
                status="failed",
                exit_code=1,
                reason=failure_reason,
                restarts=restarts,
                summary=worker_summary,
            )
            return False
        await self._publish_clean_success(
            spec,
            worktree,
            handle,
            outcome,
            parent_envelope,
            sanitized_envelope,
            generation=generation,
            restarts=restarts,
            worker_summary=worker_summary,
        )
        return False

    async def _handle_unclean_generation(
        self,
        spec: dict[str, Any],
        worktree: Path,
        outcome: GenerationOutcome,
        *,
        generation: int,
        restarts: int,
        max_restarts: int,
        worker_summary: str | None,
        wall_budget: float,
        admission_deadline: float | None,
        wall_detail: str | None,
        generation_reason: str | None,
    ) -> tuple[bool, int, int]:
        task_id = spec["task_id"]
        if outcome.fatal:
            await reject_child_proposals(
                self._child_host(),
                task_id,
                outcome.proposals,
                reason="ParentResultRejected",
                message="parent generation failed before a usable terminal result",
            )
            if outcome.timeout_phase == "wall":
                await self._finish_wall_timeout(
                    spec,
                    worktree,
                    generation=generation,
                    restarts=restarts,
                    worker_summary=worker_summary,
                    detail=wall_detail or "admission deadline expired before spawn",
                )
                return False, generation, restarts
            if outcome.timeout_phase is not None:
                await self.emit(
                    "timeout",
                    task_id=task_id,
                    generation=generation,
                    phase=outcome.timeout_phase,
                )
            self._results[task_id] = TaskResult(
                task_id=task_id,
                status="failed",
                exit_code=(
                    EXIT_CODES["timeout"]
                    if outcome.timeout_phase is not None
                    else EXIT_CODES["failed"]
                ),
                reason=generation_reason,
                restarts=restarts,
                summary=worker_summary,
                timeout_phase=outcome.timeout_phase,
            )
            return False, generation, restarts
        reason = generation_reason or "crash"
        if outcome.timeout_phase:
            timeout_payload: dict[str, Any] = (
                {"detail": wall_detail} if wall_detail is not None else {}
            )
            await self.emit(
                "timeout",
                task_id=task_id,
                generation=generation,
                phase=outcome.timeout_phase,
                **timeout_payload,
            )
        if outcome.timeout_phase == "wall":
            # H is the hard stop: retain and expose whatever survived, but
            # never turn an incomplete action into a replay claim.
            await self._finish_wall_timeout(
                spec,
                worktree,
                generation=generation,
                restarts=restarts,
                worker_summary=worker_summary,
                detail=wall_detail or "hard deadline expired",
                timeout_event_emitted=True,
            )
            return False, generation, restarts
        if restarts >= max_restarts:
            await self.emit(
                "worker_failed",
                task_id=task_id,
                generation=generation,
                restarts=restarts,
                max_restarts=max_restarts,
                reason=reason,
            )
            await reject_child_proposals(
                self._child_host(),
                task_id,
                outcome.proposals,
                reason="ParentResultRejected",
                message="parent generation exhausted its restart budget",
            )
            self._results[task_id] = TaskResult(
                task_id=task_id,
                status="failed",
                exit_code=(
                    EXIT_CODES["timeout"]
                    if outcome.timeout_phase is not None
                    else EXIT_CODES["failed"]
                ),
                reason=f"max_restarts ({max_restarts}): {reason}",
                restarts=restarts,
                summary=worker_summary,
                timeout_phase=outcome.timeout_phase,
            )
            return False, generation, restarts
        return await self._schedule_generation_restart(
            spec,
            worktree,
            outcome,
            generation=generation,
            restarts=restarts,
            max_restarts=max_restarts,
            worker_summary=worker_summary,
            wall_budget=wall_budget,
            admission_deadline=admission_deadline,
            reason=reason,
        )

    async def _schedule_generation_restart(
        self,
        spec: dict[str, Any],
        worktree: Path,
        outcome: GenerationOutcome,
        *,
        generation: int,
        restarts: int,
        max_restarts: int,
        worker_summary: str | None,
        wall_budget: float,
        admission_deadline: float | None,
        reason: str,
    ) -> tuple[bool, int, int]:
        task_id = spec["task_id"]
        lifecycle_events = await asyncio.to_thread(self._store.events_after, 0)
        lifecycle_reason = tool_lifecycle_recovery_reason(lifecycle_events, task_id)
        if lifecycle_reason is not None:
            await self.emit(
                "worker_failed", task_id=task_id, generation=generation, reason=lifecycle_reason
            )
            await reject_child_proposals(
                self._child_host(),
                task_id,
                outcome.proposals,
                reason="EffectfulToolRecoveryBlocked",
                message="automatic recovery refused after an uncheckpointed tool lifecycle",
            )
            self._results[task_id] = TaskResult(
                task_id=task_id,
                status="failed",
                exit_code=1,
                reason=lifecycle_reason,
                restarts=restarts,
                summary=worker_summary,
            )
            return False, generation, restarts
        restarts += 1
        delay = random.uniform(
            0.0, min(RESTART_MAX_DELAY_S, RESTART_BASE_DELAY_S * 2**restarts)
        )
        await self.emit(
            "restart_scheduled",
            task_id=task_id,
            generation=generation,
            restart_count=restarts,
            max_restarts=max_restarts,
            delay_s=round(delay, 3),
            reason=reason,
        )
        # Backoff consumes the original admission window. Never let an automatic
        # restart turn it into a fresh provider budget.
        await asyncio.sleep(delay)
        if admission_deadline is None:
            raise RuntimeError("automatic restart lost the task admission deadline")
        if admission_deadline <= time.monotonic():
            detail = _wall_timeout_detail(wall_budget, admission_deadline, restarts)
            await self._finish_wall_timeout(
                spec,
                worktree,
                generation=generation,
                restarts=restarts,
                worker_summary=worker_summary,
                detail=detail,
            )
            return False, generation, restarts
        resume_payload = await self._checkpoint_resume_payload(spec)
        if resume_payload is not None:
            spec["resume"] = resume_payload
            spec["_turn_resume_ref"] = resume_payload["checkpoint_ref"]
            generation = await self._reuse_worktree(spec, generation + 1)
        else:
            turn_resume_ref = spec.pop("_turn_resume_ref", None)
            current_resume = spec.get("resume")
            if (
                isinstance(turn_resume_ref, str)
                and isinstance(current_resume, dict)
                and current_resume.get("checkpoint_ref") == turn_resume_ref
            ):
                spec.pop("resume", None)
            generation = await self._recover_worktree(spec, generation + 1)
        if spec.get("_resolver_child"):
            await prepare_resolver_worktree(self._merge_host(), spec)
        return True, generation, restarts

    async def _drive_with_admission_slot(
        self,
        spec: dict[str, Any],
        handle: WorkerHandle,
        *,
        ready_timeout: float,
        heartbeat_interval: float,
        heartbeat_timeout: float,
        wall_budget: float,
        wall_deadline: float,
        wall_admission_deadline: float,
        allow_pool: bool,
    ) -> GenerationOutcome:
        semaphore = self._admission_semaphore
        acquired = False
        if semaphore is not None:
            await semaphore.acquire()
            acquired = True
        try:
            return await self._drive_generation(
                spec,
                handle,
                ready_timeout=ready_timeout,
                heartbeat_interval=heartbeat_interval,
                heartbeat_timeout=heartbeat_timeout,
                wall_budget=wall_budget,
                wall_deadline=wall_deadline,
                wall_admission_deadline=wall_admission_deadline,
                allow_pool=allow_pool,
            )
        finally:
            if acquired and semaphore is not None:
                semaphore.release()

    async def _supervise(self, spec: dict[str, Any]) -> None:
        task_id = spec["task_id"]
        repo = Path(spec["repo"])
        worktree = Path(spec["worktree_path"])
        max_restarts = int(spec.get("max_restarts", DEFAULT_MAX_RESTARTS))
        ready_timeout = cfg_float(
            spec, "ready_timeout_s", "CAMBIUM_READY_TIMEOUT_S", DEFAULT_READY_TIMEOUT_S
        )
        heartbeat_interval = cfg_float(
            spec,
            "heartbeat_interval_s",
            "CAMBIUM_HEARTBEAT_INTERVAL_S",
            DEFAULT_HEARTBEAT_INTERVAL_S,
        )
        heartbeat_timeout = cfg_float(
            spec,
            "heartbeat_timeout_s",
            "CAMBIUM_HEARTBEAT_TIMEOUT_S",
            DEFAULT_HEARTBEAT_TIMEOUT_S,
        )
        wall_budget = cfg_float(spec, "max_wall_s", "CAMBIUM_WALL_BUDGET_S", DEFAULT_WALL_BUDGET_S)
        # Cache-first: one absolute deadline accounts for every suspend/resume
        # cycle and the time spent waiting for children. The window STARTS
        # when the first generation actually runs (the task may wait through
        # earlier dependency waves first). Automatic worker restarts retain
        # this same D/H window; only a new explicit session invocation starts
        # another budget window.
        admission_deadline: float | None = None
        deadline: float | None = None  # hard completion deadline H
        await self._resolve_task_base_commit(spec, repo)
        configured_turns = int(spec.get("max_turns", DEFAULT_MAX_TURNS))

        # Only a durable typed pause record authorizes explicit replay. The
        # event, checkpoint, current task plan, exact branch, generation and
        # workspace hash must all agree before advancing the generation fence.
        events = await asyncio.to_thread(self._store.events_after, 0)
        pause_record, pause_generation = self._find_durable_pause_record(events, spec, task_id)
        if pause_record is not None:
            generation = await self._resume_from_durable_pause(
                spec, worktree, pause_record, pause_generation, events, configured_turns
            )
        else:
            spec["_budget_window"] = {"id": uuid.uuid4().hex, "turn_limit": configured_turns}
            generation = await self._ensure_worktree(spec)
        if spec.get("_resolver_child"):
            await prepare_resolver_worktree(self._merge_host(), spec)

        # Provider reservations and worker-process slots are separate. Wait
        # without holding a process slot, then reuse the assignment across
        # generations. Admission waiting is bounded too; the execution window
        # still starts with the first worker generation.
        await await_assignment(self._child_host(), spec, time.monotonic() + wall_budget)
        await emit_provider_infeasible(self._child_host(), spec)
        await self._emit_task_assigned(spec, repo, worktree)
        restarts = 0
        worker_summary: str | None = None
        # Eval-3 ADOPT: only the first generation may pop the warm pool.
        # Restart generations always spawn a fresh process (a restarted worker
        # must never reuse a pooled process).
        first_generation = True
        while True:
            if deadline is None:
                admission_deadline = time.monotonic() + wall_budget
                deadline = admission_deadline + WALL_STOP_GRACE_S
            assert admission_deadline is not None
            if deadline - time.monotonic() <= 0:
                detail = _wall_timeout_detail(wall_budget, admission_deadline, restarts)
                await self._finish_wall_timeout(
                    spec,
                    worktree,
                    generation=generation,
                    restarts=restarts,
                    worker_summary=worker_summary,
                    detail=detail,
                )
                return
            handle = WorkerHandle(task_id=task_id, generation=generation)
            self._handles[task_id] = handle
            outcome = await self._drive_with_admission_slot(
                spec,
                handle,
                ready_timeout=ready_timeout,
                heartbeat_interval=heartbeat_interval,
                heartbeat_timeout=heartbeat_timeout,
                wall_budget=wall_budget,
                wall_deadline=deadline,
                wall_admission_deadline=admission_deadline,
                allow_pool=first_generation,
            )
            first_generation = False
            if spec.get("_fresh_budget_window") is True:
                spec["_fresh_budget_window"] = False
            sanitized_envelope: dict[str, Any] | None = None
            if outcome.envelope is not None and outcome.correlated:
                sanitized_envelope = dict(outcome.envelope)
                worker_summary = envelope_text(sanitized_envelope, "summary")
                # A correlated envelope from a crashed generation is only
                # provisional. Retain it for the result only after that
                # generation supplied its required terminal exit message.
                if outcome.clean:
                    self._last_envelope = sanitized_envelope
                    salvage_ref = self._salvage_refs.get(task_id)
                    if salvage_ref is not None:
                        sanitized_envelope["salvage_ref"] = salvage_ref
                    self._task_envelopes[task_id] = sanitized_envelope
            wall_detail = (
                _wall_timeout_detail(wall_budget, admission_deadline, restarts)
                if outcome.timeout_phase == "wall"
                else None
            )
            generation_reason = (
                f"wall ({wall_detail})" if wall_detail is not None else outcome.reason
            )
            if outcome.clean:
                should_continue = await self._handle_clean_generation(
                    spec,
                    worktree,
                    handle,
                    outcome,
                    sanitized_envelope,
                    generation=generation,
                    restarts=restarts,
                    worker_summary=worker_summary,
                    wall_budget=wall_budget,
                    admission_deadline=admission_deadline,
                    deadline=deadline,
                )
                if not should_continue:
                    return
                continue
            should_continue, generation, restarts = await self._handle_unclean_generation(
                spec,
                worktree,
                outcome,
                generation=generation,
                restarts=restarts,
                max_restarts=max_restarts,
                worker_summary=worker_summary,
                wall_budget=wall_budget,
                admission_deadline=admission_deadline,
                wall_detail=wall_detail,
                generation_reason=generation_reason,
            )
            if not should_continue:
                return

    # -- warm worker pool (eval-3 ADOPT) ------------------------------------

    # Keep these narrow call seams for callers that inspect or instrument
    # individual generation phases. All protocol and process logic is owned
    # by supervisor_generation.

    def _generation_io(self) -> GenerationIO:
        return GenerationIO(emit=self.emit, kill_worker=_kill_worker, write_json=_write_json)

    def _reserve_generation_response_bytes(self, count: int, durable: bool) -> int | None:
        attr = "_response_session_durable_bytes" if durable else "_response_session_bytes"
        limit = MAX_RESPONSE_DURABLE_SESSION_BYTES if durable else MAX_RESPONSE_SESSION_BYTES
        current = getattr(self, attr, 0)
        if type(current) is not int or current < 0:
            current = 0
        total = current + count
        if total > limit:
            return total
        setattr(self, attr, total)
        return None

    def _response_host(self) -> ResponseHost:
        return ResponseHost(self._generation_io(), self._reserve_generation_response_bytes)

    def _generation_host(self) -> GenerationHost:
        io = self._generation_io()
        return GenerationHost(
            io=io,
            response=ResponseHost(io, self._reserve_generation_response_bytes),
            session_dir=self._session_dir,
            pool=self._pool,
            warm_pool_size=self._warm_pool_size,
            context_reuse=self._context_reuse,
            debt_store=self._debt_store,
            task_epochs=self._task_epochs,
            pending_children=self._pending_children,
            lanes=self._lanes,
            lane_changed=self._lane_changed,
            wall_stop_grace_s=WALL_STOP_GRACE_S,
            next_rid=self._next_rid,
            child_host=self._child_host,
            worker_command=self._worker_command,
            worker_env=self._worker_env,
            run_payload=self._run_payload,
            build_generation_init_message=self._build_generation_init_message,
            admit_generation=self._admit_generation,
        )

    def _serialize_worker_debt(self) -> dict[str, dict[str, Any]] | None:
        return serialize_worker_debt(self._debt_store)

    async def _handle_response_chunk_message(
        self, state: GenerationState, msg: dict[str, Any]
    ) -> bool:
        return await handle_response_chunk_message(self._response_host(), state, msg)

    async def _handle_result_message(self, state: GenerationState, msg: dict[str, Any]) -> None:
        await handle_result_message(self._response_host(), state, msg)

    async def _handle_tool_or_pong_message(
        self, state: GenerationState, msg: dict[str, Any]
    ) -> None:
        await handle_tool_or_pong_message(self.emit, state, msg)

    async def _handle_checkpoint_message(
        self, state: GenerationState, msg: dict[str, Any]
    ) -> None:
        await handle_checkpoint_message(self.emit, state, msg)

    async def _handle_tool_lifecycle_message(
        self, state: GenerationState, msg: dict[str, Any]
    ) -> None:
        await handle_tool_lifecycle_message(
            GenerationIO(self.emit, _kill_worker, _write_json), state, msg
        )

    def _build_generation_init_message(
        self,
        spec: dict[str, Any],
        worktree: Path,
        task_id: str,
        generation: int,
        heartbeat_interval: float,
        heartbeat_timeout: float,
        remaining_wall_budget: float | None = None,
        wall_admission_deadline: float | None = None,
        wall_hard_deadline: float | None = None,
    ) -> tuple[str, dict[str, Any]]:
        return build_generation_init_message(
            self._generation_host(),
            spec,
            worktree,
            task_id,
            generation,
            heartbeat_interval,
            heartbeat_timeout,
            remaining_wall_budget=remaining_wall_budget,
            wall_admission_deadline=wall_admission_deadline,
            wall_hard_deadline=wall_hard_deadline,
        )

    async def _admit_generation(
        self,
        spec: dict[str, Any],
        handle: WorkerHandle,
        *,
        ready_timeout: float,
        heartbeat_interval: float,
        heartbeat_timeout: float,
        wall_budget: float,
        wall_deadline: float | None,
        wall_admission_deadline: float | None = None,
        allow_pool: bool = True,
    ) -> GenerationState | GenerationOutcome:
        return await admit_generation(
            self._generation_host(),
            spec,
            handle,
            ready_timeout=ready_timeout,
            heartbeat_interval=heartbeat_interval,
            heartbeat_timeout=heartbeat_timeout,
            wall_budget=wall_budget,
            wall_deadline=wall_deadline,
            wall_admission_deadline=wall_admission_deadline,
            allow_pool=allow_pool,
        )

    async def _drive_generation(
        self,
        spec: dict[str, Any],
        handle: WorkerHandle,
        *,
        ready_timeout: float,
        heartbeat_interval: float,
        heartbeat_timeout: float,
        wall_budget: float,
        wall_deadline: float | None = None,
        wall_admission_deadline: float | None = None,
        allow_pool: bool = True,
    ) -> GenerationOutcome:
        return await drive_generation(
            self._generation_host(),
            spec,
            handle,
            ready_timeout=ready_timeout,
            heartbeat_interval=heartbeat_interval,
            heartbeat_timeout=heartbeat_timeout,
            wall_budget=wall_budget,
            wall_deadline=wall_deadline,
            wall_admission_deadline=wall_admission_deadline,
            allow_pool=allow_pool,
        )

    # -- publish eligibility --------------------------------------------------

    async def _worker_success_integrity(self, spec: dict[str, Any], worktree: Path) -> str | None:
        """Reject an unpublishable worker verdict before merging.

        Returns a failure reason when the worker's success claim is not
        backed by a clean, attached worktree: a detached HEAD means the
        worker's commits may be lost, and tracked/untracked modifications
        mean the merge would capture state the worker never claimed. The
        supervisor-owned ``.cambium`` fence directory is exempt.
        """
        worktree = Path(worktree)
        symbolic = await self._git_stdout(worktree, "symbolic-ref", "--quiet", "HEAD", check=False)
        if not symbolic:
            return "worker_detached_head"
        if symbolic != f"refs/heads/{spec['branch']}":
            return "worker_wrong_branch"
        status = await self._git(
            worktree,
            "status",
            "--porcelain=v1",
            "--untracked-files=all",
            check=False,
        )
        if status.returncode != 0:
            return "worker_status_failed"
        if any(not status_line_is_fence(line) for line in status.stdout.splitlines()):
            return "worker_tree_dirty"
        return None

    # -- merge ---------------------------------------------------------------

    async def reconcile(self, specs: list[dict[str, Any]]) -> None:
        """Reconcile staging moves and the git-ref/event publish gap on startup."""
        await reconcile(self._merge_host(), specs)

    async def _merge_task(self, spec: dict[str, Any], handle: WorkerHandle) -> str | None:
        """Stage and atomically publish the worker branch onto refs/heads/main."""
        return await merge_task(self._merge_host(), spec, handle)

    # -- dispatch surface ----------------------------------------------------

    @contextmanager
    def task_group_scope(self, tg: asyncio.TaskGroup) -> Iterator[asyncio.TaskGroup]:
        """Expose ``tg`` to dynamic child and resolver admission for one dispatch."""
        self._task_group = tg
        try:
            yield tg
        finally:
            self._task_group = None

    @property
    def results(self) -> Mapping[str, TaskResult]:
        return self._results

    def record_dependency_failed(self, task_id: str, failed_dependency_id: str) -> None:
        """Fail a never-spawned task whose ancestor did not succeed."""
        self._results[task_id] = TaskResult(
            task_id=task_id,
            status="failed",
            exit_code=1,
            reason=f"dependency_failed:{failed_dependency_id}",
        )

    def preassign_plan_lanes(
        self,
        specs: Sequence[dict[str, Any]],
        debt: Mapping[str, Any],
        *,
        provider_environment: Mapping[str, str] | None,
        oauth_store: OAuthStore | None,
    ) -> None:
        """Batch-assign provider lanes for every spec without a recorded result."""
        preassign_lanes(
            [spec for spec in specs if spec["task_id"] not in self._results],
            debt,
            self._lanes,
            provider_environment=provider_environment,
            oauth_store=oauth_store,
        )


async def _run_wave_bounded(
    runtime: _Runtime, specs: list[dict[str, Any]], width_limit: int | None
) -> None:
    """Dispatch one wave's specs under a wave-local width bound.

    The bound is per-wave, not a global semaphore held across the whole plan:
    queued ready nodes wait on a wave-local ``asyncio.Semaphore`` until a slot
    frees, and the semaphore is released when the wave completes.
    """
    if width_limit is None or width_limit >= len(specs):
        tg = asyncio.TaskGroup()
        with runtime.task_group_scope(tg):
            async with tg:
                for spec in specs:
                    tg.create_task(runtime.supervise_task(spec))
        return
    semaphore = asyncio.Semaphore(width_limit)

    async def bounded(spec: dict[str, Any]) -> None:
        async with semaphore:
            await runtime.supervise_task(spec)

    tg = asyncio.TaskGroup()
    with runtime.task_group_scope(tg):
        async with tg:
            for spec in specs:
                tg.create_task(bounded(spec))


async def _dispatch_static_waves(
    runtime: _Runtime, tree: TaskTree, width_limit: int | None
) -> None:
    """Dispatch a validated tree in static ready-node waves with width control.

    Each iteration computes the ready set (``ready_tasks`` over the succeeded
    set), attaches a fresh bounded ``parent_envelope`` (strict key set only)
    to each ready node's snapshotted spec, runs the wave under the width bound,
    then promotes finished nodes to ``succeeded`` or cascades failure to
    descendants that must never be spawned. Specs are deep-copied by
    ``build_tree``; the dispatcher hands ``supervise_task`` a shallow copy of
    the snapshot so per-task base-commit resolution never aliases the tree or
    a sibling.
    """
    children: dict[str, list[str]] = {node.task_id: [] for node in tree.nodes}
    for parent, child in tree.edges:
        children[parent].append(child)

    succeeded = {tid for tid, result in runtime.results.items() if result.status == "succeeded"}
    terminal = set(runtime.results)

    def cascade_skip(failed_tid: str) -> None:
        """Mark every transitive descendant of ``failed_tid`` failed, unspawned."""
        stack = list(children.get(failed_tid, []))
        while stack:
            descendant = stack.pop()
            if descendant in terminal:
                continue
            terminal.add(descendant)
            runtime.record_dependency_failed(descendant, failed_tid)
            stack.extend(children.get(descendant, []))

    for tid in list(terminal):
        if tid not in succeeded:
            cascade_skip(tid)

    while len(terminal) < len(tree.nodes):
        ready_nodes = [
            node for node in ready_tasks(tree, succeeded) if node.task_id not in terminal
        ]
        if not ready_nodes:
            break
        wave_specs: list[dict[str, Any]] = []
        for node in ready_nodes:
            spec = dict(node.spec)
            parent_id = node.parent_task_id
            envelope = runtime.task_envelopes.get(parent_id) if parent_id else None
            spec["parent_envelope"] = strict_parent_envelope(envelope, parent_id)
            wave_specs.append(spec)

        await _run_wave_bounded(runtime, wave_specs, width_limit)

        for node in ready_nodes:
            tid = node.task_id
            terminal.add(tid)
            result = runtime.results.get(tid)
            if result is not None and result.status == "succeeded":
                succeeded.add(tid)
            else:
                cascade_skip(tid)


def _resolve_plan_resolver_options(
    plan: dict[str, Any] | list[dict[str, Any]],
    resolver_child_enabled: bool,
    resolver_max_attempts: int,
) -> tuple[bool, int]:
    if type(resolver_child_enabled) is not bool:
        raise ValueError("resolver_child_enabled must be a boolean")
    if type(resolver_max_attempts) is not int or resolver_max_attempts < 0:
        raise ValueError("resolver_max_attempts must be a non-negative int")
    if isinstance(plan, dict):
        plan_resolver_enabled = plan.get("resolver_child_enabled")
        if plan_resolver_enabled is not None:
            if type(plan_resolver_enabled) is not bool:
                raise ValueError("plan resolver_child_enabled must be a boolean")
            resolver_child_enabled = resolver_child_enabled or plan_resolver_enabled
        plan_resolver_attempts = plan.get("resolver_max_attempts")
        if plan_resolver_attempts is not None:
            if type(plan_resolver_attempts) is not int or plan_resolver_attempts < 0:
                raise ValueError("plan resolver_max_attempts must be a non-negative int")
            resolver_max_attempts = plan_resolver_attempts
    return resolver_child_enabled, resolver_max_attempts


def _prepare_plan_specs(
    session_dir: Path,
    plan: dict[str, Any] | list[dict[str, Any]],
    max_concurrent_tasks: int | None,
    warm_pool_size: int,
) -> tuple[list[dict[str, Any]], int]:
    tasks = plan_tasks(plan)
    reject_duplicate_task_ids(tasks)
    specs = [validate_plan_task(session_dir, t) for t in tasks]
    from .prompts import load_policy, validate_policy

    policy = None
    for spec in specs:
        if spec.get("fanout_config") is None:
            continue
        selected = spec.get("prompt_policy")
        if selected is None:
            if policy is None:
                policy = load_policy()
            selected = policy
        spec["prompt_policy"] = validate_policy(selected)
    if not specs:
        raise ValueError("plan contains no tasks")
    reject_duplicate_task_ownership(specs)
    if max_concurrent_tasks is not None and (
        type(max_concurrent_tasks) is not int or max_concurrent_tasks < 0
    ):
        raise ValueError("max_concurrent_tasks must be a non-negative int or None")
    if max_concurrent_tasks is None:
        max_concurrent_tasks = 0
    if type(warm_pool_size) is not int or warm_pool_size < 0:
        raise ValueError("warm_pool_size must be a non-negative int")
    return specs, max_concurrent_tasks


async def _dispatch_plan_runtime(
    runtime: _Runtime,
    specs: list[dict[str, Any]],
    tree: TaskTree | None,
    width_limit: int | None,
    debt_store: DebtStore,
    *,
    provider_environment: Mapping[str, str] | None,
    oauth_store: OAuthStore | None,
) -> None:
    await runtime.reject_ambiguous_tool_recovery(specs)
    reclaim_orphaned = getattr(runtime, "reclaim_orphaned_worktrees", None)
    if reclaim_orphaned is not None:
        await reclaim_orphaned(specs)
    await runtime.reconcile(specs)
    if tree is not None:
        await _dispatch_static_waves(runtime, tree, width_limit)
        return
    # Batch-aware lane pre-assignment (H1): resolve every un-pinned
    # ``model_candidates`` task in one pass against the persisted debt snapshot
    # plus the lanes, so concurrent admissions in this wave spread across
    # providers. Tree-path waves resolve at admission against the live ledger
    # instead.
    runtime.preassign_plan_lanes(
        specs,
        debt_store.as_mapping(),
        provider_environment=provider_environment,
        oauth_store=oauth_store,
    )
    # Dynamic child admission spawns into the active group; the flat fan-out
    # path owns this group for the session.
    tg = asyncio.TaskGroup()
    with runtime.task_group_scope(tg):
        async with tg:
            for spec in specs:
                tg.create_task(runtime.supervise_task(spec))


async def _shutdown_plan_runtime(
    runtime: _Runtime, debt_store: DebtStore, *, cancelled: bool
) -> None:
    try:
        if debt_store.dirty:
            try:
                await asyncio.to_thread(debt_store.save)
            except Exception as exc:  # noqa: BLE001
                # A ledger save failure (disk full, permissions) must never
                # discard the session result: report and continue. Emitted
                # while the event store is still open — after shutdown the
                # record could not be persisted.
                await runtime.emit(
                    "log",
                    task_id=None,
                    message=f"routing-state save failed: {exc}",
                )
    finally:
        await runtime.shutdown(
            session_status=(
                "cancelled"
                if cancelled
                else "suspended"
                if runtime.plan_result().exit_code == EXIT_CODES["suspended"]
                else "ended"
            )
        )


async def run_plan(
    session_dir: str | Path,
    plan: dict[str, Any] | list[dict[str, Any]],
    on_event: EventSink | None = None,
    *,
    provider_environment: Mapping[str, str] | None = None,
    max_width: int | None = None,
    max_concurrent_tasks: int | None = 0,
    routing_state_path: str | Path | None = None,
    reject_reused_session: bool = False,
    oauth_store: OAuthStore | None = None,
    conversations: bool | None = None,
    warm_pool_size: int = 0,
    context_reuse: bool = True,
    resolver_child_enabled: bool = False,
    resolver_max_attempts: int = 1,
) -> PlanResult:
    """Run every task in the plan concurrently under one supervisor session.

    Workers are spawned as ``python -m cambium.worker`` (or the task's
    ``worker`` script); a clean worker whose branch differs from its resolved
    base and whose envelope reports ``succeeded`` is merged onto
    ``refs/heads/main``. A clean branch already at its resolved base succeeds
    without a merge. There is no pre-merge gate: branch state decides whether
    the merge path is required after the worker verdict. Publication is ref-only:
    ``refs/heads/main`` advances via atomic ``update-ref`` and no checkout is
    refreshed.
    Returns a PlanResult; the exact accepted plan is persisted atomically as
    ``<session_dir>/plan.json`` at the session boundary before any worker
    starts, the session's event log is durable in
    ``<session_dir>/.cambium/events.db`` (readable via ``read_events``), and a
    canonical root result is written atomically to
    ``<session_dir>/.cambium/result.json`` before this coroutine returns.

    When ``reject_reused_session`` is set, the session is refused (ValueError
    with the one-shot reused-session message) while the admission lock is
    held, before ``plan.json`` is written, if the leaf already contains run
    artifacts. One-shot explicit sessions pass this so a leaf that became used
    while the caller resolved its provider is rejected instead of overwritten.
    The supervisor's own reconciliation path (re-running a session) keeps the
    default ``False``.

    ``conversations=True`` opens
    ``ConversationStore`` at ``<session_dir>/.cambium/conversations.db`` for the
    session (closed on shutdown) and appends one row per admitted/rejected
    revision. Conversations and the warm pool default off; context reuse
    defaults on and can be disabled by internal callers. Conflict resolver
    children are opt-in through ``resolver_child_enabled`` and are capped at
    one attempt by default via ``resolver_max_attempts``.

    Dispatch shape:

    - A flat task list (no task carries ``depends_on``) fans out under one
      ``asyncio.TaskGroup`` — the historical canary behavior.
    - A plan where any task carries ``depends_on`` is validated as one rooted
      ``TaskTree`` (single root, no multi-parent, no cycle, depth/width bounds)
      and dispatched in static ready-node waves: only nodes whose dependencies
      have finished are admitted per wave, and each wave's concurrency is
      bounded by ``max_width`` (explicit parameter, then the plan's
      ``max_width`` field, then ``tasktree.MAX_WIDTH``). A node that fails
      cascades: its descendants are never spawned and are recorded as failed
      with reason ``dependency_failed:<parent>``.
    - ``max_concurrent_tasks`` bounds how many worker processes run at once
      (a session-wide parallel-worker cap, I2.3) on either path. Defaults to
      ``0`` for unlimited concurrency; pass a positive value to cap it. The
      cap covers the worker phase only (spawn through worker exit), never
      merge, prune, or observer notification.
    """
    session_dir = Path(session_dir)
    resolver_child_enabled, resolver_max_attempts = _resolve_plan_resolver_options(
        plan, resolver_child_enabled, resolver_max_attempts
    )
    specs, max_concurrent_tasks = _prepare_plan_specs(
        session_dir, plan, max_concurrent_tasks, warm_pool_size
    )

    validate_provider_environment(specs, provider_environment, oauth_store=oauth_store)
    validate_task_repositories(specs)
    tree, width_limit = resolve_hierarchy(specs, plan, max_width)

    admission = SessionAdmission(session_dir)
    admission.acquire()
    try:
        if reject_reused_session:
            check_unused_session(session_dir)
        await asyncio.to_thread(write_plan, session_dir, {"tasks": specs})
        started_at = time.time()
        validate_provider_environment(specs, provider_environment, oauth_store=oauth_store)
        store = EventStore(session_dir / ".cambium" / "events.db")
        # Usage-debt ledger for admission balancing (solution C): load the
        # persisted state once, feed it live from usage_event rows, and
        # persist again when the session ends. The path is injected so the
        # caller owns where routing evidence lives (oneshot defaults it to a
        # repo-scoped file; tests pass scratch paths).
        debt_store = DebtStore(routing_state_path)
        routing_state_load_error: OSError | None = None
        try:
            debt_store.load()
        except OSError as exc:
            routing_state_load_error = exc
        conversations_store = None
        try:
            if conversations:
                conversations_store = ConversationStore(
                    session_dir / ".cambium" / "conversations.db"
                )
        except BaseException:
            await asyncio.to_thread(store.close)
            raise
        runtime = _Runtime(
            session_dir,
            store,
            on_event=on_event,
            provider_environment=provider_environment,
            max_concurrent_tasks=max_concurrent_tasks,
            debt_store=debt_store,
            oauth_store=oauth_store,
            conversations=conversations_store,
            warm_pool_size=warm_pool_size,
            context_reuse=context_reuse,
            resolver_child_enabled=resolver_child_enabled,
            resolver_max_attempts=resolver_max_attempts,
            orphan_owner_pid=admission.previous_owner_pid,
        )
        await runtime.start()
        if routing_state_load_error is not None:
            await runtime.emit(
                "log",
                task_id=None,
                message=f"routing-state load failed: {routing_state_load_error}",
            )
        runtime.set_session_tasks(specs)
        cancelled = False
        try:
            await _dispatch_plan_runtime(
                runtime,
                specs,
                tree,
                width_limit,
                debt_store,
                provider_environment=provider_environment,
                oauth_store=oauth_store,
            )
        except asyncio.CancelledError:
            cancelled = True
        finally:
            await _shutdown_plan_runtime(runtime, debt_store, cancelled=cancelled)
        result = build_session_result(runtime, session_dir, started_at, cancelled=cancelled)
        session_id = str(session_dir.resolve())
        await asyncio.to_thread(write_result, result, session_dir, session_id=session_id)
        if cancelled:
            raise asyncio.CancelledError
        return runtime.plan_result()
    finally:
        admission.release()


def _ensure_repo_initialized(repo: Path) -> None:
    """CLI convenience: a missing/empty repo becomes a git repo with a main branch."""
    if not (repo / ".git").exists():
        repo.mkdir(parents=True, exist_ok=True)
        _sh("git", "init", "-b", "main", str(repo))
        _sh("git", "-C", str(repo), "config", "user.name", "cambium")
        _sh("git", "-C", str(repo), "config", "user.email", "cambium@example.com")
        _sh("git", "-C", str(repo), "config", "gc.auto", "0")
    rc = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "--verify", "refs/heads/main"],
        capture_output=True,
        env=strip_sensitive_env(scrub_environment(), worktree=repo),
    )
    if rc.returncode != 0:
        _sh("git", "-C", str(repo), "commit", "--allow-empty", "-m", "cambium initial")


def _builtin_demo_spec(session_dir: Path) -> dict[str, Any]:
    """Built-in CLI demo: one protocol-fixture task against a seeded repo."""
    return {
        "task_id": "demo-001",
        "worker": str(Path(__file__).resolve().parents[2] / "scripts" / "fake_worker.py"),
        "repo": str(session_dir / "scratch"),
        "worktree_path": str(session_dir / "wt"),
        "branch": "wt-demo-001",
        "target_file": "hello.txt",
        "marker": "// cambium-slice",
        "write_marker": True,
        "task": "append the cambium-slice marker line to the target file",
    }


def _bootstrap_demo_repo(repo: Path, target_file: str) -> None:
    """Seed the CLI demo repo so the built-in worker has a target to edit."""
    _ensure_repo_initialized(repo)
    target = repo / target_file
    if not target.exists():
        target.write_text("hello from the vertical slice\n")
        _sh("git", "-C", str(repo), "add", target_file)
        _sh("git", "-C", str(repo), "commit", "-m", "cambium initial")


def _sh(*args: str, cwd: str | Path | None = None) -> None:
    subprocess.run(
        args,
        cwd=cwd,
        check=True,
        capture_output=True,
        env=strip_sensitive_env(
            scrub_environment(), worktree=Path(cwd) if cwd is not None else None
        ),
    )


async def _amain_plan(
    session_dir: Path,
    plan: dict[str, Any],
    *,
    conversations: bool = False,
    max_concurrent_tasks: int = 0,
    warm_pool_size: int = 0,
    context_reuse: bool = True,
) -> int:
    loop = asyncio.get_running_loop()

    def print_event(record: dict[str, Any]) -> None:
        print(f"{record['kind']:>16}  {json.dumps(record['payload'])}", flush=True)

    task = asyncio.ensure_future(
        run_plan(
            session_dir,
            plan,
            on_event=print_event,
            conversations=conversations,
            max_concurrent_tasks=max_concurrent_tasks,
            warm_pool_size=warm_pool_size,
            context_reuse=context_reuse,
        )
    )
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, task.cancel)
        except (NotImplementedError, RuntimeError):
            pass
    try:
        plan_result = await task
    except asyncio.CancelledError:
        print("shutdown: cancelled by signal; workers terminated and store flushed", flush=True)
        return 130
    for r in plan_result.results:
        print(
            f"task {r.task_id}: status={r.status} exit_code={r.exit_code} "
            f"reason={r.reason} merge={r.merge_sha} "
            f"restarts={r.restarts}",
            flush=True,
        )
    print(f"plan: exit_code={plan_result.exit_code}", flush=True)
    return plan_result.exit_code


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="cambium supervisor", description="Cambium supervisor")
    parser.add_argument("--session-dir", required=True)
    inputs = parser.add_mutually_exclusive_group(required=True)
    inputs.add_argument(
        "--plan",
        help='path to plan JSON {"tasks": [{"task_id", "task", "repo", '
        '"worktree_path", "branch", "base_commit", ...}]} '
        "(multi-worker mode)",
    )
    inputs.add_argument(
        "--task-spec",
        help=("path to task spec JSON (one-task mode)"),
    )
    inputs.add_argument("--demo", action="store_true", help="run the built-in mutating demo")
    parser.add_argument(
        "--warm-pool-size",
        type=int,
        default=0,
        help="maximum reusable idle workers (default: 0)",
    )
    parser.add_argument(
        "--conversations",
        action="store_true",
        help="persist child-revision conversations at "
        "<session-dir>/.cambium/conversations.db for the session",
    )
    parser.add_argument(
        "--max-workers",
        type=int,
        default=0,
        metavar="N",
        help="maximum concurrent worker processes (default: unlimited)",
    )
    args = parser.parse_args(argv)
    session_dir = Path(args.session_dir)
    if args.warm_pool_size < 0:
        print("cambium supervisor: --warm-pool-size must be non-negative", file=sys.stderr)
        return 2
    if args.max_workers < 0:
        print("cambium supervisor: --max-workers must be non-negative", file=sys.stderr)
        return 2
    try:
        if args.plan:
            plan = json.loads(Path(args.plan).read_text())
        elif args.task_spec:
            task_spec = json.loads(Path(args.task_spec).read_text())
            plan = {"tasks": [slice_to_plan_task(task_spec)]}
        else:
            task_spec = _builtin_demo_spec(session_dir)
            _bootstrap_demo_repo(Path(task_spec["repo"]), task_spec["target_file"])
            plan = {"tasks": [slice_to_plan_task(task_spec)]}
        tasks = plan_tasks(plan)
        reject_duplicate_task_ids(tasks)
        if not tasks:
            raise ValueError("plan contains no tasks")
        specs = [validate_plan_task(session_dir, task) for task in tasks]
        reject_duplicate_task_ownership(specs)
        validate_task_repositories(specs)
        try:
            return asyncio.run(
                _amain_plan(
                    session_dir,
                    plan,
                    conversations=args.conversations,
                    max_concurrent_tasks=args.max_workers,
                    warm_pool_size=args.warm_pool_size,
                )
            )
        except KeyboardInterrupt:
            return 130
    except (OSError, ValueError, TypeError, json.JSONDecodeError) as exc:
        print(f"cambium supervisor: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
