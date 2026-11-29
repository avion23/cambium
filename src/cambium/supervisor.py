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

``run_plan`` drives a multi-task plan and returns a ``PlanResult``;
``run_session`` is a one-task adapter that keeps the historical
``SliceResult`` return shape. ``cambium.store`` and ``cambium.merge`` are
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
(the ``tasktree.upward_result`` key set). The child's upward envelope uses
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
import copy
import hashlib
import importlib.util
import json
import math
import os
import random
import re
import shlex
import signal
import subprocess
import sys
import time
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from dataclasses import field as dataclass_field
from pathlib import Path
from typing import Any, cast

from cambium.child_policy import ChildPolicyError, parse_child_policy
from cambium.fencing import (
    read_generation,
)
from cambium.provider_config import (
    load_providers,
)

from .auth import scrub_environment
from .branch_state import BranchState, Identity, reduce
from .checkpoints import (
    SHA256_HEX_RE,
    ContextForkError,
    cap_utf8,
    load_turn_checkpoint,
    safe_task_id,
    split_response_chunks,
    validate_epoch_checkpoint_data,
    workspace_hash,
)
from .conversations import ConversationStore, ConversationStoreError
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
from .ipc import MAX_LINE_BYTES, encode_message, write_frame
from .merge import MergeConflictError, MergeSequencer
from .oauth import (
    OAuthStore,
)
from .results import EXIT_CODES, write_result
from .routing import (
    DebtStore,
    LaneCapacityExhausted,
    LaneState,
)
from .store import CRITICAL_KINDS, EventStore, StoreError
from .summary_trunk import semantic_summary_messages
from .supervisor_plan import (
    MAX_SALVAGE_BYTES as MAX_SALVAGE_BYTES,
)
from .supervisor_plan import (
    ConversationAppendError,
    InvalidBaseCommitError,
    NoCredentialFeasibleProvidersError,
    PlanResult,
    ResolverJoinInvariantError,
    SessionAdmission,
    SliceResult,
    TaskResult,
    WorktreeRecoveryError,
    build_child_spec,
    build_session_result,
    declared_child_policy,
    ensure_lanes,
    fork_cache_compatible_supervisor,
    plan_tasks,
    pool_env_key,
    preassign_lanes,
    provider_config_path,
    provider_env_keys,
    reject_duplicate_task_ids,
    reject_duplicate_task_ownership,
    release_lane,
    resolve_hierarchy,
    resolve_model_candidates,
    slice_to_plan_task,
    strict_parent_envelope,
    strip_sensitive_env,
    task_result_to_slice_result,
    validate_plan_task,
    validate_provider_environment,
    validate_task_repositories,
    worker_environment,
    write_plan,
)
from .supervisor_plan import (
    DuplicateTaskIDError as DuplicateTaskIDError,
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
    HEARTBEAT_PHASES,
    MAX_RESPONSE_DURABLE_SESSION_BYTES,
    MAX_RESPONSE_SESSION_BYTES,
    PROTO,
    TOOL_LIFECYCLE_KINDS,
    TOOL_OUTPUT_ARTIFACT_FIELDS,
    TOOL_OUTPUT_DELTA_MAX_BYTES,
    USAGE_EVENT_FORWARD_FIELDS,
    batch_rejection_feedback,
    bounded_result_string,
    bounded_resume_envelope,
    bounded_strict_envelope,
    cfg_float,
    claimed_identity_mismatch,
    ensure_response_state,
    envelope_text,
    imported_context_epoch,
    invalid_compaction_notice_fields,
    invalid_context_checkpoint_fields,
    invalid_context_epoch_advanced_fields,
    invalid_propose_child_fields,
    invalid_provider_boundary_degraded_fields,
    invalid_result_envelope_fields,
    invalid_tool_event_fields,
    invalid_tool_lifecycle_fields,
    invalid_tool_output_delta_fields,
    invalid_usage_event_fields,
    load_epoch_checkpoint_data,
    load_epoch_checkpoint_messages,
    make_sequenced_request_id,
    prepare_child_budget,
    proposal_parent_budget,
    protocol_version_mismatch,
    redacted_provider_metadata,
    response_chunk_values,
    result_identity_note,
    sandbox_usage_reason,
    success_invariant_violation,
    terminal_action_for_event,
    tool_lifecycle_recovery_reason,
    validate_advanced_epoch_checkpoint,
    wire_str,
    worker_failure_reason,
)
from .supervisor_wire import (
    reconstruct_response as reconstruct_response,
)
from .supervisor_worktree import (
    WorktreeHost,
    defer_worktree_salvage,
    ensure_worktree,
    git_sync,
    kill_worker,
    kill_worktree_process_groups,
    probe_worktree_status,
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
    ENVELOPE_KEYS,
    TaskKind,
    TaskTree,
    TaskTreeError,
    build_tree,
    ready_tasks,
)
from .textutil import sanitize_terminal_text
from .worker import (
    MAX_ENVELOPE_FIELD_CHARS,
    MAX_ENVELOPE_ITEMS,
    MAX_RESPONSE_CHUNKS,
    MAX_RESPONSE_DURABLE_CHUNKS,
    MAX_RESPONSE_DURABLE_TOTAL_BYTES,
    MAX_RESPONSE_TOTAL_BYTES,
    WALL_STOP_GRACE_S,
    AgentConfig,
)

WORKER_STDIN_LIMIT = MAX_LINE_BYTES
# Four full-cap messages bound each worker's decoded stdout backlog.
WORKER_STDOUT_QUEUE_MAXSIZE = max(1, MAX_LINE_BYTES // (256 * 1024))
OUTBOUND_MESSAGE_TOO_LONG = "outbound_message_too_long"
STDIN_WRITE_TIMEOUT_S = 5.0
PONG_DEADLINE_S = 10.0
DURABLE_EVENT_TIMEOUT_S = 5.0

# Index status pairs that porcelain v1 reports for unmerged (conflicted) paths.
# Kept local to the supervisor because resolver staging uses a normal merge
# worktree rather than the merge sequencer's rebase worktree.
_RESOLVER_UNMERGED_PAIRS = frozenset({"DD", "AU", "UD", "UA", "DU", "AA", "UU"})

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


def _stdin_write_timeout_s() -> float:
    """Return the bounded stdin-drain budget without inheriting child env."""
    value = os.environ.get("CAMBIUM_WRITE_TIMEOUT_S")
    if value is None:
        return STDIN_WRITE_TIMEOUT_S
    try:
        timeout = float(value)
    except ValueError:
        return STDIN_WRITE_TIMEOUT_S
    return max(0.0, timeout)


def _durable_event_timeout_s() -> float:
    """Return the bounded wait for a durable terminal emit (env-configurable)."""
    value = os.environ.get("CAMBIUM_DURABLE_EVENT_TIMEOUT_S")
    if value is None:
        return DURABLE_EVENT_TIMEOUT_S
    try:
        timeout = float(value)
    except ValueError:
        return DURABLE_EVENT_TIMEOUT_S
    return timeout if timeout > 0 else DURABLE_EVENT_TIMEOUT_S


def _stdin_deadline(wall_deadline: float) -> float:
    loop = asyncio.get_running_loop()
    return min(wall_deadline, loop.time() + _stdin_write_timeout_s())


def _wall_timeout_detail(wall_budget: float, wall_deadline: float, restarts: int) -> str:
    elapsed = max(0.0, time.monotonic() - (wall_deadline - wall_budget))
    return f"timeout: wall (elapsed={elapsed:g}s > budget={wall_budget:g}s, restarts={restarts})"


async def _write_json(
    proc: asyncio.subprocess.Process,
    msg: dict[str, Any],
    *,
    deadline: float | None = None,
) -> bool:
    """Write one wire message before ``deadline`` or kill its process group.

    Framing is centralized in :mod:`cambium.ipc`; the oversize pre-check,
    deadline-bounded drain, and kill-on-failure stay local.
    """
    if proc.stdin is None or proc.stdin.is_closing():
        return False
    frame = encode_message(msg)
    if frame is None:
        await _kill_worker(proc)
        return False
    loop = asyncio.get_running_loop()
    write_deadline = deadline
    if write_deadline is None:
        write_deadline = loop.time() + _stdin_write_timeout_s()
    remaining = write_deadline - loop.time()
    if remaining <= 0:
        await _kill_worker(proc)
        return False
    try:
        write_frame(proc.stdin, frame)
        await asyncio.wait_for(proc.stdin.drain(), remaining)
        return True
    except (BrokenPipeError, ConnectionResetError, OSError, TimeoutError):
        await _kill_worker(proc)
        return False


async def run_session(
    session_dir: str | Path,
    task_spec: dict[str, Any],
    on_event: EventSink | None = None,
) -> SliceResult:
    """Run one worker end to end and return the slice outcome.

    Thin one-task adapter over :func:`run_plan`. The caller's slice-shaped
    spec (``scratch_repo`` / ``spec`` / ``wall_budget_s``) is mapped to a
    canonical one-task plan (``repo`` / ``task`` / ``max_wall_s``) with
    ``max_restarts=0``; the resulting :class:`TaskResult` is mapped back to
    :class:`SliceResult` to keep the public return shape.
    """
    plan_task = slice_to_plan_task(dict(task_spec))
    plan_result = await run_plan(session_dir, {"tasks": [plan_task]}, on_event=on_event)
    return task_result_to_slice_result(plan_result.results[0])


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
DEFAULT_MAX_RESTARTS = 3
RESTART_BASE_DELAY_S = 1.0
RESTART_MAX_DELAY_S = 30.0
EOF_GRACE_S = 5.0
WORKER_EXIT_WAIT_S = 10.0
TERM_GRACE_S = 5.0
MAX_PARSE_ERRORS = 500
PROTO_UNKNOWN_REQUEST_ID = "PROTO_UNKNOWN_REQUEST_ID"
_CRITICAL_EVENT_KINDS = CRITICAL_KINDS | {"worktree_salvaged"}


@dataclass(slots=True)
class WorkerHandle:
    """Loop-affine per-generation worker state (custos design §3.1)."""

    task_id: str
    generation: int
    proc: asyncio.subprocess.Process | None = None
    state: str = "PENDING"  # PENDING | SPAWNING | RUNNING | EXITED
    exit_reason: str | None = None
    exit_code: int | None = None
    last_heartbeat: float | None = None


@dataclass(slots=True)
class _PooledWorker:
    """One idle reuse-ready worker in the session warm pool (eval-3 ADOPT).

    The pool is session-scoped on the ``_Runtime``; entries are matched by
    the exact spawn command and the task env modulo the per-task overrides,
    so a pooled process only serves tasks it can actually rebind to.
    """

    proc: asyncio.subprocess.Process
    cmd: tuple[str, ...]
    env_key: frozenset[tuple[str, str]]


@dataclass(frozen=True, slots=True)
class _GenOutcome:
    """Outcome of one generation's drive loop."""

    clean: bool  # worker delivered a terminal verdict (correlated envelope + exit message)
    fatal: bool = False  # restarting cannot help (spawn or terminal protocol error)
    reason: str | None = None
    timeout_phase: str | None = None
    exit_code: int | None = None
    exit_reason: str | None = None
    envelope: dict[str, Any] | None = None
    correlated: bool = False
    # Eval-3 ADOPT: true when the worker reported reuse-ready after its
    # terminal envelope and the live process was returned to the session pool.
    reuse_ready: bool = False
    # Dynamic admission: the child task ids admitted at this generation's
    # terminal envelope, in deterministic order (Cache-first step 2/§5.3).
    # Proposals observed by this generation. They are not admitted while the
    # worker's success verdict is still provisional: _supervise admits them
    # only after the supervisor's integrity/merge verdict (or, for a suspended
    # generation, before the bounded child wait).
    proposals: tuple[dict[str, Any], ...] = ()


@dataclass(slots=True)
class _GenerationState:
    """Mutable state shared by one generation's explicitly staged phases."""

    task_id: str
    spec: dict[str, Any]
    handle: WorkerHandle
    worktree: Path
    generation: int
    loop: asyncio.AbstractEventLoop
    wall_admission_deadline: float
    wall_deadline: float
    cmd: list[str]
    env: dict[str, str]
    init_rid: str
    init_msg: dict[str, Any]
    proc: asyncio.subprocess.Process
    messages: asyncio.Queue[dict[str, Any] | None]
    heartbeat_timeout: float
    ready_deadline: float = 0.0
    terminal_deadline: float = 0.0
    stdout_task: asyncio.Task[None] | None = None
    stderr_task: asyncio.Task[None] | None = None
    parse_errors: int = 0
    message_too_long: bool = False
    stderr_tail: str | None = None
    phase: Any = "ready"
    heartbeat_phase: Any = None
    last_heartbeat: float | None = None
    turn: int = 0
    run_rid: str | None = None
    envelope: dict[str, Any] | None = None
    exit_reason: str | None = None
    correlated: bool = False
    protocol_reason: str | None = None
    protocol_failure: str | None = None
    timeout_phase: str | None = None
    sandbox_failure_reason: str | None = None
    reuse_ready: bool = False
    keep_alive: bool = False
    # Response chunks are retained only for this generation's transport
    # validation.  They never enter the reusable provider context or the
    # bounded result envelope.
    response_chunks: dict[int, tuple[str, bool]] = dataclass_field(default_factory=dict)
    response_next_index: int = 0
    response_bytes: int = 0
    response_final_index: int | None = None
    response_expected_count: int | None = None
    response_expected_bytes: int | None = None
    # Durable chunks are kept separately from the validated raw wire chunks.
    # The raw buffer is published as one response when its final marker arrives;
    # only the resulting bounded chunks cross the event/observer boundary.
    response_durable_chunks: dict[int, tuple[str, bool]] = dataclass_field(default_factory=dict)
    response_durable_next_index: int = 0
    response_durable_bytes: int = 0
    response_durable_final_index: int | None = None
    response_flushed: bool = False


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
        self._pool: list[_PooledWorker] = []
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

        Retained from ``_GenOutcome.envelope`` until after shutdown so the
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

    async def reclaim_orphaned_worktrees(self, specs: list[dict[str, Any]]) -> None:
        """Reclaim worktrees left by a supervisor that died without cleanup."""
        owner_pid = self._orphan_owner_pid
        self._orphan_owner_pid = None
        await reclaim_orphaned_worktrees(self._worktree_host(), specs, owner_pid)

    async def start(self) -> None:
        return

    async def shutdown(self, session_status: str = "ended") -> None:
        """Steps 2-8 of the custos shutdown sequence (design §4)."""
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
        if unique_alive:
            try:
                await asyncio.wait_for(
                    asyncio.gather(
                        *(proc.wait() for proc in unique_alive),
                        return_exceptions=True,
                    ),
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
                await asyncio.gather(
                    *(proc.wait() for proc in unique_alive), return_exceptions=True
                )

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
            if not (
                task_id in self._cancelled_tasks
                or (result is not None and result.status == "cancelled")
            ):
                continue
            if task_id in self._cleanup_attempted:
                continue
            try:
                await self._prune_worktree(spec, force=True)
                self._cleanup_attempted.add(task_id)
            except (OSError, RuntimeError, TypeError, ValueError):
                pass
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
            results.append(result)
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

    def _strict_envelope(self, spec: dict[str, Any], msg: dict[str, Any]) -> dict[str, Any]:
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

    async def _admit_child(
        self,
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
        proposal = {**proposal, "request_id": self._next_rid()}
        request_id = proposal["request_id"]
        parent_task_id = parent_spec["task_id"]
        child_task_id = proposal["child_task_id"]
        kind = proposal["kind"]
        original_proposal = proposal
        try:
            proposal, budget_decision = _prepare_child_budget(parent_spec, proposal)
        except ValueError as exc:
            if rejections is not None:
                rejections.append((exc.__class__.__name__, str(exc)))
            await self.emit(
                "child_rejected",
                task_id=parent_task_id,
                request_id=request_id,
                parent_task_id=parent_task_id,
                child_task_id=child_task_id,
                child_kind=kind,
                reason=exc.__class__.__name__,
                message=str(exc)[:512],
            )
            await self._record_revision_conversation(
                outcome="rejected",
                parent_task_id=parent_task_id,
                child_task_id=child_task_id,
                child_kind=kind,
                request_id=request_id,
                reason=exc.__class__.__name__,
                proposal=original_proposal,
            )
            return []
        try:
            parse_child_policy(proposal.get("spec", {}))
        except ChildPolicyError as exc:
            if rejections is not None:
                rejections.append((exc.__class__.__name__, str(exc)))
            await self.emit(
                "child_rejected",
                task_id=parent_task_id,
                request_id=request_id,
                parent_task_id=parent_task_id,
                child_task_id=child_task_id,
                child_kind=kind,
                reason=exc.__class__.__name__,
                message=str(exc)[:512],
            )
            await self._record_revision_conversation(
                outcome="rejected",
                parent_task_id=parent_task_id,
                child_task_id=child_task_id,
                child_kind=kind,
                request_id=request_id,
                reason=exc.__class__.__name__,
                proposal=original_proposal,
            )
            return []
        candidate = {
            "task_id": child_task_id,
            "kind": kind,
            "depends_on": [parent_task_id],
            "spec": proposal.get("spec", {}),
        }
        try:
            build_tree({"tasks": [*self._session_tasks, candidate]})
        except TaskTreeError as exc:
            if rejections is not None:
                rejections.append((exc.__class__.__name__, str(exc)))
            await self.emit(
                "child_rejected",
                task_id=parent_task_id,
                request_id=request_id,
                parent_task_id=parent_task_id,
                child_task_id=child_task_id,
                child_kind=kind,
                reason=exc.__class__.__name__,
                message=str(exc)[:512],
            )
            await self._record_revision_conversation(
                outcome="rejected",
                parent_task_id=parent_task_id,
                child_task_id=child_task_id,
                child_kind=kind,
                request_id=request_id,
                reason=exc.__class__.__name__,
                proposal=proposal,
            )
            return []
        try:
            child_spec = build_child_spec(self._session_dir, parent_spec, proposal, parent_envelope)
            if private_integration_base is not None:
                if Path(child_spec["repo"]).resolve() != Path(parent_spec["repo"]).resolve():
                    raise ValueError("a suspended parent and its child must share one repository")
                child_spec["base_commit"] = private_integration_base
                child_spec["_private_parent_integration"] = True
        except ValueError as exc:
            if rejections is not None:
                rejections.append((exc.__class__.__name__, str(exc)))
            await self.emit(
                "child_rejected",
                task_id=parent_task_id,
                request_id=request_id,
                parent_task_id=parent_task_id,
                child_task_id=child_task_id,
                child_kind=kind,
                reason=exc.__class__.__name__,
                message=str(exc)[:512],
            )
            await self._record_revision_conversation(
                outcome="rejected",
                parent_task_id=parent_task_id,
                child_task_id=child_task_id,
                child_kind=kind,
                request_id=request_id,
                reason=exc.__class__.__name__,
                proposal=proposal,
            )
            return []
        try:
            reject_duplicate_task_ownership(
                [*(task["spec"] for task in self._session_tasks), child_spec]
            )
        except (KeyError, TypeError, ValueError) as exc:
            if rejections is not None:
                rejections.append((exc.__class__.__name__, str(exc)))
            await self.emit(
                "child_rejected",
                task_id=parent_task_id,
                request_id=request_id,
                parent_task_id=parent_task_id,
                child_task_id=child_task_id,
                child_kind=kind,
                reason=exc.__class__.__name__,
                message=str(exc)[:512],
            )
            await self._record_revision_conversation(
                outcome="rejected",
                parent_task_id=parent_task_id,
                child_task_id=child_task_id,
                child_kind=kind,
                request_id=request_id,
                reason=exc.__class__.__name__,
                proposal=proposal,
            )
            return []
        if self._task_group is None:
            no_task_group_error = RuntimeError("no active task group")
            if rejections is not None:
                rejections.append(("NoActiveTaskGroup", str(no_task_group_error)))
            await self.emit(
                "child_rejected",
                task_id=parent_task_id,
                request_id=request_id,
                parent_task_id=parent_task_id,
                child_task_id=child_task_id,
                child_kind=kind,
                reason="NoActiveTaskGroup",
                message=str(no_task_group_error)[:512],
            )
            await self._record_revision_conversation(
                outcome="rejected",
                parent_task_id=parent_task_id,
                child_task_id=child_task_id,
                child_kind=kind,
                request_id=request_id,
                reason="NoActiveTaskGroup",
                proposal=proposal,
            )
            return []

        # Append synchronously before the first await so concurrent proposals
        # observe this child and duplicate detection stays exact.  Everything
        # below has a rollback path until the durable admission event and the
        # task creation both succeed.
        self._session_tasks.append(
            {
                "task_id": child_task_id,
                "kind": kind,
                "depends_on": [parent_task_id],
                "spec": child_spec,
            }
        )
        try:
            await self._pin_fork_child(child_spec, parent_task_id, child_task_id, kind)
            await self._record_revision_conversation(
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
            await self.emit("child_admitted", **admitted_payload)
        except ChildPolicyError as admission_error:
            self._rollback_child_admission(parent_task_id, child_task_id, child_spec)
            if rejections is not None:
                rejections.append((admission_error.__class__.__name__, str(admission_error)))
            await self.emit(
                "child_rejected",
                task_id=parent_task_id,
                request_id=request_id,
                parent_task_id=parent_task_id,
                child_task_id=child_task_id,
                child_kind=kind,
                reason=admission_error.__class__.__name__,
                message=str(admission_error)[:512],
            )
            await self._record_revision_conversation(
                outcome="rejected",
                parent_task_id=parent_task_id,
                child_task_id=child_task_id,
                child_kind=kind,
                request_id=request_id,
                reason=admission_error.__class__.__name__,
                proposal=proposal,
            )
            return []
        except BaseException as admission_error:
            self._rollback_child_admission(parent_task_id, child_task_id, child_spec)
            if rejections is not None:
                rejections.append(("AdmissionPersistenceFailed", str(admission_error)))
            try:
                await self.emit(
                    "child_rejected",
                    task_id=parent_task_id,
                    request_id=request_id,
                    parent_task_id=parent_task_id,
                    child_task_id=child_task_id,
                    child_kind=kind,
                    reason="AdmissionPersistenceFailed",
                    message=str(admission_error)[:512],
                )
                await self._record_revision_conversation(
                    outcome="rejected",
                    parent_task_id=parent_task_id,
                    child_task_id=child_task_id,
                    child_kind=kind,
                    request_id=request_id,
                    reason="AdmissionPersistenceFailed",
                    proposal=proposal,
                )
            except BaseException:
                pass
            raise

        # Register the completion future synchronously immediately before the
        # create_task call.  The future is the parent-facing terminality
        # signal; supervise_task resolves it exactly once in its finally.
        loop = asyncio.get_running_loop()
        completion = loop.create_future()
        self._child_tasks.setdefault(parent_task_id, []).append(completion)
        self._child_completion[child_task_id] = completion
        self._child_parent[child_task_id] = parent_task_id
        child_coroutine = self.supervise_task(child_spec)
        try:
            self._child_runners[child_task_id] = self._task_group.create_task(child_coroutine)
        except BaseException as create_error:
            child_coroutine.close()
            reason = str(create_error)[:512]
            if rejections is not None:
                rejections.append(("ChildSpawnFailed", str(create_error)))
            try:
                # Admission is already durable. Close it with a durability-critical
                # child terminal event before removing in-memory state so replay
                # never leaves a failed spawn looking queued.
                await self.emit(
                    "child_failed",
                    task_id=child_task_id,
                    request_id=request_id,
                    parent_task_id=parent_task_id,
                    child_task_id=child_task_id,
                    child_kind=kind,
                    reason="ChildSpawnFailed",
                    message=reason,
                )
                await self._record_revision_conversation(
                    outcome="failed",
                    parent_task_id=parent_task_id,
                    child_task_id=child_task_id,
                    child_kind=kind,
                    request_id=request_id,
                    reason="ChildSpawnFailed",
                    proposal=proposal,
                )
            finally:
                self._rollback_child_admission(parent_task_id, child_task_id, child_spec)
            return []
        self._admitted_children.setdefault(parent_task_id, []).append(child_task_id)
        return [child_task_id]

    def _rollback_child_admission(
        self, parent_task_id: str, child_task_id: str, child_spec: dict[str, Any]
    ) -> None:
        """Remove every in-memory child admission artifact before spawn."""
        self._session_tasks[:] = [
            task for task in self._session_tasks if task.get("spec") is not child_spec
        ]
        admitted = self._admitted_children.get(parent_task_id)
        if admitted is not None:
            self._admitted_children[parent_task_id] = [
                task_id for task_id in admitted if task_id != child_task_id
            ]
        completion = self._child_completion.pop(child_task_id, None)
        self._child_parent.pop(child_task_id, None)
        if completion is not None and not completion.done():
            completion.cancel()
        futures = self._child_tasks.get(parent_task_id)
        if futures is not None and completion is not None:
            self._child_tasks[parent_task_id] = [
                future for future in futures if future is not completion
            ]
        release_lane(self._lanes, child_spec)
        self._lane_changed.set()

    def _child_results_for_resume(
        self,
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
        if self._store is not None and admitted_ids:
            for event in self._store.events_after(0):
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
            child_spec = self._session_spec(child_id)
            result = self._results.get(child_id)
            if (
                child_spec is not None
                and child_spec.get("_private_parent_integration") is True
                and result is not None
                and result.status == "succeeded"
                and result.merge_sha is not None
            ):
                workspace_changed = True
            envelope = self._child_result_by_task.get(child_id)
            if envelope is None:
                result = self._results.get(child_id)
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

    async def _await_suspend_children(self, parent_task_id: str, remaining: float) -> None:
        """Wait within the parent budget; its terminal path owns cancellation."""
        pending = [
            future
            for future in self._child_tasks.get(parent_task_id, ())
            if future is not None and not future.done()
        ]
        if pending:
            await asyncio.wait(pending, timeout=max(0.0, remaining))

    async def _cancel_running_children(self, parent_task_id: str) -> None:
        children = [
            task
            for task_id, task in self._child_runners.items()
            if self._child_parent.get(task_id) == parent_task_id and not task.done()
        ]
        for task in children:
            task.cancel()
        if children:
            await asyncio.gather(*children, return_exceptions=True)

    async def _pin_fork_child(
        self,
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
        if not self._context_reuse:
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
        epoch = self._task_epochs.get(parent_task_id)
        cache_key = epoch.get("cache_key") if isinstance(epoch, dict) else None
        if declared is not None:
            context_mode, placement = declared
            parent_provider = cache_key.get("provider") if isinstance(cache_key, dict) else None
            if context_mode == "trunk":
                if not self._pin_exact_fork(child_spec, epoch, parent_task_id, child_task_id, kind):
                    raise ChildPolicyError(
                        "child context_mode=trunk requires an exact compatible "
                        "parent checkpoint (unredacted required); use semantic or fresh instead "
                        "(semantic needs a persisted summary-only checkpoint; fresh needs none)"
                    )
                child_spec["_required_context_mode"] = context_mode
                if placement == "spread":
                    self._apply_spread(child_spec, parent_provider)
                await self._emit_child_fork_event(
                    parent_task_id,
                    child_task_id,
                    kind,
                    epoch,
                    compatible=True,
                    semantic_reuse=False,
                    context_mode=context_mode,
                    placement=placement,
                    spread_from_provider=(parent_provider if placement == "spread" else None),
                )
                return
            checkpoint_ref = epoch.get("checkpoint_ref") if isinstance(epoch, dict) else None
            if context_mode == "semantic":
                semantic_error: str | None = None
                if not isinstance(checkpoint_ref, str) or not checkpoint_ref:
                    semantic_error = "parent checkpoint reference is missing"
                else:
                    try:
                        checkpoint_data = load_epoch_checkpoint_data(
                            self._session_dir, parent_task_id, checkpoint_ref
                        )
                        checkpoint = validate_epoch_checkpoint_data(
                            checkpoint_data,
                            checkpoint_ref,
                            expected_task_id=parent_task_id,
                        )
                        semantic_summary_messages(checkpoint.full_messages)
                    except (OSError, TypeError, ValueError) as exc:
                        semantic_error = str(exc) or exc.__class__.__name__
                if semantic_error is not None:
                    raise ChildPolicyError(
                        "child context_mode=semantic requires a persisted summary-only "
                        f"parent checkpoint: {semantic_error}"
                    )
                child_spec["summary_trunk_ref"] = checkpoint_ref
                child_spec["_required_context_mode"] = context_mode
                if placement == "spread":
                    self._apply_spread(child_spec, parent_provider)
                else:
                    self._pin_parent_provider(child_spec, parent_provider, cache_key)
                await self._emit_child_fork_event(
                    parent_task_id,
                    child_task_id,
                    kind,
                    epoch,
                    compatible=False,
                    semantic_reuse=True,
                    context_mode=context_mode,
                    placement=placement,
                    spread_from_provider=(parent_provider if placement == "spread" else None),
                )
                return
            # context_mode == "fresh": remove all parent context.
            child_spec.pop("summary_trunk_ref", None)
            child_spec.pop("context_fork", None)
            child_spec.pop("parent_envelope", None)
            child_spec["_required_context_mode"] = context_mode
            if placement == "spread":
                self._apply_spread(child_spec, parent_provider)
            else:
                self._pin_parent_provider(child_spec, parent_provider, cache_key)
            await self._emit_child_fork_event(
                parent_task_id,
                child_task_id,
                kind,
                epoch,
                compatible=False,
                semantic_reuse=False,
                context_mode=context_mode,
                placement=placement,
                spread_from_provider=(parent_provider if placement == "spread" else None),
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
        await self.emit(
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
            await self.emit(
                "context_fork_skipped",
                task_id=parent_task_id,
                parent_task_id=parent_task_id,
                child_task_id=child_task_id,
                epoch=epoch.get("epoch"),
                reason=reason or "incompatible epoch",
            )
            return
        self._apply_exact_fork(child_spec, epoch, parent_task_id, child_task_id, kind, cache_key)

    def _pin_exact_fork(
        self,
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
        self._apply_exact_fork(child_spec, epoch, parent_task_id, child_task_id, kind, cache_key)
        return True

    def _apply_exact_fork(
        self,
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

    def _pin_parent_provider(
        self,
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

    def _apply_spread(self, child_spec: dict[str, Any], parent_provider: Any) -> None:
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
        self,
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
        await self.emit(
            "context_fork",
            **payload,
        )

    async def _record_revision_conversation(
        self,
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
        if self._conversations is None:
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
                self._conversations.append,
                child_task_id,
                "system",
                json.dumps(record, sort_keys=True, default=str),
                kind="system",
                meta={"parent_task_id": parent_task_id},
            )
        except (ConversationStoreError, RuntimeError) as exc:
            raise ConversationAppendError("conversation store append failed") from exc

    def _take_generation_proposals(
        self, task_id: str, generation: int
    ) -> tuple[dict[str, Any], ...]:
        """Detach only one generation's buffered child proposals."""
        entries = self._pending_children.pop(task_id, [])
        selected: list[dict[str, Any]] = []
        remaining: list[tuple[int, dict[str, Any]]] = []
        for entry_generation, proposal in entries:
            if entry_generation == generation:
                selected.append(proposal)
            else:
                remaining.append((entry_generation, proposal))
        if remaining:
            self._pending_children[task_id] = remaining
        return tuple(selected)

    async def _reject_child_proposals(
        self,
        parent_task_id: str,
        proposals: Sequence[dict[str, Any]],
        *,
        reason: str,
        message: str,
    ) -> None:
        """Durably reject proposals that cannot cross a terminal boundary."""
        for proposal in proposals:
            proposal = {**proposal, "request_id": self._next_rid()}
            child_task_id = wire_str(proposal.get("child_task_id"))
            child_kind = wire_str(proposal.get("kind"))
            await self.emit(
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
                await self._record_revision_conversation(
                    outcome="rejected",
                    parent_task_id=parent_task_id,
                    child_task_id=child_task_id,
                    child_kind=child_kind,
                    request_id=wire_str(proposal.get("request_id")),
                    reason=reason,
                    proposal=proposal,
                )

    async def _admit_generation_children(
        self,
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
                await self._admit_child(
                    parent_spec,
                    proposal,
                    parent_envelope,
                    private_integration_base=private_integration_base,
                    rejections=rejections,
                )
            )
        return admitted, rejections

    # -- per-task supervision ------------------------------------------------

    async def _emit_provider_infeasible(self, spec: Mapping[str, Any]) -> None:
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
                await self.emit(
                    "provider_infeasible",
                    task_id=spec.get("task_id"),
                    provider=provider,
                    reason=reason,
                )

    def _reserve_assigned_lane(self, spec: dict[str, Any]) -> None:
        """Reserve the task's already-selected provider lane or raise temporary capacity."""
        if spec.get("_lane_reserved"):
            return
        provider_name = spec.get("assigned_provider")
        if not isinstance(provider_name, str) or not provider_name:
            raise ValueError("assigned provider lane reservation requires a provider")
        lane = self._lanes.get(provider_name)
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
            ensure_lanes(self._lanes, [configured])
            lane = self._lanes[provider_name]
        retry_after_count = 0
        if self._debt_store is not None:
            current = self._debt_store.as_mapping().get(provider_name)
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

    async def _await_reacquire_lane(self, spec: dict[str, Any], deadline: float) -> None:
        """Reacquire a lane released by a suspended parent without exceeding capacity."""
        while True:
            self._lane_changed.clear()
            try:
                self._reserve_assigned_lane(spec)
                return
            except LaneCapacityExhausted as exc:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("provider capacity wait exceeded task wall budget") from exc
                delay = remaining
                if exc.retry_at is not None:
                    delay = min(delay, max(0.001, exc.retry_at - time.time()))
                try:
                    await asyncio.wait_for(self._lane_changed.wait(), timeout=delay)
                except TimeoutError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError(
                            "provider capacity wait exceeded task wall budget"
                        ) from exc

    def _resolve_assignment(self, spec: dict[str, Any]) -> None:
        """Admission-time (provider, model) selection for un-pinned tasks.

        Mutates ``spec`` when it declares ``model_candidates`` and its
        fanout_config has no pinned model (solution C), and books the chosen
        provider's lane +1 in_flight (H1). Supervisor-owned exact/inherit pins
        reserve their already-selected provider through the same lane before
        worker admission. Tasks pre-assigned by ``preassign_lanes`` already
        hold their lane reservation.
        """
        if spec.get("_supervisor_pinned_lane"):
            self._reserve_assigned_lane(spec)
            return
        if self._debt_store is None:
            return
        if resolve_model_candidates(
            spec,
            self._debt_store.as_mapping(),
            self._lanes,
            provider_environment=self._provider_environment,
            oauth_store=self._oauth_store,
        ):
            self._lanes[spec["assigned_provider"]].in_flight += 1
            spec["_lane_reserved"] = True

    async def _await_assignment(self, spec: dict[str, Any], deadline: float) -> None:
        """Queue on actual capacity; wake on release, usage, or a known reset."""
        queued = False
        while True:
            self._lane_changed.clear()
            try:
                self._resolve_assignment(spec)
                return
            except LaneCapacityExhausted as exc:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("provider capacity wait exceeded task wall budget") from exc
                if not queued:
                    await self.emit("task_queued", task_id=spec["task_id"], reason=str(exc))
                    queued = True
                delay = remaining
                if exc.retry_at is not None:
                    delay = min(delay, max(0.001, exc.retry_at - time.time()))
                try:
                    await asyncio.wait_for(self._lane_changed.wait(), timeout=delay)
                except TimeoutError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError(
                            "provider capacity wait exceeded task wall budget"
                        ) from exc

    async def _record_context_checkpoint_conversation(
        self, task_id: str, checkpoint_ref: str, epoch: int
    ) -> None:
        """Append one redacted raw row for every message in an epoch checkpoint."""
        if self._conversations is None:
            return
        try:
            checkpoint = await asyncio.to_thread(
                load_epoch_checkpoint_messages,
                self._session_dir,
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
                    self._conversations.append,
                    task_id,
                    message["role"],
                    message["content"],
                    kind="turn",
                    meta=meta,
                )
            except (ConversationStoreError, RuntimeError) as exc:
                raise ConversationAppendError("conversation store append failed") from exc

    def _capture_child_result(
        self,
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
        parent_task_id = self._child_parent.get(task_id)
        if parent_task_id is None:
            return
        terminal_generation = generation if isinstance(generation, int) else 0
        envelope = self._strict_envelope(spec, dict(msg))
        by_generation = self._child_result_by_generation.setdefault(task_id, {})
        by_generation[terminal_generation] = (envelope, (request_id, generation))
        latest_generation = max(by_generation)
        latest_envelope, latest_meta = by_generation[latest_generation]
        previous = self._child_result_by_task.get(task_id)
        self._child_result_by_task[task_id] = latest_envelope
        self._child_result_meta[task_id] = latest_meta
        siblings = self._child_envelopes.setdefault(parent_task_id, [])
        if previous is not None:
            siblings[:] = [item for item in siblings if item is not previous]
        if latest_envelope not in siblings:
            siblings.append(latest_envelope)

    def _synthetic_child_result(
        self, spec: dict[str, Any], *, cancelled: bool = False
    ) -> dict[str, Any]:
        """Build a bounded terminal envelope when a child has no wire result."""
        task_id = spec["task_id"]
        parent_task_id = self._child_parent.get(task_id, spec.get("parent_task_id"))
        result = self._results.get(task_id)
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

    async def _publish_child_result(self, task_id: str, envelope: dict[str, Any]) -> None:
        """Publish one correlated child result event, first result wins."""
        if task_id in self._child_result_emitted:
            return
        parent_task_id = self._child_parent.get(task_id)
        if parent_task_id is None:
            return
        self._child_result_emitted.add(task_id)
        request_id, generation = self._child_result_meta.get(task_id, (None, None))
        await self.emit(
            "child_result",
            task_id=task_id,
            request_id=request_id,
            generation=generation,
            **bounded_resume_envelope(envelope),
        )

    async def _complete_child(self, spec: dict[str, Any], *, cancelled: bool) -> None:
        """Resolve an admitted child's completion future exactly once."""
        task_id = spec["task_id"]
        if task_id not in self._child_parent:
            return
        result = self._results.get(task_id)
        envelope = self._child_result_by_task.get(task_id)
        # A worker can report success and then fail supervisor-owned integrity
        # or merge checks.  The upward result follows the final supervisor
        # verdict, not the provisional wire status.
        if envelope is None or (
            result is not None
            and result.status != "succeeded"
            and envelope.get("status") == "succeeded"
        ):
            previous = envelope
            envelope = self._synthetic_child_result(spec, cancelled=cancelled)
            self._child_result_by_task[task_id] = envelope
            parent_task_id = self._child_parent[task_id]
            self._child_envelopes[parent_task_id] = [
                item
                for item in self._child_envelopes.get(parent_task_id, ())
                if item is not previous
            ]
            self._child_envelopes[parent_task_id].append(envelope)
            self._child_result_meta.setdefault(task_id, (None, None))
        await self._publish_child_result(task_id, envelope)
        future = self._child_completion.get(task_id)
        if future is not None and not future.done():
            future.set_result(envelope)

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
                await self._emit_provider_infeasible(spec)
                await self.emit("worker_failed", task_id=task_id, reason=reason)
                self._results[task_id] = TaskResult(
                    task_id=task_id, status="failed", exit_code=1, reason=reason
                )
            except InvalidBaseCommitError:
                reason = "invalid_base_commit"
                await self._emit_provider_infeasible(spec)
                await self.emit("worker_failed", task_id=task_id, reason=reason)
                self._results[task_id] = TaskResult(
                    task_id=task_id, status="failed", exit_code=1, reason=reason
                )
            except WorktreeRecoveryError:
                reason = "worktree_recovery_failed"
                await self._emit_provider_infeasible(spec)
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
                await self._emit_provider_infeasible(spec)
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
                    await self._cancel_running_children(task_id)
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
                    await self._reject_child_proposals(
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
                await self._complete_child(spec, cancelled=cancelled)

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
        configured_turns = int(spec.get("max_turns", DEFAULT_MAX_TURNS))

        # Only a durable typed pause record authorizes explicit replay. The
        # event, checkpoint, current task plan, exact branch, generation and
        # workspace hash must all agree before advancing the generation fence.
        pause_record: tuple[str, Mapping[str, Any]] | None = None
        pause_generation: Any = None
        completed_session = False
        events = await asyncio.to_thread(self._store.events_after, 0)
        for event in events:
            if event.get("task_id") == task_id and event.get("kind") in {
                "compaction_paused",
                "task_suspended",
            }:
                payload = event.get("payload")
                pause_record = (event["kind"], payload if isinstance(payload, Mapping) else {})
                pause_generation = event.get("generation")
                completed_session = False
            elif event.get("task_id") == task_id and event.get("kind") == "result":
                payload = event.get("payload")
                if (
                    isinstance(payload, Mapping)
                    and payload.get("status") == "suspended"
                    and payload.get("response_valid") is not False
                    and payload.get("suspension_reason")
                    in {"compaction", "turn_limit", "token_budget", "wall_clock"}
                    and isinstance(payload.get("checkpoint_ref"), str)
                ):
                    pause_record = ("result", payload)
                    pause_generation = event.get("generation")
                    completed_session = False
            elif (
                event.get("kind") == "session_ended"
                and event.get("payload", {}).get("results", {}).get(task_id) == "succeeded"
            ):
                pause_record = None
                pause_generation = None
                completed_session = True
        if pause_record is None and not completed_session:
            checkpoint = self._latest_turn_checkpoint(spec)
            if (
                checkpoint is not None
                and checkpoint[1].get("suspension_reason")
                in {"compaction", "turn_limit", "token_budget", "wall_clock"}
            ):
                pause = dict(checkpoint[1])
                pause["checkpoint_ref"] = checkpoint[0]
                pause_record = ("checkpoint_pause", pause)
                pause_generation = pause.get("generation")
        if pause_record is not None:
            kind, pause = pause_record
            spec["_retain_worktree"] = True
            if not self._context_reuse or not worktree.is_dir():
                raise WorktreeRecoveryError(
                    "durable pause requires its retained workspace and context reuse: "
                    f"{worktree}"
                )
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
            branch_at_pause = pause.get("branch")
            base_at_pause = pause.get("base")
            worktree_at_pause = pause.get("worktree")
            if (
                not isinstance(reason, str)
                or reason not in allowed_reasons
                or (kind == "task_suspended" and pause.get("resumable") is not True)
                or not isinstance(checkpoint_ref, str)
                or not checkpoint_ref
                or type(generation_at_pause) is not int
                or generation_at_pause <= 0
                or type(pause_generation) is not int
                or pause_generation != generation_at_pause
                or (
                    paused_turn is not None
                    and (type(paused_turn) is not int or paused_turn < 0)
                )
                or (
                    kind == "task_suspended"
                    and (
                        branch_at_pause != spec.get("branch")
                        or base_at_pause != spec.get("base_commit")
                        or not isinstance(worktree_at_pause, str)
                        or Path(worktree_at_pause).resolve() != worktree.resolve()
                    )
                )
            ):
                raise WorktreeRecoveryError(
                    f"durable pause coordinates are invalid; worktree retained at {worktree}"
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
                or (
                    checkpoint[1].get("generation") != generation_at_pause
                    and not stale_exhausted
                )
                or (paused_turn is not None and checkpoint[1].get("turn") != paused_turn)
            ):
                raise WorktreeRecoveryError(
                    f"durable pause checkpoint mismatch; worktree retained at {worktree}"
                )
            validated_checkpoint = self._validated_suspended_checkpoint(
                spec,
                cast(str, checkpoint_ref),
                generation_at_pause,
                cast(str, reason),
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
                suspension_reason=None if stale_exhausted else cast(str, reason),
            )
            if resume_payload is None:
                raise WorktreeRecoveryError(
                    f"durable pause checkpoint/workspace mismatch; retained at {worktree}"
                )
            lifecycle_reason = tool_lifecycle_recovery_reason(events, task_id)
            if lifecycle_reason is not None:
                raise WorktreeRecoveryError(
                    f"durable pause has {lifecycle_reason}; worktree retained at {worktree}"
                )
            spec["resume"] = resume_payload
            spec["_fresh_budget_window"] = True
            spec["_budget_window"] = {
                "id": uuid.uuid4().hex,
                "turn_limit": (
                    configured_turns + validated_checkpoint["turn"]
                    if configured_turns > 0
                    else 0
                ),
            }
            generation = await self._reuse_worktree(spec, generation_at_pause + 1)
            spec.pop("_retain_worktree", None)
        else:
            spec["_budget_window"] = {
                "id": uuid.uuid4().hex,
                "turn_limit": configured_turns,
            }
            generation = await self._ensure_worktree(spec)
        if spec.get("_resolver_child"):
            await self._prepare_resolver_worktree(spec)

        # The admission semaphore bounds concurrent worker processes only.  A
        # suspended parent releases it as soon as its generation exits, waits
        # for children without a worker slot, then reacquires it for resume.
        semaphore = self._admission_semaphore
        semaphore_held = False

        async def drive_with_admission_slot(
            handle: WorkerHandle, *, allow_pool: bool
        ) -> _GenOutcome:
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
                    wall_deadline=deadline,
                    wall_admission_deadline=admission_deadline,
                    allow_pool=allow_pool,
                )
            finally:
                if acquired and semaphore is not None:
                    semaphore.release()

        async def finish_wall_timeout(
            detail: str, *, timeout_event_emitted: bool = False
        ) -> None:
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

        try:
            # Provider reservations and worker-process slots are separate.
            # Wait without holding a process slot, then reuse the assignment
            # across generations. Admission waiting is bounded too; the
            # execution window still starts with the first worker generation.
            await self._await_assignment(spec, time.monotonic() + wall_budget)
            await self._emit_provider_infeasible(spec)
            assigned_payload: dict[str, Any] = {
                "task_id": task_id,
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
            restarts = 0
            worker_summary: str | None = None
            resume_payload: dict[str, Any] | None
            # Eval-3 ADOPT: only the first generation may pop the warm pool.
            # Restart generations always spawn a fresh process (a restarted
            # worker must never reuse a pooled process).
            first_generation = True
            while True:
                if deadline is None:
                    admission_deadline = time.monotonic() + wall_budget
                    deadline = admission_deadline + WALL_STOP_GRACE_S
                if deadline - time.monotonic() <= 0:
                    detail = _wall_timeout_detail(
                        wall_budget, cast(float, admission_deadline), restarts
                    )
                    await finish_wall_timeout(detail)
                    return
                handle = WorkerHandle(task_id=task_id, generation=generation)
                self._handles[task_id] = handle
                outcome = await drive_with_admission_slot(handle, allow_pool=first_generation)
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
                    _wall_timeout_detail(
                        wall_budget, cast(float, admission_deadline), restarts
                    )
                    if outcome.timeout_phase == "wall"
                    else None
                )
                generation_reason = (
                    f"wall ({wall_detail})" if wall_detail is not None else outcome.reason
                )
                if outcome.clean:
                    envelope_status = (
                        outcome.envelope.get("status") if outcome.envelope is not None else None
                    )
                    parent_envelope = (
                        dict(self._strict_envelope(spec, cast(dict[str, Any], outcome.envelope)))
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
                        # A pause is publishable only after its full checkpoint,
                        # workspace, and acknowledged tool lifecycle agree.
                        spec["_retain_worktree"] = True
                        envelope = cast(dict[str, Any], outcome.envelope)
                        suspension_reason = cast(str, envelope["suspension_reason"])
                        checkpoint_ref = envelope.get("checkpoint_ref")
                        checkpoint = self._latest_turn_checkpoint(spec)
                        stale_exhausted = (
                            checkpoint is not None
                            and type(checkpoint[1].get("generation")) is int
                            and checkpoint[1]["generation"] < generation
                            and self._checkpoint_is_exhausted_window(
                                checkpoint[1], spec.get("_budget_window")
                            )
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
                            and (
                                "epoch" not in envelope
                                or envelope.get("epoch") == checkpoint[1].get("turn")
                            )
                            and (
                                checkpoint[1].get("generation") == generation
                                or stale_exhausted
                            )
                            and (
                                checkpoint[1].get("suspension_reason") == suspension_reason
                                or (stale_exhausted and suspension_reason == "turn_limit")
                            )
                            and checkpoint[1].get("task") == spec.get("task")
                        )
                        checkpoint_payload = (
                            self._validated_suspended_checkpoint(
                                spec,
                                checkpoint_ref,
                                generation,
                                suspension_reason,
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
                        lifecycle_reason = tool_lifecycle_recovery_reason(
                            lifecycle_events, task_id
                        )
                        if (
                            checkpoint_payload is None
                            or resume_payload is None
                            or lifecycle_reason is not None
                        ):
                            detail = lifecycle_reason or "checkpoint/workspace mismatch"
                            await self._salvage_worktree(spec, generation=generation)
                            self._results[task_id] = TaskResult(
                                task_id=task_id,
                                status="failed",
                                exit_code=1,
                                reason=f"unsafe {suspension_reason} pause ({detail}); "
                                f"worktree retained at {worktree}",
                                restarts=restarts,
                                summary=worker_summary,
                            )
                            return

                        checkpoint_usage = checkpoint_payload.get("usage")
                        tokens_used = (
                            checkpoint_usage.get("total_tokens")
                            if isinstance(checkpoint_usage, dict)
                            else None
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
                        commits_so_far = [
                            cap_utf8(commit, 80)
                            for commit in raw_commits[-MAX_ENVELOPE_ITEMS:]
                        ]
                        salvage_ref = await self._salvage_worktree(
                            spec, generation=generation, include_empty=True
                        )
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
                        await self._reject_child_proposals(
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
                            if isinstance(salvage_ref, str):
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
                        return
                    if envelope_status == "suspended" and not self._context_reuse:
                        # Fail closed: without the flag a suspended verdict is
                        # an unsupported status, never a resume loop.
                        await self._reject_child_proposals(
                            task_id,
                            outcome.proposals,
                            reason="UnsupportedSuspension",
                            message="context reuse is disabled for this parent",
                        )
                        envelope_status = None
                    if envelope_status == "suspended":
                        # Snapshot isolation: the worker owns the suspension
                        # commit; children integrate privately; only the
                        # resumed and verified parent may publish to main.
                        (
                            snapshot_head,
                            snapshot_error,
                        ) = await self._accept_parent_suspension_snapshot(
                            spec, worktree, generation
                        )
                        if snapshot_error is not None or snapshot_head is None:
                            reason = snapshot_error or "parent_snapshot_failed"
                            await self.emit(
                                "worker_failed",
                                task_id=task_id,
                                generation=generation,
                                reason=reason,
                            )
                            await self._reject_child_proposals(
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
                            return
                        leased_lane = (
                            self._lanes.get(spec.get("assigned_provider"))
                            if spec.get("_lane_reserved")
                            else None
                        )
                        release_lane(self._lanes, spec)
                        self._lane_changed.set()
                        child_ids, batch_rejections = await self._admit_generation_children(
                            spec,
                            parent_envelope,
                            outcome.proposals,
                            private_integration_base=snapshot_head,
                        )
                        # Per-batch reflection: when every proposal of this
                        # delegate batch was rejected, the resumed parent gets
                        # one bounded correction naming the reasons and the
                        # applicable remedy. Feedback only — the verdicts and
                        # the emitted events above are unchanged.
                        rejection_feedback = batch_rejection_feedback(
                            len(outcome.proposals), len(child_ids), batch_rejections
                        )
                        remaining = deadline - time.monotonic()
                        if remaining > 0:
                            await self._await_suspend_children(task_id, remaining)
                            remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            detail = _wall_timeout_detail(
                                wall_budget, cast(float, admission_deadline), restarts
                            )
                            reason = f"wall ({detail})"
                            await self.emit(
                                "context_resume_failed",
                                task_id=task_id,
                                generation=generation,
                                reason=reason,
                            )
                            await finish_wall_timeout(detail)
                            return
                        if not await self._assert_parent_join_invariant(
                            spec, child_ids, generation
                        ):
                            await self._reject_child_proposals(
                                task_id,
                                outcome.proposals,
                                reason="ParentJoinInvariantFailed",
                                message=(
                                    "parent worktree was not at the accepted child integration head"
                                ),
                            )
                            self._results[task_id] = TaskResult(
                                task_id=task_id,
                                status="failed",
                                exit_code=1,
                                reason="join_invariant_failed",
                                restarts=restarts,
                                summary=worker_summary,
                            )
                            return
                        resume_payload = self._child_results_for_resume(
                            task_id,
                            child_ids,
                            checkpoint_ref=cast(dict[str, Any], outcome.envelope).get(
                                "checkpoint_ref"
                            ),
                            epoch=cast(dict[str, Any], outcome.envelope).get("epoch"),
                            rejection_feedback=rejection_feedback,
                        )
                        # This critical lifecycle event is the last durable
                        # barrier before the next worker spawn.  A store
                        # failure raises and the resume is not attempted.
                        await self.emit(
                            "context_resume",
                            task_id=task_id,
                            generation=generation,
                            epoch=cast(dict[str, Any], outcome.envelope).get("epoch"),
                            checkpoint_ref=cast(dict[str, Any], outcome.envelope).get(
                                "checkpoint_ref"
                            ),
                            child_count=len(child_ids),
                            workspace_changed=resume_payload["workspace_changed"],
                        )
                        if leased_lane is not None:
                            await self._await_reacquire_lane(spec, deadline)
                        spec["resume"] = resume_payload
                        spec.pop("context_fork", None)
                        continue
                    if envelope_status != "succeeded":
                        failure_reason = (
                            outcome.reason
                            or envelope_text(sanitized_envelope, "failure_reason")
                            or "worker_verdict_failed"
                        )
                        await self._reject_child_proposals(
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
                        return
                    head: str | None = None
                    integrity = await self._worker_success_integrity(spec, worktree)
                    if integrity is None or integrity == "worker_tree_dirty":
                        head = await self._git_stdout(
                            worktree, "rev-parse", "--verify", "HEAD^{commit}", check=False
                        )
                        if head is None:
                            integrity = "worker_head_failed"
                    if (
                        integrity == "worker_tree_dirty"
                        and head is not None
                        and success_invariant_violation(
                            spec,
                            cast(dict[str, Any], outcome.envelope),
                            head,
                        )
                    ):
                        integrity = "success invariant violated"
                        spec["_defer_cleanup"] = True
                    if integrity is not None:
                        await self.emit(
                            "worker_failed",
                            task_id=task_id,
                            generation=generation,
                            reason=integrity,
                        )
                        await self._reject_child_proposals(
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
                    if success_invariant_violation(
                        spec,
                        cast(dict[str, Any], outcome.envelope),
                        cast(str, head),
                    ):
                        spec["_defer_cleanup"] = True
                        reason = "success invariant violated"
                        await self.emit(
                            "worker_failed",
                            task_id=task_id,
                            generation=generation,
                            reason=reason,
                        )
                        await self._reject_child_proposals(
                            task_id,
                            outcome.proposals,
                            reason="ParentIntegrityFailed",
                            message="parent success was rejected by supervisor integrity checks",
                        )
                        self._results[task_id] = TaskResult(
                            task_id=task_id,
                            status="failed",
                            exit_code=1,
                            reason=reason,
                            restarts=restarts,
                            summary=worker_summary,
                        )
                        return
                    if spec.get("_resolver_child"):
                        # The parent task owns publication ordering for a
                        # resolver.  Keep this clean, committed branch alive
                        # until _resolve_merge_conflict has checked the join
                        # invariant immediately before publishing it.
                        spec["_retain_worktree"] = True
                        await self._reject_child_proposals(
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
                        await self._admit_generation_children(
                            spec,
                            parent_envelope,
                            outcome.proposals,
                        )
                        if spec.get("parent_task_id") is not None:
                            self._capture_child_result(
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
                            merge_sha=None,
                            restarts=restarts,
                            summary=worker_summary,
                        )
                        return
                    merged = await self._merge_task(spec, handle)
                    if merged is None:
                        conflict = self._merge_conflicts.get(task_id)
                        if conflict is not None:
                            merged = await self._resolve_merge_conflict(
                                spec,
                                handle,
                                conflict,
                                sanitized_envelope,
                                sanitized_envelope,
                            )
                    if merged is not None:
                        spec["base_commit"] = merged
                        spec["_base_is_published"] = True
                        await self._admit_generation_children(
                            spec,
                            parent_envelope,
                            outcome.proposals,
                        )
                        if spec.get("parent_task_id") is not None:
                            self._capture_child_result(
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
                            merge_sha=merged,
                            restarts=restarts,
                            summary=worker_summary,
                        )
                    else:
                        await self._reject_child_proposals(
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
                    return
                if outcome.fatal:
                    await self._reject_child_proposals(
                        task_id,
                        outcome.proposals,
                        reason="ParentResultRejected",
                        message="parent generation failed before a usable terminal result",
                    )
                    if outcome.timeout_phase == "wall":
                        await finish_wall_timeout(
                            wall_detail or "admission deadline expired before spawn"
                        )
                        return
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
                    return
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
                    # H is the hard stop: retain and expose whatever survived,
                    # but never turn an incomplete action into a replay claim.
                    await finish_wall_timeout(
                        wall_detail or "hard deadline expired",
                        timeout_event_emitted=True,
                    )
                    return
                if restarts >= max_restarts:
                    await self.emit(
                        "worker_failed",
                        task_id=task_id,
                        generation=generation,
                        restarts=restarts,
                        max_restarts=max_restarts,
                        reason=reason,
                    )
                    await self._reject_child_proposals(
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
                    return
                lifecycle_events = await asyncio.to_thread(self._store.events_after, 0)
                lifecycle_reason = tool_lifecycle_recovery_reason(lifecycle_events, task_id)
                if lifecycle_reason is not None:
                    await self.emit(
                        "worker_failed",
                        task_id=task_id,
                        generation=generation,
                        reason=lifecycle_reason,
                    )
                    await self._reject_child_proposals(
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
                    return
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
                # Backoff consumes the original admission window. Never let
                # an automatic restart turn it into a fresh provider budget.
                await asyncio.sleep(delay)
                if admission_deadline is None:
                    raise RuntimeError("automatic restart lost the task admission deadline")
                if admission_deadline <= time.monotonic():
                    detail = _wall_timeout_detail(
                        wall_budget, admission_deadline, restarts
                    )
                    await finish_wall_timeout(detail)
                    return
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
                    await self._prepare_resolver_worktree(spec)
        finally:
            if semaphore is not None and semaphore_held:
                semaphore.release()

    # -- warm worker pool (eval-3 ADOPT) ------------------------------------

    def _pool_pop(self, cmd: list[str], env: dict[str, str]) -> asyncio.subprocess.Process | None:
        """Return a matching live pooled process, or ``None`` to spawn fresh.

        Matching requires the exact spawn command and the task env modulo the
        per-task overrides (``pool_env_key``): a pooled worker's env is fixed
        at spawn, so a rebind is only valid when the new task's env is
        identical on every key the worker can observe. Entries whose process
        died while idle are dropped silently. Synchronous (no awaits) so
        concurrent supervise tasks never pop the same process.
        """
        if not self._pool:
            return None
        want_cmd = tuple(cmd)
        want_env = pool_env_key(env)
        for index in range(len(self._pool) - 1, -1, -1):
            entry = self._pool[index]
            if entry.cmd != want_cmd or entry.env_key != want_env:
                continue
            if entry.proc.returncode is not None:
                self._pool.pop(index)
                continue
            self._pool.pop(index)
            return entry.proc
        return None

    async def _pool_return(
        self, proc: asyncio.subprocess.Process, cmd: list[str], env: dict[str, str]
    ) -> None:
        """Return a live reuse-ready process to the warm pool, or kill it.

        The process is pooled only when the pool is enabled, not full, and
        the process is still alive; otherwise it is killed and reaped as a
        fresh spawn would be. Dead idle entries are dropped silently.
        """
        if self._warm_pool_size <= 0 or proc.returncode is not None:
            await self._kill_pooled(proc)
            return
        self._pool = [entry for entry in self._pool if entry.proc.returncode is None]
        if len(self._pool) >= self._warm_pool_size:
            await self._kill_pooled(proc)
            return
        self._pool.append(_PooledWorker(proc=proc, cmd=tuple(cmd), env_key=pool_env_key(env)))

    @staticmethod
    async def _kill_pooled(proc: asyncio.subprocess.Process) -> None:
        """Kill one pooled process and reap it (no zombies left behind)."""
        await _kill_worker(proc)
        try:
            await asyncio.wait_for(proc.wait(), WORKER_EXIT_WAIT_S)
        except (TimeoutError, asyncio.CancelledError):
            pass

    async def _report_outbound_message_too_long(self, task_id: str, generation: int) -> None:
        await self.emit(
            "protocol",
            task_id=task_id,
            generation=generation,
            error_type="OUTBOUND_MESSAGE_TOO_LONG",
            note="outbound message exceeds MAX_LINE_BYTES",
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
        init_rid = self._next_rid()
        loop_now = time.monotonic()
        if wall_admission_deadline is None and wall_hard_deadline is None:
            if (
                type(remaining_wall_budget) not in (int, float)
                or not math.isfinite(remaining_wall_budget)
                or remaining_wall_budget <= 0
            ):
                raise ValueError("standalone worker init requires a positive wall budget")
            wall_admission_deadline = loop_now + remaining_wall_budget
            wall_hard_deadline = wall_admission_deadline + WALL_STOP_GRACE_S
        elif (
            wall_admission_deadline is None
            or wall_hard_deadline is None
            or remaining_wall_budget is not None
        ):
            raise ValueError("wall admission and hard deadlines must be supplied together")
        if (
            type(wall_admission_deadline) not in (int, float)
            or not math.isfinite(wall_admission_deadline)
            or type(wall_hard_deadline) not in (int, float)
            or not math.isfinite(wall_hard_deadline)
            or wall_admission_deadline <= loop_now
            or wall_hard_deadline != wall_admission_deadline + WALL_STOP_GRACE_S
        ):
            raise ValueError("worker init wall deadlines are invalid")
        remaining_wall_budget = wall_admission_deadline - loop_now
        epoch_now = time.time()
        init_msg: dict[str, Any] = {
            "type": "init",
            "request_id": init_rid,
            "task_id": task_id,
            "proto": PROTO,
            "generation": generation,
            "worktree": str(worktree),
            "base_commit": spec["base_commit"],
            "spec": spec.get("task", ""),
            "max_turns": int(spec.get("max_turns", DEFAULT_MAX_TURNS)),
            "max_tokens": int(spec.get("max_tokens", DEFAULT_MAX_TOKENS)),
            "heartbeat": {"interval_s": heartbeat_interval, "timeout_s": heartbeat_timeout},
            "budget": {
                "max_wall_s": max(0.0, remaining_wall_budget),
                "wall_admission_deadline": epoch_now
                + (wall_admission_deadline - loop_now),
                "wall_hard_deadline": epoch_now + (wall_hard_deadline - loop_now),
                "max_restarts": DEFAULT_MAX_RESTARTS,
            },
            "permissions": {"shell": True, "network": False},
            "provider_env_keys": list(spec.get("provider_env_keys", ())),
            "authorized_providers": list(spec.get("authorized_providers", ())),
            "authorized_providers_explicit": bool(spec.get("authorized_providers_explicit")),
            "fresh_budget_window": spec.get("_fresh_budget_window") is True,
        }
        budget_window = spec.get("_budget_window")
        if isinstance(budget_window, dict):
            init_msg["budget_window"] = dict(budget_window)
        if spec.get("prompt_policy") is not None:
            init_msg["prompt_policy"] = spec["prompt_policy"]
        if isinstance(spec.get("requirements"), dict) and spec["requirements"]:
            # Keep the validated task contract on the worker init message; the
            # worker owns the live Diffundo instance and must rebuild the same
            # hard request fields for every provider call.
            init_msg["requirements"] = dict(spec["requirements"])
        if self._debt_store is not None:
            debt = self._debt_store.as_mapping()
            if debt:
                worker_debt: dict[str, dict[str, Any]] = {}
                for name, entry in debt.items():
                    values: dict[str, Any] = {
                        "requests": entry.requests,
                        "cache_hit_count": entry.cache_hit_count,
                        "latency_total_s": entry.latency_total_s,
                        "latency_count": entry.latency_count,
                        "last_seen": entry.last_seen,
                    }
                    if entry.retry_at is not None:
                        values["retry_at"] = entry.retry_at
                    if entry.disable_reason is not None:
                        values["disable_reason"] = entry.disable_reason
                        if entry.disable_at is not None:
                            values["disable_at"] = entry.disable_at
                    worker_debt[name] = values
                init_msg["debt"] = worker_debt
        if self._warm_pool_size > 0:
            # Eval-3 ADOPT opt-in: the worker stays alive after its task and
            # accepts a rebind init instead of exiting. 0 disables the pool
            # and keeps the single-init worker behavior unchanged.
            init_msg["worker_reuse"] = True
        if spec.get("fanout_config") is not None:
            init_msg["fanout_config"] = spec["fanout_config"]
            init_msg["provider_env_keys"] = sorted(provider_env_keys(spec))
        required_context_mode = spec.get("_required_context_mode")
        if required_context_mode is not None:
            init_msg["required_context_mode"] = required_context_mode
        if isinstance(spec.get("assigned_provider"), str):
            # Admission balancing (solution C): the worker presets Diffundo's
            # sticky primary from this value instead of the seeded first pick.
            init_msg["assigned_provider"] = spec["assigned_provider"]
        if self._context_reuse:
            init_msg["context_reuse"] = True
            init_msg["rolling_compact"] = True
        for name in (
            "max_transcript_chars",
            "rolling_compact",
            "rolling_compact_threshold_high",
            "cast_policy",
        ):
            if name in spec:
                init_msg[name] = spec[name]
        if isinstance(spec.get("context_fork"), dict):
            init_msg["context_fork"] = spec["context_fork"]
        if isinstance(spec.get("summary_trunk_ref"), str):
            init_msg["summary_trunk_ref"] = spec["summary_trunk_ref"]
        if isinstance(spec.get("resume"), dict):
            init_msg["resume"] = spec["resume"]
        if spec.get("_resolver_child"):
            init_msg["resolver_child"] = True
            init_msg["resolver_write_authority"] = {
                "worktree": str(worktree),
                "branch": spec["branch"],
            }
        return init_rid, init_msg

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
    ) -> _GenerationState | _GenOutcome:
        task_id = spec["task_id"]
        worktree = Path(spec["worktree_path"])
        generation = handle.generation
        loop = asyncio.get_running_loop()
        if wall_deadline is None and wall_admission_deadline is None:
            absolute_admission_deadline = loop.time() + wall_budget
            absolute_wall_deadline = absolute_admission_deadline + WALL_STOP_GRACE_S
        elif wall_deadline is None or wall_admission_deadline is None:
            raise ValueError("wall admission and hard deadlines must be supplied together")
        else:
            absolute_admission_deadline = wall_admission_deadline
            absolute_wall_deadline = wall_deadline
        if (
            not math.isfinite(absolute_admission_deadline)
            or not math.isfinite(absolute_wall_deadline)
            or absolute_wall_deadline != absolute_admission_deadline + WALL_STOP_GRACE_S
        ):
            raise ValueError("worker generation wall deadlines are invalid")
        remaining_wall_budget = absolute_admission_deadline - loop.time()
        if absolute_wall_deadline <= loop.time():
            return _GenOutcome(
                clean=False,
                fatal=True,
                reason="wall budget exhausted",
                timeout_phase="wall",
            )
        if remaining_wall_budget <= 0:
            return _GenOutcome(
                clean=False,
                fatal=True,
                reason="wall admission deadline exhausted",
                timeout_phase="wall",
            )
        cmd = self._worker_command(spec)
        env = self._worker_env(spec, generation)
        # Proposals are tagged with this generation and returned with its
        # outcome. They are admitted only by _supervise after the appropriate
        # parent verdict; a restart can therefore never consume stale input.
        init_rid, init_msg = self._build_generation_init_message(
            spec,
            worktree,
            task_id,
            generation,
            heartbeat_interval,
            heartbeat_timeout,
            wall_admission_deadline=absolute_admission_deadline,
            wall_hard_deadline=absolute_wall_deadline,
        )
        if encode_message(init_msg) is None:
            await self._report_outbound_message_too_long(task_id, generation)
            return _GenOutcome(
                clean=False,
                fatal=True,
                reason=OUTBOUND_MESSAGE_TOO_LONG,
            )

        # Eval-3 ADOPT warm pool: the first generation of a task may pop a
        # matching idle worker instead of spawning. Restart generations pass
        # allow_pool=False and always spawn fresh: a restarted task must
        # never reuse a pooled process (it may have run the same task).
        pooled = self._pool_pop(cmd, env) if allow_pool else None
        if pooled is not None:
            await self.emit("worker_reused", task_id=task_id, generation=generation, pid=pooled.pid)
        if pooled is None:
            # Record which provider credential NAMES the worker env carries —
            # never values. A cascade fallback failing with AUTH_ERROR for a
            # name absent here is a supervisor injection defect, not a
            # provider outage; without this the delivery hop is unauditable.
            await self.emit(
                "spawned",
                task_id=task_id,
                generation=generation,
                worker=" ".join(cmd),
                provider_env_keys=sorted(
                    key for key in env if key.startswith("CAMBIUM_PROVIDER_") and env[key]
                ),
            )
        try:
            if pooled is not None:
                proc = pooled
            else:
                proc = await asyncio.create_subprocess_exec(
                    *cmd,
                    stdin=asyncio.subprocess.PIPE,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                    limit=WORKER_STDIN_LIMIT,
                    cwd=str(worktree),
                    env=env,
                    start_new_session=True,
                    pass_fds=(),
                    close_fds=True,
                )
        except (FileNotFoundError, OSError, PermissionError) as exc:
            return _GenOutcome(clean=False, fatal=True, reason=f"spawn failed: {exc}")
        handle.proc = proc
        handle.state = "SPAWNING"
        if self._context_reuse and task_id not in self._task_epochs:
            descriptor = spec.get("context_fork")
            if isinstance(descriptor, Mapping):
                imported_epoch = imported_context_epoch(self._session_dir, descriptor)
                if imported_epoch is not None:
                    self._task_epochs[task_id] = imported_epoch
        return _GenerationState(
            task_id=task_id,
            spec=spec,
            handle=handle,
            worktree=worktree,
            generation=generation,
            loop=loop,
            wall_admission_deadline=absolute_admission_deadline,
            wall_deadline=absolute_wall_deadline,
            cmd=cmd,
            env=env,
            init_rid=init_rid,
            init_msg=init_msg,
            proc=proc,
            messages=asyncio.Queue(maxsize=WORKER_STDOUT_QUEUE_MAXSIZE),
            heartbeat_timeout=heartbeat_timeout,
        )

    async def _read_generation_stdout(
        self, state: _GenerationState, stdout: asyncio.StreamReader
    ) -> None:
        proc = state.proc
        try:
            async for raw in stdout:
                line = raw.decode("utf-8", "replace").rstrip("\n")
                if not line.strip():
                    continue
                try:
                    msg = json.loads(line)
                except json.JSONDecodeError as exc:
                    state.parse_errors += 1
                    await self.emit(
                        "parse_error",
                        task_id=state.task_id,
                        generation=state.generation,
                        message=str(exc)[:256],
                    )
                    if state.parse_errors > MAX_PARSE_ERRORS:
                        try:
                            os.killpg(proc.pid, signal.SIGKILL)
                        except (ProcessLookupError, PermissionError, OSError):
                            pass
                    continue
                if not isinstance(msg, dict):
                    # A valid JSON line that is not an object cannot be a
                    # protocol message; count and skip it up to the same
                    # bound as unparseable lines (agents.md boundary
                    # invariants: framing never fails supervision on
                    # non-object JSON).
                    state.parse_errors += 1
                    await self.emit(
                        "parse_error",
                        task_id=state.task_id,
                        generation=state.generation,
                        message="valid JSON line is not an object",
                    )
                    if state.parse_errors > MAX_PARSE_ERRORS:
                        try:
                            os.killpg(proc.pid, signal.SIGKILL)
                        except (ProcessLookupError, PermissionError, OSError):
                            pass
                    continue
                await state.messages.put(msg)
        except (ValueError, asyncio.LimitOverrunError) as exc:
            state.message_too_long = True
            await self.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                note="MessageTooLong",
                message=str(exc)[:256],
            )
            await _kill_worker(proc)
        finally:
            current = asyncio.current_task()
            if current is None or not current.cancelling():
                await state.messages.put(None)

    async def _read_generation_stderr(
        self, state: _GenerationState, stderr: asyncio.StreamReader
    ) -> None:
        async for raw in stderr:
            line = raw.decode("utf-8", "replace").rstrip("\n")
            if line.strip():
                state.stderr_tail = line[:512]
                await self.emit(
                    "log",
                    task_id=state.task_id,
                    generation=state.generation,
                    stream="stderr",
                    message=line[:512],
                )

    async def _start_generation(self, state: _GenerationState, ready_timeout: float) -> None:
        stdout = cast(asyncio.StreamReader, state.proc.stdout)
        stderr = cast(asyncio.StreamReader, state.proc.stderr)
        state.stdout_task = asyncio.create_task(self._read_generation_stdout(state, stdout))
        state.stderr_task = asyncio.create_task(self._read_generation_stderr(state, stderr))
        await self.emit(
            "init",
            task_id=state.task_id,
            request_id=state.init_rid,
            generation=state.generation,
        )
        init_written = await _write_json(
            state.proc,
            state.init_msg,
            deadline=_stdin_deadline(state.wall_deadline),
        )
        state.phase = "ready"
        state.ready_deadline = (
            state.loop.time() + ready_timeout if init_written else state.loop.time()
        )
        state.timeout_phase = "stdin" if not init_written else None

    async def _cancel_generation(self, state: _GenerationState) -> None:
        cancel_msg = {
            "type": "cancel",
            "request_id": self._next_rid(),
            "reason": state.timeout_phase or "timeout",
        }
        try:
            if encode_message(cancel_msg) is None:
                await self._report_outbound_message_too_long(state.task_id, state.generation)
            else:
                await _write_json(
                    state.proc,
                    cancel_msg,
                    deadline=_stdin_deadline(state.wall_deadline),
                )
        except (
            OSError,
            subprocess.SubprocessError,
            TimeoutError,
            TypeError,
            ValueError,
        ) as exc:
            print(f"cambium: cancel message error: {exc}", file=sys.stderr)
        await _kill_worker(state.proc)

    async def _probe_after_eof(self, state: _GenerationState) -> bool:
        """Require one exact pong before treating an EOF survivor as live."""
        if state.proc.returncode is not None:
            return False
        pong_rid = self._next_rid()
        pong_deadline = min(state.wall_deadline, state.loop.time() + PONG_DEADLINE_S)
        ping_msg = {
            "type": "ping",
            "request_id": pong_rid,
            "task_id": state.task_id,
            "generation": state.generation,
        }
        await self.emit(
            "ping",
            task_id=state.task_id,
            generation=state.generation,
            request_id=pong_rid,
        )
        if encode_message(ping_msg) is None:
            state.protocol_failure = OUTBOUND_MESSAGE_TOO_LONG
            await self._report_outbound_message_too_long(state.task_id, state.generation)
            await _kill_worker(state.proc)
            return False
        if not await _write_json(
            state.proc,
            ping_msg,
            deadline=pong_deadline,
        ):
            state.timeout_phase = "pong"
            await self.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                note="missing correlated pong after EOF",
                expected=pong_rid,
            )
            return False
        while state.loop.time() < pong_deadline:
            remaining = pong_deadline - state.loop.time()
            try:
                response = await asyncio.wait_for(state.messages.get(), remaining)
            except TimeoutError:
                break
            if response is None:
                break
            if protocol_version_mismatch(response):
                state.protocol_failure = "PROTO_VERSION_MISMATCH"
                await self.emit(
                    "protocol",
                    task_id=state.task_id,
                    generation=state.generation,
                    error_type=state.protocol_failure,
                    expected=PROTO,
                    got=response.get("proto"),
                )
                return False
            if response.get("type") != "pong":
                await self.emit(
                    "protocol",
                    task_id=state.task_id,
                    generation=state.generation,
                    note="unexpected message during EOF pong probe",
                    type=response.get("type"),
                )
                continue
            if response.get("request_id") != pong_rid:
                await self.emit(
                    "protocol",
                    task_id=state.task_id,
                    generation=state.generation,
                    note="pong request_id mismatch",
                    expected=pong_rid,
                    got=response.get("request_id"),
                )
                continue
            if claimed_identity_mismatch(response, state.task_id, state.generation) is not None:
                await self.emit(
                    "protocol",
                    task_id=state.task_id,
                    generation=state.generation,
                    note="pong rejected: identity mismatch",
                )
                continue
            await self.emit(
                "pong",
                task_id=state.task_id,
                generation=state.generation,
                request_id=pong_rid,
            )
            return True
        state.timeout_phase = "pong"
        await self.emit(
            "protocol",
            task_id=state.task_id,
            generation=state.generation,
            note="missing correlated pong after EOF",
            expected=pong_rid,
        )
        return False

    async def _handle_generation_eof(self, state: _GenerationState) -> None:
        # A worker can crash or be cancelled after sending a valid prefix but
        # before its final marker/result. Flush that prefix so replay exposes
        # it with ``complete=False``.
        if getattr(state, "response_next_index", 0) > 0 and not getattr(
            state, "response_flushed", False
        ):
            await self._flush_response_chunks(state)
        # Stream EOF can race the child watcher. Give an actually exited child
        # one short scheduling window to publish its return code; reserve the
        # expensive EOF grace/probe for the exceptional case where stdout
        # closed but the process is still alive.
        if state.proc.returncode is None:
            try:
                await asyncio.wait_for(state.proc.wait(), 0.05)
            except TimeoutError:
                pass
        if state.proc.returncode is not None:
            return
        await self.emit(
            "log",
            task_id=state.task_id,
            generation=state.generation,
            message="stdout EOF; grace then poll",
        )
        await asyncio.sleep(min(EOF_GRACE_S, max(0.0, state.wall_deadline - state.loop.time())))
        if state.proc.returncode is None:
            probe_ok = await self._probe_after_eof(state)
            if probe_ok:
                try:
                    await asyncio.wait_for(
                        state.proc.wait(),
                        min(EOF_GRACE_S, max(0.0, state.wall_deadline - state.loop.time())),
                    )
                except TimeoutError:
                    await self.emit(
                        "log",
                        task_id=state.task_id,
                        generation=state.generation,
                        message="EOF survivor did not exit after correlated pong",
                    )
                    await _kill_worker(state.proc)
            else:
                await self.emit(
                    "log",
                    task_id=state.task_id,
                    generation=state.generation,
                    message="EOF survivor has no correlated pong; killing process group",
                )
                await _kill_worker(state.proc)

    async def _check_generation_deadline(self, state: _GenerationState) -> bool:
        now = state.loop.time()
        if now >= state.wall_deadline:
            state.timeout_phase = "wall"
            await self._cancel_generation(state)
            return True
        if state.phase == "ready" and now >= state.ready_deadline:
            if state.timeout_phase is None:
                state.timeout_phase = "ready"
            await self._cancel_generation(state)
            return True
        if state.phase == "terminal" and now >= state.terminal_deadline:
            state.timeout_phase = "terminal"
            await self._cancel_generation(state)
            return True
        if (
            state.phase == "run"
            and state.last_heartbeat is not None
            and now - state.last_heartbeat > state.heartbeat_timeout
        ):
            state.timeout_phase = "heartbeat"
            await self._cancel_generation(state)
            return True
        return False

    def _generation_next_deadline(self, state: _GenerationState) -> float:
        next_deadline = state.wall_deadline
        if state.phase == "ready":
            next_deadline = min(next_deadline, state.ready_deadline)
        if state.phase == "terminal":
            next_deadline = min(next_deadline, state.terminal_deadline)
        if state.phase == "run" and state.last_heartbeat is not None:
            next_deadline = min(next_deadline, state.last_heartbeat + state.heartbeat_timeout)
        return next_deadline

    async def _handle_ready_message(self, state: _GenerationState, msg: dict[str, Any]) -> bool:
        if msg.get("request_id") != state.init_rid:
            state.protocol_reason = "ready_request_id_mismatch"
            await self.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                request_id=msg.get("request_id"),
                code=PROTO_UNKNOWN_REQUEST_ID,
                note="ready request_id mismatch",
                expected=state.init_rid,
                got=msg.get("request_id"),
            )
            await _kill_worker(state.proc)
            return True
        if claimed_identity_mismatch(msg, state.task_id, state.generation) is not None:
            state.protocol_reason = "ready_identity_mismatch"
            await self.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                request_id=msg.get("request_id"),
                note="ready identity mismatch",
                expected_task_id=state.task_id,
                expected_generation=state.generation,
            )
            await _kill_worker(state.proc)
            return True
        if state.phase != "ready":
            state.protocol_reason = "duplicate_ready"
            await self.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                request_id=msg.get("request_id"),
                note="ready received outside ready phase",
            )
            await _kill_worker(state.proc)
            return True
        state.phase = "run"
        state.last_heartbeat = state.loop.time()
        state.handle.state = "RUNNING"
        await self.emit(
            "ready",
            task_id=state.task_id,
            request_id=msg.get("request_id"),
            generation=state.generation,
            pid=msg.get("pid"),
            proto=msg.get("proto"),
        )
        state.run_rid = self._next_rid()
        payload = self._run_payload(
            state.spec,
            max(0.0, state.wall_admission_deadline - state.loop.time()),
            state.generation,
        )
        run_msg = {
            "type": "run_task",
            "request_id": state.run_rid,
            "task_id": state.task_id,
            **payload,
        }
        if encode_message(run_msg) is None:
            state.protocol_failure = OUTBOUND_MESSAGE_TOO_LONG
            await self._report_outbound_message_too_long(state.task_id, state.generation)
            await _kill_worker(state.proc)
            return True
        if not await _write_json(
            state.proc,
            run_msg,
            deadline=_stdin_deadline(state.wall_deadline),
        ):
            state.timeout_phase = "stdin"
            await self.emit("protocol", task_id=state.task_id, note="run_task write failed")
            await _kill_worker(state.proc)
            return True
        await self.emit(
            "run_task",
            task_id=state.task_id,
            request_id=state.run_rid,
            generation=state.generation,
        )
        return False

    async def _reject_response_chunk(
        self, state: _GenerationState, note: str, *, kill: bool = True, **payload: Any
    ) -> bool:
        """Reject a response chunk and fail the generation closed."""
        state.protocol_failure = (
            getattr(state, "protocol_failure", None) or "INVALID_RESPONSE_CHUNK"
        )
        await self.emit(
            "protocol",
            task_id=state.task_id,
            generation=state.generation,
            note=note,
            **payload,
        )
        proc = getattr(state, "proc", None)
        if kill and proc is not None:
            await _kill_worker(proc)
        return True

    async def _handle_response_chunk_message(
        self, state: _GenerationState, msg: dict[str, Any]
    ) -> bool:
        """Validate and buffer one contiguous finish-response chunk.

        Chunks stay inside the supervisor until the final marker arrives; the
        complete response is then persisted and sent to observers.
        """
        ensure_response_state(state)
        if (
            getattr(state, "protocol_failure", None) is not None
            or getattr(state, "envelope", None) is not None
        ):
            return await self._reject_response_chunk(
                state, "response_chunk rejected: generation is already terminal"
            )
        parsed = response_chunk_values(msg, state.task_id, state.generation, state.run_rid)
        if isinstance(parsed, str):
            return await self._reject_response_chunk(
                state,
                f"response_chunk rejected: {parsed}",
                expected_request_id=state.run_rid,
                got_request_id=msg.get("request_id"),
            )
        index, text, final = parsed
        previous = state.response_chunks.get(index)
        if index < state.response_next_index:
            if previous == (text, final):
                await self.emit(
                    "protocol",
                    task_id=state.task_id,
                    generation=state.generation,
                    request_id=state.run_rid,
                    note="duplicate response_chunk ignored",
                    chunk_index=index,
                )
                return False
            return await self._reject_response_chunk(
                state,
                "response_chunk rejected: conflicting duplicate",
                chunk_index=index,
            )
        if index != state.response_next_index:
            return await self._reject_response_chunk(
                state,
                "response_chunk rejected: sequence gap",
                expected_chunk_index=state.response_next_index,
                got_chunk_index=index,
            )
        if state.response_final_index is not None:
            return await self._reject_response_chunk(
                state,
                "response_chunk rejected: chunk follows final",
                chunk_index=index,
            )
        chunk_bytes = len(text.encode("utf-8"))
        if state.response_bytes + chunk_bytes > MAX_RESPONSE_TOTAL_BYTES:
            return await self._reject_response_chunk(
                state,
                "response_chunk rejected: generation response resource limit",
                response_bytes=state.response_bytes + chunk_bytes,
                limit=MAX_RESPONSE_TOTAL_BYTES,
            )
        session_bytes = getattr(self, "_response_session_bytes", 0)
        if type(session_bytes) is not int or session_bytes < 0:
            session_bytes = 0
        if session_bytes + chunk_bytes > MAX_RESPONSE_SESSION_BYTES:
            return await self._reject_response_chunk(
                state,
                "response_chunk rejected: session response resource limit",
                session_response_bytes=session_bytes + chunk_bytes,
                limit=MAX_RESPONSE_SESSION_BYTES,
            )
        state.response_chunks[index] = (text, final)
        state.response_next_index += 1
        state.response_bytes += chunk_bytes
        if final:
            state.response_final_index = index
        self._response_session_bytes = session_bytes + chunk_bytes
        if final and await self._flush_response_chunks(state):
            return True
        return False

    async def _flush_response_chunks(self, state: _GenerationState) -> bool:
        """Durably publish the validated response prefix.

        The buffer is bounded by ``MAX_RESPONSE_TOTAL_BYTES`` before this
        helper runs. If a critical append fails, the helper
        stops before a terminal envelope can be accepted; any already durable
        chunks form a safe replay prefix.
        """
        ensure_response_state(state)
        if state.response_flushed:
            return False
        if state.response_next_index <= 0:
            return False
        raw = "".join(state.response_chunks[index][0] for index in range(state.response_next_index))
        try:
            durable_chunks = split_response_chunks(
                raw,
                total_limit=MAX_RESPONSE_DURABLE_TOTAL_BYTES,
                max_chunks=MAX_RESPONSE_DURABLE_CHUNKS,
            )
        except (TypeError, ValueError, UnicodeError) as exc:
            return await self._reject_response_chunk(
                state, f"response rejected: chunking failed ({exc})"
            )
        durable_bytes = len(raw.encode("utf-8"))
        raw_complete = state.response_final_index == state.response_next_index - 1
        durable_session_bytes = getattr(self, "_response_session_durable_bytes", 0)
        if type(durable_session_bytes) is not int or durable_session_bytes < 0:
            durable_session_bytes = 0
        if durable_session_bytes + durable_bytes > MAX_RESPONSE_DURABLE_SESSION_BYTES:
            return await self._reject_response_chunk(
                state,
                "response rejected: durable session response resource limit",
                session_response_bytes=durable_session_bytes + durable_bytes,
                limit=MAX_RESPONSE_DURABLE_SESSION_BYTES,
            )
        self._response_session_durable_bytes = durable_session_bytes + durable_bytes
        state.response_durable_chunks = {
            index: (chunk, raw_complete and index == len(durable_chunks) - 1)
            for index, chunk in enumerate(durable_chunks)
        }
        state.response_durable_bytes = durable_bytes
        state.response_durable_final_index = len(durable_chunks) - 1 if durable_chunks else None
        start = state.response_durable_next_index
        for index in range(start, len(durable_chunks)):
            chunk, final = state.response_durable_chunks[index]
            await self.emit(
                "response_chunk",
                task_id=state.task_id,
                request_id=state.run_rid,
                generation=state.generation,
                chunk_index=index,
                text=chunk,
                final=final,
            )

            state.response_durable_next_index = index + 1
        state.response_flushed = True
        return False

    @staticmethod
    def _response_completion_error(state: _GenerationState, status: Any) -> str | None:
        """Return a terminal response completeness error, if one exists."""
        ensure_response_state(state)
        if status != "succeeded":
            return None
        chunk_count = getattr(state, "response_expected_count", None)
        response_bytes = getattr(state, "response_expected_bytes", None)
        chunk_total = getattr(state, "response_next_index", 0)
        if chunk_total == 0 and chunk_count is None and response_bytes is None:
            # A worker may legitimately finish without a user-facing response
            # (for example, a bounded custom worker used by a non-TUI caller).
            return None
        if type(chunk_count) is not int or type(response_bytes) is not int:
            return "response metadata missing"
        if chunk_count < 0 or chunk_count > MAX_RESPONSE_CHUNKS:
            return "response_chunk_count out of range"
        if response_bytes < 0 or response_bytes > MAX_RESPONSE_TOTAL_BYTES:
            return "response_bytes out of range"
        if chunk_count != chunk_total:
            return "response chunk count mismatch"
        if response_bytes != getattr(state, "response_bytes", 0):
            return "response byte count mismatch"
        final_index = getattr(state, "response_final_index", None)
        if chunk_count == 0:
            return None if final_index is None else "empty response has final chunk"
        if final_index != chunk_count - 1:
            return "response chunks are incomplete"
        return None

    async def _handle_result_message(self, state: _GenerationState, msg: dict[str, Any]) -> None:
        ensure_response_state(state)
        identity_note = result_identity_note(msg, state.task_id, state.generation)
        request_id = msg.get("request_id")
        protocol_request_id = bounded_result_string(request_id)
        request_correlated = (
            type(state.run_rid) is str
            and bool(state.run_rid)
            and type(request_id) is str
            and bool(request_id)
            and request_id == state.run_rid
        )
        state.correlated = request_correlated and identity_note is None
        if not state.correlated and identity_note is None:
            identity_note = "result request_id mismatch"
        if identity_note is not None and state.protocol_failure is None:
            state.protocol_failure = "INVALID_RESULT_IDENTITY"
        # EventStore treats result.request_id as replay correlation. Preserve
        # only the supervisor's trusted id. A stale, malformed, or otherwise
        # untrusted worker id must not be copied into the replay marker.
        event_request_id = (
            state.run_rid if type(state.run_rid) is str and bool(state.run_rid) else None
        )
        if identity_note is not None:
            await self.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                error_type=state.protocol_failure,
                note=identity_note,
                expected=state.run_rid,
                got=protocol_request_id,
            )
        if state.envelope is not None:
            # One accepted terminal envelope per run request; a stale or
            # duplicate result never triggers lifecycle side effects a second time.
            await self.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                note="duplicate result envelope ignored",
            )
        invalid_fields = invalid_result_envelope_fields(msg)
        response_accepted = (
            state.correlated
            and identity_note is None
            and state.envelope is None
            and not invalid_fields
            and state.protocol_failure is None
        )
        if response_accepted:
            for field in ("response_chunk_count", "response_bytes"):
                if field in msg and field not in invalid_fields:
                    setattr(
                        state,
                        (
                            "response_expected_count"
                            if field == "response_chunk_count"
                            else "response_expected_bytes"
                        ),
                        msg[field],
                    )
            # Failed/cancelled results can arrive with only a durable prefix;
            # flush that prefix through the same publication path.
            # A succeeded result with a missing final marker is also flushed so
            # replay can recover a safe prefix before the result is rejected.
            if state.response_next_index > 0 and not state.response_flushed:
                if await self._flush_response_chunks(state):
                    response_accepted = False
        result_payload: dict[str, Any] = {"status": bounded_result_string(msg.get("status"))}
        if state.response_flushed:
            result_payload["response_chunk_count"] = state.response_durable_next_index
            result_payload["response_bytes"] = state.response_durable_bytes
        else:
            for field in ("response_chunk_count", "response_bytes"):
                if field in msg and field not in invalid_fields:
                    result_payload[field] = msg[field]
        completion_error = (
            self._response_completion_error(state, msg.get("status"))
            if response_accepted and not invalid_fields and state.protocol_failure is None
            else None
        )
        if (
            invalid_fields
            or state.protocol_failure is not None
            or completion_error is not None
            or identity_note is not None
            or not state.correlated
            or state.envelope is not None
        ):
            # Keep replay aware that a terminal-looking worker envelope was
            # rejected locally.  The marker is bounded metadata; response text
            # remains exclusively in accepted response_chunk events.
            result_payload["response_valid"] = False
        if response_accepted:
            provider_metadata = redacted_provider_metadata(msg.get("provider_metadata"))
            if provider_metadata is not None:
                result_payload["provider_metadata"] = provider_metadata
            # Forward only the validated suspension resume coordinates.
            # Response text and any other envelope field never enter the
            # durable result event.
            for field in ("suspension_reason", "checkpoint_ref", "epoch"):
                if field in msg and field not in invalid_fields:
                    result_payload[field] = msg[field]
        terminal_action = terminal_action_for_event(msg.get("terminal_action"))
        if terminal_action is not None:
            result_payload["terminal_action"] = terminal_action
        await self.emit(
            "result",
            task_id=state.task_id,
            request_id=event_request_id,
            generation=state.generation,
            **result_payload,
        )
        if invalid_fields:
            state.protocol_failure = state.protocol_failure or "INVALID_RESULT_ENVELOPE"
            await self.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                note="result rejected: invalid field(s)",
                fields=invalid_fields,
            )
            proc = getattr(state, "proc", None)
            if proc is not None:
                await _kill_worker(proc)
        if identity_note is not None and not invalid_fields:
            proc = getattr(state, "proc", None)
            if proc is not None:
                await _kill_worker(proc)
        if completion_error is not None:
            state.protocol_failure = state.protocol_failure or "INCOMPLETE_RESPONSE"
            await self.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                note=f"result rejected: {completion_error}",
            )
            proc = getattr(state, "proc", None)
            if proc is not None:
                await _kill_worker(proc)
        accepted = (
            state.correlated
            and identity_note is None
            and state.envelope is None
            and not invalid_fields
            and state.protocol_failure is None
        )
        if accepted:
            result_turn = msg.get("turn")
            if type(result_turn) is int and result_turn >= 0:
                state.turn = max(state.turn, result_turn)
            if state.sandbox_failure_reason is not None and msg.get("status") != "succeeded":
                msg = {**msg, "failure_reason": state.sandbox_failure_reason}
            state.envelope = msg
            # Canonical workers stop heartbeats before their terminal result.
            # Durability latency is not worker silence: now require a bounded
            # exit/reuse-ready drain, still subject to the absolute wall limit.
            state.phase = "terminal"
            state.terminal_deadline = state.loop.time() + WORKER_EXIT_WAIT_S
        # Proposals are retained until this generation returns. In particular,
        # a correlated worker ``succeeded`` envelope is still provisional until
        # _supervise has passed integrity and merge; admitting here would orphan
        # children when that later verdict fails.

    async def _handle_context_checkpoint_message(
        self, state: _GenerationState, msg: dict[str, Any]
    ) -> None:
        invalid = invalid_context_checkpoint_fields(msg)
        if invalid:
            await self.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                note="context_checkpoint rejected: invalid field(s)",
                fields=invalid,
            )
            return
        if (
            msg.get("task_id") != state.task_id
            or type(msg.get("generation")) is not int
            or msg.get("generation") != state.generation
        ):
            await self.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                note="context_checkpoint rejected: identity mismatch",
                expected_task_id=state.task_id,
                expected_generation=state.generation,
            )
            return
        self._task_epochs[state.task_id] = dict(msg)
        await self._record_context_checkpoint_conversation(
            state.task_id,
            msg["checkpoint_ref"],
            msg["epoch"],
        )
        await self.emit(
            "context_checkpoint",
            task_id=state.task_id,
            generation=state.generation,
            epoch=msg.get("epoch"),
            turn=msg.get("turn"),
            checkpoint_ref=msg.get("checkpoint_ref"),
            cache_key=msg.get("cache_key"),
        )

    async def _handle_context_epoch_advanced_message(
        self, state: _GenerationState, msg: dict[str, Any]
    ) -> None:
        invalid = invalid_context_epoch_advanced_fields(msg)
        if invalid:
            await self.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                note="context_epoch_advanced rejected: invalid field(s)",
                fields=invalid,
            )
            return
        if msg.get("task_id") != state.task_id or msg.get("generation") != state.generation:
            await self.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                note="context_epoch_advanced rejected: identity mismatch",
                expected_task_id=state.task_id,
                expected_generation=state.generation,
            )
            return
        active = self._task_epochs.get(state.task_id)
        if (
            active is None
            or active.get("epoch") != msg["folded_from_epoch"]
            or msg["epoch"] != msg["folded_from_epoch"] + 1
        ):
            await self.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                note="context_epoch_advanced rejected: stale transition",
            )
            return
        try:
            await asyncio.to_thread(
                validate_advanced_epoch_checkpoint,
                self._session_dir,
                state.task_id,
                state.generation,
                msg,
            )
        except (OSError, TypeError, ValueError):
            await self.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                note="context_epoch_advanced rejected: invalid checkpoint",
                fields=["checkpoint_ref"],
            )
            return
        await self.emit(
            "context_epoch_advanced",
            task_id=state.task_id,
            generation=state.generation,
            request_id=msg["request_id"],
            epoch=msg["epoch"],
            turn=msg["turn"],
            checkpoint_ref=msg["checkpoint_ref"],
            cache_key=msg["cache_key"],
            folded_from_epoch=msg["folded_from_epoch"],
            reason=msg["reason"],
        )
        self._task_epochs[state.task_id] = dict(msg)

    async def _handle_compaction_notice_message(
        self, state: _GenerationState, msg: dict[str, Any], event_type: str
    ) -> None:
        invalid = invalid_compaction_notice_fields(msg, event_type)
        if invalid:
            await self.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                note=f"{event_type} rejected: invalid field(s)",
                fields=invalid,
            )
            return
        if msg.get("task_id") != state.task_id or msg.get("generation") != state.generation:
            await self.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                note=f"{event_type} rejected: identity mismatch",
                expected_task_id=state.task_id,
                expected_generation=state.generation,
            )
            return
        await self.emit(
            event_type,
            task_id=state.task_id,
            generation=state.generation,
            request_id=msg["request_id"],
            epoch=msg["epoch"],
            reason=msg["reason"],
        )

    async def _handle_provider_boundary_degraded_message(
        self, state: _GenerationState, msg: dict[str, Any]
    ) -> None:
        invalid = invalid_provider_boundary_degraded_fields(msg)
        if invalid:
            await self.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                note="provider_boundary_degraded rejected: invalid field(s)",
                fields=invalid,
            )
            return
        if msg.get("task_id") != state.task_id or msg.get("generation") != state.generation:
            await self.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                note="provider_boundary_degraded rejected: identity mismatch",
                expected_task_id=state.task_id,
                expected_generation=state.generation,
            )
            return
        await self.emit(
            "provider_boundary_degraded",
            task_id=state.task_id,
            generation=state.generation,
            request_id=msg.get("request_id"),
            error_type=msg["error_type"],
        )

    async def _handle_propose_child_message(
        self, state: _GenerationState, msg: dict[str, Any]
    ) -> None:
        invalid_fields = invalid_propose_child_fields(msg)
        if invalid_fields:
            await self.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                note="propose_child rejected: invalid field(s)",
                fields=invalid_fields,
            )
            return
        if msg.get("parent_task_id") != state.task_id:
            await self.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                note="propose_child parent_task_id mismatch",
                parent_task_id=msg.get("parent_task_id"),
                child_task_id=msg.get("child_task_id"),
            )
            return
        # Buffered until the parent's terminal envelope arrives; admission then
        # validates the revision against the session tree (build_tree over the
        # accumulated tasks list).
        msg = {**msg, "_parent_budget": _proposal_parent_budget(state)}
        self._pending_children.setdefault(state.task_id, []).append((state.generation, msg))

    async def _handle_reuse_ready_message(
        self, state: _GenerationState, msg: dict[str, Any]
    ) -> bool:
        # Eval-3 ADOPT: the worker delivered its terminal result and waits for a
        # rebind init; keep the live process for the session pool instead of
        # letting it exit.
        if state.envelope is None or not state.correlated:
            state.protocol_reason = "reuse_ready_without_result"
            await self.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                error_type=state.protocol_reason,
                note="reuse_ready before a correlated terminal result",
            )
            await _kill_worker(state.proc)
            return True
        state.reuse_ready = True
        state.keep_alive = True
        await self.emit(
            "reuse_ready",
            task_id=state.task_id,
            generation=state.generation,
            pid=msg.get("pid"),
        )
        return True

    async def _handle_exit_message(self, state: _GenerationState, msg: dict[str, Any]) -> bool:
        state.exit_reason = msg.get("reason")
        state.handle.exit_reason = state.exit_reason
        await self.emit(
            "exit",
            task_id=state.task_id,
            reason=state.exit_reason,
            generation=state.generation,
        )
        return True

    async def _handle_heartbeat_message(self, state: _GenerationState, msg: dict[str, Any]) -> None:
        heartbeat_turn = msg.get("turn")
        if type(heartbeat_turn) is int and heartbeat_turn >= 0:
            state.turn = max(state.turn, heartbeat_turn)
        state.last_heartbeat = state.loop.time()
        state.handle.last_heartbeat = state.last_heartbeat
        forwarded = {
            "turn": msg.get("turn"),
            "tool": msg.get("tool"),
            "status": msg.get("status"),
        }
        phase = msg.get("phase")
        # Keep the worker sub-phase separate from the ready/run lifecycle phase.
        state.heartbeat_phase = phase
        if type(phase) is str and phase in HEARTBEAT_PHASES:
            forwarded["phase"] = phase
            revision = msg.get("phase_revision")
            if type(revision) is int and revision >= 0:
                forwarded["phase_revision"] = revision
        tail = msg.get("tail")
        if isinstance(tail, str):
            forwarded["tail"] = sanitize_terminal_text(tail, single_line=True)[:120]
        for key in ("provider", "model"):
            value = msg.get(key)
            if isinstance(value, str) and value:
                forwarded[key] = sanitize_terminal_text(value, single_line=True)[:160]
        if type(msg.get("provider_cache_hit")) is bool:
            forwarded["provider_cache_hit"] = msg["provider_cache_hit"]
        await self.emit(
            "heartbeat",
            task_id=state.task_id,
            generation=state.generation,
            **forwarded,
        )

    async def _handle_checkpoint_message(
        self, state: _GenerationState, msg: dict[str, Any]
    ) -> None:
        await self.emit(
            "checkpoint",
            task_id=state.task_id,
            turn=msg.get("turn"),
            state_ref=msg.get("state_ref"),
            generation=state.generation,
            commits_so_far=msg.get("commits_so_far"),
        )

    async def _handle_usage_event_message(
        self, state: _GenerationState, msg: dict[str, Any]
    ) -> None:
        identity_valid = (
            msg.get("task_id") == state.task_id
            and type(msg.get("generation")) is int
            and msg.get("generation") == state.generation
        )
        if not identity_valid:
            await self.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                note="usage_event rejected: identity mismatch",
                expected_task_id=state.task_id,
                expected_generation=state.generation,
            )
            return
        invalid_fields = invalid_usage_event_fields(msg)
        if invalid_fields:
            await self.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                note="usage_event rejected: invalid field(s)",
                fields=invalid_fields,
            )
            return
        state.sandbox_failure_reason = sandbox_usage_reason(msg.get("failure_reason"))
        forwarded = {field: msg[field] for field in USAGE_EVENT_FORWARD_FIELDS if field in msg}
        await self.emit(
            "usage_event",
            task_id=state.task_id,
            generation=state.generation,
            **forwarded,
        )
        # Count the lane that actually served a coding/child task, promoting a
        # call-time fallback only with its matching incumbent origin; isolated
        # summary calls must not rebind the coding lease.
        spec = getattr(state, "spec", None)
        served = msg.get("provider")
        if (
            isinstance(spec, dict)
            and served in self._lanes
            and not msg.get("failure_reason")
            and msg.get("call_kind") != "summary"
        ):
            assigned = spec.get("assigned_provider")
            provider_changed = served != assigned
            genuine_fallback = (
                provider_changed
                and msg.get("call_kind") == "agent"
                and isinstance(assigned, str)
                and isinstance(msg.get("fell_back_from"), str)
                and msg["fell_back_from"] == assigned
            )
            if (not provider_changed or genuine_fallback) and (
                provider_changed or not spec.get("_lane_reserved")
            ):
                providers = load_providers(provider_config_path(os.environ, spec))
                configured = next((p for p in providers if p.name == served), None)
                if configured is not None:
                    release_lane(self._lanes, spec)
                    spec["assigned_provider"] = served
                    spec["fanout_config"] = {
                        **(spec.get("fanout_config") or {}),
                        "model": msg.get("model", configured.model),
                        "tier": configured.tier.value,
                    }
                    self._lanes[served].in_flight += 1
                    spec["_lane_reserved"] = True
                    self._lane_changed.set()
        if self._debt_store is not None:
            self._debt_store.record(msg)
            self._lane_changed.set()

    async def _handle_tool_or_pong_message(
        self, state: _GenerationState, msg: dict[str, Any]
    ) -> None:
        mtype = msg.get("type")
        if mtype == "tool_output_delta":
            invalid_fields = invalid_tool_output_delta_fields(msg)
            if invalid_fields:
                await self.emit(
                    "protocol",
                    task_id=state.task_id,
                    generation=state.generation,
                    note="tool_output_delta rejected: invalid field(s)",
                    fields=invalid_fields,
                )
                return
            event_turn = msg.get("turn")
            if type(event_turn) is int and event_turn >= 0:
                state.turn = max(state.turn, event_turn)
            delta = sanitize_terminal_text(msg["delta"])
            if not delta:
                return
            await self.emit(
                "tool_output_delta",
                task_id=state.task_id,
                generation=state.generation,
                tool=msg["tool"],
                turn=event_turn,
                stream=msg["stream"],
                delta=cap_utf8(delta, TOOL_OUTPUT_DELTA_MAX_BYTES),
                monotonic_ms=msg.get("monotonic_ms"),
            )
            return
        forwarded = {"tool": msg.get("tool"), "cmd": msg.get("cmd")}
        if mtype == "tool_event":
            invalid_fields = invalid_tool_event_fields(msg)
            if invalid_fields:
                await self.emit(
                    "protocol",
                    task_id=state.task_id,
                    generation=state.generation,
                    note="tool_event rejected: invalid field(s)",
                    fields=invalid_fields,
                )
                return
            event_turn = msg.get("turn")
            if type(event_turn) is int and event_turn >= 0:
                state.turn = max(state.turn, event_turn)
            for field in ("batch_index", "batch_size", "ok", "duration_ms", "turn"):
                if field in msg:
                    forwarded[field] = msg[field]
            if all(field in msg for field in TOOL_OUTPUT_ARTIFACT_FIELDS):
                await self.emit(
                    "tool_output_artifact",
                    task_id=state.task_id,
                    generation=state.generation,
                    tool=msg.get("tool"),
                    turn=event_turn,
                    batch_index=msg.get("batch_index", 0),
                    output_ref=msg["output_ref"],
                    output_sha256=msg["output_sha256"],
                    output_bytes=msg["output_bytes"],
                )
            await self.emit(
                "tool_event",
                task_id=state.task_id,
                generation=state.generation,
                **forwarded,
            )
            return
        await self.emit(
            "log",
            task_id=state.task_id,
            generation=state.generation,
            **forwarded,
        )

    async def _handle_tool_lifecycle_message(
        self, state: _GenerationState, msg: dict[str, Any]
    ) -> None:
        """Durably record one effectful-tool phase, then acknowledge it."""
        invalid_fields = invalid_tool_lifecycle_fields(msg)
        identity_note = claimed_identity_mismatch(msg, state.task_id, state.generation)
        if invalid_fields or identity_note is not None:
            # Sticky, like the sibling failure paths below: without the mark a
            # raced terminal envelope from this generation could still be
            # accepted as a valid result after the kill.
            state.protocol_failure = "TOOL_LIFECYCLE_INVALID"
            await self.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                note="tool lifecycle rejected: invalid identity or field(s)",
                fields=sorted(set(invalid_fields + ([identity_note] if identity_note else []))),
            )
            await _kill_worker(state.proc)
            return
        event_kind = cast(str, msg["type"])
        event_payload: dict[str, Any] = {
            "tool_id": msg["tool_id"],
            "batch_id": msg["batch_id"],
            "tool": msg["tool"],
            "turn": msg["turn"],
            "batch_index": msg["batch_index"],
            "batch_size": msg["batch_size"],
        }
        if event_kind == "tool_finished":
            event_payload.update(ok=msg["ok"], duration_ms=msg["duration_ms"])
        try:
            await self.emit(
                event_kind,
                task_id=state.task_id,
                generation=state.generation,
                **event_payload,
            )
        except Exception:
            # A failed critical append must never be turned into permission to
            # execute or checkpoint the effect.  No store error details cross
            # the worker boundary.
            ack = {
                "type": "tool_lifecycle_ack",
                "task_id": state.task_id,
                "generation": state.generation,
                "tool_id": msg["tool_id"],
                "phase": event_kind.removeprefix("tool_"),
                "ok": False,
            }
            await _write_json(state.proc, ack, deadline=_stdin_deadline(state.wall_deadline))
            state.protocol_failure = "TOOL_LIFECYCLE_DURABILITY_FAILED"
            await _kill_worker(state.proc)
            return
        ack = {
            "type": "tool_lifecycle_ack",
            "task_id": state.task_id,
            "generation": state.generation,
            "tool_id": msg["tool_id"],
            "phase": event_kind.removeprefix("tool_"),
            "ok": True,
        }
        if not await _write_json(
            state.proc,
            ack,
            deadline=_stdin_deadline(state.wall_deadline),
        ):
            state.protocol_failure = "TOOL_LIFECYCLE_ACK_WRITE_FAILED"
            await _kill_worker(state.proc)

    async def _handle_error_message(self, state: _GenerationState, msg: dict[str, Any]) -> None:
        await self.emit(
            "log",
            task_id=state.task_id,
            generation=state.generation,
            stream="worker-error",
            error_type=msg.get("error_type"),
            message=str(msg.get("message", ""))[:512],
        )

    async def _handle_log_message(self, state: _GenerationState, msg: dict[str, Any]) -> None:
        await self.emit(
            "log",
            task_id=state.task_id,
            generation=state.generation,
            message=str(msg.get("message", ""))[:512],
        )

    async def _handle_generation_protocol_message(
        self, state: _GenerationState, msg: dict[str, Any]
    ) -> bool | None:
        mtype = msg.get("type")
        if mtype == "ready":
            return await self._handle_ready_message(state, msg)
        if mtype in ("result", "result_envelope"):
            await self._handle_result_message(state, msg)
            return state.protocol_failure is not None
        if mtype == "response_chunk":
            return await self._handle_response_chunk_message(state, msg)
        if mtype == "fatal_error":
            error_type = msg.get("error_type")
            state.protocol_failure = (
                error_type if isinstance(error_type, str) and error_type else "fatal_error"
            )
            await self.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                error_type=state.protocol_failure,
                note="worker fatal_error",
            )
            await _kill_worker(state.proc)
            return True
        if mtype == "context_checkpoint":
            await self._handle_context_checkpoint_message(state, msg)
            return False
        if mtype == "context_epoch_advanced":
            await self._handle_context_epoch_advanced_message(state, msg)
            return False
        if mtype in {"compaction_failed", "compaction_deferred"}:
            await self._handle_compaction_notice_message(state, msg, mtype)
            return False
        if mtype == "provider_boundary_degraded":
            await self._handle_provider_boundary_degraded_message(state, msg)
            return False
        return None

    async def _handle_generation_lifecycle_message(
        self, state: _GenerationState, msg: dict[str, Any]
    ) -> bool | None:
        mtype = msg.get("type")
        if mtype == "context_fork_skipped":
            await self.emit(
                "context_fork_skipped",
                task_id=state.task_id,
                generation=state.generation,
                reason=msg.get("reason"),
            )
            return False
        if mtype == "propose_child":
            await self._handle_propose_child_message(state, msg)
            return False
        if mtype == "reuse_ready":
            return await self._handle_reuse_ready_message(state, msg)
        if mtype in ("exit", "exit_message"):
            return await self._handle_exit_message(state, msg)
        if mtype == "heartbeat":
            await self._handle_heartbeat_message(state, msg)
            return False
        if mtype == "checkpoint":
            await self._handle_checkpoint_message(state, msg)
            return False
        return None

    async def _handle_generation_event_message(
        self, state: _GenerationState, msg: dict[str, Any]
    ) -> bool | None:
        mtype = msg.get("type")
        if mtype == "usage_event":
            await self._handle_usage_event_message(state, msg)
            return False
        if isinstance(mtype, str) and mtype in TOOL_LIFECYCLE_KINDS:
            await self._handle_tool_lifecycle_message(state, msg)
            return False
        if mtype in ("tool_event", "tool_output_delta", "pong"):
            await self._handle_tool_or_pong_message(state, msg)
            return False
        if mtype == "error":
            await self._handle_error_message(state, msg)
            return False
        if mtype == "log":
            await self._handle_log_message(state, msg)
            return False
        if mtype == "invalid_action":
            # The worker reports agent-loop strikes diagnostically; the
            # turn outcome itself arrives via the result envelope.
            await self.emit(
                "log",
                task_id=state.task_id,
                generation=state.generation,
                message=f"invalid_action: {str(msg.get('error', ''))[:384]} "
                f"(strike {msg.get('consecutive_invalid_actions')})",
            )
            return False
        if mtype == "ok":
            # check_health/cancel/shutdown acknowledgments are connection
            # control, not user-visible task events. Accept only this
            # generation's worker; stale/reused-worker acknowledgments stay
            # visible as protocol evidence instead of being silently trusted.
            if msg.get("task_id") != state.task_id or msg.get("generation") != state.generation:
                await self.emit(
                    "protocol",
                    task_id=state.task_id,
                    generation=state.generation,
                    note="ok rejected: identity mismatch",
                )
            return False
        return None

    async def _handle_generation_message(
        self, state: _GenerationState, msg: dict[str, Any]
    ) -> bool:
        mtype = msg.get("type")
        if protocol_version_mismatch(msg):
            state.protocol_failure = "PROTO_VERSION_MISMATCH"
            await self.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                error_type=state.protocol_failure,
                expected=PROTO,
                got=msg.get("proto"),
            )
            await _kill_worker(state.proc)
            return True
        # Identity is optional for compatibility workers, but any non-null
        # claim must belong to this task generation. Result envelopes use a
        # strict three-field fence in _handle_result_message; ready performs
        # its request check before its dedicated identity fence.
        if mtype not in ("ready", "result", "result_envelope"):
            identity_field = claimed_identity_mismatch(msg, state.task_id, state.generation)
            if identity_field is not None:
                await self.emit(
                    "protocol",
                    task_id=state.task_id,
                    generation=state.generation,
                    note=f"{mtype} rejected: identity mismatch",
                )
                return False
        handled = await self._handle_generation_protocol_message(state, msg)
        if handled is not None:
            return handled
        handled = await self._handle_generation_lifecycle_message(state, msg)
        if handled is not None:
            return handled
        handled = await self._handle_generation_event_message(state, msg)
        if handled is not None:
            return handled
        await self.emit(
            "protocol",
            task_id=state.task_id,
            type=mtype,
            note=f"unhandled message type {mtype!r}",
            generation=state.generation,
        )
        return False

    async def _drive_generation_loop(self, state: _GenerationState) -> None:
        while True:
            if await self._check_generation_deadline(state):
                break
            next_deadline = self._generation_next_deadline(state)
            remaining = next_deadline - state.loop.time()
            try:
                msg = await asyncio.wait_for(state.messages.get(), max(remaining, 0.0))
            except TimeoutError:
                continue
            if msg is None:
                await self._handle_generation_eof(state)
                break
            if await self._handle_generation_message(state, msg):
                break

    async def _cleanup_generation(self, state: _GenerationState) -> None:
        if not state.keep_alive:
            try:
                await asyncio.wait_for(state.proc.wait(), WORKER_EXIT_WAIT_S)
            except BaseException:
                try:
                    await _kill_worker(state.proc)
                except BaseException:
                    pass
                try:
                    await asyncio.wait_for(state.proc.wait(), WORKER_EXIT_WAIT_S)
                except BaseException:
                    pass
        stdout_task = cast(asyncio.Task[None], state.stdout_task)
        stderr_task = cast(asyncio.Task[None], state.stderr_task)
        for rt in (stdout_task, stderr_task):
            if not rt.done():
                rt.cancel()
        try:
            await asyncio.gather(stdout_task, stderr_task, return_exceptions=True)
        except BaseException:
            pass

    async def _finalize_generation(self, state: _GenerationState) -> _GenOutcome:
        generation_proposals = self._take_generation_proposals(state.task_id, state.generation)
        terminal_verdict = (
            state.envelope is not None
            and state.correlated
            and state.envelope.get("status")
            in ("succeeded", "failed", "cancelled", "suspended", "unresolvable")
            and (
                "response_valid" not in state.envelope
                or state.envelope.get("response_valid") is True
            )
            and self._response_completion_error(state, state.envelope.get("status")) is None
        )
        protocol_failed = state.protocol_failure is not None or state.protocol_reason is not None
        if state.reuse_ready and not state.message_too_long and not protocol_failed:
            # The worker stays alive and owns no task state; the handle no
            # longer owns the process (the pool does). The generation verdict
            # is clean exactly when the terminal envelope is correlated.
            await self._pool_return(state.proc, state.cmd, state.env)
            state.handle.proc = None
            return _GenOutcome(
                clean=terminal_verdict,
                fatal=False,
                reason=None,
                exit_code=None,
                exit_reason=None,
                envelope=state.envelope,
                correlated=state.correlated,
                reuse_ready=True,
                proposals=generation_proposals,
            )
        exit_code = state.proc.returncode
        state.handle.exit_code = exit_code
        state.handle.state = "EXITED"
        clean = (
            not protocol_failed
            and state.exit_reason is not None
            and terminal_verdict
            and (
                exit_code == 0 or cast(dict[str, Any], state.envelope).get("status") != "succeeded"
            )
        )
        reason: str | None
        if state.message_too_long:
            clean = False
            reason = "message_too_long"
        elif clean:
            reason = (
                worker_failure_reason(
                    dict(state.envelope) if state.envelope is not None else None,
                    None,
                    state.stderr_tail,
                )
                if state.envelope is not None and state.envelope.get("status") != "succeeded"
                else None
            )
        elif state.timeout_phase is not None:
            reason = state.timeout_phase
        elif state.protocol_reason is not None:
            reason = state.protocol_reason
        elif exit_code != 0:
            reason = state.sandbox_failure_reason or (
                f"sandbox_restricted: worker_exit_{exit_code}"
                if exit_code in (126, 127)
                else f"worker_exit_{exit_code}"
            )
        elif state.exit_reason is None:
            reason = "missing_exit_message"
        elif state.envelope is None:
            reason = "missing_result_envelope"
        else:
            reason = "result_request_id_mismatch"
        if not clean:
            reason = worker_failure_reason(
                dict(state.envelope) if state.envelope is not None else None,
                reason,
                state.stderr_tail,
            )
        return _GenOutcome(
            clean=clean,
            fatal=protocol_failed,
            reason=state.protocol_failure or state.protocol_reason or reason,
            timeout_phase=state.timeout_phase,
            exit_code=exit_code,
            exit_reason=state.exit_reason,
            envelope=state.envelope,
            correlated=state.correlated,
            proposals=generation_proposals,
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
    ) -> _GenOutcome:
        # Keep the generation lifecycle visible: admission, I/O setup, drive,
        # probe (from the drive loop), cleanup, and finalization.
        admitted = await self._admit_generation(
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
        if isinstance(admitted, _GenOutcome):
            return admitted
        state = admitted
        try:
            await self._start_generation(state, ready_timeout)
            await self._drive_generation_loop(state)
        except asyncio.CancelledError:
            try:
                await _kill_worker(state.proc)
            except BaseException:
                pass
            raise
        finally:
            await self._cleanup_generation(state)
        return await self._finalize_generation(state)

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

    def _make_sequencer(
        self,
        task_id: str,
        deferred_observers: list[tuple[dict[str, Any], bool]] | None = None,
    ) -> MergeSequencer:
        loop = asyncio.get_running_loop()

        def persist_terminal(kind: str, payload: dict[str, Any]) -> None:
            event_payload = dict(payload)
            event_task_id = event_payload.pop("task", task_id)
            future = asyncio.run_coroutine_threadsafe(
                self.emit(
                    kind,
                    task_id=event_task_id,
                    _observer_failure_is_fatal=False,
                    _deferred_observers=deferred_observers,
                    **event_payload,
                ),
                loop,
            )
            timeout_s = _durable_event_timeout_s()
            try:
                future.result(timeout=timeout_s)
            except TimeoutError as exc:
                # The emit keeps running on the loop and still appends the
                # event; only the wait is bounded, so a saturated pool cannot
                # circularly deadlock every merge thread. Fail the merge
                # closed rather than silently dropping the terminal event.
                raise RuntimeError(
                    f"durable terminal event {kind!r} not persisted within {timeout_s}s"
                ) from exc

        return MergeSequencer(
            task_id=task_id, session_dir=self._session_dir, durable_event=persist_terminal
        )

    async def _flush_sequencer_events(
        self,
        seq: Any,
        task_keys: dict[str, str] | None = None,
        deferred_observers: list[tuple[dict[str, Any], bool]] | None = None,
    ) -> set[str]:
        if not hasattr(seq, "drain_events"):
            return set()
        prior = {
            (event["kind"], event["payload"].get("quarantine_id"))
            for event in await asyncio.to_thread(self._store.events_after, 0)
            if event["kind"] in ("merge_staging_quarantined", "merge_staging_pruned")
            and event["payload"].get("quarantine_id") is not None
        }
        emitted: set[str] = set()
        for kind, payload in seq.drain_events():
            artifact = (kind, payload.get("quarantine_id"))
            if artifact in prior:
                continue
            task_id = payload.pop("task", None)
            if task_id is None and task_keys is not None:
                quarantine_id = payload.get("quarantine_id", "")
                match = re.match(r"merge/task-([0-9a-f]{16})/", quarantine_id)
                if match:
                    task_id = task_keys.get(match.group(1))
            await self.emit(
                kind, task_id=task_id, _deferred_observers=deferred_observers, **payload
            )
            recovered = kind == "merge_committed" and payload.get("reason") == (
                "recovered-ref-advance"
            )
            if (kind == "merge_reconciled" or recovered) and task_id is not None:
                self._results[task_id] = TaskResult(
                    task_id=task_id,
                    status="succeeded",
                    exit_code=0,
                    reason=None,
                    merge_sha=payload.get("new"),
                )
            emitted.add(kind)
        return emitted

    async def reconcile(self, specs: list[dict[str, Any]]) -> None:
        """Reconcile staging moves and the git-ref/event publish gap on startup."""
        scanned_repos: set[Path] = set()
        durable_quarantines_by_id: dict[str, dict[str, Any]] = {}
        for event in await asyncio.to_thread(self._store.events_after, 0):
            quarantine_id = event["payload"].get("quarantine_id")
            if not isinstance(quarantine_id, str):
                continue
            if event["kind"] == "merge_staging_quarantined":
                durable_quarantines_by_id[quarantine_id] = event["payload"]
            elif event["kind"] == "merge_staging_pruned":
                durable_quarantines_by_id.pop(quarantine_id, None)
        durable_quarantines = list(durable_quarantines_by_id.values())
        task_keys = {
            hashlib.sha256(spec["task_id"].encode()).hexdigest()[:16]: spec["task_id"]
            for spec in specs
        }
        for spec in specs:
            repo = Path(spec["repo"])
            task_id = spec["task_id"]
            task_key = hashlib.sha256(task_id.encode()).hexdigest()[:16]
            throwaway = self._session_dir / ".cambium" / "merge-wt" / f"task-{task_key}"
            seq = self._make_sequencer(task_id)
            current = await asyncio.to_thread(
                seq.reconcile,
                repo,
                throwaway,
                scan_quarantine=repo not in scanned_repos,
                quarantine_events=durable_quarantines,
            )
            scanned_repos.add(repo)
            emitted = await self._flush_sequencer_events(seq, task_keys)
            if "merge_committed" in emitted and getattr(seq, "staging_ref", None) is not None:
                await asyncio.to_thread(seq.cleanup_staging, repo)
                await self._flush_sequencer_events(seq, task_keys)
            if current is None:
                continue
            events = await asyncio.to_thread(self._store.events_after, 0)
            terminal = next(
                (
                    event
                    for event in reversed(events)
                    if event["kind"] in ("merge_committed", "merge_reconciled")
                    and event["payload"].get("new") == current
                    and event.get("task_id") == task_id
                ),
                None,
            )
            if terminal is not None:
                self._results[task_id] = TaskResult(
                    task_id=task_id,
                    status="succeeded",
                    exit_code=0,
                    reason=None,
                    merge_sha=current,
                )
                continue
            refs = (
                await self._git_stdout(
                    repo,
                    "for-each-ref",
                    "--format=%(refname:strip=3) %(objectname)",
                    "refs/cambium/staging",
                    check=False,
                )
                or ""
            )
            owner: str | None = None
            for line in refs.splitlines():
                suffix, _, tip = line.partition(" ")
                key = suffix.split("-", 1)[0]
                if tip == current and key in task_keys:
                    owner = task_keys[key]
                    break
            if owner is not None:
                await self.emit(
                    "merge_reconciled",
                    task_id=owner,
                    new=current,
                    repo=str(repo),
                    reason="ref-advanced-before-event",
                )
                self._results[owner] = TaskResult(
                    task_id=owner,
                    status="succeeded",
                    exit_code=0,
                    reason=None,
                    merge_sha=current,
                )

    def _session_spec(self, task_id: str) -> dict[str, Any] | None:
        """Return an admitted task spec by id, if it is still in the session."""
        for entry in self._session_tasks:
            if entry.get("task_id") == task_id and isinstance(entry.get("spec"), dict):
                return cast(dict[str, Any], entry["spec"])
        return None

    async def _advance_parent_worktree(
        self,
        child_spec: dict[str, Any],
        accepted_head: str,
        expected_old: str,
    ) -> None:
        """Fast-forward a clean suspended parent to a child integration head.

        Publication advances ``refs/heads/main`` without touching any
        worktree.  A suspended parent is the one deliberate exception: when
        its branch is still at the publication's expected old head and its
        tree is clean, fast-forwarding that branch makes the accepted child
        artifact visible to the next parent generation.  If the precondition
        is not true, leave the tree untouched; the join barrier below reports
        the mismatch instead of destroying parent-owned state.
        """
        parent_task_id = child_spec.get("parent_task_id")
        if not isinstance(parent_task_id, str):
            return
        parent_spec = self._session_spec(parent_task_id)
        if parent_spec is None:
            return
        worktree = Path(parent_spec["worktree_path"])
        try:
            parent_head = await self._git_stdout(
                worktree, "rev-parse", "--verify", "HEAD^{commit}", check=False
            )
        except (OSError, RuntimeError, ValueError, subprocess.SubprocessError):
            return
        if parent_head is None or parent_head == accepted_head or parent_head != expected_old:
            return
        try:
            status = await self._git(
                worktree,
                "status",
                "--porcelain=v1",
                "--untracked-files=all",
                check=False,
            )
        except (OSError, RuntimeError, ValueError, subprocess.SubprocessError):
            return
        if status.returncode != 0 or any(
            not status_line_is_fence(line) for line in status.stdout.splitlines()
        ):
            return
        try:
            await self._git(worktree, "merge", "--ff-only", "--no-edit", accepted_head, check=False)
        except (OSError, RuntimeError, ValueError, subprocess.SubprocessError):
            return

    async def _accept_parent_suspension_snapshot(
        self,
        spec: dict[str, Any],
        worktree: Path,
        generation: int,
    ) -> tuple[str | None, str | None]:
        """Accept one worker-owned suspension commit as a private base.

        The worker has already exited and fenced every dirty file into at most
        one commit.  The supervisor verifies a clean attached branch, records
        the transition durably, and only then allows children to branch from
        that immutable snapshot.  The snapshot is not considered published.
        """
        integrity = await self._worker_success_integrity(spec, worktree)
        if integrity is not None:
            return None, integrity
        head = await self._git_stdout(
            worktree, "rev-parse", "--verify", "HEAD^{commit}", check=False
        )
        if head is None:
            return None, "worker_head_failed"
        prior_base = str(spec["base_commit"])
        base_was_published = bool(spec.get("_base_is_published", True))
        base_is_published = base_was_published and head == prior_base
        await self.emit(
            "parent_snapshot",
            task_id=spec["task_id"],
            generation=generation,
            old=prior_base,
            new=head,
            changed=head != prior_base,
            base_is_published=base_is_published,
            branch=spec["branch"],
            repo=spec["repo"],
        )
        spec["base_commit"] = head
        spec["_base_is_published"] = base_is_published
        return head, None

    async def _assert_parent_join_invariant(
        self,
        parent_spec: dict[str, Any],
        child_ids: list[str],
        generation: int,
        *,
        consume: bool = True,
    ) -> bool:
        """Require the parent worktree to be at the accepted child head.

        Resolver publication performs a non-consuming check immediately
        before its ref update, then consumes the newly accepted head after the
        update.  Existing suspend/resume callers retain the consuming default.
        """
        parent_task_id = parent_spec["task_id"]
        integration_head = self._accepted_integration_heads.get(parent_task_id)
        if integration_head is None:
            return True
        worktree = Path(parent_spec["worktree_path"])
        parent_head = await self._git_stdout(
            worktree, "rev-parse", "--verify", "HEAD^{commit}", check=False
        )
        if parent_head == integration_head:
            integrity = await self._worker_success_integrity(parent_spec, worktree)
            if integrity is None:
                if consume:
                    self._accepted_integration_heads.pop(parent_task_id, None)
                return True
        summary = "parent worktree HEAD does not match accepted integration head"
        await self.emit(
            "join_invariant_failed",
            task_id=parent_task_id,
            parent_task_id=parent_task_id,
            generation=generation,
            status="join_invariant_failed",
            reason="parent_worktree_head_mismatch",
            summary=summary,
            integration_head=integration_head,
            accepted_integration_head=integration_head,
            parent_head=parent_head,
            expected_head=integration_head,
            child_task_ids=child_ids[:MAX_ENVELOPE_ITEMS],
        )
        return False

    def _resolver_enabled_for(self, spec: Mapping[str, Any]) -> bool:
        """Return whether this task may admit an automatic resolver child."""
        if spec.get("_resolver_child"):
            return False
        configured = spec.get("resolver_child_enabled")
        if configured is None:
            return self._resolver_child_enabled
        if type(configured) is not bool:
            raise ValueError("resolver_child_enabled must be a boolean")
        return configured

    def _resolver_attempt_limit(self, spec: Mapping[str, Any]) -> int:
        """Resolve the bounded resolver-attempt budget for one task."""
        configured = spec.get("resolver_max_attempts")
        if configured is None:
            configured = spec.get("resolver_attempts", self._resolver_max_attempts)
        if type(configured) is not int or configured < 0:
            raise ValueError("resolver_max_attempts must be a non-negative int")
        return configured

    def _resolver_intent_summaries(
        self,
        spec: Mapping[str, Any],
        envelope: Mapping[str, Any] | None,
        integration_head: str,
    ) -> dict[str, str]:
        """Build bounded intent summaries for both sides of a conflict."""
        worker_intent = envelope_text(envelope, "summary")
        if worker_intent is None:
            worker_intent = spec.get("task") if isinstance(spec.get("task"), str) else None
        if worker_intent is None:
            worker_intent = f"worker branch {spec.get('branch', '<unknown>')}"

        parent_task_id = spec.get("parent_task_id")
        parent_spec = (
            self._session_spec(parent_task_id) if isinstance(parent_task_id, str) else None
        )
        integration_intent = (
            parent_spec.get("task")
            if parent_spec is not None and isinstance(parent_spec.get("task"), str)
            else None
        )
        if integration_intent is None:
            integration_intent = f"integrate onto refs/heads/main at {integration_head}"
        return {
            "worker": cap_utf8(worker_intent, MAX_ENVELOPE_FIELD_CHARS),
            "integration": cap_utf8(integration_intent, MAX_ENVELOPE_FIELD_CHARS),
        }

    def _build_resolver_spec(
        self,
        spec: dict[str, Any],
        conflict: Mapping[str, Any],
        envelope: Mapping[str, Any] | None,
        *,
        attempt: int,
        max_attempts: int,
    ) -> dict[str, Any]:
        """Create a fresh, write-authorized child spec for one conflict attempt."""
        repo = Path(spec["repo"]).resolve()
        integration_head = conflict.get("integration_head")
        if not isinstance(integration_head, str) or not integration_head:
            raise ValueError("merge conflict has no integration head")
        raw_files = conflict.get("conflicted_files")
        conflicted_files = (
            [
                cap_utf8(path, MAX_ENVELOPE_FIELD_CHARS)
                for path in raw_files[:MAX_ENVELOPE_ITEMS]
                if isinstance(path, str)
            ]
            if isinstance(raw_files, list)
            else []
        )
        raw_evidence = conflict.get("diff_evidence", "")
        diff_evidence = (
            cap_utf8(raw_evidence, MAX_ENVELOPE_FIELD_CHARS)
            if isinstance(raw_evidence, str)
            else ""
        )
        task_id = spec["task_id"]
        digest = hashlib.sha256(f"{task_id}:{attempt}:{time.time_ns()}".encode()).hexdigest()[:16]
        resolver_task_id = f"{task_id}-resolver-{attempt}-{digest}"
        resolver_branch = f"cambium-resolver/{digest}-{attempt}"
        resolver_worktree = (
            self._session_dir / ".cambium" / "resolver-wt" / f"task-{digest}-{attempt}"
        )
        parent_task_id = spec.get("parent_task_id")
        parent_task_id = parent_task_id if isinstance(parent_task_id, str) else None
        parent_envelope = self._strict_envelope(
            spec, dict(envelope) if envelope is not None else {}
        )
        resolver_worker = spec.get("resolver_worker", spec.get("worker", "cambium.worker"))
        if not isinstance(resolver_worker, str) or not resolver_worker:
            resolver_worker = "cambium.worker"
        intent_summaries = self._resolver_intent_summaries(spec, envelope, integration_head)

        resolver_spec = copy.deepcopy(spec)
        for field in (
            "proposed_children",
            "resume",
            "context_fork",
            "summary_trunk_ref",
            "_required_context_mode",
        ):
            resolver_spec.pop(field, None)
        resolver_spec.update(
            {
                "task_id": resolver_task_id,
                "kind": "resolver",
                "task": (
                    "Resolve the merge conflict in "
                    f"{', '.join(conflicted_files) or 'the staged files'}; "
                    "produce a committed merged result or report an explicit unresolvable verdict."
                ),
                "repo": str(repo),
                "worktree_path": str(resolver_worktree.resolve()),
                "branch": resolver_branch,
                "base_commit": integration_head,
                "worker": resolver_worker,
                "parent_task_id": parent_task_id,
                "parent_envelope": parent_envelope,
                "resolver_child_enabled": False,
                "resolver_max_attempts": 0,
                "resolver_attempt": attempt,
                "resolver_integration_head": integration_head,
                "resolver_conflict_task_id": task_id,
                "resolver_write_authority": True,
                "conflicted_files": conflicted_files,
                "diff_evidence": diff_evidence,
                "diff_truncated": bool(conflict.get("diff_truncated", False)),
                "parent_intent_summaries": intent_summaries,
                "_resolver_child": True,
                "_resolver_source_branch": spec["branch"],
                "_resolver_prepared": False,
                "_resolver_join_invariant_failed": False,
                "_retain_worktree": False,
            }
        )
        # A resolver is not a provider-scheduling escape hatch: it inherits
        # the parent's authorization and any already-assigned provider.
        resolver_spec["resolver_max_attempts"] = max_attempts
        return validate_plan_task(self._session_dir, resolver_spec)

    async def _prepare_resolver_worktree(self, spec: dict[str, Any]) -> None:
        """Seed a fresh resolver branch with the unresolved two-parent merge."""
        if spec.get("_resolver_prepared"):
            return
        repo = Path(spec["repo"])
        worktree = Path(spec["worktree_path"])
        source_branch = spec.get("_resolver_source_branch")
        if not isinstance(source_branch, str) or not source_branch:
            raise ValueError("resolver source branch is missing")
        async with self._merge_lock:
            integration_head = await self._git_stdout(
                repo, "rev-parse", "refs/heads/main", check=False
            )
            if not integration_head:
                raise RuntimeError("no refs/heads/main to seed resolver staging")
            spec["base_commit"] = integration_head
            salvage_generation = read_generation(worktree) or 1
            host = self._worktree_host()
            identity_verified, status_known, dirty = await probe_worktree_status(host, spec)
            history_reason = await self._worktree_history_guard(
                repo,
                worktree,
                spec["branch"],
                spec["base_commit"],
                base_is_published=bool(spec.get("_base_is_published", True)),
            )
            if history_reason:
                status_known = False
                dirty = False
            if not status_known or dirty:
                reason = history_reason or ("dirty" if status_known else "status_unknown")
                await defer_worktree_salvage(
                    host,
                    spec,
                    salvage_generation=salvage_generation,
                    reason=reason,
                    attempt_salvage=identity_verified,
                )
                raise WorktreeRecoveryError(
                    f"resolver worktree reseed deferred ({reason}); changes left in {worktree}"
                )

            reset = await self._git(worktree, "reset", "--hard", integration_head, check=False)
            if reset.returncode != 0:
                raise RuntimeError(
                    f"resolver worktree reset failed: {(reset.stderr + reset.stdout).strip()[:512]}"
                )
            history_reason = await self._worktree_history_guard(
                repo, worktree, spec["branch"], spec["base_commit"],
                base_is_published=bool(spec.get("_base_is_published", True)),
            )
            if history_reason:
                raise WorktreeRecoveryError(
                    f"resolver worktree reseed deferred ({history_reason}); "
                    f"changes left in {worktree}"
                )
            clean = await self._git(worktree, "clean", "-fd", "-e", ".cambium/", check=False)
            if clean.returncode != 0:
                raise RuntimeError(
                    f"resolver worktree clean failed: {(clean.stderr + clean.stdout).strip()[:512]}"
                )
            merge = await self._git(
                worktree,
                "merge",
                "--no-commit",
                "--no-ff",
                "--no-edit",
                source_branch,
                check=False,
            )
            status = await self._git(
                worktree,
                "status",
                "--porcelain=v1",
                "--untracked-files=no",
                "-z",
                check=False,
            )
            if status.returncode != 0:
                raise RuntimeError("cannot inspect resolver staging worktree")
            conflicted = [
                record[3:]
                for record in status.stdout.split("\0")
                if len(record) >= 4 and record[:2] in _RESOLVER_UNMERGED_PAIRS and record[3:]
            ]
            if merge.returncode != 0 and not conflicted:
                raise RuntimeError(
                    f"resolver seed merge failed: {(merge.stderr + merge.stdout).strip()[:512]}"
                )
            diff = await self._git(
                worktree, "diff", "--no-ext-diff", "--no-color", "--binary", "--", check=False
            )
            if conflicted:
                bounded_conflicted = [
                    cap_utf8(path, MAX_ENVELOPE_FIELD_CHARS) for path in conflicted
                ]
                spec["conflicted_files"] = list(
                    dict.fromkeys([*spec.get("conflicted_files", ()), *bounded_conflicted])
                )[:MAX_ENVELOPE_ITEMS]
            if diff.returncode == 0 and diff.stdout:
                spec["diff_evidence"] = cap_utf8(diff.stdout, MAX_ENVELOPE_FIELD_CHARS)
            spec["resolver_integration_head"] = integration_head
            spec["_resolver_prepared"] = True
        await self.emit(
            "resolver_staging_prepared",
            task_id=spec["task_id"],
            parent_task_id=spec.get("parent_task_id"),
            source_branch=source_branch,
            integration_head=spec.get("resolver_integration_head"),
            conflicted_files=spec.get("conflicted_files", ()),
            write_authority=True,
        )

    async def _cleanup_resolver_worktree(self, spec: dict[str, Any]) -> None:
        """Remove a resolver's private worktree and branch after its attempt."""
        try:
            await self._prune_worktree(spec, force=True)
        except (OSError, RuntimeError, TypeError, ValueError, subprocess.SubprocessError) as exc:
            await self.emit(
                "resolver_cleanup_failed",
                task_id=spec["task_id"],
                reason=exc.__class__.__name__,
            )
        finally:
            self._cleanup_attempted.add(spec["task_id"])

    async def _resolve_merge_conflict(
        self,
        spec: dict[str, Any],
        handle: WorkerHandle,
        conflict: dict[str, Any],
        envelope: Mapping[str, Any] | None,
        sanitized_envelope: dict[str, Any] | None,
    ) -> str | None:
        """Run bounded resolver children and publish only after the join check."""
        if not self._resolver_enabled_for(spec):
            return None
        max_attempts = self._resolver_attempt_limit(spec)
        parent_task_id = spec.get("parent_task_id")
        parent_spec = (
            self._session_spec(parent_task_id) if isinstance(parent_task_id, str) else None
        )
        integration_head = conflict.get("integration_head")
        if not isinstance(integration_head, str) or not integration_head:
            integration_head = await self._git_stdout(
                Path(spec["repo"]), "rev-parse", "refs/heads/main", check=False
            )
        if not integration_head:
            self._resolver_failures[spec["task_id"]] = "resolver_missing_integration_head"
            return None
        # A conflict itself establishes the head against which the suspended
        # parent must be joined.  Keep a pre-existing accepted head if another
        # child won the merge race before this resolver was admitted.
        if isinstance(parent_task_id, str):
            self._accepted_integration_heads.setdefault(parent_task_id, integration_head)
        if max_attempts == 0:
            self._resolver_failures[spec["task_id"]] = "resolver_attempts_exhausted"
            await self.emit(
                "resolver_failed",
                task_id=spec["task_id"],
                parent_task_id=parent_task_id,
                status="attempts_exhausted",
                reason="resolver_attempts_exhausted",
                conflicted_files=conflict.get("conflicted_files", ()),
                diff_evidence=conflict.get("diff_evidence", ""),
                attempts=0,
                max_attempts=max_attempts,
            )
            return None

        last_status = "failed"
        last_reason = "resolver_failed"
        for attempt in range(1, max_attempts + 1):
            resolver_spec = self._build_resolver_spec(
                spec,
                conflict,
                envelope,
                attempt=attempt,
                max_attempts=max_attempts,
            )
            resolver_task_id = resolver_spec["task_id"]
            self._session_tasks.append(
                {
                    "task_id": resolver_task_id,
                    "kind": "resolver",
                    "depends_on": [spec["task_id"]],
                    "spec": resolver_spec,
                }
            )
            try:
                await self.emit(
                    "resolver_child_admitted",
                    task_id=spec["task_id"],
                    parent_task_id=parent_task_id,
                    resolver_task_id=resolver_task_id,
                    attempt=attempt,
                    max_attempts=max_attempts,
                    conflicted_files=resolver_spec["conflicted_files"],
                    diff_evidence=resolver_spec["diff_evidence"],
                    diff_truncated=resolver_spec["diff_truncated"],
                    parent_intent_summaries=resolver_spec["parent_intent_summaries"],
                    source_branch=resolver_spec["_resolver_source_branch"],
                    staging_branch=resolver_spec["branch"],
                    write_authority=True,
                )
                coroutine = self.supervise_task(resolver_spec)
                if self._task_group is None:
                    await coroutine
                else:
                    child_task = self._task_group.create_task(coroutine)
                    await child_task
            except asyncio.CancelledError:
                await self._cleanup_resolver_worktree(resolver_spec)
                raise

            resolver_result = self._results.get(resolver_task_id)
            resolver_envelope = self._task_envelopes.get(resolver_task_id)
            explicit_unresolvable = bool(
                resolver_envelope is not None
                and (
                    resolver_envelope.get("status") == "unresolvable"
                    or str(resolver_envelope.get("failure_reason", "")).lower()
                    in {"unresolvable", "resolver_unresolvable", "unresolvable_verdict"}
                )
            )
            if resolver_result is not None and resolver_result.status == "succeeded":
                if parent_spec is not None and not await self._assert_parent_join_invariant(
                    parent_spec,
                    [spec["task_id"], resolver_task_id],
                    handle.generation,
                    consume=False,
                ):
                    last_status = "join_invariant_failed"
                    last_reason = "join_invariant_failed"
                    self._results[resolver_task_id] = replace(
                        resolver_result,
                        status="failed",
                        exit_code=1,
                        reason=last_reason,
                    )
                    await self.emit(
                        "resolver_failed",
                        task_id=spec["task_id"],
                        parent_task_id=parent_task_id,
                        resolver_task_id=resolver_task_id,
                        attempt=attempt,
                        max_attempts=max_attempts,
                        status=last_status,
                        reason=last_reason,
                        conflicted_files=resolver_spec["conflicted_files"],
                        diff_evidence=resolver_spec["diff_evidence"],
                    )
                    await self._cleanup_resolver_worktree(resolver_spec)
                    self._resolver_failures[spec["task_id"]] = last_reason
                    return None
                resolver_handle = self._handles.get(resolver_task_id)
                if resolver_handle is not None:
                    merged = await self._merge_task(resolver_spec, resolver_handle)
                else:
                    merged = None
                if merged is not None:
                    if parent_spec is not None and not await self._assert_parent_join_invariant(
                        parent_spec,
                        [spec["task_id"], resolver_task_id],
                        handle.generation,
                    ):
                        last_status = "join_invariant_failed"
                        last_reason = "join_invariant_failed"
                        self._results[resolver_task_id] = replace(
                            resolver_result,
                            status="failed",
                            exit_code=1,
                            reason=last_reason,
                        )
                        await self.emit(
                            "resolver_failed",
                            task_id=spec["task_id"],
                            parent_task_id=parent_task_id,
                            resolver_task_id=resolver_task_id,
                            attempt=attempt,
                            max_attempts=max_attempts,
                            status=last_status,
                            reason=last_reason,
                            merge_sha=merged,
                        )
                        await self._cleanup_resolver_worktree(resolver_spec)
                        self._resolver_failures[spec["task_id"]] = last_reason
                        return None
                    self._results[resolver_task_id] = replace(resolver_result, merge_sha=merged)
                    await self.emit(
                        "resolver_succeeded",
                        task_id=spec["task_id"],
                        parent_task_id=parent_task_id,
                        resolver_task_id=resolver_task_id,
                        attempt=attempt,
                        max_attempts=max_attempts,
                        status="succeeded",
                        merge_sha=merged,
                        generation=handle.generation,
                    )
                    if sanitized_envelope is not None:
                        self._last_envelope = sanitized_envelope
                        self._task_envelopes[spec["task_id"]] = sanitized_envelope
                    await self._cleanup_resolver_worktree(resolver_spec)
                    return merged
                if resolver_spec.get("_resolver_join_invariant_failed"):
                    last_status = "join_invariant_failed"
                    last_reason = "join_invariant_failed"
                    self._results[resolver_task_id] = replace(
                        resolver_result,
                        status="failed",
                        exit_code=1,
                        reason=last_reason,
                    )
                    await self.emit(
                        "resolver_failed",
                        task_id=spec["task_id"],
                        parent_task_id=parent_task_id,
                        resolver_task_id=resolver_task_id,
                        attempt=attempt,
                        max_attempts=max_attempts,
                        status=last_status,
                        reason=last_reason,
                    )
                    await self._cleanup_resolver_worktree(resolver_spec)
                    self._resolver_failures[spec["task_id"]] = last_reason
                    return None
                last_reason = "resolver_merge_failed"
            else:
                last_reason = (
                    envelope_text(resolver_envelope, "failure_reason")
                    if resolver_envelope is not None
                    else None
                ) or (
                    resolver_result.reason
                    if resolver_result is not None and resolver_result.reason
                    else "resolver_failed"
                )
            last_status = "unresolvable" if explicit_unresolvable else "failed"
            await self.emit(
                "resolver_failed",
                task_id=spec["task_id"],
                parent_task_id=parent_task_id,
                resolver_task_id=resolver_task_id,
                attempt=attempt,
                max_attempts=max_attempts,
                status=last_status,
                reason=last_reason,
                summary=envelope_text(resolver_envelope, "summary"),
                conflicted_files=resolver_spec["conflicted_files"],
                diff_evidence=resolver_spec["diff_evidence"],
            )
            if resolver_result is None or resolver_result.status == "succeeded":
                self._results[resolver_task_id] = TaskResult(
                    task_id=resolver_task_id,
                    status="failed",
                    exit_code=1,
                    reason=last_reason,
                )
            await self._cleanup_resolver_worktree(resolver_spec)
            if explicit_unresolvable:
                self._resolver_failures[spec["task_id"]] = "resolver_unresolvable"
            elif attempt == max_attempts:
                self._resolver_failures[spec["task_id"]] = "resolver_attempts_exhausted"
        return None

    async def _integrate_child_into_suspended_parent(
        self, spec: dict[str, Any], handle: WorkerHandle
    ) -> str | None:
        """Integrate a child into its suspended parent without publishing main.

        ``prepare_staging`` rebases the child onto the parent's current private
        base.  A critical prepared event is the write-ahead record; then one
        fast-forward updates the clean parent branch and worktree; finally a
        critical committed event makes the new private base visible to resume.
        The staging ref is retained when the second barrier is not reached.
        """
        task_id = spec["task_id"]
        parent_task_id = spec.get("parent_task_id")
        if not isinstance(parent_task_id, str):
            return None
        parent_spec = self._session_spec(parent_task_id)
        if parent_spec is None:
            return None
        repo = Path(spec["repo"])
        if repo.resolve() != Path(parent_spec["repo"]).resolve():
            return None
        branch = spec["branch"]
        parent_worktree = Path(parent_spec["worktree_path"])
        await self.emit(
            "merge_started",
            task_id=task_id,
            branch=branch,
            generation=handle.generation,
            target="suspended_parent",
            parent_task_id=parent_task_id,
        )
        task_key = hashlib.sha256(task_id.encode()).hexdigest()[:16]
        throwaway = self._session_dir / ".cambium" / "merge-wt" / f"task-{task_key}"
        deferred: list[tuple[dict[str, Any], bool]] = []
        seq = self._make_sequencer(task_id, deferred)
        prepared_persisted = False
        integrated_persisted = False
        cleanup_failed = False
        merge_failed = False
        staging_tip: str | None = None
        parent_head: str | None = None
        source_head: str | None = None
        branch_ref = branch if branch.startswith("refs/") else f"refs/heads/{branch}"
        try:
            async with self._merge_lock:
                integrity = await self._worker_success_integrity(parent_spec, parent_worktree)
                if integrity is not None:
                    raise RuntimeError(f"parent integration precondition failed: {integrity}")
                source_head = await self._git_stdout(
                    repo, "rev-parse", "--verify", f"{branch_ref}^{{commit}}", check=False
                )
                if source_head is None:
                    raise RuntimeError("child source branch has no commit to integrate")
                parent_head = await self._git_stdout(
                    parent_worktree,
                    "rev-parse",
                    "--verify",
                    "HEAD^{commit}",
                    check=False,
                )
                if parent_head is None or parent_head != parent_spec.get("base_commit"):
                    raise RuntimeError("parent private base changed before child integration")
                staging_tip = await asyncio.to_thread(
                    seq.prepare_staging, repo, throwaway, branch, parent_head
                )
                await self._flush_sequencer_events(seq, deferred_observers=deferred)
                if hasattr(seq, "ensure_staging_clean"):
                    await asyncio.to_thread(seq.ensure_staging_clean, repo)
                    await self._flush_sequencer_events(seq, deferred_observers=deferred)
                current_source_head = await self._git_stdout(
                    repo, "rev-parse", "--verify", f"{branch_ref}^{{commit}}", check=False
                )
                if current_source_head != source_head:
                    raise RuntimeError("child source branch changed during integration staging")
                await self.emit(
                    "child_integration_prepared",
                    task_id=task_id,
                    parent_task_id=parent_task_id,
                    old=parent_head,
                    new=staging_tip,
                    repo=str(repo),
                    parent_branch=parent_spec["branch"],
                    child_branch=branch,
                    staging_ref=seq.staging_ref,
                    staging_branch=seq.staging_branch,
                    staging_worktree=str(throwaway),
                    generation=handle.generation,
                    _deferred_observers=deferred,
                )
                prepared_persisted = True
                advanced = await self._git(
                    parent_worktree,
                    "merge",
                    "--ff-only",
                    "--no-edit",
                    staging_tip,
                    check=False,
                )
                if advanced.returncode != 0:
                    raise RuntimeError("parent private integration fast-forward failed")
                accepted = await self._git_stdout(
                    parent_worktree,
                    "rev-parse",
                    "--verify",
                    "HEAD^{commit}",
                    check=False,
                )
                if accepted != staging_tip:
                    raise RuntimeError("parent private integration head mismatch")
                integrity = await self._worker_success_integrity(parent_spec, parent_worktree)
                if integrity is not None:
                    raise RuntimeError(f"parent integration postcondition failed: {integrity}")
                current_source_head = await self._git_stdout(
                    repo, "rev-parse", "--verify", f"{branch_ref}^{{commit}}", check=False
                )
                if current_source_head != source_head:
                    raise RuntimeError(
                        "child source branch changed before integration was accepted"
                    )
                await self.emit(
                    "child_integrated",
                    task_id=task_id,
                    parent_task_id=parent_task_id,
                    old=parent_head,
                    new=staging_tip,
                    repo=str(repo),
                    parent_branch=parent_spec["branch"],
                    child_branch=branch,
                    source_head=source_head,
                    generation=handle.generation,
                    recovered=False,
                    _deferred_observers=deferred,
                )
                integrated_persisted = True
                parent_spec["base_commit"] = staging_tip
                parent_spec["_base_is_published"] = False
                self._accepted_integration_heads[parent_task_id] = staging_tip
        except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
            merge_failed = True
            error_type = exc.__class__.__name__
            if isinstance(exc, MergeConflictError):
                summary = str(exc)[:512]
                diff_evidence = exc.diff_evidence
                await self.emit(
                    "merge_failed",
                    task_id=task_id,
                    merge_error=error_type,
                    message=summary,
                    status="merge_conflict",
                    conflicted_files=exc.conflicted_files,
                    summary=summary,
                    diff_evidence=diff_evidence,
                    evidence=diff_evidence,
                    diff=diff_evidence,
                    unified_diff=diff_evidence,
                    diff_truncated=exc.diff_truncated,
                    integration_head=exc.integration_head or parent_head,
                    generation=handle.generation,
                )
            else:
                await self.emit(
                    "merge_failed",
                    task_id=task_id,
                    merge_error=error_type,
                    message=str(exc)[:512],
                    generation=handle.generation,
                    internal=True,
                )
        finally:
            try:
                if hasattr(seq, "cleanup_staging") and not (
                    prepared_persisted and not integrated_persisted
                ):
                    await asyncio.to_thread(seq.cleanup_staging, repo)
            except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
                cleanup_failed = True
                emitted = await self._flush_sequencer_events(seq, deferred_observers=deferred)
                if integrated_persisted and "merge_staging_cleanup_failed" not in emitted:
                    await self.emit(
                        "merge_staging_cleanup_failed",
                        task_id=task_id,
                        staging_sha=staging_tip,
                        reason=exc.__class__.__name__,
                    )
            else:
                await self._flush_sequencer_events(seq, deferred_observers=deferred)
        try:
            await self._notify_deferred_observers(deferred)
        except (
            OSError,
            RuntimeError,
            TypeError,
            ValueError,
            subprocess.SubprocessError,
        ) as exc:
            merge_failure_payload: dict[str, Any] = {
                "merge_error": exc.__class__.__name__,
                "message": str(exc)[:512],
                "generation": handle.generation,
                "internal": True,
            }
            if integrated_persisted:
                # The private integration already advanced the parent's
                # durable head. A deferred observer failure is diagnostic,
                # not a rejection of the successful task result.
                merge_failure_payload["recoverable"] = True
            await self.emit("merge_failed", task_id=task_id, **merge_failure_payload)
            if not integrated_persisted:
                return None
        if merge_failed or (cleanup_failed and not integrated_persisted):
            return None
        return staging_tip

    async def _merge_task(self, spec: dict[str, Any], handle: WorkerHandle) -> str | None:
        """Stage and atomically publish the worker branch onto refs/heads/main.

        On a non-fast-forward refusal a backward-compatible ``merge_failed``
        event is appended.  A conflict uses that same event kind but carries a
        structured ``status=merge_conflict`` envelope.  The envelope is kept
        in ``_merge_conflicts`` so the task supervisor can optionally admit a
        dedicated resolver child without changing this method's ``None``
        return contract.
        """
        if spec.get("_private_parent_integration") is True:
            return await self._integrate_child_into_suspended_parent(spec, handle)
        task_id = spec["task_id"]
        repo = Path(spec["repo"])
        branch = spec["branch"]
        await self.emit(
            "merge_started", task_id=task_id, branch=branch, generation=handle.generation
        )
        task_key = hashlib.sha256(task_id.encode()).hexdigest()[:16]
        throwaway = self._session_dir / ".cambium" / "merge-wt" / f"task-{task_key}"
        deferred: list[tuple[dict[str, Any], bool]] = []
        seq = self._make_sequencer(task_id, deferred)
        ref_published = False
        committed_persisted = False
        cleanup_failed = False
        merge_failed = False
        staging_tip: str | None = None
        current_main: str | None = None
        source_head: str | None = None
        branch_ref = branch if branch.startswith("refs/") else f"refs/heads/{branch}"
        self._merge_conflicts.pop(task_id, None)
        try:
            async with self._merge_lock:  # Unio single-writer: serialized merges
                current_main = await self._git_stdout(
                    repo, "rev-parse", "refs/heads/main", check=False
                )
                if not current_main:
                    raise RuntimeError("no refs/heads/main to publish onto")
                source_head = await self._git_stdout(
                    repo, "rev-parse", "--verify", f"{branch_ref}^{{commit}}", check=False
                )
                if source_head is None:
                    raise RuntimeError("task source branch has no commit to publish")
                if spec.get("_resolver_child"):
                    parent_task_id = spec.get("parent_task_id")
                    parent_spec = (
                        self._session_spec(parent_task_id)
                        if isinstance(parent_task_id, str)
                        else None
                    )
                    if parent_spec is not None and not await self._assert_parent_join_invariant(
                        parent_spec,
                        [
                            str(spec.get("resolver_conflict_task_id", task_id)),
                            task_id,
                        ],
                        handle.generation,
                        consume=False,
                    ):
                        spec["_resolver_join_invariant_failed"] = True
                        raise ResolverJoinInvariantError(
                            "parent worktree was not at the accepted head before resolver publish"
                        )
                    # A resolver commits the already-resolved two-parent
                    # merge in its fresh staging worktree. Rebasing that merge
                    # commit would replay the source parent and recreate the
                    # conflict, so publish its verified tip directly through
                    # the same atomic fast-forward primitive.
                    staging_tip = await self._git_stdout(
                        repo,
                        "rev-parse",
                        "--verify",
                        f"refs/heads/{branch}^{{commit}}",
                        check=False,
                    )
                    if not staging_tip:
                        raise RuntimeError("resolver branch has no commit to publish")
                else:
                    staging_tip = await asyncio.to_thread(
                        seq.prepare_staging, repo, throwaway, branch, current_main
                    )
                # publish_merge is ref-only by contract. If this repository's
                # primary worktree has ``main`` checked out, advancing the ref
                # leaves its files and index at the old commit; git status can
                # therefore report a staged delta even though this operation
                # did not mutate the main working tree. Do not reset or
                # checkout here: that would violate ref-only publication and
                # could destroy caller-owned edits.
                await self._flush_sequencer_events(seq, deferred_observers=deferred)
                if hasattr(seq, "ensure_staging_clean") and not spec.get("_resolver_child"):
                    await asyncio.to_thread(seq.ensure_staging_clean, repo)
                    await self._flush_sequencer_events(seq, deferred_observers=deferred)
                source_head_before_publish = await self._git_stdout(
                    repo, "rev-parse", "--verify", f"{branch_ref}^{{commit}}", check=False
                )
                if source_head_before_publish != source_head:
                    raise RuntimeError("task source branch changed during publication staging")
                primary_snapshot = await self._snapshot_primary_worktree(repo)
                await asyncio.to_thread(seq.publish_merge, repo, staging_tip, current_main)
                ref_published = True
                source_head_after_publish = await self._git_stdout(
                    repo, "rev-parse", "--verify", f"{branch_ref}^{{commit}}", check=False
                )
                if source_head_after_publish != source_head:
                    raise RuntimeError("task source branch changed before publication was accepted")
                await self.emit(
                    "merge_committed",
                    task_id=task_id,
                    old=current_main,
                    new=staging_tip,
                    repo=str(repo),
                    branch=branch,
                    source_head=source_head,
                    generation=handle.generation,
                    _deferred_observers=deferred,
                )
                committed_persisted = True
                await self._resync_primary_worktree(
                    repo,
                    current_main,
                    staging_tip,
                    snapshot=primary_snapshot,
                    task_id=task_id,
                    generation=handle.generation,
                    deferred_observers=deferred,
                )
                parent_task_id = spec.get("parent_task_id")
                if isinstance(parent_task_id, str) and staging_tip is not None:
                    self._accepted_integration_heads[parent_task_id] = staging_tip
                    await self._advance_parent_worktree(spec, staging_tip, current_main)
        except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
            merge_failed = True
            error_type = exc.__class__.__name__
            if isinstance(exc, ResolverJoinInvariantError):
                await self.emit(
                    "merge_failed",
                    task_id=task_id,
                    merge_error=error_type,
                    status="join_invariant_failed",
                    reason="parent_worktree_head_mismatch",
                    message=str(exc)[:512],
                    generation=handle.generation,
                )
            elif isinstance(exc, MergeConflictError):
                summary = str(exc)[:512]
                diff_evidence = exc.diff_evidence
                conflict_payload: dict[str, Any] = {
                    # Keep the old event kind and fields so renderers and
                    # operators consuming merge_failed remain compatible.
                    "merge_error": error_type,
                    "message": summary,
                    "status": "merge_conflict",
                    "conflicted_files": exc.conflicted_files,
                    "summary": summary,
                    "diff_evidence": diff_evidence,
                    "evidence": diff_evidence,
                    "diff": diff_evidence,
                    "unified_diff": diff_evidence,
                    "diff_truncated": exc.diff_truncated,
                    "integration_head": exc.integration_head or current_main,
                    "generation": handle.generation,
                }
                self._merge_conflicts[task_id] = dict(conflict_payload)
                await self.emit(
                    "merge_failed",
                    task_id=task_id,
                    **conflict_payload,
                )
            elif error_type == "NonFastForwardError":
                await self.emit(
                    "merge_failed",
                    task_id=task_id,
                    merge_error=error_type,
                    message=str(exc)[:512],
                    generation=handle.generation,
                )
            else:
                await self.emit(
                    "merge_failed",
                    task_id=task_id,
                    merge_error=error_type,
                    message=str(exc)[:512],
                    generation=handle.generation,
                    internal=True,
                )
        finally:
            try:
                if hasattr(seq, "cleanup_staging") and not (
                    ref_published and not committed_persisted
                ):
                    await asyncio.to_thread(seq.cleanup_staging, repo)
            except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
                cleanup_failed = True
                emitted = await self._flush_sequencer_events(seq, deferred_observers=deferred)
                if committed_persisted and "merge_staging_cleanup_failed" not in emitted:
                    await self.emit(
                        "merge_staging_cleanup_failed",
                        task_id=task_id,
                        staging_sha=staging_tip,
                        reason=exc.__class__.__name__,
                    )
            else:
                await self._flush_sequencer_events(seq, deferred_observers=deferred)
        try:
            await self._notify_deferred_observers(deferred)
        except (
            OSError,
            RuntimeError,
            TypeError,
            ValueError,
            subprocess.SubprocessError,
        ) as exc:
            await self.emit(
                "merge_failed",
                task_id=task_id,
                merge_error=exc.__class__.__name__,
                message=str(exc)[:512],
                generation=handle.generation,
                internal=True,
            )
            return None
        # Cleanup cannot revoke a published, durably recorded artifact.
        if merge_failed or (cleanup_failed and not committed_persisted):
            return None
        return staging_tip


async def _run_wave_bounded(
    runtime: _Runtime, specs: list[dict[str, Any]], width_limit: int | None
) -> None:
    """Dispatch one wave's specs under a wave-local width bound.

    The bound is per-wave, not a global semaphore held across the whole plan:
    queued ready nodes wait on a wave-local ``asyncio.Semaphore`` until a slot
    frees, and the semaphore is released when the wave completes.
    """
    if width_limit is None or width_limit >= len(specs):
        try:
            async with asyncio.TaskGroup() as tg:
                runtime._task_group = tg
                for spec in specs:
                    tg.create_task(runtime.supervise_task(spec))
        finally:
            runtime._task_group = None
        return
    semaphore = asyncio.Semaphore(width_limit)

    async def bounded(spec: dict[str, Any]) -> None:
        async with semaphore:
            await runtime.supervise_task(spec)

    try:
        async with asyncio.TaskGroup() as tg:
            runtime._task_group = tg
            for spec in specs:
                tg.create_task(bounded(spec))
    finally:
        runtime._task_group = None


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

    succeeded = {tid for tid, result in runtime._results.items() if result.status == "succeeded"}
    terminal = set(runtime._results.keys())

    def cascade_skip(failed_tid: str) -> None:
        """Mark every transitive descendant of ``failed_tid`` failed, unspawned."""
        stack = list(children.get(failed_tid, []))
        while stack:
            descendant = stack.pop()
            if descendant in terminal:
                continue
            terminal.add(descendant)
            runtime._results[descendant] = TaskResult(
                task_id=descendant,
                status="failed",
                exit_code=1,
                reason=f"dependency_failed:{failed_tid}",
            )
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
            envelope = runtime._task_envelopes.get(parent_id) if parent_id else None
            spec["parent_envelope"] = strict_parent_envelope(envelope, parent_id)
            wave_specs.append(spec)

        await _run_wave_bounded(runtime, wave_specs, width_limit)

        for node in ready_nodes:
            tid = node.task_id
            terminal.add(tid)
            result = runtime._results.get(tid)
            if result is not None and result.status == "succeeded":
                succeeded.add(tid)
            else:
                cascade_skip(tid)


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
            await runtime.reject_ambiguous_tool_recovery(specs)
            reclaim_orphaned = getattr(runtime, "reclaim_orphaned_worktrees", None)
            if reclaim_orphaned is not None:
                await reclaim_orphaned(specs)
            await runtime.reconcile(specs)
            if tree is not None:
                await _dispatch_static_waves(runtime, tree, width_limit)
            else:
                # Batch-aware lane pre-assignment (H1): resolve every
                # un-pinned ``model_candidates`` task in one pass against the
                # persisted debt snapshot plus the lanes, so concurrent
                # admissions in this wave spread across providers. Tree-path
                # waves resolve at admission against the live ledger instead.
                preassign_lanes(
                    [spec for spec in specs if spec["task_id"] not in runtime._results],
                    debt_store.as_mapping(),
                    runtime._lanes,
                    provider_environment=provider_environment,
                    oauth_store=oauth_store,
                )
                try:
                    async with asyncio.TaskGroup() as tg:
                        # Dynamic child admission spawns into the active group;
                        # the flat fan-out path owns this group for the session.
                        runtime._task_group = tg
                        for spec in specs:
                            tg.create_task(runtime.supervise_task(spec))
                finally:
                    runtime._task_group = None
        except asyncio.CancelledError:
            cancelled = True
        finally:
            try:
                if debt_store.dirty:
                    try:
                        await asyncio.to_thread(debt_store.save)
                    except Exception as exc:  # noqa: BLE001
                        # A ledger save failure (disk full, permissions) must
                        # never discard the session result: report and continue.
                        # Emitted while the event store is still open — after
                        # shutdown the record could not be persisted.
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
