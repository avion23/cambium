"""One worker generation: process lifecycle, wire validation and warm reuse.

Task admission, restart and publication remain with the supervisor. Mutable
session resources are shared explicitly; generation transport state is local.
"""

from __future__ import annotations

import asyncio
import json
import math
import os
import signal
import subprocess
import sys
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from pathlib import Path
from typing import Any, cast

from cambium.provider_config import load_providers

from .checkpoints import (
    MAX_RESPONSE_CHUNKS,
    MAX_RESPONSE_DURABLE_CHUNKS,
    MAX_RESPONSE_DURABLE_TOTAL_BYTES,
    MAX_RESPONSE_TOTAL_BYTES,
    cap_utf8,
    split_response_chunks,
)
from .ipc import MAX_LINE_BYTES, encode_message, write_frame
from .routing import DebtStore, LaneState
from .supervisor_children import (
    ChildAdmissionHost,
    record_context_checkpoint_conversation,
    take_generation_proposals,
)
from .supervisor_plan import pool_env_key, provider_config_path, provider_env_keys, release_lane
from .supervisor_wire import (
    DEFAULT_MAX_TOKENS,
    DEFAULT_MAX_TURNS,
    HEARTBEAT_PHASES,
    MAX_RESPONSE_DURABLE_SESSION_BYTES,
    MAX_RESPONSE_SESSION_BYTES,
    PROTO,
    TOOL_LIFECYCLE_KINDS,
    TOOL_OUTPUT_ARTIFACT_FIELDS,
    TOOL_OUTPUT_DELTA_MAX_BYTES,
    USAGE_EVENT_FORWARD_FIELDS,
    bounded_result_string,
    claimed_identity_mismatch,
    ensure_response_state,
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
    proposal_parent_budget,
    protocol_version_mismatch,
    redacted_provider_metadata,
    response_chunk_values,
    result_identity_note,
    sandbox_usage_reason,
    terminal_action_for_event,
    validate_advanced_epoch_checkpoint,
    worker_failure_reason,
)
from .textutil import sanitize_terminal_text

WORKER_STDIN_LIMIT = MAX_LINE_BYTES
# Four full-cap messages bound each worker's decoded stdout backlog.
WORKER_STDOUT_QUEUE_MAXSIZE = max(1, MAX_LINE_BYTES // (256 * 1024))
OUTBOUND_MESSAGE_TOO_LONG = "outbound_message_too_long"
STDIN_WRITE_TIMEOUT_S = 5.0
PONG_DEADLINE_S = 10.0

DEFAULT_MAX_RESTARTS = 3
EOF_GRACE_S = 5.0
WORKER_EXIT_WAIT_S = 10.0
MAX_PARSE_ERRORS = 500
PROTO_UNKNOWN_REQUEST_ID = "PROTO_UNKNOWN_REQUEST_ID"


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


def _stdin_deadline(wall_deadline: float) -> float:
    loop = asyncio.get_running_loop()
    return min(wall_deadline, loop.time() + _stdin_write_timeout_s())


async def write_json(
    proc: asyncio.subprocess.Process,
    msg: dict[str, Any],
    *,
    deadline: float | None = None,
    kill_worker: Callable[[asyncio.subprocess.Process], Awaitable[None]],
) -> bool:
    """Write one wire message before ``deadline`` or kill its process group.

    Framing is centralized in :mod:`cambium.ipc`; the oversize pre-check,
    deadline-bounded drain, and kill-on-failure stay local.
    """
    if proc.stdin is None or proc.stdin.is_closing():
        return False
    frame = encode_message(msg)
    if frame is None:
        await kill_worker(proc)
        return False
    loop = asyncio.get_running_loop()
    write_deadline = deadline
    if write_deadline is None:
        write_deadline = loop.time() + _stdin_write_timeout_s()
    remaining = write_deadline - loop.time()
    if remaining <= 0:
        await kill_worker(proc)
        return False
    try:
        write_frame(proc.stdin, frame)
        await asyncio.wait_for(proc.stdin.drain(), remaining)
        return True
    except (BrokenPipeError, ConnectionResetError, OSError, TimeoutError):
        await kill_worker(proc)
        return False


# =====================================================================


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
class PooledWorker:
    """One idle reuse-ready worker in the session warm pool (eval-3 ADOPT).

    The pool is session-scoped on the ``_Runtime``; entries are matched by
    the exact spawn command and the task env modulo the per-task overrides,
    so a pooled process only serves tasks it can actually rebind to.
    """

    proc: asyncio.subprocess.Process
    cmd: tuple[str, ...]
    env_key: frozenset[tuple[str, str]]


@dataclass(frozen=True, slots=True)
class GenerationOutcome:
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
class GenerationState:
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


@dataclass(frozen=True, slots=True)
class GenerationIO:
    """Process and durable event effects, also used by individual wire handlers."""

    emit: Callable[..., Awaitable[None]]
    kill_worker: Callable[[asyncio.subprocess.Process], Awaitable[None]]
    write_json: Callable[..., Awaitable[bool]]


@dataclass(frozen=True, slots=True)
class ResponseHost:
    """Response transport and the shared session-level resource reservation."""

    io: GenerationIO
    # Return the rejected prospective total, or None after reserving the bytes.
    reserve_response_bytes: Callable[[int, bool], int | None]


@dataclass(frozen=True, slots=True)
class GenerationHost:
    """Session state and callbacks needed to drive one worker generation."""

    io: GenerationIO
    response: ResponseHost
    session_dir: Path
    pool: list[PooledWorker]
    warm_pool_size: int
    context_reuse: bool
    debt_store: DebtStore | None
    task_epochs: dict[str, dict[str, Any]]
    pending_children: dict[str, list[tuple[int, dict[str, Any]]]]
    lanes: dict[str, LaneState]
    lane_changed: asyncio.Event
    wall_stop_grace_s: float
    next_rid: Callable[[], str]
    child_host: Callable[[], ChildAdmissionHost]
    worker_command: Callable[[dict[str, Any]], list[str]]
    worker_env: Callable[[dict[str, Any], int], dict[str, str]]
    run_payload: Callable[[dict[str, Any], float, int], dict[str, Any]]
    build_generation_init_message: Callable[..., tuple[str, dict[str, Any]]]
    admit_generation: Callable[..., Awaitable[GenerationState | GenerationOutcome]]


def _pool_pop(
    host: GenerationHost, cmd: list[str], env: dict[str, str]
) -> asyncio.subprocess.Process | None:
    """Return a matching live pooled process, or ``None`` to spawn fresh.

    Matching requires the exact spawn command and the task env modulo the
    per-task overrides (``pool_env_key``): a pooled worker's env is fixed
    at spawn, so a rebind is only valid when the new task's env is
    identical on every key the worker can observe. Entries whose process
    died while idle are dropped silently. Synchronous (no awaits) so
    concurrent supervise tasks never pop the same process.
    """
    if not host.pool:
        return None
    want_cmd = tuple(cmd)
    want_env = pool_env_key(env)
    for index in range(len(host.pool) - 1, -1, -1):
        entry = host.pool[index]
        if entry.cmd != want_cmd or entry.env_key != want_env:
            continue
        if entry.proc.returncode is not None:
            host.pool.pop(index)
            continue
        host.pool.pop(index)
        return entry.proc
    return None


async def _pool_return(
    host: GenerationHost, proc: asyncio.subprocess.Process, cmd: list[str], env: dict[str, str]
) -> None:
    """Return a live reuse-ready process to the warm pool, or kill it.

    The process is pooled only when the pool is enabled, not full, and
    the process is still alive; otherwise it is killed and reaped as a
    fresh spawn would be. Dead idle entries are dropped silently.
    """
    if host.warm_pool_size <= 0 or proc.returncode is not None:
        await _kill_pooled(host.io, proc)
        return
    host.pool[:] = [entry for entry in host.pool if entry.proc.returncode is None]
    if len(host.pool) >= host.warm_pool_size:
        await _kill_pooled(host.io, proc)
        return
    host.pool.append(PooledWorker(proc=proc, cmd=tuple(cmd), env_key=pool_env_key(env)))


async def _kill_pooled(io: GenerationIO, proc: asyncio.subprocess.Process) -> None:
    """Kill one pooled process and reap it (no zombies left behind)."""
    await io.kill_worker(proc)
    try:
        await asyncio.wait_for(proc.wait(), WORKER_EXIT_WAIT_S)
    except (TimeoutError, asyncio.CancelledError):
        pass


async def _report_outbound_message_too_long(
    host: GenerationHost, task_id: str, generation: int
) -> None:
    await host.io.emit(
        "protocol",
        task_id=task_id,
        generation=generation,
        error_type="OUTBOUND_MESSAGE_TOO_LONG",
        note="outbound message exceeds MAX_LINE_BYTES",
    )


def _resolve_init_wall_deadlines(
    wall_stop_grace_s: float, loop_now: float,
    remaining_wall_budget: float | None,
    wall_admission_deadline: float | None,
    wall_hard_deadline: float | None,
) -> tuple[float, float, float]:
    if wall_admission_deadline is None and wall_hard_deadline is None:
        if (
            type(remaining_wall_budget) not in (int, float)
            or not math.isfinite(remaining_wall_budget)
            or remaining_wall_budget <= 0
        ):
            raise ValueError("standalone worker init requires a positive wall budget")
        wall_admission_deadline = loop_now + remaining_wall_budget
        wall_hard_deadline = wall_admission_deadline + wall_stop_grace_s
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
        or wall_hard_deadline != wall_admission_deadline + wall_stop_grace_s
    ):
        raise ValueError("worker init wall deadlines are invalid")
    return (
        wall_admission_deadline - loop_now,
        wall_admission_deadline,
        wall_hard_deadline,
    )


def serialize_worker_debt(debt_store: DebtStore | None) -> dict[str, dict[str, Any]] | None:
    if debt_store is None:
        return None
    debt = debt_store.as_mapping()
    if not debt:
        return None
    worker_debt: dict[str, dict[str, Any]] = {}
    for name, entry in debt.items():
        values: dict[str, Any] = {
            "requests": entry.requests,
            "failed_requests": entry.failed_requests,
            "retry_after_count": entry.retry_after_count,
            "cost": entry.cost,
            "cache_hit_count": entry.cache_hit_count,
            "cache_report_count": entry.cache_report_count,
            "latency_total_s": entry.latency_total_s,
            "latency_count": entry.latency_count,
            "tokens_per_s": entry.tokens_per_s,
            "tokens_per_s_total": entry.tokens_per_s_total,
            "tokens_per_s_count": entry.tokens_per_s_count,
            "last_seen": entry.last_seen,
        }
        if entry.retry_at is not None:
            values["retry_at"] = entry.retry_at
        if entry.disable_reason is not None:
            values["disable_reason"] = entry.disable_reason
            if entry.disable_at is not None:
                values["disable_at"] = entry.disable_at
        worker_debt[name] = values
    return worker_debt


def _apply_optional_init_fields(
    host: GenerationHost, init_msg: dict[str, Any], spec: dict[str, Any], worktree: Path
) -> None:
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
    worker_debt = serialize_worker_debt(host.debt_store)
    if worker_debt is not None:
        init_msg["debt"] = worker_debt
    if host.warm_pool_size > 0:
        # Eval-3 ADOPT opt-in: the worker stays alive after its task and
        # accepts a rebind init instead of exiting. 0 disables the pool
        # and keeps the single-init worker behavior unchanged.
        init_msg["worker_reuse"] = True
    if spec.get("fanout_config") is not None:
        init_msg["fanout_config"] = spec["fanout_config"]
        init_msg["provider_env_keys"] = sorted(provider_env_keys(spec))
    if (required_context_mode := spec.get("_required_context_mode")) is not None:
        init_msg["required_context_mode"] = required_context_mode
    if isinstance(spec.get("assigned_provider"), str):
        # Admission balancing (solution C): the worker presets Diffundo's
        # sticky primary from this value instead of the seeded first pick.
        init_msg["assigned_provider"] = spec["assigned_provider"]
    if host.context_reuse:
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
    for key, expected_type in (
        ("context_fork", dict),
        ("summary_trunk_ref", str),
        ("resume", dict),
    ):
        if isinstance(spec.get(key), expected_type):
            init_msg[key] = spec[key]
    if spec.get("_resolver_child"):
        init_msg["resolver_child"] = True
        init_msg["resolver_write_authority"] = {
            "worktree": str(worktree),
            "branch": spec["branch"],
        }


def build_generation_init_message(
    host: GenerationHost,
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
    init_rid = host.next_rid()
    loop_now = time.monotonic()
    (
        remaining_wall_budget,
        wall_admission_deadline,
        wall_hard_deadline,
    ) = _resolve_init_wall_deadlines(
        host.wall_stop_grace_s,
        loop_now, remaining_wall_budget, wall_admission_deadline, wall_hard_deadline
    )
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
    _apply_optional_init_fields(host, init_msg, spec, worktree)
    return init_rid, init_msg


async def admit_generation(
    host: GenerationHost,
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
    task_id = spec["task_id"]
    worktree = Path(spec["worktree_path"])
    generation = handle.generation
    loop = asyncio.get_running_loop()
    if wall_deadline is None and wall_admission_deadline is None:
        absolute_admission_deadline = loop.time() + wall_budget
        absolute_wall_deadline = absolute_admission_deadline + host.wall_stop_grace_s
    elif wall_deadline is None or wall_admission_deadline is None:
        raise ValueError("wall admission and hard deadlines must be supplied together")
    else:
        absolute_admission_deadline = wall_admission_deadline
        absolute_wall_deadline = wall_deadline
    if (
        not math.isfinite(absolute_admission_deadline)
        or not math.isfinite(absolute_wall_deadline)
        or absolute_wall_deadline != absolute_admission_deadline + host.wall_stop_grace_s
    ):
        raise ValueError("worker generation wall deadlines are invalid")
    remaining_wall_budget = absolute_admission_deadline - loop.time()
    if absolute_wall_deadline <= loop.time():
        return GenerationOutcome(
            clean=False,
            fatal=True,
            reason="wall budget exhausted",
            timeout_phase="wall",
        )
    if remaining_wall_budget <= 0:
        return GenerationOutcome(
            clean=False,
            fatal=True,
            reason="wall admission deadline exhausted",
            timeout_phase="wall",
        )
    cmd = host.worker_command(spec)
    env = host.worker_env(spec, generation)
    # Proposals are tagged with this generation and returned with its
    # outcome. They are admitted only by _supervise after the appropriate
    # parent verdict; a restart can therefore never consume stale input.
    init_rid, init_msg = host.build_generation_init_message(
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
        await _report_outbound_message_too_long(host, task_id, generation)
        return GenerationOutcome(
            clean=False,
            fatal=True,
            reason=OUTBOUND_MESSAGE_TOO_LONG,
        )

    # Eval-3 ADOPT warm pool: the first generation of a task may pop a
    # matching idle worker instead of spawning. Restart generations pass
    # allow_pool=False and always spawn fresh: a restarted task must
    # never reuse a pooled process (it may have run the same task).
    pooled = _pool_pop(host, cmd, env) if allow_pool else None
    if pooled is not None:
        await host.io.emit("worker_reused", task_id=task_id, generation=generation, pid=pooled.pid)
    if pooled is None:
        # Record which provider credential NAMES the worker env carries —
        # never values. A cascade fallback failing with AUTH_ERROR for a
        # name absent here is a supervisor injection defect, not a
        # provider outage; without this the delivery hop is unauditable.
        await host.io.emit(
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
        return GenerationOutcome(clean=False, fatal=True, reason=f"spawn failed: {exc}")
    handle.proc = proc
    handle.state = "SPAWNING"
    if host.context_reuse and task_id not in host.task_epochs:
        descriptor = spec.get("context_fork")
        if isinstance(descriptor, Mapping):
            imported_epoch = imported_context_epoch(host.session_dir, descriptor)
            if imported_epoch is not None:
                host.task_epochs[task_id] = imported_epoch
    return GenerationState(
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
    host: GenerationHost, state: GenerationState, stdout: asyncio.StreamReader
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
                await host.io.emit(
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
                await host.io.emit(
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
        await host.io.emit(
            "protocol",
            task_id=state.task_id,
            generation=state.generation,
            note="MessageTooLong",
            message=str(exc)[:256],
        )
        await host.io.kill_worker(proc)
    finally:
        current = asyncio.current_task()
        if current is None or not current.cancelling():
            await state.messages.put(None)


async def _read_generation_stderr(
    host: GenerationHost, state: GenerationState, stderr: asyncio.StreamReader
) -> None:
    async for raw in stderr:
        line = raw.decode("utf-8", "replace").rstrip("\n")
        if line.strip():
            state.stderr_tail = line[:512]
            await host.io.emit(
                "log",
                task_id=state.task_id,
                generation=state.generation,
                stream="stderr",
                message=line[:512],
            )


async def _start_generation(
    host: GenerationHost, state: GenerationState, ready_timeout: float
) -> None:
    stdout = cast(asyncio.StreamReader, state.proc.stdout)
    stderr = cast(asyncio.StreamReader, state.proc.stderr)
    state.stdout_task = asyncio.create_task(_read_generation_stdout(host, state, stdout))
    state.stderr_task = asyncio.create_task(_read_generation_stderr(host, state, stderr))
    await host.io.emit(
        "init",
        task_id=state.task_id,
        request_id=state.init_rid,
        generation=state.generation,
    )
    init_written = await host.io.write_json(
        state.proc,
        state.init_msg,
        deadline=_stdin_deadline(state.wall_deadline),
    )
    state.phase = "ready"
    state.ready_deadline = (
        state.loop.time() + ready_timeout if init_written else state.loop.time()
    )
    state.timeout_phase = "stdin" if not init_written else None


async def _cancel_generation(host: GenerationHost, state: GenerationState) -> None:
    cancel_msg = {
        "type": "cancel",
        "request_id": host.next_rid(),
        "reason": state.timeout_phase or "timeout",
    }
    try:
        if encode_message(cancel_msg) is None:
            await _report_outbound_message_too_long(host, state.task_id, state.generation)
        else:
            await host.io.write_json(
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
    await host.io.kill_worker(state.proc)


async def _probe_after_eof(host: GenerationHost, state: GenerationState) -> bool:
    """Require one exact pong before treating an EOF survivor as live."""
    if state.proc.returncode is not None:
        return False
    pong_rid = host.next_rid()
    pong_deadline = min(state.wall_deadline, state.loop.time() + PONG_DEADLINE_S)
    ping_msg = {
        "type": "ping",
        "request_id": pong_rid,
        "task_id": state.task_id,
        "generation": state.generation,
    }
    await host.io.emit(
        "ping",
        task_id=state.task_id,
        generation=state.generation,
        request_id=pong_rid,
    )
    if encode_message(ping_msg) is None:
        state.protocol_failure = OUTBOUND_MESSAGE_TOO_LONG
        await _report_outbound_message_too_long(host, state.task_id, state.generation)
        await host.io.kill_worker(state.proc)
        return False
    if not await host.io.write_json(
        state.proc,
        ping_msg,
        deadline=pong_deadline,
    ):
        state.timeout_phase = "pong"
        await host.io.emit(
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
            await host.io.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                error_type=state.protocol_failure,
                expected=PROTO,
                got=response.get("proto"),
            )
            return False
        if response.get("type") != "pong":
            await host.io.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                note="unexpected message during EOF pong probe",
                type=response.get("type"),
            )
            continue
        if response.get("request_id") != pong_rid:
            await host.io.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                note="pong request_id mismatch",
                expected=pong_rid,
                got=response.get("request_id"),
            )
            continue
        if claimed_identity_mismatch(response, state.task_id, state.generation) is not None:
            await host.io.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                note="pong rejected: identity mismatch",
            )
            continue
        await host.io.emit(
            "pong",
            task_id=state.task_id,
            generation=state.generation,
            request_id=pong_rid,
        )
        return True
    state.timeout_phase = "pong"
    await host.io.emit(
        "protocol",
        task_id=state.task_id,
        generation=state.generation,
        note="missing correlated pong after EOF",
        expected=pong_rid,
    )
    return False


async def _handle_generation_eof(host: GenerationHost, state: GenerationState) -> None:
    # A worker can crash or be cancelled after sending a valid prefix but
    # before its final marker/result. Flush that prefix so replay exposes
    # it with ``complete=False``.
    if getattr(state, "response_next_index", 0) > 0 and not getattr(
        state, "response_flushed", False
    ):
        await _flush_response_chunks(host.response, state)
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
    await host.io.emit(
        "log",
        task_id=state.task_id,
        generation=state.generation,
        message="stdout EOF; grace then poll",
    )
    await asyncio.sleep(min(EOF_GRACE_S, max(0.0, state.wall_deadline - state.loop.time())))
    if state.proc.returncode is None:
        probe_ok = await _probe_after_eof(host, state)
        if probe_ok:
            try:
                await asyncio.wait_for(
                    state.proc.wait(),
                    min(EOF_GRACE_S, max(0.0, state.wall_deadline - state.loop.time())),
                )
            except TimeoutError:
                await host.io.emit(
                    "log",
                    task_id=state.task_id,
                    generation=state.generation,
                    message="EOF survivor did not exit after correlated pong",
                )
                await host.io.kill_worker(state.proc)
        else:
            await host.io.emit(
                "log",
                task_id=state.task_id,
                generation=state.generation,
                message="EOF survivor has no correlated pong; killing process group",
            )
            await host.io.kill_worker(state.proc)


async def _check_generation_deadline(host: GenerationHost, state: GenerationState) -> bool:
    now = state.loop.time()
    if now >= state.wall_deadline:
        state.timeout_phase = "wall"
        await _cancel_generation(host, state)
        return True
    if state.phase == "ready" and now >= state.ready_deadline:
        if state.timeout_phase is None:
            state.timeout_phase = "ready"
        await _cancel_generation(host, state)
        return True
    if state.phase == "terminal" and now >= state.terminal_deadline:
        state.timeout_phase = "terminal"
        await _cancel_generation(host, state)
        return True
    if (
        state.phase == "run"
        and state.last_heartbeat is not None
        and now - state.last_heartbeat > state.heartbeat_timeout
    ):
        state.timeout_phase = "heartbeat"
        await _cancel_generation(host, state)
        return True
    return False


def _generation_next_deadline(state: GenerationState) -> float:
    next_deadline = state.wall_deadline
    if state.phase == "ready":
        next_deadline = min(next_deadline, state.ready_deadline)
    if state.phase == "terminal":
        next_deadline = min(next_deadline, state.terminal_deadline)
    if state.phase == "run" and state.last_heartbeat is not None:
        next_deadline = min(next_deadline, state.last_heartbeat + state.heartbeat_timeout)
    return next_deadline


async def _handle_ready_message(
    host: GenerationHost, state: GenerationState, msg: dict[str, Any]
) -> bool:
    if msg.get("request_id") != state.init_rid:
        state.protocol_reason = "ready_request_id_mismatch"
        await host.io.emit(
            "protocol",
            task_id=state.task_id,
            generation=state.generation,
            request_id=msg.get("request_id"),
            code=PROTO_UNKNOWN_REQUEST_ID,
            note="ready request_id mismatch",
            expected=state.init_rid,
            got=msg.get("request_id"),
        )
        await host.io.kill_worker(state.proc)
        return True
    if claimed_identity_mismatch(msg, state.task_id, state.generation) is not None:
        state.protocol_reason = "ready_identity_mismatch"
        await host.io.emit(
            "protocol",
            task_id=state.task_id,
            generation=state.generation,
            request_id=msg.get("request_id"),
            note="ready identity mismatch",
            expected_task_id=state.task_id,
            expected_generation=state.generation,
        )
        await host.io.kill_worker(state.proc)
        return True
    if state.phase != "ready":
        state.protocol_reason = "duplicate_ready"
        await host.io.emit(
            "protocol",
            task_id=state.task_id,
            generation=state.generation,
            request_id=msg.get("request_id"),
            note="ready received outside ready phase",
        )
        await host.io.kill_worker(state.proc)
        return True
    state.phase = "run"
    state.last_heartbeat = state.loop.time()
    state.handle.state = "RUNNING"
    await host.io.emit(
        "ready",
        task_id=state.task_id,
        request_id=msg.get("request_id"),
        generation=state.generation,
        pid=msg.get("pid"),
        proto=msg.get("proto"),
    )
    state.run_rid = host.next_rid()
    payload = host.run_payload(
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
        await _report_outbound_message_too_long(host, state.task_id, state.generation)
        await host.io.kill_worker(state.proc)
        return True
    if not await host.io.write_json(
        state.proc,
        run_msg,
        deadline=_stdin_deadline(state.wall_deadline),
    ):
        state.timeout_phase = "stdin"
        await host.io.emit("protocol", task_id=state.task_id, note="run_task write failed")
        await host.io.kill_worker(state.proc)
        return True
    await host.io.emit(
        "run_task",
        task_id=state.task_id,
        request_id=state.run_rid,
        generation=state.generation,
    )
    return False


async def _reject_response_chunk(
    response: ResponseHost, state: GenerationState, note: str, *, kill: bool = True, **payload: Any
) -> bool:
    """Reject a response chunk and fail the generation closed."""
    state.protocol_failure = (
        getattr(state, "protocol_failure", None) or "INVALID_RESPONSE_CHUNK"
    )
    await response.io.emit(
        "protocol",
        task_id=state.task_id,
        generation=state.generation,
        note=note,
        **payload,
    )
    proc = getattr(state, "proc", None)
    if kill and proc is not None:
        await response.io.kill_worker(proc)
    return True


async def handle_response_chunk_message(
    response: ResponseHost, state: GenerationState, msg: dict[str, Any]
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
        return await _reject_response_chunk(
            response,
            state, "response_chunk rejected: generation is already terminal"
        )
    parsed = response_chunk_values(msg, state.task_id, state.generation, state.run_rid)
    if isinstance(parsed, str):
        return await _reject_response_chunk(
            response,
            state,
            f"response_chunk rejected: {parsed}",
            expected_request_id=state.run_rid,
            got_request_id=msg.get("request_id"),
        )
    index, text, final = parsed
    previous = state.response_chunks.get(index)
    if index < state.response_next_index:
        if previous == (text, final):
            await response.io.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                request_id=state.run_rid,
                note="duplicate response_chunk ignored",
                chunk_index=index,
            )
            return False
        return await _reject_response_chunk(
            response,
            state,
            "response_chunk rejected: conflicting duplicate",
            chunk_index=index,
        )
    if index != state.response_next_index:
        return await _reject_response_chunk(
            response,
            state,
            "response_chunk rejected: sequence gap",
            expected_chunk_index=state.response_next_index,
            got_chunk_index=index,
        )
    if state.response_final_index is not None:
        return await _reject_response_chunk(
            response,
            state,
            "response_chunk rejected: chunk follows final",
            chunk_index=index,
        )
    chunk_bytes = len(text.encode("utf-8"))
    if state.response_bytes + chunk_bytes > MAX_RESPONSE_TOTAL_BYTES:
        return await _reject_response_chunk(
            response,
            state,
            "response_chunk rejected: generation response resource limit",
            response_bytes=state.response_bytes + chunk_bytes,
            limit=MAX_RESPONSE_TOTAL_BYTES,
        )
    rejected_bytes = response.reserve_response_bytes(chunk_bytes, False)
    if rejected_bytes is not None:
        return await _reject_response_chunk(
            response,
            state,
            "response_chunk rejected: session response resource limit",
            session_response_bytes=rejected_bytes,
            limit=MAX_RESPONSE_SESSION_BYTES,
        )
    state.response_chunks[index] = (text, final)
    state.response_next_index += 1
    state.response_bytes += chunk_bytes
    if final:
        state.response_final_index = index
    if final and await _flush_response_chunks(response, state):
        return True
    return False


async def _flush_response_chunks(response: ResponseHost, state: GenerationState) -> bool:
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
        return await _reject_response_chunk(
            response,
            state, f"response rejected: chunking failed ({exc})"
        )
    durable_bytes = len(raw.encode("utf-8"))
    raw_complete = state.response_final_index == state.response_next_index - 1
    rejected_bytes = response.reserve_response_bytes(durable_bytes, True)
    if rejected_bytes is not None:
        return await _reject_response_chunk(
            response,
            state,
            "response rejected: durable session response resource limit",
            session_response_bytes=rejected_bytes,
            limit=MAX_RESPONSE_DURABLE_SESSION_BYTES,
        )
    state.response_durable_chunks = {
        index: (chunk, raw_complete and index == len(durable_chunks) - 1)
        for index, chunk in enumerate(durable_chunks)
    }
    state.response_durable_bytes = durable_bytes
    state.response_durable_final_index = len(durable_chunks) - 1 if durable_chunks else None
    start = state.response_durable_next_index
    for index in range(start, len(durable_chunks)):
        chunk, final = state.response_durable_chunks[index]
        await response.io.emit(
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


def _response_completion_error(state: GenerationState, status: Any) -> str | None:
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


def _check_result_identity(
    state: GenerationState, msg: dict[str, Any]
) -> tuple[str | None, str | None, str | None]:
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
    return identity_note, protocol_request_id, event_request_id


def _build_result_event_payload(
    state: GenerationState,
    msg: dict[str, Any],
    *,
    invalid_fields: list[str],
    response_accepted: bool,
    completion_error: str | None,
    identity_note: str | None,
) -> dict[str, Any]:
    result_payload: dict[str, Any] = {"status": bounded_result_string(msg.get("status"))}
    if state.response_flushed:
        result_payload["response_chunk_count"] = state.response_durable_next_index
        result_payload["response_bytes"] = state.response_durable_bytes
    else:
        for field in ("response_chunk_count", "response_bytes"):
            if field in msg and field not in invalid_fields:
                result_payload[field] = msg[field]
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
    return result_payload


async def _enforce_result_protocol(
    response: ResponseHost,
    state: GenerationState,
    *,
    invalid_fields: list[str],
    identity_note: str | None,
    completion_error: str | None,
) -> None:
    proc = getattr(state, "proc", None)
    if invalid_fields:
        state.protocol_failure = state.protocol_failure or "INVALID_RESULT_ENVELOPE"
        await response.io.emit(
            "protocol",
            task_id=state.task_id,
            generation=state.generation,
            note="result rejected: invalid field(s)",
            fields=invalid_fields,
        )
        if proc is not None:
            await response.io.kill_worker(proc)
    if identity_note is not None and not invalid_fields and proc is not None:
        await response.io.kill_worker(proc)
    if completion_error is not None:
        state.protocol_failure = state.protocol_failure or "INCOMPLETE_RESPONSE"
        await response.io.emit(
            "protocol",
            task_id=state.task_id,
            generation=state.generation,
            note=f"result rejected: {completion_error}",
        )
        if proc is not None:
            await response.io.kill_worker(proc)


async def handle_result_message(
    response: ResponseHost, state: GenerationState, msg: dict[str, Any]
) -> None:
    ensure_response_state(state)
    identity_note, protocol_request_id, event_request_id = _check_result_identity(
        state, msg
    )
    if identity_note is not None:
        await response.io.emit(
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
        await response.io.emit(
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
        for field, attr in (
            ("response_chunk_count", "response_expected_count"),
            ("response_bytes", "response_expected_bytes"),
        ):
            if field in msg and field not in invalid_fields:
                setattr(state, attr, msg[field])
        # Failed/cancelled results can arrive with only a durable prefix;
        # flush that prefix through the same publication path. A succeeded
        # result with a missing final marker is also flushed so replay can
        # recover a safe prefix before the result is rejected.
        if state.response_next_index > 0 and not state.response_flushed:
            if await _flush_response_chunks(response, state):
                response_accepted = False
    completion_error = (
        _response_completion_error(state, msg.get("status"))
        if response_accepted and not invalid_fields and state.protocol_failure is None
        else None
    )
    result_payload = _build_result_event_payload(
        state,
        msg,
        invalid_fields=invalid_fields,
        response_accepted=response_accepted,
        completion_error=completion_error,
        identity_note=identity_note,
    )
    await response.io.emit(
        "result",
        task_id=state.task_id,
        request_id=event_request_id,
        generation=state.generation,
        **result_payload,
    )
    await _enforce_result_protocol(
        response,
        state,
        invalid_fields=invalid_fields,
        identity_note=identity_note,
        completion_error=completion_error,
    )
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
    host: GenerationHost, state: GenerationState, msg: dict[str, Any]
) -> None:
    invalid = invalid_context_checkpoint_fields(msg)
    if invalid:
        await host.io.emit(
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
        await host.io.emit(
            "protocol",
            task_id=state.task_id,
            generation=state.generation,
            note="context_checkpoint rejected: identity mismatch",
            expected_task_id=state.task_id,
            expected_generation=state.generation,
        )
        return
    host.task_epochs[state.task_id] = dict(msg)
    await record_context_checkpoint_conversation(
        host.child_host(),
        state.task_id,
        msg["checkpoint_ref"],
        msg["epoch"],
    )
    await host.io.emit(
        "context_checkpoint",
        task_id=state.task_id,
        generation=state.generation,
        epoch=msg.get("epoch"),
        turn=msg.get("turn"),
        checkpoint_ref=msg.get("checkpoint_ref"),
        cache_key=msg.get("cache_key"),
    )


async def _handle_context_epoch_advanced_message(
    host: GenerationHost, state: GenerationState, msg: dict[str, Any]
) -> None:
    invalid = invalid_context_epoch_advanced_fields(msg)
    if invalid:
        await host.io.emit(
            "protocol",
            task_id=state.task_id,
            generation=state.generation,
            note="context_epoch_advanced rejected: invalid field(s)",
            fields=invalid,
        )
        return
    if msg.get("task_id") != state.task_id or msg.get("generation") != state.generation:
        await host.io.emit(
            "protocol",
            task_id=state.task_id,
            generation=state.generation,
            note="context_epoch_advanced rejected: identity mismatch",
            expected_task_id=state.task_id,
            expected_generation=state.generation,
        )
        return
    active = host.task_epochs.get(state.task_id)
    if (
        active is None
        or active.get("epoch") != msg["folded_from_epoch"]
        or msg["epoch"] != msg["folded_from_epoch"] + 1
    ):
        await host.io.emit(
            "protocol",
            task_id=state.task_id,
            generation=state.generation,
            note="context_epoch_advanced rejected: stale transition",
        )
        return
    try:
        await asyncio.to_thread(
            validate_advanced_epoch_checkpoint,
            host.session_dir,
            state.task_id,
            state.generation,
            msg,
        )
    except (OSError, TypeError, ValueError):
        await host.io.emit(
            "protocol",
            task_id=state.task_id,
            generation=state.generation,
            note="context_epoch_advanced rejected: invalid checkpoint",
            fields=["checkpoint_ref"],
        )
        return
    await host.io.emit(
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
    host.task_epochs[state.task_id] = dict(msg)


async def _handle_compaction_notice_message(
    host: GenerationHost, state: GenerationState, msg: dict[str, Any], event_type: str
) -> None:
    invalid = invalid_compaction_notice_fields(msg, event_type)
    if invalid:
        await host.io.emit(
            "protocol",
            task_id=state.task_id,
            generation=state.generation,
            note=f"{event_type} rejected: invalid field(s)",
            fields=invalid,
        )
        return
    if msg.get("task_id") != state.task_id or msg.get("generation") != state.generation:
        await host.io.emit(
            "protocol",
            task_id=state.task_id,
            generation=state.generation,
            note=f"{event_type} rejected: identity mismatch",
            expected_task_id=state.task_id,
            expected_generation=state.generation,
        )
        return
    await host.io.emit(
        event_type,
        task_id=state.task_id,
        generation=state.generation,
        request_id=msg["request_id"],
        epoch=msg["epoch"],
        reason=msg["reason"],
    )


async def _handle_provider_boundary_degraded_message(
    host: GenerationHost, state: GenerationState, msg: dict[str, Any]
) -> None:
    invalid = invalid_provider_boundary_degraded_fields(msg)
    if invalid:
        await host.io.emit(
            "protocol",
            task_id=state.task_id,
            generation=state.generation,
            note="provider_boundary_degraded rejected: invalid field(s)",
            fields=invalid,
        )
        return
    if msg.get("task_id") != state.task_id or msg.get("generation") != state.generation:
        await host.io.emit(
            "protocol",
            task_id=state.task_id,
            generation=state.generation,
            note="provider_boundary_degraded rejected: identity mismatch",
            expected_task_id=state.task_id,
            expected_generation=state.generation,
        )
        return
    await host.io.emit(
        "provider_boundary_degraded",
        task_id=state.task_id,
        generation=state.generation,
        request_id=msg.get("request_id"),
        error_type=msg["error_type"],
    )


async def _handle_propose_child_message(
    host: GenerationHost, state: GenerationState, msg: dict[str, Any]
) -> None:
    invalid_fields = invalid_propose_child_fields(msg)
    if invalid_fields:
        await host.io.emit(
            "protocol",
            task_id=state.task_id,
            generation=state.generation,
            note="propose_child rejected: invalid field(s)",
            fields=invalid_fields,
        )
        return
    if msg.get("parent_task_id") != state.task_id:
        await host.io.emit(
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
    msg = {**msg, "_parent_budget": proposal_parent_budget(state)}
    host.pending_children.setdefault(state.task_id, []).append((state.generation, msg))


async def _handle_reuse_ready_message(
    host: GenerationHost, state: GenerationState, msg: dict[str, Any]
) -> bool:
    # Eval-3 ADOPT: the worker delivered its terminal result and waits for a
    # rebind init; keep the live process for the session pool instead of
    # letting it exit.
    if state.envelope is None or not state.correlated:
        state.protocol_reason = "reuse_ready_without_result"
        await host.io.emit(
            "protocol",
            task_id=state.task_id,
            generation=state.generation,
            error_type=state.protocol_reason,
            note="reuse_ready before a correlated terminal result",
        )
        await host.io.kill_worker(state.proc)
        return True
    state.reuse_ready = True
    state.keep_alive = True
    await host.io.emit(
        "reuse_ready",
        task_id=state.task_id,
        generation=state.generation,
        pid=msg.get("pid"),
    )
    return True


async def _handle_exit_message(
    host: GenerationHost, state: GenerationState, msg: dict[str, Any]
) -> bool:
    state.exit_reason = msg.get("reason")
    state.handle.exit_reason = state.exit_reason
    await host.io.emit(
        "exit",
        task_id=state.task_id,
        reason=state.exit_reason,
        generation=state.generation,
    )
    return True


async def _handle_heartbeat_message(
    host: GenerationHost, state: GenerationState, msg: dict[str, Any]
) -> None:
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
    await host.io.emit(
        "heartbeat",
        task_id=state.task_id,
        generation=state.generation,
        **forwarded,
    )


async def handle_checkpoint_message(
    emit: Callable[..., Awaitable[None]], state: GenerationState, msg: dict[str, Any]
) -> None:
    await emit(
        "checkpoint",
        task_id=state.task_id,
        turn=msg.get("turn"),
        state_ref=msg.get("state_ref"),
        generation=state.generation,
        commits_so_far=msg.get("commits_so_far"),
    )


async def _handle_usage_event_message(
    host: GenerationHost, state: GenerationState, msg: dict[str, Any]
) -> None:
    identity_valid = (
        msg.get("task_id") == state.task_id
        and type(msg.get("generation")) is int
        and msg.get("generation") == state.generation
    )
    if not identity_valid:
        await host.io.emit(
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
        await host.io.emit(
            "protocol",
            task_id=state.task_id,
            generation=state.generation,
            note="usage_event rejected: invalid field(s)",
            fields=invalid_fields,
        )
        return
    state.sandbox_failure_reason = sandbox_usage_reason(msg.get("failure_reason"))
    forwarded = {field: msg[field] for field in USAGE_EVENT_FORWARD_FIELDS if field in msg}
    await host.io.emit(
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
        and served in host.lanes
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
                release_lane(host.lanes, spec)
                spec["assigned_provider"] = served
                spec["fanout_config"] = {
                    **(spec.get("fanout_config") or {}),
                    "model": msg.get("model", configured.model),
                    "tier": configured.tier.value,
                }
                host.lanes[served].in_flight += 1
                spec["_lane_reserved"] = True
                host.lane_changed.set()
    if host.debt_store is not None:
        host.debt_store.record(msg)
        host.lane_changed.set()


async def handle_tool_or_pong_message(
    emit: Callable[..., Awaitable[None]], state: GenerationState, msg: dict[str, Any]
) -> None:
    mtype = msg.get("type")
    if mtype == "tool_output_delta":
        invalid_fields = invalid_tool_output_delta_fields(msg)
        if invalid_fields:
            await emit(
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
        await emit(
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
            await emit(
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
            await emit(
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
        await emit(
            "tool_event",
            task_id=state.task_id,
            generation=state.generation,
            **forwarded,
        )
        return
    await emit(
        "log",
        task_id=state.task_id,
        generation=state.generation,
        **forwarded,
    )


async def handle_tool_lifecycle_message(
    io: GenerationIO, state: GenerationState, msg: dict[str, Any]
) -> None:
    """Durably record one effectful-tool phase, then acknowledge it."""
    invalid_fields = invalid_tool_lifecycle_fields(msg)
    identity_note = claimed_identity_mismatch(msg, state.task_id, state.generation)
    if invalid_fields or identity_note is not None:
        # Sticky, like the sibling failure paths below: without the mark a
        # raced terminal envelope from this generation could still be
        # accepted as a valid result after the kill.
        state.protocol_failure = "TOOL_LIFECYCLE_INVALID"
        await io.emit(
            "protocol",
            task_id=state.task_id,
            generation=state.generation,
            note="tool lifecycle rejected: invalid identity or field(s)",
            fields=sorted(set(invalid_fields + ([identity_note] if identity_note else []))),
        )
        await io.kill_worker(state.proc)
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
        await io.emit(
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
        await io.write_json(state.proc, ack, deadline=_stdin_deadline(state.wall_deadline))
        state.protocol_failure = "TOOL_LIFECYCLE_DURABILITY_FAILED"
        await io.kill_worker(state.proc)
        return
    ack = {
        "type": "tool_lifecycle_ack",
        "task_id": state.task_id,
        "generation": state.generation,
        "tool_id": msg["tool_id"],
        "phase": event_kind.removeprefix("tool_"),
        "ok": True,
    }
    if not await io.write_json(
        state.proc,
        ack,
        deadline=_stdin_deadline(state.wall_deadline),
    ):
        state.protocol_failure = "TOOL_LIFECYCLE_ACK_WRITE_FAILED"
        await io.kill_worker(state.proc)


async def _handle_error_message(
    host: GenerationHost, state: GenerationState, msg: dict[str, Any]
) -> None:
    await host.io.emit(
        "log",
        task_id=state.task_id,
        generation=state.generation,
        stream="worker-error",
        error_type=msg.get("error_type"),
        message=str(msg.get("message", ""))[:512],
    )


async def _handle_log_message(
    host: GenerationHost, state: GenerationState, msg: dict[str, Any]
) -> None:
    await host.io.emit(
        "log",
        task_id=state.task_id,
        generation=state.generation,
        message=str(msg.get("message", ""))[:512],
    )


async def _handle_generation_protocol_message(
    host: GenerationHost, state: GenerationState, msg: dict[str, Any]
) -> bool | None:
    mtype = msg.get("type")
    if mtype == "ready":
        return await _handle_ready_message(host, state, msg)
    if mtype in ("result", "result_envelope"):
        await handle_result_message(host.response, state, msg)
        return state.protocol_failure is not None
    if mtype == "response_chunk":
        return await handle_response_chunk_message(host.response, state, msg)
    if mtype == "fatal_error":
        error_type = msg.get("error_type")
        state.protocol_failure = (
            error_type if isinstance(error_type, str) and error_type else "fatal_error"
        )
        await host.io.emit(
            "protocol",
            task_id=state.task_id,
            generation=state.generation,
            error_type=state.protocol_failure,
            note="worker fatal_error",
        )
        await host.io.kill_worker(state.proc)
        return True
    if mtype == "context_checkpoint":
        await _handle_context_checkpoint_message(host, state, msg)
        return False
    if mtype == "context_epoch_advanced":
        await _handle_context_epoch_advanced_message(host, state, msg)
        return False
    if mtype in {"compaction_failed", "compaction_deferred"}:
        await _handle_compaction_notice_message(host, state, msg, mtype)
        return False
    if mtype == "provider_boundary_degraded":
        await _handle_provider_boundary_degraded_message(host, state, msg)
        return False
    return None


async def _handle_generation_lifecycle_message(
    host: GenerationHost, state: GenerationState, msg: dict[str, Any]
) -> bool | None:
    mtype = msg.get("type")
    if mtype == "context_fork_skipped":
        await host.io.emit(
            "context_fork_skipped",
            task_id=state.task_id,
            generation=state.generation,
            reason=msg.get("reason"),
        )
        return False
    if mtype == "propose_child":
        await _handle_propose_child_message(host, state, msg)
        return False
    if mtype == "reuse_ready":
        return await _handle_reuse_ready_message(host, state, msg)
    if mtype in ("exit", "exit_message"):
        return await _handle_exit_message(host, state, msg)
    if mtype == "heartbeat":
        await _handle_heartbeat_message(host, state, msg)
        return False
    if mtype == "checkpoint":
        await handle_checkpoint_message(host.io.emit, state, msg)
        return False
    return None


async def _handle_generation_event_message(
    host: GenerationHost, state: GenerationState, msg: dict[str, Any]
) -> bool | None:
    mtype = msg.get("type")
    if mtype == "usage_event":
        await _handle_usage_event_message(host, state, msg)
        return False
    if isinstance(mtype, str) and mtype in TOOL_LIFECYCLE_KINDS:
        await handle_tool_lifecycle_message(host.io, state, msg)
        return False
    if mtype in ("tool_event", "tool_output_delta", "pong"):
        await handle_tool_or_pong_message(host.io.emit, state, msg)
        return False
    if mtype == "error":
        await _handle_error_message(host, state, msg)
        return False
    if mtype == "log":
        await _handle_log_message(host, state, msg)
        return False
    if mtype == "invalid_action":
        # The worker reports agent-loop strikes diagnostically; the
        # turn outcome itself arrives via the result envelope.
        await host.io.emit(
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
            await host.io.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                note="ok rejected: identity mismatch",
            )
        return False
    return None


async def _handle_generation_message(
    host: GenerationHost, state: GenerationState, msg: dict[str, Any]
) -> bool:
    mtype = msg.get("type")
    if protocol_version_mismatch(msg):
        state.protocol_failure = "PROTO_VERSION_MISMATCH"
        await host.io.emit(
            "protocol",
            task_id=state.task_id,
            generation=state.generation,
            error_type=state.protocol_failure,
            expected=PROTO,
            got=msg.get("proto"),
        )
        await host.io.kill_worker(state.proc)
        return True
    # Identity is optional for compatibility workers, but any non-null
    # claim must belong to this task generation. Result envelopes use a
    # strict three-field fence in _handle_result_message; ready performs
    # its request check before its dedicated identity fence.
    if mtype not in ("ready", "result", "result_envelope"):
        identity_field = claimed_identity_mismatch(msg, state.task_id, state.generation)
        if identity_field is not None:
            await host.io.emit(
                "protocol",
                task_id=state.task_id,
                generation=state.generation,
                note=f"{mtype} rejected: identity mismatch",
            )
            return False
    handled = await _handle_generation_protocol_message(host, state, msg)
    if handled is not None:
        return handled
    handled = await _handle_generation_lifecycle_message(host, state, msg)
    if handled is not None:
        return handled
    handled = await _handle_generation_event_message(host, state, msg)
    if handled is not None:
        return handled
    await host.io.emit(
        "protocol",
        task_id=state.task_id,
        type=mtype,
        note=f"unhandled message type {mtype!r}",
        generation=state.generation,
    )
    return False


async def _drive_generation_loop(host: GenerationHost, state: GenerationState) -> None:
    while True:
        if await _check_generation_deadline(host, state):
            break
        next_deadline = _generation_next_deadline(state)
        remaining = next_deadline - state.loop.time()
        try:
            msg = await asyncio.wait_for(state.messages.get(), max(remaining, 0.0))
        except TimeoutError:
            continue
        if msg is None:
            await _handle_generation_eof(host, state)
            break
        if await _handle_generation_message(host, state, msg):
            break


async def _cleanup_generation(host: GenerationHost, state: GenerationState) -> None:
    if not state.keep_alive:
        try:
            await asyncio.wait_for(state.proc.wait(), WORKER_EXIT_WAIT_S)
        except BaseException:
            try:
                await host.io.kill_worker(state.proc)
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


async def _finalize_generation(host: GenerationHost, state: GenerationState) -> GenerationOutcome:
    generation_proposals = take_generation_proposals(
        host.child_host(), state.task_id, state.generation
    )
    terminal_verdict = (
        state.envelope is not None
        and state.correlated
        and state.envelope.get("status")
        in ("succeeded", "failed", "cancelled", "suspended", "unresolvable")
        and (
            "response_valid" not in state.envelope
            or state.envelope.get("response_valid") is True
        )
        and _response_completion_error(state, state.envelope.get("status")) is None
    )
    protocol_failed = state.protocol_failure is not None or state.protocol_reason is not None
    if state.reuse_ready and not state.message_too_long and not protocol_failed:
        # The worker stays alive and owns no task state; the handle no
        # longer owns the process (the pool does). The generation verdict
        # is clean exactly when the terminal envelope is correlated.
        await _pool_return(host, state.proc, state.cmd, state.env)
        state.handle.proc = None
        return GenerationOutcome(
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
    return GenerationOutcome(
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


async def drive_generation(
    host: GenerationHost,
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
    # Keep the generation lifecycle visible: admission, I/O setup, drive,
    # probe (from the drive loop), cleanup, and finalization.
    admitted = await host.admit_generation(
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
    if isinstance(admitted, GenerationOutcome):
        return admitted
    state = admitted
    try:
        await _start_generation(host, state, ready_timeout)
        await _drive_generation_loop(host, state)
    except asyncio.CancelledError:
        try:
            await host.io.kill_worker(state.proc)
        except BaseException:
            pass
        raise
    finally:
        await _cleanup_generation(host, state)
    return await _finalize_generation(host, state)
