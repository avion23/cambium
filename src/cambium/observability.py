"""Event-sourced operator view of a Cambium session.

The reducer consumes the durable supervisor event stream and derives a compact
read model for terminal frontends.  It owns no runtime state and never reaches
into live workers: replaying the same ordered events produces the same agent
and usage view.  Optional checkpoint inspection adds context-trunk byte counts;
provider-reported token counts remain the authority for exact prompt usage.
"""

from __future__ import annotations

import hashlib
import json
from collections import deque
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from typing import Any

from .branch_model import finite_nonnegative
from .event_replay import is_recoverable_merge_failure
from .provider_scheduler import QuotaWindowSnapshot
from .stats import usage_breakdown
from .summary_trunk import SUMMARY_ENTRY_OPEN

_TERMINAL_STATES = frozenset({"succeeded", "failed", "cancelled", "exited", "rejected"})
_FAILURE_STATES = frozenset({"failed", "cancelled", "rejected"})
_ACTIVE_STATES = frozenset({"starting", "active", "merging"})
_STATE_PRIORITY = {
    "queued": 0,
    "starting": 1,
    "active": 2,
    "merging": 3,
    "exited": 4,
    "cancelled": 5,
    "rejected": 5,
    "failed": 6,
    "succeeded": 7,
}
_CONTEXT_EVENT_KINDS = frozenset(
    {
        "checkpoint",
        "context_checkpoint",
        "context_epoch_advanced",
        "context_resume",
        "context_fork",
        "context_fork_skipped",
        "compaction_deferred",
        "compaction_failed",
        "k0_rollover",
    }
)
_ASSIGNMENT_EVENT_KINDS = frozenset({"task_assigned", "child_admitted", "task_queued"})
_CHILD_TERMINAL_EVENT_KINDS = frozenset({"child_result", "child_failed", "child_rejected"})
_FAILURE_EVENT_KINDS = frozenset(
    {
        "worker_failed",
        "worker_terminated",
        "task_failed",
        "context_resume_failed",
        "fatal_error",
        "merge_failed",
        "join_invariant_failed",
    }
)
_RECOVERY_EVENT_KINDS = frozenset({"merge_committed", "resolver_succeeded"})
_STATUS_HISTORICAL_MARKER = "_status_historical"
_LONG_PROVIDER_CALL_S = 2.0


class ParallelismSignal(StrEnum):
    """Conservative post-hoc evidence about unused provider parallelism."""

    UNKNOWN = "unknown"
    NONE = "none"
    LIKELY = "likely"


@dataclass(frozen=True, slots=True)
class PhaseTimings:
    """Durations derived from durable event boundaries.

    Provider values are cumulative call latency. Child phase values are
    cumulative work and may overlap in wall time. ``join_resume_s`` is the
    strict post-child delay from the latest terminal child publication in a
    join batch to the parent's ``context_resume`` event.
    """

    provider_time_s: float = 0.0
    provider_time_samples: int = 0
    summary_time_s: float = 0.0
    summary_time_samples: int = 0
    child_admission_to_ready_s: float | None = None
    child_runtime_s: float | None = None
    child_integration_s: float | None = None
    join_resume_s: float | None = None


@dataclass(frozen=True, slots=True)
class AgentSnapshot:
    """One task/agent row in the operator read model."""

    task_id: str
    parent_task_id: str | None
    role: str
    state: str
    generation: int
    turn: int
    epoch: int
    provider: str | None
    model: str | None
    tool: str | None
    calls: int
    summary_calls: int
    input_tokens: int
    output_tokens: int
    cached_tokens: int
    total_tokens: int
    output_tokens_per_s: float | None
    estimated_cost_usd: float
    last_seq: int
    last_kind: str | None
    lineage: str = ""
    last_provider_cache_hit: bool | None = None
    phase: str | None = None
    assigned_provider: str | None = None
    assigned_model: str | None = None
    serving_provider: str | None = None
    serving_model: str | None = None
    provider_time_s: float = 0.0
    provider_time_samples: int = 0
    admission_to_ready_s: float | None = None
    runtime_s: float | None = None
    integration_s: float | None = None
    checkpoint_seq: int = 0
    usage_context_seq: int = 0
    compaction_deferrals: int = 0
    compaction_failures: int = 0
    k0_rollovers: int = 0
    context_fork_skipped: int = 0
    fork_skipped: bool = False
    last_compaction_error: str | None = None


@dataclass(frozen=True, slots=True)
class ContextSnapshot:
    """Latest known prompt/trunk shape for the selected root context."""

    task_id: str | None
    checkpoint_ref: str | None
    epoch: int
    exact_prompt_tokens: int | None
    active_context_bytes: int
    active_context_messages: int
    stable_head_bytes: int
    summary_trunk_bytes: int
    summary_segments: int
    raw_tail_bytes: int
    estimated_trunk_tokens: int
    estimated_raw_tail_tokens: int
    approximate: bool
    compaction_deferrals: int = 0
    compaction_failures: int = 0
    k0_rollovers: int = 0
    context_fork_skipped: int = 0
    fork_skipped: bool = False
    last_compaction_error: str | None = None


@dataclass(frozen=True, slots=True)
class RecentEvent:
    seq: int
    kind: str
    task_id: str | None
    detail: str


@dataclass(frozen=True, slots=True)
class SessionSnapshot:
    """Immutable session projection derived from one ordered event prefix."""

    session_status: str
    agents: tuple[AgentSnapshot, ...]
    active_agents: int
    queued_agents: int
    succeeded_agents: int
    failed_agents: int
    calls: int
    summary_calls: int
    input_tokens: int
    output_tokens: int
    cached_tokens: int
    total_tokens: int
    output_tokens_per_s: float
    estimated_cost_usd: float
    elapsed_s: float | None
    context: ContextSnapshot
    recent_events: tuple[RecentEvent, ...]
    last_seq: int
    quota_windows: tuple[QuotaWindowSnapshot, ...] = ()
    selected_task_id: str | None = None
    phase_timings: PhaseTimings = field(default_factory=PhaseTimings)
    missed_parallelism: ParallelismSignal = ParallelismSignal.UNKNOWN
    compaction_deferrals: int = 0
    compaction_failures: int = 0
    k0_rollovers: int = 0
    context_fork_skipped: int = 0


@dataclass(slots=True)
class _Agent:
    task_id: str
    parent_task_id: str | None = None
    state: str = "queued"
    lineage: str = ""
    generation: int = 0
    turn: int = 0
    epoch: int = 0
    provider: str | None = None
    model: str | None = None
    tool: str | None = None
    calls: int = 0
    summary_calls: int = 0
    input_tokens: int = 0
    output_tokens: int = 0
    cached_tokens: int = 0
    total_tokens: int = 0
    output_tokens_per_s: float | None = None
    estimated_cost_usd: float = 0.0
    last_seq: int = 0
    last_kind: str | None = None
    checkpoint_ref: str | None = None
    exact_prompt_tokens: int | None = None
    active_context_bytes: int = 0
    active_context_messages: int = 0
    summary_trunk_bytes: int = 0
    summary_segments: int = 0
    raw_tail_bytes: int = 0
    last_provider_cache_hit: bool | None = None
    phase: str | None = None
    assigned_provider: str | None = None
    assigned_model: str | None = None
    serving_provider: str | None = None
    serving_model: str | None = None
    merge_failure_pending: bool = False
    merge_failure_generation: int | None = None
    nonrecoverable_failure: bool = False
    restart_pending: bool = False
    provider_time_s: float = 0.0
    provider_time_samples: int = 0
    admission_to_ready_s: float | None = None
    runtime_s: float | None = None
    integration_s: float | None = None
    checkpoint_seq: int = 0
    usage_context_seq: int = 0
    compaction_deferrals: int = 0
    compaction_failures: int = 0
    k0_rollovers: int = 0
    context_fork_skipped: int = 0
    fork_skipped: bool = False
    last_compaction_error: str | None = None


def _payload(event: Mapping[str, Any]) -> Mapping[str, Any]:
    value = event.get("payload")
    return value if isinstance(value, Mapping) else {}


def _round_optional(value: float | None) -> float | None:
    return round(value, 6) if value is not None else None


def _count(value: Any) -> int:
    number = finite_nonnegative(value)
    return 0 if number is None else int(number)


def _usage_counts(payload: Mapping[str, Any]) -> tuple[int, int, int, int]:
    usage = payload.get("usage")
    if not isinstance(usage, Mapping):
        return 0, 0, 0, 0

    breakdown = usage_breakdown(usage)
    return (
        breakdown.total_input,
        breakdown.output,
        breakdown.cache_read,
        breakdown.total_tokens,
    )


def _event_fingerprint(event: Mapping[str, Any]) -> bytes:
    content = {key: value for key, value in event.items() if key != "seq"}
    try:
        encoded = json.dumps(
            content,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
            default=repr,
        ).encode("utf-8")
    except (TypeError, ValueError, UnicodeEncodeError):
        encoded = repr(content).encode("utf-8", "replace")
    return hashlib.sha256(encoded).digest()


def _event_monotonic_s(event: Mapping[str, Any]) -> float | None:
    number = finite_nonnegative(event.get("monotonic_ms"))
    return number / 1000.0 if number is not None else None


def _event_wall_s(event: Mapping[str, Any]) -> float | None:
    value = event.get("ts")
    if isinstance(value, str):
        try:
            value = float(value)
        except ValueError:
            return None
    return finite_nonnegative(value)


def _event_clock_time(event: Mapping[str, Any]) -> tuple[str, float] | None:
    """Return a finite event timestamp together with its clock domain."""
    monotonic = _event_monotonic_s(event)
    if monotonic is not None:
        return "monotonic", monotonic
    wall = _event_wall_s(event)
    return ("wall", wall) if wall is not None else None


def _interval_seconds(
    start: tuple[str, float] | None,
    end: tuple[str, float] | None,
) -> float | None:
    """Subtract only timestamps from the same non-regressing clock domain."""
    if start is None or end is None or start[0] != end[0] or end[1] < start[1]:
        return None
    return end[1] - start[1]


def _string(value: Any) -> str | None:
    return value if isinstance(value, str) and value else None


def _update_agent_position(
    agent: _Agent, kind: str, payload: Mapping[str, Any], seq: int, generation: Any
) -> None:
    agent.last_seq, agent.last_kind = seq, kind
    if type(generation) is int and generation >= 0:
        agent.generation = max(agent.generation, generation)
    turn = payload.get("turn")
    if type(turn) is int and turn >= 0:
        agent.turn = max(agent.turn, turn)


def _apply_assignment(agent: _Agent, kind: str, payload: Mapping[str, Any]) -> None:
    if kind not in _ASSIGNMENT_EVENT_KINDS:
        return
    if provider := _string(payload.get("assigned_provider")) or _string(payload.get("provider")):
        agent.assigned_provider = agent.provider = provider
    if model := _string(payload.get("model")):
        agent.assigned_model = agent.model = model


def _event_detail(kind: str, payload: Mapping[str, Any]) -> str:
    if kind == "tool_event" and payload.get("ok") is False:
        if value := _string(payload.get("error")):
            return value.replace("\n", " ")[:160]
    for key in (
        "message",
        "reason",
        "failure_reason",
        "status",
        "tool",
        "provider",
        "model",
        "assigned_provider",
    ):
        if value := _string(payload.get(key)):
            return value.replace("\n", " ")[:160]
    if kind == "usage_event":
        _, output_tokens, _, total_tokens = _usage_counts(payload)
        cache = payload.get("provider_cache_hit")
        cache_text = "hit" if cache is True else "miss" if cache is False else "?"
        return f"tokens={total_tokens} out={output_tokens} cache={cache_text}"
    return ""


def _terminal_state(status: Any) -> str | None:
    value = _string(status)
    if value in {"timeout", "unresolvable"}:
        return "failed"
    return value if value == "suspended" or value in _TERMINAL_STATES else None


def _set_state(agent: _Agent, state: str, *, reset_failure: bool = False) -> None:
    # Durable failure evidence is authoritative even when a provisional
    # terminal success arrived first.  A later non-recoverable failure must
    # not leave the operator view claiming success.
    if state in _FAILURE_STATES:
        agent.state = state
        agent.merge_failure_pending = False
        agent.merge_failure_generation = None
        agent.nonrecoverable_failure = True
        agent.restart_pending = False
        return
    if agent.state == "suspended" and state in {"starting", "active", "merging"}:
        agent.state = state
        return
    if state == "suspended" and agent.state not in _TERMINAL_STATES:
        agent.state = state
        agent.tool = None
        return
    if agent.state in _TERMINAL_STATES:
        if agent.state == "failed" and state == "starting" and reset_failure:
            agent.state = state
            agent.merge_failure_pending = False
            agent.merge_failure_generation = None
            agent.nonrecoverable_failure = False
            agent.restart_pending = False
        return
    if state in _TERMINAL_STATES:
        agent.state = state
        return
    if _STATE_PRIORITY.get(state, 0) >= _STATE_PRIORITY.get(agent.state, 0):
        agent.state = state


def _mark_merge_failure(agent: _Agent, payload: Mapping[str, Any], generation: Any) -> None:
    """Record merge failure while allowing a later durable recovery event.

    Merge conflicts and private observer diagnostics can both be followed by
    a committed merge or resolver success.  Keep the pending marker separate
    from worker/join failures so recovery cannot erase those failures.
    """
    if agent.nonrecoverable_failure:
        return
    agent.merge_failure_pending = True
    failure_generation = generation
    if type(failure_generation) is not int:
        failure_generation = payload.get("generation")
    agent.merge_failure_generation = failure_generation if type(failure_generation) is int else None
    if not is_recoverable_merge_failure("merge_failed", payload):
        agent.state = "failed"


def _clear_merge_failure(agent: _Agent, generation: Any) -> bool:
    """Clear a pending merge failure and publish the recovered success."""
    generation_matches = (
        type(generation) is int
        and agent.merge_failure_generation == generation
        and generation == agent.generation
    ) or (generation is None and agent.merge_failure_generation is None and agent.generation == 0)
    if not agent.merge_failure_pending or agent.nonrecoverable_failure or not generation_matches:
        return False
    agent.merge_failure_pending = False
    agent.merge_failure_generation = None
    agent.state = "succeeded"
    return True


def _context_lineage(kind: str, payload: Mapping[str, Any]) -> str | None:
    mode = payload.get("resolved_context_mode", payload.get("context_mode"))
    if kind == "context_fork_skipped":
        if payload.get("semantic_reuse") is True or mode == "semantic":
            return "semantic"
        reason = _string(payload.get("reason")) or ""
        if mode == "fresh" or reason.startswith("semantic summary reuse failed"):
            return "fresh"
        return None
    if kind == "context_fork":
        if payload.get("compatible") is True:
            return "exact"
        if payload.get("semantic_reuse") is True:
            return "semantic"
        return "fresh" if mode == "fresh" else ""
    if kind in {"context_checkpoint", "context_epoch_advanced"}:
        cache_key = payload.get("cache_key")
        if isinstance(cache_key, Mapping) and cache_key.get("redacted") is True:
            return "semantic"
    return None


def _message_bytes(messages: Sequence[Mapping[str, Any]]) -> int:
    try:
        return len(
            json.dumps(
                list(messages),
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        )
    except (TypeError, ValueError, UnicodeEncodeError):
        return 0


def _checkpoint_path(session_dir: Path, checkpoint_ref: str) -> Path | None:
    relative = Path(checkpoint_ref)
    session_root = session_dir.resolve()
    if relative.is_absolute():
        try:
            candidate = relative.resolve()
            candidate.relative_to(session_root)
        except (OSError, RuntimeError, ValueError):
            return None
        return candidate if candidate.is_file() else None
    if ".." in relative.parts:
        return None
    roots = (
        session_root / ".cambium" / "checkpoints",
        session_root / ".cambium" / "context",
        session_root / ".cambium" / "epochs",
        session_root / ".cambium",
        session_root,
    )
    for root in roots:
        try:
            candidate = (root / relative).resolve()
            candidate.relative_to(session_root)
        except (OSError, RuntimeError, ValueError):
            continue
        if candidate.is_file():
            return candidate
    return None


def _checkpoint_message_groups(
    document: Mapping[str, Any],
) -> tuple[list[Any], list[Any], int] | None:
    transcript = document.get("transcript")
    if isinstance(transcript, list):
        return transcript, [], 1
    source = document.get("content")
    source = source if isinstance(source, Mapping) else document
    provider_messages = source.get("provider_messages")
    continuation = source.get("continuation_suffix")
    if not isinstance(provider_messages, list) or not isinstance(continuation, list):
        return None
    return provider_messages, continuation, 2


def _read_checkpoint_context(
    session_dir: Path | None,
    checkpoint_ref: str | None,
) -> tuple[int, int, int, int, int] | None:
    """Return head, summary, segments, raw-tail, message-count byte metrics."""

    if session_dir is None or checkpoint_ref is None:
        return None
    path = _checkpoint_path(session_dir, checkpoint_ref)
    if path is None:
        return None
    try:
        raw = path.read_bytes()
        if len(raw) > 8 * 1024 * 1024:
            return None
        document = json.loads(raw)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(document, Mapping):
        return None
    groups = _checkpoint_message_groups(document)
    if groups is None:
        return None
    messages, suffix, head_len = groups
    if not all(isinstance(item, Mapping) for group in (messages, suffix) for item in group):
        return None

    head_count = min(head_len, len(messages))
    index = head_count
    while index < len(messages):
        content = messages[index].get("content")
        if not isinstance(content, str) or not content.startswith(SUMMARY_ENTRY_OPEN):
            break
        index += 1
    return (
        _message_bytes(messages[:head_count]),
        _message_bytes(messages[:index]),
        index - head_count,
        _message_bytes([*messages[index:], *suffix]),
        len(messages) + len(suffix),
    )


class ObservabilityState:
    """Incremental fold of durable events into an operator read model."""

    def __init__(self, *, recent_limit: int = 12) -> None:
        self._agents: dict[str, _Agent] = {}
        self._recent: deque[RecentEvent] = deque(maxlen=max(1, recent_limit))
        self._last_seq = 0
        self._synthetic_seq = 0
        self._unsequenced_hashes: deque[bytes] = deque(maxlen=64)
        self._first_mono: float | None = None
        self._last_mono: float | None = None
        self._mono_count = 0
        self._first_wall: float | None = None
        self._last_wall: float | None = None
        self._wall_count = 0
        self._timed_output_tokens = 0.0
        self._timed_output_latency_s = 0.0
        self._session_status = "idle"
        self._quota_windows: dict[tuple[str, str], QuotaWindowSnapshot] = {}
        self._provider_time_s = 0.0
        self._provider_time_samples = 0
        self._summary_time_s = 0.0
        self._summary_time_samples = 0
        self._child_ids: set[str] = set()
        self._child_parents: dict[str, str] = {}
        self._child_admitted_at: dict[str, tuple[str, float]] = {}
        self._child_ready_at: dict[str, tuple[str, float]] = {}
        self._child_run_at: dict[str, tuple[str, float]] = {}
        self._integration_started_at: dict[str, tuple[str, float]] = {}
        self._pending_join_terminal: dict[str, list[tuple[str, float]]] = {}
        self._child_admission_to_ready_s: float | None = None
        self._child_runtime_s: float | None = None
        self._child_integration_s: float | None = None
        self._join_resume_s: float | None = None
        self._alternative_lane_available: dict[str, bool] = {}
        self._long_root_calls: dict[str, int] = {}
        self._root_children: dict[str, set[str]] = {}
        self._checkpoint_context_cache: dict[
            tuple[Path, str, int, int], tuple[int, int, int, int, int]
        ] = {}

    @property
    def last_seq(self) -> int:
        return self._last_seq

    def _ensure_agent(self, task_id: str) -> _Agent:
        agent = self._agents.get(task_id)
        if agent is None:
            agent = _Agent(task_id=task_id)
            self._agents[task_id] = agent
        return agent

    @staticmethod
    def _child_identity(task_id: str | None, payload: Mapping[str, Any]) -> str | None:
        return _string(payload.get("child_task_id")) or task_id

    def _record_usage_phase(
        self, task_id: str | None, payload: Mapping[str, Any], historical_usage: bool
    ) -> None:
        latency = finite_nonnegative(payload.get("latency_s"))
        if latency is None:
            return
        self._provider_time_s += latency
        self._provider_time_samples += 1
        if payload.get("call_kind") == "summary":
            self._summary_time_s += latency
            self._summary_time_samples += 1
        if task_id is not None:
            agent = self._ensure_agent(task_id)
            agent.provider_time_s += latency
            agent.provider_time_samples += 1
        is_long_root_call = (
            not historical_usage
            and task_id is not None
            and payload.get("call_kind") != "summary"
            and _string(payload.get("failure_reason")) is None
            and payload.get("status") not in {"failed", "cancelled", "rejected", "timeout", "error"}
            and latency >= _LONG_PROVIDER_CALL_S
        )
        if is_long_root_call and task_id is not None:
            self._long_root_calls[task_id] = self._long_root_calls.get(task_id, 0) + 1

    def _record_child_terminal_phase(
        self, child_id: str, payload: Mapping[str, Any], timestamp: tuple[str, float]
    ) -> None:
        start = self._child_run_at.pop(child_id, None)
        ready = self._child_ready_at.pop(child_id, None)
        if start is None:
            start = ready
        elapsed = _interval_seconds(start, timestamp)
        if elapsed is not None:
            self._child_runtime_s = (self._child_runtime_s or 0.0) + elapsed
            agent = self._ensure_agent(child_id)
            agent.runtime_s = (agent.runtime_s or 0.0) + elapsed
        parent_id = _string(payload.get("parent_task_id")) or self._child_parents.get(child_id)
        if parent_id is not None:
            self._pending_join_terminal.setdefault(parent_id, []).append(timestamp)

    def _record_timed_phase_event(
        self,
        *,
        kind: str,
        task_id: str,
        payload: Mapping[str, Any],
        timestamp: tuple[str, float],
    ) -> None:
        if kind == "ready" and task_id in self._child_ids:
            elapsed = _interval_seconds(self._child_admitted_at.pop(task_id, None), timestamp)
            if elapsed is not None:
                self._child_admission_to_ready_s = (
                    self._child_admission_to_ready_s or 0.0
                ) + elapsed
                agent = self._ensure_agent(task_id)
                agent.admission_to_ready_s = (agent.admission_to_ready_s or 0.0) + elapsed
            self._child_ready_at[task_id] = timestamp
            return
        if kind == "run_task" and task_id in self._child_ids:
            self._child_run_at[task_id] = timestamp
            return
        child_id = self._child_identity(task_id, payload)
        terminal_child = kind in _CHILD_TERMINAL_EVENT_KINDS or (
            kind in {"result", "result_envelope"}
            and _terminal_state(payload.get("status"))
            in {"succeeded", "failed", "cancelled", "rejected"}
        )
        if terminal_child and child_id is not None and child_id in self._child_ids:
            self._record_child_terminal_phase(child_id, payload, timestamp)
            return
        if kind in {"child_integration_prepared", "merge_started"}:
            if child_id is not None and child_id in self._child_ids:
                self._integration_started_at[child_id] = timestamp
            return
        if kind in {"child_integrated", "merge_committed"}:
            if child_id is not None and child_id in self._child_ids:
                elapsed = _interval_seconds(
                    self._integration_started_at.pop(child_id, None), timestamp
                )
                if elapsed is not None:
                    self._child_integration_s = (self._child_integration_s or 0.0) + elapsed
                    agent = self._ensure_agent(child_id)
                    agent.integration_s = (agent.integration_s or 0.0) + elapsed
            return
        if kind == "context_resume":
            terminals = self._pending_join_terminal.pop(task_id, ())
            compatible = [
                mark[1] for mark in terminals if mark[0] == timestamp[0] and mark[1] <= timestamp[1]
            ]
            if compatible:
                elapsed = timestamp[1] - max(compatible)
                self._join_resume_s = (self._join_resume_s or 0.0) + elapsed

    def _record_phase_event(
        self,
        *,
        kind: str,
        task_id: str | None,
        payload: Mapping[str, Any],
        timestamp: tuple[str, float] | None,
        historical_usage: bool,
    ) -> None:
        """Fold event-derived timing without creating another persisted truth store."""
        if kind == "task_assigned" and task_id is not None:
            parent_id = _string(payload.get("parent_task_id"))
            if parent_id is not None and parent_id != task_id:
                self._child_ids.add(task_id)
                self._child_parents[task_id] = parent_id
            else:
                self._root_children[task_id] = set()
                self._long_root_calls[task_id] = 0
                self._alternative_lane_available.pop(task_id, None)
            lane = payload.get("alternative_lane_available")
            if type(lane) is bool and parent_id is None:
                self._alternative_lane_available[task_id] = lane
        if kind == "usage_event":
            self._record_usage_phase(task_id, payload, historical_usage)
        if kind == "child_admitted":
            child_id = _string(payload.get("child_task_id"))
            if child_id is None:
                return
            parent_id = _string(payload.get("parent_task_id")) or task_id
            self._child_ids.add(child_id)
            if parent_id is not None and parent_id != child_id:
                self._child_parents[child_id] = parent_id
                self._root_children.setdefault(parent_id, set()).add(child_id)
            if timestamp is not None:
                self._child_admitted_at[child_id] = timestamp
            return
        if timestamp is None or task_id is None:
            return
        self._record_timed_phase_event(
            kind=kind, task_id=task_id, payload=payload, timestamp=timestamp
        )

    def _phase_snapshot(self) -> PhaseTimings:
        return PhaseTimings(
            provider_time_s=round(self._provider_time_s, 6),
            provider_time_samples=self._provider_time_samples,
            summary_time_s=round(self._summary_time_s, 6),
            summary_time_samples=self._summary_time_samples,
            child_admission_to_ready_s=_round_optional(self._child_admission_to_ready_s),
            child_runtime_s=_round_optional(self._child_runtime_s),
            child_integration_s=_round_optional(self._child_integration_s),
            join_resume_s=_round_optional(self._join_resume_s),
        )

    def _parallelism_signal(self, root_task_id: str | None) -> ParallelismSignal:
        if root_task_id is None or root_task_id not in self._alternative_lane_available:
            return ParallelismSignal.UNKNOWN
        if not self._alternative_lane_available[root_task_id]:
            return ParallelismSignal.NONE
        if self._root_children.get(root_task_id):
            return ParallelismSignal.NONE
        if self._long_root_calls.get(root_task_id, 0) >= 2:
            return ParallelismSignal.LIKELY
        return ParallelismSignal.UNKNOWN

    def _apply_quota_windows(self, payload: Mapping[str, Any]) -> None:
        windows = payload.get("quota_windows", ())
        for window in windows if isinstance(windows, list | tuple) else ():
            if not isinstance(window, Mapping):
                continue
            provider = _string(window.get("provider"))
            name = _string(window.get("name"))
            if provider is None or name is None:
                continue
            self._quota_windows[provider, name] = QuotaWindowSnapshot(
                provider=provider,
                name=name,
                reset_at=finite_nonnegative(window.get("reset_at")) or 0.0,
                allowance_tokens=_count(window.get("allowance_tokens")),
                used_tokens=_count(window.get("used_tokens")),
                allowance_requests=_count(window.get("allowance_requests")),
                used_requests=_count(window.get("used_requests")),
                reserve_fraction=finite_nonnegative(window.get("reserve_fraction")) or 0.0,
            )

    def _apply_child_event(
        self,
        *,
        kind: str,
        payload: Mapping[str, Any],
        task_id: str | None,
        parent_id: str | None,
        child_id: str,
        seq: int,
        generation: Any,
    ) -> None:
        child = self._ensure_agent(child_id)
        relation_parent_id = parent_id or (task_id if task_id != child_id else None)
        if relation_parent_id is not None:
            child.parent_task_id = relation_parent_id
        child_epoch = payload.get("epoch")
        if kind in _CONTEXT_EVENT_KINDS and type(child_epoch) is int and child_epoch >= 0:
            child.epoch = max(child.epoch, child_epoch)
        if kind == "context_fork_skipped":
            child.fork_skipped = True
        if kind in _CHILD_TERMINAL_EVENT_KINDS:
            _update_agent_position(child, kind, payload, seq, generation)
            if kind == "child_failed":
                _set_state(child, "failed")
            elif kind == "child_rejected":
                _set_state(child, "rejected")
            else:
                status = _terminal_state(payload.get("status"))
                if status is not None:
                    _set_state(child, status)
        _apply_assignment(child, kind, payload)

    @classmethod
    def _apply_agent_lifecycle(
        cls,
        agent: _Agent,
        *,
        kind: str,
        payload: Mapping[str, Any],
        task_id: str,
        child_id: str | None,
        generation: Any,
        previous_generation: int,
        historical_usage: bool,
    ) -> None:
        if kind in {"task_assigned", "child_admitted", "task_queued"}:
            _set_state(agent, "queued")
        elif kind == "spawned":
            reset_failure = agent.restart_pending or (
                type(generation) is int and generation > previous_generation
            )
            _set_state(agent, "starting", reset_failure=reset_failure)
            agent.restart_pending = False
        elif kind in {"restart_scheduled", "recover"}:
            agent.restart_pending = True
        elif kind in {
            "ready",
            "run_task",
            "heartbeat",
            "tool_event",
            "tool_output_delta",
            "usage_event",
            *_CONTEXT_EVENT_KINDS,
        }:
            if not historical_usage and (
                kind not in {"context_fork", "context_fork_skipped"} or child_id in {None, task_id}
            ):
                _set_state(agent, "active")
        elif kind in {"task_suspended", "compaction_paused"}:
            _set_state(agent, "suspended")
        elif kind in {"merge_progress", "merge_started"}:
            _set_state(agent, "merging")
        elif kind in _FAILURE_EVENT_KINDS:
            if kind == "merge_failed":
                _mark_merge_failure(agent, payload, generation)
            else:
                _set_state(agent, "failed")
        else:
            cls._apply_agent_terminal_lifecycle(
                agent,
                kind=kind,
                payload=payload,
                task_id=task_id,
                child_id=child_id,
                generation=generation,
            )

    @staticmethod
    def _apply_agent_terminal_lifecycle(
        agent: _Agent,
        *,
        kind: str,
        payload: Mapping[str, Any],
        task_id: str,
        child_id: str | None,
        generation: Any,
    ) -> None:
        if kind in {"child_result", "child_failed"} and (child_id is None or child_id == task_id):
            if kind == "child_failed":
                _set_state(agent, "failed")
            else:
                status = _terminal_state(payload.get("status"))
                if status is not None:
                    _set_state(agent, status)
        elif kind == "result":
            status = _terminal_state(payload.get("status")) or _string(payload.get("status"))
            if status in {"succeeded", "failed", "cancelled", "rejected", "suspended"}:
                _set_state(agent, status)
        elif kind in _RECOVERY_EVENT_KINDS:
            if not _clear_merge_failure(agent, generation) and not agent.merge_failure_pending:
                _set_state(agent, "succeeded")
        elif kind == "merge_reconciled" and not agent.merge_failure_pending:
            _set_state(agent, "succeeded")
        elif kind == "exit" and agent.state != "suspended":
            _set_state(agent, "exited")
        elif kind == "reuse_ready" and agent.state not in _TERMINAL_STATES:
            _set_state(agent, "succeeded")
        elif kind in {"cancelled", "task_cancelled"}:
            _set_state(agent, "cancelled")

    @staticmethod
    def _apply_agent_routing(
        agent: _Agent,
        *,
        kind: str,
        payload: Mapping[str, Any],
        task_id: str,
        child_id: str | None,
        historical_usage: bool,
    ) -> None:
        if child_id is None or child_id == task_id:
            _apply_assignment(agent, kind, payload)
        if historical_usage or kind != "usage_event":
            return
        serving_provider = _string(payload.get("provider"))
        serving_model = _string(payload.get("model"))
        if serving_provider is not None:
            agent.serving_provider = serving_provider
        if serving_model is not None:
            agent.serving_model = serving_model
        if payload.get("call_kind") == "summary":
            return
        incumbent = agent.assigned_provider or agent.provider
        genuine_fallback = bool(
            serving_provider
            and incumbent
            and serving_provider != incumbent
            and payload.get("call_kind") == "agent"
            and not _string(payload.get("failure_reason"))
            and _string(payload.get("fell_back_from")) == incumbent
        )
        if incumbent is None or serving_provider == incumbent or genuine_fallback:
            if serving_provider is not None:
                agent.assigned_provider = agent.provider = serving_provider
            if serving_model is not None:
                agent.assigned_model = agent.model = serving_model

    def _apply_agent_usage(
        self, agent: _Agent, payload: Mapping[str, Any], historical_usage: bool, arrival_seq: int
    ) -> None:
        input_tokens, output_tokens, cached_tokens, total_tokens = _usage_counts(payload)
        agent.calls += 1
        if payload.get("call_kind") == "summary":
            agent.summary_calls += 1
        cache_hit = payload.get("provider_cache_hit")
        agent.last_provider_cache_hit = cache_hit if type(cache_hit) is bool else None
        agent.input_tokens += input_tokens
        agent.output_tokens += output_tokens
        agent.cached_tokens += cached_tokens
        agent.total_tokens += total_tokens
        latency = finite_nonnegative(payload.get("latency_s"))
        usage = payload.get("usage")
        measured_output = None
        if isinstance(usage, Mapping):
            measured_output = finite_nonnegative(usage.get("output_tokens"))
            if measured_output is None:
                measured_output = finite_nonnegative(usage.get("completion_tokens"))
        if measured_output is not None and latency is not None and latency > 0:
            agent.output_tokens_per_s = measured_output / latency
            self._timed_output_tokens += measured_output
            self._timed_output_latency_s += latency
        else:
            agent.output_tokens_per_s = None
        cost = finite_nonnegative(payload.get("estimated_cost_usd"))
        if cost is not None:
            agent.estimated_cost_usd += cost
        if not historical_usage and input_tokens > 0:
            agent.exact_prompt_tokens = input_tokens
        if not historical_usage:
            updated_context = False
            for field in (
                "active_context_bytes",
                "active_context_messages",
                "summary_trunk_bytes",
                "summary_segments",
                "raw_tail_bytes",
            ):
                value = payload.get(field)
                if type(value) is int and value >= 0:
                    setattr(agent, field, value)
                    updated_context = True
            if updated_context:
                agent.usage_context_seq = arrival_seq
            if (
                agent.lineage == ""
                and (agent.context_fork_skipped > 0 or agent.fork_skipped)
                and (_string(payload.get("fork_of")) is not None or agent.summary_segments > 0)
            ):
                agent.lineage = "semantic"

    @staticmethod
    def _record_context_telemetry(agent: _Agent, kind: str, payload: Mapping[str, Any]) -> None:
        if kind == "compaction_deferred":
            agent.compaction_deferrals += 1
            agent.last_compaction_error = (
                _string(payload.get("reason")) or agent.last_compaction_error
            )
        elif kind == "compaction_failed":
            agent.compaction_failures += 1
            agent.last_compaction_error = (
                _string(payload.get("reason")) or agent.last_compaction_error
            )
        elif kind == "k0_rollover":
            agent.k0_rollovers += 1
            agent.last_compaction_error = None
        elif kind == "context_epoch_advanced":
            reason = (_string(payload.get("reason")) or "").casefold()
            if "k0" in reason or "rollover" in reason:
                agent.k0_rollovers += 1
            agent.last_compaction_error = None
        elif kind == "context_checkpoint":
            agent.last_compaction_error = None
        elif kind == "context_fork_skipped":
            agent.context_fork_skipped += 1

    @classmethod
    def _apply_agent_context(
        cls, agent: _Agent, kind: str, payload: Mapping[str, Any], arrival_seq: int
    ) -> None:
        cls._record_context_telemetry(agent, kind, payload)
        checkpoint_ref = _string(payload.get("checkpoint_ref")) or _string(payload.get("state_ref"))
        if checkpoint_ref is not None:
            agent.checkpoint_ref = checkpoint_ref
            agent.checkpoint_seq = arrival_seq
        cache_key = payload.get("cache_key")
        if not isinstance(cache_key, Mapping):
            return
        if agent.usage_context_seq == 0:
            for key, attr in (
                ("prefix_bytes", "active_context_bytes"),
                ("message_count", "active_context_messages"),
            ):
                value = cache_key.get(key)
                if type(value) is int and value >= 0:
                    setattr(agent, attr, value)
                    agent.checkpoint_seq = arrival_seq

    def _apply_task_event(
        self,
        *,
        kind: str,
        payload: Mapping[str, Any],
        task_id: str,
        parent_id: str | None,
        child_id: str | None,
        seq: int,
        generation: Any,
        historical_usage: bool,
    ) -> None:
        agent = self._ensure_agent(task_id)
        previous_generation = agent.generation
        if parent_id is not None and task_id != parent_id:
            agent.parent_task_id = parent_id
        if not historical_usage:
            _update_agent_position(agent, kind, payload, seq, generation)
        self._apply_agent_lifecycle(
            agent,
            kind=kind,
            payload=payload,
            task_id=task_id,
            child_id=child_id,
            generation=generation,
            previous_generation=previous_generation,
            historical_usage=historical_usage,
        )
        if not historical_usage:
            epoch = payload.get("epoch")
            if type(epoch) is int and epoch >= 0:
                agent.epoch = max(agent.epoch, epoch)
        self._apply_agent_routing(
            agent,
            kind=kind,
            payload=payload,
            task_id=task_id,
            child_id=child_id,
            historical_usage=historical_usage,
        )
        if not historical_usage:
            if kind == "heartbeat":
                phase = _string(payload.get("phase"))
                agent.phase = phase.casefold().replace("_", "-") if phase is not None else None
            if "tool" in payload and payload.get("tool") is None:
                agent.tool = None
            else:
                tool = _string(payload.get("tool"))
                if tool is not None:
                    agent.tool = tool
        if kind == "usage_event":
            self._apply_agent_usage(agent, payload, historical_usage, self._synthetic_seq)
        if kind in _CONTEXT_EVENT_KINDS and not historical_usage:
            self._apply_agent_context(agent, kind, payload, self._synthetic_seq)

    def _apply_session_status(
        self, kind: str, payload: Mapping[str, Any], task_id: str | None, historical_usage: bool
    ) -> None:
        if kind in {"session_started", "session_resumed"}:
            self._session_status = "running"
        elif kind == "session_ended":
            self._session_status = _string(payload.get("session_status")) or "ended"
            statuses = payload.get("results")
            if isinstance(statuses, Mapping):
                for raw_task_id, raw_status in statuses.items():
                    status_task_id = _string(raw_task_id)
                    status = _terminal_state(raw_status)
                    if status_task_id is not None and status is not None:
                        _set_state(self._ensure_agent(status_task_id), status)
        elif kind in {"session_cancelled", "shutdown"}:
            self._session_status = "cancelled"
        elif (
            self._session_status == "idle"
            and task_id is not None
            and not historical_usage
            and kind not in {"task_suspended", "result", "exit", "worktree_salvaged"}
        ) or (
            self._session_status == "suspended"
            and not historical_usage
            and kind in {"spawned", "ready", "run_task", "context_resume", "task_assigned"}
        ):
            self._session_status = "running"

    def _record_clock_bounds(self, event: Mapping[str, Any]) -> None:
        monotonic = _event_monotonic_s(event)
        if monotonic is not None:
            self._mono_count += 1
            if self._first_mono is None:
                self._first_mono = monotonic
            self._last_mono = monotonic
        wall = _event_wall_s(event)
        if wall is not None:
            self._wall_count += 1
            if self._first_wall is None:
                self._first_wall = wall
            self._last_wall = wall

    def _elapsed_s(self) -> float | None:
        if (
            self._first_mono is not None
            and self._last_mono is not None
            and (self._mono_count >= 2 or self._wall_count < 2)
        ):
            return max(0.0, self._last_mono - self._first_mono)
        if self._first_wall is not None and self._last_wall is not None:
            return max(0.0, self._last_wall - self._first_wall)
        return None

    def apply(self, event: Mapping[str, Any]) -> None:
        if not isinstance(event, Mapping):
            return
        raw_seq = event.get("seq")
        valid_seq = raw_seq if type(raw_seq) is int and raw_seq > 0 else None
        if valid_seq is None:
            fingerprint = _event_fingerprint(event)
            if fingerprint in self._unsequenced_hashes:
                return
            self._unsequenced_hashes.append(fingerprint)
        elif valid_seq <= self._last_seq:
            return
        self._synthetic_seq += 1
        seq = valid_seq if valid_seq is not None else self._synthetic_seq
        if valid_seq is not None:
            self._last_seq = max(self._last_seq, valid_seq)
        kind = _string(event.get("kind")) or "event"
        payload = _payload(event)
        task_id = _string(event.get("task_id"))
        historical_usage = kind == "usage_event" and event.get(_STATUS_HISTORICAL_MARKER) is True
        generation = event.get("generation")
        clock = _event_clock_time(event)
        self._record_clock_bounds(event)
        if kind == "usage_event":
            self._apply_quota_windows(payload)
        parent_id = _string(payload.get("parent_task_id"))
        child_id = _string(payload.get("child_task_id"))
        if child_id is not None:
            self._apply_child_event(
                kind=kind,
                payload=payload,
                task_id=task_id,
                parent_id=parent_id,
                child_id=child_id,
                seq=seq,
                generation=generation,
            )
        lineage = _context_lineage(kind, payload)
        if lineage is not None and (lineage_task_id := child_id or task_id) is not None:
            target_agent = self._ensure_agent(lineage_task_id)
            if not (
                kind == "context_fork_skipped"
                and lineage == "fresh"
                and target_agent.lineage == "semantic"
            ):
                target_agent.lineage = lineage
        if task_id is not None:
            self._apply_task_event(
                kind=kind,
                payload=payload,
                task_id=task_id,
                parent_id=parent_id,
                child_id=child_id,
                seq=seq,
                generation=generation,
                historical_usage=historical_usage,
            )
        self._record_phase_event(
            kind=kind,
            task_id=task_id,
            payload=payload,
            timestamp=clock,
            historical_usage=historical_usage,
        )
        self._apply_session_status(kind, payload, task_id, historical_usage)
        self._recent.append(
            RecentEvent(seq=seq, kind=kind, task_id=task_id, detail=_event_detail(kind, payload))
        )

    def extend(self, events: Sequence[Mapping[str, Any]]) -> None:
        for event in events:
            self.apply(event)

    def seed_context(self, context: ContextSnapshot) -> None:
        """Carry the last durable context into a new live-turn fold."""
        task_id = _string(context.task_id)
        if task_id is None:
            return
        agent = self._ensure_agent(task_id)
        if context.checkpoint_ref is not None:
            agent.checkpoint_ref = context.checkpoint_ref
        agent.epoch = max(agent.epoch, context.epoch)
        agent.exact_prompt_tokens = context.exact_prompt_tokens
        agent.active_context_bytes = context.active_context_bytes
        agent.active_context_messages = context.active_context_messages
        agent.summary_trunk_bytes = context.summary_trunk_bytes
        agent.summary_segments = context.summary_segments
        agent.raw_tail_bytes = context.raw_tail_bytes

    def _checkpoint_context(
        self,
        session_dir: Path | None,
        checkpoint_ref: str | None,
    ) -> tuple[int, int, int, int, int] | None:
        if session_dir is None or checkpoint_ref is None:
            return None
        path = _checkpoint_path(session_dir, checkpoint_ref)
        if path is None:
            return _read_checkpoint_context(session_dir, checkpoint_ref)
        try:
            st = path.stat()
        except OSError:
            return None
        key = (session_dir, checkpoint_ref, st.st_mtime_ns, st.st_size)
        cached = self._checkpoint_context_cache.get(key)
        if cached is not None:
            return cached
        metrics = _read_checkpoint_context(session_dir, checkpoint_ref)
        if metrics is not None:
            stale = [
                existing
                for existing in self._checkpoint_context_cache
                if existing[0] == session_dir and existing[1] == checkpoint_ref
            ]
            for existing in stale:
                del self._checkpoint_context_cache[existing]
            self._checkpoint_context_cache[key] = metrics
        return metrics

    def _root_task_id(self) -> str | None:
        return next(
            (agent.task_id for agent in self._agents.values() if agent.parent_task_id is None),
            next(iter(self._agents), None),
        )

    def snapshot(self, *, session_dir: str | Path | None = None) -> SessionSnapshot:
        root_task_id = self._root_task_id()
        snapshots: list[AgentSnapshot] = []
        calls = summary_calls = input_tokens = output_tokens = cached_tokens = total_tokens = 0
        active_agents = queued_agents = succeeded_agents = failed_agents = 0
        cost = rate = 0.0
        for agent in self._agents.values():
            role = "main" if agent.task_id == root_task_id else "sub"
            calls += agent.calls
            summary_calls += agent.summary_calls
            input_tokens += agent.input_tokens
            output_tokens += agent.output_tokens
            cached_tokens += agent.cached_tokens
            total_tokens += agent.total_tokens
            cost += agent.estimated_cost_usd
            active_agents += agent.state in _ACTIVE_STATES
            queued_agents += agent.state == "queued"
            succeeded_agents += agent.state == "succeeded"
            failed_agents += agent.state in _FAILURE_STATES
            if agent.state in _ACTIVE_STATES and agent.output_tokens_per_s is not None:
                rate += agent.output_tokens_per_s
            snapshots.append(
                AgentSnapshot(
                    task_id=agent.task_id,
                    parent_task_id=agent.parent_task_id,
                    role=role,
                    state=agent.state,
                    lineage=agent.lineage,
                    generation=agent.generation,
                    turn=agent.turn,
                    epoch=agent.epoch,
                    provider=agent.provider,
                    model=agent.model,
                    tool=agent.tool,
                    calls=agent.calls,
                    summary_calls=agent.summary_calls,
                    input_tokens=agent.input_tokens,
                    output_tokens=agent.output_tokens,
                    cached_tokens=agent.cached_tokens,
                    total_tokens=agent.total_tokens,
                    output_tokens_per_s=agent.output_tokens_per_s,
                    estimated_cost_usd=round(agent.estimated_cost_usd, 6),
                    last_seq=agent.last_seq,
                    last_kind=agent.last_kind,
                    last_provider_cache_hit=agent.last_provider_cache_hit,
                    phase=agent.phase,
                    assigned_provider=agent.assigned_provider,
                    assigned_model=agent.assigned_model,
                    serving_provider=agent.serving_provider,
                    serving_model=agent.serving_model,
                    provider_time_s=round(agent.provider_time_s, 6),
                    provider_time_samples=agent.provider_time_samples,
                    admission_to_ready_s=_round_optional(agent.admission_to_ready_s),
                    runtime_s=_round_optional(agent.runtime_s),
                    integration_s=_round_optional(agent.integration_s),
                    compaction_deferrals=agent.compaction_deferrals,
                    compaction_failures=agent.compaction_failures,
                    k0_rollovers=agent.k0_rollovers,
                    context_fork_skipped=agent.context_fork_skipped,
                    fork_skipped=agent.fork_skipped,
                    last_compaction_error=agent.last_compaction_error,
                )
            )

        if active_agents == 0 and self._timed_output_latency_s > 0:
            rate = self._timed_output_tokens / self._timed_output_latency_s

        context_agent = self._agents.get(root_task_id) if root_task_id is not None else None
        if context_agent is None or context_agent.checkpoint_ref is None:
            context_agent = next(
                (
                    agent
                    for agent in reversed(self._agents.values())
                    if agent.checkpoint_ref is not None
                ),
                context_agent,
            )

        resolved_session_dir = (
            Path(session_dir).expanduser().resolve() if session_dir is not None else None
        )
        checkpoint_metrics = self._checkpoint_context(
            resolved_session_dir,
            context_agent.checkpoint_ref if context_agent is not None else None,
        )
        context_source = context_agent or _Agent(task_id="")
        stable_head_bytes = 0
        summary_trunk_bytes = context_source.summary_trunk_bytes
        summary_segments = context_source.summary_segments
        raw_tail_bytes = context_source.raw_tail_bytes
        active_context_messages = context_source.active_context_messages
        if checkpoint_metrics is not None:
            (
                stable_head_bytes,
                checkpoint_trunk_bytes,
                checkpoint_segments,
                checkpoint_raw_bytes,
                checkpoint_messages,
            ) = checkpoint_metrics
            if context_source.usage_context_seq <= context_source.checkpoint_seq:
                summary_trunk_bytes = checkpoint_trunk_bytes
                summary_segments = checkpoint_segments
                raw_tail_bytes = checkpoint_raw_bytes
                active_context_messages = checkpoint_messages
            else:
                summary_trunk_bytes = summary_trunk_bytes or checkpoint_trunk_bytes
                summary_segments = summary_segments or checkpoint_segments
                raw_tail_bytes = raw_tail_bytes or checkpoint_raw_bytes
                active_context_messages = active_context_messages or checkpoint_messages
        active_context_bytes = (
            summary_trunk_bytes + raw_tail_bytes
            if summary_trunk_bytes or raw_tail_bytes
            else context_source.active_context_bytes
        )
        context = ContextSnapshot(
            task_id=context_agent.task_id if context_agent is not None else None,
            checkpoint_ref=context_source.checkpoint_ref,
            epoch=context_source.epoch,
            exact_prompt_tokens=context_source.exact_prompt_tokens,
            active_context_bytes=active_context_bytes,
            active_context_messages=active_context_messages,
            stable_head_bytes=stable_head_bytes,
            summary_trunk_bytes=summary_trunk_bytes,
            summary_segments=summary_segments,
            raw_tail_bytes=raw_tail_bytes,
            estimated_trunk_tokens=round(summary_trunk_bytes / 4),
            estimated_raw_tail_tokens=round(raw_tail_bytes / 4),
            approximate=True,
            compaction_deferrals=context_source.compaction_deferrals,
            compaction_failures=context_source.compaction_failures,
            k0_rollovers=context_source.k0_rollovers,
            context_fork_skipped=context_source.context_fork_skipped,
            fork_skipped=context_source.fork_skipped,
            last_compaction_error=context_source.last_compaction_error,
        )

        elapsed_s = self._elapsed_s()
        return SessionSnapshot(
            session_status=self._session_status,
            agents=tuple(snapshots),
            active_agents=active_agents,
            queued_agents=queued_agents,
            succeeded_agents=succeeded_agents,
            failed_agents=failed_agents,
            calls=calls,
            summary_calls=summary_calls,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            cached_tokens=cached_tokens,
            total_tokens=total_tokens,
            output_tokens_per_s=rate,
            estimated_cost_usd=round(cost, 6),
            elapsed_s=elapsed_s,
            context=context,
            recent_events=tuple(self._recent),
            last_seq=self._last_seq,
            quota_windows=tuple(self._quota_windows[key] for key in sorted(self._quota_windows)),
            phase_timings=self._phase_snapshot(),
            missed_parallelism=self._parallelism_signal(root_task_id),
            compaction_deferrals=sum(a.compaction_deferrals for a in self._agents.values()),
            compaction_failures=sum(a.compaction_failures for a in self._agents.values()),
            k0_rollovers=sum(a.k0_rollovers for a in self._agents.values()),
            context_fork_skipped=sum(a.context_fork_skipped for a in self._agents.values()),
        )


def snapshot_from_events(
    events: Sequence[Mapping[str, Any]],
    *,
    session_dir: str | Path | None = None,
    recent_limit: int = 12,
) -> SessionSnapshot:
    state = ObservabilityState(recent_limit=recent_limit)
    state.extend(events)
    return state.snapshot(session_dir=session_dir)


__all__ = [
    "AgentSnapshot",
    "ContextSnapshot",
    "ObservabilityState",
    "ParallelismSignal",
    "PhaseTimings",
    "RecentEvent",
    "SessionSnapshot",
    "snapshot_from_events",
]
