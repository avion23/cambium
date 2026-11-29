"""Bounded reconstruction of the terminal transcript from durable session history."""

from __future__ import annotations

import json
import math
import sqlite3
from collections import OrderedDict, deque
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from ..interactive import InteractiveSession
from ..observability import ObservabilityState, SessionSnapshot
from ..store import StoreError, iter_event_pages
from ..supervisor import reconstruct_response
from ..textutil import sanitize_terminal_text
from ..worker import MAX_RESPONSE_DURABLE_CHUNKS
from .event_kinds import (
    ASSISTANT_STREAM_KINDS,
    CHILD_RESULT_KINDS,
    CHILD_START_KINDS,
    FAILURE_EVENT_KINDS,
    PARENT_RESUME_KINDS,
    PARENT_WAIT_KINDS,
    TOOL_STREAM_KINDS,
)
from .formatting import format_duration
from .transcript import Transcript


def _event_payload(event: Mapping[str, Any]) -> Mapping[str, Any]:
    value = event.get("payload")
    return value if isinstance(value, Mapping) else {}


def _event_text(payload: Mapping[str, Any], *keys: str) -> str | None:
    for key in keys:
        value = payload.get(key)
        if isinstance(value, str) and value.strip():
            return value
    return None


def _response_identity(event: Mapping[str, Any]) -> tuple[str, int, str] | None:
    """Return a complete trusted response identity from an event envelope."""
    task_id = event.get("task_id")
    generation = event.get("generation")
    request_id = event.get("request_id")
    if (
        not isinstance(task_id, str)
        or not task_id
        or type(generation) is not int
        or generation <= 0
        or not isinstance(request_id, str)
        or not request_id
    ):
        return None
    return task_id, generation, request_id


def _without_result_text(event: Mapping[str, Any]) -> Mapping[str, Any]:
    """Remove compact result prose when durable response chunks are present."""
    payload = event.get("payload")
    if not isinstance(payload, Mapping) or not any(
        key in payload for key in ("summary", "assistant_text", "output_text")
    ):
        return event
    stripped = dict(payload)
    for key in ("summary", "assistant_text", "output_text"):
        stripped.pop(key, None)
    sanitized = dict(event)
    sanitized["payload"] = stripped
    return sanitized


def _restore_result_summary(turn_dir: Path) -> str | None:
    result_path = turn_dir / ".cambium" / "result.json"
    try:
        with result_path.open(encoding="utf-8") as stream:
            document = json.load(stream)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(document, Mapping):
        return None
    summary = document.get("summary")
    return summary if isinstance(summary, str) and summary.strip() else None


_RESPONSE_IDENTITY_FIELDS = ("task_id", "generation", "request_id")
_RESPONSE_FAILURE_KINDS = frozenset(
    {
        "worker_failed",
        "task_failed",
        "worker_terminated",
        "join_invariant_failed",
        "merge_failed",
    }
)


@dataclass
class _ResponseLifecycleIndex:
    latest: dict[tuple[str, int | None, str | None], tuple[int, bool]] = field(default_factory=dict)
    latest_session: tuple[int, bool] | None = None

    def _remember_latest(
        self, key: tuple[str, int | None, str | None], sequence: int, blocked: bool
    ) -> None:
        previous = self.latest.get(key)
        if previous is None or sequence > previous[0]:
            self.latest[key] = (sequence, blocked)

    def _remember_lifecycle(
        self,
        event: Mapping[str, Any],
        sequence: int,
        blocked: bool,
        *,
        clear: bool = False,
    ) -> None:
        task_id = event.get("task_id")
        if not isinstance(task_id, str):
            return
        generation = event.get("generation")
        if (clear or generation is not None) and type(generation) is not int:
            return
        request_id = event.get("request_id")
        if request_id is None or isinstance(request_id, str):
            self._remember_latest((task_id, generation, request_id), sequence, blocked)

    def observe(self, sequence: int, event: Mapping[str, Any]) -> None:
        kind = event.get("kind")
        payload = event.get("payload")
        if kind in _RESPONSE_FAILURE_KINDS:
            recoverable_merge = (
                kind == "merge_failed"
                and isinstance(payload, Mapping)
                and payload.get("internal") is True
                and payload.get("recoverable") is True
            )
            if not recoverable_merge:
                self._remember_lifecycle(event, sequence, True)
        elif kind in {"merge_committed", "resolver_succeeded"}:
            self._remember_lifecycle(event, sequence, False, clear=True)
        elif kind == "exit":
            reason = payload.get("reason") if isinstance(payload, Mapping) else None
            if reason not in {"done", "succeeded", "success"}:
                self._remember_lifecycle(event, sequence, True)
        elif kind == "session_ended" and isinstance(payload, Mapping):
            if payload.get("session_status") == "cancelled":
                self.latest_session = (sequence, True)
            statuses = payload.get("results")
            if isinstance(statuses, Mapping):
                for task_id, status in statuses.items():
                    if isinstance(task_id, str) and status != "succeeded":
                        self._remember_latest((task_id, None, None), sequence, True)

    def is_blocked(self, identity: tuple[str, int, str]) -> bool:
        task_id, generation, request_id = identity
        candidates = (
            self.latest_session,
            self.latest.get((task_id, None, None)),
            self.latest.get((task_id, generation, None)),
            self.latest.get((task_id, None, request_id)),
            self.latest.get(identity),
        )
        latest = max((c for c in candidates if c is not None), default=None)
        return latest is not None and latest[1]


def _collect_response_event(
    event: dict[str, Any],
    response_events: dict[tuple[str, int, str], list[dict[str, Any]]],
) -> None:
    kind = event.get("kind")
    if kind == "response_chunk":
        identity = _response_identity(event)
        if identity in response_events:
            response_events[identity].append(event)
            return
        if not all(event.get(key) is not None for key in _RESPONSE_IDENTITY_FIELDS):
            payload = event.get("payload")
            fields = payload if isinstance(payload, Mapping) else event
            payload_identity = _response_identity(fields)
            if payload_identity in response_events:
                response_events[payload_identity].append(event)
    elif kind == "result":
        identity = _response_identity(event)
        if identity in response_events:
            response_events[identity].append(event)


def _reconstruct_response_batch(
    events: list[dict[str, Any]],
    response_identities: set[tuple[str, int, str]],
) -> dict[tuple[str, int, str], tuple[str, bool]]:
    """Reconstruct correlated responses from one sparse pass over a turn.

    ``reconstruct_response`` intentionally accepts a complete event stream so
    its validation rules stay simple and auditable. Replaying a turn with many
    concurrent responses should not make each identity rescan unrelated tool
    and lifecycle records. Keep only response records that can affect each
    identity, and summarize lifecycle state by its latest matching assignment.
    Lifecycle records only affect completion, never the safe text prefix.
    """
    if not response_identities:
        return {}

    response_events: dict[tuple[str, int, str], list[dict[str, Any]]] = {
        identity: [] for identity in response_identities
    }
    lifecycle = _ResponseLifecycleIndex()
    for sequence, event in enumerate(events):
        _collect_response_event(event, response_events)
        lifecycle.observe(sequence, event)

    replayed: dict[tuple[str, int, str], tuple[str, bool]] = {}
    for identity in response_identities:
        prefix, complete = reconstruct_response(response_events[identity], *identity)
        if lifecycle.is_blocked(identity):
            complete = False
        replayed[identity] = (prefix, complete)
    return replayed


_RESPONSE_LIFECYCLE_KINDS = _RESPONSE_FAILURE_KINDS | {
    "merge_committed", "resolver_succeeded", "exit",
}


@dataclass(slots=True)
class _ResponseBucket:
    records: list[tuple[int, dict[str, Any]]] = field(default_factory=list)
    counts: dict[str, int] = field(default_factory=dict)
    overflow: bool = False

    def append(self, category: str, limit: int, record: tuple[int, dict[str, Any]]) -> None:
        count = self.counts.get(category, 0) + 1
        self.counts[category] = count
        if count <= limit:
            self.records.append(record)
        else:
            self.overflow = True


class _BoundedRestoreEvents:
    """Retain only the event evidence needed to restore a bounded transcript.

    Usage/state replay consumes every durable row directly.  Transcript
    restoration needs a second, ordered view because response validation waits
    for the terminal result.  Keep the presentation tail, prompts, and a
    bounded response prefix per identity; never turn a whole event store into
    one in-memory list.
    """

    _TAIL_MULTIPLIER = 4
    _RESULT_EVENT_LIMIT = 32
    _LIFECYCLE_EVENT_LIMIT = 64
    _TIMELINE_EVENT_KINDS = (
        ASSISTANT_STREAM_KINDS
        | TOOL_STREAM_KINDS
        | CHILD_START_KINDS
        | CHILD_RESULT_KINDS
        | PARENT_WAIT_KINDS
        | PARENT_RESUME_KINDS
        | FAILURE_EVENT_KINDS
        | frozenset(
            {
                "child_admitted",
                "child_rejected",
                "context_epoch_advanced",
                "context_checkpoint",
                "merge_committed",
                "merge_published",
                "resolver_failed",
                "resolver_succeeded",
                "result",
                "exit",
                "session_ended",
            }
        )
    )

    def __init__(self, transcript: Transcript) -> None:
        capacity = transcript.capacity
        self._identity_limit = capacity
        self._tail: deque[tuple[int, dict[str, Any]]] = deque(
            maxlen=max(32, capacity * self._TAIL_MULTIPLIER)
        )
        self._prompts: deque[tuple[int, dict[str, Any]]] = deque(maxlen=capacity)
        self._tool_events: deque[tuple[int, dict[str, Any]]] = deque(maxlen=capacity)
        # Keep sparse semantic events independently from the raw tail.  A
        # long heartbeat-only gap must not evict a child/context/checkpoint
        # fact that the transcript renderer knows how to show.
        self._timeline_events: deque[tuple[int, dict[str, Any]]] = deque(maxlen=capacity)
        self._lifecycle_events: deque[tuple[int, dict[str, Any]]] = deque(
            maxlen=self._LIFECYCLE_EVENT_LIMIT
        )
        self._responses: OrderedDict[tuple[str, int, str], _ResponseBucket] = OrderedDict()
        self._sequence = 0

    def _response_bucket(self, identity: tuple[str, int, str]) -> _ResponseBucket:
        bucket = self._responses.get(identity)
        if bucket is not None:
            self._responses.move_to_end(identity)
            return bucket
        if len(self._responses) >= self._identity_limit:
            self._responses.popitem(last=False)
        bucket = _ResponseBucket()
        self._responses[identity] = bucket
        return bucket

    def add(self, event: dict[str, Any]) -> None:
        sequence = self._sequence
        self._sequence += 1
        kind = event.get("kind")
        self._tail.append((sequence, event))

        if kind in {"task_assigned", "user_prompt", "user_message", "prompt"}:
            self._prompts.append((sequence, event))
        if kind == "tool_event":
            self._tool_events.append((sequence, event))
        if kind in self._TIMELINE_EVENT_KINDS:
            self._timeline_events.append((sequence, event))
        if kind in _RESPONSE_LIFECYCLE_KINDS or kind == "session_ended":
            self._lifecycle_events.append((sequence, event))

        identity = _response_identity(event)
        if identity is None:
            return
        if kind == "response_chunk":
            category, limit = kind, MAX_RESPONSE_DURABLE_CHUNKS
        elif kind == "result":
            category, limit = kind, self._RESULT_EVENT_LIMIT
        elif kind in _RESPONSE_LIFECYCLE_KINDS:
            category, limit = "lifecycle", self._LIFECYCLE_EVENT_LIMIT
        else:
            return
        self._response_bucket(identity).append(category, limit, (sequence, event))

    def events(self) -> list[dict[str, Any]]:
        selected = dict(self._tail)
        for records in (
            self._prompts, self._tool_events, self._timeline_events, self._lifecycle_events,
        ):
            selected.update(records)
        for identity, bucket in self._responses.items():
            selected.update(bucket.records)
            if bucket.overflow:
                task_id, generation, request_id = identity
                selected[self._sequence] = {
                    "kind": "response_chunk",
                    "task_id": task_id,
                    "generation": generation,
                    "request_id": request_id,
                    "payload": {"chunk_index": 0, "text": "", "final": False},
                }
                self._sequence += 1
        return [selected[sequence] for sequence in sorted(selected)]


def _restore_prompt_from_event(
    event: Mapping[str, Any],
    payload: Mapping[str, Any],
    transcript: Transcript,
    prompt_task_ids: set[str],
    unassigned_prompt_seen: bool,
) -> bool:
    kind = event.get("kind")
    if kind == "task_assigned":
        task_id = event.get("task_id")
        is_interactive = (
            task_id is None
            or task_id == "interactive-main"
            or (isinstance(task_id, str) and task_id.startswith("interactive-task-"))
        )
        if not is_interactive:
            return unassigned_prompt_seen
        prompt = _event_text(payload, "task", "prompt", "user_prompt")
        prompt_key = task_id if isinstance(task_id, str) else "__unassigned__"
        if prompt is not None and prompt_key not in prompt_task_ids:
            if not (prompt_key == "interactive-main" and unassigned_prompt_seen):
                transcript.user(prompt)
            prompt_task_ids.add(prompt_key)
        return unassigned_prompt_seen
    if kind in {"user_prompt", "user_message", "prompt"}:
        prompt = _event_text(payload, "text", "content", "prompt", "task")
        if prompt is not None:
            transcript.user(prompt)
            task_id = event.get("task_id")
            if isinstance(task_id, str):
                prompt_task_ids.add(task_id)
            else:
                return True
    return unassigned_prompt_seen


def _restore_plan_prompts(
    turn_dir: Path, transcript: Transcript, prompt_task_ids: set[str]
) -> None:
    plan_path = turn_dir / "plan.json"
    try:
        with plan_path.open(encoding="utf-8") as stream:
            plan = json.load(stream)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return
    tasks = plan.get("tasks") if isinstance(plan, Mapping) else None
    if not isinstance(tasks, list):
        return
    for task in tasks:
        if not isinstance(task, Mapping):
            continue
        prompt = task.get("task")
        if isinstance(prompt, str) and prompt.strip():
            transcript.user(prompt)
            prompt_task_ids.add(str(task.get("task_id", "")))


def _restore_turn_transcript(
    turn_dir: Path,
    events: _BoundedRestoreEvents,
    transcript: Transcript,
) -> None:
    """Replay validated durable prompt/output events into the timeline tail."""
    bounded_events = events.events()
    response_identities = {
        identity
        for event in bounded_events
        if event.get("kind") == "response_chunk"
        and (identity := _response_identity(event)) is not None
    }
    reconstructed_responses = _reconstruct_response_batch(bounded_events, response_identities)

    prompt_task_ids: set[str] = set()
    unassigned_prompt_seen = False
    result_summary: str | None = None
    emitted_responses: set[tuple[str, int, str]] = set()
    for event in bounded_events:
        kind = event.get("kind")
        payload = _event_payload(event)
        if kind == "response_chunk":
            # Reconstruct the safe durable prefix from the trusted event stream
            # once per correlated identity. Raw chunks are never replayed.
            identity = _response_identity(event)
            if identity is not None and identity not in emitted_responses:
                prefix, complete = reconstructed_responses[identity]
                if complete:
                    transcript.append_validated_response(prefix, stream_key=repr(identity))
                elif prefix:
                    transcript.error(f"incomplete assistant response:\n{prefix}")
                emitted_responses.add(identity)
            continue
        unassigned_prompt_seen = _restore_prompt_from_event(
            event, payload, transcript, prompt_task_ids, unassigned_prompt_seen
        )
        identity = _response_identity(event)
        response_match = identity is not None and identity in response_identities
        replay_event: Mapping[str, Any] = event
        if kind == "result":
            result_summary = _event_text(payload, "summary", "output_text") or result_summary
            if response_match:
                replay_event = _without_result_text(event)
        transcript.observe_event(replay_event, suppress_assistant_stream=response_match)

    if not prompt_task_ids:
        _restore_plan_prompts(turn_dir, transcript, prompt_task_ids)

    transcript.finish_stream(
        None if response_identities else result_summary or _restore_result_summary(turn_dir)
    )


def restore_history(
    session: InteractiveSession,
    *,
    transcript: Transcript | None = None,
    billing_labels: Mapping[str, str] | None = None,
) -> tuple[Cumulative, SessionSnapshot]:
    """Rebuild usage, status state, and optionally the durable timeline tail."""
    cumulative = Cumulative(billing_labels=dict(billing_labels or {}))
    latest = ObservabilityState(recent_limit=16).snapshot()
    for turn_dir in session.active_turn_dirs():
        event_db = turn_dir / ".cambium" / "events.db"
        if not event_db.is_file():
            continue
        state = ObservabilityState(recent_limit=16)
        replay_events = _BoundedRestoreEvents(transcript) if transcript is not None else None
        try:
            for page in iter_event_pages(event_db):
                for event in page:
                    state.apply(event)
                    if replay_events is not None:
                        replay_events.add(event)
        except (OSError, ValueError, StoreError, sqlite3.Error):
            continue
        if transcript is not None and replay_events is not None:
            _restore_turn_transcript(turn_dir, replay_events, transcript)
        latest = state.snapshot(session_dir=turn_dir)
        cumulative.add(latest)
    return cumulative, latest


@dataclass(slots=True)
class Cumulative:
    calls: int = 0
    summary_calls: int = 0
    input_tokens: int = 0
    output_tokens: int = 0
    cached_tokens: int = 0
    total_tokens: int = 0
    estimated_cost_usd: float = 0.0
    latest_output_tokens_per_s: float = 0.0
    billing_labels: dict[str, str] = field(default_factory=dict)
    providers_seen: set[str] = field(default_factory=set)

    @staticmethod
    def _providers(snapshot: SessionSnapshot) -> set[str]:
        return {agent.provider for agent in snapshot.agents if agent.provider}

    def add(self, snapshot: SessionSnapshot) -> None:
        self.providers_seen.update(self._providers(snapshot))
        self.calls += snapshot.calls
        self.summary_calls += snapshot.summary_calls
        self.input_tokens += snapshot.input_tokens
        self.output_tokens += snapshot.output_tokens
        self.cached_tokens += snapshot.cached_tokens
        self.total_tokens += snapshot.total_tokens
        self.estimated_cost_usd += snapshot.estimated_cost_usd
        self.latest_output_tokens_per_s = sum(
            agent.output_tokens_per_s or 0.0 for agent in snapshot.agents
        )

    def line(self, *, snapshot: SessionSnapshot | None = None, active: bool = False) -> str:
        totals = {
            key: getattr(self, key) + (getattr(snapshot, key, 0) if active else 0)
            for key in (
                "calls",
                "summary_calls",
                "input_tokens",
                "output_tokens",
                "cached_tokens",
                "total_tokens",
                "estimated_cost_usd",
            )
        }
        cache_rate = (
            min(1.0, totals["cached_tokens"] / totals["input_tokens"])
            if totals["cached_tokens"] > 0 and totals["input_tokens"] > 0
            else None
        )
        cache_label = f"{cache_rate:.0%}" if cache_rate is not None else "n/a"
        rate = (
            snapshot.output_tokens_per_s if active and snapshot else self.latest_output_tokens_per_s
        )
        providers = set(self.providers_seen)
        if snapshot is not None:
            providers.update(self._providers(snapshot))
        subscription = any(
            self.billing_labels.get(provider) == "subscription" for provider in providers
        )
        if subscription and totals["estimated_cost_usd"] <= 0:
            cost = "subscription"
        elif (
            totals["estimated_cost_usd"] <= 0
            and providers
            and all(self.billing_labels.get(provider) == "free" for provider in providers)
        ):
            cost = "free"
        else:
            cost = f"${totals['estimated_cost_usd']:.6f}"
        return (
            "usage: "
            f"calls={totals['calls']} summaries={totals['summary_calls']} "
            f"tokens={totals['total_tokens']} "
            f"(in={totals['input_tokens']} out={totals['output_tokens']} "
            f"cached={totals['cached_tokens']} ({cache_label})) "
            f"out/s={rate:.1f} "
            f"cost={cost}"
        )


def provider_billing_labels(config: Any, repo: Path) -> dict[str, str]:
    """Load non-secret billing labels for providers used by the live TUI.

    Codex OAuth entries from older provider files may omit ``billing_mode``.
    When their auth mode is ``codex_chatgpt`` and every token tariff is zero,
    the UI treats that combination as subscription-backed.  This is a
    presentation-only heuristic. API-key providers are labelled free only
    when configured that way; missing tariffs are not evidence of free usage.
    """
    try:
        from .. import oneshot
        from ..provider_config import AuthMode, BillingMode, load_providers

        provider_path = oneshot.provider_config_path(config, repo)
        providers = load_providers(provider_path)
    except (ImportError, OSError, ValueError):
        return {}

    labels: dict[str, str] = {}
    for provider in providers:
        name = getattr(provider, "name", None)
        if not isinstance(name, str) or not name:
            continue
        mode = getattr(getattr(provider, "billing_mode", None), "value", None)
        if mode == BillingMode.SUBSCRIPTION.value:
            labels[name] = "subscription"
            continue
        if mode == BillingMode.FREE.value:
            labels[name] = "free"
            continue

        prices = (
            getattr(provider, "price_per_1m_in", 0.0),
            getattr(provider, "price_per_1m_cached_in", 0.0),
            getattr(provider, "price_per_1m_out", 0.0),
        )
        zero_tariffs = all(
            not isinstance(price, bool)
            and isinstance(price, int | float)
            and math.isfinite(price)
            and price == 0.0
            for price in prices
        )
        auth = getattr(getattr(provider, "auth", None), "value", None)
        if zero_tariffs and auth == AuthMode.CODEX_CHATGPT.value:
            labels[name] = "subscription"
        else:
            labels[name] = "metered"
    return labels


def branch_line(session: InteractiveSession) -> str:
    seed = session.seed
    provider = session.provider or "auto"
    model = session.model or "auto"
    epoch = seed.epoch if seed is not None else 0
    return (
        f"branch: generation={session.branch_generation} turn={session.turn} "
        f"provider={provider} model={model} epoch={epoch}"
    )


def context_line(snapshot: SessionSnapshot) -> str:
    context = snapshot.context
    prompt = "?" if context.exact_prompt_tokens is None else str(context.exact_prompt_tokens)
    approximate = "≈" if context.approximate else ""
    root = next((agent for agent in snapshot.agents if agent.role == "main"), None)
    provider = root.provider if root is not None and root.provider is not None else "?"
    model = root.model if root is not None and root.model is not None else "?"
    return (
        "context: "
        f"task={context.task_id or '?'} provider={provider} model={model} "
        f"epoch={context.epoch} checkpoint={context.checkpoint_ref or 'none'} "
        f"prompt={prompt}tok trunk={approximate}{context.estimated_trunk_tokens}tok "
        f"segments={context.summary_segments} "
        f"raw={approximate}{context.estimated_raw_tail_tokens}tok "
        f"messages={context.active_context_messages}"
    )


def timing_line(snapshot: Any) -> str | None:
    """Render known wall-time evidence without adding unknown placeholders."""
    timings = getattr(snapshot, "phase_timings", None)
    if timings is None:
        return None
    parts: list[str] = []
    if getattr(timings, "provider_time_samples", 0):
        if rendered := format_duration(getattr(timings, "provider_time_s", None)):
            parts.append(f"model-work={rendered}")
    if getattr(timings, "summary_time_samples", 0):
        if rendered := format_duration(getattr(timings, "summary_time_s", None)):
            parts.append(f"summary={rendered}")
    for name, label in (
        ("child_admission_to_ready_s", "startup-work"),
        ("child_runtime_s", "child-work"),
        ("child_integration_s", "integration-work"),
        ("join_resume_s", "join"),
    ):
        if rendered := format_duration(getattr(timings, name, None)):
            parts.append(f"{label}={rendered}")
    signal = getattr(snapshot, "missed_parallelism", None)
    signal_value = getattr(signal, "value", signal)
    if isinstance(signal_value, str) and signal_value != "unknown":
        parts.append(f"missed-parallel={signal_value}")
    return "timing: " + " ".join(parts) if parts else None


def response_markdown(render: Any, response: Any) -> str:
    summaries = [
        entry.summary
        for entry in getattr(response, "results", ())
        if getattr(entry, "summary", None)
    ]
    if summaries:
        return "\n\n".join(summaries)
    return sanitize_terminal_text(render.render_text_result(response), single_line=True)
