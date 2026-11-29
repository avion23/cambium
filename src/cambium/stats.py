"""Pure aggregation of one session's provider-usage events."""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TypeGuard

_USAGE_EVENT_KIND = "usage_event"


@dataclass(frozen=True, slots=True)
class UsageStats:
    """Aggregated provider usage over one session's usage_event rows."""

    calls: int
    turns: int | None
    input_tokens: int
    output_tokens: int
    cached_tokens: int
    total_tokens: int
    last_turn_tokens: int
    model: str | None
    provider: str | None
    estimated_cost_usd: float = 0.0


def _is_count(value: Any) -> TypeGuard[int | float]:
    """Return whether a usage value is a finite, non-negative number, not a bool.

    Negative values are not valid usage counts: a corrupt or mis-encoded row
    must not subtract from a total.
    """
    if isinstance(value, bool):
        return False
    if isinstance(value, int):
        return value >= 0
    return isinstance(value, float) and math.isfinite(value) and value >= 0


def _row_turn(payload: Mapping[str, Any]) -> int | None:
    turn = payload.get("turn")
    if isinstance(turn, bool) or not isinstance(turn, int):
        return None
    return turn


def row_input(usage: Mapping[str, Any]) -> int:
    for key in ("input_tokens", "prompt_tokens"):
        value = usage.get(key)
        if _is_count(value):
            return int(value)
    return 0


def row_output(usage: Mapping[str, Any]) -> int:
    for key in ("output_tokens", "completion_tokens"):
        value = usage.get(key)
        if _is_count(value):
            return int(value)
    return 0


def _row_total(usage: Mapping[str, Any]) -> int:
    value = usage.get("total_tokens")
    if _is_count(value):
        return int(value)
    return row_input(usage) + row_output(usage)


def row_cached(usage: Mapping[str, Any]) -> int:
    """Normalize provider cache-read token counters without double counting.

    OpenAI-compatible APIs report the value either directly or below prompt /
    input token details. Anthropic-style usage reports ``cache_read_input_tokens``.
    The first valid representation wins because adapters may expose both the
    raw nested field and a normalized top-level alias for the same tokens.
    """
    for details_key in ("prompt_tokens_details", "input_tokens_details"):
        details = usage.get(details_key)
        if isinstance(details, Mapping):
            value = details.get("cached_tokens")
            if _is_count(value):
                return int(value)
    for key in ("cache_read_input_tokens", "cached_tokens"):
        value = usage.get(key)
        if _is_count(value):
            return int(value)
    return 0


_row_input = row_input
_row_output = row_output
_row_cached = row_cached


def _row_cost(payload: Mapping[str, Any]) -> float:
    value = payload.get("estimated_cost_usd")
    if isinstance(value, bool) or not isinstance(value, int | float):
        return 0.0
    value = float(value)
    return value if math.isfinite(value) and value >= 0 else 0.0


@dataclass
class _UsageAccumulator:
    """Mutable per-group usage accumulator (total, task, or provider)."""

    calls: int = 0
    turns: int | None = None
    input_tokens: int = 0
    output_tokens: int = 0
    cached_tokens: int = 0
    total_tokens: int = 0
    last_turn_tokens: int = 0
    model: str | None = None
    provider: str | None = None
    estimated_cost_usd: float = 0.0


def _accumulate(acc: _UsageAccumulator, payload: Mapping[str, Any]) -> None:
    """Fold one usage_event payload's numbers into ``acc`` in place."""
    usage = payload.get("usage")
    if not isinstance(usage, Mapping):
        usage = {}
    acc.calls += 1
    input_tokens = row_input(usage)
    output_tokens = row_output(usage)
    row_total = _row_total(usage)
    acc.input_tokens += input_tokens
    acc.output_tokens += output_tokens
    acc.cached_tokens += row_cached(usage)
    acc.total_tokens += row_total
    acc.estimated_cost_usd += _row_cost(payload)
    turn = _row_turn(payload)
    if turn is not None:
        if acc.turns is None or turn > acc.turns:
            acc.turns = turn
            acc.last_turn_tokens = row_total
        elif turn == acc.turns:
            acc.last_turn_tokens += row_total
    model = payload.get("model")
    if isinstance(model, str) and model:
        acc.model = model
    provider = payload.get("provider")
    if isinstance(provider, str) and provider:
        acc.provider = provider


def _stats_from_accumulator(acc: _UsageAccumulator) -> UsageStats:
    return UsageStats(
        calls=acc.calls,
        turns=acc.turns,
        input_tokens=acc.input_tokens,
        output_tokens=acc.output_tokens,
        cached_tokens=acc.cached_tokens,
        total_tokens=acc.total_tokens,
        last_turn_tokens=acc.last_turn_tokens,
        model=acc.model,
        provider=acc.provider,
        estimated_cost_usd=round(acc.estimated_cost_usd, 6),
    )


def usage_stats_from_events(events: Sequence[Mapping[str, Any]]) -> UsageStats | None:
    """Aggregate the usage_event records of one session's event log.

    ``events`` is the record sequence produced by
    ``cambium.supervisor.read_events``; input order is authoritative for the
    last model/provider selection. None when no usage_event record exists.
    """
    acc = _UsageAccumulator()
    for event in events:
        if not isinstance(event, Mapping) or event.get("kind") != _USAGE_EVENT_KIND:
            continue
        payload = event.get("payload")
        if not isinstance(payload, Mapping):
            continue
        _accumulate(acc, payload)
    return None if acc.calls == 0 else _stats_from_accumulator(acc)


def _session_events(session_dir: str | Path) -> list[Mapping[str, Any]]:
    """Read a session through the supervisor's canonical event replay."""
    from . import supervisor

    return supervisor.read_events(Path(session_dir))


def session_usage_stats(session_dir: str | Path) -> UsageStats | None:
    """Aggregate the usage_event rows of one session's durable event log.

    Reads the session through ``cambium.supervisor.read_events`` so interactive
    turn stores are merged with the root store. Missing stores produce no rows;
    corrupt or inaccessible stores raise instead of being hidden.
    """
    return usage_stats_from_events(_session_events(session_dir))


@dataclass(frozen=True, slots=True)
class UsageBreakdown:
    """Per-task and per-provider usage totals over one session's event log."""

    by_task: tuple[tuple[str, UsageStats], ...]
    by_provider: tuple[tuple[str, UsageStats], ...]
    total: UsageStats


def usage_breakdown_from_events(events: Sequence[Mapping[str, Any]]) -> UsageBreakdown | None:
    """Aggregate usage_event records grouped by task and by provider in one pass.

    ``events`` is the record sequence produced by
    ``cambium.supervisor.read_events``; input order is authoritative for
    group ordering (first-appearance order). Each group's ``UsageStats``
    aggregates only the rows that share that task_id (record ``task_id``
    key) or provider (payload ``provider`` key). Rows without a usable
    task_id or provider contribute only to the totals. None when no
    usage_event record exists.
    """
    total = _UsageAccumulator()
    task_accs: dict[str, _UsageAccumulator] = {}
    task_order: list[str] = []
    provider_accs: dict[str, _UsageAccumulator] = {}
    provider_order: list[str] = []
    for event in events:
        if not isinstance(event, Mapping) or event.get("kind") != _USAGE_EVENT_KIND:
            continue
        payload = event.get("payload")
        if not isinstance(payload, Mapping):
            continue
        _accumulate(total, payload)
        task_id = event.get("task_id")
        if isinstance(task_id, str) and task_id:
            acc = task_accs.get(task_id)
            if acc is None:
                acc = _UsageAccumulator()
                task_accs[task_id] = acc
                task_order.append(task_id)
            _accumulate(acc, payload)
        provider = payload.get("provider")
        if isinstance(provider, str) and provider:
            acc = provider_accs.get(provider)
            if acc is None:
                acc = _UsageAccumulator()
                provider_accs[provider] = acc
                provider_order.append(provider)
            _accumulate(acc, payload)
    if total.calls == 0:
        return None
    return UsageBreakdown(
        by_task=tuple(
            (task_id, _stats_from_accumulator(task_accs[task_id])) for task_id in task_order
        ),
        by_provider=tuple(
            (provider, _stats_from_accumulator(provider_accs[provider]))
            for provider in provider_order
        ),
        total=_stats_from_accumulator(total),
    )


def session_usage_breakdown(session_dir: str | Path) -> UsageBreakdown | None:
    """Aggregate a session's usage_event rows grouped by task and provider.

    Reads the session through ``cambium.supervisor.read_events`` so interactive
    turn stores are merged with the root store. Missing stores produce no rows;
    corrupt or inaccessible stores raise instead of being hidden.
    """
    return usage_breakdown_from_events(_session_events(session_dir))


def percentile(values: Sequence[float], quantile: float) -> float:
    ordered = sorted(values)
    position = (len(ordered) - 1) * quantile
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return ordered[lower]
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (position - lower)


__all__ = [
    "UsageBreakdown",
    "UsageStats",
    "session_usage_breakdown",
    "session_usage_stats",
    "percentile",
    "row_cached",
    "row_input",
    "row_output",
    "usage_breakdown_from_events",
    "usage_stats_from_events",
]
