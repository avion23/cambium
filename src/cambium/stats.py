"""Pure aggregation of one session's provider-usage events."""

from __future__ import annotations

import math
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any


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


@dataclass(frozen=True, slots=True)
class UsageBreakdown:
    """Per-task and per-provider usage totals over one session's event log."""

    by_task: tuple[tuple[str, UsageStats], ...]
    by_provider: tuple[tuple[str, UsageStats], ...]
    total: UsageStats


def _count(value: Any) -> int | None:
    """A finite, non-negative, non-bool number as an int; a negative or corrupt
    counter must never subtract from a total."""
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return int(value) if value >= 0 else None


def _first_count(usage: Mapping[str, Any], keys: Iterable[str]) -> int | None:
    for key in keys:
        value = _count(usage.get(key))
        if value is not None:
            return value
    return None


def reported_input(usage: Mapping[str, Any]) -> int | None:
    """Provider-reported input tokens, or None when the provider reported none."""
    return _first_count(usage, ("input_tokens", "prompt_tokens"))


def reported_cached(usage: Mapping[str, Any]) -> int | None:
    """Provider-reported cache-read tokens, or None when the provider reported none.

    OpenAI-compatible APIs report the value either directly or below prompt /
    input token details; Anthropic-style usage reports ``cache_read_input_tokens``.
    The first valid representation wins because adapters may expose both the
    raw nested field and a normalized top-level alias for the same tokens.
    """
    for details_key in ("prompt_tokens_details", "input_tokens_details"):
        details = usage.get(details_key)
        value = _count(details.get("cached_tokens")) if isinstance(details, Mapping) else None
        if value is not None:
            return value
    return _first_count(usage, ("cache_read_input_tokens", "cached_tokens"))


def row_input(usage: Mapping[str, Any]) -> int:
    return reported_input(usage) or 0


def row_output(usage: Mapping[str, Any]) -> int:
    return _first_count(usage, ("output_tokens", "completion_tokens")) or 0


def row_cached(usage: Mapping[str, Any]) -> int:
    return reported_cached(usage) or 0


@dataclass(slots=True)
class _Accumulator:
    """Mutable per-group usage totals (session, task, or provider)."""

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

    def add(self, payload: Mapping[str, Any]) -> None:
        """Fold one usage_event payload; later rows win the model/provider label."""
        raw_usage = payload.get("usage")
        usage: Mapping[str, Any] = raw_usage if isinstance(raw_usage, Mapping) else {}
        row_total = _first_count(usage, ("total_tokens",))
        if row_total is None:
            row_total = row_input(usage) + row_output(usage)
        self.calls += 1
        self.input_tokens += row_input(usage)
        self.output_tokens += row_output(usage)
        self.cached_tokens += row_cached(usage)
        self.total_tokens += row_total
        cost = payload.get("estimated_cost_usd")
        if not isinstance(cost, bool) and isinstance(cost, int | float) and math.isfinite(cost):
            self.estimated_cost_usd += max(0.0, float(cost))
        turn = payload.get("turn")
        if isinstance(turn, int) and not isinstance(turn, bool) and turn >= 0:
            if self.turns is None or turn > self.turns:
                self.turns, self.last_turn_tokens = turn, row_total
            elif turn == self.turns:
                self.last_turn_tokens += row_total
        for name in ("model", "provider"):
            value = payload.get(name)
            if isinstance(value, str) and value:
                setattr(self, name, value)

    def freeze(self) -> UsageStats:
        return UsageStats(
            self.calls,
            self.turns,
            self.input_tokens,
            self.output_tokens,
            self.cached_tokens,
            self.total_tokens,
            self.last_turn_tokens,
            self.model,
            self.provider,
            round(self.estimated_cost_usd, 6),
        )


def usage_breakdown_from_events(events: Sequence[Mapping[str, Any]]) -> UsageBreakdown | None:
    """Aggregate usage_event records in one pass: total, by task, and by provider.

    ``events`` is the record sequence produced by
    ``cambium.supervisor.read_events``; input order is authoritative for group
    order (first appearance) and for the last model/provider label. A group
    aggregates only rows sharing its record ``task_id`` or payload
    ``provider``; rows without one count only toward the total. None when no
    usage_event record exists.
    """
    total = _Accumulator()
    by_task: dict[str, _Accumulator] = {}
    by_provider: dict[str, _Accumulator] = {}
    for event in events:
        if not isinstance(event, Mapping) or event.get("kind") != "usage_event":
            continue
        payload = event.get("payload")
        if not isinstance(payload, Mapping):
            continue
        total.add(payload)
        task_id, provider = event.get("task_id"), payload.get("provider")
        for groups, key in ((by_task, task_id), (by_provider, provider)):
            if isinstance(key, str) and key:
                groups.setdefault(key, _Accumulator()).add(payload)
    if total.calls == 0:
        return None
    return UsageBreakdown(
        by_task=tuple((key, acc.freeze()) for key, acc in by_task.items()),
        by_provider=tuple((key, acc.freeze()) for key, acc in by_provider.items()),
        total=total.freeze(),
    )


def session_usage_breakdown(session_dir: str | Path) -> UsageBreakdown | None:
    """Aggregate a session's usage_event rows grouped by task and provider.

    Reads the session through ``cambium.event_replay.read_events`` so interactive
    turn stores are merged with the root store. Missing stores produce no rows;
    corrupt or inaccessible stores raise instead of being hidden.
    """
    from .event_replay import read_events

    return usage_breakdown_from_events(read_events(Path(session_dir)))


def session_usage_stats(session_dir: str | Path) -> UsageStats | None:
    """Session-wide usage totals; see :func:`session_usage_breakdown`."""
    breakdown = session_usage_breakdown(session_dir)
    return None if breakdown is None else breakdown.total


def percentile(values: Sequence[float], quantile: float) -> float:
    if not values:
        raise ValueError("percentile requires a non-empty sequence")
    if (
        isinstance(quantile, bool)
        or not isinstance(quantile, int | float)
        or not math.isfinite(quantile)
        or not 0.0 <= float(quantile) <= 1.0
    ):
        raise ValueError(f"quantile must be finite and in [0.0, 1.0], got {quantile!r}")
    cleaned: list[float] = []
    for value in values:
        if isinstance(value, bool) or not isinstance(value, int | float):
            raise ValueError(f"percentile value must be numeric, got {value!r}")
        number = float(value)
        if not math.isfinite(number):
            raise ValueError(f"percentile values must be finite, got {value!r}")
        cleaned.append(number)
    ordered = sorted(cleaned)
    position = (len(ordered) - 1) * float(quantile)
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return ordered[lower]
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (position - lower)


__all__ = [
    "UsageBreakdown",
    "UsageStats",
    "percentile",
    "reported_cached",
    "reported_input",
    "row_cached",
    "row_input",
    "row_output",
    "session_usage_breakdown",
    "session_usage_stats",
    "usage_breakdown_from_events",
]
