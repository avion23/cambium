"""Pure aggregation of one session's provider-usage events."""

from __future__ import annotations

import math
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TypeGuard

INPUT_TOKEN_FIELDS = ("input_tokens", "prompt_tokens")
OUTPUT_TOKEN_FIELDS = ("output_tokens", "completion_tokens")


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
class TokenUsageBreakdown:
    """Canonical per-call input/cache/output breakdown across inclusive & disjoint schemas."""

    uncached_input: int
    cache_read: int
    cache_write: int
    output: int
    total_input: int
    total_tokens: int
    cache_known: bool
    disjoint: bool
    reported_total: int | None = None


@dataclass(frozen=True, slots=True)
class UsageBreakdown:
    """Per-task and per-provider usage totals over one session's event log."""

    by_task: tuple[tuple[str, UsageStats], ...]
    by_provider: tuple[tuple[str, UsageStats], ...]
    total: UsageStats


def valid_usage_count(value: Any) -> TypeGuard[int | float]:
    """Accept finite, non-negative, non-bool numbers; token projections truncate fractions."""
    if isinstance(value, bool):
        return False
    if isinstance(value, int):
        return value >= 0
    return isinstance(value, float) and math.isfinite(value) and value >= 0


def _first_count(usage: Mapping[str, Any] | None, keys: Iterable[str]) -> int | None:
    if not isinstance(usage, Mapping):
        return None
    for key in keys:
        value = usage.get(key)
        if valid_usage_count(value):
            return int(value)
    return None


def reported_input(usage: Mapping[str, Any] | None) -> int | None:
    """First valid input_tokens / prompt_tokens count, preserving explicit zero."""
    return _first_count(usage, INPUT_TOKEN_FIELDS)


def reported_output(usage: Mapping[str, Any] | None) -> int | None:
    """First valid output_tokens / completion_tokens count, preserving explicit zero."""
    return _first_count(usage, OUTPUT_TOKEN_FIELDS)


def reported_total(usage: Mapping[str, Any] | None) -> int | None:
    """Explicit provider total, or None; never infer a total from an explicit zero."""
    return _first_count(usage, ("total_tokens",))


def reported_cache_creation(usage: Mapping[str, Any] | None) -> int | None:
    """Valid ``cache_creation_input_tokens`` count, preserving explicit zero."""
    return _first_count(usage, ("cache_creation_input_tokens",))


def _has_inclusive_cache_fields(usage: Mapping[str, Any]) -> bool:
    for details_key in ("prompt_tokens_details", "input_tokens_details"):
        details = usage.get(details_key)
        if isinstance(details, Mapping) and valid_usage_count(details.get("cached_tokens")):
            return True
    return any(
        valid_usage_count(usage.get(key)) for key in ("cached_tokens", "cached_input_tokens")
    )


def usage_breakdown(usage: Mapping[str, Any] | None) -> TokenUsageBreakdown:
    """Decompose one provider usage mapping into canonical disjoint/inclusive counts."""
    if not isinstance(usage, Mapping):
        return TokenUsageBreakdown(0, 0, 0, 0, 0, 0, False, False, None)
    raw_input = reported_input(usage) or 0
    output = reported_output(usage) or 0
    explicit_total = reported_total(usage)
    anthropic_read = _first_count(usage, ("cache_read_input_tokens",))
    anthropic_write = reported_cache_creation(usage)
    has_inclusive = _has_inclusive_cache_fields(usage)
    has_anthropic = anthropic_read is not None or anthropic_write is not None
    disjoint = has_anthropic and (
        not has_inclusive
        or anthropic_write is not None
        or (anthropic_read is not None and anthropic_read > raw_input)
    )
    if disjoint:
        uncached_input = raw_input
        cache_read = (
            anthropic_read
            if anthropic_read is not None
            else (0 if anthropic_write is not None else (reported_cached(usage) or 0))
        )
        cache_write = anthropic_write or 0
        total_input = uncached_input + cache_read + cache_write
        cache_known = True
    else:
        raw_cached = reported_cached(usage)
        cache_known = raw_cached is not None
        cache_read = min(raw_cached or 0, raw_input)
        cache_write = anthropic_write or 0
        uncached_input = max(0, raw_input - cache_read)
        total_input = uncached_input + cache_read + cache_write
    total_tokens = explicit_total if explicit_total is not None else total_input + output
    return TokenUsageBreakdown(
        uncached_input=uncached_input,
        cache_read=cache_read,
        cache_write=cache_write,
        output=output,
        total_input=total_input,
        total_tokens=total_tokens,
        cache_known=cache_known,
        disjoint=disjoint,
        reported_total=explicit_total,
    )


def cached_token_fields(usage: Mapping[str, Any]) -> Iterator[tuple[str, Any]]:
    """Present cache counters in provider-shape order, before numeric validation."""
    for details_key in ("prompt_tokens_details", "input_tokens_details"):
        details = usage.get(details_key)
        if isinstance(details, Mapping) and details.get("cached_tokens") is not None:
            yield f"{details_key}.cached_tokens", details["cached_tokens"]
    for key in ("cache_read_input_tokens", "cached_input_tokens", "cached_tokens"):
        if usage.get(key) is not None:
            yield key, usage[key]


def reported_cached(usage: Mapping[str, Any] | None) -> int | None:
    """First valid cache count: prompt details, input details, then top-level aliases.

    Nested provider evidence precedes normalized aliases; explicit zero is evidence.
    """
    if not isinstance(usage, Mapping):
        return None
    for _key, value in cached_token_fields(usage):
        if valid_usage_count(value):
            return int(value)
    return None


def row_input(usage: Mapping[str, Any]) -> int:
    return reported_input(usage) or 0


def row_output(usage: Mapping[str, Any]) -> int:
    return reported_output(usage) or 0


def row_cached(usage: Mapping[str, Any]) -> int:
    return reported_cached(usage) or 0


def row_total(usage: Mapping[str, Any]) -> int:
    """Recorded total, or the sum of available input/output counts for display."""
    return usage_breakdown(usage).total_tokens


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
        breakdown = usage_breakdown(usage)
        total = breakdown.total_tokens
        self.calls += 1
        self.input_tokens += breakdown.total_input
        self.output_tokens += breakdown.output
        self.cached_tokens += breakdown.cache_read
        self.total_tokens += total
        cost = payload.get("estimated_cost_usd")
        if not isinstance(cost, bool) and isinstance(cost, int | float) and math.isfinite(cost):
            self.estimated_cost_usd += max(0.0, float(cost))
        turn = payload.get("turn")
        if isinstance(turn, int) and not isinstance(turn, bool) and turn >= 0:
            if self.turns is None or turn > self.turns:
                self.turns, self.last_turn_tokens = turn, total
            elif turn == self.turns:
                self.last_turn_tokens += total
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
    "INPUT_TOKEN_FIELDS",
    "OUTPUT_TOKEN_FIELDS",
    "TokenUsageBreakdown",
    "UsageBreakdown",
    "UsageStats",
    "cached_token_fields",
    "percentile",
    "reported_cache_creation",
    "reported_cached",
    "reported_input",
    "reported_output",
    "reported_total",
    "row_cached",
    "row_input",
    "row_output",
    "row_total",
    "session_usage_breakdown",
    "session_usage_stats",
    "usage_breakdown",
    "usage_breakdown_from_events",
    "valid_usage_count",
]
