"""Supervisor-level task admission balancing, debt accounting, and provider lanes.

Balances ``(model, provider)`` selection before model filtering partitions the
provider pool:
- :class:`DebtStore` persists redacted token/request/latency/quarantine state at
  ``~/.config/cambium/routing-state.json`` with atomic lock+merge saves and 24h
  exponential load decay. A missing ledger loads as empty; unreadable,
  malformed, or unsupported ledgers raise ``ValueError`` (fail-closed).
- :class:`LaneState` models per-provider request-rate tokens independently from
  hard in-flight concurrency caps so concurrent admissions spread across lanes
  and 429 pressure throttles request rate without shrinking concurrency caps.
- :func:`select_lane` performs max-min utilization admission; :func:`score_providers`
  enforces strict capability boundaries before lexicographic quality ranking via
  ``cambium.selection.order_candidates``.
"""

from __future__ import annotations

import json
import math
import os
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, cast

try:
    fcntl: Any
    import fcntl
except ImportError:  # pragma: no cover - exercised on Windows
    fcntl = None

from .atomic_file import replace_text
from .auth import effective_home
from .diffundo_types import ProviderTier
from .provider_scheduler import usable_allowance
from .selection import DEFAULT_WEIGHTS, QualityWeights, order_candidates
from .stats import reported_input, reported_output, reported_total, usage_breakdown

# Placeholder weekly-equivalent token window per provider when no measured
# quota window is active; overridable per provider via ``token_window_allowance``.
DEFAULT_TOKEN_WINDOW_ALLOWANCE = 20_000_000
DEFAULT_ROUTING_STATE_PATH = Path.home() / ".config" / "cambium" / "routing-state.json"
_IMPORT_DEFAULT_ROUTING_STATE_PATH = DEFAULT_ROUTING_STATE_PATH


def default_routing_state_path() -> Path:
    """Return the default routing-state path, honoring test monkeypatches."""
    if DEFAULT_ROUTING_STATE_PATH != _IMPORT_DEFAULT_ROUTING_STATE_PATH:
        return DEFAULT_ROUTING_STATE_PATH
    return effective_home() / ".config" / "cambium" / "routing-state.json"


_ROUTING_STATE_VERSION = 1
# A quarantined provider is excluded from every selector until this interval
# elapses, allowing a single probe call to either clear or renew the quarantine.
QUARANTINE_RETRY_S = 900.0

_REQUIREMENT_KEYS = frozenset(
    {
        "quality",
        "min_context_window",
        "needs_native_tools",
        "needs_python_tool",
        "allow_paid",
        "allow_free",
    }
)
_BOOL_REQUIREMENT_KEYS = (
    "needs_native_tools",
    "needs_python_tool",
    "allow_paid",
    "allow_free",
)
_DEBT_INT_FIELDS = (
    "tokens",
    "requests",
    "failed_requests",
    "retry_after_count",
    "cache_hit_count",
    "cache_report_count",
    "latency_count",
    "tokens_per_s_count",
)
_DEBT_CUM_FLOAT_FIELDS = ("cost", "latency_total_s", "tokens_per_s_total")
_DEBT_SERIALIZED_FIELDS = (
    *_DEBT_INT_FIELDS,
    "cost",
    "latency_total_s",
    "tokens_per_s",
    "tokens_per_s_total",
    "last_seen",
)


@dataclass(frozen=True, slots=True)
class RoutingRequest:
    """Immutable hard-admission facts for one provider request.

    Mutable provider health, token buckets, and task-to-provider bindings stay
    in :mod:`diffundo`; keeping static capability facts here lets supervisor
    admission and call-time routing share identical capability predicates.
    """

    model: str
    required_context_tokens: int = 0
    needs_native_tools: bool = False
    needs_python_tool: bool = False
    allow_model_substitution: bool = False
    allow_paid: bool = True
    allow_free: bool = True
    quality: str | None = None
    lease: Any | None = None

    @classmethod
    def from_requirements(
        cls,
        requirements: Mapping[str, Any] | None = None,
        *,
        model: str = "",
        allow_model_substitution: bool = False,
        lease: Any | None = None,
    ) -> RoutingRequest:
        """Build a validated RoutingRequest from a task requirements mapping."""
        validated = validate_requirements(requirements)
        return cls(
            model=model or "",
            required_context_tokens=validated.get("min_context_window", 0),
            needs_native_tools=validated.get("needs_native_tools", False),
            needs_python_tool=validated.get("needs_python_tool", False),
            allow_model_substitution=allow_model_substitution,
            allow_paid=validated.get("allow_paid", True),
            allow_free=validated.get("allow_free", True),
            quality=validated.get("quality"),
            lease=lease,
        )


def _finite_float(value: Any, *, non_negative: bool = False) -> float | None:
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    try:
        parsed = float(value)
    except (OverflowError, ValueError):
        return None
    if not math.isfinite(parsed) or (non_negative and parsed < 0):
        return None
    return parsed


def _finite_non_negative(value: Any) -> float | None:
    return _finite_float(value, non_negative=True)


def _debt_field(entry: Any, key: str) -> Any:
    return entry.get(key) if isinstance(entry, Mapping) else getattr(entry, key, None)


@dataclass
class ProviderDebt:
    """Per-provider rolling usage state, folded from redacted usage events.

    ``tokens`` accumulates prompt+completion (or ``total_tokens``);
    ``tokens_per_s`` records output-generation throughput alongside its
    ``(tokens_per_s_total, tokens_per_s_count)`` sufficient statistics so
    concurrent session merges never treat a running average as cumulative.
    ``disable_reason``/``disable_at`` carry the durable quarantine record for
    ``config_error:``/``auth_error:`` failures, cleared on a subsequent success.
    """

    tokens: int = 0
    requests: int = 0
    failed_requests: int = 0
    cost: float = 0.0
    retry_after_count: int = 0
    cache_hit_count: int = 0
    cache_report_count: int = 0
    latency_total_s: float = 0.0
    latency_count: int = 0
    tokens_per_s: float = 0.0
    tokens_per_s_total: float = 0.0
    tokens_per_s_count: int = 0
    last_seen: float | None = None
    last_success_at: float | None = None
    disable_reason: str | None = None
    disable_at: float | None = None
    retry_at: float | None = None

    def _record_usage_tokens(self, usage: Any) -> int | None:
        if not isinstance(usage, Mapping):
            return None
        parsed_outputs = reported_output(usage)
        if reported_total(usage) is not None or (
            reported_input(usage) is not None and parsed_outputs is not None
        ):
            self.tokens += usage_breakdown(usage).total_tokens
        return parsed_outputs

    def _record_failure_and_retry(self, event: Mapping[str, Any], timestamp: float) -> None:
        reported_reason = event.get("failure_reason")
        failure_reason = reported_reason if isinstance(reported_reason, str) else ""
        failure_present = bool(failure_reason)
        if failure_present:
            self.failed_requests += 1
            if failure_reason.startswith(("config_error:", "auth_error:")):
                self.disable_reason = failure_reason
                self.disable_at = timestamp
        else:
            self.disable_reason = None
            self.disable_at = None
            self.last_success_at = timestamp

        retry_after = _finite_non_negative(event.get("retry_after_s"))
        if failure_present and (
            event.get("request_rate_status") == "cooldown"
            or "429" in failure_reason
            or retry_after is not None
        ):
            self.retry_after_count += 1
            if retry_after is not None:
                self.retry_at = max(self.retry_at or 0.0, timestamp + retry_after)
        elif not failure_present:
            self.retry_at = None

    def _record_latency(self, latency: Any, output_tokens: float | None) -> None:
        parsed_latency = _finite_non_negative(latency)
        if parsed_latency is None:
            return
        self.latency_total_s += parsed_latency
        self.latency_count += 1
        if output_tokens is not None and parsed_latency > 0:
            rate = output_tokens / parsed_latency
            if math.isfinite(rate):
                self.tokens_per_s_total += rate
                self.tokens_per_s_count += 1
                self.tokens_per_s = self.tokens_per_s_total / self.tokens_per_s_count

    def record(self, event: Mapping[str, Any], *, now: float | None = None) -> None:
        """Fold one usage_event payload into this provider's debt."""
        timestamp = time.time() if now is None else now
        self.requests += 1
        if self.tokens_per_s_count <= 0 and self.tokens_per_s > 0:
            self.tokens_per_s_total = self.tokens_per_s
            self.tokens_per_s_count = 1
        output_tokens = self._record_usage_tokens(event.get("usage"))
        parsed_cost = _finite_non_negative(event.get("estimated_cost_usd"))
        if parsed_cost is not None:
            self.cost += parsed_cost
        self._record_failure_and_retry(event, timestamp)
        provider_cache_hit = event.get("provider_cache_hit")
        if type(provider_cache_hit) is bool:
            self.cache_report_count += 1
            if provider_cache_hit:
                self.cache_hit_count += 1
        self._record_latency(event.get("latency_s"), output_tokens)
        self.last_seen = timestamp


def _debt_from_mapping(entry: Mapping[str, Any]) -> ProviderDebt:
    """Parse one ledger entry, ignoring malformed fields."""
    debt = ProviderDebt()
    for field_name in _DEBT_INT_FIELDS:
        parsed_int = _finite_non_negative(entry.get(field_name))
        if parsed_int is not None:
            setattr(debt, field_name, int(parsed_int))
    for field_name in (*_DEBT_CUM_FLOAT_FIELDS, "tokens_per_s"):
        parsed = _finite_non_negative(entry.get(field_name))
        if parsed is not None:
            setattr(debt, field_name, parsed)
    if debt.tokens_per_s_count > 0 and debt.tokens_per_s_total >= 0:
        debt.tokens_per_s = debt.tokens_per_s_total / debt.tokens_per_s_count
    elif debt.tokens_per_s > 0:
        debt.tokens_per_s_total = debt.tokens_per_s
        debt.tokens_per_s_count = 1
    debt.retry_at = _finite_non_negative(entry.get("retry_at"))
    debt.last_seen = _finite_float(entry.get("last_seen"))
    debt.last_success_at = _finite_float(entry.get("last_success_at"))
    disable_reason = entry.get("disable_reason")
    if isinstance(disable_reason, str) and disable_reason:
        debt.disable_reason = disable_reason
    debt.disable_at = _finite_non_negative(entry.get("disable_at"))
    return debt


def _copy_debts(debts: Mapping[str, ProviderDebt]) -> dict[str, ProviderDebt]:
    return {name: replace(debt) for name, debt in debts.items()}


def _merge_retry_at(
    base: ProviderDebt,
    local: ProviderDebt,
    baseline: ProviderDebt | None,
    local_successes: int,
) -> float | None:
    if local.retry_at is not None:
        return local.retry_at if base.retry_at is None else max(base.retry_at, local.retry_at)
    if base.retry_at is None:
        return None
    same_as_baseline = (baseline.retry_at if baseline is not None else None) == base.retry_at
    local_success_ts = (
        local.last_success_at if local.last_success_at is not None else local.last_seen
    )
    if local_successes > 0 and local_success_ts is not None:
        if same_as_baseline and (base.last_seen is None or local_success_ts > base.last_seen):
            return None
        if local_success_ts >= base.retry_at:
            return None
    return base.retry_at


def _merge_quarantine_fields(
    base: ProviderDebt,
    local: ProviderDebt,
    baseline: ProviderDebt | None,
    local_successes: int,
) -> dict[str, Any]:
    baseline_reason = baseline.disable_reason if baseline is not None else None
    baseline_at = baseline.disable_at if baseline is not None else None
    local_recorded_quarantine = local.disable_reason is not None and (
        baseline is None
        or local.disable_reason != baseline_reason
        or (
            local.disable_at is not None and (baseline_at is None or local.disable_at > baseline_at)
        )
    )
    if local_recorded_quarantine:
        base_superseded = (
            base.disable_at is not None
            and local.disable_at is not None
            and local.disable_at < base.disable_at
        )
        base_cleared_newer = (
            base.disable_reason is None
            and base.last_success_at is not None
            and local.disable_at is not None
            and local.disable_at < base.last_success_at
        )
        if not base_superseded and not base_cleared_newer:
            return {"disable_reason": local.disable_reason, "disable_at": local.disable_at}
    elif local.disable_reason is None and local_successes > 0:
        local_success_ts = (
            local.last_success_at if local.last_success_at is not None else local.last_seen
        )
        base_quarantine_newer = (
            base.disable_reason is not None
            and base.disable_at is not None
            and local_success_ts is not None
            and local_success_ts < base.disable_at
        )
        if not base_quarantine_newer:
            return {"disable_reason": None, "disable_at": None}
    return {}


class DebtStore:
    """Usage-debt ledger: durable file plus in-memory session accumulator.

    ``load`` replaces memory with exponentially decayed persisted debt while
    recording both the decayed baseline (``_baseline_debts``) and raw snapshot
    (``_source_debts``) so ``save`` can merge session deltas under a file lock
    without overwriting concurrent sessions.
    """

    _DECAY_HALF_LIFE_HOURS = 24.0

    def __init__(self, path: str | Path | None = None) -> None:
        if path is not None:
            self._path = Path(path)
        else:
            configured = os.environ.get("CAMBIUM_ROUTING_STATE", "").strip()
            self._path = (
                Path(configured).expanduser().resolve()
                if configured
                else default_routing_state_path()
            )
        self._debts: dict[str, ProviderDebt] = {}
        self._baseline_debts: dict[str, ProviderDebt] = {}
        self._source_debts: dict[str, ProviderDebt] = {}
        self._dirty = False

    @property
    def path(self) -> Path:
        return self._path

    @property
    def dirty(self) -> bool:
        return self._dirty

    def _read_persisted_debts(self) -> dict[str, ProviderDebt]:
        try:
            text = self._path.read_text(encoding="utf-8")
        except FileNotFoundError:
            return {}
        try:
            raw = json.loads(text)
        except ValueError as exc:
            raise ValueError(f"invalid routing ledger JSON: {self._path}") from exc
        if not (
            isinstance(raw, Mapping)
            and raw.get("version") == _ROUTING_STATE_VERSION
            and isinstance(raw.get("providers"), Mapping)
        ):
            raise ValueError(f"invalid routing ledger schema: {self._path}")
        return {
            name: _debt_from_mapping(entry)
            for name, entry in raw["providers"].items()
            if isinstance(name, str) and isinstance(entry, Mapping)
        }

    @staticmethod
    def _merge_provider_debt(
        base: ProviderDebt,
        local: ProviderDebt,
        baseline: ProviderDebt | None,
    ) -> ProviderDebt:
        updates: dict[str, Any] = {
            field_name: getattr(base, field_name)
            + getattr(local, field_name)
            - (getattr(baseline, field_name, 0) if baseline is not None else 0)
            for field_name in (*_DEBT_INT_FIELDS, *_DEBT_CUM_FLOAT_FIELDS)
        }
        baseline_requests = baseline.requests if baseline is not None else 0
        baseline_failed = baseline.failed_requests if baseline is not None else 0
        local_successes = (local.requests - baseline_requests) - (
            local.failed_requests - baseline_failed
        )
        updates.update(_merge_quarantine_fields(base, local, baseline, local_successes))
        last_seen = base.last_seen
        if local.last_seen is not None and (last_seen is None or local.last_seen > last_seen):
            last_seen = local.last_seen
        updates["last_seen"] = last_seen
        last_success_at = base.last_success_at
        if local.last_success_at is not None and (
            last_success_at is None or local.last_success_at > last_success_at
        ):
            last_success_at = local.last_success_at
        updates["last_success_at"] = last_success_at
        updates["retry_at"] = _merge_retry_at(base, local, baseline, local_successes)
        merged = replace(base, **updates)
        if merged.tokens_per_s_count > 0 and merged.tokens_per_s_total >= 0:
            merged.tokens_per_s = merged.tokens_per_s_total / merged.tokens_per_s_count
        return merged

    def _merge_with_current(self, current: Mapping[str, ProviderDebt]) -> dict[str, ProviderDebt]:
        merged: dict[str, ProviderDebt] = {}
        for name in set(current) | set(self._debts):
            on_disk = current.get(name)
            local = self._debts.get(name)
            if local is None:
                if on_disk is not None:
                    merged[name] = replace(on_disk)
                continue
            baseline = self._baseline_debts.get(name)
            source = self._source_debts.get(name)
            unchanged = on_disk is None or (source is not None and on_disk == source)
            base = (baseline if baseline is not None else ProviderDebt()) if unchanged else on_disk
            merged[name] = self._merge_provider_debt(cast(ProviderDebt, base), local, baseline)
        return merged

    def load(self) -> None:
        """Replace memory with the persisted ledger, applying 24h exponential decay.

        Decay reduces evidence weight (sample counts) rather than distorting
        measured latency or throughput means when counts are rounded.
        """
        persisted = self._read_persisted_debts()
        debts: dict[str, ProviderDebt] = {}
        now = time.time()
        for name, debt in persisted.items():
            if debt.last_seen is None or not math.isfinite(debt.last_seen):
                debts[name] = debt
                continue
            age_hours = max(0.0, (now - debt.last_seen) / 3600.0)
            factor = 0.5 ** (age_hours / self._DECAY_HALF_LIFE_HOURS)
            if factor <= 0.99:
                latency_count = round(debt.latency_count * factor)
                rate_count = round(debt.tokens_per_s_count * factor)
                latency_total = (
                    debt.latency_total_s * latency_count / debt.latency_count
                    if debt.latency_count
                    else 0.0
                )
                debt = replace(
                    debt,
                    tokens=round(debt.tokens * factor),
                    requests=round(debt.requests * factor),
                    failed_requests=round(debt.failed_requests * factor),
                    retry_after_count=round(debt.retry_after_count * factor),
                    cache_hit_count=round(debt.cache_hit_count * factor),
                    cache_report_count=round(debt.cache_report_count * factor),
                    latency_total_s=latency_total,
                    latency_count=latency_count,
                    tokens_per_s=debt.tokens_per_s if rate_count else 0.0,
                    tokens_per_s_total=debt.tokens_per_s * rate_count,
                    tokens_per_s_count=rate_count,
                    cost=debt.cost * factor,
                )
            debts[name] = debt
        self._debts = debts
        self._baseline_debts = _copy_debts(debts)
        self._source_debts = _copy_debts(persisted)
        self._dirty = False

    def record(self, event: Mapping[str, Any]) -> None:
        """Fold one usage event into the in-memory accumulator."""
        provider = event.get("provider")
        if not isinstance(provider, str) or not provider:
            return
        debt = self._debts.setdefault(provider, ProviderDebt())
        debt.record(event)
        self._dirty = True

    def as_mapping(self) -> dict[str, ProviderDebt]:
        return dict(self._debts)

    def save(self) -> None:
        """Atomically persist the ledger (redacted counts/tokens only)."""
        self._path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        lock_path = self._path.with_name(f".{self._path.name}.lock")
        with lock_path.open("a+", encoding="ascii", newline="\n") as lock:
            if fcntl is not None:
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
            try:
                debts = self._merge_with_current(self._read_persisted_debts())
                providers: dict[str, dict[str, Any]] = {}
                for name, debt in sorted(debts.items()):
                    entry = {key: getattr(debt, key) for key in _DEBT_SERIALIZED_FIELDS}
                    if debt.last_success_at is not None:
                        entry["last_success_at"] = debt.last_success_at
                    if debt.retry_at is not None:
                        entry["retry_at"] = debt.retry_at
                    if debt.disable_reason is not None:
                        entry["disable_reason"] = debt.disable_reason
                        if debt.disable_at is not None:
                            entry["disable_at"] = debt.disable_at
                    providers[name] = entry
                content = (
                    json.dumps(
                        {"version": _ROUTING_STATE_VERSION, "providers": providers},
                        indent=2,
                        sort_keys=True,
                    )
                    + "\n"
                )
                replace_text(self._path, content)
            finally:
                if fcntl is not None:
                    fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
        self._debts = _copy_debts(debts)
        self._baseline_debts = _copy_debts(debts)
        self._source_debts = _copy_debts(debts)
        self._dirty = False


def _window_allowance(provider: Any) -> float:
    allowance = _finite_float(getattr(provider, "token_window_allowance", 0.0) or 0.0)
    if allowance is None or allowance <= 0:
        return float(DEFAULT_TOKEN_WINDOW_ALLOWANCE)
    return allowance


def _normalized_utilization(provider: Any, debt: Mapping[str, ProviderDebt] | None) -> float:
    current = debt.get(provider.name) if debt is not None else None
    tokens = current.tokens if current is not None else 0
    return tokens / _window_allowance(provider)


def retry_at(entry: Any) -> float | None:
    """Read a persisted cooldown deadline from either debt representation."""
    return _finite_float(_debt_field(entry, "retry_at"))


def _active_quarantine_class(entry: Any, *, now: float | None = None) -> str | None:
    reason = _debt_field(entry, "disable_reason")
    if not isinstance(reason, str):
        return None
    classification = reason.partition(":")[0]
    if classification not in {"auth_error", "config_error"}:
        return None
    disabled_at = _finite_float(_debt_field(entry, "disable_at"))
    if disabled_at is None:
        return None
    current = time.time() if now is None else now
    return classification if current - disabled_at < QUARANTINE_RETRY_S else None


def provider_is_quarantined(
    provider_name: str, debt: Mapping[str, Any] | None, *, now: float | None = None
) -> bool:
    """Return whether routing debt carries a recent auth/config quarantine."""
    if debt is None:
        return False
    return _active_quarantine_class(debt.get(provider_name), now=now) is not None


def provider_exclusion_reason(
    provider: Any, debt: Mapping[str, Any] | None, *, now: float | None = None
) -> str | None:
    """Explain the durable admission exclusions shared by every selector."""
    if not getattr(provider, "enabled", True):
        return "provider config has enabled=false"
    if debt is None:
        return None
    classification = _active_quarantine_class(debt.get(provider.name), now=now)
    return f"active {classification} quarantine" if classification is not None else None


@dataclass(frozen=True)
class ProviderAssignment:
    """The resolved (provider, model, tier) for one task."""

    provider: str
    model: str
    tier: str


class LaneCapacityExhausted(ValueError):
    """Capacity is temporary; an observed reset can wake admission without polling."""

    def __init__(self, message: str, *, retry_at: float | None = None) -> None:
        super().__init__(message)
        self.retry_at = retry_at


def quota_status(
    provider: str,
    windows: Sequence[Any],
    *,
    now: float | None = None,
) -> tuple[float | None, float | None, float]:
    """Return observed utilization, blocked-until time and next reset.

    No observation means unknown, never a fabricated allowance; expired
    snapshots neither block admission nor bias a new quota window.
    """
    timestamp = time.time() if now is None else now
    fractions: list[float] = []
    exhausted: list[float] = []
    resets: list[float] = []
    for window in windows:
        if window.provider != provider or window.reset_at <= timestamp:
            continue
        resets.append(window.reset_at)
        for allowance, used in (
            (window.allowance_tokens, window.used_tokens),
            (window.allowance_requests, window.used_requests),
        ):
            if allowance <= 0:
                continue
            usable = usable_allowance(allowance, window.reserve_fraction)
            fraction = used / usable if usable > 0 else 1.0
            fractions.append(fraction)
            if fraction >= 1.0:
                exhausted.append(window.reset_at)
    return (
        max(fractions) if fractions else None,
        max(exhausted) if exhausted else None,
        min(resets) if resets else math.inf,
    )


def _is_temporarily_blocked(
    provider_name: str,
    debt: Mapping[str, ProviderDebt] | None,
    quota_windows: Sequence[Any],
    timestamp: float,
) -> bool:
    entry = debt.get(provider_name) if debt is not None else None
    return (retry_at(entry) or 0.0) > timestamp or (
        quota_status(provider_name, quota_windows, now=timestamp)[1] is not None
    )


def _assignment_tier(providers: Sequence[Any], provider_name: str, pinned_tier: str | None) -> str:
    if isinstance(pinned_tier, str) and pinned_tier:
        return pinned_tier
    for provider in providers:
        if provider.name == provider_name:
            return provider.tier.value
    raise ValueError(f"assigned provider {provider_name!r} not found among candidates")


def resolve_assignment(
    providers: Sequence[Any],
    candidates: Sequence[str],
    debt: Mapping[str, ProviderDebt] | None,
    lanes: Mapping[str, LaneState] | None,
    *,
    requirements: Mapping[str, Any] | None = None,
    authorized: frozenset[str] | None = None,
    pinned_tier: str | None = None,
    quota_windows: Sequence[Any] = (),
) -> ProviderAssignment | None:
    """Pure ``(provider, model, tier)`` selection for one un-pinned task.

    Filters ``providers`` to the authorized set, candidate models, optional
    pinned tier, durable exclusions, cooldowns/quota resets, and lane capacity,
    then picks via :func:`score_providers` (when ``requirements`` are given) or
    :func:`select_lane`. Returns ``None`` when only temporary blocks/lane caps
    exclude matching providers; raises ``ValueError`` on permanent mismatches.
    """
    pool = list(providers)
    if authorized is not None:
        pool = [p for p in pool if p.name in authorized]
    if pinned_tier:
        pool = [p for p in pool if p.tier.value == pinned_tier]
    if requirements:
        validate_requirements(requirements)
    if not candidates:
        raise ValueError("model_candidates must be a non-empty list of model ids")
    matching = [p for p in pool if getattr(p, "model", "") in candidates]
    if not matching:
        raise ValueError(
            f"model_candidates {list(candidates)!r} match no authorized configured provider"
        )
    timestamp = time.time()
    exclusions: list[str] = []
    pool = []
    for p in matching:
        reason = provider_exclusion_reason(p, debt, now=timestamp)
        if reason is not None:
            exclusions.append(f"{p.name}: {reason}")
        else:
            pool.append(p)
    if not pool and exclusions:
        raise ValueError("no eligible provider; excluded " + ", ".join(exclusions))
    pool = [p for p in pool if not _is_temporarily_blocked(p.name, debt, quota_windows, timestamp)]
    if not pool:
        return None
    try:
        if requirements:
            provider_name, model, _ = score_providers(
                pool,
                candidates,
                debt,
                lanes,
                requirements=requirements,
                quota_windows=quota_windows,
                now=timestamp,
            )[0]
        else:
            provider_name, model = select_lane(
                pool,
                candidates,
                debt,
                lanes or {},
                quota_windows=quota_windows,
                now=timestamp,
            )
    except LaneCapacityExhausted:
        return None
    return ProviderAssignment(
        provider=provider_name,
        model=model,
        tier=_assignment_tier(pool, provider_name, pinned_tier),
    )


def _valid_positive_int_cap(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return max(1, value)


@dataclass
class LaneState:
    """Per-provider admission state with separate request rate and concurrency.

    ``requests_per_minute`` replenishes a request-token bucket; ``max_in_flight``
    is a simultaneous-request cap. ``rpm_allowance``/``max_concurrency`` retain
    direct-construction compatibility for legacy lanes, while external
    ``lane.in_flight += 1`` reservations spend request tokens on new-style lanes.
    """

    in_flight: int = 0
    rpm_allowance: float = 60.0
    max_concurrency: int | None = None
    requests_per_minute: float | None = None
    max_in_flight: int | None = None
    request_slots: float | None = None
    _request_slots_updated_at: float | None = field(default=None, repr=False, compare=False)
    _tracks_request_slots: bool = field(default=False, init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        if isinstance(self.in_flight, bool) or not isinstance(self.in_flight, int):
            raise ValueError("in_flight must be an integer")
        if self.in_flight < 0:
            raise ValueError("in_flight must not be negative")
        canonical = self.requests_per_minute
        if canonical is not None:
            parsed = _finite_float(canonical)
            if parsed is None or parsed <= 0:
                raise ValueError("requests_per_minute must be a positive number")
            canonical = parsed
            object.__setattr__(self, "requests_per_minute", canonical)
        if self.max_in_flight is not None:
            if (
                isinstance(self.max_in_flight, bool)
                or not isinstance(self.max_in_flight, int)
                or self.max_in_flight <= 0
            ):
                raise ValueError("max_in_flight must be a positive integer")
        if canonical is not None or self.request_slots is not None:
            if self.request_slots is None:
                slots = canonical if canonical is not None else max(self.rpm_allowance, 1.0)
            else:
                parsed_slots = _finite_non_negative(self.request_slots)
                if parsed_slots is None:
                    raise ValueError("request_slots must be a non-negative number")
                slots = parsed_slots
            self._enable_request_slots(float(slots))

    def _enable_request_slots(self, slots: float) -> None:
        object.__setattr__(self, "request_slots", slots)
        object.__setattr__(self, "_request_slots_updated_at", time.monotonic())
        object.__setattr__(self, "_tracks_request_slots", True)
        if self.in_flight:
            self._consume_request_slots(self.in_flight)

    @classmethod
    def from_provider(cls, provider: Any, *, in_flight: int = 0) -> LaneState:
        rate = getattr(provider, "requests_per_minute", getattr(provider, "rpm", 60))
        max_in_flight = getattr(provider, "max_in_flight", None)
        return cls(
            in_flight=in_flight,
            requests_per_minute=rate,
            max_in_flight=1 if max_in_flight is None else max_in_flight,
        )

    def configure_from_provider(self, provider: Any) -> None:
        marker = getattr(provider, "_independent_capacity_model", None)
        if marker is False or self._tracks_request_slots:
            return
        if marker is None and not (
            getattr(provider, "requests_per_minute", None) is not None
            or getattr(provider, "max_in_flight", None) is not None
        ):
            return
        raw_rate = getattr(provider, "requests_per_minute", None)
        if raw_rate is None:
            raw_rate = getattr(provider, "rpm", None)
        parsed_rate = _finite_float(raw_rate)
        rate = (
            parsed_rate
            if parsed_rate is not None and parsed_rate > 0
            else float(self.rpm_allowance)
        )
        max_in_flight = int(getattr(provider, "max_in_flight", None) or 1)
        object.__setattr__(self, "requests_per_minute", rate)
        object.__setattr__(self, "max_in_flight", max_in_flight)
        self._enable_request_slots(rate)

    def _consume_request_slots(
        self,
        count: int = 1,
        *,
        retry_after_count: int = 0,
        now: float | None = None,
    ) -> None:
        if self.request_slots is None or count <= 0:
            return
        self._refill_request_slots(now=now, retry_after_count=retry_after_count)
        object.__setattr__(self, "request_slots", max(0.0, self.request_slots - count))

    def _refill_request_slots(self, now: float | None = None, retry_after_count: int = 0) -> None:
        if self.request_slots is None or self.requests_per_minute is None:
            return
        timestamp = time.monotonic() if now is None else float(now)
        cap = float(self.effective_request_slot_cap(retry_after_count))
        started = self._request_slots_updated_at
        if started is None:
            object.__setattr__(self, "request_slots", min(cap, self.request_slots))
            object.__setattr__(self, "_request_slots_updated_at", timestamp)
            return
        elapsed = max(0.0, timestamp - started)
        if elapsed <= 0:
            if self.request_slots > cap:
                object.__setattr__(self, "request_slots", cap)
            return
        rate = self.effective_request_rate(retry_after_count)
        replenished = self.request_slots + elapsed * rate / 60.0
        object.__setattr__(self, "request_slots", min(cap, replenished))
        object.__setattr__(self, "_request_slots_updated_at", timestamp)

    def __setattr__(self, name: str, value: Any) -> None:
        if name == "in_flight" and getattr(self, "_tracks_request_slots", False):
            previous = getattr(self, "in_flight", 0)
            object.__setattr__(self, name, value)
            if isinstance(value, int) and value > previous:
                self._consume_request_slots(value - previous)
            return
        object.__setattr__(self, name, value)

    def effective_request_rate(self, retry_after_count: int = 0) -> float:
        base = self.rpm_allowance if self.requests_per_minute is None else self.requests_per_minute
        return max(1.0, float(base) * max(0.5, 1.0 - retry_after_count / 50.0))

    def effective_request_slot_cap(self, retry_after_count: int = 0) -> int:
        return max(1, int(self.effective_request_rate(retry_after_count)))

    def has_request_slot(self, retry_after_count: int = 0, *, now: float | None = None) -> bool:
        if self.request_slots is None:
            return True
        self._refill_request_slots(now=now, retry_after_count=retry_after_count)
        cap = self.effective_request_slot_cap(retry_after_count)
        if self.request_slots > cap:
            object.__setattr__(self, "request_slots", float(cap))
        return self.request_slots >= 1.0

    def effective_in_flight_cap(self, retry_after_count: int) -> int:
        """Return concurrent capacity for independently modeled vs legacy lanes.

        New-style lanes apply 429 pressure only to request tokens so a
        high-concurrency provider never loses in-flight slots merely because
        its request rate is low; legacy direct lanes retain their rpm-derived cap.
        """
        if self.requests_per_minute is not None or self.max_in_flight is not None:
            configured = self.max_concurrency if self.max_in_flight is None else self.max_in_flight
            return _valid_positive_int_cap(configured) or 1
        decay = max(0.5, 1.0 - retry_after_count / 50.0)
        cap = max(1, int(self.rpm_allowance * decay))
        if self.max_concurrency is not None:
            parsed = _valid_positive_int_cap(self.max_concurrency)
            return 1 if parsed is None else min(cap, parsed)
        return cap

    def can_admit(self, retry_after_count: int = 0, *, now: float | None = None) -> bool:
        return self.in_flight < self.effective_in_flight_cap(
            retry_after_count
        ) and self.has_request_slot(retry_after_count, now=now)

    def reserve(self, retry_after_count: int = 0, *, now: float | None = None) -> bool:
        if not self.can_admit(retry_after_count, now=now):
            return False
        self._consume_request_slots(retry_after_count=retry_after_count, now=now)
        object.__setattr__(self, "in_flight", self.in_flight + 1)
        return True

    def next_request_slot_at(
        self, now: float | None = None, retry_after_count: int = 0
    ) -> float | None:
        """Wall-clock epoch when the next request token refills, else None."""
        if (
            self.request_slots is None
            or self.requests_per_minute is None
            or not math.isfinite(self.requests_per_minute)
            or self.requests_per_minute <= 0
        ):
            return None
        self._refill_request_slots(retry_after_count=retry_after_count)
        slots = self.request_slots
        if slots is None or slots >= 1.0:
            return None
        timestamp = time.time() if now is None else float(now)
        return timestamp + (1.0 - slots) * 60.0 / self.effective_request_rate(retry_after_count)

    def release(self) -> None:
        if self.in_flight > 0:
            object.__setattr__(self, "in_flight", self.in_flight - 1)


def _lane_allows(
    provider: Any,
    debt: Mapping[str, ProviderDebt] | None,
    lanes: Mapping[str, LaneState] | None,
) -> bool:
    # An empty/None lane map means legacy callers did not request lane tracking;
    # once populated, a missing provider is an incomplete view and fails closed.
    if not lanes:
        return True
    lane = lanes.get(provider.name)
    if lane is None:
        return False
    current = debt.get(provider.name) if debt is not None else None
    lane.configure_from_provider(provider)
    return lane.can_admit(current.retry_after_count if current is not None else 0)


def _resource_rank(
    provider: Any,
    debt: Mapping[str, ProviderDebt] | None,
    lanes: Mapping[str, LaneState],
    quota_windows: Sequence[Any],
    *,
    now: float | None = None,
) -> tuple[float, int, float, int]:
    lane = lanes.get(provider.name)
    current = debt.get(provider.name) if debt is not None else None
    measured, _blocked, reset = quota_status(provider.name, quota_windows, now=now)
    return (
        measured if measured is not None else _normalized_utilization(provider, debt),
        lane.in_flight if lane is not None else 0,
        reset,
        current.requests if current is not None else 0,
    )


def select_lane(
    providers: Sequence[Any],
    candidates: Sequence[str],
    debt: Mapping[str, ProviderDebt] | None,
    lanes: Mapping[str, LaneState],
    *,
    quota_windows: Sequence[Any] = (),
    now: float | None = None,
) -> tuple[str, str]:
    """Max-min admission pick over per-provider lanes.

    Selects the least-utilized eligible provider with both a request token and
    an in-flight slot, ranking by ``(utilization, in_flight, reset_at, requests,
    config_index)``. Raises ``ValueError`` when no eligible provider matches
    ``candidates`` and ``LaneCapacityExhausted`` when all matching lanes are full.
    """
    candidates = tuple(candidates)
    if not candidates:
        raise ValueError("model_candidates must be a non-empty list of model ids")
    serving: list[tuple[int, Any]] = []
    matching = False
    exclusions: list[str] = []
    timestamp = time.time() if now is None else now
    for index, provider in enumerate(providers):
        model = getattr(provider, "model", "")
        if not (isinstance(model, str) and model in candidates):
            continue
        reason = provider_exclusion_reason(provider, debt, now=timestamp)
        if reason is not None:
            exclusions.append(f"{provider.name}: {reason}")
            continue
        matching = True
        if _is_temporarily_blocked(provider.name, debt, quota_windows, timestamp):
            continue
        if not _lane_allows(provider, debt, lanes):
            continue
        serving.append((index, provider))
    if not matching:
        details = "; excluded " + ", ".join(exclusions) if exclusions else ""
        raise ValueError(
            f"model_candidates {list(candidates)!r} match no eligible provider{details}"
        )
    if not serving:
        raise LaneCapacityExhausted(
            f"model_candidates {list(candidates)!r} match no enabled configured "
            "provider with a spare lane"
        )
    _, winner = min(
        serving,
        key=lambda item: (
            *_resource_rank(item[1], debt, lanes, quota_windows, now=timestamp),
            item[0],
        ),
    )
    return winner.name, winner.model


def context_window_satisfies(provider: Any, required_context_tokens: int) -> bool:
    """Return whether ``provider`` declares enough context capacity.

    Context is a hard capability boundary: an omitted/zero capacity never
    satisfies a positive ``required_context_tokens`` demand.
    """
    if required_context_tokens <= 0:
        return True
    capacity = getattr(provider, "context_window", 0) or 0
    return (
        not isinstance(capacity, bool)
        and isinstance(capacity, int | float)
        and capacity >= required_context_tokens
    )


def provider_satisfies_request(provider: Any, request: RoutingRequest) -> bool:
    """Apply the request's static hard constraints to one provider.

    Live health, token buckets, and tier cascades remain in Diffundo's call
    loop. A ``ProviderLease`` pins ``(provider, model)`` but never bypasses
    context-window, Python-tool, or billing constraints.
    """
    if not getattr(provider, "enabled", True):
        return False
    lease = request.lease
    if lease is not None:
        if getattr(provider, "name", None) != getattr(lease, "provider", None) or getattr(
            provider, "model", None
        ) != getattr(lease, "model", None):
            return False
    elif (
        request.model
        and not request.allow_model_substitution
        and getattr(provider, "model", None) != request.model
    ):
        return False
    if request.quality == "high" and getattr(provider, "tier", None) is not ProviderTier.STRONG:
        return False
    if not context_window_satisfies(provider, request.required_context_tokens):
        return False
    if request.needs_native_tools and not getattr(provider, "supports_native_tools", False):
        return False
    if request.needs_python_tool and not getattr(provider, "supports_python_tool", False):
        return False
    billing = getattr(provider, "billing_mode", "metered")
    billing_value = getattr(billing, "value", billing)
    if billing_value in {"metered", "subscription"}:
        return request.allow_paid
    return request.allow_free


def validate_requirements(requirements: Mapping[str, Any] | None) -> dict[str, Any]:
    """Validate a task's capability/quality requirements, fail-closed.

    ``quality`` must be ``"high"`` or ``"normal"``; ``min_context_window`` must
    be a positive int; tool and billing flags must be booleans; unknown keys
    raise ``ValueError`` so unrecognized constraints never silently downgrade.
    """
    if requirements is None:
        return {}
    if not isinstance(requirements, Mapping):
        raise ValueError("requirements must be a mapping")
    unknown = sorted((key for key in requirements if key not in _REQUIREMENT_KEYS), key=repr)
    if unknown:
        raise ValueError("unknown requirement key(s): " + ", ".join(map(repr, unknown)))
    if "quality" in requirements and (
        not isinstance(requirements["quality"], str)
        or requirements["quality"] not in ("high", "normal")
    ):
        raise ValueError("requirements.quality must be 'high' or 'normal'")
    if "min_context_window" in requirements:
        min_ctx = requirements["min_context_window"]
        if isinstance(min_ctx, bool) or not isinstance(min_ctx, int) or min_ctx <= 0:
            raise ValueError("requirements.min_context_window must be a positive int")
    for key in _BOOL_REQUIREMENT_KEYS:
        if key in requirements and type(requirements[key]) is not bool:
            raise ValueError(f"requirements.{key} must be a boolean")
    return dict(requirements)


def score_providers(
    providers: Sequence[Any],
    candidates: Sequence[str],
    debt: Mapping[str, ProviderDebt] | None,
    lanes: Mapping[str, LaneState] | None = None,
    *,
    requirements: Mapping[str, Any] | None = None,
    quota_windows: Sequence[Any] = (),
    now: float | None = None,
) -> list[tuple[str, str, float]]:
    """Capability-constrained scoring of providers serving a candidate model.

    Enforces strict hard capability filters (``quality == "high"`` requires
    ``ProviderTier.STRONG``; ``min_context_window`` requires an explicit
    ``context_window >= min_context_window``; native-tool, Python-tool, and
    billing flags filter strictly; unknown keys raise ``ValueError``), then
    orders eligible providers via ``cambium.selection.order_candidates`` (with
    live observed quota resource ordering taking precedence and quality
    breaking ties).
    """
    capability_request = RoutingRequest.from_requirements(
        requirements, allow_model_substitution=True
    )
    candidates = tuple(candidates)
    if not candidates:
        raise ValueError("model_candidates must be a non-empty list of model ids")
    eligible: list[Any] = []
    capability_matches = 0
    exclusions: list[str] = []
    timestamp = time.time() if now is None else now
    for provider in providers:
        model = getattr(provider, "model", "")
        if not (isinstance(model, str) and model in candidates):
            continue
        reason = provider_exclusion_reason(provider, debt, now=timestamp)
        if reason is not None:
            exclusions.append(f"{provider.name}: {reason}")
            continue
        if not provider_satisfies_request(provider, capability_request):
            continue
        capability_matches += 1
        if _is_temporarily_blocked(provider.name, debt, quota_windows, timestamp):
            continue
        if not _lane_allows(provider, debt, lanes):
            continue
        eligible.append(provider)
    if not eligible:
        if capability_matches:
            raise LaneCapacityExhausted(
                f"model_candidates {list(candidates)!r} match no enabled configured "
                "provider with a spare lane"
            )
        if exclusions:
            raise ValueError(
                f"model_candidates {list(candidates)!r} have no eligible provider; excluded "
                + ", ".join(exclusions)
            )
        raise ValueError(
            f"model_candidates {list(candidates)!r} match no enabled configured "
            "provider satisfying task requirements"
        )
    ordered = order_candidates(
        eligible,
        debt=debt,
        incumbent=None,
        rotation_offset=0,
        now=timestamp,
        weights=DEFAULT_WEIGHTS,
    )
    if any(
        quota_status(provider.name, quota_windows, now=timestamp)[0] is not None
        for provider in ordered
    ):
        ordered.sort(
            key=lambda provider: _resource_rank(
                provider, debt, lanes or {}, quota_windows, now=timestamp
            )
        )
    return [(provider.name, provider.model, float(rank)) for rank, provider in enumerate(ordered)]


__all__ = [
    "DEFAULT_ROUTING_STATE_PATH",
    "DEFAULT_TOKEN_WINDOW_ALLOWANCE",
    "DebtStore",
    "LaneCapacityExhausted",
    "LaneState",
    "ProviderAssignment",
    "ProviderDebt",
    "QualityWeights",
    "RoutingRequest",
    "context_window_satisfies",
    "provider_exclusion_reason",
    "provider_is_quarantined",
    "provider_satisfies_request",
    "retry_at",
    "score_providers",
    "select_lane",
    "resolve_assignment",
    "validate_requirements",
]
