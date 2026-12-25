"""Shared provider leases and durable quota accounting.

Provider admission policy lives exclusively in :mod:`cambium.routing`. This
module owns only the provider-domain values shared by configuration, Diffundo,
and the operator quota CLI:
- immutable provider/model leases for one semantic trunk;
- validated quota-window and cache-capability specifications;
- transactional, cross-process quota reservations, observations, and cooldowns;
- stable quota snapshots for observability.
"""

from __future__ import annotations

import math
import os
import random
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from contextlib import closing
from dataclasses import asdict, dataclass
from decimal import ROUND_FLOOR, Decimal
from enum import StrEnum
from pathlib import Path
from typing import Any

_RESERVATION_RETENTION_S = 24 * 60 * 60
_MAX_SQLITE_INT = (1 << 63) - 1
_QUOTA_SNAPSHOT_SQL = (
    "SELECT provider,name,reset_at,allowance_tokens,used_tokens,"
    "allowance_requests,used_requests,reserve_fraction FROM quota_windows"
)
_UPSERT_QUOTA_WINDOW_SQL = (
    "INSERT INTO quota_windows(provider,name,reset_at,allowance_tokens,used_tokens,"
    "allowance_requests,used_requests,reserve_fraction,updated_at) "
    "VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(provider,name) DO UPDATE SET "
    "reset_at=excluded.reset_at, allowance_tokens=excluded.allowance_tokens, "
    "used_tokens=excluded.used_tokens, allowance_requests=excluded.allowance_requests, "
    "used_requests=excluded.used_requests, reserve_fraction=excluded.reserve_fraction, "
    "updated_at=excluded.updated_at"
)
_COOLDOWN_SELECT_SQL = (
    "SELECT provider,cooldown_until,reason,reset_at,updated_at FROM provider_cooldowns"
)
_SCHEMA_DDL = (
    """CREATE TABLE IF NOT EXISTS quota_windows (
        provider TEXT NOT NULL,
        name TEXT NOT NULL,
        reset_at REAL NOT NULL,
        allowance_tokens INTEGER NOT NULL,
        used_tokens INTEGER NOT NULL,
        allowance_requests INTEGER NOT NULL,
        used_requests INTEGER NOT NULL,
        reserve_fraction REAL NOT NULL,
        updated_at REAL NOT NULL,
        PRIMARY KEY(provider, name)
    )""",
    """CREATE TABLE IF NOT EXISTS quota_reservations (
        reservation_id TEXT PRIMARY KEY,
        provider TEXT NOT NULL,
        estimated_tokens INTEGER NOT NULL,
        requests INTEGER NOT NULL,
        reconciled INTEGER NOT NULL DEFAULT 0,
        created_at REAL NOT NULL
    )""",
    """CREATE TABLE IF NOT EXISTS quota_reservation_windows (
        reservation_id TEXT NOT NULL,
        provider TEXT NOT NULL,
        name TEXT NOT NULL,
        reset_at REAL NOT NULL,
        PRIMARY KEY(reservation_id, provider, name)
    )""",
    """CREATE TABLE IF NOT EXISTS provider_cooldowns (
        provider TEXT PRIMARY KEY,
        cooldown_until REAL NOT NULL,
        reason TEXT NOT NULL,
        reset_at REAL,
        updated_at REAL NOT NULL
    )""",
)

# SQLite's built-in busy timeout is kept short so ``QuotaLedger`` retries the
# entire ``BEGIN IMMEDIATE`` transaction rather than sleeping inside one
# statement after earlier window reads have already gone stale.
_SQLITE_CONNECT_TIMEOUT_S = 0.1
_BUSY_RETRY_S = 2.0
_BUSY_RETRY_INITIAL_SLEEP_S = 0.01
_BUSY_RETRY_MAX_SLEEP_S = 0.25

_CACHE_CAPABILITY_FIELDS = frozenset(
    {
        "minimum_cacheable_tokens",
        "min_cacheable_tokens",
        "min_cacheable_block_tokens",
        "cache_ttl_s",
        "ttl_s",
        "ttl_seconds",
        "cache_ttl_seconds",
        "cache_granularity_tokens",
        "granularity",
        "granularity_tokens",
        "cache_block_granularity_tokens",
        "cache_read_price",
        "cache_read_price_per_1m",
        "cache_write_price",
        "cache_write_price_per_1m",
    }
)


def _coalesce_alias(
    field_name: str,
    canonical: int | float,
    default: int | float,
    aliases: Sequence[int | float | None],
) -> int | float:
    selected = canonical
    for alias in aliases:
        if alias is None:
            continue
        if (selected != default and selected != alias) or any(
            other is not None and other != alias for other in aliases
        ):
            raise ValueError(f"{field_name} aliases disagree")
        selected = alias
    return selected


@dataclass(frozen=True, slots=True, init=False)
class CacheCapability:
    """Normalized provider prefix-cache capability and tariff metadata.

    Prices are USD per million cache tokens. Accepts both architecture names
    (``minimum_cacheable_tokens``/``cache_ttl_s``) and shorter provider-file
    aliases while storing canonical fields and rejecting conflicting aliases.
    """

    minimum_cacheable_tokens: int
    cache_ttl_s: float
    cache_granularity_tokens: int
    cache_read_price: float
    cache_write_price: float

    def __init__(
        self,
        minimum_cacheable_tokens: int = 0,
        cache_ttl_s: float = 0.0,
        cache_granularity_tokens: int = 1,
        cache_read_price: float = 0.0,
        cache_write_price: float = 0.0,
        *,
        min_cacheable_tokens: int | None = None,
        min_cacheable_block_tokens: int | None = None,
        ttl_s: float | None = None,
        ttl_seconds: float | None = None,
        cache_ttl_seconds: float | None = None,
        granularity: int | None = None,
        granularity_tokens: int | None = None,
        cache_block_granularity_tokens: int | None = None,
        cache_read_price_per_1m: float | None = None,
        cache_write_price_per_1m: float | None = None,
    ) -> None:
        minimum = _coalesce_alias(
            "minimum_cacheable_tokens",
            minimum_cacheable_tokens,
            0,
            (min_cacheable_tokens, min_cacheable_block_tokens),
        )
        ttl = _coalesce_alias(
            "cache_ttl_s", cache_ttl_s, 0.0, (ttl_s, ttl_seconds, cache_ttl_seconds)
        )
        block = _coalesce_alias(
            "cache_granularity_tokens",
            cache_granularity_tokens,
            1,
            (granularity, granularity_tokens, cache_block_granularity_tokens),
        )
        read_price = _coalesce_alias(
            "cache_read_price", cache_read_price, 0.0, (cache_read_price_per_1m,)
        )
        write_price = _coalesce_alias(
            "cache_write_price", cache_write_price, 0.0, (cache_write_price_per_1m,)
        )
        if isinstance(minimum, bool) or not isinstance(minimum, int) or minimum < 0:
            raise ValueError("minimum_cacheable_tokens must be a non-negative integer")
        if isinstance(block, bool) or not isinstance(block, int) or block <= 0:
            raise ValueError("cache_granularity_tokens must be a positive integer")
        for field_name, value in (
            ("cache_ttl_s", ttl),
            ("cache_read_price", read_price),
            ("cache_write_price", write_price),
        ):
            if isinstance(value, bool) or not isinstance(value, int | float):
                raise ValueError(f"{field_name} must be a number")
            if not math.isfinite(float(value)) or float(value) < 0:
                raise ValueError(f"{field_name} must be finite and non-negative")
        object.__setattr__(self, "minimum_cacheable_tokens", minimum)
        object.__setattr__(self, "cache_ttl_s", float(ttl))
        object.__setattr__(self, "cache_granularity_tokens", block)
        object.__setattr__(self, "cache_read_price", float(read_price))
        object.__setattr__(self, "cache_write_price", float(write_price))

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> CacheCapability:
        unknown = sorted(set(value) - _CACHE_CAPABILITY_FIELDS)
        if unknown:
            raise ValueError(f"unknown cache-capability field(s): {unknown}")
        return cls(**dict(value))

    def cacheable_tokens(self, tokens: int) -> int:
        if isinstance(tokens, bool) or not isinstance(tokens, int) or tokens < 0:
            raise ValueError("cache token count must be a non-negative integer")
        if tokens == 0:
            return 0
        return math.ceil(tokens / self.cache_granularity_tokens) * self.cache_granularity_tokens

    def cost(self, tokens: int, *, write: bool = False) -> float:
        price = self.cache_write_price if write else self.cache_read_price
        return self.cacheable_tokens(tokens) / 1_000_000 * price


class BillingMode(StrEnum):
    """How a configured provider consumes scarce capacity."""

    SUBSCRIPTION = "subscription"
    METERED = "metered"
    FREE = "free"
    LOCAL = "local"


_QUOTA_WINDOW_FIELDS = frozenset(
    {"name", "duration_s", "token_allowance", "request_allowance", "reserve_fraction"}
)


@dataclass(frozen=True, slots=True)
class QuotaWindowSpec:
    """One independently enforced token and/or request allowance."""

    name: str
    duration_s: float
    token_allowance: int = 0
    request_allowance: int = 0
    reserve_fraction: float = 0.0

    def __post_init__(self) -> None:
        if not self.name:
            raise ValueError("quota window name must be non-empty")
        if (
            isinstance(self.duration_s, bool)
            or not isinstance(self.duration_s, int | float)
            or not math.isfinite(self.duration_s)
            or self.duration_s <= 0
        ):
            raise ValueError("quota window duration_s must be positive and finite")
        _require_nonneg_int64(self.token_allowance, "token_allowance")
        _require_nonneg_int64(self.request_allowance, "request_allowance")
        if (
            isinstance(self.reserve_fraction, bool)
            or not isinstance(self.reserve_fraction, int | float)
            or not math.isfinite(self.reserve_fraction)
            or not 0 <= self.reserve_fraction < 1
        ):
            raise ValueError("quota reserve_fraction must be in [0, 1)")
        if self.token_allowance == 0 and self.request_allowance == 0:
            raise ValueError("a quota window must constrain tokens or requests")

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> QuotaWindowSpec:
        unknown = sorted(set(value) - _QUOTA_WINDOW_FIELDS)
        if unknown:
            raise ValueError(f"unknown quota-window field(s): {unknown}")
        name = value.get("name")
        duration = value.get("duration_s")
        tokens = value.get("token_allowance", 0)
        requests = value.get("request_allowance", 0)
        reserve = value.get("reserve_fraction", 0.0)
        if not isinstance(name, str):
            raise ValueError("quota window name must be a string")
        if isinstance(duration, bool) or not isinstance(duration, int | float):
            raise ValueError("quota window duration_s must be a number")
        if isinstance(tokens, bool) or not isinstance(tokens, int):
            raise ValueError("quota window token_allowance must be an integer")
        if isinstance(requests, bool) or not isinstance(requests, int):
            raise ValueError("quota window request_allowance must be an integer")
        if isinstance(reserve, bool) or not isinstance(reserve, int | float):
            raise ValueError("quota window reserve_fraction must be a number")
        return cls(name, float(duration), tokens, requests, float(reserve))


@dataclass(frozen=True, slots=True)
class ProviderLease:
    """Strict provider/model ownership for one recursive semantic trunk."""

    provider: str
    model: str
    root_task_id: str
    cache_identity: str = ""

    def __post_init__(self) -> None:
        if not self.provider or not self.model or not self.root_task_id:
            raise ValueError("provider lease fields must be non-empty")


@dataclass(frozen=True, slots=True)
class QuotaWindowSnapshot:
    provider: str
    name: str
    reset_at: float
    allowance_tokens: int
    used_tokens: int
    allowance_requests: int
    used_requests: int
    reserve_fraction: float

    @property
    def remaining_tokens(self) -> int | None:
        if self.allowance_tokens <= 0:
            return None
        return max(0, self.allowance_tokens - self.used_tokens)

    @property
    def remaining_requests(self) -> int | None:
        return (
            None
            if self.allowance_requests <= 0
            else max(0, self.allowance_requests - self.used_requests)
        )


@dataclass(frozen=True, slots=True)
class QuotaReservation:
    reservation_id: str
    provider: str
    estimated_tokens: int
    requests: int


@dataclass(frozen=True, slots=True)
class ProviderCooldown:
    """Shared cross-process provider cooldown/quota-reset record."""

    provider: str
    cooldown_until: float
    reason: str
    reset_at: float | None
    updated_at: float


class QuotaLedgerError(RuntimeError):
    """The durable quota ledger could not complete an operation."""


class QuotaLedgerBusyError(QuotaLedgerError):
    """The quota database stayed locked after bounded transaction retries."""


class QuotaLedgerDiskFullError(QuotaLedgerError):
    """The quota database could not persist state because storage is full."""


def _state_path() -> Path:
    configured = os.environ.get("CAMBIUM_QUOTA_DB")
    if configured:
        return Path(configured).expanduser().resolve()
    state_home = os.environ.get("XDG_STATE_HOME")
    root = Path(state_home).expanduser() if state_home else Path.home() / ".local" / "state"
    return root / "cambium" / "provider-quota.db"


def _snapshot_query(provider: str | None) -> tuple[str, tuple[Any, ...]]:
    if provider is None:
        return f"{_QUOTA_SNAPSHOT_SQL} ORDER BY provider,name", ()
    return f"{_QUOTA_SNAPSHOT_SQL} WHERE provider=? ORDER BY provider,name", (provider,)


def _row_to_cooldown(row: tuple[Any, ...]) -> ProviderCooldown:
    return ProviderCooldown(
        provider=str(row[0]),
        cooldown_until=float(row[1]),
        reason=str(row[2]),
        reset_at=None if row[3] is None else float(row[3]),
        updated_at=float(row[4]),
    )


def _finite_timestamp(now: float | None, label: str) -> float:
    if now is not None and (isinstance(now, bool) or not isinstance(now, int | float)):
        raise ValueError(f"{label} must be finite")
    timestamp = time.time() if now is None else float(now)
    if not math.isfinite(timestamp):
        raise ValueError(f"{label} must be finite")
    return timestamp


def _require_nonneg_int64(value: Any, label: str) -> int:
    if type(value) is not int or value < 0 or value > _MAX_SQLITE_INT:
        raise ValueError(f"{label} must be an integer in [0, 2**63)")
    return value


def usable_allowance(allowance: int, reserve_fraction: float) -> int:
    """Return usable allowance after reserve_fraction using exact Decimal arithmetic."""
    if allowance <= 0:
        return 0
    if not math.isfinite(reserve_fraction) or reserve_fraction >= 1.0:
        return 0
    if reserve_fraction <= 0.0:
        return allowance
    usable = (Decimal(allowance) * (Decimal(1) - Decimal(str(reserve_fraction)))).to_integral_value(
        rounding=ROUND_FLOOR
    )
    return max(0, int(usable))


class QuotaLedger:
    """Cross-process quota reservations with transactional reconciliation.

    All mutations execute inside ``BEGIN IMMEDIATE`` transactions with WAL +
    ``synchronous=FULL`` so multi-window reservations, reconciliations, and
    external quota observations remain linearizable across worker processes.
    """

    def __init__(self, path: str | Path | None = None) -> None:
        self.path = _state_path() if path is None else Path(path)
        parent = self.path.parent
        created_parent = not parent.exists()
        parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        if created_parent:
            try:
                os.chmod(parent, 0o700)
            except OSError:
                pass
        self._initialize()

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(
            self.path, timeout=_SQLITE_CONNECT_TIMEOUT_S, isolation_level=None
        )
        connection.execute("PRAGMA busy_timeout=0")
        connection.execute("PRAGMA synchronous=FULL")
        return connection

    @staticmethod
    def _is_busy(exc: BaseException) -> bool:
        code = getattr(exc, "sqlite_errorcode", None)
        if isinstance(code, int) and code & 0xFF == getattr(sqlite3, "SQLITE_BUSY", 5):
            return True
        if not isinstance(exc, sqlite3.Error):
            return False
        message = str(exc).lower()
        return "database is locked" in message or "database table is locked" in message

    @staticmethod
    def _is_disk_full(exc: BaseException) -> bool:
        code = getattr(exc, "sqlite_errorcode", None)
        if isinstance(code, int) and code & 0xFF == getattr(sqlite3, "SQLITE_FULL", 13):
            return True
        message = str(exc).lower()
        return any(
            token in message
            for token in ("database or disk is full", "database is full", "no space left on device")
        )

    @classmethod
    def _storage_failure(cls, operation: str, exc: BaseException) -> QuotaLedgerError:
        if cls._is_disk_full(exc):
            return QuotaLedgerDiskFullError(
                f"quota ledger {operation} failed: database or disk is full"
            )
        return QuotaLedgerError(f"quota ledger {operation} failed: {exc}")

    def _run_with_retry[ResultT](
        self,
        operation: str,
        action: Callable[[sqlite3.Connection], ResultT],
        *,
        deadline: float | None = None,
        cancel_event: threading.Event | None = None,
    ) -> ResultT:
        """Run one SQLite action with bounded, whole-operation busy retries.

        ``deadline`` is a monotonic caller deadline that can shorten (never
        extend) the busy-retry window. ``cancel_event`` wakes backoff waits
        between attempts without tearing an in-flight transaction.
        """
        retry_deadline = time.monotonic() + _BUSY_RETRY_S
        if deadline is not None:
            if (
                isinstance(deadline, bool)
                or not isinstance(deadline, int | float)
                or not math.isfinite(float(deadline))
            ):
                raise ValueError("quota retry deadline must be finite")
            retry_deadline = min(retry_deadline, float(deadline))
            if retry_deadline <= time.monotonic():
                raise QuotaLedgerBusyError(
                    f"quota ledger {operation} remained busy before its deadline"
                )
        delay = _BUSY_RETRY_INITIAL_SLEEP_S
        while True:
            if cancel_event is not None and cancel_event.is_set():
                raise InterruptedError(f"quota ledger {operation} cancelled")
            connection: sqlite3.Connection | None = None
            try:
                connection = self._connect()
                return action(connection)
            except (sqlite3.Error, OSError) as exc:
                if not self._is_busy(exc):
                    raise self._storage_failure(operation, exc) from exc
                remaining = retry_deadline - time.monotonic()
                if remaining <= 0:
                    raise QuotaLedgerBusyError(
                        f"quota ledger {operation} remained busy until its deadline"
                    ) from exc
                sleep_for = min(random.uniform(delay * 0.25, delay), remaining)
                if cancel_event is not None:
                    if cancel_event.wait(sleep_for):
                        raise InterruptedError(f"quota ledger {operation} cancelled") from exc
                else:
                    time.sleep(sleep_for)
                delay = min(delay * 2, _BUSY_RETRY_MAX_SLEEP_S)
            finally:
                if connection is not None:
                    connection.close()

    def _run_transaction[ResultT](
        self,
        operation: str,
        action: Callable[[sqlite3.Connection], ResultT],
        *,
        deadline: float | None = None,
        cancel_event: threading.Event | None = None,
    ) -> ResultT:
        def transactional(connection: sqlite3.Connection) -> ResultT:
            connection.execute("BEGIN IMMEDIATE")
            try:
                result = action(connection)
                connection.commit()
                return result
            except BaseException:
                if connection.in_transaction:
                    connection.rollback()
                raise

        return self._run_with_retry(
            operation, transactional, deadline=deadline, cancel_event=cancel_event
        )

    def _initialize(self) -> None:
        def initialize(connection: sqlite3.Connection) -> None:
            journal_mode = connection.execute("PRAGMA journal_mode=WAL").fetchone()[0]
            if str(journal_mode).lower() != "wal":
                raise QuotaLedgerError(f"SQLite did not enable WAL mode: {journal_mode!r}")
            connection.execute("BEGIN IMMEDIATE")
            try:
                for statement in _SCHEMA_DDL:
                    connection.execute(statement)
                now = time.time()
                self._prune_reservations(connection, now - _RESERVATION_RETENTION_S, now)
                connection.commit()
            except BaseException:
                if connection.in_transaction:
                    connection.rollback()
                raise

        self._run_with_retry("initialization", initialize)
        try:
            os.chmod(self.path, 0o600)
        except OSError:
            pass

    @staticmethod
    def _window_reset(now: float, duration_s: float) -> float:
        return (math.floor(now / duration_s) + 1) * duration_s

    @staticmethod
    def _prune_reservations(connection: sqlite3.Connection, before: float, now: float) -> None:
        connection.execute(
            "DELETE FROM quota_reservation_windows WHERE reset_at <= ? OR reservation_id IN ("
            "SELECT reservation_id FROM quota_reservations WHERE reconciled=1 AND created_at < ?)",
            (now, before),
        )
        connection.execute(
            "DELETE FROM quota_reservations WHERE (reconciled=1 AND created_at < ?) "
            "OR (reconciled=0 AND NOT EXISTS ("
            "SELECT 1 FROM quota_reservation_windows AS w "
            "WHERE w.reservation_id=quota_reservations.reservation_id))",
            (before,),
        )

    def reserve(
        self,
        provider: str,
        windows: Sequence[QuotaWindowSpec],
        estimated_tokens: int,
        *,
        requests: int = 1,
        now: float | None = None,
        deadline: float | None = None,
        cancel_event: threading.Event | None = None,
    ) -> QuotaReservation | None:
        """Atomically reserve every configured window or reserve none of them."""
        if not provider:
            raise ValueError("provider must be non-empty")
        _require_nonneg_int64(estimated_tokens, "estimated_tokens")
        _require_nonneg_int64(requests, "requests")
        if not windows:
            return None
        timestamp = _finite_timestamp(now, "quota reservation time")
        reservation_id = uuid.uuid4().hex

        def reserve_transaction(connection: sqlite3.Connection) -> QuotaReservation | None:
            self._prune_reservations(connection, timestamp - _RESERVATION_RETENTION_S, timestamp)
            normalized: list[tuple[QuotaWindowSpec, float, int, int]] = []
            for spec in windows:
                row = connection.execute(
                    "SELECT reset_at, used_tokens, used_requests FROM quota_windows "
                    "WHERE provider=? AND name=?",
                    (provider, spec.name),
                ).fetchone()
                if row is None or float(row[0]) <= timestamp:
                    reset_at = self._window_reset(timestamp, spec.duration_s)
                    used_tokens, used_requests = 0, 0
                else:
                    reset_at, used_tokens, used_requests = float(row[0]), int(row[1]), int(row[2])
                token_cap = usable_allowance(spec.token_allowance, spec.reserve_fraction)
                request_cap = usable_allowance(spec.request_allowance, spec.reserve_fraction)
                if (spec.token_allowance and used_tokens + estimated_tokens > token_cap) or (
                    spec.request_allowance and used_requests + requests > request_cap
                ):
                    connection.rollback()
                    return None
                normalized.append((spec, reset_at, used_tokens, used_requests))

            for spec, reset_at, used_tokens, used_requests in normalized:
                connection.execute(
                    _UPSERT_QUOTA_WINDOW_SQL,
                    (
                        provider,
                        spec.name,
                        reset_at,
                        spec.token_allowance,
                        used_tokens + estimated_tokens,
                        spec.request_allowance,
                        used_requests + requests,
                        spec.reserve_fraction,
                        timestamp,
                    ),
                )
            connection.execute(
                "INSERT INTO quota_reservations(reservation_id,provider,estimated_tokens,"
                "requests,created_at) VALUES(?,?,?,?,?)",
                (reservation_id, provider, estimated_tokens, requests, timestamp),
            )
            connection.executemany(
                "INSERT INTO quota_reservation_windows(reservation_id,provider,name,reset_at) "
                "VALUES(?,?,?,?)",
                [
                    (reservation_id, provider, spec.name, reset_at)
                    for spec, reset_at, _, _ in normalized
                ],
            )
            return QuotaReservation(reservation_id, provider, estimated_tokens, requests)

        return self._run_transaction(
            "reserve", reserve_transaction, deadline=deadline, cancel_event=cancel_event
        )

    def reconcile(
        self,
        reservation: QuotaReservation,
        windows: Sequence[QuotaWindowSpec],
        actual_tokens: int,
        *,
        actual_requests: int | None = None,
        now: float | None = None,
    ) -> None:
        """Replace reserved usage exactly once; retain requests unless specified."""
        _require_nonneg_int64(actual_tokens, "actual_tokens")
        if actual_requests is not None:
            _require_nonneg_int64(actual_requests, "actual_requests")
        timestamp = _finite_timestamp(now, "quota reconciliation time")

        def reconcile_transaction(connection: sqlite3.Connection) -> None:
            row = connection.execute(
                "SELECT estimated_tokens,reconciled,requests FROM quota_reservations "
                "WHERE reservation_id=? AND provider=?",
                (reservation.reservation_id, reservation.provider),
            ).fetchone()
            if row is None or int(row[1]) != 0:
                return
            delta = actual_tokens - int(row[0])
            request_delta = 0 if actual_requests is None else actual_requests - int(row[2])
            if delta or request_delta:
                for spec in windows:
                    win_row = connection.execute(
                        "SELECT reset_at FROM quota_reservation_windows "
                        "WHERE reservation_id=? AND provider=? AND name=?",
                        (reservation.reservation_id, reservation.provider, spec.name),
                    ).fetchone()
                    if win_row is None:
                        continue
                    reset_at = float(win_row[0])
                    connection.execute(
                        "UPDATE quota_windows SET used_tokens=MAX(0,used_tokens+?),"
                        "used_requests=MAX(0,used_requests+?),updated_at=? "
                        "WHERE provider=? AND name=? AND reset_at=? AND reset_at>?",
                        (
                            delta,
                            request_delta,
                            timestamp,
                            reservation.provider,
                            spec.name,
                            reset_at,
                            timestamp,
                        ),
                    )
            connection.execute(
                "UPDATE quota_reservations SET reconciled=1 WHERE reservation_id=?",
                (reservation.reservation_id,),
            )
            self._prune_reservations(connection, timestamp - _RESERVATION_RETENTION_S, timestamp)

        self._run_transaction("reconcile", reconcile_transaction)

    def observe(
        self,
        provider: str,
        name: str,
        *,
        reset_at: float,
        allowance_tokens: int = 0,
        remaining_tokens: int | None = None,
        allowance_requests: int = 0,
        remaining_requests: int | None = None,
        reserve_fraction: float = 0.0,
        now: float | None = None,
    ) -> None:
        """Replace a window with trusted provider/header/dashboard evidence."""
        timestamp = _finite_timestamp(now, "quota observation time")
        if not provider or not name:
            raise ValueError("provider and quota window name must be non-empty")
        for label, value in (("reset_at", reset_at), ("reserve_fraction", reserve_fraction)):
            if isinstance(value, bool) or not isinstance(value, int | float):
                raise ValueError(f"quota observation {label} must be finite")
        if not all(
            math.isfinite(float(value)) for value in (timestamp, reset_at, reserve_fraction)
        ):
            raise ValueError("quota observation values must be finite")
        _require_nonneg_int64(allowance_tokens, "allowance_tokens")
        _require_nonneg_int64(allowance_requests, "allowance_requests")
        if remaining_tokens is not None:
            _require_nonneg_int64(remaining_tokens, "remaining_tokens")
        if remaining_requests is not None:
            _require_nonneg_int64(remaining_requests, "remaining_requests")
        if not 0 <= reserve_fraction < 1:
            raise ValueError("reserve_fraction must be in [0, 1)")
        if reset_at <= timestamp:
            return
        observed_tokens = (
            0 if remaining_tokens is None else max(0, allowance_tokens - remaining_tokens)
        )
        observed_requests = (
            0 if remaining_requests is None else max(0, allowance_requests - remaining_requests)
        )

        def observe_transaction(connection: sqlite3.Connection) -> None:
            self._prune_reservations(connection, timestamp - _RESERVATION_RETENTION_S, timestamp)
            pending = connection.execute(
                "SELECT COALESCE(SUM(reservation.estimated_tokens),0), "
                "COALESCE(SUM(reservation.requests),0) "
                "FROM quota_reservations AS reservation "
                "JOIN quota_reservation_windows AS reservation_window ON "
                "reservation_window.reservation_id=reservation.reservation_id AND "
                "reservation_window.provider=reservation.provider "
                "WHERE reservation.provider=? AND reservation_window.name=? "
                "AND reservation_window.reset_at>? AND reservation.reconciled=0",
                (provider, name, timestamp),
            ).fetchone()
            connection.execute(
                "UPDATE quota_reservation_windows SET reset_at=? "
                "WHERE provider=? AND name=? AND reset_at>? AND reservation_id IN ("
                "SELECT reservation_id FROM quota_reservations "
                "WHERE provider=? AND reconciled=0)",
                (reset_at, provider, name, timestamp, provider),
            )
            connection.execute(
                _UPSERT_QUOTA_WINDOW_SQL,
                (
                    provider,
                    name,
                    reset_at,
                    allowance_tokens,
                    observed_tokens + int(pending[0]),
                    allowance_requests,
                    observed_requests + int(pending[1]),
                    reserve_fraction,
                    timestamp,
                ),
            )

        self._run_transaction("observe", observe_transaction)

    def snapshots(
        self, provider: str | None = None, *, deadline: float | None = None
    ) -> tuple[QuotaWindowSnapshot, ...]:
        sql, params = _snapshot_query(provider)
        rows = self._run_with_retry(
            "snapshot",
            lambda connection: connection.execute(sql, params).fetchall(),
            deadline=deadline,
        )
        return tuple(QuotaWindowSnapshot(*row) for row in rows)

    def record_cooldown(
        self,
        provider: str,
        *,
        cooldown_until: float,
        reason: str,
        reset_at: float | None = None,
        now: float | None = None,
        deadline: float | None = None,
    ) -> None:
        """Persist a cross-process cooldown/quota window without shortening a longer one."""
        if not provider:
            raise ValueError("provider must be non-empty")
        if not reason:
            raise ValueError("cooldown reason must be non-empty")
        timestamp = time.time() if now is None else float(now)
        until = float(cooldown_until)
        parsed_reset = None if reset_at is None else float(reset_at)
        if not math.isfinite(timestamp) or not math.isfinite(until):
            raise ValueError("cooldown timestamps must be finite")
        if parsed_reset is not None and not math.isfinite(parsed_reset):
            raise ValueError("cooldown reset_at must be finite")
        if until <= timestamp:
            return

        def upsert(connection: sqlite3.Connection) -> None:
            connection.execute(
                "INSERT INTO provider_cooldowns"
                "(provider,cooldown_until,reason,reset_at,updated_at) "
                "VALUES(?,?,?,?,?) ON CONFLICT(provider) DO UPDATE SET "
                "cooldown_until=MAX(provider_cooldowns.cooldown_until,excluded.cooldown_until), "
                "reason=CASE WHEN excluded.cooldown_until>=provider_cooldowns.cooldown_until "
                "THEN excluded.reason ELSE provider_cooldowns.reason END, "
                "reset_at=CASE "
                "WHEN provider_cooldowns.cooldown_until<=excluded.updated_at "
                "OR (provider_cooldowns.reset_at IS NOT NULL AND "
                "provider_cooldowns.reset_at<=excluded.updated_at) "
                "THEN excluded.reset_at "
                "WHEN excluded.reset_at IS NOT NULL AND ("
                "provider_cooldowns.reset_at IS NULL OR "
                "excluded.reset_at>=provider_cooldowns.reset_at) "
                "THEN excluded.reset_at ELSE provider_cooldowns.reset_at END, "
                "updated_at=MAX(provider_cooldowns.updated_at,excluded.updated_at)",
                (provider, until, reason, parsed_reset, timestamp),
            )

        self._run_transaction("record_cooldown", upsert, deadline=deadline)

    def clear_cooldown(
        self,
        provider: str,
        *,
        as_of: float | None = None,
        deadline: float | None = None,
    ) -> None:
        """Remove a provider's shared cooldown if it predates *as_of* (or unconditionally)."""
        if not provider:
            raise ValueError("provider must be non-empty")
        cutoff = None if as_of is None else float(as_of)
        if cutoff is not None and not math.isfinite(cutoff):
            raise ValueError("clear_cooldown as_of must be finite")

        def delete(connection: sqlite3.Connection) -> None:
            if cutoff is None:
                connection.execute("DELETE FROM provider_cooldowns WHERE provider=?", (provider,))
            else:
                connection.execute(
                    "DELETE FROM provider_cooldowns WHERE provider=? AND updated_at<=?",
                    (provider, cutoff),
                )

        self._run_transaction("clear_cooldown", delete, deadline=deadline)

    def active_cooldown(
        self,
        provider: str,
        *,
        now: float | None = None,
        deadline: float | None = None,
    ) -> ProviderCooldown | None:
        """Return the active cross-process cooldown for *provider*, if unexpired."""
        if not provider:
            raise ValueError("provider must be non-empty")
        timestamp = _finite_timestamp(now, "active_cooldown time")
        row = self._run_with_retry(
            "active_cooldown",
            lambda conn: conn.execute(
                f"{_COOLDOWN_SELECT_SQL} WHERE provider=? AND cooldown_until>?",
                (provider, timestamp),
            ).fetchone(),
            deadline=deadline,
        )
        return None if row is None else _row_to_cooldown(row)

    def active_cooldowns(
        self,
        *,
        now: float | None = None,
        deadline: float | None = None,
    ) -> dict[str, ProviderCooldown]:
        """Return all unexpired cross-process provider cooldowns."""
        timestamp = _finite_timestamp(now, "active_cooldowns time")
        rows = self._run_with_retry(
            "active_cooldowns",
            lambda conn: conn.execute(
                f"{_COOLDOWN_SELECT_SQL} WHERE cooldown_until>?", (timestamp,)
            ).fetchall(),
            deadline=deadline,
        )
        return {str(row[0]): _row_to_cooldown(row) for row in rows}


def read_quota_snapshots(
    path: str | Path | None = None, provider: str | None = None
) -> tuple[QuotaWindowSnapshot, ...]:
    """Read operator quota state without creating a ledger or changing its mode."""
    target = _state_path() if path is None else Path(path).expanduser().resolve()
    if not target.is_file():
        return ()
    sql, params = _snapshot_query(provider)
    try:
        with closing(
            sqlite3.connect(f"{target.as_uri()}?mode=ro", uri=True, timeout=0.1)
        ) as connection:
            rows = connection.execute(sql, params).fetchall()
    except sqlite3.Error as exc:
        raise QuotaLedgerError(f"quota ledger read failed: {exc}") from exc
    return tuple(QuotaWindowSnapshot(*row) for row in rows)


def quota_snapshot_json(snapshot: QuotaWindowSnapshot) -> dict[str, Any]:
    """Stable JSON projection for CLI and durable observability records."""
    value = asdict(snapshot)
    value["remaining_tokens"] = snapshot.remaining_tokens
    value["remaining_requests"] = snapshot.remaining_requests
    return value


__all__ = [
    "BillingMode",
    "CacheCapability",
    "ProviderCooldown",
    "ProviderLease",
    "QuotaLedger",
    "QuotaLedgerBusyError",
    "QuotaLedgerDiskFullError",
    "QuotaLedgerError",
    "QuotaReservation",
    "QuotaWindowSnapshot",
    "QuotaWindowSpec",
    "quota_snapshot_json",
    "read_quota_snapshots",
    "usable_allowance",
]
