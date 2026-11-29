"""Durable event replay, interactive cursor paging, and status projection.

Strictly lower-layer module over :mod:`cambium.store` with zero upward imports.
"""

from __future__ import annotations

import math
import re
import sqlite3
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .store import StoreError, iter_event_pages, max_event_seq_file, read_events_file

_INTERACTIVE_READ_BUSY_TIMEOUT_MS = 200
_INTERACTIVE_READ_PAGE_SIZE = 4096
_INTERACTIVE_ROOT_TASK_ID = "interactive-main"
_STATUS_HISTORICAL_MARKER = "_status_historical"
_STATUS_SESSION_BOUNDARY_KINDS = frozenset(
    {"session_started", "session_resumed", "session_ended", "session_cancelled", "shutdown"}
)

_EventRecord = tuple[int, int, float | None, int, dict[str, Any]]


@dataclass(frozen=True, slots=True)
class EventCursor:
    """Monotonic interactive replay state.

    ``watermark`` is the number of events delivered through this cursor;
    ``positions`` stores each source store's last delivered local ``seq``.
    Sorting is only applied to newly read rows, so a late event with a lower
    turn/payload sort key is delivered after the existing watermark instead of
    being hidden behind it.  The legacy integer ``read_events`` API remains
    available; monitors use this explicit cursor because one integer cannot
    represent independent per-store positions.
    """

    watermark: int = 0
    positions: tuple[tuple[str, int], ...] = ()

    def position(self, store_key: str) -> int:
        for key, sequence in self.positions:
            if key == store_key:
                return sequence
        return 0


def _interactive_turn_event_stores(session_dir: Path) -> list[tuple[int, Path]]:
    """Return durable event stores for an interactive root, oldest first."""
    stores: list[tuple[int, Path]] = []
    try:
        children = tuple(session_dir.iterdir())
    except OSError:
        return stores
    for child in children:
        match = re.fullmatch(r"turn-(\d+)", child.name)
        if match is None or child.is_symlink() or not child.is_dir():
            continue
        number = int(match.group(1))
        if child.name != f"turn-{number:04d}":
            continue
        event_db = child / ".cambium" / "events.db"
        if not event_db.is_symlink() and event_db.is_file():
            stores.append((number, event_db))
    stores.sort(key=lambda item: item[0])
    return stores


def _interactive_event_timestamp(event: Mapping[str, Any]) -> float | None:
    value = event.get("ts")
    if isinstance(value, bool) or not isinstance(value, int | float | str):
        return None
    try:
        timestamp = float(value)
    except (OverflowError, ValueError):
        return None
    return timestamp if math.isfinite(timestamp) else None


def _interactive_event_turn(event: Mapping[str, Any], fallback_turn: int) -> int:
    payload = event.get("payload")
    event_turn = payload.get("turn") if isinstance(payload, Mapping) else None
    return event_turn if type(event_turn) is int and event_turn >= 0 else fallback_turn


def _cursor_positions(cursor: EventCursor) -> dict[str, int]:
    if type(cursor.watermark) is not int or cursor.watermark < 0:
        raise ValueError("event cursor watermark must be a non-negative integer")
    positions: dict[str, int] = {}
    for key, sequence in cursor.positions:
        if not isinstance(key, str) or not key:
            raise ValueError("event cursor store key must be a non-empty string")
        if type(sequence) is not int or sequence < 0:
            raise ValueError("event cursor position must be a non-negative integer")
        positions[key] = sequence
    return positions


def _cursor_position_limits(
    limits: Mapping[str, int] | Iterable[tuple[str, int]] | None,
) -> dict[str, int] | None:
    """Validate fixed per-store endpoints used by finite replay drains."""
    if limits is None:
        return None
    entries = limits.items() if isinstance(limits, Mapping) else limits
    validated: dict[str, int] = {}
    for key, sequence in entries:
        if not isinstance(key, str) or not key:
            raise ValueError("event cursor limit store key must be a non-empty string")
        if type(sequence) is not int or sequence < 0:
            raise ValueError("event cursor limit must be a non-negative integer")
        validated[key] = sequence
    return validated


def _interactive_store_key(turn: int) -> str:
    return f"turn:{turn}"


def _transient_event_store_lock(exc: StoreError) -> bool:
    cause = exc.__cause__
    return isinstance(cause, sqlite3.Error) and any(
        marker in str(cause).lower() for marker in ("locked", "busy")
    )


def _event_sort_key(item: _EventRecord) -> tuple[int, int, bool, float, int]:
    return (
        item[0],
        item[1],
        item[2] is None,
        item[2] if item[2] is not None else 0.0,
        item[3],
    )


def _read_page_or_empty(
    event_db: Path,
    *,
    after_seq: int,
    page_size: int,
    limit: int | None = None,
) -> tuple[list[dict[str, Any]], bool]:
    """Read one bounded page, returning ``(events, locked)``."""
    try:
        page = next(
            iter_event_pages(
                event_db,
                after_seq=after_seq,
                page_size=page_size,
                busy_timeout_ms=_INTERACTIVE_READ_BUSY_TIMEOUT_MS,
            ),
            [],
        )
    except StoreError as exc:
        if _transient_event_store_lock(exc):
            return [], True
        raise
    if limit is not None:
        page = [event for event in page if event["seq"] <= limit]
    return page, False


def _read_all_or_empty(event_db: Path, *, after_seq: int = 0) -> list[dict[str, Any]]:
    """Read all rows after ``after_seq``, returning an empty list on transient locks."""
    try:
        return read_events_file(
            event_db,
            after_seq=after_seq,
            busy_timeout_ms=_INTERACTIVE_READ_BUSY_TIMEOUT_MS,
        )
    except StoreError as exc:
        if _transient_event_store_lock(exc):
            return []
        raise


def _find_first_contributing_turn(
    turn_stores: Sequence[tuple[int, Path]],
    positions: Mapping[str, int],
    limits: Mapping[str, int] | None,
) -> tuple[int | None, list[dict[str, Any]]]:
    """Return the first turn store with rows beyond the current cursor."""
    for turn, event_db in turn_stores:
        store_key = _interactive_store_key(turn)
        if limits is not None and store_key not in limits:
            continue
        source_after = positions.get(store_key, 0)
        source_limit = limits.get(store_key) if limits is not None else None
        if source_limit is not None and source_after >= source_limit:
            continue
        candidate_page, _locked = _read_page_or_empty(
            event_db, after_seq=source_after, page_size=1, limit=source_limit
        )
        if candidate_page:
            return turn, candidate_page
    return None, []


def _collect_early_root_records(
    root_event_db: Path,
    *,
    first_turn: int,
    fallback_turn: int,
    root_after: int,
    limits: Mapping[str, int] | None,
    next_positions: dict[str, int],
    records: list[_EventRecord],
) -> int:
    """Drain legacy parent-store records whose logical turn precedes ``first_turn``."""
    root_limit = limits.get("root") if limits is not None else None
    if limits is not None and "root" not in limits:
        return root_after
    if root_limit is not None and root_after >= root_limit:
        return root_after
    root_probe, _locked = _read_page_or_empty(
        root_event_db,
        after_seq=root_after,
        page_size=_INTERACTIVE_READ_PAGE_SIZE,
        limit=root_limit,
    )
    early_root: list[dict[str, Any]] = []
    for event in root_probe:
        if _interactive_event_turn(event, fallback_turn) > first_turn:
            break
        early_root.append(event)
    if not early_root:
        return root_after
    new_root_after = early_root[-1]["seq"]
    next_positions["root"] = new_root_after
    records.extend(
        (
            _interactive_event_turn(event, fallback_turn),
            event["seq"],
            _interactive_event_timestamp(event),
            1,
            event,
        )
        for event in early_root
    )
    return new_root_after


def _drain_single_turn_store(
    turn: int,
    event_db: Path,
    *,
    source_after: int,
    source_limit: int | None,
    first_page: list[dict[str, Any]] | None,
    records: list[_EventRecord],
) -> int:
    """Append up to the remaining global page budget from one turn store."""
    while len(records) < _INTERACTIVE_READ_PAGE_SIZE:
        page_size = _INTERACTIVE_READ_PAGE_SIZE - len(records)
        if source_limit is not None and source_after >= source_limit:
            break
        prefetched = first_page is not None
        if prefetched:
            page = first_page
            first_page = None
        else:
            page, locked = _read_page_or_empty(
                event_db, after_seq=source_after, page_size=page_size, limit=source_limit
            )
            if locked:
                break
        if not page:
            break
        if prefetched and source_limit is not None:
            page = [event for event in page if event["seq"] <= source_limit]
        if page:
            source_after = max(event["seq"] for event in page)
            records.extend(
                (turn, event["seq"], _interactive_event_timestamp(event), 0, event)
                for event in page
            )
        if prefetched:
            continue
        if len(page) < page_size or (source_limit is not None and page[-1]["seq"] >= source_limit):
            break
    return source_after


def _collect_tail_root_records(
    root_event_db: Path,
    *,
    fallback_turn: int,
    root_after: int,
    limits: Mapping[str, int] | None,
    next_positions: dict[str, int],
    records: list[_EventRecord],
) -> None:
    """Drain remaining parent-store rows once turn-local rows have claimed budget."""
    if len(records) >= _INTERACTIVE_READ_PAGE_SIZE:
        return
    if limits is not None and "root" not in limits:
        return
    root_limit = limits.get("root") if limits is not None else None
    if root_limit is not None and root_after >= root_limit:
        return
    root_events, _locked = _read_page_or_empty(
        root_event_db,
        after_seq=root_after,
        page_size=_INTERACTIVE_READ_PAGE_SIZE - len(records),
        limit=root_limit,
    )
    if root_events:
        next_positions["root"] = max(event["seq"] for event in root_events)
    for event in root_events:
        logical_turn = _interactive_event_turn(event, fallback_turn)
        records.append(
            (logical_turn, event["seq"], _interactive_event_timestamp(event), 1, event)
        )


def _read_interactive_events_with_cursor(
    session_dir: Path,
    cursor: EventCursor,
    *,
    max_positions: Mapping[str, int] | Iterable[tuple[str, int]] | None = None,
) -> tuple[list[dict[str, Any]], EventCursor]:
    """Read one globally bounded, turn-ordered page beyond each store cursor.

    A full page from an earlier turn stops the scan before any later turn.  A
    short page proves that store has reached its durable tail, so the
    remaining capacity can be filled from subsequent stores.  ``max_positions``
    is an optional fixed endpoint captured before a finite monitor drain;
    rows appended after that endpoint are left for a later live poll.
    """
    positions = _cursor_positions(cursor)
    limits = _cursor_position_limits(max_positions)
    next_positions = dict(positions)
    turn_stores = _interactive_turn_event_stores(session_dir)
    records: list[_EventRecord] = []
    fallback_turn = turn_stores[-1][0] + 1 if turn_stores else 0

    prefetched_turn, prefetched_page = _find_first_contributing_turn(
        turn_stores, positions, limits
    )
    root_event_db = session_dir / ".cambium" / "events.db"
    root_after = positions.get("root", 0)
    if prefetched_turn is not None:
        root_after = _collect_early_root_records(
            root_event_db,
            first_turn=prefetched_turn,
            fallback_turn=fallback_turn,
            root_after=root_after,
            limits=limits,
            next_positions=next_positions,
            records=records,
        )

    for turn, event_db in turn_stores:
        store_key = _interactive_store_key(turn)
        if limits is not None and store_key not in limits:
            continue
        start_after = positions.get(store_key, 0)
        source_limit = limits.get(store_key) if limits is not None else None
        first_page = prefetched_page if turn == prefetched_turn else None
        if turn == prefetched_turn:
            prefetched_page = []
        end_after = _drain_single_turn_store(
            turn,
            event_db,
            source_after=start_after,
            source_limit=source_limit,
            first_page=first_page,
            records=records,
        )
        if end_after > start_after:
            next_positions[store_key] = end_after
        if len(records) >= _INTERACTIVE_READ_PAGE_SIZE:
            break

    _collect_tail_root_records(
        root_event_db,
        fallback_turn=fallback_turn,
        root_after=root_after,
        limits=limits,
        next_positions=next_positions,
        records=records,
    )

    records.sort(key=_event_sort_key)
    merged: list[dict[str, Any]] = []
    for offset, (_turn, _local_seq, _timestamp, _source, event) in enumerate(records, 1):
        normalized = dict(event)
        normalized["seq"] = cursor.watermark + offset
        merged.append(normalized)
    next_cursor = EventCursor(
        watermark=cursor.watermark + len(merged),
        positions=tuple(sorted(next_positions.items())),
    )
    return merged, next_cursor


def read_events_with_cursor(
    session_dir: Path | str,
    cursor: EventCursor | None = None,
    *,
    max_positions: Mapping[str, int] | Iterable[tuple[str, int]] | None = None,
) -> tuple[list[dict[str, Any]], EventCursor]:
    """Replay one bounded page with a per-store monotonic cursor.

    ``max_positions`` fences replay at fixed store endpoints.  It is intended
    for finite snapshots such as monitor ``--once``; ordinary live polling
    must leave it unset so late durable rows remain visible.
    """
    if cursor is None:
        cursor = EventCursor()
    if not isinstance(cursor, EventCursor):
        raise TypeError("cursor must be an EventCursor")
    return _read_interactive_events_with_cursor(
        Path(session_dir), cursor, max_positions=max_positions
    )


def _snapshot_store_endpoint(event_db: Path, floor: int) -> int:
    try:
        tail = max_event_seq_file(
            event_db,
            busy_timeout_ms=_INTERACTIVE_READ_BUSY_TIMEOUT_MS,
        )
        return max(floor, tail)
    except StoreError as exc:
        if not _transient_event_store_lock(exc):
            raise
        return floor


def snapshot_event_positions(
    session_dir: Path | str,
    cursor: EventCursor | None = None,
) -> tuple[tuple[str, int], ...]:
    """Capture sequence endpoints for a finite replay snapshot.

    The endpoints are sampled before draining.  A store that is temporarily
    locked is fenced at its current cursor, preserving the existing fail-soft
    lock handling instead of allowing a later append to make a one-shot drain
    unbounded.
    """
    if cursor is None:
        cursor = EventCursor()
    if not isinstance(cursor, EventCursor):
        raise TypeError("cursor must be an EventCursor")
    positions = _cursor_positions(cursor)
    session = Path(session_dir)

    endpoints: dict[str, int] = {}
    for turn, event_db in _interactive_turn_event_stores(session):
        key = _interactive_store_key(turn)
        endpoints[key] = _snapshot_store_endpoint(event_db, positions.get(key, 0))

    root_key = "root"
    root_event_db = session / ".cambium" / "events.db"
    endpoints[root_key] = _snapshot_store_endpoint(root_event_db, positions.get(root_key, 0))
    return tuple(sorted(endpoints.items()))


def _skip_turn_store_prefix(event_db: Path, remaining: int) -> tuple[int, int]:
    """Skip up to ``remaining`` rows in ``event_db``, returning ``(local_after, consumed)``."""
    local_after = 0
    consumed = 0
    for page in iter_event_pages(
        event_db,
        page_size=_INTERACTIVE_READ_PAGE_SIZE,
        busy_timeout_ms=_INTERACTIVE_READ_BUSY_TIMEOUT_MS,
    ):
        take = min(remaining - consumed, len(page))
        if take:
            consumed += take
            local_after = page[take - 1]["seq"]
        if consumed == remaining:
            break
    return local_after, consumed


def _read_interactive_with_root_events(
    turn_stores: Sequence[tuple[int, Path]], root_events: Sequence[dict[str, Any]]
) -> list[_EventRecord]:
    records: list[_EventRecord] = []
    for turn, event_db in turn_stores:
        for event in _read_all_or_empty(event_db):
            records.append((turn, event["seq"], _interactive_event_timestamp(event), 0, event))
    fallback_turn = turn_stores[-1][0] + 1
    for event in root_events:
        turn = _interactive_event_turn(event, fallback_turn)
        records.append((turn, event["seq"], _interactive_event_timestamp(event), 1, event))
    return records


def _read_interactive_turn_stores_after(
    turn_stores: Sequence[tuple[int, Path]], after_seq: int
) -> list[_EventRecord]:
    records: list[_EventRecord] = []
    remaining = max(after_seq, 0)
    for turn, event_db in turn_stores:
        try:
            local_after, consumed = (
                _skip_turn_store_prefix(event_db, remaining) if remaining else (0, 0)
            )
            events = read_events_file(
                event_db,
                after_seq=local_after,
                busy_timeout_ms=_INTERACTIVE_READ_BUSY_TIMEOUT_MS,
            )
        except StoreError as exc:
            if not _transient_event_store_lock(exc):
                raise
            continue
        remaining = max(remaining - consumed, 0)
        records.extend(
            (turn, event["seq"], _interactive_event_timestamp(event), 0, event)
            for event in events
        )
    return records


def _read_interactive_events(session_dir: Path, after_seq: int) -> list[dict[str, Any]]:
    """Replay the legacy integer-watermark view of interactive turn stores.

    New monitor polling uses :func:`read_events_with_cursor`.  For this
    compatibility API, turn stores without parent records translate the
    integer watermark from a global event ordinal to each store's local
    sequence.  Late inserts require the explicit cursor because an integer has
    no room for one local position per store.
    """
    turn_stores = _interactive_turn_event_stores(session_dir)
    if not turn_stores:
        return read_events_file(session_dir / ".cambium" / "events.db", after_seq)

    root_events = _read_all_or_empty(session_dir / ".cambium" / "events.db")
    if root_events:
        records = _read_interactive_with_root_events(turn_stores, root_events)
    else:
        records = _read_interactive_turn_stores_after(turn_stores, after_seq)

    records.sort(key=_event_sort_key)
    merged: list[dict[str, Any]] = []
    sequence_base = 0 if root_events else max(after_seq, 0)
    for sequence, (_turn, _local_seq, _timestamp, _source, event) in enumerate(records, 1):
        normalized = dict(event)
        normalized["seq"] = sequence_base + sequence
        merged.append(normalized)
    return [event for event in merged if event["seq"] > after_seq]


def read_events(session_dir: Path | str, after_seq: int | EventCursor = 0) -> list[dict[str, Any]]:
    """Replay durable events; use :class:`EventCursor` for interactive polling.

    Passing an ``int`` preserves the historical public replay contract.
    Passing an ``EventCursor`` reads only rows newer than each store's local
    cursor; :func:`read_events_with_cursor` also returns the updated cursor.
    """
    if isinstance(after_seq, EventCursor):
        return read_events_with_cursor(session_dir, after_seq)[0]
    return _read_interactive_events(Path(session_dir), after_seq)


def _add_child_ids_from_event(target: set[str], event: Mapping[str, Any]) -> None:
    def add_id(value: Any) -> None:
        if isinstance(value, str) and value and value != _INTERACTIVE_ROOT_TASK_ID:
            target.add(value)

    add_id(event.get("task_id"))
    payload = event.get("payload")
    if not isinstance(payload, Mapping):
        return
    add_id(payload.get("child_task_id"))
    statuses = payload.get("results")
    if isinstance(statuses, Mapping):
        for raw_task_id in statuses:
            add_id(raw_task_id)


def _collect_latest_child_ids(
    latest_events: Sequence[Mapping[str, Any]],
    root_events: Sequence[Mapping[str, Any]],
    latest_turn: int,
) -> set[str]:
    latest_child_ids: set[str] = set()
    for event in latest_events:
        _add_child_ids_from_event(latest_child_ids, event)
    for event in root_events:
        payload = event.get("payload")
        turn_value = payload.get("turn") if isinstance(payload, Mapping) else None
        if type(turn_value) is int and turn_value < latest_turn:
            continue
        _add_child_ids_from_event(latest_child_ids, event)
    return latest_child_ids


def _append_summary_children(
    records: list[_EventRecord],
    event: Mapping[str, Any],
    *,
    turn: int,
    source: int,
    latest_child_ids: set[str],
) -> None:
    payload = event.get("payload")
    statuses = payload.get("results") if isinstance(payload, Mapping) else None
    if not isinstance(statuses, Mapping):
        return
    for raw_task_id, raw_status in statuses.items():
        if (
            not isinstance(raw_task_id, str)
            or not raw_task_id
            or raw_task_id == _INTERACTIVE_ROOT_TASK_ID
            or raw_task_id in latest_child_ids
            or not isinstance(raw_status, str)
            or not raw_status
        ):
            continue
        records.append(
            (
                turn,
                event["seq"],
                _interactive_event_timestamp(event),
                source,
                {
                    "kind": "result",
                    "task_id": raw_task_id,
                    "payload": {
                        "parent_task_id": _INTERACTIVE_ROOT_TASK_ID,
                        "status": raw_status,
                    },
                },
            )
        )


def _normalize_child_parent(event: Mapping[str, Any]) -> dict[str, Any]:
    task_id = event.get("task_id")
    if not isinstance(task_id, str) or not task_id or task_id == _INTERACTIVE_ROOT_TASK_ID:
        return dict(event)
    payload = event.get("payload")
    if not isinstance(payload, Mapping):
        return dict(event)
    parent_task_id = payload.get("parent_task_id")
    if isinstance(parent_task_id, str) and parent_task_id:
        return dict(event)
    normalized = dict(event)
    normalized_payload = dict(payload)
    normalized_payload["parent_task_id"] = _INTERACTIVE_ROOT_TASK_ID
    normalized["payload"] = normalized_payload
    return normalized


def _project_historical_status_event(
    event: Mapping[str, Any],
    *,
    turn: int,
    source: int,
    latest_child_ids: set[str],
    records: list[_EventRecord],
) -> dict[str, Any] | None:
    """Filter or tag an event from an earlier turn; return None to omit it."""
    kind = event.get("kind")
    task_id = event.get("task_id")
    if kind in _STATUS_SESSION_BOUNDARY_KINDS:
        _append_summary_children(
            records, event, turn=turn, source=source, latest_child_ids=latest_child_ids
        )
        return None
    if task_id != _INTERACTIVE_ROOT_TASK_ID and task_id in latest_child_ids:
        if kind != "usage_event":
            return None
        tagged = dict(event)
        tagged[_STATUS_HISTORICAL_MARKER] = True
        return tagged
    if task_id == _INTERACTIVE_ROOT_TASK_ID:
        if kind != "usage_event":
            return None
        tagged = dict(event)
        tagged[_STATUS_HISTORICAL_MARKER] = True
        return tagged
    return dict(event)


def read_status_events(session_dir: Path | str) -> list[dict[str, Any]]:
    """Replay events for the session-status projection.

    Interactive roots reuse ``interactive-main`` for every turn. The normal
    replay stream keeps every turn because history consumers need that record;
    status instead uses the newest root lifecycle while retaining child task
    events and cumulative root usage from earlier turns. This projection
    leaves :func:`read_events` unchanged for replay and monitoring callers;
    retained historical usage rows carry an internal reducer marker so they
    do not reopen the current lifecycle.
    """
    session = Path(session_dir)
    turn_stores = _interactive_turn_event_stores(session)
    if not turn_stores:
        return read_events(session)

    latest_turn = turn_stores[-1][0]
    latest_events = _read_all_or_empty(turn_stores[-1][1])
    root_events = _read_all_or_empty(session / ".cambium" / "events.db")
    latest_child_ids = _collect_latest_child_ids(latest_events, root_events, latest_turn)
    records: list[_EventRecord] = []

    for turn, event_db in turn_stores:
        events = latest_events if turn == latest_turn else _read_all_or_empty(event_db)
        for raw_event in events:
            projected: Mapping[str, Any] | None = raw_event
            if turn != latest_turn:
                projected = _project_historical_status_event(
                    raw_event,
                    turn=turn,
                    source=0,
                    latest_child_ids=latest_child_ids,
                    records=records,
                )
                if projected is None:
                    continue
            event = _normalize_child_parent(projected)
            records.append(
                (turn, event["seq"], _interactive_event_timestamp(event), 0, event)
            )

    for raw_event in root_events:
        payload = raw_event.get("payload")
        event_turn = payload.get("turn") if isinstance(payload, Mapping) else None
        projected = raw_event
        if type(event_turn) is int and event_turn < latest_turn:
            projected = _project_historical_status_event(
                raw_event,
                turn=event_turn,
                source=1,
                latest_child_ids=latest_child_ids,
                records=records,
            )
            if projected is None:
                continue
        event = _normalize_child_parent(projected)
        has_event_turn = type(event_turn) is int and event_turn >= 0
        logical_turn = event_turn if has_event_turn else latest_turn + 1
        records.append(
            (logical_turn, event["seq"], _interactive_event_timestamp(event), 1, event)
        )

    records.sort(key=_event_sort_key)
    merged: list[dict[str, Any]] = []
    for sequence, (_turn, _local_seq, _timestamp, _source, event) in enumerate(records, 1):
        normalized = dict(event)
        normalized["seq"] = sequence
        merged.append(normalized)
    return merged
