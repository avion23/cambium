"""Durable provider usage, grouped accounting, and fail-closed replay."""

from __future__ import annotations

import json
import sqlite3

import pytest

from cambium.stats import (
    session_usage_breakdown,
    session_usage_stats,
    usage_breakdown_from_events,
)
from cambium.store import EventStore, StoreError

_EVENTS_SCHEMA = """CREATE TABLE events (
    seq          INTEGER PRIMARY KEY AUTOINCREMENT,
    kind         TEXT    NOT NULL,
    payload      TEXT    NOT NULL,
    ts           TEXT,
    monotonic_ms INTEGER,
    task_id      TEXT,
    worker_id    TEXT,
    generation   INTEGER,
    request_id   TEXT
)"""


def _event(kind: str, payload: object, **extra: object) -> dict[str, object]:
    record: dict[str, object] = {"kind": kind, "payload": payload}
    record.update(extra)
    return record


def _insert_event(
    connection: sqlite3.Connection, kind: str, payload: dict[str, object], seq: int
) -> None:
    connection.execute(
        "INSERT INTO events(seq, kind, payload) VALUES(?, ?, ?)",
        (seq, kind, json.dumps(payload, sort_keys=True)),
    )


def _usage_payload(**values: object) -> dict[str, object]:
    payload: dict[str, object] = {"turn": 1}
    payload.update(values)
    return payload


def test_session_usage_stats_missing_db_is_none_and_creates_nothing(tmp_path) -> None:
    session_dir = tmp_path / "session"
    session_dir.mkdir()
    assert session_usage_stats(session_dir) is None
    assert not (session_dir / ".cambium" / "events.db").exists()


def test_session_usage_stats_missing_table_is_corrupt(tmp_path) -> None:
    session_dir = tmp_path / "session"
    db = session_dir / ".cambium" / "events.db"
    db.parent.mkdir(parents=True)
    with sqlite3.connect(db) as connection:
        connection.execute("CREATE TABLE other (id INTEGER PRIMARY KEY)")
    with pytest.raises(StoreError, match="no such table: events"):
        session_usage_stats(session_dir)


def test_session_usage_stats_corrupt_database_raises(tmp_path) -> None:
    session_dir = tmp_path / "session"
    db = session_dir / ".cambium" / "events.db"
    db.parent.mkdir(parents=True)
    db.write_bytes(b"SQLite format 3\x00not a sqlite database")

    with pytest.raises(StoreError):
        session_usage_stats(session_dir)


def test_session_usage_stats_aggregates_durable_log(tmp_path) -> None:
    session_dir = tmp_path / "session"
    db = session_dir / ".cambium" / "events.db"
    db.parent.mkdir(parents=True)
    with sqlite3.connect(db) as connection:
        connection.execute(_EVENTS_SCHEMA)
        _insert_event(
            connection,
            "usage_event",
            {
                "turn": 1,
                "provider": "p",
                "model": "m",
                "usage": {"input_tokens": 100, "output_tokens": 50, "total_tokens": 150},
            },
            seq=10,
        )
        _insert_event(
            connection,
            "usage_event",
            {
                "turn": 2,
                "provider": "p",
                "model": "m2",
                "usage": {
                    "prompt_tokens": 200,
                    "completion_tokens": 80,
                    "cached_tokens": 30,
                    "prompt_tokens_details": {"cached_tokens": 30},
                },
            },
            seq=20,
        )
        _insert_event(connection, "usage_event", {"turn": 3, "failure_reason": "cancelled"}, seq=30)
        _insert_event(connection, "result", {"status": "succeeded"}, seq=40)
    before = db.read_bytes()
    stats = session_usage_stats(session_dir)
    assert stats is not None
    assert stats.calls == 3
    assert stats.turns == 3
    assert stats.input_tokens == 300
    assert stats.output_tokens == 130
    assert stats.cached_tokens == 30
    assert stats.total_tokens == 430
    assert stats.last_turn_tokens == 0
    assert stats.model == "m2"
    assert stats.provider == "p"
    assert db.read_bytes() == before
    with sqlite3.connect(db) as connection:
        assert connection.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 4
    db.unlink()
    assert not db.exists()


def test_session_usage_stats_merges_interactive_turn_stores(tmp_path) -> None:
    for turn, total in ((1, 100), (2, 50)):
        db = tmp_path / f"turn-{turn:04d}" / ".cambium" / "events.db"
        store = EventStore(db)
        try:
            store.append(
                {
                    "kind": "usage_event",
                    "task_id": "interactive-main",
                    "payload": {
                        "turn": turn,
                        "provider": "p",
                        "model": "m",
                        "usage": {"total_tokens": total},
                    },
                }
            )
        finally:
            store.close()

    stats = session_usage_stats(tmp_path)
    assert stats is not None
    assert stats.calls == 2
    assert stats.turns == 2
    assert stats.total_tokens == 150


def test_session_usage_stats_rejects_undecodable_payloads(tmp_path) -> None:
    session_dir = tmp_path / "session"
    db = session_dir / ".cambium" / "events.db"
    db.parent.mkdir(parents=True)
    with sqlite3.connect(db) as connection:
        connection.execute(_EVENTS_SCHEMA)
        connection.execute(
            "INSERT INTO events(seq, kind, payload) VALUES(?, ?, ?)",
            (1, "usage_event", "{not json"),
        )
        _insert_event(
            connection,
            "usage_event",
            {"turn": 1, "usage": {"input_tokens": 10, "output_tokens": 5, "total_tokens": 15}},
            seq=2,
        )
    with pytest.raises(StoreError, match="invalid JSON payload"):
        session_usage_stats(session_dir)


def test_session_usage_stats_rejects_non_object_payload(tmp_path) -> None:
    session_dir = tmp_path / "session"
    db = session_dir / ".cambium" / "events.db"
    db.parent.mkdir(parents=True)
    with sqlite3.connect(db) as connection:
        connection.execute(_EVENTS_SCHEMA)
        connection.execute(
            "INSERT INTO events(seq, kind, payload) VALUES(?, ?, ?)",
            (1, "usage_event", "[]"),
        )

    with pytest.raises(StoreError, match="payload must be an object"):
        session_usage_stats(session_dir)


def test_usage_breakdown_from_events_groups_by_task_and_provider() -> None:
    events = [
        _event(
            "usage_event",
            _usage_payload(
                usage={"total_tokens": 100}, provider="p1", model="m", estimated_cost_usd=0.001
            ),
            task_id="t1",
        ),
        _event(
            "usage_event",
            _usage_payload(
                usage={"total_tokens": 50}, provider="p2", model="m", estimated_cost_usd=0.0005
            ),
            task_id="t1",
        ),
        _event(
            "usage_event",
            _usage_payload(
                usage={"total_tokens": 25}, provider="p1", model="m", estimated_cost_usd=0.00025
            ),
            task_id="t2",
        ),
        _event("checkpoint", {"t": 1}),
    ]
    breakdown = usage_breakdown_from_events(events)
    assert breakdown is not None
    assert [name for name, _ in breakdown.by_task] == ["t1", "t2"]
    assert [name for name, _ in breakdown.by_provider] == ["p1", "p2"]
    by_task = dict(breakdown.by_task)
    by_provider = dict(breakdown.by_provider)
    assert by_task["t1"].total_tokens == 150
    assert by_task["t1"].estimated_cost_usd == pytest.approx(0.0015)
    assert by_task["t2"].total_tokens == 25
    assert by_task["t2"].estimated_cost_usd == pytest.approx(0.00025)
    assert by_provider["p1"].total_tokens == 125
    assert by_provider["p1"].estimated_cost_usd == pytest.approx(0.00125)
    assert by_provider["p2"].total_tokens == 50
    assert breakdown.total.calls == 3
    assert breakdown.total.total_tokens == 175
    assert breakdown.total.last_turn_tokens == 175
    assert breakdown.total.estimated_cost_usd == pytest.approx(0.00175)


def test_usage_breakdown_from_events_rows_without_task_or_provider_contribute_to_total() -> None:
    events = [
        _event(
            "usage_event",
            _usage_payload(usage={"total_tokens": 10}, provider="p1", estimated_cost_usd=0.001),
            task_id="t1",
        ),
        _event(
            "usage_event",
            _usage_payload(usage={"total_tokens": 10}, estimated_cost_usd=0.001),
        ),
    ]
    breakdown = usage_breakdown_from_events(events)
    assert breakdown is not None
    assert len(breakdown.by_task) == 1
    assert dict(breakdown.by_task)["t1"].total_tokens == 10
    assert breakdown.total.calls == 2
    assert breakdown.total.total_tokens == 20


def test_session_usage_breakdown_merges_interactive_turn_stores(tmp_path) -> None:
    for turn, task_id, provider, total in (
        (1, "alpha", "p1", 100),
        (2, "beta", "p2", 50),
    ):
        db = tmp_path / f"turn-{turn:04d}" / ".cambium" / "events.db"
        store = EventStore(db)
        try:
            store.append(
                {
                    "kind": "usage_event",
                    "task_id": task_id,
                    "payload": {
                        "turn": turn,
                        "provider": provider,
                        "usage": {"total_tokens": total},
                    },
                }
            )
        finally:
            store.close()

    breakdown = session_usage_breakdown(tmp_path)
    assert breakdown is not None
    assert breakdown.total.total_tokens == 150
    assert [name for name, _ in breakdown.by_task] == ["alpha", "beta"]
    assert [name for name, _ in breakdown.by_provider] == ["p1", "p2"]
