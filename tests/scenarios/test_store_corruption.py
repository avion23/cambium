from __future__ import annotations

import sqlite3

import pytest

from cambium.store import EventStore, StoreError, read_events_file


def _make_sqlite_store(path) -> None:
    store = EventStore(path, fsync_interval_s=60.0)
    store.append({"kind": "log", "payload": {"seq": 1}})
    store.append({"kind": "result", "payload": {"seq": 2}})
    store.close()


def _damage_payload(path, seq: int) -> None:
    conn = sqlite3.connect(path)
    try:
        conn.execute("UPDATE events SET payload = ? WHERE seq = ?", ('{"broken":', seq))
        conn.commit()
    finally:
        conn.close()


def test_sqlite_mid_file_payload_corruption_fails_closed(tmp_path) -> None:
    path = tmp_path / "events.db"
    _make_sqlite_store(path)
    _damage_payload(path, 1)

    with pytest.raises(StoreError):
        read_events_file(path)
