"""Real event-store crash durability, nonblocking appends, drain and deadline."""

from __future__ import annotations

import sqlite3
import subprocess
import sys
import threading
import time
from typing import cast

import pytest

from cambium.store import (
    CRITICAL_KINDS,
    EventStore,
    StoreTimeout,
)


def _open(path):
    return EventStore(path, fsync_interval_s=5.0)


@pytest.mark.slow
def test_crash_durability_critical_events_survive(tmp_path) -> None:
    path = tmp_path / "crash" / "events.db"
    n = 50
    critical_kinds = ("result", "checkpoint", "usage_event", "child_result", "child_failed")
    script = (
        "import os, sys\n"
        "from cambium.store import EventStore\n"
        "store = EventStore(sys.argv[1])\n"
        f"kinds = {critical_kinds!r}\n"
        f"for i in range({n}):\n"
        "    kind = kinds[i % len(kinds)]\n"
        "    store.append({'kind': kind, 'payload': {'i': i}, 'task_id': 't'})\n"
        "os._exit(9)\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", script, str(path)], capture_output=True, text=True, timeout=120
    )
    assert proc.returncode == 9, proc.stderr

    conn = sqlite3.connect(path)
    try:
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        count, max_seq = conn.execute(
            "SELECT count(*), COALESCE(max(seq), 0) FROM events"
        ).fetchone()
        seqs = [r[0] for r in conn.execute("SELECT seq FROM events ORDER BY seq")]
    finally:
        conn.close()
    assert count == n
    assert max_seq == n
    assert seqs == list(range(1, n + 1))

    store = _open(path)
    try:
        events = store.events_after(0)
        assert [e["seq"] for e in events] == list(range(1, n + 1))
        assert all(e["kind"] in CRITICAL_KINDS for e in events)
        assert all(e["task_id"] == "t" for e in events)
    finally:
        store.close()


def test_non_critical_append_does_not_block_on_fsync(tmp_path, monkeypatch) -> None:
    store = _open(tmp_path / "events.db")
    calls = {"n": 0}

    def slow_fsync(self) -> None:
        calls["n"] += 1
        time.sleep(0.1)

    monkeypatch.setattr(EventStore, "_fsync_now", slow_fsync)
    try:
        start = time.monotonic()
        seq = store.append({"kind": "log", "payload": {"line": "x"}})
        elapsed = time.monotonic() - start
        assert seq == 1
        assert elapsed < 0.05  # returned without waiting on the writer's fsync

        start = time.monotonic()
        store.append({"kind": "result", "payload": {"ok": True}})
        blocked = time.monotonic() - start
        assert blocked >= 0.08  # the slow fsync is in effect; critical append waits
        assert calls["n"] >= 1
    finally:
        store.close()


def test_close_drains_pending_appends(tmp_path) -> None:
    path = tmp_path / "events.db"
    store = _open(path)
    seqs = [store.append({"kind": "log", "payload": {"i": i}}) for i in range(100)]
    assert seqs == list(range(1, 101))
    store.close()

    conn = sqlite3.connect(path)
    try:
        count, max_seq = conn.execute(
            "SELECT count(*), COALESCE(max(seq), 0) FROM events"
        ).fetchone()
    finally:
        conn.close()
    assert count == 100
    assert max_seq == 100

    reopened = _open(path)
    try:
        events = reopened.events_after(0)
        assert len(events) == 100
        assert [e["payload"]["i"] for e in events] == list(range(100))
    finally:
        reopened.close()


@pytest.mark.slow
def test_critical_append_hard_deadline_raises_store_timeout(tmp_path, monkeypatch) -> None:
    store = EventStore(tmp_path / "events.db", fsync_interval_s=60.0, critical_timeout_s=0.4)
    release = threading.Event()
    recovered = threading.Event()
    real_fsync = EventStore._fsync_now

    def stuck_fsync(self) -> None:
        release.wait(30.0)
        real_fsync(self)
        recovered.set()

    monkeypatch.setattr(EventStore, "_fsync_now", stuck_fsync)
    try:
        start = time.monotonic()
        with pytest.raises(StoreTimeout):
            store.append({"kind": "result", "payload": {"ok": True}})
        elapsed = time.monotonic() - start
        assert 0.3 <= elapsed < 5.0  # bounded by the hard deadline, no hang
        # Store stays alive: a non-critical append is unaffected while the
        # writer is stalled.  The recovery append gets a fresh scheduling
        # budget after the deliberately timed-out fsync has completed.
        assert cast(int, store.append({"kind": "log", "payload": {}})) > 0
        monkeypatch.setattr(store, "_critical_timeout_s", 5.0)
        release.set()
        assert recovered.wait(5.0)
        seq = store.append({"kind": "result", "payload": {"ok": True}})
        assert cast(int, seq) > 0
    finally:
        release.set()
        store.close()

    events = store.events_after(0)
    # the timed-out event was still written once the writer recovered — it was
    # never acknowledged before fsync, but the pending row is not dropped.
    assert [e["seq"] for e in events] == [1, 2, 3]
    assert len([e for e in events if e["kind"] == "result"]) == 2
