"""Real event-store crash durability, nonblocking appends and close draining."""

from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
import time

import pytest

from cambium.store import (
    CRITICAL_KINDS,
    EventStore,
    StoreError,
    count_events_file,
    iter_event_pages,
    max_event_seq_file,
    read_events_file,
)


def _open(path):
    return EventStore(path, fsync_interval_s=5.0)


@pytest.mark.slow
def test_crash_durability_critical_events_survive(tmp_path) -> None:
    path = tmp_path / "crash" / "events.db"
    n = 10  # Two complete repetitions of the five critical event kinds.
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


@pytest.mark.parametrize("sqlite", [False, True])
def test_readers_agree_on_durable_events(tmp_path, sqlite) -> None:
    path = tmp_path / "events.db"
    if sqlite:
        store = _open(path)
        for i in range(3):
            store.append({"kind": "log", "payload": {"i": i}})
        store.close()
    else:
        events = [{"seq": i + 1, "kind": "log", "payload": {"i": i}} for i in range(3)]
        path.write_text("\n".join(map(json.dumps, events)) + "\n\n{", encoding="utf-8")

    assert count_events_file(path) == max_event_seq_file(path) == 3
    events = read_events_file(path, after_seq=1)
    assert [event["seq"] for event in events] == [2, 3]
    assert list(iter_event_pages(path, after_seq=1, page_size=1)) == [[e] for e in events]
    with pytest.raises(StoreError, match="read cap"):
        read_events_file(path, max_rows=2)


def test_readers_reject_symlink_and_ignore_missing_or_directory(tmp_path) -> None:
    missing = tmp_path / "missing"
    for path in (missing, tmp_path):
        assert read_events_file(path) == list(iter_event_pages(path)) == []
        assert count_events_file(path) == max_event_seq_file(path) == 0
    symlink = tmp_path / "link"
    symlink.symlink_to(missing)
    for reader in (read_events_file, iter_event_pages, count_events_file, max_event_seq_file):
        with pytest.raises(StoreError, match="must not be a symlink"):
            reader(symlink)


@pytest.mark.parametrize(
    ("tail", "message"),
    [(b"{\n", "invalid JSON"), (b"{}", "missing fields"), (b"\xff\n", "invalid JSON")],
)
def test_jsonl_readers_reject_corruption(tmp_path, tail, message) -> None:
    path = tmp_path / "events.jsonl"
    path.write_bytes(b'{"seq":1,"kind":"log","payload":{}}\n' + tail)
    with pytest.raises(StoreError, match=message):
        read_events_file(path, max_rows=1)
    with pytest.raises(StoreError, match=message):
        list(iter_event_pages(path, page_size=1))
