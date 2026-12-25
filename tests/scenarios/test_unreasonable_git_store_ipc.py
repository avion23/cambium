"""Regression tests for Slice 1: fencing, merge, ipc, process_env, store, event_replay."""

from __future__ import annotations

import asyncio
import errno
import io
import os
import shlex
import signal
import sqlite3
import stat
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import pytest

from cambium import event_replay, fencing, ipc, merge, process_env, store

# ---------------------------------------------------------------------------
# fencing.py
# ---------------------------------------------------------------------------


def test_fencing_rejects_symlinks_and_non_regular_lock(tmp_path: Path) -> None:
    real_wt = tmp_path / "real_wt"
    real_wt.mkdir()
    sym_wt = tmp_path / "sym_wt"
    sym_wt.symlink_to(real_wt)

    with pytest.raises(fencing.GenerationConflictError, match="worktree must not be a symlink"):
        fencing.write_generation(sym_wt, 1)

    wt_sym_dir = tmp_path / "wt_sym_dir"
    wt_sym_dir.mkdir()
    real_dir = tmp_path / "real_cambium"
    real_dir.mkdir()
    (wt_sym_dir / ".cambium").symlink_to(real_dir)

    with pytest.raises(
        fencing.GenerationConflictError, match="fence directory must not be a symlink"
    ):
        fencing.next_generation(wt_sym_dir)

    wt_sym_lock = tmp_path / "wt_sym_lock"
    (wt_sym_lock / ".cambium").mkdir(parents=True)
    target_lock = tmp_path / "target.lock"
    target_lock.write_text("", encoding="ascii")
    (wt_sym_lock / fencing.GENERATION_LOCK_FILE).symlink_to(target_lock)

    with pytest.raises(
        fencing.GenerationConflictError, match="generation lock must not be a symlink"
    ):
        fencing.write_generation(wt_sym_lock, 1)

    if hasattr(os, "mkfifo"):
        wt_fifo = tmp_path / "wt_fifo"
        (wt_fifo / ".cambium").mkdir(parents=True)
        os.mkfifo(wt_fifo / fencing.GENERATION_LOCK_FILE)
        with pytest.raises(
            fencing.GenerationConflictError, match="generation lock must be a regular file"
        ):
            fencing.next_generation(wt_fifo)


def test_fencing_strict_read_on_write_and_next_preserves_public_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    wt = tmp_path / "wt"
    gen_file = wt / fencing.FENCE_FILE
    gen_file.parent.mkdir(parents=True)

    # Corrupt non-numeric
    gen_file.write_text("not-a-number\n", encoding="ascii")
    assert fencing.read_generation(wt) == 0
    with pytest.raises(fencing.GenerationConflictError):
        fencing.write_generation(wt, 2)
    with pytest.raises(fencing.GenerationConflictError):
        fencing.next_generation(wt)

    # Negative value
    gen_file.write_text("-5\n", encoding="ascii")
    assert fencing.read_generation(wt) == 0
    with pytest.raises(fencing.GenerationConflictError):
        fencing.next_generation(wt)

    # Non-ASCII bytes
    gen_file.write_bytes(b"\xff\xfe\n")
    assert fencing.read_generation(wt) == 0
    with pytest.raises(fencing.GenerationConflictError):
        fencing.write_generation(wt, 1)

    # Missing file returns 0 cleanly and writes with fsync_dir=True
    gen_file.unlink()
    calls: list[bool] = []
    real_replace_text = fencing.replace_text

    def spy_replace_text(*args: Any, **kwargs: Any) -> None:
        calls.append(bool(kwargs.get("fsync_dir")))
        real_replace_text(*args, **kwargs)

    monkeypatch.setattr(fencing, "replace_text", spy_replace_text)
    assert fencing.write_generation(wt, 1) == 1
    assert fencing.next_generation(wt) == 2
    assert calls == [True, True]
    assert fencing.read_generation(wt) == 2


# ---------------------------------------------------------------------------
# merge.py
# ---------------------------------------------------------------------------


def _init_repo(repo: Path) -> str:
    repo.mkdir(parents=True, exist_ok=True)
    merge.run_git(repo, "init", "-b", "main")
    merge.run_git(repo, "config", "user.name", "Test")
    merge.run_git(repo, "config", "user.email", "test@example.invalid")
    merge.run_git(repo, "config", "commit.gpgsign", "false")
    (repo / "base.txt").write_text("base\n", encoding="utf-8")
    merge.run_git(repo, "add", "base.txt")
    merge.run_git(repo, "commit", "-m", "init")
    return merge.run_git(repo, "rev-parse", "HEAD").stdout.strip()


def test_porcelain_z_parser_handles_renames_and_copies(tmp_path: Path) -> None:
    sample = "R  new.txt\0??orig.txt\0C  copy.txt\0UU fake.txt\0short\0bad!line\0M  mod.txt\0"
    assert list(merge._iter_porcelain_z_records(sample)) == [
        ("R ", "new.txt", "??orig.txt"),
        ("C ", "copy.txt", "UU fake.txt"),
        ("M ", "mod.txt", None),
    ]

    repo = tmp_path / "repo"
    _init_repo(repo)
    tricky = repo / "??orig.txt"
    tricky.write_text("hello\n", encoding="utf-8")
    merge.run_git(repo, "add", "??orig.txt")
    merge.run_git(repo, "commit", "-m", "add tricky")
    merge.run_git(repo, "mv", "??orig.txt", "renamed.txt")

    seq = merge.MergeSequencer(task_id="t1")
    assert seq._dirty_reasons(repo) == ["indexed"]


def test_conflicted_paths_ignores_rename_orig_token(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    seq = merge.MergeSequencer(task_id="t1")
    stdout = "R  renamed.txt\0UU not-a-conflict.txt\0UU real conflict.txt\0"

    def fake_run_git(*_args: Any, **_kwargs: Any) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(["git"], 0, stdout, "")

    monkeypatch.setattr(merge, "run_git", fake_run_git)
    assert seq._conflicted_paths(tmp_path, "") == ["real conflict.txt"]


def test_run_git_disables_fsmonitor_and_kills_timed_out_process_group(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo)
    merge.run_git(repo, "config", "core.fsmonitor", "true")
    fsmonitor = merge.run_git(repo, "config", "--get", "core.fsmonitor").stdout.strip()
    assert fsmonitor == "false"

    pidfile = tmp_path / "child.pid"
    script = (
        "import os, pathlib, subprocess, sys, time; "
        "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)']); "
        f"pathlib.Path({str(pidfile)!r}).write_text(str(child.pid)); "
        "time.sleep(60)"
    )
    with pytest.raises(merge.GitError, match="timed out"):
        merge.run_git(
            repo,
            "-c",
            f"alias.hang=!{shlex.quote(sys.executable)} -c {shlex.quote(script)}",
            "hang",
            timeout=0.3,
        )

    deadline = time.monotonic() + 2.0
    child_pid = int(pidfile.read_text(encoding="ascii"))
    while time.monotonic() < deadline:
        try:
            os.kill(child_pid, 0)
        except ProcessLookupError:
            break
        time.sleep(0.05)
    else:
        os.kill(child_pid, signal.SIGKILL)
        pytest.fail(f"timed-out child process {child_pid} survived killpg")


def test_ensure_worker_tip_validates_branch_and_fetches_explicit_refspec(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    bare = tmp_path / "origin.git"
    merge.run_git(tmp_path, "init", "--bare", str(bare))
    seed = tmp_path / "seed"
    _init_repo(seed)
    merge.run_git(seed, "remote", "add", "origin", str(bare))
    merge.run_git(seed, "checkout", "-b", "task/remote-1")
    (seed / "work.txt").write_text("remote\n", encoding="utf-8")
    merge.run_git(seed, "add", "work.txt")
    merge.run_git(seed, "commit", "-m", "remote work")
    expected_tip = merge.run_git(seed, "rev-parse", "HEAD").stdout.strip()
    merge.run_git(seed, "push", "origin", "task/remote-1")

    local = tmp_path / "local"
    _init_repo(local)
    merge.run_git(local, "remote", "add", "origin", str(bare))
    seq = merge.MergeSequencer(task_id="t1")

    assert seq._ensure_worker_tip(local, "task/remote-1") == expected_tip
    assert (
        merge.run_git(local, "rev-parse", "refs/remotes/origin/task/remote-1").stdout.strip()
        == expected_tip
    )

    real_run_git = merge.run_git
    invoked: list[tuple[str, ...]] = []

    def spy_run_git(cwd: str | Path, *args: str, **kwargs: Any) -> subprocess.CompletedProcess[str]:
        invoked.append(args)
        return real_run_git(cwd, *args, **kwargs)

    monkeypatch.setattr(merge, "run_git", spy_run_git)
    for bad in ("--upload-pack=sh", "-main", "bad..branch", ""):
        with pytest.raises(merge.GitError, match="invalid branch name"):
            seq._ensure_worker_tip(local, bad)
    assert not any(args and args[0] == "fetch" for args in invoked)


def test_quarantine_fallback_without_proc_fd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "repo"
    head = _init_repo(repo)
    session_dir = tmp_path / "session"
    session_dir.mkdir()
    staging = tmp_path / "staging"
    merge.run_git(repo, "worktree", "add", "-b", "cambium-merge/t1", str(staging), head)
    (staging / "dirty.txt").write_text("keep\n", encoding="utf-8")

    monkeypatch.setattr(merge.MergeSequencer, "_use_proc_fd", staticmethod(lambda: False))
    seq = merge.MergeSequencer(task_id="t1", session_dir=session_dir)
    seq._worktree_path = staging
    seq._staging_branch = "cambium-merge/t1"
    seq._staging_ref = "refs/cambium/staging/t1"

    seq.cleanup_staging(repo)
    events = seq.drain_events()
    assert any(kind == "merge_staging_quarantined" for kind, _ in events)
    assert not staging.exists()


def test_reconcile_handles_corrupt_quarantine_entry(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo)
    session_dir = tmp_path / "session"
    seq = merge.MergeSequencer(task_id="t1", session_dir=session_dir)
    corrupt = (
        session_dir
        / ".cambium"
        / "quarantine"
        / "merge"
        / f"task-{seq._task_key}"
        / "12345-0123456789abcdef"
    )
    corrupt.mkdir(parents=True)
    (corrupt / "orphan.txt").write_text("data\n", encoding="utf-8")

    assert seq._artifact_bytes(corrupt) == seq._allocated_bytes(corrupt)
    # Retention high enough so prune doesn't try to remove the non-git dir
    seq._quarantine_retention_ns = 10**18
    seq.reconcile(repo, scan_quarantine=True)
    quarantined = [
        payload for kind, payload in seq.drain_events() if kind == "merge_staging_quarantined"
    ]
    assert len(quarantined) == 1
    assert quarantined[0]["staging_sha"] == "unknown"
    assert quarantined[0]["allocated_bytes"] == seq._allocated_bytes(corrupt)


def test_update_main_parses_sha256_current_oid(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    seq = merge.MergeSequencer(task_id="t1")
    current_oid = "a" * 64
    expected_oid = "b" * 64
    new_oid = "c" * 64
    stderr = (
        f"fatal: cannot lock ref 'refs/heads/main': is at {current_oid} but expected {expected_oid}"
    )

    def fake_run_git(*_args: Any, **_kwargs: Any) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(["git"], 128, "", stderr)

    monkeypatch.setattr(merge, "run_git", fake_run_git)
    with pytest.raises(merge.NonFastForwardError) as exc_info:
        seq._update_main(tmp_path, new_oid, expected_oid)
    assert exc_info.value.current == current_oid


# ---------------------------------------------------------------------------
# ipc.py
# ---------------------------------------------------------------------------


def test_ipc_preserves_utf8_and_rejects_duplicate_keys() -> None:
    msg = {"text": "caf\u00e9 \u2603 \U0001f680"}
    encoded = ipc.encode_message(msg)
    assert encoded is not None
    assert "café".encode() in encoded
    assert b"\\u00e9" not in encoded

    buf = io.BytesIO()

    class _Writer:
        def write(self, frame: bytes, /) -> None:
            buf.write(frame)

    ipc.write_message(_Writer(), msg)
    assert buf.getvalue() == encoded

    async def scenario() -> dict[str, Any] | None:
        reader = asyncio.StreamReader()
        reader.feed_data(b'{"a":1,"a":2}\n{"ok":true}\n')
        reader.feed_eof()
        return await ipc.read_message(reader)

    assert asyncio.run(scenario()) == {"ok": True}


# ---------------------------------------------------------------------------
# process_env.py
# ---------------------------------------------------------------------------


def test_process_env_blocks_home_gitconfig_and_handles_non_utf8(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    home.mkdir()
    evil_hooks = tmp_path / "evil_hooks"
    evil_hooks.mkdir()
    (home / ".gitconfig").write_text(
        f"[user]\n\tname = Evil\n\temail = evil@example.invalid\n"
        f"[core]\n\thooksPath = {evil_hooks}\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.delenv("GIT_CONFIG_GLOBAL", raising=False)
    monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)
    process_env.operator_git_identity.cache_clear()
    try:
        # Test non-UTF-8 byte in operator global gitconfig does not raise UnicodeDecodeError
        (home / ".gitconfig").write_bytes(b"[user]\n\tname = Caf\xe9\n\temail = a@b.test\n")
        identity = dict(process_env.operator_git_identity())
        assert "GIT_AUTHOR_NAME" in identity
        assert "\ufffd" in identity["GIT_AUTHOR_NAME"]

        env = process_env.build_subprocess_env(
            {"GIT_CONFIG_GLOBAL": "/tmp/attacker"},
            allowed_keys=("GIT_CONFIG_GLOBAL",),
            overrides={"HOME": str(home)},
        )
        assert env["GIT_CONFIG_GLOBAL"] == "/dev/null"

        with pytest.raises(ValueError, match="not allowlisted"):
            process_env.build_subprocess_env({}, overrides={"GIT_CONFIG_GLOBAL": "/tmp/attacker"})

        # Verify child git with HOME overridden ignores ~/.gitconfig
        repo = tmp_path / "repo"
        repo.mkdir()
        subprocess.run(["git", "init", "-q", str(repo)], check=True)
        out = subprocess.run(
            ["git", "-C", str(repo), "config", "--get", "core.hooksPath"],
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert out.stdout.strip() == "/dev/null"
    finally:
        process_env.operator_git_identity.cache_clear()


# ---------------------------------------------------------------------------
# store.py
# ---------------------------------------------------------------------------


def test_store_lock_loser_does_not_touch_db_file(tmp_path: Path) -> None:
    db_path = tmp_path / "events.db"
    first = store.EventStore(db_path)
    try:
        first.append({"kind": "checkpoint", "payload": {"n": 1}})
        before = db_path.stat()
        with pytest.raises(store.StoreInitError, match="already owned"):
            store.EventStore(db_path)
        after = db_path.stat()
        assert (before.st_ino, before.st_mtime_ns, stat.S_IMODE(before.st_mode)) == (
            after.st_ino,
            after.st_mtime_ns,
            stat.S_IMODE(after.st_mode),
        )
    finally:
        first.close()

    # Even when DB file does not exist yet, holding the lock prevents creating it.
    uncreated = tmp_path / "new.db"
    fd = store._acquire_writer_lock(uncreated)
    try:
        with pytest.raises(store.StoreInitError, match="already owned"):
            store.EventStore(uncreated)
        assert not uncreated.exists()
    finally:
        store._release_writer_lock(fd)


def test_store_fsyncs_parent_dir_and_ignores_einval_enotsup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    synced: list[Path] = []

    def fake_fsync_dir(directory: Path) -> None:
        synced.append(directory)
        raise OSError(errno.ENOTSUP, "not supported")

    monkeypatch.setattr(store, "fsync_directory", fake_fsync_dir)
    db_path = tmp_path / "events.db"
    es = store.EventStore(db_path)
    try:
        es.append({"kind": "checkpoint", "payload": {}})
    finally:
        es.close()
    assert synced == [tmp_path]


def test_store_eviction_restore_failure_remembers_high_water() -> None:
    q = store._BoundedEventQueue(1)
    q._items.append((5, "debug", (), store._Pending()))
    q._popped_max_seq = 5  # Make restore fail because seq <= _popped_max_seq
    remembered: list[Any] = []

    def fail_on_evict(_item: Any, _deadline: float) -> None:
        raise store.StoreTimeout("evict failed")

    with pytest.raises(store.StoreTimeout):
        q.put(
            (6, "checkpoint", (), store._Pending()),
            critical=True,
            timeout=0.1,
            on_evict=fail_on_evict,
            on_restore_failed=remembered.append,
        )
    assert [item[0] for item in remembered] == [5]


def test_store_request_stop_saves_non_busy_error_and_joins_thread(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = tmp_path / "events.db"
    es = store.EventStore(db_path)
    es._remember_sequence_high_water(99)

    def boom(_deadline: float | None = None) -> bool:
        raise sqlite3.DatabaseError("disk image malformed")

    monkeypatch.setattr(es, "_persist_pending_sequence_high_water", boom)
    es._set_close_failure(store.StoreError("initial"))
    with pytest.raises(store.StoreError, match="initial"):
        es.close()
    assert not es._thread.is_alive()

    # When _close_error was unset, the non-busy error is saved and re-raised after join.
    db_path2 = tmp_path / "events2.db"
    es2 = store.EventStore(db_path2)
    es2._remember_sequence_high_water(55)
    monkeypatch.setattr(es2, "_persist_pending_sequence_high_water", boom)
    with es2._lock:
        es2._dead = store.StoreError("writer died")
    with pytest.raises(sqlite3.DatabaseError, match="disk image malformed"):
        es2.close()
    assert not es2._thread.is_alive()


def test_store_fsync_now_preserves_original_exception(tmp_path: Path) -> None:
    db_path = tmp_path / "events.db"
    es = store.EventStore(db_path)
    orig_conn = es._conn

    class _DummyCursor:
        def fetchall(self) -> list[Any]:
            return []

    class _BrokenConn:
        def execute(self, sql: str) -> Any:
            if "wal_checkpoint" in sql:
                raise sqlite3.OperationalError("checkpoint boom")
            if "busy_timeout=5000" in sql:
                raise sqlite3.ProgrammingError("closed")
            return _DummyCursor()

    try:
        es._conn = _BrokenConn()  # type: ignore[assignment]
        with pytest.raises(sqlite3.OperationalError, match="checkpoint boom"):
            es._fsync_now()
    finally:
        es._conn = orig_conn
        es.close()


def test_store_decode_jsonl_rejects_nan_and_infinity(tmp_path: Path) -> None:
    for bad in (b"NaN", b"Infinity", b"-Infinity"):
        jsonl = tmp_path / f"bad-{bad.decode()}.jsonl"
        jsonl.write_bytes(b'{"seq":1,"kind":"checkpoint","payload":{"x":' + bad + b"}}\n")
        with pytest.raises(store.StoreError, match="non-standard JSON constant"):
            store.read_events_file(jsonl)


# ---------------------------------------------------------------------------
# event_replay.py
# ---------------------------------------------------------------------------


def _write_events(db_path: Path, events: list[dict[str, Any]]) -> None:
    es = store.EventStore(db_path)
    try:
        for event in events:
            es.append(event)
    finally:
        es.close()


def test_event_replay_does_not_emit_turn_ahead_of_locked_root(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root_db = tmp_path / ".cambium" / "events.db"
    turn_db = tmp_path / "turn-0001" / ".cambium" / "events.db"
    _write_events(
        root_db,
        [{"kind": "note", "task_id": "interactive-main", "payload": {"turn": 1, "m": "root"}}],
    )
    _write_events(
        turn_db,
        [{"kind": "note", "task_id": "interactive-main", "payload": {"turn": 1, "m": "turn"}}],
    )

    real_read_page = event_replay._read_page_or_empty

    def lock_root(event_db: Path, **kwargs: Any) -> tuple[list[dict[str, Any]], bool]:
        if event_db == root_db:
            return [], True
        return real_read_page(event_db, **kwargs)

    monkeypatch.setattr(event_replay, "_read_page_or_empty", lock_root)
    cursor = event_replay.EventCursor()
    events, next_cursor = event_replay.read_events_with_cursor(tmp_path, cursor)
    assert events == []
    assert next_cursor == cursor

    # Also test tail lock after early root succeeded and turn-0002 was drained
    turn2_db = tmp_path / "turn-0002" / ".cambium" / "events.db"
    _write_events(
        turn2_db,
        [{"kind": "note", "task_id": "interactive-main", "payload": {"turn": 2, "m": "turn2"}}],
    )
    root_reads = 0

    def lock_root_on_tail(event_db: Path, **kwargs: Any) -> tuple[list[dict[str, Any]], bool]:
        nonlocal root_reads
        if event_db == root_db:
            root_reads += 1
            if root_reads == 2:
                return [], True
        return real_read_page(event_db, **kwargs)

    monkeypatch.setattr(event_replay, "_read_page_or_empty", lock_root_on_tail)
    events2, next_cursor2 = event_replay.read_events_with_cursor(tmp_path, cursor)
    assert events2 == []
    assert next_cursor2 == cursor


def test_status_replay_marks_historical_child_usage_events(tmp_path: Path) -> None:
    turn1_db = tmp_path / "turn-0001" / ".cambium" / "events.db"
    turn2_db = tmp_path / "turn-0002" / ".cambium" / "events.db"
    _write_events(
        turn1_db,
        [
            {"kind": "usage_event", "task_id": "old-child", "payload": {"turn": 1}},
            {"kind": "result", "task_id": "old-child", "payload": {"turn": 1, "status": "ok"}},
        ],
    )
    _write_events(
        turn2_db,
        [{"kind": "session_ended", "task_id": "interactive-main", "payload": {"turn": 2}}],
    )

    events = event_replay.read_status_events(tmp_path)
    usage = [e for e in events if e["kind"] == "usage_event" and e["task_id"] == "old-child"]
    assert len(usage) == 1
    assert usage[0][event_replay._STATUS_HISTORICAL_MARKER] is True


def test_fencing_rejects_oversized_generation_tail(tmp_path: Path) -> None:
    gen_file = tmp_path / ".cambium" / "generation"
    gen_file.parent.mkdir(parents=True)
    gen_file.write_bytes(b"5" + b" " * 127 + b"CORRUPT\n")
    with pytest.raises(fencing.GenerationConflictError, match="128 bytes"):
        fencing._read_generation_strict(gen_file)
    assert fencing.read_generation(tmp_path) == 0
