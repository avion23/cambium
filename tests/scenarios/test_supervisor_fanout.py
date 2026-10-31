"""Real-process fanout, conflicting publication, SIGTERM and publish-gap replay."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import signal
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

import pytest

from cambium import supervisor as supervisor_module
from cambium.merge import MergeSequencer
from cambium.supervisor import read_events, run_plan

ROOT = Path(__file__).resolve().parents[2]
WORKER = str(ROOT / "scripts" / "fake_worker.py")
CRASH_WORKER = str(ROOT / "tests" / "fixtures" / "crash_worker.py")
TEST_RESOURCE_THRESHOLDS = {
    "mem_available_frac": 0.0,
    "load1_per_cpu": 1_000_000.0,
    "disk_free": 0,
}


def _make_repo(repo: Path, files: dict[str, str]) -> str:
    subprocess.run(["git", "init", "-b", "main", str(repo)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "fanout-test"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "fanout@test"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "gc.auto", "0"], check=True)
    for name, content in files.items():
        (repo / name).write_text(content)
    subprocess.run(["git", "-C", str(repo), "add", "-A"], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo), "commit", "-m", "initial"],
        check=True,
        capture_output=True,
    )
    return subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD"], check=True, capture_output=True, text=True
    ).stdout.strip()


def _show(repo: Path, ref: str, path: str) -> str:
    return subprocess.run(
        ["git", "-C", str(repo), "show", f"{ref}:{path}"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout


def _task(
    session_dir: Path,
    repo: Path,
    base: str,
    task_id: str,
    *,
    worktree: str,
    branch: str,
    target_file: str,
    marker: str,
    gate: str = "",
    worker: str = WORKER,
    **extra,
) -> dict:
    spec = {
        "task_id": task_id,
        "task": f"edit {target_file}",
        "repo": str(repo),
        "worktree_path": str(session_dir / worktree),
        "branch": branch,
        "worker": worker,
        "target_file": target_file,
        "marker": marker,
        "write_marker": True,
        "gate": gate,
        "base_commit": base,
        "provider_env_keys": ["FAKE_MODE"],
        "resource_thresholds": TEST_RESOURCE_THRESHOLDS,
    }
    spec.update(extra)
    return spec


def _protocol(events: list[dict], task_id: str) -> list[str]:
    wanted = {"init", "ready", "run_task", "result", "exit"}
    return [e["kind"] for e in events if e["task_id"] == task_id and e["kind"] in wanted]


def _kinds(events: list[dict], kind: str) -> list[dict]:
    return [e for e in events if e["kind"] == kind]


def _worktree_paths(repo: Path) -> list[Path]:
    output = subprocess.run(
        ["git", "-C", str(repo), "worktree", "list", "--porcelain"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return [
        Path(line.removeprefix("worktree ")).resolve()
        for line in output.splitlines()
        if line.startswith("worktree ")
    ]


def _branch_exists(repo: Path, branch: str) -> bool:
    return (
        subprocess.run(
            ["git", "-C", str(repo), "show-ref", "--verify", "--quiet", f"refs/heads/{branch}"],
            check=False,
        ).returncode
        == 0
    )


# ---------------------------------------------------------------------------
# T1: fan-out — three workers, disjoint files, all merged, coherent log.
# ---------------------------------------------------------------------------


@pytest.mark.slow
def test_t1_fanout_disjoint_files_all_merged(tmp_path) -> None:
    session_dir = tmp_path / "session"
    repo = session_dir / "repo"
    base = _make_repo(repo, {"a.txt": "file a\n", "b.txt": "file b\n", "c.txt": "file c\n"})

    plan = {
        "tasks": [
            _task(
                session_dir,
                repo,
                base,
                "t-a",
                worktree="wt-a",
                branch="wt-a",
                target_file="a.txt",
                marker="// cambium-a",
                gate="grep -q '// cambium-a' a.txt",
            ),
            _task(
                session_dir,
                repo,
                base,
                "t-b",
                worktree="wt-b",
                branch="wt-b",
                target_file="b.txt",
                marker="// cambium-b",
                gate="grep -q '// cambium-b' b.txt",
            ),
            _task(
                session_dir,
                repo,
                base,
                "t-c",
                worktree="wt-c",
                branch="wt-c",
                target_file="c.txt",
                marker="// cambium-c",
                gate="grep -q '// cambium-c' c.txt",
            ),
        ]
    }

    result = asyncio.run(run_plan(session_dir, plan))

    assert result.exit_code == 0
    assert {r.task_id for r in result.results} == {"t-a", "t-b", "t-c"}
    assert all(r.status == "succeeded" for r in result.results)
    assert all(r.merge_sha is not None for r in result.results)

    for name, marker in (
        ("a.txt", "// cambium-a"),
        ("b.txt", "// cambium-b"),
        ("c.txt", "// cambium-c"),
    ):
        assert marker in _show(repo, "main", name)

    assert _worktree_paths(repo) == [repo.resolve()]
    for branch in ("wt-a", "wt-b", "wt-c"):
        assert not _branch_exists(repo, branch)
    events = read_events(session_dir)
    assert len(_kinds(events, "merge_committed")) == 3
    pruned = _kinds(events, "worktree_pruned")
    deferred = _kinds(events, "worktree_cleanup_deferred")
    assert {event["task_id"] for event in pruned} == {"t-a", "t-b", "t-c"}
    assert not deferred
    for tid in ("t-a", "t-b", "t-c"):
        assert _protocol(events, tid) == ["init", "ready", "run_task", "result", "exit"]
        task_events = [event for event in events if event["task_id"] == tid]
        init = next(event for event in task_events if event["kind"] == "init")
        ready = next(event for event in task_events if event["kind"] == "ready")
        assert ready["request_id"] == init["request_id"]
    assert events[-1]["kind"] == "session_ended"


# ---------------------------------------------------------------------------
# Worktree cleanup deferral without a gate — a branch ref lock held by a
# concurrent actor and a dirty worker tree both defer prune and keep the tree
# registered; no gate writes either artifact.
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Ready correlation — a wrong ready request_id is a protocol violation and must
# not admit the worker to run_task.
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# T2: hang — a worker that never sends ready is killed and restarted, then the
# task fails on the restart cap with no merge.
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# T3: crash mid-edit — generation 1 commits then exits nonzero; the worktree is
# recovered (reset --hard + clean) and generation 2 succeeds. If recovery were
# skipped, the crashed edit would survive and double the marker on main.
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# T4: merge race — two workers rewrite the same line; one merge wins, the loser
# gets a merge_failed event (no resolver sub-task in this version).
# ---------------------------------------------------------------------------


@pytest.mark.slow
def test_t4_same_file_race_one_wins_loser_merge_failed(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("FAKE_MODE", "overwrite")
    session_dir = tmp_path / "session"
    repo = session_dir / "repo"
    base = _make_repo(repo, {"hello.txt": "hello\n// replace-me\n"})

    # Both branches start from the fixed base. Whichever merge publishes first
    # wins; the other rebase conflicts on the same line.
    a = _task(
        session_dir,
        repo,
        base,
        "t-a",
        worktree="wt-a",
        branch="wt-a",
        target_file="hello.txt",
        marker="// cambium-a",
        gate="true",
    )
    b = _task(
        session_dir,
        repo,
        base,
        "t-b",
        worktree="wt-b",
        branch="wt-b",
        target_file="hello.txt",
        marker="// cambium-b",
        gate="true",
    )

    result = asyncio.run(run_plan(session_dir, {"tasks": [a, b]}))

    assert result.exit_code != 0
    assert {r.status for r in result.results} == {"succeeded", "failed"}
    winner = next(r for r in result.results if r.status == "succeeded")
    loser = next(r for r in result.results if r.status == "failed")
    assert winner.merge_sha is not None
    assert loser.reason == "merge_failed"

    merged = _show(repo, "main", "hello.txt")
    assert merged.count("// cambium-") == 1
    assert ("// cambium-a" in merged) != ("// cambium-b" in merged)

    events = read_events(session_dir)
    assert len(_kinds(events, "merge_committed")) == 1
    failed = _kinds(events, "merge_failed")
    assert len(failed) == 1
    assert failed[0]["payload"]["merge_error"] in ("NonFastForwardError", "MergeConflictError")


# ---------------------------------------------------------------------------
# T5: garbage stdout is tolerated when the protocol still works; a pure-garbage
# worker is killed and the task fails cleanly on the restart cap.
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# T6: SIGTERM mid-run terminates cleanly and the event store flushes.
# ---------------------------------------------------------------------------


@pytest.mark.slow
def test_t6_sigterm_midrun_clean_shutdown_store_integrity(tmp_path) -> None:
    session_dir = tmp_path / "session"
    repo = session_dir / "repo"
    _make_repo(repo, {"a.txt": "file a\n"})

    plan = {
        "tasks": [
            {
                "task_id": "t-slow",
                "task": "never ready",
                "repo": str(repo),
                "worktree_path": str(session_dir / "wt-slow"),
                "branch": "wt-slow",
                "worker": WORKER,
                "gate": "true",
                "provider_env_keys": ["FAKE_MODE"],
                "resource_thresholds": TEST_RESOURCE_THRESHOLDS,
            }
        ]
    }
    plan_path = tmp_path / "plan.json"
    plan_path.write_text(json.dumps(plan))

    env = dict(os.environ)
    env["FAKE_MODE"] = "noready"
    env["PYTHONPATH"] = str(ROOT / "src")
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "cambium.supervisor",
            "--plan",
            str(plan_path),
            "--session-dir",
            str(session_dir),
        ],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        events_db = session_dir / ".cambium" / "events.db"
        deadline = time.monotonic() + 30
        while True:
            init_seen = False
            if events_db.is_file():
                try:
                    with sqlite3.connect(events_db) as connection:
                        init_seen = (
                            connection.execute(
                                "SELECT 1 FROM events WHERE kind = ? AND task_id = ? LIMIT 1",
                                ("init", "t-slow"),
                            ).fetchone()
                            is not None
                        )
                except sqlite3.OperationalError:
                    pass
            if init_seen:
                break
            if time.monotonic() >= deadline:
                raise AssertionError("supervisor did not emit init event before timeout")
            time.sleep(0.01)

        proc.send_signal(signal.SIGTERM)
        out, err = proc.communicate(timeout=30)
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=30)

    assert proc.returncode == 130, f"returncode={proc.returncode} out={out} err={err}"

    events = read_events(session_dir)  # reopens the DB; integrity must hold
    kinds = [e["kind"] for e in events]
    assert "task_assigned" in kinds
    assert "spawned" in kinds
    assert "init" in kinds
    assert "session_ended" in kinds
    assert kinds[-1] == "session_ended"


@pytest.mark.slow
def test_restart_after_lost_reconciliation_event_does_not_execute_twice(
    tmp_path,
    monkeypatch,
) -> None:
    session_dir = tmp_path / "session"
    repo = session_dir / "repo"
    base = _make_repo(repo, {"a.txt": "file a\n"})
    task_id = "t-lost-reconciliation"
    worker_tree = session_dir / "wt-lost-reconciliation"
    subprocess.run(
        [
            "git",
            "-C",
            str(repo),
            "worktree",
            "add",
            "-b",
            "wt-lost-reconciliation",
            str(worker_tree),
            base,
        ],
        check=True,
        capture_output=True,
    )
    (worker_tree / "precrash.txt").write_text("committed\n")
    subprocess.run(["git", "-C", str(worker_tree), "add", "precrash.txt"], check=True)
    subprocess.run(
        ["git", "-C", str(worker_tree), "commit", "-m", "precrash"],
        check=True,
        capture_output=True,
    )
    task_key = hashlib.sha256(task_id.encode()).hexdigest()[:16]
    staging = session_dir / ".cambium" / "merge-wt" / f"task-{task_key}"
    seq = MergeSequencer(task_id=task_id, session_dir=session_dir)
    staged = seq.prepare_staging(repo, staging, "wt-lost-reconciliation", "main")
    (staging / "recovery-evidence.bin").write_bytes(b"preserve this evidence")
    seq.publish_merge(repo, staged, base)
    plan = {
        "tasks": [
            _task(
                session_dir,
                repo,
                base,
                task_id,
                worktree="wt-lost-reconciliation",
                branch="wt-lost-reconciliation",
                target_file="a.txt",
                marker="// must-never-run",
                gate="grep -q '// must-never-run' a.txt",
            )
        ]
    }
    original_emit = supervisor_module._Runtime.emit

    async def lose_reconciliation(self, kind, **kwargs):
        if kind == "merge_reconciled":
            return None
        return await original_emit(self, kind, **kwargs)

    monkeypatch.setattr(supervisor_module._Runtime, "emit", lose_reconciliation)
    first = asyncio.run(run_plan(session_dir, plan))
    assert first.exit_code == 0
    assert not staging.exists()
    first_events = read_events(session_dir)
    assert not _kinds(first_events, "spawned")
    assert not _kinds(first_events, "merge_reconciled")
    committed = _kinds(first_events, "merge_committed")
    assert len(committed) == 1
    quarantined = _kinds(first_events, "merge_staging_quarantined")
    assert len(quarantined) == 1
    assert committed[0]["seq"] < quarantined[0]["seq"]
    artifact = session_dir / ".cambium" / "quarantine" / quarantined[0]["payload"]["quarantine_id"]
    assert (artifact / "recovery-evidence.bin").read_bytes() == b"preserve this evidence"
    expired = time.time_ns() - 8 * 24 * 60 * 60 * 1_000_000_000
    os.utime(artifact, ns=(expired, expired))
    commits_after_recovery = subprocess.run(
        ["git", "-C", str(repo), "rev-list", "--count", "refs/heads/main"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()

    second = asyncio.run(run_plan(session_dir, plan))
    events = read_events(session_dir)

    assert second.exit_code == 0
    assert second.results[0].merge_sha == staged
    assert not _kinds(events, "spawned")
    assert len(_kinds(events, "merge_committed")) == 1
    assert (
        subprocess.run(
            ["git", "-C", str(repo), "rev-list", "--count", "refs/heads/main"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        == commits_after_recovery
    )
