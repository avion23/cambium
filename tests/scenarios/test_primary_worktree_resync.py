"""Minimal check: primary worktree resync after publish (ponytail: one file)."""

from __future__ import annotations

import asyncio
import subprocess
from pathlib import Path

import pytest

from cambium import supervisor
from cambium.supervisor import run_plan

ROOT = Path(__file__).resolve().parents[2]
WORKER = str(ROOT / "scripts" / "fake_worker.py")
THRESHOLDS = {"mem_available_frac": 0.0, "load1_per_cpu": 1_000_000.0, "disk_free": 0}


def _make_repo(repo: Path) -> str:
    subprocess.run(["git", "init", "-b", "main", str(repo)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "t"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@t"], check=True)
    (repo / "target.txt").write_text("base\n")
    (repo / "keep.txt").write_text("keep\n")
    subprocess.run(["git", "-C", str(repo), "add", "-A"], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo), "commit", "-m", "init"],
        check=True,
        capture_output=True,
    )
    return subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def _task(session_dir: Path, repo: Path, base: str) -> dict:
    return {
        "task_id": "task",
        "task": "edit target.txt",
        "repo": str(repo),
        "worktree_path": str(session_dir / "wt"),
        "branch": "work",
        "worker": WORKER,
        "target_file": "target.txt",
        "marker": "merged-marker",
        "write_marker": True,
        "base_commit": base,
        "provider_env_keys": ["FAKE_MODE"],
        "resource_thresholds": THRESHOLDS,
    }


def test_caller_mutation_after_snapshot_is_preserved_and_reported(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    session_dir = tmp_path / "session-late-mutation"
    repo = session_dir / "repo"
    base = _make_repo(repo)
    original_snapshot = supervisor._Runtime._snapshot_primary_worktree

    async def snapshot_then_mutate(runtime: supervisor._Runtime, target: Path) -> dict | None:
        snapshot = await original_snapshot(runtime, target)
        (target / "keep.txt").write_text("late caller edit\n")
        return snapshot

    monkeypatch.setattr(
        supervisor._Runtime,
        "_snapshot_primary_worktree",
        snapshot_then_mutate,
    )
    events: list[dict] = []

    asyncio.run(
        run_plan(
            session_dir,
            {"tasks": [_task(session_dir, repo, base)]},
            on_event=events.append,
        )
    )

    assert (repo / "keep.txt").read_text() == "late caller edit\n"
    assert (repo / "target.txt").read_text() == "base\n"
    published = subprocess.run(
        ["git", "-C", str(repo), "show", "refs/heads/main:target.txt"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    assert "merged-marker" in published
    stale = [event for event in events if event["kind"] == "main_worktree_stale"]
    assert len(stale) == 1
    assert stale[0]["payload"]["reason"] == "caller_changes_after_snapshot"
    assert "keep.txt" in stale[0]["payload"]["files_changed"]


def test_branch_switch_after_snapshot_preserves_the_new_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    session_dir = tmp_path / "session-branch-switch"
    repo = session_dir / "repo"
    base = _make_repo(repo)
    original_snapshot = supervisor._Runtime._snapshot_primary_worktree

    async def snapshot_then_switch(runtime: supervisor._Runtime, target: Path) -> dict | None:
        snapshot = await original_snapshot(runtime, target)
        subprocess.run(
            ["git", "-C", str(target), "switch", "-c", "caller-branch"],
            check=True,
            capture_output=True,
        )
        return snapshot

    monkeypatch.setattr(
        supervisor._Runtime,
        "_snapshot_primary_worktree",
        snapshot_then_switch,
    )
    events: list[dict] = []

    asyncio.run(
        run_plan(
            session_dir,
            {"tasks": [_task(session_dir, repo, base)]},
            on_event=events.append,
        )
    )

    branch = subprocess.run(
        ["git", "-C", str(repo), "branch", "--show-current"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    assert branch == "caller-branch"
    assert (repo / "target.txt").read_text() == "base\n"
    stale = [event for event in events if event["kind"] == "main_worktree_stale"]
    assert len(stale) == 1
    assert stale[0]["payload"]["reason"] == "branch_changed"
