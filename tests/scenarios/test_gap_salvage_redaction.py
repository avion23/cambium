"""Worktree publication, salvage, and checkpoint recovery scenarios."""

from __future__ import annotations

import asyncio
import subprocess
import threading
from contextlib import closing
from pathlib import Path

from cambium import worker
from cambium.store import EventStore
from cambium.supervisor import WorkerHandle, _Runtime

TEST_RESOURCE_THRESHOLDS = {
    "mem_available_frac": 0.0,
    "load1_per_cpu": 1_000_000.0,
    "disk_free": 0,
}


def _make_repo(repo: Path) -> str:
    subprocess.run(["git", "init", "-b", "main", str(repo)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "checkpoint-test"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "checkpoint@test"], check=True)
    (repo / "state.txt").write_text("base\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "state.txt"], check=True)
    subprocess.run(
        ["git", "-C", str(repo), "commit", "-m", "initial"], check=True, capture_output=True
    )
    return subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def _task(session: Path, repo: Path, base: str, worker: Path, task_id: str) -> dict:
    return {
        "task_id": task_id,
        "task": "preserve checkpoint state",
        "repo": str(repo),
        "worktree_path": str(session / "worktree"),
        "branch": task_id,
        "base_commit": base,
        "worker": str(worker),
        "provider_env_keys": [],
        "resource_thresholds": TEST_RESOURCE_THRESHOLDS,
        "heartbeat_interval_s": 0.02,
        "heartbeat_timeout_s": 2.0,
        "ready_timeout_s": 2.0,
        "max_wall_s": 20.0,
        "max_restarts": 1,
    }


def _write_toolchain_artifacts(worktree: Path) -> dict[str, bytes]:
    files = {
        ".python-version": b"3.14\n",
        ".mise/config.toml": '[tools]\npython = "3.14" # café\n'.encode(),
        '.mise/tasks/café "check"\njob': b"#!/bin/sh\necho checked\n",
        ".mise/tasks/input.bin": b"\x00\xff\x80task input\n",
    }
    for name, content in files.items():
        path = worktree / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    for name in (".pytest_cache/state", "src/__pycache__/task.pyc", ".mise/.cache/state"):
        path = worktree / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"generated cache\n")
    return files


def test_toolchain_configuration_is_published_before_cleanup(tmp_path: Path) -> None:
    session = tmp_path / "session"
    repo = session / "repo"
    _make_repo(repo)
    (repo / ".python-version").write_text("3.13\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", ".python-version"], check=True)
    subprocess.run(
        ["git", "-C", str(repo), "commit", "-m", "existing toolchain"],
        check=True,
        capture_output=True,
    )
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    task = _task(session, repo, base, tmp_path / "unused", "toolchain-publication")

    async def scenario() -> None:
        with closing(EventStore(session / "events.sqlite")) as store:
            runtime = _Runtime(session, store)
            generation = await runtime._ensure_worktree(task)
            worktree = Path(task["worktree_path"])
            files = _write_toolchain_artifacts(worktree)
            config = worker._config_from_run({**task, "requires_commit": True})
            outcome = worker._finalize_worktree(
                run={"scratch_repo": str(repo)},
                config=config,
                worktree=worktree,
                generation=generation,
                worker_identity="toolchain-test",
                stop=threading.Event(),
                loop_outcome={"summary": "update toolchain"},
            )
            assert outcome["status"] == "succeeded", outcome
            assert set(outcome["files_changed"]) == set(files)
            assert await runtime._worker_success_integrity(task, worktree) is None
            assert await runtime._merge_task(task, WorkerHandle(task["task_id"], generation))
            await runtime._prune_worktree(task)
            assert not worktree.exists()
            for name, content in files.items():
                assert (
                    subprocess.check_output(["git", "-C", str(repo), "show", f"main:{name}"])
                    == content
                )
            names = (
                subprocess.check_output(
                    ["git", "-C", str(repo), "ls-tree", "-r", "--name-only", "-z", "main"]
                )
                .decode()
                .split("\0")
            )
            assert set(filter(None, names)) == {"state.txt", *files}

    asyncio.run(scenario())


def test_new_toolchain_configuration_is_restorable_after_recovery(tmp_path: Path) -> None:
    session = tmp_path / "session"
    repo = session / "repo"
    base = _make_repo(repo)
    task = _task(session, repo, base, tmp_path / "unused", "toolchain-recovery")
    runtime = _Runtime(session, None)

    async def scenario() -> None:
        await runtime._ensure_worktree(task)
        worktree = Path(task["worktree_path"])
        files = _write_toolchain_artifacts(worktree)
        links = {".mise/tasks/current": 'café "check"\njob', ".mise/tasks/missing": "absent"}
        for name, target in links.items():
            (worktree / name).symlink_to(target)
        (worktree / '.mise/tasks/café "check"\njob').chmod(0o755)
        await runtime._recover_worktree(task)
        assert not (worktree / ".python-version").exists()
        assert not (worktree / ".mise").exists()
        salvage = session / runtime._salvage_refs[task["task_id"]]
        restored = session / "restored"
        subprocess.run(
            ["git", "-C", str(repo), "worktree", "add", "--detach", str(restored), base],
            check=True,
            capture_output=True,
        )
        subprocess.run(
            ["git", "-C", str(restored), "apply", str(salvage)],
            check=True,
            capture_output=True,
        )
        for name, content in files.items():
            assert (restored / name).read_bytes() == content
        for name, target in links.items():
            assert (restored / name).is_symlink()
            assert (restored / name).readlink() == Path(target)
        assert (restored / '.mise/tasks/café "check"\njob').stat().st_mode & 0o111
        restored_files = {
            path.relative_to(restored).as_posix()
            for path in restored.rglob("*")
            if path.is_file() or path.is_symlink()
        }
        assert restored_files == {".git", "state.txt", *files, *links}

    asyncio.run(scenario())
