"""Worktree publication, salvage, and checkpoint recovery scenarios."""

from __future__ import annotations

import asyncio
import json
import subprocess
import textwrap
import threading
from contextlib import closing
from pathlib import Path

import pytest

from cambium import worker
from cambium.store import EventStore
from cambium.supervisor import WorkerHandle, WorktreeRecoveryError, _Runtime, read_events, run_plan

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


def _checkpoint_worker(path: Path, *, redaction: str | None = None) -> None:
    checkpoint_mutation = {
        "missing": "checkpoint.pop('workspace_hash')",
        "none": "checkpoint['workspace_hash'] = None",
        None: "pass",
    }[redaction]
    path.write_text(
        textwrap.dedent(
            f"""
            import hashlib
            import json
            import os
            import subprocess
            import sys
            from pathlib import Path

            init = json.loads(sys.stdin.readline())
            generation = init['generation']
            print(json.dumps({{'type': 'ready', 'request_id': init['request_id'],
                              'task_id': init['task_id'], 'generation': generation,
                              'proto': 1}}), flush=True)
            run = json.loads(sys.stdin.readline())
            worktree = Path(run['worktree_path'])
            state = worktree / 'state.txt'
            if generation == 1:
                state.write_text('checkpointed\\n', encoding='utf-8')
                diff = subprocess.check_output(
                    ['git', '-c', 'core.hooksPath=/dev/null', 'diff', 'HEAD',
                     '--no-ext-diff', '--no-color'], cwd=worktree)
                checkpoint = {{
                    'schema': 1, 'task': run['task'], 'generation': 1, 'turn': 1,
                    'transcript': [], 'usage': {{}}, 'commits_so_far': [],
                    'workspace_hash': hashlib.sha256(diff).hexdigest(),
                }}
                {checkpoint_mutation}
                checkpoint_dir = (Path(os.environ['CAMBIUM_SESSION_ID']) / '.cambium'
                                  / 'checkpoints' / init['task_id'])
                checkpoint_dir.mkdir(parents=True, exist_ok=True)
                (checkpoint_dir / 'turn-001.json').write_text(
                    json.dumps(checkpoint), encoding='utf-8')
                raise SystemExit(7)
            if init.get('resume') is not None:
                (worktree.parent / 'resume.json').write_text(
                    json.dumps(init['resume']), encoding='utf-8')
                assert state.read_text(encoding='utf-8') == 'checkpointed\\n'
                state.write_text('resumed\\n', encoding='utf-8')
                subprocess.run(['git', 'add', 'state.txt'], cwd=worktree, check=True)
                subprocess.run(['git', 'commit', '-m', 'restart'], cwd=worktree,
                               check=True, capture_output=True)
                sha = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=worktree,
                                              text=True).strip()
                print(json.dumps({{'type': 'result_envelope',
                                  'request_id': run['request_id'],
                                  'task_id': init['task_id'], 'generation': generation,
                                  'status': 'succeeded', 'commits': [sha],
                                  'files_changed': ['state.txt'], 'diff': 'resumed'}}),
                      flush=True)
                print(json.dumps({{'type': 'exit_message', 'task_id': init['task_id'],
                                  'generation': generation, 'reason': 'done'}}), flush=True)
            elif generation == 2:
                assert state.read_text(encoding='utf-8') == 'base\\n'
                raise SystemExit(7)
            """
        ),
        encoding="utf-8",
    )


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


def test_failed_salvage_diff_does_not_reset_dirty_worktree(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    session = tmp_path / "session"
    repo = session / "repo"
    base = _make_repo(repo)
    task = _task(session, repo, base, tmp_path / "unused", "salvage-failure")
    runtime = _Runtime(session, None)
    real_run = subprocess.run

    def fail_diff(args, **kwargs):
        if "diff" in args:
            return subprocess.CompletedProcess(args, 128, b"", b"diff failed")
        return real_run(args, **kwargs)

    async def scenario() -> None:
        await runtime._ensure_worktree(task)
        state = Path(task["worktree_path"]) / "state.txt"
        state.write_text("unpublished work\n", encoding="utf-8")
        monkeypatch.setattr("cambium.supervisor.subprocess.run", fail_diff)
        with pytest.raises(WorktreeRecoveryError):
            await runtime._recover_worktree(task)
        assert state.read_text(encoding="utf-8") == "unpublished work\n"
        assert not (session / "salvage").exists()

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "redaction",
    ["none", "missing"],
    ids=["workspace_hash_none", "workspace_hash_missing"],
)
def test_redacted_checkpoint_salvages_before_failure_prune(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, redaction: str
) -> None:
    session = tmp_path / "session"
    repo = session / "repo"
    base = _make_repo(repo)
    worker = tmp_path / "checkpoint_worker.py"
    _checkpoint_worker(worker, redaction=redaction)
    task_id = f"redacted-{redaction}"
    task = _task(session, repo, base, worker, task_id)
    monkeypatch.setattr("cambium.supervisor.RESTART_BASE_DELAY_S", 0.01)

    result = asyncio.run(run_plan(session, {"tasks": [task]}))

    assert result.exit_code != 0
    task_result = result.results[0]
    assert task_result.status == "failed"
    assert task_result.reason and "max_restarts" in task_result.reason
    salvage_ref = f"salvage/{task_id}/1/workspace.diff"
    assert task_result.salvage_ref == salvage_ref
    salvage_dir = session / salvage_ref.removesuffix("/workspace.diff")
    assert "checkpointed" in (salvage_dir / "workspace.diff").read_text(encoding="utf-8")

    events = read_events(session)
    salvaged = next(event for event in events if event["kind"] == "worktree_salvaged")
    failed = next(event for event in events if event["kind"] == "worker_failed")
    pruned = next(event for event in events if event["kind"] == "worktree_pruned")
    assert salvaged["payload"]["path"] == salvage_ref
    assert salvaged["generation"] == 1
    assert failed["generation"] == 2
    assert salvaged["seq"] < failed["seq"] < pruned["seq"]
    assert not (session / "worktree").exists()


def test_normal_checkpoint_resumes_by_workspace_hash_without_salvage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    session = tmp_path / "session"
    repo = session / "repo"
    base = _make_repo(repo)
    worker = tmp_path / "checkpoint_worker.py"
    _checkpoint_worker(worker)
    task_id = "normal"
    task = _task(session, repo, base, worker, task_id)
    monkeypatch.setattr("cambium.supervisor.RESTART_BASE_DELAY_S", 0.01)

    result = asyncio.run(run_plan(session, {"tasks": [task]}))

    assert result.exit_code == 0
    task_result = result.results[0]
    assert task_result.status == "succeeded"
    assert task_result.restarts == 1
    assert task_result.salvage_ref is None
    resume = json.loads((session / "resume.json").read_text(encoding="utf-8"))
    assert resume == {
        "checkpoint_ref": "normal/turn-001.json",
        "epoch": 1,
        "child_ids": [],
        "child_usage": [],
        "child_results": [],
        "child_results_truncated": False,
        "rejection_feedback": None,
        "workspace_changed": False,
    }
    events = read_events(session)
    assert not any(event["kind"] == "worktree_salvaged" for event in events)
    assert not (session / "salvage").exists()
    assert not (session / "worktree").exists()
