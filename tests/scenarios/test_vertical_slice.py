"""A successful envelope cannot publish after the real worker exits nonzero."""

from __future__ import annotations

import asyncio
import subprocess
from pathlib import Path

import pytest

from cambium.supervisor import run_session

pytestmark = pytest.mark.slow  # real worker subprocess spawn + real git merge

WORKER = str(Path(__file__).resolve().parents[2] / "scripts" / "fake_worker.py")
MARKER = "// cambium-slice"


def _make_scratch(repo: Path) -> str:
    subprocess.run(["git", "init", "-b", "main", str(repo)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "slice-test"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "slice@test"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "gc.auto", "0"], check=True)
    (repo / "hello.txt").write_text("hello from the vertical slice\n")
    subprocess.run(["git", "-C", str(repo), "add", "hello.txt"], check=True)
    subprocess.run(
        ["git", "-C", str(repo), "commit", "-m", "initial"],
        check=True,
        capture_output=True,
    )
    return subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD"], check=True, capture_output=True, text=True
    ).stdout.strip()


def _spec(session_dir: Path, *, write_marker: bool) -> dict:
    return {
        "task_id": "slice-001",
        "worker": WORKER,
        "scratch_repo": str(session_dir / "scratch"),
        "worktree_path": str(session_dir / "wt"),
        "branch": "wt-slice-001",
        "target_file": "hello.txt",
        "marker": MARKER,
        "write_marker": write_marker,
        "spec": "append the cambium-slice marker line to the target file",
        "provider_env_keys": ["FAKE_MODE"],
    }


def test_worker_nonzero_exit_fails(tmp_path, monkeypatch) -> None:
    # Reviewer case worker_exit5.py: envelope says succeeded, exit_message present,
    # but the worker process exits 5. Must FAIL with the canonical exit code 1.
    monkeypatch.setenv("FAKE_MODE", "exit5")
    session_dir = tmp_path / "session"
    scratch = session_dir / "scratch"
    base = _make_scratch(scratch)
    spec = _spec(session_dir, write_marker=True)

    result = asyncio.run(run_session(session_dir, spec))

    assert result.status == "failed"
    assert result.exit_code == 1  # canonical supervisor verdict
    assert result.worker_exit_code is None  # not retained by the canonical runtime
    assert result.merge_sha is None
    tip = subprocess.run(
        ["git", "-C", str(scratch), "rev-parse", "main"], check=True, capture_output=True, text=True
    ).stdout.strip()
    assert tip == base  # no merge
