"""Real Git staging, publication and cleanup contract."""

from __future__ import annotations

import subprocess
from pathlib import Path

from cambium.merge import MergeSequencer


def test_reprepare_publish_and_cleanup(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()

    def git(*args: str) -> str:
        return subprocess.run(
            ["git", *args], cwd=repo, check=True, capture_output=True, text=True
        ).stdout.strip()

    git("init", "-b", "main")
    git("config", "user.name", "Cambium test")
    git("config", "user.email", "test@example.invalid")
    git("config", "commit.gpgsign", "false")
    git("commit", "--allow-empty", "-m", "base")
    git("switch", "-c", "worker")
    (repo / "worker.txt").write_text("worker\n")
    git("add", "worker.txt")
    git("commit", "-m", "worker change")
    worker_tip = git("rev-parse", "HEAD")
    git("switch", "main")
    git("commit", "--allow-empty", "-m", "integration advance")
    base = git("rev-parse", "HEAD")

    sequencer = MergeSequencer("test")
    staging = tmp_path / "staging"
    sequencer.prepare_staging(repo, staging, "worker", base)
    old_ref = sequencer.staging_ref
    old_branch = sequencer.staging_branch
    assert old_ref and old_branch
    tip = sequencer.prepare_staging(repo, staging, "worker", base)
    assert git("for-each-ref", "--format=%(refname)", old_ref, f"refs/heads/{old_branch}") == ""
    ref = sequencer.staging_ref
    branch = sequencer.staging_branch
    assert ref and branch and git("rev-parse", ref) == tip
    sequencer.publish_merge(repo, tip, base)
    assert git("rev-parse", "main") == tip
    assert git("rev-parse", "worker") == worker_tip
    assert git("show", "main:worker.txt") == "worker"
    assert not (repo / "worker.txt").exists()  # publication is ref-only
    sequencer.cleanup_staging(repo)
    assert not staging.exists()
    assert sequencer.staging_ref is sequencer.staging_branch is None
    assert git("for-each-ref", "--format=%(refname)", ref, f"refs/heads/{branch}") == ""
