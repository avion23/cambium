"""Primary checkout resync against real Git repositories.

Drives the real ``snapshot_primary_worktree`` / ``resync_primary_worktree`` pair
around a real ref advance of ``refs/heads/main`` (what publish_merge does), with a
minimal host exposing only the git/emit callbacks those functions use.
"""

from __future__ import annotations

import asyncio
import os
import subprocess
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from cambium.supervisor_worktree import resync_primary_worktree, snapshot_primary_worktree


def _git(repo: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", "-C", str(repo), *args], capture_output=True, text=True, check=True
    )
    return result.stdout.strip()


def _host() -> tuple[SimpleNamespace, list[tuple[str, dict[str, Any]]]]:
    events: list[tuple[str, dict[str, Any]]] = []

    async def git(path: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
        return await asyncio.to_thread(
            subprocess.run,
            ["git", "-C", str(path), *args],
            capture_output=True,
            text=True,
            check=check,
        )

    async def git_stdout(path: Path, *args: str, check: bool = True) -> str | None:
        return (await git(path, *args, check=check)).stdout.strip() or None

    async def emit(kind: str, **fields: Any) -> None:
        events.append((kind, fields))

    host = SimpleNamespace(
        git=git, git_stdout=git_stdout, emit=emit, primary_worktree_states={}
    )
    return host, events


def _make_repo(
    repo: Path, gitignore: str = "__pycache__/\n.pytest_cache/\nbuild/\n*.log\n"
) -> str:
    repo.mkdir()
    _git(repo, "init", "-q", "-b", "main")
    _git(repo, "config", "user.email", "test@example.invalid")
    _git(repo, "config", "user.name", "Test")
    (repo / ".gitignore").write_text(gitignore, encoding="utf-8")
    (repo / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-q", "-m", "base")
    return _git(repo, "rev-parse", "HEAD")


def _advance_main_ref_only(
    repo: Path, old: str, files: dict[str, str], remove: tuple[str, ...] = ()
) -> str:
    """Build a child commit of ``old`` in a temp index and move refs/heads/main to it
    without touching the primary checkout (ref-only publication)."""
    new = _commit_on_top(repo, old, files, remove)
    _git(repo, "update-ref", "refs/heads/main", new, old)
    return new


def _commit_on_top(
    repo: Path, parent: str, files: dict[str, str], remove: tuple[str, ...] = ()
) -> str:
    """Create a child commit of ``parent`` through a private index file."""
    index = repo / ".git" / "cambium-test-index"
    env = {**os.environ, "GIT_INDEX_FILE": str(index)}

    def run(*args: str, stdin: str | None = None) -> str:
        return subprocess.run(
            ["git", "-C", str(repo), *args],
            capture_output=True,
            text=True,
            check=True,
            input=stdin,
            env=env,
        ).stdout.strip()

    run("read-tree", parent)
    for path in remove:
        run("rm", "--cached", "-q", path)
    for path, content in files.items():
        blob = run("hash-object", "-w", "--stdin", stdin=content)
        run("update-index", "--add", "--cacheinfo", f"100644,{blob},{path}")
    commit = run("commit-tree", run("write-tree"), "-p", parent, "-m", "advance")
    index.unlink()
    return commit


def _publish_and_resync(
    repo: Path, files: dict[str, str], remove: tuple[str, ...] = ()
) -> tuple[str, str, dict[str, Any], list[tuple[str, dict[str, Any]]]]:
    host, events = _host()
    old = _git(repo, "rev-parse", "HEAD")

    async def run() -> None:
        snapshot = await snapshot_primary_worktree(host, repo)  # type: ignore[arg-type]
        new = _advance_main_ref_only(repo, old, files, remove)
        host.new = new
        await resync_primary_worktree(
            host,  # type: ignore[arg-type]
            repo,
            old,
            new,
            snapshot=snapshot,
            task_id="t1",
            generation=1,
            deferred_observers=[],
        )

    asyncio.run(run())
    return old, host.new, host.primary_worktree_states["t1"], events


def _seed_ignored_caches(repo: Path) -> dict[Path, str]:
    caches = {
        repo / "__pycache__" / "foo.pyc": "compiled",
        repo / ".pytest_cache" / "v" / "cache": "lastfailed",
        # Ignored but not a known cache component: these used to block resync.
        repo / "build" / "lib" / "out.txt": "built",
        repo / "debug.log": "log line",
    }
    for path, content in caches.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
    return caches


def test_ignored_caches_do_not_block_primary_resync(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _make_repo(repo)
    caches = _seed_ignored_caches(repo)

    _old, new, state, events = _publish_and_resync(repo, {"feature.py": "NEW = True\n"})

    assert state["resynced"] is True
    assert state["stale"] is False
    assert not [kind for kind, _ in events if kind == "main_worktree_stale"]
    assert (repo / "feature.py").read_text(encoding="utf-8") == "NEW = True\n"
    assert _git(repo, "rev-parse", "HEAD") == new
    assert _git(repo, "status", "--porcelain") == ""
    for path, content in caches.items():
        assert path.read_text(encoding="utf-8") == content


@pytest.mark.parametrize("change", ["unstaged", "staged", "untracked"])
def test_caller_changes_block_primary_resync(tmp_path: Path, change: str) -> None:
    repo = tmp_path / "repo"
    _make_repo(repo)
    _seed_ignored_caches(repo)
    if change == "unstaged":
        (repo / "app.py").write_text("VALUE = 2\n", encoding="utf-8")
        expected_path = "app.py"
    elif change == "staged":
        (repo / "app.py").write_text("VALUE = 3\n", encoding="utf-8")
        _git(repo, "add", "app.py")
        expected_path = "app.py"
    else:
        (repo / "notes.txt").write_text("mine\n", encoding="utf-8")
        expected_path = "notes.txt"
    before_status = _git(repo, "status", "--porcelain")
    before_app = (repo / "app.py").read_text(encoding="utf-8")

    _old, _new, state, events = _publish_and_resync(repo, {"feature.py": "NEW = True\n"})

    assert state["resynced"] is False
    assert state["stale"] is True
    assert state["reason"] == "caller_changes"
    assert state["dirty_paths"] == [expected_path]
    stale = [fields for kind, fields in events if kind == "main_worktree_stale"]
    assert len(stale) == 1 and stale[0]["reason"] == "caller_changes"
    assert stale[0]["dirty_paths"] == [expected_path]
    assert not (repo / "feature.py").exists()
    assert (repo / "app.py").read_text(encoding="utf-8") == before_app
    # Caller state unchanged apart from the ref-only advance showing up as a
    # reverse-staged delta of feature.py.
    after_status = _git(repo, "status", "--porcelain").splitlines()
    assert [line for line in after_status if "feature.py" not in line] == (
        before_status.splitlines()
    )
    if change == "untracked":
        assert (repo / "notes.txt").read_text(encoding="utf-8") == "mine\n"


def test_git_read_tree_overwrites_colliding_ignored_file(tmp_path: Path) -> None:
    """Pins the Git behavior the collision guard exists for: ``read-tree -m -u``
    exits 0 and replaces an ignored file at a newly tracked path."""
    repo = tmp_path / "repo"
    old = _make_repo(repo, gitignore="local.cfg\n")
    (repo / "local.cfg").write_text("caller config\n", encoding="utf-8")
    new = _advance_main_ref_only(repo, old, {"local.cfg": "tracked = 1\n"})

    result = subprocess.run(
        ["git", "-C", str(repo), "read-tree", "-m", "-u", old, new],
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0
    assert (repo / "local.cfg").read_text(encoding="utf-8") == "tracked = 1\n"


@pytest.mark.parametrize(
    ("ignored_path", "tracked_path", "dirty_path"),
    [
        ("local.cfg", "local.cfg", "local.cfg"),
        ("build/lib/out.txt", "build/lib/out.txt", "build/lib/out.txt"),
        # An ignored file where the new commit needs a directory.
        ("dist", "dist/new.txt", "dist"),
    ],
)
def test_ignored_file_colliding_with_new_tracked_path_is_preserved(
    tmp_path: Path, ignored_path: str, tracked_path: str, dirty_path: str
) -> None:
    repo = tmp_path / "repo"
    _make_repo(repo, gitignore="__pycache__/\n.pytest_cache/\nbuild/\n*.log\nlocal.cfg\ndist\n")
    _seed_ignored_caches(repo)
    target = repo / ignored_path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text("caller config\n", encoding="utf-8")

    _old, _new, state, events = _publish_and_resync(repo, {tracked_path: "tracked = 1\n"})

    assert state["resynced"] is False
    assert state["stale"] is True
    assert state["reason"] == "ignored_path_collision"
    assert state["dirty_paths"] == [dirty_path]
    stale = [fields for kind, fields in events if kind == "main_worktree_stale"]
    assert len(stale) == 1 and stale[0]["reason"] == "ignored_path_collision"
    assert target.read_text(encoding="utf-8") == "caller config\n"
    assert _git(repo, "ls-files", "--", tracked_path) == ""


def test_resync_replaces_tracked_file_with_directory(tmp_path: Path) -> None:
    """A tracked file turning into a directory is a clean resync, not a collision."""
    repo = tmp_path / "repo"
    _make_repo(repo)
    (repo / "pkg").write_text("file\n", encoding="utf-8")
    _git(repo, "add", "pkg")
    _git(repo, "commit", "-q", "-m", "pkg file")

    _old, _new, state, events = _publish_and_resync(repo, {"pkg/inner.py": "inner\n"}, ("pkg",))

    assert state["resynced"] is True
    assert not events
    assert (repo / "pkg" / "inner.py").read_text(encoding="utf-8") == "inner\n"
    assert _git(repo, "status", "--porcelain") == ""


def test_resync_replaces_tracked_directory_with_file(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _make_repo(repo)
    (repo / "pkg").mkdir()
    (repo / "pkg" / "inner.py").write_text("inner\n", encoding="utf-8")
    _git(repo, "add", "pkg")
    _git(repo, "commit", "-q", "-m", "pkg dir")

    _old, _new, state, events = _publish_and_resync(repo, {"pkg": "file\n"}, ("pkg/inner.py",))

    assert state["resynced"] is True
    assert not events
    assert (repo / "pkg").read_text(encoding="utf-8") == "file\n"
    assert _git(repo, "status", "--porcelain") == ""


def test_ignored_file_inside_tracked_directory_becoming_file_blocks_resync(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    _make_repo(repo)
    (repo / "pkg").mkdir()
    (repo / "pkg" / "inner.py").write_text("inner\n", encoding="utf-8")
    _git(repo, "add", "pkg")
    _git(repo, "commit", "-q", "-m", "pkg dir")
    (repo / "pkg" / "debug.log").write_text("keep\n", encoding="utf-8")

    _old, _new, state, _events = _publish_and_resync(
        repo, {"pkg": "file\n"}, ("pkg/inner.py",)
    )

    assert state["reason"] == "ignored_path_collision"
    assert (repo / "pkg" / "debug.log").read_text(encoding="utf-8") == "keep\n"


def test_ignored_symlink_dir_inside_tracked_directory_becoming_file_blocks_resync(
    tmp_path: Path,
) -> None:
    ext = tmp_path / "external_dir"
    ext.mkdir()
    (ext / "secret.txt").write_text("do-not-touch\n", encoding="utf-8")
    repo = tmp_path / "repo"
    _make_repo(repo)
    (repo / ".gitignore").write_text("ignlink\n", encoding="utf-8")
    (repo / "pkg").mkdir()
    (repo / "pkg" / "inner.py").write_text("inner\n", encoding="utf-8")
    _git(repo, "add", ".gitignore", "pkg")
    _git(repo, "commit", "-q", "-m", "pkg dir")
    (repo / "pkg" / "ignlink").symlink_to(ext)

    _old, _new, state, _events = _publish_and_resync(
        repo, {"pkg": "file\n"}, ("pkg/inner.py",)
    )

    assert state["reason"] == "ignored_path_collision"
    assert (repo / "pkg" / "ignlink").is_symlink()
    assert (ext / "secret.txt").read_text(encoding="utf-8") == "do-not-touch\n"
