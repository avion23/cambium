"""Worktree lifecycle, Git history fencing, salvage capture, and orphan reclamation.

Strictly lower-layer module used by :mod:`cambium.supervisor` with zero upward
imports. All runtime callbacks (Git execution, event emission, process termination)
are passed explicitly through :class:`WorktreeHost`.
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import signal
import subprocess
import tempfile
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

from cambium.fencing import (
    is_cache_artifact_path,
    next_generation,
    process_is_alive,
    read_generation,
    write_generation,
)

from .auth import scrub_environment
from .checkpoints import MAX_ENVELOPE_ITEMS, cap_utf8, safe_task_id
from .store import StoreError
from .supervisor_plan import (
    MAX_SALVAGE_BYTES,
    TaskResult,
    WorktreeRecoveryError,
    strip_sensitive_env,
)
from .worker_config import MAX_ENVELOPE_FIELD_CHARS

_SALVAGE_TRUNCATION_MARKER = b"\n... [salvage truncated]\n"
_GIT_OP_MARKERS = (
    "rebase-merge",
    "rebase-apply",
    "MERGE_HEAD",
    "CHERRY_PICK_HEAD",
    "REVERT_HEAD",
    "BISECT_LOG",
    "sequencer",
)
_HISTORY_DEFER_REASONS = frozenset(
    {
        "head_unknown",
        "unaccepted_commit",
        "git_operation",
        "history_unknown",
        "unsafe_history",
    }
)
_ORPHAN_ACTIVE_EVENT_KINDS = frozenset(
    {
        "task_assigned",
        "spawned",
        "init",
        "ready",
        "run_task",
        "heartbeat",
        "timeout",
        "result",
        "exit",
        "worker_failed",
        "task_failed",
        "merge_started",
        "merge_committed",
    }
)


@dataclass(frozen=True, slots=True)
class WorktreeHost:
    """Explicit state and callback boundary between supervisor and worktree ops."""

    session_dir: Path
    store: Any
    handles: dict[str, Any]
    results: dict[str, TaskResult]
    salvage_refs: dict[str, str]
    salvaged_generations: set[tuple[str, int]]
    primary_worktree_states: dict[str, dict[str, Any]]
    session_tasks: list[dict[str, Any]]
    pool: list[Any]
    worktree_lock: asyncio.Lock
    worker_exit_wait_s: float
    emit: Callable[..., Awaitable[None]]
    notify_deferred_observers: Callable[[list[tuple[dict[str, Any], bool]]], Awaitable[None]]
    retain_salvage_ref: Callable[[str, str], None]
    git: Callable[..., Awaitable[subprocess.CompletedProcess[str]]]
    git_stdout: Callable[..., Awaitable[str | None]]
    kill_worker_fn: Callable[[asyncio.subprocess.Process], Awaitable[None]]
    kill_process_groups_fn: Callable[[Path, frozenset[int]], None]


# ---------------------------------------------------------------------------
# Pure porcelain, salvage-file, and process-group helpers
# ---------------------------------------------------------------------------


def status_line_is_fence(line: str) -> bool:
    """Whether a porcelain status line only touches the supervisor's fence dir
    or an incidental cache/build artifact of the agent's tool use.
    """
    if len(line) < 4 or line[2] != " ":
        return False
    if line[:2] not in {"??", "!!"}:
        return False
    path = line[3:].strip()
    if path == ".cambium" or path.startswith(".cambium/"):
        return True
    return is_cache_artifact_path(path)


def porcelain_path(line: str) -> str:
    """Return the path portion of one v1 porcelain status line."""
    if len(line) < 4 or line[2] != " ":
        return ""
    path = line[3:].strip()
    if line[0] in {"R", "C"} and " -> " in path:
        path = path.rsplit(" -> ", 1)[-1]
    return path.strip('"')[:MAX_ENVELOPE_FIELD_CHARS]


def discard_cache_artifacts(worktree: Path, status_lines: Sequence[str]) -> None:
    """Delete only cache paths Git just reported inside ``worktree``."""
    root = worktree.resolve()
    for line in status_lines:
        if len(line) < 4 or line[2] != " " or line[:2] not in {"??", "!!"}:
            continue
        relative = line[3:].strip()
        if not is_cache_artifact_path(relative):
            continue
        target = worktree / relative
        try:
            target.parent.resolve().relative_to(root)
        except (OSError, ValueError):
            continue
        try:
            if target.is_symlink() or target.is_file():
                target.unlink(missing_ok=True)
            elif target.is_dir():
                shutil.rmtree(target)
        except OSError:
            continue


def bounded_salvage_diff(diff: bytes) -> tuple[bytes, bool]:
    """Bound salvage bytes while retaining an explicit clipping marker."""
    if len(diff) <= MAX_SALVAGE_BYTES:
        return diff, False
    keep = max(0, MAX_SALVAGE_BYTES - len(_SALVAGE_TRUNCATION_MARKER))
    return diff[:keep] + _SALVAGE_TRUNCATION_MARKER, True


def write_salvage_artifacts(
    directory: Path,
    diff: bytes,
    metadata: dict[str, Any],
) -> None:
    """Atomically publish one salvage diff and its metadata sidecar."""
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    files = {
        directory / "workspace.diff": diff,
        directory / "salvage.json": (json.dumps(metadata, sort_keys=True) + "\n").encode("utf-8"),
    }
    for target, content in files.items():
        fd, temporary_name = tempfile.mkstemp(
            prefix=f".{target.name}.", suffix=".tmp", dir=directory
        )
        temporary_path = Path(temporary_name)
        published = False
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(content)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary_path, target)
            published = True
        finally:
            if not published:
                try:
                    temporary_path.unlink()
                except FileNotFoundError:
                    pass


async def kill_worker(proc: asyncio.subprocess.Process) -> None:
    """SIGKILL the worker's process group (worker is its own session/group leader)."""
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError, OSError):
        pass


def kill_worktree_process_groups(worktree: Path, skip_groups: frozenset[int] = frozenset()) -> None:
    """Kill process groups whose cwd is inside a tree before removing it."""
    if os.name != "posix":
        return
    root = Path(worktree).resolve()
    own_group = os.getpgrp()
    groups: set[int] = set()
    proc_root = Path("/proc")
    try:
        entries = tuple(proc_root.iterdir())
    except OSError:
        return
    for entry in entries:
        if not entry.name.isdigit():
            continue
        try:
            pid = int(entry.name)
            cwd = Path(os.readlink(entry / "cwd")).resolve()
            if not (cwd == root or cwd.is_relative_to(root)):
                continue
            pgid = os.getpgid(pid)
        except (FileNotFoundError, PermissionError, OSError, ValueError):
            continue
        if pgid != own_group and pgid not in skip_groups:
            groups.add(pgid)
    for pgid in groups:
        try:
            os.killpg(pgid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError, OSError):
            pass


def worktree_processes_remain(
    worktree: Path, skip_groups: frozenset[int] = frozenset()
) -> bool | None:
    """Check whether detached process groups still have cwd inside ``worktree``."""
    if os.name != "posix":
        return None
    proc_root = Path("/proc")
    try:
        entries = tuple(proc_root.iterdir())
    except OSError:
        return None
    own_group = os.getpgrp()
    for entry in entries:
        if not entry.name.isdigit():
            continue
        try:
            pid = int(entry.name)
            cwd = Path(os.readlink(entry / "cwd")).resolve()
            if cwd != worktree and not cwd.is_relative_to(worktree):
                continue
            pgid = os.getpgid(pid)
        except (FileNotFoundError, PermissionError, OSError, ValueError):
            continue
        if pgid != own_group and pgid not in skip_groups:
            return True
    return False


def registered_worktree_paths(listing: str) -> set[Path]:
    """Parse ``git worktree list --porcelain -z`` into resolved paths."""
    paths: set[Path] = set()
    for field in listing.split("\0"):
        if field.startswith("worktree "):
            paths.add(Path(field.removeprefix("worktree ")).resolve())
    return paths


def git_sync(path: Path, args: tuple[str, ...], check: bool) -> subprocess.CompletedProcess[str]:
    """Execute one Git command in a scrubbed subprocess environment."""
    result = subprocess.run(
        ["git", "-C", str(path), *args],
        capture_output=True,
        text=True,
        env=strip_sensitive_env(scrub_environment(), worktree=path),
        start_new_session=True,
    )
    if check and result.returncode != 0:
        raise RuntimeError(
            f"git {args[0]} failed (rc={result.returncode}) in {path}: "
            f"{(result.stderr + result.stdout).strip()[:512]}"
        )
    return result


# ---------------------------------------------------------------------------
# Worktree identity, history guards, and salvage capture
# ---------------------------------------------------------------------------


async def git_status(
    git: Callable[..., Awaitable[subprocess.CompletedProcess[str]]],
    path: Path,
    *,
    ignored: bool = False,
) -> subprocess.CompletedProcess[str]:
    args: tuple[str, ...] = ("status", "--porcelain=v1", "--untracked-files=all")
    if ignored:
        args += ("--ignored=matching",)
    return await git(path, *args, check=False)


async def git_commit(
    git_stdout: Callable[..., Awaitable[str | None]], path: Path, ref: str = "HEAD"
) -> str | None:
    return await git_stdout(path, "rev-parse", "--verify", f"{ref}^{{commit}}", check=False)


async def verify_worktree_identity(host: WorktreeHost, spec: Mapping[str, Any]) -> None:
    """Refuse to inspect or destroy a directory Git resolves to another worktree."""
    try:
        repo = Path(spec["repo"]).resolve()
        worktree = Path(spec["worktree_path"]).resolve()
        probes = [
            await host.git(path, "rev-parse", "--path-format=absolute", flag, check=False)
            for path, flag in (
                (worktree, "--show-toplevel"),
                (worktree, "--git-common-dir"),
                (repo, "--git-common-dir"),
            )
        ]
        top_path, worktree_common_path, repo_common_path = (
            Path(probe.stdout.strip()).resolve() for probe in probes
        )
    except (OSError, RuntimeError, ValueError, UnicodeError, subprocess.SubprocessError):
        raise WorktreeRecoveryError(
            f"cannot establish Git identity for worktree directory: {spec['worktree_path']}"
        ) from None
    if any(probe.returncode != 0 for probe in probes):
        raise WorktreeRecoveryError(
            f"cannot establish Git identity for worktree directory: {worktree}"
        )
    if top_path != worktree or worktree_common_path != repo_common_path:
        raise WorktreeRecoveryError(
            f"worktree directory is not registered with the configured repository: {worktree}"
        )


async def probe_worktree_status(
    host: WorktreeHost, spec: Mapping[str, Any]
) -> tuple[bool, bool, bool]:
    """Verify worktree identity and inspect porcelain status.

    Returns ``(identity_verified, status_known, dirty)``.
    """
    worktree = Path(spec["worktree_path"]).resolve()
    identity_verified = False
    try:
        await verify_worktree_identity(host, spec)
        identity_verified = True
        status = await git_status(host.git, worktree, ignored=True)
        status_known = status.returncode == 0
        dirty = status_known and any(
            not status_line_is_fence(line) for line in status.stdout.splitlines()
        )
        return identity_verified, status_known, dirty
    except Exception:
        return identity_verified, False, False


async def _check_active_git_operation(host: WorktreeHost, worktree: Path) -> str | None:
    git_dir_result = await host.git(
        worktree, "rev-parse", "--path-format=absolute", "--git-dir", check=False
    )
    if git_dir_result.returncode != 0 or not git_dir_result.stdout.strip():
        return "history_unknown"
    git_dir = Path(git_dir_result.stdout.strip())
    common_result = await host.git(
        worktree,
        "rev-parse",
        "--path-format=absolute",
        "--git-common-dir",
        check=False,
    )
    if common_result.returncode != 0 or not common_result.stdout.strip():
        return "history_unknown"
    common_dir = Path(common_result.stdout.strip())
    for marker in _GIT_OP_MARKERS:
        result = await host.git(
            worktree,
            "rev-parse",
            "--path-format=absolute",
            "--git-path",
            marker,
            check=False,
        )
        if result.returncode != 0 or not result.stdout.strip():
            return "history_unknown"
        marker_path = Path(result.stdout.strip())
        candidates = (
            (marker_path,)
            if marker_path.is_absolute()
            else (
                marker_path,
                git_dir / marker_path,
                common_dir / marker_path,
                worktree / marker_path,
            )
        )
        if any(path.exists() for path in candidates):
            return "git_operation"
    return None


def _matching_session_spec(
    host: WorktreeHost, branch: str, worktree: Path
) -> dict[str, Any] | None:
    resolved = worktree.resolve()
    return next(
        (
            cast(dict[str, Any], entry["spec"])
            for entry in host.session_tasks
            if isinstance(entry, dict)
            and isinstance(entry.get("spec"), dict)
            and entry["spec"].get("branch") == branch
            and Path(str(entry["spec"].get("worktree_path", ""))).resolve() == resolved
        ),
        None,
    )


async def accepted_publication_matches(
    host: WorktreeHost, repo: Path, task_spec: dict[str, Any], source_head: str
) -> bool:
    """Return whether durable evidence accepts this exact task branch tip."""
    task_id = task_spec.get("task_id")
    branch = task_spec.get("branch")
    if not isinstance(task_id, str) or not isinstance(branch, str) or host.store is None:
        return False
    result = host.results.get(task_id)
    if result is None or result.status != "succeeded" or not result.merge_sha:
        return False
    try:
        events = await asyncio.to_thread(host.store.events_after, 0)
        for event in events:
            if event.get("task_id") != task_id:
                continue
            kind = event.get("kind")
            payload = event.get("payload")
            if not isinstance(payload, dict) or payload.get("new") != result.merge_sha:
                continue
            if kind == "merge_committed":
                matches = payload.get("branch") == branch
            elif kind == "child_integrated":
                matches = payload.get("child_branch") == branch
            else:
                continue
            if not matches or payload.get("source_head") != source_head:
                continue
            if kind == "child_integrated":
                return True
            ancestry = await host.git(
                repo,
                "merge-base",
                "--is-ancestor",
                result.merge_sha,
                "refs/heads/main",
                check=False,
            )
            if ancestry.returncode == 0:
                return True
            if ancestry.returncode != 1:
                return False
        return False
    except (OSError, RuntimeError, StoreError, TypeError, ValueError, subprocess.SubprocessError):
        return False


async def accepted_history_reason(
    host: WorktreeHost,
    repo: Path,
    commits: Sequence[str],
    base_commit: str,
    *,
    base_is_published: bool = True,
) -> str | None:
    """Return why ``commits`` are not all safely accepted onto ``refs/heads/main``."""
    for commit in commits:
        if commit == base_commit and base_is_published:
            continue
        ancestry = await host.git(
            repo, "merge-base", "--is-ancestor", commit, "refs/heads/main", check=False
        )
        if ancestry.returncode == 1:
            return "unaccepted_commit"
        if ancestry.returncode != 0:
            return "history_unknown"
    return None


async def worktree_history_guard(
    host: WorktreeHost,
    repo: Path,
    worktree: Path,
    branch: str,
    base_commit: Any,
    *,
    allow_missing_branch: bool = False,
    base_is_published: bool = True,
) -> str | None:
    """Return why destructive cleanup is unsafe, failing closed on Git errors."""
    if not isinstance(base_commit, str) or not base_commit:
        return "history_unknown"
    try:
        base_result = await host.git(
            repo, "rev-parse", "--verify", f"{base_commit}^{{commit}}", check=False
        )
        if base_result.returncode != 0 or not base_result.stdout.strip():
            return "history_unknown"
        validated_base = base_result.stdout.strip()
        has_worktree = worktree.exists()
        if has_worktree:
            op_reason = await _check_active_git_operation(host, worktree)
            if op_reason is not None:
                return op_reason

        branch_ref = branch if branch.startswith("refs/") else f"refs/heads/{branch}"
        commits: list[str] = []
        if has_worktree:
            head = await host.git(worktree, "rev-parse", "--verify", "HEAD^{commit}", check=False)
            if head.returncode != 0 or not head.stdout.strip():
                return "history_unknown"
            commits.append(head.stdout.strip())
        ref_presence = await host.git(
            repo, "show-ref", "--verify", "--quiet", branch_ref, check=False
        )
        if ref_presence.returncode == 1 and allow_missing_branch:
            if not commits:
                return None
            return await accepted_history_reason(
                host, repo, commits, validated_base, base_is_published=base_is_published
            )
        if ref_presence.returncode != 0:
            return "history_unknown"
        ref = await host.git(repo, "rev-parse", "--verify", f"{branch_ref}^{{commit}}", check=False)
        if ref.returncode != 0 or not ref.stdout.strip():
            return "history_unknown"
        commits.append(ref.stdout.strip())
        task_spec = _matching_session_spec(host, branch, worktree)
        publication_source_head = None
        if has_worktree and len(commits) == 2 and commits[0] == commits[1]:
            publication_source_head = commits[0]
        elif not has_worktree and len(commits) == 1:
            publication_source_head = commits[0]
        if (
            task_spec is not None
            and publication_source_head is not None
            and await accepted_publication_matches(host, repo, task_spec, publication_source_head)
        ):
            return None
        return await accepted_history_reason(
            host, repo, commits, validated_base, base_is_published=base_is_published
        )
    except (OSError, RuntimeError, ValueError, UnicodeError, subprocess.SubprocessError):
        return "history_unknown"


async def git_diff_bytes(host: WorktreeHost, worktree: Path, base_commit: str) -> bytes:
    """Return tracked and untracked non-cache edits for salvage artifacts."""
    result = await asyncio.to_thread(
        subprocess.run,
        [
            "git",
            "-C",
            str(worktree),
            "diff",
            "--no-ext-diff",
            "--no-color",
            "--binary",
            base_commit,
            "--",
        ],
        capture_output=True,
        env=strip_sensitive_env(scrub_environment(), worktree=worktree),
        start_new_session=True,
    )
    if result.returncode != 0:
        raise WorktreeRecoveryError(f"git diff failed during salvage (rc={result.returncode})")
    diffs = [result.stdout]
    untracked = await host.git(
        worktree, "ls-files", "--others", "--exclude-standard", "-z", check=False
    )
    if untracked.returncode != 0:
        raise WorktreeRecoveryError("git ls-files failed during salvage")
    for path in untracked.stdout.split("\0"):
        if not path or status_line_is_fence(f"?? {path}"):
            continue
        added = await asyncio.to_thread(
            subprocess.run,
            [
                "git",
                "diff",
                "--no-index",
                "--no-ext-diff",
                "--no-color",
                "--binary",
                "--",
                "/dev/null",
                path,
            ],
            cwd=worktree,
            capture_output=True,
            env=strip_sensitive_env(scrub_environment(), worktree=worktree),
            start_new_session=True,
        )
        if added.returncode not in {0, 1}:
            raise WorktreeRecoveryError(
                f"git diff failed during untracked salvage (rc={added.returncode})"
            )
        diffs.append(added.stdout)
    return b"".join(diffs)


async def snapshot_primary_worktree(host: WorktreeHost, repo: Path) -> dict[str, Any] | None:
    """Capture caller-owned primary-main state before ref publication."""
    branch = await host.git_stdout(repo, "symbolic-ref", "--quiet", "--short", "HEAD", check=False)
    if branch != "main":
        return None
    status = await git_status(host.git, repo)
    if status.returncode != 0:
        return {"repo": str(repo), "error": "status_failed", "lines": []}
    lines = [line for line in status.stdout.splitlines() if line and not status_line_is_fence(line)]
    return {"repo": str(repo), "error": None, "lines": lines}


async def _check_primary_worktree_clean(
    host: WorktreeHost, repo: Path, old_ref: str
) -> tuple[str | None, list[str]]:
    branch = await host.git_stdout(repo, "symbolic-ref", "--quiet", "--short", "HEAD", check=False)
    if branch != "main":
        return "branch_changed", []
    for args in (
        ("diff", "--no-ext-diff", "--quiet", old_ref, "--"),
        ("diff", "--cached", "--no-ext-diff", "--quiet", old_ref, "--"),
    ):
        result = await host.git(repo, *args, check=False)
        if result.returncode not in (0, 1):
            return "diff_failed", []
        if result.returncode == 1:
            status = await git_status(host.git, repo)
            lines = (
                [
                    line
                    for line in status.stdout.splitlines()
                    if line and not status_line_is_fence(line)
                ]
                if status.returncode == 0
                else []
            )
            return "caller_changes_after_snapshot", lines
    # Gitignored files are not caller changes; only those a resync would
    # overwrite block it (see _ignored_path_collisions).
    untracked = await host.git(
        repo, "ls-files", "--others", "--exclude-standard", "-z", check=False
    )
    if untracked.returncode != 0:
        return "untracked_check_failed", []
    paths = [
        path
        for path in untracked.stdout.split("\0")
        if path and not status_line_is_fence(f"?? {path}")
    ]
    if paths:
        return "caller_changes_after_snapshot", [f"?? {path}" for path in paths]
    return None, []


def _occupied_new_paths(repo: Path, added: Sequence[str], removed: frozenset[str]) -> list[str]:
    """Paths a resync would write over: an untracked entry already at a newly
    tracked path, or a non-directory where it needs a parent directory."""
    occupied: list[str] = []
    for path in added:
        parts = path.split("/")
        for depth in range(1, len(parts) + 1):
            prefix = "/".join(parts[:depth])
            if prefix in removed:
                continue
            target = repo / prefix
            leaf = depth == len(parts)
            if target.is_symlink() or (
                target.exists()
                and (not target.is_dir() or (leaf and not _only_removed(repo, target, removed)))
            ):
                occupied.append(prefix)
                break
    return list(dict.fromkeys(occupied))


def _raise_walk_error(exc: OSError) -> None:
    raise exc


def _only_removed(repo: Path, directory: Path, removed: frozenset[str]) -> bool:
    """Whether every entry under ``directory`` is a tracked path the resync removes."""
    for root, dirs, files in os.walk(directory, onerror=_raise_walk_error):
        keep_dirs: list[str] = []
        for d in dirs:
            entry = Path(root) / d
            if entry.is_symlink():
                if entry.relative_to(repo).as_posix() not in removed:
                    return False
                continue
            keep_dirs.append(d)
        dirs[:] = keep_dirs
        for name in files:
            if (Path(root) / name).relative_to(repo).as_posix() not in removed:
                return False
    return True


async def _ignored_path_collisions(
    host: WorktreeHost, repo: Path, old_ref: str, new_ref: str
) -> tuple[str | None, list[str]]:
    # ``git read-tree -m -u`` treats gitignored files as expendable and
    # silently overwrites one at a newly tracked path. Non-ignored untracked
    # files were already rejected, so anything found here is ignored.
    changed = await host.git(
        repo,
        "diff",
        "--no-ext-diff",
        "--no-renames",
        "--name-status",
        "--diff-filter=AD",
        "-z",
        old_ref,
        new_ref,
        "--",
        check=False,
    )
    if changed.returncode != 0:
        return "diff_failed", []
    fields = changed.stdout.split("\0")
    entries = list(zip(fields[0::2], fields[1::2], strict=False))
    added = [path for status, path in entries if status == "A"]
    removed = frozenset(path for status, path in entries if status == "D")
    collisions = await asyncio.to_thread(_occupied_new_paths, repo, added, removed)
    if collisions:
        return "ignored_path_collision", [f"!! {path}" for path in collisions]
    return None, []


async def resync_primary_worktree(
    host: WorktreeHost,
    repo: Path,
    old_ref: str,
    new_ref: str,
    *,
    snapshot: dict[str, Any] | None,
    task_id: str,
    generation: int,
    deferred_observers: list[tuple[dict[str, Any], bool]],
) -> None:
    """Refresh a clean checked-out ``main`` without touching caller state."""
    if snapshot is None:
        return
    state: dict[str, Any] = {
        "repo": str(repo),
        "stale": False,
        "resynced": False,
        "dirty_paths": [],
    }
    host.primary_worktree_states[task_id] = state

    async def mark_stale(reason: str, lines: Sequence[str] = ()) -> None:
        paths = list(dict.fromkeys(path for line in lines if (path := porcelain_path(line))))[
            :MAX_ENVELOPE_ITEMS
        ]
        summary = cap_utf8(
            "main worktree is stale after publishing "
            f"refs/heads/main {old_ref[:12]} -> {new_ref[:12]}; "
            "caller-owned edits were preserved"
            + (f" ({'; '.join(lines[:MAX_ENVELOPE_ITEMS])})" if lines else ""),
            MAX_ENVELOPE_FIELD_CHARS,
        )
        state.update({"stale": True, "reason": reason, "dirty_paths": paths, "summary": summary})
        await host.emit(
            "main_worktree_stale",
            task_id=task_id,
            repo=str(repo),
            old=old_ref,
            new=new_ref,
            reason=reason,
            dirty=True,
            dirty_paths=paths,
            files_changed=paths,
            summary=summary,
            generation=generation,
            _deferred_observers=deferred_observers,
        )

    try:
        if snapshot.get("error") is not None:
            await mark_stale(str(snapshot["error"]))
            return
        initial_lines = snapshot.get("lines")
        if isinstance(initial_lines, list) and initial_lines:
            await mark_stale("caller_changes", initial_lines)
            return
        stale_reason, stale_lines = await _check_primary_worktree_clean(host, repo, old_ref)
        if stale_reason is None:
            stale_reason, stale_lines = await _ignored_path_collisions(host, repo, old_ref, new_ref)
        if stale_reason is not None:
            await mark_stale(stale_reason, stale_lines)
            return
        refreshed = await host.git(repo, "read-tree", "-m", "-u", old_ref, new_ref, check=False)
        if refreshed.returncode != 0:
            await mark_stale("read_tree_failed")
            return
        state["resynced"] = True
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError):
        await mark_stale("resync_failed")


async def salvage_worktree(
    host: WorktreeHost,
    spec: dict[str, Any],
    *,
    generation: int | None = None,
    deferred_observers: list[tuple[dict[str, Any], bool]] | None = None,
    include_empty: bool = False,
) -> str | None:
    """Capture a dirty worktree before recovery or terminal cleanup."""
    task_id = spec["task_id"]
    worktree = Path(spec["worktree_path"]).resolve()
    if generation is None:
        handle = host.handles.get(task_id)
        generation = handle.generation if handle is not None else read_generation(worktree)
    generation = generation or 1
    key = (task_id, generation)
    existing = host.salvage_refs.get(task_id)
    if key in host.salvaged_generations:
        return existing
    if not worktree.is_dir():
        return None
    await verify_worktree_identity(host, spec)
    salvage_ref = default_salvage_ref(task_id, generation)
    directory = host.session_dir.resolve() / Path(salvage_ref).parent
    status = await git_status(host.git, worktree, ignored=True)
    if status.returncode != 0:
        return None
    dirty = any(not status_line_is_fence(line) for line in status.stdout.splitlines())
    base_commit = spec.get("base_commit")
    base = base_commit if isinstance(base_commit, str) and base_commit else "HEAD"
    diff = await git_diff_bytes(host, worktree, base)
    if not dirty and not diff and not include_empty:
        return None
    changed = await host.git(
        worktree,
        "diff",
        "--name-only",
        "--no-ext-diff",
        "-z",
        base,
        "--",
        check=False,
    )
    paths = set(changed.stdout.split("\0")) if changed.returncode == 0 else set()
    paths.update(
        path
        for line in status.stdout.splitlines()
        if (path := porcelain_path(line)) and not status_line_is_fence(line)
    )
    files_changed = [
        cap_utf8(path, MAX_ENVELOPE_FIELD_CHARS)
        for path in sorted(paths)
        if path and not status_line_is_fence(f"?? {path}")
    ][:MAX_ENVELOPE_ITEMS]
    bounded, truncated = bounded_salvage_diff(diff)
    metadata = {
        "task_id": task_id,
        "generation": generation,
        "base_commit": base,
        "branch": spec["branch"],
        "captured_at": time.time(),
        "truncated": truncated,
        "complete_work_retained": False,
        "worktree_path": spec["worktree_path"],
        "files_changed": files_changed,
    }
    await asyncio.to_thread(write_salvage_artifacts, directory, bounded, metadata)
    host.salvaged_generations.add(key)
    host.retain_salvage_ref(task_id, salvage_ref)
    await host.emit(
        "worktree_salvaged",
        task_id=task_id,
        generation=generation,
        path=salvage_ref,
        bytes=len(bounded),
        _deferred_observers=deferred_observers,
    )
    return salvage_ref


def default_salvage_ref(task_id: str, salvage_generation: int) -> str:
    """Return the canonical relative path for a task generation's salvage diff."""
    return (
        Path("salvage") / safe_task_id(task_id) / str(salvage_generation) / "workspace.diff"
    ).as_posix()


async def write_deferred_salvage_metadata(
    session_dir: Path,
    spec: Mapping[str, Any],
    salvage_ref: str,
    salvage_generation: int,
) -> None:
    """Publish incomplete-retention metadata alongside any captured salvage preview."""
    salvage_directory = session_dir.resolve() / Path(salvage_ref).parent
    metadata_path = salvage_directory / "salvage.json"
    try:
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    except (OSError, ValueError, UnicodeDecodeError):
        metadata = {}
    if not isinstance(metadata, dict):
        metadata = {}
    metadata["complete_work_retained"] = False
    metadata["worktree_path"] = spec["worktree_path"]
    metadata.setdefault("task_id", spec["task_id"])
    metadata.setdefault("generation", salvage_generation)
    try:
        preview = (salvage_directory / "workspace.diff").read_bytes()
    except OSError:
        preview = b""
    await asyncio.to_thread(write_salvage_artifacts, salvage_directory, preview, metadata)


async def defer_worktree_salvage(
    host: WorktreeHost,
    spec: dict[str, Any],
    *,
    salvage_generation: int,
    reason: str,
    mark_defer_cleanup: bool = False,
    retain_ref: bool = False,
    attempt_salvage: bool = True,
    write_metadata: bool = True,
    deferred_observers: list[tuple[dict[str, Any], bool]] | None = None,
) -> str:
    """Best-effort salvage preview + deferred-cleanup metadata + durable event."""
    task_id = spec["task_id"]
    if mark_defer_cleanup:
        spec["_defer_cleanup"] = True
    salvage_ref = default_salvage_ref(task_id, salvage_generation)
    if attempt_salvage:
        try:
            preview_ref = await salvage_worktree(
                host,
                spec,
                generation=salvage_generation,
                deferred_observers=deferred_observers,
            )
            if isinstance(preview_ref, str):
                salvage_ref = preview_ref
        except Exception:
            pass
    if retain_ref:
        host.retain_salvage_ref(task_id, salvage_ref)
    if write_metadata:
        await write_deferred_salvage_metadata(
            host.session_dir, spec, salvage_ref, salvage_generation
        )
    await host.emit(
        "worktree_cleanup_deferred",
        task_id=task_id,
        path=spec["worktree_path"],
        salvage_ref=salvage_ref,
        reason=reason,
        _deferred_observers=deferred_observers,
    )
    return salvage_ref


# ---------------------------------------------------------------------------
# Worktree lifecycle: reuse, ensure, recover, prune, orphan reclaim
# ---------------------------------------------------------------------------


async def reuse_worktree(host: WorktreeHost, spec: dict[str, Any], generation: int) -> int:
    """Advance only the fence for a checkpoint-bound restart."""
    async with host.worktree_lock:
        worktree = Path(spec["worktree_path"]).resolve()
        if not worktree.exists():
            return await ensure_worktree_locked(host, spec, generation)
        persisted_generation = await asyncio.to_thread(next_generation, worktree)
        new_generation = max(persisted_generation, generation)
        await asyncio.to_thread(write_generation, worktree, new_generation)
        return new_generation


async def ensure_worktree(host: WorktreeHost, spec: dict[str, Any]) -> int:
    async with host.worktree_lock:
        return await ensure_worktree_locked(host, spec)


async def _prepare_existing_unregistered_worktree(
    host: WorktreeHost,
    spec: dict[str, Any],
    repo: Path,
    worktree: Path,
    generation: int | None,
) -> int:
    """Validate and remove an unregistered existing directory, or fail closed."""
    salvage_generation = generation or 1
    stale_generation = 0
    identity_verified, status_known, dirty = await probe_worktree_status(host, spec)
    if identity_verified:
        try:
            stale_generation = await asyncio.to_thread(read_generation, worktree)
            salvage_generation = stale_generation or salvage_generation
        except Exception:
            status_known = False

    if not identity_verified or not status_known or dirty:
        reason = "dirty" if identity_verified and status_known else "status_unknown"
        await defer_worktree_salvage(
            host, spec, salvage_generation=salvage_generation, reason=reason
        )
        raise WorktreeRecoveryError(
            f"worktree replacement deferred ({reason}); changes left in {worktree}"
        )

    history_reason = await worktree_history_guard(
        host,
        repo,
        worktree,
        spec["branch"],
        spec["base_commit"],
        allow_missing_branch=True,
        base_is_published=bool(spec.get("_base_is_published", True)),
    )
    if history_reason:
        await defer_worktree_salvage(
            host,
            spec,
            salvage_generation=salvage_generation,
            reason=history_reason,
            mark_defer_cleanup=True,
            retain_ref=True,
            write_metadata=False,
        )
        raise WorktreeRecoveryError(
            f"worktree replacement deferred ({history_reason}); changes left in {worktree}"
        )
    shutil.rmtree(worktree, ignore_errors=True)
    return stale_generation


async def ensure_worktree_locked(
    host: WorktreeHost, spec: dict[str, Any], generation: int | None = None
) -> int:
    """Create or recover one task worktree while ``host.worktree_lock`` is held."""
    repo = Path(spec["repo"]).resolve()
    worktree = Path(spec["worktree_path"]).resolve()
    if worktree == repo:
        raise WorktreeRecoveryError(f"worktree_path must not be the repo itself: {worktree}")
    branch = spec["branch"]
    base = spec["base_commit"]
    if not worktree.exists():
        await host.git(repo, "worktree", "prune", check=False)
    listing = await host.git_stdout(repo, "worktree", "list", "--porcelain", "-z") or ""
    if worktree in registered_worktree_paths(listing):
        return await recover_worktree_locked(host, spec, generation)
    stale_generation = 0
    if worktree.exists():
        stale_generation = await _prepare_existing_unregistered_worktree(
            host, spec, repo, worktree, generation
        )
    await host.git(repo, "worktree", "prune", check=False)
    history_reason = await worktree_history_guard(
        host,
        repo,
        worktree,
        branch,
        base,
        allow_missing_branch=True,
        base_is_published=bool(spec.get("_base_is_published", True)),
    )
    if history_reason:
        spec["_defer_cleanup"] = True
        raise WorktreeRecoveryError(
            f"worktree replacement deferred ({history_reason}); branch was retained"
        )
    await host.git(repo, "branch", "-D", branch, check=False)
    result = await host.git(repo, "worktree", "add", "-b", branch, str(worktree), base, check=False)
    if result.returncode != 0:
        raise RuntimeError(
            f"worktree add for {branch} failed: {(result.stderr + result.stdout).strip()[:512]}"
        )
    initial_generation = max(generation or 1, stale_generation + 1, 1)
    await asyncio.to_thread(write_generation, worktree, initial_generation)
    return initial_generation


async def recover_worktree(
    host: WorktreeHost, spec: dict[str, Any], generation: int | None = None
) -> int:
    async with host.worktree_lock:
        return await recover_worktree_locked(host, spec, generation)


async def _quiesce_worktree_writers(
    host: WorktreeHost, spec: Mapping[str, Any], worktree: Path
) -> bool:
    """Terminate the worker and detached process groups with cwd in ``worktree``."""
    quiescent = True
    handle = host.handles.get(spec["task_id"])
    if handle is not None and handle.proc is not None:
        await host.kill_worker_fn(handle.proc)
        try:
            await asyncio.wait_for(handle.proc.wait(), host.worker_exit_wait_s)
        except (TimeoutError, ProcessLookupError, OSError):
            quiescent = False

    pooled_pgids = frozenset(
        entry.proc.pid
        for entry in host.pool
        if entry.proc.returncode is None
        and (handle is None or handle.proc is None or entry.proc.pid != handle.proc.pid)
    )
    try:
        await asyncio.to_thread(host.kill_process_groups_fn, worktree, pooled_pgids)
    except Exception:
        quiescent = False

    if not quiescent:
        return False
    deadline = asyncio.get_running_loop().time() + host.worker_exit_wait_s
    while True:
        try:
            remaining = await asyncio.to_thread(worktree_processes_remain, worktree, pooled_pgids)
        except Exception:
            remaining = None
        if remaining is None:
            return False
        if not remaining:
            return True
        if asyncio.get_running_loop().time() >= deadline:
            return False
        await asyncio.sleep(0.01)


async def _defer_recovery_error(
    host: WorktreeHost,
    spec: dict[str, Any],
    worktree: Path,
    salvage_generation: int,
    status_known: bool,
    *,
    reason: str | None = None,
) -> None:
    deferred_reason = reason or ("status_unknown" if not status_known else "dirty")
    is_history = deferred_reason in _HISTORY_DEFER_REASONS
    await defer_worktree_salvage(
        host,
        spec,
        salvage_generation=salvage_generation,
        reason=deferred_reason,
        mark_defer_cleanup=is_history,
        retain_ref=is_history,
    )
    raise WorktreeRecoveryError(
        f"worktree recovery deferred ({deferred_reason}); changes left in {worktree}"
    )


async def recover_worktree_locked(
    host: WorktreeHost, spec: dict[str, Any], generation: int | None = None
) -> int:
    """Worktree recovery before a respawn (arch §7.5): reset + clean."""
    repo = Path(spec["repo"]).resolve()
    worktree = Path(spec["worktree_path"]).resolve()
    if worktree == repo:
        raise WorktreeRecoveryError(f"worktree_path must not be the repo itself: {worktree}")
    await host.git(repo, "worktree", "prune", check=False)
    if not worktree.exists():
        return await ensure_worktree_locked(host, spec, generation)

    salvage_generation = read_generation(worktree) or generation or 1
    base_is_published = bool(spec.get("_base_is_published", True))
    _identity, status_known, dirty = await probe_worktree_status(host, spec)

    async def require_accepted_history(known: bool) -> None:
        reason = await worktree_history_guard(
            host,
            repo,
            worktree,
            spec["branch"],
            spec["base_commit"],
            base_is_published=base_is_published,
        )
        if reason:
            await _defer_recovery_error(
                host, spec, worktree, salvage_generation, known, reason=reason
            )

    await require_accepted_history(status_known)
    if not status_known or dirty:
        await _defer_recovery_error(host, spec, worktree, salvage_generation, status_known)

    try:
        persisted_generation = await asyncio.to_thread(next_generation, worktree)
        new_generation = max(persisted_generation, generation or 0)
        await asyncio.to_thread(write_generation, worktree, new_generation)
    except (OSError, RuntimeError, ValueError):
        await _defer_recovery_error(
            host, spec, worktree, salvage_generation, False, reason="status_unknown"
        )

    quiescent = await _quiesce_worktree_writers(host, spec, worktree)
    await require_accepted_history(status_known and quiescent)

    _final_identity, final_status_known, final_dirty = await probe_worktree_status(host, spec)
    if not final_status_known or final_dirty or not quiescent:
        await _defer_recovery_error(
            host, spec, worktree, salvage_generation, final_status_known and quiescent
        )

    await require_accepted_history(final_status_known and quiescent)

    for args in (
        ("reset", "--hard", spec["base_commit"]),
        ("clean", "-fd", "-e", ".cambium/"),
    ):
        result = await host.git(worktree, *args, check=False)
        if result.returncode != 0:
            detail = (result.stderr + result.stdout).strip()[:512]
            raise WorktreeRecoveryError(
                f"git {args[0]} failed during recovery (rc={result.returncode}) "
                f"in {worktree}: {detail}"
            )
    await host.emit(
        "recover",
        task_id=spec["task_id"],
        generation=new_generation,
        base_commit=spec["base_commit"],
    )
    return new_generation


def _branch_in_use_elsewhere(listing: str, worktree: Path, branch: str) -> bool:
    if branch == "main":
        return False
    branch_ref = f"branch refs/heads/{branch}"
    for block in listing.split("\n\n"):
        lines = block.splitlines()
        path_line = next((line for line in lines if line.startswith("worktree ")), None)
        if path_line is None:
            continue
        registered_path = Path(path_line[len("worktree ") :].strip()).resolve()
        if registered_path != worktree and branch_ref in lines:
            return True
    return False


async def _emit_cleanup_deferred(
    host: WorktreeHost,
    task_id: str,
    reason: str,
    deferred: list[tuple[dict[str, Any], bool]],
) -> None:
    await host.emit(
        "worktree_cleanup_deferred",
        task_id=task_id,
        reason=reason,
        _deferred_observers=deferred,
    )


async def _invalidate_worktree_fence(
    host: WorktreeHost,
    task_id: str,
    worktree: Path,
    deferred: list[tuple[dict[str, Any], bool]],
) -> bool:
    try:
        await asyncio.to_thread(next_generation, worktree)
        return True
    except (OSError, RuntimeError, ValueError):
        await _emit_cleanup_deferred(host, task_id, "generation_invalidation_failed", deferred)
        return False


async def _restore_worktree_for_branch(
    host: WorktreeHost, repo: Path, worktree: Path, branch: str
) -> bool:
    restored = await host.git(repo, "worktree", "add", str(worktree), branch, check=False)
    if restored.returncode != 0:
        restored = await host.git(
            repo, "worktree", "add", "--detach", str(worktree), branch, check=False
        )
    return restored.returncode == 0


async def _handle_force_dirty_prune(
    host: WorktreeHost,
    spec: dict[str, Any],
    salvage_generation: int,
    deferred: list[tuple[dict[str, Any], bool]],
) -> None:
    task_id = spec["task_id"]
    expected_ref = default_salvage_ref(task_id, salvage_generation)
    try:
        salvage_ref = await salvage_worktree(
            host, spec, generation=salvage_generation, deferred_observers=deferred
        )
        if not isinstance(salvage_ref, str):
            salvage_ref = expected_ref
        await write_deferred_salvage_metadata(
            host.session_dir, spec, salvage_ref, salvage_generation
        )
    except (OSError, RuntimeError, TypeError, ValueError, subprocess.SubprocessError):
        salvage_ref, reason = expected_ref, "salvage_failed"
    else:
        reason = "dirty"
    await host.emit(
        "worktree_cleanup_deferred",
        task_id=task_id,
        path=spec["worktree_path"],
        salvage_ref=salvage_ref,
        reason=reason,
        _deferred_observers=deferred,
    )


async def _preflight_prune_registration(
    host: WorktreeHost,
    spec: Mapping[str, Any],
    repo: Path,
    worktree: Path,
    branch: str,
    deferred: list[tuple[dict[str, Any], bool]],
) -> bool:
    task_id = spec["task_id"]
    listing = await host.git(repo, "worktree", "list", "--porcelain", check=False)
    if listing.returncode != 0:
        await _emit_cleanup_deferred(host, task_id, "list_failed", deferred)
        return False
    registered = any(
        line.startswith("worktree ")
        and Path(line[len("worktree ") :].strip()).resolve() == worktree
        for line in listing.stdout.splitlines()
    )
    if not registered:
        return False
    await host.git(repo, "worktree", "prune", check=False)
    if worktree == repo:
        reason = "repo_path"
    elif _branch_in_use_elsewhere(listing.stdout, worktree, branch):
        reason = "branch_in_use"
    else:
        return True
    await _emit_cleanup_deferred(host, task_id, reason, deferred)
    return False


async def _terminate_task_processes_for_prune(
    host: WorktreeHost, task_id: str, worktree: Path
) -> None:
    handle = host.handles.get(task_id)
    if handle is not None and handle.proc is not None:
        await host.kill_worker_fn(handle.proc)
        try:
            await handle.proc.wait()
        except (ProcessLookupError, OSError):
            pass
    pooled_pgids = frozenset(entry.proc.pid for entry in host.pool if entry.proc.returncode is None)
    await asyncio.to_thread(host.kill_process_groups_fn, worktree, pooled_pgids)


async def _remove_worktree_and_branch(
    host: WorktreeHost,
    spec: dict[str, Any],
    repo: Path,
    worktree: Path,
    branch: str,
    *,
    force: bool,
    status_lines: Sequence[str],
    salvage_generation: int,
    deferred: list[tuple[dict[str, Any], bool]],
) -> None:
    task_id = spec["task_id"]
    fence_dir = worktree / ".cambium"
    saved_generation = read_generation(worktree) if fence_dir.is_dir() else 0
    if fence_dir.is_dir():
        shutil.rmtree(fence_dir, ignore_errors=True)
    if not force:
        await asyncio.to_thread(discard_cache_artifacts, worktree, status_lines)
    remove_args = (
        ("worktree", "remove", "--force", str(worktree))
        if force
        else ("worktree", "remove", str(worktree))
    )
    removed = await host.git(repo, *remove_args, check=False)
    if removed.returncode != 0:
        if saved_generation > 0 and worktree.is_dir():
            try:
                await asyncio.to_thread(write_generation, worktree, saved_generation)
            except (OSError, RuntimeError, ValueError):
                pass
        await _emit_cleanup_deferred(host, task_id, "remove_failed", deferred)
        return
    if branch != "main":
        history_reason = await worktree_history_guard(
            host,
            repo,
            worktree,
            branch,
            spec["base_commit"],
            base_is_published=bool(spec.get("_base_is_published", True)),
        )
        if history_reason:
            await _restore_worktree_for_branch(host, repo, worktree, branch)
            await defer_worktree_salvage(
                host,
                spec,
                salvage_generation=salvage_generation,
                reason=history_reason,
                mark_defer_cleanup=True,
                retain_ref=True,
                deferred_observers=deferred,
            )
            return
        deleted = await host.git(repo, "branch", "-D", branch, check=False)
        if deleted.returncode != 0:
            restored_ok = await _restore_worktree_for_branch(host, repo, worktree, branch)
            await host.emit(
                "worktree_cleanup_deferred",
                task_id=task_id,
                reason="branch_delete_failed",
                restored=restored_ok,
                _deferred_observers=deferred,
            )
            return
    await host.git(repo, "worktree", "prune", check=False)
    await host.emit(
        "worktree_pruned",
        task_id=task_id,
        branch=branch,
        _deferred_observers=deferred,
    )


async def _prune_worktree_locked(
    host: WorktreeHost,
    spec: dict[str, Any],
    *,
    force: bool,
    deferred: list[tuple[dict[str, Any], bool]],
) -> None:
    task_id = spec["task_id"]
    repo = Path(spec["repo"]).resolve()
    worktree = Path(spec["worktree_path"]).resolve()
    branch = spec["branch"]
    if not await _preflight_prune_registration(host, spec, repo, worktree, branch, deferred):
        return

    handle = host.handles.get(task_id)
    cleanup_generation = handle.generation if handle is not None else read_generation(worktree)
    salvage_generation = cleanup_generation or 1
    base_is_published = bool(spec.get("_base_is_published", True))

    async def defer_unpublished_history() -> bool:
        reason = await worktree_history_guard(
            host, repo, worktree, branch, spec["base_commit"], base_is_published=base_is_published
        )
        if reason is None:
            return False
        await defer_worktree_salvage(
            host,
            spec,
            salvage_generation=salvage_generation,
            reason=reason,
            mark_defer_cleanup=True,
            retain_ref=True,
            deferred_observers=deferred,
        )
        return True

    if not force:
        if await defer_unpublished_history():
            return
        await salvage_worktree(
            host, spec, generation=salvage_generation, deferred_observers=deferred
        )
        if await defer_unpublished_history():
            return

    if force and not await _invalidate_worktree_fence(host, task_id, worktree, deferred):
        return
    await _terminate_task_processes_for_prune(host, task_id, worktree)

    status = await git_status(host.git, worktree)
    if status.returncode != 0:
        await _emit_cleanup_deferred(host, task_id, "status_failed", deferred)
        return
    status_lines = status.stdout.splitlines()
    dirty_paths = [line for line in status_lines if not status_line_is_fence(line)]
    if force and dirty_paths:
        await _handle_force_dirty_prune(host, spec, salvage_generation, deferred)
        return
    if not force and (spec.get("_defer_cleanup") is True or dirty_paths):
        await _emit_cleanup_deferred(host, task_id, "dirty", deferred)
        return
    if await defer_unpublished_history():
        return
    if not force and not await _invalidate_worktree_fence(host, task_id, worktree, deferred):
        return
    await _remove_worktree_and_branch(
        host,
        spec,
        repo,
        worktree,
        branch,
        force=force,
        status_lines=status_lines,
        salvage_generation=salvage_generation,
        deferred=deferred,
    )


async def prune_worktree(host: WorktreeHost, spec: dict[str, Any], *, force: bool = False) -> None:
    """Remove a terminal task's worker worktree and branch."""
    deferred: list[tuple[dict[str, Any], bool]] = []
    try:
        async with host.worktree_lock:
            await _prune_worktree_locked(host, spec, force=force, deferred=deferred)
    finally:
        await host.notify_deferred_observers(deferred)


async def _cleanup_unregistered_orphan(
    host: WorktreeHost,
    spec: dict[str, Any],
    worktree: Path,
    salvage_generation: int,
) -> None:
    repo = Path(spec["repo"]).resolve()
    listing = await host.git(repo, "worktree", "list", "--porcelain", check=False)
    if listing.returncode != 0:
        return
    registered = any(
        line.startswith("worktree ")
        and Path(line.removeprefix("worktree ").strip()).resolve() == worktree
        for line in listing.stdout.splitlines()
    )
    if registered:
        return
    identity_verified, status_known, dirty = await probe_worktree_status(host, spec)
    if not identity_verified or not status_known or dirty:
        reason = "dirty" if identity_verified and status_known else "status_unknown"
        await defer_worktree_salvage(
            host, spec, salvage_generation=salvage_generation, reason=reason
        )
        return
    base_is_published = bool(spec.get("_base_is_published", True))

    async def defer_unpublished_history() -> bool:
        reason = await worktree_history_guard(
            host,
            repo,
            worktree,
            spec["branch"],
            spec["base_commit"],
            base_is_published=base_is_published,
        )
        if reason is None:
            return False
        await defer_worktree_salvage(
            host,
            spec,
            salvage_generation=salvage_generation,
            reason=reason,
            mark_defer_cleanup=True,
            retain_ref=True,
        )
        return True

    if await defer_unpublished_history():
        return
    shutil.rmtree(worktree, ignore_errors=True)
    await host.git(repo, "worktree", "prune", check=False)
    if await defer_unpublished_history():
        return
    await host.git(repo, "branch", "-D", spec["branch"], check=False)


def _cleanly_suspended_task_ids(events: Sequence[Mapping[str, Any]]) -> set[str]:
    """Return tasks whose latest durable lifecycle state is a clean pause."""
    pause_reasons = {"compaction", "turn_limit", "token_budget", "wall_clock"}
    clear_kinds = {
        "task_assigned",
        "spawned",
        "worker_failed",
        "task_failed",
        "merge_committed",
        "worktree_pruned",
    }
    suspended: set[str] = set()
    for event in events:
        kind = event.get("kind")
        task_id = event.get("task_id")
        payload = event.get("payload")
        if isinstance(task_id, str):
            if kind in {"compaction_paused", "task_suspended"}:
                suspended.add(task_id)
            elif (
                kind == "result"
                and isinstance(payload, Mapping)
                and payload.get("status") == "suspended"
                and payload.get("response_valid") is not False
                and payload.get("suspension_reason") in pause_reasons
                and isinstance(payload.get("checkpoint_ref"), str)
            ):
                suspended.add(task_id)
            elif kind in clear_kinds:
                suspended.discard(task_id)
        if kind == "session_ended" and isinstance(payload, Mapping):
            results = payload.get("results")
            if isinstance(results, Mapping):
                for tid, status in results.items():
                    if isinstance(tid, str) and status == "succeeded":
                        suspended.discard(tid)
    return suspended


async def _orphan_reclaim_spec(host: WorktreeHost, spec: Mapping[str, Any]) -> dict[str, Any]:
    """Build an isolated copy for orphan cleanup with ``base_commit`` resolved."""
    orphan_spec = dict(spec)
    if orphan_spec.get("base_commit") is None:
        base = await host.git_stdout(
            Path(orphan_spec["repo"]),
            "rev-parse",
            "--verify",
            "refs/heads/main^{commit}",
            check=False,
        )
        if base:
            orphan_spec["base_commit"] = base
    return orphan_spec


async def reclaim_orphaned_worktrees(
    host: WorktreeHost, specs: Sequence[dict[str, Any]], owner_pid: int | None
) -> None:
    """Reclaim worktrees left by a supervisor that died without cleanup."""
    if owner_pid is None or process_is_alive(owner_pid):
        return
    events = await asyncio.to_thread(host.store.events_after, 0)
    suspended_tasks = _cleanly_suspended_task_ids(events)
    last_session_end = max(
        (
            event["seq"]
            for event in events
            if event.get("kind") == "session_ended" and type(event.get("seq")) is int
        ),
        default=0,
    )
    task_events: dict[str, list[dict[str, Any]]] = {}
    for event in events:
        if type(event.get("seq")) is not int or event["seq"] <= last_session_end:
            continue
        task_id = event.get("task_id")
        if isinstance(task_id, str) and event.get("kind") in _ORPHAN_ACTIVE_EVENT_KINDS:
            task_events.setdefault(task_id, []).append(event)

    for spec in specs:
        task_id = spec["task_id"]
        if task_id in suspended_tasks:
            continue
        history = task_events.get(task_id, [])
        worktree = Path(spec["worktree_path"]).resolve()
        if not history and not worktree.exists():
            continue
        ready_events = [
            event
            for event in history
            if event.get("kind") in {"ready", "reuse_ready"}
            and isinstance(event.get("payload", {}).get("pid"), int)
        ]
        worker_pid = ready_events[-1]["payload"]["pid"] if ready_events else None
        generations = [
            event["generation"] for event in history if type(event.get("generation")) is int
        ]
        terminated_seqs = [event["seq"] for event in history if type(event.get("seq")) is int]
        await host.emit(
            "worker_terminated",
            task_id=task_id,
            generation=max(generations, default=None),
            pid=worker_pid,
            supervisor_pid=owner_pid,
            status="terminated",
            reason="orphaned_supervisor",
            terminated_event_seqs=terminated_seqs[-MAX_ENVELOPE_ITEMS:],
            terminated_event_count=len(terminated_seqs),
        )
        orphan_spec = await _orphan_reclaim_spec(host, spec)
        await prune_worktree(host, orphan_spec, force=True)
        if worktree.exists():
            salvage_generation = max(generations, default=1) or 1
            await _cleanup_unregistered_orphan(host, orphan_spec, worktree, salvage_generation)
