"""Unio — serialized, ref-only publication to refs/heads/main.

Stage the worker tip on a separate branch, rebase in a throwaway worktree,
retain the staging SHA before removal, then publish by expected-old CAS.
Reconcile the ref-advance/event crash gap before cleanup. Never rebase the
worker branch in place or publish from a quarantine environment.
"""

from __future__ import annotations

import os
import re
import secrets
import shutil
import signal
import stat
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from hashlib import sha256
from pathlib import Path
from typing import Any, cast

from cambium.process_env import build_subprocess_env

MAIN_REF = "refs/heads/main"
STAGING_REF_PREFIX = "refs/cambium/staging"
DEFAULT_QUARANTINE_MAX_ENTRIES = 15
DEFAULT_QUARANTINE_MAX_BYTES = 1 << 30
DEFAULT_QUARANTINE_RETENTION_NS = 7 * 24 * 60 * 60 * 1_000_000_000
DEFAULT_QUARANTINE_MIN_FREE_BYTES = 1 << 30
CONFLICT_EVIDENCE_MAX_BYTES = 4 * 1024

# git reads an all-zero old-value (like the empty string) as "the ref must not
# exist" — an empty/zero expected_old would silently CREATE refs/heads/main.
ZERO_SHA = "0" * 40
_HEX_OID_RE = re.compile(r"[0-9a-fA-F]{40}(?:[0-9a-fA-F]{24})?\Z")

GIT_OP_MARKER_ARGS = tuple(
    arg
    for name in (
        "rebase-merge",
        "rebase-apply",
        "MERGE_HEAD",
        "CHERRY_PICK_HEAD",
        "REVERT_HEAD",
        "BISECT_LOG",
        "sequencer",
    )
    for arg in ("--git-path", name)
)
UNMERGED_STATUS_PAIRS = frozenset({"DD", "AU", "UD", "UA", "DU", "AA", "UU"})
_QUARANTINE_ENV = "GIT_QUARANTINE_PATH"


class NonFastForwardError(RuntimeError):
    """A publish was rejected: it is not a safe fast-forward of ``refs/heads/main``.

    Raised for every refusal of the publish contract: an empty/zero/missing
    ``expected_old`` (the ``git update-ref`` old-value check that would
    otherwise silently *create* ``main``), ``main`` absent (first publish goes
    through :meth:`create_main`), ``new_tip`` not a descendant of
    ``expected_old``, or the atomic ``update-ref`` refusing because ``main``
    moved between the caller's read of ``expected_old`` and the publish
    (including the concurrent-race lock-file contention on ``main.lock``,
    which git reports as ``cannot lock ref`` / ``File exists``). The
    orchestrator treats the last as "main advanced; re-merge against the new
    main."
    """

    def __init__(
        self,
        *,
        new_tip: str,
        expected_old: str,
        current: str | None = None,
        detail: str = "",
    ) -> None:
        self.new_tip = new_tip
        self.expected_old = expected_old
        self.current = current
        self.detail = detail
        where = current or "unknown"
        display_old = expected_old or "(empty/zero)"
        message = (
            f"non-fast-forward publish of {new_tip}: refs/heads/main is at "
            f"{where} but expected {display_old}"
        )
        if detail:
            message += f" ({detail})"
        super().__init__(message)


class MergeConflictError(RuntimeError):
    """A rebase/merge of the worker branch onto ``base`` hit conflicts.

    The exception carries the bounded evidence needed to publish a useful
    conflict envelope without making callers inspect the staging worktree
    after the failure has been cleaned up.
    """

    def __init__(
        self,
        message: str,
        conflicts: list[str],
        *,
        integration_head: str | None = None,
        diff_evidence: str = "",
        diff_truncated: bool = False,
    ) -> None:
        super().__init__(message)
        self.status = "merge_conflict"
        self.summary = message
        self.conflicts = list(dict.fromkeys(conflicts))
        self.conflicted_files = list(self.conflicts)
        self.integration_head = integration_head
        self.diff_evidence = _bounded_conflict_evidence(diff_evidence)[0]
        self.diff_truncated = diff_truncated or self.diff_evidence != diff_evidence


def _bounded_conflict_evidence(value: str) -> tuple[str, bool]:
    """Cap conflict evidence by UTF-8 bytes, preserving valid text."""
    encoded = value.encode("utf-8", errors="replace")
    if len(encoded) <= CONFLICT_EVIDENCE_MAX_BYTES:
        return value, False
    bounded = encoded[:CONFLICT_EVIDENCE_MAX_BYTES].decode("utf-8", errors="ignore")
    return bounded, True


class QuarantineError(RuntimeError):
    """Publish was attempted from inside a git quarantine environment.

    ``git update-ref`` refuses to run with ``GIT_QUARANTINE_PATH`` set
    ("ref updates forbidden inside quarantine environment"). The caller must
    unset it before handing control to the merge sequencer.
    """


class StagingCleanupError(RuntimeError):
    """A staging tree could not be removed or quarantined safely."""


class GitError(RuntimeError):
    """A git invocation failed to run. Carries the command and output.

    ``result`` is None when git could not even be spawned (e.g. the ``cwd``
    is a file, not a directory); ``cause`` then explains the failure.
    """

    def __init__(
        self,
        cwd: Path,
        args: list[str],
        result: subprocess.CompletedProcess[str] | None = None,
        cause: str = "",
    ) -> None:
        self.cwd = cwd
        self.args = cast(tuple[Any, ...], args)
        self.returncode: int | None = result.returncode if result is not None else None
        self.stdout = result.stdout if result is not None else ""
        self.stderr = result.stderr if result is not None else ""
        message = f"git {args[0]} failed (rc={self.returncode}) in {cwd}"
        if result is not None and result.stderr:
            message += f": {result.stderr.strip()[:512]}"
        if cause:
            message += f": {cause[:512]}"
        super().__init__(message)


def _iter_porcelain_z_records(stdout: str) -> Iterator[tuple[str, str, str | None]]:
    """Yield ``(xy, path, orig_path)`` records from ``git status --porcelain=v1 -z``."""
    tokens = stdout.split("\0")
    idx = 0
    while idx < len(tokens):
        rec = tokens[idx]
        idx += 1
        if len(rec) < 4 or rec[2] != " ":
            continue
        status = rec[:2]
        path = rec[3:]
        orig_path: str | None = None
        if "R" in status or "C" in status:
            if idx < len(tokens):
                orig_path = tokens[idx]
                idx += 1
        yield status, path, orig_path


def run_git(
    cwd: str | Path,
    *args: str,
    check: bool = True,
    env: dict[str, str] | None = None,
    timeout: float | None = 120.0,
) -> subprocess.CompletedProcess[str]:
    """Run Git with the strict subprocess environment; failures raise ``GitError``."""
    trusted_overrides: dict[str, str] = {
        key: env[key]
        for key in ("GIT_EDITOR", "GIT_SEQUENCE_EDITOR")
        if env is not None and key in env
    }
    git_env = build_subprocess_env(worktree=Path(cwd), overrides=trusted_overrides)
    try:
        config_count = int(git_env.get("GIT_CONFIG_COUNT", "0"))
    except ValueError:
        config_count = 0
    git_env[f"GIT_CONFIG_KEY_{config_count}"] = "core.fsmonitor"
    git_env[f"GIT_CONFIG_VALUE_{config_count}"] = "false"
    git_env["GIT_CONFIG_COUNT"] = str(config_count + 1)
    cmd = ["git", *args]
    try:
        proc = subprocess.Popen(
            cmd,
            cwd=str(cwd),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            encoding="utf-8",
            errors="replace",
            env=git_env,
            start_new_session=True,
        )
    except OSError as exc:
        # e.g. the repo path is a file, not a directory (NotADirectoryError)
        raise GitError(Path(cwd), list(args), cause=f"{type(exc).__name__}: {exc}") from exc
    try:
        stdout, stderr = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired as exc:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        stdout, stderr = proc.communicate()
        raise GitError(
            Path(cwd),
            list(args),
            subprocess.CompletedProcess(cmd, proc.returncode, stdout, stderr),
            cause=f"timed out after {timeout}s",
        ) from exc
    result = subprocess.CompletedProcess(cmd, proc.returncode, stdout, stderr)
    if check and result.returncode != 0:
        raise GitError(Path(cwd), list(args), result)
    return result


def _parse_conflicts(rebase_output: str) -> list[str]:
    """Best-effort conflict path extraction from ``git rebase`` output.

    Content conflicts are reported as ``CONFLICT (content): Merge conflict in
    <path>`` — the path is NOT quoted, even when it contains spaces;
    modify/delete conflicts carry the surviving path before ``left in tree.``
    Deduplicated, order preserved.
    """
    paths: list[str] = []
    for line in rebase_output.splitlines():
        stripped = line.strip()
        content = re.search(r"CONFLICT \([^)]*\): Merge conflict in (.+)$", stripped)
        if content:
            paths.append(content.group(1))
            continue
        version = re.search(r"Version \S+ of (.+) left in tree", stripped)
        if version:
            paths.append(version.group(1))
    return list(dict.fromkeys(paths))


class MergeSequencer:
    """Per-session merge sequencer. Holds no global or cross-session state.

    The only instance state is the throwaway-worktree bookkeeping of the most
    recent ``prepare_staging`` call on this instance, so ``cleanup_staging``
    can later remove exactly what this instance created.
    """

    def __init__(
        self,
        task_id: str | None = None,
        *,
        session_dir: Path | None = None,
        quarantine_max_entries: int = DEFAULT_QUARANTINE_MAX_ENTRIES,
        quarantine_max_bytes: int = DEFAULT_QUARANTINE_MAX_BYTES,
        quarantine_retention_ns: int = DEFAULT_QUARANTINE_RETENTION_NS,
        quarantine_min_free_bytes: int = DEFAULT_QUARANTINE_MIN_FREE_BYTES,
        durable_event: Callable[[str, dict[str, Any]], None] | None = None,
    ) -> None:
        self._task_id = task_id
        self._task_key = sha256((task_id or "unknown").encode()).hexdigest()[:16]
        self._session_dir = Path(session_dir).resolve() if session_dir is not None else None
        self._quarantine_max_entries = quarantine_max_entries
        self._quarantine_max_bytes = quarantine_max_bytes
        self._quarantine_retention_ns = quarantine_retention_ns
        self._quarantine_min_free_bytes = quarantine_min_free_bytes
        self._durable_event = durable_event
        self._worktree_path: Path | None = None
        self._staging_branch: str | None = None
        self._staging_ref: str | None = None
        self._events: list[tuple[str, dict[str, Any]]] = []

    def drain_events(self) -> list[tuple[str, dict[str, Any]]]:
        """Return and clear events produced by synchronous git operations."""
        events, self._events = self._events, []
        return events

    @property
    def staging_ref(self) -> str | None:
        return self._staging_ref

    @property
    def staging_branch(self) -> str | None:
        return self._staging_branch

    def _event(self, kind: str, **payload: Any) -> None:
        self._events.append((kind, payload))

    def _secure_directory(self, parent: Path, name: str, root: Path) -> Path:
        candidate = parent / name
        if candidate.is_symlink():
            raise StagingCleanupError("quarantine path contains a symlink")
        candidate.mkdir(mode=0o700, exist_ok=True)
        if candidate.is_symlink():
            raise StagingCleanupError("quarantine path contains a symlink")
        resolved = candidate.resolve(strict=True)
        if not resolved.is_relative_to(root):
            raise StagingCleanupError("quarantine path escapes the session directory")
        os.chmod(resolved, 0o700)
        return resolved

    def _quarantine_root(self) -> Path:
        if self._session_dir is None:
            raise StagingCleanupError("dirty staging requires a session quarantine directory")
        session_root = self._session_dir.resolve(strict=True)
        root = session_root
        for name in (".cambium", "quarantine", "merge"):
            root = self._secure_directory(root, name, session_root)
        return root

    @staticmethod
    def _open_directory(parent_fd: int, name: str) -> int:
        try:
            os.mkdir(name, mode=0o700, dir_fd=parent_fd)
        except FileExistsError:
            pass
        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
        try:
            fd = os.open(name, flags, dir_fd=parent_fd)
        except OSError as exc:
            raise StagingCleanupError("quarantine path contains a symlink") from exc
        os.fchmod(fd, 0o700)
        return fd

    @staticmethod
    def _is_open_child(parent_fd: int, name: str, child_fd: int) -> bool:
        try:
            linked = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
        except OSError:
            return False
        opened = os.fstat(child_fd)
        return stat.S_ISDIR(linked.st_mode) and (linked.st_dev, linked.st_ino) == (
            opened.st_dev,
            opened.st_ino,
        )

    @staticmethod
    def _allocated_bytes(path: Path) -> int:
        """Allocated bytes below path, without following symlinks."""
        total = 0
        pending = [path]
        while pending:
            current = pending.pop()
            info = current.lstat()
            total += info.st_blocks * 512
            if not stat.S_ISDIR(info.st_mode):
                continue
            with os.scandir(current) as entries:
                pending.extend(Path(entry.path) for entry in entries)
        return total

    @staticmethod
    def _use_proc_fd() -> bool:
        return sys.platform.startswith("linux") and Path("/proc/self/fd").is_dir()

    def _anchored_path(self, fd: int, fallback: Path, child: str | None = None) -> Path:
        if self._use_proc_fd():
            base = Path(f"/proc/{os.getpid()}/fd/{fd}")
            return base / child if child is not None else base
        target = fallback / child if child is not None else fallback
        if fallback.is_symlink() or target.is_symlink():
            raise StagingCleanupError("quarantine path contains a symlink")
        try:
            fallback_stat = os.lstat(fallback)
            opened_stat = os.fstat(fd)
        except OSError as exc:
            raise StagingCleanupError("quarantine path changed during worktree move") from exc
        if not stat.S_ISDIR(fallback_stat.st_mode) or not os.path.samestat(
            fallback_stat, opened_stat
        ):
            raise StagingCleanupError("quarantine path changed during worktree move")
        return target

    def _artifact_bytes(self, path: Path) -> int:
        total = self._allocated_bytes(path)
        try:
            git_dir = run_git(
                path, "rev-parse", "--path-format=absolute", "--git-dir"
            ).stdout.strip()
        except GitError:
            return total
        if not git_dir:
            return total
        admin = Path(git_dir)
        if admin.exists() and not admin.is_relative_to(path):
            total += self._allocated_bytes(admin)
        return total

    def _in_progress(self, worktree_path: Path) -> bool:
        result = run_git(worktree_path, "rev-parse", *GIT_OP_MARKER_ARGS, check=False)
        if result.returncode != 0:
            return False
        return any(
            Path(worktree_path, line.strip()).exists()
            for line in result.stdout.splitlines()
            if line.strip()
        )

    def _dirty_reasons(self, worktree_path: Path) -> list[str]:
        status_result = run_git(
            worktree_path,
            "status",
            "--porcelain=v1",
            "--untracked-files=all",
            "--ignored=matching",
            "-z",
            check=False,
        )
        if status_result.returncode != 0:
            raise StagingCleanupError("cannot inspect staging worktree state")
        reasons: set[str] = set()
        for pair, _path, _orig_path in _iter_porcelain_z_records(status_result.stdout):
            if pair == "??":
                reasons.add("untracked")
            elif pair == "!!":
                reasons.add("ignored")
            else:
                if pair[0] != " ":
                    reasons.add("indexed")
                if pair[1] != " ":
                    reasons.add("tracked")
        if self._in_progress(worktree_path):
            reasons.add("in-progress")
        return sorted(reasons)

    @staticmethod
    def _quarantine_entries(root: Path) -> list[Path]:
        return [
            entry
            for task_dir in root.glob("task-[0-9a-f]" + "[0-9a-f]" * 15)
            if task_dir.is_dir() and not task_dir.is_symlink()
            for entry in task_dir.iterdir()
            if entry.is_dir() and not entry.is_symlink()
        ]

    def _registered_paths(self, repo: Path) -> set[Path]:
        result = run_git(repo, "worktree", "list", "--porcelain", "-z")
        return {
            Path(field.removeprefix("worktree ")).resolve()
            for field in result.stdout.split("\0")
            if field.startswith("worktree ")
        }

    def _owning_repo(self, entry: Path) -> Path:
        common_dir = Path(
            run_git(entry, "rev-parse", "--path-format=absolute", "--git-common-dir").stdout.strip()
        ).resolve()
        if not common_dir.is_absolute() or not common_dir.is_dir():
            raise StagingCleanupError("quarantine worktree owner is not a repository")
        if entry.resolve() not in self._registered_paths(common_dir):
            raise StagingCleanupError("quarantine worktree is not registered in its repository")
        return common_dir

    def _staging_branch_for_worktree(self, worktree_path: Path) -> str:
        """Return the staging branch checked out or being rebased in ``worktree_path``."""
        branch = run_git(
            worktree_path, "symbolic-ref", "--quiet", "--short", "HEAD", check=False
        ).stdout.strip()
        if branch:
            return branch
        for marker in ("rebase-merge/head-name", "rebase-apply/head-name"):
            result = run_git(
                worktree_path,
                "rev-parse",
                "--path-format=absolute",
                "--git-path",
                marker,
                check=False,
            )
            if result.returncode != 0 or not result.stdout.strip():
                continue
            head_name_path = Path(result.stdout.strip())
            if not head_name_path.is_file():
                continue
            try:
                raw = head_name_path.read_text(encoding="utf-8", errors="replace").strip()
            except OSError:
                continue
            if raw.startswith("refs/heads/"):
                return raw.removeprefix("refs/heads/")
            if raw:
                return raw
        return ""

    def _rev_parse_optional(self, repo: Path, ref: str | None) -> str | None:
        if not ref:
            return None
        try:
            return self._rev_parse(repo, ref)
        except GitError:
            return None

    def _delete_quarantine_entry(self, entry: Path) -> None:
        common_dir = self._owning_repo(entry)
        branch = self._staging_branch_for_worktree(entry)
        result = run_git(common_dir, "worktree", "remove", "--force", str(entry), check=False)
        if result.returncode != 0:
            raise StagingCleanupError("cannot prune registered quarantine worktree")
        if branch.startswith("cambium-merge/"):
            suffix = branch.removeprefix("cambium-merge/")
            run_git(common_dir, "branch", "-D", branch, check=False)
            run_git(
                common_dir,
                "update-ref",
                "-d",
                f"{STAGING_REF_PREFIX}/{suffix}",
                check=False,
            )

    def _prune_quarantine(
        self,
        *,
        newest: Path | None = None,
        newest_allocated_bytes: int | None = None,
        root: Path | None = None,
    ) -> None:
        root = self._quarantine_root() if root is None else root
        entries = self._quarantine_entries(root)
        if not entries:
            return
        self._event("merge_staging_prune_started", entries=len(entries))
        now = time.time_ns()

        measured = {
            entry: (entry.stat().st_mtime_ns, self._artifact_bytes(entry)) for entry in entries
        }
        newest_entry = newest
        if newest is not None and newest not in measured:
            newest_stat = newest.stat()
            newest_entry = next(
                (entry for entry in entries if os.path.samestat(entry.stat(), newest_stat)), None
            )
        if newest_entry is not None and newest_allocated_bytes is not None:
            measured[newest_entry] = (measured[newest_entry][0], newest_allocated_bytes)
        newest_bytes = measured.get(cast(Path, newest_entry), (0, 0))[1]
        if newest_entry is not None and newest_bytes > self._quarantine_max_bytes:
            raise StagingCleanupError("newest quarantine artifact exceeds the byte cap")

        def over_bounds() -> bool:
            remaining = [item for item in entries if item.exists()]
            return (
                len(remaining) > self._quarantine_max_entries
                or sum(measured[item][1] for item in remaining) > self._quarantine_max_bytes
                or shutil.disk_usage(root).free < self._quarantine_min_free_bytes
            )

        # A fixed retention interval makes every expired entry older than every live one.
        for entry in sorted(entries, key=lambda e: measured[e][0]):
            over = over_bounds()
            if now - measured[entry][0] < self._quarantine_retention_ns and not over:
                break
            if newest_entry is not None and entry == newest_entry:
                continue
            prune_payload = {
                "task": (
                    self._task_id
                    if entry.parent.name.removeprefix("task-") == self._task_key
                    else None
                ),
                "quarantine_id": (Path("merge") / entry.relative_to(root)).as_posix(),
                "entries": 1,
                "allocated_bytes": measured[entry][1],
            }
            self._delete_quarantine_entry(entry)
            self._event("merge_staging_pruned", **prune_payload)
            if self._durable_event is not None:
                self._durable_event("merge_staging_pruned", dict(prune_payload))
        if over_bounds():
            raise StagingCleanupError("quarantine bounds cannot be satisfied")

    def _restore_quarantined_worktree(
        self,
        repo: Path,
        worktree_path: Path,
        destination_name: str,
        task_fd: int,
        source_parent_fd: int,
    ) -> None:
        try:
            os.rename(
                destination_name,
                worktree_path.name,
                src_dir_fd=task_fd,
                dst_dir_fd=source_parent_fd,
            )
        except OSError as exc:
            raise StagingCleanupError(
                "quarantine containment failed and staging could not be restored"
            ) from exc
        repaired = run_git(repo, "worktree", "repair", str(worktree_path), check=False)
        if repaired.returncode != 0:
            raise StagingCleanupError(
                "quarantine containment failed and staging could not be restored"
            )

    def _move_worktree_to_quarantine(
        self,
        *,
        repo: Path,
        worktree_path: Path,
        staging_sha: str,
        destination_name: str,
        task_dir_path: Path,
        task_fd: int,
        source_parent_fd: int,
        flags: int,
        chain: tuple[tuple[int, str, int], ...],
    ) -> tuple[int, int]:
        anchored_destination = self._anchored_path(task_fd, task_dir_path, destination_name)
        result = run_git(
            repo, "worktree", "move", str(worktree_path), str(anchored_destination), check=False
        )
        if result.returncode != 0:
            self._event(
                "merge_staging_cleanup_failed",
                task=self._task_id,
                staging_sha=staging_sha,
                reason="worktree-move-failed",
            )
            raise StagingCleanupError("cannot move dirty staging worktree to quarantine")
        destination_fd = -1
        try:
            if not all(self._is_open_child(*link) for link in chain):
                raise StagingCleanupError("quarantine path changed during worktree move")
            destination_fd = os.open(destination_name, flags, dir_fd=task_fd)
            opened_destination = self._anchored_path(
                destination_fd, task_dir_path / destination_name
            )
            allocated = self._artifact_bytes(opened_destination)
            if not all(self._is_open_child(*link) for link in chain):
                raise StagingCleanupError("quarantine path changed during worktree move")
            return destination_fd, allocated
        except (OSError, RuntimeError):
            if destination_fd >= 0:
                os.close(destination_fd)
            self._restore_quarantined_worktree(
                repo, worktree_path, destination_name, task_fd, source_parent_fd
            )
            raise

    def _clear_staging_state(self) -> None:
        self._worktree_path = None
        self._staging_branch = None
        self._staging_ref = None

    def _quarantine_staging(self, repo: Path, worktree_path: Path, reasons: list[str]) -> Path:
        root = self._quarantine_root()
        task_name = f"task-{self._task_key}"
        destination_name = f"{time.time_ns()}-{secrets.token_hex(8)}"
        staging_sha = self._rev_parse(worktree_path, "HEAD")
        fds: list[int] = []
        try:
            flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
            source_parent_fd = os.open(worktree_path.parent, flags)
            fds.append(source_parent_fd)
            session_fd = os.open(cast(Path, self._session_dir), flags)
            fds.append(session_fd)
            chain: list[tuple[int, str, int]] = []
            parent_fd = session_fd
            for name in (".cambium", "quarantine", "merge", task_name):
                child_fd = self._open_directory(parent_fd, name)
                fds.append(child_fd)
                chain.append((parent_fd, name, child_fd))
                parent_fd = child_fd
            root_fd, task_fd = fds[-2:]
            if not all(self._is_open_child(*link) for link in chain):
                raise StagingCleanupError("quarantine path changed before worktree move")
            task_dir_path = root / task_name
            anchored_destination = self._anchored_path(task_fd, task_dir_path, destination_name)
            anchored_root = self._anchored_path(root_fd, root)

            destination_fd, allocated = self._move_worktree_to_quarantine(
                repo=repo,
                worktree_path=worktree_path,
                staging_sha=staging_sha,
                destination_name=destination_name,
                task_dir_path=task_dir_path,
                task_fd=task_fd,
                source_parent_fd=source_parent_fd,
                flags=flags,
                chain=tuple(chain),
            )
            fds.append(destination_fd)

            destination = root / task_name / destination_name
            relative_id = Path("merge") / task_name / destination_name
            recording_event_index = len(self._events)
            durably_recorded = False

            def containment_failure(message: str, cause: Exception | None = None) -> None:
                if durably_recorded:
                    self._clear_staging_state()
                else:
                    self._restore_quarantined_worktree(
                        repo, worktree_path, destination_name, task_fd, source_parent_fd
                    )
                    del self._events[recording_event_index:]
                error = StagingCleanupError(message)
                if cause is not None:
                    raise error from cause
                raise error

            try:
                destination_info = os.fstat(destination_fd)
                quarantine_payload = {
                    "task": self._task_id,
                    "staging_sha": staging_sha,
                    "quarantine_id": relative_id.as_posix(),
                    "allocated_bytes": allocated,
                    "reason": ",".join(reasons),
                    "expiry": time.time_ns() + self._quarantine_retention_ns,
                    "quarantine_device": destination_info.st_dev,
                    "quarantine_inode": destination_info.st_ino,
                }
                self._event("merge_staging_quarantined", **quarantine_payload)
                if self._durable_event is not None:
                    self._durable_event("merge_staging_quarantined", dict(quarantine_payload))
                    durably_recorded = True
            except (OSError, RuntimeError) as exc:
                if not all(self._is_open_child(*link) for link in chain):
                    containment_failure("quarantine path changed during recording", exc)
                containment_failure("cannot durably record quarantined staging", exc)
            if not all(self._is_open_child(*link) for link in chain):
                containment_failure("quarantine path changed before recording completed")
            try:
                self._prune_quarantine(
                    newest=anchored_destination,
                    newest_allocated_bytes=allocated,
                    root=anchored_root,
                )
            except (OSError, RuntimeError) as exc:
                if not all(self._is_open_child(*link) for link in chain):
                    containment_failure("quarantine path changed during recording", exc)
                if isinstance(exc, StagingCleanupError):
                    self._clear_staging_state()
                raise
            if not all(self._is_open_child(*link) for link in chain):
                containment_failure("quarantine path changed during recording")
            self._clear_staging_state()
            return destination
        finally:
            for fd in reversed(fds):
                os.close(fd)

    # -- git plumbing -------------------------------------------------------

    def _rev_parse(self, cwd: str | Path, rev: str) -> str:
        result = run_git(cwd, "rev-parse", "--verify", f"{rev}^{{commit}}", check=True)
        return result.stdout.strip()

    def _is_registered_worktree(self, repo: Path, worktree_path: Path) -> bool:
        return worktree_path.resolve() in self._registered_paths(repo)

    def _ensure_worker_tip(self, repo: Path, branch: str) -> str:
        """Resolve the worker branch tip, fetching it from origin if not local.

        The worker's commits may live on a remote branch this repo has not
        fetched yet. ``git fetch origin <branch>`` populates the remote-tracking
        ref ``refs/remotes/origin/<branch>`` (never a local
        ``refs/heads/<branch>``), which is then resolved directly.
        """
        if not branch or branch.startswith("-"):
            raise GitError(
                repo,
                ["check-ref-format", "--branch", branch],
                cause=f"invalid branch name: {branch!r}",
            )
        valid = run_git(repo, "check-ref-format", "--branch", branch, check=False)
        if valid.returncode != 0:
            raise GitError(
                repo,
                ["check-ref-format", "--branch", branch],
                valid,
                cause=f"invalid branch name: {branch!r}",
            )
        try:
            return self._rev_parse(repo, f"refs/heads/{branch}")
        except GitError:
            pass
        run_git(
            repo,
            "fetch",
            "--",
            "origin",
            f"refs/heads/{branch}:refs/remotes/origin/{branch}",
            check=False,
        )
        try:
            return self._rev_parse(repo, f"refs/remotes/origin/{branch}")
        except GitError:
            raise GitError(
                repo,
                ["rev-parse", "--verify", f"refs/heads/{branch}"],
                cause=(
                    f"branch {branch!r} is not a local branch and could not be fetched from origin"
                ),
            ) from None

    def _conflicted_paths(self, worktree_path: Path, rebase_output: str) -> list[str]:
        """Unmerged paths from ``--porcelain=v1 -z``, falling back to rebase output.

        ``-z`` emits NUL-separated records with unquoted pathnames, so a path
        containing spaces is reported intact (porcelain v1 without ``-z`` would
        C-quote it as ``UU "my file.txt"``).
        """
        status = run_git(
            worktree_path,
            "status",
            "--porcelain=v1",
            "--untracked-files=no",
            "-z",
            check=False,
        )
        if status.returncode == 0:
            conflicts = [
                path
                for pair, path, _orig_path in _iter_porcelain_z_records(status.stdout)
                if pair in UNMERGED_STATUS_PAIRS and path
            ]
            if conflicts:
                return list(dict.fromkeys(conflicts))
        return _parse_conflicts(rebase_output)

    def _conflict_evidence(self, worktree_path: Path, rebase_output: str) -> tuple[str, bool]:
        """Capture bounded diff evidence while the conflict index still exists."""
        for args in (
            ("diff", "--no-ext-diff", "--no-color", "--binary", "--"),
            ("diff", "--cached", "--no-ext-diff", "--no-color", "--binary", "--"),
        ):
            result = run_git(worktree_path, *args, check=False)
            if result.returncode == 0 and result.stdout:
                return _bounded_conflict_evidence(result.stdout)
        return _bounded_conflict_evidence(rebase_output)

    # -- public contract -----------------------------------------------------

    def prepare_staging(self, repo: Path, worktree_path: Path, branch: str, base: str) -> str:
        """Rebase ``branch`` onto ``base`` in the throwaway worktree.

        Returns the staging tip SHA after making it reachable from
        ``refs/cambium/staging/<id>`` — written BEFORE any worktree removal, so
        the rebase-rewritten commits survive the throwaway worktree's death.

        Raises :class:`MergeConflictError` with the conflicted paths if the
        rebase stops on a conflict; the main ref is never touched.
        """
        repo = Path(repo)
        worktree_path = worktree_path.resolve()
        if worktree_path == repo.resolve():
            raise ValueError(f"throwaway worktree must not be the repo itself: {worktree_path}")

        ident = f"{self._task_key}-{secrets.token_hex(6)}"
        staging_ref = f"{STAGING_REF_PREFIX}/{ident}"
        staging_branch = f"cambium-merge/{ident}"

        base_tip = self._rev_parse(repo, base)
        worker_tip = self._ensure_worker_tip(repo, branch)

        if self._is_registered_worktree(repo, worktree_path):
            existing_branch = self._staging_branch_for_worktree(worktree_path)
            if existing_branch.startswith("cambium-merge/"):
                self._staging_branch = existing_branch
                self._staging_ref = (
                    f"{STAGING_REF_PREFIX}/{existing_branch.removeprefix('cambium-merge/')}"
                )
            reasons = self._dirty_reasons(worktree_path)
            if reasons:
                self._quarantine_staging(repo, worktree_path, reasons)
            else:
                self._remove_clean_staging(repo, worktree_path)
                self._drop_staging_refs(repo)
            self._clear_staging_state()

        # Fresh throwaway worktree on a new staging branch at the worker tip.
        run_git(repo, "update-ref", staging_ref, worker_tip, check=True)
        try:
            run_git(repo, "worktree", "add", "-B", staging_branch, str(worktree_path), worker_tip)
        except GitError:
            run_git(repo, "update-ref", "-d", staging_ref, check=False)
            raise

        self._worktree_path = worktree_path
        self._staging_branch = staging_branch
        self._staging_ref = staging_ref

        rebase = run_git(
            worktree_path,
            "rebase",
            base_tip,
            check=False,
            env={"GIT_EDITOR": "true", "GIT_SEQUENCE_EDITOR": "true"},
        )
        if rebase.returncode != 0:
            conflicts = self._conflicted_paths(worktree_path, rebase.stdout + rebase.stderr)
            diff_evidence, diff_truncated = self._conflict_evidence(
                worktree_path, rebase.stdout + rebase.stderr
            )
            raise MergeConflictError(
                f"rebase of {branch} onto {base_tip} failed; "
                f"conflicted paths: {conflicts or '(none detected)'}",
                conflicts,
                integration_head=base_tip,
                diff_evidence=diff_evidence,
                diff_truncated=diff_truncated,
            )

        staging_tip = self._rev_parse(worktree_path, "HEAD")
        # Capture BEFORE any worktree removal (dangling-commit finding F11).
        run_git(repo, "update-ref", staging_ref, staging_tip, check=True)
        return staging_tip

    def _check_quarantine(self) -> None:
        """Refuse ref-mutating calls made from inside a quarantine environment.

        git treats ``GIT_QUARANTINE_PATH`` as "no ref updates" (finding F5);
        the caller must unset it before handing control to the sequencer.
        """
        if _QUARANTINE_ENV in os.environ:
            raise QuarantineError(
                f"{_QUARANTINE_ENV} is set; git update-ref forbids ref updates inside a "
                "quarantine environment. The caller must unset it before publishing."
            )

    def ensure_staging_clean(self, repo: Path) -> None:
        """Fail closed before publish if staging gained uncommitted state."""
        if self._worktree_path is None:
            raise StagingCleanupError("no staging worktree is prepared")
        reasons = self._dirty_reasons(self._worktree_path)
        if not reasons:
            return
        self._quarantine_staging(Path(repo), self._worktree_path, reasons)
        raise StagingCleanupError("dirty staging was quarantined before publish")

    def _main_exists(self, repo: Path) -> bool:
        result = run_git(repo, "rev-parse", "--verify", MAIN_REF, check=False)
        return result.returncode == 0

    def _is_ancestor(self, repo: Path, ancestor: str, descendant: str) -> bool:
        result = run_git(repo, "merge-base", "--is-ancestor", ancestor, descendant, check=False)
        if result.returncode == 0:
            return True
        if result.returncode == 1:
            return False
        raise GitError(repo, ["merge-base", "--is-ancestor", ancestor, descendant], result)

    def create_main(self, repo: Path, tip: str) -> None:
        """Create main atomically using Git's empty-old "must not exist" primitive."""
        repo = Path(repo)
        self._check_quarantine()
        if self._main_exists(repo):
            current = self._rev_parse(repo, MAIN_REF)
            raise NonFastForwardError(
                new_tip=tip,
                expected_old="(absent)",
                current=current,
                detail=f"{MAIN_REF} already exists; use publish_merge() to advance it",
            )
        self._update_main(repo, self._rev_parse(repo, tip), "")

    def publish_merge(self, repo: Path, new_tip: str, expected_old: str | None) -> None:
        """Advance main by expected-old CAS, after verifying ancestry.

        Reject missing/empty/zero expected_old (which would create main),
        absent main, non-descendants, and concurrent ref changes. No working
        tree or index changes; first publication belongs to create_main().
        """
        repo = Path(repo)
        self._check_quarantine()
        if (
            not isinstance(expected_old, str)
            or _HEX_OID_RE.fullmatch(expected_old) is None
            or expected_old == "0" * len(expected_old)
        ):
            raise NonFastForwardError(
                new_tip=new_tip,
                expected_old=(
                    expected_old
                    if isinstance(expected_old, str) and expected_old
                    else "(empty/zero)"
                ),
                detail=(
                    "expected_old must be a real commit SHA: git reads an empty/"
                    "zero old-value as 'the ref must not exist' and would CREATE "
                    f"{MAIN_REF}; use create_main() for the first publish"
                ),
            )
        if not self._main_exists(repo):
            raise NonFastForwardError(
                new_tip=new_tip,
                expected_old=expected_old,
                detail=f"{MAIN_REF} does not exist; use create_main() for the first publish",
            )
        new_tip_commit = self._rev_parse(repo, new_tip)
        if not self._is_ancestor(repo, expected_old, new_tip_commit):
            raise NonFastForwardError(
                new_tip=new_tip_commit,
                expected_old=expected_old,
                detail=(
                    f"{new_tip_commit} is not a descendant of {expected_old} (no fast-forward)"
                ),
            )

        self._update_main(repo, new_tip_commit, expected_old)

    def _update_main(self, repo: Path, new_tip_commit: str, expected_old: str) -> None:
        result = run_git(repo, "update-ref", MAIN_REF, new_tip_commit, expected_old, check=False)
        if result.returncode == 0:
            return

        detail = (result.stderr + result.stdout).strip()
        if not expected_old:
            if "reference already exists" in detail:
                raise NonFastForwardError(
                    new_tip=new_tip_commit,
                    expected_old="(absent)",
                    detail=f"{MAIN_REF} was created concurrently: {detail[:512]}",
                )
            raise RuntimeError(f"git update-ref {MAIN_REF} failed: {detail[:512]}")
        if "ref updates forbidden inside quarantine environment" in detail:
            raise QuarantineError(
                f"git update-ref was refused by a quarantine environment: {detail[:512]}"
            )
        current: str | None = None
        match = re.search(r"is at ([0-9a-f]{40}(?:[0-9a-f]{24})?) but expected", detail)
        if match:
            current = match.group(1)
        lock_contention = "cannot lock ref" in detail and "File exists" in detail
        if (
            current is not None
            or "reference already exists" in detail
            or "unable to resolve reference" in detail
            or lock_contention
        ):
            raise NonFastForwardError(
                new_tip=new_tip_commit,
                expected_old=expected_old,
                current=current,
                detail=detail[:512],
            )
        raise RuntimeError(f"git update-ref {MAIN_REF} failed: {detail[:512]}")

    def _find_displaced_quarantine(self, device: int, inode: int) -> Path | None:
        assert self._session_dir is not None
        for current, directories, _files in os.walk(
            self._session_dir, topdown=True, followlinks=False
        ):
            safe_directories: list[str] = []
            for name in directories:
                candidate = Path(current) / name
                info = candidate.lstat()
                if stat.S_ISLNK(info.st_mode):
                    continue
                if (info.st_dev, info.st_ino) == (device, inode):
                    return candidate
                safe_directories.append(name)
            directories[:] = safe_directories
        return None

    def _restore_recorded_quarantines(self, events: list[dict[str, Any]]) -> None:
        if self._session_dir is None:
            return
        root = self._quarantine_root()
        identity_pattern = re.compile(r"merge/task-[0-9a-f]{16}/[0-9]+-[0-9a-f]{16}")
        for payload in events:
            quarantine_id = payload.get("quarantine_id")
            device = payload.get("quarantine_device")
            inode = payload.get("quarantine_inode")
            if (
                not isinstance(quarantine_id, str)
                or identity_pattern.fullmatch(quarantine_id) is None
                or not isinstance(device, int)
                or not isinstance(inode, int)
            ):
                continue
            expected = self._session_dir / ".cambium" / "quarantine" / quarantine_id
            if expected.is_symlink():
                raise StagingCleanupError("recorded quarantine path is a symlink")
            if expected.exists():
                info = expected.stat()
                if not stat.S_ISDIR(info.st_mode) or (info.st_dev, info.st_ino) != (device, inode):
                    raise StagingCleanupError("recorded quarantine path has changed identity")
                continue

            displaced = self._find_displaced_quarantine(device, inode)
            if displaced is None:
                task_key = Path(quarantine_id).parts[1].removeprefix("task-")
                allocated_bytes = payload.get("allocated_bytes")
                if not isinstance(allocated_bytes, int) or allocated_bytes < 0:
                    allocated_bytes = 0
                self._event(
                    "merge_staging_pruned",
                    task=self._task_id if task_key == self._task_key else None,
                    quarantine_id=quarantine_id,
                    entries=1,
                    allocated_bytes=allocated_bytes,
                    reason="operator-removed",
                )
                continue

            task_name = Path(quarantine_id).parts[1]
            task_dir = self._secure_directory(root, task_name, root)
            if expected.parent != task_dir:
                raise StagingCleanupError("recorded quarantine path escapes its task directory")
            displaced.rename(expected)
            restored = expected.stat()
            if (restored.st_dev, restored.st_ino) != (device, inode):
                raise StagingCleanupError("restored quarantine path has changed identity")

    def _recovery_payload(
        self, current: str, repo: Path, staging_ref: str | None, reason: str
    ) -> dict[str, Any]:
        return {
            "task": self._task_id,
            "new": current,
            "repo": str(repo),
            "staging_ref": staging_ref,
            "reason": reason,
        }

    def reconcile(
        self,
        repo: Path,
        worktree_path: Path | None = None,
        *,
        scan_quarantine: bool = True,
        quarantine_events: list[dict[str, Any]] | None = None,
    ) -> str | None:
        """Return the current ``refs/heads/main`` SHA, or None if absent."""
        repo = Path(repo)
        reconciled_tip: str | None = None
        reconciled_ref: str | None = None
        if self._session_dir is not None and scan_quarantine:
            self._restore_recorded_quarantines(quarantine_events or [])
            root = self._quarantine_root()
            for entry in self._quarantine_entries(root):
                relative_id = entry.relative_to(self._session_dir / ".cambium" / "quarantine")
                task_key = entry.parent.name.removeprefix("task-")
                try:
                    staging_sha = self._rev_parse(entry, "HEAD")
                except GitError:
                    staging_sha = "unknown"
                self._event(
                    "merge_staging_quarantined",
                    task=self._task_id if task_key == self._task_key else None,
                    staging_sha=staging_sha,
                    quarantine_id=relative_id.as_posix(),
                    allocated_bytes=self._artifact_bytes(entry),
                    reason="startup-reconciled",
                    expiry=entry.stat().st_mtime_ns + self._quarantine_retention_ns,
                )
            self._prune_quarantine()
        try:
            current = self._rev_parse(repo, MAIN_REF)
        except GitError:
            return None
        if worktree_path is not None and self._is_registered_worktree(repo, worktree_path):
            worktree_path = Path(worktree_path).resolve()
            self._worktree_path = worktree_path
            branch = self._staging_branch_for_worktree(worktree_path)
            self._staging_branch = branch or None
            suffix = (
                branch.removeprefix("cambium-merge/") if branch.startswith("cambium-merge/") else ""
            )
            self._staging_ref = f"{STAGING_REF_PREFIX}/{suffix}" if suffix else None
            reasons = self._dirty_reasons(worktree_path)
            if reasons:
                staging_ref = self._staging_ref
                staging_tip = self._rev_parse_optional(repo, staging_ref)
                if staging_tip == current:
                    if self._durable_event is None:
                        raise StagingCleanupError(
                            "dirty recovery requires durable terminal event persistence"
                        )
                    self._durable_event(
                        "merge_committed",
                        self._recovery_payload(current, repo, staging_ref, "recovered-ref-advance"),
                    )
                self._quarantine_staging(repo, worktree_path, reasons)
                if staging_tip == current:
                    self._event(
                        "merge_reconciled",
                        **self._recovery_payload(
                            current, repo, staging_ref, "ref-advanced-before-event"
                        ),
                    )
            elif self._staging_ref is not None:
                reconciled_ref = self._staging_ref
                reconciled_tip = self._rev_parse_optional(repo, reconciled_ref)
        if reconciled_tip == current:
            self._event(
                "merge_committed",
                **self._recovery_payload(current, repo, reconciled_ref, "recovered-ref-advance"),
            )
            self._event(
                "merge_reconciled",
                **self._recovery_payload(
                    current, repo, reconciled_ref, "ref-advanced-before-event"
                ),
            )
        elif self._worktree_path is not None:
            self.cleanup_staging(repo)
        return current

    def _remove_clean_staging(self, repo: Path, worktree_path: Path) -> None:
        if self._dirty_reasons(worktree_path):
            raise StagingCleanupError("refusing to remove dirty staging worktree")
        removed = run_git(repo, "worktree", "remove", str(worktree_path), check=False)
        if removed.returncode != 0:
            raise StagingCleanupError("cannot remove clean staging worktree")

    def _drop_staging_refs(self, repo: Path) -> None:
        failures = [
            label
            for label, command, flag, ref in (
                ("branch", "branch", "-D", self._staging_branch),
                ("ref", "update-ref", "-d", self._staging_ref),
            )
            if ref is not None and run_git(repo, command, flag, ref, check=False).returncode
        ]
        if failures:
            raise StagingCleanupError("cannot remove staging " + " and ".join(failures))

    def cleanup_staging(self, repo: Path) -> None:
        """Remove this instance's throwaway worktree, staging branch, and staging ref.

        Clean trees are removed. Dirty trees are moved intact to the bounded
        session quarantine. No reset, clean, checkout, or abort runs first.
        """
        repo = Path(repo)
        worktree_path = self._worktree_path
        if worktree_path is None:
            return

        try:
            if self._is_registered_worktree(repo, worktree_path):
                reasons = self._dirty_reasons(worktree_path)
                if reasons:
                    self._quarantine_staging(repo, worktree_path, reasons)
                    return
                self._remove_clean_staging(repo, worktree_path)
            self._drop_staging_refs(repo)
        except (OSError, RuntimeError) as exc:
            if not any(kind == "merge_staging_cleanup_failed" for kind, _ in self._events):
                staging_sha = "unknown"
                if worktree_path.exists():
                    try:
                        staging_sha = self._rev_parse(worktree_path, "HEAD")
                    except GitError:
                        pass
                self._event(
                    "merge_staging_cleanup_failed",
                    task=self._task_id,
                    staging_sha=staging_sha,
                    reason=exc.__class__.__name__,
                )
            raise
        else:
            self._clear_staging_state()
