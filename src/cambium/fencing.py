"""Worktree-local generation fencing.

The generation file is the durable fence for a worker's worktree. Recovery
must call :func:`write_generation` *after* ``git reset --hard`` and
``git clean -fd``: the latter removes an untracked ``.cambium`` directory.
"""

from __future__ import annotations

import errno
import os
import posixpath
import stat
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, cast

from .atomic_file import replace_text

try:
    import fcntl
except ImportError:  # pragma: no cover - exercised on Windows
    fcntl = cast(Any, None)

FENCE_FILE = ".cambium/generation"
GENERATION_LOCK_FILE = ".cambium/.generation.lock"

_CACHE_ARTIFACT_COMPONENTS = frozenset(
    {
        ".pytest_cache",
        "__pycache__",
        ".mypy_cache",
        ".ruff_cache",
        ".tox",
        ".coverage",
        ".cache",
        ".venv",
    }
)


def is_cache_artifact_path(path: str) -> bool:
    """Whether a porcelain status path is an incidental cache/build artifact."""
    if not isinstance(path, str):
        return False
    normalized = posixpath.normpath(path)
    if normalized in {"", ".", ".."} or normalized.startswith(("/", "../")):
        return False
    components = normalized.split("/")
    return normalized.endswith(".pyc") or any(
        component in _CACHE_ARTIFACT_COMPONENTS or component.endswith(".egg-info")
        for component in components
    )


def process_is_alive(pid: int) -> bool:
    """Return whether ``pid`` names a live, non-zombie process.

    Session ownership is persisted across supervisor starts. ``kill(pid, 0)``
    is the portable POSIX probe, while ``/proc/<pid>/stat`` lets Linux callers
    distinguish a zombie (which still accepts signal 0) from a live owner.
    Permission errors mean that a process exists but is not ours to signal.
    """
    if type(pid) is not int or pid <= 0:
        return False
    if os.name == "posix":
        proc_stat = Path("/proc") / str(pid) / "stat"
        try:
            stat = proc_stat.read_text(encoding="utf-8", errors="replace")
            state = stat.rsplit(")", 1)[1].split(maxsplit=1)[0]
        except (FileNotFoundError, PermissionError, OSError, UnicodeError, IndexError):
            state = ""
        if state:
            return state != "Z"
    try:
        os.kill(pid, 0)
    except PermissionError:
        return True
    except (ProcessLookupError, OSError, ValueError):
        return False
    return True


class GenerationConflictError(RuntimeError):
    pass


def _reject_symlink(path: Path, label: str) -> None:
    try:
        info = os.lstat(path)
    except FileNotFoundError:
        return
    if stat.S_ISLNK(info.st_mode):
        raise GenerationConflictError(f"{label} must not be a symlink: {path}")


@contextmanager
def _generation_lock(worktree: Path) -> Iterator[Path]:
    worktree_path = Path(worktree)
    _reject_symlink(worktree_path, "worktree")
    fence_dir = worktree_path / ".cambium"
    _reject_symlink(fence_dir, "fence directory")
    fence_dir.mkdir(parents=True, exist_ok=True)
    _reject_symlink(fence_dir, "fence directory")
    try:
        os.chmod(fence_dir, 0o700)
    except OSError:
        pass
    lock_path = fence_dir / Path(GENERATION_LOCK_FILE).name
    try:
        fd = os.open(
            lock_path,
            os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_CLOEXEC", 0),
            0o600,
        )
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise GenerationConflictError(
                f"generation lock must not be a symlink: {lock_path}"
            ) from exc
        raise
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise GenerationConflictError(f"generation lock must be a regular file: {lock_path}")
        if hasattr(os, "fchmod"):
            try:
                os.fchmod(fd, 0o600)
            except OSError:
                pass
        if fcntl is not None:
            fcntl.flock(fd, fcntl.LOCK_EX)
        try:
            yield fence_dir
        finally:
            if fcntl is not None:
                fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


def _read_generation_path(path: Path) -> int:
    try:
        return _read_generation_strict(path)
    except GenerationConflictError:
        return 0


def _read_generation_strict(path: Path) -> int:
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_CLOEXEC", 0)
    try:
        fd = os.open(path, flags)
    except FileNotFoundError:
        return 0
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise GenerationConflictError(f"generation file must not be a symlink: {path}") from exc
        raise GenerationConflictError(f"cannot read generation file {path}: {exc}") from exc
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise GenerationConflictError(f"generation file must be a regular file: {path}")
        if st.st_size > 128:
            raise GenerationConflictError(f"generation file exceeds 128 bytes: {path}")
        chunks = bytearray()
        while len(chunks) < 129:
            chunk = os.read(fd, 129 - len(chunks))
            if not chunk:
                break
            chunks.extend(chunk)
        if len(chunks) > 128:
            raise GenerationConflictError(f"generation file exceeds 128 bytes: {path}")
        raw = chunks.decode("ascii")
    except (OSError, UnicodeError) as exc:
        raise GenerationConflictError(f"cannot read generation file {path}: {exc}") from exc
    finally:
        os.close(fd)
    try:
        generation = int(raw.strip(), 10)
    except ValueError as exc:
        raise GenerationConflictError(f"invalid generation value in {path}") from exc
    if generation < 0:
        raise GenerationConflictError(f"negative generation value in {path}: {generation}")
    return generation


def _write_generation_unlocked(fence_dir: Path, generation: int) -> None:
    replace_text(fence_dir / "generation", f"{generation}\n", encoding="ascii", fsync_dir=True)


def read_generation(worktree: Path) -> int:
    """Return the worktree's generation, or ``0`` when the fence is invalid."""
    return _read_generation_path(Path(worktree) / FENCE_FILE)


def write_generation(worktree: Path, generation: int) -> int:
    """Atomically write and return a non-negative worktree generation.

    The temporary file is created in ``.cambium`` so ``os.replace`` is an
    atomic same-filesystem rename. The directory is created here because this
    function is the final step of worktree recovery, after ``git clean -fd``.
    """
    if isinstance(generation, bool) or not isinstance(generation, int):
        raise TypeError("generation must be an integer")
    if generation < 0:
        raise ValueError("generation must be non-negative")

    with _generation_lock(worktree) as fence_dir:
        current = _read_generation_strict(fence_dir / "generation")
        if generation < current:
            raise GenerationConflictError(
                f"generation {generation} is older than persisted generation {current}"
            )
        if generation == current and generation > 0:
            return generation
        _write_generation_unlocked(fence_dir, generation)
        return generation


def next_generation(worktree: Path) -> int:
    """Advance the worktree fence and return the new generation.

    Recovery is expected to have one recovery process.  On POSIX, an exclusive
    ``fcntl.flock`` on the fence file also serializes concurrent callers while
    they read and write the generation.  ``fcntl`` is not available in the
    standard library on Windows, so the Windows fallback relies on the
    single-recovery-process assumption and does not provide cross-process
    locking.
    """
    with _generation_lock(worktree) as fence_dir:
        generation = _read_generation_strict(fence_dir / "generation") + 1
        _write_generation_unlocked(fence_dir, generation)
        return generation


def validate_worker_generation(actual: int, expected: int) -> bool:
    """Return whether two already-read generation tokens match."""
    return (
        type(actual) is int
        and type(expected) is int
        and actual > 0
        and expected > 0
        and actual == expected
    )
