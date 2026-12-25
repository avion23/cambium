"""Durable state for interactive sessions, independent of frontend orchestration."""

from __future__ import annotations

import copy
import json
import os
import re
import shutil
import sqlite3
import time
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from hashlib import sha256
from pathlib import Path
from typing import Any

from .atomic_file import fsync_directory, replace_text
from .event_replay import is_recoverable_merge_failure
from .jsonutil import reject_duplicate_keys, reject_json_constant
from .results import ROOT_RESULT_KEYS, Result
from .session import session_root
from .store import StoreError, iter_event_pages

fcntl: Any
try:
    import fcntl
except ImportError:  # pragma: no cover - exercised on Windows
    fcntl = None

INTERACTIVE_SCHEMA = 1
MANIFEST_NAME = "interactive.json"
LOCK_NAME = "session.lock"
TURN_DIR_RE = re.compile(r"^turn-(\d+)$")
_MANIFEST_TURN_MARGIN = 1
CONTEXT_KINDS = frozenset({"context_checkpoint", "context_epoch_advanced"})
BRANCH_GENERATION_FIELD = "interactive_branch_generation"
BRANCH_START_TURN_FIELD = "interactive_branch_start_turn"
INTERACTIVE_TASK_ID = "interactive-main"
_SUCCESS_EXIT_REASONS = frozenset({"done"})
_FAILURE_EVENT_KINDS = frozenset(
    {
        "error",
        "fatal_error",
        "protocol",
        "worker_failed",
        "task_failed",
        "worker_terminated",
        "join_invariant_failed",
        "merge_failed",
        "resolver_failed",
        "context_resume_failed",
        "timeout",
    }
)
_FORK_FIELDS = (
    "provider",
    "model",
    "cache_identity",
    "system_sha256",
    "tools_sha256",
    "prefix_sha256",
    "suffix_sha256",
    "full_sha256",
    "prefix_bytes",
    "provider_boundary",
)
_SEED_METADATA_FIELDS = (
    "redacted",
    "reasoning_effort",
    "message_count",
)


class InteractiveSessionError(ValueError):
    """An interactive branch manifest or checkpoint seed is invalid."""


class InteractiveSessionBusyError(InteractiveSessionError):
    """Another frontend currently owns the interactive session lock."""


@dataclass(frozen=True, slots=True)
class ContextSeed:
    """One immutable context checkpoint that can seed the next prompt."""

    source_session: Path
    checkpoint_ref: str
    descriptor: dict[str, Any]
    provider: str | None
    model: str | None
    epoch: int
    redacted: bool = False
    reasoning_effort: str | None = None
    message_count: int | None = None


def event_payload(event: Mapping[str, Any]) -> Mapping[str, Any]:
    value = event.get("payload")
    return value if isinstance(value, Mapping) else {}


def target_generation(event: Mapping[str, Any], payload: Mapping[str, Any]) -> int | None:
    if payload.get("task_id") not in (None, INTERACTIVE_TASK_ID):
        return None
    generation = event.get("generation")
    return generation if type(generation) is int and generation > 0 else None


def _safe_relative(value: str) -> Path:
    relative = Path(value)
    if relative.is_absolute() or not relative.parts or ".." in relative.parts:
        raise InteractiveSessionError("checkpoint_ref must be a confined relative path")
    return relative


def checkpoint_path(session_dir: Path, checkpoint_ref: str) -> Path:
    relative = _safe_relative(checkpoint_ref)
    session_root = session_dir.resolve()
    root = (session_root / ".cambium" / "checkpoints").resolve()
    try:
        root.relative_to(session_root)
    except ValueError as exc:
        raise InteractiveSessionError("checkpoint root escapes the session") from exc
    candidate = root / relative
    current = root
    for component in relative.parts:
        current /= component
        if current.is_symlink():
            raise InteractiveSessionError("checkpoint path is a symlink")
    candidate = candidate.resolve()
    try:
        candidate.relative_to(root)
    except ValueError as exc:
        raise InteractiveSessionError("checkpoint_ref escapes the checkpoint root") from exc
    return candidate


def fork_descriptor(checkpoint_ref: str, cache_key: Mapping[str, Any]) -> dict[str, Any] | None:
    if not all(field in cache_key for field in _FORK_FIELDS):
        return None
    descriptor = {
        "checkpoint_ref": checkpoint_ref,
        **{field: copy.deepcopy(cache_key[field]) for field in _FORK_FIELDS},
    }
    provider = descriptor.get("provider")
    model = descriptor.get("model")
    if not isinstance(provider, str) or not provider:
        return None
    if not isinstance(model, str) or not model:
        return None
    return descriptor


def atomic_json(path: Path, document: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    data = json.dumps(
        document,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )
    replace_text(path, data, newline="", mode=0o600)
    try:
        fsync_directory(path.parent)
    except OSError:
        pass


def _pid_alive(pid: Any) -> bool:
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


class InteractiveSessionLock:
    """A flock-backed frontend lock whose metadata makes stale owners visible.

    ``flock`` is the authority: the kernel releases it when a frontend is
    killed, so a lock file left behind by a crash is safe to reclaim.  The
    small metadata document is only diagnostic.  It lets operators distinguish
    an active owner from a killed process and gives tests a deterministic way
    to exercise stale-file recovery without relying on process timing.
    """

    def __init__(self, path: Path) -> None:
        self.path = path
        self._fd: int | None = None
        self._recovered_stale = False

    @property
    def recovered_stale(self) -> bool:
        return self._recovered_stale

    @staticmethod
    def _metadata(*, released: bool) -> dict[str, Any]:
        return {
            "pid": os.getpid(),
            "started_at": time.time(),
            "released": released,
        }

    def _write_metadata(self, document: Mapping[str, Any]) -> None:
        fd = self._fd
        if fd is None:
            return
        encoded = json.dumps(document, sort_keys=True, separators=(",", ":")).encode("utf-8")
        os.lseek(fd, 0, os.SEEK_SET)
        os.ftruncate(fd, 0)
        remaining = memoryview(encoded)
        while remaining:
            written = os.write(fd, remaining)
            if written <= 0:  # pragma: no cover - defensive for unusual filesystems
                raise OSError("interactive session lock write made no progress")
            remaining = remaining[written:]
        os.fsync(fd)

    def acquire(self) -> None:
        if self._fd is not None:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        try:
            os.chmod(self.path.parent, 0o700)
        except OSError:
            pass
        existed = self.path.is_file()
        previous = read_manifest_document(self.path, max_bytes=4096) if existed else None
        flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_CLOEXEC", 0)
        flags |= getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(self.path, flags, 0o600)
        locked = False
        try:
            os.fchmod(fd, 0o600)
            if fcntl is not None:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError as exc:
                    owner = previous.get("pid") if previous is not None else None
                    detail = f"session is already running: {self.path.parent.parent}"
                    if isinstance(owner, int) and not _pid_alive(owner):
                        detail += f" (stale owner pid={owner})"
                    raise InteractiveSessionBusyError(detail) from exc
                locked = True
            elif previous is not None and not previous.get("released"):
                owner = previous.get("pid")
                if _pid_alive(owner):
                    raise InteractiveSessionBusyError(
                        f"session is already running: {self.path.parent.parent}"
                    )
            self._fd = fd
            self._recovered_stale = existed and (
                previous is None
                or (not bool(previous.get("released")) and not _pid_alive(previous.get("pid")))
            )
            self._write_metadata(self._metadata(released=False))
        except BaseException:
            self._fd = None
            self._recovered_stale = False
            if locked and fcntl is not None:
                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                except OSError:
                    pass
            try:
                os.close(fd)
            except OSError:
                pass
            raise

    def release(self) -> None:
        fd = self._fd
        if fd is None:
            return
        self._fd = None
        try:
            self._fd = fd
            try:
                self._write_metadata(self._metadata(released=True))
            except OSError:
                pass
            if fcntl is not None:
                fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            self._fd = None
            os.close(fd)

    def __enter__(self) -> InteractiveSessionLock:
        self.acquire()
        return self

    def __exit__(self, _exc_type: Any, _exc: Any, _traceback: Any) -> None:
        self.release()


def read_manifest_document(path: Path, *, max_bytes: int = 1024 * 1024) -> dict[str, Any] | None:
    try:
        raw = path.read_bytes()
        if len(raw) > max_bytes:
            return None
        document = json.loads(raw)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, RecursionError):
        return None
    return dict(document) if isinstance(document, Mapping) else None


def durable_mtime(root: Path) -> int:
    """Return a monotonic-ish activity key for reconnect candidate ordering."""
    newest = 0
    paths = [root / ".cambium" / MANIFEST_NAME]
    for _number, turn_dir in listed_turn_dirs(root):
        state_dir = turn_dir / ".cambium"
        paths.append(state_dir / "events.db")
        checkpoints = state_dir / "checkpoints"
        if checkpoints.is_dir() and not checkpoints.is_symlink():
            paths.extend(checkpoints.rglob("*"))
    for path in paths:
        try:
            newest = max(newest, path.stat().st_mtime_ns)
        except OSError:
            continue
    return newest


def read_interactive_manifest(path: Path, expected_repo: Path) -> Mapping[str, Any]:
    try:
        raw = path.read_bytes()
        if len(raw) > 1024 * 1024:
            raise InteractiveSessionError("interactive manifest exceeds the size cap")
        document = json.loads(raw)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise InteractiveSessionError("interactive manifest is unreadable") from exc
    if not isinstance(document, Mapping) or document.get("schema") != INTERACTIVE_SCHEMA:
        raise InteractiveSessionError("interactive manifest schema is invalid")
    if document.get("repo") != str(expected_repo):
        raise InteractiveSessionError("interactive manifest belongs to another repository")
    return document


def parse_manifest_counters(
    document: Mapping[str, Any], max_listed_turn: int
) -> tuple[int, int, int]:
    turn = document.get("turn")
    generation = document.get("branch_generation", 1)
    branch_start = document.get("branch_start_turn", 0)
    if type(turn) is not int or turn < 0:
        raise InteractiveSessionError("interactive manifest turn is invalid")
    if turn > max_listed_turn + _MANIFEST_TURN_MARGIN:
        raise InteractiveSessionError(
            "interactive manifest turn is implausibly ahead of durable turn directories"
        )
    if type(generation) is not int or generation < 1:
        raise InteractiveSessionError("interactive manifest generation is invalid")
    if type(branch_start) is not int or not 0 <= branch_start <= turn:
        raise InteractiveSessionError("interactive manifest branch start is invalid")
    return turn, generation, branch_start


def parse_optional_preference(value: Any, error_message: str) -> str | None:
    if value is not None and (not isinstance(value, str) or not value.strip()):
        raise InteractiveSessionError(error_message)
    return value


def parse_manifest_model_preferences(raw: Any) -> dict[str, str]:
    if not isinstance(raw, Mapping):
        raise InteractiveSessionError("interactive model preferences are invalid")
    parsed: dict[str, str] = {}
    for provider, model in raw.items():
        if (
            not isinstance(provider, str)
            or not provider.strip()
            or not isinstance(model, str)
            or not model.strip()
        ):
            raise InteractiveSessionError("interactive model preferences are invalid")
        parsed[provider] = model
    return parsed


def _parse_seed_metadata(
    seed: Mapping[str, Any], descriptor: Mapping[str, Any]
) -> tuple[bool, str | None, int | None]:
    raw_redacted = seed.get("redacted", False)
    if type(raw_redacted) is not bool:
        raise InteractiveSessionError("interactive seed redacted is invalid")
    if "reasoning_effort" in seed:
        raw_effort = seed.get("reasoning_effort")
    else:
        boundary = descriptor.get("provider_boundary")
        raw_effort = boundary.get("reasoning_effort") if isinstance(boundary, Mapping) else None
    if raw_effort is not None and (not isinstance(raw_effort, str) or not raw_effort.strip()):
        raise InteractiveSessionError("interactive seed reasoning_effort is invalid")
    raw_count = seed.get("message_count")
    if raw_count is not None and (type(raw_count) is not int or raw_count < 0):
        raise InteractiveSessionError("interactive seed message_count is invalid")
    return raw_redacted, raw_effort, raw_count


def parse_manifest_seed(seed: Any, *, allow_missing: bool = False) -> ContextSeed | None:
    if seed is None:
        return None
    if not isinstance(seed, Mapping):
        raise InteractiveSessionError("interactive manifest seed is invalid")
    source = seed.get("source_session")
    checkpoint_ref = seed.get("checkpoint_ref")
    descriptor = seed.get("descriptor")
    epoch = seed.get("epoch", 0)
    if not isinstance(source, str) or not source:
        raise InteractiveSessionError("interactive seed source is invalid")
    if not isinstance(checkpoint_ref, str) or not checkpoint_ref:
        raise InteractiveSessionError("interactive seed checkpoint_ref is invalid")
    if not isinstance(descriptor, Mapping):
        raise InteractiveSessionError("interactive seed descriptor is invalid")
    if type(epoch) is not int or epoch < 0:
        raise InteractiveSessionError("interactive seed epoch is invalid")
    source_session = Path(source).expanduser().resolve()
    checkpoint = checkpoint_path(source_session, checkpoint_ref)
    if not checkpoint.is_file() and not allow_missing:
        raise InteractiveSessionError("interactive seed checkpoint is missing")
    provider = seed.get("provider")
    model = seed.get("model")
    redacted, reasoning_effort, message_count = _parse_seed_metadata(seed, descriptor)
    return ContextSeed(
        source_session=source_session,
        checkpoint_ref=checkpoint_ref,
        descriptor=copy.deepcopy(dict(descriptor)),
        provider=provider if isinstance(provider, str) and provider else None,
        model=model if isinstance(model, str) and model else None,
        epoch=epoch,
        redacted=redacted,
        reasoning_effort=reasoning_effort,
        message_count=message_count,
    )


def _validate_corroborating_result(result_path: Path, turn_dir: Path) -> bool:
    if not result_path.exists():
        return True
    document = read_manifest_document(result_path)
    if document is None or set(document) != set(ROOT_RESULT_KEYS):
        return False
    try:
        result = Result(**document)
    except (TypeError, ValueError):
        return False
    expected_session = str(turn_dir.resolve())
    expected_event_log = f"sqlite:{turn_dir.resolve() / '.cambium' / 'events.db'}"
    return not (
        result.status != "done"
        or result.exit_code != 0
        or result.session_id != expected_session
        or result.event_log_ref != expected_event_log
        or result.parent_task_id is not None
        or result.failure_reason is not None
    )


def _validate_turn_repo_binding(
    task: Mapping[str, Any], turn_dir: Path, expected_repo: Path | None
) -> bool:
    if expected_repo is None:
        return True
    try:
        if Path(task["repo"]).resolve() != expected_repo.resolve():
            return False
        if Path(task["worktree_path"]).resolve() != (turn_dir / "wt").resolve():
            return False
        if task["branch"] != default_session_branch(turn_dir):
            return False
    except (OSError, TypeError, ValueError):
        return False
    return True


@dataclass
class _TurnEvidenceTracker:
    turn_dir: Path
    task: Mapping[str, Any]
    allow_post_terminal_context: bool
    assigned_seq: int | None = None
    successful_result: tuple[int, int] | None = None
    clean_exit: tuple[int, int] | None = None
    session_success_seq: int | None = None
    session_ended_seen: bool = False
    latest_context: ContextSeed | None = None
    latest_context_generation: int | None = None
    latest_context_seq: int | None = None
    failed_generations: set[int] = dataclass_field(default_factory=set)
    result_generations: set[int] = dataclass_field(default_factory=set)
    exit_generations: set[int] = dataclass_field(default_factory=set)
    context_tainted: bool = False

    def _clear_latest_context(self, *, taint: bool = False) -> None:
        self.latest_context = None
        self.latest_context_generation = None
        self.latest_context_seq = None
        if taint:
            self.context_tainted = True

    def clear_provisional(self, failed_generation: int | None = None) -> None:
        self.successful_result = None
        self.clean_exit = None
        self.session_success_seq = None
        if failed_generation is None:
            self._clear_latest_context(taint=True)
            return
        self.failed_generations.add(failed_generation)
        if self.latest_context_generation == failed_generation:
            self._clear_latest_context()

    def _observe_context(self, seq: int, event: Mapping[str, Any]) -> None:
        if self.session_ended_seen and not self.allow_post_terminal_context:
            self._clear_latest_context(taint=True)
            return
        generation = target_generation(event, event_payload(event))
        if generation is None:
            self._clear_latest_context(taint=True)
            return
        if generation in self.failed_generations:
            return
        candidate = context_seed_from_event(self.turn_dir, event, strict=True)
        self.latest_context = candidate
        self.latest_context_generation = generation if candidate is not None else None
        self.latest_context_seq = seq if candidate is not None else None
        self.context_tainted = candidate is None

    def _observe_task_assigned(self, seq: int, event: Mapping[str, Any]) -> bool:
        if not _assignment_matches_plan(self.task, event):
            return event.get("task_id") != INTERACTIVE_TASK_ID
        if self.assigned_seq is not None:
            return False
        self.assigned_seq = seq
        return True

    @staticmethod
    def _validated_target_generation(
        event: Mapping[str, Any], payload: Mapping[str, Any], seen: set[int]
    ) -> int | None:
        generation = target_generation(event, payload)
        if generation is None:
            return None
        payload_generation = payload.get("generation")
        if payload_generation is not None and payload_generation != generation:
            return None
        if generation in seen:
            return None
        seen.add(generation)
        return generation

    def _observe_result(self, seq: int, event: Mapping[str, Any]) -> bool:
        payload = event_payload(event)
        generation = self._validated_target_generation(event, payload, self.result_generations)
        if generation is None or self.session_ended_seen:
            return False
        status = payload.get("status", event.get("status"))
        response_valid = payload.get("response_valid", event.get("response_valid"))
        if status == "succeeded" and (response_valid is None or response_valid is True):
            self.successful_result = (seq, generation)
            self.clean_exit = None
            self.session_success_seq = None
        else:
            self.clear_provisional(generation)
        return True

    def _observe_exit(self, seq: int, event: Mapping[str, Any]) -> bool:
        payload = event_payload(event)
        generation = self._validated_target_generation(event, payload, self.exit_generations)
        if generation is None:
            return False
        reason = payload.get("reason", event.get("reason"))
        if (
            reason in _SUCCESS_EXIT_REASONS
            and self.successful_result is not None
            and generation == self.successful_result[1]
            and seq > self.successful_result[0]
        ):
            self.clean_exit = (seq, generation)
        else:
            self.clear_provisional(generation)
        return True

    def _observe_failure(self, kind: str, event: Mapping[str, Any]) -> bool:
        # A recoverable merge diagnostic is followed by an explicit resolver
        # success and is not a terminal failure for the root turn.
        payload = event_payload(event)
        payload_task_id = payload.get("task_id")
        if payload_task_id is not None and payload_task_id != INTERACTIVE_TASK_ID:
            return False
        if not is_recoverable_merge_failure(kind, payload):
            generation = event.get("generation")
            self.clear_provisional(generation if type(generation) is int else None)
        return True

    def _observe_session_ended(self, seq: int, event: Mapping[str, Any]) -> bool:
        if event.get("task_id") is not None or self.session_ended_seen:
            return False
        self.session_ended_seen = True
        payload = event_payload(event)
        statuses = payload.get("results")
        successful_session = (
            payload.get("session_status") == "ended"
            and isinstance(statuses, Mapping)
            and statuses.get(INTERACTIVE_TASK_ID) == "succeeded"
        )
        ordered = (
            self.successful_result is not None
            and self.clean_exit is not None
            and self.assigned_seq is not None
            and self.assigned_seq < self.successful_result[0] < self.clean_exit[0] < seq
        )
        if successful_session and ordered:
            self.session_success_seq = seq
        else:
            self.clear_provisional()
        return True

    def observe(self, event: Any) -> bool:
        if not isinstance(event, Mapping):
            return False
        seq = event.get("seq")
        if type(seq) is not int or seq <= 0:
            return False
        kind = event.get("kind")
        if not isinstance(kind, str) or not kind:
            return False
        target = event.get("task_id") == INTERACTIVE_TASK_ID
        if kind in CONTEXT_KINDS and target:
            self._observe_context(seq, event)
            return True
        if kind == "task_assigned":
            return self._observe_task_assigned(seq, event)
        if kind == "result" and target:
            return self._observe_result(seq, event)
        if kind == "exit" and target:
            return self._observe_exit(seq, event)
        if kind in _FAILURE_EVENT_KINDS and target:
            return self._observe_failure(kind, event)
        if kind == "session_ended":
            return self._observe_session_ended(seq, event)
        return True

    def is_valid(self, *, context_required: bool) -> bool:
        if (
            self.assigned_seq is None
            or self.successful_result is None
            or self.clean_exit is None
            or self.session_success_seq is None
            or self.context_tainted
        ):
            return False
        if self.latest_context is None:
            return not context_required
        return (
            self.latest_context_generation == self.successful_result[1]
            and self.latest_context_seq is not None
            and self.latest_context_seq > self.assigned_seq
        )


def advance_manifest_anchor(
    manifest_seed: ContextSeed,
    manifest_anchor: ContextSeed | None,
    manifest_anchor_seen: bool,
    event: Mapping[str, Any],
    payload: Mapping[str, Any],
    candidate: ContextSeed,
    *,
    expected_generation: int | None = None,
) -> tuple[ContextSeed | None, bool]:
    ev_task_id = event.get("task_id")
    if ev_task_id is not None and ev_task_id != INTERACTIVE_TASK_ID:
        return manifest_anchor, manifest_anchor_seen
    ev_generation = target_generation(event, payload)
    if ev_generation is None:
        return manifest_anchor, manifest_anchor_seen
    if not manifest_anchor_seen:
        matches_seed = (
            candidate.checkpoint_ref == manifest_seed.checkpoint_ref
            and candidate.epoch == manifest_seed.epoch
            and candidate.descriptor == manifest_seed.descriptor
            and candidate.provider == manifest_seed.provider
            and candidate.model == manifest_seed.model
        )
        if matches_seed:
            return candidate, True
        return manifest_anchor, False
    if expected_generation is not None and ev_generation != expected_generation:
        return manifest_anchor, True
    if (
        event.get("kind") == "context_epoch_advanced"
        and manifest_anchor is not None
        and payload.get("folded_from_epoch") == manifest_anchor.epoch
        and candidate.epoch == manifest_anchor.epoch + 1
    ):
        return candidate, True
    return manifest_anchor, True


def _validated_checkpoint_cache_key(
    checkpoint: Path,
    checkpoint_ref: str,
    event: Mapping[str, Any],
    payload: Mapping[str, Any],
    cache_key: Mapping[str, Any],
) -> tuple[dict[str, Any], bool, str | None, int] | None:
    try:
        from .checkpoints import validate_epoch_checkpoint_data
        from .ipc import MAX_LINE_BYTES

        if checkpoint.stat().st_size > MAX_LINE_BYTES * 4:
            return None
        checkpoint_data = json.loads(
            checkpoint.read_text(encoding="utf-8"),
            object_pairs_hook=reject_duplicate_keys(
                lambda _key: ValueError("checkpoint contains duplicate JSON fields")
            ),
            parse_constant=reject_json_constant(
                lambda value: ValueError(
                    f"checkpoint contains non-standard JSON constant {value!r}"
                )
            ),
        )
        validated = validate_epoch_checkpoint_data(
            checkpoint_data,
            checkpoint_ref,
            expected_task_id=INTERACTIVE_TASK_ID,
            expected_generation=event.get("generation"),
        )
    except (
        OSError,
        UnicodeDecodeError,
        ValueError,
        TypeError,
        KeyError,
        RecursionError,
    ):
        return None
    if payload.get("epoch") != validated.epoch:
        return None
    for field in (*_FORK_FIELDS, *_SEED_METADATA_FIELDS):
        if field not in cache_key or cache_key.get(field) != getattr(validated.cache_key, field):
            return None
    return (
        {field: getattr(validated.cache_key, field) for field in _FORK_FIELDS},
        validated.cache_key.redacted,
        validated.cache_key.reasoning_effort,
        validated.cache_key.message_count,
    )


def _extract_unverified_seed_metadata(
    cache_key: Mapping[str, Any],
) -> tuple[bool, str | None, int | None]:
    raw_redacted = cache_key.get("redacted")
    redacted = raw_redacted if type(raw_redacted) is bool else False
    raw_effort = cache_key.get("reasoning_effort")
    if raw_effort is None:
        boundary = cache_key.get("provider_boundary")
        if isinstance(boundary, Mapping):
            raw_effort = boundary.get("reasoning_effort")
    reasoning_effort = raw_effort if isinstance(raw_effort, str) and raw_effort.strip() else None
    raw_count = cache_key.get("message_count")
    message_count = raw_count if type(raw_count) is int and raw_count >= 0 else None
    return redacted, reasoning_effort, message_count


def context_seed_from_event(
    source_session: Path,
    event: Mapping[str, Any],
    *,
    strict: bool = False,
) -> ContextSeed | None:
    """Build a reusable seed only from a complete durable context event."""
    payload = event_payload(event)
    checkpoint_ref = payload.get("checkpoint_ref")
    cache_key = payload.get("cache_key")
    epoch = payload.get("epoch")
    if (
        not isinstance(checkpoint_ref, str)
        or not checkpoint_ref
        or not isinstance(cache_key, Mapping)
        or type(epoch) is not int
        or epoch < 0
    ):
        return None
    try:
        checkpoint = checkpoint_path(source_session, checkpoint_ref)
    except InteractiveSessionError:
        return None
    if not checkpoint.is_file() or checkpoint.is_symlink():
        return None
    descriptor_cache_key: Mapping[str, Any]
    message_count: int | None
    if strict:
        validated = _validated_checkpoint_cache_key(
            checkpoint, checkpoint_ref, event, payload, cache_key
        )
        if validated is None:
            return None
        descriptor_cache_key, redacted, reasoning_effort, message_count = validated
    else:
        descriptor_cache_key = cache_key
        redacted, reasoning_effort, message_count = _extract_unverified_seed_metadata(cache_key)
    descriptor = fork_descriptor(checkpoint_ref, descriptor_cache_key)
    provider = cache_key.get("provider")
    model = cache_key.get("model")
    return ContextSeed(
        source_session=source_session.resolve(),
        checkpoint_ref=checkpoint_ref,
        descriptor={} if descriptor is None else descriptor,
        provider=provider if isinstance(provider, str) and provider else None,
        model=model if isinstance(model, str) and model else None,
        epoch=epoch,
        redacted=redacted,
        reasoning_effort=reasoning_effort,
        message_count=message_count,
    )


def interactive_plan_task(
    plan_path: Path,
    *,
    branch_generation: int | None = None,
    branch_start_turn: int | None = None,
    turn: int | None = None,
) -> tuple[dict[str, Any], bool] | None:
    """Return the one interactive task and whether it needs context."""
    plan = read_manifest_document(plan_path)
    tasks = plan.get("tasks") if isinstance(plan, Mapping) else None
    if not isinstance(tasks, list) or len(tasks) != 1:
        return None
    task = tasks[0]
    if not isinstance(task, Mapping) or task.get("task_id") != INTERACTIVE_TASK_ID:
        return None
    generation = task.get(BRANCH_GENERATION_FIELD)
    start_turn = task.get(BRANCH_START_TURN_FIELD)
    if type(generation) is not int or generation < 1:
        return None
    if type(start_turn) is not int or start_turn < 0:
        return None
    if branch_generation is not None and generation != branch_generation:
        return None
    if branch_start_turn is not None and start_turn != branch_start_turn:
        return None
    if turn is not None and start_turn > turn:
        return None
    for field in ("repo", "worktree_path", "branch", "task"):
        value = task.get(field)
        if not isinstance(value, str) or not value.strip():
            return None
    context_fork = task.get("context_fork")
    summary_ref = task.get("summary_trunk_ref")
    if context_fork is not None and not isinstance(context_fork, Mapping):
        return None
    if summary_ref is not None and (not isinstance(summary_ref, str) or not summary_ref):
        return None
    context_reuse = task.get("context_reuse")
    if type(context_reuse) is not bool:
        return None
    return dict(task), context_reuse


def _assignment_matches_plan(task: Mapping[str, Any], event: Mapping[str, Any]) -> bool:
    """Check the durable assignment against the persisted interactive task."""
    envelope_task_id = event.get("task_id")
    if envelope_task_id is not None and envelope_task_id != INTERACTIVE_TASK_ID:
        return False
    payload = event_payload(event)
    payload_task_id = payload.get("task_id")
    if payload_task_id is not None and payload_task_id != INTERACTIVE_TASK_ID:
        return False
    if envelope_task_id is None and payload_task_id is None:
        return False
    for field in ("repo", "worktree_path", "branch", "task"):
        if payload.get(field) != task.get(field):
            return False
    return payload.get("parent_task_id") is None


def durable_turn_evidence(
    turn_dir: Path,
    *,
    branch_generation: int | None = None,
    branch_start_turn: int | None = None,
    turn: int | None = None,
    require_context: bool = False,
    expected_repo: Path | None = None,
    allow_post_terminal_context: bool = False,
) -> tuple[bool, ContextSeed | None]:
    """Validate one turn from its durable plan, events, and checkpoints.

    A result file is only a corroborating record.  Adoption requires the
    event stream to prove assignment, a successful terminal result, a
    clean exit, and a successful session end.  A later target failure
    clears a provisional success, while a new generation may subsequently
    prove success again.  A context checkpoint is usable only when it was
    emitted by that successful generation; a failed generation's
    checkpoint must never seed a continuation.
    """
    state_dir = turn_dir / ".cambium"
    event_db = state_dir / "events.db"
    result_path = state_dir / "result.json"
    plan_path = turn_dir / "plan.json"
    if any(path.is_symlink() for path in (state_dir, event_db, result_path, plan_path)):
        return False, None
    if not event_db.is_file() or not plan_path.is_file():
        return False, None

    parsed_plan = interactive_plan_task(
        plan_path,
        branch_generation=branch_generation,
        branch_start_turn=branch_start_turn,
        turn=turn,
    )
    if parsed_plan is None:
        return False, None
    task, plan_requires_context = parsed_plan
    if not _validate_turn_repo_binding(task, turn_dir, expected_repo):
        return False, None
    if not _validate_corroborating_result(result_path, turn_dir):
        return False, None

    tracker = _TurnEvidenceTracker(
        turn_dir=turn_dir,
        task=task,
        allow_post_terminal_context=allow_post_terminal_context,
    )
    try:
        for page in iter_event_pages(event_db):
            if not isinstance(page, list):
                return False, None
            for event in page:
                if not tracker.observe(event):
                    return False, None
    except (OSError, StoreError, ValueError, sqlite3.Error, TypeError, RecursionError):
        return False, None

    context_required = require_context or plan_requires_context
    if not tracker.is_valid(context_required=context_required):
        return False, None
    return True, tracker.latest_context


def iter_durable_context_seeds(
    turn_dir: Path,
) -> Iterator[tuple[Mapping[str, Any], Mapping[str, Any], ContextSeed]]:
    event_db = turn_dir / ".cambium" / "events.db"
    if not event_db.is_file() or event_db.is_symlink():
        return
    try:
        for page in iter_event_pages(event_db):
            for event in page:
                if (
                    event.get("kind") not in CONTEXT_KINDS
                    or event.get("task_id") != INTERACTIVE_TASK_ID
                ):
                    continue
                payload = event_payload(event)
                if target_generation(event, payload) is None:
                    continue
                candidate = context_seed_from_event(turn_dir, event, strict=True)
                if candidate is not None:
                    yield event, payload, candidate
    except (OSError, StoreError, ValueError, sqlite3.Error, TypeError, RecursionError):
        return


def confined_session_path(requested: Path, sessions_root: Path) -> Path:
    """Resolve a continuation path without following symlinked session components."""
    if sessions_root.parent.is_symlink() or sessions_root.is_symlink():
        raise InteractiveSessionError(
            "repository session root contains a symlink; refusing continuation"
        )
    sessions_root = sessions_root.resolve()
    lexical = Path(os.path.abspath(os.fspath(requested)))
    try:
        relative = lexical.relative_to(sessions_root)
    except ValueError as exc:
        raise InteractiveSessionError(
            "interactive session path must stay under the repository session root"
        ) from exc
    current = sessions_root
    for component in relative.parts:
        current /= component
        if current.is_symlink():
            raise InteractiveSessionError(
                "interactive session path must not contain symlinked components"
            )
    candidate = lexical.resolve()
    try:
        candidate.relative_to(sessions_root)
    except ValueError as exc:
        raise InteractiveSessionError(
            "interactive session path must stay under the repository session root"
        ) from exc
    return candidate


def is_reconnectable(root: Path, repo: Path) -> bool:
    if not root.is_dir():
        return False
    try:
        root = confined_session_path(root, session_root(repo))
    except (OSError, InteractiveSessionError):
        return False
    try:
        document = read_interactive_manifest(root / ".cambium" / MANIFEST_NAME, repo)
    except (InteractiveSessionError, RecursionError):
        return False
    turn = document.get("turn")
    max_listed_turn = max(
        (number for number, _turn_dir in listed_turn_dirs(root)),
        default=0,
    )
    return (
        type(turn) is int
        and 0 <= turn <= max_listed_turn + _MANIFEST_TURN_MARGIN
        and has_durable_state(root)
    )


def has_durable_state(root: Path) -> bool:
    for _number, turn_dir in listed_turn_dirs(root):
        state_dir = turn_dir / ".cambium"
        if (state_dir / "events.db").is_file():
            return True
        checkpoints = state_dir / "checkpoints"
        if checkpoints.is_dir() and any(path.is_file() for path in checkpoints.rglob("*")):
            return True
    return False


def listed_turn_dirs(root: Path) -> tuple[tuple[int, Path], ...]:
    """List actual, strictly named turn directories without probing gaps."""
    try:
        children = tuple(root.iterdir())
    except OSError:
        return ()
    listed: list[tuple[int, Path]] = []
    for path in children:
        if path.is_symlink() or not path.is_dir():
            continue
        match = TURN_DIR_RE.fullmatch(path.name)
        if match is None:
            continue
        try:
            number = int(match.group(1))
        except ValueError:
            continue
        if path.name != f"turn-{number:04d}":
            continue
        listed.append((number, path))
    listed.sort(key=lambda item: (item[0], item[1].name))
    return tuple(listed)


def copy_seed(seed: ContextSeed, session_dir: Path) -> None:
    source = checkpoint_path(seed.source_session, seed.checkpoint_ref)
    if not source.is_file() or source.is_symlink():
        raise InteractiveSessionError("context seed checkpoint is unavailable")
    destination = checkpoint_path(session_dir, seed.checkpoint_ref)
    destination.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    if destination.exists():
        raise InteractiveSessionError("turn checkpoint destination already exists")
    shutil.copyfile(source, destination)
    os.chmod(destination, 0o600)


def default_session_branch(session_dir: Path) -> str:
    """Return a stable, private branch name for one concrete session leaf."""
    suffix = sha256(str(session_dir).encode("utf-8")).hexdigest()[:16]
    return f"cambium-oneshot-{suffix}"


def _is_canonical_turn_dir_name(name: str) -> bool:
    match = TURN_DIR_RE.fullmatch(name)
    if match is None:
        return False
    return name == f"turn-{int(match.group(1)):04d}"


def interactive_history_dirs(session_dir: str | Path | None) -> tuple[Path, ...]:
    """Return turn leaves after the current branch's start, for budget metrics."""
    if session_dir is None:
        return ()
    candidate = Path(session_dir).expanduser().resolve()
    root = candidate.parent if _is_canonical_turn_dir_name(candidate.name) else candidate
    manifest = root / ".cambium" / MANIFEST_NAME
    if not manifest.is_file():
        return ()
    document = read_manifest_document(manifest)
    if document is None or document.get("schema") != INTERACTIVE_SCHEMA:
        return ()
    start = document.get("branch_start_turn")
    branch_start_turn = start if type(start) is int and start >= 0 else 0
    return tuple(path for number, path in listed_turn_dirs(root) if number > branch_start_turn)
