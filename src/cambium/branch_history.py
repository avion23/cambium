"""Read-only projection over existing branch session artifacts.

This module deliberately creates no memory, evidence, or index database.  It
projects the event log and immutable checkpoint files that Cambium already
writes.  Tool-call references include the task branch, worker generation, turn,
and batch index, so a call can be listed globally and then reopened
independently.

The feature has no branch access-control model: every task in the current
session is visible.  Bounds below are resource and response-shape limits, not
permissions.
"""

from __future__ import annotations

import hashlib
import json
import re
import stat
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from typing import Any

from .branch_refs import BranchHistoryError, branch_ref, parse_tool_ref, tool_ref
from .store import StoreError, iter_event_pages

MAX_HISTORY_ROWS = 64
MAX_HISTORY_OUTPUT_BYTES = 32 * 1024
MAX_CHECKPOINT_BYTES = 4 * 1024 * 1024
MAX_MESSAGE_BYTES = 8 * 1024
MAX_ARTIFACT_PAGE_BYTES = 8 * 1024
_EVENT_PAGE_SIZE = 4096
_TURN_DIR_RE = re.compile(r"turn-[0-9]+")
_SAFE_TASK_RE = re.compile(r"[^A-Za-z0-9_.-]")
_SCOPED_SLASH_RE = re.compile(r"\A(?P<session>turn-[0-9]+)/(?P<task>.+)\Z")
_SCOPED_AT_RE = re.compile(r"\A(?P<task>.+)@(?P<session>turn-[0-9]+)\Z")
_REF_SELECTOR_RE = re.compile(
    r"\A(?:(?P<session>turn-[0-9]+):)?(?P<kind>turn|epoch|event|seq):(?P<num>[0-9]+)\Z"
)
_TURN_FILE_RE = re.compile(r"\Aturn-[0-9]{3,}\.json\Z")
_EPOCH_FILE_RE = re.compile(r"\Aepoch-[0-9]{3,}-[0-9a-f]{16}-[0-9a-f]{16}\.json\Z")
_ROLLOVER_FILE_RE = re.compile(r"\Ak0-[0-9]{6}-[0-9a-f]{16}-[0-9a-f]{16}\.json\Z")
_TOOL_OBSERVATION_RE = re.compile(
    r"\Atool (?P<name>\S+) ok=(?P<ok>true|false)(?:\n|\Z)", re.IGNORECASE
)
_EXIT_SUCCESS_REASONS = frozenset({"done", "succeeded", "success"})
_OFFSET_ERROR = "offset must be a non-negative integer"
_MAX_BRANCH_REFS = 8
_MAX_BRANCH_ROLLOVERS = 4


class HistoryAction(StrEnum):
    """Queries exposed by the branch-history tool."""

    BRANCHES = "branches"
    TOOLS = "tools"
    TOOL = "tool"
    TRANSCRIPT = "transcript"
    CHECKPOINTS = "checkpoints"
    ROLLOVERS = "rollovers"


@dataclass(frozen=True, slots=True)
class _Event:
    order: tuple[int, int]
    kind: str
    payload: dict[str, Any]
    task_id: str | None
    session: str = ""


@dataclass(slots=True)
class _Branch:
    task_id: str
    session: str = ""
    parent_task_id: str | None = None
    status: str = "unknown"
    provider: str | None = None
    context_mode: str | None = None
    placement: str | None = None
    last_turn: int = 0
    tool_count: int = 0
    checkpoint_refs: list[str] = field(default_factory=list)


def _safe_task_id(task_id: str) -> str:
    return _SAFE_TASK_RE.sub("_", task_id) or "task"


def _optional_pos_int(arguments: Mapping[str, Any], key: str) -> int | None:
    value = arguments.get(key)
    if value is None:
        return None
    if type(value) is not int or value < 1:
        raise BranchHistoryError(f"{key} must be a positive integer")
    return value


def _parse_task_scope(raw_task_id: str | None, raw_session: Any) -> tuple[str | None, str | None]:
    session: str | None = None
    if raw_session is not None:
        if not isinstance(raw_session, str) or not _TURN_DIR_RE.fullmatch(raw_session):
            raise BranchHistoryError("session must be turn-<number>")
        session = raw_session
    if raw_task_id is None:
        return None, session
    parsed_task = raw_task_id
    parsed_session: str | None = None
    if match := _SCOPED_SLASH_RE.fullmatch(raw_task_id):
        parsed_session, parsed_task = match.group("session"), match.group("task")
    elif match := _SCOPED_AT_RE.fullmatch(raw_task_id):
        parsed_task, parsed_session = match.group("task"), match.group("session")
    if parsed_session is not None and session is not None and parsed_session != session:
        raise BranchHistoryError("conflicting session scope between task_id and session")
    return parsed_task, parsed_session or session


def _int_arg(
    arguments: Mapping[str, Any], key: str, default: int, bounds: tuple[int, int | None], error: str
) -> int:
    value = arguments.get(key)
    if value is None:
        return default
    low, high = bounds
    if type(value) is not int or value < low or (high is not None and value > high):
        raise BranchHistoryError(error)
    return value


def _name(value: Any) -> str | None:
    return value if isinstance(value, str) and value else None


def _int(payload: Mapping[str, Any], key: str) -> int:
    value = payload.get(key)
    return value if type(value) is int and value >= 0 else 0


def session_event_stores(session_dir: Path) -> tuple[Path, ...]:
    """Return the root/turn event stores that form one visible session."""
    selected = session_dir.expanduser().resolve()
    root = selected.parent if _TURN_DIR_RE.fullmatch(selected.name) else selected
    try:
        turns = sorted(
            (
                child
                for child in root.iterdir()
                if _TURN_DIR_RE.fullmatch(child.name)
                and child.name == f"turn-{int(child.name[5:]):04d}"
                and child.is_dir()
                and not child.is_symlink()
            ),
            key=lambda path: int(path.name[5:]),
        )
    except OSError:
        turns = []
    stores = (path / ".cambium" / "events.db" for path in (root, *turns))
    return tuple(store for store in stores if store.is_file() and not store.is_symlink())


def _events(session_dir: Path) -> Iterable[_Event]:
    """Yield normalized durable events page by page.

    Queries only retain the projection needed for their response.  A large
    turn therefore does not hit the capped materializing reader or require an
    in-memory copy of the complete event log.
    """

    for store_index, path in enumerate(session_event_stores(session_dir)):
        name = path.parent.parent.name
        session = name if _TURN_DIR_RE.fullmatch(name) else ""
        try:
            pages = iter_event_pages(path, page_size=_EVENT_PAGE_SIZE)
            for row_index, row in enumerate(row for page in pages for row in page):
                if not isinstance(row, Mapping):
                    continue
                payload = row.get("payload")
                payload = dict(payload) if isinstance(payload, Mapping) else {}
                if type(row.get("generation")) is int:
                    payload["generation"] = row["generation"]
                kind = _name(row.get("kind"))
                if kind is None:
                    kind = payload.get("type")
                    kind = kind if isinstance(kind, str) else "unknown"
                seq = row.get("seq")
                order = (store_index, seq if type(seq) is int and seq >= 0 else row_index)
                task_id = _name(payload.get("task_id", row.get("task_id")))
                yield _Event(order, kind, payload, task_id, session)
        except StoreError as exc:
            raise BranchHistoryError(f"cannot read branch event store {path}: {exc}") from exc


def _set_context_policy(branch: _Branch, payload: Mapping[str, Any], *, resolved: bool) -> None:
    prefix = "resolved_" if resolved else ""
    for attr in ("context_mode", "placement"):
        value = payload.get(prefix + attr)
        if not isinstance(value, str):
            value = payload.get(attr)
        if isinstance(value, str) and (resolved or getattr(branch, attr) is None):
            setattr(branch, attr, value)


def _terminal_status(event: _Event) -> str | None:
    """Project one durable terminal event to a truthful branch status.

    Returns ``None`` for events that carry no terminal verdict.
    """
    payload = event.payload
    match event.kind:
        case "task_failed" | "worker_failed" | "child_failed" | "worker_terminated":
            return "failed"
        case "task_suspended" | "compaction_paused":
            return "suspended"
        case "child_rejected":
            return "rejected"
        case "worker_exit":
            if status := _name(payload.get("status")):
                return status
            exit_code = payload.get("exit_code")
            if type(exit_code) is int:
                return "succeeded" if exit_code == 0 else "failed"
            return "unknown"
        case "exit":
            reason = payload.get("reason")
            reason = reason.casefold() if isinstance(reason, str) else ""
            if reason in _EXIT_SUCCESS_REASONS:
                return "succeeded"
            return reason if reason in {"cancelled", "suspended"} else "failed"
        case "result" | "result_envelope" | "child_result":
            return _name(payload.get("status")) or "unknown"
        case _:
            return None


def _display_checkpoint_ref(root: Path, session: str, raw_ref: str) -> str:
    session_root = (root / session if session else root).resolve()
    checkpoints_root = session_root / ".cambium" / "checkpoints"
    path = Path(raw_ref)
    if path.is_absolute():
        for base in (checkpoints_root, session_root):
            try:
                return path.relative_to(base).as_posix()
            except ValueError:
                continue
        return raw_ref
    if path.parts[:2] == (".cambium", "checkpoints") and len(path.parts) > 2:
        return Path(*path.parts[2:]).as_posix()
    return raw_ref


def _event_checkpoint_ref(event: _Event) -> str | None:
    if event.kind == "checkpoint":
        return _name(event.payload.get("state_ref"))
    if event.kind in {"context_checkpoint", "context_epoch_advanced"}:
        return _name(event.payload.get("checkpoint_ref"))
    return None


def _record_branch_event(
    branches: dict[tuple[str, str], _Branch], event: _Event, *, root: Path
) -> None:
    """Fold one event into the branch rows it names.

    Child lifecycle verdicts are often emitted by the parent supervisor.  The
    payload's child identity is therefore authoritative when one is present;
    using the envelope owner for ``child_rejected`` would incorrectly mark the
    parent branch instead of the rejected child.
    """

    def get(task_id: str) -> _Branch:
        return branches.setdefault(
            (event.session, task_id), _Branch(task_id, session=event.session)
        )

    payload = event.payload
    if event.task_id is not None:
        owner = get(event.task_id)
        owner.last_turn = max(owner.last_turn, _int(payload, "turn"))
        if event.kind == "tool_event":
            owner.tool_count += 1
        provider = _name(payload.get("provider"))
        if event.kind == "usage_event" and provider is not None:
            owner.provider = provider
        if raw_ref := _event_checkpoint_ref(event):
            display = _display_checkpoint_ref(root, event.session, raw_ref)
            if display not in owner.checkpoint_refs:
                owner.checkpoint_refs.append(display)
    child = _name(payload.get("child_task_id"))
    parent = _name(payload.get("parent_task_id") or event.task_id)
    target = event.task_id
    if event.kind == "child_admitted" and child is not None:
        get(child).parent_task_id = parent
        _set_context_policy(get(child), payload, resolved=False)
    elif event.kind == "context_fork" and child is not None:
        _set_context_policy(get(child), payload, resolved=True)
    elif event.kind in {"child_failed", "child_rejected", "child_result"}:
        target = child if child is not None or event.kind == "child_rejected" else target
        if target is not None and parent is not None and parent != target:
            get(target).parent_task_id = parent
    status = _terminal_status(event)
    if status is not None and target is not None:
        get(target).status = status


def _bounded(text: str, limit: int = MAX_HISTORY_OUTPUT_BYTES) -> str:
    raw = text.encode("utf-8")
    if len(raw) <= limit:
        return text
    marker = "\n... [branch history truncated]"
    keep = max(0, limit - len(marker.encode("utf-8")))
    return raw[:keep].decode("utf-8", errors="ignore") + marker


def _page(header: str, rows: Sequence[str], offset: int, total: int) -> str:
    selected = list(rows)
    sizes = [len(row.encode("utf-8")) + 1 for row in selected]
    size = len(header.encode("utf-8")) + sum(sizes)
    # Reserve the cursor before fitting rows, not after truncating the response.
    budget = MAX_HISTORY_OUTPUT_BYTES - len(f"\nnext_offset={total}")
    while len(selected) > 1 and size > budget:
        selected.pop()
        size -= sizes.pop()
    suffix = f"\nnext_offset={offset + len(selected)}" if offset + len(selected) < total else ""
    return _bounded("\n".join((header, *selected)), budget) + suffix


def _confined_subdir(base: Path, *parts: str) -> Path | None:
    current = base.resolve()
    for part in parts:
        current /= part
        try:
            info = current.lstat()
        except OSError:
            return None
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
            return None
    return current


def _regular_names(directory: Path, pattern: re.Pattern[str]) -> list[str]:
    try:
        entries = sorted(directory.iterdir(), key=lambda p: p.name)
    except OSError:
        return []
    found: list[str] = []
    for entry in entries:
        if not pattern.fullmatch(entry.name):
            continue
        try:
            info = entry.lstat()
        except OSError:
            continue
        if stat.S_ISREG(info.st_mode) and not stat.S_ISLNK(info.st_mode):
            found.append(entry.name)
    return found


def _discover_task_files(root: Path, session: str, task_id: str) -> tuple[list[str], list[str]]:
    session_root = (root / session if session else root).resolve()
    safe = _safe_task_id(task_id)
    task_dir = _confined_subdir(session_root, ".cambium", "checkpoints", safe)
    if task_dir is None:
        return [], []
    turns = [f"{safe}/{name}" for name in _regular_names(task_dir, _TURN_FILE_RE)]
    epochs = [f"{safe}/{name}" for name in _regular_names(task_dir, _EPOCH_FILE_RE)]
    rollovers_dir = _confined_subdir(task_dir, "rollovers")
    rollovers = (
        [f"{safe}/rollovers/{name}" for name in _regular_names(rollovers_dir, _ROLLOVER_FILE_RE)]
        if rollovers_dir is not None
        else []
    )
    return [*turns, *epochs], rollovers


def _format_ref_list(label: str, refs: Sequence[str], cap: int) -> str:
    if not refs:
        return ""
    shown = list(refs[:cap])
    suffix = f",+{len(refs) - cap}" if len(refs) > cap else ""
    return f" {label}={','.join(shown)}{suffix}"


def _list_branches(events: Iterable[_Event], offset: int, limit: int, *, root: Path) -> str:
    branches: dict[tuple[str, str], _Branch] = {}
    for event in events:
        _record_branch_event(branches, event, root=root)
    rows = sorted(
        branches.values(), key=lambda row: (row.session, row.parent_task_id or "", row.task_id)
    )
    lines: list[str] = []
    for row in rows[offset : offset + limit]:
        disk_checkpoints, rollovers = _discover_task_files(root, row.session, row.task_id)
        checkpoints = list(dict.fromkeys((*row.checkpoint_refs, *disk_checkpoints)))
        ref = f"{branch_ref(row.task_id)}@{row.session}" if row.session else branch_ref(row.task_id)
        session_part = f" session={row.session}" if row.session else ""
        lines.append(
            f"{ref}{session_part} parent={row.parent_task_id or '-'} status={row.status} "
            f"provider={row.provider or '-'} context={row.context_mode or '-'} "
            f"placement={row.placement or '-'} tools={row.tool_count} turn={row.last_turn}"
            f"{_format_ref_list('checkpoints', checkpoints, _MAX_BRANCH_REFS)}"
            f"{_format_ref_list('rollovers', rollovers, _MAX_BRANCH_ROLLOVERS)}"
        )
    return _page(f"branches={len(rows)}", lines, offset, len(rows))


def _tool_identity(event: _Event) -> tuple[str, int, int, int]:
    if event.task_id is None:
        raise BranchHistoryError("tool event has no task branch")
    payload = event.payload
    return (
        event.task_id,
        _int(payload, "generation"),
        _int(payload, "turn"),
        _int(payload, "batch_index"),
    )


def _list_tools(
    events: Iterable[_Event],
    task_id: str | None,
    session: str | None,
    offset: int,
    limit: int,
) -> str:
    lines: list[str] = []
    total = 0
    for event in events:
        if event.kind != "tool_event" or event.task_id is None:
            continue
        if task_id is not None and event.task_id != task_id:
            continue
        if session is not None and event.session != session:
            continue
        if offset <= total < offset + limit:
            branch, generation, turn, batch_index = _tool_identity(event)
            payload = event.payload
            error_text = _name(payload.get("error"))
            error_part = f" error={error_text}" if error_text is not None else ""
            lines.append(
                f"{tool_ref(branch, generation, turn, batch_index, session=event.session)} "
                f"branch={branch_ref(branch)} tool={payload.get('tool', '-')} "
                f"ok={str(bool(payload.get('ok'))).lower()} "
                f"duration_ms={_int(payload, 'duration_ms')} cmd={payload.get('cmd', '-')}"
                f"{error_part}"
            )
        total += 1
    return _page(f"tool_calls={total}", lines, offset, total)


def _regular_json(path: Path) -> dict[str, Any]:
    try:
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or stat.S_ISLNK(info.st_mode):
            raise BranchHistoryError(f"checkpoint is not a regular file: {path}")
        if info.st_size > MAX_CHECKPOINT_BYTES:
            raise BranchHistoryError(f"checkpoint exceeds {MAX_CHECKPOINT_BYTES} bytes")
        value = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise BranchHistoryError(f"checkpoint not found: {path}") from exc
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise BranchHistoryError(f"checkpoint is unreadable: {path}") from exc
    if not isinstance(value, dict):
        raise BranchHistoryError("checkpoint must contain a JSON object")
    return value


def _validate_expected_fields(header: Mapping[str, Any], expected: Mapping[str, Any]) -> None:
    for key, wanted in expected.items():
        actual = header.get(key)
        if actual is not None and (type(actual) is not type(wanted) or actual != wanted):
            raise BranchHistoryError(f"checkpoint {key} does not match the recorded tool exchange")


def _rollover_messages(
    value: Mapping[str, Any], expected: Mapping[str, Any]
) -> list[dict[str, str]]:
    generation = value.get("generation")
    through_turn = value.get("through_turn")
    if type(generation) is not int or generation <= 0:
        raise BranchHistoryError("checkpoint generation is missing or invalid")
    if type(through_turn) is not int or through_turn < 0:
        raise BranchHistoryError("checkpoint through_turn is missing or invalid")
    _validate_expected_fields(value, expected)
    entries = value.get("entries")
    if not isinstance(entries, list) or not all(isinstance(item, Mapping) for item in entries):
        raise BranchHistoryError("rollover manifest has no valid entries")
    return [
        {
            "role": "summary",
            "content": json.dumps(entry, sort_keys=True, ensure_ascii=False),
        }
        for entry in entries
    ]


def _checkpoint_messages(value: Mapping[str, Any], **expected: Any) -> list[dict[str, str]]:
    """Return the role/content transcript of one validated checkpoint."""
    if value.get("schema") == "cambium.cast-rollover.v1":
        return _rollover_messages(value, expected)
    has_transcript = value.get("transcript") is not None
    meta = value.get("meta")
    header: Mapping[str, Any] = meta if not has_transcript and isinstance(meta, Mapping) else value
    generation = header.get("generation")
    if type(generation) is not int or generation <= 0:
        raise BranchHistoryError("checkpoint generation is missing or invalid")
    turn = header.get("turn")
    min_turn = 1 if has_transcript else 0
    if type(turn) is not int or turn < min_turn:
        raise BranchHistoryError("checkpoint turn is missing or invalid")
    _validate_expected_fields(header, expected)
    candidates: Any = value.get("transcript")
    if candidates is None:
        source = value.get("content")
        source = source if isinstance(source, Mapping) else value
        candidates = [
            *(source.get("provider_messages") or []),
            *(source.get("continuation_suffix") or []),
        ]
    if not isinstance(candidates, list):
        raise BranchHistoryError("checkpoint has no transcript")
    return [
        {"role": message["role"], "content": message["content"]}
        for message in candidates
        if isinstance(message, Mapping)
        and isinstance(message.get("role"), str)
        and isinstance(message.get("content"), str)
    ]


def _tool_exchange(
    messages: Sequence[Mapping[str, str]], tool: str, batch_index: int
) -> tuple[str, str]:
    """Return the latest assistant call to ``tool`` and its batch observation."""
    for index in range(len(messages) - 1, -1, -1):
        message = messages[index]
        if message["role"] != "assistant":
            continue
        try:
            action = json.loads(message["content"])
        except (json.JSONDecodeError, RecursionError):
            continue
        if not isinstance(action, Mapping) or action.get("type") != "tool_call":
            continue
        calls = action.get("calls") if "calls" in action else [action]
        if not isinstance(calls, list) or not 0 <= batch_index < len(calls):
            continue
        call = calls[batch_index]
        if not isinstance(call, Mapping) or call.get("name") != tool:
            continue
        observations: list[str] = []
        for candidate in messages[index + 1 :]:
            if candidate["role"] == "assistant" or len(observations) > batch_index:
                break
            if candidate["role"] == "user" and candidate["content"].startswith("tool "):
                observations.append(candidate["content"])
        observation = observations[batch_index] if len(observations) > batch_index else ""
        return message["content"], observation
    return "", ""


def _stream_verified_slice(
    candidate: Path,
    *,
    output_sha256: str,
    output_bytes: int,
    offset: int,
    limit: int,
) -> tuple[str, int | None]:
    start = min(offset, output_bytes)
    page_end = min(start + limit, output_bytes)
    digest = hashlib.sha256()
    page_parts: list[bytes] = []
    pos = 0
    try:
        with candidate.open("rb") as handle:
            while chunk := handle.read(64 * 1024):
                digest.update(chunk)
                chunk_end = pos + len(chunk)
                if chunk_end > start and pos < page_end:
                    page_parts.append(chunk[max(0, start - pos) : min(len(chunk), page_end - pos)])
                pos = chunk_end
                if pos > MAX_CHECKPOINT_BYTES:
                    raise BranchHistoryError(
                        f"tool output artifact exceeds {MAX_CHECKPOINT_BYTES} bytes"
                    )
    except OSError as exc:
        raise BranchHistoryError("tool output artifact cannot be read") from exc
    if pos != output_bytes:
        raise BranchHistoryError("tool output artifact byte count does not match durable evidence")
    if digest.hexdigest() != output_sha256:
        raise BranchHistoryError("tool output artifact digest does not match durable evidence")
    page = b"".join(page_parts)
    end = start + len(page)
    return page.decode("utf-8", errors="replace"), end if end < output_bytes else None


def _artifact_page(root: Path, event: _Event, *, offset: int, limit: int) -> tuple[str, int | None]:
    """Read one byte page from a verified artifact snapshot."""
    payload = event.payload
    output_ref = _name(payload.get("output_ref"))
    output_sha256 = payload.get("output_sha256")
    output_bytes = payload.get("output_bytes")
    if (
        output_ref is None
        or not isinstance(output_sha256, str)
        or re.fullmatch(r"[0-9a-f]{64}", output_sha256) is None
        or type(output_bytes) is not int
        or output_bytes < 0
    ):
        raise BranchHistoryError("tool output artifact metadata is invalid")
    if output_bytes > MAX_CHECKPOINT_BYTES:
        raise BranchHistoryError(f"tool output artifact exceeds {MAX_CHECKPOINT_BYTES} bytes")

    relative = Path(output_ref)
    if relative.is_absolute() or not relative.parts or ".." in relative.parts:
        raise BranchHistoryError("tool output artifact ref is invalid")
    session_root = (root / event.session if event.session else root).resolve()
    current = session_root
    for component in relative.parts:
        current /= component
        try:
            info = current.lstat()
        except FileNotFoundError as exc:
            raise BranchHistoryError("tool output artifact is missing") from exc
        if stat.S_ISLNK(info.st_mode):
            raise BranchHistoryError("tool output artifact must not traverse symlinks")
    try:
        candidate = (session_root / relative).resolve()
        candidate.relative_to(session_root)
    except (OSError, ValueError) as exc:
        raise BranchHistoryError("tool output artifact escapes its session") from exc
    if not candidate.is_file() or candidate.is_symlink():
        raise BranchHistoryError("tool output artifact is unavailable")
    if candidate.stat().st_size != output_bytes:
        raise BranchHistoryError("tool output artifact byte count does not match durable evidence")
    return _stream_verified_slice(
        candidate,
        output_sha256=output_sha256,
        output_bytes=output_bytes,
        offset=offset,
        limit=limit,
    )


def _resolve_confined_relative(session_root: Path, relative: Path) -> Path:
    if not relative.parts or ".." in relative.parts:
        raise BranchHistoryError("checkpoint path escapes its session")
    current = session_root
    for component in relative.parts:
        current /= component
        try:
            info = current.lstat()
        except FileNotFoundError as exc:
            raise BranchHistoryError(f"checkpoint not found: {current}") from exc
        except OSError as exc:
            raise BranchHistoryError(f"checkpoint is unreadable: {current}") from exc
        if stat.S_ISLNK(info.st_mode):
            raise BranchHistoryError("checkpoint path must not traverse symlinks")
    try:
        resolved = current.resolve()
        resolved.relative_to(session_root)
    except (OSError, ValueError) as exc:
        raise BranchHistoryError("checkpoint path escapes its session") from exc
    return resolved


def _contained_checkpoint_path(
    root: Path, session: str, state_ref: str, *, under_checkpoints: bool = False
) -> Path:
    if not isinstance(state_ref, str) or not state_ref:
        raise BranchHistoryError("checkpoint state_ref is missing")
    session_root = (root / session if session else root).resolve()
    raw = Path(state_ref).expanduser()
    if raw.is_absolute():
        try:
            relative = raw.relative_to(session_root)
        except ValueError as exc:
            raise BranchHistoryError("checkpoint path escapes its session") from exc
        return _resolve_confined_relative(session_root, relative)
    if not raw.parts or ".." in raw.parts:
        raise BranchHistoryError("checkpoint path escapes its session")
    if under_checkpoints and raw.parts[0] != ".cambium":
        try:
            return _resolve_confined_relative(session_root, Path(".cambium") / "checkpoints" / raw)
        except BranchHistoryError as exc:
            if "not found" not in str(exc):
                raise
    return _resolve_confined_relative(session_root, raw)


def _validated_exchange(
    tool_event: _Event,
    checkpoint: _Event | None,
    identity: tuple[str, int, int, int],
    ref: Any,
    *,
    root: Path,
) -> tuple[str, bool, str, str]:
    """Return the tool name, outcome, and recorded exchange proven by a checkpoint."""
    task_id, generation, turn, batch_index = identity
    tool_name = tool_event.payload.get("tool")
    if not isinstance(tool_name, str) or not tool_name.strip():
        raise BranchHistoryError("tool event has no valid tool name")
    tool_ok = tool_event.payload.get("ok")
    if type(tool_ok) is not bool:
        raise BranchHistoryError("tool event has no valid boolean result")
    if checkpoint is None:
        raise BranchHistoryError(f"tool call has no matching checkpoint evidence: {ref}")
    state_ref = checkpoint.payload["state_ref"]
    if not state_ref:
        raise BranchHistoryError(f"tool call checkpoint has no state_ref: {ref}")
    checkpoint_path = _contained_checkpoint_path(root, checkpoint.session, state_ref)
    messages = _checkpoint_messages(
        _regular_json(checkpoint_path),
        task_id=task_id,
        generation=generation,
        turn=turn,
    )
    action, observation = _tool_exchange(messages, tool_name, batch_index)
    if not action:
        raise BranchHistoryError(f"tool call has no matching assistant action: {ref}")
    if not observation:
        raise BranchHistoryError(f"tool call has no matching observation: {ref}")
    header = _TOOL_OBSERVATION_RE.match(observation)
    if header is None:
        raise BranchHistoryError("recorded tool observation is missing its exact header")
    if header.group("name") != tool_name:
        raise BranchHistoryError("recorded tool observation does not match the tool event")
    if (header.group("ok").casefold() == "true") != tool_ok:
        raise BranchHistoryError("recorded tool observation disagrees with the tool event")
    return tool_name, tool_ok, action, observation


def _read_tool(
    events: Iterable[_Event], ref: Any, *, root: Path, output_offset: int, output_limit: int
) -> str:
    task_id, generation, turn, batch_index, session = parse_tool_ref(ref)
    identity = (task_id, generation, turn, batch_index)
    latest: dict[str, _Event] = {}
    sessions: set[str] = set()
    checkpoints: dict[str, _Event] = {}
    for event in events:
        if event.task_id != task_id or (session is not None and event.session != session):
            continue
        if event.kind in {"tool_event", "tool_output_artifact"}:
            if _tool_identity(event) == identity:
                latest[event.kind] = event
                sessions.add(event.session)
        elif (
            event.kind == "checkpoint"
            and _int(event.payload, "generation") == generation
            and _int(event.payload, "turn") == turn
            and isinstance(event.payload.get("state_ref"), str)
        ):
            checkpoints[event.session] = event
    tool_event = latest.get("tool_event")
    if tool_event is None:
        raise BranchHistoryError(f"tool call not found: {ref}")
    if len(sessions) > 1:
        raise BranchHistoryError(
            "ambiguous tool ref across interactive turns; list tools for scoped refs"
        )
    tool_name, tool_ok, action, observation = _validated_exchange(
        tool_event, checkpoints.get(tool_event.session), identity, ref, root=root
    )
    lines = [
        str(ref),
        f"branch={branch_ref(task_id)} generation={generation} turn={turn} "
        f"batch_index={batch_index}",
        f"tool={tool_name} ok={str(tool_ok).lower()} ",
        f"cmd={tool_event.payload.get('cmd', '-')}",
        "assistant_action:",
        _bounded(action, MAX_MESSAGE_BYTES),
        "tool_observation:",
        _bounded(observation, MAX_MESSAGE_BYTES),
    ]
    artifact = latest.get("tool_output_artifact")
    if artifact is not None:
        page, next_offset = _artifact_page(root, artifact, offset=output_offset, limit=output_limit)
        payload = artifact.payload
        lines += [
            "tool_output_artifact:",
            f"ref={payload['output_ref']} sha256={payload['output_sha256']} "
            f"bytes={payload['output_bytes']} offset={output_offset}",
            page,
        ]
        if next_offset is not None:
            lines.append(f"next_output_offset={next_offset}")
    return _bounded("\n".join(lines))


def _apply_ref_selector(
    ref: str | None,
    session: str | None,
    turn: int | None,
    epoch: int | None,
    event_id: int | None,
) -> tuple[str | None, str | None, int | None, int | None, int | None]:
    if ref is None:
        return None, session, turn, epoch, event_id
    match = _REF_SELECTOR_RE.fullmatch(ref)
    if match is None:
        return ref, session, turn, epoch, event_id
    ref_session = match.group("session")
    if ref_session is not None and session is not None and ref_session != session:
        raise BranchHistoryError("conflicting session scope between ref and session")
    session = ref_session or session
    kind, number = match.group("kind"), int(match.group("num"))
    if number < 1:
        raise BranchHistoryError(f"{kind} selector must be a positive integer")
    if kind == "turn":
        return None, session, number, epoch, event_id
    if kind == "epoch":
        return None, session, turn, number, event_id
    return None, session, turn, epoch, number


def _select_checkpoint_target(
    turn_events: Sequence[_Event],
    epoch_events: Sequence[_Event],
    *,
    root: Path,
    task_id: str,
    session: str | None,
    direct_ref: str | None,
    turn: int | None,
    epoch: int | None,
    event_id: int | None,
) -> tuple[str, Path]:
    all_events = [*turn_events, *epoch_events]
    if direct_ref is not None:
        matched = next(
            (
                ev
                for ev in reversed(all_events)
                if _event_checkpoint_ref(ev) == direct_ref
                or _display_checkpoint_ref(root, ev.session, _event_checkpoint_ref(ev) or "")
                == direct_ref
            ),
            None,
        )
        target_session = (
            matched.session
            if matched is not None
            else (
                session if session is not None else (all_events[-1].session if all_events else "")
            )
        )
        return target_session, _contained_checkpoint_path(
            root, target_session, direct_ref, under_checkpoints=True
        )
    if event_id is not None:
        matches = [ev for ev in all_events if ev.order[1] == event_id]
        if not matches:
            raise BranchHistoryError(f"checkpoint event {event_id} not found for branch: {task_id}")
        if len({ev.session for ev in matches}) > 1:
            raise BranchHistoryError(
                f"ambiguous checkpoint event {event_id} across interactive turns; specify session"
            )
        chosen = matches[-1]
        raw_ref = _event_checkpoint_ref(chosen) or ""
        return chosen.session, _contained_checkpoint_path(
            root, chosen.session, raw_ref, under_checkpoints=chosen.kind != "checkpoint"
        )
    if epoch is not None:
        selected = next(
            (ev for ev in reversed(epoch_events) if _int(ev.payload, "epoch") == epoch), None
        )
        if selected is None:
            raise BranchHistoryError(f"epoch {epoch} checkpoint not found for branch: {task_id}")
        return selected.session, _contained_checkpoint_path(
            root, selected.session, selected.payload["checkpoint_ref"], under_checkpoints=True
        )
    if turn is not None:
        selected = next(
            (ev for ev in reversed(turn_events) if _int(ev.payload, "turn") == turn), None
        ) or next((ev for ev in reversed(epoch_events) if _int(ev.payload, "turn") == turn), None)
        if selected is not None:
            raw_ref = _event_checkpoint_ref(selected) or ""
            return selected.session, _contained_checkpoint_path(
                root, selected.session, raw_ref, under_checkpoints=selected.kind != "checkpoint"
            )
        target_session = (
            session if session is not None else (all_events[-1].session if all_events else "")
        )
        disk_ref = f"{_safe_task_id(task_id)}/turn-{turn:03d}.json"
        return target_session, _contained_checkpoint_path(
            root, target_session, disk_ref, under_checkpoints=True
        )
    selected = turn_events[-1] if turn_events else (epoch_events[-1] if epoch_events else None)
    if selected is None:
        raise BranchHistoryError(f"branch has no retrievable checkpoint: {task_id}")
    raw_ref = _event_checkpoint_ref(selected) or ""
    return selected.session, _contained_checkpoint_path(
        root, selected.session, raw_ref, under_checkpoints=selected.kind != "checkpoint"
    )


def _latest_transcript(
    events: Iterable[_Event],
    task_id: str,
    offset: int,
    limit: int,
    *,
    root: Path,
    session: str | None = None,
    ref: str | None = None,
    turn: int | None = None,
    epoch: int | None = None,
    event_id: int | None = None,
) -> str:
    direct_ref, session, turn, epoch, event_id = _apply_ref_selector(
        ref, session, turn, epoch, event_id
    )
    turn_events: list[_Event] = []
    epoch_events: list[_Event] = []
    for event in events:
        if event.task_id != task_id or (session is not None and event.session != session):
            continue
        if event.kind == "checkpoint" and isinstance(event.payload.get("state_ref"), str):
            turn_events.append(event)
        elif event.kind in {"context_checkpoint", "context_epoch_advanced"} and isinstance(
            event.payload.get("checkpoint_ref"), str
        ):
            epoch_events.append(event)
    selected_session, checkpoint_path = _select_checkpoint_target(
        turn_events,
        epoch_events,
        root=root,
        task_id=task_id,
        session=session,
        direct_ref=direct_ref,
        turn=turn,
        epoch=epoch,
        event_id=event_id,
    )
    messages = _checkpoint_messages(_regular_json(checkpoint_path), task_id=task_id)
    rows = [
        f"[{index}] {message['role']}\n{_bounded(message['content'], MAX_MESSAGE_BYTES)}"
        for index, message in enumerate(messages[offset : offset + limit], start=offset)
    ]
    session_part = f" session={selected_session}" if selected_session else ""
    header = f"branch={branch_ref(task_id)}{session_part} messages={len(messages)}"
    return _page(header, rows, offset, len(messages))


def _list_checkpoints(
    events: Iterable[_Event],
    task_id: str | None,
    session: str | None,
    offset: int,
    limit: int,
    *,
    root: Path,
) -> str:
    rows: list[str] = []
    seen: set[tuple[str, str]] = set()
    scopes: list[tuple[str, str]] = []
    for event in events:
        if event.task_id is None:
            continue
        if task_id is not None and event.task_id != task_id:
            continue
        if session is not None and event.session != session:
            continue
        scope = (event.session, event.task_id)
        if scope not in scopes:
            scopes.append(scope)
        raw_ref = _event_checkpoint_ref(event)
        if raw_ref is None:
            continue
        display = _display_checkpoint_ref(root, event.session, raw_ref)
        seen.add((event.session, display))
        branch_id = (
            f"{branch_ref(event.task_id)}@{event.session}"
            if event.session
            else branch_ref(event.task_id)
        )
        rows.append(
            f"{display} branch={branch_id} kind={event.kind} "
            f"turn={_int(event.payload, 'turn')} epoch={_int(event.payload, 'epoch')} "
            f"event={event.order[1]}"
        )
    for ev_session, ev_task_id in scopes:
        disk_checkpoints, rollovers = _discover_task_files(root, ev_session, ev_task_id)
        branch_id = (
            f"{branch_ref(ev_task_id)}@{ev_session}" if ev_session else branch_ref(ev_task_id)
        )
        for ref_name in (*disk_checkpoints, *rollovers):
            if (ev_session, ref_name) in seen:
                continue
            seen.add((ev_session, ref_name))
            kind = "rollover" if "/rollovers/" in ref_name else "disk"
            rows.append(f"{ref_name} branch={branch_id} kind={kind}")
    return _page(f"checkpoints={len(rows)}", rows[offset : offset + limit], offset, len(rows))


def _list_rollovers(
    events: Iterable[_Event],
    task_id: str | None,
    session: str | None,
    offset: int,
    limit: int,
    *,
    root: Path,
) -> str:
    scopes: list[tuple[str, str]] = []
    for event in events:
        if event.task_id is None:
            continue
        if task_id is not None and event.task_id != task_id:
            continue
        if session is not None and event.session != session:
            continue
        scope = (event.session, event.task_id)
        if scope not in scopes:
            scopes.append(scope)
    if not scopes and task_id is not None:
        scopes.append((session or "", task_id))
    rows: list[str] = []
    for ev_session, ev_task_id in scopes:
        _checkpoints, rollovers = _discover_task_files(root, ev_session, ev_task_id)
        branch_id = (
            f"{branch_ref(ev_task_id)}@{ev_session}" if ev_session else branch_ref(ev_task_id)
        )
        for ref_name in rollovers:
            path = _contained_checkpoint_path(root, ev_session, ref_name, under_checkpoints=True)
            doc = _regular_json(path)
            entries = doc.get("entries")
            count = len(entries) if isinstance(entries, list) else 0
            through_turn = _int(doc, "through_turn")
            sha = _name(doc.get("source_sha256")) or "-"
            rows.append(
                f"{ref_name} branch={branch_id} through_turn={through_turn} "
                f"entries={count} source_sha256={sha[:16]}"
            )
    return _page(f"rollovers={len(rows)}", rows[offset : offset + limit], offset, len(rows))


def query_branch_history(session_dir: Path | str, arguments: Mapping[str, Any]) -> str:
    """Read existing branch, tool and transcript history; never reruns a tool."""
    try:
        action = HistoryAction(arguments.get("action", ""))
    except (TypeError, ValueError):
        choices = ", ".join(action.value for action in HistoryAction)
        raise BranchHistoryError(f"action must be one of: {choices}") from None
    root = Path(session_dir).expanduser().resolve()
    if _TURN_DIR_RE.fullmatch(root.name):
        root = root.parent
    offset = _int_arg(arguments, "offset", 0, (0, None), _OFFSET_ERROR)
    limit = _int_arg(
        arguments,
        "limit",
        20,
        (1, MAX_HISTORY_ROWS),
        f"limit must be between 1 and {MAX_HISTORY_ROWS}",
    )
    raw_task_id = arguments.get("task_id")
    if raw_task_id is not None and not _name(raw_task_id):
        raise BranchHistoryError("task_id must be a non-empty string")
    task_id, session = _parse_task_scope(raw_task_id, arguments.get("session"))
    raw_ref = arguments.get("ref")
    if raw_ref is None:
        raw_ref = arguments.get("checkpoint_ref")
    if raw_ref is not None and not _name(raw_ref):
        raise BranchHistoryError("ref must be a non-empty string")

    events = _events(root)
    match action:
        case HistoryAction.BRANCHES:
            return _list_branches(events, offset, limit, root=root)
        case HistoryAction.TOOLS:
            return _list_tools(events, task_id, session, offset, limit)
        case HistoryAction.TOOL:
            return _read_tool(
                events,
                arguments.get("ref"),
                root=root,
                output_offset=_int_arg(arguments, "output_offset", 0, (0, None), _OFFSET_ERROR),
                output_limit=_int_arg(
                    arguments,
                    "output_limit",
                    MAX_MESSAGE_BYTES,
                    (1, MAX_ARTIFACT_PAGE_BYTES),
                    f"output_limit must be between 1 and {MAX_ARTIFACT_PAGE_BYTES} bytes",
                ),
            )
        case HistoryAction.TRANSCRIPT:
            if task_id is None:
                raise BranchHistoryError("branch_history action=transcript requires task_id")
            return _latest_transcript(
                events,
                task_id,
                offset,
                limit,
                root=root,
                session=session,
                ref=raw_ref,
                turn=_optional_pos_int(arguments, "turn"),
                epoch=_optional_pos_int(arguments, "epoch"),
                event_id=_optional_pos_int(arguments, "event_id"),
            )
        case HistoryAction.CHECKPOINTS:
            return _list_checkpoints(events, task_id, session, offset, limit, root=root)
        case HistoryAction.ROLLOVERS:
            return _list_rollovers(events, task_id, session, offset, limit, root=root)


__all__ = [
    "BranchHistoryError",
    "HistoryAction",
    "branch_ref",
    "query_branch_history",
    "session_event_stores",
    "tool_ref",
]
