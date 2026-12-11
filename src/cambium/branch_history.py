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
from dataclasses import dataclass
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
_TOOL_OBSERVATION_RE = re.compile(
    r"\Atool (?P<name>\S+) ok=(?P<ok>true|false)(?:\n|\Z)", re.IGNORECASE
)
_EXIT_SUCCESS_REASONS = frozenset({"done", "succeeded", "success"})
_OFFSET_ERROR = "offset must be a non-negative integer"


class HistoryAction(StrEnum):
    """Queries exposed by the branch-history tool."""

    BRANCHES = "branches"
    TOOLS = "tools"
    TOOL = "tool"
    TRANSCRIPT = "transcript"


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
    parent_task_id: str | None = None
    status: str = "unknown"
    provider: str | None = None
    context_mode: str | None = None
    placement: str | None = None
    last_turn: int = 0
    tool_count: int = 0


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
    for field in ("context_mode", "placement"):
        value = payload.get(prefix + field)
        if not isinstance(value, str):
            value = payload.get(field)
        if isinstance(value, str) and (resolved or getattr(branch, field) is None):
            setattr(branch, field, value)


def _terminal_status(event: _Event) -> str | None:
    """Project one durable terminal event to a truthful branch status.

    Returns ``None`` for events that carry no terminal verdict.
    """
    payload = event.payload
    match event.kind:
        case "task_failed" | "worker_failed" | "child_failed" | "worker_terminated":
            return "failed"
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


def _record_branch_event(branches: dict[str, _Branch], event: _Event) -> None:
    """Fold one event into the branch rows it names.

    Child lifecycle verdicts are often emitted by the parent supervisor.  The
    payload's child identity is therefore authoritative when one is present;
    using the envelope owner for ``child_rejected`` would incorrectly mark the
    parent branch instead of the rejected child.
    """

    def get(task_id: str) -> _Branch:
        return branches.setdefault(task_id, _Branch(task_id))

    payload = event.payload
    if event.task_id is not None:
        owner = get(event.task_id)
        owner.last_turn = max(owner.last_turn, _int(payload, "turn"))
        if event.kind == "tool_event":
            owner.tool_count += 1
        provider = _name(payload.get("provider"))
        if event.kind == "usage_event" and provider is not None:
            owner.provider = provider
    child = _name(payload.get("child_task_id"))
    parent = _name(payload.get("parent_task_id") or event.task_id)
    target = event.task_id
    if event.kind == "child_admitted" and child is not None:
        get(child).parent_task_id = parent
        _set_context_policy(get(child), payload, resolved=False)
    elif event.kind == "context_fork" and child is not None:
        _set_context_policy(get(child), payload, resolved=True)
    elif event.kind in {"child_failed", "child_rejected"}:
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


def _list_branches(events: Iterable[_Event], offset: int, limit: int) -> str:
    branches: dict[str, _Branch] = {}
    for event in events:
        _record_branch_event(branches, event)
    rows = sorted(branches.values(), key=lambda row: (row.parent_task_id or "", row.task_id))
    lines = [
        f"{branch_ref(row.task_id)} parent={row.parent_task_id or '-'} status={row.status} "
        f"provider={row.provider or '-'} context={row.context_mode or '-'} "
        f"placement={row.placement or '-'} tools={row.tool_count} turn={row.last_turn}"
        for row in rows[offset : offset + limit]
    ]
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


def _list_tools(events: Iterable[_Event], task_id: str | None, offset: int, limit: int) -> str:
    lines: list[str] = []
    total = 0
    for event in events:
        if event.kind != "tool_event" or event.task_id is None:
            continue
        if task_id is not None and event.task_id != task_id:
            continue
        if offset <= total < offset + limit:
            branch, generation, turn, batch_index = _tool_identity(event)
            payload = event.payload
            lines.append(
                f"{tool_ref(branch, generation, turn, batch_index, session=event.session)} "
                f"branch={branch_ref(branch)} tool={payload.get('tool', '-')} "
                f"ok={str(bool(payload.get('ok'))).lower()} "
                f"duration_ms={_int(payload, 'duration_ms')} cmd={payload.get('cmd', '-')}"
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


def _checkpoint_messages(value: Mapping[str, Any], **expected: Any) -> list[dict[str, str]]:
    """Return the role/content transcript of one validated checkpoint."""
    for key in ("generation", "turn"):
        actual = value.get(key)
        if type(actual) is not int or actual <= 0:
            raise BranchHistoryError(f"checkpoint {key} is missing or invalid")
    for key, wanted in expected.items():
        actual = value.get(key)
        if actual is not None and (type(actual) is not type(wanted) or actual != wanted):
            raise BranchHistoryError(f"checkpoint {key} does not match the recorded tool exchange")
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

    digest = hashlib.sha256()
    try:
        with candidate.open("rb") as handle:
            while chunk := handle.read(64 * 1024):
                digest.update(chunk)
            if digest.hexdigest() != output_sha256:
                raise BranchHistoryError(
                    "tool output artifact digest does not match durable evidence"
                )
            start = min(offset, output_bytes)
            handle.seek(start)
            page = handle.read(limit)
    except OSError as exc:
        raise BranchHistoryError("tool output artifact cannot be read") from exc
    end = start + len(page)
    return page.decode("utf-8", errors="replace"), end if end < output_bytes else None


def _contained_checkpoint_path(root: Path, session: str, state_ref: str) -> Path:
    if not isinstance(state_ref, str) or not state_ref:
        raise BranchHistoryError("checkpoint state_ref is missing")
    session_root = (root / session if session else root).resolve()
    raw = Path(state_ref).expanduser()
    candidate = raw if raw.is_absolute() else session_root / raw
    try:
        relative = candidate.relative_to(session_root)
    except ValueError as exc:
        raise BranchHistoryError("checkpoint path escapes its session") from exc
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


def _latest_transcript(
    events: Iterable[_Event], task_id: str, offset: int, limit: int, *, root: Path
) -> str:
    checkpoint: _Event | None = None
    for event in events:
        if (
            event.kind == "checkpoint"
            and event.task_id == task_id
            and isinstance(event.payload.get("state_ref"), str)
        ):
            checkpoint = event
    if checkpoint is None:
        raise BranchHistoryError(f"branch has no retrievable checkpoint: {task_id}")
    checkpoint_path = _contained_checkpoint_path(
        root, checkpoint.session, checkpoint.payload["state_ref"]
    )
    messages = _checkpoint_messages(_regular_json(checkpoint_path), task_id=task_id)
    rows = [
        f"[{index}] {message['role']}\n{_bounded(message['content'], MAX_MESSAGE_BYTES)}"
        for index, message in enumerate(messages[offset : offset + limit], start=offset)
    ]
    header = f"branch={branch_ref(task_id)} messages={len(messages)}"
    return _page(header, rows, offset, len(messages))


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
    task_id = arguments.get("task_id")
    if task_id is not None and not _name(task_id):
        raise BranchHistoryError("task_id must be a non-empty string")

    events = _events(root)
    match action:
        case HistoryAction.BRANCHES:
            return _list_branches(events, offset, limit)
        case HistoryAction.TOOLS:
            return _list_tools(events, task_id, offset, limit)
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
            return _latest_transcript(events, task_id, offset, limit, root=root)


__all__ = [
    "BranchHistoryError",
    "HistoryAction",
    "branch_ref",
    "query_branch_history",
    "session_event_stores",
    "tool_ref",
]
