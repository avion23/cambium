"""Worker wire transport, task lifecycle streaming, and fenced Git publication."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import subprocess
import sys
import threading
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

from cambium.auth import scrub_environment
from cambium.checkpoints import (
    MAX_ENVELOPE_ITEMS,
    MAX_RESPONSE_CHUNKS,
    MAX_RESPONSE_TOTAL_BYTES,
    ContextCheckpoint,
    cap_utf8,
    split_response_chunks,
    write_epoch_checkpoint,
)
from cambium.fencing import is_cache_artifact_path
from cambium.ipc import MAX_LINE_BYTES, MessageTooLong, make_request_id, read_message, write_message
from cambium.tools import ToolContext, ToolResult, run_tool
from cambium.worker_actions import EFFECTFUL_TOOL_NAMES, cumulative_provider_metadata
from cambium.worker_config import (
    HEARTBEAT_INTERVAL_S,
    IDLE_TIMEOUT_S,
    INIT_TIMEOUT_S,
    MAX_CMD_BYTES,
    MAX_ENVELOPE_FIELD_CHARS,
    MAX_SUMMARY_CHARS,
    PHASE_HEARTBEAT_INTERVAL_S,
    PROTO,
    TOOL_OUTPUT_DELTA_INTERVAL_S,
    AgentConfig,
    ChildProposalError,
    GenerationFenceError,
    TaskStatus,
    cap_diff,
    env_float,
    exit_code_for,
    fenced_git,
    git,
    merge_task_config,
    require_generation,
)

logger = logging.getLogger(__name__)
_HEARTBEAT_DRAIN_TIMEOUT_S = 0.25


class CancellationEvent(threading.Event):
    """Distinguish a supervisor cancellation from ordinary task completion."""

    def __init__(self) -> None:
        super().__init__()
        self.cancel_requested = False

    def request_cancel(self) -> None:
        self.cancel_requested = True
        self.set()


class HeartbeatProgress(Protocol):
    """Read-only view of the provider loop's progress for wire heartbeats."""

    @property
    def turn(self) -> int: ...
    @property
    def tool(self) -> str | None: ...
    @property
    def status(self) -> str: ...
    def phase_snapshot(
        self,
    ) -> tuple[str | None, str | None, int, str | None, str | None, bool | None]: ...


def _monotonic_ms() -> int:
    return time.monotonic_ns() // 1_000_000


async def send(writer: asyncio.StreamWriter, msg: dict[str, Any]) -> None:
    # Write synchronously; never await drain inline. drain() backpressure
    # must not slow (or fail) the tool path or the heartbeat cadence — the
    # transport flushes buffered bytes as the pipe becomes writable, and the
    # heartbeat loop performs the only capped, guarded drain.
    write_message(writer, msg)


def _external_stop_requested(stop: threading.Event) -> bool:
    return isinstance(stop, CancellationEvent) and stop.cancel_requested


def _cancel_control_message(msg: Any) -> bool:
    """Return whether a ready wire message requests task cancellation."""
    if not isinstance(msg, dict):
        return False
    mtype = msg.get("type")
    if mtype in {"cancel", "shutdown"}:
        return True
    payload = msg.get("payload")
    return mtype == "steer" and isinstance(payload, dict) and payload.get("action") == "cancel"


def _display_cmd(name: str, args: dict[str, Any]) -> str:
    """Return the bounded shell command shown to observers."""
    if name != "run_shell":
        return ""
    cmd = args.get("cmd")
    if isinstance(cmd, list):
        raw = " ".join(str(token) for token in cmd)
        return cap_utf8(raw, MAX_CMD_BYTES)
    if isinstance(cmd, str):
        return cap_utf8(cmd, MAX_CMD_BYTES)
    return ""


async def emit_tool_event(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    name: str,
    args: dict[str, Any],
    turn: int,
    tool_result: ToolResult,
    batch_index: int = 0,
) -> None:
    message: dict[str, Any] = {
        "type": "tool_event",
        "task_id": config.task_id,
        "generation": config.generation,
        "tool": name,
        "cmd": _display_cmd(name, args),
        "turn": turn,
        "batch_index": batch_index,
        "ok": bool(tool_result.ok),
        "duration_ms": int(tool_result.duration_ms),
    }
    if (
        tool_result.output_ref is not None
        and tool_result.output_sha256 is not None
        and tool_result.output_bytes is not None
    ):
        message.update(
            output_ref=tool_result.output_ref,
            output_sha256=tool_result.output_sha256,
            output_bytes=tool_result.output_bytes,
        )
    await send(writer, message)


def _tool_lifecycle_identity(
    config: AgentConfig,
    name: str,
    turn: int,
    batch_index: int,
) -> tuple[str, str]:
    """Return opaque batch/tool ids for one effectful invocation.

    The identity includes only protocol coordinates, never command or
    argument data.  Repeating the same call in a later turn therefore gets a
    distinct id while a generation restart can still recognise a persisted
    lifecycle row by its stable coordinates.
    """
    batch_identity = {
        "task_id": config.task_id,
        "generation": config.generation,
        "turn": turn,
    }
    batch_id = hashlib.sha256(
        json.dumps(batch_identity, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    tool_identity = {
        **batch_identity,
        "batch_index": batch_index,
        "tool": name,
    }
    tool_id = hashlib.sha256(
        json.dumps(tool_identity, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    return batch_id, tool_id


async def await_tool_lifecycle_ack(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    name: str,
    turn: int,
    batch_index: int,
    batch_size: int,
    phase: str,
    ack_waiters: dict[tuple[str, str], asyncio.Future[dict[str, Any]]],
    tool_result: ToolResult | None = None,
) -> tuple[str, str]:
    """Durably gate one effectful call on its supervisor lifecycle row."""
    if phase not in {"started", "finished"}:
        raise ValueError("invalid tool lifecycle phase")
    batch_id, tool_id = _tool_lifecycle_identity(config, name, turn, batch_index)
    loop = asyncio.get_running_loop()
    key = (phase, tool_id)
    if key in ack_waiters:
        raise RuntimeError("duplicate tool lifecycle identity")
    waiter = loop.create_future()
    ack_waiters[key] = waiter
    message: dict[str, Any] = {
        "type": f"tool_{phase}",
        "task_id": config.task_id,
        "generation": config.generation,
        "tool_id": tool_id,
        "batch_id": batch_id,
        "tool": name,
        "turn": turn,
        "batch_index": batch_index,
        "batch_size": batch_size,
    }
    if phase == "finished":
        # Result metadata is bounded and contains no command, arguments, or
        # tool output.  Output remains on the existing tool_event path.
        message["ok"] = bool(tool_result.ok) if tool_result is not None else False
        message["duration_ms"] = (
            max(0, int(tool_result.duration_ms)) if tool_result is not None else 0
        )
    await send(writer, message)
    try:
        ack = await waiter
    finally:
        ack_waiters.pop(key, None)
    if ack.get("ok") is not True:
        raise RuntimeError(f"tool lifecycle {phase} was not durably acknowledged")
    return batch_id, tool_id


async def run_tool_with_lifecycle(
    name: str,
    arguments: dict[str, Any],
    ctx: ToolContext,
    *,
    writer: asyncio.StreamWriter | None,
    config: AgentConfig,
    turn: int,
    batch_index: int,
    batch_size: int,
    ack_waiters: dict[tuple[str, str], asyncio.Future[dict[str, Any]]] | None,
) -> ToolResult:
    """Run one tool and bracket effectful calls with durable lifecycle rows."""
    if name not in EFFECTFUL_TOOL_NAMES:
        return await run_tool(name, arguments, ctx)
    if writer is None or ack_waiters is None:
        # Direct unit callers do not have a supervisor transport.  Keep their
        # existing execution seam; real worker runs always supply both.
        return await run_tool(name, arguments, ctx)
    await await_tool_lifecycle_ack(
        writer,
        config,
        name,
        turn,
        batch_index,
        batch_size,
        "started",
        ack_waiters,
    )
    if ctx.hard_deadline is not None and time.monotonic() >= ctx.hard_deadline:
        return ToolResult(ok=False, error="tool not started: task hard wall deadline exceeded")
    try:
        tool_result = await run_tool(name, arguments, ctx)
    except asyncio.CancelledError:
        raise
    except GenerationFenceError:
        raise
    except Exception as exc:
        tool_result = ToolResult(ok=False, error=f"{name} failed: {exc}")
    return tool_result


async def finish_tool_lifecycle(
    writer: asyncio.StreamWriter | None,
    config: AgentConfig,
    name: str,
    turn: int,
    batch_index: int,
    batch_size: int,
    tool_result: ToolResult,
    ack_waiters: dict[tuple[str, str], asyncio.Future[dict[str, Any]]] | None,
) -> None:
    """Persist the terminal lifecycle row after the existing tool event."""
    if name not in EFFECTFUL_TOOL_NAMES or writer is None or ack_waiters is None:
        return
    # The supervisor handles stdout frames in order. Callers invoke this only
    # after `emit_tool_event`, so large-output artifacts remain ahead of the
    # critical finished row and the following checkpoint.
    await await_tool_lifecycle_ack(
        writer,
        config,
        name,
        turn,
        batch_index,
        batch_size,
        "finished",
        ack_waiters,
        tool_result,
    )


def _emit_tool_output_delta(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    name: str,
    turn: int,
    stream_name: str,
    delta: str,
) -> None:
    """Forward one already-bounded process-output tail to the supervisor."""
    write_message(
        writer,
        {
            "type": "tool_output_delta",
            "task_id": config.task_id,
            "generation": config.generation,
            "tool": name,
            "turn": turn,
            "stream": stream_name,
            "delta": delta,
            "monotonic_ms": _monotonic_ms(),
        },
    )


def tool_progress_callback(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    name: str,
    turn: int,
) -> Callable[[str, str], Any]:
    """Throttle process tails to at most ten wire updates per second.

    Delivery must never block or fail the tool: the callback is synchronous
    and only writes to the transport buffer (no ``drain``). Tails arriving
    inside the throttle window go into a bounded pending slot per stream
    (drop-oldest); the agent loop flushes that pending tail before the
    tool's completion event, so the newest content is always the last
    emitted delta and history never shows a cross-tool mixture.
    """
    last_emit = float("-inf")
    pending: dict[str, str] = {}

    def _progress(stream_name: str, delta: str) -> None:
        nonlocal last_emit
        now = time.monotonic()
        if now - last_emit < TOOL_OUTPUT_DELTA_INTERVAL_S:
            pending[stream_name] = delta
            return
        last_emit = now
        stale = pending.pop(stream_name, None)
        if stale is not None:
            # The held tail is older than this delta: emit it first so the
            # last emitted delta is always the newest content.
            _emit_tool_output_delta(writer, config, name, turn, stream_name, stale)
        _emit_tool_output_delta(writer, config, name, turn, stream_name, delta)

    async def flush() -> None:
        for stream_name in list(pending):
            delta = pending.pop(stream_name)
            _emit_tool_output_delta(writer, config, name, turn, stream_name, delta)

    _progress.flush = flush  # type: ignore[attr-defined]
    return _progress


def terminal_action_record(action: Mapping[str, Any]) -> dict[str, Any]:
    """Return the bounded terminal action metadata sent to the supervisor."""
    summary = action.get("summary")
    if not isinstance(summary, str):
        summary = ""
    return {
        "type": "finish",
        "objective_met": action.get("objective_met") is True,
        "summary_present": bool(summary),
        "summary": cap_utf8(summary, MAX_SUMMARY_CHARS),
    }


def _collect_worktree_changes(worktree: Path) -> tuple[list[str], list[str], str | None]:
    """Return ``(changed, unstaged, failure_reason)`` excluding ``.cambium``/cache artifacts."""
    status_proc = subprocess.run(
        [
            "git",
            "-c",
            "core.hooksPath=/dev/null",
            "status",
            "--porcelain=v1",
            "--untracked-files=all",
            "-z",
        ],
        cwd=worktree,
        capture_output=True,
        text=True,
        env=scrub_environment(),
    )
    if status_proc.returncode != 0:
        return [], [], f"git status failed: {status_proc.stderr.strip()}"
    changed: list[str] = []
    unstaged: list[str] = []
    records = iter(status_proc.stdout.split("\0"))
    for record in records:
        if not record:
            continue
        path = record[3:] if len(record) > 3 else ""
        paths = [path]
        if any(code in {"R", "C"} for code in record[:2]):
            paths.append(next(records, ""))
        excluded = any(
            item == ".cambium" or item.startswith(".cambium/") or is_cache_artifact_path(item)
            for item in paths
        )
        # Commit consumes the entire index, including paths skipped below.
        # Fail without resetting the index or deleting the worker's data.
        if excluded and record[0] not in {" ", "?"}:
            return (
                [],
                [],
                "worktree contains a staged excluded artifact; refusing to publish",
            )
        if not path or excluded:
            continue
        changed.append(path)
        # Already-staged deletions have no remaining path for git add.
        if record[1] != " ":
            unstaged.append(path)
    return changed, unstaged, None


def _resolve_and_verify_base_head(
    worktree: Path, scratch: Path, config: AgentConfig
) -> tuple[str | None, str | None]:
    """Resolve ``base_commit`` and verify worktree ``HEAD`` did not advance unfenced."""
    base_commit = config.base_commit
    if not base_commit:
        rc, base, err = git("rev-parse", "main", cwd=scratch)
        if rc != 0:
            return None, f"no main branch in scratch repo: {err}"
        base_commit = base
    rc, head_sha, err = git("rev-parse", "HEAD", cwd=worktree)
    if rc != 0:
        return None, f"cannot resolve worktree HEAD: {err}"
    rc, resolved_base, err = git(
        "rev-parse", "--verify", f"{base_commit}^{{commit}}", cwd=worktree
    )
    if rc != 0:
        return None, f"cannot resolve base_commit {base_commit}: {err}"
    if head_sha != resolved_base:
        return (
            None,
            f"worktree HEAD {head_sha} advanced beyond base_commit "
            f"{resolved_base}; refusing to publish unverified changes",
        )
    return resolved_base, None


def _workspace_differs_from_base(worktree: Path, resolved_base: str) -> tuple[bool, str | None]:
    workspace_differs = False
    for diff_args in (
        ("diff", "--quiet", resolved_base),
        ("diff", "--cached", "--quiet", resolved_base),
    ):
        diff_rc, _diff, diff_err = git(*diff_args, cwd=worktree)
        if diff_rc == 1:
            workspace_differs = True
        elif diff_rc != 0:
            return False, f"git diff failed while checking base_commit: {diff_err}"
    return workspace_differs, None


def _commit_fenced_changes(
    *,
    worktree: Path,
    generation: int,
    worker_identity: str,
    config: AgentConfig,
    unstaged: Sequence[str],
    resolved_base: str,
) -> tuple[str | None, str, bool, str | None]:
    for path in unstaged:
        require_generation(worktree, generation)
        rc, _out, err = fenced_git(worktree, generation, "add", "--", path, cwd=worktree)
        if rc != 0:
            reason = (
                "requires_commit unmet"
                if config.requires_commit
                else f"git add failed for {path}: {err}"
            )
            return None, "", False, reason
    require_generation(worktree, generation)
    rc, _out, err = fenced_git(
        worktree,
        generation,
        "commit",
        "-m",
        f"cambium-agent: {config.task_id}",
        "-m",
        f"Cambium-Worker-Generation: {generation}\nCambium-Worker-Identity: {worker_identity}",
        cwd=worktree,
    )
    if rc != 0:
        reason = "requires_commit unmet" if config.requires_commit else f"commit failed: {err}"
        return None, "", False, reason
    sha_rc, sha, sha_err = git("rev-parse", "HEAD", cwd=worktree)
    if sha_rc != 0 or sha == resolved_base:
        reason = (
            "requires_commit unmet"
            if config.requires_commit
            else f"cannot resolve committed HEAD: {sha_err}"
        )
        return None, "", False, reason
    _rc, diff, _err = git("diff", f"{resolved_base}..HEAD", cwd=worktree)
    diff, diff_truncated = cap_diff(diff)
    return sha, diff, diff_truncated, None


def _finalize_noop_worktree(
    *,
    outcome: dict[str, Any],
    config: AgentConfig,
    worktree: Path,
    generation: int,
    resolved_base: str,
    loop_outcome: dict[str, Any],
    write_terminal_epoch: Callable[[], ContextCheckpoint | None],
) -> dict[str, Any]:
    if config.requires_commit:
        workspace_differs, diff_error = _workspace_differs_from_base(worktree, resolved_base)
        outcome["failure_reason"] = (
            diff_error
            if diff_error is not None
            else (
                "requires_commit unmet"
                if workspace_differs
                else "requires_commit unmet: no changes"
            )
        )
        return outcome
    require_generation(worktree, generation)
    terminal_checkpoint = write_terminal_epoch()
    outcome.update(
        status="succeeded",
        failure_reason=None,
        commits=[],
        files_changed=[],
        diff="",
        diff_truncated=False,
        summary=(loop_outcome.get("summary") or f"completed {config.task_id}")[:MAX_SUMMARY_CHARS],
    )
    if terminal_checkpoint is not None:
        outcome["_context_checkpoint"] = terminal_checkpoint
    return outcome


def finalize_worktree(
    *,
    run: dict[str, Any],
    config: AgentConfig,
    worktree: Path,
    generation: int,
    worker_identity: str,
    stop: threading.Event,
    loop_outcome: dict[str, Any],
    write_final_checkpoint: Callable[[str], Path | None],
) -> dict[str, Any]:
    """Stage the agent's changed files (excluding ``.cambium/``) and make at
    most ONE fenced worker-owned commit with generation + identity trailers.
    """
    outcome: dict[str, Any] = {
        "status": "failed",
        "failure_reason": None,
        "requires_commit": config.requires_commit,
        "commits": [],
        "files_changed": [],
        "diff": "",
        "diff_truncated": False,
        "summary": loop_outcome.get("summary", "")[:MAX_SUMMARY_CHARS],
    }
    response = loop_outcome.get("response")
    if isinstance(response, str) and response:
        outcome["response"] = response
    provider_metadata = cumulative_provider_metadata(loop_outcome)
    if provider_metadata is not None:
        outcome["provider_metadata"] = provider_metadata
    terminal_action = loop_outcome.get("terminal_action")
    if isinstance(terminal_action, dict):
        outcome["terminal_action"] = dict(terminal_action)

    def _write_terminal_epoch() -> ContextCheckpoint | None:
        terminal_epoch = loop_outcome.get("_terminal_epoch")
        if not config.context_reuse or not isinstance(terminal_epoch, dict):
            return None
        return write_epoch_checkpoint(config, **terminal_epoch)

    try:
        if stop.is_set():
            outcome["status"] = "cancelled"
            return outcome
        require_generation(worktree, generation)
        resolved_base, base_error = _resolve_and_verify_base_head(
            worktree, Path(run["scratch_repo"]).resolve(), config
        )
        if base_error is not None or resolved_base is None:
            outcome["failure_reason"] = base_error
            return outcome
        require_generation(worktree, generation)
        changed, unstaged, status_error = _collect_worktree_changes(worktree)
        if status_error is not None:
            outcome["failure_reason"] = status_error
            return outcome
        if not changed:
            return _finalize_noop_worktree(
                outcome=outcome,
                config=config,
                worktree=worktree,
                generation=generation,
                resolved_base=resolved_base,
                loop_outcome=loop_outcome,
                write_terminal_epoch=_write_terminal_epoch,
            )
        sha, diff, diff_truncated, commit_error = _commit_fenced_changes(
            worktree=worktree,
            generation=generation,
            worker_identity=worker_identity,
            config=config,
            unstaged=unstaged,
            resolved_base=resolved_base,
        )
        if commit_error is not None or sha is None:
            outcome["failure_reason"] = commit_error
            return outcome
        require_generation(worktree, generation)
        final_checkpoint = write_final_checkpoint(sha)
        terminal_checkpoint = _write_terminal_epoch()
        outcome.update(
            status="succeeded",
            failure_reason=None,
            commits=[sha],
            files_changed=changed,
            diff=diff,
            diff_truncated=diff_truncated,
            summary=(loop_outcome.get("summary") or f"completed {config.task_id}")[
                :MAX_SUMMARY_CHARS
            ],
        )
        if final_checkpoint is not None:
            outcome["_checkpoint_path"] = str(final_checkpoint)
        if terminal_checkpoint is not None:
            outcome["_context_checkpoint"] = terminal_checkpoint
        return outcome
    except GenerationFenceError as exc:
        outcome["failure_reason"] = str(exc)
        return outcome
    except (OSError, subprocess.SubprocessError) as exc:
        outcome["failure_reason"] = f"task crashed: {exc}"
        return outcome


async def _heartbeat_loop(
    writer: asyncio.StreamWriter,
    task_id: str,
    generation: int,
    stop: threading.Event,
    progress: HeartbeatProgress | None = None,
    interval_s: float = HEARTBEAT_INTERVAL_S,
) -> None:
    next_heartbeat = 0.0
    published_phase: str | None = None
    published_tail: str | None = None
    published_revision = 0
    published_progress: tuple[Any, ...] | None = None
    last_phase_emit = float("-inf")
    drain_ok = True
    while not stop.is_set():
        now = time.monotonic()
        heartbeat_due = now >= next_heartbeat
        progress_due = False
        provider = model = None
        cache_hit: bool | None = None
        tool = progress.tool if progress is not None else None
        if progress is not None:
            phase, tail, revision, provider, model, cache_hit = progress.phase_snapshot()
            visible_progress = (phase, tail, provider, model, cache_hit, tool)
            changed = visible_progress != published_progress
            repeated_phase_due = (
                phase is not None
                and revision > published_revision
                and now - last_phase_emit >= PHASE_HEARTBEAT_INTERVAL_S
            )
            progress_due = changed or repeated_phase_due
            if progress_due:
                published_progress = visible_progress
                published_phase, published_tail = phase, tail
                published_revision = revision
                last_phase_emit = now
        if not heartbeat_due and not progress_due:
            await asyncio.sleep(min(0.05, next_heartbeat - now))
            continue
        turn = progress.turn if progress is not None else 0
        status = progress.status if progress is not None else "working"
        heartbeat: dict[str, Any] = {
            "type": "heartbeat",
            "task_id": task_id,
            "generation": generation,
            "turn": turn,
            "tool": tool,
            "status": status,
            "monotonic_ms": _monotonic_ms(),
        }
        if published_phase is not None:
            heartbeat["phase"] = published_phase
            heartbeat["phase_revision"] = published_revision
            if published_tail:
                heartbeat["tail"] = published_tail
        if provider:
            heartbeat["provider"] = provider
        if model:
            heartbeat["model"] = model
        if type(cache_hit) is bool:
            heartbeat["provider_cache_hit"] = cache_hit
        write_message(writer, heartbeat)
        try:
            if drain_ok:
                # The only guarded drain: a backpressured transport pauses
                # the heartbeat at most once for this bound, then the loop
                # keeps writing without waiting. Never inside a tool's
                # timeout path.
                await asyncio.wait_for(writer.drain(), _HEARTBEAT_DRAIN_TIMEOUT_S)
        except (TimeoutError, OSError, ConnectionError):
            drain_ok = False
        if heartbeat_due:
            next_heartbeat = time.monotonic() + interval_s
        if stop.is_set():
            # Observed the stop flag right after this send: exit at the safe
            # point (between iterations) instead of starting another send.
            break
        # Sleep in short slices so stop is observed promptly even when the
        # configured interval is large; the send cadence stays ~interval_s.
        if heartbeat_due:
            await asyncio.sleep(min(0.05, max(0.0, next_heartbeat - time.monotonic())))


async def _emit_proposed_children(
    writer: asyncio.StreamWriter, run: dict[str, Any], task_id: str
) -> None:
    """Emit one ``propose_child`` wire message per declared child proposal.

    The proposal set is read from the run payload's ``proposed_children``
    (declared by the caller in the plan spec; deterministic, no model
    autonomy): each entry is ``{"child_task_id", "kind", "spec"}``. Every
    message carries a fresh ``request_id`` so the supervisor can correlate the
    resulting ``child_admitted`` / ``child_rejected`` events. Emitted after
    the task body finishes and before the result envelope, so the supervisor
    can admit children as soon as the parent's terminal envelope is known.

    A malformed proposal set is a plan-spec defect, not silently skippable:
    it raises :class:`ChildProposalError` so the task fails closed instead of
    dropping revisions.
    """
    proposals = run.get("proposed_children")
    if proposals is None:
        return
    if not isinstance(proposals, list):
        raise ChildProposalError(
            f"proposed_children must be a list, got {type(proposals).__name__}"
        )
    for index, proposal in enumerate(proposals):
        if not isinstance(proposal, dict):
            raise ChildProposalError(
                f"proposed_children[{index}] must be an object, got {type(proposal).__name__}"
            )
        child_task_id = proposal.get("child_task_id")
        kind = proposal.get("kind")
        child_spec = proposal.get("spec")
        if not isinstance(child_task_id, str) or not child_task_id:
            raise ChildProposalError(
                f"proposed_children[{index}].child_task_id must be a non-empty string"
            )
        if not isinstance(kind, str) or not kind:
            raise ChildProposalError(f"proposed_children[{index}].kind must be a non-empty string")
        if not isinstance(child_spec, dict):
            raise ChildProposalError(f"proposed_children[{index}].spec must be an object")
        await send(
            writer,
            {
                "type": "propose_child",
                "request_id": make_request_id("propose"),
                "parent_task_id": task_id,
                "child_task_id": child_task_id,
                "kind": kind,
                "spec": child_spec,
            },
        )


async def emit_delegated_child(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    arguments: dict[str, Any],
    *,
    request_id: str | None = None,
) -> None:
    """Emit the ``propose_child`` wire message for one model ``delegate`` call.

    Mirrors ``_emit_proposed_children``'s message shape exactly (type,
    fresh ``request_id``, parent_task_id, child_task_id, kind, spec). The
    supervisor buffers the proposal per parent and validates/admits it at
    this task's terminal envelope; the tool result is emitted before this
    message so the model's observation stays bounded and independent.
    """
    await send(
        writer,
        {
            "type": "propose_child",
            "request_id": make_request_id("propose"),
            "parent_task_id": config.task_id,
            "child_task_id": arguments["child_task_id"],
            "kind": arguments["kind"],
            "spec": arguments["spec"],
        },
    )


async def run_task(
    writer: asyncio.StreamWriter,
    run: dict[str, Any],
    task_id: str,
    generation: int,
    stop: threading.Event,
    config: AgentConfig,
    lifecycle_ack_waiters: dict[tuple[str, str], asyncio.Future[dict[str, Any]]] | None = None,
    *,
    progress: HeartbeatProgress,
    do_work_fn: Callable[..., Awaitable[dict[str, Any]]],
) -> dict[str, Any]:
    """Run the task body with heartbeats; returns the terminal outcome."""
    started_at = time.time()
    run_rid = run["request_id"]

    hb = asyncio.create_task(
        _heartbeat_loop(writer, task_id, generation, stop, progress, config.heartbeat_interval_s)
    )
    cancellation_requested = False
    try:
        outcome = await do_work_fn(
            run,
            stop,
            config=config,
            writer=writer,
            progress=progress,
            lifecycle_ack_waiters=lifecycle_ack_waiters,
        )
        cancellation_requested = _external_stop_requested(stop)
    finally:
        stop.set()
        # Heartbeat stop: the write is enqueued synchronously and atomically,
        # but cancel() between the write and its drain could leave the next
        # (result) message written against a mid-drain heartbeat. Never cancel
        # mid-send: set the stop flag and let the loop observe it at its safe
        # point (after the in-flight send completes, before the next one).
        # A hard cancel is only a fallback if the loop fails to drain promptly.
        try:
            await asyncio.wait_for(hb, timeout=config.heartbeat_interval_s + 1.0)
        except (TimeoutError, asyncio.CancelledError):
            hb.cancel()
            try:
                await hb
            except asyncio.CancelledError:
                pass
    if cancellation_requested and outcome.get("status") in {
        TaskStatus.SUCCEEDED.value,
        TaskStatus.SUSPENDED.value,
    }:
        outcome["status"] = TaskStatus.CANCELLED.value
        outcome["failure_reason"] = "task cancelled before terminal result"
    outcome["request_id"] = run_rid
    outcome["task_id"] = task_id
    outcome["generation"] = generation
    outcome["requires_commit"] = config.requires_commit
    outcome["started_at"] = started_at
    outcome["ended_at"] = time.time()
    await _emit_proposed_children(writer, run, task_id)
    if _external_stop_requested(stop) and outcome.get("status") in {
        TaskStatus.SUCCEEDED.value,
        TaskStatus.SUSPENDED.value,
    }:
        outcome["status"] = TaskStatus.CANCELLED.value
        outcome["failure_reason"] = "task cancelled before terminal result"
    return outcome


def _exit_reason(status: str) -> str:
    return {
        "succeeded": "done",
        "failed": "failed",
        "cancelled": "cancelled",
        TaskStatus.SUSPENDED.value: "suspended",
    }.get(status, "failed")


def _bounded_result_strings(value: Any) -> list[str]:
    """Bound result list items before they cross the worker wire boundary."""
    if not isinstance(value, list | tuple):
        return []
    return [
        cap_utf8(item, MAX_ENVELOPE_FIELD_CHARS)
        for item in value[:MAX_ENVELOPE_ITEMS]
        if isinstance(item, str)
    ]


async def _emit_result_envelope(writer: asyncio.StreamWriter, outcome: dict[str, Any]) -> None:
    status = outcome["status"]
    raw_diff = outcome.get("diff", "")
    diff, diff_truncated = cap_diff(raw_diff) if isinstance(raw_diff, str) else ("", False)
    raw_summary = outcome.get("summary", "")
    summary = cap_utf8(raw_summary, MAX_SUMMARY_CHARS) if isinstance(raw_summary, str) else ""
    raw_failure_reason = outcome.get("failure_reason")
    failure_reason = (
        cap_utf8(raw_failure_reason, MAX_ENVELOPE_FIELD_CHARS)
        if isinstance(raw_failure_reason, str)
        else None
    )
    envelope = {
        "type": "result_envelope",
        "request_id": outcome["request_id"],
        "task_id": outcome["task_id"],
        "generation": outcome["generation"],
        "status": status,
        "exit_code": exit_code_for(status),
        "commits": _bounded_result_strings(outcome.get("commits", [])),
        "files_changed": _bounded_result_strings(outcome.get("files_changed", [])),
        "diff": diff,
        "diff_truncated": bool(outcome.get("diff_truncated", False)) or diff_truncated,
        "summary": summary,
        "failure_reason": failure_reason,
        "started_at": outcome.get("started_at"),
        "ended_at": outcome.get("ended_at"),
    }
    response_chunk_count = outcome.get("response_chunk_count")
    response_bytes = outcome.get("response_bytes")
    if (
        isinstance(response_chunk_count, int)
        and not isinstance(response_chunk_count, bool)
        and 0 < response_chunk_count <= MAX_RESPONSE_CHUNKS
        and isinstance(response_bytes, int)
        and not isinstance(response_bytes, bool)
        and 0 < response_bytes <= MAX_RESPONSE_TOTAL_BYTES
    ):
        envelope["response_chunk_count"] = response_chunk_count
        envelope["response_bytes"] = response_bytes
    if status == TaskStatus.SUSPENDED.value:
        epoch = outcome.get("epoch")
        checkpoint_ref = outcome.get("checkpoint_ref")
        if epoch is not None:
            envelope["epoch"] = epoch
        if checkpoint_ref is not None:
            envelope["checkpoint_ref"] = checkpoint_ref
        if outcome.get("suspension_reason") in {
            "compaction",
            "turn_limit",
            "token_budget",
            "wall_clock",
        }:
            envelope["suspension_reason"] = outcome["suspension_reason"]
    salvage_ref = outcome.get("salvage_ref")
    if isinstance(salvage_ref, str) and salvage_ref:
        envelope["salvage_ref"] = cap_utf8(salvage_ref, MAX_ENVELOPE_FIELD_CHARS)
    if status == TaskStatus.SUCCEEDED.value or "requires_commit" in outcome:
        envelope["requires_commit"] = bool(outcome.get("requires_commit", False))
    provider_metadata = outcome.get("provider_metadata")
    if isinstance(provider_metadata, dict):
        envelope["provider_metadata"] = provider_metadata
    terminal_action = outcome.get("terminal_action")
    if isinstance(terminal_action, Mapping):
        envelope["terminal_action"] = terminal_action_record(terminal_action)
    await send(writer, envelope)


async def _emit_response_chunks(writer: asyncio.StreamWriter, outcome: dict[str, Any]) -> None:
    """Emit a finish response before its bounded terminal result envelope.

    Chunk identity is the run request plus task/generation fence.  Chunks are
    contiguous and zero-based; only the final chunk carries ``final=true``.
    The result envelope receives count/byte metadata after all chunks queue so
    the supervisor can reject gaps, duplicates, and incomplete responses.
    """
    response = outcome.get("response")
    if not isinstance(response, str) or not response:
        return
    chunks = split_response_chunks(response)
    if not chunks:
        return
    request_id = outcome.get("request_id")
    task_id = outcome.get("task_id")
    generation = outcome.get("generation")
    if not isinstance(request_id, str) or not request_id:
        raise ValueError("response chunk request_id is missing")
    if not isinstance(task_id, str) or not task_id:
        raise ValueError("response chunk task_id is missing")
    if isinstance(generation, bool) or not isinstance(generation, int) or generation <= 0:
        raise ValueError("response chunk generation is invalid")
    response_bytes = len(response.encode("utf-8"))
    for index, text in enumerate(chunks):
        await send(
            writer,
            {
                "type": "response_chunk",
                "task_id": task_id,
                "generation": generation,
                "request_id": request_id,
                "chunk_index": index,
                "text": text,
                "final": index == len(chunks) - 1,
            },
        )
    outcome["response_chunk_count"] = len(chunks)
    outcome["response_bytes"] = response_bytes


async def emit_terminal_outcome(
    writer: asyncio.StreamWriter,
    outcome: dict[str, Any],
    *,
    stop: threading.Event | None = None,
) -> None:
    """Chunk a terminal response, then emit its bounded result envelope."""

    def _cancel_terminal_if_requested() -> None:
        if (
            stop is not None
            and _external_stop_requested(stop)
            and outcome.get("status") in {TaskStatus.SUCCEEDED.value, TaskStatus.SUSPENDED.value}
        ):
            outcome["status"] = TaskStatus.CANCELLED.value
            outcome["failure_reason"] = "task cancelled before terminal result"

    _cancel_terminal_if_requested()
    try:
        await _emit_response_chunks(writer, outcome)
    except (TypeError, ValueError) as exc:
        # A response that cannot be chunked must not cross the wire or
        # produce a false successful completion. Keep the bounded result
        # envelope and fail closed.
        outcome.pop("response", None)
        outcome.pop("response_chunk_count", None)
        outcome.pop("response_bytes", None)
        outcome["status"] = TaskStatus.FAILED.value
        outcome["failure_reason"] = f"response chunking failed: {exc}"
    _cancel_terminal_if_requested()
    await _emit_result_envelope(writer, outcome)


async def _await_on_shutdown(
    task: asyncio.Task[dict[str, Any]],
    task_id: str,
    generation: int,
    request_id: str | None,
) -> dict[str, Any]:
    """Wait for the active task and preserve its terminal shutdown outcome."""
    started_at = time.time()
    try:
        return await task
    except asyncio.CancelledError:
        failure_reason = "task cancelled during worker shutdown"
        status = TaskStatus.CANCELLED.value
    except Exception as exc:
        failure_reason = f"task failed during worker shutdown: {exc.__class__.__name__}"
        status = TaskStatus.FAILED.value
    return {
        "request_id": request_id,
        "task_id": task_id,
        "generation": generation,
        "status": status,
        "failure_reason": failure_reason,
        "started_at": started_at,
        "ended_at": time.time(),
    }


async def _send_ok(
    writer: asyncio.StreamWriter,
    msg: dict[str, Any],
    task_id: str,
    generation: int,
) -> None:
    await send(
        writer,
        {
            "type": "ok",
            "request_id": msg.get("request_id") if isinstance(msg, dict) else None,
            "task_id": task_id,
            "generation": generation,
            "monotonic_ms": _monotonic_ms(),
        },
    )


async def _send_pong(
    writer: asyncio.StreamWriter,
    msg: dict[str, Any],
    task_id: str,
    generation: int,
) -> None:
    await send(
        writer,
        {
            "type": "pong",
            "request_id": msg.get("request_id"),
            "task_id": task_id,
            "generation": generation,
            "monotonic_ms": _monotonic_ms(),
        },
    )


async def _fatal(writer: asyncio.StreamWriter, msg: Any, message: str) -> int:
    context = msg if isinstance(msg, dict) else {}
    await send(
        writer,
        {
            "type": "fatal_error",
            "request_id": context.get("request_id"),
            "task_id": context.get("task_id"),
            "generation": context.get("generation"),
            "error_type": "invalid_message",
            "message": message[:500],
            "recoverable": False,
        },
    )
    await send(
        writer,
        {
            "type": "exit_message",
            "task_id": context.get("task_id"),
            "generation": context.get("generation"),
            "reason": "fatal",
            "monotonic_ms": _monotonic_ms(),
        },
    )
    return 1


@dataclass
class _WireSession:
    first: dict[str, Any]
    init_rid: str
    task_id: str
    generation: int
    init_fanout_config: Any
    init_config: AgentConfig
    worker_reuse: bool
    current: asyncio.Task[dict[str, Any]] | None = None
    current_request_id: str | None = None
    lifecycle_ack_waiters: dict[tuple[str, str], asyncio.Future[dict[str, Any]]] = field(
        default_factory=dict
    )
    stop: CancellationEvent = field(default_factory=CancellationEvent)


async def _send_ready(
    writer: asyncio.StreamWriter,
    *,
    request_id: str,
    task_id: str,
    generation: int,
    proto: Any,
) -> None:
    await send(
        writer,
        {
            "type": "ready",
            "request_id": request_id,
            "task_id": task_id,
            "pid": os.getpid(),
            "generation": generation,
            "proto": proto,
            "monotonic_ms": _monotonic_ms(),
        },
    )


async def _send_exit(
    writer: asyncio.StreamWriter, *, task_id: str, generation: int, reason: str
) -> None:
    await send(
        writer,
        {
            "type": "exit_message",
            "task_id": task_id,
            "generation": generation,
            "reason": reason,
            "monotonic_ms": _monotonic_ms(),
        },
    )


async def _resolve_tool_lifecycle_ack(
    writer: asyncio.StreamWriter,
    msg: dict[str, Any],
    session: _WireSession,
    *,
    require_running: bool,
) -> int | None:
    phase = msg.get("phase")
    tool_id = msg.get("tool_id")
    if not isinstance(phase, str) or not isinstance(tool_id, str):
        return await _fatal(writer, msg, "malformed tool lifecycle acknowledgement")
    waiter = session.lifecycle_ack_waiters.get((phase, tool_id))
    if (
        (require_running and session.current is None)
        or waiter is None
        or msg.get("task_id") != session.task_id
        or msg.get("generation") != session.generation
    ):
        return await _fatal(writer, msg, "unknown or stale tool lifecycle acknowledgement")
    if not waiter.done():
        waiter.set_result(msg)
    return None


async def _handle_completed_task(
    writer: asyncio.StreamWriter,
    session: _WireSession,
    read_task: asyncio.Task[Any],
    read_done: bool,
) -> int | None:
    """Finalize a finished ``session.current`` task; return an exit code or ``None`` to reuse."""
    task = session.current
    assert task is not None
    session.current = None
    session.current_request_id = None
    ready_control: dict[str, Any] | None = None
    if read_done:
        try:
            candidate = read_task.result()
        except BaseException:
            candidate = None
        if isinstance(candidate, dict):
            if candidate.get("type") == "tool_lifecycle_ack":
                rc = await _resolve_tool_lifecycle_ack(
                    writer, candidate, session, require_running=False
                )
                if rc is not None:
                    return rc
            else:
                ready_control = candidate
            if _cancel_control_message(candidate):
                session.stop.request_cancel()
    read_task.cancel()
    try:
        await read_task
    except BaseException:
        pass
    try:
        outcome = task.result()
    except Exception as exc:
        return await _fatal(writer, {}, f"task crashed: {exc}")
    if ready_control is not None and ready_control.get("type") in {"cancel", "shutdown"}:
        await _send_ok(writer, ready_control, session.task_id, session.generation)
    await emit_terminal_outcome(writer, outcome, stop=session.stop)
    if ready_control is not None and ready_control.get("type") == "shutdown":
        await _send_exit(
            writer,
            task_id=outcome["task_id"],
            generation=outcome["generation"],
            reason="shutdown",
        )
        return 0
    if not session.worker_reuse:
        await _send_exit(
            writer,
            task_id=outcome["task_id"],
            generation=outcome["generation"],
            reason=_exit_reason(outcome["status"]),
        )
        return 0
    await send(
        writer,
        {
            "type": "reuse_ready",
            "task_id": outcome["task_id"],
            "generation": outcome["generation"],
            "pid": os.getpid(),
            "monotonic_ms": _monotonic_ms(),
        },
    )
    return None


async def _handle_rebind_init(
    writer: asyncio.StreamWriter, msg: dict[str, Any], session: _WireSession
) -> int | None:
    if not session.worker_reuse:
        return await _fatal(writer, msg, "init after init (reuse not enabled)")
    if session.current is not None:
        return await _fatal(writer, msg, "init while a task is already running")
    if "request_id" not in msg:
        return await _fatal(writer, msg, "init without a request_id")
    new_generation = msg.get("generation", 1)
    if (
        isinstance(new_generation, bool)
        or not isinstance(new_generation, int)
        or new_generation <= 0
    ):
        return await _fatal(writer, msg, "init generation must be a positive integer")
    try:
        new_config = AgentConfig.from_init(msg)
    except ValueError as exc:
        return await _fatal(writer, msg, f"invalid init config: {exc}")
    if new_config.worktree is not None:
        try:
            os.chdir(new_config.worktree)
        except OSError as exc:
            return await _fatal(writer, msg, f"worktree chdir failed: {exc}")
    session.first = msg
    session.init_rid = msg["request_id"]
    session.task_id = msg.get("task_id", "unknown")
    session.generation = new_generation
    session.init_fanout_config = msg.get("fanout_config")
    session.init_config = new_config
    session.worker_reuse = bool(msg.get("worker_reuse"))
    session.stop = CancellationEvent()
    session.lifecycle_ack_waiters = {}
    await _send_ready(
        writer,
        request_id=session.init_rid,
        task_id=session.task_id,
        generation=session.generation,
        proto=msg.get("proto", PROTO),
    )
    return None


RunTask = Callable[
    [
        asyncio.StreamWriter, dict[str, Any], str, int, threading.Event, AgentConfig,
        dict[tuple[str, str], asyncio.Future[dict[str, Any]]] | None,
    ],
    Awaitable[dict[str, Any]],
]


async def _handle_run_task_message(
    writer: asyncio.StreamWriter, msg: dict[str, Any], session: _WireSession,
    run_task_fn: RunTask,
) -> int | None:
    if session.current is not None:
        return await _fatal(writer, msg, "run_task while a task is already running")
    if "request_id" not in msg:
        return await _fatal(writer, msg, "run_task without a request_id")
    if msg.get("generation", session.generation) != session.generation:
        return await _fatal(writer, msg, "run_task generation does not match init")
    task_run = {**msg, "generation": session.generation}
    session.stop = CancellationEvent()
    if session.init_fanout_config is not None:
        task_run["fanout_config"] = session.init_fanout_config
    task_config = merge_task_config(session.init_config, session.first, task_run)
    session.current_request_id = msg["request_id"]
    session.current = asyncio.create_task(
        run_task_fn(
            writer,
            task_run,
            session.task_id,
            session.generation,
            session.stop,
            task_config,
            session.lifecycle_ack_waiters,
        )
    )
    return None


async def _handle_wire_message(
    writer: asyncio.StreamWriter, msg: Any, session: _WireSession, run_task_fn: RunTask
) -> int | None:
    mtype = msg.get("type") if isinstance(msg, dict) else None
    if mtype == "tool_lifecycle_ack":
        return await _resolve_tool_lifecycle_ack(writer, msg, session, require_running=True)
    if mtype == "init":
        return await _handle_rebind_init(writer, msg, session)
    if mtype == "run_task":
        return await _handle_run_task_message(writer, msg, session, run_task_fn)
    if mtype == "check_health":
        await _send_ok(writer, msg, session.task_id, session.generation)
        return None
    if mtype == "ping":
        await _send_pong(writer, msg, session.task_id, session.generation)
        return None
    if mtype == "steer":
        payload = msg.get("payload") or {}
        if isinstance(payload, dict) and payload.get("action") == "cancel":
            logger.info("steer: cancel requested")
            session.stop.request_cancel()
        else:
            logger.info("steer (v2.1 hook; continuing)")
        return None
    if mtype == "cancel":
        logger.info("cancel: aborting current task")
        await _send_ok(writer, msg, session.task_id, session.generation)
        session.stop.request_cancel()
        return None
    if mtype == "shutdown":
        await _send_ok(writer, msg, session.task_id, session.generation)
        if session.current is not None:
            session.stop.request_cancel()
            task = session.current
            session.current = None
            request_id = session.current_request_id
            session.current_request_id = None
            outcome = await _await_on_shutdown(
                task, session.task_id, session.generation, request_id
            )
            await emit_terminal_outcome(writer, outcome, stop=session.stop)
        await _send_exit(
            writer, task_id=session.task_id, generation=session.generation, reason="shutdown"
        )
        return 0
    return await _fatal(writer, msg, f"unknown message type {mtype!r}")


async def _open_wire_session(
    reader: asyncio.StreamReader, writer: asyncio.StreamWriter, init_timeout: float
) -> tuple[_WireSession | None, int]:
    try:
        first = await asyncio.wait_for(read_message(reader), timeout=init_timeout)
    except TimeoutError:
        return None, await _fatal(writer, {}, "init timeout: no init message within deadline")
    except MessageTooLong:
        return None, await _fatal(writer, {}, "wire line exceeded the length cap")
    if first is None:
        return None, 1
    if not isinstance(first, dict) or first.get("type") != "init" or "request_id" not in first:
        return None, await _fatal(writer, first, "expected init as the first message")
    generation = first.get("generation", 1)
    if isinstance(generation, bool) or not isinstance(generation, int) or generation <= 0:
        return None, await _fatal(writer, first, "init generation must be a positive integer")
    try:
        init_config = AgentConfig.from_init(first)
    except ValueError as exc:
        return None, await _fatal(writer, first, f"invalid init config: {exc}")
    session = _WireSession(
        first=first,
        init_rid=first["request_id"],
        task_id=first.get("task_id", "unknown"),
        generation=generation,
        init_fanout_config=first.get("fanout_config"),
        init_config=init_config,
        worker_reuse=bool(first.get("worker_reuse")),
    )
    await _send_ready(
        writer,
        request_id=session.init_rid,
        task_id=session.task_id,
        generation=session.generation,
        proto=first.get("proto", PROTO),
    )
    return session, 0


async def run_wire(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    run_task_fn: RunTask,
) -> int:
    """The worker wire loop. Returns the process exit code."""
    init_timeout = env_float("CAMBIUM_INIT_TIMEOUT_S", INIT_TIMEOUT_S)
    idle_timeout = env_float("CAMBIUM_IDLE_TIMEOUT_S", IDLE_TIMEOUT_S)
    session, init_rc = await _open_wire_session(reader, writer, init_timeout)
    if session is None:
        return init_rc

    while True:
        read_timeout = None if session.current is not None else idle_timeout
        read_task = asyncio.create_task(
            asyncio.wait_for(read_message(reader), timeout=read_timeout)
        )
        pending: set[asyncio.Task[Any]] = {read_task}
        if session.current is not None:
            pending.add(session.current)
        done, _ = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)

        if session.current is not None and session.current in done:
            rc = await _handle_completed_task(writer, session, read_task, read_task in done)
            if rc is not None:
                return rc
            continue

        try:
            msg = read_task.result()
        except TimeoutError:
            session.stop.request_cancel()
            if session.current is not None:
                task = session.current
                session.current = None
                try:
                    await task
                except BaseException:
                    pass
            await _send_exit(
                writer, task_id=session.task_id, generation=session.generation, reason="idle"
            )
            return 0
        except MessageTooLong:
            return await _fatal(writer, {}, "wire line exceeded the length cap")
        except OSError as exc:
            return await _fatal(writer, {}, f"wire read failed: {exc}")

        if msg is None:
            if session.worker_reuse and session.current is None:
                return 0
            await _send_exit(
                writer, task_id=session.task_id, generation=session.generation, reason="crash"
            )
            return 1

        rc = await _handle_wire_message(writer, msg, session, run_task_fn)
        if rc is not None:
            return rc


class _WriterProtocol(asyncio.streams.FlowControlMixin):
    """Flow-control protocol for the stdout write transport.

    ``StreamWriter.wait_closed`` resolves the protocol's ``_closed`` future,
    so it must be tied to THIS transport's ``connection_lost`` — not the
    reader's (whose stdin pipe stays open for the worker's lifetime).
    """

    def __init__(self) -> None:
        super().__init__()
        self._closed = asyncio.get_running_loop().create_future()

    def connection_lost(self, exc: Exception | None) -> None:
        if not self._closed.done():
            self._closed.set_result(exc)
        super().connection_lost(exc)

    def _get_close_waiter(self, stream: asyncio.StreamWriter) -> asyncio.Future:
        return self._closed


async def open_stdio() -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    """Wrap stdin/stdout in asyncio streams (protocol stream = stdout)."""
    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader(limit=MAX_LINE_BYTES)
    read_protocol = asyncio.StreamReaderProtocol(reader)
    await loop.connect_read_pipe(lambda: read_protocol, sys.stdin.buffer)
    write_protocol = _WriterProtocol()
    transport, _ = await loop.connect_write_pipe(lambda: write_protocol, sys.stdout.buffer)
    writer = asyncio.StreamWriter(transport, write_protocol, reader, loop)
    return reader, writer
