"""Merge publication, startup reconciliation, and conflict-resolver children.

Strictly lower-layer module used by :mod:`cambium.supervisor` with zero upward
imports. Runtime state and callbacks (Git execution, event emission, worktree
operations, task supervision) are passed explicitly through :class:`MergeHost`.
"""

from __future__ import annotations

import asyncio
import copy
import hashlib
import os
import re
import subprocess
import time
from collections.abc import Awaitable, Callable, Coroutine, Mapping
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

from cambium.fencing import read_generation

from .checkpoints import MAX_ENVELOPE_ITEMS, cap_utf8
from .merge import MergeConflictError, MergeSequencer
from .supervisor_children import session_spec, strict_envelope
from .supervisor_plan import (
    ResolverJoinInvariantError,
    TaskResult,
    WorktreeRecoveryError,
    validate_plan_task,
)
from .supervisor_wire import envelope_text
from .supervisor_worktree import (
    WorktreeHost,
    defer_worktree_salvage,
    probe_worktree_status,
    status_line_is_fence,
)
from .worker_config import MAX_ENVELOPE_FIELD_CHARS

DURABLE_EVENT_TIMEOUT_S = 5.0

# Index status pairs that porcelain v1 reports for unmerged (conflicted) paths.
# Kept local to the merge layer because resolver staging uses a normal merge
# worktree rather than the merge sequencer's rebase worktree.
_RESOLVER_UNMERGED_PAIRS = frozenset({"DD", "AU", "UD", "UA", "DU", "AA", "UU"})


@dataclass(frozen=True, slots=True)
class MergeHost:
    """Explicit state and callback boundary between supervisor and merge ops."""

    session_dir: Path
    store: Any
    results: dict[str, TaskResult]
    handles: dict[str, Any]
    session_tasks: list[dict[str, Any]]
    task_envelopes: dict[str, dict[str, Any]]
    accepted_integration_heads: dict[str, str]
    merge_conflicts: dict[str, dict[str, Any]]
    resolver_failures: dict[str, str]
    cleanup_attempted: set[str]
    merge_lock: asyncio.Lock
    resolver_child_enabled: bool
    resolver_max_attempts: int
    task_group: asyncio.TaskGroup | None
    worktree_host: WorktreeHost
    emit: Callable[..., Awaitable[None]]
    notify_deferred_observers: Callable[[list[tuple[dict[str, Any], bool]]], Awaitable[None]]
    record_accepted_envelope: Callable[[str, dict[str, Any]], None]
    git: Callable[..., Awaitable[subprocess.CompletedProcess[str]]]
    git_stdout: Callable[..., Awaitable[str | None]]
    worker_success_integrity: Callable[[dict[str, Any], Path], Awaitable[str | None]]
    worktree_history_guard: Callable[..., Awaitable[str | None]]
    snapshot_primary_worktree: Callable[[Path], Awaitable[dict[str, Any] | None]]
    resync_primary_worktree: Callable[..., Awaitable[None]]
    prune_worktree: Callable[..., Awaitable[None]]
    supervise_task: Callable[[dict[str, Any]], Coroutine[Any, Any, None]]


def durable_event_timeout_s() -> float:
    """Return the bounded wait for a durable terminal emit (env-configurable)."""
    value = os.environ.get("CAMBIUM_DURABLE_EVENT_TIMEOUT_S")
    if value is None:
        return DURABLE_EVENT_TIMEOUT_S
    try:
        timeout = float(value)
    except ValueError:
        return DURABLE_EVENT_TIMEOUT_S
    return timeout if timeout > 0 else DURABLE_EVENT_TIMEOUT_S


def make_sequencer(
    host: MergeHost,
    task_id: str,
    deferred_observers: list[tuple[dict[str, Any], bool]] | None = None,
) -> MergeSequencer:
    loop = asyncio.get_running_loop()

    def persist_terminal(kind: str, payload: dict[str, Any]) -> None:
        event_payload = dict(payload)
        event_task_id = event_payload.pop("task", task_id)
        future = asyncio.run_coroutine_threadsafe(
            host.emit(
                kind,
                task_id=event_task_id,
                _observer_failure_is_fatal=False,
                _deferred_observers=deferred_observers,
                **event_payload,
            ),
            loop,
        )
        timeout_s = durable_event_timeout_s()
        try:
            future.result(timeout=timeout_s)
        except TimeoutError as exc:
            # The emit keeps running on the loop and still appends the
            # event; only the wait is bounded, so a saturated pool cannot
            # circularly deadlock every merge thread. Fail the merge
            # closed rather than silently dropping the terminal event.
            raise RuntimeError(
                f"durable terminal event {kind!r} not persisted within {timeout_s}s"
            ) from exc

    return MergeSequencer(
        task_id=task_id, session_dir=host.session_dir, durable_event=persist_terminal
    )


async def flush_sequencer_events(
    host: MergeHost,
    seq: Any,
    task_keys: dict[str, str] | None = None,
    deferred_observers: list[tuple[dict[str, Any], bool]] | None = None,
) -> set[str]:
    if not hasattr(seq, "drain_events"):
        return set()
    prior = {
        (event["kind"], event["payload"].get("quarantine_id"))
        for event in await asyncio.to_thread(host.store.events_after, 0)
        if event["kind"] in ("merge_staging_quarantined", "merge_staging_pruned")
        and event["payload"].get("quarantine_id") is not None
    }
    emitted: set[str] = set()
    for kind, payload in seq.drain_events():
        artifact = (kind, payload.get("quarantine_id"))
        if artifact in prior:
            continue
        task_id = payload.pop("task", None)
        if task_id is None and task_keys is not None:
            quarantine_id = payload.get("quarantine_id", "")
            match = re.match(r"merge/task-([0-9a-f]{16})/", quarantine_id)
            if match:
                task_id = task_keys.get(match.group(1))
        await host.emit(
            kind, task_id=task_id, _deferred_observers=deferred_observers, **payload
        )
        recovered = kind == "merge_committed" and payload.get("reason") == (
            "recovered-ref-advance"
        )
        if (kind == "merge_reconciled" or recovered) and task_id is not None:
            host.results[task_id] = TaskResult(
                task_id=task_id,
                status="succeeded",
                exit_code=0,
                reason=None,
                merge_sha=payload.get("new"),
            )
        emitted.add(kind)
    return emitted


async def reconcile(host: MergeHost, specs: list[dict[str, Any]]) -> None:
    """Reconcile staging moves and the git-ref/event publish gap on startup."""
    scanned_repos: set[Path] = set()
    durable_quarantines_by_id: dict[str, dict[str, Any]] = {}
    for event in await asyncio.to_thread(host.store.events_after, 0):
        quarantine_id = event["payload"].get("quarantine_id")
        if not isinstance(quarantine_id, str):
            continue
        if event["kind"] == "merge_staging_quarantined":
            durable_quarantines_by_id[quarantine_id] = event["payload"]
        elif event["kind"] == "merge_staging_pruned":
            durable_quarantines_by_id.pop(quarantine_id, None)
    durable_quarantines = list(durable_quarantines_by_id.values())
    task_keys = {
        hashlib.sha256(spec["task_id"].encode()).hexdigest()[:16]: spec["task_id"]
        for spec in specs
    }
    for spec in specs:
        repo = Path(spec["repo"])
        task_id = spec["task_id"]
        task_key = hashlib.sha256(task_id.encode()).hexdigest()[:16]
        throwaway = host.session_dir / ".cambium" / "merge-wt" / f"task-{task_key}"
        seq = make_sequencer(host, task_id)
        current = await asyncio.to_thread(
            seq.reconcile,
            repo,
            throwaway,
            scan_quarantine=repo not in scanned_repos,
            quarantine_events=durable_quarantines,
        )
        scanned_repos.add(repo)
        emitted = await flush_sequencer_events(host, seq, task_keys)
        if "merge_committed" in emitted and getattr(seq, "staging_ref", None) is not None:
            await asyncio.to_thread(seq.cleanup_staging, repo)
            await flush_sequencer_events(host, seq, task_keys)
        if current is None:
            continue
        events = await asyncio.to_thread(host.store.events_after, 0)
        terminal = next(
            (
                event
                for event in reversed(events)
                if event["kind"] in ("merge_committed", "merge_reconciled")
                and event["payload"].get("new") == current
                and event.get("task_id") == task_id
            ),
            None,
        )
        if terminal is not None:
            host.results[task_id] = TaskResult(
                task_id=task_id,
                status="succeeded",
                exit_code=0,
                reason=None,
                merge_sha=current,
            )
            continue
        refs = (
            await host.git_stdout(
                repo,
                "for-each-ref",
                "--format=%(refname:strip=3) %(objectname)",
                "refs/cambium/staging",
                check=False,
            )
            or ""
        )
        owner: str | None = None
        for line in refs.splitlines():
            suffix, _, tip = line.partition(" ")
            key = suffix.split("-", 1)[0]
            if tip == current and key in task_keys:
                owner = task_keys[key]
                break
        if owner is not None:
            await host.emit(
                "merge_reconciled",
                task_id=owner,
                new=current,
                repo=str(repo),
                reason="ref-advanced-before-event",
            )
            host.results[owner] = TaskResult(
                task_id=owner,
                status="succeeded",
                exit_code=0,
                reason=None,
                merge_sha=current,
            )


async def _advance_parent_worktree(
    host: MergeHost,
    child_spec: dict[str, Any],
    accepted_head: str,
    expected_old: str,
) -> None:
    """Fast-forward a clean suspended parent to a child integration head.

    Publication advances ``refs/heads/main`` without touching any
    worktree.  A suspended parent is the one deliberate exception: when
    its branch is still at the publication's expected old head and its
    tree is clean, fast-forwarding that branch makes the accepted child
    artifact visible to the next parent generation.  If the precondition
    is not true, leave the tree untouched; the join barrier below reports
    the mismatch instead of destroying parent-owned state.
    """
    parent_task_id = child_spec.get("parent_task_id")
    if not isinstance(parent_task_id, str):
        return
    parent_spec = session_spec(host.session_tasks, parent_task_id)
    if parent_spec is None:
        return
    worktree = Path(parent_spec["worktree_path"])
    try:
        parent_head = await host.git_stdout(
            worktree, "rev-parse", "--verify", "HEAD^{commit}", check=False
        )
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError):
        return
    if parent_head is None or parent_head == accepted_head or parent_head != expected_old:
        return
    try:
        status = await host.git(
            worktree,
            "status",
            "--porcelain=v1",
            "--untracked-files=all",
            check=False,
        )
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError):
        return
    if status.returncode != 0 or any(
        not status_line_is_fence(line) for line in status.stdout.splitlines()
    ):
        return
    try:
        await host.git(worktree, "merge", "--ff-only", "--no-edit", accepted_head, check=False)
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError):
        return


async def accept_parent_suspension_snapshot(
    host: MergeHost,
    spec: dict[str, Any],
    worktree: Path,
    generation: int,
) -> tuple[str | None, str | None]:
    """Accept one worker-owned suspension commit as a private base.

    The worker has already exited and fenced every dirty file into at most
    one commit.  The supervisor verifies a clean attached branch, records
    the transition durably, and only then allows children to branch from
    that immutable snapshot.  The snapshot is not considered published.
    """
    integrity = await host.worker_success_integrity(spec, worktree)
    if integrity is not None:
        return None, integrity
    head = await host.git_stdout(
        worktree, "rev-parse", "--verify", "HEAD^{commit}", check=False
    )
    if head is None:
        return None, "worker_head_failed"
    prior_base = str(spec["base_commit"])
    base_was_published = bool(spec.get("_base_is_published", True))
    base_is_published = base_was_published and head == prior_base
    await host.emit(
        "parent_snapshot",
        task_id=spec["task_id"],
        generation=generation,
        old=prior_base,
        new=head,
        changed=head != prior_base,
        base_is_published=base_is_published,
        branch=spec["branch"],
        repo=spec["repo"],
    )
    spec["base_commit"] = head
    spec["_base_is_published"] = base_is_published
    return head, None


async def assert_parent_join_invariant(
    host: MergeHost,
    parent_spec: dict[str, Any],
    child_ids: list[str],
    generation: int,
    *,
    consume: bool = True,
) -> bool:
    """Require the parent worktree to be at the accepted child head.

    Resolver publication performs a non-consuming check immediately
    before its ref update, then consumes the newly accepted head after the
    update.  Existing suspend/resume callers retain the consuming default.
    """
    parent_task_id = parent_spec["task_id"]
    integration_head = host.accepted_integration_heads.get(parent_task_id)
    if integration_head is None:
        return True
    worktree = Path(parent_spec["worktree_path"])
    parent_head = await host.git_stdout(
        worktree, "rev-parse", "--verify", "HEAD^{commit}", check=False
    )
    if parent_head == integration_head:
        integrity = await host.worker_success_integrity(parent_spec, worktree)
        if integrity is None:
            if consume:
                host.accepted_integration_heads.pop(parent_task_id, None)
            return True
    summary = "parent worktree HEAD does not match accepted integration head"
    await host.emit(
        "join_invariant_failed",
        task_id=parent_task_id,
        parent_task_id=parent_task_id,
        generation=generation,
        status="join_invariant_failed",
        reason="parent_worktree_head_mismatch",
        summary=summary,
        integration_head=integration_head,
        accepted_integration_head=integration_head,
        parent_head=parent_head,
        expected_head=integration_head,
        child_task_ids=child_ids[:MAX_ENVELOPE_ITEMS],
    )
    return False


def resolver_enabled_for(host: MergeHost, spec: Mapping[str, Any]) -> bool:
    """Return whether this task may admit an automatic resolver child."""
    if spec.get("_resolver_child"):
        return False
    configured = spec.get("resolver_child_enabled")
    if configured is None:
        return host.resolver_child_enabled
    if type(configured) is not bool:
        raise ValueError("resolver_child_enabled must be a boolean")
    return configured


def resolver_attempt_limit(host: MergeHost, spec: Mapping[str, Any]) -> int:
    """Resolve the bounded resolver-attempt budget for one task."""
    configured = spec.get("resolver_max_attempts")
    if configured is None:
        configured = spec.get("resolver_attempts", host.resolver_max_attempts)
    if type(configured) is not int or configured < 0:
        raise ValueError("resolver_max_attempts must be a non-negative int")
    return configured


def resolver_intent_summaries(
    host: MergeHost,
    spec: Mapping[str, Any],
    envelope: Mapping[str, Any] | None,
    integration_head: str,
) -> dict[str, str]:
    """Build bounded intent summaries for both sides of a conflict."""
    worker_intent = envelope_text(envelope, "summary")
    if worker_intent is None:
        worker_intent = spec.get("task") if isinstance(spec.get("task"), str) else None
    if worker_intent is None:
        worker_intent = f"worker branch {spec.get('branch', '<unknown>')}"

    parent_task_id = spec.get("parent_task_id")
    parent_spec = (
        session_spec(host.session_tasks, parent_task_id)
        if isinstance(parent_task_id, str)
        else None
    )
    integration_intent = (
        parent_spec.get("task")
        if parent_spec is not None and isinstance(parent_spec.get("task"), str)
        else None
    )
    if integration_intent is None:
        integration_intent = f"integrate onto refs/heads/main at {integration_head}"
    return {
        "worker": cap_utf8(worker_intent, MAX_ENVELOPE_FIELD_CHARS),
        "integration": cap_utf8(integration_intent, MAX_ENVELOPE_FIELD_CHARS),
    }


def build_resolver_spec(
    host: MergeHost,
    spec: dict[str, Any],
    conflict: Mapping[str, Any],
    envelope: Mapping[str, Any] | None,
    *,
    attempt: int,
    max_attempts: int,
) -> dict[str, Any]:
    """Create a fresh, write-authorized child spec for one conflict attempt."""
    repo = Path(spec["repo"]).resolve()
    integration_head = conflict.get("integration_head")
    if not isinstance(integration_head, str) or not integration_head:
        raise ValueError("merge conflict has no integration head")
    raw_files = conflict.get("conflicted_files")
    conflicted_files = (
        [
            cap_utf8(path, MAX_ENVELOPE_FIELD_CHARS)
            for path in raw_files[:MAX_ENVELOPE_ITEMS]
            if isinstance(path, str)
        ]
        if isinstance(raw_files, list)
        else []
    )
    raw_evidence = conflict.get("diff_evidence", "")
    diff_evidence = (
        cap_utf8(raw_evidence, MAX_ENVELOPE_FIELD_CHARS)
        if isinstance(raw_evidence, str)
        else ""
    )
    task_id = spec["task_id"]
    digest = hashlib.sha256(f"{task_id}:{attempt}:{time.time_ns()}".encode()).hexdigest()[:16]
    resolver_task_id = f"{task_id}-resolver-{attempt}-{digest}"
    resolver_branch = f"cambium-resolver/{digest}-{attempt}"
    resolver_worktree = (
        host.session_dir / ".cambium" / "resolver-wt" / f"task-{digest}-{attempt}"
    )
    parent_task_id = spec.get("parent_task_id")
    parent_task_id = parent_task_id if isinstance(parent_task_id, str) else None
    parent_envelope = strict_envelope(
        spec, dict(envelope) if envelope is not None else {}
    )
    resolver_worker = spec.get("resolver_worker", spec.get("worker", "cambium.worker"))
    if not isinstance(resolver_worker, str) or not resolver_worker:
        resolver_worker = "cambium.worker"
    intent_summaries = resolver_intent_summaries(host, spec, envelope, integration_head)

    resolver_spec = copy.deepcopy(spec)
    for field in (
        "proposed_children",
        "resume",
        "context_fork",
        "summary_trunk_ref",
        "_required_context_mode",
    ):
        resolver_spec.pop(field, None)
    resolver_spec.update(
        {
            "task_id": resolver_task_id,
            "kind": "resolver",
            "task": (
                "Resolve the merge conflict in "
                f"{', '.join(conflicted_files) or 'the staged files'}; "
                "produce a committed merged result or report an explicit unresolvable verdict."
            ),
            "repo": str(repo),
            "worktree_path": str(resolver_worktree.resolve()),
            "branch": resolver_branch,
            "base_commit": integration_head,
            "worker": resolver_worker,
            "parent_task_id": parent_task_id,
            "parent_envelope": parent_envelope,
            "resolver_child_enabled": False,
            "resolver_max_attempts": 0,
            "resolver_attempt": attempt,
            "resolver_integration_head": integration_head,
            "resolver_conflict_task_id": task_id,
            "resolver_write_authority": True,
            "conflicted_files": conflicted_files,
            "diff_evidence": diff_evidence,
            "diff_truncated": bool(conflict.get("diff_truncated", False)),
            "parent_intent_summaries": intent_summaries,
            "_resolver_child": True,
            "_resolver_source_branch": spec["branch"],
            "_resolver_prepared": False,
            "_resolver_join_invariant_failed": False,
            "_retain_worktree": False,
        }
    )
    # A resolver is not a provider-scheduling escape hatch: it inherits
    # the parent's authorization and any already-assigned provider.
    resolver_spec["resolver_max_attempts"] = max_attempts
    return validate_plan_task(host.session_dir, resolver_spec)


async def prepare_resolver_worktree(host: MergeHost, spec: dict[str, Any]) -> None:
    """Seed a fresh resolver branch with the unresolved two-parent merge."""
    if spec.get("_resolver_prepared"):
        return
    repo = Path(spec["repo"])
    worktree = Path(spec["worktree_path"])
    source_branch = spec.get("_resolver_source_branch")
    if not isinstance(source_branch, str) or not source_branch:
        raise ValueError("resolver source branch is missing")
    async with host.merge_lock:
        integration_head = await host.git_stdout(
            repo, "rev-parse", "refs/heads/main", check=False
        )
        if not integration_head:
            raise RuntimeError("no refs/heads/main to seed resolver staging")
        spec["base_commit"] = integration_head
        salvage_generation = read_generation(worktree) or 1
        worktree_host = host.worktree_host
        identity_verified, status_known, dirty = await probe_worktree_status(worktree_host, spec)
        history_reason = await host.worktree_history_guard(
            repo,
            worktree,
            spec["branch"],
            spec["base_commit"],
            base_is_published=bool(spec.get("_base_is_published", True)),
        )
        if history_reason:
            status_known = False
            dirty = False
        if not status_known or dirty:
            reason = history_reason or ("dirty" if status_known else "status_unknown")
            await defer_worktree_salvage(
                worktree_host,
                spec,
                salvage_generation=salvage_generation,
                reason=reason,
                attempt_salvage=identity_verified,
            )
            raise WorktreeRecoveryError(
                f"resolver worktree reseed deferred ({reason}); changes left in {worktree}"
            )

        reset = await host.git(worktree, "reset", "--hard", integration_head, check=False)
        if reset.returncode != 0:
            raise RuntimeError(
                f"resolver worktree reset failed: {(reset.stderr + reset.stdout).strip()[:512]}"
            )
        history_reason = await host.worktree_history_guard(
            repo, worktree, spec["branch"], spec["base_commit"],
            base_is_published=bool(spec.get("_base_is_published", True)),
        )
        if history_reason:
            raise WorktreeRecoveryError(
                f"resolver worktree reseed deferred ({history_reason}); "
                f"changes left in {worktree}"
            )
        clean = await host.git(worktree, "clean", "-fd", "-e", ".cambium/", check=False)
        if clean.returncode != 0:
            raise RuntimeError(
                f"resolver worktree clean failed: {(clean.stderr + clean.stdout).strip()[:512]}"
            )
        merge = await host.git(
            worktree,
            "merge",
            "--no-commit",
            "--no-ff",
            "--no-edit",
            source_branch,
            check=False,
        )
        status = await host.git(
            worktree,
            "status",
            "--porcelain=v1",
            "--untracked-files=no",
            "-z",
            check=False,
        )
        if status.returncode != 0:
            raise RuntimeError("cannot inspect resolver staging worktree")
        conflicted = [
            record[3:]
            for record in status.stdout.split("\0")
            if len(record) >= 4 and record[:2] in _RESOLVER_UNMERGED_PAIRS and record[3:]
        ]
        if merge.returncode != 0 and not conflicted:
            raise RuntimeError(
                f"resolver seed merge failed: {(merge.stderr + merge.stdout).strip()[:512]}"
            )
        diff = await host.git(
            worktree, "diff", "--no-ext-diff", "--no-color", "--binary", "--", check=False
        )
        if conflicted:
            bounded_conflicted = [
                cap_utf8(path, MAX_ENVELOPE_FIELD_CHARS) for path in conflicted
            ]
            spec["conflicted_files"] = list(
                dict.fromkeys([*spec.get("conflicted_files", ()), *bounded_conflicted])
            )[:MAX_ENVELOPE_ITEMS]
        if diff.returncode == 0 and diff.stdout:
            spec["diff_evidence"] = cap_utf8(diff.stdout, MAX_ENVELOPE_FIELD_CHARS)
        spec["resolver_integration_head"] = integration_head
        spec["_resolver_prepared"] = True
    await host.emit(
        "resolver_staging_prepared",
        task_id=spec["task_id"],
        parent_task_id=spec.get("parent_task_id"),
        source_branch=source_branch,
        integration_head=spec.get("resolver_integration_head"),
        conflicted_files=spec.get("conflicted_files", ()),
        write_authority=True,
    )


async def _cleanup_resolver_worktree(host: MergeHost, spec: dict[str, Any]) -> None:
    """Remove a resolver's private worktree and branch after its attempt."""
    try:
        await host.prune_worktree(spec, force=True)
    except (OSError, RuntimeError, TypeError, ValueError, subprocess.SubprocessError) as exc:
        await host.emit(
            "resolver_cleanup_failed",
            task_id=spec["task_id"],
            reason=exc.__class__.__name__,
        )
    finally:
        host.cleanup_attempted.add(spec["task_id"])


async def _fail_resolver_join_invariant(
    host: MergeHost,
    spec: dict[str, Any],
    resolver_spec: dict[str, Any],
    resolver_result: TaskResult,
    *,
    parent_task_id: Any,
    attempt: int,
    max_attempts: int,
    extra_payload: dict[str, Any] | None = None,
) -> None:
    resolver_task_id = resolver_spec["task_id"]
    reason = "join_invariant_failed"
    host.results[resolver_task_id] = replace(
        resolver_result,
        status="failed",
        exit_code=1,
        reason=reason,
    )
    await host.emit(
        "resolver_failed",
        task_id=spec["task_id"],
        parent_task_id=parent_task_id,
        resolver_task_id=resolver_task_id,
        attempt=attempt,
        max_attempts=max_attempts,
        status=reason,
        reason=reason,
        **(extra_payload or {}),
    )
    await _cleanup_resolver_worktree(host, resolver_spec)
    host.resolver_failures[spec["task_id"]] = reason


async def _try_publish_resolver_attempt(
    host: MergeHost,
    spec: dict[str, Any],
    resolver_spec: dict[str, Any],
    resolver_result: TaskResult,
    handle: Any,
    parent_spec: dict[str, Any] | None,
    sanitized_envelope: dict[str, Any] | None,
    *,
    parent_task_id: Any,
    attempt: int,
    max_attempts: int,
) -> tuple[str | None, bool]:
    resolver_task_id = resolver_spec["task_id"]
    if parent_spec is not None and not await assert_parent_join_invariant(
        host,
        parent_spec,
        [spec["task_id"], resolver_task_id],
        handle.generation,
        consume=False,
    ):
        await _fail_resolver_join_invariant(
            host,
            spec,
            resolver_spec,
            resolver_result,
            parent_task_id=parent_task_id,
            attempt=attempt,
            max_attempts=max_attempts,
            extra_payload={
                "conflicted_files": resolver_spec["conflicted_files"],
                "diff_evidence": resolver_spec["diff_evidence"],
            },
        )
        return None, True
    resolver_handle = host.handles.get(resolver_task_id)
    merged = (
        await merge_task(host, resolver_spec, resolver_handle)
        if resolver_handle is not None
        else None
    )
    if merged is not None:
        if parent_spec is not None and not await assert_parent_join_invariant(
            host,
            parent_spec, [spec["task_id"], resolver_task_id], handle.generation
        ):
            await _fail_resolver_join_invariant(
                host,
                spec,
                resolver_spec,
                resolver_result,
                parent_task_id=parent_task_id,
                attempt=attempt,
                max_attempts=max_attempts,
                extra_payload={"merge_sha": merged},
            )
            return None, True
        host.results[resolver_task_id] = replace(resolver_result, merge_sha=merged)
        await host.emit(
            "resolver_succeeded",
            task_id=spec["task_id"],
            parent_task_id=parent_task_id,
            resolver_task_id=resolver_task_id,
            attempt=attempt,
            max_attempts=max_attempts,
            status="succeeded",
            merge_sha=merged,
            generation=handle.generation,
        )
        if sanitized_envelope is not None:
            host.record_accepted_envelope(spec["task_id"], sanitized_envelope)
        await _cleanup_resolver_worktree(host, resolver_spec)
        return merged, True
    if resolver_spec.get("_resolver_join_invariant_failed"):
        await _fail_resolver_join_invariant(
            host,
            spec,
            resolver_spec,
            resolver_result,
            parent_task_id=parent_task_id,
            attempt=attempt,
            max_attempts=max_attempts,
        )
        return None, True
    return None, False


async def resolve_merge_conflict(
    host: MergeHost,
    spec: dict[str, Any],
    handle: Any,
    conflict: dict[str, Any],
    envelope: Mapping[str, Any] | None,
    sanitized_envelope: dict[str, Any] | None,
) -> str | None:
    """Run bounded resolver children and publish only after the join check."""
    if not resolver_enabled_for(host, spec):
        return None
    max_attempts = resolver_attempt_limit(host, spec)
    parent_task_id = spec.get("parent_task_id")
    parent_spec = (
        session_spec(host.session_tasks, parent_task_id)
        if isinstance(parent_task_id, str)
        else None
    )
    integration_head = conflict.get("integration_head")
    if not isinstance(integration_head, str) or not integration_head:
        integration_head = await host.git_stdout(
            Path(spec["repo"]), "rev-parse", "refs/heads/main", check=False
        )
    if not integration_head:
        host.resolver_failures[spec["task_id"]] = "resolver_missing_integration_head"
        return None
    # A conflict itself establishes the head against which the suspended
    # parent must be joined.  Keep a pre-existing accepted head if another
    # child won the merge race before this resolver was admitted.
    if isinstance(parent_task_id, str):
        host.accepted_integration_heads.setdefault(parent_task_id, integration_head)
    if max_attempts == 0:
        host.resolver_failures[spec["task_id"]] = "resolver_attempts_exhausted"
        await host.emit(
            "resolver_failed",
            task_id=spec["task_id"],
            parent_task_id=parent_task_id,
            status="attempts_exhausted",
            reason="resolver_attempts_exhausted",
            conflicted_files=conflict.get("conflicted_files", ()),
            diff_evidence=conflict.get("diff_evidence", ""),
            attempts=0,
            max_attempts=max_attempts,
        )
        return None

    for attempt in range(1, max_attempts + 1):
        resolver_spec = build_resolver_spec(
            host,
            spec, conflict, envelope, attempt=attempt, max_attempts=max_attempts
        )
        resolver_task_id = resolver_spec["task_id"]
        host.session_tasks.append(
            {
                "task_id": resolver_task_id,
                "kind": "resolver",
                "depends_on": [spec["task_id"]],
                "spec": resolver_spec,
            }
        )
        try:
            await host.emit(
                "resolver_child_admitted",
                task_id=spec["task_id"],
                parent_task_id=parent_task_id,
                resolver_task_id=resolver_task_id,
                attempt=attempt,
                max_attempts=max_attempts,
                conflicted_files=resolver_spec["conflicted_files"],
                diff_evidence=resolver_spec["diff_evidence"],
                diff_truncated=resolver_spec["diff_truncated"],
                parent_intent_summaries=resolver_spec["parent_intent_summaries"],
                source_branch=resolver_spec["_resolver_source_branch"],
                staging_branch=resolver_spec["branch"],
                write_authority=True,
            )
            coroutine = host.supervise_task(resolver_spec)
            if host.task_group is None:
                await coroutine
            else:
                await host.task_group.create_task(coroutine)
        except asyncio.CancelledError:
            await _cleanup_resolver_worktree(host, resolver_spec)
            raise

        resolver_result = host.results.get(resolver_task_id)
        resolver_envelope = host.task_envelopes.get(resolver_task_id)
        explicit_unresolvable = bool(
            resolver_envelope is not None
            and (
                resolver_envelope.get("status") == "unresolvable"
                or str(resolver_envelope.get("failure_reason", "")).lower()
                in {"unresolvable", "resolver_unresolvable", "unresolvable_verdict"}
            )
        )
        if resolver_result is not None and resolver_result.status == "succeeded":
            merged, done = await _try_publish_resolver_attempt(
                host,
                spec,
                resolver_spec,
                resolver_result,
                handle,
                parent_spec,
                sanitized_envelope,
                parent_task_id=parent_task_id,
                attempt=attempt,
                max_attempts=max_attempts,
            )
            if done:
                return merged
            last_reason = "resolver_merge_failed"
        else:
            last_reason = (
                envelope_text(resolver_envelope, "failure_reason")
                if resolver_envelope is not None
                else None
            ) or (
                resolver_result.reason
                if resolver_result is not None and resolver_result.reason
                else "resolver_failed"
            )
        last_status = "unresolvable" if explicit_unresolvable else "failed"
        await host.emit(
            "resolver_failed",
            task_id=spec["task_id"],
            parent_task_id=parent_task_id,
            resolver_task_id=resolver_task_id,
            attempt=attempt,
            max_attempts=max_attempts,
            status=last_status,
            reason=last_reason,
            summary=envelope_text(resolver_envelope, "summary"),
            conflicted_files=resolver_spec["conflicted_files"],
            diff_evidence=resolver_spec["diff_evidence"],
        )
        if resolver_result is None or resolver_result.status == "succeeded":
            host.results[resolver_task_id] = TaskResult(
                task_id=resolver_task_id,
                status="failed",
                exit_code=1,
                reason=last_reason,
            )
        await _cleanup_resolver_worktree(host, resolver_spec)
        if explicit_unresolvable:
            host.resolver_failures[spec["task_id"]] = "resolver_unresolvable"
        elif attempt == max_attempts:
            host.resolver_failures[spec["task_id"]] = "resolver_attempts_exhausted"
    return None


async def _cleanup_merge_staging(
    host: MergeHost,
    seq: Any,
    repo: Path,
    *,
    task_id: str,
    staging_tip: str | None,
    retain_staging: bool,
    committed: bool,
    deferred: list[tuple[dict[str, Any], bool]],
) -> bool:
    try:
        if hasattr(seq, "cleanup_staging") and not retain_staging:
            await asyncio.to_thread(seq.cleanup_staging, repo)
    except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
        emitted = await flush_sequencer_events(host, seq, deferred_observers=deferred)
        if committed and "merge_staging_cleanup_failed" not in emitted:
            await host.emit(
                "merge_staging_cleanup_failed",
                task_id=task_id,
                staging_sha=staging_tip,
                reason=exc.__class__.__name__,
            )
        return True
    await flush_sequencer_events(host, seq, deferred_observers=deferred)
    return False


async def _emit_merge_failure(
    host: MergeHost,
    exc: Exception,
    *,
    task_id: str,
    generation: int,
    fallback_head: str | None,
    record_conflict: bool = False,
    handle_non_fast_forward: bool = False,
) -> None:
    error_type = exc.__class__.__name__
    if isinstance(exc, ResolverJoinInvariantError):
        await host.emit(
            "merge_failed",
            task_id=task_id,
            merge_error=error_type,
            status="join_invariant_failed",
            reason="parent_worktree_head_mismatch",
            message=str(exc)[:512],
            generation=generation,
        )
        return
    if isinstance(exc, MergeConflictError):
        summary = str(exc)[:512]
        diff_evidence = exc.diff_evidence
        conflict_payload: dict[str, Any] = {
            # Keep the old event kind and fields so renderers and operators
            # consuming merge_failed remain compatible.
            "merge_error": error_type,
            "message": summary,
            "status": "merge_conflict",
            "conflicted_files": exc.conflicted_files,
            "summary": summary,
            "diff_evidence": diff_evidence,
            "evidence": diff_evidence,
            "diff": diff_evidence,
            "unified_diff": diff_evidence,
            "diff_truncated": exc.diff_truncated,
            "integration_head": exc.integration_head or fallback_head,
            "generation": generation,
        }
        if record_conflict:
            host.merge_conflicts[task_id] = dict(conflict_payload)
        await host.emit("merge_failed", task_id=task_id, **conflict_payload)
        return
    extra: dict[str, Any] = {}
    if not (handle_non_fast_forward and error_type == "NonFastForwardError"):
        extra["internal"] = True
    await host.emit(
        "merge_failed",
        task_id=task_id,
        merge_error=error_type,
        message=str(exc)[:512],
        generation=generation,
        **extra,
    )


async def _ff_and_verify_parent_worktree(
    host: MergeHost,
    parent_spec: dict[str, Any],
    parent_worktree: Path,
    repo: Path,
    branch_ref: str,
    source_head: str,
    staging_tip: str,
) -> None:
    advanced = await host.git(
        parent_worktree, "merge", "--ff-only", "--no-edit", staging_tip, check=False
    )
    if advanced.returncode != 0:
        raise RuntimeError("parent private integration fast-forward failed")
    accepted = await host.git_stdout(
        parent_worktree, "rev-parse", "--verify", "HEAD^{commit}", check=False
    )
    if accepted != staging_tip:
        raise RuntimeError("parent private integration head mismatch")
    integrity = await host.worker_success_integrity(parent_spec, parent_worktree)
    if integrity is not None:
        raise RuntimeError(f"parent integration postcondition failed: {integrity}")
    current_source_head = await host.git_stdout(
        repo, "rev-parse", "--verify", f"{branch_ref}^{{commit}}", check=False
    )
    if current_source_head != source_head:
        raise RuntimeError("child source branch changed before integration was accepted")


async def _integrate_child_into_suspended_parent(
    host: MergeHost, spec: dict[str, Any], handle: Any
) -> str | None:
    """Integrate a child into its suspended parent without publishing main.

    ``prepare_staging`` rebases the child onto the parent's current private
    base.  A critical prepared event is the write-ahead record; then one
    fast-forward updates the clean parent branch and worktree; finally a
    critical committed event makes the new private base visible to resume.
    The staging ref is retained when the second barrier is not reached.
    """
    task_id = spec["task_id"]
    parent_task_id = spec.get("parent_task_id")
    parent_spec = (
        session_spec(host.session_tasks, parent_task_id)
        if isinstance(parent_task_id, str)
        else None
    )
    repo = Path(spec["repo"])
    if parent_spec is None or repo.resolve() != Path(parent_spec["repo"]).resolve():
        return None
    assert isinstance(parent_task_id, str)
    branch = spec["branch"]
    parent_worktree = Path(parent_spec["worktree_path"])
    await host.emit(
        "merge_started",
        task_id=task_id,
        branch=branch,
        generation=handle.generation,
        target="suspended_parent",
        parent_task_id=parent_task_id,
    )
    task_key = hashlib.sha256(task_id.encode()).hexdigest()[:16]
    throwaway = host.session_dir / ".cambium" / "merge-wt" / f"task-{task_key}"
    deferred: list[tuple[dict[str, Any], bool]] = []
    seq = make_sequencer(host, task_id, deferred)
    prepared_persisted = False
    integrated_persisted = False
    merge_failed = False
    staging_tip: str | None = None
    parent_head: str | None = None
    branch_ref = branch if branch.startswith("refs/") else f"refs/heads/{branch}"
    try:
        async with host.merge_lock:
            integrity = await host.worker_success_integrity(parent_spec, parent_worktree)
            if integrity is not None:
                raise RuntimeError(f"parent integration precondition failed: {integrity}")
            source_head = await host.git_stdout(
                repo, "rev-parse", "--verify", f"{branch_ref}^{{commit}}", check=False
            )
            if source_head is None:
                raise RuntimeError("child source branch has no commit to integrate")
            parent_head = await host.git_stdout(
                parent_worktree, "rev-parse", "--verify", "HEAD^{commit}", check=False
            )
            if parent_head is None or parent_head != parent_spec.get("base_commit"):
                raise RuntimeError("parent private base changed before child integration")
            staging_tip = await asyncio.to_thread(
                seq.prepare_staging, repo, throwaway, branch, parent_head
            )
            await flush_sequencer_events(host, seq, deferred_observers=deferred)
            if hasattr(seq, "ensure_staging_clean"):
                await asyncio.to_thread(seq.ensure_staging_clean, repo)
                await flush_sequencer_events(host, seq, deferred_observers=deferred)
            current_source_head = await host.git_stdout(
                repo, "rev-parse", "--verify", f"{branch_ref}^{{commit}}", check=False
            )
            if current_source_head != source_head:
                raise RuntimeError("child source branch changed during integration staging")
            await host.emit(
                "child_integration_prepared",
                task_id=task_id,
                parent_task_id=parent_task_id,
                old=parent_head,
                new=staging_tip,
                repo=str(repo),
                parent_branch=parent_spec["branch"],
                child_branch=branch,
                staging_ref=seq.staging_ref,
                staging_branch=seq.staging_branch,
                staging_worktree=str(throwaway),
                generation=handle.generation,
                _deferred_observers=deferred,
            )
            prepared_persisted = True
            await _ff_and_verify_parent_worktree(
                host,
                parent_spec, parent_worktree, repo, branch_ref, source_head, staging_tip
            )
            await host.emit(
                "child_integrated",
                task_id=task_id,
                parent_task_id=parent_task_id,
                old=parent_head,
                new=staging_tip,
                repo=str(repo),
                parent_branch=parent_spec["branch"],
                child_branch=branch,
                source_head=source_head,
                generation=handle.generation,
                recovered=False,
                _deferred_observers=deferred,
            )
            integrated_persisted = True
            parent_spec["base_commit"] = staging_tip
            parent_spec["_base_is_published"] = False
            host.accepted_integration_heads[parent_task_id] = staging_tip
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
        merge_failed = True
        await _emit_merge_failure(
            host,
            exc, task_id=task_id, generation=handle.generation, fallback_head=parent_head
        )
    finally:
        cleanup_failed = await _cleanup_merge_staging(
            host,
            seq,
            repo,
            task_id=task_id,
            staging_tip=staging_tip,
            retain_staging=prepared_persisted and not integrated_persisted,
            committed=integrated_persisted,
            deferred=deferred,
        )
    try:
        await host.notify_deferred_observers(deferred)
    except (
        OSError,
        RuntimeError,
        TypeError,
        ValueError,
        subprocess.SubprocessError,
    ) as exc:
        merge_failure_payload: dict[str, Any] = {
            "merge_error": exc.__class__.__name__,
            "message": str(exc)[:512],
            "generation": handle.generation,
            "internal": True,
        }
        if integrated_persisted:
            # The private integration already advanced the parent's durable
            # head. A deferred observer failure is diagnostic, not a
            # rejection of the successful task result.
            merge_failure_payload["recoverable"] = True
        await host.emit("merge_failed", task_id=task_id, **merge_failure_payload)
        if not integrated_persisted:
            return None
    if merge_failed or (cleanup_failed and not integrated_persisted):
        return None
    return staging_tip


async def _prepare_publish_staging_tip(
    host: MergeHost,
    spec: dict[str, Any],
    handle: Any,
    seq: Any,
    repo: Path,
    throwaway: Path,
    branch: str,
    current_main: str,
) -> str:
    task_id = spec["task_id"]
    if not spec.get("_resolver_child"):
        return await asyncio.to_thread(
            seq.prepare_staging, repo, throwaway, branch, current_main
        )
    parent_task_id = spec.get("parent_task_id")
    parent_spec = (
        session_spec(host.session_tasks, parent_task_id)
        if isinstance(parent_task_id, str)
        else None
    )
    if parent_spec is not None and not await assert_parent_join_invariant(
        host,
        parent_spec,
        [str(spec.get("resolver_conflict_task_id", task_id)), task_id],
        handle.generation,
        consume=False,
    ):
        spec["_resolver_join_invariant_failed"] = True
        raise ResolverJoinInvariantError(
            "parent worktree was not at the accepted head before resolver publish"
        )
    # A resolver commits the already-resolved two-parent merge in its fresh
    # staging worktree. Rebasing that merge commit would replay the source
    # parent and recreate the conflict, so publish its verified tip directly
    # through the same atomic fast-forward primitive.
    staging_tip = await host.git_stdout(
        repo, "rev-parse", "--verify", f"refs/heads/{branch}^{{commit}}", check=False
    )
    if not staging_tip:
        raise RuntimeError("resolver branch has no commit to publish")
    return staging_tip


async def merge_task(host: MergeHost, spec: dict[str, Any], handle: Any) -> str | None:
    """Stage and atomically publish the worker branch onto refs/heads/main.

    On a non-fast-forward refusal a backward-compatible ``merge_failed``
    event is appended.  A conflict uses that same event kind but carries a
    structured ``status=merge_conflict`` envelope.  The envelope is kept
    in ``_merge_conflicts`` so the task supervisor can optionally admit a
    dedicated resolver child without changing this method's ``None``
    return contract.
    """
    if spec.get("_private_parent_integration") is True:
        return await _integrate_child_into_suspended_parent(host, spec, handle)
    task_id = spec["task_id"]
    repo = Path(spec["repo"])
    branch = spec["branch"]
    await host.emit(
        "merge_started", task_id=task_id, branch=branch, generation=handle.generation
    )
    task_key = hashlib.sha256(task_id.encode()).hexdigest()[:16]
    throwaway = host.session_dir / ".cambium" / "merge-wt" / f"task-{task_key}"
    deferred: list[tuple[dict[str, Any], bool]] = []
    seq = make_sequencer(host, task_id, deferred)
    ref_published = False
    committed_persisted = False
    merge_failed = False
    staging_tip: str | None = None
    current_main: str | None = None
    branch_ref = branch if branch.startswith("refs/") else f"refs/heads/{branch}"
    host.merge_conflicts.pop(task_id, None)
    try:
        async with host.merge_lock:  # Unio single-writer: serialized merges
            current_main = await host.git_stdout(
                repo, "rev-parse", "refs/heads/main", check=False
            )
            if not current_main:
                raise RuntimeError("no refs/heads/main to publish onto")
            source_head = await host.git_stdout(
                repo, "rev-parse", "--verify", f"{branch_ref}^{{commit}}", check=False
            )
            if source_head is None:
                raise RuntimeError("task source branch has no commit to publish")
            staging_tip = await _prepare_publish_staging_tip(
                host,
                spec, handle, seq, repo, throwaway, branch, current_main
            )
            # publish_merge is ref-only by contract. If this repository's
            # primary worktree has ``main`` checked out, advancing the ref
            # leaves its files and index at the old commit; git status can
            # therefore report a staged delta even though this operation
            # did not mutate the main working tree. Do not reset or
            # checkout here: that would violate ref-only publication and
            # could destroy caller-owned edits.
            await flush_sequencer_events(host, seq, deferred_observers=deferred)
            if hasattr(seq, "ensure_staging_clean") and not spec.get("_resolver_child"):
                await asyncio.to_thread(seq.ensure_staging_clean, repo)
                await flush_sequencer_events(host, seq, deferred_observers=deferred)
            source_head_before_publish = await host.git_stdout(
                repo, "rev-parse", "--verify", f"{branch_ref}^{{commit}}", check=False
            )
            if source_head_before_publish != source_head:
                raise RuntimeError("task source branch changed during publication staging")
            primary_snapshot = await host.snapshot_primary_worktree(repo)
            await asyncio.to_thread(seq.publish_merge, repo, staging_tip, current_main)
            ref_published = True
            source_head_after_publish = await host.git_stdout(
                repo, "rev-parse", "--verify", f"{branch_ref}^{{commit}}", check=False
            )
            if source_head_after_publish != source_head:
                raise RuntimeError("task source branch changed before publication was accepted")
            await host.emit(
                "merge_committed",
                task_id=task_id,
                old=current_main,
                new=staging_tip,
                repo=str(repo),
                branch=branch,
                source_head=source_head,
                generation=handle.generation,
                _deferred_observers=deferred,
            )
            committed_persisted = True
            await host.resync_primary_worktree(
                repo,
                current_main,
                staging_tip,
                snapshot=primary_snapshot,
                task_id=task_id,
                generation=handle.generation,
                deferred_observers=deferred,
            )
            parent_task_id = spec.get("parent_task_id")
            if isinstance(parent_task_id, str) and staging_tip is not None:
                host.accepted_integration_heads[parent_task_id] = staging_tip
                await _advance_parent_worktree(host, spec, staging_tip, current_main)
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
        merge_failed = True
        await _emit_merge_failure(
            host,
            exc,
            task_id=task_id,
            generation=handle.generation,
            fallback_head=current_main,
            record_conflict=True,
            handle_non_fast_forward=True,
        )
    finally:
        cleanup_failed = await _cleanup_merge_staging(
            host,
            seq,
            repo,
            task_id=task_id,
            staging_tip=staging_tip,
            retain_staging=ref_published and not committed_persisted,
            committed=committed_persisted,
            deferred=deferred,
        )
    try:
        await host.notify_deferred_observers(deferred)
    except (
        OSError,
        RuntimeError,
        TypeError,
        ValueError,
        subprocess.SubprocessError,
    ) as exc:
        await host.emit(
            "merge_failed",
            task_id=task_id,
            merge_error=exc.__class__.__name__,
            message=str(exc)[:512],
            generation=handle.generation,
            internal=True,
        )
        return None
    # Cleanup cannot revoke a published, durably recorded artifact.
    if merge_failed or (cleanup_failed and not committed_persisted):
        return None
    return staging_tip
