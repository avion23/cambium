"""Finite repository-task rollouts through the normal Cambium supervisor.

Fixtures and verification commands are operator-owned. Each rollout uses a
private repository; only its accepted Git head is checked. No DSPy at runtime.
"""

from __future__ import annotations

import asyncio
import json
import math
import subprocess
import sys
import tempfile
import threading
import time
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

from .branch_history import session_event_stores
from .oneshot import OneShotConfig, build_plan, resolve_provider
from .process_env import build_subprocess_env
from .prompts import validate_policy
from .stats import row_cached, row_input, row_output
from .store import iter_event_pages
from .supervisor import run_plan
from .worker import MAX_CONSECUTIVE_INVALID_ACTIONS


class ExperimentBudgetExceeded(RuntimeError):
    pass


def _finite_nonneg_int(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return int(value) if value >= 0 else None


@dataclass
class ExperimentBudget:
    max_calls: int
    max_tokens: int
    max_usd: float
    calls: int = 0
    tokens: int = 0
    cost_usd: float = 0.0
    rows: list[dict[str, Any]] = field(default_factory=list)
    _lock: threading.Lock = field(
        default_factory=threading.Lock, init=False, repr=False, compare=False
    )

    def __deepcopy__(self, memo: dict) -> ExperimentBudget:
        # Candidate copies share the experiment's resource owner.
        return self

    def check(self) -> None:
        with self._lock:
            if (
                self.calls >= self.max_calls
                or self.tokens >= self.max_tokens
                or self.cost_usd >= self.max_usd
            ):
                raise ExperimentBudgetExceeded("experiment call, token, or cash budget exhausted")

    def remaining_tokens(self) -> int:
        with self._lock:
            return max(1, self.max_tokens - self.tokens)

    def remaining_usd(self) -> float:
        with self._lock:
            return max(0.0, self.max_usd - self.cost_usd)

    def spent_usd(self) -> float:
        with self._lock:
            return self.cost_usd

    def record(self, usage: Mapping[str, Any] | None, cost: float = 0.0) -> tuple[int, float]:
        if isinstance(usage, Mapping):
            total = _finite_nonneg_int(usage.get("total_tokens"))
            delta_tokens = total if total is not None else row_input(usage) + row_output(usage)
        else:
            delta_tokens = 0
        if isinstance(cost, bool) or not isinstance(cost, int | float):
            delta_cost = 0.0
        else:
            parsed_cost = float(cost)
            delta_cost = parsed_cost if math.isfinite(parsed_cost) and parsed_cost > 0 else 0.0
        with self._lock:
            self.calls += 1
            self.tokens += delta_tokens
            self.cost_usd += delta_cost
        return delta_tokens, delta_cost

    def append_row(self, row: dict[str, Any]) -> None:
        with self._lock:
            self.rows.append(row)


def json_finite(value: Any) -> Any:
    """Copy value with non-finite floats mapped to None so strict JSON cannot fail.

    Provider-reported numbers can be non-finite (NaN, inf, -inf), which
    ``json.dumps(allow_nan=False)`` rejects and strict readers refuse. Mapping
    them to ``None`` (JSON ``null``) preserves the distinction between missing
    measurements and genuine ``0.0`` cost or duration. Dicts and lists are
    rebuilt; ordinary JSON scalars pass through unchanged.
    """
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, dict):
        return {key: json_finite(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [json_finite(item) for item in value]
    return value


def write_json_report(path: Path, payload: Any) -> None:
    """Write an experiment report as strict JSON; non-finite floats become null."""
    path.write_text(
        json.dumps(json_finite(payload), indent=2, allow_nan=False) + "\n",
        encoding="utf-8",
    )


def load_cases(path: Path) -> list[dict[str, Any]]:
    cases = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
    if (
        not cases
        or not all(isinstance(c.get("id"), str) and c["id"] for c in cases)
        or len({case["id"] for case in cases}) != len(cases)
    ):
        raise ValueError("benchmark cases need unique ids")
    families: dict[str, str] = {}
    for case in cases:
        family = case.get("family", case["id"])
        if family in families and families[family] != case.get("split"):
            raise ValueError(f"benchmark family {family} crosses search/evaluation splits")
        families[family] = case.get("split")
        followups = case.get("followups", [])
        if not isinstance(followups, list) or not all(
            isinstance(text, str) and text.strip() for text in followups
        ):
            raise ValueError("benchmark followups must be a list of non-empty task strings")
        if "providers" in case:
            case_providers = case["providers"]
            if (
                not isinstance(case_providers, list)
                or not case_providers
                or not all(isinstance(name, str) and name.strip() for name in case_providers)
            ):
                raise ValueError("benchmark providers must be a non-empty list of provider names")
        if case.get("split") not in {"train", "val", "test"}:
            raise ValueError("benchmark split must be train, val, or test")
        if not isinstance(case.get("task"), str) or not case["task"].strip():
            raise ValueError("benchmark task must be non-empty")
        check = case.get("check")
        if not isinstance(check, list) or not check or not all(isinstance(x, str) for x in check):
            raise ValueError("benchmark check must be a command array")
        if not isinstance(case.get("files", {}), dict):
            raise ValueError("benchmark files must be a path-to-content mapping")
        if "repo" in case:
            case["repo"] = str((path.parent / case["repo"]).resolve())
    return cases


def _root_summaries(result: Any, task_id: str | None) -> list[str]:
    """Return the one user-facing root summary, if the plan produced one."""
    selected = next(
        (item for item in result.results if item.task_id == task_id),
        result.results[0] if result.results else None,
    )
    return [selected.summary] if selected is not None and selected.summary else []


def _git(repo: Path, *args: str) -> str:
    return subprocess.check_output(
        ["git", "-C", str(repo), *args],
        text=True,
        stderr=subprocess.PIPE,
    ).strip()


def _repository(case: dict, root: Path) -> Path:
    repo = root / "repo"
    repo.mkdir()
    _git(repo, "init", "-q", "-b", "main")
    _git(repo, "config", "user.name", "Cambium benchmark")
    _git(repo, "config", "user.email", "benchmark@invalid")
    if "repo" in case:
        _git(repo, "fetch", "--quiet", case["repo"], case.get("base_ref", "HEAD"))
        _git(repo, "merge", "--ff-only", "FETCH_HEAD")
    for name, text in case.get("files", {}).items():
        target = (repo / name).resolve()
        if not target.is_relative_to(repo) or ".git" in target.relative_to(repo).parts:
            raise ValueError("benchmark fixture path must stay inside its repository")
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")
    _git(repo, "add", ".")
    if "repo" not in case or _git(repo, "diff", "--cached", "--name-only"):
        _git(repo, "commit", "-qm", "benchmark input")
    return repo


@dataclass(slots=True)
class EventCounts:
    """Shared event tallies; manual rollovers are a subset of all K0 rollovers."""

    kinds: Counter[str] = field(default_factory=Counter)
    result_statuses: Counter[str] = field(default_factory=Counter)
    summary_calls: int = 0
    tool_failures: int = 0
    invalid_actions: int = 0
    summary_contract_failures: int = 0
    folds_succeeded: int = 0
    k0_rollovers: int = 0
    manual_rollovers: int = 0
    last_session_status: str | None = None

    def observe(self, kind: str, payload: Mapping[str, Any]) -> None:
        self.kinds[kind] += 1
        if kind == "usage_event":
            self.summary_calls += payload.get("call_kind") == "summary"
        elif kind == "tool_event":
            self.tool_failures += payload.get("ok") is False
        elif kind == "result":
            status = payload.get("status")
            if isinstance(status, str):
                self.result_statuses[status] += 1
        elif kind == "session_ended":
            status = payload.get("session_status")
            if isinstance(status, str) and status:
                self.last_session_status = status
        elif kind == "context_epoch_advanced":
            reason = str(payload.get("reason") or "").casefold()
            rollover = "k0" in reason or "rollover" in reason
            self.k0_rollovers += rollover
            self.folds_succeeded += not rollover
            self.manual_rollovers += payload.get("reason") == "manual K0 rollover"
        elif kind == "log":
            message = payload.get("message")
            if isinstance(message, str):
                self.invalid_actions += message.startswith("invalid_action:")
                self.summary_contract_failures += message.startswith("summary_contract_failure:")


_TRACE_TERMINAL_KINDS = frozenset(
    {"result", "exit", "worker_failed", "worker_terminated", "timeout"}
)
_TRACE_CHILD_TERMINAL_KINDS = frozenset({"child_result", "child_failed", "child_rejected"})
_REPORT_FAILURE_KINDS = frozenset({"child_rejected", "worker_failed", "merge_failed"})


@dataclass(slots=True)
class _TraceSummary:
    counts: EventCounts = field(default_factory=EventCounts)
    peak_pending: int = 0
    peak_active: int = 0
    observed_tools: set[str] = field(default_factory=set)
    failures: list[Any] = field(default_factory=list)
    task_providers: dict[str, set[str]] = field(default_factory=dict)
    failed_calls: int = 0
    output_tokens: int = 0
    cached_tokens: int = 0
    child_policies: list[dict[str, Any]] = field(default_factory=list)
    _pending: dict[str | None, set[str]] = field(default_factory=dict)
    _parents: dict[str | None, str | None] = field(default_factory=dict)
    _active: dict[str | None, Any] = field(default_factory=dict)

    def _observe_child_concurrency(
        self, kind: str, data: Mapping[str, Any], task: str | None, generation: Any
    ) -> None:
        if kind == "child_admitted":
            child = data["child_task_id"]
            parent = data.get("parent_task_id") or task
            self._parents[child] = parent
            children = self._pending.setdefault(parent, set())
            children.add(child)
            self.peak_pending = max(self.peak_pending, len(children))
        elif kind == "run_task" and task in self._parents:
            self._active[task] = generation
            siblings = Counter(self._parents[child] for child in self._active)
            self.peak_active = max(self.peak_active, max(siblings.values(), default=0))
        elif kind in _TRACE_CHILD_TERMINAL_KINDS:
            child_id = data.get("child_task_id") or task
            parent_id = data.get("parent_task_id") or self._parents.get(child_id) or task
            if generation is None or self._active.get(child_id) == generation:
                self._active.pop(child_id, None)
            if isinstance(child_id, str):
                self._pending.get(parent_id, set()).discard(child_id)
        elif kind in _TRACE_TERMINAL_KINDS:
            # A late exit from an older process must not clear a reused task.
            if generation is None or self._active.get(task) == generation:
                self._active.pop(task, None)
        elif kind == "session_ended":
            self._active.clear()

    def _observe_report_details(
        self, kind: str, data: Mapping[str, Any], event: Mapping[str, Any]
    ) -> None:
        if kind == "usage_event":
            if data.get("failure_reason"):
                self.failed_calls += 1
            else:
                self.task_providers.setdefault(event.get("task_id", "unknown"), set()).add(
                    data.get("provider", "unknown")
                )
            usage = data.get("usage")
            if isinstance(usage, Mapping):
                self.output_tokens += row_output(usage)
                self.cached_tokens += row_cached(usage)
        elif kind == "context_fork":
            self.child_policies.append(
                {
                    k: data.get(k)
                    for k in ("child_task_id", "resolved_context_mode", "resolved_placement")
                }
            )
        elif kind in _REPORT_FAILURE_KINDS or (kind == "result" and data.get("status") == "failed"):
            self.failures.append(data)

    def observe(self, event: Mapping[str, Any]) -> None:
        kind = event.get("kind", "")
        raw_payload = event.get("payload")
        data: Mapping[str, Any] = raw_payload if isinstance(raw_payload, Mapping) else {}
        self.counts.observe(kind, data)
        if kind == "tool_event" and data.get("ok"):
            tool = data.get("tool")
            if isinstance(tool, str):
                self.observed_tools.add(tool)
        self._observe_child_concurrency(kind, data, event.get("task_id"), event.get("generation"))
        self._observe_report_details(kind, data, event)


def _fold_trace_events(events: Iterable[Mapping[str, Any]]) -> _TraceSummary:
    summary = _TraceSummary()
    for event in events:
        summary.observe(event)
    return summary


def _trace_event_counts(
    events: Iterable[Mapping[str, Any]],
) -> tuple[EventCounts, int, int, set[str]]:
    """One trace scan: shared counts and peak queued/dispatched sibling overlap."""
    summary = _fold_trace_events(events)
    return summary.counts, summary.peak_pending, summary.peak_active, summary.observed_tools


def _breaker_strike(event: dict) -> bool:
    """Return whether the agent loop has already decided this rollout failed."""
    if event.get("kind") != "log":
        return False
    message = event.get("payload", {}).get("message")
    return (
        isinstance(message, str)
        and message.startswith("invalid_action:")
        and message.endswith(f" (strike {MAX_CONSECUTIVE_INVALID_ACTIONS})")
    )


def _restrict_case_providers(
    resolved: Any,
    environment: dict[str, str],
    case: dict[str, Any],
    *,
    strict_pin: bool = False,
) -> tuple[Any, dict[str, str]]:
    """Restrict one benchmark rollout to its declared pool or explicit provider pin.

    When a benchmark case declares ``providers``, keep only those credential-ready
    providers.  Otherwise, when the caller explicitly pinned a provider/model
    (``strict_pin=True``), narrow ``authorized_providers``, ``provider_env_keys``,
    ``model_candidates``, and ``environment`` to ``resolved.assigned_provider``
    so timeouts or rate limits never silently fall back to another provider and
    contaminate eval measurements.
    """
    case_providers = case.get("providers")
    if case_providers is not None:
        if not isinstance(case_providers, list) or not all(
            isinstance(name, str) and name.strip() for name in case_providers
        ):
            raise ValueError("benchmark providers must be a list of provider names")
    if case_providers:
        allowed_names = set(case_providers)
    elif strict_pin and resolved.assigned_provider:
        allowed_names = {resolved.assigned_provider}
    else:
        return resolved, environment

    from .provider_config import load_providers

    available = [
        provider
        for provider in load_providers(resolved.provider_config_path)
        if provider.name in allowed_names and provider.name in resolved.authorized_providers
    ]
    if case_providers and {provider.name for provider in available} != allowed_names:
        raise ValueError("benchmark provider pool is not credential-ready")
    if resolved.assigned_provider and resolved.assigned_provider not in allowed_names:
        raise ValueError("benchmark primary provider is outside its provider pool")
    if not available:
        raise ValueError("pinned benchmark provider is not credential-ready")

    allowed_env_keys = tuple(
        provider.api_key_env
        for provider in available
        if provider.api_key_env and provider.api_key_env in resolved.provider_env_keys
    )
    allowed_env_set = set(allowed_env_keys)
    narrowed_env = {k: v for k, v in environment.items() if k in allowed_env_set}
    models = {provider.model for provider in available if provider.model}
    if resolved.model and len(available) == 1:
        models = {resolved.model}
    narrowed = replace(
        resolved,
        authorized_providers=tuple(provider.name for provider in available),
        provider_env_keys=allowed_env_keys,
        model_candidates=tuple(sorted(models)),
    )
    return narrowed, narrowed_env


@dataclass
class _RolloutUsageTracker:
    budget: ExperimentBudget
    events: list[dict] = field(default_factory=list)
    abort_reason: str | None = None
    budget_exceeded: ExperimentBudgetExceeded | None = None
    rollout_calls: int = 0
    rollout_tokens: int = 0
    rollout_cost: float = 0.0
    owner: asyncio.Task | None = None

    def observe(self, event: dict) -> None:
        self.events.append(event)
        if self.abort_reason is None and _breaker_strike(event):
            # The worker has already decided the rollout failed.
            self.abort_reason = (
                f"agent emitted {MAX_CONSECUTIVE_INVALID_ACTIONS} consecutive invalid actions"
            )
            if self.owner is not None:
                self.owner.cancel()
        if event.get("kind") != "usage_event":
            return
        data = event.get("payload", {})
        delta_tokens, delta_cost = self.budget.record(
            data.get("usage") or {}, data.get("estimated_cost_usd", 0.0) or 0.0
        )
        self.rollout_calls += 1
        self.rollout_tokens += delta_tokens
        self.rollout_cost += delta_cost
        try:
            self.budget.check()
        except ExperimentBudgetExceeded as exc:
            self.budget_exceeded = exc
            if self.owner is not None:
                self.owner.cancel()


async def _execute_interactive(
    case: dict,
    resolved: OneShotConfig,
    repo: Path,
    root: Path,
    tracker: _RolloutUsageTracker,
    max_workers: int,
    turn_heads: list[str],
    user_summaries: list[str],
) -> Any:
    from .interactive import InteractiveSession

    session_config = replace(resolved, routing_state_path=root / "routing.json")
    session = InteractiveSession(session_config)
    session.acquire()
    try:
        for number, prompt in enumerate([case["task"], *case["followups"]], 1):
            tracker.budget.check()
            turn = session.prepare_turn(prompt)

            def live(event: dict, current=turn, owner=session) -> None:
                owner.observe_event(current, event)
                tracker.observe(event)

            result = await session.run_turn(
                turn,
                on_event=live,
                max_concurrent_tasks=max_workers,
            )
            user_summaries.extend(_root_summaries(result, turn.config.task_id))
            session.complete_turn(turn, succeeded=result.exit_code == 0)
            turn_heads.append(_git(repo, "rev-parse", "main"))
            if result.exit_code:
                break
            if number in case.get("compact_after_turns", []):
                session.compact()
            if case.get("reconnect_between_turns"):
                session.release()
                session = InteractiveSession(session_config)
                session.acquire()
    finally:
        session.release()
    return result


async def _execute_single_turn(
    resolved: OneShotConfig,
    environment: dict[str, str],
    repo: Path,
    root: Path,
    tracker: _RolloutUsageTracker,
    max_workers: int,
    turn_heads: list[str],
    user_summaries: list[str],
) -> Any:
    plan = build_plan(resolved, repo, root / "session")
    result = await run_plan(
        root / "session",
        plan,
        provider_environment=environment,
        routing_state_path=root / "routing.json",
        on_event=tracker.observe,
        max_concurrent_tasks=max_workers,
        context_reuse=True,
    )
    user_summaries.extend(_root_summaries(result, plan["tasks"][0]["task_id"]))
    turn_heads.append(_git(repo, "rev-parse", "main"))
    return result


async def _execute_rollout(
    case: dict,
    config: OneShotConfig,
    repo: Path,
    root: Path,
    tracker: _RolloutUsageTracker,
    max_workers: int,
    turn_heads: list[str],
    user_summaries: list[str],
) -> tuple[int, str]:
    tracker.owner = asyncio.current_task()
    # One wall budget covers the whole case, including follow-ups and reconnects.
    async with asyncio.timeout(config.max_wall_s):
        resolved, environment = resolve_provider(config, repo)
        resolved, environment = _restrict_case_providers(
            resolved,
            environment,
            case,
            strict_pin=config.provider is not None or config.model is not None,
        )
        if case.get("followups"):
            result = await _execute_interactive(
                case,
                resolved,
                repo,
                root,
                tracker,
                max_workers,
                turn_heads,
                user_summaries,
            )
        else:
            result = await _execute_single_turn(
                resolved,
                environment,
                repo,
                root,
                tracker,
                max_workers,
                turn_heads,
                user_summaries,
            )
        return result.exit_code, "; ".join(r.reason for r in result.results if r.reason)


@dataclass(frozen=True)
class _AcceptedVerification:
    accepted: str
    changed: list[str]
    checked: bool
    diagnostic: str
    scope_ok: bool


def _verify_accepted(case: dict, repo: Path, root: Path, base: str) -> _AcceptedVerification:
    accepted = _git(repo, "rev-parse", "main")
    changed = _git(repo, "diff", "--name-only", base, accepted).splitlines()
    # The checker sees accepted code, never an uncommitted worker tree.
    verify = root / "accepted"
    _git(repo, "worktree", "add", "--quiet", "--detach", str(verify), accepted)
    command = [sys.executable if part == "{python}" else part for part in case["check"]]
    check_env = build_subprocess_env(
        {},
        overrides={"PYTHONPATH": str(verify / "src"), "HOME": str(root)},
    )
    try:
        check = subprocess.run(
            command,
            cwd=verify,
            env=check_env,
            capture_output=True,
            text=True,
            timeout=60,
        )
        checked = check.returncode == 0
        diagnostic = (check.stdout + check.stderr)[-4000:]
    except subprocess.TimeoutExpired:
        checked, diagnostic = False, "verification timed out"
    allowed = case.get("allowed_files")
    scope_ok = allowed is None or set(changed) <= set(allowed)
    return _AcceptedVerification(accepted, changed, checked, diagnostic, scope_ok)


@dataclass(frozen=True)
class _TraceConstraints:
    missing_tools: set[str]
    children: int
    peak_pending_children: int
    peak_children: int
    summary_call_count: int
    rollovers: int
    trace_ok: bool
    counts: EventCounts


def _evaluate_trace_summary(
    case: dict,
    summary: _TraceSummary,
    base: str,
    accepted: str,
    turn_heads: list[str],
    user_summaries: list[str],
) -> _TraceConstraints:
    counts = summary.counts
    missing_tools = set(case.get("required_tools", [])) - summary.observed_tools
    children = counts.kinds["child_admitted"]
    summary_call_count = counts.summary_calls
    trace_ok = (
        not missing_tools
        and children >= case.get("required_children", 0)
        and summary.peak_active >= case.get("required_parallel_children", 0)
        and summary_call_count >= case.get("required_summary_calls", 0)
    )
    if case.get("read_only"):
        trace_ok = trace_ok and accepted == base
    if case.get("read_only_followups"):
        trace_ok = trace_ok and bool(turn_heads) and all(h == turn_heads[0] for h in turn_heads)
    rollovers = counts.manual_rollovers
    trace_ok = trace_ok and rollovers >= case.get("required_rollovers", 0)
    expected_summary_substrings = case.get("expected_summary_substrings") or []
    if expected_summary_substrings:
        joined_summary = "\n".join(user_summaries).casefold()
        trace_ok = trace_ok and all(
            isinstance(sub, str) and sub.casefold() in joined_summary
            for sub in expected_summary_substrings
        )
    return _TraceConstraints(
        missing_tools,
        children,
        summary.peak_pending,
        summary.peak_active,
        summary_call_count,
        rollovers,
        trace_ok,
        counts,
    )


def _evaluate_trace(
    case: dict,
    events: Iterable[Mapping[str, Any]],
    base: str,
    accepted: str,
    turn_heads: list[str],
    user_summaries: list[str],
) -> _TraceConstraints:
    return _evaluate_trace_summary(
        case, _fold_trace_events(events), base, accepted, turn_heads, user_summaries
    )


def _iter_session_events(
    session_dir: Path, fallback: Sequence[dict[str, Any]]
) -> Iterator[dict[str, Any]]:
    stores = session_event_stores(session_dir)
    if not stores:
        yield from fallback
        return
    for store in stores:
        for page in iter_event_pages(store):
            yield from page


def _build_report_row(
    case: dict,
    root: Path,
    base: str,
    verification: _AcceptedVerification,
    events: Iterable[Mapping[str, Any]],
    tracker: _RolloutUsageTracker,
    turn_heads: list[str],
    user_summaries: list[str],
    elapsed: float,
    exit_code: int,
    error: str,
) -> dict[str, Any]:
    summary = _fold_trace_events(events)
    trace = _evaluate_trace_summary(
        case, summary, base, verification.accepted, turn_heads, user_summaries
    )
    passed = exit_code == 0 and verification.checked and verification.scope_ok and trace.trace_ok
    calls, tokens = tracker.rollout_calls, tracker.rollout_tokens
    user_summary_chars = sum(len(text.strip()) for text in user_summaries)
    user_summary_lines = sum(
        len(text.strip().splitlines()) for text in user_summaries if text.strip()
    )
    score = (
        0.0
        if not passed
        else 0.9
        + 0.1 / (1 + elapsed / 60 + tokens / 10000 + calls / 10 + user_summary_chars / 1000)
    )

    return {
        "id": case["id"],
        "split": case["split"],
        "passed": passed,
        "score": score,
        "elapsed_s": round(elapsed, 3),
        "calls": calls,
        "tokens": tokens,
        "cost_usd": tracker.rollout_cost,
        "head": verification.accepted,
        "base": base,
        "changed": verification.changed,
        "providers": sorted({name for names in summary.task_providers.values() for name in names}),
        "children": trace.children,
        "peak_pending_children": trace.peak_pending_children,
        "peak_executing_children": trace.peak_children,
        "directory": str(root),
        "session_dir": str(root / "session"),
        "turn_heads": turn_heads,
        "source": case.get("source"),
        "family": case.get("family"),
        "rollovers": trace.rollovers,
        "summary_calls": trace.summary_call_count,
        "user_summary_chars": user_summary_chars,
        "user_summary_lines": user_summary_lines,
        "failed_provider_calls": summary.failed_calls,
        "malformed_actions": trace.counts.invalid_actions,
        "summary_contract_failures": trace.counts.summary_contract_failures,
        "tool_failures": trace.counts.tool_failures,
        "output_tokens": summary.output_tokens,
        "cached_tokens": summary.cached_tokens,
        "task_providers": {k: sorted(v) for k, v in summary.task_providers.items()},
        "child_policies": summary.child_policies,
        "feedback": (
            f"exit={exit_code}; check={verification.checked}; scope={verification.scope_ok}; "
            f"trace={trace.trace_ok}; missing_tools={sorted(trace.missing_tools)}; "
            f"parallel_children={trace.peak_children}/{case.get('required_parallel_children', 0)}; "
            f"pending_children={trace.peak_pending_children}; "
            f"summary_calls={trace.summary_call_count}/{case.get('required_summary_calls', 0)}; "
            f"{error}\n{verification.diagnostic}\n"
            f"{json.dumps(json_finite(summary.failures), allow_nan=False)[-3000:]}"
        ),
    }


def run_case(
    case: dict,
    policy: dict[str, str],
    *,
    output: Path,
    budget: ExperimentBudget,
    provider: str | None = None,
    model: str | None = None,
    reasoning_effort: str | None = None,
    max_turns: int = 12,
    max_wall_s: float = 300,
    max_workers: int = 3,
    rolling_compact_threshold_high: int | None = None,
    cast_policy: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Run, check and retain one real trajectory; never change the source repo."""
    budget.check()
    policy = validate_policy(policy)
    output.mkdir(parents=True, exist_ok=True)
    root = Path(tempfile.mkdtemp(prefix="task-", dir=output)).resolve()
    repo = _repository(case, root)
    base = _git(repo, "rev-parse", "HEAD")
    tracker = _RolloutUsageTracker(budget)
    turn_heads: list[str] = []
    user_summaries: list[str] = []
    started = time.monotonic()
    effective_threshold_high = (
        rolling_compact_threshold_high
        if rolling_compact_threshold_high is not None
        else case.get("rolling_compact_threshold_high")
    )
    effective_cast_policy = cast_policy if cast_policy is not None else case.get("cast_policy")
    config = OneShotConfig(
        prompt=case["task"],
        repo=repo,
        session_root=root / "session",
        provider=provider,
        model=model,
        reasoning_effort=reasoning_effort,
        max_turns=max_turns,
        max_wall_s=max_wall_s,
        max_restarts=0,
        max_tokens=budget.remaining_tokens(),
        prompt_policy=policy,
        rolling_compact_threshold_high=effective_threshold_high,
        cast_policy=effective_cast_policy,
    )

    try:
        exit_code, error = asyncio.run(
            _execute_rollout(
                case, config, repo, root, tracker, max_workers, turn_heads, user_summaries
            )
        )
    except TimeoutError:
        exit_code, error = 1, f"rollout wall budget exhausted ({max_wall_s:g}s)"
    except asyncio.CancelledError:
        exit_code = 1
        error = tracker.abort_reason or "experiment budget exhausted; rollout cancelled"
    elapsed = time.monotonic() - started
    verification = _verify_accepted(case, repo, root, base)
    row = _build_report_row(
        case,
        root,
        base,
        verification,
        _iter_session_events(root / "session", tracker.events),
        tracker,
        turn_heads,
        user_summaries,
        elapsed,
        exit_code,
        error,
    )
    budget.append_row(row)
    write_json_report(root / "report.json", row)
    if tracker.budget_exceeded is not None:
        raise tracker.budget_exceeded
    return row
