"""First-class session inspection, eval suite runner, and hillclimb comparison."""

from __future__ import annotations

import json
import math
import random
import subprocess
import time
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from statistics import median
from typing import Any

from .benchmark import (
    EventCounts,
    ExperimentBudget,
    ExperimentBudgetExceeded,
    json_finite,
    load_cases,
    run_case,
    write_json_report,
)
from .branch_history import session_event_stores
from .branch_model import finite_nonnegative
from .event_replay import is_recoverable_merge_failure
from .prompts import load_policy
from .stats import percentile, usage_breakdown
from .store import iter_event_pages

DEFAULT_EVAL_SUITE = Path(__file__).with_name("benchmarks") / "eval_suite.jsonl"
DEFAULT_EVAL_CALLS_PER_TRIAL = 40
DEFAULT_EVAL_MIN_CALLS = 200
DEFAULT_EVAL_TOKENS_PER_TRIAL = 500_000
DEFAULT_EVAL_MIN_TOKENS = 2_000_000
DEFAULT_EVAL_USD_PER_TRIAL = 1.0
DEFAULT_EVAL_MIN_USD = 5.0
SINGLE_RUN_WARNING = "SINGLE_RUN (n=1; driver noise floor ±35-46%)"
LOW_N_VERDICT = "INCONCLUSIVE (low n; run with --repeats 3 to clear ±35-46% noise floor)"
_READ_REPEAT_TOOLS = frozenset({"read_batch", "repo_query", "branch_history"})
_STATUS_RANK = {"empty": 0, "failed": 1, "suspended": 2, "succeeded": 3}
_BOOTSTRAP_RESAMPLES = 2000
_BOOTSTRAP_SEED = 0


def _finite_float(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    parsed = float(value)
    return parsed if math.isfinite(parsed) else None


def _non_neg_int(value: Any) -> int | None:
    if type(value) is not int or value < 0:
        return None
    return value


def _discover_event_stores(session_dir: Path) -> tuple[Path, tuple[Path, ...]]:
    """Locate durable event stores for a session dir or direct events.db path."""
    resolved = Path(session_dir).expanduser().resolve()
    if resolved.is_file() and not resolved.is_symlink():
        return resolved, (resolved,)
    stores = session_event_stores(resolved)
    if stores:
        return resolved, stores
    direct = resolved / "events.db"
    if direct.is_file() and not direct.is_symlink():
        return resolved, (direct,)
    return resolved, ()


@dataclass(slots=True)
class _SessionAccumulator:
    event_count: int = 0
    wall_s: float = 0.0
    max_turn: int = 0
    input_tokens: int = 0
    uncached_input_tokens: int = 0
    cached_tokens: int = 0
    cache_write_tokens: int = 0
    cache_known_input_tokens: int = 0
    cache_unknown_calls: int = 0
    output_tokens: int = 0
    cache_evidence_events: int = 0
    cache_hit_events: int = 0
    timed_output_tokens: int = 0
    total_latency_s: float = 0.0
    total_cost_usd: float = 0.0
    max_raw_tail_bytes: int = 0
    max_summary_trunk_bytes: int = 0
    fallbacks: int = 0
    active_fallbacks: dict[tuple[str, str], tuple[str, str | None]] = field(default_factory=dict)
    read_repeats: int = 0
    seen_reads: set[tuple[str, str]] = field(default_factory=set)
    providers: set[str] = field(default_factory=set)
    models: set[str] = field(default_factory=set)
    turn_rows: list[dict[str, Any]] = field(default_factory=list)
    task_states: dict[str, str] = field(default_factory=dict)


def _record_usage(
    acc: _SessionAccumulator, payload: Mapping[str, Any], task_id: str = "__default__"
) -> float:
    call_kind = payload.get("call_kind")
    kind_label = call_kind if isinstance(call_kind, str) and call_kind else "agent"

    usage = payload.get("usage")
    usage_map = usage if isinstance(usage, Mapping) else {}
    breakdown = usage_breakdown(usage_map)
    acc.input_tokens += breakdown.total_input
    acc.uncached_input_tokens += breakdown.uncached_input
    acc.cached_tokens += breakdown.cache_read
    acc.cache_write_tokens += breakdown.cache_write
    acc.output_tokens += breakdown.output
    if breakdown.cache_known:
        acc.cache_known_input_tokens += breakdown.total_input
    else:
        acc.cache_unknown_calls += 1

    cache_hit = payload.get("provider_cache_hit")
    if type(cache_hit) is bool:
        acc.cache_evidence_events += 1
        acc.cache_hit_events += cache_hit

    latency = finite_nonnegative(payload.get("latency_s"))
    if latency is not None and latency > 0:
        acc.total_latency_s += latency
        acc.timed_output_tokens += breakdown.output

    cost = finite_nonnegative(payload.get("estimated_cost_usd"))
    if cost is not None and cost > 0:
        acc.total_cost_usd += cost

    raw_tail = _non_neg_int(payload.get("raw_tail_bytes"))
    if raw_tail is not None and raw_tail > acc.max_raw_tail_bytes:
        acc.max_raw_tail_bytes = raw_tail
    trunk = _non_neg_int(payload.get("summary_trunk_bytes"))
    if trunk is not None and trunk > acc.max_summary_trunk_bytes:
        acc.max_summary_trunk_bytes = trunk

    provider = payload.get("provider")
    provider_str = provider if isinstance(provider, str) and provider else None
    if provider_str is not None:
        acc.providers.add(provider_str)
    model = payload.get("model")
    model_str = model if isinstance(model, str) and model else None
    if model_str is not None:
        acc.models.add(model_str)

    fell_back_from = payload.get("fell_back_from")
    fell_back_str = fell_back_from if isinstance(fell_back_from, str) and fell_back_from else None
    fb_key = (task_id, kind_label)
    if fell_back_str is not None:
        transition = (fell_back_str, provider_str)
        if acc.active_fallbacks.get(fb_key) != transition:
            acc.fallbacks += 1
            acc.active_fallbacks[fb_key] = transition
    else:
        acc.active_fallbacks.pop(fb_key, None)

    turn_hit_rate = (
        breakdown.cache_read / breakdown.total_input
        if breakdown.cache_known and breakdown.total_input > 0
        else None
    )
    acc.turn_rows.append(
        {
            "index": len(acc.turn_rows) + 1,
            "turn": _non_neg_int(payload.get("turn")),
            "call_kind": kind_label,
            "provider": provider_str,
            "model": model_str,
            "latency_s": latency,
            "input_tokens": breakdown.total_input,
            "uncached_input_tokens": breakdown.uncached_input,
            "cached_tokens": breakdown.cache_read,
            "cache_write_tokens": breakdown.cache_write,
            "output_tokens": breakdown.output,
            "cache_hit_rate": turn_hit_rate,
            "raw_tail_bytes": raw_tail,
            "summary_trunk_bytes": trunk,
            "fell_back_from": fell_back_str,
        }
    )
    return latency if latency is not None else 0.0


def _record_tool(acc: _SessionAccumulator, payload: Mapping[str, Any]) -> None:
    tool = payload.get("tool")
    cmd = payload.get("cmd")
    if isinstance(tool, str) and tool in _READ_REPEAT_TOOLS and isinstance(cmd, str) and cmd:
        sig = (tool, cmd)
        if sig in acc.seen_reads:
            acc.read_repeats += 1
        else:
            acc.seen_reads.add(sig)


def _normalize_task_status(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    if value == "succeeded":
        return "succeeded"
    if value == "suspended":
        return "suspended"
    if value in {"failed", "cancelled", "rejected", "timeout", "unresolvable"}:
        return "failed"
    return None


def _event_task_id(event: Mapping[str, Any], payload: Mapping[str, Any]) -> str:
    for candidate in (event.get("task_id"), payload.get("task_id")):
        if isinstance(candidate, str) and candidate:
            return candidate
    return "__default__"


_DIRECT_TASK_STATES: dict[str, str] = {
    "task_suspended": "suspended",
    "task_succeeded": "succeeded",
    "task_failed": "failed",
    "worker_failed": "failed",
}


def _apply_session_ended_states(task_states: dict[str, str], payload: Mapping[str, Any]) -> None:
    results = payload.get("results")
    if not isinstance(results, Mapping):
        return
    for raw_tid, raw_status in results.items():
        if isinstance(raw_tid, str) and raw_tid:
            if (status := _normalize_task_status(raw_status)) is not None:
                task_states[raw_tid] = status


def _record_task_state(
    acc: _SessionAccumulator, event: Mapping[str, Any], kind: str, payload: Mapping[str, Any]
) -> None:
    if kind == "session_ended":
        _apply_session_ended_states(acc.task_states, payload)
        return
    task_id = _event_task_id(event, payload)
    if direct := _DIRECT_TASK_STATES.get(kind):
        acc.task_states[task_id] = direct
    elif kind in {"task_assigned", "task_started", "run_task"}:
        acc.task_states.setdefault(task_id, "running")
    elif kind == "context_resume" and acc.task_states.get(task_id) == "suspended":
        acc.task_states[task_id] = "running"
    elif kind == "merge_failed":
        if (
            not is_recoverable_merge_failure(kind, payload)
            and acc.task_states.get(task_id) != "failed"
        ):
            acc.task_states[task_id] = "merge_failed"
    elif kind in {"merge_committed", "resolver_succeeded"}:
        if acc.task_states.get(task_id) == "merge_failed":
            acc.task_states[task_id] = "succeeded"
    elif kind == "result" and (status := _normalize_task_status(payload.get("status"))) is not None:
        acc.task_states[task_id] = status


def _resolve_session_status(
    counts: EventCounts, tasks_succeeded: int, tasks_failed: int, tasks_suspended: int
) -> str:
    if not counts.kinds:
        return "empty"
    if tasks_failed or counts.last_session_status in {"failed", "cancelled"}:
        return "failed"
    if tasks_suspended or counts.last_session_status == "suspended":
        return "suspended"
    if (
        tasks_succeeded
        or counts.last_session_status == "succeeded"
        or counts.kinds["merge_committed"]
    ):
        return "succeeded"
    return "failed"


def _scan_store(acc: _SessionAccumulator, counts: EventCounts, store_path: Path) -> None:
    """Fold one event store into ``acc``, bounding wall time strictly to that store."""
    acc.active_fallbacks.clear()
    mono_count = 0
    prev_mono: float | None = None
    wall_ms = 0.0
    store_latency_s = 0.0
    for page in iter_event_pages(store_path):
        for event in page:
            acc.event_count += 1
            kind = str(event.get("kind") or "")
            raw_payload = event.get("payload")
            payload: Mapping[str, Any] = raw_payload if isinstance(raw_payload, Mapping) else {}
            counts.observe(kind, payload)
            mono = finite_nonnegative(event.get("monotonic_ms"))
            if mono is not None:
                mono_count += 1
                if prev_mono is not None and mono >= prev_mono:
                    wall_ms += mono - prev_mono
                prev_mono = mono
            turn = _non_neg_int(payload.get("turn"))
            if turn is not None and turn > acc.max_turn:
                acc.max_turn = turn
            _record_task_state(acc, event, kind, payload)
            if kind == "usage_event":
                store_latency_s += _record_usage(acc, payload, _event_task_id(event, payload))
            elif kind == "tool_event":
                _record_tool(acc, payload)
    if mono_count >= 2:
        acc.wall_s += wall_ms / 1000.0
    else:
        acc.wall_s += store_latency_s


def inspect_session(session_dir: Path | str) -> dict[str, Any]:
    """Scan a session's durable event stores in one O(E) pass and return metrics."""
    resolved, stores = _discover_event_stores(Path(session_dir))
    acc = _SessionAccumulator()
    counts = EventCounts()
    for store_path in stores:
        _scan_store(acc, counts, store_path)

    effective_tokens_d10 = (
        10 * acc.uncached_input_tokens
        + acc.cached_tokens
        + 13 * acc.cache_write_tokens
        + 10 * acc.output_tokens
    )
    kinds = counts.kinds
    tasks_started = kinds["task_assigned"] or kinds["task_started"] or kinds["run_task"]
    tasks_succeeded = sum(1 for state in acc.task_states.values() if state == "succeeded")
    tasks_failed = sum(
        1 for state in acc.task_states.values() if state in {"failed", "merge_failed"}
    )
    tasks_suspended = sum(1 for state in acc.task_states.values() if state == "suspended")
    agent_calls = kinds["usage_event"] - counts.summary_calls
    return {
        "session_dir": str(resolved),
        "db_count": len(stores),
        "event_count": acc.event_count,
        "tasks_started": tasks_started,
        "tasks_succeeded": tasks_succeeded,
        "tasks_failed": tasks_failed,
        "tasks_suspended": tasks_suspended,
        "merges_started": kinds["merge_started"],
        "merges_committed": kinds["merge_committed"],
        "status": _resolve_session_status(counts, tasks_succeeded, tasks_failed, tasks_suspended),
        "wall_s": round(acc.wall_s, 3),
        "turns": acc.max_turn if acc.max_turn > 0 else agent_calls,
        "calls_total": kinds["usage_event"],
        "agent_calls": agent_calls,
        "summary_calls": counts.summary_calls,
        "input_tokens": acc.input_tokens,
        "cached_tokens": acc.cached_tokens,
        "cache_write_tokens": acc.cache_write_tokens,
        "uncached_input_tokens": acc.uncached_input_tokens,
        "cache_known_input_tokens": acc.cache_known_input_tokens,
        "cache_unknown_calls": acc.cache_unknown_calls,
        "output_tokens": acc.output_tokens,
        "cache_hit_rate": (
            acc.cached_tokens / acc.cache_known_input_tokens
            if acc.cache_known_input_tokens > 0
            else None
        ),
        "cache_evidence_events": acc.cache_evidence_events,
        "cache_hit_events": acc.cache_hit_events,
        "reported_hit_rate": (
            acc.cache_hit_events / acc.cache_evidence_events
            if acc.cache_evidence_events > 0
            else None
        ),
        "effective_tokens_d10": effective_tokens_d10,
        "effective_tokens_d": effective_tokens_d10 / 10.0,
        "output_tokens_per_s": (
            acc.timed_output_tokens / acc.total_latency_s if acc.total_latency_s > 0 else None
        ),
        "cost_usd": round(acc.total_cost_usd, 6) if acc.total_cost_usd > 0 else None,
        "folds_succeeded": counts.folds_succeeded,
        "folds_deferred": kinds["compaction_deferred"],
        "folds_failed": kinds["compaction_failed"],
        "k0_rollovers": counts.k0_rollovers,
        "max_raw_tail_bytes": acc.max_raw_tail_bytes,
        "max_summary_trunk_bytes": acc.max_summary_trunk_bytes,
        "context_forks": kinds["context_fork"],
        "context_fork_skipped": kinds["context_fork_skipped"],
        "children_admitted": kinds["child_admitted"],
        "children_integrated": kinds["child_integrated"],
        "children_failed": kinds["child_failed"],
        "children_rejected": kinds["child_rejected"],
        "tool_calls": kinds["tool_event"],
        "tool_failures": counts.tool_failures,
        "invalid_actions": counts.invalid_actions,
        "fallbacks": acc.fallbacks,
        "read_repeats": acc.read_repeats,
        "heartbeats": kinds["heartbeat"],
        "providers": sorted(acc.providers),
        "models": sorted(acc.models),
        "turn_rows": acc.turn_rows,
    }


def _fmt_pct(value: float | None) -> str:
    parsed = _finite_float(value)
    return "n/a" if parsed is None else f"{parsed * 100:.1f}%"


def _fmt_float(value: float | None, digits: int = 1) -> str:
    parsed = _finite_float(value)
    return "n/a" if parsed is None else f"{parsed:.{digits}f}"


def _format_turn_table(turn_rows: Sequence[Mapping[str, Any]]) -> list[str]:
    lines = [
        "",
        "Turns:",
        (
            f"  {'#':>3} {'TURN':>4} {'KIND':<7} {'PROVIDER':<12} {'MODEL':<24} "
            f"{'LAT(s)':>6} {'IN':>8} {'CACHED':>8} {'OUT':>7} {'HIT%':>6} "
            f"{'TAIL_B':>7} {'TRUNK_B':>7}"
        ),
    ]
    for row in turn_rows:
        turn_str = "-" if row.get("turn") is None else str(row["turn"])
        lat_str = "-" if row.get("latency_s") is None else f"{row['latency_s']:.2f}"
        tail_str = "-" if row.get("raw_tail_bytes") is None else str(row["raw_tail_bytes"])
        trunk_str = (
            "-" if row.get("summary_trunk_bytes") is None else str(row["summary_trunk_bytes"])
        )
        fb = f" [fb:{row['fell_back_from']}]" if row.get("fell_back_from") else ""
        lines.append(
            f"  {row['index']:>3} {turn_str:>4} {str(row.get('call_kind', '-')):<7} "
            f"{str(row.get('provider') or '-'):<12} {str(row.get('model') or '-')[:24]:<24} "
            f"{lat_str:>6} {row['input_tokens']:>8} {row['cached_tokens']:>8} "
            f"{row['output_tokens']:>7} {_fmt_pct(row.get('cache_hit_rate')):>6} "
            f"{tail_str:>7} {trunk_str:>7}{fb}"
        )
    return lines


def format_session_report(metrics: Mapping[str, Any], *, show_turns: bool = False) -> str:
    """Format a human-readable session inspection report."""
    cost_str = "n/a" if metrics.get("cost_usd") is None else f"${metrics['cost_usd']:.4f}"
    providers = ", ".join(metrics.get("providers") or ()) or "-"
    models = ", ".join(metrics.get("models") or ()) or "-"
    lines = [
        (
            f"Session: {metrics['session_dir']} "
            f"(dbs={metrics['db_count']}, events={metrics['event_count']})"
        ),
        (
            f"Outcome:    status={metrics['status']} "
            f"tasks={metrics['tasks_succeeded']}/{metrics['tasks_started']} ok "
            f"(failed={metrics['tasks_failed']}, suspended={metrics['tasks_suspended']}) "
            f"merges={metrics['merges_committed']}/{metrics['merges_started']}"
        ),
        (
            f"Efficiency: wall={_fmt_float(metrics.get('wall_s'), 2)}s "
            f"turns={metrics['turns']} calls={metrics['calls_total']} "
            f"(agent={metrics['agent_calls']}, summary={metrics['summary_calls']}) "
            f"D={_fmt_float(metrics.get('effective_tokens_d'), 1)} "
            f"tok/s={_fmt_float(metrics.get('output_tokens_per_s'), 1)} cost={cost_str}"
        ),
        (
            f"Tokens:     in={metrics['input_tokens']} cached={metrics['cached_tokens']} "
            f"uncached={metrics['uncached_input_tokens']} out={metrics['output_tokens']} "
            f"cache_hit={_fmt_pct(metrics.get('cache_hit_rate'))} "
            f"reported_hit={_fmt_pct(metrics.get('reported_hit_rate'))}"
        ),
        f"Providers:  {providers} | models={models}",
        (
            f"CAST:       folds={metrics['folds_succeeded']} k0={metrics['k0_rollovers']} "
            f"deferred={metrics['folds_deferred']} failed={metrics['folds_failed']} "
            f"max_tail={metrics['max_raw_tail_bytes']}B "
            f"max_trunk={metrics['max_summary_trunk_bytes']}B "
            f"forks={metrics['context_forks']} fork_skipped={metrics['context_fork_skipped']}"
        ),
        (
            f"Delegation: admitted={metrics['children_admitted']} "
            f"integrated={metrics['children_integrated']} "
            f"failed={metrics['children_failed']} rejected={metrics['children_rejected']}"
        ),
        (
            f"Friction:   tools={metrics['tool_calls']} tool_failures={metrics['tool_failures']} "
            f"invalid_actions={metrics['invalid_actions']} fallbacks={metrics['fallbacks']} "
            f"read_repeats={metrics['read_repeats']} heartbeats={metrics['heartbeats']}"
        ),
    ]
    if show_turns:
        lines.extend(_format_turn_table(metrics.get("turn_rows") or ()))
    return "\n".join(lines)


def _git_status(cwd: Path | None = None) -> tuple[str | None, bool | None]:
    target = str(cwd or Path.cwd())
    try:
        sha = subprocess.check_output(
            ["git", "-C", target, "rev-parse", "--short", "HEAD"],
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
        dirty_out = subprocess.check_output(
            ["git", "-C", target, "status", "--porcelain"],
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
    except (OSError, subprocess.SubprocessError):
        return None, None
    return sha or None, bool(dirty_out)


def _median_or_none(values: Sequence[float | int | None]) -> float | None:
    clean = [parsed for v in values if (parsed := _finite_float(v)) is not None]
    return median(clean) if clean else None


def _select_eval_cases(
    cases: list[dict[str, Any]],
    case_ids: Sequence[str],
    categories: Sequence[str],
) -> list[dict[str, Any]]:
    selected = cases
    if case_ids:
        wanted = set(case_ids)
        found_ids = {c["id"] for c in cases}
        missing = sorted(wanted - found_ids)
        if missing:
            raise ValueError(f"unknown eval case(s): {', '.join(missing)}")
        selected = [c for c in selected if c["id"] in wanted]
    if categories:
        wanted_cats = set(categories)
        selected = [c for c in selected if c.get("category") in wanted_cats]
    if not selected:
        raise ValueError("no eval cases matched selection")
    return selected


def _summarize_trials(trials: list[dict[str, Any]]) -> dict[str, Any]:
    total = len(trials)
    passed = sum(1 for t in trials if t["passed"])
    return {
        "passed": passed,
        "total": total,
        "pass_rate": passed / total if total else 0.0,
        "median_wall_s": _median_or_none([t["wall_s"] for t in trials]),
        "median_effective_tokens_d": _median_or_none([t["effective_tokens_d"] for t in trials]),
    }


def _aggregate_case_trials(case: dict[str, Any], trials: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "case_id": case["id"],
        "category": case.get("category"),
        "difficulty": case.get("difficulty"),
        "split": case["split"],
        **_summarize_trials(trials),
        "median_calls": _median_or_none([t["calls"] for t in trials]),
        "median_cache_hit_rate": _median_or_none([t["cache_hit_rate"] for t in trials]),
        "total_folds_succeeded": sum(t["folds_succeeded"] for t in trials),
        "total_invalid_actions": sum(t["invalid_actions"] for t in trials),
        "trials": trials,
    }


def _format_eval_summary(summary: Mapping[str, Any]) -> str:
    overall = summary["overall"]
    lines = [
        f"Eval tag={summary['tag']} suite={summary['suite']} repeats={summary['repeats']} "
        f"git={summary.get('git_sha') or '-'}"
        f"{'*' if summary.get('git_dirty') else ''}",
        (
            f"{'CASE':<24} {'CAT':<13} {'PASS':>6} {'WALL(s)':>8} {'CALLS':>6} "
            f"{'D':>10} {'CACHE%':>7} {'FOLDS':>5} {'INV':>4}"
        ),
    ]
    cases_map = summary["cases"]
    entries = cases_map.values() if isinstance(cases_map, Mapping) else cases_map
    for c in entries:
        lines.append(
            f"{c['case_id']:<24} {str(c.get('category') or '-'):<13} "
            f"{c['passed']:>2}/{c['total']:<3} "
            f"{_fmt_float(c.get('median_wall_s'), 1):>8} "
            f"{_fmt_float(c.get('median_calls'), 1):>6} "
            f"{_fmt_float(c.get('median_effective_tokens_d'), 1):>10} "
            f"{_fmt_pct(c.get('median_cache_hit_rate')):>7} "
            f"{c['total_folds_succeeded']:>5} {c['total_invalid_actions']:>4}"
        )
    lines.append(
        f"TOTAL: {overall['passed']}/{overall['total']} "
        f"({overall['pass_rate'] * 100:.1f}%) "
        f"median_wall={_fmt_float(overall.get('median_wall_s'), 1)}s "
        f"median_D={_fmt_float(overall.get('median_effective_tokens_d'), 1)}"
    )
    return "\n".join(lines)


def _build_eval_trial(repeat_idx: int, row: Mapping[str, Any]) -> dict[str, Any]:
    metrics = inspect_session(Path(row["session_dir"]))
    return {
        "repeat": repeat_idx,
        "passed": bool(row["passed"]),
        "score": float(row["score"]),
        "wall_s": metrics["wall_s"] if metrics["wall_s"] is not None else float(row["elapsed_s"]),
        "calls": metrics["calls_total"]
        if metrics["calls_total"] is not None
        else int(row["calls"]),
        "effective_tokens_d": metrics["effective_tokens_d"],
        "cache_hit_rate": metrics["cache_hit_rate"],
        "folds_succeeded": metrics["folds_succeeded"],
        "invalid_actions": metrics["invalid_actions"],
        "session_dir": row["session_dir"],
        "metrics": metrics,
    }


def _execute_eval_jobs(
    selected: Sequence[dict[str, Any]],
    *,
    repeats: int,
    concurrency: int,
    policy: dict[str, str],
    run_dir: Path,
    budget: ExperimentBudget,
    provider: str | None,
    model: str | None,
    reasoning_effort: str | None,
    max_turns: int,
    max_wall_s: float,
    max_workers: int,
) -> tuple[dict[str, dict[str, Any]], bool]:
    trial_grid: dict[tuple[int, int], dict[str, Any]] = {}
    budget_exhausted = False

    def run_one(case: dict[str, Any], repeat_idx: int) -> dict[str, Any]:
        row = run_case(
            case,
            policy,
            output=run_dir,
            budget=budget,
            provider=provider,
            model=model,
            reasoning_effort=reasoning_effort,
            max_turns=max_turns,
            max_wall_s=max_wall_s,
            max_workers=max_workers,
        )
        return _build_eval_trial(repeat_idx, row)

    jobs = [
        (case_idx, case, repeat_idx)
        for case_idx, case in enumerate(selected)
        for repeat_idx in range(1, repeats + 1)
    ]
    if concurrency <= 1:
        for case_idx, case, repeat_idx in jobs:
            try:
                trial_grid[(case_idx, repeat_idx)] = run_one(case, repeat_idx)
            except ExperimentBudgetExceeded:
                budget_exhausted = True
                break
    else:
        with ThreadPoolExecutor(max_workers=concurrency) as pool:
            futures = [
                (case_idx, repeat_idx, pool.submit(run_one, case, repeat_idx))
                for case_idx, case, repeat_idx in jobs
            ]
            for idx, (case_idx, repeat_idx, future) in enumerate(futures):
                try:
                    trial_grid[(case_idx, repeat_idx)] = future.result()
                except ExperimentBudgetExceeded:
                    budget_exhausted = True
                    for _, _, remaining in futures[idx + 1 :]:
                        remaining.cancel()
                    break

    case_summaries: dict[str, dict[str, Any]] = {}
    for case_idx, case in enumerate(selected):
        trials = [
            trial_grid[(case_idx, repeat_idx)]
            for repeat_idx in range(1, repeats + 1)
            if (case_idx, repeat_idx) in trial_grid
        ]
        if trials:
            case_summaries[case["id"]] = _aggregate_case_trials(case, trials)
    return case_summaries, budget_exhausted


def resolve_eval_budget(
    *,
    num_cases: int,
    repeats: int,
    max_calls: int | None = None,
    max_tokens: int | None = None,
    budget_usd: float | None = None,
) -> ExperimentBudget:
    """Resolve explicit or trial-scaled experiment budget limits for an eval run."""
    total_trials = max(1, num_cases * repeats)
    return ExperimentBudget(
        max_calls=(
            int(max_calls)
            if max_calls is not None
            else max(DEFAULT_EVAL_MIN_CALLS, total_trials * DEFAULT_EVAL_CALLS_PER_TRIAL)
        ),
        max_tokens=(
            int(max_tokens)
            if max_tokens is not None
            else max(DEFAULT_EVAL_MIN_TOKENS, total_trials * DEFAULT_EVAL_TOKENS_PER_TRIAL)
        ),
        max_usd=(
            float(budget_usd)
            if budget_usd is not None
            else max(DEFAULT_EVAL_MIN_USD, total_trials * DEFAULT_EVAL_USD_PER_TRIAL)
        ),
    )


def _positive_option(args: Any, name: str, flag: str, default: int = 1) -> int:
    raw = getattr(args, name, default)
    if raw is None:
        return default
    if isinstance(raw, bool):
        raise ValueError(f"{flag} must be positive")
    try:
        value = int(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{flag} must be positive") from exc
    if value < 1:
        raise ValueError(f"{flag} must be positive")
    return value


def run_eval(args: Any) -> int:
    """Run selected benchmark cases through Cambium and write summary.json."""
    suite_path = Path(getattr(args, "suite", None) or DEFAULT_EVAL_SUITE)
    cases = load_cases(suite_path)
    selected = _select_eval_cases(
        cases,
        getattr(args, "case", ()) or (),
        getattr(args, "category", ()) or (),
    )
    repeats = _positive_option(args, "repeats", "--repeats")
    concurrency = _positive_option(args, "concurrency", "--concurrency")
    provider = getattr(args, "provider", None)
    model = getattr(args, "model", None)
    reasoning_effort = getattr(args, "reasoning_effort", None)
    output_root = Path(getattr(args, "output", None) or Path(".cambium/evals"))
    tag = getattr(args, "tag", None) or time.strftime("eval-%Y%m%d-%H%M%S")
    run_dir = output_root / tag
    budget = resolve_eval_budget(
        num_cases=len(selected),
        repeats=repeats,
        max_calls=getattr(args, "max_calls", None),
        max_tokens=getattr(args, "max_tokens", None),
        budget_usd=getattr(args, "budget_usd", None),
    )

    metadata = {
        "tag": tag,
        "suite": str(suite_path),
        "provider": provider,
        "model": model,
        "reasoning_effort": reasoning_effort,
        "repeats": repeats,
        "concurrency": concurrency,
    }
    if getattr(args, "dry_run", False):
        payload = {
            **metadata,
            "output_dir": str(run_dir),
            "budget": {
                "max_calls": budget.max_calls,
                "max_tokens": budget.max_tokens,
                "budget_usd": budget.max_usd,
            },
            "cases": [
                {
                    "id": c["id"],
                    "category": c.get("category"),
                    "difficulty": c.get("difficulty"),
                    "split": c["split"],
                }
                for c in selected
            ],
        }
        print(json.dumps(json_finite(payload), indent=2, allow_nan=False))
        return 0

    run_dir.mkdir(parents=True, exist_ok=True)
    git_sha, git_dirty = _git_status()
    policy = load_policy()
    max_turns = int(getattr(args, "max_turns", 20))
    raw_max_wall_s = getattr(args, "max_wall_s", 300.0)
    max_wall_s = _finite_float(raw_max_wall_s)
    if max_wall_s is None or max_wall_s <= 0:
        raise ValueError("--max-wall-s must be finite and positive")
    max_workers = int(getattr(args, "max_workers", 3))

    case_summaries, budget_exhausted = _execute_eval_jobs(
        selected,
        repeats=repeats,
        concurrency=concurrency,
        policy=policy,
        run_dir=run_dir,
        budget=budget,
        provider=provider,
        model=model,
        reasoning_effort=reasoning_effort,
        max_turns=max_turns,
        max_wall_s=max_wall_s,
        max_workers=max_workers,
    )

    all_trials = [t for c in case_summaries.values() for t in c["trials"]]
    summary = {
        **metadata,
        "git_sha": git_sha,
        "git_dirty": git_dirty,
        "budget_exhausted": budget_exhausted,
        "overall": _summarize_trials(all_trials),
        "cases": case_summaries,
    }
    write_json_report(run_dir / "summary.json", summary)
    print(_format_eval_summary(summary))
    print(f"Report written: {run_dir / 'summary.json'}")
    return 1 if budget_exhausted else 0


def _load_target(path: Path) -> tuple[str, dict[str, Any]]:
    resolved = Path(path).expanduser().resolve()
    json_target = (
        resolved
        if resolved.is_file() and resolved.suffix == ".json"
        else (resolved / "summary.json" if resolved.is_dir() else None)
    )
    if json_target is not None and json_target.is_file():
        data = json.loads(json_target.read_text(encoding="utf-8"))
        if not isinstance(data, dict) or "cases" not in data:
            raise ValueError(f"invalid eval summary JSON: {json_target}")
        return "eval", data
    metrics = inspect_session(resolved)
    if metrics["db_count"] == 0:
        raise ValueError(f"no eval summary.json or events.db found at {path}")
    return "session", metrics


def _compare_sessions(base: dict[str, Any], cand: dict[str, Any]) -> dict[str, Any]:
    keys = (
        "wall_s",
        "calls_total",
        "input_tokens",
        "cached_tokens",
        "output_tokens",
        "effective_tokens_d",
        "effective_tokens_d10",
        "cache_hit_rate",
        "folds_succeeded",
        "k0_rollovers",
        "invalid_actions",
        "tool_failures",
        "read_repeats",
        "fallbacks",
    )
    deltas: dict[str, Any] = {}
    for key in keys:
        bv_raw, cv_raw = base.get(key), cand.get(key)
        bv, cv = _finite_float(bv_raw), _finite_float(cv_raw)
        if bv is None or cv is None:
            deltas[key] = None
        elif (
            isinstance(bv_raw, int)
            and isinstance(cv_raw, int)
            and not isinstance(bv_raw, bool)
            and not isinstance(cv_raw, bool)
        ):
            deltas[key] = cv_raw - bv_raw
        else:
            diff = cv - bv
            deltas[key] = diff if math.isfinite(diff) else None
    deltas["delta_d_pct"] = _rel_pct(base.get("effective_tokens_d"), cand.get("effective_tokens_d"))

    base_rank = _STATUS_RANK.get(str(base.get("status")), 0)
    cand_rank = _STATUS_RANK.get(str(cand.get("status")), 0)
    if cand_rank < base_rank:
        verdict = "WORSE (quality regression)"
    elif cand_rank > base_rank:
        verdict = "BETTER (quality gain)"
    else:
        verdict = "INCONCLUSIVE (single-run noise)"

    return {
        "mode": "session",
        "baseline": base,
        "candidate": cand,
        "deltas": deltas,
        "warning": SINGLE_RUN_WARNING,
        "verdict": verdict,
    }


def _extract_case_map(summary: Mapping[str, Any]) -> dict[str, Mapping[str, Any]]:
    raw = summary.get("cases")
    if isinstance(raw, Mapping):
        return {str(k): v for k, v in raw.items() if isinstance(v, Mapping)}
    if isinstance(raw, list):
        out: dict[str, Mapping[str, Any]] = {}
        for item in raw:
            if isinstance(item, Mapping):
                cid = item.get("case_id") or item.get("id")
                if isinstance(cid, str) and cid:
                    out[cid] = item
        return out
    return {}


def _rel_pct(base_val: float | int | None, cand_val: float | int | None) -> float | None:
    bv = _finite_float(base_val)
    cv = _finite_float(cand_val)
    if bv is None or cv is None or bv <= 0:
        return None
    delta = (cv - bv) / bv * 100.0
    return delta if math.isfinite(delta) else None


def _case_metric_samples(case: Mapping[str, Any], key: str) -> tuple[float, ...]:
    """Return sorted finite per-trial samples (or the scalar case median), invariant to order."""
    trials = case.get("trials")
    if isinstance(trials, list) and trials:
        samples = [
            parsed
            for trial in trials
            if isinstance(trial, Mapping) and (parsed := _finite_float(trial.get(key))) is not None
        ]
        if samples:
            return tuple(sorted(samples))
    scalar = _finite_float(case.get("median_" + key))
    return (scalar,) if scalar is not None else ()


def _resample_median(rng: random.Random, values: tuple[float, ...]) -> float:
    n = len(values)
    if n == 1:
        return values[0]
    return median(values[rng.randrange(n)] for _ in range(n))


def _bootstrap_case_median_ci(
    case_d_samples: Sequence[tuple[tuple[float, ...], tuple[float, ...]]],
) -> tuple[float | None, float | None]:
    """Hierarchical case-level bootstrap CI, strictly invariant to trial permutation."""
    n_cases = len(case_d_samples)
    if n_cases == 0 or (
        n_cases < 3 and min(min(len(b_vals), len(c_vals)) for b_vals, c_vals in case_d_samples) < 3
    ):
        return None, None
    rng = random.Random(_BOOTSTRAP_SEED)
    medians: list[float] = []
    for _ in range(_BOOTSTRAP_RESAMPLES):
        chosen = (
            [case_d_samples[rng.randrange(n_cases)] for _ in range(n_cases)]
            if n_cases >= 3
            else case_d_samples
        )
        deltas = [
            delta
            for b_vals, c_vals in chosen
            if (delta := _rel_pct(_resample_median(rng, b_vals), _resample_median(rng, c_vals)))
            is not None
        ]
        if len(deltas) == len(chosen):
            medians.append(median(deltas))
    if len(medians) < _BOOTSTRAP_RESAMPLES // 2:
        return None, None
    return percentile(medians, 0.025), percentile(medians, 0.975)


def _eval_verdict(
    base_pass_rate: float,
    cand_pass_rate: float,
    paired_observations: int,
    median_delta_d_pct: float | None,
    ci_lower: float | None,
    ci_upper: float | None,
    *,
    min_case_repeats: int | None = None,
) -> str:
    if not math.isclose(cand_pass_rate, base_pass_rate, rel_tol=0.0, abs_tol=1e-12):
        return (
            "WORSE (quality regression)"
            if cand_pass_rate < base_pass_rate
            else "BETTER (quality gain)"
        )
    effective_repeats = paired_observations if min_case_repeats is None else min_case_repeats
    if paired_observations < 3 or effective_repeats < 3:
        return LOW_N_VERDICT
    if median_delta_d_pct is not None and ci_upper is not None:
        if median_delta_d_pct <= -10.0 and ci_upper < 0:
            return "BETTER (efficiency)"
    if median_delta_d_pct is not None and ci_lower is not None:
        if median_delta_d_pct >= 10.0 and ci_lower > 0:
            return "WORSE (efficiency regression)"
    return "INCONCLUSIVE (within noise)"


def _build_case_comparison_row(
    cid: str,
    bc: Mapping[str, Any],
    cc: Mapping[str, Any],
    b_d: tuple[float, ...],
    c_d: tuple[float, ...],
    b_wall: tuple[float, ...],
    c_wall: tuple[float, ...],
    b_cache: tuple[float, ...],
    c_cache: tuple[float, ...],
) -> dict[str, Any]:
    base_wall = median(b_wall) if b_wall else None
    cand_wall = median(c_wall) if c_wall else None
    base_d_val = median(b_d) if b_d else None
    cand_d_val = median(c_d) if c_d else None
    base_cache_val = median(b_cache) if b_cache else None
    cand_cache_val = median(c_cache) if c_cache else None
    delta_cache_pp = (
        (cand_cache_val - base_cache_val) * 100.0
        if base_cache_val is not None and cand_cache_val is not None
        else None
    )
    return {
        "case_id": cid,
        "base_passed": int(bc.get("passed", 0)),
        "base_total": int(bc.get("total", 0)),
        "cand_passed": int(cc.get("passed", 0)),
        "cand_total": int(cc.get("total", 0)),
        "base_wall_s": base_wall,
        "cand_wall_s": cand_wall,
        "delta_wall_s_pct": _rel_pct(base_wall, cand_wall),
        "base_calls": _finite_float(bc.get("median_calls")),
        "cand_calls": _finite_float(cc.get("median_calls")),
        "base_d": base_d_val,
        "cand_d": cand_d_val,
        "delta_d_pct": _rel_pct(base_d_val, cand_d_val),
        "base_cache_hit_rate": base_cache_val,
        "cand_cache_hit_rate": cand_cache_val,
        "delta_cache_hit_rate_pp": (
            delta_cache_pp if delta_cache_pp is not None and math.isfinite(delta_cache_pp) else None
        ),
        "base_folds_succeeded": int(bc.get("total_folds_succeeded", 0)),
        "cand_folds_succeeded": int(cc.get("total_folds_succeeded", 0)),
        "base_invalid_actions": int(bc.get("total_invalid_actions", 0)),
        "cand_invalid_actions": int(cc.get("total_invalid_actions", 0)),
    }


def _compare_evals(
    base_summary: Mapping[str, Any], cand_summary: Mapping[str, Any]
) -> dict[str, Any]:
    base_cases = _extract_case_map(base_summary)
    cand_cases = _extract_case_map(cand_summary)
    shared_ids = [cid for cid in base_cases if cid in cand_cases]
    base_only_cases = sorted(cid for cid in base_cases if cid not in cand_cases)
    cand_only_cases = sorted(cid for cid in cand_cases if cid not in base_cases)
    if not shared_ids:
        raise ValueError("baseline and candidate have no shared case_ids")

    case_rows: list[dict[str, Any]] = []
    case_d_samples: list[tuple[tuple[float, ...], tuple[float, ...]]] = []
    case_d_deltas: list[float] = []
    case_wall_deltas: list[float] = []
    case_cache_deltas: list[float] = []
    base_case_rates: list[float] = []
    cand_case_rates: list[float] = []
    base_passed_sum = base_total_sum = cand_passed_sum = cand_total_sum = 0

    for cid in shared_ids:
        bc, cc = base_cases[cid], cand_cases[cid]
        b_d, c_d = (
            _case_metric_samples(bc, "effective_tokens_d"),
            _case_metric_samples(cc, "effective_tokens_d"),
        )
        b_wall, c_wall = (
            _case_metric_samples(bc, "wall_s"),
            _case_metric_samples(cc, "wall_s"),
        )
        b_cache, c_cache = (
            _case_metric_samples(bc, "cache_hit_rate"),
            _case_metric_samples(cc, "cache_hit_rate"),
        )
        row = _build_case_comparison_row(cid, bc, cc, b_d, c_d, b_wall, c_wall, b_cache, c_cache)
        case_rows.append(row)
        bp, bt, cp, ct = (
            row["base_passed"],
            row["base_total"],
            row["cand_passed"],
            row["cand_total"],
        )
        base_passed_sum += bp
        base_total_sum += bt
        cand_passed_sum += cp
        cand_total_sum += ct
        if bt > 0 and ct > 0:
            base_case_rates.append(bp / bt)
            cand_case_rates.append(cp / ct)
        if row["delta_d_pct"] is not None:
            case_d_samples.append((b_d, c_d))
            case_d_deltas.append(row["delta_d_pct"])
        if row["delta_wall_s_pct"] is not None:
            case_wall_deltas.append(row["delta_wall_s_pct"])
        if row["delta_cache_hit_rate_pp"] is not None:
            case_cache_deltas.append(row["delta_cache_hit_rate_pp"])

    # Equal-case-weight macro-average prevents Simpson's paradox under unbalanced repeats.
    base_pass_rate = sum(base_case_rates) / len(base_case_rates) if base_case_rates else 0.0
    cand_pass_rate = sum(cand_case_rates) / len(cand_case_rates) if cand_case_rates else 0.0
    paired_obs = sum(min(len(b_vals), len(c_vals)) for b_vals, c_vals in case_d_samples)
    min_case_repeats = (
        min(min(len(b_vals), len(c_vals)) for b_vals, c_vals in case_d_samples)
        if case_d_samples
        else 0
    )
    med_d_pct = median(case_d_deltas) if case_d_deltas else None
    med_wall_pct = median(case_wall_deltas) if case_wall_deltas else None
    delta_cache_pp = median(case_cache_deltas) if case_cache_deltas else None
    sufficient_repeats = paired_obs >= 3 and min_case_repeats >= 3
    ci_lower, ci_upper = (
        _bootstrap_case_median_ci(case_d_samples) if sufficient_repeats else (None, None)
    )
    verdict = _eval_verdict(
        base_pass_rate,
        cand_pass_rate,
        paired_obs,
        med_d_pct,
        ci_lower,
        ci_upper,
        min_case_repeats=min_case_repeats,
    )
    return {
        "mode": "eval",
        "baseline_tag": base_summary.get("tag"),
        "candidate_tag": cand_summary.get("tag"),
        "shared_cases": len(shared_ids),
        "base_only_cases": base_only_cases,
        "cand_only_cases": cand_only_cases,
        "paired_observations": paired_obs,
        "min_case_repeats": min_case_repeats,
        "base_passed": base_passed_sum,
        "base_total": base_total_sum,
        "cand_passed": cand_passed_sum,
        "cand_total": cand_total_sum,
        "base_pass_rate": base_pass_rate,
        "cand_pass_rate": cand_pass_rate,
        "median_delta_d_pct": med_d_pct,
        "median_delta_wall_s_pct": med_wall_pct,
        "delta_cache_hit_rate_pp": delta_cache_pp,
        "ci_lower": ci_lower,
        "ci_upper": ci_upper,
        "cases": case_rows,
        "verdict": verdict,
    }


def compare_runs(baseline_path: Path | str, candidate_path: Path | str) -> dict[str, Any]:
    """Compare two eval summaries or two raw session directories."""
    base_kind, base_data = _load_target(Path(baseline_path))
    cand_kind, cand_data = _load_target(Path(candidate_path))
    if base_kind != cand_kind:
        raise ValueError("cannot compare an eval summary with a raw session directory")
    if base_kind == "session":
        return _compare_sessions(base_data, cand_data)
    return _compare_evals(base_data, cand_data)


def _fmt_signed_pct(value: float | None) -> str:
    parsed = _finite_float(value)
    return "n/a" if parsed is None else f"{parsed:+.1f}%"


def format_comparison(report: Mapping[str, Any]) -> str:
    """Format a comparison report (eval-vs-eval or session-vs-session)."""
    if report.get("mode") == "session":
        base, cand, deltas = report["baseline"], report["candidate"], report["deltas"]
        lines = [
            f"Session Comparison ({report['warning']})",
            f"  Baseline:  {base['session_dir']} (status={base['status']})",
            f"  Candidate: {cand['session_dir']} (status={cand['status']})",
            f"  {'METRIC':<20} {'BASELINE':>12} {'CANDIDATE':>12} {'DELTA':>12}",
        ]
        cache_delta = (
            "n/a"
            if deltas["cache_hit_rate"] is None
            else f"{deltas['cache_hit_rate'] * 100:+.1f}pp"
        )

        def _int_row(key: str) -> tuple[str, str, str, str]:
            return (key, str(base[key]), str(cand[key]), f"{deltas[key]:+d}")

        rows = (
            (
                "wall_s",
                _fmt_float(base["wall_s"], 2),
                _fmt_float(cand["wall_s"], 2),
                _fmt_float(deltas["wall_s"], 2),
            ),
            _int_row("calls_total"),
            (
                "effective_tokens_d",
                _fmt_float(base["effective_tokens_d"], 1),
                _fmt_float(cand["effective_tokens_d"], 1),
                _fmt_signed_pct(deltas.get("delta_d_pct")),
            ),
            (
                "cache_hit_rate",
                _fmt_pct(base.get("cache_hit_rate")),
                _fmt_pct(cand.get("cache_hit_rate")),
                cache_delta,
            ),
            *(
                _int_row(k)
                for k in (
                    "folds_succeeded",
                    "k0_rollovers",
                    "invalid_actions",
                    "tool_failures",
                    "read_repeats",
                )
            ),
        )
        for label, bv, cv, dv in rows:
            lines.append(f"  {label:<20} {bv:>12} {cv:>12} {dv:>12}")
        lines.append(f"Verdict: {report['verdict']}")
        return "\n".join(lines)

    lines = [
        (
            f"Eval Comparison: {report.get('baseline_tag') or 'baseline'} -> "
            f"{report.get('candidate_tag') or 'candidate'} "
            f"(shared_cases={report['shared_cases']}, paired_obs={report['paired_observations']})"
        ),
        (
            f"{'CASE':<24} {'PASS(B->C)':>11} {'WALL(B->C)':>14} "
            f"{'D(B->C)':>18} {'ΔD%':>8} {'ΔCACHE':>8}"
        ),
    ]
    for row in report["cases"]:
        pass_col = (
            f"{row['base_passed']}/{row['base_total']}->{row['cand_passed']}/{row['cand_total']}"
        )
        wall_col = (
            f"{_fmt_float(row.get('base_wall_s'), 1)}->{_fmt_float(row.get('cand_wall_s'), 1)}"
        )
        d_col = f"{_fmt_float(row.get('base_d'), 0)}->{_fmt_float(row.get('cand_d'), 0)}"
        pp = row.get("delta_cache_hit_rate_pp")
        pp_col = "n/a" if pp is None else f"{pp:+.1f}pp"
        lines.append(
            f"{row['case_id']:<24} {pass_col:>11} {wall_col:>14} "
            f"{d_col:>18} {_fmt_signed_pct(row.get('delta_d_pct')):>8} {pp_col:>8}"
        )
    if report.get("ci_lower") is not None and report.get("ci_upper") is not None:
        ci_str = f"[{report['ci_lower']:+.1f}%, {report['ci_upper']:+.1f}%]"
    elif (
        report.get("paired_observations", 0) >= 3
        and report.get("min_case_repeats") is not None
        and report["min_case_repeats"] < 3
    ):
        ci_str = "n/a (need >=3 repeats/case)"
    else:
        ci_str = "n/a (need >=3 paired obs)"
    pp_agg = report.get("delta_cache_hit_rate_pp")
    pp_agg_str = "n/a" if pp_agg is None else f"{pp_agg:+.1f}pp"
    base_micro = (
        report["base_passed"] / report["base_total"] * 100.0 if report["base_total"] else 0.0
    )
    cand_micro = (
        report["cand_passed"] / report["cand_total"] * 100.0 if report["cand_total"] else 0.0
    )
    unmatched: list[str] = []
    if base_only := report.get("base_only_cases"):
        unmatched.append(f"base_only={len(base_only)}")
    if cand_only := report.get("cand_only_cases"):
        unmatched.append(f"cand_only={len(cand_only)}")
    unmatched_suffix = f" ({', '.join(unmatched)})" if unmatched else ""
    lines.extend(
        [
            (
                f"Pass rate (macro/micro): {report['base_passed']}/{report['base_total']} "
                f"(macro={report['base_pass_rate'] * 100:.1f}%, micro={base_micro:.1f}%) -> "
                f"{report['cand_passed']}/{report['cand_total']} "
                f"(macro={report['cand_pass_rate'] * 100:.1f}%, micro={cand_micro:.1f}%)"
                f"{unmatched_suffix}"
            ),
            (
                f"Median paired ΔD%: {_fmt_signed_pct(report.get('median_delta_d_pct'))} "
                f"(95% bootstrap CI: {ci_str}) | "
                f"Median Δwall_s%: {_fmt_signed_pct(report.get('median_delta_wall_s_pct'))} | "
                f"Δcache: {pp_agg_str}"
            ),
            f"Verdict: {report['verdict']}",
        ]
    )
    return "\n".join(lines)


__all__ = [
    "DEFAULT_EVAL_SUITE",
    "LOW_N_VERDICT",
    "SINGLE_RUN_WARNING",
    "compare_runs",
    "format_comparison",
    "format_session_report",
    "inspect_session",
    "resolve_eval_budget",
    "run_eval",
]
