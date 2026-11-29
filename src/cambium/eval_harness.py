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
    ExperimentBudget,
    ExperimentBudgetExceeded,
    json_finite,
    load_cases,
    run_case,
    write_json_report,
)
from .branch_history import session_event_stores
from .prompts import load_policy
from .stats import percentile, row_input, row_output
from .stats import row_cached as stats_row_cached
from .store import read_events_file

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


def _finite_non_neg_float(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    parsed = float(value)
    return parsed if math.isfinite(parsed) and parsed >= 0 else None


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
    task_assigned: int = 0
    task_started: int = 0
    run_task: int = 0
    tasks_succeeded: int = 0
    tasks_failed: int = 0
    tasks_suspended: int = 0
    merges_started: int = 0
    merges_committed: int = 0
    last_session_status: str | None = None
    mono_count: int = 0
    min_mono_ms: float | None = None
    max_mono_ms: float | None = None
    max_turn: int = 0
    calls_total: int = 0
    agent_calls: int = 0
    summary_calls: int = 0
    input_tokens: int = 0
    cached_tokens: int = 0
    output_tokens: int = 0
    cache_evidence_events: int = 0
    cache_hit_events: int = 0
    total_latency_s: float = 0.0
    total_cost_usd: float = 0.0
    has_positive_cost: bool = False
    folds_succeeded: int = 0
    folds_deferred: int = 0
    folds_failed: int = 0
    k0_rollovers: int = 0
    max_raw_tail_bytes: int = 0
    max_summary_trunk_bytes: int = 0
    context_forks: int = 0
    context_fork_skipped: int = 0
    children_admitted: int = 0
    children_integrated: int = 0
    children_failed: int = 0
    children_rejected: int = 0
    tool_calls: int = 0
    tool_failures: int = 0
    invalid_actions: int = 0
    fallbacks: int = 0
    read_repeats: int = 0
    heartbeats: int = 0
    seen_reads: set[tuple[str, str]] = field(default_factory=set)
    providers: set[str] = field(default_factory=set)
    models: set[str] = field(default_factory=set)
    turn_rows: list[dict[str, Any]] = field(default_factory=list)


def _record_timestamp_and_turn(
    acc: _SessionAccumulator, event: Mapping[str, Any], payload: Mapping[str, Any]
) -> None:
    mono = _finite_non_neg_float(event.get("monotonic_ms"))
    if mono is not None:
        acc.mono_count += 1
        acc.min_mono_ms = mono if acc.min_mono_ms is None else min(acc.min_mono_ms, mono)
        acc.max_mono_ms = mono if acc.max_mono_ms is None else max(acc.max_mono_ms, mono)
    turn = _non_neg_int(payload.get("turn"))
    if turn is not None and turn > acc.max_turn:
        acc.max_turn = turn


def _record_usage(acc: _SessionAccumulator, payload: Mapping[str, Any]) -> None:
    acc.calls_total += 1
    call_kind = payload.get("call_kind")
    kind_label = call_kind if isinstance(call_kind, str) and call_kind else "agent"
    if kind_label == "summary":
        acc.summary_calls += 1
    else:
        acc.agent_calls += 1

    usage = payload.get("usage")
    usage_map = usage if isinstance(usage, Mapping) else {}
    row_in = row_input(usage_map)
    row_cached = stats_row_cached(usage_map)
    row_out = row_output(usage_map)
    acc.input_tokens += row_in
    acc.cached_tokens += row_cached
    acc.output_tokens += row_out

    cache_hit = payload.get("provider_cache_hit")
    if type(cache_hit) is bool:
        acc.cache_evidence_events += 1
        if cache_hit:
            acc.cache_hit_events += 1

    latency = _finite_non_neg_float(payload.get("latency_s"))
    if latency is not None:
        acc.total_latency_s += latency

    cost = _finite_non_neg_float(payload.get("estimated_cost_usd"))
    if cost is not None and cost > 0:
        acc.total_cost_usd += cost
        acc.has_positive_cost = True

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
    fell_back_str = (
        fell_back_from if isinstance(fell_back_from, str) and fell_back_from else None
    )
    if fell_back_str is not None:
        acc.fallbacks += 1

    acc.turn_rows.append(
        {
            "index": len(acc.turn_rows) + 1,
            "turn": _non_neg_int(payload.get("turn")),
            "call_kind": kind_label,
            "provider": provider_str,
            "model": model_str,
            "latency_s": latency,
            "input_tokens": row_in,
            "cached_tokens": row_cached,
            "output_tokens": row_out,
            "cache_hit_rate": (row_cached / row_in) if row_in > 0 else None,
            "raw_tail_bytes": raw_tail,
            "summary_trunk_bytes": trunk,
            "fell_back_from": fell_back_str,
        }
    )


def _record_tool(acc: _SessionAccumulator, payload: Mapping[str, Any]) -> None:
    acc.tool_calls += 1
    if payload.get("ok") is False:
        acc.tool_failures += 1
    tool = payload.get("tool")
    cmd = payload.get("cmd")
    if (
        isinstance(tool, str)
        and tool in _READ_REPEAT_TOOLS
        and isinstance(cmd, str)
        and cmd
    ):
        sig = (tool, cmd)
        if sig in acc.seen_reads:
            acc.read_repeats += 1
        else:
            acc.seen_reads.add(sig)


def _record_lifecycle(
    acc: _SessionAccumulator, kind: str, payload: Mapping[str, Any]
) -> None:
    if kind == "task_assigned":
        acc.task_assigned += 1
    elif kind == "task_started":
        acc.task_started += 1
    elif kind == "run_task":
        acc.run_task += 1
    elif kind == "task_succeeded":
        acc.tasks_succeeded += 1
    elif kind in {"task_failed", "worker_failed", "merge_failed"}:
        acc.tasks_failed += 1
    elif kind == "task_suspended":
        acc.tasks_suspended += 1
    elif kind == "result":
        status = payload.get("status")
        if status == "succeeded":
            acc.tasks_succeeded += 1
        elif status in {"failed", "cancelled"}:
            acc.tasks_failed += 1
        elif status == "suspended":
            acc.tasks_suspended += 1
    elif kind == "session_ended":
        session_status = payload.get("session_status")
        if isinstance(session_status, str) and session_status:
            acc.last_session_status = session_status
    elif kind == "merge_started":
        acc.merges_started += 1
    elif kind == "merge_committed":
        acc.merges_committed += 1


def _record_cast_and_delegation(
    acc: _SessionAccumulator, kind: str, payload: Mapping[str, Any]
) -> None:
    if kind == "context_epoch_advanced":
        reason = str(payload.get("reason") or "").casefold()
        if "k0" in reason or "rollover" in reason:
            acc.k0_rollovers += 1
        else:
            acc.folds_succeeded += 1
    elif kind == "compaction_deferred":
        acc.folds_deferred += 1
    elif kind == "compaction_failed":
        acc.folds_failed += 1
    elif kind == "context_fork":
        acc.context_forks += 1
    elif kind == "context_fork_skipped":
        acc.context_fork_skipped += 1
    elif kind == "child_admitted":
        acc.children_admitted += 1
    elif kind == "child_integrated":
        acc.children_integrated += 1
    elif kind == "child_failed":
        acc.children_failed += 1
    elif kind == "child_rejected":
        acc.children_rejected += 1
    elif kind == "heartbeat":
        acc.heartbeats += 1
    elif kind == "log":
        message = payload.get("message")
        if isinstance(message, str) and message.startswith("invalid_action:"):
            acc.invalid_actions += 1


def _resolve_session_status(acc: _SessionAccumulator) -> str:
    if acc.event_count == 0:
        return "empty"
    if acc.tasks_failed > 0 or acc.last_session_status in {"failed", "cancelled"}:
        return "failed"
    if acc.tasks_suspended > 0 and acc.last_session_status != "succeeded":
        return "suspended"
    if (
        acc.tasks_succeeded > 0
        or acc.last_session_status == "succeeded"
        or acc.merges_committed > 0
    ):
        return "succeeded"
    return "failed"


def inspect_session(session_dir: Path | str) -> dict[str, Any]:
    """Scan a session's durable event stores in one O(E) pass and return metrics."""
    resolved, stores = _discover_event_stores(Path(session_dir))
    acc = _SessionAccumulator()
    for store_path in stores:
        for event in read_events_file(store_path):
            acc.event_count += 1
            kind = str(event.get("kind") or "")
            raw_payload = event.get("payload")
            payload: Mapping[str, Any] = raw_payload if isinstance(raw_payload, Mapping) else {}
            _record_timestamp_and_turn(acc, event, payload)
            if kind == "usage_event":
                _record_usage(acc, payload)
            elif kind == "tool_event":
                _record_tool(acc, payload)
            else:
                _record_lifecycle(acc, kind, payload)
                _record_cast_and_delegation(acc, kind, payload)

    if acc.mono_count >= 2 and acc.min_mono_ms is not None and acc.max_mono_ms is not None:
        wall_s = max(0.0, (acc.max_mono_ms - acc.min_mono_ms) / 1000.0)
    else:
        wall_s = acc.total_latency_s
    effective_tokens_d10 = 10 * acc.input_tokens + 10 * acc.output_tokens - 9 * acc.cached_tokens
    tasks_started = acc.task_assigned or acc.task_started or acc.run_task
    return {
        "session_dir": str(resolved),
        "db_count": len(stores),
        "event_count": acc.event_count,
        "tasks_started": tasks_started,
        "tasks_succeeded": acc.tasks_succeeded,
        "tasks_failed": acc.tasks_failed,
        "tasks_suspended": acc.tasks_suspended,
        "merges_started": acc.merges_started,
        "merges_committed": acc.merges_committed,
        "status": _resolve_session_status(acc),
        "wall_s": round(wall_s, 3),
        "turns": acc.max_turn if acc.max_turn > 0 else acc.agent_calls,
        "calls_total": acc.calls_total,
        "agent_calls": acc.agent_calls,
        "summary_calls": acc.summary_calls,
        "input_tokens": acc.input_tokens,
        "cached_tokens": acc.cached_tokens,
        "uncached_input_tokens": max(0, acc.input_tokens - acc.cached_tokens),
        "output_tokens": acc.output_tokens,
        "cache_hit_rate": (
            acc.cached_tokens / acc.input_tokens if acc.input_tokens > 0 else None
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
            acc.output_tokens / acc.total_latency_s if acc.total_latency_s > 0 else None
        ),
        "cost_usd": round(acc.total_cost_usd, 6) if acc.has_positive_cost else None,
        "folds_succeeded": acc.folds_succeeded,
        "folds_deferred": acc.folds_deferred,
        "folds_failed": acc.folds_failed,
        "k0_rollovers": acc.k0_rollovers,
        "max_raw_tail_bytes": acc.max_raw_tail_bytes,
        "max_summary_trunk_bytes": acc.max_summary_trunk_bytes,
        "context_forks": acc.context_forks,
        "context_fork_skipped": acc.context_fork_skipped,
        "children_admitted": acc.children_admitted,
        "children_integrated": acc.children_integrated,
        "children_failed": acc.children_failed,
        "children_rejected": acc.children_rejected,
        "tool_calls": acc.tool_calls,
        "tool_failures": acc.tool_failures,
        "invalid_actions": acc.invalid_actions,
        "fallbacks": acc.fallbacks,
        "read_repeats": acc.read_repeats,
        "heartbeats": acc.heartbeats,
        "providers": sorted(acc.providers),
        "models": sorted(acc.models),
        "turn_rows": acc.turn_rows,
    }


def _fmt_pct(value: float | None) -> str:
    return "n/a" if value is None else f"{value * 100:.1f}%"


def _fmt_float(value: float | None, digits: int = 1) -> str:
    return "n/a" if value is None else f"{value:.{digits}f}"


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
    clean = [float(v) for v in values if v is not None]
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


def _aggregate_case_trials(
    case: dict[str, Any], trials: list[dict[str, Any]]
) -> dict[str, Any]:
    total = len(trials)
    passed = sum(1 for t in trials if t["passed"])
    return {
        "case_id": case["id"],
        "category": case.get("category"),
        "difficulty": case.get("difficulty"),
        "split": case["split"],
        "passed": passed,
        "total": total,
        "pass_rate": passed / total if total else 0.0,
        "median_wall_s": _median_or_none([t["wall_s"] for t in trials]),
        "median_calls": _median_or_none([t["calls"] for t in trials]),
        "median_effective_tokens_d": _median_or_none([t["effective_tokens_d"] for t in trials]),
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
        "wall_s": metrics["wall_s"] or float(row["elapsed_s"]),
        "calls": metrics["calls_total"] or int(row["calls"]),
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

    if concurrency <= 1:
        for case_idx, case in enumerate(selected):
            for repeat_idx in range(1, repeats + 1):
                try:
                    trial_grid[(case_idx, repeat_idx)] = run_one(case, repeat_idx)
                except ExperimentBudgetExceeded:
                    budget_exhausted = True
                    break
            if budget_exhausted:
                break
    else:
        with ThreadPoolExecutor(max_workers=concurrency) as pool:
            futures = [
                (
                    case_idx,
                    repeat_idx,
                    pool.submit(run_one, case, repeat_idx),
                )
                for case_idx, case in enumerate(selected)
                for repeat_idx in range(1, repeats + 1)
            ]
            for case_idx, repeat_idx, future in futures:
                try:
                    trial_grid[(case_idx, repeat_idx)] = future.result()
                except ExperimentBudgetExceeded:
                    budget_exhausted = True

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


def run_eval(args: Any) -> int:
    """Run selected benchmark cases through Cambium and write summary.json."""
    suite_path = Path(getattr(args, "suite", None) or DEFAULT_EVAL_SUITE)
    cases = load_cases(suite_path)
    selected = _select_eval_cases(
        cases,
        getattr(args, "case", ()) or (),
        getattr(args, "category", ()) or (),
    )
    repeats = int(getattr(args, "repeats", 1) or 1)
    concurrency = int(getattr(args, "concurrency", 1) or 1)
    if concurrency < 1:
        raise ValueError("--concurrency must be positive")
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

    if getattr(args, "dry_run", False):
        payload = {
            "suite": str(suite_path),
            "output_dir": str(run_dir),
            "tag": tag,
            "repeats": repeats,
            "concurrency": concurrency,
            "provider": provider,
            "model": model,
            "reasoning_effort": reasoning_effort,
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
    max_wall_s = float(getattr(args, "max_wall_s", 300.0))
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
    total_trials = len(all_trials)
    passed_trials = sum(1 for t in all_trials if t["passed"])
    summary = {
        "tag": tag,
        "suite": str(suite_path),
        "provider": provider,
        "model": model,
        "reasoning_effort": reasoning_effort,
        "repeats": repeats,
        "concurrency": concurrency,
        "git_sha": git_sha,
        "git_dirty": git_dirty,
        "budget_exhausted": budget_exhausted,
        "overall": {
            "passed": passed_trials,
            "total": total_trials,
            "pass_rate": passed_trials / total_trials if total_trials else 0.0,
            "median_wall_s": _median_or_none([t["wall_s"] for t in all_trials]),
            "median_effective_tokens_d": _median_or_none(
                [t["effective_tokens_d"] for t in all_trials]
            ),
        },
        "cases": case_summaries,
    }
    write_json_report(run_dir / "summary.json", summary)
    print(_format_eval_summary(summary))
    print(f"Report written: {run_dir / 'summary.json'}")
    return 1 if budget_exhausted else 0


def _load_target(path: Path) -> tuple[str, dict[str, Any]]:
    resolved = Path(path).expanduser().resolve()
    if resolved.is_file() and resolved.suffix == ".json":
        data = json.loads(resolved.read_text(encoding="utf-8"))
        if not isinstance(data, dict) or "cases" not in data:
            raise ValueError(f"invalid eval summary JSON: {resolved}")
        return "eval", data
    summary_file = resolved / "summary.json"
    if resolved.is_dir() and summary_file.is_file():
        data = json.loads(summary_file.read_text(encoding="utf-8"))
        if not isinstance(data, dict) or "cases" not in data:
            raise ValueError(f"invalid eval summary JSON: {summary_file}")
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
        bv, cv = base.get(key), cand.get(key)
        deltas[key] = None if bv is None or cv is None else cv - bv
    base_d = base.get("effective_tokens_d")
    cand_d = cand.get("effective_tokens_d")
    deltas["delta_d_pct"] = (
        ((cand_d - base_d) / base_d * 100.0) if base_d and cand_d is not None else None
    )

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
    if base_val is None or cand_val is None or base_val <= 0:
        return None
    return (float(cand_val) - float(base_val)) / float(base_val) * 100.0


def _paired_trial_observations(
    base_case: Mapping[str, Any], cand_case: Mapping[str, Any]
) -> tuple[list[float], list[float], list[float]]:
    b_trials = base_case.get("trials")
    c_trials = cand_case.get("trials")
    d_pcts: list[float] = []
    wall_pcts: list[float] = []
    cache_pps: list[float] = []
    if isinstance(b_trials, list) and isinstance(c_trials, list) and b_trials and c_trials:
        for bt, ct in zip(b_trials, c_trials, strict=False):
            if not isinstance(bt, Mapping) or not isinstance(ct, Mapping):
                continue
            d_pct = _rel_pct(bt.get("effective_tokens_d"), ct.get("effective_tokens_d"))
            if d_pct is not None:
                d_pcts.append(d_pct)
            w_pct = _rel_pct(bt.get("wall_s"), ct.get("wall_s"))
            if w_pct is not None:
                wall_pcts.append(w_pct)
            bc, cc = bt.get("cache_hit_rate"), ct.get("cache_hit_rate")
            if bc is not None and cc is not None:
                cache_pps.append((float(cc) - float(bc)) * 100.0)
        return d_pcts, wall_pcts, cache_pps

    d_pct = _rel_pct(
        base_case.get("median_effective_tokens_d"),
        cand_case.get("median_effective_tokens_d"),
    )
    if d_pct is not None:
        d_pcts.append(d_pct)
    w_pct = _rel_pct(base_case.get("median_wall_s"), cand_case.get("median_wall_s"))
    if w_pct is not None:
        wall_pcts.append(w_pct)
    bc, cc = base_case.get("median_cache_hit_rate"), cand_case.get("median_cache_hit_rate")
    if bc is not None and cc is not None:
        cache_pps.append((float(cc) - float(bc)) * 100.0)
    return d_pcts, wall_pcts, cache_pps


def _bootstrap_median_ci(values: Sequence[float]) -> tuple[float, float]:
    rng = random.Random(_BOOTSTRAP_SEED)
    n = len(values)
    medians = [
        median(values[rng.randrange(n)] for _ in range(n))
        for _ in range(_BOOTSTRAP_RESAMPLES)
    ]
    return percentile(medians, 0.025), percentile(medians, 0.975)


def _eval_verdict(
    base_pass_rate: float,
    cand_pass_rate: float,
    paired_observations: int,
    median_delta_d_pct: float | None,
    ci_lower: float | None,
    ci_upper: float | None,
) -> str:
    if cand_pass_rate < base_pass_rate:
        return "WORSE (quality regression)"
    if cand_pass_rate > base_pass_rate:
        return "BETTER (quality gain)"
    if paired_observations < 3:
        return LOW_N_VERDICT
    if median_delta_d_pct is not None and ci_upper is not None:
        if median_delta_d_pct <= -10.0 and ci_upper < 0:
            return "BETTER (efficiency)"
    if median_delta_d_pct is not None and ci_lower is not None:
        if median_delta_d_pct >= 10.0 and ci_lower > 0:
            return "WORSE (efficiency regression)"
    return "INCONCLUSIVE (within noise)"


def _compare_evals(
    base_summary: Mapping[str, Any], cand_summary: Mapping[str, Any]
) -> dict[str, Any]:
    base_cases = _extract_case_map(base_summary)
    cand_cases = _extract_case_map(cand_summary)
    shared_ids = [cid for cid in base_cases if cid in cand_cases]
    if not shared_ids:
        raise ValueError("baseline and candidate have no shared case_ids")

    case_rows: list[dict[str, Any]] = []
    paired_d_pcts: list[float] = []
    paired_wall_pcts: list[float] = []
    paired_cache_pps: list[float] = []
    base_passed_sum = 0
    base_total_sum = 0
    cand_passed_sum = 0
    cand_total_sum = 0

    for cid in shared_ids:
        bc, cc = base_cases[cid], cand_cases[cid]
        bp, bt = int(bc.get("passed", 0)), int(bc.get("total", 0))
        cp, ct = int(cc.get("passed", 0)), int(cc.get("total", 0))
        base_passed_sum += bp
        base_total_sum += bt
        cand_passed_sum += cp
        cand_total_sum += ct

        d_pcts, wall_pcts, cache_pps = _paired_trial_observations(bc, cc)
        paired_d_pcts.extend(d_pcts)
        paired_wall_pcts.extend(wall_pcts)
        paired_cache_pps.extend(cache_pps)

        b_cache, c_cache = bc.get("median_cache_hit_rate"), cc.get("median_cache_hit_rate")
        case_rows.append(
            {
                "case_id": cid,
                "base_passed": bp,
                "base_total": bt,
                "cand_passed": cp,
                "cand_total": ct,
                "base_wall_s": bc.get("median_wall_s"),
                "cand_wall_s": cc.get("median_wall_s"),
                "delta_wall_s_pct": _rel_pct(bc.get("median_wall_s"), cc.get("median_wall_s")),
                "base_calls": bc.get("median_calls"),
                "cand_calls": cc.get("median_calls"),
                "base_d": bc.get("median_effective_tokens_d"),
                "cand_d": cc.get("median_effective_tokens_d"),
                "delta_d_pct": _rel_pct(
                    bc.get("median_effective_tokens_d"),
                    cc.get("median_effective_tokens_d"),
                ),
                "base_cache_hit_rate": b_cache,
                "cand_cache_hit_rate": c_cache,
                "delta_cache_hit_rate_pp": (
                    (float(c_cache) - float(b_cache)) * 100.0
                    if b_cache is not None and c_cache is not None
                    else None
                ),
                "base_folds_succeeded": int(bc.get("total_folds_succeeded", 0)),
                "cand_folds_succeeded": int(cc.get("total_folds_succeeded", 0)),
                "base_invalid_actions": int(bc.get("total_invalid_actions", 0)),
                "cand_invalid_actions": int(cc.get("total_invalid_actions", 0)),
            }
        )

    base_pass_rate = base_passed_sum / base_total_sum if base_total_sum else 0.0
    cand_pass_rate = cand_passed_sum / cand_total_sum if cand_total_sum else 0.0
    paired_obs = len(paired_d_pcts)
    med_d_pct = median(paired_d_pcts) if paired_d_pcts else None
    med_wall_pct = median(paired_wall_pcts) if paired_wall_pcts else None
    delta_cache_pp = median(paired_cache_pps) if paired_cache_pps else None
    ci_lower, ci_upper = _bootstrap_median_ci(paired_d_pcts) if paired_obs >= 3 else (None, None)
    verdict = _eval_verdict(
        base_pass_rate,
        cand_pass_rate,
        paired_obs,
        med_d_pct,
        ci_lower,
        ci_upper,
    )
    return {
        "mode": "eval",
        "baseline_tag": base_summary.get("tag"),
        "candidate_tag": cand_summary.get("tag"),
        "shared_cases": len(shared_ids),
        "paired_observations": paired_obs,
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
    return "n/a" if value is None else f"{value:+.1f}%"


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
        rows = (
            (
                "wall_s",
                _fmt_float(base["wall_s"], 2),
                _fmt_float(cand["wall_s"], 2),
                _fmt_float(deltas["wall_s"], 2),
            ),
            (
                "calls_total",
                str(base["calls_total"]),
                str(cand["calls_total"]),
                f"{deltas['calls_total']:+d}",
            ),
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
            (
                "folds_succeeded",
                str(base["folds_succeeded"]),
                str(cand["folds_succeeded"]),
                f"{deltas['folds_succeeded']:+d}",
            ),
            (
                "k0_rollovers",
                str(base["k0_rollovers"]),
                str(cand["k0_rollovers"]),
                f"{deltas['k0_rollovers']:+d}",
            ),
            (
                "invalid_actions",
                str(base["invalid_actions"]),
                str(cand["invalid_actions"]),
                f"{deltas['invalid_actions']:+d}",
            ),
            (
                "tool_failures",
                str(base["tool_failures"]),
                str(cand["tool_failures"]),
                f"{deltas['tool_failures']:+d}",
            ),
            (
                "read_repeats",
                str(base["read_repeats"]),
                str(cand["read_repeats"]),
                f"{deltas['read_repeats']:+d}",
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
            f"{row['base_passed']}/{row['base_total']}->"
            f"{row['cand_passed']}/{row['cand_total']}"
        )
        wall_col = (
            f"{_fmt_float(row.get('base_wall_s'), 1)}->"
            f"{_fmt_float(row.get('cand_wall_s'), 1)}"
        )
        d_col = f"{_fmt_float(row.get('base_d'), 0)}->{_fmt_float(row.get('cand_d'), 0)}"
        pp = row.get("delta_cache_hit_rate_pp")
        pp_col = "n/a" if pp is None else f"{pp:+.1f}pp"
        lines.append(
            f"{row['case_id']:<24} {pass_col:>11} {wall_col:>14} "
            f"{d_col:>18} {_fmt_signed_pct(row.get('delta_d_pct')):>8} {pp_col:>8}"
        )
    ci_str = (
        f"[{report['ci_lower']:+.1f}%, {report['ci_upper']:+.1f}%]"
        if report.get("ci_lower") is not None and report.get("ci_upper") is not None
        else "n/a (need >=3 paired obs)"
    )
    pp_agg = report.get("delta_cache_hit_rate_pp")
    pp_agg_str = "n/a" if pp_agg is None else f"{pp_agg:+.1f}pp"
    lines.extend(
        [
            (
                f"Pass rate: {report['base_passed']}/{report['base_total']} "
                f"({report['base_pass_rate'] * 100:.1f}%) -> "
                f"{report['cand_passed']}/{report['cand_total']} "
                f"({report['cand_pass_rate'] * 100:.1f}%)"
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
