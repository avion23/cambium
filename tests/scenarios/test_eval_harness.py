"""Tests for session inspection, eval_suite validation, hillclimb comparison, and CLI."""

from __future__ import annotations

import json
import math
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from cambium import benchmark, cli, eval_harness, oneshot
from cambium.benchmark import load_cases, write_json_report
from cambium.eval_harness import (
    DEFAULT_EVAL_SUITE,
    LOW_N_VERDICT,
    SINGLE_RUN_WARNING,
    compare_runs,
    format_comparison,
    format_session_report,
    inspect_session,
    resolve_eval_budget,
)
from cambium.store import EventStore


def _write_events(db_path: Path, events: list[dict[str, Any]]) -> None:
    store = EventStore(db_path)
    try:
        for event in events:
            store.append(event)
    finally:
        store.close()


def test_benchmark_trace_and_report_preserve_rollover_and_usage(tmp_path: Path) -> None:
    case = {
        "id": "interactive",
        "split": "test",
        "required_tools": ["read_batch"],
        "required_summary_calls": 1,
        "required_rollovers": 1,
        "read_only_followups": True,
        "expected_summary_substrings": ["LEDGER.py"],
        "required_children": 2,
        "required_parallel_children": 2,
    }
    events = [
        {"kind": "tool_event", "task_id": "root",
         "payload": {"tool": "read_batch", "ok": True}},
        {"kind": "child_admitted", "task_id": "root", "payload": {"child_task_id": "a"}},
        {"kind": "child_admitted", "task_id": "root", "payload": {"child_task_id": "b"}},
        {"kind": "run_task", "task_id": "a", "generation": 1},
        {"kind": "run_task", "task_id": "b", "generation": 1},
        {"kind": "usage_event", "task_id": "root", "payload": {
            "call_kind": "agent", "provider": "primary",
            "usage": {"input_tokens": 100, "output_tokens": 20, "cached_tokens": 40},
        }},
        {"kind": "usage_event", "task_id": "a", "payload": {
            "call_kind": "summary", "provider": "secondary",
            "usage": {"prompt_tokens": 50, "completion_tokens": 10,
                      "cache_read_input_tokens": 20},
        }},
        {"kind": "context_epoch_advanced", "payload": {"reason": "manual K0 rollover"}},
        {"kind": "context_epoch_advanced", "payload": {"reason": "automatic fold"}},
        {"kind": "child_result", "task_id": "a", "payload": {"parent_task_id": "root"}},
        {"kind": "child_result", "task_id": "b", "payload": {"parent_task_id": "root"}},
    ]
    heads = ["accepted", "accepted"]
    summaries = ["Updated ledger.py", "Confirmed"]
    trace = benchmark._evaluate_trace(case, events, "base", "accepted", heads, summaries)
    assert trace.trace_ok
    assert trace.summary_call_count == trace.rollovers == 1
    assert trace.children == trace.peak_children == trace.peak_pending_children == 2

    tracker = benchmark._RolloutUsageTracker(benchmark.ExperimentBudget(100, 1000, 10))
    for event in events:
        tracker.observe(event)
    verification = benchmark._AcceptedVerification("accepted", ["ledger.py"], True, "", True)
    row = benchmark._build_report_row(
        case, tmp_path, "base", verification, events, tracker, heads, summaries, 60, 0, ""
    )
    assert row["passed"]
    assert row["calls"] == 2
    assert row["tokens"] == 180
    assert row["output_tokens"] == 30
    assert row["cached_tokens"] == 60
    assert row["task_providers"] == {"root": ["primary"], "a": ["secondary"]}
    assert row["summary_calls"] == row["rollovers"] == 1
    assert row["score"] == 0.9 + 0.1 / (1 + 1 + 180 / 10000 + 2 / 10 + 26 / 1000)
    _write_events(tmp_path / "session" / ".cambium" / "events.db", events)
    metrics = inspect_session(tmp_path / "session")
    assert metrics["effective_tokens_d10"] == 1260

    assert not benchmark._evaluate_trace(
        case, events, "base", "accepted", ["accepted", "changed"], summaries
    ).trace_ok
    assert not benchmark._evaluate_trace(
        case, [e for e in events if e["kind"] != "context_epoch_advanced"],
        "base", "accepted", heads, summaries,
    ).trace_ok
    assert not benchmark._evaluate_trace(
        {**case, "required_summary_calls": 2}, events, "base", "accepted", heads, summaries
    ).trace_ok
    assert not benchmark._evaluate_trace(
        {**case, "required_tools": ["write_file"]}, events, "base", "accepted", heads, summaries
    ).trace_ok


def test_benchmark_accepted_verification_rejects_out_of_scope_commit(tmp_path: Path) -> None:
    case = {
        "id": "scope",
        "split": "test",
        "files": {"allowed.txt": "original"},
        "allowed_files": ["allowed.txt"],
        "check": ["{python}", "-c",
                  "from pathlib import Path; assert Path('allowed.txt').read_text() == 'fixed'"],
    }
    repo = benchmark._repository(case, tmp_path)
    base = benchmark._git(repo, "rev-parse", "HEAD")
    (repo / "allowed.txt").write_text("fixed")
    (repo / "unexpected.txt").write_text("unexpected")
    benchmark._git(repo, "add", ".")
    benchmark._git(repo, "commit", "-qm", "accepted changes")
    (repo / "allowed.txt").write_text("uncommitted")
    verified = benchmark._verify_accepted(case, repo, tmp_path, base)
    assert verified.checked
    assert verified.changed == ["allowed.txt", "unexpected.txt"]
    assert not verified.scope_ok
    assert (tmp_path / "accepted" / "allowed.txt").read_text() == "fixed"
    tracker = benchmark._RolloutUsageTracker(benchmark.ExperimentBudget(100, 1000, 10))
    row = benchmark._build_report_row(
        case, tmp_path, base, verified, [], tracker, [verified.accepted], [], 1, 0, ""
    )
    assert not row["passed"]
    assert row["score"] == 0.0
    assert "check=True; scope=False; trace=True" in row["feedback"]


def test_inspect_session_single_pass_all_metrics_and_turns(tmp_path: Path) -> None:
    session_dir = tmp_path / "session"
    db_path = session_dir / ".cambium" / "events.db"
    events = [
        {
            "kind": "task_assigned",
            "task_id": "root",
            "monotonic_ms": 1_000,
            "payload": {"task_id": "root"},
        },
        {
            "kind": "usage_event",
            "task_id": "root",
            "monotonic_ms": 2_000,
            "payload": {
                "turn": 1,
                "call_kind": "agent",
                "provider": "zai",
                "model": "glm-4.7",
                "latency_s": 2.0,
                "estimated_cost_usd": 0.01,
                "provider_cache_hit": True,
                "raw_tail_bytes": 1200,
                "summary_trunk_bytes": 400,
                "usage": {
                    "input_tokens": 1000,
                    "output_tokens": 200,
                    "cached_tokens": 600,
                },
            },
        },
        {
            "kind": "tool_event",
            "task_id": "root",
            "monotonic_ms": 2_500,
            "payload": {"tool": "read_batch", "cmd": "a.py", "ok": True, "turn": 1},
        },
        {
            "kind": "tool_event",
            "task_id": "root",
            "monotonic_ms": 2_600,
            "payload": {"tool": "read_batch", "cmd": "a.py", "ok": True, "turn": 1},
        },
        {
            "kind": "tool_event",
            "task_id": "root",
            "monotonic_ms": 2_700,
            "payload": {"tool": "repo_query", "cmd": "foo", "ok": True, "turn": 1},
        },
        {
            "kind": "tool_event",
            "task_id": "root",
            "monotonic_ms": 2_800,
            "payload": {"tool": "repo_query", "cmd": "foo", "ok": True, "turn": 2},
        },
        {
            "kind": "tool_event",
            "task_id": "root",
            "monotonic_ms": 2_900,
            "payload": {"tool": "run_shell", "cmd": "pytest", "ok": False, "turn": 2},
        },
        {
            "kind": "log",
            "task_id": "root",
            "monotonic_ms": 3_000,
            "payload": {"message": "invalid_action: bad json"},
        },
        {
            "kind": "compaction_deferred",
            "task_id": "root",
            "monotonic_ms": 3_100,
            "payload": {"turn": 1},
        },
        {
            "kind": "usage_event",
            "task_id": "root",
            "monotonic_ms": 4_000,
            "payload": {
                "turn": 2,
                "call_kind": "summary",
                "provider": "openai",
                "model": "gpt-5",
                "latency_s": 3.0,
                "estimated_cost_usd": 0.02,
                "provider_cache_hit": False,
                "fell_back_from": "zai",
                "raw_tail_bytes": 2400,
                "summary_trunk_bytes": 900,
                "usage": {
                    "prompt_tokens": 500,
                    "completion_tokens": 100,
                    "prompt_tokens_details": {"cached_tokens": 200},
                },
            },
        },
        {
            "kind": "context_epoch_advanced",
            "task_id": "root",
            "monotonic_ms": 4_100,
            "payload": {"turn": 2, "reason": "rolling threshold"},
        },
        {
            "kind": "context_epoch_advanced",
            "task_id": "root",
            "monotonic_ms": 4_200,
            "payload": {"turn": 2, "reason": "manual K0 rollover"},
        },
        {
            "kind": "compaction_failed",
            "task_id": "root",
            "monotonic_ms": 4_300,
            "payload": {"turn": 2, "reason": "schema"},
        },
        {
            "kind": "context_fork",
            "task_id": "root",
            "monotonic_ms": 4_400,
            "payload": {"child_task_id": "c1"},
        },
        {
            "kind": "context_fork_skipped",
            "task_id": "root",
            "monotonic_ms": 4_500,
            "payload": {"child_task_id": "c2"},
        },
        {
            "kind": "child_admitted",
            "task_id": "root",
            "monotonic_ms": 4_600,
            "payload": {"child_task_id": "c1"},
        },
        {
            "kind": "child_integrated",
            "task_id": "root",
            "monotonic_ms": 4_700,
            "payload": {"child_task_id": "c1"},
        },
        {
            "kind": "child_failed",
            "task_id": "root",
            "monotonic_ms": 4_800,
            "payload": {"child_task_id": "c2"},
        },
        {
            "kind": "child_rejected",
            "task_id": "root",
            "monotonic_ms": 4_900,
            "payload": {"child_task_id": "c3"},
        },
        {
            "kind": "heartbeat",
            "task_id": "root",
            "monotonic_ms": 5_000,
            "payload": {"turn": 2},
        },
        {
            "kind": "merge_started",
            "task_id": "root",
            "monotonic_ms": 5_500,
            "payload": {"branch": "task/root"},
        },
        {
            "kind": "merge_committed",
            "task_id": "root",
            "monotonic_ms": 6_000,
            "payload": {"branch": "task/root"},
        },
        {
            "kind": "result",
            "task_id": "root",
            "monotonic_ms": 7_000,
            "payload": {"status": "succeeded"},
        },
    ]
    _write_events(db_path, events)

    metrics = inspect_session(session_dir)
    assert metrics["db_count"] == 1
    assert metrics["event_count"] == len(events)
    assert metrics["tasks_started"] == 1
    assert metrics["tasks_succeeded"] == 1
    assert metrics["tasks_failed"] == 0
    assert metrics["tasks_suspended"] == 0
    assert metrics["merges_started"] == 1
    assert metrics["merges_committed"] == 1
    assert metrics["status"] == "succeeded"
    assert metrics["wall_s"] == 6.0
    assert metrics["turns"] == 2
    assert metrics["calls_total"] == 2
    assert metrics["agent_calls"] == 1
    assert metrics["summary_calls"] == 1
    assert metrics["input_tokens"] == 1500
    assert metrics["cached_tokens"] == 800
    assert metrics["uncached_input_tokens"] == 700
    assert metrics["output_tokens"] == 300
    assert math.isclose(metrics["cache_hit_rate"], 800 / 1500)
    assert metrics["cache_evidence_events"] == 2
    assert metrics["cache_hit_events"] == 1
    assert math.isclose(metrics["reported_hit_rate"], 0.5)
    # 10*1500 + 10*300 - 9*800 = 15000 + 3000 - 7200 = 10800
    assert metrics["effective_tokens_d10"] == 10800
    assert metrics["effective_tokens_d"] == 1080.0
    assert math.isclose(metrics["output_tokens_per_s"], 300 / 5.0)
    assert math.isclose(metrics["cost_usd"], 0.03)
    assert metrics["folds_succeeded"] == 1
    assert metrics["k0_rollovers"] == 1
    assert metrics["folds_deferred"] == 1
    assert metrics["folds_failed"] == 1
    assert metrics["max_raw_tail_bytes"] == 2400
    assert metrics["max_summary_trunk_bytes"] == 900
    assert metrics["context_forks"] == 1
    assert metrics["context_fork_skipped"] == 1
    assert metrics["children_admitted"] == 1
    assert metrics["children_integrated"] == 1
    assert metrics["children_failed"] == 1
    assert metrics["children_rejected"] == 1
    assert metrics["tool_calls"] == 5
    assert metrics["tool_failures"] == 1
    assert metrics["invalid_actions"] == 1
    assert metrics["fallbacks"] == 1
    assert metrics["read_repeats"] == 2
    assert metrics["heartbeats"] == 1
    assert metrics["providers"] == ["openai", "zai"]
    assert metrics["models"] == ["glm-4.7", "gpt-5"]
    assert len(metrics["turn_rows"]) == 2
    assert metrics["turn_rows"][0]["index"] == 1
    assert metrics["turn_rows"][1]["fell_back_from"] == "zai"

    report = format_session_report(metrics, show_turns=True)
    assert "status=succeeded" in report
    assert "D=1080.0" in report
    assert "folds=1 k0=1" in report
    assert "read_repeats=2" in report
    assert "Turns:" in report
    assert "[fb:zai]" in report


def _eval_summary(
    tag: str,
    cases_spec: list[tuple[str, list[tuple[bool, float, float, float | None]]]],
) -> dict[str, Any]:
    cases: dict[str, Any] = {}
    for cid, trials_spec in cases_spec:
        trials = [
            {
                "repeat": idx,
                "passed": passed,
                "wall_s": wall_s,
                "calls": 4,
                "effective_tokens_d": d_val,
                "cache_hit_rate": cache_rate,
                "folds_succeeded": 0,
                "invalid_actions": 0,
            }
            for idx, (passed, wall_s, d_val, cache_rate) in enumerate(trials_spec, 1)
        ]
        passed_cnt = sum(1 for t in trials if t["passed"])
        cases[cid] = {
            "case_id": cid,
            "passed": passed_cnt,
            "total": len(trials),
            "pass_rate": passed_cnt / len(trials),
            "median_wall_s": sorted(t["wall_s"] for t in trials)[len(trials) // 2],
            "median_calls": 4.0,
            "median_effective_tokens_d": sorted(t["effective_tokens_d"] for t in trials)[
                len(trials) // 2
            ],
            "median_cache_hit_rate": trials[0]["cache_hit_rate"],
            "total_folds_succeeded": 0,
            "total_invalid_actions": 0,
            "trials": trials,
        }
    return {"tag": tag, "cases": cases}


def _write_summary(path: Path, summary: dict[str, Any]) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    write_json_report(path / "summary.json", summary)
    return path


def test_compare_runs_known_answer_controls(tmp_path: Path) -> None:
    base_dir = _write_summary(
        tmp_path / "base_n3",
        _eval_summary(
            "base",
            [
                (
                    "c1",
                    [
                        (True, 10.0, 1000.0, 0.4),
                        (True, 10.0, 1000.0, 0.4),
                        (True, 10.0, 1000.0, 0.4),
                    ],
                )
            ],
        ),
    )

    # 1. Identity (A vs A) -> delta == 0, INCONCLUSIVE
    ident = compare_runs(base_dir, base_dir)
    assert ident["mode"] == "eval"
    assert ident["median_delta_d_pct"] == 0.0
    assert ident["verdict"] == "INCONCLUSIVE (within noise)"

    # 2. Quality regression -> WORSE (quality regression)
    reg_dir = _write_summary(
        tmp_path / "qual_reg",
        _eval_summary(
            "reg",
            [
                (
                    "c1",
                    [
                        (True, 8.0, 700.0, 0.5),
                        (False, 8.0, 700.0, 0.5),
                        (True, 8.0, 700.0, 0.5),
                    ],
                )
            ],
        ),
    )
    assert compare_runs(base_dir, reg_dir)["verdict"] == "WORSE (quality regression)"

    # 3. Quality gain -> BETTER (quality gain)
    assert compare_runs(reg_dir, base_dir)["verdict"] == "BETTER (quality gain)"

    # 4. Efficiency gain across n=3 repeats (-30% D) -> BETTER (efficiency), ci_upper < 0
    eff_gain_dir = _write_summary(
        tmp_path / "eff_gain",
        _eval_summary(
            "eff_gain",
            [
                (
                    "c1",
                    [
                        (True, 8.0, 700.0, 0.6),
                        (True, 7.5, 690.0, 0.6),
                        (True, 8.5, 710.0, 0.6),
                    ],
                )
            ],
        ),
    )
    eff_gain = compare_runs(base_dir, eff_gain_dir)
    assert eff_gain["verdict"] == "BETTER (efficiency)"
    assert eff_gain["ci_upper"] is not None and eff_gain["ci_upper"] < 0
    assert math.isclose(eff_gain["median_delta_d_pct"], -30.0)

    # 5. Efficiency regression across n=3 repeats (+35% D) -> WORSE, ci_lower > 0
    eff_reg_dir = _write_summary(
        tmp_path / "eff_reg",
        _eval_summary(
            "eff_reg",
            [
                (
                    "c1",
                    [
                        (True, 12.0, 1350.0, 0.2),
                        (True, 12.5, 1340.0, 0.2),
                        (True, 13.0, 1360.0, 0.2),
                    ],
                )
            ],
        ),
    )
    eff_reg = compare_runs(base_dir, eff_reg_dir)
    assert eff_reg["verdict"] == "WORSE (efficiency regression)"
    assert eff_reg["ci_lower"] is not None and eff_reg["ci_lower"] > 0

    # 6. Single-run noisy +-15% change (n=1) -> INCONCLUSIVE (low n)
    n1_base = _write_summary(
        tmp_path / "n1_base",
        _eval_summary("n1_base", [("c1", [(True, 10.0, 1000.0, 0.4)])]),
    )
    n1_cand = _write_summary(
        tmp_path / "n1_cand",
        _eval_summary("n1_cand", [("c1", [(True, 8.5, 850.0, 0.5)])]),
    )
    n1_cmp = compare_runs(n1_base, n1_cand)
    assert n1_cmp["paired_observations"] == 1
    assert n1_cmp["verdict"] == LOW_N_VERDICT
    rendered = format_comparison(eff_gain)
    assert "BETTER (efficiency)" in rendered


def test_compare_runs_session_vs_session(tmp_path: Path) -> None:
    s1 = tmp_path / "s1"
    s2 = tmp_path / "s2"
    _write_events(
        s1 / ".cambium" / "events.db",
        [
            {"kind": "task_assigned", "task_id": "t", "monotonic_ms": 1000, "payload": {}},
            {
                "kind": "usage_event",
                "task_id": "t",
                "monotonic_ms": 2000,
                "payload": {
                    "usage": {"input_tokens": 100, "output_tokens": 50, "cached_tokens": 0}
                },
            },
            {
                "kind": "result",
                "task_id": "t",
                "monotonic_ms": 3000,
                "payload": {"status": "succeeded"},
            },
        ],
    )
    _write_events(
        s2 / ".cambium" / "events.db",
        [
            {"kind": "task_assigned", "task_id": "t", "monotonic_ms": 1000, "payload": {}},
            {
                "kind": "usage_event",
                "task_id": "t",
                "monotonic_ms": 2000,
                "payload": {
                    "usage": {"input_tokens": 80, "output_tokens": 40, "cached_tokens": 40}
                },
            },
            {
                "kind": "result",
                "task_id": "t",
                "monotonic_ms": 2500,
                "payload": {"status": "succeeded"},
            },
        ],
    )
    report = compare_runs(s1, s2)
    assert report["mode"] == "session"
    assert report["warning"] == SINGLE_RUN_WARNING
    assert report["verdict"] == "INCONCLUSIVE (single-run noise)"
    assert SINGLE_RUN_WARNING in format_comparison(report)

    s_fail = tmp_path / "s_fail"
    _write_events(
        s_fail / ".cambium" / "events.db",
        [
            {"kind": "task_assigned", "task_id": "t", "monotonic_ms": 1000, "payload": {}},
            {
                "kind": "result",
                "task_id": "t",
                "monotonic_ms": 2000,
                "payload": {"status": "failed"},
            },
        ],
    )
    assert compare_runs(s1, s_fail)["verdict"] == "WORSE (quality regression)"
    assert compare_runs(s_fail, s1)["verdict"] == "BETTER (quality gain)"


def test_eval_suite_loads_and_has_valid_sixteen_cases() -> None:
    cases = load_cases(DEFAULT_EVAL_SUITE)
    assert len(cases) == 16
    ids = [c["id"] for c in cases]
    assert len(set(ids)) == 16
    assert set(ids) == {
        "bugfix-pricing",
        "refactor-invoice",
        "algo-intervals",
        "investigate-deadlock",
        "delegate-two-parsers",
        "cast-spec-fold",
        "interactive-spec-flip",
        "debug-three-bugs",
        "concurrency-lock-fix",
        "protocol-framing",
        "state-machine-orders",
        "multi-hop-nav",
        "streaming-stats",
        "error-hardening",
        "schema-validator",
        "delegate-three-modules",
    }
    for case in cases:
        assert case["split"] in {"train", "val", "test"}
        assert case["category"]
        assert case["difficulty"] in {"easy", "medium", "hard"}
        assert isinstance(case["files"], dict) and case["files"]
        for rel in case["files"]:
            assert not Path(rel).is_absolute() and ".." not in Path(rel).parts
    by_id = {c["id"]: c for c in cases}
    assert by_id["investigate-deadlock"]["read_only"] is True
    assert by_id["investigate-deadlock"]["expected_summary_substrings"] == [
        "ledger.py",
        "scheduler.py",
    ]
    assert by_id["delegate-two-parsers"]["required_children"] == 2
    assert by_id["delegate-three-modules"]["required_children"] == 2
    assert by_id["cast-spec-fold"]["rolling_compact_threshold_high"] == 6000
    assert by_id["cast-spec-fold"]["required_summary_calls"] == 1
    assert by_id["interactive-spec-flip"]["compact_after_turns"] == [1]


def test_cli_inspect_run_eval_dry_run_and_compare(tmp_path: Path, capsys: Any) -> None:
    session_dir = tmp_path / "sess"
    _write_events(
        session_dir / ".cambium" / "events.db",
        [
            {"kind": "task_assigned", "task_id": "root", "monotonic_ms": 1000, "payload": {}},
            {
                "kind": "usage_event",
                "task_id": "root",
                "monotonic_ms": 2000,
                "payload": {
                    "turn": 1,
                    "provider": "zai",
                    "model": "glm-4.7",
                    "usage": {"input_tokens": 100, "output_tokens": 50, "cached_tokens": 50},
                },
            },
            {
                "kind": "result",
                "task_id": "root",
                "monotonic_ms": 3000,
                "payload": {"status": "succeeded"},
            },
        ],
    )
    assert cli.main(["inspect-run", str(session_dir), "--json"]) == 0
    parsed = json.loads(capsys.readouterr().out)
    assert parsed["status"] == "succeeded"
    assert parsed["effective_tokens_d10"] == 1050

    assert cli.main(
        [
            "eval",
            "--dry-run",
            "--case",
            "bugfix-pricing",
            "--repeats",
            "3",
            "--concurrency",
            "2",
            "--provider",
            "zai",
            "--model",
            "glm-5.3-flash",
            "--tag",
            "smoke",
        ]
    ) == 0
    dry = json.loads(capsys.readouterr().out)
    assert dry["repeats"] == 3
    assert dry["concurrency"] == 2
    assert dry["provider"] == "zai"
    assert dry["model"] == "glm-5.3-flash"
    assert dry["tag"] == "smoke"
    assert [c["id"] for c in dry["cases"]] == ["bugfix-pricing"]

    assert cli.main(["compare", str(session_dir), str(session_dir), "--json"]) == 0
    cmp_out = json.loads(capsys.readouterr().out)
    assert cmp_out["mode"] == "session"
    assert cmp_out["verdict"] == "INCONCLUSIVE (single-run noise)"


def test_run_eval_parallel_concurrency_preserves_order_and_forwards_model(
    monkeypatch: Any, tmp_path: Path
) -> None:
    seen_models: list[str | None] = []
    call_counter = 0

    def fake_run_case(
        case: dict[str, Any],
        policy: dict[str, str],
        *,
        output: Path,
        budget: Any,
        provider: str | None = None,
        model: str | None = None,
        reasoning_effort: str | None = None,
        max_turns: int = 12,
        max_wall_s: float = 300,
        max_workers: int = 3,
    ) -> dict[str, Any]:
        nonlocal call_counter
        del policy, budget, provider, reasoning_effort, max_turns, max_wall_s, max_workers
        seen_models.append(model)
        # First case finishes slower than second case to exercise out-of-order completion.
        if case["id"] == "bugfix-pricing":
            time.sleep(0.05)
        call_counter += 1
        sess = output / f"sess-{case['id']}-{call_counter}"
        _write_events(
            sess / ".cambium" / "events.db",
            [
                {"kind": "task_assigned", "task_id": "r", "monotonic_ms": 1000, "payload": {}},
                {
                    "kind": "result",
                    "task_id": "r",
                    "monotonic_ms": 1500,
                    "payload": {"status": "succeeded"},
                },
            ],
        )
        return {
            "passed": True,
            "score": 1.0,
            "elapsed_s": 0.5,
            "calls": 1,
            "session_dir": str(sess),
        }

    monkeypatch.setattr(eval_harness, "run_case", fake_run_case)
    monkeypatch.setattr(eval_harness, "load_policy", lambda: {"coding": "x"})
    args = SimpleNamespace(
        suite=DEFAULT_EVAL_SUITE,
        case=["bugfix-pricing", "refactor-invoice"],
        category=[],
        repeats=2,
        concurrency=2,
        provider="zai",
        model="glm-5.3-flash",
        output=tmp_path,
        tag="par-test",
        dry_run=False,
    )
    assert eval_harness.run_eval(args) == 0
    summary = json.loads((tmp_path / "par-test" / "summary.json").read_text(encoding="utf-8"))
    assert list(summary["cases"].keys()) == ["bugfix-pricing", "refactor-invoice"]
    for cid in ("bugfix-pricing", "refactor-invoice"):
        assert [t["repeat"] for t in summary["cases"][cid]["trials"]] == [1, 2]
    assert seen_models == ["glm-5.3-flash"] * 4
    assert summary["model"] == "glm-5.3-flash"
    assert summary["concurrency"] == 2


def test_eval_suite_verifier_scripts_compile_and_fail_on_initial_fixtures(tmp_path: Path) -> None:
    cases = load_cases(DEFAULT_EVAL_SUITE)
    assert len(cases) == 16
    for case in cases:
        cid = case["id"]
        check = case["check"]
        if len(check) >= 3 and check[0] == "{python}" and check[1] == "-c":
            compile(check[2], f"eval_suite:{cid}", "exec")
        elif len(check) == 2 and check[0] == "{python}" and check[1].endswith(".py"):
            assert check[1] in case["files"], f"{cid}: missing verifier file {check[1]}"
            compile(case["files"][check[1]], f"eval_suite:{cid}/{check[1]}", "exec")

        case_dir = tmp_path / cid
        case_dir.mkdir()
        for rel, content in case["files"].items():
            target = case_dir / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content, encoding="utf-8")

        cmd = [sys.executable if part == "{python}" else part for part in check]
        proc = subprocess.run(cmd, cwd=case_dir, capture_output=True, text=True, timeout=15)
        assert "SyntaxError" not in proc.stderr, f"{cid} verifier SyntaxError:\n{proc.stderr}"
        if case.get("read_only"):
            assert proc.returncode == 0, f"{cid} read-only check failed:\n{proc.stderr}"
        else:
            assert proc.returncode != 0, f"{cid} check unexpectedly passed on initial fixture"


def test_resolve_eval_budget_scales_with_trials_and_honors_overrides(capsys: Any) -> None:
    single = resolve_eval_budget(num_cases=1, repeats=1)
    assert (single.max_calls, single.max_tokens, single.max_usd) == (200, 2_000_000, 5.0)

    full = resolve_eval_budget(num_cases=16, repeats=3)
    assert (full.max_calls, full.max_tokens, full.max_usd) == (1_920, 24_000_000, 48.0)

    explicit = resolve_eval_budget(
        num_cases=16, repeats=3, max_calls=500, max_tokens=5_000_000, budget_usd=12.5
    )
    assert (explicit.max_calls, explicit.max_tokens, explicit.max_usd) == (500, 5_000_000, 12.5)

    assert cli.main(["eval", "--dry-run", "--repeats", "3"]) == 0
    dry_full = json.loads(capsys.readouterr().out)
    assert dry_full["budget"] == {
        "max_calls": 1_920,
        "max_tokens": 24_000_000,
        "budget_usd": 48.0,
    }

    assert (
        cli.main(
            [
                "eval",
                "--dry-run",
                "--repeats",
                "3",
                "--max-calls",
                "777",
                "--max-tokens",
                "888888",
                "--budget-usd",
                "9.5",
            ]
        )
        == 0
    )
    dry_override = json.loads(capsys.readouterr().out)
    assert dry_override["budget"] == {
        "max_calls": 777,
        "max_tokens": 888_888,
        "budget_usd": 9.5,
    }


def test_eval_pinned_provider_disables_cross_provider_fallback(tmp_path: Path) -> None:
    from cambium.auth import derived_env_name

    primary_env = derived_env_name("primary")
    secondary_env = derived_env_name("secondary")
    repo = tmp_path / "repo"
    repo.mkdir()
    providers_path = tmp_path / "providers.json"
    providers_path.write_text(
        json.dumps(
            {
                "providers": [
                    {
                        "name": "primary",
                        "base_url": "http://127.0.0.1:1/v1",
                        "model": "m-primary",
                        "tier": "strong",
                        "api_key_env": primary_env,
                        "api_key": "k-primary",
                    },
                    {
                        "name": "secondary",
                        "base_url": "http://127.0.0.1:2/v1",
                        "model": "m-secondary",
                        "tier": "fast",
                        "api_key_env": secondary_env,
                        "api_key": "k-secondary",
                    },
                ]
            }
        ),
        encoding="utf-8",
    )
    config = oneshot.OneShotConfig(
        prompt="task",
        repo=repo,
        provider="primary",
        model="m-override",
        provider_config_path=providers_path,
        routing_state_path=tmp_path / "routing.json",
    )
    resolved, env = oneshot.resolve_provider(config, repo)
    # Normal oneshot keeps sibling fallback pool intact.
    assert set(resolved.authorized_providers) == {"primary", "secondary"}
    assert set(env) == {primary_env, secondary_env}

    # Strict eval pin restricts authorized_providers, env keys, and env to the pinned provider.
    narrowed, narrowed_env = benchmark._restrict_case_providers(
        resolved, env, {"id": "case-1"}, strict_pin=True
    )
    assert narrowed.authorized_providers == ("primary",)
    assert narrowed.provider_env_keys == (primary_env,)
    assert narrowed.model_candidates == ("m-override",)
    assert narrowed_env == {primary_env: "k-primary"}

    # Re-resolving narrowed config (as InteractiveSession.run_turn does) keeps the pin.
    re_resolved, re_env = oneshot.resolve_provider(narrowed, repo)
    assert re_resolved.authorized_providers == ("primary",)
    assert re_resolved.provider_env_keys == (primary_env,)
    assert re_env == {primary_env: "k-primary"}

    # Explicit case provider pool still wins when declared on a multi-provider case.
    pooled, pooled_env = benchmark._restrict_case_providers(
        resolved, env, {"id": "case-2", "providers": ["primary", "secondary"]}, strict_pin=True
    )
    assert set(pooled.authorized_providers) == {"primary", "secondary"}
    assert set(pooled_env) == {primary_env, secondary_env}


def test_cli_and_eval_reasoning_effort_override_end_to_end(
    tmp_path: Path, monkeypatch: Any, capsys: Any
) -> None:
    import pytest

    from cambium.auth import derived_env_name

    # CLI argument parsing accepts --reasoning-effort on both `run` and `eval`
    # and rejects blank values.
    parser = cli._build_parser()
    run_args = parser.parse_args(
        ["run", "fix it", "--provider", "zai", "--model", "glm-5.4", "--reasoning-effort", " low "]
    )
    assert run_args.reasoning_effort == "low"

    eval_args = parser.parse_args(
        [
            "eval",
            "--provider",
            "zai",
            "--model",
            "glm-5.4",
            "--reasoning-effort",
            "low",
            "--case",
            "bugfix-pricing",
            "--dry-run",
        ]
    )
    assert eval_args.reasoning_effort == "low"

    with pytest.raises(SystemExit):
        parser.parse_args(["eval", "--reasoning-effort", "   "])
    capsys.readouterr()

    # Dry-run JSON includes reasoning_effort.
    assert eval_harness.run_eval(eval_args) == 0
    dry = json.loads(capsys.readouterr().out)
    assert dry["provider"] == "zai"
    assert dry["model"] == "glm-5.4"
    assert dry["reasoning_effort"] == "low"

    # Non-dry run forwards reasoning_effort to run_case and records it in summary.json.
    seen_efforts: list[str | None] = []
    session_dir = tmp_path / "fake-session"
    session_dir.mkdir()

    def fake_run_case(*args: Any, **kwargs: Any) -> dict[str, Any]:
        seen_efforts.append(kwargs.get("reasoning_effort"))
        return {
            "passed": True,
            "score": 1.0,
            "elapsed_s": 1.2,
            "calls": 1,
            "session_dir": str(session_dir),
        }

    monkeypatch.setattr(eval_harness, "run_case", fake_run_case)
    run_out = tmp_path / "eval-out"
    live_args = parser.parse_args(
        [
            "eval",
            "--provider",
            "zai",
            "--model",
            "glm-5.4",
            "--reasoning-effort",
            "low",
            "--case",
            "bugfix-pricing",
            "--tag",
            "smoke",
            "--output",
            str(run_out),
        ]
    )
    assert eval_harness.run_eval(live_args) == 0
    assert seen_efforts == ["low"]
    summary = json.loads((run_out / "smoke" / "summary.json").read_text(encoding="utf-8"))
    assert summary["reasoning_effort"] == "low"

    # OneShotConfig -> resolve_provider -> build_plan propagates reasoning_effort
    # into fanout_config for both chat_completions and codex_responses providers.
    zai_env = derived_env_name("zai")
    repo = tmp_path / "repo"
    repo.mkdir()
    providers_path = tmp_path / "providers.json"
    providers_path.write_text(
        json.dumps(
            {
                "providers": [
                    {
                        "name": "zai",
                        "base_url": "http://127.0.0.1:8080/v1",
                        "model": "glm-5.3",
                        "tier": "strong",
                        "api_key_env": zai_env,
                        "api_key": "k-zai",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    config = oneshot.OneShotConfig(
        prompt="task",
        repo=repo,
        provider="zai",
        model="glm-5.4",
        reasoning_effort="  low  ",
        provider_config_path=providers_path,
        routing_state_path=tmp_path / "routing.json",
    )
    assert config.reasoning_effort == "low"
    resolved, _env = oneshot.resolve_provider(config, repo)
    assert resolved.fanout_config is not None
    assert resolved.fanout_config["reasoning_effort"] == "low"
    plan = oneshot.build_plan(resolved, repo, tmp_path / "sess")
    assert plan["tasks"][0]["fanout_config"]["reasoning_effort"] == "low"


