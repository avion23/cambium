"""Focused regression tests for Slice 6: accounting, CLI, reducers, UI, eval, and arch checks."""

from __future__ import annotations

import asyncio
import importlib.util
import io
import json
import math
import sqlite3
import sys
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from cambium import (
    benchmark,
    branch_history,
    branch_state,
    cli,
    doctor,
    eval_harness,
    observability,
    render,
    stats,
    textutil,
)
from cambium.diffundo import CallResult, ProviderTier
from cambium.lm import _CambiumLMMixin
from cambium.supervisor_plan import PlanResult, TaskResult
from cambium.ui.activity import ActivityState
from cambium.ui.history import response_summaries
from cambium.ui.terminal import TerminalInput
from cambium.ui.transcript import Transcript, _failure_summary
from cambium.ui.tui import _InteractiveTuiRunner
from cambium.ui.tui_screen import LinearTimeline, _split_display_cells

_CHECK_ARCH_PATH = Path(__file__).resolve().parents[2] / "scripts" / "check_architecture.py"


def _load_check_arch() -> Any:
    spec = importlib.util.spec_from_file_location("check_architecture_s6", _CHECK_ARCH_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _write_events(db_path: Path, events: list[dict[str, Any]]) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(db_path)) as conn:
        with conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS events ("
                "seq INTEGER PRIMARY KEY AUTOINCREMENT, "
                "kind TEXT NOT NULL, "
                "payload TEXT NOT NULL, "
                "ts TEXT, "
                "monotonic_ms INTEGER, "
                "task_id TEXT, "
                "worker_id TEXT, "
                "generation INTEGER, "
                "request_id TEXT)"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS event_store_state ("
                "id INTEGER PRIMARY KEY CHECK (id = 1), "
                "next_seq INTEGER NOT NULL)"
            )
            for idx, event in enumerate(events, 1):
                conn.execute(
                    "INSERT INTO events(seq, kind, payload, ts, monotonic_ms, task_id, "
                    "worker_id, generation, request_id) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        idx,
                        event["kind"],
                        json.dumps(event.get("payload", {})),
                        event.get("ts"),
                        event.get("monotonic_ms"),
                        event.get("task_id"),
                        event.get("worker_id"),
                        event.get("generation"),
                        event.get("request_id"),
                    ),
                )
            conn.execute(
                "INSERT OR REPLACE INTO event_store_state(id, next_seq) VALUES(1, ?)",
                (len(events) + 1,),
            )


# --------------------------------------------------------------------------- #
# 1. Accounting & statistics
# --------------------------------------------------------------------------- #


def test_stats_usage_breakdown_zero_write_and_reported_cached_preserved() -> None:
    # Inclusive payload with cache_creation_input_tokens: 0 must stay inclusive.
    inclusive = stats.usage_breakdown(
        {
            "prompt_tokens": 1000,
            "completion_tokens": 50,
            "prompt_tokens_details": {"cached_tokens": 800},
            "cache_creation_input_tokens": 0,
        }
    )
    assert inclusive.disjoint is False
    assert inclusive.total_input == 1000
    assert inclusive.cache_read == 800
    assert inclusive.uncached_input == 200

    # Disjoint payload (write > 0) with anthropic_read=None preserves reported_cached.
    disjoint = stats.usage_breakdown(
        {
            "input_tokens": 100,
            "output_tokens": 20,
            "cache_creation_input_tokens": 50,
            "prompt_tokens_details": {"cached_tokens": 30},
        }
    )
    assert disjoint.disjoint is True
    assert disjoint.cache_read == 30
    assert disjoint.cache_write == 50
    assert disjoint.total_input == 180


def test_stats_percentile_no_overflow_on_extreme_floats() -> None:
    result = stats.percentile([-1e308, 1e308], 0.5)
    assert math.isfinite(result)
    assert result == 0.0


def test_lm_normalized_usage_idempotent_and_nonfinite_cost_guarded() -> None:
    pytest.importorskip("dspy")
    raw = {
        "input_tokens": 50,
        "cache_read_input_tokens": 12_500,
        "cache_creation_input_tokens": 500,
        "output_tokens": 200,
    }
    once = _CambiumLMMixin._normalized_lm_usage(raw)
    assert once is not None
    assert "cache_read_input_tokens" not in once
    assert "cache_creation_input_tokens" not in once
    assert once["cached_tokens"] == 12_500
    assert once["cache_read_tokens"] == 12_500
    assert once["cache_write_tokens"] == 500
    assert once["input_tokens"] == 13_050

    twice = _CambiumLMMixin._normalized_lm_usage(once)
    assert twice == once
    b1 = stats.usage_breakdown(once)
    b2 = stats.usage_breakdown(twice)
    assert b1 == b2
    assert b1.total_input == 13_050
    assert b1.cache_read == 12_500

    res = CallResult(
        provider="anthropic",
        model="claude-sonnet-4-6",
        tier=ProviderTier.STRONG,
        content="ok",
        latency_s=0.1,
        usage=raw,
        estimated_cost_usd=float("nan"),
    )
    assert _CambiumLMMixin._response(res).cost is None


def test_observability_usage_suspension_compaction_fields_and_tool_error() -> None:
    state = observability.ObservabilityState()
    state.apply({"seq": 1, "kind": "task_assigned", "task_id": "root", "payload": {}})
    state.apply(
        {
            "seq": 2,
            "kind": "usage_event",
            "task_id": "root",
            "payload": {
                "usage": {
                    "input_tokens": 100,
                    "cache_read_input_tokens": 900,
                    "cache_creation_input_tokens": 50,
                    "output_tokens": 40,
                }
            },
        }
    )
    state.apply(
        {
            "seq": 3,
            "kind": "compaction_deferred",
            "task_id": "root",
            "payload": {"reason": "busy"},
        }
    )
    state.apply(
        {
            "seq": 4,
            "kind": "compaction_failed",
            "task_id": "root",
            "payload": {"reason": "parse error"},
        }
    )
    state.apply({"seq": 5, "kind": "k0_rollover", "task_id": "root", "payload": {}})
    state.apply(
        {
            "seq": 6,
            "kind": "context_fork_skipped",
            "task_id": "root",
            "payload": {"child_task_id": "child", "reason": "incompatible"},
        }
    )
    state.apply(
        {
            "seq": 7,
            "kind": "tool_event",
            "task_id": "root",
            "payload": {"tool": "run_shell", "ok": False, "error": "boom stderr"},
        }
    )
    state.apply({"seq": 8, "kind": "compaction_paused", "task_id": "root", "payload": {}})
    assert {a.task_id: a for a in state.snapshot().agents}["root"].state == "suspended"
    state.apply(
        {
            "seq": 9,
            "kind": "session_ended",
            "payload": {"session_status": "suspended", "results": {"root": "suspended"}},
        }
    )
    # Non-resume event must NOT flip session_status from suspended to running.
    state.apply({"seq": 10, "kind": "heartbeat", "task_id": "root", "payload": {}})
    snap = state.snapshot()
    assert snap.session_status == "suspended"
    assert snap.input_tokens == 1050
    assert snap.cached_tokens == 900
    assert snap.total_tokens == 1090
    assert snap.recent_events[6].detail == "boom stderr"

    agents = {a.task_id: a for a in snap.agents}
    assert agents["root"].compaction_deferrals == 1
    assert agents["root"].compaction_failures == 1
    assert agents["root"].k0_rollovers == 1
    assert agents["root"].context_fork_skipped == 1
    assert agents["root"].last_compaction_error is None
    assert agents["child"].fork_skipped is True
    assert snap.context.fork_skipped is False

    # Resume event DOES flip session_status back to running.
    state.apply({"seq": 11, "kind": "context_resume", "task_id": "root", "payload": {}})
    assert state.snapshot().session_status == "running"


def test_eval_harness_fallbacks_timed_rate_wall_validation_and_unmatched_cases(
    tmp_path: Path,
) -> None:
    s1 = tmp_path / "s1"
    _write_events(
        s1 / "turn-0001" / ".cambium" / "events.db",
        [
            {"kind": "task_assigned", "task_id": "t1", "monotonic_ms": 0, "payload": {}},
            {
                "kind": "usage_event",
                "task_id": "t1",
                "monotonic_ms": 100,
                "payload": {
                    "call_kind": "agent",
                    "provider": "b",
                    "fell_back_from": "a",
                    "latency_s": 2.0,
                    "usage": {"input_tokens": 10, "output_tokens": 100},
                },
            },
            # Summary call without fell_back_from must NOT clear agent fallback.
            {
                "kind": "usage_event",
                "task_id": "t1",
                "monotonic_ms": 150,
                "payload": {
                    "call_kind": "summary",
                    "provider": "a",
                    "usage": {"input_tokens": 10, "output_tokens": 500},
                },
            },
            # Same agent fallback remains active -> no double count.
            {
                "kind": "usage_event",
                "task_id": "t1",
                "monotonic_ms": 200,
                "payload": {
                    "call_kind": "agent",
                    "provider": "b",
                    "fell_back_from": "a",
                    "usage": {"input_tokens": 10, "output_tokens": 500},
                },
            },
            {
                "kind": "result",
                "task_id": "t1",
                "monotonic_ms": 300,
                "payload": {"status": "succeeded"},
            },
        ],
    )
    # Second store resets active_fallbacks -> same transition counts again.
    _write_events(
        s1 / "turn-0002" / ".cambium" / "events.db",
        [
            {
                "kind": "usage_event",
                "task_id": "t1",
                "monotonic_ms": 0,
                "payload": {
                    "call_kind": "agent",
                    "provider": "b",
                    "fell_back_from": "a",
                    "usage": {"input_tokens": 10, "output_tokens": 10},
                },
            },
            {
                "kind": "result",
                "task_id": "t1",
                "monotonic_ms": 50,
                "payload": {"status": "succeeded"},
            },
        ],
    )
    metrics = eval_harness.inspect_session(s1)
    assert metrics["fallbacks"] == 2
    assert metrics["output_tokens_per_s"] == pytest.approx(100 / 2.0)

    # _build_eval_trial preserves explicit 0.0 / 0 instead of falling back.
    zero_dir = tmp_path / "empty_zero"
    zero_dir.mkdir()
    trial = eval_harness._build_eval_trial(
        1,
        {"session_dir": str(zero_dir), "passed": True, "score": 1.0, "elapsed_s": 9.0, "calls": 5},
    )
    assert trial["wall_s"] == 0.0
    assert trial["calls"] == 0

    # Non-finite max_wall_s rejected.
    suite = tmp_path / "suite.jsonl"
    suite.write_text(
        json.dumps({"id": "c1", "split": "train", "task": "x", "check": ["true"]}) + "\n",
        encoding="utf-8",
    )
    args = SimpleNamespace(
        suite=suite,
        case=["c1"],
        category=[],
        repeats=1,
        concurrency=1,
        provider=None,
        model=None,
        reasoning_effort=None,
        output=tmp_path / "evals",
        tag="t",
        max_calls=None,
        max_tokens=None,
        budget_usd=None,
        dry_run=False,
        max_turns=5,
        max_wall_s=float("nan"),
        max_workers=1,
    )
    with pytest.raises(ValueError, match="max-wall-s"):
        eval_harness.run_eval(args)

    # _bootstrap_case_median_ci guards n_cases < 3 and zero-baseline samples.
    assert eval_harness._bootstrap_case_median_ci([((100.0,), (50.0,)), ((200.0,), (100.0,))]) == (
        None,
        None,
    )
    assert eval_harness._bootstrap_case_median_ci(
        [((0.0,), (10.0,)), ((0.0,), (20.0,)), ((0.0,), (30.0,))]
    ) == (None, None)

    # compare_runs reports base_only_cases / cand_only_cases and labels macro/micro.
    base_json = tmp_path / "base.json"
    cand_json = tmp_path / "cand.json"
    base_json.write_text(
        json.dumps(
            {
                "tag": "b",
                "cases": {
                    "shared": {"passed": 1, "total": 1, "median_effective_tokens_d": 100.0},
                    "only-b": {"passed": 1, "total": 1, "median_effective_tokens_d": 100.0},
                },
            }
        )
    )
    cand_json.write_text(
        json.dumps(
            {
                "tag": "c",
                "cases": {
                    "shared": {"passed": 1, "total": 1, "median_effective_tokens_d": 80.0},
                    "only-c": {"passed": 1, "total": 1, "median_effective_tokens_d": 80.0},
                },
            }
        )
    )
    report = eval_harness.compare_runs(base_json, cand_json)
    assert report["base_only_cases"] == ["only-b"]
    assert report["cand_only_cases"] == ["only-c"]
    formatted = eval_harness.format_comparison(report)
    assert "macro=" in formatted and "micro=" in formatted


def test_benchmark_budget_validation_trace_summary_and_doctor_stores(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for bad in (float("nan"), float("inf"), -1.0, True):
        with pytest.raises(ValueError, match="max_usd"):
            benchmark.ExperimentBudget(max_calls=1, max_tokens=1, max_usd=bad)  # type: ignore[arg-type]

    summary = benchmark._fold_trace_events(
        [
            {
                "kind": "usage_event",
                "task_id": None,
                "payload": {
                    "provider": None,
                    "usage": {
                        "input_tokens": 10,
                        "cache_read_input_tokens": 90,
                        "output_tokens": 5,
                    },
                },
            }
        ]
    )
    assert summary.task_providers == {"unknown": {"unknown"}}
    assert summary.cached_tokens == 90

    # doctor.check_event_store scans multi-turn stores.
    sess = tmp_path / "sess"
    _write_events(sess / "turn-0001" / ".cambium" / "events.db", [{"kind": "heartbeat"}])
    _write_events(sess / "turn-0002" / ".cambium" / "events.db", [{"kind": "heartbeat"}])
    status, detail = doctor.check_event_store(sess)
    assert status is doctor.Status.PASS
    assert "2 event database(s)" in detail and "2 events" in detail

    # doctor.check_provider_env calls oneshot.routing_state_path.
    called = False
    from cambium import oneshot

    def fake_routing_path(_cfg: Any, _repo: Path) -> Path:
        nonlocal called
        called = True
        return tmp_path / "missing-routing.json"

    monkeypatch.setattr(oneshot, "routing_state_path", fake_routing_path)
    doctor.check_provider_env(tmp_path)
    assert called is True


# --------------------------------------------------------------------------- #
# 2. CLI & result rendering
# --------------------------------------------------------------------------- #


def test_cli_json_payload_last_succeeded_merge_sha_and_filters_dynamic_child(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    t1 = TaskResult(
        task_id="a", status="succeeded", exit_code=0, merge_sha="11111111", summary="ok a"
    )
    t2 = TaskResult(
        task_id="b", status="failed", exit_code=1, merge_sha="22222222", summary="fail b"
    )
    t3 = TaskResult(
        task_id="c", status="succeeded", exit_code=0, merge_sha="33333333", summary="ok c"
    )
    child = TaskResult(
        task_id="dyn",
        status="succeeded",
        exit_code=0,
        merge_sha="99999999",
        summary="child summary",
        is_dynamic_child=True,
    )
    result = PlanResult(results=(t1, t2, t3, child))
    payload = cli._run_json_payload(result, None)
    assert payload["accepted_commit"] == "33333333"
    assert payload["summary"] == "ok a\n\nfail b\n\nok c"
    assert response_summaries(result) == "ok a\n\nfail b\n\nok c"

    rendered = render.render_text_result(result)
    assert "plan=tasks:3" in rendered
    assert "child summary" not in rendered

    # Resume emits fallback warning when planned task had assigned_provider.
    sess = tmp_path / "resume_sess"
    sess.mkdir()
    (sess / "plan.json").write_text(
        json.dumps({"tasks": [{"task_id": "a", "assigned_provider": "zai"}]})
    )
    from cambium import supervisor

    async def fake_run_plan(*_a: Any, **_kw: Any) -> PlanResult:
        return PlanResult(
            results=(
                TaskResult(
                    task_id="a",
                    status="succeeded",
                    exit_code=0,
                    summary="done",
                    provider="codex",
                    fell_back_from="zai",
                ),
            )
        )

    monkeypatch.setattr(supervisor, "run_plan", fake_run_plan)
    rc = cli._run_session_resume(
        SimpleNamespace(session_dir=None, session_id=str(sess), json=False)
    )
    assert rc == 0
    captured = capsys.readouterr()
    assert "WARNING: pinned provider 'zai' fell back to 'codex'" in captured.err


# --------------------------------------------------------------------------- #
# 3. Reducers, Terminal UI & check_architecture.py
# --------------------------------------------------------------------------- #


def test_branch_state_and_history_fixes(tmp_path: Path) -> None:
    state = branch_state.inspect_state(
        [
            {"seq": 1, "kind": "task_assigned", "task_id": "root", "payload": {}},
            {"seq": 2, "kind": "task_suspended", "task_id": "root", "payload": {}},
            {"seq": 3, "kind": "k0_rollover", "task_id": "root", "payload": {}},
            {
                "seq": 4,
                "kind": "merge_failed",
                "task_id": "root",
                "payload": {"reason": "observer hiccup", "internal": True, "recoverable": True},
            },
            {
                "seq": 5,
                "kind": "tool_event",
                "task_id": "root",
                "payload": {"tool": "run_shell", "ok": False, "error": "exit 1"},
            },
        ]
    )
    assert state.lifecycle is branch_state.Lifecycle.ACTIVE
    assert state.unknown_events == 0
    assert state.control.blockers == ()
    assert state.tool_events[0].error == "exit 1"
    roundtripped = branch_state.BranchState.from_json(state.to_json())
    assert roundtripped.tool_events[0].error == "exit 1"

    sess = tmp_path / "bh"
    _write_events(
        sess / ".cambium" / "events.db",
        [
            {
                "kind": "child_admitted",
                "task_id": "root",
                "payload": {"child_task_id": "c1", "parent_task_id": "root"},
            },
            {
                "kind": "child_result",
                "task_id": "root",
                "payload": {"child_task_id": "c1", "status": "succeeded"},
            },
            {"kind": "task_suspended", "task_id": "root", "payload": {}},
            {
                "kind": "tool_event",
                "task_id": "root",
                "payload": {"tool": "run_shell", "ok": False, "error": "bad flag"},
            },
        ],
    )
    branches_out = branch_history.query_branch_history(sess, {"action": "branches"})
    assert "c1" in branches_out and "status=succeeded" in branches_out
    assert "root" in branches_out and "status=suspended" in branches_out
    tools_out = branch_history.query_branch_history(sess, {"action": "tools"})
    assert "error=bad flag" in tools_out


def test_textutil_strips_dcs_sos_pm_apc_control_strings() -> None:
    payload = (
        "a\x1bP1$rpayload\x1b\\b\x1bXsos\x1b\\c\x1b^pm\x1b\\d\x1b_apc\x1b\\e"
        "\x90dcs8\x9cf\x98sos8\x9cg\x9epm8\x9ch\x9fapc8\x9ci"
    )
    assert textutil.sanitize_terminal_text(payload) == "abcdefghi"


def test_transcript_activity_tui_screen_and_terminal_fixes(tmp_path: Path) -> None:
    # Free-form markdown mentioning status=failed must NOT be hijacked.
    assert _failure_summary("I investigated why status=failed occurred.\nMore details.") is None
    assert _failure_summary("status=failed exit=1 reason='boom'") == (None, "boom")

    # Truncated assistant stream dropped when final text is supplied.
    tr = Transcript(max_entries=16)
    tr.observe_event(
        {
            "kind": "assistant_delta",
            "payload": {"text": "x" * 20_000, "append": False},
        }
    )
    assert tr._stream_truncated is True
    tr.finish_stream("final answer")
    assistant_entries = [e.text for e in tr.entries if e.role == "assistant"]
    assert assistant_entries == ["final answer"]

    # Activity ignores non-root tool events, handles error as tool-end and suspension/resume.
    act = ActivityState(root_task_id="root")
    act.start(now=0.0)
    act.observe_event(
        {"kind": "tool_started", "task_id": "child", "payload": {"tool": "edit_file"}},
        now=1.0,
    )
    assert not act._tools
    act.observe_event(
        {"kind": "tool_started", "task_id": "root", "payload": {"tool": "run_shell"}},
        now=1.0,
    )
    assert act._tools
    act.observe_event(
        {
            "kind": "tool_event",
            "task_id": "root",
            "payload": {"tool": "run_shell", "error": "boom"},
        },
        now=2.0,
    )
    assert not act._tools
    act.observe_event({"kind": "compaction_paused", "task_id": "root", "payload": {}}, now=3.0)
    assert act.state == "SUSPENDED"
    act.observe_event({"kind": "context_resume", "task_id": "root", "payload": {}}, now=4.0)
    assert act.state == "WAITING"

    # _split_display_cells avoids orphan ANSI-only line.
    pieces = _split_display_cells("abcdef\x1b[0m", 3)
    assert pieces == ["abc", "def\x1b[0m"]

    # LinearTimeline defers force=True resize while input owns line, clamps narrow label.
    stream = io.StringIO()
    tl = LinearTimeline(stream, enabled=True)
    tl._last_size = type(tl._last_size)((5, 20))
    tl.move_to_input(label="very-long-label", native=True)
    tl._input_owner = -1  # simulate readline owned by another thread
    tl.draw(
        observability.ObservabilityState().snapshot(),
        tr,
        session_description="s",
        branch_line="b",
        cumulative_line="c",
        force=True,
    )
    assert tl.has_pending_draw is True

    # TerminalInput._consume_escape_sequence discards OSC/DCS and times out incomplete CSI.
    scheduled: list[str] = []
    fake_input = object.__new__(TerminalInput)
    fake_input.pending = "\x1b]0;title\x07\x1bPdcs\x1b\\x"
    fake_input._schedule_escape_timer = lambda: scheduled.append("timer")  # type: ignore[method-assign]
    need_more, key = fake_input._consume_escape_sequence()
    assert (need_more, key) == (False, None)
    need_more, key = fake_input._consume_escape_sequence()
    assert (need_more, key) == (False, None)
    assert fake_input.pending == "x"
    fake_input.pending = "\x1b[3"
    need_more, key = fake_input._consume_escape_sequence()
    assert (need_more, key) == (True, None)
    assert scheduled == ["timer"]

    # _InteractiveTuiRunner closes editor even if _close_input_reader raises CancelledError.
    closed: list[str] = []
    runner = object.__new__(_InteractiveTuiRunner)
    runner.loop = asyncio.new_event_loop()
    runner.timeline_stream = io.StringIO()
    runner.timeline = LinearTimeline(io.StringIO(), enabled=False)
    runner.native_input = False
    runner._use_posix_editor = False
    runner.history_path = tmp_path / "hist"
    runner.live_render_enabled = False
    runner.editor = SimpleNamespace(close=lambda: closed.append("editor"))

    async def boom_close() -> None:
        raise asyncio.CancelledError

    runner._announce_start = lambda: None  # type: ignore[method-assign]
    runner._draw_guarded_timeline = lambda *_a, **_kw: None  # type: ignore[method-assign]
    runner._next_prompt = lambda: asyncio.sleep(0, result=None)  # type: ignore[method-assign]
    runner._close_input_reader = boom_close  # type: ignore[method-assign]
    try:
        with pytest.raises(asyncio.CancelledError):
            runner.loop.run_until_complete(runner.run())
    finally:
        runner.loop.close()
    assert closed == ["editor"]


def test_check_architecture_catches_aliases_semicolons_shadows_and_subpackages(
    tmp_path: Path,
) -> None:
    ca = _load_check_arch()
    src = tmp_path / "src" / "cambium"
    nested = src / "subpkg"
    nested.mkdir(parents=True)
    (src / "__init__.py").write_text("", encoding="utf-8")
    (src / "ui").mkdir()
    (src / "ui" / "__init__.py").write_text("", encoding="utf-8")
    (src / "ui" / "view.py").write_text("", encoding="utf-8")
    (src / "a.py").write_text(
        "from importlib import import_module as im\n"
        "def f(name):\n"
        "    im('cambium.ui.view')\n"
        "    im(name)\n",
        encoding="utf-8",
    )
    (src / "b.py").write_text("x = 1; import cambium.ui.view\n", encoding="utf-8")
    (src / "c.py").write_text("TYPE_CHECKING = True\n", encoding="utf-8")
    (nested / "__init__.py").write_text("", encoding="utf-8")
    (nested / "deep.py").write_text("import dspy\n", encoding="utf-8")

    errors = ca.check(tmp_path, docs=False, runtime=False)
    joined = "\n".join(errors)
    assert "a.py:3: headless core imports cambium.ui" in joined
    assert "a.py:4: non-literal dynamic import target" in joined
    assert "b.py:1: headless core imports cambium.ui" in joined
    assert "c.py:1: TYPE_CHECKING assignment shadows typing.TYPE_CHECKING" in joined
    assert "subpkg/deep.py:1: headless core imports dspy" in joined
