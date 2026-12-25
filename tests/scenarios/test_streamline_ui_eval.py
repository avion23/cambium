"""Targeted regression tests for Slice D (UI, CLI, Store, Observability & Eval)."""

from __future__ import annotations

import asyncio
import inspect
import io
import json
import os
import subprocess
from pathlib import Path
from typing import Any

import pytest

from cambium import (
    benchmark,
    branch_state,
    cli,
    doctor,
    eval_harness,
    interactive_state,
    observability,
    oneshot,
)
from cambium.event_replay import is_recoverable_merge_failure
from cambium.interactive import InteractiveSession
from cambium.store import EventStore
from cambium.ui import history, monitor, tui
from cambium.ui.activity import ActivityState
from cambium.ui.transcript import Transcript
from cambium.ui.tui_screen import LinearTimeline


def _init_git_repo(repo: Path) -> None:
    repo.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "-C", str(repo), "init", "-q", "-b", "main"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "Test"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "test@invalid"], check=True)
    (repo / "README.md").write_text("hello\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-qm", "init"], check=True)


# ---------------------------------------------------------------------------
# 1. Event-store streaming via iter_event_pages + session_event_stores
# ---------------------------------------------------------------------------


def test_eval_harness_inspect_session_streams_via_iter_event_pages(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = EventStore(tmp_path / ".cambium" / "events.db")
    try:
        for idx in range(5):
            store.append(
                {
                    "kind": "usage_event",
                    "task_id": "t1",
                    "monotonic_ms": 1000 + idx * 100,
                    "payload": {
                        "turn": idx + 1,
                        "provider": "zai",
                        "model": "glm",
                        "latency_s": 0.5,
                        "usage": {"input_tokens": 100, "cached_tokens": 40, "output_tokens": 20},
                    },
                }
            )
        store.append({"kind": "result", "task_id": "t1", "payload": {"status": "succeeded"}})
    finally:
        store.close()

    pages_seen = 0
    real_iter = eval_harness.iter_event_pages

    def counting_iter(path: Path, **kwargs: Any):
        nonlocal pages_seen
        for page in real_iter(path, page_size=2, **kwargs):
            pages_seen += 1
            yield page

    monkeypatch.setattr(eval_harness, "iter_event_pages", counting_iter)
    metrics = eval_harness.inspect_session(tmp_path)
    assert pages_seen == 3
    assert metrics["event_count"] == 6
    assert metrics["calls_total"] == 5
    assert metrics["input_tokens"] == 500
    assert metrics["cached_tokens"] == 200
    assert metrics["status"] == "succeeded"


def test_benchmark_build_report_row_folds_single_pass_iterator(tmp_path: Path) -> None:
    case = {
        "id": "stream-case",
        "split": "train",
        "required_tools": ["read_batch"],
        "required_children": 1,
        "required_parallel_children": 1,
    }
    raw_events = [
        {
            "kind": "tool_event",
            "task_id": "root",
            "payload": {"tool": "read_batch", "ok": True},
        },
        {
            "kind": "child_admitted",
            "task_id": "root",
            "payload": {"child_task_id": "c1", "parent_task_id": "root"},
        },
        {
            "kind": "context_fork",
            "task_id": "root",
            "payload": {
                "child_task_id": "c1",
                "resolved_context_mode": "exact",
                "resolved_placement": "same",
            },
        },
        {"kind": "run_task", "task_id": "c1", "generation": 1, "payload": {}},
        {
            "kind": "usage_event",
            "task_id": "c1",
            "payload": {
                "provider": "zai",
                "usage": {"input_tokens": 20, "output_tokens": 30, "cached_tokens": 12},
            },
        },
        {"kind": "child_result", "task_id": "root", "payload": {"child_task_id": "c1"}},
        {"kind": "worker_failed", "task_id": "c2", "payload": {"reason": "boom"}},
    ]

    # Single-use generator proves _build_report_row never re-iterates events.
    event_stream = (event for event in raw_events)
    budget = benchmark.ExperimentBudget(max_calls=10, max_tokens=1000, max_usd=1.0)
    tracker = benchmark._RolloutUsageTracker(budget)
    verification = benchmark._AcceptedVerification(
        accepted="head", changed=["a.py"], checked=True, diagnostic="", scope_ok=True
    )
    row = benchmark._build_report_row(
        case,
        tmp_path,
        "base",
        verification,
        event_stream,
        tracker,
        ["head"],
        ["done"],
        1.5,
        0,
        "",
    )
    assert row["passed"] is True
    assert row["children"] == 1
    assert row["peak_executing_children"] == 1
    assert row["output_tokens"] == 30
    assert row["cached_tokens"] == 12
    assert row["providers"] == ["zai"]
    assert row["child_policies"] == [
        {
            "child_task_id": "c1",
            "resolved_context_mode": "exact",
            "resolved_placement": "same",
        }
    ]
    assert "boom" in row["feedback"]


def test_benchmark_iter_session_events_streams_and_falls_back(tmp_path: Path) -> None:
    fallback = [{"kind": "log", "payload": {"message": "fallback"}}]
    assert list(benchmark._iter_session_events(tmp_path, fallback)) == fallback

    store = EventStore(tmp_path / "turn-0001" / ".cambium" / "events.db")
    try:
        store.append({"kind": "log", "payload": {"message": "durable"}})
    finally:
        store.close()
    replayed = list(benchmark._iter_session_events(tmp_path, fallback))
    assert len(replayed) == 1
    assert replayed[0]["payload"]["message"] == "durable"


def test_doctor_cache_report_uses_canonical_stores_jsonl_turn_subdir_and_busy_timeout(
    tmp_path: Path,
) -> None:
    # Verify busy_timeout on _connect_read_only.
    db_path = tmp_path / "turn-0002" / ".cambium" / "events.db"
    store = EventStore(db_path)
    try:
        store.append(
            {
                "kind": "usage_event",
                "task_id": "t",
                "payload": {
                    "provider": "zai",
                    "provider_cache_hit": True,
                    "usage": {"input_tokens": 100, "cached_tokens": 50},
                },
            }
        )
    finally:
        store.close()
    with doctor._connect_read_only(db_path) as conn:
        timeout = conn.execute("PRAGMA busy_timeout").fetchone()[0]
    assert timeout == 5000

    # Add a turn-10000 JSONL store (numerical order + JSONL format) and a symlinked store (ignored).
    turn10000_db = tmp_path / "turn-10000" / ".cambium" / "events.db"
    turn10000_db.parent.mkdir(parents=True)
    turn10000_db.write_text(
        json.dumps(
            {
                "seq": 1,
                "kind": "usage_event",
                "payload": {
                    "provider": "zai",
                    "provider_cache_hit": True,
                    "usage": {"input_tokens": 200, "cached_tokens": 100},
                },
            }
        )
        + "\n",
        encoding="utf-8",
    )
    bogus = tmp_path / "turn-bogus" / ".cambium"
    bogus.mkdir(parents=True)
    (bogus / "events.db").symlink_to(db_path)

    # Calling with a turn-NNNN subdirectory still scans the whole session cleanly.
    status, detail, providers = doctor._scan_cache_report(tmp_path / "turn-0002")
    assert status is doctor.Status.PASS
    assert "2 event database(s), 2 usage_event call(s)" in detail
    assert providers["zai"].calls == 2
    assert providers["zai"].input_token_total == 300
    assert providers["zai"].cached_token_total == 150


# ---------------------------------------------------------------------------
# 2. Canonical is_recoverable_merge_failure predicate & 7 consumers
# ---------------------------------------------------------------------------


def test_is_recoverable_merge_failure_predicate_and_consumers() -> None:
    recoverable_payload = {"internal": True, "recoverable": True, "reason": "post-commit cleanup"}
    external_payload = {"recoverable": True, "reason": "conflict"}
    nonrecoverable_payload = {"internal": True, "recoverable": False, "reason": "fatal"}

    assert is_recoverable_merge_failure("merge_failed", recoverable_payload) is True
    assert is_recoverable_merge_failure("merge_failed", external_payload) is False
    assert is_recoverable_merge_failure("merge_failed", nonrecoverable_payload) is False
    assert is_recoverable_merge_failure("merge_failed", {"internal": 1, "recoverable": 1}) is False
    assert is_recoverable_merge_failure("worker_failed", recoverable_payload) is False
    assert is_recoverable_merge_failure("merge_failed", None) is False

    # ui/activity.py: missing internal=True must mark ERROR; internal+recoverable stays active.
    act_rec = ActivityState(root_task_id="t1")
    act_rec.start(now=1.0)
    act_rec.observe_event(
        {"kind": "merge_failed", "task_id": "t1", "payload": recoverable_payload}, now=2.0
    )
    assert act_rec.active is True
    assert act_rec.state != "ERROR"

    act_ext = ActivityState(root_task_id="t1")
    act_ext.start(now=1.0)
    act_ext.observe_event(
        {"kind": "merge_failed", "task_id": "t1", "payload": external_payload}, now=2.0
    )
    assert act_ext.state == "ERROR"

    # ui/transcript.py: recoverable internal merge_failed must not emit "turn failed".
    tr = Transcript()
    tr.observe_event({"kind": "merge_failed", "task_id": "t1", "payload": recoverable_payload})
    assert all(entry.role != "error" for entry in tr.entries)
    tr.observe_event({"kind": "merge_failed", "task_id": "t1", "payload": external_payload})
    assert any(entry.role == "error" for entry in tr.entries)

    # ui/history.py: _ResponseLifecycleIndex ignores recoverable internal, blocks external.
    idx = history._ResponseLifecycleIndex()
    idx.observe(
        1,
        {
            "kind": "merge_failed",
            "task_id": "t1",
            "generation": 1,
            "request_id": "r1",
            "payload": recoverable_payload,
        },
    )
    assert idx.is_blocked(("t1", 1, "r1")) is False
    idx.observe(
        2,
        {
            "kind": "merge_failed",
            "task_id": "t1",
            "generation": 1,
            "request_id": "r1",
            "payload": external_payload,
        },
    )
    assert idx.is_blocked(("t1", 1, "r1")) is True

    # observability.py: keeps agent non-failed on recoverable internal, fails on external.
    obs = observability.ObservabilityState()
    obs.apply({"seq": 1, "kind": "run_task", "task_id": "t1", "generation": 1, "payload": {}})
    obs.apply(
        {
            "seq": 2,
            "kind": "merge_failed",
            "task_id": "t1",
            "generation": 1,
            "payload": recoverable_payload,
        }
    )
    assert obs.snapshot().agents[0].state != "failed"
    obs.apply(
        {
            "seq": 3,
            "kind": "merge_failed",
            "task_id": "t1",
            "generation": 1,
            "payload": external_payload,
        }
    )
    assert obs.snapshot().agents[0].state == "failed"

    # branch_state.py: keeps lifecycle active on recoverable internal, fails on external.
    bs_rec = branch_state.inspect_state(
        [
            {"seq": 1, "kind": "run_task", "task_id": "t1", "generation": 1, "payload": {}},
            {
                "seq": 2,
                "kind": "merge_failed",
                "task_id": "t1",
                "generation": 1,
                "payload": recoverable_payload,
            },
        ]
    )
    assert bs_rec.lifecycle is branch_state.Lifecycle.ACTIVE
    bs_ext = branch_state.reduce(
        bs_rec,
        {
            "seq": 3,
            "kind": "merge_failed",
            "task_id": "t1",
            "generation": 1,
            "payload": external_payload,
        },
    )
    assert bs_ext.lifecycle is branch_state.Lifecycle.FAILED


# ---------------------------------------------------------------------------
# 3. Memoized immutable checkpoint metrics in ObservabilityState.snapshot()
# ---------------------------------------------------------------------------


def test_observability_snapshot_memoizes_checkpoint_metrics(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ckpt_dir = tmp_path / ".cambium" / "checkpoints"
    ckpt_dir.mkdir(parents=True)
    ckpt = ckpt_dir / "ep1.json"

    calls = 0
    real_read = observability._read_checkpoint_context

    def counting_read(session_dir: Path | None, checkpoint_ref: str | None):
        nonlocal calls
        calls += 1
        return real_read(session_dir, checkpoint_ref)

    monkeypatch.setattr(observability, "_read_checkpoint_context", counting_read)

    state = observability.ObservabilityState()
    state.apply(
        {
            "seq": 1,
            "kind": "context_checkpoint",
            "task_id": "t1",
            "payload": {"checkpoint_ref": "ep1.json", "epoch": 1},
        }
    )

    # Missing file returns None and is NOT cached.
    snap_missing = state.snapshot(session_dir=tmp_path)
    assert snap_missing.context.stable_head_bytes == 0
    assert calls == 1

    # Once the immutable checkpoint exists, subsequent snapshots hit the cache.
    ckpt.write_text(
        json.dumps(
            {
                "provider_messages": [
                    {"role": "system", "content": "sys"},
                    {"role": "user", "content": "prompt"},
                    {"role": "user", "content": "raw tail"},
                ],
                "continuation_suffix": [],
            }
        ),
        encoding="utf-8",
    )
    snap1 = state.snapshot(session_dir=tmp_path)
    snap2 = state.snapshot(session_dir=tmp_path)
    snap3 = state.snapshot(session_dir=tmp_path)
    assert calls == 2
    assert snap1.context.stable_head_bytes > 0
    assert snap1.context == snap2.context == snap3.context


# ---------------------------------------------------------------------------
# 4. TUI unification, POSIX --quiet history preservation, guarded draws
# ---------------------------------------------------------------------------


def test_tui_legacy_retired_and_piped_run_tui_uses_interactive(tmp_path: Path) -> None:
    assert not hasattr(tui, "_run_legacy")
    assert not hasattr(tui, "_run_legacy_oneshot")

    sig = inspect.signature(LinearTimeline.draw)
    assert "input_label" not in sig.parameters
    assert "turn_active" not in sig.parameters

    repo = tmp_path / "repo"
    _init_git_repo(repo)
    out = io.StringIO()
    err = io.StringIO()
    rc = asyncio.run(
        tui.run_tui(
            oneshot.OneShotConfig(repo=repo, session_root=tmp_path / "sess"),
            input_stream=io.StringIO("/help\n/quit\n"),
            output_stream=out,
            error_stream=err,
            quiet=False,
        )
    )
    assert rc == 0
    assert "Commands:" in out.getvalue()
    assert "\x1b[" not in out.getvalue()


def test_tui_posix_quiet_loads_history_before_saving(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)

    events: list[str] = []

    class _FakeTty(io.StringIO):
        def isatty(self) -> bool:
            return True

    fake_in = _FakeTty("/quit\n")
    fake_out = _FakeTty()
    monkeypatch.setattr(tui.sys, "stdin", fake_in)
    monkeypatch.setattr(tui.sys, "stdout", fake_out)
    monkeypatch.setattr(tui.os, "name", "posix")
    monkeypatch.setattr(tui, "_bind_readline_paste_key", lambda: events.append("bind"))
    monkeypatch.setattr(tui, "_load_history", lambda _p: events.append("load"))
    monkeypatch.setattr(tui, "_save_history", lambda _p: events.append("save"))

    rc = asyncio.run(
        tui.run_tui(
            oneshot.OneShotConfig(repo=repo, session_root=tmp_path / "sess"),
            input_stream=fake_in,
            output_stream=fake_out,
            error_stream=io.StringIO(),
            quiet=True,
        )
    )
    assert rc == 0
    assert events == ["bind", "load", "save"]


def test_tui_guarded_draws_contain_render_errors(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)

    async def exercise() -> None:
        session = InteractiveSession(
            oneshot.OneShotConfig(repo=repo, session_root=tmp_path / "sess")
        )
        err = io.StringIO()
        runner = tui._InteractiveTuiRunner(
            oneshot.OneShotConfig(repo=repo, session_root=tmp_path / "sess"),
            session=session,
            transcript=Transcript(),
            billing_labels={},
            cumulative=tui.Cumulative(),
            last_snapshot=observability.ObservabilityState().snapshot(),
            source=io.StringIO("/quit\n"),
            out=io.StringIO(),
            err=err,
            quiet=False,
            max_workers=None,
        )

        def boom(*_args: Any, **_kwargs: Any) -> None:
            raise RuntimeError("broken renderer")

        runner.timeline.draw = boom  # type: ignore[method-assign]
        rc = await runner.run()
        assert rc == 0
        assert runner.live_render_enabled is False
        assert "live rendering disabled (RuntimeError)" in err.getvalue()

        # Re-enable and verify _draw_final also guards against draw failures.
        runner.live_render_enabled = True
        runner._draw_final(runner.last_snapshot)
        assert runner.live_render_enabled is False

    asyncio.run(exercise())


# ---------------------------------------------------------------------------
# 5. Canonical store discovery & narrowed catches
# ---------------------------------------------------------------------------


def test_monitor_and_interactive_state_ignore_symlinks_and_noncanonical_turns(
    tmp_path: Path,
) -> None:
    session = tmp_path / "sess"
    turn1 = session / "turn-0001" / ".cambium"
    turn1.mkdir(parents=True)
    db1 = turn1 / "events.db"
    store = EventStore(db1)
    try:
        store.append({"kind": "log", "payload": {"message": "ok"}})
    finally:
        store.close()

    # Non-canonical turn directory with a much newer mtime must be ignored.
    bogus_turn = session / "turn-extra" / ".cambium"
    bogus_turn.mkdir(parents=True)
    bogus_db = bogus_turn / "events.db"
    bogus_db.write_text("not-canonical\n", encoding="utf-8")
    os.utime(bogus_db, (db1.stat().st_atime + 10_000, db1.stat().st_mtime + 10_000))

    assert monitor.resolve_session(session) == session.resolve()
    assert interactive_state.durable_mtime(session) == db1.stat().st_mtime_ns

    # A directory with only a symlinked events.db is rejected by monitor.resolve_session.
    symlink_sess = tmp_path / "sym-sess"
    (symlink_sess / ".cambium").mkdir(parents=True)
    (symlink_sess / ".cambium" / "events.db").symlink_to(db1)
    with pytest.raises(ValueError, match="session event log is missing"):
        monitor.resolve_session(symlink_sess)


# ---------------------------------------------------------------------------
# 6. Branch state caps/linearization & CLI validators
# ---------------------------------------------------------------------------


def test_branch_state_caps_blockers_and_linearizes_tool_events() -> None:
    blocker_events = [
        {
            "seq": i,
            "kind": "worker_failed",
            "task_id": "root",
            "payload": {"reason": f"blocker-{i}"},
        }
        for i in range(1, 310)
    ]
    state = branch_state.inspect_state(blocker_events)
    assert len(state.control.blockers) == 256
    assert state.control.blockers[-1] == "blocker-309"

    # Truncated duplicate blocker must not be added twice.
    long_a = "x" * 512 + "A"
    long_b = "x" * 512 + "B"
    dedup = branch_state.inspect_state(
        [
            {"seq": 1, "kind": "worker_failed", "task_id": "root", "payload": {"reason": long_a}},
            {"seq": 2, "kind": "worker_failed", "task_id": "root", "payload": {"reason": long_b}},
        ]
    )
    assert dedup.control.blockers == ("x" * 512,)

    # inspect_state tool_events must match step-by-step reduce for root and children.
    mixed_events: list[dict[str, Any]] = [
        {"seq": 1, "kind": "task_assigned", "task_id": "root", "generation": 1, "payload": {}},
        {
            "seq": 2,
            "kind": "child_admitted",
            "task_id": "root",
            "payload": {"child_task_id": "child-1", "parent_task_id": "root"},
        },
    ]
    seq = 3
    for turn in range(1, 51):
        mixed_events.append(
            {
                "seq": seq,
                "kind": "tool_event",
                "task_id": "root",
                "generation": 1,
                "payload": {"tool": "read_batch", "turn": turn, "ok": True},
            }
        )
        seq += 1
        mixed_events.append(
            {
                "seq": seq,
                "kind": "tool_event",
                "task_id": "child-1",
                "generation": 1,
                "payload": {"tool": "repo_query", "turn": turn, "ok": True},
            }
        )
        seq += 1

    batched = branch_state.inspect_state(mixed_events)
    stepwise = branch_state.BranchState()
    for ev in mixed_events:
        stepwise = branch_state.reduce(stepwise, ev)
    assert batched == stepwise
    assert len(batched.tool_events) == 50
    assert len(batched.children[0].tool_events) == 50


@pytest.mark.parametrize("bad_value", ["nan", "inf", "-inf", "0", "-5"])
def test_cli_quota_observe_rejects_nonpositive_or_nonfinite_reset_in_s(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], bad_value: str
) -> None:
    db = tmp_path / "quota.db"
    rc = cli.main(["quota", "--db", str(db), "observe", "zai", "5h", f"--reset-in-s={bad_value}"])
    assert rc == 2
    assert "--reset-in-s must be positive" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("flag", "bad_value"),
    [
        ("--budget-usd", "nan"),
        ("--budget-usd", "0"),
        ("--max-wall-s", "inf"),
        ("--max-wall-s", "-1"),
        ("--max-evals", "0"),
        ("--max-calls", "0"),
        ("--max-tokens", "-10"),
        ("--max-turns", "0"),
        ("--max-workers", "0"),
    ],
)
def test_cli_optimize_rejects_invalid_numeric_flags(flag: str, bad_value: str) -> None:
    parser = cli._build_parser()
    with pytest.raises(SystemExit) as exc_info:
        parser.parse_args(["optimize", "prompts", flag, bad_value])
    assert exc_info.value.code == 2
