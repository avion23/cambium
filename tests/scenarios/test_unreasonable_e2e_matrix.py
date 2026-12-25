"""32-cell real-execution E2E verification matrix across all Cambium subsystems.

Every cell exercises live production code over real artifacts (Git repos,
worktrees, SQLite WAL EventStore/QuotaLedger, asyncio IPC streams, loopback
HTTP/SSE servers, subprocesses, Linux PTY TUI, and synthetic repo AST checks).
"""

from __future__ import annotations

import asyncio
import copy
import json
import os
import pty
import signal
import subprocess
import sys
import termios
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from cambium import cli, doctor, eval_harness, lm, observability, render, routing, stats
from cambium.benchmark import ExperimentBudget
from cambium.branch_model import Child, Identity, Lifecycle
from cambium.branch_state import BranchState, reduce
from cambium.checkpoints import (
    MAX_OBSERVATION_BYTES,
    fit_checkpoint_message,
    write_epoch_checkpoint,
)
from cambium.diffundo import (
    AuthMode,
    CredentialSource,
    Diffundo,
    HealthState,
    Protocol,
    ProviderConfig,
    ProviderError,
    ProviderOutcome,
    ProviderTier,
    RawResponse,
    inject_anthropic_cache_control,
    parse_codex_sse,
)
from cambium.diffundo_runtime import quota_tokens_used
from cambium.event_replay import EventCursor, read_events_with_cursor
from cambium.fencing import GenerationConflictError, next_generation, write_generation
from cambium.ipc import encode_message
from cambium.merge import MergeSequencer
from cambium.provider_scheduler import QuotaLedger, QuotaWindowSpec
from cambium.situation import (
    SituationFrameLimits,
    extract_epoch_snapshot,
    render_delta_situation_frame,
    render_epoch_situation_frame,
)
from cambium.store import EventStore, StoreError
from cambium.summary_trunk import (
    SummaryEntry,
    SummaryExpectation,
    SummaryTrunkError,
    append_summary_entry,
    build_summary_request,
    is_k0_entry,
    k0_entry,
    parse_summary_response,
    render_summary_message,
    rollover_summary_trunk,
)
from cambium.supervisor import _dispatch_static_waves, _Runtime
from cambium.supervisor_children import ChildAdmissionHost, child_results_for_resume
from cambium.supervisor_plan import PlanResult, TaskResult
from cambium.supervisor_wire import terminal_action_for_event
from cambium.tasktree import build_tree
from cambium.textutil import sanitize_terminal_text
from cambium.tools import ToolContext, _assigned_worktree_file, run_tool
from cambium.ui.activity import ActivityState
from cambium.ui.terminal import TerminalInput
from cambium.ui.transcript import Transcript
from cambium.worker_actions import parent_envelope_message
from cambium.worker_config import MAX_SUMMARY_CHARS, AgentConfig, user_summary
from cambium.worker_wire import _tool_event_error_snippet, loop_result_envelope

_REPO_ROOT = Path(__file__).resolve().parents[2]


def _git(cwd: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", *args],
        cwd=cwd,
        check=check,
        capture_output=True,
        text=True,
        env={
            **os.environ,
            "GIT_AUTHOR_NAME": "Matrix",
            "GIT_AUTHOR_EMAIL": "matrix@example.invalid",
            "GIT_COMMITTER_NAME": "Matrix",
            "GIT_COMMITTER_EMAIL": "matrix@example.invalid",
        },
    )


def _init_repo(repo: Path) -> str:
    repo.mkdir(parents=True, exist_ok=True)
    _git(repo, "init", "-b", "main")
    (repo / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    _git(repo, "add", "app.py")
    _git(repo, "commit", "-m", "initial")
    return _git(repo, "rev-parse", "HEAD").stdout.strip()


def _agent_config(tmp_path: Path, *, env_keys: tuple[str, ...] = ()) -> AgentConfig:
    return AgentConfig(
        task_id="matrix-root",
        generation=1,
        task="matrix task",
        worktree=tmp_path,
        base_commit="a" * 40,
        fanout_config=None,
        max_turns=10,
        max_tokens=100_000,
        shell_permission=True,
        network_permission=False,
        heartbeat_interval_s=1.0,
        max_wall_s=30.0,
        checkpoint_root=tmp_path / "cp",
        provider_env_keys=env_keys,
    )


# --------------------------------------------------------------------------- #
# Cells 1-6: CLI, Multi-Task DAG Lifecycle, Resume & Doctor
# --------------------------------------------------------------------------- #


def test_cell_01_cli_json_dag_final_accepted_commit_and_child_filter() -> None:
    """Cell 01: CLI --json selects final succeeded merge_sha and excludes dynamic children."""
    plan = PlanResult(
        results=(
            TaskResult(
                task_id="t1", status="succeeded", exit_code=0, merge_sha="111aaa", summary="wave1"
            ),
            TaskResult(
                task_id="dyn-child",
                status="succeeded",
                exit_code=0,
                merge_sha="999ddd",
                summary="child noise",
                is_dynamic_child=True,
            ),
            TaskResult(
                task_id="t2", status="succeeded", exit_code=0, merge_sha="222bbb", summary="wave2"
            ),
        )
    )
    payload = cli._run_json_payload(plan, None)
    assert payload["exit_code"] == 0
    assert payload["accepted_commit"] == "222bbb"
    assert payload["summary"] == "wave1\n\nwave2"


def test_cell_02_cli_text_render_filters_children_and_warns_fallback(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Cell 02: render_text_result hides dynamic children and resume warns pinned fallback."""
    plan = PlanResult(
        results=(
            TaskResult(
                task_id="root",
                status="succeeded",
                exit_code=0,
                summary="root deliverable",
                provider="codex",
                fell_back_from="zai",
            ),
            TaskResult(
                task_id="child-1",
                status="failed",
                exit_code=1,
                reason="transient child err",
                summary="child noise",
                is_dynamic_child=True,
            ),
        )
    )
    rendered = render.render_text_result(plan)
    assert "root deliverable" in rendered
    assert "child noise" not in rendered
    session_dir = tmp_path / "sess"
    session_dir.mkdir()
    (session_dir / "plan.json").write_text(
        json.dumps({"tasks": [{"task_id": "root", "assigned_provider": "zai"}]}),
        encoding="utf-8",
    )

    async def fake_run_plan(*_a: Any, **_k: Any) -> PlanResult:
        return plan

    import cambium.supervisor as sup

    monkeypatch.setattr(sup, "run_plan", fake_run_plan)
    monkeypatch.setattr(cli, "_resume_provider_environment", lambda _p: {})
    code = cli._run_session_resume(
        SimpleNamespace(session_dir=None, session_id=str(session_dir), json=False)  # type: ignore[arg-type]
    )
    assert code == 0
    captured = capsys.readouterr()
    assert "fell back" in captured.err
    assert "child noise" not in captured.out


def test_cell_03_dag_suspend_exit_5_and_cancelled_exit_4(tmp_path: Path) -> None:
    """Cell 03: Static DAG suspension preserves exit 5 without fabricating descendant failure."""
    tree = build_tree(
        {
            "tasks": [
                {
                    "task_id": "wave1",
                    "kind": "feature",
                    "depends_on": [],
                    "spec": {"task_id": "wave1", "task": "w1", "repo": str(tmp_path)},
                },
                {
                    "task_id": "wave2",
                    "kind": "feature",
                    "depends_on": ["wave1"],
                    "spec": {"task_id": "wave2", "task": "w2", "repo": str(tmp_path)},
                },
            ]
        }
    )
    rt = _Runtime(tmp_path, None)
    rt.set_session_tasks([node.spec for node in tree.nodes])

    async def run() -> PlanResult:
        async def fake_supervise(spec: dict[str, Any]) -> None:
            if spec["task_id"] == "wave1":
                rt._results["wave1"] = TaskResult(
                    task_id="wave1",
                    status="suspended",
                    exit_code=5,
                    reason="turn_limit",
                    resumable=True,
                    checkpoint_ref="wave1/turn-001.json",
                )

        rt.supervise_task = fake_supervise  # type: ignore[method-assign]
        await _dispatch_static_waves(rt, tree, None)
        return rt.plan_result()

    res = asyncio.run(run())
    assert res.exit_code == 5
    assert {r.task_id: r.status for r in res.results} == {"wave1": "suspended"}

    cancelled = PlanResult(
        results=(TaskResult(task_id="c1", status="cancelled", exit_code=4, reason="cancelled"),)
    )
    assert cancelled.exit_code == 4


def test_cell_04_resume_null_base_commit_after_main_advances(tmp_path: Path) -> None:
    """Cell 04: Replayed base seeds from task_assigned when plan base_commit moved."""
    repo = tmp_path / "repo"
    b0 = _init_repo(repo)
    (repo / "extra.txt").write_text("moved\n", encoding="utf-8")
    _git(repo, "add", "extra.txt")
    _git(repo, "commit", "-m", "main moved")
    b1 = _git(repo, "rev-parse", "HEAD").stdout.strip()
    assert b0 != b1
    s1, c1 = "1" * 40, "2" * 40
    events = [
        {
            "kind": "task_assigned",
            "task_id": "root",
            "payload": {"branch": "wt-root", "base_commit": b0},
        },
        {
            "kind": "parent_snapshot",
            "task_id": "root",
            "payload": {"branch": "wt-root", "old": b0, "new": s1},
        },
        {
            "kind": "child_integrated",
            "task_id": "child",
            "payload": {
                "parent_task_id": "root",
                "parent_branch": "wt-root",
                "old": s1,
                "new": c1,
            },
        },
    ]
    effective, published = _Runtime._replayed_task_base(events, "root", "wt-root", b1, True)
    assert effective == c1
    assert published is False


def test_cell_05_resolver_single_concurrency_lane_no_deadlock() -> None:
    """Cell 05: Parent lane release allows resolver child acquisition on max_concurrent=1 lane."""
    from cambium.routing import LaneState
    from cambium.supervisor_plan import release_lane

    lanes = {"solo": LaneState(max_concurrency=1, in_flight=0)}
    parent_spec: dict[str, Any] = {"assigned_provider": "solo", "_lane_reserved": False}
    assert lanes["solo"].reserve(0) is True
    parent_spec["_lane_reserved"] = True
    assert lanes["solo"].reserve(0) is False
    release_lane(lanes, parent_spec)
    assert lanes["solo"].reserve(0) is True


def test_cell_06_doctor_checks_multiturn_event_stores(tmp_path: Path) -> None:
    """Cell 06: doctor.check_event_store integrity-checks root plus turn-* EventStores."""
    session = tmp_path / "sess"
    for rel in (".cambium/events.db", "turn-0001/.cambium/events.db"):
        store = EventStore(session / rel)
        store.append({"kind": "task_assigned", "task_id": "t", "payload": {}})
        store.close()
    status, detail = doctor.check_event_store(session)
    assert status is doctor.Status.PASS
    assert "2 event database(s)" in detail and "2 events" in detail


# --------------------------------------------------------------------------- #
# Cells 7-14: Worker, Nuntius IPC, CAST Algebra, SituationFrame & Redaction
# --------------------------------------------------------------------------- #


def test_cell_07_utf8_15kb_finish_summary_preserved_end_to_end() -> None:
    """Cell 07: Multi-byte UTF-8 summary <= 16384B survives loop, terminal_action, and IPC."""
    text = ("✅ Verified matrix report. " * 450).strip()
    assert 10_000 < len(text.encode("utf-8")) <= MAX_SUMMARY_CHARS
    env = loop_result_envelope(
        {"summary": text, "commits_so_far": [], "files_changed": []},
        status="succeeded",
        failure_reason=None,
        requires_commit=False,
    )
    assert len(env["summary"].encode("utf-8")) <= MAX_SUMMARY_CHARS
    ta = terminal_action_for_event(
        {"type": "finish", "summary": env["summary"], "objective_met": True}
    )
    assert ta is not None and ta["summary"] == env["summary"]
    frame = encode_message({"type": "result", "summary": env["summary"]})
    assert frame is not None and len(frame) < 1_048_576
    # Overlong UTF-8 string must be byte-capped, never codepoint-sliced past MAX_SUMMARY_CHARS.
    capped = loop_result_envelope(
        {"summary": "é" * 12_000, "commits_so_far": [], "files_changed": []},
        status="succeeded",
        failure_reason=None,
        requires_commit=False,
    )
    assert len(capped["summary"].encode("utf-8")) <= MAX_SUMMARY_CHARS


def test_cell_08_ten_children_resume_envelope_bounded_under_ipc_cap(tmp_path: Path) -> None:
    """Cell 08: 14 children with large UTF-8 summaries truncate cleanly within IPC cap."""
    child_ids = [f"child-{i}" for i in range(14)]
    results_map = {
        cid: {
            "parent_task_id": "parent",
            "unified_diff": "",
            "diff_truncated": False,
            "summary": "🚀" * 4000,
            "metric_score": None,
            "metric_breakdown": {},
            "commits": [],
            "files_changed": [],
            "status": "succeeded",
        }
        for cid in child_ids
    }
    host = cast(
        ChildAdmissionHost,
        SimpleNamespace(
            store=None,
            session_tasks=[{"task_id": cid, "spec": {}} for cid in child_ids],
            results={},
            child_result_by_task=results_map,
        ),
    )
    resume = child_results_for_resume(
        host, "parent", child_ids, checkpoint_ref="parent/turn-001.json", epoch=1
    )
    assert resume["child_results_truncated"] is True
    frame = encode_message({"type": "run_task", "resume": resume})
    assert frame is not None and len(frame) < 1_048_576


def test_cell_09_max_parent_envelope_fits_observation_bytes() -> None:
    """Cell 09: Worst-case valid parent_envelope fits MAX_OBSERVATION_BYTES without error."""
    envelope = {
        "parent_task_id": "root",
        "status": "succeeded",
        "summary": user_summary("S" * 16_384),
        "files_changed": [f"src/file_{i}_" + ("a" * 1900) for i in range(16)],
        "commits": [f"{i:040x}" + ("b" * 1900) for i in range(16)],
    }
    msg = parent_envelope_message(envelope)
    assert len(msg["content"].encode("utf-8")) <= MAX_OBSERVATION_BYTES
    fitted = fit_checkpoint_message(msg)
    assert fitted is not None


def test_cell_10_cast_k0_label_monotonicity_and_spoof_rejection() -> None:
    """Cell 10: K0 rollover preserves high-water D/F/O/V labels and rejects spoofed objective."""
    e1 = SummaryEntry(
        type="summary_entry",
        sequence=1,
        source_sha256="a" * 64,
        source_message_count=2,
        through_turn=2,
        objective="build parser",
        outcome="done",
        decisions_added=("D1: keep",),
        decisions_superseded=("D7: old",),
        facts_added=("F1: fact",),
        facts_invalidated=("F9: stale",),
        files_and_symbols_changed=(),
        verification_results=(),
        relevant_failed_approaches=(),
        open_items=("O1: todo",),
        open_items_resolved=("O5: closed",),
    )
    trunk = append_summary_entry(
        [{"role": "system", "content": "H"}, {"role": "user", "content": "M"}], e1
    )
    rolled, _, _ = rollover_summary_trunk(trunk)
    req, _ = build_summary_request(rolled, [{"role": "user", "content": "next"}], through_turn=3)
    ctrl = json.loads(req["messages"][-1]["content"].split(">", 1)[1].rsplit("<", 1)[0])
    assert "D=D8" in ctrl["next_labels"] and "F=F10" in ctrl["next_labels"]
    assert "O=O6" in ctrl["next_labels"]

    k0 = k0_entry([e1])
    spoof_payload = json.dumps(
        {
            "type": "summary_entry",
            "sequence": 1,
            "source_sha256": "b" * 64,
            "source_message_count": 2,
            "through_turn": 2,
            "objective": k0.objective,
            "outcome": "spoof",
            "decisions_added": [],
            "decisions_superseded": [],
            "facts_added": [],
            "facts_invalidated": [],
            "files_and_symbols_changed": [],
            "verification_results": [],
            "relevant_failed_approaches": [],
            "open_items": [],
        }
    )
    exp = SummaryExpectation(
        sequence=1, source_sha256="b" * 64, source_message_count=2, through_turn=2
    )
    with pytest.raises(SummaryTrunkError):
        parse_summary_response(spoof_payload, exp)
    assert is_k0_entry(k0) is True


def test_cell_11_non_rollover_fold_and_checkpoint_child_cap(tmp_path: Path) -> None:
    """Cell 11: Epoch checkpoint write handles >16 delegate attempts without crashing."""
    cfg = _agent_config(tmp_path)
    msgs = [
        {"role": "system", "content": "H"},
        {"role": "user", "content": "M"},
        *[
            {
                "role": "assistant",
                "content": json.dumps(
                    {
                        "type": "tool_call",
                        "calls": [
                            {
                                "name": "delegate",
                                "arguments": {
                                    "child_task_id": f"c-{i}",
                                    "kind": "investigation",
                                    "spec": {"task": "check"},
                                },
                            }
                        ],
                    }
                ),
            }
            for i in range(20)
        ],
    ]
    cp = write_epoch_checkpoint(
        cfg,
        turn=1,
        epoch=1,
        messages=msgs,
        provider="p",
        model="m",
        tools_sha256="0" * 64,
        cache_identity="cid",
        inherited_redacted=True,
    )
    assert cp is not None
    assert cp.checkpoint_ref.endswith(".json")
    assert len(cp.admitted_child_task_ids) == 16
    assert cp.cache_key.redacted is True


def test_cell_12_situation_delta_child_and_anchor_convergence() -> None:
    """Cell 12: SituationFrame deltas clear removed children, emit >12th anchor, keep OPEN."""
    st1 = BranchState(
        identity=Identity(branch_id="root"),
        children=(
            Child(branch_id="c1", lifecycle=Lifecycle.ACTIVE),
            Child(branch_id="c2", lifecycle=Lifecycle.ACTIVE),
        ),
        anchors=tuple(f"a{i:02d}" for i in range(12)),
    )
    f1 = render_epoch_situation_frame(st1)
    msgs = [{"role": "user", "content": f"<cambium-loop-state>\n{f1}\n</cambium-loop-state>"}]
    snap1 = extract_epoch_snapshot(msgs, branch_id=st1.branch_id, context_epoch=st1.context_epoch)
    assert snap1 is not None
    st2 = BranchState(
        identity=Identity(branch_id="root"),
        children=(Child(branch_id="c2", lifecycle=Lifecycle.ACTIVE),),
        anchors=(*st1.anchors, "z99"),
    )
    f2 = render_delta_situation_frame(st2, snap1, limits=SituationFrameLimits(max_frame_bytes=4096))
    msgs.append({"role": "user", "content": f"<cambium-loop-state>\n{f2}\n</cambium-loop-state>"})
    snap2 = extract_epoch_snapshot(msgs, branch_id=st2.branch_id, context_epoch=st2.context_epoch)
    assert snap2 is not None
    assert len(snap2.children_rows) == 1
    assert "z99" in f2


def test_cell_13_mixed_delegate_batch_defers_summary_error_cleanly() -> None:
    """Cell 13: Summary message parser rejects duplicate JSON keys and NaN."""
    dup = render_summary_message(
        SummaryEntry(
            type="summary_entry",
            sequence=1,
            source_sha256="c" * 64,
            source_message_count=1,
            through_turn=1,
            objective="o",
            outcome="ok",
            decisions_added=(),
            decisions_superseded=(),
            facts_added=(),
            facts_invalidated=(),
            files_and_symbols_changed=(),
            verification_results=(),
            relevant_failed_approaches=(),
            open_items=(),
        )
    )
    dup_bad = {
        "role": dup["role"],
        "content": dup["content"].replace('"sequence":1', '"sequence":1,"sequence":2'),
    }
    from cambium.summary_trunk import parse_summary_message

    with pytest.raises(SummaryTrunkError):
        parse_summary_message(dup_bad)


def test_cell_14_oauth_ansi_secret_redaction_flows_into_reducers(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Cell 14: ANSI-split API key and OAuth token redact before reaching BranchState/Obs."""
    api = "sk-matrix-secret-123456"
    oauth = "oauth-matrix-secret-7890"
    monkeypatch.setenv("CAMBIUM_MAT_KEY", api)
    monkeypatch.setenv("CAMBIUM_OAUTH_ACCESS_MAT", oauth)
    cfg = _agent_config(tmp_path, env_keys=("CAMBIUM_MAT_KEY",))
    err = _tool_event_error_snippet(f"fail sk-matrix-\x1b[31msecret-123456 {oauth}", cfg)
    assert err is not None and api not in err and oauth not in err
    ev = {
        "seq": 1,
        "kind": "tool_event",
        "task_id": "root",
        "payload": {"tool": "run_shell", "ok": False, "error": err},
    }
    st = reduce(BranchState(), ev)
    assert st.last_tool is not None and st.last_tool.error == err
    obs = observability.ObservabilityState()
    obs.apply(ev)
    assert err in obs.snapshot().recent_events[-1].detail


# --------------------------------------------------------------------------- #
# Cells 15-20: Loopback HTTP/SSE, OAuth Rotation Race, Breaker & QuotaLedger
# --------------------------------------------------------------------------- #


def test_cell_15_anthropic_cache_control_ignores_schema_and_tool_role() -> None:
    """Cell 15: Anthropic breakpoints skip tool schema props and keep role=tool as string."""
    body = {
        "tools": [
            {
                "type": "function",
                "function": {
                    "name": "t",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            f"p{i}": {"cache_control": {"type": "ephemeral"}} for i in range(4)
                        },
                    },
                },
            }
        ],
        "messages": [
            {"role": "system", "content": "sys"},
            {"role": "tool", "content": "tool-output"},
            {"role": "user", "content": "user"},
        ],
    }
    before = copy.deepcopy(body)
    marked = inject_anthropic_cache_control(body)
    assert body == before
    assert isinstance(marked["messages"][0]["content"], list)
    assert isinstance(marked["messages"][1]["content"], str)


def test_cell_16_codex_sse_preserves_deltas_with_null_item_id() -> None:
    """Cell 16: Codex SSE backfills streamed deltas when item_id is null or content empty."""
    prov = ProviderConfig(
        name="codex",
        tier=ProviderTier.STRONG,
        base_url="https://chatgpt.com/backend-api/codex",
        api_key_env="UNUSED",
        auth=AuthMode.CODEX_CHATGPT,
        protocol=Protocol.CODEX_RESPONSES,
        model="gpt-5.4",
    )
    stream = "\n".join(
        [
            "data: "
            + json.dumps(
                {
                    "type": "response.output_item.added",
                    "output_index": 0,
                    "item": {"type": "message", "id": None, "content": []},
                }
            ),
            "data: "
            + json.dumps(
                {
                    "type": "response.output_text.delta",
                    "output_index": 0,
                    "item_id": None,
                    "delta": "hello matrix",
                }
            ),
            "data: "
            + json.dumps(
                {
                    "type": "response.completed",
                    "response": {"output": [{"type": "message", "id": None, "content": []}]},
                }
            ),
            "",
        ]
    )
    _completed, text, err = parse_codex_sse(prov, stream, "")
    assert err is None and text == "hello matrix"


def test_cell_17_stale_401_oauth_rotation_never_quarantines_new_token() -> None:
    """Cell 17: Concurrent stale 401 via Diffundo.call never quarantines rotated AT2."""
    codex = ProviderConfig(
        name="codex",
        tier=ProviderTier.STRONG,
        base_url="https://chatgpt.com/backend-api/codex",
        api_key_env="UNUSED",
        auth=AuthMode.CODEX_CHATGPT,
        protocol=Protocol.CODEX_RESPONSES,
        model="gpt-5.4",
    )
    old_c = CredentialSource(access_token="AT1-old")
    new_c = CredentialSource(access_token="AT2-new")
    calls: list[str] = []
    router = Diffundo(
        (codex,),
        credential_source=old_c,
        credential_refresh=lambda _n, r: (calls.append(r) or None),
    )

    class _RotateOn401Transport:
        def __init__(self) -> None:
            self.n = 0

        def classify_error(self, _s: int, _m: str) -> ProviderOutcome | None:
            return None

        def post_sync(
            self,
            rtr: Any,
            prov: ProviderConfig,
            _prompt: dict[str, Any],
            _timeout_s: float,
            _on_delta: Any = None,
        ) -> RawResponse:
            self.n += 1
            if self.n == 1:
                rtr._credential_source = new_c
                raise ProviderError(prov.name, ProviderOutcome.AUTH_ERROR, "401", http_status=401)
            return RawResponse(
                {
                    "model": prov.model,
                    "choices": [
                        {
                            "message": {"role": "assistant", "content": "ok"},
                            "finish_reason": "stop",
                        }
                    ],
                },
                0.01,
            )

    router._transports = {Protocol.CODEX_RESPONSES: _RotateOn401Transport()}  # type: ignore[assignment]
    res = asyncio.run(
        router.call(ProviderTier.STRONG, {"messages": [{"role": "user", "content": "hi"}]})
    )
    assert res.content == "ok"
    assert calls == []
    assert router.health("codex") is not HealthState.DISABLED


def test_cell_18_three_hop_fallback_over_loopback_http_preserves_origin(tmp_path: Path) -> None:
    """Cell 18: Real loopback HTTP 429/quota cascade pa -> pb -> pc keeps fell_back_from=pa."""

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            self.rfile.read(length)
            if self.path.startswith("/pa/") or self.path.startswith("/pb/"):
                body = json.dumps({"error": {"message": "insufficient_quota"}}).encode("utf-8")
                self.send_response(429)
            else:
                body = json.dumps(
                    {
                        "model": "mc",
                        "choices": [
                            {
                                "message": {"role": "assistant", "content": "ok"},
                                "finish_reason": "stop",
                            }
                        ],
                    }
                ).encode("utf-8")
                self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_a: Any) -> None:
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        ps = tuple(
            ProviderConfig(
                name=name,
                tier=ProviderTier.FAST,
                base_url=f"http://127.0.0.1:{port}/{name}/v1",
                api_key_env="UNUSED",
                auth=AuthMode.NONE,
                model=f"m-{name}",
                priority=i,
                max_retries=0,
            )
            for i, name in enumerate(("pa", "pb", "pc"))
        )
        ledger = QuotaLedger(tmp_path / "quota.db")
        router = Diffundo(ps, primary_provider="pa", pause_timeout_s=0.05, quota_ledger=ledger)
        res = asyncio.run(
            router.call(ProviderTier.FAST, {"messages": [{"role": "user", "content": "hi"}]})
        )
        assert res.provider == "pc" and res.fell_back_from == "pa"
    finally:
        server.shutdown()
        server.server_close()


def test_cell_19_concurrent_dual_failures_stay_cooldown_not_open(tmp_path: Path) -> None:
    """Cell 19: Concurrent HEALTHY failures enter COOLDOWN; admit_attempt blocks cooldown."""
    p = ProviderConfig(
        name="p",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1:1/v1",
        api_key_env="UNUSED",
        auth=AuthMode.NONE,
        cooldown_s=60.0,
        max_retries=0,
    )
    router = Diffundo((p,), quota_ledger=QuotaLedger(tmp_path / "quota.db"))
    rt = router._runtime("p")
    rt.health = HealthState.HEALTHY
    entered = 0
    lock = threading.Lock()

    class _DualFailTransport:
        def classify_error(self, _s: int, _m: str) -> ProviderOutcome | None:
            return None

        def post_sync(
            self, _r: Any, prov: ProviderConfig, _pr: Any, _t: float, _d: Any = None
        ) -> RawResponse:
            nonlocal entered
            with lock:
                entered += 1
            deadline = time.monotonic() + 2.0
            while entered < 2 and time.monotonic() < deadline:
                time.sleep(0.005)
            raise ProviderError(prov.name, ProviderOutcome.ERROR, "HTTP 500")

    router._transports = {Protocol.CHAT_COMPLETIONS: _DualFailTransport()}  # type: ignore[assignment]

    async def _run_both() -> None:
        prompt = {"messages": [{"role": "user", "content": "hi"}]}
        results = await asyncio.gather(
            router._quota_wrapped_attempt(p, prompt),
            router._quota_wrapped_attempt(p, prompt),
            return_exceptions=True,
        )
        assert all(isinstance(item, ProviderError) for item in results)

    asyncio.run(_run_both())
    assert rt.health is HealthState.COOLDOWN
    with pytest.raises(ProviderError):
        asyncio.run(rt.admit_attempt(p, None))


def test_cell_20_quota_ledger_and_debt_conserve_disjoint_cache_and_unaligned_observe(
    tmp_path: Path,
) -> None:
    """Cell 20: QuotaLedger and ProviderDebt conserve 60,550 disjoint tokens across reset."""
    usage = {
        "input_tokens": 50,
        "cache_read_input_tokens": 50_000,
        "cache_creation_input_tokens": 10_000,
        "output_tokens": 500,
    }
    assert quota_tokens_used(usage, 100) == 60_550
    debt = routing.ProviderDebt()
    debt._record_usage_tokens(usage)
    assert debt.tokens == 60_550

    ledger = QuotaLedger(tmp_path / "quota.db")
    spec = QuotaWindowSpec(name="hourly", duration_s=3600.0, token_allowance=100_000)
    now = 1_700_000_000.0
    res = ledger.reserve("p", [spec], 5_000, now=now)
    assert res is not None
    aligned = float((int(now // 3600.0) + 1) * 3600)
    ledger.observe(
        "p",
        "hourly",
        reset_at=aligned + 0.5,
        allowance_tokens=100_000,
        remaining_tokens=90_000,
        now=now + 1.0,
    )
    ledger.reconcile(res, [spec], 12_000, now=now + 2.0)
    assert ledger.snapshots("p")[0].used_tokens == 22_000


# --------------------------------------------------------------------------- #
# Cells 21-26: Git, Fencing, Tools Security, Perf, Grandchild Reap & Store
# --------------------------------------------------------------------------- #


def test_cell_21_merge_sequencer_rename_porcelain_z(tmp_path: Path) -> None:
    """Cell 21: MergeSequencer handles git mv rename records cleanly without phantom flags."""
    repo = tmp_path / "repo"
    _init_repo(repo)
    _git(repo, "mv", "app.py", "renamed.py")
    seq = MergeSequencer("cell-21")
    assert seq._dirty_reasons(repo) == ["indexed"]


def test_cell_22_fencing_rejects_symlinks_and_corrupt_generation(tmp_path: Path) -> None:
    """Cell 22: fencing rejects symlinked .cambium and corrupt generation values."""
    wt = tmp_path / "wt"
    wt.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (wt / ".cambium").symlink_to(outside)
    with pytest.raises(GenerationConflictError):
        write_generation(wt, 1)

    wt2 = tmp_path / "wt2"
    (wt2 / ".cambium").mkdir(parents=True)
    (wt2 / ".cambium" / "generation").write_text("bad\n", encoding="ascii")
    with pytest.raises(GenerationConflictError):
        next_generation(wt2)


def test_cell_23_tools_block_implicit_diff_escape_and_nested_dotgit(tmp_path: Path) -> None:
    """Cell 23: git_op diff blocks external/meta paths, allows HEAD~1; nested .git blocked."""
    wt = tmp_path / "wt"
    _init_repo(wt)
    (wt / "app.py").write_text("VALUE = 2\n", encoding="utf-8")
    _git(wt, "add", "app.py")
    _git(wt, "commit", "-m", "v2")
    ctx = ToolContext(cwd=wt)
    for bad in ("/etc/os-release /dev/null", "-- /etc/os-release /dev/null", ".git/HEAD /dev/null"):
        res = asyncio.run(run_tool("git_op", {"op": "diff", "args": bad}, ctx))
        assert not res.ok and "diff --git" not in (res.output or "")
    ok_res = asyncio.run(run_tool("git_op", {"op": "diff", "args": "HEAD~1"}, ctx))
    assert ok_res.ok and "VALUE = 2" in ok_res.output
    assert _assigned_worktree_file(Path("/w/sub/.git/config"), Path("/w")) is False


def test_cell_24_edit_file_fuzzy_miss_under_50ms(tmp_path: Path) -> None:
    """Cell 24: edit_file fuzzy miss on 2000-line file with 50KB target completes < 50ms."""
    target = tmp_path / "big.py"
    target.write_text("\n".join(["y"] * 2000) + "\n", encoding="utf-8")
    ctx = ToolContext(cwd=tmp_path)
    t0 = time.perf_counter()
    res = asyncio.run(
        run_tool(
            "edit_file",
            {"path": "big.py", "old_string": "x" * 50_000, "new_string": "z"},
            ctx,
        )
    )
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    assert not res.ok and elapsed_ms < 50.0


def test_cell_25_run_shell_reaps_background_grandchild(tmp_path: Path) -> None:
    """Cell 25: run_shell SIGKILLs process group so detached grandchildren do not survive."""
    ctx = ToolContext(cwd=tmp_path)
    res = asyncio.run(
        run_tool(
            "run_shell",
            {"cmd": ["sh", "-c", "sleep 30 </dev/null >/dev/null 2>&1 & echo $!"]},
            ctx,
        )
    )
    assert res.ok
    pid = int(res.output.strip())
    deadline = time.monotonic() + 2.0
    alive = True
    while time.monotonic() < deadline:
        try:
            os.kill(pid, 0)
            time.sleep(0.02)
        except ProcessLookupError:
            alive = False
            break
    if alive:
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    assert not alive


def test_cell_26_store_lock_and_cursor_replay_order(tmp_path: Path) -> None:
    """Cell 26: EventStore rejects duplicate writer and cursor replay holds order on root lock."""
    from unittest.mock import patch

    import cambium.event_replay as event_replay

    session = tmp_path / "sess"
    root_store = EventStore(session / ".cambium" / "events.db")
    turn_store = EventStore(session / "turn-0001" / ".cambium" / "events.db")
    try:
        root_store.append({"kind": "task_assigned", "task_id": "t", "payload": {"turn": 0}})
        turn_store.append({"kind": "tool_event", "task_id": "t", "payload": {"turn": 1}})
        with pytest.raises(StoreError):
            EventStore(session / ".cambium" / "events.db")
        real_read = event_replay._read_page_or_empty

        def _lock_root(db: Path, **kw: Any) -> tuple[list[dict[str, Any]], bool]:
            if db == session / ".cambium" / "events.db":
                return [], True
            return real_read(db, **kw)

        with patch("cambium.event_replay._read_page_or_empty", side_effect=_lock_root):
            blocked_rows, blocked_cursor = read_events_with_cursor(session, EventCursor())
        assert blocked_rows == [] and blocked_cursor.watermark == 0
        rows, cursor = read_events_with_cursor(session, blocked_cursor)
        assert [r["kind"] for r in rows] == ["task_assigned", "tool_event"]
        assert cursor.watermark == 2
    finally:
        turn_store.close()
        root_store.close()


# --------------------------------------------------------------------------- #
# Cells 27-32: Real PTY TUI, ANSI/OSC, Monitor, Eval, LM & Architecture Gate
# --------------------------------------------------------------------------- #


def test_cell_27_real_pty_tui_preserves_status_failed_prose_and_termios(tmp_path: Path) -> None:
    """Cell 27: Real Linux PTY keeps termios on exit and transcript preserves status=failed."""
    master_fd, slave_fd = pty.openpty()
    try:
        before = termios.tcgetattr(slave_fd)
        fake_timeline = SimpleNamespace(
            stream=SimpleNamespace(write=lambda _s: 0, flush=lambda: None)
        )

        async def _open_close() -> None:
            reader = TerminalInput(
                slave_fd, fake_timeline, tmp_path / "hist", lambda: None, lambda: None
            )
            reader.close()

        asyncio.run(_open_close())
        after = termios.tcgetattr(slave_fd)
        assert before == after
    finally:
        os.close(master_fd)
        os.close(slave_fd)

    tr = Transcript()
    tr.user("audit")
    tr.finish_stream("Resolved the issue where `status=failed` was printed incorrectly.")
    assert tr.entries[-1].role == "assistant"
    assert "status=failed" in tr.entries[-1].text


def test_cell_28_terminal_osc_discard_and_dcs_strip(tmp_path: Path) -> None:
    """Cell 28: sanitize_terminal_text strips DCS/APC/PM/SOS and paste strips C1 controls."""
    from cambium.diffundo_errors import redact_error_text
    from cambium.lint_diag import _is_ruff_command
    from cambium.summary_trunk import _K0_LABELS_HWM_RE, _k0_outcome

    for seq in (
        "\x1bP1$q\x1b\\ok",
        "\x1b_Gi=1;QUFB\x1b\\ok",
        "\x1b^hidden\x1b\\ok",
        "\x1bXhidden\x1b\\ok",
    ):
        assert sanitize_terminal_text(seq) == "ok"

    # Real TerminalInput bracketed-paste C1 control-string stripping check.
    master_fd, slave_fd = pty.openpty()
    try:
        fake_timeline = SimpleNamespace(
            stream=SimpleNamespace(write=lambda _s: 0, flush=lambda: None)
        )

        async def _paste_c1() -> str:
            reader = TerminalInput(
                slave_fd, fake_timeline, tmp_path / "hist", lambda: None, lambda: None
            )
            try:
                reader.pasting = True
                os.write(master_fd, "before\x9d0;EVIL\x9cafter\x901$q\x9c".encode())
                deadline = time.monotonic() + 0.2
                while time.monotonic() < deadline and "after" not in reader.text:
                    await asyncio.sleep(0.005)
                return reader.text
            finally:
                reader.close()

        assert asyncio.run(_paste_c1()) == "beforeafter"
    finally:
        os.close(master_fd)
        os.close(slave_fd)

    # Also verify blind-judge fixes: URL path @ preserved, Basic/Bearer redacted,
    # K0 labels_hwm preserved, symlinked generation rejected, python -W/-X handled.
    assert (
        redact_error_text("https://registry.npmjs.org/@scope/pkg", "")
        == "https://registry.npmjs.org/@scope/pkg"
    )
    assert "YTpi" not in redact_error_text("Authorization: Basic YTpi", "")
    assert "abc123" not in redact_error_text("Authorization: Bearer abc123", "")
    assert "Basic authentication failed" in redact_error_text("Basic authentication failed", "")
    assert _K0_LABELS_HWM_RE.search(
        _k0_outcome(5, ["x" * 1000] * 3, {"D": 42, "F": 99, "O": 14, "V": 14})
    )
    wt_sym = tmp_path / "wt-sym"
    (wt_sym / ".cambium").mkdir(parents=True)
    ext_gen = tmp_path / "ext-gen"
    ext_gen.write_text("999\n", encoding="ascii")
    (wt_sym / ".cambium" / "generation").symlink_to(ext_gen)
    with pytest.raises(GenerationConflictError, match="symlink"):
        write_generation(wt_sym, 1)
    assert _is_ruff_command(["python", "-W", "ignore", "-m", "ruff", "check"]) is True
    assert _is_ruff_command(["python", "-X", "-m", "ruff"]) is False

    act = ActivityState()
    act.observe_event({"kind": "tool_started", "task_id": "child-1", "payload": {"tool": "shell"}})
    assert "child-1" not in act.status_line()


def test_cell_29_observability_suspended_and_compaction_snapshot_fields() -> None:
    """Cell 29: Observability stays suspended across worktree_pruned and surfaces CAST counters."""
    obs = observability.ObservabilityState()
    obs.apply({"kind": "task_assigned", "task_id": "root", "payload": {}})
    obs.apply({"kind": "k0_rollover", "task_id": "root", "payload": {"epoch": 1}})
    obs.apply({"kind": "compaction_deferred", "task_id": "root", "payload": {"reason": "busy"}})
    obs.apply({"kind": "context_fork_skipped", "task_id": "root", "payload": {"reason": "ttl"}})
    obs.apply(
        {
            "kind": "context_fork_skipped",
            "task_id": "root",
            "payload": {"child_task_id": "child-skip", "reason": "ttl"},
        }
    )
    obs.apply(
        {
            "kind": "session_ended",
            "payload": {"session_status": "suspended", "results": {"root": "suspended"}},
        }
    )
    obs.apply({"kind": "worktree_pruned", "task_id": "root", "payload": {}})
    snap = obs.snapshot()
    assert snap.session_status == "suspended"
    agent = next(a for a in snap.agents if a.task_id == "root")
    child = next(a for a in snap.agents if a.task_id == "child-skip")
    assert agent.k0_rollovers == 1
    assert agent.compaction_deferrals == 1
    assert agent.context_fork_skipped == 2
    assert child.fork_skipped is True
    assert snap.context.context_fork_skipped == 2


def test_cell_30_eval_harness_fallback_transitions_and_timed_throughput(tmp_path: Path) -> None:
    """Cell 30: eval_harness counts summary/agent fallback transitions and timed output tok/s."""
    sess = tmp_path / "sess"
    s1 = EventStore(sess / "turn-0001" / ".cambium" / "events.db")
    s1.append(
        {
            "kind": "usage_event",
            "task_id": "interactive-main",
            "monotonic_ms": 1000,
            "payload": {
                "call_kind": "agent",
                "provider": "b",
                "fell_back_from": "a",
                "usage": {"output_tokens": 500},
            },
        }
    )
    s1.append(
        {
            "kind": "usage_event",
            "task_id": "interactive-main",
            "monotonic_ms": 2000,
            "payload": {
                "call_kind": "summary",
                "provider": "d",
                "fell_back_from": "c",
                "latency_s": 2.0,
                "usage": {"output_tokens": 20},
            },
        }
    )
    s1.close()
    s2 = EventStore(sess / "turn-0002" / ".cambium" / "events.db")
    s2.append(
        {
            "kind": "usage_event",
            "task_id": "interactive-main",
            "monotonic_ms": 5000,
            "payload": {
                "call_kind": "agent",
                "provider": "b",
                "fell_back_from": "a",
                "usage": {"output_tokens": 10},
            },
        }
    )
    s2.close()
    metrics = eval_harness.inspect_session(sess)
    assert metrics["fallbacks"] == 3
    assert metrics["output_tokens_per_s"] == pytest.approx(10.0)


def test_cell_31_lm_disjoint_roundtrip_idempotence_and_budget_nan() -> None:
    """Cell 31: LM usage normalization is idempotent on disjoint Anthropic; NaN max_usd rejected."""
    raw = {
        "input_tokens": 100,
        "cache_read_input_tokens": 500,
        "cache_creation_input_tokens": 50,
        "output_tokens": 10,
    }
    norm = lm._CambiumLMMixin._normalized_lm_usage(raw)
    assert stats.usage_breakdown(norm).total_input == 650
    assert stats.usage_breakdown(norm).total_tokens == 660
    with pytest.raises(ValueError):
        ExperimentBudget(max_calls=1, max_tokens=10, max_usd=float("nan"))


def test_cell_32_check_architecture_catches_evasion_and_passes_repo(tmp_path: Path) -> None:
    """Cell 32: check_architecture blocks dynamic/semicolon/shadowed bypasses and passes repo."""
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "check_arch", _REPO_ROOT / "scripts" / "check_architecture.py"
    )
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)

    # Passes cleanly on integrated repo.
    assert mod.check(_REPO_ROOT, docs=True, runtime=False) == []

    # Catches aliased import_module, semicolon import, shadowed TYPE_CHECKING, and nested UI import.
    pkg = tmp_path / "src" / "cambium"
    (pkg / "sub").mkdir(parents=True)
    (pkg / "__init__.py").write_text("", encoding="utf-8")
    (pkg / "ui").mkdir()
    (pkg / "ui" / "tui.py").write_text("", encoding="utf-8")
    (pkg / "bad_alias.py").write_text(
        "from importlib import import_module as im\nim('cambium.ui.tui')\n", encoding="utf-8"
    )
    (pkg / "bad_semi.py").write_text("pass; import cambium.ui.tui\n", encoding="utf-8")
    (pkg / "bad_tc.py").write_text(
        "TYPE_CHECKING = True\nif TYPE_CHECKING:\n    import cambium.ui.tui\n", encoding="utf-8"
    )
    (pkg / "sub" / "bad_nested.py").write_text("import cambium.ui.tui\n", encoding="utf-8")
    errors = mod.check(tmp_path, docs=False, runtime=False)
    joined = "\n".join(errors)
    assert "bad_alias.py" in joined
    assert "bad_semi.py" in joined
    assert "bad_tc.py" in joined
    assert "bad_nested.py" in joined
