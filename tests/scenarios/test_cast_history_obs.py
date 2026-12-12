"""Regression tests for Wave 1D: CAST branch_history, observability, branch_state & TUI."""

from __future__ import annotations

import asyncio
import hashlib
import io
import json
import os
import shlex
from pathlib import Path
from typing import Any

import pytest

from cambium import branch_history, observability, oneshot
from cambium.branch_history import BranchHistoryError, query_branch_history
from cambium.branch_state import Lifecycle, from_json, inspect_state, reduce
from cambium.situation import render_situation_frame
from cambium.store import EventStore
from cambium.summary_trunk import SUMMARY_ENTRY_CLOSE, SUMMARY_ENTRY_OPEN
from cambium.supervisor_plan import PlanResult, TaskResult
from cambium.tools import ToolContext, run_tool
from cambium.ui import tui


def _summary_msg(label: str) -> dict[str, str]:
    body = json.dumps({"type": "summary_entry", "objective": label, "outcome": "ok"})
    return {"role": "user", "content": f"{SUMMARY_ENTRY_OPEN}{body}{SUMMARY_ENTRY_CLOSE}"}


def _write_events(path: Path, events: list[dict[str, Any]]) -> None:
    store = EventStore(path)
    try:
        for event in events:
            assert store.append(event) is not None
    finally:
        store.close()


# ---------------------------------------------------------------------------
# 1. Observability: turn checkpoints, stat-stamped cache, no rglob collision,
#    prefix_bytes guard, and CAST telemetry / lineage tracking
# ---------------------------------------------------------------------------


def test_observability_turn_and_schema6_epoch_checkpoint_summary_parsing(tmp_path: Path) -> None:
    ckpt_dir = tmp_path / ".cambium" / "checkpoints" / "t1"
    ckpt_dir.mkdir(parents=True)
    task_msg = {"role": "user", "content": "fix bug"}
    s1 = _summary_msg("k0")
    s2 = _summary_msg("s2")
    raw_asst = {"role": "assistant", "content": "thinking"}
    raw_tool = {"role": "user", "content": "tool run_shell ok=True\npassed"}
    turn_cp = ckpt_dir / "turn-001.json"
    turn_cp.write_text(
        json.dumps(
            {
                "schema": 2,
                "task_id": "t1",
                "generation": 1,
                "turn": 1,
                "transcript": [task_msg, s1, s2, raw_asst, raw_tool],
            }
        ),
        encoding="utf-8",
    )

    state = observability.ObservabilityState()
    state.apply(
        {
            "seq": 1,
            "kind": "checkpoint",
            "task_id": "t1",
            "payload": {"turn": 1, "state_ref": str(turn_cp)},
        }
    )
    snap = state.snapshot(session_dir=tmp_path)
    assert snap.context.summary_segments == 2
    assert snap.context.stable_head_bytes == observability._message_bytes([task_msg])
    assert snap.context.summary_trunk_bytes == observability._message_bytes([task_msg, s1, s2])
    assert snap.context.raw_tail_bytes == observability._message_bytes([raw_asst, raw_tool])
    assert snap.context.active_context_messages == 5

    # Schema-6 nested epoch checkpoint includes system prompt -> scans summaries from index 2.
    sys_msg = {"role": "system", "content": "system prompt"}
    epoch_cp = ckpt_dir / "epoch-001-aaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb.json"
    epoch_cp.write_text(
        json.dumps(
            {
                "schema": 6,
                "content": {
                    "provider_messages": [sys_msg, task_msg, s1],
                    "continuation_suffix": [raw_asst],
                },
                "meta": {"task_id": "t1", "generation": 1, "epoch": 1, "turn": 1},
            }
        ),
        encoding="utf-8",
    )
    state.apply(
        {
            "seq": 2,
            "kind": "context_checkpoint",
            "task_id": "t1",
            "payload": {
                "epoch": 1,
                "checkpoint_ref": "t1/epoch-001-aaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb.json",
            },
        }
    )
    snap2 = state.snapshot(session_dir=tmp_path)
    assert snap2.context.summary_segments == 1
    assert snap2.context.stable_head_bytes == observability._message_bytes([sys_msg, task_msg])
    assert snap2.context.summary_trunk_bytes == observability._message_bytes(
        [sys_msg, task_msg, s1]
    )
    assert snap2.context.raw_tail_bytes == observability._message_bytes([raw_asst])
    assert snap2.context.active_context_messages == 4


def test_observability_checkpoint_cache_invalidates_on_inplace_turn_rewrite(tmp_path: Path) -> None:
    ckpt_dir = tmp_path / ".cambium" / "checkpoints" / "t1"
    ckpt_dir.mkdir(parents=True)
    turn_cp = ckpt_dir / "turn-001.json"
    turn_cp.write_text(
        json.dumps(
            {
                "schema": 2,
                "task_id": "t1",
                "generation": 1,
                "turn": 1,
                "transcript": [{"role": "user", "content": "initial task"}],
            }
        ),
        encoding="utf-8",
    )

    state = observability.ObservabilityState()
    state.apply(
        {
            "seq": 1,
            "kind": "checkpoint",
            "task_id": "t1",
            "payload": {"turn": 1, "state_ref": str(turn_cp)},
        }
    )
    snap1 = state.snapshot(session_dir=tmp_path)
    assert snap1.context.summary_segments == 0
    assert snap1.context.active_context_messages == 1

    # Overwrite turn-001.json in place (same ref, new size & mtime_ns).
    turn_cp.write_text(
        json.dumps(
            {
                "schema": 2,
                "task_id": "t1",
                "generation": 1,
                "turn": 1,
                "transcript": [
                    {"role": "user", "content": "initial task"},
                    _summary_msg("folded"),
                    {"role": "assistant", "content": "new raw tail message"},
                ],
            }
        ),
        encoding="utf-8",
    )
    st = turn_cp.stat()
    os.utime(turn_cp, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000))

    snap2 = state.snapshot(session_dir=tmp_path)
    assert snap2.context.summary_segments == 1
    assert snap2.context.active_context_messages == 3
    assert snap2.context.raw_tail_bytes > 0


def test_observability_checkpoint_path_rejects_cross_task_rglob_collision(tmp_path: Path) -> None:
    other = tmp_path / ".cambium" / "checkpoints" / "other-task" / "turn-001.json"
    other.parent.mkdir(parents=True)
    other.write_text("{}", encoding="utf-8")

    # Bare "turn-001.json" must NOT silently resolve into another task's directory.
    assert observability._checkpoint_path(tmp_path, "turn-001.json") is None
    # Explicit task-scoped ref resolves directly.
    assert observability._checkpoint_path(tmp_path, "other-task/turn-001.json") == other.resolve()


def test_observability_prefix_bytes_guard_and_cast_telemetry_lineage() -> None:
    state = observability.ObservabilityState()
    state.extend(
        [
            {"seq": 1, "kind": "task_assigned", "task_id": "root", "payload": {}},
            {
                "seq": 2,
                "kind": "usage_event",
                "task_id": "root",
                "payload": {
                    "active_context_bytes": 5400,
                    "active_context_messages": 11,
                    "usage": {"input_tokens": 1200, "output_tokens": 200},
                },
            },
            {
                "seq": 3,
                "kind": "context_checkpoint",
                "task_id": "root",
                "payload": {
                    "epoch": 1,
                    "checkpoint_ref": "root/epoch-001.json",
                    "cache_key": {"prefix_bytes": 420, "message_count": 3},
                },
            },
            {
                "seq": 4,
                "kind": "compaction_deferred",
                "task_id": "root",
                "payload": {"epoch": 1, "reason": "provider busy"},
            },
            {
                "seq": 5,
                "kind": "compaction_failed",
                "task_id": "root",
                "payload": {"epoch": 1, "reason": "summary json invalid"},
            },
            {
                "seq": 6,
                "kind": "k0_rollover",
                "task_id": "root",
                "payload": {"epoch": 2},
            },
            {
                "seq": 7,
                "kind": "context_epoch_advanced",
                "task_id": "root",
                "payload": {
                    "epoch": 3,
                    "reason": "cast_k0_rollover",
                    "checkpoint_ref": "root/epoch-003.json",
                },
            },
            # Exact fork skipped for child-1, followed by semantic fallback via usage_event.
            {
                "seq": 8,
                "kind": "context_fork_skipped",
                "task_id": "root",
                "payload": {
                    "parent_task_id": "root",
                    "child_task_id": "child-1",
                    "reason": "provider mismatch",
                },
            },
            {
                "seq": 9,
                "kind": "usage_event",
                "task_id": "child-1",
                "payload": {
                    "fork_of": "root/epoch-003.json",
                    "summary_segments": 1,
                    "usage": {"input_tokens": 300, "output_tokens": 50},
                },
            },
            # Child-2 skips exact fork and receives explicit semantic context_fork next.
            {
                "seq": 10,
                "kind": "context_fork_skipped",
                "task_id": "root",
                "payload": {
                    "parent_task_id": "root",
                    "child_task_id": "child-2",
                    "reason": "model changed",
                },
            },
            {
                "seq": 11,
                "kind": "context_fork",
                "task_id": "root",
                "payload": {
                    "parent_task_id": "root",
                    "child_task_id": "child-2",
                    "compatible": False,
                    "semantic_reuse": True,
                },
            },
        ]
    )

    snap = state.snapshot()
    # prefix_bytes (420) must NOT clobber richer usage active_context_bytes (5400).
    assert snap.context.active_context_bytes == 5400
    assert snap.context.active_context_messages == 11
    assert snap.context.compaction_deferrals == 1
    assert snap.context.compaction_failures == 1
    assert snap.context.k0_rollovers == 2
    assert snap.context.context_fork_skipped == 2
    assert snap.context.last_compaction_error is None
    assert snap.compaction_deferrals == 1
    assert snap.compaction_failures == 1
    assert snap.k0_rollovers == 2
    assert snap.context_fork_skipped == 2

    by_id = {agent.task_id: agent for agent in snap.agents}
    assert by_id["child-1"].lineage == "semantic"
    assert by_id["child-2"].lineage == "semantic"


# ---------------------------------------------------------------------------
# 2. branch_history: epoch fallback, pre-fold turns, K0 rollovers,
#    interactive turn scoping, and single-pass _artifact_page
# ---------------------------------------------------------------------------


def test_branch_history_transcript_falls_back_to_schema6_epoch_checkpoint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    session = tmp_path / "session"
    epoch_rel = "t1/epoch-001-1111111111111111-2222222222222222.json"
    epoch_path = session / ".cambium" / "checkpoints" / epoch_rel
    epoch_path.parent.mkdir(parents=True)
    epoch_path.write_text(
        json.dumps(
            {
                "schema": 6,
                "content": {
                    "provider_messages": [
                        {"role": "system", "content": "sys"},
                        {"role": "user", "content": "solve without tools"},
                    ],
                    "continuation_suffix": [
                        {"role": "assistant", "content": "done cleanly"},
                    ],
                },
                "meta": {"task_id": "t1", "generation": 1, "epoch": 1, "turn": 1},
            }
        ),
        encoding="utf-8",
    )
    _write_events(
        session / ".cambium" / "events.db",
        [
            {
                "kind": "context_checkpoint",
                "task_id": "t1",
                "generation": 1,
                "payload": {"epoch": 1, "turn": 1, "checkpoint_ref": epoch_rel},
            }
        ],
    )
    monkeypatch.setenv("CAMBIUM_SESSION_ID", str(session))
    res = asyncio.run(
        run_tool("branch_history", {"action": "transcript", "task_id": "t1"}, ToolContext(tmp_path))
    )
    assert res.ok, res.error
    assert "messages=3" in res.output
    assert "solve without tools" in res.output
    assert "done cleanly" in res.output

    # Mismatched meta.task_id in schema-6 epoch checkpoint is rejected.
    epoch_path.write_text(
        json.dumps(
            {
                "schema": 6,
                "content": {"provider_messages": [], "continuation_suffix": []},
                "meta": {"task_id": "other", "generation": 1, "epoch": 1, "turn": 1},
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(BranchHistoryError, match="task_id"):
        query_branch_history(session, {"action": "transcript", "task_id": "t1"})


def test_branch_history_prefold_turns_epochs_and_k0_rollover_manifests(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    session = tmp_path / "session"
    cp_dir = session / ".cambium" / "checkpoints" / "t1"
    rollover_dir = cp_dir / "rollovers"
    rollover_dir.mkdir(parents=True)

    turn1 = cp_dir / "turn-001.json"
    turn1.write_text(
        json.dumps(
            {
                "task_id": "t1",
                "generation": 1,
                "turn": 1,
                "transcript": [
                    {"role": "user", "content": "original task"},
                    {"role": "assistant", "content": "PRE-FOLD-EVIDENCE-TURN-1"},
                ],
            }
        ),
        encoding="utf-8",
    )
    turn2 = cp_dir / "turn-002.json"
    turn2.write_text(
        json.dumps(
            {
                "task_id": "t1",
                "generation": 1,
                "turn": 2,
                "transcript": [
                    {"role": "user", "content": "original task"},
                    {"role": "assistant", "content": "LATEST-TURN-2"},
                ],
            }
        ),
        encoding="utf-8",
    )
    epoch_rel = "t1/epoch-002-aaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb.json"
    (session / ".cambium" / "checkpoints" / epoch_rel).write_text(
        json.dumps(
            {
                "schema": 6,
                "content": {
                    "provider_messages": [
                        {"role": "system", "content": "sys"},
                        {"role": "user", "content": "EPOCH-2-MARKER"},
                    ],
                    "continuation_suffix": [],
                },
                "meta": {"task_id": "t1", "generation": 1, "epoch": 2, "turn": 2},
            }
        ),
        encoding="utf-8",
    )
    rollover_rel = "t1/rollovers/k0-000002-cccccccccccccccc-dddddddddddddddd.json"
    (session / ".cambium" / "checkpoints" / rollover_rel).write_text(
        json.dumps(
            {
                "schema": "cambium.cast-rollover.v1",
                "task_id": "t1",
                "generation": 1,
                "source_sha256": "c" * 64,
                "through_turn": 2,
                "entries": [
                    {"sequence": 1, "objective": "K0-SOURCE-ENTRY-1", "outcome": "done"},
                ],
                "redacted": False,
            }
        ),
        encoding="utf-8",
    )
    _write_events(
        session / ".cambium" / "events.db",
        [
            {
                "kind": "checkpoint",
                "task_id": "t1",
                "generation": 1,
                "payload": {"turn": 1, "state_ref": str(turn1)},
            },
            {
                "kind": "context_epoch_advanced",
                "task_id": "t1",
                "generation": 1,
                "payload": {"epoch": 2, "turn": 2, "checkpoint_ref": epoch_rel},
            },
            {
                "kind": "checkpoint",
                "task_id": "t1",
                "generation": 1,
                "payload": {"turn": 2, "state_ref": str(turn2)},
            },
        ],
    )
    monkeypatch.setenv("CAMBIUM_SESSION_ID", str(session))

    branches_out = query_branch_history(session, {"action": "branches"})
    assert "checkpoints=" in branches_out
    assert "t1/turn-001.json" in branches_out
    assert rollover_rel in branches_out

    # Tool-validated calls target pre-fold turns, epochs, events, and rollovers via ref.
    prefold = asyncio.run(
        run_tool(
            "branch_history",
            {"action": "transcript", "task_id": "t1", "ref": "turn:1"},
            ToolContext(tmp_path),
        )
    )
    assert prefold.ok and "PRE-FOLD-EVIDENCE-TURN-1" in prefold.output

    epoch_res = asyncio.run(
        run_tool(
            "branch_history",
            {"action": "transcript", "task_id": "t1", "ref": "epoch:2"},
            ToolContext(tmp_path),
        )
    )
    assert epoch_res.ok and "EPOCH-2-MARKER" in epoch_res.output

    event_res = asyncio.run(
        run_tool(
            "branch_history",
            {"action": "transcript", "task_id": "t1", "ref": "event:1"},
            ToolContext(tmp_path),
        )
    )
    assert event_res.ok and "PRE-FOLD-EVIDENCE-TURN-1" in event_res.output

    rollover_res = asyncio.run(
        run_tool(
            "branch_history",
            {"action": "transcript", "task_id": "t1", "ref": rollover_rel},
            ToolContext(tmp_path),
        )
    )
    assert rollover_res.ok and "K0-SOURCE-ENTRY-1" in rollover_res.output

    # Direct actions also list checkpoints and rollovers cleanly.
    ckpts_out = query_branch_history(session, {"action": "checkpoints", "task_id": "t1"})
    assert "t1/turn-001.json" in ckpts_out
    assert epoch_rel in ckpts_out
    rollovers_out = query_branch_history(session, {"action": "rollovers", "task_id": "t1"})
    assert rollover_rel in rollovers_out
    assert "entries=1" in rollovers_out

    # Path escape via ref is rejected.
    with pytest.raises(BranchHistoryError, match="escapes"):
        query_branch_history(
            session, {"action": "transcript", "task_id": "t1", "ref": "../outside.json"}
        )


def test_branch_history_preserves_distinct_interactive_turn_sessions(tmp_path: Path) -> None:
    root = tmp_path / "interactive"
    for num, marker in ((1, "TURN-ONE-ONLY"), (2, "TURN-TWO-ONLY")):
        turn_dir = root / f"turn-{num:04d}"
        cp = turn_dir / ".cambium" / "checkpoints" / "interactive-main" / "turn-001.json"
        cp.parent.mkdir(parents=True)
        cp.write_text(
            json.dumps(
                {
                    "task_id": "interactive-main",
                    "generation": 1,
                    "turn": 1,
                    "transcript": [{"role": "user", "content": marker}],
                }
            ),
            encoding="utf-8",
        )
        _write_events(
            turn_dir / ".cambium" / "events.db",
            [
                {
                    "kind": "checkpoint",
                    "task_id": "interactive-main",
                    "generation": 1,
                    "payload": {"turn": 1, "state_ref": str(cp)},
                },
                {
                    "kind": "result",
                    "task_id": "interactive-main",
                    "generation": 1,
                    "payload": {"status": "succeeded"},
                },
            ],
        )

    branches_out = query_branch_history(root, {"action": "branches"})
    assert "branches=2" in branches_out
    assert "branch:interactive-main@turn-0001" in branches_out
    assert "branch:interactive-main@turn-0002" in branches_out

    t1 = query_branch_history(
        root, {"action": "transcript", "task_id": "turn-0001/interactive-main"}
    )
    assert "TURN-ONE-ONLY" in t1 and "TURN-TWO-ONLY" not in t1

    t2 = query_branch_history(
        root, {"action": "transcript", "task_id": "interactive-main@turn-0002"}
    )
    assert "TURN-TWO-ONLY" in t2 and "TURN-ONE-ONLY" not in t2

    # Unscoped lookup stays backward-compatible (returns latest turn).
    latest = query_branch_history(root, {"action": "transcript", "task_id": "interactive-main"})
    assert "TURN-TWO-ONLY" in latest


def test_branch_history_artifact_page_single_pass_cap_and_tamper_detection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    session = tmp_path / "session"
    spill = session / ".cambium" / "spill" / "big.txt"
    spill.parent.mkdir(parents=True)
    payload_bytes = b"0123456789abcdef" * 5000  # 80 KiB (spans multiple 64 KiB read chunks)
    spill.write_bytes(payload_bytes)
    sha = hashlib.sha256(payload_bytes).hexdigest()

    event = branch_history._Event(
        order=(0, 1),
        kind="tool_output_artifact",
        payload={
            "output_ref": ".cambium/spill/big.txt",
            "output_sha256": sha,
            "output_bytes": len(payload_bytes),
        },
        task_id="t1",
        session="",
    )

    # Verify single streaming pass (no seek() re-read!).
    real_open = Path.open
    seek_calls = 0

    class _NoSeekWrapper:
        def __init__(self, inner: Any) -> None:
            self._inner = inner

        def read(self, n: int = -1) -> bytes:
            return self._inner.read(n)

        def seek(self, *args: Any, **kwargs: Any) -> int:
            nonlocal seek_calls
            seek_calls += 1
            return self._inner.seek(*args, **kwargs)

        def __enter__(self) -> _NoSeekWrapper:
            self._inner.__enter__()
            return self

        def __exit__(self, *args: Any) -> Any:
            return self._inner.__exit__(*args)

    monkeypatch.setattr(
        Path,
        "open",
        lambda self, mode="r", *a, **kw: (
            _NoSeekWrapper(real_open(self, mode, *a, **kw))
            if mode == "rb"
            else real_open(self, mode, *a, **kw)
        ),
    )

    # Slice crossing the 64 KiB chunk boundary.
    page, next_off = branch_history._artifact_page(session, event, offset=65530, limit=20)
    assert seek_calls == 0
    assert page == payload_bytes[65530:65550].decode("utf-8")
    assert next_off == 65550

    # Tampering is still rejected immediately.
    spill.write_bytes(b"X" + payload_bytes[1:])
    with pytest.raises(BranchHistoryError, match="digest does not match"):
        branch_history._artifact_page(session, event, offset=0, limit=16)

    # Oversized > 4 MiB artifact is rejected.
    huge_event = branch_history._Event(
        order=(0, 2),
        kind="tool_output_artifact",
        payload={
            "output_ref": ".cambium/spill/big.txt",
            "output_sha256": sha,
            "output_bytes": branch_history.MAX_CHECKPOINT_BYTES + 1,
        },
        task_id="t1",
        session="",
    )
    with pytest.raises(BranchHistoryError, match="exceeds"):
        branch_history._artifact_page(session, huge_event, offset=0, limit=16)


# ---------------------------------------------------------------------------
# 3. branch_state: compaction_deferred routed to _reduce_context
# ---------------------------------------------------------------------------


def test_branch_state_compaction_deferred_preserves_count_reason_and_epoch() -> None:
    state = inspect_state(
        [
            {"seq": 1, "kind": "run_task", "task_id": "root", "generation": 1, "payload": {}},
            {
                "seq": 2,
                "kind": "compaction_deferred",
                "task_id": "root",
                "generation": 1,
                "payload": {"epoch": 2, "reason": "summary timeout"},
            },
            {
                "seq": 3,
                "kind": "compaction_deferred",
                "task_id": "root",
                "generation": 1,
                "payload": {"epoch": 2, "reason": "rate limit"},
            },
        ]
    )
    assert state.unknown_events == 0
    assert state.lifecycle is Lifecycle.ACTIVE
    assert state.context.epoch == 2
    assert state.context.last_error == "deferred (count=2): rate limit"
    assert state.control.last_meaningful_delta == "context compaction_deferred"
    assert from_json(state.to_json()) == state
    assert "deferred (count=2): rate limit" in render_situation_frame(state)

    # Subsequent epoch advancement clears last_error.
    advanced = reduce(
        state,
        {
            "seq": 4,
            "kind": "context_epoch_advanced",
            "task_id": "root",
            "generation": 1,
            "payload": {"epoch": 3, "folded_from_epoch": 2, "checkpoint_ref": "root/ep3.json"},
        },
    )
    assert advanced.context.epoch == 3
    assert advanced.context.last_error is None


# ---------------------------------------------------------------------------
# 4. TUI: suspended interactive turn (exit_code == 5) notice & resume command
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("quiet", "reason"),
    [
        (True, "compaction"),
        (False, "token_budget"),
    ],
)
def test_tui_suspended_turn_emits_resume_notice_and_does_not_fail(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    quiet: bool,
    reason: str,
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    session_root = tmp_path / "interactive-session"

    monkeypatch.setattr(oneshot, "resolve_repo", lambda _repo: repo)
    captured_turn_dirs: list[Path] = []

    async def fake_run_turn(self: Any, turn: Any, **_kwargs: Any) -> PlanResult:
        captured_turn_dirs.append(turn.session_dir)
        return PlanResult(
            results=(
                TaskResult(
                    task_id=turn.config.task_id or "interactive-main",
                    status="suspended",
                    exit_code=5,
                    suspension_reason=reason,
                    resumable=True,
                    checkpoint_ref="interactive-main/turn-002.json",
                    worktree_path=str(turn.config.worktree_path),
                    progress={
                        "turns_used": 2,
                        "tokens_used": 1000,
                        "commits_so_far": [],
                        "next_action": "resume_from_checkpoint",
                    },
                    resume_command=f"cambium session resume {shlex.quote(str(turn.session_dir))}",
                ),
            )
        )

    monkeypatch.setattr(tui.InteractiveSession, "run_turn", fake_run_turn)

    source = io.StringIO("please refactor module\n/exit\n")
    out = io.StringIO()
    err = io.StringIO()
    rc = asyncio.run(
        tui.run_tui(
            oneshot.OneShotConfig(repo=repo, session_root=session_root),
            input_stream=source,
            output_stream=out,
            error_stream=err,
            quiet=quiet,
        )
    )
    assert rc == 0
    assert len(captured_turn_dirs) == 1
    output = out.getvalue()
    assert "suspended" in output
    assert f"reason={reason}" in output
    assert "checkpoint=interactive-main/turn-002.json" in output
    expected_resume = f"cambium session resume {shlex.quote(str(captured_turn_dirs[0]))}"
    if quiet:
        assert expected_resume in output
    else:
        assert "cambium session resume" in output
        assert str(captured_turn_dirs[0]) in "".join(line.strip() for line in output.splitlines())
    assert err.getvalue() == ""
