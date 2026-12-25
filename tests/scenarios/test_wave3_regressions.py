"""Regression tests for Wave 3 (Worker, Tools, Code Index, CAST, Checkpoints, State)."""

from __future__ import annotations

import asyncio
import json
import os
import threading
import time
from pathlib import Path
from typing import Any

import pytest

from cambium import checkpoints as cp_mod
from cambium import code_index, worker, worker_actions, worker_context, worker_wire
from cambium.branch_history import BranchHistoryError, query_branch_history
from cambium.branch_model import Lifecycle
from cambium.branch_state import inspect_state, reduce
from cambium.diffundo import CallResult, ProviderTier
from cambium.fencing import write_generation
from cambium.situation import (
    extract_epoch_snapshot,
    render_epoch_situation_frame,
    render_situation_frame,
)
from cambium.state_view import load_state
from cambium.store import EventStore
from cambium.summary_trunk import (
    SUMMARY_MAX_ENTRY_BYTES,
    SummaryEntry,
    _entry_size_bytes,
    _fallback_entry,
    partition_summary_trunk,
    render_summary_message,
)
from cambium.tools import (
    OWN_SESSION_READ_ERROR,
    ToolContext,
    _build_git_command,
    _run_shell_process,
    run_tool,
)
from cambium.worker_config import AgentConfig, fenced_git, git


class _FakeWriter:
    def __init__(self) -> None:
        self.buffer = bytearray()

    def write(self, data: bytes) -> None:
        self.buffer.extend(data)

    async def drain(self) -> None:
        return None

    def messages(self) -> list[dict[str, Any]]:
        return [
            json.loads(line) for line in self.buffer.decode("utf-8").splitlines() if line.strip()
        ]


class _ScriptedRouter:
    def __init__(
        self,
        responses: list[str | CallResult],
        *,
        summary_responses: list[str] | None = None,
        provider: str = "loopback",
        model: str = "loopback-model",
    ) -> None:
        self._responses = list(responses)
        self._summary_responses = list(summary_responses or [])
        self.provider = provider
        self.model = model
        self.prompts: list[dict[str, Any]] = []
        self.summary_prompts: list[dict[str, Any]] = []
        self.provider_lease: Any = None
        self.cache_identity: str = ""

    def declared_model(self, _provider: str) -> str | None:
        return self.model

    def rotate_cache_identity(self) -> None:
        # Simulate Diffundo before first call: no lease yet -> no-op.
        if self.provider_lease is None:
            return
        self.cache_identity = "rotated-id"

    async def call(self, tier: ProviderTier, prompt: dict[str, Any], **_kwargs: Any) -> CallResult:
        self.prompts.append(json.loads(json.dumps(prompt)))
        item = self._responses.pop(0)
        if isinstance(item, CallResult):
            return item
        return CallResult(
            content=item,
            provider=self.provider,
            model=self.model,
            tier=tier,
            usage={"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
            latency_s=0.01,
        )

    async def summary_call(
        self, tier: ProviderTier, prompt: dict[str, Any], **_kwargs: Any
    ) -> CallResult:
        self.summary_prompts.append(json.loads(json.dumps(prompt)))
        content = self._summary_responses.pop(0)
        return CallResult(
            content=content,
            provider=self.provider,
            model=self.model,
            tier=tier,
            usage={"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
            latency_s=0.01,
        )


def _make_worktree(path: Path, *, generation: int = 1) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    assert git("init", "-b", "main", cwd=path)[0] == 0
    assert (
        git(
            "-c",
            "user.name=agent-local",
            "-c",
            "user.email=agent-local@example.invalid",
            "commit",
            "--allow-empty",
            "-m",
            "initial",
            cwd=path,
        )[0]
        == 0
    )
    write_generation(path, generation)
    return path


def _agent_config(worktree: Path, **overrides: Any) -> AgentConfig:
    defaults: dict[str, Any] = {
        "task_id": "wave3-task",
        "generation": 1,
        "task": "verify wave 3 invariants",
        "worktree": worktree,
        "base_commit": git("rev-parse", "HEAD", cwd=worktree)[1],
        "fanout_config": None,
        "max_turns": 4,
        "max_tokens": 0,
        "shell_permission": True,
        "network_permission": False,
        "heartbeat_interval_s": 0.1,
        "max_wall_s": 60.0,
        "checkpoint_root": None,
        "context_reuse": True,
    }
    defaults.update(overrides)
    return AgentConfig(**defaults)


def _summary_entry(seq: int, through_turn: int, **overrides: Any) -> SummaryEntry:
    fields: dict[str, Any] = {
        "type": "summary_entry",
        "sequence": seq,
        "source_sha256": f"{seq:064x}",
        "source_message_count": 2,
        "through_turn": through_turn,
        "objective": f"step {seq}",
        "outcome": f"done {seq}",
        "decisions_added": (f"D{seq}: decision {seq}",),
        "decisions_superseded": (),
        "facts_added": (f"F{seq}: fact {seq}",),
        "facts_invalidated": (),
        "files_and_symbols_changed": (),
        "verification_results": (),
        "relevant_failed_approaches": (),
        "open_items": (f"O{seq}: open {seq}",),
        "open_items_resolved": (),
        "verification_invalidated": (),
        "verbatim_evidence": (),
    }
    fields.update(overrides)
    return SummaryEntry(**fields)


# ---------------------------------------------------------------------------
# 1. CAST turn-checkpoint resume
# ---------------------------------------------------------------------------


def test_turn_checkpoint_resume_preserves_summary_trunk_and_no_duplicate_task(
    tmp_path: Path,
) -> None:
    worktree = _make_worktree(tmp_path / "repo")
    cp_root = tmp_path / "session" / ".cambium" / "checkpoints"
    config = _agent_config(worktree, checkpoint_root=cp_root, max_turns=3)
    tools = worker_actions.exposed_tool_schemas(config)
    s1 = render_summary_message(_summary_entry(1, 1))
    s2 = render_summary_message(_summary_entry(2, 2))
    task_msg = cp_mod.task_message(config.task)
    raw_assistant = {
        "role": "assistant",
        "content": json.dumps(
            {
                "type": "tool_call",
                "calls": [{"name": "read_batch", "arguments": {"paths": ["a.txt"]}}],
            }
        ),
    }
    raw_obs = {"role": "user", "content": "tool read_batch ok=True\n--- a.txt ---\nhello"}
    transcript = [task_msg, s1, s2, raw_assistant, raw_obs]

    # Direct unit test of restore_turn_context: S1..S2 stay in base_messages.
    trunk, cont, synced = worker_context.restore_turn_context(transcript, config, tools, "")
    assert len(trunk) == 4
    assert trunk[1] == task_msg
    assert trunk[2] == s1 and trunk[3] == s2
    assert cont == [raw_assistant, raw_obs]
    assert synced == transcript

    # Full resume with compaction_deferred=False (turn_limit pause) must still restore trunk mode
    # and never duplicate <cambium-task>.
    cp_path = worker_context.write_checkpoint_file(
        config,
        turn=2,
        transcript=transcript,
        usage={"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
        commits_so_far=[],
        compaction_deferred=False,
        suspension_reason="turn_limit",
        no_progress_actions=0,
    )
    assert cp_path is not None
    resume_ref = cp_path.relative_to(cp_root).as_posix()
    resumed_cfg = _agent_config(
        worktree,
        checkpoint_root=cp_root,
        max_turns=1,
        resume={
            "checkpoint_ref": resume_ref,
            "epoch": 2,
            "child_results": [],
            "child_ids": [],
            "child_usage": [],
            "child_results_truncated": False,
            "rejection_feedback": "",
            "workspace_changed": False,
        },
    )
    router = _ScriptedRouter(['{"type":"finish","summary":"done","objective_met":true}'])
    outcome = asyncio.run(
        worker._run_agent_loop(
            config=resumed_cfg,
            router=router,  # type: ignore[arg-type]
            tier=ProviderTier.BALANCED,
            model="loopback-model",
            worktree=worktree,
            writer=_FakeWriter(),  # type: ignore[arg-type]
            stop=threading.Event(),
            progress=worker.AgentProgress(),
        )
    )
    assert outcome["status"] == "succeeded", outcome
    sent_msgs = router.prompts[0]["messages"]
    task_count = sum(
        1
        for m in sent_msgs
        if isinstance(m.get("content"), str) and "<cambium-task>" in m["content"]
    )
    assert task_count == 1
    sent_trunk, sent_tail = partition_summary_trunk(sent_msgs)
    assert len(sent_trunk) == 4
    assert sent_trunk[2] == s1 and sent_trunk[3] == s2
    assert raw_assistant in sent_tail


# ---------------------------------------------------------------------------
# 2. Semantic child + parent_envelope
# ---------------------------------------------------------------------------


def test_semantic_child_with_parent_envelope_keeps_summaries_in_trunk(tmp_path: Path) -> None:
    worktree = _make_worktree(tmp_path / "repo")
    cp_root = tmp_path / "session" / ".cambium" / "checkpoints"
    parent_cfg = _agent_config(worktree, task_id="parent", checkpoint_root=cp_root)
    tools = worker_actions.exposed_tool_schemas(parent_cfg)
    s1 = render_summary_message(_summary_entry(1, 1))
    s2 = render_summary_message(_summary_entry(2, 2))
    parent_cp = cp_mod.write_epoch_checkpoint(
        parent_cfg,
        turn=2,
        epoch=1,
        provider_messages=[
            {"role": "system", "content": "sys"},
            cp_mod.task_message("parent task"),
            s1,
            s2,
        ],
        continuation_suffix=[],
        provider="loopback",
        model="loopback-model",
        tools_sha256=cp_mod.sha256_hex(json.dumps(tools, sort_keys=True).encode("utf-8")),
    )
    assert parent_cp is not None

    child_cfg = _agent_config(
        worktree,
        task_id="child-sem",
        checkpoint_root=cp_root,
        summary_trunk_ref=parent_cp.checkpoint_ref,
        required_context_mode="semantic",
        parent_envelope={"notes": ["focus on widget module"]},
    )
    router = _ScriptedRouter(['{"type":"finish","summary":"child done","objective_met":true}'])
    outcome = asyncio.run(
        worker._run_agent_loop(
            config=child_cfg,
            router=router,  # type: ignore[arg-type]
            tier=ProviderTier.BALANCED,
            model="loopback-model",
            worktree=worktree,
            writer=_FakeWriter(),  # type: ignore[arg-type]
            stop=threading.Event(),
            progress=worker.AgentProgress(),
        )
    )
    assert outcome["status"] == "succeeded", outcome
    sent_msgs = router.prompts[0]["messages"]
    trunk, tail = partition_summary_trunk(sent_msgs)
    # S1 and S2 MUST stay in immutable trunk (index 2 and 3), NOT demoted after parent_envelope.
    assert len(trunk) == 4
    assert trunk[2] == s1 and trunk[3] == s2
    assert tail and "<cambium-parent-context>" in tail[0]["content"]


# ---------------------------------------------------------------------------
# 3. requires_commit=True delegate suspension
# ---------------------------------------------------------------------------


def test_requires_commit_delegate_suspension_succeeds_without_changes(tmp_path: Path) -> None:
    worktree = _make_worktree(tmp_path / "repo")
    base_sha = git("rev-parse", "HEAD", cwd=worktree)[1]
    config = _agent_config(worktree, requires_commit=True, base_commit=base_sha)
    run = {"scratch_repo": str(worktree), "base_commit": base_sha}

    suspended_outcome = worker_wire.finalize_worktree(
        run=run,
        config=config,
        worktree=worktree,
        generation=1,
        worker_identity="ident",
        stop=threading.Event(),
        loop_outcome={"status": "suspended", "turn": 1, "epoch": 1, "checkpoint_ref": "t/e.json"},
        write_final_checkpoint=lambda _sha: None,
    )
    assert suspended_outcome["status"] == "succeeded", suspended_outcome
    assert suspended_outcome["failure_reason"] is None

    # Normal finish with requires_commit=True and no changes still fails.
    finished_outcome = worker_wire.finalize_worktree(
        run=run,
        config=config,
        worktree=worktree,
        generation=1,
        worker_identity="ident",
        stop=threading.Event(),
        loop_outcome={"status": "succeeded", "turn": 1},
        write_final_checkpoint=lambda _sha: None,
    )
    assert finished_outcome["status"] == "failed"
    assert finished_outcome["failure_reason"] is not None


# ---------------------------------------------------------------------------
# 4. fenced_git >64 KiB & authorized_providers_explicit
# ---------------------------------------------------------------------------


def test_fenced_git_handles_large_output_without_pipe_deadlock(tmp_path: Path) -> None:
    worktree = _make_worktree(tmp_path / "repo")
    big_payload = ("0123456789abcdef" * 8192) + "\n"  # > 128 KiB
    (worktree / "big.txt").write_text(big_payload, encoding="utf-8")
    assert git("add", "big.txt", cwd=worktree)[0] == 0
    assert (
        git(
            "-c",
            "user.name=agent-local",
            "-c",
            "user.email=agent-local@example.invalid",
            "commit",
            "-m",
            "add big",
            cwd=worktree,
        )[0]
        == 0
    )
    rc, out, err = fenced_git(worktree, 1, "show", "HEAD:big.txt", cwd=worktree)
    assert rc == 0 and err == ""
    assert len(out) >= 128 * 1024


def test_authorized_providers_explicit_rejects_non_bool_when_providers_omitted() -> None:
    with pytest.raises(ValueError, match="authorized_providers_explicit must be a boolean"):
        AgentConfig.from_init(
            {
                "task_id": "t1",
                "generation": 1,
                "spec": "do work",
                "authorized_providers_explicit": "not-a-bool",
            }
        )


# ---------------------------------------------------------------------------
# 5. Warm-pool rebind & wire loop
# ---------------------------------------------------------------------------


def test_rebind_init_updates_env_and_inspect_state_uses_ctx_task_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    wt1 = _make_worktree(tmp_path / "wt1", generation=1)
    wt2 = _make_worktree(tmp_path / "wt2", generation=3)
    monkeypatch.setenv("CAMBIUM_TASK_ID", "task-1")
    monkeypatch.setenv("CAMBIUM_GENERATION", "1")
    orig_cwd = os.getcwd()

    async def _run_wire_rebind() -> list[dict[str, Any]]:
        reader = asyncio.StreamReader()
        writer = _FakeWriter()
        init1 = {
            "type": "init",
            "request_id": "r1",
            "task_id": "task-1",
            "generation": 1,
            "worktree": str(wt1),
            "spec": "first",
            "worker_reuse": True,
        }
        init2 = {
            "type": "init",
            "request_id": "r2",
            "task_id": "task-2",
            "generation": 3,
            "worktree": str(wt2),
            "spec": "second",
            "worker_reuse": True,
        }
        shutdown = {"type": "shutdown", "request_id": "r3"}
        for msg in (init1, init2, shutdown):
            reader.feed_data((json.dumps(msg) + "\n").encode("utf-8"))
        reader.feed_eof()

        async def _noop_run_task(*_a: Any, **_kw: Any) -> dict[str, Any]:
            return {"status": "succeeded", "task_id": "task-1", "generation": 1}

        rc = await worker_wire.run_wire(reader, writer, _noop_run_task)  # type: ignore[arg-type]
        assert rc == 0
        return writer.messages()

    try:
        msgs = asyncio.run(_run_wire_rebind())
        assert sum(m.get("type") == "ready" for m in msgs) == 2
        assert os.environ["CAMBIUM_TASK_ID"] == "task-2"
        assert os.environ["CAMBIUM_GENERATION"] == "3"
    finally:
        os.chdir(orig_cwd)

    # inspect_state respects ToolContext.task_id even if CAMBIUM_TASK_ID env is stale.
    session_dir = tmp_path / "sess"
    store = EventStore(session_dir / ".cambium" / "events.db")
    try:
        store.append(
            {
                "kind": "task_assigned",
                "task_id": "task-1",
                "generation": 1,
                "payload": {"task": "one"},
            }
        )
        store.append(
            {
                "kind": "task_assigned",
                "task_id": "task-2",
                "generation": 3,
                "payload": {"task": "two"},
            }
        )
    finally:
        store.close()
    monkeypatch.setenv("CAMBIUM_SESSION_ID", str(session_dir))
    monkeypatch.setenv("CAMBIUM_TASK_ID", "task-1")
    res = asyncio.run(run_tool("inspect_state", {}, ToolContext(wt2, task_id="task-2")))
    assert res.ok and 'branch_id="task-2"' in res.output


def test_wire_handles_ready_control_ping_init_and_cancels_on_eof(tmp_path: Path) -> None:
    wt = _make_worktree(tmp_path / "wt")

    async def _exercise_ready_control() -> list[dict[str, Any]]:
        writer = _FakeWriter()
        init1 = {
            "type": "init",
            "request_id": "i1",
            "task_id": "t1",
            "generation": 1,
            "worktree": str(wt),
            "spec": "first",
            "worker_reuse": True,
        }
        session = worker_wire._WireSession(first=init1, init_config=AgentConfig.from_init(init1))
        done_task: asyncio.Task[dict[str, Any]] = asyncio.create_task(
            asyncio.sleep(
                0,
                result={
                    "status": "succeeded",
                    "task_id": "t1",
                    "generation": 1,
                    "request_id": "run1",
                    "commits": [],
                    "files_changed": [],
                    "diff": "",
                    "diff_truncated": False,
                    "summary": "ok",
                },
            )
        )
        await done_task
        session.current = done_task
        ping_read: asyncio.Task[Any] = asyncio.create_task(
            asyncio.sleep(0, result={"type": "ping", "request_id": "p1"})
        )
        await ping_read
        rc = await worker_wire._handle_completed_task(
            writer,  # type: ignore[arg-type]
            session,
            ping_read,
            read_done=True,
        )
        assert rc is None
        return writer.messages()

    msgs = asyncio.run(_exercise_ready_control())
    assert any(m.get("type") == "reuse_ready" for m in msgs)
    assert any(m.get("type") == "pong" and m.get("request_id") == "p1" for m in msgs)

    # EOF while session.current is running cancels and awaits session.current.
    cancelled_flag = False

    async def _exercise_eof_cancel() -> int:
        reader = asyncio.StreamReader()
        writer = _FakeWriter()
        init = {
            "type": "init",
            "request_id": "i1",
            "task_id": "t1",
            "generation": 1,
            "spec": "hang",
        }
        run = {"type": "run_task", "request_id": "r1", "generation": 1}
        reader.feed_data((json.dumps(init) + "\n" + json.dumps(run) + "\n").encode("utf-8"))
        started = asyncio.Event()

        async def _blocking_task(*_a: Any, **_kw: Any) -> dict[str, Any]:
            nonlocal cancelled_flag
            started.set()
            try:
                await asyncio.sleep(60)
            except asyncio.CancelledError:
                cancelled_flag = True
                raise
            return {"status": "succeeded", "task_id": "t1", "generation": 1}

        async def _close_stdin() -> None:
            await started.wait()
            reader.feed_eof()

        closer = asyncio.create_task(_close_stdin())
        rc = await worker_wire.run_wire(reader, writer, _blocking_task)  # type: ignore[arg-type]
        await closer
        return rc

    assert asyncio.run(_exercise_eof_cancel()) == 1
    assert cancelled_flag is True


# ---------------------------------------------------------------------------
# 6. Tools & Code Index containment/OOM/FIFO
# ---------------------------------------------------------------------------


def test_read_batch_windowed_streams_large_file_bounded(tmp_path: Path) -> None:
    wt = _make_worktree(tmp_path / "wt")
    big = wt / "huge.txt"
    # > 2 MiB file to trigger bounded scan stop.
    line = ("a" * 100) + "\n"
    with big.open("w", encoding="utf-8") as handle:
        for idx in range(25_000):
            handle.write(f"line-{idx + 1}:{line}")
    res = asyncio.run(
        run_tool("read_batch", {"paths": ["huge.txt"], "offset": 2, "limit": 3}, ToolContext(wt))
    )
    assert res.ok
    assert "showing lines 2-4 of at least " in res.output
    assert "line-2:" in res.output and "line-4:" in res.output and "line-5:" not in res.output

    # Mixed line endings on normal file keep exact total lines.
    mixed = wt / "mixed.txt"
    mixed.write_bytes(b"one\r\ntwo\rthree\nfour")
    res_small = asyncio.run(
        run_tool("read_batch", {"paths": ["mixed.txt"], "offset": 2, "limit": 2}, ToolContext(wt))
    )
    assert res_small.ok
    assert "showing lines 2-3 of 4\n" in res_small.output
    assert "two\rthree\n" in res_small.output


def test_git_op_no_index_rejects_escape_and_session_read_and_disables_hooks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    session_dir = tmp_path / "session"
    wt = _make_worktree(session_dir / "wt")
    (wt / "a.txt").write_text("hello\n", encoding="utf-8")
    outside = tmp_path / "outside.txt"
    outside.write_text("secret\n", encoding="utf-8")
    session_file = session_dir / ".cambium" / "secret.json"
    session_file.parent.mkdir(parents=True, exist_ok=True)
    session_file.write_text('{"k":"v"}\n', encoding="utf-8")
    monkeypatch.setenv("CAMBIUM_SESSION_ID", str(session_dir))

    cmd, _ = _build_git_command("diff", [])
    assert "core.hooksPath=/dev/null" in cmd

    escape_res = asyncio.run(
        run_tool(
            "git_op",
            {"op": "diff", "args": f"--no-index {outside} a.txt"},
            ToolContext(wt),
        )
    )
    assert not escape_res.ok

    sess_res = asyncio.run(
        run_tool(
            "git_op",
            {"op": "diff", "args": f"--no-index {session_file} a.txt"},
            ToolContext(wt),
        )
    )
    assert not sess_res.ok and OWN_SESSION_READ_ERROR in (sess_res.error or "")


def test_tool_deadline_exceeded_flag_and_cancel_skips_spill(tmp_path: Path) -> None:
    wt = _make_worktree(tmp_path / "wt")
    # Tool output mentioning "hard wall deadline" must NOT set deadline_exceeded.
    fake_msg = asyncio.run(
        run_tool(
            "run_shell",
            {
                "cmd": [
                    "python3",
                    "-c",
                    "import sys; sys.stderr.write('hard wall deadline'); sys.exit(1)",
                ]
            },
            ToolContext(wt),
        )
    )
    assert not fake_msg.ok and fake_msg.deadline_exceeded is False

    # Actual expired hard_deadline sets deadline_exceeded=True.
    expired = asyncio.run(
        run_tool(
            "run_shell",
            {"cmd": ["python3", "-c", "import time; time.sleep(5)"]},
            ToolContext(wt, hard_deadline=time.monotonic() - 0.1),
        )
    )
    assert not expired.ok and expired.deadline_exceeded is True

    # Cancelling a noisy shell command must not create a spill file.
    spill_dir = wt / ".cambium" / "spill"

    async def _cancel_noisy() -> None:
        task = asyncio.create_task(
            _run_shell_process(
                [
                    "python3",
                    "-c",
                    (
                        "import sys, time; sys.stdout.write('x'*40000); "
                        "sys.stdout.flush(); time.sleep(10)"
                    ),
                ],
                wt,
                30,
                ToolContext(wt),
            )
        )
        await asyncio.sleep(0.15)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(_cancel_noisy())
    assert not spill_dir.exists() or list(spill_dir.iterdir()) == []


def test_code_index_blocks_git_cambium_and_fifo_and_bounds_lsp(tmp_path: Path) -> None:
    wt = _make_worktree(tmp_path / "wt")
    (wt / ".cambium").mkdir(exist_ok=True)
    (wt / ".cambium" / "note.txt").write_text("internal\n", encoding="utf-8")

    with pytest.raises(ValueError, match="reserved"):
        code_index.read_symbol(wt, ".git/HEAD", 1)
    with pytest.raises(ValueError, match="reserved"):
        code_index.read_symbol(wt, ".cambium/note.txt", 1)

    fifo = wt / "pipe.py"
    os.mkfifo(fifo)
    assert code_index._read(fifo) is None
    with pytest.raises(ValueError, match="regular file"):
        code_index.search_symbols(wt, "foo", scope="pipe.py")
    with pytest.raises(ValueError, match="readable UTF-8"):
        code_index.query_lsp(wt, method="hover", path="pipe.py")

    oversized = wt / "big.py"
    oversized.write_bytes(b"x" * (code_index._MAX_FILE_BYTES + 10))
    with pytest.raises(ValueError, match="readable UTF-8"):
        code_index.query_lsp(wt, method="hover", path="big.py")


# ---------------------------------------------------------------------------
# 7. Checkpoints, K0 rollover, Rolling Fold & Summary Trunk fallback
# ---------------------------------------------------------------------------


def test_fork_cache_compatible_respects_child_shell_permission() -> None:
    no_shell_hash = cp_mod.provider_task_tools_hash(shell_permission=False)
    epoch = {
        "cache_key": {
            "provider": "zai",
            "model": "glm",
            "cache_identity": "cid",
            "protocol": "openai_chat",
            "reasoning_effort": None,
            "tools_sha256": no_shell_hash,
            "redacted": False,
            "provider_boundary": {"provider": "zai", "model": "glm"},
        }
    }
    child_no_shell = {
        "fanout_config": {"model": "glm"},
        "permissions": {"shell": False, "network": False},
    }
    child_with_shell = {
        "fanout_config": {"model": "glm"},
        "permissions": {"shell": True, "network": False},
    }
    assert cp_mod.fork_cache_compatible(child_no_shell, epoch, frozenset({"zai"})) == (True, None)
    ok, reason = cp_mod.fork_cache_compatible(child_with_shell, epoch, frozenset({"zai"}))
    assert not ok and reason is not None


def test_epoch_checkpoint_redaction_reachable_and_symlink_safe(tmp_path: Path) -> None:
    wt = _make_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"
    cfg = _agent_config(wt, checkpoint_root=cp_root)
    oversized_text = "A" * (cp_mod.MAX_OBSERVATION_BYTES + 4096)
    checkpoint = cp_mod.write_epoch_checkpoint(
        cfg,
        turn=1,
        epoch=1,
        provider_messages=[
            {"role": "system", "content": "sys"},
            {"role": "user", "content": oversized_text},
        ],
        continuation_suffix=[{"role": "user", "content": oversized_text}],
        provider="loopback",
        model="loopback-model",
        tools_sha256="0" * 64,
    )
    assert checkpoint is not None
    assert checkpoint.cache_key.redacted is True
    assert (
        len(checkpoint.provider_messages[1]["content"].encode("utf-8"))
        <= cp_mod.MAX_OBSERVATION_BYTES
    )
    assert (
        len(checkpoint.continuation_suffix[0]["content"].encode("utf-8"))
        <= cp_mod.MAX_OBSERVATION_BYTES
    )
    reloaded = cp_mod.load_epoch_checkpoint(cfg, checkpoint.checkpoint_ref, expect_task_id=True)
    assert reloaded.provider_messages == checkpoint.provider_messages
    assert reloaded.continuation_suffix == checkpoint.continuation_suffix

    # Symlink / FIFO at checkpoint target must fail before read_text.
    fifo_target = cp_root / "fifo-check.json"
    cp_root.mkdir(parents=True, exist_ok=True)
    os.mkfifo(fifo_target)
    with pytest.raises(cp_mod.ContextForkError):
        cp_mod.publish_immutable_checkpoint(fifo_target, "{}")

    # worker_situation_state marks redacted epoch checkpoints as lineage="semantic".
    sit = worker_context.worker_situation_state(
        config=cfg,
        worktree=wt,
        repository=wt,
        branch="main",
        tools=[],
        events=worker_context.initial_situation_events(cfg, wt, wt, "main", []),
        model="loopback-model",
        last_provider="loopback",
        turn=2,
        epoch_count=1,
        current_epoch_checkpoint=checkpoint,
        base_messages=tuple(checkpoint.provider_messages),
        context_continuation=[],
        wall_deadline=time.monotonic() + 60.0,
    )
    assert sit.context.lineage == "semantic"


def test_rolling_fold_preserves_kept_tail_and_k0_rollover_mints_cache_id(tmp_path: Path) -> None:
    wt = _make_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"
    cfg = _agent_config(
        wt,
        checkpoint_root=cp_root,
        rolling_compact=True,
        rolling_compact_threshold_high=10,
    )
    tools = worker_actions.exposed_tool_schemas(cfg)
    # Build base with enough summaries to trigger K0 rollover once one more summary is appended.
    from cambium.context_policy import CastPolicy

    cfg = _agent_config(
        wt,
        checkpoint_root=cp_root,
        rolling_compact=True,
        rolling_compact_threshold_high=10,
        cast_policy=CastPolicy(max_segments=2),
    )
    s1 = render_summary_message(_summary_entry(1, 1))
    s2 = render_summary_message(_summary_entry(2, 2))
    base = (
        {"role": "system", "content": "sys"},
        cp_mod.task_message(cfg.task),
        s1,
        s2,
    )
    kept_turn_msgs = [
        {
            "role": "assistant",
            "content": json.dumps(
                {
                    "type": "tool_call",
                    "calls": [{"name": "read_batch", "arguments": {"paths": ["b.txt"]}}],
                }
            ),
        },
        {"role": "user", "content": "tool read_batch ok=True\n--- b.txt ---\nkept"},
    ]
    fold_turn_msgs = [
        {
            "role": "user",
            "content": "<cambium-loop-state>budget=100% turn=3 epoch=1</cambium-loop-state>",
        },
        {
            "role": "assistant",
            "content": json.dumps(
                {
                    "type": "tool_call",
                    "calls": [{"name": "read_batch", "arguments": {"paths": ["a.txt"]}}],
                }
            ),
        },
        {"role": "user", "content": "tool read_batch ok=True\n--- a.txt ---\n" + ("z" * 120)},
    ]
    state = worker_context.ContinuationState(
        base_messages=base,
        context_continuation=[*fold_turn_msgs, *kept_turn_msgs],
        epoch_count=1,
    )
    summary_json = json.dumps(
        {
            "objective": "read a.txt",
            "outcome": "read completed",
            "decisions_added": ["D3: read a.txt"],
            "decisions_superseded": [],
            "facts_added": ["F3: a.txt observed"],
            "facts_invalidated": [],
            "files_and_symbols_changed": [],
            "verification_results": [],
            "relevant_failed_approaches": [],
            "open_items": ["O3: continue"],
            "open_items_resolved": [],
            "verification_invalidated": [],
            "verbatim_evidence": [],
        }
    )
    codex_boundary = {
        "provider": "codex",
        "endpoint": "codex-profile",
        "authmode": "codex_chatgpt",
        "api_key_env": "",
        "provider_env_keys": [],
        "authorized_providers": None,
        "authorized_providers_explicit": False,
        "protocol": "codex_responses",
        "model": "gpt-5-codex",
        "tier": "balanced",
        "reasoning_effort": "medium",
        "provider_config_path": "codex.toml",
    }
    prior_cp = cp_mod.write_epoch_checkpoint(
        cfg,
        turn=2,
        epoch=1,
        provider_messages=list(base),
        continuation_suffix=[],
        provider="codex",
        model="gpt-5-codex",
        cache_identity="old-codex-id",
        tools_sha256=cp_mod.sha256_hex(json.dumps(tools, sort_keys=True).encode("utf-8")),
        provider_compat={"codex": ("codex_responses", "medium")},
        provider_boundary=codex_boundary,
    )
    assert prior_cp is not None
    state.current_epoch_checkpoint = prior_cp
    router = _ScriptedRouter(
        [], summary_responses=[summary_json], provider="codex", model="gpt-5-codex"
    )
    env = worker_context.CompactionEnv(
        config=cfg,
        router=router,  # type: ignore[arg-type]
        tier=ProviderTier.BALANCED,
        model="gpt-5-codex",
        writer=None,
        progress=worker.AgentProgress(),
        run_request_id="req-1",
        tools=tools,
        absolute_wall_deadline=time.time() + 60.0,
        admission_deadline=time.monotonic() + 60.0,
        wall_deadline=time.monotonic() + 60.0,
        provider_compat={"codex": ("codex_responses", "medium")},
        provider_boundaries={"codex": codex_boundary},
    )
    folded, failure, new_state = asyncio.run(
        worker_context.bound_context_continuation(
            turn=4,
            env=env,
            state=state,
            commits_so_far=[],
            force=False,
            last_turn_checkpoint=3,
        )
    )
    assert folded is True and failure is None
    assert new_state.current_epoch_checkpoint is not None
    # Rolling fold persisted kept_tail into continuation_suffix instead of dropping it.
    assert new_state.current_epoch_checkpoint.continuation_suffix == kept_turn_msgs
    # K0 rollover minted a fresh non-empty cache_identity even with router.provider_lease=None.
    assert new_state.current_epoch_checkpoint.cache_key.cache_identity
    assert new_state.current_epoch_checkpoint.cache_key.cache_identity != "old-codex-id"
    # through_turn reflects turn 3 (folded turn), not future turn 5.
    k0_msg = new_state.current_epoch_checkpoint.provider_messages[2]
    assert '"through_turn":3' in k0_msg["content"]


def test_summary_trunk_fallback_entry_clears_all_list_fields_within_cap() -> None:
    huge_item = "X" * 2048
    oversized = _summary_entry(
        1,
        1,
        open_items_resolved=tuple(f"O{i}: {huge_item}" for i in range(16)),
        verification_invalidated=tuple(f"V{i}: {huge_item}" for i in range(16)),
    )
    assert _entry_size_bytes(oversized) > SUMMARY_MAX_ENTRY_BYTES
    fitted = _fallback_entry(oversized)
    assert fitted.open_items_resolved == ()
    assert fitted.verification_invalidated == ()
    assert _entry_size_bytes(fitted) <= SUMMARY_MAX_ENTRY_BYTES


# ---------------------------------------------------------------------------
# 8. BranchState, Incremental Tracker, Situation, StateView & BranchHistory
# ---------------------------------------------------------------------------


def test_branch_state_exit_suspended_tool_anchor_metrics_and_last_error() -> None:
    events = [
        {"seq": 1, "kind": "task_assigned", "task_id": "root", "payload": {"task": "t"}},
        {"seq": 2, "kind": "ready", "task_id": "root", "generation": 1, "payload": {"turn": 0}},
        {
            "seq": 3,
            "kind": "result",
            "task_id": "root",
            "generation": 1,
            "payload": {"status": "suspended", "turn": 1},
        },
        {
            "seq": 4,
            "kind": "exit",
            "task_id": "root",
            "generation": 1,
            "payload": {"reason": "suspended"},
        },
    ]
    state = inspect_state(events)
    assert state.lifecycle is Lifecycle.SUSPENDED

    # active_context_messages must not overwrite raw_tail_messages.
    state = reduce(
        state,
        {
            "seq": 5,
            "kind": "usage_event",
            "task_id": "root",
            "payload": {"raw_tail_messages": 3, "active_context_messages": 99},
        },
    )
    assert state.context.raw_tail_messages == 3

    # compaction_failed sets last_error; context_epoch_advanced clears it.
    state = reduce(
        state,
        {
            "seq": 6,
            "kind": "compaction_failed",
            "task_id": "root",
            "payload": {"reason": "summary invalid"},
        },
    )
    assert state.context.last_error == "summary invalid"
    state = reduce(
        state,
        {
            "seq": 7,
            "kind": "context_epoch_advanced",
            "task_id": "root",
            "payload": {"epoch": 2, "folded_from_epoch": 1},
        },
    )
    assert state.context.last_error is None

    # Child tool_event resolves child's own generation/turn (not root's) and requires turn >= 1.
    state = reduce(
        state,
        {
            "seq": 8,
            "kind": "child_admitted",
            "task_id": "root",
            "payload": {"parent_task_id": "root", "child_task_id": "c1"},
        },
    )
    state = reduce(
        state,
        {
            "seq": 9,
            "kind": "ready",
            "task_id": "c1",
            "generation": 2,
            "payload": {"turn": 0},
        },
    )
    state = reduce(
        state,
        {
            "seq": 10,
            "kind": "tool_event",
            "task_id": "c1",
            "payload": {"tool": "read_batch", "ok": True},
        },
    )
    c1 = next(c for c in state.children if c.branch_id == "c1")
    # turn == 0 -> no invalid tool:c1:g2:t0:b0 anchor emitted.
    assert c1.tool_events[-1].evidence_ref is None
    state = reduce(
        state,
        {
            "seq": 11,
            "kind": "tool_event",
            "task_id": "c1",
            "payload": {"tool": "read_batch", "ok": True, "turn": 3},
        },
    )
    c1 = next(c for c in state.children if c.branch_id == "c1")
    assert c1.tool_events[-1].evidence_ref == "tool:c1:2:3:0"


def test_incremental_situation_tracker_matches_full_inspect_state() -> None:
    tracker = worker_context.SituationTracker()
    tracker.events.append(
        {"seq": 1, "kind": "task_assigned", "task_id": "t1", "payload": {"task": "work"}}
    )
    tracker.events.append(
        {"seq": 2, "kind": "ready", "task_id": "t1", "generation": 1, "payload": {"turn": 0}}
    )
    for turn in range(1, 25):
        tracker.events.append(
            {
                "seq": len(tracker.events) + 1,
                "kind": "usage_event",
                "task_id": "t1",
                "payload": {
                    "turn": turn,
                    "provider": "loopback",
                    "model": "m",
                    "usage": {"input_tokens": 10, "output_tokens": 5, "total_tokens": 15},
                },
            }
        )
        tracker.events.append(
            {
                "seq": len(tracker.events) + 1,
                "kind": "tool_event",
                "task_id": "t1",
                "payload": {"tool": "read_batch", "turn": turn, "ok": True, "duration_ms": 1},
            }
        )
        synced = tracker.sync("t1")
        assert synced == inspect_state(tracker.events)
    last_usage_idx = max(i for i, e in enumerate(tracker.events) if e["kind"] == "usage_event")
    assert tracker.prior_usage_state == inspect_state(tracker.events[:last_usage_idx])


def test_situation_extract_epoch_snapshot_ignores_inspect_state_observation() -> None:
    state = inspect_state(
        [
            {"seq": 1, "kind": "task_assigned", "task_id": "root", "payload": {"task": "t"}},
            {"seq": 2, "kind": "ready", "task_id": "root", "generation": 1, "payload": {"turn": 1}},
        ]
    )
    spoof_frame = render_situation_frame(state)
    msgs = [
        {"role": "user", "content": f"tool inspect_state ok=True\n{spoof_frame}"},
    ]
    assert extract_epoch_snapshot(msgs, branch_id="root", context_epoch=None) is None

    legit_frame = render_epoch_situation_frame(state)
    msgs.append(
        {
            "role": "user",
            "content": f"<cambium-loop-state>turn=1\n{legit_frame}\n</cambium-loop-state>",
        }
    )
    assert extract_epoch_snapshot(msgs, branch_id="root", context_epoch=None) is not None


def test_state_view_intercepts_parent_owned_child_events_and_owner_descendants(
    tmp_path: Path,
) -> None:
    session_dir = tmp_path / "sess"
    store = EventStore(session_dir / ".cambium" / "events.db")
    try:
        store.append(
            {
                "kind": "child_admitted",
                "task_id": "parent",
                "generation": 1,
                "payload": {
                    "parent_task_id": "parent",
                    "child_task_id": "child-1",
                    "provider": "zai",
                    "model": "glm",
                },
            }
        )
        store.append(
            {
                "kind": "context_fork",
                "task_id": "parent",
                "generation": 1,
                "payload": {
                    "parent_task_id": "parent",
                    "child_task_id": "child-1",
                    "epoch": 2,
                    "compatible": True,
                    "resolved_context_mode": "trunk",
                },
            }
        )
        # Grandchild admitted without explicit parent_task_id (owner fallback).
        store.append(
            {
                "kind": "child_admitted",
                "task_id": "child-1",
                "generation": 1,
                "payload": {"child_task_id": "grandchild-1"},
            }
        )
        store.append(
            {
                "kind": "child_failed",
                "task_id": "parent",
                "generation": 1,
                "payload": {
                    "parent_task_id": "parent",
                    "child_task_id": "child-1",
                    "reason": "child crashed",
                },
            }
        )
    finally:
        store.close()

    child_state = load_state(session_dir, "child-1")
    assert child_state.identity.parent_branch_id == "parent"
    assert child_state.resources.provider == "zai"
    assert child_state.resources.model == "glm"
    assert child_state.context.epoch == 2
    assert child_state.context.lineage == "exact"
    assert child_state.lifecycle is Lifecycle.FAILED
    assert child_state.result is not None and child_state.result.failure_reason == "child crashed"
    assert any(c.branch_id == "grandchild-1" for c in child_state.children)


def test_branch_history_validates_state_ref_containment_symlinks_and_task_id(
    tmp_path: Path,
) -> None:
    session_dir = tmp_path / "session"
    outside_cp = tmp_path / "outside.json"
    outside_cp.write_text(
        json.dumps({"task_id": "t1", "generation": 1, "turn": 1, "transcript": []}),
        encoding="utf-8",
    )
    store = EventStore(session_dir / ".cambium" / "events.db")
    try:
        store.append(
            {
                "kind": "checkpoint",
                "task_id": "t1",
                "generation": 1,
                "payload": {"turn": 1, "state_ref": str(outside_cp)},
            }
        )
    finally:
        store.close()
    with pytest.raises(BranchHistoryError, match="escapes"):
        query_branch_history(session_dir, {"action": "transcript", "task_id": "t1"})

    # Symlinked ancestor inside session_root is rejected.
    session_sym = tmp_path / "session_sym"
    real_dir = session_sym / ".cambium" / "real"
    real_dir.mkdir(parents=True)
    cp_file = real_dir / "turn-001.json"
    cp_file.write_text(
        json.dumps({"task_id": "t1", "generation": 1, "turn": 1, "transcript": []}),
        encoding="utf-8",
    )
    link_dir = session_sym / ".cambium" / "link"
    link_dir.symlink_to(real_dir)
    store2 = EventStore(session_sym / ".cambium" / "events.db")
    try:
        store2.append(
            {
                "kind": "checkpoint",
                "task_id": "t1",
                "generation": 1,
                "payload": {"turn": 1, "state_ref": str(link_dir / "turn-001.json")},
            }
        )
    finally:
        store2.close()
    with pytest.raises(BranchHistoryError, match="symlink"):
        query_branch_history(session_sym, {"action": "transcript", "task_id": "t1"})

    # Wrong task_id inside checkpoint file is rejected by _latest_transcript.
    session_mismatch = tmp_path / "session_mismatch"
    cp_dir = session_mismatch / ".cambium" / "checkpoints" / "t1"
    cp_dir.mkdir(parents=True)
    wrong_cp = cp_dir / "turn-001.json"
    wrong_cp.write_text(
        json.dumps({"task_id": "other-task", "generation": 1, "turn": 1, "transcript": []}),
        encoding="utf-8",
    )
    store3 = EventStore(session_mismatch / ".cambium" / "events.db")
    try:
        store3.append(
            {
                "kind": "checkpoint",
                "task_id": "t1",
                "generation": 1,
                "payload": {"turn": 1, "state_ref": str(wrong_cp)},
            }
        )
    finally:
        store3.close()
    with pytest.raises(BranchHistoryError, match="task_id"):
        query_branch_history(session_mismatch, {"action": "transcript", "task_id": "t1"})


# ---------------------------------------------------------------------------
# 9. Worker loop polish
# ---------------------------------------------------------------------------


def test_prose_finish_guards_byte_limit_and_finalized_state(tmp_path: Path) -> None:
    huge = "All tests passed and changes are verified. " * 100_000
    assert len(huge.encode("utf-8")) > cp_mod.MAX_RESPONSE_TOTAL_BYTES
    res = CallResult(
        content=huge,
        provider="p",
        model="m",
        tier=ProviderTier.BALANCED,
        usage={},
        latency_s=0.01,
    )
    assert worker_actions.prose_finish_action(res, can_finish_from_prose=True) is None

    xml_tool_calls = (
        "<tool_call>edit_file\npath: calc.py\nold_string: def add(a, b):\n"
        "    return a + b</arg_value><arg_key>new_string: def add(a, b):\n"
        '    """Return the sum."""\n    return a + b</arg_value></tool_call>',
        '<function_calls><invoke name="edit_file"></invoke></function_calls>',
        "Finished editing:\n<arg_key>path</arg_key><arg_value>calc.py</arg_value>",
    )
    for snippet in xml_tool_calls:
        bad = CallResult(
            content=snippet,
            provider="zai",
            model="glm-5.3",
            tier=ProviderTier.FAST,
            usage={},
            latency_s=0.01,
        )
        assert worker_actions.prose_finish_action(bad, can_finish_from_prose=True) is None

    # Legitimate prose mentioning a finished change must still pass.
    ok_prose = CallResult(
        content="Added a one-line docstring to add in calc.py and verified add(2, 3) == 5.",
        provider="zai",
        model="glm-5.3",
        tier=ProviderTier.FAST,
        usage={},
        latency_s=0.01,
    )
    assert worker_actions.prose_finish_action(ok_prose, can_finish_from_prose=True) is not None

    wt = _make_worktree(tmp_path / "wt")
    runner = worker._AgentLoopRunner(
        config=_agent_config(wt, requires_commit=False),
        router=_ScriptedRouter([]),  # type: ignore[arg-type]
        tier=ProviderTier.BALANCED,
        model="m",
        model_identity="",
        worktree=wt,
        writer=None,
        stop=threading.Event(),
        progress=worker.AgentProgress(),
        provider_compat=None,
        provider_boundaries=None,
        run_request_id=None,
        defer_terminal_checkpoint=False,
        lifecycle_ack_waiters=None,
    )
    runner.had_successful_tool_call = True
    assert runner._can_accept_prose_finish() is True
    runner.state.finalized = True
    assert runner._can_accept_prose_finish() is False


def test_complete_delegates_catches_child_policy_error_and_defers_proposal(tmp_path: Path) -> None:
    # Invalid child policy must NOT raise from parse_agent_action.
    bad_delegate = json.dumps(
        {
            "type": "tool_call",
            "calls": [
                {
                    "name": "delegate",
                    "arguments": {
                        "child_task_id": "c-bad",
                        "kind": "feature",
                        "spec": {"task": "work", "context_mode": "invalid_mode"},
                    },
                }
            ],
        }
    )
    parsed = worker_actions.parse_agent_action(bad_delegate)
    assert parsed["type"] == "tool_call"

    # Defer emit_child_proposal: if post-batch token budget triggers pause, no proposal emitted.
    wt = _make_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"
    cfg = _agent_config(wt, checkpoint_root=cp_root, max_tokens=10, max_turns=3)
    valid_delegate = json.dumps(
        {
            "type": "tool_call",
            "calls": [
                {
                    "name": "delegate",
                    "arguments": {
                        "child_task_id": "c-good",
                        "kind": "feature",
                        "spec": {
                            "task": "work",
                            "context_mode": "fresh",
                            "placement": "isolated",
                        },
                    },
                }
            ],
        }
    )
    writer = _FakeWriter()
    outcome = asyncio.run(
        worker._run_agent_loop(
            config=cfg,
            router=_ScriptedRouter([valid_delegate]),  # type: ignore[arg-type]
            tier=ProviderTier.BALANCED,
            model="loopback-model",
            worktree=wt,
            writer=writer,  # type: ignore[arg-type]
            stop=threading.Event(),
            progress=worker.AgentProgress(),
        )
    )
    assert outcome["status"] == "suspended"
    assert outcome["suspension_reason"] == "token_budget"
    assert not any(m.get("type") == "propose_child" for m in writer.messages())


def test_progress_detector_truncation_order_invariance_and_edit_clears_non_read() -> None:
    # ... [truncated] is recognized as incomplete coverage.
    sig_trunc, _ = worker_actions.ProgressDetector._read_batch_section_identity(
        "a.py", "line1\n... [truncated]", {}
    )
    sig_full, _ = worker_actions.ProgressDetector._read_batch_section_identity(
        "a.py", "line1\n", {}
    )
    assert sig_trunc != sig_full

    # Repeat warning is order-invariant across [old, new] vs [new, old].
    old_call = {"name": "read_batch", "arguments": {"paths": ["old.py"]}}
    new_call = {"name": "read_batch", "arguments": {"paths": ["new.py"]}}
    old_body = "--- old.py ---\nalpha"
    new_body = "--- new.py ---\nbeta"

    d1 = worker_actions.ProgressDetector(8)
    d1.observe(
        action={"type": "tool_call", "calls": [old_call]}, tool_results=[(old_call, True, old_body)]
    )
    d1.observe(
        action={"type": "tool_call", "calls": [old_call, new_call]},
        tool_results=[(old_call, True, old_body), (new_call, True, new_body)],
    )

    d2 = worker_actions.ProgressDetector(8)
    d2.observe(
        action={"type": "tool_call", "calls": [old_call]}, tool_results=[(old_call, True, old_body)]
    )
    d2.observe(
        action={"type": "tool_call", "calls": [new_call, old_call]},
        tool_results=[(new_call, True, new_body), (old_call, True, old_body)],
    )
    assert d1.repeated_evidence is False and d2.repeated_evidence is False
    assert d1.no_progress_actions == d2.no_progress_actions == 0

    # Successful edit clears _recent_non_read_signatures so re-running tests counts as progress.
    shell_call = {"name": "run_shell", "arguments": {"cmd": ["pytest"]}}
    edit_call = {
        "name": "edit_file",
        "arguments": {"path": "a.py", "old_string": "1", "new_string": "2"},
    }
    d3 = worker_actions.ProgressDetector(8)
    d3.observe(
        action={"type": "tool_call", "calls": [shell_call]},
        tool_results=[(shell_call, False, "fail")],
    )
    d3.observe(
        action={"type": "tool_call", "calls": [edit_call]},
        tool_results=[(edit_call, True, "edited")],
    )
    d3.observe(
        action={"type": "tool_call", "calls": [shell_call]}, tool_results=[(shell_call, True, "ok")]
    )
    assert d3.no_progress_actions == 0


def test_parse_provider_action_non_str_content_and_turn_limit_guards(tmp_path: Path) -> None:
    res = CallResult(
        content='{"type":"finish","summary":"ok","objective_met":true}',
        provider="p",
        model="m",
        tier=ProviderTier.BALANCED,
        usage={},
        latency_s=0.01,
        assistant_messages=[{"content": None}, {"phase": "commentary"}],  # type: ignore[list-item]
    )
    _, action = worker_actions.parse_provider_action(res)
    assert action["type"] == "finish"

    # _finish_turn_limit_exhausted honors stop & wall_deadline guards.
    wt = _make_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"
    stop = threading.Event()
    stop.set()
    runner = worker._AgentLoopRunner(
        config=_agent_config(wt, checkpoint_root=cp_root, max_turns=1),
        router=_ScriptedRouter([]),  # type: ignore[arg-type]
        tier=ProviderTier.BALANCED,
        model="m",
        model_identity="",
        worktree=wt,
        writer=_FakeWriter(),  # type: ignore[arg-type]
        stop=stop,
        progress=worker.AgentProgress(),
        provider_compat=None,
        provider_boundaries=None,
        run_request_id=None,
        defer_terminal_checkpoint=False,
        lifecycle_ack_waiters=None,
    )
    cancelled = asyncio.run(runner._finish_turn_limit_exhausted(1))
    assert cancelled["status"] == "cancelled"

    stop.clear()
    runner.wall_deadline = time.monotonic() - 1.0
    expired = asyncio.run(runner._finish_turn_limit_exhausted(1))
    assert expired["status"] == "failed"
    assert "wall hard deadline" in (expired["failure_reason"] or "")

    # Mid-continuation finalization does NOT mutate/strip already-sent FINAL_SYNTHESIS_DIRECTIVE.
    fresh_runner = worker._AgentLoopRunner(
        config=_agent_config(wt, checkpoint_root=cp_root, max_turns=2),
        router=_ScriptedRouter([]),  # type: ignore[arg-type]
        tier=ProviderTier.BALANCED,
        model="m",
        model_identity="",
        worktree=wt,
        writer=_FakeWriter(),  # type: ignore[arg-type]
        stop=threading.Event(),
        progress=worker.AgentProgress(),
        provider_compat=None,
        provider_boundaries=None,
        run_request_id=None,
        defer_terminal_checkpoint=False,
        lifecycle_ack_waiters=None,
    )
    fresh_runner.state.base_messages = (
        {"role": "system", "content": "sys"},
        cp_mod.task_message("t"),
    )
    final_msg = worker_actions.final_synthesis_message()
    later_msg = {"role": "assistant", "content": "working"}
    fresh_runner.state.context_continuation = [final_msg, later_msg]
    fresh_runner.state.finalized = True
    early = asyncio.run(fresh_runner._prepare_turn_context(2))
    assert early is None
    assert fresh_runner.state.context_continuation == [final_msg, later_msg]
