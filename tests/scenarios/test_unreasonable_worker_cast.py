"""Regression tests for Slice 3 worker, CAST, checkpoints, interactive, and oneshot fixes."""

from __future__ import annotations

import asyncio
import json
import subprocess
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from cambium import checkpoints, oneshot, worker, worker_context, worker_wire
from cambium.auth import AuthStore
from cambium.branch_state import (
    Authority,
    BranchState,
    Child,
    Context,
    Identity,
    Lifecycle,
)
from cambium.checkpoints import (
    MAX_ENVELOPE_ITEMS,
    MAX_OBSERVATION_BYTES,
    ContextForkError,
    fit_checkpoint_message,
    join_checkpoint_payload,
    load_turn_checkpoint,
    tools_sha256,
    write_epoch_checkpoint,
)
from cambium.context_policy import CastLineage, CastState, InitContext, cast_step
from cambium.diffundo import (
    CallResult,
    Diffundo,
    ProviderConfig,
    ProviderError,
    ProviderOutcome,
    ProviderTier,
)
from cambium.fencing import write_generation
from cambium.interactive import InteractiveSession
from cambium.interactive_state import (
    INTERACTIVE_SCHEMA,
    INTERACTIVE_TASK_ID,
    ContextSeed,
    InteractiveSessionError,
    advance_manifest_anchor,
    atomic_json,
)
from cambium.provider_config import AuthMode, Protocol
from cambium.situation import (
    SituationFrameLimits,
    _apply_frame,
    _delta_anchor_rows,
    _delta_children_rows,
    _merge_children,
    _situation_blocks,
    extract_epoch_snapshot,
    render_delta_situation_frame,
    render_epoch_situation_frame,
    snapshot_from_state,
)
from cambium.summary_trunk import (
    _K0_OBJECTIVE,
    SUMMARY_ENTRY_CLOSE,
    SUMMARY_ENTRY_OPEN,
    SUMMARY_ENTRY_PROVENANCE,
    SummaryEntry,
    SummaryExpectation,
    SummaryTrunkError,
    _next_semantic_labels,
    build_summary_request,
    k0_entry,
    parse_summary_message,
    parse_summary_response,
    render_summary_message,
)
from cambium.worker_actions import (
    canonical_action_message,
    exposed_tool_schemas,
    parent_envelope_message,
)
from cambium.worker_config import (
    MAX_SUMMARY_CHARS,
    MAX_TOOL_EVENT_ERROR_CHARS,
    AgentConfig,
)


class _FakeWriter:
    def __init__(self) -> None:
        self.frames: list[dict[str, Any]] = []

    def write(self, data: bytes) -> None:
        self.frames.append(json.loads(data.decode("utf-8")))

    async def drain(self) -> None:
        return None


def _make_git_worktree(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-b", "main"], cwd=path, check=True, capture_output=True)
    subprocess.run(
        ["git", "config", "user.email", "test@example.com"],
        cwd=path,
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "config", "user.name", "Test User"],
        cwd=path,
        check=True,
        capture_output=True,
    )
    (path / "README.md").write_text("seed\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=path, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=path, check=True, capture_output=True)
    return path


def _agent_config(
    worktree: Path,
    *,
    checkpoint_root: Path | None = None,
    task_id: str = "task-s3",
    max_turns: int = 10,
    max_tokens: int = 100_000,
    context_reuse: bool = True,
    provider_env_keys: tuple[str, ...] = (),
    resume: dict[str, Any] | None = None,
) -> AgentConfig:
    return AgentConfig(
        task_id=task_id,
        generation=1,
        task="slice 3 test",
        worktree=worktree,
        base_commit=None,
        fanout_config=None,
        max_turns=max_turns,
        max_tokens=max_tokens,
        shell_permission=True,
        network_permission=False,
        heartbeat_interval_s=1.0,
        max_wall_s=60.0,
        checkpoint_root=checkpoint_root,
        context_reuse=context_reuse,
        provider_env_keys=provider_env_keys,
        resume=resume,
    )


def _summary_entry(seq: int, turn: int, **kwargs: Any) -> SummaryEntry:
    defaults: dict[str, Any] = {
        "type": "summary_entry",
        "sequence": seq,
        "source_sha256": f"{seq:064x}",
        "source_message_count": 2,
        "through_turn": turn,
        "objective": "obj",
        "outcome": "done",
        "decisions_added": (),
        "decisions_superseded": (),
        "facts_added": (),
        "facts_invalidated": (),
        "files_and_symbols_changed": (),
        "verification_results": (),
        "relevant_failed_approaches": (),
        "open_items": (),
        "open_items_resolved": (),
        "verification_invalidated": (),
        "verbatim_evidence": (),
    }
    defaults.update(kwargs)
    return SummaryEntry(**defaults)


def _make_provider(
    name: str = "p1",
    *,
    model: str = "m1",
    base_url: str = "https://api.example.com/v1",
    auth: AuthMode = AuthMode.API_KEY,
    api_key_env: str = "P1_API_KEY",
    protocol: Protocol = Protocol.CHAT_COMPLETIONS,
    enabled: bool = True,
    supports_native_tools: bool = False,
    supports_prompt_cache_key: bool = False,
    reasoning_effort: str | None = None,
) -> ProviderConfig:
    return ProviderConfig(
        name=name,
        tier=ProviderTier.STRONG,
        model=model,
        base_url=base_url,
        auth=auth,
        api_key_env=api_key_env,
        protocol=protocol,
        enabled=enabled,
        supports_native_tools=supports_native_tools,
        supports_prompt_cache_key=supports_prompt_cache_key,
        reasoning_effort=reasoning_effort,
    )


class _ScriptedRouter:
    def __init__(self, responses: list[CallResult | Exception]) -> None:
        self._responses = list(responses)
        self.calls: list[dict[str, Any]] = []
        self.cache_identity = ""
        self.provider_lease = None

    def declared_model(self, _provider: str) -> str | None:
        return None

    async def call(self, _tier: Any, prompt: dict[str, Any], **_kwargs: Any) -> CallResult:
        self.calls.append(prompt)
        item = self._responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def _make_runner(
    config: AgentConfig,
    router: Any,
    worktree: Path,
    writer: _FakeWriter | None = None,
) -> worker._AgentLoopRunner:
    return worker._AgentLoopRunner(
        config=config,
        router=router,
        tier=ProviderTier.STRONG,
        model="m1",
        model_identity="m1",
        worktree=worktree,
        writer=writer,  # type: ignore[arg-type]
        stop=worker_wire.CancellationEvent(),
        progress=worker.AgentProgress(),
        provider_compat={"p1": (Protocol.CHAT_COMPLETIONS.value, None)},
        provider_boundaries={},
        run_request_id="req-s3",
        defer_terminal_checkpoint=False,
        lifecycle_ack_waiters=None,
    )


# ---------------------------------------------------------------------------
# 1. UTF-8 byte caps & JSON serialization
# ---------------------------------------------------------------------------


def test_utf8_summary_caps_and_ensure_ascii_false(tmp_path: Path) -> None:
    utf8_summary = "é" * MAX_SUMMARY_CHARS  # 2x bytes vs chars
    env = worker_wire.loop_result_envelope(
        {"summary": utf8_summary},
        status="succeeded",
        failure_reason=None,
        requires_commit=False,
    )
    assert len(env["summary"].encode("utf-8")) <= MAX_SUMMARY_CHARS

    suspended = worker._apply_suspended_outcome(
        dict(env),
        {"epoch": 1, "checkpoint_ref": "task/epoch-001.json", "summary": utf8_summary},
    )
    assert len(suspended["summary"].encode("utf-8")) <= MAX_SUMMARY_CHARS

    wt = _make_git_worktree(tmp_path / "wt")
    write_generation(wt, 1)
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=wt, text=True).strip()
    cfg = replace(_agent_config(wt), base_commit=head, requires_commit=False)
    final = worker_wire.finalize_worktree(
        run={"scratch_repo": str(wt)},
        config=cfg,
        worktree=wt,
        generation=1,
        worker_identity="id1",
        stop=worker_wire.CancellationEvent(),
        loop_outcome={"status": "succeeded", "summary": utf8_summary},
        write_final_checkpoint=lambda _sha: None,
    )
    assert final["status"] == "succeeded"
    assert len(final["summary"].encode("utf-8")) <= MAX_SUMMARY_CHARS

    msg = canonical_action_message(
        {"type": "finish", "summary": "café 日本語", "objective_met": True}
    )
    assert "café 日本語" in msg["content"]
    assert "\\u" not in msg["content"]

    cp_root = tmp_path / "cp"
    cp_cfg = _agent_config(wt, checkpoint_root=cp_root)
    cp = write_epoch_checkpoint(
        cp_cfg,
        turn=1,
        epoch=1,
        provider_messages=[{"role": "system", "content": "café 日本語"}],
        continuation_suffix=[],
        provider="p1",
        model="m1",
        tools_sha256="0" * 64,
    )
    assert cp is not None
    raw = (cp_root / cp.checkpoint_ref).read_text(encoding="utf-8")
    assert "café 日本語" in raw
    assert "\\u" not in raw


def test_parent_envelope_message_bounds_large_lists_for_checkpoint_fit() -> None:
    huge_files = [f"src/very/long/path/module_{i:04d}_component.py" for i in range(4_000)]
    huge_commits = [f"{i:040x}" for i in range(2_000)]
    msg = parent_envelope_message(
        {
            "parent_task_id": "parent-1",
            "status": "succeeded",
            "summary": "completed work " * 500,
            "files_changed": huge_files,
            "commits": huge_commits,
        }
    )
    assert len(msg["content"].encode("utf-8")) <= MAX_OBSERVATION_BYTES
    assert "more)" in msg["content"]
    fitted = fit_checkpoint_message(msg)
    assert len(fitted["content"].encode("utf-8")) <= MAX_OBSERVATION_BYTES


# ---------------------------------------------------------------------------
# 2. Secret redaction in _tool_event_error_snippet
# ---------------------------------------------------------------------------


def test_tool_event_error_snippet_sanitizes_before_redaction_and_catches_oauth_and_auth(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("TEST_PROVIDER_KEY", "sk-1234567890abcdef")
    monkeypatch.setenv("CAMBIUM_OAUTH_ACCESS_ALPHA", "oauth-access-secret-999")
    monkeypatch.setenv("CAMBIUM_OAUTH_ACCOUNT_ALPHA", "oauth-account-secret-888")
    cfg = _agent_config(tmp_path, provider_env_keys=("TEST_PROVIDER_KEY",))

    raw = (
        "key=sk-1234\x1b[0m567890abcdef "
        "acc=oauth-access-secret-999 "
        "acct=oauth-account-secret-888 "
        "Authorization: Bearer tok_bearer_secret "
        "Basic dXNlcjpwYXNz "
        "Basic authentication failed "
        "https://user:p@ss@host.example/path"
    )
    snippet = worker_wire._tool_event_error_snippet(raw, cfg)
    assert snippet is not None
    assert len(snippet.encode("utf-8")) <= MAX_TOOL_EVENT_ERROR_CHARS
    assert "sk-1234567890abcdef" not in snippet
    assert "oauth-access-secret-999" not in snippet
    assert "oauth-account-secret-888" not in snippet
    assert "tok_bearer_secret" not in snippet
    assert "dXNlcjpwYXNz" not in snippet
    assert "user:p@ss" not in snippet
    assert "@ss@" not in snippet
    assert "https://[REDACTED]@host.example/path" in snippet
    assert "Basic authentication failed" in snippet


# ---------------------------------------------------------------------------
# 3. Checkpoint admitted_child_task_ids, redacted latching & K0 cache_identity
# ---------------------------------------------------------------------------


def test_write_epoch_checkpoint_dedups_and_bounds_extracted_children(tmp_path: Path) -> None:
    wt = _make_git_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"
    cfg = _agent_config(wt, checkpoint_root=cp_root)
    calls = [
        {"name": "delegate", "arguments": {"child_task_id": f"child-{i % 20:02d}", "spec": {}}}
        for i in range(25)
    ]
    messages = [
        {"role": "system", "content": "sys"},
        {"role": "assistant", "content": json.dumps({"type": "tool_call", "calls": calls})},
    ]
    cp = write_epoch_checkpoint(
        cfg,
        turn=1,
        epoch=1,
        provider_messages=messages,
        continuation_suffix=[],
        admitted_child_task_ids=None,
        provider="p1",
        model="m1",
        tools_sha256="0" * 64,
    )
    assert cp is not None
    assert len(cp.admitted_child_task_ids) == MAX_ENVELOPE_ITEMS
    assert cp.admitted_child_task_ids[-1] == "child-19"
    assert cp.admitted_child_task_ids[0] == "child-04"


def test_commit_compaction_epoch_preserves_prior_children_and_latches_redacted(
    tmp_path: Path,
) -> None:
    wt = _make_git_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"
    cfg = _agent_config(wt, checkpoint_root=cp_root)
    tools = exposed_tool_schemas(cfg)
    prior_cp = write_epoch_checkpoint(
        cfg,
        turn=1,
        epoch=1,
        provider_messages=[{"role": "system", "content": "sys"}, {"role": "user", "content": "u"}],
        continuation_suffix=[],
        admitted_child_task_ids=["old-1", "old-2"],
        provider="p1",
        model="m1",
        tools_sha256=tools_sha256(tools),
        inherited_redacted=True,
    )
    assert prior_cp is not None
    router = _ScriptedRouter([])
    env = worker_context.CompactionEnv(
        config=cfg,
        router=router,  # type: ignore[arg-type]
        tier=ProviderTier.STRONG,
        model="m1",
        writer=None,
        progress=worker.AgentProgress(),
        tools=tools,
        provider_compat={"p1": (Protocol.CHAT_COMPLETIONS.value, None)},
        provider_boundaries={},
        absolute_wall_deadline=9e9,
        admission_deadline=9e9,
        wall_deadline=9e9,
        inherited_redacted=False,
    )
    state = worker_context.ContinuationState(
        base_messages=({"role": "system", "content": "sys"}, {"role": "user", "content": "u"}),
        current_epoch_checkpoint=prior_cp,
        epoch_count=1,
    )
    fold_tail = [
        {
            "role": "assistant",
            "content": json.dumps(
                {
                    "type": "tool_call",
                    "calls": [
                        {"name": "delegate", "arguments": {"child_task_id": "new-1", "spec": {}}}
                    ],
                }
            ),
        }
    ]
    _trunk, verified, rollover = asyncio.run(
        worker_context._commit_compaction_epoch(
            env=env,
            turn=2,
            prior_epoch=1,
            trunk_messages=list(state.base_messages),
            fold_tail=fold_tail,
            kept_tail=[],
            summary_entry=_summary_entry(1, 2),
            code_changed=False,
            verified_after_change=False,
            verification_failed=False,
            no_progress_actions=0,
            state=state,
        )
    )
    assert rollover is None
    assert verified.admitted_child_task_ids == ["old-1", "old-2", "new-1"]
    assert verified.cache_key.redacted is True


def test_pre_fold_checkpoint_propagates_redacted_into_cast_state(tmp_path: Path) -> None:
    wt = _make_git_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"
    cfg = _agent_config(wt, checkpoint_root=cp_root)
    runner = _make_runner(cfg, _ScriptedRouter([]), wt)
    runner.state.base_messages = ({"role": "system", "content": "sys"},)
    runner.state.context_continuation = [
        {"role": "user", "content": "x" * (MAX_OBSERVATION_BYTES + 100)}
    ]
    runner.state.cast_state, _ = cast_step(
        CastState(), InitContext(epoch=0, lineage=CastLineage.EXACT, redacted=False)
    )
    call_result = CallResult(
        content="{}",
        provider="p1",
        model="m1",
        tier=ProviderTier.STRONG,
        latency_s=0.1,
        usage={"total_tokens": 10},
    )
    cp = asyncio.run(runner._write_delegate_pre_fold_checkpoint(1, call_result, emit_event=False))
    assert cp is not None
    assert cp.cache_key.redacted is True
    assert runner.state.cast_state.redacted is True


def test_rollover_cache_identity_supports_prompt_cache_key_without_boundary_extra_keys(
    tmp_path: Path,
) -> None:
    wt = _make_git_worktree(tmp_path / "wt")
    cfg = _agent_config(wt)
    provider = _make_provider(
        "p1",
        model="m1",
        base_url="https://custom.provider.local/v1",
        supports_prompt_cache_key=True,
    )
    router = Diffundo([provider])
    boundary = checkpoints.provider_boundary(
        cfg, provider, provider_config_path=tmp_path / "providers.json"
    )
    assert "supports_prompt_cache_key" not in boundary
    new_id = worker_context._compute_rollover_cache_identity(
        config=cfg,
        coding_provider="p1",
        checkpoint_model="m1",
        prior_cache_identity="cambium-old",
        checkpoint_boundary=boundary,
        provider_compat={"p1": (Protocol.CHAT_COMPLETIONS.value, None)},
        router=router,
    )
    assert new_id.startswith("cambium-")
    assert new_id != "cambium-old"
    worker_context._rotate_router_cache_identity(router, new_id)
    assert router._opencode_session_id == new_id


# ---------------------------------------------------------------------------
# 4. Worker loop edge cases
# ---------------------------------------------------------------------------


def test_handle_provider_call_error_uses_max_tokens_not_soft_cap(tmp_path: Path) -> None:
    wt = _make_git_worktree(tmp_path / "wt")
    cfg = _agent_config(wt, max_tokens=100)
    err = ProviderError("p1", ProviderOutcome.ERROR, "upstream boom", http_status=500)
    runner = _make_runner(cfg, _ScriptedRouter([]), wt)
    runner.final_synthesis_call = True
    runner.state.budget_new_tokens = 95  # >= soft_cap (90), < max_tokens (100)
    res_under = asyncio.run(runner._handle_provider_call_error(err, 2, [err], {"messages": []}, {}))
    assert res_under["failure_reason"] != "token budget exceeded"
    assert "token budget exceeded" not in res_under["failure_reason"]

    runner.state.budget_new_tokens = 100
    res_at_cap = asyncio.run(
        runner._handle_provider_call_error(err, 2, [err], {"messages": []}, {})
    )
    assert res_at_cap["failure_reason"] == "token budget exceeded"


def test_armed_final_synthesis_runs_within_finalization_cap(tmp_path: Path) -> None:
    wt = _make_git_worktree(tmp_path / "wt")
    cfg = _agent_config(wt, max_tokens=100)
    runner = _make_runner(cfg, _ScriptedRouter([]), wt)
    runner.state.base_messages = ({"role": "system", "content": "sys"},)
    runner.state.cast_state, _ = cast_step(
        CastState(), InitContext(epoch=0, lineage=CastLineage.FRESH, redacted=False)
    )
    runner.state.budget_new_tokens = 95  # >= soft_cap (90)
    runner._arm_finalization(1)
    assert runner.state.cast_state.finalization_armed is True
    runner.state.budget_new_tokens = 120  # > max_tokens (100), <= finalization_cap (4100)
    runner.final_synthesis_call = True  # matches _run_single_turn
    assert runner._token_budget_exhausted_for_turn(at_prepare=False) is False
    assert runner._token_budget_exhausted_for_turn(at_prepare=True) is False
    runner._final_synthesis_attempted = True
    assert runner._token_budget_exhausted_for_turn(at_prepare=False) is True
    assert runner._token_budget_exhausted_for_turn(at_prepare=True) is False
    runner.state.budget_new_tokens = (runner.finalization_cap or 0) + 1
    assert runner._token_budget_exhausted_for_turn(at_prepare=True) is True


def test_delegate_without_checkpoint_root_emits_propose_child(tmp_path: Path) -> None:
    wt = _make_git_worktree(tmp_path / "wt")
    cfg = _agent_config(wt, checkpoint_root=None, context_reuse=True)
    writer = _FakeWriter()
    delegate_action = {
        "type": "tool_call",
        "calls": [
            {
                "name": "delegate",
                "arguments": {
                    "child_task_id": "c-no-cp",
                    "kind": "investigation",
                    "spec": {"task": "inspect"},
                },
            }
        ],
    }
    runner = _make_runner(cfg, _ScriptedRouter([]), wt, writer=writer)
    runner.state.base_messages = ({"role": "system", "content": "sys"},)
    call_result = CallResult(
        content=json.dumps(delegate_action),
        provider="p1",
        model="m1",
        tier=ProviderTier.STRONG,
        latency_s=0.1,
        usage={"total_tokens": 10},
    )
    out = asyncio.run(
        runner._handle_tool_calls(
            1,
            call_result,
            delegate_action,
            canonical_action_message(delegate_action),
            delegate_action["calls"],
        )
    )
    assert out is None
    proposals = [m for m in writer.frames if m.get("type") == "propose_child"]
    assert len(proposals) == 1
    assert proposals[0]["child_task_id"] == "c-no-cp"


def test_mixed_delegate_restores_state_and_skips_pre_fold_event_on_semantic_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    wt = _make_git_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"
    cfg = _agent_config(wt, checkpoint_root=cp_root, context_reuse=True)
    writer = _FakeWriter()
    runner = _make_runner(cfg, _ScriptedRouter([]), wt, writer=writer)
    runner.state.base_messages = ({"role": "system", "content": "sys"},)
    runner.state.cast_state, _ = cast_step(
        CastState(), InitContext(epoch=0, lineage=CastLineage.EXACT, redacted=False)
    )
    prior_cp = runner.state.current_epoch_checkpoint
    prior_epoch = runner.state.epoch_count
    prior_cast = runner.state.cast_state

    async def _fail_fold(_turn: int) -> tuple[Any, dict[str, Any]]:
        return None, {"status": "failed", "failure_reason": "compaction_failed: boom"}

    monkeypatch.setattr(runner, "_fold_for_semantic_delegate", _fail_fold)
    call_result = CallResult(
        content="{}",
        provider="p1",
        model="m1",
        tier=ProviderTier.STRONG,
        latency_s=0.1,
        usage={"total_tokens": 5},
    )
    outcome = asyncio.run(
        runner._suspend_for_delegate(
            1,
            call_result,
            [
                {"child_task_id": "t1", "spec": {"context_mode": "trunk"}},
                {"child_task_id": "s1", "spec": {"context_mode": "semantic"}},
            ],
        )
    )
    assert outcome is not None and outcome["status"] == "failed"
    assert not [m for m in writer.frames if m.get("type") == "context_checkpoint"]
    assert runner.state.current_epoch_checkpoint == prior_cp
    assert runner.state.epoch_count == prior_epoch
    assert runner.state.cast_state == prior_cast


def test_last_turn_checkpoint_zero_and_resumed_turn0_compaction_fails_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    wt = _make_git_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"
    cfg = _agent_config(wt, checkpoint_root=cp_root)
    runner = _make_runner(cfg, _ScriptedRouter([]), wt)
    runner.state.base_messages = ({"role": "system", "content": "sys"},)
    runner.last_turn_checkpoint = 0
    assert runner._completed_turn_before(3) == 0

    runner.turn_checkpoint_resumed = True
    runner.turn_checkpoint = {"turn": 0, "suspension_reason": "compaction"}

    async def _pause_at_cap(_turn: int, *, force: bool = False) -> tuple[bool, Any]:
        del force
        return False, worker_context.CompactionPause(
            "deferred", "task-s3/turn-000.json", 0, at_message_cap=True
        )

    monkeypatch.setattr(runner, "_bound_context", _pause_at_cap)
    out = asyncio.run(runner._prepare_turn_context(1))
    assert out is not None
    assert out["status"] == "failed"
    assert "compaction_failed" in out["failure_reason"]


# ---------------------------------------------------------------------------
# 5. CAST algebra, SituationFrame, checkpoints, interactive & oneshot
# ---------------------------------------------------------------------------


def test_summary_trunk_k0_sentinel_strict_json_and_hwm_preservation() -> None:
    exp = SummaryExpectation(
        sequence=1,
        source_sha256="a" * 64,
        source_message_count=1,
        through_turn=1,
    )
    with pytest.raises(SummaryTrunkError, match="reserved K0 sentinel"):
        parse_summary_response(
            json.dumps({"objective": _K0_OBJECTIVE, "outcome": "spoof"}),
            exp,
        )

    dup_payload = (
        SUMMARY_ENTRY_OPEN
        + SUMMARY_ENTRY_PROVENANCE
        + json.dumps(
            {
                "type": "summary_entry",
                "sequence": 1,
                "source_sha256": "a" * 64,
                "source_message_count": 1,
                "through_turn": 1,
                "objective": "o",
                "outcome": "ok",
            }
        )[:-1]
        + ',"objective":"dup"}'
        + SUMMARY_ENTRY_CLOSE
    )
    with pytest.raises(SummaryTrunkError, match="duplicate"):
        parse_summary_message({"role": "user", "content": dup_payload})

    nan_payload = (
        SUMMARY_ENTRY_OPEN
        + SUMMARY_ENTRY_PROVENANCE
        + '{"type":"summary_entry","sequence":1,"source_sha256":"'
        + "a" * 64
        + '","source_message_count":1,"through_turn":1,"objective":"o","outcome":"ok","x":NaN}'
        + SUMMARY_ENTRY_CLOSE
    )
    with pytest.raises(SummaryTrunkError, match="non-standard"):
        parse_summary_message({"role": "user", "content": nan_payload})

    e1 = _summary_entry(
        1,
        1,
        decisions_added=("D5: old",),
        facts_added=("F9: old",),
        open_items=("O4: todo",),
        verification_results=("V7: pass",),
    )
    e2 = _summary_entry(
        2,
        2,
        decisions_superseded=("D5",),
        facts_invalidated=("F9",),
        open_items_resolved=("O4",),
        verification_invalidated=("V7",),
    )
    k0 = k0_entry([e1, e2])
    assert _next_semantic_labels([k0]) == "D=D6, F=F10, O=O5, V=V8"
    # Chained K0 rollover keeps high-water marks.
    k0_2 = k0_entry([k0, _summary_entry(2, 3, facts_added=("F10: new",))])
    assert _next_semantic_labels([k0_2]) == "D=D6, F=F11, O=O5, V=V8"
    # Round-trips through render/parse without new schema keys.
    parsed = parse_summary_message(render_summary_message(k0_2))
    assert parsed is not None
    assert _next_semantic_labels([parsed]) == "D=D6, F=F11, O=O5, V=V8"
    req, _ = build_summary_request(
        [
            {"role": "system", "content": "s"},
            {"role": "user", "content": "t"},
            render_summary_message(k0_2),
        ],
        [{"role": "user", "content": "next"}],
        through_turn=4,
    )
    assert "D=D6, F=F11, O=O5, V=V8" in req["messages"][-1]["content"]


def test_situation_children_removal_anchor_delta_and_truncated_section() -> None:
    limits = SituationFrameLimits()
    c1 = Child(branch_id="c1", admission_index=1)
    c2 = Child(branch_id="c2", admission_index=2)
    base_state = BranchState(
        identity=Identity(branch_id="root", generation=1, lifecycle=Lifecycle.ACTIVE),
        context=Context(epoch=0),
        authority=Authority(repo="r", worktree="w", branch="b"),
        children=(c1, c2),
        anchors=tuple(f"a-{i:02d}" for i in range(12)),
    )
    prev_snap = snapshot_from_state(base_state)
    removed_child_state = replace(base_state, children=(c2,))
    child_delta = _delta_children_rows(
        snapshot_from_state(removed_child_state), prev_snap, limits=limits
    )
    assert child_delta[0] == "  cleared: true"
    assert _merge_children(prev_snap.children_rows, child_delta) == (
        snapshot_from_state(removed_child_state).children_rows
    )

    # Adding a 13th anchor to a non-truncated 12-anchor snapshot emits the new anchor.
    added_anchor_state = replace(base_state, anchors=(*base_state.anchors, "z-13"))
    anchor_delta = _delta_anchor_rows(added_anchor_state, prev_snap, limits=limits)
    assert anchor_delta == ["  anchor[0]: z-13"]

    # Removing an anchor clears and re-emits remaining anchors.
    removed_anchor_state = replace(base_state, anchors=base_state.anchors[1:])
    removed_delta = _delta_anchor_rows(removed_anchor_state, prev_snap, limits=limits)
    assert removed_delta[0] == "  cleared: true"
    merged_snap = _apply_frame(prev_snap, {"ANCHORS": removed_delta})
    assert merged_snap.anchors == removed_anchor_state.anchors

    # Truncated-only sections are omitted from parsed blocks so base state isn't wiped.
    msg = {
        "role": "user",
        "content": (
            "<cambium-loop-state>turn=2\n"
            '<cambium-situation version="2" mode="delta" branch_id="root" context_epoch="0">\n'
            "OPEN\n"
            "  [truncated OPEN; branch_history(action=tools) for recorded evidence]\n"
            "</cambium-situation>\n"
            "</cambium-loop-state>"
        ),
    }
    blocks = _situation_blocks([msg])
    assert "OPEN" not in blocks[0][1]

    # Epoch truncation followed by identical state still produces empty anchor delta.
    big_state = replace(base_state, anchors=tuple(f"a-{i:02d}" for i in range(25)))
    big_frame = render_epoch_situation_frame(big_state)
    big_snap = extract_epoch_snapshot(
        [
            {
                "role": "user",
                "content": f"<cambium-loop-state>turn=1\n{big_frame}</cambium-loop-state>",
            }
        ],
        branch_id="root",
        context_epoch=0,
    )
    assert big_snap is not None and big_snap.anchors_truncated is True
    assert "ANCHORS" not in render_delta_situation_frame(big_state, big_snap)


def test_checkpoints_hardening(tmp_path: Path) -> None:
    assert checkpoints._is_finite_number(10**400) is False
    # Wire-only epoch dicts without created_at stay compatible by contract.
    assert checkpoints._check_fork_cache_ttl({}, max_age_s=60.0, now=100.0) is None
    assert (
        checkpoints._check_fork_cache_ttl({"created_at": "bad"}, max_age_s=60.0, now=100.0)
        is not None
    )
    assert (
        checkpoints._check_fork_cache_ttl({"created_at": 10**400}, max_age_s=60.0, now=100.0)
        is not None
    )

    boundary = {
        "provider": "p1",
        "model": "m1",
        "endpoint": "https://a.example.com/v1",
        "authmode": "api_key",
        "supports_native_tools": False,
    }
    cache_key = {
        "provider_boundary": boundary,
        "protocol": "chat_completions",
        "reasoning_effort": None,
    }
    assert (
        checkpoints._check_fork_boundary_fields(
            {"endpoint": "https://b.example.com/v1"}, cache_key, "p1", "m1"
        )
        is not None
    )
    assert (
        checkpoints._check_fork_boundary_fields(
            {"authmode": "codex_chatgpt"}, cache_key, "p1", "m1"
        )
        is not None
    )

    with pytest.raises(ContextForkError):
        join_checkpoint_payload({"schema": 2, "content": {}, "meta": {}, "extra": 1})
    with pytest.raises(ContextForkError):
        join_checkpoint_payload(
            {
                "schema": 2,
                "content": {"provider_messages": [], "continuation_suffix": []},
                "meta": {"provider_messages": []},
            }
        )

    cp_root = tmp_path / "cp"
    task_dir = cp_root / "task-a"
    task_dir.mkdir(parents=True)
    bad_deferral = {
        "schema": checkpoints.CHECKPOINT_SCHEMA,
        "task_id": "task-a",
        "task": "t",
        "generation": 1,
        "turn": 1,
        "transcript": [],
        "usage": {},
        "commits_so_far": [],
        "workspace_hash": "0" * 64,
        "no_progress_actions": 0,
        "compaction_deferred": True,
        "consecutive_compaction_deferrals": 0,
    }
    (task_dir / "turn-001.json").write_text(json.dumps(bad_deferral), encoding="utf-8")
    cfg = _agent_config(tmp_path, checkpoint_root=cp_root, task_id="task-a")
    with pytest.raises(ContextForkError, match="deferral count"):
        load_turn_checkpoint(cfg, "task-a/turn-001.json")

    parent_epoch_ref = {
        **bad_deferral,
        "consecutive_compaction_deferrals": 1,
        "epoch_checkpoint_ref": f"parent-task/epoch-001-{'0' * 16}-{'1' * 16}.json",
    }
    (task_dir / "turn-001.json").write_text(json.dumps(parent_epoch_ref), encoding="utf-8")
    assert (
        load_turn_checkpoint(cfg, "task-a/turn-001.json")["epoch_checkpoint_ref"]
        == (parent_epoch_ref["epoch_checkpoint_ref"])
    )

    bad_epoch_ref = {
        **bad_deferral,
        "consecutive_compaction_deferrals": 1,
        "epoch_checkpoint_ref": "../evil/epoch-001-0000000000000000-1111111111111111.json",
    }
    (task_dir / "turn-001.json").write_text(json.dumps(bad_epoch_ref), encoding="utf-8")
    with pytest.raises(ContextForkError):
        load_turn_checkpoint(cfg, "task-a/turn-001.json")


def test_interactive_serving_deferral_boundary_checks_anchor_and_deleted_seed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    root = tmp_path / "session"
    p_file = tmp_path / "providers.json"
    p_file.write_text(
        json.dumps(
            {
                "providers": [
                    {
                        "name": "p1",
                        "tier": "strong",
                        "model": "m1",
                        "base_url": "https://api.example.com/v1",
                        "auth": "api_key",
                        "api_key_env": "CAMBIUM_PROVIDER_P1_API_KEY",
                        "protocol": "chat_completions",
                        "supports_native_tools": True,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    session = InteractiveSession(
        oneshot.OneShotConfig(repo=repo, session_root=root, provider_config_path=p_file)
    )
    turn = session.prepare_turn("hello")
    session.observe_event(
        turn,
        {
            "kind": "usage_event",
            "task_id": INTERACTIVE_TASK_ID,
            "generation": 1,
            "payload": {"provider": "p1", "model": "m1", "call_kind": "agent"},
        },
    )
    session.complete_turn(turn, succeeded=False)
    manifest = json.loads((root / ".cambium" / "interactive.json").read_text(encoding="utf-8"))
    assert manifest["provider_preference"] is None

    bad_seed = ContextSeed(
        source_session=root,
        checkpoint_ref="r/epoch-001.json",
        descriptor={
            "provider_boundary": {
                "endpoint": "https://other.example.com/v1",
                "authmode": "api_key",
                "protocol": "chat_completions",
                "supports_native_tools": True,
            }
        },
        provider="p1",
        model="m1",
        epoch=1,
    )
    session._provider_preference = "p1"
    session._model_preference = "m1"
    assert session._seed_fork_compatible(bad_seed) is False

    # advance_manifest_anchor rejects mismatched task_id / generation.
    anchor, seen = advance_manifest_anchor(
        bad_seed,
        bad_seed,
        True,
        {"kind": "context_epoch_advanced", "task_id": "other", "generation": 1},
        {"folded_from_epoch": 1},
        replace(bad_seed, epoch=2),
        expected_generation=1,
    )
    assert anchor == bad_seed and seen is True
    anchor2, seen2 = advance_manifest_anchor(
        bad_seed,
        bad_seed,
        True,
        {"kind": "context_epoch_advanced", "task_id": INTERACTIVE_TASK_ID, "generation": 2},
        {"folded_from_epoch": 1},
        replace(bad_seed, epoch=2),
        expected_generation=1,
    )
    assert anchor2 == bad_seed and seen2 is True

    # Stale manifest with deleted checkpoint file opens and resets cleanly, fails in prepare_turn.
    stale_root = tmp_path / "stale-session"
    atomic_json(
        stale_root / ".cambium" / "interactive.json",
        {
            "schema": INTERACTIVE_SCHEMA,
            "repo": str(repo.resolve()),
            "turn": 1,
            "branch_generation": 1,
            "branch_start_turn": 0,
            "seed": {
                "source_session": str(stale_root / "turn-0001"),
                "checkpoint_ref": f"interactive-main/epoch-001-{'0' * 16}-{'1' * 16}.json",
                "descriptor": {},
                "provider": "p1",
                "model": "m1",
                "epoch": 1,
            },
            "provider_preference": None,
            "model_preference": None,
            "model_preferences": {},
        },
    )
    stale_session = InteractiveSession(oneshot.OneShotConfig(repo=repo, session_root=stale_root))
    with pytest.raises(InteractiveSessionError, match="missing"):
        stale_session.prepare_turn("should fail")
    stale_session.reset()
    prepared = stale_session.prepare_turn("works after reset")
    assert prepared.number == 2


def test_oneshot_routing_state_path_and_env_key_filters(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from cambium import routing

    fake_home = tmp_path / "fake-home"
    monkeypatch.setattr(routing, "effective_home", lambda: fake_home)
    monkeypatch.setattr(
        routing, "DEFAULT_ROUTING_STATE_PATH", routing._IMPORT_DEFAULT_ROUTING_STATE_PATH
    )
    monkeypatch.delenv("CAMBIUM_ROUTING_STATE", raising=False)
    assert (
        oneshot.routing_state_path(oneshot.OneShotConfig(), tmp_path)
        == fake_home / ".config" / "cambium" / "routing-state.json"
    )

    p_file = tmp_path / "providers.json"
    p_file.write_text(
        json.dumps(
            {
                "providers": [
                    {
                        "name": "disabled-p",
                        "tier": "strong",
                        "model": "m1",
                        "base_url": "https://api.example.com/v1",
                        "auth": "api_key",
                        "api_key_env": "CAMBIUM_PROVIDER_DISABLED_P_API_KEY",
                        "protocol": "chat_completions",
                        "enabled": False,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    cfg = oneshot.OneShotConfig(
        provider_config_path=p_file,
        provider_env_keys=("CAMBIUM_PROVIDER_DISABLED_P_API_KEY",),
    )
    with pytest.raises(ValueError, match="disabled or unauthorized"):
        oneshot._resolve_env_key_providers(cfg, AuthStore(tmp_path / "auth.json"), {})

    p_file.write_text(
        json.dumps(
            {
                "providers": [
                    {
                        "name": "ok-p",
                        "tier": "strong",
                        "model": "m1",
                        "base_url": "https://api.example.com/v1",
                        "auth": "api_key",
                        "api_key_env": "CAMBIUM_PROVIDER_OK_P_API_KEY",
                        "protocol": "chat_completions",
                        "enabled": True,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    cfg_unauth = oneshot.OneShotConfig(
        provider_config_path=p_file,
        provider_env_keys=("CAMBIUM_PROVIDER_OK_P_API_KEY",),
        authorized_providers=("other-p",),
    )
    with pytest.raises(ValueError, match="disabled or unauthorized"):
        oneshot._resolve_env_key_providers(cfg_unauth, AuthStore(tmp_path / "auth.json"), {})
