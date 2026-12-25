"""Targeted regression tests for Wave 3C supervisor, worker_config, schemas, and tools fixes."""

from __future__ import annotations

import asyncio
import json
import subprocess
import time
from dataclasses import asdict
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from cambium.checkpoints import (
    provider_boundary,
    provider_task_tools_hash,
    write_epoch_checkpoint,
)
from cambium.provider_config import load_providers
from cambium.routing import DebtStore, LaneState, ProviderDebt
from cambium.schemas import TOOL_SCHEMAS, validate_tool_call
from cambium.store import EventStore
from cambium.summary_trunk import (
    append_summary_entry,
    build_summary_request,
    parse_summary_response,
)
from cambium.supervisor import _Runtime
from cambium.supervisor_children import (
    admit_child,
    pin_fork_child,
    resolve_assignment,
)
from cambium.supervisor_generation import (
    GenerationState,
    WorkerHandle,
    _handle_context_checkpoint_message,
    _handle_context_epoch_advanced_message,
)
from cambium.supervisor_plan import (
    _derive_spread_candidates,
    build_child_spec,
    resolve_model_candidates,
)
from cambium.supervisor_wire import invalid_propose_child_fields
from cambium.tools import ToolContext, _delegate, run_tool
from cambium.worker_config import (
    AgentConfig,
    apply_fanout_reasoning_effort,
    validate_resume,
)


def _init_repo(repo: Path) -> str:
    repo.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-q", "-b", "main", str(repo)], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@example.com"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "Test"], check=True)
    (repo / "README.md").write_text("seed\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "README.md"], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "seed"], check=True)
    return subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()


def _write_providers(path: Path, entries: list[dict[str, Any]]) -> Path:
    path.write_text(json.dumps({"providers": entries}), encoding="utf-8")
    return path


def _provider_env_key(name: str) -> str:
    return f"CAMBIUM_PROVIDER_{name.upper().replace('-', '_')}_API_KEY"


def _provider_entry(
    name: str,
    model: str,
    *,
    tier: str = "strong",
    enabled: bool = True,
    max_in_flight: int = 2,
    rpm: int = 60,
) -> dict[str, Any]:
    return {
        "name": name,
        "tier": tier,
        "protocol": "chat_completions",
        "auth": "api_key",
        "base_url": f"https://{name}.example.test/v1",
        "model": model,
        "api_key_env": _provider_env_key(name),
        "enabled": enabled,
        "max_in_flight": max_in_flight,
        "rpm": rpm,
    }


def _make_agent_config(
    *,
    session: Path,
    worktree: Path,
    task_id: str = "root",
    generation: int = 1,
    authorized_providers: tuple[str, ...] = ("prov-a",),
    provider_env_keys: tuple[str, ...] = (),
    fanout_config: dict[str, Any] | None = None,
) -> AgentConfig:
    return AgentConfig(
        task_id=task_id,
        generation=generation,
        task="solve task",
        worktree=worktree,
        base_commit=None,
        fanout_config=fanout_config,
        max_turns=10,
        max_tokens=100_000,
        shell_permission=True,
        network_permission=False,
        heartbeat_interval_s=1.0,
        max_wall_s=60.0,
        checkpoint_root=session / ".cambium" / "checkpoints",
        provider_env_keys=provider_env_keys,
        authorized_providers=authorized_providers,
        authorized_providers_explicit=True,
    )


def _write_epoch(
    *,
    session: Path,
    worktree: Path,
    providers_path: Path,
    provider_name: str,
    model: str,
    messages: list[dict[str, Any]],
    fanout_config: dict[str, Any] | None = None,
    authorized_providers: tuple[str, ...] = ("prov-a",),
    provider_env_keys: tuple[str, ...] = (),
    epoch: int = 1,
    turn: int = 2,
    task_id: str = "root",
    generation: int = 1,
) -> dict[str, Any]:
    config = _make_agent_config(
        session=session,
        worktree=worktree,
        task_id=task_id,
        generation=generation,
        authorized_providers=authorized_providers,
        provider_env_keys=provider_env_keys,
        fanout_config=fanout_config,
    )
    providers = apply_fanout_reasoning_effort(load_providers(providers_path), fanout_config)
    configured = next(item for item in providers if item.name == provider_name)
    boundary = provider_boundary(config, configured, provider_config_path=providers_path)
    saved = write_epoch_checkpoint(
        config,
        epoch=epoch,
        turn=turn,
        provider_messages=messages,
        continuation_suffix=[],
        admitted_child_task_ids=[],
        provider=provider_name,
        model=model,
        tools_sha256=provider_task_tools_hash(shell_permission=True),
        cache_identity=f"cid-{provider_name}",
        provider_compat={provider_name: (configured.protocol.value, configured.reasoning_effort)},
        provider_boundary=boundary,
        inherited_redacted=False,
        code_changed=False,
        verified_after_change=False,
        verification_failed=False,
        no_progress_actions=0,
        budget_new_tokens=0,
        previous_prompt_tokens=0,
        cumulative_usage={},
        wall_deadline=1_000.0,
    )
    assert saved is not None
    return {
        "epoch": saved.epoch,
        "turn": saved.turn,
        "checkpoint_ref": saved.checkpoint_ref,
        "cache_key": asdict(saved.cache_key),
    }


def _summary_trunk_messages() -> list[dict[str, Any]]:
    head = [
        {"role": "system", "content": "stable system"},
        {"role": "user", "content": "<cambium-task>\nTask: solve task\n</cambium-task>"},
    ]
    raw = [
        {"role": "assistant", "content": "inspected files"},
        {"role": "user", "content": "observed output"},
    ]
    _, expected = build_summary_request(head, raw, through_turn=2)
    entry = parse_summary_response(
        json.dumps({"objective": "solve task", "outcome": "summarized"}),
        expected,
        raw_tail=raw,
    )
    return append_summary_entry(head, entry)


def _gen_state(
    task_id: str, generation: int, worktree: Path, loop: asyncio.AbstractEventLoop
) -> GenerationState:
    return GenerationState(
        task_id=task_id,
        spec={"task_id": task_id},
        handle=WorkerHandle(task_id, generation),
        worktree=worktree,
        generation=generation,
        loop=loop,
        wall_admission_deadline=1_000.0,
        wall_deadline=1_120.0,
        cmd=[],
        env={},
        init_rid="init-1",
        init_msg={},
        proc=SimpleNamespace(returncode=None),  # type: ignore[arg-type]
        messages=asyncio.Queue(),
        heartbeat_timeout=30.0,
        run_rid="run-1",
    )


def _parent_spec(
    repo: Path,
    providers_path: Path,
    base: str,
    *,
    fanout_config: dict[str, Any] | None = None,
    authorized_providers: list[str] | None = None,
    assigned_provider: str = "prov-a",
    provider_pinned: bool = False,
) -> dict[str, Any]:
    spec: dict[str, Any] = {
        "task_id": "root",
        "task": "root task",
        "repo": str(repo),
        "worktree_path": str(repo),
        "branch": "main",
        "base_commit": base,
        "worker": "cambium-worker",
        "provider_config_path": str(providers_path),
        "provider_env_keys": [_provider_env_key("prov-a"), _provider_env_key("prov-b")],
        "authorized_providers": authorized_providers or ["prov-a", "prov-b"],
        "authorized_providers_explicit": True,
        "assigned_provider": assigned_provider,
        "fanout_config": fanout_config or {"tier": "strong", "model": "model-a"},
    }
    if provider_pinned:
        spec["_provider_pinned"] = True
    return spec


# ---------------------------------------------------------------------------
# 1. First-fold folded_from_epoch == 0 & mixed-batch checkpoint_ref seam
# ---------------------------------------------------------------------------


def test_first_fold_zero_to_one_accepted_and_stale_transitions_rejected(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo)
    session = tmp_path / "session"
    providers_path = _write_providers(
        tmp_path / "providers.json", [_provider_entry("prov-a", "model-a")]
    )
    epoch1 = _write_epoch(
        session=session,
        worktree=repo,
        providers_path=providers_path,
        provider_name="prov-a",
        model="model-a",
        messages=_summary_trunk_messages(),
        fanout_config={"tier": "strong", "model": "model-a"},
        epoch=1,
        turn=2,
    )
    events: list[dict[str, Any]] = []
    runtime = _Runtime(
        session,
        None,
        events.append,
        provider_environment={_provider_env_key("prov-a"): "sk-test-1234567890"},
    )

    async def exercise() -> None:
        host = runtime._generation_host()
        state = _gen_state("root", 1, repo, asyncio.get_running_loop())

        # Stale transitions when active is None must still be rejected.
        for bad_from, bad_to in ((1, 2), (0, 2)):
            await _handle_context_epoch_advanced_message(
                host,
                state,
                {
                    "type": "context_epoch_advanced",
                    "request_id": "run-1",
                    "task_id": "root",
                    "generation": 1,
                    "epoch": bad_to,
                    "turn": 2,
                    "checkpoint_ref": epoch1["checkpoint_ref"],
                    "cache_key": epoch1["cache_key"],
                    "folded_from_epoch": bad_from,
                    "reason": "rolling threshold",
                },
            )
        assert "root" not in runtime._task_epochs
        assert sum(1 for e in events if e["kind"] == "protocol") == 2

        # Fresh-task first fold (active is None, folded_from_epoch=0 -> epoch=1) is accepted.
        first_msg = {
            "type": "context_epoch_advanced",
            "request_id": "run-1",
            "task_id": "root",
            "generation": 1,
            "epoch": 1,
            "turn": 2,
            "checkpoint_ref": epoch1["checkpoint_ref"],
            "cache_key": epoch1["cache_key"],
            "folded_from_epoch": 0,
            "reason": "rolling threshold",
        }
        await _handle_context_epoch_advanced_message(host, state, first_msg)
        assert runtime._task_epochs["root"]["epoch"] == 1
        assert runtime._task_epochs["root"]["checkpoint_ref"] == epoch1["checkpoint_ref"]
        advanced = [e for e in events if e["kind"] == "context_epoch_advanced"]
        assert len(advanced) == 1
        assert advanced[0]["payload"]["folded_from_epoch"] == 0

        # Replaying 0 -> 1 once epoch 1 is active must be rejected as stale.
        await _handle_context_epoch_advanced_message(host, state, first_msg)
        assert len([e for e in events if e["kind"] == "context_epoch_advanced"]) == 1
        assert sum(1 for e in events if e["kind"] == "protocol") == 3

    asyncio.run(exercise())


def test_propose_child_checkpoint_ref_validation_and_mixed_batch_routing(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    base = _init_repo(repo)
    session = tmp_path / "session"
    providers_path = _write_providers(
        tmp_path / "providers.json",
        [_provider_entry("prov-a", "model-a"), _provider_entry("prov-b", "model-b")],
    )
    raw_messages = [
        {"role": "system", "content": "stable system"},
        {"role": "user", "content": "<cambium-task>\nTask: solve task\n</cambium-task>"},
        {"role": "assistant", "content": "working on repo"},
    ]
    env_keys = (_provider_env_key("prov-a"), _provider_env_key("prov-b"))
    pre_fold = _write_epoch(
        session=session,
        worktree=repo,
        providers_path=providers_path,
        provider_name="prov-a",
        model="model-a",
        messages=raw_messages,
        fanout_config={"tier": "strong", "model": "model-a"},
        authorized_providers=("prov-a", "prov-b"),
        provider_env_keys=env_keys,
        epoch=1,
        turn=2,
    )
    post_fold = _write_epoch(
        session=session,
        worktree=repo,
        providers_path=providers_path,
        provider_name="prov-a",
        model="model-a",
        messages=_summary_trunk_messages(),
        fanout_config={"tier": "strong", "model": "model-a"},
        authorized_providers=("prov-a", "prov-b"),
        provider_env_keys=env_keys,
        epoch=2,
        turn=2,
    )

    # Wire validation: optional checkpoint_ref is validated with validate_checkpoint_ref_shape.
    base_proposal: dict[str, Any] = {
        "type": "propose_child",
        "request_id": "req-1",
        "parent_task_id": "root",
        "child_task_id": "c-trunk",
        "kind": "feature",
        "spec": {"task": "subtask"},
    }
    assert invalid_propose_child_fields(base_proposal) == []
    assert (
        invalid_propose_child_fields(
            {**base_proposal, "checkpoint_ref": pre_fold["checkpoint_ref"]}
        )
        == []
    )
    for bad_ref in ("", None, 42, "../escape.json", "root/turn-001.json", "bad-ref"):
        assert "checkpoint_ref" in invalid_propose_child_fields(
            {**base_proposal, "checkpoint_ref": bad_ref}
        )

    # Record pre_fold via context_checkpoint then post_fold via context_epoch_advanced,
    # then admit a mixed trunk + semantic batch against the same parent runtime.
    env = {
        _provider_env_key("prov-a"): "sk-test-a-1234567890",
        _provider_env_key("prov-b"): "sk-test-b-1234567890",
    }
    events: list[dict[str, Any]] = []
    runtime = _Runtime(session, None, events.append, provider_environment=env)
    parent = _parent_spec(repo, providers_path, base)
    runtime._session_tasks.append(
        {"task_id": "root", "kind": "feature", "depends_on": [], "spec": parent}
    )
    parent_envelope = {
        "parent_task_id": None,
        "unified_diff": "",
        "diff_truncated": False,
        "summary": "parent suspended",
        "metric_score": None,
        "metric_breakdown": {},
        "commits": [],
        "files_changed": [],
        "status": "suspended",
    }

    async def noop_supervise(spec: dict[str, Any]) -> None:
        return None

    async def exercise() -> None:
        gen_host = runtime._generation_host()
        state = _gen_state("root", 1, repo, asyncio.get_running_loop())
        await _handle_context_checkpoint_message(
            gen_host,
            state,
            {
                "type": "context_checkpoint",
                "request_id": "run-1",
                "task_id": "root",
                "generation": 1,
                **pre_fold,
            },
        )
        await _handle_context_epoch_advanced_message(
            gen_host,
            state,
            {
                "type": "context_epoch_advanced",
                "request_id": "run-1",
                "task_id": "root",
                "generation": 1,
                **post_fold,
                "folded_from_epoch": 1,
                "reason": "pre_semantic_delegate",
            },
        )
        assert runtime._task_epochs["root"]["checkpoint_ref"] == post_fold["checkpoint_ref"]

        async with asyncio.TaskGroup() as group:
            runtime._task_group = group
            child_host = runtime._child_host()
            child_host_with_noop = type(child_host)(
                **{
                    field: (
                        noop_supervise if field == "supervise_task" else getattr(child_host, field)
                    )
                    for field in child_host.__dataclass_fields__
                }
            )
            trunk_ids = await admit_child(
                child_host_with_noop,
                parent,
                {
                    "child_task_id": "c-trunk",
                    "kind": "feature",
                    "checkpoint_ref": pre_fold["checkpoint_ref"],
                    "spec": {
                        "task": "exact trunk child",
                        "context_mode": "trunk",
                        "placement": "inherit",
                    },
                },
                parent_envelope,
            )
            semantic_ids = await admit_child(
                child_host_with_noop,
                parent,
                {
                    "child_task_id": "c-semantic",
                    "kind": "feature",
                    "checkpoint_ref": post_fold["checkpoint_ref"],
                    "spec": {
                        "task": "semantic child",
                        "context_mode": "semantic",
                        "placement": "spread",
                    },
                },
                parent_envelope,
            )
            assert trunk_ids == ["c-trunk"]
            assert semantic_ids == ["c-semantic"]

        specs = {entry["task_id"]: entry["spec"] for entry in runtime._session_tasks}
        assert specs["c-trunk"]["context_fork"]["checkpoint_ref"] == pre_fold["checkpoint_ref"]
        assert specs["c-trunk"]["fanout_config"]["strict_pin"] is True
        assert specs["c-semantic"]["summary_trunk_ref"] == post_fold["checkpoint_ref"]
        assert "strict_pin" not in specs["c-semantic"]["fanout_config"]

    asyncio.run(exercise())


# ---------------------------------------------------------------------------
# 2. R6 Security & Spread Fixes
# ---------------------------------------------------------------------------


def test_build_child_spec_strips_untrusted_internal_keys_and_strict_pin_inheritance(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    base = _init_repo(repo)
    session = tmp_path / "session"
    providers_path = _write_providers(
        tmp_path / "providers.json",
        [_provider_entry("prov-a", "model-a"), _provider_entry("prov-b", "model-b")],
    )
    envelope = {
        "parent_task_id": None,
        "unified_diff": "",
        "diff_truncated": False,
        "summary": "",
        "metric_score": None,
        "metric_breakdown": {},
        "commits": [],
        "files_changed": [],
        "status": "suspended",
    }

    # Pinned parent: untrusted proposal cannot spoof _provider_pinned=False or internal keys.
    pinned_parent = _parent_spec(
        repo,
        providers_path,
        base,
        fanout_config={"tier": "strong", "model": "model-a", "strict_pin": True},
        provider_pinned=True,
    )
    pinned_child = build_child_spec(
        session,
        pinned_parent,
        {
            "child_task_id": "c-pinned",
            "kind": "feature",
            "spec": {
                "task": "child work",
                "context_mode": "semantic",
                "placement": "spread",
                "_provider_pinned": False,
                "_supervisor_pinned_lane": False,
                "_spread_fallback_model": True,
                "context_fork": {"checkpoint_ref": "forged"},
                "summary_trunk_ref": "forged",
                "resume": {"checkpoint_ref": "forged"},
            },
        },
        envelope,
    )
    assert pinned_child["_provider_pinned"] is True
    assert pinned_child["_supervisor_pinned_lane"] is True
    assert pinned_child["assigned_provider"] == "prov-a"
    assert "_spread_fallback_model" not in pinned_child
    assert "context_fork" not in pinned_child
    assert "summary_trunk_ref" not in pinned_child
    assert "resume" not in pinned_child
    # Non-trunk child must NOT inherit trunk parent's strict_pin=True.
    assert "strict_pin" not in pinned_child["fanout_config"]

    # Unpinned trunk parent: untrusted proposal cannot inject internal keys;
    # strict_pin is stripped for non-trunk grandchildren.
    unpinned_trunk_parent = _parent_spec(
        repo,
        providers_path,
        base,
        fanout_config={"tier": "strong", "model": "model-a", "strict_pin": True},
        provider_pinned=False,
    )
    for mode, placement in (("semantic", "inherit"), ("fresh", "inherit"), (None, None)):
        raw_spec: dict[str, Any] = {
            "task": "grandchild",
            "_provider_pinned": True,
            "_supervisor_pinned_lane": True,
            "_spread_fallback_model": True,
        }
        if mode is not None:
            raw_spec["context_mode"] = mode
            raw_spec["placement"] = placement
        grandchild = build_child_spec(
            session,
            unpinned_trunk_parent,
            {"child_task_id": f"gc-{mode or 'legacy'}", "kind": "feature", "spec": raw_spec},
            envelope,
        )
        assert grandchild["_provider_pinned"] is False
        assert "_supervisor_pinned_lane" not in grandchild
        assert "_spread_fallback_model" not in grandchild
        assert "strict_pin" not in grandchild["fanout_config"]

    # Trunk grandchild retains strict_pin from parent (and apply_exact_fork sets it).
    trunk_grandchild = build_child_spec(
        session,
        unpinned_trunk_parent,
        {
            "child_task_id": "gc-trunk",
            "kind": "feature",
            "spec": {"task": "trunk grandchild", "context_mode": "trunk", "placement": "inherit"},
        },
        envelope,
    )
    assert trunk_grandchild["fanout_config"]["strict_pin"] is True


def test_legacy_semantic_branch_preserves_pinned_provider_and_clears_unpinned_lane(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    base = _init_repo(repo)
    session = tmp_path / "session"
    providers_path = _write_providers(
        tmp_path / "providers.json",
        [_provider_entry("prov-a", "model-a"), _provider_entry("prov-b", "model-b")],
    )
    summary_epoch = _write_epoch(
        session=session,
        worktree=repo,
        providers_path=providers_path,
        provider_name="prov-a",
        model="model-a",
        messages=_summary_trunk_messages(),
        fanout_config={"tier": "strong", "model": "model-a"},
        authorized_providers=("prov-a", "prov-b"),
        epoch=1,
        turn=2,
    )
    # Force incompatibility (e.g. redacted=True) so legacy undeclared child takes semantic fallback.
    incompatible_epoch = {
        **summary_epoch,
        "cache_key": {**summary_epoch["cache_key"], "redacted": True},
    }
    env = {
        _provider_env_key("prov-a"): "sk-test-a-1234567890",
        _provider_env_key("prov-b"): "sk-test-b-1234567890",
    }
    runtime = _Runtime(
        session,
        None,
        provider_environment=env,
        debt_store=DebtStore(tmp_path / "routing-state.json"),
    )
    runtime._task_epochs["root"] = incompatible_epoch

    # Case 1: pinned run preserves assigned_provider and _supervisor_pinned_lane;
    # reserve_assigned_lane succeeds.
    pinned_child: dict[str, Any] = {
        "task_id": "c-legacy-pinned",
        "task": "legacy pinned child",
        "repo": str(repo),
        "worktree_path": str(session / "children" / "c-legacy-pinned"),
        "branch": "main--c-legacy-pinned",
        "base_commit": base,
        "provider_config_path": str(providers_path),
        "provider_env_keys": [_provider_env_key("prov-a"), _provider_env_key("prov-b")],
        "authorized_providers": ["prov-a", "prov-b"],
        "authorized_providers_explicit": True,
        "assigned_provider": "prov-a",
        "_provider_pinned": True,
        "_supervisor_pinned_lane": True,
        "fanout_config": {"tier": "strong", "model": "model-a", "provider": "prov-a"},
    }
    host = runtime._child_host()
    asyncio.run(pin_fork_child(host, pinned_child, "root", "c-legacy-pinned", "feature"))
    assert pinned_child["summary_trunk_ref"] == summary_epoch["checkpoint_ref"]
    assert pinned_child["assigned_provider"] == "prov-a"
    assert pinned_child["_supervisor_pinned_lane"] is True
    resolve_assignment(host, pinned_child)
    assert pinned_child["_lane_reserved"] is True

    # Case 2: unpinned child pops assigned_provider AND clears _supervisor_pinned_lane
    # so resolve_assignment never crashes.
    unpinned_child: dict[str, Any] = {
        "task_id": "c-legacy-unpinned",
        "task": "legacy unpinned child",
        "repo": str(repo),
        "worktree_path": str(session / "children" / "c-legacy-unpinned"),
        "branch": "main--c-legacy-unpinned",
        "base_commit": base,
        "provider_config_path": str(providers_path),
        "provider_env_keys": [_provider_env_key("prov-a"), _provider_env_key("prov-b")],
        "authorized_providers": ["prov-a", "prov-b"],
        "authorized_providers_explicit": True,
        "assigned_provider": "prov-a",
        "_supervisor_pinned_lane": True,
        "model_candidates": ["model-a", "model-b"],
        "fanout_config": {"tier": "strong"},
    }
    asyncio.run(pin_fork_child(host, unpinned_child, "root", "c-legacy-unpinned", "feature"))
    assert unpinned_child["summary_trunk_ref"] == summary_epoch["checkpoint_ref"]
    assert "assigned_provider" not in unpinned_child
    assert "_supervisor_pinned_lane" not in unpinned_child
    resolve_assignment(host, unpinned_child)
    assert unpinned_child["assigned_provider"] in {"prov-a", "prov-b"}
    assert unpinned_child["_lane_reserved"] is True


def test_spread_skips_disabled_and_quarantined_providers_and_falls_back_cleanly(
    tmp_path: Path,
) -> None:
    providers_path = _write_providers(
        tmp_path / "providers.json",
        [
            _provider_entry("prov-a", "model-a", tier="strong", enabled=True, max_in_flight=2),
            _provider_entry("prov-b", "model-b", tier="strong", enabled=False, max_in_flight=2),
            _provider_entry("prov-c", "model-c", tier="strong", enabled=True, max_in_flight=2),
            _provider_entry("prov-d", "model-d", tier="strong", enabled=True, max_in_flight=2),
        ],
    )
    loaded = load_providers(providers_path)
    debt = {
        "prov-c": ProviderDebt(disable_reason="auth_error:401", disable_at=time.time()),
    }
    # _derive_spread_candidates skips disabled prov-b and quarantined prov-c.
    derived, tier = _derive_spread_candidates(loaded, "strong", "model-a", debt=debt)
    assert derived == ["model-a", "model-d"]
    assert tier == "strong"

    env = {
        _provider_env_key("prov-a"): "sk-test-a-1234567890",
        _provider_env_key("prov-b"): "sk-test-b-1234567890",
        _provider_env_key("prov-c"): "sk-test-c-1234567890",
        _provider_env_key("prov-d"): "sk-test-d-1234567890",
    }
    lanes = {"prov-a": LaneState(in_flight=1, max_in_flight=2, requests_per_minute=60)}
    spread_spec: dict[str, Any] = {
        "task_id": "c-spread-1",
        "provider_config_path": str(providers_path),
        "provider_env_keys": list(env),
        "authorized_providers": ["prov-a", "prov-b", "prov-c", "prov-d"],
        "authorized_providers_explicit": True,
        "placement": "spread",
        "spread_from_provider": "prov-a",
        "_spread_fallback_model": True,
        "fanout_config": {"tier": "strong", "model": "model-a"},
    }
    assert resolve_model_candidates(spread_spec, debt, lanes, provider_environment=env) is True
    assert spread_spec["assigned_provider"] == "prov-d"

    # When only disabled/quarantined alternates exist, spread falls back cleanly to prov-a
    # instead of raising ValueError on excluded idle_other providers.
    only_bad_alternates_spec: dict[str, Any] = {
        "task_id": "c-spread-2",
        "provider_config_path": str(providers_path),
        "provider_env_keys": [
            _provider_env_key("prov-a"),
            _provider_env_key("prov-b"),
            _provider_env_key("prov-c"),
        ],
        "authorized_providers": ["prov-a", "prov-b", "prov-c"],
        "authorized_providers_explicit": True,
        "placement": "spread",
        "spread_from_provider": "prov-a",
        "model_candidates": ["model-a", "model-b", "model-c"],
        "fanout_config": {"tier": "strong"},
    }
    lanes2 = {"prov-a": LaneState(in_flight=1, max_in_flight=2, requests_per_minute=60)}
    assert (
        resolve_model_candidates(only_bad_alternates_spec, debt, lanes2, provider_environment=env)
        is True
    )
    assert only_bad_alternates_spec["assigned_provider"] == "prov-a"


# ---------------------------------------------------------------------------
# 3. worker_config.validate_resume allows epoch == 0 (turn-000.json)
# ---------------------------------------------------------------------------


def test_validate_resume_accepts_epoch_zero_for_turn_zero_checkpoint() -> None:
    payload: dict[str, Any] = {
        "checkpoint_ref": "root/turn-000.json",
        "epoch": 0,
        "child_ids": [],
        "child_usage": [],
        "child_results": [],
        "child_results_truncated": False,
        "workspace_changed": False,
        "rejection_feedback": None,
    }
    assert validate_resume(payload) == payload
    for bad_epoch in (-1, False, True, "0"):
        with pytest.raises(ValueError, match="non-negative integer"):
            validate_resume({**payload, "epoch": bad_epoch})


# ---------------------------------------------------------------------------
# 4. schemas.py & tools.py sync (branch_history & delegate)
# ---------------------------------------------------------------------------


def test_branch_history_schema_and_tool_dispatch_checkpoints_and_rollovers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    schema = next(item for item in TOOL_SCHEMAS if item["name"] == "branch_history")
    props = schema["parameters"]["properties"]
    assert set(props["action"]["enum"]) == {
        "branches",
        "tools",
        "tool",
        "transcript",
        "checkpoints",
        "rollovers",
    }
    for key in ("session", "turn", "epoch", "event_id", "checkpoint_ref"):
        assert key in props

    session = tmp_path / "session"
    store = EventStore(session / ".cambium" / "events.db")
    try:
        ckpt_path = session / ".cambium" / "checkpoints" / "t1" / "turn-001.json"
        ckpt_path.parent.mkdir(parents=True, exist_ok=True)
        ckpt_path.write_text(
            json.dumps(
                {
                    "schema_version": 2,
                    "task_id": "t1",
                    "generation": 1,
                    "turn": 1,
                    "transcript": [{"role": "user", "content": "hello from turn 1"}],
                }
            ),
            encoding="utf-8",
        )
        rollover_path = (
            session
            / ".cambium"
            / "checkpoints"
            / "t1"
            / "rollovers"
            / "k0-000001-0123456789abcdef-fedcba9876543210.json"
        )
        rollover_path.parent.mkdir(parents=True, exist_ok=True)
        rollover_path.write_text(
            json.dumps({"k0": {"outcome": "rolled over 2 segments"}}),
            encoding="utf-8",
        )
        store.append(
            {
                "kind": "checkpoint",
                "task_id": "t1",
                "generation": 1,
                "payload": {"turn": 1, "state_ref": "t1/turn-001.json"},
            }
        )
    finally:
        store.close()

    monkeypatch.setenv("CAMBIUM_SESSION_ID", str(session))
    ctx = ToolContext(tmp_path)

    ckpts = asyncio.run(run_tool("branch_history", {"action": "checkpoints", "task_id": "t1"}, ctx))
    assert ckpts.ok
    assert "t1/turn-001.json" in ckpts.output

    rollovers = asyncio.run(
        run_tool("branch_history", {"action": "rollovers", "task_id": "t1"}, ctx)
    )
    assert rollovers.ok
    assert "k0-000001-0123456789abcdef-fedcba9876543210.json" in rollovers.output

    transcript = asyncio.run(
        run_tool(
            "branch_history",
            {
                "action": "transcript",
                "task_id": "t1",
                "turn": 1,
                "checkpoint_ref": "t1/turn-001.json",
            },
            ctx,
        )
    )
    assert transcript.ok
    assert "hello from turn 1" in transcript.output


def test_delegate_rejects_whitespace_child_task_id_in_schema_and_tool(tmp_path: Path) -> None:
    delegate_schema = next(item for item in TOOL_SCHEMAS if item["name"] == "delegate")
    assert delegate_schema["parameters"]["properties"]["child_task_id"]["pattern"] == r"^\S+\Z"

    ctx = ToolContext(tmp_path)
    spec = {"task": "inspect module", "context_mode": "fresh", "placement": "inherit"}
    for bad_id in (
        "has space",
        "has\ttab",
        "has\nnewline",
        " leading",
        "trailing ",
        "   ",
        "bad\n",
    ):
        result = asyncio.run(
            run_tool(
                "delegate", {"child_task_id": bad_id, "kind": "investigation", "spec": spec}, ctx
            )
        )
        assert not result.ok
        assert result.error is not None
        direct = asyncio.run(
            _delegate({"child_task_id": bad_id, "kind": "investigation", "spec": spec}, ctx)
        )
        assert not direct.ok
        assert "whitespace" in (direct.error or "")

    assert (
        validate_tool_call(
            delegate_schema,
            {
                "name": "delegate",
                "arguments": {
                    "child_task_id": "clean-child-1",
                    "kind": "investigation",
                    "spec": spec,
                },
            },
        )
        == []
    )
    ok_res = asyncio.run(
        run_tool(
            "delegate",
            {"child_task_id": "clean-child-1", "kind": "investigation", "spec": spec},
            ctx,
        )
    )
    assert ok_res.ok
