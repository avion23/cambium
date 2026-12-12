"""Regressions for CAST supervisor forks, spread admission, first folds, and pause windows."""

from __future__ import annotations

import asyncio
import json
import subprocess
from dataclasses import asdict
from pathlib import Path
from typing import Any

import pytest

from cambium.checkpoints import (
    provider_boundary,
    provider_task_tools_hash,
    write_epoch_checkpoint,
)
from cambium.provider_config import load_providers
from cambium.routing import DebtStore, LaneCapacityExhausted, LaneState
from cambium.summary_trunk import (
    append_summary_entry,
    build_summary_request,
    parse_summary_response,
)
from cambium.supervisor import _Runtime
from cambium.supervisor_children import (
    apply_exact_fork,
    pin_fork_child,
    resolve_assignment,
)
from cambium.supervisor_plan import (
    build_child_spec,
    fork_cache_compatible_supervisor,
)
from cambium.supervisor_wire import invalid_context_epoch_advanced_fields
from cambium.worker_config import (
    AgentConfig,
    apply_fanout_reasoning_effort,
    provider_router,
)
from cambium.worker_context import write_checkpoint_file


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


def _make_agent_config(
    *,
    session: Path,
    worktree: Path,
    task_id: str = "root",
    generation: int = 1,
    task: str = "solve task",
    authorized_providers: tuple[str, ...] = ("prov-a",),
    fanout_config: dict[str, Any] | None = None,
    budget_window: dict[str, Any] | None = None,
) -> AgentConfig:
    return AgentConfig(
        task_id=task_id,
        generation=generation,
        task=task,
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
        budget_window=budget_window,
        authorized_providers=authorized_providers,
        authorized_providers_explicit=True,
    )


def _write_parent_epoch(
    *,
    session: Path,
    worktree: Path,
    providers_path: Path,
    provider_name: str,
    model: str,
    messages: list[dict[str, Any]],
    fanout_config: dict[str, Any] | None = None,
    authorized_providers: tuple[str, ...] = ("prov-a",),
    epoch: int = 1,
    turn: int = 2,
) -> dict[str, Any]:
    config = _make_agent_config(
        session=session,
        worktree=worktree,
        authorized_providers=authorized_providers,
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


def test_fork_cache_compatible_supervisor_applies_fanout_reasoning_effort(tmp_path: Path) -> None:
    session = tmp_path / "session"
    worktree = session / "root"
    session.mkdir()
    worktree.mkdir()
    providers_path = _write_providers(
        tmp_path / "providers.json",
        [
            {
                "name": "prov-a",
                "tier": "strong",
                "protocol": "chat_completions",
                "auth": "none",
                "base_url": "http://127.0.0.1:9001/v1",
                "model": "model-a",
                "reasoning_effort": "medium",
            }
        ],
    )
    parent_fanout = {"tier": "strong", "model": "model-a", "reasoning_effort": "high"}
    epoch = _write_parent_epoch(
        session=session,
        worktree=worktree,
        providers_path=providers_path,
        provider_name="prov-a",
        model="model-a",
        messages=[
            {"role": "system", "content": "stable system"},
            {"role": "user", "content": "work"},
        ],
        fanout_config=parent_fanout,
    )
    env = {"CAMBIUM_PROVIDERS": str(providers_path)}

    base_child = {
        "authorized_providers": ["prov-a"],
        "authorized_providers_explicit": True,
        "assigned_provider": "prov-a",
        "shell_permission": True,
    }
    matching = {**base_child, "fanout_config": dict(parent_fanout)}
    assert fork_cache_compatible_supervisor(
        matching, epoch, frozenset({"prov-a"}), provider_environment=env
    ) == (True, None)

    nested_matching = {
        **base_child,
        "fanout_config": {
            "tier": "strong",
            "model": "model-a",
            "diffundo": {"reasoning_effort": "high"},
        },
    }
    assert fork_cache_compatible_supervisor(
        nested_matching, epoch, frozenset({"prov-a"}), provider_environment=env
    ) == (True, None)

    # Without the fanout override, provider config defaults to "medium", which must mismatch.
    unoverridden = {
        **base_child,
        "fanout_config": {"tier": "strong", "model": "model-a"},
    }
    ok, reason = fork_cache_compatible_supervisor(
        unoverridden, epoch, frozenset({"prov-a"}), provider_environment=env
    )
    assert ok is False
    assert reason == "provider boundary mismatch for reasoning_effort"

    # Nested override to a different effort must also fail boundary comparison.
    nested_mismatch = {
        **base_child,
        "fanout_config": {
            "tier": "strong",
            "model": "model-a",
            "diffundo": {"reasoning_effort": "low"},
        },
    }
    ok, reason = fork_cache_compatible_supervisor(
        nested_mismatch, epoch, frozenset({"prov-a"}), provider_environment=env
    )
    assert ok is False
    assert reason == "provider boundary mismatch for reasoning_effort"

    # Invalid whitespace reasoning_effort in nested fanout section fails closed.
    invalid = {
        **base_child,
        "fanout_config": {
            "tier": "strong",
            "model": "model-a",
            "diffundo": {"reasoning_effort": "   "},
        },
    }
    ok, reason = fork_cache_compatible_supervisor(
        invalid, epoch, frozenset({"prov-a"}), provider_environment=env
    )
    assert ok is False
    assert reason == "provider boundary is unavailable"


def test_trunk_fork_sets_strict_pin_and_flows_to_diffundo(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    session = tmp_path / "session"
    repo = tmp_path / "repo"
    worktree = session / "root"
    session.mkdir()
    worktree.mkdir()
    _init_repo(repo)
    providers_path = _write_providers(
        tmp_path / "providers.json",
        [
            {
                "name": "prov-a",
                "tier": "strong",
                "protocol": "chat_completions",
                "auth": "none",
                "base_url": "http://127.0.0.1:9001/v1",
                "model": "model-a",
            },
            {
                "name": "prov-b",
                "tier": "strong",
                "protocol": "chat_completions",
                "auth": "none",
                "base_url": "http://127.0.0.1:9002/v1",
                "model": "model-a",
            },
        ],
    )
    epoch = _write_parent_epoch(
        session=session,
        worktree=worktree,
        providers_path=providers_path,
        provider_name="prov-a",
        model="model-a",
        messages=[
            {"role": "system", "content": "stable system"},
            {"role": "user", "content": "work"},
        ],
        authorized_providers=("prov-a", "prov-b"),
    )
    env = {"CAMBIUM_PROVIDERS": str(providers_path)}
    runtime = _Runtime(session, None, provider_environment=env, context_reuse=True)
    runtime._task_epochs["root"] = epoch

    trunk_child = {
        "task_id": "c-trunk",
        "context_mode": "trunk",
        "placement": "inherit",
        "authorized_providers": ["prov-a", "prov-b"],
        "authorized_providers_explicit": True,
        "fanout_config": {"tier": "strong", "model": "model-a", "diffundo": {"strict_pin": False}},
        "shell_permission": True,
    }
    asyncio.run(pin_fork_child(runtime._child_host(), trunk_child, "root", "c-trunk", "feature"))

    assert trunk_child["assigned_provider"] == "prov-a"
    assert trunk_child["_supervisor_pinned_lane"] is True
    assert trunk_child["fanout_config"]["strict_pin"] is True

    monkeypatch.setenv("CAMBIUM_PROVIDERS", str(providers_path))
    router, tier, model, _identity = provider_router(
        trunk_child["fanout_config"],
        assigned_provider=trunk_child["assigned_provider"],
        authorized_providers=tuple(trunk_child["authorized_providers"]),
        authorized_providers_explicit=True,
    )
    assert router._strict_pin is True
    assert tier.value == "strong"
    assert model == "model-a"

    # Legacy undeclared exact fork keeps strict_pin unset unless explicitly trunk.
    legacy_child = {
        "task_id": "c-legacy",
        "authorized_providers": ["prov-a", "prov-b"],
        "authorized_providers_explicit": True,
        "fanout_config": {"tier": "strong", "model": "model-a"},
        "shell_permission": True,
    }
    apply_exact_fork(legacy_child, epoch, epoch["cache_key"])
    assert "strict_pin" not in legacy_child["fanout_config"]

    direct_trunk = {
        "task_id": "c-direct",
        "_required_context_mode": "trunk",
        "fanout_config": {"tier": "strong", "model": "model-a"},
    }
    apply_exact_fork(direct_trunk, epoch, epoch["cache_key"])
    assert direct_trunk["fanout_config"]["strict_pin"] is True


def test_legacy_undeclared_fork_validates_semantic_checkpoint_before_claiming_reuse(
    tmp_path: Path,
) -> None:
    session = tmp_path / "session"
    worktree = session / "root"
    session.mkdir()
    worktree.mkdir()
    providers_path = _write_providers(
        tmp_path / "providers.json",
        [
            {
                "name": "prov-a",
                "tier": "strong",
                "protocol": "chat_completions",
                "auth": "none",
                "base_url": "http://127.0.0.1:9001/v1",
                "model": "model-a",
            }
        ],
    )
    raw_epoch = _write_parent_epoch(
        session=session,
        worktree=worktree,
        providers_path=providers_path,
        provider_name="prov-a",
        model="model-a",
        messages=[
            {"role": "system", "content": "stable system"},
            {"role": "user", "content": "raw turn without summary"},
            {"role": "assistant", "content": "raw reply"},
        ],
        epoch=1,
        turn=1,
    )
    summary_epoch = _write_parent_epoch(
        session=session,
        worktree=worktree,
        providers_path=providers_path,
        provider_name="prov-a",
        model="model-a",
        messages=_summary_trunk_messages(),
        epoch=2,
        turn=2,
    )

    events: list[tuple[str, dict[str, Any]]] = []
    runtime = _Runtime(
        session,
        None,
        provider_environment={"CAMBIUM_PROVIDERS": str(providers_path)},
        context_reuse=True,
    )

    async def capture_emit(kind: str, **payload: Any) -> None:
        events.append((kind, payload))

    runtime.emit = capture_emit  # type: ignore[method-assign]

    # 1. Non-summary-only checkpoint: never claim semantic_reuse=True or attach summary_trunk_ref.
    runtime._task_epochs["root"] = raw_epoch
    child_raw = {
        "task_id": "c-raw",
        "authorized_providers": ["prov-a"],
        "authorized_providers_explicit": True,
        "assigned_provider": "prov-a",
        "fanout_config": {"tier": "strong", "model": "different-model"},
    }
    asyncio.run(pin_fork_child(runtime._child_host(), child_raw, "root", "c-raw", "feature"))

    assert "summary_trunk_ref" not in child_raw
    assert [kind for kind, _ in events] == ["context_fork", "context_fork_skipped"]
    assert events[0][1]["compatible"] is False
    assert events[0][1]["semantic_reuse"] is False

    # 2. Valid summary-only checkpoint: claims semantic_reuse=True and attaches summary_trunk_ref.
    events.clear()
    runtime._task_epochs["root"] = summary_epoch
    child_summary = {
        "task_id": "c-summary",
        "authorized_providers": ["prov-a"],
        "authorized_providers_explicit": True,
        "assigned_provider": "prov-a",
        "fanout_config": {"tier": "strong", "model": "different-model"},
    }
    asyncio.run(
        pin_fork_child(runtime._child_host(), child_summary, "root", "c-summary", "feature")
    )

    assert child_summary["summary_trunk_ref"] == summary_epoch["checkpoint_ref"]
    assert "assigned_provider" not in child_summary
    assert [kind for kind, _ in events] == ["context_fork"]
    assert events[0][1]["compatible"] is False
    assert events[0][1]["semantic_reuse"] is True


def test_spread_without_model_candidates_preserves_router_contract_and_spreads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    session = tmp_path / "session"
    repo = tmp_path / "repo"
    session.mkdir()
    _init_repo(repo)
    providers_path = _write_providers(
        tmp_path / "providers.json",
        [
            {
                "name": "prov-a",
                "tier": "strong",
                "protocol": "chat_completions",
                "auth": "none",
                "base_url": "http://127.0.0.1:9001/v1",
                "model": "model-a",
            },
            {
                "name": "prov-b",
                "tier": "strong",
                "protocol": "chat_completions",
                "auth": "none",
                "base_url": "http://127.0.0.1:9002/v1",
                "model": "model-b",
            },
        ],
    )
    parent = {
        "task_id": "root",
        "task": "root task",
        "repo": str(repo),
        "worktree_path": str(session / "root"),
        "branch": "root",
        "assigned_provider": "prov-a",
        "authorized_providers": ["prov-a", "prov-b"],
        "authorized_providers_explicit": True,
        "fanout_config": {"tier": "strong", "model": "model-a", "provider": "prov-a"},
        "_provider_pinned": False,
    }
    child = build_child_spec(
        session,
        parent,
        {
            "child_task_id": "c-spread",
            "kind": "investigation",
            "spec": {
                "task": "inspect module",
                "context_mode": "fresh",
                "placement": "spread",
            },
        },
        {},
    )
    # Without model_candidates, tier & model remain intact so provider_router never crashes.
    assert child["fanout_config"]["tier"] == "strong"
    assert child["fanout_config"]["model"] == "model-a"
    assert "provider" not in child["fanout_config"]

    monkeypatch.setenv("CAMBIUM_PROVIDERS", str(providers_path))
    # Even before resolve_assignment (e.g. debt_store=None), provider_router succeeds.
    _router, tier, model, _identity = provider_router(
        child["fanout_config"],
        authorized_providers=tuple(child["authorized_providers"]),
        authorized_providers_explicit=True,
    )
    assert tier.value == "strong"
    assert model == "model-a"

    # With debt_store present, pin_fork_child + resolve_assignment derives candidates and spreads.
    debt_store = DebtStore(session / ".cambium" / "routing.json")
    runtime = _Runtime(
        session,
        None,
        debt_store=debt_store,
        provider_environment={"CAMBIUM_PROVIDERS": str(providers_path)},
        context_reuse=True,
    )
    runtime.set_session_tasks([parent, child])
    host = runtime._child_host()
    asyncio.run(pin_fork_child(host, child, "root", "c-spread", "investigation"))
    assert child["spread_from_provider"] == "prov-a"
    assert "assigned_provider" not in child

    resolve_assignment(host, child)
    assert child["assigned_provider"] == "prov-b"
    assert child["fanout_config"]["model"] == "model-b"
    assert child["fanout_config"]["tier"] == "strong"
    assert child["_lane_reserved"] is True
    assert host.lanes["prov-b"].in_flight == 1

    # When only the parent provider is authorized, spread falls back cleanly to prov-a.
    single_parent = {**parent, "authorized_providers": ["prov-a"]}
    single_child = build_child_spec(
        session,
        single_parent,
        {
            "child_task_id": "c-fallback",
            "kind": "investigation",
            "spec": {"task": "inspect", "context_mode": "fresh", "placement": "spread"},
        },
        {},
    )
    asyncio.run(pin_fork_child(host, single_child, "root", "c-fallback", "investigation"))
    resolve_assignment(host, single_child)
    assert single_child["assigned_provider"] == "prov-a"
    assert single_child["fanout_config"]["model"] == "model-a"
    assert single_child["fanout_config"]["tier"] == "strong"
    assert single_child["_lane_reserved"] is True
    assert host.lanes["prov-a"].in_flight == 1


def test_pinned_parallel_spread_reserves_lane_and_reports_inherit(tmp_path: Path) -> None:
    session = tmp_path / "session"
    repo = tmp_path / "repo"
    session.mkdir()
    _init_repo(repo)
    providers_path = _write_providers(
        tmp_path / "providers.json",
        [
            {
                "name": "prov-a",
                "tier": "strong",
                "protocol": "chat_completions",
                "auth": "none",
                "base_url": "http://127.0.0.1:9001/v1",
                "model": "model-a",
                "max_in_flight": 1,
                "rpm": 60,
            },
            {
                "name": "prov-b",
                "tier": "strong",
                "protocol": "chat_completions",
                "auth": "none",
                "base_url": "http://127.0.0.1:9002/v1",
                "model": "model-b",
                "max_in_flight": 4,
                "rpm": 60,
            },
        ],
    )
    parent = {
        "task_id": "root",
        "task": "root task",
        "repo": str(repo),
        "worktree_path": str(session / "root"),
        "branch": "root",
        "assigned_provider": "prov-a",
        "authorized_providers": ["prov-a", "prov-b"],
        "authorized_providers_explicit": True,
        "model_candidates": ["model-a", "model-b"],
        "fanout_config": {"tier": "strong", "model": "model-a"},
        "_provider_pinned": True,
    }
    child1 = build_child_spec(
        session,
        parent,
        {
            "child_task_id": "c1",
            "kind": "investigation",
            "spec": {"task": "probe 1", "context_mode": "fresh", "placement": "spread"},
        },
        {},
    )
    child2 = build_child_spec(
        session,
        parent,
        {
            "child_task_id": "c2",
            "kind": "investigation",
            "spec": {"task": "probe 2", "context_mode": "fresh", "placement": "spread"},
        },
        {},
    )

    events: list[tuple[str, dict[str, Any]]] = []
    debt_store = DebtStore(session / ".cambium" / "routing.json")
    runtime = _Runtime(
        session,
        None,
        debt_store=debt_store,
        provider_environment={"CAMBIUM_PROVIDERS": str(providers_path)},
        context_reuse=True,
    )

    async def capture_emit(kind: str, **payload: Any) -> None:
        events.append((kind, payload))

    runtime.emit = capture_emit  # type: ignore[method-assign]
    runtime.set_session_tasks([parent, child1, child2])
    host = runtime._child_host()

    for cid, spec in (("c1", child1), ("c2", child2)):
        asyncio.run(pin_fork_child(host, spec, "root", cid, "investigation"))
        assert spec["assigned_provider"] == "prov-a"
        assert spec["_supervisor_pinned_lane"] is True
        assert "spread_from_provider" not in spec

    fork_events = [payload for kind, payload in events if kind == "context_fork"]
    assert len(fork_events) == 2
    for payload in fork_events:
        assert payload["placement"] == "spread"
        assert payload["resolved_placement"] == "inherit"
        assert payload["spread_from_provider"] is None

    # Child 1 reserves the single concurrent slot; child 2 must queue under max_in_flight=1.
    resolve_assignment(host, child1)
    assert child1["_lane_reserved"] is True
    assert host.lanes["prov-a"].in_flight == 1
    with pytest.raises(LaneCapacityExhausted):
        resolve_assignment(host, child2)

    # Also enforce RPM request slots even when max_in_flight allows multiple children.
    host.lanes["prov-a"] = LaneState(max_in_flight=4, requests_per_minute=1.0, request_slots=1.0)
    child1["_lane_reserved"] = False
    child2["_lane_reserved"] = False
    resolve_assignment(host, child1)
    assert child1["_lane_reserved"] is True
    with pytest.raises(LaneCapacityExhausted):
        resolve_assignment(host, child2)


def test_invalid_context_epoch_advanced_fields_allows_first_fold_from_zero() -> None:
    hex64 = "a" * 64
    valid_msg = {
        "type": "context_epoch_advanced",
        "request_id": "req-1",
        "task_id": "root",
        "generation": 1,
        "epoch": 1,
        "turn": 3,
        "checkpoint_ref": f"root/epoch-001-{'b' * 16}-{'c' * 16}.json",
        "cache_key": {
            "provider": "prov-a",
            "model": "model-a",
            "cache_identity": "cid",
            "protocol": "chat_completions",
            "reasoning_effort": None,
            "system_sha256": hex64,
            "tools_sha256": hex64,
            "prefix_sha256": hex64,
            "suffix_sha256": hex64,
            "full_sha256": hex64,
            "prefix_bytes": 128,
            "message_count": 4,
            "redacted": False,
            "provider_boundary": {
                "provider": "prov-a",
                "endpoint": "http://127.0.0.1:9001/v1",
                "authmode": "none",
                "api_key_env": "",
                "provider_env_keys": [],
                "authorized_providers": ["prov-a"],
                "authorized_providers_explicit": True,
                "protocol": "chat_completions",
                "model": "model-a",
                "tier": "strong",
                "reasoning_effort": None,
                "provider_config_path": "/tmp/providers.json",
            },
        },
        "folded_from_epoch": 0,
        "reason": "rolling_compact",
    }

    assert invalid_context_epoch_advanced_fields(valid_msg) == []
    assert (
        invalid_context_epoch_advanced_fields({**valid_msg, "epoch": 2, "folded_from_epoch": 1})
        == []
    )

    for bad_epoch, bad_folded in ((0, 0), (1, 1), (1, 2), (2, -1), (2, True), (1, None)):
        invalid = invalid_context_epoch_advanced_fields(
            {**valid_msg, "epoch": bad_epoch, "folded_from_epoch": bad_folded}
        )
        assert "folded_from_epoch" in invalid


@pytest.mark.parametrize("checkpoint_reason", ["token_budget", "wall_clock", "turn_limit", None])
@pytest.mark.parametrize("pause_reason", ["turn_limit", "token_budget", "wall_clock"])
def test_exhausted_window_accepts_budget_pauses_across_generation_bump(
    tmp_path: Path, checkpoint_reason: str | None, pause_reason: str
) -> None:
    session = tmp_path / "session"
    worktree = session / "root"
    session.mkdir()
    _init_repo(worktree)
    window = {"id": "win-1", "turn_limit": 3}

    # Unit check on _checkpoint_is_exhausted_window.
    assert _Runtime._checkpoint_is_exhausted_window(
        {"turn": 3, "budget_window": window, "suspension_reason": checkpoint_reason},
        window,
    )
    assert not _Runtime._checkpoint_is_exhausted_window(
        {"turn": 3, "budget_window": window, "suspension_reason": "unexpected_reason"},
        window,
    )

    config = _make_agent_config(
        session=session, worktree=worktree, generation=1, budget_window=window
    )
    saved = write_checkpoint_file(
        config,
        turn=3,
        transcript=[{"role": "user", "content": "step"}],
        usage={},
        commits_so_far=[],
        no_progress_actions=0,
        suspension_reason=checkpoint_reason,
        budget_new_tokens=0,
        previous_prompt_tokens=0,
    )
    assert saved is not None
    checkpoint_ref = f"root/{saved.name}"

    runtime = _Runtime(session, None)
    spec = {
        "task_id": "root",
        "task": "solve task",
        "repo": str(worktree),
        "worktree_path": str(worktree),
        "branch": "main",
        "_budget_window": window,
    }
    checkpoint, resume_payload, error = asyncio.run(
        runtime._verify_pause_checkpoint(
            spec,
            checkpoint_ref=checkpoint_ref,
            generation=2,
            suspension_reason=pause_reason,
            expected_turn=3,
        )
    )
    assert error is None
    assert checkpoint is not None
    assert resume_payload is not None
    assert resume_payload["checkpoint_ref"] == checkpoint_ref

    # A non-budget mismatch (e.g. compaction vs token_budget) remains rejected.
    if checkpoint_reason != "compaction":
        _cp, _resume, mismatch_error = asyncio.run(
            runtime._verify_pause_checkpoint(
                spec,
                checkpoint_ref=checkpoint_ref,
                generation=2,
                suspension_reason="compaction",
                expected_turn=3,
            )
        )
        assert mismatch_error == "checkpoint_mismatch"
