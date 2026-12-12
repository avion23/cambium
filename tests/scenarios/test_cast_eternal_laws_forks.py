"""CAST eternal-law tests for subagent forks, spread admission, and supervisor pause windows.

Implementation-agnostic algebraic and invariant laws (stdlib + pytest only):
1. ``trunk`` / ``semantic`` / ``fresh`` fork projection laws (effort-override
   invariance against worker ``provider_boundary``, ``strict_pin=True`` propagation
   on ``trunk`` admission, and legacy semantic fallback soundness).
2. Spread admission and lane conservation laws (``placement="spread"`` without
   ``model_candidates`` preserving router ``tier``/``model``, and pinned parallel
   ``spread`` enforcing ``_supervisor_pinned_lane=True``, ``resolved_placement="inherit"``,
   and ``in_flight <= max_concurrency``).
3. Epoch transition and exhausted-window laws (``invalid_context_epoch_advanced_fields``
   strict ordering ``0 <= folded_from_epoch < epoch``, and uniform
   ``BUDGET_SUSPENSION_REASONS`` handling in ``_checkpoint_is_exhausted_window`` and
   pause-checkpoint verification).
"""

from __future__ import annotations

import asyncio
import json
import subprocess
import time
from dataclasses import asdict, replace
from pathlib import Path
from typing import Any

import pytest

from cambium.checkpoints import (
    provider_boundary,
    provider_task_tools_hash,
    write_epoch_checkpoint,
)
from cambium.child_policy import ChildPolicyError, parse_child_policy
from cambium.fencing import write_generation
from cambium.provider_config import load_providers
from cambium.results import BUDGET_SUSPENSION_REASONS, SUSPENSION_REASONS
from cambium.routing import DebtStore, LaneCapacityExhausted, LaneState
from cambium.summary_trunk import (
    append_summary_entry,
    build_summary_request,
    parse_summary_response,
)
from cambium.supervisor import _Runtime
from cambium.supervisor_children import (
    admit_child,
    apply_exact_fork,
    await_assignment,
    pin_fork_child,
    resolve_assignment,
    validate_semantic_checkpoint,
)
from cambium.supervisor_plan import (
    build_child_spec,
    fork_cache_compatible_supervisor,
    release_lane,
)
from cambium.supervisor_wire import invalid_context_epoch_advanced_fields
from cambium.worker import _load_provider_boundaries
from cambium.worker_config import (
    AgentConfig,
    apply_fanout_reasoning_effort,
    provider_router,
)
from cambium.worker_context import write_checkpoint_file

VALID_REASONING_EFFORTS: tuple[str, ...] = (
    "none",
    "minimal",
    "low",
    "medium",
    "high",
    "xhigh",
)

EFFORT_NESTINGS: tuple[str, ...] = ("top", "diffundo", "router")


def _init_repo(repo: Path) -> str:
    repo.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-q", "-b", "main", str(repo)], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "laws@example.com"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "LawTest"], check=True)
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


def _fanout_with_effort(
    *,
    tier: str,
    model: str,
    effort: str | None,
    nesting: str = "top",
) -> dict[str, Any]:
    base: dict[str, Any] = {"tier": tier, "model": model}
    if effort is None:
        return base
    if nesting == "top":
        return {**base, "reasoning_effort": effort}
    if nesting in {"diffundo", "router"}:
        return {**base, nesting: {"reasoning_effort": effort}}
    raise ValueError(f"unsupported nesting {nesting!r}")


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


def _worker_boundary_for(
    *,
    session: Path,
    worktree: Path,
    providers_path: Path,
    provider_name: str,
    fanout_config: dict[str, Any] | None,
    authorized_providers: tuple[str, ...],
) -> tuple[Any, dict[str, Any]]:
    config = _make_agent_config(
        session=session,
        worktree=worktree,
        authorized_providers=authorized_providers,
        fanout_config=fanout_config,
    )
    providers = apply_fanout_reasoning_effort(load_providers(providers_path), fanout_config)
    configured = next(item for item in providers if item.name == provider_name)
    boundary = provider_boundary(config, configured, provider_config_path=providers_path)
    return configured, boundary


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
    task_id: str = "root",
    epoch: int = 1,
    turn: int = 2,
    redacted: bool = False,
) -> dict[str, Any]:
    config = _make_agent_config(
        session=session,
        worktree=worktree,
        task_id=task_id,
        authorized_providers=authorized_providers,
        fanout_config=fanout_config,
    )
    configured, boundary = _worker_boundary_for(
        session=session,
        worktree=worktree,
        providers_path=providers_path,
        provider_name=provider_name,
        fanout_config=fanout_config,
        authorized_providers=authorized_providers,
    )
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
        cache_identity=f"cid-{provider_name}-{epoch}",
        provider_compat={provider_name: (configured.protocol.value, configured.reasoning_effort)},
        provider_boundary=boundary,
        inherited_redacted=redacted,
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


def _valid_epoch_advanced_msg(*, epoch: int, folded_from_epoch: Any) -> dict[str, Any]:
    hex64 = "a" * 64
    return {
        "type": "context_epoch_advanced",
        "request_id": "req-1",
        "task_id": "root",
        "generation": 1,
        "epoch": epoch,
        "turn": 3,
        "checkpoint_ref": f"root/epoch-{max(1, epoch):03d}-{'b' * 16}-{'c' * 16}.json",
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
        "folded_from_epoch": folded_from_epoch,
        "reason": "rolling_compact",
    }


# ---------------------------------------------------------------------------
# 1. trunk / semantic / fresh Fork Projection Laws
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("default_effort", [None, "medium", "high"])
def test_law_effort_override_invariance_chat_completions(
    tmp_path: Path, default_effort: str | None
) -> None:
    """Law 1.1a: On chat_completions, supervisor fork compatibility agrees with
    worker provider_boundary across every valid reasoning_effort override and nesting.
    """
    session = tmp_path / "session"
    worktree = session / "root"
    session.mkdir()
    worktree.mkdir()
    entry: dict[str, Any] = {
        "name": "prov-a",
        "tier": "strong",
        "protocol": "chat_completions",
        "auth": "none",
        "base_url": "http://127.0.0.1:9001/v1",
        "model": "model-a",
    }
    if default_effort is not None:
        entry["reasoning_effort"] = default_effort
    providers_path = _write_providers(tmp_path / "providers.json", [entry])
    env = {"CAMBIUM_PROVIDERS": str(providers_path)}
    messages = [
        {"role": "system", "content": "stable system"},
        {"role": "user", "content": "work"},
    ]
    effort_domain: tuple[str | None, ...] = (None, *VALID_REASONING_EFFORTS)

    for idx, parent_effort in enumerate(effort_domain, start=1):
        parent_fanout = _fanout_with_effort(tier="strong", model="model-a", effort=parent_effort)
        _, parent_boundary = _worker_boundary_for(
            session=session,
            worktree=worktree,
            providers_path=providers_path,
            provider_name="prov-a",
            fanout_config=parent_fanout,
            authorized_providers=("prov-a",),
        )
        epoch = _write_parent_epoch(
            session=session,
            worktree=worktree,
            providers_path=providers_path,
            provider_name="prov-a",
            model="model-a",
            messages=messages,
            fanout_config=parent_fanout,
            epoch=idx,
        )
        for child_effort in effort_domain:
            for nesting in EFFORT_NESTINGS:
                if child_effort is None and nesting != "top":
                    continue
                child_fanout = _fanout_with_effort(
                    tier="strong", model="model-a", effort=child_effort, nesting=nesting
                )
                _, child_boundary = _worker_boundary_for(
                    session=session,
                    worktree=worktree,
                    providers_path=providers_path,
                    provider_name="prov-a",
                    fanout_config=child_fanout,
                    authorized_providers=("prov-a",),
                )
                child_spec = {
                    "authorized_providers": ["prov-a"],
                    "authorized_providers_explicit": True,
                    "assigned_provider": "prov-a",
                    "shell_permission": True,
                    "fanout_config": child_fanout,
                }
                ok, reason = fork_cache_compatible_supervisor(
                    child_spec, epoch, frozenset({"prov-a"}), provider_environment=env
                )
                expected = child_boundary == parent_boundary
                assert ok is expected, (
                    f"default={default_effort!r} parent={parent_effort!r} "
                    f"child={child_effort!r} nesting={nesting!r}: "
                    f"supervisor={(ok, reason)!r}, boundaries equal={expected}"
                )
                assert (reason is None) is expected


@pytest.mark.parametrize("default_effort", [None, "medium", "xhigh"])
def test_law_effort_override_invariance_codex_responses(
    tmp_path: Path, default_effort: str | None
) -> None:
    """Law 1.1b: On codex_responses, supervisor fork compatibility agrees with
    worker provider_boundary across every valid reasoning_effort override (preserving
    distinctness of ``xhigh`` vs ``high``).
    """
    session = tmp_path / "session"
    worktree = session / "root"
    session.mkdir()
    worktree.mkdir()
    entry: dict[str, Any] = {
        "name": "codex-a",
        "tier": "strong",
        "protocol": "codex_responses",
        "auth": "codex_chatgpt",
        "model": "gpt-5.3-codex",
    }
    if default_effort is not None:
        entry["reasoning_effort"] = default_effort
    providers_path = _write_providers(tmp_path / "providers.json", [entry])
    env = {"CAMBIUM_PROVIDERS": str(providers_path)}
    messages = [
        {"role": "system", "content": "stable system"},
        {"role": "user", "content": "work"},
    ]
    effort_domain: tuple[str | None, ...] = (None, *VALID_REASONING_EFFORTS)

    for idx, parent_effort in enumerate(effort_domain, start=1):
        parent_fanout = _fanout_with_effort(
            tier="strong", model="gpt-5.3-codex", effort=parent_effort
        )
        _, parent_boundary = _worker_boundary_for(
            session=session,
            worktree=worktree,
            providers_path=providers_path,
            provider_name="codex-a",
            fanout_config=parent_fanout,
            authorized_providers=("codex-a",),
        )
        epoch = _write_parent_epoch(
            session=session,
            worktree=worktree,
            providers_path=providers_path,
            provider_name="codex-a",
            model="gpt-5.3-codex",
            messages=messages,
            fanout_config=parent_fanout,
            authorized_providers=("codex-a",),
            epoch=idx,
        )
        for child_effort in effort_domain:
            for nesting in EFFORT_NESTINGS:
                if child_effort is None and nesting != "top":
                    continue
                child_fanout = _fanout_with_effort(
                    tier="strong", model="gpt-5.3-codex", effort=child_effort, nesting=nesting
                )
                _, child_boundary = _worker_boundary_for(
                    session=session,
                    worktree=worktree,
                    providers_path=providers_path,
                    provider_name="codex-a",
                    fanout_config=child_fanout,
                    authorized_providers=("codex-a",),
                )
                child_spec = {
                    "authorized_providers": ["codex-a"],
                    "authorized_providers_explicit": True,
                    "assigned_provider": "codex-a",
                    "shell_permission": True,
                    "fanout_config": child_fanout,
                }
                ok, reason = fork_cache_compatible_supervisor(
                    child_spec, epoch, frozenset({"codex-a"}), provider_environment=env
                )
                expected = child_boundary == parent_boundary
                assert ok is expected
                assert (reason is None) is expected
                if parent_effort == "xhigh" and child_effort == "high":
                    assert ok is False


def test_law_effort_override_agrees_with_worker_runtime_resolver_and_fails_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Law 1.1c: ``fork_cache_compatible_supervisor`` matches the live worker
    ``_load_provider_boundaries`` output across all 6 efforts and fails closed
    on blank/invalid effort overrides in every nesting location.
    """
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
                "reasoning_effort": "low",
            }
        ],
    )
    monkeypatch.setenv("CAMBIUM_PROVIDERS", str(providers_path))
    env = {"CAMBIUM_PROVIDERS": str(providers_path)}
    messages = [
        {"role": "system", "content": "stable system"},
        {"role": "user", "content": "work"},
    ]

    for idx, effort in enumerate(VALID_REASONING_EFFORTS, start=1):
        fanout = _fanout_with_effort(tier="strong", model="model-a", effort=effort)
        cfg = _make_agent_config(
            session=session,
            worktree=worktree,
            authorized_providers=("prov-a",),
            fanout_config=fanout,
        )
        resolved = asyncio.run(_load_provider_boundaries(None, cfg, {}))
        assert resolved is not None
        _compat, boundaries = resolved
        worker_boundary = boundaries["prov-a"]

        epoch = _write_parent_epoch(
            session=session,
            worktree=worktree,
            providers_path=providers_path,
            provider_name="prov-a",
            model="model-a",
            messages=messages,
            fanout_config=fanout,
            epoch=idx,
        )
        assert epoch["cache_key"]["provider_boundary"] == worker_boundary

        for nesting in EFFORT_NESTINGS:
            child_spec = {
                "authorized_providers": ["prov-a"],
                "authorized_providers_explicit": True,
                "assigned_provider": "prov-a",
                "shell_permission": True,
                "fanout_config": _fanout_with_effort(
                    tier="strong", model="model-a", effort=effort, nesting=nesting
                ),
            }
            assert fork_cache_compatible_supervisor(
                child_spec, epoch, frozenset({"prov-a"}), provider_environment=env
            ) == (True, None)

        for nesting in EFFORT_NESTINGS:
            for bad_effort in ("", "   ", "\t"):
                bad_spec = {
                    "authorized_providers": ["prov-a"],
                    "authorized_providers_explicit": True,
                    "assigned_provider": "prov-a",
                    "shell_permission": True,
                    "fanout_config": _fanout_with_effort(
                        tier="strong", model="model-a", effort=bad_effort, nesting=nesting
                    ),
                }
                ok, reason = fork_cache_compatible_supervisor(
                    bad_spec, epoch, frozenset({"prov-a"}), provider_environment=env
                )
                assert ok is False
                assert isinstance(reason, str) and reason


@pytest.mark.parametrize(
    "initial_fanout",
    [
        {"tier": "strong", "model": "model-a"},
        {"tier": "strong", "model": "model-a", "strict_pin": False},
        {"tier": "strong", "model": "model-a", "diffundo": {"strict_pin": False}},
        {"tier": "strong", "model": "model-a", "router": {"strict_pin": False}},
        {
            "tier": "strong",
            "model": "model-a",
            "strict_pin": False,
            "diffundo": {"strict_pin": False},
        },
    ],
)
def test_law_trunk_admission_always_propagates_strict_pin(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    initial_fanout: dict[str, Any],
) -> None:
    """Law 1.2a: Every ``trunk`` admission path (``admit_child``, ``pin_fork_child``,
    and direct ``apply_exact_fork``) propagates ``strict_pin=True`` into
    ``fanout_config`` and into the worker ``Diffundo`` router.
    """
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
    parent = {
        "task_id": "root",
        "task": "root task",
        "repo": str(repo),
        "worktree_path": str(worktree),
        "branch": "main",
        "assigned_provider": "prov-a",
        "authorized_providers": ["prov-a", "prov-b"],
        "authorized_providers_explicit": True,
        "fanout_config": dict(initial_fanout),
        "shell_permission": True,
    }
    runtime = _Runtime(session, None, provider_environment=env, context_reuse=True)
    runtime.set_session_tasks([parent])
    runtime._task_epochs["root"] = epoch

    spawned: list[dict[str, Any]] = []

    async def _run_admit() -> list[str]:
        async def _capture_emit(_kind: str, **_payload: Any) -> None:
            return None

        async def _record_spawn(spec: dict[str, Any]) -> None:
            spawned.append(spec)

        async with asyncio.TaskGroup() as tg:
            host = replace(
                runtime._child_host(),
                task_group=tg,
                emit=_capture_emit,
                supervise_task=_record_spawn,
            )
            return await admit_child(
                host,
                parent,
                {
                    "child_task_id": "c-trunk",
                    "kind": "feature",
                    "spec": {
                        "task": "implement feature",
                        "context_mode": "trunk",
                        "placement": "inherit",
                        "shell_permission": True,
                    },
                },
                {},
            )

    admitted = asyncio.run(_run_admit())
    assert admitted == ["c-trunk"]
    assert len(spawned) == 1
    admitted_spec = spawned[0]
    assert admitted_spec["assigned_provider"] == "prov-a"
    assert admitted_spec["_supervisor_pinned_lane"] is True
    assert admitted_spec["context_fork"]["checkpoint_ref"] == epoch["checkpoint_ref"]
    assert admitted_spec["fanout_config"]["strict_pin"] is True

    monkeypatch.setenv("CAMBIUM_PROVIDERS", str(providers_path))
    router, tier, model, _identity = provider_router(
        admitted_spec["fanout_config"],
        assigned_provider=admitted_spec["assigned_provider"],
        authorized_providers=tuple(admitted_spec["authorized_providers"]),
        authorized_providers_explicit=True,
    )
    assert router._strict_pin is True
    assert tier.value == "strong"
    assert model == "model-a"

    # Direct apply_exact_fork markers for trunk all propagate strict_pin=True.
    for extra in (
        {"context_mode": "trunk"},
        {"_required_context_mode": "trunk"},
    ):
        direct_spec: dict[str, Any] = {
            "task_id": "c-direct",
            "fanout_config": dict(initial_fanout),
            **extra,
        }
        apply_exact_fork(direct_spec, epoch, epoch["cache_key"])
        assert direct_spec["fanout_config"]["strict_pin"] is True


def test_law_fork_projection_modes_reject_invalid_trunk_and_isolate_fresh_and_semantic(
    tmp_path: Path,
) -> None:
    """Law 1.2b: ``trunk + spread`` and incompatible/redacted ``trunk`` fail closed;
    ``fresh`` strips all parent context; non-trunk modes never force ``strict_pin=True``.
    """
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
    env = {"CAMBIUM_PROVIDERS": str(providers_path)}
    summary_epoch = _write_parent_epoch(
        session=session,
        worktree=worktree,
        providers_path=providers_path,
        provider_name="prov-a",
        model="model-a",
        messages=_summary_trunk_messages(),
        epoch=1,
    )
    redacted_epoch = _write_parent_epoch(
        session=session,
        worktree=worktree,
        providers_path=providers_path,
        provider_name="prov-a",
        model="model-a",
        messages=_summary_trunk_messages(),
        epoch=2,
        redacted=True,
    )

    # trunk + spread is categorically illegal.
    with pytest.raises(ChildPolicyError):
        parse_child_policy({"context_mode": "trunk", "placement": "spread"})

    # trunk with redacted epoch, missing epoch, or context_reuse=False must fail closed.
    for context_reuse, active_epoch in (
        (True, redacted_epoch),
        (True, None),
        (False, summary_epoch),
    ):
        runtime = _Runtime(session, None, provider_environment=env, context_reuse=context_reuse)
        if active_epoch is not None:
            runtime._task_epochs["root"] = active_epoch
        trunk_spec: dict[str, Any] = {
            "task_id": "c-trunk-fail",
            "context_mode": "trunk",
            "placement": "inherit",
            "authorized_providers": ["prov-a"],
            "authorized_providers_explicit": True,
            "fanout_config": {"tier": "strong", "model": "model-a"},
            "shell_permission": True,
        }
        with pytest.raises(ChildPolicyError):
            asyncio.run(
                pin_fork_child(runtime._child_host(), trunk_spec, "root", "c-trunk-fail", "feature")
            )
        assert "context_fork" not in trunk_spec
        assert trunk_spec["fanout_config"].get("strict_pin") is not True

    # semantic and fresh never force strict_pin=True; fresh strips all parent context.
    runtime = _Runtime(session, None, provider_environment=env, context_reuse=True)
    runtime._task_epochs["root"] = summary_epoch
    for context_mode in ("semantic", "fresh"):
        for placement in ("inherit", "spread"):
            spec: dict[str, Any] = {
                "task_id": f"c-{context_mode}-{placement}",
                "context_mode": context_mode,
                "placement": placement,
                "authorized_providers": ["prov-a"],
                "authorized_providers_explicit": True,
                "fanout_config": {"tier": "strong", "model": "model-a"},
                "parent_envelope": {"summary": "parent"},
                "summary_trunk_ref": "stale/ref",
                "context_fork": {"stale": True},
            }
            asyncio.run(
                pin_fork_child(
                    runtime._child_host(), spec, "root", spec["task_id"], "investigation"
                )
            )
            assert spec["fanout_config"].get("strict_pin") is not True
            if context_mode == "fresh":
                assert "summary_trunk_ref" not in spec
                assert "context_fork" not in spec
                assert "parent_envelope" not in spec
            else:
                assert spec["summary_trunk_ref"] == summary_epoch["checkpoint_ref"]


def _build_legacy_semantic_fixtures(
    *,
    session: Path,
    worktree: Path,
    providers_path: Path,
) -> list[tuple[str, dict[str, Any], bool]]:
    """Build incompatible parent epochs spanning valid and invalid semantic checkpoints."""
    summary_msgs = _summary_trunk_messages()
    valid_unredacted = _write_parent_epoch(
        session=session,
        worktree=worktree,
        providers_path=providers_path,
        provider_name="prov-a",
        model="model-a",
        messages=summary_msgs,
        epoch=1,
    )
    valid_redacted = _write_parent_epoch(
        session=session,
        worktree=worktree,
        providers_path=providers_path,
        provider_name="prov-a",
        model="model-a",
        messages=summary_msgs,
        epoch=2,
        redacted=True,
    )
    raw_unfolded = _write_parent_epoch(
        session=session,
        worktree=worktree,
        providers_path=providers_path,
        provider_name="prov-a",
        model="model-a",
        messages=[
            {"role": "system", "content": "stable system"},
            {"role": "user", "content": "raw turn"},
            {"role": "assistant", "content": "raw reply"},
        ],
        epoch=3,
    )
    summary_plus_raw_tail = _write_parent_epoch(
        session=session,
        worktree=worktree,
        providers_path=providers_path,
        provider_name="prov-a",
        model="model-a",
        messages=[*summary_msgs, {"role": "assistant", "content": "unfolded tail"}],
        epoch=4,
    )
    missing_file = _write_parent_epoch(
        session=session,
        worktree=worktree,
        providers_path=providers_path,
        provider_name="prov-a",
        model="model-a",
        messages=summary_msgs,
        epoch=5,
    )
    (session / ".cambium" / "checkpoints" / missing_file["checkpoint_ref"]).unlink()

    corrupt_json = _write_parent_epoch(
        session=session,
        worktree=worktree,
        providers_path=providers_path,
        provider_name="prov-a",
        model="model-a",
        messages=summary_msgs,
        epoch=6,
    )
    (session / ".cambium" / "checkpoints" / corrupt_json["checkpoint_ref"]).write_text(
        "{not valid json", encoding="utf-8"
    )

    tampered_digest = _write_parent_epoch(
        session=session,
        worktree=worktree,
        providers_path=providers_path,
        provider_name="prov-a",
        model="model-a",
        messages=summary_msgs,
        epoch=7,
    )
    tampered_path = session / ".cambium" / "checkpoints" / tampered_digest["checkpoint_ref"]
    payload = json.loads(tampered_path.read_text(encoding="utf-8"))
    payload["meta"]["cache_key"]["full_sha256"] = "0" * 64
    tampered_path.write_text(json.dumps(payload), encoding="utf-8")

    wrong_task_epoch = _write_parent_epoch(
        session=session,
        worktree=worktree,
        providers_path=providers_path,
        provider_name="prov-a",
        model="model-a",
        messages=summary_msgs,
        task_id="other-task",
        epoch=8,
    )
    traversal_ref = {**valid_unredacted, "checkpoint_ref": "../outside/epoch-001.json"}
    empty_ref = {**valid_unredacted, "checkpoint_ref": ""}
    none_ref = {**valid_unredacted, "checkpoint_ref": None}

    return [
        ("valid_unredacted", valid_unredacted, True),
        ("valid_redacted", valid_redacted, True),
        ("raw_unfolded", raw_unfolded, False),
        ("summary_plus_raw_tail", summary_plus_raw_tail, False),
        ("missing_file", missing_file, False),
        ("corrupt_json", corrupt_json, False),
        ("tampered_digest", tampered_digest, False),
        ("wrong_task_id", wrong_task_epoch, False),
        ("traversal_ref", traversal_ref, False),
        ("empty_ref", empty_ref, False),
        ("none_ref", none_ref, False),
    ]


def test_law_legacy_semantic_fallback_iff_validate_semantic_checkpoint(tmp_path: Path) -> None:
    """Law 1.3a: Across every incompatible parent checkpoint shape, legacy undeclared
    fallback sets ``semantic_reuse=True`` and attaches ``summary_trunk_ref`` if and only
    if ``validate_semantic_checkpoint`` passes.
    """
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
    fixtures = _build_legacy_semantic_fixtures(
        session=session, worktree=worktree, providers_path=providers_path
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

    host = replace(runtime._child_host(), emit=capture_emit)

    for label, epoch, expected_valid in fixtures:
        ref = epoch.get("checkpoint_ref")
        try:
            validated_ref = validate_semantic_checkpoint(host, "root", ref)
            validator_passed = validated_ref == ref
        except ChildPolicyError:
            validator_passed = False
        assert validator_passed is expected_valid, f"{label}: validator disagreed with expectation"

        events.clear()
        runtime._task_epochs["root"] = epoch
        legacy_child: dict[str, Any] = {
            "task_id": f"c-legacy-{label}",
            "authorized_providers": ["prov-a"],
            "authorized_providers_explicit": True,
            "assigned_provider": "prov-a",
            "fanout_config": {
                "tier": "strong",
                "model": "different-model",
                "provider": "prov-a",
                "assigned_provider": "prov-a",
            },
        }
        asyncio.run(pin_fork_child(host, legacy_child, "root", legacy_child["task_id"], "feature"))

        fork_events = [payload for kind, payload in events if kind == "context_fork"]
        skipped_events = [payload for kind, payload in events if kind == "context_fork_skipped"]
        assert len(fork_events) == 1, f"{label}: expected exactly one context_fork event"
        assert fork_events[0]["compatible"] is False
        assert fork_events[0]["semantic_reuse"] is validator_passed

        if validator_passed:
            assert legacy_child["summary_trunk_ref"] == ref
            assert "assigned_provider" not in legacy_child
            assert "provider" not in legacy_child["fanout_config"]
            assert "assigned_provider" not in legacy_child["fanout_config"]
            assert skipped_events == []
        else:
            assert "summary_trunk_ref" not in legacy_child
            assert len(skipped_events) == 1

        # Declared semantic mode must obey the exact same validation boundary.
        declared_semantic: dict[str, Any] = {
            "task_id": f"c-sem-{label}",
            "context_mode": "semantic",
            "placement": "inherit",
            "authorized_providers": ["prov-a"],
            "authorized_providers_explicit": True,
            "fanout_config": {"tier": "strong", "model": "different-model"},
        }
        if validator_passed:
            asyncio.run(
                pin_fork_child(
                    host, declared_semantic, "root", declared_semantic["task_id"], "feature"
                )
            )
            assert declared_semantic["summary_trunk_ref"] == ref
        else:
            with pytest.raises(ChildPolicyError):
                asyncio.run(
                    pin_fork_child(
                        host, declared_semantic, "root", declared_semantic["task_id"], "feature"
                    )
                )


def test_law_legacy_undeclared_rejects_malformed_cache_key_and_prefers_exact_fork(
    tmp_path: Path,
) -> None:
    """Law 1.3b: Legacy undeclared fallback never sets ``semantic_reuse=True`` when
    ``cache_key`` is malformed (non-dict or non-bool ``redacted``), and prefers exact
    fork (``semantic_reuse=False``) when the checkpoint is cache-compatible.
    """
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
    summary_epoch = _write_parent_epoch(
        session=session,
        worktree=worktree,
        providers_path=providers_path,
        provider_name="prov-a",
        model="model-a",
        messages=_summary_trunk_messages(),
        epoch=1,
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

    host = replace(runtime._child_host(), emit=capture_emit)

    # Malformed cache_key shapes must fail closed even when on-disk checkpoint is valid summary.
    malformed_epochs: list[dict[str, Any]] = [
        {**summary_epoch, "cache_key": None},
        {**summary_epoch, "cache_key": "not-a-dict"},
        {**summary_epoch, "cache_key": {**summary_epoch["cache_key"], "redacted": None}},
        {**summary_epoch, "cache_key": {**summary_epoch["cache_key"], "redacted": 0}},
        {**summary_epoch, "cache_key": {**summary_epoch["cache_key"], "redacted": "false"}},
    ]
    for idx, bad_epoch in enumerate(malformed_epochs):
        events.clear()
        runtime._task_epochs["root"] = bad_epoch
        child: dict[str, Any] = {
            "task_id": f"c-bad-ck-{idx}",
            "authorized_providers": ["prov-a"],
            "authorized_providers_explicit": True,
            "fanout_config": {"tier": "strong", "model": "different-model"},
        }
        asyncio.run(pin_fork_child(host, child, "root", child["task_id"], "feature"))
        assert "summary_trunk_ref" not in child
        assert events[0][0] == "context_fork"
        assert events[0][1]["semantic_reuse"] is False
        assert events[1][0] == "context_fork_skipped"

    # Compatible summary epoch takes exact fork, never semantic_reuse=True.
    events.clear()
    runtime._task_epochs["root"] = summary_epoch
    compat_child: dict[str, Any] = {
        "task_id": "c-exact",
        "authorized_providers": ["prov-a"],
        "authorized_providers_explicit": True,
        "fanout_config": {"tier": "strong", "model": "model-a"},
        "shell_permission": True,
    }
    asyncio.run(pin_fork_child(host, compat_child, "root", "c-exact", "feature"))
    assert events == [
        (
            "context_fork",
            {
                "task_id": "root",
                "parent_task_id": "root",
                "child_task_id": "c-exact",
                "child_kind": "feature",
                "epoch": 1,
                "compatible": True,
                "semantic_reuse": False,
            },
        )
    ]
    assert "context_fork" in compat_child
    assert "summary_trunk_ref" not in compat_child
    assert "strict_pin" not in compat_child["fanout_config"]


# ---------------------------------------------------------------------------
# 2. Spread Admission & Lane Conservation Laws
# ---------------------------------------------------------------------------


def _assert_valid_router_fanout(
    child: dict[str, Any],
    *,
    authorized: tuple[str, ...],
) -> tuple[str, str]:
    fanout = child.get("fanout_config")
    assert isinstance(fanout, dict)
    tier = fanout.get("tier")
    model = fanout.get("model")
    assert isinstance(tier, str) and tier
    assert isinstance(model, str) and model
    assert "provider" not in fanout
    assert "assigned_provider" not in fanout
    _router, resolved_tier, resolved_model, _identity = provider_router(
        fanout,
        assigned_provider=child.get("assigned_provider"),
        authorized_providers=authorized,
        authorized_providers_explicit=True,
    )
    assert resolved_tier.value == tier
    assert resolved_model == model
    return tier, model


@pytest.mark.parametrize("candidates_variant", ["absent", "none"])
@pytest.mark.parametrize("context_mode", ["fresh", "semantic"])
@pytest.mark.parametrize(
    "topology",
    ["multi_same_tier", "single_authorized", "cross_tier_fallback", "debt_store_none"],
)
def test_law_spread_without_model_candidates_preserves_tier_and_model(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    candidates_variant: str,
    context_mode: str,
    topology: str,
) -> None:
    """Law 2.1a: ``placement="spread"`` without ``model_candidates`` never leaves
    ``fanout_config`` missing ``tier`` or ``model`` at any stage (``build_child_spec``,
    ``pin_fork_child``, ``resolve_assignment``), and always satisfies ``provider_router``.
    """
    session = tmp_path / "session"
    repo = tmp_path / "repo"
    worktree = session / "root"
    session.mkdir()
    worktree.mkdir()
    _init_repo(repo)

    entries = [
        {
            "name": "prov-a",
            "tier": "fast" if topology == "cross_tier_fallback" else "strong",
            "protocol": "chat_completions",
            "auth": "none",
            "base_url": "http://127.0.0.1:9001/v1",
            "model": "model-a",
            "max_in_flight": 4,
        },
        {
            "name": "prov-b",
            "tier": "fast" if topology == "cross_tier_fallback" else "strong",
            "protocol": "chat_completions",
            "auth": "none",
            "base_url": "http://127.0.0.1:9002/v1",
            "model": "model-b",
            "max_in_flight": 4,
        },
    ]
    providers_path = _write_providers(tmp_path / "providers.json", entries)
    monkeypatch.setenv("CAMBIUM_PROVIDERS", str(providers_path))

    authorized = ("prov-a",) if topology == "single_authorized" else ("prov-a", "prov-b")

    parent: dict[str, Any] = {
        "task_id": "root",
        "task": "root task",
        "repo": str(repo),
        "worktree_path": str(worktree),
        "branch": "main",
        "assigned_provider": "prov-a",
        "authorized_providers": list(authorized),
        "authorized_providers_explicit": True,
        "fanout_config": {
            "tier": "strong",
            "model": "model-a",
            "provider": "prov-a",
            "assigned_provider": "prov-a",
        },
        "_provider_pinned": False,
    }
    if candidates_variant == "none":
        parent["model_candidates"] = None

    child = build_child_spec(
        session,
        parent,
        {
            "child_task_id": "c-spread",
            "kind": "investigation",
            "spec": {
                "task": "inspect module",
                "context_mode": context_mode,
                "placement": "spread",
            },
        },
        {},
    )
    # Stage 1: immediately after build_child_spec.
    assert child["fanout_config"]["tier"] == "strong"
    assert child["fanout_config"]["model"] == "model-a"
    if topology != "cross_tier_fallback":
        _assert_valid_router_fanout(child, authorized=authorized)

    debt_store = None if topology == "debt_store_none" else DebtStore(session / "routing.json")
    runtime = _Runtime(
        session,
        None,
        debt_store=debt_store,
        provider_environment={"CAMBIUM_PROVIDERS": str(providers_path)},
        context_reuse=True,
    )
    if context_mode == "semantic":
        runtime._task_epochs["root"] = _write_parent_epoch(
            session=session,
            worktree=worktree,
            providers_path=providers_path,
            provider_name="prov-a",
            model="model-a",
            messages=_summary_trunk_messages(),
            authorized_providers=("prov-a", "prov-b"),
            epoch=1,
        )
    runtime.set_session_tasks([parent, child])
    host = runtime._child_host()

    # Stage 2: after pin_fork_child.
    asyncio.run(pin_fork_child(host, child, "root", "c-spread", "investigation"))
    assert child["fanout_config"]["tier"] == "strong"
    assert child["fanout_config"]["model"] == "model-a"
    assert "assigned_provider" not in child
    if topology != "cross_tier_fallback":
        _assert_valid_router_fanout(child, authorized=authorized)

    # Stage 3: after resolve_assignment.
    resolve_assignment(host, child)
    tier, model = _assert_valid_router_fanout(child, authorized=authorized)
    if topology == "multi_same_tier":
        assert child["assigned_provider"] == "prov-b"
        assert (tier, model) == ("strong", "model-b")
        assert host.lanes["prov-b"].in_flight == 1
    elif topology == "single_authorized":
        assert child["assigned_provider"] == "prov-a"
        assert (tier, model) == ("strong", "model-a")
        assert host.lanes["prov-a"].in_flight == 1
    elif topology == "cross_tier_fallback":
        assert child["assigned_provider"] == "prov-b"
        assert (tier, model) == ("fast", "model-b")
        assert host.lanes["prov-b"].in_flight == 1
    else:
        assert (tier, model) == ("strong", "model-a")


def test_law_spread_without_model_candidates_wave_and_disabled_context_reuse(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Law 2.1b: Parallel spread wave without ``model_candidates`` distributes across
    idle lanes while keeping valid ``tier``/``model`` on every child, including when
    ``context_reuse=False``.
    """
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
                "max_in_flight": 1,
            },
            {
                "name": "prov-b",
                "tier": "strong",
                "protocol": "chat_completions",
                "auth": "none",
                "base_url": "http://127.0.0.1:9002/v1",
                "model": "model-b",
                "max_in_flight": 1,
            },
            {
                "name": "prov-c",
                "tier": "strong",
                "protocol": "chat_completions",
                "auth": "none",
                "base_url": "http://127.0.0.1:9003/v1",
                "model": "model-c",
                "max_in_flight": 1,
            },
        ],
    )
    monkeypatch.setenv("CAMBIUM_PROVIDERS", str(providers_path))
    authorized = ("prov-a", "prov-b", "prov-c")
    parent = {
        "task_id": "root",
        "task": "root task",
        "repo": str(repo),
        "worktree_path": str(worktree),
        "branch": "main",
        "assigned_provider": "prov-a",
        "authorized_providers": list(authorized),
        "authorized_providers_explicit": True,
        "fanout_config": {"tier": "strong", "model": "model-a", "provider": "prov-a"},
        "_provider_pinned": False,
    }
    children = [
        build_child_spec(
            session,
            parent,
            {
                "child_task_id": f"c-{idx}",
                "kind": "investigation",
                "spec": {"task": f"probe {idx}", "context_mode": "fresh", "placement": "spread"},
            },
            {},
        )
        for idx in range(3)
    ]
    debt_store = DebtStore(session / "routing.json")
    runtime = _Runtime(
        session,
        None,
        debt_store=debt_store,
        provider_environment={"CAMBIUM_PROVIDERS": str(providers_path)},
        context_reuse=False,
    )
    runtime.set_session_tasks([parent, *children])
    host = runtime._child_host()

    assigned: list[str] = []
    for child in children:
        asyncio.run(pin_fork_child(host, child, "root", child["task_id"], "investigation"))
        _assert_valid_router_fanout(child, authorized=authorized)
        resolve_assignment(host, child)
        _assert_valid_router_fanout(child, authorized=authorized)
        assigned.append(child["assigned_provider"])

    # First two spread off prov-a onto idle prov-b/prov-c; third falls back to idle prov-a.
    assert set(assigned[:2]) == {"prov-b", "prov-c"}
    assert set(assigned) == {"prov-a", "prov-b", "prov-c"}
    for name in authorized:
        assert host.lanes[name].in_flight == 1

    # Fourth child must block on lane capacity across the full saturated pool.
    fourth = build_child_spec(
        session,
        parent,
        {
            "child_task_id": "c-3",
            "kind": "investigation",
            "spec": {"task": "probe 3", "context_mode": "fresh", "placement": "spread"},
        },
        {},
    )
    asyncio.run(pin_fork_child(host, fourth, "root", "c-3", "investigation"))
    with pytest.raises(LaneCapacityExhausted):
        resolve_assignment(host, fourth)
    _assert_valid_router_fanout(fourth, authorized=authorized)


@pytest.mark.parametrize("max_concurrency", [1, 2, 3])
@pytest.mark.parametrize("context_mode", ["fresh", "semantic"])
@pytest.mark.parametrize("with_candidates", [False, True])
@pytest.mark.parametrize("use_debt_store", [True, False])
def test_law_pinned_parallel_spread_pins_lane_reports_inherit_and_caps_concurrency(
    tmp_path: Path,
    max_concurrency: int,
    context_mode: str,
    with_candidates: bool,
    use_debt_store: bool,
) -> None:
    """Law 2.2a: Pinned ``_provider_pinned=True`` parallel ``spread`` ALWAYS sets
    ``_supervisor_pinned_lane=True``, emits ``resolved_placement="inherit"``, never
    leaks onto sibling lanes, and strictly enforces ``0 <= in_flight <= max_concurrency``.
    """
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
                "max_concurrency": max_concurrency,
                "rpm": 120,
            },
            {
                "name": "prov-b",
                "tier": "strong",
                "protocol": "chat_completions",
                "auth": "none",
                "base_url": "http://127.0.0.1:9002/v1",
                "model": "model-b",
                "max_concurrency": 8,
                "rpm": 120,
            },
        ],
    )
    parent: dict[str, Any] = {
        "task_id": "root",
        "task": "root task",
        "repo": str(repo),
        "worktree_path": str(worktree),
        "branch": "main",
        "assigned_provider": "prov-a",
        "authorized_providers": ["prov-a", "prov-b"],
        "authorized_providers_explicit": True,
        "fanout_config": {"tier": "strong", "model": "model-a"},
        "_provider_pinned": True,
    }
    if with_candidates:
        parent["model_candidates"] = ["model-a", "model-b"]

    total_children = max_concurrency + 3
    children = [
        build_child_spec(
            session,
            parent,
            {
                "child_task_id": f"c-{idx}",
                "kind": "investigation",
                "spec": {
                    "task": f"probe {idx}",
                    "context_mode": context_mode,
                    "placement": "spread",
                },
            },
            {},
        )
        for idx in range(total_children)
    ]

    events: list[tuple[str, dict[str, Any]]] = []
    debt_store = DebtStore(session / "routing.json") if use_debt_store else None
    runtime = _Runtime(
        session,
        None,
        debt_store=debt_store,
        provider_environment={"CAMBIUM_PROVIDERS": str(providers_path)},
        context_reuse=True,
    )

    async def capture_emit(kind: str, **payload: Any) -> None:
        events.append((kind, payload))

    if context_mode == "semantic":
        runtime._task_epochs["root"] = _write_parent_epoch(
            session=session,
            worktree=worktree,
            providers_path=providers_path,
            provider_name="prov-a",
            model="model-a",
            messages=_summary_trunk_messages(),
            authorized_providers=("prov-a", "prov-b"),
            epoch=1,
        )
    runtime.set_session_tasks([parent, *children])
    host = replace(runtime._child_host(), emit=capture_emit)

    for child in children:
        asyncio.run(pin_fork_child(host, child, "root", child["task_id"], "investigation"))
        assert child["assigned_provider"] == "prov-a"
        assert child["_supervisor_pinned_lane"] is True
        assert "spread_from_provider" not in child
        assert child["fanout_config"]["tier"] == "strong"
        assert child["fanout_config"]["model"] == "model-a"

    fork_events = [payload for kind, payload in events if kind == "context_fork"]
    assert len(fork_events) == total_children
    for payload in fork_events:
        assert payload["placement"] == "spread"
        assert payload["resolved_placement"] == "inherit"
        assert payload["spread_from_provider"] is None

    # Admit up to max_concurrency; verify strict conservation and zero leakage to prov-b.
    admitted = children[:max_concurrency]
    queued = children[max_concurrency:]
    for expected_in_flight, child in enumerate(admitted, start=1):
        resolve_assignment(host, child)
        assert child["_lane_reserved"] is True
        assert host.lanes["prov-a"].in_flight == expected_in_flight
        assert host.lanes["prov-a"].in_flight <= max_concurrency
        assert "prov-b" not in host.lanes or host.lanes["prov-b"].in_flight == 0

    # Idempotent re-admission of an already-reserved child must not inflate in_flight.
    resolve_assignment(host, admitted[0])
    assert host.lanes["prov-a"].in_flight == max_concurrency

    # Every child beyond max_concurrency must raise LaneCapacityExhausted.
    for extra in queued:
        with pytest.raises(LaneCapacityExhausted):
            resolve_assignment(host, extra)
        assert not extra.get("_lane_reserved")
        assert host.lanes["prov-a"].in_flight == max_concurrency

    # Releasing one slot admits exactly one queued child (lane conservation).
    release_lane(host.lanes, admitted[0])
    assert host.lanes["prov-a"].in_flight == max_concurrency - 1
    resolve_assignment(host, queued[0])
    assert queued[0]["_lane_reserved"] is True
    assert host.lanes["prov-a"].in_flight == max_concurrency

    # Releasing all reserved children (including double-release) returns in_flight to 0.
    for child in [*admitted, *queued]:
        release_lane(host.lanes, child)
        release_lane(host.lanes, child)
    assert host.lanes["prov-a"].in_flight == 0


def test_law_pinned_parallel_spread_concurrent_await_assignment_conservation(
    tmp_path: Path,
) -> None:
    """Law 2.2b: Concurrent ``await_assignment`` over a pinned parallel ``spread``
    wave never exceeds ``max_concurrency`` at any instant and conserves slots to 0.
    """
    session = tmp_path / "session"
    repo = tmp_path / "repo"
    worktree = session / "root"
    session.mkdir()
    worktree.mkdir()
    _init_repo(repo)
    max_concurrency = 2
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
                "max_concurrency": max_concurrency,
                "rpm": 120,
            },
            {
                "name": "prov-b",
                "tier": "strong",
                "protocol": "chat_completions",
                "auth": "none",
                "base_url": "http://127.0.0.1:9002/v1",
                "model": "model-b",
                "max_concurrency": 8,
                "rpm": 120,
            },
        ],
    )
    parent = {
        "task_id": "root",
        "task": "root task",
        "repo": str(repo),
        "worktree_path": str(worktree),
        "branch": "main",
        "assigned_provider": "prov-a",
        "authorized_providers": ["prov-a", "prov-b"],
        "authorized_providers_explicit": True,
        "model_candidates": ["model-a", "model-b"],
        "fanout_config": {"tier": "strong", "model": "model-a"},
        "_provider_pinned": True,
    }
    children = [
        build_child_spec(
            session,
            parent,
            {
                "child_task_id": f"c-wave-{idx}",
                "kind": "investigation",
                "spec": {"task": f"probe {idx}", "context_mode": "fresh", "placement": "spread"},
            },
            {},
        )
        for idx in range(8)
    ]

    async def _run_wave() -> tuple[int, int, int]:
        runtime = _Runtime(
            session,
            None,
            debt_store=DebtStore(session / "routing.json"),
            provider_environment={"CAMBIUM_PROVIDERS": str(providers_path)},
            context_reuse=True,
        )
        runtime.set_session_tasks([parent, *children])
        host = runtime._child_host()
        for child in children:
            await pin_fork_child(host, child, "root", child["task_id"], "investigation")

        active = 0
        peak_active = 0
        peak_in_flight = 0
        deadline = time.monotonic() + 5.0

        async def _worker(child: dict[str, Any]) -> None:
            nonlocal active, peak_active, peak_in_flight
            await await_assignment(host, child, deadline)
            try:
                assert child["assigned_provider"] == "prov-a"
                active += 1
                peak_active = max(peak_active, active)
                peak_in_flight = max(peak_in_flight, host.lanes["prov-a"].in_flight)
                assert host.lanes["prov-a"].in_flight <= max_concurrency
                await asyncio.sleep(0.01)
            finally:
                active -= 1
                release_lane(host.lanes, child)
                host.lane_changed.set()

        await asyncio.gather(*(_worker(child) for child in children))
        return peak_active, peak_in_flight, host.lanes["prov-a"].in_flight

    peak_active, peak_in_flight, final_in_flight = asyncio.run(_run_wave())
    assert 1 <= peak_active <= max_concurrency
    assert 1 <= peak_in_flight <= max_concurrency
    assert final_in_flight == 0
    assert all(not child.get("_lane_reserved") for child in children)


def test_law_pinned_spread_enforces_rpm_slots_and_rejects_pin_conflicts(tmp_path: Path) -> None:
    """Law 2.2c: Pinned spread also enforces RPM request slots independently of
    ``max_in_flight``, and ``build_child_spec`` rejects conflicting pin overrides.
    """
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
                "max_in_flight": 4,
                "rpm": 60,
            }
        ],
    )
    parent = {
        "task_id": "root",
        "task": "root task",
        "repo": str(repo),
        "worktree_path": str(worktree),
        "branch": "main",
        "assigned_provider": "prov-a",
        "authorized_providers": ["prov-a"],
        "authorized_providers_explicit": True,
        "fanout_config": {"tier": "strong", "model": "model-a", "reasoning_effort": "high"},
        "_provider_pinned": True,
    }

    # Conflicting pin fields are rejected at child spec construction.
    for bad_override in (
        {"fanout_config": {"tier": "strong", "model": "model-b"}},
        {"fanout_config": {"tier": "fast", "model": "model-a"}},
        {"fanout_config": {"tier": "strong", "model": "model-a", "reasoning_effort": "low"}},
        {"assigned_provider": "prov-b"},
    ):
        with pytest.raises(ValueError):
            build_child_spec(
                session,
                parent,
                {
                    "child_task_id": "c-conflict",
                    "kind": "investigation",
                    "spec": {
                        "task": "probe",
                        "context_mode": "fresh",
                        "placement": "spread",
                        **bad_override,
                    },
                },
                {},
            )

    # RPM request-slot exhaustion blocks even when max_in_flight has headroom.
    children = [
        build_child_spec(
            session,
            parent,
            {
                "child_task_id": f"c-rpm-{idx}",
                "kind": "investigation",
                "spec": {"task": f"probe {idx}", "context_mode": "fresh", "placement": "spread"},
            },
            {},
        )
        for idx in range(3)
    ]
    runtime = _Runtime(
        session,
        None,
        debt_store=DebtStore(session / "routing.json"),
        provider_environment={"CAMBIUM_PROVIDERS": str(providers_path)},
        context_reuse=True,
    )
    runtime.set_session_tasks([parent, *children])
    host = runtime._child_host()
    host.lanes["prov-a"] = LaneState(max_in_flight=4, requests_per_minute=2.0, request_slots=2.0)

    for child in children:
        asyncio.run(pin_fork_child(host, child, "root", child["task_id"], "investigation"))

    resolve_assignment(host, children[0])
    resolve_assignment(host, children[1])
    assert host.lanes["prov-a"].in_flight == 2
    with pytest.raises(LaneCapacityExhausted) as exc_info:
        resolve_assignment(host, children[2])
    assert exc_info.value.retry_at is not None
    assert host.lanes["prov-a"].in_flight == 2


# ---------------------------------------------------------------------------
# 3. Epoch Transition & Exhausted-Window Laws
# ---------------------------------------------------------------------------


def test_law_epoch_advanced_folded_from_order_partition() -> None:
    """Law 3.1a: ``invalid_context_epoch_advanced_fields`` accepts every integer pair
    satisfying ``0 <= folded_from_epoch < epoch`` (including first folds from 0 and
    multi-epoch jumps) and rejects every pair with ``folded_from_epoch < 0`` or
    ``folded_from_epoch >= epoch``.
    """
    epochs = [*range(-2, 12), 50, 1000]
    folded_values = [*range(-3, 13), 49, 50, 51, 999, 1000, 1001]

    for epoch in epochs:
        for folded_from in folded_values:
            msg = _valid_epoch_advanced_msg(epoch=epoch, folded_from_epoch=folded_from)
            invalid = invalid_context_epoch_advanced_fields(msg)
            if epoch >= 1 and 0 <= folded_from < epoch:
                assert invalid == [], (
                    f"expected valid for ({folded_from} -> {epoch}), got {invalid}"
                )
            else:
                assert invalid, f"expected invalid for ({folded_from} -> {epoch})"
                if folded_from < 0 or folded_from >= epoch:
                    assert "folded_from_epoch" in invalid, (
                        f"expected folded_from_epoch rejected for ({folded_from} -> {epoch}), "
                        f"got {invalid}"
                    )
                if epoch <= 0:
                    assert "epoch" in invalid


def test_law_epoch_advanced_rejects_non_int_types_and_unknown_fields() -> None:
    """Law 3.1b: Strict integer typing (rejecting ``bool``, ``float``, ``str``, ``None``),
    reason validation, and unknown-field fail-closed enforcement.
    """
    bad_folded_values: tuple[Any, ...] = (True, False, None, 0.0, 1.0, "0", [], {})
    for bad_folded in bad_folded_values:
        invalid = invalid_context_epoch_advanced_fields(
            _valid_epoch_advanced_msg(epoch=2, folded_from_epoch=bad_folded)
        )
        assert "folded_from_epoch" in invalid

    for bad_epoch in (True, False, None, 1.0, "1"):
        msg = _valid_epoch_advanced_msg(epoch=2, folded_from_epoch=0)
        msg["epoch"] = bad_epoch
        assert "epoch" in invalid_context_epoch_advanced_fields(msg)

    # reason may be None or any str, but not omitted or non-string.
    valid_none_reason = {**_valid_epoch_advanced_msg(epoch=1, folded_from_epoch=0), "reason": None}
    assert invalid_context_epoch_advanced_fields(valid_none_reason) == []
    bad_reasons: tuple[Any, ...] = (123, True, [], {})
    for bad_reason in bad_reasons:
        bad_msg = {**_valid_epoch_advanced_msg(epoch=1, folded_from_epoch=0), "reason": bad_reason}
        assert "reason" in invalid_context_epoch_advanced_fields(bad_msg)
    missing_reason = _valid_epoch_advanced_msg(epoch=1, folded_from_epoch=0)
    missing_reason.pop("reason")
    assert "reason" in invalid_context_epoch_advanced_fields(missing_reason)

    # Unknown extra field fails closed immediately.
    with_extra = {**_valid_epoch_advanced_msg(epoch=1, folded_from_epoch=0), "extra_field": 1}
    assert invalid_context_epoch_advanced_fields(with_extra) == ["extra_field"]


def test_law_exhausted_window_consistent_across_all_budget_suspension_reasons() -> None:
    """Law 3.2a: ``_checkpoint_is_exhausted_window`` treats all
    ``BUDGET_SUSPENSION_REASONS`` (``turn_limit``, ``token_budget``, ``wall_clock``)
    identically and rejects non-exhausted turns, invalid reasons, and mismatched windows.
    """
    assert BUDGET_SUSPENSION_REASONS == frozenset({"turn_limit", "token_budget", "wall_clock"})
    assert BUDGET_SUSPENSION_REASONS < SUSPENSION_REASONS

    valid_reasons: tuple[str | None, ...] = (
        *sorted(BUDGET_SUSPENSION_REASONS),
        "compaction",
        None,
    )
    for turn_limit in (1, 3, 10):
        window = {"id": f"win-{turn_limit}", "turn_limit": turn_limit}
        for reason in valid_reasons:
            cp = {"turn": turn_limit, "budget_window": window, "suspension_reason": reason}
            assert _Runtime._checkpoint_is_exhausted_window(cp, window) is True
            assert _Runtime._checkpoint_is_exhausted_window(cp, None) is True

            # Non-matching turns never qualify.
            for bad_turn in (0, turn_limit - 1, turn_limit + 1, -1, True, None, str(turn_limit)):
                assert (
                    _Runtime._checkpoint_is_exhausted_window({**cp, "turn": bad_turn}, window)
                    is False
                )

            # Mismatched or invalid target window never qualifies.
            bad_windows: tuple[Any, ...] = (
                {"id": "other-win", "turn_limit": turn_limit},
                {"id": window["id"], "turn_limit": turn_limit + 1},
                "not-a-mapping",
                [],
            )
            for bad_window in bad_windows:
                assert _Runtime._checkpoint_is_exhausted_window(cp, bad_window) is False

            # Invalid checkpoint budget_window never qualifies.
            for bad_cp_window in (
                None,
                {},
                {"id": window["id"], "turn_limit": 0},
                {"id": window["id"], "turn_limit": -1},
                {"id": window["id"], "turn_limit": True},
                "bad",
            ):
                assert (
                    _Runtime._checkpoint_is_exhausted_window(
                        {**cp, "budget_window": bad_cp_window}, None
                    )
                    is False
                )

    # Non-suspension reasons are always rejected even on an exhausted turn.
    window = {"id": "win-3", "turn_limit": 3}
    for bad_reason in ("unexpected", "", "budget", "timeout", 42, True):
        assert (
            _Runtime._checkpoint_is_exhausted_window(
                {"turn": 3, "budget_window": window, "suspension_reason": bad_reason},
                window,
            )
            is False
        )


@pytest.mark.parametrize(
    "checkpoint_reason", [*sorted(BUDGET_SUSPENSION_REASONS), "compaction", None]
)
@pytest.mark.parametrize("pause_reason", [*sorted(BUDGET_SUSPENSION_REASONS), "compaction"])
@pytest.mark.parametrize(
    "scenario",
    ["bumped_exhausted", "bumped_non_exhausted", "same_generation", "regressed_generation"],
)
def test_law_verify_pause_checkpoint_exhausted_window_decision_table(
    tmp_path: Path,
    checkpoint_reason: str | None,
    pause_reason: str,
    scenario: str,
) -> None:
    """Law 3.2b: ``_verify_pause_checkpoint`` obeys the exact exhausted-window decision
    table across every ``(checkpoint_reason, pause_reason, generation_scenario)`` tuple.
    """
    session = tmp_path / "session"
    worktree = session / "root"
    session.mkdir()
    _init_repo(worktree)
    window = {"id": "win-law", "turn_limit": 3}

    if scenario == "bumped_exhausted":
        cp_gen, verify_gen, turn = 1, 2, 3
    elif scenario == "bumped_non_exhausted":
        cp_gen, verify_gen, turn = 1, 2, 2
    elif scenario == "same_generation":
        cp_gen, verify_gen, turn = 1, 1, 3
    else:
        cp_gen, verify_gen, turn = 2, 1, 3

    config = _make_agent_config(
        session=session, worktree=worktree, generation=cp_gen, budget_window=window
    )
    write_generation(worktree, cp_gen)
    saved = write_checkpoint_file(
        config,
        turn=turn,
        transcript=[{"role": "user", "content": "step"}],
        usage={},
        commits_so_far=[],
        no_progress_actions=0,
        compaction_deferred=(checkpoint_reason == "compaction"),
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
            generation=verify_gen,
            suspension_reason=pause_reason,
            expected_turn=turn,
        )
    )

    if scenario == "bumped_exhausted":
        expected_ok = (pause_reason in BUDGET_SUSPENSION_REASONS) or (
            checkpoint_reason == pause_reason
        )
    elif scenario == "same_generation":
        expected_ok = checkpoint_reason == pause_reason
    else:
        expected_ok = False

    if expected_ok:
        assert error is None
        assert checkpoint is not None
        assert resume_payload is not None
        assert resume_payload["checkpoint_ref"] == checkpoint_ref
    else:
        assert error == "checkpoint_mismatch"
        assert checkpoint is None
        assert resume_payload is None
