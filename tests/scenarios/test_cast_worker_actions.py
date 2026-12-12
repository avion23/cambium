"""Unit & scenario tests for CAST worker_actions fixes (options 1, 2, 4, 13)."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from cambium import checkpoints as cp_mod
from cambium import worker_actions
from cambium.fencing import write_generation
from cambium.worker_config import AgentConfig, git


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
            "init",
            cwd=path,
        )[0]
        == 0
    )
    write_generation(path, generation)
    return path


def _agent_config(worktree: Path, **overrides: Any) -> AgentConfig:
    defaults: dict[str, Any] = {
        "task_id": "t1",
        "generation": 1,
        "task": "verify CAST worker_actions",
        "worktree": worktree,
        "base_commit": None,
        "fanout_config": {"tier": "balanced", "model": "loopback-model"},
        "max_turns": 6,
        "max_tokens": 10_000,
        "shell_permission": False,
        "network_permission": False,
        "heartbeat_interval_s": 0.1,
        "max_wall_s": 60.0,
        "checkpoint_root": None,
        "context_reuse": True,
    }
    defaults.update(overrides)
    return AgentConfig(**defaults)


def _fork_descriptor(cp: cp_mod.ContextCheckpoint) -> dict[str, Any]:
    ck = cp.cache_key
    return {
        "checkpoint_ref": cp.checkpoint_ref,
        "provider": ck.provider,
        "model": ck.model,
        "cache_identity": ck.cache_identity,
        "system_sha256": ck.system_sha256,
        "tools_sha256": ck.tools_sha256,
        "prefix_sha256": ck.prefix_sha256,
        "suffix_sha256": ck.suffix_sha256,
        "full_sha256": ck.full_sha256,
        "prefix_bytes": ck.prefix_bytes,
        "provider_boundary": dict(ck.provider_boundary),
    }


def _make_fork_fixture(
    tmp_path: Path,
    *,
    endpoint: str = "https://api.example.invalid/v1",
    protocol: str = "openai",
    authmode: str = "api_key",
    reasoning_effort: str | None = "medium",
) -> tuple[cp_mod.ContextCheckpoint, AgentConfig, list[dict[str, Any]]]:
    wt = _make_worktree(tmp_path / "wt")
    cp_root = tmp_path / "cp"
    parent_cfg = _agent_config(wt, task_id="parent", checkpoint_root=cp_root)
    tools = worker_actions.exposed_tool_schemas(parent_cfg)
    boundary = {
        "provider": "loopback",
        "endpoint": endpoint,
        "authmode": authmode,
        "api_key_env": "TEST_KEY",
        "provider_env_keys": [],
        "authorized_providers": None,
        "authorized_providers_explicit": False,
        "protocol": protocol,
        "model": "loopback-model",
        "tier": "balanced",
        "reasoning_effort": reasoning_effort,
        "provider_config_path": "/tmp/providers.toml",
    }
    parent_cp = cp_mod.write_epoch_checkpoint(
        parent_cfg,
        turn=1,
        epoch=1,
        provider_messages=[
            {"role": "system", "content": "system prompt"},
            cp_mod.task_message("parent task"),
        ],
        continuation_suffix=[{"role": "user", "content": "obs"}],
        provider="loopback",
        model="loopback-model",
        provider_compat={"loopback": (protocol, reasoning_effort)},
        tools_sha256=cp_mod.tools_sha256(tools),
        provider_boundary=boundary,
    )
    assert parent_cp is not None
    child_cfg = _agent_config(
        wt,
        task_id="child-1",
        task="child objective",
        checkpoint_root=cp_root,
        context_fork=_fork_descriptor(parent_cp),
    )
    return parent_cp, child_cfg, tools


# ---------------------------------------------------------------------------
# Option 1 & 2: Disjoint Anthropic & inclusive cache usage accounting
# ---------------------------------------------------------------------------


def test_usage_budget_charge_anthropic_disjoint_never_clamps_or_double_subtracts() -> None:
    # Cold turn with cache creation + uncached input + output.
    turn1 = {
        "input_tokens": 200,
        "cache_creation_input_tokens": 8_000,
        "cache_read_input_tokens": 0,
        "output_tokens": 100,
    }
    assert worker_actions.usage_total(turn1) == 8_300
    charge1, baseline1 = worker_actions.usage_budget_charge(turn1, previous_prompt_tokens=0)
    assert charge1 == 8_300
    assert baseline1 == 8_200

    # Warm turn: input_tokens (100) << cache_read_input_tokens (10_000).
    # Must charge uncached_input (100) + cache_write (500) + output (50) = 650,
    # never max(0, 100 - 10_000) == 0 and never subtracting previous_prompt_tokens.
    turn2 = {
        "input_tokens": 100,
        "cache_creation_input_tokens": 500,
        "cache_read_input_tokens": 10_000,
        "output_tokens": 50,
    }
    assert worker_actions.usage_total(turn2) == 10_650
    charge2, baseline2 = worker_actions.usage_budget_charge(turn2, previous_prompt_tokens=baseline1)
    assert charge2 == 650
    assert baseline2 == 10_600


def test_usage_budget_charge_inclusive_known_cache_no_double_subtraction() -> None:
    # Turn 1: cold OpenAI/Codex turn with explicit cached_tokens=0.
    turn1 = {
        "prompt_tokens": 1_000,
        "completion_tokens": 100,
        "prompt_tokens_details": {"cached_tokens": 0},
    }
    charge1, baseline1 = worker_actions.usage_budget_charge(turn1, previous_prompt_tokens=0)
    assert (charge1, baseline1) == (1_100, 1_000)

    # Turn 2: warm hit — 1_000 cached, 200 new uncached prompt tokens, 50 completion.
    # Must NOT subtract previous_prompt_tokens (1_000) from uncached_input (200).
    turn2 = {
        "prompt_tokens": 1_200,
        "completion_tokens": 50,
        "prompt_tokens_details": {"cached_tokens": 1_000},
    }
    charge2, baseline2 = worker_actions.usage_budget_charge(turn2, previous_prompt_tokens=baseline1)
    assert (charge2, baseline2) == (250, 1_200)

    # Turn 3: cache eviction (cached_tokens=0) charges full uncached prompt + completion.
    turn3 = {
        "prompt_tokens": 1_500,
        "completion_tokens": 60,
        "cached_tokens": 0,
    }
    charge3, baseline3 = worker_actions.usage_budget_charge(turn3, previous_prompt_tokens=baseline2)
    assert (charge3, baseline3) == (1_560, 1_500)

    # Turn 4: transition to cache-unknown call uses total_input baseline (1_500).
    turn4 = {"prompt_tokens": 1_700, "completion_tokens": 40}
    charge4, baseline4 = worker_actions.usage_budget_charge(turn4, previous_prompt_tokens=baseline3)
    assert (charge4, baseline4) == (240, 1_700)


def test_usage_budget_charge_unknown_cache_preserves_marginal_delta() -> None:
    usage = {"prompt_tokens": 17, "completion_tokens": 9, "total_tokens": 26}
    assert worker_actions.usage_budget_charge(usage, 0) == (26, 17)
    assert worker_actions.usage_budget_charge(usage, 17) == (9, 17)
    assert worker_actions.usage_budget_charge({"total_tokens": 9}, 17) == (9, 0)


@pytest.mark.parametrize(
    "bad_value",
    [-1, -0.5, True, False, "10", None, float("nan"), float("inf"), -float("inf")],
)
@pytest.mark.parametrize("field", ["cache_read_input_tokens", "cache_creation_input_tokens"])
def test_usage_invalid_anthropic_cache_fields_fail_closed(field: str, bad_value: Any) -> None:
    usage = {"input_tokens": 100, "output_tokens": 20, field: bad_value}
    assert worker_actions.invalid_usage_fields(usage) == (field,)
    assert worker_actions.usage_total(usage) is None
    assert worker_actions.usage_budget_charge(usage, 0) == (0, 0)
    cumulative = {"input_tokens": 5, "total_tokens": 5}
    assert worker_actions.accumulate_usage(cumulative, usage) == {
        "input_tokens": 5,
        "total_tokens": 5,
    }


def test_usage_total_partial_disjoint_fails_closed() -> None:
    assert worker_actions.usage_total({"cache_read_input_tokens": 500}) is None
    assert (
        worker_actions.usage_total({"input_tokens": 10, "cache_creation_input_tokens": 500}) is None
    )
    assert worker_actions.usage_budget_charge({"cache_read_input_tokens": 500}, 0) == (0, 0)


def test_accumulate_usage_preserves_anthropic_cache_counters_and_total() -> None:
    cumulative: dict[str, int] = {}
    worker_actions.accumulate_usage(
        cumulative,
        {
            "input_tokens": 100,
            "cache_creation_input_tokens": 5_000,
            "cache_read_input_tokens": 0,
            "output_tokens": 50,
        },
    )
    worker_actions.accumulate_usage(
        cumulative,
        {
            "input_tokens": 80,
            "cache_creation_input_tokens": 200,
            "cache_read_input_tokens": 5_000,
            "output_tokens": 40,
        },
    )
    assert cumulative == {
        "input_tokens": 180,
        "cache_creation_input_tokens": 5_200,
        "cache_read_input_tokens": 5_000,
        "output_tokens": 90,
        "total_tokens": 10_470,
    }


# ---------------------------------------------------------------------------
# Option 4: Worker-side provider_boundary & prompt_policy fork validation
# ---------------------------------------------------------------------------


def test_resolve_fork_prefix_validates_active_provider_boundary(tmp_path: Path) -> None:
    parent_cp, child_cfg, tools = _make_fork_fixture(
        tmp_path,
        endpoint="https://api.example.invalid/v1/",
        protocol="openai",
        authmode="api_key",
        reasoning_effort="medium",
    )
    matching_boundary = {
        "endpoint": "https://api.example.invalid/v1",  # trailing slash normalized
        "protocol": "openai",
        "authmode": "api_key",
        "reasoning_effort": "medium",
    }

    # Matching active boundary succeeds.
    cp_out, msg_out, skip = worker_actions.resolve_fork_prefix(
        child_cfg,
        tools,
        "loopback-model",
        active_boundaries={"loopback": matching_boundary},
    )
    assert skip is None
    assert cp_out == parent_cp
    assert msg_out is not None

    # Default (None) and empty active_boundaries remain compatible.
    for boundaries in (None, {}):
        cp_out, msg_out, skip = worker_actions.resolve_fork_prefix(
            child_cfg, tools, "loopback-model", active_boundaries=boundaries
        )
        assert skip is None and cp_out == parent_cp and msg_out is not None

    # Missing provider in non-empty active_boundaries skips fork.
    cp_out, msg_out, skip = worker_actions.resolve_fork_prefix(
        child_cfg,
        tools,
        "loopback-model",
        active_boundaries={"other-provider": matching_boundary},
    )
    assert cp_out is None and msg_out is None
    assert skip == "active provider boundary missing for loopback"


@pytest.mark.parametrize(
    ("field", "mutated_value"),
    [
        ("endpoint", "https://api.other.invalid/v1"),
        ("protocol", "anthropic"),
        ("authmode", "codex_chatgpt"),
        ("reasoning_effort", "high"),
        ("supports_native_tools", True),
    ],
)
def test_resolve_fork_prefix_rejects_mismatched_active_boundary_fields(
    tmp_path: Path, field: str, mutated_value: Any
) -> None:
    _, child_cfg, tools = _make_fork_fixture(tmp_path)
    active = {
        "endpoint": "https://api.example.invalid/v1",
        "protocol": "openai",
        "authmode": "api_key",
        "reasoning_effort": "medium",
        "supports_native_tools": False,
    }
    # Baseline with supports_native_tools=False matches legacy boundary omitting the field.
    cp_ok, _, skip_ok = worker_actions.resolve_fork_prefix(
        child_cfg, tools, "loopback-model", active_boundaries={"loopback": active}
    )
    assert skip_ok is None and cp_ok is not None

    mismatched = {**active, field: mutated_value}
    cp_out, msg_out, skip = worker_actions.resolve_fork_prefix(
        child_cfg, tools, "loopback-model", active_boundaries={"loopback": mismatched}
    )
    assert cp_out is None and msg_out is None
    assert skip == f"active provider boundary {field} mismatch"


def test_resolve_fork_prefix_validates_recorded_prompt_policy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    parent_cp, child_cfg, tools = _make_fork_fixture(tmp_path)

    # Checkpoint without recorded prompt_policy passes when expected_prompt_policy is given.
    cp_out, msg_out, skip = worker_actions.resolve_fork_prefix(
        child_cfg, tools, "loopback-model", expected_prompt_policy="policy-sha-v1"
    )
    assert skip is None and cp_out == parent_cp and msg_out is not None

    # Simulate a checkpoint whose cache_key records prompt_policy.
    ck_dict = {
        field: getattr(parent_cp.cache_key, field)
        for field in (
            "provider",
            "model",
            "cache_identity",
            "protocol",
            "reasoning_effort",
            "system_sha256",
            "tools_sha256",
            "prefix_sha256",
            "suffix_sha256",
            "full_sha256",
            "prefix_bytes",
            "message_count",
            "redacted",
            "provider_boundary",
        )
    }
    ck_with_policy = SimpleNamespace(**ck_dict, prompt_policy="policy-sha-v1")
    patched_cp = replace(parent_cp, cache_key=ck_with_policy)  # type: ignore[arg-type]
    monkeypatch.setattr(worker_actions, "load_epoch_checkpoint", lambda *args, **kwargs: patched_cp)

    # Exact match succeeds.
    cp_ok, _, skip_ok = worker_actions.resolve_fork_prefix(
        child_cfg, tools, "loopback-model", expected_prompt_policy="policy-sha-v1"
    )
    assert skip_ok is None and cp_ok == patched_cp

    # Mismatch skips cleanly.
    cp_bad, msg_bad, skip_bad = worker_actions.resolve_fork_prefix(
        child_cfg, tools, "loopback-model", expected_prompt_policy="policy-sha-v2"
    )
    assert cp_bad is None and msg_bad is None
    assert skip_bad == "prompt policy mismatch"

    # Unspecified expected_prompt_policy skips the check.
    cp_none, _, skip_none = worker_actions.resolve_fork_prefix(
        child_cfg, tools, "loopback-model", expected_prompt_policy=None
    )
    assert skip_none is None and cp_none == patched_cp


# ---------------------------------------------------------------------------
# Option 13: Observation bounding unit consistency & final_synthesis delegate
# ---------------------------------------------------------------------------


def test_bound_observation_uses_consistent_codepoint_and_byte_units() -> None:
    header = "tool read_file ok=True\n"
    body = "🎉" * 100  # 100 codepoints, 400 UTF-8 bytes
    content = header + body

    # Default char mode: limit=80 chars should keep 23 codepoints (not 5 via cap_utf8).
    char_bounded = worker_actions._bound_observation(content, 80)
    assert len(char_bounded) <= 80
    assert "observation char(s) omitted" in char_bounded
    assert char_bounded.count("🎉") == 23

    # Tight char mode (room <= 0): clips by codepoints, not bytes.
    tight_char = worker_actions._bound_observation(content, 40)
    assert len(tight_char) == 40
    assert tight_char.count("🎉") == 40 - len(header)

    # Byte mode: limit=80 UTF-8 bytes keeps 5 emojis (20 bytes) + marker <= 80 bytes.
    byte_bounded = worker_actions._bound_observation(content, 80, by_bytes=True)
    assert len(byte_bounded.encode("utf-8")) <= 80
    assert "observation byte(s) omitted" in byte_bounded
    assert byte_bounded.count("🎉") == 5


def test_summarize_transcript_handles_byte_measure_on_multibyte_observations() -> None:
    header = "tool read_file ok=True\n"
    # 100 4-byte emojis = 400 bytes, 100 chars.
    # Previously, overflow in bytes (~200) was subtracted from len(content) (123 chars),
    # yielding target <= 0 and dropping the entire turn instead of bounding it!
    obs = {"role": "user", "content": header + "🎉" * 100}
    transcript = [
        {"role": "assistant", "content": '{"type":"tool_call","calls":[]}'},
        obs,
    ]

    def utf8_bytes(messages: list[dict[str, Any]]) -> int:
        return sum(len(str(m.get("content", "")).encode("utf-8")) for m in messages)

    budget = 300
    fitted = worker_actions.summarize_transcript(transcript, budget, measure=utf8_bytes)
    assert utf8_bytes(fitted) <= budget
    # The observation turn MUST be retained (bounded), not dropped!
    assert any(
        isinstance(m.get("content"), str) and m["content"].startswith(header) for m in fitted
    )
    obs_out = next(m["content"] for m in fitted if m["content"].startswith(header))
    assert "observation byte(s) omitted" in obs_out

    # Also verify canonical_message_list_bytes (JSON byte measure with escaping overhead).
    json_budget = 450
    fitted_json = worker_actions.summarize_transcript(
        transcript,
        json_budget,
        measure=worker_actions.canonical_message_list_bytes,
    )
    assert worker_actions.canonical_message_list_bytes(fitted_json) <= json_budget
    assert any(
        isinstance(m.get("content"), str) and m["content"].startswith(header) for m in fitted_json
    )

    # Default char measure still bounds multibyte observations accurately in chars.
    long_obs = {"role": "user", "content": header + "🎉" * 200}
    long_transcript = [
        {"role": "assistant", "content": '{"type":"tool_call","calls":[]}'},
        long_obs,
    ]
    char_budget = 250
    fitted_chars = worker_actions.summarize_transcript(long_transcript, char_budget)
    assert worker_actions.transcript_chars(fitted_chars) <= char_budget
    obs_char_out = next(m["content"] for m in fitted_chars if m["content"].startswith(header))
    assert "observation char(s) omitted" in obs_char_out
    assert obs_char_out.count("🎉") > 30


def test_permission_denied_blocks_delegate_during_final_synthesis(tmp_path: Path) -> None:
    cfg = _agent_config(tmp_path)
    delegate_args = {"child_task_id": "c1", "kind": "feature", "spec": {"task": "sub"}}

    assert worker_actions.permission_denied("delegate", delegate_args, cfg) is None
    assert (
        worker_actions.permission_denied("delegate", delegate_args, cfg, final_synthesis=False)
        is None
    )
    denial = worker_actions.permission_denied("delegate", delegate_args, cfg, final_synthesis=True)
    assert denial == "permission_denied:delegate_during_final_synthesis"

    # Non-delegate read/edit tools remain allowed during final_synthesis.
    assert (
        worker_actions.permission_denied(
            "read_batch", {"paths": ["a.py"]}, cfg, final_synthesis=True
        )
        is None
    )
    assert (
        worker_actions.permission_denied("git_op", {"op": "diff"}, cfg, final_synthesis=True)
        is None
    )
    assert (
        worker_actions.permission_denied("run_shell", {"cmd": "echo"}, cfg, final_synthesis=True)
        == "permission_denied:shell"
    )
