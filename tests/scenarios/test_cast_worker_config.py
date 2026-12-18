"""Regression and contract tests for worker_config (W2)."""

from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from cambium.checkpoints import ContextForkError
from cambium.supervisor_wire import batch_rejection_feedback
from cambium.worker_config import (
    MAX_DIFF_BYTES,
    MAX_ENVELOPE_FIELD_CHARS,
    MAX_REJECTION_FEEDBACK_CHARS,
    MAX_SUMMARY_CHARS,
    MAX_TRANSCRIPT_CHARS,
    AgentConfig,
    ParentEnvelopeError,
    bounded_text,
    bounded_user_text,
    cap_diff,
    config_from_run,
    merge_task_config,
    provider_router,
    user_summary,
    validate_parent_envelope,
    validate_resume,
)

_EPOCH_REF = f"epoch-agent/epoch-001-{'a' * 16}-{'b' * 16}.json"


def _base_config(**overrides: Any) -> AgentConfig:
    defaults: dict[str, Any] = {
        "task_id": "w2-task",
        "generation": 1,
        "task": "verify worker_config invariants",
        "worktree": None,
        "base_commit": None,
        "fanout_config": {"tier": "strong", "model": "model-a"},
        "max_turns": 10,
        "max_tokens": 10_000,
        "shell_permission": False,
        "network_permission": False,
        "heartbeat_interval_s": 0.1,
        "max_wall_s": 60.0,
        "checkpoint_root": None,
    }
    defaults.update(overrides)
    return AgentConfig(**defaults)


def _write_providers(path: Path) -> Path:
    path.write_text(
        json.dumps(
            {
                "providers": [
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
                ]
            }
        ),
        encoding="utf-8",
    )
    return path


def _valid_resume(**overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "checkpoint_ref": _EPOCH_REF,
        "epoch": 1,
        "child_ids": [],
        "child_usage": [],
        "child_results": [],
        "child_results_truncated": False,
        "workspace_changed": False,
        "rejection_feedback": None,
    }
    payload.update(overrides)
    return payload


def _valid_envelope(**overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "parent_task_id": "parent-1",
        "unified_diff": "",
        "diff_truncated": False,
        "summary": "ok",
        "metric_score": None,
        "metric_breakdown": {},
        "commits": [],
        "files_changed": [],
        "status": "succeeded",
    }
    payload.update(overrides)
    return payload


# ---------------------------------------------------------------------------
# 1. rolling_compact_threshold_high <= max_transcript_chars clamping
# ---------------------------------------------------------------------------


def test_rolling_compact_threshold_clamped_across_all_config_constructors() -> None:
    direct = _base_config(max_transcript_chars=4_000, rolling_compact_threshold_high=25_000)
    assert direct.rolling_compact_threshold_high == 4_000

    defaulted = _base_config(max_transcript_chars=4_000, rolling_compact_threshold_high=0)
    assert defaulted.rolling_compact_threshold_high == 4_000

    preserved = _base_config(max_transcript_chars=4_000, rolling_compact_threshold_high=1_500)
    assert preserved.rolling_compact_threshold_high == 1_500

    shrunk = replace(preserved, max_transcript_chars=1_000)
    assert shrunk.rolling_compact_threshold_high == 1_000

    from_init = AgentConfig.from_init(
        {
            "task_id": "init-clamp",
            "max_transcript_chars": 8_000,
            "rolling_compact_threshold_high": 99_000,
        }
    )
    assert from_init.max_transcript_chars == 8_000
    assert from_init.rolling_compact_threshold_high == 8_000

    from_init_default_budget = AgentConfig.from_init(
        {
            "task_id": "init-default-clamp",
            "rolling_compact_threshold_high": MAX_TRANSCRIPT_CHARS + 50_000,
        }
    )
    assert from_init_default_budget.rolling_compact_threshold_high == MAX_TRANSCRIPT_CHARS

    from_run = config_from_run(
        {
            "task_id": "run-clamp",
            "task": "work",
            "max_transcript_chars": 3_000,
            "rolling_compact_threshold_high": 9_000,
        }
    )
    assert from_run.rolling_compact_threshold_high == 3_000


def test_merge_task_config_clamps_rolling_threshold_and_respects_init_authority() -> None:
    init = {"task_id": "t-merge", "max_transcript_chars": 5_000}
    init_cfg = AgentConfig.from_init(init)
    merged = merge_task_config(
        init_cfg,
        init,
        {"task": "work", "max_transcript_chars": 50_000, "rolling_compact_threshold_high": 20_000},
    )
    assert merged.max_transcript_chars == 5_000
    assert merged.rolling_compact_threshold_high == 5_000

    # When init omits max_transcript_chars, run_task can lower it and clamp init's threshold.
    init_threshold_only = {"task_id": "t-merge-2", "rolling_compact_threshold_high": 40_000}
    init_cfg_2 = AgentConfig.from_init(init_threshold_only)
    merged_2 = merge_task_config(
        init_cfg_2,
        init_threshold_only,
        {"task": "work", "max_transcript_chars": 10_000},
    )
    assert merged_2.max_transcript_chars == 10_000
    assert merged_2.rolling_compact_threshold_high == 10_000


@pytest.mark.parametrize(
    "kwargs",
    [
        {"rolling_compact_threshold_high": -1},
        {"rolling_compact_threshold_high": True},
        {"rolling_compact_threshold_high": False},
        {"max_transcript_chars": 0},
        {"max_transcript_chars": -100},
        {"max_transcript_chars": True},
        {"progress_window": -1},
        {"progress_window": False},
    ],
)
def test_agent_config_rejects_invalid_threshold_and_budget_types(kwargs: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        _base_config(**kwargs)


# ---------------------------------------------------------------------------
# 2. strict_pin propagation and validation in provider_router & AgentConfig
# ---------------------------------------------------------------------------


def test_provider_router_propagates_and_validates_strict_pin(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    providers_path = _write_providers(tmp_path / "providers.json")
    monkeypatch.setenv("CAMBIUM_PROVIDERS", str(providers_path))

    # Top-level strict_pin=True overrides nested diffundo strict_pin=False.
    router_top, _tier, _model, _identity = provider_router(
        {
            "tier": "strong",
            "model": "model-a",
            "strict_pin": True,
            "diffundo": {"strict_pin": False},
        },
        assigned_provider="prov-a",
        authorized_providers=("prov-a", "prov-b"),
        authorized_providers_explicit=True,
    )
    assert router_top._strict_pin is True
    assert router_top.pinned_provider == "prov-a"

    # Nested diffundo / router sections also propagate strict_pin=True.
    for section_key in ("diffundo", "router"):
        router_nested, _, _, _ = provider_router(
            {"tier": "strong", "model": "model-a", section_key: {"strict_pin": True}},
            assigned_provider="prov-a",
        )
        assert router_nested._strict_pin is True

    # Malformed non-boolean strict_pin fails closed instead of silently coercing via bool().
    for bad_value in ("false", "true", 1, 0):
        with pytest.raises(ValueError, match="strict_pin must be a boolean"):
            provider_router(
                {"tier": "strong", "model": "model-a", "strict_pin": bad_value},
                assigned_provider="prov-a",
            )
        with pytest.raises(ValueError, match="strict_pin must be a boolean"):
            provider_router(
                {"tier": "strong", "model": "model-a", "diffundo": {"strict_pin": bad_value}},
                assigned_provider="prov-a",
            )


def test_trunk_agent_config_enforces_strict_pin_without_mutating_caller(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    providers_path = _write_providers(tmp_path / "providers.json")
    monkeypatch.setenv("CAMBIUM_PROVIDERS", str(providers_path))

    caller_fanout: dict[str, Any] = {
        "tier": "strong",
        "model": "model-a",
        "diffundo": {"strict_pin": False},
    }
    trunk_cfg = AgentConfig.from_init(
        {
            "task_id": "child-trunk",
            "required_context_mode": "trunk",
            "assigned_provider": "prov-a",
            "fanout_config": caller_fanout,
        }
    )
    assert "strict_pin" not in caller_fanout
    assert trunk_cfg.fanout_config is not None
    assert trunk_cfg.fanout_config["strict_pin"] is True

    router, _, _, _ = provider_router(
        trunk_cfg.fanout_config,
        assigned_provider=trunk_cfg.assigned_provider,
    )
    assert router._strict_pin is True
    assert router.pinned_provider == "prov-a"

    # Non-trunk modes leave strict_pin unset.
    for mode in (None, "semantic", "fresh"):
        other_cfg = _base_config(
            required_context_mode=mode,
            fanout_config={"tier": "strong", "model": "model-a"},
        )
        assert other_cfg.fanout_config is not None
        assert "strict_pin" not in other_cfg.fanout_config

    # merge_task_config enforces strict_pin=True when init sets trunk and run
    # supplies fanout_config.
    init_trunk = {"task_id": "child-trunk-merge", "required_context_mode": "trunk"}
    merged_trunk = merge_task_config(
        AgentConfig.from_init(init_trunk),
        init_trunk,
        {"task": "work", "fanout_config": {"tier": "strong", "model": "model-a"}},
    )
    assert merged_trunk.fanout_config is not None
    assert merged_trunk.fanout_config["strict_pin"] is True


# ---------------------------------------------------------------------------
# 3. UTF-8 byte vs codepoint alignment
# ---------------------------------------------------------------------------


def test_validate_resume_enforces_rejection_feedback_utf8_byte_cap() -> None:
    exact_ascii = "a" * MAX_REJECTION_FEEDBACK_CHARS
    assert validate_resume(_valid_resume(rejection_feedback=exact_ascii)) is not None

    with pytest.raises(ContextForkError, match="UTF-8 bytes"):
        validate_resume(_valid_resume(rejection_feedback=exact_ascii + "a"))

    # 4-byte emoji: exact byte boundary passes; +1 emoji exceeds byte cap despite < 1200 chars.
    exact_emoji = "😀" * (MAX_REJECTION_FEEDBACK_CHARS // 4)
    assert len(exact_emoji.encode("utf-8")) == MAX_REJECTION_FEEDBACK_CHARS
    assert validate_resume(_valid_resume(rejection_feedback=exact_emoji)) is not None

    over_bytes_under_chars = "😀" * (MAX_REJECTION_FEEDBACK_CHARS // 4 + 1)
    assert len(over_bytes_under_chars) < MAX_REJECTION_FEEDBACK_CHARS
    assert len(over_bytes_under_chars.encode("utf-8")) > MAX_REJECTION_FEEDBACK_CHARS
    with pytest.raises(ContextForkError, match="UTF-8 bytes"):
        validate_resume(_valid_resume(rejection_feedback=over_bytes_under_chars))

    # Producer batch_rejection_feedback with multi-byte messages always passes validate_resume.
    produced = batch_rejection_feedback(
        3, 0, [("policy_denied", "😀" * 500), ("budget_exceeded", "é" * 500)]
    )
    assert produced is not None
    assert len(produced.encode("utf-8")) <= MAX_REJECTION_FEEDBACK_CHARS
    assert validate_resume(_valid_resume(rejection_feedback=produced)) is not None

    # Lone surrogate fails cleanly as ContextForkError rather than UnicodeEncodeError.
    with pytest.raises(ContextForkError, match="valid UTF-8"):
        validate_resume(_valid_resume(rejection_feedback="\ud800"))


@pytest.mark.parametrize("limit", [-5, 0, 1, 2, 3, 4, 15, 16, 17, 32, 128])
def test_bounded_text_and_bounded_user_text_strict_utf8_byte_bounds_and_idempotency(
    limit: int,
) -> None:
    samples = [
        "hello world " * 20,
        "😀" * 40,
        "  prefix 😀é漢 sentence one. sentence two.\nline two " * 10,
    ]
    cap = max(0, limit)
    for sample in samples:
        bt = bounded_text(sample, limit)
        assert len(bt.encode("utf-8")) <= cap
        assert bounded_text(bt, limit) == bt

        but = bounded_user_text(sample, limit)
        assert len(but.encode("utf-8")) <= cap
        assert bounded_user_text(but, limit) == but

    assert bounded_text("a" * 100, 32).endswith("\n... [truncated]")
    assert bounded_user_text("a" * 100, 32).endswith("…")


def test_cap_diff_enforces_exact_byte_cap_and_is_idempotent() -> None:
    huge = "😀" * (MAX_DIFF_BYTES // 4 + 100)
    capped, truncated = cap_diff(huge)
    assert truncated is True
    assert capped.endswith("\n... [diff truncated]")
    assert len(capped.encode("utf-8")) <= MAX_DIFF_BYTES
    # Re-capping an already-capped diff must be a no-op (prevents double suffix in worker_wire).
    recapped, truncated_again = cap_diff(capped)
    assert truncated_again is False
    assert recapped == capped


def test_user_summary_and_validate_parent_envelope_utf8_byte_alignment() -> None:
    huge_emoji = "😀" * (MAX_SUMMARY_CHARS + 50)
    summary = user_summary(huge_emoji)
    assert MAX_ENVELOPE_FIELD_CHARS < len(summary.encode("utf-8")) <= MAX_SUMMARY_CHARS
    assert validate_parent_envelope(_valid_envelope(summary=summary)) is not None

    over_bytes = "😀" * (MAX_ENVELOPE_FIELD_CHARS // 4 + 1)
    assert len(over_bytes) < MAX_ENVELOPE_FIELD_CHARS
    assert len(over_bytes.encode("utf-8")) > MAX_ENVELOPE_FIELD_CHARS

    for field in ("parent_task_id", "unified_diff", "status"):
        with pytest.raises(ParentEnvelopeError, match="exceeds the field cap"):
            validate_parent_envelope(_valid_envelope(**{field: over_bytes}))

    over_summary_bytes = "😀" * (MAX_SUMMARY_CHARS // 4 + 1)
    assert len(over_summary_bytes) < MAX_SUMMARY_CHARS
    assert len(over_summary_bytes.encode("utf-8")) > MAX_SUMMARY_CHARS
    with pytest.raises(ParentEnvelopeError, match="exceeds the field cap"):
        validate_parent_envelope(_valid_envelope(summary=over_summary_bytes))

    for list_field in ("files_changed", "commits"):
        with pytest.raises(ParentEnvelopeError, match="exceeds the field cap"):
            validate_parent_envelope(_valid_envelope(**{list_field: [over_bytes]}))

    for field in ("parent_task_id", "summary"):
        with pytest.raises(ParentEnvelopeError, match="valid UTF-8"):
            validate_parent_envelope(_valid_envelope(**{field: "\ud800"}))
