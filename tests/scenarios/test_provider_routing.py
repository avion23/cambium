"""Provider selection contracts for one-shot pins and delegated tasks."""

from __future__ import annotations

import pytest

from cambium.oneshot import OneShotConfig, build_plan
from cambium.supervisor import _Runtime, _child_spec


def test_pinned_run_child_keeps_provider_even_when_placement_spreads(tmp_path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    session_dir = tmp_path / "session"
    plan = build_plan(
        OneShotConfig(
            prompt="inspect the repository",
            repo=repo,
            provider="codex",
            model="codex-model",
            assigned_provider="codex",
            authorized_providers=("codex", "zai"),
            model_candidates=("codex-model", "zai-model"),
            fanout_config={"tier": "strong", "model": "codex-model"},
        ),
        repo=repo,
        session_dir=session_dir,
    )
    parent = plan["tasks"][0]
    child = _child_spec(
        session_dir,
        parent,
        {
            "child_task_id": "investigate-driver-apis",
            "kind": "investigation",
            "spec": {
                "task": "inspect driver APIs",
                "context_mode": "fresh",
                "placement": "spread",
            },
        },
        {},
    )

    runtime = object.__new__(_Runtime)
    runtime._apply_spread(child, "codex")

    assert parent["_provider_pinned"] is True
    assert child["_provider_pinned"] is True
    assert child["assigned_provider"] == "codex"
    assert child["fanout_config"]["model"] == "codex-model"
    assert child["fanout_config"]["tier"] == "strong"
    assert set(child["authorized_providers"]) == {"codex", "zai"}


def test_pinned_run_rejects_child_model_override(tmp_path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    session_dir = tmp_path / "session"
    parent = build_plan(
        OneShotConfig(
            prompt="inspect the repository",
            repo=repo,
            provider="codex",
            model="codex-model",
            assigned_provider="codex",
            authorized_providers=("codex", "zai"),
            fanout_config={"tier": "strong", "model": "codex-model"},
        ),
        repo=repo,
        session_dir=session_dir,
    )["tasks"][0]

    with pytest.raises(ValueError, match="fanout_config.model conflicts with the run pin"):
        _child_spec(
            session_dir,
            parent,
            {
                "child_task_id": "different-model-child",
                "kind": "investigation",
                "spec": {
                    "task": "inspect with another model",
                    "fanout_config": {"tier": "fast", "model": "zai-model"},
                },
            },
            {},
        )
