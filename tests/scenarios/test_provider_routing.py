"""Provider selection contracts for one-shot pins and delegated tasks."""

from __future__ import annotations

import math
import time

import pytest

from cambium.oneshot import OneShotConfig, build_plan
from cambium.routing import DebtStore, ProviderDebt
from cambium.selection import quality_score
from cambium.supervisor import _child_spec, _Runtime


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


def test_provider_debt_record_rejects_non_finite_and_negative_usage_and_cost() -> None:
    debt = ProviderDebt()
    debt.record(
        {
            "usage": {
                "total_tokens": float("nan"),
                "input_tokens": float("inf"),
                "output_tokens": -5,
            },
            "estimated_cost_usd": float("nan"),
        },
        now=100.0,
    )
    debt.record(
        {
            "usage": {"input_tokens": -10, "output_tokens": 5},
            "estimated_cost_usd": -1.25,
        },
        now=101.0,
    )
    debt.record(
        {
            "usage": {"input_tokens": 12, "output_tokens": 8},
            "estimated_cost_usd": float("inf"),
        },
        now=102.0,
    )
    assert debt.tokens == 20
    assert debt.cost == 0.0
    assert math.isfinite(debt.cost)


def test_stale_session_cannot_resurrect_cleared_quarantine(tmp_path) -> None:
    ledger_path = tmp_path / "routing_state.json"

    seed = DebtStore(ledger_path)
    seed.record(
        {
            "provider": "p1",
            "failure_reason": "auth_error: expired token",
            "usage": {"total_tokens": 10},
        }
    )
    seed._debts["p1"].disable_at = 100.0
    seed._debts["p1"].last_seen = 100.0
    seed.save()

    session_a = DebtStore(ledger_path)
    session_a.load()
    session_b = DebtStore(ledger_path)
    session_b.load()

    # Session B succeeds at t=120 and clears the quarantine on disk.
    session_b.record({"provider": "p1", "usage": {"total_tokens": 5}})
    session_b._debts["p1"].last_seen = 120.0
    session_b.save()

    # Session A only experiences a transient failure (still carrying old baseline quarantine)
    # and saves; it must NOT resurrect the cleared quarantine on disk.
    session_a.record(
        {"provider": "p1", "failure_reason": "error: HTTP 503", "usage": {"total_tokens": 1}}
    )
    session_a._debts["p1"].last_seen = 125.0
    session_a.save()

    reloaded = DebtStore(ledger_path)
    reloaded.load()
    assert reloaded.as_mapping()["p1"].disable_reason is None
    assert reloaded.as_mapping()["p1"].disable_at is None


def test_stale_local_quarantine_or_success_does_not_clobber_newer_disk_state(tmp_path) -> None:
    # Newer quarantine on disk cannot be overwritten by an older local quarantine.
    base = ProviderDebt(
        requests=2,
        failed_requests=2,
        disable_reason="auth_error: newer",
        disable_at=200.0,
        last_seen=200.0,
    )
    baseline = ProviderDebt(
        requests=1,
        failed_requests=1,
        disable_reason="auth_error: old",
        disable_at=100.0,
        last_seen=100.0,
    )
    local = ProviderDebt(
        requests=2,
        failed_requests=2,
        disable_reason="auth_error: local-older",
        disable_at=150.0,
        last_seen=150.0,
    )
    merged = DebtStore._merge_provider_debt(base, local, baseline)
    assert merged.disable_reason == "auth_error: newer"
    assert merged.disable_at == 200.0

    # A session that loaded prior successes but had zero new successes cannot clear a
    # quarantine set concurrently by another session.
    base_q = ProviderDebt(
        requests=6,
        failed_requests=1,
        disable_reason="auth_error: revoked",
        disable_at=200.0,
        last_seen=200.0,
    )
    baseline_ok = ProviderDebt(requests=5, failed_requests=0, last_seen=100.0)
    local_idle_fail = ProviderDebt(requests=6, failed_requests=1, last_seen=210.0)
    merged_q = DebtStore._merge_provider_debt(base_q, local_idle_fail, baseline_ok)
    assert merged_q.disable_reason == "auth_error: revoked"
    assert merged_q.disable_at == 200.0


def test_selection_quality_score_handles_clamped_cost_and_zero_successes() -> None:
    now = 1_000.0
    score_ok = quality_score(
        {"requests": 2, "failed_requests": 0, "cost": -5.0, "last_seen": now},
        now=now,
    )
    assert score_ok is not None
    assert score_ok[2] == 0.0

    score_all_fail = quality_score(
        {"requests": 2, "failed_requests": 2, "cost": 1.0, "last_seen": now},
        now=now,
    )
    assert score_all_fail is not None
    assert score_all_fail[2] == math.inf


def test_routing_public_surface_has_no_private_aliases() -> None:
    """The module exports its admission helpers directly, without private aliases."""
    import cambium.routing as routing

    assert "retry_at" in routing.__all__
    assert "provider_exclusion_reason" in routing.__all__
    assert routing.retry_at is routing.__dict__["retry_at"]
    # Removed dead aliases must not resurface; nothing else may shadow the public names.
    assert not hasattr(routing, "_retry_at")
    assert not hasattr(routing, "_provider_exclusion_reason")
    for name in routing.__all__:
        assert not name.startswith("_"), name
        assert callable(getattr(routing, name)) or not name.islower(), name


def test_provider_exclusion_reason_admission_invariant() -> None:
    """The shared admission exclusion used by every selector stays behavioural."""
    from types import SimpleNamespace

    import cambium.routing as routing
    from cambium.routing import provider_exclusion_reason

    provider = SimpleNamespace(name="p1", enabled=True)
    assert provider_exclusion_reason(provider, None) is None
    disabled = SimpleNamespace(name="p1", enabled=False)
    assert provider_exclusion_reason(disabled, None) == "provider config has enabled=false"
    active_debt = ProviderDebt(disable_reason="auth_error:bad_key", disable_at=1_000.0)
    assert provider_exclusion_reason(provider, {"p1": active_debt}) is None
    # Mapping-shaped debt records are honoured the same as ProviderDebt instances.
    assert (
        provider_exclusion_reason(
            provider, {"p1": {"disable_reason": "config_error:x", "disable_at": time.time()}}
        )
        == "active config_error quarantine"
    )
    recent = time.time()
    active = ProviderDebt(disable_reason="auth_error:bad_key", disable_at=recent)
    assert provider_exclusion_reason(provider, {"p1": active}) == "active auth_error quarantine"
    # Expiry: QUARANTINE_RETRY_S after disable_at the provider is admitted again.
    expired = ProviderDebt(
        disable_reason="auth_error:bad_key", disable_at=recent - routing.QUARANTINE_RETRY_S - 1
    )
    assert provider_exclusion_reason(provider, {"p1": expired}) is None
