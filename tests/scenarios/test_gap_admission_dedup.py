"""Wave-3 admission identity and deduplication scenarios."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

from _helpers_g11 import init_repo  # type: ignore[reportMissingImports]

from cambium.routing import DebtStore
from cambium.supervisor import (
    _release_lane,
    _Runtime,
    read_events,
    run_plan,
)


def _provider_config(path: Path, providers: list[dict[str, Any]]) -> Path:
    path.write_text(json.dumps({"providers": providers}), encoding="utf-8")
    return path


def _provider(name: str) -> dict[str, Any]:
    return {
        "name": name,
        "tier": "fast",
        "base_url": "http://127.0.0.1:1",
        "api_key_env": f"CAMBIUM_PROVIDER_{name.upper().replace('-', '_')}_API_KEY",
        "api_key": f"sk-admission-{name}",
        "model": "m1",
    }


def test_credential_feasible_admission_books_only_ready_provider(
    tmp_path: Path,
) -> None:
    missing = "missing-provider"
    ready = "ready-provider"
    config = _provider_config(
        tmp_path / "providers.json",
        [_provider(missing) | {"api_key": ""}, _provider(ready)],
    )
    spec = {
        "task_id": "candidate",
        "fanout_config": {},
        "model_candidates": ["m1"],
        "provider_config_path": str(config),
        "authorized_providers": [missing, ready],
        "authorized_providers_explicit": True,
    }
    runtime = _Runtime(
        tmp_path / "session",
        None,
        debt_store=DebtStore(tmp_path / "routing.json"),
    )

    runtime._resolve_assignment(spec)

    assert spec["assigned_provider"] == ready
    assert spec["authorized_providers"] == [ready]
    assert spec["_lane_reserved"] is True
    assert runtime._lanes[ready].in_flight == 1
    _release_lane(runtime._lanes, spec)
    assert runtime._lanes[ready].in_flight == 0


def test_empty_credential_feasible_set_fails_before_worker_spawn(
    tmp_path: Path,
) -> None:
    provider_name = "missing-provider"
    repo, base = init_repo(tmp_path, "admission-test", "admission@test")
    config = _provider_config(
        tmp_path / "providers.json", [_provider(provider_name) | {"api_key": ""}]
    )
    session_dir = tmp_path / "session"
    task = {
        "task_id": "no-credentials",
        "task": "must not spawn",
        "repo": str(repo),
        "worktree_path": str(session_dir / "wt"),
        "branch": "no-credentials",
        "base_commit": base,
        "fanout_config": {},
        "model_candidates": ["m1"],
        "provider_config_path": str(config),
        "authorized_providers": [provider_name],
        "authorized_providers_explicit": True,
        "max_restarts": 0,
    }

    result = asyncio.run(
        run_plan(
            session_dir,
            {"tasks": [task]},
        )
    )
    events = read_events(session_dir)

    assert result.results[0].reason == "no credential-feasible providers"
    assert not [event for event in events if event["kind"] == "spawned"]
    assert not [event for event in events if event["kind"] == "task_assigned"]
    infeasible = [event for event in events if event["kind"] == "provider_infeasible"]
    assert len(infeasible) == 1
    assert infeasible[0]["payload"] == {
        "provider": provider_name,
        "reason": "credential unavailable",
    }
