"""Scenario tests for CAST checkpoint primitives (W1)."""

from __future__ import annotations

import json
from dataclasses import asdict
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from cambium import checkpoints as cp
from cambium.diffundo_types import ProviderConfig, ProviderTier
from cambium.ipc import MAX_LINE_BYTES
from cambium.provider_config import AuthMode, Protocol, load_providers
from cambium.supervisor_plan import fork_cache_compatible_supervisor

_VALID_EPOCH_REF = f"task-1/epoch-002-{'a' * 16}-{'b' * 16}.json"
_PARENT_EPOCH_REF = f"parent-task/epoch-001-{'c' * 16}-{'d' * 16}.json"


def _agent_config(checkpoint_root: Path | None, *, task_id: str = "task-1") -> SimpleNamespace:
    return SimpleNamespace(
        task_id=task_id,
        task="test task",
        generation=1,
        checkpoint_root=checkpoint_root,
        max_wall_s=60.0,
        provider_env_keys=(),
        authorized_providers=("prov-a",),
        authorized_providers_explicit=True,
    )


def _legacy_boundary(**overrides: Any) -> dict[str, Any]:
    boundary: dict[str, Any] = {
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
    }
    boundary.update(overrides)
    return boundary


def _write_providers(path: Path, entries: list[dict[str, Any]]) -> Path:
    path.write_text(json.dumps({"providers": entries}), encoding="utf-8")
    return path


def _write_turn_json(
    checkpoint_root: Path,
    *,
    task_id: str = "task-1",
    turn: int = 1,
    extra: dict[str, Any] | None = None,
) -> str:
    ref = f"{task_id}/turn-{turn:03d}.json"
    path = checkpoint_root / ref
    path.parent.mkdir(parents=True, exist_ok=True)
    payload: dict[str, Any] = {
        "schema": cp.CHECKPOINT_SCHEMA,
        "task_id": task_id,
        "task": "test task",
        "generation": 1,
        "turn": turn,
        "transcript": [
            {"role": "system", "content": "sys"},
            {"role": "user", "content": "work"},
        ],
        "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
        "commits_so_far": [],
        "workspace_hash": "a" * 64,
        "no_progress_actions": 0,
    }
    if extra:
        payload.update(extra)
    path.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")
    return ref


def test_provider_boundary_includes_supports_native_tools_and_normalizes_endpoint(
    tmp_path: Path,
) -> None:
    cfg = _agent_config(tmp_path / "cp")
    providers_path = tmp_path / "providers.json"

    native_provider = ProviderConfig(
        name="prov-a",
        tier=ProviderTier.STRONG,
        protocol=Protocol.CHAT_COMPLETIONS,
        auth=AuthMode.NONE,
        base_url="http://127.0.0.1:9001/v1/",
        api_key_env="",
        model="model-a",
        supports_native_tools=True,
    )
    boundary = cp.provider_boundary(cfg, native_provider, provider_config_path=providers_path)
    assert boundary["endpoint"] == "http://127.0.0.1:9001/v1"
    assert boundary["supports_native_tools"] is True

    multi_slash = SimpleNamespace(
        name="prov-a",
        tier=ProviderTier.STRONG,
        protocol=Protocol.CHAT_COMPLETIONS,
        auth=AuthMode.NONE,
        base_url="http://127.0.0.1:9001/v1///",
        model="model-a",
        api_key_env="",
        reasoning_effort=None,
    )
    normalized = cp.provider_boundary(cfg, multi_slash, provider_config_path=providers_path)
    assert normalized["endpoint"] == "http://127.0.0.1:9001/v1"
    assert normalized["supports_native_tools"] is False

    codex_provider = SimpleNamespace(
        name="codex",
        tier=ProviderTier.BALANCED,
        protocol=Protocol.CODEX_RESPONSES,
        auth=AuthMode.CODEX_CHATGPT,
        base_url="",
        model="gpt-5-codex",
        api_key_env="",
        reasoning_effort="medium",
        supports_native_tools=False,
    )
    codex_boundary = cp.provider_boundary(cfg, codex_provider, provider_config_path=providers_path)
    assert codex_boundary["endpoint"] == "codex-profile"
    assert codex_boundary["supports_native_tools"] is False

    slash_only = SimpleNamespace(
        name="prov-a",
        tier=ProviderTier.STRONG,
        protocol=Protocol.CHAT_COMPLETIONS,
        auth=AuthMode.NONE,
        base_url="/",
        model="model-a",
        api_key_env="",
        reasoning_effort=None,
    )
    with pytest.raises(cp.ContextForkError, match="endpoint"):
        cp.provider_boundary(cfg, slash_only, provider_config_path=providers_path)

    default = cp.default_provider_boundary(cfg, "prov-a", "model-a", "chat_completions", None)
    assert default["supports_native_tools"] is False


def test_validate_provider_boundary_legacy_and_strict_supports_native_tools(
    tmp_path: Path,
) -> None:
    legacy = _legacy_boundary()
    validated = cp.validate_provider_boundary(legacy)
    assert validated["supports_native_tools"] is False

    explicit_true = cp.validate_provider_boundary({**legacy, "supports_native_tools": True})
    assert explicit_true["supports_native_tools"] is True

    for bad_value in (None, 0, 1, "true", []):
        with pytest.raises(cp.ContextForkError, match="supports_native_tools"):
            cp.validate_provider_boundary({**legacy, "supports_native_tools": bad_value})

    with pytest.raises(cp.ContextForkError, match="invalid key set"):
        cp.validate_provider_boundary({**legacy, "unexpected": True})

    # Legacy 12-key epoch checkpoint on disk still validates its address and loads cleanly.
    cp_root = tmp_path / "cp"
    cfg = _agent_config(cp_root)
    saved = cp.write_epoch_checkpoint(
        cfg,
        turn=1,
        epoch=1,
        provider_messages=[
            {"role": "system", "content": "stable system"},
            {"role": "user", "content": "work"},
        ],
        continuation_suffix=[],
        provider="prov-a",
        model="model-a",
        tools_sha256=cp.provider_task_tools_hash(),
        provider_compat={"prov-a": ("chat_completions", None)},
        provider_boundary=legacy,
    )
    assert saved is not None
    legacy_payload = asdict(saved)
    legacy_payload["cache_key"]["provider_boundary"].pop("supports_native_tools")
    legacy_addr = cp.checkpoint_address(legacy_payload)
    legacy_ref = f"task-1/epoch-001-{'a' * 16}-{legacy_addr}.json"
    legacy_payload["checkpoint_ref"] = legacy_ref
    loaded = cp.validate_epoch_checkpoint_data(legacy_payload, legacy_ref)
    assert loaded.cache_key.provider_boundary["supports_native_tools"] is False


def test_fork_cache_compatible_supervisor_enforces_supports_native_tools_and_endpoint(
    tmp_path: Path,
) -> None:
    cp_root = tmp_path / "cp"
    cfg = _agent_config(cp_root)
    providers_path = _write_providers(
        tmp_path / "providers.json",
        [
            {
                "name": "prov-a",
                "tier": "strong",
                "protocol": "chat_completions",
                "auth": "none",
                "base_url": "http://127.0.0.1:9001/v1/",
                "model": "model-a",
                "supports_native_tools": True,
            }
        ],
    )
    configured = load_providers(providers_path)[0]
    boundary = cp.provider_boundary(cfg, configured, provider_config_path=providers_path)
    saved = cp.write_epoch_checkpoint(
        cfg,
        turn=2,
        epoch=1,
        provider_messages=[
            {"role": "system", "content": "stable system"},
            {"role": "user", "content": "work"},
        ],
        continuation_suffix=[],
        provider="prov-a",
        model="model-a",
        tools_sha256=cp.provider_task_tools_hash(),
        provider_compat={"prov-a": ("chat_completions", None)},
        provider_boundary=boundary,
    )
    assert saved is not None
    epoch = asdict(saved)
    child_spec = {
        "authorized_providers": ["prov-a"],
        "authorized_providers_explicit": True,
        "assigned_provider": "prov-a",
        "shell_permission": True,
        "fanout_config": {"tier": "strong", "model": "model-a"},
    }
    env = {"CAMBIUM_PROVIDERS": str(providers_path)}

    # Rewrite providers.json without trailing slash; normalized endpoint must still match.
    _write_providers(
        providers_path,
        [
            {
                "name": "prov-a",
                "tier": "strong",
                "protocol": "chat_completions",
                "auth": "none",
                "base_url": "http://127.0.0.1:9001/v1",
                "model": "model-a",
                "supports_native_tools": True,
            }
        ],
    )
    assert fork_cache_compatible_supervisor(
        child_spec, epoch, frozenset({"prov-a"}), provider_environment=env
    ) == (True, None)

    # Toggling supports_native_tools off breaks compatibility.
    _write_providers(
        providers_path,
        [
            {
                "name": "prov-a",
                "tier": "strong",
                "protocol": "chat_completions",
                "auth": "none",
                "base_url": "http://127.0.0.1:9001/v1",
                "model": "model-a",
                "supports_native_tools": False,
            }
        ],
    )
    assert fork_cache_compatible_supervisor(
        child_spec, epoch, frozenset({"prov-a"}), provider_environment=env
    ) == (False, "provider boundary mismatch for supports_native_tools")

    # Legacy 12-key boundary (absent supports_native_tools) matches False, rejects True.
    legacy_epoch = {
        **epoch,
        "cache_key": {
            **epoch["cache_key"],
            "provider_boundary": _legacy_boundary(provider_config_path=str(providers_path)),
        },
    }
    assert fork_cache_compatible_supervisor(
        child_spec, legacy_epoch, frozenset({"prov-a"}), provider_environment=env
    ) == (True, None)

    _write_providers(
        providers_path,
        [
            {
                "name": "prov-a",
                "tier": "strong",
                "protocol": "chat_completions",
                "auth": "none",
                "base_url": "http://127.0.0.1:9001/v1",
                "model": "model-a",
                "supports_native_tools": True,
            }
        ],
    )
    assert fork_cache_compatible_supervisor(
        child_spec, legacy_epoch, frozenset({"prov-a"}), provider_environment=env
    ) == (False, "provider boundary mismatch for supports_native_tools")


def test_fork_cache_compatible_ttl_and_native_tools() -> None:
    def _epoch(
        *, created_at: Any = 1000.0, boundary: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        record: dict[str, Any] = {
            "cache_key": {
                "provider": "prov-a",
                "model": "model-a",
                "cache_identity": "cid",
                "protocol": "chat_completions",
                "reasoning_effort": None,
                "tools_sha256": cp.provider_task_tools_hash(),
                "redacted": False,
                "provider_boundary": (
                    boundary
                    if boundary is not None
                    else {
                        "provider": "prov-a",
                        "model": "model-a",
                        "supports_native_tools": True,
                    }
                ),
            }
        }
        if created_at is not None:
            record["created_at"] = created_at
        return record

    child = {"fanout_config": {"model": "model-a", "protocol": "chat_completions"}}
    auth = frozenset({"prov-a"})

    # Default max_age_s=None keeps existing callers unchanged even for ancient checkpoints.
    assert cp.fork_cache_compatible(child, _epoch(created_at=1.0), auth) == (True, None)

    # Within TTL and at exact boundary -> compatible.
    assert cp.fork_cache_compatible(
        child, _epoch(created_at=1000.0), auth, max_age_s=300.0, now=1200.0
    ) == (True, None)
    assert cp.fork_cache_compatible(
        child, _epoch(created_at=1000.0), auth, max_age_s=300.0, now=1300.0
    ) == (True, None)

    # Past TTL -> rejected with exact reason.
    assert cp.fork_cache_compatible(
        child, _epoch(created_at=1000.0), auth, max_age_s=300.0, now=1300.1
    ) == (False, "checkpoint cache TTL expired")
    # Default now=None uses wall clock.
    assert cp.fork_cache_compatible(child, _epoch(created_at=1.0), auth, max_age_s=60.0) == (
        False,
        "checkpoint cache TTL expired",
    )

    # Non-finite or negative max_age_s / non-finite created_at fail closed.
    for bad_ttl in (-1.0, float("nan"), float("inf"), True):
        assert cp.fork_cache_compatible(
            child, _epoch(created_at=1000.0), auth, max_age_s=bad_ttl, now=1000.0
        ) == (False, "checkpoint cache TTL expired")
    for bad_created in ("not-a-number", float("nan"), True):
        assert cp.fork_cache_compatible(
            child, _epoch(created_at=bad_created), auth, max_age_s=300.0, now=1000.0
        ) == (False, "checkpoint cache TTL expired")

    # Wire-only epoch without created_at remains compatible.
    assert cp.fork_cache_compatible(
        child, _epoch(created_at=None), auth, max_age_s=300.0, now=1000.0
    ) == (True, None)

    # Native tool compatibility checks.
    child_native_true = {"fanout_config": {"model": "model-a", "supports_native_tools": True}}
    child_native_false = {"fanout_config": {"model": "model-a", "supports_native_tools": False}}
    assert cp.fork_cache_compatible(child_native_true, _epoch(), auth) == (True, None)
    assert cp.fork_cache_compatible(child_native_false, _epoch(), auth) == (
        False,
        "child native tool mode differs from the epoch",
    )
    legacy_boundary_epoch = _epoch(boundary={"provider": "prov-a", "model": "model-a"})
    assert cp.fork_cache_compatible(child, legacy_boundary_epoch, auth) == (True, None)
    assert cp.fork_cache_compatible(child_native_false, legacy_boundary_epoch, auth) == (True, None)
    assert cp.fork_cache_compatible(child_native_true, legacy_boundary_epoch, auth) == (
        False,
        "child native tool mode differs from the epoch",
    )
    corrupt_boundary_epoch = _epoch(
        boundary={"provider": "prov-a", "model": "model-a", "supports_native_tools": "yes"}
    )
    assert cp.fork_cache_compatible(child, corrupt_boundary_epoch, auth) == (
        False,
        "provider boundary differs from the epoch",
    )


def test_load_turn_checkpoint_schema2_optional_metadata(tmp_path: Path) -> None:
    cp_root = tmp_path / "cp"
    cfg = _agent_config(cp_root)

    # Legacy schema-2 turn checkpoint omits the 4 optional keys and gets safe defaults.
    legacy_ref = _write_turn_json(cp_root, turn=1)
    legacy_state = cp.load_turn_checkpoint(cfg, legacy_ref)
    assert legacy_state["context_epoch"] == 0
    assert legacy_state["verified_after_change"] is False
    assert legacy_state["verification_failed"] is False
    assert legacy_state["epoch_checkpoint_ref"] is None

    # Full metadata including own epoch ref and explicit None.
    full_ref = _write_turn_json(
        cp_root,
        turn=2,
        extra={
            "context_epoch": 2,
            "verified_after_change": True,
            "verification_failed": False,
            "epoch_checkpoint_ref": _VALID_EPOCH_REF,
        },
    )
    full_state = cp.load_turn_checkpoint(cfg, full_ref)
    assert full_state["context_epoch"] == 2
    assert full_state["verified_after_change"] is True
    assert full_state["verification_failed"] is False
    assert full_state["epoch_checkpoint_ref"] == _VALID_EPOCH_REF

    parent_ref_turn = _write_turn_json(
        cp_root,
        turn=3,
        extra={
            "context_epoch": 0,
            "verified_after_change": False,
            "verification_failed": True,
            "epoch_checkpoint_ref": _PARENT_EPOCH_REF,
        },
    )
    parent_state = cp.load_turn_checkpoint(cfg, parent_ref_turn)
    assert parent_state["verification_failed"] is True
    assert parent_state["epoch_checkpoint_ref"] == _PARENT_EPOCH_REF

    null_ref_turn = _write_turn_json(
        cp_root,
        turn=4,
        extra={"epoch_checkpoint_ref": None},
    )
    assert cp.load_turn_checkpoint(cfg, null_ref_turn)["epoch_checkpoint_ref"] is None


@pytest.mark.parametrize(
    ("field", "bad_value"),
    [
        ("context_epoch", True),
        ("context_epoch", False),
        ("context_epoch", -1),
        ("context_epoch", "2"),
        ("context_epoch", 1.5),
        ("context_epoch", None),
        ("verified_after_change", 1),
        ("verified_after_change", 0),
        ("verified_after_change", "true"),
        ("verified_after_change", None),
        ("verification_failed", 1),
        ("verification_failed", 0),
        ("verification_failed", "false"),
        ("verification_failed", None),
        ("epoch_checkpoint_ref", ""),
        ("epoch_checkpoint_ref", 123),
        ("epoch_checkpoint_ref", True),
        ("epoch_checkpoint_ref", f"../evil/epoch-001-{'a' * 16}-{'b' * 16}.json"),
        ("epoch_checkpoint_ref", "task-1/turn-001.json"),
        ("epoch_checkpoint_ref", "not-a-ref"),
        ("unknown_key", 1),
    ],
)
def test_load_turn_checkpoint_rejects_invalid_metadata(
    tmp_path: Path, field: str, bad_value: Any
) -> None:
    cp_root = tmp_path / "cp"
    cfg = _agent_config(cp_root)
    ref = _write_turn_json(cp_root, turn=1, extra={field: bad_value})
    with pytest.raises(cp.ContextForkError):
        cp.load_turn_checkpoint(cfg, ref)


def test_write_epoch_checkpoint_compact_json_and_4mib_write_guard(tmp_path: Path) -> None:
    cp_root = tmp_path / "cp"
    cfg = _agent_config(cp_root)
    saved = cp.write_epoch_checkpoint(
        cfg,
        turn=1,
        epoch=1,
        provider_messages=[
            {"role": "system", "content": "stable system prompt"},
            {"role": "user", "content": "solve task"},
            {"role": "assistant", "content": "inspecting files"},
        ],
        continuation_suffix=[{"role": "user", "content": "tool read_file ok=True\nhello"}],
        provider="prov-a",
        model="model-a",
        tools_sha256=cp.provider_task_tools_hash(),
        provider_compat={"prov-a": ("chat_completions", None)},
    )
    assert saved is not None
    disk_path = cp_root / saved.checkpoint_ref
    raw_text = disk_path.read_text(encoding="utf-8")
    parsed = json.loads(raw_text)

    # Compact serialization: no pretty-print newlines, strictly smaller than indent=2.
    assert "\n" not in raw_text
    assert raw_text == json.dumps(parsed, sort_keys=True, separators=(",", ":"))
    pretty_bytes = len(json.dumps(parsed, sort_keys=True, indent=2).encode("utf-8"))
    assert len(raw_text.encode("utf-8")) < pretty_bytes

    # Canonical address hashing is unchanged and round-trips through load_epoch_checkpoint.
    reloaded = cp.load_epoch_checkpoint(cfg, saved.checkpoint_ref, expect_task_id=True)
    assert reloaded == saved
    assert len(raw_text.encode("utf-8")) <= MAX_LINE_BYTES * 4

    # Oversized (>4 MiB) epoch checkpoint fails closed BEFORE publishing any file.
    oversized_root = tmp_path / "oversized-cp"
    oversized_cfg = _agent_config(oversized_root)
    chunk = "x" * (60 * 1024)
    oversized_messages: list[dict[str, Any]] = [
        {"role": "system", "content": "stable system prompt"},
        *({"role": "user", "content": chunk} for _ in range(72)),
    ]
    with pytest.raises(cp.ContextForkError, match="checkpoint exceeds the size cap"):
        cp.write_epoch_checkpoint(
            oversized_cfg,
            turn=1,
            epoch=1,
            provider_messages=oversized_messages,
            continuation_suffix=[],
            provider="prov-a",
            model="model-a",
            tools_sha256=cp.provider_task_tools_hash(),
            provider_compat={"prov-a": ("chat_completions", None)},
        )
    assert not list(oversized_root.rglob("*.json")) if oversized_root.exists() else True
