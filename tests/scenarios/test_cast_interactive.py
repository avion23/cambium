"""Regression and invariant tests for CAST interactive compaction, seed metadata, and forks."""

from __future__ import annotations

import json
from dataclasses import asdict
from pathlib import Path
from typing import Any

import pytest

from cambium import oneshot
from cambium.checkpoints import (
    load_epoch_checkpoint,
    sha256_hex,
    write_epoch_checkpoint,
)
from cambium.diffundo import ProviderConfig, ProviderTier
from cambium.interactive import InteractiveSession
from cambium.interactive_state import (
    INTERACTIVE_SCHEMA,
    INTERACTIVE_TASK_ID,
    ContextSeed,
    InteractiveSessionError,
    atomic_json,
    checkpoint_path,
    context_seed_from_event,
    parse_manifest_seed,
)
from cambium.provider_config import Protocol
from cambium.store import EventStore
from cambium.summary_trunk import (
    SummaryEntry,
    entry_mapping,
    is_k0_entry,
    partition_summary_trunk,
    render_summary_message,
    summary_entries,
)
from cambium.worker_config import AgentConfig, validate_context_fork


def _agent_config(
    checkpoint_root: Path,
    *,
    task_id: str = INTERACTIVE_TASK_ID,
    generation: int = 1,
) -> AgentConfig:
    return AgentConfig(
        task_id=task_id,
        generation=generation,
        task="interactive cast test",
        worktree=None,
        base_commit=None,
        fanout_config=None,
        max_turns=10,
        max_tokens=10_000,
        shell_permission=False,
        network_permission=False,
        heartbeat_interval_s=0.1,
        max_wall_s=60.0,
        checkpoint_root=checkpoint_root,
    )


def _summary_entry(seq: int, through_turn: int, *, decision: str, fact: str) -> SummaryEntry:
    return SummaryEntry(
        type="summary_entry",
        sequence=seq,
        source_sha256=f"{seq:064x}",
        source_message_count=2,
        through_turn=through_turn,
        objective=f"step {seq}",
        outcome=f"completed step {seq}",
        decisions_added=(decision,),
        decisions_superseded=(),
        facts_added=(fact,),
        facts_invalidated=(),
        files_and_symbols_changed=(f"src/mod_{seq}.py",),
        verification_results=(f"V{seq}: pytest passed",),
        relevant_failed_approaches=(),
        open_items=(f"O{seq}: follow up",),
    )


def _append_events(db_path: Path, events: list[dict[str, Any]]) -> None:
    store = EventStore(db_path)
    try:
        for event in events:
            assert store.append(event) is not None
    finally:
        store.close()


def _seed_turn(
    session: InteractiveSession,
    *,
    provider: str = "alpha",
    model: str = "alpha-1",
    protocol: str = Protocol.CHAT_COMPLETIONS.value,
    reasoning_effort: str | None = None,
    inherited_redacted: bool = False,
    admitted_child_task_ids: list[str] | None = None,
    entries: list[SummaryEntry] | None = None,
    raw_tail: list[dict[str, Any]] | None = None,
) -> tuple[Any, Any]:
    turn = session.prepare_turn("seed turn")
    cfg = _agent_config(turn.session_dir / ".cambium" / "checkpoints")
    summary_messages = [
        render_summary_message(entry)
        for entry in (
            entries
            if entries is not None
            else [
                _summary_entry(1, 1, decision="D1: keep pure logic", fact="F1: stdlib only"),
                _summary_entry(2, 2, decision="D2: preserve tail", fact="F2: immutable K0"),
            ]
        )
    ]
    provider_messages = [
        {"role": "system", "content": "sys"},
        {"role": "user", "content": "manifest"},
        *summary_messages,
    ]
    suffix = raw_tail if raw_tail is not None else []
    checkpoint = write_epoch_checkpoint(
        cfg,
        turn=2,
        epoch=1,
        provider_messages=provider_messages,
        continuation_suffix=suffix,
        admitted_child_task_ids=admitted_child_task_ids,
        provider=provider,
        model=model,
        tools_sha256="0" * 64,
        provider_compat={provider: (protocol, reasoning_effort)},
        inherited_redacted=inherited_redacted,
    )
    assert checkpoint is not None
    ctx_event = {
        "kind": "context_checkpoint",
        "task_id": INTERACTIVE_TASK_ID,
        "generation": 1,
        "payload": {
            "checkpoint_ref": checkpoint.checkpoint_ref,
            "epoch": checkpoint.epoch,
            "cache_key": asdict(checkpoint.cache_key),
        },
    }
    _append_events(turn.session_dir / ".cambium" / "events.db", [ctx_event])
    session.observe_event(turn, ctx_event)
    session.complete_turn(turn, succeeded=True)
    return turn, checkpoint


# ---------------------------------------------------------------------------
# Option 3: compact() redaction preservation, admitted children, rollover manifest & tail note
# ---------------------------------------------------------------------------


def test_compact_preserves_redacted_flag_admitted_children_rollover_manifest_and_raw_tail(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    root = tmp_path / "session-root"
    source_entries = [
        _summary_entry(1, 1, decision="D1: first", fact="F1: first"),
        _summary_entry(2, 3, decision="D2: second", fact="F2: second"),
    ]
    raw_tail = [
        {"role": "assistant", "content": "working on tail"},
        {"role": "user", "content": "recent tool output"},
    ]
    child_ids = ["child-a", "child-b"]

    session = InteractiveSession(oneshot.OneShotConfig(repo=repo, session_root=root))
    with session:
        turn1, checkpoint = _seed_turn(
            session,
            inherited_redacted=True,
            admitted_child_task_ids=child_ids,
            entries=source_entries,
            raw_tail=raw_tail,
        )
        assert session.seed is not None
        assert session.seed.redacted is True
        assert session.seed.message_count == len(checkpoint.provider_messages)

        msg = session.compact()
        assert msg.startswith("compacted: K0 rollover epoch=1->2")
        assert "2 trailing raw message(s)" in msg

        assert session.seed is not None
        assert session.seed.epoch == 2
        assert session.seed.redacted is True
        assert session.last_epoch == 2
        assert session.last_checkpoint == session.seed.checkpoint_ref

        # Rolled K0 checkpoint on disk preserves redacted=True, admitted_child_task_ids, raw_tail.
        ckpt_root = turn1.session_dir / ".cambium" / "checkpoints"
        rolled = load_epoch_checkpoint(
            _agent_config(ckpt_root), session.seed.checkpoint_ref, expect_task_id=True
        )
        assert rolled.cache_key.redacted is True
        assert rolled.admitted_child_task_ids == child_ids
        assert rolled.continuation_suffix == raw_tail
        rolled_trunk, rolled_tail = partition_summary_trunk(rolled.full_messages)
        assert rolled_tail == raw_tail
        rolled_entries = summary_entries(rolled_trunk)
        assert len(rolled_entries) == 1 and is_k0_entry(rolled_entries[0])
        k0 = rolled_entries[0]

        # Rollover manifest exists under rollovers/k0-*.json with exact source entries & digest.
        rollover_dir = ckpt_root / INTERACTIVE_TASK_ID / "rollovers"
        manifests = sorted(rollover_dir.glob("k0-*.json"))
        assert len(manifests) == 1
        manifest_path = manifests[0]
        raw_bytes = manifest_path.read_bytes()
        expected_name = (
            f"k0-{k0.through_turn:06d}-{k0.source_sha256[:16]}-{sha256_hex(raw_bytes)[:16]}.json"
        )
        assert manifest_path.name == expected_name
        manifest_doc = json.loads(raw_bytes.decode("utf-8"))
        assert manifest_doc == {
            "schema": "cambium.cast-rollover.v1",
            "task_id": INTERACTIVE_TASK_ID,
            "generation": 1,
            "source_sha256": k0.source_sha256,
            "through_turn": k0.through_turn,
            "entries": [entry_mapping(entry) for entry in source_entries],
            "redacted": True,
        }

        # Next turn after compacting a redacted checkpoint MUST pre-filter context_fork.
        turn2 = session.prepare_turn("follow up after redacted compact")
        assert turn2.context_fork is None
        assert turn2.summary_trunk_ref == session.seed.checkpoint_ref
        assert checkpoint_path(turn2.session_dir, turn2.summary_trunk_ref).is_file()

    # Reconnecting from disk preserves redacted=True from the K0 checkpoint.
    reopened = InteractiveSession(oneshot.OneShotConfig(repo=repo, session_root=root))
    with reopened:
        assert reopened.seed is not None
        assert reopened.seed.epoch == 2
        assert reopened.seed.redacted is True
        turn3 = reopened.prepare_turn("follow up after reconnect")
        assert turn3.context_fork is None
        assert turn3.summary_trunk_ref == reopened.seed.checkpoint_ref


def test_compact_without_raw_tail_omits_tail_note_and_preserves_unredacted_fork(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    root = tmp_path / "session-root"
    session = InteractiveSession(oneshot.OneShotConfig(repo=repo, session_root=root))
    with session:
        turn1, _ckpt = _seed_turn(session, inherited_redacted=False, raw_tail=[])
        msg = session.compact()
        assert msg.startswith("compacted: K0 rollover epoch=1->2")
        assert "trailing raw" not in msg
        assert session.seed is not None
        assert session.seed.redacted is False

        rollovers = list(
            (turn1.session_dir / ".cambium" / "checkpoints").rglob("rollovers/k0-*.json")
        )
        assert len(rollovers) == 1
        assert json.loads(rollovers[0].read_text(encoding="utf-8"))["redacted"] is False

        turn2 = session.prepare_turn("next turn")
        assert turn2.context_fork is not None
        assert validate_context_fork(turn2.context_fork) is not None
        assert turn2.summary_trunk_ref == session.seed.checkpoint_ref


# ---------------------------------------------------------------------------
# Option 4 & B2: ContextSeed metadata, strict validation, and prepare_turn pre-filtering
# ---------------------------------------------------------------------------


def test_context_seed_metadata_validation_and_manifest_roundtrip(tmp_path: Path) -> None:
    turn_dir = tmp_path / "turn-0001"
    cfg = _agent_config(turn_dir / ".cambium" / "checkpoints")
    ckpt = write_epoch_checkpoint(
        cfg,
        turn=1,
        epoch=1,
        provider_messages=[
            {"role": "system", "content": "sys"},
            {"role": "user", "content": "hello"},
        ],
        continuation_suffix=[],
        provider="alpha",
        model="alpha-1",
        tools_sha256="0" * 64,
        provider_compat={"alpha": (Protocol.CHAT_COMPLETIONS.value, "high")},
        inherited_redacted=True,
    )
    assert ckpt is not None
    event = {
        "kind": "context_checkpoint",
        "task_id": INTERACTIVE_TASK_ID,
        "generation": 1,
        "payload": {
            "checkpoint_ref": ckpt.checkpoint_ref,
            "epoch": ckpt.epoch,
            "cache_key": asdict(ckpt.cache_key),
        },
    }
    seed = context_seed_from_event(turn_dir, event, strict=True)
    assert isinstance(seed, ContextSeed)
    assert seed.redacted is True
    assert seed.reasoning_effort == "high"
    assert seed.message_count == 2
    # Wire descriptor strictly adheres to worker_config.validate_context_fork.
    assert validate_context_fork(seed.descriptor) is not None

    # Strict validation rejects tampered redacted / reasoning_effort / message_count.
    for field, bogus in (("redacted", False), ("reasoning_effort", "low"), ("message_count", 99)):
        tampered = {
            **event,
            "payload": {
                **event["payload"],
                "cache_key": {**event["payload"]["cache_key"], field: bogus},
            },
        }
        assert context_seed_from_event(turn_dir, tampered, strict=True) is None

    # Manifest roundtrip preserves all metadata, and legacy manifests without them still parse.
    manifest_seed = {**asdict(seed), "source_session": str(seed.source_session)}
    assert parse_manifest_seed(manifest_seed) == seed

    legacy_seed = {
        k: v
        for k, v in manifest_seed.items()
        if k not in {"redacted", "reasoning_effort", "message_count"}
    }
    parsed_legacy = parse_manifest_seed(legacy_seed)
    assert parsed_legacy is not None
    assert parsed_legacy.redacted is False
    assert parsed_legacy.reasoning_effort == "high"  # recovered from provider_boundary
    assert parsed_legacy.message_count is None

    with pytest.raises(InteractiveSessionError, match="redacted"):
        parse_manifest_seed({**manifest_seed, "redacted": "yes"})
    with pytest.raises(InteractiveSessionError, match="reasoning_effort"):
        parse_manifest_seed({**manifest_seed, "reasoning_effort": "  "})
    with pytest.raises(InteractiveSessionError, match="message_count"):
        parse_manifest_seed({**manifest_seed, "message_count": -1})


def test_prepare_turn_prefilters_redacted_provider_model_and_effort_mismatches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()

    # 1. Explicit reasoning_effort mismatch on session config clears context_fork.
    root_effort = tmp_path / "sess-effort"
    session = InteractiveSession(
        oneshot.OneShotConfig(
            repo=repo,
            session_root=root_effort,
            provider="alpha",
            model="alpha-1",
            reasoning_effort="high",
        )
    )
    with session:
        _seed_turn(session, provider="alpha", model="alpha-1", reasoning_effort="high")
        # Matching effort attaches exact context_fork.
        turn_ok = session.prepare_turn("same effort")
        assert turn_ok.context_fork is not None
        assert validate_context_fork(turn_ok.context_fork) is not None
        assert turn_ok.summary_trunk_ref == session.seed.checkpoint_ref  # type: ignore[union-attr]

    # Reopen with different explicit reasoning_effort -> semantic continuation only.
    reopened_low = InteractiveSession(
        oneshot.OneShotConfig(
            repo=repo,
            session_root=root_effort,
            reasoning_effort="low",
        )
    )
    with reopened_low:
        turn_low = reopened_low.prepare_turn("lower effort")
        assert turn_low.context_fork is None
        assert reopened_low.seed is not None
        assert turn_low.summary_trunk_ref == reopened_low.seed.checkpoint_ref

    # Protocol-equivalent effort ("xhigh" -> "high" on chat_completions) stays compatible.
    reopened_xhigh = InteractiveSession(
        oneshot.OneShotConfig(
            repo=repo,
            session_root=root_effort,
            reasoning_effort="xhigh",
        )
    )
    with reopened_xhigh:
        turn_xhigh = reopened_xhigh.prepare_turn("normalized effort")
        assert turn_xhigh.context_fork is not None
        assert validate_context_fork(turn_xhigh.context_fork) is not None

    # 2. Provider config effort change (when session has reasoning_effort=None) clears context_fork.
    alpha_low = ProviderConfig(
        name="alpha",
        tier=ProviderTier.BALANCED,
        base_url="http://127.0.0.1:1/v1",
        api_key_env="CAMBIUM_TEST_ALPHA_KEY",
        model="alpha-1",
        reasoning_effort="low",
    )
    beta = ProviderConfig(
        name="beta",
        tier=ProviderTier.BALANCED,
        base_url="http://127.0.0.1:1/v1",
        api_key_env="CAMBIUM_TEST_BETA_KEY",
        model="beta-1",
    )
    monkeypatch.setattr(
        InteractiveSession, "_load_configured_providers", lambda self: [alpha_low, beta]
    )
    monkeypatch.setattr(
        InteractiveSession,
        "eligible_provider_models",
        lambda self: (("alpha", "alpha-1"), ("beta", "beta-1")),
    )
    reopened_cfg_low = InteractiveSession(
        oneshot.OneShotConfig(repo=repo, session_root=root_effort)
    )
    with reopened_cfg_low:
        turn_cfg_low = reopened_cfg_low.prepare_turn("provider config effort changed")
        assert turn_cfg_low.context_fork is None
        assert reopened_cfg_low.seed is not None
        assert turn_cfg_low.summary_trunk_ref == reopened_cfg_low.seed.checkpoint_ref

        # 3. Switching provider via /model clears context_fork and keeps summary_trunk_ref.
        reopened_cfg_low.set_model_preference("beta:beta-1")
        turn_switched = reopened_cfg_low.prepare_turn("switched provider")
        assert turn_switched.context_fork is None
        assert turn_switched.summary_trunk_ref == reopened_cfg_low.seed.checkpoint_ref
        assert turn_switched.config.provider == "beta"
        assert turn_switched.config.model == "beta-1"


# ---------------------------------------------------------------------------
# _load_durable_head: never populate _last_epoch/_last_checkpoint when _seed is None
# ---------------------------------------------------------------------------


def test_load_durable_head_does_not_leak_unreferenced_event_when_seed_is_none(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    root = tmp_path / "session-root"
    turn1_dir = root / "turn-0001"
    cfg = _agent_config(turn1_dir / ".cambium" / "checkpoints")
    ckpt = write_epoch_checkpoint(
        cfg,
        turn=1,
        epoch=3,
        provider_messages=[{"role": "system", "content": "sys"}],
        continuation_suffix=[{"role": "user", "content": "orphan"}],
        provider="alpha",
        model="alpha-1",
        tools_sha256="0" * 64,
    )
    assert ckpt is not None
    _append_events(
        turn1_dir / ".cambium" / "events.db",
        [
            {
                "kind": "context_checkpoint",
                "task_id": INTERACTIVE_TASK_ID,
                "generation": 1,
                "payload": {
                    "checkpoint_ref": ckpt.checkpoint_ref,
                    "epoch": ckpt.epoch,
                    "cache_key": asdict(ckpt.cache_key),
                },
            }
        ],
    )

    # Case 1: Manifest explicitly has seed=None (e.g. failed turn or post-/reset).
    atomic_json(
        root / ".cambium" / "interactive.json",
        {
            "schema": INTERACTIVE_SCHEMA,
            "repo": str(repo.resolve()),
            "turn": 1,
            "branch_generation": 1,
            "branch_start_turn": 0,
            "seed": None,
            "provider_preference": None,
            "model_preference": None,
            "model_preferences": {},
        },
    )
    session = InteractiveSession(oneshot.OneShotConfig(repo=repo, session_root=root))
    assert session.seed is None
    assert session.last_epoch == 0
    assert session.last_checkpoint is None
    assert "last_epoch=0 last_checkpoint=none" in session.resume_summary()

    # Case 2: Manifest references a different (uncorroborated) checkpoint file in turn-0001.
    ckpt_unlogged = write_epoch_checkpoint(
        cfg,
        turn=1,
        epoch=2,
        provider_messages=[{"role": "system", "content": "sys"}],
        continuation_suffix=[{"role": "user", "content": "unlogged"}],
        provider="alpha",
        model="alpha-1",
        tools_sha256="0" * 64,
    )
    assert ckpt_unlogged is not None
    atomic_json(
        root / ".cambium" / "interactive.json",
        {
            "schema": INTERACTIVE_SCHEMA,
            "repo": str(repo.resolve()),
            "turn": 1,
            "branch_generation": 1,
            "branch_start_turn": 0,
            "seed": {
                "source_session": str(turn1_dir.resolve()),
                "checkpoint_ref": ckpt_unlogged.checkpoint_ref,
                "descriptor": {},
                "provider": "alpha",
                "model": "alpha-1",
                "epoch": 2,
            },
            "provider_preference": None,
            "model_preference": None,
            "model_preferences": {},
        },
    )
    reopened = InteractiveSession(oneshot.OneShotConfig(repo=repo, session_root=root))
    assert reopened.seed is None
    assert reopened.last_epoch == 0
    assert reopened.last_checkpoint is None
