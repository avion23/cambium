"""Regression tests proving every Wave 3B reviewer hardening fix across CAST core."""

from __future__ import annotations

import asyncio
import json
import math
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from threading import Thread
from typing import Any

import pytest

from cambium import context_policy
from cambium.benchmark import ExperimentBudget
from cambium.branch_state import (
    Artifacts,
    Authority,
    BranchState,
    Child,
    Context,
    Control,
    Identity,
    Knowledge,
    Lifecycle,
    Mission,
    Resources,
    Usage,
)
from cambium.context_policy import (
    DEFAULT_MAX_SEGMENTS,
    BudgetExceeded,
    CastLineage,
    CastPauseReason,
    CastPhase,
    CastState,
    InitContext,
    ResumePause,
    cast_step,
    should_fold_amortized,
)
from cambium.diffundo import (
    CacheCapability,
    CallResult,
    Diffundo,
    HealthState,
    Protocol,
    ProviderConfig,
    ProviderTier,
    codex_request_body,
    estimate_cost,
    inject_anthropic_cache_control,
    supports_anthropic_cache_control,
)
from cambium.diffundo_runtime import ProviderRuntime, new_transport_cache_identity
from cambium.eval_harness import compare_runs, format_comparison, inspect_session
from cambium.lm import _CambiumLMMixin
from cambium.provider_config import AuthMode, load_providers, provider_quarantine_path
from cambium.situation import (
    SituationFrameLimits,
    extract_epoch_snapshot,
    render_delta_situation_frame,
    render_epoch_situation_frame,
)
from cambium.stats import usage_breakdown, usage_breakdown_from_events
from cambium.store import EventStore
from cambium.summary_trunk import (
    SUMMARY_CONTROL_CLOSE,
    SUMMARY_CONTROL_OPEN,
    SUMMARY_ENTRY_CLOSE,
    SUMMARY_ENTRY_OPEN,
    SUMMARY_ENTRY_PROVENANCE,
    SUMMARY_MAX_ENTRY_BYTES,
    SUMMARY_MAX_ITEMS,
    SummaryEntry,
    SummaryTrunkError,
    build_summary_request,
    compile_k0_projection,
    entry_mapping,
    k0_entry,
    parse_summary_message,
    parse_summary_response,
    partition_summary_trunk,
    render_summary_message,
)

HEAD = [
    {"role": "system", "content": "stable system prompt"},
    {"role": "user", "content": "<cambium-task>verify reviewer fixes</cambium-task>"},
]


def _entry(
    sequence: int,
    through_turn: int,
    *,
    decisions_added: tuple[str, ...] = (),
    decisions_superseded: tuple[str, ...] = (),
    facts_added: tuple[str, ...] = (),
    facts_invalidated: tuple[str, ...] = (),
    files_and_symbols_changed: tuple[str, ...] = (),
    verification_results: tuple[str, ...] = (),
    relevant_failed_approaches: tuple[str, ...] = (),
    open_items: tuple[str, ...] = (),
    open_items_resolved: tuple[str, ...] = (),
    verification_invalidated: tuple[str, ...] = (),
    verbatim_evidence: tuple[str, ...] = (),
) -> SummaryEntry:
    return SummaryEntry(
        type="summary_entry",
        sequence=sequence,
        source_sha256=f"{sequence:064x}",
        source_message_count=2,
        through_turn=through_turn,
        objective="reviewer fix test",
        outcome="progressed",
        decisions_added=decisions_added,
        decisions_superseded=decisions_superseded,
        facts_added=facts_added,
        facts_invalidated=facts_invalidated,
        files_and_symbols_changed=files_and_symbols_changed,
        verification_results=verification_results,
        relevant_failed_approaches=relevant_failed_approaches,
        open_items=open_items,
        open_items_resolved=open_items_resolved,
        verification_invalidated=verification_invalidated,
        verbatim_evidence=verbatim_evidence,
    )


def _branch_state(
    *,
    branch_id: str = "root",
    epoch: int = 0,
    watermark: int = 1,
    children: tuple[Child, ...] = (),
    anchors: tuple[str, ...] = (),
    constraints: tuple[str, ...] = (),
) -> BranchState:
    base_head = "1111111111111111111111111111111111111111"
    return BranchState(
        source_watermark=watermark,
        identity=Identity(
            branch_id=branch_id,
            generation=1,
            lifecycle=Lifecycle.ACTIVE,
            turn=watermark,
        ),
        mission=Mission(objective="test objective", constraints=constraints),
        authority=Authority(
            repo="/tmp/wt",
            worktree="/tmp/wt",
            branch="main",
            authorized_providers=("codex",),
        ),
        context=Context(epoch=epoch, lineage="exact"),
        artifacts=Artifacts(
            base_head=base_head,
            worktree_head=base_head,
            accepted_integration_head=base_head,
            dirty=False,
        ),
        control=Control(last_meaningful_delta="ready"),
        knowledge=Knowledge(),
        children=children,
        resources=Resources(remaining_turns=10, remaining_wall_s=300.0),
        anchors=anchors or (f"commit:{base_head}",),
        last_event_kind="ready",
    )


def _child(branch_id: str, admission_index: int, *, current_tool: str | None = None) -> Child:
    return Child(
        branch_id=branch_id,
        admission_index=admission_index,
        lifecycle=Lifecycle.ACTIVE,
        context_mode="semantic",
        placement="spread",
        artifact_status="pending",
        provider="codex",
        model="gpt-5",
        current_tool=current_tool,
        usage=Usage(),
    )


def _loop_message(frame: str, turn: int = 1) -> dict[str, str]:
    return {
        "role": "user",
        "content": f"<cambium-loop-state>turn={turn}\n{frame}</cambium-loop-state>",
    }


class _ScriptedServer:
    """Minimal loopback HTTP server capturing JSON request bodies."""

    def __init__(self, responses: list[tuple[int, bytes]]) -> None:
        self._responses = list(responses)
        self.bodies: list[dict[str, Any]] = []
        self._server: HTTPServer | None = None
        self._thread: Thread | None = None

    @property
    def base_url(self) -> str:
        assert self._server is not None
        return f"http://127.0.0.1:{self._server.server_port}"

    def __enter__(self) -> _ScriptedServer:
        parent = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length)
                parent.bodies.append(json.loads(raw.decode("utf-8")))
                status, body = (
                    parent._responses.pop(0) if len(parent._responses) > 1 else parent._responses[0]
                )
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format: str, *args: Any) -> None:
                del format, args

        self._server = HTTPServer(("127.0.0.1", 0), Handler)
        self._thread = Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        return self

    def __exit__(self, *exc: object) -> None:
        assert self._server is not None and self._thread is not None
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2)


# --------------------------------------------------------------------------- #
# 1. context_policy.py (R1 + W6)
# --------------------------------------------------------------------------- #


def test_context_policy_amortized_validation_exact_window_and_monotonicity() -> None:
    assert "DEFAULT_MAX_SEGMENTS" in context_policy.__all__
    assert DEFAULT_MAX_SEGMENTS == 16

    # remaining_turns validation rejects negative, bool, float, and string even with force=True.
    for bad_turns in (-1, True, False, 2.5, "3"):
        with pytest.raises(ValueError, match="remaining_turns"):
            should_fold_amortized(
                raw_tail_chars=5_000,
                raw_tail_tokens=1_000,
                threshold_chars=1_000,
                total_messages=4,
                max_messages=50,
                remaining_turns=bad_turns,  # type: ignore[arg-type]
                finalized=False,
                force=True,
            )

    # Exact integer ratio: context_window == 1 never truncates 0.85 to 0.
    assert should_fold_amortized(
        raw_tail_chars=0,
        raw_tail_tokens=0,
        threshold_chars=100,
        total_messages=2,
        max_messages=50,
        remaining_turns=5,
        finalized=False,
        context_window=1,
        active_trunk_tokens=0,
    ) == (False, "below_threshold")
    assert should_fold_amortized(
        raw_tail_chars=0,
        raw_tail_tokens=1,
        threshold_chars=100,
        total_messages=2,
        max_messages=50,
        remaining_turns=1,
        finalized=True,
        context_window=1,
        active_trunk_tokens=0,
    ) == (True, "hard_capacity")

    # Small explicit thresholds scale effective_cap (threshold_chars // 8) so folds amortize.
    assert should_fold_amortized(
        raw_tail_chars=1_000,
        raw_tail_tokens=250,
        threshold_chars=800,
        total_messages=6,
        max_messages=50,
        remaining_turns=3,
        finalized=False,
    ) == (True, "threshold")

    # Monotonicity in raw_tail_tokens: tail_tokens=0 no longer gets phantom max(1, ...) savings.
    results = [
        should_fold_amortized(
            raw_tail_chars=5_000,
            raw_tail_tokens=tokens,
            threshold_chars=4_000,
            total_messages=6,
            max_messages=50,
            remaining_turns=3,
            finalized=False,
        )[0]
        for tokens in (0, 100, 500, 600, 750, 751, 1_000, 2_000)
    ]
    assert results == sorted(results)
    assert results[0] is False
    assert results[-1] is True


def test_context_policy_fsm_invariants_budget_resume_and_init_reset() -> None:
    # BudgetExceeded rejects non-budget pause reasons.
    for bad_reason in (CastPauseReason.COMPACTION, CastPauseReason.DELEGATE):
        with pytest.raises(ValueError, match="BudgetExceeded"):
            BudgetExceeded(pause_reason=bad_reason)
    for ok_reason in (
        CastPauseReason.TURN_LIMIT,
        CastPauseReason.TOKEN_BUDGET,
        CastPauseReason.WALL_CLOCK,
    ):
        assert BudgetExceeded(pause_reason=ok_reason).pause_reason is ok_reason

    # CastState.__post_init__ enforces SUMMARIZING and PAUSED invariants.
    with pytest.raises(ValueError, match="summary_attempt"):
        CastState(phase=CastPhase.SUMMARIZING, summary_attempt=0)
    with pytest.raises(ValueError, match="pause_reason"):
        CastState(phase=CastPhase.PAUSED, pause_reason=None)

    # InitContext resets finalization_armed=False.
    dirty_uninit = CastState(phase=CastPhase.UNINITIALIZED, finalization_armed=True)
    initialized, _ = cast_step(dirty_uninit, InitContext(epoch=2, lineage=CastLineage.EXACT))
    assert initialized.phase is CastPhase.ACTIVE
    assert initialized.finalization_armed is False

    # ResumePause rejects epoch regression below current state.epoch.
    paused = CastState(phase=CastPhase.PAUSED, epoch=4, pause_reason=CastPauseReason.TOKEN_BUDGET)
    with pytest.raises(ValueError, match="regress"):
        cast_step(paused, ResumePause(epoch=3))
    resumed_same, _ = cast_step(paused, ResumePause(epoch=4))
    assert resumed_same.phase is CastPhase.ACTIVE and resumed_same.epoch == 4
    resumed_adv, _ = cast_step(paused, ResumePause(epoch=5))
    assert resumed_adv.phase is CastPhase.ACTIVE and resumed_adv.epoch == 5


# --------------------------------------------------------------------------- #
# 2. summary_trunk.py (R2)
# --------------------------------------------------------------------------- #


def test_summary_trunk_huge_int_dos_field_scoped_prefixes_recency_and_k0_convergence() -> None:
    # 1) >4300-digit integer JSON triggers ValueError in json.loads; must not DoS parse/partition.
    huge_int_json = '{"sequence":' + ("9" * 5_000) + "}"
    spoof_msg = {
        "role": "user",
        "content": SUMMARY_ENTRY_OPEN
        + SUMMARY_ENTRY_PROVENANCE
        + huge_int_json
        + SUMMARY_ENTRY_CLOSE,
    }
    assert parse_summary_message(spoof_msg) is None
    trunk, raw_tail = partition_summary_trunk([*HEAD, spoof_msg])
    assert trunk == HEAD and raw_tail == [spoof_msg]

    _, expected = build_summary_request(HEAD, [{"role": "user", "content": "raw"}], through_turn=1)
    with pytest.raises(SummaryTrunkError):
        parse_summary_response(huge_int_json, expected)

    # 2) Version numbers like v1.0 / v1.2 in facts_added and verification_results must not collide,
    #    and cross-field prefixes must stay isolated and never pollute next_labels.
    e_versions = _entry(
        1,
        2,
        decisions_added=("D1: keep parser", "F99: not a decision label"),
        facts_added=(
            "v1.0 requires TLS 1.2",
            "v1.2 adds HTTP/2",
            "D50: referenced in fact text",
            "F1: core fact",
        ),
        verification_results=(
            "v1.0 smoke passed",
            "v1.2 smoke passed",
            "V1. unit tests passed",
            "V2: integration tests passed",
        ),
        open_items=("O1: finish docs",),
    )
    proj_v = compile_k0_projection([e_versions])
    assert proj_v.facts == (
        "v1.0 requires TLS 1.2",
        "v1.2 adds HTTP/2",
        "D50: referenced in fact text",
        "F1: core fact",
    )
    assert proj_v.verification_state == (
        "v1.0 smoke passed",
        "v1.2 smoke passed",
        "V1. unit tests passed",
        "V2: integration tests passed",
    )
    # Invalidating V1 removes only V1., never v1.0 / v1.2!
    e_inv = _entry(2, 3, verification_invalidated=("V1",))
    proj_after = compile_k0_projection([e_versions, e_inv])
    assert proj_after.verification_state == (
        "v1.0 smoke passed",
        "v1.2 smoke passed",
        "V2: integration tests passed",
    )

    req, _ = build_summary_request(
        [*HEAD, render_summary_message(e_versions)],
        [{"role": "user", "content": "next"}],
        through_turn=4,
    )
    ctrl = json.loads(
        req["messages"][-1]["content"]
        .removeprefix(SUMMARY_CONTROL_OPEN)
        .removesuffix(SUMMARY_CONTROL_CLOSE)
    )
    assert ctrl["next_labels"] == "D=D2, F=F2, O=O2, V=V3"

    # 3) Non-invalidated fields refresh recency so K0 associativity holds under the 32-item cap.
    s1 = _entry(
        1,
        1,
        files_and_symbols_changed=tuple(f"src/f{i:02d}.py" for i in range(SUMMARY_MAX_ITEMS)),
        relevant_failed_approaches=tuple(f"fail-{i:02d}" for i in range(SUMMARY_MAX_ITEMS)),
    )
    s2 = _entry(
        2,
        2,
        files_and_symbols_changed=("src/f00.py", "src/f_new_1.py"),
        relevant_failed_approaches=("fail-00", "fail-new-1"),
    )
    s3 = _entry(
        3,
        3,
        files_and_symbols_changed=("src/f_new_2.py",),
        relevant_failed_approaches=("fail-new-2",),
    )
    full = compile_k0_projection([s1, s2, s3])
    via_k0_1 = compile_k0_projection([k0_entry([s1]), s2, s3])
    via_k0_2 = compile_k0_projection([k0_entry([s1, s2]), s3])
    assert full == via_k0_1 == via_k0_2
    assert "src/f00.py" in full.files_and_symbols_changed
    assert "fail-00" in full.constraints

    # 4) k0_entry converges cleanly within 32 iterations on heavy multi-field byte-cap overflow.
    heavy = [
        _entry(
            seq,
            seq,
            decisions_added=(f"D{seq}: " + ("d" * 300),),
            facts_added=(f"F{seq}: " + ("f" * 300),),
            files_and_symbols_changed=(f"src/mod_{seq:02d}_" + ("p" * 200) + ".py",),
            verification_results=(f"V{seq}: " + ("v" * 300),),
            relevant_failed_approaches=(f"attempt-{seq:02d}: " + ("c" * 300),),
            open_items=(f"O{seq}: " + ("o" * 300),),
        )
        for seq in range(1, 20)
    ]
    fitted = k0_entry(heavy)
    encoded_bytes = len(
        json.dumps(entry_mapping(fitted), sort_keys=True, separators=(",", ":")).encode("utf-8")
    )
    assert encoded_bytes <= SUMMARY_MAX_ENTRY_BYTES
    assert len(fitted.relevant_failed_approaches) < 19
    expected_omitted = 19 - len(fitted.relevant_failed_approaches)
    assert (
        f"relevant_failed_approaches: entry byte cap omitted {expected_omitted} item(s)"
        in fitted.outcome
    )


# --------------------------------------------------------------------------- #
# 3. situation.py (R2)
# --------------------------------------------------------------------------- #


def test_situation_unicode_line_separators_bounded_children_anchors_and_empty_branch_id() -> None:
    # 1) All Unicode line separators are neutralized so splitlines() never splits the opening tag.
    separators = "\r\n\x0b\x0c\x1c\x1d\x1e\x85\u2028\u2029"
    weird_id = f"root{separators}tail"
    state_sep = _branch_state(
        branch_id=weird_id,
        epoch=1,
        constraints=(f"lineA{separators}lineB",),
        anchors=(f"anc{separators}end",),
    )
    epoch_sep = render_epoch_situation_frame(state_sep)
    opening_line = epoch_sep.splitlines()[0]
    assert opening_line.startswith("<cambium-situation ")
    assert opening_line.endswith(">")
    snap_sep = extract_epoch_snapshot(
        [_loop_message(epoch_sep, turn=1)], branch_id=weird_id, context_epoch=1
    )
    assert snap_sep is not None
    assert len(snap_sep.mission_rows) == 1
    assert len(snap_sep.anchors) == 1

    # 2) >12 unchanged children and >12 unchanged anchors emit ZERO delta rows on Turn 2+.
    many_children = tuple(_child(f"child-{i:02d}", i) for i in range(30))
    many_anchors = tuple(f"anchor-{i:02d}" for i in range(30))
    state_big = _branch_state(watermark=1, children=many_children, anchors=many_anchors)
    epoch_big = render_epoch_situation_frame(state_big)
    assert "[truncated CHILDREN;" in epoch_big
    assert "[truncated ANCHORS;" in epoch_big
    snap_big = extract_epoch_snapshot(
        [_loop_message(epoch_big, turn=1)], branch_id="root", context_epoch=0
    )
    assert snap_big is not None
    delta_big = render_delta_situation_frame(replace(state_big, source_watermark=2), snap_big)
    assert "CHILDREN" not in delta_big
    assert "ANCHORS" not in delta_big

    # Tight byte-cap overflow for CHILDREN & ANCHORS also never re-emits when unchanged.
    tight = SituationFrameLimits(max_frame_bytes=4096, max_section_bytes=360, max_section_items=12)
    epoch_tight = render_epoch_situation_frame(state_big, tight)
    snap_tight = extract_epoch_snapshot(
        [_loop_message(epoch_tight, turn=1)], branch_id="root", context_epoch=0
    )
    assert snap_tight is not None
    delta_tight = render_delta_situation_frame(
        replace(state_big, source_watermark=2), snap_tight, tight
    )
    assert "CHILDREN" not in delta_tight
    assert "ANCHORS" not in delta_tight

    # 3) Empty child branch_id="" updates in place without duplicating rows.
    c_empty_1 = _child("", 0, current_tool="read_file")
    c_named = _child("worker-1", 1)
    st1 = _branch_state(watermark=1, children=(c_empty_1, c_named))
    msgs = [_loop_message(render_epoch_situation_frame(st1), turn=1)]
    sn1 = extract_epoch_snapshot(msgs, branch_id="root", context_epoch=0)
    assert sn1 is not None and len(sn1.children_rows) == 2

    # Unchanged turn -> no CHILDREN emitted.
    assert "CHILDREN" not in render_delta_situation_frame(replace(st1, source_watermark=2), sn1)

    # Update child with branch_id="" -> updates in place (still 2 rows, no duplicate).
    c_empty_2 = _child("", 0, current_tool="edit_file")
    st2 = _branch_state(watermark=3, children=(c_empty_2, c_named))
    delta_upd = render_delta_situation_frame(st2, sn1)
    assert "current_tool=edit_file" in delta_upd
    assert "worker-1" not in delta_upd
    msgs.append(_loop_message(delta_upd, turn=3))
    sn2 = extract_epoch_snapshot(msgs, branch_id="root", context_epoch=0)
    assert sn2 is not None and len(sn2.children_rows) == 2
    assert any("current_tool=edit_file" in row for row in sn2.children_rows)


# --------------------------------------------------------------------------- #
# 4. provider_config.py (R8)
# --------------------------------------------------------------------------- #


def test_provider_config_accepts_and_validates_cache_control_and_prompt_cache_key(
    tmp_path: Path,
) -> None:
    cfg = tmp_path / "providers.json"
    cfg.write_text(
        json.dumps(
            {
                "providers": [
                    {
                        "name": "claude",
                        "tier": "strong",
                        "base_url": "https://api.anthropic.com/v1",
                        "api_key_env": "CAMBIUM_PROVIDER_CLAUDE_API_KEY",
                        "model": "claude-sonnet-4-6",
                        "supports_cache_control": True,
                        "supports_prompt_cache_key": True,
                    },
                    {
                        "name": "bad-bool",
                        "tier": "fast",
                        "base_url": "https://api.example.test/v1",
                        "api_key_env": "CAMBIUM_PROVIDER_BAD_BOOL_API_KEY",
                        "model": "m1",
                        "supports_cache_control": "yes",
                    },
                ]
            }
        ),
        encoding="utf-8",
    )
    loaded = load_providers(cfg)
    assert [p.name for p in loaded] == ["claude"]
    assert loaded[0].supports_cache_control is True
    assert loaded[0].supports_prompt_cache_key is True

    quarantine = provider_quarantine_path(cfg)
    assert quarantine.is_file()
    records = json.loads(quarantine.read_text(encoding="utf-8"))
    assert len(records) == 1
    assert "supports_cache_control" in records[0]["reason"]


# --------------------------------------------------------------------------- #
# 5. stats.py & diffundo_types.py (R3)
# --------------------------------------------------------------------------- #


def test_stats_accumulator_mixed_payloads_and_estimate_cost_validation() -> None:
    # _Accumulator uses breakdown.total_input so cached_tokens <= input_tokens on disjoint rows.
    events = [
        {
            "kind": "usage_event",
            "task_id": "t1",
            "payload": {
                "turn": 1,
                "provider": "anthropic",
                "model": "claude-sonnet-4-6",
                "usage": {
                    "input_tokens": 50,
                    "cache_read_input_tokens": 12_500,
                    "cache_creation_input_tokens": 500,
                    "output_tokens": 200,
                },
            },
        }
    ]
    agg = usage_breakdown_from_events(events)
    assert agg is not None
    assert agg.total.input_tokens == 13_050
    assert agg.total.cached_tokens == 12_500
    assert agg.total.cached_tokens <= agg.total.input_tokens
    assert agg.total.output_tokens == 200
    assert agg.total.total_tokens == 13_250

    # Mixed pre-Wave-1B payloads: cache_read_input_tokens + cached_tokens.
    mixed_full = usage_breakdown(
        {
            "input_tokens": 50,
            "cache_read_input_tokens": 12_500,
            "cache_creation_input_tokens": 500,
            "cached_tokens": 12_500,
            "output_tokens": 200,
        }
    )
    assert (mixed_full.disjoint, mixed_full.total_input, mixed_full.cache_read) == (
        True,
        13_050,
        12_500,
    )
    assert mixed_full.cache_write == 500

    mixed_read_gt = usage_breakdown(
        {
            "input_tokens": 50,
            "cache_read_input_tokens": 12_500,
            "cached_tokens": 12_500,
            "output_tokens": 200,
        }
    )
    assert (mixed_read_gt.disjoint, mixed_read_gt.total_input, mixed_read_gt.cache_read) == (
        True,
        12_550,
        12_500,
    )

    mixed_write_present = usage_breakdown(
        {
            "input_tokens": 500,
            "cache_read_input_tokens": 100,
            "cache_creation_input_tokens": 200,
            "cached_tokens": 100,
            "output_tokens": 50,
        }
    )
    assert (
        mixed_write_present.disjoint,
        mixed_write_present.total_input,
        mixed_write_present.cache_read,
        mixed_write_present.cache_write,
    ) == (True, 800, 100, 200)

    # estimate_cost validates cache_read_input_tokens & cache_creation_input_tokens even when
    # nested prompt_tokens_details.cached_tokens is also present.
    provider = ProviderConfig(
        name="p",
        tier=ProviderTier.STRONG,
        base_url="https://api.anthropic.com/v1",
        api_key_env="K",
        price_per_1m_in=3.0,
        price_per_1m_out=15.0,
    )
    for bad_val in (float("nan"), float("inf"), -1, True, "10"):
        with pytest.raises(ValueError):
            estimate_cost(
                provider,
                {
                    "prompt_tokens": 1_000,
                    "completion_tokens": 100,
                    "prompt_tokens_details": {"cached_tokens": 500},
                    "cache_read_input_tokens": bad_val,
                },
            )
        with pytest.raises(ValueError):
            estimate_cost(
                provider,
                {
                    "prompt_tokens": 1_000,
                    "completion_tokens": 100,
                    "prompt_tokens_details": {"cached_tokens": 500},
                    "cache_creation_input_tokens": bad_val,
                },
            )


# --------------------------------------------------------------------------- #
# 6. diffundo_wire.py, diffundo_runtime.py, diffundo.py (R4)
# --------------------------------------------------------------------------- #


def _count_cc(node: Any) -> int:
    if isinstance(node, dict):
        return (1 if "cache_control" in node else 0) + sum(_count_cc(v) for v in node.values())
    if isinstance(node, list):
        return sum(_count_cc(item) for item in node)
    return 0


def test_wire_cache_control_preexisting_blocks_floor_and_malformed_url() -> None:
    # Malformed base_url must not crash supports_anthropic_cache_control.
    bad_url_prov = ProviderConfig(
        name="bad",
        tier=ProviderTier.FAST,
        base_url="http://[::1",
        api_key_env="K",
        model="gpt-5",
    )
    assert supports_anthropic_cache_control(bad_url_prov) is False
    bad_url_claude = replace(bad_url_prov, model="claude-sonnet-4-6")
    assert supports_anthropic_cache_control(bad_url_claude) is True

    # Pre-existing markers in tools & messages are counted so total NEVER exceeds 4.
    pre_marked = {
        "tools": [
            {"type": "function", "function": {"name": "a"}, "cache_control": {"type": "ephemeral"}},
            {"type": "function", "function": {"name": "b"}, "cache_control": {"type": "ephemeral"}},
        ],
        "messages": [
            {
                "role": "system",
                "content": [
                    {"type": "text", "text": "H", "cache_control": {"type": "ephemeral"}},
                ],
            },
            {"role": "user", "content": "M"},
            {"role": "assistant", "content": "step 1"},
            {"role": "user", "content": "step 2"},
        ],
    }
    out = inject_anthropic_cache_control(pre_marked)
    assert _count_cc(out) == 4
    # Already-marked system message is not re-marked; penultimate message gets the 1 remaining slot.
    assert _count_cc(out["messages"][0]) == 1
    assert _count_cc(out["messages"][2]) == 1
    # Re-applying is strictly idempotent and still <= 4.
    assert inject_anthropic_cache_control(out) == out

    # Already at 4 markers -> untouched.
    already_4 = {
        "tools": [{"type": "function", "cache_control": {"type": "ephemeral"}}],
        "messages": [
            {"role": "system", "content": "H", "cache_control": {"type": "ephemeral"}},
            {"role": "user", "content": "u1", "cache_control": {"type": "ephemeral"}},
            {"role": "user", "content": "u2", "cache_control": {"type": "ephemeral"}},
            {"role": "user", "content": "u3"},
        ],
    }
    assert _count_cc(inject_anthropic_cache_control(already_4)) == 4

    # Skip thinking, redacted_thinking, typeless {}, and whitespace-only blocks/strings.
    uncacheable = {
        "messages": [
            {"role": "system", "content": "   \n\t  "},
            {
                "role": "assistant",
                "content": [
                    {"type": "thinking", "thinking": "internal"},
                    {"type": "redacted_thinking", "data": "opaque"},
                    {},
                    {"type": "text", "text": "   \n  "},
                ],
            },
            {"role": "user", "content": "final"},
        ]
    }
    marked_uncacheable = inject_anthropic_cache_control(uncacheable)
    assert _count_cc(marked_uncacheable) == 0

    # Mixed block message marks the last cacheable block, skipping trailing thinking/whitespace/{}.
    mixed_blocks = {
        "messages": [
            {
                "role": "assistant",
                "content": [
                    {"type": "text", "text": "real answer"},
                    {"type": "thinking", "thinking": "chain"},
                    {"type": "redacted_thinking", "data": "secret"},
                    {},
                    {"type": "text", "text": "  "},
                ],
            },
            {"role": "user", "content": "next"},
        ]
    }
    marked_mixed = inject_anthropic_cache_control(mixed_blocks)
    assert _count_cc(marked_mixed) == 1
    assert marked_mixed["messages"][0]["content"][0]["cache_control"] == {"type": "ephemeral"}

    # No system/developer head -> floor_idx = -1 allows marking index 0 in a 2-message turn!
    two_user = {
        "messages": [
            {"role": "user", "content": "u0"},
            {"role": "user", "content": "u1"},
        ]
    }
    marked_two = inject_anthropic_cache_control(two_user)
    assert _count_cc(marked_two) == 1
    assert _count_cc(marked_two["messages"][0]) == 1
    assert _count_cc(marked_two["messages"][1]) == 0

    # Codex summary_low_effort reuses summary_reasoning_effort (preserves none/minimal/low).
    for preserved in ("none", "minimal", "low"):
        codex_p = ProviderConfig(
            name="cx",
            tier=ProviderTier.STRONG,
            base_url="",
            api_key_env="",
            auth=AuthMode.CODEX_CHATGPT,
            protocol=Protocol.CODEX_RESPONSES,
            model="gpt-5.4",
            reasoning_effort=preserved,
        )
        body = codex_request_body(
            codex_p,
            {"messages": [{"role": "system", "content": "H"}, {"role": "user", "content": "u"}]},
            summary_low_effort=True,
        )
        assert all(item.get("type") != "configuration_update" for item in body["input"])


def test_prompt_cache_key_bind_rotate_and_summary_fallback_on_non_opencode_chat() -> None:
    ok_body = json.dumps(
        {
            "model": "m1",
            "choices": [
                {"message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}
            ],
        }
    ).encode("utf-8")
    err_body = json.dumps({"error": {"message": "server down"}}).encode("utf-8")
    prompt = {"messages": [{"role": "system", "content": "H"}, {"role": "user", "content": "u"}]}

    with (
        _ScriptedServer([(200, ok_body), (200, ok_body), (500, err_body)]) as primary_srv,
        _ScriptedServer([(200, ok_body)]) as fallback_srv,
    ):
        p1 = ProviderConfig(
            name="chat-primary",
            tier=ProviderTier.FAST,
            base_url=primary_srv.base_url,
            api_key_env="UNUSED",
            auth=AuthMode.NONE,
            model="m1",
            priority=0,
            max_retries=0,
            supports_prompt_cache_key=True,
        )
        p2 = ProviderConfig(
            name="chat-fallback",
            tier=ProviderTier.FAST,
            base_url=fallback_srv.base_url,
            api_key_env="UNUSED",
            auth=AuthMode.NONE,
            model="m2",
            priority=1,
            max_retries=0,
            supports_prompt_cache_key=True,
        )
        assert new_transport_cache_identity(p1).startswith("cambium-")

        router = Diffundo((p1, p2))
        router.bind_provider("chat-primary", "m1", cache_identity="explicit-cache-id")
        assert router.cache_identity == "explicit-cache-id"

        asyncio.run(router.call(ProviderTier.FAST, prompt))
        assert primary_srv.bodies[0]["prompt_cache_key"] == "explicit-cache-id"

        # rotate_cache_identity mints a brand-new key for non-OpenCode chat provider.
        router.rotate_cache_identity()
        rotated_key = router.cache_identity
        assert rotated_key and rotated_key != "explicit-cache-id"

        asyncio.run(router.call(ProviderTier.FAST, prompt))
        assert primary_srv.bodies[1]["prompt_cache_key"] == rotated_key

        # summary_call fails on primary (500) and falls back to p2 with a fresh isolated key
        # without mutating the parent router's cache_identity.
        asyncio.run(router.summary_call(ProviderTier.FAST, prompt))
        fb_key = fallback_srv.bodies[0]["prompt_cache_key"]
        assert fb_key and fb_key != rotated_key
        assert router.cache_identity == rotated_key


def test_merge_retry_after_ignores_zero_negative_and_non_finite() -> None:
    prov = ProviderConfig(
        name="p",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1:1/v1",
        api_key_env="UNUSED",
        auth=AuthMode.NONE,
    )
    parent = ProviderRuntime(prov, window_size=4)
    parent.health = HealthState.HEALTHY
    source = parent.summary_copy(prov)
    source.health = HealthState.COOLDOWN

    for non_positive in (0.0, -5.0, float("nan"), float("inf"), float("-inf")):
        parent.merge_retry_after(source, non_positive)
        assert parent.health is HealthState.HEALTHY
        assert parent.probing is False
        assert parent.cooldown_until == 0.0


# --------------------------------------------------------------------------- #
# 7. eval_harness.py, benchmark.py, lm.py (R5 + R9)
# --------------------------------------------------------------------------- #


def test_eval_harness_intra_store_reboot_wall_s_and_format_comparison_repeats(
    tmp_path: Path,
) -> None:
    # Intra-store monotonic clock regression (host reboot mid-store) sums only non-negative deltas.
    db_path = tmp_path / "reboot_sess" / ".cambium" / "events.db"
    store = EventStore(db_path)
    try:
        for ev in (
            {"kind": "task_assigned", "task_id": "t", "monotonic_ms": 1_000_000, "payload": {}},
            {"kind": "heartbeat", "task_id": "t", "monotonic_ms": 1_003_000, "payload": {}},
            # Host reboot -> monotonic clock resets to 500ms!
            {"kind": "heartbeat", "task_id": "t", "monotonic_ms": 500, "payload": {}},
            {
                "kind": "result",
                "task_id": "t",
                "monotonic_ms": 2_500,
                "payload": {"status": "succeeded"},
            },
        ):
            store.append(ev)
    finally:
        store.close()
    metrics = inspect_session(tmp_path / "reboot_sess")
    assert math.isclose(metrics["wall_s"], 5.0)

    # format_comparison distinguishes need >=3 repeats/case from need >=3 paired obs.
    def _write_summary(path: Path, tag: str, cases_map: dict[str, list[float]]) -> None:
        cases = {
            cid: {
                "case_id": cid,
                "passed": len(vals),
                "total": len(vals),
                "pass_rate": 1.0,
                "median_wall_s": 10.0,
                "median_calls": 2.0,
                "median_effective_tokens_d": vals[0],
                "median_cache_hit_rate": 0.5,
                "total_folds_succeeded": 0,
                "total_invalid_actions": 0,
                "trials": [
                    {
                        "repeat": i,
                        "passed": True,
                        "wall_s": 10.0,
                        "calls": 2,
                        "effective_tokens_d": v,
                        "cache_hit_rate": 0.5,
                        "folds_succeeded": 0,
                        "invalid_actions": 0,
                    }
                    for i, v in enumerate(vals, 1)
                ],
            }
            for cid, vals in cases_map.items()
        }
        path.write_text(json.dumps({"tag": tag, "cases": cases}), encoding="utf-8")

    b_many = tmp_path / "b_many.json"
    c_many = tmp_path / "c_many.json"
    _write_summary(b_many, "b", {"c1": [1000.0], "c2": [1000.0], "c3": [1000.0]})
    _write_summary(c_many, "c", {"c1": [700.0], "c2": [700.0], "c3": [700.0]})
    rep_many = compare_runs(b_many, c_many)
    assert rep_many["paired_observations"] == 3 and rep_many["min_case_repeats"] == 1
    assert "need >=3 repeats/case" in format_comparison(rep_many)

    b_few = tmp_path / "b_few.json"
    c_few = tmp_path / "c_few.json"
    _write_summary(b_few, "b", {"c1": [1000.0], "c2": [1000.0]})
    _write_summary(c_few, "c", {"c1": [700.0], "c2": [700.0]})
    rep_few = compare_runs(b_few, c_few)
    assert rep_few["paired_observations"] == 2
    assert "need >=3 paired obs" in format_comparison(rep_few)


def test_benchmark_budget_record_counts_anthropic_disjoint_tokens() -> None:
    budget = ExperimentBudget(max_calls=10, max_tokens=100_000, max_usd=5.0)
    delta_tokens, delta_cost = budget.record(
        {
            "input_tokens": 50,
            "cache_read_input_tokens": 12_500,
            "cache_creation_input_tokens": 500,
            "output_tokens": 200,
        },
        0.05,
    )
    assert delta_tokens == 13_250
    assert budget.tokens == 13_250
    assert delta_cost == pytest.approx(0.05)


def test_lm_response_normalizes_anthropic_disjoint_usage_and_roundtrips_cache_config() -> None:
    pytest.importorskip("dspy")

    raw_usage = {
        "input_tokens": 50,
        "cache_read_input_tokens": 12_500,
        "cache_creation_input_tokens": 500,
        "output_tokens": 200,
    }
    result = CallResult(
        provider="anthropic",
        model="claude-sonnet-4-6",
        tier=ProviderTier.STRONG,
        content="done",
        latency_s=0.4,
        usage=dict(raw_usage),
        estimated_cost_usd=0.01,
        provider_cache_hit=True,
    )
    response = _CambiumLMMixin._response(result)
    assert result.usage == raw_usage
    assert response.usage is not None
    assert response.usage.input_tokens == 13_050
    assert response.usage.output_tokens == 200
    assert response.usage.total_tokens == 13_250
    assert response.usage.cache_read_tokens == 12_500
    assert response.usage.cache_write_tokens == 500

    # _serialize_diffundo / _deserialize_diffundo preserve cache flags & CacheCapability.
    provider = ProviderConfig(
        name="claude",
        tier=ProviderTier.STRONG,
        base_url="https://api.anthropic.com/v1",
        api_key_env="CAMBIUM_PROVIDER_CLAUDE_API_KEY",
        model="claude-sonnet-4-6",
        supports_cache_control=True,
        supports_prompt_cache_key=True,
        cache_capability=CacheCapability(
            minimum_cacheable_tokens=1024,
            cache_ttl_s=300.0,
            cache_granularity_tokens=64,
            cache_read_price=0.3,
            cache_write_price=3.75,
        ),
    )
    router = Diffundo((provider,))
    serialized = _CambiumLMMixin._serialize_diffundo(router)
    assert serialized is not None
    rebuilt = _CambiumLMMixin._deserialize_diffundo(serialized)
    assert isinstance(rebuilt, Diffundo)
    rebuilt_provider = rebuilt.router_config_snapshot().providers[0]
    assert rebuilt_provider.supports_cache_control is True
    assert rebuilt_provider.supports_prompt_cache_key is True
    assert rebuilt_provider.cache_capability == provider.cache_capability
    assert rebuilt.router_config_snapshot() == router.router_config_snapshot()

    # Non-bool flags or non-mapping cache_capability fail closed in _deserialize_diffundo.
    parsed = json.loads(serialized)
    bad_flag = json.loads(serialized)
    bad_flag["providers"][0]["supports_cache_control"] = "true"
    with pytest.raises(RuntimeError, match="invalid serialized Diffundo state"):
        _CambiumLMMixin._deserialize_diffundo(json.dumps(bad_flag))

    bad_cap = dict(parsed)
    bad_cap["providers"] = [{**parsed["providers"][0], "cache_capability": "invalid"}]
    with pytest.raises(RuntimeError, match="invalid serialized Diffundo state"):
        _CambiumLMMixin._deserialize_diffundo(json.dumps(bad_cap))

    # Backward compatibility: older serialized payloads without new keys still deserialize.
    legacy = json.loads(serialized)
    for key in ("supports_cache_control", "supports_prompt_cache_key", "cache_capability"):
        legacy["providers"][0].pop(key, None)
    rebuilt_legacy = _CambiumLMMixin._deserialize_diffundo(json.dumps(legacy))
    assert isinstance(rebuilt_legacy, Diffundo)
    lp = rebuilt_legacy.router_config_snapshot().providers[0]
    assert lp.supports_cache_control is False
    assert lp.supports_prompt_cache_key is False
    assert lp.cache_capability == CacheCapability()
