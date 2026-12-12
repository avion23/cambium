"""Unit and property tests for CAST policy, FSM, summary algebra, and SituationFrame."""

from __future__ import annotations

import itertools
import json
from dataclasses import replace

import pytest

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
    ResultEnvelope,
)
from cambium.context_policy import (
    ArmFinalization,
    BudgetExceeded,
    CastEffect,
    CastEffectKind,
    CastEvent,
    CastLineage,
    CastPauseReason,
    CastPhase,
    CastPolicy,
    CastState,
    CloseContext,
    DelegateSuspended,
    InitContext,
    ResumePause,
    StartFold,
    SummaryDeferrableError,
    SummaryFatalError,
    SummaryRetryableError,
    SummarySucceeded,
    TurnBelowFoldThreshold,
    cast_step,
    should_fold_amortized,
)
from cambium.situation import (
    SituationFrameLimits,
    extract_epoch_snapshot,
    render_delta_situation_frame,
    render_epoch_situation_frame,
    render_situation_frame,
    snapshot_from_state,
)
from cambium.summary_trunk import (
    SUMMARY_CONTROL_CLOSE,
    SUMMARY_CONTROL_OPEN,
    SUMMARY_ENTRY_CLOSE,
    SUMMARY_ENTRY_OPEN,
    SUMMARY_ENTRY_PROVENANCE,
    SUMMARY_MAX_ENTRY_BYTES,
    SUMMARY_MAX_VERBATIM_BYTES,
    InvalidVerbatimEvidence,
    SummaryEntry,
    SummaryTrunkError,
    append_summary_entry,
    build_summary_request,
    compile_k0_projection,
    entry_mapping,
    k0_entry,
    parse_summary_message,
    parse_summary_response,
    partition_summary_trunk,
    render_summary_message,
    rollover_summary_trunk,
    semantic_continuation_messages,
    semantic_summary_messages,
    summary_contract_reason,
    summary_entries,
)

HEAD = [
    {"role": "system", "content": "stable system prompt"},
    {"role": "user", "content": "<cambium-task>solve task</cambium-task>"},
]


def _entry(
    sequence: int,
    through_turn: int,
    *,
    objective: str = "implement fix",
    outcome: str = "progressed",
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
        objective=objective,
        outcome=outcome,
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
    constraints: tuple[str, ...] = (),
    writable_scope: tuple[str, ...] = (),
    open_obligations: tuple[str, ...] = (),
    verifications: tuple[str, ...] = (),
    children: tuple[Child, ...] = (),
    remaining_turns: int = 10,
    last_delta: str = "ready",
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
            writable_scope=writable_scope,
            authorized_providers=("codex",),
        ),
        context=Context(epoch=epoch, lineage="exact"),
        artifacts=Artifacts(
            base_head=base_head,
            worktree_head=base_head,
            accepted_integration_head=base_head,
            dirty=False,
        ),
        control=Control(
            open_obligations=open_obligations,
            last_meaningful_delta=last_delta,
        ),
        knowledge=Knowledge(verifications=verifications),
        children=children,
        resources=Resources(remaining_turns=remaining_turns, remaining_wall_s=300.0),
        anchors=(f"commit:{base_head}",),
        last_event_kind="ready",
    )


def _loop_message(frame: str, turn: int = 1) -> dict[str, str]:
    return {
        "role": "user",
        "content": f"<cambium-loop-state>turn={turn}\n{frame}</cambium-loop-state>",
    }


# ---------------------------------------------------------------------------
# 1. CastPolicy.rollover_decision & should_fold_amortized
# ---------------------------------------------------------------------------


def test_rollover_decision_handles_irreducible_prefix_and_savings_without_crashing() -> None:
    policy = CastPolicy(max_segments=4, max_trunk_tokens=2000, min_rollover_savings_tokens=500)

    # Within bounds -> do not roll over.
    assert policy.rollover_decision(
        before_segments=3, before_tokens=1500, after_segments=1, after_tokens=1000
    ) == (False, None)

    # Hard segment bound exceeded: applies K0 with warning even if token/savings bounds are unmet.
    apply_seg, warning_seg = policy.rollover_decision(
        before_segments=5, before_tokens=2400, after_segments=1, after_tokens=2200
    )
    assert apply_seg is True
    assert warning_seg is not None
    assert "max_trunk_tokens" in warning_seg
    assert "min_rollover_savings_tokens" in warning_seg

    # Hard segment bound exceeded cleanly -> apply without warning.
    assert policy.rollover_decision(
        before_segments=5, before_tokens=2600, after_segments=1, after_tokens=1800
    ) == (True, None)

    # Token-only trigger where irreducible prefix yields no reduction -> skip cleanly.
    apply_same, reason_same = policy.rollover_decision(
        before_segments=2, before_tokens=2500, after_segments=1, after_tokens=2500
    )
    assert apply_same is False
    assert reason_same is not None and "did not reduce" in reason_same

    # Token-only trigger where K0 grows tokens -> skip cleanly.
    apply_grow, reason_grow = policy.rollover_decision(
        before_segments=2, before_tokens=2500, after_segments=1, after_tokens=2600
    )
    assert apply_grow is False
    assert reason_grow is not None and "did not reduce" in reason_grow

    # Token-only trigger where savings < min_rollover_savings_tokens -> skip cleanly.
    apply_low, reason_low = policy.rollover_decision(
        before_segments=2, before_tokens=2500, after_segments=1, after_tokens=2200
    )
    assert apply_low is False
    assert reason_low is not None and "min_rollover_savings_tokens" in reason_low

    # Token-only trigger with real savings but immutable prefix still > max_trunk_tokens.
    apply_partial, warning_partial = policy.rollover_decision(
        before_segments=2, before_tokens=3000, after_segments=1, after_tokens=2200
    )
    assert apply_partial is True
    assert warning_partial is not None and "max_trunk_tokens" in warning_partial

    # Token-only trigger restoring all bounds cleanly.
    assert policy.rollover_decision(
        before_segments=2, before_tokens=3000, after_segments=1, after_tokens=1500
    ) == (True, None)

    # Existing validate_rollover remains strict for direct callers.
    with pytest.raises(ValueError, match="minimum token saving"):
        policy.validate_rollover(
            before_segments=5, before_tokens=2400, after_segments=1, after_tokens=2000
        )


def test_should_fold_amortized_priority_and_break_even_semantics() -> None:
    # Forced always folds, even when finalized or remaining_turns == 0.
    assert should_fold_amortized(
        raw_tail_chars=0,
        raw_tail_tokens=0,
        threshold_chars=10_000,
        total_messages=2,
        max_messages=100,
        remaining_turns=0,
        finalized=True,
        force=True,
    ) == (True, "forced")

    # Hard capacity overrides finalized / remaining_turns <= 1.
    assert should_fold_amortized(
        raw_tail_chars=100,
        raw_tail_tokens=25,
        threshold_chars=10_000,
        total_messages=40,
        max_messages=40,
        remaining_turns=1,
        finalized=True,
    ) == (True, "hard_capacity")
    assert should_fold_amortized(
        raw_tail_chars=100,
        raw_tail_tokens=15_000,
        threshold_chars=10_000,
        total_messages=10,
        max_messages=40,
        remaining_turns=1,
        finalized=True,
        context_window=100_000,
        active_trunk_tokens=70_000,
    ) == (True, "hard_capacity")

    # Finalized or final turn skips non-capacity folds.
    assert should_fold_amortized(
        raw_tail_chars=50_000,
        raw_tail_tokens=12_500,
        threshold_chars=4_000,
        total_messages=10,
        max_messages=40,
        remaining_turns=1,
        finalized=False,
    ) == (False, "unamortizable_tail")
    assert should_fold_amortized(
        raw_tail_chars=50_000,
        raw_tail_tokens=12_500,
        threshold_chars=4_000,
        total_messages=10,
        max_messages=40,
        remaining_turns=8,
        finalized=True,
    ) == (False, "unamortizable_tail")

    # Below threshold does not fold.
    assert should_fold_amortized(
        raw_tail_chars=4_000,
        raw_tail_tokens=1_000,
        threshold_chars=4_000,
        total_messages=10,
        max_messages=40,
        remaining_turns=10,
        finalized=False,
    ) == (False, "below_threshold")

    # Above threshold with small savings and only 2 turns left does not amortize:
    # 2 * max(1, 700 - 600) = 200 <= 700.
    assert should_fold_amortized(
        raw_tail_chars=4_001,
        raw_tail_tokens=700,
        threshold_chars=4_000,
        total_messages=10,
        max_messages=40,
        remaining_turns=2,
        finalized=False,
    ) == (False, "unamortizable_tail")

    # Above threshold with sufficient remaining turns amortizes cleanly.
    assert should_fold_amortized(
        raw_tail_chars=12_000,
        raw_tail_tokens=3_000,
        threshold_chars=4_000,
        total_messages=10,
        max_messages=40,
        remaining_turns=3,
        finalized=False,
    ) == (True, "threshold")

    # Unknown remaining_turns (None) folds once threshold is exceeded.
    assert should_fold_amortized(
        raw_tail_chars=5_000,
        raw_tail_tokens=1_250,
        threshold_chars=4_000,
        total_messages=10,
        max_messages=40,
        remaining_turns=None,
        finalized=False,
    ) == (True, "threshold")


# ---------------------------------------------------------------------------
# 2. Pure Exhaustive CAST Lifecycle FSM
# ---------------------------------------------------------------------------


def test_cast_fsm_happy_path_k0_rollover_and_replay_determinism() -> None:
    events: list[CastEvent] = [
        InitContext(epoch=0, lineage=CastLineage.EXACT, redacted=True),
        StartFold(forced=False, reason="threshold"),
        SummarySucceeded(k0_rollover=False),
        StartFold(forced=False, reason="threshold"),
        SummarySucceeded(k0_rollover=True, lineage=CastLineage.SEMANTIC),
        ArmFinalization(reason="soft_cap"),
        ArmFinalization(reason="soft_cap_idempotent"),
        CloseContext(reason="finished"),
    ]

    def run_trace() -> tuple[CastState, list[tuple[CastEffect, ...]]]:
        state = CastState()
        trace_effects: list[tuple[CastEffect, ...]] = []
        for ev in events:
            state, effs = cast_step(state, ev)
            trace_effects.append(effs)
        return state, trace_effects

    final_a, effects_a = run_trace()
    final_b, effects_b = run_trace()
    assert final_a == final_b
    assert effects_a == effects_b
    assert final_a.phase is CastPhase.CLOSED
    assert final_a.epoch == 2
    assert final_a.lineage is CastLineage.SEMANTIC
    assert final_a.redacted is False
    assert final_a.finalization_armed is True
    assert final_a.transitions == len(events)
    assert effects_a[0] == ()
    assert effects_a[1] == (CastEffect(CastEffectKind.CALL_SUMMARY, reason="threshold"),)
    assert effects_a[2] == (CastEffect(CastEffectKind.COMMIT_EPOCH, k0_rollover=False),)
    assert effects_a[4] == (
        CastEffect(CastEffectKind.COMMIT_EPOCH, k0_rollover=True),
        CastEffect(CastEffectKind.ROTATE_CACHE_IDENTITY, k0_rollover=True),
    )
    assert effects_a[5] == (CastEffect(CastEffectKind.ARM_FINALIZATION, reason="soft_cap"),)
    assert effects_a[6] == ()
    assert effects_a[7] == (CastEffect(CastEffectKind.CLOSE, reason="finished"),)

    # CloseContext is idempotent once CLOSED.
    closed_again, eff_again = cast_step(final_a, CloseContext(reason="duplicate"))
    assert closed_again == final_a
    assert eff_again == ()


def test_cast_fsm_retries_deferrals_compaction_pause_and_forced_fold_laws() -> None:
    s0, _ = cast_step(CastState(), InitContext(epoch=1, lineage=CastLineage.EXACT))

    # Retryable error retries until max_summary_attempts, then defers.
    s1, e1 = cast_step(s0, StartFold(forced=False, reason="threshold"))
    assert s1.phase is CastPhase.SUMMARIZING and s1.summary_attempt == 1
    assert e1 == (CastEffect(CastEffectKind.CALL_SUMMARY, reason="threshold"),)

    s2, e2 = cast_step(s1, SummaryRetryableError(reason="bad json"), max_summary_attempts=2)
    assert s2.phase is CastPhase.SUMMARIZING and s2.summary_attempt == 2
    assert e2 == (CastEffect(CastEffectKind.RETRY_SUMMARY, reason="bad json"),)

    s3, e3 = cast_step(
        s2,
        SummaryRetryableError(reason="still bad"),
        max_deferrals=2,
        max_summary_attempts=2,
    )
    assert s3.phase is CastPhase.ACTIVE and s3.deferrals == 1 and s3.summary_attempt == 0
    assert e3 == (CastEffect(CastEffectKind.DEFER_COMPACTION, reason="still bad"),)

    # TurnBelowFoldThreshold resets deferrals back to 0.
    s4, e4 = cast_step(s3, TurnBelowFoldThreshold())
    assert s4.phase is CastPhase.ACTIVE and s4.deferrals == 0 and e4 == ()

    # Two consecutive deferrable errors hit PAUSED(COMPACTION); ResumePause resets deferrals.
    s5, _ = cast_step(s4, StartFold(forced=False))
    s6, e6 = cast_step(s5, SummaryDeferrableError(reason="timeout-1"), max_deferrals=2)
    assert s6.phase is CastPhase.ACTIVE and s6.deferrals == 1
    assert e6 == (CastEffect(CastEffectKind.DEFER_COMPACTION, reason="timeout-1"),)

    s7, _ = cast_step(s6, StartFold(forced=False))
    s8, e8 = cast_step(s7, SummaryDeferrableError(reason="timeout-2"), max_deferrals=2)
    assert s8.phase is CastPhase.PAUSED and s8.pause_reason is CastPauseReason.COMPACTION
    assert s8.deferrals == 2
    assert e8 == (CastEffect(CastEffectKind.PAUSE, reason="timeout-2"),)

    s9, e9 = cast_step(s8, ResumePause())
    assert s9.phase is CastPhase.ACTIVE and s9.deferrals == 0 and s9.pause_reason is None
    assert e9 == ()

    # at_message_cap pauses immediately on first deferrable error.
    s10, _ = cast_step(s9, StartFold(forced=False))
    s11, e11 = cast_step(
        s10,
        SummaryDeferrableError(reason="cap", at_message_cap=True),
        max_deferrals=5,
    )
    assert s11.phase is CastPhase.PAUSED and s11.pause_reason is CastPauseReason.COMPACTION
    assert e11 == (CastEffect(CastEffectKind.PAUSE, reason="cap"),)

    # Forced fold NEVER defers or pauses on SummaryDeferrableError; returns to ACTIVE with NONE.
    s12, _ = cast_step(s11, ResumePause())
    s13, _ = cast_step(s12, StartFold(forced=True, reason="pre_semantic"))
    assert s13.forced_fold is True
    s14, e14 = cast_step(
        s13,
        SummaryDeferrableError(reason="forced_failed", at_message_cap=True),
        max_deferrals=1,
    )
    assert s14.phase is CastPhase.ACTIVE
    assert s14.deferrals == 0
    assert s14.forced_fold is False
    assert e14 == (CastEffect(CastEffectKind.NONE, reason="forced_failed"),)

    # SummaryFatalError closes immediately.
    s15, _ = cast_step(s14, StartFold(forced=False))
    s16, e16 = cast_step(s15, SummaryFatalError(reason="hard_deadline"))
    assert s16.phase is CastPhase.CLOSED
    assert e16 == (CastEffect(CastEffectKind.CLOSE, reason="hard_deadline"),)


def test_cast_fsm_exhaustive_phase_event_matrix() -> None:
    sample_events: tuple[CastEvent, ...] = (
        InitContext(),
        StartFold(),
        SummarySucceeded(),
        SummaryRetryableError(),
        SummaryDeferrableError(),
        SummaryFatalError(),
        TurnBelowFoldThreshold(),
        ArmFinalization(),
        BudgetExceeded(pause_reason=CastPauseReason.WALL_CLOCK),
        DelegateSuspended(),
        ResumePause(),
        CloseContext(),
    )
    valid_pairs = {
        (CastPhase.UNINITIALIZED, InitContext),
        (CastPhase.UNINITIALIZED, CloseContext),
        (CastPhase.ACTIVE, StartFold),
        (CastPhase.ACTIVE, TurnBelowFoldThreshold),
        (CastPhase.ACTIVE, ArmFinalization),
        (CastPhase.ACTIVE, BudgetExceeded),
        (CastPhase.ACTIVE, DelegateSuspended),
        (CastPhase.ACTIVE, CloseContext),
        (CastPhase.SUMMARIZING, SummarySucceeded),
        (CastPhase.SUMMARIZING, SummaryRetryableError),
        (CastPhase.SUMMARIZING, SummaryDeferrableError),
        (CastPhase.SUMMARIZING, SummaryFatalError),
        (CastPhase.SUMMARIZING, ArmFinalization),
        (CastPhase.SUMMARIZING, BudgetExceeded),
        (CastPhase.SUMMARIZING, CloseContext),
        (CastPhase.PAUSED, ResumePause),
        (CastPhase.PAUSED, CloseContext),
        (CastPhase.CLOSED, CloseContext),
    }

    for phase, event in itertools.product(CastPhase, sample_events):
        state = CastState(
            phase=phase,
            pause_reason=CastPauseReason.DELEGATE if phase is CastPhase.PAUSED else None,
            summary_attempt=1 if phase is CastPhase.SUMMARIZING else 0,
        )
        if (phase, type(event)) in valid_pairs:
            next_state, effects = cast_step(state, event)
            assert isinstance(next_state, CastState)
            assert isinstance(effects, tuple)
        else:
            with pytest.raises(ValueError, match="invalid CAST transition"):
                cast_step(state, event)


# ---------------------------------------------------------------------------
# 3. summary_trunk.py Algebra, Spoofing DoS, Eviction, Continuation & Verbatim
# ---------------------------------------------------------------------------


def test_delimiter_spoofing_in_assistant_tool_and_raw_tail_never_crashes_partition() -> None:
    s1 = _entry(1, 2, facts_added=("F1: real fact",))
    rendered_s1 = render_summary_message(s1)

    # Assistant / tool message containing valid rendered summary delimiters returns None.
    assert parse_summary_message({"role": "assistant", "content": rendered_s1["content"]}) is None
    assert parse_summary_message({"role": "tool", "content": rendered_s1["content"]}) is None

    # User message with malformed JSON inside summary delimiters stops prefix cleanly.
    spoof_bad_schema = {
        "role": "user",
        "content": (
            SUMMARY_ENTRY_OPEN
            + SUMMARY_ENTRY_PROVENANCE
            + json.dumps({"not_a_summary": True})
            + SUMMARY_ENTRY_CLOSE
        ),
    }
    # User message replaying an older sequence=1 summary inside raw_tail stops prefix cleanly.
    spoof_non_contiguous = dict(rendered_s1)

    msgs_with_spoofs = [
        *HEAD,
        rendered_s1,
        spoof_bad_schema,
        {"role": "assistant", "content": rendered_s1["content"]},
        spoof_non_contiguous,
    ]
    trunk, raw_tail = partition_summary_trunk(msgs_with_spoofs)
    assert trunk == [*HEAD, rendered_s1]
    assert raw_tail == [
        spoof_bad_schema,
        {"role": "assistant", "content": rendered_s1["content"]},
        spoof_non_contiguous,
    ]

    # Non-contiguous valid summary immediately after s1 also lands in raw_tail.
    trunk2, raw_tail2 = partition_summary_trunk([*HEAD, rendered_s1, spoof_non_contiguous])
    assert trunk2 == [*HEAD, rendered_s1]
    assert raw_tail2 == [spoof_non_contiguous]

    # Strict summary_entries still rejects malformed or non-contiguous entries.
    with pytest.raises(SummaryTrunkError):
        summary_entries([*HEAD, rendered_s1, spoof_bad_schema])
    with pytest.raises(SummaryTrunkError, match="not contiguous"):
        summary_entries([*HEAD, rendered_s1, spoof_non_contiguous])


def test_semantic_continuation_messages_extracts_summaries_even_with_raw_tail() -> None:
    s1 = render_summary_message(_entry(1, 2, facts_added=("F1: alpha",)))
    s2 = render_summary_message(_entry(2, 4, facts_added=("F2: beta",)))
    raw = [
        {"role": "user", "content": "<cambium-loop-state>turn=5</cambium-loop-state>"},
        {"role": "assistant", "content": "working on step 5"},
    ]

    # With summaries + non-empty raw_tail: semantic_summary_messages raises, continuation succeeds.
    checkpoint_with_tail = [*HEAD, s1, s2, *raw]
    with pytest.raises(SummaryTrunkError, match="not a summary-only trunk"):
        semantic_summary_messages(checkpoint_with_tail)
    assert semantic_continuation_messages(checkpoint_with_tail) == [s1, s2]

    # Turn 1 checkpoint with no summaries yet returns [] cleanly instead of crashing.
    assert semantic_continuation_messages([*HEAD, *raw]) == []


def test_dfov_normalization_non_colliding_paths_stripping_and_next_labels() -> None:
    trunk = list(HEAD)
    raw1 = [{"role": "user", "content": "turn 1 output"}]
    req1, exp1 = build_summary_request(trunk, raw1, through_turn=1)
    ctrl1 = json.loads(
        req1["messages"][-1]["content"]
        .removeprefix(SUMMARY_CONTROL_OPEN)
        .removesuffix(SUMMARY_CONTROL_CLOSE)
    )
    assert ctrl1["next_labels"] == "D=D1, F=F1, O=O1, V=V1"

    e1 = parse_summary_response(
        json.dumps(
            {
                "objective": "audit files",
                "outcome": "checked v1 files",
                "decisions_added": ["  [d01]: use strict parser  ", "   "],
                "facts_added": ["  f001: old value  ", "F2: keep me"],
                "files_and_symbols_changed": ["  V1/a.py  ", "V1/b.py"],
                "relevant_failed_approaches": ["F1: tried hack A", "F1: tried hack B"],
                "open_items": ["O03: inspect cache"],
                "verification_results": ["v02_pytest: passed on base"],
            }
        ),
        exp1,
    )
    assert e1.decisions_added == ("[d01]: use strict parser",)
    assert e1.files_and_symbols_changed == ("V1/a.py", "V1/b.py")
    trunk = append_summary_entry(trunk, e1)

    # Next summary request advertises next non-colliding D/F/O/V labels.
    raw2 = [{"role": "user", "content": "turn 2 output"}]
    req2, exp2 = build_summary_request(trunk, raw2, through_turn=2)
    ctrl2 = json.loads(
        req2["messages"][-1]["content"]
        .removeprefix(SUMMARY_CONTROL_OPEN)
        .removesuffix(SUMMARY_CONTROL_CLOSE)
    )
    assert ctrl2["next_labels"] == "D=D2, F=F3, O=O4, V=V3"

    # Case/zero/bracket/underscore variants invalidate cleanly.
    e2 = parse_summary_response(
        json.dumps(
            {
                "objective": "audit files",
                "outcome": "updated labels",
                "decisions_superseded": ["D1"],
                "decisions_added": ["D2: new parser"],
                "facts_invalidated": ["[F1]"],
                "open_items_resolved": ["o3"],
                "verification_invalidated": ["V2"],
            }
        ),
        exp2,
    )
    trunk = append_summary_entry(trunk, e2)
    rolled, projection, _ = rollover_summary_trunk(trunk)
    assert projection.decisions == ("D2: new parser",)
    assert projection.facts == ("F2: keep me",)
    assert projection.open_work == ()
    assert projection.verification_state == ()
    # Non-invalidated fields MUST NOT collide on V1/a.py vs V1/b.py or F1: prefixes.
    assert projection.files_and_symbols_changed == ("V1/a.py", "V1/b.py")
    assert projection.constraints == ("F1: tried hack A", "F1: tried hack B")

    # Post-K0 summary request preserves high-water marks so S1' never collides with K0's labels.
    req3, _ = build_summary_request(rolled, [{"role": "user", "content": "turn 3"}], through_turn=3)
    ctrl3 = json.loads(
        req3["messages"][-1]["content"]
        .removeprefix(SUMMARY_CONTROL_OPEN)
        .removesuffix(SUMMARY_CONTROL_CLOSE)
    )
    assert ctrl3["next_labels"] == "D=D3, F=F3, O=O1, V=V1"


def test_k0_eviction_keeps_newest_items_and_fit_loss_notes_converge_to_exact_count() -> None:
    # Build entries whose combined K0 exceeds SUMMARY_MAX_ENTRY_BYTES (24 KB),
    # forcing _fit_entry_size(prefer_newest=True) to evict older items and converge loss notes.
    entries: list[SummaryEntry] = []
    for seq in range(1, 25):
        payload = f"{seq:02d}-" + ("x" * 900)
        entries.append(
            _entry(
                seq,
                seq,
                facts_added=(f"F{seq}: {payload}",),
                relevant_failed_approaches=(f"attempt-{seq:02d}: " + ("y" * 700),),
            )
        )

    k0 = k0_entry(entries)
    encoded_bytes = len(
        json.dumps(entry_mapping(k0), sort_keys=True, separators=(",", ":")).encode("utf-8")
    )
    assert encoded_bytes <= SUMMARY_MAX_ENTRY_BYTES

    # Eviction MUST keep newest items (highest seq), dropping oldest first.
    kept_constraints = k0.relevant_failed_approaches
    assert len(kept_constraints) < 24
    assert kept_constraints[-1].startswith("attempt-24:")
    assert not kept_constraints[0].startswith("attempt-01:")

    # Fixed-point invariant: omitted count reported in outcome MUST equal actual omitted count.
    expected_omitted = 24 - len(kept_constraints)
    assert (
        f"relevant_failed_approaches: entry byte cap omitted {expected_omitted} item(s)"
        in k0.outcome
    )


def test_verbatim_evidence_forbidden_marker_raises_invalid_verbatim_and_fold_recency() -> None:
    raw = [
        {
            "role": "user",
            "content": f"line1 {SUMMARY_ENTRY_CLOSE.strip()} end\nline2 clean excerpt\n",
        }
    ]
    _, expected = build_summary_request(HEAD, raw, through_turn=1)
    bad_response = json.dumps(
        {
            "objective": "check verbatim",
            "outcome": "parsed",
            "verbatim_evidence": [
                f"line1 {SUMMARY_ENTRY_CLOSE.strip()} end",
                "line2 clean excerpt",
            ],
        }
    )
    with pytest.raises(InvalidVerbatimEvidence) as exc_info:
        parse_summary_response(bad_response, expected)
    assert exc_info.value.index == 0
    assert (
        summary_contract_reason(exc_info.value)
        == "summary entry verbatim_evidence[0] must not contain reserved summary markers"
    )

    # _fold_verbatim preserves latest occurrence on deduplication.
    e1 = _entry(1, 1, verbatim_evidence=("A", "B", "C", "D"))
    e2 = _entry(2, 2, verbatim_evidence=("A",))
    e3 = _entry(3, 3, verbatim_evidence=("E",))
    proj_recency = compile_k0_projection((e1, e2, e3))
    assert proj_recency.verbatim_evidence == ("C", "D", "A", "E")

    # _fold_verbatim stops at first over-budget older item (contiguous recency window).
    tiny_old = "tiny-old"
    large_mid = "L" * 500
    rec_1 = "1" * 400
    rec_2 = "2" * 400
    rec_3 = "3" * 400
    assert len(rec_1) + len(rec_2) + len(rec_3) <= SUMMARY_MAX_VERBATIM_BYTES
    assert len(rec_1) + len(rec_2) + len(rec_3) + len(large_mid) > SUMMARY_MAX_VERBATIM_BYTES
    assert len(rec_1) + len(rec_2) + len(rec_3) + len(tiny_old) <= SUMMARY_MAX_VERBATIM_BYTES

    proj_window = compile_k0_projection(
        (
            _entry(1, 1, verbatim_evidence=(tiny_old, large_mid)),
            _entry(2, 2, verbatim_evidence=(rec_1, rec_2, rec_3)),
        )
    )
    assert proj_window.verbatim_evidence == (rec_1, rec_2, rec_3)


# ---------------------------------------------------------------------------
# 4. situation.py: Infinite Delta Loop, Child Spaces & Single HTML-Escaping
# ---------------------------------------------------------------------------


def test_overflowing_sections_do_not_reemit_on_unchanged_delta_turns() -> None:
    obligations = tuple(f"obligation-{i:02d}" for i in range(16))
    constraints = tuple(f"constraint-{i:02d}" for i in range(16))
    scopes = tuple(f"src/mod_{i:02d}.py" for i in range(16))
    verifications = tuple(f"check-{i:02d}: passed" for i in range(16))

    state1 = _branch_state(
        watermark=1,
        constraints=constraints,
        writable_scope=scopes,
        open_obligations=obligations,
        verifications=verifications,
        remaining_turns=10,
    )
    epoch_frame = render_epoch_situation_frame(state1)
    assert "[truncated MISSION;" in epoch_frame
    assert "[truncated AUTHORITY;" in epoch_frame
    assert "[truncated ACCEPTED;" in epoch_frame
    assert "[truncated OPEN;" in epoch_frame

    messages = [_loop_message(epoch_frame, turn=1)]
    snap1 = extract_epoch_snapshot(messages, branch_id="root", context_epoch=0)
    assert snap1 is not None

    # Turn 2: unchanged overflowing sections MUST NOT be re-emitted.
    state2 = replace(
        state1,
        source_watermark=2,
        resources=replace(state1.resources, remaining_turns=9),
    )
    delta2 = render_delta_situation_frame(state2, snap1)
    assert "MISSION" not in delta2
    assert "AUTHORITY" not in delta2
    assert "ACCEPTED" not in delta2
    assert "OPEN" not in delta2

    messages.append(_loop_message(delta2, turn=2))
    snap2 = extract_epoch_snapshot(messages, branch_id="root", context_epoch=0)
    assert snap2 == snap1

    # Turn 3: still unchanged -> still omitted.
    state3 = replace(
        state2,
        source_watermark=3,
        resources=replace(state2.resources, remaining_turns=8),
    )
    delta3 = render_delta_situation_frame(state3, snap2)
    assert "MISSION" not in delta3
    assert "AUTHORITY" not in delta3
    assert "ACCEPTED" not in delta3
    assert "OPEN" not in delta3

    # Turn 4: visible item in OPEN changes -> OPEN IS emitted (with truncation marker preserved).
    state4 = replace(
        state3,
        source_watermark=4,
        control=replace(
            state3.control,
            open_obligations=("obligation-00-updated", *obligations[1:]),
        ),
    )
    delta4 = render_delta_situation_frame(state4, snap2)
    assert "OPEN" in delta4
    assert "obligation-00-updated" in delta4
    assert "[truncated OPEN;" in delta4
    assert "MISSION" not in delta4
    assert "AUTHORITY" not in delta4
    assert "ACCEPTED" not in delta4

    # Turn 5: after applying Turn 4 delta, unchanged OPEN stops re-emitting again.
    messages.append(_loop_message(delta4, turn=4))
    snap4 = extract_epoch_snapshot(messages, branch_id="root", context_epoch=0)
    assert snap4 is not None
    state5 = replace(state4, source_watermark=5)
    delta5 = render_delta_situation_frame(state5, snap4)
    assert "OPEN" not in delta5

    # Tight byte cap (truncating by bytes rather than item count) also avoids re-emission loops.
    tight = SituationFrameLimits(max_frame_bytes=2000, max_section_bytes=260, max_section_items=12)
    byte_state = _branch_state(
        open_obligations=("a" * 120, "b" * 120, "c" * 120),
        watermark=1,
    )
    byte_epoch = render_epoch_situation_frame(byte_state, tight)
    assert "[truncated OPEN;" in byte_epoch
    byte_snap = extract_epoch_snapshot(
        [_loop_message(byte_epoch)], branch_id="root", context_epoch=0
    )
    assert byte_snap is not None
    byte_delta = render_delta_situation_frame(
        replace(byte_state, source_watermark=2), byte_snap, tight
    )
    assert "OPEN" not in byte_delta


def test_children_with_spaces_in_branch_id_never_collide() -> None:
    child_one = Child(
        branch_id="child one",
        admission_index=0,
        lifecycle=Lifecycle.ACTIVE,
        context_mode="semantic",
        placement="spread",
        artifact_status="pending",
        provider="codex",
        model="gpt-5",
    )
    child_two = Child(
        branch_id="child two",
        admission_index=1,
        lifecycle=Lifecycle.ACTIVE,
        context_mode="semantic",
        placement="spread",
        artifact_status="pending",
        provider="codex",
        model="gpt-5",
    )
    state1 = _branch_state(watermark=1, children=(child_one, child_two))
    epoch_frame = render_epoch_situation_frame(state1)
    messages = [_loop_message(epoch_frame, turn=1)]
    snap1 = extract_epoch_snapshot(messages, branch_id="root", context_epoch=0)
    assert snap1 == snapshot_from_state(state1)
    assert snap1 is not None and len(snap1.children_rows) == 2

    # Update only "child two"; "child one" must stay untouched and NOT be overwritten.
    child_two_done = replace(
        child_two,
        lifecycle=Lifecycle.SUCCEEDED,
        result=ResultEnvelope(status="succeeded"),
    )
    state2 = _branch_state(watermark=2, children=(child_one, child_two_done))
    delta2 = render_delta_situation_frame(state2, snap1)
    assert "branch_id=child two lifecycle=succeeded" in delta2
    assert "branch_id=child one" not in delta2

    messages.append(_loop_message(delta2, turn=2))
    snap2 = extract_epoch_snapshot(messages, branch_id="root", context_epoch=0)
    assert snap2 is not None
    assert len(snap2.children_rows) == 2
    assert any("branch_id=child one lifecycle=active" in row for row in snap2.children_rows)
    assert any("branch_id=child two lifecycle=succeeded" in row for row in snap2.children_rows)


def test_situation_tag_attributes_escape_once_and_round_trip() -> None:
    for special_id in ("a&b", 'a"b<c>&d'):
        state = _branch_state(branch_id=special_id, epoch=2)
        full = render_situation_frame(state)
        epoch = render_epoch_situation_frame(state)
        for frame in (full, epoch):
            header = frame.splitlines()[0]
            assert "&amp;amp;" not in header
            if special_id == "a&b":
                assert 'branch_id="a&amp;b"' in header
            else:
                assert 'branch_id="a&quot;b&lt;c&gt;&amp;d"' in header

        msgs = [_loop_message(epoch)]
        snap = extract_epoch_snapshot(msgs, branch_id=special_id, context_epoch=2)
        assert snap == snapshot_from_state(state)
        delta = render_delta_situation_frame(replace(state, source_watermark=2), snap)
        assert "&amp;amp;" not in delta.splitlines()[0]
        assert "AUTHORITY" not in delta
        assert "ACCEPTED" not in delta
