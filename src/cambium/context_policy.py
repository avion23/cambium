"""Typed policy for bounded CAST semantic projections.

The policy is intentionally provider-neutral. It decides only whether an active
semantic trunk has exceeded a declared resource bound and whether a deterministic
K0 projection restored that bound. Provider cache TTLs, prices, and transport
capabilities belong to provider configuration, not to this module.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, replace
from enum import StrEnum
from typing import Any, assert_never

DEFAULT_MAX_SEGMENTS = 16
_HARD_CAPACITY_WINDOW_PERCENT = 85
_ESTIMATED_SUMMARY_CAP_TOKENS = 600


def _non_negative_int(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{name} must be a non-negative integer")
    return value


def _positive_int(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"{name} must be a positive integer")
    return value


@dataclass(frozen=True, slots=True)
class CastPolicy:
    """Hard bounds for one active CAST trunk.

    Bounds are inclusive: rollover becomes due only after a value exceeds its
    configured maximum. Zero disables that dimension. ``max_segments`` is
    enabled by default because an unbounded append-only projection eventually
    recreates the long-context problem CAST is intended to avoid.
    """

    max_segments: int = DEFAULT_MAX_SEGMENTS
    max_trunk_tokens: int = 0
    min_rollover_savings_tokens: int = 0

    def __post_init__(self) -> None:
        for name in (
            "max_segments",
            "max_trunk_tokens",
            "min_rollover_savings_tokens",
        ):
            object.__setattr__(self, name, _non_negative_int(getattr(self, name), name))

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> CastPolicy:
        allowed = {
            "max_segments",
            "max_trunk_tokens",
            "min_rollover_savings_tokens",
        }
        unknown = sorted(set(value) - allowed)
        if unknown:
            raise ValueError(f"unknown CAST policy field(s): {unknown}")
        return cls(**dict(value))

    def rollover_due(self, segment_count: int, active_trunk_tokens: int) -> bool:
        segments = _non_negative_int(segment_count, "segment_count")
        tokens = _non_negative_int(active_trunk_tokens, "active_trunk_tokens")
        return bool(
            (self.max_segments and segments > self.max_segments)
            or (self.max_trunk_tokens and tokens > self.max_trunk_tokens)
        )

    def validate_rollover(
        self,
        *,
        before_segments: int,
        before_tokens: int,
        after_segments: int,
        after_tokens: int,
    ) -> None:
        """Fail closed unless a due rollover restores every hard bound."""
        before_segment_count = _non_negative_int(before_segments, "before_segments")
        before_token_count = _non_negative_int(before_tokens, "before_tokens")
        after_segment_count = _non_negative_int(after_segments, "after_segments")
        after_token_count = _non_negative_int(after_tokens, "after_tokens")
        if not self.rollover_due(before_segment_count, before_token_count):
            raise ValueError("CAST rollover was requested while the trunk was within policy")
        if self.rollover_due(after_segment_count, after_token_count):
            raise ValueError("CAST K0 rollover did not restore the configured trunk bounds")
        if (
            self.min_rollover_savings_tokens
            and before_token_count - after_token_count < self.min_rollover_savings_tokens
        ):
            raise ValueError("CAST K0 rollover did not meet the minimum token saving")

    def rollover_decision(
        self,
        *,
        before_segments: int,
        before_tokens: int,
        after_segments: int,
        after_tokens: int,
    ) -> tuple[bool, str | None]:
        """Decide whether to apply K0 rollover without crashing on irreducible bounds.

        Returns ``(should_apply, warning_reason)``. Hard segment overflow always
        applies K0 (warning if token bounds or minimum savings were unmet). A
        rollover triggered solely by ``max_trunk_tokens`` is skipped when K0
        does not reduce tokens or fails ``min_rollover_savings_tokens``.
        """
        before_segment_count = _non_negative_int(before_segments, "before_segments")
        before_token_count = _non_negative_int(before_tokens, "before_tokens")
        after_segment_count = _non_negative_int(after_segments, "after_segments")
        after_token_count = _non_negative_int(after_tokens, "after_tokens")

        segments_exceeded = bool(self.max_segments and before_segment_count > self.max_segments)
        tokens_exceeded = bool(self.max_trunk_tokens and before_token_count > self.max_trunk_tokens)
        if not segments_exceeded and not tokens_exceeded:
            return False, None

        after_segments_exceeded = bool(
            self.max_segments and after_segment_count > self.max_segments
        )
        after_tokens_exceeded = bool(
            self.max_trunk_tokens and after_token_count > self.max_trunk_tokens
        )
        savings = before_token_count - after_token_count
        savings_unmet = bool(
            self.min_rollover_savings_tokens and savings < self.min_rollover_savings_tokens
        )

        if segments_exceeded:
            warnings: list[str] = []
            if after_segments_exceeded:
                warnings.append("after_segments still exceeds max_segments")
            if after_tokens_exceeded:
                warnings.append("max_trunk_tokens remains exceeded after K0 rollover")
            if savings_unmet:
                warnings.append(
                    f"token savings ({savings}) below min_rollover_savings_tokens "
                    f"({self.min_rollover_savings_tokens})"
                )
            return True, "; ".join(warnings) if warnings else None

        if after_segments_exceeded:
            return False, "CAST K0 rollover would exceed max_segments"
        if after_token_count >= before_token_count:
            return (
                False,
                f"CAST K0 rollover did not reduce trunk tokens "
                f"({before_token_count} -> {after_token_count})",
            )
        if savings_unmet:
            return (
                False,
                f"CAST K0 rollover token savings ({savings}) below "
                f"min_rollover_savings_tokens ({self.min_rollover_savings_tokens})",
            )
        if after_tokens_exceeded:
            return True, "CAST K0 rollover reduced tokens but max_trunk_tokens remains exceeded"
        return True, None


def should_fold_amortized(
    *,
    raw_tail_chars: int,
    raw_tail_tokens: int,
    threshold_chars: int,
    total_messages: int,
    max_messages: int,
    remaining_turns: int | None,
    finalized: bool,
    context_window: int | None = None,
    active_trunk_tokens: int = 0,
    force: bool = False,
) -> tuple[bool, str]:
    """Cost-aware compaction gate: fold only when forced, near capacity, or amortizable."""
    tail_chars = _non_negative_int(raw_tail_chars, "raw_tail_chars")
    tail_tokens = _non_negative_int(raw_tail_tokens, "raw_tail_tokens")
    char_limit = _non_negative_int(threshold_chars, "threshold_chars")
    msg_count = _non_negative_int(total_messages, "total_messages")
    msg_cap = _non_negative_int(max_messages, "max_messages")
    trunk_tokens = _non_negative_int(active_trunk_tokens, "active_trunk_tokens")
    if remaining_turns is not None:
        remaining_turns = _non_negative_int(remaining_turns, "remaining_turns")
    if context_window is not None:
        _non_negative_int(context_window, "context_window")

    if force:
        return True, "forced"
    at_message_cap = msg_cap > 0 and msg_count >= msg_cap
    at_context_cap = (
        context_window is not None
        and context_window > 0
        and (trunk_tokens + tail_tokens) * 100 >= context_window * _HARD_CAPACITY_WINDOW_PERCENT
    )
    if at_message_cap or at_context_cap:
        return True, "hard_capacity"
    if finalized or (remaining_turns is not None and remaining_turns <= 1):
        return False, "unamortizable_tail"
    if tail_chars <= char_limit:
        return False, "below_threshold"
    if remaining_turns is None:
        return True, "threshold"
    effective_cap = min(_ESTIMATED_SUMMARY_CAP_TOKENS, max(0, char_limit // 8))
    per_turn_savings = max(0, tail_tokens - effective_cap)
    if remaining_turns * per_turn_savings > tail_tokens:
        return True, "threshold"
    return False, "unamortizable_tail"


class CastPhase(StrEnum):
    """Explicit lifecycle phase of one CAST context trunk."""

    UNINITIALIZED = "uninitialized"
    ACTIVE = "active"
    SUMMARIZING = "summarizing"
    PAUSED = "paused"
    CLOSED = "closed"


class CastLineage(StrEnum):
    """Prefix continuity mode of an active CAST context."""

    FRESH = "fresh"
    EXACT = "exact"
    SEMANTIC = "semantic"


class CastPauseReason(StrEnum):
    """Why a CAST lifecycle transitioned to ``PAUSED``."""

    COMPACTION = "compaction"
    TURN_LIMIT = "turn_limit"
    TOKEN_BUDGET = "token_budget"
    WALL_CLOCK = "wall_clock"
    DELEGATE = "delegate"


class CastEffectKind(StrEnum):
    """Pure side-effect intent emitted by :func:`cast_step`."""

    NONE = "none"
    CALL_SUMMARY = "call_summary"
    RETRY_SUMMARY = "retry_summary"
    COMMIT_EPOCH = "commit_epoch"
    ROTATE_CACHE_IDENTITY = "rotate_cache_identity"
    DEFER_COMPACTION = "defer_compaction"
    PAUSE = "pause"
    ARM_FINALIZATION = "arm_finalization"
    CLOSE = "close"


@dataclass(frozen=True, slots=True)
class CastState:
    """Replay-deterministic state of one CAST context lifecycle."""

    phase: CastPhase = CastPhase.UNINITIALIZED
    epoch: int = 0
    lineage: CastLineage = CastLineage.FRESH
    deferrals: int = 0
    summary_attempt: int = 0
    forced_fold: bool = False
    finalization_armed: bool = False
    redacted: bool = False
    pause_reason: CastPauseReason | None = None
    transitions: int = 0
    last_event: str = ""

    def __post_init__(self) -> None:
        for name in ("epoch", "deferrals", "summary_attempt", "transitions"):
            object.__setattr__(self, name, _non_negative_int(getattr(self, name), name))
        if self.phase is CastPhase.SUMMARIZING and self.summary_attempt < 1:
            raise ValueError("CastState in SUMMARIZING phase requires summary_attempt >= 1")
        if self.phase is CastPhase.PAUSED and self.pause_reason is None:
            raise ValueError("CastState in PAUSED phase requires pause_reason")


@dataclass(frozen=True, slots=True)
class CastEffect:
    """One pure effect command emitted by :func:`cast_step`."""

    kind: CastEffectKind
    reason: str = ""
    k0_rollover: bool = False


@dataclass(frozen=True, slots=True)
class InitContext:
    """Initialize a fresh, exact, or semantic CAST context."""

    epoch: int = 0
    lineage: CastLineage = CastLineage.FRESH
    redacted: bool = False

    def __post_init__(self) -> None:
        object.__setattr__(self, "epoch", _non_negative_int(self.epoch, "epoch"))


@dataclass(frozen=True, slots=True)
class StartFold:
    """Begin summarizing the raw working tail into a new semantic epoch."""

    forced: bool = False
    reason: str = ""


@dataclass(frozen=True, slots=True)
class SummarySucceeded:
    """Summary call produced a validated ``SummaryEntry`` (optionally triggering K0)."""

    k0_rollover: bool = False
    redacted: bool = False
    lineage: CastLineage | None = None


@dataclass(frozen=True, slots=True)
class SummaryRetryableError:
    """Summary call hit a retryable contract/transport error."""

    reason: str = ""
    at_message_cap: bool = False


@dataclass(frozen=True, slots=True)
class SummaryDeferrableError:
    """Summary call failed in a way that may be deferred when not forced or at cap."""

    reason: str = ""
    at_message_cap: bool = False


@dataclass(frozen=True, slots=True)
class SummaryFatalError:
    """Summary call hit an unrecoverable failure."""

    reason: str = ""


@dataclass(frozen=True, slots=True)
class TurnBelowFoldThreshold:
    """Active turn remained below the fold threshold, resetting compaction deferrals."""

    reason: str = ""


@dataclass(frozen=True, slots=True)
class ArmFinalization:
    """Mark the context as armed for final synthesis."""

    reason: str = ""


_BUDGET_PAUSE_REASONS = frozenset(
    {
        CastPauseReason.TURN_LIMIT,
        CastPauseReason.TOKEN_BUDGET,
        CastPauseReason.WALL_CLOCK,
    }
)


@dataclass(frozen=True, slots=True)
class BudgetExceeded:
    """Suspend execution due to turn, token, or wall-clock budget limits."""

    pause_reason: CastPauseReason = CastPauseReason.TOKEN_BUDGET
    reason: str = ""

    def __post_init__(self) -> None:
        if self.pause_reason not in _BUDGET_PAUSE_REASONS:
            raise ValueError(
                "BudgetExceeded pause_reason must be one of: turn_limit, token_budget, wall_clock"
            )


@dataclass(frozen=True, slots=True)
class DelegateSuspended:
    """Suspend parent context while waiting on delegated child branches."""

    reason: str = ""


@dataclass(frozen=True, slots=True)
class ResumePause:
    """Resume a paused CAST context back into ``ACTIVE``."""

    epoch: int | None = None
    lineage: CastLineage | None = None
    reason: str = ""

    def __post_init__(self) -> None:
        if self.epoch is not None:
            object.__setattr__(self, "epoch", _non_negative_int(self.epoch, "epoch"))


@dataclass(frozen=True, slots=True)
class CloseContext:
    """Terminate the CAST lifecycle cleanly."""

    reason: str = ""


CastEvent = (
    InitContext
    | StartFold
    | SummarySucceeded
    | SummaryRetryableError
    | SummaryDeferrableError
    | SummaryFatalError
    | TurnBelowFoldThreshold
    | ArmFinalization
    | BudgetExceeded
    | DelegateSuspended
    | ResumePause
    | CloseContext
)


def _advance(state: CastState, event: CastEvent, **changes: Any) -> CastState:
    return replace(
        state,
        transitions=state.transitions + 1,
        last_event=type(event).__name__,
        **changes,
    )


def _invalid_transition(state: CastState, event: CastEvent) -> ValueError:
    return ValueError(f"invalid CAST transition: {type(event).__name__} in {state.phase.value}")


def _defer_or_pause_summary(
    state: CastState,
    event: SummaryRetryableError | SummaryDeferrableError,
    *,
    max_deferrals: int,
) -> tuple[CastState, tuple[CastEffect, ...]]:
    if state.forced_fold:
        return (
            _advance(state, event, phase=CastPhase.ACTIVE, summary_attempt=0, forced_fold=False),
            (CastEffect(CastEffectKind.NONE, reason=event.reason or "forced_fold_failed"),),
        )
    next_deferrals = state.deferrals + 1
    if next_deferrals >= max_deferrals or event.at_message_cap:
        return (
            _advance(
                state,
                event,
                phase=CastPhase.PAUSED,
                deferrals=next_deferrals,
                summary_attempt=0,
                forced_fold=False,
                pause_reason=CastPauseReason.COMPACTION,
            ),
            (
                CastEffect(
                    CastEffectKind.PAUSE,
                    reason=event.reason or CastPauseReason.COMPACTION.value,
                ),
            ),
        )
    return (
        _advance(
            state,
            event,
            phase=CastPhase.ACTIVE,
            deferrals=next_deferrals,
            summary_attempt=0,
            forced_fold=False,
        ),
        (CastEffect(CastEffectKind.DEFER_COMPACTION, reason=event.reason),),
    )


def _step_uninitialized(
    state: CastState, event: CastEvent
) -> tuple[CastState, tuple[CastEffect, ...]]:
    match event:
        case InitContext():
            return (
                _advance(
                    state,
                    event,
                    phase=CastPhase.ACTIVE,
                    epoch=event.epoch,
                    lineage=event.lineage,
                    redacted=event.redacted,
                    deferrals=0,
                    summary_attempt=0,
                    forced_fold=False,
                    finalization_armed=False,
                    pause_reason=None,
                ),
                (),
            )
        case CloseContext():
            return (
                _advance(state, event, phase=CastPhase.CLOSED, pause_reason=None),
                (CastEffect(CastEffectKind.CLOSE, reason=event.reason),),
            )
        case (
            StartFold()
            | SummarySucceeded()
            | SummaryRetryableError()
            | SummaryDeferrableError()
            | SummaryFatalError()
            | TurnBelowFoldThreshold()
            | ArmFinalization()
            | BudgetExceeded()
            | DelegateSuspended()
            | ResumePause()
        ):
            raise _invalid_transition(state, event)
        case unreachable:
            assert_never(unreachable)


def _step_active(state: CastState, event: CastEvent) -> tuple[CastState, tuple[CastEffect, ...]]:
    match event:
        case StartFold():
            return (
                _advance(
                    state,
                    event,
                    phase=CastPhase.SUMMARIZING,
                    forced_fold=event.forced,
                    summary_attempt=1,
                    pause_reason=None,
                ),
                (CastEffect(CastEffectKind.CALL_SUMMARY, reason=event.reason),),
            )
        case TurnBelowFoldThreshold():
            return _advance(state, event, deferrals=0), ()
        case ArmFinalization():
            effects = (
                ()
                if state.finalization_armed
                else (CastEffect(CastEffectKind.ARM_FINALIZATION, reason=event.reason),)
            )
            return _advance(state, event, finalization_armed=True), effects
        case BudgetExceeded():
            return (
                _advance(
                    state,
                    event,
                    phase=CastPhase.PAUSED,
                    pause_reason=event.pause_reason,
                    summary_attempt=0,
                    forced_fold=False,
                ),
                (
                    CastEffect(
                        CastEffectKind.PAUSE,
                        reason=event.reason or event.pause_reason.value,
                    ),
                ),
            )
        case DelegateSuspended():
            return (
                _advance(
                    state,
                    event,
                    phase=CastPhase.PAUSED,
                    pause_reason=CastPauseReason.DELEGATE,
                    summary_attempt=0,
                    forced_fold=False,
                ),
                (
                    CastEffect(
                        CastEffectKind.PAUSE,
                        reason=event.reason or CastPauseReason.DELEGATE.value,
                    ),
                ),
            )
        case CloseContext():
            return (
                _advance(
                    state,
                    event,
                    phase=CastPhase.CLOSED,
                    summary_attempt=0,
                    forced_fold=False,
                    pause_reason=None,
                ),
                (CastEffect(CastEffectKind.CLOSE, reason=event.reason),),
            )
        case (
            InitContext()
            | SummarySucceeded()
            | SummaryRetryableError()
            | SummaryDeferrableError()
            | SummaryFatalError()
            | ResumePause()
        ):
            raise _invalid_transition(state, event)
        case unreachable:
            assert_never(unreachable)


def _step_summarizing(
    state: CastState,
    event: CastEvent,
    *,
    max_deferrals: int,
    max_summary_attempts: int,
) -> tuple[CastState, tuple[CastEffect, ...]]:
    match event:
        case SummarySucceeded():
            effects: tuple[CastEffect, ...] = (
                (
                    CastEffect(CastEffectKind.COMMIT_EPOCH, k0_rollover=True),
                    CastEffect(CastEffectKind.ROTATE_CACHE_IDENTITY, k0_rollover=True),
                )
                if event.k0_rollover
                else (CastEffect(CastEffectKind.COMMIT_EPOCH, k0_rollover=False),)
            )
            return (
                _advance(
                    state,
                    event,
                    phase=CastPhase.ACTIVE,
                    epoch=state.epoch + 1,
                    lineage=event.lineage if event.lineage is not None else state.lineage,
                    deferrals=0,
                    summary_attempt=0,
                    forced_fold=False,
                    redacted=event.redacted,
                    pause_reason=None,
                ),
                effects,
            )
        case SummaryRetryableError():
            if state.summary_attempt < max_summary_attempts:
                return (
                    _advance(state, event, summary_attempt=state.summary_attempt + 1),
                    (CastEffect(CastEffectKind.RETRY_SUMMARY, reason=event.reason),),
                )
            return _defer_or_pause_summary(state, event, max_deferrals=max_deferrals)
        case SummaryDeferrableError():
            return _defer_or_pause_summary(state, event, max_deferrals=max_deferrals)
        case SummaryFatalError():
            return (
                _advance(
                    state,
                    event,
                    phase=CastPhase.CLOSED,
                    summary_attempt=0,
                    forced_fold=False,
                    pause_reason=None,
                ),
                (CastEffect(CastEffectKind.CLOSE, reason=event.reason or "summary_fatal_error"),),
            )
        case ArmFinalization():
            arm_effects = (
                ()
                if state.finalization_armed
                else (CastEffect(CastEffectKind.ARM_FINALIZATION, reason=event.reason),)
            )
            return _advance(state, event, finalization_armed=True), arm_effects
        case BudgetExceeded():
            return (
                _advance(
                    state,
                    event,
                    phase=CastPhase.PAUSED,
                    pause_reason=event.pause_reason,
                    summary_attempt=0,
                    forced_fold=False,
                ),
                (
                    CastEffect(
                        CastEffectKind.PAUSE,
                        reason=event.reason or event.pause_reason.value,
                    ),
                ),
            )
        case CloseContext():
            return (
                _advance(
                    state,
                    event,
                    phase=CastPhase.CLOSED,
                    summary_attempt=0,
                    forced_fold=False,
                    pause_reason=None,
                ),
                (CastEffect(CastEffectKind.CLOSE, reason=event.reason),),
            )
        case (
            InitContext()
            | StartFold()
            | TurnBelowFoldThreshold()
            | DelegateSuspended()
            | ResumePause()
        ):
            raise _invalid_transition(state, event)
        case unreachable:
            assert_never(unreachable)


def _step_paused(state: CastState, event: CastEvent) -> tuple[CastState, tuple[CastEffect, ...]]:
    match event:
        case ResumePause():
            if event.epoch is not None and event.epoch < state.epoch:
                raise ValueError(
                    f"ResumePause epoch ({event.epoch}) must not regress below "
                    f"current epoch ({state.epoch})"
                )
            next_deferrals = (
                0 if state.pause_reason is CastPauseReason.COMPACTION else state.deferrals
            )
            return (
                _advance(
                    state,
                    event,
                    phase=CastPhase.ACTIVE,
                    epoch=state.epoch if event.epoch is None else event.epoch,
                    lineage=state.lineage if event.lineage is None else event.lineage,
                    deferrals=next_deferrals,
                    summary_attempt=0,
                    forced_fold=False,
                    pause_reason=None,
                ),
                (),
            )
        case CloseContext():
            return (
                _advance(
                    state,
                    event,
                    phase=CastPhase.CLOSED,
                    summary_attempt=0,
                    forced_fold=False,
                    pause_reason=None,
                ),
                (CastEffect(CastEffectKind.CLOSE, reason=event.reason),),
            )
        case (
            InitContext()
            | StartFold()
            | SummarySucceeded()
            | SummaryRetryableError()
            | SummaryDeferrableError()
            | SummaryFatalError()
            | TurnBelowFoldThreshold()
            | ArmFinalization()
            | BudgetExceeded()
            | DelegateSuspended()
        ):
            raise _invalid_transition(state, event)
        case unreachable:
            assert_never(unreachable)


def _step_closed(state: CastState, event: CastEvent) -> tuple[CastState, tuple[CastEffect, ...]]:
    match event:
        case CloseContext():
            return state, ()
        case (
            InitContext()
            | StartFold()
            | SummarySucceeded()
            | SummaryRetryableError()
            | SummaryDeferrableError()
            | SummaryFatalError()
            | TurnBelowFoldThreshold()
            | ArmFinalization()
            | BudgetExceeded()
            | DelegateSuspended()
            | ResumePause()
        ):
            raise _invalid_transition(state, event)
        case unreachable:
            assert_never(unreachable)


def cast_step(
    state: CastState,
    event: CastEvent,
    *,
    max_deferrals: int = 2,
    max_summary_attempts: int = 2,
) -> tuple[CastState, tuple[CastEffect, ...]]:
    """Advance one pure, replay-deterministic CAST lifecycle transition."""
    deferral_limit = _positive_int(max_deferrals, "max_deferrals")
    attempt_limit = _positive_int(max_summary_attempts, "max_summary_attempts")
    match state.phase:
        case CastPhase.UNINITIALIZED:
            return _step_uninitialized(state, event)
        case CastPhase.ACTIVE:
            return _step_active(state, event)
        case CastPhase.SUMMARIZING:
            return _step_summarizing(
                state,
                event,
                max_deferrals=deferral_limit,
                max_summary_attempts=attempt_limit,
            )
        case CastPhase.PAUSED:
            return _step_paused(state, event)
        case CastPhase.CLOSED:
            return _step_closed(state, event)
        case unreachable:
            assert_never(unreachable)


__all__ = [
    "ArmFinalization",
    "BudgetExceeded",
    "CastEffect",
    "CastEffectKind",
    "CastEvent",
    "CastLineage",
    "CastPauseReason",
    "CastPhase",
    "CastPolicy",
    "CastState",
    "CloseContext",
    "DEFAULT_MAX_SEGMENTS",
    "DelegateSuspended",
    "InitContext",
    "ResumePause",
    "StartFold",
    "SummaryDeferrableError",
    "SummaryFatalError",
    "SummaryRetryableError",
    "SummarySucceeded",
    "TurnBelowFoldThreshold",
    "cast_step",
    "should_fold_amortized",
]
