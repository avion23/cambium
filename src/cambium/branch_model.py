"""Immutable canonical branch values and schema-versioned serialization."""

from __future__ import annotations

import json
import math
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

SCHEMA_VERSION = 1


class Lifecycle(StrEnum):
    """Public lifecycle vocabulary shared by branch projections."""

    UNKNOWN = "unknown"
    QUEUED = "queued"
    STARTING = "starting"
    ACTIVE = "active"
    SUSPENDED = "suspended"
    JOINING = "joining"
    VERIFYING = "verifying"
    PUBLISHING = "publishing"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"
    REJECTED = "rejected"


class FailureSource(StrEnum):
    """Durable source of a terminal failure verdict."""

    NONE = "none"
    UNKNOWN = "unknown"
    RESULT = "result"
    CHILD_RESULT = "child_result"
    CHILD_FAILED = "child_failed"
    CHILD_REJECTED = "child_rejected"
    WORKER_FAILED = "worker_failed"
    WORKER_TERMINATED = "worker_terminated"
    TASK_FAILED = "task_failed"
    CONTEXT_RESUME_FAILED = "context_resume_failed"
    FATAL_ERROR = "fatal_error"
    MERGE_FAILED = "merge_failed"
    JOIN_INVARIANT_FAILED = "join_invariant_failed"
    CANCELLED = "cancelled"
    TASK_CANCELLED = "task_cancelled"


TERMINAL_LIFECYCLES = frozenset(
    {
        Lifecycle.SUCCEEDED,
        Lifecycle.FAILED,
        Lifecycle.CANCELLED,
        Lifecycle.REJECTED,
    }
)

@dataclass(frozen=True, slots=True)
class Identity:
    """Stable runtime identity and lifecycle for one branch."""

    session_id: str | None = None
    branch_id: str | None = None
    parent_branch_id: str | None = None
    generation: int | None = None
    lifecycle: Lifecycle = Lifecycle.UNKNOWN
    turn: int | None = None


@dataclass(frozen=True, slots=True)
class Mission:
    """Admitted task contract fields present in durable task records."""

    objective: str | None = None
    constraints: tuple[str, ...] = ()
    done_when: tuple[str, ...] = ()
    verification_contract: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class Authority:
    """Repository, worktree, branch, and declared effect scope."""

    repo: str | None = None
    worktree: str | None = None
    branch: str | None = None
    writable_scope: tuple[str, ...] = ()
    tools: tuple[str, ...] = ()
    authorized_providers: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class CacheDescriptor:
    """The redacted provider/cache descriptor on an epoch checkpoint."""

    provider: str | None = None
    model: str | None = None
    protocol: str | None = None
    reasoning_effort: str | None = None
    system_sha256: str | None = None
    tools_sha256: str | None = None
    prefix_sha256: str | None = None
    suffix_sha256: str | None = None
    full_sha256: str | None = None
    prefix_bytes: int | None = None
    message_count: int | None = None
    redacted: bool | None = None
    provider_boundary: tuple[tuple[str, Any], ...] = ()


@dataclass(frozen=True, slots=True)
class Context:
    """Accepted context epoch and bounded context-shape facts."""

    epoch: int | None = None
    checkpoint_ref: str | None = None
    lineage: str = "unknown"
    cache_key: CacheDescriptor | None = None
    folded_from_epoch: int | None = None
    summary_segments: int | None = None
    raw_tail_tokens: int | None = None
    raw_tail_bytes: int | None = None
    raw_tail_messages: int | None = None
    last_error: str | None = None


@dataclass(frozen=True, slots=True)
class Artifacts:
    """Git/artifact facts with separate accepted-head fields."""

    base_head: str | None = None
    worktree_head: str | None = None
    accepted_integration_head: str | None = None
    dirty: bool | None = None


@dataclass(frozen=True, slots=True)
class Control:
    """Current plan and bounded open-work projection."""

    plan: tuple[str, ...] = ()
    current_step: int | None = None
    open_obligations: tuple[str, ...] = ()
    blockers: tuple[str, ...] = ()
    last_meaningful_delta: str | None = None


@dataclass(frozen=True, slots=True)
class Knowledge:
    """Evidence-linked references reserved for current and future projections."""

    observations: tuple[str, ...] = ()
    claims: tuple[str, ...] = ()
    decisions: tuple[str, ...] = ()
    obligations: tuple[str, ...] = ()
    verifications: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class Usage:
    """Cumulative provider usage facts for this branch."""

    calls: int = 0
    summary_calls: int = 0
    failed_calls: int = 0
    input_tokens: int = 0
    output_tokens: int = 0
    cached_tokens: int = 0
    total_tokens: int = 0
    estimated_cost_usd: float = 0.0
    cost_estimate_calls: int = 0
    last_latency_s: float | None = None
    last_output_tokens_per_s: float | None = None
    provider_cache_hits: int = 0

    def to_dict(self) -> dict[str, Any]:
        return _usage_to_dict(self)

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> Usage:
        """Validate an internal, fixed-shape recorded usage snapshot."""
        if set(value) != set(_usage_to_dict(cls())):
            raise ValueError("invalid usage snapshot keys")
        for key, item in value.items():
            if key in {"last_latency_s", "last_output_tokens_per_s"} and item is None:
                continue
            if key in {"estimated_cost_usd", "last_latency_s", "last_output_tokens_per_s"}:
                if finite_nonnegative(item) is None:
                    raise ValueError("invalid usage snapshot number")
            elif type(item) is not int or item < 0:
                raise ValueError("invalid usage snapshot count")
        if any(
            value[key] > value["calls"]
            for key in (
                "summary_calls",
                "failed_calls",
                "cost_estimate_calls",
                "provider_cache_hits",
            )
        ):
            raise ValueError("usage snapshot counts exceed calls")
        return cls(**value)


@dataclass(frozen=True, slots=True)
class Resources:
    """Decision-relevant resource and provider facts."""

    remaining_turns: int | None = None
    remaining_wall_s: float | None = None
    context_pressure: str = "unknown"
    uncached_token_pressure: str = "unknown"
    provider: str | None = None
    model: str | None = None
    provider_lease: str | None = None
    cache_affinity: str = "unknown"
    cache_warmth: str = "unknown"
    quota_pressure: str = "unknown"
    cash_pressure: str = "unknown"
    delegation_overhead: str = "unknown"
    alternative_lane_available: bool | None = None
    assigned_provider: str | None = None
    assigned_model: str | None = None
    serving_provider: str | None = None
    serving_model: str | None = None


@dataclass(frozen=True, slots=True)
class TerminalAction:
    """Bounded terminal action emitted inside a result envelope."""

    type: str = "finish"
    objective_met: bool | None = None
    summary_present: bool = False
    summary: str = ""


@dataclass(frozen=True, slots=True)
class ResultEnvelope:
    """The supervisor's bounded projection of a worker result envelope."""

    status: str | None = None
    summary: str | None = None
    failure_reason: str | None = None
    commits: tuple[str, ...] = ()
    files_changed: tuple[str, ...] = ()
    diff_truncated: bool | None = None
    requires_commit: bool | None = None
    checkpoint_ref: str | None = None
    epoch: int | None = None
    terminal_action: TerminalAction | None = None
    provider_metadata: tuple[tuple[str, Any], ...] = ()
    failure_source: FailureSource = FailureSource.NONE


@dataclass(frozen=True, slots=True)
class ToolObservation:
    """One redacted durable tool invocation/result."""

    tool: str | None = None
    command: str | None = None
    turn: int | None = None
    batch_index: int | None = None
    batch_size: int | None = None
    ok: bool | None = None
    duration_ms: float | None = None
    evidence_ref: str | None = None


@dataclass(frozen=True, slots=True)
class Child:
    """A child branch in deterministic admission order."""

    branch_id: str
    parent_branch_id: str | None = None
    admission_index: int = 0
    kind: str | None = None
    generation: int | None = None
    turn: int | None = None
    epoch: int | None = None
    lifecycle: Lifecycle = Lifecycle.UNKNOWN
    context_mode: str = "unknown"
    placement: str = "unknown"
    lineage: str = "unknown"
    checkpoint_ref: str | None = None
    critical: bool | None = None
    provider: str | None = None
    model: str | None = None
    current_tool: str | None = None
    artifact_status: str = "unknown"
    accepted_artifact_head: str | None = None
    result: ResultEnvelope | None = None
    usage: Usage = field(default_factory=Usage)
    tool_events: tuple[ToolObservation, ...] = ()
    assigned_provider: str | None = None
    assigned_model: str | None = None
    serving_provider: str | None = None
    serving_model: str | None = None


@dataclass(frozen=True, slots=True)
class BranchState:
    """Immutable canonical state for one branch/event prefix."""

    schema_version: int = SCHEMA_VERSION
    source_watermark: int = 0
    identity: Identity = field(default_factory=Identity)
    mission: Mission = field(default_factory=Mission)
    authority: Authority = field(default_factory=Authority)
    context: Context = field(default_factory=Context)
    artifacts: Artifacts = field(default_factory=Artifacts)
    control: Control = field(default_factory=Control)
    knowledge: Knowledge = field(default_factory=Knowledge)
    children: tuple[Child, ...] = ()
    resources: Resources = field(default_factory=Resources)
    usage: Usage = field(default_factory=Usage)
    anchors: tuple[str, ...] = ()
    current_tool: str | None = None
    last_tool_output: str | None = None
    tool_events: tuple[ToolObservation, ...] = ()
    result: ResultEnvelope | None = None
    unknown_events: int = 0
    unknown_event_kinds: tuple[str, ...] = ()
    last_event_kind: str | None = None
    last_event_seq: int | None = None

    @property
    def version(self) -> int:
        """Alias for callers that use the reference document's ``version``."""

        return self.schema_version

    @property
    def task_id(self) -> str | None:
        return self.identity.branch_id

    @property
    def branch_id(self) -> str | None:
        return self.identity.branch_id

    @property
    def parent_task_id(self) -> str | None:
        return self.identity.parent_branch_id

    @property
    def generation(self) -> int | None:
        return self.identity.generation

    @property
    def lifecycle(self) -> Lifecycle:
        return self.identity.lifecycle

    @property
    def turn(self) -> int | None:
        return self.identity.turn

    @property
    def context_epoch(self) -> int | None:
        return self.context.epoch

    @property
    def checkpoint_ref(self) -> str | None:
        return self.context.checkpoint_ref

    @property
    def artifact_head(self) -> str | None:
        return self.artifacts.accepted_integration_head

    @property
    def accepted_artifact_head(self) -> str | None:
        return self.artifacts.accepted_integration_head

    @property
    def provider(self) -> str | None:
        return self.resources.provider

    @property
    def model(self) -> str | None:
        return self.resources.model

    @property
    def assigned_provider(self) -> str | None:
        return self.resources.assigned_provider

    @property
    def assigned_model(self) -> str | None:
        return self.resources.assigned_model

    @property
    def serving_provider(self) -> str | None:
        return self.resources.serving_provider

    @property
    def serving_model(self) -> str | None:
        return self.resources.serving_model

    @property
    def calls(self) -> int:
        return self.usage.calls

    @property
    def input_tokens(self) -> int:
        return self.usage.input_tokens

    @property
    def output_tokens(self) -> int:
        return self.usage.output_tokens

    @property
    def cached_tokens(self) -> int:
        return self.usage.cached_tokens

    @property
    def total_tokens(self) -> int:
        return self.usage.total_tokens

    @property
    def tool_event_count(self) -> int:
        return len(self.tool_events)

    @property
    def unknown_event_count(self) -> int:
        return self.unknown_events

    @property
    def last_tool(self) -> ToolObservation | None:
        return self.tool_events[-1] if self.tool_events else None

    def to_dict(self) -> dict[str, Any]:
        """Return the canonical JSON-compatible state object."""

        return {
            "schema_version": self.schema_version,
            "source_watermark": self.source_watermark,
            "identity": {
                "session_id": self.identity.session_id,
                "branch_id": self.identity.branch_id,
                "parent_branch_id": self.identity.parent_branch_id,
                "generation": self.identity.generation,
                "lifecycle": self.identity.lifecycle.value,
                "turn": self.identity.turn,
            },
            "mission": {
                "objective": self.mission.objective,
                "constraints": list(self.mission.constraints),
                "done_when": list(self.mission.done_when),
                "verification_contract": list(self.mission.verification_contract),
            },
            "authority": {
                "repo": self.authority.repo,
                "worktree": self.authority.worktree,
                "branch": self.authority.branch,
                "writable_scope": list(self.authority.writable_scope),
                "tools": list(self.authority.tools),
                "authorized_providers": list(self.authority.authorized_providers),
            },
            "context": _context_to_dict(self.context),
            "artifacts": {
                "base_head": self.artifacts.base_head,
                "worktree_head": self.artifacts.worktree_head,
                "accepted_integration_head": self.artifacts.accepted_integration_head,
                "dirty": self.artifacts.dirty,
            },
            "control": {
                "plan": list(self.control.plan),
                "current_step": self.control.current_step,
                "open_obligations": list(self.control.open_obligations),
                "blockers": list(self.control.blockers),
                "last_meaningful_delta": self.control.last_meaningful_delta,
            },
            "knowledge": {
                "observations": list(self.knowledge.observations),
                "claims": list(self.knowledge.claims),
                "decisions": list(self.knowledge.decisions),
                "obligations": list(self.knowledge.obligations),
                "verifications": list(self.knowledge.verifications),
            },
            "children": [_child_to_dict(child) for child in self.children],
            "resources": {
                "remaining_turns": self.resources.remaining_turns,
                "remaining_wall_s": self.resources.remaining_wall_s,
                "context_pressure": self.resources.context_pressure,
                "uncached_token_pressure": self.resources.uncached_token_pressure,
                "provider": self.resources.provider,
                "model": self.resources.model,
                "assigned_provider": self.resources.assigned_provider,
                "assigned_model": self.resources.assigned_model,
                "serving_provider": self.resources.serving_provider,
                "serving_model": self.resources.serving_model,
                "provider_lease": self.resources.provider_lease,
                "cache_affinity": self.resources.cache_affinity,
                "cache_warmth": self.resources.cache_warmth,
                "quota_pressure": self.resources.quota_pressure,
                "cash_pressure": self.resources.cash_pressure,
                "delegation_overhead": self.resources.delegation_overhead,
                "alternative_lane_available": self.resources.alternative_lane_available,
            },
            "usage": _usage_to_dict(self.usage),
            "anchors": list(self.anchors),
            "current_tool": self.current_tool,
            "last_tool_output": self.last_tool_output,
            "tool_events": [_tool_to_dict(tool_event) for tool_event in self.tool_events],
            "result": _result_to_dict(self.result) if self.result is not None else None,
            "unknown_events": self.unknown_events,
            "unknown_event_kinds": list(self.unknown_event_kinds),
            "last_event_kind": self.last_event_kind,
            "last_event_seq": self.last_event_seq,
        }

    def to_json(self) -> str:
        """Return deterministic canonical JSON for projection tests and CLI output."""

        return json.dumps(
            self.to_dict(),
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
            sort_keys=True,
        )

    @classmethod
    def from_dict(cls, document: Mapping[str, Any]) -> BranchState:
        """Build a state from one schema-versioned JSON object."""

        if not isinstance(document, Mapping):
            raise TypeError("branch state document must be an object")
        schema_version = document.get("schema_version", document.get("version"))
        if type(schema_version) is not int or schema_version != SCHEMA_VERSION:
            raise ValueError(f"unsupported branch state schema_version: {schema_version!r}")

        identity_data = _object(document.get("identity"))
        mission_data = _object(document.get("mission"))
        authority_data = _object(document.get("authority"))
        context_data = _object(document.get("context"))
        artifacts_data = _object(document.get("artifacts"))
        control_data = _object(document.get("control"))
        knowledge_data = _object(document.get("knowledge"))
        resources_data = _object(document.get("resources"))

        return cls(
            schema_version=schema_version,
            source_watermark=_required_nonnegative_int(document.get("source_watermark", 0)),
            identity=Identity(
                session_id=optional_string(identity_data.get("session_id")),
                branch_id=optional_string(identity_data.get("branch_id")),
                parent_branch_id=optional_string(identity_data.get("parent_branch_id")),
                generation=_optional_nonnegative_int(identity_data.get("generation")),
                lifecycle=_parse_lifecycle(identity_data.get("lifecycle")),
                turn=_optional_nonnegative_int(identity_data.get("turn")),
            ),
            mission=Mission(
                objective=optional_string(mission_data.get("objective")),
                constraints=_required_string_tuple(mission_data.get("constraints", ())),
                done_when=_required_string_tuple(mission_data.get("done_when", ())),
                verification_contract=_required_string_tuple(
                    mission_data.get("verification_contract", ())
                ),
            ),
            authority=Authority(
                repo=optional_string(authority_data.get("repo")),
                worktree=optional_string(authority_data.get("worktree")),
                branch=optional_string(authority_data.get("branch")),
                writable_scope=_required_string_tuple(authority_data.get("writable_scope", ())),
                tools=_required_string_tuple(authority_data.get("tools", ())),
                authorized_providers=_required_string_tuple(
                    authority_data.get("authorized_providers", ())
                ),
            ),
            context=_context_from_dict(context_data),
            artifacts=Artifacts(
                base_head=optional_string(artifacts_data.get("base_head")),
                worktree_head=optional_string(artifacts_data.get("worktree_head")),
                accepted_integration_head=optional_string(
                    artifacts_data.get("accepted_integration_head")
                ),
                dirty=optional_bool(artifacts_data.get("dirty")),
            ),
            control=Control(
                plan=_required_string_tuple(control_data.get("plan", ())),
                current_step=_optional_nonnegative_int(control_data.get("current_step")),
                open_obligations=_required_string_tuple(control_data.get("open_obligations", ())),
                blockers=_required_string_tuple(control_data.get("blockers", ())),
                last_meaningful_delta=optional_string(control_data.get("last_meaningful_delta")),
            ),
            knowledge=Knowledge(
                observations=_required_string_tuple(knowledge_data.get("observations", ())),
                claims=_required_string_tuple(knowledge_data.get("claims", ())),
                decisions=_required_string_tuple(knowledge_data.get("decisions", ())),
                obligations=_required_string_tuple(knowledge_data.get("obligations", ())),
                verifications=_required_string_tuple(knowledge_data.get("verifications", ())),
            ),
            children=tuple(
                _child_from_dict(item) for item in _required_sequence(document, "children")
            ),
            resources=Resources(
                remaining_turns=_optional_nonnegative_int(resources_data.get("remaining_turns")),
                remaining_wall_s=_optional_nonnegative_number(
                    resources_data.get("remaining_wall_s")
                ),
                context_pressure=_known_or_unknown_string(
                    resources_data.get("context_pressure"), "unknown"
                ),
                uncached_token_pressure=_known_or_unknown_string(
                    resources_data.get("uncached_token_pressure"), "unknown"
                ),
                provider=optional_string(resources_data.get("provider")),
                model=optional_string(resources_data.get("model")),
                assigned_provider=optional_string(resources_data.get("assigned_provider")),
                assigned_model=optional_string(resources_data.get("assigned_model")),
                serving_provider=optional_string(resources_data.get("serving_provider")),
                serving_model=optional_string(resources_data.get("serving_model")),
                provider_lease=optional_string(resources_data.get("provider_lease")),
                cache_affinity=_known_or_unknown_string(
                    resources_data.get("cache_affinity"), "unknown"
                ),
                cache_warmth=_known_or_unknown_string(
                    resources_data.get("cache_warmth"), "unknown"
                ),
                quota_pressure=_known_or_unknown_string(
                    resources_data.get("quota_pressure"), "unknown"
                ),
                cash_pressure=_known_or_unknown_string(
                    resources_data.get("cash_pressure"), "unknown"
                ),
                delegation_overhead=_known_or_unknown_string(
                    resources_data.get("delegation_overhead"), "unknown"
                ),
                alternative_lane_available=optional_bool(
                    resources_data.get("alternative_lane_available")
                ),
            ),
            usage=_usage_from_dict(_object(document.get("usage"))),
            anchors=_required_string_tuple(document.get("anchors", ())),
            current_tool=optional_string(document.get("current_tool")),
            last_tool_output=optional_string(document.get("last_tool_output")),
            tool_events=tuple(
                _tool_from_dict(item) for item in _required_sequence(document, "tool_events")
            ),
            result=(
                _result_from_dict(_object(document.get("result")))
                if document.get("result") is not None
                else None
            ),
            unknown_events=_required_nonnegative_int(document.get("unknown_events", 0)),
            unknown_event_kinds=_required_string_tuple(document.get("unknown_event_kinds", ())),
            last_event_kind=optional_string(document.get("last_event_kind")),
            last_event_seq=_optional_nonnegative_int(document.get("last_event_seq")),
        )

    @classmethod
    def from_json(cls, document: str | bytes | bytearray | Mapping[str, Any]) -> BranchState:
        """Parse one schema-versioned JSON state object."""

        if isinstance(document, Mapping):
            value: Any = document
        else:
            value = json.loads(document)
        if not isinstance(value, Mapping):
            raise ValueError("branch state JSON must contain an object")
        return cls.from_dict(value)


def optional_string(value: Any) -> str | None:
    return value if isinstance(value, str) and value else None


def _required_string(value: Any, field_name: str) -> str:
    result = optional_string(value)
    if result is None:
        raise ValueError(f"{field_name} must be a non-empty string")
    return result


def _required_string_tuple(value: Any) -> tuple[str, ...]:
    if isinstance(value, str):
        return (value,) if value else ()
    if not isinstance(value, list | tuple):
        raise ValueError("state string collection must be an array")
    if any(not isinstance(item, str) or not item for item in value):
        raise ValueError("state string collection contains a non-string or empty value")
    return tuple(value)


def _required_nonnegative_int(value: Any) -> int:
    if type(value) is not int or value < 0:
        raise ValueError("state integer must be a non-negative integer")
    return value


def _optional_nonnegative_int(value: Any) -> int | None:
    if value is None:
        return None
    return _required_nonnegative_int(value)


def _optional_nonnegative_number(value: Any) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ValueError("state number must be numeric")
    number = float(value)
    if not math.isfinite(number) or number < 0:
        raise ValueError("state number must be finite and non-negative")
    return number


def optional_bool(value: Any) -> bool | None:
    if value is None:
        return None
    if type(value) is not bool:
        raise ValueError("state boolean must be boolean or null")
    return value


def _known_or_unknown_string(value: Any, default: str) -> str:
    return value if isinstance(value, str) and value else default


def _parse_lifecycle(value: Any) -> Lifecycle:
    try:
        return Lifecycle(value)
    except (TypeError, ValueError):
        return Lifecycle.UNKNOWN


def _object(value: Any) -> Mapping[str, Any]:
    if value is None:
        return {}
    if not isinstance(value, Mapping):
        raise ValueError("state section must be an object")
    return value


def _required_sequence(document: Mapping[str, Any], key: str) -> list[Any] | tuple[Any, ...]:
    value = document.get(key, ())
    if not isinstance(value, list | tuple):
        raise ValueError(f"state {key} must be an array")
    return value


class _FrozenMapping(tuple):
    """Immutable JSON object pairs, distinct from JSON array tuples."""

    __slots__ = ()


def _json_copy(value: Any) -> Any:
    """Copy JSON values into a deeply immutable form; non-finite -> None.

    Mappings freeze to tagged pairs-tuples and arrays to plain tuples, so
    values published inside frozen dataclasses cannot be mutated through
    held references. ``_json_thaw`` inverts this for serialization.
    """

    if value is None or isinstance(value, str | bool | int):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, Mapping):
        return _FrozenMapping(
            (str(key), _json_copy(item))
            for key, item in sorted(value.items(), key=lambda pair: str(pair[0]))
        )
    if isinstance(value, list | tuple):
        return tuple(_json_copy(item) for item in value)
    return repr(value)


def _json_thaw(value: Any) -> Any:
    """Invert :func:`_json_copy` using explicit object/array types."""

    if isinstance(value, _FrozenMapping):
        return {key: _json_thaw(item) for key, item in value}
    if isinstance(value, tuple):
        return [_json_thaw(item) for item in value]
    return value


def mapping_pairs(value: Any) -> tuple[tuple[str, Any], ...]:
    if not isinstance(value, Mapping):
        return ()
    return tuple(
        (str(key), _json_copy(item))
        for key, item in sorted(value.items(), key=lambda pair: str(pair[0]))
    )


def _pairs_mapping(value: tuple[tuple[str, Any], ...]) -> dict[str, Any]:
    return {key: _json_thaw(item) for key, item in value}


def cache_from_value(value: Any) -> CacheDescriptor | None:
    if not isinstance(value, Mapping):
        return None
    return CacheDescriptor(
        provider=optional_string(value.get("provider")),
        model=optional_string(value.get("model")),
        protocol=optional_string(value.get("protocol")),
        reasoning_effort=optional_string(value.get("reasoning_effort")),
        system_sha256=optional_string(value.get("system_sha256")),
        tools_sha256=optional_string(value.get("tools_sha256")),
        prefix_sha256=optional_string(value.get("prefix_sha256")),
        suffix_sha256=optional_string(value.get("suffix_sha256")),
        full_sha256=optional_string(value.get("full_sha256")),
        prefix_bytes=_optional_nonnegative_int(value.get("prefix_bytes")),
        message_count=_optional_nonnegative_int(value.get("message_count")),
        redacted=optional_bool(value.get("redacted")),
        provider_boundary=mapping_pairs(value.get("provider_boundary")),
    )


def _cache_to_dict(value: CacheDescriptor) -> dict[str, Any]:
    return {
        "provider": value.provider,
        "model": value.model,
        "protocol": value.protocol,
        "reasoning_effort": value.reasoning_effort,
        "system_sha256": value.system_sha256,
        "tools_sha256": value.tools_sha256,
        "prefix_sha256": value.prefix_sha256,
        "suffix_sha256": value.suffix_sha256,
        "full_sha256": value.full_sha256,
        "prefix_bytes": value.prefix_bytes,
        "message_count": value.message_count,
        "redacted": value.redacted,
        "provider_boundary": _pairs_mapping(value.provider_boundary),
    }


def _cache_from_dict(value: Mapping[str, Any]) -> CacheDescriptor:
    return cache_from_value(value) or CacheDescriptor()


def _context_to_dict(value: Context) -> dict[str, Any]:
    return {
        "epoch": value.epoch,
        "checkpoint_ref": value.checkpoint_ref,
        "lineage": value.lineage,
        "cache_key": _cache_to_dict(value.cache_key) if value.cache_key is not None else None,
        "folded_from_epoch": value.folded_from_epoch,
        "summary_segments": value.summary_segments,
        "raw_tail_tokens": value.raw_tail_tokens,
        "raw_tail_bytes": value.raw_tail_bytes,
        "raw_tail_messages": value.raw_tail_messages,
        "last_error": value.last_error,
    }


def _context_from_dict(value: Mapping[str, Any]) -> Context:
    cache_key = value.get("cache_key")
    return Context(
        epoch=_optional_nonnegative_int(value.get("epoch")),
        checkpoint_ref=optional_string(value.get("checkpoint_ref")),
        lineage=_known_or_unknown_string(value.get("lineage"), "unknown"),
        cache_key=_cache_from_dict(_object(cache_key)) if cache_key is not None else None,
        folded_from_epoch=_optional_nonnegative_int(value.get("folded_from_epoch")),
        summary_segments=_optional_nonnegative_int(value.get("summary_segments")),
        raw_tail_tokens=_optional_nonnegative_int(value.get("raw_tail_tokens")),
        raw_tail_bytes=_optional_nonnegative_int(value.get("raw_tail_bytes")),
        raw_tail_messages=_optional_nonnegative_int(value.get("raw_tail_messages")),
        last_error=optional_string(value.get("last_error")),
    )


def _usage_to_dict(value: Usage) -> dict[str, Any]:
    return {
        "calls": value.calls,
        "summary_calls": value.summary_calls,
        "failed_calls": value.failed_calls,
        "input_tokens": value.input_tokens,
        "output_tokens": value.output_tokens,
        "cached_tokens": value.cached_tokens,
        "total_tokens": value.total_tokens,
        "estimated_cost_usd": value.estimated_cost_usd,
        "cost_estimate_calls": value.cost_estimate_calls,
        "last_latency_s": value.last_latency_s,
        "last_output_tokens_per_s": value.last_output_tokens_per_s,
        "provider_cache_hits": value.provider_cache_hits,
    }


def _usage_from_dict(value: Mapping[str, Any]) -> Usage:
    return Usage(
        calls=_required_nonnegative_int(value.get("calls", 0)),
        summary_calls=_required_nonnegative_int(value.get("summary_calls", 0)),
        failed_calls=_required_nonnegative_int(value.get("failed_calls", 0)),
        input_tokens=_required_nonnegative_int(value.get("input_tokens", 0)),
        output_tokens=_required_nonnegative_int(value.get("output_tokens", 0)),
        cached_tokens=_required_nonnegative_int(value.get("cached_tokens", 0)),
        total_tokens=_required_nonnegative_int(value.get("total_tokens", 0)),
        estimated_cost_usd=(
            _optional_nonnegative_number(value.get("estimated_cost_usd", 0.0)) or 0.0
        ),
        cost_estimate_calls=_required_nonnegative_int(value.get("cost_estimate_calls", 0)),
        last_latency_s=_optional_nonnegative_number(value.get("last_latency_s")),
        last_output_tokens_per_s=_optional_nonnegative_number(
            value.get("last_output_tokens_per_s")
        ),
        provider_cache_hits=_required_nonnegative_int(value.get("provider_cache_hits", 0)),
    )


def _terminal_action_to_dict(value: TerminalAction) -> dict[str, Any]:
    return {
        "type": value.type,
        "objective_met": value.objective_met,
        "summary_present": value.summary_present,
        "summary": value.summary,
    }


def terminal_action_from_value(value: Any) -> TerminalAction | None:
    if not isinstance(value, Mapping):
        return None
    action_type = optional_string(value.get("type"))
    if action_type is None:
        return None
    return TerminalAction(
        type=action_type,
        objective_met=optional_bool(value.get("objective_met")),
        summary_present=bool(value.get("summary_present", False)),
        summary=optional_string(value.get("summary")) or "",
    )


def _result_to_dict(value: ResultEnvelope) -> dict[str, Any]:
    return {
        "status": value.status,
        "summary": value.summary,
        "failure_reason": value.failure_reason,
        "failure_source": (
            value.failure_source.value if isinstance(value.failure_source, FailureSource) else None
        ),
        "commits": list(value.commits),
        "files_changed": list(value.files_changed),
        "diff_truncated": value.diff_truncated,
        "requires_commit": value.requires_commit,
        "checkpoint_ref": value.checkpoint_ref,
        "epoch": value.epoch,
        "terminal_action": (
            _terminal_action_to_dict(value.terminal_action)
            if value.terminal_action is not None
            else None
        ),
        "provider_metadata": _pairs_mapping(value.provider_metadata),
    }


def parse_failure_source(value: Any) -> FailureSource:
    if value is None:
        return FailureSource.NONE
    raw = optional_string(value)
    if raw is None:
        return FailureSource.UNKNOWN
    try:
        return FailureSource(raw)
    except ValueError:
        return FailureSource.UNKNOWN


def _result_from_dict(value: Mapping[str, Any]) -> ResultEnvelope:
    terminal_action = value.get("terminal_action")
    return ResultEnvelope(
        status=optional_string(value.get("status")),
        summary=optional_string(value.get("summary")),
        failure_reason=optional_string(value.get("failure_reason")),
        failure_source=parse_failure_source(value.get("failure_source")),
        commits=_required_string_tuple(value.get("commits", ())),
        files_changed=_required_string_tuple(value.get("files_changed", ())),
        diff_truncated=optional_bool(value.get("diff_truncated")),
        requires_commit=optional_bool(value.get("requires_commit")),
        checkpoint_ref=optional_string(value.get("checkpoint_ref")),
        epoch=_optional_nonnegative_int(value.get("epoch")),
        terminal_action=terminal_action_from_value(terminal_action),
        provider_metadata=mapping_pairs(value.get("provider_metadata")),
    )


def _tool_to_dict(value: ToolObservation) -> dict[str, Any]:
    return {
        "tool": value.tool,
        "command": value.command,
        "turn": value.turn,
        "batch_index": value.batch_index,
        "batch_size": value.batch_size,
        "ok": value.ok,
        "duration_ms": value.duration_ms,
        "evidence_ref": value.evidence_ref,
    }


def _tool_from_dict(value: Any) -> ToolObservation:
    data = _object(value)
    return ToolObservation(
        tool=optional_string(data.get("tool")),
        command=optional_string(data.get("command")),
        turn=_optional_nonnegative_int(data.get("turn")),
        batch_index=_optional_nonnegative_int(data.get("batch_index")),
        batch_size=_optional_nonnegative_int(data.get("batch_size")),
        ok=optional_bool(data.get("ok")),
        duration_ms=_optional_nonnegative_number(data.get("duration_ms")),
        evidence_ref=optional_string(data.get("evidence_ref")),
    )


def _child_to_dict(value: Child) -> dict[str, Any]:
    return {
        "branch_id": value.branch_id,
        "parent_branch_id": value.parent_branch_id,
        "admission_index": value.admission_index,
        "kind": value.kind,
        "generation": value.generation,
        "turn": value.turn,
        "epoch": value.epoch,
        "lifecycle": value.lifecycle.value,
        "context_mode": value.context_mode,
        "placement": value.placement,
        "lineage": value.lineage,
        "checkpoint_ref": value.checkpoint_ref,
        "critical": value.critical,
        "provider": value.provider,
        "model": value.model,
        "assigned_provider": value.assigned_provider,
        "assigned_model": value.assigned_model,
        "serving_provider": value.serving_provider,
        "serving_model": value.serving_model,
        "current_tool": value.current_tool,
        "artifact_status": value.artifact_status,
        "accepted_artifact_head": value.accepted_artifact_head,
        "result": _result_to_dict(value.result) if value.result is not None else None,
        "usage": _usage_to_dict(value.usage),
        "tool_events": [_tool_to_dict(tool_event) for tool_event in value.tool_events],
    }


def _child_from_dict(value: Any) -> Child:
    data = _object(value)
    branch_id = _required_string(data.get("branch_id"), "child.branch_id")
    result = data.get("result")
    return Child(
        branch_id=branch_id,
        parent_branch_id=optional_string(data.get("parent_branch_id")),
        admission_index=_required_nonnegative_int(data.get("admission_index", 0)),
        kind=optional_string(data.get("kind")),
        generation=_optional_nonnegative_int(data.get("generation")),
        turn=_optional_nonnegative_int(data.get("turn")),
        epoch=_optional_nonnegative_int(data.get("epoch")),
        lifecycle=_parse_lifecycle(data.get("lifecycle")),
        context_mode=_known_or_unknown_string(data.get("context_mode"), "unknown"),
        placement=_known_or_unknown_string(data.get("placement"), "unknown"),
        lineage=_known_or_unknown_string(data.get("lineage"), "unknown"),
        checkpoint_ref=optional_string(data.get("checkpoint_ref")),
        critical=optional_bool(data.get("critical")),
        provider=optional_string(data.get("provider")),
        model=optional_string(data.get("model")),
        assigned_provider=optional_string(data.get("assigned_provider")),
        assigned_model=optional_string(data.get("assigned_model")),
        serving_provider=optional_string(data.get("serving_provider")),
        serving_model=optional_string(data.get("serving_model")),
        current_tool=optional_string(data.get("current_tool")),
        artifact_status=_known_or_unknown_string(data.get("artifact_status"), "unknown"),
        accepted_artifact_head=optional_string(data.get("accepted_artifact_head")),
        result=_result_from_dict(_object(result)) if result is not None else None,
        usage=_usage_from_dict(_object(data.get("usage"))),
        tool_events=tuple(
            _tool_from_dict(item) for item in _required_sequence(data, "tool_events")
        ),
    )


def finite_nonnegative(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    number = float(value)
    return number if math.isfinite(number) and number >= 0 else None
