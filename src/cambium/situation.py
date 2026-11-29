"""Deterministic, bounded model projection of :class:`BranchState`."""

from __future__ import annotations

import hashlib
import html
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote

from .branch_state import TERMINAL_LIFECYCLES, BranchState, Child

SITUATION_PROJECTION_VERSION = 2
SECTION_ORDER = (
    "MISSION",
    "AUTHORITY",
    "ACCEPTED",
    "DELTA",
    "OPEN",
    "CHILDREN",
    "RESOURCES",
    "ANCHORS",
)

DEFAULT_FRAME_BYTES = 12 * 1024
DEFAULT_SECTION_BYTES = 2 * 1024
DEFAULT_SECTION_ITEMS = 12


def _positive_int(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"{name} must be a positive integer")
    return value


def _section_caps(value: Any, name: str) -> tuple[tuple[str, int], ...]:
    if value is None:
        return ()
    items = value.items() if isinstance(value, Mapping) else value
    try:
        pairs = list(items)
    except TypeError as exc:
        raise ValueError(f"{name} must be a mapping or pair sequence") from exc
    normalized: dict[str, int] = {}
    for pair in pairs:
        if not isinstance(pair, tuple | list) or len(pair) != 2:
            raise ValueError(f"{name} must contain section/value pairs")
        section, cap = pair
        if section not in SECTION_ORDER:
            raise ValueError(f"{name} contains unknown section {section!r}")
        normalized[section] = _positive_int(cap, f"{name}[{section}]")
    return tuple(sorted(normalized.items()))


@dataclass(frozen=True, slots=True, init=False)
class SituationFrameLimits:
    """Hard byte and item bounds for one SituationFrame.

    ``section_bytes`` and ``section_items`` may override the common section
    caps by canonical section name.  ``max_bytes`` and ``max_items`` are
    accepted as short aliases for callers constructing limits from a small
    configuration object.
    """

    max_frame_bytes: int
    max_section_bytes: int
    max_section_items: int
    section_bytes: tuple[tuple[str, int], ...]
    section_items: tuple[tuple[str, int], ...]

    def __init__(
        self,
        max_frame_bytes: int = DEFAULT_FRAME_BYTES,
        max_section_bytes: int = DEFAULT_SECTION_BYTES,
        max_section_items: int = DEFAULT_SECTION_ITEMS,
        section_bytes: Mapping[str, int] | tuple[tuple[str, int], ...] | None = None,
        section_items: Mapping[str, int] | tuple[tuple[str, int], ...] | None = None,
        *,
        max_bytes: int | None = None,
        max_items: int | None = None,
    ) -> None:
        if max_bytes is not None:
            if max_frame_bytes != DEFAULT_FRAME_BYTES and max_frame_bytes != max_bytes:
                raise ValueError("max_bytes conflicts with max_frame_bytes")
            max_frame_bytes = max_bytes
        if max_items is not None:
            if max_section_items != DEFAULT_SECTION_ITEMS and max_section_items != max_items:
                raise ValueError("max_items conflicts with max_section_items")
            max_section_items = max_items
        object.__setattr__(
            self, "max_frame_bytes", _positive_int(max_frame_bytes, "max_frame_bytes")
        )
        object.__setattr__(
            self,
            "max_section_bytes",
            _positive_int(max_section_bytes, "max_section_bytes"),
        )
        object.__setattr__(
            self,
            "max_section_items",
            _positive_int(max_section_items, "max_section_items"),
        )
        object.__setattr__(self, "section_bytes", _section_caps(section_bytes, "section_bytes"))
        object.__setattr__(self, "section_items", _section_caps(section_items, "section_items"))

    @property
    def max_bytes(self) -> int:
        """Short alias for the whole-frame byte cap."""

        return self.max_frame_bytes

    @property
    def max_items(self) -> int:
        """Short alias for the common per-section item cap."""

        return self.max_section_items

    def bytes_for(self, section: str) -> int:
        return dict(self.section_bytes).get(section, self.max_section_bytes)

    def items_for(self, section: str) -> int:
        return dict(self.section_items).get(section, self.max_section_items)

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> SituationFrameLimits:
        """Build limits from a JSON-shaped mapping."""

        if not isinstance(value, Mapping):
            raise TypeError("situation frame limits must be a mapping")
        frame_bytes = value.get(
            "max_frame_bytes",
            value.get("whole_frame_bytes", value.get("max_bytes", DEFAULT_FRAME_BYTES)),
        )
        section_bytes_value = value.get("section_bytes")
        section_bytes = value.get("per_section_bytes")
        if isinstance(section_bytes_value, Mapping):
            section_bytes = section_bytes_value
            section_bytes_value = DEFAULT_SECTION_BYTES
        section_bytes_value = (
            DEFAULT_SECTION_BYTES if section_bytes_value is None else section_bytes_value
        )
        section_items_value = value.get("section_items")
        section_items = value.get("per_section_items")
        if isinstance(section_items_value, Mapping):
            section_items = section_items_value
            section_items_value = DEFAULT_SECTION_ITEMS
        section_items_value = (
            DEFAULT_SECTION_ITEMS if section_items_value is None else section_items_value
        )
        return cls(
            max_frame_bytes=frame_bytes,
            max_section_bytes=section_bytes_value,
            max_section_items=value.get(
                "max_section_items", value.get("max_items", section_items_value)
            ),
            section_bytes=section_bytes,
            section_items=section_items,
        )


def _coerce_limits(value: SituationFrameLimits | Mapping[str, Any] | None) -> SituationFrameLimits:
    if value is None:
        return SituationFrameLimits()
    if isinstance(value, SituationFrameLimits):
        return value
    if isinstance(value, Mapping):
        return SituationFrameLimits.from_mapping(value)
    raise TypeError("limits must be SituationFrameLimits, a mapping, or None")


def _text(value: Any) -> str:
    if value is None:
        return "unknown"
    if isinstance(value, bool):
        return str(value).lower()
    result = str(value).replace("\r", "\\r").replace("\n", "\\n")
    return html.escape(result, quote=False)


def _header_text(value: Any) -> str:
    return _text(value)[:128]


def _scalar(label: str, value: Any) -> str:
    return f"  {label}: {_text(value)}"


def _scalars(*pairs: tuple[str, Any]) -> list[str]:
    return [_scalar(label, value) for label, value in pairs if value is not None]


def _collection(label: str, values: tuple[str, ...] | list[str]) -> list[str]:
    return [f"  {label}[{index}]: {_text(value)}" for index, value in enumerate(values)]


def _mission_rows(state: BranchState) -> list[str]:
    return [
        *_scalars(("objective", state.mission.objective)),
        *_collection("constraint", state.mission.constraints),
        *_collection("done_when", state.mission.done_when),
        *_collection("verification_contract", state.mission.verification_contract),
    ]


def _authority_rows(state: BranchState) -> list[str]:
    return [
        *_scalars(
            ("repo", state.authority.repo),
            ("worktree", state.authority.worktree),
            ("branch", state.authority.branch),
        ),
        *_collection("writable_scope", state.authority.writable_scope),
        *_collection("authorized_provider", state.authority.authorized_providers),
        *_collection("tool", state.authority.tools),
    ]


def _accepted_rows(state: BranchState) -> list[str]:
    verification_rows = _collection("verification", state.knowledge.verifications)
    if not verification_rows:
        verification_rows = [_scalar("verification", "unknown")]
    return [
        *_scalars(
            ("lifecycle", state.lifecycle.value),
            ("context_epoch", state.context.epoch),
            ("checkpoint_ref", state.context.checkpoint_ref),
            ("context_lineage", state.context.lineage),
            ("base_head", state.artifacts.base_head),
            ("worktree_head", state.artifacts.worktree_head),
            ("accepted_integration_head", state.artifacts.accepted_integration_head),
            ("dirty", state.artifacts.dirty),
        ),
        *verification_rows,
    ]


def _delta_rows(state: BranchState) -> list[str]:
    result = state.result
    return _scalars(
        ("last_meaningful_delta", state.control.last_meaningful_delta),
        ("last_event", state.last_event_kind),
        ("current_tool", state.current_tool),
        ("result", result.status if result is not None else None),
        ("failure_reason", result.failure_reason if result is not None else None),
        ("summary", result.summary if result is not None else None),
    )


def _open_rows(state: BranchState) -> list[str]:
    rows = [
        *_collection("obligation", sorted(state.control.open_obligations)),
        *_collection("blocker", sorted(state.control.blockers)),
    ]
    if state.context.last_error is not None:
        rows.append(_scalar("context_status", f"stale: {state.context.last_error}"))
    return rows


def _child_usage_values(child: Child) -> list[str]:
    """Recorded provider attempts and estimate-field coverage, not billing.

    A child without recorded attempts keeps its compact row.
    """
    usage = child.usage
    if usage.calls <= 0:
        return []
    values = [f"calls={usage.calls}"]
    if usage.summary_calls:
        values.append(f"summary_calls={usage.summary_calls}")
    if usage.failed_calls:
        values.append(f"failed_calls={usage.failed_calls}")
    if usage.input_tokens > 0:
        values.append(f"input_tokens={usage.input_tokens}")
    if usage.output_tokens > 0:
        values.append(f"output_tokens={usage.output_tokens}")
    if usage.cached_tokens > 0:
        values.append(f"cached_tokens={usage.cached_tokens}")
    if usage.cost_estimate_calls or usage.estimated_cost_usd > 0:
        values.append(f"estimated_cost_usd={usage.estimated_cost_usd:.6g}")
    values.append(f"cost_estimate_coverage={usage.cost_estimate_calls}/{usage.calls}")
    if usage.cost_estimate_calls < usage.calls:
        values.append(
            "cost_estimate_status=partial"
            if usage.cost_estimate_calls
            else "cost_estimate_status=unknown"
        )
    return values


_CHILD_FILES_SHOWN = 8
_CHILD_FILES_MAX_CHARS = 480


def _child_files_token(paths: tuple[str, ...]) -> str | None:
    """Bounded, whitespace/comma-free files_changed token; None when empty.

    Paths are percent-encoded (comma -> %2C, space -> %20, plus -> %2B), so
    commas separate items and the +N_more suffix is unambiguous.
    """
    if not paths:
        return None
    shown: list[str] = []
    used = 0
    for path in paths[:_CHILD_FILES_SHOWN]:
        encoded = quote(path, safe="/")
        if used + len(encoded) + 1 > _CHILD_FILES_MAX_CHARS:
            break
        shown.append(encoded)
        used += len(encoded) + 1
    remaining = len(paths) - len(shown)
    if remaining:
        shown.append(f"+{remaining}_more")
    return "files_changed=" + ",".join(shown)


def _child_artifact_values(child: Child) -> list[str]:
    result = child.result
    values: list[str] = []
    if child.accepted_artifact_head is not None:
        values.append(f"accepted_artifact_head={_text(child.accepted_artifact_head)}")
    elif result is not None and result.commits:
        values.append(f"commit={_text(result.commits[-1])}")
    files = _child_files_token(result.files_changed) if result is not None else None
    if files is not None:
        values.append(files)
    return values


def _child_row(child: Child) -> str:
    values = [
        f"branch_id={_text(child.branch_id)}",
        f"lifecycle={_text(child.lifecycle.value)}",
        f"context_mode={_text(child.context_mode)}",
        f"placement={_text(child.placement)}",
        f"artifact_status={_text(child.artifact_status)}",
        f"provider={_text(child.provider)}",
        f"model={_text(child.model)}",
    ]
    if child.current_tool is not None:
        values.append(f"current_tool={_text(child.current_tool)}")
    if child.result is not None:
        values.append(f"result={_text(child.result.status)}")
    values.extend(_child_artifact_values(child))
    values.extend(_child_usage_values(child))
    return "  child: " + " ".join(values)


def _children_rows(state: BranchState) -> list[str]:
    children = sorted(
        state.children,
        key=lambda child: (
            child.lifecycle in TERMINAL_LIFECYCLES,
            child.admission_index,
            child.branch_id,
        ),
    )
    return [_child_row(child) for child in children]


def _resources_rows(state: BranchState) -> list[str]:
    resources = state.resources
    usage = state.usage
    pairs: list[tuple[str, Any]] = [
        ("remaining_turns", resources.remaining_turns),
        ("remaining_wall_s", resources.remaining_wall_s),
        ("context_pressure", resources.context_pressure),
        ("uncached_token_pressure", resources.uncached_token_pressure),
        ("provider_lease", resources.provider_lease),
        ("cache_affinity", resources.cache_affinity),
        ("cache_warmth", resources.cache_warmth),
        ("quota_pressure", resources.quota_pressure),
        ("cash_pressure", resources.cash_pressure),
        ("delegation_overhead", resources.delegation_overhead),
        ("alternative_lane_available", resources.alternative_lane_available),
        ("calls", usage.calls),
        ("input_tokens", usage.input_tokens),
        ("output_tokens", usage.output_tokens),
        ("cached_tokens", usage.cached_tokens),
        ("estimated_cost_usd", usage.estimated_cost_usd),
    ]

    def _recorded(pair: tuple[str, Any]) -> bool:
        _label, value = pair
        return value is not None and value != "unknown"

    # The frame declares missing scalars unknown. Do not spend item/byte caps
    # repeating placeholders instead of recorded facts, including zero/false.
    return [_scalar(label, value) for label, value in pairs if _recorded((label, value))]


def _anchors_rows(state: BranchState) -> list[str]:
    if state.anchors:
        return _collection("anchor", sorted(state.anchors))
    return [_scalar("anchor", "unknown")]


_ROW_BUILDERS = {
    "MISSION": _mission_rows,
    "AUTHORITY": _authority_rows,
    "ACCEPTED": _accepted_rows,
    "DELTA": _delta_rows,
    "OPEN": _open_rows,
    "CHILDREN": _children_rows,
    "RESOURCES": _resources_rows,
    "ANCHORS": _anchors_rows,
}


def _continuation_marker(section: str) -> str:
    action = "branches" if section == "CHILDREN" else "tools"
    return f"  [truncated {section}; branch_history(action={action}) for recorded evidence]"


def _line_bytes(lines: list[str]) -> int:
    return len(("\n".join(lines) + "\n").encode("utf-8"))


def _bounded_section(
    section: str, rows: list[str], state: BranchState, limits: SituationFrameLimits
) -> list[str]:
    byte_cap = limits.bytes_for(section)
    item_cap = limits.items_for(section)
    selected = rows[:item_cap]
    truncated = len(rows) > item_cap
    body = [section, *selected]
    if not truncated and _line_bytes(body) <= byte_cap:
        return body
    marker = _continuation_marker(section)
    while selected and _line_bytes([section, *selected, marker]) > byte_cap:
        selected.pop()
    if _line_bytes([section, marker]) > byte_cap:
        raise ValueError(f"section byte cap for {section} is too small for its history anchor")
    return [section, *selected, marker]


def _frame_header(state: BranchState, digest: str) -> str:
    attributes = {
        "version": SITUATION_PROJECTION_VERSION,
        "source_watermark": state.source_watermark,
        "frame_sha256": digest,
        "branch_id": state.branch_id,
        "generation": state.generation,
        "context_epoch": state.context_epoch,
        "artifact_head": state.artifact_head,
        "missing_scalar": "unknown",
    }
    encoded = " ".join(
        f'{key}="{html.escape(_header_text(value), quote=True)}"'
        for key, value in attributes.items()
    )
    return f"<cambium-situation {encoded}>"


def _frame_lines(state: BranchState, sections: Mapping[str, list[str]]) -> list[str]:
    payload_lines = [line for section in SECTION_ORDER for line in sections[section]]
    payload = "\n".join(payload_lines)
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()
    return [_frame_header(state, digest), *payload_lines, "</cambium-situation>"]


def _frame_bytes(state: BranchState, sections: Mapping[str, list[str]]) -> int:
    return _line_bytes(_frame_lines(state, sections))


def render_situation_frame(
    state: BranchState,
    limits: SituationFrameLimits | Mapping[str, Any] | None = None,
) -> str:
    """Render one deterministic, bounded SituationFrame.

    The renderer reads only immutable ``BranchState`` values.  It preserves all
    mandatory section headers, applies per-section item/byte caps first, then
    removes lower-priority section rows when the whole-frame cap requires it.
    Every omitted section names an existing ``branch_history`` operation for
    retrieving recorded evidence; local watermarks are not tool arguments.
    """

    if not isinstance(state, BranchState):
        raise TypeError("state must be a BranchState")
    frame_limits = _coerce_limits(limits)
    sections = {
        section: _bounded_section(section, _ROW_BUILDERS[section](state), state, frame_limits)
        for section in SECTION_ORDER
    }
    if _frame_bytes(state, sections) > frame_limits.max_frame_bytes:
        for section in reversed(SECTION_ORDER):
            marker = _continuation_marker(section)
            if sections[section][1:] == [marker]:
                continue
            if len(sections[section]) <= 1:
                continue
            sections[section] = [section, marker]
            if _frame_bytes(state, sections) <= frame_limits.max_frame_bytes:
                break
    if _frame_bytes(state, sections) > frame_limits.max_frame_bytes:
        raise ValueError("whole-frame byte cap is too small for the mandatory frame structure")
    return "\n".join(_frame_lines(state, sections)) + "\n"


_TAG_ATTR_RE = re.compile(r'([a-z_]+)="([^"]*)"')
_INDEXED_ITEM_RE = re.compile(r"^  ([a-z_]+)\[\d+\]: (.*)$")
_SCALAR_ROW_RE = re.compile(r"^  ([a-z_]+): (.*)$")
_CHILD_BRANCH_ID_RE = re.compile(r"^  child: branch_id=(\S+)")
_REDUNDANT_DELTA_EVENTS = frozenset({"tool_event", "ready", "usage_event"})
_COMPACT_RESOURCE_KEYS = (
    "context_pressure",
    "uncached_token_pressure",
    "provider_lease",
    "cache_affinity",
    "cache_warmth",
    "quota_pressure",
    "cash_pressure",
    "delegation_overhead",
    "alternative_lane_available",
)
_COMPACT_ACCEPTED_KEYS = (
    "lifecycle",
    "context_epoch",
    "checkpoint_ref",
    "context_lineage",
    "task_base",
    "base_head",
    "worktree_head",
    "accepted_integration_head",
    "dirty",
)


@dataclass(frozen=True, slots=True)
class SituationSnapshot:
    """Normalized rendered state emitted so far in one worker context epoch."""

    mission_rows: tuple[str, ...] = ()
    authority_rows: tuple[str, ...] = ()
    accepted_scalars: tuple[tuple[str, str], ...] = ()
    verifications: tuple[str, ...] = ()
    open_rows: tuple[str, ...] = ()
    children_rows: tuple[str, ...] = ()
    resource_scalars: tuple[tuple[str, str], ...] = ()
    anchors: tuple[str, ...] = ()
    task_base: str | None = None


def _compact_mission_rows(state: BranchState) -> list[str]:
    # ``objective`` is already present in the immutable ``<cambium-task>`` head.
    return [
        *_collection("constraint", state.mission.constraints),
        *_collection("done_when", state.mission.done_when),
        *_collection("verification_contract", state.mission.verification_contract),
    ]


def _compact_authority_rows(state: BranchState) -> list[str]:
    # Tool schemas are already declared in the system prompt and native tools.
    pairs: list[tuple[str, Any]] = []
    if state.authority.repo is not None and state.authority.repo != state.authority.worktree:
        pairs.append(("repo", state.authority.repo))
    pairs.extend(
        (
            ("worktree", state.authority.worktree),
            ("branch", state.authority.branch),
        )
    )
    return [
        *_scalars(*pairs),
        *_collection("writable_scope", state.authority.writable_scope),
        *_collection("authorized_provider", state.authority.authorized_providers),
    ]


def _compact_accepted_scalars(state: BranchState) -> dict[str, str]:
    pairs: tuple[tuple[str, Any], ...] = (
        ("lifecycle", state.lifecycle.value),
        ("context_epoch", state.context.epoch),
        ("checkpoint_ref", state.context.checkpoint_ref),
        (
            "context_lineage",
            None if state.context.lineage == "unknown" else state.context.lineage,
        ),
        ("base_head", state.artifacts.base_head),
        ("worktree_head", state.artifacts.worktree_head),
        ("accepted_integration_head", state.artifacts.accepted_integration_head),
        ("dirty", state.artifacts.dirty),
    )
    return {label: _text(value) for label, value in pairs if value is not None}


def _compact_delta_rows(state: BranchState) -> list[str]:
    delta = state.control.last_meaningful_delta
    last_event = state.last_event_kind
    current_tool = state.current_tool
    result = state.result
    pairs: list[tuple[str, Any]] = [("last_meaningful_delta", delta)]
    if last_event is not None and (delta is None or last_event not in _REDUNDANT_DELTA_EVENTS):
        pairs.append(("last_event", last_event))
    if current_tool is not None and not (
        delta is not None and delta.startswith(f"tool {current_tool}:")
    ):
        pairs.append(("current_tool", current_tool))
    if result is not None:
        pairs.extend(
            (
                ("result", result.status),
                ("failure_reason", result.failure_reason),
                ("summary", result.summary),
            )
        )
    return _scalars(*pairs)


def _compact_resource_timers(state: BranchState) -> list[str]:
    rows: list[str] = []
    if state.resources.remaining_turns is not None:
        rows.append(_scalar("remaining_turns", state.resources.remaining_turns))
    if state.resources.remaining_wall_s is not None:
        rows.append(_scalar("remaining_wall_s", round(state.resources.remaining_wall_s)))
    return rows


def _compact_resource_scalars(state: BranchState) -> dict[str, str]:
    resources = state.resources
    pairs = (
        ("context_pressure", resources.context_pressure),
        ("uncached_token_pressure", resources.uncached_token_pressure),
        ("provider_lease", resources.provider_lease),
        ("cache_affinity", resources.cache_affinity),
        ("cache_warmth", resources.cache_warmth),
        ("quota_pressure", resources.quota_pressure),
        ("cash_pressure", resources.cash_pressure),
        ("delegation_overhead", resources.delegation_overhead),
        ("alternative_lane_available", resources.alternative_lane_available),
    )
    return {
        label: _text(value)
        for label, value in pairs
        if value is not None and value != "unknown"
    }


def _compact_anchors(state: BranchState) -> tuple[str, ...]:
    return tuple(_text(anchor) for anchor in sorted(state.anchors))


def snapshot_from_state(state: BranchState) -> SituationSnapshot:
    """Project one ``BranchState`` into its epoch-comparable snapshot."""
    if not isinstance(state, BranchState):
        raise TypeError("state must be a BranchState")
    return SituationSnapshot(
        mission_rows=tuple(_compact_mission_rows(state)),
        authority_rows=tuple(_compact_authority_rows(state)),
        accepted_scalars=tuple(_compact_accepted_scalars(state).items()),
        verifications=tuple(_collection("verification", state.knowledge.verifications)),
        open_rows=tuple(_open_rows(state)),
        children_rows=tuple(_children_rows(state)),
        resource_scalars=tuple(_compact_resource_scalars(state).items()),
        anchors=_compact_anchors(state),
        task_base=(
            _text(state.artifacts.base_head) if state.artifacts.base_head is not None else None
        ),
    )


def _child_row_id(row: str) -> str | None:
    match = _CHILD_BRANCH_ID_RE.match(row)
    return match.group(1) if match is not None else None


def _parse_situation_tag(line: str) -> dict[str, str] | None:
    if not line.startswith("<cambium-situation ") or not line.endswith(">"):
        return None
    return {key: html.unescape(val) for key, val in _TAG_ATTR_RE.findall(line)}


def _parse_situation_sections(lines: Sequence[str]) -> dict[str, list[str]]:
    sections: dict[str, list[str]] = {}
    current: str | None = None
    for line in lines:
        if line in SECTION_ORDER:
            current = line
            sections[current] = []
        elif current is not None and not line.startswith("  [truncated "):
            sections[current].append(line)
    return sections


def _merge_accepted_section(
    base_scalars: dict[str, str],
    base_verifications: tuple[str, ...],
    rows: Sequence[str],
    *,
    is_epoch: bool,
) -> tuple[dict[str, str], tuple[str, ...]]:
    scalars = {} if is_epoch else dict(base_scalars)
    parsed_verifications: list[str] = []
    saw_verification = False
    for row in rows:
        idx_match = _INDEXED_ITEM_RE.match(row)
        if idx_match is not None and idx_match.group(1) == "verification":
            saw_verification = True
            parsed_verifications.append(row)
            continue
        scalar_match = _SCALAR_ROW_RE.match(row)
        if scalar_match is None:
            continue
        label, value = scalar_match.groups()
        if label == "verification":
            saw_verification = True
            if value not in {"none", "unknown"}:
                parsed_verifications.append(row)
        elif label in _COMPACT_ACCEPTED_KEYS:
            if value == "unknown":
                scalars.pop(label, None)
            else:
                scalars[label] = value
    if is_epoch and "base_head" in scalars:
        if not any(r == "  worktree_head: unknown" for r in rows):
            scalars.setdefault("worktree_head", scalars["base_head"])
        if not any(r == "  accepted_integration_head: unknown" for r in rows):
            scalars.setdefault("accepted_integration_head", scalars["base_head"])
    verifications = (
        tuple(parsed_verifications)
        if saw_verification
        else (() if is_epoch else base_verifications)
    )
    return scalars, verifications


def _merge_children_section(
    base_rows: tuple[str, ...], rows: Sequence[str], *, is_epoch: bool
) -> tuple[str, ...]:
    if is_epoch:
        return tuple(rows)
    if list(rows) == ["  cleared: true"]:
        return ()
    ordered: list[str] = list(base_rows)
    positions = {
        branch_id: idx
        for idx, row in enumerate(ordered)
        if (branch_id := _child_row_id(row)) is not None
    }
    for row in rows:
        branch_id = _child_row_id(row)
        if branch_id is not None and branch_id in positions:
            ordered[positions[branch_id]] = row
        else:
            if branch_id is not None:
                positions[branch_id] = len(ordered)
            ordered.append(row)
    return tuple(ordered)


def _merge_resource_section(
    base_scalars: dict[str, str], rows: Sequence[str], *, is_epoch: bool
) -> dict[str, str]:
    scalars = {} if is_epoch else dict(base_scalars)
    for row in rows:
        match = _SCALAR_ROW_RE.match(row)
        if match is None:
            continue
        label, value = match.groups()
        if label not in _COMPACT_RESOURCE_KEYS:
            continue
        if value == "unknown":
            scalars.pop(label, None)
        else:
            scalars[label] = value
    return scalars


def _merge_anchor_section(
    base_anchors: tuple[str, ...], rows: Sequence[str], *, is_epoch: bool
) -> tuple[str, ...]:
    anchors = [] if is_epoch else list(base_anchors)
    seen = set(anchors)
    for row in rows:
        idx_match = _INDEXED_ITEM_RE.match(row)
        if idx_match is not None and idx_match.group(1) == "anchor":
            value = idx_match.group(2)
            if value not in seen:
                seen.add(value)
                anchors.append(value)
    return tuple(anchors)


def _replace_or_clear_rows(
    rows: Sequence[str], *, ignore_prefixes: tuple[str, ...] = ()
) -> tuple[str, ...]:
    if list(rows) == ["  cleared: true"]:
        return ()
    if not ignore_prefixes:
        return tuple(rows)
    return tuple(row for row in rows if not row.startswith(ignore_prefixes))


def _normalize_legacy_authority(rows: tuple[str, ...]) -> tuple[str, ...]:
    worktree_row = next((row for row in rows if row.startswith("  worktree: ")), None)
    if worktree_row is None:
        return rows
    worktree_value = worktree_row[len("  worktree: ") :]
    return tuple(row for row in rows if row != f"  repo: {worktree_value}")


def _apply_frame_to_snapshot(
    previous: SituationSnapshot | None,
    mode: str,
    sections: Mapping[str, list[str]],
) -> SituationSnapshot:
    is_epoch = mode != "delta" or previous is None
    base = SituationSnapshot() if is_epoch or previous is None else previous
    mission_rows = (
        _replace_or_clear_rows(sections["MISSION"], ignore_prefixes=("  objective: ",))
        if "MISSION" in sections
        else (() if is_epoch else base.mission_rows)
    )
    authority_rows = (
        _normalize_legacy_authority(
            _replace_or_clear_rows(sections["AUTHORITY"], ignore_prefixes=("  tool[",))
        )
        if "AUTHORITY" in sections
        else (() if is_epoch else base.authority_rows)
    )
    if "ACCEPTED" in sections:
        accepted_map, verifications = _merge_accepted_section(
            dict(base.accepted_scalars),
            base.verifications,
            sections["ACCEPTED"],
            is_epoch=is_epoch,
        )
    else:
        accepted_map = {} if is_epoch else dict(base.accepted_scalars)
        verifications = () if is_epoch else base.verifications
    open_rows = (
        _replace_or_clear_rows(sections["OPEN"])
        if "OPEN" in sections
        else (() if is_epoch else base.open_rows)
    )
    children_rows = (
        _merge_children_section(base.children_rows, sections["CHILDREN"], is_epoch=is_epoch)
        if "CHILDREN" in sections
        else (() if is_epoch else base.children_rows)
    )
    resource_map = (
        _merge_resource_section(
            dict(base.resource_scalars), sections["RESOURCES"], is_epoch=is_epoch
        )
        if "RESOURCES" in sections
        else ({} if is_epoch else dict(base.resource_scalars))
    )
    anchors = (
        _merge_anchor_section(base.anchors, sections["ANCHORS"], is_epoch=is_epoch)
        if "ANCHORS" in sections
        else (() if is_epoch else base.anchors)
    )
    return SituationSnapshot(
        mission_rows=mission_rows,
        authority_rows=authority_rows,
        accepted_scalars=tuple(
            (key, accepted_map[key]) for key in _COMPACT_ACCEPTED_KEYS if key in accepted_map
        ),
        verifications=verifications,
        open_rows=open_rows,
        children_rows=children_rows,
        resource_scalars=tuple(
            (key, resource_map[key]) for key in _COMPACT_RESOURCE_KEYS if key in resource_map
        ),
        anchors=anchors,
        task_base=(
            accepted_map.get("task_base") or accepted_map.get("base_head")
            if is_epoch
            else accepted_map.get("task_base") or base.task_base or accepted_map.get("base_head")
        ),
    )


def _iter_situation_blocks(
    messages: Sequence[Mapping[str, Any]],
) -> list[tuple[dict[str, str], list[str]]]:
    blocks: list[tuple[dict[str, str], list[str]]] = []
    for message in messages:
        if message.get("role") != "user":
            continue
        content = message.get("content")
        if not isinstance(content, str) or "<cambium-situation " not in content:
            continue
        lines = content.splitlines()
        start = next(
            (i for i, line in enumerate(lines) if line.startswith("<cambium-situation ")),
            None,
        )
        if start is None:
            continue
        end = next(
            (i for i in range(start + 1, len(lines)) if lines[i] == "</cambium-situation>"),
            None,
        )
        if end is None:
            continue
        attrs = _parse_situation_tag(lines[start])
        if attrs is not None:
            blocks.append((attrs, lines[start + 1 : end]))
    return blocks


def extract_epoch_snapshot(
    messages: Sequence[Mapping[str, Any]],
    *,
    branch_id: str | None,
    context_epoch: int | None,
) -> SituationSnapshot | None:
    """Reconstruct the latest visible epoch snapshot from ``messages``.

    Returns ``None`` when no epoch baseline frame for ``(branch_id,
    context_epoch)`` is present in ``messages``, signaling that the caller
    should emit a fresh epoch baseline frame.
    """
    expected_branch = _header_text(branch_id)
    expected_epoch = _header_text(context_epoch)
    snapshot: SituationSnapshot | None = None
    for attrs, payload_lines in _iter_situation_blocks(messages):
        if (
            attrs.get("branch_id") != expected_branch
            or attrs.get("context_epoch") != expected_epoch
        ):
            continue
        mode = attrs.get("mode", "epoch")
        if mode != "delta":
            snapshot = _apply_frame_to_snapshot(
                None, "epoch", _parse_situation_sections(payload_lines)
            )
        elif snapshot is not None:
            snapshot = _apply_frame_to_snapshot(
                snapshot, "delta", _parse_situation_sections(payload_lines)
            )
    return snapshot


def _compact_frame_header(state: BranchState, mode: str) -> str:
    attributes: dict[str, Any] = {
        "version": SITUATION_PROJECTION_VERSION,
        "mode": mode,
        "source_watermark": state.source_watermark,
        "branch_id": state.branch_id,
    }
    if mode == "epoch":
        attributes["generation"] = state.generation
    attributes["context_epoch"] = state.context_epoch
    encoded = " ".join(
        f'{key}="{html.escape(_header_text(value), quote=True)}"'
        for key, value in attributes.items()
    )
    return f"<cambium-situation {encoded}>"


def _render_bounded_compact_frame(
    state: BranchState,
    mode: str,
    raw_sections: Mapping[str, list[str]],
    limits: SituationFrameLimits,
) -> str:
    present_order = [section for section in SECTION_ORDER if raw_sections.get(section)]
    sections = {
        section: _bounded_section(section, raw_sections[section], state, limits)
        for section in present_order
    }

    def _lines() -> list[str]:
        payload = [line for section in present_order for line in sections[section]]
        return [_compact_frame_header(state, mode), *payload, "</cambium-situation>"]

    if _line_bytes(_lines()) > limits.max_frame_bytes:
        for section in reversed(present_order):
            marker = _continuation_marker(section)
            if sections[section][1:] == [marker] or len(sections[section]) <= 1:
                continue
            sections[section] = [section, marker]
            if _line_bytes(_lines()) <= limits.max_frame_bytes:
                break
    if _line_bytes(_lines()) > limits.max_frame_bytes:
        raise ValueError("whole-frame byte cap is too small for the compact frame structure")
    return "\n".join(_lines()) + "\n"


def _epoch_accepted_rows(state: BranchState) -> list[str]:
    scalars = _compact_accepted_scalars(state)
    base_head = scalars.get("base_head")
    rows: list[str] = []
    for key in _COMPACT_ACCEPTED_KEYS:
        if key in {"worktree_head", "accepted_integration_head"} and base_head is not None:
            value = scalars.get(key)
            if value == base_head:
                continue
            if value is None:
                rows.append(f"  {key}: unknown")
                continue
        elif key not in scalars:
            continue
        rows.append(f"  {key}: {scalars[key]}")
    rows.extend(_collection("verification", state.knowledge.verifications))
    return rows


def render_epoch_situation_frame(
    state: BranchState,
    limits: SituationFrameLimits | Mapping[str, Any] | None = None,
) -> str:
    """Render one compact per-epoch baseline frame for worker turns.

    Emits static/invariant fields (``AUTHORITY``, ``ANCHORS``, accepted base
    heads) once per epoch while omitting ``MISSION.objective`` (already in the
    immutable ``<cambium-task>`` head) and ``AUTHORITY.tools`` (already in the
    system prompt and native tool list).
    """
    if not isinstance(state, BranchState):
        raise TypeError("state must be a BranchState")
    frame_limits = _coerce_limits(limits)
    resource_rows = [
        *_compact_resource_timers(state),
        *(f"  {label}: {value}" for label, value in _compact_resource_scalars(state).items()),
    ]
    raw_sections: dict[str, list[str]] = {
        "MISSION": _compact_mission_rows(state),
        "AUTHORITY": _compact_authority_rows(state),
        "ACCEPTED": _epoch_accepted_rows(state),
        "DELTA": _compact_delta_rows(state),
        "OPEN": _open_rows(state),
        "CHILDREN": _children_rows(state),
        "RESOURCES": resource_rows,
        "ANCHORS": _collection("anchor", sorted(state.anchors)) if state.anchors else [],
    }
    return _render_bounded_compact_frame(state, "epoch", raw_sections, frame_limits)


def _git_row_forced(key: str, curr_val: str | None, curr_base: str | None) -> bool:
    """Local-event baselines lack rendered Git facts; repeat them when they differ."""
    if curr_val is None:
        return False
    if key == "dirty":
        return True
    return key in {"worktree_head", "accepted_integration_head"} and curr_val != curr_base


def _git_row_implied(
    key: str, curr_val: str | None, prev_val: str | None, curr_base: str | None
) -> bool:
    """The epoch baseline already implies worktree_head == base_head."""
    return key == "worktree_head" and prev_val is None and curr_val == curr_base


def _delta_accepted_rows(
    current: SituationSnapshot,
    previous: SituationSnapshot,
    *,
    state: BranchState,
    include_git_state: bool,
) -> list[str]:
    prev_map = dict(previous.accepted_scalars)
    curr_map = dict(current.accepted_scalars)
    # Keep the epoch's original base visible once base_head advances past it.
    effective_task_base = previous.task_base or prev_map.get("base_head")
    curr_base = curr_map.get("base_head")
    if curr_base is not None and effective_task_base is not None:
        if curr_base != effective_task_base:
            curr_map["task_base"] = effective_task_base
    rows: list[str] = []
    for key in _COMPACT_ACCEPTED_KEYS:
        curr_val = curr_map.get(key)
        prev_val = prev_map.get(key)
        if include_git_state and _git_row_implied(key, curr_val, prev_val, curr_base):
            continue
        force_git = include_git_state and _git_row_forced(key, curr_val, curr_base)
        if force_git or curr_val != prev_val:
            rows.append(f"  {key}: {'unknown' if curr_val is None else curr_val}")
    if current.verifications != previous.verifications:
        if current.verifications:
            rows.extend(current.verifications)
        else:
            rows.append("  verification: none")
    del state
    return rows


def _delta_children_rows(current: SituationSnapshot, previous: SituationSnapshot) -> list[str]:
    if current.children_rows == previous.children_rows:
        return []
    if not current.children_rows:
        return ["  cleared: true"]
    prev_by_id = {
        branch_id: row
        for row in previous.children_rows
        if (branch_id := _child_row_id(row)) is not None
    }
    curr_ids = {
        branch_id for row in current.children_rows if (branch_id := _child_row_id(row)) is not None
    }
    if not set(prev_by_id).issubset(curr_ids):
        return list(current.children_rows)
    return [
        row
        for row in current.children_rows
        if (branch_id := _child_row_id(row)) is None or prev_by_id.get(branch_id) != row
    ]


def _delta_resource_rows(
    state: BranchState, current: SituationSnapshot, previous: SituationSnapshot
) -> list[str]:
    rows = _compact_resource_timers(state)
    prev_map = dict(previous.resource_scalars)
    curr_map = dict(current.resource_scalars)
    for key in _COMPACT_RESOURCE_KEYS:
        curr_val = curr_map.get(key)
        prev_val = prev_map.get(key)
        if curr_val != prev_val:
            rows.append(f"  {key}: {'unknown' if curr_val is None else curr_val}")
    return rows


def render_delta_situation_frame(
    state: BranchState,
    previous: SituationSnapshot | BranchState,
    limits: SituationFrameLimits | Mapping[str, Any] | None = None,
    *,
    include_git_state: bool = False,
) -> str:
    """Render one compact per-turn delta frame relative to ``previous``."""
    if not isinstance(state, BranchState):
        raise TypeError("state must be a BranchState")
    prev_snapshot = (
        snapshot_from_state(previous) if isinstance(previous, BranchState) else previous
    )
    if not isinstance(prev_snapshot, SituationSnapshot):
        raise TypeError("previous must be a SituationSnapshot or BranchState")
    frame_limits = _coerce_limits(limits)
    curr_snapshot = snapshot_from_state(state)

    def _changed_or_cleared(curr_rows: tuple[str, ...], prev_rows: tuple[str, ...]) -> list[str]:
        if curr_rows == prev_rows:
            return []
        return list(curr_rows) if curr_rows else ["  cleared: true"]

    prev_anchors = set(prev_snapshot.anchors)
    new_anchors = [anchor for anchor in sorted(state.anchors) if _text(anchor) not in prev_anchors]
    raw_sections: dict[str, list[str]] = {
        "MISSION": _changed_or_cleared(curr_snapshot.mission_rows, prev_snapshot.mission_rows),
        "AUTHORITY": _changed_or_cleared(
            curr_snapshot.authority_rows, prev_snapshot.authority_rows
        ),
        "ACCEPTED": _delta_accepted_rows(
            curr_snapshot, prev_snapshot, state=state, include_git_state=include_git_state
        ),
        "DELTA": _compact_delta_rows(state),
        "OPEN": _changed_or_cleared(curr_snapshot.open_rows, prev_snapshot.open_rows),
        "CHILDREN": _delta_children_rows(curr_snapshot, prev_snapshot),
        "RESOURCES": _delta_resource_rows(state, curr_snapshot, prev_snapshot),
        "ANCHORS": _collection("anchor", new_anchors) if new_anchors else [],
    }
    return _render_bounded_compact_frame(state, "delta", raw_sections, frame_limits)


__all__ = [
    "DEFAULT_FRAME_BYTES",
    "DEFAULT_SECTION_BYTES",
    "DEFAULT_SECTION_ITEMS",
    "SECTION_ORDER",
    "SITUATION_PROJECTION_VERSION",
    "SituationFrameLimits",
    "SituationSnapshot",
    "extract_epoch_snapshot",
    "render_delta_situation_frame",
    "render_epoch_situation_frame",
    "render_situation_frame",
    "snapshot_from_state",
]
