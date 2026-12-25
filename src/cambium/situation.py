"""Deterministic, bounded model projection of :class:`BranchState`."""

from __future__ import annotations

import hashlib
import html
import re
from collections.abc import Callable, Mapping, Sequence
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

_CLEARED = "  cleared: true"
_TAG_ATTR_RE = re.compile(r'([a-z_]+)="([^"]*)"')
_INDEXED_ITEM_RE = re.compile(r"^  ([a-z_]+)\[\d+\]: (.*)$")
_SCALAR_ROW_RE = re.compile(r"^  ([a-z_]+): (.*)$")
_CHILD_BRANCH_ID_RE = re.compile(r"^  child: branch_id=(.*?) lifecycle=\S+(?: context_mode=|$)")
_UNICODE_LINE_BREAK_TRANS = str.maketrans(
    {
        "\r": " ",
        "\n": " ",
        "\x0b": " ",
        "\x0c": " ",
        "\x1c": " ",
        "\x1d": " ",
        "\x1e": " ",
        "\x85": " ",
        "\u2028": " ",
        "\u2029": " ",
    }
)
_REDUNDANT_DELTA_EVENTS = frozenset({"tool_event", "ready", "usage_event"})
_CHILD_FILES_SHOWN = 8
_CHILD_FILES_MAX_CHARS = 480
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
_DERIVED_HEADS = ("worktree_head", "accepted_integration_head")
_CHILD_USAGE_KEYS = (
    "summary_calls",
    "failed_calls",
    "input_tokens",
    "output_tokens",
    "cached_tokens",
)
_USAGE_KEYS = ("calls", "input_tokens", "output_tokens", "cached_tokens", "estimated_cost_usd")


@dataclass(frozen=True, slots=True)
class SituationFrameLimits:
    """Hard byte and item bounds for one SituationFrame."""

    max_frame_bytes: int = DEFAULT_FRAME_BYTES
    max_section_bytes: int = DEFAULT_SECTION_BYTES
    max_section_items: int = DEFAULT_SECTION_ITEMS

    def __post_init__(self) -> None:
        for name in ("max_frame_bytes", "max_section_bytes", "max_section_items"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
                raise ValueError(f"{name} must be a positive integer")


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
    anchors_truncated: bool = False


def _raw_scalar(value: Any) -> str:
    if value is None:
        return "unknown"
    if isinstance(value, bool):
        return str(value).lower()
    return str(value).translate(_UNICODE_LINE_BREAK_TRANS)


def _text(value: Any) -> str:
    return html.escape(_raw_scalar(value), quote=False)


def _scalars(*pairs: tuple[str, Any]) -> list[str]:
    return [f"  {label}: {_text(value)}" for label, value in pairs if value is not None]


def _collection(label: str, values: Sequence[str]) -> list[str]:
    return [f"  {label}[{index}]: {_text(value)}" for index, value in enumerate(values)]


def _ordered(values: Mapping[str, str], keys: tuple[str, ...]) -> tuple[tuple[str, str], ...]:
    return tuple((key, values[key]) for key in keys if key in values)


def _accepted_pairs(state: BranchState) -> tuple[tuple[str, Any], ...]:
    return (
        ("lifecycle", state.lifecycle.value),
        ("context_epoch", state.context.epoch),
        ("checkpoint_ref", state.context.checkpoint_ref),
        ("context_lineage", state.context.lineage),
        ("base_head", state.artifacts.base_head),
        ("worktree_head", state.artifacts.worktree_head),
        ("accepted_integration_head", state.artifacts.accepted_integration_head),
        ("dirty", state.artifacts.dirty),
    )


def _resource_pairs(state: BranchState) -> list[tuple[str, Any]]:
    """Recorded resource scalars; placeholders spend no item or byte caps."""
    pairs = ((key, getattr(state.resources, key)) for key in _COMPACT_RESOURCE_KEYS)
    return [(key, value) for key, value in pairs if value is not None and value != "unknown"]


def _mission_rows(state: BranchState, *, objective: bool) -> list[str]:
    # The compact frames omit ``objective``: it is in the immutable ``<cambium-task>`` head.
    mission = state.mission
    return [
        *(_scalars(("objective", mission.objective)) if objective else ()),
        *_collection("constraint", mission.constraints),
        *_collection("done_when", mission.done_when),
        *_collection("verification_contract", mission.verification_contract),
    ]


def _authority_rows(state: BranchState, *, compact: bool) -> list[str]:
    # Compact frames omit tool schemas (system prompt and native tools) and a
    # repo that only repeats the worktree.
    authority = state.authority
    repo = None if compact and authority.repo == authority.worktree else authority.repo
    return [
        *_scalars(("repo", repo), ("worktree", authority.worktree), ("branch", authority.branch)),
        *_collection("writable_scope", authority.writable_scope),
        *_collection("authorized_provider", authority.authorized_providers),
        *(() if compact else _collection("tool", authority.tools)),
    ]


def _open_rows(state: BranchState) -> list[str]:
    rows = [
        *_collection("obligation", sorted(state.control.open_obligations)),
        *_collection("blocker", sorted(state.control.blockers)),
    ]
    if state.context.last_error is not None:
        rows += _scalars(("context_status", f"stale: {state.context.last_error}"))
    return rows


def _child_usage_values(child: Child) -> list[str]:
    """Recorded provider attempts and estimate-field coverage, not billing.

    A child without recorded attempts keeps its compact row.
    """
    usage = child.usage
    if usage.calls <= 0:
        return []
    values = [f"calls={usage.calls}"]
    for label in _CHILD_USAGE_KEYS:
        if (count := getattr(usage, label)) > 0:
            values.append(f"{label}={count}")
    if usage.cost_estimate_calls or usage.estimated_cost_usd > 0:
        values.append(f"estimated_cost_usd={usage.estimated_cost_usd:.6g}")
    values.append(f"cost_estimate_coverage={usage.cost_estimate_calls}/{usage.calls}")
    if usage.cost_estimate_calls < usage.calls:
        coverage = "partial" if usage.cost_estimate_calls else "unknown"
        values.append(f"cost_estimate_status={coverage}")
    return values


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
        used += len(encoded) + 1
        if used > _CHILD_FILES_MAX_CHARS:
            break
        shown.append(encoded)
    if remaining := len(paths) - len(shown):
        shown.append(f"+{remaining}_more")
    return "files_changed=" + ",".join(shown)


def _child_row(child: Child) -> str:
    result = child.result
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
    if result is not None:
        values.append(f"result={_text(result.status)}")
    if child.accepted_artifact_head is not None:
        values.append(f"accepted_artifact_head={_text(child.accepted_artifact_head)}")
    elif result is not None and result.commits:
        values.append(f"commit={_text(result.commits[-1])}")
    if result is not None and (files := _child_files_token(result.files_changed)):
        values.append(files)
    return "  child: " + " ".join([*values, *_child_usage_values(child)])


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


def _full_sections(state: BranchState) -> dict[str, list[str]]:
    result = state.result
    resources, usage = state.resources, state.usage
    resource_pairs = [
        ("remaining_turns", resources.remaining_turns),
        ("remaining_wall_s", resources.remaining_wall_s),
        *_resource_pairs(state),
        *((label, getattr(usage, label)) for label in _USAGE_KEYS),
    ]
    return {
        "MISSION": _mission_rows(state, objective=True),
        "AUTHORITY": _authority_rows(state, compact=False),
        "ACCEPTED": [
            *_scalars(*_accepted_pairs(state)),
            *(
                _collection("verification", state.knowledge.verifications)
                or _scalars(("verification", "unknown"))
            ),
        ],
        "DELTA": _scalars(
            ("last_meaningful_delta", state.control.last_meaningful_delta),
            ("last_event", state.last_event_kind),
            ("current_tool", state.current_tool),
            ("result", result.status if result is not None else None),
            ("failure_reason", result.failure_reason if result is not None else None),
            ("summary", result.summary if result is not None else None),
        ),
        "OPEN": _open_rows(state),
        "CHILDREN": _children_rows(state),
        "RESOURCES": _scalars(*resource_pairs),
        "ANCHORS": _collection("anchor", sorted(state.anchors)) or _scalars(("anchor", "unknown")),
    }


def _continuation_marker(section: str) -> str:
    action = "branches" if section == "CHILDREN" else "tools"
    return f"  [truncated {section}; branch_history(action={action}) for recorded evidence]"


def _line_bytes(lines: list[str]) -> int:
    return len(("\n".join(lines) + "\n").encode("utf-8"))


def _bounded_section(section: str, rows: list[str], limits: SituationFrameLimits) -> list[str]:
    selected = rows[: limits.max_section_items]
    if len(rows) <= limits.max_section_items:
        if _line_bytes([section, *selected]) <= limits.max_section_bytes:
            return [section, *selected]
    marker = _continuation_marker(section)
    while selected and _line_bytes([section, *selected, marker]) > limits.max_section_bytes:
        selected.pop()
    if _line_bytes([section, marker]) > limits.max_section_bytes:
        raise ValueError(f"section byte cap for {section} is too small for its history anchor")
    return [section, *selected, marker]


def _bounded_rows(
    section: str, rows: Sequence[str], limits: SituationFrameLimits
) -> tuple[str, ...]:
    """Return the rendered non-marker rows that fit under ``limits``."""
    bounded = _bounded_section(section, list(rows), limits)
    return tuple(line for line in bounded[1:] if not line.startswith("  [truncated "))


def _tag(attributes: Mapping[str, Any]) -> str:
    encoded = " ".join(
        f'{key}="{html.escape(_raw_scalar(value)[:128], quote=True)}"'
        for key, value in attributes.items()
    )
    return f"<cambium-situation {encoded}>"


def _fit_frame(
    raw_sections: Mapping[str, list[str]],
    header: Callable[[list[str]], str],
    limits: SituationFrameLimits,
    structure: str,
) -> str:
    """Apply per-section caps, then collapse low-priority sections to fit the frame.

    Every collapsed section names an existing ``branch_history`` operation for
    retrieving recorded evidence; local watermarks are not tool arguments.
    """
    sections = {
        section: _bounded_section(section, rows, limits) for section, rows in raw_sections.items()
    }

    def lines() -> list[str]:
        payload = [line for rows in sections.values() for line in rows]
        return [header(payload), *payload, "</cambium-situation>"]

    for section in reversed(sections):
        if _line_bytes(lines()) <= limits.max_frame_bytes:
            break
        collapsed = [section, _continuation_marker(section)]
        if len(sections[section]) > 1 and sections[section] != collapsed:
            sections[section] = collapsed
    frame = lines()
    if _line_bytes(frame) > limits.max_frame_bytes:
        raise ValueError(f"whole-frame byte cap is too small for the {structure} frame structure")
    return "\n".join(frame) + "\n"


def render_situation_frame(state: BranchState, limits: SituationFrameLimits | None = None) -> str:
    """Render one deterministic, bounded SituationFrame with every section header."""

    def header(payload: list[str]) -> str:
        digest = hashlib.sha256("\n".join(payload).encode("utf-8")).hexdigest()
        return _tag(
            {
                "version": SITUATION_PROJECTION_VERSION,
                "source_watermark": state.source_watermark,
                "frame_sha256": digest,
                "branch_id": state.branch_id,
                "generation": state.generation,
                "context_epoch": state.context_epoch,
                "artifact_head": state.artifact_head,
                "missing_scalar": "unknown",
            }
        )

    return _fit_frame(_full_sections(state), header, limits or SituationFrameLimits(), "mandatory")


def _compact_accepted_scalars(state: BranchState) -> dict[str, str]:
    return {
        label: _text(value)
        for label, value in _accepted_pairs(state)
        if value is not None and not (label == "context_lineage" and value == "unknown")
    }


def _compact_delta_rows(state: BranchState) -> list[str]:
    delta = state.control.last_meaningful_delta
    last_event = state.last_event_kind
    current_tool = state.current_tool
    pairs: list[tuple[str, Any]] = [("last_meaningful_delta", delta)]
    if last_event is not None and (delta is None or last_event not in _REDUNDANT_DELTA_EVENTS):
        pairs.append(("last_event", last_event))
    if current_tool is not None and not (
        delta is not None and delta.startswith(f"tool {current_tool}:")
    ):
        pairs.append(("current_tool", current_tool))
    if state.result is not None:
        result = state.result
        pairs += [
            ("result", result.status),
            ("failure_reason", result.failure_reason),
            ("summary", result.summary),
        ]
    return _scalars(*pairs)


def _compact_resource_timers(state: BranchState) -> list[str]:
    wall = state.resources.remaining_wall_s
    return _scalars(
        ("remaining_turns", state.resources.remaining_turns),
        ("remaining_wall_s", None if wall is None else round(wall)),
    )


def snapshot_from_state(state: BranchState) -> SituationSnapshot:
    """Project one ``BranchState`` into its epoch-comparable snapshot."""
    base_head = state.artifacts.base_head
    return SituationSnapshot(
        mission_rows=tuple(_mission_rows(state, objective=False)),
        authority_rows=tuple(_authority_rows(state, compact=True)),
        accepted_scalars=tuple(_compact_accepted_scalars(state).items()),
        verifications=tuple(_collection("verification", state.knowledge.verifications)),
        open_rows=tuple(_open_rows(state)),
        children_rows=tuple(_children_rows(state)),
        resource_scalars=tuple((key, _text(value)) for key, value in _resource_pairs(state)),
        anchors=tuple(_text(anchor) for anchor in sorted(state.anchors)),
        task_base=_text(base_head) if base_head is not None else None,
    )


def _child_row_id(row: str) -> str | None:
    match = _CHILD_BRANCH_ID_RE.match(row)
    return match.group(1) if match is not None else None


def _situation_blocks_with_truncation(
    messages: Sequence[Mapping[str, Any]],
) -> list[tuple[dict[str, str], dict[str, list[str]], set[str]]]:
    """Return each user message's first complete frame with truncated section names."""
    blocks: list[tuple[dict[str, str], dict[str, list[str]], set[str]]] = []
    for message in messages:
        content = message.get("content")
        if (
            message.get("role") != "user"
            or not isinstance(content, str)
            or not content.startswith("<cambium-loop-state>")
            or not content.endswith("</cambium-loop-state>")
        ):
            continue
        lines = content.splitlines()
        opening = (i for i, line in enumerate(lines) if line.startswith("<cambium-situation "))
        start = next(opening, None)
        if start is None or not lines[start].endswith(">"):
            continue
        try:
            end = lines.index("</cambium-situation>", start + 1)
        except ValueError:
            continue
        sections: dict[str, list[str]] = {}
        current_name: str | None = None
        truncated_sections: set[str] = set()
        for line in lines[start + 1 : end]:
            if line in SECTION_ORDER:
                current_name = line
                sections[current_name] = []
            elif current_name is not None:
                if line.startswith("  [truncated "):
                    truncated_sections.add(current_name)
                else:
                    sections[current_name].append(line)
        for name in truncated_sections:
            if not sections.get(name):
                sections.pop(name, None)
        attrs = {key: html.unescape(value) for key, value in _TAG_ATTR_RE.findall(lines[start])}
        blocks.append((attrs, sections, truncated_sections))
    return blocks


def _situation_blocks(
    messages: Sequence[Mapping[str, Any]],
) -> list[tuple[dict[str, str], dict[str, list[str]]]]:
    """Return each user message's first complete frame as (attributes, sections)."""
    return [
        (attrs, sections)
        for attrs, sections, _truncated in _situation_blocks_with_truncation(messages)
    ]


def _section_rows(
    sections: Mapping[str, list[str]],
    section: str,
    base: tuple[str, ...],
    ignore: tuple[str, ...] = (),
) -> tuple[str, ...]:
    if section not in sections:
        return base
    rows = sections[section]
    if rows == [_CLEARED]:
        return ()
    return tuple(row for row in rows if not row.startswith(ignore))


def _merge_accepted(
    base: SituationSnapshot, rows: Sequence[str], *, is_epoch: bool
) -> tuple[dict[str, str], tuple[str, ...]]:
    scalars = dict(base.accepted_scalars)
    verifications: list[str] = []
    saw_verification = False
    for row in rows:
        indexed = _INDEXED_ITEM_RE.match(row)
        scalar = _SCALAR_ROW_RE.match(row)
        if indexed is not None and indexed.group(1) == "verification":
            saw_verification = True
            verifications.append(row)
        elif scalar is None:
            continue
        elif scalar.group(1) == "verification":
            saw_verification = True
            if scalar.group(2) not in {"none", "unknown"}:
                verifications.append(row)
        elif scalar.group(1) in _COMPACT_ACCEPTED_KEYS:
            label, value = scalar.groups()
            if value == "unknown":
                scalars.pop(label, None)
            else:
                scalars[label] = value
    if is_epoch and "base_head" in scalars:
        # The epoch baseline omits heads equal to base_head and names others unknown.
        for key in _DERIVED_HEADS:
            if f"  {key}: unknown" not in rows:
                scalars.setdefault(key, scalars["base_head"])
    return scalars, tuple(verifications) if saw_verification else base.verifications


def _merge_children(base: tuple[str, ...], rows: Sequence[str]) -> tuple[str, ...]:
    if rows and rows[0] == _CLEARED:
        return tuple(rows[1:])
    ordered = list(base)
    positions = {
        branch_id: i
        for i, row in enumerate(ordered)
        if (branch_id := _child_row_id(row)) is not None
    }
    for row in rows:
        branch_id = _child_row_id(row)
        if branch_id is not None and branch_id in positions:
            ordered[positions[branch_id]] = row
            continue
        if branch_id is not None:
            positions[branch_id] = len(ordered)
        ordered.append(row)
    return tuple(ordered)


def _merge_resources(base: SituationSnapshot, rows: Sequence[str]) -> dict[str, str]:
    scalars = dict(base.resource_scalars)
    for row in rows:
        match = _SCALAR_ROW_RE.match(row)
        if match is None or match.group(1) not in _COMPACT_RESOURCE_KEYS:
            continue
        label, value = match.groups()
        if value == "unknown":
            scalars.pop(label, None)
        else:
            scalars[label] = value
    return scalars


def _merge_anchors(base: tuple[str, ...], rows: Sequence[str]) -> tuple[str, ...]:
    if rows and rows[0] == _CLEARED:
        anchors: list[str] = []
        rows = rows[1:]
    else:
        anchors = list(base)
    for row in rows:
        match = _INDEXED_ITEM_RE.match(row)
        if match is not None and match.group(1) == "anchor" and match.group(2) not in anchors:
            anchors.append(match.group(2))
    return tuple(anchors)


def _without_repeated_repo(rows: tuple[str, ...]) -> tuple[str, ...]:
    """Drop a legacy ``repo`` row that only repeats the worktree."""
    prefix = "  worktree: "
    worktree = next((row[len(prefix) :] for row in rows if row.startswith(prefix)), None)
    return rows if worktree is None else tuple(row for row in rows if row != f"  repo: {worktree}")


def _apply_frame(
    previous: SituationSnapshot | None,
    sections: Mapping[str, list[str]],
    truncated_sections: set[str] | None = None,
) -> SituationSnapshot:
    """Fold one rendered frame into a snapshot: an epoch baseline when ``previous`` is None."""
    is_epoch = previous is None
    base = previous or SituationSnapshot()
    truncated = truncated_sections or set()
    accepted, verifications = dict(base.accepted_scalars), base.verifications
    if "ACCEPTED" in sections:
        accepted, verifications = _merge_accepted(base, sections["ACCEPTED"], is_epoch=is_epoch)
    children = base.children_rows
    if "CHILDREN" in sections:
        rows = sections["CHILDREN"]
        children = tuple(rows) if is_epoch else _merge_children(base.children_rows, rows)
    resources = dict(base.resource_scalars)
    if "RESOURCES" in sections:
        resources = _merge_resources(base, sections["RESOURCES"])
    authority = _section_rows(sections, "AUTHORITY", base.authority_rows, ("  tool[",))
    anchors_rows = sections.get("ANCHORS", ())
    if is_epoch:
        anchors_truncated = "ANCHORS" in truncated
    elif anchors_rows and anchors_rows[0] == _CLEARED:
        anchors_truncated = "ANCHORS" in truncated
    else:
        anchors_truncated = base.anchors_truncated or ("ANCHORS" in truncated)
    return SituationSnapshot(
        mission_rows=_section_rows(sections, "MISSION", base.mission_rows, ("  objective: ",)),
        authority_rows=_without_repeated_repo(authority) if "AUTHORITY" in sections else authority,
        accepted_scalars=_ordered(accepted, _COMPACT_ACCEPTED_KEYS),
        verifications=verifications,
        open_rows=_section_rows(sections, "OPEN", base.open_rows),
        children_rows=children,
        resource_scalars=_ordered(resources, _COMPACT_RESOURCE_KEYS),
        anchors=_merge_anchors(base.anchors, anchors_rows),
        task_base=accepted.get("task_base") or base.task_base or accepted.get("base_head"),
        anchors_truncated=anchors_truncated,
    )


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
    expected = {
        "branch_id": _raw_scalar(branch_id)[:128],
        "context_epoch": _raw_scalar(context_epoch)[:128],
    }
    snapshot: SituationSnapshot | None = None
    for attrs, sections, truncated in _situation_blocks_with_truncation(messages):
        if any(attrs.get(key) != value for key, value in expected.items()):
            continue
        if attrs.get("mode", "epoch") != "delta":
            snapshot = _apply_frame(None, sections, truncated)
        elif snapshot is not None:
            snapshot = _apply_frame(snapshot, sections, truncated)
    return snapshot


def _render_compact_frame(
    state: BranchState,
    mode: str,
    raw_sections: Mapping[str, list[str]],
    limits: SituationFrameLimits | None,
) -> str:
    attributes: dict[str, Any] = {
        "version": SITUATION_PROJECTION_VERSION,
        "mode": mode,
        "source_watermark": state.source_watermark,
        "branch_id": state.branch_id,
        **({"generation": state.generation} if mode == "epoch" else {}),
        "context_epoch": state.context_epoch,
    }
    header = _tag(attributes)
    present = {section: raw_sections[section] for section in SECTION_ORDER if raw_sections[section]}
    return _fit_frame(present, lambda _payload: header, limits or SituationFrameLimits(), "compact")


def _epoch_accepted_rows(state: BranchState) -> list[str]:
    scalars = _compact_accepted_scalars(state)
    base_head = scalars.get("base_head")
    rows: list[str] = []
    for key in _COMPACT_ACCEPTED_KEYS:
        value = scalars.get(key)
        if base_head is not None and key in _DERIVED_HEADS:
            if value != base_head:
                rows.append(f"  {key}: {'unknown' if value is None else value}")
        elif value is not None:
            rows.append(f"  {key}: {value}")
    return [*rows, *_collection("verification", state.knowledge.verifications)]


def render_epoch_situation_frame(
    state: BranchState, limits: SituationFrameLimits | None = None
) -> str:
    """Render one compact per-epoch baseline frame for worker turns.

    Emits static/invariant fields (``AUTHORITY``, ``ANCHORS``, accepted base
    heads) once per epoch while omitting ``MISSION.objective`` (already in the
    immutable ``<cambium-task>`` head) and ``AUTHORITY.tools`` (already in the
    system prompt and native tool list).
    """
    raw_sections = {
        "MISSION": _mission_rows(state, objective=False),
        "AUTHORITY": _authority_rows(state, compact=True),
        "ACCEPTED": _epoch_accepted_rows(state),
        "DELTA": _compact_delta_rows(state),
        "OPEN": _open_rows(state),
        "CHILDREN": _children_rows(state),
        "RESOURCES": [*_compact_resource_timers(state), *_scalars(*_resource_pairs(state))],
        "ANCHORS": _collection("anchor", sorted(state.anchors)),
    }
    return _render_compact_frame(state, "epoch", raw_sections, limits)


def _changed_or_cleared(
    current: tuple[str, ...],
    previous: tuple[str, ...],
    *,
    section: str,
    limits: SituationFrameLimits,
) -> list[str]:
    if _bounded_rows(section, current, limits) == _bounded_rows(section, previous, limits):
        return []
    return list(current) if current else [_CLEARED]


def _delta_accepted_rows(
    state: BranchState,
    current: SituationSnapshot,
    previous: SituationSnapshot,
    *,
    include_git_state: bool,
    limits: SituationFrameLimits,
) -> list[str]:
    prev_map = dict(previous.accepted_scalars)
    curr_map = dict(current.accepted_scalars)
    # Keep the epoch's original base visible once base_head advances past it.
    task_base = previous.task_base or prev_map.get("base_head")
    curr_base = curr_map.get("base_head")
    if curr_base is not None and task_base is not None and curr_base != task_base:
        curr_map["task_base"] = task_base
    rows: list[str] = []
    for key in _COMPACT_ACCEPTED_KEYS:
        curr_val, prev_val = curr_map.get(key), prev_map.get(key)
        # Local-event baselines lack rendered Git facts: repeat them when they
        # differ from base_head, except a worktree_head the baseline implies.
        forced = include_git_state and curr_val is not None
        if forced and key == "worktree_head" and prev_val is None and curr_val == curr_base:
            continue
        forced = forced and (key == "dirty" or (key in _DERIVED_HEADS and curr_val != curr_base))
        if forced or curr_val != prev_val:
            rows.append(f"  {key}: {'unknown' if curr_val is None else curr_val}")
    prev_verifs = _bounded_rows("ACCEPTED", previous.verifications, limits)
    curr_delta_verifs = _bounded_rows("ACCEPTED", current.verifications, limits)
    curr_epoch_verifs = tuple(
        row
        for row in _bounded_rows("ACCEPTED", _epoch_accepted_rows(state), limits)
        if row.startswith("  verification[")
    )
    if prev_verifs not in (curr_delta_verifs, curr_epoch_verifs):
        rows += current.verifications or ["  verification: none"]
    return rows


def _delta_children_rows(
    current: SituationSnapshot,
    previous: SituationSnapshot,
    *,
    limits: SituationFrameLimits,
) -> list[str]:
    bounded_current = _bounded_rows("CHILDREN", current.children_rows, limits)
    bounded_previous = _bounded_rows("CHILDREN", previous.children_rows, limits)
    if bounded_current == bounded_previous:
        return []
    if not current.children_rows:
        return [_CLEARED]
    prev_by_id = {
        branch_id: row
        for row in previous.children_rows
        if (branch_id := _child_row_id(row)) is not None
    }
    curr_ids = {
        branch_id for row in current.children_rows if (branch_id := _child_row_id(row)) is not None
    }
    if not prev_by_id.keys() <= curr_ids:
        return [_CLEARED, *bounded_current]
    return [
        row
        for row in bounded_current
        if (branch_id := _child_row_id(row)) is None or prev_by_id.get(branch_id) != row
    ]


def _delta_anchor_rows(
    state: BranchState,
    previous: SituationSnapshot,
    *,
    limits: SituationFrameLimits,
) -> list[str]:
    curr_anchors = tuple(_text(anchor) for anchor in sorted(state.anchors))
    prev_anchors = set(previous.anchors)
    curr_rows = [f"  anchor[{index}]: {value}" for index, value in enumerate(curr_anchors)]
    bounded_current = _bounded_rows("ANCHORS", curr_rows, limits)
    if not prev_anchors <= set(curr_anchors):
        if not curr_anchors:
            return [_CLEARED]
        return [_CLEARED, *bounded_current]
    if previous.anchors_truncated:
        prev_rows = [f"  anchor[{index}]: {value}" for index, value in enumerate(previous.anchors)]
        if bounded_current == _bounded_rows("ANCHORS", prev_rows, limits):
            return []
    missing = [value for value in curr_anchors if value not in prev_anchors]
    return [f"  anchor[{index}]: {value}" for index, value in enumerate(missing)]


def render_delta_situation_frame(
    state: BranchState,
    previous: SituationSnapshot | BranchState,
    limits: SituationFrameLimits | None = None,
    *,
    include_git_state: bool = False,
) -> str:
    """Render one compact per-turn delta frame relative to ``previous``."""
    if isinstance(previous, BranchState):
        previous = snapshot_from_state(previous)
    current = snapshot_from_state(state)
    prev_resources = dict(previous.resource_scalars)
    curr_resources = dict(current.resource_scalars)
    active_limits = limits or SituationFrameLimits()
    raw_sections = {
        "MISSION": _changed_or_cleared(
            current.mission_rows, previous.mission_rows, section="MISSION", limits=active_limits
        ),
        "AUTHORITY": _changed_or_cleared(
            current.authority_rows,
            previous.authority_rows,
            section="AUTHORITY",
            limits=active_limits,
        ),
        "ACCEPTED": _delta_accepted_rows(
            state,
            current,
            previous,
            include_git_state=include_git_state,
            limits=active_limits,
        ),
        "DELTA": _compact_delta_rows(state),
        "OPEN": _changed_or_cleared(
            current.open_rows, previous.open_rows, section="OPEN", limits=active_limits
        ),
        "CHILDREN": _delta_children_rows(current, previous, limits=active_limits),
        "RESOURCES": [
            *_compact_resource_timers(state),
            *(
                f"  {key}: {curr_resources.get(key, 'unknown')}"
                for key in _COMPACT_RESOURCE_KEYS
                if curr_resources.get(key) != prev_resources.get(key)
            ),
        ],
        "ANCHORS": _delta_anchor_rows(state, previous, limits=active_limits),
    }
    return _render_compact_frame(state, "delta", raw_sections, active_limits)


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
