"""Append-only semantic summaries for cache-friendly agent context trunks.

The active context is a stable two-message head, followed by immutable summary
entries and a small raw working tail. Every summary entry covers one disjoint
raw tail exactly once; previous summaries are never summarized again.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from dataclasses import field as dataclass_field
from typing import Any

from cambium.jsonutil import reject_duplicate_keys, reject_json_constant

SUMMARY_ENTRY_OPEN = "<cambium-summary-entry>\n"
SUMMARY_ENTRY_CLOSE = "\n</cambium-summary-entry>"
SUMMARY_ENTRY_PROVENANCE = "cambium-summary-provenance: rendered-v1\n"
SUMMARY_CONTROL_OPEN = "<cambium-summary-control>\n"
SUMMARY_CONTROL_CLOSE = "\n</cambium-summary-control>"

SUMMARY_MAX_ITEMS = 32
SUMMARY_MAX_TEXT_BYTES = 2_000
SUMMARY_MAX_ENTRY_BYTES = 24 * 1024
SUMMARY_MAX_VERBATIM_ITEMS = 4
SUMMARY_MAX_VERBATIM_ITEM_BYTES = 512
SUMMARY_MAX_VERBATIM_BYTES = 1_536
SUMMARY_VERBATIM_FIELD = "verbatim_evidence"
SUMMARY_MAX_COERCE_DEPTH = 64
SUMMARY_TRUNCATION_MARKER = "…[truncated]"
_SUMMARY_DIGEST_LENGTH = 64
_SUMMARY_DEEP_PLACEHOLDER = "<deep:unrepresentable>"
_K0_OBJECTIVE = "CAST K0 active semantic projection"

SUMMARY_FINDING_PRESERVATION_CONTRACT = (
    "PRESERVE concrete file:line references encountered; defect hypotheses with evidence "
    "for/against; "
    "approaches tried and outcomes; exact reproduction steps/status; expensive-to-re-derive "
    "tool findings (measurements, test results, thresholds); and open questions with what "
    "is needed to answer them. For open_items, state the NEXT ACTION precisely, naming "
    "which file, symbol, or exact lines to inspect next and the evidence needed; never "
    "repeat a vague goal verbatim. If evidence had to be dropped for space, note in "
    "outcome or open_items what was dropped so it can be re-derived; never add extra JSON keys."
)

SUMMARY_LIST_FIELDS = (
    "decisions_added",
    "decisions_superseded",
    "facts_added",
    "facts_invalidated",
    "files_and_symbols_changed",
    "verification_results",
    "relevant_failed_approaches",
    "open_items",
    "open_items_resolved",
    "verification_invalidated",
    "verbatim_evidence",
)
_SUMMARY_LIST_FIELD_SET = frozenset(SUMMARY_LIST_FIELDS)
SUMMARY_ENTRY_FIELDS = frozenset(
    {
        "type",
        "sequence",
        "source_sha256",
        "source_message_count",
        "through_turn",
        "objective",
        "outcome",
        *SUMMARY_LIST_FIELDS,
    }
)
_REQUIRED_SCALAR_FIELDS = SUMMARY_ENTRY_FIELDS - _SUMMARY_LIST_FIELD_SET
_SUMMARY_FORBIDDEN_MARKERS = (
    SUMMARY_ENTRY_OPEN.strip(),
    SUMMARY_ENTRY_CLOSE.strip(),
    SUMMARY_ENTRY_PROVENANCE.strip(),
    SUMMARY_CONTROL_OPEN.strip(),
    SUMMARY_CONTROL_CLOSE.strip(),
)
_SAFE_CONTRACT_MESSAGES = frozenset(
    {
        "summary response must be non-empty JSON",
        "summary response must be exactly one JSON object",
        "summary response contains unknown fields; use only the requested schema fields",
        "summary entry contains unknown fields; use only the requested schema fields",
        "summary entry must be a JSON object",
        "summary entry type must be 'summary_entry'",
        "summary entry source_sha256 must be lowercase sha256 hex",
        "summary entry verbatim_evidence requires the supplied raw tail",
        "summary data is not canonical JSON",
        "supplied raw tail does not match the summary expectation",
        "summary response could not be normalized",
        "summary response objective must not use the reserved K0 sentinel",
        "summary entry contains duplicate JSON fields",
        "summary entry contains non-standard JSON constant",
    }
)
_SAFE_CONTRACT_RULES = frozenset(
    {
        "must be a string",
        "must be non-empty",
        "must be valid UTF-8",
        "must be a list",
        "must be a positive integer",
        "must be a non-negative integer",
        "is not present in the raw tail",
        "cannot fit the truncation marker within the byte cap",
    }
)
_FORBIDDEN_MARKER_RULES = frozenset(
    f"must not contain the reserved marker {marker!r}" for marker in _SUMMARY_FORBIDDEN_MARKERS
)


class SummaryTrunkError(ValueError):
    """A summary trunk, control block, or model-produced entry is invalid."""


class InvalidVerbatimEvidence(SummaryTrunkError):
    """One optional verbatim item is not a byte-exact excerpt of the raw tail."""

    def __init__(self, index: int, message: str | None = None) -> None:
        self.index = index
        super().__init__(
            message or f"summary entry verbatim_evidence[{index}] is not present in the raw tail"
        )


def summary_contract_reason(error: SummaryTrunkError) -> str:
    """Expose only allowlisted validation facts to durable logs and model repair."""
    fallback = "summary response violates the summary contract"
    message = str(error)
    if len(message) > 512:
        return fallback
    if message in _SAFE_CONTRACT_MESSAGES:
        return message
    missing_prefix = "summary entry is missing required fields: "
    if message.startswith(missing_prefix):
        missing = set(message.removeprefix(missing_prefix).split(", "))
        if missing <= _REQUIRED_SCALAR_FIELDS:
            return missing_prefix + ", ".join(sorted(missing))
        return fallback
    prefix = "summary entry "
    if not message.startswith(prefix):
        return fallback
    location, _, rule = message.removeprefix(prefix).partition(" ")
    match = re.fullmatch(r"([a-z_]+)(?:\[([0-9]{1,2})\])?", location)
    if match is None or match[1] not in SUMMARY_ENTRY_FIELDS:
        return fallback
    field, index = match.groups()
    if index is not None and (
        field not in _SUMMARY_LIST_FIELD_SET or int(index) >= SUMMARY_MAX_ITEMS
    ):
        return fallback
    if rule in _SAFE_CONTRACT_RULES:
        return f"{prefix}{location} {rule}"
    if rule == "exceeds the item cap":
        cap = SUMMARY_MAX_VERBATIM_ITEMS if field == SUMMARY_VERBATIM_FIELD else SUMMARY_MAX_ITEMS
        return f"{prefix}{location} exceeds the item cap ({cap} items)"
    if rule == "exceeds the byte cap" and field == SUMMARY_VERBATIM_FIELD:
        cap = SUMMARY_MAX_VERBATIM_ITEM_BYTES if index is not None else SUMMARY_MAX_VERBATIM_BYTES
        return f"{prefix}{location} exceeds the byte cap ({cap} UTF-8 bytes)"
    if rule in _FORBIDDEN_MARKER_RULES:
        return f"{prefix}{location} must not contain reserved summary markers"
    return fallback


@dataclass(frozen=True, slots=True)
class SummaryEntry:
    """One immutable semantic delta over one exact raw message range."""

    type: str
    sequence: int
    source_sha256: str
    source_message_count: int
    through_turn: int
    objective: str
    outcome: str
    decisions_added: tuple[str, ...]
    decisions_superseded: tuple[str, ...]
    facts_added: tuple[str, ...]
    facts_invalidated: tuple[str, ...]
    files_and_symbols_changed: tuple[str, ...]
    verification_results: tuple[str, ...]
    relevant_failed_approaches: tuple[str, ...]
    open_items: tuple[str, ...]
    open_items_resolved: tuple[str, ...] = ()
    verification_invalidated: tuple[str, ...] = ()
    verbatim_evidence: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class SummaryExpectation:
    """Values stamped onto the validated summary entry for the selected raw range."""

    sequence: int
    source_sha256: str
    source_message_count: int
    through_turn: int
    raw_tail: tuple[str, ...] = dataclass_field(default=(), repr=False, compare=False)


@dataclass(frozen=True, slots=True)
class K0Projection:
    """Materialized active semantic state carried into a new CAST cache epoch."""

    decisions: tuple[str, ...]
    facts: tuple[str, ...]
    constraints: tuple[str, ...]
    verification_state: tuple[str, ...]
    open_work: tuple[str, ...]
    verbatim_evidence: tuple[str, ...]
    files_and_symbols_changed: tuple[str, ...] = ()

    @property
    def verification_results(self) -> tuple[str, ...]:
        return self.verification_state

    @property
    def open_items(self) -> tuple[str, ...]:
        return self.open_work

    def as_mapping(self) -> dict[str, list[str]]:
        return {
            "decisions": list(self.decisions),
            "facts": list(self.facts),
            "constraints": list(self.constraints),
            "verification_state": list(self.verification_state),
            "open_work": list(self.open_work),
            "verbatim_evidence": list(self.verbatim_evidence),
            "files_and_symbols_changed": list(self.files_and_symbols_changed),
        }


def _canonical_json_bytes(value: Any) -> bytes:
    try:
        return json.dumps(
            value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
        ).encode("utf-8")
    except (TypeError, ValueError, UnicodeEncodeError, RecursionError) as exc:
        raise SummaryTrunkError("summary data is not canonical JSON") from exc


def _copy_message(value: Any, location: str) -> dict[str, str]:
    if not isinstance(value, Mapping) or set(value) not in (
        {"role", "content"},
        {"role", "content", "phase"},
    ):
        raise SummaryTrunkError(f"{location} must have role/content and optional phase")
    role, content = value.get("role"), value.get("content")
    if role not in {"system", "user", "assistant", "tool"}:
        raise SummaryTrunkError(f"{location}.role is invalid")
    if not isinstance(content, str):
        raise SummaryTrunkError(f"{location}.content must be a string")
    if "phase" in value and (
        role != "assistant" or value["phase"] not in {"commentary", "final_answer"}
    ):
        raise SummaryTrunkError(f"{location}.phase is invalid")
    return dict(value)


def raw_tail_sha256(messages: Sequence[Mapping[str, Any]]) -> str:
    """Content identity of the exact ordered raw tail being summarized."""
    copied = [_copy_message(m, f"raw_tail[{i}]") for i, m in enumerate(messages)]
    return hashlib.sha256(_canonical_json_bytes(copied)).hexdigest()


_SUMMARY_LIST_TRIM_ORDER = (
    "relevant_failed_approaches",
    "verification_results",
    "files_and_symbols_changed",
    "facts_invalidated",
    "facts_added",
    "decisions_superseded",
    "decisions_added",
    "open_items_resolved",
    "verification_invalidated",
    "open_items",
    "verbatim_evidence",
)
_SUMMARY_TEXT_TRIM_ORDER = (*SUMMARY_LIST_FIELDS, "objective", "outcome")


def _reject_forbidden_markers(value: str, field: str, *, verbatim_index: int | None = None) -> None:
    for marker in _SUMMARY_FORBIDDEN_MARKERS:
        if marker and marker in value:
            message = f"summary entry {field} must not contain the reserved marker {marker!r}"
            if verbatim_index is not None:
                raise InvalidVerbatimEvidence(verbatim_index, message)
            raise SummaryTrunkError(message)


def _truncate_text(value: str, field: str, *, max_bytes: int) -> str:
    try:
        encoded = value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise SummaryTrunkError(f"summary entry {field} must be valid UTF-8") from exc
    if len(encoded) <= max_bytes:
        return value
    marker_bytes = SUMMARY_TRUNCATION_MARKER.encode("utf-8")
    if max_bytes < len(marker_bytes):
        raise SummaryTrunkError(
            f"summary entry {field} cannot fit the truncation marker within the byte cap"
        )
    return (
        encoded[: max_bytes - len(marker_bytes)].decode("utf-8", errors="ignore")
        + SUMMARY_TRUNCATION_MARKER
    )


def _bounded_text(value: Any, field: str, *, allow_empty: bool = False) -> str:
    if not isinstance(value, str):
        raise SummaryTrunkError(f"summary entry {field} must be a string")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        value = value.encode("utf-8", errors="backslashreplace").decode("utf-8")
    if not allow_empty and not value.strip():
        raise SummaryTrunkError(f"summary entry {field} must be non-empty")
    _reject_forbidden_markers(value, field)
    return _truncate_text(value, field, max_bytes=SUMMARY_MAX_TEXT_BYTES)


def _coerced_summary_text(item: Any) -> Any:
    """Coerce one untrusted non-string summary item to bounded JSON text."""
    if isinstance(item, str):
        return item
    pending: list[tuple[Any, int]] = [(item, 0)]
    seen: set[int] = set()
    while pending:
        candidate, depth = pending.pop()
        if depth > SUMMARY_MAX_COERCE_DEPTH:
            return _SUMMARY_DEEP_PLACEHOLDER
        if isinstance(candidate, Mapping | list | tuple):
            ident = id(candidate)
            if ident in seen:
                return _SUMMARY_DEEP_PLACEHOLDER
            seen.add(ident)
            children = candidate.values() if isinstance(candidate, Mapping) else candidate
            pending.extend((child, depth + 1) for child in children)
    try:
        return json.dumps(item, sort_keys=True, ensure_ascii=False, allow_nan=False)
    except (TypeError, ValueError, UnicodeEncodeError, RecursionError):
        return _SUMMARY_DEEP_PLACEHOLDER


def _bounded_items(value: Any, field: str) -> tuple[str, ...]:
    if isinstance(value, tuple | list):
        items_raw: list[Any] = list(value)
    else:
        items_raw = [] if value is None else [value]
    if len(items_raw) > SUMMARY_MAX_ITEMS:
        raise SummaryTrunkError(f"summary entry {field} exceeds the item cap")
    items: list[str] = []
    for idx, item in enumerate(items_raw):
        coerced = _coerced_summary_text(item)
        if isinstance(coerced, str):
            coerced = coerced.strip()
            if not coerced:
                continue
        items.append(_bounded_text(coerced, f"{field}[{idx}]"))
    return tuple(items)


def _bounded_verbatim_items(value: Any) -> tuple[str, ...]:
    field = SUMMARY_VERBATIM_FIELD
    if isinstance(value, tuple | list):
        items_raw = list(value)
    elif value is None:
        items_raw = []
    else:
        raise SummaryTrunkError(f"summary entry {field} must be a list")
    if len(items_raw) > SUMMARY_MAX_VERBATIM_ITEMS:
        raise SummaryTrunkError(f"summary entry {field} exceeds the item cap")

    items: list[str] = []
    total_bytes = 0
    for idx, item in enumerate(items_raw):
        loc = f"{field}[{idx}]"
        if not isinstance(item, str):
            raise SummaryTrunkError(f"summary entry {loc} must be a string")
        if not item.strip():
            raise SummaryTrunkError(f"summary entry {loc} must be non-empty")
        try:
            item_bytes = len(item.encode("utf-8"))
        except UnicodeEncodeError as exc:
            raise SummaryTrunkError(f"summary entry {loc} must be valid UTF-8") from exc
        _reject_forbidden_markers(item, loc, verbatim_index=idx)
        if item_bytes > SUMMARY_MAX_VERBATIM_ITEM_BYTES:
            raise SummaryTrunkError(f"summary entry {loc} exceeds the byte cap")
        total_bytes += item_bytes
        if total_bytes > SUMMARY_MAX_VERBATIM_BYTES:
            raise SummaryTrunkError(f"summary entry {field} exceeds the byte cap")
        items.append(item)
    return tuple(items)


def _validate_verbatim_evidence(items: Sequence[str], raw_tail_contents: Sequence[str]) -> None:
    if not items:
        return
    if not raw_tail_contents:
        raise SummaryTrunkError("summary entry verbatim_evidence requires the supplied raw tail")
    for idx, item in enumerate(items):
        _reject_forbidden_markers(item, f"{SUMMARY_VERBATIM_FIELD}[{idx}]", verbatim_index=idx)
        if not any(item in content for content in raw_tail_contents):
            raise InvalidVerbatimEvidence(idx)


def _positive_int(value: Any, field: str, *, allow_zero: bool = False) -> int:
    minimum = 0 if allow_zero else 1
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        qualifier = "non-negative" if allow_zero else "positive"
        raise SummaryTrunkError(f"summary entry {field} must be a {qualifier} integer")
    return value


def _validated_entry_from_mapping(value: Any) -> SummaryEntry:
    if not isinstance(value, Mapping):
        raise SummaryTrunkError("summary entry must be a JSON object")
    if set(value) - SUMMARY_ENTRY_FIELDS:
        raise SummaryTrunkError(
            "summary entry contains unknown fields; use only the requested schema fields"
        )
    missing = sorted(_REQUIRED_SCALAR_FIELDS - set(value))
    if missing:
        raise SummaryTrunkError(f"summary entry is missing required fields: {', '.join(missing)}")
    if value.get("type") != "summary_entry":
        raise SummaryTrunkError("summary entry type must be 'summary_entry'")
    digest = value.get("source_sha256")
    if (
        not isinstance(digest, str)
        or len(digest) != _SUMMARY_DIGEST_LENGTH
        or any(ch not in "0123456789abcdef" for ch in digest)
    ):
        raise SummaryTrunkError("summary entry source_sha256 must be lowercase sha256 hex")
    kwargs: dict[str, Any] = {"type": "summary_entry", "source_sha256": digest}
    for field in ("sequence", "source_message_count", "through_turn"):
        kwargs[field] = _positive_int(value.get(field), field)
    for field in ("objective", "outcome"):
        kwargs[field] = _bounded_text(value.get(field), field)
    for field in SUMMARY_LIST_FIELDS:
        raw_list = value.get(field, [])
        kwargs[field] = (
            _bounded_verbatim_items(raw_list)
            if field == SUMMARY_VERBATIM_FIELD
            else _bounded_items(raw_list, field)
        )
    return SummaryEntry(**kwargs)


def _entry_from_mapping(value: Any, *, prefer_newest: bool = False) -> SummaryEntry:
    return _fit_entry_size(_validated_entry_from_mapping(value), prefer_newest=prefer_newest)


def _entry_size_bytes(entry: SummaryEntry) -> int:
    return len(_canonical_json_bytes(entry_mapping(entry)))


def _replace_field_item(
    entry: SummaryEntry, field: str, index: int | None, new_text: str
) -> SummaryEntry:
    if index is None:
        changes: dict[str, Any] = {field: new_text}
        return replace(entry, **changes)
    values = list(getattr(entry, field))
    values[index] = new_text
    changes = {field: tuple(values)}
    return replace(entry, **changes)


def _shrink_entry_text_field(entry: SummaryEntry, field: str, index: int | None) -> SummaryEntry:
    current = getattr(entry, field)
    current_field = f"{field}[{index}]" if index is not None else field
    current_value = current[index] if index is not None else current
    marker_bytes = len(SUMMARY_TRUNCATION_MARKER.encode("utf-8"))
    total_bytes = len(current_value.encode("utf-8"))
    if total_bytes <= marker_bytes:
        return entry

    candidate = _replace_field_item(
        entry, field, index, _truncate_text(current_value, current_field, max_bytes=marker_bytes)
    )
    if _entry_size_bytes(candidate) > SUMMARY_MAX_ENTRY_BYTES:
        return candidate

    low, high, best = marker_bytes, total_bytes, candidate
    while low <= high:
        limit = (low + high) // 2
        trial = _replace_field_item(
            entry, field, index, _truncate_text(current_value, current_field, max_bytes=limit)
        )
        if _entry_size_bytes(trial) <= SUMMARY_MAX_ENTRY_BYTES:
            best, low = trial, limit + 1
        else:
            high = limit - 1
    return best


def _fallback_entry(entry: SummaryEntry, *, prefer_newest: bool = False) -> SummaryEntry:
    dropped = [f for f in SUMMARY_LIST_FIELDS if f != "open_items" and getattr(entry, f)]
    if len(entry.open_items) > 1:
        dropped.append("open_items[:-1]" if prefer_newest else "open_items[1:]")
    if not dropped:
        dropped.append("oversized summary content")
    retained_open = entry.open_items[-1:] if prefer_newest else entry.open_items[:1]
    retained = (
        ("objective and open_items[-1]" if prefer_newest else "objective and open_items[0]")
        if entry.open_items
        else "objective"
    )
    note = f"{SUMMARY_TRUNCATION_MARKER} dropped {', '.join(dropped)}; retained {retained}"
    fallback = replace(
        entry,
        outcome=_truncate_text(note, "outcome", max_bytes=SUMMARY_MAX_TEXT_BYTES),
        decisions_added=(),
        decisions_superseded=(),
        facts_added=(),
        facts_invalidated=(),
        files_and_symbols_changed=(),
        verification_results=(),
        relevant_failed_approaches=(),
        open_items=retained_open,
        open_items_resolved=(),
        verification_invalidated=(),
        verbatim_evidence=(),
    )
    targets: list[tuple[str, int | None]] = [("outcome", None), ("objective", None)]
    if fallback.open_items:
        targets.append(("open_items", 0))
    for field, idx in targets:
        if _entry_size_bytes(fallback) <= SUMMARY_MAX_ENTRY_BYTES:
            break
        fallback = _shrink_entry_text_field(fallback, field, idx)
    return fallback


def _fit_entry_size(entry: SummaryEntry, *, prefer_newest: bool = False) -> SummaryEntry:
    if _entry_size_bytes(entry) <= SUMMARY_MAX_ENTRY_BYTES:
        return entry
    fitted = entry
    for field in _SUMMARY_LIST_TRIM_ORDER:
        if field == SUMMARY_VERBATIM_FIELD:
            continue
        while (
            len(items := getattr(fitted, field)) > 1
            and _entry_size_bytes(fitted) > SUMMARY_MAX_ENTRY_BYTES
        ):
            trimmed = items[1:] if prefer_newest else items[:-1]
            fitted = replace(fitted, **{field: trimmed})
        if _entry_size_bytes(fitted) <= SUMMARY_MAX_ENTRY_BYTES:
            return fitted

    if fitted.verbatim_evidence:
        fitted = replace(fitted, verbatim_evidence=())
        if _entry_size_bytes(fitted) <= SUMMARY_MAX_ENTRY_BYTES:
            return fitted

    for field in _SUMMARY_TEXT_TRIM_ORDER:
        if field == SUMMARY_VERBATIM_FIELD:
            continue
        indices = (
            range(len(getattr(fitted, field))) if field in _SUMMARY_LIST_FIELD_SET else (None,)
        )
        for idx in indices:
            fitted = _shrink_entry_text_field(fitted, field, idx)
            if _entry_size_bytes(fitted) <= SUMMARY_MAX_ENTRY_BYTES:
                return fitted
    return _fallback_entry(entry, prefer_newest=prefer_newest)


def entry_mapping(entry: SummaryEntry) -> dict[str, Any]:
    """Plain canonical JSON representation of one entry."""
    return {
        field: (
            list(getattr(entry, field))
            if field in _SUMMARY_LIST_FIELD_SET
            else getattr(entry, field)
        )
        for field in entry.__dataclass_fields__
    }


def render_summary_message(entry: SummaryEntry) -> dict[str, str]:
    """Render one entry as immutable, delimited user-role data."""
    content = _canonical_json_bytes(entry_mapping(entry)).decode("utf-8")
    return {
        "role": "user",
        "content": SUMMARY_ENTRY_OPEN + SUMMARY_ENTRY_PROVENANCE + content + SUMMARY_ENTRY_CLOSE,
    }


def _summary_payload(content: str) -> str | None:
    if not content.startswith(SUMMARY_ENTRY_OPEN) or not content.endswith(SUMMARY_ENTRY_CLOSE):
        return None
    payload = content[len(SUMMARY_ENTRY_OPEN) : -len(SUMMARY_ENTRY_CLOSE)]
    return (
        payload[len(SUMMARY_ENTRY_PROVENANCE) :]
        if payload.startswith(SUMMARY_ENTRY_PROVENANCE)
        else None
    )


def parse_summary_message(message: Mapping[str, Any]) -> SummaryEntry | None:
    """Parse a rendered entry, or return None for an ordinary message."""
    copied = _copy_message(message, "summary_message")
    if copied["role"] != "user":
        return None
    payload = _summary_payload(copied["content"])
    if payload is None:
        return None
    try:
        decoded = json.loads(
            payload,
            object_pairs_hook=reject_duplicate_keys(
                lambda _key: SummaryTrunkError("summary entry contains duplicate JSON fields")
            ),
            parse_constant=reject_json_constant(
                lambda _value: SummaryTrunkError(
                    "summary entry contains non-standard JSON constant"
                )
            ),
        )
    except SummaryTrunkError:
        raise
    except (json.JSONDecodeError, RecursionError, ValueError):
        return None
    return _entry_from_mapping(decoded)


_SEMANTIC_PREFIX_RES: Mapping[str, re.Pattern[str]] = {
    prefix: re.compile(
        rf"^\s*(?:\[({prefix})(\d+)\]|({prefix})(\d+)(?=$|[\s:_,;)\]-]|\.(?!\d)))",
        re.IGNORECASE,
    )
    for prefix in ("D", "F", "O", "V")
}
_K0_SEMANTIC_SPEC: tuple[tuple[str, str, str | None, str | None], ...] = (
    ("decisions", "decisions_added", "decisions_superseded", "D"),
    ("facts", "facts_added", "facts_invalidated", "F"),
    ("constraints", "relevant_failed_approaches", None, None),
    ("files_and_symbols_changed", "files_and_symbols_changed", None, None),
    ("verification_state", "verification_results", "verification_invalidated", "V"),
    ("open_work", "open_items", "open_items_resolved", "O"),
)
_LABELED_SUMMARY_FIELDS: tuple[tuple[str, str], ...] = (
    ("decisions_added", "D"),
    ("decisions_superseded", "D"),
    ("facts_added", "F"),
    ("facts_invalidated", "F"),
    ("open_items", "O"),
    ("open_items_resolved", "O"),
    ("verification_results", "V"),
    ("verification_invalidated", "V"),
)


def _try_parse_summary_message(message: Mapping[str, Any], *, strict: bool) -> SummaryEntry | None:
    try:
        return parse_summary_message(message)
    except SummaryTrunkError:
        if strict:
            raise
        return None


def _partition_summary_trunk(
    messages: Sequence[Mapping[str, Any]],
    stable_head_messages: int,
    *,
    strict: bool = False,
) -> tuple[list[dict[str, str]], list[dict[str, str]], tuple[SummaryEntry, ...]]:
    if stable_head_messages < 1:
        raise SummaryTrunkError("stable_head_messages must be positive")
    copied = [_copy_message(m, f"messages[{i}]") for i, m in enumerate(messages)]
    if len(copied) < stable_head_messages:
        raise SummaryTrunkError("context is shorter than its stable head")
    if copied[0]["role"] != "system":
        raise SummaryTrunkError("summary trunk must start with a system message")
    for idx, msg in enumerate(copied[:stable_head_messages]):
        if _try_parse_summary_message(msg, strict=strict) is not None:
            raise SummaryTrunkError(f"stable head message {idx} must not be a summary entry")

    entries: list[SummaryEntry] = []
    previous_through_turn: int | None = None
    index = stable_head_messages
    while index < len(copied):
        entry = _try_parse_summary_message(copied[index], strict=strict)
        if entry is None:
            break
        expected_seq = len(entries) + 1
        if entry.sequence != expected_seq:
            if not strict:
                break
            raise SummaryTrunkError(
                "summary entry sequence is not contiguous: "
                f"expected {expected_seq}, got {entry.sequence}"
            )
        if previous_through_turn is not None and entry.through_turn <= previous_through_turn:
            if not strict:
                break
            raise SummaryTrunkError("summary entry through_turn must increase monotonically")
        previous_through_turn = entry.through_turn
        entries.append(entry)
        index += 1
    return copied[:index], copied[index:], tuple(entries)


def _require_summary_only_trunk(
    trunk_messages: Sequence[Mapping[str, Any]], stable_head_messages: int, tail_error: str
) -> tuple[list[dict[str, str]], tuple[SummaryEntry, ...]]:
    trunk, raw_tail, entries = _partition_summary_trunk(
        trunk_messages, stable_head_messages, strict=True
    )
    if raw_tail:
        raise SummaryTrunkError(tail_error)
    return trunk, entries


def partition_summary_trunk(
    messages: Sequence[Mapping[str, Any]],
    *,
    stable_head_messages: int = 2,
) -> tuple[list[dict[str, str]], list[dict[str, str]]]:
    """Split a context into stable head + contiguous summaries and raw tail."""
    trunk, raw_tail, _ = _partition_summary_trunk(messages, stable_head_messages)
    return trunk, raw_tail


def summary_entries(
    trunk_messages: Sequence[Mapping[str, Any]], *, stable_head_messages: int = 2
) -> tuple[SummaryEntry, ...]:
    """Validate and return all entries from a summary-only trunk."""
    _, entries = _require_summary_only_trunk(
        trunk_messages, stable_head_messages, "summary trunk contains a non-summary raw tail"
    )
    return entries


def estimate_message_tokens(messages: Sequence[Mapping[str, Any]]) -> int:
    """Estimate serialized message tokens at 4 UTF-8 bytes per token."""
    copied = [_copy_message(m, f"messages[{i}]") for i, m in enumerate(messages)]
    return max(1, math.ceil(len(_canonical_json_bytes(copied)) / 4)) if copied else 0


def summary_trunk_tokens(
    trunk_messages: Sequence[Mapping[str, Any]], *, stable_head_messages: int = 2
) -> int:
    """Return the approximate token size of a validated active trunk."""
    trunk, _ = _require_summary_only_trunk(
        trunk_messages, stable_head_messages, "summary trunk contains a non-summary raw tail"
    )
    return estimate_message_tokens(trunk)


def _semantic_item_key(item: str, prefix: str) -> str:
    stripped = item.strip()
    match = _SEMANTIC_PREFIX_RES[prefix].match(stripped)
    if match is None:
        return stripped
    matched_prefix = match.group(1) or match.group(3)
    digits = match.group(2) or match.group(4)
    return f"{matched_prefix.upper()}{int(digits)}"


_K0_LABELS_HWM_RE = re.compile(r"labels_hwm:\s*D=(\d+),\s*F=(\d+),\s*O=(\d+),\s*V=(\d+)")


def _max_semantic_labels(entries: Sequence[SummaryEntry]) -> dict[str, int]:
    highest = {"D": 0, "F": 0, "O": 0, "V": 0}
    for entry in entries:
        for field, prefix in _LABELED_SUMMARY_FIELDS:
            pattern = _SEMANTIC_PREFIX_RES[prefix]
            for item in getattr(entry, field):
                match = pattern.match(item.strip())
                if match is None:
                    continue
                number = int(match.group(2) or match.group(4))
                if number > highest[prefix]:
                    highest[prefix] = number
        if is_k0_entry(entry):
            hwm_match = _K0_LABELS_HWM_RE.search(entry.outcome)
            if hwm_match is not None:
                for key, raw_num in zip(("D", "F", "O", "V"), hwm_match.groups(), strict=True):
                    number = int(raw_num)
                    if number > highest[key]:
                        highest[key] = number
    return highest


def _next_semantic_labels(entries: Sequence[SummaryEntry]) -> str:
    highest = _max_semantic_labels(entries)
    return ", ".join(f"{key}={key}{highest[key] + 1}" for key in ("D", "F", "O", "V"))


def _fold_semantic_field(
    entries: Sequence[SummaryEntry],
    added_field: str,
    invalidated_field: str | None,
    prefix: str | None = None,
) -> tuple[str, ...]:
    active: dict[str, str] = {}
    for entry in entries:
        if invalidated_field is not None and prefix is not None:
            for item in getattr(entry, invalidated_field):
                active.pop(_semantic_item_key(item, prefix), None)
            for item in getattr(entry, added_field):
                key = _semantic_item_key(item, prefix)
                active.pop(key, None)
                active[key] = item
        else:
            for item in getattr(entry, added_field):
                cleaned = item.strip()
                if cleaned:
                    active.pop(cleaned, None)
                    active[cleaned] = cleaned
    return tuple(active.values())


def _fold_verbatim(entries: Sequence[SummaryEntry]) -> tuple[tuple[str, ...], tuple[str, ...]]:
    seen: dict[str, None] = {}
    for entry in entries:
        for item in entry.verbatim_evidence:
            seen.pop(item, None)
            seen[item] = None
    full = tuple(seen)
    selected: list[str] = []
    selected_bytes = 0
    for item in reversed(full):
        if len(selected) >= SUMMARY_MAX_VERBATIM_ITEMS:
            break
        item_bytes = len(item.encode("utf-8"))
        if selected_bytes + item_bytes > SUMMARY_MAX_VERBATIM_BYTES:
            break
        selected.append(item)
        selected_bytes += item_bytes
    return full, tuple(reversed(selected))


def _normalize_entries(entries: Sequence[SummaryEntry], empty_msg: str) -> tuple[SummaryEntry, ...]:
    normalized = tuple(
        e if isinstance(e, SummaryEntry) else _entry_from_mapping(e) for e in entries
    )
    if not normalized:
        raise SummaryTrunkError(empty_msg)
    return normalized


def _compile_k0_state(
    normalized: tuple[SummaryEntry, ...],
) -> tuple[dict[str, tuple[str, ...]], tuple[str, ...], K0Projection]:
    full_fields = {
        name: _fold_semantic_field(normalized, added, invalidated, prefix)
        for name, added, invalidated, prefix in _K0_SEMANTIC_SPEC
    }
    full_verbatim, bounded_verbatim = _fold_verbatim(normalized)
    bounded = {k: v[-SUMMARY_MAX_ITEMS:] for k, v in full_fields.items()}
    projection = K0Projection(**bounded, verbatim_evidence=bounded_verbatim)
    return full_fields, full_verbatim, projection


def _k0_outcome(
    segment_count: int,
    loss_notes: Sequence[str],
    labels_hwm: Mapping[str, int] | None = None,
) -> str:
    outcome = (
        f"compacted {segment_count} immutable semantic segment(s); "
        "state covers these summaries only. Later raw observations may supersede "
        "facts, complete open work, or invalidate checks listed here."
    )
    if loss_notes:
        outcome += f" {SUMMARY_TRUNCATION_MARKER} " + "; ".join(loss_notes) + "."
    if labels_hwm is None:
        return outcome
    suffix = (
        f" labels_hwm: D={labels_hwm['D']}, F={labels_hwm['F']}, "
        f"O={labels_hwm['O']}, V={labels_hwm['V']}"
    )
    suffix_bytes = len(suffix.encode("utf-8"))
    if len(outcome.encode("utf-8")) + suffix_bytes > SUMMARY_MAX_TEXT_BYTES:
        budget = max(0, SUMMARY_MAX_TEXT_BYTES - suffix_bytes)
        outcome = _truncate_text(outcome, "outcome", max_bytes=budget)
    return outcome + suffix


def compile_k0_projection(entries: Sequence[SummaryEntry]) -> K0Projection:
    """Compile the active state of immutable summary segments into K0."""
    normalized = _normalize_entries(entries, "cannot compile K0 from an empty summary trunk")
    return _compile_k0_state(normalized)[2]


def _k0_fit_loss_notes(base: SummaryEntry, fitted: SummaryEntry) -> list[str]:
    notes: list[str] = []
    for field in SUMMARY_LIST_FIELDS:
        before, after = getattr(base, field), getattr(fitted, field)
        if before != after:
            notes.append(
                f"{field}: entry byte cap omitted {len(before) - len(after)} item(s)"
                if len(after) < len(before)
                else f"{field}: entry byte cap shortened values"
            )
    if base.objective != fitted.objective:
        notes.append("objective: entry byte cap shortened text")
    return notes


def _hwm_note_if_needed(
    source_hwm: Mapping[str, int], fitted: SummaryEntry
) -> dict[str, int] | None:
    visible_hwm = _max_semantic_labels((replace(fitted, outcome=""),))
    if any(source_hwm[key] > visible_hwm[key] for key in ("D", "F", "O", "V")):
        return dict(source_hwm)
    return None


def k0_entry(
    entries: Sequence[SummaryEntry],
    projection: K0Projection | None = None,
) -> SummaryEntry:
    """Encode K0 with the existing bounded ``SummaryEntry`` wire shape."""
    normalized = _normalize_entries(entries, "cannot encode K0 from an empty summary trunk")
    source_hwm = _max_semantic_labels(normalized)
    full_fields, full_verbatim, computed = _compile_k0_state(normalized)
    active = projection if projection is not None else computed

    loss_notes: list[str] = []
    for name, _, _, _ in _K0_SEMANTIC_SPEC:
        omitted = len(full_fields[name]) - len(getattr(active, name))
        if omitted > 0:
            loss_notes.append(f"{name}: omitted {omitted} older active item(s)")
    omitted_verbatim = len(full_verbatim) - len(active.verbatim_evidence)
    if omitted_verbatim > 0:
        loss_notes.append(
            f"verbatim_evidence: omitted {omitted_verbatim} older or over-budget item(s)"
        )
    if not loss_notes and any(
        item.objective == _K0_OBJECTIVE and SUMMARY_TRUNCATION_MARKER in item.outcome
        for item in normalized
    ):
        loss_notes.append("prior K0 projection retained bounded semantic history")

    source_sha = hashlib.sha256(
        _canonical_json_bytes([entry_mapping(item) for item in normalized])
    ).hexdigest()
    entry = SummaryEntry(
        type="summary_entry",
        sequence=1,
        source_sha256=source_sha,
        source_message_count=len(normalized),
        through_turn=max(item.through_turn for item in normalized),
        objective=_K0_OBJECTIVE,
        outcome=_k0_outcome(len(normalized), loss_notes),
        decisions_added=active.decisions,
        decisions_superseded=(),
        facts_added=active.facts,
        facts_invalidated=(),
        files_and_symbols_changed=active.files_and_symbols_changed,
        verification_results=active.verification_state,
        relevant_failed_approaches=active.constraints,
        open_items=active.open_work,
        verbatim_evidence=active.verbatim_evidence,
    )
    hwm_note = _hwm_note_if_needed(source_hwm, entry)
    if hwm_note is not None:
        entry = replace(
            entry,
            outcome=_bounded_text(_k0_outcome(len(normalized), loss_notes, hwm_note), "outcome"),
        )
    base_entry = _validated_entry_from_mapping(entry_mapping(entry))
    fitted = _fit_entry_size(base_entry, prefer_newest=True)
    previous_state: tuple[list[str], dict[str, int] | None] = ([], hwm_note)
    for _ in range(32):
        fit_loss_notes = _k0_fit_loss_notes(base_entry, fitted)
        next_hwm_note = _hwm_note_if_needed(source_hwm, fitted)
        current_state = (fit_loss_notes, next_hwm_note)
        if current_state == previous_state:
            break
        previous_state = current_state
        updated_outcome = _bounded_text(
            _k0_outcome(len(normalized), [*loss_notes, *fit_loss_notes], next_hwm_note),
            "outcome",
        )
        fitted = _fit_entry_size(replace(base_entry, outcome=updated_outcome), prefer_newest=True)
    return fitted


def is_k0_entry(entry: SummaryEntry) -> bool:
    """Return whether an entry is the CAST K0 materialized projection."""
    return entry.objective == _K0_OBJECTIVE


def rollover_summary_trunk(
    trunk_messages: Sequence[Mapping[str, Any]],
    *,
    stable_head_messages: int = 2,
) -> tuple[list[dict[str, str]], K0Projection, tuple[SummaryEntry, ...]]:
    """Replace an active flat trunk with one K0 entry and preserve its head."""
    trunk, entries = _require_summary_only_trunk(
        trunk_messages, stable_head_messages, "cannot roll over a trunk with a raw tail"
    )
    if not entries:
        raise SummaryTrunkError("cannot roll over a trunk with no summary entries")
    replacement = k0_entry(entries)
    return (
        [*trunk[:stable_head_messages], render_summary_message(replacement)],
        compile_k0_projection((replacement,)),
        entries,
    )


def semantic_summary_messages(
    checkpoint_messages: Sequence[Mapping[str, Any]],
    *,
    stable_head_messages: int = 2,
) -> list[dict[str, str]]:
    """Provider-neutral summary history from a summary-only checkpoint."""
    trunk, _ = _require_summary_only_trunk(
        checkpoint_messages, stable_head_messages, "checkpoint is not a summary-only trunk"
    )
    summaries = trunk[stable_head_messages:]
    if not summaries:
        raise SummaryTrunkError("checkpoint has no semantic summary entries")
    return summaries


def semantic_continuation_messages(
    messages: Sequence[Mapping[str, Any]],
    *,
    stable_head_messages: int = 2,
) -> list[dict[str, str]]:
    """Extract valid S1..Sn / K0 summary messages even when a raw tail is present."""
    trunk, _raw_tail, _entries = _partition_summary_trunk(
        messages, stable_head_messages, strict=False
    )
    return trunk[stable_head_messages:]


def build_summary_request(
    trunk_messages: Sequence[Mapping[str, Any]],
    raw_tail: Sequence[Mapping[str, Any]],
    *,
    through_turn: int,
    stable_head_messages: int = 2,
    summary_policy: str | None = None,
    tools: Sequence[Mapping[str, Any]] | None = None,
) -> tuple[dict[str, Any], SummaryExpectation]:
    """Build a cache-friendly request that summarizes only ``raw_tail``."""
    trunk, entries = _require_summary_only_trunk(
        trunk_messages, stable_head_messages, "build_summary_request requires a summary-only trunk"
    )
    raw = [_copy_message(m, f"raw_tail[{i}]") for i, m in enumerate(raw_tail)]
    if not raw:
        raise SummaryTrunkError("cannot summarize an empty raw tail")
    validated_through_turn = _positive_int(through_turn, "through_turn")
    if entries and validated_through_turn <= entries[-1].through_turn:
        raise SummaryTrunkError("summary request through_turn must increase monotonically")
    expectation = SummaryExpectation(
        sequence=len(entries) + 1,
        source_sha256=raw_tail_sha256(raw),
        source_message_count=len(raw),
        through_turn=validated_through_turn,
        raw_tail=tuple(message["content"] for message in raw),
    )
    control = {
        "type": "summarize_tail",
        "sequence": expectation.sequence,
        "source_sha256": expectation.source_sha256,
        "source_message_count": expectation.source_message_count,
        "through_turn": expectation.through_turn,
        "next_labels": _next_semantic_labels(entries),
        "finding_preservation_contract": summary_policy or SUMMARY_FINDING_PRESERVATION_CONTRACT,
        "response": {
            "required": {"objective": "non-empty string", "outcome": "non-empty string"},
            "optional_string_lists": list(SUMMARY_LIST_FIELDS),
            "max_items_per_list": SUMMARY_MAX_ITEMS,
            "verbatim_evidence": {
                "max_items": SUMMARY_MAX_VERBATIM_ITEMS,
                "max_item_bytes": SUMMARY_MAX_VERBATIM_ITEM_BYTES,
                "max_total_bytes": SUMMARY_MAX_VERBATIM_BYTES,
                "instruction": (
                    "Copy useful snippets byte-for-byte from one message in the new raw "
                    "range; omit when none are useful."
                ),
            },
            "instruction": (
                "Return only one JSON object using ONLY the required and optional_string_lists "
                "keys (no extra keys). Summarize the new raw range, not earlier entries. "
                "Put concrete requirements, validation rules, bounds, grammar, and output "
                "schemas in facts_added (not vague pointers to a file), decisions in "
                "decisions_added, checks in verification_results, and remaining work in "
                "open_items. Use the relevant lists whenever the raw range establishes that "
                "information. Keep outcome to brief progress: K0 retains the typed lists, "
                "not facts buried in outcome."
            ),
        },
        "corrections": (
            "Use stable D1/F1/O1/V1 labels for decisions, facts, obligations and checks. "
            "Keep the label when replacing an item. Close O labels in open_items_resolved; "
            "retract stale V labels in verification_invalidated, naming the checked Git head. "
            "An already absent label is harmless; do not invent completion evidence. "
            "Only exact snippets copied from the new raw range may appear in "
            "verbatim_evidence; invented or relabeled snippets are rejected."
        ),
    }
    control_message = {
        "role": "user",
        "content": (
            SUMMARY_CONTROL_OPEN
            + _canonical_json_bytes(control).decode("utf-8")
            + SUMMARY_CONTROL_CLOSE
        ),
    }
    request: dict[str, Any] = {"messages": [*trunk, *raw, control_message]}
    if tools:
        request["tools"] = [dict(tool) for tool in tools]
        request["tool_choice"] = "none"
    return request, expectation


def parse_summary_response(
    content: str,
    expected: SummaryExpectation,
    raw_tail: Sequence[Mapping[str, Any]] | None = None,
) -> SummaryEntry:
    """Validate model-owned summary content and stamp caller identity onto it."""
    if not isinstance(content, str) or not content.strip():
        raise SummaryTrunkError("summary response must be non-empty JSON")
    if raw_tail is None:
        raw_tail_contents = expected.raw_tail
    else:
        copied_raw = [_copy_message(m, f"raw_tail[{i}]") for i, m in enumerate(raw_tail)]
        if (
            len(copied_raw) != expected.source_message_count
            or raw_tail_sha256(copied_raw) != expected.source_sha256
        ):
            raise SummaryTrunkError("supplied raw tail does not match the summary expectation")
        raw_tail_contents = tuple(m["content"] for m in copied_raw)
    try:
        try:
            decoded = json.loads(content)
        except (json.JSONDecodeError, RecursionError, ValueError) as exc:
            raise SummaryTrunkError("summary response must be exactly one JSON object") from exc
        if not isinstance(decoded, dict):
            raise SummaryTrunkError("summary response must be exactly one JSON object")
        if set(decoded) - SUMMARY_ENTRY_FIELDS:
            raise SummaryTrunkError(
                "summary response contains unknown fields; use only the requested schema fields"
            )
        objective = _bounded_text(decoded.get("objective"), "objective").strip()
        if objective == _K0_OBJECTIVE:
            raise SummaryTrunkError(
                "summary response objective must not use the reserved K0 sentinel"
            )
        normalized: dict[str, Any] = {
            **decoded,
            "type": "summary_entry",
            "sequence": expected.sequence,
            "source_sha256": expected.source_sha256,
            "source_message_count": expected.source_message_count,
            "through_turn": expected.through_turn,
            "objective": objective,
            "outcome": _bounded_text(decoded.get("outcome"), "outcome").strip(),
        }
        for field in SUMMARY_LIST_FIELDS:
            val = decoded.get(field, [])
            if field == SUMMARY_VERBATIM_FIELD:
                verbatim = _bounded_verbatim_items(val)
                _validate_verbatim_evidence(verbatim, raw_tail_contents)
                normalized[field] = list(verbatim)
            else:
                normalized[field] = list(_bounded_items(val, field))
        return _entry_from_mapping(normalized)
    except SummaryTrunkError:
        raise
    except Exception as exc:
        raise SummaryTrunkError("summary response could not be normalized") from exc


def append_summary_entry(
    trunk_messages: Sequence[Mapping[str, Any]], entry: SummaryEntry
) -> list[dict[str, str]]:
    """Append exactly one next entry; all prior bytes remain unchanged."""
    trunk, entries = _require_summary_only_trunk(
        trunk_messages, 2, "cannot append to a trunk with a raw tail"
    )
    validated_entry = _entry_from_mapping(entry_mapping(entry))
    expected_sequence = len(entries) + 1
    if validated_entry.sequence != expected_sequence:
        raise SummaryTrunkError(
            f"summary append expected sequence {expected_sequence}, got {validated_entry.sequence}"
        )
    if entries and validated_entry.through_turn <= entries[-1].through_turn:
        raise SummaryTrunkError("summary append through_turn must increase monotonically")
    appended = [*trunk, render_summary_message(validated_entry)]
    summary_entries(appended)
    return appended


__all__ = [
    "InvalidVerbatimEvidence",
    "K0Projection",
    "SUMMARY_CONTROL_CLOSE",
    "SUMMARY_CONTROL_OPEN",
    "SUMMARY_ENTRY_CLOSE",
    "SUMMARY_ENTRY_OPEN",
    "SUMMARY_ENTRY_PROVENANCE",
    "SUMMARY_FINDING_PRESERVATION_CONTRACT",
    "SUMMARY_LIST_FIELDS",
    "SUMMARY_MAX_ITEMS",
    "SUMMARY_MAX_VERBATIM_BYTES",
    "SUMMARY_MAX_VERBATIM_ITEM_BYTES",
    "SUMMARY_MAX_VERBATIM_ITEMS",
    "SUMMARY_VERBATIM_FIELD",
    "SummaryEntry",
    "SummaryExpectation",
    "SummaryTrunkError",
    "append_summary_entry",
    "build_summary_request",
    "compile_k0_projection",
    "entry_mapping",
    "estimate_message_tokens",
    "is_k0_entry",
    "k0_entry",
    "parse_summary_message",
    "parse_summary_response",
    "partition_summary_trunk",
    "raw_tail_sha256",
    "render_summary_message",
    "rollover_summary_trunk",
    "semantic_continuation_messages",
    "semantic_summary_messages",
    "summary_contract_reason",
    "summary_entries",
    "summary_trunk_tokens",
]
