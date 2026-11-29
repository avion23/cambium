"""Pure projection of session and quota state into terminal status rows."""

from __future__ import annotations

import math
import re
from collections.abc import Iterable, Mapping
from typing import Any

from ..provider_scheduler import QuotaWindowSnapshot
from ..textutil import (
    clip_terminal_text,
    format_human_count,
    sanitize_terminal_text,
    terminal_display_width,
)
from .event_kinds import CACHE_STATUS_RE, CACHE_STATUS_STYLES, STATUS_PHASE_RE, STATUS_PHASE_STYLES
from .formatting import clip, format_duration, safe_rendered, single_line, status_paint, usage_float
from .transcript import Transcript, is_private_runtime_text, safe_bounded_text


def _side_clean(value: Any) -> str:
    """Return one terminal-safe, single-line field value."""
    clean = sanitize_terminal_text(value).replace("\n", " ")
    return "" if is_private_runtime_text(clean) else clean


def _usage_int(value: Any, default: int = 0) -> int:
    if isinstance(value, bool):
        return default
    if isinstance(value, int):
        return max(0, value)
    if isinstance(value, float):
        return max(0, int(value)) if math.isfinite(value) else default
    if value is None:
        return default
    text = _side_clean(value).strip().lower().replace(",", "")
    if not text or text == "free":
        return default if not text else 0
    multiplier = 1
    if text[-1:] in {"k", "m"}:
        multiplier = 1_000 if text[-1] == "k" else 1_000_000
        text = text[:-1]
    try:
        number = float(text)
    except ValueError:
        return default
    return max(0, int(number * multiplier)) if math.isfinite(number) else default


def render_quota_rows(windows: Iterable[QuotaWindowSnapshot], width: int = 44) -> list[str]:
    """Render known provider windows without clipping quota field labels."""
    width = max(1, width)
    rows: list[str] = []
    seen: set[tuple[str, str]] = set()
    for window in windows:
        provider = _side_clean(window.provider).strip()
        name = _side_clean(window.name).strip()
        if not provider or not name or (provider, name) in seen:
            continue
        seen.add((provider, name))
        fields = [
            f"{remaining}/{allowance} {label}"
            for remaining, allowance, label in (
                (window.remaining_tokens, window.allowance_tokens, "tokens"),
                (window.remaining_requests, window.allowance_requests, "requests"),
            )
            if allowance > 0
        ]
        if not fields:
            continue
        subject = f" {provider}/{name}"
        full = f"{subject}: {', '.join(fields)}"
        compact = full.replace(" tokens", " tok").replace(" requests", " req")
        if terminal_display_width(full) <= width:
            rows.append(full)
        elif terminal_display_width(compact) <= width:
            rows.append(compact)
        else:
            rows.extend(clip_terminal_text(row, width) for row in (
                subject, *(f"   {field}" for field in fields)
            ))
    return rows


_STATUS_KEYS = frozenset(
    {
        "session",
        "turn",
        "branch",
        "generation",
        "provider",
        "model",
        "epoch",
        "checkpoint",
        "calls",
        "tokens",
        "out/s",
        "cost",
        "in",
        "out",
        "cached",
    }
)


def _active_agent(snapshot: Any, task_id: str | None, selected: str | None) -> Any | None:
    """Select the lane that owns the latest event, then the active main lane."""
    agents = tuple(getattr(snapshot, "agents", ()))
    if task_id:
        for agent in agents:
            if _side_clean(getattr(agent, "task_id", "")).strip() == task_id:
                return agent
    selected = selected or getattr(snapshot, "selected_task_id", None)
    if isinstance(selected, str):
        for agent in agents:
            if getattr(agent, "task_id", None) == selected:
                return agent
    active = {"starting", "active", "merging"}
    main = next((agent for agent in agents if getattr(agent, "role", "") == "main"), None)
    if main is not None and _side_clean(getattr(main, "state", "")).casefold() in active:
        return main
    return next(
        (
            agent
            for agent in agents
            if _side_clean(getattr(agent, "state", "")).casefold() in active
        ),
        main or (agents[-1] if agents else None),
    )


def _merge_status_text_fields(fields: dict[str, str], sources: tuple[str, ...]) -> None:
    for source in sources:
        clean = sanitize_terminal_text(source).replace("\n", " ")
        if is_private_runtime_text(clean):
            continue
        for match in re.finditer(r"(?<![\w/])([\w/]+)=([^\s·]+)", clean):
            key, value = match.groups()
            if key in _STATUS_KEYS:
                candidate = safe_bounded_text(value, 96)
                if candidate:
                    fields.setdefault(key, candidate)


def _merge_lane_status_fields(fields: dict[str, str], snapshot: Any, lane: Any) -> None:
    task = safe_bounded_text(getattr(lane, "task_id", ""), 72)
    if task:
        fields["owner"] = task
    for name, key in (("provider", "provider"), ("model", "model"), ("tool", "tool")):
        clean = safe_bounded_text(getattr(lane, key, None), 96)
        if clean:
            fields[name] = clean
    turn = getattr(lane, "turn", None)
    if type(turn) is int and turn >= 0:
        fields["turn"] = str(turn)
    fields.setdefault(
        "tokens",
        format_human_count(
            _usage_int(getattr(lane, "total_tokens", getattr(snapshot, "total_tokens", 0)))
        ),
    )
    fields.setdefault(
        "calls", str(_usage_int(getattr(lane, "calls", getattr(snapshot, "calls", 0))))
    )
    rate = getattr(lane, "output_tokens_per_s", None)
    if isinstance(rate, int | float) and math.isfinite(float(rate)):
        fields["out/s"] = f"{float(rate):.1f}"


def _status_fields(
    snapshot: Any,
    *,
    session_description: str,
    branch_line: str,
    cumulative_line: str,
    transcript: Transcript | None = None,
    selected_task_id: str | None = None,
) -> dict[str, str]:
    """Collect bounded status facts from snapshots and safe event metadata."""
    fields: dict[str, str] = {}
    _merge_status_text_fields(fields, (session_description, branch_line, cumulative_line))

    task_id = transcript.status_task_id if transcript is not None else None
    lane = _active_agent(snapshot, task_id, selected_task_id)
    if lane is not None:
        _merge_lane_status_fields(fields, snapshot, lane)
    context = getattr(snapshot, "context", None)
    if context is not None:
        fields["epoch"] = str(_usage_int(getattr(context, "epoch", 0)))
        clean = safe_bounded_text(getattr(context, "checkpoint_ref", None), 96)
        if clean:
            fields.setdefault("checkpoint", clean)
    fields.setdefault(
        "tokens", format_human_count(_usage_int(getattr(snapshot, "total_tokens", 0)))
    )
    fields.setdefault("out/s", f"{usage_float(getattr(snapshot, 'output_tokens_per_s', 0.0)):.1f}")
    fields.setdefault("rate", fields.get("out/s", ""))
    if transcript is not None:
        for key, value in transcript.status_metadata.items():
            clean = safe_bounded_text(value, 96)
            if clean:
                fields[key] = clean
    return fields


def _activity_status(snapshot: Any, activity_line: str) -> str:
    clean = single_line(activity_line)
    if is_private_runtime_text(clean):
        clean = ""
    if clean:
        return clean
    status = _side_clean(getattr(snapshot, "session_status", "idle")).casefold()
    if status in {"done", "ended", "succeeded", "complete", "completed"}:
        return "✓ done"
    if status in {"error", "failed", "failure"}:
        return "✗ error"
    if not getattr(snapshot, "active_agents", 0):
        if getattr(snapshot, "failed_agents", 0):
            return "✗ error"
        if getattr(snapshot, "succeeded_agents", 0):
            return "✓ done"
    return "⠋ orchestrating" if getattr(snapshot, "active_agents", 0) else "⠋ idle"


def _status_activity(activity_line: str, color: bool | int) -> str:
    clean = safe_rendered(activity_line)
    match = STATUS_PHASE_RE.match(clean)
    if match is None:
        return clean
    style = STATUS_PHASE_STYLES.get(match.group(3).casefold())
    if style is None:
        return clean
    tail = match.group(4)
    cache_match = CACHE_STATUS_RE.search(tail)
    if cache_match is not None:
        cache_label = cache_match.group(2)
        tail = (
            f"{tail[: cache_match.start(2)]}"
            f"{status_paint(cache_label, CACHE_STATUS_STYLES[cache_label], color)}"
        )
    return f"{match.group(1)}{match.group(2)}{status_paint(match.group(3), style, color)}{tail}"


def _short_model(value: Any) -> str:
    return _side_clean(value).strip().replace("/", "-") or "?"


def _compact_checkpoint(value: str) -> str:
    clean = _side_clean(value).strip().rstrip("/")
    if not clean or clean == "none":
        return "none"
    filename = clean.rsplit("/", 1)[-1]
    hashes = re.findall(r"(?i)(?<![a-z0-9])[0-9a-f]{9,}(?![a-z0-9])", filename)
    return hashes[0][:8] if hashes else filename


def _append_status_detail_parts(
    parts: list[str], snapshot: Any, fields: Mapping[str, str], *, color: bool | int
) -> None:
    signal = getattr(snapshot, "missed_parallelism", None)
    if getattr(signal, "value", signal) == "likely":
        parts.append(status_paint("parallel=likely", "yellow", color))
    timings = getattr(snapshot, "phase_timings", None)
    if timings is not None:
        detail_timings: list[tuple[str, Any]] = []
        if _usage_int(getattr(timings, "provider_time_samples", 0)):
            detail_timings.append(("llm", getattr(timings, "provider_time_s", None)))
        if _usage_int(getattr(timings, "summary_time_samples", 0)):
            detail_timings.append(("sum", getattr(timings, "summary_time_s", None)))
        detail_timings.extend(
            (
                ("startup", getattr(timings, "child_admission_to_ready_s", None)),
                ("child", getattr(timings, "child_runtime_s", None)),
                ("join", getattr(timings, "join_resume_s", None)),
            )
        )
        for label, value in detail_timings:
            rendered = format_duration(value, precision=1)
            if rendered is not None:
                parts.append(f"{label}={rendered}")
    agent_count = len(getattr(snapshot, "agents", ()))
    active_count = _usage_int(getattr(snapshot, "active_agents", 0))
    if agent_count:
        parts.append(f"agents={active_count}/{agent_count}")
    if epoch := fields.get("epoch"):
        parts.append(f"ctx=e{_side_clean(epoch)}")
    for key, label in (("checkpoint", "ckpt"), ("cost", "cost")):
        value = fields.get(key)
        if value:
            rendered = _compact_checkpoint(value) if key == "checkpoint" else _side_clean(value)
            parts.append(f"{label}={rendered}")


def _fit_status_parts(parts: list[str], *, width: int, prefix: bool) -> str:
    width = max(1, width)
    prefix_text = "Cambium · " if prefix else ""
    visible_parts: list[str] = []
    for part in parts:
        candidate = " · ".join((*visible_parts, part))
        if terminal_display_width(prefix_text + candidate) <= width:
            visible_parts.append(part)
            continue
        if visible_parts:
            # Skip one oversized optional field and keep trying later compact
            # facts rather than hiding the remainder of the status row.
            continue
        visible_parts.append(part)
    return clip(prefix_text + " · ".join(visible_parts), width)


def status_line(
    snapshot: Any,
    transcript: Transcript | None,
    *,
    session_description: str,
    branch_line: str,
    cumulative_line: str,
    width: int,
    activity_line: str = "",
    show_detail: bool = False,
    color: bool | int = False,
    prefix: bool = False,
    selected_task_id: str | None = None,
) -> str:
    fields = _status_fields(
        snapshot,
        session_description=session_description,
        branch_line=branch_line,
        cumulative_line=cumulative_line,
        transcript=transcript,
        selected_task_id=selected_task_id,
    )
    activity_source = _activity_status(snapshot, activity_line)
    parts = [_status_activity(activity_source, color)]
    provider = _side_clean(fields.get("provider", ""))
    model = _side_clean(fields.get("model", ""))
    activity_plain = _side_clean(activity_source)
    activity_has_provider = bool(
        provider and model and provider in activity_plain and _side_clean(model) in activity_plain
    )
    if (provider or model) and not activity_has_provider:
        provider_label = f"{provider or '?'}/{_short_model(model or '?')}"
        parts.append(status_paint(provider_label, "cyan", color))
    if transcript is not None and transcript.current_tool_error_count:
        parts.append(f"err{transcript.current_tool_error_count}")
    if token_count := fields.get("tokens"):
        parts.append(status_paint(f"{token_count} tok", "dim", color))
    if owner := _side_clean(fields.get("owner", "")):
        parts.append(f"owner={owner}")
    if turn := fields.get("turn"):
        parts.append(f"t{_side_clean(turn)}")
    if tool := fields.get("tool"):
        parts.append(f"tool={_side_clean(tool)}")
    for key, label in (("cmd", "cmd"), ("path", "path"), ("elapsed", "elapsed"), ("rate", "rate")):
        if value := fields.get(key):
            parts.append(f"{label}={_side_clean(value)}")
    if calls := _usage_int(fields.get("calls")):
        parts.append(f"{calls} calls")
    if show_detail:
        _append_status_detail_parts(parts, snapshot, fields, color=color)
    return _fit_status_parts(parts, width=width, prefix=prefix)
