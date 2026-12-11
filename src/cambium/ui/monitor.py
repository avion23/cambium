"""OpenCode-style terminal dashboard for live Cambium sessions.

The monitor is a projection over durable events and immutable checkpoints.  It
can attach to an existing session, or it can be embedded by ``cambium tui``
while a one-shot run is active.  The renderer never mutates supervisor state.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import shutil
import sys
from collections.abc import Mapping
from dataclasses import asdict
from pathlib import Path
from typing import TextIO

from ..doctor import CacheProviderStats, cache_provider_status, record_cache_event
from ..observability import (
    ObservabilityState,
    SessionSnapshot,
)
from ..render import agent_model, agent_rate
from ..store import StoreError
from ..supervisor import EventCursor, read_events_with_cursor, snapshot_event_positions
from ..textutil import (
    clip_terminal_text,
    format_cache_percentage,
    format_human_count,
    pad_terminal_text,
    terminal_display_width,
)
from .formatting import format_duration


def _human_bytes(value: int) -> str:
    if value < 1_024:
        return f"{value}B"
    if value < 1_024 * 1_024:
        rendered = f"{value / 1_024:.1f}".rstrip("0").rstrip(".")
        return f"{rendered}KiB"
    rendered = f"{value / (1_024 * 1_024):.1f}".rstrip("0").rstrip(".")
    return f"{rendered}MiB"


def _border(title: str, width: int, *, top: bool = False) -> str:
    inner = max(0, width - 2)
    label = clip_terminal_text(f" {title} ", inner)
    left, right = ("┌", "┐") if top else ("├", "┤")
    return left + label + "─" * max(0, inner - terminal_display_width(label)) + right


def _inside(content: str, width: int) -> str:
    return "│" + pad_terminal_text(content, max(0, width - 2)) + "│"


def _bottom(width: int) -> str:
    return "└" + "─" * max(0, width - 2) + "┘"


def _cache_dashboard_detail(stats: CacheProviderStats) -> str:
    unknown = stats.calls - stats.cache_known
    share = (
        format_cache_percentage(stats.cached_token_total, stats.input_token_total)
        if stats.token_pairs and stats.input_token_total > 0
        else "n/a"
    )
    hit_rate = format_cache_percentage(stats.cache_hits, stats.cache_known)
    return (
        f"calls={stats.calls} cache-hits={stats.cache_hits} unknown={unknown} "
        f"hit={hit_rate} cached={share}"
    )


def _cache_rows(
    cache_stats: Mapping[str, CacheProviderStats] | None,
) -> list[str]:
    if not cache_stats:
        return [" no provider cache evidence yet"]
    return [
        f" {clip_terminal_text(provider, 22):<22} "
        f"{cache_provider_status(stats).value.upper():<5} {_cache_dashboard_detail(stats)}"
        for provider, stats in sorted(cache_stats.items())
    ]


def render_dashboard(
    snapshot: SessionSnapshot,
    *,
    session_dir: str | Path,
    width: int = 120,
    height: int = 40,
    cache_stats: Mapping[str, CacheProviderStats] | None = None,
) -> list[str]:
    """Render one dashboard snapshot as lines without terminal controls."""

    width = max(60, width)
    height = max(18, height)
    session = str(Path(session_dir).expanduser())
    lines = [_border("Cambium", width, top=True)]
    lines.append(
        _inside(
            f"session {clip_terminal_text(session, max(10, width - 45))}  "
            f"status={snapshot.session_status}  "
            f"elapsed={format_duration(snapshot.elapsed_s, precision=0) or '?'}  "
            f"seq={snapshot.last_seq}",
            width,
        )
    )
    lines.append(
        _inside(
            "agents "
            f"active={snapshot.active_agents} queued={snapshot.queued_agents} "
            f"ok={snapshot.succeeded_agents} failed={snapshot.failed_agents}  "
            "usage "
            f"in={format_human_count(snapshot.input_tokens)} "
            f"out={format_human_count(snapshot.output_tokens)} "
            f"cache={format_human_count(snapshot.cached_tokens)} "
            f"total={format_human_count(snapshot.total_tokens)} "
            f"calls={snapshot.calls} summaries={snapshot.summary_calls} "
            f"out/s={snapshot.output_tokens_per_s:.1f} "
            f"cost=${snapshot.estimated_cost_usd:.4f}",
            width,
        )
    )
    context = snapshot.context
    prompt_tokens = (
        "?"
        if context.exact_prompt_tokens is None
        else format_human_count(context.exact_prompt_tokens)
    )
    lines.append(
        _inside(
            "context "
            f"task={context.task_id or '?'} epoch={context.epoch} "
            f"prompt={prompt_tokens}tok "
            f"trunk≈{format_human_count(context.estimated_trunk_tokens)}tok/"
            f"{_human_bytes(context.summary_trunk_bytes)} "
            f"segments={context.summary_segments} "
            f"raw≈{format_human_count(context.estimated_raw_tail_tokens)}tok/"
            f"{_human_bytes(context.raw_tail_bytes)} "
            f"messages={context.active_context_messages}",
            width,
        )
    )

    # Fixed chrome rows: 4 header + 1 cache border + 2 agents border/header +
    # 1 events border + 2 footer/bottom = 10 rows. Cap each body section so the
    # footer and bottom border are never truncated at small terminal heights.
    body_budget = max(3, height - 10)
    raw_cache_lines = _cache_rows(cache_stats)
    max_cache_rows = max(1, body_budget - 4)
    if len(raw_cache_lines) > max_cache_rows:
        kept = max(0, max_cache_rows - 1)
        omitted = len(raw_cache_lines) - kept
        cache_lines = [*raw_cache_lines[:kept], f" ... +{omitted} more providers"]
    else:
        cache_lines = raw_cache_lines

    lines.append(_border("provider cache", width))
    lines.extend(_inside(line, width) for line in cache_lines)

    lines.append(_border("agents", width))
    compact = width < 105
    if compact:
        header = (
            " R  TASK                 STATE      MODEL                    TURN  TOKENS   OUT/S TOOL"
        )
    else:
        header = (
            " R  TASK                     STATE      MODEL                              "
            "GEN TURN EP   IN      OUT     CACHE   TOTAL   OUT/S TOOL"
        )
    lines.append(_inside(header, width))

    remaining_body = max(2, body_budget - len(cache_lines))
    event_rows = min(8, max(1, min(height // 4, remaining_body // 2)))
    agent_capacity = max(1, remaining_body - event_rows)
    agents = snapshot.agents[-agent_capacity:]
    for agent in agents:
        role = "M" if agent.role == "main" else "S"
        tool = agent.tool or "-"
        if compact:
            row = (
                f" {role}  {pad_terminal_text(agent.task_id, 20)} "
                f"{pad_terminal_text(agent.state, 10)} "
                f"{pad_terminal_text(agent_model(agent), 24)} "
                f"{agent.turn:>4} {format_human_count(agent.total_tokens):>7} "
                f"{agent_rate(agent):>7} {clip_terminal_text(tool, 14)}"
            )
        else:
            row = (
                f" {role}  {pad_terminal_text(agent.task_id, 24)} "
                f"{pad_terminal_text(agent.state, 10)} "
                f"{pad_terminal_text(agent_model(agent), 34)} "
                f"{agent.generation:>3} {agent.turn:>4} {agent.epoch:>2} "
                f"{format_human_count(agent.input_tokens):>7} "
                f"{format_human_count(agent.output_tokens):>7} "
                f"{format_human_count(agent.cached_tokens):>7} "
                f"{format_human_count(agent.total_tokens):>7} "
                f"{agent_rate(agent):>6} {clip_terminal_text(tool, 16)}"
            )
        lines.append(_inside(row, width))
    if not agents:
        lines.append(_inside(" no agents observed yet", width))

    lines.append(_border("recent durable events", width))
    recent = snapshot.recent_events[-event_rows:]
    for event in recent:
        task = event.task_id or "-"
        detail = f"  {event.detail}" if event.detail else ""
        lines.append(
            _inside(
                f" #{event.seq:<6} {pad_terminal_text(event.kind, 24)} "
                f"{pad_terminal_text(task, 24)}{detail}",
                width,
            )
        )
    if not recent:
        lines.append(_inside(" waiting for events", width))
    while len(lines) < height - 2:
        lines.append(_inside("", width))
    lines.append(
        _inside(
            "Ctrl-C: close monitor  •  runtime continues unless its owner cancels it",
            width,
        )
    )
    lines.append(_bottom(width))
    return lines[:height]


def snapshot_json(snapshot: SessionSnapshot) -> str:
    return json.dumps(asdict(snapshot), sort_keys=True, separators=(",", ":"))


def _latest_session(repo: Path | None) -> Path | None:
    def has_event_log(path: Path) -> bool:
        if (path / ".cambium" / "events.db").is_file():
            return True
        return any(candidate.is_file() for candidate in path.glob("turn-*/.cambium/events.db"))

    def event_log_mtime(path: Path) -> int:
        paths = [path / ".cambium" / "events.db"]
        paths.extend(path.glob("turn-*/.cambium/events.db"))
        mtimes = []
        for candidate in paths:
            try:
                mtimes.append(candidate.stat().st_mtime_ns)
            except OSError:
                pass
        return max(mtimes, default=0)

    candidates: list[Path] = []
    root = Path.cwd() if repo is None else repo
    if has_event_log(root):
        candidates.append(root)
    sessions = root / ".cambium" / "sessions"
    if sessions.is_dir():
        candidates.extend(
            path for path in sessions.iterdir() if path.is_dir() and has_event_log(path)
        )
    return max(candidates, key=event_log_mtime, default=None)


def _resolve_session_candidate(value: str | Path, *, repo: str | Path | None) -> Path:
    requested = Path(value).expanduser()
    value_text = os.fspath(value)
    if (
        not requested.is_absolute()
        and requested.parent == Path(".")
        and not value_text.startswith(".")
        and not requested.is_dir()
    ):
        base_repo = Path.cwd() if repo is None else Path(repo).expanduser().resolve()
        candidate = base_repo / ".cambium" / "sessions" / requested
        if candidate.exists():
            return candidate.resolve()
    return requested.resolve()


def resolve_session(value: str | Path | None, *, repo: str | Path | None = None) -> Path:
    if value is not None:
        session = _resolve_session_candidate(value, repo=repo)
    elif repo is not None:
        latest = _latest_session(Path(repo).expanduser().resolve())
        if latest is None:
            raise ValueError("no Cambium session with an event log was found")
        session = latest.resolve()
    else:
        env_value = os.environ.get("CAMBIUM_SESSION_ID")
        if env_value:
            session = _resolve_session_candidate(env_value, repo=None)
        else:
            latest = _latest_session(None)
            if latest is None:
                raise ValueError("no Cambium session with an event log was found")
            session = latest.resolve()
    event_db = session / ".cambium" / "events.db"
    turn_event_dbs = session.glob("turn-*/.cambium/events.db")
    if not event_db.is_file() and not any(path.is_file() for path in turn_event_dbs):
        raise ValueError(f"session event log is missing: {event_db}")
    return session


async def monitor_session_async(
    session_dir: str | Path,
    *,
    interval_s: float = 0.25,
    once: bool = False,
    json_output: bool = False,
    output_stream: TextIO | None = None,
) -> int:
    session = resolve_session(session_dir)
    out = sys.stdout if output_stream is None else output_stream
    state = ObservabilityState()
    event_cursor = EventCursor()
    finite = once or json_output
    cache_stats: dict[str, CacheProviderStats] = {}
    rendered = False
    try:
        positions = snapshot_event_positions(session) if finite else None
        while True:
            events, event_cursor = read_events_with_cursor(
                session, event_cursor, max_positions=positions
            )
            for event in events:
                record_cache_event(cache_stats, event)
            state.extend(events)
            # A finite read drains the frozen event range before rendering.
            if finite and events:
                continue
            snapshot = state.snapshot(session_dir=session)
            if json_output:
                out.write(snapshot_json(snapshot) + "\n")
            elif once or events or not rendered:
                size = os.terminal_size((120, 40)) if once else shutil.get_terminal_size((120, 40))
                lines = render_dashboard(
                    snapshot,
                    session_dir=session,
                    width=size.columns,
                    height=size.lines,
                    cache_stats=cache_stats,
                )
                out.write("\n".join(lines) + "\n")
                rendered = True
            out.flush()
            if finite:
                return 0
            if not events and (
                snapshot.session_status in {"ended", "cancelled", "failed"}
                and snapshot.active_agents == 0
                and snapshot.queued_agents == 0
            ):
                await asyncio.sleep(min(interval_s, 0.25))
                return 0
            await asyncio.sleep(interval_s)
    except (asyncio.CancelledError, KeyboardInterrupt):
        return 130
    except (OSError, StoreError, ValueError) as exc:
        print(f"cambium monitor: {exc}", file=sys.stderr)
        return 1


def monitor_session(
    session_dir: str | Path,
    *,
    interval_s: float = 0.25,
    once: bool = False,
    json_output: bool = False,
    output_stream: TextIO | None = None,
) -> int:
    return asyncio.run(
        monitor_session_async(
            session_dir,
            interval_s=interval_s,
            once=once,
            json_output=json_output,
            output_stream=output_stream,
        )
    )


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="cambium monitor",
        description="Attach an OpenCode-style dashboard to a durable Cambium session.",
    )
    parser.add_argument("session", nargs="?", help="session directory; defaults to the newest")
    parser.add_argument("--repo", default=None, help="repository used for session discovery")
    parser.add_argument("--interval", type=float, default=0.25, metavar="SECONDS")
    parser.add_argument("--once", action="store_true", help="render one frame and exit")
    parser.add_argument("--json", action="store_true", help="emit one JSON snapshot and exit")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    if not (math.isfinite(args.interval) and args.interval > 0):
        print("cambium monitor: --interval must be a positive finite number", file=sys.stderr)
        return 2
    try:
        session = resolve_session(args.session, repo=args.repo)
    except ValueError as exc:
        print(f"cambium monitor: {exc}", file=sys.stderr)
        return 1
    return monitor_session(
        session,
        interval_s=args.interval,
        once=args.once,
        json_output=args.json,
    )


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = [
    "main",
    "monitor_session",
    "monitor_session_async",
    "render_dashboard",
    "resolve_session",
    "snapshot_json",
]
