"""Interactive terminal frontend with a persistent semantic branch and timeline."""

from __future__ import annotations

import asyncio
import builtins
import inspect
import os
import signal
import sqlite3
import sys
import threading
from collections import deque
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from typing import Any, TextIO, cast

from ..interactive import (
    InteractiveSession,
    InteractiveSessionBusyError,
    InteractiveSessionError,
    InteractiveTurn,
)
from ..observability import ObservabilityState, SessionSnapshot
from ..provider_scheduler import QuotaLedgerError, read_quota_snapshots
from ..render import render_agent_lines
from ..store import StoreError
from ..textutil import sanitize_terminal_text
from .activity import ActivityState
from .history import (
    Cumulative,
    branch_line,
    context_line,
    provider_billing_labels,
    response_markdown,
    response_summaries,
    restore_history,
    timing_line,
)
from .render_markdown import render_markdown_if_tty
from .status import render_quota_rows
from .terminal import SynchronizedOutput, is_tty, terminal_capabilities
from .transcript import Transcript
from .tui_screen import LinearTimeline

_readline: Any
try:
    import readline as _readline
except ImportError:  # pragma: no cover - platform dependent
    _readline = None

# builtins.input() only keeps a framed paste in one prompt when the backing
# readline implements GNU bracketed paste.  libedit (uv run, macOS system
# Python) lacks bracketed-paste-begin entirely, so it must read and unframe
# pastes manually in _input_line.
_GNU_READLINE = _readline is not None and "libedit" not in (_readline.__doc__ or "")

_PROMPT = "cambium> "
_CONTINUATION_PROMPT = "... "
_BRACKETED_PASTE_ENABLE = "\x1b[?2004h"
_BRACKETED_PASTE_DISABLE = "\x1b[?2004l"
_BRACKETED_PASTE_START = "\x1b[200~"
_BRACKETED_PASTE_END = "\x1b[201~"
_LIVE_COMMANDS = frozenset(
    {
        "/help",
        "/status",
        "/usage",
        "/agents",
        "/inspect",
        "/focus",
        "/context",
        "/session",
        "/model",
        "/branches",
        "/quota",
        "/detail",
        "/events",
        "/tail",
    }
)


_HELP = """Commands:
  /help       show this help
  /status     branch, context, agents, and usage in one view
  /usage      cumulative tokens, throughput, calls, and cost
  /agents     main/sub-agent lifecycle and provider/model rows
  /inspect T  inspect shared recorded state for task T (focused task by default)
  /focus T    select task T; F6 cycles lanes while preserving the input draft
  /context    current trunk, raw tail, checkpoint, and epoch
  /session    persistent interactive-session identity and provider lease
  /model      list eligible provider/model targets
  /model P    select provider P (or P:M) for subsequent turns
  /branches   list durable branch heads with epoch/checkpoint references
  /fork       fork a new branch from the current checkpoint
  /quota      show provider quota-window state
  /compact    materialize semantic entries into K0; retain recent raw evidence
  /detail     toggle extra metadata and timing on the status row
  /events     recent durable event summaries
  /cancel     cancel the active turn and return to the prompt
  /new        start a fresh semantic branch; old turn artifacts remain
  /clear      clear the visible timeline
  /exit       leave Cambium (also /quit or a prompt containing only q)

Transcript view:
  v           toggle full command/output details for every tool entry.
  Live output is appended to the terminal's native scrollback; use the
  terminal's normal PageUp/PageDown or search controls to review it.

During a running turn, /cancel, !cancel, or Ctrl-C cancels that turn.
Inspection commands (/status, /usage, /agents, /events) work immediately.
Other prompts and branch/model changes are queued for the next turn.
The last successfully published context checkpoint remains the branch head.

Multiline input:
  bracketed paste keeps pasted newlines in one prompt.
  Alt-Enter inserts a newline; Enter submits the complete draft.
  end a line with \\ to continue; a blank line submits the accumulated text.
  enter <<< on its own line, write the prompt, then enter >>> on its own line.
"""


def _safe_output(value: Any) -> str:
    """Keep renderer-owned ANSI while making a write UTF-8 encodable."""
    return str(value).encode("utf-8", errors="backslashreplace").decode("utf-8")


def _write_line(out: TextIO, line: str) -> None:
    line = _safe_output(line)
    if line:
        out.write(line)
        if not line.endswith("\n"):
            out.write("\n")


def _safe_live_draw(
    draw: Callable[[], None],
    *,
    error: TextIO,
    disable: Callable[[], None],
) -> bool:
    """Contain presentation failures so an observer cannot kill a turn."""
    try:
        draw()
    except Exception as exc:
        try:
            disable()
        except Exception:
            pass
        try:
            error.write(
                sanitize_terminal_text(
                    f"cambium tui: live rendering disabled ({type(exc).__name__})",
                    single_line=True,
                )
            )
            error.write("\n")
            error.flush()
        except Exception:
            pass
        return False
    return True


@contextmanager
def _bracketed_paste_mode(source: TextIO, out: TextIO) -> Iterator[None]:
    """Enable terminal bracketed paste only for interactive input reads."""
    if not (is_tty(source) and is_tty(out) and terminal_capabilities(out).cursor_controls):
        yield
        return
    started = False
    try:
        out.write(_BRACKETED_PASTE_ENABLE)
        started = True
        out.flush()
        yield
    finally:
        if started:
            out.write(_BRACKETED_PASTE_DISABLE)
            out.flush()


def _trailing_incomplete_csi(value: str) -> str:
    """Return a trailing CSI prefix that needs the next input chunk."""
    escape = value.rfind("\x1b")
    if escape < 0:
        return ""
    suffix = value[escape:]
    if suffix == "\x1b":
        return suffix
    if not suffix.startswith("\x1b["):
        return ""
    return suffix if all("0" <= char <= "?" for char in suffix[2:]) else ""


def _strip_bracketed_paste_markers(value: str) -> str:
    """Remove every complete terminal paste marker from ``value``."""
    return value.replace(_BRACKETED_PASTE_START, "").replace(_BRACKETED_PASTE_END, "")


def _unframe_bracketed_paste(value: str, source: TextIO) -> str:
    """Remove terminal paste framing while retaining newlines in the payload."""
    if not is_tty(source):
        return sanitize_terminal_text(value).rstrip("\r\n")

    accumulated = value
    while True:
        pending = _trailing_incomplete_csi(accumulated)
        if pending:
            accumulated = accumulated[: -len(pending)]
        start = accumulated.find(_BRACKETED_PASTE_START)
        end = (
            accumulated.find(_BRACKETED_PASTE_END, start + len(_BRACKETED_PASTE_START))
            if start >= 0
            else -1
        )
        if end >= 0 and not pending:
            suffix = accumulated[end + len(_BRACKETED_PASTE_END) :].rstrip("\r\n")
            return sanitize_terminal_text(
                _strip_bracketed_paste_markers(accumulated[:end] + suffix)
            )
        if start < 0 and not pending:
            return sanitize_terminal_text(_strip_bracketed_paste_markers(accumulated)).rstrip(
                "\r\n"
            )

        line = source.readline()
        if line == "":
            return sanitize_terminal_text(_strip_bracketed_paste_markers(accumulated)).rstrip(
                "\r\n"
            )
        accumulated += pending + line


def _input_line(source: TextIO, out: TextIO, prompt: str, *, native: bool) -> str | None:
    with _bracketed_paste_mode(source, out):
        native_read = native and _GNU_READLINE
        if native_read:
            try:
                line = builtins.input(prompt)
            except EOFError:
                return None
        else:
            # libedit (the readline behind `uv run` and macOS system Python)
            # silently ignores the paste-begin binding, so read the framed
            # paste directly and reassemble it in _unframe_bracketed_paste.
            out.write(prompt)
            out.flush()
            line = source.readline()
            if line == "":
                return None
        value = _unframe_bracketed_paste(line, source)
        if not native_read:
            # GNU input() records the line itself; keep cross-session history
            # fresh on the manual path.  Best effort only.
            add_history = getattr(_readline, "add_history", None)
            if is_tty(source) and callable(add_history):
                try:
                    add_history(value)
                except Exception:
                    pass
        return value


def _read_multiline(value: str, read_next: Callable[[], str | None]) -> str | None:
    """Apply explicit blocks and trailing-backslash line continuation."""
    if value.strip() == "<<<":
        lines: list[str] = []
        while True:
            next_value = read_next()
            if next_value is None or next_value.strip() == ">>>":
                return "\n".join(lines)
            lines.append(next_value)

    lines = []
    while value.endswith("\\"):
        lines.append(value[:-1])
        next_value = read_next()
        if next_value is None:
            break
        value = next_value
    else:
        if value:
            lines.append(value)
    return "\n".join(lines)


def _read_prompt(source: TextIO, out: TextIO, *, native: bool = False) -> str | None:
    """Read one prompt, preserving pasted newlines and continued lines."""
    value = _input_line(source, out, _PROMPT, native=native)
    if value is None:
        return None
    return _read_multiline(
        value,
        lambda: _input_line(source, out, _CONTINUATION_PROMPT, native=native),
    )


def _read_timeline_prompt(source: TextIO, timeline: LinearTimeline, *, native: bool) -> str | None:
    """Read input on the primary-buffer timeline prompt with native editing."""

    def read_one(label: str) -> str | None:
        timeline.move_to_input(label=label, native=native)
        try:
            return _input_line(source, timeline.stream, "", native=native)
        finally:
            # Injected streams do not echo the line terminator themselves;
            # native readline does.  Commit only the former so the append-only
            # primary buffer does not acquire an extra blank line on a real
            # terminal.
            timeline.hide_cursor(commit=not native)

    value = read_one("›")
    if value is None:
        return None
    return _read_multiline(value, lambda: read_one("…"))


def _is_quit_prompt(prompt: str) -> bool:
    """Return whether one submitted prompt unambiguously requests exit."""
    return prompt in {"/exit", "/quit"} or prompt.strip() == "q"


def _history_path(session: InteractiveSession) -> Path:
    return session.root / ".cambium" / "tui_history"


def _bind_readline_paste_key() -> None:
    """Bind paste-begin before input() so embedded newlines do not submit separate prompts."""
    if _readline is None:
        return
    _readline.parse_and_bind('"\\e[200~": bracketed-paste-begin')


def _load_history(path: Path) -> None:
    if _readline is None or not path.is_file():
        return
    try:
        _readline.read_history_file(path)
        _readline.set_history_length(1000)
    except (OSError, ValueError):
        pass


def _save_history(path: Path) -> None:
    if _readline is None:
        return
    try:
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        _readline.set_history_length(1000)
        _readline.write_history_file(path)
        os.chmod(path, 0o600)
    except (OSError, ValueError):
        pass


def _write_result(out: TextIO, render: Any, response: Any) -> None:
    text = sanitize_terminal_text(render.render_text_result(response), single_line=True)
    _write_line(out, text)
    if summaries := response_summaries(response):
        rendered = render_markdown_if_tty(summaries, out)
        _write_line(out, rendered)


async def _run_legacy_oneshot(
    oneshot: Any,
    prompt_config: Any,
    *,
    on_event: Any,
    max_workers: int | None,
) -> Any:
    if max_workers and max_workers > 0:
        if hasattr(prompt_config, "max_workers"):
            return await oneshot.run_oneshot(
                replace(prompt_config, max_workers=max_workers), on_event=on_event
            )
        if "max_concurrent_tasks" in inspect.signature(oneshot.run_oneshot).parameters:
            return await oneshot.run_oneshot(
                prompt_config, on_event=on_event, max_concurrent_tasks=max_workers
            )
        repo = oneshot.resolve_repo(prompt_config.repo)
        session_dir = Path(prompt_config.session_root).expanduser().resolve()
        oneshot.preflight(prompt_config, repo, session_dir)
        oneshot.admit_session(prompt_config, session_dir)
        resolved, provider_environment = oneshot.resolve_provider(prompt_config, repo)
        plan = oneshot.build_plan(resolved, repo, session_dir)
        return await oneshot.run_resolved_plan(
            resolved,
            repo,
            session_dir,
            plan,
            provider_environment,
            reject_reused_session=True,
            on_event=on_event,
            max_concurrent_tasks=max_workers,
        )
    return await oneshot.run_oneshot(prompt_config, on_event=on_event)


async def _run_legacy(
    config: Any,
    *,
    source: TextIO,
    out: TextIO,
    err: TextIO,
    quiet: bool,
    max_workers: int | None = None,
) -> int:
    """Preserve deterministic line-oriented behavior for pipes and tests."""
    from cambium import oneshot, render, stats
    from cambium.auth import AuthError
    from cambium.cli_support import ExitCode
    from cambium.supervisor import SessionAlreadyRunningError

    failed = False
    live_render_enabled = True
    try:
        while True:
            prompt = _read_prompt(source, out)
            if prompt is None:
                out.write("\n")
                out.flush()
                return ExitCode.FAILURE if failed else ExitCode.SUCCESS
            if _is_quit_prompt(prompt):
                return ExitCode.FAILURE if failed else ExitCode.SUCCESS
            if not prompt.strip():
                continue
            try:
                session_dir = (
                    Path(config.session_root).expanduser().resolve()
                    if config.session_root is not None
                    else oneshot.allocate_session_dir(oneshot.resolve_repo(config.repo))
                )
                prompt_config = replace(config, prompt=prompt, session_root=session_dir)

                def _live_sink(
                    record: dict[str, Any],
                ) -> None:
                    nonlocal live_render_enabled
                    if not live_render_enabled:
                        return

                    def draw_live() -> None:
                        if not quiet and record.get("kind") != "response_chunk":
                            _write_line(out, render.render_event_line(record, stream=out))
                        out.flush()

                    live_render_enabled = _safe_live_draw(
                        draw_live,
                        error=err,
                        disable=lambda: None,
                    )

                response = await _run_legacy_oneshot(
                    oneshot,
                    prompt_config,
                    on_event=_live_sink,
                    max_workers=max_workers,
                )
                if response.exit_code != 0:
                    failed = True
            except BrokenPipeError:
                return ExitCode.SUCCESS
            except (AuthError, OSError, SessionAlreadyRunningError, ValueError) as exc:
                failed = True
                _write_line(err, sanitize_terminal_text(f"cambium tui: {exc}", single_line=True))
                continue
            _write_result(out, render, response)
            try:
                worktree = (
                    str(prompt_config.worktree_path)
                    if prompt_config.worktree_path is not None
                    else str(session_dir / "wt")
                )
                stats_line = render.render_usage_stats_line(
                    stats.session_usage_stats(session_dir), worktree=worktree
                )
            except (OSError, StoreError, ValueError, sqlite3.Error) as exc:
                _write_line(
                    err,
                    sanitize_terminal_text(
                        f"cambium tui: usage stats unavailable: {exc}", single_line=True
                    ),
                )
                stats_line = ""
            _write_line(out, stats_line)
            out.flush()
    except KeyboardInterrupt:
        out.write("\n")
        out.flush()
        return ExitCode.INTERRUPTED
    except BrokenPipeError:
        return ExitCode.SUCCESS


def _cmd_focus(argument: str, snapshot: SessionSnapshot, timeline: LinearTimeline | None) -> str:
    choices = [agent.task_id for agent in snapshot.agents]
    if not argument:
        return "focus: " + ", ".join(choices) + " (F6 cycles without submitting input)"
    if argument not in choices:
        return f"unknown task: {argument}"
    if timeline is None:
        return "focus unavailable without a timeline"
    timeline.selected_task_id = argument
    return f"focused: {argument}; /inspect shows its recorded state"


def _cmd_inspect(
    argument: str, session: InteractiveSession, timeline: LinearTimeline | None
) -> str:
    from ..state_view import state_text

    selected = timeline.selected_task_id if timeline is not None else None
    try:
        return state_text(session.root, argument or selected)
    except (OSError, ValueError, StoreError) as exc:
        return f"state unavailable: {exc}"


def _cmd_quota() -> str:
    try:
        windows = read_quota_snapshots()
    except (OSError, QuotaLedgerError) as exc:
        return f"quota: unavailable ({exc})"
    rows = render_quota_rows(windows)
    if not rows:
        return "quota: no provider quota observations"
    return "\n".join(("quota:", *rows))


def _cmd_model(argument: str, session: InteractiveSession) -> str:
    if argument:
        return session.set_model_preference(argument)
    try:
        options = session.eligible_provider_models()
    except (OSError, ValueError, InteractiveSessionError) as exc:
        return f"model: provider config/auth unavailable ({exc})"
    if not options:
        return "model: no eligible provider/model targets (enabled + credential-ready)"
    current_provider = session.provider
    current_model = session.model
    lines = ["eligible provider/model targets (enabled + credential-ready):"]
    for provider, model in options:
        current = provider == current_provider and (
            current_model in {None, "auto"} or model == current_model
        )
        marker = "* " if current else "  "
        suffix = " (current)" if current else ""
        lines.append(f"{marker}{provider}:{model}{suffix}")
    return "\n".join(lines)


def _cmd_branches(session: InteractiveSession) -> str:
    heads = session.branch_heads()
    if not heads:
        return "branches: none (no durable checkpoints)"
    lines = ["branches:"]
    for head in heads:
        marker = "* " if head.current else "  "
        lines.append(
            f"{marker}turn={head.turn} epoch={head.epoch} checkpoint={head.checkpoint_ref}"
        )
    return "\n".join(lines)


def _cmd_fork(argument: str, session: InteractiveSession) -> str:
    if argument:
        return "usage: /fork"
    try:
        return session.fork()
    except InteractiveSessionError as exc:
        return str(exc)


def _cmd_events(snapshot: SessionSnapshot) -> str:
    if not snapshot.recent_events:
        return "events: none"
    lines = ["events:"]
    for event in snapshot.recent_events:
        task = event.task_id or "-"
        detail = f"  {event.detail}" if event.detail else ""
        lines.append(f"  #{event.seq:<6} {event.kind:<28} {task}{detail}")
    return "\n".join(lines)


def _cmd_status(
    session: InteractiveSession,
    cumulative: Cumulative,
    snapshot: SessionSnapshot,
    *,
    active: bool,
) -> str:
    lines = [
        session.describe(),
        branch_line(session),
        context_line(snapshot),
        cumulative.line(snapshot=snapshot, active=active),
    ]
    timing = timing_line(snapshot)
    if timing is not None:
        lines.append(timing)
    lines.extend(render_agent_lines(snapshot))
    return "\n".join(lines)


def _command_output(
    command: str,
    *,
    session: InteractiveSession,
    cumulative: Cumulative,
    snapshot: SessionSnapshot,
    timeline: LinearTimeline | None = None,
    active: bool = False,
) -> str | None:
    parts = command.split(maxsplit=1)
    name = parts[0] if parts else command
    argument = parts[1].strip() if len(parts) == 2 else ""
    if name == "/focus":
        return _cmd_focus(argument, snapshot, timeline)
    if name == "/inspect":
        return _cmd_inspect(argument, session, timeline)
    if name == "/model":
        return _cmd_model(argument, session)
    if name == "/fork":
        return _cmd_fork(argument, session)
    if argument:
        return None
    no_arg_handlers: dict[str, Callable[[], str]] = {
        "/help": lambda: _HELP,
        "/usage": lambda: cumulative.line(snapshot=snapshot, active=active),
        "/agents": lambda: "\n".join(render_agent_lines(snapshot)),
        "/context": lambda: context_line(snapshot),
        "/session": session.describe,
        "/quota": lambda: _cmd_quota(),
        "/branches": lambda: _cmd_branches(session),
        "/compact": session.compact,
        "/detail": lambda: (
            "detail: unavailable"
            if timeline is None
            else f"detail: {'shown' if timeline.toggle_detail() else 'hidden'}"
        ),
        "/events": lambda: _cmd_events(snapshot),
        "/tail": lambda: _cmd_events(snapshot),
        "/cancel": lambda: "No turn is active; press Ctrl-C while a turn is running.",
        "/status": lambda: _cmd_status(session, cumulative, snapshot, active=active),
    }
    handler = no_arg_handlers.get(name)
    return handler() if handler is not None else None


def _install_loop_signal(
    loop: asyncio.AbstractEventLoop, sig: Any, handler: Callable[[], None]
) -> tuple[bool, Any]:
    if sig is None:
        return False, None
    try:
        previous = signal.getsignal(sig)
        loop.add_signal_handler(sig, handler)
        return True, previous
    except (NotImplementedError, OSError, RuntimeError, ValueError):
        return False, None


def _restore_loop_signal(
    loop: asyncio.AbstractEventLoop, sig: Any, installed: bool, previous: Any
) -> None:
    if not installed or sig is None:
        return
    try:
        loop.remove_signal_handler(sig)
    finally:
        if previous is not None:
            try:
                signal.signal(sig, previous)
            except (OSError, ValueError):
                pass


class _InteractiveTuiRunner:
    """State holder for one persistent interactive TUI session."""

    def __init__(
        self,
        config: Any,
        *,
        session: InteractiveSession,
        transcript: Transcript,
        billing_labels: dict[str, str],
        cumulative: Cumulative,
        last_snapshot: SessionSnapshot,
        source: TextIO,
        out: TextIO,
        err: TextIO,
        quiet: bool,
        max_workers: int | None,
    ) -> None:
        self.config = config
        self.session = session
        self.transcript = transcript
        self.billing_labels = billing_labels
        self.cumulative = cumulative
        self.last_snapshot = last_snapshot
        self.source = source
        self.out = out
        self.err = err
        self.quiet = bool(quiet)
        config_max_workers = getattr(config, "max_workers", None)
        if max_workers and max_workers > 0:
            self.max_workers: int | None = max_workers
        elif isinstance(config_max_workers, int) and config_max_workers > 0:
            self.max_workers = config_max_workers
        else:
            self.max_workers = None
        self.state = ObservabilityState(recent_limit=16)
        self.sequence = 0
        self.failed = False
        self.native_input = source is sys.stdin and out is sys.stdout
        capabilities = terminal_capabilities(out)
        self.timeline_stream = SynchronizedOutput(out, enabled=capabilities.synchronized_output)
        self.timeline = LinearTimeline(cast(TextIO, self.timeline_stream), enabled=not quiet)
        self.timeline.color = capabilities.color_depth
        self.live_render_enabled = True
        self.history_path = _history_path(session)
        self.loop = asyncio.get_running_loop()
        self.pending_prompts: deque[str] = deque()
        self.input_task: asyncio.Task[str | None] | None = None
        self.reader_threads: set[threading.Thread] = set()
        self.input_eof = False
        self.input_closing = False
        self.turn_active = False
        self.active_turn: InteractiveTurn | None = None
        self.active_activity: ActivityState | None = None
        self.editor: Any = None
        self.response_seen = False

    def _announce_start(self) -> None:
        if self.session.reconnected:
            message = self.session.resume_summary()
            if self.session.recovered_stale_lock:
                message += "\nRecovered a stale frontend lock from a terminated process."
            self.transcript.system(message)
        elif self.session.turn:
            self.transcript.system(
                "Cambium interactive session\n"
                f"Reopened persistent branch at turn {self.session.turn}. "
                "Durable turn artifacts and the latest context checkpoint were restored."
            )
        else:
            self.transcript.system(
                "Cambium interactive session\n"
                "Persistent CAST branch ready. Type /help for commands."
            )

    def _disable_live_render(self) -> None:
        self.timeline.enabled = False
        try:
            self.timeline_stream.flush()
        except (BrokenPipeError, OSError, ValueError):
            pass

    def _draw_timeline(
        self,
        snapshot: SessionSnapshot,
        *,
        active: bool = False,
        activity_line: str = "",
        force: bool = False,
        include_usage: bool | None = None,
    ) -> None:
        with self.timeline_stream.frame():
            self.timeline.draw(
                snapshot,
                self.transcript,
                session_description=self.session.describe(),
                branch_line=branch_line(self.session),
                cumulative_line=self.cumulative.line(
                    snapshot=snapshot,
                    active=active if include_usage is None else include_usage,
                ),
                activity_line=activity_line,
                turn_active=active,
                force=force,
            )

    def _draw_timeline_activity(self, activity_line: str) -> None:
        with self.timeline_stream.frame():
            self.timeline.draw_activity(activity_line)

    def _flush_timeline(self) -> None:
        if not self.timeline.has_pending_draw:
            self.timeline.flush()
            return
        with self.timeline_stream.frame():
            self.timeline.flush()

    def _draw_final(self, snapshot: SessionSnapshot, *, activity_line: str = "") -> None:
        if not self.live_render_enabled:
            return
        self._draw_timeline(snapshot, activity_line=activity_line, force=True)

    def _guarded_draw(self, draw: Callable[[], None]) -> None:
        self.live_render_enabled = _safe_live_draw(
            draw,
            error=self.err,
            disable=self._disable_live_render,
        )

    def _redraw_for_resize(self) -> None:
        """Repaint the complete current frame after SIGWINCH."""
        if not self.live_render_enabled or not self.timeline.enabled:
            return

        def redraw() -> None:
            if (
                self.turn_active
                and self.active_turn is not None
                and self.active_activity is not None
            ):
                snapshot = self.state.snapshot(session_dir=self.active_turn.session_dir)
                activity_line = self.active_activity.render()
                running = True
            else:
                snapshot = self.last_snapshot
                activity_line = ""
                running = False
            self._draw_timeline(
                snapshot,
                active=running,
                activity_line=activity_line,
                force=True,
            )

        self._guarded_draw(redraw)

    def _focus_next(self) -> None:
        snapshot = self.state.snapshot() if self.turn_active else self.last_snapshot
        choices = [agent.task_id for agent in snapshot.agents]
        if not choices:
            return
        selected = self.timeline.selected_task_id
        index = choices.index(selected) if selected in choices else 0
        self.timeline.selected_task_id = choices[(index + 1) % len(choices)]
        self._redraw_for_resize()

    async def _read_line_source(self) -> str | None:
        """Read a prompt without stopping live turn events or input steering."""
        if self.editor is not None:
            return await self.editor.read()
        result: asyncio.Future[str | None] = self.loop.create_future()

        def deliver(value: str | None = None, error: BaseException | None = None) -> None:
            if result.done():
                return
            if error is None:
                result.set_result(value)
            else:
                result.set_exception(error)

        def read() -> None:
            error: BaseException | None
            try:
                if self.quiet:
                    value = _read_prompt(self.source, self.out, native=self.native_input)
                else:
                    value = _read_timeline_prompt(
                        self.source, self.timeline, native=self.native_input
                    )
            except BaseException as exc:
                value, error = None, exc
            else:
                error = None
            try:
                self.loop.call_soon_threadsafe(deliver, value, error)
            except RuntimeError:
                pass
            finally:
                self.reader_threads.discard(threading.current_thread())

        reader = threading.Thread(target=read, name="cambium-tui-input", daemon=True)
        self.reader_threads.add(reader)
        reader.start()
        return await result

    def _start_input_read(self) -> None:
        if self.input_task is None and not self.input_eof and not self.input_closing:
            self.input_task = self.loop.create_task(self._read_line_source())

    async def _next_prompt(self) -> str | None:
        """Return queued input first, then wait for the next line source value."""
        if self.pending_prompts:
            self._flush_timeline()
            return self.pending_prompts.popleft()
        self._start_input_read()
        if self.input_task is None:
            return None
        task = self.input_task
        prompt = await task
        self.input_task = None
        self._flush_timeline()
        if prompt is None:
            self.input_eof = True
        return prompt

    async def _close_input_reader(self) -> None:
        """Cancel a pending input read when the timeline is shutting down."""
        task = self.input_task
        self.input_task = None
        if task is not None:
            if not task.done():
                task.cancel()
            try:
                await task
            except BaseException:
                pass
        for reader in tuple(self.reader_threads):
            reader.join(timeout=0.05)

    def _emit_quiet(self, message: str) -> None:
        if self.quiet and message:
            _write_line(self.out, message)
            self.out.flush()

    def _handle_idle_command(self, command: str) -> bool:
        if command == "v":
            expanded = self.transcript.toggle_tool_details()
            message = f"tool details: {'expanded' if expanded else 'compact'}"
            self.transcript.system(message)
            self._emit_quiet(message)
            return True
        if command == "!cancel":
            message = "No turn is active; press !cancel or Ctrl-C while a turn is running."
            self.transcript.system(message)
            self._emit_quiet(message)
            return True
        if command == "/clear":
            self.transcript.clear()
            message = "Timeline cleared; durable session history is unchanged."
            self.transcript.system(message)
            self._emit_quiet(message)
            return True
        if command == "/new":
            self.session.reset()
            self.state = ObservabilityState(recent_limit=16)
            self.last_snapshot = self.state.snapshot()
            self.cumulative = Cumulative(billing_labels=dict(self.billing_labels))
            self.sequence = 0
            self.transcript.clear()
            message = "Started a fresh semantic branch; old artifacts remain durable."
            self.transcript.system(message)
            self._emit_quiet(message)
            return True
        if command.startswith("/"):
            output = _command_output(
                command,
                session=self.session,
                cumulative=self.cumulative,
                snapshot=self.last_snapshot,
                timeline=self.timeline,
            )
            if output is None:
                message = f"Unknown command: {command}. Type /help."
                self.transcript.error(message)
                self._emit_quiet(message)
            else:
                self.transcript.system(output)
                self._emit_quiet(output)
            return True
        return False

    def _begin_turn_state(self, prompt: str) -> InteractiveTurn:
        self.transcript.user(prompt)
        turn = self.session.prepare_turn(prompt)
        self.state = ObservabilityState(recent_limit=16)
        self.state.seed_context(self.last_snapshot.context)
        self.sequence = 1
        self.state.apply(
            {
                "seq": self.sequence,
                "kind": "interactive_turn_started",
                "task_id": turn.config.task_id or "interactive-main",
                "payload": {"turn": turn.number, "task": turn.config.prompt},
            }
        )
        return turn

    async def _activity_ticks(self, activity: ActivityState) -> None:
        try:
            while activity.active:
                await asyncio.sleep(0.1)
                if activity.active and self.live_render_enabled:
                    self._guarded_draw(lambda: self._draw_timeline_activity(activity.tick()))
                    if not self.live_render_enabled:
                        return
        except asyncio.CancelledError:
            raise
        except (BrokenPipeError, OSError, ValueError):
            return

    def _on_live_event(
        self,
        record: dict[str, Any],
        *,
        activity: ActivityState,
        turn: InteractiveTurn,
    ) -> None:
        self.session.observe_event(turn, record)
        self.transcript.observe_event(record)
        if record.get("kind") == "response_chunk":
            self.response_seen = True
        activity.observe_event(record)
        self.sequence += 1
        self.state.apply({**record, "seq": self.sequence})
        if self.live_render_enabled:
            live_snapshot = self.state.snapshot(session_dir=turn.session_dir)
            self._guarded_draw(
                lambda: self._draw_timeline(
                    live_snapshot,
                    active=True,
                    activity_line=activity.render(),
                ),
            )

    def _handle_active_input(
        self,
        queued_prompt: str | None,
        *,
        turn: Any,
        request_cancel: Callable[[], None],
    ) -> bool:
        if queued_prompt is None:
            self.input_eof = True
            return False
        if queued_prompt.strip() in {"!cancel", "/cancel"}:
            request_cancel()
            return True
        command = queued_prompt.strip()
        inspection = (
            _command_output(
                command,
                session=self.session,
                cumulative=self.cumulative,
                snapshot=self.state.snapshot(session_dir=turn.session_dir),
                timeline=self.timeline,
                active=True,
            )
            if command and command.split(maxsplit=1)[0] in _LIVE_COMMANDS
            else None
        )
        notice = inspection or (f"queued: {queued_prompt}" if command else None)
        if notice is None:
            return False
        if inspection is None:
            self.pending_prompts.append(queued_prompt)
            if _is_quit_prompt(queued_prompt):
                self.input_closing = True
        self.transcript.system(notice)
        self._emit_quiet(notice)
        if not self.live_render_enabled:
            return False
        queued_snapshot = self.state.snapshot(session_dir=turn.session_dir)
        self._guarded_draw(
            lambda: self._draw_timeline(queued_snapshot, active=True, force=True),
        )
        return False

    async def _await_turn_task(
        self,
        turn_task: asyncio.Task[Any],
        *,
        turn: Any,
        request_cancel: Callable[[], None],
    ) -> Any:
        while True:
            wait_tasks: set[asyncio.Task[Any]] = {turn_task}
            if self.input_task is not None:
                wait_tasks.add(self.input_task)
            done, _ = await asyncio.wait(wait_tasks, return_when=asyncio.FIRST_COMPLETED)
            if self.input_task is not None and self.input_task in done:
                task = self.input_task
                self.input_task = None
                queued_prompt = task.result()
                self._flush_timeline()
                cancelling = self._handle_active_input(
                    queued_prompt, turn=turn, request_cancel=request_cancel
                )
                if not cancelling and turn_task not in done and not turn_task.done():
                    self._start_input_read()
            if turn_task in done:
                return await turn_task

    def _accumulate_turn(self, turn: InteractiveTurn) -> SessionSnapshot:
        snapshot = self.state.snapshot(session_dir=turn.session_dir)
        self.last_snapshot = snapshot
        self.cumulative.add(snapshot)
        return snapshot

    def _record_turn_cancelled(self, turn: Any, activity: ActivityState) -> None:
        self.session.complete_turn(turn, succeeded=False)
        activity.cancel()
        snapshot = self._accumulate_turn(turn)
        self.transcript.finish_stream()
        notice = "turn cancelled; the previous successful checkpoint remains the branch head."
        self.transcript.system(notice)
        self._emit_quiet(notice)
        self._draw_final(snapshot)

    def _record_turn_error(
        self, turn: Any, activity: ActivityState, exc: BaseException, *, completed: bool
    ) -> None:
        if not completed:
            self.session.complete_turn(turn, succeeded=False)
        activity.complete(succeeded=False)
        self.failed = True
        self.transcript.error(str(exc))
        self.transcript.finish_stream()
        _write_line(self.err, sanitize_terminal_text(f"cambium tui: {exc}", single_line=True))
        snapshot = self._accumulate_turn(turn)
        self._draw_final(snapshot, activity_line=activity.status_line())

    async def _cleanup_turn_run(
        self,
        activity: ActivityState,
        activity_task: asyncio.Task[None],
        signal_installed: bool,
        previous_sigint: Any,
    ) -> None:
        activity.stop()
        activity_task.cancel()
        try:
            await activity_task
        except asyncio.CancelledError:
            pass
        _restore_loop_signal(self.loop, signal.SIGINT, signal_installed, previous_sigint)
        self.turn_active = False
        self.active_turn = None
        self.active_activity = None

    def _prepare_turn_or_record_error(self, prompt: str) -> InteractiveTurn | None:
        from cambium.auth import AuthError

        try:
            return self._begin_turn_state(prompt)
        except (AuthError, InteractiveSessionError, OSError, ValueError) as exc:
            self.failed = True
            self.transcript.error(str(exc))
            _write_line(self.err, sanitize_terminal_text(f"cambium tui: {exc}", single_line=True))
            self._draw_final(self.last_snapshot)
            return None

    def _finish_turn_output(
        self, turn: InteractiveTurn, response: Any, activity: ActivityState, render: Any
    ) -> None:
        snapshot = self._accumulate_turn(turn)
        self.transcript.finish_stream(
            None if self.response_seen else response_markdown(render, response)
        )
        if self.quiet:
            _write_result(self.out, render, response)
            self.out.flush()
        self._draw_final(snapshot, activity_line=activity.status_line())

    async def _execute_turn(self, prompt: str) -> int | None:
        from cambium import render
        from cambium.auth import AuthError
        from cambium.cli_support import ExitCode
        from cambium.supervisor import SessionAlreadyRunningError

        turn = self._prepare_turn_or_record_error(prompt)
        if turn is None:
            return None
        completed = False
        cancel_requested = False
        self.response_seen = False
        activity = ActivityState(root_task_id=turn.config.task_id or "interactive-main")
        activity.start()
        self.active_turn = turn
        self.active_activity = activity
        initial_snapshot = self.state.snapshot(session_dir=turn.session_dir)
        self._draw_timeline(
            initial_snapshot,
            active=True,
            activity_line=activity.render(),
            include_usage=False,
        )
        activity_task = self.loop.create_task(self._activity_ticks(activity))

        self._start_input_read()
        self.turn_active = True
        run_kwargs: dict[str, Any] = {
            "on_event": lambda record: self._on_live_event(
                record,
                activity=activity,
                turn=turn,
            )
        }
        if self.max_workers:
            run_kwargs["max_concurrent_tasks"] = self.max_workers
        turn_task = self.loop.create_task(self.session.run_turn(turn, **run_kwargs))

        def request_cancel() -> None:
            nonlocal cancel_requested
            if not turn_task.done():
                cancel_requested = True
                turn_task.cancel()

        signal_installed, previous_sigint = _install_loop_signal(
            self.loop, signal.SIGINT, request_cancel
        )
        try:
            try:
                response = await self._await_turn_task(
                    turn_task, turn=turn, request_cancel=request_cancel
                )
            except asyncio.CancelledError:
                if not cancel_requested:
                    raise
                completed = True
                self._record_turn_cancelled(turn, activity)
                return None
            finally:
                # asyncio.wait does not cancel its children when the frontend
                # exits. Finish supervisor cleanup before releasing the session.
                if not turn_task.done():
                    turn_task.cancel()
                    try:
                        await turn_task
                    except asyncio.CancelledError:
                        pass

            self.session.observe_result(turn, response)
            succeeded = response.exit_code == 0
            self.session.complete_turn(turn, succeeded=succeeded)
            activity.complete(succeeded=succeeded)
            completed = True
            if not succeeded:
                self.failed = True
        except BrokenPipeError:
            if not completed:
                self.session.complete_turn(turn, succeeded=False)
            return ExitCode.SUCCESS
        except (
            AuthError,
            InteractiveSessionError,
            OSError,
            SessionAlreadyRunningError,
            ValueError,
        ) as exc:
            self._record_turn_error(turn, activity, exc, completed=completed)
            return None
        except BaseException:
            if not completed:
                self.session.complete_turn(turn, succeeded=False)
            raise
        finally:
            await self._cleanup_turn_run(activity, activity_task, signal_installed, previous_sigint)

        self._finish_turn_output(turn, response, activity, render)
        return None

    async def run(self) -> int:
        from cambium.cli_support import ExitCode

        self._announce_start()
        if self.native_input and os.name != "posix":
            _bind_readline_paste_key()
            _load_history(self.history_path)

        sigwinch = getattr(signal, "SIGWINCH", None)
        sigwinch_installed, previous_sigwinch = _install_loop_signal(
            self.loop, sigwinch, self._redraw_for_resize
        )
        try:
            if self.native_input and os.name == "posix" and self.timeline.enabled:
                from .terminal import TerminalInput

                self.editor = TerminalInput(
                    self.source.fileno(),
                    self.timeline,
                    self.history_path,
                    interrupt=lambda: "/cancel" if self.turn_active else None,
                    focus=self._focus_next,
                )
            with self.timeline:
                while True:
                    self._draw_timeline(self.last_snapshot)
                    prompt = await self._next_prompt()
                    if prompt is None or _is_quit_prompt(prompt):
                        return ExitCode.FAILURE if self.failed else ExitCode.SUCCESS
                    command = prompt.strip()
                    if not command or self._handle_idle_command(command):
                        continue
                    early_exit = await self._execute_turn(prompt)
                    if early_exit is not None:
                        return early_exit
        except asyncio.CancelledError:
            if not self.native_input or self.turn_active:
                raise
            return ExitCode.SUCCESS
        except KeyboardInterrupt:
            if not self.native_input or self.turn_active:
                return ExitCode.INTERRUPTED
            return ExitCode.SUCCESS
        except BrokenPipeError:
            return ExitCode.SUCCESS
        finally:
            _restore_loop_signal(self.loop, sigwinch, sigwinch_installed, previous_sigwinch)
            try:
                self.timeline_stream.flush()
            except (BrokenPipeError, OSError, ValueError):
                pass
            await self._close_input_reader()
            if self.editor is not None:
                self.editor.close()
            elif self.native_input:
                _save_history(self.history_path)


async def _run_interactive(
    config: Any,
    *,
    source: TextIO,
    out: TextIO,
    err: TextIO,
    quiet: bool,
    max_workers: int | None = None,
) -> int:
    """Run one persistent cache-aligned branch in one linear timeline."""
    from cambium.auth import AuthError
    from cambium.cli_support import ExitCode

    try:
        session = InteractiveSession(config)
        session.acquire()
    except InteractiveSessionBusyError as exc:
        _write_line(err, sanitize_terminal_text(f"cambium tui: {exc}", single_line=True))
        return ExitCode.TEMPORARY_FAILURE
    except (AuthError, InteractiveSessionError, OSError, ValueError) as exc:
        _write_line(err, sanitize_terminal_text(f"cambium tui: {exc}", single_line=True))
        return ExitCode.FAILURE

    try:
        transcript = Transcript()
        billing_labels = provider_billing_labels(config, session.repo)
        cumulative, last_snapshot = restore_history(
            session,
            transcript=transcript,
            billing_labels=billing_labels,
        )
        runner = _InteractiveTuiRunner(
            config,
            session=session,
            transcript=transcript,
            billing_labels=billing_labels,
            cumulative=cumulative,
            last_snapshot=last_snapshot,
            source=source,
            out=out,
            err=err,
            quiet=quiet,
            max_workers=max_workers,
        )
        return await runner.run()
    finally:
        session.release()


async def run_tui(
    config,
    *,
    input_stream=None,
    output_stream=None,
    error_stream=None,
    quiet=False,
    max_workers: int | None = 0,
) -> int:
    """Run Cambium's terminal frontend.

    Real terminals receive the persistent semantic-branch timeline. Pipes and
    injected streams retain the deterministic line-oriented adapter used by
    scripts and tests.
    """
    source = sys.stdin if input_stream is None else input_stream
    out = sys.stdout if output_stream is None else output_stream
    err = sys.stderr if error_stream is None else error_stream
    capabilities = terminal_capabilities(out)
    cursor_safe = capabilities.cursor_controls
    if is_tty(source) and is_tty(out) and cursor_safe:
        return await _run_interactive(
            config,
            source=source,
            out=out,
            err=err,
            quiet=quiet,
            max_workers=max_workers,
        )
    return await _run_legacy(
        config,
        source=source,
        out=out,
        err=err,
        quiet=quiet,
        max_workers=max_workers,
    )


__all__ = ["run_tui"]
