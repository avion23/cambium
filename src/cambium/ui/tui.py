"""Interactive terminal frontend with a persistent semantic branch and timeline."""

from __future__ import annotations

import asyncio
import builtins
import json
import math
import os
import signal
import sqlite3
import sys
import threading
from collections import OrderedDict, deque
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, TextIO, cast

from ..interactive import (
    InteractiveSession,
    InteractiveSessionBusyError,
    InteractiveSessionError,
)
from ..observability import ObservabilityState, SessionSnapshot
from ..provider_scheduler import QuotaLedgerError, read_quota_snapshots
from ..render import render_agent_lines
from ..store import StoreError, iter_event_pages
from ..supervisor import reconstruct_response
from ..textutil import sanitize_terminal_text
from ..worker import MAX_RESPONSE_DURABLE_CHUNKS
from .render_markdown import render_markdown_if_tty
from .terminal import SynchronizedOutput, terminal_capabilities
from .tui_screen import (
    ASSISTANT_STREAM_KINDS,
    CHILD_RESULT_KINDS,
    CHILD_START_KINDS,
    FAILURE_EVENT_KINDS,
    PARENT_RESUME_KINDS,
    PARENT_WAIT_KINDS,
    TOOL_STREAM_KINDS,
    ActivityState,
    LinearTimeline,
    Transcript,
    render_quota_rows,
)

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


@dataclass(slots=True)
class _Cumulative:
    calls: int = 0
    summary_calls: int = 0
    input_tokens: int = 0
    output_tokens: int = 0
    cached_tokens: int = 0
    total_tokens: int = 0
    estimated_cost_usd: float = 0.0
    latest_output_tokens_per_s: float = 0.0
    billing_labels: dict[str, str] = field(default_factory=dict)
    providers_seen: set[str] = field(default_factory=set)

    @staticmethod
    def _providers(snapshot: Any) -> set[str]:
        return {
            provider
            for agent in getattr(snapshot, "agents", ())
            if (provider := getattr(agent, "provider", None)) and isinstance(provider, str)
        }

    def add(self, snapshot: SessionSnapshot) -> None:
        self.providers_seen.update(self._providers(snapshot))
        self.calls += snapshot.calls
        self.summary_calls += snapshot.summary_calls
        self.input_tokens += snapshot.input_tokens
        self.output_tokens += snapshot.output_tokens
        self.cached_tokens += snapshot.cached_tokens
        self.total_tokens += snapshot.total_tokens
        self.estimated_cost_usd += snapshot.estimated_cost_usd
        rates = [
            agent.output_tokens_per_s
            for agent in snapshot.agents
            if agent.output_tokens_per_s is not None
        ]
        self.latest_output_tokens_per_s = sum(rates)

    def line(self, *, snapshot: SessionSnapshot | None = None, active: bool = False) -> str:
        totals = {
            key: getattr(self, key) + (getattr(snapshot, key, 0) if active else 0)
            for key in (
                "calls",
                "summary_calls",
                "input_tokens",
                "output_tokens",
                "cached_tokens",
                "total_tokens",
                "estimated_cost_usd",
            )
        }
        cache_rate = (
            min(1.0, totals["cached_tokens"] / totals["input_tokens"])
            if totals["cached_tokens"] > 0 and totals["input_tokens"] > 0
            else None
        )
        cache_label = f"{cache_rate:.0%}" if cache_rate is not None else "n/a"
        rate = (
            snapshot.output_tokens_per_s if active and snapshot else self.latest_output_tokens_per_s
        )
        providers = set(self.providers_seen)
        if snapshot is not None:
            providers.update(self._providers(snapshot))
        subscription = any(
            self.billing_labels.get(provider) == "subscription" for provider in providers
        )
        if subscription and totals["estimated_cost_usd"] <= 0:
            cost = "subscription"
        elif (
            totals["estimated_cost_usd"] <= 0
            and providers
            and all(self.billing_labels.get(provider) == "free" for provider in providers)
        ):
            cost = "free"
        else:
            cost = f"${totals['estimated_cost_usd']:.6f}"
        return (
            "usage: "
            f"calls={totals['calls']} summaries={totals['summary_calls']} "
            f"tokens={totals['total_tokens']} "
            f"(in={totals['input_tokens']} out={totals['output_tokens']} "
            f"cached={totals['cached_tokens']} ({cache_label})) "
            f"out/s={rate:.1f} "
            f"cost={cost}"
        )


def _provider_billing_labels(config: Any, repo: Path) -> dict[str, str]:
    """Load non-secret billing labels for providers used by the live TUI.

    Codex OAuth entries from older provider files may omit ``billing_mode``.
    When their auth mode is ``codex_chatgpt`` and every token tariff is zero,
    the UI treats that combination as subscription-backed.  This is a
    presentation-only heuristic. API-key providers are labelled free only
    when configured that way; missing tariffs are not evidence of free usage.
    """
    try:
        from .. import oneshot
        from ..provider_config import AuthMode, BillingMode, load_providers

        provider_path = oneshot.provider_config_path(config, repo)
        providers = load_providers(provider_path)
    except (ImportError, OSError, ValueError):
        return {}

    labels: dict[str, str] = {}
    for provider in providers:
        name = getattr(provider, "name", None)
        if not isinstance(name, str) or not name:
            continue
        mode = getattr(getattr(provider, "billing_mode", None), "value", None)
        if mode == BillingMode.SUBSCRIPTION.value:
            labels[name] = "subscription"
            continue
        if mode == BillingMode.FREE.value:
            labels[name] = "free"
            continue

        prices = (
            getattr(provider, "price_per_1m_in", 0.0),
            getattr(provider, "price_per_1m_cached_in", 0.0),
            getattr(provider, "price_per_1m_out", 0.0),
        )
        zero_tariffs = all(
            not isinstance(price, bool)
            and isinstance(price, int | float)
            and math.isfinite(price)
            and price == 0.0
            for price in prices
        )
        auth = getattr(getattr(provider, "auth", None), "value", None)
        if zero_tariffs and auth == AuthMode.CODEX_CHATGPT.value:
            labels[name] = "subscription"
        else:
            labels[name] = "metered"
    return labels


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


def _is_tty(stream: Any) -> bool:
    try:
        return bool(getattr(stream, "isatty", lambda: False)())
    except (AttributeError, OSError, ValueError):
        return False


def _safe(value: Any, *, single_line: bool = False) -> str:
    clean = sanitize_terminal_text(value, single_line=single_line)
    return clean.encode("utf-8", errors="backslashreplace").decode("utf-8")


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
                _safe(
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
    if not (_is_tty(source) and _is_tty(out) and terminal_capabilities(out).cursor_controls):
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
    if not _is_tty(source):
        return _safe(value).rstrip("\r\n")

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
            return _safe(_strip_bracketed_paste_markers(accumulated[:end] + suffix))
        if start < 0 and not pending:
            return _safe(_strip_bracketed_paste_markers(accumulated)).rstrip("\r\n")

        line = source.readline()
        if line == "":
            return _safe(_strip_bracketed_paste_markers(accumulated)).rstrip("\r\n")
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
            if _is_tty(source) and callable(add_history):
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
    while True:
        if value == "":
            return "\n".join(lines)
        if not value.endswith("\\"):
            if lines:
                lines.append(value)
                return "\n".join(lines)
            return value
        lines.append(value[:-1])
        next_value = read_next()
        if next_value is None:
            return "\n".join(lines)
        value = next_value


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
    """Route terminal paste framing through readline's paste handler.

    ``_input_line`` enables terminal bracketed paste around every native
    ``input()`` read, but only readline builds that bind the paste-begin key
    consume the ``\\e[200~`` / ``\\e[201~`` framing.  Where the key is unbound
    (libedit, GNU readline < 8.0, an inputrc remap) readline swallows the
    markers and every newline inside a paste accepts its own prompt line.
    Binding the key here — after readline initialized, before the first
    ``input()`` — keeps a pasted multiline payload in one prompt regardless
    of the system inputrc.
    """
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


def _branch_line(session: InteractiveSession) -> str:
    seed = session.seed
    provider = session.provider or "auto"
    model = session.model or "auto"
    epoch = seed.epoch if seed is not None else 0
    return (
        f"branch: generation={session.branch_generation} turn={session.turn} "
        f"provider={provider} model={model} epoch={epoch}"
    )


def _event_payload(event: Mapping[str, Any]) -> Mapping[str, Any]:
    value = event.get("payload")
    return value if isinstance(value, Mapping) else {}


def _event_text(payload: Mapping[str, Any], *keys: str) -> str | None:
    for key in keys:
        value = payload.get(key)
        if isinstance(value, str) and value.strip():
            return value
    return None


def _response_identity(event: Mapping[str, Any]) -> tuple[str, int, str] | None:
    """Return a complete trusted response identity from an event envelope."""
    task_id = event.get("task_id")
    generation = event.get("generation")
    request_id = event.get("request_id")
    if (
        not isinstance(task_id, str)
        or not task_id
        or type(generation) is not int
        or generation <= 0
        or not isinstance(request_id, str)
        or not request_id
    ):
        return None
    return task_id, generation, request_id


def _without_result_text(event: Mapping[str, Any]) -> Mapping[str, Any]:
    """Remove compact result prose when durable response chunks are present."""
    payload = event.get("payload")
    if not isinstance(payload, Mapping) or not any(
        key in payload for key in ("summary", "assistant_text", "output_text")
    ):
        return event
    stripped = dict(payload)
    for key in ("summary", "assistant_text", "output_text"):
        stripped.pop(key, None)
    sanitized = dict(event)
    sanitized["payload"] = stripped
    return sanitized


def _queued_prompt_notice(prompt: str) -> str | None:
    return f"queued: {prompt}" if prompt.strip() else None


def _restore_result_summary(turn_dir: Path) -> str | None:
    result_path = turn_dir / ".cambium" / "result.json"
    try:
        with result_path.open(encoding="utf-8") as stream:
            document = json.load(stream)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(document, Mapping):
        return None
    summary = document.get("summary")
    return summary if isinstance(summary, str) and summary.strip() else None


_RESPONSE_IDENTITY_FIELDS = ("task_id", "generation", "request_id")
_RESPONSE_FAILURE_KINDS = frozenset(
    {
        "worker_failed",
        "task_failed",
        "worker_terminated",
        "join_invariant_failed",
        "merge_failed",
    }
)


@dataclass
class _ResponseLifecycleIndex:
    latest_task: dict[str, tuple[int, bool]] = field(default_factory=dict)
    latest_generation: dict[tuple[str, int], tuple[int, bool]] = field(default_factory=dict)
    latest_request: dict[tuple[str, str], tuple[int, bool]] = field(default_factory=dict)
    latest_identity: dict[tuple[str, int, str], tuple[int, bool]] = field(default_factory=dict)
    latest_session: tuple[int, bool] | None = None

    @staticmethod
    def _remember_latest(
        target: dict[Any, tuple[int, bool]], key: Any, sequence: int, blocked: bool
    ) -> None:
        previous = target.get(key)
        if previous is None or sequence > previous[0]:
            target[key] = (sequence, blocked)

    def _remember_lifecycle(
        self,
        event: Mapping[str, Any],
        sequence: int,
        blocked: bool,
        *,
        clear: bool = False,
    ) -> None:
        task_id = event.get("task_id")
        if not isinstance(task_id, str):
            return
        generation = event.get("generation")
        if clear:
            if type(generation) is not int:
                return
        elif generation is not None and type(generation) is not int:
            return
        request_id = event.get("request_id")
        if request_id is None:
            if generation is None:
                self._remember_latest(self.latest_task, task_id, sequence, blocked)
            else:
                self._remember_latest(
                    self.latest_generation, (task_id, generation), sequence, blocked
                )
            return
        if not isinstance(request_id, str):
            return
        if generation is None:
            self._remember_latest(self.latest_request, (task_id, request_id), sequence, blocked)
        else:
            self._remember_latest(
                self.latest_identity, (task_id, generation, request_id), sequence, blocked
            )

    def observe(self, sequence: int, event: Mapping[str, Any]) -> None:
        kind = event.get("kind")
        payload = event.get("payload")
        if kind in _RESPONSE_FAILURE_KINDS:
            recoverable_merge = (
                kind == "merge_failed"
                and isinstance(payload, Mapping)
                and payload.get("internal") is True
                and payload.get("recoverable") is True
            )
            if not recoverable_merge:
                self._remember_lifecycle(event, sequence, True)
        elif kind in {"merge_committed", "resolver_succeeded"}:
            self._remember_lifecycle(event, sequence, False, clear=True)
        elif kind == "exit":
            reason = payload.get("reason") if isinstance(payload, Mapping) else None
            if reason not in {"done", "succeeded", "success"}:
                self._remember_lifecycle(event, sequence, True)
        elif kind == "session_ended" and isinstance(payload, Mapping):
            if payload.get("session_status") == "cancelled":
                self.latest_session = (sequence, True)
            statuses = payload.get("results")
            if isinstance(statuses, Mapping):
                for task_id, status in statuses.items():
                    if isinstance(task_id, str) and status != "succeeded":
                        self._remember_latest(self.latest_task, task_id, sequence, True)

    def is_blocked(self, identity: tuple[str, int, str]) -> bool:
        task_id, generation, request_id = identity
        candidates = (
            self.latest_session,
            self.latest_task.get(task_id),
            self.latest_generation.get((task_id, generation)),
            self.latest_request.get((task_id, request_id)),
            self.latest_identity.get(identity),
        )
        latest = max((c for c in candidates if c is not None), default=None)
        return latest is not None and latest[1]


def _collect_response_event(
    event: dict[str, Any],
    response_events: dict[tuple[str, int, str], list[dict[str, Any]]],
) -> None:
    kind = event.get("kind")
    if kind == "response_chunk":
        identity = _response_identity(event)
        if identity in response_events:
            response_events[identity].append(event)
            return
        if not all(event.get(key) is not None for key in _RESPONSE_IDENTITY_FIELDS):
            payload = event.get("payload")
            fields = payload if isinstance(payload, Mapping) else event
            payload_identity = _response_identity(fields)
            if payload_identity in response_events:
                response_events[payload_identity].append(event)
    elif kind == "result":
        identity = _response_identity(event)
        if identity in response_events:
            response_events[identity].append(event)


def _reconstruct_response_batch(
    events: list[dict[str, Any]],
    response_identities: set[tuple[str, int, str]],
) -> dict[tuple[str, int, str], tuple[str, bool]]:
    """Reconstruct correlated responses from one sparse pass over a turn.

    ``reconstruct_response`` intentionally accepts a complete event stream so
    its validation rules stay simple and auditable. Replaying a turn with many
    concurrent responses should not make each identity rescan unrelated tool
    and lifecycle records. Keep only response records that can affect each
    identity, and summarize lifecycle state by its latest matching assignment.
    Lifecycle records only affect completion, never the safe text prefix.
    """
    if not response_identities:
        return {}

    response_events: dict[tuple[str, int, str], list[dict[str, Any]]] = {
        identity: [] for identity in response_identities
    }
    lifecycle = _ResponseLifecycleIndex()
    for sequence, event in enumerate(events):
        _collect_response_event(event, response_events)
        lifecycle.observe(sequence, event)

    replayed: dict[tuple[str, int, str], tuple[str, bool]] = {}
    for identity in response_identities:
        prefix, complete = reconstruct_response(response_events[identity], *identity)
        if lifecycle.is_blocked(identity):
            complete = False
        replayed[identity] = (prefix, complete)
    return replayed


class _BoundedRestoreEvents:
    """Retain only the event evidence needed to restore a bounded transcript.

    Usage/state replay consumes every durable row directly.  Transcript
    restoration needs a second, ordered view because response validation waits
    for the terminal result.  Keep the presentation tail, prompts, and a
    bounded response prefix per identity; never turn a whole event store into
    one in-memory list.
    """

    _TAIL_MULTIPLIER = 4
    _RESULT_EVENT_LIMIT = 32
    _LIFECYCLE_EVENT_LIMIT = 64
    _TIMELINE_EVENT_KINDS = (
        ASSISTANT_STREAM_KINDS
        | TOOL_STREAM_KINDS
        | CHILD_START_KINDS
        | CHILD_RESULT_KINDS
        | PARENT_WAIT_KINDS
        | PARENT_RESUME_KINDS
        | FAILURE_EVENT_KINDS
        | frozenset(
            {
                "child_admitted",
                "child_rejected",
                "context_epoch_advanced",
                "context_checkpoint",
                "merge_committed",
                "merge_published",
                "resolver_failed",
                "resolver_succeeded",
                "result",
                "exit",
                "session_ended",
            }
        )
    )

    def __init__(self, transcript: Transcript) -> None:
        entries = getattr(transcript, "_entries", None)
        capacity = getattr(entries, "maxlen", None)
        if type(capacity) is not int or capacity < 1:
            capacity = 160
        self._identity_limit = capacity
        self._tail: deque[tuple[int, dict[str, Any]]] = deque(
            maxlen=max(32, capacity * self._TAIL_MULTIPLIER)
        )
        self._prompts: deque[tuple[int, dict[str, Any]]] = deque(maxlen=capacity)
        self._tool_events: deque[tuple[int, dict[str, Any]]] = deque(maxlen=capacity)
        # Keep sparse semantic events independently from the raw tail.  A
        # long heartbeat-only gap must not evict a child/context/checkpoint
        # fact that the transcript renderer knows how to show.
        self._timeline_events: deque[tuple[int, dict[str, Any]]] = deque(maxlen=capacity)
        self._lifecycle_events: deque[tuple[int, dict[str, Any]]] = deque(
            maxlen=self._LIFECYCLE_EVENT_LIMIT
        )
        self._responses: OrderedDict[tuple[str, int, str], list[tuple[int, dict[str, Any]]]] = (
            OrderedDict()
        )
        self._response_overflow: set[tuple[str, int, str]] = set()
        self._chunk_counts: dict[tuple[str, int, str], int] = {}
        self._result_counts: dict[tuple[str, int, str], int] = {}
        self._lifecycle_counts: dict[tuple[str, int, str], int] = {}
        self._sequence = 0

    def _response_bucket(self, identity: tuple[str, int, str]) -> list[tuple[int, dict[str, Any]]]:
        bucket = self._responses.get(identity)
        if bucket is not None:
            self._responses.move_to_end(identity)
            return bucket
        if len(self._responses) >= self._identity_limit:
            evicted, _ = self._responses.popitem(last=False)
            self._response_overflow.discard(evicted)
            self._chunk_counts.pop(evicted, None)
            self._result_counts.pop(evicted, None)
            self._lifecycle_counts.pop(evicted, None)
        bucket = []
        self._responses[identity] = bucket
        return bucket

    def add(self, event: dict[str, Any]) -> None:
        sequence = self._sequence
        self._sequence += 1
        kind = event.get("kind")
        self._tail.append((sequence, event))

        if kind in {"task_assigned", "user_prompt", "user_message", "prompt"}:
            self._prompts.append((sequence, event))
        if kind == "tool_event":
            self._tool_events.append((sequence, event))
        if kind in self._TIMELINE_EVENT_KINDS:
            self._timeline_events.append((sequence, event))
        if kind in {
            "worker_failed",
            "task_failed",
            "worker_terminated",
            "join_invariant_failed",
            "merge_failed",
            "merge_committed",
            "resolver_succeeded",
            "exit",
            "session_ended",
        }:
            self._lifecycle_events.append((sequence, event))

        identity = _response_identity(event)
        if identity is None or kind not in {
            "response_chunk",
            "result",
            "worker_failed",
            "task_failed",
            "worker_terminated",
            "join_invariant_failed",
            "merge_failed",
            "merge_committed",
            "resolver_succeeded",
            "exit",
        }:
            return

        bucket = self._response_bucket(identity)
        if kind == "response_chunk":
            count = self._chunk_counts.get(identity, 0) + 1
            self._chunk_counts[identity] = count
            if count > MAX_RESPONSE_DURABLE_CHUNKS:
                self._response_overflow.add(identity)
                return
            bucket.append((sequence, event))
            return

        if kind == "result":
            count = self._result_counts.get(identity, 0) + 1
            self._result_counts[identity] = count
            if count <= self._RESULT_EVENT_LIMIT:
                bucket.append((sequence, event))
            else:
                self._response_overflow.add(identity)
            return

        count = self._lifecycle_counts.get(identity, 0) + 1
        self._lifecycle_counts[identity] = count
        if count <= self._LIFECYCLE_EVENT_LIMIT:
            bucket.append((sequence, event))
        else:
            self._response_overflow.add(identity)

    def events(self) -> list[dict[str, Any]]:
        selected: dict[int, dict[str, Any]] = {sequence: event for sequence, event in self._tail}
        for sequence, event in self._prompts:
            selected[sequence] = event
        for sequence, event in self._tool_events:
            selected[sequence] = event
        for sequence, event in self._timeline_events:
            selected[sequence] = event
        for sequence, event in self._lifecycle_events:
            selected[sequence] = event
        for identity, bucket in self._responses.items():
            for sequence, event in bucket:
                selected[sequence] = event
            if identity in self._response_overflow:
                task_id, generation, request_id = identity
                selected[self._sequence] = {
                    "kind": "response_chunk",
                    "task_id": task_id,
                    "generation": generation,
                    "request_id": request_id,
                    "payload": {"chunk_index": 0, "text": "", "final": False},
                }
                self._sequence += 1
        return [selected[sequence] for sequence in sorted(selected)]


def _bounded_restore_event_list(
    events: Iterable[dict[str, Any]] | _BoundedRestoreEvents,
    transcript: Transcript,
) -> list[dict[str, Any]]:
    if isinstance(events, _BoundedRestoreEvents):
        return events.events()
    bounded = _BoundedRestoreEvents(transcript)
    for event in events:
        bounded.add(event)
    return bounded.events()


def _restore_prompt_from_event(
    event: Mapping[str, Any],
    payload: Mapping[str, Any],
    transcript: Transcript,
    prompt_task_ids: set[str],
    unassigned_prompt_seen: bool,
) -> bool:
    kind = event.get("kind")
    if kind == "task_assigned":
        task_id = event.get("task_id")
        is_interactive = (
            task_id is None
            or task_id == "interactive-main"
            or (isinstance(task_id, str) and task_id.startswith("interactive-task-"))
        )
        if not is_interactive:
            return unassigned_prompt_seen
        prompt = _event_text(payload, "task", "prompt", "user_prompt")
        prompt_key = task_id if isinstance(task_id, str) else "__unassigned__"
        if prompt is not None and prompt_key not in prompt_task_ids:
            if not (prompt_key == "interactive-main" and unassigned_prompt_seen):
                transcript.user(prompt)
            prompt_task_ids.add(prompt_key)
        return unassigned_prompt_seen
    if kind in {"user_prompt", "user_message", "prompt"}:
        prompt = _event_text(payload, "text", "content", "prompt", "task")
        if prompt is not None:
            transcript.user(prompt)
            task_id = event.get("task_id")
            if isinstance(task_id, str):
                prompt_task_ids.add(task_id)
            else:
                return True
    return unassigned_prompt_seen


def _restore_plan_prompts(
    turn_dir: Path, transcript: Transcript, prompt_task_ids: set[str]
) -> None:
    plan_path = turn_dir / "plan.json"
    try:
        with plan_path.open(encoding="utf-8") as stream:
            plan = json.load(stream)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return
    tasks = plan.get("tasks") if isinstance(plan, Mapping) else None
    if not isinstance(tasks, list):
        return
    for task in tasks:
        if not isinstance(task, Mapping):
            continue
        prompt = task.get("task")
        if isinstance(prompt, str) and prompt.strip():
            transcript.user(prompt)
            prompt_task_ids.add(str(task.get("task_id", "")))


def _restore_turn_transcript(
    turn_dir: Path,
    events: Iterable[dict[str, Any]] | _BoundedRestoreEvents,
    transcript: Transcript,
) -> None:
    """Replay validated durable prompt/output events into the timeline tail."""
    bounded_events = _bounded_restore_event_list(events, transcript)
    response_identities = {
        identity
        for event in bounded_events
        if event.get("kind") == "response_chunk"
        and (identity := _response_identity(event)) is not None
    }
    reconstructed_responses = _reconstruct_response_batch(bounded_events, response_identities)

    prompt_task_ids: set[str] = set()
    unassigned_prompt_seen = False
    result_summary: str | None = None
    emitted_responses: set[tuple[str, int, str]] = set()
    for event in bounded_events:
        kind = event.get("kind")
        payload = _event_payload(event)
        if kind == "response_chunk":
            # Reconstruct the safe durable prefix from the trusted event stream
            # once per correlated identity. Raw chunks are never replayed.
            identity = _response_identity(event)
            if identity is not None and identity not in emitted_responses:
                prefix, complete = reconstructed_responses[identity]
                if complete:
                    transcript._append_validated_response(prefix, stream_key=repr(identity))
                elif prefix:
                    transcript.error(f"incomplete assistant response:\n{prefix}")
                emitted_responses.add(identity)
            continue
        unassigned_prompt_seen = _restore_prompt_from_event(
            event, payload, transcript, prompt_task_ids, unassigned_prompt_seen
        )
        identity = _response_identity(event)
        response_match = identity is not None and identity in response_identities
        replay_event: Mapping[str, Any] = event
        if kind == "result":
            result_summary = _event_text(payload, "summary", "output_text") or result_summary
            if response_match:
                replay_event = _without_result_text(event)
        transcript.observe_event(replay_event, suppress_assistant_stream=response_match)

    if not prompt_task_ids:
        _restore_plan_prompts(turn_dir, transcript, prompt_task_ids)

    transcript.finish_stream(
        None if response_identities else result_summary or _restore_result_summary(turn_dir)
    )


def _restore_history(
    session: InteractiveSession,
    *,
    transcript: Transcript | None = None,
    billing_labels: Mapping[str, str] | None = None,
) -> tuple[_Cumulative, SessionSnapshot]:
    """Rebuild usage, status state, and optionally the durable timeline tail."""
    cumulative = _Cumulative(billing_labels=dict(billing_labels or {}))
    latest = ObservabilityState(recent_limit=16).snapshot()
    for turn_dir in session.active_turn_dirs():
        event_db = turn_dir / ".cambium" / "events.db"
        if not event_db.is_file():
            continue
        state = ObservabilityState(recent_limit=16)
        replay_events = _BoundedRestoreEvents(transcript) if transcript is not None else None
        try:
            for page in iter_event_pages(event_db):
                for event in page:
                    state.apply(event)
                    if replay_events is not None:
                        replay_events.add(event)
        except (OSError, ValueError, StoreError, sqlite3.Error):
            continue
        if transcript is not None:
            _restore_turn_transcript(
                turn_dir,
                replay_events if replay_events is not None else (),
                transcript,
            )
        latest = state.snapshot(session_dir=turn_dir)
        cumulative.add(latest)
    return cumulative, latest


def _context_line(snapshot: SessionSnapshot) -> str:
    context = snapshot.context
    prompt = "?" if context.exact_prompt_tokens is None else str(context.exact_prompt_tokens)
    approximate = "≈" if context.approximate else ""
    root = next((agent for agent in snapshot.agents if agent.role == "main"), None)
    provider = root.provider if root is not None and root.provider is not None else "?"
    model = root.model if root is not None and root.model is not None else "?"
    return (
        "context: "
        f"task={context.task_id or '?'} provider={provider} model={model} "
        f"epoch={context.epoch} checkpoint={context.checkpoint_ref or 'none'} "
        f"prompt={prompt}tok trunk={approximate}{context.estimated_trunk_tokens}tok "
        f"segments={context.summary_segments} "
        f"raw={approximate}{context.estimated_raw_tail_tokens}tok "
        f"messages={context.active_context_messages}"
    )


def _timing_seconds(value: Any) -> str | None:
    """Format one known non-negative duration compactly."""
    if isinstance(value, bool):
        return None
    try:
        seconds = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(seconds) or seconds < 0:
        return None
    if seconds >= 60:
        minutes, remainder = divmod(seconds, 60)
        if minutes >= 60:
            hours, minutes = divmod(int(minutes), 60)
            return f"{hours}h{minutes:02d}m"
        return f"{int(minutes)}m{int(remainder):02d}s"
    return f"{seconds:.2f}".rstrip("0").rstrip(".") + "s"


def _timing_line(snapshot: Any) -> str | None:
    """Render known wall-time evidence without adding unknown placeholders."""
    timings = getattr(snapshot, "phase_timings", None)
    if timings is None:
        return None
    parts: list[str] = []
    if getattr(timings, "provider_time_samples", 0):
        if rendered := _timing_seconds(getattr(timings, "provider_time_s", None)):
            parts.append(f"model-work={rendered}")
    if getattr(timings, "summary_time_samples", 0):
        if rendered := _timing_seconds(getattr(timings, "summary_time_s", None)):
            parts.append(f"summary={rendered}")
    for name, label in (
        ("child_admission_to_ready_s", "startup-work"),
        ("child_runtime_s", "child-work"),
        ("child_integration_s", "integration-work"),
        ("join_resume_s", "join"),
    ):
        if rendered := _timing_seconds(getattr(timings, name, None)):
            parts.append(f"{label}={rendered}")
    signal = getattr(snapshot, "missed_parallelism", None)
    signal_value = getattr(signal, "value", signal)
    if isinstance(signal_value, str) and signal_value != "unknown":
        parts.append(f"missed-parallel={signal_value}")
    return "timing: " + " ".join(parts) if parts else None


def _response_markdown(render: Any, response: Any) -> str:
    summaries = [
        entry.summary
        for entry in getattr(response, "results", ())
        if getattr(entry, "summary", None)
    ]
    if summaries:
        return "\n\n".join(summaries)
    return sanitize_terminal_text(render.render_text_result(response), single_line=True)


def _write_result(out: TextIO, render: Any, response: Any) -> None:
    text = sanitize_terminal_text(render.render_text_result(response), single_line=True)
    _write_line(out, text)
    summaries = [
        entry.summary
        for entry in getattr(response, "results", ())
        if getattr(entry, "summary", None)
    ]
    if summaries:
        rendered = render_markdown_if_tty("\n\n".join(summaries), out)
        _write_line(out, rendered)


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

                response = await oneshot.run_oneshot(
                    prompt_config,
                    on_event=_live_sink,
                )
                if response.exit_code != 0:
                    failed = True
            except BrokenPipeError:
                return ExitCode.SUCCESS
            except (AuthError, OSError, SessionAlreadyRunningError, ValueError) as exc:
                failed = True
                _write_line(err, _safe(f"cambium tui: {exc}", single_line=True))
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
                    _safe(f"cambium tui: usage stats unavailable: {exc}", single_line=True),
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


def _cmd_focus(
    argument: str, snapshot: SessionSnapshot, timeline: LinearTimeline | None
) -> str:
    choices = [agent.task_id for agent in snapshot.agents]
    if not argument:
        return "focus: " + ", ".join(choices) + " (F6 cycles without submitting input)"
    if argument not in choices:
        return f"unknown task: {argument}"
    timeline.selected_task_id = argument
    return f"focused: {argument}; /inspect shows its recorded state"


def _cmd_inspect(
    argument: str, session: InteractiveSession, timeline: LinearTimeline | None
) -> str:
    from ..state_view import state_text
    from ..store import StoreError

    try:
        return state_text(session.root, argument or getattr(timeline, "selected_task_id", None))
    except (OSError, ValueError, StoreError) as exc:
        return f"state unavailable: {exc}"


def _cmd_quota(snapshot: SessionSnapshot) -> str:
    try:
        windows = read_quota_snapshots()
    except (OSError, QuotaLedgerError) as exc:
        return f"quota: unavailable ({exc})"
    rows = render_quota_rows(replace(snapshot, quota_windows=windows))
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
    cumulative: _Cumulative,
    snapshot: SessionSnapshot,
    *,
    active: bool,
) -> str:
    lines = [
        session.describe(),
        _branch_line(session),
        _context_line(snapshot),
        cumulative.line(snapshot=snapshot, active=active),
    ]
    timing = _timing_line(snapshot)
    if timing is not None:
        lines.append(timing)
    lines.extend(render_agent_lines(snapshot))
    return "\n".join(lines)


def _command_output(
    command: str,
    *,
    session: InteractiveSession,
    cumulative: _Cumulative,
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
        "/context": lambda: _context_line(snapshot),
        "/session": session.describe,
        "/quota": lambda: _cmd_quota(snapshot),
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
        cumulative: _Cumulative,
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
        self.max_workers = max_workers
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
        self.active_turn: Any | None = None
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
        self, snapshot: Any, transcript_value: Transcript, **kwargs: Any
    ) -> None:
        if isinstance(snapshot, SessionSnapshot):
            snapshot = replace(
                snapshot,
                selected_task_id=getattr(self.timeline, "selected_task_id", None),
            )
        with self.timeline_stream.frame():
            self.timeline.draw(snapshot, transcript_value, **kwargs)

    def _draw_timeline_activity(self, activity_line: str) -> None:
        with self.timeline_stream.frame():
            self.timeline.draw_activity(activity_line)

    def _flush_timeline(self) -> None:
        if getattr(self.timeline, "_pending_draw", None) is None:
            self.timeline.flush()
            return
        with self.timeline_stream.frame():
            self.timeline.flush()

    def _draw_final(self, snapshot: SessionSnapshot, *, activity_line: str = "") -> None:
        if not self.live_render_enabled:
            return
        self._draw_timeline(
            snapshot,
            self.transcript,
            session_description=self.session.describe(),
            branch_line=_branch_line(self.session),
            cumulative_line=self.cumulative.line(snapshot=snapshot),
            activity_line=activity_line,
            force=True,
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
                self.transcript,
                session_description=self.session.describe(),
                branch_line=_branch_line(self.session),
                cumulative_line=self.cumulative.line(snapshot=snapshot, active=running),
                input_label=getattr(self.timeline, "_input_prompt_label", "›"),
                activity_line=activity_line,
                turn_active=running,
                force=True,
            )

        self.live_render_enabled = _safe_live_draw(
            redraw,
            error=self.err,
            disable=self._disable_live_render,
        )

    def _focus_next(self) -> None:
        snapshot = self.state.snapshot() if self.turn_active else self.last_snapshot
        choices = [agent.task_id for agent in snapshot.agents]
        if not choices:
            return
        selected = getattr(self.timeline, "selected_task_id", None)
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
            try:
                value = _read_timeline_prompt(
                    self.source, self.timeline, native=self.native_input
                )
            except BaseException as exc:
                try:
                    self.loop.call_soon_threadsafe(deliver, None, exc)
                except RuntimeError:
                    pass
            else:
                try:
                    self.loop.call_soon_threadsafe(deliver, value)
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

    def _handle_idle_command(self, command: str) -> bool:
        if command == "v":
            self.transcript.toggle_tool_details()
            return True
        if command == "!cancel":
            self.transcript.system(
                "No turn is active; press !cancel or Ctrl-C while a turn is running."
            )
            return True
        if command == "/clear":
            self.transcript.clear()
            self.transcript.system("Timeline cleared; durable session history is unchanged.")
            return True
        if command == "/new":
            self.session.reset()
            self.state = ObservabilityState(recent_limit=16)
            self.last_snapshot = self.state.snapshot()
            self.cumulative = _Cumulative(billing_labels=dict(self.billing_labels))
            self.sequence = 0
            self.transcript.clear()
            self.transcript.system(
                "Started a fresh semantic branch; old artifacts remain durable."
            )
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
                self.transcript.error(f"Unknown command: {command}. Type /help.")
            else:
                self.transcript.system(output)
            return True
        return False

    def _begin_turn_state(
        self, prompt: str
    ) -> tuple[Any, tuple[Any, ...], dict[str, Any]]:
        self.transcript.user(prompt)
        turns = (self.session.prepare_turn(prompt),)
        turn = turns[0]
        self.state = ObservabilityState(recent_limit=16)
        self.state.seed_context(self.last_snapshot.context)
        self.sequence = 0
        task_ids = [
            getattr(getattr(item, "config", None), "task_id", None)
            or ("interactive-main" if index == 0 else f"interactive-task-{index}")
            for index, item in enumerate(turns)
        ]
        turns_by_task = dict(zip(task_ids, turns, strict=True))
        for task_id, item in zip(task_ids, turns, strict=True):
            self.sequence += 1
            self.state.apply(
                {
                    "seq": self.sequence,
                    "kind": "interactive_turn_started",
                    "task_id": task_id,
                    "payload": {
                        "turn": item.number,
                        "task": getattr(getattr(item, "config", None), "prompt", prompt),
                    },
                }
            )
        return turn, turns, turns_by_task

    async def _activity_ticks(self, activity: ActivityState) -> None:
        try:
            while activity.active:
                await asyncio.sleep(0.1)
                if activity.active and self.live_render_enabled:
                    self.live_render_enabled = _safe_live_draw(
                        lambda: self._draw_timeline_activity(activity.tick()),
                        error=self.err,
                        disable=self._disable_live_render,
                    )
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
        turn: Any,
        turns_by_task: dict[str, Any],
        turns: tuple[Any, ...],
    ) -> None:
        self.session.observe_event(turns_by_task.get(record.get("task_id"), turns[0]), record)
        self.transcript.observe_event(record)
        if record.get("kind") == "response_chunk":
            self.response_seen = True
        activity.observe_event(record)
        self.sequence += 1
        normalized = dict(record)
        normalized["seq"] = self.sequence
        self.state.apply(normalized)
        live_snapshot = self.state.snapshot(session_dir=turn.session_dir)
        if self.live_render_enabled:
            self.live_render_enabled = _safe_live_draw(
                lambda: self._draw_timeline(
                    live_snapshot,
                    self.transcript,
                    session_description=self.session.describe(),
                    branch_line=_branch_line(self.session),
                    cumulative_line=self.cumulative.line(snapshot=live_snapshot, active=True),
                    activity_line=activity.render(),
                    turn_active=True,
                ),
                error=self.err,
                disable=self._disable_live_render,
            )

    def _handle_active_input(
        self,
        queued_prompt: str | None,
        *,
        turn: Any,
        request_cancel: Callable[[], None],
    ) -> None:
        if queued_prompt is None:
            self.input_eof = True
            return
        if queued_prompt.strip() in {"!cancel", "/cancel"}:
            request_cancel()
            return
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
        notice = inspection or _queued_prompt_notice(queued_prompt)
        if notice is None:
            return
        if inspection is None:
            self.pending_prompts.append(queued_prompt)
            if _is_quit_prompt(queued_prompt):
                self.input_closing = True
        self.transcript.system(notice)
        if not self.live_render_enabled:
            return
        queued_snapshot = self.state.snapshot(session_dir=turn.session_dir)
        queued_cumulative_line = self.cumulative.line(snapshot=queued_snapshot, active=True)
        self.live_render_enabled = _safe_live_draw(
            lambda: self._draw_timeline(
                queued_snapshot,
                self.transcript,
                session_description=self.session.describe(),
                branch_line=_branch_line(self.session),
                cumulative_line=queued_cumulative_line,
                turn_active=True,
                force=True,
            ),
            error=self.err,
            disable=self._disable_live_render,
        )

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
                self._handle_active_input(
                    queued_prompt, turn=turn, request_cancel=request_cancel
                )
                self._start_input_read()
            if turn_task in done:
                return await turn_task

    def _record_turn_cancelled(self, turn: Any, activity: ActivityState) -> None:
        self.session.complete_turn(turn, succeeded=False)
        activity.cancel()
        snapshot = self.state.snapshot(session_dir=turn.session_dir)
        self.last_snapshot = snapshot
        self.cumulative.add(snapshot)
        self.transcript.finish_stream()
        self.transcript.system(
            "turn cancelled; the previous successful checkpoint remains the branch head."
        )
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
        _write_line(self.err, _safe(f"cambium tui: {exc}", single_line=True))
        snapshot = self.state.snapshot(session_dir=turn.session_dir)
        self.last_snapshot = snapshot
        self.cumulative.add(snapshot)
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

    async def _execute_turn(self, prompt: str) -> int | None:
        from cambium import render
        from cambium.auth import AuthError
        from cambium.cli_support import ExitCode
        from cambium.supervisor import SessionAlreadyRunningError

        turn, turns, turns_by_task = self._begin_turn_state(prompt)
        dispatch = turn
        completed = False
        cancel_requested = False
        self.response_seen = False
        activity = ActivityState()
        activity.start()
        self.active_turn = turn
        self.active_activity = activity
        initial_snapshot = self.state.snapshot(session_dir=turn.session_dir)
        self._draw_timeline(
            initial_snapshot,
            self.transcript,
            session_description=self.session.describe(),
            branch_line=_branch_line(self.session),
            cumulative_line=self.cumulative.line(snapshot=initial_snapshot),
            activity_line=activity.render(),
            turn_active=True,
        )
        activity_task = self.loop.create_task(self._activity_ticks(activity))

        self._start_input_read()
        self.turn_active = True
        run_kwargs: dict[str, Any] = {
            "on_event": lambda record: self._on_live_event(
                record,
                activity=activity,
                turn=turn,
                turns_by_task=turns_by_task,
                turns=turns,
            )
        }
        if self.max_workers:
            run_kwargs["max_concurrent_tasks"] = self.max_workers
        turn_task = self.loop.create_task(self.session.run_turn(dispatch, **run_kwargs))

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

            self.session.observe_result(dispatch, response)
            succeeded = response.exit_code == 0
            self.session.complete_turn(dispatch, succeeded=succeeded)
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

        snapshot = self.state.snapshot(session_dir=turn.session_dir)
        self.last_snapshot = snapshot
        self.cumulative.add(snapshot)
        self.transcript.finish_stream(
            None if self.response_seen else _response_markdown(render, response)
        )
        self._draw_final(snapshot, activity_line=activity.status_line())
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
            if self.native_input and os.name == "posix":
                from .terminal_input import TerminalInput

                self.editor = TerminalInput(
                    self.source.fileno(),
                    self.timeline,
                    self.history_path,
                    interrupt=lambda: "/cancel" if self.turn_active else None,
                    focus=self._focus_next,
                )
            with self.timeline:
                while True:
                    self._draw_timeline(
                        self.last_snapshot,
                        self.transcript,
                        session_description=self.session.describe(),
                        branch_line=_branch_line(self.session),
                        cumulative_line=self.cumulative.line(snapshot=self.last_snapshot),
                    )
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
    from cambium.cli_support import ExitCode

    session = InteractiveSession(config)
    try:
        session.acquire()
    except InteractiveSessionBusyError as exc:
        _write_line(err, _safe(f"cambium tui: {exc}", single_line=True))
        return ExitCode.TEMPORARY_FAILURE

    try:
        transcript = Transcript()
        billing_labels = _provider_billing_labels(config, session.repo)
        cumulative, last_snapshot = _restore_history(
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
    if _is_tty(source) and _is_tty(out) and cursor_safe and not quiet:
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
