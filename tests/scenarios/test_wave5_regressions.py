"""Reproducing regression tests for Wave 5 (UI, Interactive, Store, Replay)."""

from __future__ import annotations

import asyncio
import io
import json
import os
import pty
import signal
import sqlite3
import stat
import termios
import threading
import time
from dataclasses import asdict
from pathlib import Path
from typing import Any

import pytest

from cambium import event_replay, oneshot
from cambium.checkpoints import write_epoch_checkpoint
from cambium.cli_support import ExitCode
from cambium.diffundo import ProviderConfig, ProviderTier
from cambium.event_replay import (
    EventCursor,
    read_events,
    read_events_with_cursor,
    read_status_events,
)
from cambium.interactive import InteractiveSession
from cambium.interactive_state import (
    BRANCH_GENERATION_FIELD,
    BRANCH_START_TURN_FIELD,
    INTERACTIVE_TASK_ID,
    InteractiveSessionBusyError,
    InteractiveSessionError,
    InteractiveSessionLock,
    atomic_json,
    default_session_branch,
    interactive_history_dirs,
)
from cambium.observability import ObservabilityState
from cambium.store import (
    EventStore,
    StoreError,
    StoreInitError,
    _BoundedEventQueue,
    _decode_sqlite_rows,
    read_events_file,
)
from cambium.ui import monitor, tui
from cambium.ui.activity import ActivityState
from cambium.ui.formatting import take_display_width, take_first_grapheme
from cambium.ui.terminal import TerminalCapabilities, TerminalInput
from cambium.ui.transcript import Transcript, is_private_runtime_text
from cambium.ui.tui_screen import LinearTimeline, transcript_blocks
from cambium.worker_config import AgentConfig


class _TtyBuffer(io.StringIO):
    def isatty(self) -> bool:
        return True


def _write_events(path: Path, events: list[dict[str, Any]]) -> None:
    store = EventStore(path)
    try:
        for event in events:
            assert store.append(event) is not None
    finally:
        store.close()


def _make_provider(name: str, model: str, *, enabled: bool = True) -> ProviderConfig:
    return ProviderConfig(
        name=name,
        tier=ProviderTier.BALANCED,
        base_url="http://127.0.0.1:1/v1",
        api_key_env=f"CAMBIUM_TEST_{name.upper()}_KEY",
        model=model,
        enabled=enabled,
    )


# --- Group 1: transcript.py & tui_screen.py ---


def test_transcript_streaming_preserves_repeated_chars_and_tokens() -> None:
    transcript = Transcript()
    for chunk in ("h", "e", "l", "l", "o", "\n", "\n", "1", "0", "0", "ha", "ha"):
        transcript.observe_event(
            {
                "kind": "assistant_delta",
                "request_id": "req-1",
                "payload": {"delta": chunk},
            }
        )
    assert transcript.streaming_text == "hello\n\n100haha"
    transcript.finish_stream()
    assert transcript.entries[-1].text == "hello\n\n100haha"


def test_is_private_runtime_text_allows_prose_and_blocks_json_envelopes() -> None:
    prose_samples = (
        'Check `"calls": 0` in the JSON report.',
        'The schema uses `"arguments": {}` for parameters.',
        'Mentioning `"type": "function"` inside Markdown prose is fine.',
    )
    transcript = Transcript()
    for sample in prose_samples:
        assert not is_private_runtime_text(sample)
        transcript.assistant(sample)
    assert [entry.text for entry in transcript.entries] == list(prose_samples)

    private_samples = (
        '{"calls": [{"name": "run_shell"}]}',
        '{"type": "function_call", "arguments": "{}"}',
        '[{"type": "reasoning", "text": "secret"}]',
    )
    for sample in private_samples:
        assert is_private_runtime_text(sample)


def test_transcript_tool_failure_preserves_duration_and_details() -> None:
    transcript = Transcript()
    transcript.observe_event(
        {
            "kind": "tool_event",
            "task_id": "interactive-main",
            "payload": {
                "tool": "run_shell",
                "ok": False,
                "duration_ms": 345,
                "cmd": "pytest -q",
                "stderr": "AssertionError: boom",
            },
        }
    )
    assert len(transcript.entries) == 1
    entry = transcript.entries[0]
    assert entry.role == "tool"
    assert entry.tool_name == "run_shell"
    assert entry.tool_ok is False
    assert entry.duration_ms == 345
    assert "345ms" in entry.text
    assert "pytest -q" in entry.text
    assert "AssertionError: boom" in entry.text


def test_failure_block_update_never_reemits_scrollback() -> None:
    stream = io.StringIO()
    timeline = LinearTimeline(stream, enabled=True)
    transcript = Transcript()
    snapshot = ObservabilityState().snapshot()

    transcript.user("unique-user-prompt-xyz")
    transcript.assistant("unique-assistant-reply-xyz")
    timeline.draw(
        snapshot,
        transcript,
        session_description="session=s",
        branch_line="branch=1",
        cumulative_line="totals",
    )

    transcript.observe_event(
        {
            "kind": "worker_failed",
            "task_id": "interactive-main",
            "payload": {"reason": "initial crash", "turn": 1},
        }
    )
    timeline.draw(
        snapshot,
        transcript,
        session_description="session=s",
        branch_line="branch=1",
        cumulative_line="totals",
    )
    before_update = stream.getvalue()

    # Mutate the existing failure block in place with new failure context.
    transcript.observe_event(
        {
            "kind": "timeout",
            "task_id": "interactive-main",
            "payload": {"phase": "provider", "turn": 1},
        }
    )
    timeline.draw(
        snapshot,
        transcript,
        session_description="session=s",
        branch_line="branch=1",
        cumulative_line="totals",
    )
    delta = stream.getvalue()[len(before_update) :]
    assert "unique-user-prompt-xyz" not in delta
    assert "unique-assistant-reply-xyz" not in delta
    assert "timeout: provider" in delta


def test_linear_timeline_sigterm_handler_does_not_perform_terminal_io(monkeypatch) -> None:
    monkeypatch.setenv("TERM", "xterm-256color")
    writes_during_handler: list[str] = []

    class _TrackingTty(_TtyBuffer):
        in_handler = False

        def write(self, value: str) -> int:
            if self.in_handler:
                writes_during_handler.append(value)
            return super().write(value)

    stream = _TrackingTty()
    timeline = LinearTimeline(stream, enabled=True)
    snapshot = ObservabilityState().snapshot()
    transcript = Transcript()
    transcript.system("hello")

    with pytest.raises(SystemExit) as exc_info:
        with timeline:
            timeline.draw(
                snapshot,
                transcript,
                session_description="session=s",
                branch_line="branch=1",
                cumulative_line="totals",
            )
            stream.in_handler = True
            try:
                timeline._handle_sigterm(signal.SIGTERM, None)
            finally:
                stream.in_handler = False

    assert exc_info.value.code == 128 + signal.SIGTERM
    assert writes_during_handler == []


# --- Group 2: activity.py ---


def test_activity_state_scoped_to_root_task_and_ignores_non_terminal_events() -> None:
    activity = ActivityState(root_task_id="interactive-main")
    activity.start(now=10.0)

    non_terminal_events = (
        {
            "kind": "tool_event",
            "task_id": "interactive-main",
            "payload": {"tool": "run_shell", "status": "failed", "ok": False},
        },
        {
            "kind": "result",
            "task_id": "child-1",
            "payload": {"status": "succeeded"},
        },
        {
            "kind": "result",
            "task_id": "child-2",
            "payload": {"status": "failed"},
        },
        {
            "kind": "child_failed",
            "task_id": "interactive-main",
            "payload": {"child_task_id": "child-2", "reason": "boom"},
        },
        {
            "kind": "compaction_failed",
            "task_id": "interactive-main",
            "payload": {"reason": "retry"},
        },
        {
            "kind": "merge_failed",
            "task_id": "interactive-main",
            "payload": {"internal": True, "recoverable": True, "reason": "conflict"},
        },
    )
    for idx, event in enumerate(non_terminal_events, start=1):
        activity.observe_event(event, now=10.0 + idx)
        assert activity.active is True, f"event killed spinner: {event}"
        assert activity.state not in {"DONE", "ERROR"}, f"event finalized state: {event}"

    activity.observe_event(
        {"kind": "result", "task_id": "interactive-main", "payload": {"status": "succeeded"}},
        now=20.0,
    )
    assert activity.active is False
    assert activity.state == "DONE"


def test_activity_state_finish_tool_and_streaming_phase_transitions() -> None:
    activity = ActivityState(root_task_id="interactive-main")
    activity.start(now=10.0)

    # Tool announced via heartbeat only (not in _tools), ended with unnormalized name.
    activity.observe_event(
        {
            "kind": "heartbeat",
            "task_id": "interactive-main",
            "payload": {"phase": "waiting", "tool": "run_shell"},
        },
        now=11.0,
    )
    assert "TOOL · run_shell" in activity.render(now=12.0)

    activity.observe_event(
        {
            "kind": "tool_event",
            "task_id": "interactive-main",
            "payload": {"tool": "  run_shell  ", "ok": True, "duration_ms": 50},
        },
        now=12.5,
    )
    assert "TOOL · run_shell" not in activity.render(now=13.0)

    # Heartbeat sets thinking phase; streaming delta must transition out of THINKING.
    activity.observe_event(
        {
            "kind": "heartbeat",
            "task_id": "interactive-main",
            "payload": {"phase": "thinking", "provider": "loopback", "model": "m"},
        },
        now=14.0,
    )
    assert "THINKING" in activity.render(now=14.5)

    activity.observe_event(
        {
            "kind": "assistant_delta",
            "task_id": "interactive-main",
            "request_id": "req-1",
            "payload": {"delta": "Hello"},
        },
        now=15.0,
    )
    rendered = activity.render(now=15.5)
    assert "STREAMING" in rendered
    assert "THINKING" not in rendered
    assert "PROVIDER" not in rendered

    # Heartbeat sets waiting phase; first_token must also transition to STREAMING.
    activity.observe_event(
        {
            "kind": "heartbeat",
            "task_id": "interactive-main",
            "payload": {"phase": "waiting", "provider": "loopback", "model": "m"},
        },
        now=16.0,
    )
    assert "PROVIDER" in activity.render(now=16.5)
    activity.observe_event(
        {"kind": "first_token", "task_id": "interactive-main", "payload": {}},
        now=17.0,
    )
    assert "STREAMING" in activity.render(now=17.5)


# --- Group 3: tui.py, terminal.py, formatting.py, monitor.py ---


def test_tui_quiet_routes_through_interactive(monkeypatch, tmp_path: Path) -> None:
    called: list[tuple[str, bool, int | None]] = []

    async def fake_interactive(
        config: Any,
        *,
        source: Any,
        out: Any,
        err: Any,
        quiet: bool,
        max_workers: int | None = None,
    ) -> int:
        called.append(("interactive", quiet, max_workers))
        return 0

    async def fake_legacy(
        config: Any,
        *,
        source: Any,
        out: Any,
        err: Any,
        quiet: bool,
        max_workers: int | None = None,
    ) -> int:
        called.append(("legacy", quiet, max_workers))
        return 0

    monkeypatch.setattr(tui, "_run_interactive", fake_interactive)
    monkeypatch.setattr(tui, "_run_legacy", fake_legacy)
    monkeypatch.setattr(
        tui,
        "terminal_capabilities",
        lambda _out: TerminalCapabilities(color_depth=16, cursor_controls=True),
    )

    rc = asyncio.run(
        tui.run_tui(
            oneshot.OneShotConfig(repo=tmp_path),
            input_stream=_TtyBuffer(),
            output_stream=_TtyBuffer(),
            error_stream=io.StringIO(),
            quiet=True,
            max_workers=3,
        )
    )
    assert rc == 0
    assert called == [("interactive", True, 3)]


def test_tui_startup_error_and_prepare_turn_error_are_caught(monkeypatch, tmp_path: Path) -> None:
    err = io.StringIO()

    def failing_init(self: Any, config: Any) -> None:
        raise InteractiveSessionError("corrupt interactive manifest")

    monkeypatch.setattr(InteractiveSession, "__init__", failing_init)
    rc = asyncio.run(
        tui._run_interactive(
            oneshot.OneShotConfig(repo=tmp_path),
            source=io.StringIO("/quit\n"),
            out=io.StringIO(),
            err=err,
            quiet=True,
        )
    )
    assert rc == ExitCode.FAILURE
    assert "corrupt interactive manifest" in err.getvalue()


def test_tui_execute_turn_catches_prepare_turn_error_and_cancel_skips_input_read(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        session = InteractiveSession(oneshot.OneShotConfig(repo=tmp_path, session_root=tmp_path))
        transcript = Transcript()
        err = io.StringIO()
        runner = tui._InteractiveTuiRunner(
            oneshot.OneShotConfig(repo=tmp_path, session_root=tmp_path),
            session=session,
            transcript=transcript,
            billing_labels={},
            cumulative=tui.Cumulative(),
            last_snapshot=ObservabilityState().snapshot(),
            source=io.StringIO(),
            out=io.StringIO(),
            err=err,
            quiet=True,
            max_workers=None,
        )

        # 1. prepare_turn error inside _execute_turn must be caught cleanly.
        def boom(_prompt: str) -> Any:
            raise InteractiveSessionError("turn dir conflict")

        session.prepare_turn = boom  # type: ignore[method-assign]
        early = await runner._execute_turn("hello")
        assert early is None
        assert runner.failed is True
        assert "turn dir conflict" in err.getvalue()

        # 2. _await_turn_task must not start a new input read when cancelling.
        starts = 0

        def count_start() -> None:
            nonlocal starts
            starts += 1

        runner._start_input_read = count_start  # type: ignore[method-assign]
        turn_gate = asyncio.Event()

        async def slow_turn() -> str:
            await turn_gate.wait()
            return "done"

        turn_task = asyncio.create_task(slow_turn())
        input_fut: asyncio.Future[str | None] = asyncio.get_running_loop().create_future()
        input_fut.set_result("/cancel")
        runner.input_task = asyncio.ensure_future(input_fut)

        cancelled = False

        def req_cancel() -> None:
            nonlocal cancelled
            cancelled = True
            turn_task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await runner._await_turn_task(
                turn_task,
                turn=type("T", (), {"session_dir": tmp_path})(),
                request_cancel=req_cancel,
            )
        assert cancelled is True
        assert starts == 0

    asyncio.run(exercise())


def test_tui_toggle_tool_details_renders_expanded_entries() -> None:
    transcript = Transcript()
    transcript.observe_event(
        {
            "kind": "tool_event",
            "task_id": "interactive-main",
            "payload": {"tool": "read_batch", "ok": True, "duration_ms": 12, "path": "src/a.py"},
        }
    )
    transcript.observe_event(
        {
            "kind": "tool_event",
            "task_id": "interactive-main",
            "payload": {"tool": "read_batch", "ok": True, "duration_ms": 15, "path": "src/b.py"},
        }
    )
    compact = transcript_blocks(transcript.entries, 80, expand_tool_details=False)
    assert len(compact) == 1
    assert "×2" in compact[0][0][1]

    expanded = transcript_blocks(transcript.entries, 80, expand_tool_details=True)
    assert len(expanded) == 2
    flat = "\n".join(text for block in expanded for _role, text in block)
    assert "src/a.py" in flat
    assert "src/b.py" in flat


def test_terminal_input_escape_timer_continuation_and_history(tmp_path: Path, monkeypatch) -> None:
    async def exercise() -> None:
        master_fd, slave_fd = pty.openpty()
        stream = _TtyBuffer()
        timeline = LinearTimeline(stream, enabled=True)
        history_path = tmp_path / ".cambium" / "tui_history"
        editor = TerminalInput(
            slave_fd,
            timeline,
            history_path,
            interrupt=lambda: None,
            focus=lambda: None,
        )
        try:
            read_task = asyncio.create_task(editor.read())
            await asyncio.sleep(0.01)

            # Lone Esc must expire after ~30ms and NOT swallow subsequent 'a'.
            os.write(master_fd, b"\x1b")
            await asyncio.sleep(0.06)
            os.write(master_fd, b"a")
            await asyncio.sleep(0.02)
            assert editor.text == "a"

            # Trailing backslash enters continuation mode and switches prompt to '…'.
            os.write(master_fd, b"\\\r")
            await asyncio.sleep(0.02)
            assert timeline.input_prompt_label == "…"
            os.write(master_fd, b"b\r")
            result = await asyncio.wait_for(read_task, timeout=1.0)
            assert result == "a\nb"
        finally:
            # Close with empty single-line history (multiline isn't saved to line history).
            editor.close()
            os.close(master_fd)
            os.close(slave_fd)

        assert not history_path.exists()

        # Now verify non-empty history writes atomically with 0o600 and tolerates termios.error.
        master_fd2, slave_fd2 = pty.openpty()
        editor2 = TerminalInput(
            slave_fd2,
            timeline,
            history_path,
            interrupt=lambda: None,
            focus=lambda: None,
        )
        editor2.history.append("first command")
        original_tcsetattr = termios.tcsetattr

        def fail_tcsetattr(*_args: Any, **_kwargs: Any) -> None:
            raise termios.error(5, "Input/output error")

        monkeypatch.setattr(termios, "tcsetattr", fail_tcsetattr)
        try:
            editor2.close()
        finally:
            monkeypatch.setattr(termios, "tcsetattr", original_tcsetattr)
            os.close(master_fd2)
            os.close(slave_fd2)

        assert history_path.is_file()
        assert history_path.read_text(encoding="utf-8") == "first command\n"
        assert stat.S_IMODE(history_path.stat().st_mode) == 0o600

    asyncio.run(exercise())


def test_formatting_offsets_survive_multiline_ansi_text() -> None:
    text = "\x1b[32ma\x1b[0m\n\n\x1b[31mbcd\x1b[0m"
    head, tail = take_first_grapheme(text)
    assert head + tail == text
    assert head == "\x1b[32ma\x1b[0m\n\n"
    assert tail == "\x1b[31mbcd\x1b[0m"

    head2, tail2 = take_display_width(text, 2)
    assert head2 == "\x1b[32ma\x1b[0m\n\n\x1b[31mb"
    assert tail2 == "cd\x1b[0m"
    assert head2 + tail2 == text

    head3, tail3 = take_display_width(text, 3)
    assert head3 == "\x1b[32ma\x1b[0m\n\n\x1b[31mbc"
    assert tail3 == "d\x1b[0m"
    assert head3 + tail3 == text


def test_monitor_resolve_session_and_small_height_dashboard(tmp_path: Path, monkeypatch) -> None:
    repo_a = tmp_path / "repo-a"
    repo_b = tmp_path / "repo-b"
    sess_a = repo_a / ".cambium" / "sessions" / "sess-a"
    sess_b = repo_b / ".cambium" / "sessions" / "sess-b"
    _write_events(sess_a / ".cambium" / "events.db", [{"kind": "log", "payload": {"n": 1}}])
    _write_events(sess_b / ".cambium" / "events.db", [{"kind": "log", "payload": {"n": 2}}])

    # Explicit --repo must win over CAMBIUM_SESSION_ID when session is None.
    monkeypatch.setenv("CAMBIUM_SESSION_ID", str(sess_a))
    assert monitor.resolve_session(None, repo=repo_b) == sess_b.resolve()

    # Relative session ID resolves under repo/.cambium/sessions/<id>.
    assert monitor.resolve_session("sess-b", repo=repo_b) == sess_b.resolve()

    # Small height with many providers/agents/events must never truncate footer or bottom border.
    state = ObservabilityState(recent_limit=16)
    for i in range(8):
        state.apply(
            {
                "seq": i + 1,
                "kind": "task_assigned",
                "task_id": f"agent-{i}",
                "payload": {"parent_task_id": None if i == 0 else "agent-0"},
            }
        )
    for i in range(8):
        state.apply({"seq": 9 + i, "kind": "log", "task_id": f"agent-{i}", "payload": {"i": i}})
    snapshot = state.snapshot(session_dir=sess_b)
    from cambium.doctor import CacheProviderStats

    many_cache = {f"provider-{i}": CacheProviderStats(calls=2, cache_hits=1) for i in range(8)}
    lines = monitor.render_dashboard(
        snapshot, session_dir=sess_b, width=80, height=18, cache_stats=many_cache
    )
    assert len(lines) == 18
    assert "Ctrl-C: close monitor" in lines[-2]
    assert lines[-1].startswith("└") and lines[-1].endswith("┘")


# --- Group 4: interactive.py & interactive_state.py ---


def test_interactive_session_init_is_read_only(tmp_path: Path, monkeypatch) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    root = tmp_path / "session-root"
    manifest = root / ".cambium" / "interactive.json"
    original_doc = {
        "schema": 1,
        "repo": str(repo.resolve()),
        "turn": 0,
        "branch_generation": 1,
        "branch_start_turn": 0,
        "provider_preference": "alpha",
        "model_preference": "alpha-old",
        "model_preferences": {},
    }
    atomic_json(manifest, original_doc)
    original_bytes = manifest.read_bytes()

    alpha = _make_provider("alpha", "alpha-new")
    beta = _make_provider("beta", "beta-new")
    monkeypatch.setattr(
        InteractiveSession, "_load_configured_providers", lambda self: [alpha, beta]
    )
    monkeypatch.setattr(
        InteractiveSession, "eligible_provider_models", lambda self: (("beta", "beta-new"),)
    )

    session = InteractiveSession(oneshot.OneShotConfig(repo=repo, session_root=root))
    assert manifest.read_bytes() == original_bytes
    assert session.provider == "beta"


def test_interactive_lock_no_double_close_and_metadata_failure_releases(
    tmp_path: Path, monkeypatch
) -> None:
    lock_path = tmp_path / ".cambium" / "session.lock"
    first = InteractiveSessionLock(lock_path)
    second = InteractiveSessionLock(lock_path)

    closed_fds: list[int] = []
    real_close = os.close

    def tracking_close(fd: int) -> None:
        closed_fds.append(fd)
        real_close(fd)

    with first:
        monkeypatch.setattr(os, "close", tracking_close)
        try:
            with pytest.raises(InteractiveSessionBusyError):
                second.acquire()
        finally:
            monkeypatch.setattr(os, "close", real_close)
    assert len(closed_fds) == 1

    # If _write_metadata raises, fd and flock must be released so a second owner can acquire.
    third = InteractiveSessionLock(lock_path)

    def fail_meta(self: Any, _doc: Any) -> None:
        raise OSError("disk full")

    monkeypatch.setattr(InteractiveSessionLock, "_write_metadata", fail_meta)
    with pytest.raises(OSError, match="disk full"):
        third.acquire()
    monkeypatch.undo()

    fourth = InteractiveSessionLock(lock_path)
    with fourth:
        assert fourth.path == lock_path


def test_prepare_turn_skips_orphan_failed_turn_directory(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    root = tmp_path / "session-root"
    session = InteractiveSession(oneshot.OneShotConfig(repo=repo, session_root=root))
    with session:
        turn1 = session.prepare_turn("turn 1")
        session.complete_turn(turn1, succeeded=True)
        # Simulate an orphan crashed turn-0002 directory left behind on disk.
        (root / "turn-0002").mkdir()
        turn3 = session.prepare_turn("turn after crash")
        assert turn3.number == 3
        assert turn3.session_dir == root / "turn-0003"


def test_set_model_preference_rejects_ineligible_and_uncredentialed_providers(
    tmp_path: Path, monkeypatch
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    root = tmp_path / "session-root"
    alpha = _make_provider("alpha", "alpha-1", enabled=True)
    beta_disabled = _make_provider("beta", "beta-1", enabled=False)
    gamma_uncred = _make_provider("gamma", "gamma-1", enabled=True)

    monkeypatch.setattr(
        InteractiveSession,
        "_load_configured_providers",
        lambda self: [alpha, beta_disabled, gamma_uncred],
    )
    monkeypatch.setattr(
        InteractiveSession,
        "eligible_provider_models",
        lambda self: (("alpha", "alpha-1"),),
    )

    session = InteractiveSession(
        oneshot.OneShotConfig(repo=repo, session_root=root, provider="alpha", model="alpha-1")
    )
    # Ineligible configured provider must NOT become a model name on alpha.
    msg_beta = session.set_model_preference("beta")
    assert "not eligible" in msg_beta
    assert session.provider == "alpha"
    assert session.model == "alpha-1"

    msg_gamma = session.set_model_preference("gamma")
    assert "not eligible" in msg_gamma
    assert session.provider == "alpha"
    assert session.model == "alpha-1"

    # Uncredentialed current provider must NOT bypass eligibility via configured list.
    session._provider_preference = "gamma"
    session._model_preference = "gamma-1"
    msg_uncred = session.set_model_preference("gamma-1")
    assert "not eligible" in msg_uncred


def test_failed_turn_reverts_last_epoch_and_keeps_branch_head_current_and_history_dirs(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    root = tmp_path / "session-root"
    session = InteractiveSession(oneshot.OneShotConfig(repo=repo, session_root=root))
    with session:
        turn1 = session.prepare_turn("first")
        task1 = {
            "task_id": INTERACTIVE_TASK_ID,
            "task": "first",
            "repo": str(repo.resolve()),
            "worktree_path": str(turn1.session_dir / "wt"),
            "branch": default_session_branch(turn1.session_dir),
            BRANCH_GENERATION_FIELD: 1,
            BRANCH_START_TURN_FIELD: 0,
            "context_reuse": True,
        }
        atomic_json(turn1.session_dir / "plan.json", {"tasks": [task1]})
        cfg1 = AgentConfig(
            task_id=INTERACTIVE_TASK_ID,
            generation=1,
            task="first",
            worktree=None,
            base_commit=None,
            fanout_config=None,
            max_turns=5,
            max_tokens=1000,
            shell_permission=False,
            network_permission=False,
            heartbeat_interval_s=0.1,
            max_wall_s=60.0,
            checkpoint_root=turn1.session_dir / ".cambium" / "checkpoints",
        )
        ckpt1 = write_epoch_checkpoint(
            cfg1,
            turn=1,
            epoch=1,
            provider_messages=[{"role": "system", "content": "sys"}],
            continuation_suffix=[{"role": "user", "content": "first"}],
            provider="p",
            model="m",
            tools_sha256="0" * 64,
        )
        assert ckpt1 is not None
        ctx_event1 = {
            "kind": "context_checkpoint",
            "task_id": INTERACTIVE_TASK_ID,
            "generation": 1,
            "payload": {
                "checkpoint_ref": ckpt1.checkpoint_ref,
                "epoch": ckpt1.epoch,
                "cache_key": asdict(ckpt1.cache_key),
            },
        }
        _write_events(
            turn1.session_dir / ".cambium" / "events.db",
            [
                {
                    "kind": "task_assigned",
                    "task_id": INTERACTIVE_TASK_ID,
                    "generation": 1,
                    "payload": task1,
                },
                ctx_event1,
                {
                    "kind": "result",
                    "task_id": INTERACTIVE_TASK_ID,
                    "generation": 1,
                    "payload": {"status": "succeeded", "response_valid": True},
                },
                {
                    "kind": "exit",
                    "task_id": INTERACTIVE_TASK_ID,
                    "generation": 1,
                    "payload": {"reason": "done"},
                },
                {
                    "kind": "session_ended",
                    "payload": {
                        "session_status": "ended",
                        "results": {INTERACTIVE_TASK_ID: "succeeded"},
                    },
                },
            ],
        )
        session.observe_event(turn1, ctx_event1)
        session.complete_turn(turn1, succeeded=True)
        assert session.last_epoch == 1
        assert session.last_checkpoint == ckpt1.checkpoint_ref

        # Now start turn 2, observe a provisional epoch-2 checkpoint, and fail turn 2.
        turn2 = session.prepare_turn("second")
        cfg2 = AgentConfig(
            task_id=INTERACTIVE_TASK_ID,
            generation=1,
            task="second",
            worktree=None,
            base_commit=None,
            fanout_config=None,
            max_turns=5,
            max_tokens=1000,
            shell_permission=False,
            network_permission=False,
            heartbeat_interval_s=0.1,
            max_wall_s=60.0,
            checkpoint_root=turn2.session_dir / ".cambium" / "checkpoints",
        )
        ckpt2 = write_epoch_checkpoint(
            cfg2,
            turn=2,
            epoch=2,
            provider_messages=[{"role": "system", "content": "sys"}],
            continuation_suffix=[{"role": "user", "content": "second"}],
            provider="p",
            model="m",
            tools_sha256="0" * 64,
        )
        assert ckpt2 is not None
        session.observe_event(
            turn2,
            {
                "kind": "context_checkpoint",
                "task_id": INTERACTIVE_TASK_ID,
                "generation": 1,
                "payload": {
                    "checkpoint_ref": ckpt2.checkpoint_ref,
                    "epoch": ckpt2.epoch,
                    "cache_key": asdict(ckpt2.cache_key),
                },
            },
        )
        session.complete_turn(turn2, succeeded=False)
        assert session.last_epoch == 1
        assert session.last_checkpoint == ckpt1.checkpoint_ref

        heads = session.branch_heads()
        assert len(heads) == 1
        assert heads[0].turn == 1
        assert heads[0].current is True

    # interactive_history_dirs must ignore directories without a valid interactive manifest.
    non_interactive = tmp_path / "plain"
    (non_interactive / "turn-0001").mkdir(parents=True)
    assert interactive_history_dirs(non_interactive / "turn-0001") == ()
    (non_interactive / "turn-abc").mkdir()
    assert interactive_history_dirs(non_interactive / "turn-abc") == ()


# --- Group 5: store.py ---


def test_store_eviction_rollback_never_restores_below_popped_seq() -> None:
    q = _BoundedEventQueue(maxsize=2)
    q.put((1, "log", (), None), critical=False, timeout=1.0)
    q.put((2, "result", (), None), critical=True, timeout=1.0)

    evicted_started = threading.Event()
    allow_evict_fail = threading.Event()
    dropped_holder = [0]

    def failing_evict(_item: Any, _deadline: float) -> None:
        evicted_started.set()
        allow_evict_fail.wait(timeout=2.0)
        raise StoreError("persist failed")

    exc_holder: list[BaseException] = []

    def producer() -> None:
        try:
            q.put(
                (3, "result", (), None),
                critical=True,
                timeout=1.0,
                on_evict=failing_evict,
                dropped_holder=dropped_holder,
            )
        except BaseException as exc:
            exc_holder.append(exc)

    thread = threading.Thread(target=producer)
    thread.start()
    assert evicted_started.wait(timeout=2.0)

    # Writer pops seq=2 while seq=1 is in pending eviction.
    popped = q.get(timeout=1.0)
    assert popped[0] == 2

    allow_evict_fail.set()
    thread.join(timeout=2.0)
    assert len(exc_holder) == 1
    assert dropped_holder[0] == 1
    # seq=1 must NOT be restored behind seq=2.
    assert q.drain() == []


def test_store_reserve_evicted_sequence_does_not_fail_after_success(
    tmp_path: Path, monkeypatch
) -> None:
    store = EventStore(tmp_path / "events.db", fsync_interval_s=5.0)
    try:
        called = False

        def fake_update(next_seq: int, busy_ms: int) -> None:
            nonlocal called
            called = True
            time.sleep(0.03)

        monkeypatch.setattr(store, "_update_persisted_next_seq", fake_update)
        # Deadline expires while _update_persisted_next_seq is succeeding; must NOT raise.
        store._reserve_evicted_sequence((1, "log", (), None), time.monotonic() + 0.01)
        assert called is True
    finally:
        store.close()


def test_store_validation_allow_nan_jsonl_cap_corrupt_seq_and_fsync_stop(tmp_path: Path) -> None:
    path = tmp_path / "events.db"
    for kwargs in (
        {"fsync_interval_s": 0.0},
        {"fsync_interval_s": float("nan")},
        {"fsync_interval_s": float("inf")},
        {"startup_timeout_s": -1.0},
        {"startup_timeout_s": float("nan")},
        {"critical_timeout_s": float("nan")},
        {"checkpoint_busy_retry_s": float("inf")},
    ):
        with pytest.raises(ValueError):
            EventStore(path, **kwargs)  # type: ignore[arg-type]

    store = EventStore(path, fsync_interval_s=5.0)
    try:
        with pytest.raises(ValueError):
            store.append({"kind": "log", "payload": {"bad": float("nan")}})
    finally:
        store.close()

    # JSONL read_events_file max_rows must count rows after after_seq (aligned with SQLite).
    jsonl = tmp_path / "events.jsonl"
    jsonl.write_text(
        "\n".join(json.dumps({"seq": i, "kind": "log", "payload": {"i": i}}) for i in range(1, 6))
        + "\n",
        encoding="utf-8",
    )
    rows = read_events_file(jsonl, after_seq=3, max_rows=2)
    assert [row["seq"] for row in rows] == [4, 5]

    # _decode_sqlite_rows must reject corrupt JSON row whose row[0] is invalid (None / <= prev).
    conn = sqlite3.connect(":memory:")
    try:
        conn.execute("CREATE TABLE events (seq INTEGER, payload TEXT)")
        with pytest.raises(StoreError, match="invalid JSON"):
            _decode_sqlite_rows(
                conn,
                tmp_path / "corrupt.db",
                [(None, "log", "{bad", None, None, None, None, None, None)],
                check_later_in_db=False,
            )
    finally:
        conn.close()

    # _fsync_now must exit promptly when _stop_requested is set during a busy WAL checkpoint.
    busy_path = tmp_path / "busy.db"
    busy_store = EventStore(
        busy_path,
        fsync_interval_s=5.0,
        critical_timeout_s=5.0,
        checkpoint_busy_retry_s=5.0,
    )
    reader = sqlite3.connect(busy_path)
    append_err: list[BaseException] = []
    try:
        busy_store.append({"kind": "log", "payload": {"x": 1}})
        # Hold a read transaction so wal_checkpoint(TRUNCATE) stays busy=1.
        reader.execute("BEGIN")
        reader.execute("SELECT COUNT(*) FROM events").fetchall()

        def run_critical() -> None:
            try:
                busy_store.append({"kind": "result", "payload": {"ok": True}})
            except BaseException as exc:
                append_err.append(exc)

        worker = threading.Thread(target=run_critical)
        worker.start()
        time.sleep(0.05)

        start = time.monotonic()
        busy_store._stop_requested.set()
        worker.join(timeout=2.0)
        elapsed = time.monotonic() - start
        assert not worker.is_alive()
        assert elapsed < 1.0
        assert append_err and isinstance(append_err[0], StoreError)
    finally:
        reader.close()
        busy_store._stop_requested.set()
        try:
            busy_store.close()
        except StoreError:
            pass


def test_store_init_failure_closes_resources_before_raising_and_critical_ack_after_fsync(
    tmp_path: Path, monkeypatch
) -> None:
    # Dead startup must close resources (including writer lock) BEFORE waking __init__.
    fail_path = tmp_path / "fail_init.db"
    real_open = os.open

    def fail_on_wal(path: Any, flags: int, *args: Any, **kwargs: Any) -> int:
        if str(path).endswith("-wal") and (flags & os.O_RDWR):
            raise OSError("simulated wal open failure")
        return real_open(path, flags, *args, **kwargs)

    monkeypatch.setattr(os, "open", fail_on_wal)
    with pytest.raises(StoreInitError):
        EventStore(fail_path, startup_timeout_s=2.0)
    monkeypatch.undo()

    # Immediately reopening the same path must succeed (lock was released before StoreInitError).
    reopened = EventStore(fail_path, fsync_interval_s=5.0)
    try:
        assert reopened.append({"kind": "result", "payload": {"ok": True}}) == 1
    finally:
        reopened.close()

    # Critical append must be acknowledged right after _fsync_now succeeds even if stop is set
    # concurrently during _fsync_now.
    ack_path = tmp_path / "ack.db"
    ack_store = EventStore(ack_path, fsync_interval_s=5.0)
    real_fsync = ack_store._fsync_now

    def fsync_then_stop() -> None:
        real_fsync()
        ack_store._stop_requested.set()

    monkeypatch.setattr(ack_store, "_fsync_now", fsync_then_stop)
    try:
        seq = ack_store.append({"kind": "result", "payload": {"ok": True}})
        assert seq == 1
    finally:
        try:
            ack_store.close()
        except StoreError:
            pass


def test_compact_syncs_last_epoch_and_last_checkpoint(tmp_path: Path) -> None:
    from cambium.summary_trunk import SummaryEntry, render_summary_message

    repo = tmp_path / "repo"
    repo.mkdir()
    root = tmp_path / "session-root"
    session = InteractiveSession(oneshot.OneShotConfig(repo=repo, session_root=root))
    with session:
        turn1 = session.prepare_turn("compact me")
        cfg = AgentConfig(
            task_id=INTERACTIVE_TASK_ID,
            generation=1,
            task="compact me",
            worktree=None,
            base_commit=None,
            fanout_config=None,
            max_turns=5,
            max_tokens=1000,
            shell_permission=False,
            network_permission=False,
            heartbeat_interval_s=0.1,
            max_wall_s=60.0,
            checkpoint_root=turn1.session_dir / ".cambium" / "checkpoints",
        )
        s1 = render_summary_message(
            SummaryEntry(
                type="summary_entry",
                sequence=1,
                source_sha256="a" * 64,
                source_message_count=2,
                through_turn=1,
                objective="compact me",
                outcome="did work",
                decisions_added=(),
                decisions_superseded=(),
                facts_added=(),
                facts_invalidated=(),
                files_and_symbols_changed=(),
                verification_results=(),
                relevant_failed_approaches=(),
                open_items=(),
            )
        )
        ckpt = write_epoch_checkpoint(
            cfg,
            turn=1,
            epoch=1,
            provider_messages=[
                {"role": "system", "content": "sys"},
                {"role": "user", "content": "manifest"},
                s1,
            ],
            continuation_suffix=[{"role": "user", "content": "tail"}],
            provider="p",
            model="m",
            tools_sha256="0" * 64,
        )
        assert ckpt is not None
        _write_events(
            turn1.session_dir / ".cambium" / "events.db", [{"kind": "log", "payload": {}}]
        )
        session.observe_event(
            turn1,
            {
                "kind": "context_checkpoint",
                "task_id": INTERACTIVE_TASK_ID,
                "generation": 1,
                "payload": {
                    "checkpoint_ref": ckpt.checkpoint_ref,
                    "epoch": ckpt.epoch,
                    "cache_key": asdict(ckpt.cache_key),
                },
            },
        )
        session.complete_turn(turn1, succeeded=True)
        assert session.last_epoch == 1

        msg = session.compact()
        assert msg.startswith("compacted: K0 rollover epoch=1->2")
        assert session.last_epoch == 2
        assert session.last_checkpoint is not None
        assert session.last_checkpoint != ckpt.checkpoint_ref
        assert session.seed is not None
        assert session.last_checkpoint == session.seed.checkpoint_ref


# --- Group 6: event_replay.py ---


def test_event_replay_sort_key_never_interleaves_turn_and_root_local_seqs(tmp_path: Path) -> None:
    session = tmp_path / "interactive"
    _write_events(
        session / "turn-0001" / ".cambium" / "events.db",
        [
            {"kind": "log", "payload": {"src": "turn1", "i": 1}},
            {"kind": "log", "payload": {"src": "turn1", "i": 2}},
            {"kind": "log", "payload": {"src": "turn1", "i": 3}},
        ],
    )
    _write_events(
        session / ".cambium" / "events.db",
        [
            {"kind": "log", "payload": {"turn": 1, "src": "root", "i": 1}},
            {"kind": "log", "payload": {"turn": 1, "src": "root", "i": 2}},
        ],
    )
    replayed = read_events(session)
    sources = [(e["payload"]["src"], e["payload"]["i"]) for e in replayed]
    assert sources == [
        ("turn1", 1),
        ("turn1", 2),
        ("turn1", 3),
        ("root", 1),
        ("root", 2),
    ]


def test_event_replay_transient_lock_breaks_before_later_turns(tmp_path: Path, monkeypatch) -> None:
    session = tmp_path / "interactive"
    db1 = session / "turn-0001" / ".cambium" / "events.db"
    db2 = session / "turn-0002" / ".cambium" / "events.db"
    _write_events(db1, [{"kind": "log", "payload": {"turn": 1, "i": 1}}])
    _write_events(db2, [{"kind": "log", "payload": {"turn": 2, "i": 1}}])

    real_iter_pages = event_replay.iter_event_pages
    real_read_file = event_replay.read_events_file

    def locked_iter_pages(path: Path | str, *args: Any, **kwargs: Any) -> Any:
        if Path(path) == db1:
            err = StoreError("locked")
            err.__cause__ = sqlite3.OperationalError("database is locked")
            raise err
        return real_iter_pages(path, *args, **kwargs)

    def locked_read_file(path: Path | str, *args: Any, **kwargs: Any) -> Any:
        if Path(path) == db1:
            err = StoreError("locked")
            err.__cause__ = sqlite3.OperationalError("database is locked")
            raise err
        return real_read_file(path, *args, **kwargs)

    monkeypatch.setattr(event_replay, "iter_event_pages", locked_iter_pages)
    monkeypatch.setattr(event_replay, "read_events_file", locked_read_file)

    # Cursor replay must NOT skip locked turn-0001 and emit turn-0002!
    events, cursor = read_events_with_cursor(session, EventCursor())
    assert events == []
    assert cursor == EventCursor()

    # Legacy integer replay must also break rather than skipping turn-0001!
    assert read_events(session, after_seq=0) == []


def test_event_replay_negative_turn_is_not_treated_as_historical(tmp_path: Path) -> None:
    session = tmp_path / "interactive"
    _write_events(
        session / "turn-0001" / ".cambium" / "events.db",
        [{"kind": "task_assigned", "task_id": "interactive-main", "payload": {"task": "t1"}}],
    )
    _write_events(
        session / ".cambium" / "events.db",
        [
            {
                "kind": "result",
                "task_id": "interactive-main",
                "payload": {"turn": -1, "status": "succeeded"},
            }
        ],
    )
    projected = read_status_events(session)
    # The negative-turn root event must NOT be dropped as historical.
    assert any(event.get("kind") == "result" for event in projected)
