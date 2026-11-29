"""Worker-side provider-backed agent loop drives the edit and publish path.

The fake OpenAI server returns a scripted sequence of strict JSON actions
(``tool_call`` read_batch -> tool_call edit_file -> finish). The worker runs
its bounded agent loop, emits ``tool_event``/``checkpoint`` IPC, makes exactly
one fenced worker-owned commit, and the supervisor gates and merges it.
"""

from __future__ import annotations

import asyncio
import copy
import io
import json
import os
import re
import shlex
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any

import pytest
from summary_helpers import _summary_completion

from cambium import cli as cli_module
from cambium import oneshot as oneshot_module
from cambium import supervisor as supervisor_module
from cambium import worker as worker_module
from cambium.diffundo_types import ProviderConfig, ProviderTier
from cambium.provider_config import AuthMode, Protocol
from cambium.supervisor import DuplicateTaskIDError, _Runtime, read_events, run_plan
from cambium.textutil import sanitize_terminal_text
from cambium.ui.tui_screen import LinearTimeline, Transcript

ROOT = Path(__file__).resolve().parents[2]
WORKER = "cambium.worker"
PROVIDER_KEY = "CAMBIUM_PROVIDER_LOOPBACK_PROVIDER_API_KEY"
PROVIDER_SECRET = "loopback-provider-secret"
TASK_TEXT = "Append a single marker line starting with '// provider-' to target.txt."

REQUEST_LOCK = threading.Lock()
REQUESTS: list[dict[str, Any]] = []
REQUEST_AUTHORIZATION: list[str] = []
REQUEST_STARTED = threading.Event()
REQUEST_STARTED_AT: list[float] = []
RESPONSES: list[dict[str, Any]] = []
SUMMARY_REQUESTS: list[dict[str, Any]] = []
RESPONSE_DELAY_S = 0.0
# Deadline-anchored hold: when RESPONSE_HOLD_MODE is set, the in-flight
# response is parked until the test publishes an absolute epoch target in
# RESPONSE_HOLD_UNTIL. This decouples wall-window tests from real worker
# startup time (TEST-FLAKE-1): the response lands at a fixed offset inside or
# outside the admission/grace window instead of at request-start + fixed delay.
RESPONSE_HOLD_MODE = False
RESPONSE_HOLD_UNTIL: float | None = None
RESPONSE_HOLD_SET = threading.Event()
RESPONSE_SENT_AT: list[float] = []

DEFAULT_USAGE = {"prompt_tokens": 17, "completion_tokens": 9, "total_tokens": 26}


def _reset_server() -> None:
    global RESPONSE_DELAY_S, RESPONSE_HOLD_MODE, RESPONSE_HOLD_UNTIL
    with REQUEST_LOCK:
        REQUESTS.clear()
        REQUEST_AUTHORIZATION.clear()
        REQUEST_STARTED.clear()
        REQUEST_STARTED_AT.clear()
        RESPONSES.clear()
        SUMMARY_REQUESTS.clear()
        RESPONSE_SENT_AT.clear()
        RESPONSE_DELAY_S = 0.0
        RESPONSE_HOLD_MODE = False
        RESPONSE_HOLD_UNTIL = None
        RESPONSE_HOLD_SET.clear()


def _enqueue(
    content: str,
    *,
    model: str | None = None,
    usage: dict[str, Any] | None = None,
) -> None:
    completion = {
        "id": "chatcmpl-worker-agent-test",
        "object": "chat.completion",
        "model": model or "loopback-model",
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": content},
                "finish_reason": "stop",
            }
        ],
        "usage": usage or copy.deepcopy(DEFAULT_USAGE),
    }
    with REQUEST_LOCK:
        RESPONSES.append(completion)


def _error_payload() -> dict[str, Any]:
    return {"error": {"message": "no scripted response", "type": "server_error", "code": 500}}


class _FakeOpenAIHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"

    def do_POST(self) -> None:  # noqa: N802 (http.server API)
        if self.path != "/chat/completions":
            self.send_error(404)
            return
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length)
        try:
            body = json.loads(raw.decode("utf-8"))
        except json.JSONDecodeError:
            body = {}
        summary_response = _summary_completion(body, default_model="loopback-model")
        with REQUEST_LOCK:
            if summary_response is None:
                REQUESTS.append(body)
                REQUEST_AUTHORIZATION.append(self.headers.get("Authorization", ""))
                REQUEST_STARTED_AT.append(time.time())
                REQUEST_STARTED.set()
                response = RESPONSES.pop(0) if RESPONSES else _error_payload()
            else:
                SUMMARY_REQUESTS.append(body)
                response = summary_response
            delay = RESPONSE_DELAY_S
            hold_mode = RESPONSE_HOLD_MODE
        if hold_mode:
            RESPONSE_HOLD_SET.wait(timeout=15.0)
            with REQUEST_LOCK:
                hold = RESPONSE_HOLD_UNTIL
            if hold is not None:
                time.sleep(max(0.0, hold - time.time()))
        elif delay > 0:
            time.sleep(delay)
        RESPONSE_SENT_AT.append(time.time())
        encoded = json.dumps(response).encode("utf-8")
        status = 500 if "error" in response else 200
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        self.send_header("Connection", "close")
        self.end_headers()
        try:
            self.wfile.write(encoded)
        except (BrokenPipeError, ConnectionResetError):
            # Cancellation/hard-H tests intentionally close an in-flight request.
            pass

    def log_message(self, format: str, *args: object) -> None:
        pass


class _FakeOpenAIServer:
    def __init__(self) -> None:
        self._httpd = HTTPServer(("127.0.0.1", 0), _FakeOpenAIHandler)
        self._thread = threading.Thread(
            target=self._httpd.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True
        )
        self._thread.start()

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self._httpd.server_port}"

    def close(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()
        self._thread.join()


def _make_repo(repo: Path) -> str:
    repo.mkdir(parents=True)
    subprocess.run(["git", "init", "-b", "main", str(repo)], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo), "config", "user.name", "worker-provider-test"], check=True
    )
    subprocess.run(
        ["git", "-C", str(repo), "config", "user.email", "worker-provider@test"], check=True
    )
    subprocess.run(["git", "-C", str(repo), "config", "gc.auto", "0"], check=True)
    (repo / "target.txt").write_text("fixture\n", encoding="utf-8")
    (repo / "notes.txt").write_text("output-sentinel-7x9q\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "-A"], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo), "commit", "-m", "initial"], check=True, capture_output=True
    )
    return subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "refs/heads/main"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def _provider_config(path: Path, base_url: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(
            {
                "providers": [
                    {
                        "name": "loopback-provider",
                        "tier": "fast",
                        "base_url": base_url,
                        "api_key_env": PROVIDER_KEY,
                        "api_key": PROVIDER_SECRET,
                        "timeout_s": 8.0,
                        "max_retries": 0,
                        "rpm": 120,
                        "enabled": True,
                        "model": "loopback-model",
                        "priority": 0,
                        "cooldown_s": 1.0,
                        "price": 0.0,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    return path


def _task(session_dir: Path, repo: Path, base: str, config_path: Path) -> dict[str, Any]:
    task = {
        "task_id": "worker-provider",
        "task": TASK_TEXT,
        "repo": str(repo),
        "worktree_path": str(session_dir / "worker-wt"),
        "branch": "worker-provider",
        "worker": WORKER,
        "gate": "test \"$(grep -Ec '^// provider-' target.txt)\" -eq 1",
        "base_commit": base,
        "fanout_config": {
            "tier": "fast",
            "model": "loopback-model",
            "call_budget_s": 5.0,
            "pause_timeout_s": 0.1,
        },
        "provider_env_keys": [PROVIDER_KEY, "NO_PROXY", "no_proxy"],
        "ready_timeout_s": 5.0,
        "gate_timeout_s": 5.0,
        "max_wall_s": 20.0,
        "heartbeat_interval_s": 0.05,
    }
    assert config_path.is_absolute()
    assert "target_file" not in task
    assert "marker" not in task
    return task


def _set_provider_env(monkeypatch: pytest.MonkeyPatch, config_path: Path) -> None:
    monkeypatch.setenv("CAMBIUM_PROVIDERS", str(config_path.resolve()))
    monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")
    monkeypatch.setenv("no_proxy", "127.0.0.1,localhost")
    monkeypatch.setenv(
        "PYTHONPATH",
        os.pathsep.join(filter(None, [str(ROOT / "src"), os.environ.get("PYTHONPATH")])),
    )


def _capture_generation_init(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    messages: list[dict[str, Any]] = []
    original = _Runtime._build_generation_init_message

    def capture(self: _Runtime, *args: Any, **kwargs: Any) -> tuple[str, dict[str, Any]]:
        request_id, message = original(self, *args, **kwargs)
        messages.append(message)
        return request_id, message

    monkeypatch.setattr(_Runtime, "_build_generation_init_message", capture)
    return messages


def _set_wall_grace(monkeypatch: pytest.MonkeyPatch, grace_s: float) -> None:
    monkeypatch.setattr(worker_module, "WALL_STOP_GRACE_S", grace_s, raising=False)
    monkeypatch.setattr(supervisor_module, "WALL_STOP_GRACE_S", grace_s, raising=False)


def _assert_wall_rpc_deadlines(
    messages: list[dict[str, Any]], grace_s: float
) -> tuple[float, float]:
    assert len(messages) == 1
    budget = messages[0]["budget"]
    admission = budget["wall_admission_deadline"]
    hard = budget["wall_hard_deadline"]
    assert isinstance(admission, int | float) and not isinstance(admission, bool)
    assert isinstance(hard, int | float) and not isinstance(hard, bool)
    assert admission > 1_000_000_000  # Unix epoch seconds, not monotonic seconds.
    assert hard > admission
    assert hard - admission == pytest.approx(grace_s, abs=0.02)
    worker_config = worker_module.AgentConfig.from_init(messages[0])
    assert worker_config.wall_admission_deadline == admission
    assert worker_config.wall_hard_deadline == hard
    return float(admission), float(hard)


def _hold_response_after_admission(
    init_messages: list[dict[str, Any]], offset_s: float
) -> None:
    """Park the in-flight response until ``admission + offset_s`` (hold mode).

    Called from the test thread while ``run_plan`` executes: waits for the
    generation init message (it precedes the first provider request), then
    publishes the hold target relative to the parsed admission deadline. With
    ``0 < offset_s < grace`` the response lands inside the grace window; with
    ``offset_s > grace`` it lands past the hard deadline.
    """
    global RESPONSE_HOLD_UNTIL
    deadline = time.monotonic() + 15.0
    while not init_messages and time.monotonic() < deadline:
        time.sleep(0.005)
    admission, _hard = _wall_deadlines(init_messages)
    RESPONSE_HOLD_UNTIL = admission + offset_s
    RESPONSE_HOLD_SET.set()


def _wall_deadlines(init_messages: list[dict[str, Any]]) -> tuple[float, float]:
    budget = init_messages[0]["budget"]
    return float(budget["wall_admission_deadline"]), float(budget["wall_hard_deadline"])


def test_wall_stop_grace_uses_approved_shared_constant() -> None:
    assert worker_module.WALL_STOP_GRACE_S == 120.0
    assert supervisor_module.WALL_STOP_GRACE_S == worker_module.WALL_STOP_GRACE_S


# ---------------------------------------------------------------------------
# Agent-loop happy path through the full supervisor (run_plan)
# ---------------------------------------------------------------------------


def test_plan_rejects_colliding_checkpoint_namespaces_before_creating_session(
    tmp_path: Path,
) -> None:
    session = tmp_path / "session"
    with pytest.raises(DuplicateTaskIDError, match="checkpoint namespace collision"):
        asyncio.run(run_plan(session, {"tasks": [{"task_id": "a/b"}, {"task_id": "a_b"}]}))
    assert not session.exists()


@pytest.mark.parametrize(
    "continuation", ["unchanged", "changed", "clean", "context-disabled", "pause-event-failure"]
)
def test_compaction_pause_preserves_workspace_and_explicit_resume(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, continuation: str
) -> None:
    _reset_server()
    server = _FakeOpenAIServer()
    original_summary = _summary_completion
    invalid_summaries = True

    def summary_response(body: dict[str, Any], **kwargs: Any) -> dict[str, Any] | None:
        response = original_summary(body, **kwargs)
        if response is not None and invalid_summaries:
            response["choices"][0]["message"]["content"] = '{"objective":{},"outcome":"invalid"}'
        return response

    monkeypatch.setitem(globals(), "_summary_completion", summary_response)
    original_payload = _Runtime._run_payload

    def low_compaction_threshold(self: _Runtime, *args: Any, **kwargs: Any) -> dict[str, Any]:
        payload = original_payload(self, *args, **kwargs)
        payload["rolling_compact_threshold_high"] = 1
        return payload

    monkeypatch.setattr(_Runtime, "_run_payload", low_compaction_threshold)
    original_emit = _Runtime.emit

    async def fail_pause_event(self: _Runtime, kind: str, **payload: Any) -> Any:
        if kind == "compaction_paused":
            raise OSError("simulated stop before durable supervisor pause event")
        return await original_emit(self, kind, **payload)

    if continuation == "pause-event-failure":
        monkeypatch.setattr(_Runtime, "emit", fail_pause_event)
    try:
        config_path = _provider_config(tmp_path / "providers.json", server.base_url)
        _set_provider_env(monkeypatch, config_path)
        session = tmp_path / "session"
        repo = session / "repo"
        base = _make_repo(repo)
        task = _task(session, repo, base, config_path)
        task["context_reuse"] = True
        task["max_turns"] = 20
        plan = {"tasks": [task]}
        _enqueue(
            '{"type":"tool_call","name":"edit_file","arguments":'
            '{"path":"target.txt","old_string":"fixture\\n",'
            '"new_string":"fixture\\n// provider-paused\\n"}}'
        )
        _enqueue('{"type":"tool_call","name":"read_batch","arguments":{"paths":["notes.txt"]}}')
        _enqueue('{"type":"tool_call","name":"read_batch","arguments":{"paths":["target.txt"]}}')
        _enqueue('{"type":"finish","summary":"resumed completed work","objective_met":true}')
        paused = asyncio.run(run_plan(session, plan, context_reuse=True))
        expected_status = "failed" if continuation == "pause-event-failure" else "suspended"
        assert paused.results[0].status == expected_status, paused
        assert paused.exit_code == (1 if expected_status == "failed" else 5)
        result = json.loads((session / ".cambium/result.json").read_text())
        assert result["status"] == expected_status
        if expected_status == "suspended":
            assert result["exit_code"] == 5
            assert "cambium session resume" in result["failure_reason"]
            assert str(session / "worker-wt") in result["failure_reason"]
        assert result["commits"] == []
        worktree = session / "worker-wt"
        assert (worktree / "target.txt").read_text() == "fixture\n// provider-paused\n"
        assert subprocess.check_output(
            ["git", "-C", str(repo), "rev-parse", "main"], text=True
        ).strip() == base
        events = read_events(session)
        assert sum(e["kind"] == "spawned" for e in events) == 1
        assert sum(e["kind"] == "compaction_paused" for e in events) == (
            0 if continuation == "pause-event-failure" else 1
        )
        assert not any(e["kind"] == "compaction_failed" for e in events)
        assert len(SUMMARY_REQUESTS) == 4
        assert len(REQUESTS) == 3
        checkpoint = session / ".cambium/checkpoints/worker-provider/turn-003.json"
        assert json.loads(checkpoint.read_text())["suspension_reason"] == "compaction"

        invalid_summaries = False
        monkeypatch.setattr(_Runtime, "emit", original_emit)
        retained_text = (worktree / "target.txt").read_text()
        if continuation in {"changed", "clean"}:
            retained_text = (
                "fixture\n" if continuation == "clean" else "new user edits after pause\n"
            )
            (worktree / "target.txt").write_text(retained_text)
        resumed = asyncio.run(
            run_plan(session, plan, context_reuse=continuation != "context-disabled")
        )
        if continuation in {"changed", "clean", "context-disabled"}:
            assert resumed.results[0].status == "failed", resumed
            assert (worktree / "target.txt").read_text() == retained_text
            assert len(REQUESTS) == 3
            assert len(SUMMARY_REQUESTS) == 4
            assert subprocess.check_output(
                ["git", "-C", str(repo), "rev-parse", "main"], text=True
            ).strip() == base
            return
        assert resumed.results[0].status == "succeeded", resumed
        assert resumed.exit_code == 0
        assert len(REQUESTS) == 4  # Completed edit/read actions were not repeated.
        assert len(SUMMARY_REQUESTS) == 5
        assert (repo / "target.txt").read_text() == "fixture\n// provider-paused\n"
        result = json.loads((session / ".cambium/result.json").read_text())
        assert result["status"] == "done"
        assert len(result["commits"]) == 1
    finally:
        server.close()


# ---------------------------------------------------------------------------
# Worker limits: turns, tokens, usage, wall budget
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("resume_mode", ["run_plan", "cli", "cli_with_spaces"])
def test_turn_limit_pause_resumes_without_repeating_final_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, resume_mode: str
) -> None:
    _reset_server()
    server = _FakeOpenAIServer()
    try:
        config_path = _provider_config(tmp_path / "providers.json", server.base_url)
        _set_provider_env(monkeypatch, config_path)
        session_name = "session with spaces" if resume_mode == "cli_with_spaces" else "session"
        session = tmp_path / session_name
        repo = session / "repo"
        base = _make_repo(repo)
        task = _task(session, repo, base, config_path)
        task["context_reuse"] = True
        task["max_turns"] = 1
        task["max_restarts"] = 0
        task["max_wall_s"] = 20.0
        plan = {"tasks": [task]}
        content = "fixture\n// provider-turn-stop\n"
        _enqueue(
            json.dumps(
                {
                    "type": "tool_call",
                    "name": "write_file",
                    "arguments": {"path": "target.txt", "content": content},
                }
            )
        )
        _enqueue('{"type":"finish","summary":"resumed completed work","objective_met":true}')

        paused = asyncio.run(run_plan(session, plan, context_reuse=True))

        assert paused.results[0].status == "suspended", paused
        assert paused.exit_code == 5
        root_result = json.loads((session / ".cambium/result.json").read_text())
        assert root_result["status"] == "suspended"
        assert root_result["exit_code"] == 5
        assert root_result["commits"] == []
        worktree = session / "worker-wt"
        assert root_result["suspension_reason"] == "turn_limit"
        assert root_result["resumable"] is True
        assert root_result["checkpoint_ref"] == "worker-provider/turn-001.json"
        assert root_result["worktree_path"] == str(worktree)
        assert root_result["progress"] == {
            "turns_used": 1,
            "tokens_used": 26,
            "commits_so_far": [],
            "next_action": "resume_from_checkpoint",
        }
        assert (worktree / "target.txt").read_text(encoding="utf-8") == content
        assert (repo / "target.txt").read_text(encoding="utf-8") == "fixture\n"
        checkpoint = json.loads(
            (session / ".cambium/checkpoints/worker-provider/turn-001.json").read_text()
        )
        assert checkpoint["turn"] == 1
        assert checkpoint["suspension_reason"] == "turn_limit"
        assert checkpoint["usage"]["total_tokens"] == 26

        events = read_events(session)
        started = next(
            event
            for event in events
            if event["kind"] == "tool_started" and event["payload"]["tool"] == "write_file"
        )
        finished = next(
            event
            for event in events
            if event["kind"] == "tool_finished" and event["payload"]["tool"] == "write_file"
        )
        checkpoint_event = next(
            event
            for event in events
            if event["kind"] == "checkpoint" and event["payload"]["turn"] == 1
        )
        result_event = next(event for event in events if event["kind"] == "result")
        salvaged = next(event for event in events if event["kind"] == "worktree_salvaged")
        suspended = next(event for event in events if event["kind"] == "task_suspended")
        ended = next(event for event in events if event["kind"] == "session_ended")
        assert (
            started["seq"]
            < finished["seq"]
            < checkpoint_event["seq"]
            < result_event["seq"]
            < salvaged["seq"]
            < suspended["seq"]
            < ended["seq"]
        )
        assert ended["payload"]["session_status"] == "suspended"
        assert finished["payload"]["ok"] is True
        pause = suspended["payload"]
        metadata = json.loads(
            (session / pause["salvage_ref"]).parent.joinpath("salvage.json").read_text()
        )
        assert metadata["truncated"] is False
        assert root_result["salvage_ref"] == pause["salvage_ref"]
        salvage_diff = (session / root_result["salvage_ref"]).read_text(encoding="utf-8")
        assert salvage_diff == root_result["unified_diff"]
        assert "target.txt" in salvage_diff and "provider-turn-stop" in salvage_diff
        assert root_result["diff_truncated"] is False

        shown = subprocess.run(
            [
                sys.executable,
                "-m",
                "cambium",
                "session",
                "show",
                "--session-dir",
                str(tmp_path),
                str(session),
            ],
            cwd=ROOT,
            env=os.environ.copy(),
            check=True,
            capture_output=True,
            text=True,
        )
        cli_result = json.loads(shown.stdout)
        for field in (
            "suspension_reason",
            "resumable",
            "checkpoint_ref",
            "salvage_ref",
            "worktree_path",
            "progress",
            "unified_diff",
            "diff_truncated",
        ):
            assert cli_result[field] == root_result[field]

        assert len(REQUESTS) == 1
        if resume_mode != "run_plan":
            resumed_cli = subprocess.run(
                shlex.split(root_result["resume_command"]),
                cwd=ROOT,
                env=os.environ.copy(),
                capture_output=True,
                text=True,
            )
            assert resumed_cli.returncode == 0, resumed_cli.stderr
            assert json.loads((session / ".cambium/result.json").read_text())["status"] == "done"
        else:
            resumed = asyncio.run(run_plan(session, plan, context_reuse=True))
            assert resumed.results[0].status == "succeeded", resumed
            assert resumed.exit_code == 0
        assert len(REQUESTS) == 2
        assert (repo / "target.txt").read_text(encoding="utf-8") == content
        all_events = read_events(session)
        writes = [
            event
            for event in all_events
            if event["kind"] == "tool_finished" and event["payload"]["tool"] == "write_file"
        ]
        assert len(writes) == 1
        assert writes[0]["payload"]["ok"] is True
        assert shlex.split(root_result["resume_command"]) == [
            "cambium",
            "session",
            "resume",
            str(session),
        ]
    finally:
        server.close()


def test_automatic_restart_does_not_reset_wall_admission_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _reset_server()
    server = _FakeOpenAIServer()
    try:
        config_path = _provider_config(tmp_path / "providers.json", server.base_url)
        _set_provider_env(monkeypatch, config_path)
        monkeypatch.setenv("FAKE_MODE", "early_crash")
        monkeypatch.setattr(supervisor_module.random, "uniform", lambda _low, _high: 0.6)
        session = tmp_path / "session"
        repo = session / "repo"
        base = _make_repo(repo)
        task = _task(session, repo, base, config_path)
        task.update(
            worker=str(ROOT / "scripts" / "fake_worker.py"),
            fanout_config=None,
            max_wall_s=0.5,
            max_restarts=1,
            ready_timeout_s=2.0,
            heartbeat_interval_s=0.05,
            heartbeat_timeout_s=2.0,
        )
        task["provider_env_keys"] = [*task["provider_env_keys"], "FAKE_MODE"]

        asyncio.run(run_plan(session, {"tasks": [task]}, max_concurrent_tasks=1))

        events = read_events(session)
        spawns = [event for event in events if event["kind"] == "spawned"]
        restarts = [event for event in events if event["kind"] == "restart_scheduled"]
        assert len(restarts) == 1
        assert restarts[0]["payload"]["delay_s"] == 0.6
        assert restarts[0]["payload"]["delay_s"] > task["max_wall_s"]
        assert [event["generation"] for event in spawns] == [1]
        assert REQUESTS == []
    finally:
        server.close()


def test_token_budget_pause_resumes_effect_with_fresh_window_and_cumulative_usage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _reset_server()
    server = _FakeOpenAIServer()
    try:
        config_path = _provider_config(tmp_path / "providers.json", server.base_url)
        _set_provider_env(monkeypatch, config_path)
        session = tmp_path / "session"
        repo = session / "repo"
        base = _make_repo(repo)
        task = _task(session, repo, base, config_path)
        task["context_reuse"] = True
        task["max_tokens"] = 20
        task["max_restarts"] = 0
        content = "fixture\n// provider-token-stop\n"
        _enqueue(
            json.dumps(
                {
                    "type": "tool_call",
                    "name": "write_file",
                    "arguments": {"path": "target.txt", "content": content},
                }
            )
        )
        _enqueue(
            '{"type":"finish","summary":"resumed in a fresh token window",'
            '"objective_met":true}'
        )
        plan = {"tasks": [task]}

        paused = asyncio.run(run_plan(session, plan, context_reuse=True))

        assert paused.results[0].status == "suspended", paused
        assert paused.exit_code == 5
        paused_root = json.loads((session / ".cambium/result.json").read_text())
        assert paused_root["suspension_reason"] == "token_budget"
        assert paused_root["resumable"] is True
        assert paused_root["progress"]["tokens_used"] == 26
        assert paused_root["progress"]["turns_used"] == 1
        worktree = session / "worker-wt"
        assert (worktree / "target.txt").read_text(encoding="utf-8") == content
        assert (repo / "target.txt").read_text(encoding="utf-8") == "fixture\n"
        checkpoint = json.loads(
            (session / ".cambium/checkpoints/worker-provider/turn-001.json").read_text()
        )
        assert checkpoint["suspension_reason"] == "token_budget"
        assert checkpoint["usage"]["total_tokens"] == 26
        assert len(REQUESTS) == 1

        resumed = asyncio.run(run_plan(session, plan, context_reuse=True))

        assert resumed.results[0].status == "succeeded", resumed
        assert resumed.exit_code == 0
        assert len(REQUESTS) == 2
        assert (repo / "target.txt").read_text(encoding="utf-8") == content
        events = read_events(session)
        result_event = next(
            event
            for event in events
            if event["kind"] == "result" and event["payload"].get("status") == "succeeded"
        )
        assert result_event["payload"]["provider_metadata"]["usage"]["total_tokens"] == 52
        writes = [
            event
            for event in events
            if event["kind"] == "tool_finished" and event["payload"]["tool"] == "write_file"
        ]
        assert len(writes) == 1 and writes[0]["payload"]["ok"] is True
    finally:
        server.close()


@pytest.mark.parametrize("action", ["finish", "write"])
def test_wall_grace_accepts_late_finish_or_checkpoints_accepted_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, action: str
) -> None:
    _reset_server()
    server = _FakeOpenAIServer()
    grace_s = 1.6
    try:
        _set_wall_grace(monkeypatch, grace_s)
        monkeypatch.setitem(globals(), "RESPONSE_HOLD_MODE", True)
        init_messages = _capture_generation_init(monkeypatch)
        config_path = _provider_config(tmp_path / "providers.json", server.base_url)
        _set_provider_env(monkeypatch, config_path)
        session = tmp_path / "session"
        repo = session / "repo"
        base = _make_repo(repo)
        task = _task(session, repo, base, config_path)
        task["context_reuse"] = True
        task["max_wall_s"] = 3.0
        task["max_restarts"] = 0
        if action == "finish":
            task["gate"] = "true"
            _enqueue('{"type":"finish","summary":"late but accepted","objective_met":true}')
        else:
            content = "fixture\n// provider-wall-stop\n"
            _enqueue(
                json.dumps(
                    {
                        "type": "tool_call",
                        "name": "write_file",
                        "arguments": {"path": "target.txt", "content": content},
                    }
                )
            )
        # Anchor the response to mid-grace (admission + 0.8 with grace 1.6)
        # instead of request-start + fixed delay, so real worker startup time
        # cannot push it out of the window (TEST-FLAKE-1).
        holder = threading.Thread(
            target=_hold_response_after_admission, args=(init_messages, 0.8)
        )
        holder.start()
        result = asyncio.run(run_plan(session, {"tasks": [task]}, context_reuse=True))
        holder.join(timeout=5.0)

        admission, hard = _assert_wall_rpc_deadlines(init_messages, grace_s)
        assert len(REQUEST_STARTED_AT) == 1
        assert REQUEST_STARTED_AT[0] < admission
        assert len(RESPONSE_SENT_AT) == 1
        assert admission < RESPONSE_SENT_AT[0] < hard
        assert len(REQUESTS) == 1
        assert SUMMARY_REQUESTS == []
        if action == "finish":
            assert result.results[0].status == "succeeded", result
            assert result.exit_code == 0
            assert (repo / "target.txt").read_text(encoding="utf-8") == "fixture\n"
            return

        assert result.results[0].status == "suspended", result
        assert result.exit_code == 5
        worktree = session / "worker-wt"
        assert (worktree / "target.txt").read_text(encoding="utf-8") == content
        assert (repo / "target.txt").read_text(encoding="utf-8") == "fixture\n"
        checkpoint = json.loads(
            (session / ".cambium/checkpoints/worker-provider/turn-001.json").read_text()
        )
        assert checkpoint["suspension_reason"] == "wall_clock"
        events = read_events(session)
        finished = next(
            event
            for event in events
            if event["kind"] == "tool_finished" and event["payload"]["tool"] == "write_file"
        )
        checkpoint_event = next(
            event
            for event in events
            if event["kind"] == "checkpoint" and event["payload"]["turn"] == 1
        )
        suspended = next(event for event in events if event["kind"] == "task_suspended")
        assert finished["seq"] < checkpoint_event["seq"] < suspended["seq"]
    finally:
        server.close()


def test_wall_hard_deadline_times_out_without_resumable_checkpoint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _reset_server()
    server = _FakeOpenAIServer()
    grace_s = 0.1
    try:
        _set_wall_grace(monkeypatch, grace_s)
        monkeypatch.setitem(globals(), "RESPONSE_HOLD_MODE", True)
        init_messages = _capture_generation_init(monkeypatch)
        config_path = _provider_config(tmp_path / "providers.json", server.base_url)
        _set_provider_env(monkeypatch, config_path)
        session = tmp_path / "session"
        repo = session / "repo"
        base = _make_repo(repo)
        task = _task(session, repo, base, config_path)
        task["context_reuse"] = True
        task["max_wall_s"] = 2.0
        task["max_restarts"] = 0
        _enqueue(
            json.dumps(
                {
                    "type": "tool_call",
                    "name": "write_file",
                    "arguments": {"path": "target.txt", "content": "late effect\n"},
                }
            )
        )
        # Park the response past the hard deadline (admission + 0.4 with grace
        # 0.1) so the timeout outcome no longer races worker startup.
        holder = threading.Thread(
            target=_hold_response_after_admission, args=(init_messages, 0.4)
        )
        holder.start()
        result = asyncio.run(run_plan(session, {"tasks": [task]}, context_reuse=True))
        holder.join(timeout=5.0)
        # run_plan returns at the hard timeout while the parked response is
        # still in flight; wait for the server to record its (late) send.
        send_deadline = time.monotonic() + 5.0
        while not RESPONSE_SENT_AT and time.monotonic() < send_deadline:
            time.sleep(0.005)

        admission, hard = _assert_wall_rpc_deadlines(init_messages, grace_s)
        assert len(REQUEST_STARTED_AT) == 1
        assert REQUEST_STARTED_AT[0] < admission < hard < RESPONSE_SENT_AT[0]
        assert result.results[0].status == "failed", result
        assert len(REQUESTS) == 1
        assert SUMMARY_REQUESTS == []
        root_result = json.loads((session / ".cambium/result.json").read_text())
        assert root_result["status"] == "timeout"
        assert root_result["exit_code"] == 3
        assert root_result.get("resumable") is not True
        assert root_result.get("checkpoint_ref") is None
        assert (repo / "target.txt").read_text(encoding="utf-8") == "fixture\n"
        assert not any(event["kind"] == "task_suspended" for event in read_events(session))

        async def return_real_h_result(_config: oneshot_module.OneShotConfig) -> Any:
            return result

        monkeypatch.setattr(oneshot_module, "run_oneshot", return_real_h_result)
        cli_exit = cli_module.main(
            [
                "run",
                "hard-deadline-result",
                "--repo",
                str(repo),
                "--session-dir",
                str(session),
            ]
        )
        assert cli_exit == root_result["exit_code"]
        assert result.results[0].timeout_phase == "wall"
        assert result.results[0].exit_code == 3
        assert result.exit_code == 3
    finally:
        server.close()


def test_wall_cancellation_wins_before_hard_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _reset_server()
    server = _FakeOpenAIServer()
    grace_s = 0.8
    try:
        _set_wall_grace(monkeypatch, grace_s)
        # The response must still be in flight at the hard deadline for every
        # plausible worker startup time, so park it far past hard instead of
        # using a fixed request-start delay (TEST-FLAKE-1).
        monkeypatch.setitem(globals(), "RESPONSE_DELAY_S", 10.0)
        init_messages = _capture_generation_init(monkeypatch)
        config_path = _provider_config(tmp_path / "providers.json", server.base_url)
        _set_provider_env(monkeypatch, config_path)
        session = tmp_path / "session"
        repo = session / "repo"
        base = _make_repo(repo)
        task = _task(session, repo, base, config_path)
        task["context_reuse"] = True
        task["max_wall_s"] = 4.0
        task["max_restarts"] = 0
        _enqueue(
            json.dumps(
                {
                    "type": "tool_call",
                    "name": "write_file",
                    "arguments": {"path": "target.txt", "content": "cancelled effect\n"},
                }
            )
        )

        async def cancel_after_admission() -> None:
            run = asyncio.create_task(run_plan(session, {"tasks": [task]}, context_reuse=True))
            started = await asyncio.to_thread(REQUEST_STARTED.wait, 15.0)
            assert started, "loopback request was not admitted"
            # Cancel at a fixed offset from the parsed admission deadline (not
            # from request start): mid-window between D and H=D+0.8.
            admission, _hard = _wall_deadlines(init_messages)
            await asyncio.sleep(max(0.0, (admission + 0.4) - time.time()))
            cancel_at = time.time()
            cancellation_times.append(cancel_at)
            run.cancel()
            with pytest.raises(asyncio.CancelledError):
                await run

        cancellation_times: list[float] = []
        asyncio.run(cancel_after_admission())

        admission, hard = _assert_wall_rpc_deadlines(init_messages, grace_s)
        assert len(REQUEST_STARTED_AT) == 1
        assert REQUEST_STARTED_AT[0] < admission < cancellation_times[0] < hard
        assert len(REQUESTS) == 1
        assert RESPONSE_SENT_AT == []
        assert SUMMARY_REQUESTS == []
        root_result = json.loads((session / ".cambium/result.json").read_text())
        assert root_result["status"] == "cancelled"
        assert root_result.get("resumable") is not True
        assert (repo / "target.txt").read_text(encoding="utf-8") == "fixture\n"
        events = read_events(session)
        ended = next(event for event in events if event["kind"] == "session_ended")
        assert ended["payload"]["session_status"] == "cancelled"
        assert not any(event["kind"] == "task_suspended" for event in events)
    finally:
        server.close()


def _assert_allocated_turn_limit(window: dict[str, Any], expected: int | None) -> None:
    if expected is not None:
        assert window["turn_limit"] == expected


@pytest.mark.parametrize(
    ("max_turns", "max_tokens", "pause_reason", "resumed_turn_limit"),
    [(2, 0, "turn_limit", 4), (0, 30, "token_budget", None)],
)
def test_explicit_budget_resume_keeps_window_across_restart_and_reallocates(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    max_turns: int,
    max_tokens: int,
    pause_reason: str,
    resumed_turn_limit: int | None,
) -> None:
    _reset_server()
    server = _FakeOpenAIServer()
    try:
        config_path = _provider_config(tmp_path / "providers.json", server.base_url)
        _set_provider_env(monkeypatch, config_path)
        session = tmp_path / "session"
        repo = session / "repo"
        base = _make_repo(repo)
        task = _task(session, repo, base, config_path)
        task.update(
            context_reuse=True,
            max_turns=max_turns,
            max_tokens=max_tokens,
            max_restarts=1,
            max_wall_s=20.0,
        )
        content = "fixture\n// provider-budget-window\n"
        _enqueue(
            json.dumps(
                {
                    "type": "tool_call",
                    "name": "write_file",
                    "arguments": {"path": "target.txt", "content": content},
                }
            )
        )
        _enqueue(
            json.dumps(
                {"type": "tool_call", "name": "read_batch", "arguments": {"paths": ["notes.txt"]}}
            )
        )
        plan = {"tasks": [task]}
        first = asyncio.run(run_plan(session, plan, context_reuse=True))

        assert first.results[0].status == "suspended", first
        assert first.results[0].suspension_reason == pause_reason
        assert len(REQUESTS) == 2

        def request_turns() -> list[int | None]:
            turns: list[int | None] = []
            with REQUEST_LOCK:
                requests = list(REQUESTS)
            for request in requests:
                turn = None
                for message in reversed(request.get("messages", [])):
                    body = message.get("content") if isinstance(message, dict) else None
                    if isinstance(body, str) and "<cambium-loop-state>" in body:
                        match = re.search(r"\bturn=(\d+)", body)
                        turn = int(match.group(1)) if match else None
                        break
                turns.append(turn)
            return turns

        saved_plan = json.loads((session / "plan.json").read_text())
        assert saved_plan["tasks"][0]["max_turns"] == max_turns
        assert saved_plan["tasks"][0]["max_tokens"] == max_tokens
        checkpoint2 = json.loads(
            (session / ".cambium/checkpoints/worker-provider/turn-002.json").read_text()
        )
        assert checkpoint2["suspension_reason"] == pause_reason
        initial_window_id = checkpoint2["budget_window"]["id"]
        assert checkpoint2["budget_window"]["new_tokens"] == 35
        assert checkpoint2["usage"]["total_tokens"] == 52

        for response in (
            {"type": "tool_call", "name": "read_batch", "arguments": {"paths": ["notes.txt"]}},
            {"type": "tool_call", "name": "read_batch", "arguments": {"paths": ["notes.txt"]}},
            {"type": "tool_call", "name": "read_batch", "arguments": {"paths": ["notes.txt"]}},
            {"type": "finish", "summary": "completed in a new allocation", "objective_met": True},
        ):
            _enqueue(json.dumps(response))

        original_post = _FakeOpenAIHandler.do_POST

        def delay_killed_turn_four(self: _FakeOpenAIHandler) -> None:
            global RESPONSE_DELAY_S
            with REQUEST_LOCK:
                upcoming = len(REQUESTS) + 1
            RESPONSE_DELAY_S = 0.6 if upcoming == 4 else 0.0
            original_post(self)

        monkeypatch.setattr(_FakeOpenAIHandler, "do_POST", delay_killed_turn_four)
        processes: dict[int, Any] = {}
        init_messages: list[dict[str, Any]] = []
        original_admit = _Runtime._admit_generation
        original_init = _Runtime._build_generation_init_message

        async def capture_worker(self: _Runtime, *args: Any, **kwargs: Any) -> Any:
            state = await original_admit(self, *args, **kwargs)
            proc = getattr(state, "proc", None)
            if proc is not None:
                processes[state.generation] = proc
            return state

        def capture_init(self: _Runtime, *args: Any, **kwargs: Any) -> tuple[str, dict[str, Any]]:
            request_id, message = original_init(self, *args, **kwargs)
            init_messages.append(message)
            return request_id, message

        monkeypatch.setattr(_Runtime, "_admit_generation", capture_worker)
        monkeypatch.setattr(_Runtime, "_build_generation_init_message", capture_init)

        async def resume_and_restart() -> Any:
            running = asyncio.create_task(run_plan(session, saved_plan, context_reuse=True))
            request_deadline = time.monotonic() + 3.0
            while time.monotonic() < request_deadline:
                with REQUEST_LOCK:
                    fourth_request_started = len(REQUEST_STARTED_AT) >= 4
                if fourth_request_started:
                    break
                await asyncio.sleep(0.005)
            else:
                running.cancel()
                try:
                    await running
                except asyncio.CancelledError:
                    pass
                raise AssertionError("turn-four provider request did not start")

            worker = processes.get(2)
            assert worker is not None and worker.returncode is None
            checkpoint3 = json.loads(
                (session / ".cambium/checkpoints/worker-provider/turn-003.json").read_text()
            )
            assert checkpoint3["generation"] == 2 and checkpoint3["turn"] == 3
            assert "suspension_reason" not in checkpoint3
            worker.kill()
            return await running

        second = asyncio.run(resume_and_restart())
        assert second.results[0].status == "suspended", second
        assert second.results[0].suspension_reason == pause_reason
        assert len(REQUESTS) == 5  # Killed turn 4 is replayed as turn 4; no turn 5 yet.
        assert request_turns() == [1, 2, 3, 4, 4]
        checkpoint3 = json.loads(
            (session / ".cambium/checkpoints/worker-provider/turn-003.json").read_text()
        )
        checkpoint4 = json.loads(
            (session / ".cambium/checkpoints/worker-provider/turn-004.json").read_text()
        )
        window2 = init_messages[0]["budget_window"]
        window3 = init_messages[1]["budget_window"]
        init_flags = [
            (message["generation"], message["fresh_budget_window"])
            for message in init_messages
        ]
        assert init_flags == [(2, True), (3, False)]
        assert window2["id"] != initial_window_id
        assert window2["id"] == window3["id"]
        assert checkpoint3["budget_window"]["id"] == window2["id"]
        assert checkpoint4["budget_window"]["id"] == window2["id"]
        assert checkpoint4["usage"]["total_tokens"] == 104
        assert (
            checkpoint4["budget_window"]["new_tokens"]
            > checkpoint3["budget_window"]["new_tokens"]
        )
        _assert_allocated_turn_limit(window2, resumed_turn_limit)
        _assert_allocated_turn_limit(window3, resumed_turn_limit)
        assert checkpoint4["suspension_reason"] == pause_reason
        assert checkpoint4["budget_window"]["new_tokens"] == 35
        assert checkpoint4["budget_window"]["previous_prompt_tokens"] == 17

        third = asyncio.run(run_plan(session, saved_plan, context_reuse=True))
        assert third.results[0].status == "succeeded", third
        assert len(REQUESTS) == 6
        assert request_turns() == [1, 2, 3, 4, 4, 5]
        assert len(init_messages) == 3
        assert init_messages[2]["generation"] == 4
        assert init_messages[2]["fresh_budget_window"] is True
        assert init_messages[2]["budget_window"]["id"] != window2["id"]
        _assert_allocated_turn_limit(
            init_messages[2]["budget_window"],
            None if resumed_turn_limit is None else resumed_turn_limit + 2,
        )
        all_events = read_events(session)
        writes = [
            event
            for event in all_events
            if event["kind"] == "tool_finished" and event["payload"].get("tool") == "write_file"
        ]
        assert len(writes) == 1 and writes[0]["payload"]["ok"] is True
        assert (repo / "target.txt").read_text(encoding="utf-8") == content
        final_result = next(
            event
            for event in all_events
            if event["kind"] == "result" and event["payload"].get("status") == "succeeded"
        )
        assert final_result["payload"]["provider_metadata"]["usage"]["total_tokens"] == 130
    finally:
        server.close()


# ---------------------------------------------------------------------------
# Permissions and strict action parsing
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# IPC observability: tool_event / checkpoint / heartbeat
# ---------------------------------------------------------------------------


@pytest.mark.slow
@pytest.mark.parametrize("external_session", [False, True])
def test_worker_read_edit_fenced_finish_streams_shell_to_supervisor_and_tui(
    tmp_path, monkeypatch, external_session
) -> None:
    """Read/edit/verify/finish publishes once; verification output reaches the TUI."""
    _reset_server()
    server = _FakeOpenAIServer()
    try:
        project = tmp_path / "project"
        project.mkdir()
        config_path = _provider_config(project / "providers.json", server.base_url)
        _set_provider_env(monkeypatch, config_path)
        command = [
            sys.executable,
            "-u",
            "-c",
            # Emit each short logical record with one pipe write: progress
            # is advisory and may drop intermediate read chunks.
            "import os\nfor i in range(20): os.write(1, f'delta-{i}\\n'.encode())",
        ]
        _enqueue(
            '{"type":"tool_call","name":"read_batch","arguments":{"paths":["notes.txt"]}}',
            usage={"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
        )
        _enqueue(
            '{"type":"tool_call","name":"edit_file","arguments":'
            '{"path":"target.txt","old_string":"fixture\\n",'
            '"new_string":"fixture\\n// provider-alpha\\n"}}',
            usage={"prompt_tokens": 12, "completion_tokens": 6, "total_tokens": 18},
        )
        _enqueue(
            json.dumps(
                {
                    "type": "tool_call",
                    "name": "run_shell",
                    "arguments": {"cmd": command},
                }
            )
        )
        _enqueue(
            '{"type":"finish","summary":"read target.txt and appended a provider marker",'
            '"objective_met":true}',
            usage={"prompt_tokens": 14, "completion_tokens": 7, "total_tokens": 21},
        )

        session_dir = tmp_path / "session"
        repo = (project if external_session else session_dir) / "repo"
        base = _make_repo(repo)
        task = _task(session_dir, repo, base, config_path)
        assert Path(task["worktree_path"]).is_relative_to(repo.parent) is not external_session
        task["fanout_config"] = {
            **task["fanout_config"],
            "call_budget_s": 10.0,
        }
        task["permissions"] = {"shell": True, "network": False}

        transcript = Transcript()

        class _Tty(io.StringIO):
            def isatty(self) -> bool:
                return True

        stream = _Tty()
        timeline = LinearTimeline(stream)
        with timeline:
            timeline.draw(
                None,
                transcript,
                session_description="session",
                branch_line="branch",
                cumulative_line="usage: calls=0",
                activity_line="⠋ WAITING · thinking… 0s",
                turn_active=True,
            )
            first_frame = stream.getvalue()
            timeline.move_to_input()
            timeline.set_input("", 0)

            def observe(event: dict[str, Any]) -> None:
                transcript.observe_event(event)
                terminal = event["kind"] == "result"
                timeline.draw(
                    None,
                    transcript,
                    session_description="session",
                    branch_line="branch",
                    cumulative_line="usage: calls=0",
                    activity_line="✓ DONE" if terminal else "▸ streaming",
                    turn_active=not terminal,
                    force=terminal,
                )

            result = asyncio.run(
                run_plan(
                    session_dir,
                    {"tasks": [task]},
                    on_event=observe,
                    routing_state_path=str(tmp_path / "routing-state.json"),
                )
            )
            output = stream.getvalue()

        events = read_events(session_dir)
        assert result.exit_code == 0
        assert result.results[0].status == "succeeded"
        assert (
            subprocess.run(
                ["git", "-C", str(repo), "show", "refs/heads/main:target.txt"],
                check=True,
                capture_output=True,
                text=True,
            ).stdout
            == "fixture\n// provider-alpha\n"
        )

        with REQUEST_LOCK:
            assert len(REQUESTS) == 4
            assert all(value == f"Bearer {PROVIDER_SECRET}" for value in REQUEST_AUTHORIZATION)
            assert all(request["model"] == "loopback-model" for request in REQUESTS)

        tool_events = [e for e in events if e["kind"] == "tool_event"]
        assert [e["payload"]["tool"] for e in tool_events] == [
            "read_batch",
            "edit_file",
            "run_shell",
        ]
        assert all(e["payload"]["ok"] is True for e in tool_events)
        assert [e["payload"]["turn"] for e in tool_events] == [1, 2, 3]
        assert all(isinstance(e["payload"]["duration_ms"], int) for e in tool_events)

        checkpoints = [e for e in events if e["kind"] == "checkpoint"]
        assert [e["payload"]["turn"] for e in checkpoints] == [1, 2, 3, 4]
        assert all(e["payload"]["commits_so_far"] == [] for e in checkpoints[:-1])
        final_commits = checkpoints[-1]["payload"]["commits_so_far"]
        assert len(final_commits) == 1
        subprocess.run(
            ["git", "-C", str(repo), "cat-file", "-e", f"{final_commits[0]}^{{commit}}"],
            check=True,
        )
        for checkpoint in checkpoints:
            state_ref = Path(checkpoint["payload"]["state_ref"])
            assert state_ref.exists()
            payload = json.loads(state_ref.read_text(encoding="utf-8"))
            assert payload["schema"] == 2
            assert payload["task_id"] == task["task_id"]
            assert payload["turn"] == checkpoint["payload"]["turn"]
            assert isinstance(payload["transcript"], list)

        result_events = [e for e in events if e["kind"] == "result"]
        assert len(result_events) == 1
        assert result_events[0]["payload"]["terminal_action"] == {
            "type": "finish",
            "objective_met": True,
            "summary_present": True,
            "summary": "read target.txt and appended a provider marker",
        }
        metadata = result_events[0]["payload"]["provider_metadata"]
        assert metadata == {
            "provider": "loopback-provider",
            "model": "loopback-model",
            "usage": {"prompt_tokens": 53, "completion_tokens": 27, "total_tokens": 80},
            "latency_s": metadata["latency_s"],
        }
        assert isinstance(metadata["latency_s"], float)
        assert len([e for e in events if e["kind"] == "merge_committed"]) == 1
        event_text = json.dumps(events)
        assert PROVIDER_SECRET not in event_text
        assert "You are Cambium's autonomous coding agent." not in event_text
        assert "output-sentinel-7x9q" not in event_text

        deltas = [event for event in events if event["kind"] == "tool_output_delta"]
        assert deltas
        assert all(event["payload"]["tool"] == "run_shell" for event in deltas)
        assert all(event["payload"]["stream"] == "stdout" for event in deltas)
        assert all(len(event["payload"]["delta"].encode("utf-8")) <= 2048 for event in deltas)
        # Process output streams while the command runs, as bounded tails,
        # and every delta precedes the terminal result.
        result_event = next(event for event in events if event["kind"] == "result")
        assert all(event["seq"] < result_event["seq"] for event in deltas)
        # Progress is a lossy tail, not a complete transcript. Chunk boundaries
        # need not coincide with line boundaries, and a tail can omit a newline.
        streamed = "".join(event["payload"]["delta"] for event in deltas)
        assert streamed.rstrip("\n").endswith("delta-19")
        # Live output stays in normal scrollback; no fixed frame or operator
        # rail is painted around the timeline.
        assert "┌ Cambium · conversation" not in output
        assert "OPERATOR RAIL" not in output
        assert output.find("delta-") > len(first_frame)
        assert "✓ DONE" in sanitize_terminal_text(output)
    finally:
        server.close()


def _effort_pool() -> list[ProviderConfig]:
    return [
        ProviderConfig(
            name="codex",
            tier=ProviderTier.STRONG,
            base_url="",
            api_key_env="",
            auth=AuthMode.CODEX_CHATGPT,
            protocol=Protocol.CODEX_RESPONSES,
            model="gpt-6-luna",
        ),
        ProviderConfig(
            name="zai",
            tier=ProviderTier.STRONG,
            base_url="http://127.0.0.1:8080/v1",
            api_key_env="KEY",
            model="glm-5.4",
            protocol=Protocol.CHAT_COMPLETIONS,
            reasoning_effort="medium",
        ),
    ]


@pytest.mark.parametrize(
    ("requested", "codex", "chat"),
    [
        ("xhigh", "xhigh", "high"),
        (" XHigh ", "XHigh", "high"),
        ("high", "high", "high"),
        ("low", "low", "low"),
        ("none", "none", "none"),
    ],
)
def test_fanout_reasoning_effort_maps_per_protocol(
    requested: str, codex: str, chat: str
) -> None:
    from cambium.diffundo import _ChatCompletionsTransport, _codex_request_body
    from cambium.worker_config import apply_fanout_reasoning_effort

    pool = _effort_pool()
    applied = apply_fanout_reasoning_effort(
        pool, {"tier": "strong", "model": "glm-5.4", "reasoning_effort": requested}
    )

    assert [provider.name for provider in applied] == ["codex", "zai"]
    assert [provider.reasoning_effort for provider in applied] == [codex, chat]
    assert [provider.reasoning_effort for provider in pool] == [None, "medium"]
    prompt = {"messages": [{"role": "user", "content": "hi"}]}
    assert _codex_request_body(applied[0], prompt)["reasoning"] == {"effort": codex}
    assert _ChatCompletionsTransport._build_body(applied[1], prompt)["reasoning_effort"] == chat


def test_protocol_reasoning_effort_covers_every_protocol() -> None:
    from cambium.worker_config import protocol_reasoning_effort

    assert {protocol: protocol_reasoning_effort(protocol, "xhigh") for protocol in Protocol} == {
        Protocol.CODEX_RESPONSES: "xhigh",
        Protocol.CHAT_COMPLETIONS: "high",
    }
