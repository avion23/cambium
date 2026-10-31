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
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any

import pytest
from summary_helpers import _summary_completion

from cambium.supervisor import read_events, run_plan
from cambium.terminal import sanitize_terminal_text
from cambium.tui_screen import LinearTimeline, Transcript

ROOT = Path(__file__).resolve().parents[2]
WORKER = "cambium.worker"
PROVIDER_KEY = "CAMBIUM_PROVIDER_LOOPBACK_PROVIDER_API_KEY"
PROVIDER_SECRET = "loopback-provider-secret"
TASK_TEXT = "Append a single marker line starting with '// provider-' to target.txt."

REQUEST_LOCK = threading.Lock()
REQUESTS: list[dict[str, Any]] = []
REQUEST_AUTHORIZATION: list[str] = []
RESPONSES: list[dict[str, Any]] = []
SUMMARY_REQUESTS: list[dict[str, Any]] = []
RESPONSE_DELAY_S = 0.0

DEFAULT_USAGE = {"prompt_tokens": 17, "completion_tokens": 9, "total_tokens": 26}


def _reset_server() -> None:
    global RESPONSE_DELAY_S
    with REQUEST_LOCK:
        REQUESTS.clear()
        REQUEST_AUTHORIZATION.clear()
        RESPONSES.clear()
        SUMMARY_REQUESTS.clear()
        RESPONSE_DELAY_S = 0.0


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
                response = RESPONSES.pop(0) if RESPONSES else _error_payload()
            else:
                SUMMARY_REQUESTS.append(body)
                response = summary_response
            delay = RESPONSE_DELAY_S
        if delay > 0:
            time.sleep(delay)
        encoded = json.dumps(response).encode("utf-8")
        status = 500 if "error" in response else 200
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(encoded)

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
                        "timeout_s": 2.0,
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


# ---------------------------------------------------------------------------
# Agent-loop happy path through the full supervisor (run_plan)
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Worker limits: turns, tokens, usage, wall budget
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Permissions and strict action parsing
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# IPC observability: tool_event / checkpoint / heartbeat
# ---------------------------------------------------------------------------


@pytest.mark.slow
def test_worker_read_edit_fenced_finish_streams_shell_to_supervisor_and_tui(
    tmp_path, monkeypatch
) -> None:
    """Read/edit/verify/finish publishes once; redacted verification output reaches the TUI."""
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
            "for i in range(20): print(f'delta-{i}', flush=True)",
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
        repo = session_dir / "repo"
        base = _make_repo(repo)
        task = _task(session_dir, repo, base, config_path)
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
            assert payload["schema"] == 1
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
        assert len(deltas) == 1
        assert all(event["payload"]["tool"] == "run_shell" for event in deltas)
        assert all(event["payload"]["stream"] == "stdout" for event in deltas)
        assert all(len(event["payload"]["delta"].encode("utf-8")) <= 2048 for event in deltas)
        # Process fragments are withheld until complete-output redaction: only
        # the bounded final two lines are projected, before the terminal result.
        result_event = next(event for event in events if event["kind"] == "result")
        assert deltas[0]["seq"] < result_event["seq"]
        joined_deltas = "".join(event["payload"]["delta"] for event in deltas)
        assert joined_deltas.splitlines() == ["delta-18", "delta-19"]
        # Live output stays in normal scrollback; no fixed frame or operator
        # rail is painted around the timeline.
        assert "┌ Cambium · conversation" not in output
        assert "OPERATOR RAIL" not in output
        assert output.find("delta-") > len(first_frame)
        assert "✓ DONE" in sanitize_terminal_text(output)
    finally:
        server.close()
