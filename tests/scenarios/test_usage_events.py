"""Durable per-call provider usage events (implementation plan step 3).

One scenario drives a scripted provider session (tool_call read_batch ->
tool_call edit_file -> finish -> failing call) through the real supervisor +
worker subprocess + fake OpenAI server, then replays the session's EventStore:

- every router call persists one redacted ``usage_event`` with provider,
  model, turn, token fields, estimated cost, latency, request-rate status,
  prompt-prefix bytes, and the provider-reported cache-hit flag;
- a 429 with ``Retry-After`` and a reported account-quota owner surfaces both
  on the same-provider retry's event;
- a failed call's event carries the failure reason and omits the fields the
  provider never reported;
- credentials never reach the durable log.
"""

from __future__ import annotations

import asyncio
import copy
import json
import os
import subprocess
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from diffundo_helpers import PROMPT, FakeServer, _config, _ok_payload

from cambium.diffundo import Diffundo, ProviderTier
from cambium.store import EventStore
from cambium.supervisor import _GenerationState, _Runtime, read_events, run_plan
from cambium.worker import (
    AgentConfig,
    _accumulate_usage,
    _emit_usage_event,
    _success_usage_event,
    _usage_total,
)
from scripts.cache_share_report import read_store

ROOT = Path(__file__).resolve().parents[2]
WORKER = "cambium.worker"
PROVIDER_KEY = "CAMBIUM_PROVIDER_USAGE_PROVIDER_API_KEY"
PROVIDER_SECRET = "usage-event-provider-secret"
TASK_TEXT = "Append a single marker line starting with '// usage-' to target.txt."

REQUEST_LOCK = threading.Lock()
REQUESTS: list[dict[str, Any]] = []
REQUEST_AUTHORIZATION: list[str] = []
RESPONSES: list[dict[str, Any]] = []

DEFAULT_USAGE = {"prompt_tokens": 17, "completion_tokens": 9, "total_tokens": 26}
CACHED_USAGE = {
    "prompt_tokens": 17,
    "completion_tokens": 9,
    "total_tokens": 26,
    "prompt_tokens_details": {"cached_tokens": 3},
}


@pytest.mark.parametrize(
    ("field", "invalid"),
    [
        ("cache_read_input_tokens", -1),
        ("cache_creation_input_tokens", float("nan")),
        ("cache_read_input_tokens", float("inf")),
        ("cache_read_input_tokens", True),
        ("cache_creation_input_tokens", "50"),
    ],
)
def test_invalid_split_count_rejects_completion_before_cumulative_charge(field, invalid) -> None:
    usage = {
        "input_tokens": 100,
        "output_tokens": 5,
        "total_tokens": 105,
        "cache_read_input_tokens": 50,
        "cache_creation_input_tokens": 0,
        field: invalid,
    }
    cumulative = {"input_tokens": 17, "output_tokens": 9, "total_tokens": 26}
    before = cumulative.copy()

    assert _usage_total(usage) is None
    assert _accumulate_usage(cumulative, usage) == before
    assert cumulative == before


def _reset_server() -> None:
    with REQUEST_LOCK:
        REQUESTS.clear()
        REQUEST_AUTHORIZATION.clear()
        RESPONSES.clear()


def _enqueue(
    content: str,
    *,
    model: str | None = None,
    usage: dict[str, Any] | None = None,
) -> None:
    completion = {
        "id": "chatcmpl-usage-event",
        "object": "chat.completion",
        "model": model or "usage-model",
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
        RESPONSES.append({"status": 200, "payload": completion, "headers": {}})


def _enqueue_error(
    payload: dict[str, Any],
    *,
    status: int = 500,
    headers: dict[str, str] | None = None,
) -> None:
    with REQUEST_LOCK:
        RESPONSES.append({"status": status, "payload": payload, "headers": headers or {}})


def _rate_limit_error() -> dict[str, Any]:
    return {
        "error": {
            "message": "rate limit exceeded",
            "type": "rate_limit_error",
            "code": "rate_limit_exceeded",
            "rate_limit": {"scope": "account", "quota_owner": "org-acme"},
        }
    }


def _server_error() -> dict[str, Any]:
    return {"error": {"message": "server exploded", "type": "server_error", "code": 500}}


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
        with REQUEST_LOCK:
            REQUESTS.append(body)
            REQUEST_AUTHORIZATION.append(self.headers.get("Authorization", ""))
            response = cast(
                dict[str, Any],
                RESPONSES.pop(0)
                if RESPONSES
                else {
                    "status": 500,
                    "payload": _server_error(),
                    "headers": {},
                },
            )
        encoded = json.dumps(response["payload"]).encode("utf-8")
        self.send_response(response["status"])
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        self.send_header("Connection", "close")
        for name, value in response["headers"].items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(encoded)

    def log_message(self, format: str, *args: object) -> None:
        pass


class _FakeOpenAIServer:
    def __init__(self) -> None:
        self._httpd = HTTPServer(("127.0.0.1", 0), _FakeOpenAIHandler)
        self._thread = threading.Thread(
            target=self._httpd.serve_forever, kwargs={"poll_interval": 0.005}, daemon=True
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
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "usage-event-test"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "usage-event@test"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "gc.auto", "0"], check=True)
    (repo / "target.txt").write_text("fixture\n", encoding="utf-8")
    (repo / "notes.txt").write_text("output-sentinel-9x7q\n", encoding="utf-8")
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
                        "name": "usage-provider",
                        "tier": "fast",
                        "base_url": base_url,
                        "api_key_env": PROVIDER_KEY,
                        "api_key": PROVIDER_SECRET,
                        "timeout_s": 2.0,
                        "max_retries": 1,
                        "rpm": 120,
                        "enabled": True,
                        "model": "usage-model",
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
        "task_id": "usage-events",
        "task": TASK_TEXT,
        "repo": str(repo),
        "worktree_path": str(session_dir / "worker-wt"),
        "branch": "usage-events",
        "worker": WORKER,
        "gate": "test \"$(grep -Ec '^// usage-' target.txt)\" -eq 1",
        "base_commit": base,
        "fanout_config": {
            "tier": "fast",
            "model": "usage-model",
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


@pytest.mark.parametrize(
    ("incoming", "cached", "creation", "expected_share"),
    [(100, 50, 0, 1 / 3), (10, 90, 0, 0.9), (100, 50, None, None)],
    ids=["split-inclusive", "cached-exceeds-uncached", "missing-creation-unknown"],
)
def test_split_cache_evidence_survives_transport_to_durable_report(
    tmp_path: Path,
    incoming: int,
    cached: int,
    creation: int | None,
    expected_share: float | None,
) -> None:
    # These are split counters received on the supported Chat Completions
    # transport, not a claim that Cambium has a native Anthropic transport.
    raw_usage = {
        "input_tokens": incoming,
        "output_tokens": 5,
        "cache_read_input_tokens": cached,
    }
    if creation is not None:
        raw_usage["cache_creation_input_tokens"] = creation
    server = FakeServer([(200, _ok_payload("ok", usage=raw_usage), 0.0)])
    store = EventStore(tmp_path / "events.db")

    class Writer:
        frame = b""

        def write(self, frame: bytes) -> None:
            self.frame = frame

    async def scenario() -> None:
        router = Diffundo((_config("split-provider", server, "UNUSED_TEST", model="m"),))
        result = await router.call(ProviderTier.FAST, PROMPT)
        assert result.usage == {**raw_usage, "cached_tokens": cached}
        # Cache evidence must not synthesize inclusive budget aliases or start
        # charging the read/write counters again in the cumulative snapshot.
        assert _usage_total(result.usage) == incoming + 5
        assert _accumulate_usage({}, result.usage) == {
            "input_tokens": incoming,
            "output_tokens": 5,
            "cached_tokens": cached,
            "total_tokens": incoming + 5,
        }
        writer = Writer()
        config = cast(AgentConfig, SimpleNamespace(task_id="root", generation=1))
        await _emit_usage_event(
            cast(asyncio.StreamWriter, writer), config, _success_usage_event(result, 1)
        )
        runtime = _Runtime(tmp_path, store)
        state = cast(_GenerationState, SimpleNamespace(task_id="root", generation=1, spec={}))
        await runtime._handle_usage_event_message(state, json.loads(writer.frame))

    try:
        asyncio.run(scenario())
    finally:
        store.close()
        server.close()

    rows, stats = read_store(tmp_path / "events.db")
    assert len(rows) == 1, "supervisor must persist the provider-derived usage event"
    share = stats["cached_share"]
    assert share["ratio"] == expected_share
    assert share["known"] == (0 if expected_share is None else 1)
    assert share["inconsistent_rows"] == 0
    assert rows[0]["usage"] == {**raw_usage, "cached_tokens": cached}
    if expected_share is not None:
        assert share["input_tokens"] == incoming + cached + creation
        assert share["cached_tokens"] == cached  # aliases are not summed


@pytest.mark.slow
def test_durable_usage_events_redacted_and_missing_fields_omitted(tmp_path, monkeypatch) -> None:
    _reset_server()
    server = _FakeOpenAIServer()
    try:
        config_path = _provider_config(tmp_path / "providers.json", server.base_url)
        _set_provider_env(monkeypatch, config_path)
        _enqueue('{"type":"tool_call","name":"read_batch","arguments":{"paths":["notes.txt"]}}')
        # turn 2: 429 with Retry-After + reported quota owner, then a same-provider
        # retry succeeds (max_retries=1)
        _enqueue_error(_rate_limit_error(), status=429, headers={"Retry-After": "0"})
        _enqueue(
            '{"type":"tool_call","name":"edit_file","arguments":'
            '{"path":"target.txt","old_string":"fixture\\n",'
            '"new_string":"fixture\\n// usage-1\\n"}}',
            usage=CACHED_USAGE,
        )
        # turn 3: a failing call (retried once) so the failure-reason event is
        # also durable; there is no finish, so the task fails
        _enqueue_error(_server_error())
        _enqueue_error(_server_error())

        session_dir = tmp_path / "session"
        repo = session_dir / "repo"
        base = _make_repo(repo)
        task = _task(session_dir, repo, base, config_path)
        task["max_restarts"] = 0
        result = asyncio.run(
            run_plan(
                session_dir,
                {"tasks": [task]},
                routing_state_path=str(tmp_path / "routing-state.json"),
            )
        )
        events = read_events(session_dir)

        # the failing turn means the task fails, but the events are durable
        assert result.exit_code != 0
        assert result.results[0].status == "failed"
        usage_events = [e for e in events if e["kind"] == "usage_event"]
        assert [e["payload"]["turn"] for e in usage_events] == [1, 2, 3]

        # every call recorded the provider/model/turn/rate-status/prefix evidence
        for event in usage_events:
            payload = event["payload"]
            assert payload["provider"] == "usage-provider"
            assert payload["model"] == "usage-model"
            assert isinstance(payload["request_rate_status"], str)
            assert isinstance(payload["prompt_prefix_bytes"], int)
            assert payload["prompt_prefix_bytes"] > 0
            if "failure_reason" not in payload:
                # completed calls carry cost + latency; failed calls omit them
                assert isinstance(payload["estimated_cost_usd"], float)
                assert payload["estimated_cost_usd"] == 0.0
                assert isinstance(payload["latency_s"], float) and payload["latency_s"] >= 0.0

        # prompt-prefix stability: the leading system message is byte-identical
        # across every turn of the same task
        prefixes = {e["payload"]["prompt_prefix_bytes"] for e in usage_events}
        assert len(prefixes) == 1

        first = usage_events[0]["payload"]
        assert first["usage"] == DEFAULT_USAGE
        assert "provider_cache_hit" not in first  # usage present, no cache evidence
        assert "retry_after_s" not in first
        assert "account_quota_owner" not in first
        assert "failure_reason" not in first

        retried = usage_events[1]["payload"]
        assert retried["retry_after_s"] == 0.0
        assert retried["account_quota_owner"] == "org-acme"
        assert retried["usage"]["cached_tokens"] == 3
        assert retried["provider_cache_hit"] is True  # provider-reported cache hit
        assert "failure_reason" not in retried

        failed = usage_events[2]["payload"]
        assert failed["failure_reason"].startswith("error: HTTP 500")
        assert failed["request_rate_status"] == "cooldown"
        # the failed call never produced usage/cost/latency or cache evidence
        assert "usage" not in failed
        assert "estimated_cost_usd" not in failed
        assert "latency_s" not in failed
        assert "retry_after_s" not in failed
        assert "account_quota_owner" not in failed
        assert "provider_cache_hit" not in failed

        # the 429 was retried on the same provider (no fallback, no weighted routing)
        with REQUEST_LOCK:
            assert len(REQUESTS) == 5
            assert all(value == f"Bearer {PROVIDER_SECRET}" for value in REQUEST_AUTHORIZATION)
            assert all(request["model"] == "usage-model" for request in REQUESTS)

        event_text = json.dumps(events)
        assert PROVIDER_SECRET not in event_text
        assert "You are Cambium's autonomous coding agent." not in event_text
        assert "output-sentinel-9x7q" not in event_text
    finally:
        server.close()
