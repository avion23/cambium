"""Codex native-action fallback provenance and redirect containment on loopback."""

from __future__ import annotations

import asyncio
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any, cast

import pytest

from cambium.diffundo import (
    AllProvidersFailed,
    AuthMode,
    CredentialSource,
    Diffundo,
    HealthState,
    Protocol,
    ProviderConfig,
    ProviderError,
    ProviderOutcome,
    ProviderTier,
)
from cambium.worker import _PROVIDER_TOOLS_CONFIG, _exposed_tool_schemas

# --------------------------------------------------------------------------- #
# Fake codex server (http.server in a thread — no network)
# --------------------------------------------------------------------------- #


class CodexServer:
    """codex ``/responses`` server on an ephemeral loopback port.

    ``behaviors`` is a list of ``(status, body, delay_s[, headers])`` consumed
    in order; the last behavior repeats for any further request. A 200 streams
    ``body`` (the raw SSE text) back; a non-200 returns ``body`` as a JSON
    error payload. Request bodies are recorded.
    """

    def __init__(
        self,
        behaviors: list[tuple[int, object, float] | tuple[int, object, float, dict[str, str]]],
        *,
        host: str = "127.0.0.1",
    ) -> None:
        self.behaviors = list(behaviors)
        self.calls: list[dict[str, Any]] = []
        self._lock = threading.Lock()
        self._httpd = HTTPServer((host, 0), _Handler)
        cast(Any, self._httpd).fake = self
        self._thread = threading.Thread(
            target=self._httpd.serve_forever,
            kwargs={"poll_interval": 0.001},
            daemon=True,
        )
        self._thread.start()
        self.base_url = f"http://{host}:{self._httpd.server_port}"

    def record(self, body: dict[str, Any]) -> int:
        with self._lock:
            self.calls.append(body)
            return len(self.calls) - 1

    def behavior_at(self, index: int) -> tuple[int, object, float, dict[str, str]]:
        behavior = self.behaviors[index] if index < len(self.behaviors) else self.behaviors[-1]
        if len(behavior) == 3:
            status, body, delay = behavior
            return status, body, delay, {}
        status, body, delay, headers = behavior
        return status, body, delay, headers

    def close(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()
        self._thread.join()


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self) -> None:  # noqa: N802 (http.server API)
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b""
        try:
            body = json.loads(raw.decode("utf-8") or "{}")
        except json.JSONDecodeError:
            body = {}
        server = cast(CodexServer, cast(Any, self.server).fake)
        index = server.record(body)
        status, payload, delay, extra_headers = server.behavior_at(index)
        if delay:
            time.sleep(delay)
        if status == 200:
            if isinstance(payload, str):
                encoded = payload.encode("utf-8")
            else:
                encoded = json.dumps(payload).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
        else:
            encoded = json.dumps(payload).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        for name, value in extra_headers.items():
            self.send_header(name, value)
        self.end_headers()
        try:
            self.wfile.write(encoded)
        except OSError:
            pass  # the client timed out and closed first

    def log_message(self, format: str, *args: object) -> None:
        pass


# --------------------------------------------------------------------------- #
# SSE + payload builders
# --------------------------------------------------------------------------- #

CODEX_PATH = "/backend-api/codex/responses"


def _stream(*events: dict[str, Any]) -> str:
    return "".join(f"data: {json.dumps(event)}\n\n" for event in events)


def _delta(text: str) -> dict[str, Any]:
    return {
        "type": "response.output_text.delta",
        "item_id": "it_1",
        "output_index": 0,
        "content_index": 0,
        "delta": text,
    }


def _completed(model: str = "gpt-5.6-luna", text: str = "Hello, world") -> dict[str, Any]:
    return {
        "type": "response.completed",
        "response": {
            "id": "resp_1",
            "object": "response",
            "model": model,
            "output": [
                {
                    "id": "it_1",
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": text}],
                }
            ],
            "usage": {
                "input_tokens": 12,
                "input_tokens_details": {"cached_tokens": 7},
                "output_tokens": 5,
                "output_tokens_details": {"reasoning_tokens": 2},
                "total_tokens": 17,
            },
        },
    }


def _completed_call(
    name: str, arguments: dict[str, Any], model: str = "gpt-5.6-luna"
) -> dict[str, Any]:
    return {
        "type": "response.completed",
        "response": {
            "id": "resp_tool",
            "object": "response",
            "model": model,
            "output": [
                {
                    "id": "fc_1",
                    "type": "function_call",
                    "call_id": "call_1",
                    "name": name,
                    "arguments": json.dumps(arguments),
                }
            ],
            "usage": {
                "input_tokens": 12,
                "input_tokens_details": {"cached_tokens": 0},
                "output_tokens": 5,
                "output_tokens_details": {"reasoning_tokens": 0},
                "total_tokens": 17,
            },
        },
    }


def _ok_stream(model: str = "gpt-5.6-luna", text: str = "Hello, world") -> str:
    return _stream(
        {"type": "response.created", "response": {"id": "resp_1"}},
        {"type": "response.in_progress", "response": {"id": "resp_1"}},
        {"type": "response.output_item.added", "item_id": "it_1", "output_index": 0},
        {
            "type": "response.content_part.added",
            "item_id": "it_1",
            "output_index": 0,
            "content_index": 0,
        },
        _delta(text[: len(text) // 2]),
        _delta(text[len(text) // 2 :]),
        {
            "type": "response.output_text.done",
            "item_id": "it_1",
            "output_index": 0,
            "content_index": 0,
            "text": text,
        },
        {
            "type": "response.content_part.done",
            "item_id": "it_1",
            "output_index": 0,
            "content_index": 0,
        },
        {
            "type": "response.output_item.done",
            "output": [
                {
                    "id": "it_1",
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": text}],
                }
            ],
        },
        _completed(model, text),
    )


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #

CREDENTIAL = CredentialSource(access_token="tok-codex-test", account_id="acct-1")


def _codex_config(
    server: CodexServer | None,
    *,
    name: str = "p_codex",
    model: str = "gpt-5.6-luna",
    reasoning_effort: str | None = "max",
    max_retries: int = 0,
    **overrides: Any,
) -> ProviderConfig:
    return ProviderConfig(
        name=name,
        tier=ProviderTier.FAST,
        base_url="",
        api_key_env="",
        timeout_s=5.0,
        max_retries=max_retries,
        rpm=60,
        enabled=True,
        model=model,
        auth=AuthMode.CODEX_CHATGPT,
        protocol=Protocol.CODEX_RESPONSES,
        reasoning_effort=reasoning_effort,
        **overrides,
    )


def _router(
    server: CodexServer,
    *,
    credential: CredentialSource | None = CREDENTIAL,
    max_retries: int = 0,
    **diffundo_overrides: Any,
) -> Diffundo:
    return Diffundo(
        (_codex_config(server, max_retries=max_retries),),
        credential_source=credential,
        codex_profile={"api_origin": server.base_url, "api_path": CODEX_PATH},
        pause_timeout_s=0.01,
        **diffundo_overrides,
    )


def _provider_error(failure: AllProvidersFailed) -> ProviderError:
    return cast(ProviderError, failure.last_error)


PROMPT = {"messages": [{"role": "user", "content": "hello"}]}


# --------------------------------------------------------------------------- #
# 1. provider response bounds
# --------------------------------------------------------------------------- #


def test_codex_required_native_mismatch_falls_through_with_serving_provenance() -> None:
    server = CodexServer(
        [
            (200, _ok_stream(text="text instead of required call"), 0.0),
            (
                200,
                _stream(
                    _completed_call("finish", {"summary": "fallback served", "objective_met": True})
                ),
                0.0,
            ),
        ]
    )
    bad = _codex_config(server, name="p_bad", supports_native_tools=True)
    good = _codex_config(server, name="p_good", supports_native_tools=True)
    router = Diffundo(
        (bad, good),
        credential_source=CREDENTIAL,
        codex_profile={"api_origin": server.base_url, "api_path": CODEX_PATH},
        pause_timeout_s=0.01,
    )
    prompt = {
        "messages": [{"role": "user", "content": "finish"}],
        "tools": _exposed_tool_schemas(_PROVIDER_TOOLS_CONFIG),
    }
    try:
        result = asyncio.run(router.call(ProviderTier.FAST, prompt))
        assert result.provider == "p_good"
        assert result.model == good.model
        assert result.tool_calls is not None
        assert result.tool_calls[0]["function"]["name"] == "finish"
        assert router.health("p_bad") is HealthState.DISABLED
        assert router.health("p_good") is HealthState.HEALTHY
    finally:
        server.close()


# --------------------------------------------------------------------------- #
# 3. in-stream error events and stream termination
# --------------------------------------------------------------------------- #


# --------------------------------------------------------------------------- #
# 4. HTTP 400 split (codex: CONFIG, not content REFUSAL)
# --------------------------------------------------------------------------- #


# --------------------------------------------------------------------------- #
# 5. fail-closed credential handling + transport guards
# --------------------------------------------------------------------------- #


def test_codex_redirect_fails_closed_and_never_contacts_target() -> None:
    target = CodexServer([(200, _ok_stream(), 0.0)])
    redirector = CodexServer([(302, {}, 0.0, {"Location": f"{target.base_url}{CODEX_PATH}"})])
    router = _router(redirector)
    try:
        with pytest.raises(AllProvidersFailed) as exc:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert exc.value.last_error is not None
        assert _provider_error(exc.value).outcome is ProviderOutcome.AUTH_ERROR
        assert "redirect" in _provider_error(exc.value).message
        assert router.health("p_codex") is HealthState.DISABLED
        assert len(redirector.calls) == 1
        assert target.calls == []  # the bearer never followed the redirect
    finally:
        redirector.close()
        target.close()
