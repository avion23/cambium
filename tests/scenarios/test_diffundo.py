"""Scenario tests for the Diffundo provider router (src/cambium/diffundo.py).

No mocks, no network: each scenario drives real ``Diffundo.call`` against fake
OpenAI-compatible HTTP servers
(``http.server`` in background threads), following the test-strategy rule of
``asyncio.run()`` inside sync test functions. Scenarios map to the architecture
and cascade-design contracts:

1. cascade fallback across tier providers (500 -> success, provenance).
2. tier filtering + model pinning.
3. circuit breaker: retryable failures -> COOLDOWN skipped; auth error first
   call -> DISABLED (cascade-design §2.4, first-call included).
4. token bucket: rpm=1 -> second call cascades (D8f).
5. all providers exhausted -> pause (bounded) then AllProvidersFailed.
6. prompt guard: volatile timestamp/request_id in the static head rejected,
   static top accepted (D8c).
7. no local cache: the instance has no mutable mapping attribute (D1).
"""

from __future__ import annotations

import asyncio
import http.client
import io
import json
import socket
import sqlite3
import threading
import time
import urllib.error
import urllib.request
from dataclasses import replace
from typing import Any, cast

import pytest
from diffundo_helpers import PROMPT, FakeServer, _config, _error_payload, _ok_payload

from cambium import diffundo as diffundo_module
from cambium.diffundo import (
    AllProvidersFailed,
    CallResult,
    Diffundo,
    HealthState,
    PromptStructureError,
    ProviderConfig,
    ProviderError,
    ProviderOutcome,
    ProviderStatus,
    ProviderTier,
    _codex_usage,
    _provider_cache_hit,
    _RawResponse,
    _read_provider_response,
    prompt_prefix_bytes,
    prompt_prefix_estimate_tokens,
    validate_prompt_structure,
)
from cambium.provider_scheduler import QuotaWindowSpec


def _sse(*events: dict[str, Any]) -> bytes:
    return (
        b"".join(b"data: " + json.dumps(event).encode("utf-8") + b"\n\n" for event in events)
        + b"data: [DONE]\n\n"
    )


def _sse_without_done(*events: dict[str, Any]) -> bytes:
    return b"".join(b"data: " + json.dumps(event).encode("utf-8") + b"\n\n" for event in events)


class _MemorySocket:
    def __init__(self, data: bytes) -> None:
        self._file = io.BytesIO(data)

    def makefile(self, *_args: Any, **_kwargs: Any) -> io.BytesIO:
        return self._file

    def close(self) -> None:
        self._file.close()


def _chunked_response(
    body: bytes,
    *,
    content_type: str,
    complete: bool,
    status: int = 200,
    reason: str = "OK",
) -> http.client.HTTPResponse:
    raw = (
        f"HTTP/1.1 {status} {reason}\r\n".encode("ascii")
        + b"Content-Type: "
        + content_type.encode("ascii")
        + b"\r\nTransfer-Encoding: chunked\r\n\r\n"
        + format(len(body), "x").encode("ascii")
        + b"\r\n"
        + body
        + (b"\r\n0\r\n\r\n" if complete else b"")
    )
    response = http.client.HTTPResponse(_MemorySocket(raw))
    response.begin()
    return response


def _tool_call_payload(tool_calls: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "id": "chatcmpl-tool",
        "object": "chat.completion",
        "model": "m-tool",
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": None, "tool_calls": tool_calls},
                "finish_reason": "tool_calls",
            }
        ],
        "usage": {"prompt_tokens": 2, "completion_tokens": 2},
    }


STATIC_HEAD = {
    "messages": [{"role": "system", "content": "You are a coding assistant.\nBe concise.\n"}]
}


def test_prompt_structure_rejects_timestamp_on_line_five() -> None:
    prompt = {
        "messages": [
            {
                "role": "system",
                "content": "stable 1\nstable 2\nstable 3\nstable 4\n2026-08-12T10:30:00Z",
            }
        ]
    }

    with pytest.raises(PromptStructureError, match=r"line 5: volatile timestamp token"):
        validate_prompt_structure(prompt)


def test_prompt_prefix_token_estimate_uses_utf8_bytes() -> None:
    prompt = {"messages": [{"role": "system", "content": "abcé"}]}
    expected_bytes = len("abcé".encode())

    assert prompt_prefix_bytes(prompt) == expected_bytes
    assert prompt_prefix_estimate_tokens(prompt) == expected_bytes // 4
    assert prompt_prefix_estimate_tokens(PROMPT) is None


@pytest.mark.parametrize("supports_native_tools", [False, True])
def test_selected_provider_controls_native_wire_tools(
    supports_native_tools: bool,
) -> None:
    server = FakeServer([(200, _ok_payload("done"), 0.0)])
    tools = [
        {
            "name": "read_file",
            "description": "Read one file",
            "parameters": {"type": "object", "properties": {}},
        }
    ]
    embedded_schema = json.dumps(tools, sort_keys=True)
    prompt = {
        "messages": [
            {"role": "system", "content": f"Return one JSON action.\n{embedded_schema}"},
            {"role": "user", "content": "read README"},
        ],
        "tools": tools,
        "tool_choice": "auto",
    }
    router = Diffundo(
        (
            _config(
                "p_tools",
                server,
                "K_TOOLS",
                supports_native_tools=supports_native_tools,
            ),
        )
    )
    try:
        asyncio.run(router.call(ProviderTier.FAST, prompt))
        body = server.calls[0]
        if supports_native_tools:
            assert body["messages"] == [
                {"role": "system", "content": "Return one JSON action."},
                {"role": "user", "content": "read README"},
            ]
            assert body["tools"] == [
                {
                    "type": "function",
                    "function": {
                        "name": "read_file",
                        "description": "Read one file",
                        "parameters": {"type": "object", "properties": {}},
                    },
                }
            ]
            assert body["tool_choice"] == "auto"
        else:
            assert body["messages"] == prompt["messages"]
            assert "tools" not in body
            assert "tool_choice" not in body
    finally:
        server.close()


def test_chat_completions_stream_reasoning_output_and_usage_live() -> None:
    stream = _sse(
        {
            "model": "m-stream",
            "choices": [{"index": 0, "delta": {"reasoning_content": "consider"}}],
        },
        {
            "model": "m-stream",
            "choices": [{"index": 0, "delta": {"content": '{"type":"finish",'}}],
        },
        {
            "model": "m-stream",
            "choices": [
                {
                    "index": 0,
                    "delta": {"content": '"summary":"ok","objective_met":true}'},
                    "finish_reason": "stop",
                }
            ],
        },
        {
            "model": "m-stream",
            "choices": [],
            "usage": {
                "prompt_tokens": 10,
                "completion_tokens": 5,
                "total_tokens": 15,
                "prompt_tokens_details": {"cached_tokens": 4},
            },
        },
    )
    server = FakeServer([(200, stream, 0.0, {"Content-Type": "text/event-stream"})])
    router = Diffundo((_config("p_stream", server, "K_STREAM", model="m-stream"),))
    deltas: list[tuple[str, str]] = []
    statuses: list[dict[str, Any]] = []

    def status_callback(event: dict[str, Any]) -> None:
        statuses.append(dict(event))
        if event.get("kind") == "provider_succeeded":
            raise RuntimeError("display failure must not fail a provider call")

    try:
        result = asyncio.run(
            router.call(
                ProviderTier.FAST,
                PROMPT,
                on_delta=lambda phase, text: deltas.append((phase, text)),
                on_status=status_callback,
            )
        )
        assert result.content == '{"type":"finish","summary":"ok","objective_met":true}'
        assert result.usage == {
            "prompt_tokens": 10,
            "completion_tokens": 5,
            "total_tokens": 15,
            "prompt_tokens_details": {"cached_tokens": 4},
            "cached_tokens": 4,
        }
        assert result.provider_cache_hit is True
        assert deltas == [
            ("thinking", "consider"),
            ("streaming", '{"type":"finish",'),
            ("streaming", '"summary":"ok","objective_met":true}'),
        ]
        assert statuses == [
            {"kind": "provider_attempt", "provider": "p_stream", "model": "m-stream"},
            {
                "kind": "provider_succeeded",
                "provider": "p_stream",
                "model": "m-stream",
                "provider_cache_hit": True,
            },
        ]
        assert server.calls[0]["stream"] is True
        assert server.calls[0]["stream_options"] == {"include_usage": True}
    finally:
        server.close()


def test_chat_completions_stream_eof_before_terminal_is_rejected() -> None:
    stream = _sse_without_done(
        {
            "model": "m-partial",
            "choices": [{"index": 0, "delta": {"content": "partial"}}],
        }
    )
    server = FakeServer([(200, stream, 0.0, {"Content-Type": "text/event-stream"})])
    router = Diffundo((_config("p_partial", server, "K_PARTIAL", model="m-partial"),))
    statuses: list[dict[str, Any]] = []
    try:
        with pytest.raises(AllProvidersFailed) as raised:
            asyncio.run(
                router.call(
                    ProviderTier.FAST,
                    PROMPT,
                    on_status=lambda event: statuses.append(dict(event)),
                )
            )
        error = cast(ProviderError, raised.value.last_error)
        assert error.outcome is ProviderOutcome.ERROR
        assert "malformed" in error.message.casefold()
        assert "stream" in error.message.casefold()
        assert router.health("p_partial") is HealthState.COOLDOWN
        assert len(server.calls) == 1
        assert [event["kind"] for event in statuses] == [
            "provider_attempt",
            "provider_failed",
        ]
        assert statuses[-1]["outcome"] == ProviderOutcome.ERROR.value
    finally:
        server.close()


def test_chat_completions_stream_terminal_reason_without_done_succeeds() -> None:
    stream = _sse_without_done(
        {
            "model": "m-terminal-no-done",
            "choices": [{"index": 0, "delta": {"content": "complete"}, "finish_reason": "stop"}],
        }
    )
    server = FakeServer([(200, stream, 0.0, {"Content-Type": "text/event-stream"})])
    router = Diffundo(
        (_config("p_terminal_no_done", server, "K_TERMINAL_NO_DONE", model="m-terminal-no-done"),)
    )
    try:
        result = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert result.content == "complete"
        assert result.provider == "p_terminal_no_done"
    finally:
        server.close()


def test_chat_completions_stream_done_without_terminal_reason_is_rejected() -> None:
    stream = _sse(
        {
            "model": "m-no-reason",
            "choices": [{"index": 0, "delta": {"content": "partial"}}],
        }
    )
    server = FakeServer([(200, stream, 0.0, {"Content-Type": "text/event-stream"})])
    router = Diffundo((_config("p_no_reason", server, "K_NO_REASON", model="m-no-reason"),))
    try:
        with pytest.raises(AllProvidersFailed) as raised:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        error = cast(ProviderError, raised.value.last_error)
        assert error.outcome is ProviderOutcome.ERROR
        assert "finish_reason" in error.message
        assert router.health("p_no_reason") is HealthState.COOLDOWN
    finally:
        server.close()


def test_chat_completions_stream_rejects_data_after_done() -> None:
    stream = _sse(
        {
            "model": "m_late_terminal",
            "choices": [{"index": 0, "delta": {"content": "partial"}}],
        }
    ) + (
        b'data: {"model":"m_late_terminal","choices":[{"index":0,"delta":{},'
        b'"finish_reason":"stop"}]}'
        b"\n\n"
    )
    server = FakeServer([(200, stream, 0.0, {"Content-Type": "text/event-stream"})])
    router = Diffundo(
        (_config("p_late_terminal", server, "K_LATE_TERMINAL", model="m_late_terminal"),)
    )
    try:
        with pytest.raises(AllProvidersFailed) as raised:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        error = cast(ProviderError, raised.value.last_error)
        assert error.outcome is ProviderOutcome.ERROR
        assert "after terminal" in error.message
        assert router.health("p_late_terminal") is HealthState.COOLDOWN
    finally:
        server.close()


def test_chat_completions_stream_rejects_data_after_finish_reason() -> None:
    stream = _sse(
        {
            "model": "m_late_delta",
            "choices": [{"index": 0, "delta": {"content": "first"}, "finish_reason": "stop"}],
        },
        {
            "model": "m_late_delta",
            "choices": [{"index": 0, "delta": {"content": "late"}}],
        },
    )
    server = FakeServer([(200, stream, 0.0, {"Content-Type": "text/event-stream"})])
    router = Diffundo((_config("p_late_delta", server, "K_LATE_DELTA", model="m_late_delta"),))
    try:
        with pytest.raises(AllProvidersFailed) as raised:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        error = cast(ProviderError, raised.value.last_error)
        assert error.outcome is ProviderOutcome.ERROR
        assert "after terminal" in error.message
        assert router.health("p_late_delta") is HealthState.COOLDOWN
    finally:
        server.close()


def test_chat_completions_stream_invalid_event_data_is_rejected() -> None:
    stream = (
        b'data: {"model":"m_invalid_event","choices":[{"index":0,"delta":'
        b'{"content":"partial"}}]}\n\n'
        b"data: {not-json}\n\n"
        b'data: {"model":"m_invalid_event","choices":[{"index":0,"delta":{},'
        b'"finish_reason":"stop"}]}\n\n'
        b"data: [DONE]\n\n"
    )
    server = FakeServer([(200, stream, 0.0, {"Content-Type": "text/event-stream"})])
    router = Diffundo(
        (_config("p_invalid_event", server, "K_INVALID_EVENT", model="m_invalid_event"),)
    )
    try:
        with pytest.raises(AllProvidersFailed) as raised:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        error = cast(ProviderError, raised.value.last_error)
        assert error.outcome is ProviderOutcome.ERROR
        assert "invalid event data" in error.message
        assert router.health("p_invalid_event") is HealthState.COOLDOWN
    finally:
        server.close()


def test_chat_completions_stream_rejects_malformed_tool_call_delta() -> None:
    stream = _sse(
        {
            "model": "m_bad_tool_stream",
            "choices": [
                {
                    "index": 0,
                    "delta": {"tool_calls": ["not-a-tool-call"]},
                    "finish_reason": "tool_calls",
                }
            ],
        }
    )
    server = FakeServer([(200, stream, 0.0, {"Content-Type": "text/event-stream"})])
    router = Diffundo(
        (_config("p_bad_tool_stream", server, "K_BAD_TOOL_STREAM", model="m_bad_tool_stream"),)
    )
    try:
        with pytest.raises(AllProvidersFailed) as raised:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        error = cast(ProviderError, raised.value.last_error)
        assert error.outcome is ProviderOutcome.ERROR
        assert "invalid tool call" in error.message
        assert router.health("p_bad_tool_stream") is HealthState.COOLDOWN
    finally:
        server.close()


def test_chat_completions_stream_with_terminal_reason_succeeds() -> None:
    stream = _sse(
        {
            "model": "m-complete",
            "choices": [{"index": 0, "delta": {"content": "complete"}}],
        },
        {
            "model": "m-complete",
            "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
        },
    )
    server = FakeServer([(200, stream, 0.0, {"Content-Type": "text/event-stream"})])
    router = Diffundo((_config("p_complete", server, "K_COMPLETE", model="m-complete"),))
    try:
        result = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert result.provider == "p_complete"
        assert result.model == "m-complete"
        assert result.content == "complete"
        assert result.tool_calls is None
        assert router.health("p_complete") is HealthState.HEALTHY
    finally:
        server.close()


def test_chat_completions_stream_tool_call_terminal_reason_succeeds() -> None:
    stream = _sse(
        {
            "model": "m-tool-stream",
            "choices": [
                {
                    "index": 0,
                    "delta": {
                        "tool_calls": [
                            {
                                "index": 0,
                                "id": "call_stream",
                                "type": "function",
                                "function": {
                                    "name": "search",
                                    "arguments": '{"query":',
                                },
                            }
                        ]
                    },
                }
            ],
        },
        {
            "model": "m-tool-stream",
            "choices": [
                {
                    "index": 0,
                    "delta": {
                        "tool_calls": [
                            {
                                "index": 0,
                                "function": {"arguments": ' "x"}'},
                            }
                        ]
                    },
                }
            ],
        },
        {
            "model": "m-tool-stream",
            "choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}],
        },
    )
    server = FakeServer([(200, stream, 0.0, {"Content-Type": "text/event-stream"})])
    router = Diffundo((_config("p_tool_stream", server, "K_TOOL_STREAM", model="m-tool-stream"),))
    try:
        result = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert result.provider == "p_tool_stream"
        assert result.content == ""
        assert result.tool_calls is not None
        assert len(result.tool_calls) == 1
        tool_call = result.tool_calls[0]
        assert tool_call["id"] == "call_stream"
        assert tool_call["function"]["name"] == "search"
        assert tool_call["function"]["arguments"] == '{"query": "x"}'
        assert router.health("p_tool_stream") is HealthState.HEALTHY
    finally:
        server.close()


def test_chat_completions_stream_multiple_choice_indexes_are_rejected() -> None:
    stream = _sse(
        {
            "model": "m-multiple",
            "choices": [{"index": 0, "delta": {"content": "first"}}],
        },
        {
            "model": "m-multiple",
            "choices": [{"index": 1, "delta": {"content": "second"}}],
        },
        {
            "model": "m-multiple",
            "choices": [{"index": 1, "delta": {}, "finish_reason": "stop"}],
        },
    )
    server = FakeServer([(200, stream, 0.0, {"Content-Type": "text/event-stream"})])
    router = Diffundo((_config("p_multiple", server, "K_MULTIPLE", model="m-multiple"),))
    try:
        with pytest.raises(AllProvidersFailed) as raised:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        error = cast(ProviderError, raised.value.last_error)
        assert error.outcome is ProviderOutcome.ERROR
        assert "choice" in error.message.casefold()
        assert router.health("p_multiple") is HealthState.COOLDOWN
        assert len(server.calls) == 1
    finally:
        server.close()


def test_chat_completions_stream_multiple_indexless_choices_are_rejected() -> None:
    stream = _sse(
        {
            "model": "m-indexless",
            "choices": [
                {"delta": {"content": "first"}},
                {"delta": {"content": "second"}},
            ],
        }
    )
    server = FakeServer([(200, stream, 0.0, {"Content-Type": "text/event-stream"})])
    router = Diffundo((_config("p_indexless", server, "K_INDEXLESS", model="m-indexless"),))
    try:
        with pytest.raises(AllProvidersFailed) as raised:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        error = cast(ProviderError, raised.value.last_error)
        assert error.outcome is ProviderOutcome.ERROR
        assert "choice" in error.message.casefold()
        assert router.health("p_indexless") is HealthState.COOLDOWN
    finally:
        server.close()


def test_incomplete_json_response_is_typed_and_retried(monkeypatch: pytest.MonkeyPatch) -> None:
    body = json.dumps(_ok_payload("must not be accepted")).encode("utf-8")
    provider = ProviderConfig(
        name="p_incomplete_json",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1",
        api_key_env="",
        api_key="sk-incomplete-json",
        model="m-incomplete-json",
        max_retries=1,
        cooldown_s=60.0,
    )
    router = Diffundo(
        (provider,),
        pause_timeout_s=0.01,
        retry_base_delay_s=0.0,
    )
    attempts = 0

    async def incomplete_post(
        _self: Diffundo,
        current_provider: ProviderConfig,
        _prompt: dict[str, Any],
        *,
        timeout_s: float,
        deadline: float | None,
        on_delta: Any = None,
    ) -> _RawResponse:
        nonlocal attempts
        del timeout_s, deadline, on_delta
        assert current_provider is provider
        attempts += 1
        with _chunked_response(
            body,
            content_type="application/json",
            complete=False,
        ) as response:
            _read_provider_response(response, current_provider.name)
        raise AssertionError("incomplete response should raise before parsing")

    monkeypatch.setattr(Diffundo, "_post_with_deadline", incomplete_post)

    with pytest.raises(AllProvidersFailed) as raised:
        asyncio.run(router.call(ProviderTier.FAST, PROMPT))

    error = cast(ProviderError, raised.value.last_error)
    assert error.outcome is ProviderOutcome.ERROR
    assert isinstance(error.cause, http.client.IncompleteRead)
    assert error.message == "incomplete provider response"
    assert "must not be accepted" not in error.message
    assert attempts == 2
    assert router.health(provider.name) is HealthState.COOLDOWN


def test_truncated_json_http_error_preserves_auth_classification(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    body = b'{"error":{"message":"secret unauthorized details"}}'

    class ErrorOpener:
        calls = 0

        def open(self, *_args: Any, **_kwargs: Any) -> Any:
            self.calls += 1
            response = _chunked_response(
                body,
                content_type="application/json",
                complete=False,
                status=401,
                reason="Unauthorized",
            )
            raise urllib.error.HTTPError(
                "http://127.0.0.1/chat/completions",
                401,
                "Unauthorized",
                {},
                response,
            )

    opener = ErrorOpener()
    monkeypatch.setattr(
        diffundo_module.urllib.request,
        "build_opener",
        lambda *_handlers: opener,
    )
    provider = ProviderConfig(
        name="p_truncated_json_http_error",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1",
        api_key_env="",
        api_key="sk-truncated-json-http-error",
        model="m-truncated-json-http-error",
        max_retries=2,
    )
    router = Diffundo((provider,), pause_timeout_s=0.01)

    async def direct_post(
        _self: Diffundo,
        current_provider: ProviderConfig,
        prompt: dict[str, Any],
        *,
        timeout_s: float,
        deadline: float | None,
        on_delta: Any = None,
    ) -> _RawResponse:
        del deadline, on_delta
        return _self._post_sync(current_provider, prompt, timeout_s)

    monkeypatch.setattr(Diffundo, "_post_with_deadline", direct_post)
    with pytest.raises(AllProvidersFailed) as raised:
        asyncio.run(router.call(ProviderTier.FAST, PROMPT))

    error = cast(ProviderError, raised.value.last_error)
    assert error.outcome is ProviderOutcome.AUTH_ERROR
    assert error.http_status == 401
    assert opener.calls == 1
    assert router.health(provider.name) is HealthState.DISABLED
    assert "secret unauthorized details" not in error.message


# --------------------------------------------------------------------------- #
# 1. cascade fallback
# --------------------------------------------------------------------------- #


def test_cascade_falls_through_500_to_next_provider() -> None:
    bad = FakeServer([(500, _error_payload("boom"), 0.0)])
    good = FakeServer([(200, _ok_payload("from good", model="m-good"), 0.0)])
    router = Diffundo(
        (
            _config("p_bad", bad, "K_BAD"),
            _config("p_good", good, "K_GOOD"),
        )
    )
    statuses: list[dict[str, Any]] = []
    provider_errors: list[ProviderError] = []
    try:
        result = asyncio.run(
            router.call(
                ProviderTier.FAST,
                PROMPT,
                on_status=lambda event: statuses.append(dict(event)),
                on_provider_error=provider_errors.append,
            )
        )
        assert result.provider == "p_good"
        assert result.model == "m-good"
        assert result.content == "from good"
        assert result.tier is ProviderTier.FAST
        assert len(bad.calls) == 1  # 500 -> fall through
        assert len(good.calls) == 1
        assert result.request_rate_status == "available"
        assert result.retry_after_s is None
        assert result.account_quota_owner is None
        assert len(provider_errors) == 1
        assert provider_errors[0].provider == "p_bad"
        assert provider_errors[0].outcome is ProviderOutcome.ERROR
        assert [(event["kind"], event["provider"]) for event in statuses] == [
            ("provider_attempt", "p_bad"),
            ("provider_failed", "p_bad"),
            ("provider_attempt", "p_good"),
            ("provider_succeeded", "p_good"),
        ]
    finally:
        bad.close()
        good.close()


def test_pinned_endpoint_death_falls_back_same_tier_and_records_origin() -> None:
    pinned = FakeServer([(503, _error_payload("Endpoint is unavailable"), 0.0)])
    same_tier = FakeServer([(200, _ok_payload("served by sibling", model="m-sibling"), 0.0)])
    other_tier = FakeServer([(200, _ok_payload("must not be reached", model="m-strong"), 0.0)])
    router = Diffundo(
        (
            _config("p_pinned", pinned, "K_PINNED_DEAD", model="m-pinned"),
            _config("p_sibling", same_tier, "K_SIBLING", model="m-sibling"),
            _config("p_strong", other_tier, "K_STRONG", tier=ProviderTier.STRONG, model="m-strong"),
        ),
        primary_provider="p_pinned",
        pause_timeout_s=0.01,
    )
    try:
        result = asyncio.run(router.call(ProviderTier.FAST, PROMPT, model="m-pinned"))
        assert result.provider == "p_sibling"
        assert result.fell_back_from == "p_pinned"
        assert len(pinned.calls) == 1
        assert len(same_tier.calls) == 1
        assert other_tier.calls == []
    finally:
        pinned.close()
        same_tier.close()
        other_tier.close()


def test_pinned_death_stays_on_sibling_on_next_call() -> None:
    dead = FakeServer(
        [
            (503, _error_payload("Endpoint is unavailable"), 0.0),
            (200, _ok_payload("must not retry dead lane"), 0.0),
        ]
    )
    healthy = FakeServer(
        [
            (200, _ok_payload("first sibling response", model="m-sibling"), 0.0),
            (200, _ok_payload("second sibling response", model="m-sibling"), 0.0),
        ]
    )
    router = Diffundo(
        (
            _config("p_pinned", dead, "K_PINNED_DEATH", model="m-pinned"),
            _config("p_sibling", healthy, "K_HEALTHY_SIBLING", model="m-sibling"),
        ),
        primary_provider="p_pinned",
        pause_timeout_s=0.01,
    )
    try:
        first = asyncio.run(router.call(ProviderTier.FAST, PROMPT, model="m-pinned"))
        second = asyncio.run(router.call(ProviderTier.FAST, PROMPT, model="m-pinned"))

        assert first.provider == "p_sibling"
        assert first.fell_back_from == "p_pinned"
        assert second.provider == "p_sibling"
        assert second.fell_back_from == "p_pinned"
        assert len(dead.calls) == 1
        assert len(healthy.calls) == 2
    finally:
        dead.close()
        healthy.close()


def test_pinned_timeout_falls_back_after_actual_failure() -> None:
    pinned = FakeServer([(200, _ok_payload("late", model="m-pinned"), 0.1)])
    sibling = FakeServer([(200, _ok_payload("served by sibling", model="m-sibling"), 0.0)])
    router = Diffundo(
        (
            _config(
                "p_timeout",
                pinned,
                "K_TIMEOUT_PIN",
                model="m-pinned",
                timeout_s=0.03,
            ),
            _config("p_sibling", sibling, "K_TIMEOUT_SIBLING", model="m-sibling"),
        ),
        primary_provider="p_timeout",
        call_budget_s=1.0,
        pause_timeout_s=0.01,
    )
    try:
        result = asyncio.run(router.call(ProviderTier.FAST, PROMPT, model="m-pinned"))
        assert result.provider == "p_sibling"
        assert result.fell_back_from == "p_timeout"
        assert len(pinned.calls) == 1
        assert len(sibling.calls) == 1
        assert router.health("p_timeout") is HealthState.COOLDOWN
    finally:
        pinned.close()
        sibling.close()


def test_pinned_429_retry_after_does_not_trigger_fallback() -> None:
    limited = FakeServer([(429, _error_payload("busy"), 0.0, {"Retry-After": "60"})])
    sibling = FakeServer([(200, _ok_payload("must not serve", model="m-sibling"), 0.0)])
    router = Diffundo(
        (
            _config("p_limited", limited, "K_LIMITED_PIN", model="m-pinned"),
            _config("p_sibling", sibling, "K_429_SIBLING", model="m-sibling"),
        ),
        primary_provider="p_limited",
        pause_timeout_s=0.01,
    )
    try:
        with pytest.raises(AllProvidersFailed) as raised:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT, model="m-pinned"))
        error = cast(ProviderError, raised.value.last_error)
        assert error.retry_after_s == 60.0
        assert error.is_real_death is False
        assert sibling.calls == []
    finally:
        limited.close()
        sibling.close()


def test_persisted_retry_at_blocks_call_time_pin_until_expiry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = [1_000_000.0]
    monkeypatch.setattr(diffundo_module.time, "time", lambda: now[0])
    pinned = FakeServer([(200, _ok_payload("pinned", model="m-pinned"), 0.0)])
    sibling = FakeServer([(200, _ok_payload("must not serve", model="m-sibling"), 0.0)])
    router = Diffundo(
        (
            _config("p_persisted", pinned, "K_PERSISTED_PIN", model="m-pinned"),
            _config("p_sibling", sibling, "K_PERSISTED_SIBLING", model="m-sibling"),
        ),
        primary_provider="p_persisted",
        debt={"p_persisted": {"retry_at": now[0] + 60.0}},
        pause_timeout_s=0.01,
    )
    try:
        with pytest.raises(AllProvidersFailed) as raised:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT, model="m-pinned"))
        assert raised.value.providers_tried == ()
        assert pinned.calls == []
        assert sibling.calls == []

        now[0] += 61.0
        result = asyncio.run(router.call(ProviderTier.FAST, PROMPT, model="m-pinned"))
        assert result.provider == "p_persisted"
        assert len(pinned.calls) == 1
        assert sibling.calls == []
    finally:
        pinned.close()
        sibling.close()


def test_pinned_endpoint_death_without_alternative_remains_fatal() -> None:
    dead = FakeServer([(503, _error_payload("server_error"), 0.0)])
    router = Diffundo(
        (_config("p_only", dead, "K_ONLY_PIN", model="m-pinned"),),
        primary_provider="p_only",
        pause_timeout_s=0.01,
    )
    try:
        with pytest.raises(AllProvidersFailed) as raised:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT, model="m-pinned"))
        assert raised.value.providers_tried == ("p_only",)
        error = cast(ProviderError, raised.value.last_error)
        assert error.is_real_death is True
    finally:
        dead.close()


def test_leased_provider_death_releases_lease_for_healthy_sibling() -> None:
    incumbent = FakeServer(
        [
            (200, _ok_payload("incumbent", model="m-incumbent"), 0.0),
            (503, _error_payload("endpoint unavailable"), 0.0),
        ]
    )
    sibling = FakeServer([(200, _ok_payload("sibling", model="m-sibling"), 0.0)])
    router = Diffundo(
        (
            _config("p_incumbent", incumbent, "K_LEASE_INCUMBENT", model="m-incumbent"),
            _config("p_sibling", sibling, "K_LEASE_SIBLING", model="m-sibling"),
        ),
        pause_timeout_s=0.01,
    )
    try:
        first = asyncio.run(router.call(ProviderTier.FAST, PROMPT, model="m-incumbent"))
        router.bind_provider(first.provider, first.model, root_task_id="lease-task")
        assert router.provider_lease is not None

        fallback = asyncio.run(router.call(ProviderTier.FAST, PROMPT, model="m-incumbent"))

        assert fallback.provider == "p_sibling"
        assert fallback.fell_back_from == "p_incumbent"
        assert router.provider_lease is None
        assert len(incumbent.calls) == 2
        assert len(sibling.calls) == 1

        # The caller can bind the successful replacement after the old lease
        # was released, preserving stickiness for the next turn.
        router.bind_provider(fallback.provider, fallback.model, root_task_id="lease-task")
        assert router.provider_lease is not None
        assert router.provider_lease.provider == "p_sibling"
    finally:
        incumbent.close()
        sibling.close()


def test_successful_fallback_becomes_timeout_failover_incumbent() -> None:
    # ponytail: margins fit a loaded loopback (attempt ~35ms here).
    original = FakeServer(
        [
            (200, _ok_payload("late original", model="m-original"), 2.0),
            (200, _ok_payload("recovered original", model="m-original"), 0.0),
        ]
    )
    replacement = FakeServer(
        [
            (200, _ok_payload("replacement", model="m-replacement"), 0.0),
            (200, _ok_payload("late replacement", model="m-replacement"), 2.0),
            (200, _ok_payload("recovered replacement", model="m-replacement"), 0.0),
        ]
    )
    final = FakeServer(
        [
            (200, _ok_payload("final", model="m-final"), 0.0),
            (200, _ok_payload("stay final", model="m-final"), 0.0),
        ]
    )
    router = Diffundo(
        (
            _config(
                "p_original",
                original,
                "K_CHAIN_ORIGINAL",
                model="m-original",
                timeout_s=0.5,
                priority=0,
            ),
            _config(
                "p_replacement",
                replacement,
                "K_CHAIN_REPLACEMENT",
                model="m-replacement",
                timeout_s=0.5,
                priority=1,
            ),
            _config("p_final", final, "K_CHAIN_FINAL", model="m-final", priority=2),
        ),
        primary_provider="p_original",
        call_budget_s=1.0,
        pause_timeout_s=0.01,
    )
    try:
        first = asyncio.run(router.call(ProviderTier.FAST, PROMPT, model="m-original"))
        assert first.provider == "p_replacement"
        assert first.fell_back_from == "p_original"
        router.bind_provider(first.provider, first.model, root_task_id="chain-task")

        second = asyncio.run(router.call(ProviderTier.FAST, PROMPT, model="m-original"))
        assert second.provider == "p_final"
        assert second.fell_back_from == "p_replacement"
        router.bind_provider(second.provider, second.model, root_task_id="chain-task")

        router._runtime("p_original").cooldown_until = time.monotonic() - 1.0
        router._runtime("p_replacement").cooldown_until = time.monotonic() - 1.0
        third = asyncio.run(router.call(ProviderTier.FAST, PROMPT, model="m-original"))
        assert third.provider == "p_final"
        assert len(original.calls) == 1
        assert len(replacement.calls) == 2
        assert len(final.calls) == 2
    finally:
        original.close()
        replacement.close()
        final.close()


def test_healthy_incumbent_keeps_lease_sticky() -> None:
    incumbent = FakeServer(
        [
            (200, _ok_payload("first", model="m-incumbent"), 0.0),
            (200, _ok_payload("second", model="m-incumbent"), 0.0),
        ]
    )
    sibling = FakeServer([(200, _ok_payload("must not serve", model="m-sibling"), 0.0)])
    router = Diffundo(
        (
            _config("p_incumbent", incumbent, "K_STICKY_INCUMBENT", model="m-incumbent"),
            _config("p_sibling", sibling, "K_STICKY_SIBLING", model="m-sibling"),
        ),
        primary_provider="p_incumbent",
        pause_timeout_s=0.01,
    )
    try:
        first = asyncio.run(router.call(ProviderTier.FAST, PROMPT, model="m-incumbent"))
        router.bind_provider(first.provider, first.model, root_task_id="sticky-task")
        lease = router.provider_lease

        second = asyncio.run(router.call(ProviderTier.FAST, PROMPT, model="m-incumbent"))

        assert second.provider == "p_incumbent"
        assert router.provider_lease is lease
        assert len(incumbent.calls) == 2
        assert sibling.calls == []
    finally:
        incumbent.close()
        sibling.close()


def test_transient_429_keeps_lease_through_cooldown() -> None:
    incumbent = FakeServer(
        [
            (200, _ok_payload("first", model="m-incumbent"), 0.0),
            (429, _error_payload("busy"), 0.0, {"Retry-After": "60"}),
        ]
    )
    sibling = FakeServer([(200, _ok_payload("must not serve", model="m-sibling"), 0.0)])
    router = Diffundo(
        (
            _config("p_incumbent", incumbent, "K_TRANSIENT_INCUMBENT", model="m-incumbent"),
            _config("p_sibling", sibling, "K_TRANSIENT_SIBLING", model="m-sibling"),
        ),
        primary_provider="p_incumbent",
        pause_timeout_s=0.01,
    )
    try:
        first = asyncio.run(router.call(ProviderTier.FAST, PROMPT, model="m-incumbent"))
        router.bind_provider(first.provider, first.model, root_task_id="transient-task")
        lease = router.provider_lease

        with pytest.raises(AllProvidersFailed) as raised:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT, model="m-incumbent"))

        error = cast(ProviderError, raised.value.last_error)
        assert error.retry_after_s == 60.0
        assert error.is_real_death is False
        assert router.health("p_incumbent") is HealthState.COOLDOWN
        assert router.provider_lease is lease
        assert sibling.calls == []
    finally:
        incumbent.close()
        sibling.close()


def test_terminal_endpoint_death_is_skipped_until_a_new_router() -> None:
    dead = FakeServer(
        [
            (503, _error_payload("endpoint is unavailable"), 0.0),
            (200, _ok_payload("fresh router"), 0.0),
        ]
    )
    healthy = FakeServer([(200, _ok_payload("healthy sibling"), 0.0)])
    providers = (
        _config("p_terminal_dead", dead, "K_TERMINAL_DEAD", model="m"),
        _config("p_terminal_healthy", healthy, "K_TERMINAL_HEALTHY", model="m"),
    )
    router = Diffundo(
        providers,
        primary_provider="p_terminal_dead",
        pause_timeout_s=0.01,
    )
    try:
        first = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert first.provider == "p_terminal_healthy"
        assert router.health("p_terminal_dead") is HealthState.COOLDOWN

        # Once ordinary cooldown has elapsed, terminal-death memory still
        # excludes the dead lane while a healthy sibling can serve.
        router._runtime("p_terminal_dead").cooldown_until = time.monotonic() - 1.0
        second = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert second.provider == "p_terminal_healthy"
        assert len(dead.calls) == 1
        assert len(healthy.calls) == 2

        # The memory is router-local: a new Diffundo instance considers the
        # endpoint again, and the scripted recovery response can win.
        fresh = Diffundo(
            providers,
            primary_provider="p_terminal_dead",
            pause_timeout_s=0.01,
        )
        recovered = asyncio.run(fresh.call(ProviderTier.FAST, PROMPT))
        assert recovered.provider == "p_terminal_dead"
        assert len(dead.calls) == 2
    finally:
        dead.close()
        healthy.close()


# --------------------------------------------------------------------------- #
# 2. tier filtering + model pin
# --------------------------------------------------------------------------- #


def test_tier_filtering_and_model_pin() -> None:
    fast = FakeServer([(200, _ok_payload("fast", model="m1"), 0.0)])
    fast2 = FakeServer([(200, _ok_payload("fast m2", model="m2"), 0.0)])
    strong = FakeServer([(200, _ok_payload("strong", model="m-s"), 0.0)])
    balanced = FakeServer([(200, _ok_payload("balanced", model="m-b"), 0.0)])
    router = Diffundo(
        (
            _config("p_fast", fast, "K_FAST", model="m1"),
            _config("p_fast2", fast2, "K_FAST2", model="m2"),
            _config("p_strong", strong, "K_STRONG", tier=ProviderTier.STRONG, model="m-s"),
            _config("p_bal", balanced, "K_BAL", tier=ProviderTier.BALANCED, model="m-b"),
        ),
        pause_timeout_s=0.01,  # the pin-out exhaustion pause is not this test's signal
    )
    try:
        result = asyncio.run(router.call(ProviderTier.BALANCED, PROMPT))
        assert result.provider == "p_bal"
        assert len(balanced.calls) == 1
        assert len(fast.calls) == 0 and len(strong.calls) == 0

        result = asyncio.run(router.call(ProviderTier.STRONG, PROMPT))
        assert result.provider == "p_strong"
        assert len(strong.calls) == 1 and len(fast.calls) == 0

        # model pin: fast tier + exact model -> only the matching provider runs
        result = asyncio.run(router.call(ProviderTier.FAST, PROMPT, model="m2"))
        assert result.provider == "p_fast2"
        assert len(fast2.calls) == 1
        assert len(fast.calls) == 0

        # pinning a model no tier provider declares -> AllProvidersFailed
        with pytest.raises(AllProvidersFailed):
            asyncio.run(router.call(ProviderTier.FAST, PROMPT, model="nope"))
        assert len(fast.calls) == 0 and len(fast2.calls) == 1
    finally:
        for server in (fast, fast2, strong, balanced):
            server.close()


def test_model_pin_falls_through_to_sibling_when_matching_provider_fails() -> None:
    """An explicitly substitution-enabled sibling may serve after the exact
    model lane fails; substitution is never an implicit fallback."""
    bad = FakeServer([(500, _error_payload("boom"), 0.0)])
    sibling = FakeServer([(200, _ok_payload("sibling served", model="m-other"), 0.0)])
    router = Diffundo(
        (
            _config("p_m2", bad, "K_M2", model="m2"),
            _config(
                "p_other",
                sibling,
                "K_OTHER",
                model="m-other",
                allow_model_substitution=True,
            ),
        ),
        pause_timeout_s=0.01,
    )
    try:
        result = asyncio.run(
            router.call(
                ProviderTier.FAST,
                PROMPT,
                model="m2",
                allow_model_substitution=True,
            )
        )
        assert result.provider == "p_other"
        assert result.model == "m-other"
        assert result.content == "sibling served"
        assert len(bad.calls) == 1  # strict match failed -> fell through
        assert len(sibling.calls) == 1
    finally:
        bad.close()
        sibling.close()


def test_model_pin_does_not_authorize_provider_global_substitution() -> None:
    """A provider opt-in cannot override a task's exact-model pin."""
    bad = FakeServer([(500, _error_payload("boom"), 0.0)])
    sibling = FakeServer([(200, _ok_payload("must not serve", model="m-other"), 0.0)])
    router = Diffundo(
        (
            _config("p_pinned", bad, "K_PINNED", model="m2"),
            _config(
                "p_substitute",
                sibling,
                "K_SUBSTITUTE",
                model="m-other",
                allow_model_substitution=True,
            ),
        ),
        pause_timeout_s=0.01,
    )
    try:
        with pytest.raises(AllProvidersFailed):
            asyncio.run(router.call(ProviderTier.FAST, PROMPT, model="m2"))
        assert len(bad.calls) == 1
        assert sibling.calls == []
    finally:
        bad.close()
        sibling.close()


def test_model_pin_soft_unavailability_does_not_substitute_sibling() -> None:
    bad = FakeServer([(429, _error_payload("busy"), 0.0, {"Retry-After": "60"})])
    sibling = FakeServer([(200, _ok_payload("must not serve", model="m-other"), 0.0)])
    router = Diffundo(
        (
            _config("p_m2", bad, "K_M2_SOFT", model="m2", cooldown_s=60),
            _config(
                "p_other",
                sibling,
                "K_OTHER_SOFT",
                model="m-other",
                allow_model_substitution=True,
            ),
        ),
        pause_timeout_s=0.01,
    )
    try:
        with pytest.raises(AllProvidersFailed) as raised:
            asyncio.run(
                router.call(
                    ProviderTier.FAST,
                    PROMPT,
                    model="m2",
                    allow_model_substitution=True,
                )
            )
        error = cast(ProviderError, raised.value.last_error)
        assert error.outcome is ProviderOutcome.QUOTA
        assert len(bad.calls) == 1
        assert sibling.calls == []

        with pytest.raises(AllProvidersFailed):
            asyncio.run(
                router.call(
                    ProviderTier.FAST,
                    PROMPT,
                    model="m2",
                    allow_model_substitution=True,
                )
            )
        assert len(bad.calls) == 1
        assert sibling.calls == []
    finally:
        bad.close()
        sibling.close()


def test_model_pin_unavailable_at_selection_falls_through_to_sibling() -> None:
    """An explicitly substitution-enabled sibling remains eligible while the
    exact model lane is in cooldown."""
    bad = FakeServer([(500, _error_payload("boom"), 0.0)])
    sibling = FakeServer([(200, _ok_payload("sibling served", model="m-other"), 0.0)])
    router = Diffundo(
        (
            _config("p_m2", bad, "K_M2", model="m2", cooldown_s=60),
            _config(
                "p_other",
                sibling,
                "K_OTHER",
                model="m-other",
                allow_model_substitution=True,
            ),
        ),
        pause_timeout_s=0.01,
    )
    try:
        first = asyncio.run(
            router.call(
                ProviderTier.FAST,
                PROMPT,
                model="m2",
                allow_model_substitution=True,
            )
        )
        assert first.provider == "p_other"
        assert len(bad.calls) == 1
        assert len(sibling.calls) == 1
        # p_m2 is in COOLDOWN; the next selection relaxes straight to the sibling.
        second = asyncio.run(
            router.call(
                ProviderTier.FAST,
                PROMPT,
                model="m2",
                allow_model_substitution=True,
            )
        )
        assert second.provider == "p_other"
        assert len(bad.calls) == 1  # cooldown skipped the strict match
        assert len(sibling.calls) == 2
    finally:
        bad.close()
        sibling.close()


def test_clear_provider_lease_also_clears_sticky_primary() -> None:
    first = FakeServer([(200, _ok_payload("first"), 0.0)])
    second = FakeServer([(200, _ok_payload("second"), 0.0)])
    router = Diffundo(
        (
            _config("p_first", first, "K_LEASE_FIRST", model="m"),
            _config("p_second", second, "K_LEASE_SECOND", model="m"),
        ),
        primary_provider="p_second",
    )
    try:
        bound = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert bound.provider == "p_second"
        router.bind_provider("p_second", "m")
        router.clear_provider_lease()
        assert router.provider_lease is None

        rebound = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert rebound.provider == "p_first"
    finally:
        first.close()
        second.close()


# --------------------------------------------------------------------------- #
# 3. circuit breaker
# --------------------------------------------------------------------------- #


def test_duplicate_half_open_probe_rejection_is_benign() -> None:
    provider = ProviderConfig(
        name="p_probe",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1:1",
        api_key_env="K_PROBE",
        api_key="sk-test-probe",
    )
    router = Diffundo((provider,))
    runtime = router._runtime(provider.name)
    runtime.health = HealthState.HALF_OPEN
    runtime.probe_in_flight = True
    runtime.outcomes.append(True)

    with pytest.raises(ProviderError) as raised:
        asyncio.run(router._quota_wrapped_attempt(provider, PROMPT))

    error = raised.value
    assert error.probe_already_in_flight is True
    assert runtime.health is HealthState.HALF_OPEN
    assert list(runtime.outcomes) == [True]
    # The real probe may recover independently; this rejection must not
    # append a false outcome that would re-cool the recovered provider.
    runtime.probe_in_flight = False
    runtime.health = HealthState.HEALTHY
    assert list(runtime.outcomes) == [True]


def test_successful_attempt_without_deadline_passes_unbounded_transport(monkeypatch) -> None:
    provider = ProviderConfig(
        name="p_no_deadline",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1:1",
        api_key_env="K_NO_DEADLINE",
        api_key="sk-test-no-deadline",
        max_retries=0,
    )
    router = Diffundo((provider,))
    observed_deadlines: list[float | None] = []

    async def successful_post(
        _self: Diffundo,
        current_provider: ProviderConfig,
        _prompt: dict[str, Any],
        *,
        timeout_s: float,
        deadline: float | None,
        on_delta: Any = None,
    ) -> _RawResponse:
        del timeout_s, on_delta
        assert current_provider is provider
        observed_deadlines.append(deadline)
        return _RawResponse(_ok_payload("done"), 0.01)

    monkeypatch.setattr(Diffundo, "_post_with_deadline", successful_post)

    result = asyncio.run(router._quota_wrapped_attempt(provider, PROMPT))

    assert result.content == "done"
    assert observed_deadlines == [None]


def test_breaker_three_failures_put_provider_in_cooldown_and_skip() -> None:
    flaky = FakeServer([(500, _error_payload("intermittent"), 0.0)])
    good = FakeServer([(200, _ok_payload("good"), 0.0)])
    router = Diffundo(
        (
            _config("p_flaky", flaky, "K_FLAKY", max_retries=2, cooldown_s=60.0),
            _config("p_good", good, "K_GOOD"),
        )
    )
    try:
        result = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert result.provider == "p_good"
        # 1 attempt + 2 retries all failed on the wire
        assert len(flaky.calls) == 3
        assert router.health("p_flaky") is HealthState.COOLDOWN

        # second call: the COOLDOWN provider is skipped, no new requests hit it
        result2 = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert result2.provider == "p_good"
        assert len(flaky.calls) == 3  # skipped entirely
        assert len(good.calls) == 2
        assert router.status("p_flaky") is ProviderStatus.COOLDOWN
    finally:
        flaky.close()
        good.close()


def test_breaker_auth_error_first_call_disables() -> None:
    auth = FakeServer([(401, _error_payload("unauthorized"), 0.0)])
    good = FakeServer([(200, _ok_payload("ok"), 0.0)])
    router = Diffundo((_config("p_auth", auth, "K_AUTH"), _config("p_good", good, "K_GOOD")))
    try:
        result = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert result.provider == "p_good"
        assert len(auth.calls) == 1  # auth is non-retryable: no retries
        assert router.health("p_auth") is HealthState.DISABLED
        assert router.status("p_auth") is ProviderStatus.DISABLED

        # DISABLED is terminal for the session: never touched again
        result2 = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert result2.provider == "p_good"
        assert len(auth.calls) == 1
    finally:
        auth.close()
        good.close()


def test_retry_after_beyond_deadline_skips_retry_without_jitter(monkeypatch) -> None:
    server = FakeServer([(429, _error_payload("busy"), 0.0, {"Retry-After": "60"})])
    # Budget must sit comfortably ABOVE one attempt yet BELOW the 60s
    # Retry-After: under xdist load a tight wall budget starves the first
    # attempt itself, which is starvation noise rather than the behavior
    # under test (no retry when the reset lands beyond the budget).
    router = Diffundo(
        (_config("p_retry_long", server, "K_RETRY_LONG", max_retries=1),),
        call_budget_s=30.0,
    )

    async def fail_sleep(delay: float) -> None:
        raise AssertionError("a delay beyond the call budget must not sleep")

    monkeypatch.setattr(asyncio, "sleep", fail_sleep)
    monkeypatch.setattr(Diffundo, "_retry_delay", lambda self, attempt_no: 0.0)
    try:
        with pytest.raises(AllProvidersFailed) as exc:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert len(server.calls) == 1
        failure = cast(AllProvidersFailed, exc.value)
        assert failure.last_error is not None
        last_error = cast(ProviderError, failure.last_error)
        assert last_error.retry_after_s == 60.0
    finally:
        server.close()


def test_retry_after_is_provider_local(monkeypatch) -> None:
    limited = FakeServer([(429, _error_payload("busy"), 0.0, {"Retry-After": "60"})])
    healthy = FakeServer([(200, _ok_payload("healthy"), 0.0)])
    router = Diffundo(
        (
            _config("p_retry_limited", limited, "K_RETRY_LIMITED"),
            _config("p_retry_healthy", healthy, "K_RETRY_HEALTHY"),
        )
    )
    sleeps: list[float] = []

    async def record_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr(asyncio, "sleep", record_sleep)
    try:
        result = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert result.provider == "p_retry_healthy"
        assert sleeps == []
        assert len(limited.calls) == 1 and len(healthy.calls) == 1
    finally:
        limited.close()
        healthy.close()


def test_http_error_redacts_authorization_key_from_provider_error() -> None:
    key = "sk-echoed-in-4xx-body"
    server = FakeServer(
        [
            (
                401,
                _error_payload("invalid credential; see https://body-user:body-pass@example.test"),
                0.0,
            )
        ],
        echo_authorization_in_body=True,
    )
    router = Diffundo(
        (_config("p_echo", server, "K_ECHO", api_key=key),),
        pause_timeout_s=0.01,
    )
    try:
        with pytest.raises(AllProvidersFailed) as exc:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        failure = cast(AllProvidersFailed, exc.value)
        error = failure.last_error
        assert error is not None
        error = cast(ProviderError, error)
        assert error.outcome is ProviderOutcome.AUTH_ERROR
        assert "HTTP 401" in error.message
        assert "test_error" in error.message
        assert "invalid credential" in error.message
        assert "https://[REDACTED]@example.test" in error.message
        assert "body-pass" not in error.message
        assert key not in error.message
        assert key not in str(error)
        assert error.cause is not None
        assert key not in str(error.cause)
        assert error.__cause__ is not None
        assert key not in str(error.__cause__)
        assert key not in str(exc.value)
    finally:
        server.close()

    # the 429 Retry-After error keeps the key private too, and the honored
    # delay rides the terminal failure
    retry_key = "sk-retry-after-private"
    retry_server = FakeServer(
        [(429, _error_payload("invalid credential"), 0.0, {"Retry-After": "1"})],
        echo_authorization_in_body=True,
    )
    retry_router = Diffundo(
        (_config("p_retry_private", retry_server, "K_RETRY_PRIVATE", api_key=retry_key),)
    )
    try:
        with pytest.raises(AllProvidersFailed) as exc:
            asyncio.run(retry_router.call(ProviderTier.FAST, PROMPT))
        failure = cast(AllProvidersFailed, exc.value)
        assert failure.last_error is not None
        error = cast(ProviderError, failure.last_error)
        assert error.retry_after_s == 1.0
        assert retry_key not in str(exc.value)
        assert retry_key not in error.message
    finally:
        retry_server.close()


def test_cloudflare_1010_forbidden_is_error_not_auth_error() -> None:
    blocked = FakeServer(
        [
            (
                403,
                _error_payload(
                    "Cloudflare Error 1010: access denied based on the browser's signature"
                ),
                0.0,
            )
        ]
    )
    router = Diffundo((_config("p_blocked", blocked, "K_BLOCKED"),))
    try:
        with pytest.raises(AllProvidersFailed) as exc:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        failure = cast(AllProvidersFailed, exc.value)
        assert failure.last_error is not None
        error = cast(ProviderError, failure.last_error)
        assert error.outcome is ProviderOutcome.ERROR
        assert router.health("p_blocked") is HealthState.COOLDOWN
        assert router.status("p_blocked") is ProviderStatus.COOLDOWN
        assert "sk-test-K_BLOCKED" not in str(exc.value)
    finally:
        blocked.close()


def test_403_invalid_credential_is_quarantined_until_key_changes() -> None:
    server = FakeServer(
        [
            (403, _error_payload("invalid_api_key: credential revoked"), 0.0),
            (200, _ok_payload("credential recovered"), 0.0),
        ]
    )
    router = Diffundo(
        (_config("p_rotate", server, "K_ROTATE", max_retries=2),),
        pause_timeout_s=0.01,
    )
    try:
        with pytest.raises(AllProvidersFailed) as first:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        error = cast(ProviderError, first.value.last_error)
        assert error.outcome is ProviderOutcome.AUTH_ERROR
        assert len(server.calls) == 1
        assert router.health("p_rotate") is HealthState.DISABLED

        # The same credential remains quarantined, without another request.
        with pytest.raises(AllProvidersFailed):
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert len(server.calls) == 1

        # A rotated credential is a new auth identity and may probe again.
        rotated = replace(router._providers[0], api_key="sk-test-K_ROTATE-rotated")
        router._providers = (rotated,)
        router._runtime("p_rotate").provider = rotated
        result = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert result.content == "credential recovered"
        assert len(server.calls) == 2
        assert router.health("p_rotate") is HealthState.HEALTHY
    finally:
        server.close()


def test_environment_credential_rotation_reopens_auth_quarantine(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    env_name = "K_ROTATE_ENV"
    first_key = "sk-test-K_ROTATE_ENV-first"
    second_key = "sk-test-K_ROTATE_ENV-second"
    monkeypatch.setenv(env_name, first_key)
    provider = ProviderConfig(
        name="p_rotate_env",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1",
        api_key_env=env_name,
        api_key=None,
        model="m-rotate-env",
    )
    router = Diffundo((provider,))

    # Exercise the same auth-quarantine bookkeeping used for an AUTH_ERROR,
    # without opening a socket or making a provider request.
    router._record_disable(provider, auth_quarantine=True)
    runtime = router._runtime(provider.name)
    fingerprint = runtime.auth_quarantine_fingerprint
    assert fingerprint is not None
    assert first_key not in fingerprint
    assert second_key not in fingerprint
    assert router.status(provider.name) is ProviderStatus.DISABLED

    # Diffundo resolves environment credentials at call time. A rotation must
    # release the quarantine while keeping the credential out of stored state.
    monkeypatch.setenv(env_name, second_key)
    assert router.status(provider.name) is ProviderStatus.AVAILABLE
    assert runtime.auth_quarantine_fingerprint is None
    assert router.health(provider.name) is HealthState.UNKNOWN


def test_403_missing_model_entitlement_is_config_error() -> None:
    server = FakeServer(
        [
            (
                403,
                {
                    "error": {
                        "code": "model_not_found",
                        "message": "The configured model is not available to this account",
                    }
                },
                0.0,
            )
        ]
    )
    router = Diffundo(
        (_config("p_model_entitlement", server, "K_MODEL_ENTITLEMENT", max_retries=2),),
        pause_timeout_s=0.01,
    )
    try:
        with pytest.raises(AllProvidersFailed) as raised:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        error = cast(ProviderError, raised.value.last_error)
        assert error.outcome is ProviderOutcome.CONFIG_ERROR
        assert len(server.calls) == 1
        assert router.health("p_model_entitlement") is HealthState.DISABLED
    finally:
        server.close()


def test_403_quota_or_billing_exhaustion_cools_until_reset() -> None:
    server = FakeServer(
        [
            (
                403,
                {
                    "error": {
                        "code": "insufficient_quota",
                        "message": "billing hard limit reached",
                    }
                },
                0.0,
                {"Retry-After": "7"},
            )
        ]
    )
    router = Diffundo(
        (_config("p_billing", server, "K_BILLING", max_retries=0, cooldown_s=1.0),),
        pause_timeout_s=0.01,
    )
    started = time.monotonic()
    try:
        with pytest.raises(AllProvidersFailed) as raised:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        error = cast(ProviderError, raised.value.last_error)
        assert error.outcome is ProviderOutcome.QUOTA
        assert error.retry_after_s == 7.0
        assert error.request_rate_status == "cooldown"
        assert router.health("p_billing") is HealthState.COOLDOWN
        # Retry-After drives the reset; allow scheduler/transport jitter while
        # still proving the provider is cooled for materially more than 1s.
        assert router._runtime("p_billing").cooldown_until >= started + 6.0
    finally:
        server.close()


def test_403_policy_refusal_falls_through_without_health_damage() -> None:
    refusing = FakeServer(
        [
            (
                403,
                _error_payload("content_policy_violation: blocked by safety policy"),
                0.0,
            )
        ]
    )
    good = FakeServer([(200, _ok_payload("safe fallback"), 0.0)])
    router = Diffundo(
        (
            _config("p_policy", refusing, "K_POLICY"),
            _config("p_policy_good", good, "K_POLICY_GOOD"),
        )
    )
    try:
        result = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert result.provider == "p_policy_good"
        assert len(refusing.calls) == 1 and len(good.calls) == 1
        assert router.health("p_policy") is HealthState.UNKNOWN
    finally:
        refusing.close()
        good.close()


def test_403_waf_block_retries_with_bounded_backoff(monkeypatch) -> None:
    blocked = FakeServer(
        [(403, _error_payload("Web Application Firewall blocked automated traffic"), 0.0)]
    )
    router = Diffundo(
        (_config("p_waf", blocked, "K_WAF", max_retries=2),),
        retry_base_delay_s=0.2,
    )
    sleeps: list[float] = []

    async def record_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr(asyncio, "sleep", record_sleep)
    monkeypatch.setattr(Diffundo, "_retry_delay", lambda self, attempt_no: 0.1)
    try:
        with pytest.raises(AllProvidersFailed) as raised:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        error = cast(ProviderError, raised.value.last_error)
        assert error.outcome is ProviderOutcome.ERROR
        assert len(blocked.calls) == 3
        assert sleeps == [0.1, 0.1]
        assert router.health("p_waf") is HealthState.COOLDOWN
    finally:
        blocked.close()


def test_tool_call_response_with_null_content_succeeds() -> None:
    # A normal OpenAI tool-call completion carries content:null plus tool_calls;
    # it is a success, not a "content missing" malformed response. A tool call
    # with non-null text content keeps both the text and the call.
    tool_payload = {
        "id": "chatcmpl-tool",
        "object": "chat.completion",
        "model": "m-tool",
        "choices": [
            {
                "index": 0,
                "message": {
                    "role": "assistant",
                    "content": None,
                    "tool_calls": [
                        {
                            "id": "call_1",
                            "type": "function",
                            "function": {"name": "search", "arguments": '{"query": "x"}'},
                        }
                    ],
                },
                "finish_reason": "tool_calls",
            }
        ],
        "usage": {"prompt_tokens": 2, "completion_tokens": 2},
    }
    text_payload = {
        "id": "chatcmpl-tool2",
        "object": "chat.completion",
        "model": "m-tool2",
        "choices": [
            {
                "index": 0,
                "message": {
                    "role": "assistant",
                    "content": "explaining the call",
                    "tool_calls": [
                        {
                            "id": "call_2",
                            "type": "function",
                            "function": {"name": "f", "arguments": "{}"},
                        }
                    ],
                },
                "finish_reason": "tool_calls",
            }
        ],
        "usage": {"prompt_tokens": 2, "completion_tokens": 2},
    }
    server = FakeServer([(200, tool_payload, 0.0), (200, text_payload, 0.0)])
    router = Diffundo((_config("p_tool", server, "K_TOOL"),))
    try:
        result = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert result.content == ""
        assert result.tool_calls is not None
        assert result.tool_calls[0]["function"]["name"] == "search"
        assert router.health("p_tool") is HealthState.HEALTHY

        result2 = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert result2.content == "explaining the call"
        assert result2.tool_calls is not None
        assert result2.tool_calls[0]["id"] == "call_2"
    finally:
        server.close()


def test_tool_call_response_rejects_malformed_empty_tool_call() -> None:
    # A bare {} tool call has no function name; it must be rejected as a
    # malformed response, not forwarded as a valid-looking (name="") call.
    # A tool call whose function.name is "" is rejected the same way.
    malformed = FakeServer([(200, _tool_call_payload([{}]), 0.0)])
    router = Diffundo((_config("p_mal", malformed, "K_MAL"),))
    try:
        with pytest.raises(AllProvidersFailed) as exc:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        failure = cast(AllProvidersFailed, exc.value)
        assert failure.last_error is not None
        error = cast(ProviderError, failure.last_error)
        assert error.outcome is ProviderOutcome.ERROR
        assert "tool call without a function name" in error.message
        assert router.health("p_mal") is HealthState.COOLDOWN
    finally:
        malformed.close()

    empty = FakeServer(
        [(200, _tool_call_payload([{"function": {"name": "", "arguments": "{}"}}]), 0.0)]
    )
    empty_router = Diffundo((_config("p_empty", empty, "K_EMPTY"),))
    try:
        with pytest.raises(AllProvidersFailed) as exc:
            asyncio.run(empty_router.call(ProviderTier.FAST, PROMPT))
        failure = cast(AllProvidersFailed, exc.value)
        assert failure.last_error is not None
        error = cast(ProviderError, failure.last_error)
        assert error.outcome is ProviderOutcome.ERROR
        assert "tool call without a function name" in error.message
        assert empty_router.health("p_empty") is HealthState.COOLDOWN
    finally:
        empty.close()


def test_tool_call_response_rejects_malformed_arguments_json() -> None:
    # A tool call whose arguments are not a JSON object is a malformed response
    # and must be rejected, never forwarded as a silent args={} call.
    malformed = FakeServer(
        [
            (
                200,
                _tool_call_payload(
                    [
                        {
                            "id": "call_1",
                            "type": "function",
                            "function": {"name": "read_file", "arguments": '{"path":'},
                        }
                    ]
                ),
                0.0,
            )
        ]
    )
    router = Diffundo((_config("p_malargs", malformed, "K_MALARGS"),))
    try:
        with pytest.raises(AllProvidersFailed) as exc:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        failure = cast(AllProvidersFailed, exc.value)
        assert failure.last_error is not None
        error = cast(ProviderError, failure.last_error)
        assert error.outcome is ProviderOutcome.ERROR
        assert "arguments" in error.message
        assert router.health("p_malargs") is HealthState.COOLDOWN
    finally:
        malformed.close()


def test_refusal_like_completion_content_passes_through() -> None:
    content = (
        "```text\n"
        "You are a change-risk triage assistant. Explain when to refuse unsafe "
        "requests; a provider cannot assist with prohibited work.\n"
        "```"
    )
    primary = FakeServer([(200, _ok_payload(content), 0.0)])
    fallback = FakeServer([(200, _ok_payload("fallback must not win"), 0.0)])
    router = Diffundo(
        (
            _config("p_primary", primary, "K_PRIMARY"),
            _config("p_fallback", fallback, "K_FALLBACK"),
        )
    )
    try:
        result = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert result.provider == "p_primary"
        assert result.content == content
        assert router.health("p_primary") is HealthState.HEALTHY
        assert len(primary.calls) == 1 and len(fallback.calls) == 0
    finally:
        primary.close()
        fallback.close()


def test_structural_refusals_raise_refusal_outcome() -> None:
    # Structural refusal signals remain request-level fall-throughs and never
    # mark a provider unhealthy (cascade-design §1.2).
    refusal_field = _ok_payload("provider refusal details")
    refusal_field["choices"][0]["message"]["refusal"] = "safety policy"
    content_filter = _ok_payload("partial output")
    content_filter["choices"][0]["finish_reason"] = "content_filter"
    a = FakeServer([(200, refusal_field, 0.0)])
    b = FakeServer([(200, content_filter, 0.0)])
    router = Diffundo((_config("p_a", a, "K_A"), _config("p_b", b, "K_B")))
    try:
        with pytest.raises(AllProvidersFailed) as exc:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        failure = cast(AllProvidersFailed, exc.value)
        assert failure.last_error is not None
        error = cast(ProviderError, failure.last_error)
        assert error.outcome is ProviderOutcome.REFUSAL
        assert router.health("p_a") is HealthState.UNKNOWN
        assert router.health("p_b") is HealthState.UNKNOWN
    finally:
        a.close()
        b.close()


# --------------------------------------------------------------------------- #
# 4. token bucket
# --------------------------------------------------------------------------- #


def test_token_bucket_rpm_one_second_call_cascades() -> None:
    first = FakeServer([(200, _ok_payload("first"), 0.0)])
    second = FakeServer([(200, _ok_payload("second"), 0.0)])
    router = Diffundo(
        (_config("p_first", first, "K_1", rpm=1), _config("p_second", second, "K_2", rpm=1))
    )
    try:
        result = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert result.provider == "p_first"
        assert len(first.calls) == 1 and len(second.calls) == 0
        assert router.status("p_first") is ProviderStatus.RATE_LIMITED
        # the winning call consumed the last token: the event records it
        assert result.request_rate_status == "rate_limited"

        # first provider's bucket is empty -> skipped, cascade reaches p_second
        result2 = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert result2.provider == "p_second"
        assert len(first.calls) == 1  # not re-dispatched
        assert len(second.calls) == 1
    finally:
        first.close()
        second.close()


# --------------------------------------------------------------------------- #
# 5. all providers exhausted
# --------------------------------------------------------------------------- #


def test_consecutive_all_provider_failures_trip_and_success_resets_cap() -> None:
    server = FakeServer(
        [
            (429, _error_payload("rate limit"), 0.0),
            (429, _error_payload("rate limit"), 0.0),
            (200, _ok_payload("recovered"), 0.0),
            (429, _error_payload("rate limit"), 0.0),
            (429, _error_payload("rate limit"), 0.0),
            (429, _error_payload("rate limit"), 0.0),
            (200, _ok_payload("must not be called"), 0.0),
        ]
    )
    router = Diffundo(
        (_config("flapping", server, "K_FLAPPING", model="m", cooldown_s=0.0),),
        pause_timeout_s=0.0,
    )
    try:
        for _ in range(2):
            with pytest.raises(AllProvidersFailed):
                asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert router._consecutive_all_provider_failures == 2

        recovered = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert recovered.provider == "flapping"
        assert router._consecutive_all_provider_failures == 0

        for _ in range(2):
            with pytest.raises(AllProvidersFailed):
                asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        with pytest.raises(AllProvidersFailed, match="3 consecutive calls"):
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert router._consecutive_all_provider_failures == 3

        with pytest.raises(AllProvidersFailed, match="provider failure circuit is open"):
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert len(server.calls) == 6
    finally:
        server.close()


def test_successful_provider_fallback_does_not_trip_all_failure_cap() -> None:
    bad = FakeServer([(429, _error_payload("rate limit"), 0.0)])
    good = FakeServer([(200, _ok_payload("fallback"), 0.0)])
    router = Diffundo(
        (
            _config("flapping-bad", bad, "K_FLAPPING_BAD", model="m", cooldown_s=0.0),
            _config("flapping-good", good, "K_FLAPPING_GOOD", model="m", cooldown_s=0.0),
        ),
        pause_timeout_s=0.0,
    )
    try:
        result = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert result.provider == "flapping-good"
        assert router._consecutive_all_provider_failures == 0
    finally:
        bad.close()
        good.close()


@pytest.mark.slow  # cooldown recovery wait; asserts elapsed >= 0.5
def test_exhaustion_pause_wakes_when_provider_recovers() -> None:
    # D8f recovery monitor: after the provider's cooldown elapses mid-pause, the
    # monitor wakes dispatch, the call probes, and the provider heals.
    server = FakeServer([(500, _error_payload("boom"), 0.0), (200, _ok_payload("rec"), 0.0)])
    router = Diffundo(
        (_config("p", server, "K_REC", cooldown_s=1.0),),
        pause_timeout_s=2.0,
    )
    try:
        with pytest.raises(AllProvidersFailed):
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert router.health("p") is HealthState.COOLDOWN

        start = time.monotonic()
        result = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        # the pause actually waited for the cooldown to lapse, then probed
        assert time.monotonic() - start >= 0.5
        assert result.provider == "p"
        assert result.content == "rec"
        assert router.health("p") is HealthState.HEALTHY  # probe success healed it
        assert len(server.calls) == 2
    finally:
        server.close()


@pytest.mark.slow  # 0.5s blocking-pause wait; asserts elapsed >= 0.4
def test_outage_pause_actually_blocks_not_busy_spins(monkeypatch) -> None:
    # D8f: a tier outage must BLOCK on the pause event, not spin the candidate
    # loop. The reviewer measured ~26k pause iterations in 0.6s before the fix;
    # a blocked call must keep the loop iteration count low.
    down = FakeServer([(500, _error_payload("down"), 0.0)])
    ok = FakeServer([(200, _ok_payload("ok"), 0.0)])
    router = Diffundo(
        (
            _config("p_down", down, "K_DOWN", rpm=1, cooldown_s=60.0),
            _config("p_ok", ok, "K_OK", rpm=1),
        ),
        pause_timeout_s=0.5,
    )
    try:
        # consume both buckets so the next call finds an empty tier
        result = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert result.provider == "p_ok"

        calls = {"n": 0}
        original = Diffundo._pause_for

        async def counting(self, tier, max_wait):
            calls["n"] += 1
            return await original(self, tier, max_wait)

        monkeypatch.setattr(Diffundo, "_pause_for", counting)
        start = time.monotonic()
        with pytest.raises(AllProvidersFailed):
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        elapsed = time.monotonic() - start
        # the 500ms pause actually blocked on the event ...
        assert elapsed >= 0.4
        # ... a bounded pause on exhaustion, not a hang ...
        assert elapsed < 5.0
        # ... instead of spinning the loop thousands of times
        assert calls["n"] < 100
        # nothing was re-dispatched during the pause
        assert len(down.calls) == 1 and len(ok.calls) == 1
    finally:
        down.close()
        ok.close()


# --------------------------------------------------------------------------- #
# 5b. wall-clock budget (cascade-design §2.2)
# --------------------------------------------------------------------------- #


def test_provider_timeout_bounds_threaded_attempt_and_falls_back(monkeypatch) -> None:
    """One tarpitted provider cannot consume the healthy sibling's call budget."""
    slow = ProviderConfig(
        name="p_attempt_slow",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1:1",
        api_key_env="K_ATTEMPT_SLOW",
        api_key="sk-test-attempt-slow",
        timeout_s=0.05,
        max_retries=0,
    )
    fast = ProviderConfig(
        name="p_attempt_fast",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1:1",
        api_key_env="K_ATTEMPT_FAST",
        api_key="sk-test-attempt-fast",
        timeout_s=0.3,
        max_retries=0,
    )
    router = Diffundo((slow, fast), call_budget_s=0.4, pause_timeout_s=0.01)
    release = threading.Event()
    finished = threading.Event()

    def post_sync(self, provider, prompt, timeout_s):
        if provider.name == slow.name:
            release.wait(timeout=1.0)
            finished.set()
            return _RawResponse(_ok_payload("late"), 0.3)
        return _RawResponse(_ok_payload("healthy"), 0.01)

    monkeypatch.setattr(Diffundo, "_post_sync", post_sync)

    async def scenario() -> None:
        start = time.monotonic()
        result = await router.call(ProviderTier.FAST, PROMPT)
        assert time.monotonic() - start < 0.25
        assert result.provider == fast.name
        assert result.content == "healthy"
        assert router.health(slow.name) is HealthState.COOLDOWN
        release.set()
        assert await asyncio.to_thread(finished.wait, 1.0)

    asyncio.run(scenario())


def test_call_budget_outer_deadline_bounds_threaded_post(monkeypatch) -> None:
    """A blocking socket read cannot extend the async call past its budget."""
    provider = ProviderConfig(
        name="p_threaded_slow",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1:1",
        api_key_env="K_THREADED_SLOW",
        api_key="sk-test-threaded-slow",
        timeout_s=5.0,
        max_retries=0,
    )
    router = Diffundo((provider,), call_budget_s=0.05, pause_timeout_s=0.01)
    release = threading.Event()
    finished = threading.Event()

    def slow_post_sync(self, provider, prompt, timeout_s):
        release.wait(timeout=1.0)
        finished.set()
        return _RawResponse(_ok_payload("late"), 0.3)

    monkeypatch.setattr(Diffundo, "_post_sync", slow_post_sync)

    async def scenario() -> None:
        start = time.monotonic()
        with pytest.raises(AllProvidersFailed) as raised:
            await router.call(ProviderTier.FAST, PROMPT)
        elapsed = time.monotonic() - start
        assert elapsed < 0.15
        failure = raised.value
        assert failure.last_error is not None
        error = cast(ProviderError, failure.last_error)
        assert error.outcome is ProviderOutcome.TIMEOUT
        assert error.budget_exhausted is True
        # Release the deliberately orphaned executor work, then wait for it so
        # the regression test also checks its cleanup callback.
        release.set()
        assert await asyncio.to_thread(finished.wait, 1.0)

    asyncio.run(scenario())


def test_budget_expiry_after_provider_error_preserves_retry_status(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    provider = ProviderConfig(
        name="p_budget_retry_after",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1:1",
        api_key_env="K_BUDGET_RETRY_AFTER",
        api_key="sk-test-budget-retry-after",
        max_retries=1,
        cooldown_s=60.0,
    )
    router = Diffundo((provider,), pause_timeout_s=0.01)
    remaining = iter((60.0, 60.0, -1.0))

    async def failing_post(
        _self: Diffundo,
        _provider: ProviderConfig,
        _prompt: dict[str, Any],
        *,
        timeout_s: float,
        deadline: float | None,
        on_delta: Any = None,
    ) -> _RawResponse:
        del timeout_s, deadline, on_delta
        raise ProviderError(
            provider.name,
            ProviderOutcome.ERROR,
            "HTTP 503 unavailable",
            retry_after_s=30.0,
            http_status=503,
        )

    async def no_sleep(_delay: float) -> None:
        return None

    monkeypatch.setattr(Diffundo, "_post_with_deadline", failing_post)
    monkeypatch.setattr(router, "_remaining", lambda _deadline: next(remaining))
    monkeypatch.setattr(diffundo_module.asyncio, "sleep", no_sleep)

    with pytest.raises(ProviderError) as raised:
        asyncio.run(router._quota_wrapped_attempt(provider, PROMPT, deadline=123.0))

    error = raised.value
    assert error.budget_exhausted is True
    assert error.retry_after_s == 30.0
    assert error.request_rate_status == ProviderStatus.COOLDOWN.value
    assert router.health(provider.name) is HealthState.COOLDOWN


def test_cancelled_post_consumes_late_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    provider = ProviderConfig(
        name="p_cancelled_post",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1:1",
        api_key_env="K_CANCELLED_POST",
        api_key="sk-test-cancelled-post",
        timeout_s=1.0,
        max_retries=0,
    )
    router = Diffundo((provider,), pause_timeout_s=0.01)

    async def scenario() -> None:
        started = asyncio.Event()
        release = asyncio.Event()
        consumed = asyncio.Event()
        original_consumer = Diffundo._consume_post_task

        async def delayed_post(
            _self: Diffundo,
            _provider: ProviderConfig,
            _prompt: dict[str, Any],
            *,
            timeout_s: float,
            on_delta: Any = None,
        ) -> _RawResponse:
            del timeout_s, on_delta
            started.set()
            await release.wait()
            raise RuntimeError("late transport failure")

        def consume(task: asyncio.Task[Any]) -> None:
            original_consumer(task)
            consumed.set()

        monkeypatch.setattr(Diffundo, "_post", delayed_post)
        monkeypatch.setattr(Diffundo, "_consume_post_task", staticmethod(consume))
        operation = asyncio.create_task(
            router._post_with_deadline(
                provider,
                PROMPT,
                timeout_s=1.0,
                deadline=time.monotonic() + 1.0,
            )
        )
        await started.wait()
        operation.cancel()
        with pytest.raises(asyncio.CancelledError):
            await operation
        release.set()
        await asyncio.wait_for(consumed.wait(), timeout=1.0)

    asyncio.run(scenario())


@pytest.mark.parametrize("total", [float("nan"), float("inf")])
def test_nonfinite_usage_total_does_not_leak_quota_reservation(tmp_path, monkeypatch, total):
    quota_db = tmp_path / "quota.db"
    monkeypatch.setenv("CAMBIUM_QUOTA_DB", str(quota_db))
    payload = _ok_payload("done")
    payload["usage"] = {"prompt_tokens": 2, "completion_tokens": 3, "total_tokens": total}
    server = FakeServer([(200, payload, 0.0)])
    provider = replace(
        _config("p", server, "K_QUOTA"),
        quota_windows=(QuotaWindowSpec("tokens", 3600, token_allowance=100_000),),
    )
    try:
        result = asyncio.run(Diffundo((provider,)).call(ProviderTier.FAST, PROMPT))
        assert result.content == "done"
        assert result.quota_windows[0]["used_tokens"] > 0
        with sqlite3.connect(quota_db) as connection:
            assert connection.execute("SELECT reconciled FROM quota_reservations").fetchall() == [
                (1,)
            ]
    finally:
        server.close()


def test_late_quota_reconciliation_withholds_provider_success(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    provider = ProviderConfig(
        name="p_late_reconcile",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1:1",
        api_key_env="K_LATE_RECONCILE",
        api_key="sk-test-late-reconcile",
        model="m-late",
        max_retries=0,
        quota_windows=(QuotaWindowSpec("tokens", 60, token_allowance=100_000),),
    )
    router = Diffundo((provider,), call_budget_s=0.03, pause_timeout_s=0.0)

    class _Ledger:
        reconciled: int | None = None

        def reserve(self, *_args: Any, **_kwargs: Any) -> Any:
            return object()

        def reconcile(self, _reservation: Any, _windows: Any, actual: int) -> None:
            time.sleep(0.06)
            self.reconciled = actual

        def snapshots(self, *_args: Any, **_kwargs: Any) -> tuple[Any, ...]:
            return ()

    ledger = _Ledger()
    router._quota_ledger = cast(Any, ledger)

    async def successful_attempt(
        _self: Diffundo,
        _provider: ProviderConfig,
        _prompt: dict[str, Any],
        *,
        deadline: float | None = None,
        on_delta: Any = None,
    ) -> CallResult:
        del deadline, on_delta
        return CallResult(
            provider=_provider.name,
            model=_provider.model,
            tier=_provider.tier,
            content="provider-success",
            latency_s=0.0,
            usage={"total_tokens": 7},
        )

    monkeypatch.setattr(Diffundo, "_quota_wrapped_attempt", successful_attempt)
    started = time.monotonic()
    with pytest.raises(AllProvidersFailed) as raised:
        asyncio.run(router.call(ProviderTier.FAST, PROMPT))
    elapsed = time.monotonic() - started

    assert elapsed >= 0.05
    assert ledger.reconciled == 7
    error = cast(ProviderError, raised.value.last_error)
    assert error.outcome is ProviderOutcome.TIMEOUT
    assert error.budget_exhausted is True


def test_quota_reconciliation_finishes_before_cancellation_surfaces(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    provider = ProviderConfig(
        name="p_cancel_reconcile",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1:1",
        api_key_env="K_CANCEL_RECONCILE",
        api_key="sk-test-cancel-reconcile",
        model="m-cancel",
        max_retries=0,
        quota_windows=(QuotaWindowSpec("tokens", 60, token_allowance=100_000),),
    )
    router = Diffundo((provider,), call_budget_s=1.0, pause_timeout_s=0.0)
    reconcile_started = threading.Event()
    release = threading.Event()
    reconciled = threading.Event()

    class _Ledger:
        def reserve(self, *_args: Any, **_kwargs: Any) -> Any:
            return object()

        def reconcile(self, _reservation: Any, _windows: Any, _actual: int) -> None:
            reconcile_started.set()
            release.wait(timeout=1.0)
            reconciled.set()

        def snapshots(self, *_args: Any, **_kwargs: Any) -> tuple[Any, ...]:
            return ()

    router._quota_ledger = cast(Any, _Ledger())

    async def successful_attempt(
        _self: Diffundo,
        _provider: ProviderConfig,
        _prompt: dict[str, Any],
        *,
        deadline: float | None = None,
        on_delta: Any = None,
    ) -> CallResult:
        del deadline, on_delta
        return CallResult(
            provider=_provider.name,
            model=_provider.model,
            tier=_provider.tier,
            content="provider-success",
            latency_s=0.0,
            usage={"total_tokens": 5},
        )

    monkeypatch.setattr(Diffundo, "_quota_wrapped_attempt", successful_attempt)

    async def scenario() -> None:
        task = asyncio.create_task(router.call(ProviderTier.FAST, PROMPT))
        assert await asyncio.to_thread(reconcile_started.wait, 1.0)
        task.cancel()
        await asyncio.sleep(0.02)
        assert not task.done()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert reconciled.is_set()

    asyncio.run(scenario())


def test_max_call_budget_cap_does_not_extend_configured_budget(monkeypatch) -> None:
    provider = ProviderConfig(
        name="p_budget_cap",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1:1",
        api_key_env="K_BUDGET_CAP",
        api_key="sk-test-budget-cap",
        model="budget-model",
    )
    router = Diffundo((provider,), call_budget_s=0.2, pause_timeout_s=0.0)
    observed: list[float] = []
    monkeypatch.setattr(diffundo_module.time, "monotonic", lambda: 100.0)

    async def capture_attempt(
        _self: Diffundo,
        _provider: ProviderConfig,
        _prompt: dict[str, Any],
        *,
        deadline: float | None = None,
        on_delta: Any = None,
    ) -> CallResult:
        del on_delta
        assert deadline is not None
        observed.append(deadline - time.monotonic())
        return CallResult(
            provider=_provider.name,
            model=_provider.model,
            tier=_provider.tier,
            content="ok",
            latency_s=0.0,
            usage={"total_tokens": 1},
        )

    monkeypatch.setattr(Diffundo, "_attempt", capture_attempt)
    result = asyncio.run(router.call(ProviderTier.FAST, PROMPT, max_call_budget_s=1.0))

    assert result.content == "ok"
    assert len(observed) == 1
    # A cap above the configured logical budget must not extend that budget.
    assert observed == [pytest.approx(0.2)]


def test_summary_call_keeps_headroom_and_honors_wall_cap(monkeypatch) -> None:
    provider = ProviderConfig(
        name="p_summary_budget",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1:1",
        api_key_env="K_SUMMARY_BUDGET",
        api_key="sk-test-summary-budget",
        model="summary-model",
    )
    router = Diffundo(
        (provider,),
        call_budget_s=0.05,
        summary_call_budget_s=0.2,
        pause_timeout_s=0.0,
    )
    observed: list[float] = []
    monkeypatch.setattr(diffundo_module.time, "monotonic", lambda: 100.0)

    async def capture_attempt(
        _self: Diffundo,
        _provider: ProviderConfig,
        _prompt: dict[str, Any],
        *,
        deadline: float | None = None,
        on_delta: Any = None,
    ) -> CallResult:
        del on_delta
        assert deadline is not None
        observed.append(deadline - time.monotonic())
        return CallResult(
            provider=_provider.name,
            model=_provider.model,
            tier=_provider.tier,
            content="ok",
            latency_s=0.0,
            usage={"total_tokens": 1},
        )

    monkeypatch.setattr(Diffundo, "_attempt", capture_attempt)
    asyncio.run(router.summary_call(ProviderTier.FAST, PROMPT, max_call_budget_s=1.0))
    asyncio.run(router.summary_call(ProviderTier.FAST, PROMPT, max_call_budget_s=0.07))

    assert len(observed) == 2
    # Summary calls retain their configured headroom when the cap permits it.
    assert observed[0] == pytest.approx(0.2)
    # A short worker-wall cap bounds the larger summary budget.
    assert observed[1] == pytest.approx(0.07)


def test_summary_router_does_not_copy_stale_probe_guard() -> None:
    provider = ProviderConfig(
        name="summary-probe-provider",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1:1",
        api_key_env="K_SUMMARY_PROBE",
        api_key="sk-test-summary-probe",
        model="summary-model",
    )
    router = Diffundo((provider,), pause_timeout_s=0.0)
    live_runtime = router._runtime(provider.name)
    live_runtime.health = HealthState.HALF_OPEN
    live_runtime.probe_in_flight = True

    summary = router._summary_router()
    live_runtime.probe_in_flight = False

    assert summary._runtime(provider.name).probe_in_flight is False
    assert summary._candidates(ProviderTier.FAST, None) == [provider]


def test_summary_fallback_does_not_rebind_coding_provider(monkeypatch) -> None:
    primary = ProviderConfig(
        name="summary-primary",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1:1",
        api_key_env="K_SUMMARY_PRIMARY",
        api_key="sk-test-summary-primary",
        model="primary-model",
    )
    sibling = ProviderConfig(
        name="summary-sibling",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1:2",
        api_key_env="K_SUMMARY_SIBLING",
        api_key="sk-test-summary-sibling",
        model="sibling-model",
        allow_model_substitution=True,
    )
    router = Diffundo(
        (primary, sibling),
        primary_provider=primary.name,
        pause_timeout_s=0.0,
    )
    attempts: list[str] = []

    async def scripted_attempt(
        _self: Diffundo,
        provider: ProviderConfig,
        _prompt: dict[str, Any],
        *,
        deadline: float | None = None,
        on_delta: Any = None,
    ) -> CallResult:
        del deadline, on_delta
        attempts.append(provider.name)
        if provider.name == primary.name and attempts.count(primary.name) == 2:
            _self._record_failure(provider)
            raise ProviderError(
                provider.name,
                ProviderOutcome.ERROR,
                "connection refused",
                ConnectionRefusedError("summary endpoint unavailable"),
            )
        _self._record_success(provider)
        return CallResult(
            provider=provider.name,
            model=provider.model,
            tier=provider.tier,
            content="ok",
            latency_s=0.0,
            usage={"total_tokens": 1},
        )

    monkeypatch.setattr(Diffundo, "_attempt", scripted_attempt)

    async def scenario() -> None:
        first = await router.call(ProviderTier.FAST, PROMPT, model=primary.model)
        router.bind_provider(first.provider, first.model)
        summary = await router.summary_call(
            ProviderTier.FAST,
            PROMPT,
            model=primary.model,
            allow_model_substitution=True,
        )
        assert summary.provider == sibling.name
        assert summary.fell_back_from == primary.name
        assert router.provider_lease is not None
        assert router.provider_lease.provider == primary.name
        assert router.provider_lease.model == primary.model
        assert router.health(primary.name) is HealthState.HEALTHY
        later = await router.call(ProviderTier.FAST, PROMPT, model=primary.model)
        assert later.provider == primary.name

    asyncio.run(scenario())
    assert attempts == [primary.name, primary.name, sibling.name, primary.name]


def test_summary_auth_quarantine_does_not_move_coding_ownership(monkeypatch) -> None:
    primary = ProviderConfig(
        name="summary-auth-primary",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1:1",
        api_key_env="K_SUMMARY_AUTH_PRIMARY",
        api_key="sk-test-summary-auth-primary",
        model="primary-model",
    )
    sibling = ProviderConfig(
        name="summary-auth-sibling",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1:2",
        api_key_env="K_SUMMARY_AUTH_SIBLING",
        api_key="sk-test-summary-auth-sibling",
        model="sibling-model",
        allow_model_substitution=True,
    )
    router = Diffundo(
        (primary, sibling),
        primary_provider=primary.name,
        pause_timeout_s=0.0,
    )
    attempts: list[str] = []
    errors: list[ProviderError] = []

    async def scripted_post(
        _self: Diffundo,
        provider: ProviderConfig,
        _prompt: dict[str, Any],
        *,
        timeout_s: float,
        deadline: float | None,
        on_delta: Any = None,
    ) -> _RawResponse:
        del timeout_s, deadline, on_delta
        attempts.append(provider.name)
        if provider.name == primary.name and attempts.count(primary.name) == 2:
            raise ProviderError(
                provider.name,
                ProviderOutcome.AUTH_ERROR,
                "HTTP 401 invalid credential",
                http_status=401,
            )
        return _RawResponse(
            _ok_payload("ok", model=provider.model, usage={"total_tokens": 1}),
            0.0,
        )

    monkeypatch.setattr(Diffundo, "_post_with_deadline", scripted_post)

    async def scenario() -> None:
        first = await router.call(ProviderTier.FAST, PROMPT, model=primary.model)
        router.bind_provider(first.provider, first.model)
        summary = await router.summary_call(
            ProviderTier.FAST,
            PROMPT,
            model=primary.model,
            allow_model_substitution=True,
            on_provider_error=errors.append,
        )
        assert summary.provider == sibling.name
        assert router.provider_lease is not None
        assert router.provider_lease.provider == primary.name
        assert router.health(primary.name) is HealthState.HEALTHY
        assert len(errors) == 1
        assert errors[0].provider == primary.name
        assert errors[0].outcome is ProviderOutcome.AUTH_ERROR

        later = await router.call(ProviderTier.FAST, PROMPT, model=primary.model)
        assert later.provider == primary.name
        assert later.fell_back_from is None

    asyncio.run(scenario())
    assert attempts == [primary.name, primary.name, sibling.name, primary.name]


def test_summary_retry_after_cooldown_reaches_live_router(monkeypatch) -> None:
    provider = ProviderConfig(
        name="summary-retry-provider",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1:1",
        api_key_env="K_SUMMARY_RETRY",
        api_key="sk-test-summary-retry",
        model="summary-model",
        cooldown_s=1.0,
        max_retries=0,
    )
    router = Diffundo((provider,), pause_timeout_s=0.0)

    async def scripted_post(
        _self: Diffundo,
        candidate: ProviderConfig,
        _prompt: dict[str, Any],
        *,
        timeout_s: float,
        deadline: float | None,
        on_delta: Any = None,
    ) -> _RawResponse:
        del timeout_s, deadline, on_delta
        raise ProviderError(
            candidate.name,
            ProviderOutcome.QUOTA,
            "HTTP 429 rate limit",
            retry_after_s=60.0,
            http_status=429,
        )

    monkeypatch.setattr(Diffundo, "_post_with_deadline", scripted_post)
    started = time.monotonic()

    with pytest.raises(AllProvidersFailed):
        asyncio.run(router.summary_call(ProviderTier.FAST, PROMPT, model=provider.model))

    runtime = router._runtime(provider.name)
    assert router.health(provider.name) is HealthState.COOLDOWN
    assert runtime.cooldown_until >= started + 59.0


@pytest.mark.slow  # 0.3s scripted provider delays; timing assertion
def test_call_budget_bounds_slow_attempts() -> None:
    # call_budget_s is a hard deadline over the WHOLE cascade, not just
    # candidate waiting. Two 0.4s-timeout providers with a retry would naively
    # take ~1.6s; a 0.2s budget caps it to budget + one in-flight attempt.
    slow1 = FakeServer([(200, _ok_payload("slow1"), 0.3)])
    slow2 = FakeServer([(200, _ok_payload("slow2"), 0.3)])
    router = Diffundo(
        (
            _config("p_s1", slow1, "K_S1", timeout_s=0.4, max_retries=1),
            _config("p_s2", slow2, "K_S2", timeout_s=0.4, max_retries=1),
        ),
        call_budget_s=0.2,
    )
    try:
        start = time.monotonic()
        with pytest.raises(AllProvidersFailed):
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        elapsed = time.monotonic() - start
        # budget (0.2) + one budget-capped in-flight attempt, far under the
        # naive 2 providers x (1+1 retries) x 0.4s = ~1.6s product
        assert elapsed <= 0.8
        # the first attempt really was capped by the budget (not instant)
        assert elapsed >= 0.15
    finally:
        slow1.close()
        slow2.close()


def test_two_calls_to_static_prompt_both_hit_provider() -> None:
    # Opposite of a cache: two byte-identical calls are two provider round-trips.
    server = FakeServer([(200, _ok_payload("same"), 0.0)])
    router = Diffundo((_config("p", server, "K"),))
    try:
        r1 = asyncio.run(router.call(ProviderTier.FAST, STATIC_HEAD))
        r2 = asyncio.run(router.call(ProviderTier.FAST, STATIC_HEAD))
        assert r1.content == "same" and r2.content == "same"
        assert len(server.calls) == 2
    finally:
        server.close()


def test_remote_http_provider_without_config_validation_is_rejected_at_call() -> None:
    # A ProviderConfig constructed directly (bypassing the config loader) must
    # still never send the Authorization header over plaintext http to a remote
    # host: _post_sync re-checks the resolved base_url scheme before sending.
    unvalidated = ProviderConfig(
        name="p_insecure",
        tier=ProviderTier.FAST,
        base_url="http://api.example.test/v1",
        api_key_env="K_INSECURE",
        api_key="sk-test-insecure",
    )
    router = Diffundo((unvalidated,), pause_timeout_s=0.01)

    with pytest.raises(AllProvidersFailed) as exc:
        asyncio.run(router.call(ProviderTier.FAST, PROMPT))
    failure = cast(AllProvidersFailed, exc.value)
    assert failure.last_error is not None
    error = cast(ProviderError, failure.last_error)
    assert error.outcome is ProviderOutcome.AUTH_ERROR
    assert "http transport is allowed only for loopback hosts" in error.message
    assert "sk-test-K_INSECURE" not in str(exc.value)
    assert router.health("p_insecure") is HealthState.DISABLED


@pytest.mark.parametrize(
    ("scheme", "base_url"),
    [("ftp", "ftp://provider.example/v1"), ("file", "file:///tmp/provider")],
)
def test_non_http_provider_schemes_are_rejected_before_urllib(scheme: str, base_url: str) -> None:
    config = ProviderConfig(
        name=f"p_{scheme}",
        tier=ProviderTier.FAST,
        base_url=base_url,
        api_key_env=f"K_{scheme.upper()}",
        api_key=f"sk-{scheme}-secret",
    )
    router = Diffundo((config,), pause_timeout_s=0.01)

    with pytest.raises(AllProvidersFailed) as exc:
        asyncio.run(router.call(ProviderTier.FAST, PROMPT))
    failure = cast(AllProvidersFailed, exc.value)
    assert failure.last_error is not None
    error = cast(ProviderError, failure.last_error)
    assert error.outcome is ProviderOutcome.AUTH_ERROR
    assert "URL scheme must be http or https" in error.message
    assert router.health(config.name) is HealthState.DISABLED


# --------------------------------------------------------------------------- #
# 9. transport hardening: redirects and proxies must never leak the key
# --------------------------------------------------------------------------- #


def _can_bind_host(host: str) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        try:
            probe.bind((host, 0))
        except OSError:
            return False
    return True


def test_loopback_redirect_to_non_loopback_http_never_contacts_target() -> None:
    # A provider completion endpoint must never redirect: urllib replays the
    # original request headers — including Authorization — against the redirect
    # target, which bypasses the loopback/https transport guard entirely. The
    # redirect must be rejected before any follow-up request is made.
    # 127.0.0.2 is reachable on the loopback interface but is NOT in the
    # transport allowlist (only localhost/127.0.0.1/::1), so it is a genuine
    # non-loopback http origin for the redirect target. Some hosts (macOS)
    # refuse to bind addresses other than 127.0.0.1 on loopback; skip there
    # rather than fake the geometry.
    if not _can_bind_host("127.0.0.2"):
        pytest.skip("host cannot bind an alternate loopback address")
    target = FakeServer([(200, _ok_payload("must never arrive"), 0.0)], host="127.0.0.2")
    redirector = FakeServer([(302, {}, 0.0, {"Location": f"{target.base_url}/chat/completions"})])
    router = Diffundo(
        (_config("p_redirect", redirector, "K_REDIRECT"),),
        pause_timeout_s=0.01,
    )
    try:
        with pytest.raises(AllProvidersFailed) as exc:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert len(redirector.calls) == 1
        assert target.calls == []  # the redirect target was never contacted
        assert target.request_headers == []  # ... so it never saw the key either
        failure = cast(AllProvidersFailed, exc.value)
        error = failure.last_error
        assert error is not None
        error = cast(ProviderError, error)
        assert error.outcome is ProviderOutcome.AUTH_ERROR
        assert "redirect" in error.message
        assert "sk-test-K_REDIRECT" not in str(exc.value)
        assert router.health("p_redirect") is HealthState.DISABLED
    finally:
        redirector.close()
        target.close()


def test_loopback_http_request_bypasses_proxy_and_proxy_never_sees_key(monkeypatch) -> None:
    # A loopback http provider carries the Authorization Bearer in the clear;
    # honoring HTTP_PROXY would forward the request (and the key) to the proxy.
    # Loopback requests must go straight to the address, never via a proxy.
    server = FakeServer([(200, _ok_payload("direct"), 0.0)])
    proxy = FakeServer([(200, _ok_payload("via proxy"), 0.0)])
    for var in (
        "ALL_PROXY",
        "all_proxy",
        "HTTP_PROXY",
        "http_proxy",
        "HTTPS_PROXY",
        "https_proxy",
        "FTP_PROXY",
        "ftp_proxy",
        "NO_PROXY",
        "no_proxy",
    ):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("HTTP_PROXY", proxy.base_url)
    monkeypatch.setenv("http_proxy", proxy.base_url)
    # urllib caches its default opener (with the proxies dict read at build
    # time); reset it so the pre-fix urlopen path re-reads HTTP_PROXY and the
    # canary actually routes through the proxy before the fix.
    monkeypatch.setattr(urllib.request, "_opener", None)
    router = Diffundo((_config("p_proxy", server, "K_PROXY"),))
    try:
        result = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert result.content == "direct"
        assert len(server.calls) == 1  # reached the loopback provider directly
        assert proxy.calls == []  # the proxy never saw the request ...
        assert proxy.request_headers == []  # ... nor the Authorization header
    finally:
        server.close()
        proxy.close()


# --------------------------------------------------------------------------- #
# 10. usage/quota evidence (implementation plan step 3)
# --------------------------------------------------------------------------- #


def test_429_retry_after_and_quota_owner_surface_on_winning_result(monkeypatch) -> None:
    # A 429 with Retry-After + a reported account-quota owner retries on the
    # same provider; the winning result carries both as usage evidence.
    limited = FakeServer(
        [
            (
                429,
                {
                    "error": {
                        "message": "rate limit exceeded",
                        "type": "rate_limit_error",
                        "rate_limit": {"scope": "account", "quota_owner": "org-acme"},
                    }
                },
                0.0,
                {"Retry-After": "5"},
            ),
            (200, _ok_payload("recovered"), 0.0),
        ]
    )
    router = Diffundo((_config("p_quota", limited, "K_QUOTA", max_retries=1),))
    sleeps: list[float] = []

    async def record_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr(asyncio, "sleep", record_sleep)
    try:
        result = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        assert result.content == "recovered"
        assert result.retry_after_s == 5.0
        assert result.account_quota_owner == "org-acme"
        assert sleeps == [5.0]  # the honored Retry-After controls the same-provider retry
        assert result.request_rate_status == "available"
        assert len(limited.calls) == 2
    finally:
        limited.close()


def test_429_quota_owner_reaches_failure_error() -> None:
    # The provider-reported quota owner rides the terminal failure too, so a
    # failed call's durable usage event can name the exhausted quota.
    server = FakeServer(
        [
            (
                429,
                {
                    "error": {
                        "message": "quota",
                        "type": "rate_limit_error",
                        "quota_owner": "org-xyz",
                    }
                },
                0.0,
                {"Retry-After": "1"},
            )
        ]
    )
    router = Diffundo((_config("p_quota_fail", server, "K_QUOTA_FAIL"),))
    try:
        with pytest.raises(AllProvidersFailed) as exc:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        failure = cast(AllProvidersFailed, exc.value)
        error = failure.last_error
        assert error is not None
        error = cast(ProviderError, error)
        assert error.outcome is ProviderOutcome.QUOTA
        assert error.retry_after_s == 1.0
        assert error.account_quota_owner == "org-xyz"
        # post-failure request-rate status: the 429 sent the provider to COOLDOWN
        assert error.request_rate_status == "cooldown"
    finally:
        server.close()


def test_usage_metric_fields_follow_provider_reports() -> None:
    # prompt-prefix stability + provider-reported cache-hit metrics: recorded
    # per call, never evidence of a local response cache (D1).
    server = FakeServer(
        [
            (
                200,
                _ok_payload(
                    "plain",
                    usage={"prompt_tokens": 3, "completion_tokens": 1, "total_tokens": 4},
                ),
                0.0,
            ),
            (
                200,
                _ok_payload(
                    "cached",
                    usage={
                        "prompt_tokens": 3,
                        "completion_tokens": 1,
                        "total_tokens": 4,
                        "prompt_tokens_details": {"cached_tokens": 2},
                    },
                ),
                0.0,
            ),
            (200, _ok_payload("no usage"), 0.0),
            (
                200,
                _ok_payload(
                    "reported miss",
                    usage={
                        "prompt_tokens": 3,
                        "completion_tokens": 1,
                        "total_tokens": 4,
                        "prompt_tokens_details": {"cached_tokens": 0},
                    },
                ),
                0.0,
            ),
        ]
    )
    router = Diffundo((_config("p_metric", server, "K_METRIC"),))
    try:
        r1 = asyncio.run(router.call(ProviderTier.FAST, STATIC_HEAD))
        r2 = asyncio.run(router.call(ProviderTier.FAST, STATIC_HEAD))
        r3 = asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        r4 = asyncio.run(router.call(ProviderTier.FAST, STATIC_HEAD))
        assert r1.provider_cache_hit is None  # usage present, no cache fields
        assert r2.provider_cache_hit is True  # provider reports cached tokens
        assert r3.provider_cache_hit is None  # no usage -> unknown, never an error
        assert r4.provider_cache_hit is False  # provider reports zero cached tokens
        assert r4.usage is not None
        assert r4.usage["cached_tokens"] == 0
        expected_prefix = len(STATIC_HEAD["messages"][0]["content"].encode("utf-8"))
        # stable prefix across turns of the same fixed prompt fixture
        assert r1.prompt_prefix_bytes == r2.prompt_prefix_bytes == expected_prefix
        assert r1.prompt_prefix_tokens_estimate == expected_prefix // 4
        assert r2.prompt_prefix_tokens_estimate == expected_prefix // 4
        assert r3.prompt_prefix_bytes is None  # no leading system message
        assert r3.prompt_prefix_tokens_estimate is None
        assert r3.estimated_cost_usd == 0.0  # no usage -> zero cost
        assert r3.request_rate_status == "available"
    finally:
        server.close()


@pytest.mark.parametrize(
    ("usage", "expected"),
    [
        ({"prompt_tokens": 3}, None),
        ({"prompt_tokens_details": {"cached_tokens": 0}}, False),
        ({"prompt_tokens_details": {"cached_tokens": 2}}, True),
        (None, None),
    ],
)
def test_provider_cache_hit_requires_reported_cache_evidence(
    usage: dict[str, Any] | None,
    expected: bool | None,
) -> None:
    assert _provider_cache_hit(usage) is expected


@pytest.mark.parametrize(
    ("completed", "expected"),
    [
        (
            {
                "response": {
                    "usage": {
                        "output_tokens": 5,
                        "input_tokens_details": {"cached_tokens": 2},
                    }
                }
            },
            {
                "prompt_tokens": None,
                "completion_tokens": 5,
                "prompt_tokens_details": {"cached_tokens": 2},
                "input_tokens_details": {"cached_tokens": 2},
                "cached_tokens": 2,
            },
        ),
        (
            {"response": {"usage": {"input_tokens": 0, "output_tokens": 0}}},
            {"prompt_tokens": 0, "completion_tokens": 0},
        ),
        (
            {
                "response": {
                    "usage": {
                        "input_tokens": 12,
                        "input_tokens_details": {"cached_tokens": 7},
                        "output_tokens": 5,
                        "output_tokens_details": {"reasoning_tokens": 2},
                        "total_tokens": 17,
                    }
                }
            },
            {
                "prompt_tokens": 12,
                "completion_tokens": 5,
                "prompt_tokens_details": {"cached_tokens": 7},
                "input_tokens_details": {"cached_tokens": 7},
                "output_tokens_details": {"reasoning_tokens": 2},
                "total_tokens": 17,
                "cached_tokens": 7,
            },
        ),
    ],
    ids=("unknown-input", "explicit-zero", "full-usage"),
)
def test_codex_usage_normalizes_provider_token_counts(
    completed: dict[str, Any], expected: dict[str, Any]
) -> None:
    assert _codex_usage(completed) == expected


def test_chat_response_larger_than_provider_cap_is_rejected() -> None:
    from cambium.diffundo import MAX_PROVIDER_RESPONSE_BYTES

    oversized = _ok_payload("x" * (MAX_PROVIDER_RESPONSE_BYTES + 1))
    server = FakeServer([(200, oversized, 0.0)])
    router = Diffundo((_config("p_oversized", server, "K_OVERSIZED"),))
    try:
        with pytest.raises(AllProvidersFailed) as raised:
            asyncio.run(router.call(ProviderTier.FAST, PROMPT))
        failure = cast(AllProvidersFailed, raised.value)
        assert failure.last_error is not None
        error = cast(ProviderError, failure.last_error)
        assert "response exceeds" in error.message
    finally:
        server.close()
