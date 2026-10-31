"""Bounded worker-to-supervisor final-response transport."""

from __future__ import annotations

import asyncio
import time
from types import SimpleNamespace
from typing import Any

import pytest

from cambium import supervisor, worker
from cambium.redact import Redactor
from cambium.store import EventStore


class _RuntimeProbe(supervisor._Runtime):
    def __init__(self, *, redactor: Redactor | None = None) -> None:
        self.records: list[tuple[str, dict[str, Any]]] = []
        self._response_session_bytes = 0
        self._redactor = redactor

    async def emit(self, kind: str, *, _already_redacted: bool = False, **payload: Any) -> None:
        self.records.append((kind, payload))


def _state() -> SimpleNamespace:
    return SimpleNamespace(
        task_id="task",
        generation=3,
        run_rid="run-1",
        turn=0,
        correlated=False,
        envelope=None,
        sandbox_failure_reason=None,
        protocol_failure=None,
        proc=None,
        loop=SimpleNamespace(time=time.monotonic),
        response_chunks={},
        response_next_index=0,
        response_bytes=0,
        response_final_index=None,
        response_expected_count=None,
        response_expected_bytes=None,
        response_durable_chunks={},
        response_durable_next_index=0,
        response_durable_bytes=0,
        response_durable_final_index=None,
        response_redaction_done=False,
    )


def _chunk(index: int, text: str, *, final: bool = False, **changes: Any) -> dict[str, Any]:
    return {
        "type": "response_chunk",
        "task_id": "task",
        "generation": 3,
        "request_id": "run-1",
        "chunk_index": index,
        "text": text,
        "final": final,
        **changes,
    }


def _event(index: int, text: str, *, final: bool = False, **changes: Any) -> dict[str, Any]:
    message = _chunk(index, text, final=final, **changes)
    return {
        "kind": "response_chunk",
        "task_id": message.pop("task_id"),
        "generation": message.pop("generation"),
        "request_id": message.pop("request_id"),
        "payload": {
            "chunk_index": message["chunk_index"],
            "text": message["text"],
            "final": message["final"],
        },
    }


def _result(
    status: str = "succeeded", *, count: int = 2, response_bytes: int = 11
) -> dict[str, Any]:
    return {
        "kind": "result",
        "task_id": "task",
        "generation": 3,
        "request_id": "run-1",
        "payload": {
            "status": status,
            "response_chunk_count": count,
            "response_bytes": response_bytes,
        },
    }


@pytest.mark.parametrize(
    "message",
    [
        _chunk(0, "wrong request", request_id="other"),
        _chunk(0, "wrong task", task_id="other"),
        _chunk(0, "stale", generation=2),
        _chunk(1, "gap"),
        _chunk(0, ""),
        _chunk(0, "bad final", final=1),
        _chunk(0, "x" * (worker.MAX_RESPONSE_CHUNK_BYTES + 1)),
    ],
)
def test_supervisor_rejects_stale_mismatched_malformed_and_gap(
    message: dict[str, Any],
) -> None:
    runtime = _RuntimeProbe()
    state = _state()

    handled = asyncio.run(runtime._handle_response_chunk_message(state, message))

    assert handled is True
    assert state.protocol_failure == "INVALID_RESPONSE_CHUNK"
    assert not [record for record in runtime.records if record[0] == "response_chunk"]


def test_pre_redacted_chunks_are_not_redacted_again_in_runtime_or_store(
    tmp_path: Any,
) -> None:
    response = "x" * 100
    redactor = Redactor(patterns=(), secret_values=["x", "*"])
    store = EventStore(tmp_path / "events.db", redactor=redactor)
    runtime = supervisor._Runtime(tmp_path, store, redactor=redactor)
    state = _state()

    async def scenario() -> None:
        assert not await runtime._handle_response_chunk_message(
            state, _chunk(0, response, final=True)
        )
        await runtime._handle_result_message(
            state,
            {
                "type": "result_envelope",
                "task_id": "task",
                "generation": 3,
                "request_id": "run-1",
                "status": "succeeded",
                "summary": "compact",
                "response_chunk_count": 1,
                "response_bytes": len(response.encode()),
            },
        )
        return await asyncio.to_thread(store.events_after, 0)

    try:
        events = asyncio.run(scenario())
    finally:
        asyncio.run(asyncio.to_thread(store.close))

    expected = "***" * len(response)
    chunks = [event["payload"] for event in events if event["kind"] == "response_chunk"]
    assert [item["text"] for item in chunks] == [expected]
    result = next(event["payload"] for event in events if event["kind"] == "result")
    assert result["response_bytes"] == len(expected.encode())


_MISSING = object()


def test_supervisor_redacts_secret_across_raw_chunk_boundary_and_replays_redacted_text() -> None:
    secret = "registered-secret-" + ("s" * 64)
    response = ("p" * (worker.MAX_RESPONSE_CHUNK_BYTES - 5)) + secret + "-tail"
    first = response[: worker.MAX_RESPONSE_CHUNK_BYTES]
    second = response[worker.MAX_RESPONSE_CHUNK_BYTES :]
    runtime = _RuntimeProbe(redactor=Redactor(secret_values=[secret]))
    state = _state()

    async def scenario() -> None:
        assert not await runtime._handle_response_chunk_message(state, _chunk(0, first))
        assert not await runtime._handle_response_chunk_message(
            state, _chunk(1, second, final=True)
        )
        await runtime._handle_result_message(
            state,
            {
                "type": "result_envelope",
                "task_id": "task",
                "generation": 3,
                "request_id": "run-1",
                "status": "succeeded",
                "summary": "compact",
                "response_chunk_count": 2,
                "response_bytes": len(response.encode()),
            },
        )

    asyncio.run(scenario())

    redacted = runtime._redactor.redact(response)
    durable = [payload for kind, payload in runtime.records if kind == "response_chunk"]
    assert secret not in "".join(item["text"] for item in durable)
    assert "".join(item["text"] for item in durable) == redacted
    assert not [payload for kind, payload in runtime.records if kind == "response"]
    result = next(payload for kind, payload in runtime.records if kind == "result")
    assert result["response_chunk_count"] == len(durable)
    assert result["response_bytes"] == len(redacted.encode())
    events = [
        {
            "kind": "response_chunk",
            "task_id": item["task_id"],
            "generation": item["generation"],
            "request_id": item["request_id"],
            "payload": {
                "chunk_index": item["chunk_index"],
                "text": item["text"],
                "final": item["final"],
            },
        }
        for item in durable
    ]
    events.append(
        {
            "kind": "result",
            "task_id": result["task_id"],
            "generation": result["generation"],
            "request_id": result["request_id"],
            "payload": {
                "status": result["status"],
                "response_chunk_count": result["response_chunk_count"],
                "response_bytes": result["response_bytes"],
            },
        }
    )
    assert supervisor.reconstruct_response(events, "task", 3, "run-1") == (redacted, True)


@pytest.mark.parametrize("status", ["cancelled", "failed"])
def test_cancel_or_crash_replay_never_reports_prefix_as_complete(status: str) -> None:
    events = [
        _event(0, "durable prefix"),
        _result(status, count=1, response_bytes=len("durable prefix")),
    ]

    assert supervisor.reconstruct_response(events, "task", 3, "run-1") == (
        "durable prefix",
        False,
    )
