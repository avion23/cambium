"""Regression coverage for the worker's lower-layer wire session."""

import asyncio
import json
from typing import Any, cast

from cambium.ipc import encode_message
from cambium.worker_config import AgentConfig
from cambium.worker_context import AgentProgress
from cambium.worker_wire import (
    CancellationEvent,
    await_tool_lifecycle_ack,
    emit_terminal_outcome,
    run_task,
    run_wire,
)


class RecordingWriter:
    def __init__(self) -> None:
        self.messages: asyncio.Queue[dict[str, Any]] = asyncio.Queue()

    def write(self, data: bytes) -> None:
        self.messages.put_nowait(json.loads(data))

    async def drain(self) -> None:
        pass

    async def next_message(self, kind: str) -> dict[str, Any]:
        while True:
            message = await asyncio.wait_for(self.messages.get(), timeout=5)
            if message["type"] == kind:
                return message


def feed(reader: asyncio.StreamReader, **message: Any) -> None:
    data = encode_message(message)
    assert data is not None
    reader.feed_data(data)


def test_completion_stop_is_not_cancellation_but_late_cancel_is() -> None:
    async def exercise() -> None:
        writer = RecordingWriter()
        stream = cast(asyncio.StreamWriter, writer)
        config = AgentConfig.from_init({"task_id": "task", "generation": 1})
        stop = CancellationEvent()

        async def work(*args: Any, **kwargs: Any) -> dict[str, Any]:
            return {"status": "succeeded", "summary": "done"}

        outcome = await run_task(
            stream,
            {"request_id": "run"},
            "task",
            1,
            stop,
            config,
            progress=AgentProgress(),
            do_work_fn=work,
        )
        assert stop.is_set() and not stop.cancel_requested
        await emit_terminal_outcome(stream, outcome, stop=stop)
        assert (await writer.next_message("result_envelope"))["status"] == "succeeded"

        # A control message can arrive after the body/heartbeat stopped but
        # before the terminal envelope is published.
        stop.request_cancel()
        await emit_terminal_outcome(stream, outcome, stop=stop)
        envelope = await writer.next_message("result_envelope")
        assert envelope["status"] == "cancelled"
        assert envelope["failure_reason"] == "task cancelled before terminal result"

    asyncio.run(exercise())


def test_wire_rebind_resets_cancellation_and_gates_lifecycle() -> None:
    async def exercise() -> None:
        reader = asyncio.StreamReader()
        writer = RecordingWriter()
        stream = cast(asyncio.StreamWriter, writer)
        stops: list[CancellationEvent] = []

        async def runner(
            writer: asyncio.StreamWriter,
            run: dict[str, Any],
            task_id: str,
            generation: int,
            stop: CancellationEvent,
            config: AgentConfig,
            waiters: dict[tuple[str, str], asyncio.Future[dict[str, Any]]],
        ) -> dict[str, Any]:
            stops.append(stop)
            assert not stop.is_set() and not stop.cancel_requested
            await await_tool_lifecycle_ack(writer, config, "run_shell", 1, 0, 1, "started", waiters)
            assert not waiters
            if generation == 1:
                while not stop.is_set():
                    await asyncio.sleep(0)
            return {
                "request_id": run["request_id"],
                "task_id": task_id,
                "generation": generation,
                "status": "succeeded",
                "summary": "done",
            }

        session = asyncio.create_task(run_wire(reader, stream, runner))
        try:
            for generation in (1, 2):
                feed(
                    reader,
                    type="init",
                    request_id=f"init-{generation}",
                    task_id="task",
                    generation=generation,
                    worker_reuse=True,
                )
                ready = await writer.next_message("ready")
                assert ready["generation"] == generation
                feed(reader, type="run_task", request_id=f"run-{generation}", generation=generation)
                started = await writer.next_message("tool_started")
                assert started["generation"] == generation
                feed(
                    reader,
                    type="tool_lifecycle_ack",
                    phase="started",
                    tool_id=started["tool_id"],
                    task_id="task",
                    generation=generation,
                    ok=True,
                )
                if generation == 1:
                    feed(reader, type="cancel", request_id="cancel")
                    assert (await writer.next_message("ok"))["request_id"] == "cancel"
                envelope = await writer.next_message("result_envelope")
                assert envelope["generation"] == generation
                assert envelope["status"] == ("cancelled" if generation == 1 else "succeeded")
                await writer.next_message("reuse_ready")

            assert stops[0] is not stops[1]
            assert stops[0].cancel_requested and not stops[1].cancel_requested
            reader.feed_eof()
            assert await asyncio.wait_for(session, timeout=5) == 0
        finally:
            if not session.done():
                session.cancel()
                await asyncio.gather(session, return_exceptions=True)

    asyncio.run(exercise())
