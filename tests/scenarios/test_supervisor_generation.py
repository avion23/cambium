"""Generation-host seam tests using real worker subprocesses."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

from cambium.supervisor import _Runtime
from cambium.supervisor_generation import GenerationOutcome, WorkerHandle, drive_generation
from cambium.supervisor_wire import (
    MAX_RESPONSE_DURABLE_SESSION_BYTES,
    MAX_RESPONSE_SESSION_BYTES,
)

_WORKER = """
import json
import sys

def send(message):
    print(json.dumps(message), flush=True)

for raw in sys.stdin:
    init = json.loads(raw)
    identity = {"task_id": init["task_id"], "generation": init["generation"],
                "proto": init["proto"]}
    send({"type": "ready", "request_id": init["request_id"], **identity})
    run = json.loads(sys.stdin.readline())
    request = {"request_id": run["request_id"], **identity}
    send({"type": "response_chunk", "chunk_index": 0, "text": "hello", "final": True,
          **request})
    send({"type": "result_envelope", "status": "succeeded", "response_chunk_count": 1,
          "response_bytes": 5, **request})
    send({"type": "reuse_ready", **identity})
"""


def test_generation_host_reuses_process_and_shared_session_state(tmp_path: Path) -> None:
    worker = tmp_path / "worker.py"
    worker.write_text(_WORKER, encoding="utf-8")
    observed: list[dict[str, Any]] = []

    async def exercise() -> None:
        runtime = _Runtime(tmp_path, None, observed.append, warm_pool_size=1)
        host = runtime._generation_host()
        assert host.pool is runtime._pool
        assert host.task_epochs is runtime._task_epochs
        assert host.pending_children is runtime._pending_children
        assert host.lanes is runtime._lanes
        assert host.lane_changed is runtime._lane_changed
        assert host.io is host.response.io

        async def run(task_id: str, generation: int) -> GenerationOutcome:
            spec = {
                "task_id": task_id,
                "task": "test generation",
                "repo": str(tmp_path),
                "worktree_path": str(tmp_path),
                "branch": f"task/{task_id}",
                "base_commit": "base",
                "worker": str(worker),
            }
            handle = WorkerHandle(task_id, generation)
            runtime._handles[task_id] = handle
            outcome = await drive_generation(
                host,
                spec,
                handle,
                ready_timeout=5.0,
                heartbeat_interval=0.1,
                heartbeat_timeout=5.0,
                wall_budget=10.0,
            )
            assert outcome.clean and outcome.correlated and outcome.reuse_ready
            assert handle.proc is None
            return outcome

        try:
            first = await run("one", 1)
            assert first.envelope is not None
            proc = host.pool[0].proc
            second = await run("two", 2)
            assert second.envelope is not None and second.envelope["generation"] == 2
            assert len(host.pool) == 1 and host.pool[0].proc is proc
            assert runtime._pool is host.pool
            assert runtime._response_session_bytes == 10
            assert runtime._response_session_durable_bytes == 10
            assert [e["task_id"] for e in observed if e["kind"] == "spawned"] == ["one"]
            assert [e["task_id"] for e in observed if e["kind"] == "worker_reused"] == ["two"]
            for task_id in ("one", "two"):
                events = [e["kind"] for e in observed if e["task_id"] == task_id]
                assert events.index("response_chunk") < events.index("result")
        finally:
            await runtime._terminate_live_workers()
        assert proc.returncode is not None
        assert not host.pool

    asyncio.run(exercise())


def test_response_budget_is_shared_across_generation_hosts(tmp_path: Path) -> None:
    runtime = _Runtime(tmp_path, None)
    first = runtime._generation_host().response
    second = runtime._generation_host().response
    for durable, limit in (
        (False, MAX_RESPONSE_SESSION_BYTES),
        (True, MAX_RESPONSE_DURABLE_SESSION_BYTES),
    ):
        assert first.reserve_response_bytes(limit - 1, durable) is None
        assert second.reserve_response_bytes(2, durable) == limit + 1
        assert second.reserve_response_bytes(1, durable) is None
        assert first.reserve_response_bytes(1, durable) == limit + 1
