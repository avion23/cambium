"""Observed quota/cooldown and actual lane release drive admission."""

from __future__ import annotations

import asyncio
import json
import time

from cambium.routing import DebtStore
from cambium.supervisor import _release_lane, _Runtime


def test_busy_lane_queues_until_release_without_starting_another_worker(tmp_path):
    config = tmp_path / "providers.json"
    config.write_text(
        json.dumps(
            {
                "providers": [
                    {
                        "name": "single",
                        "model": "single",
                        "tier": "fast",
                        "auth": "none",
                        "base_url": "http://127.0.0.1:1",
                        "max_in_flight": 1,
                        "requests_per_minute": 120,
                    }
                ]
            }
        )
    )

    async def exercise():
        queued = asyncio.Event()
        events = []

        def observe(event):
            events.append(event)
            if event["kind"] == "task_queued":
                queued.set()

        runtime = _Runtime(
            tmp_path, None, debt_store=DebtStore(tmp_path / "routing.json"), on_event=observe
        )
        spec = {
            "task_id": "first",
            "fanout_config": {},
            "model_candidates": ["single"],
            "authorized_providers": ["single"],
            "provider_config_path": str(config),
        }
        second = {**spec, "task_id": "second", "fanout_config": {}}
        runtime._resolve_assignment(spec)
        assert runtime._lanes["single"].in_flight == 1
        waiter = asyncio.create_task(runtime._await_assignment(second, time.monotonic() + 2))
        try:
            await asyncio.wait_for(queued.wait(), 1)
            assert not waiter.done()
            assert "assigned_provider" not in second
            _release_lane(runtime._lanes, spec)
            runtime._lane_changed.set()
            await asyncio.wait_for(waiter, 1)
            assert second["assigned_provider"] == "single"
            assert runtime._lanes["single"].in_flight == 1
            assert [e["kind"] for e in events] == ["task_queued"]
        finally:
            waiter.cancel()
            await asyncio.gather(waiter, return_exceptions=True)

    asyncio.run(exercise())
