"""Durable parent admission scopes child usage in resumed provider requests."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

from cambium.store import EventStore
from cambium.supervisor import _Runtime
from cambium.worker_config import validate_resume

_REF = f"epoch-agent/epoch-001-{'a' * 16}-{'b' * 16}.json"


def test_resume_usage_is_scoped_to_durable_parent_admission(tmp_path: Path) -> None:
    store = EventStore(tmp_path / "events.db")
    try:
        runtime = _Runtime(session_dir=tmp_path, store=store)

        async def record() -> None:
            # The first event belongs to a different parent; it cannot seed
            # the identity of the parent whose resume is being constructed.
            for parent, child, tokens in (("other", "other-child", 900), ("root", "c1", 7)):
                await runtime.emit(
                    "child_admitted",
                    task_id=parent,
                    parent_task_id=parent,
                    child_task_id=child,
                )
                await runtime.emit(
                    "usage_event",
                    task_id=child,
                    generation=1,
                    usage={"input_tokens": tokens},
                    estimated_cost_usd=0,
                )
            # Even a usage row for an unadmitted ID cannot invent admission.
            await runtime.emit("usage_event", task_id="unadmitted", usage={"input_tokens": 800})

        asyncio.run(record())
        payload = runtime._child_results_for_resume(
            "root",
            ["c1", "other-child", "unadmitted"],
            checkpoint_ref=_REF,
            epoch=1,
        )
        assert payload["child_usage"][0]["input_tokens"] == 7
        assert payload["child_usage"][1:] == [None, None]
        assert validate_resume(payload) == payload

        many = runtime._child_results_for_resume(
            "root",
            ["c1", *[f"missing-{i}" for i in range(20)]],
            checkpoint_ref=_REF,
            epoch=1,
        )
        assert many["child_results_truncated"] is True
        assert (
            len(many["child_ids"]) == len(many["child_results"]) == len(many["child_usage"]) == 16
        )
        assert many["child_usage"][0]["calls"] == 1
        assert len(json.dumps(many["child_usage"][0]).encode("utf-8")) <= 2048
        assert validate_resume(many) == many
    finally:
        store.close()
