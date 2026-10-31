"""Provider split-cache evidence survives transport, durable replay and reporting."""

from __future__ import annotations

import asyncio
import json
import threading
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from diffundo_helpers import PROMPT, FakeServer, _config, _ok_payload

from cambium.diffundo import Diffundo, ProviderTier
from cambium.store import EventStore
from cambium.supervisor import _GenerationState, _Runtime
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
