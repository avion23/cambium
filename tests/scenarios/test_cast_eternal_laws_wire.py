"""Eternal-law property & wire tests for CAST prefix monotonicity, accounting & eval truthfulness.

Certifies implementation-agnostic invariants across:
1. Wire-byte prefix monotonicity (`diffundo_wire`, `diffundo`, `diffundo_types`):
   multi-turn raw-tail growth and summary-call prefix preservation for Codex Responses
   and Chat Completions, plus reasoning-effort non-mutation laws.
2. Anthropic `cache_control` breakpoint laws & `prompt_cache_key` capability gating.
3. Inclusive/disjoint token conservation, `doctor` cached-share bounds, `estimate_cost`
   monotonicity & `cache_write` billing, and `UNKNOWN` cache isolation in `eval_harness`.
4. Summary health isolation (`merge_retry_after`), `LOW_N_VERDICT` gating, inter-store
   `wall_s` invariance, and `benchmark.EventCounts` fold accounting.
"""

from __future__ import annotations

import asyncio
import copy
import json
import math
import random
import re
import sqlite3
import time
from collections.abc import Mapping, Sequence
from contextlib import closing
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from threading import Thread
from typing import Any

import pytest

from cambium.benchmark import EventCounts, write_json_report
from cambium.diffundo import (
    AllProvidersFailed,
    CacheCapability,
    ChatCompletionsTransport,
    CredentialSource,
    Diffundo,
    HealthState,
    Protocol,
    ProviderConfig,
    ProviderTier,
    RawResponse,
    codex_request_body,
    estimate_cost,
    inject_anthropic_cache_control,
    summary_reasoning_effort,
    supports_anthropic_cache_control,
)
from cambium.diffundo_runtime import ProviderRuntime
from cambium.doctor import CacheProviderStats, format_cache_provider_detail, record_cache_event
from cambium.eval_harness import LOW_N_VERDICT, compare_runs, inspect_session
from cambium.provider_config import AuthMode
from cambium.schemas import exposed_tool_schemas
from cambium.stats import TokenUsageBreakdown, usage_breakdown
from cambium.store import EventStore
from cambium.summary_trunk import (
    SUMMARY_ENTRY_CLOSE,
    SUMMARY_ENTRY_OPEN,
    SummaryEntry,
    build_summary_request,
    render_summary_message,
)

# --------------------------------------------------------------------------- #
# Shared deterministic helpers
# --------------------------------------------------------------------------- #

_CODEX_LOW_EFFORT_UPDATE = {"type": "configuration_update", "reasoning": {"effort": "low"}}
_SHARE_PCT_RE = re.compile(r"cached-token share:\s+([0-9]+(?:\.[0-9]+)?)%")


def _json_bytes(value: Any) -> bytes:
    """Serialize in exact insertion order (no key sorting) as sent on the wire."""
    return json.dumps(value).encode("utf-8")


def _summary_entry_msg(sequence: int, through_turn: int) -> dict[str, str]:
    entry = SummaryEntry(
        type="summary_entry",
        sequence=sequence,
        source_sha256=f"{sequence:064x}",
        source_message_count=2,
        through_turn=through_turn,
        objective=f"objective-{sequence}",
        outcome=f"outcome-{sequence}",
        decisions_added=(f"D{sequence}: keep wire prefix immutable",),
        decisions_superseded=(),
        facts_added=(f"F{sequence}: verified segment {sequence}",),
        facts_invalidated=(),
        files_and_symbols_changed=(),
        verification_results=(),
        relevant_failed_approaches=(),
        open_items=(),
    )
    return render_summary_message(entry)


def _worker_system_head(tools: Sequence[Mapping[str, Any]]) -> str:
    schema = json.dumps(list(tools), sort_keys=True)
    return (
        "Static worker system prompt.\n"
        'Emit JSON actions such as {"type":"tool_call","calls":[...]}.\n'
        f"{schema}"
    )


def _generate_turn_messages(rng: random.Random, turn: int) -> list[dict[str, Any]]:
    """Build one realistic appended raw-tail turn (1..4 messages)."""
    kind = turn % 4
    if kind == 1:
        args = {"path": f"src/mod_{turn}.py", "start_line": rng.randint(1, 50)}
        return [
            {"role": "user", "content": f"<cambium-loop-state>turn={turn}</cambium-loop-state>"},
            {
                "role": "assistant",
                "content": json.dumps(
                    {"type": "tool_call", "calls": [{"name": "read_file", "arguments": args}]}
                ),
            },
            {"role": "user", "content": f"tool read_file ok=true\nline {turn}: ok"},
        ]
    if kind == 2:
        calls = [
            {"name": "read_file", "arguments": {"path": f"a_{turn}.py"}},
            {"name": "repo_query", "arguments": {"pattern": f"sym_{turn}"}},
        ]
        return [
            {
                "role": "assistant",
                "content": json.dumps({"type": "tool_call", "calls": calls}),
            },
            {"role": "user", "content": f"tool read_file ok=true\nbody {turn}"},
            {"role": "user", "content": f"tool repo_query ok=true\nhits {turn}"},
        ]
    if kind == 3:
        return [
            {
                "role": "assistant",
                "phase": "commentary",
                "content": f"Inspecting invariants for step {turn} (seed={rng.randint(0, 999)}).",
            },
            {"role": "user", "content": f"Continue with check {turn}."},
        ]
    return [
        {
            "role": "assistant",
            "phase": "final_answer",
            "content": json.dumps({"type": "finish", "summary": f"Completed step {turn}."}),
        },
        {"role": "user", "content": f"Follow-up verification turn {turn}."},
    ]


def _build_session_prefix(
    *, shell_permission: bool, prior_summaries: int
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    tools = [dict(schema) for schema in exposed_tool_schemas(shell_permission)]
    trunk: list[dict[str, Any]] = [
        {"role": "system", "content": _worker_system_head(tools)},
        {"role": "user", "content": "<cambium-task>Verify CAST wire prefix laws.</cambium-task>"},
    ]
    for seq in range(1, prior_summaries + 1):
        trunk.append(_summary_entry_msg(seq, seq * 2))
    return trunk, tools


def _count_cache_control(node: Any) -> int:
    if isinstance(node, Mapping):
        here = 1 if "cache_control" in node else 0
        return here + sum(_count_cache_control(v) for v in node.values())
    if isinstance(node, list):
        return sum(_count_cache_control(item) for item in node)
    return 0


def _collect_cache_control_values(node: Any) -> list[Any]:
    found: list[Any] = []
    if isinstance(node, Mapping):
        if "cache_control" in node:
            found.append(node["cache_control"])
        for value in node.values():
            found.extend(_collect_cache_control_values(value))
    elif isinstance(node, list):
        for item in node:
            found.extend(_collect_cache_control_values(item))
    return found


def _marked_message_indices(messages: Sequence[Any]) -> list[int]:
    return [idx for idx, msg in enumerate(messages) if _count_cache_control(msg) > 0]


def _write_events(db_path: Path, events: Sequence[Mapping[str, Any]]) -> None:
    store = EventStore(db_path)
    try:
        for event in events:
            store.append(dict(event))
    finally:
        store.close()


def _write_events_fast(db_path: Path, events: Sequence[Mapping[str, Any]]) -> None:
    """Batch-insert events using the exact EventStore schema without per-event fsyncs."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    rows = [
        (
            idx,
            str(event["kind"]),
            json.dumps(event.get("payload", {}), sort_keys=True, separators=(",", ":")),
            event.get("ts"),
            event.get("monotonic_ms"),
            event.get("task_id"),
            event.get("worker_id"),
            event.get("generation"),
            event.get("request_id"),
        )
        for idx, event in enumerate(events, 1)
    ]
    with closing(sqlite3.connect(db_path)) as conn:
        with conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS events ("
                "seq INTEGER PRIMARY KEY AUTOINCREMENT, "
                "kind TEXT NOT NULL, "
                "payload TEXT NOT NULL, "
                "ts TEXT, "
                "monotonic_ms INTEGER, "
                "task_id TEXT, "
                "worker_id TEXT, "
                "generation INTEGER, "
                "request_id TEXT)"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS event_store_state ("
                "id INTEGER PRIMARY KEY CHECK (id = 1), "
                "next_seq INTEGER NOT NULL)"
            )
            conn.executemany(
                "INSERT INTO events(seq, kind, payload, ts, monotonic_ms, task_id, "
                "worker_id, generation, request_id) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)",
                rows,
            )
            conn.execute(
                "INSERT OR REPLACE INTO event_store_state(id, next_seq) VALUES(1, ?)",
                (len(rows) + 1,),
            )


class _LoopbackServer:
    """Minimal loopback HTTP server that captures raw request bodies and serves scripted replies."""

    def __init__(self, responses: Sequence[tuple[int, bytes, str, dict[str, str]]]) -> None:
        self._responses = list(responses)
        self.raw_bodies: list[bytes] = []
        self.json_bodies: list[dict[str, Any]] = []
        self._server: HTTPServer | None = None
        self._thread: Thread | None = None

    @property
    def base_url(self) -> str:
        assert self._server is not None
        return f"http://127.0.0.1:{self._server.server_port}"

    def __enter__(self) -> _LoopbackServer:
        parent = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length)
                parent.raw_bodies.append(raw)
                parent.json_bodies.append(json.loads(raw.decode("utf-8")))
                status, body, content_type, extra = (
                    parent._responses.pop(0) if len(parent._responses) > 1 else parent._responses[0]
                )
                self.send_response(status)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(body)))
                for key, value in extra.items():
                    self.send_header(key, value)
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format: str, *args: Any) -> None:
                del format, args

        self._server = HTTPServer(("127.0.0.1", 0), Handler)
        self._thread = Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        return self

    def __exit__(self, *exc: object) -> None:
        assert self._server is not None and self._thread is not None
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2)


# --------------------------------------------------------------------------- #
# 1. Wire-Byte Prefix Monotonicity Law (`diffundo_wire`, `diffundo`, `diffundo_types`)
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("supports_native_tools", [False, True])
@pytest.mark.parametrize("reasoning_effort", [None, "none", "minimal", "low", "medium", "xhigh"])
def test_law_codex_wire_prefix_monotonicity_across_r_growth_and_summary(
    supports_native_tools: bool, reasoning_effort: str | None
) -> None:
    rng = random.Random(20260401)
    provider = ProviderConfig(
        name="codex-law",
        tier=ProviderTier.STRONG,
        base_url="",
        api_key_env="",
        auth=AuthMode.CODEX_CHATGPT,
        protocol=Protocol.CODEX_RESPONSES,
        model="gpt-5.4",
        reasoning_effort=reasoning_effort,
        supports_native_tools=supports_native_tools,
    )
    trunk, tools = _build_session_prefix(shell_permission=True, prior_summaries=2)
    raw_tail: list[dict[str, Any]] = []
    prev_input: list[dict[str, Any]] | None = None
    prev_body: dict[str, Any] | None = None

    for turn in range(1, 9):
        raw_tail.extend(_generate_turn_messages(rng, turn))
        prompt = {"messages": [*trunk, *raw_tail], "tools": tools}
        snapshot = copy.deepcopy(prompt)
        body = codex_request_body(provider, prompt)
        assert prompt == snapshot
        assert _json_bytes(body) == _json_bytes(codex_request_body(provider, prompt))

        cur_input = body["input"]
        if prev_input is not None and prev_body is not None:
            assert len(cur_input) > len(prev_input)
            assert _json_bytes(cur_input[: len(prev_input)]) == _json_bytes(prev_input)
            assert body.get("reasoning") == prev_body.get("reasoning")
            assert _json_bytes(body.get("tools")) == _json_bytes(prev_body.get("tools"))
        prev_input = cur_input
        prev_body = body

    assert prev_input is not None and prev_body is not None

    # Verify BOTH tool-less and tool-bearing CAST summary requests preserve exact prefix bytes.
    lowered_in_band = (reasoning_effort or "").strip().casefold() not in {"none", "minimal", "low"}
    for summary_tools in (None, tools):
        summary_prompt, _ = build_summary_request(
            trunk, raw_tail, through_turn=12, tools=summary_tools
        )
        summary_body = codex_request_body(provider, summary_prompt, summary_low_effort=True)
        assert summary_body.get("reasoning") == prev_body.get("reasoning")
        if lowered_in_band:
            assert summary_body["input"][-2] == _CODEX_LOW_EFFORT_UPDATE
            assert _json_bytes(summary_body["input"][:-2]) == _json_bytes(prev_input)
        else:
            assert _CODEX_LOW_EFFORT_UPDATE not in summary_body["input"]
            assert _json_bytes(summary_body["input"][:-1]) == _json_bytes(prev_input)

    # Empty-input Codex summary must never upgrade "none", "minimal", or "low".
    if reasoning_effort in {"none", "minimal", "low"}:
        empty_summary = codex_request_body(provider, {"messages": []}, summary_low_effort=True)
        assert empty_summary["reasoning"] == {"effort": reasoning_effort}


@pytest.mark.parametrize("supports_native_tools", [False, True])
@pytest.mark.parametrize(
    "reasoning_effort", [None, "", "   ", "none", "minimal", "low", "medium", "high", "xhigh"]
)
def test_law_chat_completions_wire_prefix_monotonicity_across_r_growth_and_summary(
    supports_native_tools: bool, reasoning_effort: str | None
) -> None:
    rng = random.Random(20260402)
    provider = ProviderConfig(
        name="chat-law",
        tier=ProviderTier.STRONG,
        base_url="https://api.openai.com/v1",
        api_key_env="OPENAI_API_KEY",
        model="gpt-5.4",
        reasoning_effort=reasoning_effort,
        supports_native_tools=supports_native_tools,
    )
    trunk, tools = _build_session_prefix(shell_permission=False, prior_summaries=2)
    raw_tail: list[dict[str, Any]] = []
    prev_messages: list[dict[str, Any]] | None = None
    prev_body: dict[str, Any] | None = None

    for turn in range(1, 9):
        raw_tail.extend(_generate_turn_messages(rng, turn))
        prompt = {"messages": [*trunk, *raw_tail], "tools": tools}
        snapshot = copy.deepcopy(prompt)
        body = ChatCompletionsTransport._build_body(provider, prompt)
        assert prompt == snapshot
        assert _json_bytes(body) == _json_bytes(
            ChatCompletionsTransport._build_body(provider, prompt)
        )

        cur_messages = body["messages"]
        if prev_messages is not None and prev_body is not None:
            assert len(cur_messages) > len(prev_messages)
            assert _json_bytes(cur_messages[: len(prev_messages)]) == _json_bytes(prev_messages)
            assert body.get("reasoning_effort") == prev_body.get("reasoning_effort")
        prev_messages = cur_messages
        prev_body = body

    assert prev_messages is not None and prev_body is not None
    expected_effort = reasoning_effort.strip() if reasoning_effort else ""
    assert body.get("reasoning_effort") == (expected_effort or None)

    for summary_tools in (None, tools):
        summary_prompt, _ = build_summary_request(
            trunk, raw_tail, through_turn=12, tools=summary_tools
        )
        summary_body = ChatCompletionsTransport._build_body(provider, summary_prompt)
        assert _json_bytes(summary_body["messages"][:-1]) == _json_bytes(prev_messages)
        assert summary_body.get("reasoning_effort") == prev_body.get("reasoning_effort")


@pytest.mark.parametrize(
    "configured",
    [None, "", "   ", "none", "minimal", "low", "medium", "high", "max", "xhigh"],
)
def test_law_chat_summary_call_never_mutates_reasoning_effort_or_prefix_over_http(
    configured: str | None,
) -> None:
    ok_chat = json.dumps(
        {
            "model": "m-chat",
            "choices": [
                {"message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}
            ],
        }
    ).encode("utf-8")
    trunk, tools = _build_session_prefix(shell_permission=True, prior_summaries=1)
    raw_tail = _generate_turn_messages(random.Random(7), 1)
    coding_prompt = {"messages": [*trunk, *raw_tail], "tools": tools}
    summary_prompt, _ = build_summary_request(trunk, raw_tail, through_turn=5)

    with _LoopbackServer([(200, ok_chat, "application/json", {})]) as server:
        provider = ProviderConfig(
            name="chat-http",
            tier=ProviderTier.FAST,
            base_url=server.base_url,
            api_key_env="UNUSED",
            auth=AuthMode.NONE,
            model="m-chat",
            reasoning_effort=configured,
            supports_native_tools=True,
        )
        router = Diffundo((provider,))
        asyncio.run(router.call(ProviderTier.FAST, coding_prompt))
        asyncio.run(router.summary_call(ProviderTier.FAST, summary_prompt))
        asyncio.run(router.call(ProviderTier.FAST, coding_prompt))
        coding_body, summary_body, next_coding_body = server.json_bodies

    expected = configured.strip() if configured and configured.strip() else None
    assert coding_body.get("reasoning_effort") == expected
    assert summary_body.get("reasoning_effort") == expected
    assert next_coding_body.get("reasoning_effort") == expected
    if expected is None:
        assert "reasoning_effort" not in coding_body
        assert "reasoning_effort" not in summary_body
    assert _json_bytes(summary_body["messages"][:-1]) == _json_bytes(coding_body["messages"])
    assert _json_bytes(next_coding_body) == _json_bytes(coding_body)


def test_law_summary_reasoning_effort_idempotent_and_never_upgrades() -> None:
    cases: dict[str | None, str | None] = {
        None: None,
        "": None,
        "   ": None,
        "none": "none",
        " NONE ": "none",
        "minimal": "minimal",
        " MINIMAL ": "minimal",
        "low": "low",
        "medium": "low",
        "high": "low",
        "max": "low",
        "xhigh": "low",
    }
    for raw, expected in cases.items():
        capped = summary_reasoning_effort(raw)
        assert capped == expected
        assert summary_reasoning_effort(capped) == capped


# --------------------------------------------------------------------------- #
# 2. Anthropic `cache_control` Breakpoint Laws & `prompt_cache_key` Gating
# --------------------------------------------------------------------------- #


def _random_message_content(rng: random.Random, label: str, *, allow_empty: bool = False) -> Any:
    mode = rng.randrange(4 if allow_empty else 3)
    if mode == 0:
        return f"{label}-text-{rng.randint(1, 999)}"
    if mode == 1:
        return [
            {"type": "text", "text": f"{label}-block-a"},
            {"type": "text", "text": f"{label}-block-b"},
        ]
    if mode == 2:
        return [
            {"type": "text", "text": f"{label}-block-nonempty"},
            {"type": "text", "text": ""},
        ]
    return ""


def _random_anthropic_body(rng: random.Random) -> tuple[dict[str, Any], int | None]:
    n_tools = rng.randint(0, 5)
    tools = [
        {"type": "function", "function": {"name": f"t_{i}", "parameters": {"type": "object"}}}
        for i in range(n_tools)
    ]
    messages: list[dict[str, Any]] = []
    if rng.choice([True, False]):
        head_role = rng.choice(["system", "developer"])
        messages.append(
            {"role": head_role, "content": _random_message_content(rng, "H", allow_empty=True)}
        )
    if rng.choice([True, False]):
        messages.append({"role": "user", "content": "M immutable mission"})
    n_summaries = rng.randint(0, 5)
    last_summary_idx: int | None = None
    for seq in range(1, n_summaries + 1):
        s_text = f'{SUMMARY_ENTRY_OPEN}{{"sequence":{seq}}}{SUMMARY_ENTRY_CLOSE}'
        content: Any = s_text if rng.choice([True, False]) else [{"type": "text", "text": s_text}]
        idx = len(messages)
        if idx >= 1:
            last_summary_idx = idx
        messages.append({"role": "user", "content": content})
    n_raw = rng.randint(0, 10)
    for step in range(n_raw):
        role = rng.choice(["assistant", "user", "tool"])
        if role == "assistant" and rng.random() < 0.35:
            messages.append(
                {"role": "assistant", "content": "", "tool_calls": [{"id": f"c_{step}"}]}
            )
        else:
            messages.append(
                {
                    "role": role,
                    "content": _random_message_content(rng, f"r{step}", allow_empty=True),
                }
            )
    body: dict[str, Any] = {"model": "claude-sonnet-4-6", "messages": messages}
    if n_tools:
        body["tools"] = tools
    return body, last_summary_idx


def test_law_anthropic_cache_control_immutability_cap_and_monotonic_placement() -> None:
    rng = random.Random(20260403)
    for _ in range(150):
        body, last_summary_idx = _random_anthropic_body(rng)
        before = copy.deepcopy(body)
        marked = inject_anthropic_cache_control(body)

        # Law 2a: Never mutates input dicts or nested content/tools lists.
        assert body == before

        # Law 2b: Total breakpoints <= 4 and every marker is strictly ephemeral.
        total_markers = _count_cache_control(marked)
        assert 0 <= total_markers <= 4
        assert all(val == {"type": "ephemeral"} for val in _collect_cache_control_values(marked))

        # Law 2c: Tools breakpoint placed only on tools[-1].
        if "tools" in marked and marked["tools"]:
            assert all("cache_control" not in tool for tool in marked["tools"][:-1])
            assert marked["tools"][-1]["cache_control"] == {"type": "ephemeral"}

        # Law 2d: Message breakpoints are strictly increasing and respect H / S_n / tail order.
        marked_indices = _marked_message_indices(marked["messages"])
        assert marked_indices == sorted(set(marked_indices))
        if last_summary_idx is not None:
            assert last_summary_idx in marked_indices
        if marked["messages"]:
            # Tail breakpoint must never mark the final message unless it is itself H or S_n.
            final_idx = len(marked["messages"]) - 1
            if final_idx in marked_indices:
                assert final_idx in {0, last_summary_idx}

    # Law 2e: Temporal monotonicity across multi-turn R growth and S_n fold advancement.
    tools = [
        {"type": "function", "function": {"name": "a", "parameters": {"type": "object"}}},
        {"type": "function", "function": {"name": "b", "parameters": {"type": "object"}}},
    ]
    base_messages: list[dict[str, Any]] = [
        {"role": "system", "content": "H system"},
        {"role": "user", "content": "M mission"},
        _summary_entry_msg(1, 1),
    ]
    prev_tail_idx = -1
    for turn in range(1, 7):
        base_messages.append({"role": "assistant", "content": f"step-{turn}"})
        base_messages.append({"role": "user", "content": f"obs-{turn}"})
        marked = inject_anthropic_cache_control({"tools": tools, "messages": base_messages})
        assert _count_cache_control(marked) == 4
        indices = _marked_message_indices(marked["messages"])
        assert indices[:2] == [0, 2]
        assert indices[2] == len(base_messages) - 2
        assert indices[2] > prev_tail_idx
        prev_tail_idx = indices[2]

    # After advancing to S_2, the summary breakpoint advances monotonically to S_2's index.
    epoch2_messages = [
        {"role": "system", "content": "H system"},
        {"role": "user", "content": "M mission"},
        _summary_entry_msg(1, 1),
        _summary_entry_msg(2, 6),
        {"role": "assistant", "content": "epoch2-step"},
        {"role": "user", "content": "epoch2-obs"},
    ]
    marked_e2 = inject_anthropic_cache_control({"tools": tools, "messages": epoch2_messages})
    assert _count_cache_control(marked_e2) == 4
    assert _marked_message_indices(marked_e2["messages"]) == [0, 3, 4]


def test_law_non_anthropic_providers_byte_identical_and_gating_exact() -> None:
    trunk, tools = _build_session_prefix(shell_permission=True, prior_summaries=2)
    prompt = {
        "messages": [
            *trunk,
            {"role": "assistant", "content": "working step"},
            {"role": "user", "content": "latest observation"},
        ],
        "tools": tools,
    }
    non_anthropic_chat = [
        ProviderConfig(
            name="openai",
            tier=ProviderTier.STRONG,
            base_url="https://api.openai.com/v1",
            api_key_env="K_OAI",
            model="gpt-5.4",
            supports_native_tools=True,
        ),
        ProviderConfig(
            name="deepseek",
            tier=ProviderTier.STRONG,
            base_url="https://api.deepseek.com/v1",
            api_key_env="K_DS",
            model="deepseek-reasoner",
            supports_native_tools=True,
        ),
        ProviderConfig(
            name="local-no-optin",
            tier=ProviderTier.FAST,
            base_url="http://127.0.0.1:8000/v1",
            api_key_env="UNUSED",
            auth=AuthMode.NONE,
            model="qwen3-coder",
            supports_cache_control=False,
        ),
    ]
    for provider in non_anthropic_chat:
        assert not supports_anthropic_cache_control(provider)
        body = ChatCompletionsTransport._build_body(provider, prompt)
        assert _count_cache_control(body) == 0
        assert b"cache_control" not in _json_bytes(body)
        assert all(isinstance(m["content"], str) for m in body["messages"])

    # Codex Responses NEVER emits cache_control even with supports_cache_control=True.
    codex_with_flags = ProviderConfig(
        name="codex-claude-name",
        tier=ProviderTier.STRONG,
        base_url="",
        api_key_env="",
        auth=AuthMode.CODEX_CHATGPT,
        protocol=Protocol.CODEX_RESPONSES,
        model="claude-sonnet-4-6",
        supports_cache_control=True,
        supports_native_tools=True,
    )
    assert not supports_anthropic_cache_control(codex_with_flags)
    codex_body = codex_request_body(codex_with_flags, prompt)
    assert _count_cache_control(codex_body) == 0
    assert b"cache_control" not in _json_bytes(codex_body)

    # Positive gating includes explicit opt-in, anthropic host, and claude model override.
    gateway = ProviderConfig(
        name="gw",
        tier=ProviderTier.STRONG,
        base_url="https://openrouter.ai/api/v1",
        api_key_env="K_GW",
        model="openai/gpt-5.4",
    )
    assert not supports_anthropic_cache_control(gateway)
    assert supports_anthropic_cache_control(gateway, model="anthropic/claude-opus-4-6")


@pytest.mark.parametrize("supports_key", [False, True])
@pytest.mark.parametrize("cache_key", [None, "", "session-key-42"])
def test_law_prompt_cache_key_emitted_iff_capability_enabled(
    supports_key: bool, cache_key: str | None
) -> None:
    prompt = {
        "messages": [
            {"role": "system", "content": "H"},
            {"role": "user", "content": "u"},
        ]
    }
    chat_prov = ProviderConfig(
        name="chat-pck",
        tier=ProviderTier.FAST,
        base_url="https://api.openai.com/v1",
        api_key_env="K_PCK",
        model="gpt-5.4",
        supports_prompt_cache_key=supports_key,
    )
    codex_prov = ProviderConfig(
        name="codex-pck",
        tier=ProviderTier.STRONG,
        base_url="",
        api_key_env="",
        auth=AuthMode.CODEX_CHATGPT,
        protocol=Protocol.CODEX_RESPONSES,
        model="gpt-5.4",
        supports_prompt_cache_key=supports_key,
    )
    expected_present = supports_key and bool(cache_key)
    for body in (
        ChatCompletionsTransport._build_body(chat_prov, prompt, prompt_cache_key=cache_key),
        codex_request_body(codex_prov, prompt, prompt_cache_key=cache_key),
    ):
        assert ("prompt_cache_key" in body) is expected_present
        if expected_present:
            assert body["prompt_cache_key"] == cache_key


@pytest.mark.parametrize("supports_key", [False, True])
def test_law_prompt_cache_key_end_to_end_chat_and_codex_transports(supports_key: bool) -> None:
    prompt = {"messages": [{"role": "system", "content": "H"}, {"role": "user", "content": "u"}]}
    ok_chat = json.dumps(
        {
            "model": "m1",
            "choices": [
                {"message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}
            ],
        }
    ).encode("utf-8")
    with _LoopbackServer([(200, ok_chat, "application/json", {})]) as server:
        prov = ProviderConfig(
            name="chat-e2e",
            tier=ProviderTier.FAST,
            base_url=server.base_url,
            api_key_env="UNUSED",
            auth=AuthMode.NONE,
            model="m1",
            supports_prompt_cache_key=supports_key,
        )
        router = Diffundo((prov,))
        asyncio.run(router.call(ProviderTier.FAST, prompt))
        asyncio.run(router.summary_call(ProviderTier.FAST, prompt))
        for body in server.json_bodies:
            assert ("prompt_cache_key" in body) is supports_key
            if supports_key:
                assert body["prompt_cache_key"] == router.opencode_session_id

    ok_sse = (
        b'data: {"type":"response.completed","response":{"model":"gpt-5.4","output":'
        b'[{"type":"message","phase":"final_answer","content":'
        b'[{"type":"output_text","text":"ok"}]}],'
        b'"usage":{"input_tokens":5,"output_tokens":2,"total_tokens":7}}}\n\n'
    )
    with _LoopbackServer([(200, ok_sse, "text/event-stream", {})]) as server:
        codex_prov = ProviderConfig(
            name="codex-e2e",
            tier=ProviderTier.STRONG,
            base_url="",
            api_key_env="",
            auth=AuthMode.CODEX_CHATGPT,
            protocol=Protocol.CODEX_RESPONSES,
            model="gpt-5.4",
            supports_prompt_cache_key=supports_key,
        )
        router = Diffundo(
            (codex_prov,),
            credential_source=CredentialSource("tok"),
            codex_profile={"api_origin": server.base_url, "api_path": "/responses"},
        )
        asyncio.run(router.call(ProviderTier.STRONG, prompt))
        asyncio.run(router.summary_call(ProviderTier.STRONG, prompt))
        for body in server.json_bodies:
            assert ("prompt_cache_key" in body) is supports_key
            if supports_key:
                assert body["prompt_cache_key"] == router.codex_session_id


# --------------------------------------------------------------------------- #
# 3. Accounting Conservation & Cache-Truthfulness Laws
# --------------------------------------------------------------------------- #


def _random_usage_dict(rng: random.Random) -> tuple[str, dict[str, Any]]:
    shape = rng.choice(
        [
            "openai_chat",
            "openai_responses",
            "openai_flat",
            "openai_overreported",
            "anthropic_full",
            "anthropic_read_only",
            "anthropic_write_only",
            "anthropic_no_input_key",
            "unknown_cache",
            "explicit_zero",
        ]
    )
    out = rng.randint(0, 10_000)
    if shape == "openai_chat":
        prompt = rng.randint(0, 200_000)
        cached = rng.randint(0, prompt)
        return shape, {
            "prompt_tokens": prompt,
            "completion_tokens": out,
            "prompt_tokens_details": {"cached_tokens": cached},
        }
    if shape == "openai_responses":
        prompt = rng.randint(0, 200_000)
        cached = rng.randint(0, prompt)
        return shape, {
            "input_tokens": prompt,
            "output_tokens": out,
            "input_tokens_details": {"cached_tokens": cached},
        }
    if shape == "openai_flat":
        prompt = rng.randint(0, 200_000)
        cached = rng.randint(0, prompt)
        key = rng.choice(["cached_tokens", "cached_input_tokens"])
        return shape, {"prompt_tokens": prompt, "completion_tokens": out, key: cached}
    if shape == "openai_overreported":
        prompt = rng.randint(0, 50_000)
        cached = prompt + rng.randint(1, 50_000)
        return shape, {
            "prompt_tokens": prompt,
            "completion_tokens": out,
            "prompt_tokens_details": {"cached_tokens": cached},
        }
    if shape == "anthropic_full":
        return shape, {
            "input_tokens": rng.randint(0, 5_000),
            "cache_read_input_tokens": rng.randint(0, 300_000),
            "cache_creation_input_tokens": rng.randint(0, 50_000),
            "output_tokens": out,
        }
    if shape == "anthropic_read_only":
        return shape, {
            "input_tokens": rng.randint(0, 5_000),
            "cache_read_input_tokens": rng.randint(0, 300_000),
            "output_tokens": out,
        }
    if shape == "anthropic_write_only":
        return shape, {
            "input_tokens": rng.randint(0, 5_000),
            "cache_creation_input_tokens": rng.randint(0, 50_000),
            "output_tokens": out,
        }
    if shape == "anthropic_no_input_key":
        return shape, {
            "cache_read_input_tokens": rng.randint(1, 100_000),
            "cache_creation_input_tokens": rng.randint(0, 10_000),
            "output_tokens": out,
        }
    if shape == "unknown_cache":
        return shape, {"input_tokens": rng.randint(1, 100_000), "output_tokens": out}
    return shape, {
        "prompt_tokens": rng.randint(1, 100_000),
        "completion_tokens": out,
        "cached_tokens": 0,
    }


def _assert_breakdown_conservation(b: TokenUsageBreakdown) -> None:
    assert b.uncached_input >= 0
    assert b.cache_read >= 0
    assert b.cache_write >= 0
    assert b.output >= 0
    assert b.total_input == b.uncached_input + b.cache_read + b.cache_write
    assert 0 <= b.cache_read <= b.total_input
    assert 0 <= b.cache_write <= b.total_input
    assert 0 <= b.uncached_input <= b.total_input
    if b.reported_total is None:
        assert b.total_tokens == b.total_input + b.output


def _assert_doctor_share_in_bounds(stats: CacheProviderStats) -> None:
    assert 0 <= stats.cached_token_total <= stats.input_token_total
    if stats.token_pairs and stats.input_token_total > 0:
        exact_pct = 100.0 * stats.cached_token_total / stats.input_token_total
        assert 0.0 <= exact_pct <= 100.0
        detail = format_cache_provider_detail(stats)
        match = _SHARE_PCT_RE.search(detail)
        assert match is not None, detail
        rendered_pct = float(match.group(1))
        assert 0.0 <= rendered_pct <= 100.0


def test_law_accounting_conservation_and_doctor_share_bounds_property() -> None:
    rng = random.Random(20260404)
    cumulative: dict[str, CacheProviderStats] = {}
    provider = ProviderConfig(
        name="p-roundtrip",
        tier=ProviderTier.STRONG,
        base_url="https://api.anthropic.com/v1",
        api_key_env="K_RT",
        model="claude-sonnet-4-6",
        price_per_1m_in=3.0,
        price_per_1m_out=15.0,
        cache_capability=CacheCapability(cache_read_price=0.3, cache_write_price=3.75),
    )

    for _ in range(300):
        shape, usage = _random_usage_dict(rng)
        b = usage_breakdown(usage)
        _assert_breakdown_conservation(b)
        if shape.startswith("anthropic_"):
            assert b.disjoint is True
            assert b.cache_known is True
        elif shape == "unknown_cache":
            assert b.cache_known is False
            assert b.disjoint is False
        else:
            assert b.disjoint is False
            assert b.cache_known is True

        # Round-trip through RawResponse.to_result must preserve disjointness & conservation.
        raw = {
            "model": provider.model,
            "choices": [
                {"message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}
            ],
            "usage": copy.deepcopy(usage),
        }
        result = RawResponse(raw, 0.1).to_result(provider, {"messages": []})
        b_wire = usage_breakdown(result.usage)
        _assert_breakdown_conservation(b_wire)
        assert b_wire.disjoint is b.disjoint
        assert b_wire.cache_known is b.cache_known
        assert b_wire.total_input == b.total_input
        assert b_wire.cache_read == b.cache_read
        assert b_wire.cache_write == b.cache_write

        # Doctor single-event and cumulative cached-token share must stay in [0.0, 100.0].
        single: dict[str, CacheProviderStats] = {}
        payload: dict[str, Any] = {
            "provider": shape,
            "provider_cache_hit": result.provider_cache_hit,
            "usage": result.usage,
        }
        event: dict[str, Any] = {"kind": "usage_event", "payload": payload}
        record_cache_event(single, event)
        _assert_doctor_share_in_bounds(single[shape])
        if shape == "unknown_cache":
            assert single[shape].token_pairs == 0
            assert single[shape].input_token_total == 0
            assert single[shape].cached_token_total == 0

        record_cache_event(
            cumulative, {"kind": "usage_event", "payload": {**payload, "provider": "mix"}}
        )
        _assert_doctor_share_in_bounds(cumulative["mix"])


def _priced_provider(
    *,
    p_in: float,
    p_out: float,
    p_cached_direct: float | None = None,
    p_read_cap: float = 0.0,
    p_write_cap: float = 0.0,
) -> ProviderConfig:
    return ProviderConfig(
        name="priced",
        tier=ProviderTier.STRONG,
        base_url="https://api.anthropic.com/v1",
        api_key_env="K_PRICE",
        price_per_1m_in=p_in,
        price_per_1m_out=p_out,
        price_per_1m_cached_in=p_cached_direct,
        cache_capability=CacheCapability(
            cache_read_price=p_read_cap,
            cache_write_price=p_write_cap,
        ),
    )


def test_law_estimate_cost_monotonicity_and_cache_write_billing_property() -> None:
    rng = random.Random(20260405)
    for _ in range(150):
        p_in = rng.uniform(0.1, 20.0)
        p_out = rng.uniform(0.1, 80.0)
        p_read = rng.uniform(0.01, p_in)
        p_write = rng.uniform(0.1, p_in * 2.0)

        u = rng.randint(0, 100_000)
        r = rng.randint(0, 500_000)
        w = rng.randint(1, 200_000)
        o = rng.randint(0, 50_000)
        du, dr, dw, do = (rng.randint(1, 50_000) for _ in range(4))
        dp = rng.uniform(0.05, 5.0)

        # --- Anthropic-disjoint monotonicity in every token count ---
        prov = _priced_provider(p_in=p_in, p_out=p_out, p_read_cap=p_read, p_write_cap=p_write)
        anth = {
            "input_tokens": u,
            "cache_read_input_tokens": r,
            "cache_creation_input_tokens": w,
            "output_tokens": o,
        }
        base_cost = estimate_cost(prov, anth)
        assert math.isfinite(base_cost) and base_cost >= 0.0
        assert estimate_cost(prov, {**anth, "input_tokens": u + du}) > base_cost
        assert estimate_cost(prov, {**anth, "cache_read_input_tokens": r + dr}) > base_cost
        assert estimate_cost(prov, {**anth, "cache_creation_input_tokens": w + dw}) > base_cost
        assert estimate_cost(prov, {**anth, "output_tokens": o + do}) > base_cost

        # --- cache_write billed at exact cache_write_price (never dropped) ---
        cost_no_write = estimate_cost(prov, {**anth, "cache_creation_input_tokens": 0})
        assert base_cost - cost_no_write == pytest.approx(w / 1_000_000 * p_write)

        # Fallback when cache_write_price is unspecified (0.0): billed at price_per_1m_in.
        prov_fallback_w = _priced_provider(p_in=p_in, p_out=p_out, p_read_cap=p_read)
        cost_fb_w = estimate_cost(prov_fallback_w, anth)
        cost_fb_0 = estimate_cost(prov_fallback_w, {**anth, "cache_creation_input_tokens": 0})
        assert cost_fb_w - cost_fb_0 == pytest.approx(w / 1_000_000 * p_in)

        # --- Monotonicity in every tariff ---
        assert (
            estimate_cost(
                _priced_provider(
                    p_in=p_in + dp, p_out=p_out, p_read_cap=p_read, p_write_cap=p_write
                ),
                anth,
            )
            >= base_cost
        )
        assert (
            estimate_cost(
                _priced_provider(
                    p_in=p_in, p_out=p_out + dp, p_read_cap=p_read, p_write_cap=p_write
                ),
                anth,
            )
            >= base_cost
        )
        assert (
            estimate_cost(
                _priced_provider(
                    p_in=p_in, p_out=p_out, p_read_cap=p_read + dp, p_write_cap=p_write
                ),
                anth,
            )
            >= base_cost
        )
        assert (
            estimate_cost(
                _priced_provider(
                    p_in=p_in, p_out=p_out, p_read_cap=p_read, p_write_cap=p_write + dp
                ),
                anth,
            )
            >= base_cost
        )

        prov_direct_lo = _priced_provider(
            p_in=p_in, p_out=p_out, p_cached_direct=0.0, p_write_cap=p_write
        )
        prov_direct_hi = _priced_provider(
            p_in=p_in, p_out=p_out, p_cached_direct=dp, p_write_cap=p_write
        )
        assert estimate_cost(prov_direct_hi, anth) >= estimate_cost(prov_direct_lo, anth)

        # --- OpenAI-inclusive monotonicity in token counts and tariffs ---
        oai_prov = _priced_provider(p_in=p_in, p_out=p_out, p_cached_direct=p_read)
        oai = {
            "prompt_tokens": u + r,
            "completion_tokens": o,
            "prompt_tokens_details": {"cached_tokens": r},
        }
        oai_cost = estimate_cost(oai_prov, oai)
        assert estimate_cost(oai_prov, {**oai, "prompt_tokens": u + r + du}) > oai_cost
        assert (
            estimate_cost(
                oai_prov,
                {
                    "prompt_tokens": u + r + dr,
                    "completion_tokens": o,
                    "prompt_tokens_details": {"cached_tokens": r + dr},
                },
            )
            > oai_cost
        )
        assert estimate_cost(oai_prov, {**oai, "completion_tokens": o + do}) > oai_cost
        assert (
            estimate_cost(
                _priced_provider(p_in=p_in + dp, p_out=p_out, p_cached_direct=p_read), oai
            )
            >= oai_cost
        )
        assert (
            estimate_cost(
                _priced_provider(p_in=p_in, p_out=p_out + dp, p_cached_direct=p_read), oai
            )
            >= oai_cost
        )
        assert (
            estimate_cost(
                _priced_provider(p_in=p_in, p_out=p_out, p_cached_direct=p_read + dp), oai
            )
            >= oai_cost
        )


def test_law_eval_harness_unknown_cache_never_counted_as_zero_and_conserves_tokens(
    tmp_path: Path,
) -> None:
    rng = random.Random(20260406)

    for trial in range(20):
        writer = _write_events if trial == 0 else _write_events_fast
        # 1) Pure UNKNOWN session -> cache_hit_rate MUST be None (never 0.0).
        unknown_events: list[dict[str, Any]] = [
            {"kind": "task_assigned", "task_id": "t", "monotonic_ms": 1_000, "payload": {}}
        ]
        n_unk = rng.randint(1, 5)
        for step in range(1, n_unk + 1):
            unknown_events.append(
                {
                    "kind": "usage_event",
                    "task_id": "t",
                    "monotonic_ms": 1_000 + step * 500,
                    "payload": {
                        "turn": step,
                        "provider": "opaque",
                        "usage": {
                            "input_tokens": rng.randint(100, 100_000),
                            "output_tokens": rng.randint(10, 5_000),
                        },
                    },
                }
            )
        unknown_events.append(
            {
                "kind": "result",
                "task_id": "t",
                "monotonic_ms": 10_000,
                "payload": {"status": "succeeded"},
            }
        )
        unk_dir = tmp_path / f"unk_{trial}"
        writer(unk_dir / ".cambium" / "events.db", unknown_events)
        m_unk = inspect_session(unk_dir)
        assert m_unk["cache_hit_rate"] is None
        assert m_unk["cache_known_input_tokens"] == 0
        assert m_unk["cache_unknown_calls"] == n_unk
        assert all(row["cache_hit_rate"] is None for row in m_unk["turn_rows"])

        # 2) Appending UNKNOWN calls to a known-cache session MUST NOT dilute cache_hit_rate.
        known_events: list[dict[str, Any]] = [
            {"kind": "task_assigned", "task_id": "t", "monotonic_ms": 1_000, "payload": {}},
            {
                "kind": "usage_event",
                "task_id": "t",
                "monotonic_ms": 2_000,
                "payload": {
                    "turn": 1,
                    "provider": "anthropic",
                    "usage": {
                        "input_tokens": rng.randint(50, 2_000),
                        "cache_read_input_tokens": rng.randint(1_000, 50_000),
                        "cache_creation_input_tokens": rng.randint(0, 5_000),
                        "output_tokens": rng.randint(50, 1_000),
                    },
                },
            },
            {
                "kind": "usage_event",
                "task_id": "t",
                "monotonic_ms": 3_000,
                "payload": {
                    "turn": 2,
                    "provider": "openai",
                    "usage": {
                        "prompt_tokens": 20_000,
                        "completion_tokens": 400,
                        "prompt_tokens_details": {"cached_tokens": rng.randint(1_000, 19_000)},
                    },
                },
            },
        ]
        known_dir = tmp_path / f"known_{trial}"
        writer(
            known_dir / ".cambium" / "events.db",
            [
                *known_events,
                {
                    "kind": "result",
                    "task_id": "t",
                    "monotonic_ms": 4_000,
                    "payload": {"status": "succeeded"},
                },
            ],
        )
        m_known = inspect_session(known_dir)

        extra_unknown = [
            {
                "kind": "usage_event",
                "task_id": "t",
                "monotonic_ms": 4_000 + i * 500,
                "payload": {
                    "turn": 2 + i,
                    "provider": "opaque",
                    "usage": {"input_tokens": 500_000, "output_tokens": 100},
                },
            }
            for i in range(1, rng.randint(2, 5))
        ]
        mixed_dir = tmp_path / f"mixed_{trial}"
        writer(
            mixed_dir / ".cambium" / "events.db",
            [
                *known_events,
                *extra_unknown,
                {
                    "kind": "result",
                    "task_id": "t",
                    "monotonic_ms": 20_000,
                    "payload": {"status": "succeeded"},
                },
            ],
        )
        m_mixed = inspect_session(mixed_dir)

        assert m_known["cache_hit_rate"] is not None
        assert m_mixed["cache_hit_rate"] == pytest.approx(m_known["cache_hit_rate"])
        assert m_mixed["cache_known_input_tokens"] == m_known["cache_known_input_tokens"]
        assert m_mixed["cache_unknown_calls"] == len(extra_unknown)
        assert (
            m_mixed["input_tokens"]
            == m_mixed["uncached_input_tokens"]
            + m_mixed["cached_tokens"]
            + m_mixed["cache_write_tokens"]
        )
        assert (
            0
            <= m_mixed["cached_tokens"]
            <= m_mixed["cache_known_input_tokens"]
            <= m_mixed["input_tokens"]
        )
        assert 0.0 <= m_mixed["cache_hit_rate"] <= 1.0
        assert m_mixed["effective_tokens_d10"] == (
            10 * m_mixed["uncached_input_tokens"]
            + m_mixed["cached_tokens"]
            + 13 * m_mixed["cache_write_tokens"]
            + 10 * m_mixed["output_tokens"]
        )

    # 3) Contrast: explicit cached_tokens=0 IS known zero (0.0, not None).
    zero_dir = tmp_path / "known_zero"
    _write_events(
        zero_dir / ".cambium" / "events.db",
        [
            {"kind": "task_assigned", "task_id": "t", "monotonic_ms": 1_000, "payload": {}},
            {
                "kind": "usage_event",
                "task_id": "t",
                "monotonic_ms": 2_000,
                "payload": {
                    "turn": 1,
                    "usage": {"prompt_tokens": 1_000, "completion_tokens": 50, "cached_tokens": 0},
                },
            },
            {
                "kind": "result",
                "task_id": "t",
                "monotonic_ms": 3_000,
                "payload": {"status": "succeeded"},
            },
        ],
    )
    m_zero = inspect_session(zero_dir)
    assert m_zero["cache_hit_rate"] == 0.0
    assert m_zero["cache_unknown_calls"] == 0


# --------------------------------------------------------------------------- #
# 4. Summary Health Isolation & Eval Verdict / Fold Laws
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "parent_initial",
    [
        HealthState.UNKNOWN,
        HealthState.HEALTHY,
        HealthState.COOLDOWN,
        HealthState.HALF_OPEN,
        HealthState.DISABLED,
    ],
)
@pytest.mark.parametrize("source_state", list(HealthState))
def test_law_merge_retry_after_never_escalates_non_open_parent_to_open(
    parent_initial: HealthState, source_state: HealthState
) -> None:
    prov = ProviderConfig(
        name="iso-p",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1:1/v1",
        api_key_env="UNUSED",
        auth=AuthMode.NONE,
        cooldown_s=10.0,
    )
    parent = ProviderRuntime(prov, window_size=3)
    parent.health = parent_initial
    parent.outcomes.extend([False, False, False])
    parent.cooldown_until = time.monotonic() + 1.0
    parent.open_until = 0.0
    initial_outcomes = list(parent.outcomes)

    source = parent.summary_copy(prov)
    source.health = source_state
    source.open_until = time.monotonic() + 600.0
    source.cooldown_until = time.monotonic() + 3.0
    source.outcomes.extend([False, False, False])

    for retry_after_s in (0.0, 2.0, 15.0, 3600.0):
        prev_cd = parent.cooldown_until
        before = time.monotonic()
        parent.merge_retry_after(source, retry_after_s)
        assert parent.health is not HealthState.OPEN
        assert parent.open_until == 0.0
        assert list(parent.outcomes) == initial_outcomes
        if parent_initial is HealthState.DISABLED or retry_after_s <= 0.0:
            assert parent.health is parent_initial
            assert parent.cooldown_until == prev_cd
        else:
            assert parent.health is HealthState.COOLDOWN
            assert parent.cooldown_until >= prev_cd
            assert parent.cooldown_until >= max(source.cooldown_until, before + retry_after_s)


def test_law_merge_retry_after_preserves_open_and_summary_call_isolates_parent_health() -> None:
    prov = ProviderConfig(
        name="iso-http",
        tier=ProviderTier.FAST,
        base_url="http://127.0.0.1:1/v1",
        api_key_env="UNUSED",
        auth=AuthMode.NONE,
        cooldown_s=5.0,
        max_retries=1,
    )
    # Existing OPEN parent stays OPEN and only extends open_until monotonically.
    open_parent = ProviderRuntime(prov, window_size=2)
    open_parent.health = HealthState.OPEN
    open_parent.open_until = time.monotonic() + 2.0
    src = open_parent.summary_copy(prov)
    src.health = HealthState.OPEN
    before = time.monotonic()
    open_parent.merge_retry_after(src, 25.0)
    assert open_parent.health is HealthState.OPEN
    assert open_parent.open_until >= before + 25.0

    # End-to-end: repeated 503 Retry-After failures on summary_call never escalate parent to OPEN.
    err_body = json.dumps({"error": {"message": "temporarily overloaded"}}).encode("utf-8")
    prompt = {"messages": [{"role": "system", "content": "H"}, {"role": "user", "content": "u"}]}
    with _LoopbackServer([(503, err_body, "application/json", {"Retry-After": "0.05"})]) as server:
        live_prov = ProviderConfig(
            name="iso-live",
            tier=ProviderTier.FAST,
            base_url=server.base_url,
            api_key_env="UNUSED",
            auth=AuthMode.NONE,
            cooldown_s=0.05,
            max_retries=0,
        )
        router = Diffundo(
            (live_prov,),
            breaker_window_size=2,
            breaker_failure_threshold=0.5,
            pause_timeout_s=0.01,
            retry_base_delay_s=0.01,
        )
        for _ in range(4):
            with pytest.raises(AllProvidersFailed):
                asyncio.run(router.summary_call(ProviderTier.FAST, prompt))
            assert router.health("iso-live") is not HealthState.OPEN


def _eval_summary_fixture(
    tag: str,
    case_d_values: Mapping[str, Sequence[float]],
    *,
    pass_pattern: Mapping[str, Sequence[bool]] | None = None,
) -> dict[str, Any]:
    cases: dict[str, Any] = {}
    for cid, d_values in case_d_values.items():
        passes = list(pass_pattern[cid]) if pass_pattern is not None else [True] * len(d_values)
        trials = [
            {
                "repeat": idx,
                "passed": passed,
                "wall_s": 10.0,
                "calls": 4,
                "effective_tokens_d": d_val,
                "cache_hit_rate": 0.6,
                "folds_succeeded": 1,
                "invalid_actions": 0,
            }
            for idx, (d_val, passed) in enumerate(zip(d_values, passes, strict=True), 1)
        ]
        sorted_d = sorted(d_values)
        cases[cid] = {
            "case_id": cid,
            "passed": sum(passes),
            "total": len(trials),
            "pass_rate": sum(passes) / len(trials) if trials else 0.0,
            "median_wall_s": 10.0,
            "median_calls": 4.0,
            "median_effective_tokens_d": sorted_d[len(sorted_d) // 2],
            "median_cache_hit_rate": 0.6,
            "total_folds_succeeded": len(trials),
            "total_invalid_actions": 0,
            "trials": trials,
        }
    return {"tag": tag, "cases": cases}


def test_law_eval_harness_low_n_verdict_whenever_min_case_repeats_below_3(tmp_path: Path) -> None:
    rng = random.Random(20260407)
    for idx in range(40):
        # Always test multi-case suites (5..10 cases) as well as small suites (1..4 cases).
        n_cases = rng.randint(5, 10) if idx < 25 else rng.randint(1, 4)
        base_cases: dict[str, list[float]] = {}
        cand_cases: dict[str, list[float]] = {}
        # Guarantee at least one case has min(len(b), len(c)) < 3 (including all cases at n=1).
        all_single = idx % 3 == 0
        weak_case_idx = rng.randrange(n_cases)
        scale = rng.choice([0.4, 0.6, 1.5, 2.2])
        for c_i in range(n_cases):
            cid = f"case_{c_i:02d}"
            if all_single:
                b_n = c_n = 1
            elif c_i == weak_case_idx:
                if rng.choice([True, False]):
                    b_n = rng.randint(1, 2)
                    c_n = rng.randint(1, 5)
                else:
                    b_n = rng.randint(1, 5)
                    c_n = rng.randint(1, 2)
            else:
                b_n = rng.randint(3, 5)
                c_n = rng.randint(3, 5)
            base_cases[cid] = [rng.uniform(800.0, 1200.0) for _ in range(b_n)]
            cand_cases[cid] = [rng.uniform(800.0, 1200.0) * scale for _ in range(c_n)]

        base_path = tmp_path / f"lown_base_{idx}.json"
        cand_path = tmp_path / f"lown_cand_{idx}.json"
        write_json_report(base_path, _eval_summary_fixture("base", base_cases))
        write_json_report(cand_path, _eval_summary_fixture("cand", cand_cases))
        report = compare_runs(base_path, cand_path)
        assert report["min_case_repeats"] < 3
        assert report["verdict"] == LOW_N_VERDICT
        assert report["ci_lower"] is None and report["ci_upper"] is None

    # Once every case has >= 3 repeats, bootstrap verdict is active and permutation-invariant.
    base_d = {f"c{i}": [1000.0, 1050.0, 980.0, 1020.0] for i in range(4)}
    cand_d = {f"c{i}": [700.0, 720.0, 690.0, 710.0] for i in range(4)}
    base_p = tmp_path / "r4_base.json"
    cand_p = tmp_path / "r4_cand.json"
    write_json_report(base_p, _eval_summary_fixture("base", base_d))
    write_json_report(cand_p, _eval_summary_fixture("cand", cand_d))
    ref = compare_runs(base_p, cand_p)
    assert ref["min_case_repeats"] == 4
    assert ref["verdict"] == "BETTER (efficiency)"
    assert ref["ci_upper"] is not None and ref["ci_upper"] < 0.0

    perm_base_d = {k: list(reversed(v)) for k, v in base_d.items()}
    perm_cand_d = {k: [v[2], v[0], v[3], v[1]] for k, v in cand_d.items()}
    pbase_p = tmp_path / "r4_pbase.json"
    pcand_p = tmp_path / "r4_pcand.json"
    write_json_report(pbase_p, _eval_summary_fixture("base", perm_base_d))
    write_json_report(pcand_p, _eval_summary_fixture("cand", perm_cand_d))
    perm = compare_runs(pbase_p, pcand_p)
    assert perm["verdict"] == ref["verdict"]
    assert perm["ci_lower"] == pytest.approx(ref["ci_lower"])
    assert perm["ci_upper"] == pytest.approx(ref["ci_upper"])


def test_law_eval_harness_wall_s_invariant_to_inter_store_idle_gaps_and_resets(
    tmp_path: Path,
) -> None:
    rng = random.Random(20260408)

    for trial in range(15):
        writer = _write_events if trial == 0 else _write_events_fast
        n_stores = rng.randint(2, 6)
        durations_ms = [rng.randint(250, 15_000) for _ in range(n_stores)]
        expected_wall_s = round(sum(durations_ms) / 1000.0, 3)

        # Build 3 layouts with identical per-store spans but wildly different inter-store offsets.
        offset_plans = [
            # 1) Contiguous stores (zero idle gap).
            [sum(durations_ms[:i]) for i in range(n_stores)],
            # 2) Multi-hour / multi-day positive idle gaps between stores.
            [i * 14_400_000 + rng.randint(60_000, 3_600_000) for i in range(n_stores)],
            # 3) Backwards monotonic clock resets (simulated host reboots between turns).
            [(n_stores - i) * 500_000 + rng.randint(0, 10_000) for i in range(n_stores)],
        ]

        observed_walls: list[float] = []
        for layout_idx, offsets in enumerate(offset_plans):
            sess = tmp_path / f"wall_{trial}_{layout_idx}"
            for store_idx, (dur_ms, base_ms) in enumerate(
                zip(durations_ms, offsets, strict=True), 1
            ):
                mid_ms = base_ms + dur_ms // 2
                writer(
                    sess / f"turn-{store_idx:04d}" / ".cambium" / "events.db",
                    [
                        {
                            "kind": "task_assigned",
                            "task_id": f"t{store_idx}",
                            "monotonic_ms": base_ms,
                            "payload": {},
                        },
                        {
                            "kind": "heartbeat",
                            "task_id": f"t{store_idx}",
                            "monotonic_ms": mid_ms,
                            "payload": {},
                        },
                        {
                            "kind": "result",
                            "task_id": f"t{store_idx}",
                            "monotonic_ms": base_ms + dur_ms,
                            "payload": {"status": "succeeded"},
                        },
                    ],
                )
            metrics = inspect_session(sess)
            assert metrics["db_count"] == n_stores
            observed_walls.append(metrics["wall_s"])

        assert all(math.isclose(w, expected_wall_s) for w in observed_walls)


def test_law_benchmark_event_counts_counts_every_context_epoch_advance_as_fold(
    tmp_path: Path,
) -> None:
    rng = random.Random(20260409)
    advance_payloads: tuple[dict[str, Any], ...] = (
        {},
        {"reason": None},
        {"reason": "rolling threshold"},
        {"reason": "hard_capacity"},
        {"reason": "cast_k0_rollover"},
        {"reason": "k0_rollover"},
        {"reason": "K0_ROLLOVER", "k0_rollover": True},
        {"k0_rollover": True},
        {"reason": "manual K0 rollover"},
        {"reason": "manual K0 rollover", "k0_rollover": True},
    )
    noise_events: tuple[tuple[str, dict[str, Any]], ...] = (
        ("usage_event", {"call_kind": "agent"}),
        ("usage_event", {"call_kind": "summary"}),
        ("compaction_deferred", {"reason": "timeout"}),
        ("compaction_failed", {"reason": "parse error"}),
        ("tool_event", {"ok": True}),
        ("tool_event", {"ok": False}),
        ("heartbeat", {}),
    )

    for _ in range(50):
        counts = EventCounts()
        expected_advances = 0
        expected_k0_reason = 0
        expected_manual = 0
        for _ in range(rng.randint(10, 40)):
            if rng.random() < 0.5:
                payload = rng.choice(advance_payloads)
                counts.observe("context_epoch_advanced", payload)
                expected_advances += 1
                reason_cf = str(payload.get("reason") or "").casefold()
                if "k0" in reason_cf or "rollover" in reason_cf:
                    expected_k0_reason += 1
                if payload.get("reason") == "manual K0 rollover":
                    expected_manual += 1
            else:
                kind, payload = rng.choice(noise_events)
                counts.observe(kind, payload)

        assert counts.folds_succeeded == expected_advances
        assert counts.folds_succeeded == counts.kinds["context_epoch_advanced"]
        assert counts.k0_rollovers == expected_k0_reason
        assert counts.manual_rollovers == expected_manual
        assert 0 <= counts.manual_rollovers <= counts.k0_rollovers <= counts.folds_succeeded

    # End-to-end session inspection via eval_harness matches EventCounts fold conservation.
    sess = tmp_path / "folds_sess"
    _write_events(
        sess / ".cambium" / "events.db",
        [
            {"kind": "task_assigned", "task_id": "t", "monotonic_ms": 1_000, "payload": {}},
            {
                "kind": "context_epoch_advanced",
                "task_id": "t",
                "monotonic_ms": 2_000,
                "payload": {"epoch": 1, "reason": "rolling threshold"},
            },
            {
                "kind": "context_epoch_advanced",
                "task_id": "t",
                "monotonic_ms": 3_000,
                "payload": {"epoch": 2, "reason": "cast_k0_rollover", "k0_rollover": True},
            },
            {
                "kind": "context_epoch_advanced",
                "task_id": "t",
                "monotonic_ms": 4_000,
                "payload": {"epoch": 3, "k0_rollover": True},
            },
            {
                "kind": "context_epoch_advanced",
                "task_id": "t",
                "monotonic_ms": 5_000,
                "payload": {"epoch": 4, "reason": "manual K0 rollover"},
            },
            {
                "kind": "result",
                "task_id": "t",
                "monotonic_ms": 6_000,
                "payload": {"status": "succeeded"},
            },
        ],
    )
    metrics = inspect_session(sess)
    assert metrics["folds_succeeded"] == 4
    assert metrics["k0_rollovers"] == 2
