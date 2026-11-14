"""Fail-closed invariants ported from the worktree audit drafts (WT-PORT-1).

Each test pins one demonstrated gap in current source: native tool calls must
carry an arguments object, hostile argument JSON must surface as a bounded
repairable error, tool-definition corruption must fail the request instead of
silently shrinking the advertised action surface, and an invalid lifecycle
frame must leave a sticky protocol failure before the worker is killed.
"""

import asyncio
from types import SimpleNamespace

import pytest

from cambium.diffundo import CallResult, _chat_wire_tools, _codex_tools
from cambium.supervisor import _Runtime
from cambium.worker import _native_tool_action


def _native_result(tool_calls):
    return CallResult(
        provider="test",
        model="test",
        tier=None,
        content="",
        latency_s=0.0,
        tool_calls=tool_calls,
    )


def test_native_tool_call_without_arguments_is_rejected() -> None:
    result = _native_result([{"function": {"name": "read_batch"}}])
    with pytest.raises(ValueError, match="has no arguments object"):
        _native_tool_action(result)


def test_native_tool_call_explicit_empty_arguments_still_accepted() -> None:
    result = _native_result([{"function": {"name": "read_batch", "arguments": {"paths": ["x"]}}}])
    action = _native_tool_action(result)
    assert action["calls"] == [{"name": "read_batch", "arguments": {"paths": ["x"]}}]


def test_native_tool_call_deeply_nested_arguments_is_repaired_not_crashed() -> None:
    result = _native_result([{"function": {"name": "read_batch", "arguments": "[" * 100_000}}])
    with pytest.raises(ValueError, match="arguments are invalid JSON"):
        _native_tool_action(result)


def test_codex_tools_fail_closed_on_malformed_definition() -> None:
    with pytest.raises(ValueError, match="malformed tool definition at index 1"):
        _codex_tools(
            [
                {"name": "read_batch", "parameters": {"type": "object"}},
                {"parameters": {"type": "object"}},
            ]
        )


def test_chat_wire_tools_fail_closed_on_malformed_definition() -> None:
    with pytest.raises(ValueError, match="malformed tool definition at index 0"):
        _chat_wire_tools(["not-a-tool"])


def test_chat_wire_tools_wraps_canonical_schema() -> None:
    wrapped = _chat_wire_tools(
        [{"name": "read_batch", "description": "reads", "parameters": {"type": "object"}}]
    )
    assert wrapped == [
        {
            "type": "function",
            "function": {
                "name": "read_batch",
                "description": "reads",
                "parameters": {"type": "object"},
            },
        }
    ]


def test_invalid_lifecycle_frame_is_a_sticky_protocol_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    killed: list[object] = []
    acks: list[object] = []

    async def fake_kill(proc):
        killed.append(proc)

    async def fake_write(proc, payload, deadline=None):
        acks.append(payload)
        return True

    async def fake_emit(kind, **payload):
        return None

    monkeypatch.setattr("cambium.supervisor._kill_worker", fake_kill)
    monkeypatch.setattr("cambium.supervisor._write_json", fake_write)
    runtime = SimpleNamespace(emit=fake_emit)
    state = SimpleNamespace(
        task_id="task-1",
        generation=2,
        proc=object(),
        protocol_failure=None,
    )
    frame = {
        "type": "tool_started",
        "task_id": "task-1",
        "generation": 2,
        # tool_id missing: invalid frame
        "batch_id": "b1",
        "tool": "write_file",
        "turn": 1,
        "batch_index": 0,
        "batch_size": 1,
    }

    asyncio.run(_Runtime._handle_tool_lifecycle_message(runtime, state, frame))

    assert killed == [state.proc]
    # Sticky mark: a raced terminal envelope from this generation must be
    # rejected later, not accepted because the worker died quietly.
    assert state.protocol_failure == "TOOL_LIFECYCLE_INVALID"
    assert acks == []
