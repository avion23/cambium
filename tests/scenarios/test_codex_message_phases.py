"""Keep Responses message boundaries; execute actions before completion claims."""

import json

from cambium.diffundo import (
    ProviderConfig,
    ProviderTier,
    _codex_input_item,
    _CodexRawResponse,
    _parse_codex_sse,
)
from cambium.worker import _parse_provider_action


def _provider() -> ProviderConfig:
    return ProviderConfig(
        name="codex",
        tier=ProviderTier.FAST,
        base_url="https://example.invalid",
        api_key_env="CODEX_KEY",
    )


def _message(phase: str, text: str) -> dict:
    return {
        "type": "message",
        "phase": phase,
        "content": [
            {
                "type": "output_text",
                "text": text,
            }
        ],
    }


def test_codex_selects_final_text_but_worker_executes_first_action() -> None:
    provider = _provider()
    action = '{"type":"tool_call","name":"read_batch","arguments":{"paths":["calc.py"]}}'
    finish = '{"type":"finish","summary":"done","objective_met":true}'
    events = [
        {"type": "response.output_text.delta", "item_id": "comment", "delta": action},
        {"type": "response.output_text.delta", "item_id": "answer", "delta": finish},
        {
            "type": "response.completed",
            "response": {
                "output": [
                    _message("commentary", action),
                    _message("final_answer", finish),
                ]
            },
        },
    ]
    payload, text, error = _parse_codex_sse(
        provider,
        "\n".join("data: " + json.dumps(e) for e in events),
        "unused",
    )
    assert error is None
    assert text == finish  # General clients such as DSPy still get the final answer.
    result = _CodexRawResponse(payload, 1.0, text).to_result(provider, {})
    selected, parsed = _parse_provider_action(result)
    assert parsed["type"] == "tool_call"
    assert selected.assistant_phase == "commentary"
    assert selected.usage == result.usage
    item = _codex_input_item({"role": "assistant", "content": action, "phase": "commentary"})
    assert item["phase"] == "commentary"
    assert "phase" not in _codex_input_item({"role": "user", "content": "next"})


def test_native_function_items_reach_the_existing_tool_dispatch(tmp_path) -> None:
    import asyncio

    from cambium.tools import ToolContext, run_tool
    from cambium.worker import _native_tool_action

    (tmp_path / "sample.txt").write_text("exact observed content")
    item = {
        "type": "function_call",
        "id": "fc-1",
        "call_id": "call-1",
        "name": "read_batch",
        "arguments": '{"paths":["sample.txt"]}',
    }
    events = [
        {"type": "response.output_item.done", "item": item},
        {
            "type": "response.completed",
            "response": {
                "usage": {
                    "input_tokens": 2,
                    "output_tokens": 3,
                    "total_tokens": 5,
                }
            },
        },
    ]
    payload, text, error = _parse_codex_sse(
        _provider(),
        "\n".join("data: " + json.dumps(e) for e in events),
        "unused",
    )
    assert error is None
    result = _CodexRawResponse(payload, 1.0, text).to_result(_provider(), {})
    action = _native_tool_action(result)
    assert action["calls"] == [{"name": "read_batch", "arguments": {"paths": ["sample.txt"]}}]

    async def execute():
        with ToolContext(tmp_path) as context:
            return await run_tool("read_batch", action["calls"][0]["arguments"], context)

    observed = asyncio.run(execute())
    assert observed.ok and "exact observed content" in observed.output
    assert result.usage["total_tokens"] == 5
