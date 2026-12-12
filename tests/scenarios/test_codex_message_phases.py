"""Keep Responses message boundaries; execute actions before completion claims."""

import json

from cambium.diffundo import (
    CodexRawResponse,
    ProviderConfig,
    ProviderTier,
    parse_codex_sse,
)


def _provider() -> ProviderConfig:
    return ProviderConfig(
        name="codex",
        tier=ProviderTier.FAST,
        base_url="https://example.invalid",
        api_key_env="CODEX_KEY",
    )


def test_native_function_items_reach_the_existing_tool_dispatch(tmp_path) -> None:
    import asyncio

    from cambium.tools import ToolContext, run_tool
    from cambium.worker_actions import native_tool_action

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
    payload, text, error = parse_codex_sse(
        _provider(),
        "\n".join("data: " + json.dumps(e) for e in events),
        "unused",
    )
    assert error is None
    result = CodexRawResponse(payload, 1.0, text).to_result(_provider(), {})
    action = native_tool_action(result)
    assert action["calls"] == [{"name": "read_batch", "arguments": {"paths": ["sample.txt"]}}]

    async def execute():
        with ToolContext(tmp_path) as context:
            return await run_tool("read_batch", action["calls"][0]["arguments"], context)

    observed = asyncio.run(execute())
    assert observed.ok and "exact observed content" in observed.output
    assert result.usage["total_tokens"] == 5
