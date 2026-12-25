"""Diffundo provider wire layer.

Bounded response/SSE readers, the stream-activity context variable, request
body builders, raw response decoders and the two protocol transports. A
transport reads its router only through ``RouterTransportContext``; this
module never imports the router.
"""

from __future__ import annotations

import contextvars
import http.client
import io
import json
import os
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from typing import Any, NamedTuple, cast
from typing import Protocol as TypingProtocol
from urllib.parse import urlsplit

from .diffundo_errors import (
    ProviderError,
    SanitizedHTTPError,
    account_quota_owner,
    chat_stream_error,
    codex_config_400,
    codex_stream_error,
    parse_retry_after,
    redact_error_text,
)
from .diffundo_types import (
    CODEX_ORIGINATOR,
    CODEX_USER_AGENT,
    MAX_PROVIDER_RESPONSE_BYTES,
    USER_AGENT,
    CallResult,
    CredentialSource,
    ProviderConfig,
    ProviderOutcome,
    cached_tokens,
    estimate_cost,
    is_opencode_destination,
    prompt_prefix_bytes,
    provider_cache_hit,
    summary_reasoning_effort,
    tool_call_arguments,
    tool_call_name,
)
from .prompts import adapt_system_prompt_for_native_tools
from .provider_config import (
    AuthMode,
    Protocol,
    build_fail_closed_opener,
    validate_transport_url,
)
from .provider_config import NoRedirectHandler as NoRedirectHandler
from .schemas import NATIVE_CONTROL_TOOL_SCHEMAS, TOOL_SCHEMAS, exposed_tool_schemas
from .stats import usage_breakdown
from .summary_trunk import SUMMARY_ENTRY_OPEN

STREAM_ACTIVITY_TOUCH: contextvars.ContextVar[Callable[[], None] | None] = contextvars.ContextVar(
    "_cambium_stream_activity_touch", default=None
)


def touch_stream_activity() -> None:
    """Signal that the active streaming transport received fresh data."""
    callback = STREAM_ACTIVITY_TOUCH.get()
    if callback is not None:
        callback()


def read_provider_response(response: Any, provider: str) -> bytes:
    body = _read_response_chunk(response.read, provider, MAX_PROVIDER_RESPONSE_BYTES + 1)
    if len(body) > MAX_PROVIDER_RESPONSE_BYTES:
        raise ProviderError(
            provider,
            ProviderOutcome.ERROR,
            f"response exceeds {MAX_PROVIDER_RESPONSE_BYTES} byte limit",
        )
    return body


def notify_observer[T](callback: Callable[[T], None] | None, event: T) -> None:
    """Keep read-only observers outside provider call correctness."""
    if callback is not None:
        try:
            callback(event)
        except Exception:
            pass


notify_provider_error = notify_observer


def _decode_sse_object(data: str | bytes) -> dict[str, Any] | None:
    try:
        value = json.loads(data)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    return value if isinstance(value, dict) else None


class _SSEEventScan:
    """Incremental ``data:`` line scanner for one bounded SSE body."""

    __slots__ = ("events", "saw_done", "saw_invalid_event", "saw_post_done_data", "_on_event")

    def __init__(self, on_event: Callable[[Mapping[str, Any]], None] | None) -> None:
        self.events: list[dict[str, Any]] = []
        self.saw_done = False
        self.saw_invalid_event = False
        self.saw_post_done_data = False
        self._on_event = on_event

    def observe(self, line: bytes) -> None:
        if not line.startswith(b"data:"):
            return
        data = line[len(b"data:") :].strip()
        if not data:
            return
        if data == b"[DONE]":
            self.saw_done = True
            return
        if self.saw_done:
            self.saw_post_done_data = True
            return
        value = _decode_sse_object(data)
        if value is None:
            self.saw_invalid_event = True
            return
        self.events.append(value)
        notify_observer(self._on_event, value)


def _read_response_chunk(reader: Callable[[int], Any], provider: str, size: int) -> bytes:
    try:
        return cast(bytes, reader(size))
    except http.client.IncompleteRead as exc:
        raise ProviderError(
            provider,
            ProviderOutcome.ERROR,
            "incomplete provider response",
            exc,
        ) from exc


def read_provider_sse(
    response: Any,
    provider: str,
    on_event: Callable[[Mapping[str, Any]], None] | None = None,
) -> tuple[bytes, tuple[dict[str, Any], ...]]:
    """Read one bounded SSE body while exposing complete JSON events as they arrive."""
    body = bytearray()
    pending = bytearray()
    scan = _SSEEventScan(on_event)
    reader = getattr(response, "read1", None)
    if not callable(reader):
        reader = response.read
    while True:
        chunk = _read_response_chunk(
            reader, provider, min(16 * 1024, MAX_PROVIDER_RESPONSE_BYTES + 1 - len(body))
        )
        if not chunk:
            break
        touch_stream_activity()
        body.extend(chunk)
        if len(body) > MAX_PROVIDER_RESPONSE_BYTES:
            raise ProviderError(
                provider,
                ProviderOutcome.ERROR,
                f"response exceeds {MAX_PROVIDER_RESPONSE_BYTES} byte limit",
            )
        pending.extend(chunk)
        while b"\n" in pending:
            index = pending.index(b"\n")
            scan.observe(bytes(pending[:index]).rstrip(b"\r"))
            del pending[: index + 1]
    if pending:
        scan.observe(bytes(pending).rstrip(b"\r"))
    if scan.saw_post_done_data or scan.saw_invalid_event:
        detail = (
            "data after terminal [DONE] event" if scan.saw_post_done_data else "invalid event data"
        )
        raise ProviderError(
            provider,
            ProviderOutcome.ERROR,
            f"malformed response: chat SSE stream contains {detail}",
        )
    return bytes(body), tuple(scan.events)


def _validated_tool_calls(
    provider: ProviderConfig, raw_tool_calls: Any
) -> tuple[dict[str, Any], ...] | None:
    """Return a non-empty tool-call list once every call names a parseable function."""
    if not isinstance(raw_tool_calls, list) or not raw_tool_calls:
        return None
    for tool_call in raw_tool_calls:
        if tool_call_name(tool_call) is None:
            raise ProviderError(
                provider.name,
                ProviderOutcome.ERROR,
                "malformed response: tool call without a function name",
            )
        try:
            tool_call_arguments(tool_call)
        except ValueError as exc:
            raise ProviderError(
                provider.name,
                ProviderOutcome.ERROR,
                f"malformed response: {exc}",
            ) from exc
    return tuple(raw_tool_calls)


def _normalized_chat_usage(usage: Any) -> dict[str, Any] | None:
    """Copy provider usage with one normalized top-level cached-token count."""
    if not isinstance(usage, dict):
        return None
    if usage_breakdown(usage).disjoint:
        return dict(usage)
    cached = cached_tokens(usage)
    normalized = {key: value for key, value in usage.items() if key != "cached_tokens"}
    if cached is not None:
        normalized["cached_tokens"] = cached
    return normalized


# Providers without structural refusal fields pass refusal-like prose through as valid content.
class _ResponseFields(NamedTuple):
    model: str
    content: str
    usage: dict[str, Any] | None
    tool_calls: tuple[dict[str, Any], ...] | None
    assistant_phase: str | None = None
    assistant_messages: tuple[dict[str, str], ...] = ()


class RawResponse:
    """Parsed /chat/completions response before it becomes a CallResult."""

    __slots__ = ("payload", "latency_s")

    def __init__(self, payload: dict[str, Any], latency_s: float) -> None:
        self.payload = payload
        self.latency_s = latency_s

    def to_result(
        self,
        provider: ProviderConfig,
        prompt: dict[str, Any],
        *,
        retry_after_s: float | None = None,
        account_quota_owner: str | None = None,
    ) -> CallResult:
        try:
            fields = self._decode(provider)
            prefix_bytes = prompt_prefix_bytes(prompt)
            return CallResult(
                provider=provider.name,
                model=fields.model,
                tier=provider.tier,
                content=fields.content,
                latency_s=self.latency_s,
                usage=fields.usage,
                estimated_cost_usd=estimate_cost(provider, fields.usage),
                tool_calls=fields.tool_calls,
                retry_after_s=retry_after_s,
                account_quota_owner=account_quota_owner,
                prompt_prefix_bytes=prefix_bytes,
                prompt_prefix_tokens_estimate=None if prefix_bytes is None else prefix_bytes // 4,
                provider_cache_hit=provider_cache_hit(fields.usage),
                assistant_phase=fields.assistant_phase,
                assistant_messages=fields.assistant_messages,
            )
        except (AttributeError, IndexError, KeyError, TypeError, ValueError) as exc:
            raise ProviderError(
                provider.name,
                ProviderOutcome.ERROR,
                "malformed response: invalid response fields",
            ) from exc

    def _decode(self, provider: ProviderConfig) -> _ResponseFields:
        choices = self.payload["choices"]
        choice = choices[0]
        if not isinstance(choice, Mapping):
            raise TypeError("choice must be an object")
        if choice.get("finish_reason") == "content_filter":
            raise ProviderError(
                provider.name, ProviderOutcome.REFUSAL, "provider content filter refusal"
            )
        message = choice["message"]
        if not isinstance(message, Mapping):
            raise TypeError("message must be an object")
        if message.get("refusal"):
            raise ProviderError(
                provider.name, ProviderOutcome.REFUSAL, "model refusal marker in response"
            )
        content = message.get("content")
        tool_calls = _validated_tool_calls(provider, message.get("tool_calls"))
        if not isinstance(content, str):
            if tool_calls is None:
                raise ProviderError(
                    provider.name, ProviderOutcome.ERROR, "malformed response: content missing"
                )
            content = ""
        usage = _normalized_chat_usage(self.payload.get("usage"))
        model = self.payload.get("model") or provider.model
        if not isinstance(model, str):
            raise TypeError("model must be a string")
        return _ResponseFields(model, content, usage, tool_calls)


class CodexRawResponse(RawResponse):
    """Parsed codex responses stream: the completed event plus the
    delta-assembled output text (``response.output_text.delta`` events)."""

    __slots__ = ("text",)

    def __init__(self, payload: dict[str, Any], latency_s: float, text: str) -> None:
        super().__init__(payload, latency_s)
        self.text = text

    def _decode(self, provider: ProviderConfig) -> _ResponseFields:
        usage = codex_usage(self.payload)
        response = self.payload.get("response")
        answer = _codex_answer(self.payload)
        phase = answer.get("phase") if answer is not None else None
        messages = tuple(
            {
                "content": _codex_text(item),
                **({"phase": item["phase"]} if "phase" in item else {}),
            }
            for item in _codex_output(self.payload, "message")
        )
        calls = tuple(
            {
                "id": item.get("call_id", item.get("id")),
                "type": "function",
                "function": {
                    "name": item.get("name"),
                    "arguments": item.get("arguments"),
                },
            }
            for item in _codex_output(self.payload, "function_call")
        )
        for call in calls:
            if tool_call_name(call) is None:
                raise ValueError("function call has no name")
            tool_call_arguments(call)
        model = provider.model
        if isinstance(response, dict) and isinstance(response.get("model"), str):
            model = response["model"]
        return _ResponseFields(
            model,
            self.text,
            usage,
            calls or None,
            phase if phase in {"commentary", "final_answer"} else None,
            messages,
        )


def _codex_input_item(message: Mapping[str, Any]) -> dict[str, Any]:
    """One chat message -> one Responses-API input item (input_text parts).

    The system role maps to ``developer``; string content becomes an
    ``input_text`` part; list content (already OpenAI-shaped parts) passes
    through unchanged.
    """
    role = message.get("role", "user")
    if role == "system":
        role = "developer"
    content = message.get("content")
    part_type = "output_text" if role == "assistant" else "input_text"
    if isinstance(content, str):
        parts = [{"type": part_type, "text": content}]
    elif isinstance(content, list):
        # Normalize chat-shaped parts: the responses endpoint requires
        # ``input_text`` on user/developer turns and ``output_text`` on
        # assistant turns (live-verified: the backend rejects input_text on
        # assistant items). Non-dict parts are dropped so a malformed item
        # can never poison the request.
        parts = []
        for part in content:
            if not isinstance(part, Mapping):
                continue
            if part.get("type") in ("text", "output_text", "input_text"):
                parts.append({"type": part_type, "text": part.get("text", "")})
            else:
                parts.append(dict(part))
    else:
        parts = []
    item = {"role": role, "content": parts}
    if role == "assistant" and message.get("phase") in {"commentary", "final_answer"}:
        item["phase"] = message["phase"]
    return item


def _is_summary_control_prompt(messages: Any) -> bool:
    if not isinstance(messages, list) or not messages:
        return False
    final = messages[-1]
    return (
        isinstance(final, Mapping)
        and final.get("role") == "user"
        and isinstance(final.get("content"), str)
        and final["content"].startswith("<cambium-summary-control>\n")
    )


def _should_replay_native_tools(prompt: Mapping[str, Any]) -> bool:
    tools = prompt.get("tools")
    return (isinstance(tools, list) and bool(tools)) or _is_summary_control_prompt(
        prompt.get("messages")
    )


def _canonical_assistant_object(message: Mapping[str, Any]) -> dict[str, Any] | None:
    if message.get("role") != "assistant":
        return None
    content = message.get("content")
    if not isinstance(content, str) or not content.startswith("{"):
        return None
    try:
        parsed = json.loads(content)
    except (json.JSONDecodeError, RecursionError):
        return None
    return parsed if isinstance(parsed, dict) else None


def _parse_canonical_tool_call_message(message: Mapping[str, Any]) -> list[dict[str, Any]] | None:
    if message.get("tool_calls"):
        return None
    parsed = _canonical_assistant_object(message)
    if (
        parsed is None
        or parsed.get("type") != "tool_call"
        or not isinstance(parsed.get("calls"), list)
        or not parsed["calls"]
    ):
        return None
    for entry in parsed["calls"]:
        if (
            not isinstance(entry, dict)
            or not isinstance(entry.get("name"), str)
            or not entry["name"]
            or not isinstance(entry.get("arguments"), dict)
        ):
            return None
    return parsed["calls"]


def _paired_tool_observations(
    messages: Sequence[Any], start_index: int, calls: Sequence[Mapping[str, Any]]
) -> list[str] | None:
    if start_index + len(calls) > len(messages):
        return None
    observations: list[str] = []
    for offset, call in enumerate(calls):
        obs = messages[start_index + offset]
        if not isinstance(obs, Mapping) or obs.get("role") != "user":
            return None
        obs_content = obs.get("content")
        if not isinstance(obs_content, str):
            return None
        expected_prefix = f"tool {call['name']} ok="
        if not obs_content.startswith((expected_prefix, "not executed:")):
            return None
        observations.append(obs_content)
    return observations


def _unwrap_canonical_finish_content(message: Mapping[str, Any]) -> str | None:
    parsed = _canonical_assistant_object(message)
    if (
        parsed is not None
        and parsed.get("type") == "finish"
        and isinstance(parsed.get("summary"), str)
        and parsed["summary"].strip()
    ):
        return parsed["summary"]
    return None


def _replay_messages(
    messages: list[Any],
    replay_native_tools: bool,
) -> Iterator[tuple[Any, list[tuple[str, str, str, str]]]]:
    """Consume only complete call/observation pairs, preserving canonical call IDs."""
    index = 0
    while index < len(messages):
        message = messages[index]
        if replay_native_tools and isinstance(message, Mapping):
            calls = _parse_canonical_tool_call_message(message)
            observations = _paired_tool_observations(messages, index + 1, calls) if calls else None
            if calls and observations is not None:
                yield (
                    message,
                    [
                        (
                            f"call_{index}_{call_idx}",
                            call["name"],
                            json.dumps(call["arguments"], separators=(",", ":"), sort_keys=True),
                            observation,
                        )
                        for call_idx, (call, observation) in enumerate(
                            zip(calls, observations, strict=True)
                        )
                    ],
                )
                index += 1 + len(calls)
                continue
            finish_text = _unwrap_canonical_finish_content(message)
            if finish_text is not None:
                message = {**message, "content": finish_text}
        yield message, []
        index += 1


def chat_wire_messages(messages: list[Any], *, replay_native_tools: bool) -> list[Any]:
    result: list[Any] = []
    for message, calls in _replay_messages(messages, replay_native_tools):
        if calls:
            result.append(
                {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [
                        {
                            "id": call_id,
                            "type": "function",
                            "function": {"name": name, "arguments": arguments},
                        }
                        for call_id, name, arguments, _ in calls
                    ],
                }
            )
            result.extend(
                {"role": "tool", "tool_call_id": call_id, "content": observation}
                for call_id, _, _, observation in calls
            )
        elif isinstance(message, Mapping):
            result.append({key: value for key, value in message.items() if key != "phase"})
        else:
            result.append(message)
    return result


def _codex_wire_input_items(
    messages: list[Any], *, replay_native_tools: bool
) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    for message, calls in _replay_messages(messages, replay_native_tools):
        if calls:
            items.extend(
                {"type": "function_call", "call_id": call_id, "name": name, "arguments": arguments}
                for call_id, name, arguments, _ in calls
            )
            items.extend(
                {"type": "function_call_output", "call_id": call_id, "output": observation}
                for call_id, _, _, observation in calls
            )
        elif isinstance(message, Mapping):
            items.append(_codex_input_item(message))
    return items


_SUMMARY_EMBEDDED_SCHEMAS: tuple[str, ...] = tuple(
    json.dumps(exposed_tool_schemas(shell_permission), sort_keys=True)
    for shell_permission in (True, False)
)


def _strip_embedded_tool_schema(prompt: Mapping[str, Any]) -> dict[str, Any]:
    """Remove the textual schema and JSON fallback prose from a native-tool request copy.

    Worker prompts retain the schema and textual fallback for text-only
    providers. Native providers receive the same schemas through the top-level
    function tools, so sending the serialized copy or JSON fallback instructions
    in the system message would duplicate schemas and teach JSON-text tool calls.
    The input prompt stays unchanged because one router call can retry it on a
    text-only fallback provider. Tool-less CAST summary requests may also carry
    the worker's embedded schema. Other tool-less requests retain that schema
    for textual action replay.
    """
    tools = prompt.get("tools")
    messages = prompt.get("messages")
    if not isinstance(messages, list) or not messages:
        return dict(prompt)
    first = messages[0]
    if not isinstance(first, Mapping) or first.get("role") not in {"system", "developer"}:
        return dict(prompt)
    content = first.get("content")
    if not isinstance(content, str):
        return dict(prompt)
    if isinstance(tools, list):
        schemas: Sequence[str] = (json.dumps(tools, sort_keys=True),)
    elif "tools" not in prompt:
        if not _is_summary_control_prompt(messages):
            return dict(prompt)
        # CAST summaries omit top-level tools but inherit the worker system
        # head. Match only the worker's current permission-filtered schemas.
        schemas = _SUMMARY_EMBEDDED_SCHEMAS
    else:
        return dict(prompt)
    updated = content
    for schema in schemas:
        suffix = f"\n{schema}"
        if updated.endswith(suffix):
            updated = updated[: -len(suffix)]
            break
        if updated == schema:
            updated = ""
            break
    if (isinstance(tools, list) and tools) or updated != content:
        updated = adapt_system_prompt_for_native_tools(updated)
    if updated == content:
        return dict(prompt)
    first_copy = dict(first)
    first_copy["content"] = updated
    copied_messages = list(messages)
    copied_messages[0] = first_copy
    return {**prompt, "messages": copied_messages}


def codex_tools(tools: Any) -> list[dict[str, Any]]:
    """Convert Cambium's canonical flat tool schema to Responses function tools."""
    if not isinstance(tools, list):
        return []
    converted: list[dict[str, Any]] = []
    for index, tool in enumerate(tools):
        if not isinstance(tool, Mapping) or not isinstance(tool.get("name"), str):
            # A dropped definition would silently shrink the advertised action
            # surface; corruption must fail the request instead.
            raise ValueError(f"malformed tool definition at index {index}")
        item: dict[str, Any] = {"type": "function", "name": tool["name"]}
        for key in ("description", "parameters"):
            value = tool.get(key)
            if value is not None:
                item[key] = value
        converted.append(item)
    return converted


def chat_wire_tools(tools: list[Any]) -> list[dict[str, Any]]:
    """Convert the canonical flat tool schema to chat-completions tools.

    The chat counterpart of :func:`codex_tools`: same fail-closed rule for
    malformed definitions.
    """
    wire_tools: list[dict[str, Any]] = []
    for index, tool in enumerate(tools):
        if not isinstance(tool, dict) or not isinstance(tool.get("name"), str):
            raise ValueError(f"malformed tool definition at index {index}")
        wire_tools.append(
            {
                "type": "function",
                "function": {
                    "name": tool["name"],
                    "description": tool.get("description", ""),
                    "parameters": tool.get("parameters", {"type": "object", "properties": {}}),
                },
            }
        )
    return wire_tools


_CODEX_AGENT_TOOL_NAMES = frozenset(
    schema["name"] for schema in TOOL_SCHEMAS if schema["name"] != "run_shell"
)


def _codex_agent_tools(tools: list[dict[str, Any]]) -> bool:
    """Return whether ``tools`` is Cambium's worker action surface.

    ``run_shell`` is the only permission-dependent schema. The remaining
    canonical tools are always exposed together by the worker, so exact name
    matching keeps native control actions scoped to Cambium agent turns rather
    than every generic Codex request that happens to define a function.
    """
    names = frozenset(tool.get("name") for tool in tools)
    return names in {_CODEX_AGENT_TOOL_NAMES, _CODEX_AGENT_TOOL_NAMES | {"run_shell"}}


_EPHEMERAL_CACHE_CONTROL: Mapping[str, str] = {"type": "ephemeral"}
_MAX_ANTHROPIC_CACHE_BREAKPOINTS = 4
_UNCACHEABLE_BLOCK_TYPES = frozenset({"thinking", "redacted_thinking"})


def supports_anthropic_cache_control(provider: ProviderConfig, *, model: str | None = None) -> bool:
    """Return whether a chat-completions provider accepts Anthropic cache_control breakpoints."""
    if provider.protocol is not Protocol.CHAT_COMPLETIONS:
        return False
    if provider.supports_cache_control:
        return True
    try:
        hostname = (urlsplit(provider.base_url).hostname or "").casefold()
    except ValueError:
        hostname = ""
    effective_model = (model or provider.model or "").casefold()
    return "anthropic" in hostname or "claude" in effective_model


def _count_tool_cache_control(tools: Any) -> int:
    if not isinstance(tools, list):
        return 0
    return sum(1 for tool in tools if isinstance(tool, Mapping) and "cache_control" in tool)


def _count_message_cache_control(message: Any) -> int:
    if not isinstance(message, Mapping):
        return 0
    count = 1 if "cache_control" in message else 0
    content = message.get("content")
    if isinstance(content, list):
        count += sum(
            1 for block in content if isinstance(block, Mapping) and "cache_control" in block
        )
    return count


def _count_messages_cache_control(messages: Any) -> int:
    if not isinstance(messages, list):
        return 0
    return sum(_count_message_cache_control(message) for message in messages)


def _is_summary_entry_message(message: Any) -> bool:
    if not isinstance(message, Mapping) or message.get("role") != "user":
        return False
    content = message.get("content")
    if isinstance(content, str):
        return content.startswith(SUMMARY_ENTRY_OPEN)
    if isinstance(content, list) and content:
        first = content[0]
        if isinstance(first, Mapping) and isinstance(first.get("text"), str):
            return str(first["text"]).startswith(SUMMARY_ENTRY_OPEN)
    return False


def _mark_message_cache_control(message: Mapping[str, Any]) -> dict[str, Any] | None:
    if message.get("role") == "tool" or _count_message_cache_control(message) > 0:
        return None
    content = message.get("content")
    if isinstance(content, str):
        if not content.strip():
            return None
        return {
            **message,
            "content": [
                {"type": "text", "text": content, "cache_control": dict(_EPHEMERAL_CACHE_CONTROL)}
            ],
        }
    if isinstance(content, list) and content:
        for index in range(len(content) - 1, -1, -1):
            block = content[index]
            if not isinstance(block, Mapping):
                continue
            block_type = block.get("type")
            if not isinstance(block_type, str) or not block_type.strip():
                continue
            if block_type in _UNCACHEABLE_BLOCK_TYPES:
                continue
            if block_type == "text":
                text = block.get("text")
                if not isinstance(text, str) or not text.strip():
                    continue
            copied_blocks = list(content)
            copied_blocks[index] = {**block, "cache_control": dict(_EPHEMERAL_CACHE_CONTROL)}
            return {**message, "content": copied_blocks}
    return None


def _inject_message_breakpoints(messages: list[Any], remaining: int) -> list[Any]:
    copied = list(messages)
    marked: set[int] = set()

    def _try_mark(index: int) -> bool:
        nonlocal remaining
        if remaining <= 0 or index in marked or not (0 <= index < len(copied)):
            return False
        candidate = copied[index]
        if not isinstance(candidate, Mapping) or candidate.get("role") == "tool":
            return False
        updated = _mark_message_cache_control(candidate)
        if updated is None:
            return False
        copied[index] = updated
        marked.add(index)
        remaining -= 1
        return True

    first = copied[0]
    system_marked = False
    if isinstance(first, Mapping) and first.get("role") in {"system", "developer"}:
        system_marked = _try_mark(0) or _count_message_cache_control(first) > 0

    last_summary_idx = max(
        (idx for idx in range(1, len(copied)) if _is_summary_entry_message(copied[idx])),
        default=None,
    )
    if last_summary_idx is not None:
        _try_mark(last_summary_idx)

    floor_idx = last_summary_idx if last_summary_idx is not None else (0 if system_marked else -1)
    for idx in range(len(copied) - 2, floor_idx, -1):
        if _try_mark(idx):
            break
    return copied


def inject_anthropic_cache_control(body: Mapping[str, Any]) -> dict[str, Any]:
    """Return a copy of ``body`` with up to 4 ephemeral Anthropic cache_control breakpoints."""
    result = dict(body)
    existing = _count_tool_cache_control(result.get("tools")) + _count_messages_cache_control(
        result.get("messages")
    )
    remaining = max(0, _MAX_ANTHROPIC_CACHE_BREAKPOINTS - existing)
    if remaining == 0:
        return result
    tools = result.get("tools")
    if (
        isinstance(tools, list)
        and tools
        and isinstance(tools[-1], Mapping)
        and "cache_control" not in tools[-1]
    ):
        copied_tools = list(tools)
        copied_tools[-1] = {**tools[-1], "cache_control": dict(_EPHEMERAL_CACHE_CONTROL)}
        result["tools"] = copied_tools
        remaining -= 1
    messages = result.get("messages")
    if isinstance(messages, list) and messages and remaining > 0:
        result["messages"] = _inject_message_breakpoints(messages, remaining)
    return result


def codex_request_body(
    provider: ProviderConfig,
    prompt: dict[str, Any],
    *,
    model: str | None = None,
    summary_low_effort: bool = False,
    prompt_cache_key: str | None = None,
) -> dict[str, Any]:
    """Convert a chat-completions prompt to the codex Responses-API request body.

    The endpoint requires the Responses shape — ``input`` as a list of
    ``{role, content: [{type: "input_text", text}]}`` items, ``store: false``,
    ``stream: true`` — and rejects chat extras (``max_output_tokens``, bare
    string input). Only the documented fields are emitted: prompt extras
    (``max_tokens`` etc.) never leak into the body.

    The body serializes deterministically: fixed insertion order, no per-call
    timestamps or request ids, and a byte-stable leading ``developer`` item
    for the system prompt, so the request head cannot churn the provider's
    exact-prefix cache key (D8c). The caller must also preserve already-sent
    conversation items between context folds; a stable head alone is not proof
    of growing-prefix cache continuity (see module docstring).

    ``summary_low_effort`` lowers a summary request to ``low`` reasoning with
    an in-band ``configuration_update`` item placed immediately before the
    final input item. The top-level ``reasoning`` field stays byte-identical
    to a coding request, so the summary reuses the coding session's cached
    prefix and the next coding turn still hits it (live-probed on the
    codex_chatgpt profile). An effort already at ``low`` or ``none`` is left
    alone.
    """
    if provider.supports_native_tools:
        prompt = _strip_embedded_tool_schema(prompt)
    body: dict[str, Any] = {
        "model": model or provider.model,
        "input": [],
        "store": False,
        "stream": True,
    }
    messages = prompt.get("messages")
    if isinstance(messages, list):
        replay_native = provider.supports_native_tools and _should_replay_native_tools(prompt)
        body["input"] = _codex_wire_input_items(messages, replay_native_tools=replay_native)
    if provider.supports_native_tools:
        tools = codex_tools(prompt.get("tools"))
        if tools:
            body["tools"] = tools
            if _codex_agent_tools(tools):
                controls = [
                    {**tool, "strict": True}
                    for tool in codex_tools(list(NATIVE_CONTROL_TOOL_SCHEMAS))
                ]
                body["tools"] = [*tools, *controls]
                body["tool_choice"] = prompt.get("tool_choice", "required")
            elif prompt.get("tool_choice") is not None:
                body["tool_choice"] = prompt["tool_choice"]
    if provider.reasoning_effort:
        body["reasoning"] = {"effort": provider.reasoning_effort}
    if summary_low_effort:
        capped = summary_reasoning_effort(provider.reasoning_effort)
        configured = (provider.reasoning_effort or "").strip().casefold()
        if capped is None or capped != configured:
            low_reasoning = {"effort": capped or "low"}
            if body["input"]:
                body["input"].insert(
                    -1, {"type": "configuration_update", "reasoning": low_reasoning}
                )
            else:
                body["reasoning"] = low_reasoning
    if (
        provider.supports_prompt_cache_key
        and isinstance(prompt_cache_key, str)
        and prompt_cache_key
    ):
        body["prompt_cache_key"] = prompt_cache_key
    return body


def codex_usage(completed: dict[str, Any]) -> dict[str, Any] | None:
    """Normalize Responses-API usage to the chat-shape usage used downstream.

    The ``response.completed`` payload reports ``input_tokens``/``output_tokens``
    with ``input_tokens_details``/``output_tokens_details``; the cost estimate
    and cache-hit extraction read the chat shape (``prompt_tokens``/
    ``completion_tokens``, ``prompt_tokens_details.cached_tokens``), so the
    normalized dict carries both plus top-level ``cached_tokens``.
    """
    response = completed.get("response")
    usage = response.get("usage") if isinstance(response, dict) else completed.get("usage")
    if not isinstance(usage, dict):
        return None
    cached = cached_tokens(usage)
    normalized: dict[str, Any] = {
        "prompt_tokens": usage.get("input_tokens"),
        "completion_tokens": usage.get("output_tokens"),
    }
    input_details = usage.get("input_tokens_details")
    if isinstance(input_details, dict):
        normalized["prompt_tokens_details"] = dict(input_details)
        if cached is not None:
            normalized["prompt_tokens_details"]["cached_tokens"] = cached
    for key in ("input_tokens_details", "output_tokens_details"):
        if isinstance(usage.get(key), dict):
            normalized[key] = dict(usage[key])
    if usage.get("total_tokens") is not None:
        normalized["total_tokens"] = usage["total_tokens"]
    if cached is not None:
        normalized["cached_tokens"] = cached
    return normalized


def _codex_output(payload: Mapping[str, Any], kind: str) -> Iterator[dict[str, Any]]:
    response = payload.get("response")
    output = response.get("output") if isinstance(response, Mapping) else None
    if not isinstance(output, list):
        return iter(())
    return (item for item in output if isinstance(item, dict) and item.get("type") == kind)


def _codex_text(item: Mapping[str, Any]) -> str:
    content = item.get("content")
    if not isinstance(content, list):
        return ""
    return "".join(
        text
        for part in content
        if isinstance(part, Mapping)
        and part.get("type") == "output_text"
        and isinstance(text := part.get("text"), str)
    )


def _codex_answer(payload: Mapping[str, Any]) -> dict[str, Any] | None:
    """Select the answer item, not a concatenation of commentary and answer."""
    last = final = None
    for item in _codex_output(payload, "message"):
        last = item
        if item.get("phase") == "final_answer":
            final = item
    return final or last


def _codex_event_error(event: Mapping[str, Any]) -> dict[str, Any] | None:
    """Return the error object of an ``error`` or ``response.failed`` event."""
    event_type = event.get("type")
    if event_type == "response.failed":
        response = event.get("response")
        error = response.get("error") if isinstance(response, dict) else None
        if isinstance(error, dict):
            return error
        return dict(event)
    error = event.get("error")
    if isinstance(error, dict):
        return error
    if event_type == "error":
        return dict(event)
    return None


def _codex_event_key(primary: Any, output_index: Any) -> str:
    if primary is not None:
        return str(primary)
    if output_index is not None:
        return str(output_index)
    return "0"


def _collect_codex_output(
    event: Mapping[str, Any],
    text_parts: dict[str, list[str]],
    output_items: dict[str, dict[str, Any]],
) -> None:
    """Fold one text-delta, output-item, or function-arguments event."""
    event_type = event.get("type")
    if event_type == "response.output_text.delta":
        delta = event.get("delta")
        if isinstance(delta, str):
            key = _codex_event_key(event.get("item_id"), event.get("output_index"))
            text_parts.setdefault(key, []).append(delta)
    elif event_type in {"response.output_item.added", "response.output_item.done"}:
        item = event.get("item")
        if isinstance(item, dict) and item.get("type") in {"message", "function_call"}:
            key = _codex_event_key(item.get("id"), event.get("output_index"))
            output_items[key] = item
    elif event_type == "response.function_call_arguments.done":
        key = _codex_event_key(event.get("item_id"), event.get("output_index"))
        if key in output_items:
            output_items[key] = {**output_items[key], "arguments": event.get("arguments")}


def _backfill_message_item(
    item: Any, index: int, text_parts: Mapping[str, list[str]]
) -> tuple[Any, bool]:
    if not isinstance(item, dict) or item.get("type") != "message" or _codex_text(item):
        return item, False
    key = _codex_event_key(item.get("id"), index)
    parts = text_parts.get(key) or text_parts.get(str(index))
    if not parts:
        return item, False
    return {**item, "content": [{"type": "output_text", "text": "".join(parts)}]}, True


def _backfill_codex_output(
    completed: dict[str, Any],
    text_parts: Mapping[str, list[str]],
    output_items: Mapping[str, dict[str, Any]],
) -> None:
    """Restore streamed output items or empty message text when completed omits them."""
    response = completed.get("response")
    if not isinstance(response, dict):
        return
    output = response.get("output")
    if not output and output_items:
        response["output"] = [
            item
            if item.get("content") or item.get("type") == "function_call"
            else {
                **item,
                "content": [
                    {
                        "type": "output_text",
                        "text": "".join(text_parts.get(key, [])),
                    }
                ],
            }
            for key, item in output_items.items()
        ]
        return
    if not isinstance(output, list):
        return
    backfilled: list[Any] = []
    changed = False
    for index, item in enumerate(output):
        updated, item_changed = _backfill_message_item(item, index, text_parts)
        backfilled.append(updated)
        changed = changed or item_changed
    if changed:
        response["output"] = backfilled


def _parse_codex_events(
    provider: ProviderConfig,
    events: Iterable[dict[str, Any]],
    access_token: str,
) -> tuple[dict[str, Any], str, ProviderError | None]:
    text_parts: dict[str, list[str]] = {}
    output_items: dict[str, dict[str, Any]] = {}
    completed: dict[str, Any] | None = None
    stream_error: ProviderError | None = None
    for event in events:
        event_type = event.get("type")
        if event_type == "response.completed":
            completed = event
        elif event_type in {"error", "response.failed"}:
            error = _codex_event_error(event)
            if error is not None and stream_error is None:
                stream_error = codex_stream_error(provider, error, access_token)
        else:
            _collect_codex_output(event, text_parts, output_items)
    # A response can contain several assistant messages. Joining across item
    # boundaries turns separate commentary/actions into malformed JSON.
    text = "".join(next(reversed(text_parts.values()), []))
    if stream_error is not None:
        return {}, text, stream_error
    if completed is None:
        return (
            {},
            text,
            ProviderError(
                provider.name,
                ProviderOutcome.ERROR,
                "malformed codex stream: no response.completed event",
            ),
        )
    _backfill_codex_output(completed, text_parts, output_items)
    answer = _codex_answer(completed)
    if answer is not None:
        answer_text = _codex_text(answer)
        if answer_text:
            text = answer_text
    return completed, text, None


def parse_codex_sse(
    provider: ProviderConfig, stream: str, access_token: str
) -> tuple[dict[str, Any], str, ProviderError | None]:
    """Parse a codex SSE stream into (completed event, assembled text, error).

    Text is assembled from ``response.output_text.delta`` events; the final
    ``response.completed`` event carries the full response incl. usage. An
    in-stream ``error`` or ``response.failed`` event short-circuits with a
    classified ``ProviderError``; a stream that ends without completion is
    malformed. Framing and size errors raise ``ProviderError``, as in the live transport.
    """
    with io.BytesIO(stream.encode("utf-8")) as response:
        _body, events = read_provider_sse(response, provider.name)
    return _parse_codex_events(provider, events, access_token)


def codex_stream_progress(
    event: Mapping[str, Any], on_delta: Callable[[str, str], None] | None
) -> None:
    if on_delta is None:
        return
    event_type = str(event.get("type", "")).casefold().replace("-", "_")
    delta = event.get("delta")
    if not isinstance(delta, str) or not delta:
        return
    if "reason" in event_type or "think" in event_type:
        on_delta("thinking", delta)
    elif ("text" in event_type or "arguments" in event_type) and "delta" in event_type:
        on_delta("streaming", delta)


def chat_stream_progress(
    event: Mapping[str, Any], on_delta: Callable[[str, str], None] | None
) -> None:
    if on_delta is None:
        return
    choices = event.get("choices")
    if not isinstance(choices, list):
        return
    for choice in choices:
        if not isinstance(choice, Mapping):
            continue
        delta = choice.get("delta")
        if not isinstance(delta, Mapping):
            continue
        reasoning = delta.get("reasoning_content") or delta.get("reasoning")
        if isinstance(reasoning, str) and reasoning:
            on_delta("thinking", reasoning)
        content = delta.get("content")
        if isinstance(content, str) and content:
            on_delta("streaming", content)
        tool_calls = delta.get("tool_calls")
        if isinstance(tool_calls, list):
            for call in tool_calls:
                if not isinstance(call, Mapping):
                    continue
                function = call.get("function")
                if isinstance(function, Mapping):
                    arguments = function.get("arguments")
                    if isinstance(arguments, str) and arguments:
                        on_delta("streaming", arguments)


def _chat_stream_malformed(provider: ProviderConfig, message: str) -> ProviderError:
    return ProviderError(
        provider.name, ProviderOutcome.ERROR, f"malformed response: chat stream {message}"
    )


def _stream_index(
    provider: ProviderConfig, item: Mapping[str, Any], default: int, message: str
) -> int:
    """Return an item's non-negative ``index``, or ``default`` when absent."""
    index = item.get("index", default)
    if type(index) is not int or index < 0:
        raise _chat_stream_malformed(provider, message)
    return index


def _optional_stream_str(
    provider: ProviderConfig, item: Mapping[str, Any], key: str, message: str
) -> str | None:
    """Return a string field, treating an absent or null value as missing."""
    value = item.get(key)
    if value is None:
        return None
    if not isinstance(value, str):
        raise _chat_stream_malformed(provider, message)
    return value


def _chat_event_choices(
    provider: ProviderConfig, event: Mapping[str, Any]
) -> list[Mapping[str, Any]]:
    """Validate that an event carries at most one object-shaped choice."""
    choices = event["choices"]
    if not isinstance(choices, list):
        raise _chat_stream_malformed(provider, "has invalid choices")
    if any(not isinstance(choice, Mapping) for choice in choices):
        raise _chat_stream_malformed(provider, "contains an invalid completion choice")
    if len(choices) > 1:
        raise _chat_stream_malformed(provider, "contains multiple completion choices")
    return choices


class _ChatStreamAssembly:
    """Single-pass accumulator for one streamed chat completion choice."""

    __slots__ = (
        "provider",
        "content",
        "tool_calls",
        "usage",
        "model",
        "finish_reason",
        "refusal",
        "saw_choice",
        "choice_index",
    )

    def __init__(self, provider: ProviderConfig) -> None:
        self.provider = provider
        self.content: list[str] = []
        self.tool_calls: dict[int, dict[str, Any]] = {}
        self.usage: dict[str, Any] | None = None
        self.model: str | None = None
        self.finish_reason: str | None = None
        self.refusal: str | None = None
        self.saw_choice = False
        self.choice_index: int | None = None

    def add_event(self, event: Mapping[str, Any], api_key: str) -> None:
        error = event.get("error")
        if isinstance(error, Mapping):
            raise chat_stream_error(self.provider, error, api_key=api_key)
        if isinstance(event.get("model"), str):
            self.model = cast(str, event["model"])
        if isinstance(event.get("usage"), dict):
            self.usage = dict(cast(dict[str, Any], event["usage"]))
        if "choices" not in event:
            return
        for choice in _chat_event_choices(self.provider, event):
            self._add_choice(choice)

    def _add_choice(self, choice: Mapping[str, Any]) -> None:
        provider = self.provider
        self.saw_choice = True
        index = _stream_index(provider, choice, 0, "has an invalid choice index")
        if self.choice_index is None:
            self.choice_index = index
        elif index != self.choice_index:
            raise _chat_stream_malformed(
                provider,
                "contains multiple completion choice indexes",
            )
        raw_finish_reason = choice.get("finish_reason")
        has_delta = "delta" in choice
        delta = choice.get("delta")
        if has_delta and not isinstance(delta, Mapping):
            raise _chat_stream_malformed(provider, "has an invalid choice delta")
        if self.finish_reason is not None:
            if raw_finish_reason is not None or (has_delta and delta):
                raise _chat_stream_malformed(
                    provider,
                    "contains data after terminal finish_reason",
                )
            return
        if raw_finish_reason is not None:
            if not isinstance(raw_finish_reason, str) or not raw_finish_reason.strip():
                raise _chat_stream_malformed(provider, "has an invalid finish_reason")
            self.finish_reason = raw_finish_reason
        if has_delta:
            self._add_delta(cast(Mapping[str, Any], delta))

    def _add_delta(self, delta: Mapping[str, Any]) -> None:
        provider = self.provider
        piece = _optional_stream_str(provider, delta, "content", "has invalid content delta")
        if piece is not None:
            self.content.append(piece)
        refusal_piece = _optional_stream_str(
            provider, delta, "refusal", "has invalid refusal delta"
        )
        if refusal_piece:
            self.refusal = (self.refusal or "") + refusal_piece
        raw_calls = delta.get("tool_calls")
        if raw_calls is None:
            return
        if not isinstance(raw_calls, list):
            raise _chat_stream_malformed(provider, "has invalid tool_calls")
        seen_call_indexes: set[int] = set()
        for position, raw_call in enumerate(raw_calls):
            self._add_tool_call(position, raw_call, seen_call_indexes)

    def _add_tool_call(self, position: int, raw_call: Any, seen_call_indexes: set[int]) -> None:
        provider = self.provider
        if not isinstance(raw_call, Mapping):
            raise _chat_stream_malformed(provider, "has an invalid tool call")
        index = _stream_index(
            provider,
            raw_call,
            position,
            "has an invalid tool call index",
        )
        if index in seen_call_indexes:
            raise _chat_stream_malformed(provider, "has duplicate tool call indexes")
        seen_call_indexes.add(index)
        raw_type = _optional_stream_str(
            provider,
            raw_call,
            "type",
            "has an invalid tool call type",
        )
        call = self.tool_calls.setdefault(
            index,
            {
                "id": raw_call.get("id"),
                "type": raw_type or "function",
                "name_parts": [],
                "arg_parts": [],
            },
        )
        if raw_call.get("id"):
            call["id"] = raw_call["id"]
        if raw_type:
            call["type"] = raw_type
        function = raw_call.get("function")
        if function is None:
            return
        if not isinstance(function, Mapping):
            raise _chat_stream_malformed(provider, "has an invalid tool call function")
        name = _optional_stream_str(
            provider,
            function,
            "name",
            "has an invalid tool call name",
        )
        if name:
            call["name_parts"].append(name)
        arguments = _optional_stream_str(
            provider,
            function,
            "arguments",
            "has invalid tool call arguments",
        )
        if arguments is not None:
            call["arg_parts"].append(arguments)

    def payload(self) -> dict[str, Any]:
        provider = self.provider
        tool_calls = self.tool_calls
        if not self.saw_choice:
            raise _chat_stream_malformed(provider, "has no completion choices")
        if self.finish_reason is None:
            raise _chat_stream_malformed(provider, "has no terminal finish_reason")
        if self.finish_reason in {"tool_calls", "function_call"} and not tool_calls:
            raise _chat_stream_malformed(
                provider,
                "tool-call finish_reason has no tool calls",
            )
        message: dict[str, Any] = {
            "role": "assistant",
            "content": "".join(self.content) if self.content else (None if tool_calls else ""),
        }
        if self.refusal:
            message["refusal"] = self.refusal
        if tool_calls:
            message["tool_calls"] = [
                {
                    "id": tool_calls[index]["id"],
                    "type": tool_calls[index]["type"] or "function",
                    "function": {
                        "name": "".join(tool_calls[index]["name_parts"]),
                        "arguments": "".join(tool_calls[index]["arg_parts"]),
                    },
                }
                for index in sorted(tool_calls)
            ]
        payload: dict[str, Any] = {
            "model": self.model or provider.model,
            "choices": [
                {
                    "index": 0,
                    "message": message,
                    "finish_reason": self.finish_reason,
                }
            ],
        }
        if self.usage is not None:
            payload["usage"] = self.usage
        return payload


def chat_stream_payload(
    provider: ProviderConfig, events: Sequence[Mapping[str, Any]], *, api_key: str = ""
) -> dict[str, Any]:
    """Assemble one explicitly completed chat choice into the response shape."""
    assembly = _ChatStreamAssembly(provider)
    for event in events:
        assembly.add_event(event, api_key)
    return assembly.payload()


# --------------------------------------------------------------------------- #
# Provider transports
# --------------------------------------------------------------------------- #


class RouterTransportContext(TypingProtocol):
    """The public router seam a transport may read while posting one request."""

    @property
    def opencode_session_id(self) -> str: ...

    @property
    def codex_session_id(self) -> str: ...

    @property
    def codex_profile(self) -> Mapping[str, object]: ...

    @property
    def credential_source(self) -> CredentialSource | None: ...

    @property
    def is_summary_router(self) -> bool: ...

    def classify_http(
        self,
        provider: ProviderConfig,
        status: int,
        message: str,
        *,
        cause: BaseException | None = None,
        retry_after_s: float | None = None,
        account_quota_owner: str | None = None,
    ) -> ProviderError: ...


class ProviderTransport(TypingProtocol):
    """Synchronous protocol transport used by the router's I/O boundary."""

    def post_sync(
        self,
        router: RouterTransportContext,
        provider: ProviderConfig,
        prompt: dict[str, Any],
        timeout_s: float,
        on_delta: Callable[[str, str], None] | None = None,
    ) -> RawResponse: ...

    def classify_error(self, status: int, message: str) -> ProviderOutcome | None: ...


def _transport_scheme(provider: ProviderConfig, url: str, invalid_scheme_message: str) -> str:
    """Return the URL scheme, refusing anything but https or loopback http.

    A ProviderConfig constructed without going through the config loader must
    still never send the Authorization header over plaintext http to a
    non-loopback host (security audit).
    """
    try:
        return validate_transport_url(url)
    except ValueError as exc:
        message = str(exc)
        if message == "must be an absolute http(s) URL":
            message = invalid_scheme_message
        raise ProviderError(provider.name, ProviderOutcome.AUTH_ERROR, message) from exc


def _fail_closed_opener(scheme: str) -> urllib.request.OpenerDirector:
    """Build the provider opener (fail-closed: no redirects, no proxy on loopback http)."""
    return build_fail_closed_opener(scheme)


def _classified_http_failure(
    router: RouterTransportContext,
    provider: ProviderConfig,
    exc: urllib.error.HTTPError,
    secret: str,
) -> tuple[ProviderError, SanitizedHTTPError]:
    """Turn an HTTP error response into a classified error and its sanitized cause."""
    status = exc.code
    try:
        error_body = read_provider_response(exc, provider.name).decode("utf-8", errors="replace")
    except ProviderError as read_error:
        if not isinstance(read_error.cause, http.client.IncompleteRead):
            raise
        # A truncated error body cannot provide reliable provider
        # details; preserve the HTTP status classification instead.
        error_body = ""
    except Exception as read_error:
        read_cause = SanitizedHTTPError(
            status,
            redact_error_text(f"{type(read_error).__name__}: {read_error}", secret),
        )
        raise ProviderError(
            provider.name,
            ProviderOutcome.ERROR,
            f"HTTP {status} error response body read failed",
            read_cause,
        ) from read_cause
    redacted_body = redact_error_text(error_body, secret)
    http_cause = SanitizedHTTPError(status, redact_error_text(str(exc.reason), secret))
    http_error = router.classify_http(
        provider,
        status,
        redacted_body,
        cause=http_cause,
        retry_after_s=(
            parse_retry_after(exc.headers) if status in (400, 402, 403, 429, 503, 529) else None
        ),
        account_quota_owner=account_quota_owner(error_body, secret),
    )
    return http_error, http_cause


def _exchange[T](
    router: RouterTransportContext,
    provider: ProviderConfig,
    opener: urllib.request.OpenerDirector,
    request: urllib.request.Request,
    timeout_s: float,
    secret: str,
    decode: Callable[[Any], T],
) -> T:
    """Send one request and decode its response, mapping every failure to ProviderError."""
    try:
        with opener.open(request, timeout=timeout_s) as response:
            return decode(response)
    except urllib.error.HTTPError as exc:
        http_error, http_cause = _classified_http_failure(router, provider, exc, secret)
    except urllib.error.URLError as exc:
        reason = exc.reason
        if isinstance(reason, TimeoutError):
            outcome = ProviderOutcome.TIMEOUT
        else:
            outcome = ProviderOutcome.ERROR
        raise ProviderError(
            provider.name,
            outcome,
            f"transport error: {redact_error_text(str(reason), secret)}",
            exc,
        ) from exc
    except TimeoutError as exc:
        raise ProviderError(
            provider.name,
            ProviderOutcome.TIMEOUT,
            f"timeout after {timeout_s}s",
            exc,
        ) from exc
    except (OSError, ValueError, http.client.HTTPException) as exc:
        raise ProviderError(
            provider.name,
            ProviderOutcome.ERROR,
            f"request failed: {redact_error_text(str(exc), secret)}",
            exc,
        ) from exc
    # Raised outside the handler so the URL-bearing HTTPError is not chained
    # as context; the sanitized cause is the only one attached.
    raise http_error from http_cause


def _decode_chat_response(
    response: Any,
    provider: ProviderConfig,
    api_key: str,
    on_delta: Callable[[str, str], None] | None,
) -> Any:
    """Decode a chat-completions response delivered as SSE or as one JSON body."""
    content_type = str(response.headers.get("Content-Type", "")).casefold()
    if "text/event-stream" in content_type:
        _body, events = read_provider_sse(
            response,
            provider.name,
            lambda event: chat_stream_progress(event, on_delta),
        )
        return chat_stream_payload(provider, events, api_key=api_key)
    response_body = read_provider_response(response, provider.name)
    return json.loads(response_body.decode("utf-8"))


class ChatCompletionsTransport:
    """OpenAI-compatible chat-completions transport."""

    def classify_error(self, status: int, message: str) -> ProviderOutcome | None:
        return None

    @staticmethod
    def _build_body(
        provider: ProviderConfig,
        prompt: dict[str, Any],
        *,
        model: str | None = None,
        prompt_cache_key: str | None = None,
    ) -> dict[str, Any]:
        wire_prompt = (
            _strip_embedded_tool_schema(prompt) if provider.supports_native_tools else prompt
        )
        body: dict[str, Any] = {
            **wire_prompt,
            "model": model or provider.model,
            "stream": True,
            "stream_options": {"include_usage": True},
        }
        if isinstance(body.get("messages"), list):
            replay_native = provider.supports_native_tools and _should_replay_native_tools(prompt)
            body["messages"] = chat_wire_messages(
                body["messages"], replay_native_tools=replay_native
            )
        if provider.supports_native_tools and isinstance(body.get("tools"), list):
            # Internal tool schemas carry {name, description, parameters}; the
            # chat-completions wire format requires the function wrapper.
            raw_tools = cast(list[dict[str, Any]], body["tools"])
            if _codex_agent_tools(raw_tools):
                raw_tools = [*raw_tools, *NATIVE_CONTROL_TOOL_SCHEMAS]
            body["tools"] = chat_wire_tools(raw_tools)
        elif not provider.supports_native_tools:
            # The textual JSON action protocol is provider-neutral. Keep the
            # messages byte-identical while omitting native-only wire fields.
            body.pop("tools", None)
            body.pop("tool_choice", None)
        if provider.reasoning_effort:
            effort = provider.reasoning_effort.strip()
            if effort:
                body["reasoning_effort"] = effort
        if (
            provider.supports_prompt_cache_key
            and isinstance(prompt_cache_key, str)
            and prompt_cache_key
        ):
            body["prompt_cache_key"] = prompt_cache_key
        if supports_anthropic_cache_control(provider, model=model):
            body = inject_anthropic_cache_control(body)
        return body

    def post_sync(
        self,
        router: RouterTransportContext,
        provider: ProviderConfig,
        prompt: dict[str, Any],
        timeout_s: float,
        on_delta: Callable[[str, str], None] | None = None,
    ) -> RawResponse:
        scheme = _transport_scheme(
            provider, provider.base_url, "provider URL scheme must be http or https"
        )
        api_key = (
            provider.api_key
            if provider.api_key is not None
            else os.environ.get(provider.api_key_env, "")
        )
        if provider.auth is not AuthMode.NONE and not api_key:
            raise ProviderError(
                provider.name,
                ProviderOutcome.AUTH_ERROR,
                f"env var {provider.api_key_env!r} not set",
            )
        url = f"{provider.base_url.rstrip('/')}/chat/completions"
        cache_key = (
            (getattr(router, "cache_identity", "") or router.opencode_session_id)
            if provider.supports_prompt_cache_key
            else None
        )
        body = self._build_body(provider, prompt, prompt_cache_key=cache_key)
        data = json.dumps(body).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "User-Agent": provider.user_agent or USER_AGENT,
        }
        if is_opencode_destination(provider.base_url):
            headers["x-opencode-session"] = router.opencode_session_id
        if provider.auth is not AuthMode.NONE:
            headers["Authorization"] = f"Bearer {api_key}"
        request = urllib.request.Request(url, data=data, method="POST", headers=headers)
        opener = _fail_closed_opener(scheme)
        start = time.monotonic()
        payload = _exchange(
            router,
            provider,
            opener,
            request,
            timeout_s,
            api_key,
            lambda response: _decode_chat_response(response, provider, api_key, on_delta),
        )
        if not isinstance(payload, dict):
            raise ProviderError(
                provider.name, ProviderOutcome.ERROR, "malformed response: not a JSON object"
            )
        return RawResponse(payload, time.monotonic() - start)


class CodexResponsesTransport:
    """Codex-ChatGPT Responses-API transport, including SSE decoding."""

    def classify_error(self, status: int, message: str) -> ProviderOutcome | None:
        if status == 400 and codex_config_400(message):
            return ProviderOutcome.CONFIG_ERROR
        return None

    def post_sync(
        self,
        router: RouterTransportContext,
        provider: ProviderConfig,
        prompt: dict[str, Any],
        timeout_s: float,
        on_delta: Callable[[str, str], None] | None = None,
    ) -> RawResponse:
        """Codex-ChatGPT ``/backend-api/codex/responses`` transport (SSE).

        The endpoint is pinned to ``CODEX_CHATGPT_PROFILE`` (constructor-
        injectable for tests only; providers.json can never set it). The bearer
        token and optional account id come from the injected
        ``CredentialSource`` only — without one a codex provider fails closed
        with ``AUTH_ERROR``. The same fail-closed transport guards apply as on
        the chat path: no redirects, no plaintext http off loopback, no proxy
        on loopback. A summary router's request asks for low reasoning effort
        in-band (see :func:`codex_request_body`).
        """
        profile = router.codex_profile
        origin = str(profile.get("api_origin") or "").rstrip("/")
        path = str(profile.get("api_path") or "")
        _transport_scheme(
            provider, origin, "codex responses endpoint origin must be an absolute http(s) URL"
        )
        if not path.startswith("/"):
            raise ProviderError(
                provider.name,
                ProviderOutcome.AUTH_ERROR,
                "codex responses endpoint path must start with '/'",
            )
        credential = router.credential_source
        if credential is None:
            raise ProviderError(
                provider.name,
                ProviderOutcome.AUTH_ERROR,
                "provider requires auth 'codex_chatgpt' but no credential source is injected",
            )
        if not credential.access_token:
            raise ProviderError(
                provider.name,
                ProviderOutcome.AUTH_ERROR,
                "injected credential source carries an empty access token",
            )
        access_token = credential.access_token
        url = f"{origin}{path}"
        scheme = _transport_scheme(
            provider, url, "codex responses endpoint URL must be an absolute http(s) URL"
        )
        cache_key = router.codex_session_id if provider.supports_prompt_cache_key else None
        body = codex_request_body(
            provider,
            prompt,
            summary_low_effort=bool(getattr(router, "is_summary_router", False)),
            prompt_cache_key=cache_key,
        )
        data = json.dumps(body).encode("utf-8")
        headers: dict[str, str] = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {access_token}",
            "User-Agent": CODEX_USER_AGENT,
            "originator": CODEX_ORIGINATOR,
            "session-id": router.codex_session_id,
        }
        if credential.account_id:
            headers["ChatGPT-Account-Id"] = credential.account_id
        request = urllib.request.Request(url, data=data, method="POST", headers=headers)
        opener = _fail_closed_opener(scheme)
        start = time.monotonic()
        events = _exchange(
            router,
            provider,
            opener,
            request,
            timeout_s,
            access_token,
            lambda response: read_provider_sse(
                response,
                provider.name,
                lambda event: codex_stream_progress(event, on_delta),
            )[1],
        )
        payload, text, stream_error = _parse_codex_events(provider, events, access_token)
        if stream_error is not None:
            raise stream_error
        return CodexRawResponse(payload, time.monotonic() - start, text)


PROVIDER_TRANSPORTS: Mapping[Protocol, ProviderTransport] = {
    Protocol.CHAT_COMPLETIONS: ChatCompletionsTransport(),
    Protocol.CODEX_RESPONSES: CodexResponsesTransport(),
}
