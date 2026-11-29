"""Diffundo provider wire layer.

Bounded response/SSE readers, the stream-activity context variable, request
body builders, raw response decoders and the two protocol transports. A
transport reads its router only through ``RouterTransportContext``; this
module never imports the router.
"""

from __future__ import annotations

import contextvars
import copy
import http.client
import json
import os
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Iterator, Mapping, Sequence
from typing import Any, cast
from typing import Protocol as TypingProtocol
from urllib.parse import urlparse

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
    prompt_prefix_estimate_tokens,
    provider_cache_hit,
    tool_call_arguments,
    tool_call_name,
)
from .prompts import adapt_system_prompt_for_native_tools
from .provider_config import AuthMode, Protocol, is_loopback_host
from .schemas import NATIVE_CONTROL_TOOL_SCHEMAS, TOOL_SCHEMAS

STREAM_ACTIVITY_TOUCH: contextvars.ContextVar[Callable[[], None] | None] = (
    contextvars.ContextVar("_cambium_stream_activity_touch", default=None)
)


def touch_stream_activity() -> None:
    """Signal that the active streaming transport received fresh data."""
    callback = STREAM_ACTIVITY_TOUCH.get()
    if callback is not None:
        callback()


def read_provider_response(response: Any, provider: str) -> bytes:
    try:
        body = response.read(MAX_PROVIDER_RESPONSE_BYTES + 1)
    except http.client.IncompleteRead as exc:
        raise ProviderError(
            provider,
            ProviderOutcome.ERROR,
            "incomplete provider response",
            exc,
        ) from exc
    if len(body) > MAX_PROVIDER_RESPONSE_BYTES:
        raise ProviderError(
            provider,
            ProviderOutcome.ERROR,
            f"response exceeds {MAX_PROVIDER_RESPONSE_BYTES} byte limit",
        )
    return body


def notify_observer(
    callback: Callable[[Mapping[str, Any]], None] | None,
    event: Mapping[str, Any],
) -> None:
    """Keep read-only progress observers outside provider call correctness."""
    if callback is None:
        return
    try:
        callback(event)
    except Exception:
        pass


def notify_provider_error(
    callback: Callable[[ProviderError], None] | None,
    error: ProviderError,
) -> None:
    """Keep provider-error observers outside provider call correctness."""
    if callback is None:
        return
    try:
        callback(error)
    except Exception:
        pass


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
        try:
            value = json.loads(data)
        except (UnicodeDecodeError, json.JSONDecodeError):
            self.saw_invalid_event = True
            return
        if not isinstance(value, dict):
            self.saw_invalid_event = True
            return
        self.events.append(value)
        notify_observer(self._on_event, value)


def _read_sse_chunk(reader: Callable[[int], Any], provider: str, received: int) -> bytes:
    try:
        return cast(bytes, reader(min(16 * 1024, MAX_PROVIDER_RESPONSE_BYTES + 1 - received)))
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
        chunk = _read_sse_chunk(reader, provider, len(body))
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
    if scan.saw_post_done_data:
        raise ProviderError(
            provider,
            ProviderOutcome.ERROR,
            "malformed response: chat SSE stream contains data after terminal [DONE] event",
        )
    if scan.saw_invalid_event:
        raise ProviderError(
            provider,
            ProviderOutcome.ERROR,
            "malformed response: chat SSE stream contains invalid event data",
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
    cached = cached_tokens(usage)
    normalized = dict(usage)
    normalized.pop("cached_tokens", None)
    if cached is not None:
        normalized["cached_tokens"] = cached
    return normalized


# Providers without structural refusal fields pass refusal-like prose through as valid content.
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
            return CallResult(
                provider=provider.name,
                model=model,
                tier=provider.tier,
                content=content,
                latency_s=self.latency_s,
                usage=usage,
                estimated_cost_usd=estimate_cost(provider, usage),
                tool_calls=tool_calls,
                retry_after_s=retry_after_s,
                account_quota_owner=account_quota_owner,
                prompt_prefix_bytes=prompt_prefix_bytes(prompt),
                prompt_prefix_tokens_estimate=prompt_prefix_estimate_tokens(prompt),
                provider_cache_hit=provider_cache_hit(usage),
            )
        except ProviderError:
            raise
        except (AttributeError, IndexError, KeyError, TypeError, ValueError) as exc:
            raise ProviderError(
                provider.name,
                ProviderOutcome.ERROR,
                "malformed response: invalid response fields",
            ) from exc


class CodexRawResponse(RawResponse):
    """Parsed codex responses stream: the completed event plus the
    delta-assembled output text (``response.output_text.delta`` events)."""

    __slots__ = ("text",)

    def __init__(self, payload: dict[str, Any], latency_s: float, text: str) -> None:
        super().__init__(payload, latency_s)
        self.text = text

    def to_result(
        self,
        provider: ProviderConfig,
        prompt: dict[str, Any],
        *,
        retry_after_s: float | None = None,
        account_quota_owner: str | None = None,
    ) -> CallResult:
        try:
            usage = codex_usage(self.payload)
            response = self.payload.get("response")
            answer = _codex_answer(self.payload)
            phase = answer.get("phase") if answer is not None else None
            messages = tuple(
                {
                    "content": "".join(
                        part.get("text", "")
                        for part in item.get("content", [])
                        if isinstance(part, dict) and part.get("type") == "output_text"
                    ),
                    **({"phase": item["phase"]} if "phase" in item else {}),
                }
                for item in (response.get("output", []) if isinstance(response, dict) else [])
                if isinstance(item, dict) and item.get("type") == "message"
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
                for item in (response.get("output", []) if isinstance(response, dict) else [])
                if isinstance(item, dict) and item.get("type") == "function_call"
            )
            for call in calls:
                if tool_call_name(call) is None:
                    raise ValueError("function call has no name")
                tool_call_arguments(call)
            model = provider.model
            if isinstance(response, dict) and isinstance(response.get("model"), str):
                model = response["model"]
            return CallResult(
                provider=provider.name,
                model=model,
                tier=provider.tier,
                content=self.text,
                assistant_phase=phase if phase in {"commentary", "final_answer"} else None,
                assistant_messages=messages,
                tool_calls=calls or None,
                latency_s=self.latency_s,
                usage=usage,
                estimated_cost_usd=estimate_cost(provider, usage),
                retry_after_s=retry_after_s,
                account_quota_owner=account_quota_owner,
                prompt_prefix_bytes=prompt_prefix_bytes(prompt),
                prompt_prefix_tokens_estimate=prompt_prefix_estimate_tokens(prompt),
                provider_cache_hit=provider_cache_hit(usage),
            )
        except ProviderError:
            raise
        except (AttributeError, IndexError, KeyError, TypeError, ValueError) as exc:
            raise ProviderError(
                provider.name,
                ProviderOutcome.ERROR,
                "malformed response: invalid response fields",
            ) from exc


class NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Fail-closed: a provider completion endpoint must never redirect.

    urllib would otherwise replay the original request headers — including the
    Authorization Bearer — against the redirect target, bypassing the
    loopback/https transport guard. ``redirect_request`` raises an ``HTTPError``
    carrying the 3xx status so the caller classifies it as a ``ProviderError``
    and no follow-up request is ever made.
    """

    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: Any,
        code: int,
        msg: str,
        headers: Any,
        newurl: str,
    ) -> urllib.request.Request:
        raise urllib.error.HTTPError(
            req.full_url,
            code,
            "provider completion endpoints must not redirect",
            headers,
            fp,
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
    if isinstance(content, str):
        part_type = "output_text" if role == "assistant" else "input_text"
        parts = [{"type": part_type, "text": content}]
    elif isinstance(content, list):
        # Normalize chat-shaped parts: the responses endpoint requires
        # ``input_text`` on user/developer turns and ``output_text`` on
        # assistant turns (live-verified: the backend rejects input_text on
        # assistant items). Non-dict parts are dropped so a malformed item
        # can never poison the request.
        part_type = "output_text" if role == "assistant" else "input_text"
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


def _parse_canonical_tool_call_message(message: Mapping[str, Any]) -> list[dict[str, Any]] | None:
    if message.get("role") != "assistant" or message.get("tool_calls"):
        return None
    content = message.get("content")
    if not isinstance(content, str) or not content.startswith("{"):
        return None
    try:
        parsed = json.loads(content)
    except (json.JSONDecodeError, RecursionError):
        return None
    if (
        not isinstance(parsed, dict)
        or parsed.get("type") != "tool_call"
        or not isinstance(parsed.get("calls"), list)
        or not parsed["calls"]
    ):
        return None
    calls: list[dict[str, Any]] = []
    for entry in parsed["calls"]:
        if (
            not isinstance(entry, dict)
            or not isinstance(entry.get("name"), str)
            or not entry["name"]
            or not isinstance(entry.get("arguments"), dict)
        ):
            return None
        calls.append(entry)
    return calls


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
        if not (obs_content.startswith(expected_prefix) or obs_content.startswith("not executed:")):
            return None
        observations.append(obs_content)
    return observations


def _unwrap_canonical_finish_content(message: Mapping[str, Any]) -> str | None:
    if message.get("role") != "assistant":
        return None
    content = message.get("content")
    if not isinstance(content, str) or not content.startswith("{"):
        return None
    try:
        parsed = json.loads(content)
    except (json.JSONDecodeError, RecursionError):
        return None
    if (
        isinstance(parsed, dict)
        and parsed.get("type") == "finish"
        and isinstance(parsed.get("summary"), str)
        and parsed["summary"].strip()
    ):
        return parsed["summary"]
    return None


def chat_wire_messages(messages: list[Any], *, replay_native_tools: bool) -> list[Any]:
    result: list[Any] = []
    index = 0
    total = len(messages)
    while index < total:
        message = messages[index]
        if not isinstance(message, Mapping):
            result.append(message)
            index += 1
            continue
        if replay_native_tools:
            calls = _parse_canonical_tool_call_message(message)
            if calls is not None:
                observations = _paired_tool_observations(messages, index + 1, calls)
                if observations is not None:
                    wire_calls = []
                    tool_messages = []
                    for call_idx, (call, obs_text) in enumerate(
                        zip(calls, observations, strict=True)
                    ):
                        call_id = f"call_{index}_{call_idx}"
                        wire_calls.append(
                            {
                                "id": call_id,
                                "type": "function",
                                "function": {
                                    "name": call["name"],
                                    "arguments": json.dumps(
                                        call["arguments"],
                                        separators=(",", ":"),
                                        sort_keys=True,
                                    ),
                                },
                            }
                        )
                        tool_messages.append(
                            {
                                "role": "tool",
                                "tool_call_id": call_id,
                                "content": obs_text,
                            }
                        )
                    result.append({"role": "assistant", "content": "", "tool_calls": wire_calls})
                    result.extend(tool_messages)
                    index += 1 + len(calls)
                    continue
            finish_text = _unwrap_canonical_finish_content(message)
            if finish_text is not None:
                cleaned = {key: value for key, value in message.items() if key != "phase"}
                cleaned["content"] = finish_text
                result.append(cleaned)
                index += 1
                continue
        result.append({key: value for key, value in message.items() if key != "phase"})
        index += 1
    return result


def _codex_wire_input_items(
    messages: list[Any], *, replay_native_tools: bool
) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    index = 0
    total = len(messages)
    while index < total:
        message = messages[index]
        if not isinstance(message, Mapping):
            index += 1
            continue
        if replay_native_tools:
            calls = _parse_canonical_tool_call_message(message)
            if calls is not None:
                observations = _paired_tool_observations(messages, index + 1, calls)
                if observations is not None:
                    for call_idx, call in enumerate(calls):
                        items.append(
                            {
                                "type": "function_call",
                                "call_id": f"call_{index}_{call_idx}",
                                "name": call["name"],
                                "arguments": json.dumps(
                                    call["arguments"],
                                    separators=(",", ":"),
                                    sort_keys=True,
                                ),
                            }
                        )
                    for call_idx, obs_text in enumerate(observations):
                        items.append(
                            {
                                "type": "function_call_output",
                                "call_id": f"call_{index}_{call_idx}",
                                "output": obs_text,
                            }
                        )
                    index += 1 + len(calls)
                    continue
            finish_text = _unwrap_canonical_finish_content(message)
            if finish_text is not None:
                items.append(_codex_input_item({**message, "content": finish_text}))
                index += 1
                continue
        items.append(_codex_input_item(message))
        index += 1
    return items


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
        schemas = [json.dumps(tools, sort_keys=True)]
    elif "tools" not in prompt:
        if not _is_summary_control_prompt(messages):
            return dict(prompt)
        # CAST summaries omit top-level tools but inherit the worker system
        # head. Match only the worker's current permission-filtered schemas.
        worker_schemas = copy.deepcopy(TOOL_SCHEMAS)
        git_tool = next((tool for tool in worker_schemas if tool.get("name") == "git_op"), None)
        if git_tool is None:
            return dict(prompt)
        try:
            op_enum = git_tool["parameters"]["properties"]["op"]["enum"]
        except (KeyError, TypeError):
            return dict(prompt)
        if not isinstance(op_enum, list):
            return dict(prompt)
        # Mirrors worker.INSPECTION_GIT_OPS; a schema drift merely stops matching.
        git_tool["parameters"]["properties"]["op"]["enum"] = [
            operation for operation in op_enum if operation in {"status", "diff", "log"}
        ]
        schema_variants = (
            worker_schemas,
            [tool for tool in worker_schemas if tool.get("name") != "run_shell"],
        )
        schemas = [json.dumps(schema, sort_keys=True) for schema in schema_variants]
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
                    "parameters": tool.get(
                        "parameters", {"type": "object", "properties": {}}
                    ),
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


def codex_request_body(
    provider: ProviderConfig,
    prompt: dict[str, Any],
    *,
    model: str | None = None,
    summary_low_effort: bool = False,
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
    if summary_low_effort and (provider.reasoning_effort or "").strip().casefold() not in {
        "none",
        "low",
    }:
        low_reasoning = {"effort": "low"}
        if body["input"]:
            body["input"].insert(-1, {"type": "configuration_update", "reasoning": low_reasoning})
        else:
            body["reasoning"] = low_reasoning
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
        normalized["input_tokens_details"] = dict(input_details)
    output_details = usage.get("output_tokens_details")
    if isinstance(output_details, dict):
        normalized["output_tokens_details"] = dict(output_details)
    if usage.get("total_tokens") is not None:
        normalized["total_tokens"] = usage["total_tokens"]
    if cached is not None:
        normalized["cached_tokens"] = cached
    return normalized


def _codex_answer(payload: Mapping[str, Any]) -> dict[str, Any] | None:
    """Select the answer item, not a concatenation of commentary and answer."""
    response = payload.get("response", {})
    output = response.get("output", []) if isinstance(response, dict) else []
    messages = [item for item in output if isinstance(item, dict) and item.get("type") == "message"]
    final = [item for item in messages if item.get("phase") == "final_answer"]
    return (final or messages)[-1] if messages else None


def _codex_sse_events(stream: str) -> Iterator[dict[str, Any]]:
    """Yield the JSON object of every ``data:`` line, skipping non-events."""
    for line in stream.splitlines():
        if not line.startswith("data:"):
            continue
        data = line[len("data:") :].strip()
        if not data or data == "[DONE]":
            continue
        try:
            event = json.loads(data)
        except json.JSONDecodeError:
            continue
        if isinstance(event, dict):
            yield event


def _codex_event_error(event: Mapping[str, Any]) -> dict[str, Any] | None:
    """Return the error object of an ``error`` or ``response.failed`` event."""
    if event.get("type") == "response.failed":
        response = event.get("response")
        error = response.get("error") if isinstance(response, dict) else None
    else:
        error = event.get("error")
    return error if isinstance(error, dict) else None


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
            key = str(event.get("item_id", event.get("output_index", 0)))
            text_parts.setdefault(key, []).append(delta)
    elif event_type in {"response.output_item.added", "response.output_item.done"}:
        item = event.get("item")
        if isinstance(item, dict) and item.get("type") in {"message", "function_call"}:
            key = str(item.get("id", event.get("output_index", 0)))
            output_items[key] = item
    elif event_type == "response.function_call_arguments.done":
        key = str(event.get("item_id", event.get("output_index", 0)))
        if key in output_items:
            output_items[key] = {**output_items[key], "arguments": event.get("arguments")}


def _backfill_codex_output(
    completed: dict[str, Any],
    text_parts: Mapping[str, list[str]],
    output_items: Mapping[str, dict[str, Any]],
) -> None:
    """Restore streamed output items when the completed event omits them."""
    response = completed.get("response")
    if isinstance(response, dict) and not response.get("output") and output_items:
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


def parse_codex_sse(
    provider: ProviderConfig, stream: str, access_token: str
) -> tuple[dict[str, Any], str, ProviderError | None]:
    """Parse a codex SSE stream into (completed event, assembled text, error).

    Text is assembled from ``response.output_text.delta`` events; the final
    ``response.completed`` event carries the full response incl. usage. An
    in-stream ``error`` or ``response.failed`` event short-circuits with a
    classified ``ProviderError``; a stream that ends without completion is
    malformed.
    """
    text_parts: dict[str, list[str]] = {}
    output_items: dict[str, dict[str, Any]] = {}
    completed: dict[str, Any] | None = None
    stream_error: ProviderError | None = None
    for event in _codex_sse_events(stream):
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
        text = "".join(
            part.get("text", "")
            for part in answer.get("content", [])
            if isinstance(part, dict) and part.get("type") == "output_text"
        )
    return completed, text, None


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
        reasoning = delta.get("reasoning_content", delta.get("reasoning"))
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
    return ProviderError(provider.name, ProviderOutcome.ERROR, message)


def _stream_index(
    provider: ProviderConfig, item: Mapping[str, Any], default: int, message: str
) -> int:
    """Return an item's non-negative ``index``, or ``default`` when absent."""
    if "index" not in item:
        return default
    index = item["index"]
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
        raise _chat_stream_malformed(
            provider, "malformed response: chat stream has invalid choices"
        )
    if any(not isinstance(choice, Mapping) for choice in choices):
        raise _chat_stream_malformed(
            provider, "malformed response: chat stream contains an invalid completion choice"
        )
    if len(choices) > 1:
        raise _chat_stream_malformed(
            provider, "malformed response: chat stream contains multiple completion choices"
        )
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
        index = _stream_index(
            provider, choice, 0, "malformed response: chat stream has an invalid choice index"
        )
        if self.choice_index is None:
            self.choice_index = index
        elif index != self.choice_index:
            raise _chat_stream_malformed(
                provider,
                "malformed response: chat stream contains multiple completion choice indexes",
            )
        raw_finish_reason = choice.get("finish_reason")
        has_delta = "delta" in choice
        delta = choice.get("delta")
        if has_delta and not isinstance(delta, Mapping):
            raise _chat_stream_malformed(
                provider, "malformed response: chat stream has an invalid choice delta"
            )
        if self.finish_reason is not None:
            if raw_finish_reason is not None or (has_delta and delta):
                raise _chat_stream_malformed(
                    provider,
                    "malformed response: chat stream contains data after terminal finish_reason",
                )
            return
        if raw_finish_reason is not None:
            if not isinstance(raw_finish_reason, str) or not raw_finish_reason.strip():
                raise _chat_stream_malformed(
                    provider, "malformed response: chat stream has an invalid finish_reason"
                )
            self.finish_reason = raw_finish_reason
        if has_delta:
            self._add_delta(cast(Mapping[str, Any], delta))

    def _add_delta(self, delta: Mapping[str, Any]) -> None:
        provider = self.provider
        piece = _optional_stream_str(
            provider, delta, "content", "malformed response: chat stream has invalid content delta"
        )
        if piece is not None:
            self.content.append(piece)
        refusal_piece = _optional_stream_str(
            provider, delta, "refusal", "malformed response: chat stream has invalid refusal delta"
        )
        if refusal_piece:
            self.refusal = (self.refusal or "") + refusal_piece
        raw_calls = delta.get("tool_calls")
        if raw_calls is None:
            return
        if not isinstance(raw_calls, list):
            raise _chat_stream_malformed(
                provider, "malformed response: chat stream has invalid tool_calls"
            )
        seen_call_indexes: set[int] = set()
        for position, raw_call in enumerate(raw_calls):
            self._add_tool_call(position, raw_call, seen_call_indexes)

    def _add_tool_call(self, position: int, raw_call: Any, seen_call_indexes: set[int]) -> None:
        provider = self.provider
        if not isinstance(raw_call, Mapping):
            raise _chat_stream_malformed(
                provider, "malformed response: chat stream has an invalid tool call"
            )
        index = _stream_index(
            provider,
            raw_call,
            position,
            "malformed response: chat stream has an invalid tool call index",
        )
        if index in seen_call_indexes:
            raise _chat_stream_malformed(
                provider, "malformed response: chat stream has duplicate tool call indexes"
            )
        seen_call_indexes.add(index)
        call = self.tool_calls.setdefault(
            index,
            {
                "id": raw_call.get("id"),
                "type": raw_call.get("type", "function"),
                "function": {"name": "", "arguments": ""},
            },
        )
        if raw_call.get("id"):
            call["id"] = raw_call["id"]
        function = raw_call.get("function")
        if function is None:
            return
        if not isinstance(function, Mapping):
            raise _chat_stream_malformed(
                provider, "malformed response: chat stream has an invalid tool call function"
            )
        name = _optional_stream_str(
            provider,
            function,
            "name",
            "malformed response: chat stream has an invalid tool call name",
        )
        if name:
            current = str(call["function"].get("name", ""))
            call["function"]["name"] = (
                name if not current or name.startswith(current) else current + name
            )
        arguments = _optional_stream_str(
            provider,
            function,
            "arguments",
            "malformed response: chat stream has invalid tool call arguments",
        )
        if arguments is not None:
            call["function"]["arguments"] += arguments

    def payload(self) -> dict[str, Any]:
        provider = self.provider
        tool_calls = self.tool_calls
        if not self.saw_choice:
            raise _chat_stream_malformed(
                provider, "malformed response: chat stream has no completion choices"
            )
        if self.finish_reason is None:
            raise _chat_stream_malformed(
                provider, "malformed response: chat stream has no terminal finish_reason"
            )
        if self.finish_reason in {"tool_calls", "function_call"} and not tool_calls:
            raise _chat_stream_malformed(
                provider,
                "malformed response: chat stream tool-call finish_reason has no tool calls",
            )
        message: dict[str, Any] = {
            "role": "assistant",
            "content": "".join(self.content) if self.content else (None if tool_calls else ""),
        }
        if self.refusal:
            message["refusal"] = self.refusal
        if tool_calls:
            message["tool_calls"] = [tool_calls[index] for index in sorted(tool_calls)]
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
    parsed = urlparse(url)
    scheme = parsed.scheme.lower()
    if scheme not in ("http", "https"):
        raise ProviderError(provider.name, ProviderOutcome.AUTH_ERROR, invalid_scheme_message)
    if scheme == "http" and not is_loopback_host(parsed.hostname or ""):
        raise ProviderError(
            provider.name,
            ProviderOutcome.AUTH_ERROR,
            "http transport is allowed only for loopback hosts; remote providers require https",
        )
    return scheme


def _fail_closed_opener(scheme: str) -> urllib.request.OpenerDirector:
    """Build the provider opener.

    Fail-closed transport: never follow a provider redirect (urllib would
    replay the Authorization header against the redirect target), and never
    route loopback http through a proxy (HTTP_PROXY would capture the
    Authorization Bearer). https remote providers keep normal proxy behavior.
    """
    handlers: list[urllib.request.BaseHandler] = [NoRedirectHandler()]
    if scheme == "http":
        handlers.append(urllib.request.ProxyHandler({}))
    return urllib.request.build_opener(*handlers)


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
            parse_retry_after(exc.headers) if status in (403, 429, 503, 529) else None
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
        raise ProviderError(provider.name, outcome, f"transport error: {reason}", exc) from exc
    except TimeoutError as exc:
        raise ProviderError(
            provider.name,
            ProviderOutcome.TIMEOUT,
            f"timeout after {timeout_s}s",
            exc,
        ) from exc
    except (OSError, ValueError) as exc:
        raise ProviderError(
            provider.name, ProviderOutcome.ERROR, f"request failed: {exc}", exc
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
        provider: ProviderConfig, prompt: dict[str, Any], *, model: str | None = None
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
        body = self._build_body(provider, prompt)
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
        scheme = _transport_scheme(
            provider, origin, "codex responses endpoint origin must be an absolute http(s) URL"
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
        body = codex_request_body(
            provider,
            prompt,
            summary_low_effort=bool(getattr(router, "is_summary_router", False)),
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
        stream = _exchange(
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
            )[0].decode("utf-8"),
        )
        payload, text, stream_error = parse_codex_sse(provider, stream, access_token)
        if stream_error is not None:
            raise stream_error
        return CodexRawResponse(payload, time.monotonic() - start, text)


PROVIDER_TRANSPORTS: Mapping[Protocol, ProviderTransport] = {
    Protocol.CHAT_COMPLETIONS: ChatCompletionsTransport(),
    Protocol.CODEX_RESPONSES: CodexResponsesTransport(),
}
