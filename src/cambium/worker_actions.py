"""Agent action parsing, usage telemetry, prompt/fork assembly, and stall detection.

Lower-layer module owned by :mod:`cambium.worker` with zero upward imports.
Depends only on stdlib, :mod:`cambium.worker_config`, and lower-layer core modules.
"""

from __future__ import annotations

import copy
import hashlib
import json
import math
import re
import shlex
from collections import deque
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from typing import Any, TypeGuard

from cambium.checkpoints import (
    INSPECTION_GIT_OPS,
    MAX_OBSERVATION_BYTES,
    MAX_RESPONSE_TOTAL_BYTES,
    MAX_TOOL_CALLS_PER_BATCH,
    ContextCheckpoint,
    ContextForkError,
    canonical_json_bytes,
    cap_utf8,
    load_epoch_checkpoint,
    messages_sha256,
    sha256_hex,
    task_message,
)
from cambium.checkpoints import (
    exposed_tool_schemas as _checkpoint_exposed_tool_schemas,
)
from cambium.diffundo import (
    AllProvidersFailed,
    CallResult,
    Diffundo,
    ProviderError,
    ProviderOutcome,
    prompt_prefix_bytes,
    validate_prompt_structure,
)
from cambium.prompts import coding_prompt
from cambium.schemas import (
    FINISH_ACTION_SCHEMA,
    NATIVE_CONTROL_TOOL_SCHEMAS,
    TOOL_SCHEMAS,
    validate_tool_call,
)
from cambium.summary_trunk import (
    SUMMARY_CONTROL_CLOSE,
    SUMMARY_CONTROL_OPEN,
    SummaryTrunkError,
    partition_summary_trunk,
)
from cambium.tools import READ_BATCH_MAX_FILES, ToolResult
from cambium.worker_config import (
    MAX_ACTION_CONTENT_BYTES,
    MAX_ENVELOPE_FIELD_CHARS,
    TRANSCRIPT_KEEP_TURNS,
    AgentConfig,
    bounded_text,
    user_response,
    user_summary,
)

# Content identities keep repeated reads from masquerading as progress without
# retaining unbounded tool output.
MAX_PROGRESS_CONTENT_BYTES = 256 * 1024

# Start synthesis before the token budget edge so a bounded terminal response
# can still be produced instead of discarding the action that crossed the edge.
SOFT_TOKEN_CAP_RATIO = 0.9
FINAL_SYNTHESIS_HEADROOM_RATIO = 0.1
FINAL_SYNTHESIS_MIN_HEADROOM_TOKENS = 4_000
FINAL_SYNTHESIS_DIRECTIVE = (
    "Budget nearly exhausted. Complete the current step and its verification; "
    "do not start new work or delegate. Then return finish. Default the user-facing summary to "
    "one sentence: outcome plus only a material change, meaningful check, or blocker. Omit tool "
    "names, commands, hashes, routine paths, lint chatter, and task restatement. Set "
    "objective_met=false when the task is incomplete."
)
REPEATED_EVIDENCE_DIRECTIVE = (
    "The completed read matched a prior successful result for the same evidence scope. "
    "If that earlier result is still visible and covers the task, return finish now. Otherwise "
    "read only the missing or changed context; do not reopen unchanged evidence."
)
REPEATED_EVIDENCE_FINALIZATION_DIRECTIVE = (
    "The completed read matched a prior successful result for the same evidence scope. "
    "If available evidence covers the objective, finish now. Otherwise complete only the current "
    "step and any missing or changed context or bounded verification needed for correctness, "
    "within the remaining turn, token, and wall limits; do not repeat covered reads or start "
    "unrelated work. Then finish truthfully, setting objective_met=false and stating the blocker "
    "if those limits prevent completion."
)
REPLAY_CONTROL_MESSAGES = frozenset(
    {REPEATED_EVIDENCE_DIRECTIVE, REPEATED_EVIDENCE_FINALIZATION_DIRECTIVE}
)

# Read-only calls whose returned evidence can establish progress. Keep this
# separate from the file-read set because the latter also drives transcript
# compaction by path.
EVIDENCE_READ_TOOL_NAMES = frozenset(
    {
        "read_file",
        "read_batch",
        "repo_query",
        "branch_history",
        "inspect_state",
    }
)
EDIT_TOOL_NAMES = frozenset({"edit_file", "write_file"})
# These calls can mutate the worktree or launch an opaque process.  Their
# lifecycle is persisted by the supervisor before execution and before the
# following turn checkpoint is published.  Pure reads stay on the cheap path.
EFFECTFUL_TOOL_NAMES = frozenset({"run_shell", "write_file", "edit_file", "git_op"})
# Allowlist, not a denylist: a batch runs concurrently only when EVERY call is
# a known read-only tool. Anything new or unknown defaults to sequential.
CONCURRENT_TOOL_NAMES = frozenset(
    {
        "read_file",
        "read_batch",
        "repo_query",
        "branch_history",
        "inspect_state",
    }
)

_USAGE_COUNT_FIELDS = frozenset(
    {
        "prompt_tokens",
        "completion_tokens",
        "total_tokens",
        "input_tokens",
        "output_tokens",
        "cached_tokens",
    }
)
# Per-call provider evidence can express disjoint input/cache buckets. Keep
# these counters without folding them into existing budget/cumulative aliases.
_USAGE_EVIDENCE_COUNT_FIELDS = _USAGE_COUNT_FIELDS | {
    "cache_read_input_tokens",
    "cache_creation_input_tokens",
}

_ALL_TOOL_NAMES = frozenset(schema["name"] for schema in TOOL_SCHEMAS)
_TOOL_PROPERTIES_BY_NAME: dict[str, frozenset[str]] = {
    schema["name"]: frozenset(schema["parameters"]["properties"]) for schema in TOOL_SCHEMAS
}
_GIT_SCHEMA_OPS: frozenset[str] = frozenset(
    next(schema for schema in TOOL_SCHEMAS if schema["name"] == "git_op")["parameters"][
        "properties"
    ]["op"]["enum"]
)
_DISALLOWED_GIT_OPS: frozenset[str] = _GIT_SCHEMA_OPS - INSPECTION_GIT_OPS
_NATIVE_CONTROL_SCHEMAS = {schema["name"]: schema for schema in NATIVE_CONTROL_TOOL_SCHEMAS}
_FINISH_CONFLICTING_KEYS = frozenset({"calls", "name", "arguments", "tool_calls"})
_MIN_PROSE_FINISH_CHARS = 20
_PROSE_PREAMBLE_RE = re.compile(
    r"^(?:let me|i(?:'ll| will| am going to)|next,?\s+i(?:'ll| will)|"
    r"first,?\s+i(?:'ll| will)|now\s+(?:let me|i(?:'ll| will))|sure,?\s+let me)\b",
    re.IGNORECASE,
)
_PROSE_JSON_ACTION_MARKERS = (
    '"type":"tool_call"',
    '"type": "tool_call"',
    '"calls":[',
    '"calls": [',
    '"type":"finish"',
    '"type": "finish"',
)
_STRICT_ACTION_DECODER = json.JSONDecoder()
_LENIENT_ACTION_DECODER = json.JSONDecoder(strict=False)
_FENCED_ACTION_RE = re.compile(r"^```[A-Za-z0-9_-]*\r?\n(.*)\r?\n?```\s*$", re.DOTALL)
_OBSERVATION_HEADER_RE = re.compile(r"\Atool (?P<name>[a-z_]+) ok=(?P<ok>True|False)\n")

_READ_RESULT_HEADER_RE = re.compile(r"(?m)^--- [^\r\n]* ---\r?\n")
_READ_WINDOW_RE = re.compile(
    r"^showing lines (?P<start>[0-9]+)-(?P<end>[0-9]+) of "
    r"(?P<at_least>at least )?(?P<total>[0-9]+)(?: lines?)?\r?\n"
)
_EMPTY_READ_WINDOW_RE = re.compile(r"^showing no lines from [0-9]+; file has 0 lines?\r?\n$")
# ``branch_history`` and ``inspect_state`` include a projection of the
# worker's own event bookkeeping.  Keep the projection useful for progress
# detection, but do not let counters and the latest evidence query itself
# masquerade as new evidence.
_BRANCH_HISTORY_COUNT_RE = re.compile(r"^tool_calls=([0-9]+)$")
_BRANCH_HISTORY_TOOL_ROW_RE = re.compile(r"^tool:[^\s]+(?:\s+.*)?$")
_BRANCH_HISTORY_TOOL_FIELD_RE = re.compile(r"(?:^|\s)tool=([^\s]+)")
_BRANCH_HISTORY_BRANCH_COUNTER_RE = re.compile(r"\s+(?:tools|turn)=[0-9]+(?=\s|$)")
_BRANCH_HISTORY_BRANCH_REF_RE = re.compile(r"^(branch:[^\s]+)")
_BRANCH_HISTORY_COUNTER_VALUE_RE = re.compile(r"\s+(tools|turn)=([0-9]+)(?=\s|$)")
_SITUATION_HEADER_BOOKKEEPING_RE = re.compile(r'\s+(?:source_watermark|frame_sha256)="[^"]*"')
_SITUATION_SCALAR_RE = re.compile(r"^(\s+)([a-z_]+):\s*(.*)$")


# ---------------------------------------------------------------------------
# Tool exposure, permission checks, and action parsing / normalization
# ---------------------------------------------------------------------------


def exposed_tool_schemas(config: AgentConfig) -> list[dict[str, Any]]:
    """Schemas offered to the model; shell permission is filtered."""
    return _checkpoint_exposed_tool_schemas(config.shell_permission)


def permission_denied(name: str, args: dict[str, Any], config: AgentConfig) -> str | None:
    if name == "git_op":
        op = args.get("op")
        if isinstance(op, str) and op in _DISALLOWED_GIT_OPS:
            return f"git_op is restricted to inspection operations {sorted(INSPECTION_GIT_OPS)!r}"
    return None


def normalize_git_op_arguments(arguments: Mapping[str, Any]) -> dict[str, Any]:
    """Default omitted ``args`` and infer obvious read-only ``op`` prefixes."""
    normalized = dict(arguments)
    if "args" not in normalized:
        normalized["args"] = ""
    raw_args = normalized.get("args")
    if not isinstance(raw_args, str):
        return normalized
    op = normalized.get("op")
    if op is None or op == "":
        try:
            tokens = shlex.split(raw_args)
        except ValueError:
            return normalized
        if len(tokens) >= 2 and tokens[0] == "git" and tokens[1] in INSPECTION_GIT_OPS:
            normalized["op"] = tokens[1]
            normalized["args"] = shlex.join(tokens[2:])
        elif tokens and tokens[0] in INSPECTION_GIT_OPS:
            normalized["op"] = tokens[0]
            normalized["args"] = shlex.join(tokens[1:])
    return normalized


def is_evidence_read_call(call: Mapping[str, Any]) -> bool:
    """Return whether one normalized call observes bounded read-only evidence."""
    name = call.get("name")
    if name in EVIDENCE_READ_TOOL_NAMES:
        return True
    arguments = call.get("arguments")
    operation = arguments.get("op") if isinstance(arguments, Mapping) else None
    return name == "git_op" and isinstance(operation, str) and operation in INSPECTION_GIT_OPS


def _action_keys(parsed: dict[str, Any], required: frozenset[str]) -> bool:
    """Exactly ``required`` keys plus at most an optional ``thought`` field."""
    allowed = required | {"thought"}
    return required <= parsed.keys() and parsed.keys() <= allowed


def _repair_tool_batch_closer(text: str) -> tuple[Any, int] | None:
    """Normalize one observed provider typo without guessing action semantics."""
    if not (
        text.startswith('{"type":"tool_call","calls":[') or text.startswith('{"calls":[')
    ) or not text.endswith("}]}]}"):
        return None
    repaired = text[:-5] + "}}]}"
    try:
        parsed, end = _STRICT_ACTION_DECODER.raw_decode(repaired)
    except json.JSONDecodeError:
        return None
    if (
        end != len(repaired)
        or not isinstance(parsed, dict)
        or not isinstance(parsed.get("calls"), list)
    ):
        return None
    for call in parsed["calls"]:
        if not isinstance(call, dict):
            return None
        name = call.get("name")
        arguments = call.get("arguments")
        if name in CONCURRENT_TOOL_NAMES:
            continue
        op = arguments.get("op") if isinstance(arguments, dict) else call.get("op")
        if name == "git_op" and op in INSPECTION_GIT_OPS:
            continue
        return None
    return parsed, len(text)


def _decode_action_json(text: str) -> tuple[Any, int]:
    """Decode one action, tolerating raw controls and one observed batch-closer typo."""
    try:
        return _STRICT_ACTION_DECODER.raw_decode(text)
    except json.JSONDecodeError as strict_error:
        try:
            return _LENIENT_ACTION_DECODER.raw_decode(text)
        except json.JSONDecodeError:
            repaired = _repair_tool_batch_closer(text)
            if repaired is not None:
                return repaired
            raise strict_error from None


def _complete_delegates(calls: list[dict[str, Any]]) -> list[dict[str, Any]]:
    from cambium.child_policy import complete_child_policy

    siblings = sum(call["name"] == "delegate" for call in calls)
    for call in calls:
        if call["name"] == "git_op":
            call["arguments"] = normalize_git_op_arguments(call["arguments"])
            continue
        if call["name"] != "delegate":
            continue
        arguments = dict(call["arguments"])
        if isinstance(arguments.get("spec"), dict):
            arguments["spec"] = complete_child_policy(
                arguments["spec"],
                siblings=siblings,
                read_only=arguments.get("kind") == "investigation",
            )
        arguments.setdefault("kind", "feature")
        call["arguments"] = arguments
    return calls


def _has_only_call_keys(raw_call: Mapping[str, Any]) -> bool:
    """Allow required name/arguments plus harmless provider metadata (type/id)."""
    keys = set(raw_call)
    if not {"name", "arguments"}.issubset(keys):
        return False
    extra = keys - {"name", "arguments"}
    if not extra <= {"type", "id"}:
        return False
    if "type" in extra and raw_call["type"] not in {"tool_call", "function"}:
        return False
    if "id" in extra and not isinstance(raw_call["id"], str):
        return False
    return True


def _coerce_flat_read_call(raw_call: dict[str, Any]) -> dict[str, Any] | None:
    """Accept flat top-level arguments only for known read-only tools."""
    name = raw_call.get("name")
    if "arguments" in raw_call or not isinstance(name, str):
        return None
    is_read_only = name in CONCURRENT_TOOL_NAMES or (
        name == "git_op" and raw_call.get("op") in INSPECTION_GIT_OPS
    )
    if not is_read_only:
        return None
    ignored = {"name"}
    if raw_call.get("type") in {"tool_call", "function"}:
        ignored.add("type")
    if isinstance(raw_call.get("id"), str):
        ignored.add("id")
    return {
        "name": name,
        "arguments": {key: value for key, value in raw_call.items() if key not in ignored},
    }


def _salvage_misplaced_call_kwargs(raw_call: dict[str, Any]) -> dict[str, Any] | None:
    """Fold misplaced schema kwargs (e.g. timeout_s beside arguments) into arguments."""
    name = raw_call.get("name")
    arguments = raw_call.get("arguments")
    if not isinstance(name, str) or name not in _TOOL_PROPERTIES_BY_NAME:
        return None
    if not isinstance(arguments, dict):
        return None
    allowed_props = _TOOL_PROPERTIES_BY_NAME[name]
    merged = dict(arguments)
    for key, value in raw_call.items():
        if key in {"name", "arguments"}:
            continue
        if key == "type" and value in {"tool_call", "function"}:
            continue
        if key == "id" and isinstance(value, str):
            continue
        if key not in allowed_props or key in merged:
            return None
        merged[key] = value
    return {"name": name, "arguments": merged}


def _normalize_batch_call_entry(
    raw_call: Any, index: int
) -> tuple[dict[str, Any] | None, list[str]]:
    if not isinstance(raw_call, dict):
        return None, [f"tool_call calls[{index}] must be an object"]
    if not _has_only_call_keys(raw_call):
        coerced = _coerce_flat_read_call(raw_call) or _salvage_misplaced_call_kwargs(raw_call)
        if coerced is None:
            return None, [f"tool_call calls[{index}] must carry exactly name/arguments"]
        raw_call = coerced
    name = raw_call.get("name")
    arguments = raw_call.get("arguments")
    entry_errors: list[str] = []
    if not isinstance(name, str) or not name:
        entry_errors.append("name must be a non-empty string")
    elif name not in _ALL_TOOL_NAMES:
        entry_errors.append(f"unknown tool: {name!r}")
    if not isinstance(arguments, dict):
        entry_errors.append("arguments must be an object")
    if entry_errors:
        return None, [f"tool_call calls[{index}] {error}" for error in entry_errors]
    return {"name": name, "arguments": arguments}, []


def normalize_tool_calls(action: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Validate a tool action's call shape and return calls in input order."""
    if "calls" in action:
        raw_calls = action.get("calls")
        if not isinstance(raw_calls, list):
            raise ValueError("tool_call calls must be an array")
        if not raw_calls:
            raise ValueError("tool_call calls must be a non-empty array")
        if len(raw_calls) > MAX_TOOL_CALLS_PER_BATCH:
            raise ValueError(
                f"tool_call calls[{len(raw_calls)}] exceeds the maximum of "
                f"{MAX_TOOL_CALLS_PER_BATCH} calls per batch"
            )
        normalized: list[dict[str, Any]] = []
        errors: list[str] = []
        for index, raw_call in enumerate(raw_calls):
            entry, entry_errors = _normalize_batch_call_entry(raw_call, index)
            if entry_errors:
                errors.extend(entry_errors)
            elif entry is not None:
                normalized.append(entry)
        if errors:
            raise ValueError("; ".join(errors))
        return _complete_delegates(normalized)

    name = action.get("name")
    arguments = action.get("arguments")
    if not isinstance(name, str) or not name:
        raise ValueError("tool_call name must be a non-empty string")
    if not isinstance(arguments, dict):
        raise ValueError("tool_call arguments must be an object")
    if name not in _ALL_TOOL_NAMES:
        raise ValueError(f"unknown tool: {name!r}")
    return _complete_delegates([{"name": name, "arguments": arguments}])


def _decode_single_action_object(content: str) -> dict[str, Any]:
    text = content.strip()
    if not text:
        raise ValueError("empty agent action")
    if len(text.encode("utf-8")) > MAX_RESPONSE_TOTAL_BYTES:
        raise ValueError("agent action exceeds the response resource limit")
    fence = _FENCED_ACTION_RE.match(text)
    if fence:
        text = fence.group(1)
    try:
        parsed, end = _decode_action_json(text)
    except (json.JSONDecodeError, UnicodeDecodeError, RecursionError) as exc:
        raise ValueError(f"action is not valid JSON: {exc}") from None
    if isinstance(parsed, list):
        if len(parsed) != 1 or not isinstance(parsed[0], dict):
            raise ValueError("agent action must be exactly one JSON object")
        parsed = parsed[0]
    if not isinstance(parsed, dict):
        raise ValueError("agent action must be exactly one JSON object")
    if text[end:].strip():
        raise ValueError("agent action must be exactly one JSON object (no trailing content)")
    return parsed


def _parse_finish_action(parsed: dict[str, Any]) -> dict[str, Any]:
    if not {"type", "summary", "objective_met"} <= parsed.keys() or (
        parsed.keys() & _FINISH_CONFLICTING_KEYS
    ):
        raise ValueError(
            "finish must carry exactly type/summary/objective_met (plus optional thought)"
        )
    core = {key: parsed[key] for key in ("type", "summary", "objective_met")}
    schema_errors = validate_tool_call(FINISH_ACTION_SCHEMA, core)
    if schema_errors:
        raise ValueError(schema_errors[0])
    summary = core["summary"]
    if not isinstance(summary, str) or not summary.strip():
        raise ValueError("finish summary must be a non-empty string")
    return {
        "type": "finish",
        "summary": user_response(summary),
        "objective_met": core["objective_met"],
    }


def parse_agent_action(content: str) -> dict[str, Any]:
    """Strictly parse ONE agent action; the response must be exactly one
    top-level JSON object, or one top-level array containing exactly one
    action object.  Any prose, trailing JSON, or concatenated actions are
    rejected (the owner overrode trailing-prose tolerance).
    Raises ``ValueError`` on any deviation.

    Exactly one well-formed markdown fence wrapping the action is unwrapped
    first (```` ```json ... ``` ```` or a bare ```` ``` ... ``` ```` fence);
    the body must still be exactly one JSON object or one singleton array of
    one action object.  Anything that does not match that full fenced shape
    (prose outside the fence, two fences, an unclosed fence) is rejected
    unchanged.

    Accepted shapes (each may optionally carry a ``thought`` field for
    reasoning; the action fields themselves must be exact):
        {"type": "tool_call", "calls": [{"name": <schema name>, "arguments": {...}}, ...]}
        {"type": "finish", "summary": <non-empty str>, "objective_met": <boolean>}

    The legacy tool-call shape with top-level ``name``/``arguments`` is also
    accepted and normalized to one entry in ``calls``.
    """
    parsed = _decode_single_action_object(content)
    # The tool schema already identifies name/arguments; a redundant type tag
    # must not cost a repair request. Ambiguous/extra fields still fail below.
    if "type" not in parsed and ("calls" in parsed or "name" in parsed):
        parsed["type"] = "tool_call"
    action_type = parsed.get("type")
    if action_type == "tool_call":
        if "calls" in parsed:
            required = frozenset({"type", "calls"})
            shape = "type/calls"
        else:
            required = frozenset({"type", "name", "arguments"})
            shape = "type/name/arguments"
        if not _action_keys(parsed, required):
            raise ValueError(f"tool_call must carry exactly {shape} (plus optional thought)")
        calls = normalize_tool_calls(parsed)
        return {"type": "tool_call", "calls": calls}
    if action_type == "finish":
        return _parse_finish_action(parsed)
    raise ValueError(f"unknown agent action type: {action_type!r}")


def tool_observation(name: str, result: ToolResult) -> str:
    body = result.output
    if not result.ok and result.error:
        body = f"{result.error}\n{body}" if body else result.error
    return bounded_text(f"tool {name} ok={result.ok}\n{body}", MAX_OBSERVATION_BYTES)


def _parse_native_call_entry(call: Any, index: int) -> dict[str, Any]:
    function = call.get("function") if isinstance(call, dict) else None
    if not isinstance(function, dict):
        raise ValueError(f"provider native tool call {index} has no function object")
    name = function.get("name")
    if "arguments" not in function:
        raise ValueError(f"provider native tool call {index} has no arguments object")
    arguments = function["arguments"]
    if not isinstance(name, str) or not name:
        raise ValueError(f"provider native tool call {index} has no function name")
    if isinstance(arguments, str):
        try:
            arguments = json.loads(arguments)
        except (json.JSONDecodeError, RecursionError) as exc:
            raise ValueError(
                f"provider native tool call {index} arguments are invalid JSON"
            ) from exc
    if not isinstance(arguments, dict):
        raise ValueError(f"provider native tool call {index} arguments must be an object")
    return {"name": name, "arguments": arguments}


def native_tool_action(result: CallResult) -> dict[str, Any] | None:
    """Translate provider-native function calls to one canonical Cambium action."""
    calls = getattr(result, "tool_calls", None)
    if not calls:
        return None
    normalized = [_parse_native_call_entry(call, index) for index, call in enumerate(calls)]

    control_calls = [call for call in normalized if call["name"] in _NATIVE_CONTROL_SCHEMAS]
    if control_calls:
        if len(normalized) != 1:
            raise ValueError("provider native control action cannot be mixed with other calls")
        control = control_calls[0]
        control_args = control["arguments"]
        if control_args.keys() & _FINISH_CONFLICTING_KEYS:
            raise ValueError("provider native control action cannot carry tool-call fields")
        core_args = {
            key: control_args[key] for key in ("summary", "objective_met") if key in control_args
        }
        schema = _NATIVE_CONTROL_SCHEMAS[control["name"]]
        validation_errors = validate_tool_call(schema, core_args)
        if validation_errors:
            raise ValueError(f"provider native control action {validation_errors[0]}")
        return {
            "type": "finish",
            "summary": user_response(core_args["summary"]),
            "objective_met": core_args["objective_met"],
        }

    for call in normalized:
        if call["name"] not in _ALL_TOOL_NAMES:
            raise ValueError(f"unknown tool: {call['name']!r}")
    return {"type": "tool_call", "calls": normalize_tool_calls({"calls": normalized})}


def prose_finish_action(
    result: CallResult, *, can_finish_from_prose: bool
) -> dict[str, Any] | None:
    """Accept a substantive non-JSON final prose reply when loop state allows finishing."""
    if not can_finish_from_prose:
        return None
    if getattr(result, "tool_calls", None):
        return None
    if getattr(result, "assistant_phase", None) == "commentary":
        return None
    content = getattr(result, "content", None)
    if not isinstance(content, str):
        return None
    text = content.strip()
    if len(text) < _MIN_PROSE_FINISH_CHARS:
        return None
    if text.startswith(("{", "[", "```")):
        return None
    if any(marker in text for marker in _PROSE_JSON_ACTION_MARKERS):
        return None
    if _PROSE_PREAMBLE_RE.match(text):
        return None
    return {
        "type": "finish",
        "summary": user_response(text),
        "objective_met": True,
    }


def parse_provider_action(result: CallResult) -> tuple[CallResult, dict[str, Any]]:
    """Normalize one action once, not speculative later completion text."""
    native = native_tool_action(result)
    if native is not None:
        return result, native
    for message in getattr(result, "assistant_messages", ()):
        try:
            action = parse_agent_action(message["content"])
        except ValueError:
            continue
        phase = message.get("phase")
        return replace(
            result,
            content=message["content"],
            assistant_phase=phase if phase in {"commentary", "final_answer"} else None,
        ), action
    return result, parse_agent_action(result.content)


def canonical_action_message(action: dict[str, Any]) -> dict[str, str]:
    """Persist the canonical action without copying a long final response into context."""
    persisted = dict(action)
    if persisted.get("type") == "finish" and isinstance(persisted.get("summary"), str):
        persisted["summary"] = user_summary(persisted["summary"])
    return {
        "role": "assistant",
        "content": json.dumps(persisted, separators=(",", ":")),
    }


def final_synthesis_message() -> dict[str, str]:
    """Return the single bounded directive used at either budget edge."""
    return {"role": "user", "content": FINAL_SYNTHESIS_DIRECTIVE}


def strip_finalization_directive(messages: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Keep the transient directive out of durable epoch messages."""
    return [message for message in messages if message.get("content") != FINAL_SYNTHESIS_DIRECTIVE]


def phase_failure(reason: str, *, final_synthesis: bool) -> str:
    """Name a terminal synthesis failure without masking a budget failure."""
    if "token budget exceeded" in reason:
        return "token budget exceeded"
    return f"final synthesis failed: {reason}" if final_synthesis else reason


def is_content_flagged(exc: BaseException) -> bool:
    """Recognize the provider content outcome without owning its enum."""
    candidates: list[Any] = [exc]
    if isinstance(exc, AllProvidersFailed) and exc.last_error is not None:
        candidates.append(exc.last_error)
    for candidate in candidates:
        outcome = getattr(candidate, "outcome", None)
        value = getattr(outcome, "value", outcome)
        if isinstance(value, str) and value.casefold().replace("-", "_").replace(" ", "_") == (
            "content_flagged"
        ):
            return True
    return False


def _format_reset_duration(seconds: float) -> str:
    """Format a positive reset delay in concise human-readable units."""
    if seconds < 10.0:
        return f"{seconds:.1f}s"
    total_s = int(round(seconds))
    if total_s < 60:
        return f"{total_s}s"
    if total_s < 3600:
        minutes, rem_s = divmod(total_s, 60)
        return f"{minutes}m {rem_s}s" if rem_s else f"{minutes}m"
    hours, rem = divmod(total_s, 3600)
    minutes = rem // 60
    return f"{hours}h {minutes}m" if minutes else f"{hours}h"


def _format_provider_error_detail(cause: ProviderError) -> str:
    """Format provider outcome, reset hint, quota owner, and redacted message."""
    parts = [f"{cause.provider}: {cause.outcome.value}"]
    retry_after = cause.retry_after_s
    if (
        cause.outcome in (ProviderOutcome.QUOTA, ProviderOutcome.RATE_LIMITED)
        and retry_after is not None
        and math.isfinite(retry_after)
        and retry_after > 0
    ):
        parts.append(f"resets in {_format_reset_duration(retry_after)}")
    if cause.outcome is ProviderOutcome.QUOTA and cause.account_quota_owner:
        parts.append(f"account={cause.account_quota_owner}")
    bracket = " [" + "; ".join(parts) + "]"
    if cause.outcome is ProviderOutcome.QUOTA and cause.message:
        snippet = cap_utf8(" ".join(cause.message.split()), 240)
        if snippet:
            return f"{bracket}: {snippet}"
    return bracket


def provider_call_failure_reason(exc: BaseException) -> str:
    """Keep the provider outcome, reset time, and redacted quota message parseable."""
    explicit_reason = getattr(exc, "reason", None)
    if isinstance(explicit_reason, str) and explicit_reason:
        return explicit_reason
    cause = exc.last_error if isinstance(exc, AllProvidersFailed) else exc
    detail = _format_provider_error_detail(cause) if isinstance(cause, ProviderError) else ""
    suffix = " (content_flagged)" if is_content_flagged(exc) else ""
    return f"provider call failed: {exc.__class__.__name__}{detail}{suffix}"


# ---------------------------------------------------------------------------
# Usage accounting & telemetry events
# ---------------------------------------------------------------------------


def valid_usage_count(value: Any) -> TypeGuard[int | float]:
    """Return whether a provider token count is finite and non-negative."""
    if isinstance(value, bool):
        return False
    if isinstance(value, int):
        return value >= 0
    return isinstance(value, float) and math.isfinite(value) and value >= 0


def invalid_usage_fields(usage: dict[str, Any] | None) -> tuple[str, ...]:
    """Return recognized provider usage fields with unsafe numeric values.

    Unknown provider usage fields remain omitted as before; the worker only
    accepts the scalar token-count fields in ``_USAGE_EVIDENCE_COUNT_FIELDS``.
    """
    if not isinstance(usage, dict):
        return ()
    return tuple(
        sorted(
            key
            for key, value in usage.items()
            if key in _USAGE_EVIDENCE_COUNT_FIELDS and not valid_usage_count(value)
        )
    )


def usage_counts(usage: dict[str, Any] | None) -> dict[str, int | float]:
    if not isinstance(usage, dict):
        return {}
    return {
        key: value
        for key, value in usage.items()
        if key in _USAGE_EVIDENCE_COUNT_FIELDS and valid_usage_count(value)
    }


def usage_prompt_tokens(usage: dict[str, Any] | None) -> int | None:
    """Return one completion's prompt-side token count, or ``None``."""
    if not isinstance(usage, dict):
        return None
    for key in ("prompt_tokens", "input_tokens"):
        value = usage.get(key)
        if valid_usage_count(value):
            return int(value)
    return None


def usage_completion_tokens(usage: dict[str, Any] | None) -> int | None:
    """Return one completion's output-side token count, or ``None``."""
    if not isinstance(usage, dict):
        return None
    for key in ("completion_tokens", "output_tokens"):
        value = usage.get(key)
        if valid_usage_count(value):
            return int(value)
    return None


def usage_cached_tokens(usage: dict[str, Any] | None) -> int | None:
    """Return provider-reported cached prompt tokens, when available."""
    if not isinstance(usage, dict):
        return None
    value = usage.get("cached_tokens")
    return int(value) if valid_usage_count(value) else None


def usage_total(usage: dict[str, Any] | None) -> int | None:
    """Return one completion's usable token total, or ``None`` (fail closed)."""
    if not isinstance(usage, dict):
        return None
    if invalid_usage_fields(usage):
        return None
    total = usage.get("total_tokens")
    if valid_usage_count(total):
        return int(total)
    inputs = usage.get("input_tokens", usage.get("prompt_tokens"))
    outputs = usage.get("output_tokens", usage.get("completion_tokens"))
    if valid_usage_count(inputs) and valid_usage_count(outputs):
        return int(inputs) + int(outputs)
    return None


def usage_budget_charge(
    usage: dict[str, Any] | None, previous_prompt_tokens: int
) -> tuple[int, int]:
    """Return marginal token charge and the next uncached prompt baseline."""
    total = usage_total(usage)
    if total is None:
        return 0, 0
    prompt_tokens = usage_prompt_tokens(usage)
    if prompt_tokens is None:
        return total, 0
    cached_tokens = usage_cached_tokens(usage)
    uncached_prompt_tokens = (
        max(0, prompt_tokens - cached_tokens) if cached_tokens is not None else prompt_tokens
    )
    prompt_delta = max(0, uncached_prompt_tokens - previous_prompt_tokens)
    completion_tokens = usage_completion_tokens(usage)
    completion_charge = (
        completion_tokens if completion_tokens is not None else max(0, total - prompt_tokens)
    )
    return prompt_delta + completion_charge, uncached_prompt_tokens


def accumulate_usage(cumulative: dict[str, int], usage: dict[str, Any] | None) -> dict[str, int]:
    """Add one validated completion without letting a stale total poison it."""
    if invalid_usage_fields(usage):
        return cumulative
    for key, value in usage_counts(usage).items():
        if key not in _USAGE_COUNT_FIELDS or key == "total_tokens":
            continue
        cumulative[key] = cumulative.get(key, 0) + int(value)
    total = usage_total(usage)
    if total is not None:
        previous_total = cumulative.get("total_tokens", 0)
        if not valid_usage_count(previous_total):
            previous_total = 0
        cumulative["total_tokens"] = int(previous_total) + total
    return cumulative


def canonical_message_list_bytes(messages: Sequence[Mapping[str, Any]]) -> int:
    """Return the byte size of one canonical message-list projection."""
    if not messages:
        return 0
    try:
        return len(canonical_json_bytes(list(messages)))
    except (RecursionError, TypeError, UnicodeEncodeError, ValueError):
        return 0


def prompt_context_usage_fields(prompt: Mapping[str, Any], *, call_kind: str) -> dict[str, Any]:
    """Describe the active prompt shape without exposing prompt content."""
    messages = prompt.get("messages")
    if not isinstance(messages, list) or not all(
        isinstance(message, Mapping) for message in messages
    ):
        return {"call_kind": call_kind}
    active_bytes = canonical_message_list_bytes(messages)
    try:
        trunk, raw_tail = partition_summary_trunk(messages)
    except SummaryTrunkError:
        trunk = list(messages[:2])
        raw_tail = list(messages[2:])
    trunk_bytes = canonical_message_list_bytes(trunk)
    raw_tail_bytes = canonical_message_list_bytes(raw_tail)
    summary_segments = max(0, len(trunk) - 2)
    return {
        "call_kind": call_kind,
        "active_context_bytes": active_bytes,
        "active_context_messages": len(messages),
        "summary_trunk_bytes": trunk_bytes,
        "summary_segments": summary_segments,
        "raw_tail_bytes": raw_tail_bytes,
    }


def success_usage_event(
    result: CallResult,
    turn: int,
    *,
    prompt: Mapping[str, Any] | None = None,
    call_kind: str = "agent",
    situation_provenance: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """One redacted durable usage event for a completed router call."""
    estimated_cost = float(result.estimated_cost_usd)
    latency = float(result.latency_s)
    if not math.isfinite(estimated_cost) or not math.isfinite(latency):
        raise ValueError("provider usage metadata contains a non-finite number")
    event: dict[str, Any] = {
        "turn": turn,
        "provider": result.provider,
        "model": result.model,
        "estimated_cost_usd": max(0.0, estimated_cost),
        "latency_s": max(0.0, latency),
        **prompt_context_usage_fields(prompt or {}, call_kind=call_kind),
    }
    fell_back_from = getattr(result, "fell_back_from", None)
    if isinstance(fell_back_from, str) and fell_back_from:
        event["fell_back_from"] = fell_back_from
    if situation_provenance is not None:
        event.update(dict(situation_provenance))
    usage = usage_counts(result.usage)
    if usage:
        event["usage"] = usage
    if result.retry_after_s is not None:
        retry_after = float(result.retry_after_s)
        if not math.isfinite(retry_after):
            raise ValueError("provider usage metadata contains a non-finite retry delay")
        event["retry_after_s"] = max(0.0, retry_after)
    if result.request_rate_status is not None:
        event["request_rate_status"] = result.request_rate_status
    if result.account_quota_owner is not None:
        event["account_quota_owner"] = result.account_quota_owner
    if result.prompt_prefix_bytes is not None:
        event["prompt_prefix_bytes"] = result.prompt_prefix_bytes
    if result.provider_cache_hit is not None:
        event["provider_cache_hit"] = result.provider_cache_hit
    quota_windows = getattr(result, "quota_windows", None)
    if quota_windows is not None:
        event["quota_windows"] = [dict(item) for item in quota_windows]
    return event


def _provider_error_details(
    exc: BaseException,
) -> tuple[str | None, float | None, str | None, str | None, str]:
    explicit_reason = getattr(exc, "reason", None)
    has_explicit = isinstance(explicit_reason, str) and bool(explicit_reason)
    failure_reason = explicit_reason if has_explicit else exc.__class__.__name__
    error: ProviderError | None = None
    if isinstance(exc, ProviderError):
        error = exc
    elif isinstance(exc, AllProvidersFailed) and isinstance(exc.last_error, ProviderError):
        error = exc.last_error
    if error is None:
        return None, None, None, None, failure_reason
    if not has_explicit:
        failure_reason = f"{error.outcome.value}: {error.message}"
    return (
        error.provider,
        error.retry_after_s,
        error.request_rate_status,
        error.account_quota_owner,
        failure_reason,
    )


def failure_usage_event(
    exc: BaseException,
    *,
    turn: int,
    model: str | None,
    router: Diffundo,
    prompt: dict[str, Any],
    call_kind: str = "agent",
    situation_provenance: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """One redacted durable usage event for a failed router call."""
    event: dict[str, Any] = {
        "turn": turn,
        **prompt_context_usage_fields(prompt, call_kind=call_kind),
    }
    if situation_provenance is not None:
        event.update(dict(situation_provenance))
    if isinstance(model, str) and model:
        event["model"] = model
    provider, retry_after_s, rate_status, quota_owner, failure_reason = _provider_error_details(exc)
    if provider is not None:
        event["provider"] = provider
        try:
            declared_model = router.declared_model(provider)
        except Exception:
            declared_model = ""
        if declared_model:
            event["model"] = declared_model
        if rate_status is None:
            try:
                rate_status = router.status(provider).value
            except Exception:
                rate_status = None
    if retry_after_s is not None:
        event["retry_after_s"] = max(0.0, float(retry_after_s))
    if rate_status is not None:
        event["request_rate_status"] = rate_status
    if quota_owner is not None:
        event["account_quota_owner"] = quota_owner
    prefix_bytes = prompt_prefix_bytes(prompt)
    if prefix_bytes is not None:
        event["prompt_prefix_bytes"] = prefix_bytes
    event["failure_reason"] = cap_utf8(failure_reason, 512)
    return event


def attempt_failure_usage_events(
    failures: Sequence[ProviderError],
    *,
    turn: int,
    router: Diffundo,
    prompt: dict[str, Any],
    call_kind: str,
    situation_provenance: Mapping[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Durable provider failures observed during one router call."""
    return [
        failure_usage_event(
            failure,
            turn=turn,
            model=None,
            router=router,
            prompt=prompt,
            call_kind=call_kind,
            situation_provenance=situation_provenance,
        )
        for failure in failures
        if not failure.probe_already_in_flight
    ]


def cumulative_provider_metadata(loop_outcome: dict[str, Any]) -> dict[str, Any] | None:
    provider = loop_outcome.get("provider")
    model = loop_outcome.get("model")
    usage = loop_outcome.get("usage")
    if not isinstance(provider, str) or not isinstance(model, str) or not isinstance(usage, dict):
        return None
    latency = loop_outcome.get("latency_s", 0.0)
    if (
        isinstance(latency, bool)
        or type(latency) not in (int, float)
        or not math.isfinite(float(latency))
    ):
        return None
    metadata = {
        "provider": provider,
        "model": model,
        "usage": usage,
        "latency_s": max(0.0, float(latency)),
    }
    fell_back_from = loop_outcome.get("fell_back_from")
    if isinstance(fell_back_from, str) and fell_back_from:
        metadata["fell_back_from"] = fell_back_from
    return metadata


# ---------------------------------------------------------------------------
# Transcript compaction, prompt construction, and context-fork resolution
# ---------------------------------------------------------------------------


def transcript_chars(transcript: list[dict[str, Any]]) -> int:
    total = 0
    for message in transcript:
        content = message.get("content")
        if isinstance(content, str):
            total += len(content)
    return total


def _plan_message(transcript: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Return the transcript entry carrying a valid ``plan`` action, or ``None``."""
    for message in transcript:
        if message.get("role") != "assistant":
            continue
        content = message.get("content")
        if not isinstance(content, str):
            continue
        try:
            parsed = json.loads(content)
        except (json.JSONDecodeError, UnicodeDecodeError, RecursionError):
            continue
        if isinstance(parsed, dict) and parsed.get("type") == "plan":
            return message
    return None


def _dropped_marker(dropped: int) -> dict[str, str]:
    """The counted omission marker for dropped whole turns."""
    return {
        "role": "user",
        "content": (
            f"[prior context: {dropped} earlier message(s) dropped to bound the "
            "transcript; only the plan and the most recent turns are retained]"
        ),
    }


def _turn_groups(messages: list[dict[str, Any]]) -> list[list[dict[str, Any]]]:
    """Group a message tail into whole turns."""
    groups: list[list[dict[str, Any]]] = []
    current: list[dict[str, Any]] = []
    for message in messages:
        if message.get("role") == "assistant" and current:
            groups.append(current)
            current = []
        current.append(message)
    if current:
        groups.append(current)
    return groups


def _bound_observation(content: str, limit: int) -> str:
    """Bound one wrapped tool observation to ``limit`` chars."""
    if len(content) <= limit:
        return content
    match = _OBSERVATION_HEADER_RE.match(content)
    if match is None:
        return content
    header = match.group(0)
    if limit <= len(header):
        return content
    body = content[len(header) :]
    body_budget = limit - len(header)
    reservation = f"\n[{len(body)} observation char(s) omitted]"
    room = body_budget - len(reservation)
    if room <= 0:
        return header + cap_utf8(body, body_budget)
    truncated = cap_utf8(body, room)
    omitted = len(body) - len(truncated)
    return header + truncated + f"\n[{omitted} observation char(s) omitted]"


def _newest_observation(
    groups: list[list[dict[str, Any]]],
) -> tuple[int, int, dict[str, Any]] | None:
    """The newest wrapped tool observation across ``groups``, if any."""
    for group_index in range(len(groups) - 1, -1, -1):
        group = groups[group_index]
        for message_index in range(len(group) - 1, -1, -1):
            message = group[message_index]
            content = message.get("content")
            if (
                message.get("role") == "user"
                and isinstance(content, str)
                and _OBSERVATION_HEADER_RE.match(content) is not None
            ):
                return group_index, message_index, message
    return None


def _fit_turns_to_budget(
    *,
    plan: dict[str, Any] | None,
    tail: list[dict[str, Any]],
    dropped: int,
    budget: int,
    measure: Callable[[list[dict[str, Any]]], int],
    drop_head: bool = False,
) -> list[dict[str, Any]]:
    """Assemble ``plan`` + counted marker + ``tail`` within ``budget``."""
    groups = _turn_groups(tail)
    head = [plan] if plan is not None else []

    def assemble() -> list[dict[str, Any]]:
        return [
            *head,
            _dropped_marker(dropped),
            *(message for group in groups for message in group),
        ]

    while True:
        assembled = assemble()
        overflow = measure(assembled) - budget
        if overflow <= 0:
            return assembled
        if not groups:
            if not drop_head:
                return assembled
            if head:
                dropped += 1
                head.pop(0)
                continue
            return []
        newest = _newest_observation(groups)
        if newest is not None and newest[0] == 0:
            _, _, observation = newest
            content = str(observation["content"])
            bounded = _bound_observation(content, max(0, len(content) - overflow))
            if bounded != content:
                groups[0] = [
                    {**message, "content": bounded} if message is observation else message
                    for message in groups[0]
                ]
                continue
        dropped += len(groups.pop(0))


def summarize_transcript(
    transcript: list[dict[str, Any]],
    budget: int,
    keep_turns: int = TRANSCRIPT_KEEP_TURNS,
    max_messages: int | None = None,
    *,
    measure: Callable[[list[dict[str, Any]]], int] = transcript_chars,
    drop_head: bool = False,
) -> list[dict[str, Any]]:
    """Bound the transcript to ``budget`` without calling the LLM."""
    if measure(transcript) <= budget and (max_messages is None or len(transcript) <= max_messages):
        return list(transcript)
    tail = transcript[-(keep_turns * 2) :] if keep_turns > 0 else []
    plan = _plan_message(transcript)
    tail = [message for message in tail if message is not plan]
    if max_messages is not None:
        reserved = (1 if plan is not None else 0) + 1
        tail_capacity = max(0, max_messages - reserved)
        tail = tail[-tail_capacity:] if tail_capacity else []
    dropped = len(transcript) - len(tail) - (1 if plan is not None else 0)
    fitted = _fit_turns_to_budget(
        plan=plan,
        tail=tail,
        dropped=dropped,
        budget=budget,
        measure=measure,
        drop_head=drop_head,
    )
    if max_messages is not None and len(fitted) > max_messages:
        # The plan outranks the marker under an extreme message-count guard.
        marker_index = next(
            (
                index
                for index, message in enumerate(fitted)
                if "prior context" in str(message.get("content", ""))
            ),
            None,
        )
        del fitted[marker_index if marker_index is not None else -1]
    return fitted


def correct_summary_contract_prompt(
    prompt: dict[str, Any], error: str
) -> dict[str, Any]:
    """Append one concise contract correction to the summary prompt."""
    retry_prompt = copy.deepcopy(prompt)
    messages = retry_prompt.get("messages")
    if not isinstance(messages, list) or not messages:
        return retry_prompt
    content = messages[-1]["content"]
    control = json.loads(
        content.removeprefix(SUMMARY_CONTROL_OPEN).removesuffix(SUMMARY_CONTROL_CLOSE)
    )
    control["repair"] = (
        f"Previous summary was invalid: {error}. "
        'Return exactly one JSON object with non-empty string "objective" and "outcome"; '
        'optional list fields contain strings only. "verbatim_evidence" must copy exact '
        'snippets from the raw tail. Example: {"objective":"current objective",'
        '"outcome":"work observed","open_items":[]}. Use only the requested schema fields, '
        "not tool calls, prose, or markdown."
    )
    messages[-1] = {
        "role": "user",
        "content": (
            SUMMARY_CONTROL_OPEN + json.dumps(control, sort_keys=True) + SUMMARY_CONTROL_CLOSE
        ),
    }
    return retry_prompt


def omit_verbatim_evidence_item(content: str, index: int) -> str | None:
    """Remove one known-invalid optional evidence item without editing other fields."""
    try:
        decoded = json.loads(content)
    except (json.JSONDecodeError, RecursionError):
        return None
    if not isinstance(decoded, dict):
        return None
    evidence = decoded.get("verbatim_evidence")
    if not isinstance(evidence, list) or not 0 <= index < len(evidence):
        return None
    decoded["verbatim_evidence"] = [*evidence[:index], *evidence[index + 1 :]]
    return json.dumps(decoded, ensure_ascii=True, separators=(",", ":"), sort_keys=True)


def parent_envelope_lines(parent_envelope: dict[str, Any]) -> str:
    """Render a bounded parent-outcome block."""
    lines = ["Parent task context:"]
    if isinstance(parent_envelope.get("parent_task_id"), str):
        lines.append(f"parent: {parent_envelope['parent_task_id']}")
    summary = parent_envelope.get("summary")
    if isinstance(summary, str) and summary.strip():
        lines.append(f"parent summary: {summary}")
    files = parent_envelope.get("files_changed")
    if isinstance(files, list) and files:
        lines.append("parent files changed: " + ", ".join(map(str, files)))
    commits = parent_envelope.get("commits")
    if isinstance(commits, list) and commits:
        lines.append("parent commits: " + ", ".join(map(str, commits)))
    status = parent_envelope.get("status")
    if isinstance(status, str) and status.strip():
        lines.append(f"parent status: {status}")
    return "\n".join(lines)


def parent_envelope_message(parent_envelope: dict[str, Any]) -> dict[str, str]:
    """Render legacy parent data as a delimited user-role message."""
    return {
        "role": "user",
        "content": (
            "<cambium-parent-context>\n"
            + parent_envelope_lines(parent_envelope)
            + "\n</cambium-parent-context>"
        ),
    }


def child_task_lines(task: str, parent_envelope: dict[str, Any] | None) -> str:
    """Render the bounded child task block appended to a forked epoch."""
    lines = [f"Child task: {bounded_text(task, MAX_ENVELOPE_FIELD_CHARS)}"]
    if parent_envelope:
        lines.extend(
            [
                "<cambium-parent-context>",
                parent_envelope_lines(parent_envelope),
                "</cambium-parent-context>",
            ]
        )
    return "\n".join(lines)


def child_result_lines(child_result: dict[str, Any]) -> str:
    """Render one bounded strict child-result envelope as a user message."""
    lines = ["Child task result:"]
    status = child_result.get("status")
    if isinstance(status, str) and status.strip():
        lines.append(f"status: {status}")
    summary = child_result.get("summary")
    if isinstance(summary, str) and summary.strip():
        lines.append(f"summary: {summary}")
    files = child_result.get("files_changed")
    if isinstance(files, list) and files:
        lines.append("files changed: " + ", ".join(map(str, files)))
    commits = child_result.get("commits")
    if isinstance(commits, list) and commits:
        lines.append("commits: " + ", ".join(map(str, commits)))
    return "\n".join(lines)


def build_forked_prompt(checkpoint: ContextCheckpoint, task_lines: str) -> dict[str, Any]:
    """Build the fork prompt: checkpoint messages plus one child envelope."""
    messages = copy.deepcopy(checkpoint.full_messages)
    messages.append({"role": "user", "content": task_lines})
    return {"messages": messages}


def fork_prompt(
    base_messages: list[dict[str, Any]] | tuple[dict[str, Any], ...],
    continuation: list[dict[str, Any]],
    tools: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Build each forked-session turn from an immutable base message list."""
    messages = list(copy.deepcopy(base_messages))
    messages.extend(copy.deepcopy(continuation))
    if not messages or messages[-1].get("role") != "user":
        messages.append({"role": "user", "content": "Continue."})
    prompt: dict[str, Any] = {"messages": messages}
    if tools is not None:
        prompt["tools"] = tools
    return prompt


def _check_fork_descriptor_compatibility(
    checkpoint: ContextCheckpoint,
    descriptor: Mapping[str, Any],
    tools_sha256: str,
    model: str,
) -> str | None:
    cache_key = checkpoint.cache_key
    artifact_fields: dict[str, Any] = {
        "provider": cache_key.provider,
        "model": cache_key.model,
        "cache_identity": cache_key.cache_identity,
        "protocol": cache_key.protocol,
        "system_sha256": sha256_hex(
            str(checkpoint.provider_messages[0]["content"]).encode("utf-8")
        ),
        "tools_sha256": cache_key.tools_sha256,
        "prefix_sha256": messages_sha256(checkpoint.provider_messages),
        "suffix_sha256": messages_sha256(checkpoint.continuation_suffix),
        "full_sha256": messages_sha256(checkpoint.full_messages),
        "prefix_bytes": prompt_prefix_bytes({"messages": checkpoint.provider_messages}) or 0,
        "provider_boundary": cache_key.provider_boundary,
    }
    for field in (
        "provider",
        "model",
        "protocol",
        "system_sha256",
        "tools_sha256",
        "prefix_sha256",
        "suffix_sha256",
        "full_sha256",
        "prefix_bytes",
        "provider_boundary",
    ):
        descriptor_value = descriptor.get(field)
        if field == "protocol":
            descriptor_value = descriptor.get(
                "protocol", descriptor["provider_boundary"].get("protocol")
            )
        if descriptor_value != artifact_fields[field]:
            return f"fork descriptor {field} mismatch"
    if descriptor.get("cache_identity") != artifact_fields["cache_identity"]:
        return "fork descriptor cache_identity mismatch"
    if descriptor["tools_sha256"] != tools_sha256:
        return "tool schema mismatch"
    if cache_key.model != model or descriptor["model"] != model:
        return "model mismatch"
    return None


def _verify_forked_prompt_integrity(
    checkpoint: ContextCheckpoint, forked: dict[str, Any]
) -> str | None:
    try:
        if prompt_prefix_bytes({"messages": checkpoint.provider_messages}) != (
            checkpoint.cache_key.prefix_bytes
        ):
            return "prefix byte mismatch"
        if messages_sha256(checkpoint.provider_messages) != checkpoint.cache_key.prefix_sha256:
            return "prefix hash mismatch"
        if messages_sha256(checkpoint.continuation_suffix) != checkpoint.cache_key.suffix_sha256:
            return "suffix hash mismatch"
        if messages_sha256(checkpoint.full_messages) != checkpoint.cache_key.full_sha256:
            return "full checkpoint hash mismatch"
        if messages_sha256(forked["messages"]) == checkpoint.cache_key.full_sha256:
            return "fork full hash unexpectedly equals checkpoint hash"
        if forked["messages"][: len(checkpoint.full_messages)] != checkpoint.full_messages:
            return "fork base message mismatch"
        validate_prompt_structure(forked)
    except Exception as exc:  # noqa: BLE001  PromptStructureError and friends
        return f"fork prompt invalid: {exc.__class__.__name__}"
    return None


def resolve_fork_prefix(
    config: AgentConfig, tools: list[dict[str, Any]], model: str
) -> tuple[list[dict[str, Any]] | None, str | None]:
    """Resolve the forked prefix messages, or a durable skip reason."""
    if config.context_fork is None:
        return None, None
    descriptor = config.context_fork
    try:
        checkpoint = load_epoch_checkpoint(
            config, descriptor["checkpoint_ref"], expect_task_id=False
        )
    except ContextForkError as exc:
        return None, str(exc)
    if checkpoint.cache_key.redacted:
        return None, "checkpoint redacted"
    tools_sha256 = sha256_hex(json.dumps(tools, sort_keys=True).encode("utf-8"))
    mismatch = _check_fork_descriptor_compatibility(checkpoint, descriptor, tools_sha256, model)
    if mismatch is not None:
        return None, mismatch
    forked = build_forked_prompt(
        checkpoint, child_task_lines(config.task, config.parent_envelope)
    )
    integrity_error = _verify_forked_prompt_integrity(checkpoint, forked)
    if integrity_error is not None:
        return None, integrity_error
    return forked["messages"], None


def build_agent_prompt(
    task: str,
    tools: list[dict[str, Any]],
    transcript: list[dict[str, Any]],
    model_identity: str = "",
    parent_envelope: dict[str, Any] | None = None,
    prompt_policy: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    system_lines = coding_prompt(prompt_policy).splitlines()
    if model_identity:
        system_lines.insert(
            -1,
            f"Configured route: {model_identity}. A later Cambium fallback note names the "
            "actual serving provider/model and overrides this route hint.",
        )
    system_lines.append(json.dumps(tools, sort_keys=True))
    messages = [
        {"role": "system", "content": "\n".join(system_lines)},
        task_message(task),
    ]
    if parent_envelope:
        messages.append(parent_envelope_message(parent_envelope))
    messages.extend(transcript)
    if messages[-1].get("role") != "user":
        # Some providers (e.g. ZAI/GLM) reject payloads whose last message is
        # not a user message: an assistant action leaves the transcript ending
        # with an assistant message (1214 on the next turn). A neutral user
        # message keeps every payload valid without changing the static system
        # prefix (plan step 3 caching).
        messages.append({"role": "user", "content": "Continue."})
    return {"messages": messages, "tools": tools}


# ---------------------------------------------------------------------------
# Progress / stall / repeated-evidence detection
# ---------------------------------------------------------------------------


def progress_signature(content: str | None, action: Mapping[str, Any] | None = None) -> str:
    """Return bounded state content used to decide whether an action is novel."""
    if action is not None:
        value = json.dumps(dict(action), sort_keys=True, separators=(",", ":"))
    elif isinstance(content, str):
        value = content.strip()
    else:
        value = ""
    return cap_utf8(value, MAX_ACTION_CONTENT_BYTES)


def _progress_tool_calls(
    tool_calls: Sequence[Mapping[str, Any]] | None,
) -> tuple[Mapping[str, Any], ...]:
    if tool_calls is None:
        return ()
    return tuple(call for call in tool_calls if isinstance(call, Mapping))


def _progress_evidence_tool_names(
    tool_calls: Sequence[Mapping[str, Any]],
) -> frozenset[str]:
    names = {name for call in tool_calls if isinstance((name := call.get("name")), str) and name}
    return frozenset(names)


_ProgressBranchRow = tuple[int | None, int | None, str]


def _progress_branch_rows(content: str) -> dict[str, _ProgressBranchRow]:
    """Parse branch-list rows without retaining their result body."""
    rows: dict[str, _ProgressBranchRow] = {}
    for line in content.splitlines():
        reference_match = _BRANCH_HISTORY_BRANCH_REF_RE.match(line)
        if reference_match is None:
            continue
        tools: int | None = None
        turn: int | None = None
        for counter_match in _BRANCH_HISTORY_COUNTER_VALUE_RE.finditer(line):
            value = int(counter_match.group(2))
            if counter_match.group(1) == "tools":
                tools = value
            else:
                turn = value
        rows[reference_match.group(1)] = (
            tools,
            turn,
            _BRANCH_HISTORY_BRANCH_COUNTER_RE.sub("", line),
        )
    return rows


def _replace_progress_branch_counters(
    line: str,
    counters: tuple[int | None, int | None],
) -> str:
    tools, turn = counters

    def replace_match(match: re.Match[str]) -> str:
        value = tools if match.group(1) == "tools" else turn
        return match.group(0) if value is None else f" {match.group(1)}={value}"

    return _BRANCH_HISTORY_COUNTER_VALUE_RE.sub(replace_match, line)


def _progress_inspect_fields(
    content: str,
    evidence_names: frozenset[str],
) -> tuple[str, str, str, str, bool]:
    """Return volatile state values and whether they describe a read."""
    current_tool = "unknown"
    last_delta = "unknown"
    lifecycle = "unknown"
    last_event = "unknown"
    for line in content.splitlines():
        scalar_match = _SITUATION_SCALAR_RE.fullmatch(line)
        if scalar_match is None:
            continue
        _indent, label, value = scalar_match.groups()
        if label == "current_tool":
            current_tool = value
        elif label == "last_meaningful_delta":
            last_delta = value
        elif label == "lifecycle":
            lifecycle = value
        elif label == "last_event":
            last_event = value
    delta_match = re.fullmatch(r"tool\s+([^:]+):.*", last_delta)
    delta_tool = delta_match.group(1) if delta_match is not None else None
    is_evidence = current_tool in evidence_names or delta_tool in evidence_names
    return current_tool, last_delta, lifecycle, last_event, is_evidence


def _normalize_inspect_state_line(
    line: str,
    inspect_state_values: tuple[str, str, str, str] | None,
    evidence_names: frozenset[str],
) -> str:
    if line.startswith("<cambium-situation "):
        line = _SITUATION_HEADER_BOOKKEEPING_RE.sub("", line)
    scalar_match = _SITUATION_SCALAR_RE.fullmatch(line)
    if scalar_match is None:
        return line
    indent, label, value = scalar_match.groups()
    if inspect_state_values is not None:
        slot = {
            "current_tool": 0,
            "last_meaningful_delta": 1,
            "lifecycle": 2,
            "last_event": 3,
        }.get(label)
        if slot is not None:
            return f"{indent}{label}: {inspect_state_values[slot]}"
        return line
    if label == "current_tool" and value in evidence_names:
        return f"{indent}{label}: <worker-evidence-read>"
    if label == "last_meaningful_delta":
        delta_match = re.fullmatch(r"tool\s+([^:]+):.*", value)
        if delta_match is not None and delta_match.group(1) in evidence_names:
            return f"{indent}{label}: <worker-evidence-read>"
    elif label == "last_event" and value in {"unknown", "tool_event", "usage_event"}:
        return f"{indent}{label}: <worker-bookkeeping>"
    return line


def _normalize_branch_line(
    line: str,
    branch_counter_replacements: Mapping[str, tuple[int | None, int | None]] | None,
    preserve_branch_counters: bool,
) -> str:
    reference_match = _BRANCH_HISTORY_BRANCH_REF_RE.match(line)
    replacement = (
        branch_counter_replacements.get(reference_match.group(1))
        if reference_match is not None and branch_counter_replacements is not None
        else None
    )
    if replacement is not None:
        return _replace_progress_branch_counters(line, replacement)
    if not preserve_branch_counters:
        return _BRANCH_HISTORY_BRANCH_COUNTER_RE.sub("", line)
    return line


def normalize_progress_content(
    content: str,
    tool_calls: Sequence[Mapping[str, Any]] | None = None,
    *,
    inspect_state_values: tuple[str, str, str, str] | None = None,
    branch_counter_replacements: Mapping[str, tuple[int | None, int | None]] | None = None,
    preserve_branch_counters: bool = False,
) -> str:
    """Remove only worker bookkeeping from observable read results."""
    content = _READ_RESULT_HEADER_RE.sub("", content)
    calls = _progress_tool_calls(tool_calls)
    names = _progress_evidence_tool_names(calls)
    branch_history_query = any(call.get("name") == "branch_history" for call in calls)
    branch_tools_query = any(
        call.get("name") == "branch_history"
        and isinstance(call.get("arguments"), Mapping)
        and call["arguments"].get("action") == "tools"
        for call in calls
    )
    inspect_state_query = "inspect_state" in names
    if not (branch_history_query or inspect_state_query):
        return content

    evidence_names = EVIDENCE_READ_TOOL_NAMES | {"git_op"}
    self_evidence_names = frozenset({"branch_history", "inspect_state"})
    lines: list[str] = []
    retained_tool_rows = 0
    saw_tool_calls_count = False
    for line in content.splitlines():
        if branch_tools_query and _BRANCH_HISTORY_COUNT_RE.fullmatch(line):
            saw_tool_calls_count = True
            continue
        if branch_tools_query and line.startswith("next_offset="):
            continue
        if branch_tools_query and _BRANCH_HISTORY_TOOL_ROW_RE.fullmatch(line):
            tool_match = _BRANCH_HISTORY_TOOL_FIELD_RE.search(line)
            tool_name = tool_match.group(1) if tool_match is not None else None
            if tool_name in self_evidence_names:
                continue
            retained_tool_rows += 1
            line = re.sub(r"\s+duration_ms=[0-9]+(?=\s|$)", "", line)
        if branch_history_query and line.startswith("branch:"):
            line = _normalize_branch_line(
                line, branch_counter_replacements, preserve_branch_counters
            )
        if inspect_state_query:
            line = _normalize_inspect_state_line(line, inspect_state_values, evidence_names)
        lines.append(line)
    if saw_tool_calls_count:
        lines.insert(0, f"tool_calls={retained_tool_rows}")
    return "\n".join(lines)


def _exact_progress_content_hash(content: str) -> str:
    """Hash file bytes without stripping source lines that resemble tool headers."""
    encoded = content.encode("utf-8")
    bounded = encoded[:MAX_PROGRESS_CONTENT_BYTES]
    return hashlib.sha256(len(encoded).to_bytes(8, "big") + bounded).hexdigest()


def _branch_counter_deltas(
    rows: dict[str, _ProgressBranchRow],
    previous_rows: dict[str, _ProgressBranchRow],
    intervening_reads: int,
) -> list[tuple[str, int]] | None:
    if intervening_reads < 0 or set(previous_rows) != set(rows):
        return None
    changed_rows: list[tuple[str, int]] = []
    for key, row in rows.items():
        prior = previous_rows.get(key)
        if prior is None or row[2] != prior[2]:
            return None
        current_tools, prior_tools = row[0], prior[0]
        if current_tools is None or prior_tools is None:
            if current_tools != prior_tools:
                return None
            continue
        delta = current_tools - prior_tools
        if delta < 0:
            return None
        if delta:
            changed_rows.append((key, delta))
    if len(changed_rows) > 1 or sum(delta for _key, delta in changed_rows) != intervening_reads:
        return None
    return changed_rows


def _append_bounded_unique(existing: deque[Any], staged: Sequence[Any], limit: int) -> deque[Any]:
    items = list(existing)
    for item in staged:
        if item in items:
            items.remove(item)
        items.append(item)
        if len(items) > limit:
            items.pop(0)
    return deque(items, maxlen=limit)


def _merge_bounded_snapshots(
    base: dict[str, Any], updates: Mapping[str, Any], limit: int
) -> dict[str, Any]:
    merged = dict(base)
    for key, snapshot in updates.items():
        merged.pop(key, None)
        merged[key] = snapshot
    while len(merged) > limit:
        del merged[next(iter(merged))]
    return merged


class ProgressDetector:
    """Detect repeated/empty output without treating tool use as progress."""

    __slots__ = (
        "progress_window",
        "_progress_history_limit",
        "_recent_signatures",
        "_recent_non_read_signatures",
        "_recent_read_pairs",
        "_branch_snapshots",
        "_inspect_snapshots",
        "_bookkeeping_read_count",
        "repeated_evidence",
        "_repeat_warning_sent",
        "no_progress_actions",
    )

    def __init__(self, progress_window: int) -> None:
        if progress_window <= 0:
            raise ValueError("progress detector limits must be positive")
        self.progress_window = progress_window
        self._progress_history_limit = (
            MAX_TOOL_CALLS_PER_BATCH * READ_BATCH_MAX_FILES * progress_window
        )
        self._recent_signatures: deque[str] = deque(maxlen=progress_window)
        self._recent_non_read_signatures: deque[str] = deque(maxlen=self._progress_history_limit)
        self._recent_read_pairs: deque[tuple[str, str]] = deque(maxlen=self._progress_history_limit)
        self._branch_snapshots: dict[
            str,
            tuple[
                dict[str, _ProgressBranchRow],
                dict[str, tuple[int | None, int | None]],
                int,
            ],
        ] = {}
        self._inspect_snapshots: dict[str, tuple[str, str, str, str]] = {}
        self._bookkeeping_read_count = 0
        self.repeated_evidence = False
        self._repeat_warning_sent = False
        self.no_progress_actions = 0

    def _remember_branch_snapshot(
        self,
        signature: str,
        rows: dict[str, _ProgressBranchRow],
        canonical: dict[str, tuple[int | None, int | None]],
    ) -> None:
        if signature in self._branch_snapshots:
            del self._branch_snapshots[signature]
        elif len(self._branch_snapshots) >= self._progress_history_limit:
            del self._branch_snapshots[next(iter(self._branch_snapshots))]
        self._branch_snapshots[signature] = (
            rows,
            canonical,
            self._bookkeeping_read_count,
        )

    def _resolve_branch_replacements(
        self, signature: str, result_content: str
    ) -> dict[str, tuple[int | None, int | None]]:
        rows = _progress_branch_rows(result_content)
        canonical = {key: (row[0], row[1]) for key, row in rows.items()}
        replacements: dict[str, tuple[int | None, int | None]] = {}
        previous = self._branch_snapshots.get(signature)
        if previous is not None:
            previous_rows, previous_canonical, previous_reads = previous
            changed_rows = _branch_counter_deltas(
                rows, previous_rows, self._bookkeeping_read_count - previous_reads
            )
            if changed_rows is not None:
                replacements = {key: previous_canonical[key] for key, _delta in changed_rows}
                for key, _delta in changed_rows:
                    canonical[key] = previous_canonical[key]
        self._remember_branch_snapshot(signature, rows, canonical)
        return replacements

    def _resolve_inspect_values(
        self, signature: str, result_content: str
    ) -> tuple[str, str, str, str]:
        current_tool, last_delta, lifecycle, last_event, is_evidence = _progress_inspect_fields(
            result_content, EVIDENCE_READ_TOOL_NAMES | {"git_op"}
        )
        if is_evidence:
            inspect_values = self._inspect_snapshots.get(
                signature,
                (
                    "<worker-evidence-read>",
                    "<worker-evidence-read>",
                    lifecycle,
                    "<worker-bookkeeping>",
                ),
            )
        else:
            inspect_values = (current_tool, last_delta, lifecycle, last_event)
        self._inspect_snapshots[signature] = inspect_values
        if len(self._inspect_snapshots) > self._progress_history_limit:
            del self._inspect_snapshots[next(iter(self._inspect_snapshots))]
        return inspect_values

    def _read_result_hash(
        self,
        signature: str,
        result_content: str,
        tool_calls: Sequence[Mapping[str, Any]],
    ) -> str:
        """Hash one read result after query-aware bookkeeping cleanup."""
        calls = _progress_tool_calls(tool_calls)
        names = _progress_evidence_tool_names(calls)
        branch_branches_query = any(
            call.get("name") == "branch_history"
            and isinstance(call.get("arguments"), Mapping)
            and call["arguments"].get("action") == "branches"
            for call in calls
        )
        branch_replacements = (
            self._resolve_branch_replacements(signature, result_content)
            if branch_branches_query
            else {}
        )
        inspect_values = (
            self._resolve_inspect_values(signature, result_content)
            if "inspect_state" in names
            else None
        )
        normalized = normalize_progress_content(
            result_content,
            calls,
            inspect_state_values=inspect_values,
            branch_counter_replacements=branch_replacements,
            preserve_branch_counters=branch_branches_query,
        )
        self._bookkeeping_read_count += sum(
            1 for call in calls if call.get("name") in {"branch_history", "inspect_state"}
        )
        encoded = normalized.encode("utf-8")
        bounded = encoded[:MAX_PROGRESS_CONTENT_BYTES]
        return hashlib.sha256(len(encoded).to_bytes(8, "big") + bounded).hexdigest()

    @staticmethod
    def _read_batch_sections(
        paths: Sequence[Any], result_content: str
    ) -> list[tuple[str, str]] | None:
        """Split only unambiguous read_batch path envelopes; otherwise decline."""
        if not paths or len(paths) > READ_BATCH_MAX_FILES or not all(
            isinstance(path, str) and "\n" not in path and "\r" not in path for path in paths
        ):
            return None
        sections: list[tuple[str, str]] = []
        cursor = 0
        for index, path in enumerate(paths):
            header = f"--- {path} ---\n"
            if index:
                separator = f"\n\n{header}"
                if not result_content.startswith(separator, cursor):
                    return None
                cursor += len(separator)
            elif not result_content.startswith(header):
                return None
            else:
                cursor = len(header)

            if index + 1 < len(paths):
                next_header = f"\n\n--- {paths[index + 1]} ---\n"
                next_start = result_content.find(next_header, cursor)
                if next_start < 0 or result_content.find(next_header, next_start + 1) >= 0:
                    return None
                sections.append((path, result_content[cursor:next_start]))
                cursor = next_start
            else:
                sections.append((path, result_content[cursor:]))
        return sections

    @staticmethod
    def _read_batch_section_identity(
        path: str, body: str, arguments: Mapping[str, Any]
    ) -> tuple[str, str]:
        has_window_args = "offset" in arguments or "limit" in arguments
        window = _READ_WINDOW_RE.match(body) if has_window_args else None
        content = body
        if window is not None:
            start = int(window.group("start"))
            end = int(window.group("end"))
            total = int(window.group("total"))
            content = body[window.end() :]
            complete = (
                start == 1
                and end == total
                and window.group("at_least") is None
                and "... [file truncated]" not in content
                and "... [output truncated]" not in content
            )
            coverage: Mapping[str, Any] | str = (
                "complete"
                if complete
                else {
                    "start": start,
                    "end": end,
                    "total": total,
                    "at_least": window.group("at_least") is not None,
                }
            )
        elif has_window_args and _EMPTY_READ_WINDOW_RE.fullmatch(body):
            coverage = "complete"
            content = ""
        elif not has_window_args:
            complete = (
                "... [file truncated]" not in body
                and "... [output truncated]" not in body
            )
            coverage = "complete" if complete else "unresolved-full-read"
        else:
            coverage = {"offset": arguments.get("offset"), "limit": arguments.get("limit")}
        scope = {
            "type": "tool_call",
            "calls": [{"name": "read_batch", "arguments": {"path": path, "coverage": coverage}}],
        }
        return progress_signature(None, scope), _exact_progress_content_hash(content)

    def _read_call_identities(
        self, call: Mapping[str, Any], result_content: str
    ) -> tuple[tuple[str, str], ...]:
        """Identify successful read evidence by path, effective coverage and bytes."""
        name = call.get("name")
        arguments = call.get("arguments")
        if name == "read_batch" and isinstance(arguments, Mapping):
            paths = arguments.get("paths")
            sections = (
                self._read_batch_sections(paths, result_content)
                if isinstance(paths, list)
                else None
            )
            if sections is not None:
                return tuple(
                    self._read_batch_section_identity(path, body, arguments)
                    for path, body in sections
                )
            scoped = {
                **call,
                "arguments": {
                    key: value for key, value in arguments.items() if key not in {"offset", "limit"}
                },
            }
            signature = progress_signature(None, {"type": "tool_call", "calls": [scoped]})
            return ((signature, _exact_progress_content_hash(result_content)),)

        signature = progress_signature(None, {"type": "tool_call", "calls": [call]})
        return ((signature, self._read_result_hash(signature, result_content, (call,))),)

    def _invalidate_read_identities(self) -> None:
        """Invalidate active evidence after an explicit successful file mutation."""
        self._recent_read_pairs.clear()
        self.repeated_evidence = False
        self._repeat_warning_sent = False

    def clear_read_evidence(self) -> None:
        """Forget evidence and self-observation baselines absent from raw context."""
        self._invalidate_read_identities()
        self._branch_snapshots.clear()
        self._inspect_snapshots.clear()
        self._bookkeeping_read_count = 0

    def mark_repeat_warning_sent(self) -> None:
        self._repeat_warning_sent = True

    def _record_evidence_read(
        self,
        call: Mapping[str, Any],
        result_content: str,
        *,
        prior_pairs: list[tuple[str, str]],
        seen_pairs: set[tuple[str, str]],
        staged_pairs: list[tuple[str, str]],
        branch_before: dict[str, Any],
        inspect_before: dict[str, tuple[str, str, str, str]],
        bookkeeping_before: int,
        branch_updates: dict[str, Any],
        inspect_updates: dict[str, tuple[str, str, str, str]],
    ) -> tuple[bool, bool | None]:
        self._branch_snapshots = dict(branch_before)
        self._inspect_snapshots = dict(inspect_before)
        self._bookkeeping_read_count = bookkeeping_before
        identities = self._read_call_identities(call, result_content)
        novel_read = False
        repeated_flag: bool | None = None
        for pair in identities:
            pair_is_new = pair not in prior_pairs and pair not in seen_pairs
            if pair_is_new:
                novel_read = True
                repeated_flag = False
                self._repeat_warning_sent = False
            elif not self._repeat_warning_sent:
                repeated_flag = True
            if pair not in seen_pairs:
                staged_pairs.append(pair)
            seen_pairs.add(pair)
        self._capture_bookkeeping_update(call, identities, branch_updates, inspect_updates)
        return novel_read, repeated_flag

    def _capture_bookkeeping_update(
        self,
        call: Mapping[str, Any],
        identities: tuple[tuple[str, str], ...],
        branch_updates: dict[str, Any],
        inspect_updates: dict[str, tuple[str, str, str, str]],
    ) -> None:
        if not identities:
            return
        name = call.get("name")
        arguments = call.get("arguments")
        if name == "branch_history" and isinstance(arguments, Mapping):
            if arguments.get("action") == "branches":
                snapshot = self._branch_snapshots.get(identities[0][0])
                if snapshot is not None:
                    branch_updates[identities[0][0]] = snapshot
        elif name == "inspect_state":
            snapshot = self._inspect_snapshots.get(identities[0][0])
            if snapshot is not None:
                inspect_updates[identities[0][0]] = snapshot

    def _record_tool_results(
        self, tool_results: Sequence[tuple[Mapping[str, Any], bool, str]]
    ) -> tuple[bool, bool]:
        """Apply one completed batch against a stable pre-batch evidence snapshot."""
        prior_pairs = list(self._recent_read_pairs)
        seen_pairs: set[tuple[str, str]] = set()
        staged_pairs: list[tuple[str, str]] = []
        prior_non_read = list(self._recent_non_read_signatures)
        seen_non_read: set[str] = set()
        staged_non_read: list[str] = []
        novel_read = False
        novel_non_read = False
        repeated_evidence = False

        branch_before = dict(self._branch_snapshots)
        inspect_before = dict(self._inspect_snapshots)
        bookkeeping_before = self._bookkeeping_read_count
        branch_updates: dict[str, Any] = {}
        inspect_updates: dict[str, tuple[str, str, str, str]] = {}

        for call, ok, result_content in tool_results:
            if call.get("name") in EDIT_TOOL_NAMES and ok:
                self._invalidate_read_identities()
                prior_pairs.clear()
                seen_pairs.clear()
                staged_pairs.clear()
                novel_read = False
                repeated_evidence = False

            if is_evidence_read_call(call):
                if ok:
                    call_novel, call_repeated = self._record_evidence_read(
                        call,
                        result_content,
                        prior_pairs=prior_pairs,
                        seen_pairs=seen_pairs,
                        staged_pairs=staged_pairs,
                        branch_before=branch_before,
                        inspect_before=inspect_before,
                        bookkeeping_before=bookkeeping_before,
                        branch_updates=branch_updates,
                        inspect_updates=inspect_updates,
                    )
                    if call_novel:
                        novel_read = True
                    if call_repeated is not None:
                        repeated_evidence = call_repeated
                continue

            signature = progress_signature(None, {"type": "tool_call", "calls": [call]})
            if signature not in prior_non_read and signature not in seen_non_read:
                novel_non_read = True
            if signature not in seen_non_read:
                staged_non_read.append(signature)
            seen_non_read.add(signature)

        self._branch_snapshots = _merge_bounded_snapshots(
            branch_before, branch_updates, self._progress_history_limit
        )
        self._inspect_snapshots = _merge_bounded_snapshots(
            inspect_before, inspect_updates, self._progress_history_limit
        )
        bookkeeping_calls = sum(
            1
            for call, _ok, _content in tool_results
            if call.get("name") in {"branch_history", "inspect_state"}
        )
        self._bookkeeping_read_count = bookkeeping_before + bookkeeping_calls
        self._recent_read_pairs = _append_bounded_unique(
            self._recent_read_pairs, staged_pairs, self._progress_history_limit
        )
        self._recent_non_read_signatures = _append_bounded_unique(
            self._recent_non_read_signatures, staged_non_read, self._progress_history_limit
        )
        return novel_read or novel_non_read, repeated_evidence

    def observe(
        self,
        content: str | None = None,
        action: Mapping[str, Any] | None = None,
        tool_results: Sequence[tuple[Mapping[str, Any], bool, str]] | None = None,
    ) -> None:
        """Record one assistant result; repeats feed the repeated-evidence warning."""
        signature = progress_signature(content, action)
        tool_calls: list[dict[str, Any]] = []
        if isinstance(action, Mapping) and action.get("type") == "tool_call":
            try:
                tool_calls = normalize_tool_calls(action)
            except ValueError:
                tool_calls = []

        if tool_calls:
            novel, self.repeated_evidence = self._record_tool_results(tool_results or ())
        else:
            self.repeated_evidence = False
            novel = bool(signature) and signature not in self._recent_signatures
        self.no_progress_actions = 0 if novel else self.no_progress_actions + 1
        self._recent_signatures.append(signature)

    def restore(self, messages: Sequence[Mapping[str, Any]]) -> None:
        """Replay the same ordered result transitions from a checkpoint transcript."""
        self.clear_read_evidence()
        self._recent_signatures.clear()
        self._recent_non_read_signatures.clear()
        self.no_progress_actions = 0
        self._repeat_warning_sent = False
        index = 0
        while index < len(messages):
            message = messages[index]
            index += 1
            if message.get("role") == "user":
                if message.get("content") in REPLAY_CONTROL_MESSAGES:
                    self._repeat_warning_sent = True
                continue
            if message.get("role") != "assistant":
                continue
            content = message.get("content")
            if not isinstance(content, str):
                continue
            try:
                action = parse_agent_action(content)
            except ValueError:
                signature = progress_signature(content)
                tool_calls: list[dict[str, Any]] = []
                action = {}
            else:
                signature = progress_signature(None, action=action)
                try:
                    tool_calls = normalize_tool_calls(action)
                except ValueError:
                    tool_calls = []
            if signature:
                self._recent_signatures.append(signature)
            if not tool_calls or action.get("type") != "tool_call":
                continue

            result_index = index
            tool_results: list[tuple[Mapping[str, Any], bool, str]] = []
            for call in tool_calls:
                if result_index >= len(messages):
                    break
                observation = messages[result_index]
                observation_content = observation.get("content")
                match = (
                    _OBSERVATION_HEADER_RE.match(observation_content)
                    if observation.get("role") == "user" and isinstance(observation_content, str)
                    else None
                )
                if match is None or match.group("name") != call.get("name"):
                    break
                result_index += 1
                tool_results.append(
                    (
                        call,
                        match.group("ok") == "True",
                        observation_content[match.end() :],
                    )
                )
            self._record_tool_results(tool_results)
            self.repeated_evidence = False
            index = result_index
