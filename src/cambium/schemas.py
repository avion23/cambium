"""JSON Schema definitions and validation for worker actions and tool calls.

Uses only the standard library. Schemas are plain dictionaries passed directly
to LLM clients; ``validate_tool_call`` supplies deterministic validation errors.
"""

from __future__ import annotations

import copy
import math
import re
from typing import Any, TypeGuard, cast


def _parameters(properties: dict[str, dict[str, Any]], required: list[str]) -> dict[str, Any]:
    return {
        "type": "object",
        "properties": properties,
        "required": required,
        "additionalProperties": False,
    }


FINISH_ACTION_SCHEMA: dict[str, Any] = {
    "type": "object",
    "description": (
        "Finish with a summary. objective_met is true only when the objective was met, "
        "including a complete review finding no defect; it is required even when no code changed."
    ),
    "properties": {
        "type": {"type": "string", "enum": ["finish"]},
        "summary": {
            "type": "string",
            "minLength": 1,
            "pattern": "\\S",
            "description": (
                "User-facing completion response. For code changes: concise result, key changes, "
                "and verification outcome. For read-only audits, reviews, or questions: include "
                "the complete requested findings, file/line evidence, and recommendations—this "
                "field is the only deliverable returned to the caller."
            ),
        },
        "objective_met": {
            "type": "boolean",
            "description": "Whether the task objective was met.",
        },
        "thought": {},
    },
    "required": ["type", "summary", "objective_met"],
    "additionalProperties": False,
}


def _native_control_tool_schema(action_schema: dict[str, Any]) -> dict[str, Any]:
    properties = action_schema["properties"]
    return {
        "name": properties["type"]["enum"][0],
        "description": action_schema["description"],
        "parameters": _parameters(
            {k: v for k, v in properties.items() if k not in {"type", "thought"}},
            [k for k in action_schema["required"] if k not in {"type", "thought"}],
        ),
    }


NATIVE_CONTROL_TOOL_SCHEMAS: tuple[dict[str, Any], ...] = (
    _native_control_tool_schema(FINISH_ACTION_SCHEMA),
)

TOOL_SCHEMAS: list[dict[str, Any]] = [
    {
        "name": "write_file",
        "description": (
            "Write UTF-8 text in the assigned worktree; relative paths resolve against cwd. "
            "Reject paths outside it and reserved .git/.cambium metadata."
        ),
        "parameters": _parameters(
            {
                "path": {"type": "string", "description": "Worktree-relative file path."},
                "content": {"type": "string", "description": "Complete file contents."},
            },
            ["path", "content"],
        ),
    },
    {
        "name": "edit_file",
        "description": (
            "Replace exactly one old_string occurrence. Source files may be up to 2 MiB, "
            "independent of read-output limits; reject paths outside the worktree or in reserved "
            ".git/.cambium metadata."
        ),
        "parameters": _parameters(
            {
                "path": {"type": "string", "description": "Worktree-relative file path."},
                "old_string": {"type": "string", "minLength": 1, "description": "Text to replace."},
                "new_string": {"type": "string", "description": "Replacement text."},
            },
            ["path", "old_string", "new_string"],
        ),
    },
    {
        "name": "git_op",
        "description": (
            "Run an allowlisted git operation in the worker worktree. "
            "Pass only flags/paths in args without repeating op."
        ),
        "parameters": _parameters(
            {
                "op": {
                    "type": "string",
                    "enum": ["add", "commit", "status", "diff", "log", "stash"],
                    "description": "Git subcommand to run (e.g. status, diff, log).",
                },
                "args": {
                    "type": "string",
                    "default": "",
                    "description": (
                        "Optional arguments/flags for the subcommand (do not repeat op)."
                    ),
                },
            },
            ["op"],
        ),
    },
    {
        "name": "run_shell",
        "description": (
            "When shell permission is enabled, execute argv directly in the worktree. "
            "Non-zero exits and timeouts return captured output as failure; inspect it before "
            "retrying."
        ),
        "parameters": _parameters(
            {
                "cmd": {
                    "type": "array",
                    "minItems": 1,
                    "items": {"type": "string", "minLength": 1},
                    "description": "Command argv to execute without a shell.",
                },
                "timeout_s": {
                    "type": "integer",
                    "minimum": 1,
                    "default": 120,
                    "description": "Timeout in seconds.",
                },
                "parallel": {
                    "type": "boolean",
                    "default": False,
                    "description": (
                        "Scheduling hint only: true on every member of a multi-command independent "
                        "local-check batch. Runtime allowlist is authoritative; unsupported or "
                        "mutating commands stay serial."
                    ),
                },
            },
            ["cmd"],
        ),
    },
    {
        "name": "read_batch",
        "description": (
            "Read multiple UTF-8 text files; batch reads are the only read method. Relative paths "
            "use cwd; absolute paths may be anywhere. One window covers every path, so use "
            "separate calls for different windows."
        ),
        "parameters": _parameters(
            {
                "paths": {
                    "type": "array",
                    "minItems": 1,
                    "maxItems": 16,
                    "items": {"type": "string"},
                    "description": "File paths to read, in order.",
                },
                "offset": {
                    "type": "integer",
                    "minimum": 1,
                    "description": "Optional 1-based starting line for a read window.",
                },
                "limit": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 100 * 1024,
                    "description": "Optional maximum number of lines in a read window.",
                },
            },
            ["paths"],
        ),
    },
    {
        "name": "repo_query",
        "description": (
            "Navigate code before broad reads: tree lists source files; search matches literal "
            "text; symbols lists declarations; references finds identifier uses (not semantic "
            "references); window reads nearby lines; lsp uses the configured language server and "
            "reports unavailable rather than guessing. search/symbols/references need query; "
            "window needs path (line is an optional 1-based integer, defaults to 1); "
            "lsp needs path+method."
        ),
        "parameters": _parameters(
            {
                "action": {
                    "type": "string",
                    "enum": ["tree", "search", "symbols", "references", "window", "lsp"],
                },
                "query": {"type": "string", "minLength": 1, "pattern": "\\S"},
                "path": {"type": "string", "description": "Worktree-relative path."},
                "line": {"type": "integer", "minimum": 1},
                "column": {"type": "integer", "minimum": 1},
                "limit": {"type": "integer", "minimum": 1, "maximum": 100},
                "exact": {"type": "boolean"},
                "method": {
                    "type": "string",
                    "enum": [
                        "definition",
                        "references",
                        "hover",
                        "document_symbols",
                        "diagnostics",
                    ],
                },
            },
            ["action"],
        ),
    },
    {
        "name": "inspect_state",
        "description": (
            "Read-only task state, children, accepted artifacts, context and resources. "
            "Defaults to your task; use task_id to inspect another branch."
        ),
        "parameters": _parameters({"task_id": {"type": "string", "minLength": 1}}, []),
    },
    {
        "name": "branch_history",
        "description": (
            "Read recorded branches, tools, checkpoints, rollovers or transcript without rerunning "
            "them. Start with branches, tools, checkpoints or rollovers; reopen a tool by ref or "
            "select a transcript checkpoint by ref/checkpoint_ref, turn, epoch, event_id or "
            "session. Page durable large output as exact, hash-verified bytes with "
            "output_offset/output_limit. transcript needs task_id; offset is zero-based; limit is "
            "at most 64 rows."
        ),
        "parameters": _parameters(
            {
                "action": {
                    "type": "string",
                    "enum": [
                        "branches",
                        "tools",
                        "tool",
                        "transcript",
                        "checkpoints",
                        "rollovers",
                    ],
                },
                "task_id": {"type": "string", "minLength": 1},
                "session": {"type": "string", "minLength": 1},
                "ref": {"type": "string", "minLength": 1},
                "checkpoint_ref": {"type": "string", "minLength": 1},
                "turn": {"type": "integer", "minimum": 1},
                "epoch": {"type": "integer", "minimum": 1},
                "event_id": {"type": "integer", "minimum": 1},
                "offset": {"type": "integer", "minimum": 0},
                "limit": {"type": "integer", "minimum": 1, "maximum": 64},
                "output_offset": {"type": "integer", "minimum": 0},
                "output_limit": {"type": "integer", "minimum": 1, "maximum": 8192},
            },
            ["action"],
        ),
    },
    {
        "name": "delegate",
        "description": (
            "Propose substantial independent reasoning, editing or long verification as a full "
            "worker in an isolated Git worktree. The supervisor validates and durably admits or "
            "rejects it. With context reuse, an admitted child may suspend this task until its "
            "result is joined. The child receives no sibling context or hidden reasoning."
        ),
        "parameters": _parameters(
            {
                "child_task_id": {
                    "type": "string",
                    "minLength": 1,
                    "pattern": r"^\S+\Z",
                    "description": "Stable non-whitespace id for the proposed child task.",
                },
                "kind": {
                    "type": "string",
                    "enum": [
                        "feature",
                        "bugfix",
                        "refactor",
                        "test",
                        "docs",
                        "investigation",
                    ],
                    "description": (
                        "Structural task-tree kind (default feature); it does not select a prompt."
                    ),
                },
                "spec": {
                    "type": "object",
                    "description": (
                        "Child workload: task is its contract; context_mode/placement are explicit "
                        "choices, and provider fields constrain but never bypass admission."
                    ),
                    "properties": {
                        "task": {
                            "type": "string",
                            "minLength": 1,
                            "description": (
                                "State the objective, owned files/symbols or investigation area, "
                                "done criteria and verification."
                            ),
                        },
                        "context_mode": {
                            "type": "string",
                            "enum": ["trunk", "semantic", "fresh"],
                            "description": (
                                "Optional parent context: trunk = exact same-provider checkpoint "
                                "prefix (requires inherit); semantic = immutable summary trunk "
                                "under a fresh head; fresh = task contract only."
                            ),
                        },
                        "placement": {
                            "type": "string",
                            "enum": ["inherit", "spread"],
                            "description": (
                                "Optional provider affinity: inherit keeps parent affinity; "
                                "spread prefers another hard-feasible lane, then any feasible lane."
                            ),
                        },
                        "requirements": {
                            "type": "object",
                            "description": "Capability constraints used by supervisor admission.",
                        },
                        "model_candidates": {
                            "type": "array",
                            "minItems": 1,
                            "items": {"type": "string", "minLength": 1},
                            "description": "Allowed model ids, in caller preference order.",
                        },
                        "authorized_providers": {
                            "type": "array",
                            "items": {"type": "string", "minLength": 1},
                            "description": "Provider allowlist inherited within parent authority.",
                        },
                        "authorized_providers_explicit": {
                            "type": "boolean",
                            "description": "Whether an empty allowlist means deny all.",
                        },
                        "max_turns": {
                            "type": "integer",
                            "minimum": 0,
                            "description": (
                                "Optional child turn budget; 0 is unlimited. Supervisor caps it at "
                                "the parent's remaining turns."
                            ),
                        },
                        "max_wall_s": {
                            "type": "integer",
                            "minimum": 30,
                            "description": (
                                "Optional child wall budget in seconds; supervisor caps it at the "
                                "parent's remaining time."
                            ),
                        },
                    },
                    "required": ["task"],
                    "additionalProperties": True,
                },
            },
            ["child_task_id", "spec"],
        ),
    },
]

_TYPE_PREDICATES = {
    "null": lambda v: v is None,
    "boolean": lambda v: type(v) is bool,
    "integer": lambda v: type(v) is int,
    "number": lambda v: type(v) in (int, float),
    "string": lambda v: type(v) is str,
    "array": lambda v: type(v) is list,
    "object": lambda v: type(v) is dict,
}


def _type_matches(value: Any, schema: dict[str, Any]) -> bool:
    if "anyOf" in schema:
        return any(_type_matches(value, option) for option in schema["anyOf"])
    expected = schema.get("type")
    if expected is None:
        return True
    if isinstance(expected, list):
        return any(_type_matches(value, {"type": item}) for item in expected)
    pred = _TYPE_PREDICATES.get(expected)
    return pred(value) if pred is not None else False


def _expected_type(schema: dict[str, Any]) -> str:
    expected = schema.get("type")
    if isinstance(expected, list):
        return " or ".join(expected)
    if isinstance(expected, str):
        return expected
    if options := schema.get("anyOf"):
        return " or ".join(_expected_type(option) for option in options)
    return "value"


def _check_count_bounds(
    schema: dict[str, Any],
    length: int,
    label: str,
    min_key: str,
    max_key: str,
    singular: str,
    plural: str,
) -> list[str]:
    errors: list[str] = []
    low = schema.get(min_key)
    if type(low) is int and length < low:
        errors.append(
            f"validation failed: '{label}' must have at least {low} "
            f"{singular if low == 1 else plural}"
        )
    high = schema.get(max_key)
    if type(high) is int and length > high:
        errors.append(
            f"validation failed: '{label}' must have at most {high} "
            f"{singular if high == 1 else plural}"
        )
    return errors


def _validate_string_value(schema: dict[str, Any], value: str, label: str) -> list[str]:
    errors = _check_count_bounds(
        schema, len(value), label, "minLength", "maxLength", "character", "characters"
    )
    pattern = schema.get("pattern")
    if isinstance(pattern, str):
        try:
            matched = re.search(pattern, value) is not None
        except re.error:
            matched = False
        if not matched:
            errors.append(f"validation failed: '{label}' must match pattern {pattern!r}")
    return errors


def _is_num(val: Any) -> TypeGuard[int | float]:
    return isinstance(val, int | float) and not isinstance(val, bool)


def _validate_numeric_value(schema: dict[str, Any], value: int | float, label: str) -> list[str]:
    if not math.isfinite(value):
        return [f"validation failed: '{label}' must be finite"]
    errors: list[str] = []
    low, exc_low = schema.get("minimum"), schema.get("exclusiveMinimum")
    high, exc_high = schema.get("maximum"), schema.get("exclusiveMaximum")
    if _is_num(low) and value < low:
        errors.append(f"validation failed: '{label}' must be >= {low}")
    if exc_low is True and _is_num(low) and value <= low:
        errors.append(f"validation failed: '{label}' must be > {low}")
    elif _is_num(exc_low) and value <= exc_low:
        errors.append(f"validation failed: '{label}' must be > {exc_low}")
    if _is_num(high) and value > high:
        errors.append(f"validation failed: '{label}' must be <= {high}")
    if exc_high is True and _is_num(high) and value >= high:
        errors.append(f"validation failed: '{label}' must be < {high}")
    elif _is_num(exc_high) and value >= exc_high:
        errors.append(f"validation failed: '{label}' must be < {exc_high}")
    return errors


def _validate_value(schema: dict[str, Any], value: Any, label: str) -> list[str]:
    options = schema.get("anyOf")
    if isinstance(options, list):
        if any(not _validate_value(opt, value, label) for opt in options if isinstance(opt, dict)):
            return []
        return [f"validation failed: '{label}' must be {_expected_type(schema)}"]
    if not _type_matches(value, schema):
        return [f"validation failed: '{label}' must be {_expected_type(schema)}"]
    allowed = schema.get("enum")
    if allowed is not None and not any(type(value) is type(x) and value == x for x in allowed):
        return [f"validation failed: '{label}' must be one of {allowed!r}"]
    if type(value) is str:
        return _validate_string_value(schema, value, label)
    if type(value) in (int, float):
        return _validate_numeric_value(schema, cast(int | float, value), label)
    if isinstance(value, list):
        errors = _check_count_bounds(
            schema, len(value), label, "minItems", "maxItems", "items", "items"
        )
        item_schema = schema.get("items", {})
        if isinstance(item_schema, dict):
            for idx, item in enumerate(value):
                errors.extend(_validate_value(item_schema, item, f"{label}[{idx}]"))
        return errors
    if isinstance(value, dict):
        errors = _check_count_bounds(
            schema, len(value), label, "minProperties", "maxProperties", "properties", "properties"
        )
        errors.extend(_validate_object(schema, value, label))
        return errors
    return []


def _validate_object(
    schema: dict[str, Any], arguments: dict[str, Any], prefix: str = ""
) -> list[str]:
    errors: list[str] = []
    raw_props = schema.get("properties", {})
    properties = raw_props if isinstance(raw_props, dict) else {}
    for name in schema.get("required", []):
        if name not in arguments:
            label = f"{prefix}.{name}" if prefix else name
            errors.append(
                f"validation failed: missing '{label}' ({_expected_type(properties.get(name, {}))})"
            )
    for name, value in arguments.items():
        label = f"{prefix}.{name}" if prefix else name
        prop_schema = properties.get(name)
        if prop_schema is None:
            additional = schema.get("additionalProperties")
            if additional is False:
                errors.append(f"validation failed: unknown argument '{label}'")
            elif isinstance(additional, dict):
                errors.extend(_validate_value(additional, value, label))
        elif isinstance(prop_schema, dict):
            errors.extend(_validate_value(prop_schema, value, label))
    return errors


def validate_tool_call(schema: dict[str, Any], call: dict[str, Any]) -> list[str]:
    """Return LLM-facing structural validation errors for one tool call."""
    parameters = schema.get("parameters", schema)
    if not isinstance(parameters, dict) or parameters.get("type") != "object":
        return ["validation failed: schema parameters must be an object"]
    if not isinstance(call, dict):
        return ["validation failed: tool call must be an object"]

    arguments: Any = call
    errors: list[str] = []
    expected_name = schema.get("name")
    if "arguments" in call:
        arguments = call["arguments"]
        if expected_name is not None and "name" in call and call["name"] != expected_name:
            errors.append(f"validation failed: tool name must be '{expected_name}'")
    elif "name" in call and expected_name is not None:
        if call["name"] != expected_name:
            errors.append(f"validation failed: tool name must be '{expected_name}'")
        arguments = {key: value for key, value in call.items() if key != "name"}

    if not isinstance(arguments, dict):
        return [*errors, "validation failed: 'arguments' must be an object"]
    errors.extend(_validate_object(parameters, arguments))
    return errors


INSPECTION_GIT_OPS: frozenset[str] = frozenset({"status", "diff", "log"})


def exposed_tool_schemas(shell_permission: bool) -> list[dict[str, Any]]:
    """Schemas offered to the model; shell permission and git_op are filtered."""
    schemas: list[dict[str, Any]] = []
    for schema in TOOL_SCHEMAS:
        name = schema["name"]
        if name == "run_shell":
            if shell_permission:
                schemas.append(schema)
            continue
        if name == "git_op":
            restricted = copy.deepcopy(schema)
            op_property = restricted["parameters"]["properties"]["op"]
            op_property["enum"] = [
                value for value in op_property.get("enum", ()) if value in INSPECTION_GIT_OPS
            ]
            schemas.append(restricted)
            continue
        schemas.append(schema)
    return schemas


__all__ = [
    "FINISH_ACTION_SCHEMA",
    "INSPECTION_GIT_OPS",
    "NATIVE_CONTROL_TOOL_SCHEMAS",
    "TOOL_SCHEMAS",
    "exposed_tool_schemas",
    "validate_tool_call",
]
