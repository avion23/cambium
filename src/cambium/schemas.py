"""JSON Schema definitions and validation for worker actions and tool calls.

The module deliberately uses only the standard library.  The schemas are
plain dictionaries so they can be passed directly to an LLM client, while
``validate_tool_call`` supplies deterministic feedback when a call is invalid.
"""

from __future__ import annotations

import math
import re
import types
from dataclasses import MISSING, fields, is_dataclass
from enum import Enum
from pathlib import Path
from typing import Annotated, Any, Literal, Union, cast, get_args, get_origin, get_type_hints


def _enum_schema(enum_type: type[Enum]) -> dict[str, Any]:
    values = [member.value for member in enum_type]
    schema: dict[str, Any] = {"enum": values}
    if values and all(type(value) is type(values[0]) for value in values):
        schema.update(_type_schema(type(values[0])))
    return schema


_SCALAR_TYPE_SCHEMAS: dict[Any, dict[str, Any]] = {
    bool: {"type": "boolean"},
    int: {"type": "integer"},
    float: {"type": "number"},
    str: {"type": "string"},
    None: {"type": "null"},
    type(None): {"type": "null"},
}


def _type_schema(annotation: Any) -> dict[str, Any]:
    origin = get_origin(annotation)

    if origin is Annotated:
        base, *metadata = get_args(annotation)
        schema = _type_schema(base)
        descriptions = [item for item in metadata if isinstance(item, str) and item]
        if descriptions:
            schema.setdefault("description", descriptions[0])
        return schema

    if origin in (Union, types.UnionType):
        return {"anyOf": [_type_schema(option) for option in get_args(annotation)]}

    if origin is Literal:
        values = list(get_args(annotation))
        literal_schema: dict[str, Any] = {"enum": values}
        if values and all(type(value) is type(values[0]) for value in values):
            literal_schema.update(_type_schema(type(values[0])))
        return literal_schema

    if annotation in (Any, object):
        return {}
    if annotation in _SCALAR_TYPE_SCHEMAS:
        return dict(_SCALAR_TYPE_SCHEMAS[annotation])
    if isinstance(annotation, type) and issubclass(annotation, Enum):
        return _enum_schema(annotation)
    if isinstance(annotation, type) and issubclass(annotation, Path):
        return {"type": "string"}
    if annotation is list or origin is list:
        args = get_args(annotation)
        return {"type": "array", "items": _type_schema(args[0]) if args else {}}
    if annotation is dict or origin is dict:
        args = get_args(annotation)
        return {
            "type": "object",
            "additionalProperties": _type_schema(args[1]) if len(args) > 1 else {},
        }
    if isinstance(annotation, type) and is_dataclass(annotation):
        return dataclass_to_json_schema(annotation)
    return {}


def dataclass_to_json_schema(cls: type[Any]) -> dict[str, Any]:
    """Convert a dataclass into a strict JSON Schema object."""
    if not is_dataclass(cls):
        raise TypeError("dataclass_to_json_schema() requires a dataclass")

    target = cls if isinstance(cls, type) else type(cls)
    try:
        annotations = get_type_hints(target, include_extras=True)
    except (NameError, TypeError):
        annotations = {}

    properties: dict[str, Any] = {}
    required: list[str] = []
    for field in fields(cls):
        schema = _type_schema(annotations.get(field.name, field.type))
        description = getattr(field, "doc", None)
        if not description:
            for key in ("description", "doc", "comment", "type_comment"):
                description = field.metadata.get(key)
                if description:
                    break
        if description:
            schema["description"] = str(description).strip()
        properties[field.name] = schema
        if field.default is MISSING and field.default_factory is MISSING:
            required.append(field.name)

    return {
        "type": "object",
        "properties": properties,
        "required": required,
        "additionalProperties": False,
    }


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
            "description": "Completion summary.",
        },
        "objective_met": {
            "type": "boolean",
            "description": "Whether the task objective was met.",
        },
        # The worker strips this optional reasoning field before persistence.
        "thought": {},
    },
    "required": ["type", "summary", "objective_met"],
    "additionalProperties": False,
}


def _native_control_tool_schema(action_schema: dict[str, Any]) -> dict[str, Any]:
    """Derive one native control function from its canonical action schema."""
    properties = action_schema["properties"]
    action_type = properties["type"]["enum"][0]
    return {
        "name": action_type,
        "description": action_schema["description"],
        "parameters": {
            "type": "object",
            "properties": {
                name: schema
                for name, schema in properties.items()
                if name not in {"type", "thought"}
            },
            "required": [
                name for name in action_schema["required"] if name not in {"type", "thought"}
            ],
            "additionalProperties": False,
        },
    }


NATIVE_CONTROL_TOOL_SCHEMAS: tuple[dict[str, Any], ...] = tuple(
    _native_control_tool_schema(schema) for schema in (FINISH_ACTION_SCHEMA,)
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
                "old_string": {"type": "string", "description": "Text to replace."},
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
                    "items": {"type": "string"},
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
            "window needs path+line; lsp needs path+method."
        ),
        "parameters": _parameters(
            {
                "action": {
                    "type": "string",
                    "enum": ["tree", "search", "symbols", "references", "window", "lsp"],
                },
                "query": {"type": "string", "minLength": 1},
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
            "Read recorded branches, tools or transcript without rerunning them. Start with "
            "branches or tools; reopen a tool by ref. Page durable large output as exact, "
            "hash-verified bytes with output_offset/output_limit. transcript needs task_id; offset "
            "is zero-based; limit is at most 64 rows."
        ),
        "parameters": _parameters(
            {
                "action": {"type": "string", "enum": ["branches", "tools", "tool", "transcript"]},
                "task_id": {"type": "string", "minLength": 1},
                "ref": {"type": "string", "minLength": 1},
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
                    "description": "Stable id for the proposed child task.",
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
                            "description": ("Capability constraints used by supervisor admission."),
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


def _type_matches(value: Any, schema: dict[str, Any]) -> bool:
    if "anyOf" in schema:
        return any(_type_matches(value, option) for option in schema["anyOf"])
    expected = schema.get("type")
    if expected is None:
        return True
    if isinstance(expected, list):
        return any(_type_matches(value, {"type": item}) for item in expected)
    return {
        "null": value is None,
        "boolean": type(value) is bool,
        "integer": type(value) is int,
        "number": type(value) in (int, float),
        "string": type(value) is str,
        "array": type(value) is list,
        "object": type(value) is dict,
    }.get(expected, False)


def _expected_type(schema: dict[str, Any]) -> str:
    expected = schema.get("type")
    if isinstance(expected, list):
        return " or ".join(expected)
    if isinstance(expected, str):
        return expected
    options = schema.get("anyOf")
    if options:
        return " or ".join(_expected_type(option) for option in options)
    return "value"


def _validate_string_value(schema: dict[str, Any], value: str, label: str) -> list[str]:
    errors: list[str] = []
    min_length = schema.get("minLength")
    if isinstance(min_length, int) and not isinstance(min_length, bool) and len(value) < min_length:
        unit = "character" if min_length == 1 else "characters"
        errors.append(f"validation failed: '{label}' must have at least {min_length} {unit}")
    max_length = schema.get("maxLength")
    if isinstance(max_length, int) and not isinstance(max_length, bool) and len(value) > max_length:
        unit = "character" if max_length == 1 else "characters"
        errors.append(f"validation failed: '{label}' must have at most {max_length} {unit}")
    pattern = schema.get("pattern")
    if isinstance(pattern, str):
        try:
            matched = re.search(pattern, value) is not None
        except re.error:
            matched = False
        if not matched:
            errors.append(f"validation failed: '{label}' must match pattern {pattern!r}")
    return errors


def _validate_numeric_value(schema: dict[str, Any], value: int | float, label: str) -> list[str]:
    if not math.isfinite(value):
        return [f"validation failed: '{label}' must be finite"]
    errors: list[str] = []
    minimum = schema.get("minimum")
    if isinstance(minimum, int | float) and not isinstance(minimum, bool) and value < minimum:
        errors.append(f"validation failed: '{label}' must be >= {minimum}")
    exclusive_minimum = schema.get("exclusiveMinimum")
    if isinstance(exclusive_minimum, bool):
        if exclusive_minimum and isinstance(minimum, int | float) and value <= minimum:
            errors.append(f"validation failed: '{label}' must be > {minimum}")
    elif (
        isinstance(exclusive_minimum, int | float)
        and not isinstance(exclusive_minimum, bool)
        and value <= exclusive_minimum
    ):
        errors.append(f"validation failed: '{label}' must be > {exclusive_minimum}")
    maximum = schema.get("maximum")
    if isinstance(maximum, int | float) and not isinstance(maximum, bool) and value > maximum:
        errors.append(f"validation failed: '{label}' must be <= {maximum}")
    exclusive_maximum = schema.get("exclusiveMaximum")
    if isinstance(exclusive_maximum, bool):
        if exclusive_maximum and isinstance(maximum, int | float) and value >= maximum:
            errors.append(f"validation failed: '{label}' must be < {maximum}")
    elif (
        isinstance(exclusive_maximum, int | float)
        and not isinstance(exclusive_maximum, bool)
        and value >= exclusive_maximum
    ):
        errors.append(f"validation failed: '{label}' must be < {exclusive_maximum}")
    return errors


def _validate_array_value(schema: dict[str, Any], value: list[Any], label: str) -> list[str]:
    errors: list[str] = []
    min_items = schema.get("minItems")
    if isinstance(min_items, int) and not isinstance(min_items, bool) and len(value) < min_items:
        errors.append(f"validation failed: '{label}' must have at least {min_items} items")
    max_items = schema.get("maxItems")
    if isinstance(max_items, int) and not isinstance(max_items, bool) and len(value) > max_items:
        errors.append(f"validation failed: '{label}' must have at most {max_items} items")
    item_schema = schema.get("items", {})
    if isinstance(item_schema, dict):
        for index, item in enumerate(value):
            errors.extend(_validate_value(item_schema, item, f"{label}[{index}]"))
    return errors


def _validate_dict_value(schema: dict[str, Any], value: dict[str, Any], label: str) -> list[str]:
    errors: list[str] = []
    min_props = schema.get("minProperties")
    if isinstance(min_props, int) and not isinstance(min_props, bool) and len(value) < min_props:
        errors.append(f"validation failed: '{label}' must have at least {min_props} properties")
    max_props = schema.get("maxProperties")
    if isinstance(max_props, int) and not isinstance(max_props, bool) and len(value) > max_props:
        errors.append(f"validation failed: '{label}' must have at most {max_props} properties")
    errors.extend(_validate_object(schema, value, label))
    return errors


def _validate_value(schema: dict[str, Any], value: Any, label: str) -> list[str]:
    """Validate one value, including the constraints on nested schemas."""
    options = schema.get("anyOf")
    if isinstance(options, list):
        option_errors = [
            _validate_value(option, value, label) for option in options if isinstance(option, dict)
        ]
        if any(not option_error for option_error in option_errors):
            return []
        return [f"validation failed: '{label}' must be {_expected_type(schema)}"]
    if not _type_matches(value, schema):
        return [f"validation failed: '{label}' must be {_expected_type(schema)}"]
    allowed = schema.get("enum")
    if allowed is not None and not any(
        type(value) is type(item) and value == item for item in allowed
    ):
        return [f"validation failed: '{label}' must be one of {allowed!r}"]
    if type(value) is str:
        return _validate_string_value(schema, value, label)
    if type(value) in (int, float):
        return _validate_numeric_value(schema, cast(int | float, value), label)
    if isinstance(value, list):
        return _validate_array_value(schema, value, label)
    if isinstance(value, dict):
        return _validate_dict_value(schema, value, label)
    return []


def _validate_object(
    schema: dict[str, Any], arguments: dict[str, Any], prefix: str = ""
) -> list[str]:
    errors: list[str] = []
    properties = schema.get("properties", {})
    if not isinstance(properties, dict):
        properties = {}
    for name in schema.get("required", []):
        if name not in arguments:
            label = f"{prefix}.{name}" if prefix else name
            errors.append(
                f"validation failed: missing '{label}' ({_expected_type(properties.get(name, {}))})"
            )

    for name, value in arguments.items():
        label = f"{prefix}.{name}" if prefix else name
        property_schema = properties.get(name)
        if property_schema is None:
            additional = schema.get("additionalProperties")
            if additional == False:  # noqa: E712
                errors.append(f"validation failed: unknown argument '{label}'")
            elif isinstance(additional, dict):
                errors.extend(_validate_value(additional, value, label))
            continue
        if isinstance(property_schema, dict):
            errors.extend(_validate_value(property_schema, value, label))
    return errors


def validate_tool_call(schema: dict[str, Any], call: dict[str, Any]) -> list[str]:
    """Return LLM-facing structural validation errors for one tool call.

    ``call`` may be the argument object itself or an LLM envelope containing
    ``name`` and ``arguments``.  No values are coerced.
    """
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
        errors.append("validation failed: 'arguments' must be an object")
        return errors
    errors.extend(_validate_object(parameters, arguments))
    return errors
