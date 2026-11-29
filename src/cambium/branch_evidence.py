"""Pure validation of branch-history checkpoint and transcript evidence."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from typing import Any

from .branch_refs import BranchHistoryError


def checkpoint_messages(
    value: Mapping[str, Any],
    *,
    task_id: str | None = None,
    generation: int | None = None,
    turn: int | None = None,
) -> list[dict[str, str]]:
    for key in ("generation", "turn"):
        actual = value.get(key)
        if type(actual) is not int or actual <= 0:
            raise BranchHistoryError(f"checkpoint {key} is missing or invalid")
    for key, expected in (("task_id", task_id), ("generation", generation), ("turn", turn)):
        actual = value.get(key)
        if (
            expected is not None
            and actual is not None
            and (type(actual) is not type(expected) or actual != expected)
        ):
            raise BranchHistoryError(f"checkpoint {key} does not match the recorded tool exchange")
    candidates: Any = value.get("transcript")
    if candidates is None:
        content = value.get("content")
        if isinstance(content, Mapping):
            candidates = [
                *(content.get("provider_messages") or []),
                *(content.get("continuation_suffix") or []),
            ]
        else:
            candidates = [
                *(value.get("provider_messages") or []),
                *(value.get("continuation_suffix") or []),
            ]
    if not isinstance(candidates, list):
        raise BranchHistoryError("checkpoint has no transcript")
    messages: list[dict[str, str]] = []
    for message in candidates:
        if not isinstance(message, Mapping):
            continue
        role = message.get("role")
        content = message.get("content")
        if isinstance(role, str) and isinstance(content, str):
            messages.append({"role": role, "content": content})
    return messages


def extract_tool_exchange(
    messages: Sequence[Mapping[str, str]], tool: str, batch_index: int = 0
) -> tuple[str, str]:
    for index in range(len(messages) - 1, -1, -1):
        message = messages[index]
        if message.get("role") != "assistant":
            continue
        content = message.get("content", "")
        try:
            action = json.loads(content)
        except (json.JSONDecodeError, RecursionError):
            continue
        if not isinstance(action, Mapping) or action.get("type") != "tool_call":
            continue
        calls = action.get("calls") if "calls" in action else [action]
        if not isinstance(calls, list) or batch_index < 0 or batch_index >= len(calls):
            continue
        selected_call = calls[batch_index]
        if not isinstance(selected_call, Mapping) or selected_call.get("name") != tool:
            continue
        observation = ""
        observation_count = 0
        for candidate in messages[index + 1 :]:
            if candidate.get("role") == "assistant":
                break
            if candidate.get("role") != "user":
                continue
            candidate_content = candidate.get("content", "")
            if not candidate_content.startswith("tool "):
                continue
            if observation_count == batch_index:
                observation = candidate_content
                break
            observation_count += 1
        return content, observation
    return "", ""


_TOOL_OBSERVATION_RE = re.compile(
    r"\Atool (?P<name>\S+) ok=(?P<ok>true|false)(?:\n|\Z)", re.IGNORECASE
)


def validate_tool_observation(observation: str, tool: str, expected_ok: bool) -> None:
    match = _TOOL_OBSERVATION_RE.match(observation)
    if match is None:
        raise BranchHistoryError("recorded tool observation is missing its exact header")
    if match.group("name") != tool:
        raise BranchHistoryError("recorded tool observation does not match the tool event")
    observed_ok = match.group("ok").casefold() == "true"
    if observed_ok != expected_ok:
        raise BranchHistoryError("recorded tool observation disagrees with the tool event")
