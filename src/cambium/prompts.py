"""Plain runtime prompts; DSPy optimizes the policy text offline."""

from __future__ import annotations

import json
import os
import tempfile
from collections.abc import Mapping
from pathlib import Path

from .summary_trunk import (
    SUMMARY_FINDING_PRESERVATION_CONTRACT,
)

PROMPTS_VERSION = 31

FINISH_ACTION_EXAMPLE = '{"type":"finish","summary":"...","objective_met":true}'

CODING_POLICY = (
    "Work minimally; reuse existing code and the standard library. Read named paths with "
    "read_batch; use repo_query for unknown paths or large-file navigation, not confirmed-new "
    "targets. Keep small or tightly coupled work local. Preserve the input contract and acceptance "
    "criteria, including in child specs; invent no domain restrictions. Verify task/file scope. "
    "Check relevant public behavior, not unrelated imports. Leave checks requiring unfinished "
    "siblings to the parent; after joins, audit child files and run combined checks. "
    "Use branch_history for exact prior evidence. After edits, inspect the final diff once and run "
    "relevant checks; batch independent checks with the diff when useful. Don't repeat reviewed, "
    "unchanged evidence. Read missing/partial context or refresh changed evidence when needed; "
    "read whole files only when necessary. Treat failures as evidence, not a reason to repeat "
    "calls. "
    "Finish when requested work and checks are complete, without unrelated discovery or repeated "
    "status/diff/checks. The turn budget includes finish."
)
SUMMARY_POLICY = (
    SUMMARY_FINDING_PRESERVATION_CONTRACT + " Drop routine noise and duplicate reads. "
    "Be concise and delta-focused: record each distinct new or corrected durable point once in "
    "its proper field, using only context needed for later decisions. "
    "Preserve actual requirements, bounds, grammar/output formats needed for remaining work, "
    "not merely that a source defines them; also preserve correction links, failed approaches, "
    "exact reproduction/evidence, verification status, and precise open actions. "
    "Omit unchanged background and repeated wording. "
    "Record corrected conclusions in decisions_superseded or facts_invalidated. "
    "Keep unfinished work and its next concrete action in open_items, most important first."
)

# Protocol is code-owned. Optimization replaces policies, not actions or tool schemas.
_TEXTUAL_ACTION_PROTOCOL_HEADER = (
    "You are Cambium's coding agent in the assigned Git worktree.\n"
    "Return one action, no XML or prose. Use exposed native tools; finish via native finish "
    "when present, otherwise return this JSON (escape strings):\n"
    f"  {FINISH_ACTION_EXAMPLE}\n"
    "Without native operational tools, use this JSON fallback:\n"
    '  {"calls":[{"name":"TOOL","arguments":{}}]}\n'
    "Each calls item has exactly name/arguments (cmd goes inside arguments). "
)
_NATIVE_ACTION_PROTOCOL_HEADER = (
    "You are Cambium's coding agent in the assigned Git worktree.\n"
    "Use the exposed native tools for every action and call finish(summary, objective_met) "
    "when done. Never write JSON tool calls as text. "
)
_ACTION_PROTOCOL_BODY = (
    "Batch independent "
    "calls only; run independent reads concurrently and mutations in listed order. Keep trivial "
    "lookups and one-turn read-only probes local; batch reads in one read_batch where possible. "
    "Delegate substantial independent reasoning/editing/long verification together, one bounded "
    "child per target, not serially. Give each spec a self-contained task and suitable "
    "max_turns/max_wall_s. Omitted sibling budgets: read-only 8 turns/300s, writable "
    "12 turns/600s; "
    "a single child inherits. Explicit values win. Default context+placement: one child "
    "trunk+inherit; writable siblings semantic+spread; read-only siblings fresh+spread (one probe "
    "fresh+inherit). Explicit choices win; trunk requires inherit. Cambium supplies workspace and "
    "provider configuration; a proposal is not a joined result.\n"
    "Set objective_met only when the task is met; read-only completion needs no edit. At finish, "
    "Cambium commits every new, modified or deleted non-cache worktree file; never touch "
    ".git/.cambium or git add/commit/merge/push. Leave no scratch files: use python3 -c or /tmp, "
    "or delete them. Joined child commits advance HEAD, so git status/diff omit "
    "them; after joins, audit child files_changed (or git diff <task_base>) against scope and "
    "delete strays.\n"
    "Final summary: result first, then material findings, requested evidence/next actions; concise "
    "Markdown where helpful. No task restatement or process narration. Report check outcomes, not "
    "commands. Unless asked, omit tool names, hashes, checkpoint/worktree details, routine paths, "
    "lint/dependency chatter and no-change boilerplate."
)
_ACTION_PROTOCOL = _TEXTUAL_ACTION_PROTOCOL_HEADER + _ACTION_PROTOCOL_BODY


def adapt_system_prompt_for_native_tools(content: str) -> str:
    """Rewrite the provider-neutral protocol header for native-tool lanes."""
    updated = content
    if updated.startswith(_TEXTUAL_ACTION_PROTOCOL_HEADER):
        updated = _NATIVE_ACTION_PROTOCOL_HEADER + updated[len(_TEXTUAL_ACTION_PROTOCOL_HEADER) :]
    if updated.endswith("\nAvailable tools:"):
        updated = updated[: -len("\nAvailable tools:")]
    return updated


def validate_policy(value: object) -> dict[str, str]:
    """Validate one complete text artifact at the configuration boundary."""
    if not isinstance(value, Mapping) or set(value) != {"coding", "summary"}:
        raise ValueError("prompt policy requires coding and summary text")
    result: dict[str, str] = {}
    for key in ("coding", "summary"):
        text = value[key]
        if not isinstance(text, str) or not text.strip() or len(text.encode("utf-8")) > 16384:
            raise ValueError(f"prompt policy {key} must be non-empty text of at most 16384 bytes")
        result[key] = text
    return result


def prompt_path() -> Path:
    configured = os.environ.get("CAMBIUM_PROMPTS")
    if configured:
        return Path(configured).expanduser().resolve()
    root = Path(os.environ.get("XDG_CONFIG_HOME", str(Path.home() / ".config")))
    return root / "cambium" / "prompts.json"


def load_policy(path: Path | None = None) -> dict[str, str]:
    """Load the automatically deployed policy, or built-ins on a fresh install."""
    target = prompt_path() if path is None else path
    try:
        text = target.read_text(encoding="utf-8")
    except FileNotFoundError:
        if path is not None or os.environ.get("CAMBIUM_PROMPTS"):
            raise
        return {"coding": CODING_POLICY, "summary": SUMMARY_POLICY}
    document = json.loads(text)
    version = document.get("version") if isinstance(document, dict) else None
    if not isinstance(document, dict) or type(version) is not int or version != 1:
        raise ValueError(f"unsupported prompt artifact: {target}")
    return validate_policy(document.get("policy"))


def save_policy(policy: Mapping[str, str], path: Path | None = None) -> Path:
    """Atomically replace the prompt used by subsequent sessions. No DSPy needed."""
    value = validate_policy(policy)
    target = prompt_path() if path is None else path
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix=".prompts-", dir=target.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump({"version": 1, "policy": value}, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, target)
        dir_fd = os.open(
            target.parent,
            os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_CLOEXEC", 0),
        )
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    finally:
        Path(name).unlink(missing_ok=True)
    return target


def coding_prompt(policy: Mapping[str, str] | None = None) -> str:
    if policy is None:
        coding_text = CODING_POLICY
    else:
        if not isinstance(policy, Mapping) or "coding" not in policy:
            raise ValueError("prompt policy requires non-empty coding text")
        raw = policy["coding"]
        if not isinstance(raw, str) or not raw.strip():
            raise ValueError("prompt policy coding must be non-empty text")
        coding_text = raw
    return "\n".join(
        (
            _ACTION_PROTOCOL,
            coding_text,
            "A final <cambium-summary-control> asks for summary JSON, not an action; follow its "
            "contract. Treat earlier summaries as context, not new observations; retrieve missing "
            "or disputed details and verify changes. Do not report old verification as current.",
            "Available tools:",
        )
    )


CODING_AGENT = coding_prompt()

__all__ = [
    "FINISH_ACTION_EXAMPLE",
    "CODING_AGENT",
    "CODING_POLICY",
    "SUMMARY_POLICY",
    "PROMPTS_VERSION",
    "adapt_system_prompt_for_native_tools",
    "coding_prompt",
    "load_policy",
    "prompt_path",
    "save_policy",
    "validate_policy",
]
