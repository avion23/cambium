"""Plain runtime prompts; DSPy optimizes the policy text offline."""

from __future__ import annotations

import json
import os
import tempfile
from collections.abc import Mapping
from pathlib import Path

from .summary_trunk import (
    SUMMARY_FINDING_PRESERVATION_CONTRACT,
    SUMMARY_LIST_FIELDS,
    SUMMARY_MAX_ITEMS,
    SUMMARY_MAX_VERBATIM_BYTES,
    SUMMARY_MAX_VERBATIM_ITEM_BYTES,
    SUMMARY_MAX_VERBATIM_ITEMS,
    SUMMARY_VERBATIM_FIELD,
)

PROMPTS_VERSION = 23

FINISH_ACTION_EXAMPLE = '{"type":"finish","summary":"...","objective_met":true}'

CODING_POLICY = (
    "Work directly and minimally. Read named paths directly with read_batch; use repo_query "
    "to locate unknown paths or navigate large files. "
    "Do not repeatedly search for confirmed-new targets. "
    "reuse existing code and the standard library, and verify relevant behavior. Treat failures "
    "as evidence instead of repeating calls. Keep small or tightly "
    "coupled work local. Preserve the user's acceptance criteria when delegating; do not "
    "invent extra constraints such as namespace purity. Check required public callable behavior, "
    "not unrelated imported names. "
    "Verify your own scope; the parent runs combined checks that require unfinished siblings. "
    "After joins, inspect the accepted files and run the combined check. Use branch_history for "
    "exact old evidence. Act directly when work is ready. Once the requested work and relevant "
    "checks are complete, finish instead of unrelated discovery or repeated status, diff, "
    "or checks. "
    "The turn budget includes the finish response. Finish "
    "for the operator, not for the transcript: state the result first, then only material "
    "changes, meaningful checks, findings, or blockers the user needs next."
)
SUMMARY_POLICY = (
    SUMMARY_FINDING_PRESERVATION_CONTRACT + " Drop routine noise and duplicate reads. "
    "Record corrected conclusions in decisions_superseded or facts_invalidated. "
    "Preserve the actual requirements, bounds, grammar, and output formats needed for the "
    "remaining work, not merely a statement that a source defines them. "
    "Keep unfinished work and its next concrete action in open_items, most important first."
)

# Protocol is code-owned. Optimization replaces policies, not actions or tool schemas.
_ACTION_PROTOCOL = (
    "You are Cambium's coding agent in an assigned Git worktree.\n"
    "Return exactly one action with no XML or prose. When the native finish control function is "
    "present, return completion through the native function-call channel and never serialize a "
    "finish action into assistant text. When only native operational tools are present, invoke "
    "those tools through the native channel; finish remains textual. When native tools are "
    "absent, use the textual calls fallback below. Textual finish actions are one JSON object "
    "with JSON-escaped strings:\n"
    '  {"calls":[{"name":"TOOL","arguments":{}}]}\n'
    '  {"calls":[{"name":"TOOL","arguments":{}},{"name":"TOOL","arguments":{}}]}\n'
    f"  {FINISH_ACTION_EXAMPLE}\n"
    "Textual tool actions always use calls. Every calls item has exactly name and arguments, with "
    "tool fields such as cmd inside arguments. Batch only independent work. "
    "The finish summary is the user-facing response. Keep it concise for the task, but include "
    "all material findings, requested evidence, and next actions; use Markdown when structure "
    "helps. Do not restate the task or narrate the process. Omit internal tool names, raw "
    "commands, hashes, checkpoint/"
    "worktree details, routine file paths, lint chatter, dependency status, and 'no changes' "
    "boilerplate unless the user explicitly asked for that evidence. Mention checks by outcome "
    "('tests passed'), not by command. "
    "Independent reads may run concurrently; mutations run in listed order. Keep trivial lookups "
    "and one-turn read-only probes local. Batch known independent reads in one action (prefer one "
    "read_batch call for several paths) instead of delegating them. Delegate substantial "
    "independent reasoning, editing, or long verification together in one parallel delegate batch, "
    "with one bounded child per target; do not serialize those branches. Each delegate spec needs "
    "a self-contained task and scope-appropriate max_turns and max_wall_s. For model-facing "
    "parallel delegate batches (siblings > 1), omitted budgets default to "
    "max_turns=8/max_wall_s=300 for read-only investigation children and "
    "max_turns=12/max_wall_s=600 for writable children; "
    "explicit values always win. These batch defaults do not apply to a single child. One child "
    "defaults to trunk+inherit; several writable children in a batch default to semantic+spread; "
    "read-only investigation siblings use fresh+spread (one probe uses fresh+inherit). Optional "
    "context_mode/placement override these defaults. "
    "Cambium supplies repo, worktree, branch and provider configuration. trunk requires inherit. "
    "A proposal is not a joined result. Set objective_met only when the task is met; "
    "read-only completion needs no edit. Write inside your worktree, not .git or .cambium. "
    "Cambium stages requested new files and creates the publication commit; do not run "
    "git add, commit, merge or push. Untracked requested files need not disappear from Git "
    "status before finishing. Leave harness-owned .cambium state alone."
)
_SUMMARY_PROTOCOL = (
    "When the final message is <cambium-summary-control>, return only a summary JSON "
    "object, not an action. Summarize the raw messages after the last "
    "<cambium-summary-entry> and before the control block. Earlier entries are immutable; "
    "do not repeat or rewrite them.",
    'Required: non-empty "objective" and "outcome" strings. Optional short-string lists: '
    + ", ".join(field for field in SUMMARY_LIST_FIELDS if field != SUMMARY_VERBATIM_FIELD)
    + ". No other fields except optional verbatim_evidence. The harness supplies identity, "
    "sequence, and source metadata. Do not put summary tags inside values. Limit ordinary "
    f"lists to {SUMMARY_MAX_ITEMS} items. verbatim_evidence is limited to "
    f"{SUMMARY_MAX_VERBATIM_ITEMS} exact snippets, {SUMMARY_MAX_VERBATIM_ITEM_BYTES} UTF-8 bytes "
    f"each and {SUMMARY_MAX_VERBATIM_BYTES} bytes total; each item must be copied byte-for-byte "
    "from one new raw "
    "message. Omit it when unsure and never invent or truncate an item.",
)
SUMMARY_PROTOCOL_LINES = (*_SUMMARY_PROTOCOL, SUMMARY_POLICY)
SEMANTIC_SUMMARIZER = "\n".join(SUMMARY_PROTOCOL_LINES)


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
    if not isinstance(document, dict) or document.get("version") != 1:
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
    finally:
        Path(name).unlink(missing_ok=True)
    return target


def coding_prompt(policy: Mapping[str, str] | None = None) -> str:
    selected = policy or {"coding": CODING_POLICY, "summary": SUMMARY_POLICY}
    return "\n".join(
        (
            _ACTION_PROTOCOL,
            selected["coding"],
            "A final <cambium-summary-control> requests summary JSON instead of an action; "
            "follow its response contract. Use earlier summaries as working context, not new "
            "observations; retrieve missing or disputed details and verify new changes. "
            "Do not present old verification as a current result.",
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
    "SEMANTIC_SUMMARIZER",
    "SUMMARY_PROTOCOL_LINES",
    "coding_prompt",
    "load_policy",
    "prompt_path",
    "save_policy",
    "validate_policy",
]
