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

PROMPTS_VERSION = 27

FINISH_ACTION_EXAMPLE = '{"type":"finish","summary":"...","objective_met":true}'

CODING_POLICY = (
    "Work directly and minimally. Read named paths with read_batch; use repo_query to locate "
    "unknown paths or navigate large files, and don't re-search confirmed-new targets. Reuse "
    "existing code "
    "and the standard library; verify relevant behavior and treat failures as evidence, not a "
    "reason to repeat calls. Keep small or tightly coupled work local. Preserve the stated input "
    "contract and acceptance criteria; invent no unstated domain restrictions, including when "
    "delegating. Derive meaningful behavior checks from the input contract and acceptance "
    "criteria; check required public behavior, not unrelated imports. Verify your scope; "
    "the parent runs checks that need unfinished siblings. "
    "After joins, inspect accepted files and run the combined check. Use branch_history for exact "
    "prior evidence. For edits, inspect the final diff once and run relevant checks. Don't reread "
    "unchanged regions already fully covered by reviewed evidence or batch duplicate evidence "
    "merely because calls are independent. Read missing or partial context, or refresh evidence "
    "that may have changed, when needed for correctness; read the full file when the diff does "
    "not cover it. Batch independent final checks with the diff when useful. Once requested work "
    "and relevant checks are complete, finish without unrelated discovery or repeated status, "
    "diff, or checks. "
    "The turn budget includes the finish response."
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
    "Return exactly one action, with no XML or prose. If the native finish control is present, "
    "finish only through its function-call channel, never assistant text. If only native "
    "operational tools are present, call them natively and finish textually. Without native tools, "
    "use this JSON fallback; textual finish is one JSON object with escaped strings:\n"
    '  {"calls":[{"name":"TOOL","arguments":{}}]}\n'
    '  {"calls":[{"name":"TOOL","arguments":{}},{"name":"TOOL","arguments":{}}]}\n'
    f"  {FINISH_ACTION_EXAMPLE}\n"
    "Textual tool actions use calls; each item has exactly name and arguments, with fields such as "
    "cmd inside arguments. Batch only independent work. State the result first. The user-facing "
    "summary is concise but includes material findings, requested evidence, and next actions; "
    "use Markdown when helpful. Don't restate the task or narrate process. Unless requested, omit "
    "internal tool "
    "names, raw commands, hashes, checkpoint/worktree details, routine paths, lint chatter, "
    "dependency status, and no-change boilerplate. Report checks by outcome, not command. "
    "Run independent reads concurrently and mutations in listed order. Keep trivial lookups and "
    "one-turn read-only probes local; batch known independent reads in one action, preferably one "
    "read_batch call rather than delegate them. Delegate substantial independent reasoning, "
    "editing, or long verification in one parallel batch, with one bounded child per target; do "
    "not serialize those branches. "
    "Each spec needs a self-contained task and scope-appropriate max_turns/max_wall_s. For "
    "parallel model-facing batches with multiple siblings, omitted budgets are 8 turns/300 "
    "seconds for read-only investigations or 12 turns/600 seconds for writable children; explicit "
    "values win. These defaults do not apply to a single child, whose execution budgets are "
    "inherited. One child defaults to trunk+inherit; multiple writable children default to "
    "semantic+spread; read-only siblings default to fresh+spread (one probe: fresh+inherit). "
    "Explicit context_mode/placement override these defaults; trunk requires inherit. "
    "Cambium supplies the repo, worktree, branch, and provider configuration. A proposal is not a "
    "joined result. Set objective_met only when the task is met; read-only completion needs no "
    "edit. "
    "Write in your worktree, not .git or .cambium. Cambium stages requested new files and creates "
    "the publication commit; do not git add, commit, merge, or push. Untracked requested files may "
    "remain. Leave harness-owned .cambium state alone."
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
    "SEMANTIC_SUMMARIZER",
    "SUMMARY_PROTOCOL_LINES",
    "coding_prompt",
    "load_policy",
    "prompt_path",
    "save_policy",
    "validate_policy",
]
