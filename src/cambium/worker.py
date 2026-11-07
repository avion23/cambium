"""Worker runtime (Opifex seed) — ``python -m cambium.worker``.

Speaks the Nuntius JSON-Lines wire protocol over stdio
(`docs/architecture/architecture.md` §5). By default
one worker executes one task and then exits; when the init carries
``worker_reuse: true`` the worker stays alive after the task and waits for a
rebind init on stdin (eval-3 ADOPT warm pool):

    init                        ->  ready (echoes the init request_id and the
                                    generation fencing token)
    run_task                    ->  heartbeat(s) every ~1s while working
                                ->  response_chunk(s) when finish returns a
                                    user-facing response -> result_envelope
                                    (echoes the run_task request_id, task_id,
                                    and generation) ->
                                    exit_message (connection level; carries
                                    NO request_id)
                                ->  with ``worker_reuse``: result_envelope
                                    then reuse_ready (keeps the process alive)
    init (rebind, reuse only)   ->  clears ALL per-task state (agent loop,
                                    transcript, tool state, LM clients), chdir
                                    to the new worktree, then ready; the
                                    single-init exit behavior is unchanged
                                    when ``worker_reuse`` is absent
    check_health                ->  ok (echoes the request_id, generation)
    steer                       ->  {"action": "cancel"} aborts the current
                                    task (status cancelled); anything else is
                                    logged and ignored (v2.1 hook)
    propose_child (outbound)    ->  after the task body, one message per
                                    entry in the run payload's
                                    ``proposed_children`` list, or during the
                                    agent loop, one message per successful
                                    ``delegate`` tool call; both shapes are
                                    {request_id, parent_task_id,
                                    child_task_id, kind, spec}. The
                                    supervisor validates the revision and
                                    replies with durable ``child_admitted`` /
                                    ``child_rejected`` events (no wire ack)
    cancel                      ->  ok (ack) then abort the current task with
                                    status "cancelled"
    shutdown                    ->  ok (ack), abort the current task, then
                                    exit_message (reason "shutdown") + exit 0

A reuse-enabled worker exits cleanly (code 0) when stdin closes while it is
idle between tasks.

Defensive timeouts (worker self-protection if the supervisor dies):
    - init deadline: no init message within ``INIT_TIMEOUT_S`` (default 30 s,
      env ``CAMBIUM_INIT_TIMEOUT_S``) -> ``fatal_error`` + exit 1.
    - idle deadline: no message from the supervisor within ``IDLE_TIMEOUT_S``
      (default 300 s, env ``CAMBIUM_IDLE_TIMEOUT_S``) after ``ready`` -> the
      worker aborts any current task and exits gracefully (``exit_message``
      reason "idle", exit 0). No ``result_envelope`` is emitted for the
      aborted task — the supervisor is presumed gone.

Task spec (the ``run_task`` body) carries the task and worktree context:

    task_id         stable task id (echoed everywhere)
    scratch_repo    git repo the throwaway worktree is branched from
    worktree_path   where the throwaway worktree is created (must stay under
                    the scratch repo's parent — path safety)
    branch          name of the throwaway branch

The worker runs the provider-backed agent loop: it loads the provider file
named by the worker's absolute
``CAMBIUM_PROVIDERS`` environment variable and iterates bounded
``Diffundo.call`` turns, each accepting exactly one JSON action:

    {"type": "tool_call", "calls": [{"name": <schema name>, "arguments": {...}}, ...]}
    {"type": "finish", "summary": <non-empty summary>, "objective_met": <boolean>}

Legacy tool actions with top-level ``name``/``arguments`` remain accepted and
are normalized to a one-call batch.

The agent acts directly through tool calls and finishes when the objective is
met. With durable context reuse,
completed raw tails become strict immutable semantic deltas. A typed CAST policy
rolls an overgrown delta sequence into a deterministic K0 materialized view while
retaining an immutable rollover manifest outside the active prompt. Without
context reuse, the legacy bounded transcript projection remains available.

Tool calls use the worktree as cwd (with shell/git permissions from
``init.permissions``); file-tool paths may be absolute anywhere on the system
and relative paths resolve against cwd. They emit ``tool_event`` messages and persist
``checkpoint`` state under ``$CAMBIUM_SESSION_ID/.cambium/checkpoints/``.
Every router call also emits one redacted ``usage_event`` (implementation
plan step 3): provider/model/turn, token fields, estimated cost, latency,
Retry-After, request-rate status, account-quota owner, stable prompt-prefix
bytes, provider-reported cache-hit, and failure reason; fields the provider
did not report are omitted, never an error. Every tool result, including lint
feedback from ``write_file``, is appended to the transcript so the agent sees
success or failure.
The worker owns at most one fenced commit of the resulting changes; a
successful provider loop that leaves no non-``.cambium`` changes owns none.
A true no-op succeeds only when ``requires_commit`` is false and the worktree
HEAD still resolves to the base commit; it writes no final transcript
checkpoint. An advanced HEAD is reported as a failure so no unfenced commit
is ever merged.

Malformed wire input is fatal: the worker emits ``fatal_error``, then
``exit_message`` (reason "fatal"), and exits nonzero (let-it-crash). The
process exit code is 0 when the worker delivered a terminal result envelope
(the task outcome lives in the envelope ``status``) or when the exit is a
graceful supervisor- or worker-initiated close (shutdown, idle).
"""

from __future__ import annotations

import asyncio
import copy
import hashlib
import inspect
import json
import logging
import math
import os
import re
import secrets
import stat
import subprocess
import sys
import tempfile
import threading
import time
import uuid
import zlib
from collections import deque
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass, replace
from dataclasses import field as dataclass_field
from enum import IntEnum, StrEnum
from itertools import count
from pathlib import Path
from typing import Any, TypeGuard, cast

from cambium.auth import oauth_env_suffix, scrub_environment
from cambium.branch_state import BranchState, Usage, inspect_state
from cambium.context_policy import CastPolicy
from cambium.diffundo import (
    MAX_PROVIDER_RESPONSE_BYTES,
    AllProvidersFailed,
    CallResult,
    CredentialSource,
    Diffundo,
    ProviderError,
    ProviderOutcome,
    ProviderTier,
    _is_opencode_destination,
    prompt_prefix_bytes,
    validate_prompt_structure,
)
from cambium.fencing import (
    FENCE_FILE,
    GENERATION_LOCK_FILE,
    is_cache_artifact_path,
    read_generation,
    validate_worker_generation,
)
from cambium.ipc import (
    MAX_LINE_BYTES,
    MessageTooLong,
    make_request_id,
    read_message,
    write_message,
)
from cambium.jsonutil import reject_duplicate_keys, reject_json_constant
from cambium.lint_diag import LintDiag
from cambium.prompts import FINISH_ACTION_EXAMPLE, coding_prompt, validate_policy
from cambium.prompts import SUMMARY_PROTOCOL_LINES as _SUMMARY_PROTOCOL_LINES
from cambium.provider_config import AuthMode, load_providers
from cambium.redact import PersistenceProjection, Redactor, build_session_redactor
from cambium.schemas import (
    FINISH_ACTION_SCHEMA,
    NATIVE_CONTROL_TOOL_SCHEMAS,
    TOOL_SCHEMAS,
    validate_tool_call,
)
from cambium.situation import (
    SECTION_ORDER,
    SITUATION_PROJECTION_VERSION,
    SituationFrameLimits,
    render_situation_frame,
)
from cambium.summary_trunk import (
    SUMMARY_CONTROL_CLOSE,
    SUMMARY_CONTROL_OPEN,
    InvalidVerbatimEvidence,
    SummaryEntry,
    SummaryTrunkError,
    append_summary_entry,
    build_summary_request,
    entry_mapping,
    parse_summary_message,
    parse_summary_response,
    partition_summary_trunk,
    project_summary_entry,
    render_summary_message,
    rollover_summary_trunk,
    semantic_summary_messages,
    summary_contract_reason,
    summary_entries,
    summary_trunk_tokens,
)
from cambium.tools import (
    READ_BATCH_MAX_FILES,
    ToolContext,
    ToolPermissionPolicy,
    ToolResult,
    _redact_situation_frame,
    is_parallel_shell_call,
    run_shell_batch,
    run_tool,
)

SUMMARY_PROTOCOL_LINES = _SUMMARY_PROTOCOL_LINES

PROTO = 1
HEARTBEAT_INTERVAL_S = 1.0
PHASE_HEARTBEAT_INTERVAL_S = 1.0
TOOL_OUTPUT_DELTA_INTERVAL_S = 0.1
_HEARTBEAT_DRAIN_TIMEOUT_S = 0.25
INIT_TIMEOUT_S = 30.0
IDLE_TIMEOUT_S = 300.0
# Consecutive non-novel actions (valid plans, tool calls, and
# invalid/unparseable actions) before the agent loop fails fast.
MAX_NO_PROGRESS_ACTIONS = 2
# Invalid provider output is a separate bound from content-based stall
# detection: changing malformed text must not reset this counter.
MAX_CONSECUTIVE_INVALID_ACTIONS = 3
# Content identities keep repeated reads from masquerading as progress without
# retaining unbounded tool output.
MAX_PROGRESS_CONTENT_BYTES = 256 * 1024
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
# Do not defer indefinitely after invalid summaries or transient provider failures.
MAX_CONSECUTIVE_COMPACTION_DEFERRALS = 2
# A provider-boundary lookup may fall back to the unknown boundary, but never
# indefinitely within one provider turn.
MAX_CONSECUTIVE_PROVIDER_BOUNDARY_DEGRADATIONS = 3
DEFAULT_PROGRESS_WINDOW = 3
MAX_DIFF_BYTES = 64 * 1024  # 64 KiB bounded upward diff envelope.
DEFAULT_MAX_TURNS = 2000
DEFAULT_MAX_TOKENS = 10_000_000
DEFAULT_MAX_WALL_S = 18_000.0
WALL_STOP_GRACE_S = 120.0
CHECKPOINT_SCHEMA = 2
MAX_ACTION_CONTENT_BYTES = 16 * 1024
# A chunk is deliberately far below the 1 MiB IPC line cap.  The provider's
# response ingress cap is the resource guard for one finish response; it is
# not a product answer-size ceiling.
MAX_RESPONSE_CHUNK_BYTES = 32 * 1024
MAX_RESPONSE_TOTAL_BYTES = MAX_PROVIDER_RESPONSE_BYTES
# A UTF-8 boundary can move a nominal chunk edge back by at most three bytes
# (the longest encoded code point). Size the count guard for that worst case so
# every response at the provider limit remains representable.
_RESPONSE_CHUNK_WORST_CASE_BYTES = MAX_RESPONSE_CHUNK_BYTES - 3
MAX_RESPONSE_CHUNKS = (
    MAX_RESPONSE_TOTAL_BYTES + _RESPONSE_CHUNK_WORST_CASE_BYTES - 1
) // _RESPONSE_CHUNK_WORST_CASE_BYTES
# Redaction replaces matched text with a configurable replacement. Keep a
# separate durable-output budget so safe redaction may expand an in-cap raw
# response without reapplying the raw provider ingress cap.
MAX_RESPONSE_DURABLE_TOTAL_BYTES = MAX_RESPONSE_TOTAL_BYTES * 4
MAX_RESPONSE_DURABLE_CHUNKS = (
    MAX_RESPONSE_DURABLE_TOTAL_BYTES + _RESPONSE_CHUNK_WORST_CASE_BYTES - 1
) // _RESPONSE_CHUNK_WORST_CASE_BYTES
MAX_TOOL_CALLS_PER_BATCH = 16
MAX_OBSERVATION_BYTES = 64 * 1024
MAX_CMD_BYTES = 512
MAX_TRANSCRIPT_CHARS = 120_000
TRANSCRIPT_KEEP_TURNS = 6
MAX_ENVELOPE_FIELD_CHARS = 2_000
# User-facing completion text can use the full existing result-envelope field.
MAX_SUMMARY_CHARS = MAX_ENVELOPE_FIELD_CHARS
MAX_ENVELOPE_ITEMS = 16
# Supervisor-authored correction appended to a resumed parent's context when
# every child of one delegate batch was rejected before spawn. Bounded so a
# pathological reject-retry loop cannot bloat the parent context.
MAX_REJECTION_FEEDBACK_CHARS = 1_200
MAX_CONTEXT_MESSAGES = 512
CHECKPOINT_EPOCH_SCHEMA = 6
_LEGACY_CHECKPOINT_EPOCH_SCHEMA = 4
_CHECKPOINT_CONTENT_KEYS = frozenset({"provider_messages", "continuation_suffix"})
SITUATION_FRAME_LIMITS = SituationFrameLimits()


def _split_checkpoint_payload(payload: dict[str, Any]) -> dict[str, Any]:
    """Nest a flat checkpoint payload into {schema, content, meta} for disk.

    ``content`` is the only LLM-visible portion; everything else is harness
    metadata (identity, cache addressing, loop counters, budget state).
    """
    content = {key: payload[key] for key in ("provider_messages", "continuation_suffix")}
    meta = {
        key: value
        for key, value in payload.items()
        if key != "schema" and key not in _CHECKPOINT_CONTENT_KEYS
    }
    return {
        "schema": payload.get("schema", CHECKPOINT_EPOCH_SCHEMA),
        "content": content,
        "meta": meta,
    }


def _join_checkpoint_payload(data: dict[str, Any]) -> dict[str, Any]:
    """Flatten a disk checkpoint into the flat internal layout.

    Accepts both the nested {schema, content, meta} layout and the legacy
    flat layout (top-level ``provider_messages``); legacy files are
    structurally identical and resume transparently.
    """
    if "provider_messages" in data:
        return dict(data)
    joined = dict(data.get("meta") or {})
    joined["schema"] = data.get("schema", CHECKPOINT_EPOCH_SCHEMA)
    joined.update(data.get("content") or {})
    return joined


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
_REPLAY_CONTROL_MESSAGES = frozenset(
    {REPEATED_EVIDENCE_DIRECTIVE, REPEATED_EVIDENCE_FINALIZATION_DIRECTIVE}
)


class TaskStatus(StrEnum):
    """Terminal task outcome reported in the result envelope ``status`` field."""

    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"
    SUSPENDED = "suspended"


class WorkerExitCode(IntEnum):
    """Worker process exit codes for the result envelope and ``exit_message``.

    The worker reports ``status`` as the domain verdict; ``exit_code`` is the
    numeric encoding the supervisor reads off the wire. ``SUCCEEDED`` is 0 and
    ``FAILED`` is 1; ``CANCELLED`` is 4 and ``SUSPENDED`` is 3 (distinct
    non-success codes so the supervisor never misreads a suspended or
    cancelled task as a plain failure).
    """

    SUCCEEDED = 0
    FAILED = 1
    SUSPENDED = 3
    CANCELLED = 4


_EXIT_CODE_BY_STATUS: Mapping[str, int] = {
    TaskStatus.SUCCEEDED.value: WorkerExitCode.SUCCEEDED,
    TaskStatus.FAILED.value: WorkerExitCode.FAILED,
    TaskStatus.SUSPENDED.value: WorkerExitCode.SUSPENDED,
    TaskStatus.CANCELLED.value: WorkerExitCode.CANCELLED,
}


def _exit_code_for(status: str) -> int:
    """Resolve one envelope status to its numeric exit code (fail-closed)."""
    code = _EXIT_CODE_BY_STATUS.get(status)
    return code if code is not None else WorkerExitCode.FAILED


@dataclass(frozen=True, slots=True)
class CacheKeyDescriptor:
    """Compatibility contract for forking one epoch checkpoint (plan §5.2).

    ``provider`` is the served provider of the turn that cut the epoch; the
    model is the configured slug, never a response slug. ``prefix_sha256``
    hashes the exact provider-sent message list at the boundary;
    ``suffix_sha256`` hashes the post-response continuation kept separately;
    and ``full_sha256`` hashes their concatenation. A fork appends another
    user message, so its full hash is different from this checkpoint hash.
    ``cache_identity`` is the opaque provider transport/session lineage; it is
    empty when the selected provider exposes no supported identity field.
    ``redacted`` records whether the session redactor altered any byte of the
    persisted checkpoint. A redacted checkpoint may supply semantic context
    continuity from its persisted, already-redacted text, but exact
    cache-compatible fork/reuse remains disallowed.
    """

    provider: str | None
    model: str
    cache_identity: str
    protocol: str
    reasoning_effort: str | None
    system_sha256: str
    tools_sha256: str
    prefix_sha256: str
    suffix_sha256: str
    full_sha256: str
    prefix_bytes: int
    message_count: int
    redacted: bool
    provider_boundary: dict[str, Any]


@dataclass(frozen=True, slots=True)
class ContextCheckpoint:
    """Immutable content-addressed epoch checkpoint (plan §5.2).

    Holds the exact message list the parent sent at a safe provider-turn
    boundary and a separate post-response continuation suffix. Fork and resume
    builders append that suffix before their child/result envelope.
    """

    schema: int
    task_id: str
    generation: int
    epoch: int
    turn: int
    created_at: float
    cache_key: CacheKeyDescriptor
    provider_messages: list[dict[str, Any]]
    continuation_suffix: list[dict[str, Any]]
    admitted_child_task_ids: list[str]
    checkpoint_ref: str
    code_changed: bool
    verified_after_change: bool
    verification_failed: bool
    no_progress_actions: int
    budget_new_tokens: int
    # Historical wire name; stores the previous uncached prompt baseline.
    previous_prompt_tokens: int
    cumulative_usage: dict[str, int]
    wall_deadline: float

    @property
    def system_message(self) -> dict[str, Any]:
        """First-pass compatibility view of the provider message list."""
        return self.provider_messages[0]

    @property
    def transcript(self) -> list[dict[str, Any]]:
        """First-pass compatibility view without the continuation suffix."""
        return self.provider_messages[1:]

    @property
    def full_messages(self) -> list[dict[str, Any]]:
        """The immutable checkpoint context before a fork/resume envelope."""
        return [*self.provider_messages, *self.continuation_suffix]


_FORK_DESCRIPTOR_KEYS = frozenset(
    {
        "checkpoint_ref",
        "provider",
        "model",
        "cache_identity",
        "system_sha256",
        "tools_sha256",
        "prefix_sha256",
        "suffix_sha256",
        "full_sha256",
        "prefix_bytes",
        "provider_boundary",
    }
)
_RESUME_KEYS = frozenset(
    {
        "checkpoint_ref",
        "epoch",
        "child_ids",
        "child_usage",
        "child_results",
        "child_results_truncated",
        "workspace_changed",
        "rejection_feedback",
    }
)
_SHA256_HEX_RE = re.compile(r"[0-9a-f]{64}\Z")
_PROVIDER_BOUNDARY_KEYS = frozenset(
    {
        "provider",
        "endpoint",
        "authmode",
        "api_key_env",
        "provider_env_keys",
        "authorized_providers",
        "authorized_providers_explicit",
        "protocol",
        "model",
        "tier",
        "reasoning_effort",
        "provider_config_path",
    }
)


def _validate_provider_boundary(value: Any) -> dict[str, Any]:
    """Validate the non-secret provider boundary carried by a context fork."""
    if not isinstance(value, dict):
        raise ContextForkError("provider_boundary must be an object")
    if set(value) != _PROVIDER_BOUNDARY_KEYS:
        missing = sorted(_PROVIDER_BOUNDARY_KEYS - set(value))
        unknown = sorted(set(value) - _PROVIDER_BOUNDARY_KEYS)
        details: list[str] = []
        if missing:
            details.append(f"missing keys: {missing}")
        if unknown:
            details.append(f"unknown keys: {unknown}")
        suffix = f" ({'; '.join(details)})" if details else ""
        raise ContextForkError("provider_boundary has an invalid key set" + suffix)
    required_strings = (
        "provider",
        "endpoint",
        "authmode",
        "protocol",
        "model",
        "tier",
        "provider_config_path",
    )
    for key in required_strings:
        item = value.get(key)
        if not isinstance(item, str) or not item:
            raise ContextForkError(f"provider_boundary {key!r} must be a non-empty string")
    api_key_env = value.get("api_key_env")
    if not isinstance(api_key_env, str):
        raise ContextForkError("provider_boundary 'api_key_env' must be a string")
    env_keys = value.get("provider_env_keys")
    if (
        not isinstance(env_keys, list)
        or not all(isinstance(item, str) and item for item in env_keys)
        or len(set(env_keys)) != len(env_keys)
    ):
        raise ContextForkError("provider_boundary 'provider_env_keys' must be unique strings")
    authorized = value.get("authorized_providers")
    if authorized is not None and (
        not isinstance(authorized, list)
        or not all(isinstance(item, str) and item for item in authorized)
        or len(set(authorized)) != len(authorized)
        or len(authorized) > MAX_ENVELOPE_ITEMS
    ):
        raise ContextForkError(
            "provider_boundary 'authorized_providers' must be a string list or null"
        )
    explicit = value.get("authorized_providers_explicit")
    if type(explicit) is not bool:
        raise ContextForkError(
            "provider_boundary 'authorized_providers_explicit' must be a boolean"
        )
    reasoning = value.get("reasoning_effort")
    if reasoning is not None and (not isinstance(reasoning, str) or not reasoning):
        raise ContextForkError("provider_boundary 'reasoning_effort' must be a string or null")
    return {
        "provider": value["provider"],
        "endpoint": value["endpoint"],
        "authmode": value["authmode"],
        "api_key_env": api_key_env,
        "provider_env_keys": list(env_keys),
        "authorized_providers": None if authorized is None else list(authorized),
        "authorized_providers_explicit": explicit,
        "protocol": value["protocol"],
        "model": value["model"],
        "tier": value["tier"],
        "reasoning_effort": reasoning,
        "provider_config_path": value["provider_config_path"],
    }


def _provider_boundary_supports_cache_identity(boundary: Mapping[str, Any]) -> bool:
    """Return whether the provider transport exposes a reusable session identity."""

    return boundary.get("authmode") == AuthMode.CODEX_CHATGPT.value or _is_opencode_destination(
        str(boundary.get("endpoint", ""))
    )


def _new_cache_identity_for_boundary(boundary: Mapping[str, Any]) -> str:
    """Mint a fresh provider-specific identity for a semantic lineage boundary."""

    if boundary.get("authmode") == AuthMode.CODEX_CHATGPT.value:
        return str(uuid.uuid4())
    if _is_opencode_destination(str(boundary.get("endpoint", ""))):
        return f"cambium-{uuid.uuid4().hex}"
    return ""


class ContextForkError(ValueError):
    """A context fork or resume could not be constructed safely."""


def _validate_context_fork(value: Any) -> dict[str, Any] | None:
    """Strictly validate the init ``context_fork`` descriptor, or return None.

    Exactly the context-fork key set is accepted; any unknown key or malformed
    value is fatal (mirrors ``_validate_parent_envelope`` posture). A child
    that receives an invalid descriptor must never guess at a prefix.
    """
    if value is None:
        return None
    if not isinstance(value, dict):
        raise ContextForkError("context_fork must be an object")
    if set(value) != _FORK_DESCRIPTOR_KEYS:
        missing = sorted(_FORK_DESCRIPTOR_KEYS - set(value))
        unknown = sorted(set(value) - _FORK_DESCRIPTOR_KEYS)
        details: list[str] = []
        if missing:
            details.append(f"missing keys: {missing}")
        if unknown:
            details.append(f"unknown keys: {unknown}")
        raise ContextForkError(
            "context_fork has an invalid key set" + (f" ({'; '.join(details)})" if details else "")
        )
    checkpoint_ref = value.get("checkpoint_ref")
    if not isinstance(checkpoint_ref, str) or not checkpoint_ref:
        raise ContextForkError("context_fork 'checkpoint_ref' must be a non-empty string")
    _validate_checkpoint_ref_shape(checkpoint_ref)
    provider = value.get("provider")
    if provider is not None and not (isinstance(provider, str) and provider):
        raise ContextForkError("context_fork 'provider' must be a string or null")
    model = value.get("model")
    if not isinstance(model, str) or not model:
        raise ContextForkError("context_fork 'model' must be a non-empty string")
    cache_identity = value.get("cache_identity")
    if not isinstance(cache_identity, str):
        raise ContextForkError("context_fork 'cache_identity' must be a string")
    for key in (
        "system_sha256",
        "tools_sha256",
        "prefix_sha256",
        "suffix_sha256",
        "full_sha256",
    ):
        digest = value.get(key)
        if not isinstance(digest, str) or _SHA256_HEX_RE.match(digest) is None:
            raise ContextForkError(f"context_fork {key!r} must be a sha256 hex digest")
    prefix_bytes = value.get("prefix_bytes")
    if isinstance(prefix_bytes, bool) or not isinstance(prefix_bytes, int) or prefix_bytes < 0:
        raise ContextForkError("context_fork 'prefix_bytes' must be a non-negative integer")
    boundary = _validate_provider_boundary(value.get("provider_boundary"))
    if not cache_identity and _provider_boundary_supports_cache_identity(boundary):
        raise ContextForkError("context_fork 'cache_identity' is required for this provider")
    validated = {
        "checkpoint_ref": checkpoint_ref,
        "provider": provider,
        "model": model,
        "cache_identity": cache_identity,
        "system_sha256": value["system_sha256"],
        "tools_sha256": value["tools_sha256"],
        "prefix_sha256": value["prefix_sha256"],
        "suffix_sha256": value["suffix_sha256"],
        "full_sha256": value["full_sha256"],
        "prefix_bytes": prefix_bytes,
        "provider_boundary": boundary,
    }
    return validated


def _validate_summary_trunk_ref(value: Any) -> str | None:
    """Validate a cold-provider semantic summary checkpoint reference."""
    if value is None:
        return None
    if not isinstance(value, str) or not value:
        raise ContextForkError("summary_trunk_ref must be a non-empty string")
    _validate_checkpoint_ref_shape(value)
    return value


def _validate_required_context_mode(value: Any, source: str) -> str | None:
    """Validate the supervisor's resolved context requirement, if present."""
    if value is None:
        return None
    if not isinstance(value, str) or value not in {"trunk", "semantic", "fresh"}:
        raise ContextForkError(
            f"{source} required_context_mode must be trunk, semantic, fresh, or null"
        )
    return value


def _validate_resume(value: Any) -> dict[str, Any] | None:
    """Strictly validate the run_task ``resume`` payload, or return None.

    Exactly the internal supervisor key set is accepted. Each child envelope is validated
    as a strict parent envelope and the list is bounded by
    ``MAX_ENVELOPE_ITEMS``; anything else is a supervisor/corruption defect
    and fails closed.
    """
    if value is None:
        return None
    if not isinstance(value, dict):
        raise ContextForkError("resume must be an object")
    if set(value) != _RESUME_KEYS:
        missing = sorted(_RESUME_KEYS - set(value))
        unknown = sorted(set(value) - _RESUME_KEYS)
        details: list[str] = []
        if missing:
            details.append(f"missing keys: {missing}")
        if unknown:
            details.append(f"unknown keys: {unknown}")
        raise ContextForkError(
            "resume has an invalid key set" + (f" ({'; '.join(details)})" if details else "")
        )
    checkpoint_ref = value.get("checkpoint_ref")
    if not isinstance(checkpoint_ref, str) or not checkpoint_ref:
        raise ContextForkError("resume 'checkpoint_ref' must be a non-empty string")
    _resume_checkpoint_kind(checkpoint_ref)
    epoch = value.get("epoch")
    if isinstance(epoch, bool) or not isinstance(epoch, int) or epoch <= 0:
        raise ContextForkError("resume 'epoch' must be a positive integer")
    child_results = value.get("child_results")
    if not isinstance(child_results, list):
        raise ContextForkError("resume 'child_results' must be a list")
    if len(child_results) > MAX_ENVELOPE_ITEMS:
        raise ContextForkError("resume 'child_results' exceeds the item cap")
    validated_results: list[dict[str, Any]] = []
    for index, result in enumerate(child_results):
        try:
            validated = _validate_parent_envelope(result)
        except ParentEnvelopeError as exc:
            raise ContextForkError(
                f"resume 'child_results[{index}]' is not a strict envelope: {exc}"
            ) from exc
        if validated is None:
            raise ContextForkError(f"resume 'child_results[{index}]' must be a strict envelope")
        validated_results.append(validated)
    child_ids = value.get("child_ids")
    if not isinstance(child_ids, list):
        raise ContextForkError("resume 'child_ids' must be a list")
    if len(child_ids) > MAX_ENVELOPE_ITEMS:
        raise ContextForkError("resume 'child_ids' exceeds the item cap")
    for index, child_id in enumerate(child_ids):
        if not isinstance(child_id, str) or not child_id:
            raise ContextForkError(f"resume 'child_ids[{index}]' must be a non-empty string")
    if len(child_ids) < len(validated_results):
        raise ContextForkError("resume 'child_ids' must cover every child result")
    if len(set(child_ids)) != len(child_ids):
        raise ContextForkError("resume 'child_ids' must be unique")
    child_usage = value.get("child_usage")
    if not isinstance(child_usage, list) or len(child_usage) != len(child_ids):
        raise ContextForkError("resume 'child_usage' must parallel child_ids")
    for snapshot in child_usage:
        if snapshot is None:
            continue
        try:
            if not isinstance(snapshot, dict) or len(json.dumps(snapshot).encode("utf-8")) > 2048:
                raise ValueError("usage snapshot exceeds byte cap or is not an object")
            Usage.from_dict(snapshot)
        except (ValueError, TypeError, OverflowError) as exc:
            raise ContextForkError(f"invalid resume child usage: {exc}") from exc
    truncated = value.get("child_results_truncated")
    if type(truncated) is not bool:
        raise ContextForkError("resume 'child_results_truncated' must be a boolean")
    workspace_changed = value.get("workspace_changed")
    if type(workspace_changed) is not bool:
        raise ContextForkError("resume 'workspace_changed' must be a boolean")
    feedback = value.get("rejection_feedback")
    if feedback is not None and (
        not isinstance(feedback, str)
        or not feedback
        or len(feedback) > MAX_REJECTION_FEEDBACK_CHARS
    ):
        raise ContextForkError(
            "resume 'rejection_feedback' must be None or a non-empty string "
            f"of at most {MAX_REJECTION_FEEDBACK_CHARS} characters"
        )
    return {
        "checkpoint_ref": checkpoint_ref,
        "epoch": epoch,
        "child_ids": child_ids,
        "child_usage": child_usage,
        "child_results": validated_results,
        "child_results_truncated": truncated,
        "workspace_changed": workspace_changed,
        "rejection_feedback": feedback,
    }


INSPECTION_GIT_OPS = frozenset({"status", "diff", "log"})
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
_DIFFUNDO_OPTIONS = frozenset(
    {
        "call_budget_s",
        "pause_timeout_s",
        "breaker_window_size",
        "breaker_failure_threshold",
        "open_backoff_base",
        "retry_base_delay_s",
        "summary_call_budget_s",
    }
)

logger = logging.getLogger(__name__)


class GenerationFenceError(RuntimeError):
    """The worker no longer owns the persisted worktree generation."""


_MISSING = object()


class ParentEnvelopeError(ValueError):
    """The parent envelope failed strict schema validation on the worker side."""


class ChildProposalError(ValueError):
    """A declared child proposal set failed schema validation."""


_ENVELOPE_TEXT_KEYS = ("unified_diff", "summary", "status")
_ENVELOPE_LIST_KEYS = ("files_changed", "commits")
_ENVELOPE_KEYS = frozenset(
    _ENVELOPE_TEXT_KEYS
    + _ENVELOPE_LIST_KEYS
    + ("parent_task_id", "diff_truncated", "metric_score", "metric_breakdown")
)


def _validate_finite_json(value: Any, location: str, *, depth: int = 0) -> None:
    """Validate bounded JSON data without accepting NaN, infinity, or bool ints."""
    if depth > 8:
        raise ParentEnvelopeError(f"{location} is nested too deeply")
    if value is None or type(value) is bool or type(value) is str:
        return
    if type(value) is int:
        return
    if type(value) is float:
        if not math.isfinite(value):
            raise ParentEnvelopeError(f"{location} must be finite")
        return
    if type(value) is list:
        if len(value) > MAX_ENVELOPE_ITEMS:
            raise ParentEnvelopeError(f"{location} exceeds the item cap")
        for index, item in enumerate(value):
            _validate_finite_json(item, f"{location}[{index}]", depth=depth + 1)
        return
    if type(value) is dict:
        if len(value) > MAX_ENVELOPE_ITEMS:
            raise ParentEnvelopeError(f"{location} exceeds the item cap")
        for key, item in value.items():
            if type(key) is not str:
                raise ParentEnvelopeError(f"{location} keys must be strings")
            _validate_finite_json(item, f"{location}.{key}", depth=depth + 1)
        return
    raise ParentEnvelopeError(f"{location} contains an unsupported JSON value")


def _validate_parent_envelope(value: Any) -> dict[str, Any] | None:
    """Validate a strict-key parent envelope, or return None for no parent.

    The supervisor sends the strict ``_ENVELOPE_KEYS`` set with exact types
    and fields bounded to ``MAX_ENVELOPE_FIELD_CHARS`` / ``MAX_ENVELOPE_ITEMS``.
    A ``None`` or absent value means the task has no parent (valid). A present
    dict must match the schema exactly: every expected key present with the
    declared type, list items all strings, no unknown keys, and no overlong
    field. Any deviation is a supervisor/corruption defect and raises
    :class:`ParentEnvelopeError` rather than being silently trimmed.
    """
    if value is None:
        return None
    if not isinstance(value, dict):
        raise ParentEnvelopeError(f"parent_envelope must be an object, got {type(value).__name__}")
    if set(value) != _ENVELOPE_KEYS:
        missing = sorted(_ENVELOPE_KEYS - set(value))
        unknown = sorted(set(value) - _ENVELOPE_KEYS)
        details: list[str] = []
        if missing:
            details.append(f"missing keys: {missing}")
        if unknown:
            details.append(f"unknown keys: {unknown}")
        raise ParentEnvelopeError(
            "parent_envelope has an invalid key set"
            + (f" ({'; '.join(details)})" if details else "")
        )
    validated: dict[str, Any] = {}
    parent_task_id = value.get("parent_task_id", _MISSING)
    if parent_task_id is _MISSING or not (
        parent_task_id is None or (type(parent_task_id) is str and bool(parent_task_id))
    ):
        raise ParentEnvelopeError("parent_envelope 'parent_task_id' must be a string or null")
    validated["parent_task_id"] = parent_task_id
    for key in _ENVELOPE_TEXT_KEYS:
        field = value.get(key, _MISSING)
        if field is _MISSING:
            raise ParentEnvelopeError(f"parent_envelope missing required key {key!r}")
        if type(field) is not str:
            raise ParentEnvelopeError(
                f"parent_envelope {key!r} must be a string, got {type(field).__name__}"
            )
        if len(field.encode("utf-8")) > MAX_ENVELOPE_FIELD_CHARS:
            raise ParentEnvelopeError(f"parent_envelope {key!r} exceeds the field cap")
        validated[key] = field
    for key in _ENVELOPE_LIST_KEYS:
        field = value.get(key, _MISSING)
        if field is _MISSING:
            raise ParentEnvelopeError(f"parent_envelope missing required key {key!r}")
        if not isinstance(field, list):
            raise ParentEnvelopeError(
                f"parent_envelope {key!r} must be a list, got {type(field).__name__}"
            )
        if len(field) > MAX_ENVELOPE_ITEMS:
            raise ParentEnvelopeError(f"parent_envelope {key!r} exceeds the item cap")
        for item in field:
            if type(item) is not str:
                raise ParentEnvelopeError(f"parent_envelope {key!r} must contain only strings")
            if len(item.encode("utf-8")) > MAX_ENVELOPE_FIELD_CHARS:
                raise ParentEnvelopeError(f"parent_envelope {key!r} item exceeds the field cap")
        validated[key] = list(field)
    diff_truncated = value.get("diff_truncated", _MISSING)
    if type(diff_truncated) is not bool:
        raise ParentEnvelopeError("parent_envelope 'diff_truncated' must be a boolean")
    validated["diff_truncated"] = diff_truncated
    metric_score = value.get("metric_score", _MISSING)
    if metric_score is _MISSING or not (
        metric_score is None
        or (
            type(metric_score) in (int, float)
            and not isinstance(metric_score, bool)
            and (type(metric_score) is int or math.isfinite(metric_score))
        )
    ):
        raise ParentEnvelopeError("parent_envelope 'metric_score' must be a number or null")
    validated["metric_score"] = metric_score
    metric_breakdown = value.get("metric_breakdown", _MISSING)
    if type(metric_breakdown) is not dict:
        raise ParentEnvelopeError("parent_envelope 'metric_breakdown' must be an object")
    _validate_finite_json(metric_breakdown, "parent_envelope.metric_breakdown")
    try:
        encoded_breakdown = json.dumps(
            metric_breakdown, sort_keys=True, allow_nan=False, separators=(",", ":")
        ).encode("utf-8")
    except (TypeError, ValueError, UnicodeEncodeError) as exc:
        raise ParentEnvelopeError(
            "parent_envelope 'metric_breakdown' must contain JSON values"
        ) from exc
    if len(encoded_breakdown) > MAX_ENVELOPE_FIELD_CHARS:
        raise ParentEnvelopeError("parent_envelope 'metric_breakdown' exceeds the field cap")
    validated["metric_breakdown"] = copy.deepcopy(metric_breakdown)
    if not any(validated.values()):
        return None
    return validated


def _monotonic_ms() -> int:
    return time.monotonic_ns() // 1_000_000


def _env_float(name: str, default: float) -> float:
    value = os.environ.get(name)
    if value is None:
        return default
    try:
        parsed = float(value)
    except ValueError:
        raise ValueError(f"invalid {name}: expected a finite number") from None
    if not math.isfinite(parsed):
        raise ValueError(f"invalid {name}: expected a finite number")
    return parsed


async def send(writer: asyncio.StreamWriter, msg: dict[str, Any]) -> None:
    # Write synchronously; never await drain inline. drain() backpressure
    # must not slow (or fail) the tool path or the heartbeat cadence — the
    # transport flushes buffered bytes as the pipe becomes writable, and the
    # heartbeat loop performs the only capped, guarded drain.
    write_message(writer, msg)


def _request_stop(stop: threading.Event) -> None:
    """Record an external cancellation before setting the shared stop flag."""
    stop._cambium_cancel_requested = True  # type: ignore[attr-defined]
    stop.set()


def _external_stop_requested(stop: threading.Event) -> bool:
    """Return whether a stop flag came from an external control message."""
    return bool(getattr(stop, "_cambium_cancel_requested", False))


def _cancel_control_message(msg: Any) -> bool:
    """Return whether a ready wire message requests task cancellation."""
    if not isinstance(msg, dict):
        return False
    mtype = msg.get("type")
    if mtype in {"cancel", "shutdown"}:
        return True
    payload = msg.get("payload")
    return mtype == "steer" and isinstance(payload, dict) and payload.get("action") == "cancel"


def git(*args: str, cwd: str | Path | None = None) -> tuple[int, str, str]:
    proc = subprocess.run(
        ["git", "-c", "core.hooksPath=/dev/null", *args],
        cwd=cwd,
        capture_output=True,
        text=True,
        env=scrub_environment(),
    )
    return proc.returncode, proc.stdout.strip(), proc.stderr.strip()


def _workspace_hash(worktree: Path | str | None) -> str | None:
    """Return a versioned identity for all non-ignored workspace content."""
    if worktree is None:
        return None

    def git_bytes(*args: str) -> bytes | None:
        try:
            proc = subprocess.run(
                ["git", "-c", "core.hooksPath=/dev/null", *args],
                cwd=worktree,
                capture_output=True,
                env=scrub_environment(),
            )
        except OSError:
            return None
        return proc.stdout if proc.returncode == 0 else None

    head = git_bytes("rev-parse", "--verify", "HEAD")
    diff = git_bytes(
        "diff", "HEAD", "--no-ext-diff", "--no-color", "--binary", "--full-index"
    )
    untracked = git_bytes("ls-files", "--others", "--exclude-standard", "-z")
    if head is None or diff is None or untracked is None:
        return None
    head = head.strip()
    if len(head) not in {40, 64} or any(byte not in b"0123456789abcdefABCDEF" for byte in head):
        return None

    paths = untracked.split(b"\0")
    if paths[-1:] == [b""]:
        paths.pop()
    paths = sorted(set(paths))
    if any(not path for path in paths):
        return None
    # Generation advancement is supervisor state, not a change to task work.
    # Keep every other untracked path (including other .cambium files) bound.
    fence_paths = {os.fsencode(FENCE_FILE), os.fsencode(GENERATION_LOCK_FILE)}
    paths = [path for path in paths if path not in fence_paths]

    digest = hashlib.sha256()

    def add_field(value: bytes) -> None:
        digest.update(len(value).to_bytes(8, "big"))
        digest.update(value)

    add_field(b"cambium-workspace-v2")
    add_field(head)
    add_field(diff)
    for raw_path in paths:
        path = Path(worktree) / os.fsdecode(raw_path)
        try:
            info = path.lstat()
            if stat.S_ISREG(info.st_mode):
                file_type = b"regular"
                content = hashlib.sha256()
                with path.open("rb") as stream:
                    while chunk := stream.read(1024 * 1024):
                        content.update(chunk)
                identity = content.digest()
            elif stat.S_ISLNK(info.st_mode):
                file_type = b"symlink"
                identity = os.fsencode(os.readlink(path))
            else:
                # Git's untracked-path listing should contain files, not special
                # filesystem objects. Fail closed rather than claim an identity.
                return None
        except (OSError, ValueError):
            return None
        add_field(raw_path)
        add_field(file_type)
        add_field(stat.S_IMODE(info.st_mode).to_bytes(4, "big"))
        add_field(info.st_size.to_bytes(8, "big"))
        add_field(identity)
    return digest.hexdigest()


def _fenced_git(
    worktree: Path,
    generation: int,
    *args: str,
    cwd: str | Path | None = None,
) -> tuple[int, str, str]:
    """Run mutating git while continuously enforcing the generation fence."""
    _require_generation(worktree, generation)
    proc = subprocess.Popen(
        ["git", "-c", "core.hooksPath=/dev/null", *args],
        cwd=cwd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=scrub_environment(),
        start_new_session=True,
    )
    while proc.poll() is None:
        if validate_worker_generation(read_generation(worktree), generation):
            time.sleep(0.001)
            continue
        try:
            os.killpg(proc.pid, 9)
        except ProcessLookupError:
            pass
        stdout, stderr = proc.communicate()
        raise GenerationFenceError(
            f"generation mismatch for {worktree}: worker={generation}, "
            "persisted generation is different or missing"
        )
    stdout, stderr = proc.communicate()
    _require_generation(worktree, generation)
    return proc.returncode, stdout.strip(), stderr.strip()


def _require_generation(worktree: Path, generation: int) -> None:
    if not validate_worker_generation(read_generation(worktree), generation):
        raise GenerationFenceError(
            f"generation mismatch for {worktree}: worker={generation}, "
            "persisted generation is different or missing"
        )


def cap_diff(diff: str) -> tuple[str, bool]:
    """Cap ``diff`` to ``MAX_DIFF_BYTES`` UTF-8 bytes, never splitting a
    codepoint; returns ``(diff, truncated)``."""
    raw = diff.encode("utf-8")
    if len(raw) <= MAX_DIFF_BYTES:
        return diff, False
    truncated = raw[:MAX_DIFF_BYTES].decode("utf-8", errors="ignore")
    return truncated + "\n... [diff truncated]", True


def _provider_fanout_config(run: dict[str, Any]) -> dict[str, Any] | None:
    config = run.get("fanout_config")
    if not isinstance(config, dict) or not config:
        return None
    return config


def _provider_env_keys(value: Any) -> tuple[str, ...]:
    if value is None:
        return ()
    if type(value) not in (list, tuple):
        raise ValueError("provider environment keys must be a list")
    if len(value) > MAX_ENVELOPE_ITEMS:
        raise ValueError("provider environment keys exceed the item cap")
    if not all(type(key) is str and key for key in value):
        raise ValueError("provider environment keys must contain non-empty strings")
    if len(set(value)) != len(value):
        raise ValueError("provider environment keys must be unique")
    return tuple(value)


def _checkpoint_redactor(provider_env_keys: tuple[str, ...], credentials: Any = None) -> Redactor:
    """Build the worker's immutable redactor from its authorized credentials."""
    secret_values = [
        value
        for key in provider_env_keys
        if isinstance(value := os.environ.get(key), str) and value
    ]
    if isinstance(credentials, dict):
        secret_values.extend(
            value
            for key, value in credentials.items()
            if key in provider_env_keys and isinstance(value, str) and value
        )
    return build_session_redactor(secret_values)


def _provider_path() -> Path:
    configured = os.environ.get("CAMBIUM_PROVIDERS")
    if not configured:
        raise RuntimeError("provider configuration is not set in CAMBIUM_PROVIDERS")
    path = Path(configured).expanduser()
    if not path.is_absolute():
        path = Path.cwd() / path
    return path.resolve()


def _fanout_section(config: dict[str, Any]) -> dict[str, Any]:
    for key in ("diffundo", "router"):
        section = config.get(key)
        if isinstance(section, dict):
            return section
    return config


def _fanout_value(config: dict[str, Any], section: dict[str, Any], key: str) -> Any:
    value = config.get(key)
    if value is not None:
        return value
    return section.get(key)


_ROUTING_REQUIREMENT_KEYS = frozenset(
    {
        "quality",
        "min_context_window",
        "needs_native_tools",
        "needs_python_tool",
        "allow_paid",
        "allow_free",
    }
)


def _task_requirements(
    source: Mapping[str, Any] | None,
    fanout_config: dict[str, Any] | None,
) -> dict[str, Any] | None:
    """Combine task requirements with the equivalent fanout declarations.

    Plan/task requirements are authoritative, while the nested/direct fanout
    form keeps direct worker callers compatible with the provider config shape.
    Every value is validated before it reaches Diffundo so malformed input
    fails closed at the worker boundary as well as at supervisor admission.
    """
    from cambium.routing import validate_requirements

    merged: dict[str, Any] = {}
    if isinstance(fanout_config, dict):
        section = _fanout_section(fanout_config)
        nested = _fanout_value(fanout_config, section, "requirements")
        if nested is not None:
            merged.update(validate_requirements(nested))
        for key in _ROUTING_REQUIREMENT_KEYS:
            value = _fanout_value(fanout_config, section, key)
            if value is not None:
                merged[key] = value
    if source is not None and source.get("requirements") is not None:
        merged.update(validate_requirements(source["requirements"]))
    validated = validate_requirements(merged)
    return validated or None


def _model_identity(
    providers: list[Any],
    tier: ProviderTier,
    model: str,
    *,
    assigned_provider: str | None,
) -> str:
    """Resolve the truthful model identity for the agent system prompt.

    ``assigned_provider`` (supervisor admission balancing) is authoritative;
    without one, the provider name is included only when exactly one configured
    provider serves the resolved tier+model, so the identity never invents a
    provider. The model name always comes from the resolved fanout config.
    """
    provider = assigned_provider
    if provider is None:
        serving = [
            candidate.name
            for candidate in providers
            if candidate.enabled and candidate.tier is tier and candidate.model == model
        ]
        if len(serving) == 1:
            provider = serving[0]
    if provider:
        return f"{provider}/{model}"
    return model


def _provider_router(
    config: dict[str, Any],
    *,
    assigned_provider: str | None = None,
    authorized_providers: tuple[str, ...] = (),
    authorized_providers_explicit: bool = False,
    debt: Mapping[str, Any] | None = None,
    task_id: str | None = None,
    requirements: Mapping[str, Any] | None = None,
) -> tuple[Diffundo, ProviderTier, str, str]:
    if (
        authorized_providers_explicit
        and authorized_providers is not None
        and not authorized_providers
    ):
        raise AllProvidersFailed([], ValueError("authorized_providers explicitly empty"))
    providers = load_providers(_provider_path())
    if authorized_providers:
        authorized = frozenset(authorized_providers)
        providers = [provider for provider in providers if provider.name in authorized]
    section = _fanout_section(config)
    tier_value = _fanout_value(config, section, "tier")
    model = _fanout_value(config, section, "model")
    if not isinstance(tier_value, str) or not tier_value:
        raise ValueError("fanout_config requires a provider tier")
    if not isinstance(model, str) or not model:
        raise ValueError("fanout_config requires a provider model")
    try:
        tier = ProviderTier(tier_value)
    except ValueError as exc:
        raise ValueError(f"unsupported provider tier {tier_value!r}") from exc

    options: dict[str, Any] = {}
    for key in _DIFFUNDO_OPTIONS:
        value = _fanout_value(config, section, key)
        if value is not None:
            options[key] = value
    # Seed the per-subagent sticky primary from the task id: separate worker
    # processes (separate Diffundo instances, one task each) pick different
    # primary providers, spreading requests across providers at task
    # granularity while each task keeps its context on one provider (per-
    # provider prompt-prefix caching preserved).
    resolved_task_id = task_id
    if resolved_task_id is None:
        configured_task_id = config.get("task_id") if isinstance(config, dict) else None
        resolved_task_id = configured_task_id if isinstance(configured_task_id, str) else None
    if isinstance(resolved_task_id, str) and resolved_task_id:
        options.setdefault("rotation_seed", zlib.crc32(resolved_task_id.encode("utf-8")))
    if assigned_provider is not None:
        if not any(provider.name == assigned_provider for provider in providers):
            raise ValueError(
                f"assigned_provider {assigned_provider!r} is not an authorized configured provider"
            )
        options["primary_provider"] = assigned_provider
    if debt:
        options["debt"] = debt
    codex_providers = [
        provider
        for provider in providers
        if getattr(provider, "auth", None) is AuthMode.CODEX_CHATGPT
    ]
    if codex_providers:
        # The supervisor injected CAMBIUM_OAUTH_ACCESS_/ACCOUNT_<SUFFIX> into
        # the worker env at spawn (access token ONLY — the refresh token never
        # leaves the supervisor). Diffundo carries one CredentialSource, so
        # more than one codex provider is unsupported until a per-provider
        # mapping exists: fail closed rather than silently share a credential.
        if len(codex_providers) > 1:
            raise ValueError(
                "multiple codex_chatgpt providers require per-provider "
                "credential sources (unsupported)"
            )
        codex = codex_providers[0]
        suffix = oauth_env_suffix(codex.name)
        access = os.environ.get(f"CAMBIUM_OAUTH_ACCESS_{suffix}")
        account = os.environ.get(f"CAMBIUM_OAUTH_ACCOUNT_{suffix}")
        if not access:
            raise ValueError(
                f"codex provider {codex.name!r}: CAMBIUM_OAUTH_ACCESS_{suffix} "
                "is not set in the worker environment"
            )
        options["credential_source"] = CredentialSource(
            access_token=access, account_id=account or None
        )
    if resolved_task_id:
        options["task_id"] = resolved_task_id
    if requirements is None:
        requirements = _task_requirements(None, config)
    if requirements:
        options["requirements"] = dict(requirements)
    return (
        Diffundo(providers, **options),
        tier,
        model,
        _model_identity(providers, tier, model, assigned_provider=assigned_provider),
    )


def _positive_int(
    value: Any, name: str, default: int, *, allow_zero: bool = False
) -> int:
    if value is None:
        return default
    minimum = 0 if allow_zero else 1
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        qualifier = "non-negative" if allow_zero else "positive"
        raise ValueError(f"{name} must be a {qualifier} integer")
    return value


def _progress_limits(values: Mapping[str, Any], source: str) -> tuple[int, int]:
    """Parse the no-progress threshold and its recent-action window."""
    max_no_progress_actions = _positive_int(
        values.get("max_no_progress_actions"),
        f"{source} max_no_progress_actions",
        MAX_NO_PROGRESS_ACTIONS,
    )
    progress_window = _positive_int(
        values.get("progress_window"),
        f"{source} progress_window",
        max(DEFAULT_PROGRESS_WINDOW, max_no_progress_actions + 1),
    )
    return max_no_progress_actions, progress_window


def _strict_bool(value: Any, name: str) -> bool:
    if value is None:
        return False
    if type(value) is not bool:
        raise ValueError(f"{name} must be a boolean")
    return value


def _budget_window_descriptor(value: Any, source: str) -> dict[str, Any]:
    """Validate an allocation identity and its absolute completed-turn ceiling."""
    if not isinstance(value, Mapping) or set(value) != {"id", "turn_limit"}:
        raise ValueError(f"{source} budget_window must contain id and turn_limit")
    window_id = value["id"]
    turn_limit = value["turn_limit"]
    if type(window_id) is not str or not window_id:
        raise ValueError(f"{source} budget_window id must be a non-empty string")
    if isinstance(turn_limit, bool) or not isinstance(turn_limit, int) or turn_limit < 0:
        raise ValueError(f"{source} budget_window turn_limit must be a non-negative integer")
    return {"id": window_id, "turn_limit": turn_limit}


def _positive_float(value: Any, name: str, default: float) -> float:
    if value is None:
        return default
    if (
        isinstance(value, bool)
        or type(value) not in (int, float)
        or not math.isfinite(float(value))
        or value <= 0
    ):
        raise ValueError(f"{name} must be a positive number")
    return float(value)


def _wall_deadline_pair(values: Mapping[str, Any], source: str) -> tuple[float, float] | None:
    """Validate the supervisor's paired Unix-epoch admission and hard deadlines."""
    admission_present = "wall_admission_deadline" in values
    hard_present = "wall_hard_deadline" in values
    if admission_present != hard_present:
        raise ValueError(f"{source} wall deadlines must be supplied together")
    if not admission_present:
        return None
    admission = _positive_float(
        values["wall_admission_deadline"],
        f"{source} wall_admission_deadline",
        0.0,
    )
    hard = _positive_float(values["wall_hard_deadline"], f"{source} wall_hard_deadline", 0.0)
    maximum_hard_deadline = admission + WALL_STOP_GRACE_S
    if hard < admission or (
        hard > maximum_hard_deadline
        and not math.isclose(hard, maximum_hard_deadline, rel_tol=0.0, abs_tol=1e-6)
    ):
        raise ValueError(
            f"{source} wall_hard_deadline must be between admission deadline and "
            f"admission deadline + {WALL_STOP_GRACE_S:g} seconds"
        )
    return admission, hard


def _rolling_compact_threshold(
    values: Mapping[str, Any],
    max_transcript_chars: int,
    source: str,
) -> int:
    """Parse the rolling-fold character threshold."""
    return _positive_int(
        values.get("rolling_compact_threshold_high"),
        f"{source} rolling_compact_threshold_high",
        max_transcript_chars,
    )


def _cast_policy(value: Any, source: str) -> CastPolicy:
    if value is None:
        return CastPolicy()
    if not isinstance(value, Mapping):
        raise ValueError(f"{source} cast_policy must be a mapping")
    try:
        return CastPolicy.from_mapping(value)
    except ValueError as exc:
        raise ValueError(f"{source} cast_policy: {exc}") from exc


@dataclass(frozen=True, slots=True)
class AgentConfig:
    """Immutable per-task agent configuration parsed from init (init is authoritative)."""

    task_id: str
    generation: int
    task: str
    worktree: Path | None
    base_commit: str | None
    fanout_config: dict[str, Any] | None
    max_turns: int
    max_tokens: int
    shell_permission: bool
    network_permission: bool
    heartbeat_interval_s: float
    max_wall_s: float
    checkpoint_root: Path | None
    wall_admission_deadline: float | None = None
    wall_hard_deadline: float | None = None
    fresh_budget_window: bool = False
    budget_window: dict[str, Any] | None = None
    cast_policy: CastPolicy = dataclass_field(default_factory=CastPolicy)
    requirements: dict[str, Any] | None = None
    requires_commit: bool = False
    max_transcript_chars: int = MAX_TRANSCRIPT_CHARS
    # Supervisor-level admission balancing (solution C): the provider this
    # task was assigned at admission; presets Diffundo's sticky primary.
    assigned_provider: str | None = None
    authorized_providers: tuple[str, ...] = ()
    authorized_providers_explicit: bool = False
    debt: Mapping[str, Any] | None = None
    provider_env_keys: tuple[str, ...] = ()
    redactor: Redactor | None = None
    persistence: PersistenceProjection | None = dataclass_field(
        default=None, repr=False, compare=False
    )
    # Dynamic child admission: the parent's strict-key envelope (summary,
    # files_changed, commits, ...) rendered as a bounded prompt block so a
    # child starts from the parent's outcome without inheriting its session.
    parent_envelope: dict[str, Any] | None = None
    # Cache-first context reuse (plan phase 1): ``context_reuse`` opts the
    # task into suspending at delegate boundaries; ``context_fork`` (init,
    # supervisor to child) carries the strict fork descriptor of the epoch a
    # compatible child reuses; ``resume`` (run_task) carries the checkpoint
    # ref and bounded child-result envelopes a suspended parent continues from.
    context_reuse: bool = True
    # Rolling compaction is the default context-reuse policy. Internal callers
    # can disable it explicitly. The character threshold defaults to the
    # transcript budget.
    rolling_compact: bool = True
    rolling_compact_threshold_high: int = 0
    # Supervisor-resolved context policy.  ``None`` preserves automatic
    # compatibility behavior; an explicit trunk/semantic mode is mandatory.
    required_context_mode: str | None = None
    context_fork: dict[str, Any] | None = None
    # Provider-neutral summary history used when an exact cache fork is illegal.
    summary_trunk_ref: str | None = None
    resume: dict[str, Any] | None = None
    # Stall detection is based on repeated/empty assistant output rather than
    # whether a turn happened to invoke a tool.  The window is the number of
    # recent action signatures retained for novelty checks.
    max_no_progress_actions: int = MAX_NO_PROGRESS_ACTIONS
    progress_window: int = 0
    prompt_policy: dict[str, str] | None = None

    def __post_init__(self) -> None:
        """Derive threshold defaults for direct in-process configurations."""
        if self.persistence is None:
            object.__setattr__(self, "persistence", PersistenceProjection(
                self.redactor or _checkpoint_redactor(self.provider_env_keys)
            ))
        if not isinstance(self.cast_policy, CastPolicy):
            raise ValueError("cast_policy must be a CastPolicy")
        if type(self.requires_commit) is not bool:
            raise ValueError("requires_commit must be a boolean")
        threshold_high = self.rolling_compact_threshold_high
        if threshold_high == 0:
            threshold_high = self.max_transcript_chars
        if threshold_high <= 0:
            raise ValueError("invalid rolling compaction threshold")
        object.__setattr__(self, "rolling_compact_threshold_high", threshold_high)
        if (
            isinstance(self.max_no_progress_actions, bool)
            or not isinstance(self.max_no_progress_actions, int)
            or self.max_no_progress_actions <= 0
        ):
            raise ValueError("invalid no-progress threshold")
        progress_window = self.progress_window
        if progress_window == 0:
            progress_window = max(DEFAULT_PROGRESS_WINDOW, self.max_no_progress_actions + 1)
        if (
            isinstance(progress_window, bool)
            or not isinstance(progress_window, int)
            or progress_window <= 0
        ):
            raise ValueError("invalid progress window")
        object.__setattr__(self, "progress_window", progress_window)

    @classmethod
    def from_init(cls, init: dict[str, Any]) -> AgentConfig:
        """Parse and validate the init message; raises ``ValueError`` on bad input."""
        permissions = init.get("permissions")
        if not isinstance(permissions, dict):
            permissions = {}
        shell_permission = permissions.get("shell", False)
        network_permission = permissions.get("network", False)
        if not all(
            isinstance(permission, bool) for permission in (shell_permission, network_permission)
        ):
            raise ValueError("init permissions.shell/network must be strict booleans")
        heartbeat = init.get("heartbeat")
        heartbeat_interval_s = heartbeat.get("interval_s") if isinstance(heartbeat, dict) else None
        budget = init.get("budget")
        budget_values = budget if isinstance(budget, Mapping) else {}
        max_wall_s = budget_values.get("max_wall_s")
        wall_deadlines = _wall_deadline_pair(budget_values, "init.budget")
        worktree = init.get("worktree")
        base_commit = init.get("base_commit")
        task = init.get("spec")
        task_id = init.get("task_id", "unknown")
        if type(task_id) is not str or not task_id:
            raise ValueError("init task_id must be a non-empty string")
        assigned_provider = init.get("assigned_provider")
        if assigned_provider is not None and (
            type(assigned_provider) is not str or not assigned_provider
        ):
            raise ValueError("init assigned_provider must be a string")
        provider_env_keys = _provider_env_keys(init.get("provider_env_keys"))
        authorized_raw = init.get("authorized_providers")
        authorized_providers = _provider_env_keys(authorized_raw)
        authorized_explicit = init.get("authorized_providers_explicit")
        if authorized_explicit is None:
            authorized_explicit = authorized_raw is not None and "authorized_providers" in init
        elif authorized_raw is None:
            authorized_explicit = False
        if type(authorized_explicit) is not bool:
            raise ValueError("init authorized_providers_explicit must be a boolean")
        debt = init.get("debt")
        if debt is not None and not isinstance(debt, dict):
            raise ValueError("init debt must be a mapping")
        session_id = os.environ.get("CAMBIUM_SESSION_ID")
        checkpoint_root = (
            Path(session_id).resolve() / ".cambium" / "checkpoints" if session_id else None
        )
        max_transcript_chars = _positive_int(
            init.get("max_transcript_chars"),
            "init max_transcript_chars",
            MAX_TRANSCRIPT_CHARS,
        )
        rolling_threshold_high = _rolling_compact_threshold(init, max_transcript_chars, "init")
        max_no_progress_actions, progress_window = _progress_limits(init, "init")
        budget_window = (
            _budget_window_descriptor(init["budget_window"], "init")
            if "budget_window" in init
            else None
        )
        return cls(
            task_id=task_id,
            generation=_positive_int(init.get("generation"), "init generation", 1),
            task=task if isinstance(task, str) else "",
            worktree=Path(worktree) if isinstance(worktree, str) else None,
            base_commit=base_commit if isinstance(base_commit, str) else None,
            fanout_config=_provider_fanout_config(init),
            assigned_provider=assigned_provider,
            authorized_providers=authorized_providers,
            authorized_providers_explicit=authorized_explicit,
            debt=debt or None,
            max_turns=_positive_int(
                init.get("max_turns"), "init max_turns", DEFAULT_MAX_TURNS, allow_zero=True
            ),
            max_tokens=_positive_int(
                init.get("max_tokens"), "init max_tokens", DEFAULT_MAX_TOKENS, allow_zero=True
            ),
            shell_permission=shell_permission,
            network_permission=network_permission,
            heartbeat_interval_s=_positive_float(
                heartbeat_interval_s, "init heartbeat.interval_s", HEARTBEAT_INTERVAL_S
            ),
            max_wall_s=_positive_float(max_wall_s, "init budget.max_wall_s", DEFAULT_MAX_WALL_S),
            checkpoint_root=checkpoint_root,
            wall_admission_deadline=(
                wall_deadlines[0] if wall_deadlines is not None else None
            ),
            wall_hard_deadline=(wall_deadlines[1] if wall_deadlines is not None else None),
            fresh_budget_window=_strict_bool(
                init.get("fresh_budget_window"), "init fresh_budget_window"
            ),
            budget_window=budget_window,
            cast_policy=_cast_policy(init.get("cast_policy"), "init"),
            requirements=_task_requirements(init, _provider_fanout_config(init)),
            requires_commit=_strict_bool(init.get("requires_commit"), "init requires_commit"),
            max_transcript_chars=max_transcript_chars,
            provider_env_keys=provider_env_keys,
            redactor=_checkpoint_redactor(provider_env_keys, init.get("credentials")),
            parent_envelope=_validate_parent_envelope(init.get("parent_envelope")),
            prompt_policy=(
                validate_policy(init["prompt_policy"]) if "prompt_policy" in init else None
            ),
            context_reuse=_strict_bool(init.get("context_reuse"), "init context_reuse"),
            rolling_compact=_strict_bool(init.get("rolling_compact", True), "init rolling_compact"),
            rolling_compact_threshold_high=rolling_threshold_high,
            required_context_mode=_validate_required_context_mode(
                init.get("required_context_mode"), "init"
            ),
            context_fork=_validate_context_fork(init.get("context_fork")),
            summary_trunk_ref=_validate_summary_trunk_ref(init.get("summary_trunk_ref")),
            max_no_progress_actions=max_no_progress_actions,
            progress_window=progress_window,
        )


def _merge_task_config(
    config: AgentConfig, init: dict[str, Any], run: dict[str, Any]
) -> AgentConfig:
    """Fill execution fields from run_task only when init omitted them (init authoritative)."""
    init_budget = init.get("budget")
    init_wall_deadlines = _wall_deadline_pair(
        init_budget if isinstance(init_budget, Mapping) else {}, "init.budget"
    )
    run_wall_deadlines = _wall_deadline_pair(run, "run_task")
    if init_wall_deadlines is not None:
        wall_admission_deadline, wall_hard_deadline = init_wall_deadlines
    elif run_wall_deadlines is not None:
        wall_admission_deadline, wall_hard_deadline = run_wall_deadlines
    else:
        wall_admission_deadline = config.wall_admission_deadline
        wall_hard_deadline = config.wall_hard_deadline
    max_turns = config.max_turns
    if "max_turns" not in init:
        max_turns = _positive_int(
            run.get("max_turns"), "run_task max_turns", DEFAULT_MAX_TURNS, allow_zero=True
        )
    max_tokens = config.max_tokens
    if "max_tokens" not in init:
        max_tokens = _positive_int(
            run.get("max_tokens"), "run_task max_tokens", DEFAULT_MAX_TOKENS, allow_zero=True
        )
    max_wall_s = config.max_wall_s
    init_provided_wall = isinstance(init_budget, dict) and "max_wall_s" in init_budget
    if not init_provided_wall:
        max_wall_s = _positive_float(
            run.get("max_wall_s"), "run_task max_wall_s", DEFAULT_MAX_WALL_S
        )
    worktree = config.worktree
    if worktree is None and isinstance(run.get("worktree_path"), str):
        worktree = Path(run["worktree_path"])
    base_commit = config.base_commit or run.get("base_commit")
    task = config.task if config.task.strip() else str(run.get("task", ""))
    fanout_config = config.fanout_config or _provider_fanout_config(run)
    requirements = config.requirements
    if requirements is None:
        requirements = _task_requirements(run, fanout_config)
    requires_commit = config.requires_commit
    if "requires_commit" not in init:
        requires_commit = _strict_bool(run.get("requires_commit"), "run_task requires_commit")
    parent_envelope = config.parent_envelope or _validate_parent_envelope(
        run.get("parent_envelope")
    )
    resume = config.resume or _validate_resume(run.get("resume"))
    summary_trunk_ref = config.summary_trunk_ref or _validate_summary_trunk_ref(
        run.get("summary_trunk_ref")
    )
    cast_policy = config.cast_policy
    if "cast_policy" not in init and "cast_policy" in run:
        cast_policy = _cast_policy(run.get("cast_policy"), "run_task")
    rolling_compact = config.rolling_compact
    if "rolling_compact" not in init and "rolling_compact" in run:
        rolling_compact = _strict_bool(run.get("rolling_compact"), "run_task rolling_compact")
    threshold_values: dict[str, Any] = {
        "rolling_compact_threshold_high": config.rolling_compact_threshold_high,
    }
    if "rolling_compact_threshold_high" not in init:
        threshold_values["rolling_compact_threshold_high"] = run.get(
            "rolling_compact_threshold_high"
        )
    rolling_threshold_high = _rolling_compact_threshold(
        threshold_values, config.max_transcript_chars, "run_task"
    )
    max_no_progress_actions = config.max_no_progress_actions
    if "max_no_progress_actions" not in init:
        max_no_progress_actions = _positive_int(
            run.get("max_no_progress_actions"),
            "run_task max_no_progress_actions",
            MAX_NO_PROGRESS_ACTIONS,
        )
    progress_window = config.progress_window
    if "progress_window" not in init:
        progress_window = _positive_int(
            run.get("progress_window"),
            "run_task progress_window",
            max(DEFAULT_PROGRESS_WINDOW, max_no_progress_actions + 1),
        )
    return AgentConfig(
        task_id=config.task_id,
        generation=config.generation,
        task=task,
        worktree=worktree,
        base_commit=base_commit if isinstance(base_commit, str) else None,
        fanout_config=fanout_config,
        assigned_provider=config.assigned_provider,
        authorized_providers=config.authorized_providers,
        authorized_providers_explicit=config.authorized_providers_explicit,
        debt=config.debt,
        max_turns=max_turns,
        max_tokens=max_tokens,
        shell_permission=config.shell_permission,
        network_permission=config.network_permission,
        heartbeat_interval_s=config.heartbeat_interval_s,
        max_wall_s=max_wall_s,
        checkpoint_root=config.checkpoint_root,
        wall_admission_deadline=wall_admission_deadline,
        wall_hard_deadline=wall_hard_deadline,
        fresh_budget_window=config.fresh_budget_window,
        budget_window=config.budget_window,
        cast_policy=cast_policy,
        requirements=requirements,
        requires_commit=requires_commit,
        max_transcript_chars=config.max_transcript_chars,
        provider_env_keys=config.provider_env_keys,
        redactor=config.redactor,
        parent_envelope=parent_envelope,
        prompt_policy=config.prompt_policy,
        context_reuse=config.context_reuse,
        rolling_compact=rolling_compact,
        rolling_compact_threshold_high=rolling_threshold_high,
        required_context_mode=config.required_context_mode,
        context_fork=config.context_fork,
        summary_trunk_ref=summary_trunk_ref,
        resume=resume,
        max_no_progress_actions=max_no_progress_actions,
        progress_window=progress_window,
    )


def _config_from_run(run: dict[str, Any]) -> AgentConfig:
    """Fallback config when do_work is invoked directly (no init message)."""
    provider_env_keys = _provider_env_keys(run.get("provider_env_keys"))
    task_id = run.get("task_id", "unknown")
    if type(task_id) is not str or not task_id:
        raise ValueError("run_task task_id must be a non-empty string")
    authorized_raw = run.get("authorized_providers")
    authorized_explicit = run.get("authorized_providers_explicit")
    if authorized_explicit is None:
        authorized_explicit = authorized_raw is not None and "authorized_providers" in run
    elif authorized_raw is None:
        authorized_explicit = False
    if type(authorized_explicit) is not bool:
        raise ValueError("run_task authorized_providers_explicit must be a boolean")
    max_transcript_chars = _positive_int(
        run.get("max_transcript_chars"),
        "run_task max_transcript_chars",
        MAX_TRANSCRIPT_CHARS,
    )
    rolling_threshold_high = _rolling_compact_threshold(run, max_transcript_chars, "run_task")
    max_no_progress_actions, progress_window = _progress_limits(run, "run_task")
    wall_deadlines = _wall_deadline_pair(run, "run_task")
    return AgentConfig(
        task_id=task_id,
        generation=_positive_int(run.get("generation"), "run_task generation", 1),
        task=str(run.get("task", "")),
        worktree=(
            Path(run["worktree_path"]) if isinstance(run.get("worktree_path"), str) else None
        ),
        base_commit=run.get("base_commit"),
        fanout_config=_provider_fanout_config(run),
        assigned_provider=None,
        authorized_providers=_provider_env_keys(run.get("authorized_providers")),
        authorized_providers_explicit=authorized_explicit,
        debt=None,
        max_turns=_positive_int(
            run.get("max_turns"), "run_task max_turns", DEFAULT_MAX_TURNS, allow_zero=True
        ),
        max_tokens=_positive_int(
            run.get("max_tokens"), "run_task max_tokens", DEFAULT_MAX_TOKENS, allow_zero=True
        ),
        shell_permission=False,
        network_permission=False,
        heartbeat_interval_s=HEARTBEAT_INTERVAL_S,
        max_wall_s=_positive_float(
            run.get("max_wall_s"), "run_task max_wall_s", DEFAULT_MAX_WALL_S
        ),
        checkpoint_root=None,
        wall_admission_deadline=wall_deadlines[0] if wall_deadlines is not None else None,
        wall_hard_deadline=wall_deadlines[1] if wall_deadlines is not None else None,
        cast_policy=_cast_policy(run.get("cast_policy"), "run_task"),
        requirements=_task_requirements(run, _provider_fanout_config(run)),
        requires_commit=_strict_bool(run.get("requires_commit"), "run_task requires_commit"),
        max_transcript_chars=max_transcript_chars,
        provider_env_keys=provider_env_keys,
        redactor=_checkpoint_redactor(provider_env_keys, run.get("credentials")),
        parent_envelope=_validate_parent_envelope(run.get("parent_envelope")),
        prompt_policy=(validate_policy(run["prompt_policy"]) if "prompt_policy" in run else None),
        context_reuse=_strict_bool(run.get("context_reuse"), "run_task context_reuse"),
        rolling_compact=_strict_bool(run.get("rolling_compact", True), "run_task rolling_compact"),
        rolling_compact_threshold_high=rolling_threshold_high,
        required_context_mode=_validate_required_context_mode(
            run.get("required_context_mode"), "run_task"
        ),
        context_fork=_validate_context_fork(run.get("context_fork")),
        summary_trunk_ref=_validate_summary_trunk_ref(run.get("summary_trunk_ref")),
        resume=_validate_resume(run.get("resume")),
        max_no_progress_actions=max_no_progress_actions,
        progress_window=progress_window,
    )


class AgentProgress:
    """Current turn/tool/status shared with the heartbeat loop."""

    __slots__ = (
        "turn",
        "tool",
        "status",
        "phase",
        "tail",
        "provider",
        "model",
        "provider_cache_hit",
        "_phase_lock",
        "_phase_revision",
    )

    def __init__(self) -> None:
        self.turn = 0
        self.tool: str | None = None
        self.status = "working"
        self.phase: str | None = None
        self.tail: str | None = None
        self.provider: str | None = None
        self.model: str | None = None
        self.provider_cache_hit: bool | None = None
        self._phase_lock = threading.Lock()
        self._phase_revision = 0

    def begin_provider_call(self) -> None:
        """Publish routing before the concrete provider attempt is known."""
        with self._phase_lock:
            self.provider = None
            self.model = None
            self.provider_cache_hit = None
            self.phase = "waiting"
            self.tail = "selecting provider"
            self._phase_revision += 1

    def observe_delta(self, phase: str, fragment: str) -> None:
        """Publish provider activity without exposing the internal JSON action stream."""
        del fragment
        if phase in {"thinking", "streaming"}:
            self._set_phase(phase, None)

    def observe_provider_status(self, event: Mapping[str, Any]) -> None:
        """Track the concrete provider attempt without waiting for the final usage event."""
        kind = event.get("kind")
        provider = event.get("provider")
        model = event.get("model")
        if kind not in {
            "provider_attempt",
            "provider_failed",
            "provider_succeeded",
            "provider_backoff",
        }:
            return
        with self._phase_lock:
            if isinstance(provider, str) and provider:
                self.provider = provider
            if isinstance(model, str) and model:
                self.model = model
            cache_hit = event.get("provider_cache_hit")
            if type(cache_hit) is bool:
                self.provider_cache_hit = cache_hit
            identity = "/".join(part for part in (self.provider, self.model) if part)
            outcome = event.get("outcome")
            if kind == "provider_backoff":
                delay = event.get("retry_after_s")
                self.tail = (
                    f"{identity} · retry in {delay:.1f}s"
                    if isinstance(delay, int | float)
                    else identity
                )
            elif kind == "provider_failed" and isinstance(outcome, str) and outcome:
                self.tail = f"{identity} · {outcome}" if identity else outcome
            elif identity:
                self.tail = identity
            self.phase = "waiting"
            self._phase_revision += 1

    def phase_snapshot(
        self,
    ) -> tuple[str | None, str | None, int, str | None, str | None, bool | None]:
        """Return provider phase state for the heartbeat publisher."""
        with self._phase_lock:
            return (
                self.phase,
                self.tail,
                self._phase_revision,
                self.provider,
                self.model,
                self.provider_cache_hit,
            )

    def _set_phase(self, phase: str, tail: str | None) -> None:
        with self._phase_lock:
            self.phase = phase
            self.tail = tail
            self._phase_revision += 1


def _delta_phase(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    kind = value.casefold().replace("-", "_")
    if "reason" in kind or "think" in kind:
        return "thinking"
    if kind in {"text", "content", "output", "output_text", "streaming"} or (
        "text" in kind and "delta" in kind
    ):
        return "streaming"
    return None


def _progress_delta_callback(progress: AgentProgress) -> Callable[..., None]:
    """Adapt common provider delta callback shapes to ``AgentProgress``."""

    def _on_delta(*args: Any, **kwargs: Any) -> None:
        event_type: Any = kwargs.get("type") or kwargs.get("kind") or kwargs.get("phase")
        fragment: Any = kwargs.get("delta") or kwargs.get("text") or kwargs.get("content")
        values = list(args)
        if values and isinstance(values[0], Mapping):
            event = values[0]
            event_type = event.get("type") or event.get("kind") or event_type
            fragment = event.get("delta") or event.get("text") or event.get("content")
        elif values:
            if len(values) > 1 and _delta_phase(values[0]) is not None:
                event_type, fragment = values[0], values[1]
            elif len(values) > 1 and _delta_phase(values[1]) is not None:
                event_type, fragment = values[1], values[0]
            elif len(values) == 1:
                fragment = values[0]
            else:
                event_type, fragment = values[0], values[1]
        phase = "thinking" if kwargs.get("reasoning") is True else _delta_phase(event_type)
        if phase is None and event_type is None:
            phase = "streaming"
        if phase is not None and isinstance(fragment, str):
            progress.observe_delta(phase, fragment)

    return _on_delta


def _progress_status_callback(progress: AgentProgress) -> Callable[[Mapping[str, Any]], None]:
    return progress.observe_provider_status


def _callback_keyword(caller: Callable[..., Any], name: str) -> str | None:
    try:
        parameters = inspect.signature(caller).parameters.values()
    except (TypeError, ValueError):
        return None
    names = {parameter.name for parameter in parameters}
    if name in names:
        return name
    if any(parameter.kind is inspect.Parameter.VAR_KEYWORD for parameter in parameters):
        return name
    return None


def _delta_callback_keyword(caller: Callable[..., Any]) -> str | None:
    for name in ("on_delta", "on_stream_delta", "delta_callback"):
        if keyword := _callback_keyword(caller, name):
            return keyword
    return None


async def _call_provider(
    caller: Callable[..., Any],
    progress: AgentProgress,
    *args: Any,
    remaining_wall_s: float | None = None,
    admission_deadline: float | None = None,
    provider_errors: list[ProviderError] | None = None,
    **kwargs: Any,
) -> Any:
    progress.begin_provider_call()
    callback_keyword = _delta_callback_keyword(caller)
    if callback_keyword is not None:
        kwargs[callback_keyword] = _progress_delta_callback(progress)
    status_keyword = _callback_keyword(caller, "on_status")
    if status_keyword is not None:
        kwargs[status_keyword] = _progress_status_callback(progress)
    provider_error_keyword = _callback_keyword(caller, "on_provider_error")
    if provider_error_keyword is not None and provider_errors is not None:
        kwargs[provider_error_keyword] = provider_errors.append
    max_budget_keyword = _callback_keyword(caller, "max_call_budget_s")
    if max_budget_keyword is not None and remaining_wall_s is not None:
        kwargs[max_budget_keyword] = remaining_wall_s
    admission_keyword = _callback_keyword(caller, "admission_deadline")
    if admission_keyword is not None and admission_deadline is not None:
        kwargs[admission_keyword] = admission_deadline
    return await caller(*args, **kwargs)


def _cap_utf8(
    text: str, limit: int, projection: PersistenceProjection | None = None,
) -> str:
    raw = text.encode("utf-8")
    if len(raw) <= limit:
        return text
    prefix = raw[:limit].decode("utf-8", errors="ignore")
    if projection is not None:
        projection.observe_slice(text, 0, len(prefix))
    return prefix


def _bounded_text(text: str, limit: int) -> str:
    raw = text.encode("utf-8")
    if len(raw) <= limit:
        return text
    return raw[:limit].decode("utf-8", errors="ignore") + "\n... [truncated]"


def _bounded_user_text(text: str, limit: int) -> str:
    clean = text.strip()
    raw = clean.encode("utf-8")
    if len(raw) <= limit:
        return clean
    clipped = raw[: limit - 3].decode("utf-8", errors="ignore").rstrip()
    boundary = max(clipped.rfind("\n"), clipped.rfind(". "))
    if boundary >= max(80, len(clipped) // 2):
        clipped = clipped[: boundary + 1].rstrip()
    return clipped + "…"


def _split_response_chunks(
    text: str,
    *,
    total_limit: int | None = None,
    max_chunks: int | None = None,
) -> tuple[str, ...]:
    """Split one finish response into UTF-8-safe, bounded wire chunks.

    ``total_limit`` defaults to the provider ingress cap. Callers that process
    redacted output may provide a larger explicit durable-output budget. No
    chunk can exceed ``MAX_RESPONSE_CHUNK_BYTES`` when encoded as UTF-8. The
    returned chunks concatenate byte-for-byte to the original response.
    """
    if not isinstance(text, str):
        raise TypeError("response must be a string")
    if total_limit is None:
        total_limit = MAX_RESPONSE_TOTAL_BYTES
    if type(total_limit) is not int or total_limit <= 0:
        raise ValueError("response total limit must be a positive integer")
    if max_chunks is None:
        max_chunks = (
            total_limit + _RESPONSE_CHUNK_WORST_CASE_BYTES - 1
        ) // _RESPONSE_CHUNK_WORST_CASE_BYTES
    if type(max_chunks) is not int or max_chunks <= 0:
        raise ValueError("response chunk limit must be a positive integer")
    raw = text.encode("utf-8")
    if len(raw) > total_limit:
        raise ValueError(f"response exceeds the resource limit ({total_limit} bytes)")
    if not raw:
        return ()
    chunks: list[str] = []
    offset = 0
    while offset < len(raw):
        end = min(offset + MAX_RESPONSE_CHUNK_BYTES, len(raw))
        # Do not split a multi-byte UTF-8 sequence. Continuation bytes are
        # 10xxxxxx; moving the boundary left is sufficient because ``offset``
        # always starts at a code-point boundary.
        while end > offset and end < len(raw) and (raw[end] & 0xC0) == 0x80:
            end -= 1
        if end <= offset:
            raise ValueError("response chunk boundary is not UTF-8 safe")
        chunk = raw[offset:end].decode("utf-8")
        chunks.append(chunk)
        offset = end
    if len(chunks) > max_chunks:
        raise ValueError("response exceeds the chunk-count resource limit")
    return tuple(chunks)


def _user_summary(text: str, projection: PersistenceProjection | None = None) -> str:
    """Return the compact result/envelope summary derived from a final response."""
    summary = _bounded_user_text(text, MAX_SUMMARY_CHARS)
    if projection is not None and len(text.strip().encode("utf-8")) > MAX_SUMMARY_CHARS:
        projection.observe_slice(text.strip(), 0, len(summary.removesuffix("…")))
    return summary


def _user_response(text: str) -> str:
    """Return the full operator-facing finish response at the action boundary."""
    if not isinstance(text, str):
        raise TypeError("finish summary must be a string")
    clean = text.strip()
    if len(clean.encode("utf-8")) > MAX_RESPONSE_TOTAL_BYTES:
        raise ValueError(
            f"finish summary exceeds the resource limit ({MAX_RESPONSE_TOTAL_BYTES} bytes)"
        )
    return clean


def _safe_task_id(task_id: str) -> str:
    safe = re.sub(r"[^A-Za-z0-9_.-]", "_", task_id)
    return safe or "task"


_EPOCH_REF_RE = re.compile(
    r"epoch-(?P<epoch>[0-9]{3,})-(?P<pre>[0-9a-f]{16})-"
    r"(?P<persisted>[0-9a-f]{16})\.json\Z"
)
_TURN_REF_RE = re.compile(r"turn-(?P<turn>[0-9]{3,})\.json\Z")


def _validate_checkpoint_ref_shape(checkpoint_ref: str) -> tuple[str, int, str, str]:
    """Validate the relative two-component epoch reference without resolving it."""
    if type(checkpoint_ref) is not str or not checkpoint_ref:
        raise ContextForkError("invalid checkpoint_ref")
    relative = Path(checkpoint_ref)
    if relative.is_absolute() or any(part in {"", ".", ".."} for part in relative.parts):
        raise ContextForkError("invalid checkpoint_ref path")
    if len(relative.parts) != 2:
        raise ContextForkError("invalid checkpoint_ref path")
    task_component, filename = relative.parts
    if task_component != _safe_task_id(task_component):
        raise ContextForkError("invalid checkpoint_ref task path")
    match = _EPOCH_REF_RE.fullmatch(filename)
    if match is None:
        raise ContextForkError("invalid checkpoint_ref filename")
    return (
        task_component,
        int(match.group("epoch")),
        match.group("pre"),
        match.group("persisted"),
    )


def _validate_turn_checkpoint_ref_shape(checkpoint_ref: str) -> tuple[str, int]:
    """Validate a relative ordinary turn checkpoint reference."""
    if type(checkpoint_ref) is not str or not checkpoint_ref:
        raise ContextForkError("invalid checkpoint_ref")
    relative = Path(checkpoint_ref)
    if relative.is_absolute() or any(part in {"", ".", ".."} for part in relative.parts):
        raise ContextForkError("invalid checkpoint_ref path")
    if len(relative.parts) != 2:
        raise ContextForkError("invalid checkpoint_ref path")
    task_component, filename = relative.parts
    if task_component != _safe_task_id(task_component):
        raise ContextForkError("invalid checkpoint_ref task path")
    match = _TURN_REF_RE.fullmatch(filename)
    if match is None:
        raise ContextForkError("invalid checkpoint_ref filename")
    return task_component, int(match.group("turn"))


def _resume_checkpoint_kind(checkpoint_ref: str) -> str:
    """Return whether a resume reference names an epoch or turn checkpoint."""
    try:
        _validate_checkpoint_ref_shape(checkpoint_ref)
    except ContextForkError:
        _validate_turn_checkpoint_ref_shape(checkpoint_ref)
        return "turn"
    return "epoch"


def _canonical_json_bytes(value: Any) -> bytes:
    """Encode JSON deterministically and reject non-finite values."""
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def _checkpoint_address(payload: Mapping[str, Any]) -> str:
    """Return the short address for a payload with its ref removed."""
    normalized = copy.deepcopy(dict(payload))
    normalized["checkpoint_ref"] = ""
    return _sha256_hex(_canonical_json_bytes(normalized))[:16]


def _atomic_json_write(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=path.parent
    )
    temporary_path: Path | None = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(cast(Path, temporary_path), path)
        temporary_path = None
    finally:
        if temporary_path is not None:
            try:
                temporary_path.unlink()
            except FileNotFoundError:
                pass


def _valid_usage_count(value: Any) -> TypeGuard[int | float]:
    """Return whether a provider token count is finite and non-negative."""
    if isinstance(value, bool):
        return False
    if isinstance(value, int):
        return value >= 0
    return isinstance(value, float) and math.isfinite(value) and value >= 0


def _invalid_usage_fields(usage: dict[str, Any] | None) -> tuple[str, ...]:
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
            if key in _USAGE_EVIDENCE_COUNT_FIELDS and not _valid_usage_count(value)
        )
    )


def _usage_counts(usage: dict[str, Any] | None) -> dict[str, int | float]:
    if not isinstance(usage, dict):
        return {}
    return {
        key: value
        for key, value in usage.items()
        if key in _USAGE_EVIDENCE_COUNT_FIELDS and _valid_usage_count(value)
    }


_ALL_TOOL_NAMES = frozenset(schema["name"] for schema in TOOL_SCHEMAS)
_NATIVE_CONTROL_SCHEMAS = {schema["name"]: schema for schema in NATIVE_CONTROL_TOOL_SCHEMAS}


def _exposed_tool_schemas(config: AgentConfig) -> list[dict[str, Any]]:
    """Schemas offered to the model; shell permission is filtered."""
    schemas: list[dict[str, Any]] = []
    for schema in TOOL_SCHEMAS:
        name = schema["name"]
        if name == "run_shell":
            if config.shell_permission:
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


def _permission_denied(name: str, args: dict[str, Any], config: AgentConfig) -> str | None:
    if name == "git_op":
        op = args.get("op")
        if op not in INSPECTION_GIT_OPS:
            return f"git_op is restricted to inspection operations {sorted(INSPECTION_GIT_OPS)!r}"
    return None


def _action_keys(parsed: dict[str, Any], required: frozenset[str]) -> bool:
    """Exactly ``required`` keys plus at most an optional ``thought`` field."""
    allowed = required | {"thought"}
    return required <= parsed.keys() and parsed.keys() <= allowed


_STRICT_ACTION_DECODER = json.JSONDecoder()
_LENIENT_ACTION_DECODER = json.JSONDecoder(strict=False)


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
        if name in _CONCURRENT_TOOL_NAMES:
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


def _normalize_tool_calls(action: Mapping[str, Any]) -> list[dict[str, Any]]:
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
            if not isinstance(raw_call, dict):
                errors.append(f"tool_call calls[{index}] must be an object")
                continue
            if set(raw_call) != {"name", "arguments"}:
                name = raw_call.get("name")
                if (
                    "arguments" not in raw_call
                    and isinstance(name, str)
                    and (
                        name in _CONCURRENT_TOOL_NAMES
                        or (name == "git_op" and raw_call.get("op") in INSPECTION_GIT_OPS)
                    )
                ):
                    raw_call = {
                        "name": name,
                        "arguments": {
                            key: value for key, value in raw_call.items() if key != "name"
                        },
                    }
                else:
                    errors.append(f"tool_call calls[{index}] must carry exactly name/arguments")
                    continue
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
                errors.extend(f"tool_call calls[{index}] {error}" for error in entry_errors)
                continue
            normalized.append({"name": name, "arguments": arguments})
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


_FENCED_ACTION_RE = re.compile(r"^```[A-Za-z0-9_-]*\r?\n(.*)\r?\n?```\s*$", re.DOTALL)


def _parse_agent_action(content: str) -> dict[str, Any]:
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
    text = content.strip()
    if not text:
        raise ValueError("empty agent action")
    encoded_size = len(text.encode("utf-8"))
    # Finish summaries are the one provider action allowed to carry the full
    # user-facing response. Other actions retain the small context/repair
    # bound so malformed tool payloads cannot bloat the reusable transcript.
    if encoded_size > MAX_RESPONSE_TOTAL_BYTES:
        raise ValueError("agent action exceeds the response resource limit")
    fence = _FENCED_ACTION_RE.match(text)
    if fence:
        text = fence.group(1)
    try:
        parsed, _end = _decode_action_json(text)
    except (json.JSONDecodeError, UnicodeDecodeError, RecursionError) as exc:
        raise ValueError(f"action is not valid JSON: {exc}") from None
    if isinstance(parsed, list):
        if len(parsed) != 1 or not isinstance(parsed[0], dict):
            raise ValueError("agent action must be exactly one JSON object")
        parsed = parsed[0]
    if not isinstance(parsed, dict):
        raise ValueError("agent action must be exactly one JSON object")
    if text[_end:].strip():
        raise ValueError("agent action must be exactly one JSON object (no trailing content)")
    # The tool schema already identifies name/arguments; a redundant type tag
    # must not cost a repair request. Ambiguous/extra fields still fail below.
    if "type" not in parsed and ("calls" in parsed or "name" in parsed):
        parsed["type"] = "tool_call"
    action_type = parsed.get("type")
    if action_type == "tool_call":
        if encoded_size > MAX_ACTION_CONTENT_BYTES:
            raise ValueError("agent action exceeds the field cap")
        if "calls" in parsed:
            required = frozenset({"type", "calls"})
            shape = "type/calls"
        else:
            required = frozenset({"type", "name", "arguments"})
            shape = "type/name/arguments"
        if not _action_keys(parsed, required):
            raise ValueError(f"tool_call must carry exactly {shape} (plus optional thought)")
        calls = _normalize_tool_calls(parsed)
        return {"type": "tool_call", "calls": calls}
    if action_type == "finish":
        if not _action_keys(parsed, frozenset({"type", "summary", "objective_met"})):
            raise ValueError(
                "finish must carry exactly type/summary/objective_met (plus optional thought)"
            )
        schema_errors = validate_tool_call(FINISH_ACTION_SCHEMA, parsed)
        if schema_errors:
            raise ValueError(schema_errors[0])
        summary = parsed.get("summary")
        if not isinstance(summary, str) or not summary.strip():
            raise ValueError("finish summary must be a non-empty string")
        return {
            "type": "finish",
            "summary": _user_response(summary),
            "objective_met": parsed["objective_met"],
        }
    raise ValueError(f"unknown agent action type: {action_type!r}")


def _usage_prompt_tokens(usage: dict[str, Any] | None) -> int | None:
    """Return one completion's prompt-side token count, or ``None``.

    Prefers ``prompt_tokens``, then ``input_tokens``; ``None`` when the usage
    reports neither as a valid count.
    """
    if not isinstance(usage, dict):
        return None
    for key in ("prompt_tokens", "input_tokens"):
        value = usage.get(key)
        if _valid_usage_count(value):
            return int(value)
    return None


def _usage_completion_tokens(usage: dict[str, Any] | None) -> int | None:
    """Return one completion's output-side token count, or ``None``.

    Prefers ``completion_tokens``, then ``output_tokens``; ``None`` when the
    usage reports neither as a valid count.
    """
    if not isinstance(usage, dict):
        return None
    for key in ("completion_tokens", "output_tokens"):
        value = usage.get(key)
        if _valid_usage_count(value):
            return int(value)
    return None


def _usage_cached_tokens(usage: dict[str, Any] | None) -> int | None:
    """Return provider-reported cached prompt tokens, when available.

    The count is trusted for marginal-cost accounting: an inflated provider
    value makes the measured uncached cost smaller than reality.
    """
    if not isinstance(usage, dict):
        return None
    value = usage.get("cached_tokens")
    return int(value) if _valid_usage_count(value) else None


def _usage_budget_charge(
    usage: dict[str, Any] | None, previous_prompt_tokens: int
) -> tuple[int, int]:
    """Return marginal token charge and the next uncached prompt baseline.

    A reported cache count is removed from the current prompt before taking
    its delta; missing cache data treats the full prompt as uncached, the safe
    upper bound used by older providers. Completions always remain billable.
    Callers validate usable totals before charging.
    """
    total = _usage_total(usage)
    if total is None:
        return 0, 0
    prompt_tokens = _usage_prompt_tokens(usage)
    if prompt_tokens is None:
        return total, 0
    cached_tokens = _usage_cached_tokens(usage)
    uncached_prompt_tokens = (
        max(0, prompt_tokens - cached_tokens) if cached_tokens is not None else prompt_tokens
    )
    prompt_delta = max(0, uncached_prompt_tokens - previous_prompt_tokens)
    completion_tokens = _usage_completion_tokens(usage)
    completion_charge = (
        completion_tokens if completion_tokens is not None else max(0, total - prompt_tokens)
    )
    return prompt_delta + completion_charge, uncached_prompt_tokens


def _usage_total(usage: dict[str, Any] | None) -> int | None:
    """Return one completion's usable token total, or ``None`` (fail closed).

    A recognized invalid count rejects the whole completion instead of being
    silently omitted.  This is the strict ingestion choice: the caller fails
    the attempt before emitting an event or updating cumulative usage.
    """
    if not isinstance(usage, dict):
        return None
    if _invalid_usage_fields(usage):
        return None
    total = usage.get("total_tokens")
    if _valid_usage_count(total):
        return int(total)
    inputs = usage.get("input_tokens", usage.get("prompt_tokens"))
    outputs = usage.get("output_tokens", usage.get("completion_tokens"))
    if _valid_usage_count(inputs) and _valid_usage_count(outputs):
        return int(inputs) + int(outputs)
    return None


def _accumulate_usage(cumulative: dict[str, int], usage: dict[str, Any] | None) -> dict[str, int]:
    """Add one validated completion without letting a stale total poison it.

    ``total_tokens`` in the cumulative snapshot is a normalized running total:
    each call contributes its explicit total when present, otherwise its
    input+output sum.  It is not a sum of only the calls that reported an
    explicit ``total_tokens`` field.
    """
    if _invalid_usage_fields(usage):
        return cumulative
    for key, value in _usage_counts(usage).items():
        if key not in _USAGE_COUNT_FIELDS or key == "total_tokens":
            continue
        cumulative[key] = cumulative.get(key, 0) + int(value)
    total = _usage_total(usage)
    if total is not None:
        previous_total = cumulative.get("total_tokens", 0)
        if not _valid_usage_count(previous_total):
            previous_total = 0
        cumulative["total_tokens"] = int(previous_total) + total
    return cumulative


def _transcript_chars(transcript: list[dict[str, Any]]) -> int:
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


_OBSERVATION_HEADER_RE = re.compile(r"\Atool (?P<name>[a-z_]+) ok=(?P<ok>True|False)\n")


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
    """Group a message tail into whole turns.

    A turn starts at each assistant action and includes the user messages
    that follow it (observation, notes, loop state). User messages before
    the first assistant action form one leading group.
    """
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


def _bound_observation(
    content: str, limit: int, projection: PersistenceProjection | None = None,
) -> str:
    """Bound one wrapped tool observation to ``limit`` chars.

    Only the observation body is truncated; the ``tool NAME ok=...`` header
    line stays intact and a counted suffix reports the omitted body chars.
    Returns ``content`` unchanged when it is not a wrapped observation or
    the header alone already exceeds ``limit``.
    """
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
        truncated = _cap_utf8(body, body_budget)
        if projection is not None:
            projection.observe_slice(body, 0, len(truncated))
        return header + truncated
    truncated = _cap_utf8(body, room)
    if projection is not None:
        projection.observe_slice(body, 0, len(truncated))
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
    projection: PersistenceProjection | None = None,
) -> list[dict[str, Any]]:
    """Assemble ``plan`` + counted marker + ``tail`` within ``budget``.

    Turn-atomic: the oldest whole turns drop first and the marker counts
    every dropped message. When the oldest remaining turn carries the newest
    tool observation, that observation is bounded inside its wrapper instead
    of dropping the turn. Inputs are never mutated. With ``drop_head`` the
    plan and marker are also droppable so a degenerate budget still fits.
    """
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
            bounded = _bound_observation(content, max(0, len(content) - overflow), projection)
            if bounded != content:
                groups[0] = [
                    {**message, "content": bounded} if message is observation else message
                    for message in groups[0]
                ]
                continue
        dropped += len(groups.pop(0))


def _summarize_transcript(
    transcript: list[dict[str, Any]],
    budget: int,
    keep_turns: int = TRANSCRIPT_KEEP_TURNS,
    max_messages: int | None = None,
    *,
    measure: Callable[[list[dict[str, Any]]], int] = _transcript_chars,
    drop_head: bool = False,
    projection: PersistenceProjection | None = None,
) -> list[dict[str, Any]]:
    """Bound the transcript to ``budget`` without calling the LLM.

    Returns the transcript unchanged when it fits within the budget. When it
    does not, keeps the plan message (if any), drops whole turns oldest-first
    under one counted "prior context" marker, and bounds an oversized newest
    observation inside its wrapper rather than slicing it. ``max_messages``
    applies the same retention policy when a message-count guard is also
    active. ``measure`` sizes the assembled list (chars by default; the
    rolling renderer passes its serialized size); ``drop_head`` lets the
    plan and marker drop too so a degenerate budget still fits. The input
    transcript is never mutated.
    """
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
    local_projection = projection.fork() if projection is not None else None
    fitted = _fit_turns_to_budget(
        plan=plan,
        tail=tail,
        dropped=dropped,
        budget=budget,
        measure=measure,
        drop_head=drop_head,
        projection=local_projection,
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
    if projection is not None and local_projection is not None:
        projection.remember(
            fragment for fragment in local_projection.fragments
            if any(fragment in str(message.get("content", "")) for message in fitted)
        )
    return fitted


_READ_TOOL_NAMES = frozenset({"read_file", "read_batch"})
# Read-only calls whose returned evidence can establish progress. Keep this
# separate from the file-read set because the latter also drives transcript
# compaction by path.
_EVIDENCE_READ_TOOL_NAMES = frozenset(
    {
        "read_file",
        "read_batch",
        "repo_query",
        "branch_history",
        "inspect_state",
    }
)


def _is_evidence_read_call(call: Mapping[str, Any]) -> bool:
    """Return whether one normalized call observes bounded read-only evidence."""
    name = call.get("name")
    if name in _EVIDENCE_READ_TOOL_NAMES:
        return True
    arguments = call.get("arguments")
    operation = arguments.get("op") if isinstance(arguments, Mapping) else None
    return name == "git_op" and isinstance(operation, str) and operation in INSPECTION_GIT_OPS


_EDIT_TOOL_NAMES = frozenset({"edit_file", "write_file"})
# These calls can mutate the worktree or launch an opaque process.  Their
# lifecycle is persisted by the supervisor before execution and before the
# following turn checkpoint is published.  Pure reads stay on the cheap path.
_EFFECTFUL_TOOL_NAMES = frozenset({"run_shell", "write_file", "edit_file", "git_op"})
# Allowlist, not a denylist: a batch runs concurrently only when EVERY call is
# a known read-only tool. Anything new or unknown defaults to sequential.
_CONCURRENT_TOOL_NAMES = frozenset(
    {
        "read_file",
        "read_batch",
        "repo_query",
        "branch_history",
        "inspect_state",
    }
)


def _call_paths(name: str, arguments: dict[str, Any]) -> list[str]:
    """The file paths a tool call reads or writes (identifiers, not bodies)."""
    if name == "read_batch":
        paths = arguments.get("paths")
        if isinstance(paths, list):
            return [path for path in paths if isinstance(path, str)]
        return []
    path = arguments.get("path")
    return [path] if isinstance(path, str) else []


def _strip_for_fold(continuation: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Tier-1 deterministic semantic stripping for fold rendering (plan §9.1.7).

    Obsolete read bodies (every path re-read or edited by a later turn)
    collapse to a one-line on-disk pointer; passing run_shell outputs
    superseded by a later passing run collapse to a one-line status. Edits,
    failures, the latest passing verification, identifiers, and the plan
    survive. Pure (inputs never mutated), whole messages only, idempotent:
    the markers regenerate byte-identically on a second pass.
    """
    calls: list[tuple[int, int, str, dict[str, Any], bool]] = []
    for index, message in enumerate(continuation):
        if message.get("role") != "assistant":
            continue
        content = message.get("content")
        if not isinstance(content, str):
            continue
        try:
            action = json.loads(content)
        except (json.JSONDecodeError, RecursionError):
            continue
        if not isinstance(action, dict) or action.get("type") != "tool_call":
            continue
        try:
            tool_calls = _normalize_tool_calls(action)
        except ValueError:
            continue
        next_observation = index + 1
        for tool_call in tool_calls:
            name = tool_call["name"]
            arguments = tool_call["arguments"]
            obs_index = next_observation
            while obs_index < len(continuation):
                candidate = continuation[obs_index]
                if candidate.get("role") == "assistant":
                    break
                obs_content = candidate.get("content")
                if (
                    candidate.get("role") == "user"
                    and isinstance(obs_content, str)
                    and (match := _OBSERVATION_HEADER_RE.match(obs_content)) is not None
                    and match.group("name") == name
                ):
                    calls.append((index, obs_index, name, arguments, match.group("ok") == "True"))
                    next_observation = obs_index + 1
                    break
                obs_index += 1
            else:
                break

    # suffix_paths[p] = paths read or edited by any call after position p.
    suffix_paths: list[set[str]] = [set() for _ in range(len(calls) + 1)]
    for position in range(len(calls) - 1, -1, -1):
        _, _, name, arguments, _ = calls[position]
        suffix_paths[position] = set(suffix_paths[position + 1])
        if name in _READ_TOOL_NAMES or name in _EDIT_TOOL_NAMES:
            suffix_paths[position].update(_call_paths(name, arguments))
    last_passing_shell = max(
        (obs_index for _, obs_index, name, _, ok in calls if name == "run_shell" and ok),
        default=None,
    )
    rewrites: dict[int, str] = {}
    for position, (_, obs_index, name, arguments, ok) in enumerate(calls):
        content = str(continuation[obs_index]["content"])
        header = content[: content.index("\n") + 1]
        if name in _READ_TOOL_NAMES and ok:
            paths = _call_paths(name, arguments)
            if paths and all(path in suffix_paths[position + 1] for path in paths):
                rewrites[obs_index] = (
                    f"{header}[{name}: {', '.join(paths)} (omitted - file on disk)]"
                )
        elif name == "run_shell" and ok and obs_index != last_passing_shell:
            rewrites[obs_index] = (
                f"{header}[run_shell: passed (output omitted - superseded by a later run)]"
            )
    if not rewrites:
        return list(continuation)
    return [
        {**message, "content": rewrites[index]} if index in rewrites else message
        for index, message in enumerate(continuation)
    ]


_ROLLING_CONTEXT_OPEN = "<cambium-rolling-context>\n"
_ROLLING_CONTEXT_CLOSE = "\n</cambium-rolling-context>"


def _render_rolling_compaction(
    continuation: list[dict[str, Any]], budget: int,
    projection: PersistenceProjection | None = None,
) -> list[dict[str, str]]:
    """Render a deterministic bounded continuation summary as user data.

    Tier-1 stripping (§9.1.7) drops obsolete read bodies and superseded
    passing run outputs first; ``_summarize_transcript`` then applies the
    retention and turn-atomic bounding semantics against the exact
    serialized size, so the embedded JSON always parses. The wrapper
    overhead is reserved up front: the ``<cambium-rolling-context>`` closing
    tag is never cut. Compacted, untrusted observations stay user-role data
    and never gain system authority.
    """
    budget = min(budget, MAX_OBSERVATION_BYTES)
    inner_budget = budget - len(_ROLLING_CONTEXT_OPEN) - len(_ROLLING_CONTEXT_CLOSE)

    def measure(messages: list[dict[str, Any]]) -> int:
        return len(
            json.dumps(
                messages,
                ensure_ascii=False,
                separators=(",", ":"),
                sort_keys=True,
            )
        )

    summarized = _summarize_transcript(
        _strip_for_fold(continuation),
        max(0, inner_budget),
        max_messages=MAX_CONTEXT_MESSAGES,
        measure=measure,
        drop_head=True,
        projection=projection,
    )
    content = (
        _ROLLING_CONTEXT_OPEN
        + json.dumps(summarized, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
        + _ROLLING_CONTEXT_CLOSE
    )
    return [{"role": "user", "content": content}]


def _correct_summary_contract_prompt(
    prompt: dict[str, Any], error: str
) -> dict[str, Any]:
    """Append one concise contract correction to the summary prompt.

    The model occasionally answers the summary request with a tool-call-
    shaped envelope (e.g. ``{"name": ..., "arguments": ...}``) instead of a
    summary entry.  Instead of immediately deferring compaction, tell the
    model the safe schema/rule diagnosis and retry once.
    """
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


def _omit_verbatim_evidence_item(content: str, index: int) -> str | None:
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


def _parent_envelope_lines(parent_envelope: dict[str, Any]) -> str:
    """Render a bounded parent-outcome block appended to the system prompt.

    The block carries the parent's summary, changed files, and commits so a
    child starts from the parent's outcome without inheriting its session.
    Fields are already validated by ``_validate_parent_envelope``; this renders
    them as a compact, deterministic text block.
    """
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


def _parent_envelope_message(parent_envelope: dict[str, Any]) -> dict[str, str]:
    """Render legacy parent data as a delimited user-role message.

    Parent results are data. Keeping them outside the system message prevents
    a child result from gaining system authority while retaining the existing
    strict nine-key projection.
    """
    return {
        "role": "user",
        "content": (
            "<cambium-parent-context>\n"
            + _parent_envelope_lines(parent_envelope)
            + "\n</cambium-parent-context>"
        ),
    }


def _child_task_lines(
    task: str, parent_envelope: dict[str, Any] | None,
    projection: PersistenceProjection | None = None,
) -> str:
    """Render the bounded child task block appended to a forked epoch.

    The child task plus the parent-outcome block become ONE user-role data
    block (plan §5.4): bounded data, never a system directive. Fields are
    already validated by ``_validate_parent_envelope``.
    """
    lines = [f"Child task: {_bounded_text(task, MAX_ENVELOPE_FIELD_CHARS)}"]
    if projection is not None:
        _cap_utf8(task, MAX_ENVELOPE_FIELD_CHARS, projection)
    if parent_envelope:
        lines.extend(
            [
                "<cambium-parent-context>",
                _parent_envelope_lines(parent_envelope),
                "</cambium-parent-context>",
            ]
        )
    return "\n".join(lines)


def _child_result_lines(child_result: dict[str, Any]) -> str:
    """Render one bounded strict child-result envelope as a user message.

    The child-result envelope carries exactly the strict nine keys with
    bounded fields, so the rendered block is bounded data under the user
    role (injection posture, plan §11).
    """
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


def _build_forked_prompt(checkpoint: ContextCheckpoint, child_task_lines: str) -> dict[str, Any]:
    """Build the fork prompt: checkpoint messages plus one child envelope.

    The child task block is appended as one user-role message so the fork's
    leading messages are byte-identical to the checkpoint the parent sent
    (plan §5.4). The checkpoint's last message is the delegate tool
    observation (user role), so the fork payload never needs a neutral tail.
    """
    messages = copy.deepcopy(checkpoint.full_messages)
    messages.append({"role": "user", "content": child_task_lines})
    return {"messages": messages}


def _fork_prompt(
    base_messages: list[dict[str, Any]] | tuple[dict[str, Any], ...],
    continuation: list[dict[str, Any]],
    tools: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Build each forked-session turn from an immutable base message list.

    ``base_messages`` is never mutated. The caller owns the mutable
    continuation and can therefore prove the checkpoint prefix remains equal
    on every later turn.
    """
    messages = list(copy.deepcopy(base_messages))
    messages.extend(copy.deepcopy(continuation))
    if not messages or messages[-1].get("role") != "user":
        messages.append({"role": "user", "content": "Continue."})
    prompt: dict[str, Any] = {"messages": messages}
    if tools is not None:
        prompt["tools"] = tools
    return prompt


def _resolve_fork_prefix(
    config: AgentConfig, tools: list[dict[str, Any]], model: str
) -> tuple[list[dict[str, Any]] | None, str | None]:
    """Resolve the forked prefix messages, or a durable skip reason.

    Build-time assertions (plan §5.4) each fail closed: a corrupt, missing,
    or incompatible checkpoint returns ``(None, reason)`` so the caller runs
    the legacy fresh-prompt path with ``parent_envelope`` only and reports
    ``context_fork_skipped``; a valid one returns the exact prefix message
    list the child's first prompt starts with.
    """
    if config.context_fork is None:
        return None, None
    descriptor = config.context_fork
    try:
        checkpoint = _load_epoch_checkpoint(
            config, descriptor["checkpoint_ref"], expect_task_id=False
        )
    except ContextForkError as exc:
        return None, str(exc)
    if checkpoint.cache_key.redacted:
        return None, "checkpoint redacted"
    tools_sha256 = _sha256_hex(json.dumps(tools, sort_keys=True).encode("utf-8"))
    cache_key = checkpoint.cache_key
    artifact_fields: dict[str, Any] = {
        "provider": cache_key.provider,
        "model": cache_key.model,
        "cache_identity": cache_key.cache_identity,
        "protocol": cache_key.protocol,
        "system_sha256": _sha256_hex(
            str(checkpoint.provider_messages[0]["content"]).encode("utf-8")
        ),
        "tools_sha256": cache_key.tools_sha256,
        "prefix_sha256": _messages_sha256(checkpoint.provider_messages),
        "suffix_sha256": _messages_sha256(checkpoint.continuation_suffix),
        "full_sha256": _messages_sha256(checkpoint.full_messages),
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
            # The wire descriptor carries protocol in its provider boundary;
            # accept a future top-level field without weakening today's strict
            # descriptor validator.
            descriptor_value = descriptor.get(
                "protocol", descriptor["provider_boundary"].get("protocol")
            )
        if descriptor_value != artifact_fields[field]:
            return None, f"fork descriptor {field} mismatch"
    if descriptor.get("cache_identity") != artifact_fields["cache_identity"]:
        return None, "fork descriptor cache_identity mismatch"
    if descriptor["tools_sha256"] != tools_sha256:
        return None, "tool schema mismatch"
    if cache_key.model != model or descriptor["model"] != model:
        return None, "model mismatch"
    forked = _build_forked_prompt(
        checkpoint, _child_task_lines(config.task, config.parent_envelope, _persistence(config))
    )
    try:
        if prompt_prefix_bytes({"messages": checkpoint.provider_messages}) != (
            checkpoint.cache_key.prefix_bytes
        ):
            return None, "prefix byte mismatch"
        if _messages_sha256(checkpoint.provider_messages) != checkpoint.cache_key.prefix_sha256:
            return None, "prefix hash mismatch"
        if _messages_sha256(checkpoint.continuation_suffix) != checkpoint.cache_key.suffix_sha256:
            return None, "suffix hash mismatch"
        if _messages_sha256(checkpoint.full_messages) != checkpoint.cache_key.full_sha256:
            return None, "full checkpoint hash mismatch"
        if _messages_sha256(forked["messages"]) == checkpoint.cache_key.full_sha256:
            return None, "fork full hash unexpectedly equals checkpoint hash"
        if forked["messages"][: len(checkpoint.full_messages)] != checkpoint.full_messages:
            return None, "fork base message mismatch"
        validate_prompt_structure(forked)
    except Exception as exc:  # noqa: BLE001  PromptStructureError and friends
        return None, f"fork prompt invalid: {exc.__class__.__name__}"
    return forked["messages"], None


_PROVIDER_TOOLS_CONFIG = AgentConfig(
    task_id="provider-tools",
    generation=1,
    task="",
    worktree=None,
    base_commit=None,
    fanout_config=None,
    max_turns=1,
    max_tokens=1,
    shell_permission=True,
    network_permission=False,
    heartbeat_interval_s=1.0,
    max_wall_s=1.0,
    checkpoint_root=None,
)


def _provider_task_tools_hash() -> str:
    """The canonical tools-JSON hash for provider tasks.

    The supervisor sends uniform permissions for provider tasks
    (``{"shell": True, "network": False}``), so sibling schemas are identical;
    compatibility asserts this hash, never assumes it (plan §5.5).
    """
    return _sha256_hex(
        json.dumps(_exposed_tool_schemas(_PROVIDER_TOOLS_CONFIG), sort_keys=True).encode("utf-8")
    )


def _fork_cache_compatible(
    child_spec: dict[str, Any],
    epoch: Mapping[str, Any],
    authorized_providers: frozenset[str],
) -> tuple[bool, str | None]:
    """Cache-key compatibility of one child with one epoch (plan §5.5).

    Returns ``(compatible, reason)``. A compatible child is pinned by the
    supervisor before admission resolution; an incompatible one runs exactly
    today's summary-passing path with ``parent_envelope`` only.
    """
    cache_key = epoch.get("cache_key")
    if not isinstance(cache_key, dict):
        return False, "epoch has no cache_key"
    if set(cache_key) < {
        "provider",
        "model",
        "cache_identity",
        "protocol",
        "reasoning_effort",
        "tools_sha256",
        "redacted",
        "provider_boundary",
    }:
        return False, "epoch cache_key is incomplete"
    if cache_key.get("redacted") is True:
        return False, "checkpoint redacted"
    provider = cache_key.get("provider")
    # An empty authorized set is the historical "unrestricted" wire value
    # (worker routing treats it the same way); restriction applies only to a
    # non-empty list. Rejecting on empty would downgrade every exact-fork
    # candidate to semantic/fresh context despite matching boundaries.
    if isinstance(provider, str) and authorized_providers and provider not in authorized_providers:
        return False, f"provider {provider!r} not authorized"
    if not isinstance(provider, str) or not provider:
        return False, "epoch cache_key has no provider"
    model = cache_key.get("model")
    fanout = child_spec.get("fanout_config") or {}
    if not isinstance(model, str) or model != fanout.get("model"):
        return False, "child model differs from the epoch model"
    if cache_key.get("tools_sha256") != _provider_task_tools_hash():
        return False, "child tool schema differs from the epoch"
    boundary = cache_key.get("provider_boundary")
    if not isinstance(boundary, dict):
        return False, "epoch provider boundary is missing"
    if boundary.get("provider") != provider or boundary.get("model") != model:
        return False, "provider boundary differs from the epoch"
    child_protocol = fanout.get("protocol")
    if child_protocol is not None and child_protocol != cache_key.get("protocol"):
        return False, "child provider protocol differs from the epoch"
    child_reasoning = fanout.get("reasoning_effort")
    if child_reasoning is not None and child_reasoning != cache_key.get("reasoning_effort"):
        return False, "child reasoning effort differs from the epoch"
    return True, None


def _task_message(task: str) -> dict[str, str]:
    """Render the dynamic task text as delimited user-role data (plan §9.1.6).

    The task is data, not a directive. Keeping it out of the system message
    makes the system directive plus sorted tool schemas byte-identical
    across tasks, so provider exact-prefix caches key on a stable head.
    """
    return {
        "role": "user",
        "content": f"<cambium-task>\nTask: {task}\n</cambium-task>",
    }


def _build_agent_prompt(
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
        _task_message(task),
    ]
    if parent_envelope:
        messages.append(_parent_envelope_message(parent_envelope))
    messages.extend(transcript)
    if messages[-1].get("role") != "user":
        # Some providers (e.g. ZAI/GLM) reject payloads whose last message is
        # not a user message: an assistant action leaves the transcript ending
        # with an assistant message (1214 on the next turn). A neutral user
        # message keeps every payload valid without changing the static system
        # prefix (plan step 3 caching).
        messages.append({"role": "user", "content": "Continue."})
    return {"messages": messages, "tools": tools}


def _tool_observation(
    name: str, result: ToolResult, projection: PersistenceProjection | None = None,
) -> str:
    body = result.output
    if not result.ok and result.error:
        body = f"{result.error}\n{body}" if body else result.error
    source = f"tool {name} ok={result.ok}\n{body}"
    observation = _bounded_text(source, MAX_OBSERVATION_BYTES)
    if projection is not None:
        local = projection.fork()
        local.remember(result.fragments)
        local.observe_slice(source, 0, len(_cap_utf8(source, MAX_OBSERVATION_BYTES)))
        projection.remember(fragment for fragment in local.fragments if fragment in observation)
    return observation


def _persistence(config: AgentConfig) -> PersistenceProjection:
    # Initialized with the task owner and retained by dataclasses.replace.
    assert config.persistence is not None
    return config.persistence


def _map_prose_values(value: Any, transform: Callable[[str], str]) -> Any:
    """Project data leaves, never JSON field names or container structure."""
    if isinstance(value, str):
        return transform(value)
    if isinstance(value, list):
        return [_map_prose_values(item, transform) for item in value]
    if isinstance(value, dict):
        return {key: _map_prose_values(item, transform) for key, item in value.items()}
    return value


def _map_action_prose(
    action: Mapping[str, Any], transform: Callable[[str], str],
) -> dict[str, Any]:
    """Visit current action body fields, not routing policy or reference fields.

    In particular, delegate.spec is not arbitrary prose: only its task is a
    body. Its nested requirements, model/provider lists and policy are controls.
    The same walker is used for masking and fitting, so neither can corrupt IDs.
    """
    result = copy.deepcopy(dict(action))
    if isinstance(result.get("summary"), str):
        result["summary"] = transform(result["summary"])
    if isinstance(result.get("calls"), list):
        result["calls"] = [_map_action_prose(call, transform) for call in result["calls"]]
    arguments = result.get("arguments")
    if not isinstance(arguments, dict):
        return result
    name = result.get("name")
    prose_fields = {
        "write_file": ("content",), "edit_file": ("old_string", "new_string"),
        "run_shell": ("cmd",), "git_op": ("args",), "repo_query": ("query",),
    }
    for field in prose_fields.get(name, ()):
        if field in arguments:
            arguments[field] = _map_prose_values(arguments[field], transform)
    if name == "delegate" and isinstance(arguments.get("spec"), dict):
        spec = arguments["spec"]
        if isinstance(spec.get("task"), str):
            spec["task"] = transform(spec["task"])
    return result


def _project_action(action: Mapping[str, Any], projection: PersistenceProjection) -> dict[str, Any]:
    # Retain the established full-secret policy, including otherwise opaque
    # argument data. Only the cut-derived policy is restricted to prose leaves.
    safe = cast(dict[str, Any], projection.redactor.redact_mapping(dict(action)))
    return _map_action_prose(safe, projection.redact_text)


def _map_envelope_prose(content: str, transform: Callable[[str], str]) -> str:
    """Project the existing parent/child text renderers without touching refs."""
    structural_prefixes = (
        "status: ", "parent status: ", "parent: ", "commits: ", "parent commits: ",
        "files changed: ", "parent files changed: ",
    )
    structural_lines = {
        "Child task result:", "Parent task context:",
        "<cambium-parent-context>", "</cambium-parent-context>",
    }
    rows = []
    for row in content.splitlines(keepends=True):
        text = row.removesuffix("\n")
        if text in structural_lines or row.startswith(structural_prefixes):
            rows.append(row)
            continue
        prefix = next((p for p in ("summary: ", "parent summary: ", "Child task: ")
                       if row.startswith(p)), "")
        rows.append(prefix + transform(text[len(prefix):]) + ("\n" if row.endswith("\n") else ""))
    return "".join(rows)


def _fit_checkpoint_message(message: dict[str, Any]) -> dict[str, Any]:
    """Fit only durable prose, then enforce the reader's exact message contract."""
    content = message["content"]
    limit = MAX_OBSERVATION_BYTES
    action = None
    if message.get("role") == "assistant":
        try:
            decoded = json.loads(content)
        except (ValueError, RecursionError):
            decoded = None
        if isinstance(decoded, dict):
            action = decoded
            if action.get("type") == "tool_call" or "calls" in action or "name" in action:
                limit = min(limit, MAX_ACTION_CONTENT_BYTES)
    if len(content.encode("utf-8")) <= limit:
        return _context_message(message, "projected message")
    # Existing live observation caps append this marker outside their source
    # byte budget. Keep that already-valid representation byte-identical.
    if _OBSERVATION_HEADER_RE.match(content) and content.endswith("\n... [truncated]"):
        if len(content.encode("utf-8")) <= limit + len(b"\n... [truncated]"):
            return _context_message(message, "projected message")
    marker = "…[truncated]"

    def render(text_limit: int) -> str:
        def bound(text: str) -> str:
            if len(text.encode("utf-8")) <= text_limit:
                return text
            return _cap_utf8(text, text_limit - len(marker.encode("utf-8"))) + marker

        if action is not None:
            return json.dumps(_map_action_prose(action, bound), ensure_ascii=False,
                              separators=(",", ":"))
        if match := _OBSERVATION_HEADER_RE.match(content):
            return match[0] + bound(content[match.end():])
        if content.startswith("<cambium-task>\nTask: ") and content.endswith("\n</cambium-task>"):
            return _task_message(bound(
                content[len("<cambium-task>\nTask: "):-len("\n</cambium-task>")]
            ))["content"]
        if content.startswith(
            ("Child task result:\n", "Child task: ", "<cambium-parent-context>\n")
        ):
            return _map_envelope_prose(content, bound)
        # Summaries and other structured wrappers have their own bounded
        # renderers. Never make them fit by slicing their keys or closing tags.
        if content.startswith("<cambium-"):
            raise ContextForkError("projected structured message exceeds its rendered byte cap")
        return bound(content)

    low, high = len(marker.encode("utf-8")), limit
    fitted = render(low)
    if len(fitted.encode("utf-8")) > limit:
        raise ContextForkError("projected message controls exceed the field cap")
    while low <= high:
        middle = (low + high) // 2
        candidate = render(middle)
        if len(candidate.encode("utf-8")) <= limit:
            fitted, low = candidate, middle + 1
        else:
            high = middle - 1
    return _context_message({**message, "content": fitted}, "projected message")


def _safe_checkpoint_messages(
    messages: Sequence[Mapping[str, Any]],
    projection: PersistenceProjection,
) -> list[dict[str, Any]]:
    projected: list[dict[str, Any]] = []
    for message in messages:
        copied = dict(message)
        content = copied.get("content")
        if not isinstance(content, str):
            projected.append(copied)
            continue
        entry = parse_summary_message(message)
        if entry is not None:
            safe_entry = project_summary_entry(entry, projection)
            copied["content"] = (
                render_summary_message(safe_entry)["content"] if safe_entry != entry else content
            )
        # Exact standalone worker messages are replay tokens, not user prose.
        # User tasks are wrapped and tool observations carry headers, so neither
        # may inherit this exemption through a prefix or substring match.
        elif message.get("role") == "user" and content in _REPLAY_CONTROL_MESSAGES:
            copied["content"] = content
        elif message.get("role") == "system":
            copied["content"] = projection.redactor.redact_escaped(content)
        elif message.get("role") == "assistant":
            try:
                action = json.loads(content)
            except (ValueError, RecursionError):
                action = None
            if isinstance(action, dict):
                safe_action = _project_action(action, projection)
                copied["content"] = (
                    json.dumps(safe_action, ensure_ascii=False, separators=(",", ":"))
                    if safe_action != action else content
                )
            else:
                copied["content"] = projection.redact_text(content)
        elif match := _OBSERVATION_HEADER_RE.match(content):
            body = content[match.end():]
            safe_body = (
                _redact_situation_frame(body, projection.redactor, projection)
                if match.group("name") == "inspect_state" and body.startswith("<cambium-situation ")
                else projection.redact_text(body)
            )
            copied["content"] = match[0] + safe_body
        elif content.startswith("<cambium-task>\nTask: ") and content.endswith("\n</cambium-task>"):
            copied["content"] = _task_message(projection.redact_text(
                content[len("<cambium-task>\nTask: "):-len("\n</cambium-task>")]
            ))["content"]
        elif content.startswith("<cambium-loop-state>"):
            safe = projection.redactor.redact_escaped(content)
            start = safe.find("<cambium-situation ")
            end = safe.find("</cambium-situation>", start)
            if start >= 0 and end >= 0:
                end += len("</cambium-situation>")
                safe = safe[:start] + _redact_situation_frame(
                    safe[start:end], projection.redactor, projection
                ).rstrip("\n") + safe[end:]
            copied["content"] = safe
        elif content.startswith(_ROLLING_CONTEXT_OPEN) and content.endswith(_ROLLING_CONTEXT_CLOSE):
            nested = json.loads(content[len(_ROLLING_CONTEXT_OPEN):-len(_ROLLING_CONTEXT_CLOSE)])
            safe_nested = _safe_checkpoint_messages(nested, projection)
            copied["content"] = (
                _ROLLING_CONTEXT_OPEN
                + json.dumps(safe_nested, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
                + _ROLLING_CONTEXT_CLOSE
                if safe_nested != nested else content
            )
        elif content.startswith(
            ("Child task result:\n", "Child task: ", "<cambium-parent-context>\n")
        ):
            copied["content"] = _map_envelope_prose(
                projection.redactor.redact_escaped(content), projection.redact_text
            )
        else:
            copied["content"] = projection.redact_text(content)
        projected.append(_fit_checkpoint_message(copied))
    return projected


def _parse_provider_action(result: CallResult) -> tuple[CallResult, dict[str, Any]]:
    """Normalize one action once, not speculative later completion text."""
    native = _native_tool_action(result)
    if native is not None:
        return result, native
    for message in getattr(result, "assistant_messages", ()):
        try:
            action = _parse_agent_action(message["content"])
        except ValueError:
            continue
        phase = message.get("phase")
        return replace(
            result,
            content=message["content"],
            assistant_phase=phase if phase in {"commentary", "final_answer"} else None,
        ), action
    return result, _parse_agent_action(result.content)


def _native_tool_action(result: CallResult) -> dict[str, Any] | None:
    """Translate provider-native function calls to one canonical Cambium action."""

    calls = getattr(result, "tool_calls", None)
    if not calls:
        return None
    normalized: list[dict[str, Any]] = []
    for index, call in enumerate(calls):
        function = call.get("function") if isinstance(call, dict) else None
        if not isinstance(function, dict):
            raise ValueError(f"provider native tool call {index} has no function object")
        name = function.get("name")
        arguments = function.get("arguments", {})
        if not isinstance(name, str) or not name:
            raise ValueError(f"provider native tool call {index} has no function name")
        if isinstance(arguments, str):
            try:
                arguments = json.loads(arguments)
            except json.JSONDecodeError as exc:
                raise ValueError(
                    f"provider native tool call {index} arguments are invalid JSON"
                ) from exc
        if not isinstance(arguments, dict):
            raise ValueError(f"provider native tool call {index} arguments must be an object")
        normalized.append({"name": name, "arguments": arguments})

    control_calls = [call for call in normalized if call["name"] in _NATIVE_CONTROL_SCHEMAS]
    if control_calls:
        if len(normalized) != 1:
            raise ValueError("provider native control action cannot be mixed with other calls")
        control = control_calls[0]
        schema = _NATIVE_CONTROL_SCHEMAS[control["name"]]
        validation_errors = validate_tool_call(schema, control["arguments"])
        if validation_errors:
            raise ValueError(f"provider native control action {validation_errors[0]}")
        return {
            "type": "finish",
            "summary": _user_response(control["arguments"]["summary"]),
            "objective_met": control["arguments"]["objective_met"],
        }

    for index, call in enumerate(normalized):
        name = call["name"]
        if name not in _ALL_TOOL_NAMES:
            raise ValueError(f"unknown tool: {name!r}")
        schema = next(schema for schema in TOOL_SCHEMAS if schema["name"] == name)
        validation_errors = validate_tool_call(schema, call["arguments"])
        if validation_errors:
            raise ValueError(f"provider native tool call {index} {validation_errors[0]}")
    return {"type": "tool_call", "calls": _normalize_tool_calls({"calls": normalized})}


def _bind_router_provider(router: Any, result: CallResult, task_id: str) -> None:
    """Bind provider continuity when the concrete router exposes the lease port."""

    binder = getattr(router, "bind_provider", None)
    if callable(binder):
        cache_identity = getattr(router, "cache_identity", "")
        if not isinstance(cache_identity, str):
            cache_identity = ""
        binder(
            result.provider,
            result.model,
            root_task_id=task_id,
            cache_identity=cache_identity,
        )


def _bind_router_checkpoint_lineage(
    router: Any, checkpoint: ContextCheckpoint, task_id: str
) -> None:
    """Bind a validated exact checkpoint before its first provider request."""

    if checkpoint.schema != CHECKPOINT_EPOCH_SCHEMA:
        raise ContextForkError("legacy checkpoint cannot preserve provider cache lineage")
    binder = getattr(router, "bind_provider", None)
    if not callable(binder):
        return
    cache_key = checkpoint.cache_key
    provider = cache_key.provider
    if not isinstance(provider, str) or not provider:
        raise ContextForkError("exact checkpoint has no provider identity")
    if not cache_key.cache_identity and _provider_boundary_supports_cache_identity(
        cache_key.provider_boundary
    ):
        raise ContextForkError("exact checkpoint has no provider cache identity")
    try:
        binder(
            provider,
            cache_key.model,
            root_task_id=task_id,
            cache_identity=cache_key.cache_identity,
        )
    except (RuntimeError, ValueError) as exc:
        raise ContextForkError(f"exact checkpoint provider lineage unavailable: {exc}") from exc


def _router_cache_identity(router: Any) -> str:
    """Read the active provider lease identity without requiring a concrete router."""

    value = getattr(router, "cache_identity", "")
    return value if isinstance(value, str) else ""


def _canonical_action_message(
    action: dict[str, Any], projection: PersistenceProjection | None = None,
) -> dict[str, str]:
    """Persist the canonical action without copying a long final response into context."""
    persisted = dict(action)
    if persisted.get("type") == "finish" and isinstance(persisted.get("summary"), str):
        persisted["summary"] = _user_summary(persisted["summary"], projection)
    return {
        "role": "assistant",
        "content": json.dumps(persisted, separators=(",", ":")),
    }


def _final_synthesis_message() -> dict[str, str]:
    """Return the single bounded directive used at either budget edge."""
    return {"role": "user", "content": FINAL_SYNTHESIS_DIRECTIVE}


def _strip_finalization_directive(messages: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Keep the transient directive out of durable epoch messages."""
    return [message for message in messages if message.get("content") != FINAL_SYNTHESIS_DIRECTIVE]


def _phase_failure(reason: str, *, final_synthesis: bool) -> str:
    """Name a terminal synthesis failure without masking a budget failure."""
    if "token budget exceeded" in reason:
        return "token budget exceeded"
    return f"final synthesis failed: {reason}" if final_synthesis else reason


def _is_content_flagged(exc: BaseException) -> bool:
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


def _provider_call_failure_reason(exc: BaseException) -> str:
    """Keep the provider content outcome parseable in the loop result."""
    explicit_reason = getattr(exc, "reason", None)
    if isinstance(explicit_reason, str) and explicit_reason:
        return explicit_reason
    cause = exc.last_error if isinstance(exc, AllProvidersFailed) else exc
    detail = (
        f" [{cause.provider}: {cause.outcome.value}]" if isinstance(cause, ProviderError) else ""
    )
    suffix = " (content_flagged)" if _is_content_flagged(exc) else ""
    return f"provider call failed: {exc.__class__.__name__}{detail}{suffix}"


def _progress_signature(content: str | None, action: Mapping[str, Any] | None = None) -> str:
    """Return bounded state content used to decide whether an action is novel.

    Parsed actions intentionally omit the optional ``thought`` field: a model
    retrying the same failed call with a different scratchpad has not changed
    the work state.  Unparseable responses use their text, which lets normal
    conversational replies count as progress even though they are not worker
    actions.
    """
    if action is not None:
        value = json.dumps(dict(action), sort_keys=True, separators=(",", ":"))
    elif isinstance(content, str):
        value = content.strip()
    else:
        value = ""
    return _cap_utf8(value, MAX_ACTION_CONTENT_BYTES)


def _progress_tool_calls(
    tool_calls: Sequence[Mapping[str, Any]] | None,
) -> tuple[Mapping[str, Any], ...]:
    """Return the normalized read calls used to scope evidence cleanup."""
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

    def replace(match: re.Match[str]) -> str:
        value = tools if match.group(1) == "tools" else turn
        return match.group(0) if value is None else f" {match.group(1)}={value}"

    return _BRANCH_HISTORY_COUNTER_VALUE_RE.sub(replace, line)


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


def _normalize_progress_content(
    content: str,
    tool_calls: Sequence[Mapping[str, Any]] | None = None,
    *,
    inspect_state_values: tuple[str, str, str, str] | None = None,
    branch_counter_replacements: Mapping[str, tuple[int | None, int | None]] | None = None,
    preserve_branch_counters: bool = False,
) -> str:
    """Remove only worker bookkeeping from observable read results.

    The history/state tools read the same event stream that records their own
    calls.  Their counters, watermarks, and latest-read fields therefore
    change after an otherwise identical query.  Normalize those fields at the
    worker boundary while retaining rows for other tools and all substantive
    state/evidence.  The persisted transcript remains byte-for-byte intact.
    """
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

    evidence_names = _EVIDENCE_READ_TOOL_NAMES | {"git_op"}
    self_evidence_names = frozenset({"branch_history", "inspect_state"})
    lines: list[str] = []
    retained_tool_rows = 0
    saw_tool_calls_count = False
    for line in content.splitlines():
        count_match = _BRANCH_HISTORY_COUNT_RE.fullmatch(line)
        if count_match and branch_tools_query:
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
            # Duration is an event-store detail, not evidence.  Keep the
            # target reference, command, and outcome fields unchanged.
            line = re.sub(r"\s+duration_ms=[0-9]+(?=\s|$)", "", line)
        if branch_history_query and line.startswith("branch:"):
            reference_match = _BRANCH_HISTORY_BRANCH_REF_RE.match(line)
            replacement = (
                branch_counter_replacements.get(reference_match.group(1))
                if reference_match is not None and branch_counter_replacements is not None
                else None
            )
            if replacement is not None:
                line = _replace_progress_branch_counters(line, replacement)
            elif not preserve_branch_counters:
                line = _BRANCH_HISTORY_BRANCH_COUNTER_RE.sub("", line)
        if inspect_state_query:
            if line.startswith("<cambium-situation "):
                line = _SITUATION_HEADER_BOOKKEEPING_RE.sub("", line)
            scalar_match = _SITUATION_SCALAR_RE.fullmatch(line)
            if scalar_match is not None:
                indent, label, value = scalar_match.groups()
                if label == "current_tool" and inspect_state_values is not None:
                    line = f"{indent}{label}: {inspect_state_values[0]}"
                elif label == "current_tool" and value in evidence_names:
                    line = f"{indent}{label}: <worker-evidence-read>"
                elif label == "last_meaningful_delta" and inspect_state_values is not None:
                    line = f"{indent}{label}: {inspect_state_values[1]}"
                elif label == "last_meaningful_delta":
                    delta_match = re.fullmatch(r"tool\s+([^:]+):.*", value)
                    if delta_match is not None and delta_match.group(1) in evidence_names:
                        line = f"{indent}{label}: <worker-evidence-read>"
                elif label == "lifecycle" and inspect_state_values is not None:
                    line = f"{indent}{label}: {inspect_state_values[2]}"
                elif label == "last_event" and inspect_state_values is not None:
                    line = f"{indent}{label}: {inspect_state_values[3]}"
                elif label == "last_event" and value in {"unknown", "tool_event", "usage_event"}:
                    line = f"{indent}{label}: <worker-bookkeeping>"
        lines.append(line)
    if saw_tool_calls_count:
        lines.insert(0, f"tool_calls={retained_tool_rows}")
    return "\n".join(lines)


def _progress_content_hash(
    content: str,
    tool_calls: Sequence[Mapping[str, Any]] | None = None,
) -> str:
    """Hash a normalized, bounded UTF-8 result body and its full byte length."""
    content = _normalize_progress_content(content, tool_calls)
    encoded = content.encode("utf-8")
    bounded = encoded[:MAX_PROGRESS_CONTENT_BYTES]
    return hashlib.sha256(len(encoded).to_bytes(8, "big") + bounded).hexdigest()


def _exact_progress_content_hash(content: str) -> str:
    """Hash file bytes without stripping source lines that resemble tool headers."""
    encoded = content.encode("utf-8")
    bounded = encoded[:MAX_PROGRESS_CONTENT_BYTES]
    return hashlib.sha256(len(encoded).to_bytes(8, "big") + bounded).hexdigest()


class _ProgressDetector:
    """Detect repeated/empty output without treating tool use as progress."""

    __slots__ = (
        "max_no_progress_actions",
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

    def __init__(self, max_no_progress_actions: int, progress_window: int) -> None:
        if max_no_progress_actions <= 0 or progress_window <= 0:
            raise ValueError("progress detector limits must be positive")
        self.max_no_progress_actions = max_no_progress_actions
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
        branch_replacements: dict[str, tuple[int | None, int | None]] = {}
        preserve_branch_counters = branch_branches_query
        if branch_branches_query:
            rows = _progress_branch_rows(result_content)
            previous = self._branch_snapshots.get(signature)
            canonical = {key: (row[0], row[1]) for key, row in rows.items()}
            if previous is not None:
                previous_rows, previous_canonical, previous_reads = previous
                intervening_reads = self._bookkeeping_read_count - previous_reads
                changed_rows = []
                attributable = intervening_reads >= 0
                if attributable:
                    for key, row in rows.items():
                        prior = previous_rows.get(key)
                        if prior is None or row[2] != prior[2]:
                            attributable = False
                            break
                        current_tools, prior_tools = row[0], prior[0]
                        if current_tools is None or prior_tools is None:
                            if current_tools != prior_tools:
                                attributable = False
                                break
                            continue
                        delta = current_tools - prior_tools
                        if delta < 0:
                            attributable = False
                            break
                        if delta:
                            changed_rows.append((key, delta))
                    if set(previous_rows) != set(rows):
                        attributable = False
                    if sum(delta for _key, delta in changed_rows) != intervening_reads:
                        attributable = False
                    if len(changed_rows) > 1:
                        attributable = False
                if attributable:
                    branch_replacements = {
                        key: previous_canonical[key] for key, _delta in changed_rows
                    }
                    for key, _delta in changed_rows:
                        canonical[key] = previous_canonical[key]
            self._remember_branch_snapshot(signature, rows, canonical)
        inspect_values: tuple[str, str, str, str] | None = None
        if "inspect_state" in names:
            current_tool, last_delta, lifecycle, last_event, is_evidence = _progress_inspect_fields(
                result_content, _EVIDENCE_READ_TOOL_NAMES | {"git_op"}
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
        normalized = _normalize_progress_content(
            result_content,
            calls,
            inspect_state_values=inspect_values,
            branch_counter_replacements=branch_replacements,
            preserve_branch_counters=preserve_branch_counters,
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
                identities = []
                for path, body in sections:
                    window = _READ_WINDOW_RE.match(body) if (
                        "offset" in arguments or "limit" in arguments
                    ) else None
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
                    elif (
                        ("offset" in arguments or "limit" in arguments)
                        and _EMPTY_READ_WINDOW_RE.fullmatch(body)
                    ):
                        coverage = "complete"
                        content = ""
                    elif "offset" not in arguments and "limit" not in arguments:
                        complete = (
                            "... [file truncated]" not in body
                            and "... [output truncated]" not in body
                        )
                        coverage = "complete" if complete else "unresolved-full-read"
                    else:
                        coverage = {
                            "offset": arguments.get("offset"),
                            "limit": arguments.get("limit"),
                        }
                    scope = {
                        "type": "tool_call",
                        "calls": [
                            {
                                "name": "read_batch",
                                "arguments": {"path": path, "coverage": coverage},
                            }
                        ],
                    }
                    signature = _progress_signature(None, scope)
                    identities.append((signature, _exact_progress_content_hash(content)))
                return tuple(identities)

        signature = _progress_signature(None, {"type": "tool_call", "calls": [call]})
        if name == "read_batch":
            # Ambiguous delimiters cannot safely be split into per-path bodies.
            # Hash the whole output, scoped to paths rather than requested caps.
            # Actual returned window metadata remains in the output digest.
            scoped = {**call, "arguments": {
                key: value for key, value in arguments.items() if key not in {"offset", "limit"}
            }}
            signature = _progress_signature(None, {"type": "tool_call", "calls": [scoped]})
            return ((signature, _exact_progress_content_hash(result_content)),)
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
            name = call.get("name")
            arguments = call.get("arguments")
            if name in _EDIT_TOOL_NAMES and ok:
                self._invalidate_read_identities()
                prior_pairs.clear()
                seen_pairs.clear()
                staged_pairs.clear()
                novel_read = False
                repeated_evidence = False

            if _is_evidence_read_call(call):
                if ok:
                    self._branch_snapshots = dict(branch_before)
                    self._inspect_snapshots = dict(inspect_before)
                    self._bookkeeping_read_count = bookkeeping_before
                    identities = self._read_call_identities(call, result_content)
                    for pair in identities:
                        signature, _result_hash = pair
                        pair_is_new = pair not in prior_pairs and pair not in seen_pairs
                        if pair_is_new:
                            novel_read = True
                            repeated_evidence = False
                            self._repeat_warning_sent = False
                        elif not self._repeat_warning_sent:
                            repeated_evidence = True
                        if pair not in seen_pairs:
                            staged_pairs.append(pair)
                        seen_pairs.add(pair)

                    if name == "branch_history" and isinstance(arguments, Mapping):
                        if arguments.get("action") == "branches":
                            snapshot = (
                                self._branch_snapshots.get(identities[0][0])
                                if identities
                                else None
                            )
                            if snapshot is not None:
                                branch_updates[identities[0][0]] = snapshot
                    elif name == "inspect_state" and identities:
                        snapshot = self._inspect_snapshots.get(identities[0][0])
                        if snapshot is not None:
                            inspect_updates[identities[0][0]] = snapshot
                continue

            signature = _progress_signature(None, {"type": "tool_call", "calls": [call]})
            if signature not in prior_non_read and signature not in seen_non_read:
                novel_non_read = True
            if signature not in seen_non_read:
                staged_non_read.append(signature)
            seen_non_read.add(signature)

        self._branch_snapshots = branch_before
        for signature, snapshot in branch_updates.items():
            self._branch_snapshots.pop(signature, None)
            self._branch_snapshots[signature] = snapshot
        while len(self._branch_snapshots) > self._progress_history_limit:
            del self._branch_snapshots[next(iter(self._branch_snapshots))]

        self._inspect_snapshots = inspect_before
        for signature, snapshot in inspect_updates.items():
            self._inspect_snapshots.pop(signature, None)
            self._inspect_snapshots[signature] = snapshot
        while len(self._inspect_snapshots) > self._progress_history_limit:
            del self._inspect_snapshots[next(iter(self._inspect_snapshots))]

        bookkeeping_calls = sum(
            1
            for call, _ok, _content in tool_results
            if call.get("name") in {"branch_history", "inspect_state"}
        )
        self._bookkeeping_read_count = bookkeeping_before + bookkeeping_calls

        recent_pairs = list(self._recent_read_pairs)
        for pair in staged_pairs:
            if pair in recent_pairs:
                recent_pairs.remove(pair)
            recent_pairs.append(pair)
            if len(recent_pairs) > self._progress_history_limit:
                recent_pairs.pop(0)
        self._recent_read_pairs = deque(recent_pairs, maxlen=self._progress_history_limit)
        recent_non_read = list(self._recent_non_read_signatures)
        for signature in staged_non_read:
            if signature in recent_non_read:
                recent_non_read.remove(signature)
            recent_non_read.append(signature)
            if len(recent_non_read) > self._progress_history_limit:
                recent_non_read.pop(0)
        self._recent_non_read_signatures = deque(
            recent_non_read, maxlen=self._progress_history_limit
        )
        return novel_read or novel_non_read, repeated_evidence

    def observe(
        self,
        content: str | None = None,
        action: Mapping[str, Any] | None = None,
        tool_results: Sequence[tuple[Mapping[str, Any], bool, str]] | None = None,
    ) -> bool:
        """Record one assistant result and return whether the loop is stalled."""
        signature = _progress_signature(content, action)
        tool_calls: list[dict[str, Any]] = []
        if isinstance(action, Mapping) and action.get("type") == "tool_call":
            try:
                tool_calls = _normalize_tool_calls(action)
            except ValueError:
                tool_calls = []

        if tool_calls:
            novel, self.repeated_evidence = self._record_tool_results(tool_results or ())
        else:
            self.repeated_evidence = False
            novel = bool(signature) and signature not in self._recent_signatures
        self.no_progress_actions = 0 if novel else self.no_progress_actions + 1
        self._recent_signatures.append(signature)
        return (
            len(self._recent_signatures) >= self.progress_window
            and self.no_progress_actions >= self.max_no_progress_actions
        )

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
                if message.get("content") in _REPLAY_CONTROL_MESSAGES:
                    self._repeat_warning_sent = True
                continue
            if message.get("role") != "assistant":
                continue
            content = message.get("content")
            if not isinstance(content, str):
                continue
            try:
                action = _parse_agent_action(content)
            except ValueError:
                signature = _progress_signature(content)
                tool_calls: list[dict[str, Any]] = []
                action = {}
            else:
                signature = _progress_signature(None, action=action)
                try:
                    tool_calls = _normalize_tool_calls(action)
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


def _context_state_message(
    *,
    code_changed: bool,
    verified_after_change: bool,
    verification_failed: bool,
    no_progress_actions: int,
    budget_new_tokens: int,
    previous_prompt_tokens: int,
    turn: int,
    context_epoch: int = 0,
    max_tokens: int = 1,
    situation_frame: str | None = None,
) -> dict[str, str]:
    """Render one deterministic loop-status line as user-role tail data."""
    if max_tokens > 0:
        budget_remaining_pct = max(
            0, 100 - min(100, budget_new_tokens * 100 // max_tokens)
        )
        budget_status = f"{budget_remaining_pct}%"
    else:
        # max_tokens == 0 means "no token limit"; say so instead of 0%.
        budget_status = "unlimited"
    content = (
        "<cambium-loop-state>"
        f"budget={budget_status} turn={turn} epoch={context_epoch} "
        f"code_changed={str(code_changed).lower()} "
        f"verified_after_change={str(verified_after_change).lower()} "
        f"verification_failed={str(verification_failed).lower()} "
        f"no_progress={no_progress_actions} budget_new_tokens={budget_new_tokens} "
        f"previous_prompt_tokens={previous_prompt_tokens}"
    )
    if situation_frame:
        frame = situation_frame.rstrip("\n")
        content += f"\n{frame}\n"
    return {"role": "user", "content": content + "</cambium-loop-state>"}


def _situation_git_snapshot(worktree: Path) -> tuple[str | None, bool | None]:
    """Read the validated Git facts used by the worker's current projection."""
    head_rc, head, _head_error = git("rev-parse", "--verify", "HEAD^{commit}", cwd=worktree)
    status_rc, status, _status_error = git(
        "status", "--porcelain=v1", "--untracked-files=all", cwd=worktree
    )
    return (head if head_rc == 0 else None, bool(status) if status_rc == 0 else None)


def _situation_git_identity(worktree: Path) -> tuple[Path | None, str | None]:
    """Read the repository root and branch once at the worker boundary."""
    repo_rc, repository, _repo_error = git("rev-parse", "--show-toplevel", cwd=worktree)
    branch_rc, branch, _branch_error = git("symbolic-ref", "--short", "HEAD", cwd=worktree)
    return (
        Path(repository) if repo_rc == 0 and repository else None,
        branch if branch_rc == 0 and branch else None,
    )


def _append_situation_event(
    events: list[dict[str, Any]], kind: str, task_id: str, **payload: Any
) -> None:
    """Append one bounded local prefix record with deterministic sequence order."""
    events.append(
        {
            "seq": len(events) + 1,
            "kind": kind,
            "task_id": task_id,
            "payload": payload,
        }
    )


def _initial_situation_events(
    config: AgentConfig,
    worktree: Path,
    repository: Path | None,
    branch: str | None,
    tools: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Seed the worker projection with the admitted task and ready boundary."""
    events: list[dict[str, Any]] = []
    _append_situation_event(
        events,
        "task_assigned",
        config.task_id,
        session_id=os.environ.get("CAMBIUM_SESSION_ID"),
        task=config.task,
        repo=str(repository) if repository is not None else None,
        worktree=str(worktree),
        branch=branch,
        base_commit=config.base_commit,
        tools=[tool["name"] for tool in tools if isinstance(tool.get("name"), str)],
        authorized_providers=list(config.authorized_providers),
    )
    _append_situation_event(
        events,
        "ready",
        config.task_id,
        generation=config.generation,
        turn=0,
    )
    return events


def _resume_child_task_ids(messages: Sequence[Mapping[str, Any]]) -> list[str]:
    """Recover proposed child identities from the immutable delegate actions.

    The supervisor owns admission; these transcript-derived identities only
    seed checkpoint bookkeeping and never attribute resume results.
    """
    child_ids: list[str] = []
    for message in messages:
        if message.get("role") != "assistant" or not isinstance(message.get("content"), str):
            continue
        try:
            action = _parse_agent_action(message["content"])
            calls = _normalize_tool_calls(action) if action.get("type") == "tool_call" else []
        except ValueError:
            continue
        for call in calls:
            if call["name"] != "delegate":
                continue
            child_task_id = call["arguments"].get("child_task_id")
            if isinstance(child_task_id, str) and child_task_id:
                child_ids.append(child_task_id)
    return child_ids


def _append_resume_situation_events(
    events: list[dict[str, Any]],
    config: AgentConfig,
    child_results: Sequence[Mapping[str, Any]],
    admitted_child_task_ids: Sequence[str],
) -> None:
    """Project bounded resume results into the local child-state event prefix.

    The supervisor owns admission identity: ``admitted_child_task_ids``
    arrives in the resume payload parallel to ``child_results``, and each
    result is attributed to the admitted child at the same index. A result
    beyond the admitted ids is a producer bug and fails loudly instead of
    inventing a fallback identity.
    """
    child_ids = list(admitted_child_task_ids)
    if len(child_ids) < len(child_results):
        raise ContextForkError("resume child results exceed admitted child ids")
    for index, child_result in enumerate(child_results):
        child_id = child_ids[index]
        _append_situation_event(
            events,
            "child_admitted",
            config.task_id,
            parent_task_id=config.task_id,
            child_task_id=child_id,
            child_kind="resumed",
        )
        _append_situation_event(
            events,
            "child_result",
            child_id,
            **{
                **dict(child_result),
                "parent_task_id": config.task_id,
            },
        )


def _worker_situation_state(
    *,
    config: AgentConfig,
    worktree: Path,
    repository: Path | None,
    branch: str | None,
    tools: Sequence[Mapping[str, Any]],
    events: list[dict[str, Any]],
    model: str,
    last_provider: str | None,
    turn: int,
    epoch_count: int,
    current_epoch_checkpoint: ContextCheckpoint | None,
    base_messages: tuple[dict[str, Any], ...] | None,
    context_continuation: Sequence[Mapping[str, Any]],
    wall_deadline: float,
) -> BranchState:
    """Project the latest local event prefix plus the validated Git snapshot."""
    state = inspect_state(events)
    if config.resume is not None:
        # Snapshots are supervisor-correlated child facts, not new calls or
        # charges against this parent's usage/budget. Replacing is idempotent.
        child_usage = dict(
            zip(config.resume["child_ids"], config.resume["child_usage"], strict=True)
        )
        state = replace(
            state,
            children=tuple(
                replace(child, usage=Usage.from_dict(child_usage[child.branch_id]))
                if child_usage.get(child.branch_id) is not None
                else child
                for child in state.children
            ),
        )
    head, dirty = _situation_git_snapshot(worktree)
    checkpoint_ref = (
        current_epoch_checkpoint.checkpoint_ref if current_epoch_checkpoint is not None else None
    )
    lineage = "exact" if current_epoch_checkpoint is not None else state.context.lineage
    tool_names = tuple(
        tool["name"] for tool in tools if isinstance(tool.get("name"), str) and tool["name"]
    )
    provider_lease = (
        f"{last_provider}/{model}" if last_provider is not None else state.resources.provider_lease
    )
    anchors = list(state.anchors)
    if head is not None:
        anchors.append(f"commit:{head}")
    if current_epoch_checkpoint is not None:
        anchors.append(f"checkpoint:{config.task_id}:{epoch_count}")
    anchors = list(dict.fromkeys(anchors))
    summary_segment_count: int | None = None
    raw_tail = list(context_continuation)
    if base_messages is not None:
        summary_trunk, checkpoint_raw_tail = partition_summary_trunk(base_messages)
        summary_segment_count = len(summary_trunk) - 2
        raw_tail = [*checkpoint_raw_tail, *raw_tail]
    context = replace(
        state.context,
        epoch=epoch_count,
        checkpoint_ref=checkpoint_ref,
        lineage=lineage,
        summary_segments=summary_segment_count,
        raw_tail_messages=len(raw_tail),
        raw_tail_bytes=_canonical_message_list_bytes(raw_tail),
    )
    authority = replace(
        state.authority,
        repo=str(repository) if repository is not None else state.authority.repo,
        worktree=str(worktree),
        branch=branch or state.authority.branch,
        tools=tool_names,
        authorized_providers=config.authorized_providers,
    )
    artifacts = replace(
        state.artifacts,
        base_head=config.base_commit or state.artifacts.base_head,
        worktree_head=head if head is not None else state.artifacts.worktree_head,
        accepted_integration_head=(config.base_commit or state.artifacts.accepted_integration_head),
        dirty=dirty if dirty is not None else state.artifacts.dirty,
    )
    resources = replace(
        state.resources,
        remaining_turns=(
            max(0, config.max_turns - turn + 1) if config.max_turns > 0 else None
        ),
        remaining_wall_s=max(0.0, wall_deadline - time.monotonic()),
        provider=last_provider or state.resources.provider,
        model=model,
        provider_lease=provider_lease,
    )
    return replace(
        state,
        identity=replace(
            state.identity,
            session_id=os.environ.get("CAMBIUM_SESSION_ID") or state.identity.session_id,
            branch_id=config.task_id,
            generation=config.generation,
            lifecycle=state.lifecycle,
            turn=turn,
        ),
        mission=replace(state.mission, objective=config.task),
        authority=authority,
        context=context,
        artifacts=artifacts,
        resources=resources,
        anchors=tuple(anchors),
    )


def _situation_message(state: BranchState) -> dict[str, str]:
    return {"role": "user", "content": render_situation_frame(state, SITUATION_FRAME_LIMITS)}


def _situation_frame_provenance(state: BranchState, frame: str) -> dict[str, Any]:
    """Return bounded identity facts for the frame delivered to the provider."""
    frame = frame.rstrip("\n")
    lines = frame.splitlines()
    payload_lines = lines[1:-1] if len(lines) >= 2 else []
    truncated_sections = [
        section
        for section in SECTION_ORDER
        if any(line.startswith(f"  [truncated {section};") for line in payload_lines)
    ]
    return {
        "situation_frame_version": SITUATION_PROJECTION_VERSION,
        "situation_frame_source_watermark": state.source_watermark,
        "situation_frame_sha256": _sha256_hex("\n".join(payload_lines).encode("utf-8")),
        "situation_frame_bytes": len(frame.encode("utf-8")),
        "situation_frame_truncated_sections": truncated_sections,
    }


def _record_situation_usage(
    events: list[dict[str, Any]],
    config: AgentConfig,
    result: Any,
    turn: int,
    situation_provenance: Mapping[str, Any] | None = None,
) -> None:
    usage = result.usage if isinstance(result.usage, Mapping) else {}
    _append_situation_event(
        events,
        "usage_event",
        config.task_id,
        turn=turn,
        provider=result.provider,
        model=result.model,
        usage=dict(usage),
        estimated_cost_usd=max(0.0, float(result.estimated_cost_usd)),
        latency_s=max(0.0, float(result.latency_s)),
        provider_cache_hit=result.provider_cache_hit,
        call_kind="agent",
        **(dict(situation_provenance) if situation_provenance is not None else {}),
    )


def _record_situation_tool(
    events: list[dict[str, Any]],
    config: AgentConfig,
    name: str,
    result: ToolResult,
    turn: int,
    batch_index: int = 0,
) -> None:
    _append_situation_event(
        events,
        "tool_event",
        config.task_id,
        tool=name,
        turn=turn,
        batch_index=batch_index,
        ok=result.ok,
        duration_ms=result.duration_ms,
    )


def _safe_cmd(name: str, args: dict[str, Any], projection: PersistenceProjection) -> str:
    """Redact the full public command before bounding its observer projection."""
    if name != "run_shell":
        return ""
    cmd = args.get("cmd")
    if isinstance(cmd, list):
        raw = " ".join(str(token) for token in cmd)
        return _cap_utf8(projection.redact_text(raw), MAX_CMD_BYTES)
    if isinstance(cmd, str):
        return _cap_utf8(projection.redact_text(cmd), MAX_CMD_BYTES)
    return ""


async def _emit_tool_event(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    name: str,
    args: dict[str, Any],
    turn: int,
    tool_result: ToolResult,
    batch_index: int = 0,
) -> None:
    message: dict[str, Any] = {
        "type": "tool_event",
        "task_id": config.task_id,
        "generation": config.generation,
        "tool": name,
        "cmd": _safe_cmd(
            name, args, _persistence(config)
        ),
        "turn": turn,
        "batch_index": batch_index,
        "ok": bool(tool_result.ok),
        "duration_ms": int(tool_result.duration_ms),
    }
    if (
        tool_result.output_ref is not None
        and tool_result.output_sha256 is not None
        and tool_result.output_bytes is not None
    ):
        message.update(
            output_ref=tool_result.output_ref,
            output_sha256=tool_result.output_sha256,
            output_bytes=tool_result.output_bytes,
        )
    await send(writer, message)


def _tool_lifecycle_identity(
    config: AgentConfig,
    name: str,
    turn: int,
    batch_index: int,
) -> tuple[str, str]:
    """Return opaque batch/tool ids for one effectful invocation.

    The identity includes only protocol coordinates, never command or
    argument data.  Repeating the same call in a later turn therefore gets a
    distinct id while a generation restart can still recognise a persisted
    lifecycle row by its stable coordinates.
    """
    batch_identity = {
        "task_id": config.task_id,
        "generation": config.generation,
        "turn": turn,
    }
    batch_id = hashlib.sha256(
        json.dumps(batch_identity, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    tool_identity = {
        **batch_identity,
        "batch_index": batch_index,
        "tool": name,
    }
    tool_id = hashlib.sha256(
        json.dumps(tool_identity, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    return batch_id, tool_id


async def _await_tool_lifecycle_ack(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    name: str,
    turn: int,
    batch_index: int,
    batch_size: int,
    phase: str,
    ack_waiters: dict[tuple[str, str], asyncio.Future[dict[str, Any]]],
    tool_result: ToolResult | None = None,
) -> tuple[str, str]:
    """Durably gate one effectful call on its supervisor lifecycle row."""
    if phase not in {"started", "finished"}:
        raise ValueError("invalid tool lifecycle phase")
    batch_id, tool_id = _tool_lifecycle_identity(config, name, turn, batch_index)
    loop = asyncio.get_running_loop()
    key = (phase, tool_id)
    if key in ack_waiters:
        raise RuntimeError("duplicate tool lifecycle identity")
    waiter = loop.create_future()
    ack_waiters[key] = waiter
    message: dict[str, Any] = {
        "type": f"tool_{phase}",
        "task_id": config.task_id,
        "generation": config.generation,
        "tool_id": tool_id,
        "batch_id": batch_id,
        "tool": name,
        "turn": turn,
        "batch_index": batch_index,
        "batch_size": batch_size,
    }
    if phase == "finished":
        # Result metadata is bounded and contains no command, arguments, or
        # tool output.  Output remains on the existing tool_event path.
        message["ok"] = bool(tool_result.ok) if tool_result is not None else False
        message["duration_ms"] = (
            max(0, int(tool_result.duration_ms)) if tool_result is not None else 0
        )
    await send(writer, message)
    try:
        ack = await waiter
    finally:
        ack_waiters.pop(key, None)
    if ack.get("ok") is not True:
        raise RuntimeError(f"tool lifecycle {phase} was not durably acknowledged")
    return batch_id, tool_id


async def _run_tool_with_lifecycle(
    name: str,
    arguments: dict[str, Any],
    ctx: ToolContext,
    *,
    writer: asyncio.StreamWriter | None,
    config: AgentConfig,
    turn: int,
    batch_index: int,
    batch_size: int,
    ack_waiters: dict[tuple[str, str], asyncio.Future[dict[str, Any]]] | None,
) -> ToolResult:
    """Run one tool and bracket effectful calls with durable lifecycle rows."""
    if name not in _EFFECTFUL_TOOL_NAMES:
        return await run_tool(name, arguments, ctx)
    if writer is None or ack_waiters is None:
        # Direct unit callers do not have a supervisor transport.  Keep their
        # existing execution seam; real worker runs always supply both.
        return await run_tool(name, arguments, ctx)
    await _await_tool_lifecycle_ack(
        writer,
        config,
        name,
        turn,
        batch_index,
        batch_size,
        "started",
        ack_waiters,
    )
    if ctx.hard_deadline is not None and time.monotonic() >= ctx.hard_deadline:
        return ToolResult(ok=False, error="tool not started: task hard wall deadline exceeded")
    try:
        tool_result = await run_tool(name, arguments, ctx)
    except asyncio.CancelledError:
        raise
    except GenerationFenceError:
        raise
    except Exception as exc:
        tool_result = ToolResult(ok=False, error=f"{name} failed: {exc}")
    return tool_result


async def _finish_tool_lifecycle(
    writer: asyncio.StreamWriter | None,
    config: AgentConfig,
    name: str,
    turn: int,
    batch_index: int,
    batch_size: int,
    tool_result: ToolResult,
    ack_waiters: dict[tuple[str, str], asyncio.Future[dict[str, Any]]] | None,
) -> None:
    """Persist the terminal lifecycle row after the existing tool event."""
    if name not in _EFFECTFUL_TOOL_NAMES or writer is None or ack_waiters is None:
        return
    # The supervisor handles stdout frames in order. Callers invoke this only
    # after `_emit_tool_event`, so large-output artifacts remain ahead of the
    # critical finished row and the following checkpoint.
    await _await_tool_lifecycle_ack(
        writer,
        config,
        name,
        turn,
        batch_index,
        batch_size,
        "finished",
        ack_waiters,
        tool_result,
    )


def _emit_tool_output_delta(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    name: str,
    turn: int,
    stream_name: str,
    delta: str,
) -> None:
    """Forward one already-bounded process-output tail to the supervisor."""
    write_message(
        writer,
        {
            "type": "tool_output_delta",
            "task_id": config.task_id,
            "generation": config.generation,
            "tool": name,
            "turn": turn,
            "stream": stream_name,
            "delta": delta,
            "monotonic_ms": _monotonic_ms(),
        },
    )


def _tool_progress_callback(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    name: str,
    turn: int,
) -> Callable[[str, str], Any]:
    """Throttle process tails to at most ten wire updates per second.

    Delivery must never block or fail the tool: the callback is synchronous
    and only writes to the transport buffer (no ``drain``). Tails arriving
    inside the throttle window go into a bounded pending slot per stream
    (drop-oldest); the agent loop flushes that pending tail before the
    tool's completion event, so the newest content is always the last
    emitted delta and history never shows a cross-tool mixture.
    """
    last_emit = float("-inf")
    pending: dict[str, str] = {}

    def _progress(stream_name: str, delta: str) -> None:
        nonlocal last_emit
        now = time.monotonic()
        if now - last_emit < TOOL_OUTPUT_DELTA_INTERVAL_S:
            pending[stream_name] = delta
            return
        last_emit = now
        stale = pending.pop(stream_name, None)
        if stale is not None:
            # The held tail is older than this delta: emit it first so the
            # last emitted delta is always the newest content.
            _emit_tool_output_delta(writer, config, name, turn, stream_name, stale)
        _emit_tool_output_delta(writer, config, name, turn, stream_name, delta)

    async def flush() -> None:
        for stream_name in list(pending):
            delta = pending.pop(stream_name)
            _emit_tool_output_delta(writer, config, name, turn, stream_name, delta)

    _progress.flush = flush  # type: ignore[attr-defined]
    return _progress


def _canonical_message_list_bytes(messages: Sequence[Mapping[str, Any]]) -> int:
    """Return the byte size of one canonical message-list projection."""
    if not messages:
        return 0
    try:
        return len(_canonical_json_bytes(list(messages)))
    except (RecursionError, TypeError, UnicodeEncodeError, ValueError):
        return 0


def _prompt_context_usage_fields(prompt: Mapping[str, Any], *, call_kind: str) -> dict[str, Any]:
    """Describe the active prompt shape without exposing prompt content.

    Byte counts use the exact canonical request representation Cambium handed
    to the provider. Token counts remain provider-owned in ``usage``; the UI
    labels byte-derived token estimates as approximate.
    """

    messages = prompt.get("messages")
    if not isinstance(messages, list) or not all(
        isinstance(message, Mapping) for message in messages
    ):
        return {"call_kind": call_kind}
    active_bytes = _canonical_message_list_bytes(messages)
    try:
        trunk, raw_tail = partition_summary_trunk(messages)
    except SummaryTrunkError:
        trunk = list(messages[:2])
        raw_tail = list(messages[2:])
    trunk_bytes = _canonical_message_list_bytes(trunk)
    raw_tail_bytes = _canonical_message_list_bytes(raw_tail)
    summary_segments = max(0, len(trunk) - 2)
    return {
        "call_kind": call_kind,
        "active_context_bytes": active_bytes,
        "active_context_messages": len(messages),
        "summary_trunk_bytes": trunk_bytes,
        "summary_segments": summary_segments,
        "raw_tail_bytes": raw_tail_bytes,
    }


def _success_usage_event(
    result: CallResult,
    turn: int,
    *,
    prompt: Mapping[str, Any] | None = None,
    call_kind: str = "agent",
    situation_provenance: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """One redacted durable usage event for a completed router call.

    Fields the provider did not report are omitted; a missing field never
    breaks the event or the session (implementation plan step 3).
    """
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
        **_prompt_context_usage_fields(prompt or {}, call_kind=call_kind),
    }
    fell_back_from = getattr(result, "fell_back_from", None)
    if isinstance(fell_back_from, str) and fell_back_from:
        event["fell_back_from"] = fell_back_from
    if situation_provenance is not None:
        event.update(dict(situation_provenance))
    usage = _usage_counts(result.usage)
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


def _failure_usage_event(
    exc: BaseException,
    *,
    turn: int,
    model: str | None,
    router: Diffundo,
    prompt: dict[str, Any],
    call_kind: str = "agent",
    situation_provenance: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """One redacted durable usage event for a failed router call.

    Carries the terminal failure's provider evidence and the redacted failure
    reason; fields that are unavailable are omitted, never an error.
    """
    event: dict[str, Any] = {
        "turn": turn,
        **_prompt_context_usage_fields(prompt, call_kind=call_kind),
    }
    if situation_provenance is not None:
        event.update(dict(situation_provenance))
    if isinstance(model, str) and model:
        event["model"] = model
    explicit_reason = getattr(exc, "reason", None)
    failure_reason = (
        explicit_reason
        if isinstance(explicit_reason, str) and explicit_reason
        else exc.__class__.__name__
    )
    provider: str | None = None
    retry_after_s: float | None = None
    request_rate_status: str | None = None
    account_quota_owner: str | None = None
    error: ProviderError | None = None
    if isinstance(exc, ProviderError):
        error = exc
    elif isinstance(exc, AllProvidersFailed) and isinstance(exc.last_error, ProviderError):
        error = exc.last_error
    if error is not None:
        provider = error.provider
        retry_after_s = error.retry_after_s
        request_rate_status = error.request_rate_status
        account_quota_owner = error.account_quota_owner
        if not (isinstance(explicit_reason, str) and explicit_reason):
            failure_reason = f"{error.outcome.value}: {error.message}"
    if provider is not None:
        event["provider"] = provider
        try:
            declared_model = router.declared_model(provider)
        except Exception:
            declared_model = ""
        if declared_model:
            event["model"] = declared_model
        if request_rate_status is None:
            try:
                request_rate_status = router.status(provider).value
            except Exception:
                request_rate_status = None
    if retry_after_s is not None:
        event["retry_after_s"] = max(0.0, float(retry_after_s))
    if request_rate_status is not None:
        event["request_rate_status"] = request_rate_status
    if account_quota_owner is not None:
        event["account_quota_owner"] = account_quota_owner
    prefix_bytes = prompt_prefix_bytes(prompt)
    if prefix_bytes is not None:
        event["prompt_prefix_bytes"] = prefix_bytes
    event["failure_reason"] = _cap_utf8(failure_reason, 512)
    return event


def _attempt_failure_usage_events(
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
        _failure_usage_event(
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


async def _emit_usage_event(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    event: dict[str, Any],
    *,
    epoch: int | None = None,
    fork_of: str | None = None,
) -> None:
    payload: dict[str, Any] = {
        "type": "usage_event",
        "task_id": config.task_id,
        "generation": config.generation,
        **event,
    }
    if epoch is not None:
        payload["epoch"] = epoch
    if fork_of is not None:
        payload["fork_of"] = fork_of
    failure_reason = payload.get("failure_reason")
    if isinstance(failure_reason, str):
        payload["failure_reason"] = (
            config.redactor or _checkpoint_redactor(config.provider_env_keys)
        ).redact_escaped(failure_reason)
    await send(writer, payload)


def _write_checkpoint_file(
    config: AgentConfig,
    turn: int,
    transcript: list[dict[str, Any]],
    usage: dict[str, int],
    commits_so_far: list[str],
    *,
    compaction_deferred: bool = False,
    consecutive_compaction_deferrals: int = 0,
    suspension_reason: str | None = None,
    code_changed: bool = False,
    no_progress_actions: int,
    budget_new_tokens: int | None = None,
    previous_prompt_tokens: int | None = None,
    previous_usage_source: tuple[str, str] | None = None,
) -> Path | None:
    if config.checkpoint_root is None:
        return None
    if (
        isinstance(no_progress_actions, bool)
        or not isinstance(no_progress_actions, int)
        or no_progress_actions < 0
    ):
        raise ValueError("invalid no-progress action count")
    if (
        isinstance(consecutive_compaction_deferrals, bool)
        or not isinstance(consecutive_compaction_deferrals, int)
        or consecutive_compaction_deferrals < 0
        or consecutive_compaction_deferrals > MAX_CONSECUTIVE_COMPACTION_DEFERRALS
    ):
        raise ValueError("invalid consecutive compaction deferral count")
    if (budget_new_tokens is None) != (previous_prompt_tokens is None):
        raise ValueError("incomplete token budget state")
    if budget_new_tokens is not None and any(
        isinstance(value, bool) or not isinstance(value, int) or value < 0
        for value in (budget_new_tokens, previous_prompt_tokens)
    ):
        raise ValueError("invalid token budget state")
    if previous_usage_source is not None and (
        len(previous_usage_source) != 2
        or any(not isinstance(value, str) or not value for value in previous_usage_source)
    ):
        raise ValueError("invalid token usage source")
    budget_window = (
        _budget_window_descriptor(config.budget_window, "config")
        if config.budget_window is not None
        else None
    )
    if suspension_reason is not None and (
        not isinstance(suspension_reason, str)
        or suspension_reason not in ("compaction", "token_budget", "turn_limit", "wall_clock")
        or (suspension_reason == "compaction" and not compaction_deferred)
    ):
        raise ValueError("invalid checkpoint suspension reason")
    if (
        compaction_deferred
        and consecutive_compaction_deferrals == 0
        and suspension_reason not in ("token_budget", "turn_limit")
    ):
        consecutive_compaction_deferrals = 1
    redactor = config.redactor or _checkpoint_redactor(config.provider_env_keys)
    directory = config.checkpoint_root / _safe_task_id(config.task_id)
    path = directory / f"turn-{turn:03d}.json"
    safe_transcript = _safe_checkpoint_messages(
        _strip_finalization_directive(transcript),
        _persistence(config),
    )
    payload: dict[str, Any] = {
        "schema": CHECKPOINT_SCHEMA,
        "task_id": config.task_id,
        "task": _persistence(config).redact_text(config.task),
        "generation": config.generation,
        "turn": turn,
        "transcript": safe_transcript,
        "usage": usage,
        "commits_so_far": commits_so_far,
        "workspace_hash": _workspace_hash(config.worktree),
        "compaction_deferred": compaction_deferred,
        "consecutive_compaction_deferrals": consecutive_compaction_deferrals,
        "code_changed": code_changed,
        "no_progress_actions": no_progress_actions,
    }
    if (
        budget_window is not None
        and budget_new_tokens is not None
        and previous_prompt_tokens is not None
    ):
        payload["budget_window"] = {
            **budget_window,
            "new_tokens": budget_new_tokens,
            "previous_prompt_tokens": previous_prompt_tokens,
            "usage_source": (
                list(previous_usage_source) if previous_usage_source is not None else None
            ),
        }
    if suspension_reason is not None:
        payload["suspension_reason"] = suspension_reason
    # Messages already passed the provenance-aware projection above. Redact
    # checkpoint metadata separately so replay controls stay byte-identical.
    safe_transcript = payload.pop("transcript")
    payload = cast(dict[str, Any], redactor.redact_mapping(payload))
    payload["transcript"] = safe_transcript
    payload["transcript"] = [_fit_checkpoint_message(message) for message in payload["transcript"]]
    content = json.dumps(payload, sort_keys=True, indent=2)
    if len(content.encode("utf-8")) > MAX_LINE_BYTES * 4:
        raise ContextForkError("checkpoint exceeds the size cap")
    _atomic_json_write(path, content)
    return path


async def _emit_checkpoint(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    turn: int,
    state_ref: Path,
    commits_so_far: list[str],
) -> None:
    await send(
        writer,
        {
            "type": "checkpoint",
            "task_id": config.task_id,
            "generation": config.generation,
            "turn": turn,
            "state_ref": str(state_ref),
            "commits_so_far": commits_so_far,
        },
    )


async def _persist_checkpoint(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    turn: int,
    transcript: list[dict[str, Any]],
    usage: dict[str, int],
    commits_so_far: list[str],
    *,
    compaction_deferred: bool = False,
    consecutive_compaction_deferrals: int = 0,
    suspension_reason: str | None = None,
    code_changed: bool = False,
    no_progress_actions: int,
    budget_new_tokens: int,
    previous_prompt_tokens: int,
    previous_usage_source: tuple[str, str] | None,
) -> Path | None:
    path = await asyncio.to_thread(
        _write_checkpoint_file,
        config,
        turn,
        transcript,
        usage,
        commits_so_far,
        compaction_deferred=compaction_deferred,
        consecutive_compaction_deferrals=consecutive_compaction_deferrals,
        suspension_reason=suspension_reason,
        code_changed=code_changed,
        no_progress_actions=no_progress_actions,
        budget_new_tokens=budget_new_tokens,
        previous_prompt_tokens=previous_prompt_tokens,
        previous_usage_source=previous_usage_source,
    )
    if path is not None:
        await _emit_checkpoint(writer, config, turn, path, commits_so_far)
    return path


def _sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _messages_sha256(messages: list[dict[str, Any]]) -> str:
    return _sha256_hex(_canonical_json_bytes(messages))


def _default_provider_boundary(
    config: AgentConfig,
    provider: str | None,
    model: str,
    protocol: str,
    reasoning_effort: str | None,
) -> dict[str, Any]:
    """Build a conservative boundary for in-process/test routers."""
    return {
        "provider": provider or "unknown-provider",
        "endpoint": "unknown-endpoint",
        "authmode": "unknown-auth",
        "api_key_env": "",
        "provider_env_keys": list(config.provider_env_keys),
        "authorized_providers": (
            list(config.authorized_providers) if config.authorized_providers_explicit else None
        ),
        "authorized_providers_explicit": config.authorized_providers_explicit,
        "protocol": protocol or "unknown-protocol",
        "model": model,
        "tier": "unknown-tier",
        "reasoning_effort": reasoning_effort,
        "provider_config_path": "unknown-provider-config",
    }


def _provider_boundary(
    config: AgentConfig,
    provider: Any,
    *,
    provider_config_path: Path,
) -> dict[str, Any]:
    """Describe the exact provider boundary without carrying credentials."""
    auth = getattr(provider, "auth", None)
    protocol = getattr(provider, "protocol", None)
    tier = getattr(provider, "tier", None)
    auth_value = getattr(auth, "value", auth)
    protocol_value = getattr(protocol, "value", protocol)
    tier_value = getattr(tier, "value", tier)
    endpoint = getattr(provider, "base_url", None)
    api_key_env = getattr(provider, "api_key_env", None)
    model = getattr(provider, "model", None)
    name = getattr(provider, "name", None)
    boundary = {
        "provider": name,
        "endpoint": endpoint or "codex-profile",
        "authmode": auth_value,
        "api_key_env": api_key_env or "",
        "provider_env_keys": list(config.provider_env_keys),
        "authorized_providers": (
            list(config.authorized_providers) if config.authorized_providers_explicit else None
        ),
        "authorized_providers_explicit": config.authorized_providers_explicit,
        "protocol": protocol_value,
        "model": model,
        "tier": tier_value,
        "reasoning_effort": getattr(provider, "reasoning_effort", None),
        "provider_config_path": str(provider_config_path),
    }
    return _validate_provider_boundary(boundary)


def _context_message(value: Any, location: str) -> dict[str, Any]:
    if not isinstance(value, dict) or set(value) not in (
        {"role", "content"},
        {"role", "content", "phase"},
    ):
        raise ContextForkError(f"checkpoint {location} must have role/content and optional phase")
    role = value.get("role")
    content = value.get("content")
    if role not in {"system", "user", "assistant", "tool"}:
        raise ContextForkError(f"checkpoint {location}.role is invalid")
    if not isinstance(content, str):
        raise ContextForkError(f"checkpoint {location}.content must be a string")
    # _tool_observation retains MAX_OBSERVATION_BYTES source bytes and appends
    # this marker. Accept the exact shape our live loop writes, without
    # widening the cap for other messages or altering model-visible bytes.
    cap = MAX_OBSERVATION_BYTES
    if _OBSERVATION_HEADER_RE.match(content) and content.endswith("\n... [truncated]"):
        cap += len(b"\n... [truncated]")
    if len(content.encode("utf-8")) > cap:
        raise ContextForkError(f"checkpoint {location}.content exceeds the field cap")
    if "phase" in value and (
        role != "assistant" or value["phase"] not in {"commentary", "final_answer"}
    ):
        raise ContextForkError(f"checkpoint {location}.phase is invalid")
    return dict(value)


def _ensure_private_directory(path: Path) -> None:
    """Create a directory tree without following a symlink component."""
    if not path.is_absolute():
        path = path.absolute()
    current = Path(path.anchor)
    for component in path.parts[1:]:
        current /= component
        try:
            info = current.lstat()
        except FileNotFoundError:
            try:
                current.mkdir(mode=0o700)
            except FileExistsError:
                info = current.lstat()
            else:
                continue
        if stat.S_ISLNK(info.st_mode):
            raise ContextForkError(f"checkpoint directory is a symlink: {current}")
        if not stat.S_ISDIR(info.st_mode):
            raise ContextForkError(f"checkpoint directory is not a directory: {current}")


def _fsync_directory(path: Path) -> None:
    try:
        descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    except OSError as exc:
        raise ContextForkError("checkpoint directory fsync failed") from exc
    try:
        os.fsync(descriptor)
    except OSError as exc:
        raise ContextForkError("checkpoint directory fsync failed") from exc
    finally:
        os.close(descriptor)


def _create_epoch_checkpoint(path: Path, content: str) -> None:
    """Publish one private checkpoint with an exclusive create operation."""
    encoded = content.encode("utf-8")
    _ensure_private_directory(path.parent)
    try:
        info = path.lstat()
    except FileNotFoundError:
        info = None
    if info is not None:
        if stat.S_ISLNK(info.st_mode):
            raise ContextForkError("checkpoint path is a symlink")
        if not stat.S_ISREG(info.st_mode):
            raise ContextForkError("checkpoint path is not a regular file")
        raise ContextForkError("checkpoint path collision")
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    try:
        descriptor = os.open(path, flags, 0o600)
    except FileExistsError as exc:
        raise ContextForkError("checkpoint path collision") from exc
    try:
        view = memoryview(encoded)
        while view:
            written = os.write(descriptor, view)
            if written <= 0:
                raise OSError("checkpoint write made no progress")
            view = view[written:]
        os.fchmod(descriptor, 0o600)
        os.fsync(descriptor)
    except OSError as exc:
        raise ContextForkError("checkpoint file write failed") from exc
    finally:
        os.close(descriptor)
    _fsync_directory(path.parent)


def _write_cast_rollover_manifest(
    config: AgentConfig,
    k0: SummaryEntry,
    source_entries: Sequence[SummaryEntry],
) -> Path | None:
    """Durably retain the exact source projection before publishing K0.

    K0 is a materialized read view, not the authority. The manifest is written
    first with exclusive-create semantics so a crash cannot publish a compacted
    checkpoint whose source projection never became durable.
    """
    if config.checkpoint_root is None:
        return None
    raw: dict[str, Any] = {
        "schema": "cambium.cast-rollover.v1",
        "task_id": config.task_id,
        "generation": config.generation,
        "source_sha256": k0.source_sha256,
        "through_turn": k0.through_turn,
        "entries": [entry_mapping(entry) for entry in source_entries],
        "redacted": False,
    }
    redactor = config.redactor or _checkpoint_redactor(config.provider_env_keys)
    projected = {**raw, "entries": [
        entry_mapping(project_summary_entry(entry, _persistence(config)))
        for entry in source_entries
    ]}
    payload = cast(dict[str, Any], redactor.redact_mapping(projected))
    payload["redacted"] = payload != raw
    content = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )
    content_digest = _sha256_hex(content.encode("utf-8"))[:16]
    safe_task = _safe_task_id(config.task_id)
    path = (
        config.checkpoint_root
        / safe_task
        / "rollovers"
        / (f"k0-{k0.through_turn:06d}-{k0.source_sha256[:16]}-{content_digest}.json")
    )
    try:
        _create_epoch_checkpoint(path, content)
    except ContextForkError:
        try:
            info = path.lstat()
            existing = path.read_text(encoding="utf-8")
        except (FileNotFoundError, OSError, UnicodeDecodeError):
            raise
        if stat.S_ISREG(info.st_mode) and not stat.S_ISLNK(info.st_mode) and existing == content:
            return path
        raise
    return path


def _write_epoch_checkpoint(
    config: AgentConfig,
    *,
    turn: int,
    epoch: int,
    messages: list[dict[str, Any]] | None = None,
    provider_messages: list[dict[str, Any]] | None = None,
    continuation_suffix: list[dict[str, Any]] | None = None,
    admitted_child_task_ids: Sequence[str] | None = None,
    provider: str | None,
    model: str,
    tools_sha256: str,
    cache_identity: str = "",
    provider_compat: Mapping[str, tuple[str, str | None]] | None = None,
    provider_boundary: Mapping[str, Any] | None = None,
    code_changed: bool = False,
    verified_after_change: bool = False,
    verification_failed: bool = False,
    no_progress_actions: int = 0,
    budget_new_tokens: int = 0,
    previous_prompt_tokens: int = 0,
    cumulative_usage: Mapping[str, int] | None = None,
    wall_deadline: float | None = None,
    created_at: float | None = None,
    inherited_redacted: bool = False,
) -> ContextCheckpoint | None:
    """Write one immutable content-addressed epoch checkpoint (plan §5.2-5.3).

    The checkpoint holds the exact provider-sent messages separately from the
    response continuation. The content address hashes the canonical
    pre-redaction serialization, and a retry may only find identical bytes at
    the same path. Returns ``None`` when no checkpoint root is configured
    (suspend is then impossible and the loop continues).
    """
    if config.checkpoint_root is None:
        return None
    if provider_messages is None:
        provider_messages = messages if messages is not None else []
    if continuation_suffix is None:
        continuation_suffix = []
    provider_messages = [
        _context_message(message, f"provider_messages[{index}]")
        for index, message in enumerate(provider_messages)
    ]
    continuation_suffix = [
        _context_message(message, f"continuation_suffix[{index}]")
        for index, message in enumerate(continuation_suffix)
    ]
    if not provider_messages or provider_messages[0]["role"] != "system":
        raise ContextForkError("checkpoint provider_messages must start with system")
    if isinstance(turn, bool) or not isinstance(turn, int) or turn <= 0:
        raise ContextForkError("checkpoint turn must be positive")
    if isinstance(epoch, bool) or not isinstance(epoch, int) or epoch <= 0:
        raise ContextForkError("checkpoint epoch must be positive")
    for name, value in (
        ("budget_new_tokens", budget_new_tokens),
        ("previous_prompt_tokens", previous_prompt_tokens),
        ("no_progress_actions", no_progress_actions),
    ):
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ContextForkError(f"checkpoint {name} must be a non-negative integer")
    if cumulative_usage is None:
        cumulative_usage = {}
    if not isinstance(cumulative_usage, Mapping) or any(
        not isinstance(key, str)
        or not isinstance(value, int)
        or isinstance(value, bool)
        or value < 0
        for key, value in cumulative_usage.items()
    ):
        raise ContextForkError("checkpoint cumulative_usage has invalid counts")
    if wall_deadline is None:
        wall_deadline = time.time() + config.max_wall_s
    if (
        isinstance(wall_deadline, bool)
        or not isinstance(wall_deadline, int | float)
        or not math.isfinite(float(wall_deadline))
        or wall_deadline <= 0
    ):
        raise ContextForkError("checkpoint wall_deadline must be finite and positive")
    if provider_compat is None:
        provider_compat = {}
    if not isinstance(cache_identity, str):
        raise ContextForkError("checkpoint cache_identity must be a string")
    protocol, reasoning_effort = provider_compat.get(provider or "", ("unknown", None))
    boundary = dict(
        provider_boundary
        or _default_provider_boundary(config, provider, model, protocol, reasoning_effort)
    )
    boundary = _validate_provider_boundary(boundary)
    if not cache_identity and _provider_boundary_supports_cache_identity(boundary):
        raise ContextForkError("checkpoint cache_identity is required for this provider")
    full_messages = [*provider_messages, *continuation_suffix]
    if admitted_child_task_ids is None:
        admitted_child_task_ids = _resume_child_task_ids(full_messages)
    if isinstance(admitted_child_task_ids, str) or any(
        not isinstance(child_task_id, str) or not child_task_id
        for child_task_id in admitted_child_task_ids
    ):
        raise ContextForkError("checkpoint admitted_child_task_ids invalid")
    admitted_child_task_ids = list(admitted_child_task_ids)
    if len(admitted_child_task_ids) > MAX_ENVELOPE_ITEMS:
        raise ContextForkError("checkpoint admitted_child_task_ids exceeds the item cap")
    prefix_sha256 = _messages_sha256(provider_messages)
    suffix_sha256 = _messages_sha256(continuation_suffix)
    full_sha256 = _messages_sha256(full_messages)
    cache_key = CacheKeyDescriptor(
        provider=provider,
        model=model,
        cache_identity=cache_identity,
        protocol=protocol,
        reasoning_effort=reasoning_effort,
        system_sha256=_sha256_hex(str(provider_messages[0].get("content", "")).encode("utf-8")),
        tools_sha256=tools_sha256,
        prefix_sha256=prefix_sha256,
        suffix_sha256=suffix_sha256,
        full_sha256=full_sha256,
        prefix_bytes=prompt_prefix_bytes({"messages": provider_messages}) or 0,
        message_count=len(provider_messages),
        redacted=inherited_redacted,
        provider_boundary=boundary,
    )
    checkpoint = ContextCheckpoint(
        schema=CHECKPOINT_EPOCH_SCHEMA,
        task_id=config.task_id,
        generation=config.generation,
        epoch=epoch,
        turn=turn,
        created_at=created_at if created_at is not None else time.time(),
        cache_key=cache_key,
        provider_messages=copy.deepcopy(provider_messages),
        continuation_suffix=copy.deepcopy(continuation_suffix),
        admitted_child_task_ids=admitted_child_task_ids,
        checkpoint_ref="",
        code_changed=code_changed,
        verified_after_change=verified_after_change,
        verification_failed=verification_failed,
        no_progress_actions=no_progress_actions,
        budget_new_tokens=budget_new_tokens,
        previous_prompt_tokens=previous_prompt_tokens,
        cumulative_usage=dict(cumulative_usage),
        wall_deadline=float(wall_deadline),
    )
    raw = asdict(checkpoint)
    address_pre = _checkpoint_address(raw)
    safe_task = _safe_task_id(config.task_id)
    prefix = f"epoch-{epoch:03d}-{address_pre}"
    placeholder_ref = f"{safe_task}/{prefix}-{'0' * 16}.json"
    redactor = config.redactor or _checkpoint_redactor(config.provider_env_keys)
    safe_provider_messages = _safe_checkpoint_messages(
        checkpoint.provider_messages, _persistence(config)
    )
    safe_continuation_suffix = _safe_checkpoint_messages(
        checkpoint.continuation_suffix, _persistence(config)
    )
    persisted_checkpoint = replace(
        checkpoint,
        provider_messages=safe_provider_messages,
        continuation_suffix=safe_continuation_suffix,
    )
    payload_source = asdict(
        replace(
            persisted_checkpoint,
            checkpoint_ref=placeholder_ref,
        )
    )
    # Message arrays are already projected; do not run the whole-payload
    # redactor over replay controls a second time.
    payload_source.pop("provider_messages")
    payload_source.pop("continuation_suffix")
    payload = cast(dict[str, Any], redactor.redact_mapping(payload_source))
    payload["provider_messages"] = safe_provider_messages
    payload["continuation_suffix"] = safe_continuation_suffix
    for field in ("provider_messages", "continuation_suffix"):
        payload[field] = [_fit_checkpoint_message(message) for message in payload[field]]
    redacted = payload != asdict(replace(checkpoint, checkpoint_ref=placeholder_ref))
    if redacted:
        redacted_provider_messages = payload["provider_messages"]
        redacted_continuation_suffix = payload["continuation_suffix"]
        redacted_cache_key = payload["cache_key"]
        redacted_cache_key.update(
            {
                "system_sha256": _sha256_hex(
                    str(redacted_provider_messages[0]["content"]).encode("utf-8")
                ),
                "prefix_sha256": _messages_sha256(redacted_provider_messages),
                "suffix_sha256": _messages_sha256(redacted_continuation_suffix),
                "full_sha256": _messages_sha256(
                    [
                        *redacted_provider_messages,
                        *redacted_continuation_suffix,
                    ]
                ),
                "prefix_bytes": prompt_prefix_bytes({"messages": redacted_provider_messages}) or 0,
                "message_count": len(redacted_provider_messages),
                "redacted": True,
            }
        )
        redacted_cache_key["provider_boundary"] = _validate_provider_boundary(
            redacted_cache_key["provider_boundary"]
        )
        persisted_cache_key = CacheKeyDescriptor(
            provider=redacted_cache_key["provider"],
            model=redacted_cache_key["model"],
            cache_identity=redacted_cache_key["cache_identity"],
            protocol=redacted_cache_key["protocol"],
            reasoning_effort=redacted_cache_key["reasoning_effort"],
            system_sha256=redacted_cache_key["system_sha256"],
            tools_sha256=redacted_cache_key["tools_sha256"],
            prefix_sha256=redacted_cache_key["prefix_sha256"],
            suffix_sha256=redacted_cache_key["suffix_sha256"],
            full_sha256=redacted_cache_key["full_sha256"],
            prefix_bytes=redacted_cache_key["prefix_bytes"],
            message_count=redacted_cache_key["message_count"],
            redacted=redacted_cache_key["redacted"],
            provider_boundary=redacted_cache_key["provider_boundary"],
        )
    else:
        persisted_cache_key = checkpoint.cache_key
    address_persisted = _checkpoint_address(payload)
    checkpoint_ref = f"{safe_task}/{prefix}-{address_persisted}.json"
    payload["checkpoint_ref"] = checkpoint_ref
    directory = config.checkpoint_root / safe_task
    path = directory / f"{prefix}-{address_persisted}.json"
    content = json.dumps(_split_checkpoint_payload(payload), sort_keys=True, indent=2)
    try:
        _create_epoch_checkpoint(path, content)
    except ContextForkError:
        # Accept an already-persisted byte-identical checkpoint; any read
        # failure or content mismatch keeps failing the checkpoint write.
        info = path.lstat()
        existing = path.read_text(encoding="utf-8")
        if not stat.S_ISREG(info.st_mode) or stat.S_ISLNK(info.st_mode) or existing != content:
            raise
    return replace(
        checkpoint,
        checkpoint_ref=checkpoint_ref,
        cache_key=persisted_cache_key,
    )


async def _emit_context_checkpoint(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    checkpoint: ContextCheckpoint,
    request_id: str | None = None,
) -> None:
    cache_key = checkpoint.cache_key
    await send(
        writer,
        {
            "type": "context_checkpoint",
            "request_id": request_id,
            "task_id": config.task_id,
            "generation": config.generation,
            "epoch": checkpoint.epoch,
            "turn": checkpoint.turn,
            "checkpoint_ref": checkpoint.checkpoint_ref,
            "cache_key": {
                "provider": cache_key.provider,
                "model": cache_key.model,
                "cache_identity": cache_key.cache_identity,
                "protocol": cache_key.protocol,
                "reasoning_effort": cache_key.reasoning_effort,
                "system_sha256": cache_key.system_sha256,
                "tools_sha256": cache_key.tools_sha256,
                "prefix_sha256": cache_key.prefix_sha256,
                "suffix_sha256": cache_key.suffix_sha256,
                "full_sha256": cache_key.full_sha256,
                "prefix_bytes": cache_key.prefix_bytes,
                "message_count": cache_key.message_count,
                "redacted": cache_key.redacted,
                "provider_boundary": cache_key.provider_boundary,
            },
        },
    )


async def _emit_context_epoch_advanced(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    *,
    request_id: str,
    checkpoint: ContextCheckpoint,
    folded_from_epoch: int,
    reason: str | None,
) -> None:
    await send(
        writer,
        {
            "type": "context_epoch_advanced",
            "request_id": request_id,
            "task_id": config.task_id,
            "generation": config.generation,
            "epoch": checkpoint.epoch,
            "turn": checkpoint.turn,
            "checkpoint_ref": checkpoint.checkpoint_ref,
            "cache_key": asdict(checkpoint.cache_key),
            "folded_from_epoch": folded_from_epoch,
            "reason": (
                (config.redactor or _checkpoint_redactor(config.provider_env_keys)).redact_escaped(
                    reason
                )
                if isinstance(reason, str)
                else reason
            ),
        },
    )


async def _emit_compaction_failed(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    *,
    request_id: str,
    epoch: int,
    reason: str,
) -> None:
    safe_reason = _cap_utf8(_persistence(config).redact_text(reason), MAX_ENVELOPE_FIELD_CHARS)
    await send(
        writer,
        {
            "type": "compaction_failed",
            "request_id": request_id,
            "task_id": config.task_id,
            "generation": config.generation,
            "epoch": epoch,
            "reason": safe_reason,
        },
    )


async def _emit_compaction_deferred(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    *,
    request_id: str,
    epoch: int,
    reason: str,
) -> None:
    safe_reason = _cap_utf8(_persistence(config).redact_text(reason), MAX_ENVELOPE_FIELD_CHARS)
    await send(
        writer,
        {
            "type": "compaction_deferred",
            "request_id": request_id,
            "task_id": config.task_id,
            "generation": config.generation,
            "epoch": epoch,
            "reason": safe_reason,
        },
    )


async def _emit_provider_boundary_degraded(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    run: Mapping[str, Any],
    exc: BaseException,
) -> None:
    await send(
        writer,
        {
            "type": "provider_boundary_degraded",
            "request_id": run.get("request_id"),
            "task_id": config.task_id,
            "generation": config.generation,
            "error_type": exc.__class__.__name__,
        },
    )


def _validate_epoch_checkpoint_data(
    data: dict[str, Any],
    checkpoint_ref: str,
    *,
    expected_task_id: str | None = None,
    expected_generation: int | None = None,
) -> ContextCheckpoint:
    """Validate one flat or nested epoch checkpoint for every runtime boundary."""
    if not isinstance(data, dict):
        raise ContextForkError("checkpoint is not an object")
    task_component, ref_epoch, _address_pre, address_persisted = _validate_checkpoint_ref_shape(
        checkpoint_ref
    )
    if expected_task_id is not None and task_component != _safe_task_id(expected_task_id):
        raise ContextForkError("invalid checkpoint_ref path")
    data = _join_checkpoint_payload(data)
    if _checkpoint_address(data) != address_persisted:
        raise ContextForkError("checkpoint persisted-address mismatch")
    if data.get("epoch") != ref_epoch:
        raise ContextForkError("checkpoint epoch does not match its filename")
    expected_keys = frozenset(
        {
            "schema",
            "task_id",
            "generation",
            "epoch",
            "turn",
            "created_at",
            "cache_key",
            "provider_messages",
            "continuation_suffix",
            "admitted_child_task_ids",
            "checkpoint_ref",
            "code_changed",
            "verified_after_change",
            "verification_failed",
            "no_progress_actions",
            "budget_new_tokens",
            "previous_prompt_tokens",
            "cumulative_usage",
            "wall_deadline",
        }
    )
    if set(data) != expected_keys:
        raise ContextForkError("checkpoint has an invalid key set")
    schema = data.get("schema")
    if schema not in (CHECKPOINT_EPOCH_SCHEMA, _LEGACY_CHECKPOINT_EPOCH_SCHEMA):
        raise ContextForkError("checkpoint schema mismatch")
    if not isinstance(data.get("task_id"), str) or not data["task_id"]:
        raise ContextForkError("checkpoint task_id invalid")
    if expected_task_id is not None and data.get("task_id") != expected_task_id:
        raise ContextForkError("checkpoint task_id mismatch")
    if data.get("checkpoint_ref") != checkpoint_ref:
        raise ContextForkError("checkpoint_ref mismatch")
    generation = data.get("generation")
    if isinstance(generation, bool) or not isinstance(generation, int) or generation <= 0:
        raise ContextForkError("checkpoint generation invalid")
    if expected_generation is not None and generation != expected_generation:
        raise ContextForkError("checkpoint generation mismatch")
    epoch = data.get("epoch")
    if isinstance(epoch, bool) or not isinstance(epoch, int) or epoch <= 0:
        raise ContextForkError("checkpoint epoch invalid")
    turn = data.get("turn")
    if isinstance(turn, bool) or not isinstance(turn, int) or turn <= 0:
        raise ContextForkError("checkpoint turn invalid")
    provider_messages_raw = data.get("provider_messages")
    suffix_raw = data.get("continuation_suffix")
    admitted_child_task_ids_raw = data.get("admitted_child_task_ids")
    if not isinstance(provider_messages_raw, list) or not provider_messages_raw:
        raise ContextForkError("checkpoint provider_messages invalid")
    if not isinstance(suffix_raw, list):
        raise ContextForkError("checkpoint continuation_suffix invalid")
    if (
        not isinstance(admitted_child_task_ids_raw, list)
        or len(admitted_child_task_ids_raw) > MAX_ENVELOPE_ITEMS
        or any(
            not isinstance(child_task_id, str) or not child_task_id
            for child_task_id in admitted_child_task_ids_raw
        )
    ):
        raise ContextForkError("checkpoint admitted_child_task_ids invalid")
    provider_messages = [
        _context_message(message, f"provider_messages[{index}]")
        for index, message in enumerate(provider_messages_raw)
    ]
    continuation_suffix = [
        _context_message(message, f"continuation_suffix[{index}]")
        for index, message in enumerate(suffix_raw)
    ]
    if provider_messages[0]["role"] != "system":
        raise ContextForkError("checkpoint provider_messages must start with system")
    messages = [*provider_messages, *continuation_suffix]
    cache_key = data.get("cache_key")
    if not isinstance(cache_key, dict):
        raise ContextForkError("checkpoint cache_key missing")
    legacy_cache_keys = frozenset(
        {
            "provider",
            "model",
            "protocol",
            "reasoning_effort",
            "system_sha256",
            "tools_sha256",
            "prefix_sha256",
            "suffix_sha256",
            "full_sha256",
            "prefix_bytes",
            "message_count",
            "redacted",
            "provider_boundary",
        }
    )
    cache_keys = legacy_cache_keys | {"cache_identity"}
    expected_cache_keys = cache_keys if schema == CHECKPOINT_EPOCH_SCHEMA else legacy_cache_keys
    if set(cache_key) != expected_cache_keys:
        raise ContextForkError("checkpoint cache_key has an invalid key set")
    expected = {
        "system_sha256": _sha256_hex(str(provider_messages[0]["content"]).encode("utf-8")),
        "prefix_sha256": _messages_sha256(provider_messages),
        "suffix_sha256": _messages_sha256(continuation_suffix),
        "full_sha256": _messages_sha256(messages),
        "message_count": len(provider_messages),
        "prefix_bytes": prompt_prefix_bytes({"messages": provider_messages}),
    }
    for key, value in expected.items():
        if cache_key.get(key) != value:
            raise ContextForkError(f"checkpoint {key} mismatch")
    try:
        provider = cache_key.get("provider")
        cache_identity = cache_key["cache_identity"] if schema == CHECKPOINT_EPOCH_SCHEMA else ""
        if provider is not None and (not isinstance(provider, str) or not provider):
            raise ContextForkError("checkpoint cache_key provider invalid")
        if not isinstance(cache_identity, str):
            raise ContextForkError("checkpoint cache_key cache_identity invalid")
        for key in ("model", "protocol"):
            if not isinstance(cache_key.get(key), str) or not cache_key[key]:
                raise ContextForkError(f"checkpoint cache_key {key} invalid")
        reasoning = cache_key.get("reasoning_effort")
        if reasoning is not None and (not isinstance(reasoning, str) or not reasoning):
            raise ContextForkError("checkpoint cache_key reasoning_effort invalid")
        for key in (
            "system_sha256",
            "tools_sha256",
            "prefix_sha256",
            "suffix_sha256",
            "full_sha256",
        ):
            digest = cache_key.get(key)
            if not isinstance(digest, str) or _SHA256_HEX_RE.fullmatch(digest) is None:
                raise ContextForkError(f"checkpoint cache_key {key} invalid")
        for key in ("prefix_bytes", "message_count"):
            item = cache_key.get(key)
            if isinstance(item, bool) or not isinstance(item, int) or item < 0:
                raise ContextForkError(f"checkpoint cache_key {key} invalid")
        if type(cache_key.get("redacted")) is not bool:
            raise ContextForkError("checkpoint cache_key redacted invalid")
        boundary = _validate_provider_boundary(cache_key.get("provider_boundary"))
        if (
            schema == CHECKPOINT_EPOCH_SCHEMA
            and not cache_identity
            and _provider_boundary_supports_cache_identity(boundary)
        ):
            raise ContextForkError("checkpoint cache_identity is required for this provider")
        cache_key_descriptor = CacheKeyDescriptor(
            provider=provider,
            model=cache_key["model"],
            cache_identity=cache_identity,
            protocol=cache_key["protocol"],
            reasoning_effort=reasoning,
            system_sha256=cache_key["system_sha256"],
            tools_sha256=cache_key["tools_sha256"],
            prefix_sha256=cache_key["prefix_sha256"],
            suffix_sha256=cache_key["suffix_sha256"],
            full_sha256=cache_key["full_sha256"],
            prefix_bytes=cache_key["prefix_bytes"],
            message_count=cache_key["message_count"],
            redacted=cache_key["redacted"],
            provider_boundary=boundary,
        )
    except (KeyError, TypeError) as exc:
        raise ContextForkError(f"checkpoint cache_key invalid: {exc}") from exc
    for key in ("code_changed", "verified_after_change", "verification_failed"):
        if type(data.get(key)) is not bool:
            raise ContextForkError(f"checkpoint {key} invalid")
    for key in ("budget_new_tokens", "previous_prompt_tokens", "no_progress_actions"):
        value = data.get(key)
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ContextForkError(f"checkpoint {key} invalid")
    usage = data.get("cumulative_usage")
    if not isinstance(usage, dict) or any(
        not isinstance(key, str)
        or isinstance(value, bool)
        or not isinstance(value, int)
        or value < 0
        for key, value in usage.items()
    ):
        raise ContextForkError("checkpoint cumulative_usage invalid")
    created_at = data.get("created_at")
    wall_deadline = data.get("wall_deadline")
    if (
        isinstance(created_at, bool)
        or not isinstance(created_at, int | float)
        or not math.isfinite(float(created_at))
        or isinstance(wall_deadline, bool)
        or not isinstance(wall_deadline, int | float)
        or not math.isfinite(float(wall_deadline))
        or wall_deadline <= 0
    ):
        raise ContextForkError("checkpoint time state invalid")
    return ContextCheckpoint(
        schema=CHECKPOINT_EPOCH_SCHEMA,
        task_id=data["task_id"],
        generation=generation,
        epoch=epoch,
        turn=turn,
        created_at=float(created_at),
        cache_key=cache_key_descriptor,
        provider_messages=provider_messages,
        continuation_suffix=continuation_suffix,
        admitted_child_task_ids=list(admitted_child_task_ids_raw),
        checkpoint_ref=checkpoint_ref,
        code_changed=data["code_changed"],
        verified_after_change=data["verified_after_change"],
        verification_failed=data["verification_failed"],
        no_progress_actions=data["no_progress_actions"],
        budget_new_tokens=data["budget_new_tokens"],
        previous_prompt_tokens=data["previous_prompt_tokens"],
        cumulative_usage=dict(usage),
        wall_deadline=float(wall_deadline),
    )


def _load_epoch_checkpoint(
    config: AgentConfig, checkpoint_ref: str, *, expect_task_id: bool
) -> ContextCheckpoint:
    """Load an epoch checkpoint and map validation failures to ``ContextForkError``."""
    root = config.checkpoint_root
    if root is None:
        raise ContextForkError("no checkpoint root configured")
    root = root.resolve()
    if not isinstance(checkpoint_ref, str) or not checkpoint_ref:
        raise ContextForkError("invalid checkpoint_ref")
    task_component, _ref_epoch, _address_pre, _address_persisted = _validate_checkpoint_ref_shape(
        checkpoint_ref
    )
    if expect_task_id and task_component != _safe_task_id(config.task_id):
        raise ContextForkError("invalid checkpoint_ref path")
    relative = Path(checkpoint_ref)
    current = root
    for part in relative.parts:
        current = current / part
        if current.is_symlink():
            raise ContextForkError("checkpoint path is a symlink")
    path = root / relative
    if not path.is_relative_to(root):
        raise ContextForkError("checkpoint_ref escapes the checkpoint root")
    try:
        if path.stat().st_size > MAX_LINE_BYTES * 4:
            raise ContextForkError("checkpoint exceeds the size cap")
    except FileNotFoundError as exc:
        raise ContextForkError("checkpoint unreadable: FileNotFoundError") from exc
    try:
        data = json.loads(
            path.read_text(encoding="utf-8"),
            object_pairs_hook=reject_duplicate_keys(
                lambda _key: ValueError("checkpoint contains duplicate JSON fields")
            ),
            parse_constant=reject_json_constant(
                lambda value: ValueError(
                    f"checkpoint contains non-standard JSON constant {value!r}"
                )
            ),
        )
    except (OSError, ValueError) as exc:
        raise ContextForkError(f"checkpoint unreadable: {exc.__class__.__name__}") from exc
    return _validate_epoch_checkpoint_data(
        data,
        checkpoint_ref,
        expected_task_id=config.task_id if expect_task_id else None,
        expected_generation=config.generation if expect_task_id else None,
    )


def _load_turn_checkpoint(config: AgentConfig, checkpoint_ref: str) -> dict[str, Any]:
    """Load one ordinary turn checkpoint for a checkpoint-bound restart."""
    root = config.checkpoint_root
    if root is None:
        raise ContextForkError("no checkpoint root configured")
    task_component, ref_turn = _validate_turn_checkpoint_ref_shape(checkpoint_ref)
    if task_component != _safe_task_id(config.task_id):
        raise ContextForkError("invalid checkpoint_ref path")
    relative = Path(checkpoint_ref)
    root = root.resolve()
    current = root
    for part in relative.parts:
        current = current / part
        if current.is_symlink():
            raise ContextForkError("checkpoint path is a symlink")
    path = root / relative
    if not path.is_relative_to(root):
        raise ContextForkError("checkpoint_ref escapes the checkpoint root")
    try:
        if path.stat().st_size > MAX_LINE_BYTES * 4:
            raise ContextForkError("checkpoint exceeds the size cap")
        data = json.loads(
            path.read_text(encoding="utf-8"),
            object_pairs_hook=reject_duplicate_keys(
                lambda _key: ValueError("checkpoint contains duplicate JSON fields")
            ),
            parse_constant=reject_json_constant(
                lambda value: ValueError(
                    f"checkpoint contains non-standard JSON constant {value!r}"
                )
            ),
        )
    except ContextForkError:
        raise
    except (OSError, ValueError) as exc:
        raise ContextForkError(f"checkpoint unreadable: {exc.__class__.__name__}") from exc
    if not isinstance(data, dict):
        raise ContextForkError("checkpoint is not an object")
    expected_keys = frozenset(
        {
            "schema",
            "task_id",
            "task",
            "generation",
            "turn",
            "transcript",
            "usage",
            "commits_so_far",
            "workspace_hash",
            "no_progress_actions",
        }
    )
    checkpoint_keys = set(data)
    optional_keys = checkpoint_keys - expected_keys
    if not expected_keys <= checkpoint_keys or not optional_keys <= {
        "compaction_deferred",
        "consecutive_compaction_deferrals",
        "code_changed",
        "suspension_reason",
        "budget_window",
    }:
        raise ContextForkError("checkpoint has an invalid key set")
    if data.get("schema") != CHECKPOINT_SCHEMA:
        raise ContextForkError("checkpoint schema mismatch")
    if data.get("task_id") != config.task_id:
        raise ContextForkError("checkpoint task_id mismatch")
    if not isinstance(data.get("task"), str):
        raise ContextForkError("checkpoint task invalid")
    generation = data.get("generation")
    if isinstance(generation, bool) or not isinstance(generation, int) or generation <= 0:
        raise ContextForkError("checkpoint generation invalid")
    if data.get("turn") != ref_turn:
        raise ContextForkError("checkpoint turn does not match its filename")
    compaction_deferred = data.get("compaction_deferred", False)
    if type(compaction_deferred) is not bool:
        raise ContextForkError("checkpoint compaction_deferred invalid")
    suspension_reason = data.get("suspension_reason")
    if "suspension_reason" in data and (
        not isinstance(suspension_reason, str)
        or suspension_reason not in ("compaction", "token_budget", "turn_limit", "wall_clock")
        or (suspension_reason == "compaction" and not compaction_deferred)
    ):
        raise ContextForkError("checkpoint suspension_reason invalid")
    raw_transcript = data.get("transcript")
    # One last completed tool batch may cross the action-prompt message cap.
    # A paused checkpoint retains it intact so the next call can summarize it.
    transcript_cap = MAX_CONTEXT_MESSAGES
    if suspension_reason is not None:
        transcript_cap += MAX_TOOL_CALLS_PER_BATCH + 3
    if not isinstance(raw_transcript, list) or len(raw_transcript) > transcript_cap:
        raise ContextForkError("checkpoint transcript invalid")
    transcript = [
        _context_message(message, f"transcript[{index}]")
        for index, message in enumerate(raw_transcript)
    ]
    usage = data.get("usage")
    if not isinstance(usage, dict) or any(
        not isinstance(key, str)
        or isinstance(value, bool)
        or not isinstance(value, int)
        or value < 0
        for key, value in usage.items()
    ):
        raise ContextForkError("checkpoint usage invalid")
    commits = data.get("commits_so_far")
    if not isinstance(commits, list) or not all(isinstance(commit, str) for commit in commits):
        raise ContextForkError("checkpoint commits_so_far invalid")
    workspace_hash = data.get("workspace_hash")
    if not isinstance(workspace_hash, str) or _SHA256_HEX_RE.fullmatch(workspace_hash) is None:
        raise ContextForkError("checkpoint workspace_hash invalid")
    no_progress_actions = data.get("no_progress_actions")
    if (
        isinstance(no_progress_actions, bool)
        or not isinstance(no_progress_actions, int)
        or no_progress_actions < 0
    ):
        raise ContextForkError("checkpoint no_progress_actions invalid")
    consecutive_compaction_deferrals = data.get(
        "consecutive_compaction_deferrals",
        int(compaction_deferred),
    )
    if (
        isinstance(consecutive_compaction_deferrals, bool)
        or not isinstance(consecutive_compaction_deferrals, int)
        or not 0 <= consecutive_compaction_deferrals <= MAX_CONSECUTIVE_COMPACTION_DEFERRALS
    ):
        raise ContextForkError("checkpoint consecutive compaction deferral count invalid")
    code_changed = data.get("code_changed", False)
    if type(code_changed) is not bool:
        raise ContextForkError("checkpoint code_changed invalid")
    has_budget_window = "budget_window" in data
    budget_window = data.get("budget_window")
    if has_budget_window:
        if not isinstance(budget_window, dict) or set(budget_window) != {
            "id",
            "turn_limit",
            "new_tokens",
            "previous_prompt_tokens",
            "usage_source",
        }:
            raise ContextForkError("checkpoint budget_window invalid")
        try:
            descriptor = _budget_window_descriptor(
                {key: budget_window[key] for key in ("id", "turn_limit")},
                "checkpoint",
            )
        except ValueError as exc:
            raise ContextForkError(str(exc)) from exc
        for key in ("new_tokens", "previous_prompt_tokens"):
            value = budget_window[key]
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise ContextForkError("checkpoint budget_window token count invalid")
        usage_source = budget_window["usage_source"]
        if usage_source is not None and (
            not isinstance(usage_source, list)
            or len(usage_source) != 2
            or any(not isinstance(value, str) or not value for value in usage_source)
        ):
            raise ContextForkError("checkpoint budget_window usage_source invalid")
        budget_window = {
            **descriptor,
            "new_tokens": budget_window["new_tokens"],
            "previous_prompt_tokens": budget_window["previous_prompt_tokens"],
            "usage_source": usage_source,
        }
    state = {
        "turn": ref_turn,
        "transcript": transcript,
        "usage": dict(usage),
        "commits_so_far": list(commits),
        "workspace_hash": workspace_hash,
        "no_progress_actions": no_progress_actions,
        "compaction_deferred": compaction_deferred,
        "consecutive_compaction_deferrals": consecutive_compaction_deferrals,
        "code_changed": code_changed,
    }
    if suspension_reason is not None:
        state["suspension_reason"] = suspension_reason
    if has_budget_window:
        state["budget_window"] = budget_window
    return state


def _loop_failure_outcome(loop_outcome: dict[str, Any]) -> dict[str, Any]:
    outcome = {
        "status": loop_outcome.get("status", "failed"),
        "failure_reason": loop_outcome.get("failure_reason"),
        "requires_commit": bool(loop_outcome.get("requires_commit", False)),
        "commits": [],
        "files_changed": [],
        "diff": "",
        "diff_truncated": False,
        "summary": loop_outcome.get("summary", "")[:MAX_SUMMARY_CHARS],
    }
    response = loop_outcome.get("response")
    if isinstance(response, str) and response:
        outcome["response"] = response
    if outcome["status"] == TaskStatus.SUSPENDED.value:
        outcome["epoch"] = loop_outcome.get("epoch")
        outcome["checkpoint_ref"] = loop_outcome.get("checkpoint_ref")
        if loop_outcome.get("suspension_reason") in {
            "compaction",
            "turn_limit",
            "token_budget",
            "wall_clock",
        }:
            outcome["suspension_reason"] = loop_outcome["suspension_reason"]
    terminal_action = loop_outcome.get("terminal_action")
    if isinstance(terminal_action, dict):
        outcome["terminal_action"] = dict(terminal_action)
    return outcome


def _cumulative_provider_metadata(loop_outcome: dict[str, Any]) -> dict[str, Any] | None:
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


async def do_work(
    run: dict[str, Any],
    stop: threading.Event,
    *,
    config: AgentConfig | None = None,
    writer: asyncio.StreamWriter | None = None,
    progress: AgentProgress | None = None,
    lifecycle_ack_waiters: dict[tuple[str, str], asyncio.Future[dict[str, Any]]] | None = None,
) -> dict[str, Any]:
    """Execute one task and return the outcome dict (result-envelope shape).

    Tasks without ``fanout_config`` fail closed; provider-backed tasks run the
    bounded agent loop and then ``_finalize_worktree``.
    """
    if _provider_fanout_config(run) is None:
        return {
            "status": "failed",
            "failure_reason": (
                "task has no provider configuration (fanout_config); "
                "the deterministic marker worker was removed"
            ),
            "commits": [],
            "files_changed": [],
            "diff": "",
            "diff_truncated": False,
            "summary": "",
        }
    if config is None:
        config = _config_from_run(run)
    if progress is None:
        progress = AgentProgress()
    return await _do_provider_work(
        run,
        config,
        stop,
        writer,
        progress,
        lifecycle_ack_waiters,
    )


def _fanout_budget_usd(config: dict[str, Any] | None) -> float | None:
    if not isinstance(config, dict):
        return None
    value = config.get("budget_usd")
    if isinstance(value, bool) or type(value) not in (int, float):
        return None
    numeric_value = cast(int | float, value)
    if not math.isfinite(float(numeric_value)) or numeric_value < 0:
        return None
    return float(numeric_value)


def _loop_result(
    outcome: dict[str, Any],
    status: str,
    failure_reason: str | None,
    turn: int,
    cumulative_usage: dict[str, int],
    transcript: list[dict[str, Any]],
) -> dict[str, Any]:
    return {
        **outcome,
        "status": status,
        "failure_reason": failure_reason,
        "turn": max(0, int(turn)),
        "usage": dict(cumulative_usage),
        "transcript": transcript,
    }


def _terminal_action_record(
    action: Mapping[str, Any], projection: PersistenceProjection | None = None,
) -> dict[str, Any]:
    """Return the bounded terminal action metadata sent to the supervisor."""
    summary = action.get("summary")
    if not isinstance(summary, str):
        summary = ""
    return {
        "type": "finish",
        "objective_met": action.get("objective_met") is True,
        "summary_present": bool(summary),
        "summary": _cap_utf8(summary, MAX_SUMMARY_CHARS, projection),
    }


def _sync_context_transcript(
    base_messages: tuple[dict[str, Any], ...] | None,
    context_continuation: list[dict[str, Any]],
    transcript: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    if base_messages is not None:
        return copy.deepcopy([*base_messages[1:], *context_continuation])
    return transcript


def _restore_turn_context(
    transcript_snapshot: list[dict[str, Any]],
    config: AgentConfig,
    tools: list[dict[str, Any]],
    model_identity: str,
) -> tuple[tuple[dict[str, Any], ...], list[dict[str, Any]], list[dict[str, Any]]]:
    initial_prompt = _build_agent_prompt(
        config.task,
        tools,
        [],
        model_identity,
        parent_envelope=config.parent_envelope,
        prompt_policy=config.prompt_policy,
    )
    initial_trunk, _initial_tail = partition_summary_trunk(initial_prompt["messages"])
    context_continuation = copy.deepcopy(transcript_snapshot)
    if (
        len(initial_trunk) > 1
        and context_continuation
        and context_continuation[0] == initial_trunk[1]
    ):
        context_continuation = context_continuation[1:]
    return (
        tuple(copy.deepcopy(initial_trunk)),
        context_continuation,
        copy.deepcopy([*initial_trunk[1:], *context_continuation]),
    )


async def _maybe_restore_turn_context(
    *,
    turn_checkpoint_resumed: bool,
    compaction_deferred: bool,
    base_messages: tuple[dict[str, Any], ...] | None,
    context_continuation: list[dict[str, Any]],
    transcript: list[dict[str, Any]],
    config: AgentConfig,
    tools: list[dict[str, Any]],
    model_identity: str,
) -> tuple[tuple[dict[str, Any], ...] | None, list[dict[str, Any]], list[dict[str, Any]]]:
    if (
        turn_checkpoint_resumed
        and compaction_deferred
        and base_messages is None
        and config.context_reuse
        and config.checkpoint_root is not None
    ):
        return await asyncio.to_thread(
            _restore_turn_context,
            transcript,
            config,
            tools,
            model_identity,
        )
    return base_messages, context_continuation, transcript


def _append_context_message(
    message: dict[str, str],
    base_messages: tuple[dict[str, Any], ...] | None,
    context_continuation: list[dict[str, Any]],
    transcript: list[dict[str, Any]],
    config: AgentConfig,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    if base_messages is None:
        transcript.append(message)
        if message.get("content") == FINAL_SYNTHESIS_DIRECTIVE:
            transcript = _summarize_transcript(
                transcript, config.max_transcript_chars, projection=_persistence(config)
            )
        return context_continuation, transcript
    context_continuation.append(message)
    return context_continuation, _sync_context_transcript(
        base_messages, context_continuation, transcript
    )


def _finalization_due(
    turn: int,
    finalized: bool,
    budget_new_tokens: int,
    soft_cap: int | None,
    config: AgentConfig,
) -> bool:
    return (
        finalized
        or (soft_cap is not None and budget_new_tokens >= soft_cap)
        or (config.max_turns > 0 and turn >= config.max_turns - 1)
    )


def _arm_finalization(
    turn: int,
    *,
    turn_limit: bool = True,
    base_messages: tuple[dict[str, Any], ...] | None,
    context_continuation: list[dict[str, Any]],
    transcript: list[dict[str, Any]],
    config: AgentConfig,
    budget_new_tokens: int,
    soft_cap: int | None,
    finalized: bool,
    forced_finalization: bool,
    finalization_grace_used: bool,
) -> tuple[bool, bool, bool, list[dict[str, Any]], list[dict[str, Any]]]:
    if finalized:
        return (
            finalized,
            forced_finalization,
            finalization_grace_used,
            context_continuation,
            transcript,
        )
    # Reserve one final answer, not two: small tasks still need room to verify.
    if (soft_cap is None or budget_new_tokens < soft_cap) and (
        not turn_limit or config.max_turns == 0 or turn < config.max_turns - 1
    ):
        return (
            finalized,
            forced_finalization,
            finalization_grace_used,
            context_continuation,
            transcript,
        )
    finalized = True
    forced_finalization = True
    finalization_grace_used = False
    context_continuation, transcript = _append_context_message(
        _final_synthesis_message(),
        base_messages,
        context_continuation,
        transcript,
        config,
    )
    return (
        finalized,
        forced_finalization,
        finalization_grace_used,
        context_continuation,
        transcript,
    )


def _drop_finalization_directive(
    context_continuation: list[dict[str, Any]],
    transcript: list[dict[str, Any]],
    base_messages: tuple[dict[str, Any], ...] | None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    context_continuation = _strip_finalization_directive(context_continuation)
    transcript = _strip_finalization_directive(transcript)
    transcript = _sync_context_transcript(base_messages, context_continuation, transcript)
    return context_continuation, transcript


def _observe_progress(
    progress_detector: _ProgressDetector,
    content: str | None = None,
    action: Mapping[str, Any] | None = None,
    tool_results: Sequence[tuple[Mapping[str, Any], bool, str]] | None = None,
) -> bool:
    return progress_detector.observe(content, action, tool_results)


def _no_progress_failure(
    outcome: dict[str, Any],
    no_progress_actions: int,
    turn: int,
    cumulative_usage: dict[str, int],
    transcript: list[dict[str, Any]],
) -> dict[str, Any]:
    return _loop_result(
        outcome,
        "failed",
        f"agent made no progress: {no_progress_actions} consecutive actions with no novel content",
        turn,
        cumulative_usage,
        transcript,
    )


@dataclass(frozen=True)
class _CompactionPause:
    reason: str
    checkpoint_ref: str
    turn: int


@dataclass(frozen=True)
class _WallPause:
    turn: int


async def _bound_context_continuation(
    turn: int,
    *,
    force: bool = False,
    config: AgentConfig,
    router: Diffundo,
    tier: ProviderTier,
    model: str,
    writer: asyncio.StreamWriter | None,
    progress: AgentProgress,
    run_request_id: str | None,
    outcome: dict[str, Any],
    tools: list[dict[str, Any]],
    budget_usd: float | None,
    absolute_wall_deadline: float,
    admission_deadline: float,
    wall_deadline: float,
    base_messages: tuple[dict[str, Any], ...] | None,
    context_continuation: list[dict[str, Any]],
    current_epoch_checkpoint: ContextCheckpoint | None,
    inherited_redacted: bool,
    epoch_count: int,
    compaction_deferred: bool,
    consecutive_compaction_deferrals: int,
    usage_epoch: int | None,
    usage_fork_of: str | None,
    cumulative_usage: dict[str, int],
    budget_new_tokens: int,
    previous_prompt_tokens: int,
    previous_usage_source: tuple[str, str] | None,
    no_progress_actions: int,
    code_changed: bool,
    verified_after_change: bool,
    verification_failed: bool,
    provider_compat: Mapping[str, tuple[str, str | None]],
    provider_boundaries: Mapping[str, Mapping[str, Any]],
    finalization_cap: int | None,
    soft_cap: int | None,
    finalized: bool,
    forced_finalization: bool,
    finalization_grace_used: bool,
    last_turn_checkpoint: int | None,
    transcript: list[dict[str, Any]],
) -> tuple[bool, str | _CompactionPause | _WallPause | None, tuple[Any, ...]]:
    """Flush only the raw tail into one immutable semantic summary entry.

    Existing summary entries remain byte-identical and are never model
    input to the summarized range. Legacy checkpoint transcript material
    is treated as raw tail once, then replaced by the first summary entry.
    """
    def continuation_state() -> tuple[Any, ...]:
        return (
            base_messages,
            context_continuation,
            current_epoch_checkpoint,
            epoch_count,
            compaction_deferred,
            usage_epoch,
            cumulative_usage,
            budget_new_tokens,
            previous_prompt_tokens,
            previous_usage_source,
            consecutive_compaction_deferrals,
            finalized,
            forced_finalization,
            finalization_grace_used,
            transcript,
        )

    if base_messages is None:
        return (
            False,
            None,
            (
                base_messages,
                context_continuation,
                current_epoch_checkpoint,
                epoch_count,
                compaction_deferred,
                usage_epoch,
                cumulative_usage,
                budget_new_tokens,
                previous_prompt_tokens,
                previous_usage_source,
                consecutive_compaction_deferrals,
                finalized,
                forced_finalization,
                finalization_grace_used,
                transcript,
            ),
        )
    try:
        trunk_messages, legacy_tail = partition_summary_trunk(base_messages)
    except SummaryTrunkError as exc:
        return (
            False,
            str(exc),
            (
                base_messages,
                context_continuation,
                current_epoch_checkpoint,
                epoch_count,
                compaction_deferred,
                usage_epoch,
                cumulative_usage,
                budget_new_tokens,
                previous_prompt_tokens,
                previous_usage_source,
                consecutive_compaction_deferrals,
                finalized,
                forced_finalization,
                finalization_grace_used,
                transcript,
            ),
        )
    raw_tail = [*legacy_tail, *copy.deepcopy(context_continuation)]
    rolling_gate = (
        config.rolling_compact and config.context_reuse and config.checkpoint_root is not None
    )
    raw_size = _transcript_chars(raw_tail)
    if not force:
        if not rolling_gate:
            bounded = _summarize_transcript(
                context_continuation,
                config.max_transcript_chars,
                max_messages=MAX_CONTEXT_MESSAGES,
                projection=_persistence(config),
            )
            if bounded == context_continuation:
                return (
                    False,
                    None,
                    (
                        base_messages,
                        context_continuation,
                        current_epoch_checkpoint,
                        epoch_count,
                        compaction_deferred,
                        usage_epoch,
                        cumulative_usage,
                        budget_new_tokens,
                        previous_prompt_tokens,
                        previous_usage_source,
                        consecutive_compaction_deferrals,
                        finalized,
                        forced_finalization,
                        finalization_grace_used,
                        transcript,
                    ),
                )
            context_continuation = bounded
            transcript = _sync_context_transcript(base_messages, context_continuation, transcript)
            return (
                True,
                None,
                (
                    base_messages,
                    context_continuation,
                    current_epoch_checkpoint,
                    epoch_count,
                    compaction_deferred,
                    usage_epoch,
                    cumulative_usage,
                    budget_new_tokens,
                    previous_prompt_tokens,
                    previous_usage_source,
                    consecutive_compaction_deferrals,
                    finalized,
                    forced_finalization,
                    finalization_grace_used,
                    transcript,
                ),
            )
        if not (
            raw_size > config.rolling_compact_threshold_high
            or len(trunk_messages) + len(raw_tail) >= MAX_CONTEXT_MESSAGES
        ):
            return (
                False,
                None,
                (
                    base_messages,
                    context_continuation,
                    current_epoch_checkpoint,
                    epoch_count,
                    compaction_deferred,
                    usage_epoch,
                    cumulative_usage,
                    budget_new_tokens,
                    previous_prompt_tokens,
                    previous_usage_source,
                    consecutive_compaction_deferrals,
                    finalized,
                    forced_finalization,
                    finalization_grace_used,
                    transcript,
                ),
            )
    elif not config.context_reuse or config.checkpoint_root is None:
        return (
            False,
            None,
            (
                base_messages,
                context_continuation,
                current_epoch_checkpoint,
                epoch_count,
                compaction_deferred,
                usage_epoch,
                cumulative_usage,
                budget_new_tokens,
                previous_prompt_tokens,
                previous_usage_source,
                consecutive_compaction_deferrals,
                finalized,
                forced_finalization,
                finalization_grace_used,
                transcript,
            ),
        )
    if not raw_tail:
        return (
            False,
            None,
            (
                base_messages,
                context_continuation,
                current_epoch_checkpoint,
                epoch_count,
                compaction_deferred,
                usage_epoch,
                cumulative_usage,
                budget_new_tokens,
                previous_prompt_tokens,
                previous_usage_source,
                consecutive_compaction_deferrals,
                finalized,
                forced_finalization,
                finalization_grace_used,
                transcript,
            ),
        )

    request_id = (
        run_request_id
        if isinstance(run_request_id, str) and run_request_id
        else make_request_id("run")
    )
    prior_epoch = epoch_count
    local_checkpoint = (
        current_epoch_checkpoint is not None
        and current_epoch_checkpoint.task_id == config.task_id
        and current_epoch_checkpoint.generation == config.generation
    )
    rollover_reason: str | None = None
    try:
        summary_through_turn = turn
        existing_entries = summary_entries(trunk_messages)
        if existing_entries:
            summary_through_turn = max(
                summary_through_turn,
                existing_entries[-1].through_turn + 1,
            )
        summary_prompt, expectation = build_summary_request(
            trunk_messages,
            [
                message for message in raw_tail
                if not (
                    message.get("role") == "user"
                    and isinstance(message.get("content"), str)
                    and message["content"].startswith("<cambium-loop-state>")
                )
            ],
            through_turn=summary_through_turn,
            summary_policy=(config.prompt_policy or {}).get("summary"),
        )
        summary_result: CallResult | None = None
        sent_summary_prompt = copy.deepcopy(summary_prompt)
        summary_entry: SummaryEntry | None = None
        deferred_reason: str | None = None
        for summary_attempt in range(2):
            sent_summary_prompt = copy.deepcopy(summary_prompt)
            provider_errors: list[ProviderError] = []
            if time.monotonic() >= wall_deadline:
                raise ContextForkError("wall hard deadline exceeded during summary flush")
            if time.monotonic() >= admission_deadline:
                return False, _WallPause(turn), continuation_state()
            remaining_wall_s = wall_deadline - time.monotonic()
            if remaining_wall_s <= 0:
                raise ContextForkError("wall hard deadline exceeded during summary flush")
            try:
                summary_caller = getattr(router, "summary_call", None)
                if callable(summary_caller):
                    assert summary_caller is not None
                    summary_result = await _call_provider(
                        cast(Callable[..., Any], summary_caller),
                        progress,
                        tier,
                        summary_prompt,
                        model=model,
                        budget_usd=budget_usd,
                        remaining_wall_s=remaining_wall_s,
                        admission_deadline=admission_deadline,
                        provider_errors=provider_errors,
                        # Summary entries are provider-neutral semantic state;
                        # unlike the agent transcript, they may be generated
                        # by a configured sibling when the pinned endpoint is
                        # unavailable.
                        allow_model_substitution=True,
                    )
                else:
                    summary_result = await _call_provider(
                        router.call,
                        progress,
                        tier,
                        summary_prompt,
                        model=model,
                        budget_usd=budget_usd,
                        remaining_wall_s=remaining_wall_s,
                        admission_deadline=admission_deadline,
                        provider_errors=provider_errors,
                        allow_model_substitution=True,
                    )
            except Exception as exc:
                failure_events = _attempt_failure_usage_events(
                    provider_errors,
                    turn=turn,
                    router=router,
                    prompt=sent_summary_prompt,
                    call_kind="summary",
                )
                if not failure_events:
                    failure_events = [
                        _failure_usage_event(
                            exc,
                            turn=turn,
                            model=model,
                            router=router,
                            prompt=sent_summary_prompt,
                            call_kind="summary",
                        )
                    ]
                if writer is not None:
                    for failure_event in failure_events:
                        await _emit_usage_event(
                            writer,
                            config,
                            failure_event,
                            epoch=usage_epoch,
                            fork_of=usage_fork_of,
                        )
                if time.monotonic() >= wall_deadline:
                    raise ContextForkError(
                        "wall hard deadline exceeded during summary flush"
                    ) from exc
                if time.monotonic() >= admission_deadline:
                    return False, _WallPause(turn), continuation_state()
                content_flagged = _is_content_flagged(exc)
                if content_flagged and summary_attempt == 0:
                    continue
                if content_flagged:
                    raise ContextForkError("summary flagged by provider content filter") from exc
                detail = exc.__class__.__name__
                provider_error = exc.last_error if isinstance(exc, AllProvidersFailed) else exc
                if isinstance(provider_error, ProviderError):
                    inner = provider_error
                    inner_message = str(inner).strip() or "<no message>"
                    detail = (
                        f"{detail}: {inner.__class__.__name__}: "
                        f"{_cap_utf8(inner_message, MAX_ENVELOPE_FIELD_CHARS)}"
                    )
                deferred_reason = f"summary provider call failed: {detail}"
                # Only ordinary folds may retain the unchanged raw range
                # after a transport failure. Mandatory semantic folds and
                # policy/quota/configuration failures remain fail-closed.
                if (
                    not force
                    and isinstance(provider_error, ProviderError)
                    and provider_error.outcome in (ProviderOutcome.TIMEOUT, ProviderOutcome.ERROR)
                    and (
                        provider_error.http_status is None
                        or provider_error.http_status == 408
                        or provider_error.http_status >= 500
                    )
                ):
                    break
                raise ContextForkError(deferred_reason) from exc
            if writer is not None:
                for failure_event in _attempt_failure_usage_events(
                    provider_errors,
                    turn=turn,
                    router=router,
                    prompt=sent_summary_prompt,
                    call_kind="summary",
                ):
                    await _emit_usage_event(
                        writer,
                        config,
                        failure_event,
                        epoch=usage_epoch,
                        fork_of=usage_fork_of,
                    )
            try:
                if summary_result is None:  # narrowing aid: captured by closures below
                    raise ContextForkError("summary provider call returned no result")
                # A served call was paid for even when its content is about to
                # be rejected: validate, emit, and accumulate this attempt's
                # usage before the semantic parse, or a retried first
                # attempt's cost would never be recorded (conservation of
                # provider calls).
                invalid_usage_fields = _invalid_usage_fields(summary_result.usage)
                if invalid_usage_fields:
                    raise ContextForkError("summary usage contains invalid token counts")
                if _usage_total(summary_result.usage) is None:
                    raise ContextForkError("summary usage missing usable token counts")
                if writer is not None:
                    await _emit_usage_event(
                        writer,
                        config,
                        _success_usage_event(
                            summary_result,
                            turn,
                            prompt=sent_summary_prompt,
                            call_kind="summary",
                        ),
                        epoch=usage_epoch,
                        fork_of=usage_fork_of,
                    )
                cumulative_usage = _accumulate_usage(cumulative_usage, summary_result.usage)
                summary_source = (summary_result.provider, summary_result.model)
                if previous_usage_source != summary_source:
                    previous_prompt_tokens = 0
                summary_charge, previous_prompt_tokens = _usage_budget_charge(
                    summary_result.usage, previous_prompt_tokens
                )
                previous_usage_source = summary_source
                budget_new_tokens += summary_charge
                (
                    finalized,
                    forced_finalization,
                    finalization_grace_used,
                    context_continuation,
                    transcript,
                ) = _arm_finalization(
                    turn,
                    turn_limit=False,
                    base_messages=base_messages,
                    context_continuation=context_continuation,
                    transcript=transcript,
                    config=config,
                    budget_new_tokens=budget_new_tokens,
                    soft_cap=soft_cap,
                    finalized=finalized,
                    forced_finalization=forced_finalization,
                    finalization_grace_used=finalization_grace_used,
                )
                if (
                    finalization_cap is not None
                    and finalized
                    and budget_new_tokens > finalization_cap
                ):
                    raise ContextForkError(
                        _phase_failure(
                            "token budget exceeded during summary flush", final_synthesis=True
                        )
                    )
                declared_summary_model = router.declared_model(summary_result.provider)
                if declared_summary_model and summary_result.model != declared_summary_model:
                    raise ContextForkError("summary response model mismatch")
                summary_entry = parse_summary_response(
                    summary_result.content, expectation, projection=_persistence(config)
                )
                break
            except SummaryTrunkError as exc:
                if isinstance(exc, InvalidVerbatimEvidence) and summary_result is not None:
                    evidence_content = summary_result.content
                    try:
                        original_response = json.loads(evidence_content)
                    except (json.JSONDecodeError, RecursionError):
                        original_response = None
                    original_evidence = (
                        original_response.get("verbatim_evidence")
                        if isinstance(original_response, dict)
                        else None
                    )
                    original_indices = (
                        list(range(len(original_evidence)))
                        if isinstance(original_evidence, list)
                        else []
                    )
                    omitted_indices: list[int] = []
                    evidence_error: SummaryTrunkError = exc
                    while isinstance(evidence_error, InvalidVerbatimEvidence):
                        if not 0 <= evidence_error.index < len(original_indices):
                            break
                        corrected_content = _omit_verbatim_evidence_item(
                            evidence_content, evidence_error.index
                        )
                        if corrected_content is None:
                            break
                        omitted_indices.append(original_indices.pop(evidence_error.index))
                        evidence_content = corrected_content
                        try:
                            summary_entry = parse_summary_response(
                                evidence_content,
                                expectation,
                                projection=_persistence(config),
                            )
                        except SummaryTrunkError as next_error:
                            evidence_error = next_error
                        else:
                            if writer is not None:
                                safe_omission = _bounded_text(
                                    (config.redactor or _checkpoint_redactor(
                                        config.provider_env_keys
                                    )).redact(
                                        "summary_optional_evidence_omitted: "
                                        "field=verbatim_evidence; original_item_indices="
                                        + ",".join(map(str, omitted_indices))
                                        + "; reason=not present in raw tail"
                                    ),
                                    256,
                                )
                                await send(
                                    writer,
                                    {
                                        "type": "log",
                                        "task_id": config.task_id,
                                        "generation": config.generation,
                                        "message": safe_omission,
                                    },
                                )
                            break
                    if summary_entry is not None:
                        break
                    exc = evidence_error
                # Share the validator's allowlisted schema/rule diagnosis with
                # durable logging and the existing one-correction retry. Never
                # expose raw exception text or rejected model content.
                reason = summary_contract_reason(exc)
                redactor = config.redactor or _checkpoint_redactor(config.provider_env_keys)
                safe_reason = _bounded_text(redactor.redact(reason), 256)
                if writer is not None:
                    await send(
                        writer,
                        {
                            "type": "log",
                            "task_id": config.task_id,
                            "generation": config.generation,
                            "message": f"summary_contract_failure: attempt={summary_attempt + 1}; "
                            f"{safe_reason}",
                        },
                    )
                if time.monotonic() >= wall_deadline:
                    raise ContextForkError(
                        "wall hard deadline exceeded during summary flush"
                    ) from exc
                if time.monotonic() >= admission_deadline:
                    return False, _WallPause(turn), continuation_state()
                if summary_attempt == 0:
                    summary_prompt = _correct_summary_contract_prompt(summary_prompt, reason)
                    continue
                deferred_reason = safe_reason
                break
        if time.monotonic() >= wall_deadline:
            raise ContextForkError("wall hard deadline exceeded during summary flush")
        if summary_entry is None:
            assert deferred_reason is not None
            if force:
                # A semantic delegate cannot use the unflushed raw range.
                raise ContextForkError(deferred_reason)
            compaction_deferred = True
            consecutive_compaction_deferrals = min(
                consecutive_compaction_deferrals + 1, MAX_CONSECUTIVE_COMPACTION_DEFERRALS
            )
            should_pause = (
                consecutive_compaction_deferrals >= MAX_CONSECUTIVE_COMPACTION_DEFERRALS
                or len(trunk_messages) + len(raw_tail) >= MAX_CONTEXT_MESSAGES
            )
            checkpoint_turn = last_turn_checkpoint if last_turn_checkpoint is not None else turn
            state_ref = await asyncio.to_thread(
                _write_checkpoint_file,
                config,
                checkpoint_turn,
                transcript,
                cumulative_usage,
                outcome["commits_so_far"],
                compaction_deferred=True,
                consecutive_compaction_deferrals=consecutive_compaction_deferrals,
                suspension_reason="compaction" if should_pause else None,
                code_changed=code_changed,
                no_progress_actions=no_progress_actions,
                budget_new_tokens=budget_new_tokens,
                previous_prompt_tokens=previous_prompt_tokens,
                previous_usage_source=previous_usage_source,
            )
            pause = None
            if should_pause:
                if state_ref is None or config.checkpoint_root is None:
                    raise ContextForkError("compaction pause has no checkpoint")
                pause = _CompactionPause(
                    deferred_reason,
                    state_ref.relative_to(config.checkpoint_root).as_posix(),
                    checkpoint_turn,
                )
            if writer is not None:
                await _emit_compaction_deferred(
                    writer,
                    config,
                    request_id=request_id,
                    epoch=max(1, prior_epoch),
                    reason=deferred_reason,
                )
            return (
                False,
                pause,
                (
                    base_messages,
                    context_continuation,
                    current_epoch_checkpoint,
                    epoch_count,
                    compaction_deferred,
                    usage_epoch,
                    cumulative_usage,
                    budget_new_tokens,
                    previous_prompt_tokens,
                    previous_usage_source,
                    consecutive_compaction_deferrals,
                    finalized,
                    forced_finalization,
                    finalization_grace_used,
                    transcript,
                ),
            )
        new_trunk = append_summary_entry(trunk_messages, summary_entry)
        before_entries = summary_entries(new_trunk)
        before_tokens = summary_trunk_tokens(new_trunk)
        if config.cast_policy.rollover_due(len(before_entries), before_tokens):
            rolled_trunk, _projection, source_entries = rollover_summary_trunk(
                new_trunk, persistence=_persistence(config)
            )
            after_entries = summary_entries(rolled_trunk)
            after_tokens = summary_trunk_tokens(rolled_trunk)
            config.cast_policy.validate_rollover(
                before_segments=len(before_entries),
                before_tokens=before_tokens,
                after_segments=len(after_entries),
                after_tokens=after_tokens,
            )
            k0 = after_entries[0]
            await asyncio.to_thread(
                _write_cast_rollover_manifest,
                config,
                k0,
                source_entries,
            )
            new_trunk = rolled_trunk
            # K0 starts a new cache lineage. The next provider call must
            # account its complete prompt instead of subtracting the old
            # lineage's prompt length.
            previous_prompt_tokens = 0
            rollover_reason = "cast_k0_rollover"
            rotate_cache_identity = getattr(router, "rotate_cache_identity", None)
            if callable(rotate_cache_identity):
                rotate_cache_identity()
        # The summary result is provider-neutral semantic state.  Preserve
        # the coding route's cache affinity in the checkpoint instead of
        # persisting a sibling that only served this summary.  A concrete
        # router lease is authoritative; a prior checkpoint is the fallback
        # for resumed workers that have not made their first call yet.  When
        # neither exists, leave the provider unset rather than inventing a
        # coding pin from the summary provider.
        coding_lease = getattr(router, "provider_lease", None)
        coding_provider = getattr(coding_lease, "provider", None)
        coding_model = getattr(coding_lease, "model", None)
        coding_cache_identity = getattr(coding_lease, "cache_identity", "")
        if not isinstance(coding_cache_identity, str):
            coding_cache_identity = ""
        if not isinstance(coding_provider, str) or not coding_provider:
            coding_provider = None
        if not isinstance(coding_model, str) or not coding_model:
            coding_model = None
        if coding_provider is None and current_epoch_checkpoint is not None:
            prior_cache_key = current_epoch_checkpoint.cache_key
            prior_provider = prior_cache_key.provider
            if isinstance(prior_provider, str) and prior_provider:
                coding_provider = prior_provider
                if coding_model is None and isinstance(prior_cache_key.model, str):
                    coding_model = prior_cache_key.model
                if rollover_reason is None:
                    coding_cache_identity = prior_cache_key.cache_identity
        checkpoint_model = coding_model or model
        checkpoint_boundary = (
            provider_boundaries.get(coding_provider) if coding_provider is not None else None
        )
        checkpoint = await asyncio.to_thread(
            _write_epoch_checkpoint,
            config,
            turn=turn,
            epoch=prior_epoch + 1,
            provider_messages=copy.deepcopy(new_trunk),
            continuation_suffix=[],
            admitted_child_task_ids=_resume_child_task_ids(raw_tail),
            provider=coding_provider,
            model=checkpoint_model,
            tools_sha256=_sha256_hex(json.dumps(tools, sort_keys=True).encode("utf-8")),
            cache_identity=coding_cache_identity,
            provider_compat=provider_compat,
            provider_boundary=checkpoint_boundary,
            inherited_redacted=inherited_redacted,
            code_changed=code_changed,
            verified_after_change=verified_after_change,
            verification_failed=verification_failed,
            no_progress_actions=no_progress_actions,
            budget_new_tokens=budget_new_tokens,
            previous_prompt_tokens=previous_prompt_tokens,
            cumulative_usage=cumulative_usage,
            wall_deadline=absolute_wall_deadline,
        )
        if checkpoint is None:
            raise ContextForkError("summary flush has no checkpoint root")
        checkpoint = _load_epoch_checkpoint(config, checkpoint.checkpoint_ref, expect_task_id=True)
    except Exception as exc:
        failure_reason = str(exc).strip() or exc.__class__.__name__
        failure_reason = _persistence(config).redact_text(failure_reason)
        failure_reason = _cap_utf8(failure_reason, MAX_ENVELOPE_FIELD_CHARS)
        if writer is not None:
            await _emit_compaction_failed(
                writer,
                config,
                request_id=request_id,
                epoch=max(1, prior_epoch),
                reason=failure_reason,
            )
        return (
            False,
            failure_reason,
            (
                base_messages,
                context_continuation,
                current_epoch_checkpoint,
                epoch_count,
                compaction_deferred,
                usage_epoch,
                cumulative_usage,
                budget_new_tokens,
                previous_prompt_tokens,
                previous_usage_source,
                consecutive_compaction_deferrals,
                finalized,
                forced_finalization,
                finalization_grace_used,
                transcript,
            ),
        )

    # Publish only after durable checkpoint creation. Prior summary bytes
    # are shared verbatim; the raw tail disappears from the active prompt.
    # Continue with the live raw trunk held in memory. The checkpoint object
    # and its cache descriptor remain the validated, redacted persisted view.
    base_messages = tuple(copy.deepcopy(new_trunk))
    context_continuation = []
    current_epoch_checkpoint = checkpoint
    epoch_count = checkpoint.epoch
    usage_epoch = checkpoint.epoch
    compaction_deferred = False
    consecutive_compaction_deferrals = 0
    transcript = _sync_context_transcript(base_messages, context_continuation, transcript)
    if writer is not None:
        if local_checkpoint:
            await _emit_context_epoch_advanced(
                writer,
                config,
                request_id=request_id,
                checkpoint=checkpoint,
                folded_from_epoch=prior_epoch,
                reason=rollover_reason,
            )
        else:
            await _emit_context_checkpoint(
                writer,
                config,
                checkpoint,
                request_id=request_id,
            )
    return (
        True,
        None,
        (
            base_messages,
            context_continuation,
            current_epoch_checkpoint,
            epoch_count,
            compaction_deferred,
            usage_epoch,
            cumulative_usage,
            budget_new_tokens,
            previous_prompt_tokens,
            previous_usage_source,
            consecutive_compaction_deferrals,
            finalized,
            forced_finalization,
            finalization_grace_used,
            transcript,
        ),
    )


async def _run_agent_loop(  # pyright: ignore[reportGeneralTypeIssues]
    *,
    config: AgentConfig,
    router: Diffundo,
    tier: ProviderTier,
    model: str,
    model_identity: str = "",
    worktree: Path,
    writer: asyncio.StreamWriter | None,
    stop: threading.Event,
    progress: AgentProgress,
    provider_compat: Mapping[str, tuple[str, str | None]] | None = None,
    provider_boundaries: Mapping[str, Mapping[str, Any]] | None = None,
    run_request_id: str | None = None,
    defer_terminal_checkpoint: bool = False,
    lifecycle_ack_waiters: dict[tuple[str, str], asyncio.Future[dict[str, Any]]] | None = None,
) -> dict[str, Any]:
    """Bounded provider-backed tool loop: one router call per turn, strict
    action parsing, permission checks, tool dispatch, tool_event + checkpoint.

    With ``config.context_fork`` the first prompt reuses a checkpointed epoch
    prefix; with ``config.resume`` the transcript is seeded from a checkpoint
    plus bounded child-result envelopes. A ``context_reuse`` task suspends at
    a successful ``delegate`` boundary with a durable epoch checkpoint.

    Returns a loop outcome dict: status / failure_reason / summary / turn /
    cumulative usage / provider / latency_s / bounded transcript, plus
    ``epoch``/``checkpoint_ref`` for the suspended status.
    """
    if config.budget_window is not None:
        config = replace(config, max_turns=config.budget_window["turn_limit"])
    outcome: dict[str, Any] = {
        "status": "failed",
        "failure_reason": None,
        "requires_commit": config.requires_commit,
        "summary": "",
        "turn": 0,
        "usage": {},
        "provider": None,
        "model": model,
        "latency_s": 0.0,
        "transcript": [],
        "commits_so_far": [],
        "no_progress_actions": 0,
    }
    wall_now_epoch = time.time()
    wall_now_monotonic = time.monotonic()
    absolute_wall_deadline = config.wall_admission_deadline
    if absolute_wall_deadline is None:
        absolute_wall_deadline = wall_now_epoch + config.max_wall_s
    absolute_hard_wall_deadline = config.wall_hard_deadline
    if absolute_hard_wall_deadline is None:
        absolute_hard_wall_deadline = absolute_wall_deadline + WALL_STOP_GRACE_S
    admission_deadline = wall_now_monotonic + max(0.0, absolute_wall_deadline - wall_now_epoch)
    hard_deadline = wall_now_monotonic + max(
        0.0, absolute_hard_wall_deadline - wall_now_epoch
    )
    cumulative_usage: dict[str, int] = {}
    budget_new_tokens = 0
    previous_prompt_tokens = 0
    previous_usage_source: tuple[str, str] | None = None
    soft_cap = (
        int(config.max_tokens * SOFT_TOKEN_CAP_RATIO) if config.max_tokens > 0 else None
    )
    finalization_cap = (
        config.max_tokens
        + max(
            FINAL_SYNTHESIS_MIN_HEADROOM_TOKENS,
            int(config.max_tokens * FINAL_SYNTHESIS_HEADROOM_RATIO),
        )
        if config.max_tokens > 0
        else None
    )
    finalized = False
    forced_finalization = False
    finalization_grace_used = False
    final_synthesis_call = False
    transcript: list[dict[str, Any]] = []
    tools = _exposed_tool_schemas(config)
    redactor = config.redactor or _checkpoint_redactor(config.provider_env_keys)
    repository, branch = _situation_git_identity(worktree)
    situation_events = _initial_situation_events(config, worktree, repository, branch, tools)
    lint_diag = LintDiag()
    budget_usd = _fanout_budget_usd(config.fanout_config)
    progress_detector = _ProgressDetector(
        config.max_no_progress_actions,
        config.progress_window,
    )
    no_progress_actions = 0
    verified_after_change = False
    verification_failed = False
    code_changed = False
    base_messages: tuple[dict[str, Any], ...] | None = None
    context_continuation: list[dict[str, Any]] = []
    continuation_suffix: list[dict[str, Any]] = []
    epoch_count = 0
    current_epoch_checkpoint: ContextCheckpoint | None = None
    compaction_deferred = False
    consecutive_compaction_deferrals = 0
    consecutive_invalid_actions = 0
    usage_epoch: int | None = None
    usage_fork_of: str | None = None
    first_turn = 1
    last_provider: str | None = None
    turn_checkpoint_resumed = False
    inherited_redacted = False
    last_turn_checkpoint: int | None = None
    provider_compat = provider_compat or {}
    provider_boundaries = provider_boundaries or {}

    async def suspended_budget_checkpoint(
        reason: str,
        completed_turn: int,
    ) -> dict[str, Any] | None:
        if stop.is_set():
            return _loop_result(
                outcome, "cancelled", None, completed_turn, cumulative_usage, transcript
            )
        if time.monotonic() >= wall_deadline:
            return _loop_result(
                outcome,
                "failed",
                "wall hard deadline exceeded",
                completed_turn,
                cumulative_usage,
                transcript,
            )
        if (
            writer is None
            or config.checkpoint_root is None
            or completed_turn <= 0
            or reason not in {"token_budget", "wall_clock"}
        ):
            return None
        commits_so_far = outcome.get("commits_so_far", [])
        if not isinstance(commits_so_far, list) or not all(
            isinstance(commit, str) for commit in commits_so_far
        ):
            return None
        path = await _persist_checkpoint(
            writer,
            config,
            completed_turn,
            transcript,
            cumulative_usage,
            commits_so_far,
            compaction_deferred=compaction_deferred,
            consecutive_compaction_deferrals=consecutive_compaction_deferrals,
            suspension_reason=reason,
            code_changed=code_changed,
            no_progress_actions=no_progress_actions,
            budget_new_tokens=budget_new_tokens,
            previous_prompt_tokens=previous_prompt_tokens,
            previous_usage_source=previous_usage_source,
        )
        if stop.is_set():
            return _loop_result(
                outcome, "cancelled", None, completed_turn, cumulative_usage, transcript
            )
        if time.monotonic() >= wall_deadline:
            return _loop_result(
                outcome,
                "failed",
                "wall hard deadline exceeded",
                completed_turn,
                cumulative_usage,
                transcript,
            )
        if path is None:
            return None
        checkpoint_ref = path.resolve().relative_to(config.checkpoint_root.resolve()).as_posix()
        return {
            **outcome,
            "status": TaskStatus.SUSPENDED.value,
            "failure_reason": None,
            "suspension_reason": reason,
            "checkpoint_ref": checkpoint_ref,
            "epoch": completed_turn,
            "turn": completed_turn,
            "usage": cumulative_usage,
            "transcript": transcript,
        }

    resume = config.resume
    standalone_resume = config.budget_window is None and resume is not None
    turn_checkpoint: dict[str, Any] | None = None
    try:
        resume_kind = (
            _resume_checkpoint_kind(resume["checkpoint_ref"]) if resume is not None else None
        )
    except ContextForkError as exc:
        return _loop_result(
            outcome,
            "failed",
            f"context_resume_failed: {exc}",
            0,
            cumulative_usage,
            transcript,
        )
    if resume is not None and resume_kind == "turn":
        try:
            turn_checkpoint = _load_turn_checkpoint(config, resume["checkpoint_ref"])
            if resume["epoch"] != turn_checkpoint["turn"]:
                raise ContextForkError("resume turn does not match checkpoint")
            current_hash = _workspace_hash(worktree)
            if current_hash != turn_checkpoint["workspace_hash"]:
                raise ContextForkError("workspace hash does not match checkpoint")
            transcript = copy.deepcopy(turn_checkpoint["transcript"])
            cumulative_usage = dict(turn_checkpoint["usage"])
            checkpoint_budget_window = turn_checkpoint.get("budget_window")
            if config.fresh_budget_window or standalone_resume:
                # A budget-suspension resume gets a fresh window: cumulative
                # usage stays reported, but this invocation restarts its
                # new-token accounting from zero.
                budget_new_tokens = 0
                previous_prompt_tokens = 0
                previous_usage_source = None
                if config.max_turns > 0 and config.budget_window is None:
                    # Standalone resumes have no supervisor allocation id or
                    # absolute ceiling, so this invocation opens its own turn window.
                    config = replace(
                        config, max_turns=config.max_turns + turn_checkpoint["turn"]
                    )
            elif config.budget_window is not None:
                if (
                    checkpoint_budget_window is not None
                    and checkpoint_budget_window["id"] == config.budget_window["id"]
                ):
                    budget_new_tokens = checkpoint_budget_window["new_tokens"]
                    previous_prompt_tokens = checkpoint_budget_window["previous_prompt_tokens"]
                    source = checkpoint_budget_window["usage_source"]
                    previous_usage_source = tuple(source) if source is not None else None
                else:
                    budget_new_tokens = 0
                    previous_prompt_tokens = 0
                    previous_usage_source = None
            elif checkpoint_budget_window is not None:
                budget_new_tokens = checkpoint_budget_window["new_tokens"]
                previous_prompt_tokens = checkpoint_budget_window["previous_prompt_tokens"]
                source = checkpoint_budget_window["usage_source"]
                previous_usage_source = tuple(source) if source is not None else None
            elif turn_checkpoint.get("suspension_reason") in (
                "compaction",
                "turn_limit",
                "token_budget",
                "wall_clock",
            ):
                # Historical checkpoints do not carry active-window usage.
                budget_new_tokens = 0
                previous_prompt_tokens = 0
                previous_usage_source = None
            else:
                restored_total = _usage_total(cumulative_usage)
                budget_new_tokens = restored_total if restored_total is not None else 0
                restored_prompt = _usage_prompt_tokens(cumulative_usage)
                previous_prompt_tokens = (
                    restored_prompt if restored_prompt is not None else 0
                )
            code_changed = turn_checkpoint["code_changed"]
            progress_detector.restore(transcript)
            no_progress_actions = turn_checkpoint["no_progress_actions"]
            progress_detector.no_progress_actions = no_progress_actions
            outcome["no_progress_actions"] = no_progress_actions
            first_turn = turn_checkpoint["turn"] + 1
            last_turn_checkpoint = turn_checkpoint["turn"]
            turn_checkpoint_resumed = True
            _append_resume_situation_events(
                situation_events,
                config,
                resume["child_results"],
                resume["child_ids"],
            )
            for child_result in resume["child_results"]:
                transcript.append({"role": "user", "content": _child_result_lines(child_result)})
            if resume["rejection_feedback"]:
                transcript.append({"role": "user", "content": resume["rejection_feedback"]})
            compaction_deferred = turn_checkpoint["compaction_deferred"]
            consecutive_compaction_deferrals = turn_checkpoint["consecutive_compaction_deferrals"]
            outcome["commits_so_far"] = turn_checkpoint["commits_so_far"]
        except ContextForkError as exc:
            return _loop_result(
                outcome,
                "failed",
                f"context_resume_failed: {exc}",
                0,
                cumulative_usage,
                transcript,
            )
    elif resume is not None:
        try:
            resume_checkpoint = _load_epoch_checkpoint(
                config, resume["checkpoint_ref"], expect_task_id=True
            )
            if resume["epoch"] != resume_checkpoint.epoch:
                raise ContextForkError("resume epoch does not match checkpoint")
            inherited_redacted = resume_checkpoint.cache_key.redacted
            if resume_checkpoint.cache_key.redacted:
                # Its persisted text is safe for semantic continuation, but
                # its original provider prefix cannot be restored exactly.
                rotate_cache_identity = getattr(router, "rotate_cache_identity", None)
                if callable(rotate_cache_identity):
                    try:
                        rotate_cache_identity()
                    except (RuntimeError, ValueError) as exc:
                        raise ContextForkError(
                            f"redacted checkpoint cache lineage unavailable: {exc}"
                        ) from exc
            else:
                _bind_router_checkpoint_lineage(router, resume_checkpoint, config.task_id)
        except ContextForkError as exc:
            return _loop_result(
                outcome,
                "failed",
                f"context_resume_failed: {exc}",
                0,
                cumulative_usage,
                transcript,
            )
        current_epoch_checkpoint = resume_checkpoint
        base_messages = tuple(copy.deepcopy(resume_checkpoint.full_messages))
        context_continuation = [
            {"role": "user", "content": _child_result_lines(child_result)}
            for child_result in resume["child_results"]
        ]
        if resume["child_results_truncated"]:
            context_continuation.append(
                {
                    "role": "user",
                    "content": "[note: some child results were truncated and omitted]",
                }
            )
        if resume["rejection_feedback"]:
            context_continuation.append({"role": "user", "content": resume["rejection_feedback"]})
        workspace_changed = resume["workspace_changed"]
        code_changed = resume_checkpoint.code_changed or workspace_changed
        verified_after_change = resume_checkpoint.verified_after_change and not workspace_changed
        verification_failed = False if workspace_changed else resume_checkpoint.verification_failed
        no_progress_actions = resume_checkpoint.no_progress_actions
        outcome["no_progress_actions"] = no_progress_actions
        progress_detector.restore(resume_checkpoint.full_messages)
        progress_detector.no_progress_actions = no_progress_actions
        fresh_resume = config.fresh_budget_window or standalone_resume
        budget_new_tokens = 0 if fresh_resume else resume_checkpoint.budget_new_tokens
        previous_prompt_tokens = 0 if fresh_resume else resume_checkpoint.previous_prompt_tokens
        resume_provider = resume_checkpoint.cache_key.provider
        if fresh_resume or resume_checkpoint.cache_key.redacted:
            # Do not charge this semantic continuation against the prior
            # provider-prefix baseline; exact cache reuse is unavailable.
            previous_prompt_tokens = 0
            previous_usage_source = None
        else:
            previous_usage_source = (
                (resume_provider, resume_checkpoint.cache_key.model)
                if isinstance(resume_provider, str) and resume_provider
                else None
            )
        cumulative_usage = dict(resume_checkpoint.cumulative_usage)
        # The worker invocation's RPC deadlines are fresh. Checkpoint timing is
        # historical evidence and never replaces these supervisor deadlines.
        if (
            fresh_resume
            and config.budget_window is None
            and config.max_turns > 0
        ):
            config = replace(
                config, max_turns=config.max_turns + resume_checkpoint.turn
            )
        first_turn = resume_checkpoint.turn + 1
        epoch_count = resume_checkpoint.epoch
        usage_epoch = resume_checkpoint.epoch
        transcript = _sync_context_transcript(base_messages, context_continuation, transcript)
        _append_resume_situation_events(
            situation_events,
            config,
            resume["child_results"],
            resume["child_ids"],
        )
    if config.max_turns > 0 and first_turn > config.max_turns:
        checkpoint_budget_window = (
            turn_checkpoint.get("budget_window") if turn_checkpoint is not None else None
        )
        window = config.budget_window
        if (
            turn_checkpoint_resumed
            and resume is not None
            and last_turn_checkpoint == config.max_turns
            and isinstance(checkpoint_budget_window, dict)
            and isinstance(window, dict)
            and checkpoint_budget_window.get("id") == window.get("id")
            and checkpoint_budget_window.get("turn_limit") == window.get("turn_limit")
            and window.get("turn_limit") == config.max_turns
        ):
            if stop.is_set():
                return _loop_result(
                    outcome,
                    "cancelled",
                    None,
                    last_turn_checkpoint,
                    cumulative_usage,
                    transcript,
                )
            if time.monotonic() >= hard_deadline:
                return _loop_result(
                    outcome,
                    "failed",
                    _phase_failure("wall hard deadline exceeded"),
                    last_turn_checkpoint,
                    cumulative_usage,
                    transcript,
                )
            _require_generation(worktree, config.generation)
            progress.turn = last_turn_checkpoint
            return {
                **_loop_result(
                    outcome,
                    TaskStatus.SUSPENDED.value,
                    None,
                    last_turn_checkpoint,
                    cumulative_usage,
                    transcript,
                ),
                "suspension_reason": "turn_limit",
                "checkpoint_ref": resume["checkpoint_ref"],
                "epoch": last_turn_checkpoint,
            }
        return _loop_result(
            outcome,
            "failed",
            "turn limit exhausted without a matching resumable checkpoint",
            last_turn_checkpoint or first_turn - 1,
            cumulative_usage,
            transcript,
        )
    required_context_mode = config.required_context_mode
    # A resumed task has already loaded its own checkpoint.  The supervisor
    # removes the admission-only fork descriptor before restarting it, so the
    # one-shot required mode must not reject that valid continuation.
    if resume is None and required_context_mode == "trunk" and config.context_fork is None:
        return _loop_result(
            outcome,
            "failed",
            "required context_mode=trunk unavailable: context_fork is missing",
            0,
            cumulative_usage,
            transcript,
        )
    if resume is None and required_context_mode == "semantic" and config.summary_trunk_ref is None:
        return _loop_result(
            outcome,
            "failed",
            "required context_mode=semantic unavailable: summary_trunk_ref is missing",
            0,
            cumulative_usage,
            transcript,
        )

    if (
        resume is None
        and config.context_fork is not None
        and required_context_mode
        in {
            None,
            "trunk",
        }
    ):
        fork_messages, fork_skip = _resolve_fork_prefix(config, tools, model)
        if required_context_mode == "trunk" and fork_skip is not None:
            return _loop_result(
                outcome,
                "failed",
                f"required context_mode=trunk unavailable: {fork_skip}",
                0,
                cumulative_usage,
                transcript,
            )
        if fork_messages is not None:
            try:
                fork_checkpoint = _load_epoch_checkpoint(
                    config, config.context_fork["checkpoint_ref"], expect_task_id=False
                )
            except ContextForkError as exc:  # pragma: no cover - already validated
                fork_skip = str(exc)
            else:
                try:
                    _bind_router_checkpoint_lineage(router, fork_checkpoint, config.task_id)
                except ContextForkError as exc:
                    fork_skip = str(exc)
                else:
                    current_epoch_checkpoint = fork_checkpoint
                    base_messages = tuple(copy.deepcopy(fork_checkpoint.full_messages))
                    context_continuation = [copy.deepcopy(fork_messages[-1])]
                    epoch_count = fork_checkpoint.epoch
                    usage_epoch = fork_checkpoint.epoch
                    usage_fork_of = fork_checkpoint.checkpoint_ref
                    transcript = _sync_context_transcript(
                        base_messages, context_continuation, transcript
                    )
        if required_context_mode == "trunk" and fork_skip is not None:
            return _loop_result(
                outcome,
                "failed",
                f"required context_mode=trunk unavailable: {fork_skip}",
                0,
                cumulative_usage,
                transcript,
            )
        if fork_skip is not None and writer is not None:
            await send(
                writer,
                {
                    "type": "context_fork_skipped",
                    "request_id": run_request_id,
                    "task_id": config.task_id,
                    "generation": config.generation,
                    "reason": _persistence(config).redact_text(fork_skip),
                },
            )

    if (
        resume is None
        and base_messages is None
        and config.summary_trunk_ref is not None
        and required_context_mode != "fresh"
    ):
        try:
            semantic_checkpoint = _load_epoch_checkpoint(
                config, config.summary_trunk_ref, expect_task_id=False
            )
            # Semantic summaries are provider-neutral context.  The loader
            # returns the persisted checkpoint projection, so a redacted
            # checkpoint can safely contribute its already-redacted summary
            # entries.  Exact cache-compatible forks remain rejected above.
            summaries = semantic_summary_messages(semantic_checkpoint.full_messages)
            semantic_prompt = _build_agent_prompt(
                config.task,
                tools,
                summaries,
                model_identity,
                parent_envelope=config.parent_envelope,
                prompt_policy=config.prompt_policy,
            )
            semantic_trunk, semantic_tail = partition_summary_trunk(semantic_prompt["messages"])
            base_messages = tuple(copy.deepcopy(semantic_trunk))
            context_continuation = copy.deepcopy(semantic_tail)
            epoch_count = semantic_checkpoint.epoch
            usage_epoch = semantic_checkpoint.epoch
            usage_fork_of = config.summary_trunk_ref
            transcript = _sync_context_transcript(base_messages, context_continuation, transcript)
        except (ContextForkError, SummaryTrunkError) as exc:
            if required_context_mode == "semantic":
                return _loop_result(
                    outcome,
                    "failed",
                    f"required context_mode=semantic unavailable: {exc}",
                    0,
                    cumulative_usage,
                    transcript,
                )
            if writer is not None:
                await send(
                    writer,
                    {
                        "type": "context_fork_skipped",
                        "request_id": run_request_id,
                        "task_id": config.task_id,
                        "generation": config.generation,
                        "reason": _persistence(config).redact_text(
                            f"semantic summary reuse failed: {exc}"
                        ),
                    },
                )

    # The main agent starts in trunk mode too. The stable head is frozen once;
    # later summaries extend it and the raw working tail remains separate.
    if (
        base_messages is None
        and not turn_checkpoint_resumed
        and config.context_reuse
        and config.checkpoint_root is not None
    ):
        initial_prompt = _build_agent_prompt(
            config.task,
            tools,
            [],
            model_identity,
            parent_envelope=config.parent_envelope,
            prompt_policy=config.prompt_policy,
        )
        initial_trunk, initial_tail = partition_summary_trunk(initial_prompt["messages"])
        base_messages = tuple(copy.deepcopy(initial_trunk))
        context_continuation = copy.deepcopy(initial_tail)
        transcript = _sync_context_transcript(base_messages, context_continuation, transcript)

    wall_deadline = hard_deadline
    # A deferred turn checkpoint owns the whole raw range. Restore it before
    # the first call, rather than truncating it through the legacy prompt path.
    base_messages, context_continuation, transcript = await _maybe_restore_turn_context(
        turn_checkpoint_resumed=turn_checkpoint_resumed,
        compaction_deferred=compaction_deferred,
        base_messages=base_messages,
        context_continuation=context_continuation,
        transcript=transcript,
        config=config,
        tools=tools,
        model_identity=model_identity,
    )
    if turn_checkpoint_resumed and compaction_deferred:
        # Turn checkpoints do not carry an exact cache descriptor or a redaction
        # flag. Never relabel their persisted text as an unredacted exact fork.
        inherited_redacted = True
    try:
        # ``max_turns`` is a hard provider-call limit unless zero requests
        # an unbounded turn count. Finalization must fit within the same
        # bounded turns when a positive limit is configured.
        turn_range = (
            count(first_turn)
            if config.max_turns == 0
            else range(first_turn, config.max_turns + 1)
        )
        for turn in turn_range:
            progress.turn = turn
            progress.status = "working"
            final_synthesis_call = finalized
            # Messages learned only after the provider response (notably the
            # serving-provider fallback correction) are absent from
            # ``sent_prompt``. Preserve them in any checkpoint created from
            # that prompt so exact children/resume never inherit stale routing
            # context after a turn-checkpoint restart.
            post_call_messages: list[dict[str, Any]] = []
            if stop.is_set():
                return _loop_result(
                    outcome, "cancelled", None, turn - 1, cumulative_usage, transcript
                )
            if config.max_tokens > 0 and budget_new_tokens >= config.max_tokens:
                paused = await suspended_budget_checkpoint(
                    "token_budget", last_turn_checkpoint or turn - 1
                )
                if paused is not None:
                    return paused
                return _loop_result(
                    outcome,
                    "failed",
                    "token budget exhausted without a resumable checkpoint",
                    turn - 1,
                    cumulative_usage,
                    transcript,
                )
            if time.monotonic() >= wall_deadline:
                return _loop_result(
                    outcome,
                    "failed",
                    _phase_failure(
                        "wall hard deadline exceeded", final_synthesis=final_synthesis_call
                    ),
                    turn - 1,
                    cumulative_usage,
                    transcript,
                )
            if time.monotonic() >= admission_deadline:
                paused = await suspended_budget_checkpoint(
                    "wall_clock", last_turn_checkpoint or turn - 1
                )
                if paused is not None:
                    return paused
                return _loop_result(
                    outcome,
                    "failed",
                    _phase_failure(
                        "wall admission deadline exceeded", final_synthesis=final_synthesis_call
                    ),
                    turn - 1,
                    cumulative_usage,
                    transcript,
                )
            _require_generation(worktree, config.generation)
            if base_messages is None:
                bounded_transcript = _summarize_transcript(
                    transcript, config.max_transcript_chars, projection=_persistence(config)
                )
                if bounded_transcript != transcript:
                    progress_detector.clear_read_evidence()
                transcript = bounded_transcript
            else:
                if finalized:
                    context_continuation, transcript = _drop_finalization_directive(
                        context_continuation, transcript, base_messages
                    )
                # The tuple is immutable and every message is deep-copied at
                # the prompt boundary. No later turn can rewrite the epoch
                # prefix in place.
                if config.context_reuse:
                    (
                        _folded,
                        compaction_failure,
                        (
                            base_messages,
                            context_continuation,
                            current_epoch_checkpoint,
                            epoch_count,
                            compaction_deferred,
                            usage_epoch,
                            cumulative_usage,
                            budget_new_tokens,
                            previous_prompt_tokens,
                            previous_usage_source,
                            consecutive_compaction_deferrals,
                            finalized,
                            forced_finalization,
                            finalization_grace_used,
                            transcript,
                        ),
                    ) = await _bound_context_continuation(
                        turn,
                        config=config,
                        router=router,
                        tier=tier,
                        model=model,
                        writer=writer,
                        progress=progress,
                        run_request_id=run_request_id,
                        outcome=outcome,
                        tools=tools,
                        budget_usd=budget_usd,
                        absolute_wall_deadline=absolute_wall_deadline,
                        admission_deadline=admission_deadline,
                        wall_deadline=wall_deadline,
                        base_messages=base_messages,
                        context_continuation=context_continuation,
                        current_epoch_checkpoint=current_epoch_checkpoint,
                        inherited_redacted=inherited_redacted,
                        epoch_count=epoch_count,
                        compaction_deferred=compaction_deferred,
                        consecutive_compaction_deferrals=consecutive_compaction_deferrals,
                        usage_epoch=usage_epoch,
                        usage_fork_of=usage_fork_of,
                        cumulative_usage=cumulative_usage,
                        budget_new_tokens=budget_new_tokens,
                        previous_prompt_tokens=previous_prompt_tokens,
                        previous_usage_source=previous_usage_source,
                        no_progress_actions=no_progress_actions,
                        code_changed=code_changed,
                        verified_after_change=verified_after_change,
                        verification_failed=verification_failed,
                        provider_compat=provider_compat,
                        provider_boundaries=provider_boundaries,
                        finalization_cap=finalization_cap,
                        soft_cap=soft_cap,
                        finalized=finalized,
                        forced_finalization=forced_finalization,
                        finalization_grace_used=finalization_grace_used,
                        last_turn_checkpoint=last_turn_checkpoint,
                        transcript=transcript,
                    )
                    if _folded:
                        progress_detector.clear_read_evidence()
                    if isinstance(compaction_failure, _CompactionPause):
                        return _loop_result(
                            {
                                **outcome,
                                "suspension_reason": "compaction",
                                "checkpoint_ref": compaction_failure.checkpoint_ref,
                                "epoch": compaction_failure.turn,
                                "summary": "Work preserved; compaction needs a valid summary.",
                            },
                            "suspended",
                            compaction_failure.reason,
                            compaction_failure.turn,
                            cumulative_usage,
                            transcript,
                        )
                    if isinstance(compaction_failure, _WallPause):
                        paused = await suspended_budget_checkpoint(
                            "wall_clock", last_turn_checkpoint or turn - 1
                        )
                        if paused is not None:
                            return paused
                        return _loop_result(
                            outcome,
                            "failed",
                            "wall admission deadline exceeded without a resumable checkpoint",
                            turn - 1,
                            cumulative_usage,
                            transcript,
                        )
                    if compaction_failure is not None:
                        return _loop_result(
                            outcome,
                            "failed",
                            _phase_failure(
                                f"compaction_failed: {compaction_failure}",
                                final_synthesis=final_synthesis_call,
                            ),
                            turn - 1,
                            cumulative_usage,
                            transcript,
                        )
                if config.max_tokens > 0 and budget_new_tokens >= config.max_tokens:
                    paused = await suspended_budget_checkpoint(
                        "token_budget", last_turn_checkpoint or turn - 1
                    )
                    if paused is not None:
                        return paused
                    return _loop_result(
                        outcome,
                        "failed",
                        "token budget exhausted without a resumable checkpoint",
                        turn - 1,
                        cumulative_usage,
                        transcript,
                    )
                if finalized and not any(
                    message.get("content") == FINAL_SYNTHESIS_DIRECTIVE
                    for message in context_continuation
                ):
                    context_continuation, transcript = _append_context_message(
                        _final_synthesis_message(),
                        base_messages,
                        context_continuation,
                        transcript,
                        config,
                    )
            (
                finalized,
                forced_finalization,
                finalization_grace_used,
                context_continuation,
                transcript,
            ) = _arm_finalization(
                turn,
                turn_limit=False,
                base_messages=base_messages,
                context_continuation=context_continuation,
                transcript=transcript,
                config=config,
                budget_new_tokens=budget_new_tokens,
                soft_cap=soft_cap,
                finalized=finalized,
                forced_finalization=forced_finalization,
                finalization_grace_used=finalization_grace_used,
            )
            if base_messages is None:
                prompt = _build_agent_prompt(
                    config.task,
                    tools,
                    transcript,
                    model_identity,
                    parent_envelope=config.parent_envelope,
                    prompt_policy=config.prompt_policy,
                )
            else:
                prompt = _fork_prompt(base_messages, context_continuation, tools)
            situation_state = _worker_situation_state(
                config=config,
                worktree=worktree,
                repository=repository,
                branch=branch,
                tools=tools,
                events=situation_events,
                model=model,
                last_provider=last_provider,
                turn=turn,
                epoch_count=epoch_count,
                current_epoch_checkpoint=current_epoch_checkpoint,
                base_messages=base_messages,
                context_continuation=context_continuation,
                wall_deadline=wall_deadline,
            )
            situation_frame = _situation_message(situation_state)["content"]
            situation_provenance = _situation_frame_provenance(
                situation_state, situation_frame
            )
            state_message = _context_state_message(
                code_changed=code_changed,
                verified_after_change=verified_after_change,
                verification_failed=verification_failed,
                no_progress_actions=no_progress_actions,
                budget_new_tokens=budget_new_tokens,
                previous_prompt_tokens=previous_prompt_tokens,
                turn=turn,
                context_epoch=epoch_count,
                max_tokens=config.max_tokens,
                situation_frame=situation_frame,
            )
            prompt["messages"].append(state_message)
            # Keep everything already sent until the raw range is folded.
            # Removing the old frame breaks Codex growing-prefix caching even
            # when the messages preceding that frame remain byte-identical.
            context_continuation, transcript = _append_context_message(
                state_message,
                base_messages,
                context_continuation,
                transcript,
                config,
            )
            final_synthesis_call = finalized
            # Keep the object handed to the router immutable for checkpointing.
            # A provider adapter is allowed to normalize its local request, but
            # the epoch must describe the exact object Cambium submitted.
            sent_prompt = copy.deepcopy(prompt)
            remaining_wall_s = wall_deadline - time.monotonic()
            if remaining_wall_s <= 0:
                return _loop_result(
                    outcome,
                    "failed",
                    _phase_failure(
                        "wall hard deadline exceeded", final_synthesis=final_synthesis_call
                    ),
                    turn - 1,
                    cumulative_usage,
                    transcript,
                )
            if time.monotonic() >= admission_deadline:
                paused = await suspended_budget_checkpoint(
                    "wall_clock", last_turn_checkpoint or turn - 1
                )
                if paused is not None:
                    return paused
                return _loop_result(
                    outcome,
                    "failed",
                    "wall admission deadline exceeded without a resumable checkpoint",
                    turn - 1,
                    cumulative_usage,
                    transcript,
                )
            provider_errors: list[ProviderError] = []
            try:
                result = await _call_provider(
                    router.call,
                    progress,
                    tier,
                    prompt,
                    model=model,
                    budget_usd=budget_usd,
                    remaining_wall_s=remaining_wall_s,
                    admission_deadline=admission_deadline,
                    provider_errors=provider_errors,
                )
            except Exception as exc:
                failure_events = _attempt_failure_usage_events(
                    provider_errors,
                    turn=turn,
                    router=router,
                    prompt=sent_prompt,
                    call_kind="agent",
                    situation_provenance=situation_provenance,
                )
                if not failure_events:
                    failure_events = [
                        _failure_usage_event(
                            exc,
                            turn=turn,
                            model=model,
                            router=router,
                            prompt=sent_prompt,
                            call_kind="agent",
                            situation_provenance=situation_provenance,
                        )
                    ]
                budget_failure = (
                    soft_cap is not None
                    and final_synthesis_call
                    and budget_new_tokens >= soft_cap
                )
                wall_failure = time.monotonic() >= wall_deadline
                failure_reason = (
                    "wall hard deadline exceeded"
                    if wall_failure
                    else "token budget exceeded"
                    if budget_failure
                    else _provider_call_failure_reason(exc)
                )
                if writer is not None:
                    for durable_failure in failure_events:
                        await _emit_usage_event(
                            writer,
                            config,
                            durable_failure,
                            epoch=usage_epoch,
                            fork_of=usage_fork_of,
                        )
                for durable_failure in failure_events:
                    _append_situation_event(
                        situation_events,
                        "usage_event",
                        config.task_id,
                        **durable_failure,
                    )
                if stop.is_set():
                    return _loop_result(
                        outcome, "cancelled", None, turn - 1, cumulative_usage, transcript
                    )
                if wall_failure:
                    return _loop_result(
                        outcome,
                        "failed",
                        _phase_failure(failure_reason, final_synthesis=final_synthesis_call),
                        turn - 1,
                        cumulative_usage,
                        transcript,
                    )
                if time.monotonic() >= admission_deadline:
                    paused = await suspended_budget_checkpoint(
                        "wall_clock", last_turn_checkpoint or turn - 1
                    )
                    if paused is not None:
                        return paused
                    failure_reason = (
                        "wall admission deadline exceeded without a resumable checkpoint"
                    )
                return _loop_result(
                    outcome,
                    "failed",
                    _phase_failure(failure_reason, final_synthesis=final_synthesis_call),
                    turn - 1,
                    cumulative_usage,
                    transcript,
                )
            declared_model = router.declared_model(result.provider)
            if declared_model and result.model != declared_model:
                return _loop_result(
                    outcome,
                    "failed",
                    _phase_failure(
                        "provider response model mismatch",
                        final_synthesis=final_synthesis_call,
                    ),
                    turn - 1,
                    cumulative_usage,
                    transcript,
                )
            _bind_router_provider(router, result, config.task_id)
            fallback_origin = getattr(result, "fell_back_from", None)
            if isinstance(fallback_origin, str) and result.provider != last_provider:
                outcome["fell_back_from"] = fallback_origin
                outcome["model"] = result.model
                correction = {
                    "role": "user",
                    "content": _bounded_text(
                        f"Note: the assigned provider was unavailable; the provider "
                        f"serving this turn is {result.provider}/{result.model}.",
                        MAX_OBSERVATION_BYTES,
                    ),
                }
                if base_messages is None:
                    transcript.append(correction)
                    post_call_messages.append(copy.deepcopy(correction))
                else:
                    context_continuation.append(correction)
                    transcript = _sync_context_transcript(
                        base_messages, context_continuation, transcript
                    )
            invalid_usage_fields = _invalid_usage_fields(result.usage)
            if invalid_usage_fields:
                return _loop_result(
                    outcome,
                    "failed",
                    _phase_failure(
                        "provider usage contains invalid token counts",
                        final_synthesis=final_synthesis_call,
                    ),
                    turn - 1,
                    cumulative_usage,
                    transcript,
                )
            total = _usage_total(result.usage)
            if total is None:
                return _loop_result(
                    outcome,
                    "failed",
                    _phase_failure(
                        "provider usage missing usable token counts",
                        final_synthesis=final_synthesis_call,
                    ),
                    turn - 1,
                    cumulative_usage,
                    transcript,
                )
            attempt_failure_events = _attempt_failure_usage_events(
                provider_errors,
                turn=turn,
                router=router,
                prompt=sent_prompt,
                call_kind="agent",
                situation_provenance=situation_provenance,
            )
            if writer is not None:
                for failure_event in attempt_failure_events:
                    await _emit_usage_event(
                        writer,
                        config,
                        failure_event,
                        epoch=usage_epoch,
                        fork_of=usage_fork_of,
                    )
                await _emit_usage_event(
                    writer,
                    config,
                    _success_usage_event(
                        result,
                        turn,
                        prompt=sent_prompt,
                        call_kind="agent",
                        situation_provenance=situation_provenance,
                    ),
                    epoch=usage_epoch,
                    fork_of=usage_fork_of,
                )
            for failure_event in attempt_failure_events:
                _append_situation_event(
                    situation_events,
                    "usage_event",
                    config.task_id,
                    **failure_event,
                )
            _record_situation_usage(
                situation_events,
                config,
                result,
                turn,
                situation_provenance=situation_provenance,
            )
            cumulative_usage = _accumulate_usage(cumulative_usage, result.usage)
            usage_source = (result.provider, result.model)
            if previous_usage_source != usage_source:
                previous_prompt_tokens = 0
            usage_charge, previous_prompt_tokens = _usage_budget_charge(
                result.usage, previous_prompt_tokens
            )
            previous_usage_source = usage_source
            budget_new_tokens += usage_charge
            if stop.is_set():
                return _loop_result(
                    outcome, "cancelled", None, turn - 1, cumulative_usage, transcript
                )
            last_provider = result.provider
            try:
                result, action = _parse_provider_action(result)
            except ValueError as exc:
                response_content = result.content if isinstance(result.content, str) else ""
                assistant_content = _bounded_text(response_content, MAX_ACTION_CONTENT_BYTES)
                if not assistant_content:
                    assistant_content = "[invalid action omitted]"
                invalid_messages = [
                    {"role": "assistant", "content": assistant_content},
                    {
                        "role": "user",
                        "content": _bounded_text(
                            f"invalid action: {exc}. If native function tools are present, call "
                            "them through the native tool channel instead of writing a tool JSON "
                            "object. Otherwise return exactly one JSON object. Textual tool "
                            "actions use "
                            '{"calls":[{"name":"TOOL","arguments":{}}]}; put every tool '
                            "field inside arguments. Batch only independent work. JSON-escape "
                            "string values. For completion, use the native finish control when "
                            "present (summary and objective_met arguments); otherwise return "
                            f"exactly {FINISH_ACTION_EXAMPLE}, not a tool call or calls envelope. "
                            "No prose or markdown.",
                            MAX_OBSERVATION_BYTES,
                        ),
                    },
                ]
                phase = getattr(result, "assistant_phase", None)
                if phase in {"commentary", "final_answer"}:
                    invalid_messages[0]["phase"] = phase
                for invalid_message in invalid_messages:
                    context_continuation, transcript = _append_context_message(
                        invalid_message,
                        base_messages,
                        context_continuation,
                        transcript,
                        config,
                    )
                base_messages, context_continuation, transcript = await _maybe_restore_turn_context(
                    turn_checkpoint_resumed=turn_checkpoint_resumed,
                    compaction_deferred=compaction_deferred,
                    base_messages=base_messages,
                    context_continuation=context_continuation,
                    transcript=transcript,
                    config=config,
                    tools=tools,
                    model_identity=model_identity,
                )
                (
                    finalized,
                    forced_finalization,
                    finalization_grace_used,
                    context_continuation,
                    transcript,
                ) = _arm_finalization(
                    turn,
                    base_messages=base_messages,
                    context_continuation=context_continuation,
                    transcript=transcript,
                    config=config,
                    budget_new_tokens=budget_new_tokens,
                    soft_cap=soft_cap,
                    finalized=finalized,
                    forced_finalization=forced_finalization,
                    finalization_grace_used=finalization_grace_used,
                )
                consecutive_invalid_actions += 1
                stalled = _observe_progress(progress_detector, response_content)
                no_progress_actions = progress_detector.no_progress_actions
                outcome["no_progress_actions"] = no_progress_actions
                if writer is not None:
                    # Preserve the failed response and repair feedback too, not
                    # only the last valid tool call. This is existing history,
                    # not a new trace store or another model request.
                    await _persist_checkpoint(
                        writer,
                        config,
                        turn,
                        transcript,
                        cumulative_usage,
                        [],
                        compaction_deferred=compaction_deferred,
                        consecutive_compaction_deferrals=consecutive_compaction_deferrals,
                        code_changed=code_changed,
                        no_progress_actions=no_progress_actions,
                        budget_new_tokens=budget_new_tokens,
                        previous_prompt_tokens=previous_prompt_tokens,
                        previous_usage_source=previous_usage_source,
                    )
                    last_turn_checkpoint = turn
                    await send(
                        writer,
                        {
                            "type": "invalid_action",
                            "task_id": config.task_id,
                            "generation": config.generation,
                            "turn": turn,
                            "error": _cap_utf8(
                                _persistence(config).redact_text(str(exc)), MAX_ENVELOPE_FIELD_CHARS
                            ),
                            "consecutive_invalid_actions": consecutive_invalid_actions,
                        },
                    )
                if consecutive_invalid_actions >= MAX_CONSECUTIVE_INVALID_ACTIONS:
                    return _loop_result(
                        outcome,
                        "failed",
                        f"agent emitted {consecutive_invalid_actions} consecutive invalid actions",
                        turn,
                        cumulative_usage,
                        transcript,
                    )
                if stalled and not _finalization_due(
                    turn, finalized, budget_new_tokens, soft_cap, config
                ):
                    return _no_progress_failure(
                        outcome, no_progress_actions, turn, cumulative_usage, transcript
                    )
                if config.max_tokens > 0 and budget_new_tokens >= config.max_tokens:
                    paused = await suspended_budget_checkpoint("token_budget", turn)
                    if paused is not None:
                        return paused
                    return _loop_result(
                        outcome,
                        "failed",
                        "token budget exhausted without a resumable checkpoint",
                        turn,
                        cumulative_usage,
                        transcript,
                    )
                continue
            consecutive_invalid_actions = 0
            action_message = _canonical_action_message(action, _persistence(config))
            phase = getattr(result, "assistant_phase", None)
            if phase in {"commentary", "final_answer"}:
                action_message["phase"] = phase
            # Budget pressure is advice, not a finish-only tool gate. The
            # bounded loop and wall/token limits still own termination.
            tool_calls = action["calls"] if action["type"] == "tool_call" else []
            if action["type"] != "tool_call":
                stalled = _observe_progress(progress_detector, action=action)
                no_progress_actions = progress_detector.no_progress_actions
                outcome["no_progress_actions"] = no_progress_actions
                if stalled and not _finalization_due(
                    turn, finalized, budget_new_tokens, soft_cap, config
                ):
                    return _no_progress_failure(
                        outcome, no_progress_actions, turn, cumulative_usage, transcript
                    )
            if action["type"] == "finish":
                if base_messages is None:
                    transcript.append(action_message)
                else:
                    context_continuation.append(action_message)
                    transcript = _sync_context_transcript(
                        base_messages, context_continuation, transcript
                    )
                base_messages, context_continuation, transcript = await _maybe_restore_turn_context(
                    turn_checkpoint_resumed=turn_checkpoint_resumed,
                    compaction_deferred=compaction_deferred,
                    base_messages=base_messages,
                    context_continuation=context_continuation,
                    transcript=transcript,
                    config=config,
                    tools=tools,
                    model_identity=model_identity,
                )
                response_text = action["summary"]
                summary_text = _user_summary(response_text, _persistence(config))
                if not action["objective_met"]:
                    incomplete = {
                        **outcome,
                        "summary": summary_text,
                        "response": response_text,
                        "terminal_action": _terminal_action_record(action, _persistence(config)),
                    }
                    reason = (
                        "forced finalization: investigation incomplete, no changes made"
                        if forced_finalization and not code_changed
                        else "finish declared objective_met=false"
                    )
                    return _loop_result(
                        incomplete,
                        "failed",
                        reason,
                        turn,
                        cumulative_usage,
                        transcript,
                    )
                # Tool exit status is evidence, not a proof of task correctness.
                # Keep it in the transcript; do not require a ritual shell call.
                if finalized:
                    context_continuation, transcript = _drop_finalization_directive(
                        context_continuation, transcript, base_messages
                    )

                # Finishing saves an exact checkpoint, not another paid summary.
                # The next consumer folds only if its working set needs it.
                terminal_provider = result.provider
                terminal_boundary = provider_boundaries.get(result.provider)
                terminal_compat = provider_compat
                terminal_messages = _strip_finalization_directive(
                    copy.deepcopy(sent_prompt["messages"])
                )
                terminal_suffix = [
                    *copy.deepcopy(post_call_messages),
                    copy.deepcopy(action_message),
                ]
                if base_messages is not None:
                    terminal_messages = copy.deepcopy(list(base_messages))
                    terminal_suffix = copy.deepcopy(context_continuation)
                if config.context_reuse:
                    epoch_count += 1
                    terminal_epoch = {
                        "turn": turn,
                        "epoch": epoch_count,
                        "provider_messages": terminal_messages,
                        "continuation_suffix": terminal_suffix,
                        "provider": terminal_provider,
                        "model": result.model,
                        "cache_identity": _router_cache_identity(router),
                        "tools_sha256": _sha256_hex(
                            json.dumps(tools, sort_keys=True).encode("utf-8")
                        ),
                        "provider_compat": terminal_compat,
                        "provider_boundary": terminal_boundary,
                        "inherited_redacted": inherited_redacted,
                        "code_changed": code_changed,
                        "verified_after_change": verified_after_change,
                        "verification_failed": verification_failed,
                        "no_progress_actions": no_progress_actions,
                        "budget_new_tokens": budget_new_tokens,
                        "previous_prompt_tokens": previous_prompt_tokens,
                        "cumulative_usage": cumulative_usage,
                        "wall_deadline": absolute_wall_deadline,
                    }
                    if defer_terminal_checkpoint:
                        outcome["_terminal_epoch"] = terminal_epoch
                    else:
                        terminal_checkpoint = await asyncio.to_thread(
                            _write_epoch_checkpoint, config, **terminal_epoch
                        )
                        if terminal_checkpoint is not None and writer is not None:
                            await _emit_context_checkpoint(
                                writer,
                                config,
                                terminal_checkpoint,
                                request_id=run_request_id,
                            )
                return {
                    **outcome,
                    "status": "succeeded",
                    "summary": summary_text,
                    "response": response_text,
                    "terminal_action": _terminal_action_record(action, _persistence(config)),
                    "turn": turn,
                    "usage": cumulative_usage,
                    "provider": terminal_provider,
                    "latency_s": max(0.0, float(result.latency_s)),
                    "transcript": transcript,
                    "compaction_deferred": compaction_deferred,
                    "consecutive_compaction_deferrals": consecutive_compaction_deferrals,
                }
            if tool_calls:
                denials: list[str | None] = []
                for tool_call in tool_calls:
                    name = tool_call["name"]
                    arguments = tool_call["arguments"]
                    denial = _permission_denied(name, arguments, config)
                    if denial is None and name == "run_shell" and not config.shell_permission:
                        denial = "permission_denied:shell"
                    denials.append(denial)
                if any(denial is not None for denial in denials):
                    if writer is not None:
                        for index, (call, denial) in enumerate(
                            zip(tool_calls, denials, strict=True)
                        ):
                            await _emit_tool_event(
                                writer,
                                config,
                                call["name"],
                                call["arguments"],
                                turn,
                                ToolResult(
                                    ok=False,
                                    error=denial or "batch contained a denied action",
                                ),
                                batch_index=index,
                            )
                    batch_messages: list[dict[str, Any]] = [action_message]
                    for call, denial in zip(tool_calls, denials, strict=True):
                        tool_result = ToolResult(
                            ok=False,
                            error=denial or "not executed: batch contained a denied action",
                        )
                        batch_messages.append(
                            {
                                "role": "user",
                                "content": _tool_observation(
                                    call["name"], tool_result, _persistence(config)
                                ),
                            }
                        )
                    if base_messages is None:
                        transcript.extend(batch_messages)
                    else:
                        context_continuation.extend(copy.deepcopy(batch_messages))
                        transcript = _sync_context_transcript(
                            base_messages, context_continuation, transcript
                        )
                    if any(not _is_evidence_read_call(call) for call in tool_calls):
                        stalled = _observe_progress(
                            progress_detector,
                            action=action,
                            tool_results=[
                                (
                                    call,
                                    False,
                                    denial or "not executed: batch contained a denied action",
                                )
                                for call, denial in zip(tool_calls, denials, strict=True)
                            ],
                        )
                        no_progress_actions = progress_detector.no_progress_actions
                        outcome["no_progress_actions"] = no_progress_actions
                        if stalled and not _finalization_due(
                            turn, finalized, budget_new_tokens, soft_cap, config
                        ):
                            return _no_progress_failure(
                                outcome,
                                no_progress_actions,
                                turn,
                                cumulative_usage,
                                transcript,
                            )
                    (
                        base_messages,
                        context_continuation,
                        transcript,
                ) = await _maybe_restore_turn_context(
                        turn_checkpoint_resumed=turn_checkpoint_resumed,
                        compaction_deferred=compaction_deferred,
                        base_messages=base_messages,
                        context_continuation=context_continuation,
                        transcript=transcript,
                        config=config,
                        tools=tools,
                        model_identity=model_identity,
                    )
                    (
                        finalized,
                        forced_finalization,
                        finalization_grace_used,
                        context_continuation,
                        transcript,
                    ) = _arm_finalization(
                        turn,
                        base_messages=base_messages,
                        context_continuation=context_continuation,
                        transcript=transcript,
                        config=config,
                        budget_new_tokens=budget_new_tokens,
                        soft_cap=soft_cap,
                        finalized=finalized,
                        forced_finalization=forced_finalization,
                        finalization_grace_used=finalization_grace_used,
                    )
                    if writer is not None and time.monotonic() < wall_deadline:
                        await _persist_checkpoint(
                            writer,
                            config,
                            turn,
                            transcript,
                            cumulative_usage,
                            [],
                            compaction_deferred=compaction_deferred,
                            consecutive_compaction_deferrals=consecutive_compaction_deferrals,
                            code_changed=code_changed,
                            no_progress_actions=no_progress_actions,
                            budget_new_tokens=budget_new_tokens,
                            previous_prompt_tokens=previous_prompt_tokens,
                            previous_usage_source=previous_usage_source,
                        )
                        last_turn_checkpoint = turn
                    if stop.is_set():
                        return _loop_result(
                            outcome, "cancelled", None, turn - 1, cumulative_usage, transcript
                        )
                    if time.monotonic() >= wall_deadline:
                        return _loop_result(
                            outcome,
                            "failed",
                            _phase_failure(
                                "wall hard deadline exceeded",
                                final_synthesis=final_synthesis_call,
                            ),
                            turn,
                            cumulative_usage,
                            transcript,
                        )
                    if config.max_tokens > 0 and budget_new_tokens >= config.max_tokens:
                        paused = await suspended_budget_checkpoint("token_budget", turn)
                        if paused is not None:
                            return paused
                        return _loop_result(
                            outcome,
                            "failed",
                            "token budget exhausted without a resumable checkpoint",
                            turn,
                            cumulative_usage,
                            transcript,
                        )
                    if time.monotonic() >= admission_deadline:
                        paused = await suspended_budget_checkpoint("wall_clock", turn)
                        if paused is not None:
                            return paused
                        return _loop_result(
                            outcome,
                            "failed",
                            "wall admission deadline exceeded without a resumable checkpoint",
                            turn,
                            cumulative_usage,
                            transcript,
                        )
                    progress.tool = None
                    continue
                if stop.is_set():
                    return _loop_result(
                        outcome, "cancelled", None, turn - 1, cumulative_usage, transcript
                    )

                batch_results: list[tuple[str, dict[str, Any], ToolResult]] = []
                successful_delegate: dict[str, Any] | None = None
                batch_cancelled = False
                batch_deadline_exceeded = False
                parallel_shell_batch = len(tool_calls) > 1 and all(
                    is_parallel_shell_call(tool_call) for tool_call in tool_calls
                )
                if time.monotonic() >= wall_deadline:
                    batch_deadline_exceeded = True
                if not batch_deadline_exceeded and parallel_shell_batch:
                    progress.tool = f"parallel×{len(tool_calls)}"
                    with ToolContext(
                        worktree,
                        lint=lint_diag,
                        redactor=redactor,
                        projection=_persistence(config),
                        hard_deadline=wall_deadline,
                        policy=ToolPermissionPolicy(
                            shell=config.shell_permission,
                            network=config.network_permission,
                        ),
                        progress=None,
                    ) as ctx:
                        try:
                            if writer is not None and lifecycle_ack_waiters is not None:
                                for batch_index, tool_call in enumerate(tool_calls):
                                    await _await_tool_lifecycle_ack(
                                        writer,
                                        config,
                                        tool_call["name"],
                                        turn,
                                        batch_index,
                                        len(tool_calls),
                                        "started",
                                        lifecycle_ack_waiters,
                                    )
                            shell_results = await run_shell_batch(tool_calls, ctx)
                        finally:
                            progress.tool = None
                    for tool_call, tool_result in zip(tool_calls, shell_results, strict=True):
                        name = tool_call["name"]
                        arguments = tool_call["arguments"]
                        batch_results.append((name, arguments, tool_result))
                    verification_failed = any(not tool_result.ok for tool_result in shell_results)
                    verified_after_change = not verification_failed
                elif not batch_deadline_exceeded and not all(
                    tool_call["name"] in _CONCURRENT_TOOL_NAMES for tool_call in tool_calls
                ):
                    for tool_call in tool_calls:
                        if stop.is_set():
                            batch_cancelled = True
                            progress.tool = None
                            break
                        if time.monotonic() >= wall_deadline:
                            batch_deadline_exceeded = True
                            progress.tool = None
                            break
                        name = tool_call["name"]
                        arguments = tool_call["arguments"]
                        progress.tool = name
                        progress_sink = (
                            _tool_progress_callback(writer, config, name, turn)
                            if writer is not None and name in {"run_shell", "git_op"}
                            else None
                        )
                        with ToolContext(
                            worktree,
                            lint=lint_diag,
                            redactor=redactor,
                            projection=_persistence(config),
                            hard_deadline=wall_deadline,
                            policy=ToolPermissionPolicy(
                                shell=config.shell_permission,
                                network=config.network_permission,
                            ),
                            progress=progress_sink,
                        ) as ctx:
                            try:
                                tool_result = await _run_tool_with_lifecycle(
                                    name,
                                    arguments,
                                    ctx,
                                    writer=writer,
                                    config=config,
                                    turn=turn,
                                    batch_index=len(batch_results),
                                    batch_size=len(tool_calls),
                                    ack_waiters=lifecycle_ack_waiters,
                                )
                            finally:
                                progress.tool = None
                                if progress_sink is not None:
                                    await cast(Any, progress_sink).flush()
                        if name == "delegate" and tool_result.ok:
                            successful_delegate = arguments
                            if writer is not None:
                                await _emit_delegated_child(
                                    writer, config, arguments, request_id=run_request_id
                                )
                        if tool_result.ok:
                            if name in ("write_file", "edit_file"):
                                code_changed = True
                                verified_after_change = False
                                verification_failed = False
                            elif name == "run_shell":
                                verified_after_change = True
                                verification_failed = False
                        elif name == "run_shell":
                            verification_failed = True
                            verified_after_change = False
                        batch_results.append((name, arguments, tool_result))
                elif not batch_deadline_exceeded:
                    progress.tool = (
                        tool_calls[0]["name"]
                        if len(tool_calls) == 1
                        else f"parallel×{len(tool_calls)}"
                    )
                    with ToolContext(
                        worktree,
                        lint=lint_diag,
                        redactor=redactor,
                        projection=_persistence(config),
                        hard_deadline=wall_deadline,
                        policy=ToolPermissionPolicy(
                            shell=config.shell_permission,
                            network=config.network_permission,
                        ),
                        progress=None,
                    ) as ctx:
                        try:
                            gathered = await asyncio.gather(
                                *(
                                    run_tool(tool_call["name"], tool_call["arguments"], ctx)
                                    for tool_call in tool_calls
                                ),
                                return_exceptions=True,
                            )
                        finally:
                            progress.tool = None
                    for tool_call, gathered_result in zip(tool_calls, gathered, strict=True):
                        name = tool_call["name"]
                        arguments = tool_call["arguments"]
                        if isinstance(gathered_result, asyncio.CancelledError):
                            raise gathered_result
                        if isinstance(gathered_result, Exception):
                            tool_result = ToolResult(
                                ok=False,
                                error=f"{name} failed: {gathered_result}",
                            )
                        else:
                            tool_result = cast(ToolResult, gathered_result)
                        batch_results.append((name, arguments, tool_result))

                batch_deadline_exceeded = batch_deadline_exceeded or any(
                    "hard wall deadline" in (tool_result.error or "")
                    for _, _, tool_result in batch_results
                )
                for batch_index, (name, _arguments, tool_result) in enumerate(batch_results):
                    _record_situation_tool(
                        situation_events,
                        config,
                        name,
                        tool_result,
                        turn,
                        batch_index=batch_index,
                    )
                batch_messages = [action_message]
                progress_tool_results: list[tuple[Mapping[str, Any], bool, str]] = []
                for name, _arguments, tool_result in batch_results:
                    observation_content = _tool_observation(name, tool_result, _persistence(config))
                    # Match restore(): evidence is the bounded observation the
                    # model sees, including its visible truncation/artifact data.
                    result_content = observation_content.partition("\n")[2]
                    progress_tool_results.append(
                        ({"name": name, "arguments": _arguments}, tool_result.ok, result_content)
                    )
                    observation = {"role": "user", "content": observation_content}
                    batch_messages.append(observation)
                if batch_cancelled:
                    batch_messages.extend(
                        {"role": "user", "content": "not executed: batch cancelled"}
                        for _tool_call in tool_calls[len(batch_results) :]
                    )
                elif batch_deadline_exceeded:
                    batch_messages.extend(
                        {
                            "role": "user",
                            "content": "not executed: task hard wall deadline exceeded",
                        }
                        for _tool_call in tool_calls[len(batch_results) :]
                    )
                continuation_suffix = [
                    *copy.deepcopy(post_call_messages),
                    *copy.deepcopy(batch_messages),
                ]
                if base_messages is None:
                    transcript.extend(batch_messages)
                else:
                    context_continuation.extend(copy.deepcopy(batch_messages))
                    transcript = _sync_context_transcript(
                        base_messages, context_continuation, transcript
                    )
                tool_stall_pending = False
                stalled = _observe_progress(
                    progress_detector,
                    action=action,
                    tool_results=progress_tool_results,
                )
                no_progress_actions = progress_detector.no_progress_actions
                outcome["no_progress_actions"] = no_progress_actions
                tool_stall_pending = stalled and not _finalization_due(
                    turn, finalized, budget_new_tokens, soft_cap, config
                )
                base_messages, context_continuation, transcript = await _maybe_restore_turn_context(
                    turn_checkpoint_resumed=turn_checkpoint_resumed,
                    compaction_deferred=compaction_deferred,
                    base_messages=base_messages,
                    context_continuation=context_continuation,
                    transcript=transcript,
                    config=config,
                    tools=tools,
                    model_identity=model_identity,
                )
                if progress_detector.repeated_evidence:
                    repeat_directive = (
                        REPEATED_EVIDENCE_FINALIZATION_DIRECTIVE
                        if _finalization_due(
                            turn, finalized, budget_new_tokens, soft_cap, config
                        )
                        else REPEATED_EVIDENCE_DIRECTIVE
                    )
                    context_continuation, transcript = _append_context_message(
                        {"role": "user", "content": repeat_directive},
                        base_messages,
                        context_continuation,
                        transcript,
                        config,
                    )
                    progress_detector.mark_repeat_warning_sent()
                (
                    finalized,
                    forced_finalization,
                    finalization_grace_used,
                    context_continuation,
                    transcript,
                ) = _arm_finalization(
                    turn,
                    base_messages=base_messages,
                    context_continuation=context_continuation,
                    transcript=transcript,
                    config=config,
                    budget_new_tokens=budget_new_tokens,
                    soft_cap=soft_cap,
                    finalized=finalized,
                    forced_finalization=forced_finalization,
                    finalization_grace_used=finalization_grace_used,
                )
                if writer is not None:
                    for batch_index, (name, arguments, tool_result) in enumerate(batch_results):
                        await _emit_tool_event(
                            writer,
                            config,
                            name,
                            arguments,
                            turn,
                            tool_result,
                            batch_index=batch_index,
                        )
                        await _finish_tool_lifecycle(
                            writer,
                            config,
                            name,
                            turn,
                            batch_index,
                            len(tool_calls),
                            tool_result,
                            lifecycle_ack_waiters,
                        )
                    batch_deadline_exceeded = batch_deadline_exceeded or (
                        time.monotonic() >= wall_deadline
                    )
                    if (batch_results or batch_cancelled) and not batch_deadline_exceeded:
                        await _persist_checkpoint(
                            writer,
                            config,
                            turn,
                            transcript,
                            cumulative_usage,
                            [],
                            compaction_deferred=compaction_deferred,
                            consecutive_compaction_deferrals=consecutive_compaction_deferrals,
                            code_changed=code_changed,
                            no_progress_actions=no_progress_actions,
                            budget_new_tokens=budget_new_tokens,
                            previous_prompt_tokens=previous_prompt_tokens,
                            previous_usage_source=previous_usage_source,
                        )
                        last_turn_checkpoint = turn
                        batch_deadline_exceeded = time.monotonic() >= wall_deadline
                else:
                    batch_deadline_exceeded = batch_deadline_exceeded or (
                        time.monotonic() >= wall_deadline
                    )
                if stop.is_set() or batch_cancelled:
                    return _loop_result(
                        outcome, "cancelled", None, turn - 1, cumulative_usage, transcript
                    )
                if batch_deadline_exceeded:
                    return _loop_result(
                        outcome,
                        "failed",
                        _phase_failure(
                            "wall hard deadline exceeded", final_synthesis=final_synthesis_call
                        ),
                        turn,
                        cumulative_usage,
                        transcript,
                    )
                if config.max_tokens > 0 and budget_new_tokens >= config.max_tokens:
                    paused = await suspended_budget_checkpoint("token_budget", turn)
                    if paused is not None:
                        return paused
                    return _loop_result(
                        outcome,
                        "failed",
                        "token budget exhausted without a resumable checkpoint",
                        turn,
                        cumulative_usage,
                        transcript,
                    )
                if time.monotonic() >= admission_deadline:
                    paused = await suspended_budget_checkpoint("wall_clock", turn)
                    if paused is not None:
                        return paused
                    return _loop_result(
                        outcome,
                        "failed",
                        "wall admission deadline exceeded without a resumable checkpoint",
                        turn,
                        cumulative_usage,
                        transcript,
                    )
                if tool_stall_pending:
                    return _no_progress_failure(
                        outcome, no_progress_actions, turn, cumulative_usage, transcript
                    )
                if config.context_reuse and successful_delegate is not None and not finalized:
                    batch_checkpoint: ContextCheckpoint | None = None
                    batch_checkpoint_was_emitted = False
                    if (
                        base_messages is not None
                        and config.checkpoint_root is not None
                        and any(
                            name == "delegate"
                            and value.ok
                            and args["spec"]["context_mode"] == "semantic"
                            for name, args, value in batch_results
                        )
                    ):
                        pre_fold_checkpoint = current_epoch_checkpoint
                        (
                            _folded,
                            compaction_failure,
                            (
                                base_messages,
                                context_continuation,
                                current_epoch_checkpoint,
                                epoch_count,
                                compaction_deferred,
                                usage_epoch,
                                cumulative_usage,
                                budget_new_tokens,
                                previous_prompt_tokens,
                                previous_usage_source,
                                consecutive_compaction_deferrals,
                                finalized,
                                forced_finalization,
                                finalization_grace_used,
                                transcript,
                            ),
                        ) = await _bound_context_continuation(
                            turn,
                            force=True,
                            config=config,
                            router=router,
                            tier=tier,
                            model=model,
                            writer=writer,
                            progress=progress,
                            run_request_id=run_request_id,
                            outcome=outcome,
                            tools=tools,
                            budget_usd=budget_usd,
                            absolute_wall_deadline=absolute_wall_deadline,
                            admission_deadline=admission_deadline,
                            wall_deadline=wall_deadline,
                            base_messages=base_messages,
                            context_continuation=context_continuation,
                            current_epoch_checkpoint=current_epoch_checkpoint,
                            inherited_redacted=inherited_redacted,
                            epoch_count=epoch_count,
                            compaction_deferred=compaction_deferred,
                            consecutive_compaction_deferrals=consecutive_compaction_deferrals,
                            usage_epoch=usage_epoch,
                            usage_fork_of=usage_fork_of,
                            cumulative_usage=cumulative_usage,
                            budget_new_tokens=budget_new_tokens,
                            previous_prompt_tokens=previous_prompt_tokens,
                            previous_usage_source=previous_usage_source,
                            no_progress_actions=no_progress_actions,
                            code_changed=code_changed,
                            verified_after_change=verified_after_change,
                            verification_failed=verification_failed,
                            provider_compat=provider_compat,
                            provider_boundaries=provider_boundaries,
                            finalization_cap=finalization_cap,
                            soft_cap=soft_cap,
                            finalized=finalized,
                            forced_finalization=forced_finalization,
                            finalization_grace_used=finalization_grace_used,
                            last_turn_checkpoint=last_turn_checkpoint,
                            transcript=transcript,
                        )
                        if _folded:
                            progress_detector.clear_read_evidence()
                        if config.max_tokens > 0 and budget_new_tokens >= config.max_tokens:
                            paused = await suspended_budget_checkpoint("token_budget", turn)
                            if paused is not None:
                                return paused
                            return _loop_result(
                                outcome,
                                "failed",
                                "token budget exhausted without a resumable checkpoint",
                                turn,
                                cumulative_usage,
                                transcript,
                            )
                        if isinstance(compaction_failure, _WallPause):
                            paused = await suspended_budget_checkpoint("wall_clock", turn)
                            if paused is not None:
                                return paused
                            return _loop_result(
                                outcome,
                                "failed",
                                "wall admission deadline exceeded without a resumable checkpoint",
                                turn,
                                cumulative_usage,
                                transcript,
                            )
                        if compaction_failure is not None:
                            return _loop_result(
                                outcome,
                                "failed",
                                f"compaction_failed: {compaction_failure}",
                                turn,
                                cumulative_usage,
                                transcript,
                            )
                        if not _folded:
                            return _loop_result(
                                outcome,
                                "failed",
                                "compaction_failed: semantic delegate requires a new context "
                                "checkpoint",
                                turn,
                                cumulative_usage,
                                transcript,
                            )
                        batch_checkpoint = current_epoch_checkpoint
                        if batch_checkpoint is None or (
                            pre_fold_checkpoint is not None
                            and batch_checkpoint.checkpoint_ref
                            == pre_fold_checkpoint.checkpoint_ref
                        ):
                            return _loop_result(
                                outcome,
                                "failed",
                                "compaction_failed: semantic delegate requires a new context "
                                "checkpoint",
                                turn,
                                cumulative_usage,
                                transcript,
                            )
                        batch_checkpoint_was_emitted = batch_checkpoint is not None
                    if batch_checkpoint is None:
                        epoch_count += 1
                        if base_messages is None:
                            continuation_suffix = [
                                *continuation_suffix,
                                _context_state_message(
                                    code_changed=code_changed,
                                    verified_after_change=verified_after_change,
                                    verification_failed=verification_failed,
                                    no_progress_actions=no_progress_actions,
                                    budget_new_tokens=budget_new_tokens,
                                    previous_prompt_tokens=previous_prompt_tokens,
                                    turn=turn,
                                    context_epoch=epoch_count,
                                    max_tokens=config.max_tokens,
                                ),
                            ]
                        batch_checkpoint = await asyncio.to_thread(
                            _write_epoch_checkpoint,
                            config,
                            turn=turn,
                            epoch=epoch_count,
                            provider_messages=copy.deepcopy(
                                list(base_messages)
                                if base_messages is not None
                                else sent_prompt["messages"]
                            ),
                            continuation_suffix=copy.deepcopy(
                                context_continuation
                                if base_messages is not None
                                else continuation_suffix
                            ),
                            provider=result.provider,
                            model=result.model,
                            tools_sha256=_sha256_hex(
                                json.dumps(tools, sort_keys=True).encode("utf-8")
                            ),
                            cache_identity=_router_cache_identity(router),
                            provider_compat=provider_compat,
                            provider_boundary=provider_boundaries.get(result.provider),
                            inherited_redacted=inherited_redacted,
                            code_changed=code_changed,
                            verified_after_change=verified_after_change,
                            verification_failed=verification_failed,
                            no_progress_actions=no_progress_actions,
                            budget_new_tokens=budget_new_tokens,
                            previous_prompt_tokens=previous_prompt_tokens,
                            cumulative_usage=cumulative_usage,
                            wall_deadline=absolute_wall_deadline,
                        )
                    if batch_checkpoint is not None:
                        # The checkpoint event records whether persistence
                        # redacted the content; exact fork/cache paths keep
                        # rejecting that flag independently.
                        if writer is not None and not batch_checkpoint_was_emitted:
                            await _emit_context_checkpoint(
                                writer, config, batch_checkpoint, request_id=run_request_id
                            )
                        return {
                            **outcome,
                            "status": TaskStatus.SUSPENDED.value,
                            "turn": turn,
                            "usage": cumulative_usage,
                            "provider": batch_checkpoint.cache_key.provider or result.provider,
                            "latency_s": max(0.0, float(result.latency_s)),
                            "transcript": transcript,
                            "epoch": batch_checkpoint.epoch,
                            "checkpoint_ref": batch_checkpoint.checkpoint_ref,
                            "compaction_deferred": compaction_deferred,
                            "consecutive_compaction_deferrals": consecutive_compaction_deferrals,
                        }
                continue

        if config.max_turns > 0:
            if writer is not None and config.checkpoint_root is not None:
                await _persist_checkpoint(
                    writer,
                    config,
                    turn,
                    transcript,
                    cumulative_usage,
                    outcome.get("commits_so_far", []),
                    compaction_deferred=compaction_deferred,
                    consecutive_compaction_deferrals=consecutive_compaction_deferrals,
                    suspension_reason="turn_limit",
                    code_changed=code_changed,
                    no_progress_actions=no_progress_actions,
                    budget_new_tokens=budget_new_tokens,
                    previous_prompt_tokens=previous_prompt_tokens,
                    previous_usage_source=previous_usage_source,
                )
                return {
                    **outcome,
                    "status": TaskStatus.SUSPENDED.value,
                    "failure_reason": None,
                    "suspension_reason": "turn_limit",
                    "checkpoint_ref": f"{_safe_task_id(config.task_id)}/turn-{turn:03d}.json",
                    "epoch": turn,
                    "turn": turn,
                    "usage": cumulative_usage,
                    "transcript": transcript,
                }
            return _loop_result(
                outcome,
                "failed",
                f"no terminal action before turn limit ({config.max_turns})",
                progress.turn,
                cumulative_usage,
                transcript,
            )
        raise AssertionError("unbounded agent loop exited without a terminal condition")
    except ContextForkError as exc:
        reason = str(exc).strip() or "context continuation failed"
        return _loop_result(
            outcome,
            "failed",
            _phase_failure(reason, final_synthesis=final_synthesis_call),
            progress.turn,
            cumulative_usage,
            transcript,
        )
    except GenerationFenceError as exc:
        return _loop_result(
            outcome, "failed", str(exc), progress.turn, cumulative_usage, transcript
        )


async def _do_provider_work(
    run: dict[str, Any],
    config: AgentConfig,
    stop: threading.Event,
    writer: asyncio.StreamWriter | None,
    progress: AgentProgress,
    lifecycle_ack_waiters: dict[tuple[str, str], asyncio.Future[dict[str, Any]]] | None = None,
) -> dict[str, Any]:
    worktree = Path(run["worktree_path"]).resolve()
    session_root = Path(run["scratch_repo"]).resolve().parent
    if not worktree.is_relative_to(session_root):
        return _loop_failure_outcome(
            {
                "status": "failed",
                "failure_reason": (
                    f"worktree_path {worktree} outside session scratch root {session_root}"
                ),
                "requires_commit": config.requires_commit,
            }
        )
    if not worktree.exists():
        return _loop_failure_outcome(
            {
                "status": "failed",
                "failure_reason": f"worker worktree is missing: {worktree}",
                "requires_commit": config.requires_commit,
            }
        )
    try:
        fanout_config = cast(dict[str, Any], config.fanout_config)
        router, tier, model, model_identity = _provider_router(
            fanout_config,
            assigned_provider=config.assigned_provider,
            authorized_providers=config.authorized_providers,
            authorized_providers_explicit=config.authorized_providers_explicit,
            debt=config.debt,
            task_id=config.task_id,
            requirements=config.requirements,
        )
    except Exception as exc:
        failure_reason = f"provider routing failed: {exc.__class__.__name__}"
        if isinstance(exc, AllProvidersFailed) and str(exc.last_error) == (
            "authorized_providers explicitly empty"
        ):
            failure_reason = "authorized_providers explicitly empty"
        return _loop_failure_outcome(
            {
                "status": "failed",
                "failure_reason": failure_reason,
                "requires_commit": config.requires_commit,
            }
        )
    provider_compat: dict[str, tuple[str, str | None]] = {}
    provider_boundaries: dict[str, dict[str, Any]] = {}
    consecutive_degradations = 0
    for _attempt in range(MAX_CONSECUTIVE_PROVIDER_BOUNDARY_DEGRADATIONS):
        try:
            provider_path = _provider_path()
            configured_providers = load_providers(provider_path)
        except Exception as exc:
            consecutive_degradations += 1
            provider_compat = {}
            provider_boundaries = {}
            if writer is not None:
                await _emit_provider_boundary_degraded(writer, config, run, exc)
            if consecutive_degradations >= MAX_CONSECUTIVE_PROVIDER_BOUNDARY_DEGRADATIONS:
                return _loop_failure_outcome(
                    {
                        "status": "failed",
                        "failure_reason": "provider boundary degraded too many times",
                        "requires_commit": config.requires_commit,
                    }
                )
            continue
        for provider in configured_providers:
            try:
                name = provider.name
                compatibility = (provider.protocol.value, provider.reasoning_effort)
                boundary = _provider_boundary(config, provider, provider_config_path=provider_path)
            except Exception as exc:
                consecutive_degradations += 1
                if writer is not None:
                    await _emit_provider_boundary_degraded(writer, config, run, exc)
                if consecutive_degradations >= MAX_CONSECUTIVE_PROVIDER_BOUNDARY_DEGRADATIONS:
                    return _loop_failure_outcome(
                        {
                            "status": "failed",
                            "failure_reason": "provider boundary degraded too many times",
                            "requires_commit": config.requires_commit,
                        }
                    )
                continue
            provider_compat[name] = compatibility
            provider_boundaries[name] = boundary
            consecutive_degradations = 0
        break
    worker_identity = secrets.token_hex(16)
    loop_outcome = await _run_agent_loop(
        config=config,
        router=router,
        tier=tier,
        model=model,
        model_identity=model_identity,
        worktree=worktree,
        writer=writer,
        stop=stop,
        progress=progress,
        provider_compat=provider_compat,
        provider_boundaries=provider_boundaries,
        run_request_id=run.get("request_id"),
        defer_terminal_checkpoint=True,
        lifecycle_ack_waiters=lifecycle_ack_waiters,
    )
    loop_status = loop_outcome["status"]
    if (
        loop_status == "suspended"
        and loop_outcome.get("suspension_reason")
        in {"compaction", "turn_limit", "token_budget", "wall_clock"}
    ):
        # Do not stage/commit a partially completed task. Its checkpoint binds
        # the intact workspace; only explicit continuation may run it again.
        outcome = _loop_failure_outcome(loop_outcome)
        metadata = _cumulative_provider_metadata(loop_outcome)
        if metadata is not None:
            outcome["provider_metadata"] = metadata
        return outcome
    if loop_status not in {"succeeded", TaskStatus.SUSPENDED.value}:
        return _loop_failure_outcome(loop_outcome)
    outcome = await asyncio.to_thread(
        _finalize_worktree,
        run=run,
        config=config,
        worktree=worktree,
        generation=config.generation,
        worker_identity=worker_identity,
        stop=stop,
        loop_outcome=loop_outcome,
    )
    # ``stop`` may be set while the synchronous finalizer is staging or
    # committing.  Re-check before publishing the outcome so a cancellation
    # racing finalization can never become a successful terminal result.
    if stop.is_set() and outcome.get("status") == TaskStatus.SUCCEEDED.value:
        outcome["status"] = TaskStatus.CANCELLED.value
        outcome["failure_reason"] = "task cancelled during finalization"
    if loop_status == TaskStatus.SUSPENDED.value and outcome["status"] == "succeeded":
        epoch = loop_outcome.get("epoch")
        checkpoint_ref = loop_outcome.get("checkpoint_ref")
        if type(epoch) is not int or epoch <= 0 or not isinstance(checkpoint_ref, str):
            return _loop_failure_outcome(
                {
                    "status": "failed",
                    "failure_reason": "suspension snapshot has no context checkpoint",
                }
            )
        outcome.update(
            status=TaskStatus.SUSPENDED.value,
            failure_reason=None,
            epoch=epoch,
            checkpoint_ref=checkpoint_ref,
            summary=loop_outcome.get("summary", "")[:MAX_SUMMARY_CHARS],
        )
        response = loop_outcome.get("response")
        if isinstance(response, str) and response:
            outcome["response"] = response
    if stop.is_set() and outcome.get("status") in {
        TaskStatus.SUCCEEDED.value,
        TaskStatus.SUSPENDED.value,
    }:
        outcome["status"] = TaskStatus.CANCELLED.value
        outcome["failure_reason"] = "task cancelled during finalization"
    final_checkpoint = outcome.pop("_checkpoint_path", None)
    terminal_checkpoint = outcome.pop("_context_checkpoint", None)
    if writer is not None and final_checkpoint is not None:
        await _emit_checkpoint(
            writer,
            config,
            loop_outcome.get("turn", 0),
            Path(final_checkpoint),
            outcome.get("commits", []),
        )
    if writer is not None and terminal_checkpoint is not None:
        await _emit_context_checkpoint(
            writer, config, terminal_checkpoint, request_id=run.get("request_id")
        )
    if stop.is_set() and outcome.get("status") in {
        TaskStatus.SUCCEEDED.value,
        TaskStatus.SUSPENDED.value,
    }:
        outcome["status"] = TaskStatus.CANCELLED.value
        outcome["failure_reason"] = "task cancelled before terminal result"
    return outcome


def _finalize_worktree(
    *,
    run: dict[str, Any],
    config: AgentConfig,
    worktree: Path,
    generation: int,
    worker_identity: str,
    stop: threading.Event,
    loop_outcome: dict[str, Any],
) -> dict[str, Any]:
    """Stage the agent's changed files (excluding ``.cambium/``) and make at
    most ONE fenced worker-owned commit with generation + identity trailers.
    A clean worktree succeeds as a no-op only when ``requires_commit`` is false
    and HEAD still resolves to the base commit; such a true no-op receives no
    empty commit and writes no ordinary final checkpoint. Returns the
    result-envelope shape: model summary +
    cumulative safe provider metadata.

    The commit message, envelope, state paths, and provider metadata are all
    worker-authored; no model-controlled value reaches any of them.
    """
    outcome: dict[str, Any] = {
        "status": "failed",
        "failure_reason": None,
        "requires_commit": config.requires_commit,
        "commits": [],
        "files_changed": [],
        "diff": "",
        "diff_truncated": False,
        "summary": loop_outcome.get("summary", "")[:MAX_SUMMARY_CHARS],
    }
    response = loop_outcome.get("response")
    if isinstance(response, str) and response:
        outcome["response"] = response
    provider_metadata = _cumulative_provider_metadata(loop_outcome)
    if provider_metadata is not None:
        outcome["provider_metadata"] = provider_metadata
    terminal_action = loop_outcome.get("terminal_action")
    if isinstance(terminal_action, dict):
        outcome["terminal_action"] = dict(terminal_action)

    def _write_terminal_epoch() -> ContextCheckpoint | None:
        terminal_epoch = loop_outcome.get("_terminal_epoch")
        if not config.context_reuse or not isinstance(terminal_epoch, dict):
            return None
        return _write_epoch_checkpoint(config, **terminal_epoch)

    try:
        if stop.is_set():
            outcome["status"] = "cancelled"
            return outcome
        _require_generation(worktree, generation)
        scratch = Path(run["scratch_repo"]).resolve()
        base_commit = config.base_commit
        if not base_commit:
            rc, base, err = git("rev-parse", "main", cwd=scratch)
            if rc != 0:
                outcome["failure_reason"] = f"no main branch in scratch repo: {err}"
                return outcome
            base_commit = base
        rc, head_sha, err = git("rev-parse", "HEAD", cwd=worktree)
        if rc != 0:
            outcome["failure_reason"] = f"cannot resolve worktree HEAD: {err}"
            return outcome
        _require_generation(worktree, generation)
        status_proc = subprocess.run(
            [
                "git",
                "-c",
                "core.hooksPath=/dev/null",
                "status",
                "--porcelain=v1",
                "--untracked-files=all",
                "--ignored=matching",
                "-z",
            ],
            cwd=worktree,
            capture_output=True,
            text=True,
            env=scrub_environment(),
        )
        if status_proc.returncode != 0:
            outcome["failure_reason"] = f"git status failed: {status_proc.stderr.strip()}"
            return outcome
        changed: list[str] = []
        unstaged: list[str] = []
        ignored: list[str] = []
        records = iter(status_proc.stdout.split("\0"))
        for record in records:
            if not record:
                continue
            path = record[3:] if len(record) > 3 else ""
            paths = [path]
            if any(code in {"R", "C"} for code in record[:2]):
                paths.append(next(records, ""))
            excluded = any(
                item == ".cambium" or item.startswith(".cambium/") or is_cache_artifact_path(item)
                for item in paths
            )
            # Commit consumes the entire index, including paths skipped below.
            # Fail without resetting the index or deleting the worker's data.
            if excluded and record[0] not in {" ", "?", "!"}:
                outcome["failure_reason"] = (
                    "worktree contains a staged excluded artifact; refusing to publish"
                )
                return outcome
            if not path or excluded:
                continue
            if record[:2] == "!!":
                ignored.append(path)
                continue
            changed.append(path)
            # Already-staged deletions have no remaining path for git add.
            if record[1] != " ":
                unstaged.append(path)
        # A provider can commit directly (e.g. via permitted shell): HEAD then
        # no longer matches the base commit, whether or not the worktree is
        # dirty. Never publish such unfenced commits — the fenced-commit path
        # would stack a fenced commit on top of them and the supervisor would
        # merge both. Resolve the base once and require worktree HEAD to equal
        # it on every publish path.
        rc, resolved_base, err = git(
            "rev-parse", "--verify", f"{base_commit}^{{commit}}", cwd=worktree
        )
        if rc != 0:
            outcome["failure_reason"] = f"cannot resolve base_commit {base_commit}: {err}"
            return outcome
        if head_sha != resolved_base:
            outcome["failure_reason"] = (
                f"worktree HEAD {head_sha} advanced beyond base_commit "
                f"{resolved_base}; refusing to publish unverified changes"
            )
            return outcome
        if ignored:
            outcome["failure_reason"] = (
                f"worktree contains ignored changes {ignored!r}; refusing to publish "
                "unverified changes"
            )
            return outcome
        workspace_differs = bool(changed)
        if not workspace_differs and config.requires_commit:
            for diff_args in (
                ("diff", "--quiet", resolved_base),
                ("diff", "--cached", "--quiet", resolved_base),
            ):
                diff_rc, _diff, diff_err = git(*diff_args, cwd=worktree)
                if diff_rc == 1:
                    workspace_differs = True
                elif diff_rc != 0:
                    outcome["failure_reason"] = (
                        f"git diff failed while checking base_commit: {diff_err}"
                    )
                    return outcome
        if not changed:
            if config.requires_commit:
                outcome["failure_reason"] = (
                    "requires_commit unmet"
                    if workspace_differs
                    else "requires_commit unmet: no changes"
                )
                return outcome
            _require_generation(worktree, generation)
            terminal_checkpoint = _write_terminal_epoch()
            # True no-op: no ordinary final checkpoint is written. The summary
            # stays in the envelope, while context reuse still records the
            # terminal provider-turn boundary.
            outcome.update(
                status="succeeded",
                failure_reason=None,
                commits=[],
                files_changed=[],
                diff="",
                diff_truncated=False,
                summary=(loop_outcome.get("summary") or f"completed {config.task_id}")[
                    :MAX_SUMMARY_CHARS
                ],
            )
            if terminal_checkpoint is not None:
                outcome["_context_checkpoint"] = terminal_checkpoint
            return outcome
        for path in unstaged:
            _require_generation(worktree, generation)
            rc, _out, err = _fenced_git(worktree, generation, "add", "--", path, cwd=worktree)
            if rc != 0:
                outcome["failure_reason"] = (
                    "requires_commit unmet"
                    if config.requires_commit
                    else f"git add failed for {path}: {err}"
                )
                return outcome
        _require_generation(worktree, generation)
        rc, _out, err = _fenced_git(
            worktree,
            generation,
            "commit",
            "-m",
            f"cambium-agent: {config.task_id}",
            "-m",
            f"Cambium-Worker-Generation: {generation}\nCambium-Worker-Identity: {worker_identity}",
            cwd=worktree,
        )
        if rc != 0:
            outcome["failure_reason"] = (
                "requires_commit unmet" if config.requires_commit else f"commit failed: {err}"
            )
            return outcome
        sha_rc, sha, sha_err = git("rev-parse", "HEAD", cwd=worktree)
        if sha_rc != 0 or sha == resolved_base:
            outcome["failure_reason"] = (
                "requires_commit unmet"
                if config.requires_commit
                else f"cannot resolve committed HEAD: {sha_err}"
            )
            return outcome
        _rc, diff, _err = git("diff", f"{resolved_base}..HEAD", cwd=worktree)
        diff, diff_truncated = cap_diff(diff)
        _require_generation(worktree, generation)
        final_checkpoint = _write_checkpoint_file(
            config,
            loop_outcome.get("turn", 0),
            loop_outcome.get("transcript", []),
            loop_outcome.get("usage", {}),
            [sha],
            compaction_deferred=bool(loop_outcome.get("compaction_deferred", False)),
            consecutive_compaction_deferrals=int(
                loop_outcome.get("consecutive_compaction_deferrals", 0)
            ),
            code_changed=True,
            no_progress_actions=int(loop_outcome.get("no_progress_actions", 0)),
        )
        terminal_checkpoint = _write_terminal_epoch()
        outcome.update(
            status="succeeded",
            failure_reason=None,
            commits=[sha],
            files_changed=changed,
            diff=diff,
            diff_truncated=diff_truncated,
            summary=(loop_outcome.get("summary") or f"completed {config.task_id}")[
                :MAX_SUMMARY_CHARS
            ],
        )
        if final_checkpoint is not None:
            outcome["_checkpoint_path"] = str(final_checkpoint)
        if terminal_checkpoint is not None:
            outcome["_context_checkpoint"] = terminal_checkpoint
        return outcome
    except GenerationFenceError as exc:
        outcome["failure_reason"] = str(exc)
        return outcome
    except (OSError, subprocess.SubprocessError) as exc:
        outcome["failure_reason"] = f"task crashed: {exc}"
        return outcome


async def _heartbeat_loop(
    writer: asyncio.StreamWriter,
    task_id: str,
    generation: int,
    stop: threading.Event,
    progress: AgentProgress | None = None,
    interval_s: float = HEARTBEAT_INTERVAL_S,
) -> None:
    next_heartbeat = 0.0
    published_phase: str | None = None
    published_tail: str | None = None
    published_revision = 0
    published_progress: tuple[Any, ...] | None = None
    last_phase_emit = float("-inf")
    drain_ok = True
    while not stop.is_set():
        now = time.monotonic()
        heartbeat_due = now >= next_heartbeat
        progress_due = False
        provider = model = None
        cache_hit: bool | None = None
        tool = progress.tool if progress is not None else None
        if progress is not None:
            phase, tail, revision, provider, model, cache_hit = progress.phase_snapshot()
            visible_progress = (phase, tail, provider, model, cache_hit, tool)
            changed = visible_progress != published_progress
            repeated_phase_due = (
                phase is not None
                and revision > published_revision
                and now - last_phase_emit >= PHASE_HEARTBEAT_INTERVAL_S
            )
            progress_due = changed or repeated_phase_due
            if progress_due:
                published_progress = visible_progress
                published_phase, published_tail = phase, tail
                published_revision = revision
                last_phase_emit = now
        if not heartbeat_due and not progress_due:
            await asyncio.sleep(min(0.05, next_heartbeat - now))
            continue
        turn = progress.turn if progress is not None else 0
        status = progress.status if progress is not None else "working"
        heartbeat: dict[str, Any] = {
            "type": "heartbeat",
            "task_id": task_id,
            "generation": generation,
            "turn": turn,
            "tool": tool,
            "status": status,
            "monotonic_ms": _monotonic_ms(),
        }
        if published_phase is not None:
            heartbeat["phase"] = published_phase
            heartbeat["phase_revision"] = published_revision
            if published_tail:
                heartbeat["tail"] = published_tail
        if provider:
            heartbeat["provider"] = provider
        if model:
            heartbeat["model"] = model
        if type(cache_hit) is bool:
            heartbeat["provider_cache_hit"] = cache_hit
        write_message(writer, heartbeat)
        try:
            if drain_ok:
                # The only guarded drain: a backpressured transport pauses
                # the heartbeat at most once for this bound, then the loop
                # keeps writing without waiting. Never inside a tool's
                # timeout path.
                await asyncio.wait_for(writer.drain(), _HEARTBEAT_DRAIN_TIMEOUT_S)
        except (TimeoutError, OSError, ConnectionError):
            drain_ok = False
        if heartbeat_due:
            next_heartbeat = time.monotonic() + interval_s
        if stop.is_set():
            # Observed the stop flag right after this send: exit at the safe
            # point (between iterations) instead of starting another send.
            break
        # Sleep in short slices so stop is observed promptly even when the
        # configured interval is large; the send cadence stays ~interval_s.
        if heartbeat_due:
            await asyncio.sleep(min(0.05, max(0.0, next_heartbeat - time.monotonic())))


async def _emit_proposed_children(
    writer: asyncio.StreamWriter, run: dict[str, Any], task_id: str
) -> None:
    """Emit one ``propose_child`` wire message per declared child proposal.

    The proposal set is read from the run payload's ``proposed_children``
    (declared by the caller in the plan spec; deterministic, no model
    autonomy): each entry is ``{"child_task_id", "kind", "spec"}``. Every
    message carries a fresh ``request_id`` so the supervisor can correlate the
    resulting ``child_admitted`` / ``child_rejected`` events. Emitted after
    the task body finishes and before the result envelope, so the supervisor
    can admit children as soon as the parent's terminal envelope is known.

    A malformed proposal set is a plan-spec defect, not silently skippable:
    it raises :class:`ChildProposalError` so the task fails closed instead of
    dropping revisions.
    """
    proposals = run.get("proposed_children")
    if proposals is None:
        return
    if not isinstance(proposals, list):
        raise ChildProposalError(
            f"proposed_children must be a list, got {type(proposals).__name__}"
        )
    for index, proposal in enumerate(proposals):
        if not isinstance(proposal, dict):
            raise ChildProposalError(
                f"proposed_children[{index}] must be an object, got {type(proposal).__name__}"
            )
        child_task_id = proposal.get("child_task_id")
        kind = proposal.get("kind")
        child_spec = proposal.get("spec")
        if not isinstance(child_task_id, str) or not child_task_id:
            raise ChildProposalError(
                f"proposed_children[{index}].child_task_id must be a non-empty string"
            )
        if not isinstance(kind, str) or not kind:
            raise ChildProposalError(f"proposed_children[{index}].kind must be a non-empty string")
        if not isinstance(child_spec, dict):
            raise ChildProposalError(f"proposed_children[{index}].spec must be an object")
        await send(
            writer,
            {
                "type": "propose_child",
                "request_id": make_request_id("propose"),
                "parent_task_id": task_id,
                "child_task_id": child_task_id,
                "kind": kind,
                "spec": child_spec,
            },
        )


async def _emit_delegated_child(
    writer: asyncio.StreamWriter,
    config: AgentConfig,
    arguments: dict[str, Any],
    *,
    request_id: str | None = None,
) -> None:
    """Emit the ``propose_child`` wire message for one model ``delegate`` call.

    Mirrors ``_emit_proposed_children``'s message shape exactly (type,
    fresh ``request_id``, parent_task_id, child_task_id, kind, spec). The
    supervisor buffers the proposal per parent and validates/admits it at
    this task's terminal envelope; the tool result is emitted before this
    message so the model's observation stays bounded and independent.
    """
    await send(
        writer,
        {
            "type": "propose_child",
            "request_id": make_request_id("propose"),
            "parent_task_id": config.task_id,
            "child_task_id": arguments["child_task_id"],
            "kind": arguments["kind"],
            "spec": arguments["spec"],
        },
    )


async def _run_task(
    writer: asyncio.StreamWriter,
    run: dict[str, Any],
    task_id: str,
    generation: int,
    stop: threading.Event,
    config: AgentConfig,
    lifecycle_ack_waiters: dict[tuple[str, str], asyncio.Future[dict[str, Any]]] | None = None,
) -> dict[str, Any]:
    """Run the task body with heartbeats; returns the terminal outcome."""
    started_at = time.time()
    run_rid = run["request_id"]
    progress = AgentProgress()

    hb = asyncio.create_task(
        _heartbeat_loop(writer, task_id, generation, stop, progress, config.heartbeat_interval_s)
    )
    cancellation_requested = False
    try:
        outcome = await do_work(
            run,
            stop,
            config=config,
            writer=writer,
            progress=progress,
            lifecycle_ack_waiters=lifecycle_ack_waiters,
        )
        cancellation_requested = bool(getattr(stop, "_cambium_cancel_requested", False))
    finally:
        stop.set()
        # Heartbeat stop: the write is enqueued synchronously and atomically,
        # but cancel() between the write and its drain could leave the next
        # (result) message written against a mid-drain heartbeat. Never cancel
        # mid-send: set the stop flag and let the loop observe it at its safe
        # point (after the in-flight send completes, before the next one).
        # A hard cancel is only a fallback if the loop fails to drain promptly.
        try:
            await asyncio.wait_for(hb, timeout=config.heartbeat_interval_s + 1.0)
        except (TimeoutError, asyncio.CancelledError):
            hb.cancel()
            try:
                await hb
            except asyncio.CancelledError:
                pass
    if cancellation_requested and outcome.get("status") in {
        TaskStatus.SUCCEEDED.value,
        TaskStatus.SUSPENDED.value,
    }:
        outcome["status"] = TaskStatus.CANCELLED.value
        outcome["failure_reason"] = "task cancelled before terminal result"
    outcome["request_id"] = run_rid
    outcome["task_id"] = task_id
    outcome["generation"] = generation
    outcome["requires_commit"] = config.requires_commit
    outcome["started_at"] = started_at
    outcome["ended_at"] = time.time()
    await _emit_proposed_children(writer, run, task_id)
    if _external_stop_requested(stop) and outcome.get("status") in {
        TaskStatus.SUCCEEDED.value,
        TaskStatus.SUSPENDED.value,
    }:
        outcome["status"] = TaskStatus.CANCELLED.value
        outcome["failure_reason"] = "task cancelled before terminal result"
    projection = _persistence(config)
    outcome["_persistence_fragments"] = projection.fragments
    for field in ("diff", "failure_reason", "summary"):
        value = outcome.get(field)
        if isinstance(value, str):
            outcome[field] = projection.redact_text(value)
    terminal_action = outcome.get("terminal_action")
    if isinstance(terminal_action, Mapping):
        outcome["terminal_action"] = _project_action(terminal_action, projection)
    return outcome


def _exit_reason(status: str) -> str:
    return {
        "succeeded": "done",
        "failed": "failed",
        "cancelled": "cancelled",
        TaskStatus.SUSPENDED.value: "suspended",
    }.get(status, "failed")


def _bounded_result_strings(value: Any) -> list[str]:
    """Bound result list items before they cross the worker wire boundary."""
    if not isinstance(value, list | tuple):
        return []
    return [
        _cap_utf8(item, MAX_ENVELOPE_FIELD_CHARS)
        for item in value[:MAX_ENVELOPE_ITEMS]
        if isinstance(item, str)
    ]


async def _emit_result_envelope(writer: asyncio.StreamWriter, outcome: dict[str, Any]) -> None:
    status = outcome["status"]
    raw_diff = outcome.get("diff", "")
    diff, diff_truncated = cap_diff(raw_diff) if isinstance(raw_diff, str) else ("", False)
    raw_summary = outcome.get("summary", "")
    summary = _cap_utf8(raw_summary, MAX_SUMMARY_CHARS) if isinstance(raw_summary, str) else ""
    raw_failure_reason = outcome.get("failure_reason")
    failure_reason = (
        _cap_utf8(raw_failure_reason, MAX_ENVELOPE_FIELD_CHARS)
        if isinstance(raw_failure_reason, str)
        else None
    )
    envelope = {
        "type": "result_envelope",
        "request_id": outcome["request_id"],
        "task_id": outcome["task_id"],
        "generation": outcome["generation"],
        "status": status,
        "exit_code": _exit_code_for(status),
        "commits": _bounded_result_strings(outcome.get("commits", [])),
        "files_changed": _bounded_result_strings(outcome.get("files_changed", [])),
        "diff": diff,
        "diff_truncated": bool(outcome.get("diff_truncated", False)) or diff_truncated,
        "summary": summary,
        "failure_reason": failure_reason,
        "started_at": outcome.get("started_at"),
        "ended_at": outcome.get("ended_at"),
    }
    response_chunk_count = outcome.get("response_chunk_count")
    response_bytes = outcome.get("response_bytes")
    if (
        isinstance(response_chunk_count, int)
        and not isinstance(response_chunk_count, bool)
        and 0 < response_chunk_count <= MAX_RESPONSE_CHUNKS
        and isinstance(response_bytes, int)
        and not isinstance(response_bytes, bool)
        and 0 < response_bytes <= MAX_RESPONSE_TOTAL_BYTES
    ):
        envelope["response_chunk_count"] = response_chunk_count
        envelope["response_bytes"] = response_bytes
    if status == TaskStatus.SUSPENDED.value:
        epoch = outcome.get("epoch")
        checkpoint_ref = outcome.get("checkpoint_ref")
        if epoch is not None:
            envelope["epoch"] = epoch
        if checkpoint_ref is not None:
            envelope["checkpoint_ref"] = checkpoint_ref
        if outcome.get("suspension_reason") in {
            "compaction",
            "turn_limit",
            "token_budget",
            "wall_clock",
        }:
            envelope["suspension_reason"] = outcome["suspension_reason"]
    salvage_ref = outcome.get("salvage_ref")
    if isinstance(salvage_ref, str) and salvage_ref:
        envelope["salvage_ref"] = _cap_utf8(salvage_ref, MAX_ENVELOPE_FIELD_CHARS)
    if status == TaskStatus.SUCCEEDED.value or "requires_commit" in outcome:
        envelope["requires_commit"] = bool(outcome.get("requires_commit", False))
    provider_metadata = outcome.get("provider_metadata")
    if isinstance(provider_metadata, dict):
        envelope["provider_metadata"] = provider_metadata
    terminal_action = outcome.get("terminal_action")
    if isinstance(terminal_action, Mapping):
        envelope["terminal_action"] = _terminal_action_record(terminal_action)
    await send(writer, envelope)


async def _emit_response_chunks(writer: asyncio.StreamWriter, outcome: dict[str, Any]) -> None:
    """Emit a finish response before its bounded terminal result envelope.

    Chunk identity is the run request plus task/generation fence.  Chunks are
    contiguous and zero-based; only the final chunk carries ``final=true``.
    The result envelope receives count/byte metadata after all chunks queue so
    the supervisor can reject gaps, duplicates, and incomplete responses.
    """
    response = outcome.get("response")
    if not isinstance(response, str) or not response:
        return
    chunks = _split_response_chunks(response)
    if not chunks:
        return
    request_id = outcome.get("request_id")
    task_id = outcome.get("task_id")
    generation = outcome.get("generation")
    if not isinstance(request_id, str) or not request_id:
        raise ValueError("response chunk request_id is missing")
    if not isinstance(task_id, str) or not task_id:
        raise ValueError("response chunk task_id is missing")
    if isinstance(generation, bool) or not isinstance(generation, int) or generation <= 0:
        raise ValueError("response chunk generation is invalid")
    response_bytes = len(response.encode("utf-8"))
    # Only offsets cross IPC, not a credential registry. Match the complete
    # response before splitting so a fragment spanning chunks remains covered.
    fragments = outcome.get("_persistence_fragments", ())
    spans = Redactor(patterns=(), secret_values=fragments).sensitive_spans(response)
    span_index = position = 0
    for index, text in enumerate(chunks):
        end = position + len(text)
        chunk_spans = []
        while span_index < len(spans) and spans[span_index][0] < end:
            left, right = spans[span_index]
            chunk_spans.append([max(left, position) - position, min(right, end) - position])
            if right > end:
                break
            span_index += 1
        await send(
            writer,
            {
                "type": "response_chunk",
                "task_id": task_id,
                "generation": generation,
                "request_id": request_id,
                "chunk_index": index,
                "text": text,
                "final": index == len(chunks) - 1,
                "redaction_spans": chunk_spans,
            },
        )
        position = end
    outcome["response_chunk_count"] = len(chunks)
    outcome["response_bytes"] = response_bytes


async def _emit_terminal_outcome(
    writer: asyncio.StreamWriter,
    outcome: dict[str, Any],
    *,
    stop: threading.Event | None = None,
) -> None:
    """Chunk a terminal response, then emit its bounded result envelope."""

    def _cancel_terminal_if_requested() -> None:
        if (
            stop is not None
            and _external_stop_requested(stop)
            and outcome.get("status") in {TaskStatus.SUCCEEDED.value, TaskStatus.SUSPENDED.value}
        ):
            outcome["status"] = TaskStatus.CANCELLED.value
            outcome["failure_reason"] = "task cancelled before terminal result"

    _cancel_terminal_if_requested()
    try:
        await _emit_response_chunks(writer, outcome)
    except (TypeError, ValueError) as exc:
        # A response that cannot be chunked must not cross the wire or
        # produce a false successful completion. Keep the bounded result
        # envelope and fail closed.
        outcome.pop("response", None)
        outcome.pop("response_chunk_count", None)
        outcome.pop("response_bytes", None)
        outcome["status"] = TaskStatus.FAILED.value
        outcome["failure_reason"] = f"response chunking failed: {exc}"
    _cancel_terminal_if_requested()
    await _emit_result_envelope(writer, outcome)


async def _await_on_shutdown(
    task: asyncio.Task[dict[str, Any]],
    task_id: str,
    generation: int,
    request_id: str | None,
) -> dict[str, Any]:
    """Wait for the active task and preserve its terminal shutdown outcome."""
    started_at = time.time()
    try:
        return await task
    except asyncio.CancelledError:
        failure_reason = "task cancelled during worker shutdown"
        status = TaskStatus.CANCELLED.value
    except Exception as exc:
        failure_reason = f"task failed during worker shutdown: {exc.__class__.__name__}"
        status = TaskStatus.FAILED.value
    return {
        "request_id": request_id,
        "task_id": task_id,
        "generation": generation,
        "status": status,
        "failure_reason": failure_reason,
        "started_at": started_at,
        "ended_at": time.time(),
    }


async def _send_ok(
    writer: asyncio.StreamWriter,
    msg: dict[str, Any],
    task_id: str,
    generation: int,
) -> None:
    await send(
        writer,
        {
            "type": "ok",
            "request_id": msg.get("request_id") if isinstance(msg, dict) else None,
            "task_id": task_id,
            "generation": generation,
            "monotonic_ms": _monotonic_ms(),
        },
    )


async def _send_pong(
    writer: asyncio.StreamWriter,
    msg: dict[str, Any],
    task_id: str,
    generation: int,
) -> None:
    await send(
        writer,
        {
            "type": "pong",
            "request_id": msg.get("request_id"),
            "task_id": task_id,
            "generation": generation,
            "monotonic_ms": _monotonic_ms(),
        },
    )


async def _fatal(writer: asyncio.StreamWriter, msg: Any, message: str) -> int:
    context = msg if isinstance(msg, dict) else {}
    await send(
        writer,
        {
            "type": "fatal_error",
            "request_id": context.get("request_id"),
            "task_id": context.get("task_id"),
            "generation": context.get("generation"),
            "error_type": "invalid_message",
            "message": message[:500],
            "recoverable": False,
        },
    )
    await send(
        writer,
        {
            "type": "exit_message",
            "task_id": context.get("task_id"),
            "generation": context.get("generation"),
            "reason": "fatal",
            "monotonic_ms": _monotonic_ms(),
        },
    )
    return 1


async def run(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> int:
    """The worker wire loop. Returns the process exit code."""
    init_timeout = _env_float("CAMBIUM_INIT_TIMEOUT_S", INIT_TIMEOUT_S)
    idle_timeout = _env_float("CAMBIUM_IDLE_TIMEOUT_S", IDLE_TIMEOUT_S)

    try:
        first = await asyncio.wait_for(read_message(reader), timeout=init_timeout)
    except TimeoutError:
        return await _fatal(writer, {}, "init timeout: no init message within deadline")
    except MessageTooLong:
        return await _fatal(writer, {}, "wire line exceeded the length cap")
    if first is None:
        return 1
    if not isinstance(first, dict) or first.get("type") != "init" or "request_id" not in first:
        return await _fatal(writer, first, "expected init as the first message")

    init_rid = first["request_id"]
    task_id = first.get("task_id", "unknown")
    generation = first.get("generation", 1)
    init_fanout_config = first.get("fanout_config")
    if isinstance(generation, bool) or not isinstance(generation, int) or generation <= 0:
        return await _fatal(writer, first, "init generation must be a positive integer")
    try:
        init_config = AgentConfig.from_init(first)
    except ValueError as exc:
        return await _fatal(writer, first, f"invalid init config: {exc}")
    await send(
        writer,
        {
            "type": "ready",
            "request_id": init_rid,
            "task_id": task_id,
            "pid": os.getpid(),
            "generation": generation,
            "proto": first.get("proto", PROTO),
            "monotonic_ms": _monotonic_ms(),
        },
    )
    # Worker-reuse opt-in (eval-3 ADOPT): when the init asks for it, the
    # worker stays alive after the task and waits for a rebind init on stdin
    # instead of exiting. The single-init exit behavior below is unchanged
    # when this flag is absent.
    worker_reuse = bool(first.get("worker_reuse"))

    current: asyncio.Task[dict[str, Any]] | None = None
    current_request_id: str | None = None
    lifecycle_ack_waiters: dict[tuple[str, str], asyncio.Future[dict[str, Any]]] = {}
    stop = threading.Event()

    while True:
        # The idle deadline only applies BETWEEN tasks: while a task runs the
        # supervisor sends no steering messages, and a slow model (e.g. max-
        # reasoning luna) can legitimately run far past the idle timeout. A
        # timeout mid-task would abort the run and exit "idle" with no result
        # envelope. With a task in flight the read simply waits.
        read_timeout = None if current is not None else idle_timeout
        read_task = asyncio.create_task(
            asyncio.wait_for(read_message(reader), timeout=read_timeout)
        )
        pending = {read_task}
        if current is not None:
            pending.add(current)
        done, _ = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)

        if current is not None and current in done:
            task = current
            current = None
            current_request_id = None
            ready_control: dict[str, Any] | None = None
            if read_task in done:
                try:
                    candidate = read_task.result()
                except BaseException:
                    candidate = None
                if isinstance(candidate, dict):
                    if candidate.get("type") == "tool_lifecycle_ack":
                        phase = candidate.get("phase")
                        tool_id = candidate.get("tool_id")
                        if not isinstance(phase, str) or not isinstance(tool_id, str):
                            return await _fatal(
                                writer,
                                candidate,
                                "malformed tool lifecycle acknowledgement",
                            )
                        waiter = lifecycle_ack_waiters.get((phase, tool_id))
                        if (
                            waiter is None
                            or candidate.get("task_id") != task_id
                            or candidate.get("generation") != generation
                        ):
                            return await _fatal(
                                writer,
                                candidate,
                                "unknown or stale tool lifecycle acknowledgement",
                            )
                        if not waiter.done():
                            waiter.set_result(candidate)
                    else:
                        ready_control = candidate
                    if _cancel_control_message(candidate):
                        # A control message and the task can complete in the
                        # same event-loop turn. Record cancellation before
                        # terminal serialization so success cannot win the
                        # race merely because ``current`` was checked first.
                        _request_stop(stop)
            read_task.cancel()
            try:
                await read_task
            except BaseException:
                pass
            try:
                outcome = task.result()
            except Exception as exc:
                return await _fatal(writer, {}, f"task crashed: {exc}")
            if ready_control is not None and ready_control.get("type") in {"cancel", "shutdown"}:
                await _send_ok(writer, ready_control, task_id, generation)
            # ``_run_task`` sets this event in its heartbeat cleanup even on a
            # normal success. ``_emit_terminal_outcome`` checks only the
            # explicit external-cancellation marker, so ordinary heartbeat
            # shutdown does not turn a successful task into a cancellation.
            await _emit_terminal_outcome(writer, outcome, stop=stop)
            if ready_control is not None and ready_control.get("type") == "shutdown":
                await send(
                    writer,
                    {
                        "type": "exit_message",
                        "task_id": outcome["task_id"],
                        "generation": outcome["generation"],
                        "reason": "shutdown",
                        "monotonic_ms": _monotonic_ms(),
                    },
                )
                return 0
            if not worker_reuse:
                await send(
                    writer,
                    {
                        "type": "exit_message",
                        "task_id": outcome["task_id"],
                        "generation": outcome["generation"],
                        "reason": _exit_reason(outcome["status"]),
                        "monotonic_ms": _monotonic_ms(),
                    },
                )
                return 0
            # Reuse path: report ready-for-reuse and loop back to read the
            # next init instead of exiting. All per-task state (agent loop,
            # transcript, tool state, LM clients) is rebuilt from the new
            # init's config on rebind.
            await send(
                writer,
                {
                    "type": "reuse_ready",
                    "task_id": outcome["task_id"],
                    "generation": outcome["generation"],
                    "pid": os.getpid(),
                    "monotonic_ms": _monotonic_ms(),
                },
            )
            continue

        try:
            msg = read_task.result()
        except TimeoutError:
            # No message from the supervisor within the idle deadline: the
            # supervisor is presumed gone. Abort any current task and exit
            # gracefully (documented in the module docstring).
            _request_stop(stop)
            if current is not None:
                task = current
                current = None
                try:
                    await task
                except BaseException:
                    pass
            await send(
                writer,
                {
                    "type": "exit_message",
                    "task_id": task_id,
                    "generation": generation,
                    "reason": "idle",
                    "monotonic_ms": _monotonic_ms(),
                },
            )
            return 0
        except MessageTooLong:
            return await _fatal(writer, {}, "wire line exceeded the length cap")
        except OSError as exc:
            return await _fatal(writer, {}, f"wire read failed: {exc}")

        if msg is None:
            if worker_reuse and current is None:
                # stdin closed while idle between tasks (supervisor closed the
                # pipe or exited): a pooled worker exits cleanly.
                return 0
            # stdin closed: no further requests can arrive.
            await send(
                writer,
                {
                    "type": "exit_message",
                    "task_id": task_id,
                    "generation": generation,
                    "reason": "crash",
                    "monotonic_ms": _monotonic_ms(),
                },
            )
            return 1

        mtype = msg.get("type") if isinstance(msg, dict) else None
        if mtype == "tool_lifecycle_ack":
            phase = msg.get("phase")
            tool_id = msg.get("tool_id")
            if not isinstance(phase, str) or not isinstance(tool_id, str):
                return await _fatal(writer, msg, "malformed tool lifecycle acknowledgement")
            waiter = lifecycle_ack_waiters.get((phase, tool_id))
            if (
                current is None
                or waiter is None
                or msg.get("task_id") != task_id
                or msg.get("generation") != generation
            ):
                return await _fatal(writer, msg, "unknown or stale tool lifecycle acknowledgement")
            if not waiter.done():
                waiter.set_result(msg)
            continue
        if mtype == "init":
            # Rebind: only a reuse-enabled worker accepts a second init. The
            # rebind re-sends the FULL init (worktree, spec, fanout_config,
            # assigned_provider, budgets, permissions), so every per-task
            # client is rebuilt from the new config; nothing is carried over.
            if not worker_reuse:
                return await _fatal(writer, msg, "init after init (reuse not enabled)")
            if current is not None:
                return await _fatal(writer, msg, "init while a task is already running")
            if "request_id" not in msg:
                return await _fatal(writer, msg, "init without a request_id")
            new_generation = msg.get("generation", 1)
            if (
                isinstance(new_generation, bool)
                or not isinstance(new_generation, int)
                or new_generation <= 0
            ):
                return await _fatal(writer, msg, "init generation must be a positive integer")
            try:
                new_config = AgentConfig.from_init(msg)
            except ValueError as exc:
                return await _fatal(writer, msg, f"invalid init config: {exc}")
            if new_config.worktree is not None:
                try:
                    os.chdir(new_config.worktree)
                except OSError as exc:
                    return await _fatal(writer, msg, f"worktree chdir failed: {exc}")
            first = msg
            init_rid = msg["request_id"]
            task_id = msg.get("task_id", "unknown")
            generation = new_generation
            init_fanout_config = msg.get("fanout_config")
            init_config = new_config
            worker_reuse = bool(msg.get("worker_reuse"))
            stop = threading.Event()
            lifecycle_ack_waiters = {}
            await send(
                writer,
                {
                    "type": "ready",
                    "request_id": init_rid,
                    "task_id": task_id,
                    "pid": os.getpid(),
                    "generation": generation,
                    "proto": msg.get("proto", PROTO),
                    "monotonic_ms": _monotonic_ms(),
                },
            )
            continue
        if mtype == "run_task":
            if current is not None:
                return await _fatal(writer, msg, "run_task while a task is already running")
            if "request_id" not in msg:
                return await _fatal(writer, msg, "run_task without a request_id")
            claimed_generation = msg.get("generation", generation)
            if claimed_generation != generation:
                return await _fatal(writer, msg, "run_task generation does not match init")
            msg = {**msg, "generation": generation}
            stop = threading.Event()
            task_run = dict(msg)
            if init_fanout_config is not None:
                # Provider configuration belongs to init. It is kept in the
                # worker's local task context and never sent back over IPC.
                task_run["fanout_config"] = init_fanout_config
            task_config = _merge_task_config(init_config, first, task_run)
            current_request_id = msg["request_id"]
            current = asyncio.create_task(
                _run_task(
                    writer,
                    task_run,
                    task_id,
                    generation,
                    stop,
                    task_config,
                    lifecycle_ack_waiters,
                )
            )
        elif mtype == "check_health":
            await _send_ok(writer, msg, task_id, generation)
        elif mtype == "ping":
            await _send_pong(writer, msg, task_id, generation)
        elif mtype == "steer":
            payload = msg.get("payload") or {}
            # Structured parse: only an exact {"action": "cancel"} aborts.
            # Free text containing the word "cancel" must NOT abort.
            if isinstance(payload, dict) and payload.get("action") == "cancel":
                logger.info("steer: cancel requested")
                _request_stop(stop)
            else:
                logger.info("steer (v2.1 hook; continuing)")
        elif mtype == "cancel":
            logger.info("cancel: aborting current task")
            await _send_ok(writer, msg, task_id, generation)
            _request_stop(stop)
        elif mtype == "shutdown":
            await _send_ok(writer, msg, task_id, generation)
            if current is not None:
                _request_stop(stop)
                task = current
                current = None
                request_id = current_request_id
                current_request_id = None
                outcome = await _await_on_shutdown(task, task_id, generation, request_id)
                await _emit_terminal_outcome(writer, outcome, stop=stop)
            await send(
                writer,
                {
                    "type": "exit_message",
                    "task_id": task_id,
                    "generation": generation,
                    "reason": "shutdown",
                    "monotonic_ms": _monotonic_ms(),
                },
            )
            return 0
        else:
            return await _fatal(writer, msg, f"unknown message type {mtype!r}")


class _WriterProtocol(asyncio.streams.FlowControlMixin):
    """Flow-control protocol for the stdout write transport.

    ``StreamWriter.wait_closed`` resolves the protocol's ``_closed`` future,
    so it must be tied to THIS transport's ``connection_lost`` — not the
    reader's (whose stdin pipe stays open for the worker's lifetime).
    """

    def __init__(self) -> None:
        super().__init__()
        self._closed = asyncio.get_running_loop().create_future()

    def connection_lost(self, exc: Exception | None) -> None:
        if not self._closed.done():
            self._closed.set_result(exc)
        super().connection_lost(exc)

    def _get_close_waiter(self, stream: asyncio.StreamWriter) -> asyncio.Future:
        return self._closed


async def _open_stdio() -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    """Wrap stdin/stdout in asyncio streams (protocol stream = stdout)."""
    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader(limit=MAX_LINE_BYTES)
    read_protocol = asyncio.StreamReaderProtocol(reader)
    await loop.connect_read_pipe(lambda: read_protocol, sys.stdin.buffer)
    write_protocol = _WriterProtocol()
    transport, _ = await loop.connect_write_pipe(lambda: write_protocol, sys.stdout.buffer)
    writer = asyncio.StreamWriter(transport, write_protocol, reader, loop)
    return reader, writer


async def _amain() -> int:
    reader, writer = await _open_stdio()
    try:
        return await run(reader, writer)
    finally:
        writer.close()
        await writer.wait_closed()


def main() -> int:
    logging.basicConfig(
        stream=sys.stderr,
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    try:
        return asyncio.run(_amain())
    except KeyboardInterrupt:
        return 1


if __name__ == "__main__":
    sys.exit(main())
