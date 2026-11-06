# Context and navigation reference

**Status:** current model tools and context-policy values. Rationale belongs in
[context branches](../architecture/context-branches.md), lifecycle in
[child agents](../architecture/subagents.md), and proposed state shapes in
[agent-state](agent-state.md).

## Delegate policy

```json
{
  "name": "delegate",
  "arguments": {
    "child_task_id": "routing-review",
    "kind": "investigation",
    "spec": {
      "task": "Review routing.py without edits. Return a concrete defect, reproduction, and source evidence, or report none found.",
      "context_mode": "fresh",
      "placement": "inherit"
    }
  }
}
```

Policy fields are optional. One delegate defaults to `trunk + inherit`; several
writable delegates in one action batch default to `semantic + spread`. A single
read-only delegate (`kind=investigation`) defaults to `fresh + inherit`; several
read-only siblings in one action default to `fresh + spread`. Parallel batches
also receive bounded defaults when the model omits budgets: read-only children
use 8 turns / 300 seconds and writable children use 12 turns / 600 seconds.
Explicit context, placement, and budget values win. The worker records the
resolved policy before admission. The supervisor derives repo, worktree, branch
and inherited execution settings. See
[automatic delegation](../architecture/context-branches.md).

The proven-good read-only fan-out is one batch of `kind=investigation` delegates
with disjoint read scope and omitted policy fields: completion resolves siblings
to `fresh + spread`, the context mode with no checkpoint precondition plus
provider-lane spreading. A single read-only probe stays `fresh + inherit`. The
first delegation of a fresh session therefore admits without a checkpoint. Do not blind-retry a rejected
semantic batch; the rejection is structural, not transient. Two preconditions
govern the other modes: `trunk` requires an exact compatible **unredacted**
parent checkpoint, while `semantic` requires a persisted parent checkpoint with
validated summary entries and no raw tail. Redaction is sticky because one
email or credential-shaped string in the transcript marks every subsequent
checkpoint redacted, but it only blocks exact byte-compatible reuse: semantic
mode may import the already-redacted persisted summaries under a fresh provider
head. For an explicit semantic request, that persisted summary checkpoint is
mandatory. The supervisor records the required mode and the worker validates the
same checkpoint before its first provider call; a race, mutation, or invalid
summary fails the child rather than degrading to fresh. It never receives
unredacted checkpoint material or claims provider-cache identity or a cache hit.
The undeclared harness compatibility path may still fall back automatically. A
fresh session's first delegation has no checkpoint at all yet.

Fresh model context preserves original task, state, and tool text within the
existing output limits. Credential masking belongs to durable records and
operator/observer projections, not live model input. Private worker-supervisor
IPC is transport, not an operator log. History retrieval preserves originals
that are still available; it cannot reconstruct text already masked in stored
checkpoints or artifacts, and no separate raw history is saved to bypass that
boundary.

Read windows still bound the text sent to the model. The current privacy
recognizer reads each text source once into memory before selecting that window,
so it can identify secrets crossing a cut; it does not save a separate raw copy.

| `context_mode` | Meaning |
| --- | --- |
| `trunk` | Complete compatible unredacted parent checkpoint prefix; requires `inherit` |
| `semantic` | Mandatory persisted (possibly redacted) semantic summaries under a fresh provider head; no cache identity |
| `fresh` | Task only; no parent checkpoint, summaries, or result envelope |

Semantic summaries may carry bounded, validated `verbatim_evidence`. The
normal persistence redactor applies to this field before reuse, so
secret-shaped content is scrubbed; it never grants exact lineage or
provider-cache identity.

## Current context-fork descriptor shape

The worker's current `context_fork` descriptor has the following exact current
key set from `_FORK_DESCRIPTOR_KEYS`:

```text
checkpoint_ref
provider
model
cache_identity
system_sha256
tools_sha256
prefix_sha256
suffix_sha256
full_sha256
prefix_bytes
provider_boundary
```

Its `provider_boundary` value has the following exact current key set from
`_PROVIDER_BOUNDARY_KEYS`:

```text
provider
endpoint
authmode
api_key_env
provider_env_keys
authorized_providers
authorized_providers_explicit
protocol
model
tier
reasoning_effort
provider_config_path
```

The cache-lineage and lifetime contract for these shapes is owned by
[CAST](../architecture/context-engine.md#cache-lineage-and-lifetime).

| `placement` | Meaning |
| --- | --- |
| `inherit` | Preserve parent provider/model affinity when known and feasible |
| `spread` | Prefer another feasible provider; otherwise use the feasible set |

`trunk+spread` is invalid. An incompatible explicit `trunk+inherit` request is
rejected, not silently changed to another mode. Internal harness-originated
specifications retain an automatic compatibility path; it is not a model-tool
default.

Optional provider requirements and task budgets further constrain admission;
they cannot widen the parent's provider authority. Exact accepted fields are in
[schemas.py](../../src/cambium/schemas.py). `kind` is validated as a task-tree
kind, not a special prompt or separate worker implementation.

## `repo_query`

This is a live tool backed by `code_index.py` and the optional configured LSP
transport. Its required `action` is one of:

| Action | Useful arguments | Result |
| --- | --- | --- |
| `tree` | `path`, `limit` | Bounded source-file locations |
| `search` | `query`, `path`, `limit` | Literal text matches |
| `symbols` | `query`, `path`, `exact`, `limit` | Source declaration locations |
| `references` | `query`, `path`, `limit` | Identifier uses, not semantic references |
| `window` | `path`, `line`, `limit` | Nearby source lines |
| `lsp` | `method`, `path`, `line`, `column` | Configured language-server query |

Line and column are one-based; `limit` is 1–100. LSP methods are `definition`,
`references`, `hover`, `document_symbols`, and `diagnostics`. No configured server
means unavailable, not guessed semantic results or an automatic installation.

```json
{"name":"repo_query","arguments":{"action":"symbols","query":"select_lane","limit":10}}
```

Use `read_batch` to read exact relevant regions after locating them. Ordinary
repository navigation does not require an embedding service or a second index
store.

## `branch_history`

This is a live read-only worker tool. It reads existing session events and
checkpoints, including previous turns of an interactive session.

```json
{"name":"branch_history","arguments":{"action":"tools","task_id":"routing-review","offset":0,"limit":20}}
```

| Action | Required detail | Meaning |
| --- | --- | --- |
| `branches` | None | Branch identity, parent, lifecycle, provider and context policy |
| `tools` | Optional `task_id` | Recorded tool calls and stable refs |
| `tool` | `ref` | Reopen one recorded action/observation, without running it |
| `transcript` | `task_id` | Bounded checkpoint transcript window |

`offset` is zero-based. `limit` is 1–64. A batched action has an independently
addressable reference for each tool call. Start with a list or exact reference
rather than requesting the whole transcript.

## Stable history references

```text
branch:<percent-encoded-task-id>
tool:<percent-encoded-task-id>:<generation>:<turn>:<batch-index>
tool:<percent-encoded-task-id>:<generation>:<turn>:<batch-index>@turn-NNNN
```

Examples:

```text
branch:review-routing
tool:review-routing:1:7:0
tool:parser%3Awindows:2:11:3
tool:interactive:1:2:0@turn-0002
```

Generation distinguishes repeated turn numbers after restart. Batch index is
zero-based. Interactive sessions append the turn-directory identity because
task, generation, and model-turn counters can repeat across user turns. Reopen
the reference returned by `tools`; do not remove its suffix. An unscoped
reference matching several interactive turns is rejected as ambiguous rather
than returning whichever event happened to be last.

## Tools, prompts, and future state

The active schema exposes `write_file`, `edit_file`, `git_op`, `run_shell`,
`read_batch`, `repo_query`, `branch_history`, `inspect_state`, and `delegate`.
A tool's internal implementation filename is not another public tool name.

[prompts.py](../../src/cambium/prompts.py) combines code-owned action/summary
protocols with replaceable coding and summary policies. The coding policy also
guides delegation; there is no separate online planner or history classifier.
Sessions pin their policy text. New sessions and `/new` load the deployed
artifact; see [prompt optimization](../architecture/optimization.md). A small
task may start with a tool or a valid finish; a plan is optional.

Model `inspect_state`, TUI `/inspect`, and CLI `inspect-state` share the
recorded BranchState reader; see [agent-state inspection](agent-state.md#inspect_state).
Future state ideas are research topics, not additional wire contracts.

## Executable anchors

[Schema](../../src/cambium/schemas.py), [dispatch](../../src/cambium/tools.py),
[repository query](../../src/cambium/code_index.py),
[history query](../../src/cambium/branch_history.py),
[history redaction contract](../../tests/scenarios/test_branch_history.py).
Broader navigation scenarios were removed from the
[minimal test portfolio](../research/test-runtime.md).
