# Agent state reference

**Status:** `BranchState`, shared SituationFrame rendering, and model/CLI/TUI
inspection are implemented. WorkLedger and ResultCapsule-v2 are proposals.
Ownership and flow: [runtime architecture](../architecture/architecture.md).

## Identity and authority

State keeps these identities separate:

```text
session_id
branch_id
parent_branch_id
generation
turn
context_epoch
artifact_head
source_watermark
```

A matching context does not imply a matching Git artifact or provider cache hit.
The supervisor owns lifecycle and accepted artifacts; tools own observations;
provider responses own usage evidence; the worker owns checkpoints; model text
remains a proposal or claim until an effect boundary establishes it.

## BranchState

`src/cambium/branch_state.py` reduces durable events into the current immutable
read model. It tracks:

- identity, lifecycle, mission, and authority;
- context/checkpoint lineage and accepted artifact state;
- plan, open work, blockers, and recent semantic/evidence refs;
- child branches, provider/model/resource state, and usage;
- bounded tool observations and the current result envelope.

CLI inspection emits the full serialization:

```sh
cambium inspect-state /path/to/session
cambium inspect-state /path/to/session child-task-id
```

`state_view.py` chooses the latest relevant interactive turn before replay. It
does not mix turn-local sequence numbers into one false global order. A focused
child view includes descendants. A running task with no terminal result is valid
pending state.

Public lifecycle values are:

```text
unknown queued starting active suspended joining verifying publishing
succeeded failed cancelled rejected
```

## SituationFrame

`src/cambium/situation.py` renders a deterministic bounded text projection of
`BranchState`. Model `inspect_state` and TUI `/inspect` use the same renderer.
The worker also builds a local frame in its normal loop-state message without an
extra provider request.

Canonical section order:

```text
MISSION
AUTHORITY
ACCEPTED
DELTA
OPEN
CHILDREN
RESOURCES
ANCHORS
```

Default limits are 12 KiB for the whole frame, 2 KiB per section, and 12 items
per section. Projection v2 declares `missing_scalar="unknown"` in its header
and omits unreported scalar rows instead of repeating placeholders. Explicit
zero/false values, known facts, and unknown verification status remain visible.
Authority/provider scope precedes the tool-name list under item caps.
Live children are kept ahead of
completed children when space is tight; omitted detail points to
`branch_history` instead of inventing another state API.

### Worker loop frames: epoch and delta

The worker's `<cambium-loop-state>` message carries a compact frame rendered by
`worker_context.situation_message`:

| Mode | Header | Emitted when | Contents |
| --- | --- | --- | --- |
| `epoch` | `<cambium-situation version=… mode="epoch" source_watermark=… branch_id=… generation=… context_epoch=…>` | `situation.extract_epoch_snapshot` finds no baseline for `(branch_id, context_epoch)` in the visible messages | All sections, minus `MISSION.objective` (already in the `<cambium-task>` head) and `AUTHORITY` tool rows (already in the system prompt and native tools) |
| `delta` | Same attributes without `generation`, `mode="delta"` | A baseline for the current epoch is visible | Only sections that changed against the snapshot rebuilt from baseline + prior deltas; an emptied section renders `cleared: true` |

Once `base_head` advances past the epoch's base, delta `ACCEPTED` rows keep
`task_base` visible. A K0 rollover or fold starts a new epoch, so the next frame
is an epoch baseline. Model `inspect_state` and TUI `/inspect` use the full
(non-compact) `render_situation_frame`.

CHILDREN rows carry recorded per-child usage evidence (calls, token counts,
estimated cost) once a child has a recorded provider attempt; a child with no
recorded usage keeps its compact row. Automatic parent resume includes this
evidence without an inspection call. Summary and failed attempts count too;
`cost_estimate_coverage=N/M` and `cost_estimate_status=partial|unknown` describe
only presence of recorded estimate fields. An explicit zero is a recorded
estimate; a missing estimate stays unknown. Neither proves known tariffs,
free usage, or billing completeness.

The supervisor's internal resume object has exactly `checkpoint_ref`, `epoch`
(non-negative integer, allowing `epoch=0` for pre-Turn-1 `turn-000.json`
deferral checkpoints), `child_ids`, `child_results`, `child_usage`,
`child_results_truncated`, `workspace_changed`, and `rejection_feedback`. `child_ids`, `child_results`, and
`child_usage` share admission order and truncation (at most 16 children).
`child_usage` entries are null without recorded calls, otherwise fixed-shape
`Usage.to_dict()` snapshots of at most 2,048 UTF-8 JSON bytes each. The existing
durable `usage_event` reducer owns these facts, not child result summaries or
worker totals. Checkpoint-only restarts send all three child lists empty.
Workers validate snapshots and project them into child rows, never parent
usage/budgets or immutable checkpoint prefixes. The strict nine-key child result
envelope is unchanged.

## Root results and explicit recovery

Execution-window policy and evidence limits for root results and explicit
recovery are in the [context engine](../architecture/context-engine.md). The canonical root `Result` adds
`suspension_reason`, `resumable`, `checkpoint_ref`, `salvage_ref`,
`worktree_path`, bounded `progress`, and `resume_command`. These fields do not
expand the nine-key child result. Suspension reasons are `compaction`,
`turn_limit`, `token_budget`, and `wall_clock`; a suspended root result exits 5,
while a suspended worker process exits 3.

`progress` has exactly `turns_used` (non-negative integer), `tokens_used`
(non-negative integer or null), `commits_so_far` (string list), and
`next_action` (`resume_from_checkpoint`). It is capped at 16 KiB and contains no
prompt or transcript. The root `unified_diff` is capped at 1,000,000 bytes;
`diff_truncated` records clipping. Text output includes the actual bounded
salvage diff and its truncation flag. Only supervisor-validated checkpoint and
worktree coordinates may set `resumable=true`; worker/model claims are not
proof. The command uses the existing `cambium session resume SESSION` entrypoint
and quotes the actual session path when needed. A suspended task resumes only
after an explicit operator request; it is not automatically respawned or
published.

A hard wall timeout is terminal rather than resumable: the root result and Plan
CLI exit 3, and a generic timed-out task is `failed` with its typed timeout
phase. The result must not carry a resumability claim. Allocation, cumulative accounting, and D/H deadline rules: [CAST](../architecture/context-engine.md#ordinary-fold-state-machine).

Within RESOURCES, only recorded values occupy the per-section item cap;
unreported pressure/cache/quota fields are unknown, not assumed healthy or zero.

The header carries projection version, source watermark, frame digest,
branch/generation, context epoch, and artifact identity. The frame is a
projection, not a second truth store. Recorded `inspect_state` output is a normal
tool observation. Generated loop-state frames remain immutable in raw history
until folding, with a fresh current frame appended to every action request.

## `inspect_state`

Model tool:

```json
{"name":"inspect_state","arguments":{}}
{"name":"inspect_state","arguments":{"task_id":"review-routing"}}
```

`task_id` is optional and defaults to the current task. The tool is read-only and
returns the same bounded SituationFrame format used by TUI `/inspect`.
Inspection does not rerun tools, mutate the session, or require a preparatory
planner/classifier call.

Use `branch_history` (`branches`, `tools`, `tool`, `transcript`, `checkpoints`,
`rollovers`) for exact historical action/observation and checkpoint evidence. Exact
`repo_query`, `branch_history`, delegation arguments, and stable history-ref
syntax live in the [context/navigation reference](context-branches.md).

## Stable references

Implemented printable history references are:

```text
branch:<percent-encoded-task-id>
tool:<percent-encoded-task-id>:<generation>:<turn>:<batch-index>
tool:<percent-encoded-task-id>:<generation>:<turn>:<batch-index>@turn-NNNN
```

Use the refs returned by `branch_history`. A reference identifies recorded
evidence; it grants no authority and does not re-execute the effect. Semantic
`D1`/`F1`/`O1`/`V1` labels belong to CAST summary identity, not another
persistent ledger.

## Proposed state only

WorkLedger and ResultCapsule-v2 remain design/evaluation ideas. Existing CAST
entries, `BranchState`, child result envelopes, tool observations, and Git joins
already own the current data. Do not add a second state database or mandatory
event family merely to mirror a proposal.

A proposed shape moves into this reference only after source and an executable
consumer land. Keep experimental scoring plans outside the active runtime
contract until then.

## Sources

- `src/cambium/branch_state.py` — reducer and full state
- `src/cambium/state_view.py` — shared recorded-state reader
- `src/cambium/situation.py` — bounded SituationFrame renderer
- `src/cambium/schemas.py`, `src/cambium/tools.py` — model-facing inspection
- `src/cambium/branch_history.py` — stable history refs and exact evidence
- [runtime architecture](../architecture/architecture.md) — ownership and flow
