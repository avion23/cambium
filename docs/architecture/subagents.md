# Subagents

**Status:** implemented supervisor/worker contract. Exact `delegate` arguments
and history refs: [context-branch reference](../reference/context-branches.md).
Context representation: [CAST](context-engine.md).

## One worker, parent-owned children

Root and child tasks run the same `worker.py` loop. A child is a worker task
whose lifetime is owned by its parent; "subagent" is a synonym, not a separate
runtime, role, model tier, or stateless mode. `kind` is task-tree metadata,
not a prompt selector.

The worker proposes children through `delegate`. The supervisor owns
admission, processes, worktrees, generations, child lifetime, and publication.

Limits:

| Limit | Value | Owner |
| --- | --- | --- |
| Child depth | 3 | `tasktree.MAX_DEPTH` |
| Children per parent | 8 | `tasktree.MAX_WIDTH` |
| Worker processes | `--max-workers N` (0 = no CLI cap) | `supervisor.py` |

A request for 20 direct children of one parent is rejected by the task tree;
chunk it into waves or flat plan roots. Provider request rate and in-flight
capacity are separate from `--max-workers`. A suspended parent releases its
provider-lane reservation and does not hold a worker slot.

## `context_mode` × `placement`

`context_mode` selects what parent context seeds the child:

| Mode | Child receives | Paid fold |
| --- | --- | --- |
| `trunk` | Byte-identical parent checkpoint `H + M + S1..Sn + R`, child task appended to `R` | No |
| `semantic` | Parent `S1..Sn` plus validated `verbatim_evidence` under a fresh provider head | One fold shared by the whole batch |
| `fresh` | Self-contained task only | No |

`placement` selects the provider lane: `inherit` keeps the parent's
provider/model; `spread` drops inherited pinning and prefers unused feasible
lanes.

| | `inherit` | `spread` |
| --- | --- | --- |
| `trunk` | Valid. Default for one non-investigation child | **Rejected** |
| `semantic` | Valid | Valid. Default for a multi-child writable batch |
| `fresh` | Valid. Default for one `kind=investigation` child | Valid. Default for a multi-child investigation batch |

**Why `trunk + spread` is rejected.** An exact prefix is bound to
`(provider, model, endpoint/auth boundary, cache_identity)`.
Explicit `trunk` admission sets `strict_pin=True` on the child's
`fanout_config` (never inherited by non-`trunk` grandchildren), and
`Diffundo.bind_provider` rejects moving it to another provider or model, so a
spread `trunk` child could never reuse the bytes it was promised.
`child_policy.parse_child_policy` rejects the pair at validation with
`child context_mode=trunk requires placement=inherit`.

### Defaults for omitted fields

`child_policy.complete_child_policy` fills omitted fields from batch shape:

| Given | Resolved |
| --- | --- |
| Nothing, one non-investigation child | `trunk + inherit` |
| Nothing, several writable children | `semantic + spread`, 12 turns / 600 s each |
| Nothing, one `kind=investigation` child | `fresh + inherit`, `requires_commit=false` |
| Nothing, several investigation children | `fresh + spread`, 8 turns / 300 s each |
| `placement=spread` only, non-investigation | `semantic + spread` |
| `context_mode=semantic` or `fresh` only | `spread` |
| `context_mode=trunk` only | `inherit` |

Explicit values win. An explicit `trunk` or `semantic` child fails before its
first provider call when its checkpoint cannot be loaded; it is never downgraded
to `fresh`. Only internal harness proposals with both fields omitted use the
automatic fallback, recorded as `context_fork_skipped`.

`spread` is a preference: with no other eligible lane the parent's provider
serves the child, and call-time fallback can still move it. Under an explicit
run-level provider pin, `spread` resolves to `inherit` (`resolved_placement=inherit`)
so the pinned lane is preserved. Compare `task_assigned` with
`usage_event.provider` for the serving provider.

## Lifecycle

```text
model action: one delegate, or a batch of delegates in one action
  -> child_policy.complete_child_policy fills omitted fields and batch budgets
  -> semantic batch: one parent CAST fold (trunk/fresh: local checkpoint only)
  -> tool response = proposed (not admitted, not complete)
  -> supervisor: validate parent identity, tree limits, policy; emit child_admitted
  -> supervisor: provider feasibility and lane assignment; isolated worktree
  -> child runs the same loop; may delegate recursively
  -> parent suspends at a checkpoint
  -> results returned in admission order; accepted commits integrated serially
  -> join invariant checked; parent resumes (context_resume)
```

Delegates emitted one per turn serialize, because the parent suspends at each
delegation boundary. `prompts.CODING_POLICY` tells the model to batch two or
more independent targets with disjoint ownership. No planner call or classifier
runs before delegation.

## Acceptance: result and artifact are separate

A child returns a bounded result envelope and, for edits, Git commits.

- **Result:** terminal status, `objective_met`, `requires_commit`,
  commit/file evidence, bounded provider metadata. The supervisor checks reported
  artifacts against the actual worktree and base.
- **Merge:** `supervisor_merge.py` integrates accepted child commits serially
  through `merge.py`. Before a suspended parent resumes, its worktree HEAD must
  equal the accepted integration head (`join_invariant_failed` otherwise),
  including after conflict-resolver children.
- **Scope audit:** after the join, the parent's `<cambium-situation>` frame
  carries `task_base` and each child's `files_changed`. Required checks run on
  the combined tree, by the parent.
- **Read-only child:** `requires_commit=false`, clean tree, no commit.

## Failure and recovery

Parent cancellation cancels owned children before their integration workspace
is removed. Worker generations fence stale responses; restarts consume the
restart allowance and restore only compatible checkpoints. A dirty or
inconsistent worktree is salvaged (`worktree_salvaged`), never silently
published or discarded.

## Inspecting a child

`branch_history` lists a child's calls and reopens a returned `tool:` reference
without rerunning it. `repo_query` and `read_batch` read the accepted code.

## Source and tests

- [supervisor.py](../../src/cambium/supervisor.py),
  [supervisor_children.py](../../src/cambium/supervisor_children.py),
  [supervisor_merge.py](../../src/cambium/supervisor_merge.py),
  [child_policy.py](../../src/cambium/child_policy.py),
  [tasktree.py](../../src/cambium/tasktree.py),
  [merge.py](../../src/cambium/merge.py),
  [worker_actions.py](../../src/cambium/worker_actions.py),
  [schemas.py](../../src/cambium/schemas.py)
- [test_branch_history.py](../../tests/scenarios/test_branch_history.py),
  [test_merge.py](../../tests/scenarios/test_merge.py),
  [test_live_coding_gate.py](../../tests/acceptance/test_live_coding_gate.py)
