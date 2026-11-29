# Child lifecycle

**Status:** implemented supervisor/worker contract. Context rationale is in
[context branches](context-branches.md); exact model-facing fields are in
[the reference](../reference/context-branches.md).

## Vocabulary and ownership

There is one agent implementation. A **child** is an ordinary worker task owned
by a parent; **subagent** is an informal synonym for delegated work. It is not a
separate reduced worker or a provider category. A task's `kind` is structural
metadata, not a choice of system prompt.

The supervisor owns task admission, processes, worktrees, generations, child
lifetime, and publication. The worker owns the model/tool loop and proposes
children.

A top-level flat plan can run independent roots. Recursive work additionally
obeys the task tree's width/depth constraints. `--max-workers` is an explicit
process concurrency cap; provider concurrency and quota are separate resources.
A suspended parent must not hold a worker slot while waiting for a child that
needs that slot.

## From proposal to running child

1. The model calls `delegate` with a stable child id, task kind and self-contained
   objective. `worker_actions.py` and `child_policy.py` fill omitted
   context/placement using the [automatic delegation defaults](context-branches.md);
   explicit policy wins.
2. Tool validation checks the shape. A successful tool response means
   **proposed**, not admitted or completed.
3. Before admission, the supervisor validates parent identity, tree limits, and
   the requested context policy, then records the child admission. After admission
   and before worker launch, it resolves provider feasibility and lane assignment.
4. The child gets an isolated Git worktree and the selected context projection.
   It runs the same action loop and may delegate recursively.
5. A context-reusing parent can checkpoint and suspend. Child results return in
   deterministic admission order, not whichever completion happened first.

`supervisor_children.py` owns dynamic admission, context-fork and provider/
placement pinning, and publication of child results to the parent. Result
publication is distinct from integrating the child's Git changes. On the worker
side, `worker.py` orchestrates `worker_config.py` (wire validation and fenced
Git), `worker_context.py` and `checkpoints.py` (immutable suspension/fork
checkpoints and CAST folds), `worker_actions.py` (fork/prompt assembly), and
`worker_wire.py` (stdio tool-lifecycle acknowledgements, streaming, heartbeats,
and fenced worktree commit publication); wire completion alone does not mean a
child is joined.

The model-facing valid policies along the two orthogonal axes
(`context_mode` × `placement`) are `trunk+inherit`, `semantic+inherit`,
`semantic+spread`, `fresh+inherit`, and `fresh+spread` (`trunk+spread` is
rejected by construction; see [context branches](context-branches.md)). Explicit
exact or semantic requests never silently downgrade. Internal harness-originated
child specifications can still use automatic compatibility resolution; this is
not the public model contract and should not be relied on in prompts.

## Two products, two acceptance decisions

A child produces a bounded semantic result and, for edits, Git artifacts.
These are related but not interchangeable.

The current worker result reports its terminal status and objective verdict,
commit requirement, commit/file evidence, and bounded provider/result metadata.
The supervisor checks the reported artifact against the actual worktree and
base. A richer evidence-linked ResultCapsule remains a research idea, not the
current result wire schema.

For mutating work `supervisor_merge.py` owns the merge sequencer and startup
reconciliation. Before a suspended parent resumes, its worktree must match the
accepted integration head; that join invariant is enforced even across
conflict-resolution work. Conflicts use the staged conflict-resolver path, not
a second independent merge authority. A summary saying “implemented” or a
`files_changed` list cannot substitute for the join. After joins, the parent's
`<cambium-situation>` exposes `task_base` and child `files_changed` evidence for
a scope audit; required checks still run on the combined tree.

A successful read-only task has `requires_commit=false`, a clean tree, and no
publication commit. Do not manufacture an edit or an empty commit just to make
a review look productive. Required checks on the combined tree still belong to
the integrating parent; child checks may refer to an earlier artifact state.

## Failure and recovery

Parent cancellation owns child lifetime. Worker generations fence stale
responses; restarts consume the configured restart allowance and restore only
compatible checkpoints. A dirty or inconsistent worktree is retained or salvaged
rather than silently published or discarded.

Task wall time, process slots, provider lanes, request rate, and token windows
remain separate. Summary and retry calls are real resource consumption, even
when a subscription makes their incremental cash price zero.

These are practical correctness boundaries, not a reason to add model-facing
approval steps around ordinary reads, edits, or every child result.

## Inspect, do not replay work

Use `branch_history` to list the child's calls, then reopen a returned tool
reference when its bounded result is insufficient. The reference includes task,
generation, turn, and batch index. It reads recorded evidence and never runs
the historical command again. Use `repo_query` and `read_batch` to check the
currently accepted code.

The parent should continue directly when one local read answers the question.
A separate reviewer or child is useful only when it supplies independent work
or evidence worth its context and coordination cost.

## Source and tests

- [Supervisor orchestration](../../src/cambium/supervisor.py),
  [plan validation and results](../../src/cambium/supervisor_plan.py),
  [dynamic child admission, pinning and result publication](../../src/cambium/supervisor_children.py),
  [child delegation defaults](../../src/cambium/child_policy.py),
  [merge sequencer, reconciliation and resolver staging](../../src/cambium/supervisor_merge.py),
  [wire validation](../../src/cambium/supervisor_wire.py),
  [worktrees](../../src/cambium/supervisor_worktree.py),
  [task tree](../../src/cambium/tasktree.py),
  [merge primitives](../../src/cambium/merge.py)
- [Worker loop](../../src/cambium/worker.py),
  [worker configuration and fenced Git](../../src/cambium/worker_config.py),
  [worker context and CAST folds](../../src/cambium/worker_context.py),
  [worker actions](../../src/cambium/worker_actions.py),
  [stdio worker wire session](../../src/cambium/worker_wire.py),
  [immutable checkpoints](../../src/cambium/checkpoints.py),
  [delegate schema](../../src/cambium/schemas.py)
- [History scenarios](../../tests/scenarios/test_branch_history.py),
  [real coding publication](../../tests/acceptance/test_live_coding_gate.py),
  [real CLI/TUI coding and history](../../tests/acceptance/test_live_frontends.py)
