# Context branches and automatic delegation

**Status:** current worker/supervisor behavior (`child_policy.py`, `worker_actions.py`, `supervisor_plan.py`).
[CAST](context-engine.md) owns context representation; [the reference](../reference/context-branches.md) owns exact arguments; [child lifecycle](subagents.md) owns admission and joins.

## Two orthogonal axes

Every delegated branch is specified along two independent axes:

1. **`context_mode`** (`trunk` | `semantic` | `fresh`) — **what parent context seeds the child:**
   - `trunk`: exact byte-identical `H + M + S1..Sn + R` checkpoint prefix plus the child task message appended to `R`. No paid summary fold required.
   - `semantic`: one parent semantic fold (`S1..Sn` + validated `verbatim_evidence`) exported under a fresh provider head. One shared fold serves an entire semantic batch.
   - `fresh`: zero inherited trunk; self-contained task message only.
2. **`placement`** (`inherit` | `spread`) — **which provider lane executes the child:**
   - `inherit`: keep the parent's provider and model to preserve prefix/cache affinity.
   - `spread`: strip incidental inherited provider/model pinning and rank eligible unused provider lanes concurrently.

### Why `trunk + spread` is illegal by construction

An exact KV-cache prefix (`H + M + S1..Sn + R`) is bound to a specific `(provider, model, endpoint/auth, cache_identity)` lineage. Moving an exact-byte trunk across providers or models changes the head/route boundary (`Diffundo.bind_provider` rejects movement) and cannot share KV cache state. Therefore `child_policy.parse_child_policy` rejects `trunk + spread` at validation time (`child context_mode=trunk requires placement=inherit`); the 5 valid combinations are `trunk+inherit`, `semantic+inherit`, `semantic+spread`, `fresh+inherit`, and `fresh+spread`.

## Three canonical delegation patterns

`worker_actions.py` and `child_policy.complete_child_policy` fill omitted fields deterministically from the batch shape:

| Canonical pattern | Policy | Default when | Behavior & resource trade-off |
| --- | --- | --- | --- |
| **1. Shared-context blocking child** | `trunk + inherit` | Single non-investigation child | Coupled follow-up work reusing the parent's exact prefix and provider lane; checkpoints locally with **no paid fold**. |
| **2. Parallel independent siblings** | `semantic + spread` | Multi-child writable batch | Disjoint worktrees sharing **one** parent semantic fold (`S`), fanned out concurrently across provider lanes (default child budget: 12 turns / 600s when omitted). |
| **3. Isolated investigation** | `fresh + inherit` (1) / `fresh + spread` (batch) | `kind=investigation` (read-only) | Read-only probe with zero inherited trunk and `requires_commit=false`; single probe keeps parent lane, batch probes spread across lanes (default child budget: 8 turns / 300s when omitted). |

Remaining partial-omission rules:
- Non-investigation child with `placement=spread` and omitted `context_mode` -> `semantic + spread`.
- `context_mode=semantic` or `fresh` with omitted `placement` -> `spread`.
- `context_mode=trunk` with omitted `placement` -> `inherit`.

Explicit declarations always win. An explicit `trunk` or `semantic` child fails closed before its first provider call if its required checkpoint cannot be loaded (never silently downgraded to `fresh`). Only internal harness-originated proposals with both fields omitted (`None`) use automatic compatibility fallback (`context_fork_skipped`).

## Who decides to delegate?

The current coding model decides during its ordinary action call. There is no extra planner LLM call, no online DSPy classifier, and no fixed heuristic splitting requests that mention two files.

`prompts.CODING_POLICY` instructs the model to keep tiny or coupled work local and to batch two or more independent targets with disjoint ownership and completion checks before serializing locally. Emitting delegates one per turn serializes execution because the parent suspends at each delegation boundary.

```text
ordinary model action
  -> direct tool call / finish
  -> one delegate or parallel batch
       -> child_policy.complete_child_policy fills omitted axes & batch budgets
       -> semantic batch triggers one parent CAST fold (trunk/fresh skip fold)
       -> supervisor admits children, creates isolated worktrees, assigns lanes
       -> join results & merge accepted commits in admission order -> resume parent
```

## What does spreading guarantee?

For `spread` children, admission strips incidental parent provider/model pinning and prefers unused lanes and alternatives to the parent where feasible, subject to explicit task requirements and allowed providers. A suspended parent releases its provider-lane reservation.

Spreading is a **preference**, not a guarantee of distinct providers: if no alternative is eligible, the parent's provider can still serve the child, and call-time failover can move a child between lanes. Compare `task_assigned` with `usage_event.provider` to see where tokens were actually served.

`semantic` and `fresh` forks never transfer a provider's KV cache (`semantic` transfers summary state under a fresh head; `fresh` transfers only the task objective).

## One worker, several relationships

Root and child tasks run the **same worker** binary and loop. **Child** names parent-owned lifetime; **subagent** is an informal synonym for delegated work—never a separate runtime, permanent researcher/reviewer role, cheaper model tier, or stateless mode.

Task ancestry, conversation context, accepted Git artifacts, and provider cache lineage remain orthogonal (see [runtime architecture](architecture.md#five-orthogonal-domains)). A child's textual summary never proves its code was merged, and a cache-compatible checkpoint never proves a provider cache hit.

The parent receives bounded child results, inspects missing raw evidence via `branch_history`, runs combined-tree checks after serialized Git integration, and cancels owned children before removing their integration workspace on failure or cancellation.

## Cost and evidence

Delegate only when independent work repays startup, repeated input, summary, queueing, merge joins, and combined-tree verification. Keep one writer per code region. Measure delegation efficiency across repeated benchmark runs with `cambium eval` and `cambium compare` (see [optimization](optimization.md)) rather than rewarding child count by itself.
