# CAST: Cache-Aligned Semantic Trunking

**Status:** current context model and implementation (`worker_context.py`, `checkpoints.py`, `summary_trunk.py`, `context_policy.py`).

## Working-set shape and invariants

CAST keeps a bounded working prompt without rewriting its useful past. The model is stateless; the harness owns context and durable history.

```text
H  M  S1  S2  ...  Sn  R
│  │  └──────┬──────┘  └─ recent raw actions, tool results, and sent SituationFrames
│  │         └─ immutable append-only semantic delta entries
│  └─ branch task message (task data, never interpolated into H)
└─ stable system instructions, model identity, and tool definitions
```

Core invariants:

1. **Immutable `H + M` head:** stable system/tool head plus branch task message. An exact (`trunk`) child keeps this head and appends its own task in `R`.
2. **Append-only `S1..Sn` trunk:** each semantic entry records a delta of decisions, findings, changed artifacts, check outcomes, failed approaches, and open work. Prior entries are never rewritten in place.
3. **Immutable sent `SituationFrame`s in `R`:** the worker renders a fresh bounded `SituationFrame` with every agent-action request. Already-sent frames remain verbatim in `R` and turn checkpoints until that range folds—removing an earlier frame would break growing-prefix caching. Production summary requests preserve `<cambium-loop-state>` frames inside `fold_tail` verbatim to keep exact provider KV prefix alignment with prior turns (loop-state frames are filtered only when testing whether `fold_tail` contains substantive non-frame content worth folding).
4. **Full raw history outside the prompt:** durable events and immutable checkpoints preserve raw tool/transcript evidence, readable on demand via `branch_history` without re-running tools.

| Durable / runtime object | Role |
| --- | --- |
| Event log (`events.db`) | Ordered execution, budget, and usage observations |
| Ordinary turn checkpoint | Resumable transcript/workspace snapshot (schema 2 binds original `task_id`) |
| Immutable epoch checkpoint | Published prefix (`H..Sn + R`), continuation, and compatibility descriptor |
| Git commit / worktree | Actual artifact state, independent of summary claims |
| Provider cache | Optional remote processing reuse, never durable agent memory |

## Activation and defaults

CAST is **active by default** on all worker runs (`rolling_compact=True`, `context_reuse=True`):

- `MAX_TRANSCRIPT_CHARS = 120_000` (default `rolling_compact_threshold_high`)
- `MAX_CONTEXT_MESSAGES = 512`
- `CastPolicy.max_segments = 16` (`max_trunk_tokens=0`, `min_rollover_savings_tokens=0`)

Per-task overrides (`max_transcript_chars`, `rolling_compact`, `rolling_compact_threshold_high`, `cast_policy`) can be passed via `OneShotConfig` or plan tasks; explicit `false` values are preserved.

Checkpointing is local persistence; summarizing is a paid model call. Ordinary folds trigger only when `R` crosses `rolling_compact_threshold_high` or the message cap, or immediately before a **`semantic`** delegation. Short tasks, task completion, `trunk` delegations, and `fresh` delegations write local checkpoints without spending a summary call.

## Ordinary fold state machine

Suppose `R_k` accumulates after `S1..Sn`:

```text
before        H M S1..Sn R_k
summary call  H M S1..Sn R_k <summary-control>   (tools attached, tool_choice="none")
after         H M S1..Sn S_{n+1}
next work     H M S1..Sn S_{n+1} R_{k+1}
```

- **Inputs:** the existing trunk is shown for background, but **only `R_k`** is the source range. Prior `S1..Sn` are never re-summarized. Production summary calls attach the same `tools` with `tool_choice="none"` and keep `<cambium-loop-state>` frames verbatim in `fold_tail` so the provider KV prefix matches `H M S1..Sn R_k` byte-for-byte while prohibiting tool execution.
- **Outputs:** the harness stamps `S_{n+1}` with sequence, source digest, source-message count, and covered turn; appends `S_{n+1}`; removes `R_k` from the active prompt; and publishes a successor epoch checkpoint.
- **`verbatim_evidence`:** an entry may include up to 4 compact snippets (≤512 UTF-8 bytes each, ≤1,536 bytes total). Every item must match **byte-for-byte** in `R_k`. Invalid optional items are omitted and logged by index without a paid repair round; required fields never take this fallback.
- **Retry and pause bounds:** each fold allows up to **2 attempts** (retry states the validation error and schema without echoing rejected text; all served attempts with valid usage charge to the token budget). After **2 consecutive unsuccessful ordinary folds** (or an unsuccessful fold at `MAX_CONTEXT_MESSAGES`), the worker saves its unchanged `R_k`, cumulative usage, and workspace identity in the turn checkpoint with the pause discriminator and stops with `compaction_paused` -> root status `suspended` (exit code **5**).
  - Resumption is explicit (`cambium session resume <session>`), never auto-respawned; changed worktrees or disabled `context_reuse` fail closed.
  - Mandatory pre-`semantic` folds do **not** defer invalid summaries or transient errors: a failed fold leaves the prior checkpoint intact and fails the semantic delegation.
  - Budget/wall suspensions (`turn_limit`, `token_budget`, `wall_clock`; defaults `2,000` turns, `10,000,000` tokens, `18,000` wall seconds) share explicit resumption; exceeding hard wall deadline `H = D + 120s` exits **3** as a non-resumable `failed` timeout.

## Deterministic K0 rollover

Corrections inside an ordinary trunk append `decisions_superseded` or `facts_invalidated` alongside new entries while keeping `S1..Sn` immutable. When the semantic trunk itself grows past `CastPolicy.max_segments` (`> 16`) or the operator runs `/compact`, CAST runs **deterministic K0 rollover** in pure Python—never an LLM recursively summarizing summaries:

```text
old epoch    H M S1 S2 ... Sn       retained unchanged in history
new epoch    H M K0                 new cache lineage; prompt-accounting baseline reset
later        H M K0 S1' S2' ... R
```

- **Algebra (`D1/F1/O1/V1`):** entries use stable labels (`D` decisions, `F` facts, `O` obligations, `V` verification checks) or exact text for unlabelled items. **Invalidations apply before additions** within each delta so in-place label replacements (`F1: old` -> `F1: new`) survive, resolved obligations (`open_items_resolved`) and stale checks (`verification_invalidated`) drop, and duplicate closures are harmless no-ops.
- **`verbatim_evidence` carry-over:** K0 retains a bounded recent window (4 items / 1,536 bytes) in source order, recording the omitted count in `outcome` when older or over-budget items are dropped (full pre-rollover entries remain durable in the rollover manifest).
- **Manual `/compact`:** materializes available `S1..Sn` into `K0` while leaving any trailing raw `R` untouched and explicitly noting the boundary.
- **Accounting reset:** because `K0` replaces the active prefix, the next request can be cold; the worker resets the prompt-accounting baseline rather than treating `K0` as a cached append.

## Cache lineage and lifetime

CAST defines a cache lineage by the 5-tuple:
`(provider, model, endpoint/auth boundary, cache_identity, exact provider-sent prefix)`.

- **Compatibility proves eligibility, never a cache hit.** Changing provider, model, active route, auth/endpoint boundary, `cache_identity`, or any prefix byte invalidates local compatibility.
- **Cache hits and token accounting come strictly from provider usage:** only `usage_event.provider_cache_hit` or reported cached tokens establish a hit (`provider_cache_hit=false` or `0` cached tokens is a miss). When neither is reported, cache outcome is **`UNKNOWN`**—never inferred from prefix hashes, epoch numbers, or warm workers (display totals sum missing cached counts as `0` without claiming a hit or miss). Provider schemas differ between **inclusive** reporting (e.g. OpenAI `input_tokens` / `prompt_tokens` already includes `cached_tokens`, so uncached input is `max(0, input_tokens - cached_tokens)`) and **disjoint** reporting (e.g. `cache_read_input_tokens` / `cache_creation_input_tokens` reported alongside uncached `input_tokens`); per-call usage evidence preserves the provider-reported disjoint counters separately, while summary/eval metrics clamp normalized cached reads to `<= input_tokens` and treat unreported cache credit as **`UNKNOWN`**.
- **Fork projections** (policy matrix in [subagents](subagents.md#context_mode--placement); exact shapes in [context-branch reference](../reference/context-branches.md)):
  - `trunk`: copies parent lineage and full exact checkpoint messages; requires non-redacted bytes (`cache_key.redacted=false`) and same provider/model (`Diffundo.bind_provider` rejects movement).
  - `semantic`: exports only validated `S1..Sn` (+ valid `verbatim_evidence`) under a fresh provider head; provider-neutral, never transfers KV cache. Explicit `semantic` fails before its first call if the required checkpoint cannot load.
  - `fresh`: self-contained task only, zero inherited trunk.
  - Same-task epoch resume from a fitted (`cache_key.redacted=true`) checkpoint restores messages as semantic continuation, resets the prompt-accounting baseline, and rotates `cache_identity` when supported.

## Resource economics

CAST optimizes **whole-task cost** (actions + summaries + retries + cache disruption + wall time), not raw summary compression ratio. For an estimated `N` remaining calls:

```text
summary call + cache-disruption cost < N × (raw range cost − semantic entry cost)
```

- A fold with `N = 0` (at task finish) cannot repay itself, which is why finish, `trunk`, and `fresh` forks checkpoint locally without summarizing.
- For empirical evaluation and hillclimbing across sessions, measure total work with **cache-adjusted tokens**:

```text
D = I + O − 0.9 × R
```

where `I` is inclusive input tokens, `O` is output tokens, and `R` is provider-reported cached read tokens (when reported; for providers that omit cache usage, cache credit is **`UNKNOWN`** rather than assumed zero, and disjoint cache buckets must not be subtracted twice from uncached input). See [optimization](optimization.md) for measurement noise floors and paired evaluation rules.

## Implementation anchors

`worker_context.bound_context_continuation`, `checkpoints.write_epoch_checkpoint`, `summary_trunk.partition_summary_trunk`, `append_summary_entry`, `compile_k0_projection`, `rollover_summary_trunk`, and `context_policy.CastPolicy`.
