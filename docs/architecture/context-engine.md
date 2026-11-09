# CAST: Cache-Aligned Semantic Trunking

**Status:** current context model and implementation. The worker and
`summary_trunk.py` implement normal folds, checkpoint forks and K0 rollover.
A typed work ledger and a globally optimized rollover schedule are not implied.

## The model

CAST keeps a compact working context without repeatedly rewriting its useful
past. The model is stateless; the harness owns context and history. A provider
cache makes an unchanged prefix cheaper to process, but losing that cache must
not lose the task.

A branch's active request has this shape:

```text
H  M  S1  S2  ...  Sn  R
│  │  └──────┬──────┘  └─ recent raw actions and observations
│  │         └─ immutable semantic entries
│  └─ branch task message
└─ stable system instructions and tool definitions
```

`H + M` is the stable two-message head in the current implementation. The
system message includes the model identity and tool catalogue. `M` is task
data, not an instruction interpolated into the system head. An exact child
keeps that head and appends its own task in the continuation.

## Cache lineage and lifetime

CAST defines a provider-cache lineage as the tuple of the actual provider,
model, endpoint/auth boundary, `cache_identity`, and the exact provider-sent
request prefix. A provider or model change always starts a new lineage.
Exact-fork admission compares the checkpoint boundary against the active
enabled provider route; missing routes and endpoint/auth-boundary changes
reject local compatibility.

An exact trunk child intentionally does not receive an independent cache
namespace. `supervisor._apply_exact_fork` copies the parent epoch's provider,
model, `cache_identity`, and provider boundary into the child descriptor, while
`Diffundo.bind_provider` rejects provider/model movement. The exact-fork path
binds with `root_task_id=task_id` and no inherited lease, so it creates a
child-rooted lease; inherited-root preservation holds only for callers that
pass an inherited lease. The child then appends its task as one
user message to the checkpoint's full messages. Only the unchanged, eligible
exact prefix before that appended task can be shared; compatible hashes and
checkpoints establish eligibility, not a hit. The exact descriptor shape is in
the [context-branch reference](../reference/context-branches.md#current-context-fork-descriptor-shape).

`Diffundo` returns `cache_identity=""` when the transport exposes no supported
identity. The current supported identity cases are Codex ChatGPT
authentication and OpenCode destinations. An identity is opaque transport
lineage; its absence is not evidence that a remote cache is absent.

Local compatibility invalidators are:

- a provider or model change;
- a missing or disabled active route, or any changed provider boundary;
- `cache_identity` rotation; and
- divergence in the exact provider-sent prefix.

These are local eligibility invalidators, not observations about remote
residency. Local code cannot observe provider cache eviction, TTL expiry, or
whether the prefix is actually resident remotely: each is **UNKNOWN** unless
the provider reports evidence.

Only provider-reported usage is evidence of a cache hit: a
`provider_cache_hit` result or cached-token usage. An explicit
`provider_cache_hit=false`, or reported usage with zero cached tokens, is a
reported miss: no hit. A matching hash, compatible checkpoint, warm worker
process, cache-capability or TTL prediction, or zero cost estimate is not a
hit. **UNKNOWN** is reserved for absent cache evidence, where usage reports
neither `provider_cache_hit` nor cached-token usage; present usage that reports
no hit is a miss. Rotating `cache_identity` starts a new local lineage only on
a supported transport that has a non-empty identity and an active lease; an
identityless transport has no identity value to rotate, and a changed request
prefix can independently change lineage. Rotation does not claim to delete or
evict any provider cache.

The semantic trunk is an **accumulation of useful changes in knowledge**, not a
running prose summary rewritten on every turn. Preserve decisions, findings,
changed artifacts, check outcomes, relevant failed approaches and open work.
Discard routine noise from the working prompt, not from durable history.

## One ordinary fold

Suppose the branch has accumulated raw range `R1`:

```text
before       H M S1 S2 R1
summary call H M S1 S2 R1 <summary-control>
after        H M S1 S2 S3
next work    H M S1 S2 S3 R2
```

The summary call sees the existing trunk for background, but **only `R1` is the
new source range**. `S3` records its semantic delta. Neither `S1` nor `S2` is
rewritten or treated as new raw evidence. The next fold covers `R2`, not `R1`.
The published prefix through `S2` therefore remains byte-identical. The old
request's raw suffix is replaced, so reuse is of that common prefix, not a
promise that the entire next request is cached. A summary request carries no
tools, so native serialization omits the coding head's embedded tool-schema
copy; the coding head itself and the trunk are untouched, and text-only
fallback still receives the original prompt.

An entry may include an optional `verbatim_evidence` list for compact source
artifacts, such as one log line or a small JSON value. Each item must occur
byte-for-byte in one message of that fold's raw range. The parser rejects an
absent, invented, or over-sized claim. The limits are four items, 512 UTF-8
bytes per item, and 1,536 bytes in total. This evidence is semantic payload;
it does not change the raw-range digest or grant exact/cache identity. An
otherwise valid entry whose evidence items fail this raw-range check is not
sent back for a paid repair round: the worker omits the offending items,
logs their original indices, and re-parses the remaining fields. Required
fields never take this path.

An epoch number identifies a published checkpoint snapshot. Ordinary folds
advance that number too; it does not mean that every epoch change rewrites the
trunk. Distinguish an **append-only fold** from a **prefix-replacing K0 rollover**.
Do not infer cache invalidation or a cache hit from the epoch counter alone.

The worker supplies sequence, source digest, source-message count and covered
turn; the model supplies the semantic fields. A successful fold appends one
entry, removes its covered raw range from the active request, and publishes a
successor epoch. Merely appending a summary after the entire transcript would
not reduce the working set and is not CAST compaction.

Normal work appends actions and observations to `R`. The worker folds when the
raw working set crosses its threshold, or when a semantic child needs the new
knowledge. Finishing a task, spawning an exact-trunk child, and spawning a fresh
child do **not** force a summary. They save an exact checkpoint with its recent
raw continuation; a later consumer can compact when necessary. A semantic
delegate does force a fold before suspension. Suspension is allowed only after
that fold publishes a newer checkpoint. A provider error, checkpoint write
failure, or deferred malformed summary leaves the previous checkpoint unchanged
and fails the semantic delegation; it must not suspend against that stale
pre-fold checkpoint. One semantic batch shares one fold, not one summary request
per child. The conditions live in `worker._bound_context_continuation` and
`worker._run_agent_loop`.

Per-task context settings (`max_transcript_chars`, `rolling_compact`,
`rolling_compact_threshold_high`, and `cast_policy`) can be supplied through
`OneShotConfig` or a plan task. The supervisor forwards them in both worker init
and task messages, including restart/reuse paths. Unset one-shot values are
omitted, retaining the worker's production defaults; explicit `false` values
are not replaced by the context-reuse default.

Checkpointing is local persistence. Summarizing is a paid model operation.
Keeping them separate means a completed short task does not fail merely because
an unnecessary summary provider is unavailable. Both a one-call finish and a
blocking exact child can retain useful history without a single summary call.

Each summary validation rejection emits a bounded `summary_contract_failure:`
log before retry or deferral, without raw summary bodies or parser exception details.
Reports count these separately from invalid actions and transport failures. Served
but rejected responses retain successful usage accounting and budget charges.

Malformed summary output leaves the prior trunk and raw tail intact while the
bounded deferral path applies. Ordinary folds can also defer transient provider
timeouts/errors with no HTTP status, status 408, or a server-error status. Each
fold has at most two attempts. After two consecutive unsuccessful ordinary folds
(or an unsuccessful fold at the context-message limit), the worker saves its
unchanged raw range, cumulative usage, and workspace identity in a turn checkpoint
and reports a **compaction pause**, not task success or a fatal compaction error.
The checkpoint itself carries the pause discriminator, so a supervisor crash
before its later pause event cannot hide the recoverable state. A final completed
tool batch may exceed the action-message cap; the saved paused transcript permits
only that bounded batch overshoot, and continuation summarizes it before another
action call.
Turn checkpoint schema 2 binds the original task ID, not just its sanitized path.
Plan and child admission reject task IDs whose checkpoint namespaces collide.
Older turn checkpoints without that identity are not accepted for continuation;
their source work is not migrated or discarded.
The supervisor records critical `compaction_paused`, retains the worktree without
staging, committing, or publishing unfinished work, and stops with root status
`suspended` and exit code 5. It does not automatically respawn the worker. The
reason includes the checkpoint, worktree, and `cambium session resume <session>`
command. A changed workspace refuses checkpoint reuse and remains preserved.
Disabling context reuse on replay is rejected rather than truncating the history.
Explicit same-session continuation restores the raw context before any provider
call; it retains the failure counter and usage. A failed retry pauses again,
whereas a successful fold resets the counter. A pause is not an exact-cache claim.

The correction retry states the safe validation error and the required JSON shape;
rejected summary text is never included. Summary validation is unchanged. Mandatory
semantic folds cannot defer invalid summaries or transport failures; quota,
policy/configuration errors, exhausted content-filter recovery, invalid or missing
usable usage, and wall/token limits remain fail-closed. A failed fold cannot erase
its source or authorize semantic delegation from a stale checkpoint. This bounded
CAMB-3 budget-stop suspensions are implemented for `turn_limit`, `token_budget`,
and `wall_clock`, alongside the existing `compaction` pause. Defaults are
10,000,000 tokens, 2,000 turns, and 18,000 wall seconds; zero disables only
token and turn caps.

An explicit task admission or operator resume creates one budget allocation,
independent of worker generations. Its stable allocation ID, absolute deadline
ceilings, and token-window state persist across automatic worker restarts and
context joins; neither renews the budget. A same-turn, summary-only continuation
also receives a fresh allocation when explicitly resumed. Historical usage,
completed-turn numbering, commits, and compaction-failure evidence remain
cumulative. A suspension does not automatically respawn the task or publish
unfinished work; resumption is explicit. These recovery checks are not a new
mandatory publication-verification gate.

For wall execution, D is the admission deadline and the default completion
deadline is H = D + 120 seconds (up to 120 seconds of grace). Stricter
transport/watchdog bounds and cancellation may end execution earlier;
cancellation wins. No new model, summary, retry, or fallback request may start
after D. An already-started request and its accepted action/batch may finish and
checkpoint by H. Failure to reach a safe boundary by H is a genuine hard timeout:
the root result and Plan CLI exit 3, while a generic timed-out task result is
`failed` with its typed timeout phase. It is not a suspension and must never
claim resumability. The worker-process suspension exit 3 remains distinct from
the suspended root-result exit 5.

The combined CAMB-3 offline check passed 176 cases in 12.54 seconds; Ruff for
`src` and `tests`, plus the diff check, passed. Focused loopback, process and CLI
checks and independent review also covered explicit allocation reuse, restart
and context-join accounting, branch/workspace/checkpoint refusals, spaced resume
paths, and the hard-H timeout without a false pause. These checks do not establish
live-provider behavior, power-loss durability, day-scale deadline behavior, or
provider-cache benefit.

Summary transport uses its configured logical call budget, capped by the task's
remaining wall budget. An actively streaming summary is not cut off by the
ordinary HTTP-duration deadline before that headroom is used. Socket inactivity
timeouts and the task wall deadline still apply. These are runtime rules, not
evidence of a successful real-provider run.

## What remains outside the prompt

Events and checkpoints retain the exact evidence. `branch_history` lists calls
and reopens one action/observation or a bounded transcript window. Reading
history produces a new observation; it never re-executes the old command or
rewrites an old summary.

Distinguish the storage objects:

| Object | Purpose |
| --- | --- |
| Event log | Ordered execution and usage observations |
| Ordinary turn checkpoint | Resumable transcript/workspace snapshot; may be updated while a batch finishes |
| Immutable epoch checkpoint | Published provider prefix, continuation and compatibility identity |
| Git commit/worktree | Actual artifact state, separate from remembered conclusions |
| Provider cache | Optional reuse of request processing, not durable agent memory |

An automatically generated SituationFrame is a transient view, not new evidence.
The worker sends a freshly rendered full bounded frame with every agent-action
request, including after a resume and across context epochs. Each frame carries
provenance for that request. Already-sent frames remain immutable in the bounded
raw tail and turn checkpoints until that range is folded: removing an old frame
rewrites the conversation and breaks growing-prefix caching on Codex even when
the preceding messages are unchanged. The newest frame is current; older frames
describe earlier turns. They count toward the existing raw-tail limits. Summary
calls exclude these generated views and use their own summary
prompt over the completed raw evidence range, so their inputs remain the
immutable completed evidence and trunk. The compact
loop-status suffix retains the live budget, turn, epoch, code-change,
verification, progress and token-accounting constraints. An explicit
`inspect_state` call is different: its returned view is a recorded tool
observation and remains in history and the raw tail. Summary input filtering
excludes only generated loop-state messages; it must not delete similarly formatted
tool results or user text. The same bounded renderer serves model and operator
inspection without creating a second state store.

A retained summary is not proof that a check passed. A passing check describes
the code it ran against, not a later merged tree. The current runtime retains
check observations but does not claim that a successful shell command proves
arbitrary task correctness. Repository benchmarks check the accepted artifact
with an external executable criterion.

## Corrections and K0 are different

Within an ordinary trunk, corrections append `decisions_superseded` or
`facts_invalidated` together with new conclusions. Old entries stay intact.

Eventually even semantic entries can fill the working set. K0 is the separate
rollover operation:

```text
old epoch    H M S1 S2 ... Sn       retained unchanged in history
new epoch    H M K0                 new cache lineage
later        H M K0 S1' S2' ... R
```

The K0 compiler is deterministic Python, **not a model recursively summarizing
summaries**. Semantic entries can use stable labels: `D1` for a decision, `F1`
for a fact, `O1` for an obligation, and `V1` for a check. Unlabelled items use
exact text identity. These are identifiers within the existing string lists,
not another ledger or database.

For example, a later delta can replace `F1: strings concatenate` with
`F1: strings now raise TypeError`, put `O1` in `open_items_resolved`, and put
`V1` in `verification_invalidated` when its earlier Git head is obsolete. K0
removes those old active values and retains the replacement, unresolved work,
and still-applicable checks. Invalidations apply before additions in the same
delta, so a replacement is not accidentally deleted. Repeated closure of an
already absent label is harmless; it must not block compaction.

K0 carries a bounded recent history of unique `verbatim_evidence` items in
source order. Newer snippets evict older ones when the four-item or 1,536-byte
limits are reached; any loss is named in K0's outcome. It does not create,
relabel, or revalidate evidence after the fold.

Original entries remain unchanged and accessible through history. The model
must identify a correction or completion from actual evidence. K0 does not infer
semantic contradiction, automatically prove an obligation complete, or turn a
shell exit code into proof of task correctness. Its active state is only as good
as those recorded deltas; it is not a lossless transcript or a proof system.

Manual `/compact` materializes available semantic entries into K0 and keeps any
recent raw tail unchanged. K0 describes the summarized range, not a claim that
nothing has happened since: a child join or passing check in the later raw tail
can already have resolved an item still listed there. Its outcome states that
boundary explicitly. The next semantic fold records the corresponding closure;
compaction does not guess it from arbitrary prose or add a paid summary call.
With no semantic entries it reports that fact rather than inventing a model-free
summary. Both manual and automatic rollover reset the prompt-accounting baseline
because the active prefix changed.

`context_policy.CastPolicy` currently rolls over after more than 16 segments by
default. Its optional trunk-token bound is disabled at zero. The economic
helpers are not the live policy owner. A rollover must restore the configured
bounds; large irreducible semantic state can still exceed them.

Because K0 replaces the active semantic prefix, the next request can be cold.
The worker resets the prompt-accounting baseline rather than pretending it is
another append to the previous cached prefix. Earlier epoch files remain
unchanged. The active trunk grows by immutable additions between rollovers; every
published checkpoint remains immutable even after a rollover. These are the
two meanings of append-only here, not a requirement to carry all old summaries
in every future request.

## Branches

CAST defines what a child can inherit: exact trunk, semantic trunk, or fresh
context. Delegation defaults and provider placement belong to
[context branches](context-branches.md); child admission and artifact joins
belong to [subagents](subagents.md). Exact values are in the
[context-branch reference](../reference/context-branches.md).

An exact fork requires compatible request identity and a checkpoint whose
persisted messages equal the bytes sent to the provider; that proves only
semantic compatibility, not a provider cache hit. A checkpoint in which an
oversized message had to be fitted to the checkpoint caps is stored with
`cache_key.redacted=true` (historical field name) and is never an exact fork.
Semantic reuse exports only validated summary entries from the persisted
checkpoint under a fresh provider head. Semantic context is provider-neutral:
it does not carry cache identity or claim a provider-cache hit. For an explicit semantic child, the resolved
required mode crosses the supervisor-worker boundary and the worker fails before
its first provider call if that persisted checkpoint cannot be loaded exactly.
Undeclared automatic compatibility may still report `context_fork_skipped` and
continue fresh. Semantic/fresh forks do not transfer KV cache state.

Semantic reuse can carry validated `verbatim_evidence`. Those items
remain semantic payload and never make the fork exact or cache-compatible.

A same-task epoch resume may continue from a fitted (non-exact) checkpoint's
messages. It does not restore that checkpoint's provider cache lineage and
resets the prompt-accounting baseline; when supported, it starts a fresh cache
identity. This is semantic continuation, not exact prefix reuse.

## Resource economics

CAST optimizes a working set, not the number of tokens produced. Measure the
whole task: action calls, summary calls, retries, input/cache/output usage,
child startup, provider queues, integration, verification and elapsed time.
Every served summary attempt with valid usable usage is recorded, accumulated
and charged to the worker's token budget before semantic parsing, including an
attempt rejected and retried for malformed output. This budget charge is not a
billing measurement; unknown tariffs remain unknown.

For an estimated `N` remaining calls, the break-even comparison is:

```text
summary call + cache-disruption cost
    < N × (cost of the raw range − cost of its semantic entry)
```

This is a decision model, not an implemented optimizer or exact token formula.
Use the provider's actual cache tariff and account accounting when known.
Measure cold and warm requests separately. A final fold with no future consumer
cannot repay itself through replay savings alone, which is why ordinary finish
only checkpoints. The current threshold policy does not forecast `N`; further
changes need task-level measurements, not a compulsory economic-model call.

Provider quota, request capacity and placement are separate from CAST and are
documented in [provider routing](provider-routing.md). For CAST decisions, use
provider-reported cache/input/output evidence; a matching prefix alone is not a
cache hit. The TUI labels byte-derived context sizes as estimates.

## Reading a trace

Inspect `usage_event.call_kind` to separate action calls from summary calls.
Inspect `context_checkpoint` and `context_epoch_advanced` for the published
projection, and `branch_history` for the raw tool evidence it covers. A tool
proposal, child admission, accepted child artifact and passing combined check
are different events; do not fold them all into "the child finished".

A context checkpoint, cache descriptor, or compatible exact fork proves only
that a prefix is eligible for reuse. Count a cache outcome only when a
`usage_event` carries provider-reported `provider_cache_hit` or cached-token
evidence; leave the outcome unknown when those fields are absent.

For example, a failed check followed by a corrected edit should retain the
current result, the relevant failure constraint and any check still owed.
A summary that says only "tests run" has lost that distinction. The model must
supply useful evidence references today; the string-based K0 compiler cannot
infer which obligation a later check discharged. Inspect such losses before
expanding the schema or adding more prompt instructions.

## Prompt experiments

Summary policy is supplied only when a fold is requested. Offline GEPA can
replace coding or summary policy for new sessions; it does not change CAST
semantics or add a runtime classifier. See [optimization](optimization.md).

## Implementation anchors

`worker._bound_context_continuation`, `worker._write_epoch_checkpoint`,
`summary_trunk.partition_summary_trunk`, `append_summary_entry`,
`compile_k0_projection`, `rollover_summary_trunk`, and `context_policy.CastPolicy`
own this path. They use existing events, checkpoints and Git; CAST needs no
vector database, second memory service, or permanent planner/reviewer hierarchy.
