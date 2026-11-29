# Session heads

**Status:** proposed, not implemented. Current source has neither a
`ChildSessionHead` nor a child-session head-advance event; nothing on this page
describes shipped behavior. It records the contract a future implementation
must satisfy. Current owners stay as they are:
[child lifecycle](subagents.md) for admission and joins, [interactive
TUI](interactive-tui.md) for the interactive branch, [CAST](context-engine.md)
for checkpoints, [events](events.md) for the existing durable vocabulary,
[operations](operations.md) for recovery.

## Identity: one logical session, many executions

A logical child session is a coordinator-scoped conversation that may span
several worker executions. Its key is `(coordinator scope, logical_session_id)`.
The existing coordinator allocates or accepts a non-empty `logical_session_id`
once and enforces uniqueness in that scope. Do not derive it from a path, treat
it as globally unique, or mint a UUID for every node. Portable cross-root
transfer is out of scope.

`task_id` identifies one execution, not the continuing logical child. For
example, revision 1 of `session-b` may come from `child-exec-1`, while revision
2 comes from `child-exec-2`. Each accepted revision maps to its source execution
`task_id`, worker `generation`, accepted terminal-result evidence, and
continuation checkpoint. A worker restart keeps its execution `task_id` and
advances its generation; a later logical-session continuation uses a new
execution `task_id`.

Keep separate: coordinator scope; `logical_session_id`; ownership parent
(`parent_task_id`); execution `task_id`; worker `generation`; request ID;
accepted head revision; budget allocation; checkpoint lineage; context
source/mode; Git refs; and workspace locality. A context source is not an
ownership parent, and a checkpoint or cache identity is not a session address.

## One authority and durable promotion marker

The coordinator's ordered durable event history is the sole authority for
accepted child-session heads. The supervisor validates executions and is the
only writer allowed to advance one. `ChildSessionHead` is a replay-derived
read-only projection of the latest accepted marker for a logical session; it
is not a second mutable record, manifest, table, or database.

An interactive coordinator's history consists of per-turn
`turn-NNNN/.cambium/events.db` stores plus the root event stream where
applicable. The existing ordered reader combines them across turns. The
coordinator scope namespaces child logical IDs. `InteractiveSession` owns
`interactive.json` and its interactive-branch seed pointer, which is adopted
only after current plan/result/event/checkpoint validation. It does not own or
mirror child-session heads. A non-interactive coordinator uses its existing
session event history. No second mutable head store is introduced.

The commit point is a new event kind, **`child_session_head_advanced`**
(proposed; absent from current source). Its event envelope identifies the
source `task_id`/generation and unique `request_id`. Its payload binds:

| Field | Meaning |
| --- | --- |
| `logical_session_id` | Stable coordinator-scoped child identity |
| `expected_revision`, `revision` | Compare-and-advance from `r` to exactly `r+1`; `0` means no accepted head yet |
| `source_task_id`, `source_generation` | Execution whose result and checkpoint are accepted |
| `result_ref` | Turn and sequence of the supervisor-accepted terminal result |
| `checkpoint_ref` | Validated continuation checkpoint produced by that execution |
| `context_input` | Typed mode and source logical session/revision/checkpoint used by this execution |
| `continuation_mode` | `trunk` (exact) or `semantic` representation of the new checkpoint |

The future implementation must add this kind to `store.CRITICAL_KINDS` and
append it through the existing `EventStore` writer. **The kind is not critical
or implemented today.** A successful critical append is acknowledged only
after its fsync barrier. The current writer may leave a timed-out critical
append queued for later write, so timeout is an unresolved outcome, not proof
that the head stayed old or advanced. Do not return success or admit another
advance for that logical session until the coordinator replays and resolves
that request's marker; do not blindly retry it. Write and validate the
checkpoint before appending the marker, but do not claim a transaction across
the checkpoint file and event database. If no marker is committed, the
checkpoint remains unaccepted and the old head stays current; after the
critical append is acknowledged, replay finds the new head. Never copy the
projection into a second mutable file.

Before spawning, the coordinator serializes admission under its existing
single-writer/session lock and compares the caller's expected revision with
the latest accepted marker. A stale revision is rejected before work starts.
A request for a logical session that is already active is rejected as busy,
not hidden in a queue. A duplicate already-accepted request resolves to its
recorded marker rather than executing or advancing twice. The supervisor must
still match the source generation when validating the result.

The first accepted head is revision `1` (`expected_revision=0`). Each accepted
continuation advances by exactly one. A later revision uses a distinct
execution `task_id`; worker retries, process generations, and context folds do
not increment the logical head revision. Request IDs and budget allocations
are distinct from both execution identity and head revision.

## Read-only promotion and context requirements

A worker result is provisional. The prior accepted revision stays unchanged
until the supervisor has validated the matching execution `task_id`,
generation, request, successful terminal result, and checkpoint evidence; the
coordinator has compared the expected revision; and the proposed critical
`child_session_head_advanced` marker has been fsync-acknowledged. A model
summary, worker claim, result file, or checkpoint alone is not a head advance.
If validation fails, no new revision is accepted. If the critical marker append
times out, its outcome is unresolved; it is not reported as accepted or rejected
until coordinator replay settles it.

The first supported slice is read-only. A continuation of an existing logical
session must use one of these actual next-context representations:

* `trunk`: exact compatible, unfitted context whose persisted messages equal the
  bytes sent to the provider (without `cache_key.redacted=true`, the historical
  field name for oversized messages fitted to checkpoint caps), after CACHE-2's
  active endpoint/authentication/enabled-provider/effective-environment checks
  have been implemented and verified; or
* `semantic`: a validated summary-only checkpoint.

The `fresh` context mode is valid for initial work, not a silent replacement
for a prior logical-session head. A fitted (non-exact) checkpoint's terminal raw
tail cannot become semantic context: never strip it, invent a summary, or
silently downgrade. The current terminal finish path writes an epoch context
checkpoint containing provider messages and a continuation suffix, without an
extra paid summary. This is not an ordinary turn/recovery checkpoint, and its
persistence does not make a fitted raw tail summary-only or eligible for
semantic continuation. A completed child is not automatically continuable. If
an ordinary execution does not yield a valid exact continuation representation,
the implementation must produce a genuine validated semantic checkpoint
within the existing accounted fold path, before admission deadline `D`; no
extra summary call may start after `D`. Completion deadline `H`, token
accounting, and budget defaults remain owned by [CAST](context-engine.md).

If neither valid representation exists, preserve the prior head and do not
append the marker. The execution result may remain reportable under its
existing result contract, but that is not a successful continuation of the
logical session. Refusing promotion for every ordinary child is not sufficient
to implement ADR-2. Exact compatibility is not proof of a provider cache hit;
only provider-reported usage evidence establishes a hit. Read-only completion
does not advance Git or manufacture a commit.

## Distinct identities

A session head binds references; it does not merge them. Kept separate:

| Kept distinct | From |
| --- | --- |
| Coordinator-scoped `logical_session_id` | Execution `task_id` and filesystem path |
| Ownership parent (`parent_task_id`) | Context source and logical-session key |
| Revision -> source execution task/generation | Logical ID, request ID and budget allocation |
| Checkpoint references and their derivation | Each other and from any head value |
| Context input and next-continuation reference | Provider identity and cache lineage |
| Candidate, base and accepted Git OIDs | Each other and from any checkpoint |
| Locality/workspace locator | Task identity and checkpoint identity |
| Cache/provider lineage | Context compatibility or a provider cache hit |

Git plus the supervisor sequencer establish accepted artifacts. A
cache-compatible checkpoint is compatibility evidence, not a cache hit, and
never proof that code was integrated.

## Budget and future writable boundary

Keep all current budget defaults and allocation boundaries in
[CAST](context-engine.md). A new execution for an explicit continuation uses
the existing admission/resume allocation semantics; a logical head revision
does not itself mint another allocation. Worker restarts and context joins do
not renew one. Any fold needed to establish a semantic continuation is paid,
accounted, and completed within the current `D/H` rules; no post-`D` model call
is permitted. No budget policy change is proposed.

This first slice accepts read-only child sessions only. Writable continuation
and head promotion must wait until the local supervisor binds a head advance to
accepted Git publication evidence and ADR-3 demonstrates recovery/replay,
including the crash cut between publication and head acknowledgement. Do not
claim an atomic transaction across these independent records.

## Remote-subtree boundary: future requirements only

No remote execution is authorized here. Any future remote subtree must satisfy
all eight boundaries:

1. Execute only under locally issued logical-session, revision, execution, and
   generation identity, and locally authorized provider/model/effort lanes.
2. Preserve complete private work across disconnects; bounded salvage is not
   complete-work retention.
3. Make events replayable and deduplicatable, and identify transferred
   artifacts by content.
4. Reject stale generations and duplicate advancement at the local authority.
5. Transfer only sanitized context and artifact references—never credentials
   or claims of transferable provider KV state.
6. Represent cancellation uncertainty honestly; a dropped connection does not
   prove the remote worker stopped.
7. Return a candidate against an explicit base; remote execution cannot
   advance a locally accepted Git head.
8. Keep verification evidence, integration, and publication under the local
   supervisor, tied to the exact accepted candidate.

These are future protocol requirements, not a remote runtime, host change, or
new mandatory publication test/lint/approval gate.

## Non-goals

No universal graph runtime, per-node UUID system, second database, daemon,
framework, new cache, writable child continuation, or remote placement. No new
mandatory test, lint, approval, or publication gate. These docs specify a
proposal; source and executable behavior must exist before it can be called
implemented.
