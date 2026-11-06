# Event-kind glossary

Reference for the durable event kinds emitted through `store.EventStore`
(`.cambium/events.db`). Emit sites are file-level; line numbers rot, so none
are given — grep the kind string to find the emitter. `merge_*` covers every
merge-prefixed kind found in the emit sites. `render.py` uses the same
vocabulary.

| Kind | Emit site | Meaning |
| --- | --- | --- |
| `task_queued` | `supervisor.py` | Records a task waiting for provider capacity before provider-lane assignment. |
| `task_assigned` | `supervisor.py` | Records validated task admission, branch/base, provider assignment, requirements, and admission-time alternative-lane availability when that fact is provable. |
| `child_admitted` | `supervisor.py` | Records a validated child revision before its task is created/spawned. |
| `child_rejected` | `supervisor.py` | Records a rejected child proposal; validation, persistence, or child creation failed. |
| `child_result` | `supervisor.py` | Records the bounded child resume envelope the parent consumes at join. |
| `child_failed` | `supervisor.py` | Records a child whose terminal result status was not succeeded, with its bounded reason. |
| `spawned` | `supervisor.py` | Records launch of a fresh worker process and the credential-name allowlist. |
| `init` | `supervisor.py` | Records the supervisor-to-worker initialization handshake for a generation. |
| `ready` | `supervisor.py` | Records the worker's correlated init acknowledgment and readiness to run. |
| `reuse_ready` | `supervisor.py` (worker message in `worker.py`) | Records a worker reporting itself reusable and kept alive for pooling. |
| `run_task` | `supervisor.py` | Records dispatch of the correlated task payload to the ready worker. |
| `worker_reused` | `supervisor.py` | Records dispatch onto a pooled worker process instead of a fresh spawn. |
| `ping` | `supervisor.py` | Records a supervisor liveness ping with its correlated request id. |
| `pong` | `supervisor.py` | Records the worker's correlated pong before its deadline. |
| `protocol` | `supervisor.py` | Records a supervisor-to-worker wire write failure and the worker kill that follows. |
| `parse_error` | `supervisor.py` | Records an undecodable worker stdout line with a truncated message. |
| `log` | `supervisor.py` | Records a bounded worker log/diagnostic line (stderr tail, worker log/error messages, EOF lifecycle notes). |
| `heartbeat` | `worker.py`; forwarded by `supervisor.py` | Worker liveness/progress: `turn`, current `tool`, status, provider phase (`waiting`, `thinking`, `streaming`) and a monotonic `phase_revision`. Only visible streaming may carry a bounded tail; private reasoning text is not emitted. |
| `tool_started` | `supervisor.py` | Records the start of an effectful-tool invocation with its tool id, batch, tool, turn, and batch position. |
| `tool_finished` | `supervisor.py` | Records the finish of an effectful-tool invocation, including its outcome and duration. |
| `tool_event` | `worker.py`; forwarded by `supervisor.py` | Redacted bounded tool invocation/result with turn, outcome, command, and duration. |
| `tool_output_artifact` | `supervisor.py` | Records a durable pointer to the stored tool-output artifact, with its SHA-256 digest and byte count. |
| `tool_output_delta` | `worker.py`; forwarded by `supervisor.py` | Records a bounded, terminal-safe tool-output tail after complete-output redaction, with tool, turn, and stream name. Process text waits for completion, timeout or cancellation so secrets split across reads cannot escape; activity/heartbeats remain live. The model receives its original bounded projection; the independently masked `safe_output` projection and spill artifact serve persistence and displays. |
| `usage_event` | `worker.py`; forwarded by `supervisor.py` | Redacted provider call usage, cost, latency, rate, quota, and context accounting. |
| `provider_boundary_degraded` | `supervisor.py` (worker message in `worker.py`) | Records a provider call that failed at the worker boundary with its typed `error_type`. |
| `checkpoint` | `worker.py`; forwarded by `supervisor.py` | Records an ordinary turn checkpoint reference and commits-so-far. |
| `context_checkpoint` | `worker.py`; forwarded by `supervisor.py` | Records an immutable epoch checkpoint and its cache descriptor (compatibility identity, not provider cache-hit evidence). |
| `context_epoch_advanced` | `worker.py`; forwarded by `supervisor.py` | Records a successful fold from one context epoch to its successor. |
| `context_fork` | `supervisor.py` | Records the parent's epoch and whether a child gets exact or semantic context reuse. |
| `context_fork_skipped` | `worker.py`; forwarded by `supervisor.py` | Records that an unavailable, incompatible, or invalid epoch was not reused. |
| `context_resume` | `supervisor.py` | Records a suspended parent resuming after bounded child results and join checks. |
| `context_resume_failed` | `supervisor.py` | Records a parent resume after child join failing its budget/deadline checks. |
| `compaction_failed` | `worker.py`; forwarded by `supervisor.py` | Records a context-compaction failure with its epoch and bounded reason. |
| `compaction_deferred` | `worker.py`; forwarded by `supervisor.py` | Records a malformed summary or eligible transient ordinary-fold provider failure deferred within the bounded recovery policy; see [CAST](context-engine.md). |
| `compaction_paused` | `supervisor.py` | Critical durable stop after bounded ordinary-fold failures or a failed fold at the context-message limit. Names the identity-bound turn checkpoint retained for explicit continuation; no automatic worker restart or publication. |
| `worktree_salvaged` | `supervisor.py` | Records a bounded dirty-worktree evidence artifact captured before recovery or cleanup. |
| `worktree_pruned` | `supervisor.py` | Records successful removal of a task worktree and branch. |
| `worktree_cleanup_deferred` | `supervisor.py` | Records cleanup being retained/deferred because a safety or removal step failed. |
| `main_worktree_stale` | `supervisor.py` | Records a checked-out main worktree left unrefreshed after publish to preserve caller-owned edits. |
| `provider_infeasible` | `supervisor.py` | Records a provider rejected at admission because its required credential is unavailable. |
| `resource_denied` | `supervisor.py` | Records a heavy-resource gate denial with bounded reasons before provider feasibility. |
| `merge_started` | `supervisor.py` | Records start of private child integration or ref-only publication. |
| `parent_snapshot` | `supervisor.py` | Records the parent base/head snapshot taken before child integration. |
| `child_integration_prepared` | `supervisor.py` | Records prepared child staging (old/new) awaiting the serialized integration advance. |
| `child_integrated` | `supervisor.py` | Records the accepted expected-old child integration ref advance. |
| `join_invariant_failed` | `supervisor.py` | Records that the parent worktree HEAD does not match the accepted integration head at join. |
| `merge_committed` | `supervisor.py`; recovery in `merge.py` | Records an accepted expected-old ref advance, including recovered publication. |
| `merge_failed` | `supervisor.py` | Records merge/publication failure; conflicts carry a structured `merge_conflict` status. A private-integration observer diagnostic may carry `internal=true,recoverable=true` after the integration head is durable; that diagnostic does not reject the task result. |
| `merge_reconciled` | `supervisor.py`; sequencer in `merge.py` | Records startup discovery that the ref advanced before its commit event. |
| `merge_staging_prune_started` | `merge.py`; flushed by `supervisor.py` | Records the start of bounded stale staging/quarantine pruning. |
| `merge_staging_pruned` | `merge.py`; flushed by `supervisor.py` | Records removal of one stale staging/quarantine artifact. |
| `merge_staging_quarantined` | `merge.py`; flushed by `supervisor.py` | Records dirty staging moved into the bounded quarantine. |
| `merge_staging_cleanup_failed` | `merge.py`; fallback in `supervisor.py` | Records staging cleanup failure that prevents silent artifact loss. |
| `resolver_staging_prepared` | `supervisor.py` | Records prepared conflict-resolver staging with diff evidence and conflicted files. |
| `resolver_child_admitted` | `supervisor.py` | Records admission of a bounded conflict-resolver child attempt. |
| `resolver_succeeded` | `supervisor.py` | Records a resolver attempt that produced the accepted integration head. |
| `resolver_failed` | `supervisor.py` | Records a failed or exhausted conflict-resolver attempt with its status and bounded reason. |
| `resolver_cleanup_failed` | `supervisor.py` | Records failure to prune the resolver worktree after an attempt. |
| `response_chunk` | `supervisor.py` (worker `response_chunk` message in `worker.py`) | Critical durable finish-response chunk. Chunks carry exact task/generation/request identity, zero-based contiguous indexes, bounded UTF-8 text (32 KiB per frame; 4 MiB raw ingress and 129 chunks per generation; 16 MiB post-redaction durable output and 513 chunks per generation; 64 MiB raw and 256 MiB durable cumulative session guards), and one final marker. These byte and chunk bounds are transport, redaction-expansion, and backpressure resource guards; they are not a product answer-size target or ceiling. The supervisor buffers the bounded raw sequence, applies session redaction to the assembled response, then rechunks it before persistence; raw text is never persisted or sent to observers. Exact duplicates are ignored; stale, conflicting, gapped, malformed, or post-terminal chunks cannot extend the response. The bounded `result` metadata (`response_chunk_count`, `response_bytes`) lets replay rebuild the valid durable prefix and mark a complete response only after a successful terminal result that was not later rejected by supervisor lifecycle checks; full response text is not copied into the result envelope. |
| `result` | `supervisor.py` (worker envelope in `worker.py`) | Records an accepted terminal worker verdict only when the envelope's `request_id`, `task_id`, and `generation` exactly match the dispatched run. Rejected terminal envelopes still emit a bounded `response_valid=false` marker for replay fencing; accepted records carry bounded `terminal_action` (`type`, `objective_met`, and summary presence) and redacted provider metadata. |
| `exit` | `supervisor.py` (worker `exit_message` in `worker.py`) | Records the worker generation's terminal exit reason. |
| `worker_failed` | `supervisor.py` | Records task/generation failure after protocol, integrity, recovery, or restart exhaustion. |
| `restart_scheduled` | `supervisor.py` | Records a scheduled worker restart with its count, max, and bounded backoff delay. |
| `worker_terminated` | `supervisor.py` | Records an orphaned worker found at startup with its pid, reason, and audited event sequence range. |
| `timeout` | `supervisor.py` | Records a wall, ready, heartbeat, pong, stdin, or terminal-drain deadline timeout and its phase. After an accepted terminal envelope, exit/reuse draining uses the existing bounded exit wait and absolute wall deadline, not the running heartbeat watchdog. |
| `recover` | `supervisor.py` | Records fenced worktree reset/clean recovery and the next generation. |
| `session_ended` | `supervisor.py` | Records final session status and per-task statuses after shutdown cleanup. |

`requires_commit` is an envelope field, not an event kind: the supervisor
passes it from the task spec and the worker echoes it in `result_envelope`.

Worker response chunks may carry transient `redaction_spans`: ordered character
ranges for task-local, cut-derived sensitive fragments. The supervisor validates
them under the same request/generation fence and applies them before durable
chunking. These ranges and the raw response are not persisted or sent to
observers; raw-ingress and redacted-durable byte budgets remain separate.
