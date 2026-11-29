# Runtime architecture

**Status:** current runtime map. Source and executable tests take precedence.
Design rationale is in [agent operating model](agent-operating-model.md).

## Five orthogonal domains

Cambium separates five independent concerns; never conflate one with another:

| Domain | Primary owners | Owns | Does NOT own |
| --- | --- | --- | --- |
| **LLM Context (CAST)** | `summary_trunk.py`, `context_policy.py`, `worker_context.py` | Prompt working set `H + M + S1..Sn + R`, deterministic K0 rollover, `trunk` / `semantic` / `fresh` fork projections | Git state, remote cache residency, task ownership |
| **Git & Workspace** | `merge.py`, `supervisor_worktree.py`, `supervisor_merge.py` | Isolated worktree, base commit, candidate branch, serialized supervisor integration, accepted `main` | Model claims or summaries |
| **Execution & Budgets** | `supervisor.py`, `supervisor_plan.py`, `supervisor_children.py`, `worker.py`, `child_policy.py`, `fencing.py`, `tasktree.py` | Root/child task ancestry, worker process & generation fence, budget allocation (`turns`, `tokens`, `wall D/H`) | Role hierarchy or context representation |
| **Provider, Transport & Cache** | `provider_config.py`, `auth.py`, `oauth.py`, `routing.py`, `selection.py`, `diffundo.py` (`diffundo_*`), `provider_scheduler.py` | Route/model/auth, lease, lane concurrency, quota windows & shared cooldowns, retries/fallback, provider-reported cache hits | Local prefix hash equality or durable memory |
| **Durable Evidence & Measurement** | `store.py`, `checkpoints.py`, `event_replay.py`, `branch_model.py`, `branch_state.py`, `eval_harness.py` | Append-only `events.db`, immutable checkpoints, read-only history retrieval, derived `BranchState`/`SituationFrame`, session inspection & paired comparison | Live prompt rewriting or speculative predictions |

## Execution path

```text
CLI / TUI
  -> oneshot or persistent interactive session
  -> supervisor: admit task, allocate worktree, assign provider, start worker
  -> worker: build context, request action, execute tools, checkpoint
  -> Diffundo: provider transport, deadlines, retry/fallback, usage
  -> worker result
  -> supervisor: verify artifact boundary, publish, join children, resume parent
  -> durable events -> operator display / inspection
```

A provider call does not publish code. A successful tool does not finish a task.
A child result does not by itself put the child's code into the parent's tree.
The supervisor owns these transitions and their ordering.

## Module ownership

| Owner | Responsibility |
| --- | --- |
| `__init__.py` | Lazy top-level public API (`OneShotConfig`, `run_oneshot`, `run_plan`, `PlanResult`, `TaskResult`, `InteractiveSession`, `inspect_state`, `inspect_session`, `compare_runs`); never imports `cambium.ui` or `dspy` |
| `cli.py`, `cli_support.py`, `doctor.py` | Command parsing, frontend selection, quota CLI support, readiness checks, and host health probes |
| `oneshot.py`, `interactive.py`, `interactive_state.py`, `conversations.py`, `session.py`, `results.py` | Single-prompt runs, persistent interactive branch across operator turns, durable interactive session state, conversation index, session discovery, and run result summaries |
| `supervisor.py`, `fencing.py`, `tasktree.py`, `ipc.py`, `process_env.py` | Process/task orchestration (`run_plan`), generation fencing, task-tree invariants, line-framed IPC, and sanitized worker environments |
| `supervisor_generation.py` | One worker generation: process lifecycle, wire validation, and warm reuse |
| `supervisor_plan.py` | Plan validation, provider admission and lane assignment, child specs, `PlanResult`/`TaskResult` aggregation |
| `supervisor_children.py`, `child_policy.py` | Dynamic child admission, deterministic `context_mode` × `placement` defaults, context-fork and placement pinning, child-result publication |
| `supervisor_merge.py`, `merge.py` | Merge sequencer, startup reconciliation, serialized integration, suspended-parent join invariants, conflict-resolver staging |
| `supervisor_wire.py` | Worker wire validation, bounded envelopes, response reconstruction |
| `supervisor_worktree.py` | Worktree lifecycle, history fencing, salvage and orphan reclamation |
| `worker.py` | Model/action loop and tool execution orchestration |
| `worker_config.py` | Worker configuration, wire payload validation, provider routing, fenced Git |
| `worker_wire.py` | Stdio wire session, tool-lifecycle acknowledgements and streaming, heartbeat, fenced worktree commit publication |
| `worker_actions.py` | Action parsing, usage telemetry, prompt/fork assembly, stall detection |
| `worker_context.py` | Provider progress bridge, SituationFrame projection, checkpoint and CAST fold orchestration |
| `schemas.py`, `tools.py`, `lint_diag.py` | Model-facing tool contract, workspace-contained dispatch, and post-edit Python syntax/lint diagnostics |
| `diffundo.py`, `diffundo_wire.py`, `diffundo_errors.py`, `diffundo_types.py`, `diffundo_runtime.py` | Call-time routing, wire/SSE codecs, HTTP/error classification, deadlines, retries, shared-cooldown pauses (`DEFAULT_PAUSE_TIMEOUT_S = 15.0`), low-effort `summary_call`, provider usage, and the lower-layer router runtime state (provider health, token bucket/pauses, cooldown and quota coordination, lane pins and candidate ordering) |
| `auth.py`, `oauth.py`, `provider_config.py`, `routing.py`, `selection.py` | API-key and Codex OAuth credentials, declared capabilities, task admission, and candidate ordering |
| `provider_scheduler.py` | Shared lease/cache values, SQLite `QuotaLedger` reservations, and cross-process transient cooldowns; not another task scheduler |
| `store.py`, `jsonutil.py` | Append-only SQLite durable execution records and canonical JSON encoding |
| `checkpoints.py` | Shared immutable checkpoint I/O, hashing, chunking and provider compatibility |
| `event_replay.py` | Durable event replay, interactive cursor paging and status projection |
| `summary_trunk.py`, `context_policy.py` | Immutable summary entries, deterministic K0 rollover, and trunk bounds |
| `branch_model.py`, `branch_state.py`, `situation.py`, `state_view.py` | Canonical branch values, replay-derived state and bounded `SituationFrame` for model, CLI and TUI inspection |
| `branch_history.py`, `branch_refs.py` | Read-only historical tool/transcript retrieval, stable references and evidence validation |
| `code_index.py` | Bounded source scans and optional configured LSP queries |
| `textutil.py`, `render.py` | Pure text sanitization/formatting and headless CLI result/event rendering |
| `observability.py` | Incremental event reduction and display counters |
| `cambium.ui` (`ui/`) | Terminal controller, primary-buffer timeline renderer, POSIX input, live monitor, session picker, and streaming Markdown rendering; imported only at frontend boundaries |
| `prompts.py` | Versioned coding and summary instructions |
| `eval_harness.py`, `stats.py` | Session inspection, 16-case default benchmark suite, concurrent rollouts and paired statistical comparison |
| `prompt_optimize.py`, `benchmark.py`, `lm.py` | Offline DSPy/GEPA prompt experiments via lazy `CambiumLM`, real rollouts and automatic policy replacement |

Paths in this table are relative to `src/cambium/` (with `__main__.py`
forwarding `python -m cambium` to `cli.py`). The supervisor, worker, and
Diffundo orchestrators drive their respective lower-layer modules
(`supervisor_*`, `worker_*`, `diffundo_*`), which do not import back into the
orchestrators. Headless core and `cambium`'s lazy top-level exports do not
import `cambium.ui` or `dspy`.

## Current agent tools

The active schema and dispatch contain:

```text
read_batch   write_file   edit_file   git_op   run_shell   delegate
repo_query   branch_history   inspect_state
```

Permissions still determine which effects a worker may perform. Navigation and
history are read-only and can share the independent-read batch path. Tool calls
can use direct `name`/`arguments` or a `calls` batch without a redundant type tag;
actual tool arguments still follow their schema.

The model chooses delegation in its ordinary action call. Omitted child policy
and workspace fields are filled by the worker/supervisor; see
[automatic delegation](context-branches.md). No separate classifier runs first.

`prompts.py` loads the deployed coding/summary policies for new sessions.
Interactive sessions pin that text, so replacement does not rewrite a live
CAST prefix. [Optimization](optimization.md) describes GEPA and deployment.
Budget pressure does not disable tools, and a successful shell command is not a
universal completion certificate. A run without a terminal verdict is incomplete.

`repo_query` exposes the existing tree/search/symbol/reference/window scans and
optional LSP adapter. The portable reference scan is lexical, not a semantic
language-service answer. A missing LSP configuration is reported as unavailable.

`branch_history` lists branches or calls, reopens a returned call reference, or
pages a checkpoint transcript. It reads existing artifacts and never reruns a
tool. Interactive references include the enclosing operator turn so counters
repeated in later turns cannot resolve to unrelated evidence.

Exact navigation examples are in [agent-state reference](../reference/agent-state.md);
history and delegation formats are in
[context-branch reference](../reference/context-branches.md).

## State: implemented versus proposed

`state_view.py` uses the existing `BranchState` reducer for model `inspect_state`,
CLI `inspect-state DIR [TASK]`, and TUI `/inspect [TASK]`. It replays the latest
relevant turn separately: sequence numbers from different turns must never be
interleaved. Inspection includes running tasks with no terminal result yet.
The CLI prints the full JSON value. Model and TUI inspection use the same bounded
SituationFrame renderer, including pending/terminal results and provider identity.
Live children precede completed children when space is tight. Truncation points
to existing `branch_history` operations, not unsupported inspection arguments.

The worker also renders a bounded local SituationFrame into its final user-role
loop-state message. It uses BranchState semantics over worker-local observations;
its local watermark is not a durable event-store sequence. After child joins,
the `<cambium-situation>` view exposes the current `task_base` and child
`files_changed` evidence so the parent can audit integrated changes against its
scope. Sent loop-state frames remain in raw history and turn snapshots until a
context fold, so later requests extend rather than rewrite the previous input.
Summary prompts exclude these generated views, but preserve tool observations,
including explicit `inspect_state` output. Immutable epoch checkpoints retain
exact provider-sent bytes for prefix identity. `inspect_state` reads the durable
view shared with the operator. Neither path makes an extra provider request.

`observability.py` still provides incremental display counters. An evidence-linked
WorkLedger and versioned ResultCapsule remain proposals. Existing semantic
entries, child results and Git joins own their data; there is no parallel state
database.

The current source/tests for a feature must land before its status changes from
proposed to implemented. Architecture diagrams and data types alone do not
establish that a worker can use it.

## Important boundaries

* Task ownership, conversation history, accepted Git state and provider cache
  lineage are distinct. See [context branches](context-branches.md).
* Provider feasibility is checked before ranking; leases, call-time health and
  account quotas have different owners. See [provider routing](provider-routing.md).
* Published context prefixes stay immutable. Raw history survives projection
  changes; cache availability never changes the semantic request.
* Model text proposes actions and claims. Tool observations, actual checks and
  accepted Git heads establish effects. Worktree isolation protects parallel
  changes and is not an optional prompt instruction.
* Frontends render events and send operator input; widget memory is not recovery
  state. See [interactive TUI](interactive-tui.md).

## Executable checks

Use focused tests for the owner being changed. The default minimal contract
suite includes every retained offline check, including process checks; only live
acceptance is excluded. Deep offline PTY/reconnect coverage is not in the
minimal contract suite; a green default run does not prove a real terminal or
provider ran.

```sh
python -m pytest -q
python -m pytest -n 0 -m acceptance tests/acceptance/test_live_frontends.py -q
python -m pytest -n 0 -m acceptance tests/acceptance/test_live_coding_gate.py -q
```

The live frontend tests exercise CLI publication and a real PTY coding turn
followed by exact historical retrieval. They use disposable repositories and
configured provider credentials. Report model/provider failures as failures,
not as evidence that the harness path passed.

Record open proposals in the owning document,
not in another copy of the runtime map.
