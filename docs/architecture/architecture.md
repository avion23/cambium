# Runtime architecture

**Status:** current runtime map. Source and executable checks take precedence
over this file. Paths are relative to `src/cambium/`.

## Five domains

Each domain has its own owners and identities. A value from one domain never
proves a fact in another: a summary does not prove a merge, a compatible
checkpoint does not prove a cache hit, a task id does not name a provider.

| Domain | Primary owners | Owns | Does not own |
| --- | --- | --- | --- |
| LLM context (CAST) | `summary_trunk.py`, `context_policy.py`, `worker_context.py`, `checkpoints.py` | Working set `H + M + S1..Sn + R`, K0 rollover, `trunk` / `semantic` / `fresh` fork projections | Git state, provider cache residency, task ownership |
| Git and workspace | `merge.py`, `supervisor_worktree.py`, `supervisor_merge.py`, `fencing.py` | Isolated worktree, base commit, candidate branch, serialized integration, accepted `main` | Model claims or summaries |
| Execution and budgets | `supervisor.py`, `supervisor_generation.py`, `supervisor_plan.py`, `supervisor_children.py`, `worker.py`, `child_policy.py`, `tasktree.py` | Task ancestry, worker process and generation fence, turn/token/wall budgets | Context representation |
| Provider, transport, cache | `provider_config.py`, `auth.py`, `oauth.py`, `routing.py`, `selection.py`, `diffundo*.py`, `provider_scheduler.py` | Route, model, credential, lease, lane concurrency, quota windows, shared cooldowns, retry/fallback, provider-reported cache hits | Local prefix-hash equality, durable memory |
| Durable evidence and measurement | `store.py`, `event_replay.py`, `branch_model.py`, `branch_state.py`, `situation.py`, `eval_harness.py` | Append-only `events.db`, immutable checkpoints, read-only history, derived `BranchState` / `SituationFrame`, paired comparison | Live prompt rewriting |

## Execution path

```text
CLI / TUI
  -> oneshot.py (one prompt) or interactive.py (durable turn-NNNN sequence)
  -> supervisor: admit task, allocate worktree, assign provider lane, start worker
  -> worker: build context, request action, execute tools, checkpoint
  -> Diffundo: provider transport, deadlines, retry/fallback, usage
  -> worker result envelope
  -> supervisor: validate artifact against worktree, publish, join children, resume parent
  -> durable events -> render.py / cambium.ui / inspection commands
```

The supervisor owns these transitions: a provider call does not publish code, a
successful tool does not finish a task, and a child result does not put the
child's code into the parent tree.

## Module ownership (77 modules)

| Module | Owns |
| --- | --- |
| `__init__.py` | Lazy public API: `OneShotConfig`, `run_oneshot`, `run_plan`, `PlanResult`, `TaskResult`, `InteractiveSession`, `inspect_state`, `inspect_session`, `compare_runs` |
| `__main__.py` | `python -m cambium` forwarding to `cli.py` |
| `cli.py` | Argument parsing and subcommand dispatch |
| `cli_support.py` | CLI argument types and helpers shared without importing `cli.py` |
| `doctor.py` | `cambium doctor` readiness checks, optional live OAuth probe |
| `oneshot.py` | `cambium run`: one prompt, one supervisor session, canonical root result |
| `interactive.py` | `InteractiveSession`: one branch across operator turns, one `turn-NNNN` run directory per turn |
| `interactive_state.py` | Interactive manifest, turn-directory discovery, seed/anchor advancement, reconnect adoption |
| `session.py` | Read-only session discovery for `cambium session` |
| `results.py` | Canonical worker, parent, and root `Result` shapes |
| `supervisor.py` | Asyncio runtime, `run_plan`, event emission, restarts, shutdown |
| `supervisor_generation.py` | One worker generation: process lifecycle, wire validation, warm reuse |
| `supervisor_plan.py` | Plan validation, provider admission, lane routing, `PlanResult` / `TaskResult` aggregation |
| `supervisor_children.py` | Dynamic child admission, context-fork and lane pinning, child-result publication |
| `supervisor_merge.py` | Merge publication, startup reconciliation, conflict-resolver children, join invariant |
| `supervisor_wire.py` | Worker wire validation, bounded envelopes, response reconstruction |
| `supervisor_worktree.py` | Worktree lifecycle, history fencing, salvage capture, orphan reclamation |
| `merge.py` | Serialized merge sequencer: expected-old ref advance, staging, quarantine |
| `fencing.py` | Worktree-local generation fencing |
| `tasktree.py` | Task DAG; `MAX_DEPTH = 3`, `MAX_WIDTH = 8` |
| `child_policy.py` | `context_mode` × `placement` validation and defaults |
| `ipc.py` | NDJSON line framing for supervisor/worker messages |
| `process_env.py` | Least-privilege subprocess environments; forwards only the operator's Git identity |
| `worker.py` | Model/action loop and tool-execution orchestration |
| `worker_config.py` | Worker configuration, wire payload validation, provider routing, fenced Git |
| `worker_wire.py` | Stdio wire session, tool-lifecycle acknowledgements, heartbeats, fenced commit publication |
| `worker_actions.py` | Action parsing, usage telemetry, prompt/fork assembly, stall detection |
| `worker_context.py` | Provider progress bridge, `SituationFrame` projection, checkpoints, CAST folds |
| `schemas.py` | Model-facing tool and action JSON Schemas |
| `tools.py` | Workspace-contained tool implementations |
| `lint_diag.py` | Post-edit Ruff diagnostics fed back to the worker |
| `code_index.py` | `repo_query` scans and the optional one-shot LSP query |
| `diffundo.py` | Call-time router: attempts, retry/fallback, shared-cooldown pause (`DEFAULT_PAUSE_TIMEOUT_S = 15.0`), `summary_call` |
| `diffundo_runtime.py` | Router runtime state: provider health, `TokenBucket` / `TierPauses`, `SharedQuota`, `LanePins`, candidate ordering |
| `diffundo_wire.py` | Chat Completions and Codex Responses wire codecs, SSE reader |
| `diffundo_errors.py` | Failure vocabulary and HTTP/provider error classification |
| `diffundo_types.py` | Leaf types and constants (`DEFAULT_SUMMARY_CALL_BUDGET_S = 120.0`) |
| `provider_config.py` | `providers.json` loading and validation |
| `auth.py` | API-key store (`cambium auth set --stdin`) and fixed launch profiles |
| `oauth.py` | Codex ChatGPT OAuth store, refresh manager, device flow |
| `routing.py` | Task admission candidates, debt balancing, quarantine expiry (`QUARANTINE_RETRY_S = 900`) |
| `selection.py` | Pure quality/cost/latency scoring of candidates |
| `provider_scheduler.py` | Lease values, SQLite `QuotaLedger` reservations, `provider_cooldowns` table |
| `store.py` | SQLite WAL `EventStore` with one writer thread |
| `jsonutil.py` | Strict JSON parser hooks |
| `atomic_file.py` | Stdlib-only ordinary atomic file replacement and directory fsync; secure credential replacement stays in `auth.py` |
| `checkpoints.py` | Immutable checkpoint I/O, hashing, chunking, provider-boundary descriptors |
| `event_replay.py` | Durable replay, interactive cursor paging, status projection |
| `summary_trunk.py` | Append-only summary entries, K0 projection and rollover |
| `context_policy.py` | `CastPolicy` bounds and `rollover_decision`, `should_fold_amortized`, and pure `CastState` FSM (`cast_step`) |
| `branch_model.py` | Immutable branch value types and versioned serialization |
| `branch_state.py` | `BranchState` reducer and `inspect_state` |
| `situation.py` | Bounded `SituationFrame` renderer (full, epoch, delta) |
| `state_view.py` | One recorded-state reader for model, CLI, and TUI |
| `branch_history.py` | Read-only history projection behind `branch_history` |
| `branch_refs.py` | Stable `branch:` / `tool:` references |
| `textutil.py` | Pure sanitization, formatting, display width |
| `render.py` | Headless result, event, and usage rendering |
| `observability.py` | Event-sourced `SessionSnapshot` and counters |
| `stats.py` | Pure aggregation of `usage_event` rows and canonical inclusive/disjoint `usage_breakdown` (`TokenUsageBreakdown`) |
| `prompts.py` | Fixed protocols plus replaceable `coding` / `summary` policy text |
| `eval_harness.py` | `inspect-run`, `eval`, `compare` |
| `benchmark.py` | Repository-task rollouts through the normal supervisor |
| `prompt_optimize.py` | `cambium optimize prompts` (GEPA / zero) and atomic policy deployment |
| `lm.py` | Lazy DSPy `CambiumLM` adapter routing through `Diffundo.call` |
| `ui/__init__.py` | Frontend package marker; imported only at frontend boundaries |
| `ui/tui.py` | Interactive controller, slash commands, focus |
| `ui/tui_screen.py` | Primary-buffer linear timeline, transient status and input rows |
| `ui/terminal.py` | Terminal capability probes, POSIX key input via `add_reader`, synchronized frame output |
| `ui/transcript.py` | Bounded transcript projection from durable and streaming events |
| `ui/history.py` | Transcript reconstruction from durable session history on reconnect |
| `ui/activity.py` | Live event activity into the status description |
| `ui/status.py` | Pure session/quota projection into status rows |
| `ui/event_kinds.py` | Event vocabulary shared by transcript and activity |
| `ui/formatting.py` | Terminal formatting and renderer-owned SGR |
| `ui/render_markdown.py` | Rich Markdown rendering |
| `ui/monitor.py` | `cambium monitor` / `cambium-monitor` live dashboard |

## Import boundaries

- Orchestrators (`supervisor.py`, `worker.py`, `diffundo.py`) import their
  lower layers (`supervisor_*`, `worker_*`, `diffundo_*`); lower layers never
  import back.
- Headless core and the lazy exports in `__init__.py` never import `cambium.ui`
  or `dspy`. Only `lm.py` / `prompt_optimize.py` import DSPy, lazily.
- No module imports another module's `_private` name.
- Every tool in `schemas.py` has exactly one dispatcher in `tools.py`, and
  vice versa.

[`scripts/check_architecture.py`](../../scripts/check_architecture.py) enforces
these boundaries.

## Worker tools

`schemas.py` exposes nine tools; `tools.py` dispatches each:

```text
read_batch  write_file  edit_file  run_shell  git_op
repo_query  branch_history  inspect_state  delegate
```

Exact arguments and history-reference shapes: [context-branch reference](../reference/context-branches.md).
State inspection: [agent-state reference](../reference/agent-state.md).
Delegation semantics: [subagents](subagents.md).

## Boundaries

- Task ownership, conversation context, accepted Git state, and provider cache
  lineage are separate identities ([subagents](subagents.md), [CAST](context-engine.md)).
- Provider feasibility is checked before ranking; leases, call-time health, and
  account quotas have different owners ([provider routing](provider-routing.md)).
- Published context prefixes are immutable; cache availability never changes the
  semantic request.
- Tool observations, executed checks, and accepted Git heads establish effects;
  model text proposes them.
- Frontends render durable events and send operator input; widget memory is not
  recovery state ([terminal interface](terminal-interface.md)).

## Verification gates

```sh
./scripts/install_hooks.sh          # sets core.hooksPath to .githooks (pre-commit, pre-merge-commit, pre-push)
uv run ruff format --check src tests scripts
uv run ruff check src tests scripts        # C901 <= 15, PLE, RUF100, PIE, T10
uv run mypy src/cambium
uv run python3 scripts/check_architecture.py
uv run pytest -q
```

`check_architecture.py` fails on: a cycle in the layer DAG, a headless module
importing `cambium.ui` or `dspy`, a cross-module `_private` import, a mismatch
between `schemas.py` tools and `tools.py` dispatchers, and a module path named
in docs that does not exist.

`pytest -q` runs every offline contract, including process checks, and excludes
`-m acceptance`. It does not exercise a real terminal or provider. Live
acceptance consumes real quota:

```sh
uv run pytest -n 0 -m acceptance tests/acceptance/test_live_frontends.py -q
uv run pytest -n 0 -m acceptance tests/acceptance/test_live_coding_gate.py -q
uv run pytest -n 0 -m acceptance tests/acceptance/test_live_provider_matrix.py -q
```
