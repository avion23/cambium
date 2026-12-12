# Runtime architecture

**Status:** current runtime map. Source and executable checks take precedence
over this file. Paths are relative to `src/cambium/`.

## Five domains

Each domain has its own owners and identities. A value from one domain never
proves a fact in another: a summary does not prove a merge, a compatible
checkpoint does not prove a cache hit, a task id does not name a provider.

| Domain | Primary owners | Owns | Does not own |
| --- | --- | --- | --- |
| LLM context (CAST) ([details](context-engine.md)) | `summary_trunk.py`, `context_policy.py`, `worker_context.py`, `checkpoints.py` | Working set `H + M + S1..Sn + R`, K0 rollover, `trunk` / `semantic` / `fresh` fork projections | Git state, provider cache residency, task ownership |
| Git and workspace | `merge.py`, `supervisor_worktree.py`, `supervisor_merge.py`, `fencing.py` | Isolated worktree, base commit, candidate branch, serialized integration, accepted `main` | Model claims or summaries |
| Execution and budgets ([subagents](subagents.md)) | `supervisor.py`, `supervisor_generation.py`, `supervisor_plan.py`, `supervisor_children.py`, `worker.py`, `child_policy.py`, `tasktree.py` | Task ancestry, worker process and generation fence, turn/token/wall budgets | Context representation |
| Provider, transport, cache ([routing](provider-routing.md)) | `provider_config.py`, `auth.py`, `oauth.py`, `routing.py`, `selection.py`, `diffundo*.py`, `provider_scheduler.py` | Route, model, credential, lease, lane concurrency, quota windows, shared cooldowns, retry/fallback, provider-reported cache hits | Local prefix-hash equality, durable memory |
| Durable evidence and measurement ([TUI](terminal-interface.md)) | `store.py`, `event_replay.py`, `branch_model.py`, `branch_state.py`, `situation.py`, `eval_harness.py` | Append-only `events.db`, immutable checkpoints, read-only history, derived `BranchState` / `SituationFrame`, paired comparison | Live prompt rewriting |

## Execution path

`CLI / TUI` (`oneshot.py` / `interactive.py`) → `supervisor` (admit task, allocate worktree, assign lane, start worker) → `worker` (CAST context, tools, checkpoints via `Diffundo`) → `supervisor` (validate worktree artifact, ref-only merge, join children, resume parent) → durable `EventStore` → `render.py` / `cambium.ui`.

The supervisor owns all state transitions: a provider call does not publish code, a successful tool does not finish a task, and a child result does not merge into the parent tree.

## Subsystem ownership

| Subsystem | Modules | Role |
| --- | --- | --- |
| Entry points & CLI | `__init__.py`, `__main__.py`, `cli.py`, `cli_support.py`, `doctor.py`, `oneshot.py`, `interactive.py`, `interactive_state.py`, `session.py`, `results.py` | Public API, subcommand dispatch, `cambium doctor`, oneshot/interactive turn orchestration, canonical `Result` shapes |
| Supervisor & merge | `supervisor.py`, `supervisor_*.py`, `merge.py`, `fencing.py`, `tasktree.py`, `child_policy.py`, `ipc.py`, `process_env.py` | Generation lifecycle, DAG/child admission, isolated worktrees, ref-only merge sequencer, least-privilege env |
| Worker & tools | `worker.py`, `worker_*.py`, `schemas.py`, `tools.py`, `lint_diag.py`, `code_index.py` | Action loop, schema-checked workspace tools, Ruff diagnostics, `repo_query` / LSP helpers |
| Provider & quota | `diffundo*.py`, `provider_config.py`, `auth.py`, `oauth.py`, `routing.py`, `selection.py`, `provider_scheduler.py` | Wire codecs, Anthropic `cache_control` / `prompt_cache_key`, retries/cooldowns, OAuth/API-key auth, candidate scoring, SQLite `QuotaLedger` |
| Persistence & CAST | `store.py`, `atomic_file.py`, `jsonutil.py`, `checkpoints.py`, `event_replay.py`, `summary_trunk.py`, `context_policy.py` | Single-writer SQLite WAL, atomic ordinary file replacement, immutable checkpoints, CAST fold/rollover, amortized fold gate, pure `CastState` FSM (`cast_step`) |
| Branch state & reporting | `branch_*.py`, `situation.py`, `state_view.py`, `textutil.py`, `render.py`, `observability.py`, `stats.py` | Read-only state/history reducers, `SituationFrame`, inclusive/disjoint usage accounting (`usage_breakdown`), headless rendering |
| Prompts & optimization | `prompts.py`, `eval_harness.py`, `benchmark.py`, `prompt_optimize.py`, `lm.py` | Fixed/evolvable prompt templates, `eval`/`compare`, GEPA offline optimization, lazy DSPy adapter |
| Terminal UI | `ui/__init__.py`, `ui/tui.py`, `ui/tui_screen.py`, `ui/terminal.py`, `ui/transcript.py`, `ui/history.py`, `ui/activity.py`, `ui/status.py`, `ui/event_kinds.py`, `ui/formatting.py`, `ui/render_markdown.py`, `ui/monitor.py` | Interactive TUI, ANSI terminal probes/timeline, live `cambium monitor` dashboard |

## Worker tools

`schemas.py` exposes nine tools dispatched 1:1 by `tools.py`: `read_batch`, `write_file`, `edit_file`, `run_shell`, `git_op`, `repo_query`, `branch_history`, `inspect_state`, `delegate` ([context-branch reference](../reference/context-branches.md), [agent state](../reference/agent-state.md), [subagents](subagents.md)).

## Verification gates

```sh
./scripts/install_hooks.sh          # sets core.hooksPath to .githooks (pre-commit, pre-merge-commit, pre-push)
uv run ruff format --check src tests scripts
uv run ruff check src tests scripts        # C901 <= 15, PLE, RUF100, PIE, T10
uv run mypy src/cambium
uv run python3 scripts/check_architecture.py
uv run pytest -q
```

[`scripts/check_architecture.py`](../../scripts/check_architecture.py) enforces acyclic downward imports (`supervisor` → `supervisor_*`, `worker` → `worker_*`, `diffundo` → `diffundo_*`), keeps headless core and `__init__.py` free of `cambium.ui` and eager `dspy`, forbids cross-module `_private` imports, checks `schemas.py` ↔ `tools.py` tool bijection, and validates doc paths/anchors.

`pytest -q` runs every offline contract and excludes `-m acceptance`. Live acceptance consumes real quota:

```sh
uv run pytest -n 0 -m acceptance tests/acceptance/test_live_frontends.py -q
uv run pytest -n 0 -m acceptance tests/acceptance/test_live_coding_gate.py -q
uv run pytest -n 0 -m acceptance tests/acceptance/test_live_provider_matrix.py -q
```
