# Cambium

Cambium is a local multi-provider coding-agent runtime. Its unit of work is a
branch: a task running in an isolated Git worktree with a provider lease,
cache-friendly context, durable checkpoints, and supervised Git publication.

The model proposes plans, tool calls, child tasks, and finish verdicts. Cambium
owns credentials, provider admission, process lifecycle, budgets, checkpoints,
context forks, child joins, Git publication, cancellation, and recovery.

## Current capabilities

- **Durable execution:** line-based supervisor/worker protocol, generation
  fencing, restart budget, immutable checkpoints, worktree salvage, and
  ref-only Git publication (`supervisor.py`, `supervisor_plan.py`,
  `supervisor_children.py`, `supervisor_merge.py`, `supervisor_wire.py`,
  `supervisor_worktree.py`, `supervisor_generation.py`, `worker.py`,
  `worker_config.py`, `worker_wire.py`,
  `worker_context.py`, `worker_actions.py`, `checkpoints.py`, `store.py`).
- **CAST context:** stable system/tool head, append-only semantic trunk,
  bounded raw tail, deterministic K0 rollover, low-effort `Diffundo.summary_call`,
  and exact versus semantic cache lineage (`summary_trunk.py`,
  `context_policy.py`, `worker_context.py`).
- **Multi-provider operation:** capability/credential admission (`provider_config.py`,
  `auth.py`, `oauth.py`, `routing.py`), provider/model leases, durable SQLite
  quota reservations and shared transient cooldowns waited out within
  `DEFAULT_PAUSE_TIMEOUT_S = 15.0` (`provider_scheduler.py`), usage accounting,
  effort-aware deadlines, and bounded call-time failover (`diffundo.py`,
  `diffundo_wire.py`, `diffundo_errors.py`, `diffundo_types.py`,
  `diffundo_runtime.py`).
- **Recursive branches:** per-parent fan-out bounded at 8 and depth at 3
  (`tasktree.py`), isolated child worktrees, per-child context/placement with
  deterministic defaults (`child_policy.py`), serialized integration, and
  conflict-resolver support (`supervisor_merge.py`, `merge.py`).
- **Worker tools:** the active schema and dispatch expose `write_file`,
  `edit_file`, `git_op`, `run_shell`, `read_batch`, `repo_query`,
  `branch_history`, `inspect_state`, and `delegate`, with post-edit Python
  diagnostics (`schemas.py`, `tools.py`, `lint_diag.py`).
- **Persistent terminal timeline:** one interactive branch across prompts,
  reconnect, queued follow-up, cancellation, live usage/quota projection, and
  child-agent activity. The TUI writes one chronological timeline to the
  terminal's primary buffer and keeps only one status row plus one input row
  transient. Heartbeats, private reasoning, and raw action JSON stay out of
  scrollback (`interactive.py`, `conversations.py`, and isolated `cambium.ui` in
  `ui/tui.py`, `ui/tui_screen.py`, `ui/terminal.py`, `ui/monitor.py`;
  durable session state in `interactive_state.py`; headless core and lazy
  top-level `cambium` exports never import `cambium.ui`
  or `dspy`).
- **Branch state inspection:** model `inspect_state`, TUI `/inspect`, and CLI
  `inspect-state` share the recorded `BranchState` reader (`branch_model.py`,
  `branch_state.py`, `situation.py`, `state_view.py`). A bounded local
  SituationFrame supplies current worker context without an additional model call.
- **Evaluation and optimization:** `cambium inspect-run`, `cambium eval`, and
  `cambium compare` inspect session traces and run paired benchmark comparisons
  with cache-adjusted token metrics (`eval_harness.py`, `stats.py`).
  `cambium optimize prompts` runs real repository benchmarks with GEPA (via the
  lazy DSPy `CambiumLM` adapter in `lm.py`) or a zero baseline and installs a
  measurably better coding/summary policy automatically (`prompt_optimize.py`,
  `benchmark.py`).

An evidence-linked WorkLedger and versioned ResultCapsule remain proposals.
Checkpointing a finish or exact/fresh delegation does not force a summary call;
CAST folds on working-set pressure or a semantic child's need for new context.

## Delegation model

There is one worker implementation; a child is an ordinary worker task owned by
its parent. The model decides to delegate inside its ordinary action call along
two orthogonal axes: `context_mode` (`trunk` | `semantic` | `fresh`) and
`placement` (`inherit` | `spread`), yielding three canonical patterns when
omitted:

- **Shared-context blocking child (`trunk + inherit`):** default for 1
  non-investigation child (local checkpoint, no paid fold).
- **Parallel independent siblings (`semantic + spread`):** default for a
  multi-child writable batch (one shared parent fold, spread across lanes).
- **Isolated investigation (`fresh + inherit` for 1, `fresh + spread` for batch):**
  default for `kind=investigation` (read-only, zero inherited trunk).

`trunk + spread` is rejected by construction (an exact KV prefix cannot cross
providers/models). Children run in isolated worktrees; the supervisor
integrates accepted child commits into the parent before the parent resumes.

## Quick start

Requirements:

- Python 3.12+
- Git
- `uv` recommended

```bash
uv sync --extra dev
uv run cambium --help
```

Run the persistent terminal UI against a repository:

```bash
uv run cambium tui --repo .
```

With no `--provider` or `--model`, Cambium uses the credential-ready provider
pool and its normal routing/resource state. Use `--model MODEL` or
`--model PROVIDER/MODEL` to pin a model; `--provider PROVIDER[:MODEL]` also
selects a route.

Continue the latest interactive branch:

```bash
uv run cambium tui --repo . --continue
```

Run a single prompt with a machine-readable result (status, accepted commit,
summary, session path and metrics):

```bash
uv run cambium run --repo . --json 'Review the current changes'
```

Run a static plan:

```bash
uv run cambium supervisor --session-dir /tmp/cambium-session --plan plan.json
```

Inspect provider, session, and evaluation state:

```bash
uv run cambium doctor
uv run cambium quota status
uv run cambium monitor /path/to/session
uv run cambium inspect-state /path/to/session
uv run cambium inspect-run /path/to/session --turns
```

Evaluate the bundled 16-case suite, compare runs, and optimize prompts (actual
rollouts use configured providers; `eval --dry-run` previews selection):

```bash
uv run cambium eval --repeats 3 --concurrency 2 --tag baseline
uv run cambium compare baseline.json candidate.json
uv run cambium optimize prompts --optimizer gepa --dry-run
```

## Verification

```bash
uv run ruff check src tests scripts
uv run pytest -q
uv run pytest -m "slow and not acceptance" -q
```

Credential-gated acceptance checks use real provider configuration/accounts and
are intentionally separate from hermetic CI.

## Documentation

Start with:

1. [`docs/architecture/architecture.md`](docs/architecture/architecture.md) —
   current runtime map, module ownership, and executable checks.
2. [`docs/architecture/agent-operating-model.md`](docs/architecture/agent-operating-model.md)
   — design rationale for the harness and its unit of work.
3. [`agents.md`](agents.md) — coding-agent/contributor operating contract.
4. [`docs/README.md`](docs/README.md) — complete documentation map and status
   language.

Focused documents:

- [`docs/architecture/context-engine.md`](docs/architecture/context-engine.md)
  — CAST trunking, folds, and K0 rollover.
- [`docs/architecture/context-branches.md`](docs/architecture/context-branches.md)
  — delegation decisions and context/placement defaults.
- [`docs/architecture/subagents.md`](docs/architecture/subagents.md) — child
  lifecycle, admission, joins, and failure recovery.
- [`docs/architecture/provider-routing.md`](docs/architecture/provider-routing.md)
  — admission, routing, quota, and usage semantics.
- [`docs/architecture/terminal-interface.md`](docs/architecture/terminal-interface.md)
  — timeline layout, input handling, and commands.
- [`docs/architecture/interactive-tui.md`](docs/architecture/interactive-tui.md)
  — durable interactive turns, reconnect, and replay.
- [`docs/architecture/events.md`](docs/architecture/events.md) — event-kind
  glossary for the durable event store.
- [`docs/reference/agent-state.md`](docs/reference/agent-state.md) — shared
  `BranchState`/`SituationFrame` inspection and remaining state proposals.
- [`docs/how-to/agent-driving-loop.md`](docs/how-to/agent-driving-loop.md) —
  driving sessions from another coding agent.

## License

**All rights reserved.** This project is published without an open-source
license: you may read and reference the code, but redistribution, derivative
works, and commercial use require the author's explicit permission.
