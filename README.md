# Cambium

Cambium is a local multi-provider coding-agent runtime. Its unit of work is a
branch: a task in an isolated Git worktree with a provider lease, CAST context,
durable checkpoints, and supervised Git publication.

The model proposes tool calls, child tasks, and finish verdicts. Cambium owns
credentials, provider admission, process lifecycle, budgets, checkpoints,
context forks, child joins, Git publication, cancellation, and recovery.

```mermaid
flowchart LR
    Front["CLI or TUI"] --> Sup["Supervisor"]
    Sup --> Work["Worker Loop"]
    Work --> Tools["Diffundo and Tools"]
    Sup --> Merge["Merge Sequencer"]
    Merge --> Store["EventStore and Git"]
```

## Capabilities

| Capability | Owner doc |
| --- | --- |
| Supervisor/worker protocol, generation fencing, checkpoints, salvage, ref-only publication | [architecture](docs/architecture/architecture.md) |
| CAST context `H + M + S1..Sn + R`, K0 rollover, low-effort `Diffundo.summary_call` | [context engine](docs/architecture/context-engine.md) |
| Recursive children (depth 3, width 8), `context_mode` × `placement`, serialized merge | [subagents](docs/architecture/subagents.md) |
| Multi-provider admission, `QuotaLedger`, shared cooldowns, Codex OAuth | [provider routing](docs/architecture/provider-routing.md) |
| Persistent primary-buffer TUI with durable `turn-NNNN` turns and reconnect | [terminal interface](docs/architecture/terminal-interface.md) |
| `BranchState` / `SituationFrame` shared by model `inspect_state`, TUI `/inspect`, CLI `inspect-state` | [agent state](docs/reference/agent-state.md) |
| `inspect-run`, `eval`, `compare`, offline DSPy/GEPA `optimize prompts` | [optimization](docs/architecture/optimization.md) |

Worker tools (`schemas.py`, `tools.py`): `read_batch`, `write_file`,
`edit_file`, `run_shell`, `git_op`, `repo_query`, `branch_history`,
`inspect_state`, `delegate`.

## Quick start

Requires Python 3.12+, Git, and `uv`. Provider configuration and credentials:
[operations runbook](docs/how-to/operations.md).

```sh
uv sync --extra dev
./scripts/install_hooks.sh
uv run cambium doctor

uv run cambium tui --repo .                  # interactive; --continue [SESSION] to reconnect
uv run cambium run --repo . --json 'Review the current changes'
uv run cambium supervisor --session-dir /tmp/cambium-session --plan plan.json

uv run cambium monitor SESSION
uv run cambium inspect-state SESSION [TASK]
uv run cambium inspect-run SESSION --turns
uv run cambium quota status

uv run cambium eval --repeats 3 --concurrency 2 --tag baseline
uv run cambium compare BASELINE CANDIDATE
uv run cambium optimize prompts --optimizer gepa --dry-run
```

Without `--provider` or `--model`, Cambium routes over every enabled provider
with usable credentials. Pin with `--model [PROVIDER/]MODEL` or
`--provider PROVIDER[:MODEL]`.

## Verification gates

`./scripts/install_hooks.sh` sets `core.hooksPath` to `.githooks`, activating
`pre-commit`, `pre-merge-commit`, and `pre-push`. The gates:

```sh
uv run ruff format --check src tests scripts
uv run ruff check src tests scripts   # C901 <= 15, PLE, RUF100, PIE, T10
uv run mypy src/cambium
uv run python3 scripts/check_architecture.py # layer DAG, UI/DSPy isolation, no _private imports, tool bijection, doc paths
uv run pytest -q
```

Live-provider acceptance (`-m acceptance`) is opt-in and consumes real quota;
see [architecture](docs/architecture/architecture.md#verification-gates).

## Documentation

[docs/README.md](docs/README.md) maps every doc to its single responsibility.
Contributor rules: [agents.md](agents.md).

## License

**All rights reserved.** This project is published without an open-source
license: you may read and reference the code, but redistribution, derivative
works, and commercial use require the author's explicit permission.
