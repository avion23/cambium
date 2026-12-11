# Cambium

Cambium is a local multi-provider coding-agent runtime. Its unit of work is a
branch: a task in an isolated Git worktree with a provider lease, compacted
context, durable checkpoints, and supervised Git publication.

The model proposes tool calls, child tasks, and finish verdicts. Cambium owns
credentials, provider admission, process lifecycle, budgets, checkpoints,
context forks, child joins, Git publication, cancellation, and recovery.

```mermaid
flowchart LR
    Front["CLI or TUI"] --> Sup["Supervisor"]
    Sup --> Work["Worker Loop"]
    Work --> Tools["Provider and Tools"]
    Sup --> Merge["Merge Sequencer"]
    Merge --> Store["EventStore and Git"]
```

## Capabilities

| Capability | Owner doc |
| --- | --- |
| Supervisor/worker lifecycle, checkpoints, salvage, ref-only Git publication | [architecture](docs/architecture/architecture.md) |
| Append-only context compaction, deterministic rollover, low-effort summary calls | [context engine](docs/architecture/context-engine.md) |
| Recursive child tasks, isolated vs shared context/worktrees, serialized merge | [subagents](docs/architecture/subagents.md) |
| Multi-provider admission, shared quota/cooldowns, Codex OAuth routing | [provider routing](docs/architecture/provider-routing.md) |
| Persistent terminal UI with durable multi-turn history and reconnect | [terminal interface](docs/architecture/terminal-interface.md) |
| Shared runtime state/progress views across model tools, TUI, and CLI | [agent state](docs/reference/agent-state.md) |
| Execution trace inspection, paired eval suites, offline prompt optimization | [optimization](docs/architecture/optimization.md) |

Worker tools: `read_batch`, `write_file`, `edit_file`, `run_shell`, `git_op`,
`repo_query`, `branch_history`, `inspect_state`, `delegate`.

## Quick start

Requires Python 3.12+, Git, and `uv`. See the
[operations runbook](docs/how-to/operations.md) for provider configuration and
supervisor/eval/optimization commands.

```sh
uv sync --extra dev
./scripts/install_hooks.sh
uv run cambium doctor

uv run cambium tui --repo .                  # interactive terminal UI (--continue [SESSION])
uv run cambium run --repo . --json 'Review the current changes'
```

Without `--provider` or `--model`, Cambium routes over every enabled provider
with usable credentials. Pin one with `--model [PROVIDER/]MODEL` or
`--provider PROVIDER[:MODEL]`.

## Verification

`./scripts/install_hooks.sh` installs pre-commit, pre-merge-commit, and pre-push
checks from `.githooks`. To run the offline gates manually:

```sh
uv run ruff format --check src tests scripts
uv run ruff check src tests scripts
uv run mypy src/cambium
uv run python3 scripts/check_architecture.py
uv run pytest -q
```

Live-provider acceptance (`-m acceptance`) is opt-in; see
[architecture](docs/architecture/architecture.md#verification-gates).

## Documentation

[docs/README.md](docs/README.md) maps each topic to a single owner doc.
Contributor rules: [agents.md](agents.md).

## License

**All rights reserved.** This project is published without an open-source
license: you may read and reference the code, but redistribution, derivative
works, and commercial use require the author's explicit permission.
