# Cambium contributor notes

Read live source and follow one live path before editing. Start with
[the runtime map](docs/architecture/architecture.md), then the owning doc listed
in [docs/README.md](docs/README.md). Source and executable checks take
precedence over docs.

## Style

Ordinary functions, explicit ownership, local control flow; stdlib and existing
code before new dependencies. Fix causes at their owner. Delete dead paths
instead of adding flags, wrappers, or compatibility shims. A guard, fallback,
or lint suppression needs a measured failure behind it.

## Git workflow

Work in an isolated worktree based on `origin/main`. Inspect the untruncated
`git diff` and commit only task-owned changes. Merge and delete finished
branches and worktrees once landed. Never discard uncommitted user work,
reset/clean shared checkouts, or force-push. Push only with explicit approval
and verify the remote ref; never open or offer PRs.

## Runtime invariants

- One worker implementation runs roots and children (`supervisor.py`,
  `worker.py`). Task ancestry, context lineage, provider identity, and accepted
  Git state are separate ([subagents](docs/architecture/subagents.md)).
- Tools are defined once in `schemas.py` and dispatched once in `tools.py`.
  `branch_history` reads recorded artifacts and never reruns tools.
- CAST ([context engine](docs/architecture/context-engine.md)): immutable `H + M`
  head, append-only `S1..Sn`, deterministic K0 rollover, bounded raw tail `R`,
  sent `SituationFrame`s immutable until folded. Checkpointing is local;
  summarizing is a paid call. Cache hits come only from provider-reported usage.
- Admission belongs to `routing.py` / `supervisor_plan.py`; call-time attempts
  to `diffundo.py` ([provider routing](docs/architecture/provider-routing.md)).
  Unknown quota or tariff stays unknown.
- Credentials stay out of argv and the repo; workers receive only authorized
  keys. Never change credentials, auth, or network exposure without explicit
  approval.
- DSPy runs offline only (`lm.py`, `prompt_optimize.py`). Headless core never
  imports `cambium.ui` or `dspy`, and no module imports another module's
  `_private` names.

## Verification gates

Install the versioned Git hooks once per clone (`pre-commit` and `pre-merge-commit` check staged whitespace, staged Ruff lint/format/C901, and staged architecture/doc links; `pre-push` runs `check_architecture.py` and `mypy` on each pushed commit), and run the full verification suite before committing:

```sh
./scripts/install_hooks.sh             # core.hooksPath -> .githooks (pre-commit, pre-merge-commit, pre-push)
uv run ruff format --check src tests scripts
uv run ruff check src tests scripts    # C901 <= 15, PLE, RUF100, PIE, T10
uv run mypy src/cambium
uv run python3 scripts/check_architecture.py  # layer DAG, UI/DSPy isolation, _private imports, tool bijection, doc links/paths
uv run pytest -q
git diff --check
```

Run the smallest reproducing check first:

```sh
uv run pytest -o addopts='' tests/scenarios/<affected>.py -q
uv run pytest -n 0 -m acceptance tests/acceptance/test_live_frontends.py -q
```

Real-PTY claims need a real terminal; model-loop claims need a real provider.
Verify accepted Git artifacts, not model claims. Report the commands run,
failed trials, and accepted commits.

## Documentation

One contract, one owner ([docs/README.md](docs/README.md)). Update the owning
doc in the same change as the behavior. Every `src/cambium/*.py` path named in
docs must exist; `check_architecture.py` enforces it.
