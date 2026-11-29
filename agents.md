# Cambium contributor notes

Read live source and follow one live path before editing. Start with
[the runtime map](docs/architecture/architecture.md), then the owning subsystem
doc. Source and executable checks take precedence over docs and proposals.

## Style and simplicity

Keep the harness small: ordinary functions, explicit ownership, local control
flow, stdlib and existing code before new dependencies. Fix causes at their
owner; delete dead paths instead of adding flags, wrappers, or compatibility
shims. Never add a guard, refusal, fallback, or lint suppression without a
concrete measured failure behind it.

## Git workflow

Work in an isolated worktree based on `origin/main`. Inspect untruncated
`git diff` and commit only task-owned changes. Merge and delete finished
branches and worktrees once landed. Never discard uncommitted user work,
reset/clean shared checkouts, or force-push. Push only with explicit approval
and verify the remote ref; never open or offer PRs.

## Runtime and CAST invariants

- **One worker** runs both root and children (`supervisor.py`, `worker.py`). Keep
  task ancestry, context lineage, provider identity, and accepted Git state separate.
- **Active tools** are defined once in `schemas.py` and dispatched in `tools.py`.
  Validate actual arguments before treating a call as read-only; `branch_history`
  reads existing artifacts and never reruns tools.
- **CAST** ([`docs/architecture/context-engine.md`](docs/architecture/context-engine.md)):
  stable `H + M` head, append-only immutable semantic entries `S1..Sn`,
  deterministic K0 rollover, bounded raw tail `R`, and immutable sent
  `SituationFrame`s until folded. Checkpointing (local persistence) is separate
  from summarizing (paid model call). Cache hits come only from provider-reported
  usage, never matching hashes or warm processes.
- **Routing and boundaries**: admission belongs to `routing.py`/`supervisor.py`,
  call-time attempts to `diffundo.py`; unknown quota or tariff stays unknown.
  Cambium does not mask content, but credentials stay out of argv and the repo,
  and workers receive only authorized keys. Never change credentials, auth, or
  network exposure without explicit approval.
- **DSPy** optimizes policy text offline for new sessions; the coding loop must
  not import DSPy or rewrite an active prefix.

## Verification

Run the smallest check that reproduces the change, then the affected suite. Use
real PTYs for input/resize claims and real providers for model-loop claims.
Verify accepted Git artifacts, not model claims. Report actual commands run,
failed trials, and accepted Git commits.

```sh
ruff check src tests
python -m pytest -q
python -m pytest -o addopts='' tests/scenarios/<affected>.py -q
python -m pytest -o addopts='' -m acceptance tests/acceptance/test_live_frontends.py -q
git diff --check
```

## Documentation

One contract, one owner: architecture for rationale/ownership, reference for
exact shapes, how-to for sequences, research for measurements. Update the owning
doc when behavior changes; keep proposals marked explicitly.
