# Documentation map

Source and executable checks are authoritative. Each contract has one owning
file below; other files link to it.

| File | Single responsibility |
| --- | --- |
| [architecture/architecture.md](architecture/architecture.md) | Five domains, execution path, 76-module ownership table, import boundaries, verification gates |
| [architecture/context-engine.md](architecture/context-engine.md) | CAST working set `H + M + S1..Sn + R`, ordinary folds, K0 rollover, low-effort `summary_call`, cache lineage |
| [architecture/subagents.md](architecture/subagents.md) | `delegate` lifecycle, `context_mode` × `placement` matrix and defaults, merge/join acceptance |
| [architecture/provider-routing.md](architecture/provider-routing.md) | Admission vs call-time selection, `QuotaLedger` and shared 429 cooldowns, OAuth routing, usage semantics |
| [architecture/terminal-interface.md](architecture/terminal-interface.md) | Durable `turn-NNNN` sessions, reconnect, primary-buffer timeline, input, slash commands |
| [architecture/optimization.md](architecture/optimization.md) | `inspect-run`, `eval`, `compare`, `D = I + O - 0.9*R`, offline `optimize prompts` |
| [reference/agent-state.md](reference/agent-state.md) | `BranchState`, `SituationFrame` (full, epoch, delta), root `Result`, `inspect_state` |
| [reference/context-branches.md](reference/context-branches.md) | Tool arguments for `delegate`, `repo_query`, `branch_history`; fork descriptor and history-ref shapes |
| [reference/events.md](reference/events.md) | Durable `EventStore` event kinds and emit sites |
| [how-to/codex-activation.md](how-to/codex-activation.md) | Codex OAuth login/import, status, removal |
| [how-to/operations.md](how-to/operations.md) | Install, provider config, credentials, preflight, canary, recovery, monitoring, rollback |

Contributor rules: [agents.md](../agents.md). CLI `--help` and `schemas.py` are
authoritative for command and tool arguments.

## Editing rule

Architecture states ownership and invariants; reference states exact shapes and
values; how-to states command sequences. Proposed shapes (`WorkLedger`,
`ResultCapsule-v2`) are labelled as proposals and are not runtime contracts.
Dated run logs and completed plans stay out of this tree.
