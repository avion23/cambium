# Terminal interface

**Status:** implemented. Owns the interactive session lifecycle, the
primary-buffer timeline, input handling, and slash commands. Event meanings:
[event reference](../reference/events.md).

## Ownership

| Module | Owns |
| --- | --- |
| `interactive.py` | `InteractiveSession`: one branch across prompts; one supervisor run per turn in `turn-NNNN/` |
| `interactive_state.py` | Manifest validation, turn-directory discovery (`turn-(\d+)`), seed/anchor advancement, reconnect adoption |
| `event_replay.py` | Durable replay, cursor paging, session status projection |
| `observability.py` | `ObservabilityState` reduction into an immutable `SessionSnapshot` |
| `ui/tui.py` | Controller and slash commands |
| `ui/tui_screen.py` | Linear timeline and the two transient rows |
| `ui/terminal.py` | Capability probes, POSIX key input, synchronized output |
| `ui/transcript.py`, `ui/history.py` | Timeline projection from live events and from durable history |
| `ui/activity.py`, `ui/status.py` | Status-row text |
| `ui/render_markdown.py` | Rich Markdown rendering |

The frontend does not own worker state, provider scheduling, quota
reservations, or publication. The TUI is a client of `InteractiveSession`, not
a second runtime.

## Durable turns

Each operator prompt is one turn: a fresh supervisor run with its own
`turn-NNNN/.cambium/events.db` and checkpoints under the interactive root. The
interactive manifest records the branch identity, turn and generation counters,
model preferences, the pinned prompt policy, and the accepted continuation seed.

Invariants:

- Turn number, worker generation, context epoch, and Git head are distinct
  identities; none is inferred from another.
- A successful turn seeds the next one from its compatible checkpoint or
  semantic continuation. A failed turn does not replace the accepted seed.
- A manifest turn counter ahead of the durable turn directories is rejected.
- Later turns see accepted Git artifacts, not remembered claims of edits.
- History references from an interactive session carry `@turn-NNNN`
  ([reference](../reference/context-branches.md#stable-history-references)).

## Reconnect

`cambium tui --continue [SESSION]` reconstructs state from the manifest and the
`turn-NNNN` artifacts; widget memory and rendered cells are never persisted.

- If the frontend died after a turn wrote a canonical successful root result,
  reconnect adopts that next contiguous turn only when its durable plan is bound
  to the current interactive branch.
- An incomplete, failed, or foreign orphan turn is not skipped over.
- A durable manual-compaction successor advances the seed only when it extends
  the manifest seed's recorded lineage (`folded_from_epoch`).
- One frontend owns an interactive root at a time.

## Layout

One chronological timeline in the terminal's primary buffer; no alternate
screen, no second scrollable viewport. The terminal owns scrollback.

Two rows are transient: one status row and one input row. The status row names
the resource currently producing or blocking progress, then provider/model and
compact usage when width permits; optional fields clip at narrow widths.

| State | Meaning |
| --- | --- |
| `ORCHESTRATING` | Local controller work before a provider/tool boundary |
| `ROUTING` | Choosing a feasible provider lane |
| `PROVIDER · P/M · waiting` | Attempt in flight, no output yet |
| `THINKING · P/M` | Provider reports reasoning phase; text not shown |
| `STREAMING · P/M` | Response tokens arriving, with output tokens/s |
| `TOOL` | One tool or read batch in flight, with elapsed time |
| `CHILDREN · waiting` | Parent suspended on child results |
| `COOLDOWN` | Rate limit or capacity delaying the next attempt |
| `stalled` / `silent` / `no output` | Phase revision or output unchanged past the stall threshold |

Timeline rows: user prompts, responses, child admission/start/tool/terminal
edges with bounded identity, parent wait and resume, useful tool output,
failures, and command output. Never rendered: heartbeats (status row only),
private reasoning, raw action JSON, credentials, unbounded tool payloads.

Display rules:

- Output rate = generated output tokens / call wall time; missing counts are unknown.
- `cache HIT` / `cache MISS` only from provider usage; otherwise unknown.
- Provider/model identity is published when an attempt starts, so fallback
  updates the row as it happens.
- A resize reflows only the tail and the transient rows; it does not replay
  history into scrollback.
- Provider and tool text is sanitized before Rich or the terminal sees it.
- `NO_COLOR` disables styling only. Piped output contains no timeline escapes.

## Input

- Enter submits; Alt-Enter inserts a newline. `<<<` / `>>>` blocks and trailing
  backslash also continue a prompt.
- Bracketed paste keeps newlines in one prompt, including CRLF split across reads;
  pasted control sequences are not executed as commands.
- In a multiline draft Up/Down move between lines; in a single-line draft they
  navigate history. Home/End, Ctrl-A/E, Ctrl-U/K/W edit the same buffer.
- Width is counted in terminal cells (wide and combining characters).
- A resize keeps the draft and cursor.
- F6 cycles agent focus without touching the draft.
- Ctrl-C cancels a running turn and exits when idle.

On POSIX, `ui/terminal.py` reads keys with `add_reader` on the same asyncio
loop as the timeline and restores the saved terminal mode on exit. Injected
streams and non-POSIX terminals use the line-reader path.

## Commands

| Command | Effect |
| --- | --- |
| `/help` | List commands |
| `/status` | Session, branch, context, agents, usage, timing evidence |
| `/usage` | Cumulative usage including the live turn, without double counting |
| `/agents` | Agent lifecycle, provider/model, per-task counts |
| `/focus TASK` | Select a task |
| `/inspect [TASK]` | Same bounded `SituationFrame` as model `inspect_state` |
| `/context` | Checkpoint, epoch, trunk/raw sizes |
| `/quota` | Read-only account-wide quota ledger |
| `/session` | Session identity |
| `/model [provider:model]` | List choices or set preference for later turns |
| `/branches` | List checkpoint heads |
| `/fork` | Branch the conversation from durable state |
| `/compact` | K0 rollover of the semantic trunk ([CAST](context-engine.md#deterministic-k0-rollover)) |
| `/new` | Fresh branch; loads the currently deployed prompt policy |
| `/clear` | Clear the on-screen timeline; durable history unchanged |
| `/events`, `/tail` | Recent bounded events |
| `/detail` | Toggle extra metadata on the status row |
| `/cancel` | Cancel the active turn |
| `/exit`, `/quit` | Leave the frontend |

`/fork`, `/branches`, and `/compact` operate on conversation continuation,
not Git branches. `/model` cannot carry an exact prefix to an incompatible
provider ([subagents](subagents.md#context_mode--placement)). Inspection and
cancellation commands are not queued behind a pending model prompt.

## Read-only resource projection

Rendering consumes the supplied snapshot only: it never opens the quota
database, initializes WAL, or waits on write retries. Session quota is reduced
from `usage_event.quota_windows`; replaying an old session never shows today's
global ledger. `/quota` and `cambium quota status` read the current account
ledger read-only; an unavailable ledger reports unavailable.

## Checks

The default suite does not cover real-PTY resize, paste, F6, Ctrl-C, or
`/cancel`. Real-terminal evidence comes from opt-in acceptance, which consumes
provider quota:

```sh
python3 -m pytest -n 0 -m acceptance tests/acceptance/test_live_frontends.py -q
```

Renderer overhead, same interpreter and sample counts per revision:

```sh
PYTHONPATH=src python3 scripts/profile_overhead.py --iterations 12 --warmups 2 --no-cprofile
```
