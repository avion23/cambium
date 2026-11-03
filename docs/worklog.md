# worklog.csv

`worklog.csv` at the repository root is the shared queue of solvable work items.

The queue is local operational state and is intentionally Git-ignored. Keep it
on disk for coordination, but do not commit its private notes, machine addresses,
session references, or raw execution evidence. Publish sanitized findings in the
owning documentation instead; a fresh checkout creates its own local queue.

Repository history was purged on 2026-11-03. Pre-purge clones and recovery copies
can still contain private data: do not merge or push their old histories back.
Use a clean checkout and reapply only the needed source patches. Preserved old
sessions may need explicit reconciliation because their commit IDs changed.
It is the coordination record, not a status report: edit it while you work, not
only at the end.

## Columns

| Column | Meaning |
| --- | --- |
| `id` | Stable identifier. Reuse it when you update the row; never renumber. |
| `title` | One line, independently solvable. |
| `status` | One of the values below. |
| `rank` | Lower runs first. Re-rank only when the ordering reason is in `notes`. |
| `source` | Where the item came from (`operator`, `astra-adr §7.2`, `agent:<id>`). |
| `owner` | Who is working it now, `-` when unclaimed. Put your session id here. |
| `depends` | Space-separated ids that must reach `verified` first. |
| `acceptance` | The evidence that counts as solved. Model claims are not evidence. |
| `notes` | Assumptions, traps, and the next items you add. |
| `updated` | `YYYY-MM-DD` of the last change to the row. |

## Status values

`new` → `open` → `in-progress` → `review` → `done` → `verified`

- `blocked` — waiting on another id or on the operator; say what in `notes`.
- `unverified-candidate` — an implementation exists but its acceptance evidence
  has not been independently checked.
- `rejected` — decided not to do; keep the row and the reason.
- `deferred` — deliberately later; keep the reason.

`done` means the change exists. `verified` means someone other than the author
observed the acceptance evidence: the command actually run, the accepted Git
artifacts, the live result. Do not set `verified` from your own summary.

## Rules

1. Claim a row by writing your session id into `owner` before starting, and set
   `status` to `in-progress`.
2. Add your own next items as new rows with a fresh `id` (`IPC-2`, `ADR-6`,
   `agent-<short>-1`, ...), `status: new`, and a concrete `acceptance`.
3. One owner per row. If you hand a row over, write both ids in `notes`.
4. Update `status` and `updated` at every transition; leave the reasoning in
   `notes`. Never delete a row that was worked: rejected and failed attempts are
   evidence too.
5. Implementation of Cambium source changes runs through Cambium itself; the
   orchestrator reviews, verifies and integrates.

6. Cambium authoring runs use exactly two lanes (operator decision
   2026-11-01): `--provider zai` (glm-5.3) first; `--provider codex`
   (gpt-6-luna, reasoning effort xhigh) as fallback when zai fails.
   Never unpinned routing, never any other provider. Record the lane
   per commit.
