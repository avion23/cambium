# CAST paired-hillclimb measurement, November 2026

Twenty paired Pi/Cambium development loops plus a sealed four-task holdout,
run to optimize CAST cost (tokens, requests, cached tokens) on
GLM-5.3-Flash/high via the Z.AI route. Full evidence: campaign root
`/tmp/opencode/cambium-cast-hillclimb-20261107` (see its `INDEX.md`).
This note records the transferable measurement findings.

## The noise floor is the ruler

Six same-source, same-task, same-profile A/B pairs (identical commit SHA on
both arms) measured during the campaign:

| Pair | ΔD10 | Relative | ΔHTTP |
|------|------|----------|-------|
| c03  | −314,570 | −34.7% | −5 |
| c04  | +179,666 | +46.1% | +4  |
| c08  | +242,634 | +32.3% | +5  |
| c11  | +17,098  | +2.3%  | —   |
| c14  | −367,904 | −37.4% | —   |
| c20  | −8,246   | −1.0%  | +1  |

A single agent-run pair on a small task moves **±35% median, ±46% max** in
cache-adjusted usage (D = I + O − 0.9R) and ±5 requests with *no source
change at all*. Driver variance (turn count, fold count, tool choices)
dominates any single-run cost delta.

Consequences, learned the hard way:

- **No single-run A/B on this workload can resolve a cost change below
  roughly ±46%.** Most per-cycle "wins" and "losses" in the campaign —
  including a celebrated −18.7% — were inside this band.
- A qualified cost claim needs either a **mechanism with an unchanged request
  set** (bytes provably removed from every request of a kind) or **n≥3
  repetitions compared on medians**.
- The rule must be **symmetric**: cost wins, cost regressions and quality
  failures all face the same skepticism. An asymmetric rule (skeptical on
  cost, absolutist on quality) rejects good candidates on stochastic single
  failures — it did exactly that here before correction.
- A single quality failure gets **exactly one pre-registered confirmatory
  run** (n=2, either outcome accepted and charged). In this campaign both
  re-tested champion failures passed on retry and were noise; the baseline's
  re-tested failure failed again and was real. Both facts were only visible
  after the second run.

## What survived measurement

- **Mechanism-qualified saving:** native summary serialization carried the
  coding head's embedded tool-schema copy (≈7.6 KB) on every tool-less CAST
  summary request; stripping the exact known suffix removes those bytes from
  every such request with the request set unchanged. Held on holdout
  (H01-stress: champion −62.8% vs baseline, outside the band).
- **Not resolvable at n=1:** every other per-cycle and per-cell delta,
  including a scary "+66% regression" that collapsed to +15% (inside band)
  once each arm got a second run — the baseline's own duplicate run swung
  62% on identical source.
- **Aggressive stress ≠ production:** at stress settings (6,000-char
  raw-tail threshold, max_segments=2) folds and K0s exercise constantly and
  cost 2–3× the default profile, which folded zero times on these tasks.
  Stress findings are stress findings; default-profile runs that never fold
  carry no CAST evidence either way.
- **Unit mismatch:** Pi compacts on SDK context tokens, Cambium on raw-tail
  characters — a ~4× trigger difference. Pi is a reference point, never a
  control for a Cambium source change.
- **Grand totals are not accountable under kill-on-timeout:** some timed-out
  attempts never report usage. Per-attempt accounting with explicit unknowns
  is the honest unit; 3 of 1,261 receipts stayed unknown.

## Protocol that worked

Frozen task bank with public+private vectors; immutable input hashes; pinned
source SHA on every request row; per-attempt usage capture including summary
and compaction calls; required full ordered context reads before first edit
(the reading *is* the workload — without the gate, not-reading is the
cheapest strategy); serialized participant HTTP; runtime-enforced whole-call
deadline (a socket timeout does not bound a streaming response) and
child-subreaper cleanup; pre-registered acceptance written before every
confirmatory call.
