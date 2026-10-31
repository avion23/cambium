# Live dogfood: trunk/child order and rate-limit recovery

## Requirements and evidence

The objective is accepted correct work per wall time and available quota, not
cache-hit percentage or child count. No policy tuning or model ranking follows
from one trial per task. Run-local experiment evidence is under ignored
`reports/dogfood-20261031/`; backoff reproductions are in `reports/backoff-recovery/`.

| Requirement | Check / threshold | Status |
|---|---|---|
| Recover from temporary request throttling | Real loopback HTTP window becomes available; same request succeeds after the wait, within the call budget | PASS: loopback; new live 429 unobserved |
| No retry storm | No request before a provider reset; absent reset uses configured cooldown/request spacing with exponential backoff | PASS: timed loopback requests |
| Bound resource use | Existing retry count and wall deadline; cancellation returns promptly; no tool/model/context replay to retry HTTP | PASS: bounded/reset/cancellation checks |
| Keep distinct failure meanings | ZAI 1302 = rate limit; 1308 = usage quota; quota without reset and auth/config do not get immediate retries | PASS: loopback classifications/attempt counts |
| Preserve later admission evidence | Failed throttle without a header produces positive cooldown evidence; `ProviderDebt.record` derives future `retry_at` | PASS: failure event/ledger check |
| Correct accepted artifact | Existing benchmark checks run against accepted Git heads, not the agent's summary | PASS: prior batch and new GLM reconnect |
| Observe execution, not intention | Admitted/pending children are not evidence of simultaneous worker execution | Serial execution established; actual fan-out UNKNOWN |

## What the experiment establishes

**EMPIRICAL RESULT:** Both providers reported zero cached input on the first
synthetic request, then positive reuse on both identical repeats: Sol
4,736/4,904 (96.6%), GLM-5.3 5,056/5,113 (98.9%). This validates the basic cache
mechanism for those requests, not a speedup or a cost attribution.

**EMPIRICAL RESULT:** Sol's four coding gates passed, including accepted-artifact
checks, reconnect, historical reopening, correction after manual K0 and semantic
delegation. Real CLI and PTY acceptance also passed. Coding used 51 usage events
(49 agent, two summary), 218,273 input, 76,160 cached input and 15,037 output
tokens in 455.546 seconds. The measured cached-input share was 34.9%, much lower
than the unchanged-request probe. That difference is not proof of a cache bug:
this workload includes different tasks, changing tails and semantic branches.
The causal allocation of misses remains **UNKNOWN**.

**EMPIRICAL RESULT:** The only completed matched coding case took Sol 40.066s
versus GLM 38.133s. Uncached input was 16,159 versus 10,520, output 840 versus
1,060; both used eight usage events. This is one observation, not a defensible
quality, price or throughput ranking. Dollar tariffs/bills remain **UNKNOWN**.

**FACT:** Two utility children were admitted together but executed serially:
the pinned provider had one lane. `task_queued`, child `spawned` and child `exit`
events establish the order. The benchmark's pending-child overlap gate is weaker
than an actual concurrency gate. Do not raise provider capacity merely to obtain
a speedup; configure only capacity actually permitted by that account.

## Abstract context order

The runtime contract is owned by [CAST](../architecture/context-engine.md) and
[context branches](../architecture/context-branches.md). `H` is the stable
system/tool head, `M` the branch task, `S` immutable semantic deltas, and `R` the
recent raw actions/observations. Git artifacts and history are separate objects.

```text
Parent request:       H  M  S1 S2 ... Sn  R
Ordinary fold:        H  M  S1 S2 ... Sn  Snew
                      \------ unchanged ------/  (covered R removed)
Later request:        H  M  S1 S2 ... Sn  Snew  Rnew

Exact/trunk child:    compatible parent checkpoint + child task + continuation
                     same provider/model lineage; no mandatory summary
Semantic child:      fresh Hc Mc + validated inherited S + child continuation
                     mandatory parent fold/checkpoint first; no KV-cache transfer
Fresh child:         fresh Hc Mc + child continuation; no inherited trunk

Manual K0 rollover:  H  M  K0  Rrecent
                     new cache lineage; recent raw tail retained
                     old S and evidence remain in durable history
```

An exact child does not rewrite the original task in the reused prefix. Semantic
children preserve accepted knowledge, not the parent's cache identity. A shared
text prefix may still be cached by a provider; that requires usage evidence.

## Abstract execution order

```text
Operator task
  -> parent reads / edits / checks
  -> choose direct work OR a batch of independently owned children
     -> semantic batch: one shared fold -> immutable checkpoint
     -> supervisor admits children, releases suspended parent's provider lane
     -> each child waits for eligible capacity -> runs in its own worktree
     -> child checks -> child result + artifact
  -> supervisor joins artifacts -> parent resumes with bounded child evidence
  -> parent checks COMBINED code -> accepted main
  -> follow-up/reconnect reuses checkpoint; history reads do not rerun tools
```

For the correction case: original concatenation check -> changed requirement ->
edit -> semantic fold/checkpoint -> independent child review -> join -> combined
check -> manual K0 retaining recent raw evidence -> historical check reopening ->
new numeric/string-rejection checks. The old concatenation conclusion was
explicitly reported as superseded; historical evidence was not erased.

## Backoff cause and repair

**REAL:** Backoff infrastructure existed, but all HTTP 429s were classified as
`quota` and missing reset hints used the generic 50ms-base transport jitter.
`Diffundo._quota_wrapped_attempt` exhausted its default retries before a normal
request-rate window could recover. `call()` then ended the task; the subsequent
local cooldown was not a delayed retry of that task. Without a server hint it
also supplied no `retry_after_s` for the durable routing ledger.

**EMPIRICAL RESULT:** Against a loopback provider unavailable for 300ms, the old
path made three requests at offsets 0, 40ms and 141ms and failed with a two-second
budget. The repaired path delayed from configured cooldown/request spacing and
succeeded on the second identical request. Checks also exercise a server reset,
a reset beyond budget, cancellation, quota/auth non-retry, visible waiting and
derived durable cooldown. No tests were restored or modified.

**EMPIRICAL RESULT:** A new pinned GLM-5.3 `history-reconnect` run on the repaired
source passed its accepted-code/history gate in 43.766s, with nine usage events,
40,263 total tokens and one recovered malformed model action. It produced no
positive retry delays or backoff heartbeats. This is a real coding/reconnect
smoke check, **not** evidence that a live 429 was recovered; provider availability
also changed between trials. Forced throttling/recovery was verified only over
real loopback HTTP.

**ALREADY-HANDLED:** Stable cache identities, cancellable async waits,
`Retry-After` parsing, retry-count/wall bounds, provider quarantine, usage-event
transport and routing `retry_at` already existed. The repair reuses them; no new
scheduler, retry service, policy setting or silent model fallback was introduced.
The exact retry policy is owned by [provider routing](../architecture/provider-routing.md).

## Improvements in priority order

1. Fix request-throttle recovery and preserve cooldown evidence: implemented at
   the shared transport boundary for coding, children and summaries.
2. Strengthen the concurrency benchmark to require overlapping child execution,
   not merely admission; repeat only with an explicitly permitted multi-lane
   profile. Not implemented in this change.
3. Keep tiny/coupled work local; use one semantic fold for an independent batch,
   exact context for a blocking compatible child, and fresh context for a
   self-contained investigation. Do not force children merely to demonstrate
   orchestration, or fold every turn merely to raise cache statistics.
4. Separate cache compatibility, observed hits, useful accepted work and actual
   billed cost. Repeat matched cases before changing fold/delegation policy.

**UNKNOWN:** Global/account-wide coordination with already-running workers,
intermediate HTTP-attempt accounting completeness, actual dollar savings,
day-scale reliability, and the optimal fold/delegation thresholds. Existing
durable cooldown prevents later admission from ignoring a terminal throttle; it
is not an immediate cross-process broadcast to every in-flight worker.
