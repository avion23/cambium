# Test-runtime hill climb

Measured against `f94a020e` on the same shared Linux host: four logical CPUs,
about 23 GiB RAM, Python 3.14.7. No dependencies or production code changed.
The objective was median wall time for the complete **non-acceptance** suite,
including slow/process/PTY tests, with identical coverage and assertions.

## Execution-profile sweep

Unmodified tests, one serial benchmark per setting:

| Workers | Pytest seconds | Passed |
| ---: | ---: | ---: |
| 2 | 93.42 | 2,030 |
| 4 | 66.86 | 2,030 |
| 6 | 62.57 | 2,030 |
| 8 | 51.98 | 2,030 |
| 10 | 55.62 | 2,030 |
| 12 | 55.32 | 2,030 |

Eight workers was the best tested point; more concurrency regressed. This is
a host-specific result, not a global optimum or a portable worker-count rule.
The default fast-tier `-n auto` configuration was left unchanged in that phase.

## Small fixture change

Two remaining test HTTP servers used `serve_forever()`'s default 0.5-second
shutdown polling interval. Their threads now explicitly use 0.005 seconds,
following the existing test-helper pattern. Response/handler delays, deadlines,
assertions, shutdown, socket closure and thread joins are unchanged.

A focused cProfile pair measured cumulative `HTTPServer.shutdown` time falling
from 1.474 to 0.676 seconds. Both scenarios passed. This isolates a teardown
cause; it does not quantify the fixture change's full-suite effect, and the
microprofile's overall wall times were not used as a speedup estimate.

## Repeated full-suite validation

| Configuration | Three pytest times (seconds) | Median |
| --- | --- | ---: |
| Original tests, 2 workers | 93.42, 90.00, 84.13 | 90.00 |
| Shorter shutdown polling, 8 workers | 51.34, 50.35, 54.70 | 51.34 |

The combined measured reduction is **42.96%**, primarily from scheduling.
Do not attribute that reduction to the two fixture edits alone.

All eleven runs in this execution-profile phase passed the same 2,030 test
identities with zero skips. Comparison normalized only the checkout-root prefix in two fixture-path
parameter IDs. Benchmarks did not run concurrently. Existing provider-timing
and DSPy groups, routing-state isolation, durability checks and real subprocess/
PTY boundaries were retained; no tests were removed or reclassified.

Historical full-suite command for the 2,030-case phase on this host:

```sh
PYTHONPATH=src python -m pytest -o addopts='' -n 8 --dist=loadgroup -m 'not acceptance' -q
```

Measurements added `--durations=0 --junitxml=...` and `/usr/bin/time -v`.
Raw logs, JUnit identities and resource measurements are retained in
`reports/test-runtime-*`; focused cProfile files are
`reports/test-runtime-teardown-{before,after}.pstats`.

Higher concurrency uses more processes and collection CPU; reevaluate on other
hosts or under different load. Live-provider acceptance tests were not profiled.

## Follow-on: smaller core-flow/regression portfolio

The operator explicitly chose less exhaustive helper/permutation coverage,
not merely faster setup or a smaller default selection. Relative to `bd5dbbf9`,
the suite now collects **1,876 non-acceptance cases instead of 2,030**:
154 fewer cases and **2,188 net test lines removed**. No cases were hidden in
matrix loops, skipped, or moved into another tier; pytest selection, timing
groups, plugins and routing-state isolation are unchanged.

Core process flows and known regressions remain: publication/salvage, exact
context reuse and usage attribution, bounded nine-key child envelopes,
lossless immutable state, redaction at persistence/retrieval and across output
fragments, Git write/callback boundaries, cancellation, OAuth rotation, and
terminal/PTY safety. Separate getters, internal descriptor/formatting matrices,
cosmetic variants and repeated scenario fixtures were reduced. Coverage is
deliberately less exhaustive, not claimed equivalent. Retained checks rejected
representative historical/bad implementations during sensitivity experiments.

One retained recovery scenario exposed a real supervisor race: result-fsync
latency was charged to the running heartbeat deadline even with a valid result
and exit already queued. The separately authorized production fix transitions
accepted terminal envelopes to bounded exit/reuse draining, retaining the wall
deadline and exit/return-code checks. The existing scenario now injects a
180 ms durability barrier; no heartbeat limit was increased. Response-transport
probe clocks were updated to match the required generation-state interface.

With all implementation agents idle, three serial full-suite runs passed all
1,876 cases with zero skips: **49.02, 50.42, 48.55 seconds**; median **49.02s**,
versus the earlier 51.34s median. This observed 4.52% decrease is not a causal
estimate for pruning alone: the terminal fix and shared-host variation also
differ. Preliminary overlapping runs and the exposed failures are retained in
the logs, not counted as successful timing samples.

Evidence: `reports/lean-core-final-{1,2,3}.{log,xml,time}`, focused and failed
preliminary runs under `reports/lean-*`. Source/test contents were frozen at
`da1d31ef` for the final runs; the later changes are documentation only.

## Ten further measured trials

Starting at `fe1fa295`, exactly ten candidates were evaluated against the
accepted incumbent. Acceptance required three passing full-suite runs,
unchanged critical-function/helper AST and configuration/production guards,
Ruff and diff checks, and a median improvement of at least max(1 second, 3%).
All runs were serial, offline, included slow/process/PTY cases, and used the
command above with `--durations=20 --junitxml=...`. Each pytest process group
had a 240-second limit. Times below are process wall seconds, including launch
and teardown, rather than pytest's internally reported duration.

| Source/configuration | Three wall times (seconds) | Median |
| --- | --- | ---: |
| Original baseline, 1,876 cases, 8 workers | 90.121, 77.026, 71.028 | 77.026 |
| Original baseline remeasured after final validation | 58.589, 51.615, 50.273 | 51.615 |
| Final `98296158`, 1,837 cases, 8 workers | 47.062, 46.484, 46.360 | 46.484 |

The initial-to-final observed decrease is 39.65%, but **shared-host load
shifted substantially**. Unchanged-incumbent refreshes were recorded before
trial 1 and after trial 3; the latter settled at 48.619 seconds. The end-of-run
original-baseline control gives a smaller observed difference of 9.94%.
Neither comparison is a randomized causal estimate or a global optimum claim.

Trials 1, 2, 3 and 7 were accepted: remove the optional DSPy fresh-process
state-reload repeat; remove three classifier optimizer/adapter portfolios;
call the existing attribution JSON CLI entry point in-process for detector
fixtures while retaining a real CLI subprocess; and remove the synthetic IPC
fuzz/framing portfolio. The net change removes **39 cases and 1,118 test lines**
(14 added, 1,132 removed). Lost coverage includes fresh-interpreter DSPy state
reconstruction, classifier optimization stages/identity/label permutations,
repeated attribution interpreter/environment checks, random IPC inputs and
specific blank/depth/CRLF/trailing-line cases. Same-process LM JSON/state
routing, LM credential/cache regressions, prompt deployment, durable
attribution reads, and IPC partial/garbage/oversize resynchronization remain;
these are maintained counterparts, not equivalent coverage.

Trials 4, 6 and 9 did not meet the timing threshold. Trial 10's six-worker
median of 46.578 seconds improved only 0.165 seconds over its incumbent and
was rejected; eight workers remain the measured recommendation. Trial 5
failed an unchanged protected cancellation check: existence of its readiness
file raced with writing the PID, leaving an empty PID file after cancellation.
Trial 8 failed the unchanged module-baseline gate because its proposed test
file deletions invalidated baseline file references. Both candidates were
rejected without weakening a check or changing production/configuration.

All 36 designated critical functions, including parameter decorators, match
`fe1fa295` structurally; their containing-file imports, fixtures and helpers
are unchanged. All 36 executed successfully in each final run; all 1,837 cases
passed with zero skips. No acceptance/live-provider run was performed.
Detailed proposals, candidate SHAs, decisions, coverage losses, LOC deltas,
failure traces, JUnit XML and timings are retained under
`reports/hillclimb10/`, including `ledger.json` and `summary.md`. Rejected
candidate branches are retained for review. The readiness-file race remained
an observed test limitation at the end of this batch; later fixture work fixed
publication at its producer, before the operator-selected coverage reduction.

## Aggressive core-flow portfolio

The operator next authorized physical whole-module/function deletion rather
than another incremental reduction. Relative to `d3b694aa`, **194 offline
cases remain: 147 scenarios and 47 unchanged packaged-module cases**, down
from 1,837. The manifest retains all 36 previously protected functions plus
66 named core-flow/security/storage additions. Their 102 function ASTs,
including parameter decorators, are unchanged; they expand to 147 cases.
All surviving helper function/class ASTs are also unchanged. This extraction
removes 94 scenario test modules and three unused helper modules, with
**48,377 net scenario/helper lines removed**. No tests were hidden in loops,
skipped, reclassified or moved into another tier. Acceptance files, packaged
tests/baseline artifacts, production code and configuration are unchanged.

Same full offline command and eight-worker scheduling as above; elapsed wall
time includes pytest launch/teardown and each process group has a 240s cap:

| Scope | Wall seconds | Result |
| --- | --- | --- |
| Reduced suite, eight workers | 16.405, 16.303, 16.692 | 194 passed each; zero skips |
| Same scope, four workers, one comparison | 18.606 | 194 passed; zero skips |
| Final verification after docstring/unused-helper cleanup, eight workers | 16.945 | 194 passed; zero skips |

The three-sample median is **16.405s**. Against the historical 46.484s full
suite median this is an observed **2.83x** speedup, not a same-time causal
control and not the requested 10x/approximately 4.6s result. Eight workers
remain the faster tested setting here. The initial focused run passed 71
cases; final collection, manifest/AST/scope checks, Ruff and diff checks pass.

Coverage is intentionally narrower: helper/parser/formatting/ranking matrices,
independent renderer reducers, broad supervisor/IPC fault permutations, most
optimizer/doctor/CLI branches and many storage/auth edge probes are removed.
Retained scenarios exercise actual worker/Git publication, conflict/recovery,
generation fencing, cancellation/PTYs, durable redaction/history, exact context
reuse, child envelopes/usage, OAuth rotation, quotas and transactional storage.
This is not equivalent coverage or proof of every former regression. Real
providers remain separate acceptance work; configured LSP process integration
is not covered by this portfolio. The default still excludes existing slow
and acceptance cases, so its timing must not be called full-suite timing.

Next costs are real subprocess/worktree/PTY flows and optional DSPy cold
loads: sample calls reached 5.53s for the DSPy credential check, 5.07s for
resize/queued input, and 4.05s for worker delegation. Fewer collected cases
alone cannot establish 4.6s. Artifacts under `reports/tenfold/` include the
explicit keepmap, actual case IDs, removed modules/functions, validation,
all focused/full-run logs, timings and JUnit XML; no run failed in this phase.

## Operator-selected minimal contract suite

The operator explicitly accepted losing most deep subprocess, PTY, reconnect
and race guarantees to pursue a **4.6s full remaining offline suite**. The old
36-function floor and the 147-scenario portfolio are no longer requirements.
Starting from `c6e67cbf`, physical deletion leaves **25 scenario functions / 48
scenario cases plus 47 unchanged packaged-module cases: 95 offline cases**.
It removes 31 test modules, 11 unused helper/worker-fixture files and 7,647 net
test/helper lines. Acceptance files, packaged tests/baselines, production and
configuration/conftests are unchanged relative to that candidate.

Full-scope command (including every remaining slow case, not the default tier):

```sh
python -m pytest -o addopts='' -n 4 --dist=loadgroup -m 'not acceptance' -q --durations=0 --junitxml=reports/minimal-contract/run.xml
```

Serial execution-profile sweep, one run each: zero/two/four workers took
**3.65 / 3.33 / 3.06s process wall** (pytest: 3.08 / 2.82 / 2.55s).
Three subsequent four-worker runs passed the identical 95 cases with zero
skips: **3.17 / 3.13 / 2.94s wall**, versus **2.65 / 2.62 / 2.44s pytest**.
Wall median **3.13s**, range **2.94–3.17s**: the 4.6s target was met in all
three repeats. GNU time measured the entire bounded pytest invocation,
including interpreter/plugin startup and teardown. Compared with the historical
46.484s median, the observed ratio is **14.85x**, with deliberately different
coverage; this is not a same-time causal comparison or a portable guarantee.

Retained effects include one real worker/loopback HTTP read-edit-verify-fenced
publication flow and renderer tail, actual Git callback/write containment,
large fragmented shell-output redaction with spill/durable history, immutable
state, corrected summary folds, bounded child envelopes/admission-scoped usage,
AuthStore replacement and HTTP containment. Crash durability still uses a real
abrupt process exit and SQLite reopen, reduced from 50 to ten events (two
repetitions of each of five critical kinds). Fragment coverage is now only
large/success and registered spill/history coverage only serial. LM coverage
is one public credential-rejection-before-SDK contract, not SDK serialization.

Lost guarantees include offline real PTY input/resize/cancel, deep restart and
salvage, stale-worker fencing, toolchain-file recovery, exact fork/reconnect,
fanout/conflict/resolver races, OAuth rotation, quota concurrency,
cancellation/timeout/grandchild matrices, detailed replay fault/assistant-chunk
redaction and actual optional-SDK state round trips. Native tool parsing still
reads a real file, but Codex HTTP/SSE transport fallback is no longer
covered. Real-provider acceptance remains separate and unexecuted. The existing
PTY module now contains only helpers needed by unchanged acceptance imports.

Initial collection exposed that acceptance-helper dependency; retaining only
the required helper bodies fixed it without restoring any offline PTY tests.
All six full samples passed; Ruff, collection, scope and Git whitespace checks
pass. Manifests, exact case IDs, coverage losses, the collection failure and
all raw timing/JUnit evidence are retained in `reports/minimal-contract/`.

## Parent verification and normal command

The normal `python -m pytest -q` command now includes **all 95 retained offline
cases**, even those still labelled `slow`; only existing live acceptance is
excluded. There is no hidden fast subset or custom sharding runner. Native
xdist uses the measured four-worker profile by default; `-n` remains overridable.
The obsolete provider-storm group entry and the contributor notes' now-empty
offline PTY command were removed.

Before controlling plugin autoload, parent runs with no `PYTHONPATH` override
passed the identical 95 case IDs with zero skips:
**4.13 / 4.13 / 4.25s process wall**, median **4.13s**
(pytest: 3.67 / 3.72 / 3.83s). This meets the requested 4.6s **median** target,
an observed historical ratio of **11.26x** against 46.484s, with explicitly
different coverage. Earlier parent environment-prefixed probes ranged
4.12–4.88s; this is not a per-run latency guarantee on a shared host.

The final default uses pytest's native `--disable-plugin-autoload` and explicitly
loads the required `xdist.plugin`, rather than scanning/loading ambient external
integrations. Built-in assertion rewriting, fixtures, isolation and diagnostics
remain enabled; all 95 case IDs still execute. The minimal dependency check also
established that no additional external plugin is needed.

Three final normal-command runs passed all 95 cases with zero skips:
**3.88 / 3.62 / 3.73s wall**, median **3.73s** (pytest: 3.52 / 3.30 / 3.41s).
All three were below 4.6s. The observed historical ratio is **12.46x**, with
deliberately reduced tested guarantees, not equivalent coverage or a portable
latency guarantee.

The `[test]` extra now adds only pytest/xdist beyond core runtime dependencies;
optional SDK/AST dependencies remain in their dedicated extras and `[dev]`.
A separate isolated environment containing only Rich, pytest/xdist and their
dependency closure passed all 95 cases with zero skips. DSPy and both
tree-sitter packages were verified absent. Existing shared environments were
not altered and no packages were downloaded for that check.

Relative to `d3b694aa`, the only production-source change is the separately
authorized one-line `CambiumLM.__new__` call to the existing keyword validator
before optional SDK loading. The real constructor regression failed before
that move and passes without asking for an SDK implementation afterward.
Live acceptance files and packaged-module code/tests/baseline data are
unchanged; live-provider acceptance was not executed. Intermediate cost-order
and native-sharding experiments were not shipped.

Fixture work reused pristine Git seeds while keeping mutable repositories
independent, published complete readiness PIDs atomically, and combined the
positive publication/timeline assertions into one real worker flow. PTY reads
were made event-driven before the deep offline PTY tests were deliberately
removed; unchanged acceptance files still use those helpers and were not run.

Parent evidence: `reports/minimal-normal-{1,2,3}.{log,xml,time}`,
`reports/minimal-controlled-{1,2,3}.{log,xml,time}`,
`reports/minimal-dependencies{,-final}.{log,xml}`, and
`reports/tenfold-lm-{before,after}.log`.
