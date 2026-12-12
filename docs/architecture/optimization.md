# Self-improvement, evaluation, and prompt optimization

**Status:** implemented. `eval_harness.py` owns `inspect-run`, `eval`, and `compare`; `prompt_optimize.py`, `benchmark.py`, and `lm.py` own offline DSPy/GEPA optimization through the lazy `CambiumLM` adapter. The worker loop never imports DSPy.

## Self-improvement workflow (`inspect-run`, `eval`, `compare`)

Before editing prompts or runtime policies, inspect real execution traces and measure paired repeats:

```sh
# 1. Inspect an individual session trace (per-turn tokens, cache hits, folds, tools)
uv run cambium inspect-run <session_dir> [--turns] [--json]

# 2. Run a repeatable benchmark suite with paired repetitions
uv run cambium eval [--suite PATH] [--model [PROVIDER/]MODEL] [--reasoning-effort EFFORT] [--repeats N] [--concurrency N] [--tag NAME]

# 3. Statistically compare baseline vs. candidate evaluation artifacts
uv run cambium compare <baseline> <candidate> [--json]
```

- **`inspect-run`** reduces durable `events.db` and checkpoints into per-attempt and optional per-turn usage, call kinds (action vs. summary), CAST folds/rollovers, provider-reported cache hits (`UNKNOWN` when absent), tool failures, and terminal outcomes.
- **`eval`** executes the 16-case bundled `benchmarks/eval_suite.jsonl` by default (or `--suite PATH`), with `--repeats N` trials per case and `--concurrency N` simultaneous rollouts (default 1). `--case` / `--category` select subsets; `--model MODEL` or `--model PROVIDER/MODEL` pins the model, and `--reasoning-effort EFFORT` overrides provider reasoning effort. Rollouts use real providers and isolated worktrees, saving structured summaries for comparison. `--dry-run` previews cases and budgets without running.
- **`compare`** diffs two `eval` outputs on pass rate, wall time, requests, and cache-adjusted token usage with medians and confidence intervals.

## Statistical measurement rules

Measured A/B pairs on identical source commits show a large **single-run driver noise floor**: **±35% median, ±46% max** in cache-adjusted usage (`n = 1`), plus ±5 HTTP requests driven purely by turn count, fold timing, and tool choices.

Apply these rules to every runtime, CAST, or prompt hillclimb:

1. **Cache-adjusted token metric:** measure total token work as:
   ```text
   D = U + 0.1 × R + 1.3 × W + O
   ```
   where `U` is uncached input tokens, `R` is provider-reported cache-read tokens, `W` is cache-write (`cache_creation_input_tokens`) tokens, and `O` is output tokens, decomposed via `stats.usage_breakdown` (`TokenUsageBreakdown`). When cache usage is absent, cache credit remains `UNKNOWN`, not inferred.
2. **Minimum evidence bar for efficiency claims:** no single-run A/B (`n = 1`) resolves a cost change below roughly ±46%. Declare an efficiency win only with either:
   - **`min_case_repeats >= 3` paired repeats per case** (and at least 3 paired observations overall) compared on **medians and confidence intervals**, or
   - a **deterministic mechanism on an unchanged request set** (bytes provably removed from every request of a kind, e.g., stripping unused tool schemas from tool-less summary calls).
3. **Symmetric skepticism:** apply the same statistical standard to cost wins, cost regressions, and stochastic single-run quality failures (use a single pre-registered confirmatory repeat rather than accepting/rejecting on one noisy run).
4. **Per-attempt accounting with explicit unknowns:** timed-out or killed attempts may lack usage receipts; record them explicitly as unknown rather than fabricating totals.
5. **Do not conflate stress configs with production defaults:** synthetic low-threshold stress runs exercise folds/K0 aggressively, while default thresholds (`120_000` chars, `16` segments) may fold zero times on short tasks—keep stress and default findings separate.
6. **Freeze control variables:** pin repository SHA, provider pool, and runtime settings across baseline and candidate arms; distinguish assigned provider from actual serving provider (`usage_event.provider`) after fallback.

## Offline prompt optimization (`optimize prompts`)

`prompts.py` separates fixed action/summary protocol from two tunable strings:
`coding` and `summary`. `prompt_optimize.py` presents an actual Cambium rollout
as a DSPy predictor. GEPA changes the selected policy string; `benchmark.py`
runs the existing supervisor and worker against an isolated repository.

The checker runs against the accepted Git head, not an uncommitted worker tree
or a model's claim of success. Reports retain changed paths, outcomes, elapsed
time, calls, reported tokens, estimated cost, child policies and actual serving
providers. They also distinguish summary requests, summary-contract failures
(including recovered validation rejections), malformed actions, failed provider
attempts, tool failures, output/cache tokens, accepted heads after each
interactive turn, and the character/line count of the final user-facing summary.
Execution artifacts remain in each rollout directory.

DSPy format is useful at this optimization boundary, not everywhere. Tools,
Git effects, provider configuration and the normal action protocol stay ordinary
code. There is no additional classification or approval request per action.

## Run it

From a checkout with the optional DSPy environment installed:

```sh
# Inspect cases and budgets without constructing an LM.
uv run cambium optimize prompts --optimizer gepa --dry-run

# Baseline only; no prompt replacement.
uv run cambium optimize prompts --optimizer zero --provider zai \
  --output .cambium/prompt-baseline

# Hill climb coding/delegation policy and automatically install an improvement.
uv run cambium optimize prompts --optimizer gepa --component coding \
  --provider zai --reflection-provider zai \
  --max-evals 12 --max-calls 200 --max-tokens 500000 --budget-usd 2 \
  --max-wall-s 300 --output .cambium/gepa-coding
```

Provider names above refer to the operator's configuration. `--component
summary` runs the same experiment over summary policy. Use `--dataset PATH`
for your own task distribution and `--case ID` for a baseline reproduction.
`--no-deploy` keeps a GEPA candidate as an experiment rather than replacing the
runtime artifact. These are experiment controls, not prerequisites for normal
coding or delegation.

GEPA uses `current_best` candidate selection, no candidate merging, and one
rollout at a time. Reflection feedback contains the fully rendered production
prompt plus a bounded trajectory digest, so the optimizer sees the actual fixed
protocol around the candidate instead of optimizing an isolated sentence. The
digest includes summary-call count and flags malformed/tool failures,
timeout-shaped runs, and overlong user-facing summaries. Summary GEPA stops
before search when its validation baseline contains no summary call: a component
that never ran cannot be optimized from task outcomes. The current verbosity
signal is per operator turn: more
than roughly 320 aggregate characters or three lines per turn is called out to
reflection. This is guidance, not a correctness gate; executable task checks
still dominate the score.

After the baseline runs on `val` and `test`, Cambium estimates one conservative
case cost from the most expensive baseline rollout and reserves enough calls,
tokens, and configured cash budget to evaluate the candidate across both `val`
and `test`. `effective_max_evals` may therefore be lower than the requested
`--max-evals`. Search must not consume the experiment budget and then mislabel a
budget-cancelled held-out task as a candidate regression. The experiment budget
includes reflection requests and reported task usage. `--budget-usd` enforces
cash limits only when provider tariffs (`price_per_1m_in`,
`price_per_1m_out`, `price_per_1m_cached_in`) are configured; unknown tariffs
stay unknown, and a zero cash estimate does not make subscription tokens
unlimited. Concurrent in-flight requests can finish after a limit is observed;
these limits are not a provider-enforced account quota.

`--max-wall-s` covers one complete harness rollout across all of its operator
turns, child joins and reconnects. It is not restarted for every follow-up.
Timeout cancels owned work and retains a failed report; the checker still examines
only accepted code. Fixture setup and the independent artifact check are outside
that harness deadline, and cleanup can extend the reported elapsed time.

## Replacement semantics

The normal artifact is `~/.config/cambium/prompts.json` (or the corresponding
`XDG_CONFIG_HOME` path). `CAMBIUM_PROMPTS` selects another artifact. It contains
versioned JSON with plain `coding` and `summary` text, not an executable pickle.

GEPA evaluates both the baseline and the candidate symmetrically on `val` and
`test`. A changed candidate is installed only when neither `val` nor `test`
regresses (pass count and average score on both splits do not drop) and the
candidate achieves a real gain (higher pass count or at least a `0.01`
average-score margin). Replacement is atomic. This is experiment selection, not
an online agent gate. A failed or interrupted experiment does not replace the
current policy.

New sessions load the artifact automatically; a missing default artifact uses
the built-in policy. An interactive session pins its policy in its durable
manifest. Reconnect and child work retain that text. `/new` loads the current
policy for a fresh branch. Replacing a file never rewrites an active CAST
prefix. See [CAST](context-engine.md).

The output directory contains `candidate.json` when produced, `report.json`,
and individual rollout repositories, events and checkpoints. Copy a previously
retained policy artifact back to the configured prompt path to revert it.

## Historical corpus

Coding GEPA uses `src/cambium/benchmarks/prompts.jsonl`, with eleven frozen or
explicitly synthetic cases. Summary GEPA uses `summary_prompts.jsonl`, with one
train/validation/test semantic-transfer case each. Those cases erase a fact's
source before a semantic child must use it and require an observed summary call,
so summary policy is on the causal path. Each case records provenance and a task
family. The loader rejects a family split across training and final evaluation.
Derived variants are labelled as variants, not claimed to be transcripts that occurred.

| Split | Cases | Historical basis |
| --- | --- | --- |
| Train | `arithmetic`, `parallel-modules` | Small repair and failed independent-module runs |
| Train | `parallel-utilities` | The CSV/configuration join failure, with explicit semantic children |
| Train | `calibration-memory` | Synthetic calibration facts that must survive context compaction |
| Train | `parallel-derive` | Synthetic parallel delegation over independent numeric utilities |
| Validation | `cambium-self-fix` | Synthetic fixture for `render_tokens_per_s(None)`, distilled from the recorded self-modification |
| Validation | `blocking-child` | One read-only child sharing the current trunk/provider |
| Validation | `finish-report` | Synthetic strict finish envelope and machine-readable completion report |
| Test | `navigation-history` | Actual edit, check, and exact tool-evidence retrieval |
| Test | `history-reconnect` | Derived continuation across frontend reconnect |
| Test | `corrected-history` | Derived requirement change, semantic review, K0, reconnect and stale-check recall |

The interactive runner uses the same `InteractiveSession` as the frontends.
Its check runs outside the agent's editable worktree against accepted code.
Read-only follow-ups must leave the accepted head unchanged. Required tool,
child or rollover evidence is checked only in cases specifically testing those
behaviors; ordinary coding cases do not reward extra children or extra calls.
The parallel-utilities case also requires two overlapping executing siblings
(`required_parallel_children`, reported as `peak_executing_children`). Execution
starts at successful `run_task` dispatch, including reused workers, and ends at
result, exit, failure, termination or timeout; session end clears active work.
Late terminal events for older generations do not clear a newer dispatch.
Admission, process launch alone and queued siblings cannot satisfy this requirement.
`peak_pending_children` separately counts admitted, unfinished siblings, including
queued work. Neither metric claims simultaneous provider calls, model completion
verification or speedup.
Provider lists report successful serving calls, not failed attempts alone.

The fixtures contain only the minimum task/input/check, not credentials or
entire private transcripts. Optimization reports retain source provenance and
negative outcomes; they are evidence for an experiment, not runtime contracts.

## Metrics and limitations

Correct accepted output is primary. A passing case receives a small bounded
efficiency contribution from elapsed time, token usage, calls, and user-summary
length; failed cases score zero. Summary verbosity is only a tie-break cost—an
incorrect terse answer never beats correct work. This is an explicit heuristic,
not a calibrated economic model.

Keep train, validation and test cases disjoint. Do not repeatedly revise prompts
against the final test cases and still call them held out. Enlarge the corpus
and apply the `n >= 3` paired comparison rules above (`cambium eval` /
`cambium compare`) before treating small gains as general.
Once a test case is used to repair the harness, it is a regression case, not
independent evidence of generalization. Reserve fresh cases before making that
claim after a GEPA search.

Inspect traces (`cambium inspect-run`) before adding another prompt rule: often
the defect is a missing integration or redundant protocol requirement instead.

## Focused checks

No offline test covers policy pinning, artifact loading or the GEPA deployment
path. Live frontend tests exercise actual provider calls, tools, publication
and continuation. `cambium optimize prompts --optimizer zero`
provides the repeatable real-task path; the larger GEPA search is operator-run.

No successful dry run, saved artifact or green classifier suite proves that
Cambium's coding prompt became better. Use the report's actual accepted results.
