# Default policy repetition: offline request measurement

Baseline: `3517ed67`, prompt version 19. Candidate: version 20, deleting only
the repeated batching/delegation paragraph from `CODING_POLICY` in
`src/cambium/prompts.py`. No deployed artifact or checkpoint was changed.

**FACT:** `load_policy()` selected built-ins in the measured environment:
`prompt_path().exists()` was false. Explicit/deployed policies remain untouched.
The fixed `_ACTION_PROTOCOL` already owns local probes, independent-read batching,
parallel bounded children, scope-appropriate budgets, omitted-budget values and
explicit-budget precedence. It is byte-identical in the candidate. Unique
small/tightly-coupled-work and post-join check guidance remains in the policy.

**FACT:** the live loading path is `supervisor.run_plan` policy selection (and
`InteractiveSession` manifest/load selection), worker init `AgentConfig`,
`_build_agent_prompt`, `_run_agent_loop`, `_call_provider`. Interactive manifests
pin selected policy; reconnect restores it and `reset` loads a new selection.
The candidate changes only the default policy, not the fixed protocol, schemas,
permissions, child envelope or checkpoint loading. Existing pinned policy text
therefore remains unchanged; only newly selected built-ins shrink.

**EMPIRICAL RESULT:** expected outcome was a smaller first request with identical
non-system fields. Reused `test_worker_agent_loop.py`'s `_make_worktree`,
`_agent_config`, `_ScriptedRouter`, `_drive_loop`, with the same disposable Git
worktree, default schemas, task, route and frozen wall/monotonic clocks. Each run
scripted a `read_batch` of alpha/beta then successful finish. Captured the actual
first `router.call` argument under baseline and candidate `load_policy()`.
Only the system message differed; its head stayed identical across both turns
within each run. Also converted each capture with `_codex_request_body` using
the same offline model and native-tool-enabled `ProviderConfig` (no transport).
JSON sizes use `ensure_ascii=False, separators=(',', ':')`.

| Scope | Baseline bytes/chars | Candidate bytes/chars | Saved | Reduction |
| --- | ---: | ---: | ---: | ---: |
| System message | 13,349 | 12,839 | 510 | 3.8205% |
| Entire router request | 24,948 | 24,438 | 510 | 2.0443% |
| Codex native request body | 15,801 | 15,291 | 510 | 3.2276% |

All measured strings were ASCII, so characters equal UTF-8 bytes. No tokenizer
or provider usage was measured; these are not token/cache-hit estimates.
Scripted completion and existing contract tests do not establish cross-model
quality or accepted completed work per uncached token. That remains **UNKNOWN**;
accepted correct work, not minimum prompt length, is the objective.

## Live functional comparison, not an efficiency benchmark

Two isolated fresh-session GPT-6.1 Sol runs used the same read-only task:
one `trunk+inherit` child reads four aggregate cache-report values, then the
parent reports those values. The candidate also includes automatic child-usage
feedback and split-counter preservation; this is not a prompt-only ablation.
Both supervisor-accepted parent and child results succeeded, with four agent
calls and no summary calls or model substitutions per run.

| Provider-reported quantity | Baseline `3517ed67` | Candidate `ea4688a3` |
| --- | ---: | ---: |
| Input tokens | 15,780 | 15,323 |
| Cached input tokens | 6,912 | 2,176 |
| Uncached input tokens | 8,868 | 13,147 |
| Parent's reported automatic child-call evidence | unknown | 2 |

The candidate's parent reported two child calls without another inspection
request, matching the child's two durable usage events. Separate subprocess
regressions capture the resumed provider request to verify the frame directly.
Cache namespace, warm-up and provider cache conditions were not controlled
between these fresh sessions. The candidate saved total input in this pair but
used more uncached input; neither causal attribution nor an efficiency/quality
improvement follows. Records: `reports/remaining-live-exact-{baseline,candidate}.json`.
