# Cache/context evidence, 2026-10-30

## Requirements and pre-registration

Compare the same task/generation and provider/model/request compatibility
identity. Emit only identifiers, counts, lengths and flags. Count cache outcomes
only from provider usage. Separate correlations from causes; do not pool model
mixes into a controlled experiment. No provider calls or runtime tuning here.

A candidate policy must shorten subsequent requests **and** preserve corrected
facts, unresolved obligations, current checks, exact evidence and historical
retrieval. Measure all summary/action/retry input, cached input, output and
uncached expense over the same task and provider/model identity. A smaller byte
projection alone is insufficient. Require accepted-artifact/quality outcomes
before claiming improvement or optimality. Do not rewrite an active prefix.

Expected before running: tiny fixed raw ranges may grow when folded; aggressive
K0 may shorten a projection while increasing prefix replacement. Neither result
can establish provider-cache economics without provider usage.

## Reproduce the read-only measurements

Run from the checkout with its installed Python environment; `SESSIONS` selects
the existing quiescent `.cambium/sessions` directory (not a worktree tree).

```sh
python scripts/cache_share_report.py "$SESSIONS" --json
python scripts/prefix_regression.py "$SESSIONS" --cache-evidence
```

The second command is an offline inspection mode, **not** the existing paid
`--turn ... --expect ...` replay. It reuses the existing store discovery, token
normalization, safe checkpoint reader and production CAST partition/parser.
Both use immutable read-only SQLite access, exclude nonempty WALs, and report
read errors. Stores are separate snapshots, not an atomic cross-store snapshot.
The output contains no paths, task text, transcript content or account fields.

## Observed evidence

**EMPIRICAL RESULT:** 101/102 stores readable; the excluded store has an
incompatible/missing events schema, not a measured empty history. 1,474 usage
rows, 1,441 with supported input/cached pairs. Those pairs report 25,073,661
input, 17,948,160 cached and **7,125,501 uncached** tokens (71.5817% cached).
This aggregate is descriptive, not a cross-model policy experiment.

Within each store/task/generation, classify successive usage observations by
provider/model, then note context events since the preceding usage row. This
includes summary calls, failed attempts and fallback transitions. The table
contains paired rows only; `rows` in JSON retains missing-usage coverage.

| Provider/model | Observed position / boundary | Paired rows | Uncached tokens |
| --- | --- | ---: | ---: |
| codex/gpt-5.6-luna | first observed | 41 | 393,086 |
| codex/gpt-5.6-luna | provider/model changed, epoch advanced | 4 | 19,241 |
| codex/gpt-5.6-luna | provider/model changed, no boundary | 17 | 236,388 |
| codex/gpt-5.6-luna | same provider/model, epoch advanced | 6 | 27,176 |
| codex/gpt-5.6-luna | same provider/model, resume | 2 | 8,411 |
| codex/gpt-5.6-luna | same provider/model, no boundary | 584 | 4,122,740 |
| zai/glm-5.3 | first observed | 73 | 220,126 |
| zai/glm-5.3 | provider/model changed, no boundary | 13 | 388,244 |
| zai/glm-5.3 | same provider/model, epoch advanced | 9 | 22,008 |
| zai/glm-5.3 | same provider/model, resume | 6 | 7,401 |
| zai/glm-5.3 | same provider/model, no boundary | 684 | 1,678,672 |
| opencode-go/deepseek-v4-flash | same provider/model, no boundary | 2 | 2,008 |

**UNKNOWN:** causal allocation of **all 7,125,501** uncached tokens. First
observed is not proven cold: those rows themselves report cached tokens.
Switch-adjacent expense is not expense proven caused by switching. Newly
appended input is naturally uncached even on a cache hit. No-boundary expense
cannot be renamed tail churn, TTL expiry or eviction. Ordinary folds also
advance epochs; all 19 recorded epoch-advance reasons are null.

**EMPIRICAL RESULT:** all 108 unique referenced epoch checkpoints are readable;
27 declare redaction; zero contains a parsed K0 entry. Of the unredacted
checkpoints with matching available declared compatibility identity, 22 same
store/task/generation/identity pairs are comparable; all 22 preserve the earlier
canonical trunk messages exactly. This is actual message comparison, not equal
length comparison. It proves snapshot trunk preservation, **not** exact request
identity between snapshots or cache hits. Zero observed K0 checkpoints does not
prove zero historical K0 operations in incomplete traces.

These historical checkpoint descriptors omit the newer `cache_identity` field;
their provider-boundary fields match, but actual account/cache-namespace identity
is not independently established. Do not use these pairs as current exact-fork
admission evidence or a controlled provider-cache experiment.

Usage carries `epoch` on 541 rows, `fork_of` on 322 and SituationFrame hashes on
1,425. The latter identifies a generated suffix component, not the complete
request. Existing checkpoint/fork eligibility and prefix lengths cannot close
the missing request-level linkage.

## Raw-tail source and existing-policy tradeoff

**EMPIRICAL RESULT:** overlapping raw-tail snapshot message occurrences contain
866,407 content bytes labelled `read_batch`, 717,160 `branch_history`, 277,379
`run_shell`, 170,876 `repo_query`, 170,841 `inspect_state`, 112,502 `git_op`,
and 368,857 `other`. These are **not** unique output or served-input totals:
overlapping snapshots repeat messages; `other` includes assistant actions.
Tool labels identify the size source, not whether its contents were necessary
evidence or semantic noise. Historical snapshots predate some current output
bounding changes; this does not measure those changes' effect.

The production kernel with existing fixed-case support gives:

| Fixed case | Before bytes | After ordinary fold bytes | Summary request bytes |
| --- | ---: | ---: | ---: |
| `TAIL_1` | 250 | 820 | 2,346 |
| `TAIL_2` | 253 | 820 | 2,349 |

| Existing CastPolicy max_segments | Folds | K0 replacements | Final bytes | Sum summary-request bytes |
| --- | ---: | ---: | ---: | ---: |
| 1 | 3 | 2 | 973 | 8,297 |
| 16 (default) | 3 | 0 | 2,156 | 8,827 |

Both projections retain the corrected fact/current check, remove the obsolete
fact/check and close the obligation; their final semantic states are equal.
These are scripted semantic deltas through the production parser/compiler,
not model-produced summaries or full worker rollouts. Byte columns exclude
wire tool schemas and are not token/billing measurements. Every fold requests
a summary; K0 is deterministic/local. Uncached expense and task quality remain
**UNKNOWN**. The observations match the pre-registration: do not ship tuning.

Reproduce those fixed cases without providers (existing fixtures, no test edits):

```sh
PYTHONPATH=src:. python - <<'PY'
import json
from cambium import worker
from cambium.context_policy import CastPolicy
from cambium.summary_trunk import (
    SUMMARY_LIST_FIELDS, build_summary_request, compile_k0_projection,
    rollover_summary_trunk, summary_entries,
)
from tests.scenarios.test_summary_trunk import HEAD, TAIL_1, TAIL_2, _append_payload

size = worker._canonical_message_list_bytes
for n, tail in enumerate((TAIL_1, TAIL_2), 1):
    request, _ = build_summary_request(HEAD, tail, through_turn=n)
    folded, _ = _append_payload(HEAD, tail, n, 'fixed')
    print(json.dumps({'case': n, 'before_bytes': size([*HEAD, *tail]),
        'after_bytes': size(folded), 'summary_request_bytes': size(request['messages'])}))
states = []
for maximum in (1, 16):
    trunk = list(HEAD)
    rolls = charged = 0
    deltas = (
        {'facts_added': ['F1: old'], 'open_items': ['O1: check'], 'verification_results': ['V1: obsolete']},
        {'facts_invalidated': ['F1'], 'facts_added': ['F1: corrected'], 'open_items_resolved': ['O1'], 'verification_invalidated': ['V1']},
        {'verification_results': ['V2: current']},
    )
    for turn, delta in enumerate(deltas, 1):
        raw = [{'role': 'user', 'content': f'fixed observation {turn}'}]
        request, _ = build_summary_request(trunk, raw, through_turn=turn)
        charged += size(request['messages'])
        fields = {key: [] for key in SUMMARY_LIST_FIELDS}
        fields.update(delta)
        trunk, _ = _append_payload(trunk, raw, turn, 'fixed', **fields)
        if CastPolicy(max_segments=maximum).rollover_due(len(summary_entries(trunk)), 0):
            trunk, _, _ = rollover_summary_trunk(trunk)
            rolls += 1
    state = compile_k0_projection(summary_entries(trunk))
    states.append(state)
    print(json.dumps({'max_segments': maximum, 'folds': 3, 'rollovers': rolls,
        'final_bytes': size(trunk), 'summary_request_bytes_sum': charged,
        'corrected_fact': state.facts == ('F1: corrected',),
        'current_check': state.verification_state == ('V2: current',),
        'open_work_count': len(state.open_work), 'uncached_tokens': None}))
assert states[0] == states[1]
PY
```

## Next highest-value change: request linkage, not threshold tuning

**FACT:** current usage provides provider cache outcomes, and checkpoints provide
structural context evidence, but not a complete per-attempt request identity.
**DERIVATION:** the remaining causal question cannot be solved by another
aggregate hit-rate or static-prefix-length report.

**PROPOSAL (not implemented):** link a logical request identifier to actual
transport-attempt ordinals, dispatch/outcome state, retry/fallback identity and
the existing provider usage. Capture protocol, normalization recipe and byte
length at the transport's existing serialization boundary; canonical worker
messages are not the normalized request. Preserve attempt metadata through
errors without double-charging existing routing debt or inventing missing usage.

Attach explicit successful `fold`, `k0`, `resume` and `fork` transitions,
checkpoint provenance and already-available canonical head/tool descriptors.
Keep any credential comparison private; expose only same/changed/unknown, never
credential/account fingerprints. Use bounded predecessor state and the existing
events, not a second store or blanket per-request content hashing. Transport
threads may outlive timeouts, so mutable router "last request" state is not a
safe attribution source.

These descriptors establish observed associations and declared compatibility,
not exact normalized-content equality, provider cache hits, cold starts, TTL
expiry or eviction. Those require provider evidence or controlled experiments
with the same task and compatible identity. Validate linkage offline before a
quality-scored provider comparison; no threshold tuning follows from these
historical measurements alone.
