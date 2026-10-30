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
The default fast-tier `-n auto` configuration remains unchanged.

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

All eleven full runs passed exactly the same 2,030 test identities with zero
skips. Comparison normalized only the checkout-root prefix in two fixture-path
parameter IDs. Benchmarks did not run concurrently. Existing provider-timing
and DSPy groups, routing-state isolation, durability checks and real subprocess/
PTY boundaries were retained; no tests were removed or reclassified.

Recommended full-suite command **on this measured host**:

```sh
PYTHONPATH=src python -m pytest -o addopts='' -n 8 --dist=loadgroup -m 'not acceptance' -q
```

Measurements added `--durations=0 --junitxml=...` and `/usr/bin/time -v`.
Raw logs, JUnit identities and resource measurements are retained in
`reports/test-runtime-*`; focused cProfile files are
`reports/test-runtime-teardown-{before,after}.pstats`.

Higher concurrency uses more processes and collection CPU; reevaluate on other
hosts or under different load. Live-provider acceptance tests were not profiled.
