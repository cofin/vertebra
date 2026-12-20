---
title: "Python framework and free-threaded runtime"
description: "Implement and verify Python framework and free-threaded runtime"
status: stable
type: Task
id: "ch06:t01"
chapter_id: ch06-framework
state: in_progress
priority: P0
worksheet_format: compact
verification_strategy: integration_acceptance
depends_on: []
files: [src/py/vertebra/framework, src/py/vertebra/server]
---

# Python framework and free-threaded runtime

- Restore msgspec-compatible scalar validation and structured HTTP 400 responses.
- Optimize common integer parsing while safely handling uncommon numeric representations.
- Diagnose the free-threaded `io_10ms` throughput and scheduling regression.
- Profile event-loop scheduling, worker dispatch, batch boundaries, task creation, timer handling and cross-thread synchronization.
- Preserve the existing JSON and echo improvements.
- Verify import time, request parameter extraction, DI, serialization, middleware and worker dispatch.

Historical HTTP targets for the four-worker free-threaded configuration are:

| Scenario | Minimum RPS | Maximum P99 |
|---|---:|---:|
| Hello | 59,600 | 2.57 ms |
| JSON | 59,156 | 3.03 ms |
| Echo | 58,465 | 2.61 ms |
| I/O 10 ms | 11,226 | 14.58 ms |

Use the unrounded historical measurements for comparisons. Retain any statistically confirmed improvements already achieved by #627.

Verify both Python 3.14t and 3.15t with the GIL disabled throughout execution.


## Verification

Run `uv run --no-sync pytest -q src/py/tests/unit/framework/test_params.py` and verify each acceptance condition against the approved release gates.

## Evidence and remaining checks

`edeab83b1` · 714 focused tests pass. Seven paired samples put parameter extraction at 1322 ns versus 1458 ns and cache access at 836 ns versus 875 ns. Repeat the 3.15t I/O tail measurement after the initial five pairs show a 12% P99 increase.

## Open issues at handoff

Five GIL-disabled rounds per runtime report zero request errors. All four 3.14t scenarios stay within paired alarms. On 3.15t the 10 ms I/O P99 rises 11.98% in the paired median, slower in four of five pairs, with throughput down 0.61%. Other work overlaps some samples. The nine isolated repeat pairs have not run. Profile scheduling and compare unrounded historical targets before classifying the result.
