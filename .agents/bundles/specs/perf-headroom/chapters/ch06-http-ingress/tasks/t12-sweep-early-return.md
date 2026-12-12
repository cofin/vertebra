---
type: Task
id: "perf-headroom:ch06:t12"
chapter_id: ch06-http-ingress
title: Early return from the expiry sweep
description: InFlightRequests::take_expired_with_worker and take_for_worker return an empty vector without scanning when the slab holds no in-flight request.
status: stable
state: pending
priority: P3
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch06:t01"]
read_set:
  - src/rs/vertebra-http/src/dispatcher/correlation.rs
files:
  - src/rs/vertebra-http/src/dispatcher/correlation.rs
tests:
  - src/rs/vertebra-http/src/dispatcher/correlation.rs
estimated_loc: 50
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: slab
    resource: repo:src/rs/vertebra-http/src/dispatcher/correlation.rs::InFlightRequests
    title: "Correlation slab, free list, expiry and dead-worker scans"
  - id: benches
    resource: repo:src/rs/vertebra-http/benches/server_throughput.rs
    title: "correlation_sweep group"
tags: [ipc, correlation, performance]
---

# ch06:t12 — Early Return from the Expiry Sweep

## Objective & Scope Boundary

The sweeper calls `take_expired_with_worker` once per second per shard, under the shard lock, and it walks every slot even when nothing is in flight (R6.8).[^slab]
Return at once when `in_flight()` is zero. Apply the same guard to `take_for_worker`, which walks the slab the same way.
This shortens lock hold time; it does not change which entries expire.

## Bounded Read Manifest

- `correlation.rs` — `InFlightRequests` fields, `in_flight`, `take_expired_with_worker`, `take_expired`, `take_for_worker`, and the `tests` module.
- ch09 removes `complete`, `sweep_expired`, and `sweep_for_worker` from this file; do not change them here.

## Contracts & Edge Cases

- `in_flight()` is `capacity - free_list.len()`; every insert pops the free list and every take pushes it, so zero means every slot is `None`.
- The guard is the first statement of both functions and returns `Vec::new()`, which does not allocate.
- With one or more requests in flight, the scan is unchanged.

## Test Matrix

| Test | Assertion |
| --- | --- |
| New `take_expired_on_drained_slab_returns_nothing_and_keeps_slots_usable` | Insert 64 entries, take all 64 as completed, call both functions with a zero timeout: both return empty, `in_flight()` is 0, and a following insert succeeds |
| `sweep_expired`, `sweep_for_worker`, `insert_with_now_records_batch_timestamp_for_expiry`, `new_slab_is_empty` | Pass unchanged |

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
(cd src/rs && cargo clippy -q -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings)
(cd src/rs && cargo test -q -p vertebra-http --features tls,http3,compression --lib -- dispatcher::correlation::tests)
```

Measure `correlation_sweep/` inside the same environment with the chapter's interleaved Criterion protocol.[^benches] Keep the change if `empty_8192` improves by more than its spread and `in_flight_64_of_8192` does not regress beyond its spread.

## Acceptance Criteria

- The new test and the listed tests pass.
- The commit body lists before and after values for both ids and the keep decision.

[^slab]: repo:src/rs/vertebra-http/src/dispatcher/correlation.rs::InFlightRequests
[^benches]: repo:src/rs/vertebra-http/benches/server_throughput.rs
