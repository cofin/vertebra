---
type: Task
id: "perf-headroom:ch09:t11"
chapter_id: ch09-rust-removals
title: Correlation tests use the take methods
description: Port InFlightRequests tests from complete, sweep_expired, and sweep_for_worker to take_completed, take_expired, and take_for_worker, then delete the three test-only helpers.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch09:t04"]
read_set:
  - src/rs/vertebra-http/src/dispatcher/correlation.rs
  - src/rs/vertebra-http/tests/it/dispatcher.rs
files:
  - src/rs/vertebra-http/src/dispatcher/correlation.rs
  - src/rs/vertebra-http/tests/it/dispatcher.rs
tests:
  - src/rs/vertebra-http/src/dispatcher/correlation.rs
  - src/rs/vertebra-http/tests/it/dispatcher.rs
estimated_loc: 110
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: http-correlation
    resource: repo:src/rs/vertebra-http/src/dispatcher/correlation.rs::InFlightRequests
    title: "Correlation slab methods"
  - id: http-dispatcher-it
    resource: repo:src/rs/vertebra-http/tests/it/dispatcher.rs
    title: "High-generation correlation test"
tags: [cleanup, http, dispatch]
---

# ch09:t11 — Correlation Tests Use the Take Methods

## Objective & Scope Boundary

The bridge and shared-memory dispatchers complete, expire, and sweep requests through `InFlightRequests::take_completed`, `take_expired`, and `take_for_worker`, then send outside their shard locks. `complete`, `sweep_expired`, and `sweep_for_worker` on `InFlightRequests` are wrappers that only tests call (R9.5).[^http-correlation]

`BridgeCorrelation::sweep_expired`, `ShmDispatcher::sweep_expired`, and every `complete` method on a dispatcher are production code and stay. `-w complete` matches them; only the `InFlightRequests` method goes. ch06 changes the bodies of `take_expired_with_worker` and `take_for_worker`; the ports call them unchanged.

This task runs after ch09:t04, which also edits `tests/it/dispatcher.rs`.

## Bounded Read Manifest

- `correlation.rs`: `InFlightRequests::{insert, insert_with_now, take_completed_with_worker, take_completed, complete, take_expired_with_worker, take_expired, sweep_expired, take_for_worker, sweep_for_worker, in_flight}` and `mod tests`.
- `tests/it/dispatcher.rs`: the test that imports `InFlightRequests` and calls `slab.complete`.[^http-dispatcher-it]

## Contracts & Edge Cases

Port rules inside tests:

| Today | After |
| --- | --- |
| `slab.complete(id, resp)` returning `true` | `assert!(slab.take_completed(id).expect("live id").send(resp).is_ok())` |
| `slab.complete(id, resp)` returning `false` | `assert!(slab.take_completed(id).is_none())` |
| `slab.sweep_for_worker(1)` returning `5` | `slab.take_for_worker(1).len() == 5` |
| `slab.sweep_expired(Duration::ZERO)` returning `1` | `slab.take_expired(Duration::ZERO).len() == 1` |

Behaviour only the removed helpers had: they sent `502 Bad Gateway` and `504 Gateway Timeout` bodies themselves. Production sends those from the dispatchers, and `shm_worker_crash_sweeps_inflight_with_502_and_reclaims_rings` in `tests/it/dispatcher.rs` covers the 502 path; the ported unit tests assert counts and `in_flight()` only.

Removal search: `grep -rn 'InFlightRequests\|\.sweep_for_worker(\|fn sweep_for_worker\|fn sweep_expired\|fn complete' src/rs/vertebra-http` plus the chapter spec pattern for `sweep_for_worker`. After the edit, `sweep_for_worker` has no hit outside knowledge text in `server-and-dispatch.md` (ch09:t20), and `fn complete` and `fn sweep_expired` remain only on `BridgeCorrelation`, `Dispatcher`, and `ShmDispatcher`.

## Test Matrix

| Test | Assertion kept |
| --- | --- |
| `insert_and_complete_round_trip` | `in_flight` 1 then 0; receiver gets status 200. |
| `insert_1000_complete_random_order` | 1,000 inserts; reverse-order completion; every receiver gets 200; `in_flight` 0. |
| `generation_prevents_aba` | Same slot, different generation; the stale id does not complete; `in_flight` stays 1. |
| `complete_invalid_id` | Raw id 9999 takes nothing. |
| `sweep_for_worker` | Five entries for worker 1 removed; `in_flight` 10. |
| `sweep_expired` | One entry removed at zero timeout; `in_flight` 0. |
| `tests/it/dispatcher.rs` high-generation test | Generation, shard, slot round trip; the decoded id completes; receiver gets status 200 and body `high-gen-ok`. |

## Verification

```bash
source .tmp/bench-env.sh
(cd src/rs && cargo clippy -q -p vertebra-http --all-targets --features tls,compression -- -D warnings)
(
  py_home="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
  py_site="$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
  py_lib="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')"
  export PYTHONHOME="$py_home" PYTHONPATH="$PWD/src/py:$py_site" LD_LIBRARY_PATH="$py_lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
  cd src/rs \
    && cargo test -q -p vertebra-http --features tls,compression --lib -- correlation:: \
    && cargo test -q -p vertebra-http --features tls,compression --test it -- dispatcher::
)
```

No artifact is rebuilt.

## Acceptance Criteria

- Every Verification command passes.
- `InFlightRequests` has no method that sends a response.

[^http-correlation]: repo:src/rs/vertebra-http/src/dispatcher/correlation.rs::InFlightRequests
[^http-dispatcher-it]: repo:src/rs/vertebra-http/tests/it/dispatcher.rs
