---
type: Task
id: "perf-headroom:ch05:t11"
chapter_id: ch05-async-completion-path
title: Duplicate bridge tests exist once, part one
description: vertebra-db drops five py_async tests that repeat a vertebra-core test through a re-export alias; t14 handles the other three.
status: stable
state: pending
priority: P3
verification_strategy: static_validation
worksheet_format: compact
depends_on: ["perf-headroom:ch05:t02"]
read_set:
  - src/rs/vertebra-db/src/py_async.rs
  - src/rs/vertebra-core/src/py_async.rs
files:
  - src/rs/vertebra-db/src/py_async.rs
tests:
  - src/rs/vertebra-db/src/py_async.rs
estimated_loc: 230
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: db-tests
    resource: repo:src/rs/vertebra-db/src/py_async.rs::run_sync_with_completion_queue
    title: "vertebra-db py_async module and its tests"
  - id: core-tests
    resource: repo:src/rs/vertebra-core/src/py_async.rs::spawn_rust_task_with_attr_and_cancel
    title: "vertebra-core py_async module and its tests"
tags: [cleanup, tests]
---

# ch05:t11 — Duplicate Bridge Tests Exist Once, Part One

## Objective & Scope Boundary

The `vertebra-db` `py_async` tests call `vertebra-core` functions through re-export aliases (R5.8).[^db-tests] Eight repeat a core test.[^core-tests] This task deletes the five below; t14 deletes the other three and the test helpers that become unused. The split keeps each change under 250 lines; the estimated size counts deleted lines.

## Bounded Read Manifest

- `src/rs/vertebra-db/src/py_async.rs` — `mod tests`.
- `src/rs/vertebra-core/src/py_async.rs` — `mod tests`.

## Contracts & Edge Cases

Diff each pair after normalising alias names (`spawn_rust_db_task_*` to `spawn_rust_task_*`, `block_on_db` to `block_on_runtime`), attribute-name strings, and blank lines. Delete a `vertebra-db` test only when the diff is empty or the core twin runs the same calls and asserts a superset. Keep it otherwise, and record why.

| `vertebra-db` test | Core twin | Expected verdict |
| --- | --- | --- |
| `distinct_attr_names_coexist_on_single_event_loop` | same name | Delete: differs only in attribute strings |
| `block_on_db_succeeds_inside_current_and_multi_thread_tokio_runtimes` | `block_on_runtime_succeeds_inside_current_and_multi_thread_tokio_runtimes` | Delete: identical after aliasing |
| `panicking_task_raises_task_panic_or_runtime_error` | `panicking_task_converts_to_task_panic_error_and_fallback_runtime_error` | Delete: core asserts both outcomes |
| `cancelled_future_aborts_spawned_tokio_task` | `in_flight_cancellation_aborts_spawned_tokio_task` | Delete: core asserts drop and non-completion |
| `legacy_abort_cancels_worker` | `in_flight_cancellation_aborts_spawned_tokio_task` | Delete: core asserts the same plus the cancelled result |

- Kept for good: `callback_registration_failure_aborts_worker` (no core twin for the abort-based helper), `unconsumed_shm_capsule_releases_arc_on_drop`, and `run_sync_with_completion_queue_resolves_future_while_detaching_gil`.
- Remove imports in `mod tests` that only the deleted tests used. Leave `DropFlag` and other helpers for t14.
- The search `rg -n 'fn <test name>' src/rs` for each deleted name returns only the core twin afterwards.

## Test Matrix

| Check | Expectation |
| --- | --- |
| `cargo test -p vertebra-db --features pyo3 --lib -- py_async` | The remaining tests pass |
| `cargo test -p vertebra-core --features pyo3 --lib -- py_async` | Every core twin passes |

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
(cd src/rs && cargo clippy -q -p vertebra-db --features pyo3 --all-targets -- -D warnings)
(cd src/rs && cargo test -q -p vertebra-db --features pyo3 --lib -- py_async)
(cd src/rs && cargo test -q -p vertebra-core --features pyo3 --lib -- py_async)
```

## Acceptance Criteria

- Each deleted test has a recorded twin and diff verdict in the commit body.
- The remaining `vertebra-db` tests and every core twin pass.

[^db-tests]: repo:src/rs/vertebra-db/src/py_async.rs::run_sync_with_completion_queue
[^core-tests]: repo:src/rs/vertebra-core/src/py_async.rs::spawn_rust_task_with_attr_and_cancel
