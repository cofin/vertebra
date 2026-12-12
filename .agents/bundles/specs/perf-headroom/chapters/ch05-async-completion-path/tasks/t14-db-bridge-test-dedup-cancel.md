---
type: Task
id: "perf-headroom:ch05:t14"
chapter_id: ch05-async-completion-path
title: Duplicate bridge tests exist once, part two
description: vertebra-db drops its three remaining py_async tests that repeat a vertebra-core cancellation or registration test, and the test helpers no kept test uses.
status: stable
state: pending
priority: P3
verification_strategy: static_validation
worksheet_format: compact
depends_on: ["perf-headroom:ch05:t11"]
read_set:
  - src/rs/vertebra-db/src/py_async.rs
  - src/rs/vertebra-core/src/py_async.rs
files:
  - src/rs/vertebra-db/src/py_async.rs
tests:
  - src/rs/vertebra-db/src/py_async.rs
estimated_loc: 235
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

# ch05:t14 — Duplicate Bridge Tests Exist Once, Part Two

## Objective & Scope Boundary

Finish what t11 starts (R5.8).[^db-tests] Delete the three remaining `vertebra-db` tests that a core test covers,[^core-tests] then the helpers in `mod tests` that no kept test uses. The estimated size counts deleted lines.

## Bounded Read Manifest

- `src/rs/vertebra-db/src/py_async.rs` — `mod tests` after t11.
- `src/rs/vertebra-core/src/py_async.rs` — `mod tests`.

## Contracts & Edge Cases

Use t11's diff rule: normalise alias names, attribute-name strings, and blank lines; delete only when the diff is empty or the core twin runs the same calls and asserts a superset. Keep a test otherwise, and record why.

| `vertebra-db` test | Core twin | Expected verdict |
| --- | --- | --- |
| `cancel_callback_runs_without_aborting_cleanup` | same name | Delete: differs only in an import path |
| `registration_failure_drops_worker` | `registration_failure_drops_worker_without_starting` | Delete: differs by one blank line |
| `spawn_with_future_passes_original_future_and_observes_cancellation` | same name | Delete: differs in a parameter name |

- Afterwards `mod tests` holds exactly `callback_registration_failure_aborts_worker`, `unconsumed_shm_capsule_releases_arc_on_drop`, and `run_sync_with_completion_queue_resolves_future_while_detaching_gil`.
- Remove helpers and imports in `mod tests` that none of those three uses, such as `DropFlag` if no kept test needs it. Clippy's unused warnings confirm the set.
- The search `rg -n 'fn <test name>' src/rs` for each deleted name returns only the core twin afterwards.

## Test Matrix

| Check | Expectation |
| --- | --- |
| `cargo test -p vertebra-db --features pyo3 --lib -- py_async` | The three kept tests pass |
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
- The three kept tests and every core twin pass.

[^db-tests]: repo:src/rs/vertebra-db/src/py_async.rs::run_sync_with_completion_queue
[^core-tests]: repo:src/rs/vertebra-core/src/py_async.rs::spawn_rust_task_with_attr_and_cancel
