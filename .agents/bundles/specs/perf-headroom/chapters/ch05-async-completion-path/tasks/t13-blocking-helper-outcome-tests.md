---
type: Task
id: "perf-headroom:ch05:t13"
chapter_id: ch05-async-completion-path
title: Blocking helper outcome and wake-path tests
description: Pin the blocking helper's value, error, and panic outcomes, its registration-failure path, and its fallback wake path with tests in vertebra-core.
status: stable
state: pending
priority: P1
verification_strategy: characterization
worksheet_format: compact
depends_on: ["perf-headroom:ch05:t02"]
read_set:
  - src/rs/vertebra-core/src/py_async.rs
files:
  - src/rs/vertebra-core/src/py_async.rs
tests:
  - src/rs/vertebra-core/src/py_async.rs
estimated_loc: 200
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: core-blocking
    resource: repo:src/rs/vertebra-core/src/py_async.rs
    title: "Module that holds the blocking helper t02 adds"
  - id: core-tests
    resource: repo:src/rs/vertebra-core/src/py_async.rs::spawn_rust_task_with_attr_and_cancel
    title: "Existing panic, registration-failure, and fallback-wake tests to follow"
tags: [async, pyo3, tests]
---

# ch05:t13 — Blocking Helper Outcome and Wake-Path Tests

## Objective & Scope Boundary

t02 pins the helper's cancellation moments. This task pins everything else the drivers rely on before t04 and t05 convert them (R5.1): values, errors, the panic text `finish` receives, a panic inside `finish`, registration failure, and the loop without `add_reader`.[^core-blocking] Tests only; no production change.

If t02 reverted the helper, this task completes without a change and records that.

## Bounded Read Manifest

- `src/rs/vertebra-core/src/py_async.rs` — `spawn_blocking_task_with_attr_and_cancel` from t02, and the tests `panicking_task_converts_to_task_panic_error_and_fallback_runtime_error`, `registration_failure_drops_worker_without_starting` (its `BrokenFuture` setup), and `fallback_wakeup_uses_weakref_and_clears_when_loop_collected`.[^core-tests]

## Contracts & Edge Cases

- Follow the `PyCFunction::new_closure` plus `asyncio.run` pattern of the existing tests, with a unique attribute name per test.
- `PYTHONPATH` includes the environment's site-packages, so `vertebra._vertebra.TaskPanicError` may import. A panic test asserts `isinstance(exc, RuntimeError)` and the message, never the exact type.
- No mocks of the code under test.

## Test Matrix

| Test | Assertion |
| --- | --- |
| `blocking_helper_resolves_ok_and_err` | `work` returning `Ok(7)` awaits to `7`; `Err("boom")` raises `ValueError("boom")` |
| `blocking_helper_maps_work_panic_through_finish` | `work` panics with `"block panic"`; `finish` maps `Err(msg)` to `Err(msg)`; awaiting raises `ValueError` whose text is `"Rust task panicked: block panic"` |
| `blocking_helper_finish_panic_raises_runtime_error` | `finish` panics with `"finish panic"`; the awaited exception satisfies `isinstance(exc, RuntimeError)` and its text is `"Rust task panicked: finish panic"` |
| `blocking_helper_registration_failure_never_runs_work` | The `BrokenFuture` setup of `registration_failure_drops_worker_without_starting`; the helper returns the error; `work` and `on_cancel` never run and the `DropFlag`s they capture drop |
| `blocking_helper_resolves_on_loop_without_add_reader` | `asyncio.run(main(), loop_factory=...)` with a `SelectorEventLoop` subclass whose `add_reader` raises `NotImplementedError`; 50 concurrent awaits through `asyncio.gather` resolve with their own values |

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
(cd src/rs && cargo fmt --all -- --check)
(cd src/rs && cargo clippy -q -p vertebra-core --features pyo3 --all-targets -- -D warnings)
(cd src/rs && cargo test -q -p vertebra-core --features pyo3 --lib -- py_async)
```

## Acceptance Criteria

- The five tests pass, and every existing `py_async` test passes unchanged.
- No file outside the `tests` module changes.

[^core-blocking]: repo:src/rs/vertebra-core/src/py_async.rs
[^core-tests]: repo:src/rs/vertebra-core/src/py_async.rs::spawn_rust_task_with_attr_and_cancel
