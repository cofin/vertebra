---
type: Task
id: "perf-headroom:ch05:t03"
chapter_id: ch05-async-completion-path
title: Drainer trims
description: The completion drainer drops its leading eventfd clear and its second cancelled check, and ensure_completion_ring looks the drainer up with a cached attribute-name string.
status: stable
state: pending
priority: P2
verification_strategy: characterization
worksheet_format: compact
depends_on: ["perf-headroom:ch05:t02", "perf-headroom:ch05:t13"]
read_set:
  - src/rs/vertebra-core/src/py_async.rs
  - src/rs/vertebra-core/src/notify.rs
  - src/rs/vertebra-core/benches/completion_bridge.rs
files:
  - src/rs/vertebra-core/src/py_async.rs
  - src/rs/vertebra-core/src/notify.rs
tests:
  - src/rs/vertebra-core/src/py_async.rs
  - src/rs/vertebra-core/src/notify.rs
estimated_loc: 190
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: core-drainer
    resource: repo:src/rs/vertebra-core/src/py_async.rs::CompletionDrainer
    title: "Drainer, ensure_completion_ring, and signal_fallback"
  - id: core-queue
    resource: repo:src/rs/vertebra-core/src/notify.rs::AsyncCompletionQueue
    title: "drain_into clears the notifier on the empty pass"
  - id: pg-replication
    resource: repo:src/rs/vertebra-postgres/src/replication/mod.rs
    title: "A producer that re-checks cancelled() in its mapper"
tags: [async, pyo3, eventfd]
---

# ch05:t03 — Drainer Trims

## Objective & Scope Boundary

Apply the three trims in the chapter spec's Drainer contract (R5.3).[^core-drainer] Each saves one syscall, one Python method call, or one string allocation per async call on every extension.

Out of scope: the wake protocol, `drain_into`, `push`, and `signal_fallback` behaviour.

## Bounded Read Manifest

- `src/rs/vertebra-core/src/py_async.rs` — `CompletionDrainer::__call__`, `is_future_cancelled`, `ensure_completion_ring`, `CompletionRing::signal_fallback`, `spawn_rust_task_with_attr_and_future`, and tests `fallback_wakeup_uses_weakref_and_clears_when_loop_collected` and `spawn_with_future_passes_original_future_and_observes_cancellation`.
- `src/rs/vertebra-core/src/notify.rs` — `AsyncCompletionQueue::{clear_notifier, push, drain_into}` and test `async_completion_queue_arms_once_per_burst_and_rearms_after_drain`.[^core-queue]
- `src/rs/vertebra-postgres/src/replication/mod.rs` — a real `_and_future` mapper that reads `cancelled()` before it publishes.[^pg-replication]

## Contracts & Edge Cases

- Remove `self.ring.completion.clear_notifier();` from the start of `CompletionDrainer::__call__`.
- Remove `AsyncCompletionQueue::clear_notifier`. Before removing it, run `rg -n 'clear_notifier' src/rs src/py tools docs`. The removal proceeds only when the drainer line is the sole hit outside the definition.
- Remove the `is_future_cancelled` check after `produce`. The equivalence rests on asyncio: `set_result` and `set_exception` on a cancelled future raise `InvalidStateError`, and the drainer discards that error with `let _ =`. A producer that cancels its own future, which an `_and_future` mapper can do, therefore ends the same way with or without the check. The two mapper-cancel tests below are the gate; the removal proceeds only when both pass before and after it.
- Add a private `fn drainer_attr<'py>(py: Python<'py>, attr_name: &'static str) -> Bound<'py, PyString>` backed by `static DRAINER_ATTR: PyOnceLock<(&'static str, Py<PyString>)>`. It returns the cached string when the cached name equals `attr_name`, and `PyString::intern(py, attr_name)` otherwise. The first call stores `PyString::intern(py, attr_name)`.
- `ensure_completion_ring` uses `drainer_attr` for its `getattr` and `setattr`. `signal_fallback` may use it as well; its behaviour stays the same.
- A queue that is pushed after the final empty `drain_into` re-arms and signals on both wake paths, as today.

## Test Matrix

Write the four new tests first and confirm they pass on the current code before any edit.

| Test | Assertion |
| --- | --- |
| `drainer_burst_resolves_every_completion_on_eventfd_and_fallback_loops` (new, `py_async.rs`) | 200 concurrent `spawn_rust_task_with_attr_and_cancel` awaits resolve with their own values, once on the default loop and once on a `SelectorEventLoop` subclass whose `add_reader` raises `NotImplementedError` |
| `and_future_mapper_cancel_then_ok_is_discarded` (new, `py_async.rs`) | `spawn_rust_task_with_attr_and_future` whose `map_ok` calls `fut.cancel()` and returns `Ok(1)`. A `loop.set_exception_handler` recorder is installed first. Awaiting raises `CancelledError`; the recorder stays empty, so nothing escaped the drainer; a second spawn awaited on the same loop resolves to `2` |
| `and_future_mapper_cancel_then_err_is_discarded` (new, `py_async.rs`) | Same setup; `map_ok` calls `fut.cancel()` and returns `Err(PyValueError::new_err("late"))`. Awaiting raises `CancelledError`; the recorder stays empty; a second spawn on the same loop resolves to `2` |
| `drain_into_empty_pass_leaves_notifier_clear_after_repeated_pushes` (new, `notify.rs`) | push, drain, push, drain, empty drain: the notifier's `has_pending()` is false and the next `push` returns `true` |
| Existing `fallback_wakeup_uses_weakref_and_clears_when_loop_collected` | Passes unchanged |
| Existing `async_completion_queue_*` tests | Pass unchanged |

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
(cd src/rs && cargo fmt --all -- --check)
(cd src/rs && cargo clippy -q -p vertebra-core --features pyo3 --all-targets -- -D warnings)
(cd src/rs && cargo test -q -p vertebra-core --features pyo3 --lib -- py_async notify)
(cd src/rs && cargo test -q -p vertebra-db --features pyo3 --lib -- py_async)
```

Benchmark: `completion_bridge` cases `async_ready` and `blocking_helper`, before and after, run alternately five times as the chapter spec's Environment and measurement section describes. Record both medians.

Keep rule: keep the three trims only if the `async_ready` or the `blocking_helper` median improves by more than the spread, the larger of the two sides' maximum minus minimum across the five runs. Otherwise revert them, keep the new tests, and record the result.

## Acceptance Criteria

- The four new tests pass before and after the change.
- The `clear_notifier` search shows no other caller, and the commit body records its output.
- The commit body lists before and after medians for both cases.

[^core-drainer]: repo:src/rs/vertebra-core/src/py_async.rs::CompletionDrainer
[^core-queue]: repo:src/rs/vertebra-core/src/notify.rs::AsyncCompletionQueue
[^pg-replication]: repo:src/rs/vertebra-postgres/src/replication/mod.rs
