---
type: Task
id: "perf-headroom:ch05:t02"
chapter_id: ch05-async-completion-path
title: Blocking spawn helper with the cancel skip
description: Add spawn_blocking_task_with_attr_and_cancel to vertebra-core with a cancel_requested flag that skips work cancelled before it starts, re-export it from vertebra-db, pin the three cancellation moments with tests, and add its benchmark cases.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: ["perf-headroom:ch05:t01"]
read_set:
  - src/rs/vertebra-core/src/py_async.rs
  - src/rs/vertebra-core/src/notify.rs
  - src/rs/vertebra-db/src/py_async.rs
  - src/rs/vertebra-core/benches/completion_bridge.rs
files:
  - src/rs/vertebra-core/src/py_async.rs
  - src/rs/vertebra-db/src/py_async.rs
  - src/rs/vertebra-core/benches/completion_bridge.rs
tests:
  - src/rs/vertebra-core/src/py_async.rs
estimated_loc: 250
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: core-spawn
    resource: repo:src/rs/vertebra-core/src/py_async.rs::spawn_rust_task_with_attr_and_cancel
    title: "Existing custom-cancel spawn helper and its loop-thread setup"
  - id: core-canceller
    resource: repo:src/rs/vertebra-core/src/py_async.rs::CustomTaskCanceller
    title: "Cancel callback run from the future's done callback"
  - id: core-awaitable
    resource: repo:src/rs/vertebra-core/src/py_async.rs::TaskAwaitable
    title: "Unawaited drop takes the same cancel slot"
  - id: db-reexports
    resource: repo:src/rs/vertebra-db/src/py_async.rs::run_sync_with_completion_queue
    title: "vertebra-db bridge re-exports"
tags: [async, pyo3, cancellation]
---

# ch05:t02 — Blocking Spawn Helper with the Cancel Skip

## Objective & Scope Boundary

Add the helper defined in the chapter spec's Helper contract (R5.1). It runs a blocking closure once on the shared runtime's blocking pool and pushes the completion from that thread. A closure that starts after its call was cancelled or dropped unawaited skips its work, so the SQLite sites and the DuckDB query path, which already check for cancellation before running, keep today's "the work does not run" outcome.

In scope: the helper, the private setup it shares with `spawn_rust_task_with_attr_and_cancel`[^core-spawn], the private flag callback builder, the private closure body, the `vertebra-db` re-export, the three cancellation tests, and two benchmark cases. The outcome and wake-path tests are t13. No driver changes; t04 and t05 convert the call sites.

## Bounded Read Manifest

- `src/rs/vertebra-core/src/py_async.rs` — `spawn_rust_task_with_attr_and_cancel`, `CustomTaskCanceller`[^core-canceller], `BoxedCancelCallback`, `TaskAwaitable` and its `Drop`[^core-awaitable], `panic_message`, `make_task_panic_err`, `CompletionRing::signal_fallback`, `ensure_completion_ring`, `get_running_loop`, `runtime_handle`, and the tests `cancel_callback_runs_without_aborting_cleanup`, `unawaited_drop_aborts_spawned_task_and_cancels_future`, and the `DropFlag` helper.
- `src/rs/vertebra-core/src/notify.rs` — `AsyncCompletionQueue::{push, drain_into}`.
- `src/rs/vertebra-db/src/py_async.rs` — the `pub use vertebra_core::py_async::{...}` list.[^db-reexports]
- `src/rs/vertebra-core/benches/completion_bridge.rs` from t01.

## Symbol & Signature Contracts

**Shared setup.** Move the loop-thread part of `spawn_rust_task_with_attr_and_cancel` (from `get_running_loop` through the `immediate_cancel` block) into:

```rust
fn prepare_custom_cancel_task<'py>(
    py: Python<'py>,
    on_cancel: BoxedCancelCallback,
    attr_name: &'static str,
) -> PyResult<(Arc<CompletionRing>, Py<PyAny>, Bound<'py, TaskAwaitable>)>
```

It returns the ring, the future handle for the completion, and the awaitable. The slot stores `on_cancel` as given; the early-cancel branch calls it. `spawn_rust_task_with_attr_and_cancel` passes `Box::new(on_cancel)` and then spawns as today; its signature and behaviour do not change.

**The flag.** `spawn_blocking_task_with_attr_and_cancel`, with the exact signature in the chapter spec, placed directly after `spawn_rust_task_with_attr_and_cancel`:

1. `let cancel_requested = Arc::new(AtomicBool::new(false));`
2. Build the slot callback with `let callback = cancel_flag_callback(Arc::clone(&cancel_requested), on_cancel);`. The private builder is:

   ```rust
   fn cancel_flag_callback<OnCancel>(flag: Arc<AtomicBool>, on_cancel: OnCancel) -> BoxedCancelCallback
   where
       OnCancel: FnOnce() + Send + 'static,
   ```

   It returns `Box::new(move || { flag.store(true, Ordering::Release); on_cancel(); })`. The flag lives in this `Arc`, shared by the slot callback and the blocking closure.
3. `let (ring, future, awaitable) = prepare_custom_cancel_task(py, callback, attr_name)?;` A registration failure returns here; nothing is spawned.
4. `runtime_handle().spawn_blocking(move || run_blocking_completion(&cancel_requested, &ring, future, work, finish, map_ok, map_err));` Drop the `JoinHandle`.
5. Return `Ok(awaitable)`.

**Who sets the flag.** The slot callback is the only writer. The shared slot hands it out once through `take()` to whichever path runs first:

| Path | Runner | Thread |
| --- | --- | --- |
| Future cancelled (`task.cancel()`, a timeout) | `CustomTaskCanceller::__call__`, the future's done callback | Loop thread |
| Awaitable dropped unawaited | `TaskAwaitable::drop`, before it cancels the future | The thread that drops the last reference |
| Cancel seen during setup | The early-cancel branch of `prepare_custom_cancel_task` | Loop thread, before `spawn_blocking` |

Each path stores the flag before `on_cancel` runs, because the store is the first statement of the callback.

**Where the closure checks it.** A private function holds the closure body:

```rust
fn run_blocking_completion<W, R, Finish, T, E, MapOk, MapErr>(
    cancel_requested: &AtomicBool,
    ring: &CompletionRing,
    future: Py<PyAny>,
    work: W,
    finish: Finish,
    map_ok: MapOk,
    map_err: MapErr,
)
```

with the helper's bounds on the type parameters. In order:

1. `if cancel_requested.load(Ordering::Acquire) { return; }` Returning drops `work`, `finish`, both mappers, and `future`; nothing is pushed.
2. `let joined = catch_unwind(AssertUnwindSafe(work)).map_err(panic_message);`
3. Run `finish(joined)` under a second `catch_unwind`.
4. Map `Ok(Ok(v))` to `map_ok`, `Ok(Err(e))` to `map_err`, and a `finish` panic to `make_task_panic_err(py, panic_message(payload))`, boxed as `OutcomeProducer`.
5. `push` the `CompletedTask`; call `ring.signal_fallback()` when `push` returns `true`.

The flag is read once. A cancel that arrives after step 1 lets `work` and `finish` run; the drainer drops the completion because the future is cancelled.

**Re-export.** `vertebra-db/src/py_async.rs` adds `spawn_blocking_task_with_attr_and_cancel as spawn_blocking_db_task_with_attr_and_cancel` to its re-export list.

**Docs.** Doc comment: one sentence on what it runs and where it resolves, one on cancellation and the skip, one on panics. No inline comments beyond `// SAFETY:` lines.

## Edge Cases & Error Semantics

| Case | Behaviour |
| --- | --- |
| `work` returns | `finish(Ok(r))` decides the outcome |
| Dropped unawaited before the closure starts | `on_cancel` runs once; `work` and `finish` never run; nothing is pushed; the future is cancelled |
| Future cancelled before the closure starts | `on_cancel` runs once; `work` and `finish` never run; nothing is pushed; awaiting raises `CancelledError` |
| Future cancelled while `work` runs | `on_cancel` runs once; `work` and `finish` complete; the drainer drops the completion; `map_ok` never runs; awaiting raises `CancelledError` |
| Cancelled after the closure pushed | `on_cancel` runs once; the drainer skips the item |
| `add_done_callback` raises | The error is returned; `work`, `finish`, and `on_cancel` never run |
| Skipped captures hold `Py` values | They drop on the blocking thread through PyO3's deferred reference pool, as an aborted task's captures do today |

## Public-Seam Test Blueprint

Add to the `tests` module of `src/rs/vertebra-core/src/py_async.rs`, following the `PyCFunction::new_closure` plus `asyncio.run` pattern of the existing tests. Write each test before the helper body it pins. Use unique attribute names per test. No mocks of the code under test.

| Test | Setup and assertion |
| --- | --- |
| `blocking_helper_unawaited_drop_sets_flag` | Inside a running loop, build the slot callback with `cancel_flag_callback` from a fresh `Arc<AtomicBool>` and an `on_cancel` that increments a counter. Pass it to `prepare_custom_cancel_task` under a unique attribute; nothing is spawned. Drop the returned awaitable unawaited. Assert the flag is `true`, the counter is 1, and the future is cancelled. `blocking_helper_cancel_before_start_skips_work_finish_and_push` proves that a set flag skips the closure |
| `blocking_helper_cancel_before_start_skips_work_finish_and_push` | Inside a running loop, take a ring from `ensure_completion_ring` under a unique attribute and a fresh `loop.create_future()`. Call `run_blocking_completion` on the loop thread with `cancel_requested` already `true`, a `work` that sets `ran`, and a `finish` that sets `finished` and holds a `DropFlag`. Assert `ran` and `finished` are false, the `DropFlag` dropped, `ring.completion.drain_into(&mut batch)` returns `false` with `batch` empty, and the future is not done |
| `blocking_helper_cancel_during_run_completes_work_and_discards_result` | `work` sets `started`, waits with `recv_timeout(Duration::from_secs(1))` on a `std::sync::mpsc` receiver that `on_cancel` signals, records whether the signal arrived, then sets `completed`. A missing cancel fails the test instead of hanging it. A `started()` `PyCFunction` reads the flag; the coroutine polls it with `asyncio.sleep(0.001)` until true, then cancels the task twice. Awaiting raises `CancelledError`; the `on_cancel` counter is 1; `completed` becomes true within 2 s with the signal recorded as received; a `map_ok` flag stays false |
| Existing `cancel_callback_runs_without_aborting_cleanup` and the other `spawn_rust_task_with_attr_and_cancel` tests | Pass unchanged; they pin the shared setup |

## Verification

Add two cases to `completion_bridge.rs`:

- `blocking_helper`: the helper with `work = || 1_i64`, `finish = |r| r`, and an empty `on_cancel`. It compares with `nested_spawn_blocking`.
- `blocking_helper_cancel`: the same helper with an `on_cancel` that captures two `Arc`s, as DuckDB's `interrupt_matching` callback does (`Arc<AtomicBool>` and `Arc<Mutex<()>>`; the closure locks the mutex and stores the flag). It compares with `nested_spawn_blocking_abort`.

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
(cd src/rs && cargo fmt --all -- --check)
(cd src/rs && cargo clippy -q -p vertebra-core -p vertebra-db --features vertebra-core/pyo3,vertebra-db/pyo3 --all-targets -- -D warnings)
(cd src/rs && cargo test -q -p vertebra-core --features pyo3 --lib -- py_async)
(cd src/rs && cargo test -q -p vertebra-db --features pyo3 --lib -- py_async)
(cd src/rs && cargo bench -p vertebra-core --features pyo3 --bench completion_bridge -- --test)
(cd src/rs && cargo bench -p vertebra-core --features pyo3 --bench completion_bridge -- --noplot)
```

Run the last command five times under the Quiet-Host Rule. Record the medians of all five cases from the same runs.

Keep rule: the helper stays only if the `blocking_helper` median improves on `nested_spawn_blocking` by more than the spread, where spread is the larger of the two cases' maximum minus minimum across the five runs. Otherwise revert the helper and its tests, keep the benchmark cases' numbers in the commit body, and record the result. t13, t04, and t05 then complete without a code change and record that the helper was reverted here.

## Acceptance Criteria

- The three tests above pass, and every existing `py_async` test in both crates passes unchanged.
- `spawn_rust_task_with_attr_and_cancel` keeps its signature.
- The commit body lists five medians for `async_ready`, `nested_spawn_blocking`, `nested_spawn_blocking_abort`, `blocking_helper`, and `blocking_helper_cancel`.

## Notes & Discoveries

- `runtime_handle()` builds a multi-thread runtime, so `spawn_blocking` uses the same blocking pool the nested shape uses today.
- The helper allocates one `Arc<AtomicBool>` per call that `spawn_rust_task_with_attr_and_cancel` does not; `blocking_helper` measures it.

[^core-spawn]: repo:src/rs/vertebra-core/src/py_async.rs::spawn_rust_task_with_attr_and_cancel
[^core-canceller]: repo:src/rs/vertebra-core/src/py_async.rs::CustomTaskCanceller
[^core-awaitable]: repo:src/rs/vertebra-core/src/py_async.rs::TaskAwaitable
[^db-reexports]: repo:src/rs/vertebra-db/src/py_async.rs::run_sync_with_completion_queue
