---
type: Task
id: "ch04:t06"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "Core 2-hop spawn_blocking_completion helper and CompletionDrainer trim"
description: "Add shared spawn_blocking_completion helpers in vertebra-core/src/py_async.rs (re-exported via vertebra-db), and trim CompletionDrainer to one eventfd read, one cancelled check, and an interned attr name."
worksheet_format: full
status: stable
state: pending
priority: P0
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-core/src/py_async.rs:120-215"
  - "src/rs/vertebra-core/src/py_async.rs:235-396"
  - "src/rs/vertebra-core/src/py_async.rs:455-625"
  - "src/rs/vertebra-core/src/notify.rs:450-475"
  - "src/rs/vertebra-db/src/py_async.rs:1-35"
files:
  - src/rs/vertebra-core/src/py_async.rs
  - src/rs/vertebra-db/src/py_async.rs
tests:
  - src/rs/vertebra-core/src/py_async.rs
estimated_loc: 185
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: core-py-async
    resource: "repo:src/rs/vertebra-core/src/py_async.rs::CompletionDrainer"
    title: "Shared Rust-to-Python async completion bridge"
  - id: db-py-async
    resource: "repo:src/rs/vertebra-db/src/py_async.rs"
    title: "Database driver Tokio runtime re-exports"
tags:
  - async-bridge
  - pyo3
  - performance
---

# ch04:t06 — Core 2-Hop `spawn_blocking_completion` Helper and `CompletionDrainer` Trim

## Objective & Scope Boundary

Add shared 2-hop blocking completion helpers (`spawn_blocking_completion` and `spawn_blocking_completion_with_cancel`) in `vertebra-core/src/py_async.rs` and re-export them in `vertebra-db/src/py_async.rs`[^core-py-async][^db-py-async]. Both helpers preserve `TaskAwaitable` / `Bound<'py, TaskAwaitable>` return types, separate `(map_ok, map_err)` mappers, and active `OnCancel` protocol interruption wired through `CustomTaskCanceller` and `TaskAwaitable::on_unawaited_drop`. Trim three hot-path overheads from `CompletionDrainer` and `ensure_completion_ring`: the redundant upfront eventfd clear, the duplicate future cancellation check, and un-interned attribute string allocation. Do not modify SQLite, DuckDB, or Oracle callers in this task (`t07`–`t09` migrate each crate).

## Bounded Read Manifest

- `src/rs/vertebra-core/src/py_async.rs:120-215` — `CustomTaskCanceller`, `OutcomeProducer`, `CompletedTask`, and `runtime_handle`.
- `src/rs/vertebra-core/src/py_async.rs:235-396` — `CompletionDrainer::__call__`, `ensure_completion_ring`, and `TaskAwaitable` (`on_unawaited_drop`).
- `src/rs/vertebra-core/src/py_async.rs:455-625` — `spawn_rust_task_with_attr`, `spawn_rust_task_with_attr_and_cancel`, `catch_unwind` panic mapping, and completion push.
- `src/rs/vertebra-core/src/notify.rs:450-475` — `drain_into` showing that it already clears the notifier under lock.
- `src/rs/vertebra-db/src/py_async.rs:1-35` — re-exports of `vertebra_core::py_async` helpers.

## Symbol & Signature Contracts

1. **`CompletionDrainer::__call__` (`src/rs/vertebra-core/src/py_async.rs`)**:
   - Remove the upfront `self.ring.completion.clear_notifier()` call before `self.ring.completion.drain_into(&mut batch)` because `drain_into` already invokes `notifier.clear()` atomically under the completion queue lock (1 eventfd read per wakeup instead of 2).
   - Keep only the first `is_future_cancelled(py, fut)` check before calling `item.produce`; remove the redundant second `is_future_cancelled` check immediately before `set_result`/`set_exception` (both setters already discard `asyncio.InvalidStateError` if cancellation races during conversion).
2. **`ensure_completion_ring` (`src/rs/vertebra-core/src/py_async.rs`)**:
   - Look up and set the loop attribute using `PyString::intern(py, attr_name)` (`loop_obj.getattr(interned_name)` / `loop_obj.setattr(interned_name, ...)`) instead of allocating a fresh Python string per call.
3. **2-Hop Blocking Helpers (`src/rs/vertebra-core/src/py_async.rs`)**:
   - Add `spawn_blocking_completion` mirroring `spawn_rust_task_with_attr`:
     ```rust
     pub fn spawn_blocking_completion<F, T, E, M, EMap>(
         py: Python<'_>,
         work: F,
         map_ok: M,
         map_err: EMap,
         attr_name: &'static str,
     ) -> PyResult<TaskAwaitable>
     where
         F: FnOnce() -> Result<T, E> + Send + 'static,
         T: Send + 'static,
         E: Send + 'static,
         M: FnOnce(Python<'_>, T) -> PyResult<Py<PyAny>> + Send + 'static,
         EMap: FnOnce(Python<'_>, E) -> PyErr + Send + 'static,
     ```
     Implementation: obtain `(loop_obj, py_fut, ring)` via `get_running_loop(py)?`, `create_future`, and `ensure_completion_ring(py, &loop_obj, attr_name)?`. Spawn one `runtime_handle().spawn_blocking(move || { ... })` job that runs `std::panic::catch_unwind(AssertUnwindSafe(work))`, maps `Ok(Ok(val))` via `map_ok`, `Ok(Err(err))` via `map_err`, and `Err(payload)` via `make_task_panic_err`, then pushes `CompletedTask { future: fut_for_cb, produce }` straight into `ring.completion` and calls `ring.signal_fallback()` when `should_signal` is true. Wire `TaskCanceller` and `TaskAwaitable::on_unawaited_drop` with `worker.abort_handle()` identically to `spawn_rust_task_with_attr`.
   - Add `spawn_blocking_completion_with_cancel` mirroring `spawn_rust_task_with_attr_and_cancel`:
     ```rust
     pub fn spawn_blocking_completion_with_cancel<'py, F, T, E, MapOk, MapErr, OnCancel>(
         py: Python<'py>,
         work: F,
         map_ok: MapOk,
         map_err: MapErr,
         on_cancel: OnCancel,
         attr_name: &'static str,
     ) -> PyResult<Bound<'py, TaskAwaitable>>
     where
         F: FnOnce() -> Result<T, E> + Send + 'static,
         T: Send + 'static,
         E: Send + 'static,
         MapOk: FnOnce(Python<'_>, T) -> PyResult<Py<PyAny>> + Send + 'static,
         MapErr: FnOnce(Python<'_>, E) -> PyErr + Send + 'static,
         OnCancel: FnOnce() + Send + 'static,
     ```
     Implementation: allocate `cancel_slot: Arc<Mutex<Option<BoxedCancelCallback>>>` and `cancelled_early: Arc<AtomicBool>`, attach `CustomTaskCanceller` via `py_fut.call_method1(intern!(py, "add_done_callback"), (canceller,))?`, and build `Bound::new(py, TaskAwaitable { future: py_fut.unbind(), awaited: AtomicBool::new(false), on_unawaited_drop: Arc::clone(&cancel_slot) })?`. Store `on_cancel` in `cancel_slot` (or run it immediately if `cancelled_early` is already set), then dispatch `runtime_handle().spawn_blocking(move || { ... })` under `catch_unwind(AssertUnwindSafe(work))` pushing the completion directly into `ring.completion` (2 hops: Python -> blocking pool -> completion ring -> event loop).
4. **Re-export (`src/rs/vertebra-db/src/py_async.rs`)**:
   - Re-export `spawn_blocking_completion` and `spawn_blocking_completion_with_cancel` alongside existing `spawn_rust_db_task_with_attr` / `spawn_rust_db_task_with_attr_and_cancel` re-exports.

## Edge Cases & Error Semantics

- **Panic inside `work`**: Caught via `catch_unwind(AssertUnwindSafe(work))` on the blocking thread and resolved on the Python future as `RuntimeError` via `make_task_panic_err`, never aborting the thread pool or leaving the Python future hanging forever.
- **Active protocol cancellation & unawaited drop**: When a caller cancels the Python future OR drops the `TaskAwaitable` without awaiting it, `CustomTaskCanceller` or `TaskAwaitable::drop` invokes `on_cancel` at most once (via `guard.take()`), interrupting blocking C calls (`sqlite3_interrupt`, DuckDB `interrupt_handle.interrupt()`).
- **Event loop cancelled before completion**: When the Python future is already cancelled when `CompletionDrainer` runs, `item.produce` is skipped and the result `T` or `E` drops cleanly without GIL errors.
- **Notifier wake ordering**: `drain_into` clears the notifier under the same mutex that `push` acquires before signaling. Any push arriving during draining either joins the current batch or writes a fresh eventfd signal after `drain_into` releases the mutex, preventing lost wakeups.
- **No running event loop**: `get_running_loop` / `ensure_completion_ring` continues returning the existing `RuntimeError` synchronously before spawning any blocking thread.

## Public-Seam Test Blueprint

- Add Rust unit tests in `src/rs/vertebra-core/src/py_async.rs` (compiled with workspace feature flags) covering:
  - `spawn_blocking_completion` resolving `Ok(value)` and `Err(err)` via `(map_ok, map_err)` on a real blocking thread and notifying `CompletionDrainer`.
  - Panic inside `work` mapped cleanly to a `RuntimeError` entry rather than hanging.
  - `spawn_blocking_completion_with_cancel` firing `on_cancel` once on Python future cancellation AND once on unawaited `TaskAwaitable` drop, and never firing on normal completion.
  - `drain_into` single-clear wakeup under back-to-back pushes (no missed notifications).

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-db --locked -q
```

## Acceptance Criteria

- [ ] `CompletionDrainer::__call__` performs one eventfd read (`drain_into`) and one `is_future_cancelled` check per item, and `ensure_completion_ring` interns `attr_name`.
- [ ] `spawn_blocking_completion` (`-> PyResult<TaskAwaitable>`) and `spawn_blocking_completion_with_cancel` (`-> PyResult<Bound<'py, TaskAwaitable>>` with `OnCancel`) execute in 2 hops with `(map_ok, map_err)`, `catch_unwind` panic mapping, and `on_unawaited_drop` wiring, and are re-exported from `vertebra-db`.
- [ ] `cargo test -p vertebra-core -p vertebra-db` passes cleanly.

## Notes & Discoveries

- `src/rs/vertebra-core/src/notify.rs:456-468` confirms `drain_into` clears the notifier while holding the ring lock, making the preceding `clear_notifier()` in `CompletionDrainer::__call__` redundant.
