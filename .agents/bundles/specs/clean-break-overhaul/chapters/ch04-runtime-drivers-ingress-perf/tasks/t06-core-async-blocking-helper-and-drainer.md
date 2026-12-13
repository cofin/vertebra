---
type: Task
id: "ch04:t06"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "Core 2-hop spawn_blocking_completion helper and CompletionDrainer trim"
description: "Add shared spawn_blocking_completion helpers in vertebra-core/src/py_async.rs (re-exported via vertebra-db), and trim CompletionDrainer to one eventfd read, one cancelled check, and an interned attr name."
worksheet_format: full
status: stable
state: completed
priority: P0
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-core/src/py_async.rs:60-215"
  - "src/rs/vertebra-core/src/py_async.rs:232-396"
  - "src/rs/vertebra-core/src/py_async.rs:455-625"
  - "src/rs/vertebra-core/src/py_async.rs:627-712"
  - "src/rs/vertebra-core/src/py_async.rs:763-900"
  - "src/rs/vertebra-core/src/notify.rs:450-470"
  - "src/rs/vertebra-db/src/py_async.rs::spawn_rust_db_task_with_attr"
files:
  - src/rs/vertebra-core/src/py_async.rs
  - src/rs/vertebra-db/src/py_async.rs
tests:
  - src/rs/vertebra-core/src/py_async.rs
estimated_loc: 185
plan_revision: 4
plan_commit: ea74084
state_revision: 1
claimed_by: null
claimed_at: null
commit: 39de7a87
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

Blocking driver work reaches Python in four thread hand-offs: `spawn_rust_task_with_attr` spawns an async Tokio task, which awaits `spawn_blocking`, which returns to the task, which pushes the completion[^core-py-async]. This task adds `spawn_blocking_completion` and `spawn_blocking_completion_with_cancel` to `src/rs/vertebra-core/src/py_async.rs`: each runs the work in one `spawn_blocking` job that pushes its own completion (two hand-offs), and both are re-exported from `src/rs/vertebra-db/src/py_async.rs`[^db-py-async]. Return types (`TaskAwaitable`, `Bound<'py, TaskAwaitable>`), the separate `map_ok` / `map_err` mappers, and `OnCancel` wiring through `CustomTaskCanceller` and `TaskAwaitable::on_unawaited_drop` match the existing helpers.

The task also removes three costs from `CompletionDrainer::__call__` and `ensure_completion_ring`: the upfront eventfd clear, the second cancellation check per item, and the un-interned attribute name.

Out of scope: SQLite, DuckDB, and Oracle callers (`ch04:t07`, `ch04:t08`, `ch04:t09`).

## Bounded Read Manifest

- `src/rs/vertebra-core/src/py_async.rs:60-215` — `make_task_panic_err`, `is_future_cancelled`, `TaskCanceller`, `BoxedCancelCallback`, `CustomTaskCanceller`, `OutcomeProducer`, `CompletedTask`, `runtime_handle`, `block_on_runtime`, `CompletionRing::signal_fallback`.
- `src/rs/vertebra-core/src/py_async.rs:232-396` — `CompletionDrainer::__call__` (upfront `clear_notifier()` at line 246; two `is_future_cancelled` checks at lines 256 and 260), `ensure_completion_ring` (`getattr(attr_name)` at line 291, two `setattr(attr_name, ...)` calls), and `TaskAwaitable` with `on_unawaited_drop`.
- `src/rs/vertebra-core/src/py_async.rs:455-625` — `spawn_rust_task_with_attr_and_future`, `spawn_rust_task_with_attr`, `spawn_rust_task_with_attr_and_cancel`: the `catch_unwind` panic mapping, completion push, and canceller wiring the new helpers copy.
- `src/rs/vertebra-core/src/py_async.rs:627-712` — `mod tests` header, its event-loop helpers, and `ok_and_err_resolution_work_across_event_loop`.
- `src/rs/vertebra-core/src/py_async.rs:763-900` — `unawaited_drop_aborts_spawned_task_and_cancels_future`, `in_flight_cancellation_aborts_spawned_tokio_task`, and the start of `cancel_callback_runs_without_aborting_cleanup` (patterns for the cancel tests).
- `src/rs/vertebra-core/src/notify.rs:450-470` — `AsyncCompletionQueue::drain_into`, which clears the notifier under the queue lock when the queue is empty.
- `src/rs/vertebra-db/src/py_async.rs::spawn_rust_db_task_with_attr` — the `pub use vertebra_core::py_async::{...}` block that this task extends.

## Symbol & Signature Contracts

1. **`CompletionDrainer::__call__` (`src/rs/vertebra-core/src/py_async.rs`)**:
   - Remove the upfront `self.ring.completion.clear_notifier()` call. `drain_into` clears the notifier under the completion queue lock when it finds the queue empty, so each wakeup performs one eventfd read.
   - Keep the `is_future_cancelled(py, fut)` check before `item.produce` and remove the second check after it. The `set_result` / `set_exception` calls already discard their result (`let _ = ...`), which covers a future cancelled while `produce` runs.
2. **`ensure_completion_ring` (`src/rs/vertebra-core/src/py_async.rs`)**:
   - Bind `let attr = PyString::intern(py, attr_name);` once at the top and use `&attr` in the `getattr` call and both `setattr` calls.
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

Add these tests to `mod tests` in `src/rs/vertebra-core/src/py_async.rs`, built on the same event-loop helpers as `ok_and_err_resolution_work_across_event_loop`:

- `blocking_completion_resolves_ok_and_err` — `spawn_blocking_completion` with `work` returning `Ok(41)` resolves the awaited future to `41` through `map_ok`; `work` returning `Err("boom")` raises the `PyErr` built by `map_err`. `work` records `std::thread::current().id()` and the test asserts it differs from the event-loop thread.
- `blocking_completion_panic_maps_to_task_panic_error` — `work` that panics resolves the future with the error from `make_task_panic_err`; the loop does not hang.
- `blocking_completion_cancel_callback_runs_once_on_future_cancel` — `spawn_blocking_completion_with_cancel` with `work` blocked on a channel; cancelling the Python future runs `on_cancel` exactly once (`AtomicUsize` counter), and releasing the channel afterwards leaves the count at one.
- `blocking_completion_cancel_callback_runs_once_on_unawaited_drop` — dropping the returned `TaskAwaitable` without awaiting runs `on_cancel` exactly once.
- `blocking_completion_cancel_callback_skipped_on_normal_completion` — a completed call leaves the counter at zero.
- `drainer_delivers_back_to_back_completions` — 64 `spawn_blocking_completion` calls issued in one loop iteration all resolve (no lost wakeup with the single notifier clear).
- `completion_ring_attr_is_shared_across_helpers` — one `spawn_rust_task_with_attr` call and one `spawn_blocking_completion` call with the same `attr_name` leave a single drainer attribute on the loop.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-db --locked -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-db --all-targets --locked -- -D warnings
```

## Acceptance Criteria

- [x] `CompletionDrainer::__call__` performs one eventfd read (`drain_into`) and one `is_future_cancelled` check per item, and `ensure_completion_ring` interns `attr_name`.
- [x] `spawn_blocking_completion` (`-> PyResult<TaskAwaitable>`) and `spawn_blocking_completion_with_cancel` (`-> PyResult<Bound<'py, TaskAwaitable>>` with `OnCancel`) execute in 2 hops with `(map_ok, map_err)`, `catch_unwind` panic mapping, and `on_unawaited_drop` wiring, and are re-exported from `vertebra-db`.
- [x] `cargo test -p vertebra-core -p vertebra-db` and Clippy pass.

## Notes & Discoveries

- `src/rs/vertebra-core/src/notify.rs:456-468` confirms `drain_into` clears the notifier while holding the ring lock, making the preceding `clear_notifier()` in `CompletionDrainer::__call__` redundant.
