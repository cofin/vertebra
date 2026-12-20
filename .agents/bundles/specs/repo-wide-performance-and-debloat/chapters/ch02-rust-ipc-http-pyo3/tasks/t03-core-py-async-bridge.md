---
type: Task
id: "ch02:t03"
chapter_id: ch02-rust-ipc-http-pyo3
title: "Collapse py_async.rs allocations, fix off-thread Drop, and close CompletionRing FDs"
description: "Unify TaskAwaitable and TaskCanceller onto a single CancelState allocation, make TaskAwaitable::drop thread-safe across Tokio and 3.14t threads, and unregister CompletionRing FDs on asyncio loop close."
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/repo-wide-performance-and-debloat/chapters/ch02-rust-ipc-http-pyo3/spec.md
  - src/rs/vertebra-core/Cargo.toml
  - src/rs/vertebra-core/src/py_async.rs
  - src/rs/vertebra-db/build.rs
files:
  - src/rs/vertebra-core/Cargo.toml
  - src/rs/vertebra-core/build.rs
  - src/rs/vertebra-core/src/py_async.rs
tests:
  - src/rs/vertebra-core/src/py_async.rs
estimated_loc: 260
plan_revision: 3
plan_commit: f9db7db3
commit: 92aab77e
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch-spec
    resource: ../spec.md
    title: "Chapter 02 specification and R2.3 async FFI bridge requirements"
  - id: rs-py-async
    resource: repo:src/rs/vertebra-core/src/py_async.rs
    title: "PyO3 Tokio completion bridge, TaskAwaitable::drop, and ensure_completion_ring"
tags:
  - performance
  - rust
  - pyo3
  - async
  - free-threaded
---

# Task ch02:t03 — Collapse py_async.rs allocations, fix off-thread Drop, and close CompletionRing FDs

## Objective & Scope Boundary

Cut per-operation heap allocations in `vertebra-core/src/py_async.rs`, make unawaited `TaskAwaitable::drop` safe from non-event-loop threads (Tokio workers and `3.14t` threads), and prevent `CompletionRing` file descriptor leaks when `asyncio` loops close[^ch-spec].

Changes cover `src/rs/vertebra-core/src/py_async.rs` (including its `#[cfg(test)]` suite) plus `src/rs/vertebra-core/Cargo.toml` and `src/rs/vertebra-core/build.rs` so standalone PyO3 unit tests link reliably against `libpython` on macOS. All public `spawn_*`, `ready_ok`, `ready_err`, `block_on_runtime`, `TaskAwaitable`, and `ReadyAwaitable` signatures stay unchanged.

## Bounded Read Manifest

- `../spec.md` — R2.3 requirements and free-threaded safety invariants[^ch-spec].
- `src/rs/vertebra-core/Cargo.toml`, `src/rs/vertebra-db/build.rs` — Existing `pyo3` feature flag and workspace `pyo3-build-config` + `-Wl,-rpath` linking pattern.
- `src/rs/vertebra-core/src/py_async.rs` — Inspect `TaskCanceller`, `CustomTaskCanceller`, `CompletionRing`, `ensure_completion_ring`, `TaskAwaitable::drop`, and `PendingCompletion::{spawn_abortable, with_cancel, finish}`[^rs-py-async].

## Contracts & Edge Cases

- **macOS standalone PyO3 test linking (`src/rs/vertebra-core/Cargo.toml`, `src/rs/vertebra-core/build.rs`)**: Add `[build-dependencies] pyo3-build-config = { workspace = true }` and `[dev-dependencies] pyo3 = { workspace = true, features = ["auto-initialize"] }` to `src/rs/vertebra-core/Cargo.toml`, plus `src/rs/vertebra-core/build.rs` mirroring `src/rs/vertebra-db/build.rs` (`pyo3_build_config::use_pyo3_cfgs()` and `-Wl,-rpath,{lib_dir}` when `CARGO_FEATURE_PYO3` is set), or execute via `Makefile`'s `rust_test_env` / crate-linked test harness so `cargo test -p vertebra-core --features pyo3 --lib -- py_async` links and runs cleanly on macOS.

- **Single `CancelState` allocation**: Replace the separate `TaskCanceller`, `CustomTaskCanceller`, `Arc<AtomicBool>`, `Arc<Mutex<Option<BoxedCancelCallback>>>`, and boxed `move || abort_for_drop.abort()` closure with one shared `Arc<CancelState>` holding `awaited: AtomicBool`, `cancelled: AtomicBool`, and `action: Mutex<Option<CancelAction>>` where `enum CancelAction { Abort(AbortHandle), Custom(BoxedCancelCallback) }`[^rs-py-async]. Both the `#[pyclass]` done-callback and `TaskAwaitable` hold an `Arc<CancelState>` clone, collapsing the per-op cancel machinery to a single `Arc` and zero `Box<dyn FnOnce>` on the abortable path.
- **Thread-safe `TaskAwaitable::drop`**: Store `loop_thread: std::thread::ThreadId` (captured on the Python event-loop thread inside `PendingCompletion::new`) on `TaskAwaitable`. When `Drop` fires with `!awaited`:
  - Trigger `CancelState` action immediately (pure Rust `AbortHandle::abort()` or `BoxedCancelCallback`, no GIL required).
  - Inside `Python::try_attach`, if `std::thread::current().id() == self.loop_thread`, cancel the `asyncio.Future` directly when `!fut.done()`.
  - If dropped on any other thread, fetch `loop_obj = fut.get_loop()`, check `!loop_obj.is_closed()`, and schedule `loop_obj.call_soon_threadsafe(fut.getattr("cancel"))`, swallowing closed-loop `RuntimeError` cleanly[^ch-spec][^rs-py-async].
- **Ring FD close hook**: In `ensure_completion_ring`, when registering `fd` via `loop_obj.add_reader(fd, drainer_py)`, track registration on `CompletionDrainer` and hook loop teardown so closing the loop calls `loop.remove_reader(fd)` and drops the `CompletionRing` `Notifier` FD (via wrapping `loop.close` once per loop or attaching a `weakref.finalize` / close-hook wrapper that preserves original `loop.close()` semantics and return value, plus clearing the loop attribute on close). Ensure repeated `asyncio.run(...)` calls do not accumulate open eventfds/pipes[^rs-py-async].
- **No `TaskPanicError` regression**: Preserve `CatchUnwindFuture` panic capture and `TaskPanicError` lookup behavior.

## Test Matrix

| Case | Verification Target | Assertion |
|---|---|---|
| Abortable & custom-cancel normal completion and Python `fut.cancel()` | `py_async.rs` tests | Resolves ok/err/panic on owning loop thread; Python cancellation triggers `AbortHandle` or `on_cancel` exactly once |
| Unawaited `TaskAwaitable` dropped on owning loop thread | `py_async.rs` tests | Underlying Rust task aborts and Python `Future` is cancelled without "Future exception was never retrieved" warning |
| Unawaited `TaskAwaitable` dropped on a separate OS thread | `py_async.rs` tests | Schedules `call_soon_threadsafe(fut.cancel)` safely with zero crash or race; closed-loop drop exits cleanly |
| Repeated `asyncio.run()` loop creation and close | `py_async.rs` tests | Open FD count stays bounded across 50 sequential `asyncio.run` loops (`remove_reader` invoked and `Notifier` FD closed) |

## Verification

```bash
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core --features pyo3 --lib --tests -- -D warnings && \
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --features pyo3 --lib -- py_async --quiet
```

## Acceptance Criteria

- [ ] Abortable spawn path allocates one shared `CancelState` and zero `Box<dyn FnOnce>` wrappers.
- [ ] Off-thread `TaskAwaitable::drop` routes `Future.cancel` through `call_soon_threadsafe` and handles closed loops safely.
- [ ] Closing an event loop unregisters the `CompletionRing` reader FD and releases the `Notifier` without leaking descriptors across repeated `asyncio.run` cycles.
- [ ] Scoped `cargo clippy` and `cargo test --features pyo3 --lib -- py_async` exit 0.

[^ch-spec]: `../spec.md`
[^rs-py-async]: `src/rs/vertebra-core/src/py_async.rs`
