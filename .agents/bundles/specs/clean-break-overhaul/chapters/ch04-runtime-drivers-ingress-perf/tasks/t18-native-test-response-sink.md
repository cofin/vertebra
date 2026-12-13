---
type: Task
id: "ch04:t18"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "Native Rust TestResponseSink context manager for response capture"
description: "Add TestResponseSink PyO3 context manager in vertebra-py/src/transport.rs capturing native unary, batch, and stream response submissions without Python callback seams."
worksheet_format: full
status: stable
state: completed
priority: P0
verification_strategy: behavior_tdd
depends_on:
  - "ch04:t14"
read_set:
  - "src/rs/vertebra-py/src/transport.rs:1-120"
  - "src/rs/vertebra-py/src/transport.rs:360-615"
  - "src/rs/vertebra-py/src/transport.rs:830-865"
  - "src/rs/vertebra-py/src/transport.rs:1055-1210"
  - "src/rs/vertebra-py/src/lib.rs:1-140"
  - "src/py/vertebra/_vertebra.pyi:1-120"
files:
  - src/rs/vertebra-py/src/transport.rs
  - src/rs/vertebra-py/src/lib.rs
  - src/py/vertebra/_vertebra.pyi
tests:
  - src/py/tests/unit/server/test_native_test_response_sink.py
estimated_loc: 215
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: e7d3d730
sources:
  - id: py-transport
    resource: "repo:src/rs/vertebra-py/src/transport.rs::ShmResponseGuard"
    title: "PyO3 transport submission entry points"
  - id: py-lib
    resource: "repo:src/rs/vertebra-py/src/lib.rs"
    title: "PyO3 _vertebra module registration"
tags:
  - pyo3
  - transport
  - testing
---

# ch04:t18 — Native Rust `TestResponseSink` Context Manager for Response Capture

## Objective & Scope Boundary

Add a native Rust `TestResponseSink` context manager in `vertebra-py/src/transport.rs`, exported from `lib.rs` and typed in `_vertebra.pyi`[^py-transport][^py-lib]. Python tests capture responses from the real native submission pipeline (`submit_batch_raw`, `submit_stream_frame`, and internal `ResponseSubmitter` entry points `submit_raw_inner`, `submit_flushed`, `submit_batch_flushed`, and `submit_stream_frames_inner` used by `drive_native_batch`, `drive_rsgi_batch`, `wsgi/pool.rs`, `AsgiProtocol`, `RsgiHttpProtocol`, `WsgiStartResponse`, `sse.rs`, and `grpc.rs`) without `submit=` callback seams. Do not edit `_dispatch.py`, existing dispatch unit tests, or run `make dev-ext EXT=core` in this task (`ch04:t22` runs the serialized `make dev-ext EXT=core` rebuild and executes `test_native_test_response_sink.py`, and `ch04:t19` removes the `submit=` seam and migrates tests).

## Bounded Read Manifest

- `src/rs/vertebra-py/src/transport.rs:1-120` — transport state globals and response submission dispatch.
- `src/rs/vertebra-py/src/transport.rs:360-615` — `ResponseSubmitter` entry points (`submit_raw_inner`, `submit_flushed`, `submit_batch_flushed`, `submit_stream_frame_inner`, `submit_stream_frames_inner`).
- `src/rs/vertebra-py/src/transport.rs:830-865` — PyO3 `submit_stream_frame` delegating to `ResponseSubmitter::submit_stream_frame_inner`.
- `src/rs/vertebra-py/src/transport.rs:1055-1210` — PyO3 `submit_batch_raw` and `submit_batch_raw_shm`.
- `src/rs/vertebra-py/src/lib.rs:1-140` — `#[pymodule]` class and function registration.
- `src/py/vertebra/_vertebra.pyi:1-120` — `_vertebra` stub declarations.

## Symbol & Signature Contracts

1. **`CapturedRawResponse` and `CapturedStreamFrame` (`src/rs/vertebra-py/src/transport.rs`)**:
   - Store thread-safe captured records inside `Arc<Mutex<TestSinkBuffer>>`:
     - `responses: Vec<CapturedResponseRecord>` (`request_id: u64`, `status: u16`, `headers_raw: Bytes`, `body: Bytes`, `flags: u16`) convertible to native `Response` objects (`responses` property) or `(request_id, status, headers_list, body)` tuples (`raw_responses` property).
     - `stream_frames: Vec<CapturedStreamRecord>` (`request_id: u64`, `status: u16`, `flags: u16`, `headers_raw: Bytes`, `chunk: Bytes`) exposed via `stream_frames` property.
2. **`#[pyclass(name = "TestResponseSink", frozen, immutable_type)] pub struct TestResponseSink`**:
   - `#[new] fn new() -> Self`
   - `fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self>`: locks the active `Mutex<Vec<Arc<Mutex<TestSinkBuffer>>>>` stack, pushes `Arc::clone(&slf.buffer)`, and increments `TEST_SINK_DEPTH.fetch_add(1, Ordering::Release)` before releasing the stack lock so cross-thread visibility of the newly pushed sink satisfies `RT-04`.
   - `fn __exit__(&self, _exc_type: Option<&Bound<'_, PyAny>>, _exc_val: Option<&Bound<'_, PyAny>>, _exc_tb: Option<&Bound<'_, PyAny>>) -> bool`: locks the active stack, searches from the top via `stack.iter().rposition(|entry| Arc::ptr_eq(entry, &self.buffer))`, removes ONLY the matching sink entry and calls `TEST_SINK_DEPTH.fetch_sub(1, Ordering::Release)` when found (preventing stack corruption on out-of-order exits or duplicate `__exit__` calls), and returns `false` so exceptions propagate unchanged.
   - `#[getter] fn responses(&self, py: Python<'_>) -> PyResult<Vec<Py<Response>>>`: returns captured unary/batch responses as native `Response` objects preserving `request_id`, `status`, decoded headers, and `body`.
   - `#[getter] fn raw_responses(&self, py: Python<'_>) -> PyResult<Vec<(u64, u16, Vec<(String, String)>, Py<PyBytes>)>>`
   - `#[getter] fn stream_frames(&self, py: Python<'_>) -> PyResult<Vec<(u64, u16, u16, Vec<(String, String)>, Py<PyBytes>)>>`
   - `fn clear(&self)`: empties captured unary and stream records.
3. **Zero-overhead production hook in `transport.rs` (stable Rust + `RT-04`)**:
   - Guard sink interception at every unified native submit entry point: `submit_batch_raw`, `ResponseSubmitter::submit_raw_inner`, `ResponseSubmitter::submit_flushed`, `ResponseSubmitter::submit_batch_flushed`, and `ResponseSubmitter::submit_stream_frames_inner`.
   - PyO3 `submit_stream_frame` and `ResponseSubmitter::submit_stream_frame_inner` delegate to `submit_stream_frames_inner`. Intercepting `submit_stream_frames_inner` after flag/header validation and returning `Ok(StreamDelivery::Accepted)` captures all stream frames once with zero double-recording.
   - Use a plain branch paired with `Ordering::Acquire` and a `#[cold] #[inline(never)]` slow-path helper (never nightly-only `unlikely(...)` and never `Ordering::Relaxed` for cross-thread publication):
     ```rust
     if TEST_SINK_DEPTH.load(Ordering::Acquire) > 0 {
         return capture_to_active_sink(...);
     }
     ```
   - Inside `#[cold] #[inline(never)] fn capture_to_active_sink(...)`, lock the active sink stack and clone the top `Arc<Mutex<TestSinkBuffer>>` (falling back to normal submission if the stack raced to empty). Record the unary, batch, flushed, or stream frame records and return `Ok(())` (or `Ok(StreamDelivery::Accepted)` in `submit_stream_frames_inner`) without requiring an initialized SHM ring or `BatchBridge`.
4. **Module export & stubs (`lib.rs`, `_vertebra.pyi`)**:
   - Register `m.add_class::<transport::TestResponseSink>()?` in `lib.rs` and declare `class TestResponseSink` with exact typing (`__enter__ -> Self`, `__exit__ -> Literal[False]`, `responses: list[Response]`, `raw_responses: list[tuple[int, int, list[tuple[str, str]], bytes]]`, `stream_frames: list[tuple[int, int, int, list[tuple[str, str]], bytes]]`, `clear() -> None`) in `_vertebra.pyi`.

## Edge Cases & Error Semantics

- **Exception inside `with TestResponseSink() as sink:`**: `__exit__` always removes the matching sink by `Arc::ptr_eq` identity and decrements `TEST_SINK_DEPTH` with `Ordering::Release`, never leaking capture state into subsequent tests.
- **Nested & out-of-order `TestResponseSink` blocks**: Inner `with TestResponseSink()` captures to the inner sink; on inner exit, capture restores cleanly to the outer sink. Exiting an outer sink before an inner sink (or calling `__exit__` twice on the same sink) removes only the matching `Arc::ptr_eq` entry and never underflows `TEST_SINK_DEPTH`.
- **Cross-thread worker submission**: The active sink stack is process-scoped and published with `Release`/`Acquire` ordering on `TEST_SINK_DEPTH` (`RT-04`). Both async handlers on `EventLoopPool` threads and sync handlers on worker executor threads record into the active `TestResponseSink`.
- **Production hot path**: When no sink is active, `TEST_SINK_DEPTH.load(Ordering::Acquire) == 0` costs one predicted branch with the `#[cold]` capture path kept out-of-line and zero locks or allocations.

## Public-Seam Test Blueprint

- Add Rust unit tests in `src/rs/vertebra-py/src/transport.rs` verifying `ResponseSubmitter::submit_raw_inner`, `ResponseSubmitter::submit_flushed`, `ResponseSubmitter::submit_batch_flushed`, and `ResponseSubmitter::submit_stream_frames_inner` capture into an active `TestResponseSink` without an initialized SHM ring or `BatchBridge`.
- Create `src/py/tests/unit/server/test_native_test_response_sink.py` (executed against rebuilt `_vertebra` at `ch04:t22`) testing:
  - Capturing `submit_batch_raw` responses as both `sink.responses` (`Response`) and `sink.raw_responses`.
  - Capturing `submit_stream_frame` chunks via `sink.stream_frames`.
  - Nested sinks isolating inner and outer captures, plus out-of-order and duplicate `__exit__` removing only the matching sink without corrupting remaining sinks.
  - Exception raised inside `with TestResponseSink()` cleans up the sink cleanly (`sink` no longer intercepts afterwards).
  - Cross-thread submission from a background `threading.Thread` synchronized with a barrier captured cleanly.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py --locked -q
uv run --no-sync ruff check src/py/vertebra/_vertebra.pyi src/py/tests/unit/server/test_native_test_response_sink.py
```

## Acceptance Criteria

- [ ] `TestResponseSink` captures native unary, batch, and stream submissions across threads, removes entries by `Arc::ptr_eq` identity in `__exit__`, and restores cleanly on exit or exception.
- [ ] Uninstrumented production submissions check `TEST_SINK_DEPTH.load(Ordering::Acquire) > 0` with a `#[cold] #[inline(never)]` capture slow-path helper (zero nightly `unlikely(...)` calls and `RT-04`-compliant `Acquire`/`Release` pairing).
- [ ] `cargo test -p vertebra-py` and Ruff pass cleanly (`make dev-ext EXT=core`, `mypy.stubtest vertebra._vertebra`, and `test_native_test_response_sink.py` run at the serialized `ch04:t22` rebuild checkpoint).

## Notes & Discoveries

- Built against `ch01`'s collapsed two-function submit surface (`submit_batch_raw`, `submit_stream_frame`) plus the real internal `ResponseSubmitter` entry points (`submit_raw_inner`, `submit_flushed`, `submit_batch_flushed`, and `submit_stream_frames_inner`) used by `drive_native_batch`, `drive_rsgi_batch`, `wsgi/pool.rs`, `AsgiProtocol`, `RsgiHttpProtocol`, `WsgiStartResponse`, `sse.rs`, and `grpc.rs`.

Expose a condition-based wait_for(count, timeout) for tests that dispatch to another thread. Release Python while waiting.
