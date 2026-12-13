---
type: Task
id: "ch04:t14"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "Waiter-guarded SHM CV wake, zero-copy JSON/bytes responses, ASCII paths, and drop Request.cached_headers"
description: "Guard ShmResponseGuard CV wakes on waiters > 0, reuse static zero-copy Bytes JSON headers and zero-copy large PyBytes bodies, use ASCII-fast wire_str on Request, and delete Request.cached_headers."
worksheet_format: full
status: stable
state: completed
priority: P0
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-py/src/transport.rs:30-95"
  - "src/rs/vertebra-py/src/transport.rs:474-550"
  - "src/rs/vertebra-py/src/transport.rs:1850-1920"
  - "src/rs/vertebra-py/src/asgi/finalize.rs:45-75"
  - "src/rs/vertebra-py/src/asgi/finalize.rs:310-448"
  - "src/rs/vertebra-py/src/asgi/protocol.rs:366-382"
  - "src/rs/vertebra-py/src/asgi/protocol.rs:498-700"
  - "src/rs/vertebra-py/src/wsgi/runner.rs:485-545"
  - "src/rs/vertebra-py/src/wsgi/runner.rs:665-680"
  - "src/rs/vertebra-py/src/wsgi/runner.rs:890-920"
  - "src/rs/vertebra-py/src/wsgi/runner.rs:988-1002"
  - "src/rs/vertebra-py/src/rsgi/http.rs:332-372"
  - "src/rs/vertebra-py/src/rsgi/http.rs:476-532"
  - "src/rs/vertebra-py/src/request.rs:95-155"
  - "src/rs/vertebra-py/src/request.rs:330-360"
  - "src/rs/vertebra-py/src/headers.rs:69-93"
files:
  - src/rs/vertebra-py/src/transport.rs
  - src/rs/vertebra-py/src/asgi/finalize.rs
  - src/rs/vertebra-py/src/asgi/protocol.rs
  - src/rs/vertebra-py/src/wsgi/runner.rs
  - src/rs/vertebra-py/src/rsgi/http.rs
  - src/rs/vertebra-py/src/request.rs
tests:
  - src/py/tests/unit/server/test_transport_and_request_fastpaths.py
estimated_loc: 250
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: e7d3d730
sources:
  - id: py-transport
    resource: "repo:src/rs/vertebra-py/src/transport.rs::ShmResponseGuard"
    title: "PyO3 shared-memory response guard and submission path"
  - id: asgi-finalize
    resource: "repo:src/rs/vertebra-py/src/asgi/finalize.rs::FlushedProtocolResponse"
    title: "Flushed response container and static JSON headers"
  - id: py-request
    resource: "repo:src/rs/vertebra-py/src/request.rs::Request"
    title: "PyO3 Request struct and accessors"
tags:
  - pyo3
  - zero-copy
  - performance
---

# ch04:t14 — Waiter-Guarded SHM CV Wake, Zero-Copy JSON/Bytes Responses, ASCII Paths, and Drop `Request.cached_headers`

## Objective & Scope Boundary

Land four PyO3 transport and `Request` hot-path improvements in `vertebra-py`: waiter-guarded condition-variable notifications on `ShmResponseGuard`, static zero-copy `Bytes` JSON headers, and zero-copy large (`>= 4096` byte) immutable `PyBytes` bodies[^py-transport][^asgi-finalize]. Also wire existing `crate::headers::wire_str` (`PyUnicode_New(len, 127)` ASCII fast path) into `Request::path` and `Request::query` and remove unused `Request.cached_headers: OnceLock<Headers>`[^py-request]. Do not add `TestResponseSink` or run `make dev-ext EXT=core` in this task (`ch04:t18` adds `TestResponseSink`, and `ch04:t22` runs the serialized `make dev-ext EXT=core` rebuild and executes `test_transport_and_request_fastpaths.py`).

## Bounded Read Manifest

- `src/rs/vertebra-py/src/transport.rs:30-95` — `ShmResponseGuard` mutex and `Condvar` acquire/release.
- `src/rs/vertebra-py/src/transport.rs:474-550` — `submit_batch_flushed` header/body forwarding (`headers_raw` and `PreparedRawBody::PyBytes` copy threshold).
- `src/rs/vertebra-py/src/transport.rs:1850-1920` — `submit_batch_flushed_preserves_owned_pointers_and_handles_variants` unit test constructing `FlushedProtocolResponse`.
- `src/rs/vertebra-py/src/asgi/finalize.rs:45-75` — `FlushedProtocolResponse` definition (`headers_raw` type).
- `src/rs/vertebra-py/src/asgi/finalize.rs:310-448` — `FlushedProtocolResponse` construction sites (`JSON_CONTENT_TYPE_COMPACT`, `ERROR_500_HEADERS_RAW`, `encode_headers_compact`).
- `src/rs/vertebra-py/src/asgi/protocol.rs:366-382` and `498-700` — 7 `FlushedProtocolResponse` sites (`std::mem::take(&mut st.headers_raw)`, `ERROR_500_HEADERS_RAW`, `ERROR_413_HEADERS_RAW`).
- `src/rs/vertebra-py/src/wsgi/runner.rs:485-545`, `665-680`, `890-920`, and `988-1002` — 7 `FlushedProtocolResponse` sites (`std::mem::take(&mut st.headers_raw)`, `ERROR_500_HEADERS_RAW`).
- `src/rs/vertebra-py/src/rsgi/http.rs:332-372` and `476-532` — 5 `FlushedProtocolResponse` sites (`headers_raw`, `std::mem::take(&mut st.headers_raw)`, `ERROR_500_HEADERS_RAW`).
- `src/rs/vertebra-py/src/request.rs:95-155` — `Request` struct fields (`cached_headers: OnceLock<Headers>`) and constructors.
- `src/rs/vertebra-py/src/request.rs:330-360` — `Request::path`, `Request::query`, and `headers` getter.
- `src/rs/vertebra-py/src/headers.rs:69-93` — existing `pub(crate) fn wire_str<'py>(py: Python<'py>, bytes: &[u8]) -> PyResult<Bound<'py, PyString>>` ASCII compact-string fast path.

## Symbol & Signature Contracts

1. **Waiter-guarded `ShmResponseGuard` (`transport.rs`)**:
   - Replace `Mutex<bool>` with `struct ShmLockState { locked: bool, waiters: usize }` inside `Mutex<ShmLockState>`.
   - On acquire: if `state.locked`, increment `state.waiters += 1`, loop `state = cvar.wait(state)` while `state.locked`, then decrement `state.waiters -= 1`; set `state.locked = true`.
   - On drop: lock mutex, set `state.locked = false`, read `let should_notify = state.waiters > 0;`, drop guard, and invoke `if should_notify { cvar.notify_one(); }` — eliminating uncontended futex syscalls on every response submit.
2. **Static zero-copy JSON and error headers (`asgi/finalize.rs`, `asgi/protocol.rs`, `wsgi/runner.rs`, `rsgi/http.rs`, `transport.rs`)**:
   - Change `FlushedProtocolResponse.headers_raw` (`src/rs/vertebra-py/src/asgi/finalize.rs:54`) from `Vec<u8>` to `bytes::Bytes`.
   - In `asgi/finalize.rs`, construct `headers_raw` via `Bytes::new()`, `Bytes::from(encode_headers_compact(&r.headers))`, `Bytes::from_static(JSON_CONTENT_TYPE_COMPACT)`, and `Bytes::from_static(ERROR_500_HEADERS_RAW)` — zero heap allocation per JSON or default error response.
   - In `src/rs/vertebra-py/src/transport.rs` (`submit_batch_flushed`, lines `492` and `509-513`), pass `item.headers_raw.as_ref()` to `send_shm_response_inline_or_detached`, move `item.headers_raw` directly into `BridgeResponse` without conversion, and update the four `FlushedProtocolResponse` literals in `submit_batch_flushed_preserves_owned_pointers_and_handles_variants` (`src/rs/vertebra-py/src/transport.rs:1876-1906`) to `Bytes::from(headers_vec)` / `Bytes::new()`.
   - Update all 19 `FlushedProtocolResponse` construction sites across the three protocol modules (importing `bytes::Bytes`):
     - `src/rs/vertebra-py/src/asgi/protocol.rs`: line `375` (`Bytes::from(std::mem::take(&mut st.headers_raw))`), lines `504`, `572`, `613`, `691` (`Bytes::from_static(ERROR_500_HEADERS_RAW)`), and lines `563`, `682` (`Bytes::from_static(ERROR_413_HEADERS_RAW)`).
     - `src/rs/vertebra-py/src/wsgi/runner.rs`: lines `490`, `505`, `533`, `669`, `896`, `910` (`Bytes::from(std::mem::take(&mut st.headers_raw))`), and line `993` (`Bytes::from_static(ERROR_500_HEADERS_RAW)`).
     - `src/rs/vertebra-py/src/rsgi/http.rs`: line `350` (`Bytes::from(headers_raw)`), line `365` (`Bytes::from(std::mem::take(&mut st.headers_raw))`), and lines `481`, `511`, `524` (`Bytes::from_static(ERROR_500_HEADERS_RAW)`).
3. **Zero-copy large immutable `PyBytes` body (`transport.rs`, `asgi/finalize.rs`)**:
   - Define `pub(crate) const ZERO_COPY_BYTES_THRESHOLD: usize = 4096;`.
   - Add `pub(crate) fn extract_pybytes_into_bytes(obj: &Bound<'_, PyBytes>) -> Bytes`: if `obj.len() >= ZERO_COPY_BYTES_THRESHOLD`, extract via `pyo3::pybacked::PyBackedBytes::from(obj.clone())` (matching `pyo3 0.30.1`'s `From<Bound<'_, PyBytes>>` impl, NOT `.unbind()`) wrapped with `Bytes::from_owner(...)` (zero memcpy; Python bytes refcount is released automatically when Rust finishes transmitting the response). Below `4096` bytes, keep `Bytes::copy_from_slice(obj.as_bytes())` to avoid Python refcount/GIL touch on drop for tiny bodies.
   - In `src/rs/vertebra-py/src/transport.rs:523` (`PreparedRawBody::PyBytes(py_b)`), call `extract_pybytes_into_bytes(py_b.bind(py))`.
4. **ASCII compact-string path/query & drop `Request.cached_headers` (`request.rs`)**:
   - Delete the unused `cached_headers: OnceLock<Headers>` field from `Request` (shrinking `Request` struct footprint and eliminating `OnceLock` drop checks per request) and confirm no public or stubbed `cached_headers` attribute exists in `_vertebra.pyi`.
   - Do NOT define a duplicate `wire_str` in `request.rs`. Update `Request::path` and `Request::query` (`src/rs/vertebra-py/src/request.rs:334-348`) to call existing `crate::headers::wire_str(py, path.as_bytes())` and `self.batch.query(self.index).map(|q| crate::headers::wire_str(py, q.as_bytes())).transpose()`, returning `PyResult<Bound<'py, PyString>>` and `PyResult<Option<Bound<'py, PyString>>>` so ASCII URLs copy straight into `PyUnicode_New(len, 127)`.

## Edge Cases & Error Semantics

- **Contended `ShmResponseGuard` under multiple worker threads**: Because `waiters` is incremented/decremented strictly while holding the `ShmLockState` mutex and checked before releasing it, a concurrent waiter can never miss a `notify_one()`.
- **Large `PyBytes` drop without GIL (including 3.14t/3.15t)**: `pyo3::pybacked::PyBackedBytes` safely handles dropping its `Py<PyBytes>` across threads (attaching to Python only when the last `Bytes` clone drops). Keep small payloads (`< 4096` bytes) copied so hot small JSON/plaintext responses never re-acquire Python state on I/O thread drop.
- **Mutable `bytearray` or `memoryview`**: Only exact `PyBytes` (immutable) takes the `Bytes::from_owner(PyBackedBytes)` path; mutable buffers always copy so caller mutations cannot corrupt in-flight frames.
- **Non-ASCII URL paths and queries**: `crate::headers::wire_str` falls back to UTF-8 decoding when `!bytes.is_ascii()`.

## Public-Seam Test Blueprint

- Add Rust unit tests in `src/rs/vertebra-py/src/transport.rs` and `src/rs/vertebra-py/src/asgi/finalize.rs` verifying:
  - Multi-threaded `ShmResponseGuard` contention (8 threads x 500 acquires) with zero deadlocks and uncontended fast path (`waiters == 0`).
  - `JSON_CONTENT_TYPE_COMPACT` decodes via `iter_raw_headers` to `[("content-type", "application/json")]`.
- Create `src/py/tests/unit/server/test_transport_and_request_fastpaths.py` (executed against rebuilt `_vertebra` at `ch04:t22`) verifying:
  - Large (`>= 4096` bytes) immutable `bytes` responses transmit intact without corruption; small (`< 4096`) `bytes` and mutable `bytearray` responses transmit intact even if the `bytearray` is mutated immediately after submission.
  - `Request.path` and `Request.query` handle ASCII and UTF-8 paths cleanly, and `Request` has no stale `cached_headers` attribute while `Request.headers` behaves identically.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py --locked -q
uv run --no-sync ruff check src/py/tests/unit/server/test_transport_and_request_fastpaths.py
```

## Acceptance Criteria

- [ ] `ShmResponseGuard` wakes `Condvar` only when `waiters > 0`.
- [ ] `FlushedProtocolResponse.headers_raw` uses `bytes::Bytes` across `asgi/finalize.rs`, `asgi/protocol.rs`, `wsgi/runner.rs`, `rsgi/http.rs`, and `transport.rs` (reusing `Bytes::from_static` for JSON, 413, and 500 headers), and immutable `PyBytes >= 4096` wraps zero-copy via `PyBackedBytes::from(obj.clone())`.
- [ ] `Request.cached_headers` is deleted and `Request::path`/`query` call existing `crate::headers::wire_str(py, ...)`.
- [ ] `cargo test -p vertebra-py` and Ruff pass cleanly (`make dev-ext EXT=core`, `mypy.stubtest vertebra._vertebra`, and `test_transport_and_request_fastpaths.py` execute at the serialized `ch04:t22` rebuild checkpoint).

## Notes & Discoveries

- Verified against `pyo3 = "0.30.1"`: `PyBackedBytes` implements `From<Bound<'_, PyBytes>>`, so `extract_pybytes_into_bytes` passes `obj.clone()` directly rather than `.unbind()`.
- `src/rs/vertebra-py/src/headers.rs:73-92` already provides `pub(crate) fn wire_str(py, bytes)` using `PyUnicode_New(len, 127)` for ASCII strings.
