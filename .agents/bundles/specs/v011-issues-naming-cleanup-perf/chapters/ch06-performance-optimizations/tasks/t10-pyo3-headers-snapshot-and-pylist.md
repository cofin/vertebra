---
type: Task
id: "ch06-performance-optimizations:t10"
chapter_id: ch06-performance-optimizations
title: "Back Headers with zero-copy snapshot views, Option lookups, and direct PyList_New"
description: "Eliminate Bytes.copy_from_slice in Request.get_headers and RsgiScope.headers using snapshot-backed Headers, eliminate PyKeyError allocations in Headers.get, use wire_str for ASCII, and populate lists via PyList_New."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-py/src/headers.rs:13-75"
  - "src/rs/vertebra-py/src/headers.rs:349-540"
  - "src/rs/vertebra-py/src/request.rs:135-148"
  - "src/rs/vertebra-py/src/rsgi/scope.rs:312-322"
  - "src/py/vertebra/_vertebra.pyi:343-364"
  - "src/py/tests/unit/ffi/test_request_response_extensions.py:1-120"
files:
  - src/rs/vertebra-py/src/headers.rs
  - src/rs/vertebra-py/src/request.rs
  - src/rs/vertebra-py/src/rsgi/scope.rs
tests:
  - src/py/tests/unit/ffi/test_request_response_extensions.py
estimated_loc: 170
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-py-headers
    resource: src/rs/vertebra-py/src/headers.rs
    title: "PyO3 lazy Headers proxy and ASGI header decoder"
  - id: src-py-request
    resource: src/rs/vertebra-py/src/request.rs
    title: "PyO3 Request proxy and cached headers"
  - id: src-py-rsgi-scope
    resource: src/rs/vertebra-py/src/rsgi/scope.rs
    title: "PyO3 RsgiScope header accessor"
  - id: src-vertebra-pyi
    resource: src/py/vertebra/_vertebra.pyi
    title: "Core native extension typing stub"
tags:
  - performance
  - pyo3
  - headers
  - rust
completed_at: 2026-12-10T00:47:50Z
blocked_reason: null
---

# Task t10: Back `Headers` with Zero-Copy Snapshot Views, `Option` Lookups, and Direct `PyList_New`

## Objective & Scope Boundary

Eliminate per-request header byte copying, miss-path `PyKeyError` allocations, intermediate `String` decoding, and intermediate Rust `Vec` list buffers (`perf-03`, `REQ-18`) across `src/rs/vertebra-py/src/headers.rs` [^src-py-headers], `src/rs/vertebra-py/src/request.rs` [^src-py-request], and `src/rs/vertebra-py/src/rsgi/scope.rs` [^src-py-rsgi-scope]. Keep all Python method signatures in `src/py/vertebra/_vertebra.pyi` [^src-vertebra-pyi] unchanged.

## Bounded Read Manifest

- `src/rs/vertebra-py/src/headers.rs:13-75`: Inspect `intern_or_alloc_header_key`, `interned_header_name`, and `wire_str`.
- `src/rs/vertebra-py/src/headers.rs:349-540`: Inspect `decode_asgi_headers`, `Headers`, and `HeadersIterator`.
- `src/rs/vertebra-py/src/request.rs:135-148`: Inspect `Request.get_headers` calling `Bytes.copy_from_slice`.
- `src/rs/vertebra-py/src/rsgi/scope.rs:312-322`: Inspect `RsgiScope.headers` calling `Bytes.copy_from_slice`.
- `src/py/vertebra/_vertebra.pyi:343-364`: Inspect `Headers` and `HeadersIterator` stub contracts.
- `src/py/tests/unit/ffi/test_request_response_extensions.py:1-120`: Inspect `Request` and `Headers` unit tests.

## Symbol & Signature Contracts

Update `src/rs/vertebra-py/src/headers.rs` [^src-py-headers]:

- Define internal backing enum:
  - `#[derive(Clone)] pub(crate) enum HeadersBacking { Owned(Bytes), Snapshot { batch: Arc<BatchSnapshot>, index: usize } }`
  - `impl HeadersBacking` with `#[inline] pub(crate) fn as_slice(&self) -> &[u8]` returning `raw.as_ref()` for `Owned` and `batch.headers_raw(*index)` for `Snapshot`.
- Update `Headers` to store `backing: HeadersBacking` and expose:
  - `pub fn new(raw: Bytes) -> Self` (wrapping `HeadersBacking.Owned(raw)`).
  - `pub fn from_snapshot(batch: Arc<BatchSnapshot>, index: usize) -> Self` (wrapping `HeadersBacking.Snapshot { batch, index }` with zero byte copy).
  - `#[inline] pub fn as_slice(&self) -> &[u8]` returning `self.backing.as_slice()`.
  - Private `#[inline] fn find_raw(&self, key: &str) -> Option<&[u8]>` scanning `iter_raw_headers(self.as_slice())` case-insensitively without constructing any Python objects or exceptions.
- Update `Headers` `#[pymethods]`:
  - `__getitem__`: call `self.find_raw(key)` and convert via `wire_str(py, val)` on `Some`, raising `PyKeyError` only on `None`.
  - `get`: call `self.find_raw(key)` and return `Ok(wire_str(py, val)?.into_any().unbind())` on `Some` or `Ok(default.unwrap_or_else(|| py.None()))` on `None` (zero `PyKeyError` allocation on miss).
  - `get_all`: return `PyResult<Bound<'py, PyList>>` populated with `wire_str` (matching `list[str]` in `_vertebra.pyi` and avoiding Rust `String` heap copies).
  - Update `intern_or_alloc_header_key` to return `PyResult<Bound<'py, PyString>>`, using `wire_str(py, name)` when already lowercase and lowercasing names `<= 32` bytes into a stack `[u8; 32]` buffer before `interned_header_name` / `wire_str`.
  - Add private helper `fn build_pylist_exact<'py, F>(py: Python<'py>, len: usize, mut populate: F) -> PyResult<Bound<'py, PyList>>` calling `PyList_New(len)` through `pyo3.ffi`, checking `Bound.from_owned_ptr_or_err`, and writing each owned item via `PyList_SET_ITEM(list_ptr, idx, item.into_ptr())` with an explicit `// SAFETY:` block.
  - Use `iter_raw_headers(data).count()` + `build_pylist_exact` in `decode_asgi_headers`, `Headers.keys`, `Headers.values`, and `Headers.items` (using `wire_str(py, value)` for values instead of `String.from_utf8_lossy` + `PyString.new`).
- Update `HeadersIterator` to store `backing: HeadersBacking` and `pos: usize`, returning `PyResult<Option<Bound<'py, PyString>>>` via `intern_or_alloc_header_key(py, name)` so iterating headers avoids allocating intermediate Rust `String`s and reuses interned names.

Update `src/rs/vertebra-py/src/request.rs` [^src-py-request] and `src/rs/vertebra-py/src/rsgi/scope.rs` [^src-py-rsgi-scope]:

- In `Request.get_headers(&self) -> Headers` (lines 139-146), replace `Headers.new(Bytes.copy_from_slice(raw))` with `Headers.from_snapshot(Arc.clone(&self.batch), self.index)`.
- In `RsgiScope.headers` (lines 313-320), replace `Headers.new(Bytes.copy_from_slice(raw))` with `Headers.from_snapshot(Arc.clone(&self.batch), self.index)`.

## Edge Cases & Error Semantics

- **Error unwinding mid-`build_pylist_exact`**: `PyList_New(len)` zero-initializes all `ob_item` pointers; if `populate` returns `Err` at index `k`, dropping the `Bound<PyList>` safely decrefs elements `0..k` and skips NULL pointers `k..len` without leaking or crashing.
- **Non-ASCII / invalid UTF-8 header values**: `wire_str` checks `bytes.is_ascii()` first and falls back to `PyString.new(py, &String.from_utf8_lossy(bytes))` for non-ASCII bytes, preserving exact replacement-character semantics.
- **Mixed-case header names > 32 bytes**: `intern_or_alloc_header_key` falls back to `name.to_ascii_lowercase()` for names longer than 32 bytes and still checks `interned_header_name` before allocating.
- **Snapshot lifetime**: Holding `Headers` after `Request` is garbage-collected keeps the underlying `Arc<BatchSnapshot>` alive until `Headers` and all `HeadersIterator`s drop.

## Public-Seam Test Blueprint

Update `src/py/tests/unit/ffi/test_request_response_extensions.py`:

- Test `Request.headers` lookup hits and misses via `get(key)`, `get(key, "fallback")`, `__getitem__` (raising `KeyError`), `keys()`, `values()`, `items()`, `asgi_items()`, `as_dict()`, `get_all()`, and `list(headers)`.
- Verify a `Headers` reference retained after deleting its parent `Request` continues reading all header names and values cleanly across both ASCII and non-ASCII values, including mixed-case header names longer than 32 bytes.
- Verify `RsgiScope.headers` returns identical values and survives parent scope drop.

## Verification

Rebuild the core extension, run Rust and Python unit tests, run stubtest, and run the headers microbenchmark:

```bash
make dev-ext EXT=core
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py --lib headers -q
uv run --no-sync pytest src/py/tests/unit/ffi/test_request_response_extensions.py -q --tb=short
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync python -c "from tools.benchmarks.micro import benchmark_request_headers_materialization; print(benchmark_request_headers_materialization(iterations=500))"
```

## Acceptance Criteria

- [ ] `Request.get_headers` and `RsgiScope.headers` borrow snapshot bytes via `HeadersBacking.Snapshot` with zero `Bytes.copy_from_slice`.
- [ ] `Headers.get` returns `default` on miss with zero `PyKeyError` allocation.
- [ ] `decode_asgi_headers`, `keys`, `values`, and `items` build Python lists directly via `PyList_New` + `PyList_SET_ITEM` without intermediate Rust `Vec` buffers.
- [ ] `mypy.stubtest vertebra._vertebra`, Rust unit tests, and Python FFI tests pass cleanly.

## Notes & Discoveries

- `BatchSnapshot.headers_raw` works uniformly across `Slab`, `InProcess`, and `ShmSlot` backings without modifying `vertebra-core`.

[^src-py-headers]: `src/rs/vertebra-py/src/headers.rs` — PyO3 lazy Headers proxy and ASGI header decoder.
[^src-py-request]: `src/rs/vertebra-py/src/request.rs` — PyO3 Request proxy and cached headers.
[^src-py-rsgi-scope]: `src/rs/vertebra-py/src/rsgi/scope.rs` — PyO3 RsgiScope header accessor.
[^src-vertebra-pyi]: `src/py/vertebra/_vertebra.pyi` — Core native extension typing stub.
