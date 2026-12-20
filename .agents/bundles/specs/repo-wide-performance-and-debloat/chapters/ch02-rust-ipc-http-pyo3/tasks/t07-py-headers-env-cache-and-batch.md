---
type: Task
id: "ch02:t07"
chapter_id: ch02-rust-ipc-http-pyo3
title: "Remove PATH_PARAM_NAMES Mutex, env lookups, SharedCache copy, and add ch04/ch07 PyO3 seams"
description: "Replace process-global PATH_PARAM_NAMES Mutex with a finalize-safe thread-local cache, add Headers::get_last and VectorBatchView zero-copy float32 buffer ingestion, cache VERTEBRA_TRANSPORT_MODE via AtomicU8, avoid Vec copy and GIL bounce on SharedCache inline hits, and expose RequestBatch::has_reserved()."
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch02:t01"
  - "ch02:t02"
read_set:
  - .agents/bundles/specs/repo-wide-performance-and-debloat/chapters/ch02-rust-ipc-http-pyo3/spec.md
  - src/rs/vertebra-py/src/headers.rs
  - src/rs/vertebra-py/src/transport/mod.rs
  - src/rs/vertebra-py/src/broker.rs
  - src/rs/vertebra-py/src/broker/cache.rs
  - src/rs/vertebra-py/src/discovery.rs
  - src/rs/vertebra-py/src/realtime.rs
  - src/rs/vertebra-py/src/request.rs
  - src/rs/vertebra-py/src/vector.rs
  - src/py/vertebra/_vertebra.pyi
files:
  - src/rs/vertebra-py/src/headers.rs
  - src/rs/vertebra-py/src/transport/mod.rs
  - src/rs/vertebra-py/src/broker.rs
  - src/rs/vertebra-py/src/broker/cache.rs
  - src/rs/vertebra-py/src/discovery.rs
  - src/rs/vertebra-py/src/realtime.rs
  - src/rs/vertebra-py/src/request.rs
  - src/rs/vertebra-py/src/vector.rs
  - src/py/vertebra/_vertebra.pyi
tests:
  - src/rs/vertebra-py/src/transport/tests.rs
  - src/py/tests/unit/server/test_pubsub_bridge.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
estimated_loc: 240
plan_revision: 3
plan_commit: f9db7db3
commit: 19a555c7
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
    title: "Chapter 02 specification and PyO3 shared contracts"
  - id: rs-py-headers
    resource: repo:src/rs/vertebra-py/src/headers.rs
    title: "Process-global PATH_PARAM_NAMES Mutex"
  - id: rs-py-transport
    resource: repo:src/rs/vertebra-py/src/transport/mod.rs
    title: "init_transport and SHM_TRANSPORT initialization"
  - id: rs-py-broker
    resource: repo:src/rs/vertebra-py/src/broker.rs
    title: "Per-call VERTEBRA_TRANSPORT_MODE env lookup in pubsub_publish_bytes"
  - id: rs-py-cache
    resource: repo:src/rs/vertebra-py/src/broker/cache.rs
    title: "SharedCache::get GIL detach and Vec-to-PyBytes copy"
  - id: rs-py-request
    resource: repo:src/rs/vertebra-py/src/request.rs
    title: "RequestBatch PyO3 class"
  - id: rs-py-vector
    resource: repo:src/rs/vertebra-py/src/vector.rs::VectorBatchView
    title: "VectorBatchView::from_flat_f32 float32 buffer ingestion"
  - id: py-stub
    resource: repo:src/py/vertebra/_vertebra.pyi
    title: "Headers, VectorBatchView, and RequestBatch stub contracts for stubtest"
tags:
  - performance
  - rust
  - pyo3
  - free-threaded
  - cache
---

# Task ch02:t07 — Remove PATH_PARAM_NAMES Mutex, env lookups, SharedCache copy, and add ch04/ch07 PyO3 seams

## Objective & Scope Boundary

Remove global lock contention on parameterized routes in `src/rs/vertebra-py/src/headers.rs`, add `Headers::get_last` (for `ch04:t01`) and zero-copy float32 buffer ingestion on `VectorBatchView` (for `ch07:t11`), eliminate per-call `std::env::var` libc lock acquisitions across `broker.rs`/`discovery.rs`/`realtime.rs`, eliminate the `Vec<u8>` copy and GIL detach bounce on `SharedCache` inline hits, and expose `RequestBatch::has_reserved()` for `ch04` Python workers[^ch-spec].

Do not modify companion `.pyi` stubs or `pyproject.toml`. Only `src/py/vertebra/_vertebra.pyi` is updated to declare `RequestBatch.has_reserved`, `Headers.get_last`, and `VectorBatchView.from_flat_f32` / `from_f32_bytes`.

## Bounded Read Manifest

- `../spec.md` — Shared contracts for `RequestBatch::has_reserved`, `Headers::get_last`, `VectorBatchView` float32 buffer ingestion, `SharedCache::get_with`, and `transport_mode_is_shm`[^ch-spec].
- `src/rs/vertebra-py/src/headers.rs` — Inspect `PATH_PARAM_NAMES`, `path_param_name`, and `Headers::{get, get_all}`[^rs-py-headers].
- `src/rs/vertebra-py/src/vector.rs` — Inspect `VectorBatchView::from_flat_f32`[^rs-py-vector].
- `src/rs/vertebra-py/src/transport/mod.rs` — Inspect `SHM_TRANSPORT` and `init_transport`[^rs-py-transport].
- `src/rs/vertebra-py/src/broker.rs` (`pubsub_publish_bytes`), `src/rs/vertebra-py/src/discovery.rs`, and `src/rs/vertebra-py/src/realtime.rs` — Inspect `std::env::var("VERTEBRA_TRANSPORT_MODE")` call sites[^rs-py-broker].
- `src/rs/vertebra-py/src/broker/cache.rs` — Inspect `SharedCache::get` and `SharedCache::has_key`[^rs-py-cache].
- `src/rs/vertebra-py/src/request.rs` (`RequestBatch`) and `src/py/vertebra/_vertebra.pyi` (`Headers`, `RequestBatch`, `VectorBatchView`)[^rs-py-request][^py-stub].

## Contracts & Edge Cases

- **Lock-free `PATH_PARAM_NAMES` (`src/rs/vertebra-py/src/headers.rs::path_param_name`)**: Replace `static PATH_PARAM_NAMES: Mutex<Vec<SharedName>>` with a `thread_local!` wrapper `struct TlsParamNames(RefCell<Vec<SharedName>>)` capped at `PATH_PARAM_NAME_LIMIT` (256). Implement `Drop for TlsParamNames` using `Python::try_attach(|_| drop(entries))` (forgetting entries safely if interpreter shutdown already completed) so free-threaded `3.14t`/`3.15t` worker threads incur zero cross-thread lock traffic and exit cleanly[^ch-spec][^rs-py-headers].
- **Allocation-free last-wins header lookup (`src/rs/vertebra-py/src/headers.rs::Headers::get_last`, `src/py/vertebra/_vertebra.pyi`)**: Add `#[pyo3(signature = (key))] pub fn get_last(&self, key: &str) -> Option<String>` (or returning `PyResult<Option<Bound<'py, PyString>>>` via `wire_str`) scanning raw headers case-insensitively and retaining the last matching value without allocating a `PyList` via `get_all()`. Declare `def get_last(self, /, key: str) -> str | None: ...` on `class Headers` in `src/py/vertebra/_vertebra.pyi` so `ch04:t01` preserves last-wins semantics zero-list-alloc[^ch-spec][^rs-py-headers][^py-stub].
- **Zero-copy float32 `VectorBatchView` ingestion (`src/rs/vertebra-py/src/vector.rs::VectorBatchView`, `src/py/vertebra/_vertebra.pyi`)**: Add a PEP 3118 `PyBuffer::<f32>::get` contiguous fast path to `VectorBatchView::from_flat_f32` (falling back to sequence extraction for non-buffer `Sequence[float]` callers) and/or expose `VectorBatchView::from_f32_bytes(data: &[u8], count: usize, dimensions: usize, normalize: bool = False, shm: bool = False)` validating `data.len() == count * dimensions * 4` and copying bytes directly into `VectorSlab` (supporting `normalize` and `shm` identically). Update `class VectorBatchView` in `src/py/vertebra/_vertebra.pyi` so `ch07:t11` achieves true zero-copy float32 cache-hit assembly[^ch-spec][^rs-py-vector][^py-stub].
- **Cached transport mode (`src/rs/vertebra-py/src/transport/mod.rs`, `broker.rs`, `discovery.rs`, `realtime.rs`)**: Add `static TRANSPORT_MODE: AtomicU8 = AtomicU8::new(0)` (`0 = Unset`, `1 = InProcess`, `2 = Shm`) updated by `init_transport` and checked by `pub(crate) fn transport_mode_is_shm() -> bool`. Fast-path returns `true` when `shm_transport_initialized()` or `TRANSPORT_MODE == 2`, `false` when `TRANSPORT_MODE == 1`, and reads `std::env::var_os("VERTEBRA_TRANSPORT_MODE").is_some_and(|v| v == "shm")` only when `TRANSPORT_MODE == 0` so unit tests using `monkeypatch.setenv` keep passing without calling `init_transport`[^ch-spec][^rs-py-transport][^rs-py-broker].
- **Zero-copy inline `SharedCache::get` (`src/rs/vertebra-py/src/broker/cache.rs::SharedCache`)**: Call `self.cache.try_get_inline_with(&key_bytes, |slice| PyBytes::new(py, slice).unbind())` directly without `py.detach` (inline lookup is ~150 ns lock-free). Only when `try_get_inline_with` returns `None` (overflow arena entry > 856 B) detach via `py.detach(|| self.cache.get(&key_bytes))` and construct `PyBytes::new(py, &b)`. Similarly avoid `py.detach` on `has_key`[^ch-spec][^rs-py-cache].
- **`RequestBatch::has_reserved()` (`src/rs/vertebra-py/src/request.rs::RequestBatch`, `src/py/vertebra/_vertebra.pyi`)**: Add `#[inline] pub fn has_reserved(&self) -> bool { self.snapshot.has_reserved() }` to `#[pymethods] impl RequestBatch` and add `def has_reserved(self, /) -> bool: ...` under `class RequestBatch` in `src/py/vertebra/_vertebra.pyi`[^rs-py-request][^py-stub].

## Test Matrix

| Case | Verification Target | Assertion |
|---|---|---|
| Multi-thread parameterized path dict creation on 3.14t/standard | `test_hotpath_dispatch_and_freethreaded.py` | Returns exact shared param keys across worker threads with zero lock contention or thread-exit crash |
| `Headers.get_last` case-insensitive last-wins & missing key | `test_hotpath_dispatch_and_freethreaded.py` | Duplicate headers return the final value matching `get_all(k)[-1]` without list allocation; missing key returns `None` |
| `VectorBatchView` PEP 3118 `PyBuffer<f32>` / `from_f32_bytes` | `test_hotpath_dispatch_and_freethreaded.py` | Contiguous `array('f')` / `memoryview` / raw little-endian bytes build exact `VectorBatchView` with `normalize` and `shm` flags; mismatched byte length raises `ValueError` |
| `pubsub_publish`, `discovery_publish`, `realtime_grant_put` with/without `init_transport` | `test_pubsub_bridge.py` & `transport/tests.rs` | `monkeypatch.setenv("VERTEBRA_TRANSPORT_MODE", "shm")` still works when `Unset`; `init_transport` pins mode with zero env lookups |
| `SharedCache.get` inline (`<= 856` B), arena (`> 856` B), miss, expired | `test_hotpath_dispatch_and_freethreaded.py` | Inline hit returns exact `bytes` without intermediate `Vec`; arena hit still detaches and returns exact payload |
| `RequestBatch.has_reserved()` & `_vertebra` stub parity | `transport/tests.rs` & stubtest | Returns `False` for user routes, `True` when any batch item carries a reserved handler ID; `mypy.stubtest vertebra._vertebra` exits 0 |

## Verification

```bash
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-py --lib --tests -- -D warnings && \
make dev-ext EXT=core && \
uv run --no-sync pytest src/py/tests/unit/server/test_pubsub_bridge.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py -q --tb=short && \
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
```

## Acceptance Criteria

- [ ] `PATH_PARAM_NAMES` no longer uses a process-global `Mutex` and safely drops cached `Py<PyString>` entries on thread exit.
- [ ] `Headers::get_last` and `VectorBatchView` PEP 3118 `PyBuffer<f32>` / `from_f32_bytes` are implemented in Rust, declared in `_vertebra.pyi`, and covered by unit tests.
- [ ] `broker.rs`, `discovery.rs`, and `realtime.rs` route through `transport_mode_is_shm()` with zero per-call `std::env::var` after `init_transport`.
- [ ] `SharedCache.get` serves inline hits via `try_get_inline_with` directly into `PyBytes::new` without `Vec<u8>` allocation or GIL bounce.
- [ ] `RequestBatch.has_reserved()` is implemented in Rust, declared in `_vertebra.pyi`, and verified by `stubtest`.
- [ ] Scoped `cargo clippy`, `make dev-ext EXT=core`, `pytest`, and `stubtest` exit 0.

[^ch-spec]: `../spec.md`
[^rs-py-headers]: `src/rs/vertebra-py/src/headers.rs`
[^rs-py-transport]: `src/rs/vertebra-py/src/transport/mod.rs`
[^rs-py-broker]: `src/rs/vertebra-py/src/broker.rs`
[^rs-py-cache]: `src/rs/vertebra-py/src/broker/cache.rs`
[^rs-py-request]: `src/rs/vertebra-py/src/request.rs`
[^rs-py-vector]: `src/rs/vertebra-py/src/vector.rs::VectorBatchView`
[^py-stub]: `src/py/vertebra/_vertebra.pyi`
