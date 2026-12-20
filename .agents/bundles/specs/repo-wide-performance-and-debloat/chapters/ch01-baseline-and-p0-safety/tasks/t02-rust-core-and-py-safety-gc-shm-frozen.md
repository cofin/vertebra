---
type: Task
id: "ch01:t02"
chapter_id: ch01-baseline-and-p0-safety
title: "Fix vertebra-core and vertebra-py UB, GC leaks, ShmMutex, and frozen pyclasses"
description: "Serialize SPSC control-ring drains, use PEP 3118 PyBuffer in stable_hash64, fix VectorCache seqlock atomics and CacheLine aarch64 ABI, add 5 cyclic GC hooks, fix ShmMutex/spill/munmap, and freeze 10 vertebra-py pyclasses."
status: stable
state: completed
priority: P0
verification_strategy: regression_tdd
worksheet_format: compact
depends_on:
  - "ch01:t01"
read_set:
  - src/rs/vertebra-core/src/transport/ring_pair/control.rs
  - src/rs/vertebra-core/src/vector.rs
  - src/rs/vertebra-core/src/buffer.rs
  - src/rs/vertebra-core/src/layout.rs
  - src/rs/vertebra-py/src/transport/stream.rs
  - src/rs/vertebra-py/src/broker.rs
  - src/rs/vertebra-py/src/broker/attach.rs
  - src/rs/vertebra-py/src/broker/cache.rs
  - src/rs/vertebra-py/src/request.rs
  - src/rs/vertebra-py/src/asgi/scope.rs
  - src/rs/vertebra-py/src/asgi/protocol.rs
  - src/rs/vertebra-py/src/asgi/channel.rs
  - src/rs/vertebra-py/src/asgi/stepped.rs
  - src/rs/vertebra-py/src/wsgi/environ.rs
  - src/rs/vertebra-py/src/rsgi/http.rs
  - src/rs/vertebra-py/src/telemetry.rs
  - src/rs/vertebra-py/src/queue_ring.rs
  - src/rs/vertebra-py/src/queue_ring/storage.rs
files:
  - src/rs/vertebra-core/src/transport/ring_pair/control.rs
  - src/rs/vertebra-core/src/vector.rs
  - src/rs/vertebra-core/src/buffer.rs
  - src/rs/vertebra-core/src/layout.rs
  - src/rs/vertebra-py/src/transport/stream.rs
  - src/rs/vertebra-py/src/broker.rs
  - src/rs/vertebra-py/src/broker/attach.rs
  - src/rs/vertebra-py/src/broker/cache.rs
  - src/rs/vertebra-py/src/request.rs
  - src/rs/vertebra-py/src/asgi/scope.rs
  - src/rs/vertebra-py/src/asgi/protocol.rs
  - src/rs/vertebra-py/src/asgi/channel.rs
  - src/rs/vertebra-py/src/asgi/stepped.rs
  - src/rs/vertebra-py/src/wsgi/environ.rs
  - src/rs/vertebra-py/src/rsgi/http.rs
  - src/rs/vertebra-py/src/telemetry.rs
  - src/rs/vertebra-py/src/queue_ring.rs
  - src/rs/vertebra-py/src/queue_ring/storage.rs
tests:
  - src/rs/vertebra-core/src/transport/ring_pair/tests.rs
  - src/rs/vertebra-py/src/queue_ring/tests.rs
  - src/py/tests/unit/test_freethreaded_gil.py
  - src/py/tests/unit/server/test_asgi_scope_and_extensions.py
  - src/py/tests/unit/server/test_rsgi_protocol.py
  - src/py/tests/unit/telemetry/test_otel.py
estimated_loc: 460
plan_revision: 3
plan_commit: f9db7db3
commit: b7726817
last_verified_at: "2026-12-20T01:22:30Z"
last_verified_commit: b7726817
verification_evidence: "clippy core/py clean, cargo test core 296 passed + py queue_ring 8 passed, ruff check 4 Python test files clean"
claimed_by: null
claimed_at: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch01-spec
    resource: ../spec.md
    title: "Chapter 01 specification"
  - id: rs-control
    resource: repo:src/rs/vertebra-core/src/transport/ring_pair/control.rs
    title: "ClosedStreamRing and StreamCreditRing SPSC drains"
  - id: rs-stream
    resource: repo:src/rs/vertebra-py/src/transport/stream.rs
    title: "Worker control watcher and inline drain_ring_control_now"
  - id: rs-broker
    resource: repo:src/rs/vertebra-py/src/broker.rs::stable_hash64
    title: "PyByteArray unsafe slice in stable_hash64"
  - id: rs-vector
    resource: repo:src/rs/vertebra-core/src/vector.rs
    title: "VectorCache volatile seqlock reads and writes"
  - id: rs-buffer
    resource: repo:src/rs/vertebra-core/src/buffer.rs
    title: "Buffer CacheLine alignment mismatch on Linux aarch64"
  - id: rs-queue
    resource: repo:src/rs/vertebra-py/src/queue_ring.rs::SharedQueue
    title: "SharedQueue spill I/O under ShmMutex and non-frozen class"
  - id: rs-storage
    resource: repo:src/rs/vertebra-py/src/queue_ring/storage.rs::ShmMutex
    title: "ShmMutex lost-wake and munmap leak on RingLayout error"
  - id: rs-asgi-scope
    resource: repo:src/rs/vertebra-py/src/asgi/scope.rs::AsgiScope
    title: "AsgiScope missing cyclic GC traverse and clear"
  - id: rs-wsgi-env
    resource: repo:src/rs/vertebra-py/src/wsgi/environ.rs::WsgiEnviron
    title: "WsgiEnviron missing cyclic GC traverse and clear"
tags:
  - rust
  - pyo3
  - safety
  - gc
  - freethreaded
  - shm
---

# Fix vertebra-core and vertebra-py UB, GC leaks, ShmMutex, and frozen pyclasses

## Objective & Scope Boundary

Eliminate verified P0 undefined behavior, data races, cyclic GC leaks, futex lost-wakes, and free-threaded `3.14t`/`3.15t` borrow hazards across `vertebra-core` and `vertebra-py`[^ch01-spec]. Exclude `vertebra-core/src/shm.rs` and `vertebra-py/src/broker/lease.rs` (owned exclusively by `ch01:t04`). Do not apply hot-path throughput refactors reserved for `ch02`.

## Bounded Read Manifest

- `src/rs/vertebra-core/src/transport/ring_pair/control.rs`, `src/rs/vertebra-py/src/transport/stream.rs` — SPSC `drain()` concurrency between watcher thread and `drain_ring_control_now()`[^rs-control][^rs-stream].
- `src/rs/vertebra-py/src/broker.rs` — `stable_hash64` `PyByteArray` unsafe borrow[^rs-broker].
- `src/rs/vertebra-core/src/vector.rs` — `VectorCache::{get, put, similarity_search}` volatile `f32` seqlock accesses[^rs-vector].
- `src/rs/vertebra-core/src/buffer.rs`, `src/rs/vertebra-core/src/layout.rs` — Duplicate `CacheLine<T>` types and `ShmHeader` size assertions[^rs-buffer].
- `src/rs/vertebra-py/src/request.rs`, `src/rs/vertebra-py/src/{asgi/scope,asgi/protocol,wsgi/environ,rsgi/http,telemetry}.rs` — `ensure_gc_tracked` helper and `Py<...>` fields missing `__traverse__`, `__clear__`, and `freelist = 128` GC tracking[^rs-asgi-scope][^rs-wsgi-env].
- `src/rs/vertebra-py/src/queue_ring.rs`, `src/rs/vertebra-py/src/queue_ring/storage.rs` — `ShmMutex::lock`, lock-held spill I/O, `open_or_create_ring` `munmap`, and `SharedQueue` mutability[^rs-queue][^rs-storage].
- `src/rs/vertebra-py/src/{broker/attach,broker/cache,asgi/channel,asgi/stepped}.rs` — Remaining non-frozen `#[pyclass]` definitions.

## Contracts & Edge Cases

1. **SPSC control-ring drain serialization**: Add an internal `Mutex<()>` drain guard on `ClosedStreamRing` and `StreamCreditRing` in `src/rs/vertebra-core/src/transport/ring_pair/control.rs` (and serialize `drain_ring_control_now()` with `start_shm_control_watcher` in `src/rs/vertebra-py/src/transport/stream.rs`) so concurrent drains never double-read slots or rewind `head`[^rs-control][^rs-stream].
2. **`stable_hash64` PEP 3118 safety**: Remove the `unsafe { ba.as_bytes() }` branch in `src/rs/vertebra-py/src/broker.rs::stable_hash64`; route `PyByteArray` through `PyBuffer::<u8>::get(data)`, reading contiguous slices directly via `buf.as_slice(data.py())` while the buffer export count pins the allocation, falling back to `buf.to_vec(data.py())` for strided buffers[^rs-broker].
3. **`VectorCache` atomic seqlock**: Cast `ptr.add(64)` to `*const AtomicU32` (4-byte aligned, same layout as `f32`) in `src/rs/vertebra-core/src/vector.rs::VectorCache::{get, put, similarity_search}` and replace `read_volatile`/`write_volatile` with `Ordering::Relaxed` `AtomicU32` loads/stores using `f32::from_bits`/`f32::to_bits` paired with existing Acquire/Release seqlock fences[^rs-vector].
4. **`CacheLine<T>` unification**: Re-export `pub use crate::layout::{CACHELINE_BYTES, CacheLine};` in `src/rs/vertebra-core/src/buffer.rs` so Linux and macOS `aarch64` share one 128-byte-aligned `CacheLine<T>`, and update `ShmHeader` `const` size assertions (`1152` on `target_arch = "aarch64"`, `640` otherwise)[^rs-buffer].
5. **Cyclic GC hooks (`__traverse__` + `__clear__`) and `freelist = 128` tracking**:
   - Make `src/rs/vertebra-py/src/request.rs::ensure_gc_tracked` `pub(crate)` and call it whenever `AsgiScope`, `WsgiEnviron`, `AsgiProtocol`, or `RsgiHttpProtocol` are instantiated or retain Python references (alternatively remove `freelist = 128` on those classes), ensuring freelist-recycled CPython objects are always registered with the cyclic GC.
   - `AsgiScope` (`src/rs/vertebra-py/src/asgi/scope.rs::AsgiScope`): traverse all initialized `cached[idx]` slots (via `populated_mask`), `state_cache`, `lifespan_state`, and `extras`; clear and drop all slots in `__clear__` while zeroing `populated_mask`[^rs-asgi-scope].
   - `WsgiEnviron` (`src/rs/vertebra-py/src/wsgi/environ.rs::WsgiEnviron`): traverse `wsgi_input`, `cached`, and `extras`; clear them in `__clear__`[^rs-wsgi-env].
   - `SpanBuffer`, `AsgiProtocol`, `RsgiHttpProtocol`: traverse `Py<...>` fields inside their `Mutex` state via `try_lock()` (avoiding GC deadlock if locked) and implement `fn __clear__(&self)` locking and clearing owned `Py<...>` handles (matching `EventQueue` in `src/rs/vertebra-py/src/asgi/channel.rs`).
6. **`ShmMutex`, spill I/O, and `munmap` fixes**:
   - In `src/rs/vertebra-py/src/queue_ring/storage.rs::ShmMutex::lock`, track `contended = true` once state `2` is observed or stored, then acquire via `swap(2, Ordering::Acquire) == 0` so `Drop` always wakes remaining sleeping waiters[^rs-storage].
   - In `src/rs/vertebra-py/src/queue_ring/storage.rs::open_or_create_ring`, unmap `ptr` (`libc::munmap`) if `RingLayout::compute(seg_cap, seg_slot)` returns `Err(...)`.
   - In `src/rs/vertebra-py/src/queue_ring.rs` (`pop_inner`, `cas_record_inner`, `get_record_inner`, `list_records_inner`), copy/decode `SpillPointer` under `ShmMutex`, drop the guard before calling `read_spill`, and in `cas_record_inner` re-verify under lock that the slot still holds the identical `SpillPointer` before mutating[^rs-queue].
7. **Freeze 10 `vertebra-py` pyclasses**:
   - Convert `SharedQueue` to `#[pyclass(module = "vertebra._vertebra", frozen, immutable_type)]` wrapping `ring` in `RwLock<Option<MappedRing>>` so `close(&self)` takes `&self`[^rs-queue].
   - Wrap mutable fields in `Mutex` on `PendingRead` (`asgi/channel.rs`) and `SteppedCoroutine` (`asgi/stepped.rs`, `fn __clear__(&self)`) and mark `frozen`.
   - Add `frozen` to `LogSink`, `JWTGuard`, `RateLimiter` (`telemetry.rs`), `BrokerAttachServer` (`broker/attach.rs`), `StatementCache`, `SharedCacheStats`, and `SharedCache` (`broker/cache.rs`).

## Test Matrix

| Defect / Area | Test File | Assertion |
|---|---|---|
| Concurrent SPSC control drains | `src/rs/vertebra-core/src/transport/ring_pair/tests.rs` | Multi-thread concurrent `drain_closed_streams` and `drain_stream_credits` deliver every event exactly once without duplicates or drops. |
| `VectorCache` atomic seqlock & `CacheLine` | `src/rs/vertebra-core/src/vector.rs`, `buffer.rs` tests | Concurrent reader/writer threads observe only complete vectors; `align_of::<buffer::CacheLine<u64>>() == layout::CACHELINE_BYTES`. |
| `ShmMutex` lost-wake & spill release | `src/rs/vertebra-py/src/queue_ring/tests.rs` | 8-thread contention on `ShmMutex` never stalls; spilled pop/get/cas succeeds cleanly under concurrency without holding lock across file read. |
| `PyByteArray` & frozen pyclasses | `src/py/tests/unit/test_freethreaded_gil.py` | `stable_hash64(bytearray(...))` matches `bytes`; concurrent `SharedQueue.close()` + `push`/`pop` and all 10 frozen pyclasses raise zero `BorrowMutError`. |
| Cyclic GC & freelist reuse collection | `test_asgi_scope_and_extensions.py`, `test_rsgi_protocol.py`, `test_otel.py` | Self-referential cycles through `AsgiScope`, `WsgiEnviron`, `AsgiProtocol`, `RsgiHttpProtocol`, and `SpanBuffer` — including a regression test cycling `> 128` reused freelist instances — are collected by `gc.collect()` (verified via `weakref.ref`). |

## Verification

```bash
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-py --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --lib -- --quiet
make dev-ext EXT=core
uv run --no-sync pytest src/py/tests/unit/test_freethreaded_gil.py src/py/tests/unit/server/test_asgi_scope_and_extensions.py src/py/tests/unit/server/test_rsgi_protocol.py src/py/tests/unit/telemetry/test_otel.py -q --tb=short
```

## Acceptance Criteria

- [ ] Concurrent SPSC control-ring drains, `VectorCache` seqlock reads/writes, and `ShmMutex` multi-waiter wakes pass stress tests without races or hangs.
- [ ] `stable_hash64` uses PEP 3118 `PyBuffer` for `PyByteArray` and zero `unsafe` `PyByteArray::as_bytes` calls remain.
- [ ] `AsgiScope`, `WsgiEnviron`, `AsgiProtocol`, `RsgiHttpProtocol`, and `SpanBuffer` break reference cycles via `gc.collect()`, including after cycling `> 128` reused instances through CPython's freelist (`ensure_gc_tracked` called or `freelist = 128` removed).
- [ ] All 10 targeted `vertebra-py` pyclasses declare `frozen` and pass `stubtest` and free-threaded contention checks.

[^ch01-spec]: `../spec.md`
[^rs-control]: `src/rs/vertebra-core/src/transport/ring_pair/control.rs`
[^rs-stream]: `src/rs/vertebra-py/src/transport/stream.rs`
[^rs-broker]: `src/rs/vertebra-py/src/broker.rs::stable_hash64`
[^rs-vector]: `src/rs/vertebra-core/src/vector.rs`
[^rs-buffer]: `src/rs/vertebra-core/src/buffer.rs`
[^rs-queue]: `src/rs/vertebra-py/src/queue_ring.rs::SharedQueue`
[^rs-storage]: `src/rs/vertebra-py/src/queue_ring/storage.rs::ShmMutex`
[^rs-asgi-scope]: `src/rs/vertebra-py/src/asgi/scope.rs::AsgiScope`
[^rs-wsgi-env]: `src/rs/vertebra-py/src/wsgi/environ.rs::WsgiEnviron`
