---
type: Spec
parent_flow: repo-wide-performance-and-debloat
chapter_id: ch02-rust-ipc-http-pyo3
title: "Rust Core IPC, HTTP Ingress, and PyO3 Bridge Optimization"
description: "Optimize hot paths, eliminate free-threaded 3.14t lock contention and torn reads, and deliver -5,400 to -7,750 non-breaking prod LOC reduction across vertebra-core, vertebra-http, and vertebra-py."
status: stable
state: planned
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
depends_on_chapters:
  - ch01-baseline-and-p0-safety
replan_trigger: null
plan_revision: 3
plan_commit: f9db7db3
current_task: null
last_verified_checkpoint: null
last_reviewed_commit: null
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: root-spec
    resource: ../../spec.md
    title: "Root multi-chapter performance and debloat specification"
  - id: repo-audit
    resource: ../../research/repo-wide-performance-and-debloat_20261219.md
    title: "Repo-wide performance, correctness, and non-breaking debloat audit"
  - id: rs-tiered
    resource: repo:src/rs/vertebra-core/src/transport/ring_pair/tiered.rs
    title: "Tiered SHM ring drain and active_tier_mask fast path"
  - id: rs-spsc
    resource: repo:src/rs/vertebra-core/src/channel/spsc.rs
    title: "SPSC ring futex counters and Dekker notification path"
  - id: rs-mpmc
    resource: repo:src/rs/vertebra-core/src/channel/mpmc.rs
    title: "MPMC ring batch drain and empty buffer allocation"
  - id: rs-cache-ops
    resource: repo:src/rs/vertebra-core/src/broker/cache/ops.rs
    title: "SharedCache CLOCK_REF_BIT writes and stack zero-init"
  - id: rs-stmt-cache
    resource: repo:src/rs/vertebra-core/src/broker/statement_cache.rs
    title: "ShmStatementCache CLOCK_REF_BIT unconditional RMW"
  - id: rs-vector
    resource: repo:src/rs/vertebra-core/src/vector.rs
    title: "VectorCache cosine norm recomputation and StaticTextEmbedder allocations"
  - id: rs-py-async
    resource: repo:src/rs/vertebra-core/src/py_async.rs
    title: "PyO3 Tokio completion bridge allocations, drop safety, and FD lifecycle"
  - id: rs-outbound
    resource: repo:src/rs/vertebra-core/src/outbound/client.rs
    title: "Outbound HTTP client unconditional yield_now calls"
  - id: rs-http-resp
    resource: repo:src/rs/vertebra-http/src/response/mod.rs
    title: "HTTP ingress double proxy-header stripping and dispatch"
  - id: rs-http-shm-reader
    resource: repo:src/rs/vertebra-http/src/dispatcher/shm_reader.rs
    title: "SHM response reader per-drain Vec and Bytes allocations"
  - id: rs-http-jwks
    resource: repo:src/rs/vertebra-http/src/jwks.rs
    title: "JWKS token verification payload decode and re-encode"
  - id: rs-http-grpc
    resource: repo:src/rs/vertebra-http/src/grpc.rs
    title: "Unary gRPC tokio::spawn and mpsc channel wrapper"
  - id: rs-http-pubsub
    resource: repo:src/rs/vertebra-http/src/pubsub.rs
    title: "ShmBroadcastRing torn read on concurrent overwrite"
  - id: rs-py-headers
    resource: repo:src/rs/vertebra-py/src/headers.rs
    title: "Process-global PATH_PARAM_NAMES Mutex"
  - id: rs-py-arrow
    resource: repo:src/rs/vertebra-py/src/db/arrow_py.rs
    title: "ArrowCursor per-cell downcasts and Python datetime construction"
  - id: rs-py-arrow-wire
    resource: repo:src/rs/vertebra-py/src/db/arrow_wire.rs
    title: "Arrow IPC dynamic dispatch wire encoder"
  - id: rs-py-msgspec
    resource: repo:src/rs/vertebra-py/src/msgspec_bridge.rs
    title: "ColumnPermutationPlan allocation and vectorcall buffer duplication"
  - id: rs-py-finalize
    resource: repo:src/rs/vertebra-py/src/asgi/finalize.rs
    title: "Native response finalization and special-return checks"
tags:
  - performance
  - debloat
  - rust
  - ipc
  - http
  - pyo3
  - arrow
  - free-threaded
---

# Rust Core IPC, HTTP Ingress, and PyO3 Bridge Optimization

<!-- truth: start -->
- **Chapter ID**: `ch02-rust-ipc-http-pyo3` (parent: `repo-wide-performance-and-debloat`, depends on `ch01-baseline-and-p0-safety`, `plan_commit: f9db7db3`).
- **Scope**: Optimize hot paths and trim non-breaking duplication across `vertebra-core` (`-1,800` to `-2,600` prod LOC), `vertebra-http` (`-1,200` to `-1,650` prod LOC), and `vertebra-py` (`-2,400` to `-3,500` prod LOC) — `-5,400` to `-7,750` prod LOC total.
- **Key gains**: +10–20% SHM RPS (`tiered.rs`), +12–22% ring throughput (`spsc.rs`), +40–150% multi-core `SharedCache` (`ops.rs`), +50–200% `VectorCache` (`vector.rs`), +100–250% ingress JWT RPS (`jwks.rs`), +20–60% parameterized 3.14t routes (`headers.rs`), 3–8x Arrow hydration (`arrow_py.rs`), and 2–3x `SharedCache` PyO3 hits (`broker/cache.rs`).
- **Correctness fixes**: Eliminates `ShmBroadcastRing::read_since` torn reads (`pubsub.rs`), thread-unsafe `TaskAwaitable::drop` cancellation, and `CompletionRing` FD leaks (`py_async.rs`).
- **Downstream handoff**: Exposes `BatchSnapshot::has_reserved()`, `RequestBatch::has_reserved()`, `Headers::get_last(&self, key: &str) -> Option<String>` (for `ch04:t01` last-wins header lookup without `get_all()` allocation), and PEP 3118 `PyBuffer<f32>` fast-path `VectorBatchView::from_flat_f32` / `VectorBatchView::from_f32_bytes` (for `ch07:t11` zero-copy float32 cache-hit assembly), all reflected in `src/py/vertebra/_vertebra.pyi`.
- **Stacking & isolation**: Touches zero companion extension `module-name` paths or `pyproject.toml` files owned by `refactor/relocate-native-extensions-and-pyprojects`.
- **Concurrency**: 10 tasks (`ch02:t01`..`ch02:t10`) with disjoint concurrent write sets; 6 tasks start immediately (`t01`, `t02`, `t03`, `t06`, `t09`, `t10`), `t04` depends on `t03` (sequential `vertebra-core/Cargo.toml` edits), `t05` depends on `t01`, `t07` depends on `t01` and `t02`, and `t08` depends on `ch03:t01` for monomorphized `RowWireEncoder::encode_row_into`.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Chapter Goal & Reader Impact

This chapter accelerates Vertebra's three foundational Rust crates (`vertebra-core`, `vertebra-http`, `vertebra-py`) while preserving every public Rust, PyO3, and `_vertebra.pyi` contract[^root-spec][^repo-audit].

Readers and downstream Python layers gain higher SHM and HTTP throughput, lock-free free-threaded `3.14t`/`3.15t` routing, faster Arrow hydration, fewer per-request heap allocations, and `-5,400` to `-7,750` fewer production lines to maintain[^repo-audit].

### 1.2 Primary-Source Bottlenecks & Defects

| Crate | Verified Hot-Path Bottlenecks & Correctness Gaps | Target Gain / Reduction |
|---|---|---|
| `vertebra-core` | `active_tier_mask` fast path still polls 3 non-small rings (`tiered.rs`)[^rs-tiered]; unconditional `SeqCst` futex counters (`spsc.rs`)[^rs-spsc]; empty 64–256 KiB buffer in `MpmcRing::try_recv_batch` (`mpmc.rs`)[^rs-mpmc]; write-on-read `CLOCK_REF_BIT` + 856 B zero-init (`ops.rs`, `statement_cache.rs`)[^rs-cache-ops][^rs-stmt-cache]; per-row `l2_norm_f32` + per-token `String` (`vector.rs`)[^rs-vector]; 7 per-op allocs + off-thread `Drop` + FD leak (`py_async.rs`)[^rs-py-async]; unconditional `yield_now()` & scalar line scan (`outbound/`)[^rs-outbound] | +10–22% SHM/SPSC, +40–150% cache, +50–200% vector; `-1,800` to `-2,600` prod LOC |
| `vertebra-http` | Double proxy-header strip (`response/mod.rs`)[^rs-http-resp]; per-drain `Vec` + 2x `Bytes` copies (`shm_reader.rs`)[^rs-http-shm-reader]; JWT payload `serde_json::Value` decode + re-encode (`jwks.rs`)[^rs-http-jwks]; double multipart body parse (`response/encode.rs`); `tokio::spawn` + `mpsc` on unary gRPC (`grpc.rs`)[^rs-http-grpc]; `ShmBroadcastRing::read_since` torn read (`pubsub.rs`)[^rs-http-pubsub]; uncached compression/CORS/H3/WebTransport allocs | +100–250% JWT, +8–15% SHM reader, +4–8% ingress; `-1,200` to `-1,650` prod LOC |
| `vertebra-py` | Process-global `PATH_PARAM_NAMES` `Mutex` (`headers.rs`)[^rs-py-headers]; 35-branch per-cell Arrow downcast + Python datetime/ZoneInfo (`arrow_py.rs`)[^rs-py-arrow]; `dyn` dispatch + per-cell strings (`arrow_wire.rs`)[^rs-py-arrow-wire]; per-call `std::env::var` (`broker.rs`/`discovery.rs`/`realtime.rs`); `SharedCache` `Vec` copy + GIL bounce; `msgspec_bridge.rs` permutation alloc & duplicate `<= 32` buffers[^rs-py-msgspec]; `finalize.rs` / `wsgi/pool.rs` allocs[^rs-py-finalize] | +20–60% 3.14t routes, 3–8x Arrow, 2–3x `SharedCache`; `-2,400` to `-3,500` prod LOC |

## 2. Requirements, Concrete Contracts & Architecture

### Requirements

- **R2.1 — Lock-Free SHM Ring & IPC Throughput (`ch02:t01`)**: Fix `active_tier_mask` ordering and eliminate redundant non-small ring probes, waiter-gate `SeqCst` futex counters in `spsc.rs` and `should_notify_and_clear` in `spsc.rs`/`mpmc.rs`, remove `MpmcRing::try_recv_batch` empty scratch allocation, add `BatchSnapshot::has_reserved()`, and add zero-allocation `validate_multipart_body`[^rs-tiered][^rs-spsc][^rs-mpmc].
- **R2.2 — Cache & Vector Hot Paths (`ch02:t02`)**: Gate `CLOCK_REF_BIT` `fetch_or` behind a read check, replace stack array zero-init with `MaybeUninit`, add zero-copy `SharedCache::get_with`, hoist `l2_norm_f32(query)` out of row loops, and remove per-token `String` allocation in `StaticTextEmbedder`[^rs-cache-ops][^rs-stmt-cache][^rs-vector].
- **R2.3 — Async FFI Bridge Hardening (`ch02:t03`)**: Collapse per-op allocations in `py_async.rs` onto a shared `CancelState`, dispatch off-thread `TaskAwaitable::drop` cancellations via `call_soon_threadsafe`, and unregister/close `CompletionRing` FDs when an event loop closes[^rs-py-async].
- **R2.4 — Outbound SIMD/Yield & `vertebra-core` Debloat (`ch02:t04`)**: Remove unconditional `yield_now()` in `outbound/client.rs`, accelerate `outbound/lines.rs` with `memchr::memchr2`, and consolidate non-breaking duplication in `outbound/provider/*`, `gcp_auth/*`, and `broker/lease/mod.rs` (`-1,800` to `-2,600` cumulative `vertebra-core` prod LOC)[^rs-outbound].
- **R2.5 — HTTP Ingress, JWKS, Unary gRPC & SHM Reader Pooling (`ch02:t05`)**: Perform proxy-header normalization and untrusted stripping in a single pass, validate multipart bodies without allocating parsed parts, emit unary gRPC frames via inline `FrameReceiver::from_frames`, pool `shm_reader.rs` `Vec`s and `BytesMut` slabs, and skip JWT payload decode+re-encode on ingress verification[^rs-http-resp][^rs-http-shm-reader][^rs-http-jwks][^rs-http-grpc].
- **R2.6 — HTTP Offloads, PubSub Torn-Read Fix & `vertebra-http` Debloat (`ch02:t06`)**: Fix the `ShmBroadcastRing::read_since` torn read in `pubsub.rs`, eliminate per-request allocations in `compression.rs`, `cors.rs`, `http3.rs`, and `webtransport.rs`, and deduplicate shared stream/intercept helpers (`-1,200` to `-1,650` cumulative `vertebra-http` prod LOC)[^rs-http-pubsub].
- **R2.7 — Lock-Free PyO3 Request/Cache/Env/Header/Vector Seams (`ch02:t07`)**: Replace global `PATH_PARAM_NAMES` `Mutex` with a finalize-safe thread-local cache, add `Headers::get_last(&self, key: &str) -> Option<String>` (`src/rs/vertebra-py/src/headers.rs`), add a PEP 3118 `PyBuffer<f32>` fast path to `VectorBatchView::from_flat_f32` (or `VectorBatchView::from_f32_bytes`) in `src/rs/vertebra-py/src/vector.rs`, cache `VERTEBRA_TRANSPORT_MODE` via an `AtomicU8` set by `init_transport` (with env fallback when unset), eliminate `Vec` copy + GIL bounce on inline `SharedCache` hits, and expose all new methods plus `RequestBatch::has_reserved()` in `src/py/vertebra/_vertebra.pyi`[^rs-py-headers].
- **R2.8 — Column-Dispatched Arrow Hydration & Monomorphized Wire Encoding (`ch02:t08`, depends on `ch03:t01`)**: Pre-downcast Arrow columns once per `RecordBatch` in `src/rs/vertebra-py/src/db/arrow_py.rs` and `src/rs/vertebra-py/src/db/cursor.rs`, construct temporal values via CPython `PyDateTime` C-API with cached `tzinfo`, and implement `RowWireEncoder::encode_row_into<S: WireCellSink>` in `src/rs/vertebra-py/src/db/arrow_wire.rs::ArrowRows` with stack date/timestamp formatting[^rs-py-arrow][^rs-py-arrow-wire].
- **R2.9 — `msgspec_bridge.rs` Fast-Path & Deduplication (`ch02:t09`)**: Skip `Vec<usize>` allocation on identity column order in `build_column_permutation_plan`, introduce unified `SmallPyArgs` across vectorcall sites, and consolidate duplicate row-hydration loops[^rs-py-msgspec].
- **R2.10 — Native Finalize, WSGI Pool & `vertebra-py` Debloat (`ch02:t10`)**: Optimize `asgi/finalize.rs` (thread-local default JSON encoder, cached negative special-return check, zero-copy static headers/errors/strings) and `wsgi/pool.rs` (reusable watchdog scratch buffer), and factor duplicate protocol runner boilerplate across `asgi/`, `rsgi/`, `wsgi/`, and `webtransport*` (`-2,400` to `-3,500` cumulative `vertebra-py` prod LOC)[^rs-py-finalize].

### Shared Contracts & Interfaces

- **`TieredRingSet` active-tier ordering (`vertebra-core::transport::ring_pair::tiered`)**: Non-small producers publish `write_head` (`Release`) first, then set `TIER_BIT_*` via `active_flags().fetch_or(bit, Ordering::SeqCst)`. Consumers clear empty non-small bits via `fetch_and(!bit, Ordering::SeqCst)`, execute `fence(Ordering::SeqCst)`, and re-check `ring.has_data_acquire()` before leaving the bit cleared. When `(mask & bit) == 0`, consumers skip polling that ring entirely.
- **`vertebra_core::multipart::validate_multipart_body(body: Bytes, content_type_header: &str, limits: &MultipartLimits) -> Result<(), MultipartError>`**: Enforces `MissingBoundary`, `TooManyFields`, `FileTooLarge`, `TotalSizeTooLarge`, and `Malformed` with identical HTTP status codes and zero part-payload buffering.
- **`BatchSnapshot::has_reserved(&self) -> bool` & `RequestBatch::has_reserved(&self) -> bool`**: Returns `true` iff any node in the batch has a `handler_id` matching `vertebra_core::router::is_reserved_handler_id` (`ZPAGES`, `REALTIME`, `WEBSOCKET`, `DISCOVERY`, `WEBTRANSPORT`). Reflected in `src/py/vertebra/_vertebra.pyi`.
- **`Headers::get_last(&self, key: &str) -> Option<String>`** (`src/rs/vertebra-py/src/headers.rs`, `src/py/vertebra/_vertebra.pyi`): Performs a case-insensitive scan returning the last matching header value without allocating a `PyList` via `get_all()`, preserving last-wins semantics for `ch04:t01`.
- **`VectorBatchView::from_flat_f32` PEP 3118 `PyBuffer<f32>` fast path / `from_f32_bytes(data: &[u8], count, dimensions, normalize=False, shm=False)`** (`src/rs/vertebra-py/src/vector.rs`, `src/py/vertebra/_vertebra.pyi`): Accepts contiguous float32 buffers or raw little-endian float32 byte slices directly into `VectorSlab` without Python list/float unpacking, unblocking `ch07:t11` zero-copy cache-hit assembly.
- **`SharedCache::get_with<R>(&self, key: &[u8], f: impl FnOnce(&[u8]) -> R) -> Option<R>`**: Invokes `f` directly on the inline stack buffer without `Vec<u8>` allocation for inline hits (`<= 856` bytes), and on the arena buffer for overflow hits.
- **`FrameReceiver::from_frames(frames: VecDeque<Frame<Bytes>>) -> Self` (`vertebra-http::body`)**: Inline queue-backed variant of `FrameReceiver` keeping `Response<FrameReceiver>` return types unchanged while eliminating `tokio::spawn` and `mpsc::channel` on unary gRPC responses; `FrameReceiver::into_inner` documents channel-only semantics and handles `Inline` frames explicitly without silent data loss (while `build_response_with_offloads` passes `Either::Right(stream_rx)` directly without calling `into_inner`).
- **`JwksVerifier::verify_headers_for_ingress(&self, headers: &HeaderMap) -> Result<Option<VerifiedJwtIngress>, JwksError>` & `inject_ingress_identity_headers(&self, headers: &mut HeaderMap, verified: &VerifiedJwtIngress)` (`vertebra-http::jwks`)**: Verifies signature and standard claims using precomputed per-`Algorithm` `Validation`, checks JSON object shape via a minimal `sub`-only deserializer, and slices the verified unpadded base64url payload directly from the input token. Public `verify_token`, `inject_identity_headers`, and `VerifiedJwtClaims` stay intact.
- **`transport_mode_is_shm() -> bool` (`vertebra-py::transport`)**: Reads `AtomicU8` set once by `init_transport` (`Unset = 0 | InProcess = 1 | Shm = 2`) and short-circuits on `shm_transport_initialized()`, consulting `std::env::var_os("VERTEBRA_TRANSPORT_MODE")` only while `Unset` so `monkeypatch.setenv` unit tests remain compatible.

### Non-Goals / Out-of-Scope

- Do not edit companion extension `module-name` values, companion `.pyi` locations, or any `pyproject.toml` files owned by `refactor/relocate-native-extensions-and-pyprojects`.
- Do not change Python worker code in `src/py/vertebra/server/worker/runner.py` to call `batch.has_reserved()`; `ch04-python-core-server-pipeline` consumes that API.
- Do not modify `vertebra-db`, `vertebra-resp`, `vertebra-storage`, `vertebra-bundler`, or SQL driver crates (`ch03`).
- Do not break any public Rust export, PyO3 signature, or `_vertebra.pyi` `stubtest` contract.

### Failure Modes / Invariants

- **Dekker / Futex Lost-Wake Prevention**: Every waiter-gated wake in `spsc.rs`/`mpmc.rs` and every tier-bit publish/clear in `tiered.rs` must maintain a `SeqCst` total order between producer state publication and waiter/mask observation on both x86-64 and AArch64.
- **Free-Threaded `3.14t`/`3.15t` & Interpreter Shutdown Safety**: Thread-local caches holding `Py<PyString>` (`headers.rs`) or Python callables (`asgi/finalize.rs`) must guard drops with `Python::try_attach` (leaking safely if Python is finalizing) and never share mutable `msgspec.json.Encoder` objects across threads.
- **No Torn Reads in `ShmBroadcastRing`**: `write_frame` writes payload and `seq` under the slot lock; `read_since` validates `seq` under the same lock before cloning.
- **Multipart & JWT Security Parity**: Zero-allocation `validate_multipart_body` and `verify_headers_for_ingress` must reject every invalid boundary, oversized field/body, non-object JSON payload, disallowed algorithm, and expired/bad-aud/bad-iss token identically to existing paths.

### Cross-Task Dependency Graph

```mermaid
flowchart LR
  t01["ch02:t01 Core rings/snapshot/multipart"]
  t02["ch02:t02 Core cache & vector"]
  t03["ch02:t03 Core py_async"]
  t04["ch02:t04 Core outbound & cleanup"]
  t05["ch02:t05 HTTP ingress/JWKS/gRPC/SHM"]
  t06["ch02:t06 HTTP offloads/PubSub & cleanup"]
  t07["ch02:t07 Py headers/env/cache/batch"]
  t08["ch02:t08 Py arrow_py & arrow_wire"]
  t09["ch02:t09 Py msgspec_bridge"]
  t10["ch02:t10 Py finalize/WSGI & cleanup"]

  t01 --> t05
  t01 --> t07
  t02 --> t07
  t03 --> t04
  ch03_t01["ch03:t01 vertebra-db WireEncoder"] --> t08
```

## 3. Documentation & OKF Knowledge Plan

Tracking `[0/5 files documented]` (applied by `ch08:t09` once `ch02` converges):

- [ ] `.agents/bundles/knowledge/architecture/ipc/tiered-rings-and-batch-bridge.md` (`ch08:t09`) — Document `active_tier_mask` post-write `SeqCst` protocol, waiter-gated SPSC/MPMC futex counters, and zero-alloc `MpmcRing::try_recv_batch`.
- [ ] `.agents/bundles/knowledge/architecture/http/ingress-and-routing.md` (`ch08:t09`) — Document single-pass proxy-header normalization, zero-copy multipart validation, and zero-re-encode JWKS ingress verification.
- [ ] `.agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md` (`ch08:t09`) — Document inline `FrameReceiver::from_frames` unary gRPC, pooled `shm_reader` slabs, lock-guarded `ShmBroadcastRing::read_since`, and precompiled CORS/Alt-Svc/compression offloads.
- [ ] `.agents/bundles/knowledge/architecture/http/outbound-http-client.md` (`ch08:t09`) — Document `memchr2` SSE/line scanning and removal of unconditional `yield_now()` in `outbound/client.rs`.
- [ ] `.agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md` (`ch08:t09`) — Document thread-local `PATH_PARAM_NAMES`, `Headers::get_last`, `VectorBatchView` zero-copy float32 buffer ingestion, `RequestBatch::has_reserved()`, zero-copy `SharedCache::get_with`, CPython `PyDateTime` column-dispatched Arrow hydration, `SmallPyArgs`, and thread-safe `TaskAwaitable::drop`.

## 4. Requirement-to-Task Traceability Matrix

| Req | Task ID | Verification Strategy | Primary Evidence / Benchmarks |
|---|---|---|---|
| R2.1 | `ch02:t01` | `behavior_tdd` | `ring_pair/tests.rs`, `channel/tests.rs`, `transport/tests.rs`, Criterion `spsc` & `ring_throughput` |
| R2.2 | `ch02:t02` | `behavior_tdd` | `broker/cache/tests.rs`, `statement_cache.rs` & `vector.rs` unit tests |
| R2.3 | `ch02:t03` | `regression_tdd` | `py_async.rs` off-thread drop, FD close, and cancellation tests |
| R2.4 | `ch02:t04` | `behavior_tdd` | `tests/outbound_policy.rs`, `outbound/lines.rs` proptests, `broker/lease/tests.rs` |
| R2.5 | `ch02:t05` | `behavior_tdd` | `response/tests.rs`, `tests/jwks_ingress.rs`, `dispatcher/tests.rs` |
| R2.6 | `ch02:t06` | `regression_tdd` | `pubsub.rs` concurrent overwrite test, `cors.rs`, `compression.rs`, `webtransport.rs` tests |
| R2.7 | `ch02:t07` | `behavior_tdd` | `transport/tests.rs`, `test_pubsub_bridge.py`, `test_hotpath_dispatch_and_freethreaded.py`, `_vertebra` stubtest |
| R2.8 | `ch02:t08` | `behavior_tdd` | `unit/db/test_arrow.py`, `unit/extensions/sqlspec/test_arrow.py` |
| R2.9 | `ch02:t09` | `behavior_tdd` | `msgspec_bridge.rs` permutation, `SmallPyArgs`, and hydration unit tests |
| R2.10 | `ch02:t10` | `behavior_tdd` | `unit/server/test_wsgi.py`, `test_wsgi_adaptive_pool.py`, `test_freethreaded_gil.py` |

## 5. Implementation Plan

- [ ] `ch02:t01` — Fix `active_tier_mask`, waiter-gate SPSC/MPMC futex counters, eliminate empty `MpmcRing::try_recv_batch` alloc, add `BatchSnapshot::has_reserved()` and `validate_multipart_body` (`tasks/t01-core-ring-ipc-and-snapshot.md`)
- [ ] `ch02:t02` — Gate `CLOCK_REF_BIT` writes, drop 856 B stack zero-init, add `SharedCache::get_with`, hoist `l2_norm_f32`, and remove per-token `String` allocs (`tasks/t02-core-cache-and-vector.md`)
- [ ] `ch02:t03` — Collapse 7 per-op allocations, make `TaskAwaitable::drop` thread-safe, and add `CompletionRing` FD close hook in `py_async.rs` (`tasks/t03-core-py-async-bridge.md`)
- [ ] `ch02:t04` — Remove unconditional `yield_now()`, switch `outbound/lines.rs` to `memchr2`, and trim `vertebra-core` duplication (`tasks/t04-core-outbound-and-cleanup.md`)
- [ ] `ch02:t05` — Eliminate double proxy-header strip, double multipart parse, unary gRPC task+mpsc, and JWT re-encode, plus pool `shm_reader.rs` buffers (`tasks/t05-http-ingress-jwks-grpc-shm.md`)
- [ ] `ch02:t06` — Fix `ShmBroadcastRing::read_since` torn read, optimize compression/CORS/HTTP3/WebTransport, and trim `vertebra-http` duplication (`tasks/t06-http-offloads-pubsub-and-cleanup.md`)
- [ ] `ch02:t07` — Replace global `PATH_PARAM_NAMES` `Mutex`, add `Headers::get_last` and `VectorBatchView` zero-copy float32 buffer ingestion, cache transport mode env, eliminate `SharedCache` copy+GIL bounce, and add `RequestBatch::has_reserved()` (`tasks/t07-py-headers-env-cache-and-batch.md`)
- [ ] `ch02:t08` — Implement column-dispatched CPython `PyDateTime` C-API Arrow hydration and monomorphized `arrow_wire.rs` against `ch03:t01` (`tasks/t08-py-arrow-py-and-wire.md`)
- [ ] `ch02:t09` — Add `Identity` permutation skip, unify `SmallPyArgs`, and consolidate row hydration in `msgspec_bridge.rs` (`tasks/t09-py-msgspec-bridge-opt-and-debloat.md`)
- [ ] `ch02:t10` — Optimize native finalize and WSGI batch pool, and trim `vertebra-py` protocol runner duplication (`tasks/t10-py-finalize-wsgi-pool-and-cleanup.md`)

### Fast Chapter Gate (`< 60s`)

Run once after all chapter tasks complete (plus `make bench-check` against the `ch01` Criterion baseline when comparing performance):

```bash
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-http -p vertebra-py --features vertebra-core/outbound-http,vertebra-http/tls,vertebra-http/http3,vertebra-http/compression --lib --tests -- -D warnings && \
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --features outbound-http,pyo3 --lib -- --quiet && \
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --lib -- --quiet && \
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --test jwks_ingress -- --quiet && \
make dev-ext EXT=core && \
uv run --no-sync pytest src/py/tests/unit/db/test_arrow.py src/py/tests/unit/server/test_pubsub_bridge.py src/py/tests/unit/server/test_wsgi_adaptive_pool.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

- **State**: `planned` (`status: stable`, `plan_revision: 3`, `plan_commit: f9db7db3`).
- **Critical path**: `ch02:t01` -> `ch02:t05`, `{ch02:t01, ch02:t02}` -> `ch02:t07`, `ch02:t03` -> `ch02:t04`, and `ch03:t01` -> `ch02:t08`; remaining tasks (`t06`, `t09`, `t10`) have zero intra-chapter dependencies and run in parallel.
- **Next step**: Begin execution after `ch01-baseline-and-p0-safety` completes and sibling branch `refactor/relocate-native-extensions-and-pyprojects` is rebased.

[^root-spec]: `../../spec.md`
[^repo-audit]: `../../research/repo-wide-performance-and-debloat_20261219.md`
[^rs-tiered]: `src/rs/vertebra-core/src/transport/ring_pair/tiered.rs`
[^rs-spsc]: `src/rs/vertebra-core/src/channel/spsc.rs`
[^rs-mpmc]: `src/rs/vertebra-core/src/channel/mpmc.rs`
[^rs-cache-ops]: `src/rs/vertebra-core/src/broker/cache/ops.rs`
[^rs-stmt-cache]: `src/rs/vertebra-core/src/broker/statement_cache.rs`
[^rs-vector]: `src/rs/vertebra-core/src/vector.rs`
[^rs-py-async]: `src/rs/vertebra-core/src/py_async.rs`
[^rs-outbound]: `src/rs/vertebra-core/src/outbound/client.rs`
[^rs-http-resp]: `src/rs/vertebra-http/src/response/mod.rs`
[^rs-http-shm-reader]: `src/rs/vertebra-http/src/dispatcher/shm_reader.rs`
[^rs-http-jwks]: `src/rs/vertebra-http/src/jwks.rs`
[^rs-http-grpc]: `src/rs/vertebra-http/src/grpc.rs`
[^rs-http-pubsub]: `src/rs/vertebra-http/src/pubsub.rs`
[^rs-py-headers]: `src/rs/vertebra-py/src/headers.rs`
[^rs-py-arrow]: `src/rs/vertebra-py/src/db/arrow_py.rs`
[^rs-py-arrow-wire]: `src/rs/vertebra-py/src/db/arrow_wire.rs`
[^rs-py-msgspec]: `src/rs/vertebra-py/src/msgspec_bridge.rs`
[^rs-py-finalize]: `src/rs/vertebra-py/src/asgi/finalize.rs`
