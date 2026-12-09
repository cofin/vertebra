---
type: Spec
flow_id: v011-issues-naming-cleanup-perf
parent_flow: v011-issues-naming-cleanup-perf
chapter_id: ch06-performance-optimizations
title: "Performance Optimizations"
description: "Deliver all 14 benchmarked Python startup, Python/TypeScript hot-path, Rust HTTP/SHM, and PyO3 FFI performance improvements (perf-01 through perf-14) with microbenchmark verification and OKF knowledge sync."
status: stable
state: planned
planning_status: complete
depends_on_chapters:
  - ch01-naming-sweep
  - ch02-auth-security-sqlspec
  - ch03-testing-static-live-wasm
  - ch04-build-pipeline-and-webmcp
  - ch05-dead-code-deslop-and-hygiene
replan_trigger: null
has_chapters: false
chapters: []
current_chapter: ch06-performance-optimizations
current_task: ch06-performance-optimizations:t01
planning_quality: standard
planning_degraded_reason: null
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
last_reviewed_commit: null
created_at: "2026-12-09T15:45:00Z"
tags:
  - performance
  - startup
  - python
  - rust
  - pyo3
  - typescript
  - benchmarks
sources:
  - id: src-root-spec
    resource: .agents/bundles/specs/v011-issues-naming-cleanup-perf/spec.md
    title: "Root specification for v0.11 issues, naming sweep, cleanup, and performance"
  - id: src-research
    resource: .agents/bundles/research/v011-issues-naming-cleanup-perf_20261209.md
    title: "Vertebra v0.11 Issues, Domain Naming Audit, Dead Code, Deslop & Performance Dossier"
  - id: src-stores
    resource: src/py/vertebra/framework/stores.py
    title: "Framework key-value stores"
  - id: src-app
    resource: src/py/vertebra/framework/_app.py
    title: "Vertebra application container and offload plan"
  - id: src-micro-bench
    resource: tools/benchmarks/micro.py
    title: "Python microbenchmark harness"
  - id: src-params-request
    resource: src/py/vertebra/framework/params/_request.py
    title: "Compiled RequestParams extraction and validation"
  - id: src-server-args
    resource: src/py/vertebra/server/_args.py
    title: "Compiled handler argument resolvers and flat invokers"
  - id: src-server-dispatch
    resource: src/py/vertebra/server/_dispatch.py
    title: "Request batch partitioning, middleware pipeline, and native dispatch"
  - id: src-serializers-json
    resource: src/py/vertebra/utils/serializers/_json.py
    title: "JSONSerializer typed decoder cache and custom encoder helper"
  - id: src-di-context
    resource: src/py/vertebra/framework/di/_context.py
    title: "Scoped DIContext runtime container"
  - id: src-cache-memory
    resource: src/py/vertebra/cache/_memory.py
    title: "In-memory LRU cache state"
  - id: src-http-shm
    resource: src/rs/vertebra-http/src/dispatcher/shm.rs
    title: "Rust shared-memory dispatcher scratch buffers"
  - id: src-http-assets
    resource: src/rs/vertebra-http/src/assets.rs
    title: "Rust static asset manager and cache lookup"
  - id: src-py-headers
    resource: src/rs/vertebra-py/src/headers.rs
    title: "PyO3 lazy Headers proxy and ASGI header decoder"
  - id: src-py-finalize
    resource: src/rs/vertebra-py/src/asgi/finalize.rs
    title: "PyO3 native response finalization and error formatting"
  - id: src-py-scope
    resource: src/rs/vertebra-py/src/asgi/scope.rs
    title: "PyO3 lazy AsgiScope mapping"
  - id: src-py-transport
    resource: src/rs/vertebra-py/src/transport.rs
    title: "PyO3 vectorized SHM response batch submission"
  - id: src-py-broker
    resource: src/rs/vertebra-py/src/broker.rs
    title: "PyO3 LeaseBroker bindings"
  - id: src-ts-client
    resource: src/ts/vertebra-client/src/client/client.ts
    title: "TypeScript HttpClient request builder and transport"
  - id: src-ts-live
    resource: src/ts/vertebra-client/src/live/index.ts
    title: "TypeScript LiveStateClient reactive state synchronization"
---

# Chapter 06: Performance Optimizations

<!-- truth: start -->
- This chapter delivers `REQ-16`, `REQ-17`, and `REQ-18` covering all 14 benchmarked optimizations (`perf-01` through `perf-14`) across Python, Rust HTTP/SHM, PyO3 FFI, and TypeScript.
- It executes after `ch01-naming-sweep`, `ch02-auth-security-sqlspec`, `ch03-testing-static-live-wasm`, `ch04-build-pipeline-and-webmcp`, and `ch05-dead-code-deslop-and-hygiene` so shared files (`_app.py`, `live.py`, `assets.rs`, `_dispatch.py`, `_js/bundle/`) and final domain names (`TypeCodecRegistry`, `TypeCodecPlan`, `SyncTestClient`) are settled.
- Deferring eager `litestar.stores.base`, Redis/Valkey adapter, and server mount/offload imports in `stores.py` and `_app.py` (`perf-02`) cuts `from vertebra import Vertebra, get` startup time from `1,085.5ms` to under `150ms`.
- Python and TypeScript hot paths cut allocations and lock contention across parameter extraction (`perf-06`), worker-owned middleware pipelines (`perf-07`), and lock-free serializer snapshots (`perf-08`). They also optimize lazy `DIContext` fields, `gc=False` acyclic security structs (`perf-10`), `MemoryCache` locking (`perf-11`), and `HttpClient`/`LiveStateClient` (`perf-14`).
- Rust HTTP/SHM and PyO3 FFI cut heap copies and exception-driven control flow across `ShmDispatchScratch` (`perf-01`), zero-copy `Headers` views (`perf-03`), `msgspec.Struct` finalization (`perf-04`), and single-pass ASGI/WSGI mappings (`perf-05`). They also optimize hoisted SHM batch locks and `LeaseBroker` checkout (`perf-09`), `RequestBatcher`/`AssetManager`/`SseHub` (`perf-12`), and lazy async error metadata with cached `asyncio._get_running_loop` (`perf-13`).
- Every Rust change requires rebuilding `vertebra._vertebra` via `make dev-ext EXT=core` before running Python tests, stubtest, or microbenchmarks.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Application developers get sub-150ms Python startup when importing `Vertebra` and `get`, lower per-request latency on parameterized and guarded routes, and lock-free serializer scaling on free-threaded Python `3.14t` and `3.15t`. Operators running SHM workers, static asset offloading, SSE streams, and ASGI/WSGI adapters get lower tail latency and fewer per-batch heap allocations. Browser clients get lower per-request allocation overhead in `HttpClient` and single-clone batch updates in `LiveStateClient`.

This chapter implements `REQ-16`, `REQ-17`, and `REQ-18` from the root specification [^src-root-spec] using the verified seams in the research dossier [^src-research]. Every task targets post-`ch01` domain names (`TypeCodecRegistry`, `TypeCodecPlan`, `SharedCache`, `SyncTestClient`). It also preserves all features added in `ch02` through `ch05`, including `AppConfig.static_mounts` in `_app.py`, `LiveStateRoom` projection in `live.py`, protected metadata rules in `assets.rs`, and the synced JS bundle from `ch04`.

## 2. Requirements, Concrete Contracts & Architecture

### Functional & Quality Requirements

- **REQ-16 (Python Import Startup Optimization — `perf-02`)**:
  - Remove eager `litestar.stores.base` inheritance and import from `src/py/vertebra/framework/stores.py` [^src-stores]. Inherit `BaseKeyValueStore` from `object` and register with `litestar.stores.base.Store` via `register_with_litestar_store` only when `"litestar"` is already loaded in `sys.modules`.
  - Defer `vertebra.db.adapters.redis` and `vertebra.db.adapters.valkey` imports in `stores.py` via `ensure_module` inside `from_valkey`, `from_redis`, `ValkeyStore.__init__`, and `RedisStore.__init__`.
  - Move `DiscoveryDocument`, `OffloadPlan`, `resolve_mount_target`, and `validate_mount_target_spec` under `if TYPE_CHECKING:` in `src/py/vertebra/framework/_app.py` [^src-app]. Load `vertebra.server._mounts` in `Vertebra.mount` only for string targets and `vertebra.server._offload` in `Vertebra.build_offload_plan` only when an offload spec is active.
  - Add `"import_vertebra_app_ms"` measuring `from vertebra import Vertebra, get` to `tools/benchmarks/micro.py` [^src-micro-bench] and verify startup latency drops below `150ms`.

- **REQ-17 (Python & TypeScript Hot-Path Optimizations — `perf-06`, `perf-07`, `perf-08`, `perf-10`, `perf-11`, `perf-14`)**:
  - **Parameter extraction (`perf-06`, `t02`)**: Raise direct `headers.get` lookup limit in `RequestParams.extract_and_validate` [^src-params-request] from `1` to `4` declared headers. Add `RequestParams.compile_positional_extractor` returning positional arguments without an intermediate `dict[ParamKey, Any]` (including sequence query parameters). Return `request.path_params` directly in `_compile_path_extractor` for untyped string templates, and bind direct positional extraction inside `_build_no_di_flat_invoker` [^src-server-args] when `compiled_plans` is non-empty.
  - **Worker middleware pipeline (`perf-07`, `t07`)**: Accept keyword-only `app_middleware_pipeline` in `dispatch_batch`, `_dispatch_app_middleware_partition`, and `_build_middleware_batch_coros` [^src-server-dispatch]. Pass `Worker`'s startup-compiled `_WorkerRuntime.app_middleware_pipeline` into `dispatch_batch` on mixed-mount batches with zero module-level global cache state.
  - **Lock-free serializers (`perf-08`, `t03`)**: Store immutable snapshot dictionaries (`dict[Any, Decoder[Any]]`) in `JSONSerializer` [^src-serializers-json] and `MsgPackSerializer` so typed-decoder cache hits read lock-free without acquiring `_decoder_lock` or mutating an `OrderedDict` on free-threaded Python `3.14t`/`3.15t`. Cache custom `msgspec.json.Encoder` instances in `encode_json_bytes_with_encoders` using a bounded snapshot cache keyed by `(type, encoder)` tuples.
  - **DIContext, `__slots__`, and `gc=False` (`perf-10`, `t04`, `t05`)**: Keep eager `_lock` on root `DIContext` scopes (`parent is None`) and lazily initialize `_lock`, `_cells`, `_teardown`, and empty `_missing_seeds` on child scopes [^src-di-context] with striped lock synchronization for free-threaded safety. Add `__slots__` to `LiveState` (preserving `"__dict__"` for dynamic reactive fields) and `State` (`__slots__ = ()`). Mark only the 4 genuinely acyclic frozen security structs `gc=False` in `security/_principal.py` (`ResourcePermission`, `AuthenticationEvidence`, `CredentialRestrictions`, `AssuranceRequirement`).
  - **MemoryCache fast path (`perf-11`, `t06`)**: Switch `_MemoryState.lock` [^src-cache-memory] from `threading.RLock` to `threading.Lock` and mutate existing `_MemoryEntry` instances in place on key overwrite. Skip calling `self.clock()` on `set` when `effective_ttl is None` below capacity and on `get_with_expiry` when `entry.expires_at is None`, keeping both `move_to_end` and `hits` inside `if record_stats:`.
  - **TypeScript client & LiveState (`perf-14`, `t16`)**: Precompute normalized lowercase default headers in `HttpClient` [^src-ts-client] preserving `"content-type"` and `"accept"` precedence, keep `base()` URL parsing lazy, narrow `PreparedRequest` via a discriminated union, and skip redundant per-request allocations. Eliminate double cloning in `LiveStateClient.applyServerSnapshot` [^src-ts-live], add batched `applyServerDeltas` (supporting `SyncResponse`) and `batchMutate`, and rebuild `src/py/vertebra/server/_js/bundle/` with `make ts-build`.

- **REQ-18 (Rust HTTP/SHM & PyO3 FFI Optimizations — `perf-01`, `perf-03`, `perf-04`, `perf-05`, `perf-09`, `perf-12`, `perf-13`)**:
  - **SHM scratch & batcher (`perf-01`, `perf-12`, `t08`)**: Preserve heap capacity in `recycle_slice_vec` in `src/rs/vertebra-http/src/dispatcher/shm.rs` [^src-http-shm] using `ManuallyDrop` and `Vec.from_raw_parts` on an empty cleared vector. Yield in `RequestBatcher.run` only when `pending.len() < max_size && !self.rx.is_empty()` instead of yielding whenever `in_flight() > 0`, keeping `RequestBatcher` and `BatchLimit` public APIs unchanged.
  - **Static assets & SSE (`perf-12`, `t09`)**: Store `Cow<'a, Path>` in `Target.read_path` in `src/rs/vertebra-http/src/assets.rs` [^src-http-assets] to skip `PathBuf` clones on indexed cache hits, HEAD, and 304 responses, and pre-size `HeaderMap` with `with_capacity`. Use stack-allocated `itoa_buf` (`SeqId`) in `SseHub.publish` and an `EventId` enum in `SseTopicBuffer` to eliminate heap `String` allocations for auto-numbered SSE events.
  - **Zero-copy `Headers` & direct `PyList` (`perf-03`, `t10`)**: Back `Headers` [^src-py-headers] with an enum (`Owned(Bytes)` or `Snapshot { batch: Arc<BatchSnapshot>, index: usize }`) so `Request.get_headers` and `RsgiScope.headers` borrow snapshot bytes without `Bytes.copy_from_slice`. Return `Option<&[u8]>` internally in `Headers.find_raw` so `Headers.get` never allocates `PyKeyError` on miss, use `wire_str` for zero-alloc ASCII strings, and populate lists via direct `PyList_New` + `PyList_SET_ITEM`.
  - **Fast ASGI finalization (`perf-04`, `t11`)**: Check cached `msgspec.Struct` type in `try_submit_native_special` [^src-py-finalize] before the 4 `hasattr` probes, testing `raw_type.hasattr("to_fastpath_tuple")` or `raw_type.hasattr("iter_tasks")`. Ordinary data structs return `NotSpecial` immediately while `InertiaHttpResponse` and `BackgroundResponse` (including subclasses) route to Python special handling. Bind `ENCODE_JSON_BYTES_FN` directly to `JSONSerializer.default()._encoder.encode`.
  - **Single-pass ASGI/WSGI mappings (`perf-05`, `t12`)**: Add `Option`-returning internal lookup helpers on `AsgiScope` [^src-py-scope] and `WsgiEnviron` so `get`, `pop`, and `setdefault` avoid `PyKeyError` control flow on misses. Rewrite `items`, `values`, and `copy` on both types as single-pass loops without intermediate `Vec<String>` cloning, while preserving non-canonical `HTTP_*` extras in `WsgiEnviron`.
  - **Hoisted SHM batch lock & lock-free broker (`perf-09`, `t13`)**: Extract raw batch entries in `submit_batch_raw` [^src-py-transport] before acquiring `lock_shm_response(py)` once for the whole batch and flushing once before release. Attempt lock-free `try_acquire` and `try_acquire_in` in `LeaseBroker.acquire` and `LeaseBroker.acquire_in` [^src-py-broker] before `Arc.clone` and `py.detach`.
  - **Cached loop lookup & lazy async error metadata (`perf-13`, `t14`, `t15`)**: Cache `asyncio._get_running_loop` in a `PyOnceLock` in `src/rs/vertebra-py/src/asgi/batch.rs`. Accept an optional 4th `Request` tuple element in `drive_native_batch` so Rust extracts `(method, path)` lazily on error or suspension (before dropping `Request`) and delegates `PyException` failures to `_format_default_native_error`. Drop eager `_guard_native_coro` and `_AsyncErrorStub` on default async routes without `type_encoders`, and attach static route error metadata on `HandlerSpec` for `_await_async_item`.

### Non-Goals / Out-of-Scope

- Keep all public signatures in `src/py/vertebra/_vertebra.pyi` backward-compatible and `make stubtest` green (widening only the `drive_native_batch` item tuple union to accept an optional 4th `Request` element).
- Do not add third-party Rust, Python, or TypeScript dependencies.
- Do not change security invariants in `HttpClient.verifyAuthTarget`, `AssetManager`, or `SecurityContext`.
- Do not touch `ch01` through `ch05` deliverables or open new optimizations outside `perf-01` through `perf-14`.

### Failure Modes / Invariants

- **SHM lock re-entrancy**: `submit_batch_raw` must finish all Python iteration and buffer extraction before acquiring `SHM_RESPONSE_LOCK` so custom iterators cannot re-enter `submit_response` and deadlock.
- **Free-threaded `3.14t`/`3.15t` safety**: Serializer snapshot replacements (`_json.py`, `_msgpack.py`), eager root `DIContext._lock`, and striped lazy child `DIContext` lock/close guards must keep concurrent readers and writers race-free.
- **Timeout accounting parity**: `LeaseBroker.acquire` and `acquire_in` must still fall back to `table.acquire` on `PoolExhausted` (even when `timeout_ms == 0`) so `total_timeouts` metrics stay accurate.
- **Default async exception & `type_encoders` parity**: Dropping eager `_guard_native_coro` on default native async routes must preserve exact `method`/`path` logs, `ValidationException.detail`, `HTTPException`/`ParamValidationError`/`500` JSON responses, and route-level `type_encoders` handling without pinning `BatchSnapshot` across `await`.
- **Rust rebuild discipline**: Every PyO3 task (`t10` through `t14`) must run `make dev-ext EXT=core` before Python tests and stub checks.
- **Parallel SHM hygiene**: Run `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http` rather than `make rs-test` during task verification so concurrent workers do not unlink `/dev/shm/*vertebra*`.

## 3. Documentation & OKF Knowledge Plan

- Update `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` (`t17`) with the new `import_vertebra_app_ms` metric (`< 150ms` target) and refreshed `micro.py` benchmark coverage.
- Update `.agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md` (`t17`) with lazy `DIContext` fields, positional parameter extraction, cached worker middleware pipelines, lock-free serializer snapshots, and lazy async error metadata.
- Update `.agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md` (`t17`) with zero-copy `HeadersBacking`, direct `PyList_New`, single-pass ASGI/WSGI materialization, hoisted SHM batch locks, cached `asyncio._get_running_loop`, and `LeaseBroker` lock-free fast path.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Perf ID(s) | Owning Task(s) | Primary Seam(s) | Verification Strategy |
| :--- | :--- | :--- | :--- | :--- |
| `REQ-16` | `perf-02` | `t01`, `t17` | `framework/stores.py`, `framework/_app.py`, `tools/benchmarks/micro.py` | `behavior_tdd`, `characterization` |
| `REQ-17` | `perf-06` | `t02`, `t17` | `framework/params/_request.py`, `framework/_router.py`, `server/_args.py` | `behavior_tdd`, `characterization` |
| `REQ-17` | `perf-08` | `t03`, `t17` | `utils/serializers/_json.py`, `utils/serializers/_msgpack.py` | `behavior_tdd`, `characterization` |
| `REQ-17` | `perf-10` | `t04`, `t05`, `t17` | `framework/di/_context.py`, `framework/live.py`, `framework/_app.py`, `framework/security/_principal.py` | `characterization`, `behavior_tdd` |
| `REQ-17` | `perf-11` | `t06`, `t17` | `cache/_memory.py` | `behavior_tdd`, `characterization` |
| `REQ-17` | `perf-07` | `t07`, `t17` | `server/_dispatch.py`, `server/worker.py` | `behavior_tdd`, `characterization` |
| `REQ-17` | `perf-14` | `t16`, `t17` | `src/ts/vertebra-client/src/client/client.ts`, `src/ts/vertebra-client/src/live/index.ts` | `behavior_tdd`, `characterization` |
| `REQ-18` | `perf-01`, `perf-12` | `t08`, `t09`, `t17` | `src/rs/vertebra-http/src/{dispatcher/shm,batcher,assets,sse}.rs` | `behavior_tdd`, `characterization` |
| `REQ-18` | `perf-03` | `t10`, `t17` | `src/rs/vertebra-py/src/{headers,request,rsgi/scope}.rs` | `behavior_tdd`, `characterization` |
| `REQ-18` | `perf-04` | `t11`, `t17` | `src/rs/vertebra-py/src/asgi/finalize.rs` | `behavior_tdd`, `characterization` |
| `REQ-18` | `perf-05` | `t12`, `t17` | `src/rs/vertebra-py/src/{asgi/scope,wsgi/environ}.rs` | `behavior_tdd`, `characterization` |
| `REQ-18` | `perf-09` | `t13`, `t17` | `src/rs/vertebra-py/src/{transport,broker}.rs` | `behavior_tdd`, `characterization` |
| `REQ-18` | `perf-13` | `t14`, `t15`, `t17` | `src/rs/vertebra-py/src/asgi/{batch,finalize}.rs`, `src/py/vertebra/_vertebra.pyi`, `server/{_responses,_exception_policy,_handler_spec,_dispatch,worker}.py` | `behavior_tdd`, `characterization` |

## 5. Implementation Plan

### Execution Steps & Parallel File Separation

0. **Pre-Chapter Baseline Capture (before Step 1 starts)**:
   - Record same-machine `micro.py` JSON and Rust Criterion `pre-ch06` baselines before any `ch06` code edits so `t17` verifies measurable before/after deltas.
1. **Step 1 (Parallel roots — 13 independent tasks on separate files)**:
   - Python: `t01` (`perf-02`), `t02` (`perf-06`), `t03` (`perf-08`), `t05` (`perf-10` part 2), `t06` (`perf-11`), `t07` (`perf-07`).
   - Rust HTTP: `t08` (`perf-01` + `perf-12` batcher), `t09` (`perf-12` assets + SSE).
   - PyO3: `t10` (`perf-03`), `t11` (`perf-04`), `t12` (`perf-05`), `t13` (`perf-09`).
   - TypeScript: `t16` (`perf-14`).
2. **Step 2 (Serialized on shared files)**:
   - `t04` (`perf-10` part 1) runs after `t01` (`_app.py`).
   - `t14` (`perf-13` Rust + `_responses.py` + `_exception_policy.py` + `_vertebra.pyi`) runs after `t11` (`asgi/finalize.rs`).
3. **Step 3 (Final Python dispatch step)**:
   - `t15` (`perf-13` Python `_handler_spec.py`, `_dispatch.py`, and `worker.py`) runs after `t07` and `t14`.
4. **Step 4 (Verification & OKF knowledge sync)**:
   - `t17` runs after all implementation tasks finish, compares before/after `micro.py` and Criterion `pre-ch06` baselines, verifies free-threaded Python `3.14t`/`3.15t` safety, and refreshes the three OKF knowledge chapters.

### Task Checklist

- [ ] t01 — Defer eager startup imports in `stores.py` and `_app.py` and add app import benchmark (`perf-02`) (tasks/t01-defer-eager-startup-imports.md)
- [ ] t02 — Add direct header lookup and positional parameter extraction (`perf-06`) (tasks/t02-direct-headers-and-positional-params.md)
- [ ] t03 — Switch serializer typed-decoder caches to lock-free snapshots and cache custom JSON encoders (`perf-08`) (tasks/t03-lockfree-serializer-caches-and-encoders.md)
- [ ] t04 — Lazily initialize child `DIContext` fields and add `__slots__` to `LiveState` and `State` (`perf-10` part 1) (tasks/t04-lazy-di-context-and-state-layout.md)
- [ ] t05 — Mark acyclic frozen security structs `gc=False` (`perf-10` part 2) (tasks/t05-gc-false-security-and-response-structs.md)
- [ ] t06 — Optimize `MemoryCache` with `Lock`, in-place entry updates, and conditional clock skipping (`perf-11`) (tasks/t06-memory-cache-lock-and-inplace-overwrite.md)
- [ ] t07 — Pass `Worker`'s startup-compiled middleware pipeline into `dispatch_batch` (`perf-07`) (tasks/t07-cache-worker-middleware-pipeline.md)
- [ ] t08 — Preserve `ShmDispatchScratch.components` capacity and tune `RequestBatcher` yields (`perf-01`, `perf-12`) (tasks/t08-rust-shm-scratch-and-batcher-yields.md)
- [ ] t09 — Borrow `Cow` paths and pre-size `HeaderMap` in `AssetManager` and use stack `itoa_buf` in `SseHub` (`perf-12`) (tasks/t09-rust-assets-cow-path-and-sse-itoa.md)
- [ ] t10 — Back `Headers` with zero-copy snapshot views, `Option` lookups, and direct `PyList_New` (`perf-03`) (tasks/t10-pyo3-headers-snapshot-and-pylist.md)
- [ ] t11 — Fast-path `msgspec.Struct` checks and bind `JSONSerializer._encoder.encode` in ASGI finalize (`perf-04`) (tasks/t11-pyo3-asgi-finalize-struct-and-encoder.md)
- [ ] t12 — Rewrite `AsgiScope` and `WsgiEnviron` materialization as single-pass loops with `Option` `get()` (`perf-05`) (tasks/t12-pyo3-asgi-scope-and-wsgi-environ.md)
- [ ] t13 — Hoist `SHM_RESPONSE_LOCK` once per batch and try lock-free `LeaseBroker` checkout (`perf-09`) (tasks/t13-pyo3-shm-batch-lock-and-broker-fastpath.md)
- [ ] t14 — Cache `asyncio._get_running_loop` and delegate default native coroutine errors lazily (`perf-13` Rust) (tasks/t14-pyo3-cached-loop-and-lazy-native-error.md)
- [ ] t15 — Defer `_AsyncErrorStub` and drop eager `_guard_native_coro` on default async native routes (`perf-13` Python) (tasks/t15-python-lazy-async-error-metadata.md)
- [ ] t16 — Optimize TypeScript `HttpClient` requests, batch `LiveStateClient` clones, and sync JS bundle (`perf-14`) (tasks/t16-ts-client-and-livestate-hotpath.md)
- [ ] t17 — Verify before/after benchmarks, free-threaded safety, and OKF knowledge chapters (tasks/t17-benchmarks-verification-and-okf-sync.md)

### Chapter Verification Commands

Capture pre-chapter baselines before Step 1 begins:

```bash
uv run --no-sync python -m tools.benchmarks.micro --iterations 200 --json > /tmp/ch06-micro-before.json
cargo bench --manifest-path src/rs/Cargo.toml -p vertebra-http --bench server_throughput --bench static_serving --bench sse_hub -- --save-baseline pre-ch06
```

Rebuild the core PyO3 extension after Rust edits:

```bash
make dev-ext EXT=core
```

Run Rust HTTP and PyO3 unit tests:

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py --lib -q
```

Run targeted Python unit tests across all optimized subsystems:

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_stores.py src/py/tests/unit/tools/test_benchmarks_cli.py src/py/tests/unit/framework/test_params.py src/py/tests/unit/server/test_dispatch_handler_spec.py src/py/tests/unit/utils/test_serializers.py src/py/tests/unit/framework/test_di_context.py src/py/tests/unit/framework/test_live_state.py src/py/tests/unit/framework/security/test_principal.py src/py/tests/unit/cache/test_cache.py src/py/tests/unit/server/test_dispatch.py src/py/tests/unit/ffi/test_request_response_extensions.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py src/py/tests/unit/server/test_asgi_scope_and_extensions.py src/py/tests/unit/server/test_wsgi.py src/py/tests/unit/server/test_zero_copy_buffer.py src/py/tests/unit/extensions/broker/test_lease_broker.py src/py/tests/unit/server/test_asgi.py src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py src/py/tests/unit/server/test_exception_policy.py src/py/tests/unit/server/test_worker_exceptions.py src/py/tests/unit/test_freethreaded_gil.py -q --tb=short
```

Rebuild and test the TypeScript client bundle:

```bash
make ts-build && make ts-test
```

Run static checks, stubtest, bundle review checks, Criterion baseline diff, and microbenchmarks:

```bash
make lint-all && make review-check
cargo bench --manifest-path src/rs/Cargo.toml -p vertebra-http --bench server_throughput --bench static_serving --bench sse_hub -- --baseline pre-ch06
uv run --no-sync python -m tools.benchmarks.micro --iterations 200 --json > /tmp/ch06-micro-after.json
```

## 6. Current State & Remaining Plan Snapshot

- **Chapter state**: `status: draft`, `state: planned`, `planning_status: complete`, `plan_revision: 1`, `plan_commit: 13bb251`.
- **Completed tasks**: `0` of `17`.
- **Remaining tasks**: `t01` through `t17`.
- **Next step**: Complete upstream chapters `ch01` through `ch05`, capture the `pre-ch06` baselines, then start Step 1 tasks (`t01`, `t02`, `t03`, `t05`, `t06`, `t07`, `t08`, `t09`, `t10`, `t11`, `t12`, `t13`, `t16`).

[^src-root-spec]: `.agents/bundles/specs/v011-issues-naming-cleanup-perf/spec.md` — Root specification for v0.11 issues, naming sweep, cleanup, and performance.
[^src-research]: `.agents/bundles/research/v011-issues-naming-cleanup-perf_20261209.md` — Vertebra v0.11 Issues, Domain Naming Audit, Dead Code, Deslop & Performance Dossier.
[^src-stores]: `src/py/vertebra/framework/stores.py` — Framework key-value stores.
[^src-app]: `src/py/vertebra/framework/_app.py` — Vertebra application container and offload plan.
[^src-micro-bench]: `tools/benchmarks/micro.py` — Python microbenchmark harness.
[^src-params-request]: `src/py/vertebra/framework/params/_request.py` — Compiled RequestParams extraction and validation.
[^src-server-args]: `src/py/vertebra/server/_args.py` — Compiled handler argument resolvers and flat invokers.
[^src-server-dispatch]: `src/py/vertebra/server/_dispatch.py` — Request batch partitioning, middleware pipeline, and native dispatch.
[^src-serializers-json]: `src/py/vertebra/utils/serializers/_json.py` — JSONSerializer typed decoder cache and custom encoder helper.
[^src-di-context]: `src/py/vertebra/framework/di/_context.py` — Scoped DIContext runtime container.
[^src-cache-memory]: `src/py/vertebra/cache/_memory.py` — In-memory LRU cache state.
[^src-http-shm]: `src/rs/vertebra-http/src/dispatcher/shm.rs` — Rust shared-memory dispatcher scratch buffers.
[^src-http-assets]: `src/rs/vertebra-http/src/assets.rs` — Rust static asset manager and cache lookup.
[^src-py-headers]: `src/rs/vertebra-py/src/headers.rs` — PyO3 lazy Headers proxy and ASGI header decoder.
[^src-py-finalize]: `src/rs/vertebra-py/src/asgi/finalize.rs` — PyO3 native response finalization and error formatting.
[^src-py-scope]: `src/rs/vertebra-py/src/asgi/scope.rs` — PyO3 lazy AsgiScope mapping.
[^src-py-transport]: `src/rs/vertebra-py/src/transport.rs` — PyO3 vectorized SHM response batch submission.
[^src-py-broker]: `src/rs/vertebra-py/src/broker.rs` — PyO3 LeaseBroker bindings.
[^src-ts-client]: `src/ts/vertebra-client/src/client/client.ts` — TypeScript HttpClient request builder and transport.
[^src-ts-live]: `src/ts/vertebra-client/src/live/index.ts` — TypeScript LiveStateClient reactive state synchronization.
