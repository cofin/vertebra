---
type: Pattern
title: "PyO3 0.30.1 FFI & GIL Discipline"
description: "PyO3 0.30.1 conventions across Python 3.12-3.15/3.15t: gil_used = false, conditional freelist vs cyclic GC, writable PyBuffer copy discipline, weakref type caches, shared vertebra-core py_async drainer isolation, and _vertebra/__init__.pyi and _testing.pyi rules."
status: stable
tags:
  - patterns
  - rust
  - pyo3
  - ffi
  - gil
  - python315
generated:
  by: flow/0.26.0
  at: "2026-11-04T04:33:00Z"
verified:
  - by: agent:flow-learn
    at: "2026-12-19T23:45:00Z"
    commit: "1a00d9f8"
  - by: agent:flow-executor
    at: "2026-12-13T17:05:50Z"
    commit: a560d172
  - by: agent:flow-docs
    at: '2026-12-13T15:48:03Z'
    commit: 30416beb
  - by: agent:bb-executor
    at: "2026-12-10T01:20:00Z"
    commit: d9d180cf
  - by: agent:flow-executor
    at: "2026-11-21T21:06:00Z"
    commit: 06e99fbf
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
  - by: agent:flow-executor
    at: "2026-11-17T04:20:00Z"
    commit: 5a833832
sources:
  - id: cache-dto
    resource: repo:src/rs/vertebra-py/src/msgspec_bridge/dispatch.rs::ColumnPermutationPlan
    title: Decoder lookup and DTO projection
  - id: wire-submit
    resource: repo:src/rs/vertebra-py/src/transport/submit.rs::submit_batch_raw
    title: Batch response handoff
  - id: capsule-wire
    resource: repo:src/rs/vertebra-db/src/py_async.rs::RawBytesCapsule
    title: Buffer ownership transfer between extensions
  - id: blocking-db
    resource: repo:src/rs/vertebra-core/src/py_async/mod.rs::spawn_blocking_completion
    title: Blocking tasks and loop completion
  - id: json-bind
    resource: repo:src/rs/vertebra-db/src/py_cursor.rs::encode_json_param
    title: Cached JSON bind encoder
  - id: src-vertebra-core-src-py-async-rs
    resource: repo:src/rs/vertebra-core/src/py_async/mod.rs
    title: "Shared PyO3 Tokio completion bridge (src/rs/vertebra-core/src/py_async/mod.rs)"
  - id: src-vertebra-py-build-rs
    resource: repo:src/rs/vertebra-py/build.rs
    title: "Rust implementation module (src/rs/vertebra-py/build.rs)"
  - id: src-vertebra-py-src-lib-rs
    resource: repo:src/rs/vertebra-py/src/lib.rs
    title: "Rust implementation module (src/rs/vertebra-py/src/lib.rs)"
  - id: src-vertebra-py-src-transport-rs
    resource: repo:src/rs/vertebra-py/src/transport/mod.rs
    title: "Rust implementation module (src/rs/vertebra-py/src/transport/mod.rs)"
  - id: src-vertebra-py-src-request-rs
    resource: repo:src/rs/vertebra-py/src/request.rs
    title: "Rust implementation module (src/rs/vertebra-py/src/request.rs)"
  - id: src-vertebra-py-parse-multipart
    resource: repo:src/rs/vertebra-py/src/request.rs::parse_multipart_body
    title: "GIL-released PyO3 multipart parser entrypoints (src/rs/vertebra-py/src/request.rs)"
  - id: src-vertebra-core-src-multipart-rs
    resource: repo:src/rs/vertebra-core/src/multipart.rs::parse_multipart_body_sync
    title: "Runtime-free multer 3.1.0 multipart parser (src/rs/vertebra-core/src/multipart.rs)"
  - id: src-vertebra-py-src-response-rs
    resource: repo:src/rs/vertebra-py/src/response.rs
    title: "Rust implementation module (src/rs/vertebra-py/src/response.rs)"
  - id: src-vertebra-py-src-headers-rs
    resource: repo:src/rs/vertebra-py/src/headers.rs
    title: "Rust implementation module (src/rs/vertebra-py/src/headers.rs)"
  - id: src-vertebra-py-src-asgi-rs
    resource: repo:src/rs/vertebra-py/src/asgi/mod.rs
    title: "Rust ASGI module root and submodule exports (src/rs/vertebra-py/src/asgi/mod.rs)"
  - id: src-vertebra-py-src-asgi-batch-rs
    resource: repo:src/rs/vertebra-py/src/asgi/batch.rs
    title: "PyIter_Send batch stepper, PyOnceLock running-loop lookup, and 4-tuple native error metadata (src/rs/vertebra-py/src/asgi/batch.rs)"
  - id: src-vertebra-py-src-asgi-finalize-rs
    resource: repo:src/rs/vertebra-py/src/asgi/finalize.rs
    title: "msgspec.Struct fast-path finalization, cached JSONSerializer._encoder.encode, and ProtocolFinalizer::Native (src/rs/vertebra-py/src/asgi/finalize.rs)"
  - id: src-vertebra-py-src-asgi-scope-rs
    resource: repo:src/rs/vertebra-py/src/asgi/scope.rs
    title: "Lazy AsgiScope with Option lookups and single-pass materialization (src/rs/vertebra-py/src/asgi/scope.rs)"
  - id: src-vertebra-py-src-broker-rs
    resource: repo:src/rs/vertebra-py/src/broker.rs
    title: "LeaseBroker lock-free try_acquire fast path before py.detach (src/rs/vertebra-py/src/broker.rs)"
  - id: src-vertebra-py-src-msgspec-bridge-rs
    resource: repo:src/rs/vertebra-py/src/msgspec_bridge/mod.rs
    title: "Weakref-keyed decoder and validator caches (src/rs/vertebra-py/src/msgspec_bridge/mod.rs)"
  - id: src-vertebra-py-src-db-rs
    resource: repo:src/rs/vertebra-py/src/db/cursor.rs
    title: "ArrowCursor SHM IPC read GIL detachment (src/rs/vertebra-py/src/db/cursor.rs)"
  - id: src-vertebra-py-src-wsgi-environ-rs
    resource: repo:src/rs/vertebra-py/src/wsgi/environ.rs
    title: "Rust implementation module (src/rs/vertebra-py/src/wsgi/environ.rs)"
  - id: src-vertebra-py-src-wsgi-input-rs
    resource: repo:src/rs/vertebra-py/src/wsgi/input.rs
    title: "Rust implementation module (src/rs/vertebra-py/src/wsgi/input.rs)"
  - id: src-vertebra-py-src-wsgi-runner-rs
    resource: repo:src/rs/vertebra-py/src/wsgi/runner.rs
    title: "Rust implementation module (src/rs/vertebra-py/src/wsgi/runner.rs)"
  - id: src-vertebra-py-src-rsgi-scope-rs
    resource: repo:src/rs/vertebra-py/src/rsgi/scope.rs
    title: "Rust implementation module (src/rs/vertebra-py/src/rsgi/scope.rs)"
  - id: src-vertebra-py-src-rsgi-http-rs
    resource: repo:src/rs/vertebra-py/src/rsgi/http.rs
    title: "Rust implementation module (src/rs/vertebra-py/src/rsgi/http.rs)"
  - id: src-vertebra-py-src-webtransport-rs
    resource: repo:src/rs/vertebra-py/src/webtransport.rs
    title: "WebTransport PyO3 bindings and PyBuffer copy helper (src/rs/vertebra-py/src/webtransport.rs)"
  - id: src-vertebra-py-src-errors-rs
    resource: repo:src/rs/vertebra-py/src/errors.rs
    title: "Rust implementation module (src/rs/vertebra-py/src/errors.rs)"
  - id: src-vertebra-http-src-main-rs
    resource: repo:src/rs/vertebra-http/src/main.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/main.rs)"
  - id: src-vertebra-storage-src-lib-rs
    resource: repo:src/rs/vertebra-storage/src/lib.rs
    title: "Storage PyO3 completion bridge drainer attribute (src/rs/vertebra-storage/src/lib.rs)"
  - id: src-vertebra-db-src-py-async-rs
    resource: repo:src/rs/vertebra-db/src/py_async.rs
    title: "Rust implementation module (src/rs/vertebra-db/src/py_async.rs)"
  - id: src-vertebra-bigquery-src-lib-rs
    resource: repo:src/rs/vertebra-bigquery/src/lib.rs
    title: "Rust implementation module (src/rs/vertebra-bigquery/src/lib.rs)"
  - id: src-vertebra-spanner-src-lib-rs
    resource: repo:src/rs/vertebra-spanner/src/lib.rs
    title: "Rust implementation module (src/rs/vertebra-spanner/src/lib.rs)"
  - id: src-vertebra-postgres-src-lib-rs
    resource: repo:src/rs/vertebra-postgres/src/lib.rs
    title: "Rust implementation module (src/rs/vertebra-postgres/src/lib.rs)"
  - id: src-vertebra-postgres-src-replication-mod-rs
    resource: repo:src/rs/vertebra-postgres/src/replication/mod.rs
    title: "PostgreSQL native replication bridge (src/rs/vertebra-postgres/src/replication/mod.rs)"
  - id: src-vertebra-postgres-src-replication-supervisor-rs
    resource: repo:src/rs/vertebra-postgres/src/replication/supervisor.rs
    title: "PostgreSQL replication supervisor and delivery leases (src/rs/vertebra-postgres/src/replication/supervisor.rs)"
  - id: src-vertebra-postgres-src-async-client-rs
    resource: repo:src/rs/vertebra-postgres/src/async_client.rs
    title: "PostgreSQL async client and PendingDeliveryGuard listener bridge (src/rs/vertebra-postgres/src/async_client.rs)"
  - id: src-vertebra-pyi
    resource: repo:src/py/vertebra/_vertebra/__init__.pyi
    title: "Native _vertebra extension type stubs (src/py/vertebra/_vertebra/__init__.pyi)"
---

# PyO3 0.30.1 FFI & GIL Discipline

<!-- truth: start -->
- All 17 PyO3 extension crates declare `#[pymodule(gil_used = false)]` (16 companions export `#[pymodule(name = "_native", gil_used = false)]` under `vertebra.build._native`, `vertebra.storage._native`, or `vertebra.db.adapters.<engine>._native` while retaining unique Cargo `[lib] name = "_<pkg>"`) and maintain `.pyi` stub parity across `src/py/vertebra/_vertebra/__init__.pyi`, `src/py/vertebra/_vertebra/_testing.pyi`, and nested `src/py/vertebra/{build,storage,db/adapters/<engine>}/_native.pyi` (omitting `__new__` on non-instantiable classes, typing buffers as `collections.abc.Buffer`, and avoiding `Any` on concrete signatures).
- Blocking ring, condition, I/O, and SHM-mapping calls release the GIL via `py.detach(|| ...)`. `submit_batch_raw` pre-extracts batch items under the GIL and acquires `SHM_RESPONSE_LOCK` once per SHM batch. Large payloads and blocking retries on a full ring run detached. `LeaseBroker.try_acquire` / `try_acquire_in` attempt a lock-free checkout before calling `py.detach`; writable (`!readonly()`) or non-contiguous `PyBuffer<u8>` inputs copy via `to_vec(py)` and drop before `py.detach`.
- `Headers` (`HeadersBacking::Snapshot`), `AsgiScope`, and `WsgiEnviron` keep zero-copy snapshot views, return `Option` from internal lookups (`get_item_opt`) to avoid exception-driven control flow, populate lists via direct `PyList_New`, and materialize ASGI/WSGI mappings in a single pass with canonical `HTTP_*` extras deduplication.
- Non-GC hot-path `#[pyclass]` types gate `freelist = 128` behind `#[cfg_attr(not(Py_GIL_DISABLED), ...)]` and keep `immutable_type`. Cyclic-GC types (`RequestTask`, `CachedCallableBox`) implement `__traverse__`/`__clear__` without `freelist`; decoder caches store `PyWeakrefReference` pairs; `Request` anchors `PyBuffer_FillInfo` with borrowed `slf.as_ptr()`.
- `drive_native_batch` caches `asyncio._get_running_loop` in a `PyOnceLock`, carries lazy 4-tuple `ProtocolFinalizer::Native { error_meta, .. }`, fast-paths `msgspec.Struct` special-return checks on `raw.get_type()`, and invokes `JSONSerializer._encoder.encode` directly.
- `vertebra-core::py_async` provides the Tokio completion bridge; each extension supplies a distinct `drainer_attr` name, transfers `ArrowCursor` mappings through producer-owned `vertebra.ShmCapsule` callbacks without calling `Python::attach` on Tokio threads, and returns `ReadyAwaitable` (`ready_ok` / `ready_err`) for zero-I/O async methods.
- `msgspec_bridge/` probes a 128-slot thread-local L1 and a shared L2 with 16 `RwLock` shards (non-weak-referenceable targets use a bounded 256-entry LRU), supports compound and `__get_pydantic_core_schema__` Pydantic targets plus cached batch `pydantic_list_validate_python` (traversed in `CachedCallableBox::__traverse__`), and uses `dict_get_item_ref` (`PyDict_GetItemRef` on `3.13+`, `PyDict_GetItemWithError` + `Py_NewRef` on `3.12`) for free-threaded dict projection [^cache-dto].
- `ColumnPermutationPlan` enables positional `Identity` and `Permuted` vectorcall for `msgspec.Struct` (`!kw_only`) and verified-safe (`positional_safe`) `@dataclass` and `@attrs.define` classes, and unpacks SQLAlchemy `BaseRow` (`Row` / `RowMapping` `_data` tuples) via `BaseRowPlan`; `PyList` snapshots run inside `with_critical_section` on `Py_GIL_DISABLED` [^cache-dto].
- `orm_to_struct_vectorcall` (and `TypeCodecPlan.orm_to_struct`) uses a 16-shard weakref-guarded `ORM_PLAN_CACHE` (`OrmExtractionPlan`), classifying scalar `ColumnProperty` / `DeferredAttribute` fields as `DictFirstScalar` / `DictFirstPlain` and `RelationshipProperty` / dynamic descriptors as `GetAttr` / `GetAttrDjangoRelation`, accepts general Python iterables, and enforces `no_lazy_load=True` by raising `LazyLoadError(RuntimeError, VertebraError)` before lazy queries fire [^src-vertebra-py-src-msgspec-bridge-rs][^src-vertebra-py-src-errors-rs].
- `encode_json_param` caches the Python JSON encoder in a `PyOnceLock`. `RawBytesCapsule` transfers ownership of projected bytes across extension boundaries [^json-bind][^capsule-wire].
- `spawn_blocking_completion` takes two hops. A blocking worker executes the operation and enqueues its result. The event loop runs `CompletionDrainer` to resolve the Python future [^blocking-db].
- `Request.parse_multipart` and module-level `parse_multipart_body` copy or read request body bytes, run `vertebra_core::multipart::parse_multipart_body_sync` inside `py.detach`, materialize `(name, filename, content_type, value, is_file)` tuples (`str` for UTF-8 text fields, `bytes` for files or non-UTF-8 parts), and map limit or boundary errors to `ValueError` [^src-vertebra-py-parse-multipart][^src-vertebra-core-src-multipart-rs].
<!-- truth: end -->

All 17 PyO3 extensions (`vertebra._vertebra`[^src-vertebra-py-src-lib-rs], `vertebra.build._native`, `vertebra.storage._native`[^src-vertebra-storage-src-lib-rs], and the 14 `vertebra.db.adapters.<engine>._native` drivers including `bigquery`[^src-vertebra-bigquery-src-lib-rs], `databricks`, `db2`, `duckdb`, `mongodb`, `mssql`, `mysql`, `oracle`, `postgres`[^src-vertebra-postgres-src-lib-rs], `redis`, `spanner`[^src-vertebra-spanner-src-lib-rs], `sqlite`, `sybase`, and `valkey`) use PyO3 0.30.1 (`Bound<'py, T>` API) and declare `#[pymodule(gil_used = false)]` (with `name = "_native"` on all 16 companions while preserving unique Cargo `[lib] name = "_<pkg>"` so shared `CARGO_TARGET_DIR` builds never collide) so importing them under free-threaded Python leaves the GIL disabled. Keep that attribute on every new `#[pymodule]`.

## GIL Release, Inline Writes & Buffer Discipline

- **Detach Around Blocking Work**: Any entrypoint blocking on a ring, condition, filesystem, or SHM mapping must call `py.detach(|| ...)`. [`Response::from_file`](../../../../../src/rs/vertebra-py/src/response.rs)[^src-vertebra-py-src-response-rs] validates `offset.checked_add(length)` before detaching, and [`ArrowCursor::read_ipc_from_shm`](../../../../../src/rs/vertebra-py/src/db/cursor.rs)[^src-vertebra-py-src-db-rs] runs `shm_open`/`mmap`/copy inside `py.detach`.
- `submit_batch_raw_shm` extracts Python values before acquiring the SHM lock and releases it during full-ring retries [^wire-submit].
- **Lock-Free `LeaseBroker` Fast Path**: [`LeaseBroker.try_acquire`](../../../../../src/rs/vertebra-py/src/broker.rs)[^src-vertebra-py-src-broker-rs] and `try_acquire_in` attempt a lock-free checkout against the SHM lease table while attached and fall back to `py.detach` only when contention or waiting requires blocking.
- `with_buffer_slice` borrows contiguous, read-only bytes while attached. Copy writable or strided inputs before detaching [^wire-submit].
- **Exact-Type Bind Extraction**: Database parameter extractors test exact `tuple`, `list`, and `dict` types before falling back to sequence/mapping protocols, returning empty containers without allocating.
- **GIL-Released Multipart Parsing**: [`Request.parse_multipart` and `parse_multipart_body`](../../../../../src/rs/vertebra-py/src/request.rs)[^src-vertebra-py-parse-multipart] accept `max_fields=128`, `max_file_size=16_777_216`, and `max_total_size=33_554_432` (declared in [`_vertebra/__init__.pyi`](../../../../../src/py/vertebra/_vertebra/__init__.pyi)[^src-vertebra-pyi] with `body: Buffer`). `parse_multipart_body` extracts `PyBytes` or `PyBuffer` bytes under the GIL while `Request.parse_multipart` scans `batch.headers_raw(index)` for `Content-Type` and clones `batch.body_bytes_owned(index)` inside `py.detach`; both call [`parse_multipart_body_sync`](../../../../../src/rs/vertebra-core/src/multipart.rs)[^src-vertebra-core-src-multipart-rs] detached (`futures::executor::block_on` without a Tokio runtime), allocate Python `str`/`bytes` tuples only after reattaching, and map `TooManyFields` / `FileTooLarge` / `TotalSizeTooLarge` to `ValueError("multipart_limit: ...")` and `MissingBoundary` / `Malformed` to `ValueError`.

`get_batch` polls first. On a miss it detaches for the timed wait and converts a returned snapshot with `RequestBatch::new`.

## Single `_vertebra` Module When Embedding

`vertebra-server` links `vertebra-py` statically. [`main.rs`](../../../../../src/rs/vertebra-http/src/main.rs)[^src-vertebra-http-src-main-rs] calls `append_to_inittab!(pymodule_init)` before the first `Python::attach`, and worker init aliases `sys.modules["vertebra._vertebra"] = sys.modules["_vertebra"]` before importing Vertebra Python modules. Without this, Python loads the wheel's `_vertebra*.so` with uninitialized `BRIDGE` and `SHM_TRANSPORT` static globals.

## Class Flags, GC, Buffer Anchoring & `.pyi` Parity

- **Conditional `freelist` vs. Cyclic GC**: Hot-path non-GC `#[pyclass]` types gate `freelist = 128` behind `#[cfg_attr(not(Py_GIL_DISABLED), ...)]` because PyO3 guards `freelist` with a global mutex under free-threaded Python. Keep `immutable_type` (`Py_TPFLAGS_IMMUTABLETYPE`) for JIT/inline-cache specialization. Cyclic-GC types ([`RequestTask`](../../../../../src/rs/vertebra-py/src/asgi/request_task.rs)[^src-vertebra-py-src-asgi-rs], [`CachedCallableBox`](../../../../../src/rs/vertebra-py/src/msgspec_bridge/dispatch.rs)[^src-vertebra-py-src-msgspec-bridge-rs]) implement `__traverse__` and `__clear__` without `freelist`.
- **Weakref Type Caches & `msgspec_bridge/` Hydration**: [`msgspec_bridge/`](../../../../../src/rs/vertebra-py/src/msgspec_bridge/mod.rs)[^src-vertebra-py-src-msgspec-bridge-rs] stores `WeakCacheEntry` weakref pairs pointing to a `CachedCallableBox` on the target type and verifies pointer identity on lookup so dynamic types collect without ABA reuse. `TypeDispatchEntry` supports compound (`is_pydantic_schema_type`) and `__get_pydantic_core_schema__` Pydantic targets via cached `get_pydantic_type_adapter` (`get_or_init_pydantic_validate_json`, plus `pydantic_list_validate_python` traced in `CachedCallableBox::__traverse__` for single-call batch validation in `hydrate_rows_vectorcall`), and sets `positional_safe` for `msgspec.Struct` (`!kw_only`) plus verified-safe `@dataclass` and `@attrs.define` classes so `ColumnPermutationPlan` uses positional `Identity`/`Permuted` vectorcall. `hydrate_single_item` uses `dict_get_item_ref` (`PyDict_GetItemRef` under `#[cfg(Py_3_13)]`, `PyDict_GetItemWithError` + `Py_NewRef` + RAII decref on `3.12`) for zero-copy projected `PyDict` extraction and caches `BaseRowPlan` (`BaseRowBatchCache`) across consecutive SQLAlchemy `BaseRow` (`Row` / `RowMapping`) rows to unpack `_data` tuples directly by index. `orm_to_struct_vectorcall` accepts general Python iterables, caches `OrmExtractionPlan` in the 16-shard weakref-guarded `ORM_PLAN_CACHE` (classifying `ColumnProperty` / `DeferredAttribute` as `DictFirstScalar` / `DictFirstPlain` while strictly keeping `RelationshipProperty` on `GetAttr` / `GetAttrDjangoRelation`), and raises `LazyLoadError(RuntimeError, VertebraError)` (`errors.rs`[^src-vertebra-py-src-errors-rs], `_vertebra/__init__.pyi`[^src-vertebra-pyi]) when `no_lazy_load=True` encounters unloaded or deferred attributes.
- **Anchored Zero-Copy Buffer Protocol**: [`Request`](../../../../../src/rs/vertebra-py/src/request.rs)[^src-vertebra-py-src-request-rs] passes borrowed `slf.as_ptr()` to `PyBuffer_FillInfo` (which calls `Py_XNewRef` internally to pin `Arc<BatchSnapshot>` until `memoryview` release). [`WsgiInput::from_snapshot`](../../../../../src/rs/vertebra-py/src/wsgi/input.rs)[^src-vertebra-py-src-wsgi-input-rs] similarly pins `Arc<BatchSnapshot>`.
- **Python 3.15 C-API & Interning**: Use `PyBytes::new_with` (PEP 782 `PyBytesWriter`) to fill bytes in place. [`vertebra-py/build.rs`](../../../../../src/rs/vertebra-py/build.rs)[^src-vertebra-py-build-rs] enables `pyo3_build_config::use_pyo3_cfgs()`, gating `PyFrozenDict::empty` and `PyUnstable_SetImmortal` under `#[cfg(Py_3_15)]`. Use `pyo3::intern!` for fixed header/scope/environ keys ([`headers.rs`](../../../../../src/rs/vertebra-py/src/headers.rs)[^src-vertebra-py-src-headers-rs], [`rsgi/scope.rs`](../../../../../src/rs/vertebra-py/src/rsgi/scope.rs)[^src-vertebra-py-src-rsgi-scope-rs], [`wsgi/environ.rs`](../../../../../src/rs/vertebra-py/src/wsgi/environ.rs)[^src-vertebra-py-src-wsgi-environ-rs]) and `PyOnceLock` for cached exception types ([`errors.rs`](../../../../../src/rs/vertebra-py/src/errors.rs)[^src-vertebra-py-src-errors-rs]).
- **Zero-Copy `Headers` Snapshots, `Option` Lookups & Single-Pass Scope/Environ Materialization**: [`Headers`](../../../../../src/rs/vertebra-py/src/headers.rs)[^src-vertebra-py-src-headers-rs] wraps `HeadersBacking::Snapshot { batch, index }` (avoiding upfront `Vec<u8>` header copies on request access), fills Python lists directly with `ffi::PyList_New`, and returns `Option` on missing keys instead of constructing and catching `KeyError`. [`AsgiScope`](../../../../../src/rs/vertebra-py/src/asgi/scope.rs)[^src-vertebra-py-src-asgi-scope-rs] and [`WsgiEnviron`](../../../../../src/rs/vertebra-py/src/wsgi/environ.rs)[^src-vertebra-py-src-wsgi-environ-rs] similarly route `get`/`pop`/`__getitem__` through `Option`-returning `get_item_opt` and materialize `keys()`/`values()`/`items()`/`copy()` in a single pass with canonical `HTTP_*` extras deduplication.
- **Batch Coroutine, Finalizer & WSGI Drivers**: [`drive_asgi_batch` / `drive_native_batch`](../../../../../src/rs/vertebra-py/src/asgi/batch.rs)[^src-vertebra-py-src-asgi-batch-rs] and [`drive_rsgi_batch`](../../../../../src/rs/vertebra-py/src/rsgi/http.rs)[^src-vertebra-py-src-rsgi-http-rs] open a `RequestTaskScope` and step coroutines inside `RequestTask` via `PyIter_Send` (recycled on `PYGEN_RETURN` when unreferenced on GIL builds, suspended directly on `PYGEN_NEXT`, `ASYNCIO_GET_RUNNING_LOOP` `PyOnceLock`-cached `asyncio._get_running_loop` lookup, and RSGI reusing `EmptyAwaitable`/`ValueAwaitable`). Native async batches accept 4-tuples carrying optional `ProtocolFinalizer::Native { error_meta, .. }` metadata lazily so error logging only touches method/path strings on failure; [`finalize.rs`](../../../../../src/rs/vertebra-py/src/asgi/finalize.rs)[^src-vertebra-py-src-asgi-finalize-rs] fast-paths `msgspec.Struct` special-return inspection (`MSGSPEC_STRUCT_TYPE` checking `to_fastpath_tuple`/`iter_tasks` on `raw.get_type()`) and binds `JSONSerializer.default()._encoder.encode` directly in `ENCODE_JSON_BYTES_FN`. [`drive_wsgi_batch`](../../../../../src/rs/vertebra-py/src/wsgi/runner.rs)[^src-vertebra-py-src-wsgi-runner-rs] drives WSGI batches inline over lazy `WsgiEnviron` and `PreparedRawBody::PyBytes`.
- **Stub Parity (`_vertebra/__init__.pyi` and `_testing.pyi`)**: [`_vertebra/__init__.pyi`](../../../../../src/py/vertebra/_vertebra/__init__.pyi)[^src-vertebra-pyi] (with internal test helpers in `src/py/vertebra/_vertebra/_testing.pyi`) omits `__new__` on non-instantiable classes, types buffer arguments as `collections.abc.Buffer`, and avoids `Any` where Rust types are concrete so `mypy.stubtest` and `pyright` stay clean.

## Shared `py_async` Bridge & Cross-Extension Ownership

- **Completed Awaitables**: Zero-I/O async methods (such as buffered cursor `fetchone`/`fetchmany`/`fetchall`/`close`) return `ReadyAwaitable` (`ready_ok` / `ready_err` from [`vertebra_core::py_async`](../../../../../src/rs/vertebra-core/src/py_async/mod.rs)[^src-vertebra-core-src-py-async-rs]) without spawning a Tokio task; stubs keep `Awaitable[T]`.
- **Ready-or-Spawn Awaitables**: Stream readers that a Tokio task fills (`ProviderStream.next_batch`, `HttpResponseStream.next_chunk` and `next_events` in [`provider_stream.rs`](../../../../../src/rs/vertebra-py/src/provider_stream.rs) and [`http_client.rs`](../../../../../src/rs/vertebra-py/src/http_client.rs)) check the shared queue under a `std::sync::Mutex` first and return `ready_ok` / `ready_err` when data is queued; only an empty queue spawns one waiter task. Python objects are built in the completion mapper on the loop thread.
- **Single-Consumer Streams**: A stream object allows one pending await. An `AtomicBool` claimed before the ready check and released by a guard dropped inside the waiter future (so cancellation releases it) makes a second concurrent await raise `RuntimeError`. Clients keep only `Arc` state and no loop, so one client serves every event loop.
- **Per-Loop Completion Drainers**: `vertebra_core::py_async` (feature `pyo3`, no `extension-module`) is re-exported by [`vertebra_py`](../../../../../src/rs/vertebra-py/src/lib.rs)[^src-vertebra-py-src-lib-rs], [`vertebra_storage`](../../../../../src/rs/vertebra-storage/src/lib.rs), and [`vertebra_db::py_async`](../../../../../src/rs/vertebra-db/src/py_async.rs)[^src-vertebra-db-src-py-async-rs]. Tokio worker threads never call `Python::attach`; completions enqueue onto a per-loop `AsyncCompletionQueue` drained via `loop.add_reader`, mapping worker panics to `TaskPanicError` and wiring Python `Future` cancellation to Tokio `AbortHandle` (`_TaskCanceller`). Ordered PostgreSQL replication ([`replication/mod.rs`](../../../../../src/rs/vertebra-postgres/src/replication/mod.rs)[^src-vertebra-postgres-src-replication-mod-rs], [`supervisor.rs`](../../../../../src/rs/vertebra-postgres/src/replication/supervisor.rs)[^src-vertebra-postgres-src-replication-supervisor-rs]) and listener delivery ([`async_client.rs`](../../../../../src/rs/vertebra-postgres/src/async_client.rs)[^src-vertebra-postgres-src-async-client-rs]) use `spawn_rust_db_task_with_attr_and_future` / `_and_cancel` with delivery guards.
- **Independent `cdylib` Globals**: Because linking an `rlib` into separate `cdylib` extensions creates distinct static globals per extension, give each extension a unique `drainer_attr` (`_vertebra_core_completion_drainer`, `_vertebra_storage_drainer`, `_vertebra_postgres_completion_drainer`, etc.) and resolve canonical exceptions and `ArrowCursor` through `vertebra._vertebra`.
- **Producer-Owned Arrow Capsules**: Transfer SHM Arrow mappings through `construct_py_arrow_cursor` and the named C-ABI capsule so `drop_fn` and `unlink_fn` run in the producing extension's allocator. See [extension boundaries](../../architecture/worker/pyo3-ffi-and-batch-dispatch.md#database--storage-extension-boundaries) and [runtime gotchas](../../gotchas/pyo3-and-python-runtime.md#cross-extension-arrow-capsules-and-release).

[^src-vertebra-core-src-py-async-rs]: `src/rs/vertebra-core/src/py_async/mod.rs` — Shared PyO3 Tokio completion bridge (`src/rs/vertebra-core/src/py_async/mod.rs`).
[^src-vertebra-py-build-rs]: `src/rs/vertebra-py/build.rs` — Rust implementation module (src/rs/vertebra-py/build.rs).
[^src-vertebra-py-src-lib-rs]: `src/rs/vertebra-py/src/lib.rs` — Rust implementation module (src/rs/vertebra-py/src/lib.rs).
[^src-vertebra-py-src-transport-rs]: `src/rs/vertebra-py/src/transport/mod.rs` — Rust implementation module (src/rs/vertebra-py/src/transport/mod.rs).
[^src-vertebra-py-src-request-rs]: `src/rs/vertebra-py/src/request.rs` — Rust implementation module (src/rs/vertebra-py/src/request.rs).
[^src-vertebra-py-parse-multipart]: `src/rs/vertebra-py/src/request.rs::parse_multipart_body` — GIL-released PyO3 multipart parser entrypoints (`parse_multipart_body` and `Request.parse_multipart`).
[^src-vertebra-core-src-multipart-rs]: `src/rs/vertebra-core/src/multipart.rs::parse_multipart_body_sync` — Runtime-free `multer 3.1.0` multipart parser in `vertebra-core`.
[^src-vertebra-py-src-response-rs]: `src/rs/vertebra-py/src/response.rs` — Rust implementation module (src/rs/vertebra-py/src/response.rs).
[^src-vertebra-py-src-headers-rs]: `src/rs/vertebra-py/src/headers.rs` — Rust implementation module (src/rs/vertebra-py/src/headers.rs).
[^src-vertebra-py-src-asgi-rs]: `src/rs/vertebra-py/src/asgi/mod.rs` — Rust ASGI module root and submodule exports (src/rs/vertebra-py/src/asgi/mod.rs).
[^src-vertebra-py-src-asgi-batch-rs]: `src/rs/vertebra-py/src/asgi/batch.rs` — PyIter_Send batch stepper, PyOnceLock running-loop lookup, and 4-tuple native error metadata (src/rs/vertebra-py/src/asgi/batch.rs).
[^src-vertebra-py-src-asgi-finalize-rs]: `src/rs/vertebra-py/src/asgi/finalize.rs` — msgspec.Struct fast-path finalization, cached JSONSerializer._encoder.encode, and ProtocolFinalizer::Native (src/rs/vertebra-py/src/asgi/finalize.rs).
[^src-vertebra-py-src-asgi-scope-rs]: `src/rs/vertebra-py/src/asgi/scope.rs` — Lazy AsgiScope with Option lookups and single-pass materialization (src/rs/vertebra-py/src/asgi/scope.rs).
[^src-vertebra-py-src-broker-rs]: `src/rs/vertebra-py/src/broker.rs` — LeaseBroker lock-free try_acquire fast path before py.detach (src/rs/vertebra-py/src/broker.rs).
[^src-vertebra-py-src-msgspec-bridge-rs]: `src/rs/vertebra-py/src/msgspec_bridge/mod.rs` — Weakref-keyed decoder and validator caches (src/rs/vertebra-py/src/msgspec_bridge/mod.rs).
[^src-vertebra-py-src-db-rs]: `src/rs/vertebra-py/src/db/cursor.rs` — ArrowCursor SHM IPC read GIL detachment (src/rs/vertebra-py/src/db/cursor.rs).
[^src-vertebra-py-src-wsgi-environ-rs]: `src/rs/vertebra-py/src/wsgi/environ.rs` — Rust implementation module (src/rs/vertebra-py/src/wsgi/environ.rs).
[^src-vertebra-py-src-wsgi-input-rs]: `src/rs/vertebra-py/src/wsgi/input.rs` — Rust implementation module (src/rs/vertebra-py/src/wsgi/input.rs).
[^src-vertebra-py-src-wsgi-runner-rs]: `src/rs/vertebra-py/src/wsgi/runner.rs` — Rust implementation module (src/rs/vertebra-py/src/wsgi/runner.rs).
[^src-vertebra-py-src-rsgi-scope-rs]: `src/rs/vertebra-py/src/rsgi/scope.rs` — Rust implementation module (src/rs/vertebra-py/src/rsgi/scope.rs).
[^src-vertebra-py-src-rsgi-http-rs]: `src/rs/vertebra-py/src/rsgi/http.rs` — Rust implementation module (src/rs/vertebra-py/src/rsgi/http.rs).
[^src-vertebra-py-src-webtransport-rs]: `src/rs/vertebra-py/src/webtransport.rs` — WebTransport PyO3 bindings and PyBuffer copy helper (src/rs/vertebra-py/src/webtransport.rs).
[^src-vertebra-py-src-errors-rs]: `src/rs/vertebra-py/src/errors.rs` — Rust implementation module (src/rs/vertebra-py/src/errors.rs).
[^src-vertebra-http-src-main-rs]: `src/rs/vertebra-http/src/main.rs` — Rust implementation module (src/rs/vertebra-http/src/main.rs).
[^src-vertebra-storage-src-lib-rs]: `src/rs/vertebra-storage/src/lib.rs` — Storage PyO3 completion bridge drainer attribute (src/rs/vertebra-storage/src/lib.rs).
[^src-vertebra-db-src-py-async-rs]: `src/rs/vertebra-db/src/py_async.rs` — Rust implementation module (src/rs/vertebra-db/src/py_async.rs).
[^src-vertebra-bigquery-src-lib-rs]: `src/rs/vertebra-bigquery/src/lib.rs` — Rust implementation module (src/rs/vertebra-bigquery/src/lib.rs).
[^src-vertebra-spanner-src-lib-rs]: `src/rs/vertebra-spanner/src/lib.rs` — Rust implementation module (src/rs/vertebra-spanner/src/lib.rs).
[^src-vertebra-postgres-src-lib-rs]: `src/rs/vertebra-postgres/src/lib.rs` — Rust implementation module (src/rs/vertebra-postgres/src/lib.rs).
[^src-vertebra-postgres-src-replication-mod-rs]: `src/rs/vertebra-postgres/src/replication/mod.rs` — PostgreSQL native replication bridge (src/rs/vertebra-postgres/src/replication/mod.rs).
[^src-vertebra-postgres-src-replication-supervisor-rs]: `src/rs/vertebra-postgres/src/replication/supervisor.rs` — PostgreSQL replication supervisor and delivery leases (src/rs/vertebra-postgres/src/replication/supervisor.rs).
[^src-vertebra-postgres-src-async-client-rs]: `src/rs/vertebra-postgres/src/async_client.rs` — PostgreSQL async client and PendingDeliveryGuard listener bridge (src/rs/vertebra-postgres/src/async_client.rs).
[^src-vertebra-pyi]: `src/py/vertebra/_vertebra/__init__.pyi` - Native `_vertebra` extension type stubs (internal test helpers live in `src/py/vertebra/_vertebra/_testing.pyi`).
[^cache-dto]: `src/rs/vertebra-py/src/msgspec_bridge/dispatch.rs::ColumnPermutationPlan` — Decoder lookup and DTO projection.
[^wire-submit]: `src/rs/vertebra-py/src/transport/submit.rs::submit_batch_raw` — Batch response handoff.
[^capsule-wire]: `src/rs/vertebra-db/src/py_async.rs::RawBytesCapsule` — Buffer ownership transfer between extensions.
[^blocking-db]: `src/rs/vertebra-core/src/py_async/mod.rs::spawn_blocking_completion` — Blocking tasks and loop completion.
[^json-bind]: `src/rs/vertebra-db/src/py_cursor.rs::encode_json_param` — Cached JSON bind encoder.
