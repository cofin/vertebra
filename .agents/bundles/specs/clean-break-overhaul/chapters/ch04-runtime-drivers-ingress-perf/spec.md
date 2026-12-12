---
type: Spec
parent_flow: clean-break-overhaul
chapter_id: ch04-runtime-drivers-ingress-perf
title: "Runtime, Drivers, Storage, Ingress, Dispatch, and Benchmark Performance"
description: "Land measured performance optimizations and clean-break runtime wins across DuckDB, SQLite, Oracle async hand-offs, object storage, HTTP ingress, SHM transport, Python dispatch, native protocol hooks, benchmarks, and free-threaded padding."
status: stable
state: planned
planning_status: complete
depends_on_chapters:
  - ch01-wire-routing-discovery
  - ch03-sqlspec-data-plane
replan_trigger: null
current_task: ch04:t01
planning_quality: standard
planning_degraded_reason: null
kind: Spec
parent_prd: null
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
last_reviewed_commit: null
created_at: "2026-12-12T17:15:00Z"
tags:
  - performance
  - drivers
  - storage
  - ingress
  - dispatch
  - benchmarks
sources:
  - id: perf-research
    resource: repo:.agents/bundles/specs/clean-break-overhaul/research/performance-headroom_20261211.md
    title: "Primary-Source Audit: Non-Breaking Performance and Cleanup Headroom"
  - id: alloc-research
    resource: repo:.agents/bundles/specs/clean-break-overhaul/research/allocator-override_20261211.md
    title: "Primary-Source Audit: Allocator Override for Tokio Paths and DuckDB"
  - id: duckdb-exec
    resource: repo:src/rs/vertebra-duckdb/src/exec.rs::query_rows_on_conn
    title: "DuckDB driver statement execution and Arrow bulk loaders"
  - id: duckdb-inner
    resource: repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner
    title: "DuckDB worker pool, transactions, and session bootstrap"
  - id: duckdb-sql
    resource: repo:src/rs/vertebra-duckdb/src/sql.rs::is_mutating_sql
    title: "DuckDB SQL classification and statement splitting"
  - id: duckdb-bench
    resource: repo:tools/benchmarks/adapters/sql/duckdb.py::capture_duckdb_report
    title: "DuckDB adapter benchmark capture"
  - id: sqlite-worker
    resource: repo:src/rs/vertebra-sqlite/src/worker.rs::WorkerSlot
    title: "SQLite worker connection state and query execution"
  - id: sqlite-value
    resource: repo:src/rs/vertebra-sqlite/src/value.rs::QueryResult
    title: "SQLite row materialization into Python objects"
  - id: sqlite-client
    resource: repo:src/rs/vertebra-sqlite/src/client.rs::AsyncSQLiteClient
    title: "SQLite async client hand-offs and pipeline dispatch"
  - id: db-py-cursor
    resource: repo:src/rs/vertebra-db/src/py_cursor.rs::PlanLruCache
    title: "Shared database cursor LRU cache"
  - id: driver-common
    resource: repo:src/py/vertebra/db/driver/_common.py::_acquire_pid_lease
    title: "Python driver PID-lease helpers"
  - id: core-py-async
    resource: repo:src/rs/vertebra-core/src/py_async.rs::CompletionDrainer
    title: "Shared Rust-to-Python async completion bridge"
  - id: oracle-client
    resource: repo:src/rs/vertebra-oracle/src/client/py.rs::enqueue_notification
    title: "Oracle async blocking bridge"
  - id: oracle-pool
    resource: repo:src/rs/vertebra-oracle/src/pool.rs::AsyncOraclePool
    title: "Oracle async pool blocking operations"
  - id: storage-store
    resource: repo:src/py/vertebra/storage/_store.py::_BaseObjectStore
    title: "Python local and cloud object storage wrapper"
  - id: storage-engine
    resource: repo:src/rs/vertebra-storage/src/store/engine.rs::ObjectStoreEngine
    title: "Rust object storage runtime and local or memory backends"
  - id: http-server
    resource: repo:src/rs/vertebra-http/src/server.rs::IdleTimeoutStream
    title: "HTTP ingress connection stream wrapper"
  - id: http-compression
    resource: repo:src/rs/vertebra-http/src/compression.rs::CompressionOffloadConfig
    title: "Native HTTP response compression offload"
  - id: http-tls
    resource: repo:src/rs/vertebra-http/src/tls.rs::strip_untrusted_proxy_headers
    title: "Untrusted proxy header stripping"
  - id: http-response
    resource: repo:src/rs/vertebra-http/src/response.rs::encode_header_map_compact
    title: "Compact header encoding and access log capture"
  - id: core-transport
    resource: repo:src/rs/vertebra-core/src/transport/mod.rs::encode_path_params
    title: "Path parameter encoding and snapshot string readers"
  - id: ring-pair
    resource: repo:src/rs/vertebra-core/src/transport/ring_pair.rs::TieredRingSet
    title: "Shared-memory response rings"
  - id: py-transport
    resource: repo:src/rs/vertebra-py/src/transport.rs::ShmResponseGuard
    title: "PyO3 shared-memory response guard and submission hooks"
  - id: py-request
    resource: repo:src/rs/vertebra-py/src/request.rs::Request
    title: "PyO3 Request view and wire string readers"
  - id: params-request
    resource: repo:src/py/vertebra/framework/params/_request.py::_parse_query_dict
    title: "HTTP query string parser"
  - id: mw-builtin
    resource: repo:src/py/vertebra/framework/middleware/_builtin.py::CompressionMiddleware
    title: "Python response compression middleware"
  - id: di-context
    resource: repo:src/py/vertebra/framework/di/_context.py::DIContext
    title: "Scoped dependency injection context"
  - id: serializers-json
    resource: repo:src/py/vertebra/utils/serializers/_json.py::JSONSerializer
    title: "Unified JSON serializer and thread-local encoder pool"
  - id: py-responses
    resource: repo:src/py/vertebra/server/_responses.py::_submit_coerced
    title: "Worker response coercion and async submission"
  - id: py-dispatch
    resource: repo:src/py/vertebra/server/_dispatch.py::dispatch_batch
    title: "Worker request batch dispatch loop"
  - id: asgi-queues
    resource: repo:src/py/vertebra/server/_asgi/_queues.py::AsgiSend
    title: "ASGI send callable and queue cleanup"
  - id: wsgi-adapter
    resource: repo:src/py/vertebra/server/_wsgi/_adapter.py::WsgiAdapter
    title: "WSGI request adapter"
  - id: mount-pipeline
    resource: repo:src/py/vertebra/server/_mount_pipeline.py::MiddlewareMountRunner
    title: "Root middleware wrapper for ASGI, WSGI, and RSGI mounts"
  - id: bench-targets
    resource: repo:tools/benchmarks/targets.py::ALL_TARGETS
    title: "Benchmark server target registry"
  - id: bench-comparators
    resource: repo:tools/benchmarks/adapters/sql/comparators.py::COMPARATOR_ALLOW_LIST
    title: "SQL benchmark comparator allow-list"
  - id: http-bench
    resource: repo:src/rs/vertebra-http/benches/server_throughput.rs::bench_router_lookup
    title: "Criterion HTTP router throughput benchmark"
  - id: http-shm-disp
    resource: repo:src/rs/vertebra-http/src/dispatcher/shm.rs::ShmDispatcher
    title: "SHM request correlation shard table"
  - id: http-bridge-disp
    resource: repo:src/rs/vertebra-http/src/dispatcher/bridge.rs::BridgeCorrelation
    title: "In-process request correlation shard table"
  - id: workspace-cargo
    resource: repo:src/rs/Cargo.toml
    title: "Rust workspace release profile"
---

# Chapter 04: Runtime, Drivers, Storage, Ingress, Dispatch, and Benchmark Performance

<!-- truth: start -->
- DuckDB statement execution switches to `Connection::prepare_cached` with explicit bypass and flush rules for multi-statement batches, whitespace edge cases, DDL (`ALTER`, `DROP`, `SET`, `CREATE`, `USE`, `ATTACH`, `DETACH`, `LOAD`, `INSTALL`, `PRAGMA`), rollbacks, Arrow bulk loads, and `ch03:t13` wire-encoding queries[^duckdb-exec][^duckdb-inner][^alloc-research]. `statement_cache_size` wires from `DuckDBConfig` into native clients, and live release comparator benchmarks guard `COMPARATOR_ALLOW_LIST` updates (`ch03:t12` already owns DuckDB `:memory:` bootstrap defaults)[^duckdb-bench][^bench-comparators].
- SQLite caches per-statement `Arc<[String]>` column names across `QueryResult` and `StatementOutcome`, invalidated via a cross-worker `schema_epoch` atomic without per-query `PRAGMA` calls, and pre-sizes Python row lists via safe `PyList::new`; `PlanLruCache` moves to O(1) doubly-linked arena operations preserving exact live signatures (`get`, `insert -> V`, `capacity.max(1)`), and PID-lease helpers inline fast checks with narrowed `contextlib.suppress`[^sqlite-worker][^sqlite-value][^db-py-cursor][^driver-common].
- Shared `spawn_blocking_completion` (`-> PyResult<TaskAwaitable>`) and `spawn_blocking_completion_with_cancel` (`-> PyResult<Bound<'py, TaskAwaitable>>` with `OnCancel`) in `vertebra-core/src/py_async.rs` collapse blocking async driver hand-offs from 4 to 2 across SQLite, DuckDB, and Oracle while preserving C-level query interruption[^core-py-async][^sqlite-client][^oracle-client][^oracle-pool]. `CompletionDrainer` trims to one eventfd read, one cancellation check, and interned attribute lookups.
- Local object storage caches its resolved root once per store in Python and executes sync `file://` reads GIL-released on the calling thread in Rust (`try_get_local_sync(path: &str)` / `try_get_range_local_sync(path: &str, offset, length)`)[^storage-store][^storage-engine]. Default `memory://` puts run in one zero-clone native pass guarded across all ten option/integrity arguments, and `ObjectStoreEngine` unifies onto the shared `vertebra_core::py_async` Tokio runtime.
- HTTP ingress adds `IdleTimeoutStream::poll_write_vectored`, thread-local zstd/gzip compressors matching `minimum_size`, and single-pass proxy header stripping preserving the 6-header identity vs conditional forwarding split[^http-server][^http-compression][^http-tls]. Encoding and logging add exact `3 + nlen + vlen` `Bytes` header/path encoding keeping non-`Clone` `encode_path_params` and ref-counted access log capture[^http-response][^core-transport]. Transport adds waiter-guarded SHM CV wakes, `TIER_BIT_SMALL` removal, static zero-copy JSON headers, zero-copy large `PyBytes` bodies (`PyBackedBytes::from(obj.clone())`), existing `crate::headers::wire_str` ASCII paths, and `Request.cached_headers` removal[^ring-pair][^py-transport][^py-request].
- Python dispatch adds exact `dict`/`list` skips, `JSONSerializer.default().encode_bytes` (`PY-05` compliant), split query parsing, cached compression backend resolution, 16-slot `DIContext._create_fast`, a capped return-type memo, lazy middleware partials, and synchronous `AsgiSend`[^params-request][^mw-builtin][^di-context][^serializers-json][^py-responses][^py-dispatch][^asgi-queues]. Native Rust `TestResponseSink` (`Acquire`/`Release` + `#[cold]` helper + `Arc::ptr_eq` `__exit__`) replaces `dispatch_batch(submit=...)`, pure-Python ASGI stream queue wrappers and `WsgiAdapter._run_callable` are deleted in favor of direct `AsgiStreamChannel` (reusing `vertebra_core::py_async::ReadyAwaitable`) and `run_wsgi_callable`, and `_mount_pipeline.py` is rewritten onto native `WsgiMountCapture`/`RsgiMountProtocol` hooks while staying on disk as a thin orchestrator[^wsgi-adapter][^mount-pipeline].
- Benchmarks fix the `Makefile` `bench-check` baseline (`pre-refactor`), add `static_serving` to `make rs-bench`, point `bench_router_lookup` at `Router::resolve_method`, and register `vtb-h2c` and `vtb-h2-tls` in `ALL_TARGETS` with `category="vertebra"`[^bench-targets][^http-bench]. `ShmDispatcher::correlation_shards` and `BridgeCorrelation::shards` wrap in `CacheLine` keeping `InFlightRequests::new(...)`, and `[profile.release]` locks `lto = true, codegen-units = 1` per `PERF-09` unless `ch04:t26` Criterion measurements show `<= 1%` regression with a confirmed build-time win[^http-shm-disp][^http-bridge-disp][^workspace-cargo].
<!-- truth: end -->

## 1. Specification, Context & Provenance

Two primary-source audits established concrete runtime headroom across Vertebra's database drivers, storage runtime, HTTP ingress, shared-memory transport, Python worker dispatch, and benchmark harness[^perf-research][^alloc-research]. Measured micro-benchmarks showed 66% latency reduction from DuckDB statement reuse, 54% from local storage root caching, 58% from compression middleware backend caching, and 44% from unencoded query string splitting[^perf-research][^alloc-research]. Structural reviews also identified four-hop async blocking bridges, duplicate Tokio runtimes, missing vectored writes on `IdleTimeoutStream`, pure-Python protocol shims in `_mount_pipeline.py`, and benchmark harness drift[^perf-research].

This chapter (`ch04-runtime-drivers-ingress-perf`) executes after `ch01-wire-routing-discovery` (Wire Protocol v2 `VRE2`, 64-byte `TransportNode`, two-function PyO3 submit surface, 6-header `PROXY_IDENTITY_HEADERS`) and `ch03-sqlspec-data-plane` (direct DB-to-HTTP `RowWireEncoder`, 3 extra `DIContext` slots, and clean DuckDB `:memory:` bootstrap defaults). Every task in this chapter builds on those settled seams without modifying sibling chapters or re-introducing deprecated submit functions. All native extension rebuilds use serialized `make dev-ext EXT=<name>` checkpoints matching `ch01`.

## 2. Requirements, Concrete Contracts & Architecture

### Functional & Performance Requirements

| ID | Subsystem | Requirement | Primary Source |
| --- | --- | --- | --- |
| R-04.01 | DuckDB Cache | Reuse prepared statements via `Connection::prepare_cached` in `exec.rs` with bypass and invalidation on multi-statement SQL, whitespace boundaries, DDL or schema mutations, rollbacks, savepoint rollbacks, and Arrow bulk loads, shared by `ch03:t13`'s wire-encoding and `fetch_structs` queries. | [^duckdb-exec][^duckdb-inner][^duckdb-sql] |
| R-04.02 | DuckDB Config | Wire `statement_cache_size` (default `256`, `0` disables caching) from `DuckDBConfig` through `_duckdb.pyi` into `SyncDuckDBClient` and `AsyncDuckDBClient`. | `duckdb-inner` |
| R-04.03 | DuckDB Comparator Check | Run live release `capture_duckdb_report` and `capture_sqlspec_report` comparator checks after `prepare_cached` lands, removing `"vertebra-duckdb-sync"` and `"vertebra-sqlspec-duckdb-sync"` from `COMPARATOR_ALLOW_LIST` only when live checks pass (`<= 1.0x`), or updating their measured reasons if parameterized `SELECT ?` remains above `1.0x`. | `duckdb-bench`, `bench-comparators` |
| R-04.04 | SQLite Metadata & Rows | Cache per-worker `Arc<[String]>` SQLite column names across `QueryResult` and `StatementOutcome`, invalidated via cross-worker `schema_epoch` on DDL/script/restore without per-query `PRAGMA` calls, and pre-size Python `PyList` outputs using safe `PyList::new`. | `sqlite-worker`, `sqlite-value` |
| R-04.05 | Shared DB Utilities | Replace O(N) `VecDeque` scans in `PlanLruCache` with an O(1) index-based doubly-linked arena preserving exact live signatures (`get`, `insert -> V`, `capacity.max(1)`), and inline fast paths inside PID-lease helpers in `db/driver/_common.py` with narrowed `contextlib.suppress` (`PY-14`). | `db-py-cursor`, `driver-common` |
| R-04.06 | Async Bridge Core | Add shared `spawn_blocking_completion` (`-> PyResult<TaskAwaitable>`) and `spawn_blocking_completion_with_cancel` (`-> PyResult<Bound<'py, TaskAwaitable>>` with `OnCancel` wired to `CustomTaskCanceller` + `on_unawaited_drop`) in `vertebra-core/src/py_async.rs` (re-exported from `vertebra-db/src/py_async.rs`), and trim `CompletionDrainer` to one eventfd read, one cancelled check, and an interned attribute name. | `core-py-async` |
| R-04.07 | 2-Hop Drivers | Migrate blocking async driver calls from 4 thread hand-offs to 2 across `vertebra-sqlite` (`SQLITE_COMPLETION_DRAINER_ATTR`), `vertebra-duckdb` (`spawn_cancellable`, `spawn_blocking_op`, `close`, `spawn_statement`, `DUCKDB_COMPLETION_DRAINER_ATTR`), and pure-blocking `vertebra-oracle` operations while preserving panic mapping and active C-level cancellation. | `sqlite-client`, `duckdb-inner`, `oracle-client`, `oracle-pool` |
| R-04.08 | Local Storage Python | Cache the resolved realpath root and prefix once per store in `_BaseObjectStore.__init__` and use fast realpath prefix containment in `_resolve_local`. | `storage-store` |
| R-04.09 | Storage Native Runtime | Remove dedicated `STORAGE_RUNTIME` in `ObjectStoreEngine` (unifying on `vertebra_core::py_async`), run sync local `file://` reads GIL-released on the calling thread (`path: &str`, `(offset, length)`, `Option<Result<Bytes, StorageError>>`), and perform default `memory://` puts in one zero-clone native pass checking all ten conditional/metadata/integrity arguments. | `storage-engine` |
| R-04.10 | HTTP Ingress Stream & Offload | Forward `poll_write_vectored` and `is_write_vectored` on `IdleTimeoutStream`, reuse thread-local zstd and gzip compressors in `CompressionOffloadConfig` matching `minimum_size`, and strip untrusted proxy headers in one `HeaderMap::keys` bitmask pass preserving the 6-header identity vs conditional forwarding split. | `http-server`, `http-compression`, `http-tls` |
| R-04.11 | Encoding, Logging & Rings | Pre-size exact `3 + nlen + vlen` compact wire buffers preserving `bytes::Bytes` returns in `encode_header_map_compact` and non-`Clone` `encode_path_params`, store ref-counted or `Copy` fields in `CapturedRequestLog`, add ASCII UTF-8 fast paths in `BatchSnapshot`/`InProcessPathQuery`, and drop `TIER_BIT_SMALL` from `ResponseRingSet`. | `http-response`, `core-transport`, `ring-pair` |
| R-04.12 | PyO3 Transport & Request | Guard `ShmResponseGuard` CV wakes on `waiters > 0`, use static zero-copy `Bytes` JSON headers and zero-copy large (`>= 4096` byte) immutable `PyBytes` bodies via `PyBackedBytes::from(obj.clone())`, call existing `crate::headers::wire_str` in `Request::path`/`query`, and delete `Request.cached_headers`. | `py-transport`, `py-request` |
| R-04.13 | Query & Compression Python | Add a split-based fast path in `_parse_query_dict` and `_parse_query_multi_dict` when `"%"` and `"+"` are absent, and resolve the compression backend callable once in `CompressionMiddleware.__init__`. | `params-request`, `mw-builtin` |
| R-04.14 | Fast `DIContext` | Add internal `DIContext._create_fast(cls, registry, scope, scope_index, *, parent=None, seeds=None, request_params=None)` initializing all 16 real `__slots__` (including `ch03:t01`'s 3 slots) with lazy `MappingProxyType` on `.seeds`, wired into compiled request invokers and guard contexts. | `di-context` |
| R-04.15 | Response Coercion & Return Memo | Add exact `dict`/`list` skip in `_submit_coerced` and `_await_async_item`, bind `_DEFAULT_JSON_ENCODE = JSONSerializer.default().encode_bytes` through `vertebra.utils.serializers` (`PY-05`), and expose a capped (`512`) `_classify_return_type` memo. | `py-responses`, `serializers-json` |
| R-04.16 | Native `TestResponseSink` & Dispatch | Add Rust `TestResponseSink` (`Acquire`/`Release` + `#[cold]` helper + `Arc::ptr_eq` `__exit__`) capturing native unary and stream submissions, remove `dispatch_batch(submit=..., submit_raw=...)` test seams across all 12 test files (including `test_rsgi_protocol.py`), wire capped return memo, build middleware partials lazily, guard async storage resolution, and skip `inspect.isawaitable` for plain types. | `py-transport`, `py-dispatch` |
| R-04.17 | Native Protocol Hooks & Mounts | Convert `AsgiSend.__call__` to synchronous `EmptyAwaitable` return, add native Rust `AsgiStreamChannel` (reusing `vertebra_core::py_async::ReadyAwaitable`), delete pure-Python `AsgiStreamReceive`/`AsgiStreamSend`/`AsgiStreamQueuePair` wrappers and `WsgiAdapter._run_callable`, export and test native Rust `WsgiMountCapture` and `RsgiMountProtocol`/`RsgiMountTransport`, and rewrite `_mount_pipeline.py` onto those native hooks (keeping `_mount_pipeline.py` as a thin orchestrator). | `asgi-queues`, `wsgi-adapter`, `mount-pipeline` |
| R-04.18 | Benchmarks, Release Profile & FT Padding | Fix `Makefile` `bench-check` baseline to `pre-refactor`, add `static_serving` to `make rs-bench`, point `bench_router_lookup` at `Router::resolve_method`, register `vtb-h2c` (port `8023`) and `vtb-h2-tls` (port `8024`) in `ALL_TARGETS` with `category="vertebra"` and an ephemeral TLS cert hook, wrap `ShmDispatcher::correlation_shards` and `BridgeCorrelation::shards` in `CacheLine` keeping `InFlightRequests::new(...)`, and lock `[profile.release]` to `PERF-09` (`lto = true, codegen-units = 1`) unless `ch04:t26` measurements show `<= 1%` regression with a confirmed build-time win. | `bench-targets`, `http-bench`, `http-shm-disp`, `http-bridge-disp`, `workspace-cargo` |

### Concrete Contracts & Architecture

1. **DuckDB Prepared Statement Cache & Live Comparator Check (`t01`–`t03`)**:
   - `sql.rs` promotes `pub(crate) fn has_multiple_statements(sql: &str) -> bool` and adds `pub(crate) fn invalidates_schema_cache(sql: &str) -> bool` matching leading keywords `ALTER`, `DROP`, `CREATE`, `SET`, `USE`, `ATTACH`, `DETACH`, `LOAD`, `INSTALL`, `PRAGMA`, `RESET`, `REPLACE`, `COPY`, `IMPORT`, and `EXPORT` (case-insensitive after stripping comments and whitespace).
   - `sql.rs` adds `pub(crate) fn cacheable_single_statement(sql: &str) -> Option<&str>` returning `Some(trimmed)` only when `!has_multiple_statements(trimmed)`, `!invalidates_schema_cache(trimmed)`, and `!trimmed.is_empty()`.
   - `DuckDBInner` gains `statement_cache_size: usize` and `schema_epoch: AtomicU64`; each `WorkerSlot` tracks `observed_epoch: u64`. Before running on a connection, if `worker.observed_epoch != inner.schema_epoch.load(Ordering::Acquire)`, the worker calls `conn.flush_prepared_statement_cache()` and updates `worker.observed_epoch`.
   - When `statement_cache_size > 0` and `cacheable_single_statement(sql)` returns `Some(key)`, `execute_statement_on_conn`, `query_rows_on_conn`, `query_arrow_payload_on_conn`, `stream_arrow_shm_batches_on_conn`, and `ch03:t13`'s DuckDB wire-encoding / `fetch_structs` query paths call `conn.prepare_cached(key)`. On execution errors, `CachedStatement::discard(stmt)` evicts the handle so stale plans never linger. Non-cacheable SQL uses `conn.prepare(sql)`.
   - After any schema-invalidating statement, `load_arrow_on_conn`, `load_arrow_stream_on_conn`, `rollback_tx`, or `rollback_to_savepoint_tx`, the worker calls `conn.flush_prepared_statement_cache()` and increments `inner.schema_epoch.fetch_add(1, Ordering::Release)`.
   - `ch03:t12` already handles DuckDB `:memory:` default `parquet_metadata_cache`/`httpfs_connection_caching`/`enable_http_metadata_cache` `SET` omission; `ch04:t03` runs live release `capture_duckdb_report` + `capture_sqlspec_report` + `check` and removes or updates `"vertebra-duckdb-sync"` and `"vertebra-sqlspec-duckdb-sync"` in `COMPARATOR_ALLOW_LIST` strictly according to measured outcomes.

2. **SQLite Metadata Cache, Safe Presized Rows & Shared DB Utilities (`t04`–`t05`)**:
   - `SqlitePool` gains `schema_epoch: Arc<AtomicU64>` shared with `writer` and reader `WorkerSlot`s; each `WorkerSlot` stores `column_cache: ColumnNameCache` (`observed_epoch: u64`, `entries: HashMap<Box<str>, Arc<[String]>>`, cap `256`) alongside `Connection`. Hot queries check `schema_epoch.load(Ordering::Acquire)` and `cached.len() == stmt.column_count()` with zero extra SQL `PRAGMA` statements; DDL (`ALTER`/`CREATE`/`DROP`/`ATTACH`/`DETACH`/`VACUUM`/`REINDEX`/`PRAGMA`), `execute_script`, `restore_from`, and `load_from_arrow` clear the local cache and increment `schema_epoch.fetch_add(1, Ordering::Release)`.
   - Both `QueryResult::columns` and `StatementOutcome::columns` (plus `CursorState::columns`) use `Arc<[String]>` / `Option<Arc<[String]>>`. `QueryResult::into_py`, `QueryResult::to_py_dicts`, `rows_to_py_list`, and `execute_pipeline` construct exact-size `PyList` instances safely via PyO3's `PyList::new` (zero hand-rolled `unsafe PyList_New` boilerplate) with column names pre-interned once via `PyString::intern`.
   - `PlanLruCache<V>` in `vertebra-db/src/py_cursor.rs` stores `index: HashMap<Box<str>, usize>`, `nodes: Vec<Option<LruNode<V>>>`, `free: Vec<usize>`, `head: Option<usize>`, `tail: Option<usize>`, achieving O(1) operations while preserving the exact live signatures (`new(capacity)` clamped to `capacity.max(1)`, `get(&mut self, key: &str) -> Option<V>`, `insert(&mut self, key: Box<str>, value: V) -> V` returning existing on hit without overwriting, `clear`, `len`, `is_empty`) across all six dependent driver crates.
   - `_acquire_pid_lease`, `_acquire_pid_lease_async`, and `_release_pid_lease` in `src/py/vertebra/db/driver/_common.py` inline fast checks and use narrowed `with contextlib.suppress(RuntimeError, OSError, InterfaceError):` compliant with `PY-14` and Ruff (`SIM105`/`BLE001`/`S110`).

3. **2-Hop Async Blocking Driver Bridge (`t06`–`t09`)**:
   - `vertebra-core/src/py_async.rs` adds (and `vertebra-db/src/py_async.rs` re-exports):
     - `pub fn spawn_blocking_completion<F, T, E, M, EMap>(py: Python<'_>, work: F, map_ok: M, map_err: EMap, attr_name: &'static str) -> PyResult<TaskAwaitable>`
     - `pub fn spawn_blocking_completion_with_cancel<'py, F, T, E, MapOk, MapErr, OnCancel>(py: Python<'py>, work: F, map_ok: MapOk, map_err: MapErr, on_cancel: OnCancel, attr_name: &'static str) -> PyResult<Bound<'py, TaskAwaitable>>`
   - Both helpers obtain `(loop_obj, py_fut, ring)` via `ensure_completion_ring` (interning `attr_name` via `PyString::intern(py, attr_name)`), wire `TaskCanceller` or `CustomTaskCanceller` plus `TaskAwaitable::on_unawaited_drop`, and dispatch `work` directly on `runtime_handle().spawn_blocking(move || ...)` under `std::panic::catch_unwind`, pushing `CompletedTask` straight into `ring.completion` (2 hops).
   - `CompletionDrainer::__call__` removes the redundant upfront `self.ring.completion.clear_notifier()` call (leaving `drain_into` as the single eventfd drain) and removes the duplicate `is_future_cancelled` check before `set_result`/`set_exception`.
   - `vertebra-sqlite` (`AsyncSQLiteClient` and `AsyncSQLiteCursor::spawn_statement`, `SQLITE_COMPLETION_DRAINER_ATTR`) and `vertebra-duckdb` (`AsyncDuckDBClient::spawn_cancellable`, `spawn_single_call`, and `AsyncDuckDBCursor::spawn_statement`, `DUCKDB_COMPLETION_DRAINER_ATTR`) migrate to `spawn_blocking_completion_with_cancel` preserving `cancel_pool.cancel_operation(op_id)` and `inner.interrupt_matching(&cancel_flag)`. `AsyncDuckDBClient::spawn_blocking_op`/`close` and pure-blocking `vertebra-oracle` paths (`src/rs/vertebra-oracle/src/client/py.rs::enqueue_notification`, `src/rs/vertebra-oracle/src/pool.rs` `release`, `evict`, `close`) migrate to `spawn_blocking_completion`.

4. **Object Storage Fast Paths & Single Runtime (`t10`–`t11`)**:
   - `_BaseObjectStore.__slots__` adds `"_local_root_resolved"` and `"_local_root_prefix"`, and `_BaseObjectStore.__init__` resolves `self._local_root_resolved = os.path.realpath(os.fspath(self._local_root))` and `self._local_root_prefix` once when `self._local_root is not None`. `_resolve_local` verifies `candidate == root_resolved or candidate.startswith(root_prefix)`.
   - `vertebra-storage/src/store/engine.rs` deletes `static STORAGE_RUNTIME` and delegates `runtime_handle()` and `block_on_storage()` directly to `vertebra_core::py_async::{runtime_handle, block_on_runtime}`.
   - `ObjectStoreEngine` exposes `try_get_local_sync(&self, path: &str) -> Option<Result<Bytes, StorageError>>` and `try_get_range_local_sync(&self, path: &str, offset: u64, length: u64) -> Option<Result<Bytes, StorageError>>` using `validate_object_path(path)` and `self.local_fs.path_to_filesystem(&location)` inside `py.detach`, bypassing Tokio for sync local reads.
   - `PySyncObjectStore::put` checks all ten conditional/metadata/integrity arguments (`!if_not_exists`, `if_match.is_none()`, `if_none_match.is_none()`, `content_type.is_none()`, `attributes.as_ref().is_none_or(HashMap::is_empty)`, `!checksum`, `expected_sha256.is_none()`, `expected_crc32c.is_none()`, `expected_md5.is_none()`, `kms_key_name.is_none()`) and `self.engine.is_memory()` before taking the zero-clone single-pass `try_put_memory_sync` path.

5. **HTTP Ingress, Core Transport & PyO3 Transport (`t12`–`t14`)**:
   - `IdleTimeoutStream<S>` implements `poll_write_vectored` and `is_write_vectored`, forwarding to the inner stream and setting `self.activity = true` whenever `Poll::Ready(Ok(n))` with `n > 0`.
   - `CompressionOffloadConfig::compress_if_eligible` uses `thread_local!` `RefCell` caches for `zstd::bulk::Compressor<'static>` (resetting on `self.zstd_level` change) and a `Vec<u8>` gzip scratch buffer capped at `256 KiB`. Gzip reuse either pairs raw `flate2::Compress::new(level, false)` with the 10-byte RFC 1952 header plus `flate2::Crc` and ISIZE trailer or reuses the scratch buffer inside `flate2::write::GzEncoder`, matching live `self.minimum_size` and header rules.
   - `tls.rs` scans `headers.keys()` once into a `u16` bitmask preserving unconditional stripping of the 6 `PROXY_IDENTITY_HEADERS` (including `ch01`'s `x-vertebra-mtls-sha256`) and conditional stripping of the 4 `PROXY_FORWARDING_HEADERS` only when `!proxy_config.trusted_cidrs.is_empty()`.
   - `encode_header_map_compact` (`response.rs`) and `encode_path_params` (`transport/mod.rs`) preserve `bytes::Bytes` returns and compute exact compact wire capacity `3 + name.len().min(u8::MAX as usize) + val.len().min(u16::MAX as usize)`. `encode_path_params` keeps its non-`Clone` iterator signature (compatible with `matchit::ParamsIter`) using a 4-entry stack buffer before spilling to `Vec`.
   - `CapturedRequestLog` replaces hot-path `String` clones with ref-counted or `Copy` HTTP primitives (`http::Method`, `http::Uri`, `std::net::IpAddr`, `Option<http::HeaderValue>`), formatting only in the log sink.
   - `ResponseRingSet` drops `TIER_BIT_SMALL` (polling the small ring directly without two `SeqCst` atomic RMWs per response).
   - `BatchSnapshot::path`/`query` and `InProcessPathQuery` add `fast_utf8_str` ASCII fast paths (`RT-01` `// SAFETY:` comment), while `Request::path`/`query` in `vertebra-py/src/request.rs` call existing `crate::headers::wire_str(py, ...)` (`PyUnicode_New(len, 127)`).
   - `ShmResponseGuard` tracks `ShmLockState { locked: bool, waiters: usize }` and calls `cvar.notify_one()` only when `waiters > 0`.
   - `FlushedProtocolResponse.headers_raw` switches to `Bytes` across `asgi/finalize.rs`, `asgi/protocol.rs`, `wsgi/runner.rs`, `rsgi/http.rs`, and `transport.rs`, reusing `Bytes::from_static` for `JSON_CONTENT_TYPE_COMPACT`, `ERROR_413_HEADERS_RAW`, and `ERROR_500_HEADERS_RAW`; immutable `PyBytes` bodies with `len >= 4096` wrap zero-copy via `Bytes::from_owner(PyBackedBytes::from(obj.clone()))`.
   - `Request.cached_headers: OnceLock<Headers>` is deleted from `vertebra-py/src/request.rs`.

6. **Python Dispatch, DI & Native Protocol Hooks (`t15`–`t23`)**:
   - `_parse_query_dict` and `_parse_query_multi_dict` take a split-based fast path when `"%" not in qs and "+" not in qs`, preserving duplicate keys, empty values, and flag keys (`?a&b=1`).
   - `CompressionMiddleware.__init__` resolves and caches its encoder callable once per configured algorithm (`zstd`, `brotli`, `gzip`) backed by a module-level availability cache.
   - `DIContext._create_fast(cls, registry, scope, scope_index, *, parent=None, seeds=None, request_params=None)` initializes all 16 real `__slots__` (13 base slots plus `ch03:t01`'s `_attachments`, `_response_status`, `_teardown_callbacks`) with lazy `MappingProxyType` on `.seeds`, wired into `_handler_spec.py` and `_guards.py`.
   - `_responses.py` adds exact `type(raw) is dict or type(raw) is list` skips in `_submit_coerced` (preserving the `submit_raw is None` fallback and `_invoke_on_complete`) and `_await_async_item` (guarded after default-JSON `content_type` resolution and only when `not ctx.before_send`), binds `_DEFAULT_JSON_ENCODE = JSONSerializer.default().encode_bytes` through `vertebra.utils.serializers` (`PY-05`), and exposes `_classify_return_type(typ)` backed by a capped `512`-entry dict cache.
   - `TestResponseSink` in `vertebra-py/src/transport.rs` uses `Ordering::Release` in `__enter__`/`__exit__`, `Arc::ptr_eq` identity removal in `__exit__`, and a plain `if TEST_SINK_DEPTH.load(Ordering::Acquire) > 0` branch calling a `#[cold] #[inline(never)]` capture helper (`RT-04`, stable Rust). `dispatch_batch` deletes `submit=` and `submit_raw=` parameters across all 12 test files (including `test_rsgi_protocol.py`), builds middleware coercion partials lazily, guards `_resolve_async_storage_for_middleware`, and skips `inspect.isawaitable` for exact plain types.
   - `AsgiSend.__call__` becomes synchronous `def __call__(self, message)` returning `_EMPTY_SEND_AWAITABLE`. Native Rust `AsgiStreamChannel` (reusing existing `vertebra_core::py_async::ReadyAwaitable` and `EmptyAwaitable`) replaces pure-Python `AsgiStreamReceive`, `AsgiStreamSend`, and `AsgiStreamQueuePair` directly (all three deleted; `AsgiRunner` and `test_realtime_backpressure.py` use `AsgiStreamChannel`). `WsgiAdapter._run_callable` is deleted in favor of Rust `run_wsgi_callable`. Native Rust `WsgiMountCapture` and `RsgiMountProtocol`/`RsgiMountTransport` are exported and tested in `t22` (`test_mount_native_hooks.py`), and `t23` rewrites `_mount_pipeline.py` onto them—deleting pure-Python `_WsgiCall`, `_RsgiHttpShim`, `_RsgiTransportShim`, and related shims while retaining `_mount_pipeline.py` as a thin orchestrator exporting `MiddlewareMountRunner` and `wrap_mount_runners`.

7. **Benchmarks, Release Profile & Free-Threaded Padding (`t24`–`t26`)**:
   - `Makefile` updates `NAME ?= pre-refactor` and `BASELINE ?= pre-refactor` (matching `tools/benchmarks/baselines/pre-refactor.json`) and adds `cargo bench -p vertebra-http --bench static_serving` to `rs-bench`.
   - `src/rs/vertebra-http/benches/server_throughput.rs::bench_router_lookup` calls `router.resolve_method(&http::Method::GET, "/api/v1/resource/50")`.
   - `tools/benchmarks/targets.py` adds `scheme: str = "http"` to `Target` and `_vtb(...)` and registers `vtb-h2c` (port `8023`, `protocol="http2"`, `scheme="http"`, `category="vertebra"`, `env={"VERTEBRA_H2C": "1"}`) and `vtb-h2-tls` (port `8024`, `protocol="http2"`, `scheme="https"`, `category="vertebra"`) in `ALL_TARGETS` (automatically included in `VERTEBRA_TARGETS`). `runner.py` extends `build_url(..., *, scheme: str = "http")` and adds `EphemeralTlsCertHook`; `cli.py` attaches `EphemeralTlsCertHook` when `target.scheme == "https"` and forwards `scheme=target.scheme`.
   - `ShmDispatcher::correlation_shards` and `BridgeCorrelation::shards` wrap each shard mutex in `vertebra_core::layout::CacheLine<Mutex<InFlightRequests>>`, preserving `InFlightRequests::new(shard_capacity)` and `InFlightRequests::new(per_shard)` and verified with before/after contention checks (`PERF-01`/`PERF-07`).
   - `t26` runs after all `ch04` hot-path and benchmark tasks (`t01`–`t25`) complete and restores/locks `lto = true` and `codegen-units = 1` in `src/rs/Cargo.toml` per `PERF-09` unless Criterion `server_throughput` and `static_serving` measurements show `<= 1%` regression alongside a confirmed release build-time win.

### Alternatives Considered

| Interface Shape | Module Depth | Locality of Change | Adapter Count | Decision |
| --- | --- | --- | --- | --- |
| **A. Shared Rust core primitives (`spawn_blocking_completion`, `TestResponseSink`, `AsgiStreamChannel`, `WsgiMountCapture`, `RsgiMountProtocol`, unified `vertebra_core::py_async` runtime) + driver-local statement/column caches** (`repo:src/rs/vertebra-core/src/py_async.rs::CompletionDrainer`, `repo:src/rs/vertebra-duckdb/src/exec.rs::query_rows_on_conn`, `repo:src/rs/vertebra-py/src/transport.rs::ShmResponseGuard`) | High: centralizes 2-hop blocking bridge, test capture, and protocol state machines in Rust while keeping engine invalidation rules next to each driver connection | High: async hand-off fixes edit one helper in `vertebra-core`; mount protocol fixes stay in `vertebra-py`; no Python fallback twins or pass-through wrappers remain | 2 (one core async bridge + one native protocol/capture surface in `vertebra-py`) | **Selected** |
| **B. Keep pure-Python `dispatch_batch(submit=...)`, `_mount_pipeline.py` shims, and per-driver Tokio / async wrapper helpers** (`repo:src/py/vertebra/server/_dispatch.py::dispatch_batch`, `repo:src/py/vertebra/server/_mount_pipeline.py::MiddlewareMountRunner`, `repo:src/rs/vertebra-storage/src/store/engine.rs::ObjectStoreEngine`) | Low: retains duplicate native vs callback dispatch branches, four-hop driver bridges, separate storage Tokio threads, and ~750 LOC of Python mount state machines | Low: every transport or protocol change requires synchronized edits across Python shims and Rust structs | 5+ (callback seams, 3 driver bridges, duplicate storage runtime, 3 Python mount shims) | Rejected: leaves hot-path overhead, test-vs-prod divergence, and extra thread pools in place |
| **C. Process-wide custom Rust allocator + Python-side SQL statement cache wrapper** (`repo:src/rs/Cargo.toml`, `repo:src/py/vertebra/db/adapters/duckdb/_base.py`, `repo:src/rs/vertebra-sqlite/src/worker.rs::WorkerSlot`) | Low: Python cannot cache native DuckDB/SQLite C statement handles across worker threads, and per-extension Rust allocators ignore DuckDB C++ `malloc` | Medium: touches build files and Python wrappers without fixing Rust-side prepare/column-name overhead | 3 (allocator config, Python statement registry, worker-thread lock map) | Rejected: primary-source audit measured 0% point-query gain with 1.7x–2.3x RSS cost and missed the 66% DuckDB prepare win[^alloc-research] |

### Non-Goals

- **No per-extension Rust `#[global_allocator]` or DuckDB `bundled-cmake` jemalloc**: Primary-source benchmarks proved `vertebra-server` already uses `mimalloc`, while per-extension overrides give 0% point-query speedup at 1.7x–2.3x RSS and cannot reach DuckDB C++ allocations[^alloc-research].
- **No Wire Protocol v2, DuckDB `:memory:` default flips, or `SQLSpecPlugin` changes**: `ch01` owns `VRE2`, `TransportNode`, and the two-function submit surface; `ch03` owns `RowWireEncoder`, `RawJsonResponse`/`RawMsgPackResponse`, DuckDB `:memory:` bootstrap defaults (`ch03:t12`), and route-scoped `SQLSpecPlugin`.
- **No broad monolith splitting or `from __future__ import annotations` sweep**: Those belong to `ch06` and `ch08`; `ch04` modifies only the targeted hot-path seams listed below.

### Failure Modes

- **Concurrent `.so` / `.venv` write races during extension rebuilds**: Running `maturin develop` concurrently across parallel workers or alongside `pytest` corrupts installed extensions or fails in pip-less `uv` environments. Mitigated by running pure `cargo test` in parallel steps and executing every extension rebuild via serialized `make dev-ext EXT=<name>` checkpoints (`t22`, `t07`, `t08`, `t03`, `t09`, `t11`), matching `ch01`.
- **Stale DuckDB or SQLite cached statements/columns after DDL or rollback**: Mitigated by `cacheable_single_statement` keyword/multi-statement filtering, cross-worker `schema_epoch` invalidation on DDL/rollback/Arrow bulk load (`t01`, `t04`), `CachedStatement::discard` on execution error (`t01`), and `cached.len() == stmt.column_count()` guard in SQLite (`t04`) without per-query `PRAGMA` overhead.
- **Eventfd starvation or lost wakeup in `CompletionDrainer` or `ShmResponseGuard`**: Mitigated by keeping `drain_into` as the single lock-protected eventfd clear (`t06`) and reading/updating `ShmLockState.waiters` strictly under the `ShmResponseGuard` mutex (`t14`).
- **Symlink path traversal escape in cached `_resolve_local`**: Mitigated by running `os.path.realpath` on both the cached root and each candidate path and verifying exact root or `root + os.sep` prefix containment (`t10`).
- **Hanging tests or leaked capture hooks in `TestResponseSink`**: Mitigated by `Acquire`/`Release` ordering on `TEST_SINK_DEPTH` (`RT-04`) and `Arc::ptr_eq` identity removal in `__exit__` so out-of-order exits, duplicate exits, and exceptions never corrupt stack state (`t18`, `t19`).
- **Port collisions or leaked temp TLS certs in benchmarks**: Mitigated by assigning unused ports (`8023`, `8024`) verified by `test_targets_no_port_collisions` and tearing down temp cert directories in `EphemeralTlsCertHook.post_stop()` inside `ServerRunner.stop()` (`t25`).
- **Free-threaded 3.14t/3.15t data races on caches**: Rust compressors stay in `thread_local!` storage, Python `_RETURN_KIND_CACHE` enforces a bounded cap, `_DEFAULT_JSON_ENCODE` delegates to `ch02`'s thread-local pool via `JSONSerializer.default().encode_bytes`, and dispatcher shard mutexes wrap in `CacheLine` (`t12`, `t17`, `t26`).

## 3. Documentation & OKF Knowledge Plan

`ch04` keeps code docstrings accurate on every changed public and internal symbol (Google-style docstrings, zero inline `#` comments in Python). Full OKF v0.3 knowledge promotions execute in `ch08` after `ch04`–`ch07` complete, updating `knowledge/architecture/ipc/tiered-rings-and-batch-bridge.md`, `knowledge/architecture/http/protocol-and-offload-modules.md`, `knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md`, `knowledge/domains/data/database-drivers-and-dialers.md`, `knowledge/domains/storage/object-storage.md`, `knowledge/testing/benchmarks-and-free-threaded.md`, and `docs/changelog/index.md` with verified measurements from `t03`, `t07`, `t25`, and `t26`. Note for `ch08`: `src/py/vertebra/server/_mount_pipeline.py` stays on disk as a thin Python orchestrator exporting `MiddlewareMountRunner` and `wrap_mount_runners` (consistent with `ch06:t07`), with only its ~600+ LOC of pure-Python protocol shims deleted in favor of `AsgiStreamChannel`, `WsgiMountCapture`, and `RsgiMountProtocol`.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task IDs | Verification Strategy | Canonical Test Targets |
| --- | --- | --- | --- |
| R-04.01 | `ch04:t01` | `behavior_tdd` | `cargo test -p vertebra-duckdb`, `src/py/tests/unit/db/adapters/duckdb/test_prepare_cache.py` |
| R-04.02 | `ch04:t02` | `behavior_tdd` | `mypy.stubtest vertebra._duckdb`, `src/py/tests/unit/db/adapters/duckdb/test_config.py` |
| R-04.03 | `ch04:t03` | `behavior_tdd` | `tools.benchmarks.adapters.sql` live DuckDB comparator check, `src/py/tests/unit/tools/test_adapter_benchmarks_sql.py` |
| R-04.04 | `ch04:t04` | `behavior_tdd` | `cargo test -p vertebra-sqlite`, `src/py/tests/unit/db/adapters/sqlite/test_cursor.py` |
| R-04.05 | `ch04:t05` | `behavior_tdd` | `cargo check` (7 driver crates), `cargo test -p vertebra-db`, `src/py/tests/unit/db/driver/test_lease.py` |
| R-04.06 | `ch04:t06` | `behavior_tdd` | `cargo test -p vertebra-core -p vertebra-db` |
| R-04.07 | `ch04:t07`, `ch04:t08`, `ch04:t09` | `integration_acceptance` | `src/py/tests/unit/db/adapters/sqlite/test_driver.py`, `src/py/tests/unit/db/adapters/duckdb/test_driver.py`, `src/py/tests/unit/db/adapters/oracle/test_core.py` |
| R-04.08 | `ch04:t10` | `regression_tdd` | `src/py/tests/unit/storage/test_storage_core_and_ranges.py` |
| R-04.09 | `ch04:t11` | `behavior_tdd` | `cargo test -p vertebra-storage`, `src/py/tests/unit/storage/test_storage_bulk_checksums_and_backends.py` |
| R-04.10 | `ch04:t12` | `behavior_tdd` | `cargo test -p vertebra-http --features tls,http3,compression` |
| R-04.11 | `ch04:t13` | `behavior_tdd` | `cargo test -p vertebra-core -p vertebra-http --features tls,http3,compression` |
| R-04.12 | `ch04:t14` | `behavior_tdd` | `cargo test -p vertebra-py`, `src/py/tests/unit/server/test_transport_and_request_fastpaths.py` |
| R-04.13 | `ch04:t15` | `behavior_tdd` | `src/py/tests/unit/framework/test_params.py`, `src/py/tests/unit/framework/test_compression_middleware_cache.py` |
| R-04.14 | `ch04:t16` | `behavior_tdd` | `src/py/tests/unit/framework/test_di_context.py` |
| R-04.15 | `ch04:t17` | `behavior_tdd` | `src/py/tests/unit/server/test_responses_fastpaths.py` |
| R-04.16 | `ch04:t18`, `ch04:t19` | `characterization` | `src/py/tests/unit/server/test_native_test_response_sink.py`, `src/py/tests/unit/server/test_dispatch.py`, `src/py/tests/unit/server/test_rsgi_protocol.py` |
| R-04.17 | `ch04:t20`, `ch04:t21`, `ch04:t22`, `ch04:t23` | `integration_acceptance` | `src/py/tests/unit/server/test_asgi_native_channel.py`, `src/py/tests/unit/server/test_asgi.py`, `src/py/tests/unit/server/test_realtime_backpressure.py`, `src/py/tests/unit/server/test_wsgi.py`, `src/py/tests/unit/server/test_mount_native_hooks.py`, `src/py/tests/unit/server/test_mount_pipeline.py` |
| R-04.18 | `ch04:t24`, `ch04:t25`, `ch04:t26` | `integration_acceptance` | `src/py/tests/unit/tools/test_bench_infrastructure.py`, `src/py/tests/unit/tools/test_benchmarks_cli.py`, `cargo test -p vertebra-http dispatcher` |

## 5. Implementation Plan

Tasks are grouped into thirteen dependency steps so workers running concurrently edit completely separate source and test files and never race on `.venv` native extension rebuilds (`make dev-ext EXT=<name>`).

### Execution Order

- **Step 1 (12 parallel — zero `make dev-ext`)**: `t01`, `t04`, `t05`, `t06`, `t10`, `t12`, `t13`, `t14`, `t15`, `t16`, `t17`, `t24`
- **Step 2 (3 parallel — zero `make dev-ext`)**: `t02` (after `t01`), `t18` (after `t14`), `t25` (after `t24`)
- **Step 3 (1 task — Rust `cargo test`, zero `make dev-ext`)**: `t20` (after `t18`)
- **Step 4 (1 task — serialized `make dev-ext EXT=core` rebuild checkpoint)**: `t22` (after `t02`, `t04`, `t05`, `t06`, `t10`, `t12`, `t13`, `t15`, `t16`, `t17`, `t20`, `t25`)
- **Step 5 (1 task — serialized `make dev-ext EXT=sqlite` rebuild checkpoint)**: `t07` (after `t04`, `t06`, `t22`)
- **Step 6 (1 task — serialized `make dev-ext EXT=duckdb` rebuild checkpoint)**: `t08` (after `t02`, `t06`, `t07`)
- **Step 7 (1 task — serialized live release DuckDB comparator check)**: `t03` (after `t08`)
- **Step 8 (1 task — serialized `make dev-ext EXT=oracle` rebuild checkpoint)**: `t09` (after `t06`, `t03`)
- **Step 9 (1 task — serialized `make dev-ext EXT=storage` rebuild checkpoint)**: `t11` (after `t06`, `t10`, `t09`)
- **Step 10 (1 task — Python dispatch fast paths and `submit=` seam removal)**: `t19` (after `t11`, `t15`, `t17`, `t18`, `t22`)
- **Step 11 (1 task — synchronous `AsgiSend`, remove Python ASGI queue wrappers, delete `WsgiAdapter._run_callable`)**: `t21` (after `t19`, `t20`, `t22`)
- **Step 12 (1 task — pure-Python `_mount_pipeline.py` rewrite onto native hooks)**: `t23` (after `t19`, `t21`, `t22`)
- **Step 13 (1 task — final `CacheLine` dispatcher shard padding and `[profile.release]` lock)**: `t26` (after `t03`, `t05`, `t07`, `t08`, `t09`, `t11`, `t12`, `t13`, `t23`, `t25`)

### Task Checklist

- [ ] t01 — DuckDB `prepare_cached` reuse and strict invalidation (tasks/t01-duckdb-prepare-cached.md)
- [ ] t02 — Wire DuckDB `statement_cache_size` config and stubs (tasks/t02-duckdb-statement-cache-config.md)
- [ ] t03 — Verify live DuckDB comparator benchmark and update `COMPARATOR_ALLOW_LIST` (tasks/t03-duckdb-bootstrap-defaults-and-comparator.md)
- [ ] t04 — SQLite schema-epoch column-name cache and safe presized row lists (tasks/t04-sqlite-column-cache-and-presized-rows.md)
- [ ] t05 — O(1) `PlanLruCache` and inline PID-lease fast paths (tasks/t05-o1-plan-lru-and-inline-pid-lease.md)
- [ ] t06 — Core 2-hop `spawn_blocking_completion` helper and `CompletionDrainer` trim (tasks/t06-core-async-blocking-helper-and-drainer.md)
- [ ] t07 — Migrate SQLite async client and cursor to 2-hop blocking helper (tasks/t07-sqlite-2hop-async-migration.md)
- [ ] t08 — Migrate DuckDB async client and cursor to 2-hop blocking helper (tasks/t08-duckdb-2hop-async-migration.md)
- [ ] t09 — Migrate Oracle pure-blocking async hand-offs to 2-hop helper (tasks/t09-oracle-2hop-async-migration.md)
- [ ] t10 — Cache local object storage root realpath once per store (tasks/t10-storage-local-root-cache.md)
- [ ] t11 — Unify `ObjectStoreEngine` runtime and add local/memory sync fast paths (tasks/t11-storage-native-fastpaths-and-single-runtime.md)
- [ ] t12 — HTTP `IdleTimeoutStream` vectored writes, compressor reuse, and single-pass proxy strip (tasks/t12-http-vectored-io-compression-proxy-strip.md)
- [ ] t13 — Exact-size header/path encoding, ref-counted access log, ASCII fast path, and drop `TIER_BIT_SMALL` (tasks/t13-http-exact-encoding-and-refcounted-access-log.md)
- [ ] t14 — Waiter-guarded SHM CV wake, zero-copy JSON/bytes responses, ASCII paths, and drop `Request.cached_headers` (tasks/t14-pyo3-shm-cv-zero-copy-and-request-trim.md)
- [ ] t15 — Split query parser fast path and cached `CompressionMiddleware` backend (tasks/t15-query-parser-and-compression-cache.md)
- [ ] t16 — Internal `DIContext._create_fast` constructor for compiled request and guard scopes (tasks/t16-dicontext-fast-constructor.md)
- [ ] t17 — Exact `dict`/`list` skip, bound default JSON encoder, and capped return-type memo in `_responses.py` (tasks/t17-responses-fastpath-and-return-memo.md)
- [ ] t18 — Native Rust `TestResponseSink` context manager for response capture (tasks/t18-native-test-response-sink.md)
- [ ] t19 — Remove `dispatch_batch` `submit=` seam and land Python dispatch fast paths (tasks/t19-dispatch-fastpaths-and-remove-submit-seam.md)
- [ ] t20 — Native Rust `AsgiStreamChannel` pyclass and stubs (tasks/t20-native-asgi-channel.md)
- [ ] t21 — Synchronous `AsgiSend`, delete Python ASGI stream queue wrappers, and delete `WsgiAdapter._run_callable` (tasks/t21-direct-asgi-send-and-native-queues.md)
- [ ] t22 — Native Rust `WsgiMountCapture` and `RsgiMountProtocol` hooks, exports, rebuild, and tests (tasks/t22-native-wsgi-rsgi-mount-hooks.md)
- [ ] t23 — Replace pure-Python `_mount_pipeline.py` shims with native Rust mount hooks (tasks/t23-replace-mount-pipeline-with-native-hooks.md)
- [ ] t24 — Fix `Makefile` `bench-check` baseline, add `static_serving`, and point Criterion router bench at `resolve_method` (tasks/t24-makefile-bench-baseline-and-criterion-router.md)
- [ ] t25 — Add `vtb-h2c` and `vtb-h2-tls` benchmark targets with ephemeral TLS cert hook (tasks/t25-h2c-and-h2-tls-benchmark-targets.md)
- [ ] t26 — Free-threaded `CacheLine` dispatcher shard padding and `[profile.release]` lock (tasks/t26-release-profile-and-ft-cacheline-padding.md)

### Chapter Verification Commands

Run these quiet chapter checks after completing the chapter tasks and serialized extension rebuilds:

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-db -p vertebra-storage -p vertebra-duckdb -p vertebra-sqlite -p vertebra-oracle -p vertebra-http -p vertebra-py --features vertebra-http/tls,vertebra-http/http3,vertebra-http/compression,vertebra-py/gcp -q
uv run --no-sync python -m mypy.stubtest vertebra._vertebra vertebra._duckdb vertebra._sqlite vertebra._oracle vertebra._storage
uv run --no-sync pytest src/py/tests/unit/db/adapters/duckdb src/py/tests/unit/db/adapters/sqlite src/py/tests/unit/db/adapters/oracle src/py/tests/unit/db/driver/test_lease.py src/py/tests/unit/storage src/py/tests/unit/server src/py/tests/unit/framework/test_params.py src/py/tests/unit/framework/test_di_context.py src/py/tests/unit/tools/test_bench_infrastructure.py src/py/tests/unit/tools/test_benchmarks_cli.py src/py/tests/unit/tools/test_bench_runner_hooks.py src/py/tests/unit/tools/test_adapter_benchmarks_sql.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db src/py/vertebra/storage src/py/vertebra/framework src/py/vertebra/server tools/benchmarks
```

## 6. Current State & Remaining Plan Snapshot

- **Chapter State**: `planned` (`status: stable`, `planning_status: complete`, `plan_revision: 2`, anchored to `ac9f8e6`).
- **Completed Tasks**: `0 / 26`.
- **Next Task**: `ch04:t01` (`tasks/t01-duckdb-prepare-cached.md`) and all other Step 1 parallel roots (`t04`, `t05`, `t06`, `t10`, `t12`, `t13`, `t14`, `t15`, `t16`, `t17`, `t24`).
- **Open Decisions**: None. Resolved decision: keep `lto = true` and `codegen-units = 1` in `src/rs/Cargo.toml` per `PERF-09` unless `ch04:t26` Criterion measurements show `<= 1%` regression alongside a confirmed release build-time win.
