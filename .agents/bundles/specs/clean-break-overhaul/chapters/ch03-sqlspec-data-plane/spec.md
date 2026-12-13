---
type: Spec
parent_flow: clean-break-overhaul
chapter_id: ch03-sqlspec-data-plane
title: "Route-Scoped SQLSpecPlugin, Direct DB-to-HTTP Serialization & Driver Cleanups"
description: "Make SQLSpecPlugin route-scoped and lock-free on DIContext across unguarded and guarded routes, ship zero-copy RawJsonResponse and RawMsgPackResponse buffers with direct Rust wire encoding and centralized PyObject_Vectorcall struct hydration, fix DuckDB defaults and Postgres UUID construction, wire direct engine bindings and lock-guarded centralized StatementConfig, optimize provider/storage/proxy paths, and remove redundant JSON and MessagePack passes."
status: stable
state: active
planning_status: complete
depends_on_chapters:
  - ch01-wire-routing-discovery
  - ch02-serializers-bridge-caches
replan_trigger: null
current_task: ch03:t01
planning_quality: standard
planning_degraded_reason: null
kind: Spec
parent_prd: null
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
last_reviewed_commit: null
created_at: "2026-12-12T17:05:00Z"
tags:
  - sqlspec
  - data-plane
  - performance
  - pyo3
  - postgres
  - sqlite
  - duckdb
  - direct-serialization
sources:
  - id: sqlspec-native
    resource: "repo:src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin"
    title: "Native SQLSpecPlugin lifecycle, DI providers, and session hooks"
  - id: di-context
    resource: "repo:src/py/vertebra/framework/di/_context.py::DIContext"
    title: "DI v3 runtime scope container and LIFO teardown"
  - id: handler-spec
    resource: "repo:src/py/vertebra/server/_handler_spec.py::compile_handler_spec"
    title: "Compile-time route handler and DI scope compilation"
  - id: server-guards
    resource: "repo:src/py/vertebra/server/_guards.py::_build_sync_scoped_guarded_req"
    title: "Guarded request-scoped route invokers"
  - id: py-response
    resource: "repo:src/rs/vertebra-py/src/response.rs::Response"
    title: "PyO3 Response type and buffer extraction"
  - id: asgi-finalize
    resource: "repo:src/rs/vertebra-py/src/asgi/finalize.rs::prepare_native_flushed_response"
    title: "Native batch response finalization and special-return routing"
  - id: server-responses
    resource: "repo:src/py/vertebra/server/_responses.py::_DIRECT_SUBMIT_TYPES"
    title: "Direct-submit response registry and response coercion"
  - id: vertebra-db-lib
    resource: "repo:src/rs/vertebra-db/src/lib.rs"
    title: "Shared database wire codec, Arrow SHM, and PyCapsule crate"
  - id: pg-values
    resource: "repo:src/rs/vertebra-postgres/src/python_values.rs::pg_value_to_python"
    title: "PostgreSQL value-to-Python projection and UUID construction"
  - id: sqlite-value
    resource: "repo:src/rs/vertebra-sqlite/src/value.rs::SqliteValue"
    title: "SQLite parameter binding and JSON serialization"
  - id: duckdb-values
    resource: "repo:src/rs/vertebra-duckdb/src/values.rs::py_to_duck_value"
    title: "DuckDB parameter binding and JSON serialization"
  - id: duckdb-bootstrap
    resource: "repo:src/rs/vertebra-db/src/duckdb/mod.rs::DuckdbConfig"
    title: "DuckDB post-initialization bootstrap SET statements"
  - id: duckdb-py-config
    resource: "repo:src/py/vertebra/db/adapters/duckdb/config.py::DuckDBConfig"
    title: "Python DuckDB configuration and bootstrap statement assembly"
  - id: arrow-cursor-rs
    resource: "repo:src/rs/vertebra-py/src/db/cursor.rs::ArrowCursor"
    title: "Rust ArrowCursor SHM IPC reader and PEP 3118 buffer exporter"
  - id: sqlspec-base-driver
    resource: "repo:src/py/vertebra/extensions/sqlspec/_driver/base.py::BaseSyncDriver"
    title: "SQLSpec base sync and async driver execution and cached executor"
  - id: sqlspec-driver-config
    resource: "repo:src/py/vertebra/extensions/sqlspec/_driver/config.py::SyncAdapterConfig"
    title: "Shared SQLSpec adapter configuration and pool lifecycle"
  - id: provider-arrow
    resource: "repo:src/py/vertebra/extensions/sqlspec/provider/arrow.py::_write_vtbarrow_cursor"
    title: "Provider Arrow SHM writer"
  - id: sqlspec-storage
    resource: "repo:src/py/vertebra/extensions/sqlspec/storage.py::ObjectStoreBackend"
    title: "SQLSpec ObjectStoreProtocol backend and path qualification"
  - id: provider-base
    resource: "repo:src/py/vertebra/extensions/sqlspec/provider/_base.py::_BaseSQLSpecProvider"
    title: "SQLSpec broker host provider base and Arrow spill threshold"
  - id: sqlspec-proxy
    resource: "repo:src/py/vertebra/extensions/sqlspec/proxy.py::ProxySyncDriver"
    title: "SQLSpec broker proxy sync and async drivers"
  - id: pg-change-stream
    resource: "repo:src/py/vertebra/db/adapters/postgres/change_stream.py::AsyncPostgresChangeStreamSource"
    title: "PostgreSQL logical replication change stream"
  - id: sqlspec-events
    resource: "repo:src/py/vertebra/extensions/sqlspec/events.py::ChangeFeedSyncEventsBackend"
    title: "SQLSpec CDC event backend notify framing"
  - id: adk-exec
    resource: "repo:src/py/vertebra/extensions/sqlspec/_adk/_exec.py::decode_json_dict"
    title: "Shared ADK JSON decode helpers"
  - id: live-state
    resource: "repo:src/py/vertebra/framework/live.py::LiveStateRoom"
    title: "LiveState room projection and delta frame encoding"
---

# Chapter 03: Route-Scoped `SQLSpecPlugin`, Direct DB-to-HTTP Serialization & Driver Cleanups

<!-- truth: start -->
- `SQLSpecPlugin` moves from app-global `before_send` and `self._lock` tracking to compile-time route DI graph inspection across unguarded (`server/_handler_spec.py`) and guarded (`server/_guards.py`) scoped invokers. DB routes capture status via `_direct_submit_status` while `DIContext`-aware sync providers stay off `solve_sync_fast`[^sqlspec-native][^di-context][^handler-spec][^server-guards].
- `RawJsonResponse` (`"application/json"`) and `RawMsgPackResponse` (`"application/x-msgpack"`) in `vertebra-py/src/response.rs` own `bytes::Bytes`, export read-only PEP 3118 buffers, return `memoryview` from `to_fastpath_tuple`, accept zero-copy cross-extension `RawBytesCapsule` ownership, register in `_DIRECT_SUBMIT_TYPES`, and fast-path inside `drive_native_batch`[^py-response][^asgi-finalize][^server-responses].
- `vertebra-db` provides the shared `RowWireEncoder` trait (`JsonRowSink`, `MsgPackRowSink`), cross-extension `RawBytesCapsule`, and centralized `#[cfg(feature = "pyo3")]` `rows_to_structs` `PyObject_Vectorcall` hydration across `vertebra-postgres`, `vertebra-sqlite`, and `vertebra-duckdb`; `ArrowCursor` adds `to_json_buffer`, `to_msgpack_buffer`, `to_structs` (delegating to `crate::msgspec_bridge::hydrate_rows_vectorcall`), and mutability-safe PEP 3118 `write_ipc_to_shm`[^vertebra-db-lib][^arrow-cursor-rs].
- `BaseSyncDriver` and `BaseAsyncDriver` add `@overload` `execute(..., return_format="json_bytes" | "msgpack_bytes")`, `json_decode_mode="raw"` returning `msgspec.Raw`, `select_raw_json_value()`, Rust `hydrate_rows_vectorcall` / `hydrate_one_vectorcall` `select*` hydration, and lock-guarded `WeakKeyDictionary` `_storage_pipeline()` caching[^sqlspec-base-driver].
- Postgres UUID projection drops its per-cell `PyDict` allocation[^pg-values]; SQLite and DuckDB cache `PyOnceLock` JSON bind encoders[^sqlite-value][^duckdb-values]; DuckDB defaults stop autoloading `parquet`/`httpfs` on `:memory:` across `vertebra-db`, `vertebra-py::duckdb_bootstrap_statements`, `_vertebra.pyi`, `DuckDBConfig`, Rust clients, and SQLSpec `duckdb/core.py` while deleting the `httpfs_connection_caching` string-replace workaround[^duckdb-bootstrap][^duckdb-py-config].
- MySQL, MSSQL, and BigQuery drivers gain `execute_dml`; Oracle, Spanner, and BigQuery SQLSpec adapters bind direct single-call executors (Postgres inherits them directly from `Base*Driver`); lock-guarded `build_cached_statement_config` and `native_statement_config` centralize in `extensions/sqlspec/_driver/config.py`; and all 31 `sqlspec.utils.serializers` imports switch to Vertebra codecs[^sqlspec-driver-config].
- Provider, storage, and proxy paths remove triple Arrow copies in `_write_vtbarrow_cursor` and cache URI/root in `ObjectStoreBackend._qualify` (with updated `__slots__`). Providers emit positional `list[list[Any]]` rows while keeping `BrokerRPCResponse.rows` compatible with legacy dict-row doubles, replace throwaway sizing in `_should_spill_select`, and wire cached-statement execution plus Rust vectorcall hydration on `Proxy*Driver`[^provider-arrow][^sqlspec-storage][^provider-base][^sqlspec-proxy].
- Consumer hot paths remove redundant JSON and MessagePack passes in Postgres CDC (`change_stream.py`), SQLSpec events (`events.py`), ADK (`_adk/_exec.py`), and `LiveState` (`framework/live.py`); SQL queue envelope decoding (`framework/queues/_sql.py`) stays solely owned by upstream `ch02:t15`[^pg-change-stream][^sqlspec-events][^adk-exec][^live-state].
<!-- truth: end -->

## 1. Specification, Context & Provenance

Chapter 03 builds on Wire Protocol v2 direct-submit semantics from `ch01-wire-routing-discovery` and `msgspec>=0.23.0` plus `hydrate_rows_vectorcall` / `hydrate_one_vectorcall` (`ColumnPermutationPlan`) from `ch02-serializers-bridge-caches`. Database-backed endpoints currently pay avoidable overhead across every layer between the wire protocol and the HTTP response:

1. **App-global plugin hooks and lock contention**: `SQLSpecPlugin` registers app-global `before_send` and `after_exception` hooks guarded by `self._lock` over per-binding `dict[int, _ActiveSessionHandle]` tables[^sqlspec-native]. Non-DB routes still run those hooks and lose native Rust batch dispatch (`drive_native_batch`) because `has_custom_pipeline` flips on for the whole app.
2. **Double-materialization from DB to HTTP**: Queries decode wire values into Python objects, wrap them into dicts, and re-encode them back into JSON or MessagePack bytes for HTTP. JSON/JSONB/`row_to_json`/`json_agg` columns parse into Python dicts only to serialize back out, and PostgreSQL UUID cells allocate a temporary `PyDict` on every cell[^pg-values].
3. **Driver and SQLSpec adapter friction**: SQLite and DuckDB import JSON encoders per bound parameter[^sqlite-value][^duckdb-values]. DuckDB defaults autoload `parquet` and `httpfs` even on `:memory:` databases across Rust bootstrap, `vertebra-py::duckdb_bootstrap_statements`, Python config, and SQLSpec, and rewrite `SET httpfs_connection_caching =` via string replacement[^duckdb-bootstrap][^duckdb-py-config]. MySQL and MSSQL lack `execute_dml`, leaving cached-statement execution disabled, while Oracle, Spanner, and BigQuery SQLSpec cached hits open Python cursors instead of calling single-call bindings. Thirty-one SQLSpec modules still import `sqlspec.utils.serializers`, and four adapters duplicate `native_statement_config`.
4. **Copy and double-encode overhead in provider, storage, proxy, and consumers**: `_write_vtbarrow_cursor` round-trips through PyArrow and `.to_pybytes()` before writing SHM[^provider-arrow]. `ObjectStoreBackend._qualify` reparses `self.store_uri` and runs `Path.resolve()` on every operation[^sqlspec-storage]. `_storage_pipeline()` rebuilds a pipeline per call[^sqlspec-base-driver]. Broker providers repeat dict keys on every row, `_should_spill_select` encodes all rows to MessagePack just to measure byte length[^provider-base], and `Proxy*Driver` lacks cached-statement execution and vectorcall hydration[^sqlspec-proxy]. Finally, four consumers (`postgres/change_stream.py`, `sqlspec/events.py`, `_adk/_exec.py`, and `framework/live.py`) execute throwaway or multi-pass JSON/MsgPack conversions[^pg-change-stream][^sqlspec-events][^adk-exec][^live-state].

## 2. Requirements, Concrete Contracts & Architecture

### Functional & Performance Requirements

| ID | Area | Requirement | Source Anchor |
| --- | --- | --- | --- |
| CH03-R01 | Route-Scoped Lock-Free `SQLSpecPlugin` | Extend `DIContext` with lazily allocated attachments, `response_status`, and LIFO teardown callbacks unwound in `_close_sync`/`_close_async`; record `ProviderPlan.context_param` and transitive `is_subgraph_context_aware` keeping sync `DIContext` providers off `solve_sync_fast` (`_args.py`); inspect compiled route DI graphs over `ProviderPlan.dep_params` and `DependencyKey` in `SQLSpecPlugin` and capture `req_ctx.response_status` via `_direct_submit_status` across both `_handler_spec.py` and `_guards.py` on DB routes only, removing app-global `before_send`, `after_exception`, and `self._lock`. | [^sqlspec-native][^di-context][^handler-spec][^server-guards] |
| CH03-R02 | Zero-Copy `RawJsonResponse` & `RawMsgPackResponse` | Add immutable PyO3 `RawJsonResponse` (`"application/json"`) and `RawMsgPackResponse` (`"application/x-msgpack"`) owning `bytes::Bytes` with read-only PEP 3118 buffer export, `buffer_view()`, `memoryview`-returning `to_fastpath_tuple(status=None, headers=None)`, zero-copy `_from_bytes_capsule`, direct native batch fast path in `asgi/finalize.rs`, `_vertebra.pyi` stubs, `_DIRECT_SUBMIT_TYPES` registration, and `_fastpath_core.py` support. | [^py-response][^asgi-finalize][^server-responses] |
| CH03-R03 | Shared `RowWireEncoder` & Direct Driver Serialization | Implement shared `RowWireEncoder`, `JsonRowSink`, `MsgPackRowSink` (using workspace `serde_json` and `base64`), and cross-extension `RawBytesCapsule` helpers in `vertebra-db`; stream wire rows directly under `py.detach` in `vertebra-postgres`, `vertebra-sqlite`, `vertebra-duckdb`, and `ArrowCursor.to_json_buffer()`/`to_msgpack_buffer()`. | [^vertebra-db-lib][^arrow-cursor-rs] |
| CH03-R04 | `json_decode_mode="raw"`, `select_raw_json_value()` & UUID Fix | Return `msgspec.Raw` verbatim for JSON/JSONB/`row_to_json`/`json_agg` columns when `json_decode_mode="raw"`, expose `select_raw_json_value()` returning `RawJsonResponse`, and fix Postgres UUID cell projection in `python_values.rs` to pass positional args without allocating `PyDict`. | [^pg-values][^sqlspec-base-driver] |
| CH03-R05 | Centralized Direct Vectorcall Struct Hydration | Centralize `#[cfg(feature = "pyo3")]` `vertebra_db::py_cursor::rows_to_structs` enforcing `is_msgspec_struct && !kw_only`, contiguous prefix `0..n`, duplicate/unknown handling, and `PyObject_Vectorcall` with keyword fallback for Postgres, SQLite, and DuckDB; delegate `ArrowCursor::to_structs` directly to `crate::msgspec_bridge::hydrate_rows_vectorcall`; wire `Base*Driver` and `Proxy*Driver` `select*` to native `fetch_structs` or `vertebra._vertebra.hydrate_rows_vectorcall` / `hydrate_one_vectorcall`. | [^vertebra-db-lib][^arrow-cursor-rs][^sqlspec-base-driver] |
| CH03-R06 | Engine Bindings, `execute_dml`, `StatementConfig` & Codecs | Add `execute_dml` to MySQL, MSSQL, and BigQuery native drivers; wire direct `execute_with_description`/`execute_dml` cache-hit bindings on Oracle, Spanner, and BigQuery SQLSpec drivers (plus `@overload` `execute` parity on Oracle; Postgres inherits directly from `Base*Driver`); centralize lock-guarded `build_cached_statement_config` and `native_statement_config` keyed with `compiled_cache_enabled` in `extensions/sqlspec/_driver/config.py`; replace all 31 `sqlspec.utils.serializers` imports with Vertebra codecs. | [^sqlspec-driver-config] |
| CH03-R07 | `PyOnceLock` Bind Encoders & DuckDB Defaults | Cache `PyOnceLock<Py<PyAny>>` JSON bind encoders in `vertebra-sqlite/src/value.rs` and `vertebra-duckdb/src/values.rs`; default `parquet_metadata_cache`, `httpfs_connection_caching`, and `enable_http_metadata_cache` to `False` across `vertebra-db`, `vertebra-py/src/db/codecs.rs`, `_vertebra.pyi`, `DuckDBConfig`, Rust clients, and SQLSpec `duckdb/core.py` so `:memory:` loads no extensions, emit `SET http_keep_alive = true` directly when enabled, and delete the string-replace hack. | [^sqlite-value][^duckdb-values][^duckdb-bootstrap][^duckdb-py-config] |
| CH03-R08 | Provider, Storage, Pipeline & Proxy Optimizations | Upgrade `ArrowCursor.write_ipc_to_shm` with free-threaded mutability-safe PEP 3118 handling and eliminate triple copies in `_write_vtbarrow_cursor`; cache parsed URI/root in `ObjectStoreBackend._qualify` (extending `__slots__`); cache `StoragePipeline` in a lock-guarded `WeakKeyDictionary`; emit positional rows from providers while keeping `BrokerRPCResponse.rows` compatible with legacy dict-row doubles; replace double-encode in `_should_spill_select` with a short-circuiting size estimator; wire cached-statement execution and vectorcall hydration on `ProxySyncDriver`/`ProxyAsyncDriver`. | [^provider-arrow][^sqlspec-storage][^provider-base][^sqlspec-proxy] |
| CH03-R09 | Consumer Redundant JSON/MsgPack Removal | Remove multi-pass or throwaway JSON/MsgPack conversions in `postgres/change_stream.py`, `sqlspec/events.py` (preserving `encode_notify_payload`/`decode_notify_payload` envelope framing), `_adk/_exec.py`, and `framework/live.py` (preserving `_encoding_changed(frame, canonical)` signature with immutable-value short-circuit). | [^pg-change-stream][^sqlspec-events][^adk-exec][^live-state] |

### Concrete Contracts & Architecture

1. **`DIContext` & Route-Scoped `SQLSpecPlugin` (`ch03:t01`–`ch03:t02`)**:
   - `DIContext` adds three lazily allocated fields in `__slots__` (`_attachments`, `_response_status`, `_teardown_callbacks`) with `get_attachment`, `set_attachment`, `pop_attachment`, `response_status`, and `add_teardown(callback, *, is_async=False)` (synchronizing through `_ensure_lock()`). `_close_sync` and `_close_async` unwind `_teardown_callbacks` in LIFO order before generator teardowns across `close()`, `aclose()`, `__exit__`, and `__aexit__`, raising `DIScopeError` when an async callback executes in a sync scope.
   - `DIRegistry` records `ProviderPlan.context_param: str | None` and transitive `ProviderPlan.is_subgraph_context_aware: bool`, sets `has_params = True`, excludes `context_param` from `dep_params`, marks `is_pure_sync_no_gen` `False`, and rejects `solve_sync_fast`. `src/py/vertebra/server/_args.py::_can_solve_subgraph_sync_fast` and `_build_sync_arg_resolver` check `is_subgraph_context_aware` so sync `DIContext`-aware providers always execute inside a scoped `DIContext` invoker.
   - `SQLSpecPlugin` removes `self._lock`, `_active_sessions`, `_secondary_sessions`, and all `before_send`/`after_exception` registrations. `route_requires_session_teardown(registry, direct_keys: Iterable[DependencyKey], *, has_di_context=False)` walks `ProviderPlan.dep_params` across string and type-alias keys. Both `server/_handler_spec.py` (unguarded) and `server/_guards.py` (guarded) set `req_ctx.response_status = _direct_submit_status(result, default_status)` before `req_ctx` exits on DB routes only (preserving `BackgroundResponse` unwrapping), while non-DB routes stay on `drive_native_batch`.

2. **`RawJsonResponse` / `RawMsgPackResponse` & `vertebra-db` Shared Data Plane (`ch03:t03`–`ch03:t05`)**:
   - `RawJsonResponse` (`"application/json"`) and `RawMsgPackResponse` (`"application/x-msgpack"`) live in `src/rs/vertebra-py/src/response.rs` as `#[pyclass(frozen, immutable_type)]` structs holding `Bytes`, `status: u16`, and `headers`. Each exports a read-only PEP 3118 buffer, `buffer_view()`, `to_fastpath_tuple(status=None, headers=None) -> tuple[int, list[tuple[bytes, bytes]], memoryview]`, and `_from_bytes_capsule(capsule, status=200, headers=None)`.
   - `vertebra-db/Cargo.toml` opts into workspace `base64` and `serde_json`. `vertebra-db/src/wire_encode.rs` defines `RowWireEncoder`, `JsonRowSink`, and `MsgPackRowSink`. Under `#[cfg(feature = "pyo3")]`, `vertebra-db/src/py_async.rs` provides `RawBytesCapsule` (`vec_to_raw_response`) and `vertebra-db/src/py_cursor.rs` provides centralized `rows_to_structs` enforcing `is_msgspec_struct && !kw_only`, contiguous prefix `0..n`, duplicate/unknown column handling, and `PyObject_Vectorcall` with keyword fallback.

3. **Native Drivers, `ArrowCursor` & SQLSpec Base Driver (`ch03:t06`–`ch03:t16`)**:
   - Postgres (`pub(crate) mod wire_encode;` declared directly in `lib.rs`), SQLite, and DuckDB Rust clients expose `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, `fetch_structs` (delegating to `vertebra_db::py_cursor::rows_to_structs`), and `json_decode_mode="decode" | "raw"`. Postgres switches `PgValue::Uuid` projection to positional `UUID(None, None, None, None, int_val)` using `CachedPythonTypes`.
   - `ArrowCursor` adds `to_json_buffer`, `to_msgpack_buffer`, `to_structs` (delegating to `crate::msgspec_bridge::hydrate_rows_vectorcall`), and mutability-safe PEP 3118 `write_ipc_to_shm` (snapshotting writable buffers under the GIL and detaching read-only contiguous buffers directly with documented `// SAFETY:` pinning).
   - `BaseSyncDriver` and `BaseAsyncDriver` add `@overload` `execute(..., return_format=..., json_decode_mode=..., response_status=200)` (omitting `response_status` from the `return_format: None = None` overload so named `:status` SQL bind kwargs are never shadowed), `select_raw_json_value(..., response_status=200)`, `select*` hydration via native `fetch_structs` or `vertebra._vertebra.hydrate_rows_vectorcall(schema_type, rows, columns)` / `hydrate_one_vectorcall(schema_type, rows[0], columns)`, and `threading.Lock`-guarded `WeakKeyDictionary` `_storage_pipeline()`. `extensions/sqlspec/_driver/config.py` exports lock-guarded `build_cached_statement_config` (accepting `DriverParameterProfile | Callable`) and centralized `native_statement_config`, both keyed with `compiled_cache_enabled`.

4. **Engine Bindings, DuckDB Defaults, Provider/Storage/Proxy & Consumers (`ch03:t17`–`ch03:t36`)**:
   - MySQL, MSSQL, and BigQuery native drivers add `execute_dml`. Oracle (with `@overload` `execute` parity), Spanner, and BigQuery SQLSpec drivers bind single-call `execute_with_description`/`execute_dml` callables in `_cache_hit_callables()`; Postgres inherits them directly from `Base*Driver`.
   - DuckDB sets `parquet_metadata_cache=False`, `httpfs_connection_caching=False`, and `enable_http_metadata_cache=False` across `src/rs/vertebra-db/src/duckdb/mod.rs::DuckdbConfig`, `src/rs/vertebra-py/src/db/codecs.rs::duckdb_bootstrap_statements`, `_vertebra.pyi`, `DuckDBConfig`, Rust clients, and SQLSpec `duckdb/core.py`, emitting `SET http_keep_alive = true` directly when opted in.
   - `ObjectStoreBackend` extends `__slots__` and caches `_parsed_store_uri`, `_store_scheme`, `_store_netloc`, `_store_prefix`, and `_local_root` in `__init__`. `_write_vtbarrow_cursor` checks `isinstance(data, ArrowCursor) and (data._shm_cursor is not None or data._buffer is not None)` and passes `buffer_view()` / `memoryview(sink.getvalue())` straight to `write_ipc_to_shm`. Providers emit positional `list[list[Any]]` rows while `BrokerRPCResponse.rows` keeps `list[list[Any] | dict[str, Any]]` for legacy double compatibility, `_should_spill_select` uses a short-circuiting estimator, and `Proxy*Driver` wires `set_cached_statement_executor` plus `hydrate_rows_vectorcall` / `hydrate_one_vectorcall`.
   - Four consumers drop redundant passes: `postgres/change_stream.py` removes throwaway `encode_json_bytes`, and `framework/live.py` short-circuits `_encoding_changed(frame, canonical)` to `False` on immutable `frame.value`. In `sqlspec/events.py`, `_try_encode_notify_payload(event_id, payload, metadata, max_bytes)` encodes once via `encode_notify_payload`, catches `EventChannelError` on oversized envelopes so they spill cleanly, and pairs with single-pass dequeue parsing. In `_adk/_exec.py`, `decode_json_dict` preserves `*, deserializer: Any = None`, `dict(value)` copies, `{"value": parsed}` wrapping, and `hasattr(value, "items")` fallbacks while routing default buffers directly into `decode_json`.

### Alternatives Considered

| Interface Shape | Module Depth | Locality of Change | Adapter Count | Decision |
| --- | --- | --- | --- | --- |
| **A. Shared `vertebra-db` `RowWireEncoder` + `rows_to_structs` + `RawBytesCapsule` handoff to `vertebra-py` `Raw*Response` + compile-time `DIContext` teardown on `SQLSpecPlugin`** (`repo:src/rs/vertebra-db/src/lib.rs`, `repo:src/rs/vertebra-py/src/response.rs::Response`, `repo:src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin`) | High: one wire serializer, one shared `PyObject_Vectorcall` struct hydrator, one response buffer pair, zero companion-wheel cross-linking, zero hooks on non-DB routes | High: serializer and hydration logic stay in `vertebra-db` / `msgspec_bridge.rs`, drivers implement one trait, HTTP fastpath stays in `vertebra-py` | 2 (`RowWireEncoder` + `RawBytesCapsule` handoff) | **Selected** |
| **B. Per-engine `RawJsonResponse` and `__struct_fields__` hydration duplicated inside `vertebra-postgres`, `vertebra-sqlite`, and `vertebra-duckdb`** (`repo:src/rs/vertebra-postgres/src/sync_client.rs::SyncPostgresClient`, `repo:src/rs/vertebra-sqlite/src/client.rs::SyncSQLiteClient`, `repo:src/rs/vertebra-duckdb/src/client.rs::SyncDuckDBClient`) | Low: repeats PEP 3118 buffer protocol, escaping, and struct-hydration invariants across four crates | Low: every escaping or `kw_only`/prefix fix edits four crates and breaks single-type checks in `_DIRECT_SUBMIT_TYPES` | 4+ (one response type and hydrator per crate) | Rejected: duplicates unsafe buffer code and multiplies maintenance surface |
| **C. Keep Python `msgspec.json.encode` on driver rows and route-filter inside app-global `before_send`** (`repo:src/py/vertebra/extensions/sqlspec/_driver/base.py::BaseSyncDriver`, `repo:src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin`) | Low: allocates intermediate Python cells and dicts before HTTP encoding and keeps `has_custom_pipeline=True` on every app route | Medium: Python-only edits but forces `drive_native_batch` fallback across the entire app | 3 (driver decode, Python re-encode, global hook router) | Rejected: misses direct DB-to-HTTP zero-copy goal and keeps non-DB route penalty |

### Non-Goals

- **No DuckDB `prepare_cached` or SQLite metadata/async hand-off rewrites in `ch03`**: Those measured optimizations depend on finalized driver APIs here and belong to `ch04-runtime-drivers-ingress-perf`.
- **No SQL queue deduplication, ADK `ADKSQLDialect` CRUD deduplication, or Python/Rust monolith splits in `ch03`**: Those belong to `ch05-dead-code-and-dedup` and `ch06-monolith-rewrites`.
- **No `framework/queues/_sql.py` edits in `ch03`**: Single-pass `decode_envelope_bytes` is owned by upstream `ch02:t15`.
- **No removal of `from __future__ import annotations` in `ch03`**: That repo-wide sweep runs once in `ch08-annotations-docs-verification`.
- **No cross-linking companion extension `cdylib` crates against `vertebra-py`**: Wheel isolation (`ADR-004`) holds via the `PyCapsule` ABI (`RawBytesCapsule`).

### Failure Modes

- **Cross-extension `RawBytesCapsule` double-free or leak**: Mitigated by atomic `ctx.swap(null, AcqRel)` ownership transfer mirroring `ShmCapsule`, tested for both normal drop and rejected/unconsumed capsules.
- **Sync or guarded DB routes skipping `DIContext` teardown or status capture**: Mitigated by transitive `ProviderPlan.is_subgraph_context_aware` checked in `_can_solve_subgraph_sync_fast` and `_build_sync_arg_resolver`, capturing `req_ctx.response_status` via `_direct_submit_status` across both `_handler_spec.py` and `_guards.py`, and testing sync, async, guarded, `BackgroundResponse`, and exception-handler-to-200 flows.
- **Writable PEP 3118 buffer races under free-threaded Python 3.14t/3.15t**: Mitigated by snapshotting `!buf.readonly()` buffers under the GIL before `py.detach` in `ArrowCursor::write_ipc_to_shm` and using `threading.Lock` around shared `StatementConfig` and `StoragePipeline` caches.
- **DuckDB tests relying on implicit `parquet`/`httpfs` autoload**: Mitigated by flipping defaults consistently across `vertebra-db`, `vertebra-py/src/db/codecs.rs`, `_vertebra.pyi`, `DuckDBConfig`, Rust clients, and SQLSpec `duckdb/core.py`, updating tests to opt in explicitly.
- **External RPC transport doubles returning legacy dict rows**: Mitigated by emitting positional `list[list[Any]]` from `SQLSpec*Provider` (including `_BaseSQLSpecProvider._finalize_stream_rows`) while keeping `BrokerRPCResponse.rows` typed as `list[list[Any] | dict[str, Any]]` and unpacking both shapes defensively in `Proxy*Driver`.
- **Concurrent `_vertebra` rebuild or `core.py` edit races**: Mitigated by serializing all three `make dev-ext EXT=core` rebuild tasks (`ch03:t04` in Step 2, `ch03:t12` in Step 4, and `ch03:t15` in Step 5) as solo DAG barriers. No Python `pytest`, `mypy.stubtest`, or companion `maturin develop` task reads `_vertebra*.so` or `_vertebra.pyi` mid-write. In addition, `ch03:t26` and `ch03:t27` depend on `ch03:t24` so ADK test suites never race with `core.py` edits.

## 3. Documentation & OKF Knowledge Plan

Defer final OKF knowledge promotion, ADR authoring, and public changelog updates to `ch08-annotations-docs-verification` once `ch03`–`ch07` settle, per the root specification. This chapter feeds:
- `adr-010-direct-db-to-http-data-plane.md` (`RowWireEncoder`, `rows_to_structs`, `RawJsonResponse`, `RawMsgPackResponse`, `return_format`, `json_decode_mode="raw"`, `select_raw_json_value()`).
- `adr-011-route-scoped-sqlspec-plugin.md` (compile-time DI graph inspection and lock-free `DIContext` teardown).
- Updates to `knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md`, `knowledge/domains/extensions/sqlspec-limitations.md`, `knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md`, and `knowledge/domains/data/database-drivers-and-dialers.md`.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Owning Tasks | Verification Strategy | Canonical Test Targets |
| --- | --- | --- | --- |
| CH03-R01 (`SQLSpecPlugin` + `DIContext`) | `ch03:t01`, `ch03:t02` | `behavior_tdd` | `src/py/tests/unit/framework/test_di_context.py`, `src/py/tests/unit/framework/test_di_registry.py`, `src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py`, `src/py/tests/unit/server/test_dispatch_handler_spec.py` |
| CH03-R02 (`RawJsonResponse` / `RawMsgPackResponse`) | `ch03:t03`, `ch03:t04` | `behavior_tdd` | `cargo test -p vertebra-py`, `src/py/tests/unit/server/test_zero_copy_buffer.py`, `src/py/tests/unit/server/test_dispatch.py` |
| CH03-R03 (`RowWireEncoder` + Driver Wire Encoding + `ArrowCursor`) | `ch03:t05`, `ch03:t06`, `ch03:t07`, `ch03:t08`, `ch03:t09`, `ch03:t10`, `ch03:t11`, `ch03:t13`, `ch03:t14`, `ch03:t15`, `ch03:t16` | `behavior_tdd` | `cargo test -p vertebra-db -p vertebra-postgres -p vertebra-sqlite -p vertebra-duckdb`, `src/py/tests/unit/db/test_arrow.py`, `src/py/tests/unit/extensions/sqlspec/test_driver.py` |
| CH03-R04 (`json_decode_mode="raw"`, `select_raw_json_value()`, PG UUID) | `ch03:t06`, `ch03:t07`, `ch03:t08`, `ch03:t09`, `ch03:t10`, `ch03:t11`, `ch03:t13`, `ch03:t14`, `ch03:t16` | `regression_tdd` | `src/py/tests/unit/db/adapters/postgres/test_types.py`, `src/py/tests/unit/db/adapters/postgres/test_single_call.py`, `src/py/tests/unit/extensions/sqlspec/test_driver.py` |
| CH03-R05 (Centralized Direct Vectorcall Struct Hydration) | `ch03:t05`, `ch03:t06`, `ch03:t07`, `ch03:t08`, `ch03:t09`, `ch03:t10`, `ch03:t11`, `ch03:t13`, `ch03:t14`, `ch03:t15`, `ch03:t16` | `behavior_tdd` | `cargo test -p vertebra-db --features pyo3`, `src/py/tests/unit/db/test_arrow.py`, `src/py/tests/unit/extensions/sqlspec/test_driver.py`, `src/py/tests/unit/extensions/sqlspec/test_cache_hit.py` |
| CH03-R06 (Engine Bindings, `execute_dml`, `StatementConfig`, Codecs) | `ch03:t16`, `ch03:t17`, `ch03:t18`, `ch03:t19`, `ch03:t20`, `ch03:t21`, `ch03:t22`, `ch03:t23`, `ch03:t24`, `ch03:t25`, `ch03:t26`, `ch03:t27`, `ch03:t32` | `regression_tdd` | `src/py/tests/unit/extensions/sqlspec/adapters/test_*.py`, `src/py/tests/unit/db/adapters/{mysql,mssql,bigquery}/test_driver.py` |
| CH03-R07 (`PyOnceLock` Bind Encoders & DuckDB Defaults) | `ch03:t10`, `ch03:t12`, `ch03:t13`, `ch03:t23` | `regression_tdd` | `cargo test -p vertebra-db -p vertebra-sqlite -p vertebra-duckdb`, `src/py/tests/unit/db/adapters/duckdb/test_config.py`, `src/py/tests/unit/db/adapters/duckdb/test_driver.py` |
| CH03-R08 (Provider, Storage, Pipeline & Proxy) | `ch03:t15`, `ch03:t16`, `ch03:t33`, `ch03:t34`, `ch03:t35` | `behavior_tdd` | `src/py/tests/unit/extensions/sqlspec/test_arrow.py`, `src/py/tests/unit/extensions/sqlspec/test_storage.py`, `src/py/tests/unit/extensions/sqlspec/test_provider.py`, `src/py/tests/unit/extensions/sqlspec/test_proxy.py` |
| CH03-R09 (Consumer JSON/MsgPack Cleanup) | `ch03:t32`, `ch03:t36` | `regression_tdd` | `src/py/tests/unit/db/adapters/postgres/test_change_stream.py`, `src/py/tests/unit/extensions/sqlspec/test_events.py`, `src/py/tests/unit/extensions/sqlspec/test_adk.py`, `src/py/tests/unit/framework/test_live_state.py` |

## 5. Implementation Plan

- [ ] t37 — Capture the response status on request DIContext scopes for plugin-flagged routes (tasks/t37-request-scope-response-status-capture.md)
Every active task keeps `estimated_loc <= 300` and separates `files:` and `tests:` across tasks that can execute concurrently. The six original fine-grained ADK codec-swap tasks are consolidated into two mechanical tasks (`ch03:t26` and `ch03:t27`), with superseded worksheets marked `deferred`.

### Task Checklist

- [ ] ch03:t01 — Add `DIContext` attachments, `response_status`, callback teardown, and provider `DIContext` injection (tasks/t01-dicontext-attachments-and-provider-injection.md)
- [ ] ch03:t02 — Refactor `SQLSpecPlugin` to route-scoped lock-free `DIContext` teardown (tasks/t02-route-scoped-lock-free-sqlspec-plugin.md)
- [ ] ch03:t03 — Implement Rust `RawJsonResponse` and `RawMsgPackResponse` with PEP 3118 and native batch fastpath (tasks/t03-rust-raw-json-msgpack-response-types.md)
- [ ] ch03:t04 — Register `RawJsonResponse` and `RawMsgPackResponse` in `_vertebra.pyi`, `_DIRECT_SUBMIT_TYPES`, and `_fastpath_core.py` (tasks/t04-direct-submit-raw-response-python-wiring.md)
- [ ] ch03:t05 — Add shared `RowWireEncoder` trait, JSON and MsgPack sinks, `RawBytesCapsule`, and `PyObject_Vectorcall` `rows_to_structs` in `vertebra-db` (tasks/t05-vertebra-db-row-wire-encoder-and-capsule.md)
- [ ] ch03:t06 — Fix Postgres UUID projection, add `JsonDecodeMode::Raw`, and implement Postgres `RowWireEncoder` and cursor helpers (tasks/t06-postgres-uuid-raw-json-and-wire-encoder.md)
- [ ] ch03:t07 — Expose direct wire encoding, raw JSON mode, and `fetch_structs` on Postgres sync and async Rust clients (tasks/t07-postgres-clients-wire-and-structs.md)
- [ ] ch03:t08 — Expose direct wire encoding, raw JSON mode, and `fetch_structs` on Postgres pools and `_postgres.pyi` (tasks/t08-postgres-pool-stubs-and-py-drivers.md)
- [ ] ch03:t09 — Wire direct wire encoding, raw JSON, and `fetch_structs` on Python Postgres sync and async drivers (tasks/t09-postgres-py-driver-wire-and-structs.md)
- [ ] ch03:t10 — Cache SQLite `PyOnceLock` JSON bind encoder and expose direct wire encoding, raw JSON, and `fetch_structs` (tasks/t10-sqlite-pyoncelock-encoder-wire-and-structs.md)
- [ ] ch03:t11 — Wire direct wire encoding, raw JSON, and `fetch_structs` on Python SQLite sync and async drivers (tasks/t11-sqlite-py-driver-wire-and-structs.md)
- [ ] ch03:t12 — Fix DuckDB `:memory:` defaults, delete `httpfs_connection_caching` string replace, and cache DuckDB `PyOnceLock` bind encoder (tasks/t12-duckdb-defaults-and-pyoncelock-encoder.md)
- [ ] ch03:t13 — Align DuckDB client defaults and expose direct wire encoding, raw JSON, and `fetch_structs` on DuckDB Rust clients (tasks/t13-duckdb-client-wire-structs-and-defaults.md)
- [ ] ch03:t14 — Update `_duckdb.pyi` and wire direct wire encoding, raw JSON, and `fetch_structs` on Python DuckDB drivers (tasks/t14-duckdb-stubs-and-py-drivers.md)
- [ ] ch03:t15 — Add `ArrowCursor.to_json_buffer()`, `to_msgpack_buffer()`, `to_structs()`, and zero-copy PEP 3118 `write_ipc_to_shm` (tasks/t15-arrow-cursor-direct-buffers-structs-and-zero-copy-shm.md)
- [ ] ch03:t16 — Add `return_format`, `json_decode_mode="raw"`, `select_raw_json_value()`, vectorcall `select*`, cached `StoragePipeline`, and centralized `StatementConfig` (tasks/t16-sqlspec-base-driver-return-format-raw-json-vectorcall-pipeline.md)
- [ ] ch03:t17 — Add `execute_dml` to sync and async MySQL native drivers (tasks/t17-mysql-execute-dml.md)
- [ ] ch03:t18 — Add `execute_dml` to sync and async MSSQL native drivers (tasks/t18-mssql-execute-dml.md)
- [ ] ch03:t19 — Bind direct `execute_with_description` and `execute_dml` cache-hit executors and `execute` `@overloads` on Oracle SQLSpec drivers (tasks/t19-postgres-oracle-sqlspec-direct-bindings.md)
- [ ] ch03:t20 — Add `execute_dml` on BigQuery native drivers and bind direct cache-hit executors on BigQuery SQLSpec drivers (tasks/t20-bigquery-execute-dml-and-direct-bindings.md)
- [ ] ch03:t21 — Bind direct `execute_with_description` and `execute_dml` cache-hit executors on Spanner SQLSpec drivers (tasks/t21-spanner-sqlspec-direct-bindings.md)
- [ ] ch03:t22 — Centralize `StatementConfig` and switch to Vertebra codecs in Postgres core, Postgres data dictionary, and Oracle core (tasks/t22-postgres-oracle-core-statement-config-and-codecs.md)
- [ ] ch03:t23 — Centralize `StatementConfig`, switch to Vertebra codecs, and fix DuckDB defaults in Oracle data dictionary, SQLite core, and DuckDB core (tasks/t23-oracle-dd-sqlite-duckdb-core-config-and-codecs.md)
- [ ] ch03:t24 — Centralize `StatementConfig` and switch to Vertebra codecs in MySQL, MSSQL, and BigQuery core modules (tasks/t24-mysql-mssql-bigquery-core-config-and-codecs.md)
- [ ] ch03:t25 — Centralize `StatementConfig` and switch to Vertebra codecs in Spanner core, Spanner events, and BigQuery ADK common (tasks/t25-spanner-core-events-and-bigquery-adk-codecs.md)
- [ ] ch03:t26 — Switch SQLite, DuckDB, and BigQuery ADK stores to Vertebra codecs (tasks/t26-embedded-bigquery-adk-vertebra-codecs.md)
- [ ] ch03:t27 — Switch MySQL, MSSQL, and Spanner ADK stores to Vertebra codecs (tasks/t27-mysql-mssql-spanner-adk-vertebra-codecs.md)
- [-] ch03:t26-legacy — Superseded: SQLite ADK codecs consolidated into `ch03:t26` (tasks/t26-sqlite-adk-vertebra-codecs.md)
- [-] ch03:t27-legacy — Superseded: DuckDB ADK codecs consolidated into `ch03:t26` (tasks/t27-duckdb-adk-vertebra-codecs.md)
- [-] ch03:t28 — Superseded: MySQL ADK codecs consolidated into `ch03:t27` (tasks/t28-mysql-adk-vertebra-codecs.md)
- [-] ch03:t29 — Superseded: MSSQL ADK codecs consolidated into `ch03:t27` (tasks/t29-mssql-adk-vertebra-codecs.md)
- [-] ch03:t30 — Superseded: MySQL session, MSSQL session, and BigQuery memory ADK codecs consolidated into `ch03:t26` and `ch03:t27` (tasks/t30-mysql-mssql-bigquery-adk-session-memory-codecs.md)
- [-] ch03:t31 — Superseded: Spanner ADK codecs consolidated into `ch03:t27` (tasks/t31-spanner-adk-vertebra-codecs.md)
- [ ] ch03:t32 — Fix redundant JSON passes in `sqlspec/events.py` and `_adk/_exec.py` and switch Spanner ADK session to Vertebra codecs (tasks/t32-events-adk-exec-redundant-json-and-spanner-session.md)
- [ ] ch03:t33 — Eliminate triple copy in `src/py/vertebra/extensions/sqlspec/provider/arrow.py::_write_vtbarrow_cursor` and cache URI/root in `ObjectStoreBackend._qualify` (tasks/t33-provider-arrow-zero-copy-and-storage-qualify-cache.md)
- [ ] ch03:t34 — Emit positional rows in `_BaseSQLSpecProvider` and remove double-encode in `_should_spill_select` (tasks/t34-broker-rpc-schema-and-provider-base.md)
- [ ] ch03:t35 — Emit positional rows from SQLSpec providers and wire cached-statement execution plus vectorcall hydration on `Proxy*Driver` (tasks/t35-provider-sync-async-and-proxy-cached-vectorcall.md)
- [ ] ch03:t36 — Remove redundant JSON and MessagePack passes in `postgres/change_stream.py` and `framework/live.py` (tasks/t36-eliminate-redundant-json-passes-queues-cdc-live.md)

### Execution Order

1. **Step 1 (Parallel)**: `ch03:t01`, `ch03:t03`, `ch03:t17`, `ch03:t18`, `ch03:t36` (separate DI/`_args.py`, `vertebra-py` response, MySQL, MSSQL, and CDC/`LiveState` files).
2. **Step 2 (Serialized `_vertebra` Rebuild)**: `ch03:t04` (after `t01`, `t03`, `t17`, `t18`, `t36`; edits `server/_responses.py`, `server/_fastpath_core.py`, and `_vertebra.pyi`, runs `make dev-ext EXT=core` and `mypy.stubtest vertebra._vertebra` alone with zero concurrent Python `pytest` or companion `maturin develop` workers).
3. **Step 3 (Parallel)**: `ch03:t02` (after `t01`, `t04`), `ch03:t05` (after `t04`).
4. **Step 4 (Serialized `_vertebra` Rebuild)**: `ch03:t12` (after `t02`, `t04`, `t05`; edits `vertebra-db/src/duckdb/mod.rs`, `vertebra-py/src/db/codecs.rs`, `_vertebra.pyi`, `duckdb/config.py`, and `vertebra-duckdb/src/values.rs`, running `make dev-ext EXT=core` and `mypy.stubtest vertebra._vertebra` alone).
5. **Step 5 (Serialized `_vertebra` Rebuild)**: `ch03:t15` (after `t04`, `t05`, `t12`; edits `vertebra-py/src/db/cursor.rs`, `db/arrow.py`, and `_vertebra.pyi`, running the final `make dev-ext EXT=core` and `mypy.stubtest vertebra._vertebra` alone before any companion-extension build starts).
6. **Step 6 (Parallel)**: `ch03:t06` (after `t05`, `t15`), `ch03:t10` (after `t05`, `t15`), `ch03:t13` (after `t05`, `t12`, `t15`), `ch03:t33` (after `t15`).
7. **Step 7 (Parallel)**: `ch03:t07` (after `t06`), `ch03:t11` (after `t10`), `ch03:t14` (after `t13`), `ch03:t34` (after `t33`).
8. **Step 8**: `ch03:t08` (after `t07`).
9. **Step 9**: `ch03:t09` (after `t08`).
10. **Step 10**: `ch03:t16` (after `t04`, `t09`, `t11`, `t14`, `t15`).
11. **Step 11 (Parallel)**: `ch03:t19` (after `t16`), `ch03:t20` (after `t16`), `ch03:t21` (after `t16`), `ch03:t22` (after `t16`), `ch03:t23` (after `t12`, `t16`), `ch03:t24` (after `t16`), `ch03:t25` (after `t16`), `ch03:t35` (after `t16`, `t34`).
12. **Step 12 (Parallel)**: `ch03:t26` (after `t23`, `t24`, `t25`), `ch03:t27` (after `t17`, `t18`, `t24`, `t25`).
13. **Step 13**: `ch03:t32` (after `t22`, `t23`, `t24`, `t25`, `t26`, `t27`).

### Quiet Verification Commands

Rebuild touched PyO3 extensions before running Python tests and stub checks:

```bash
# Rebuild touched native extensions
make dev-ext EXT=core && make dev-ext EXT=postgres && make dev-ext EXT=sqlite && make dev-ext EXT=duckdb

# Rust lint and unit tests
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db -p vertebra-py -p vertebra-postgres -p vertebra-sqlite -p vertebra-duckdb --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db --features pyo3,codecs-duckdb -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py -p vertebra-postgres -p vertebra-sqlite -p vertebra-duckdb -q

# Python static checks, stubtest, and targeted suites
uv run --no-sync python -m mypy.stubtest vertebra._vertebra vertebra._postgres vertebra._sqlite vertebra._duckdb
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec src/py/vertebra/framework/di src/py/vertebra/server/_args.py src/py/vertebra/server/_guards.py src/py/vertebra/server/_responses.py src/py/vertebra/server/_handler_spec.py src/py/vertebra/server/_fastpath_core.py src/py/vertebra/db/arrow.py src/py/vertebra/db/adapters/duckdb src/py/vertebra/db/adapters/mysql src/py/vertebra/db/adapters/mssql src/py/vertebra/db/adapters/bigquery src/py/vertebra/db/adapters/postgres src/py/vertebra/db/adapters/sqlite src/py/vertebra/framework/live.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec src/py/vertebra/framework/di src/py/vertebra/server/_args.py src/py/vertebra/server/_guards.py src/py/vertebra/server/_responses.py src/py/vertebra/server/_handler_spec.py src/py/vertebra/db/arrow.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec src/py/tests/unit/framework/test_di_context.py src/py/tests/unit/framework/test_di_registry.py src/py/tests/unit/framework/test_live_state.py src/py/tests/unit/server/test_zero_copy_buffer.py src/py/tests/unit/server/test_dispatch_handler_spec.py src/py/tests/unit/db/test_arrow.py src/py/tests/unit/db/adapters/duckdb/test_config.py src/py/tests/unit/db/adapters/duckdb/test_driver.py src/py/tests/unit/db/adapters/postgres/test_change_stream.py -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

- **Chapter State**: `status: stable`, `state: planned`, `planning_status: complete`, `plan_revision: 2`, anchored at `ac9f8e6`.
- **Completed Tasks**: `0 / 32` active (`6` legacy ADK tasks deferred after consolidation into `ch03:t26` and `ch03:t27`).
- **Ready Tasks**: `ch03:t01`, `ch03:t03`, `ch03:t17`, `ch03:t18`, and `ch03:t36` have no intra-chapter prerequisites once upstream chapters `ch01-wire-routing-discovery` and `ch02-serializers-bridge-caches` close.
- **Remaining Work**: Execute the 32 active tasks in dependency order (Steps 1–13), verify zero remaining `sqlspec.utils.serializers` imports via `rg`, run the quiet verification commands above, and hand off to `ch04-runtime-drivers-ingress-perf`.
