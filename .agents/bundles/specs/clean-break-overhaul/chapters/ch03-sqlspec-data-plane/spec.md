---
type: Spec
parent_flow: clean-break-overhaul
chapter_id: ch03-sqlspec-data-plane
title: "Route-Scoped SQLSpecPlugin, Direct DB-to-HTTP Serialization & Driver Cleanups"
description: "Make SQLSpecPlugin route-scoped and lock-free on DIContext across unguarded and guarded routes, ship zero-copy RawJsonResponse and RawMsgPackResponse buffers with direct Rust wire encoding and centralized PyObject_Vectorcall struct hydration, fix DuckDB defaults and Postgres UUID construction, wire direct engine bindings and lock-guarded centralized StatementConfig, optimize provider/storage/proxy paths, and remove redundant JSON and MessagePack passes."
status: stable
state: completed
planning_status: complete
depends_on_chapters:
  - ch01-wire-routing-discovery
  - ch02-serializers-bridge-caches
replan_trigger: null
current_task: null
planning_quality: standard
planning_degraded_reason: null
kind: Spec
parent_prd: null
plan_revision: 4
plan_commit: adc70241
state_revision: 1
last_reviewed_commit: 81942fa8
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
- The SQLSpec plugin determines at registration which guards and handlers need status capture. Each session registers one teardown callback on its request scope [^sqlspec-native][^di-context][^handler-spec][^server-guards].
- PostgreSQL, DuckDB and SQLite can return immutable JSON or MessagePack buffers to HTTP handlers [^py-response][^server-responses][^pg-values]. Struct projection constructs trusted rows directly.
- Broker replies carry ordered columns, positional rows and typed JSON positions. Shared pipelines belong to their registry. They resolve storage aliases for each destination.
<!-- truth: end -->

## 1. Specification, Context & Provenance

The chapter applies the wire and serializer contracts to database sessions, typed queries, storage and notification delivery. The native and broker paths must agree on row shape, empty results, status and transaction boundaries.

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
| CH03-R08 | Provider, Storage, Pipeline & Proxy Optimizations | Upgrade `ArrowCursor.write_ipc_to_shm` with free-threaded mutability-safe PEP 3118 handling and eliminate triple copies in `_write_vtbarrow_cursor`; cache parsed URI/root in `ObjectStoreBackend._qualify` (extending `__slots__`); cache `StoragePipeline` in the owning registry; emit positional rows from providers while keeping `BrokerRPCResponse.rows` compatible with legacy dict-row doubles; replace double-encode in `_should_spill_select` with a short-circuiting size estimator; wire cached-statement execution and vectorcall hydration on `ProxySyncDriver`/`ProxyAsyncDriver`. | [^provider-arrow][^sqlspec-storage][^provider-base][^sqlspec-proxy] |
| CH03-R09 | Consumer Redundant JSON/MsgPack Removal | Remove multi-pass or throwaway JSON/MsgPack conversions in `postgres/change_stream.py`, `sqlspec/events.py` (preserving `encode_notify_payload`/`decode_notify_payload` envelope framing), `_adk/_exec.py`, and `framework/live.py` (preserving `_encoding_changed(frame, canonical)` signature with immutable-value short-circuit). | [^pg-change-stream][^sqlspec-events][^adk-exec][^live-state] |

### Lifecycle and data ownership

Request teardown uses the handler result before middleware and response encoding. Exceptions roll back. Replicas only leave the session context. When a guard or provider reads the DI context dynamically the route captures status conservatively.

Only the live SQLSpec connection can execute a projection. Active observers and custom dispatch or result hooks require ordinary SQLSpec dispatch. The driver preserves declared JSON types on this path. Configuration builders cache private templates because callers can still mutate a frozen SQLSpec configuration.

The shared database crate owns row encoding. A capsule transfers ownership once between native extensions. Mutable or unknown buffers require a snapshot before detached work. Arrow spills carry lease information and a single segment name. A broker that lacks PyArrow keeps results inline.

DuckDB cache options are opt-in. Prepared statement reuse belongs to chapter 04.

## 3. Documentation & OKF Knowledge Plan

Defer final OKF knowledge promotion, ADR authoring, and public changelog updates to `ch08-annotations-docs-verification` once `ch03`–`ch07` settle, per the root specification. This chapter feeds:
- `adr-010-direct-db-to-http-data-plane.md` (`RowWireEncoder`, `rows_to_structs`, `RawJsonResponse`, `RawMsgPackResponse`, `return_format`, `json_decode_mode="raw"`, `select_raw_json_value()`).
- `adr-011-route-scoped-sqlspec-plugin.md` (compile-time DI graph inspection and lock-free `DIContext` teardown).
- Updates to `knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md`, `knowledge/domains/extensions/sqlspec-limitations.md`, `knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md`, and `knowledge/domains/data/database-drivers-and-dialers.md`.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Owning Tasks | Verification Strategy | Canonical Test Targets |
| --- | --- | --- | --- |
| CH03-R01 (`SQLSpecPlugin` + `DIContext`) | `ch03:t01`, `ch03:t37`, `ch03:t02` | `behavior_tdd` | `src/py/tests/unit/framework/test_di_context.py`, `src/py/tests/unit/framework/test_di_registry.py`, `src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py`, `src/py/tests/unit/server/test_dispatch_handler_spec.py` |
| CH03-R02 (`RawJsonResponse` / `RawMsgPackResponse`) | `ch03:t03`, `ch03:t04` | `behavior_tdd` | `cargo test -p vertebra-py`, `src/py/tests/unit/server/test_zero_copy_buffer.py`, `src/py/tests/unit/server/test_dispatch.py` |
| CH03-R03 (`RowWireEncoder` + Driver Wire Encoding + `ArrowCursor`) | `ch03:t03`, `ch03:t05`, `ch03:t06`, `ch03:t07`, `ch03:t08`, `ch03:t09`, `ch03:t10`, `ch03:t11`, `ch03:t13`, `ch03:t14`, `ch03:t15`, `ch03:t16` | `behavior_tdd` | `cargo test -p vertebra-db -p vertebra-postgres -p vertebra-sqlite -p vertebra-duckdb`, `src/py/tests/unit/db/test_arrow.py`, `src/py/tests/unit/extensions/sqlspec/test_driver.py` |
| CH03-R04 (`json_decode_mode="raw"`, `select_raw_json_value()`, PG UUID) | `ch03:t06`, `ch03:t07`, `ch03:t08`, `ch03:t09`, `ch03:t10`, `ch03:t11`, `ch03:t13`, `ch03:t14`, `ch03:t16` | `regression_tdd` | `src/py/tests/unit/db/adapters/postgres/test_types.py`, `src/py/tests/unit/db/adapters/postgres/test_single_call.py`, `src/py/tests/unit/extensions/sqlspec/test_driver.py` |
| CH03-R05 (Centralized Direct Vectorcall Struct Hydration) | `ch03:t05`, `ch03:t06`, `ch03:t07`, `ch03:t08`, `ch03:t09`, `ch03:t10`, `ch03:t11`, `ch03:t13`, `ch03:t14`, `ch03:t15`, `ch03:t16` | `behavior_tdd` | `cargo test -p vertebra-db --features pyo3`, `src/py/tests/unit/db/test_arrow.py`, `src/py/tests/unit/extensions/sqlspec/test_driver.py`, `src/py/tests/unit/extensions/sqlspec/test_cache_hit.py` |
| CH03-R06 (Engine Bindings, `execute_dml`, `StatementConfig`, Codecs) | `ch03:t16`, `ch03:t17`, `ch03:t18`, `ch03:t19`, `ch03:t20`, `ch03:t21`, `ch03:t22`, `ch03:t23`, `ch03:t24`, `ch03:t25`, `ch03:t26`, `ch03:t27`, `ch03:t32` | `regression_tdd` | `src/py/tests/unit/extensions/sqlspec/adapters/test_*.py`, `src/py/tests/unit/db/adapters/{mysql,mssql,bigquery}/test_driver.py` |
| CH03-R07 (`PyOnceLock` Bind Encoders & DuckDB Defaults) | `ch03:t10`, `ch03:t12`, `ch03:t13`, `ch03:t23` | `regression_tdd` | `cargo test -p vertebra-db -p vertebra-sqlite -p vertebra-duckdb`, `src/py/tests/unit/db/adapters/duckdb/test_config.py`, `src/py/tests/unit/db/adapters/duckdb/test_driver.py` |
| CH03-R08 (Provider, Storage, Pipeline & Proxy) | `ch03:t15`, `ch03:t16`, `ch03:t33`, `ch03:t34`, `ch03:t35` | `behavior_tdd` | `src/py/tests/unit/extensions/sqlspec/test_arrow.py`, `src/py/tests/unit/extensions/sqlspec/test_storage.py`, `src/py/tests/unit/extensions/sqlspec/test_provider.py`, `src/py/tests/unit/extensions/sqlspec/test_proxy.py` |
| CH03-R09 (Consumer JSON/MsgPack Cleanup) | `ch03:t32`, `ch03:t36` | `regression_tdd` | `src/py/tests/unit/db/adapters/postgres/test_change_stream.py`, `src/py/tests/unit/extensions/sqlspec/test_events.py`, `src/py/tests/unit/extensions/sqlspec/test_adk.py`, `src/py/tests/unit/framework/test_live_state.py` |

## 5. Implementation Plan

The six deferred ADK worksheets are covered by `ch03:t26` and `ch03:t27`.

### Task Checklist

- [x] [31e73c2c] ch03:t01 — Add `DIContext` attachments, `response_status`, callback teardown, and provider `DIContext` injection (tasks/t01-dicontext-attachments-and-provider-injection.md)
- [x] [3521f1f7] ch03:t02 — Refactor `SQLSpecPlugin` to route-scoped lock-free `DIContext` teardown (tasks/t02-route-scoped-lock-free-sqlspec-plugin.md)
- [x] [d5f8e24b] ch03:t03 — Implement Rust `RawJsonResponse` and `RawMsgPackResponse` with PEP 3118 and native batch fastpath (tasks/t03-rust-raw-json-msgpack-response-types.md)
- [x] [2132447a] ch03:t04 — Register `RawJsonResponse` and `RawMsgPackResponse` in `_vertebra.pyi`, `_DIRECT_SUBMIT_TYPES`, and `_fastpath_core.py` (tasks/t04-direct-submit-raw-response-python-wiring.md)
- [x] [e29ef401] ch03:t05 — Add shared `RowWireEncoder` trait, JSON and MsgPack sinks, `RawBytesCapsule`, and `PyObject_Vectorcall` `rows_to_structs` in `vertebra-db` (tasks/t05-vertebra-db-row-wire-encoder-and-capsule.md)
- [x] [47be52fc] ch03:t06 — Fix Postgres UUID projection, add `JsonDecodeMode::Raw`, and implement Postgres `RowWireEncoder` and cursor helpers (tasks/t06-postgres-uuid-raw-json-and-wire-encoder.md)
- [x] [47be52fc] ch03:t07 — Expose direct wire encoding, raw JSON mode, and `fetch_structs` on Postgres sync and async Rust clients (tasks/t07-postgres-clients-wire-and-structs.md)
- [x] [47be52fc] ch03:t08 — Expose direct wire encoding, raw JSON mode, and `fetch_structs` on Postgres pools and `_postgres.pyi` (tasks/t08-postgres-pool-stubs-and-py-drivers.md)
- [x] [47be52fc] ch03:t09 — Wire direct wire encoding, raw JSON, and `fetch_structs` on Python Postgres sync and async drivers (tasks/t09-postgres-py-driver-wire-and-structs.md)
- [x] [298148e2] ch03:t10 — Cache SQLite `PyOnceLock` JSON bind encoder and expose direct wire encoding, raw JSON, and `fetch_structs` (tasks/t10-sqlite-pyoncelock-encoder-wire-and-structs.md)
- [x] [298148e2] ch03:t11 — Wire direct wire encoding, raw JSON, and `fetch_structs` on Python SQLite sync and async drivers (tasks/t11-sqlite-py-driver-wire-and-structs.md)
- [x] [8c9ee1ab] ch03:t12 — Fix DuckDB `:memory:` defaults, delete `httpfs_connection_caching` string replace, and cache DuckDB `PyOnceLock` bind encoder (tasks/t12-duckdb-defaults-and-pyoncelock-encoder.md)
- [x] [47be52fc] ch03:t13 — Align DuckDB client defaults and expose direct wire encoding, raw JSON, and `fetch_structs` on DuckDB Rust clients (tasks/t13-duckdb-client-wire-structs-and-defaults.md)
- [x] [47be52fc] ch03:t14 — Update `_duckdb.pyi` and wire direct wire encoding, raw JSON, and `fetch_structs` on Python DuckDB drivers (tasks/t14-duckdb-stubs-and-py-drivers.md)
- [x] [afb80ad4] ch03:t15 — Add `ArrowCursor.to_json_buffer()`, `to_msgpack_buffer()`, `to_structs()`, and zero-copy PEP 3118 `write_ipc_to_shm` (tasks/t15-arrow-cursor-direct-buffers-structs-and-zero-copy-shm.md)
- [x] [9600444c] ch03:t16 — Add `return_format`, `json_decode_mode="raw"`, `select_raw_json_value()`, vectorcall `select*`, cached `StoragePipeline`, and centralized `StatementConfig` (tasks/t16-sqlspec-base-driver-return-format-raw-json-vectorcall-pipeline.md)
- [x] [d89ec906] ch03:t17 — Add `execute_dml` to sync and async MySQL native drivers (tasks/t17-mysql-execute-dml.md)
- [x] [d89ec906] ch03:t18 — Add `execute_dml` to sync and async MSSQL native drivers (tasks/t18-mssql-execute-dml.md)
- [x] [45ba6b69] ch03:t19 — Bind direct `execute_with_description` and `execute_dml` cache-hit executors and `execute` `@overloads` on Oracle SQLSpec drivers (tasks/t19-postgres-oracle-sqlspec-direct-bindings.md)
- [x] [aefe2960] ch03:t20 — Add `execute_dml` on BigQuery native drivers and bind direct cache-hit executors on BigQuery SQLSpec drivers (tasks/t20-bigquery-execute-dml-and-direct-bindings.md)
- [x] [aefe2960] ch03:t21 — Bind direct `execute_with_description` and `execute_dml` cache-hit executors on Spanner SQLSpec drivers (tasks/t21-spanner-sqlspec-direct-bindings.md)
- [x] [43379f14] ch03:t22 — Centralize `StatementConfig` and switch to Vertebra codecs in Postgres core, Postgres data dictionary, and Oracle core (tasks/t22-postgres-oracle-core-statement-config-and-codecs.md)
- [x] [43379f14] ch03:t23 — Centralize `StatementConfig`, switch to Vertebra codecs, and fix DuckDB defaults in Oracle data dictionary, SQLite core, and DuckDB core (tasks/t23-oracle-dd-sqlite-duckdb-core-config-and-codecs.md)
- [x] [43379f14] ch03:t24 — Centralize `StatementConfig` and switch to Vertebra codecs in MySQL, MSSQL, and BigQuery core modules (tasks/t24-mysql-mssql-bigquery-core-config-and-codecs.md)
- [x] [43379f14] ch03:t25 — Centralize `StatementConfig` and switch to Vertebra codecs in Spanner core, Spanner events, and BigQuery ADK common (tasks/t25-spanner-core-events-and-bigquery-adk-codecs.md)
- [x] [cb2dd867] ch03:t26 — Switch SQLite, DuckDB, and BigQuery ADK stores to Vertebra codecs (tasks/t26-embedded-bigquery-adk-vertebra-codecs.md)
- [x] [cb2dd867] ch03:t27 — Switch MySQL, MSSQL, and Spanner ADK stores to Vertebra codecs (tasks/t27-mysql-mssql-spanner-adk-vertebra-codecs.md)
- [-] ch03:t26-legacy — Superseded: SQLite ADK codecs consolidated into `ch03:t26` (tasks/t26-sqlite-adk-vertebra-codecs.md)
- [-] ch03:t27-legacy — Superseded: DuckDB ADK codecs consolidated into `ch03:t26` (tasks/t27-duckdb-adk-vertebra-codecs.md)
- [-] ch03:t28 — Superseded: MySQL ADK codecs consolidated into `ch03:t27` (tasks/t28-mysql-adk-vertebra-codecs.md)
- [-] ch03:t29 — Superseded: MSSQL ADK codecs consolidated into `ch03:t27` (tasks/t29-mssql-adk-vertebra-codecs.md)
- [-] ch03:t30 — Superseded: MySQL session, MSSQL session, and BigQuery memory ADK codecs consolidated into `ch03:t26` and `ch03:t27` (tasks/t30-mysql-mssql-bigquery-adk-session-memory-codecs.md)
- [-] ch03:t31 — Superseded: Spanner ADK codecs consolidated into `ch03:t27` (tasks/t31-spanner-adk-vertebra-codecs.md)
- [x] [cb2dd867] ch03:t32 — Fix redundant JSON passes in `sqlspec/events.py` and `_adk/_exec.py` and switch Spanner ADK session to Vertebra codecs (tasks/t32-events-adk-exec-redundant-json-and-spanner-session.md)
- [x] [4ccc33b9] ch03:t33 — Eliminate triple copy in `src/py/vertebra/extensions/sqlspec/provider/arrow.py::_write_vtbarrow_cursor` and cache URI/root in `ObjectStoreBackend._qualify` (tasks/t33-provider-arrow-zero-copy-and-storage-qualify-cache.md)
- [x] [389d37cd] ch03:t34 — Emit positional rows in `_BaseSQLSpecProvider` and remove double-encode in `_should_spill_select` (tasks/t34-broker-rpc-schema-and-provider-base.md)
- [x] [57b99760] ch03:t35 — Emit positional rows from SQLSpec providers and wire cached-statement execution plus vectorcall hydration on `Proxy*Driver` (tasks/t35-provider-sync-async-and-proxy-cached-vectorcall.md)
- [x] [229f177d] ch03:t36 — Remove redundant JSON and MessagePack passes in `postgres/change_stream.py` and `framework/live.py` (tasks/t36-eliminate-redundant-json-passes-queues-cdc-live.md)

- [x] [e29ef401] ch03:t37 — Capture the response status on request DIContext scopes for plugin-flagged routes (tasks/t37-request-scope-response-status-capture.md)

### Execution Order

Start after the routing and serializer reviews. Use up to four workers on ready tasks. The list gives priority among tasks whose dependencies are complete.
Run `make dev-ext` and stub checks for `t04`, `t12` and `t15` in isolation.
Serialize all extension installs and keep Python tests out of the environment during installation.
Status capture in `t37` precedes the plugin switch in `t02`.

1. `ch03:t01`, `ch03:t03`, `ch03:t17`, `ch03:t18`, `ch03:t36`
2. `ch03:t04`, `ch03:t05`
3. `ch03:t37`, `ch03:t12`
4. `ch03:t02`
5. Validate the core extension after the isolated build.
6. `ch03:t15`
7. `ch03:t06`, `ch03:t10`, `ch03:t13`, `ch03:t33`
8. `ch03:t07`, `ch03:t11`, `ch03:t14`, `ch03:t34`
9. `ch03:t08`
10. `ch03:t09`
11. `ch03:t16`
12. `ch03:t19`, `ch03:t20`, `ch03:t21`, `ch03:t22`, `ch03:t23`, `ch03:t24`, `ch03:t25`, `ch03:t35`
13. `ch03:t26`, `ch03:t27`
14. `ch03:t32`

### Fast Chapter Gate

Run once with the extensions built by the worksheets. Keep this check under 60 seconds.

```bash
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py src/py/tests/unit/extensions/sqlspec/test_driver.py src/py/tests/unit/server/test_zero_copy_buffer.py src/py/tests/unit/db/test_arrow.py
```

### Extended verification for `ch08`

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

The chapter passes the 525-test gate. The expanded driver, cache and plugin suite passes on installed SQLSpec and the performance branch. Live coverage includes PostgreSQL 18 wire projections and MySQL and SQL Server conformance.
