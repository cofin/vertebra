---
type: Spec
parent_flow: backlog-fixes
chapter_id: ch06-mssql-db2-sybase-mongodb-datafusion
title: "SQL Server, Db2, Sybase, MongoDB, and DataFusion Backlog Fixes"
description: "Resolve 8 backlog issues (#473, #474, #478, #479, #481, #482, #483, #542) across MSSQL, Databricks Thrift, Db2, Sybase, MongoDB, and DataFusion in one stacked PR."
status: draft
state: completed
planning_status: complete
depends_on_chapters:
  - ch05-duckdb-sqlite-bigquery-spanner-databricks
replan_trigger: null
current_task: null
planning_quality: standard
planning_degraded_reason: null
kind: Spec
parent_prd: null
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
last_reviewed_commit: ca739c62e
created_at: "2026-12-15T22:33:21Z"
tags:
  - mssql
  - db2
  - sybase
  - mongodb
  - datafusion
  - databricks
  - sqlspec
sources:
  - id: mssql-transport
    resource: "repo:src/rs/vertebra-mssql/src/transport.rs::MssqlSession"
    title: "MSSQL TDS 7.4 session transport and sp_executesql execution"
  - id: mssql-cursor
    resource: "repo:src/rs/vertebra-mssql/src/cursor.rs::SyncMSSQLCursor"
    title: "MSSQL sync and async PEP 249 cursors"
  - id: mssql-config-py
    resource: "repo:src/py/vertebra/db/adapters/mssql/config.py::MSSQLConfig"
    title: "MSSQL Python config, ca_pem validation, and Entra transport checks"
  - id: sqlspec-mssql-core
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py::build_connection_config"
    title: "SQLSpec MSSQL connection config builder and Entra rejection guard"
  - id: sqlspec-mssql-driver
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mssql/driver.py::MSSQLSyncDriver"
    title: "SQLSpec MSSQL sync and async drivers"
  - id: sqlspec-mssql-memory
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/memory.py::_MSSQLADKMemorySQLMixin"
    title: "SQLSpec MSSQL ADK memory store DDL and vector search guard"
  - id: dbx-thrift-proto
    resource: "repo:src/rs/vertebra-databricks/src/thrift_proto.rs::BinaryWriter"
    title: "Databricks Thrift binary writer and length encoding"
  - id: dbx-thrift-fetch
    resource: "repo:src/rs/vertebra-databricks/src/thrift_fetch.rs::fetch_all_inner"
    title: "Databricks Thrift FetchResults and Cloud Fetch downloader"
  - id: db2-broker
    resource: "repo:src/rs/vertebra-db2/src/broker.rs::Db2BrokerBackend"
    title: "Db2 SHM broker backend and DBRPC execution"
  - id: db2-driver
    resource: "repo:src/py/vertebra/db/adapters/db2/driver.py::SyncDB2Driver"
    title: "Db2 sync and async Python drivers"
  - id: sybase-broker
    resource: "repo:src/rs/vertebra-sybase/src/broker.rs::SybaseBrokerBackend"
    title: "Sybase SHM broker backend and DBRPC execution"
  - id: sybase-session
    resource: "repo:src/rs/vertebra-sybase/src/session.rs::SybaseSession"
    title: "Sybase TDS 5.0 session and ENCRYPT4 login negotiation"
  - id: sybase-driver
    resource: "repo:src/py/vertebra/db/adapters/sybase/driver.py::SyncSybaseDriver"
    title: "Sybase sync and async Python drivers"
  - id: mongo-config-rs
    resource: "repo:src/rs/vertebra-mongodb/src/config.rs::MongoClientConfig"
    title: "MongoDB Rust config and authentication mechanism parser"
  - id: mongo-driver-py
    resource: "repo:src/py/vertebra/db/adapters/mongodb/driver.py::SyncMongoDBDriver"
    title: "MongoDB sync and async Python drivers"
  - id: datafusion-core
    resource: "repo:src/py/vertebra/db/adapters/datafusion/core.py::DataFusionCore"
    title: "DataFusion session builder and source registration helpers"
---

# Chapter 06: SQL Server, Db2, Sybase, MongoDB, and DataFusion Backlog Fixes

<!-- truth: start -->
- Resolves all 8 issues assigned to `ch06-mssql-db2-sybase-mongodb-datafusion` (`#473`, `#474`, `#478`, `#479`, `#481`, `#482`, `#483`, `#542`) across 17 worksheets (`ch06:t01`–`ch06:t17`) targeting one stacked PR after `ch05-duckdb-sqlite-bigquery-spanner-databricks`.
- Multi-engine issue `#542` splits into engine-scoped tasks (`ch06:t07`–`t08` Databricks, `ch06:t09` Db2, `ch06:t11` Sybase); `#473`, `#474`, and `#482` split across Rust FFI, Python driver, and SQLSpec boundaries so every task stays at or below ~230 LOC and keeps ready tasks on separate files.
- Shared `ch06` files are serialized via `depends_on` (`t01 -> t02 -> t03 -> t04 -> t05 -> t06`, `t07 -> t08`, `t09 -> t10`, `t11 -> t12`, `t13 -> t14 -> t15 -> t16`), while DataFusion (`t17`) is an independent leaf.
- Native Rust edits rebuild `vertebra-mssql`, `vertebra-databricks`, `vertebra-db2`, `vertebra-sybase`, and `vertebra-mongodb` via `make dev-ext` / `make dev` before Python tests and `stubtest`.
- Shared docs (`CHANGELOG.md`, `AGENTS.md`, and `.agents/bundles/knowledge/**` limitation files) are updated only in `ch12-packaging-and-docs` (`#529`).
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Scope & Verified Baseline

Direct inspection of the repository established the live gaps for all 8 backlog issues:

- **`#473` (MSSQL TDS reset, `nextset()`, `ca_pem`, Entra params)**: `MssqlSession` wraps `tiberius::Client` without setting the TDS `RESETCONNECTION` (`0x08`) packet header flag on pooled reuse or exposing `reset_session()`[^mssql-transport]. `execute_query` discards result sets after the first `stored_result_index`, and `SyncMSSQLCursor`/`AsyncMSSQLCursor` omit `nextset()`[^mssql-cursor]. `MSSQLConfig.ca_pem` accepts only `bytes` (rejecting `str`) and `from_url` does not parse `ca_pem` or Entra URL parameters, while `src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py::_reject_entra_auth_params` rejects Entra credential keys rather than constructing `AzureEntraTokenProvider` (ROPC `ActiveDirectoryPassword` remains disallowed)[^mssql-config-py][^sqlspec-mssql-core].
- **`#474` (MSSQL tenant enforcement & `VECTOR_DISTANCE`)**: `MSSQLSyncDriver` and `MSSQLAsyncDriver` inherit `BaseSyncDriver.apply_tenant_predicate` (`NotSupportedError`) without `SESSION_CONTEXT` support (`sp_set_session_context`)[^sqlspec-mssql-driver]. `MSSQLSyncADKMemoryStore` and `MSSQLAsyncADKMemoryStore` raise `ImproperConfigurationError` whenever `embedding` is provided instead of supporting SQL Server 2025 `VECTOR(N)` and `VECTOR_DISTANCE('cosine', ...)`[^sqlspec-mssql-memory].
- **`#478` (Db2 `pipeline()`)**: `SyncDB2Driver` and `AsyncDB2Driver` expose transaction and savepoint methods (`begin`, `commit`, `rollback`, `savepoint`, `rollback_to_savepoint`, `release_savepoint`) but omit `pipeline()`[^db2-driver].
- **`#479` (Sybase `pipeline()` & `load_from_arrow`)**: `SyncSybaseDriver` and `AsyncSybaseDriver` omit `pipeline()`, and `load_from_arrow` raises `NotSupportedError`[^sybase-driver].
- **`#481` (MongoDB `pipeline()`)**: `SyncMongoDBDriver` and `AsyncMongoDBDriver` implement `aggregate(collection, pipeline)` but lack a driver-level `pipeline()` batching context manager for commands and reads/writes[^mongo-driver-py].
- **`#482` (MongoDB `GSSAPI` authentication)**: `vertebra-mongodb/Cargo.toml`, `MongoClientConfig`, and `MongoDBConfig` explicitly reject `auth_mechanism="GSSAPI"` with `NotSupportedError` and omit Kerberos service-name, realm, and hostname canonicalization properties[^mongo-config-rs].
- **`#483` (DataFusion remote & object-store sources)**: `DataFusionCore.resolve_local_path` rejects non-`file://` URIs, `register_file_source` only registers local paths or in-memory Arrow tables, and `register_parquet_from_store` handles Parquet only without `s3://`, `gs://`, `az://`, `r2://`, or `oci://` integration via `vertebra.storage`[^datafusion-core].
- **`#542` (Databricks Thrift, Db2 cancel/LOBs, Sybase pooling/plaintext retry)**: `BinaryWriter` (`thrift_proto.rs`) panics via `.expect("... fits in i32")`[^dbx-thrift-proto], and `thrift_fetch.rs` maps expired Cloud Fetch links (`DownloadError::Expired`) straight to a fatal error without refreshing[^dbx-thrift-fetch]. `Db2BrokerBackend` makes `DbRpcOp::Cancel` a no-op and maps `Db2CellValue::Lob(_)` to `Null`[^db2-broker]. `SybaseBrokerBackend::open_pool` holds one `SybaseClient` ignoring `max_size`[^sybase-broker], and `SybaseSession::connect` silently retries plaintext under `SybasePasswordEncryption::Auto` (`validate_database_name` already rejects `]`, needing explicit verification)[^sybase-session].

### 1.2 Chapter Dependencies

`ch06-mssql-db2-sybase-mongodb-datafusion` depends on `ch05-duckdb-sqlite-bigquery-spanner-databricks` because `#542` edits `src/rs/vertebra-databricks/`. Downstream chapters `ch07-redis-valkey-cloud-tls-driver-api` (`#486`, `#538`, `#539`), `ch08-queues-broker-shm-cache-pubsub` (`#491`, `#494`), `ch09-sqlspec-sqlalchemy-host-extensions`, and `ch12-packaging-and-docs` (`#529`, `#552`) depend on `ch06`.

## 2. Requirements, Concrete Contracts & Architecture

### Requirements (`C6.R1`..`C6.R8`)

- **`C6.R1` (`#473` -> `ch06:t01`–`t04`)**: Wrap `TransportStream` in `MssqlSession` with an atomic `reset_next_packet` hook that ORs `0x08` (`RESETCONNECTION`) into the next TDS `SQLBatch`/`RPCRequest` packet header on pooled session reuse or `reset_session()`[^mssql-transport]. Buffer all result sets in `MssqlQueryResult` and expose `nextset()` on `SyncMSSQLCursor`, `AsyncMSSQLCursor`, `_mssql.pyi`, and `_AsyncMSSQLTokenCursor`[^mssql-cursor]. Normalize `ca_pem: bytes | str | None` in `MSSQLConfig` and `MSSQLConnectionParams`, parse `ca_pem` and Entra parameters in `MSSQLConfig.from_url`, and construct `AzureEntraTokenProvider` from valid Entra keys in `sqlspec/adapters/mssql/core.py` while keeping `ActiveDirectoryPassword` ROPC rejected[^mssql-config-py][^sqlspec-mssql-core].
- **`C6.R2` (`#474` -> `ch06:t05`–`t06`)**: Implement `apply_tenant_predicate` (plus `build_session_context_sql` / `build_tenant_predicate_sql` using `sp_set_session_context` and `SESSION_CONTEXT`) on `MSSQLSyncDriver` and `MSSQLAsyncDriver`[^sqlspec-mssql-driver]. Add SQL Server 2025 `VECTOR(N)` DDL, `mssql_vector_literal`, and `VECTOR_DISTANCE('cosine', ...)` search support in `sqlspec/adapters/mssql/core.py` and `adk/memory.py` with cosine-similarity fallback when vector columns are disabled[^sqlspec-mssql-memory].
- **`C6.R3` (`#542` Databricks -> `ch06:t07`–`t08`)**: Replace `.expect(...)` i32 casts in `BinaryWriter` (`thrift_proto.rs`) with `Result<(), DatabricksError>` returning `DatabricksError::Codec`[^dbx-thrift-proto]. Refresh expired Cloud Fetch presigned links on `DownloadError::Expired` (`403`/`404`) in `thrift_fetch.rs` via `FetchResults` page re-fetch and classify Thrift network timeouts (`is_timeout()`, `TOperationState::TimedOut`) as transient `DatabricksError::Timeout`[^dbx-thrift-fetch].
- **`C6.R4` (`#542` Db2 + `#478` -> `ch06:t09`–`t10`)**: Wire `Db2BrokerBackend` `DbRpcOp::Cancel` to registered active cancel handles and materialize `Db2CellValue::Lob` values cleanly in `Db2BrokerBackend` / `Db2StatementRunner` instead of emitting `DbRpcScalar::Null`[^db2-broker]. Add `SyncDB2Pipeline` and `AsyncDB2Pipeline` in `db2/pipeline.py` wired to `SyncDB2Driver.pipeline()` and `AsyncDB2Driver.pipeline()` with `SAVEPOINT ... ON ROLLBACK RETAIN CURSORS` nesting[^db2-driver].
- **`C6.R5` (`#542` Sybase + `#479` -> `ch06:t11`–`t12`)**: Upgrade `SybaseBrokerBackend` to maintain a bounded multi-client pool honoring `max_size`, require explicit `allow_plaintext_login: bool` opt-in before `SybasePasswordEncryption::Auto` falls back to plaintext login, and verify `]` rejection in `validate_database_name`[^sybase-broker][^sybase-session]. Add `SyncSybasePipeline`/`AsyncSybasePipeline` and implement `load_from_arrow` on `SyncSybaseDriver`/`AsyncSybaseDriver` via `_table_to_rows_and_cols` and `execute_many`[^sybase-driver].
- **`C6.R6` (`#482` -> `ch06:t13`–`t15`)**: Add optional `gssapi-auth = ["mongodb/gssapi-auth"]` and `GSSAPI_AUTH_COMPILED` to `vertebra-mongodb`, expose `gssapi_service_name`, `gssapi_service_realm`, and `gssapi_canonicalize_host_name` across Rust `MongoClientConfig`, PyO3 kwargs, `_mongodb.pyi`, and Python `MongoDBConfig`, and build `AuthMechanism::Gssapi` credentials with `mechanism_properties` when compiled[^mongo-config-rs].
- **`C6.R7` (`#481` -> `ch06:t16`)**: Add `SyncMongoDBPipeline` and `AsyncMongoDBPipeline` in `mongodb/pipeline.py` wired to `SyncMongoDBDriver.pipeline()` and `AsyncMongoDBDriver.pipeline()`, executing queued commands and operations sequentially and returning ordered results[^mongo-driver-py].
- **`C6.R8` (`#483` -> `ch06:t17`)**: Enable `DataFusionEngine` and `DataFusionCore` to register `s3://`, `gs://`, `az://`, `r2://`, and `oci://` sources and `SyncObjectStore` datasets across `parquet`, `csv`, `ndjson`, and `arrow` formats via `vertebra.storage`[^datafusion-core].

### Non-Goals

- Do not edit `CHANGELOG.md`, `AGENTS.md`, or `.agents/bundles/knowledge/**` (`ch12-packaging-and-docs` owns shared documentation updates).
- Do not add standalone `test_*remediation*.py` or `test_*audit*.py` files; extend canonical test suites only.
- Do not require live SQL Server, Db2, Sybase, MongoDB Kerberos KDC, Databricks, or cloud object-store servers in unit suites; verify via loopback wire harnesses, storage doubles, and protocol unit tests.

### Failure Modes

- **TDS stream desynchronization on `nextset()` or `RESETCONNECTION` (`#473`)**: `ResettableStream` must flip `0x08` only on packet 0 of a new request header (`SQLBatch` or `RPCRequest`) rather than continuation packets, and `MssqlCursorCore` must clear stale rows/description when `nextset()` returns `False`.
- **Silent plaintext credential downgrade (`#542`)**: `SybasePasswordEncryption::Auto` must never retry plaintext login unless `allow_plaintext_login=True` is explicitly configured; `ActiveDirectoryPassword` (Entra ROPC) in MSSQL must remain rejected.
- **Unbound Cargo `gssapi-auth` system dependency (`#482`)**: Keep `gssapi-auth` as an opt-in Cargo feature (matching `aws-auth`) so default builds without `libkrb5-dev` continue compiling cleanly while validating `GSSAPI` config fields in both Rust and Python.

### Alternatives Considered

| Decision | Selected Shape | Alternatives Rejected | Trade-Off (Depth, Locality, Adapter Count) |
| --- | --- | --- | --- |
| MSSQL TDS `RESETCONNECTION` (`#473`) | Wrap `TransportStream` inside `MssqlSession`[^mssql-transport] with an atomic `reset_next_packet` byte-1 OR hook + `reset_session()` | (B) Execute `EXEC sp_reset_connection` T-SQL batch only; (C) Fork `tiberius` `0.13.0` | **Depth:** high (`1` transparent stream hook); **Locality:** isolated to `vertebra-mssql`; **Adapters:** `0` forked crates, whereas (B) omits the `0x08` wire flag and (C) adds fork maintenance. |
| Sybase `load_from_arrow` (`#479`) | Coerce Arrow inputs via `_table_to_rows_and_cols` in `sybase/driver.py`[^sybase-driver] and delegate to `execute_many` | (B) Add a separate TDS 5.0 BCP bulk-protocol stack in `vertebra-sybase`; (C) Keep raising `NotSupportedError` | **Depth:** high (reuses existing prepared dynamic statements); **Locality:** 1 Python module; **Adapters:** `0` new wire subprotocols, matching `db2/driver.py`. |
| MongoDB `GSSAPI` feature gating (`#482`) | Mirror `aws-auth` with `gssapi-auth = ["mongodb/gssapi-auth"]` and `GSSAPI_AUTH_COMPILED` in `vertebra-mongodb`[^mongo-config-rs] | (B) Enable `mongodb/gssapi-auth` unconditionally in default features; (C) Pure-Python Kerberos wrapper | **Depth:** high (`1` config/credential path); **Locality:** `vertebra-mongodb` + `mongodb/config.py`; **Adapters:** `0`, avoiding mandatory `libkrb5` build failures on default builds. |

## 3. Documentation & OKF Knowledge Plan

Checklist status: `[0/3 deferred to ch12]`

| Target | Planned Update | Owning Chapter |
| --- | --- | --- |
| `.agents/bundles/knowledge/domains/data/database-driver-limitations.md` | Reflect MSSQL `nextset()`/`RESETCONNECTION`/`ca_pem` fixes (`#473`), Sybase pooling/auth (`#542`), Sybase `load_from_arrow` (`#479`), MongoDB `GSSAPI` feature (`#482`), and DataFusion remote stores (`#483`) | `ch12-packaging-and-docs` |
| `.agents/bundles/knowledge/domains/data/rust-driver-crate-limitations.md` | Remove resolved Databricks Cloud Fetch refresh / i32 panic (`#542`) and Db2 broker `Cancel`/`Lob` caveats (`#542`) | `ch12-packaging-and-docs` |
| `.agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md` | Document MSSQL `SESSION_CONTEXT` tenant enforcement, `VECTOR_DISTANCE`, `ca_pem`, and Entra forwarding (`#473`, `#474`) | `ch12-packaging-and-docs` |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Issue | Task ID | Primary Files | Primary Verification |
| --- | --- | --- | --- | --- |
| `C6.R1` TDS `RESETCONNECTION` & `nextset()` core | `#473` | `ch06:t01` | `vertebra-mssql/src/{codecs,transport,cursor}.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mssql` |
| `C6.R1` MSSQL `reset_session()` & stubs | `#473` | `ch06:t02` | `vertebra-mssql/src/{client,py_client}.rs`, `_mssql.pyi` | `make dev-ext EXT=mssql && uv run --no-sync pytest src/py/tests/unit/db/adapters/mssql/test_driver.py -q --tb=short` |
| `C6.R1` MSSQL Python `ca_pem` & Entra URL/config | `#473` | `ch06:t03` | `db/adapters/mssql/{config,core,driver}.py` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/mssql/test_config.py src/py/tests/unit/db/adapters/mssql/test_cursor.py -q --tb=short` |
| `C6.R1` SQLSpec MSSQL `ca_pem` & Entra forwarding | `#473` | `ch06:t04` | `sqlspec/adapters/mssql/{_typing,core}.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py -q --tb=short` |
| `C6.R2` SQLSpec MSSQL `SESSION_CONTEXT` tenant | `#474` | `ch06:t05` | `sqlspec/adapters/mssql/{core,driver}.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py -k tenant -q --tb=short` |
| `C6.R2` SQLSpec MSSQL `VECTOR_DISTANCE` memory | `#474` | `ch06:t06` | `sqlspec/adapters/mssql/adk/{_common,memory}.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py -q --tb=short` |
| `C6.R3` Databricks Thrift `i32` overflow & orientation | `#542` | `ch06:t07` | `vertebra-databricks/src/thrift_{proto,types,decode,client,fetch}.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --test databricks_thrift_tests` |
| `C6.R3` Databricks Cloud Fetch refresh & timeouts | `#542` | `ch06:t08` | `vertebra-databricks/src/{thrift_fetch,thrift_client,errors}.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --test databricks_thrift_fetch_tests` |
| `C6.R4` Db2 broker `Cancel` & progressive LOBs | `#542` | `ch06:t09` | `vertebra-db2/src/{broker,runner}.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2` |
| `C6.R4` Db2 sync & async `pipeline()` | `#478` | `ch06:t10` | `db/adapters/db2/{pipeline,driver,__init__}.py` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/db2/test_driver.py -q --tb=short` |
| `C6.R5` Sybase pooling, `]` check, plaintext opt-in | `#542` | `ch06:t11` | `vertebra-sybase/src/{broker,session,config}.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase && make dev-ext EXT=sybase && uv run --no-sync pytest src/py/tests/unit/db/adapters/sybase/test_config.py -q --tb=short` |
| `C6.R5` Sybase `pipeline()` & `load_from_arrow` | `#479` | `ch06:t12` | `db/adapters/sybase/{pipeline,driver,__init__}.py` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/sybase/test_driver.py -q --tb=short` |
| `C6.R6` MongoDB Rust `gssapi-auth` & config | `#482` | `ch06:t13` | `vertebra-mongodb/{Cargo.toml,src/lib.rs,src/config.rs}` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb` |
| `C6.R6` MongoDB PyO3 GSSAPI bindings | `#482` | `ch06:t14` | `vertebra-mongodb/src/{py_client_args,py_sync_client,py_async_client}.rs` | `make dev-ext EXT=mongodb && uv run --no-sync pytest src/py/tests/unit/db/adapters/mongodb/test_core.py -q --tb=short` |
| `C6.R6` MongoDB Python GSSAPI config & stubs | `#482` | `ch06:t15` | `db/adapters/mongodb/{config,core}.py`, `_mongodb.pyi` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/mongodb/test_config.py src/py/tests/unit/db/adapters/mongodb/test_bson.py -q --tb=short` |
| `C6.R7` MongoDB sync & async `pipeline()` | `#481` | `ch06:t16` | `db/adapters/mongodb/{pipeline,driver,__init__}.py` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/mongodb/test_driver.py -q --tb=short` |
| `C6.R8` DataFusion remote & object-store sources | `#483` | `ch06:t17` | `db/adapters/datafusion/{core,driver}.py` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/datafusion/test_datafusion.py -q --tb=short` |

## 5. Implementation Plan

### Tasks

- [x] [b663cba] `ch06:t01` — MSSQL Rust TDS `RESETCONNECTION` stream flag and `nextset()` multi-result buffering (`#473`)
- [x] [b663cba] `ch06:t02` — MSSQL Rust client `reset_session()` hook and `_mssql.pyi` stubs (`#473`)
- [x] [b663cba] `ch06:t03` — MSSQL Python `ca_pem` normalization, Entra URL/config forwarding, and `_AsyncMSSQLTokenCursor.nextset()` (`#473`)
- [x] [b663cba] `ch06:t04` — SQLSpec MSSQL `ca_pem` and Entra parameter forwarding (`#473`)
- [x] [b663cba] `ch06:t05` — SQLSpec MSSQL `SESSION_CONTEXT` tenant enforcement (`#474`)
- [x] [b663cba] `ch06:t06` — SQLSpec MSSQL 2025 `VECTOR(N)` and `VECTOR_DISTANCE` ADK memory search (`#474`)
- [x] [b663cba] `ch06:t07` — Databricks Thrift `i32` overflow error handling and orientation encoding (`#542`)
- [x] [b663cba] `ch06:t08` — Databricks Thrift Cloud Fetch presigned URL refresh and transient timeout classification (`#542`)
- [x] [b663cba] `ch06:t09` — Db2 broker `DbRpcOp::Cancel` and progressive LOB value handling (`#542`)
- [x] [b663cba] `ch06:t10` — IBM Db2 sync and async `pipeline()` transactional batching (`#478`)
- [x] [b663cba] `ch06:t11` — Sybase broker connection pooling (`max_size`), `]` database validation test, and opt-in plaintext retry (`#542`)
- [x] [b663cba] `ch06:t12` — SAP ASE / Sybase `pipeline()` and `load_from_arrow` bulk ingestion (`#479`)
- [x] [b663cba] `ch06:t13` — MongoDB Rust `gssapi-auth` Cargo feature and credential config (`#482`)
- [x] [b663cba] `ch06:t14` — MongoDB PyO3 GSSAPI client arguments and constructors (`#482`)
- [x] [b663cba] `ch06:t15` — MongoDB Python `GSSAPI` configuration, kwargs forwarding, and `_mongodb.pyi` (`#482`)
- [x] [b663cba] `ch06:t16` — MongoDB sync and async `pipeline()` batched command and operation execution (`#481`)
- [x] [b663cba] `ch06:t17` — DataFusion remote `s3://`, `gs://`, `az://`, `r2://`, `oci://` and `SyncObjectStore` sources (`#483`)

### Chapter Verification Checkpoint

After completing `ch06:t01`–`t17` and rebuilding touched PyO3 extensions (`make dev-ext EXT=mssql`, `make dev-ext EXT=databricks`, `make dev-ext EXT=db2`, `make dev-ext EXT=sybase`, `make dev-ext EXT=mongodb`), run the scoped Fast Chapter Gate: `make mssql-test && make db2-test && make sybase-test && make mongodb-test && make databricks-test` plus `uv run --no-sync pytest src/py/tests/unit/db/adapters/datafusion/test_datafusion.py src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py -q --tb=short`.

## 6. Current State & Remaining Plan Snapshot

Chapter 6 specification and 17 task worksheets (`ch06:t01`–`ch06:t17`) are planned (`status: draft`, `state: planned`, `planning_status: complete`, `plan_revision: 1`, `plan_commit: "468b320"`). All 17 tasks await execution after `ch05-duckdb-sqlite-bigquery-spanner-databricks` merges.
