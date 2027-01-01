---
type: Spec
flow_id: vdp-stacked-prs
parent_flow: vdp-stacked-prs
chapter_id: ch16-datafusion-federation
title: "DataFusion Native Object-Store ListingTable, Lakehouse & Relational Pushdown (#731)"
description: "Upgrade DataFusionEngine (DataFusion 55+) with native object-store ListingTable scans, vertebra.db.lake Iceberg/DuckLake registration, pushdown relational TableProvider wrappers over Arrow C Streams, and real ApexFederatedQuery execution."
status: stable
state: planned
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
depends_on_chapters:
  - ch02-arrow-stream-and-c-abi
  - ch12-snowflake-driver-and-wheel
  - ch13-lake-iceberg-and-ducklake
  - ch15-ords-clean-break-and-api
replan_trigger: null
plan_revision: 2
plan_commit: "9e85026a8"
current_task: "ch16:t01"
last_verified_checkpoint: null
last_reviewed_commit: null
generated:
  by: "flow/0.30.1"
  at: "2027-01-01T22:30:00Z"
verified:
  - by: "agent:spec-reviewer"
    at: "2027-01-01T23:21:01Z"
    commit: "9e85026a8"
sources:
  - id: df-config
    resource: repo:python/vertebra/db/adapters/datafusion/config.py::TableRegistration
    title: "Current DataFusionConfig and TableRegistration definitions"
  - id: df-core
    resource: repo:python/vertebra/db/adapters/datafusion/core.py::DataFusionCore
    title: "Current DataFusionCore session builder and single-file RAM store loader"
  - id: df-driver
    resource: repo:python/vertebra/db/adapters/datafusion/driver.py::DataFusionEngine
    title: "Current DataFusionEngine registration and SQL execution surface"
  - id: db-arrow
    resource: repo:python/vertebra/db/arrow.py::ArrowCursor
    title: "Shared ArrowCursor with __arrow_c_stream__ zero-copy PyCapsule export"
  - id: db-sync-driver
    resource: repo:python/vertebra/db/driver/_sync.py::SyncDatabaseDriver
    title: "Base sync database driver select_to_arrow and stream_arrow_batches contracts"
  - id: db-async-driver
    resource: repo:python/vertebra/db/driver/_async.py::AsyncDatabaseDriver
    title: "Base async database driver Arrow streaming contracts"
  - id: db-registry
    resource: repo:python/vertebra/db/registry.py::DatabaseRegistry
    title: "Polymorphic DatabaseRegistry URL and driver resolver"
  - id: apex-federated
    resource: repo:python/vertebra/extensions/apex/bridge.py::ApexFederatedQuery
    title: "Baseline ApexFederatedQuery logical-only stub moved to extensions.ords.apex.bridge in ch15"
  - id: df-tests
    resource: repo:tests/unit/db/adapters/datafusion/test_datafusion.py
    title: "Existing DataFusion unit test suite and fail-closed URI tests"
  - id: okf-datafusion
    resource: repo:.agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md
    title: "OKF knowledge chapter covering DataFusionEngine and Arrow IPC"
tags:
  - datafusion
  - federation
  - object-store
  - lakehouse
  - arrow
  - pushdown
  - ords
  - sql
---

# DataFusion Native Object-Store `ListingTable`, Lakehouse & Relational Pushdown (`#731`)

<!-- truth: start -->
- Upgrades `DataFusionEngine` (`datafusion` 55+) to register native `datafusion.object_store` backends (`AmazonS3`, `GoogleCloud`, `MicrosoftAzure`, `Http`, `LocalFileSystem`) and partitioned Parquet/CSV/JSON prefixes via `SessionContext.register_listing_table(...)` (plus `register_csv`/`register_json`) without eager full-file PyArrow RAM downloads (`#731`).
- Extends `TableRegistration.format` with `"snowflake"`, `"iceberg"`, and `"ducklake"` and wires `vertebra.db.lake` (Apache Iceberg + DuckLake) table registration and snapshot scanning into `DataFusionEngine`.
- Implements pushdown relational `TableProvider` wrappers (`RelationalTableDataset(pyarrow.dataset.Dataset)` via `ctx.register_dataset`) translating DataFusion `columns` projection and `pyarrow.compute.Expression` filters into dialect-specific parameterized SQL (`$1`, `:1`, `?`, `@pN`) against `oracle`, `postgres`, `duckdb`, `bigquery`, `snowflake`, and `spanner` drivers.
- Streams relational results zero-copy via `__arrow_c_stream__` with early-stop batch termination under `GlobalLimitExec`, exact residual-filter enforcement in PyArrow for unpushable predicates, and deadlock-free async-driver bridging.
- Upgrades `ApexFederatedQuery` in `python/vertebra/extensions/ords/apex/bridge.py` to execute real federated queries (`execute_arrow()`, `stream_arrow_ipc()`) with bound `:APP_ID`, `:APP_PAGE_ID`, `:APP_SESSION`, `:APP_USER`, and page-item parameters plus non-empty logical/physical explain plans.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Scope

`DataFusionEngine` currently downloads remote object-store files eagerly into RAM via `SyncObjectStore.get()` and `pyarrow`, cannot scan partitioned multi-file prefixes, and rejects every relational format (`oracle`, `postgres`, `duckdb`, `bigquery`, `spanner`, `snowflake`) and open lakehouse format (`iceberg`, `ducklake`) with `NotSupportedError` [^df-core] [^df-driver]. Downstream, `ApexFederatedQuery` leaves remote Parquet and relational sources in a logical-only `_logical_sources` dict that returns empty logical and physical plans and cannot execute queries [^apex-federated].

This chapter resolves `#731` across three tasks: native `datafusion.object_store` + `register_listing_table` + `vertebra.db.lake` registration (`ch16:t01`), pushdown relational `TableProvider` wrappers over Arrow C Streams (`ch16:t02`), and real parameterized `ApexFederatedQuery` execution with full test and doc/OKF coverage (`ch16:t03`).

### 1.2 Upstream Dependencies & Entry State

- **Depends On**:
  - `ch02-arrow-stream-and-c-abi` (`ArrowStreamSource` and `__arrow_c_stream__` batch streaming across drivers).
  - `ch12-snowflake-driver-and-wheel` (`snowflake://` driver and registry support).
  - `ch13-lake-iceberg-and-ducklake` (`vertebra.db.lake` `LakeTable`/`TableScanBuilder` and `docs/usage/lakehouse.md`).
  - `ch15-ords-clean-break-and-api` (`python/vertebra/extensions/ords/apex/bridge.py` clean-break location for `ApexFederatedQuery`).
- **Verified Runtime Baseline (`datafusion` 55.0.0)**:
  - `datafusion.object_store` exposes `AmazonS3`, `GoogleCloud`, `MicrosoftAzure`, `Http`, and `LocalFileSystem`.
  - `SessionContext` exposes `register_object_store(schema, store, host=None)`, `register_listing_table(name, path, table_partition_cols=None, file_extension='.parquet', schema=None, file_sort_order=None)`, `register_csv`, `register_json`, `register_dataset(name, dataset)`, and `sql(query, options=None, param_values=None, **named_params)`.
  - `DatasetExec` invokes `dataset.scanner(columns=..., filter=...)`, `dataset.get_fragments(filter=...)`, and `fragment.scanner(schema, columns=..., filter=..., batch_size=...)` and treats filter pushdown as exact (removing any upper `FilterExec`).

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Functional Requirements

- **R16.1 (Native Object-Store & Partitioned Listing Scans)**: Register native `datafusion.object_store` instances (`AmazonS3`, `GoogleCloud`, `MicrosoftAzure`, `Http`, `LocalFileSystem`) on `SessionContext`, convert string partition column types via `DataFusionCore._resolve_partition_cols(table_partition_cols)` into `pyarrow.DataType` instances, and scan partitioned Parquet/CSV/JSON prefixes via `register_listing_table` / `register_csv(..., options=datafusion.CsvReadOptions(file_extension=ext, table_partition_cols=resolved_pa_cols))` / `register_json` without eager full-dataset PyArrow RAM loads; retain `SyncObjectStore` fallback only for custom/in-memory/`oci://` stores lacking a native DataFusion backend.
- **R16.2 (Lakehouse Table Registration)**: Extend `TableRegistration.format` with `"snowflake"`, `"iceberg"`, and `"ducklake"` [^df-config], and register `vertebra.db.lake` Iceberg and DuckLake tables (including optional `snapshot_id` time travel and partition/predicate pruning) in `DataFusionEngine`.
- **R16.3 (Relational Pushdown `TableProvider`s)**: Provide `RelationalTableDataset(pyarrow.dataset.Dataset)` registered via `ctx.register_dataset` (resolving relational URIs via `DatabaseRegistry` [^db-registry] over `SyncDatabaseDriver` [^db-sync-driver] and `AsyncDatabaseDriver` [^db-async-driver]) that pushes projected `columns` and `pyarrow.compute.Expression` filters parsed by a zero-dependency strict recursive-descent parser (requiring zero Substrait protobuf package and failing closed to `residual_filter` on any unknown construct) into dialect-parameterized SQL for `oracle` (`:1`), `postgres` (`$1`), `duckdb` (`$1`), `bigquery` (`@p0`), `snowflake` (`?`), and `spanner` (`@p0` / `$1`).
- **R16.4 (Zero-Copy Lazy Streaming, Early-Stop `LIMIT` & Loop Safety)**: Defer remote SQL execution inside a lazy generator passed to `pa.RecordBatchReader.from_batches(sql_schema, lazy_gen())` (pulling batches via `__arrow_c_stream__` / `ArrowCursor` [^db-arrow]) so planning-time `dataset.scanner()` calls and `explain_plan()` trigger `0` remote SQL queries while `execute_arrow()` triggers `1`, apply exact PyArrow residual filtering whenever any filter conjunct cannot be pushed to SQL, close remote cursors early under `GlobalLimitExec`, and bridge async drivers without event-loop deadlocks.
- **R16.5 (Executable `ApexFederatedQuery`)**: Implement real `execute_arrow()`, `stream_arrow_ipc()`, async counterparts, `:BIND` -> DataFusion `$BIND` parameterized session bindings (`:APP_ID`, `:APP_PAGE_ID`, `:APP_SESSION`, `:APP_USER`, page items), and non-empty logical/physical explain plans on `ApexFederatedQuery`.

### 2.2 Concrete Module & Symbol Contracts

| Module | Public Symbols | Responsibility |
| --- | --- | --- |
| `datafusion/config.py` | `TableRegistration` (adding `"snowflake"`, `"iceberg"`, `"ducklake"`, `table_partition_cols`, `file_extension`, `storage_options`, `snapshot_id`, `source_table`, `catalog_uri`) | Declarative table registration across files, native object stores, lakehouse formats, and live relational tables. |
| `datafusion/core.py` | `DataFusionCore.{_resolve_partition_cols, build_native_object_store, register_listing_source, register_lake_source, format_explain_plan}` | Partition column string-to-`pyarrow.DataType` resolution, native `datafusion.object_store` factory, `register_listing_table` / `register_csv(..., options=CsvReadOptions(...))` / `register_json` registration, `vertebra.db.lake` integration, and parameterized `explain_plan`. |
| `datafusion/providers.py` (new) | `RelationalDialectSpec`, `RelationalPredicateTranslator`, `TranslatedFilter`, `RelationalTableDataset`, `LakeTableDataset` | Pushdown `pyarrow.dataset.Dataset` wrappers, zero-dependency recursive-descent `pyarrow.compute.Expression` SQL compiler, lazy `pa.RecordBatchReader.from_batches(sql_schema, lazy_gen())` streaming, exact residual filtering, and async-loop bridge. |
| `datafusion/driver.py` | `DataFusionEngine.{register_object_store, register_lake_table, register_relational_table, explain_plan, execute_arrow, aexecute_arrow, stream_arrow_ipc, astream_arrow_ipc, close}` | Unified federated session API with lazy context replay and owned-driver cleanup. |
| `extensions/ords/apex/bridge.py` | `ApexFederatedSource`, `ApexFederatedQuery.{register_source, build_federated_plan, execute_arrow, aexecute_arrow, stream_arrow_ipc, astream_arrow_ipc}` | Real federated query execution with safe `:BIND` -> `$BIND` `param_values` binding and non-empty DataFusion plans. |

### 2.3 Non-Goals / Out-of-Scope

- No Rust `datafusion` crate added to root `Cargo.toml`; federation executes through the Python `datafusion` 55+ package and zero-copy Arrow C Stream capsules.
- No distributed multi-node DataFusion Ballista scheduler or `pgwire_fdw` mode (mode remains `"in_process"`).
- No DDL/DML writes (`INSERT`/`UPDATE`/`DELETE`) pushed down through relational `TableProvider`s; relational providers are read-only analytical scan sources.
- No implicit SSRF-unsafe fetching of unregistered `http://` or `https://` URIs; HTTP object stores require explicit registration via `register_object_store(...)`.

### 2.4 Failure Modes & Invariants

- **DataFusion 55 Cython Dataset Safety & Lazy Planning**: `RelationalTableDataset` and `LakeTableDataset` must subclass `pyarrow.dataset.Dataset` and override BOTH `get_fragments(self, filter=None)` and `scanner(self, *args, **kwargs)`. Returned fragment objects must be plain Python objects (never uninitialized Cython `pyarrow.dataset.Fragment` subclasses) exposing `physical_schema` and `scanner(self, schema=None, *, columns=None, filter=None, batch_size=None, **kwargs) -> ds.Scanner`. Remote SQL execution MUST stay lazy inside a generator passed to `pa.RecordBatchReader.from_batches(sql_schema, lazy_gen())` so DataFusion's planning-time `dataset.scanner()` call and `explain_plan()` trigger `0` remote SQL queries while `execute_arrow()` triggers `1`.
- **Exact Filter Semantics Under `DatasetExec`**: Because DataFusion 55 omits an upper `FilterExec` above `DatasetExec`, `RelationalPredicateTranslator` uses a zero-dependency strict recursive-descent parser over `pyarrow.compute.Expression` (requiring zero Substrait protobuf package) and fails closed to `residual_filter` on any unknown or untranslatable construct, forcing its referenced columns into the remote SQL projection and executing through `ds.Scanner.from_batches(reader, columns=columns, filter=residual_filter)` before batches reach DataFusion.
- **Zero SQL Interpolation**: Column names must match `schema.names` and be quoted with `quote_dialect_identifier`; filter literals and `:APP_*` / page-item binds must pass exclusively as SQL parameters (`:1`, `$1`, `?`, `@pN`, or DataFusion `param_values`).
- **No Event-Loop Deadlocks**: Calling synchronous `DataFusionEngine.execute_arrow()` over an `AsyncDatabaseDriver` on the same running event-loop thread that owns that driver must raise `ImproperConfigurationError` instructing callers to use `await engine.aexecute_arrow(...)` instead of deadlocking.
- **Fail-Closed Unregistered `http://`/`https://` URIs**: Bare unregistered `http://`/`https://` URIs continue raising `NotSupportedError` unless an explicit `Http` object store prefix was registered on the engine [^df-tests].

## 3. Documentation & OKF Knowledge Plan

Status: [0/2 files documented]

| Target File | Kind | Task | Summary of Update |
| --- | --- | --- | --- |
| `.agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md` | OKF | `ch16:t03` | Document native `datafusion.object_store` + `ListingTable`, `vertebra.db.lake` registration, relational pushdown `TableProvider`s, and executable `ApexFederatedQuery` [^okf-datafusion]. |
| `docs/usage/lakehouse.md` (created by `ch13`) | User Docs | `ch16:t03` | Add cold-reader examples for DataFusion partitioned object-store scans, Iceberg/DuckLake federation, relational pushdown joins, and `ApexFederatedQuery`. |

## 4. Requirement-to-Task Traceability Matrix

| Req ID | Task ID | Verification Strategy |
| --- | --- | --- |
| `R16.1`, `R16.2` | `ch16:t01` | Unit tests verifying native `AmazonS3`/`GoogleCloud`/`MicrosoftAzure`/`Http`/`LocalFileSystem` construction, Hive-partitioned Parquet/CSV/JSON `register_listing_table` pruning without full-file RAM loads, and `vertebra.db.lake` Iceberg/DuckLake registration. |
| `R16.3`, `R16.4` | `ch16:t02` | Unit/integration tests across all 6 dialects (`oracle`, `postgres`, `duckdb`, `bigquery`, `snowflake`, `spanner`) verifying projection + parameterized filter pushdown, residual PyArrow filtering, live DuckDB + Parquet federated join, `GlobalLimitExec` early-stop batch count, and async loop deadlock guard. |
| `R16.5` | `ch16:t03` | Unit tests verifying `ApexFederatedQuery.execute_arrow()`, `stream_arrow_ipc()`, `:APP_*` + page-item `param_values` binding, colon-in-string-literal safety, non-empty explain plans, and OKF/docs validation. |

## 5. Implementation Plan

- [ ] `ch16:t01` — Upgrade DataFusion config/core/driver with native `datafusion.object_store`, `register_listing_table` partitioned prefixes, and `vertebra.db.lake` registration (`tasks/t01-datafusion-native-object-store-and-lake.md`)
- [ ] `ch16:t02` — Implement pushdown relational `TableProvider` wrappers via `pyarrow.dataset.Dataset`, dialect SQL translation, `__arrow_c_stream__` early-stop streaming, and async bridging (`tasks/t02-relational-pushdown-table-providers.md`)
- [ ] `ch16:t03` — Implement executable `ApexFederatedQuery` (`execute_arrow`, `stream_arrow_ipc`, bound params, explain plans), add federation tests, and update OKF and `docs/usage/lakehouse.md` (`tasks/t03-apex-federated-execution-tests-and-docs.md`)

### Fast Chapter Check (`< 60s`)

```bash
uv run --no-sync ruff check python/vertebra/db/adapters/datafusion python/vertebra/extensions/ords/apex/bridge.py tests/unit/db/adapters/datafusion tests/unit/extensions/ords && uv run --no-sync pytest tests/unit/db/adapters/datafusion tests/unit/extensions/ords -q --tb=short && flow okf validate --strict --json
```

At PR closeout, run `make datafusion-test`, `make lint-all`, and `make docs` to verify full typing, stubtests, and documentation rendering.

## 6. Current State & Remaining Plan Snapshot

- **State**: `planned` (`status: stable`, `plan_revision: 2`, `plan_commit: "9e85026a8"`).
- **Progress**: `0/3` tasks completed (`0/1` chapter issues closed: `#731`).
- **Next Active Task**: `ch16:t01` — Register native `datafusion.object_store` backends, partitioned `ListingTable` scans, and `vertebra.db.lake` tables in `DataFusionEngine`.

[^df-config]: `python/vertebra/db/adapters/datafusion/config.py::TableRegistration` — Current `DataFusionConfig` and `TableRegistration` definitions.
[^df-core]: `python/vertebra/db/adapters/datafusion/core.py::DataFusionCore` — Current `DataFusionCore` session builder and single-file RAM store loader.
[^df-driver]: `python/vertebra/db/adapters/datafusion/driver.py::DataFusionEngine` — Current `DataFusionEngine` registration and SQL execution surface.
[^db-arrow]: `python/vertebra/db/arrow.py::ArrowCursor` — Shared `ArrowCursor` with `__arrow_c_stream__` zero-copy PyCapsule export.
[^db-sync-driver]: `python/vertebra/db/driver/_sync.py::SyncDatabaseDriver` — Base sync database driver `select_to_arrow` and `stream_arrow_batches` contracts.
[^db-async-driver]: `python/vertebra/db/driver/_async.py::AsyncDatabaseDriver` — Base async database driver Arrow streaming contracts.
[^db-registry]: `python/vertebra/db/registry.py::DatabaseRegistry` — Polymorphic `DatabaseRegistry` URL and driver resolver.
[^apex-federated]: `python/vertebra/extensions/apex/bridge.py::ApexFederatedQuery` — Baseline `ApexFederatedQuery` logical-only stub moved to `extensions.ords.apex.bridge` in `ch15`.
[^df-tests]: `tests/unit/db/adapters/datafusion/test_datafusion.py` — Existing DataFusion unit test suite and fail-closed URI tests.
[^okf-datafusion]: `.agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md` — OKF knowledge chapter covering `DataFusionEngine` and Arrow IPC.
