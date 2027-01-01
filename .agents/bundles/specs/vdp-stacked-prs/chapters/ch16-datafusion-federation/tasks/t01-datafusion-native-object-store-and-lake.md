---
type: Task
id: "ch16:t01"
chapter_id: ch16-datafusion-federation
title: "Add native datafusion.object_store, ListingTable partitioned scans, and vertebra.db.lake registration"
description: "Upgrade DataFusionConfig, DataFusionCore, and DataFusionEngine (DataFusion 55+) to register native AmazonS3/GoogleCloud/MicrosoftAzure/Http/LocalFileSystem stores, partitioned Parquet/CSV/JSON prefixes via register_listing_table, and vertebra.db.lake Iceberg/DuckLake tables."
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: []
read_set:
  - python/vertebra/db/adapters/datafusion/__init__.py
  - python/vertebra/db/adapters/datafusion/config.py
  - python/vertebra/db/adapters/datafusion/core.py
  - python/vertebra/db/adapters/datafusion/driver.py
  - python/vertebra/db/arrow.py
  - tests/unit/db/adapters/datafusion/test_datafusion.py
files:
  - python/vertebra/db/adapters/datafusion/__init__.py
  - python/vertebra/db/adapters/datafusion/config.py
  - python/vertebra/db/adapters/datafusion/core.py
  - python/vertebra/db/adapters/datafusion/driver.py
  - python/vertebra/db/adapters/datafusion/providers.py
tests:
  - tests/unit/db/adapters/datafusion/test_datafusion.py
estimated_loc: 520
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: df-config
    resource: repo:python/vertebra/db/adapters/datafusion/config.py::TableRegistration
    title: "TableRegistration schema extended with snowflake, iceberg, ducklake, and partition options"
  - id: df-core
    resource: repo:python/vertebra/db/adapters/datafusion/core.py::DataFusionCore
    title: "DataFusionCore object-store resolution and file registration helpers"
  - id: df-driver
    resource: repo:python/vertebra/db/adapters/datafusion/driver.py::DataFusionEngine
    title: "DataFusionEngine SessionContext lifecycle and table registration"
  - id: df-tests
    resource: repo:tests/unit/db/adapters/datafusion/test_datafusion.py
    title: "Existing DataFusion object-store and URI validation tests"
tags:
  - datafusion
  - object-store
  - listing-table
  - iceberg
  - ducklake
---

# `ch16:t01` — Native `datafusion.object_store`, `ListingTable` Partitioned Scans & `vertebra.db.lake` Registration

## Objective & Scope Boundary

Upgrade `python/vertebra/db/adapters/datafusion/{config.py,core.py,driver.py}` (`#731`) to use DataFusion 55+'s native `datafusion.object_store` backends (`AmazonS3`, `GoogleCloud`, `MicrosoftAzure`, `Http`, `LocalFileSystem`) and `SessionContext.register_listing_table(...)` (plus `register_csv` and `register_json` prefix support) so partitioned Parquet, CSV, and JSON prefixes scan lazily in Rust without downloading entire datasets into PyArrow RAM [^df-core]. Extend `TableRegistration.format` with `"snowflake"`, `"iceberg"`, and `"ducklake"` [^df-config] and wire `vertebra.db.lake` (Apache Iceberg and DuckLake) table registration into `DataFusionEngine` [^df-driver].

Out of scope: relational SQL pushdown `TableProvider`s (`ch16:t02`) and `ApexFederatedQuery` execution (`ch16:t03`).

## Bounded Read Manifest

- `python/vertebra/db/adapters/datafusion/{__init__.py,config.py,core.py,driver.py}` — Current configuration, session builder, object-store resolution, and registration methods.
- `python/vertebra/db/arrow.py` — `ArrowCursor` PyCapsule export for lakehouse scan readers.
- `tests/unit/db/adapters/datafusion/test_datafusion.py` — Existing object-store, traversal, and fail-closed URI assertions to keep green [^df-tests].
- `python/vertebra/db/lake/` (created by upstream `ch13-lake-iceberg-and-ducklake`) — `LakeCatalog`, `LakeTable`, `TableScanBuilder`, and Arrow stream scan APIs.

## Symbol & Signature Contracts

Reference `chapters/ch16-datafusion-federation/spec.md` Section 2.2:

- **`TableRegistration` (`datafusion/config.py`)**:
  - `format`: `Literal["parquet", "vortex", "arrow", "csv", "ndjson", "duckdb", "postgres", "oracle", "bigquery", "snowflake", "spanner", "iceberg", "ducklake"] = "parquet"`.
  - Optional keyword fields with defaults:
    - `table_partition_cols: tuple[tuple[str, str], ...] = ()` (e.g. `(("year", "int32"), ("region", "utf8"))`).
    - `file_extension: str | None = None`.
    - `storage_options: dict[str, Any] = msgspec.field(default_factory=dict)`.
    - `snapshot_id: int | None = None`.
    - `source_table: str | None = None`.
    - `catalog_uri: str | None = None`.
- **`DataFusionCore` (`datafusion/core.py`)**:
  - `_resolve_partition_cols(table_partition_cols: Sequence[tuple[str, str | Any]] | None) -> list[tuple[str, pa.DataType]]`: converts string type names (`"int32"`, `"int64"`, `"utf8"` / `"string"`, `"large_utf8"`, `"date32"`, `"float32"`, `"float64"`, `"bool"` / `"boolean"`, etc.) into `pyarrow.DataType` instances (passing existing `pa.DataType` objects through and raising `ImproperConfigurationError` / `ValueError` on unknown type names) before invoking DataFusion registration APIs.
  - `build_native_object_store(uri_or_prefix: str, *, options: Mapping[str, Any] | None = None, datafusion_mod: Any = None) -> tuple[str, str | None, Any]`:
    - `s3://bucket` / `r2://bucket` -> `("s3://", bucket, AmazonS3(bucket, region=..., access_key_id=..., secret_access_key=..., session_token=..., endpoint=..., allow_http=...))` (setting R2 endpoint when scheme is `r2`).
    - `gs://bucket` -> `("gs://", bucket, GoogleCloud(bucket, service_account_path=...))`.
    - `az://container@account` (or `options["account"]`) -> `("az://", host, MicrosoftAzure(container, account=..., access_key=..., bearer_token=..., client_id=..., client_secret=..., tenant_id=..., sas_query_pairs=..., use_emulator=..., allow_http=...))`.
    - `http://host[:port]` / `https://host[:port]` -> `(f"{scheme}://", netloc, Http(origin))`.
    - `file:///path` / `local:///path` -> `("file://", None, LocalFileSystem(prefix=local_path))`.
  - `register_listing_source(ctx: Any, registration: TableRegistration, *, native_stores: Mapping[str, Any] | None = None, stores: Mapping[str, SyncObjectStore] | None = None) -> None`:
    - Resolves `resolved_pa_cols = DataFusionCore._resolve_partition_cols(registration.table_partition_cols)` before calling DataFusion.
    - For Parquet prefixes/directories or native-store remote URIs, invoke `ctx.register_listing_table(name, target_uri, table_partition_cols=resolved_pa_cols, file_extension=ext)` when `register_listing_table` is available on `ctx`.
    - For partitioned/prefix CSV directories or native-store remote CSV URIs, construct `options = datafusion.CsvReadOptions(file_extension=ext, table_partition_cols=resolved_pa_cols or None)` and invoke `ctx.register_csv(name, target_uri, options=options)`.
    - For NDJSON prefixes/directories or native-store remote URIs, invoke `ctx.register_json(name, target_uri, file_extension=ext, table_partition_cols=resolved_pa_cols or None)`.
    - Fall back to `SyncObjectStore` only when the matching prefix is backed by a `MemoryConfig`, `oci://`, or custom Python `SyncObjectStore` double that DataFusion's native Rust `object_store` cannot address directly.
  - `register_lake_source(ctx: Any, name: str, lake_table_or_reg: Any, *, snapshot_id: int | None = None) -> TableRegistration`:
    - Accepts either an already-opened `vertebra.db.lake.LakeTable` instance or a `TableRegistration(format="iceberg" | "ducklake", uri=..., catalog_uri=..., snapshot_id=...)` guarded by `ensure_module("vertebra.db.lake._native", package="vertebra-core[lake]", extra="lake")` (since `python/vertebra/db/lake/` ships in `vertebra-core` while only `_native` ships in the `vertebra-lake` companion wheel).
    - Registers the lake table scan on `ctx` via `ctx.register_dataset(name, LakeTableDataset(...))` defined in `python/vertebra/db/adapters/datafusion/providers.py` (or native `register_listing_table` when exposing Parquet file lists).
- **`LakeTableDataset` & `_LakeFragment` (`datafusion/providers.py`)**:
  - `LakeTableDataset(pyarrow.dataset.Dataset)` overrides `@property def schema -> pa.Schema`, `get_fragments(self, filter=None) -> list[_LakeFragment]`, and `scanner(self, *args, columns=None, filter=None, batch_size=None, **kwargs) -> ds.Scanner`.
  - `_LakeFragment` (plain Python class, not a Cython `ds.Fragment` subclass) exposes `@property def physical_schema -> pa.Schema` and `scanner(...)`, wrapping the lake table's scan stream inside a lazy generator passed to `pa.RecordBatchReader.from_batches(projected_schema, lazy_gen())` so planning performs zero eager data reads and `GeneratorExit` closes the underlying scan handle cleanly.
- **`DataFusionEngine` (`datafusion/driver.py`)**:
  - `register_object_store(self, prefix_or_store: str | SyncObjectStore | Any, store: SyncObjectStore | Mapping[str, Any] | Any | None = None) -> None`: supports `SyncObjectStore`, native `datafusion.object_store.*` objects, and `(prefix, options_dict)` native store construction, calling `ctx.register_object_store(scheme, native_store, host)` immediately (and replaying in `_ensure_context()`).
  - `register_lake_table(self, name: str, table: Any, *, snapshot_id: int | None = None) -> TableRegistration`.
  - `explain_plan(self, sql: str, *, param_values: Mapping[str, Any] | None = None) -> dict[str, Any]` and `execute_arrow(self, sql: str, *, param_values: Mapping[str, Any] | None = None) -> Any` forwarding `param_values` to `ctx.sql(sql, param_values=...)` when provided.

## Edge Cases & Error Semantics

| Scenario | Required Behavior |
| --- | --- |
| Bare unregistered `http://` or `https://` URI passed to `register_table` | Continue raising `NotSupportedError` fail-closed; succeed only when an explicit `http://` or `https://` native `Http` store prefix was registered via `register_object_store`. |
| Partitioned directory `tmp_path/events/year=2025/part-0.parquet` and `year=2026/part-1.parquet` with `table_partition_cols=(("year", "int32"),)` | `_resolve_partition_cols` converts `"int32"` -> `pa.int32()`; `register_listing_table` (Parquet), `register_csv(..., options=CsvReadOptions(file_extension=ext, table_partition_cols=resolved_pa_cols))` (CSV), and `register_json(..., table_partition_cols=resolved_pa_cols)` (NDJSON) prune `year=2025` partitions and return `year` column values without calling `pyarrow.parquet.read_table`. Unknown type names raise `ImproperConfigurationError` / `ValueError`. |
| Custom Python `SyncObjectStore` double or `MemoryConfig` registered under `s3://bucket` | Preserve existing `SyncObjectStore` path so all existing unit tests in `test_datafusion.py` remain green. |
| Native `AmazonS3` / `GoogleCloud` / `MicrosoftAzure` / `Http` store registered under `s3://bucket` | Register directly with `ctx.register_object_store(...)` and `ctx.register_listing_table(...)`; zero calls to `SyncObjectStore.get()`. |
| `TableRegistration(format="iceberg" | "ducklake", ...)` when `vertebra-lake` is not installed | Raise `MissingDependencyError` via `ensure_module("vertebra.db.lake._native", package="vertebra-core[lake]", extra="lake")` with `install_package == "vertebra-core[lake]"`. |
| `TableRegistration(format="vortex", ...)` | Continue raising `NotSupportedError` (unsupported format). |
| Path traversal (`../`, `%2e%2e`, NUL byte, symlink escape) on `file://`/`local://` stores | Continue raising `ImproperConfigurationError` / `ValueError`. |
| Lazy `_ensure_context()` initialization | Replay all registered native object stores, `SyncObjectStore`s, lake tables, and file/Arrow tables in deterministic order. |

## Public-Seam Test Blueprint

- Extend `tests/unit/db/adapters/datafusion/test_datafusion.py`:
  - `_resolve_partition_cols` unit tests converting `"int32"`, `"int64"`, `"utf8"`/`"string"`, `"date32"`, etc. into exact `pyarrow.DataType` instances and rejecting unknown type strings with `ImproperConfigurationError` / `ValueError`.
  - Partitioned Hive directory tests for Parquet (`register_listing_table`), CSV (`register_csv(..., options=datafusion.CsvReadOptions(file_extension=ext, table_partition_cols=resolved_pa_cols))`), and NDJSON (`register_json`) verifying multi-file scans, `table_partition_cols` projection/pruning, and zero calls to `pyarrow.parquet.read_table` when DataFusion is installed.
  - Native `datafusion.object_store` construction tests for `AmazonS3`, `GoogleCloud`, `MicrosoftAzure`, `Http`, and `LocalFileSystem` verifying `ctx.register_object_store` and `ctx.register_listing_table` arguments and explicit opt-in `Http` registration vs fail-closed unregistered `https://`.
  - `register_lake_table` and `TableRegistration(format="iceberg" | "ducklake")` tests verifying `LakeTableDataset` schema discovery, snapshot selection, lazy Arrow batch execution (using a faithful `LakeTable` double and live `vertebra.db.lake` when available), and `MissingDependencyError` (`install_package == "vertebra-core[lake]"`) when monkeypatching `vertebra.db.lake._native` -> `None`.

## Verification

```bash
uv run --no-sync ruff check python/vertebra/db/adapters/datafusion tests/unit/db/adapters/datafusion/test_datafusion.py && uv run --no-sync pytest tests/unit/db/adapters/datafusion/test_datafusion.py -q --tb=short
```

## Acceptance Criteria

1. `TableRegistration.format` accepts `"snowflake"`, `"iceberg"`, and `"ducklake"` plus partition/extension/snapshot metadata fields.
2. Native `AmazonS3`, `GoogleCloud`, `MicrosoftAzure`, `Http`, and `LocalFileSystem` stores register via `ctx.register_object_store`, `DataFusionCore._resolve_partition_cols` converts string type names to `pyarrow.DataType` instances, and partitioned Parquet/CSV/JSON prefixes scan via `register_listing_table` / `register_csv(..., options=CsvReadOptions(...))` / `register_json` without eager full-file PyArrow downloads.
3. `DataFusionEngine.register_lake_table` and `register_table(format="iceberg" | "ducklake")` wire `vertebra.db.lake` tables through `LakeTableDataset` in `datafusion/providers.py` and fail loudly with `MissingDependencyError` (`install_package == "vertebra-core[lake]"`) when `vertebra.db.lake._native` is absent.
4. All existing and new tests in `tests/unit/db/adapters/datafusion/test_datafusion.py` pass.

## Notes & Discoveries

- Verified against installed `datafusion` 55.0.0: `AmazonS3`, `GoogleCloud`, `MicrosoftAzure`, `Http`, and `LocalFileSystem` live directly under `datafusion.object_store`, and `SessionContext.register_listing_table` accepts `(name, path, table_partition_cols=..., file_extension=..., schema=...)`.

[^df-config]: `python/vertebra/db/adapters/datafusion/config.py::TableRegistration`
[^df-core]: `python/vertebra/db/adapters/datafusion/core.py::DataFusionCore`
[^df-driver]: `python/vertebra/db/adapters/datafusion/driver.py::DataFusionEngine`
[^df-tests]: `tests/unit/db/adapters/datafusion/test_datafusion.py`
