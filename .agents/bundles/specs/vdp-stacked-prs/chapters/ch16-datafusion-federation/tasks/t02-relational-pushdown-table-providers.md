---
type: Task
id: "ch16:t02"
chapter_id: ch16-datafusion-federation
title: "Implement pushdown relational TableProvider wrappers over pyarrow.dataset.Dataset and Arrow C Streams"
description: "Build RelationalTableDataset pushdown TableProvider wrappers translating DataFusion column projection and pyarrow.compute.Expression filters into dialect-parameterized SQL for oracle, postgres, duckdb, bigquery, snowflake, and spanner with zero-copy __arrow_c_stream__ early-stop streaming and deadlock-free async bridging."
status: stable
state: pending
priority: P2
verification_strategy: integration_acceptance
worksheet_format: full
depends_on:
  - "ch16:t01"
read_set:
  - python/vertebra/db/adapters/datafusion/config.py
  - python/vertebra/db/adapters/datafusion/core.py
  - python/vertebra/db/adapters/datafusion/driver.py
  - python/vertebra/db/arrow.py
  - python/vertebra/db/driver/_sync.py
  - python/vertebra/db/driver/_async.py
  - python/vertebra/db/registry.py
  - python/vertebra/utils/text.py
files:
  - python/vertebra/db/adapters/datafusion/providers.py
  - python/vertebra/db/adapters/datafusion/core.py
  - python/vertebra/db/adapters/datafusion/driver.py
  - python/vertebra/db/adapters/datafusion/__init__.py
tests:
  - tests/unit/db/adapters/datafusion/test_relational_pushdown.py
estimated_loc: 780
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: df-driver
    resource: repo:python/vertebra/db/adapters/datafusion/driver.py::DataFusionEngine
    title: "DataFusionEngine table registration and query execution"
  - id: db-arrow
    resource: repo:python/vertebra/db/arrow.py::ArrowCursor
    title: "ArrowCursor zero-copy __arrow_c_stream__ capsule export"
  - id: db-sync-driver
    resource: repo:python/vertebra/db/driver/_sync.py::SyncDatabaseDriver
    title: "Sync driver select_to_arrow and stream_arrow_batches APIs"
  - id: db-async-driver
    resource: repo:python/vertebra/db/driver/_async.py::AsyncDatabaseDriver
    title: "Async driver streaming APIs requiring safe event-loop bridging"
  - id: db-registry
    resource: repo:python/vertebra/db/registry.py::DatabaseRegistry
    title: "Polymorphic driver creation from relational URIs"
  - id: text-utils
    resource: repo:python/vertebra/utils/text.py::quote_dialect_identifier
    title: "Dialect-safe SQL identifier validation and quoting"
tags:
  - datafusion
  - pushdown
  - arrow-c-stream
  - relational
  - sql-dialects
---

# `ch16:t02` — Pushdown Relational `TableProvider` Wrappers Over `pyarrow.dataset.Dataset` & Arrow C Streams

## Objective & Scope Boundary

Extend `python/vertebra/db/adapters/datafusion/providers.py` (created in `ch16:t01` with `LakeTableDataset`) (`#731`) with pushdown relational `TableProvider` wrappers registered via `SessionContext.register_dataset(name, dataset)` on `DataFusionEngine` [^df-driver]. Translate DataFusion column projection (`columns`) and `pyarrow.compute.Expression` filters (`filter`) via a zero-dependency strict recursive-descent parser into dialect-specific parameterized SQL for `oracle`, `postgres`, `duckdb`, `bigquery`, `snowflake`, and `spanner`, defer remote SQL execution inside a lazy generator passed to `pa.RecordBatchReader.from_batches(sql_schema, lazy_gen())` streaming zero-copy via `__arrow_c_stream__` with early-stop under `GlobalLimitExec`, preserve exact semantics via residual PyArrow filtering when predicates cannot be pushed down, and bridge async drivers safely without event-loop deadlocks.

Out of scope: `ApexFederatedQuery` integration and OKF/docs updates (`ch16:t03`).

## Bounded Read Manifest

- `python/vertebra/db/adapters/datafusion/{config.py,core.py,driver.py,providers.py}` — Registration lifecycle, `TableRegistration` metadata, and `LakeTableDataset` created in `ch16:t01`.
- `python/vertebra/db/arrow.py` — `ArrowCursor.__arrow_c_stream__` capsule export [^db-arrow].
- `python/vertebra/db/driver/{_sync.py,_async.py}` — `select_to_arrow` and `stream_arrow_batches` contracts [^db-sync-driver] [^db-async-driver].
- `python/vertebra/db/registry.py` — `DatabaseRegistry.get_sync_driver` / `resolve_config` for URI-based relational registration [^db-registry].
- `python/vertebra/utils/text.py` — `validate_identifier`, `split_qualified_identifier`, `quote_dialect_identifier` [^text-utils].

## Symbol & Signature Contracts

Reference `chapters/ch16-datafusion-federation/spec.md` Section 2.2:

- **Dialect Parameter Spec (`providers.py`)**:
  - `RelationalDialectSpec(msgspec.Struct, frozen=True, gc=False)` mapping each supported relational dialect:
    - `"oracle"`: positional named-colon `:1`, `:2`, ... (`tuple` params), double-quote identifiers.
    - `"postgres"`: numeric `$1`, `$2`, ... (`tuple` params), double-quote identifiers.
    - `"duckdb"`: numeric `$1`, `$2`, ... (`tuple` params), double-quote identifiers.
    - `"bigquery"`: named `@p0`, `@p1`, ... (`dict[str, Any]` params), backtick identifiers.
    - `"snowflake"`: qmark `?` (`tuple` params), double-quote identifiers.
    - `"spanner"`: named `@p0`, `@p1`, ... (`dict[str, Any]` params, backtick identifiers) for GoogleSQL, or `$1` (`tuple` params, double-quote identifiers) when `dialect == "spangres"`.
- **`TranslatedFilter` & `RelationalPredicateTranslator`**:
  - `TranslatedFilter(msgspec.Struct, frozen=True)`: `where_sql: str`, `params: tuple[Any, ...] | dict[str, Any]`, `residual_filter: Any | None`, `residual_columns: tuple[str, ...]`.
  - `RelationalPredicateTranslator.translate(filter_expr: Any, *, schema: pa.Schema, dialect: str) -> TranslatedFilter`:
    - Uses a zero-dependency strict recursive-descent parser over `pyarrow.compute.Expression` (requiring zero Substrait protobuf package) to split top-level `and` conjuncts and inspect each expression AST node.
    - Pushes supported operators (`==`, `!=`, `<`, `<=`, `>`, `>=`, `and`, `or`, `not`/`invert`, `is_null`, `is_valid`, `is_in`) into dialect-parameterized SQL with every column validated against `schema.names` and quoted via `quote_dialect_identifier`.
    - Fails closed on any unknown or unsupported construct (unrecognized function/operator, non-literal operand, malformed syntax, or unknown column) by placing the conjunct intact into `residual_filter` and recording its referenced schema columns in `residual_columns` so the SQL `SELECT` projects `columns ∪ residual_columns` and PyArrow applies `residual_filter` before projecting to `columns`.
- **`RelationalTableDataset(pyarrow.dataset.Dataset)` & `_RelationalFragment`**:
  - `RelationalTableDataset` subclasses `pyarrow.dataset.Dataset`, overrides `@property def schema -> pa.Schema`, `def get_fragments(self, filter=None) -> list[_RelationalFragment]`, and `def scanner(self, *args, columns=None, filter=None, batch_size=None, **kwargs) -> ds.Scanner`.
  - `_RelationalFragment` (plain Python class, NOT a Cython `ds.Fragment` subclass) exposes `@property def physical_schema -> pa.Schema` and `def scanner(self, schema=None, *, columns=None, filter=None, batch_size=None, **kwargs) -> ds.Scanner`.
  - Builds `SELECT <projected_cols> FROM <quoted_table>[ WHERE <where_sql>]` and computes the exact projected `sql_schema: pa.Schema` WITHOUT executing remote SQL at `scanner()` construction time.
  - Wraps remote query execution inside a lazy generator `lazy_gen()` passed to `pa.RecordBatchReader.from_batches(sql_schema, lazy_gen())`: the driver call (`stream_arrow_batches` or `ArrowCursor.__arrow_c_stream__`) runs only when DataFusion pulls the first batch during execution (so DataFusion's planning-time `dataset.scanner()` call and `explain_plan()` trigger `0` remote SQL queries, and `execute_arrow()` triggers `1`). On `GeneratorExit` / stream close under `GlobalLimitExec`, `lazy_gen()`'s `finally` block closes the underlying remote cursor immediately. Returns `ds.Scanner.from_batches(reader, batch_readahead=0, fragment_readahead=0)` (or `ds.Scanner.from_batches(reader, columns=columns, filter=residual_filter, batch_readahead=0, fragment_readahead=0)` when `residual_filter is not None`).
- **Async Driver Bridge (`_AsyncDriverStreamBridge`)**:
  - Executes sync drivers directly on DataFusion's scanner thread.
  - Bridges `AsyncDatabaseDriver` instances cleanly via an isolated background event loop (or `asyncio.run_coroutine_threadsafe` when an external owner loop runs on another thread) and raises `ImproperConfigurationError` if a caller triggers synchronous `execute_arrow()` on the exact same running event-loop thread owning the async driver.
- **`DataFusionEngine` (`datafusion/driver.py`)**:
  - `register_relational_table(self, name: str, driver_or_uri: Any, *, table: str | None = None, dialect: str | None = None, schema: Any = None, batch_size: int = 8192) -> TableRegistration`.
  - `register_table(TableRegistration(..., format="oracle" | "postgres" | "duckdb" | "bigquery" | "snowflake" | "spanner"))` resolves the driver (via `DatabaseRegistry` when given a URI), introspects schema via `SELECT * FROM <table> WHERE 1 = 0` when `schema` is omitted, and registers `RelationalTableDataset` via `ctx.register_dataset(name, dataset)`.
  - `async def aexecute_arrow(self, sql: str, *, param_values: Mapping[str, Any] | None = None) -> Any` and `async def astream_arrow_ipc(self, sql: str, *, param_values: Mapping[str, Any] | None = None) -> bytes` delegating off the event loop via `asyncio.to_thread`.
  - `close(self) -> None` closing any internally created relational drivers and background loop bridges.

## Edge Cases & Error Semantics

| Scenario | Required Behavior |
| --- | --- |
| DataFusion 55 `DatasetExec` calls `dataset.scanner(columns=..., filter=...)`, `dataset.get_fragments(filter=...)`, and `fragment.scanner(schema, columns=..., filter=..., batch_size=...)` | All three entry points succeed without Cython segfaults and execute `0` remote SQL queries at planning time because driver execution is deferred inside `lazy_gen()` passed to `pa.RecordBatchReader.from_batches(sql_schema, lazy_gen())`; `_RelationalFragment` never subclasses `ds.Fragment`. |
| Unpushable or unknown predicate (e.g. `regexp_match`, arithmetic expression, or unknown AST construct in `WHERE`) | Zero-dependency strict recursive-descent parser pushes translatable conjuncts to SQL, fails closed placing unknown/untranslatable conjuncts into `residual_filter`, includes residual-referenced columns in SQL `SELECT`, and applies exact `residual_filter` via `ds.Scanner.from_batches(..., columns=columns, filter=residual_filter)` so zero mismatched rows leak. |
| `SELECT col FROM rel_table LIMIT 5` over a 50-batch streaming driver | `GlobalLimitExec` pulls initial batch(es) and closes the stream early; generator `finally` closes the remote cursor before fetching all 50 batches. |
| `columns=[]` (e.g. `SELECT COUNT(*) FROM rel_table`) | Emit `SELECT 1 FROM <table>[ WHERE ...]` (or single narrow column) so row counts stream without transferring wide payload columns. |
| Quoted or schema-qualified table name (`"analytics"."orders"` or `sales.orders`) | Validate each segment via `split_qualified_identifier` + `validate_identifier` and quote per dialect (`quote_dialect_identifier`); reject SQL injection payloads with `ValueError` / `ImproperConfigurationError`. |
| Synchronous `engine.execute_arrow(...)` on an `AsyncDatabaseDriver` from inside the driver's own running asyncio loop thread | Raise `ImproperConfigurationError` immediately instead of deadlocking; `await engine.aexecute_arrow(...)` succeeds cleanly. |
| Empty result set (`0` rows) from remote relational query | Return an empty `pa.RecordBatchReader` carrying the exact projected `pa.Schema` so downstream DataFusion joins and aggregations succeed. |
| Existing `test_datafusion_register_table_rejects_unsupported_formats` in `test_datafusion.py` | Update test parametrization in `ch16:t03` (or keep `"vortex"` rejected with `NotSupportedError` while relational formats without a valid URI/driver raise `ImproperConfigurationError`). |

## Public-Seam Test Blueprint

- `tests/unit/db/adapters/datafusion/test_relational_pushdown.py`:
  - Parametrized SQL pushdown tests across all 6 dialects (`oracle`, `postgres`, `duckdb`, `bigquery`, `snowflake`, `spanner`) asserting exact column projection, dialect quoting, placeholder syntax (`:1`, `$1`, `?`, `@p0`), and parameter bindings for `==`, `!=`, `<`, `<=`, `>`, `>=`, `AND`, `OR`, `IS NULL`, `IS NOT NULL`, and `IN`.
  - Planning-time laziness assertion: using an instrumented driver recording query invocations, assert `engine.explain_plan("SELECT id FROM rel_table WHERE id > 1")` triggers `0` driver calls and `engine.execute_arrow("SELECT id FROM rel_table WHERE id > 1")` triggers exactly `1` driver call.
  - Exactness & fail-closed parser tests: mixed pushable + unpushable predicates (e.g. `WHERE id > 1 AND LOWER(name) LIKE '%b%'`) and unknown `pyarrow.compute.Expression` constructs verify the zero-dependency recursive-descent parser requires no Substrait protobuf package, pushes `id > 1` to SQL, and fails closed to `residual_filter` in PyArrow with zero leaked rows.
  - Real in-memory DuckDB (`SyncDuckDBDriver` or faithful DuckDB-backed driver) federated `JOIN` with a partitioned local Parquet table in `DataFusionEngine`, verifying end-to-end Arrow results and non-empty `DatasetExec` plan.
  - Streaming early-stop test with a 50-batch instrumented `stream_arrow_batches` generator + `LIMIT 5` asserting far fewer than 50 batches are pulled and the generator's `finally` cleanup runs.
  - Async driver bridge tests: `await engine.aexecute_arrow(...)` succeeds over an async driver double without deadlock; synchronous `engine.execute_arrow(...)` from the owning loop thread raises `ImproperConfigurationError`.

## Verification

```bash
uv run --no-sync ruff check python/vertebra/db/adapters/datafusion tests/unit/db/adapters/datafusion && uv run --no-sync pytest tests/unit/db/adapters/datafusion/test_relational_pushdown.py -q --tb=short
```

## Acceptance Criteria

1. `RelationalTableDataset` registers cleanly with `ctx.register_dataset` on DataFusion 55+ without Cython crashes, and lazy execution inside `pa.RecordBatchReader.from_batches(sql_schema, lazy_gen())` guarantees `explain_plan()` triggers `0` remote driver calls and `execute_arrow()` triggers `1`.
2. Column projection and filter pushdown use a zero-dependency strict recursive-descent parser over `pyarrow.compute.Expression` (zero Substrait protobuf dependency) emitting dialect-parameterized SQL for `oracle`, `postgres`, `duckdb`, `bigquery`, `snowflake`, and `spanner` with zero string-interpolated values.
3. Unknown or unpushable predicates fail closed to `residual_filter` and preserve 100% exact SQL semantics via residual PyArrow filtering.
4. `LIMIT` queries stop fetching remote Arrow batches early and close underlying streaming generators/cursors.
5. Async drivers execute deadlock-free via `aexecute_arrow()` / `astream_arrow_ipc()` and fail fast with `ImproperConfigurationError` on same-thread sync loop re-entry.

## Notes & Discoveries

- Verified empirically on `datafusion` 55.0.0: DataFusion calls `dataset.scanner(columns=..., filter=...)`, `dataset.get_fragments(filter=...)`, and `fragment.scanner(schema, columns=..., filter=..., batch_size=...)`. Subclassing Cython `pyarrow.dataset.Fragment` without C++ handle init segfaults, and `DatasetExec` assumes exact filter pushdown with no upper `FilterExec`. Both invariants are enforced directly in `RelationalTableDataset` and `_RelationalFragment`.

[^df-driver]: `python/vertebra/db/adapters/datafusion/driver.py::DataFusionEngine`
[^db-arrow]: `python/vertebra/db/arrow.py::ArrowCursor`
[^db-sync-driver]: `python/vertebra/db/driver/_sync.py::SyncDatabaseDriver`
[^db-async-driver]: `python/vertebra/db/driver/_async.py::AsyncDatabaseDriver`
[^db-registry]: `python/vertebra/db/registry.py::DatabaseRegistry`
[^text-utils]: `python/vertebra/utils/text.py::quote_dialect_identifier`
