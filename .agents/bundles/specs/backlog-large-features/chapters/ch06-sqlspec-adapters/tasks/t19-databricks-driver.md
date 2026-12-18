---
type: Task
id: "ch06:t19"
chapter_id: ch06-sqlspec-adapters
title: "Issue #413 (part 3): Implement DatabricksSyncDriver and DatabricksAsyncDriver"
description: "Create adapters/databricks/driver.py with DatabricksSyncDriver and DatabricksAsyncDriver over BaseSyncDriver/BaseAsyncDriver supporting QMARK binds, Arrow projection, data_dictionary, and exception mapping."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t18"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py:46-135"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/driver.py:24-56"
  - "src/py/vertebra/extensions/sqlspec/driver/base.py:502-560"
  - "src/py/vertebra/extensions/sqlspec/driver/base.py:676-693"
  - "src/py/vertebra/db/adapters/databricks/driver.py:128-160"
  - "src/py/vertebra/db/adapters/databricks/driver.py:530-600"
  - "src/py/vertebra/db/adapters/databricks/driver.py:748-800"
  - "src/py/vertebra/db/adapters/databricks/driver.py:1039-1110"
  - "src/py/tests/unit/extensions/sqlspec/adapters/_doubles.py:256-444"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/databricks/driver.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py
estimated_loc: 200
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 9262f376a
sources:
  - id: bq-driver
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py::BigQuerySyncDriver"
    title: "Reference analytical SQLSpec driver"
  - id: dbx-native-driver
    resource: "repo:src/py/vertebra/db/adapters/databricks/driver.py::SyncDatabricksDriver"
    title: "Native Databricks sync and async drivers"
tags:
  - sqlspec
  - databricks
  - driver
  - arrow
---

## Objective & Scope Boundary

Create `src/py/vertebra/extensions/sqlspec/adapters/databricks/driver.py` implementing `DatabricksSyncDriver` and `DatabricksAsyncDriver`, and extend `src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py` for `#413`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py:46-135` — analytical driver mixin (`resolve_last_inserted_id() -> None`, `_default_statement_config`, `_map_exception`).
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/driver.py:24-56` — driver constructor and lazy `data_dictionary` property.
- `src/py/vertebra/extensions/sqlspec/driver/base.py:502-560` — `BaseSyncDriver.select_to_arrow` calling the native `select_to_arrow` and wrapping the `ArrowCursor` / PyArrow result.
- `src/py/vertebra/extensions/sqlspec/driver/base.py:676-693` — base `begin`, `commit`, and `rollback` calling the native driver without error mapping.
- `src/py/vertebra/db/adapters/databricks/driver.py:128-160` — `in_transaction` and `_require_transaction_support` (rejects stateless REST mode).
- `src/py/vertebra/db/adapters/databricks/driver.py:530-600`, `748-800`, and `1039-1110` — `SyncDatabricksDriver` and `AsyncDatabricksDriver` `begin`/`commit`/`rollback` and `select_to_arrow`.
- `src/py/tests/unit/extensions/sqlspec/adapters/_doubles.py:256-444` — `RecordingSyncConn` and `RecordingAsyncConn` test doubles.

## Symbol & Signature Contracts

- **`_DatabricksDriverMixin`**:
  - `__slots__ = ()`.
  - `resolve_last_inserted_id(self, cursor: Any) -> int | str | None` returning `None` (Databricks SQL has no `lastrowid`).
  - `@classmethod _default_statement_config(cls) -> StatementConfig` returning `default_statement_config()`.
  - `_map_exception(self, exc: BaseException) -> Exception | None` returning `map_databricks_exception(exc)`.
- **`DatabricksSyncDriver(_DatabricksDriverMixin, BaseSyncDriver)`**:
  - `__slots__ = ("_data_dictionary",)`, `dialect: str = "databricks"`, `_execution_parameter_style = ParameterStyle.QMARK`.
  - `__init__(self, connection: Any, statement_config: StatementConfig | None = None, driver_features: "DatabricksDriverFeatures | dict[str, Any] | None" = None, observability: Any = None, *, shared_pool: bool = False) -> None` forwarding to `super().__init__` and setting `self._data_dictionary = None`.
  - Lazy `data_dictionary` property returning `DatabricksSyncDataDictionary()`.
  - Keep the inherited `select_to_arrow`, `commit`, `rollback`, and savepoint methods.
  - `begin(self) -> None` calls `super().begin()` inside `try`. On an exception `exc`, it raises `self._map_exception(exc)` chained `from exc` when the mapping is not `None`, and re-raises `exc` otherwise. A native `NotSupportedError` from stateless REST mode therefore surfaces as `DialectNotSupportedError`.
- **`DatabricksAsyncDriver(_DatabricksDriverMixin, BaseAsyncDriver)`**:
  - Async mirror returning `DatabricksAsyncDataDictionary()`, with `async def begin` awaiting `super().begin()` under the same mapping rule.

## Edge Cases & Error Semantics

- Map `NotSupportedError` from a stateless REST `begin()` to `DialectNotSupportedError`. Native `commit()` and `rollback()` return without error when no transaction is open, so they need no override.
- Return `None` from `resolve_last_inserted_id` so cached `INSERT` paths match `dispatch_execute`.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py` with sync/async tests using `RecordingSyncConn`/`RecordingAsyncConn` verifying `QMARK` query execution, typed records through `select(..., schema_type=...)`, `select_to_arrow` `ArrowResult` materialization, `resolve_last_inserted_id() is None`, `data_dictionary`, `begin()` raising `DialectNotSupportedError` when the connection double raises native `NotSupportedError`, and exception mapping.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/databricks/driver.py src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/databricks/driver.py src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/databricks/driver.py src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py -q --tb=short
```

## Acceptance Criteria

- [x] `DatabricksSyncDriver` and `DatabricksAsyncDriver` execute parameterized queries, materialize Arrow results, expose data dictionaries, and map errors.
- [x] `ruff`, `mypy`, and `test_databricks.py` pass with zero errors.

## Notes & Discoveries

None yet.
