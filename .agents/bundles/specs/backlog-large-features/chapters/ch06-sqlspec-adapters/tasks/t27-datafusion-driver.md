---
type: Task
id: "ch06:t27"
chapter_id: ch06-sqlspec-adapters
title: "Issue #414 (part 3): Implement DataFusionSyncDriver and DataFusionAsyncDriver"
description: "Create adapters/datafusion/driver.py wrapping DataFusionEngine with an adapter-local cursor, $1 param_values binding, zero-copy select_to_arrow, anyio.to_thread async dispatch, and DialectNotSupportedError on begin, commit, and rollback."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t26"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/driver.py:29-140"
  - "src/py/vertebra/extensions/sqlspec/driver/base.py:317-362"
  - "src/py/vertebra/extensions/sqlspec/driver/base.py:502-562"
  - "src/py/vertebra/extensions/sqlspec/driver/base.py:676-693"
  - "src/py/vertebra/extensions/sqlspec/driver/base.py:1010-1022"
  - "src/py/vertebra/extensions/sqlspec/driver/base.py:1202-1246"
  - "src/py/vertebra/extensions/sqlspec/driver/contexts.py:785-833"
  - "src/py/vertebra/db/adapters/datafusion/driver.py:20-154"
  - "src/py/tests/unit/extensions/sqlspec/adapters/_doubles.py:256-444"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/datafusion/driver.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py
estimated_loc: 295
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 9262f376a
sources:
  - id: df-engine
    resource: "repo:src/py/vertebra/db/adapters/datafusion/driver.py::DataFusionEngine"
    title: "DataFusion engine execution and Arrow methods"
  - id: driver-base
    resource: "repo:src/py/vertebra/extensions/sqlspec/driver/base.py::BaseSyncDriver"
    title: "SQLSpec base driver dispatch and Arrow contracts"
tags:
  - sqlspec
  - datafusion
  - driver
  - arrow
---

## Objective & Scope Boundary

Create `src/py/vertebra/extensions/sqlspec/adapters/datafusion/driver.py` implementing `DataFusionSyncDriver` and `DataFusionAsyncDriver`, and extend `src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py` for `#414`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/duckdb/driver.py:29-140` — analytical driver mixin, constructor, and `data_dictionary` pattern.
- `src/py/vertebra/extensions/sqlspec/driver/base.py:317-362` — `with_cursor`, `dispatch_execute` (reads `cursor.description`, `fetchall()`, `rowcount`, `lastrowid`), and `dispatch_execute_many`.
- `src/py/vertebra/extensions/sqlspec/driver/base.py:502-562` — `select_to_arrow` statement preparation, `_coerce_arrow_payload`, and `create_arrow_result`.
- `src/py/vertebra/extensions/sqlspec/driver/base.py:676-693` — base `begin`, `commit`, and `rollback`.
- `src/py/vertebra/extensions/sqlspec/driver/base.py:1010-1022` — `_cache_hit_callables` (inherited unchanged).
- `src/py/vertebra/extensions/sqlspec/driver/base.py:1202-1246` — async `with_cursor` and `dispatch_execute`, which await `cursor.execute`, `cursor.fetchall`, and `cursor.executemany`.
- `src/py/vertebra/extensions/sqlspec/driver/contexts.py:785-833` — `_DriverSyncCursorContext` and `_DriverAsyncCursorContext`.
- `src/py/vertebra/db/adapters/datafusion/driver.py:20-154` — `DataFusionEngine` (`_ensure_context`, `execute_arrow`, `register_table`, `register_arrow_table`); it has no `cursor`, `begin`, `commit`, `rollback`, or `select_to_arrow`.
- `src/py/tests/unit/extensions/sqlspec/adapters/_doubles.py:256-444` — `RecordingSyncConn` and `RecordingAsyncConn` test doubles.

## Symbol & Signature Contracts

- **Adapter-local cursor wrappers (`_DataFusionSyncCursor`, `_DataFusionAsyncCursor`)**:
  - When `connection.cursor` is callable (such as `RecordingSyncConn`/`RecordingAsyncConn` test doubles), `with_cursor` returns `_DriverSyncCursorContext(connection)` / `_DriverAsyncCursorContext(connection)`.
  - Otherwise `with_cursor` returns a context manager that yields `_DataFusionSyncCursor(connection)` / `_DataFusionAsyncCursor(connection)` and calls `close()` on exit.
  - `_DataFusionSyncCursor` has `__slots__ = ("_engine", "_rows", "arrow_table", "description", "rowcount")` and a class attribute `lastrowid: None = None`.
    - `execute_arrow(self, sql: str, params: Sequence[Any] | Mapping[str, Any] | None = None) -> Any`: `ctx = self._engine._ensure_context()`. A sequence `[p1, p2, ...]` becomes `param_values={"1": p1, "2": p2, ...}`; a mapping passes through with `str` keys. It returns `ctx.sql(sql, param_values=param_values).to_arrow_table()`, or `ctx.sql(sql).to_arrow_table()` when there are no parameters.
    - `execute(self, sql: str, params: Sequence[Any] | Mapping[str, Any] | None = None) -> None` calls `execute_arrow` and classifies the table:
      - zero columns (DDL such as `CREATE TABLE`): `description = None`, `rowcount = 0`.
      - column names equal `["count"]`, one row, and the first SQL keyword is `INSERT`, `UPDATE`, `DELETE`, or `COPY` (DataFusion reports DML as one `count` row): `description = None`, `rowcount = int(count)`.
      - anything else: `description = [(name, None, None, None, None, None, None) for name in table.schema.names]`, rows stored as `list[tuple[Any, ...]]` built from the column `to_pylist()` values, `rowcount = table.num_rows`.
    - `fetchall(self) -> list[tuple[Any, ...]]` returns the stored rows; `executemany(self, sql, seq_of_params) -> None` calls `execute` per parameter set and sums `rowcount`; `close(self) -> None` drops the stored table and rows.
  - `_DataFusionAsyncCursor` wraps one `_DataFusionSyncCursor`, proxies `description`, `rowcount`, `lastrowid`, and `arrow_table`, and exposes `async def execute`, `execute_arrow`, `executemany`, `fetchall`, and `close`. `execute`, `execute_arrow`, and `executemany` run the sync method through `anyio.to_thread.run_sync(...)`.
- **`_DataFusionDriverMixin`** (`__slots__ = ()`):
  - `resolve_last_inserted_id(self, cursor: Any) -> int | str | None` returning `None`.
  - `@classmethod _default_statement_config(cls) -> StatementConfig` returning `default_statement_config()`.
  - `_map_exception(self, exc: BaseException) -> Exception | None` returning `map_datafusion_exception(exc)`.
- **`DataFusionSyncDriver(_DataFusionDriverMixin, BaseSyncDriver)`** and **`DataFusionAsyncDriver(_DataFusionDriverMixin, BaseAsyncDriver)`**:
  - `__slots__ = ("_data_dictionary",)`, `dialect: str = "datafusion"`, `_execution_parameter_style = ParameterStyle.NUMERIC`.
  - `__init__(self, connection: Any, statement_config: StatementConfig | None = None, driver_features: "DataFusionDriverFeatures | dict[str, Any] | None" = None, observability: Any = None, *, shared_pool: bool = False) -> None` forwarding to `super().__init__` and setting `self._data_dictionary = None`.
  - Lazy `data_dictionary` property returning `DataFusionSyncDataDictionary()` / `DataFusionAsyncDataDictionary()`.
  - `select_to_arrow(self, statement, /, *parameters, statement_config=None, return_format="table", native_only=False, batch_size=None, arrow_schema=None, **kwargs) -> ArrowResult`: when `self.connection.select_to_arrow` is callable, return `super().select_to_arrow(...)`. Otherwise prepare and compile the statement exactly as `BaseSyncDriver.select_to_arrow` does, call `execute_arrow(sql, params)` on an adapter-local cursor, pass the `pyarrow.Table` through `self._coerce_arrow_payload(table, return_format=return_format, batch_size=batch_size, arrow_schema=arrow_schema)`, and return `create_arrow_result(statement=sql_statement, data=arrow_data, rows_affected=table_rows)`. The table is handed over without a row copy.
  - `begin`, `commit`, and `rollback`: when the connection has a callable method of that name (test doubles), call `super()`. Otherwise raise `DialectNotSupportedError("DataFusion does not support transactions")`. Stores that write through this driver set `_commit_after_write = False` (`ch06:t29`–`ch06:t32`).

## Edge Cases & Error Semantics

- Keep the inherited `_cache_hit_callables`. `DataFusionEngine` has neither `execute_with_description` nor `execute_dml`, so it returns `None` and no cache-hit executor is registered.
- A `SELECT count(*) AS count` query stays a row-returning result, because its first keyword is not a DML keyword.
- Translate `ValueError` / `RuntimeError` / `Exception` raised by `datafusion.SessionContext.sql(...)` through `map_datafusion_exception`.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py` executing real SQL against `DataFusionEngine` in both sync and async modes:
  - Sources: in-memory Arrow tables and local Parquet/CSV/NDJSON files.
  - Queries: `$1` and `?` parameterized `select`, `select_one`, `to_schema`, and `select_to_arrow`.
  - `data_dictionary` queries after `enable_information_schema(engine)`.
  - `CREATE TABLE` reporting `rowcount == 0` and `INSERT` reporting the inserted row count.
  - No cache-hit executor registered.
  - `DialectNotSupportedError` on `begin()`, `commit()`, and `rollback()`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/datafusion/driver.py src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/datafusion/driver.py src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/datafusion/driver.py src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py -q --tb=short
```

## Acceptance Criteria

- [x] `DataFusionSyncDriver` and `DataFusionAsyncDriver` execute parameterized SQL and zero-copy Arrow queries against `DataFusionEngine` in sync and async modes.
- [x] `ruff`, `mypy`, and `test_datafusion.py` pass with zero errors.

## Notes & Discoveries

Implemented `adapters/datafusion/driver.py` with `_DataFusionSyncCursor` / `_DataFusionAsyncCursor` (`$1` `param_values` binding, DDL/DML/SELECT classification, `anyio.to_thread.run_sync`), zero-copy `select_to_arrow`, test-double `.cursor()` delegation, and `DialectNotSupportedError` on transactions. Verified with `ruff`, `mypy`, `pyright`, and live sync/async tests in `test_datafusion.py`.
