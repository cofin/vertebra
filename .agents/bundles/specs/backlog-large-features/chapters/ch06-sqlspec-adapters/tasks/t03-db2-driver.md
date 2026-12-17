---
type: Task
id: "ch06:t03"
chapter_id: ch06-sqlspec-adapters
title: "Issue #409 (part 3): Implement DB2SyncDriver and DB2AsyncDriver"
description: "Create adapters/db2/driver.py with DB2SyncDriver and DB2AsyncDriver over BaseSyncDriver/BaseAsyncDriver supporting QMARK binds, Db2 savepoints, data_dictionary, and exception mapping."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t02"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/driver.py:1-157"
  - "src/py/vertebra/extensions/sqlspec/driver/base.py:247-316"
  - "src/py/vertebra/extensions/sqlspec/driver/base.py:676-720"
  - "src/py/vertebra/extensions/sqlspec/driver/base.py:1010-1022"
  - "src/py/vertebra/db/adapters/db2/driver.py:436-475"
  - "src/py/vertebra/db/adapters/db2/driver.py:834-876"
  - "src/py/tests/unit/extensions/sqlspec/adapters/_doubles.py:256-444"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/db2/driver.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py
estimated_loc: 185
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 9262f376a
sources:
  - id: mssql-driver
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mssql/driver.py::MSSQLSyncDriver"
    title: "Reference sync/async SQLSpec driver"
  - id: db2-native-driver
    resource: "repo:src/py/vertebra/db/adapters/db2/driver.py::SyncDB2Driver"
    title: "Native Db2 driver methods and savepoints"
tags:
  - sqlspec
  - db2
  - driver
---

## Objective & Scope Boundary

Create `src/py/vertebra/extensions/sqlspec/adapters/db2/driver.py` implementing `DB2SyncDriver` and `DB2AsyncDriver` over `BaseSyncDriver` and `BaseAsyncDriver`, and extend `src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py` for `#409`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/mssql/driver.py:1-157` — sync/async driver pattern with `data_dictionary`, savepoints, `_default_statement_config`, and `_map_exception`.
- `src/py/vertebra/extensions/sqlspec/driver/base.py:247-316` — `BaseSyncDriver` slots, constructor, and `data_dictionary` hook.
- `src/py/vertebra/extensions/sqlspec/driver/base.py:676-720` — base `begin`, `commit`, `rollback`, and the savepoint methods this driver overrides.
- `src/py/vertebra/extensions/sqlspec/driver/base.py:1010-1022` — `_cache_hit_callables` (inherited unchanged).
- `src/py/vertebra/db/adapters/db2/driver.py:436-475` and `834-876` — native Db2 `begin`, `commit`, `rollback`, `savepoint`, `rollback_to_savepoint`, and `release_savepoint`.
- `src/py/tests/unit/extensions/sqlspec/adapters/_doubles.py:256-444` — `RecordingSyncConn` and `RecordingAsyncConn` test doubles.

## Symbol & Signature Contracts

- **`DB2SyncDriver(BaseSyncDriver)`**:
  - `__slots__ = ("_data_dictionary",)`
  - `dialect: str = "db2"`, `_execution_parameter_style = ParameterStyle.QMARK`
  - `__init__(self, connection: Any, statement_config: StatementConfig | None = None, driver_features: "DB2DriverFeatures | dict[str, Any] | None" = None, observability: Any = None, *, shared_pool: bool = False) -> None` forwarding to `super().__init__` and setting `self._data_dictionary = None`.
  - Lazy `data_dictionary` property returning `DB2SyncDataDictionary()`.
  - `create_savepoint(self, name: str) -> None`: validates via `validate_savepoint_name(name)`, calls `self.connection.savepoint(valid)` if callable, else calls `self.connection.execute(f"SAVEPOINT {valid} ON ROLLBACK RETAIN CURSORS")`.
  - `release_savepoint(self, name: str) -> None`: validates via `validate_savepoint_name(name)`, calls `self.connection.release_savepoint(valid)` if callable, else calls `self.connection.execute(f"RELEASE SAVEPOINT {valid}")`.
  - `rollback_to_savepoint(self, name: str) -> None`: validates via `validate_savepoint_name(name)`, calls `self.connection.rollback_to_savepoint(valid)` if callable, else calls `self.connection.execute(f"ROLLBACK TO SAVEPOINT {valid}")`.
  - `@classmethod _default_statement_config(cls) -> StatementConfig` returning `default_statement_config()`.
  - `_map_exception(self, exc: BaseException) -> Exception | None` returning `map_db2_exception(exc)`.
- **`DB2AsyncDriver(BaseAsyncDriver)`**:
  - Async mirror of `DB2SyncDriver` returning `DB2AsyncDataDictionary()`, awaiting native `savepoint` / `release_savepoint` / `rollback_to_savepoint` or executing the Db2 `SAVEPOINT` / `RELEASE SAVEPOINT` / `ROLLBACK TO SAVEPOINT` statements asynchronously.

## Edge Cases & Error Semantics

- Invalid savepoint names must fail `validate_savepoint_name` before issuing SQL.
- Keep the inherited `_cache_hit_callables` and `_run_cached_statement`; errors on that path reach `map_db2_exception` through `_map_exception`.
- Import `validate_savepoint_name` from `sqlspec.driver`, and import `DB2DriverFeatures` only under `TYPE_CHECKING`.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py` with sync/async tests using `RecordingSyncConn` and `RecordingAsyncConn` verifying:
  - `dialect == "db2"`, `ParameterStyle.QMARK` query execution, `select_one`, `execute_many`, and `data_dictionary` lazy construction.
  - `create_savepoint`, `release_savepoint`, and `rollback_to_savepoint` on both native-hook connections and fallback SQL connections, plus invalid savepoint name rejection.
  - Native exception mapping via `_map_exception`.
  - `begin()`, `commit()`, and `rollback()` reaching the connection double, and the inherited raw projection `select_raw_json_value(...)` returning the raw JSON payload from the double.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/db2/driver.py src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/db2/driver.py src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/db2/driver.py src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py -q --tb=short
```

## Acceptance Criteria

- [x] `DB2SyncDriver` and `DB2AsyncDriver` execute queries, transactions, and raw-projection calls, manage Db2 savepoints, expose `DB2SyncDataDictionary`/`DB2AsyncDataDictionary`, and translate Db2 errors.
- [x] `ruff`, `mypy`, and `test_db2.py` pass with zero errors.

## Notes & Discoveries

None yet.
