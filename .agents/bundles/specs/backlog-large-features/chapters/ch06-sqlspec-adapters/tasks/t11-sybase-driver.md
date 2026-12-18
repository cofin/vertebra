---
type: Task
id: "ch06:t11"
chapter_id: ch06-sqlspec-adapters
title: "Issue #411 (part 3): Implement SybaseSyncDriver and SybaseAsyncDriver"
description: "Create adapters/sybase/driver.py with SybaseSyncDriver and SybaseAsyncDriver over BaseSyncDriver/BaseAsyncDriver supporting QMARK binds, Sybase SAVE TRANSACTION savepoints, data_dictionary, and exception mapping."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t10"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/driver.py:1-157"
  - "src/py/vertebra/extensions/sqlspec/driver/base.py:676-720"
  - "src/py/vertebra/db/adapters/sybase/driver.py:197-232"
  - "src/py/vertebra/db/adapters/sybase/driver.py:478-513"
  - "src/py/tests/unit/extensions/sqlspec/adapters/_doubles.py:256-444"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/sybase/driver.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py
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
  - id: sybase-native-driver
    resource: "repo:src/py/vertebra/db/adapters/sybase/driver.py::SyncSybaseDriver"
    title: "Native Sybase driver methods and savepoints"
tags:
  - sqlspec
  - sybase
  - driver
---

## Objective & Scope Boundary

Create `src/py/vertebra/extensions/sqlspec/adapters/sybase/driver.py` implementing `SybaseSyncDriver` and `SybaseAsyncDriver` over `BaseSyncDriver` and `BaseAsyncDriver`, and extend `src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py` for `#411`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/mssql/driver.py:1-157` — `MSSQLSyncDriver`/`MSSQLAsyncDriver` savepoints, `data_dictionary`, `_default_statement_config`, and `_map_exception`.
- `src/py/vertebra/extensions/sqlspec/driver/base.py:676-720` — base `begin`, `commit`, `rollback`, and the savepoint methods this driver overrides.
- `src/py/vertebra/db/adapters/sybase/driver.py:197-232` and `478-513` — native Sybase `begin`, `commit`, `rollback`, `savepoint`, and `rollback_to_savepoint` (there is no native `release_savepoint`).
- `src/py/tests/unit/extensions/sqlspec/adapters/_doubles.py:256-444` — `RecordingSyncConn` and `RecordingAsyncConn` test doubles.

## Symbol & Signature Contracts

- **`SybaseSyncDriver(BaseSyncDriver)`**:
  - `__slots__ = ("_data_dictionary",)`
  - `dialect: str = "sybase"`, `_execution_parameter_style = ParameterStyle.QMARK`
  - `__init__(self, connection: Any, statement_config: StatementConfig | None = None, driver_features: "SybaseDriverFeatures | dict[str, Any] | None" = None, observability: Any = None, *, shared_pool: bool = False) -> None` forwarding to `super().__init__` and setting `self._data_dictionary = None`.
  - Lazy `data_dictionary` property returning `SybaseSyncDataDictionary()`.
  - `create_savepoint(self, name: str) -> None`: validates via `validate_savepoint_name(name)`, calls `self.connection.savepoint(valid)` if callable, else calls `self.connection.execute(f"SAVE TRANSACTION {valid}")`.
  - `release_savepoint(self, name: str) -> None`: validates `name` via `validate_savepoint_name(name)` and calls `self.connection.release_savepoint(valid)` if callable; otherwise it does nothing, because Sybase ASE has no release statement.
  - `rollback_to_savepoint(self, name: str) -> None`: validates via `validate_savepoint_name(name)`, calls `self.connection.rollback_to_savepoint(valid)` if callable, else calls `self.connection.execute(f"ROLLBACK TRANSACTION {valid}")`.
  - `@classmethod _default_statement_config(cls) -> StatementConfig` returning `default_statement_config()`.
  - `_map_exception(self, exc: BaseException) -> Exception | None` returning `map_sybase_exception(exc)`.
- **`SybaseAsyncDriver(BaseAsyncDriver)`**:
  - Async mirror returning `SybaseAsyncDataDictionary()` and awaiting native hooks or executing `SAVE TRANSACTION` / `ROLLBACK TRANSACTION` statements asynchronously.

## Edge Cases & Error Semantics

- Validate savepoint names via `validate_savepoint_name` before issuing SQL or calling native hooks.
- Map native TDS/ASE errors through `map_sybase_exception` across both direct and cached statement execution.
- Import `validate_savepoint_name` from `sqlspec.driver`, and import `SybaseDriverFeatures` only under `TYPE_CHECKING`.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py` with sync and async tests using `RecordingSyncConn`/`RecordingAsyncConn` verifying:
  - Parameterized query execution, `select_one`, and `execute_many`.
  - `begin()`, `commit()`, and `rollback()` reaching the connection double.
  - `SAVE TRANSACTION`/`ROLLBACK TRANSACTION` savepoints on native-hook and fallback connections.
  - `release_savepoint` doing nothing without a native hook, and invalid savepoint name rejection.
  - `data_dictionary` types and exception translation.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/sybase/driver.py src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/sybase/driver.py src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/sybase/driver.py src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py -q --tb=short
```

## Acceptance Criteria

- [x] `SybaseSyncDriver` and `SybaseAsyncDriver` execute parameterized queries, manage ASE savepoints, expose data dictionaries, and map errors.
- [x] `ruff`, `mypy`, and `test_sybase.py` pass with zero errors.

## Notes & Discoveries

None yet.
