---
type: Task
id: "ch04-sybase:t40"
chapter_id: ch04-sybase
title: "Implement AsyncSybaseDriver, package exports, and async unit tests"
description: "Create _async.py, the driver.py barrel, and lazy __init__.py exports for vertebra.db.adapters.sybase plus AnyIO unit tests."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t39"
read_set:
  - "src/py/vertebra/db/adapters/sybase/_base.py::_SybaseDriverBase"
  - "src/py/vertebra/db/adapters/mssql/_async.py:31-105"
  - "src/py/vertebra/db/adapters/mssql/driver.py:1-11"
  - "src/py/vertebra/db/adapters/mssql/__init__.py:1-56"
  - "src/py/tests/unit/db/adapters/sybase/test_driver.py"
files:
  - src/py/vertebra/db/adapters/sybase/_async.py
  - src/py/vertebra/db/adapters/sybase/driver.py
  - src/py/vertebra/db/adapters/sybase/__init__.py
tests:
  - src/py/tests/unit/db/adapters/sybase/test_driver.py
estimated_loc: 300
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: mssql-async-driver
    resource: src/py/vertebra/db/adapters/mssql/_async.py
    title: "Reference AsyncDatabaseDriver with shielded rollback"
  - id: mssql-init
    resource: src/py/vertebra/db/adapters/mssql/__init__.py
    title: "Reference lazy_exports package layout"
  - id: driver-base-pattern
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/tasks/t05-mssql-driver-base-and-typed-client.md
    title: "Shared _<Engine>DriverBase inheritance and typed native client rules"
tags:
  - sybase
  - python
  - async-driver
---

# Implement AsyncSybaseDriver, package exports, and async unit tests

## Objective & Scope Boundary

Implement the async adapter inheriting `_SybaseDriverBase` first, package exports, and `mode`-parametrized sync/async driver tests in `src/py/tests/unit/db/adapters/sybase/test_driver.py` (sequential after `t39`). Enforce R5 module/class layout (`__all__` sorted per `RUF022`, no `PLC0415`, no `BLE001`/`S110`/`S112`, Pyright unnecessary rules, complexity limits, no `_ = kwargs` noise). [^mssql-async-driver] [^mssql-init] [^driver-base-pattern]

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/sybase/_base.py::_SybaseDriverBase`
- `src/py/vertebra/db/adapters/mssql/_async.py:31-105`
- `src/py/vertebra/db/adapters/mssql/driver.py:1-11`
- `src/py/vertebra/db/adapters/mssql/__init__.py:1-56`
- `src/py/tests/unit/db/adapters/sybase/test_driver.py`

## Contracts & Edge Cases

- `class AsyncSybaseDriver(_SybaseDriverBase, AsyncDatabaseDriver[SybaseConfig])` inherits `_SybaseDriverBase` first so MRO puts `_SybaseDriverBase` before `AsyncDatabaseDriver`, types `_client: AsyncSybaseClient | None` and `broker: AsyncBrokerLeaseSource | None = None` strictly (zero `getattr`/`hasattr` probes on stub-declared client methods), and mirrors the sync driver asynchronously: `connect` with lease attachment and close-on-failure, `cursor`, query methods, `select_to_arrow`, `stream_arrow_batches -> AsyncIterator[ArrowCursor]`, `cancel`, `use_database`, `close`, `connect_database`, and `load_from_arrow` raising `NotSupportedError`.
- `transaction()` is an `asynccontextmanager` that rolls back on `BaseException` inside `anyio.CancelScope(shield=True)`.
- `driver.py` re-exports both drivers with sorted `__all__`; `__init__.py` uses `lazy_exports` with sorted `__all__` for `ArrowCursor`, `AsyncSybaseDriver`, `SYBASE_DIALECT_TAG`, `SybaseConfig`, `SybaseCore`, `SyncSybaseDriver`, and `rewrite_sybase_placeholders`.
- Extend `src/py/tests/unit/db/adapters/sybase/test_driver.py` so shared sync/async tests run parametrized over `mode` (`"sync"`, `"async"`) via `@pytest.mark.anyio` and `tests.unit.db._doubles.settle`, plus async-specific tests for shielded rollback and lazy exports.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Parametrized sync/async lease | Fake client, stub broker (`mode="sync"`, `"async"`) | Attached on connect, released on close |
| Shielded rollback | Cancellation inside `transaction()` | Rollback runs; cancellation re-raised |
| `connect_database` | `await driver.connect_database("billing")` | Connected driver for `billing` |
| Lazy exports | `dir(vertebra.db.adapters.sybase)` | Seven symbols without importing the native module |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/sybase/_async.py src/py/vertebra/db/adapters/sybase/driver.py src/py/vertebra/db/adapters/sybase/__init__.py src/py/tests/unit/db/adapters/sybase/test_driver.py
uv run --no-sync pytest src/py/tests/unit/db/adapters/sybase/test_driver.py -q --tb=short
```

## Acceptance Criteria

- [ ] `AsyncSybaseDriver` inherits `_SybaseDriverBase` first, types `_client` and `broker` strictly, and rolls back `transaction()` under a shielded cancel scope.
- [ ] `src/py/tests/unit/db/adapters/sybase/test_driver.py` passes parametrized over `"sync"` and `"async"` with all matrix rows.

[^mssql-async-driver]: `src/py/vertebra/db/adapters/mssql/_async.py` — Reference AsyncDatabaseDriver with shielded rollback.
[^mssql-init]: `src/py/vertebra/db/adapters/mssql/__init__.py` — Reference lazy_exports package layout.
[^driver-base-pattern]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/tasks/t05-mssql-driver-base-and-typed-client.md` — Shared `_<Engine>DriverBase` inheritance and typed native client rules.
