---
type: Task
id: "ch04-sybase:t39"
chapter_id: ch04-sybase
title: "Implement SyncSybaseDriver and sync unit tests"
description: "Create _sync.py implementing SyncSybaseDriver with broker lease attachment, single-call query paths, cursor(), Arrow output, transactions, cancel(), and connect_database()."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t38"
read_set:
  - "src/py/vertebra/db/adapters/sybase/_base.py::_SybaseDriverBase"
  - "src/py/vertebra/db/adapters/mssql/_sync.py:31-160"
  - "src/py/vertebra/db/driver/_sync.py:1-75"
files:
  - src/py/vertebra/db/adapters/sybase/_sync.py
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
  - id: mssql-sync-driver
    resource: src/py/vertebra/db/adapters/mssql/_sync.py
    title: "Reference SyncDatabaseDriver adapter with checkout lease"
  - id: driver-base-pattern
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/tasks/t05-mssql-driver-base-and-typed-client.md
    title: "Shared _<Engine>DriverBase inheritance and typed native client rules"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Native PEP 249 cursors and connection-scoped leases"
tags:
  - sybase
  - python
  - sync-driver
---

# Implement SyncSybaseDriver and sync unit tests

## Objective & Scope Boundary

Implement the sync adapter inheriting `_SybaseDriverBase` first, with tests written into `src/py/tests/unit/db/adapters/sybase/test_driver.py` (which `t40` sequentially extends with `"async"` mode parametrization). Enforce R5 module/class ordering (`__all__` sorted per `RUF022`, no `PLC0415`, no `BLE001`/`S110`/`S112`, Pyright unnecessary rules, complexity limits, no `_ = kwargs` noise). [^mssql-sync-driver] [^driver-base-pattern] [^adr-006]

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/sybase/_base.py::_SybaseDriverBase`
- `src/py/vertebra/db/adapters/mssql/_sync.py:31-160`
- `src/py/vertebra/db/driver/_sync.py:1-75`

## Contracts & Edge Cases

- `class SyncSybaseDriver(_SybaseDriverBase, SyncDatabaseDriver[SybaseConfig])` inherits `_SybaseDriverBase` first so MRO puts `_SybaseDriverBase` before `SyncDatabaseDriver`, keeping `__slots__ = ("_client", "_in_transaction")` and typing `_client: SyncSybaseClient | None` directly (call stub-declared methods directly with zero `getattr`/`hasattr` probes).
- `__init__(config=None, *, broker: SyncBrokerLeaseSource | None = None, client: SyncSybaseClient | None = None, **overrides)`; `connect()` attaches the checkout lease and closes a fresh client when attachment fails.
- `cursor(*, lazy_begin=False)`; `execute`/`execute_dml` use `execute_dml`; `execute_many`; `execute_with_description`/`execute_tuples` use `fetch_rows`; `select`, `select_one` (`NotFoundError` when empty), `select_one_or_none` use `fetch_dicts` or `fetch_rows`; `select_value` uses `fetch_value`.
- `select_to_arrow(sql, params=None) -> ArrowCursor`; `stream_arrow_batches(sql, params=None, batch_size=1024) -> Iterator[ArrowCursor]`.
- `begin`, `commit`, `rollback`, `savepoint` (validated with `validate_identifier`), `rollback_to_savepoint`, and `transaction()` rolling back on `BaseException`.
- `cancel()`, `use_database(database)`, `connect_database(database, *, connect=True) -> SyncSybaseDriver` (from `config.for_database`, sharing the broker), `close()` (releases the lease even when close raises), and `load_from_arrow(...)` raising `NotSupportedError`.
- Write unit tests into `src/py/tests/unit/db/adapters/sybase/test_driver.py` using `tests.unit.db._doubles.settle` and a `mode` parametrization scaffold (`("sync",)` in `t39`, extended to `("sync", "async")` in `t40`).

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Lease attach and release | Fake client, stub broker | Attached on `connect()`, released on `close()` |
| Lease failure | Broker raises `PoolExhaustedError` | Fresh client closed, error re-raised |
| `connect_database` | `connect_database("hr", connect=False)` | New driver for `hr` sharing the broker |
| Rollback on error | `with driver.transaction(): raise ValueError` | `begin()` then `rollback()` |
| `select_one` empty | `fetch_dicts` returns `[]` | `NotFoundError` |
| Bad savepoint | `savepoint("bad;name")` | Validation error before the client call |
| MRO | `SyncSybaseDriver.__mro__` | `_SybaseDriverBase` precedes `SyncDatabaseDriver` |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/sybase/_sync.py src/py/tests/unit/db/adapters/sybase/test_driver.py
uv run --no-sync pytest src/py/tests/unit/db/adapters/sybase/test_driver.py -q --tb=short
```

## Acceptance Criteria

- [ ] `SyncSybaseDriver` inherits `_SybaseDriverBase` first, types `_client` and `broker` strictly without duck probes, and implements every `SyncDatabaseDriver` method through native single-call methods.
- [ ] `src/py/tests/unit/db/adapters/sybase/test_driver.py` passes with all seven matrix rows.

[^mssql-sync-driver]: `src/py/vertebra/db/adapters/mssql/_sync.py` — Reference SyncDatabaseDriver adapter with checkout lease.
[^driver-base-pattern]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/tasks/t05-mssql-driver-base-and-typed-client.md` — Shared `_<Engine>DriverBase` inheritance and typed native client rules.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native PEP 249 cursors and connection-scoped leases.
