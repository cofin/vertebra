---
type: Task
id: "ch05-sqlspec:t13"
chapter_id: ch05-sqlspec
title: "Type connection contexts, merge cleanup helpers, and drop dead Arrow flag"
description: "Delete the never-set _prefer_row_arrow_fallback flag in BaseSyncDriver/BaseAsyncDriver, make the four _driver.py context bases generic over the driver type, delete pass-through __init__ and cast-only __enter__ overrides in eight _typing.py files, and merge the MySQL and MSSQL rollback/reset helpers."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/sqlspec/_driver.py::BaseSyncDriver"
  - "src/py/vertebra/extensions/sqlspec/_driver.py::BaseAsyncDriver"
  - "src/py/vertebra/extensions/sqlspec/_driver.py::SyncAdapterConfig"
  - "src/py/vertebra/extensions/sqlspec/_driver.py::_AdapterSyncConnectionContext"
  - "src/py/vertebra/extensions/sqlspec/_driver.py::_AdapterAsyncSessionContext"
  - "src/py/vertebra/extensions/sqlspec/adapters/mysql/_typing.py::_rollback_mysql_connection_sync"
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/config.py
  - src/py/vertebra/_mysql.pyi
  - src/py/vertebra/_mssql.pyi
  - docs/reference/extensions.md
files:
  - src/py/vertebra/extensions/sqlspec/_driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/mysql/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/_typing.py
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
tests:
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
estimated_loc: 450
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T23:05:00Z"
last_verified_commit: 234bd468
last_reviewed_commit: 234bd468
verification_evidence: "Dual review remediated at 234bd468: ruff/mypy/pyright 0 errors across 136 files; 1,965 passed in 43.95s; provider/_sync.py and provider/_async.py aligned; review_setup validate exit 0"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T23:05:00Z"
commit: 6915bb69
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification, and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md
    title: "Scout audit: SQLSpec Extension"
  - id: driver-base
    resource: src/py/vertebra/extensions/sqlspec/_driver/__init__.py
    title: "Driver bases, connection contexts, and adapter configs"
  - id: mysql-typing
    resource: src/py/vertebra/extensions/sqlspec/adapters/mysql/_typing.py
    title: "MySQL connection contexts and cleanup helpers"
  - id: mssql-typing
    resource: src/py/vertebra/extensions/sqlspec/adapters/mssql/_typing.py
    title: "MSSQL connection contexts and cleanup helpers"
  - id: mysql-stub
    resource: src/py/vertebra/_mysql.pyi
    title: "Native MySQL driver stub"
  - id: ext-docs
    resource: docs/reference/extensions.md
    title: "Extensions reference documenting SyncAdapterConfig and AsyncAdapterConfig"
tags:
  - sqlspec
  - cleanup
  - drivers
  - over-check
  - typing
  - hot-path
---

# Type connection contexts, merge cleanup helpers, and drop dead Arrow flag

## Objective & Scope Boundary

Remove scout findings 7 and 10 [^scout]. Class: `equivalent`. Requirements: R3, R4.

`self.connection` in `BaseSyncDriver`, `BaseAsyncDriver`, and the connection contexts is an instance of the config's `connection_type`, which is a Python adapter driver such as `SyncPostgreSQLDriver`, not a native client. `SyncAdapterConfig` and `AsyncAdapterConfig` are documented in `docs/reference/extensions.md` [^ext-docs], so a user subclass may set its own `connection_type`. The `getattr`/`callable` probes on `self.connection` in driver transaction and streaming methods, the `inspect.isawaitable` checks on their results, and the rollback/reset probes and `execute("ROLLBACK")`/reset-statement fallbacks guard caller-supplied connection classes and stay (scout finding 6 is not cut).

## Bounded Read Manifest

- `_driver.py::BaseSyncDriver` and `::BaseAsyncDriver`: the `_prefer_row_arrow_fallback` ClassVar and its four reads in the row-stream and `select_to_arrow` paths [^driver-base].
- `SyncAdapterConfig.connection_type` and per-engine `connection_type` ClassVars (such as `adapters/postgres/config.py`) to confirm no engine sets `_prefer_row_arrow_fallback`.
- `_driver.py::_AdapterSyncConnectionContext`, `::_AdapterSyncSessionContext`, `::_AdapterAsyncConnectionContext`, `::_AdapterAsyncSessionContext`.
- `adapters/mysql/_typing.py::_rollback_mysql_connection_sync`, `::_reset_mysql_connection_sync`, async twins, `::_is_unopened_native_driver`, and the four context classes.
- `adapters/mssql/_typing.py` rollback and reset helpers and its four context classes.
- Context subclasses in `adapters/{bigquery,duckdb,oracle,postgres,spanner,sqlite}/_typing.py`.

## Contracts & Edge Cases

- No class sets `_prefer_row_arrow_fallback` to `True` (`grep -rn _prefer_row_arrow_fallback src/py` matches only `_driver.py`). Delete the ClassVar and drop it from the four conditions, leaving each condition's `callable(getattr(self.connection, "stream_arrow_batches", None))` part intact. Keep every probe on `self.connection` and every `inspect.isawaitable` on its results.
- Hot path: row sources and cache-hit dispatch in `_driver.py` run per query; changes there are removals only.
- Parameterize the four context bases with PEP 695 generics over the driver type so `__enter__` and `__aenter__` return it. Delete every subclass `__init__` that only calls `super()` and every `__enter__`/`__aenter__` that only casts.
- Replace the MySQL and MSSQL helper quartets with one sync and one async rollback helper and one sync and one async reset helper in `_driver.py`. Each reset helper takes the statement as an argument: `RESET CONNECTION` for MySQL, `EXEC sp_reset_connection` for MSSQL.
- The merged helpers keep today's order of probes and fallbacks: read `in_transaction` (attribute or callable), call `rollback` when present, else `execute("ROLLBACK")` unless the driver is unopened; for reset, call `reset_session` or `reset` when present, else `execute(statement)` unless the driver is unopened. Keep `inspect.isawaitable` in the async helpers.
- Where the MySQL and MSSQL helper bodies differ in more than the reset statement, keep the difference as an argument or keep both helpers, and record which in the commit message.
- Keep the `CancelScope(shield=True)` around async cleanup.
- Keep `_is_unopened_native_driver` behavior; ch04 owns the driver attribute it reads.
- Public context class names stay; only private helpers merge.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Arrow path | `select_to_arrow` with and without native streaming | Same branch as before |
| Custom connection type | `SyncAdapterConfig` subclass whose `connection_type` lacks `begin` | `begin()` returns `None` as before |
| Rollback on exit | Exception inside MySQL and MSSQL connection context | Native `rollback` called once |
| Custom connection without `rollback` | Connection with `execute` only, in a transaction | `execute("ROLLBACK")` called once, as before |
| Reset on release | `reset_session_on_release=True` | `execute` called once with the engine reset statement |
| Unopened driver | Lazy MySQL driver with no socket | No statement sent |
| Typed enter | `with MySQLSyncConnectionContext(...) as d` | Pyright infers `SyncMySQLDriver` |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec && uv run --no-sync pyright src/py/vertebra/extensions/sqlspec
uv run --no-sync pytest \
  src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py \
  src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py \
  src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py \
  -q --tb=short
```

Run `make bench-micro` before the first edit and after the last; compare with `make bench-check`. This is outside the 60-second check.

## Acceptance Criteria

- `git grep -n "_prefer_row_arrow_fallback" src/py` returns nothing.
- No `_typing.py` context subclass defines a pass-through `__init__` or a cast-only enter method.
- Tests built on `SimpleNamespace` connections are rewritten onto the native driver doubles.
- `make bench-micro` shows no regression beyond threshold.
- The Verification commands pass. Pass counts match the pre-task run, minus tests deleted on purpose.

Provenance: [^root-spec], [^driver-base], [^mysql-typing], [^mssql-typing], [^mysql-stub].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^driver-base]: `src/py/vertebra/extensions/sqlspec/_driver/__init__.py` — Driver bases, connection contexts, and adapter configs.
[^mysql-typing]: `src/py/vertebra/extensions/sqlspec/adapters/mysql/_typing.py` — MySQL connection contexts and cleanup helpers.
[^mssql-typing]: `src/py/vertebra/extensions/sqlspec/adapters/mssql/_typing.py` — MSSQL connection contexts and cleanup helpers.
[^mysql-stub]: `src/py/vertebra/_mysql.pyi` — Native MySQL driver stub.
[^ext-docs]: `docs/reference/extensions.md` — Extensions reference documenting SyncAdapterConfig and AsyncAdapterConfig.
