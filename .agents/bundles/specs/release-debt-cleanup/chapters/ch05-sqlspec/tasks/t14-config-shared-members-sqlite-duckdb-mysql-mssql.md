---
type: Task
id: "ch05-sqlspec:t14"
chapter_id: ch05-sqlspec
title: "Share config twin members: SQLite, DuckDB, MySQL, MSSQL"
description: "Move no-I/O members duplicated across Sync/Async configs into one per-engine mixin, and move engine-neutral MySQL/MSSQL members into _AdapterLifecycleMixin."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch05-sqlspec:t13"
read_set:
  - "src/py/vertebra/extensions/sqlspec/_driver.py::_AdapterLifecycleMixin"
  - "src/py/vertebra/extensions/sqlspec/adapters/mysql/config.py::MySQLSyncConfig"
  - "src/py/vertebra/extensions/sqlspec/adapters/mysql/config.py::MySQLAsyncConfig"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/config.py::MSSQLSyncConfig"
files:
  - src/py/vertebra/extensions/sqlspec/_driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/config.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/config.py
  - src/py/vertebra/extensions/sqlspec/adapters/mysql/config.py
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/config.py
tests:
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
estimated_loc: 500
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
commit: 1360a5fa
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
  - id: mysql-config
    resource: src/py/vertebra/extensions/sqlspec/adapters/mysql/config.py
    title: "MySQL SQLSpec configs"
tags:
  - sqlspec
  - cleanup
  - config
  - sync-async
---

# Share config twin members: SQLite, DuckDB, MySQL, MSSQL

## Objective & Scope Boundary

Remove scout finding 8 for four engines [^scout]. Class: `equivalent`. Requirement: R3.

## Bounded Read Manifest

- `SQLiteSyncConfig`/`SQLiteAsyncConfig`, `DuckDBSyncConfig`/`DuckDBAsyncConfig`, `MySQLSyncConfig`/`MySQLAsyncConfig`, `MSSQLSyncConfig`/`MSSQLAsyncConfig` in their `config.py` files.
- `_driver.py::_AdapterLifecycleMixin`.

## Contracts & Edge Cases

- Add `_SQLiteConfigMixin`, `_DuckDBConfigMixin`, `_MySQLConfigMixin`, `_MSSQLConfigMixin`, one per `config.py`, holding no-I/O members: connection-config building, pool parameter mapping, statement config, driver-feature defaults, and signature namespaces.
- MySQL and MSSQL members that are identical and name no engine move to `_AdapterLifecycleMixin`. Members that differ only in an SQL string stay per engine.
- Public config class names, generics, and constructor signatures stay unchanged.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Construct | Each config with defaults and with `pool_config` | Same `connection_config` and pool parameters |
| Generics | `MySQLSyncConfig[...]` drop-in names | `test_drop_in_names_and_generics.py` passes |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec && uv run --no-sync pyright src/py/vertebra/extensions/sqlspec
uv run --no-sync pytest \
  src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py \
  src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py \
  src/py/tests/unit/extensions/test_drop_in_names_and_generics.py \
  -q --tb=short
```

## Acceptance Criteria

- Normalised diff of each Sync/Async config pair shows only I/O members.
- The Verification commands pass. Pass counts match the pre-task run, minus tests deleted on purpose.

Provenance: [^root-spec], [^driver-base], [^mysql-config].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^driver-base]: `src/py/vertebra/extensions/sqlspec/_driver/__init__.py` — Driver bases, connection contexts, and adapter configs.
[^mysql-config]: `src/py/vertebra/extensions/sqlspec/adapters/mysql/config.py` — MySQL SQLSpec configs.
