---
type: Task
id: "ch04-db-adapters:t36"
chapter_id: ch04-db-adapters
title: "Rename public mixed-suffix methods"
description: "Apply the approved PA-11 naming rule: rename MySQLConfig.parse_dsn_params to parse_dsn_params_sync and AsyncOracleDriver.exec_returning_async to exec_returning."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: regression_tdd
depends_on:
  - "ch04-db-adapters:t35"
read_set:
  - "src/py/vertebra/db/adapters/mysql/config.py::MySQLConfig"
  - "src/py/vertebra/db/adapters/mysql/core.py"
  - "src/py/vertebra/db/adapters/oracle/_async.py::AsyncOracleDriver"
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/db/test_oracle_adapter.py
files:
  - src/py/vertebra/db/adapters/mysql/config.py
  - src/py/vertebra/db/adapters/mysql/core.py
  - src/py/vertebra/db/adapters/oracle/_async.py
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/db/test_oracle_adapter.py
  - CHANGELOG.md
tests:
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/db/test_oracle_adapter.py
estimated_loc: 90
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: a3bd13d3
last_reviewed_commit: 5f5ca22b
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: a3bd13d3
sources:
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Owner Approval Register and Classification Contract"
tags:
  - adapters
  - naming
  - public-surface
---

# Rename public mixed-suffix methods

## Objective & Scope Boundary

Implement the approved rename half of PA-11 using the owner's naming rule: a sync-only or async-only class uses the regular unsuffixed method name, while a mixed class that offers both sync and async variants uses `_sync` and `_async` on both and removes the unsuffixed name. Class `behavior_change`, public. [^scout-db-adapters] [^chapter-spec] [^root-spec]

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/mysql/config.py:551` (`MySQLConfig.parse_dsn_params`) and `mysql/core.py:168`.
- All 19 test call sites across `test_mysql_driver.py`, `test_drop_in_names_and_generics.py`, `test_gcp_adapters_and_sqlalchemy.py`, and `test_sqlspec_sqlite_mysql_mssql_duckdb.py`.
- `src/py/vertebra/db/adapters/oracle/_async.py:786` (`AsyncOracleDriver.exec_returning_async`) and `test_oracle_adapter.py:641,3634,3712,3715`.

## Contracts & Edge Cases

- Rename `MySQLConfig.parse_dsn_params` (`mysql/config.py:551`) to `parse_dsn_params_sync` (pairing cleanly with `parse_dsn_params_async` on the mixed `MySQLConfig` class). Update `mysql/core.py:168` and all 19 test sites across `test_mysql_driver.py`, `test_drop_in_names_and_generics.py`, `test_gcp_adapters_and_sqlalchemy.py`, and `test_sqlspec_sqlite_mysql_mssql_duckdb.py`.
- Rename `AsyncOracleDriver.exec_returning_async` (`oracle/_async.py:786`) to `exec_returning` (async-only driver class uses the regular name). Update `test_oracle_adapter.py:641,3634,3712,3715`.
- Keep all already-compliant mixed methods untouched: `PostgreSQLConfig.resolve_iam_password_{sync,async}`, `MySQLConfig.resolve_iam_password_{sync,async}`, `MSSQLConfig.resolve_aad_token_{sync,async}`, `ObjectTableConfig.*_{sync,async}`, and `postgres/arrow.py::load_arrow_{sync,async}`.
- Keep the `PostgreSQL*` class spelling (`PostgreSQLConfig`, `PostgreSQLCore`, `SyncPostgreSQLDriver`, `AsyncPostgreSQLDriver`).
- Leave no aliases for `MySQLConfig.parse_dsn_params` or `AsyncOracleDriver.exec_returning_async`.
- Add one `CHANGELOG.md` entry under the unreleased heading for PA-11 public method renames, in the same commit.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Old MySQL name | `MySQLConfig.parse_dsn_params` | `AttributeError` |
| New MySQL name | `MySQLConfig.parse_dsn_params_sync` | Same parsed params as before across `mysql/core.py` and 19 test sites |
| Old Oracle name | `AsyncOracleDriver.exec_returning_async` | `AttributeError` |
| New Oracle name | `AsyncOracleDriver.exec_returning` | Same result as before across `test_oracle_adapter.py` |
| Compliant mixed methods | `resolve_iam_password_{sync,async}`, `resolve_aad_token_{sync,async}`, `ObjectTableConfig.*_{sync,async}`, `load_arrow_{sync,async}` | Unchanged |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_mysql_driver.py src/py/tests/unit/extensions/test_drop_in_names_and_generics.py src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py src/py/tests/unit/db/test_oracle_adapter.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/mysql/config.py src/py/vertebra/db/adapters/mysql/core.py src/py/vertebra/db/adapters/oracle/_async.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/mysql/config.py src/py/vertebra/db/adapters/mysql/core.py src/py/vertebra/db/adapters/oracle/_async.py && uv run --no-sync mypy src/py/vertebra/db/adapters/mysql/config.py src/py/vertebra/db/adapters/mysql/core.py src/py/vertebra/db/adapters/oracle/_async.py
```

## Acceptance Criteria

- `git grep -n -F 'exec_returning_async' src docs` returns nothing outside `CHANGELOG.md`.
- `git grep -n -E '\.parse_dsn_params\(' src docs` returns nothing (only `parse_dsn_params_sync` and `parse_dsn_params_async` remain).
- `CHANGELOG.md` records PA-11 public method renames.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Owner Approval Register and Classification Contract.
