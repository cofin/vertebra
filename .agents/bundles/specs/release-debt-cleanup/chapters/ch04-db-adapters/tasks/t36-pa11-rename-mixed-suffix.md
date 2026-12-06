---
type: Task
id: "ch04-db-adapters:t36"
chapter_id: ch04-db-adapters
title: "Rename public mixed-suffix methods"
description: "Apply the owner's PA-11 rename decision to public *_sync/*_async adapter methods."
worksheet_format: compact
status: stable
state: blocked
priority: P2
verification_strategy: regression_tdd
depends_on:
  - "ch04-db-adapters:t33"
  - "ch04-db-adapters:t34"
  - "ch04-db-adapters:t35"
read_set:
  - "src/py/vertebra/db/adapters/postgres/config.py::PostgreSQLConfig"
  - "src/py/vertebra/db/adapters/mysql/config.py::MySQLConfig"
  - "src/py/vertebra/db/adapters/mssql/config.py::MSSQLConfig"
  - src/py/vertebra/db/adapters/bigquery/object_tables.py
  - src/py/vertebra/db/adapters/postgres/arrow.py
  - "src/py/vertebra/db/adapters/oracle/_async.py::AsyncOracleDriver"
files:
  - src/py/vertebra/db/adapters/postgres/config.py
  - src/py/vertebra/db/adapters/postgres/_sync.py
  - src/py/vertebra/db/adapters/postgres/_async.py
  - src/py/vertebra/db/adapters/postgres/arrow.py
  - src/py/vertebra/db/adapters/mysql/config.py
  - src/py/vertebra/db/adapters/mysql/_sync.py
  - src/py/vertebra/db/adapters/mysql/_async.py
  - src/py/vertebra/db/adapters/mssql/config.py
  - src/py/vertebra/db/adapters/mssql/core.py
  - src/py/vertebra/db/adapters/mssql/_sync.py
  - src/py/vertebra/db/adapters/mssql/_async.py
  - src/py/vertebra/db/adapters/bigquery/object_tables.py
  - src/py/vertebra/db/adapters/bigquery/_sync.py
  - src/py/vertebra/db/adapters/bigquery/_async.py
  - src/py/vertebra/db/adapters/oracle/_async.py
tests:
  - src/py/tests/unit/db/test_postgres_driver.py
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/db/test_bigquery.py
  - src/py/tests/unit/db/test_postgres_native_copy.py
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
estimated_loc: 250
plan_revision: 1
plan_commit: 83450587
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: "Owner approval pending for PA-11"
unblock_condition: "Root spec Owner Approval Register marks PA-11 approved"
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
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

Implement the rename half of PA-11. The register marks renames as `decide`, so the owner's approved mapping overrides the proposal below. Class `behavior_change`, public. [^scout-db-adapters] [^chapter-spec] [^root-spec]

## Bounded Read Manifest

- Each public method in the mapping table and its callers, found with `git grep -n -F`.

## Contracts & Edge Cases

- Proposed mapping, used unless the register row says otherwise: config pairs `resolve_iam_password_sync`/`_async` (Postgres, MySQL) and `resolve_aad_token_sync`/`_async` (MSSQL) move onto the split drivers as private `_resolve_iam_password` and `_resolve_aad_token`; only drivers and tests call them.
- `MySQLConfig.parse_dsn_params_async` moves onto `AsyncMySQLDriver` as private `_parse_dsn_params`.
- `AsyncOracleDriver.exec_returning_async` becomes `exec_returning`.
- `postgres/arrow.py::load_arrow_sync`/`load_arrow_async` and `bigquery/object_tables.py` `list_from_store_*`/`hydrate_object_refs_*` are module functions and `ObjectTableConfig` methods with no split class. Proposed: keep them and record the guideline exception, because splitting adds two classes for four functions.
- `PostgreSQL*` spelling: PA-11 keeps `PostgreSQLConfig`, `PostgreSQLCore`, `SyncPostgreSQLDriver`, and `AsyncPostgreSQLDriver`. No class is renamed.
- No aliases for old names.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Old name | `AsyncOracleDriver.exec_returning_async` | `AttributeError` |
| New name | `AsyncOracleDriver.exec_returning` | Same result as before |
| IAM token on connect | Postgres driver with IAM | Token resolved through the driver method |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_postgres_driver.py src/py/tests/unit/db/test_mysql_driver.py src/py/tests/unit/db/test_mssql_driver.py src/py/tests/unit/db/test_bigquery.py src/py/tests/unit/db/test_postgres_native_copy.py src/py/tests/unit/db/test_oracle_adapter.py src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/postgres src/py/vertebra/db/adapters/mysql src/py/vertebra/db/adapters/mssql src/py/vertebra/db/adapters/bigquery src/py/vertebra/db/adapters/oracle/_async.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/postgres src/py/vertebra/db/adapters/mysql src/py/vertebra/db/adapters/mssql src/py/vertebra/db/adapters/bigquery src/py/vertebra/db/adapters/oracle/_async.py && uv run --no-sync mypy src/py/vertebra/db/adapters/postgres src/py/vertebra/db/adapters/mysql src/py/vertebra/db/adapters/mssql src/py/vertebra/db/adapters/bigquery src/py/vertebra/db/adapters/oracle/_async.py
```

## Acceptance Criteria

- Every renamed name is absent from `src/` and `docs/` outside `CHANGELOG.md`.
- The final mapping is recorded in `verification_evidence`.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Owner Approval Register and Classification Contract.
