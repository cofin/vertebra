---
type: Task
id: "ch01:t08"
chapter_id: ch01-fixtures-and-test-doubles
title: "Migrate DB adapter, dialer, channel, and SQLAlchemy callers onto tests._support"
description: "Update all 62 database unit/integration tests, mysql/conftest.py, postgres/_doubles/ports.py, framework/test_channels.py, and SQLAlchemy dialect tests to import from tests._support instead of legacy DB *_doubles.py modules."
status: stable
state: completed
priority: high
verification_strategy: characterization
worksheet_format: compact
depends_on:
  - "ch01:t02"
  - "ch01:t07"
read_set:
  - src/py/tests/unit/db/adapters/mysql/conftest.py
  - src/py/tests/unit/db/adapters/postgres/_doubles/ports.py
  - src/py/tests/unit/extensions/sqlalchemy/test_dialects.py
  - src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py
  - src/py/tests/unit/framework/test_channels.py
files:
  - src/py/tests/unit/db/adapters/mysql/conftest.py
  - src/py/tests/unit/db/adapters/postgres/_doubles/ports.py
tests:
  - src/py/tests/integration/db/test_cockroachdb_live.py
  - src/py/tests/integration/db/test_postgres_native_features_live.py
  - src/py/tests/integration/db/test_postgres_queue_live.py
  - src/py/tests/unit/db/adapters/bigquery/test_cursor.py
  - src/py/tests/unit/db/adapters/bigquery/test_driver.py
  - src/py/tests/unit/db/adapters/bigquery/test_embeddings.py
  - src/py/tests/unit/db/adapters/bigquery/test_object_tables.py
  - src/py/tests/unit/db/adapters/bigquery/test_tools.py
  - src/py/tests/unit/db/adapters/databricks/test_driver.py
  - src/py/tests/unit/db/adapters/duckdb/test_cursor.py
  - src/py/tests/unit/db/adapters/duckdb/test_driver.py
  - src/py/tests/unit/db/adapters/duckdb/test_queue.py
  - src/py/tests/unit/db/adapters/mongodb/test_queue.py
  - src/py/tests/unit/db/adapters/mssql/test_config.py
  - src/py/tests/unit/db/adapters/mssql/test_cursor.py
  - src/py/tests/unit/db/adapters/mssql/test_driver.py
  - src/py/tests/unit/db/adapters/mssql/test_pipeline.py
  - src/py/tests/unit/db/adapters/mssql/test_queue.py
  - src/py/tests/unit/db/adapters/mysql/test_config.py
  - src/py/tests/unit/db/adapters/mysql/test_cursor.py
  - src/py/tests/unit/db/adapters/mysql/test_driver.py
  - src/py/tests/unit/db/adapters/mysql/test_queue.py
  - src/py/tests/unit/db/adapters/oracle/test_change_stream.py
  - src/py/tests/unit/db/adapters/oracle/test_config.py
  - src/py/tests/unit/db/adapters/oracle/test_core.py
  - src/py/tests/unit/db/adapters/oracle/test_cursor.py
  - src/py/tests/unit/db/adapters/oracle/test_driver.py
  - src/py/tests/unit/db/adapters/oracle/test_notify.py
  - src/py/tests/unit/db/adapters/oracle/test_pipeline.py
  - src/py/tests/unit/db/adapters/oracle/test_queue.py
  - src/py/tests/unit/db/adapters/postgres/test_adapters.py
  - src/py/tests/unit/db/adapters/postgres/test_arrow_streams.py
  - src/py/tests/unit/db/adapters/postgres/test_cursor.py
  - src/py/tests/unit/db/adapters/postgres/test_driver.py
  - src/py/tests/unit/db/adapters/postgres/test_pipeline.py
  - src/py/tests/unit/db/adapters/postgres/test_pools.py
  - src/py/tests/unit/db/adapters/postgres/test_queue.py
  - src/py/tests/unit/db/adapters/postgres/test_single_call.py
  - src/py/tests/unit/db/adapters/redis_valkey/test_queue.py
  - src/py/tests/unit/db/adapters/spanner/test_change_stream.py
  - src/py/tests/unit/db/adapters/spanner/test_cursor.py
  - src/py/tests/unit/db/adapters/spanner/test_driver.py
  - src/py/tests/unit/db/adapters/spanner/test_queue.py
  - src/py/tests/unit/db/adapters/spanner/test_tools.py
  - src/py/tests/unit/db/adapters/spanner/test_transactions.py
  - src/py/tests/unit/db/adapters/sqlite/test_cursor.py
  - src/py/tests/unit/db/adapters/sqlite/test_driver.py
  - src/py/tests/unit/db/adapters/sqlite/test_queue.py
  - src/py/tests/unit/db/adapters/sybase/test_driver.py
  - src/py/tests/unit/db/dbapi/test_dbapi.py
  - src/py/tests/unit/db/dialer/test_cloudsql_alloydb.py
  - src/py/tests/unit/db/dialer/test_retry.py
  - src/py/tests/unit/db/driver/test_capabilities.py
  - src/py/tests/unit/db/driver/test_sql_queue_base.py
  - src/py/tests/unit/db/test_arrow.py
  - src/py/tests/unit/db/test_rls.py
  - src/py/tests/unit/extensions/sqlalchemy/test_dialects.py
  - src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py
  - src/py/tests/unit/extensions/sqlalchemy/test_types.py
  - src/py/tests/unit/framework/test_channels.py
estimated_loc: 280
plan_revision: 3
plan_commit: f9db7db3
commit: 95be5aa1
last_verified_at: "2026-12-20T00:50:30Z"
last_verified_commit: 95be5aa1
verification_evidence: "ruff check, pytest 738 + 6618 passed across 62 files, collect-only 33 passed"
claimed_by: null
claimed_at: null
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:35:00Z"
    commit: f9db7db3
sources:
  - id: db-doubles
    resource: repo:src/py/tests/unit/db/_doubles.py
    title: "Legacy shared DB doubles imported across 60+ DB and SQLAlchemy tests"
  - id: mysql-conftest
    resource: repo:src/py/tests/unit/db/adapters/mysql/conftest.py
    title: "MySQL adapter conftest importing TLS credential helper from mysql/_doubles.py"
  - id: pg-ports
    resource: repo:src/py/tests/unit/db/adapters/postgres/_doubles/ports.py
    title: "Postgres ports double importing CountingAwaitable from db/_doubles.py"
  - id: sa-dialects
    resource: repo:src/py/tests/unit/extensions/sqlalchemy/test_dialects.py
    title: "SQLAlchemy dialect tests importing oracle, sqlspec, and db doubles"
  - id: channels-test
    resource: repo:src/py/tests/unit/framework/test_channels.py
    title: "Channel tests importing notification/change doubles from db/_doubles.py"
tags:
  - testing
  - database
  - sqlalchemy
  - migration
---

# ch01:t08 — Migrate DB adapter, dialer, channel, and SQLAlchemy callers onto tests._support

## Objective & Scope Boundary

Rewrite all imports of `tests.unit.db._doubles`, `tests.unit.db.adapters.{bigquery,mssql,mysql,oracle,spanner}._doubles`, and `tests.unit.extensions.sqlspec._doubles` across all 62 listed database, channel, and SQLAlchemy files to target `tests._support`, `tests._support.broker`, `tests._support.sql`, and `tests._support.sql_adapters.*`[^db-doubles][^mysql-conftest][^pg-ports][^sa-dialects][^channels-test].

Do not touch `unit/db/adapters/redis_valkey/test_{driver,resp3}.py` (`ch01:t06`), `unit/db/adapters/duckdb/test_gcs_auth.py` (`ch01:t04`), or any file under `unit/extensions/sqlspec/` (`ch01:t09`/`ch01:t10`). Do not delete any legacy `*_doubles.py` file here (`ch01:t11`).

## Bounded Read Manifest

- `src/py/tests/unit/db/adapters/mysql/conftest.py`[^mysql-conftest]
- `src/py/tests/unit/db/adapters/postgres/_doubles/ports.py` (`CountingAwaitable` import block)[^pg-ports]
- Import blocks of all 60 test modules listed in `tests:`[^sa-dialects][^channels-test]

## Contracts & Edge Cases

- **Exact import target routing**:
  - `settle` -> `from tests._support import settle`
  - `RecordingBroker`, `AsyncRecordingBroker`, `RecordingLease`, `RecordingLeaseGrant` -> `from tests._support.broker import ...`
  - `CountingAwaitable`, `CountingClient`, `FakeReader`, `FakeWriter`, `ConformingNotificationSource`, `ConformingAsyncChangeSource`, `NativeBindConnection` -> `from tests._support.sql import ...`
  - Engine simulators (`bigquery`, `mssql`, `mysql`, `oracle`, `spanner`) -> `from tests._support.sql_adapters.<engine> import ...`
- **Integration DB test files**: Update `integration/db/test_{cockroachdb_live,postgres_native_features_live,postgres_queue_live}.py` (`settle` -> `tests._support`) and syntax/collect-check them without invoking Docker containers.
- **No behavioral changes**: Keep test bodies and assertions verbatim; only update import statements and any renamed public symbol references from `sql_adapters.*`.

## Test Matrix

| Group | Target | Observable Assertion |
|---|---|---|
| Core DB & driver suites | `unit/db/{test_arrow,test_rls,dbapi/test_dbapi,dialer/*,driver/*}.py`, `unit/framework/test_channels.py` | Arrow, RLS, PEP 249, CloudSQL/AlloyDB dialer, retry, capability, and channel tests pass |
| Adapter unit suites | `unit/db/adapters/{bigquery,databricks,duckdb,mongodb,mssql,mysql,oracle,postgres,redis_valkey/test_queue,spanner,sqlite,sybase}` | All adapter cursor, driver, pipeline, pool, notify, queue, and change-stream unit tests pass |
| SQLAlchemy & integration collect | `unit/extensions/sqlalchemy/test_{dialects,gcp_dialects,types}.py` + `--collect-only` on 3 `integration/db/` files | Dialect/type tests pass and integration files collect with zero import errors |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/db src/py/tests/unit/extensions/sqlalchemy src/py/tests/unit/framework/test_channels.py src/py/tests/integration/db/test_cockroachdb_live.py src/py/tests/integration/db/test_postgres_native_features_live.py src/py/tests/integration/db/test_postgres_queue_live.py
uv run --no-sync pytest src/py/tests/unit/db/test_arrow.py src/py/tests/unit/db/test_rls.py src/py/tests/unit/db/dialer src/py/tests/unit/db/driver src/py/tests/unit/extensions/sqlalchemy/test_types.py src/py/tests/unit/framework/test_channels.py -n auto -q --tb=short
uv run --no-sync pytest --collect-only src/py/tests/integration/db/test_cockroachdb_live.py src/py/tests/integration/db/test_postgres_native_features_live.py src/py/tests/integration/db/test_postgres_queue_live.py -q
```

## Acceptance Criteria

- [ ] Zero references to `tests.unit.db._doubles`, `tests.unit.db.adapters.*._doubles`, or `tests.unit.extensions.sqlspec._doubles` remain in the 62 files owned by this task.
- [ ] Ruff passes cleanly on all touched files.
- [ ] All migrated unit suites pass and all 3 integration files collect cleanly without Docker.

[^db-doubles]: `src/py/tests/unit/db/_doubles.py`
[^mysql-conftest]: `src/py/tests/unit/db/adapters/mysql/conftest.py`
[^pg-ports]: `src/py/tests/unit/db/adapters/postgres/_doubles/ports.py`
[^sa-dialects]: `src/py/tests/unit/extensions/sqlalchemy/test_dialects.py`
[^channels-test]: `src/py/tests/unit/framework/test_channels.py`
