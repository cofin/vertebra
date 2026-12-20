---
type: Task
id: "ch01:t07"
chapter_id: ch01-fixtures-and-test-doubles
title: "Build protocol-verified tests/_support/sql.py and sql_adapters modules"
description: "Unify shared SQL, DB, and SQLSpec doubles plus reusable SQLSpec base fakes into src/py/tests/_support/sql.py and migrate the 5 vendor wire/client simulators into src/py/tests/_support/sql_adapters/, verified by test_support_sql_contracts.py."
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch01:t01"
read_set:
  - src/py/tests/unit/db/_doubles.py
  - src/py/tests/unit/extensions/sqlspec/_doubles.py
  - src/py/tests/unit/extensions/sqlspec/adapters/_doubles.py
  - src/py/tests/unit/db/adapters/bigquery/_doubles.py
  - src/py/tests/unit/db/adapters/mssql/_doubles.py
  - src/py/tests/unit/db/adapters/mysql/_doubles.py
  - src/py/tests/unit/db/adapters/oracle/_doubles.py
  - src/py/tests/unit/db/adapters/spanner/_doubles.py
  - src/py/vertebra/db/driver/capabilities.py
files:
  - src/py/tests/_support/sql.py
  - src/py/tests/_support/sql_adapters/__init__.py
  - src/py/tests/_support/sql_adapters/bigquery.py
  - src/py/tests/_support/sql_adapters/mssql.py
  - src/py/tests/_support/sql_adapters/mysql.py
  - src/py/tests/_support/sql_adapters/oracle.py
  - src/py/tests/_support/sql_adapters/spanner.py
tests:
  - src/py/tests/unit/test_support_sql_contracts.py
estimated_loc: 2800
plan_revision: 3
plan_commit: f9db7db3
commit: 9768fa9a
last_verified_at: "2026-12-20T00:43:30Z"
last_verified_commit: 9768fa9a
verification_evidence: "ruff check, mypy 8 files clean, pytest test_support_sql_contracts.py 7 passed"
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
    title: "Shared DB awaitable, client, dialer stream, and notification doubles"
  - id: sqlspec-doubles
    resource: repo:src/py/tests/unit/extensions/sqlspec/_doubles.py
    title: "Core SQLSpec cursor, pool, stream, and driver doubles (995 LOC)"
  - id: sqlspec-adapter-doubles
    resource: repo:src/py/tests/unit/extensions/sqlspec/adapters/_doubles.py
    title: "SQLSpec adapter recording connections and BigQuery/Spanner simulators (891 LOC)"
  - id: bq-doubles
    resource: repo:src/py/tests/unit/db/adapters/bigquery/_doubles.py
    title: "BigQuery REST server and tool client doubles (583 LOC)"
  - id: mssql-doubles
    resource: repo:src/py/tests/unit/db/adapters/mssql/_doubles.py
    title: "Loopback TDS wire builder and server doubles (502 LOC)"
  - id: mysql-doubles
    resource: repo:src/py/tests/unit/db/adapters/mysql/_doubles.py
    title: "Loopback MySQL TLS wire server and credentials helpers (225 LOC)"
  - id: oracle-doubles
    resource: repo:src/py/tests/unit/db/adapters/oracle/_doubles.py
    title: "Oracle cursor, pool, driver, notify, and wallet doubles (1,879 LOC)"
  - id: spanner-doubles
    resource: repo:src/py/tests/unit/db/adapters/spanner/_doubles.py
    title: "Spanner fake sync/async clients and wire server doubles (1,501 LOC)"
tags:
  - testing
  - sqlspec
  - database
  - test-doubles
---

# ch01:t07 — Build protocol-verified tests/_support/sql.py and sql_adapters modules

## Objective & Scope Boundary

Create `src/py/tests/_support/sql.py` unifying shared SQL, DB, and SQLSpec doubles from `unit/db/_doubles.py`[^db-doubles], `unit/extensions/sqlspec/_doubles.py`[^sqlspec-doubles], and `unit/extensions/sqlspec/adapters/_doubles.py`[^sqlspec-adapter-doubles], plus configurable base doubles targeting the 119+ duplicated inline SQLSpec fake classes. Create `src/py/tests/_support/sql_adapters/{__init__,bigquery,mssql,mysql,oracle,spanner}.py` migrating the 5 vendor wire/client simulators[^bq-doubles][^mssql-doubles][^mysql-doubles][^oracle-doubles][^spanner-doubles]. Add `src/py/tests/unit/test_support_sql_contracts.py` verifying protocol conformance across all created doubles.

Do not delete the 8 legacy SQL `*_doubles.py` files or edit existing caller test suites here; deletion happens in `ch01:t11` after parallel migration tasks `ch01:t08`, `ch01:t09`, and `ch01:t10` complete.

## Bounded Read Manifest

- `src/py/tests/unit/db/_doubles.py` (SQL awaitable, client, dialer stream, and notification doubles)[^db-doubles]
- `src/py/tests/unit/extensions/sqlspec/_doubles.py` and `src/py/tests/unit/extensions/sqlspec/adapters/_doubles.py`[^sqlspec-doubles][^sqlspec-adapter-doubles]
- `src/py/tests/unit/db/adapters/{bigquery,mssql,mysql,oracle,spanner}/_doubles.py`[^bq-doubles][^mssql-doubles][^mysql-doubles][^oracle-doubles][^spanner-doubles]
- `src/py/vertebra/db/driver/capabilities.py` (`AsyncNotificationSource`, `AsyncChangeSource`)

## Contracts & Edge Cases

- **Deduplicate shared cursor/driver mechanics**: Share one `is_row_returning_sql` predicate and shared PEP 249 buffer helpers across `RecordingSyncCursor`/`RecordingAsyncCursor`, `DelegatingSyncCursor`/`DelegatingAsyncCursor`, and `SimulatedSyncCursor`/`SimulatedAsyncCursor`[^sqlspec-doubles][^sqlspec-adapter-doubles]. Unify `RecordingSyncNativeDriver`/`RecordingSyncConn` and `RecordingAsyncNativeDriver`/`RecordingAsyncConn` over common recording mixins so both `SyncDatabaseDriver`/`AsyncDatabaseDriver` inheritance and `tx_events`/`scripts`/`scalar`/`select`/`select_one` APIs are preserved.
- **Configurable SQLSpec base doubles**: Provide all shared bases listed in `spec.md` (`TxRecordingSyncNative`/`TxRecordingAsyncNative`, `ResettableSyncNative`/`ResettableAsyncNative`, `RollbackOnlySyncConn`/`RollbackOnlyAsyncConn`, `ExecuteOnlySyncConn`/`ExecuteOnlyAsyncConn`, `FailingRollbackSyncConn`/`FailingRollbackAsyncConn`, `SavepointSyncConn`/`SavepointAsyncConn`, `ScriptedResult`/`ScriptedSyncDriver`/`ScriptedAsyncDriver`/`ScriptedSyncConfig`/`ScriptedAsyncConfig`, `RecordingSession`/`RecordingConfigMixin`/`RecordingSyncConfig`/`RecordingAsyncConfig`, `FailingSyncSession`/`FailingAsyncSession`/`FailingSyncConfig`/`FailingAsyncConfig`, `LifecycleSyncPoolConfig`/`LifecycleAsyncPoolConfig`, `NoTransactionSyncConfig`/`NoPoolAsyncTestConfig`, `FakeDataDictionaryDriver`, `ToggleRollbackSyncDriver`/`ToggleRollbackAsyncDriver`).
- **Vendor adapter simulators**: Move `bigquery`, `mssql`, `mysql`, `oracle`, and `spanner` simulators into `src/py/tests/_support/sql_adapters/<engine>.py`[^bq-doubles][^mssql-doubles][^mysql-doubles][^oracle-doubles][^spanner-doubles] with clean public symbol names and re-export cross-suite classes (`MockBigQueryRestServer`, `FakeSpannerClient`, `ClosableFakeSpannerClient`, `FakeAsyncSpannerClient`, `StoreFakeSpannerClient`) from `tests._support.sql`.
- **Spanner internal dependency**: Update `StoreFakeSpannerClient` in `sql.py` to import `ClosableFakeSpannerClient` and `FakeSpannerClient` from `tests._support.sql_adapters.spanner`, never from `tests.unit.db.adapters.spanner._doubles`[^sqlspec-adapter-doubles].

## Test Matrix

| Check | File | Observable Assertion |
|---|---|---|
| Driver and capability protocol conformance | `src/py/tests/unit/test_support_sql_contracts.py` | `RecordingSyncNativeDriver`, `RecordingAsyncNativeDriver`, `RecordingSyncConn`, `RecordingAsyncConn`, `ConformingNotificationSource`, and `ConformingAsyncChangeSource` pass `assert_conforms_protocol` against public `SyncDatabaseDriver`/`AsyncDatabaseDriver`/`AsyncNotificationSource`/`AsyncChangeSource` interfaces |
| Cursor, pool, and stream contracts | `src/py/tests/unit/test_support_sql_contracts.py` | `Recording*Cursor`, `Counting*Cursor`, `Delegating*Cursor`, `Fake*Pool`, `NativeBindConnection`, and `TrackingStream` execute, drain, count, and record lifecycle events accurately |
| Shared SQLSpec base double behavior | `src/py/tests/unit/test_support_sql_contracts.py` | `FailingRollback*Conn`, `Scripted*Driver`, `Recording*Config`, `Savepoint*Conn`, and `InMemoryBigQueryEngine` exercise both happy and error-injection paths |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/_support/sql.py src/py/tests/_support/sql_adapters src/py/tests/unit/test_support_sql_contracts.py
uv run --no-sync pytest src/py/tests/unit/test_support_sql_contracts.py -q --tb=short
```

## Acceptance Criteria

- [ ] `src/py/tests/_support/sql.py` and `src/py/tests/_support/sql_adapters/{__init__,bigquery,mssql,mysql,oracle,spanner}.py` exist with zero imports from legacy `*_doubles.py` paths.
- [ ] `src/py/tests/unit/test_support_sql_contracts.py` verifies protocol conformance and happy/error behavior for every unified SQL/SQLSpec double.
- [ ] Ruff and `pytest src/py/tests/unit/test_support_sql_contracts.py` pass cleanly.

[^db-doubles]: `src/py/tests/unit/db/_doubles.py`
[^sqlspec-doubles]: `src/py/tests/unit/extensions/sqlspec/_doubles.py`
[^sqlspec-adapter-doubles]: `src/py/tests/unit/extensions/sqlspec/adapters/_doubles.py`
[^bq-doubles]: `src/py/tests/unit/db/adapters/bigquery/_doubles.py`
[^mssql-doubles]: `src/py/tests/unit/db/adapters/mssql/_doubles.py`
[^mysql-doubles]: `src/py/tests/unit/db/adapters/mysql/_doubles.py`
[^oracle-doubles]: `src/py/tests/unit/db/adapters/oracle/_doubles.py`
[^spanner-doubles]: `src/py/tests/unit/db/adapters/spanner/_doubles.py`
