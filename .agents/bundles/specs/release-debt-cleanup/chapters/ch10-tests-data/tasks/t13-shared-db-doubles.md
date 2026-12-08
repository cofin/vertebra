---
type: Task
id: "ch10-tests-data:t13"
chapter_id: ch10-tests-data
title: "Hoist shared db doubles into one module"
description: "Create tests/unit/db/_doubles.py with the broker, lease, awaitable, reader, and conformer doubles plus the settle helper."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t01"
  - "ch10-tests-data:t09"
  - "ch10-tests-data:t11"
read_set:
  - src/py/tests/unit/db/_doubles.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_postgres_native_adapters.py
  - src/py/tests/unit/db/test_redis_valkey_resp3.py
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_postgres_native_pools.py
  - src/py/tests/unit/db/test_cloud_dialers.py
  - src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py
  - src/py/tests/unit/db/test_duckdb_driver.py
  - src/py/tests/unit/db/test_sqlite_driver.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/db/_doubles.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_postgres_native_adapters.py
  - src/py/tests/unit/db/test_redis_valkey_resp3.py
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_postgres_native_pools.py
  - src/py/tests/unit/db/test_cloud_dialers.py
  - src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py
  - src/py/tests/unit/db/test_duckdb_driver.py
  - src/py/tests/unit/db/test_sqlite_driver.py
  - src/py/tests/unit/db/test_db_capabilities_and_purity_gates.py
tests:
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_postgres_native_adapters.py
  - src/py/tests/unit/db/test_redis_valkey_resp3.py
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_postgres_native_pools.py
  - src/py/tests/unit/db/test_cloud_dialers.py
  - src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py
  - src/py/tests/unit/db/test_duckdb_driver.py
  - src/py/tests/unit/db/test_sqlite_driver.py
  - src/py/tests/unit/db/test_db_capabilities_and_purity_gates.py
estimated_loc: 400
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T06:55:00Z"
last_verified_commit: 42dc1fc9
last_reviewed_commit: bc69d87d
verification_evidence: "Shared db/_doubles.py and settle helper extracted; 1883 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T07:17:00Z"
commit: 42dc1fc9
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root cleanup spec, R1-R9 and Owner Approval Register"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
    title: "Chapter rules, keep list, and target layout"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md
    title: "Scout audit of database and extension tests"
tags:
  - tests
  - database
  - doubles
---

# Hoist shared db doubles into one module

## Objective & Scope Boundary

Replace repeated test doubles with one definition each in `src/py/tests/unit/db/_doubles.py`. Add the `settle` helper that later twin tasks use. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/db/_doubles.py`
- `src/py/tests/unit/db/test_db_unified_driver_contracts.py`
- `src/py/tests/unit/db/test_mssql_driver.py`
- `src/py/tests/unit/db/test_mysql_driver.py`
- `src/py/tests/unit/db/test_postgres_native_adapters.py`
- `src/py/tests/unit/db/test_redis_valkey_resp3.py`
- `src/py/tests/unit/db/test_oracle_adapter.py`
- `src/py/tests/unit/db/test_postgres_native_pools.py`
- `src/py/tests/unit/db/test_cloud_dialers.py`
- `src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py`
- `src/py/tests/unit/db/test_duckdb_driver.py`
- `src/py/tests/unit/db/test_sqlite_driver.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- Move one copy each of `_RecordingBroker`, `_AsyncRecordingBroker`, `_RecordingLease`, `_RecordingLeaseGrant`, `_CountingAwaitable`, `_CountingClient`, `_FakeReader`, and `_FakeWriter` into `_doubles.py` without the leading underscore. Delete the other copies.
- Move `_ConformingAsyncChangeSource` and `_ConformingNotificationSource` from `test_db_capabilities_and_purity_gates.py` into `_doubles.py`; `test_db_drivers_channels_and_dialers.py` stops importing from a test module.
- Add `async def settle[T](mode: Literal["sync", "async"], value: T | Awaitable[T]) -> T` that awaits only when `mode == "async"`. It branches on `mode`, never on `inspect.isawaitable`.
- Where copies differ, keep the superset behavior only if every caller passes; otherwise keep the variant local and name it for its difference.
- `_doubles.py` carries a module docstring, `__all__`, and Google-style class docstrings.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Single definition | `grep -hoE '^class _?RecordingBroker' -r src/py/tests/unit/db` | One hit, in `_doubles.py`. |
| No test-module imports | `git grep -n 'from tests.unit.db.test_' src/py/tests/unit/db` | No hits. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_db_unified_driver_contracts.py src/py/tests/unit/db/test_mssql_driver.py src/py/tests/unit/db/test_mysql_driver.py src/py/tests/unit/db/test_postgres_native_adapters.py src/py/tests/unit/db/test_redis_valkey_resp3.py src/py/tests/unit/db/test_oracle_adapter.py -q --tb=short -n auto
uv run --no-sync pytest src/py/tests/unit/db/test_postgres_native_pools.py src/py/tests/unit/db/test_cloud_dialers.py src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py src/py/tests/unit/db/test_duckdb_driver.py src/py/tests/unit/db/test_sqlite_driver.py src/py/tests/unit/db/test_db_capabilities_and_purity_gates.py -q --tb=short -n auto
```

## Acceptance Criteria

- Each listed double has one definition.
- `settle` exists and is typed with PEP 695 generics.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
