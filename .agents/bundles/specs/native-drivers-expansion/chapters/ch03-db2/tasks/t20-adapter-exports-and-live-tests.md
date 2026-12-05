---
type: Task
id: "ch03-db2:t20"
chapter_id: ch03-db2
title: "Add adapter barrel, lazy package exports, and native live tests"
description: "Create adapters/db2/driver.py and __init__.py with lazy_exports, paired with live IBM Db2 LUW 12.1.5.0 integration tests."
worksheet_format: compact
status: draft
state: pending
priority: P2
verification_strategy: integration_acceptance
depends_on:
  - "ch03-db2:t18"
  - "ch03-db2:t19"
read_set:
  - "src/py/vertebra/db/adapters/mssql/driver.py:1-11"
  - "src/py/vertebra/db/adapters/mssql/__init__.py:1-56"
  - "src/py/tests/integration/db/test_mssql_native.py:1-70"
files:
  - src/py/vertebra/db/adapters/db2/driver.py
  - src/py/vertebra/db/adapters/db2/__init__.py
tests:
  - src/py/tests/integration/db/test_db2_native.py
estimated_loc: 195
plan_revision: 2
plan_commit: 1e737c47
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
updated_at: "2026-12-05T19:45:00Z"
commit: null
sources:
  - id: mssql-init
    resource: src/py/vertebra/db/adapters/mssql/__init__.py
    title: "Reference lazy_exports adapter package index"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "Parent spec REQ-33 and REQ-34"
tags:
  - db2
  - python
  - integration
---

# Add adapter barrel, lazy package exports, and native live tests

## Objective & Scope Boundary

Create `src/py/vertebra/db/adapters/db2/driver.py` and `src/py/vertebra/db/adapters/db2/__init__.py` matching the repository lazy-export convention [^mssql-init], and add `src/py/tests/integration/db/test_db2_native.py` verifying live Db2 LUW `12.1.5.0` features (`@pytest.mark.driver_engine("db2")`) [^root-spec]. Keep `vertebra.db.adapters.db2` importable without `vertebra._db2` installed.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/mssql/driver.py:1-11`
- `src/py/vertebra/db/adapters/mssql/__init__.py:1-56`
- `src/py/tests/integration/db/test_mssql_native.py:1-70`

## Contracts & Edge Cases

- `driver.py` exports `AsyncDb2Driver`, `AsyncDb2Pool`, `SyncDb2Driver`, and `SyncDb2Pool`.
- `__init__.py` uses `lazy_exports(__name__, __all__, _EXPORT_MAP)` plus `__lazy_modules__` and `TYPE_CHECKING` imports for: `DB2_DIALECT_TAG`, `ArrowCursor`, `AsyncDb2Driver`, `AsyncDb2Pool`, `Db2Config`, `Db2Core`, `SyncDb2Driver`, and `SyncDb2Pool`.
- `test_db2_native.py` marks tests with `@pytest.mark.driver_engine("db2")` and resolves `Db2Config` from `VERTEBRA_CONFORMANCE_DB2_DSN` or `vtb_db2_config`.
- On non-`x86_64`/`amd64` hosts without `VERTEBRA_CONFORMANCE_DB2_DSN`, skip with an explicit architecture message (`icr.io/db2_community/db2:12.1.5.0` is `amd64` only).
- Clean up every temporary Db2 table in `finally` blocks (`DROP TABLE IF EXISTS` via Db2 SQL or ignoring SQLSTATE `42704`).

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Prepared SQL & single-call methods | `SELECT`, `INSERT`, `VALUES` with `?` params | Returns exact tuples, dicts, scalar, and `rowcount`. |
| Transaction rollback & savepoints | Insert + `savepoint` + `rollback_to_savepoint` + `rollback` | Rolled-back rows absent after query. |
| Zero-row Arrow IPC schema | `SELECT ... WHERE 1 = 0` via `select_to_arrow` | `ArrowCursor` reports `0` rows with exact column schema. |
| Large Arrow stream (`> 32 MiB`) | Recursive CTE generating `> 32 MiB` logical text rows | Completes via `stream_arrow_batches` without hitting the `32 MiB` cap. |
| Progressive LOB streaming | Insert multi-chunk `BLOB`/`CLOB` and read via `stream_lob` | Reassembled bytes equal inserted payload. |
| DRDA SQL interrupt cancel | Long query cancelled via `cancel()` from second task | Raises `QueryCancelledError` (`sqlstate == "57014"`). |
| Pool checkout isolation | `SyncDb2Pool` and `AsyncDb2Pool` concurrent queries | Returns expected values and resets `borrowed_size == 0`. |

## Verification

Run Ruff on all three files; run live tests on `amd64` with Docker or `VERTEBRA_CONFORMANCE_DB2_DSN` directly (`t18` exports `SYBASE_DIALECT_TAG`):

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/db2/driver.py src/py/vertebra/db/adapters/db2/__init__.py src/py/tests/integration/db/test_db2_native.py
uv run --no-sync pytest src/py/tests/integration/db/test_db2_native.py -q --tb=short
```

## Acceptance Criteria

- Importing `vertebra.db.adapters.db2` does not eagerly import `vertebra._db2`.
- All public adapter classes resolve cleanly via `dir()` and `__getattr__`.
- `test_db2_native.py` covers prepared SQL, transactions, zero-row Arrow schema, `> 32 MiB` streaming, progressive LOBs, interrupt cancel, and pooling.

[^mssql-init]: `src/py/vertebra/db/adapters/mssql/__init__.py` — Reference `lazy_exports` package layout.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-33 and REQ-34 requirements.
