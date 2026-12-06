---
type: Task
id: "ch03-db2:t27"
chapter_id: ch03-db2
title: "Add adapter barrel, lazy exports, and live Db2 tests"
description: "Create adapters/db2 driver.py and __init__.py with lazy_exports, and live Db2 LUW tests covering TLS CA, LOBs, interrupt, streaming, and pools."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: integration_acceptance
depends_on:
  - "ch03-db2:t25"
  - "ch03-db2:t26"
read_set:
  - "src/py/vertebra/db/adapters/mssql/driver.py:1-11"
  - "src/py/vertebra/db/adapters/mssql/__init__.py:1-56"
  - "src/py/tests/integration/db/test_mssql_native.py:1-70"
files:
  - src/py/vertebra/db/adapters/db2/driver.py
  - src/py/vertebra/db/adapters/db2/__init__.py
tests:
  - src/py/tests/integration/db/test_db2_native.py
estimated_loc: 270
plan_revision: 4
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: mssql-init
    resource: src/py/vertebra/db/adapters/mssql/__init__.py
    title: "Reference lazy_exports adapter package index"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "Parent spec shared requirements and REQ-30 to REQ-34"
tags:
  - db2
  - python
  - integration
---

# Add adapter barrel, lazy exports, and live Db2 tests

## Objective & Scope Boundary

Create `src/py/vertebra/db/adapters/db2/driver.py` and `__init__.py` following the lazy-export convention [^mssql-init], and add `src/py/tests/integration/db/test_db2_native.py` against live Db2 LUW `12.1.5.0` [^root-spec]. The live suite owns TLS custom CA, LOB, and interrupt coverage that the offline replay helpers cannot serve.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/mssql/driver.py:1-11`
- `src/py/vertebra/db/adapters/mssql/__init__.py:1-56`
- `src/py/tests/integration/db/test_mssql_native.py:1-70`

## Contracts & Edge Cases

- `driver.py` exports `AsyncDb2Driver`, `AsyncDb2Pool`, `SyncDb2Driver`, `SyncDb2Pool` (sorted `__all__` per `RUF022`).
- `__init__.py` lazily exports `ArrowCursor`, `AsyncDb2Driver`, `AsyncDb2Pool`, `DB2_DIALECT_TAG`, `Db2Config`, `Db2Core`, `SyncDb2Driver`, `SyncDb2Pool` (sorted `__all__` per `RUF022`); importing it does not import `vertebra._db2`. Follow R5 module ordering with zero `PLC0415` or `BLE001`.
- Tests use `@pytest.mark.driver_engine("db2")` and resolve config from `VERTEBRA_CONFORMANCE_DB2_DSN` or `vtb_db2_config`. Non-`amd64` hosts without the DSN skip with an architecture message.
- TLS tests need `VERTEBRA_DB2_TLS_DSN` and `VERTEBRA_DB2_TLS_CA_PEM` (path); without them they skip with a message naming both variables.
- Temporary tables drop in `finally`, ignoring SQLSTATE `42704`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Prepared SQL | `SELECT`, `INSERT`, `VALUES` with `?` | Exact tuples, dicts, scalar, `rowcount`. |
| Savepoints | insert, savepoint, partial rollback | Rolled-back rows absent. |
| Zero-row Arrow | `WHERE 1 = 0` via `select_to_arrow` | `0` rows, full schema. |
| Stream above `32 MiB` | Recursive CTE of wide text rows | `stream_arrow_batches` completes. |
| Progressive LOB | Multi-chunk `BLOB` and `CLOB` | Reassembled bytes equal input. |
| Interrupt | Long query, `cancel()` from a second thread or task | `QueryCancelledError` or normal completion; when the server sent no interrupt token, `cancel()` raises `NotSupportedError` and the test skips. |
| Cancel after TLS handshake | TLS DSN with `ca_pem`, long query, `cancel()` | Interrupt reconnects over TLS using the staged CA and the query ends with `QueryCancelledError` or completes. |
| TLS custom CA | TLS DSN with matching and wrong `ca_pem` | Matching CA connects; wrong CA fails with `OperationalError`. |
| Pool checkout | Concurrent sync and async pool queries | Values correct; `borrowed_size == 0` after. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/db2/driver.py src/py/vertebra/db/adapters/db2/__init__.py src/py/tests/integration/db/test_db2_native.py
uv run --no-sync python -c "import sys, vertebra.db.adapters.db2 as m; assert 'vertebra._db2' not in sys.modules; assert 'Db2Config' in dir(m)"
uv run --no-sync pytest src/py/tests/integration/db/test_db2_native.py -q --tb=short
```

## Acceptance Criteria

- Importing `vertebra.db.adapters.db2` stays lazy.
- The live suite covers TLS CA, cancel after TLS handshake, LOBs, interrupt, `> 32 MiB` streaming, and pools.

[^mssql-init]: `src/py/vertebra/db/adapters/mssql/__init__.py` — Reference lazy_exports adapter package index.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — Parent spec shared requirements and REQ-30 to REQ-34.
