---
type: Task
id: "ch04:t04"
chapter_id: ch04-contracts-monoliths-and-coverage
title: "Split Oracle driver, SQLAlchemy dialects, cloud-auth, and DB-API monoliths"
description: "Split Oracle driver, cloud-auth, and PEP 249 DB-API monoliths into domain modules and unify SQLAlchemy dialect compilation matrices and GCP doubles."
status: stable
state: completed
priority: high
verification_strategy: characterization
worksheet_format: compact
depends_on: []
read_set:
  - src/py/tests/unit/db/adapters/oracle/test_driver.py
  - src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py
  - src/py/tests/unit/extensions/sqlalchemy/test_dialects.py
  - src/py/tests/unit/db/driver/test_cloud_auth.py
  - src/py/tests/unit/db/dbapi/test_dbapi.py
  - src/py/tests/_support/sql.py
files:
  - src/py/tests/unit/db/adapters/oracle/test_driver.py
  - src/py/tests/unit/db/adapters/oracle/test_driver_core.py
  - src/py/tests/unit/db/adapters/oracle/test_driver_leases_and_pool.py
  - src/py/tests/unit/db/adapters/oracle/test_driver_sessionless_and_context.py
  - src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py
  - src/py/tests/unit/extensions/sqlalchemy/test_dialects.py
  - src/py/tests/unit/extensions/sqlalchemy/test_dialect_compilation_matrix.py
  - src/py/tests/unit/db/driver/test_cloud_auth.py
  - src/py/tests/unit/db/driver/test_cloud_auth_gcp.py
  - src/py/tests/unit/db/driver/test_cloud_auth_aws_azure.py
  - src/py/tests/unit/db/driver/test_cloud_auth_token_cache.py
  - src/py/tests/unit/db/dbapi/test_dbapi.py
  - src/py/tests/unit/db/dbapi/test_dbapi_connection_cursor.py
  - src/py/tests/unit/db/dbapi/test_dbapi_types_and_errors.py
tests:
  - src/py/tests/unit/db/adapters/oracle/test_driver_core.py
  - src/py/tests/unit/db/adapters/oracle/test_driver_leases_and_pool.py
  - src/py/tests/unit/db/adapters/oracle/test_driver_sessionless_and_context.py
  - src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py
  - src/py/tests/unit/extensions/sqlalchemy/test_dialects.py
  - src/py/tests/unit/extensions/sqlalchemy/test_dialect_compilation_matrix.py
  - src/py/tests/unit/db/driver/test_cloud_auth_gcp.py
  - src/py/tests/unit/db/driver/test_cloud_auth_aws_azure.py
  - src/py/tests/unit/db/driver/test_cloud_auth_token_cache.py
  - src/py/tests/unit/db/dbapi/test_dbapi_connection_cursor.py
  - src/py/tests/unit/db/dbapi/test_dbapi_types_and_errors.py
estimated_loc: 1500
plan_revision: 3
plan_commit: f9db7db3
commit: 5ed348c9
last_verified_at: "2026-12-20T01:54:00Z"
last_verified_commit: 5ed348c9
verification_evidence: "ruff check, mypy 34 files clean, pytest -n auto 1850 passed (+16 GCP auth tests)"
claimed_by: null
claimed_at: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:35:00Z"
    commit: f9db7db3
sources:
  - id: ch04-spec
    resource: ../spec.md
    title: "Chapter 04 specification"
  - id: test-audit
    resource: ../../../research/polyglot-test-suite-overhaul_20261219.md
    title: "Polyglot test suite overhaul primary-source audit"
  - id: monolith-oracle
    resource: repo:src/py/tests/unit/db/adapters/oracle/test_driver.py
    title: "Oracle driver unit test monolith"
tags:
  - pytest
  - monolith-split
  - sqlalchemy
  - dbapi
---

# ch04:t04 — Split Oracle driver, SQLAlchemy dialects, cloud-auth, and DB-API monoliths

## Objective & Scope Boundary

Split four database and ORM monoliths (`C4-R4`) into focused, parameterized modules[^ch04-spec][^test-audit]:

1. Replace `oracle/test_driver.py` (`3,120 LOC`, 61 tests) with `test_driver_core.py` (client lifecycle, Arrow/SHM, TNS/wallet, 26ai vector/OSON/embedding pushdown), `test_driver_leases_and_pool.py` (pool acquire/release, DRCP, single-call/pinned routes, broker autocommit/cancel/fatal-discard, session callbacks), and `test_driver_sessionless_and_context.py` (session context, tenant scope/predicate, SQLSpec compile stack, sessionless priority/suspend_on_success)[^monolith-oracle].
2. Unify `_ProtocolFakeGCP*` doubles (built on `ch01`'s `tests/_support/sql.py`) and extract parameterized SQL-compilation matrices into `test_dialect_compilation_matrix.py`, slimming `test_gcp_dialects.py` and `test_dialects.py` (`5,334 LOC` combined)[^test-audit].
3. Replace `db/driver/test_cloud_auth.py` (`2,628 LOC`) with `test_cloud_auth_gcp.py`, `test_cloud_auth_aws_azure.py`, and `test_cloud_auth_token_cache.py`[^test-audit].
4. Replace `db/dbapi/test_dbapi.py` (`2,625 LOC`) with parameterized PEP 249 compliance modules `test_dbapi_connection_cursor.py` and `test_dbapi_types_and_errors.py`[^test-audit].

Do not edit SQLSpec adapter tests (`ch04:t02`), Postgres Arrow tests (`ch04:t08`), or tiny files outside these four directories (`ch04:t05`).

## Bounded Read Manifest

- `src/py/tests/unit/db/adapters/oracle/test_driver.py` — Source Oracle monolith[^monolith-oracle].
- `src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py` and `test_dialects.py` — Source SQLAlchemy dialect suites[^test-audit].
- `src/py/tests/unit/db/driver/test_cloud_auth.py` — Source multi-cloud auth monolith[^test-audit].
- `src/py/tests/unit/db/dbapi/test_dbapi.py` — Source PEP 249 DB-API monolith[^test-audit].
- `src/py/tests/_support/sql.py` — Shared protocol-verified SQL doubles from `ch01`.

## Contracts & Edge Cases

- Preserve every `pytest.importorskip` guard for optional drivers (`vertebra.db.adapters.oracle._native`, `sqlalchemy`, GCP extensions) so slim installs skip cleanly without import errors.
- Replace inline `_ProtocolFakeGCP*` duplicate classes with unified protocol-checked helpers from `tests/_support/sql.py` (or a compact local subclass only for SQLAlchemy-specific dialect hooks).
- Ensure cloud-auth tests never mutate process-wide `os.environ` directly; use `monkeypatch.setenv`/`delenv` for xdist safety established in `ch02`.
- Keep PEP 249 compliance checks parameterized across supported sync/async DB-API wrappers, preserving cursor description, `rowcount`, `executemany`, parameter styles, and exception hierarchy checks.

## Test Matrix

| Subsystem | Split / Refactored Modules | Preserved Edge Cases |
|---|---|---|
| Oracle driver | `test_driver_core.py`, `test_driver_leases_and_pool.py`, `test_driver_sessionless_and_context.py` | Arrow/SHM escalation, DRCP tag matching, pooled lease rollback/eviction/fatal-discard, malicious context package rejection, sessionless suspend_on_success |
| SQLAlchemy dialects | `test_dialect_compilation_matrix.py`, slimmed `test_dialects.py` + `test_gcp_dialects.py` | Identifier quoting, DDL/type compilation, bind-param styles, BigQuery/Spanner dialect quirks |
| Cloud auth | `test_cloud_auth_gcp.py`, `test_cloud_auth_aws_azure.py`, `test_cloud_auth_token_cache.py` | Token refresh expiry, ambient ADC disabled, IAM signing failures |
| PEP 249 DB-API | `test_dbapi_connection_cursor.py`, `test_dbapi_types_and_errors.py` | Closed-cursor rejection, type constructors, DB-API exception subclassing |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/db/adapters/oracle src/py/tests/unit/extensions/sqlalchemy src/py/tests/unit/db/driver src/py/tests/unit/db/dbapi \
  && uv run --no-sync mypy src/py/tests/unit/db/adapters/oracle src/py/tests/unit/extensions/sqlalchemy src/py/tests/unit/db/driver src/py/tests/unit/db/dbapi \
  && uv run --no-sync pytest src/py/tests/unit/db/adapters/oracle src/py/tests/unit/extensions/sqlalchemy src/py/tests/unit/db/driver src/py/tests/unit/db/dbapi -n auto -q --tb=short
```

## Acceptance Criteria

- `oracle/test_driver.py`, `db/driver/test_cloud_auth.py`, and `db/dbapi/test_dbapi.py` are deleted and replaced by focused modules under `1,500 LOC` each.
- SQLAlchemy dialect compilation matrices eliminate duplicated per-dialect boilerplate while preserving all dialect assertions.
- All four directory suites pass under `pytest -n auto` with zero lost test cases or `os.environ` leaks.

[^ch04-spec]: `../spec.md`
[^test-audit]: `../../../research/polyglot-test-suite-overhaul_20261219.md`
[^monolith-oracle]: `src/py/tests/unit/db/adapters/oracle/test_driver.py`
