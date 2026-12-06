---
type: Task
id: "ch03-data-plane:t16"
chapter_id: ch03-data-plane
title: "Audit and cut the SQLAlchemy extension"
description: "Audit sqlalchemy/types.py, async_adapter.py, alembic/*, and per-engine dialect modules for R1-R5 patterns, and cut what the keep list allows."
worksheet_format: compact
status: stable
state: pending
priority: P3
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/extensions/sqlalchemy/types.py"
  - "src/py/vertebra/extensions/sqlalchemy/async_adapter.py"
  - "src/py/vertebra/extensions/sqlalchemy/alembic/"
  - "src/py/vertebra/extensions/sqlalchemy/dialects/"
files:
  - src/py/vertebra/extensions/sqlalchemy/__init__.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/__init__.py
  - src/py/vertebra/extensions/sqlalchemy/types.py
  - src/py/vertebra/extensions/sqlalchemy/async_adapter.py
  - src/py/vertebra/extensions/sqlalchemy/alembic/hooks.py
  - src/py/vertebra/extensions/sqlalchemy/alembic/impl.py
  - src/py/vertebra/extensions/sqlalchemy/alembic/ops.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/bigquery.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/duckdb.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/mssql.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/mysql.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/oracle.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/postgresql.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/spanner.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/sqlite.py
tests:
  - src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
  - src/py/tests/unit/extensions/test_postgres_compiler_transport.py
estimated_loc: 200
plan_revision: 1
plan_commit: 83450587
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
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md
    title: "Scout audit: Broker, Drivers, Dialers, Cache, and Storage"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements R1-R9 and Owner Approval Register"
  - id: sa-types
    resource: src/py/vertebra/extensions/sqlalchemy/types.py
    title: "SQLAlchemy column types"
tags:
  - sqlalchemy
  - audit
---

# Audit and cut the SQLAlchemy extension

## Objective & Scope Boundary

The scout did not audit these files[^scout]. Read them, cut what R1 to R5 cover, and leave the rest. `dialects/_base.py` belongs to `t06`. `extensions/sqlalchemy/pool.py` belongs to `t01` and `t26`.

## Bounded Read Manifest

- `extensions/sqlalchemy/types.py` (933 lines)[^sa-types], `async_adapter.py`, `alembic/{hooks,impl,ops}.py`, the eight per-engine dialect modules, and the package `__init__.py` files for `sqlalchemy/` and `sqlalchemy/dialects/`.

## Contracts & Edge Cases

Look for these patterns from root R1 to R5[^root-spec]:

- `isinstance`, `hasattr`, 3-argument `getattr`, `callable`, and `inspect.isawaitable` on values our code produces or our stubs declare.
- `except Exception` or `suppress(Exception)` around our own code that is not cleanup, a user-callback boundary, or a fail-closed auth path.
- Verbatim or near-verbatim copies, including sync and async twins with identical non-I/O bodies.
- Symbols with no production caller, proven with `git grep -n -F` plus `__all__`, docs, and dynamic-dispatch checks.
- `Any` or `cast()` on our own types.

The chapter keep list in `spec.md` section 2 limits every cut. Each cut is `equivalent` or `behavior_change`, internal. A public change found here stops the cut; report it as a new register row.

- Keep `dialects/oracle.py::_oracle_returning` and any SQLAlchemy-internal attribute access (keep list).
- Keep SQLAlchemy and Alembic hook signatures exactly; they are third-party callbacks.

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| Dialect and type suites | Listed tests | Pass. |
| Each cut | Commit message | Names the pattern and the class. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py src/py/tests/unit/extensions/test_postgres_compiler_transport.py -q --tb=short
make lint-py
```

## Acceptance Criteria

- Every listed file is read and either changed or recorded as clean in the commit message.
- No new public change lands without a register row.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^sa-types]: `src/py/vertebra/extensions/sqlalchemy/types.py` — SQLAlchemy column types.
