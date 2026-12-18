---
type: Task
id: "ch04:t13"
chapter_id: ch04-sqlalchemy-dialects
title: "Register all 48 dialect variants and lazy exports (#408, #410, #412)"
description: "Add Sync/Async DB2, Sybase, and Databricks dialects to dialects/__init__.py and sqlalchemy/__init__.py, expanding ALL_DIALECT_SCHEMES to 48 variants, and update test_exports.py."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch04:t07"
  - "ch04:t09"
  - "ch04:t11"
  - "ch04:t12"
read_set:
  - "src/py/vertebra/extensions/sqlalchemy/dialects/__init__.py:1-247"
  - "src/py/vertebra/extensions/sqlalchemy/__init__.py:24-178"
  - "src/py/tests/unit/extensions/alchemy/test_exports.py:137-155"
  - "src/py/tests/unit/extensions/alchemy/test_exports.py:200-208"
files:
  - src/py/vertebra/extensions/sqlalchemy/dialects/__init__.py
  - src/py/vertebra/extensions/sqlalchemy/__init__.py
tests:
  - src/py/tests/unit/extensions/alchemy/test_exports.py
estimated_loc: 110
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ca1af8b78
sources:
  - id: sa-dialects-init
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/dialects/__init__.py::register_sqlalchemy_dialects"
    title: "SQLAlchemy +vtb and +vertebra dialect registry"
  - id: sa-init
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/__init__.py"
    title: "SQLAlchemy extension lazy exports"
  - id: alchemy-exports-test
    resource: "repo:src/py/tests/unit/extensions/alchemy/test_exports.py::test_canonical_extension_exports"
    title: "Extension export surface and dialect count checks"
tags:
  - sqlalchemy
  - registry
  - exports
completed_at: 2026-12-17T20:53:15Z
blocked_reason: null
---

## Objective & Scope Boundary

Register the 12 new SQLAlchemy dialect variants for IBM Db2, SAP ASE / Sybase, and Databricks across `src/py/vertebra/extensions/sqlalchemy/dialects/__init__.py` [^sa-dialects-init] and `src/py/vertebra/extensions/sqlalchemy/__init__.py` [^sa-init], expanding `ALL_DIALECT_SCHEMES` and `DIALECT_DESCRIPTORS` from `36` to `48`, and update `test_exports.py` [^alchemy-exports-test].

Scope boundaries:
- Do not modify `pyproject.toml`, `test_extension_wheels.py`, or `test_dialects.py` here (owned by `ch04:t15` and `ch04:t16`).
- Omit `from __future__ import annotations` and inline `#` comments.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlalchemy/dialects/__init__.py:1-247` — `ALL_DIALECT_SCHEMES`, `_LAZY_EXPORTS`, `_DIALECT_REGISTRATIONS`, `register_sqlalchemy_dialects` [^sa-dialects-init]
- `src/py/vertebra/extensions/sqlalchemy/__init__.py:24-178` — `TYPE_CHECKING`, `__all__`, `_EXPORT_MAP` [^sa-init]
- `src/py/tests/unit/extensions/alchemy/test_exports.py:137-155`, `200-208` — dialect exports and `len(ALL_DIALECT_SCHEMES)` assertion [^alchemy-exports-test]

## Contracts & Edge Cases

- In `src/py/vertebra/extensions/sqlalchemy/dialects/__init__.py`:
  - Add `TYPE_CHECKING` imports, `__all__` entries, and `_LAZY_EXPORTS` entries for `AsyncDB2Dialect`, `SyncDB2Dialect`, `AsyncSybaseDialect`, `SyncSybaseDialect`, `AsyncDatabricksDialect`, and `SyncDatabricksDialect`.
  - Add the 12 new schemes (`db2+vertebra`, `db2+vtb`, `db2+vertebra_async`, `db2+vtb_async`, `sybase+vertebra`, `sybase+vtb`, `sybase+vertebra_async`, `sybase+vtb_async`, `databricks+vertebra`, `databricks+vtb`, `databricks+vertebra_async`, `databricks+vtb_async`) to `ALL_DIALECT_SCHEMES` and `_DIALECT_REGISTRATIONS`.
  - Update `register_sqlalchemy_dialects()` docstring to reference `48` dialect variants.
- In `src/py/vertebra/extensions/sqlalchemy/__init__.py`:
  - Export all 6 new dialect classes in `TYPE_CHECKING`, `__all__`, and `_EXPORT_MAP`.

## Test Matrix

- Update `src/py/tests/unit/extensions/alchemy/test_exports.py` to assert `len(ALL_DIALECT_SCHEMES) == 48`, verify lazy imports of `SyncDB2Dialect`, `AsyncDB2Dialect`, `SyncSybaseDialect`, `AsyncSybaseDialect`, `SyncDatabricksDialect`, `AsyncDatabricksDialect`, and verify `normalize_alchemy_url` for `db2://`, `db2s://` (preserving `tls=true` when no `tls`/`ssl`/`security` query param is given), `sybase://`, `sybases://` (preserving `tls_mode=verify-full` when no `tls_mode`/`sslmode` query param is given), and `databricks://`.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/extensions/sqlalchemy/dialects/__init__.py src/py/vertebra/extensions/sqlalchemy/__init__.py src/py/tests/unit/extensions/alchemy/test_exports.py`
- `uv run --no-sync mypy src/py/vertebra/extensions/sqlalchemy/dialects/__init__.py src/py/vertebra/extensions/sqlalchemy/__init__.py src/py/tests/unit/extensions/alchemy/test_exports.py`
- `uv run --no-sync pytest src/py/tests/unit/extensions/alchemy/test_exports.py -q --tb=short`

## Acceptance Criteria

- `ALL_DIALECT_SCHEMES` and `DIALECT_DESCRIPTORS` expose all `48` dialect variants lazily and register them with `sqlalchemy.dialects.registry`.
- `ruff`, `mypy`, and `test_exports.py` pass.
