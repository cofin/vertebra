---
type: Task
id: "ch05-sqlspec:t18"
chapter_id: ch05-sqlspec
title: "Switch ten SQLSpec packages to lazy_exports"
description: "Replace the hand-rolled __getattr__/__dir__ blocks in the root, adapters, and eight engine __init__.py files with vertebra.utils.module_loader.lazy_exports, keeping every exported name."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/utils/module_loader.py::lazy_exports"
  - src/py/vertebra/extensions/sqlspec/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/mysql/__init__.py
  - src/py/vertebra/db/adapters/duckdb/__init__.py
files:
  - src/py/vertebra/extensions/sqlspec/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/mysql/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/__init__.py
tests:
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
estimated_loc: 500
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T23:05:00Z"
last_verified_commit: 234bd468
last_reviewed_commit: 234bd468
verification_evidence: "Dual review remediated at 234bd468: ruff/mypy/pyright 0 errors across 136 files; 1,965 passed in 43.95s; provider/_sync.py and provider/_async.py aligned; review_setup validate exit 0"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T23:05:00Z"
commit: f71234b9
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification, and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md
    title: "Scout audit: SQLSpec Extension"
  - id: module-loader
    resource: src/py/vertebra/utils/module_loader.py
    title: "lazy_exports helper"
  - id: root-init
    resource: src/py/vertebra/extensions/sqlspec/__init__.py
    title: "Root SQLSpec extension exports"
  - id: adapters-init
    resource: src/py/vertebra/extensions/sqlspec/adapters/__init__.py
    title: "Adapter package exports"
tags:
  - sqlspec
  - cleanup
  - exports
  - lazy-imports
---

# Switch ten SQLSpec packages to lazy_exports

## Objective & Scope Boundary

Remove the plumbing part of scout finding 13 [^scout]. This is the decline path of PA-14: names stay at all three levels; only the loader changes. Class: `equivalent`. Requirement: R3.

## Bounded Read Manifest

- `lazy_exports` and one existing caller, `vertebra/db/adapters/duckdb/__init__.py` [^module-loader].
- The ten `__init__.py` files listed in `files`.

## Contracts & Edge Cases

- Each file keeps a literal `__all__` and assigns `__getattr__, __dir__ = lazy_exports(__name__, __all__, _LAZY_ATTRS)`.
- Engine packages keep their `(module, attr)` maps.
- `adapters/__init__.py` maps each name to its engine package instead of repeating module paths.
- The root `__init__.py` maps adapter names to `vertebra.extensions.sqlspec.adapters` with a comprehension over `adapters.__all__` and keeps its own map for root names. Its `__all__` stays literal so Pyright and stubtest see it.
- Delete `ensure_module` imports that only served the old blocks.
- Every name in every `__all__` still resolves; `dir()` still lists them.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Resolution | `getattr(pkg, name)` for every `__all__` name at all ten levels | Resolves to the same object |
| Unknown name | `pkg.missing_name` | `AttributeError` with module name |
| Laziness | Import root package | No engine module imported |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec && uv run --no-sync pyright src/py/vertebra/extensions/sqlspec
uv run --no-sync pytest \
  src/py/tests/unit/extensions/test_drop_in_names_and_generics.py \
  src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py \
  src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py \
  src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py \
  -q --tb=short
```

## Acceptance Criteria

- `git grep -n "def __getattr__" src/py/vertebra/extensions/sqlspec` returns nothing.
- Total lines across the ten files drop.
- The Verification commands pass. Pass counts match the pre-task run, minus tests deleted on purpose.

Provenance: [^root-spec], [^root-init], [^adapters-init].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^module-loader]: `src/py/vertebra/utils/module_loader.py` — lazy_exports helper.
[^root-init]: `src/py/vertebra/extensions/sqlspec/__init__.py` — Root SQLSpec extension exports.
[^adapters-init]: `src/py/vertebra/extensions/sqlspec/adapters/__init__.py` — Adapter package exports.
