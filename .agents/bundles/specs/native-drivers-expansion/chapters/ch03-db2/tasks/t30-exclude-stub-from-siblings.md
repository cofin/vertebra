---
type: Task
id: "ch03-db2:t30"
chapter_id: ch03-db2
title: "Exclude _db2.pyi from sibling wheels and update packaging tests"
description: "Insert **/py/vertebra/_db2.pyi into all 14 sibling maturin exclude lists and update test_extension_wheels.py and test_optional_driver_wheels.py in the same change."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch03-db2:t29"
read_set:
  - "src/rs/vertebra-oracle/pyproject.toml:37-60"
  - "src/py/tests/unit/build/packaging/test_extension_wheels.py::test_optional_extension_pyproject_isolation_and_bundler_extra"
  - "src/py/tests/unit/db/test_optional_driver_wheels.py::SIBLING_WHEEL_MANIFESTS"
  - "src/py/tests/unit/db/test_optional_driver_wheels.py::test_optional_wheel_pyproject_isolation_and_exclusions"
files:
  - src/rs/vertebra-bigquery/pyproject.toml
  - src/rs/vertebra-bundler/pyproject.toml
  - src/rs/vertebra-databricks/pyproject.toml
  - src/rs/vertebra-duckdb/pyproject.toml
  - src/rs/vertebra-mongodb/pyproject.toml
  - src/rs/vertebra-mssql/pyproject.toml
  - src/rs/vertebra-mysql/pyproject.toml
  - src/rs/vertebra-oracle/pyproject.toml
  - src/rs/vertebra-postgres/pyproject.toml
  - src/rs/vertebra-redis/pyproject.toml
  - src/rs/vertebra-spanner/pyproject.toml
  - src/rs/vertebra-sqlite/pyproject.toml
  - src/rs/vertebra-storage/pyproject.toml
  - src/rs/vertebra-valkey/pyproject.toml
tests:
  - src/py/tests/unit/build/packaging/test_extension_wheels.py
  - src/py/tests/unit/db/test_optional_driver_wheels.py
estimated_loc: 40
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
  - id: cleanup-packaging
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch11-tests-core/tasks/t17-split-packaging-tests.md
    title: "Post-cleanup packaging test location for test_extension_wheels.py"
  - id: optional-wheels-test
    resource: src/py/tests/unit/db/test_optional_driver_wheels.py
    title: "Sibling wheel manifest isolation tests"
tags:
  - db2
  - packaging
  - wheels
---

# Exclude `_db2.pyi` from sibling wheels and update packaging tests

## Objective & Scope Boundary

Add `"**/py/vertebra/_db2.pyi"` to `[tool.maturin].exclude` in every sibling companion manifest and update both packaging tests (`test_extension_wheels.py` and `test_optional_driver_wheels.py`) in the same change [^cleanup-packaging] [^optional-wheels-test]. `test_optional_extension_pyproject_isolation_and_bundler_extra` compares each manifest against one shared `other_stubs` list, so a partial rollout fails the suite. This task therefore touches 14 one-line manifest edits at once instead of splitting into batches.

## Bounded Read Manifest

- `src/rs/vertebra-oracle/pyproject.toml:37-60` (representative exclude block)
- `src/py/tests/unit/build/packaging/test_extension_wheels.py::test_optional_extension_pyproject_isolation_and_bundler_extra`
- `test_optional_driver_wheels.py::SIBLING_WHEEL_MANIFESTS` and `::test_optional_wheel_pyproject_isolation_and_exclusions`

Manifests:

- `src/rs/vertebra-bigquery/pyproject.toml`
- `src/rs/vertebra-bundler/pyproject.toml`
- `src/rs/vertebra-databricks/pyproject.toml`
- `src/rs/vertebra-duckdb/pyproject.toml`
- `src/rs/vertebra-mongodb/pyproject.toml`
- `src/rs/vertebra-mssql/pyproject.toml`
- `src/rs/vertebra-mysql/pyproject.toml`
- `src/rs/vertebra-oracle/pyproject.toml`
- `src/rs/vertebra-postgres/pyproject.toml`
- `src/rs/vertebra-redis/pyproject.toml`
- `src/rs/vertebra-spanner/pyproject.toml`
- `src/rs/vertebra-sqlite/pyproject.toml`
- `src/rs/vertebra-storage/pyproject.toml`
- `src/rs/vertebra-valkey/pyproject.toml`

## Contracts & Edge Cases

- Insert `_db2.pyi` between `_databricks.pyi` and `_duckdb.pyi` (in `vertebra-databricks`, after `_bundler.pyi`). Keep the three leading wildcard entries and add no negation globs.
- `src/py/tests/unit/build/packaging/test_extension_wheels.py`: add `("db2", "vertebra._db2")` to the parametrize list and `"db2"` to `other_stubs`, both in alphabetical order.
- `src/py/tests/unit/db/test_optional_driver_wheels.py`: add `("vertebra-db2", "src/rs/vertebra-db2/pyproject.toml", "_db2.pyi")` to `SIBLING_WHEEL_MANIFESTS` and `"_db2.pyi"` to `sibling_stubs`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Exact exclude lists | `test_extension_wheels.py -k optional_extension` | Passes for all 15 companions. |
| Sibling isolation | `test_optional_driver_wheels.py -k isolation` | Passes, including `vertebra-db2`. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/build/packaging/test_extension_wheels.py src/py/tests/unit/db/test_optional_driver_wheels.py -k "optional_extension or isolation" -q --tb=short
```

## Acceptance Criteria

- Every sibling manifest excludes `_db2.pyi` in sorted position.
- Both packaging tests pass in the same commit as the manifest edits.

[^cleanup-packaging]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch11-tests-core/tasks/t17-split-packaging-tests.md` — Post-cleanup packaging test location for `test_extension_wheels.py`.
[^optional-wheels-test]: `src/py/tests/unit/db/test_optional_driver_wheels.py` — Sibling wheel manifest isolation tests.
