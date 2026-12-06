---
type: Task
id: "ch04-sybase:t33"
chapter_id: ch04-sybase
title: "Exclude _sybase.pyi from all sibling wheels and update isolation tests"
description: "Add **/py/vertebra/_sybase.pyi to the 15 sibling companion manifests and update test_extension_wheels.py and test_optional_driver_wheels.py in the same change."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch04-sybase:t02"
  - "ch04-sybase:t32"
read_set:
  - "src/py/tests/unit/build/packaging/test_extension_wheels.py::test_optional_extension_pyproject_isolation_and_bundler_extra"
  - "src/py/tests/unit/db/test_optional_driver_wheels.py::SIBLING_WHEEL_MANIFESTS"
  - "src/py/tests/unit/db/test_optional_driver_wheels.py::test_optional_wheel_pyproject_isolation_and_exclusions"
  - "src/rs/vertebra-mssql/pyproject.toml:44-60"
files:
  - src/rs/vertebra-bigquery/pyproject.toml
  - src/rs/vertebra-bundler/pyproject.toml
  - src/rs/vertebra-databricks/pyproject.toml
  - src/rs/vertebra-db2/pyproject.toml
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
last_reviewed_commit: null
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
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: packaging-test
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch11-tests-core/tasks/t17-split-packaging-tests.md
    title: "Post-cleanup packaging test split establishing unit/build/packaging/test_extension_wheels.py"
  - id: optional-wheels-test
    resource: src/py/tests/unit/db/test_optional_driver_wheels.py::SIBLING_WHEEL_MANIFESTS
    title: "Sibling wheel manifest stub exclusion assertions"
  - id: mssql-pyproject
    resource: src/rs/vertebra-mssql/pyproject.toml
    title: "Reference companion wheel maturin isolation rules"
tags:
  - sybase
  - packaging
  - maturin
---

# Exclude _sybase.pyi from all sibling wheels and update isolation tests

## Objective & Scope Boundary

`src/py/tests/unit/build/packaging/test_extension_wheels.py` compares each manifest's exclude list for exact equality, so all 15 manifests and both tests change in one task. Each manifest edit is one inserted line; this is why the task exceeds three files. Re-anchor on symbols because `ch01`–`ch03` add their own entries first. [^packaging-test] [^optional-wheels-test] [^mssql-pyproject]

## Bounded Read Manifest

- `src/py/tests/unit/build/packaging/test_extension_wheels.py::test_optional_extension_pyproject_isolation_and_bundler_extra`
- `src/py/tests/unit/db/test_optional_driver_wheels.py::SIBLING_WHEEL_MANIFESTS`
- `src/py/tests/unit/db/test_optional_driver_wheels.py::test_optional_wheel_pyproject_isolation_and_exclusions`
- `src/rs/vertebra-mssql/pyproject.toml:44-60`

## Contracts & Edge Cases

- In each sibling `[tool.maturin].exclude`, insert `"**/py/vertebra/_sybase.pyi",` between `_storage.pyi` and `_valkey.pyi` (alphabetical order, `_vertebra.pyi` stays last). Change nothing else.
- `test_extension_wheels.py::test_optional_extension_pyproject_isolation_and_bundler_extra`: add `("sybase", "vertebra._sybase")` to the parametrize list and `"sybase"` to `other_stubs` between `"storage"` and `"valkey"`.
- `test_optional_driver_wheels.py`: add `("vertebra-sybase", "src/rs/vertebra-sybase/pyproject.toml", "_sybase.pyi")` to `SIBLING_WHEEL_MANIFESTS`, `"_sybase.pyi"` to `sibling_stubs`, and `"vertebra-sybase"` to the parametrized crate lists of `test_sibling_extension_wheels_exclude_duckdb_stub` and `test_sibling_extension_wheels_exclude_sqlite_stub`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Exact lists | `test_extension_wheels.py -k isolation` | Passes for all 16 companions |
| Sibling exclusions | `test_optional_driver_wheels.py` | Every manifest excludes `_sybase.pyi`; `vertebra-sybase` excludes all siblings |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/build/packaging/test_extension_wheels.py -k "isolation" -q --tb=short
uv run --no-sync pytest src/py/tests/unit/db/test_optional_driver_wheels.py -k "isolation or sibling" -q --tb=short
```

## Acceptance Criteria

- [ ] All 15 sibling manifests exclude `_sybase.pyi` in sorted order.
- [ ] Both isolation test files pass in the same change.

[^packaging-test]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch11-tests-core/tasks/t17-split-packaging-tests.md` — Post-cleanup packaging test split establishing `unit/build/packaging/test_extension_wheels.py`.
[^optional-wheels-test]: `src/py/tests/unit/db/test_optional_driver_wheels.py::SIBLING_WHEEL_MANIFESTS` — Sibling wheel manifest stub exclusion assertions.
[^mssql-pyproject]: `src/rs/vertebra-mssql/pyproject.toml` — Reference companion wheel maturin isolation rules.
