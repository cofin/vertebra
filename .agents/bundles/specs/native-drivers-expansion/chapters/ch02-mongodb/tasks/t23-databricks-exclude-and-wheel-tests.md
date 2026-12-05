---
type: Task
id: "ch02-mongodb:t23"
chapter_id: ch02-mongodb
title: "Exclude _mongodb.pyi in vertebra-databricks and extend wheel isolation tests"
description: "Add _mongodb.pyi to vertebra-databricks excludes and register vertebra-mongodb in test_optional_driver_wheels.py and test_packaging_and_pgo.py."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch02-mongodb:t22"
read_set:
  - "src/rs/vertebra-redis/pyproject.toml:44-60"
  - "src/py/tests/unit/db/test_optional_driver_wheels.py:47-61"
  - "src/py/tests/unit/db/test_optional_driver_wheels.py:154-220"
  - "src/py/tests/unit/build/test_packaging_and_pgo.py:655-714"
  - "src/py/tests/unit/test_freethreaded_gil.py:18-32"
files:
  - src/rs/vertebra-databricks/pyproject.toml
tests:
  - src/py/tests/unit/db/test_optional_driver_wheels.py
  - src/py/tests/unit/build/test_packaging_and_pgo.py
  - src/py/tests/unit/test_freethreaded_gil.py
estimated_loc: 65
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T19:41:06Z"
sources:
  - id: optional-wheel-tests
    resource: src/py/tests/unit/db/test_optional_driver_wheels.py
    title: "SIBLING_WHEEL_MANIFESTS and MissingDependencyError test contracts"
  - id: packaging-tests
    resource: src/py/tests/unit/build/test_packaging_and_pgo.py
    title: "Exact alphabetical maturin exclude order test"
tags:
  - testing
  - packaging
  - mongodb
---

# t23 — Exclude `_mongodb.pyi` in `vertebra-databricks` and extend wheel isolation tests

## Objective & Scope Boundary

Add `"**/py/vertebra/_mongodb.pyi"` in alphabetical order inside `src/rs/vertebra-databricks/pyproject.toml` (created by prerequisite chapter `ch01-databricks`). Register `vertebra-mongodb` in `src/py/tests/unit/db/test_optional_driver_wheels.py` and `src/py/tests/unit/build/test_packaging_and_pgo.py` and verify every sibling wheel manifest passes isolation assertions [^optional-wheel-tests] [^packaging-tests].

## Bounded Read Manifest

- `src/rs/vertebra-redis/pyproject.toml:44-60` — Reference `[tool.maturin].exclude` format (also read `src/rs/vertebra-databricks/pyproject.toml` once created by `ch01-databricks`).
- `src/py/tests/unit/db/test_optional_driver_wheels.py:47-61` — `SIBLING_WHEEL_MANIFESTS`.
- `src/py/tests/unit/db/test_optional_driver_wheels.py:154-220` — `MissingDependencyError`, `sibling_stubs`, and runtime module surface tests.
- `src/py/tests/unit/build/test_packaging_and_pgo.py:655-714` — `pkg_slug` parametrize list and `other_stubs` tuple.

## Contracts & Edge Cases

- In `src/rs/vertebra-databricks/pyproject.toml`, insert `"**/py/vertebra/_mongodb.pyi",` between `_duckdb.pyi` and `_mssql.pyi`.
- In `src/py/tests/unit/db/test_optional_driver_wheels.py`:
  - Add `("vertebra-mongodb", "src/rs/vertebra-mongodb/pyproject.toml", "_mongodb.pyi")` to `SIBLING_WHEEL_MANIFESTS`.
  - Add `"_mongodb.pyi"` to `sibling_stubs` inside `test_optional_wheel_pyproject_isolation_and_exclusions`.
  - Add `test_mongodb_drivers_raise_missing_dependency_error_when_wheel_absent` parametrized over `[SyncMongoDBDriver, AsyncMongoDBDriver]`.
  - Add `test_vertebra_mongodb_runtime_module_surface` verifying `GIL_USED is False`, `SyncMongoDBClient`, `AsyncMongoDBClient`, `SyncMongoDBCursor`, `AsyncMongoDBCursor`, `SyncMongoDBRawCursor`, `AsyncMongoDBRawCursor`, `encode_bson`, `decode_bson`, and `bson_size`.
- In `src/py/tests/unit/build/test_packaging_and_pgo.py`:
  - Insert `("mongodb", "vertebra._mongodb")` alphabetically in the `@pytest.mark.parametrize` list.
  - Insert `"mongodb"` alphabetically between `"duckdb"` and `"mssql"` inside `other_stubs`.
- In `src/py/tests/unit/test_freethreaded_gil.py`:
  - Add `"vertebra._mongodb"` to `_GIL_EXEMPT_MODULES` and add `SyncMongoDBClient`, `AsyncMongoDBClient`, `SyncMongoDBCursor`, `AsyncMongoDBCursor`, `SyncMongoDBRawCursor`, and `AsyncMongoDBRawCursor` to `_IMMUTABLE_PYCLASSES`.
- Keep zero inline `#` comments in Python files.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| All companion manifests | `test_optional_wheel_pyproject_isolation_and_exclusions` | Passes for all 14 companion manifests (`12` existing + `databricks` + `mongodb`) |
| Exact alphabetical exclude order | `test_optional_extension_pyproject_isolation_and_bundler_extra` | Passes for all 14 companion manifests |
| Missing wheel message | Monkeypatch `vertebra._mongodb` to `None` | Raises `MissingDependencyError` matching `vertebra-core\[mongodb\]` |
| Runtime module surface | Import `vertebra._mongodb` | `GIL_USED is False` and all expected symbols exist |

## Verification

```bash
# Run wheel isolation and packaging tests
uv run --no-sync pytest src/py/tests/unit/db/test_optional_driver_wheels.py src/py/tests/unit/build/test_packaging_and_pgo.py src/py/tests/unit/test_freethreaded_gil.py -k "optional_extension_pyproject or optional_wheel or mongodb or build_ci_wheels or gil" -q --tb=short

# Lint touched test files
uv run --no-sync ruff check src/py/tests/unit/db/test_optional_driver_wheels.py src/py/tests/unit/build/test_packaging_and_pgo.py
```

## Acceptance Criteria

- [ ] `src/rs/vertebra-databricks/pyproject.toml` excludes `**/py/vertebra/_mongodb.pyi` in alphabetical order.
- [ ] `test_optional_driver_wheels.py` and `test_packaging_and_pgo.py` cover `vertebra-mongodb` and pass across every companion manifest.
- [ ] `ruff check` exits `0`.

[^optional-wheel-tests]: `src/py/tests/unit/db/test_optional_driver_wheels.py` — Optional wheel manifest exclusion assertions.
[^packaging-tests]: `src/py/tests/unit/build/test_packaging_and_pgo.py` — Alphabetical exclude order test.
