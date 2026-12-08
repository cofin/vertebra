---
type: Task
id: "ch02-mongodb:t30"
chapter_id: ch02-mongodb
title: "Exclude _mongodb.pyi from every sibling wheel and update isolation tests"
description: "Add **/py/vertebra/_mongodb.pyi to all thirteen sibling maturin exclude lists and update other_stubs, the parametrize list, SIBLING_WHEEL_MANIFESTS, and sibling_stubs in the same change."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch02-mongodb:t02"
read_set:
  - "src/rs/vertebra-redis/pyproject.toml:44-60"
  - "src/py/tests/unit/build/packaging/test_extension_wheels.py::test_optional_extension_pyproject_isolation_and_bundler_extra"
  - "src/py/tests/unit/db/test_optional_driver_wheels.py:47-61"
  - "src/py/tests/unit/db/test_optional_driver_wheels.py:178-210"
files:
  - src/rs/vertebra-bigquery/pyproject.toml
  - src/rs/vertebra-bundler/pyproject.toml
  - src/rs/vertebra-databricks/pyproject.toml
  - src/rs/vertebra-duckdb/pyproject.toml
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
estimated_loc: 35
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-06T03:45:00Z"
sources:
  - id: packaging-split
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch11-tests-core/tasks/t17-split-packaging-tests.md
    title: "Post-cleanup test_extension_wheels.py exact sibling stub exclude list check"
  - id: optional-wheel-tests
    resource: src/py/tests/unit/db/test_optional_driver_wheels.py
    title: "SIBLING_WHEEL_MANIFESTS and sibling_stubs"
tags:
  - packaging
  - maturin
  - testing
  - mongodb
---

# t30 — Exclude `_mongodb.pyi` from every sibling wheel and update isolation tests

## Objective & Scope Boundary

Add `"**/py/vertebra/_mongodb.pyi"` to every sibling `[tool.maturin].exclude` list and update both isolation tests in one change [^packaging-split] [^optional-wheel-tests]. `test_optional_extension_pyproject_isolation_and_bundler_extra` compares each list exactly against a shared `other_stubs` tuple, so a partial edit fails the suite. That is why this task touches thirteen one-line manifest edits instead of the usual three files. It needs only the `t02` manifest and runs beside the Rust chain.

## Bounded Read Manifest

- `src/rs/vertebra-redis/pyproject.toml:44-60` — Exclude list shape.
- `src/py/tests/unit/build/packaging/test_extension_wheels.py::test_optional_extension_pyproject_isolation_and_bundler_extra` — `pkg_slug` parametrize list and `other_stubs`.
- `src/py/tests/unit/db/test_optional_driver_wheels.py:47-61` — `SIBLING_WHEEL_MANIFESTS`.
- `src/py/tests/unit/db/test_optional_driver_wheels.py:178-210` — `sibling_stubs` in `test_optional_wheel_pyproject_isolation_and_exclusions`.

## Contracts & Edge Cases

- In each of the thirteen manifests, insert `"**/py/vertebra/_mongodb.pyi",` after `_duckdb.pyi` (or after `_databricks.pyi` in `vertebra-duckdb`, which omits its own stub), keeping the stub tail sorted.
- In `src/py/tests/unit/build/packaging/test_extension_wheels.py`, add `("mongodb", "vertebra._mongodb")` to the parametrize list and `"mongodb"` between `"duckdb"` and `"mssql"` in `other_stubs`.
- In `test_optional_driver_wheels.py`, add `("vertebra-mongodb", "src/rs/vertebra-mongodb/pyproject.toml", "_mongodb.pyi")` to `SIBLING_WHEEL_MANIFESTS` and `"_mongodb.pyi"` to `sibling_stubs`.
- No other manifest keys change; no inline `#` comments.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| Exact exclude lists | `test_optional_extension_pyproject_isolation_and_bundler_extra` | Passes for all fourteen companion manifests |
| Sibling exclusions | `test_optional_wheel_pyproject_isolation_and_exclusions` | Passes including `vertebra-mongodb` |
| Sorted tails | `tomllib` parse of all fourteen manifests | Each stub tail equals its sorted copy |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/build/packaging/test_extension_wheels.py src/py/tests/unit/db/test_optional_driver_wheels.py -q --tb=short
uv run --no-sync python -c 'import tomllib; names = ("bigquery", "bundler", "databricks", "duckdb", "mssql", "mysql", "oracle", "postgres", "redis", "spanner", "sqlite", "storage", "valkey"); exs = [tomllib.load(open(f"src/rs/vertebra-{n}/pyproject.toml", "rb"))["tool"]["maturin"]["exclude"] for n in names]; assert all("**/py/vertebra/_mongodb.pyi" in ex and ex[3:] == sorted(ex[3:]) for ex in exs)'
uv run --no-sync ruff check src/py/tests/unit/build/packaging/test_extension_wheels.py src/py/tests/unit/db/test_optional_driver_wheels.py
```

## Acceptance Criteria

- [ ] All thirteen sibling manifests exclude `_mongodb.pyi` in sorted position.
- [ ] Both isolation tests cover `vertebra-mongodb` and pass in the same commit.
- [ ] `ruff check` exits `0`.

[^packaging-split]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch11-tests-core/tasks/t17-split-packaging-tests.md` — Post-cleanup `test_extension_wheels.py` exact exclude list assertion.
[^optional-wheel-tests]: `src/py/tests/unit/db/test_optional_driver_wheels.py` — Sibling wheel exclusion assertions.
