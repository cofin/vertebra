---
type: Task
id: "ch01-databricks:t33"
chapter_id: ch01-databricks
title: "Exclude _databricks.pyi from sibling wheels"
description: "Add **/py/vertebra/_databricks.pyi to all 12 sibling companion manifests and update both post-cleanup packaging tests in the same task."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch01-databricks:t21"
read_set:
  - "src/rs/vertebra-bigquery/pyproject.toml:44-60"
  - "src/py/tests/unit/build/packaging/test_extension_wheels.py"
  - "src/py/tests/unit/db/test_optional_driver_wheels.py::SIBLING_WHEEL_MANIFESTS"
  - "src/py/tests/unit/db/test_optional_driver_wheels.py::test_optional_wheel_pyproject_isolation_and_exclusions"
files:
  - src/rs/vertebra-bigquery/pyproject.toml
  - src/rs/vertebra-bundler/pyproject.toml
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
estimated_loc: 30
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: bigquery-pyproject
    resource: src/rs/vertebra-bigquery/pyproject.toml
    title: "Sibling wheel manifest exclude list"
  - id: cleanup-packaging
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch11-tests-core/tasks/t17-split-packaging-tests.md
    title: "Post-cleanup packaging test location unit/build/packaging/test_extension_wheels.py"
  - id: wheel-tests
    resource: src/py/tests/unit/db/test_optional_driver_wheels.py::test_optional_wheel_pyproject_isolation_and_exclusions
    title: "Sibling manifest list and sibling_stubs exclusion check"
tags:
  - databricks
  - packaging
---

# Exclude _databricks.pyi from sibling wheels

## Objective & Scope Boundary

Add `"**/py/vertebra/_databricks.pyi"` to `[tool.maturin].exclude` in all 12 sibling manifests [^bigquery-pyproject], and update `test_optional_extension_pyproject_isolation_and_bundler_extra` in `src/py/tests/unit/build/packaging/test_extension_wheels.py` [^cleanup-packaging] and `test_optional_wheel_pyproject_isolation_and_exclusions` in `src/py/tests/unit/db/test_optional_driver_wheels.py` [^wheel-tests] in the same task (`REQ-01`).

`test_extension_wheels.py` asserts `maturin_cfg["exclude"] == [*expected_prefix, *other_stubs]` exactly, and the isolation test requires every `sibling_stubs` entry in every listed manifest, so the manifests and both tests change together to keep the tree green. Each manifest gets a one-line edit.

## Bounded Read Manifest

- `src/rs/vertebra-bigquery/pyproject.toml:44-60` — Alphabetical exclude list (same layout in every sibling) [^bigquery-pyproject].
- `src/py/tests/unit/build/packaging/test_extension_wheels.py` — Parametrize list and `other_stubs` inside `test_optional_extension_pyproject_isolation_and_bundler_extra` [^cleanup-packaging].
- `src/py/tests/unit/db/test_optional_driver_wheels.py::SIBLING_WHEEL_MANIFESTS` and `::test_optional_wheel_pyproject_isolation_and_exclusions` — Manifest tuple list and the `sibling_stubs` set [^wheel-tests].

## Contracts & Edge Cases

- In each sibling manifest, insert `"**/py/vertebra/_databricks.pyi",` after `_bundler.pyi`, or after `_bigquery.pyi` in `vertebra-bundler`. Keep trailing commas.
- In `src/py/tests/unit/build/packaging/test_extension_wheels.py`, add `"databricks"` to `other_stubs` between `"bundler"` and `"duckdb"`, and add `("databricks", "vertebra._databricks")` to the parametrize list between `bundler` and `duckdb`. The `t02` manifest already lists its 13 sibling stubs in this order.
- In `src/py/tests/unit/db/test_optional_driver_wheels.py`, add `("vertebra-databricks", "src/rs/vertebra-databricks/pyproject.toml", "_databricks.pyi")` to `SIBLING_WHEEL_MANIFESTS` and `"_databricks.pyi"` to `sibling_stubs`.

## Test Matrix

| Check | Expected Result |
| --- | --- |
| `tomllib` parse of all 12 manifests | Each `exclude` contains `**/py/vertebra/_databricks.pyi` |
| `test_optional_extension_pyproject_isolation_and_bundler_extra` | 13 parametrized cases pass, including `databricks` |
| `test_optional_wheel_pyproject_isolation_and_exclusions` | 13 parametrized cases pass, including `vertebra-databricks` |

## Verification

```bash
uv run --no-sync python -c "import tomllib, pathlib; bad = [p for p in sorted(pathlib.Path('src/rs').glob('vertebra-*/pyproject.toml')) if p.parent.name != 'vertebra-databricks' and '**/py/vertebra/_databricks.pyi' not in tomllib.loads(p.read_text())['tool']['maturin']['exclude']]; assert not bad, bad"
uv run --no-sync pytest src/py/tests/unit/build/packaging/test_extension_wheels.py -k optional_extension_pyproject_isolation -q --tb=short
uv run --no-sync pytest src/py/tests/unit/db/test_optional_driver_wheels.py -k optional_wheel_pyproject_isolation -q --tb=short
```

## Acceptance Criteria

- All 12 sibling manifests exclude `_databricks.pyi`.
- Both packaging tests pass for all 13 companions.

[^bigquery-pyproject]: `src/rs/vertebra-bigquery/pyproject.toml` — Sibling manifest exclusion list.
[^cleanup-packaging]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch11-tests-core/tasks/t17-split-packaging-tests.md` — Post-cleanup `test_extension_wheels.py` packaging test location.
[^wheel-tests]: `src/py/tests/unit/db/test_optional_driver_wheels.py::test_optional_wheel_pyproject_isolation_and_exclusions` — Sibling manifest list and `sibling_stubs` exclusion check.
