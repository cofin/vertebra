---
type: Task
id: "ch03-db2:t30"
chapter_id: ch03-db2
title: "Add Db2 conformance spec and optional wheel isolation tests"
description: "Register vertebra-db2 in test_optional_driver_wheels.py and test_packaging_and_pgo.py, and add Db2 EngineConformanceSpec in test_driver_conformance.py."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch03-db2:t23"
  - "ch03-db2:t24"
  - "ch03-db2:t25"
  - "ch03-db2:t26"
  - "ch03-db2:t27"
  - "ch03-db2:t28"
  - "ch03-db2:t29"
read_set:
  - "src/py/tests/unit/db/test_optional_driver_wheels.py:47-62"
  - "src/py/tests/unit/db/test_optional_driver_wheels.py:173-211"
  - "src/py/tests/unit/build/test_packaging_and_pgo.py:655-715"
  - "src/py/tests/integration/db/test_driver_conformance.py:482-507"
files: []
tests:
  - src/py/tests/unit/db/test_optional_driver_wheels.py
  - src/py/tests/unit/build/test_packaging_and_pgo.py
  - src/py/tests/unit/test_freethreaded_gil.py
  - src/py/tests/integration/db/test_driver_conformance.py
estimated_loc: 120
plan_revision: 2
plan_commit: 1e737c47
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
updated_at: "2026-12-05T19:45:00Z"
commit: null
sources:
  - id: optional-wheels-test
    resource: src/py/tests/unit/db/test_optional_driver_wheels.py
    title: "Optional wheel manifest isolation and MissingDependencyError suite"
  - id: packaging-test
    resource: src/py/tests/unit/build/test_packaging_and_pgo.py
    title: "Strict sibling stub exclusion order assertions"
  - id: conformance
    resource: src/py/tests/integration/db/test_driver_conformance.py::EngineConformanceSpec
    title: "Cross-engine SQL conformance spec table"
tags:
  - db2
  - python
  - conformance
  - wheels
---

# Add Db2 conformance spec and optional wheel isolation tests

## Objective & Scope Boundary

Wire `vertebra-db2` into the three shared test suites: `test_optional_driver_wheels.py`, `test_packaging_and_pgo.py`, and `test_driver_conformance.py` [^optional-wheels-test] [^packaging-test] [^conformance]. This is an integration/conformance wiring task pairing the already-built `vertebra-db2` wheel and Python adapter with cross-engine checks. Use Google docstrings and zero inline `#` comments.

## Bounded Read Manifest

- `src/py/tests/unit/db/test_optional_driver_wheels.py:47-62`, `173-211`
- `src/py/tests/unit/build/test_packaging_and_pgo.py:655-715`
- `src/py/tests/integration/db/test_driver_conformance.py:482-507`

## Contracts & Edge Cases

- `src/py/tests/unit/db/test_optional_driver_wheels.py`:
  - Add `("vertebra-db2", "src/rs/vertebra-db2/pyproject.toml", "_db2.pyi")` to `SIBLING_WHEEL_MANIFESTS`.
  - Add `"_db2.pyi"` to `sibling_stubs` inside `test_optional_wheel_pyproject_isolation_and_exclusions`.
  - Add `@pytest.mark.parametrize("driver_cls", [SyncDb2Driver, AsyncDb2Driver])` test `test_db2_drivers_raise_missing_dependency_error_when_wheel_absent` matching `vertebra-core\[db2\]` (cleaning `reset_dependency_cache("vertebra._db2")` in `finally`).
- `src/py/tests/unit/build/test_packaging_and_pgo.py`:
  - Add `("db2", "vertebra._db2")` in alphabetical position in `test_optional_extension_pyproject_isolation_and_bundler_extra`.
  - Add `"db2"` in alphabetical position (`bigquery`, `bundler`, `databricks`, `db2`, `duckdb`, `mongodb`, ...) in `other_stubs`.
- `src/py/tests/unit/test_freethreaded_gil.py`:
  - Add `"vertebra._db2"` to `_GIL_EXEMPT_MODULES` and add `SyncDb2Client`, `AsyncDb2Client`, `SyncDb2Pool`, `AsyncDb2Pool`, `SyncDb2Cursor`, and `AsyncDb2Cursor` to `_IMMUTABLE_PYCLASSES`.
- `src/py/tests/integration/db/test_driver_conformance.py`:
  - Import `AsyncDb2Driver`, `Db2Config`, and `SyncDb2Driver` from `vertebra.db.adapters.db2`.
  - Define Db2 LUW-compatible DDL constants (`_DB2_ITEMS_DDL` using `BIGINT NOT NULL PRIMARY KEY`, `VARCHAR(255) NOT NULL`, `BIGINT`; `_DB2_TYPES_DDL` using valid Db2 types such as `VARCHAR`, `DECIMAL`, `DOUBLE`, `TIMESTAMP`, `VARBINARY`).
  - Append `EngineConformanceSpec(engine="db2", config_cls=Db2Config, sync_driver_cls=SyncDb2Driver, async_driver_cls=AsyncDb2Driver, sample_url="db2://db2inst1:secret@127.0.0.1:50000/testdb", placeholder_style="qmark", items_ddl=_DB2_ITEMS_DDL, types_ddl=_DB2_TYPES_DDL, supports_pipeline=False, native_extension_module="vertebra._db2", env_dsn_vars=("VERTEBRA_CONFORMANCE_DB2_DSN",), container_fixture="vtb_db2_config")` to `ENGINE_SPECS`.
  - Ensure Db2 DDL respects Db2's `NOT NULL` requirement on `PRIMARY KEY` columns and avoids PostgreSQL-only `TEXT` or `BYTEA` types.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| All sibling manifests | `test_optional_driver_wheels.py` | Every companion manifest excludes all sibling stubs including `_db2.pyi`. |
| Sorted exclude list | `test_packaging_and_pgo.py -k optional_extension` | Exact alphabetical list equality passes for every companion wheel. |
| Missing wheel message | Absent `vertebra._db2` | Both `SyncDb2Driver` and `AsyncDb2Driver` raise `MissingDependencyError` naming `vertebra-core[db2]`. |
| URL & pool key conformance | `test_driver_conformance.py -k "db2 and url"` | Offline URL parsing and `pool_key()` contract pass. |
| Live container conformance | `make db-conformance ENGINE=db2 VERSION=12.1` | Full zero-skip SQL conformance passes on `linux/amd64` with Docker. |

## Verification

Run offline unit and URL conformance checks; run live conformance when Docker is available on `linux/amd64`:

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_optional_driver_wheels.py src/py/tests/unit/build/test_packaging_and_pgo.py src/py/tests/unit/test_freethreaded_gil.py -k "optional or db2 or sibling or gil" -q --tb=short
uv run --no-sync pytest src/py/tests/integration/db/test_driver_conformance.py -k "db2 and url_parsing" -q --tb=short
```

## Acceptance Criteria

- All optional wheel isolation tests pass across all 15 companion manifests.
- `test_driver_conformance.py` includes a valid `db2` `EngineConformanceSpec` with Db2 LUW DDL (`PRIMARY KEY` `NOT NULL`, `qmark` binds).
- Missing `vertebra._db2` raises `MissingDependencyError` with `vertebra-core[db2]`.

[^optional-wheels-test]: `src/py/tests/unit/db/test_optional_driver_wheels.py` — Optional wheel manifest and missing-dependency checks.
[^packaging-test]: `src/py/tests/unit/build/test_packaging_and_pgo.py` — Strict sibling stub exclusion order suite.
[^conformance]: `src/py/tests/integration/db/test_driver_conformance.py::EngineConformanceSpec` — Cross-engine SQL conformance spec.
