---
type: Task
id: "ch03-db2:t33"
chapter_id: ch03-db2
title: "Add Db2 conformance spec, GIL, and missing-wheel tests"
description: "Add the db2 EngineConformanceSpec, free-threaded GIL entries, and MissingDependencyError tests for absent vertebra._db2."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch03-db2:t30"
  - "ch03-db2:t31"
  - "ch03-db2:t32"
read_set:
  - "src/py/tests/integration/db/test_driver_conformance.py::ENGINE_SPECS"
  - "src/py/tests/unit/test_freethreaded_gil.py::_GIL_EXEMPT_MODULES"
  - "src/py/tests/unit/test_freethreaded_gil.py::_IMMUTABLE_PYCLASSES"
  - "src/py/tests/unit/db/test_optional_driver_wheels.py::test_optional_wheel_pyproject_isolation_and_exclusions"
files: []
tests:
  - src/py/tests/integration/db/test_driver_conformance.py
  - src/py/tests/unit/test_freethreaded_gil.py
  - src/py/tests/unit/db/test_optional_driver_wheels.py
estimated_loc: 110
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
  - id: conformance
    resource: src/py/tests/integration/db/test_driver_conformance.py::EngineConformanceSpec
    title: "Cross-engine SQL conformance spec table"
  - id: optional-wheels-test
    resource: src/py/tests/unit/db/test_optional_driver_wheels.py
    title: "Missing dependency tests"
tags:
  - db2
  - python
  - conformance
---

# Add Db2 conformance spec, GIL, and missing-wheel tests

## Objective & Scope Boundary

Wire `vertebra-db2` into cross-engine conformance, the free-threaded GIL suite, and the missing-wheel tests [^conformance] [^optional-wheels-test]. Packaging list updates already landed in `t30`.

## Bounded Read Manifest

- `test_driver_conformance.py::ENGINE_SPECS`
- `test_freethreaded_gil.py::_GIL_EXEMPT_MODULES` and `::_IMMUTABLE_PYCLASSES`
- `test_optional_driver_wheels.py` missing-dependency tests

## Contracts & Edge Cases

- `test_driver_conformance.py`: Db2 DDL with `BIGINT NOT NULL PRIMARY KEY`, `VARCHAR(255) NOT NULL`, `DECIMAL`, `DOUBLE`, `TIMESTAMP`, `VARBINARY` (no `TEXT` or `BYTEA`), and `EngineConformanceSpec(engine="db2", config_cls=Db2Config, sync_driver_cls=SyncDb2Driver, async_driver_cls=AsyncDb2Driver, sample_url="db2://db2inst1:secret@127.0.0.1:50000/testdb", placeholder_style="qmark", items_ddl=_DB2_ITEMS_DDL, types_ddl=_DB2_TYPES_DDL, supports_pipeline=False, native_extension_module="vertebra._db2", env_dsn_vars=("VERTEBRA_CONFORMANCE_DB2_DSN",), container_fixture="vtb_db2_config")`.
- `test_freethreaded_gil.py`: add `"vertebra._db2"` to `_GIL_EXEMPT_MODULES` and all ten immutable pyclasses (`SyncDb2Client`, `AsyncDb2Client`, `SyncDb2Pool`, `AsyncDb2Pool`, `SyncDb2Cursor`, `AsyncDb2Cursor`, `SyncDb2LobReader`, `AsyncDb2LobReader`, `SyncDb2ArrowStream`, `AsyncDb2ArrowStream`) to `_IMMUTABLE_PYCLASSES` (each declares `#[pyclass(module = "vertebra._db2", frozen, immutable_type)]`).
- `test_optional_driver_wheels.py`: `test_db2_drivers_raise_missing_dependency_error_when_wheel_absent` parametrized over both drivers, matching `vertebra-core\[db2\]` and calling `reset_dependency_cache("vertebra._db2")` in `finally`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Missing wheel | `vertebra._db2` absent | Both drivers raise `MissingDependencyError`. |
| Offline URL conformance | `-k "db2 and url_parsing"` | Passes. |
| GIL suite | `test_freethreaded_gil.py -k db2` | Passes. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_optional_driver_wheels.py src/py/tests/unit/test_freethreaded_gil.py -k "db2 or gil" -q --tb=short
uv run --no-sync pytest src/py/tests/integration/db/test_driver_conformance.py -k "db2 and url_parsing" -q --tb=short
```

Live `make db-conformance ENGINE=db2 VERSION=12.1` runs at `/flow:finish` on `amd64`.

## Acceptance Criteria

- `ENGINE_SPECS` includes a valid Db2 spec with `qmark` binds.
- Missing `vertebra._db2` raises `MissingDependencyError` naming `vertebra-core[db2]`.

[^conformance]: `src/py/tests/integration/db/test_driver_conformance.py::EngineConformanceSpec` — Cross-engine SQL conformance spec table.
[^optional-wheels-test]: `src/py/tests/unit/db/test_optional_driver_wheels.py` — Missing dependency tests.
