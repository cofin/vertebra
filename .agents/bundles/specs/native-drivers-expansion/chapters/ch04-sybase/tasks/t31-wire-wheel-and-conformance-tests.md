---
type: Task
id: "ch04-sybase:t31"
chapter_id: ch04-sybase
title: "Wire wheel isolation and cross-driver conformance specs"
description: "Add vertebra-sybase to test_optional_driver_wheels.py and register the SAP ASE EngineConformanceSpec and MissingDependencyError test in test_driver_conformance.py."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch04-sybase:t30"
read_set:
  - "src/py/tests/unit/db/test_optional_driver_wheels.py:47-62"
  - "src/py/tests/unit/db/test_optional_driver_wheels.py:173-211"
  - "src/py/tests/integration/db/test_driver_conformance.py:482-496"
  - "src/py/tests/integration/db/test_driver_conformance.py:775-785"
  - "src/py/tests/integration/db/test_driver_conformance.py:1748-1762"
  - "src/py/tests/unit/build/test_packaging_and_pgo.py:655-714"
  - "src/py/tests/unit/test_freethreaded_gil.py:18-32"
files:
  - src/py/tests/unit/db/test_optional_driver_wheels.py
  - src/py/tests/unit/build/test_packaging_and_pgo.py
  - src/py/tests/unit/test_freethreaded_gil.py
  - src/py/tests/integration/db/test_driver_conformance.py
tests:
  - src/py/tests/unit/db/test_optional_driver_wheels.py
  - src/py/tests/unit/build/test_packaging_and_pgo.py
  - src/py/tests/unit/test_freethreaded_gil.py
  - src/py/tests/integration/db/test_driver_conformance.py
estimated_loc: 85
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
    title: "Companion wheel manifest isolation assertions"
  - id: conformance
    resource: src/py/tests/integration/db/test_driver_conformance.py::EngineConformanceSpec
    title: "Cross-driver SQL conformance specification registry"
tags:
  - sybase
  - wiring
  - testing
  - conformance
---

# Wire wheel isolation and cross-driver conformance specs

## Objective & Scope Boundary

Add `vertebra-sybase` to `src/py/tests/unit/db/test_optional_driver_wheels.py` and add the SAP ASE `EngineConformanceSpec` plus missing-wheel test to `src/py/tests/integration/db/test_driver_conformance.py`.

## Bounded Read Manifest

- `src/py/tests/unit/db/test_optional_driver_wheels.py:47-62`
- `src/py/tests/unit/db/test_optional_driver_wheels.py:173-211`
- `src/py/tests/integration/db/test_driver_conformance.py:482-496`
- `src/py/tests/integration/db/test_driver_conformance.py:775-785`
- `src/py/tests/integration/db/test_driver_conformance.py:1748-1762`

## Contracts & Edge Cases

- `src/py/tests/unit/db/test_optional_driver_wheels.py`:
  - Add `("vertebra-sybase", "src/rs/vertebra-sybase/pyproject.toml", "_sybase.pyi")` to `SIBLING_WHEEL_MANIFESTS`.
  - Add `"_sybase.pyi"` to `sibling_stubs` inside `test_optional_wheel_pyproject_isolation_and_exclusions` (verifying all 16 companion manifests exclude all 15 sibling stubs).
  - Add `"vertebra-sybase"` to parametrized sibling-stub exclusion lists where applicable (`test_sibling_extension_wheels_exclude_duckdb_stub`, `test_sibling_extension_wheels_exclude_sqlite_stub`).
- `src/py/tests/unit/build/test_packaging_and_pgo.py`:
  - Add `("sybase", "vertebra._sybase")` alphabetically in `test_optional_extension_pyproject_isolation_and_bundler_extra`.
  - Insert `"sybase"` alphabetically between `"storage"` and `"valkey"` in `other_stubs` (keeping `"vertebra"` last).
- `src/py/tests/unit/test_freethreaded_gil.py`:
  - Add `"vertebra._sybase"` to `_GIL_EXEMPT_MODULES` and add `SyncSybaseClient`, `AsyncSybaseClient`, `SyncSybaseCursor`, and `AsyncSybaseCursor` to `_IMMUTABLE_PYCLASSES`.
- `src/py/tests/integration/db/test_driver_conformance.py`:
  - Import `AsyncSybaseDriver`, `SybaseConfig`, `SyncSybaseDriver` from `vertebra.db.adapters.sybase`.
  - Define ASE-compatible `_SYBASE_ITEMS_DDL` and `_SYBASE_TYPES_DDL` (avoiding SQL Server-only syntax like `NVARCHAR(MAX)` or `DATETIME2`; use `VARCHAR`, `UNIVARCHAR`, `NUMERIC`, `INT`, `BIT`, `FLOAT`, `VARBINARY`, `DATE`, `BIGDATETIME`).
  - Register `EngineConformanceSpec(engine="sybase", config_cls=SybaseConfig, sync_driver_cls=SyncSybaseDriver, async_driver_cls=AsyncSybaseDriver, sample_url="sybase://sa:secret@127.0.0.1:5000/master", placeholder_style="qmark", items_ddl=_SYBASE_ITEMS_DDL, types_ddl=_SYBASE_TYPES_DDL, supports_pipeline=False, native_extension_module="vertebra._sybase", env_dsn_vars=("VERTEBRA_CONFORMANCE_SYBASE_DSN",), container_fixture="vtb_sybase_config")`.
  - In config resolver (`~line 778`), skip `sybase` with `"Sybase conformance requires VERTEBRA_CONFORMANCE_SYBASE_DSN or VERTEBRA_CONFORMANCE_DOCKER=1"` when neither is set.
  - Add `test_sybase_driver_raises_missing_dependency_when_wheel_absent` matching `test_mssql_driver_raises_missing_dependency_when_wheel_absent` (`vertebra-core\[sybase\]`).

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| All 16 companion manifests | `test_optional_driver_wheels.py` | Every wheel excludes sibling `.pyi` stubs including `_sybase.pyi` |
| Missing wheel test | `monkeypatch.setitem(sys.modules, "vertebra._sybase", None)` | Raises `MissingDependencyError` naming `vertebra-core[sybase]` |
| Conformance metadata | `test_driver_conformance.py -k sybase` | Offline spec/URL/missing-wheel tests pass; live container tests skip cleanly when Docker env unset |

## Verification

Run wheel isolation tests and offline Sybase conformance checks.

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_optional_driver_wheels.py src/py/tests/unit/build/test_packaging_and_pgo.py src/py/tests/unit/test_freethreaded_gil.py -k "optional or sybase or sibling or gil" -q --tb=short
uv run --no-sync pytest src/py/tests/integration/db/test_driver_conformance.py -k "sybase" -q --tb=short
```

## Acceptance Criteria

- [ ] `test_optional_driver_wheels.py` passes across all 16 companion wheel manifests.
- [ ] `test_driver_conformance.py` defines valid SAP ASE DDL (`_SYBASE_ITEMS_DDL`, `_SYBASE_TYPES_DDL`) without SQL Server-only types.
- [ ] `test_sybase_driver_raises_missing_dependency_when_wheel_absent` passes for both sync and async drivers.
