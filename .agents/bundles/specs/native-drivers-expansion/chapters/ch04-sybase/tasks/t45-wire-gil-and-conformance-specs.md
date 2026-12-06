---
type: Task
id: "ch04-sybase:t45"
chapter_id: ch04-sybase
title: "Wire free-threaded GIL checks and the Sybase conformance spec"
description: "Add vertebra._sybase to the free-threaded GIL test lists and register the Sybase EngineConformanceSpec and missing-wheel test."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: integration_acceptance
depends_on:
  - "ch04-sybase:t44"
read_set:
  - "src/py/tests/unit/test_freethreaded_gil.py:18-32"
  - "src/py/tests/unit/test_freethreaded_gil.py:79-110"
  - "src/py/tests/integration/db/test_driver_conformance.py:482-496"
  - "src/py/tests/integration/db/test_driver_conformance.py:775-785"
  - "src/py/tests/integration/db/test_driver_conformance.py:1748-1762"
files:
  - src/py/tests/unit/test_freethreaded_gil.py
  - src/py/tests/integration/db/test_driver_conformance.py
tests:
  - src/py/tests/unit/test_freethreaded_gil.py
  - src/py/tests/integration/db/test_driver_conformance.py
estimated_loc: 80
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
  - id: gil-test
    resource: src/py/tests/unit/test_freethreaded_gil.py
    title: "GIL-exempt module and immutable pyclass lists"
  - id: conformance
    resource: src/py/tests/integration/db/test_driver_conformance.py::EngineConformanceSpec
    title: "Cross-driver SQL conformance registry"
tags:
  - sybase
  - wiring
  - conformance
---

# Wire free-threaded GIL checks and the Sybase conformance spec

## Objective & Scope Boundary

Finish test registration. Sibling stub lists already changed in `t33`. [^gil-test] [^conformance]

## Bounded Read Manifest

- `src/py/tests/unit/test_freethreaded_gil.py:18-32`
- `src/py/tests/unit/test_freethreaded_gil.py:79-110`
- `src/py/tests/integration/db/test_driver_conformance.py:482-496`
- `src/py/tests/integration/db/test_driver_conformance.py:775-785`
- `src/py/tests/integration/db/test_driver_conformance.py:1748-1762`

## Contracts & Edge Cases

- `test_freethreaded_gil.py`: add `"vertebra._sybase"` to `_GIL_EXEMPT_MODULES` and the four `frozen, immutable_type` classes (`SyncSybaseClient`, `AsyncSybaseClient`, `SyncSybaseCursor`, `AsyncSybaseCursor`) to `_IMMUTABLE_PYCLASSES`.
- `test_driver_conformance.py`:
  - Import the Sybase config and drivers; define `_SYBASE_ITEMS_DDL` and `_SYBASE_TYPES_DDL` with Sybase types (`VARCHAR`, `UNIVARCHAR`, `NUMERIC`, `INT`, `BIT`, `FLOAT`, `VARBINARY`, `DATE`, `BIGDATETIME`), never SQL Server-only types.
  - Register `EngineConformanceSpec(engine="sybase", config_cls=SybaseConfig, sync_driver_cls=SyncSybaseDriver, async_driver_cls=AsyncSybaseDriver, sample_url="sybase://sa:secret@127.0.0.1:5000/master", placeholder_style="qmark", items_ddl=_SYBASE_ITEMS_DDL, types_ddl=_SYBASE_TYPES_DDL, supports_pipeline=False, native_extension_module="vertebra._sybase", env_dsn_vars=("VERTEBRA_CONFORMANCE_SYBASE_DSN",), container_fixture="vtb_sybase_config")`.
  - Skip `sybase` in the config resolver with `"Sybase conformance requires VERTEBRA_CONFORMANCE_SYBASE_DSN or VERTEBRA_CONFORMANCE_DOCKER=1"`.
  - Add `test_sybase_driver_raises_missing_dependency_when_wheel_absent` matching the `mssql` test.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| GIL checks | `test_freethreaded_gil.py -k sybase` | Pass |
| Missing wheel | `vertebra._sybase` set to `None` | `MissingDependencyError` naming `vertebra-core[sybase]` |
| Offline conformance | `test_driver_conformance.py -k sybase` | Offline checks pass; live checks skip |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/test_freethreaded_gil.py -k "sybase" -q --tb=short
uv run --no-sync pytest src/py/tests/integration/db/test_driver_conformance.py -k "sybase" -q --tb=short
```

## Acceptance Criteria

- [ ] `vertebra._sybase` is covered by the free-threaded GIL tests.
- [ ] The Sybase conformance spec uses Sybase-only DDL and the missing-wheel test passes.

[^gil-test]: `src/py/tests/unit/test_freethreaded_gil.py` — GIL-exempt module and immutable pyclass lists.
[^conformance]: `src/py/tests/integration/db/test_driver_conformance.py::EngineConformanceSpec` — Cross-driver SQL conformance registry.
