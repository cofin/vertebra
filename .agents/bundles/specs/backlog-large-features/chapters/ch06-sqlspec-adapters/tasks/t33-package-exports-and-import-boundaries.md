---
type: Task
id: "ch06:t33"
chapter_id: ch06-sqlspec-adapters
title: "Issues #409, #411, #413, #414: Wire SQLSpec lazy exports and import boundary tests"
description: "Export DB2, Sybase, Databricks, and DataFusion SQLSpec symbols lazily in adapters/__init__.py and sqlspec/__init__.py, and extend extensions/test_import_boundaries.py across all 12 adapters."
worksheet_format: compact
status: complete
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch06:t08"
  - "ch06:t16"
  - "ch06:t24"
  - "ch06:t32"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/__init__.py:1-571"
  - "src/py/vertebra/extensions/sqlspec/__init__.py:1-529"
  - "src/py/tests/unit/extensions/test_import_boundaries.py:58-130"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/__init__.py
  - src/py/vertebra/extensions/sqlspec/__init__.py
tests:
  - src/py/tests/unit/extensions/test_import_boundaries.py
estimated_loc: 215
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 9262f376a
sources:
  - id: adapters-init
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/__init__.py"
    title: "SQLSpec adapter package lazy exports"
  - id: sqlspec-init
    resource: "repo:src/py/vertebra/extensions/sqlspec/__init__.py"
    title: "Root SQLSpec package lazy exports"
  - id: import-boundaries
    resource: "repo:src/py/tests/unit/extensions/test_import_boundaries.py::test_isolated_adapter_core_has_no_driver_or_sibling_imports"
    title: "SQLSpec adapter import-boundary tests"
tags:
  - sqlspec
  - exports
  - import-boundaries
---

## Objective & Scope Boundary

Register lazy PEP 562 exports for `DB2*`, `Sybase*`, `Databricks*`, and `DataFusion*` in `src/py/vertebra/extensions/sqlspec/adapters/__init__.py` and `src/py/vertebra/extensions/sqlspec/__init__.py`, and extend `src/py/tests/unit/extensions/test_import_boundaries.py` to enforce isolation across all 12 adapters.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/__init__.py:1-571` — `TYPE_CHECKING` imports, `__all__`, `_ENGINE_PREFIXES`, and `_EXPLICIT_EXPORTS`.
- `src/py/vertebra/extensions/sqlspec/__init__.py:1-529` — root SQLSpec `TYPE_CHECKING`, `__all__`, and `_EXPORT_MAP`.
- `src/py/tests/unit/extensions/test_import_boundaries.py:58-130` — adapter `core.py` and `data_dictionary.py` parametrized boundary checks.

## Contracts & Edge Cases

- In `adapters/__init__.py`: add `TYPE_CHECKING` imports, `__all__` entries, `_ENGINE_PREFIXES` (`("DB2", ...)`, `("Sybase", ...)`, `("Databricks", ...)`, `("DataFusion", ...)`), and `_EXPLICIT_EXPORTS` (`map_db2_exception`, `map_sybase_exception`, `rewrite_sybase_placeholders`, `map_databricks_exception`, `map_datafusion_exception`, `coerce_table_registrations`).
- In `sqlspec/__init__.py`: add `TYPE_CHECKING` imports and `__all__` entries for `DB2*`, `Sybase*`, `Databricks*`, and `DataFusion*` classes/types.
- In `extensions/test_import_boundaries.py`: add `"db2"`, `"sybase"`, `"databricks"`, `"datafusion"` to `test_isolated_adapter_core_has_no_driver_or_sibling_imports` and `test_core_adapter_data_dictionaries_have_no_sqlspec_adapters_imports`, plus a parametrized subprocess check confirming each new adapter config imports with `vertebra.framework`, `vertebra.server`, and `litestar` blocked (`sys.modules[...] = None`).

## Test Matrix

- `test_isolated_adapter_core_has_no_driver_or_sibling_imports` passes across all 12 engines.
- `test_core_adapter_data_dictionaries_have_no_sqlspec_adapters_imports` and `test_sqlspec_adapters_use_public_upstream_imports_only` pass across all 12 engines.
- Subprocess core-wheel isolation passes for `DB2SyncConfig`, `SybaseSyncConfig`, `DatabricksSyncConfig`, and `DataFusionSyncConfig` (wheel manifest exclusion and `test_extension_wheels.py` checks follow in `ch06:t35`).

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/__init__.py src/py/vertebra/extensions/sqlspec/__init__.py src/py/tests/unit/extensions/test_import_boundaries.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/__init__.py src/py/vertebra/extensions/sqlspec/__init__.py src/py/tests/unit/extensions/test_import_boundaries.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/__init__.py src/py/vertebra/extensions/sqlspec/__init__.py src/py/tests/unit/extensions/test_import_boundaries.py && uv run --no-sync pytest src/py/tests/unit/extensions/test_import_boundaries.py src/py/tests/unit/test_import_boundaries.py -q --tb=short
```

## Acceptance Criteria

- [x] All four adapters are lazily exported from `vertebra.extensions.sqlspec.adapters` and `vertebra.extensions.sqlspec`.
- [x] All import-boundary checks in `extensions/test_import_boundaries.py` and `test_import_boundaries.py` pass across all 12 adapters.
