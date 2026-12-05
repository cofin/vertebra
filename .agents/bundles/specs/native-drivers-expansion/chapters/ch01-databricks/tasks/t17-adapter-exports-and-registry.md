---
type: Task
id: "ch01-databricks:t17"
chapter_id: ch01-databricks
title: "Export adapter package and register DatabricksConfig"
description: "Add driver.py and lazy-export __init__.py under adapters/databricks and register DatabricksConfig in registry.py for databricks:// URL dispatch."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t15"
  - "ch01-databricks:t16"
read_set:
  - "src/py/vertebra/db/adapters/bigquery/driver.py:1-11"
  - "src/py/vertebra/db/adapters/bigquery/__init__.py:1-71"
  - "src/py/vertebra/db/registry.py:17-125"
files:
  - src/py/vertebra/db/adapters/databricks/driver.py
  - src/py/vertebra/db/adapters/databricks/__init__.py
  - src/py/vertebra/db/registry.py
tests:
  - src/py/tests/unit/db/test_databricks_registry.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
estimated_loc: 135
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: bigquery-driver
    resource: src/py/vertebra/db/adapters/bigquery/driver.py
    title: "Reference adapter driver.py re-export module"
  - id: bigquery-init
    resource: src/py/vertebra/db/adapters/bigquery/__init__.py
    title: "Reference lazy_exports package root"
  - id: registry
    resource: src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES
    title: "Registered database config tuple and union types"
tags:
  - databricks
  - registry
  - python
---

# Export adapter package and register DatabricksConfig

## Objective & Scope Boundary

Create `driver.py` and `__init__.py` (using `lazy_exports`) under `src/py/vertebra/db/adapters/databricks/` and register `DatabricksConfig`, `SyncDatabricksDriver`, and `AsyncDatabricksDriver` inside `src/py/vertebra/db/registry.py` (`REQ-04`, `REQ-14`).

Do not edit `src/py/vertebra/db/driver/__init__.py` or `pyproject.toml` here (`t18` updates those).

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/bigquery/driver.py:1-11` — Thin sync/async re-export module.
- `src/py/vertebra/db/adapters/bigquery/__init__.py:1-71` — `lazy_exports` and `TYPE_CHECKING` pattern.
- `src/py/vertebra/db/registry.py:17-125` — Imports, `AnyDatabaseConfig`, `AnyDatabaseDriver`, `AnySyncDatabaseDriver`, and `REGISTERED_CONFIG_TYPES`.

## Contracts & Edge Cases

- `src/py/vertebra/db/adapters/databricks/driver.py`: exports `AsyncDatabricksDriver` and `SyncDatabricksDriver` in `__all__`.
- `src/py/vertebra/db/adapters/databricks/__init__.py`: lazily exports `DATABRICKS_DIALECT_TAG`, `DatabricksConfig`, `DatabricksCore`, `DatabricksTokenProvider`, `SyncDatabricksDriver`, `AsyncDatabricksDriver` via `lazy_exports(__name__, __all__, _EXPORT_MAP)` without eagerly importing `vertebra._databricks`.
- `src/py/vertebra/db/registry.py`:
  - Import `DatabricksConfig` from `vertebra.db.adapters.databricks.config`.
  - Under `if TYPE_CHECKING:`, import `AsyncDatabricksDriver` and `SyncDatabricksDriver` from `vertebra.db.adapters.databricks.driver`.
  - Add `DatabricksConfig` to `AnyDatabaseConfig` and `REGISTERED_CONFIG_TYPES`.
  - Add `AsyncDatabricksDriver` to `AnyDatabaseDriver` and `SyncDatabricksDriver` to `AnySyncDatabaseDriver`.
  - Check for any `@overload` blocks in `registry.py` matching `BigQueryConfig` and add matching `DatabricksConfig` overloads if present.
- `src/py/tests/unit/db/test_db_unified_driver_contracts.py`: update the hardcoded dialect-tag count assertions (`len(tags) == 13`, `len(set(tags)) == 13`, `set(tags) == set(range(1, 14))`).
- Zero inline `#` comments in Python code; use Google-style docstrings.

## Test Matrix

| Case | Expected Result |
| --- | --- |
| `import vertebra.db.adapters.databricks` | Succeeds without importing `vertebra._databricks` |
| `DatabricksConfig in REGISTERED_CONFIG_TYPES` | `True`, and `SCHEME_REGISTRY["databricks"] is DatabricksConfig` |
| `DatabaseRegistry.parse_url("databricks://...")` | Returns `DatabricksConfig` with parsed host and `http_path` |
| `build_sync_driver` / `build_async_driver` | Resolves `SyncDatabricksDriver` and `AsyncDatabricksDriver` lazily |

## Verification

Run targeted pytest, ruff, and mypy on the adapter exports and registry.

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_databricks_registry.py src/py/tests/unit/db/test_db_unified_driver_contracts.py -k "databricks or dialect_tag" -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/databricks/driver.py src/py/vertebra/db/adapters/databricks/__init__.py src/py/vertebra/db/registry.py src/py/tests/unit/db/test_databricks_registry.py
uv run --no-sync mypy src/py/vertebra/db/adapters/databricks/ src/py/vertebra/db/registry.py
```

## Acceptance Criteria

- Importing `vertebra.db.adapters.databricks` works even when `vertebra._databricks` is absent.
- `databricks://` URLs dispatch to `DatabricksConfig` through `DatabaseRegistry`.
- `pytest`, `ruff check`, and `mypy` pass cleanly.

[^bigquery-driver]: `src/py/vertebra/db/adapters/bigquery/driver.py` — Reference re-export module.
[^bigquery-init]: `src/py/vertebra/db/adapters/bigquery/__init__.py` — Reference `lazy_exports` package root.
[^registry]: `src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES` — URL scheme dispatch registry.
