---
type: Task
id: "ch01-databricks:t29"
chapter_id: ch01-databricks
title: "Export adapter package and register DatabricksConfig"
description: "Add driver.py and the lazy-export __init__.py under adapters/databricks, register DatabricksConfig in registry.py, and update the dialect-tag count assertion."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t27"
  - "ch01-databricks:t28"
read_set:
  - "src/py/vertebra/db/adapters/bigquery/driver.py:1-11"
  - "src/py/vertebra/db/adapters/bigquery/__init__.py:1-71"
  - "src/py/vertebra/db/registry.py:17-132"
  - "src/py/tests/unit/db/test_db_unified_driver_contracts.py:1202-1210"
files:
  - src/py/vertebra/db/adapters/databricks/driver.py
  - src/py/vertebra/db/adapters/databricks/__init__.py
  - src/py/vertebra/db/registry.py
tests:
  - src/py/tests/unit/db/test_databricks_registry.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
estimated_loc: 130
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: bigquery-driver
    resource: src/py/vertebra/db/adapters/bigquery/driver.py
    title: "Reference driver.py re-export module"
  - id: bigquery-init
    resource: src/py/vertebra/db/adapters/bigquery/__init__.py
    title: "Reference lazy_exports package root"
  - id: registry
    resource: src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES
    title: "Registered config tuple and union types"
  - id: contracts-test
    resource: src/py/tests/unit/db/test_db_unified_driver_contracts.py::test_dialect_tag_uniqueness_deterministic_file_urls_and_spanner_cdc_protocol
    title: "Dialect tag count assertion"
tags:
  - databricks
  - registry
  - python
---

# Export adapter package and register DatabricksConfig

## Objective & Scope Boundary

Add `driver.py` and `__init__.py` under `src/py/vertebra/db/adapters/databricks/` and register Databricks types in `registry.py` (`REQ-04`, `REQ-14`).

`driver/__init__.py` and `pyproject.toml` belong to `t30`.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/bigquery/driver.py:1-11` — Thin re-export module.
- `src/py/vertebra/db/adapters/bigquery/__init__.py:1-71` — `lazy_exports` and `TYPE_CHECKING` pattern.
- `src/py/vertebra/db/registry.py:17-132` — Imports, `AnyDatabaseConfig`, `AnyDatabaseDriver`, `AnySyncDatabaseDriver`, `REGISTERED_CONFIG_TYPES`, `SCHEME_REGISTRY`.
- `src/py/tests/unit/db/test_db_unified_driver_contracts.py:1202-1210` — Tag count asserts (`12`, `range(1, 13)`).

## Contracts & Edge Cases

- `driver.py` exports `AsyncDatabricksDriver` and `SyncDatabricksDriver`.
- `__init__.py` lazily exports `DATABRICKS_DIALECT_TAG`, `DatabricksConfig`, `DatabricksCore`, `DatabricksTokenProvider`, `SyncDatabricksDriver`, and `AsyncDatabricksDriver` via `lazy_exports(__name__, __all__, _EXPORT_MAP)`, without importing `vertebra._databricks`.
- `registry.py`: import `DatabricksConfig`; import both drivers under `TYPE_CHECKING`; add the config to `AnyDatabaseConfig` and `REGISTERED_CONFIG_TYPES`, and the drivers to `AnyDatabaseDriver` and `AnySyncDatabaseDriver`. Add matching `@overload` entries if `BigQueryConfig` has any.
- Contracts test: `len(tags) == 13`, `len(set(tags)) == 13`, `set(tags) == set(range(1, 14))`.
- Google-style docstrings and no inline `#` comments.

## Test Matrix

| Case | Expected Result |
| --- | --- |
| `import vertebra.db.adapters.databricks` | Succeeds without importing `vertebra._databricks` |
| `SCHEME_REGISTRY["databricks"]` | `DatabricksConfig` |
| `DatabaseRegistry.parse_url("databricks://...")` | `DatabricksConfig` with host and `http_path` |
| Driver builders | Resolve `SyncDatabricksDriver` and `AsyncDatabricksDriver` lazily |
| Dialect tag test | Passes with 13 tags |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_databricks_registry.py "src/py/tests/unit/db/test_db_unified_driver_contracts.py::test_dialect_tag_uniqueness_deterministic_file_urls_and_spanner_cdc_protocol" -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/databricks/ src/py/vertebra/db/registry.py src/py/tests/unit/db/test_databricks_registry.py
uv run --no-sync mypy src/py/vertebra/db/adapters/databricks/ src/py/vertebra/db/registry.py
```

## Acceptance Criteria

- The adapter package imports without the native extension.
- `databricks://` URLs dispatch to `DatabricksConfig`.
- `pytest`, `ruff check`, and `mypy` exit `0`.

[^bigquery-driver]: `src/py/vertebra/db/adapters/bigquery/driver.py` — Reference re-export module.
[^bigquery-init]: `src/py/vertebra/db/adapters/bigquery/__init__.py` — Reference `lazy_exports` package root.
[^registry]: `src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES` — URL scheme dispatch registry.
[^contracts-test]: `src/py/tests/unit/db/test_db_unified_driver_contracts.py` — Dialect tag count assertion.
