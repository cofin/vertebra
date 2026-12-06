---
type: Task
id: "ch01-databricks:t29"
chapter_id: ch01-databricks
title: "Export adapter package and register DatabricksConfig"
description: "Add driver.py and the lazy-export __init__.py under adapters/databricks, register DatabricksConfig in registry.py, and update post-cleanup contract and registry tests."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t28"
read_set:
  - "src/py/vertebra/db/adapters/bigquery/driver.py:1-11"
  - "src/py/vertebra/db/adapters/bigquery/__init__.py:1-71"
  - "src/py/vertebra/db/registry.py:17-132"
  - "src/py/tests/unit/db/driver/test_contracts.py"
  - "src/py/tests/unit/db/test_registry.py"
files:
  - src/py/vertebra/db/adapters/databricks/driver.py
  - src/py/vertebra/db/adapters/databricks/__init__.py
  - src/py/vertebra/db/registry.py
tests:
  - src/py/tests/unit/db/adapters/databricks/test_registry.py
  - src/py/tests/unit/db/driver/test_contracts.py
  - src/py/tests/unit/db/test_registry.py
estimated_loc: 130
plan_revision: 4
plan_commit: a75234db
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
  - id: cleanup-tests
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
    title: "Post-cleanup unit/db/driver/test_contracts.py and unit/db/test_registry.py layout"
tags:
  - databricks
  - registry
  - python
---

# Export adapter package and register DatabricksConfig

## Objective & Scope Boundary

Add `driver.py` and `__init__.py` under `src/py/vertebra/db/adapters/databricks/` and register Databricks types in `registry.py` (`REQ-04`, `REQ-14`) [^bigquery-driver] [^bigquery-init] [^registry]. Update the post-cleanup contract and registry tests (`src/py/tests/unit/db/driver/test_contracts.py` and `src/py/tests/unit/db/test_registry.py`) and add Databricks adapter registry tests under `src/py/tests/unit/db/adapters/databricks/test_registry.py` [^cleanup-tests].

`driver/__init__.py` and `pyproject.toml` belong to `t30`.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/bigquery/driver.py:1-11` — Thin re-export module [^bigquery-driver].
- `src/py/vertebra/db/adapters/bigquery/__init__.py:1-71` — `lazy_exports` and `TYPE_CHECKING` pattern [^bigquery-init].
- `src/py/vertebra/db/registry.py:17-132` — Imports, `AnyDatabaseConfig`, `AnyDatabaseDriver`, `AnySyncDatabaseDriver`, `REGISTERED_CONFIG_TYPES`, `SCHEME_REGISTRY` [^registry].
- `src/py/tests/unit/db/driver/test_contracts.py` and `src/py/tests/unit/db/test_registry.py` — Post-cleanup dialect tag count (`12` -> `13`, `range(1, 13)` -> `range(1, 14)`) and registry assertions [^cleanup-tests].

## Contracts & Edge Cases

- `driver.py` exports `AsyncDatabricksDriver` and `SyncDatabricksDriver` with `__all__` sorted per `RUF022`.
- `__init__.py` lazily exports `DATABRICKS_DIALECT_TAG`, `AsyncDatabricksDriver`, `DatabricksConfig`, `DatabricksCore`, `DatabricksTokenProvider`, and `SyncDatabricksDriver` (`__all__` sorted per `RUF022`) via `lazy_exports(__name__, __all__, _EXPORT_MAP)`, without importing `vertebra._databricks`.
- `registry.py`: import `DatabricksConfig`; import both drivers under `TYPE_CHECKING`; add the config to `AnyDatabaseConfig` and `REGISTERED_CONFIG_TYPES`, and the drivers to `AnyDatabaseDriver` and `AnySyncDatabaseDriver`. Add matching `@overload` entries if `BigQueryConfig` has any.
- Contracts and registry tests: update dialect tag count assertions in `src/py/tests/unit/db/driver/test_contracts.py` (`len(tags) == 13`, `len(set(tags)) == 13`, `set(tags) == set(range(1, 14))`) and any scheme/config registry list in `src/py/tests/unit/db/test_registry.py`.
- Follow R5 ordering, no `PLC0415`, no `BLE001`/`S110`/`S112`, Google-style docstrings, and no inline `#` comments.

## Test Matrix

| Case | Expected Result |
| --- | --- |
| `import vertebra.db.adapters.databricks` | Succeeds without importing `vertebra._databricks` |
| `SCHEME_REGISTRY["databricks"]` | `DatabricksConfig` |
| `DatabaseRegistry.parse_url("databricks://...")` | `DatabricksConfig` with host and `http_path` |
| Driver builders | Resolve `SyncDatabricksDriver` and `AsyncDatabricksDriver` lazily |
| Dialect tag and registry tests | Pass with 13 dialect tags |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/adapters/databricks/test_registry.py src/py/tests/unit/db/driver/test_contracts.py src/py/tests/unit/db/test_registry.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/databricks/ src/py/vertebra/db/registry.py src/py/tests/unit/db/adapters/databricks/test_registry.py
uv run --no-sync mypy src/py/vertebra/db/adapters/databricks/ src/py/vertebra/db/registry.py
```

## Acceptance Criteria

- The adapter package imports without the native extension.
- `databricks://` URLs dispatch to `DatabricksConfig`.
- `pytest`, `ruff check`, and `mypy` exit `0`.

[^bigquery-driver]: `src/py/vertebra/db/adapters/bigquery/driver.py` — Reference re-export module.
[^bigquery-init]: `src/py/vertebra/db/adapters/bigquery/__init__.py` — Reference `lazy_exports` package root.
[^registry]: `src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES` — URL scheme dispatch registry.
[^cleanup-tests]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Post-cleanup `test_contracts.py` and `test_registry.py` layout.
