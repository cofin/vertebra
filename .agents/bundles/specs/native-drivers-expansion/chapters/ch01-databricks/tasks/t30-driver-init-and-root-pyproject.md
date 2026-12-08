---
type: Task
id: "ch01-databricks:t30"
chapter_id: ch01-databricks
title: "Re-export dialect tag and wire root pyproject.toml"
description: "Export DATABRICKS_DIALECT_TAG from vertebra.db.driver and add the databricks extra, uv source, core wheel stub exclusion, and bumpversion entries to pyproject.toml."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch01-databricks:t29"
read_set:
  - "src/py/vertebra/db/driver/__init__.py:39-105"
  - "src/py/vertebra/db/driver/__init__.py:160-185"
  - "pyproject.toml:126-162"
  - "pyproject.toml:279-330"
  - "pyproject.toml:418-600"
files:
  - src/py/vertebra/db/driver/__init__.py
  - pyproject.toml
  - uv.lock
tests: []
estimated_loc: 55
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: driver-init
    resource: src/py/vertebra/db/driver/__init__.py
    title: "Dialect tag lazy exports"
  - id: root-pyproject
    resource: pyproject.toml
    title: "Extras, uv sources, maturin excludes, and bumpversion blocks"
  - id: check-extras
    resource: tools/scripts/check_extras.py
    title: "Bidirectional optional-import and extras validator"
tags:
  - databricks
  - packaging
  - python
---

# Re-export dialect tag and wire root pyproject.toml

## Objective & Scope Boundary

Export `DATABRICKS_DIALECT_TAG` from `vertebra.db.driver` [^driver-init] and register `vertebra-databricks` in root `pyproject.toml` (`REQ-01`, `REQ-04`, `REQ-05`) [^root-pyproject] [^check-extras].

`Makefile`, CI workflows, and sibling manifests are out of scope.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/__init__.py:39-105` — `TYPE_CHECKING` imports and `__all__` [^driver-init].
- `src/py/vertebra/db/driver/__init__.py:160-185` — `_EXPORT_MAP` tag entries.
- `pyproject.toml:126-162` — `[project.optional-dependencies]` [^root-pyproject].
- `pyproject.toml:279-330` — `[tool.uv.sources]` and `[tool.maturin].exclude`.
- `pyproject.toml:418-600` — `[tool.bumpversion]` and its `files` entries.

## Contracts & Edge Cases

- `driver/__init__.py`: add `DATABRICKS_DIALECT_TAG` to `TYPE_CHECKING` imports, `__all__` (sorted per `RUF022`), and `_EXPORT_MAP`, between `BIGQUERY_DIALECT_TAG` and `DATAFUSION_DIALECT_TAG`.
- `pyproject.toml`, with `<current>` meaning `[tool.bumpversion].current_version`:
  - `databricks = ["vertebra-databricks==<current>"]` under optional dependencies.
  - `vertebra-databricks = { path = "src/rs/vertebra-databricks", editable = true }` under `[tool.uv.sources]`.
  - `{ path = "src/py/vertebra/_databricks.pyi", format = "wheel" }` under `[tool.maturin].exclude`.
  - Three `[[tool.bumpversion.files]]` entries: root `vertebra-databricks=={current_version}`, crate `version = "{current_version}"`, crate `vertebra-core=={current_version}`.
- Refresh `uv.lock` with `uv lock`.

## Test Matrix

| Check | Expected Result |
| --- | --- |
| `check_extras.py` | Exits `0` [^check-extras] |
| `check_package_metadata.py` | Exits `0` |
| `from vertebra.db.driver import DATABRICKS_DIALECT_TAG` | `13` |
| `databricks` extra pin | Equals `vertebra-databricks==<current>` read from `pyproject.toml` |

## Verification

```bash
uv lock
uv run --no-sync python tools/scripts/check_extras.py
uv run --no-sync python tools/scripts/check_package_metadata.py
uv run --no-sync python -c "import tomllib, pathlib; d = tomllib.loads(pathlib.Path('pyproject.toml').read_text()); v = d['tool']['bumpversion']['current_version']; assert d['project']['optional-dependencies']['databricks'] == [f'vertebra-databricks=={v}']"
uv run --no-sync python -c "from vertebra.db.driver import DATABRICKS_DIALECT_TAG; assert DATABRICKS_DIALECT_TAG == 13"
```

## Acceptance Criteria

- `DATABRICKS_DIALECT_TAG` imports from `vertebra.db.driver` with `__all__` sorted per `RUF022`.
- Root `pyproject.toml` declares the extra, editable source, wheel exclusion, and three bumpversion entries.
- `check_extras.py` and `check_package_metadata.py` exit `0`.

[^driver-init]: `src/py/vertebra/db/driver/__init__.py` — Lazy driver exports.
[^root-pyproject]: `pyproject.toml` — Root package manifest.
[^check-extras]: `tools/scripts/check_extras.py` — Optional extras parity checker.
