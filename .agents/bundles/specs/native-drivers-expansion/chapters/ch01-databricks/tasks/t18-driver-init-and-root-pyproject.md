---
type: Task
id: "ch01-databricks:t18"
chapter_id: ch01-databricks
title: "Re-export dialect tag and wire root pyproject.toml"
description: "Export DATABRICKS_DIALECT_TAG from vertebra.db.driver and add the databricks extra, uv source, maturin exclusion, and bumpversion entries to pyproject.toml."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch01-databricks:t17"
read_set:
  - "src/py/vertebra/db/driver/__init__.py:39-105"
  - "src/py/vertebra/db/driver/__init__.py:160-185"
  - "pyproject.toml:126-162"
  - "pyproject.toml:279-324"
  - "pyproject.toml:451-595"
files:
  - src/py/vertebra/db/driver/__init__.py
  - pyproject.toml
  - uv.lock
tests: []
estimated_loc: 55
plan_revision: 2
plan_commit: 1e737c47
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
    title: "Optional dependencies, uv sources, maturin excludes, and bumpversion blocks"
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

Re-export `DATABRICKS_DIALECT_TAG` in `src/py/vertebra/db/driver/__init__.py` and register `vertebra-databricks` in root `pyproject.toml` so `check_extras.py`, `check_package_metadata.py`, and core wheel stub exclusions stay consistent (`REQ-01`, `REQ-04`, `REQ-05`).

Do not touch `Makefile`, CI workflows, or sibling `pyproject.toml` files here.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/__init__.py:39-105` — `TYPE_CHECKING` imports and `__all__`.
- `src/py/vertebra/db/driver/__init__.py:160-185` — `_EXPORT_MAP` entries for dialect tags.
- `pyproject.toml:126-162` — `[project.optional-dependencies]` companion extras.
- `pyproject.toml:279-324` — `[tool.uv.sources]` and `[tool.maturin].exclude`.
- `pyproject.toml:451-595` — Three `[[tool.bumpversion.files]]` sections.

## Contracts & Edge Cases

- `src/py/vertebra/db/driver/__init__.py`: add `DATABRICKS_DIALECT_TAG` in `TYPE_CHECKING`, `__all__`, and `_EXPORT_MAP` (sorted alphabetically beside `BIGQUERY_DIALECT_TAG` and `DATAFUSION_DIALECT_TAG`).
- `pyproject.toml`:
  - Under `[project.optional-dependencies]`: add `databricks = ["vertebra-databricks==0.10.0"]`.
  - Under `[tool.uv.sources]`: add `vertebra-databricks = { path = "src/rs/vertebra-databricks", editable = true }`.
  - Under `[tool.maturin].exclude`: add `{ path = "src/py/vertebra/_databricks.pyi", format = "wheel" }`.
  - Under `[[tool.bumpversion.files]]`: add all 3 blocks:
    1. `pyproject.toml` (`vertebra-databricks=={current_version}` -> `vertebra-databricks=={new_version}`)
    2. `src/rs/vertebra-databricks/pyproject.toml` (`version = "{current_version}"` -> `version = "{new_version}"`)
    3. `src/rs/vertebra-databricks/pyproject.toml` (`vertebra-core=={current_version}` -> `vertebra-core=={new_version}`)
- `uv.lock`: refresh cleanly via `uv lock` so CI `uv sync --frozen --no-install-local --all-extras` stays green.

## Test Matrix

| Check | Expected Result |
| --- | --- |
| `check_extras.py` | Exits `0` with bidirectional parity for `databricks` |
| `check_package_metadata.py` | Exits `0` across root and all 13 companion manifests |
| `from vertebra.db.driver import DATABRICKS_DIALECT_TAG` | Returns `13` |

## Verification

Run the extras parity validator, package metadata validator, and import assertion.

```bash
uv lock
uv run --no-sync python tools/scripts/check_extras.py
uv run --no-sync python tools/scripts/check_package_metadata.py
uv run --no-sync python -c "from vertebra.db.driver import DATABRICKS_DIALECT_TAG; assert DATABRICKS_DIALECT_TAG == 13"
```

## Acceptance Criteria

- `DATABRICKS_DIALECT_TAG` imports cleanly from `vertebra.db.driver`.
- Root `pyproject.toml` declares the `databricks` extra, editable `uv` source, wheel-excluded `_databricks.pyi`, and all 3 `bumpversion` blocks.
- Both `check_extras.py` and `check_package_metadata.py` exit `0`.

[^driver-init]: `src/py/vertebra/db/driver/__init__.py` — Lazy driver exports.
[^root-pyproject]: `pyproject.toml` — Root package manifest.
[^check-extras]: `tools/scripts/check_extras.py` — Optional extras parity checker.
