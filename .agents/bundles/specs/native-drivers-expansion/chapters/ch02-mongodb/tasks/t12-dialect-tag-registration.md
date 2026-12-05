---
type: Task
id: "ch02-mongodb:t12"
chapter_id: ch02-mongodb
title: "Register MONGODB_DIALECT_TAG = 14 in _common.py and driver/__init__.py"
description: "Add MONGODB_DIALECT_TAG = 14 to vertebra.db.driver._common and lazily re-export it from vertebra.db.driver."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch02-mongodb:t11"
read_set:
  - "src/py/vertebra/db/driver/_common.py:25-55"
  - "src/py/vertebra/db/driver/__init__.py:39-55"
  - "src/py/vertebra/db/driver/__init__.py:85-105"
  - "src/py/vertebra/db/driver/__init__.py:160-180"
files:
  - src/py/vertebra/db/driver/_common.py
  - src/py/vertebra/db/driver/__init__.py
tests: []
estimated_loc: 15
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T19:41:06Z"
sources:
  - id: driver-common
    resource: src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig
    title: "Dialect tag constants and base database config"
  - id: driver-init
    resource: src/py/vertebra/db/driver/__init__.py
    title: "Lazy re-export map for dialect tags"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "REQ-04 dialect tag 14 assignment"
tags:
  - python
  - mongodb
  - registry
---

# t12 — Register `MONGODB_DIALECT_TAG = 14` in `_common.py` and `driver/__init__.py`

## Objective & Scope Boundary

Define `MONGODB_DIALECT_TAG: Final[int] = 14` in `src/py/vertebra/db/driver/_common.py` and add it to `TYPE_CHECKING`, `__all__`, and `_EXPORT_MAP` in `src/py/vertebra/db/driver/__init__.py` [^driver-common] [^driver-init]. This lands right after `DATABRICKS_DIALECT_TAG = 13` from `ch01-databricks` so `MongoDBConfig` in `t13` imports the constant cleanly [^root-spec]. Do not edit `registry.py` (`t16`) here.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/_common.py:25-55` — `__all__` tuple and sequential `*_DIALECT_TAG` constants.
- `src/py/vertebra/db/driver/__init__.py:39-55` — `TYPE_CHECKING` imports for dialect tags.
- `src/py/vertebra/db/driver/__init__.py:85-105` — Sorted `__all__` entries.
- `src/py/vertebra/db/driver/__init__.py:160-180` — `_EXPORT_MAP` lazy import targets.

## Contracts & Edge Cases

- Define `MONGODB_DIALECT_TAG: Final[int] = 14` directly after `DATABRICKS_DIALECT_TAG = 13` in `_common.py`.
- Insert `"MONGODB_DIALECT_TAG"` alphabetically in `__all__` in both `_common.py` and `driver/__init__.py`.
- Insert `"MONGODB_DIALECT_TAG": ("vertebra.db.driver._common", "MONGODB_DIALECT_TAG")` alphabetically in `_EXPORT_MAP`.
- Preserve zero inline `#` comments.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| Direct import | `from vertebra.db.driver._common import MONGODB_DIALECT_TAG` | Equals `14` |
| Lazy re-export | `from vertebra.db.driver import MONGODB_DIALECT_TAG` | Equals `14` and listed in `__all__` |
| Tag uniqueness | Compare against tags `1` through `13` | Strictly distinct integer `14` |

## Verification

```bash
# Confirm constant value and lazy export
uv run --no-sync python -c 'from vertebra.db.driver import MONGODB_DIALECT_TAG; from vertebra.db.driver._common import MONGODB_DIALECT_TAG as T; assert MONGODB_DIALECT_TAG == T == 14'

# Lint and type-check touched files
uv run --no-sync ruff check src/py/vertebra/db/driver/_common.py src/py/vertebra/db/driver/__init__.py
uv run --no-sync mypy src/py/vertebra/db/driver/_common.py src/py/vertebra/db/driver/__init__.py
```

## Acceptance Criteria

- [ ] `MONGODB_DIALECT_TAG` equals `14` in `_common.py` and `driver/__init__.py`.
- [ ] `__all__` and `_EXPORT_MAP` remain alphabetically ordered.
- [ ] `ruff check` and `mypy` exit `0`.

[^driver-common]: `src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig` — Dialect tag constants.
[^driver-init]: `src/py/vertebra/db/driver/__init__.py` — Lazy re-export map.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-04 dialect tag assignment.
