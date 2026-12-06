---
type: Task
id: "ch02-mongodb:t22"
chapter_id: ch02-mongodb
title: "Register MONGODB_DIALECT_TAG = 14 in _common.py and driver/__init__.py"
description: "Add MONGODB_DIALECT_TAG = 14 to vertebra.db.driver._common and lazily re-export it from vertebra.db.driver."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: static_validation
depends_on: []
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
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T22:00:00Z"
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

# t22 — Register `MONGODB_DIALECT_TAG = 14` in `_common.py` and `driver/__init__.py`

## Objective & Scope Boundary

Define `MONGODB_DIALECT_TAG: Final[int] = 14` in `_common.py` and add it to `TYPE_CHECKING`, `__all__`, and `_EXPORT_MAP` in `driver/__init__.py` [^driver-common] [^driver-init]. The only prerequisite is `ch01-databricks` (`DATABRICKS_DIALECT_TAG = 13`), so this task starts in parallel with `t01` [^root-spec]. `registry.py` changes live in `t29`.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/_common.py:25-55` — `__all__` and sequential tag constants.
- `src/py/vertebra/db/driver/__init__.py:39-55` — `TYPE_CHECKING` imports.
- `src/py/vertebra/db/driver/__init__.py:85-105` — Sorted `__all__`.
- `src/py/vertebra/db/driver/__init__.py:160-180` — `_EXPORT_MAP`.

## Contracts & Edge Cases

- Place `MONGODB_DIALECT_TAG: Final[int] = 14` right after `DATABRICKS_DIALECT_TAG`.
- Insert `"MONGODB_DIALECT_TAG"` alphabetically in both `__all__` tuples and in `_EXPORT_MAP` as `("vertebra.db.driver._common", "MONGODB_DIALECT_TAG")`.
- No config class uses tag `14` yet, so `test_db_unified_driver_contracts.py` keeps passing until `t29` registers `MongoDBConfig`.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| Direct import | `from vertebra.db.driver._common import MONGODB_DIALECT_TAG` | `14` |
| Lazy re-export | `from vertebra.db.driver import MONGODB_DIALECT_TAG` | `14`, listed in `__all__` |

## Verification

```bash
uv run --no-sync python -c 'from vertebra.db.driver import MONGODB_DIALECT_TAG; from vertebra.db.driver._common import MONGODB_DIALECT_TAG as T; assert MONGODB_DIALECT_TAG == T == 14'
uv run --no-sync ruff check src/py/vertebra/db/driver/_common.py src/py/vertebra/db/driver/__init__.py
uv run --no-sync mypy src/py/vertebra/db/driver/_common.py src/py/vertebra/db/driver/__init__.py
uv run --no-sync pytest src/py/tests/unit/db/test_db_unified_driver_contracts.py -q --tb=short
```

## Acceptance Criteria

- [ ] `MONGODB_DIALECT_TAG == 14` from both import paths.
- [ ] `__all__` and `_EXPORT_MAP` stay sorted.
- [ ] `ruff check`, `mypy`, and the unified contract tests pass.

[^driver-common]: `src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig` — Dialect tag constants.
[^driver-init]: `src/py/vertebra/db/driver/__init__.py` — Lazy re-export map.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-04 dialect tag assignment.
