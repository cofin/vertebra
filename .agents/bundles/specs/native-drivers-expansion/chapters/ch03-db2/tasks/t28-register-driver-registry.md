---
type: Task
id: "ch03-db2:t28"
chapter_id: ch03-db2
title: "Register Db2Config and drivers in the registry"
description: "Add Db2Config and the Db2 drivers to registry.py, update the dialect tag count assertion in db/driver/test_contracts.py and db/test_registry.py, and add db2/db2s URL dispatch tests."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t27"
read_set:
  - "src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES"
  - "src/py/tests/unit/db/driver/test_contracts.py::SPANGRES_DIALECT_TAG"
  - "src/py/tests/unit/db/test_registry.py"
files:
  - src/py/vertebra/db/registry.py
tests:
  - src/py/tests/unit/db/adapters/db2/test_config.py
  - src/py/tests/unit/db/driver/test_contracts.py
  - src/py/tests/unit/db/test_registry.py
estimated_loc: 60
plan_revision: 4
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: registry
    resource: src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES
    title: "URL scheme dispatch config tuple"
  - id: cleanup-test-layout
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/tasks/t49-native-drivers-test-paths.md
    title: "Post-cleanup per-engine and db/driver test path layout"
tags:
  - db2
  - python
  - registry
---

# Register `Db2Config` and drivers in the registry

## Objective & Scope Boundary

Edit only `src/py/vertebra/db/registry.py` among production files [^registry]. Update the dialect-tag assertion in `src/py/tests/unit/db/driver/test_contracts.py` and `src/py/tests/unit/db/test_registry.py`, and add dispatch tests to `src/py/tests/unit/db/adapters/db2/test_config.py` [^cleanup-test-layout]. `DB2_DIALECT_TAG` already exists (`t23`).

## Bounded Read Manifest

- `registry.py::REGISTERED_CONFIG_TYPES`
- The dialect tag list assertion next to `SPANGRES_DIALECT_TAG` in `src/py/tests/unit/db/driver/test_contracts.py`
- `src/py/tests/unit/db/test_registry.py`

## Contracts & Edge Cases

- `registry.py`: import `Db2Config`; under `TYPE_CHECKING` import `AsyncDb2Driver` and `SyncDb2Driver`; add them to `AnyDatabaseConfig`, `REGISTERED_CONFIG_TYPES`, `AnyDatabaseDriver`, and `AnySyncDatabaseDriver`, plus any overloads that list SQL configs.
- `src/py/tests/unit/db/driver/test_contracts.py`: import `DB2_DIALECT_TAG`, append it, and assert `len(tags) == 15` and `set(tags) == set(range(1, 16))` (Databricks `13` and MongoDB `14` land in earlier chapters).
- `src/py/tests/unit/db/test_registry.py` and `src/py/tests/unit/db/adapters/db2/test_config.py`: assert `SCHEME_REGISTRY["db2"] is Db2Config`, `SCHEME_REGISTRY["db2s"] is Db2Config`, and `DatabaseRegistry.parse_url` for both schemes and `?security=SSL`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Plain URL | `db2://u:p@h:50000/mydb` | `Db2Config`, TLS off. |
| TLS URL | `db2s://u:p@h:50001/mydb` | `Db2Config`, TLS on. |
| Security param | `db2://u:p@h/mydb?security=SSL` | TLS on, port `50001`. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/registry.py src/py/tests/unit/db/adapters/db2/test_config.py src/py/tests/unit/db/driver/test_contracts.py src/py/tests/unit/db/test_registry.py
uv run --no-sync pytest src/py/tests/unit/db/adapters/db2/test_config.py src/py/tests/unit/db/driver/test_contracts.py src/py/tests/unit/db/test_registry.py -k "db2 or dialect_tag" -q --tb=short
```

## Acceptance Criteria

- `db2://` and `db2s://` resolve through `SCHEME_REGISTRY` and `DatabaseRegistry.parse_url`.
- The dialect tag assertion covers tags `1..15`.

[^registry]: `src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES` — URL scheme dispatch config tuple.
[^cleanup-test-layout]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/tasks/t49-native-drivers-test-paths.md` — Post-cleanup per-engine and db/driver test path layout.
