---
type: Task
id: "ch02-mongodb:t29"
chapter_id: ch02-mongodb
title: "Export adapters/mongodb package and register MongoDBConfig in DatabaseRegistry"
description: "Create driver.py and __init__.py for adapters/mongodb, register MongoDBConfig in registry.py, and update the dialect tag count test."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t26"
  - "ch02-mongodb:t28"
read_set:
  - "src/py/vertebra/db/adapters/redis/driver.py:1-11"
  - "src/py/vertebra/db/adapters/redis/__init__.py:1-77"
  - "src/py/vertebra/db/registry.py:17-134"
  - "src/py/tests/unit/db/test_db_unified_driver_contracts.py:1203-1215"
files:
  - src/py/vertebra/db/adapters/mongodb/driver.py
  - src/py/vertebra/db/adapters/mongodb/__init__.py
  - src/py/vertebra/db/registry.py
tests:
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
estimated_loc: 120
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
  - id: redis-init
    resource: src/py/vertebra/db/adapters/redis/__init__.py
    title: "lazy_exports adapter package convention"
  - id: registry
    resource: src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES
    title: "Config class tuple and AnyDatabaseConfig union"
  - id: unified-contracts
    resource: src/py/tests/unit/db/test_db_unified_driver_contracts.py
    title: "Dialect tag count and uniqueness check"
tags:
  - python
  - mongodb
  - registry
---

# t29 — Export `adapters/mongodb` package and register `MongoDBConfig` in `DatabaseRegistry`

## Objective & Scope Boundary

Finish `vertebra.db.adapters.mongodb` with `driver.py` and a lazy `__init__.py` [^redis-init]. Add `MongoDBConfig`, `SyncMongoDBDriver`, and `AsyncMongoDBDriver` to `registry.py` (`AnyDatabaseConfig`, `AnyDatabaseDriver`, `AnySyncDatabaseDriver`, `REGISTERED_CONFIG_TYPES`) [^registry]. Raise the tag count in `test_db_unified_driver_contracts.py` from `13` (after `ch01-databricks`) to `14` [^unified-contracts].

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/redis/driver.py:1-11` — Driver re-export module.
- `src/py/vertebra/db/adapters/redis/__init__.py:1-77` — `__lazy_modules__`, `_EXPORT_MAP`, `lazy_exports`.
- `src/py/vertebra/db/registry.py:17-134` — Imports, type aliases, `REGISTERED_CONFIG_TYPES`.
- `src/py/tests/unit/db/test_db_unified_driver_contracts.py:1203-1215` — Tag count assertion.

## Contracts & Edge Cases

- `driver.py` re-exports `AsyncMongoDBDriver` and `SyncMongoDBDriver`.
- `__init__.py` lazily exports `AsyncMongoDBDriver`, `MongoDBConfig`, `SyncMongoDBDriver`, `bson_size`, `bson_type_name`, `decode_bson`, `encode_bson`, `is_documentdb_host`, `is_mongodb_auth_error`, and `redact_mongodb_url`.
- Importing the package or `MongoDBConfig` never imports `vertebra._mongodb`.
- `registry.py` gets no `isinstance(config, MongoDBConfig)` branches; `test_db_capabilities_and_purity_gates.py` forbids per-engine branches.
- `SCHEME_REGISTRY` maps `mongodb` and `mongodb+srv` automatically from `REGISTERED_CONFIG_TYPES`.
- In `test_db_unified_driver_contracts.py`, expect `14` tags equal to `set(range(1, 15))`, and add `test_mongodb_registry_url_dispatch` for both schemes.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| Lazy import | Import the package with `vertebra._mongodb` blocked | Succeeds |
| Scheme dispatch | `DatabaseRegistry.parse_url` for both schemes | `MongoDBConfig`, tag `14` |
| Tag uniqueness | Tag test | `14` tags, `set(range(1, 15))` |
| Registry purity | `test_db_capabilities_and_purity_gates.py` | Passes |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_db_unified_driver_contracts.py src/py/tests/unit/db/test_db_capabilities_and_purity_gates.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/mongodb src/py/vertebra/db/registry.py src/py/tests/unit/db/test_db_unified_driver_contracts.py
uv run --no-sync mypy src/py/vertebra/db/adapters/mongodb src/py/vertebra/db/registry.py
```

## Acceptance Criteria

- [ ] `driver.py` and `__init__.py` follow the `adapters/redis` lazy export convention.
- [ ] `DatabaseRegistry.parse_url` resolves both schemes to `MongoDBConfig`.
- [ ] Tag and purity tests pass; `ruff check` and `mypy` exit `0`.

[^redis-init]: `src/py/vertebra/db/adapters/redis/__init__.py` — Lazy export package convention.
[^registry]: `src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES` — Config registry tuple.
[^unified-contracts]: `src/py/tests/unit/db/test_db_unified_driver_contracts.py` — Dialect tag uniqueness test.
