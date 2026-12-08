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
  - "ch02-mongodb:t28"
read_set:
  - "src/py/vertebra/db/adapters/redis/driver.py:1-11"
  - "src/py/vertebra/db/adapters/redis/__init__.py:1-77"
  - "src/py/vertebra/db/registry.py:17-134"
  - "src/py/tests/unit/db/driver/test_contracts.py::test_dialect_tags"
  - "src/py/tests/unit/db/test_registry.py"
files:
  - src/py/vertebra/db/adapters/mongodb/driver.py
  - src/py/vertebra/db/adapters/mongodb/__init__.py
  - src/py/vertebra/db/registry.py
tests:
  - src/py/tests/unit/db/driver/test_contracts.py
  - src/py/tests/unit/db/test_registry.py
estimated_loc: 120
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-06T03:45:00Z"
sources:
  - id: redis-init
    resource: src/py/vertebra/db/adapters/redis/__init__.py
    title: "lazy_exports adapter package convention"
  - id: registry
    resource: src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES
    title: "Config class tuple and AnyDatabaseConfig union"
  - id: contracts-move
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
    title: "Post-cleanup driver/test_contracts.py and test_registry.py locations"
tags:
  - python
  - mongodb
  - registry
---

# t29 — Export `adapters/mongodb` package and register `MongoDBConfig` in `DatabaseRegistry`

## Objective & Scope Boundary

Finish `vertebra.db.adapters.mongodb` with `driver.py` and a lazy `__init__.py` [^redis-init]. Add `MongoDBConfig`, `SyncMongoDBDriver`, and `AsyncMongoDBDriver` to `registry.py` (`AnyDatabaseConfig`, `AnyDatabaseDriver`, `AnySyncDatabaseDriver`, `REGISTERED_CONFIG_TYPES`) [^registry]. Raise the tag count in `src/py/tests/unit/db/driver/test_contracts.py` from `13` (after `ch01-databricks`) to `14` and add URL dispatch coverage in `src/py/tests/unit/db/test_registry.py` [^contracts-move].

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/redis/driver.py:1-11` — Driver re-export module.
- `src/py/vertebra/db/adapters/redis/__init__.py:1-77` — `__lazy_modules__`, `_EXPORT_MAP`, `lazy_exports`.
- `src/py/vertebra/db/registry.py:17-134` — Imports, type aliases, `REGISTERED_CONFIG_TYPES`.
- `src/py/tests/unit/db/driver/test_contracts.py::test_dialect_tags` — Tag count assertion.
- `src/py/tests/unit/db/test_registry.py` — Registry URL scheme dispatch tests.

## Contracts & Edge Cases

- `driver.py` re-exports `AsyncMongoDBDriver` and `SyncMongoDBDriver` with sorted `__all__` (`RUF022`).
- `__init__.py` lazily exports `AsyncMongoDBDriver`, `MongoDBConfig`, `SyncMongoDBDriver`, `bson_size`, `bson_type_name`, `decode_bson`, `encode_bson`, `is_documentdb_host`, `is_mongodb_auth_error`, and `redact_mongodb_url` (sorted `__all__`).
- Importing the package or `MongoDBConfig` never imports `vertebra._mongodb`.
- `registry.py` gets no `isinstance(config, MongoDBConfig)` branches; `src/py/tests/unit/test_import_boundaries.py` and `driver/test_capabilities.py` enforce registry purity.
- `SCHEME_REGISTRY` maps `mongodb` and `mongodb+srv` automatically from `REGISTERED_CONFIG_TYPES`.
- In `src/py/tests/unit/db/driver/test_contracts.py`, expect `14` tags equal to `set(range(1, 15))`.
- In `src/py/tests/unit/db/test_registry.py`, add `test_mongodb_registry_url_dispatch` for both `mongodb://` and `mongodb+srv://`.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| Lazy import | Import the package with `vertebra._mongodb` blocked | Succeeds |
| Scheme dispatch | `DatabaseRegistry.parse_url` for both schemes | `MongoDBConfig`, tag `14` |
| Tag uniqueness | `driver/test_contracts.py` tag test | `14` tags, `set(range(1, 15))` |
| Registry purity | `driver/test_capabilities.py` and `test_import_boundaries.py` | Passes |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/driver/test_contracts.py src/py/tests/unit/db/driver/test_capabilities.py src/py/tests/unit/db/test_registry.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/mongodb src/py/vertebra/db/registry.py src/py/tests/unit/db/driver/test_contracts.py src/py/tests/unit/db/test_registry.py
uv run --no-sync mypy src/py/vertebra/db/adapters/mongodb src/py/vertebra/db/registry.py
uv run --no-sync pyright src/py/vertebra/db/adapters/mongodb src/py/vertebra/db/registry.py
```

## Acceptance Criteria

- [ ] `driver.py` and `__init__.py` follow the `adapters/redis` lazy export convention with sorted `__all__`.
- [ ] `DatabaseRegistry.parse_url` resolves both schemes to `MongoDBConfig`.
- [ ] Contract, registry, and purity tests pass; `ruff check`, `mypy`, and `pyright` exit `0`.

[^redis-init]: `src/py/vertebra/db/adapters/redis/__init__.py` — Lazy export package convention.
[^registry]: `src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES` — Config registry tuple.
[^contracts-move]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Post-cleanup `driver/test_contracts.py` and `test_registry.py` locations.
