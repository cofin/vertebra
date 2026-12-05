---
type: Task
id: "ch02-mongodb:t16"
chapter_id: ch02-mongodb
title: "Export adapters/mongodb package and register MongoDBConfig in DatabaseRegistry"
description: "Create driver.py and __init__.py for adapters/mongodb, register MongoDBConfig in registry.py, and update the dialect tag count test."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t14"
  - "ch02-mongodb:t15"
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
estimated_loc: 110
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T19:41:06Z"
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

# t16 — Export `adapters/mongodb` package and register `MongoDBConfig` in `DatabaseRegistry`

## Objective & Scope Boundary

Finish the `vertebra.db.adapters.mongodb` package with `driver.py` and lazy `__init__.py` [^redis-init]. Add `MongoDBConfig`, `SyncMongoDBDriver`, and `AsyncMongoDBDriver` to `src/py/vertebra/db/registry.py` (`AnyDatabaseConfig`, `AnyDatabaseDriver`, `AnySyncDatabaseDriver`, `REGISTERED_CONFIG_TYPES`) [^registry]. Update the dialect tag count assertion in `test_db_unified_driver_contracts.py` from `13` (`ch01-databricks`) to `14` (`range(1, 15)`) and verify URL scheme dispatch for `mongodb://` and `mongodb+srv://` [^unified-contracts].

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/redis/driver.py:1-11` — Minimal driver re-export module.
- `src/py/vertebra/db/adapters/redis/__init__.py:1-77` — `__lazy_modules__`, `_EXPORT_MAP`, and `lazy_exports`.
- `src/py/vertebra/db/registry.py:17-134` — Imports, `TYPE_CHECKING`, type aliases, and `REGISTERED_CONFIG_TYPES`.
- `src/py/tests/unit/db/test_db_unified_driver_contracts.py:1203-1215` — Dialect tag count and uniqueness assertion.

## Contracts & Edge Cases

- `driver.py` exports `AsyncMongoDBDriver` and `SyncMongoDBDriver` with zero `# type: ignore[override]`.
- `__init__.py` lazily exports `AsyncMongoDBDriver`, `MongoDBConfig`, `SyncMongoDBDriver`, `bson_size`, `bson_type_name`, `decode_bson`, `encode_bson`, `is_documentdb_host`, `is_mongodb_auth_error`, and `redact_mongodb_url` via `lazy_exports`.
- Importing `vertebra.db.adapters.mongodb` or `MongoDBConfig` must NOT eagerly import `vertebra._mongodb` so core works when the extra is uninstalled.
- In `registry.py`, never add `isinstance(config, MongoDBConfig)` or `type(config) is MongoDBConfig` branches; `test_db_capabilities_and_purity_gates.py` forbids per-engine branches in `registry.py`.
- `SCHEME_REGISTRY` automatically maps both `"mongodb"` and `"mongodb+srv"` to `MongoDBConfig` from `REGISTERED_CONFIG_TYPES`.
- In `test_db_unified_driver_contracts.py`, update expected tag count from `13` to `14` (`set(range(1, 15))`) and add `test_mongodb_registry_url_dispatch` verifying both `mongodb://` and `mongodb+srv://` URLs.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| Lazy import | Import `vertebra.db.adapters.mongodb` with `vertebra._mongodb` absent | Succeeds without importing native extension |
| Scheme dispatch | `DatabaseRegistry.parse_url` for `mongodb://` and `mongodb+srv://` | Returns `MongoDBConfig` with `dialect_tag == 14` |
| Shared driver DI | `provide_driver(cfg, sync=True/False, registry=reg)` | Reuses sync/async driver per `pool_key()` and closes via `reg.aclose()` |
| Tag uniqueness | `test_dialect_tag_uniqueness_...` | `len(tags) == 14`, `set(tags) == set(range(1, 15))` |
| Registry purity | `test_db_capabilities_and_purity_gates.py` | Passes with zero per-engine `isinstance` checks |

## Verification

```bash
# Run unified driver contract and purity tests
uv run --no-sync pytest src/py/tests/unit/db/test_db_unified_driver_contracts.py src/py/tests/unit/db/test_db_capabilities_and_purity_gates.py -q --tb=short

# Lint and type-check touched files
uv run --no-sync ruff check src/py/vertebra/db/adapters/mongodb/driver.py src/py/vertebra/db/adapters/mongodb/__init__.py src/py/vertebra/db/registry.py src/py/tests/unit/db/test_db_unified_driver_contracts.py
uv run --no-sync mypy src/py/vertebra/db/adapters/mongodb src/py/vertebra/db/registry.py
```

## Acceptance Criteria

- [ ] `driver.py` and `__init__.py` match `adapters/redis` lazy export conventions.
- [ ] `DatabaseRegistry.parse_url` resolves both `mongodb://` and `mongodb+srv://` to `MongoDBConfig`.
- [ ] `test_db_unified_driver_contracts.py` asserts `14` unique tags (`1..14`) and passes alongside purity tests.
- [ ] `ruff check` and `mypy` exit `0`.

[^redis-init]: `src/py/vertebra/db/adapters/redis/__init__.py` — Lazy export package convention.
[^registry]: `src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES` — Config registry tuple.
[^unified-contracts]: `src/py/tests/unit/db/test_db_unified_driver_contracts.py` — Dialect tag uniqueness test.
