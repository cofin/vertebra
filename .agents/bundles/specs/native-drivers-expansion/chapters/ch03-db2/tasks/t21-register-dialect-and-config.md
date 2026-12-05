---
type: Task
id: "ch03-db2:t21"
chapter_id: ch03-db2
title: "Register DB2_DIALECT_TAG = 15 and Db2Config in driver registry"
description: "Export DB2_DIALECT_TAG = 15 in _common.py, register Db2Config for db2/db2s in registry.py, and extend test_db2_config.py."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t20"
read_set:
  - "src/py/vertebra/db/driver/_common.py:25-56"
  - "src/py/vertebra/db/registry.py:17-134"
files:
  - src/py/vertebra/db/registry.py
tests:
  - src/py/tests/unit/db/test_db2_config.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
estimated_loc: 65
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-05T19:45:00Z"
commit: null
sources:
  - id: driver-common
    resource: src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig
    title: "Dialect tag constants and base config"
  - id: registry
    resource: src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES
    title: "URL scheme dispatch config tuple"
tags:
  - db2
  - python
  - registry
  - wiring
---

# Register `DB2_DIALECT_TAG = 15` and `Db2Config` in driver registry

## Objective & Scope Boundary

Wire `Db2Config`, `SyncDb2Driver`, and `AsyncDb2Driver` into `src/py/vertebra/db/registry.py` [^driver-common] [^registry], update the hardcoded dialect-tag count assertion in `src/py/tests/unit/db/test_db_unified_driver_contracts.py` (`15`), and append URL dispatch tests to `src/py/tests/unit/db/test_db2_config.py` (`DB2_DIALECT_TAG = 15` is already registered in `_common.py` and `driver/__init__.py` by `t16`).

## Bounded Read Manifest

- `src/py/vertebra/db/driver/_common.py:25-56`
- `src/py/vertebra/db/registry.py:17-134`

## Contracts & Edge Cases

- `src/py/tests/unit/db/test_db_unified_driver_contracts.py`: update dialect tag assertions to `len(tags) == 15`, `len(set(tags)) == 15`, and `set(tags) == set(range(1, 16))`.
- `registry.py`:
  - Import `Db2Config` from `vertebra.db.adapters.db2.config`.
  - Under `if TYPE_CHECKING:`, import `AsyncDb2Driver` and `SyncDb2Driver` from `vertebra.db.adapters.db2.driver`.
  - Add `Db2Config` to `AnyDatabaseConfig` and `REGISTERED_CONFIG_TYPES`.
  - Add `AsyncDb2Driver` to `AnyDatabaseDriver` and `SyncDb2Driver` to `AnySyncDatabaseDriver`.
  - Update any `@overload` signatures on `provide_driver` or `DatabaseRegistry` that mirror other SQL configs.
- `SCHEME_REGISTRY` automatically maps `"db2"` and `"db2s"` to `Db2Config` via `Db2Config.url_schemes`.
- `test_db2_config.py`: add tests confirming `DB2_DIALECT_TAG == 15`, `SCHEME_REGISTRY["db2"] is Db2Config`, `SCHEME_REGISTRY["db2s"] is Db2Config`, `DatabaseRegistry.parse_url("db2://...")`, and `DatabaseRegistry.parse_url("db2s://...")`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Dialect tag value | `DB2_DIALECT_TAG` | Equals `15` and is unique across all registered configs. |
| Plaintext URL dispatch | `DatabaseRegistry.parse_url("db2://u:p@h:50000/mydb")` | Returns `Db2Config` with `effective_tls_enabled is False`. |
| TLS URL dispatch | `DatabaseRegistry.parse_url("db2s://u:p@h:50000/mydb")` | Returns `Db2Config` with `effective_tls_enabled is True`. |
| IBM security param | `DatabaseRegistry.parse_url("db2://u:p@h/mydb?security=SSL")` | Returns `Db2Config` with `effective_tls_enabled is True`. |

## Verification

Run Ruff and targeted Db2 Python unit tests:

```bash
uv run --no-sync ruff check src/py/vertebra/db/driver/_common.py src/py/vertebra/db/registry.py src/py/tests/unit/db/test_db2_config.py
uv run --no-sync pytest src/py/tests/unit/db/test_db2_core.py src/py/tests/unit/db/test_db2_config.py src/py/tests/unit/db/test_db2_sync_driver.py src/py/tests/unit/db/test_db2_async_driver.py src/py/tests/unit/db/test_db_unified_driver_contracts.py -k "db2 or dialect_tag" -q --tb=short
```

## Acceptance Criteria

- `DB2_DIALECT_TAG == 15` is exported from `vertebra.db.driver._common`.
- `db2://` and `db2s://` resolve cleanly through `SCHEME_REGISTRY` and `DatabaseRegistry.parse_url`.
- All four offline Db2 adapter unit test files pass.

[^driver-common]: `src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig` — Dialect tag constants.
[^registry]: `src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES` — URL scheme registry tuple.
