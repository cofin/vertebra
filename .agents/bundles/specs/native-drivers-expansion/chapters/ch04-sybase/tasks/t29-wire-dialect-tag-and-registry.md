---
type: Task
id: "ch04-sybase:t29"
chapter_id: ch04-sybase
title: "Wire SYBASE_DIALECT_TAG = 16 in _common.py and registry.py"
description: "Export SYBASE_DIALECT_TAG = 16 from _common.py, register SybaseConfig in registry.py for sybase:// and sybases:// URL dispatch, and run all Python Sybase unit tests."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t28"
read_set:
  - "src/py/vertebra/db/driver/_common.py:25-56"
  - "src/py/vertebra/db/registry.py:17-135"
files:
  - src/py/vertebra/db/registry.py
tests:
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
estimated_loc: 35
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
    title: "Dialect tag exports in _common.py"
  - id: registry
    resource: src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES
    title: "DatabaseRegistry config tuple and type aliases"
tags:
  - sybase
  - wiring
  - python
  - registry
---

# Wire `SYBASE_DIALECT_TAG = 16` in `_common.py` and `registry.py`

## Objective & Scope Boundary

Register `SybaseConfig` and its sync/async driver type aliases in `src/py/vertebra/db/registry.py`, update `src/py/tests/unit/db/test_db_unified_driver_contracts.py` (`16` dialect tags), and execute the full `test_sybase_*.py` Python unit suite plus Mypy (`SYBASE_DIALECT_TAG = 16` is already defined in `_common.py` and re-exported in `driver/__init__.py` by `t18`).

## Bounded Read Manifest

- `src/py/vertebra/db/driver/_common.py:25-56`
- `src/py/vertebra/db/registry.py:17-135`

## Contracts & Edge Cases

- `src/py/tests/unit/db/test_db_unified_driver_contracts.py`: update dialect tag assertions to `len(tags) == 16`, `len(set(tags)) == 16`, and `set(tags) == set(range(1, 17))`.
- `src/py/vertebra/db/registry.py`:
  - Import `SybaseConfig` from `vertebra.db.adapters.sybase.config`.
  - Under `if TYPE_CHECKING:`, import `AsyncSybaseDriver` and `SyncSybaseDriver` from `vertebra.db.adapters.sybase.driver`.
  - Include `SybaseConfig` in `AnyDatabaseConfig`, `AsyncSybaseDriver` in `AnyDatabaseDriver`, `SyncSybaseDriver` in `AnySyncDatabaseDriver`, and `SybaseConfig` in `REGISTERED_CONFIG_TYPES`.
  - Add matching `@overload` annotations if `provide_driver` / `get_shared_driver` declare per-config overloads.
  - Verify `SCHEME_REGISTRY["sybase"] is SybaseConfig` and `SCHEME_REGISTRY["sybases"] is SybaseConfig`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Dialect tag uniqueness | All `*_DIALECT_TAG` values in `_common.py` | Distinct integers `1` through `16` |
| URL scheme dispatch | `DatabaseRegistry.parse_url("sybase://sa:pw@h/db")` | Returns `SybaseConfig` (`port=5000`, `tls_mode="disable"`) |
| Secure scheme dispatch | `DatabaseRegistry.parse_url("sybases://sa:pw@h/db")` | Returns `SybaseConfig` (`tls_mode="verify-full"`) |
| Adapter unit suites | `test_sybase_{config,sync_driver,async_driver}.py` | All pass with zero skips |

## Verification

Run Python Sybase unit tests, verify URL dispatch, and type-check the adapter package.

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_sybase_config.py src/py/tests/unit/db/test_sybase_sync_driver.py src/py/tests/unit/db/test_sybase_async_driver.py src/py/tests/unit/db/test_db_unified_driver_contracts.py -k "sybase or dialect_tag" -q --tb=short
uv run --no-sync python -c "from vertebra.db.registry import SCHEME_REGISTRY; from vertebra.db.adapters.sybase import SybaseConfig; assert SCHEME_REGISTRY['sybase'] is SybaseConfig and SCHEME_REGISTRY['sybases'] is SybaseConfig"
uv run --no-sync mypy src/py/vertebra/db/adapters/sybase src/py/vertebra/db/driver/_common.py src/py/vertebra/db/registry.py
```

## Acceptance Criteria

- [ ] `SYBASE_DIALECT_TAG` equals `16` and collides with no existing dialect tag.
- [ ] `SCHEME_REGISTRY` maps both `"sybase"` and `"sybases"` to `SybaseConfig`.
- [ ] All three `test_sybase_*.py` unit test files pass.
- [ ] Mypy passes with zero errors on touched files and `adapters/sybase`.
