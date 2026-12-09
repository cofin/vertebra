---
type: Task
id: "ch01-naming-sweep:t09"
chapter_id: ch01-naming-sweep
title: "Rename Python DB2 adapter classes to uppercase DB2* acronyms"
description: "Rename Db2Config, Db2Core, SyncDb2Driver, AsyncDb2Driver, SyncDb2Pool, AsyncDb2Pool, and _Db2* base protocols to DB2* across vertebra.db.adapters.db2, registry, wheel verification, and DB2 test suites."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: characterization
depends_on:
  - "ch01-naming-sweep:t01"
  - "ch01-naming-sweep:t05"
  - "ch01-naming-sweep:t15"
read_set:
  - "src/py/vertebra/db/adapters/db2/__init__.py:1-49"
  - "src/py/vertebra/db/adapters/db2/_base.py:1-140"
  - "src/py/vertebra/db/adapters/db2/config.py:25-60"
  - "src/py/vertebra/db/adapters/db2/config.py:100-120"
  - "src/py/vertebra/db/adapters/db2/core.py:15-50"
  - "src/py/vertebra/db/adapters/db2/_sync.py:1-145"
  - "src/py/vertebra/db/adapters/db2/_async.py:1-145"
  - "src/py/vertebra/db/adapters/db2/driver.py:1-13"
  - "src/py/vertebra/db/registry.py:45-135"
  - "tools/scripts/verify_wheels.py:215-245"
  - "src/rs/vertebra-db2/README.md:15-40"
files:
  - src/py/vertebra/db/adapters/db2/__init__.py
  - src/py/vertebra/db/adapters/db2/_base.py
  - src/py/vertebra/db/adapters/db2/config.py
  - src/py/vertebra/db/adapters/db2/core.py
  - src/py/vertebra/db/adapters/db2/_sync.py
  - src/py/vertebra/db/adapters/db2/_async.py
  - src/py/vertebra/db/adapters/db2/driver.py
  - src/py/vertebra/db/registry.py
  - src/rs/vertebra-db2/README.md
  - tools/scripts/verify_wheels.py
tests:
  - src/py/tests/unit/db/adapters/db2/test_config.py
  - src/py/tests/unit/db/adapters/db2/test_core.py
  - src/py/tests/unit/db/adapters/db2/test_driver.py
  - src/py/tests/unit/db/test_optional_driver_wheels.py
  - src/py/tests/integration/conftest.py
  - src/py/tests/integration/db/test_db2_native.py
estimated_loc: 240
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-db2-cfg
    resource: src/py/vertebra/db/adapters/db2/config.py
    title: "DB2 adapter configuration"
  - id: src-db2-base
    resource: src/py/vertebra/db/adapters/db2/_base.py
    title: "DB2 shared driver base and protocols"
  - id: src-db-reg
    resource: src/py/vertebra/db/registry.py
    title: "Database driver registry"
tags:
  - naming
  - python
  - db2
  - database
---

# Task t09 — Rename Python DB2 adapter classes to uppercase DB2* acronyms

## Objective & Scope Boundary

Rename all Python DB2 adapter classes from `Db2*` to `DB2*` across `src/py/vertebra/db/adapters/db2/` [^src-db2-cfg] [^src-db2-base], `src/py/vertebra/db/registry.py` [^src-db-reg], `tools/scripts/verify_wheels.py`, `src/rs/vertebra-db2/README.md`, and DB2 unit and integration test files with zero aliases. Leave `test_driver_conformance.py` for `t10` and `test_registry.py` for `t12`.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/db2/__init__.py:1-49` and `driver.py:1-13` — package exports and lazy map.
- `src/py/vertebra/db/adapters/db2/_base.py:1-140` — `_Db2ClientShape`, `_Db2PoolShape`, `_Db2DriverBase`.
- `src/py/vertebra/db/adapters/db2/config.py:25-60` and `100-120` — `Db2Config`, `sync_driver_name`, `async_driver_name`, `__repr__`, and validation error messages.
- `src/py/vertebra/db/adapters/db2/core.py:15-50` — `Db2Core` and `_db2` native client/pool references.
- `src/py/vertebra/db/adapters/db2/_{sync,async}.py:1-145` — `SyncDb2Pool`, `AsyncDb2Pool`, `SyncDb2Driver`, `AsyncDb2Driver`, and native imports from `t05`.
- `src/py/vertebra/db/registry.py:45-135` — driver union types.
- `tools/scripts/verify_wheels.py:215-245` — wheel smoke-test import snippet for DB2 adapter classes.
- `src/rs/vertebra-db2/README.md:15-40` — driver table.

## Contracts & Edge Cases

- Rename all DB2 adapter classes with zero aliases:
  - `Db2Config` -> `DB2Config` (including `sync_driver_name = "SyncDB2Driver"`, `async_driver_name = "AsyncDB2Driver"`, `__repr__`, and validation message prefixes `"DB2Config.*"`).
  - `Db2Core` -> `DB2Core`
  - `SyncDb2Driver` -> `SyncDB2Driver`, `AsyncDb2Driver` -> `AsyncDB2Driver`
  - `SyncDb2Pool` -> `SyncDB2Pool`, `AsyncDb2Pool` -> `AsyncDB2Pool`
  - `_Db2DriverBase` -> `_DB2DriverBase`, `_Db2ClientShape` -> `_DB2ClientShape`, `_Db2PoolShape` -> `_DB2PoolShape`
- Update imports from `vertebra._db2` to the `SyncDB2*`/`AsyncDB2*` classes renamed in `t05`.
- Update `tools/scripts/verify_wheels.py:222,235,236` so the wheel smoke check imports `AsyncDB2Driver`, `DB2Config`, and `SyncDB2Driver`.
- Update `test_config.py`, `test_core.py`, `test_driver.py`, `test_optional_driver_wheels.py`, `integration/conftest.py`, and `integration/db/test_db2_native.py` assertions (including error message checks on `DB2Config.*`).

## Test Matrix

- All DB2 unit tests (`test_config.py`, `test_core.py`, `test_driver.py`) and optional wheel tests (`test_optional_driver_wheels.py`).
- Ruff and Mypy check across `db/adapters/db2/` and `db/registry.py`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/adapters/db2/ src/py/tests/unit/db/test_optional_driver_wheels.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/db2/ src/py/vertebra/db/registry.py tools/scripts/verify_wheels.py
```

## Acceptance Criteria

- Zero occurrences of `Db2Config`, `Db2Core`, `SyncDb2*`, `AsyncDb2*`, or `_Db2*` remain in `src/py/vertebra/db/adapters/db2/`, `db/registry.py`, `verify_wheels.py`, or owned tests.
- `DB2Config.sync_driver_name == "SyncDB2Driver"` and `DB2Config.async_driver_name == "AsyncDB2Driver"`.
- All verification commands exit `0`.

[^src-db2-cfg]: `src/py/vertebra/db/adapters/db2/config.py` — DB2 adapter configuration.
[^src-db2-base]: `src/py/vertebra/db/adapters/db2/_base.py` — DB2 shared driver base and protocols.
[^src-db-reg]: `src/py/vertebra/db/registry.py` — Database driver registry.

## Notes & Discoveries

- Renamed all DB2 adapter classes (`DB2Config`, `DB2Core`, `SyncDB2Driver`, `AsyncDB2Driver`, `SyncDB2Pool`, `AsyncDB2Pool`, `_DB2DriverBase`, `_DB2ClientShape`, `_DB2PoolShape`), `vertebra._db2` native references, validation message prefixes (`DB2Config.*`), pool closed error messages (`SyncDB2Pool is closed` / `AsyncDB2Pool is closed`), `verify_wheels.py` preinstall probe (lines 222, 224, 235, 236), `src/rs/vertebra-db2/README.md`, and all declared unit/integration test files with zero compatibility aliases.
- Left `Db2SyncConfig` / `Db2AsyncConfig` in `src/rs/vertebra-db2/README.md:26` and third-party `pytest_databases.docker.db2.Db2Service` in `src/py/tests/integration/conftest.py` unchanged (out of scope / external package).
- `uv run --no-sync` required `UV_CACHE_DIR=/tmp/uv-cache` (and `RUFF_CACHE_DIR`/`--cache-dir` under `/tmp`) inside the sandbox because `~/.cache/uv` is read-only.
- Unfiltered `src/py/tests/unit/db/test_optional_driver_wheels.py` had 1 unrelated pre-existing failure (`test_vertebra_mysql_runtime_module_surface`) because the checkout's pre-existing `src/py/vertebra/_mysql.cpython-312-x86_64-linux-gnu.so` (Dec 8) was built without `--features test-server` (`DEV_EXT_FLAGS_mysql`); all 96 other wheel tests (including all 9 DB2 tests) and all 104 DB2 adapter unit tests passed. Rebuilding extensions via chapter-end `make dev` resolves `_mysql`.
- Live DB2 integration tests (`src/py/tests/integration/db/test_db2_native.py`) require a live DB2 container/DSN and were verified via static checks (`ruff`, `mypy`, `pyright`) and `pytest --collect-only` (10 tests collected).
- Full repo-wide `make lint` was deferred to chapter closeout to avoid auto-fixing files concurrently edited by sibling Step 3 workers (`t07`, `t08`); targeted `ruff check`, `ruff format --check`, `mypy`, `pyright`, and `mypy.stubtest vertebra._db2` all passed with 0 errors across all 16 owned files.
