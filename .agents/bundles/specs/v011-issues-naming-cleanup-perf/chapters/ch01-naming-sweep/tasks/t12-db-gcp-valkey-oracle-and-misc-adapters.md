---
type: Task
id: "ch01-naming-sweep:t12"
chapter_id: ch01-naming-sweep
title: "Rename Google Cloud Arrow views, async driver base, Oracle DRCP, Valkey RESP3, and internal module shapes"
description: "Rename ArrowStreamCapsuleProxy, ArrowArrayCapsuleProxy, ThreadOffloadAsyncDatabaseDriver, OracleDrcpConfig, _OracleNativePoolShape, _DatabricksNativeModule, _MongoDBNativeModule, Resp3Error, and Resp3Parser across vertebra.db and update test_registry.py."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: characterization
depends_on:
  - "ch01-naming-sweep:t04"
  - "ch01-naming-sweep:t09"
  - "ch01-naming-sweep:t10"
  - "ch01-naming-sweep:t11"
read_set:
  - "src/py/vertebra/db/driver/_gcp.py:1-90"
  - "src/py/vertebra/db/driver/_async.py:1-80"
  - "src/py/vertebra/db/driver/_resp.py:1-55"
  - "src/py/vertebra/db/driver/__init__.py:1-70"
  - "src/py/vertebra/db/__init__.py:1-85"
  - "src/py/vertebra/db/adapters/bigquery/core.py:15-40"
  - "src/py/vertebra/db/adapters/spanner/core.py:15-40"
  - "src/py/vertebra/db/adapters/oracle/config.py:20-55"
  - "src/py/vertebra/db/adapters/oracle/_base.py:30-60"
  - "src/py/vertebra/db/adapters/databricks/core.py:20-120"
  - "src/py/vertebra/db/adapters/mongodb/core.py:15-50"
  - "src/py/vertebra/db/adapters/valkey/__init__.py:1-45"
  - "src/py/vertebra/db/adapters/valkey/core.py:1-55"
  - "src/py/vertebra/extensions/sqlspec/adapters/oracle/config.py:1-45"
  - "src/py/tests/unit/db/test_registry.py:25-75"
  - "src/py/tests/unit/db/test_registry.py:645-680"
files:
  - src/py/vertebra/db/__init__.py
  - src/py/vertebra/db/driver/__init__.py
  - src/py/vertebra/db/driver/_gcp.py
  - src/py/vertebra/db/driver/_async.py
  - src/py/vertebra/db/driver/_resp.py
  - src/py/vertebra/db/adapters/bigquery/core.py
  - src/py/vertebra/db/adapters/spanner/core.py
  - src/py/vertebra/db/adapters/oracle/_base.py
  - src/py/vertebra/db/adapters/oracle/config.py
  - src/py/vertebra/db/adapters/databricks/core.py
  - src/py/vertebra/db/adapters/mongodb/core.py
  - src/py/vertebra/db/adapters/valkey/__init__.py
  - src/py/vertebra/db/adapters/valkey/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/config.py
tests:
  - src/py/tests/unit/db/test_registry.py
  - src/py/tests/unit/db/adapters/oracle/test_config.py
  - src/py/tests/unit/db/adapters/redis_valkey/test_driver.py
  - src/py/tests/unit/db/adapters/redis_valkey/test_resp3.py
estimated_loc: 130
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-driver-gcp
    resource: src/py/vertebra/db/driver/_gcp.py
    title: "Google Cloud Arrow stream and array views"
  - id: src-driver-async
    resource: src/py/vertebra/db/driver/_async.py
    title: "Delegated async database driver base"
  - id: src-driver-resp
    resource: src/py/vertebra/db/driver/_resp.py
    title: "Shared RESP3 driver error type"
tags:
  - naming
  - python
  - database
  - valkey
  - oracle
---

# Task t12 — Rename Google Cloud Arrow views, async driver base, Oracle DRCP, Valkey RESP3, and internal module shapes

## Objective & Scope Boundary

Rename remaining `vertebra.db` adapter and driver primitives across Google Cloud Arrow views [^src-driver-gcp], delegated async drivers [^src-driver-async], Valkey RESP3 [^src-driver-resp], Oracle DRCP/pool shapes, and Databricks/MongoDB module protocols with zero aliases. Update `test_registry.py` to also cover `DB2*` and `AWS*` assertions from `t09` and `t11`.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/_gcp.py:1-90` and `adapters/{bigquery,spanner}/core.py:15-40` — `ArrowStreamCapsuleProxy` and `ArrowArrayCapsuleProxy`.
- `src/py/vertebra/db/driver/_async.py:1-80`, `db/driver/__init__.py:1-70`, `db/__init__.py:1-85` — `ThreadOffloadAsyncDatabaseDriver`.
- `src/py/vertebra/db/driver/_resp.py:1-55` and `adapters/valkey/{__init__,core}.py` — `Resp3Error` and `Resp3Parser`.
- `src/py/vertebra/db/adapters/oracle/{config,_base}.py` and `extensions/sqlspec/adapters/oracle/config.py:1-45` — `OracleDrcpConfig` and `_OracleNativePoolShape`.
- `src/py/vertebra/db/adapters/{databricks,mongodb}/core.py` — `_DatabricksNativeModule` and `_MongoDBNativeModule` protocols and `cast(...)` strings.
- `src/py/tests/unit/db/test_registry.py:25-75,645-680` — registry assertions for `DB2*`, `AWS*`, and `DelegatedAsyncDatabaseDriver`.

## Contracts & Edge Cases

- Rename all 9 symbols with zero aliases:
  - `ArrowStreamCapsuleProxy` -> `ArrowStreamView`
  - `ArrowArrayCapsuleProxy` -> `ArrowArrayView`
  - `ThreadOffloadAsyncDatabaseDriver` -> `DelegatedAsyncDatabaseDriver`
  - `OracleDrcpConfig` -> `OracleDRCPConfig`
  - `_OracleNativePoolShape` -> `_OraclePoolShape`
  - `_DatabricksNativeModule` -> `_DatabricksModule` (update string `cast("_DatabricksModule", ...)` at lines `80`, `116`)
  - `_MongoDBNativeModule` -> `_MongoDBModule` (update string `cast("_MongoDBModule", ...)` at lines `178`, `190`, `201`, `207`)
  - `Resp3Error` -> `RESP3Error`
  - `Resp3Parser` -> `RESP3Parser`
- Update `test_registry.py` for `DB2Config`, `DB2Core`, `SyncDB2Driver`, `AsyncDB2Driver`, `SyncDB2Pool`, `AsyncDB2Pool`, `SyncAWSRDSDialer`, `AsyncAWSRDSDialer`, `SyncAWSAuroraDSQLDialer`, `AsyncAWSAuroraDSQLDialer`, and `DelegatedAsyncDatabaseDriver`.
- Keep all `__all__` tuples sorted alphabetically.

## Test Matrix

- Registry, Oracle config, and Redis/Valkey driver and RESP3 unit test suites.
- Ruff check on all touched database adapter modules.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_registry.py src/py/tests/unit/db/adapters/oracle/test_config.py src/py/tests/unit/db/adapters/redis_valkey/test_driver.py src/py/tests/unit/db/adapters/redis_valkey/test_resp3.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/ src/py/vertebra/extensions/sqlspec/adapters/oracle/config.py
```

## Acceptance Criteria

- Zero occurrences of the 9 old class names remain across `src/py/vertebra/db/`, `sqlspec/adapters/oracle/config.py`, or owned tests.
- All `test_registry.py` public-export assertions pass against the renamed DB2, AWS, and driver classes.
- All verification commands exit `0`.

## Notes & Discoveries

- Verified targeted checks (`ruff check`, `ruff format --check`, `mypy`, `pyright`, and `pytest` across declared tests and `bigquery/`, `spanner/`, `databricks/`, `mongodb/`, `oracle/` unit suites) with `UV_CACHE_DIR=/tmp/uv-cache` because `~/.cache/uv` is read-only inside the executor sandbox; deferred full workspace `make lint` to end-of-chapter verification so sibling uncommitted edits are not mutated.
- Remaining cross-file references outside `t12` ownership are owned by downstream tasks in `ch01-naming-sweep`: `src/py/tests/unit/extensions/sqlspec/test_cache_hit.py` (`t18`) and `docs/usage/databases.md` (`t23`).

[^src-driver-gcp]: `src/py/vertebra/db/driver/_gcp.py` — Google Cloud Arrow stream and array views.
[^src-driver-async]: `src/py/vertebra/db/driver/_async.py` — Delegated async database driver base.
[^src-driver-resp]: `src/py/vertebra/db/driver/_resp.py` — Shared RESP3 driver error type.
