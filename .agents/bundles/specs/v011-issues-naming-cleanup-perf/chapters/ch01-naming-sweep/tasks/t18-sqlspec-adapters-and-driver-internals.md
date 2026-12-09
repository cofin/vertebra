---
type: Task
id: "ch01-naming-sweep:t18"
chapter_id: ch01-naming-sweep
title: "Rename SQLSpec BigQuery/Spanner connections and _Driver* cursor and row-source internals"
description: "Rename BigQueryConnectionShim, SpannerConnectionShim, _NativeSyncCursorContext, _NativeAsyncCursorContext, _VertebraSyncRowSource, and _VertebraAsyncRowSource across SQLSpec adapters and _driver modules."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: characterization
depends_on:
  - "ch01-naming-sweep:t12"
  - "ch01-naming-sweep:t14"
read_set:
  - "src/py/vertebra/extensions/sqlspec/_driver/__init__.py:1-65"
  - "src/py/vertebra/extensions/sqlspec/_driver/base.py:35-95"
  - "src/py/vertebra/extensions/sqlspec/_driver/contexts.py:15-95"
  - "src/py/vertebra/extensions/sqlspec/adapters/__init__.py:25-75"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/__init__.py:25-65"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/config.py:30-85"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/core.py:1-55"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/__init__.py:25-65"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/config.py:70-115"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/_typing.py:1-55"
files:
  - src/py/vertebra/extensions/sqlspec/_driver/__init__.py
  - src/py/vertebra/extensions/sqlspec/_driver/base.py
  - src/py/vertebra/extensions/sqlspec/_driver/contexts.py
  - src/py/vertebra/extensions/sqlspec/adapters/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/config.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/config.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py
  - src/py/tests/unit/extensions/sqlspec/test_cache_hit.py
estimated_loc: 75
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-sqlspec-driver-base
    resource: src/py/vertebra/extensions/sqlspec/_driver/base.py
    title: "SQLSpec driver row-source and cursor mixins"
  - id: src-sqlspec-bq
    resource: src/py/vertebra/extensions/sqlspec/adapters/bigquery/config.py
    title: "SQLSpec BigQuery adapter config"
  - id: src-sqlspec-spanner
    resource: src/py/vertebra/extensions/sqlspec/adapters/spanner/config.py
    title: "SQLSpec Spanner adapter config"
tags:
  - naming
  - python
  - sqlspec
  - gcp
---

# Task t18 — Rename SQLSpec BigQuery/Spanner connections and _Driver* cursor and row-source internals

## Objective & Scope Boundary

Rename `BigQueryConnectionShim` -> `BigQueryConnection` [^src-sqlspec-bq], `SpannerConnectionShim` -> `SpannerConnection` [^src-sqlspec-spanner], and the four `_Native*`/`_Vertebra*` driver context and row-source internals [^src-sqlspec-driver-base] across `extensions/sqlspec/{adapters,_driver}/`, plus update `DelegatedAsyncDatabaseDriver` (`t12`) in `test_cache_hit.py`. `TypeCodecRegistry` in `_driver/base.py` was already updated atomically in `t15`. Leave top-level `sqlspec/__init__.py`, `sqlspec/provider/`, `sqlspec/proxy.py`, and `sqlspec/events.py` for `t19`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/_driver/{__init__,base,contexts}.py` — `_NativeSyncCursorContext`, `_NativeAsyncCursorContext`, `_VertebraSyncRowSource`, and `_VertebraAsyncRowSource`.
- `src/py/vertebra/extensions/sqlspec/adapters/__init__.py` — adapter exports.
- `src/py/vertebra/extensions/sqlspec/adapters/bigquery/{__init__,config,core,driver}.py` — `BigQueryConnectionShim` and config dict entry at `config.py:73`.
- `src/py/vertebra/extensions/sqlspec/adapters/spanner/{__init__,_typing,config,core}.py` — `SpannerConnectionShim` and config dict entry at `config.py:104`.

## Contracts & Edge Cases

- Rename all 6 SQLSpec adapter/driver classes with zero aliases:
  - `BigQueryConnectionShim` -> `BigQueryConnection`
  - `SpannerConnectionShim` -> `SpannerConnection`
  - `_NativeSyncCursorContext` -> `_DriverSyncCursorContext`
  - `_NativeAsyncCursorContext` -> `_DriverAsyncCursorContext`
  - `_VertebraSyncRowSource` -> `_DriverSyncRowSource`
  - `_VertebraAsyncRowSource` -> `_DriverAsyncRowSource`
- Update reflection dictionaries:
  - `src/py/vertebra/extensions/sqlspec/adapters/bigquery/config.py:73`: `"BigQueryConnection": BigQueryConnection`.
  - `src/py/vertebra/extensions/sqlspec/adapters/spanner/config.py:104`: `"SpannerConnection": SpannerConnection`.
- Update `ThreadOffloadAsyncDatabaseDriver` -> `DelegatedAsyncDatabaseDriver` in `test_cache_hit.py` (note `TypeCodecRegistry` in `_driver/base.py` was already updated in `t15`).

## Test Matrix

- SQLSpec adapter contract, BigQuery, Spanner, and cache-hit unit tests.
- Ruff check across `extensions/sqlspec/_driver/` and `extensions/sqlspec/adapters/`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py src/py/tests/unit/extensions/sqlspec/test_cache_hit.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/_driver/ src/py/vertebra/extensions/sqlspec/adapters/
```

## Acceptance Criteria

- Zero occurrences of `*ConnectionShim`, `_Native*CursorContext`, or `_Vertebra*RowSource` remain in `extensions/sqlspec/{_driver,adapters}/` or owned tests.
- All verification commands exit `0`.

## Notes & Discoveries

- Repo-wide `make lint` was deferred to the coordinator's chapter check because `src/py/vertebra/extensions/sqlspec/__init__.py` and `src/py/tests/unit/extensions/sqlspec/test_config_generics.py` belong to pending `ch01-naming-sweep:t19` and still reference the retired `*ConnectionShim` names until `t19` executes.
- Targeted `ruff check`, `ruff format --check`, `mypy` (all 16 owned files), `pyright` (all 12 owned production files), and the 4 owned pytest suites (`520 passed`, including 6 new parameterized contract cases covering signature namespaces and zero aliases) all exited `0` (run with `UV_CACHE_DIR=/tmp/uv-cache` inside the sandbox where `~/.cache/uv` is read-only).

[^src-sqlspec-driver-base]: `src/py/vertebra/extensions/sqlspec/_driver/base.py` — SQLSpec driver row-source and cursor mixins.
[^src-sqlspec-bq]: `src/py/vertebra/extensions/sqlspec/adapters/bigquery/config.py` — SQLSpec BigQuery adapter config.
[^src-sqlspec-spanner]: `src/py/vertebra/extensions/sqlspec/adapters/spanner/config.py` — SQLSpec Spanner adapter config.
