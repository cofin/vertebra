---
type: Task
id: "perf-headroom:ch02:t06"
chapter_id: ch02-duckdb-statement-reuse
title: Pass statement_cache_size from DuckDBConfig
description: Make the DuckDB drivers pass DuckDBConfig.statement_cache_size to the native client, and correct its docstring to say the cache is per pooled connection.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch02:t05"]
read_set:
  - src/py/vertebra/db/adapters/duckdb/_base.py
  - src/py/vertebra/db/adapters/duckdb/config.py
  - src/py/tests/unit/db/adapters/duckdb/test_config.py
files:
  - src/py/vertebra/db/adapters/duckdb/_base.py
  - src/py/vertebra/db/adapters/duckdb/config.py
  - src/py/tests/unit/db/adapters/duckdb/test_config.py
tests:
  - src/py/tests/unit/db/adapters/duckdb/test_config.py::test_duckdb_driver_base_bootstrap_closed_and_loose_config_coercion
  - src/py/tests/unit/db/adapters/duckdb/test_config.py::test_duckdb_driver_statement_cache_size
estimated_loc: 70
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: base
    resource: repo:src/py/vertebra/db/adapters/duckdb/_base.py::_DuckDBDriverBase._native_client_kwargs
    title: "Native client keyword builder"
  - id: config
    resource: repo:src/py/vertebra/db/adapters/duckdb/config.py::DuckDBConfig
    title: "statement_cache_size field and its docstring"
  - id: config-tests
    resource: repo:src/py/tests/unit/db/adapters/duckdb/test_config.py
    title: "Driver coercion tests"
tags: [duckdb, python, prepared-statements]
---

# Pass statement_cache_size from DuckDBConfig

## Goal

`DuckDBConfig.statement_cache_size` is documented, but `_native_client_kwargs` never passes it.[^config][^base] After this task the drivers pass it, so the setting takes effect, and its docstring describes the cache as per pooled connection.

## Changes

1. Drop `from __future__ import annotations` from `_base.py` and `config.py`. Quote each annotation that then needs it. Run `uv run --no-sync mypy src/py/vertebra/db/adapters/duckdb` and the DuckDB unit tests before step 2.
2. In `_native_client_kwargs`, add `"statement_cache_size": max(0, int(self.config.statement_cache_size))`.[^base]
3. Change the `statement_cache_size` docstring in `DuckDBConfig` to: "Maximum number of prepared statements each pooled DuckDB connection caches; `0` disables reuse."[^config]
4. Extend `test_duckdb_driver_base_bootstrap_closed_and_loose_config_coercion` with one assertion: a config with `statement_cache_size=cast("Any", -4)` yields `0` in `_native_client_kwargs(())`.[^config-tests]
5. Add `test_duckdb_driver_statement_cache_size` below.

## Test

`test_duckdb_driver_statement_cache_size`, parametrized over `0` and `2`:

- Open `SyncDuckDBDriver(DuckDBConfig(database=":memory:", pool_max_size=1, statement_cache_size=size))`.
- Create `t(id INTEGER, v INTEGER)` and insert `(1, 10)`.
- Run `select_one("SELECT v FROM t WHERE id = ?", (1,))`, `select_one("SELECT count(*) FROM t")`, and `select_one("SELECT max(v) FROM t")` in turn, twice.
- Run `ALTER TABLE t ADD COLUMN w INTEGER DEFAULT 3`, then `select_one("SELECT * FROM t WHERE id = ?", (1,))`.
- Assert each result, ending with a row that has `w == 3`.

## Verification

In ch01's environment, after ch02:t05's build:

```bash
source .tmp/bench-env.sh
uv run --no-sync mypy src/py/vertebra/db/adapters/duckdb
uv run --no-sync pytest src/py/tests/unit/db/adapters/duckdb -q --tb=short
```

Then run the chapter check.

[^base]: repo:src/py/vertebra/db/adapters/duckdb/_base.py::_DuckDBDriverBase._native_client_kwargs
[^config]: repo:src/py/vertebra/db/adapters/duckdb/config.py::DuckDBConfig
[^config-tests]: repo:src/py/tests/unit/db/adapters/duckdb/test_config.py
