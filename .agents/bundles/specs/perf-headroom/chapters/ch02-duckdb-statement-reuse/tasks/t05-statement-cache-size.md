---
type: Task
id: "perf-headroom:ch02:t05"
chapter_id: ch02-duckdb-statement-reuse
title: Accept statement_cache_size in the native clients
description: Add a keyword-only statement_cache_size argument to both native DuckDB client constructors, apply it to every worker connection, and declare it in the stubs.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch02:t04"]
read_set:
  - src/rs/vertebra-duckdb/src/client.rs
  - src/rs/vertebra-duckdb/src/inner.rs
  - src/py/vertebra/_duckdb.pyi
  - src/py/tests/unit/db/adapters/duckdb/test_config.py
files:
  - src/rs/vertebra-duckdb/src/client.rs
  - src/py/vertebra/_duckdb.pyi
  - src/py/tests/unit/db/adapters/duckdb/test_config.py
tests:
  - src/py/tests/unit/db/adapters/duckdb/test_config.py::test_native_duckdb_client_statement_cache_size
estimated_loc: 90
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: client
    resource: repo:src/rs/vertebra-duckdb/src/client.rs
    title: "impl_duckdb_client_pymethods constructor macro"
  - id: capacity
    resource: repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner
    title: "set_statement_cache_capacity added in ch02:t04"
  - id: stub
    resource: repo:src/py/vertebra/_duckdb.pyi
    title: "SyncDuckDBClient and AsyncDuckDBClient constructor stubs"
  - id: config-tests
    resource: repo:src/py/tests/unit/db/adapters/duckdb/test_config.py
    title: "Native client argument tests"
tags: [duckdb, pyo3, stubs, prepared-statements]
---

# Accept statement_cache_size in the native clients

## Goal

`SyncDuckDBClient` and `AsyncDuckDBClient` take `statement_cache_size: int = 256`, keyword-only, after `init_statements`. The value sets each worker connection's statement cache capacity; `0` takes today's prepare path.

## Changes

1. Drop `from __future__ import annotations` from `test_config.py` and quote any annotation that then needs it. Run `uv run --no-sync mypy src/py/tests/unit/db/adapters/duckdb/test_config.py` and the file's tests before step 2.
2. In the `impl_duckdb_client_pymethods` macro, add `statement_cache_size = 256` to the signature and `statement_cache_size: usize` to `new`.[^client] Inside the existing `py.detach` closure, call `inner.set_statement_cache_capacity(statement_cache_size)` on the opened pool before returning it.[^capacity]
3. Add `statement_cache_size: int = 256` to both `__new__` stubs, after `init_statements`.[^stub]
4. Add the test below to `test_config.py`, beside `test_native_duckdb_client_rejects_nul_bytes_and_zero_connections`.[^config-tests]

## Test

`test_native_duckdb_client_statement_cache_size`, parametrized over `0`, `1`, and `256`:

- Open `SyncDuckDBClient(":memory:", max_connections=1, statement_cache_size=size)`.
- Create `t(id INTEGER, v INTEGER)`, insert `(1, 10)` and `(2, 20)`.
- Run `SELECT v FROM t WHERE id = ?` with `1`, then `SELECT count(*) FROM t`, then the first query with `2`. Assert `10`, `2`, `20`.
- Run `ALTER TABLE t ADD COLUMN w INTEGER DEFAULT 5`, then `SELECT * FROM t WHERE id = ?` with `1`. Assert columns `id, v, w` and row `(1, 10, 5)`.
- Separately, `SyncDuckDBClient(":memory:", statement_cache_size=-1)` raises `OverflowError`.

## Verification

```bash
source .tmp/bench-env.sh
uv run --no-sync mypy src/py/tests/unit/db/adapters/duckdb/test_config.py
uv run --no-sync maturin develop --uv -r -m src/rs/vertebra-duckdb/Cargo.toml
uv run --no-sync python -m mypy.stubtest vertebra._duckdb
uv run --no-sync pytest src/py/tests/unit/db/adapters/duckdb/test_config.py -q --tb=short
sha256sum -c .tmp/bench/shared-venv-pth.sha256
```

Then run the chapter check.

[^client]: repo:src/rs/vertebra-duckdb/src/client.rs
[^capacity]: repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner
[^stub]: repo:src/py/vertebra/_duckdb.pyi
[^config-tests]: repo:src/py/tests/unit/db/adapters/duckdb/test_config.py
