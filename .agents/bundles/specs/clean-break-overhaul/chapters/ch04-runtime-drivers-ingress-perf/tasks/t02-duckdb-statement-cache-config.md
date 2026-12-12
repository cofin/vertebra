---
type: Task
id: "ch04:t02"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "Wire DuckDB statement_cache_size config and stubs"
description: "Accept statement_cache_size in SyncDuckDBClient and AsyncDuckDBClient, update _duckdb.pyi stubs, and forward DuckDBConfig.statement_cache_size from the Python adapter."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04:t01"
read_set:
  - "src/rs/vertebra-duckdb/src/client.rs:30-95"
  - "src/rs/vertebra-duckdb/src/client.rs:340-415"
  - "src/py/vertebra/_duckdb.pyi:25-75"
  - "src/py/vertebra/db/adapters/duckdb/_base.py:55-95"
  - "src/py/vertebra/db/adapters/duckdb/config.py:225-250"
files:
  - src/rs/vertebra-duckdb/src/client.rs
  - src/py/vertebra/_duckdb.pyi
  - src/py/vertebra/db/adapters/duckdb/_base.py
tests:
  - src/py/tests/unit/db/adapters/duckdb/test_config.py
estimated_loc: 110
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: duckdb-client
    resource: "repo:src/rs/vertebra-duckdb/src/client.rs::SyncDuckDBClient"
    title: "DuckDB PyO3 sync and async client constructors"
  - id: duckdb-base
    resource: "repo:src/py/vertebra/db/adapters/duckdb/_base.py"
    title: "Python DuckDB adapter client factory"
tags:
  - duckdb
  - config
  - pyo3-stubs
---

# ch04:t02 — Wire DuckDB `statement_cache_size` Config and Stubs

## Objective & Scope Boundary

Expose `statement_cache_size: usize = 256` on `SyncDuckDBClient` and `AsyncDuckDBClient` in `vertebra-duckdb`, update `src/py/vertebra/_duckdb.pyi`, and forward `DuckDBConfig.statement_cache_size` from `src/py/vertebra/db/adapters/duckdb/_base.py`[^duckdb-client][^duckdb-base]. Do not modify async task hand-off helpers in `client.rs` or run `make dev-ext EXT=duckdb` in this task (`ch04:t08` migrates async hand-offs and runs the serialized `make dev-ext EXT=duckdb` rebuild plus `stubtest` and Python test execution).

## Bounded Read Manifest

- `src/rs/vertebra-duckdb/src/client.rs:30-95` — `SyncDuckDBClient::new` signature and `DuckDBInner::open` call.
- `src/rs/vertebra-duckdb/src/client.rs:340-415` — `AsyncDuckDBClient::new` signature and `DuckDBInner::open` call.
- `src/py/vertebra/_duckdb.pyi:25-75` — `SyncDuckDBClient.__init__` and `AsyncDuckDBClient.__init__` type signatures.
- `src/py/vertebra/db/adapters/duckdb/_base.py:55-95` — client construction kwargs passed to `_duckdb`.
- `src/py/vertebra/db/adapters/duckdb/config.py:225-250` — existing `DuckDBConfig.statement_cache_size: int = 256` field.

## Contracts & Edge Cases

- Add keyword-optional `statement_cache_size: usize = 256` to both `SyncDuckDBClient::new` and `AsyncDuckDBClient::new` (`#[pyo3(signature = (..., statement_cache_size = 256))]`), forwarding it into `DuckDBInner::open_with_statement_cache_size` (replacing the temporary default call from `ch04:t01`).
- Expose read-only `#[getter] fn statement_cache_size(&self) -> usize` on both clients so tests can verify the effective cache capacity.
- Update `src/py/vertebra/_duckdb.pyi` to match the exact parameter order, default `256`, and `statement_cache_size` property on both classes (zero `stubtest` drift).
- In `src/py/vertebra/db/adapters/duckdb/_base.py`, pass `statement_cache_size=config.statement_cache_size` when constructing both sync and async native clients.
- Edge cases: `statement_cache_size=0` cleanly disables statement caching without error; negative values from Python fail PyO3 `usize` extraction with `OverflowError` (or `ValueError` in `DuckDBConfig` validation if already validated).

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Default capacity | `test_config.py` | `SyncDuckDBClient(":memory:").statement_cache_size == 256` and `AsyncDuckDBClient(":memory:").statement_cache_size == 256`. |
| Custom capacity forwarded from `DuckDBConfig` | `test_config.py` | `DuckDBConfig(database=":memory:", statement_cache_size=64)` constructs native clients with `statement_cache_size == 64`. |
| Disabled cache (`0`) | `test_config.py` | `statement_cache_size=0` executes repeated queries cleanly without caching. |
| Stub conformance (verified at `ch04:t08`) | `mypy.stubtest` | `mypy.stubtest vertebra._duckdb` exits `0` after `make dev-ext EXT=duckdb`. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-duckdb --locked -q
uv run --no-sync ruff check src/py/vertebra/db/adapters/duckdb/_base.py src/py/vertebra/_duckdb.pyi src/py/tests/unit/db/adapters/duckdb/test_config.py
uv run --no-sync mypy src/py/vertebra/db/adapters/duckdb/_base.py
```

## Acceptance Criteria

- [ ] `SyncDuckDBClient` and `AsyncDuckDBClient` accept `statement_cache_size` (default `256`) and expose the read-only getter.
- [ ] `DuckDBConfig.statement_cache_size` flows through `_base.py` to native clients and `_duckdb.pyi` matches the Rust signatures.
- [ ] `cargo test -p vertebra-duckdb`, Ruff, and Mypy pass with zero errors (serialized `make dev-ext EXT=duckdb`, `mypy.stubtest vertebra._duckdb`, and `test_config.py` execute in `ch04:t08`).
