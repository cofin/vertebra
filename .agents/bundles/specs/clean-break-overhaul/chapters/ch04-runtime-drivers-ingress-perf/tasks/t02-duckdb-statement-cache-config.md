---
type: Task
id: "ch04:t02"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "Wire DuckDB statement_cache_size config and stubs"
description: "Accept statement_cache_size in SyncDuckDBClient and AsyncDuckDBClient, update _duckdb.pyi stubs, and forward DuckDBConfig.statement_cache_size from the Python adapter."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04:t01"
read_set:
  - "src/rs/vertebra-duckdb/src/client.rs::impl_duckdb_client_pymethods"
  - "src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner"
  - "src/py/vertebra/_duckdb.pyi::SyncDuckDBClient"
  - "src/py/vertebra/_duckdb.pyi::AsyncDuckDBClient"
  - "src/py/vertebra/db/adapters/duckdb/_base.py::_native_client_kwargs"
  - "src/py/vertebra/db/adapters/duckdb/config.py::DuckDBConfig"
  - "src/py/tests/unit/db/adapters/duckdb/test_config.py::test_duckdb_driver_base_bootstrap_closed_and_loose_config_coercion"
files:
  - src/rs/vertebra-duckdb/src/client.rs
  - src/py/vertebra/_duckdb.pyi
  - src/py/vertebra/db/adapters/duckdb/_base.py
tests:
  - src/py/tests/unit/db/adapters/duckdb/test_config.py
estimated_loc: 95
plan_revision: 4
plan_commit: ea74084
state_revision: 1
claimed_by: null
claimed_at: null
commit: 833dc3ee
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

`DuckDBConfig.statement_cache_size: int = 256` exists in Python and is never passed to the native clients. This task adds `statement_cache_size` to the shared constructor of `SyncDuckDBClient` and `AsyncDuckDBClient`, declares it in `src/py/vertebra/_duckdb.pyi`, and forwards the config value from `_native_client_kwargs`[^duckdb-client][^duckdb-base].

Out of scope: the async hand-off helpers in `client.rs`, and the `make dev-ext EXT=duckdb` rebuild. `ch04:t08` rebuilds the extension, runs `mypy.stubtest vertebra._duckdb`, and executes the Python tests this task writes.

## Bounded Read Manifest

- `src/rs/vertebra-duckdb/src/client.rs::impl_duckdb_client_pymethods` — the `macro_rules!` block that defines `#[new] pub fn new(...)` once for both clients, the `DuckDBInner::open` call inside `py.detach`, and the `#[getter]` block that follows.
- `src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner` — `open_with_statement_cache_size`, the constructor `ch04:t01` adds (thirteenth argument `statement_cache_size: usize`) and the `pub(crate) statement_cache_size` field on `DuckDBInner`.
- `src/py/vertebra/_duckdb.pyi::SyncDuckDBClient` and `::AsyncDuckDBClient` — the two `__new__` signatures and their property blocks.
- `src/py/vertebra/db/adapters/duckdb/_base.py::_native_client_kwargs` — the keyword dictionary both drivers pass to the native client.
- `src/py/vertebra/db/adapters/duckdb/config.py::DuckDBConfig` — the existing `statement_cache_size: int = 256` field (read only; unchanged).
- `src/py/tests/unit/db/adapters/duckdb/test_config.py::test_duckdb_driver_base_bootstrap_closed_and_loose_config_coercion` — the existing `_native_client_kwargs(())` assertion style.

## Contracts & Edge Cases

- **`client.rs`**: inside `impl_duckdb_client_pymethods!`, add `statement_cache_size = 256` as the last entry of `#[pyo3(signature = (...))]` (after `init_statements = None`), add `statement_cache_size: usize` as the last parameter of `new`, and replace the `DuckDBInner::open(...)` call with `DuckDBInner::open_with_statement_cache_size(..., statement_cache_size)`. Add `#[getter] pub fn statement_cache_size(&self) -> usize { self.inner.statement_cache_size }` after the `max_connections` getter. One edit covers both clients.
- **`_duckdb.pyi`**: on both `SyncDuckDBClient.__new__` and `AsyncDuckDBClient.__new__`, add `statement_cache_size: int = 256` after `init_statements`. On both classes add:

  ```python
  @property
  def statement_cache_size(self) -> int:
      """Return the prepared-statement cache capacity of each pooled connection."""
  ```

- **`_base.py`**: `_native_client_kwargs` adds `"statement_cache_size": max(0, int(self.config.statement_cache_size))` after `"init_statements"`. The clamp matches `src/py/vertebra/db/adapters/mssql/core.py` (`max(0, int(config.statement_cache_size))`).
- **Edge cases**: `statement_cache_size=0` disables statement reuse and every query still succeeds. A negative config value clamps to `0`. A negative value passed straight to the native constructor raises `OverflowError` from PyO3 `usize` extraction.
- `DuckDBInner::open` keeps serving `src/rs/vertebra-duckdb/src/broker.rs` with the default capacity.

## Test Matrix

All rows go in `src/py/tests/unit/db/adapters/duckdb/test_config.py`.

| Case | Test | Assertion |
| --- | --- | --- |
| Default capacity | `test_native_duckdb_client_statement_cache_size_default`, `@pytest.mark.parametrize("client_cls", [SyncDuckDBClient, AsyncDuckDBClient])` | `client_cls(":memory:").statement_cache_size == 256`. |
| Explicit capacity | `test_native_duckdb_client_statement_cache_size_explicit`, `@pytest.mark.parametrize("size", [0, 1, 64])` | `SyncDuckDBClient(":memory:", statement_cache_size=size).statement_cache_size == size`, and `fetch_value("SELECT ?::INTEGER", (7,))` returns `7` on three consecutive calls. |
| Config forwarding | `test_duckdb_driver_forwards_statement_cache_size`, `@pytest.mark.parametrize(("configured", "expected"), [(64, 64), (0, 0), (-5, 0)])` | `SyncDuckDBDriver(DuckDBConfig(statement_cache_size=configured))._native_client_kwargs(())["statement_cache_size"] == expected`. |
| Negative native argument | `test_native_duckdb_client_rejects_negative_statement_cache_size` | `SyncDuckDBClient(":memory:", statement_cache_size=-1)` raises `OverflowError`. |
| Stub conformance (runs at `ch04:t08`) | `mypy.stubtest vertebra._duckdb` | Exits `0` after the rebuild. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-duckdb --locked -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-duckdb --all-targets --locked -- -D warnings
uv run --no-sync ruff check src/py/vertebra/db/adapters/duckdb/_base.py src/py/vertebra/_duckdb.pyi src/py/tests/unit/db/adapters/duckdb/test_config.py
uv run --no-sync mypy src/py/vertebra/db/adapters/duckdb/_base.py
```

## Acceptance Criteria

- [x] `SyncDuckDBClient` and `AsyncDuckDBClient` accept `statement_cache_size` (default `256`) and expose the read-only getter.
- [x] `_native_client_kwargs` forwards the clamped `DuckDBConfig.statement_cache_size`, and `_duckdb.pyi` matches the Rust signature and getter on both classes.
- [x] `cargo test -p vertebra-duckdb`, Clippy, Ruff, and Mypy pass. The rebuild, `mypy.stubtest vertebra._duckdb`, and `test_config.py` execution happen in `ch04:t08`.
