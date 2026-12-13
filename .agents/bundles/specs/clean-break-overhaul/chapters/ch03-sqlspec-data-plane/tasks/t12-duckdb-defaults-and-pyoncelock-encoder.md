---
type: Task
id: "ch03:t12"
chapter_id: ch03-sqlspec-data-plane
title: "Fix DuckDB :memory: defaults, delete httpfs_connection_caching string replace, and cache DuckDB PyOnceLock bind encoder"
description: "Default parquet_metadata_cache, httpfs_connection_caching, and enable_http_metadata_cache to False across vertebra-db, vertebra-py duckdb_bootstrap_statements, _vertebra.pyi, and Python DuckDBConfig so :memory: autoloads neither parquet nor httpfs; emit SET http_keep_alive = true directly; delete the string-replace hack; and cache the JSON bind encoder in vertebra-duckdb/src/values.rs."
worksheet_format: full
status: stable
state: pending
priority: P0
verification_strategy: regression_tdd
depends_on:
  - "ch03:t02"
  - "ch03:t04"
  - "ch03:t05"
read_set:
  - "src/rs/vertebra-db/src/duckdb/mod.rs:1-88"
  - "src/rs/vertebra-py/src/db/codecs.rs:340-368"
  - "src/py/vertebra/_vertebra.pyi:1673-1680"
  - "src/py/vertebra/db/adapters/duckdb/config.py:195-275"
  - "src/rs/vertebra-duckdb/src/values.rs:50-125"
  - "src/py/tests/unit/db/adapters/duckdb/test_config.py:290-355"
files:
  - src/rs/vertebra-db/src/duckdb/mod.rs
  - src/rs/vertebra-py/src/db/codecs.rs
  - src/py/vertebra/_vertebra.pyi
  - src/py/vertebra/db/adapters/duckdb/config.py
  - src/rs/vertebra-duckdb/src/values.rs
tests:
  - src/py/tests/unit/db/adapters/duckdb/test_config.py
estimated_loc: 155
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: duckdb-bootstrap
    resource: "repo:src/rs/vertebra-db/src/duckdb/mod.rs::DuckdbConfig"
    title: "DuckDB post-initialization bootstrap SET statements"
  - id: py-db-codecs
    resource: "repo:src/rs/vertebra-py/src/db/codecs.rs::duckdb_bootstrap_statements"
    title: "PyO3 binding for DuckDB bootstrap SET statements"
  - id: duckdb-py-config
    resource: "repo:src/py/vertebra/db/adapters/duckdb/config.py::DuckDBConfig"
    title: "Python DuckDB configuration and bootstrap statement assembly"
  - id: duckdb-values
    resource: "repo:src/rs/vertebra-duckdb/src/values.rs::py_to_duck_value"
    title: "DuckDB parameter binding and JSON serialization"
tags:
  - rust
  - python
  - duckdb
  - defaults
  - pyoncelock
---

# Task ch03:t12: Fix DuckDB `:memory:` defaults, delete `httpfs_connection_caching` string replace, and cache DuckDB `PyOnceLock` bind encoder

## Objective & Scope Boundary

Stop DuckDB from autoloading `parquet` and `httpfs` extensions on default `:memory:` connections across `vertebra-db`, `vertebra-py::duckdb_bootstrap_statements`, `_vertebra.pyi`, and Python `DuckDBConfig`, delete the `SET httpfs_connection_caching =` string-replacement workaround, and cache the JSON bind encoder via `PyOnceLock<Py<PyAny>>` in `vertebra-duckdb/src/values.rs`[^duckdb-bootstrap][^py-db-codecs][^duckdb-py-config][^duckdb-values].

In scope:
- Flipping `parquet_metadata_cache`, `httpfs_connection_caching`, and `enable_http_metadata_cache` defaults from `true` to `false` in `src/rs/vertebra-db/src/duckdb/mod.rs::DuckdbConfig::default()` and updating `DuckdbConfig::bootstrap_statements(&self)` to emit `SET parquet_metadata_cache = true`, `SET http_keep_alive = true`, and `SET enable_http_metadata_cache = true` only when explicitly enabled (never autoloading extensions on default `:memory:`).
- Flipping `#[pyo3(signature = (..., parquet_metadata_cache=false, httpfs_connection_caching=false, enable_http_metadata_cache=false))]` in `src/rs/vertebra-py/src/db/codecs.rs:347-349` and matching `False` defaults in `src/py/vertebra/_vertebra.pyi:1677-1679`, rebuilding `_vertebra` and verifying `stubtest`.
- Aligning defaults in `src/py/vertebra/db/adapters/duckdb/config.py` (`parquet_metadata_cache: bool = False`, `httpfs_connection_caching: bool = False`, `enable_http_metadata_cache: bool = False`) and deleting the `.replace("SET httpfs_connection_caching = ", "SET http_keep_alive = ")` hack at line 260.
- Caching `PyOnceLock<Py<PyAny>>` JSON bind encoder in `src/rs/vertebra-duckdb/src/values.rs` (eliminating per-bind `py.import("vertebra.utils.serializers")` and `py.import("json")` calls).
- Updating `src/py/tests/unit/db/adapters/duckdb/test_config.py` to assert zero extension `SET` statements on default `:memory:` for both `DuckDBConfig().bootstrap_statements()` and `vertebra._vertebra.duckdb_bootstrap_statements()`, plus explicit opt-in emission of `SET http_keep_alive = true` / `SET parquet_metadata_cache = true`.

Out of scope:
- Aligning `SyncDuckDBClient` / `AsyncDuckDBClient` `#[pyo3(signature = ...)]` defaults in `src/rs/vertebra-duckdb/src/client.rs` (owned by `ch03:t13`).
- Aligning SQLSpec DuckDB adapter defaults in `extensions/sqlspec/adapters/duckdb/core.py` (owned by `ch03:t23`).

## Bounded Read Manifest

- `src/rs/vertebra-db/src/duckdb/mod.rs:1-88`: `DuckdbConfig::default()`, `DuckdbConfig::bootstrap_statements`, and `test_duckdb_2_0_safe_bootstrap_statements`.
- `src/rs/vertebra-py/src/db/codecs.rs:340-368`: `duckdb_bootstrap_statements` PyO3 signature defaults (lines 347–349).
- `src/py/vertebra/_vertebra.pyi:1673-1680`: `duckdb_bootstrap_statements` stub signature defaults (lines 1677–1679).
- `src/py/vertebra/db/adapters/duckdb/config.py:195-275`: `DuckDBConfig` fields and `bootstrap_statements()` string-replace hack at line 260.
- `src/rs/vertebra-duckdb/src/values.rs:50-125`: `py_to_duck_value` JSON bind path importing `vertebra.utils.serializers` / `json` on every dict/list/tuple.
- `src/py/tests/unit/db/adapters/duckdb/test_config.py:290-355`: existing assertions on default bootstrap SQL statements.

## Symbol & Signature Contracts

### `src/rs/vertebra-db/src/duckdb/mod.rs`

1. Set defaults in `DuckdbConfig::default()`:
   - `parquet_metadata_cache: false`
   - `httpfs_connection_caching: false`
   - `enable_http_metadata_cache: false`
2. In `DuckdbConfig::bootstrap_statements(&self) -> Vec<String>`:
   - Emit `"SET memory_limit = '...MB'"` and `"SET threads = ..."` unconditionally.
   - Emit `"SET parquet_metadata_cache = true"` only when `self.parquet_metadata_cache` is `true`.
   - Emit `"SET http_keep_alive = true"` (never `"SET httpfs_connection_caching = ..."`) only when `self.httpfs_connection_caching` is `true`.
   - Emit `"SET enable_http_metadata_cache = true"` only when `self.enable_http_metadata_cache` is `true`.
   - For `DuckdbConfig::default()` on `:memory:`, emit zero `parquet` or `httpfs` `SET` statements.

### `src/rs/vertebra-py/src/db/codecs.rs` & `src/py/vertebra/_vertebra.pyi`

1. In `src/rs/vertebra-py/src/db/codecs.rs:347-349`: change `#[pyo3(signature = (...))]` defaults on `duckdb_bootstrap_statements` to `parquet_metadata_cache=false`, `httpfs_connection_caching=false`, `enable_http_metadata_cache=false`.
2. In `src/py/vertebra/_vertebra.pyi:1677-1679`: change `duckdb_bootstrap_statements` defaults to `parquet_metadata_cache: bool = False`, `httpfs_connection_caching: bool = False`, `enable_http_metadata_cache: bool = False`.

### `src/py/vertebra/db/adapters/duckdb/config.py`

1. Change defaults on `DuckDBConfig`:
   - `parquet_metadata_cache: bool = False`
   - `httpfs_connection_caching: bool = False`
   - `enable_http_metadata_cache: bool = False`
2. Delete the `.replace("SET httpfs_connection_caching = ", "SET http_keep_alive = ")` workaround at line 260; return `list(raw_stmts)` directly from `_native_duckdb_bootstrap_statements(...)` because Rust now emits `"SET http_keep_alive = true"` directly when opted in.

### `src/rs/vertebra-duckdb/src/values.rs`

1. Add module-level `static JSON_ENCODER: PyOnceLock<Py<PyAny>> = PyOnceLock::new();` initialized once from `vertebra.utils.serializers.encode_json` with fallback to `json.dumps`.
2. Replace the per-call `py.import(...)` calls in `py_to_duck_value` with `get_json_encoder(py)?.call1((obj,))?.extract::<String>()`.

## Edge Cases & Error Semantics

- **Explicit opt-in still works**: Passing `DuckDBConfig(parquet_metadata_cache=True, httpfs_connection_caching=True, enable_http_metadata_cache=True)` (or `duckdb_bootstrap_statements(parquet_metadata_cache=True, httpfs_connection_caching=True, enable_http_metadata_cache=True)`) emits `SET parquet_metadata_cache = true`, `SET http_keep_alive = true`, and `SET enable_http_metadata_cache = true` (zero occurrences of invalid `httpfs_connection_caching` SQL syntax).
- **Default `:memory:` startup**: Both `DuckDBConfig().bootstrap_statements()` and `vertebra._vertebra.duckdb_bootstrap_statements()` emit zero `parquet` or `httpfs` `SET` statements, avoiding extension autoload overhead on startup.
- **Unserializable dict/list parameter in `values.rs`**: Propagates `TypeError` from the cached encoder without poisoning the `PyOnceLock`.

## Public-Seam Test Blueprint

- `src/py/tests/unit/db/adapters/duckdb/test_config.py`:
  - `test_duckdb_config_defaults_skip_parquet_and_httpfs_on_memory`: verify both `DuckDBConfig().bootstrap_statements()` and `vertebra._vertebra.duckdb_bootstrap_statements()` default all three flags to `False` and emit none of `parquet_metadata_cache`, `http_keep_alive`, `httpfs_connection_caching`, or `enable_http_metadata_cache`.
  - `test_duckdb_config_opt_in_emits_http_keep_alive_directly`: construct `DuckDBConfig(parquet_metadata_cache=True, httpfs_connection_caching=True, enable_http_metadata_cache=True)` and assert `SET parquet_metadata_cache = true`, `SET http_keep_alive = true`, and `SET enable_http_metadata_cache = true` are emitted.
- Rust unit test in `src/rs/vertebra-db/src/duckdb/mod.rs`:
  - Update `test_duckdb_2_0_safe_bootstrap_statements` to verify `DuckdbConfig::default().bootstrap_statements()` contains only `SET memory_limit` and `SET threads`, and opt-in emits `SET parquet_metadata_cache = true`, `SET http_keep_alive = true`, and `SET enable_http_metadata_cache = true`.

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db -p vertebra-py -p vertebra-duckdb --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db --features codecs-duckdb duckdb -q
make dev-ext EXT=core
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync ruff check src/py/vertebra/_vertebra.pyi src/py/vertebra/db/adapters/duckdb/config.py src/py/tests/unit/db/adapters/duckdb/test_config.py
uv run --no-sync mypy src/py/vertebra/db/adapters/duckdb/config.py
uv run --no-sync pytest src/py/tests/unit/db/adapters/duckdb/test_config.py -q --tb=short
```

## Acceptance Criteria

- [ ] `DuckdbConfig` (Rust), `vertebra._vertebra.duckdb_bootstrap_statements` (`codecs.rs` and `_vertebra.pyi`), and `DuckDBConfig` (Python) default `parquet_metadata_cache`, `httpfs_connection_caching`, and `enable_http_metadata_cache` to `False`.
- [ ] The `httpfs_connection_caching` string-replace hack is deleted and `SET http_keep_alive = true` is emitted directly on opt-in.
- [ ] `vertebra-duckdb/src/values.rs` caches its JSON bind encoder in `PyOnceLock`.
- [ ] `cargo test -p vertebra-db`, `cargo clippy`, `mypy.stubtest vertebra._vertebra`, `ruff check`, `mypy`, and `test_config.py` pass.

## Notes & Discoveries

- `DuckDBConfig.bootstrap_statements()` calls `vertebra._vertebra.duckdb_bootstrap_statements(...)` directly, so rebuilding `make dev-ext EXT=core` and running `stubtest` in this task keeps the compiled extension, `.pyi` stub, and Python unit tests in lockstep.
- Update line 316 in `test_config.py` where the previous test asserted `parquet_metadata_cache=True` by default.
