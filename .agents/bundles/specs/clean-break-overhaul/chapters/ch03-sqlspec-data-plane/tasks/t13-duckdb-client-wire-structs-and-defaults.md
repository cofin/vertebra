---
type: Task
id: "ch03:t13"
chapter_id: ch03-sqlspec-data-plane
title: "Align DuckDB client defaults and expose direct wire encoding, raw JSON, and fetch_structs on DuckDB Rust clients"
description: "Update SyncDuckDBClient and AsyncDuckDBClient constructor defaults to stop autoloading parquet/httpfs on :memory:, implement RowWireEncoder for DuckDB rows, and expose fetch_json_bytes, fetch_msgpack_bytes, fetch_raw_json_value, fetch_structs, and json_decode_mode."
worksheet_format: full
status: stable
state: completed
priority: P0
verification_strategy: behavior_tdd
depends_on:
  - "ch03:t05"
  - "ch03:t12"
read_set:
  - "src/rs/vertebra-duckdb/src/client.rs:25-110"
  - "src/rs/vertebra-duckdb/src/client.rs:240-440"
  - "src/rs/vertebra-duckdb/src/inner.rs:1-140"
  - "src/rs/vertebra-duckdb/src/lib.rs:1-60"
  - "src/py/tests/unit/db/adapters/duckdb/test_driver.py:1390-1430"
files:
  - src/rs/vertebra-duckdb/src/broker.rs
  - src/rs/vertebra-duckdb/Cargo.toml
  - src/rs/vertebra-duckdb/src/exec.rs
  - src/rs/vertebra-duckdb/src/inner.rs
  - src/rs/vertebra-duckdb/src/cursor.rs
  - src/rs/vertebra-duckdb/src/wire_encode.rs
  - src/rs/vertebra-duckdb/src/client.rs
  - src/rs/vertebra-duckdb/src/lib.rs
tests:
  - src/rs/vertebra-duckdb/src/wire_encode.rs
  - src/py/tests/unit/db/adapters/duckdb/test_driver.py
estimated_loc: 240
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: 47be52fc
sources:
  - id: duckdb-client
    resource: "repo:src/rs/vertebra-duckdb/src/client.rs::SyncDuckDBClient"
    title: "DuckDB sync and async PyO3 clients"
  - id: duckdb-lib
    resource: "repo:src/rs/vertebra-duckdb/src/lib.rs::_duckdb"
    title: "DuckDB PyO3 module root"
tags:
  - rust
  - duckdb
  - wire-encode
  - structs
  - defaults
---

# Task ch03:t13: Align DuckDB client defaults and expose direct wire encoding, raw JSON, and `fetch_structs` on DuckDB Rust clients

## Objective & Scope Boundary

Align `SyncDuckDBClient` and `AsyncDuckDBClient` constructor defaults with `ch03:t12` (`parquet_metadata_cache=false`, `httpfs_connection_caching=false`, `enable_http_metadata_cache=false`) so `:memory:` connections load zero optional extensions by default, implement `RowWireEncoder` for DuckDB values, and expose `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, `fetch_structs`, and `json_decode_mode="raw"`[^duckdb-client][^duckdb-lib].

In scope:
- New `src/rs/vertebra-duckdb/src/wire_encode.rs` implementing `RowWireEncoder` over DuckDB `DuckValue` rows, `extract_raw_json_value`, and Rust unit tests.
- Declaring `pub(crate) mod wire_encode;` in `src/rs/vertebra-duckdb/src/lib.rs`.
- Updating `#[pyo3(signature = ...)]` defaults in `src/rs/vertebra-duckdb/src/client.rs` and exposing `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, `fetch_structs`, and `json_decode_mode` on `SyncDuckDBClient` and `AsyncDuckDBClient`.
- Updating `src/py/tests/unit/db/adapters/duckdb/test_driver.py` (including lines 1398–1417 asserting opt-in cache behavior and `:memory:` zero-extension startup plus end-to-end wire encoding and `fetch_structs` tests).

Out of scope:
- `_duckdb.pyi` stubs and Python `SyncDuckDBDriver` / `AsyncDuckDBDriver` methods (owned by `ch03:t14`).
- DuckDB `prepare_cached` statement caching (owned by `ch04-runtime-drivers-ingress-perf`).

## Bounded Read Manifest

- `src/rs/vertebra-duckdb/src/client.rs:25-110`: `SyncDuckDBClient::new` and `AsyncDuckDBClient::new` signature defaults (`parquet_metadata_cache`, `httpfs_connection_caching`, `enable_http_metadata_cache`).
- `src/rs/vertebra-duckdb/src/client.rs:240-440`: `_fetch_rows`, `_run_dml`, and async Tokio/worker dispatch.
- `src/rs/vertebra-duckdb/src/inner.rs:1-140`: `DuckValue` enum variants and row extraction from `duckdb::Statement`.
- `src/rs/vertebra-duckdb/src/lib.rs:1-60`: crate module declarations.
- `src/py/tests/unit/db/adapters/duckdb/test_driver.py:1390-1430`: existing default-extension tests.

## Symbol & Signature Contracts

### `src/rs/vertebra-duckdb/src/wire_encode.rs`

1. Implement `pub(crate) struct DuckRowsWireEncoder<'a> { columns: &'a [String], rows: &'a [Vec<DuckValue>], json_col_flags: Vec<bool> }` implementing `vertebra_db::wire_encode::RowWireEncoder`:
   - `Null` -> `WireCell::Null`
   - `Bool(b)` -> `WireCell::Bool(*b)`
   - `Int(v)` -> `WireCell::I64(*v)` / `UInt(v)` -> `WireCell::U64(*v)`
   - `Float(v)` -> `WireCell::F64(*v)`
   - `Text(s)` -> `WireCell::RawJson(s.as_bytes())` when `json_col_flags[col_idx]` is true, else `WireCell::Str(s)`
   - `Blob(b)` -> `WireCell::Bytes(b)`
   - `Uuid(bytes)` -> `WireCell::Uuid(*bytes)`
   - `Decimal` / `Date` / `Time` / `Timestamp` / nested `List`/`Struct`/`Map` -> ISO/decimal string or canonical JSON representation via `WireCell::Str` / `WireCell::RawJson`.
2. Provide `pub(crate) fn encode_duck_rows(columns: &[String], rows: &[Vec<DuckValue>], json_col_flags: Vec<bool>, format: WireOutputFormat) -> Result<Vec<u8>, String>` and `pub(crate) fn extract_raw_json_value(rows: &[Vec<DuckValue>], col_count: usize) -> Result<Option<Vec<u8>>, String>`.

### `src/rs/vertebra-duckdb/src/client.rs`

1. Change `#[pyo3(signature = ...)]` defaults on both `SyncDuckDBClient::new` and `AsyncDuckDBClient::new`:
   - `parquet_metadata_cache = false`
   - `httpfs_connection_caching = false`
   - `enable_http_metadata_cache = false`
2. Add on both `SyncDuckDBClient` and `AsyncDuckDBClient`:
   - `fetch_rows(sql, params=None, *, json_decode_mode="decode")`
   - `fetch_json_bytes(sql, params=None, *, status=200) -> RawJsonResponse` (runs query and `encode_duck_rows` outside the GIL via `py.detach` or worker thread, wraps via `vec_to_raw_response`)
   - `fetch_msgpack_bytes(sql, params=None, *, status=200) -> RawMsgPackResponse`
   - `fetch_raw_json_value(sql, params=None, *, status=200) -> RawJsonResponse | None`
   - `fetch_structs(sql, params, schema_type, *, json_decode_mode="decode") -> list[Any]` (delegates directly to `vertebra_db::py_cursor::rows_to_structs` from `ch03:t05`, enforcing `is_msgspec_struct && !kw_only`, contiguous prefix `0..n`, duplicate/unknown column handling, and `PyObject_Vectorcall` with keyword fallback instead of duplicating `__struct_fields__` logic or per-row `PyTuple` calls)

Enable bundled JSON support. Use the DuckDB logical type alias for JSON and preserve metadata through result conversion.

## Edge Cases & Error Semantics

- **`:memory:` extension check**: Querying `SELECT extension_name, loaded FROM duckdb_extensions() WHERE extension_name IN ('parquet', 'httpfs')` on a default `:memory:` `SyncDuckDBClient(":memory:")` must show neither extension loaded.
- **Explicit opt-in**: Passing `parquet_metadata_cache=True` applies `SET parquet_metadata_cache = true` without error.
- **DuckDB `JSON` column detection**: Detect columns with DuckDB logical type `JSON` (or text JSON alias/values when requested via `json_decode_mode="raw"`) and wrap them in `msgspec.Raw` verbatim instead of parsing into dicts.
- **Invalid `json_decode_mode` or `status`**: Reject with `ValueError` before acquiring the DuckDB connection mutex.

## Public-Seam Test Blueprint

- Rust unit tests in `src/rs/vertebra-duckdb/src/wire_encode.rs`:
  - `test_duck_wire_encode_json_and_msgpack_all_types`: verify scalars, blobs, UUIDs, raw JSON splicing, and empty row sets.
- `src/py/tests/unit/db/adapters/duckdb/test_driver.py`:
  - Update lines 1398–1417 to verify default `:memory:` loads neither `parquet` nor `httpfs`, while explicit opt-in enables them.
  - Add sync and async tests for `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, `json_decode_mode="raw"`, and `fetch_structs` (including reordered columns, middle-omitted defaults such as `SELECT c, a` on `Struct(a, b=0, c=0)` leaving `b == 0`, and `kw_only=True` structs).

The shared row and capsule APIs come from `ch03:t05`. Native code can compile independently of ArrowCursor. Serialize extension installs with the core rebuild.

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-duckdb --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-duckdb -q
make dev-ext EXT=duckdb
uv run --no-sync pytest src/py/tests/unit/db/adapters/duckdb/test_driver.py -q --tb=short
```

## Acceptance Criteria

- [ ] `SyncDuckDBClient(":memory:")` and `AsyncDuckDBClient(":memory:")` default `parquet_metadata_cache`, `httpfs_connection_caching`, and `enable_http_metadata_cache` to `false` and load neither `parquet` nor `httpfs`.
- [ ] Both clients expose `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, `fetch_structs`, and `json_decode_mode="raw"`.
- [ ] `cargo clippy -D warnings`, `cargo test -p vertebra-duckdb`, and `test_driver.py` pass.

## Notes & Discoveries

- Remember that DuckDB's `JSON` type is implemented as a logical alias over `VARCHAR`; check column logical type alias or `column_name` / declared type metadata in `inner.rs` so `JSON` columns splice verbatim without double-quoting.
