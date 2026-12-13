---
type: Task
id: "ch03:t10"
chapter_id: ch03-sqlspec-data-plane
title: "Cache SQLite PyOnceLock JSON bind encoder and expose direct wire encoding, raw JSON, and fetch_structs"
description: "Replace per-bind py.import('json') calls in vertebra-sqlite/src/value.rs with a PyOnceLock cached encoder, implement RowWireEncoder for SQLite rows, add fetch_json_bytes, fetch_msgpack_bytes, fetch_raw_json_value, fetch_structs, and json_decode_mode on Rust SQLite clients, and update _sqlite.pyi."
worksheet_format: full
status: stable
state: completed
priority: P0
verification_strategy: behavior_tdd
depends_on:
  - "ch03:t05"
read_set:
  - "src/rs/vertebra-sqlite/src/value.rs:105-175"
  - "src/rs/vertebra-sqlite/src/client.rs:200-420"
  - "src/rs/vertebra-sqlite/src/client.rs:421-650"
  - "src/py/vertebra/_sqlite.pyi:1-160"
  - "src/py/tests/unit/db/adapters/sqlite/test_driver.py:1-140"
files:
  - src/rs/vertebra-sqlite/src/worker.rs
  - src/rs/vertebra-sqlite/src/value.rs
  - src/rs/vertebra-sqlite/src/client.rs
  - src/py/vertebra/_sqlite.pyi
tests:
  - src/rs/vertebra-sqlite/tests/sqlite_client.rs
  - src/py/tests/unit/db/adapters/sqlite/test_driver.py
estimated_loc: 230
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: "298148e2"
sources:
  - id: sqlite-value
    resource: "repo:src/rs/vertebra-sqlite/src/value.rs::SqliteValue"
    title: "SQLite parameter binding and JSON serialization"
  - id: sqlite-client
    resource: "repo:src/rs/vertebra-sqlite/src/client.rs::SyncSQLiteClient"
    title: "SQLite sync and async Rust clients"
  - id: sqlite-pyi
    resource: "repo:src/py/vertebra/_sqlite.pyi"
    title: "Type stubs for vertebra._sqlite native module"
tags:
  - rust
  - sqlite
  - pyoncelock
  - wire-encode
  - structs
---

# Task ch03:t10: Cache SQLite `PyOnceLock` JSON bind encoder and expose direct wire encoding, raw JSON, and `fetch_structs`

## Objective & Scope Boundary

Eliminate per-parameter `py.import("json")` overhead in `vertebra-sqlite/src/value.rs` via a `PyOnceLock<Py<PyAny>>` cached Vertebra JSON encoder[^sqlite-value], and add GIL-detached `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, `fetch_structs`, and `json_decode_mode="raw"` to `SyncSQLiteClient` and `AsyncSQLiteClient` plus `_sqlite.pyi`[^sqlite-client][^sqlite-pyi].

In scope:
- Caching `vertebra.utils.serializers.encode_json` (falling back to `json.dumps`) in `static JSON_ENCODER: PyOnceLock<Py<PyAny>>` in `src/rs/vertebra-sqlite/src/value.rs`.
- Implementing `RowWireEncoder` over SQLite `SqliteValue` result rows and exposing `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, `fetch_structs`, and `json_decode_mode` on `SyncSQLiteClient` and `AsyncSQLiteClient` in `src/rs/vertebra-sqlite/src/client.rs`.
- Updating `src/py/vertebra/_sqlite.pyi` to match all new signatures and pass `stubtest`.
- End-to-end SQLite unit tests against `:memory:` in `src/py/tests/unit/db/adapters/sqlite/test_driver.py`.

Out of scope:
- Python `SyncSQLiteDriver` / `AsyncSQLiteDriver` wrapper methods (owned by `ch03:t11`).
- SQLite metadata caching and async channel hand-off optimizations (owned by `ch04-runtime-drivers-ingress-perf`).

## Bounded Read Manifest

- `src/rs/vertebra-sqlite/src/value.rs:105-175`: `SqliteValue::from_py`, `PyDict`/`PyList` JSON serialization path, and `SqliteValue::to_py`.
- `src/rs/vertebra-sqlite/src/client.rs:200-420`: `SyncSQLiteClient` `_fetch_rows`, `_run_dml`, and query execution.
- `src/rs/vertebra-sqlite/src/client.rs:421-650`: `AsyncSQLiteClient` worker-thread command dispatch and completion callback conversion.
- `src/py/vertebra/_sqlite.pyi:1-160`: existing stub definitions.
- `src/py/tests/unit/db/adapters/sqlite/test_driver.py:1-140`: existing SQLite driver unit tests.

## Symbol & Signature Contracts

### `src/rs/vertebra-sqlite/src/value.rs`

1. Cache JSON bind encoder and `msgspec.Raw` constructor with `pyo3::sync::PyOnceLock`:
   ```rust
   static JSON_ENCODER: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
   static MSGSPEC_RAW: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

   fn get_json_encoder(py: Python<'_>) -> PyResult<&Bound<'_, PyAny>> {
       JSON_ENCODER
           .get_or_try_init(py, || {
               if let Ok(m) = py.import("vertebra.utils.serializers")
                   && let Ok(f) = m.getattr("encode_json")
               {
                   return Ok(f.unbind());
               }
               Ok(py.import("json")?.getattr("dumps")?.unbind())
           })
           .map(|obj| obj.bind(py))
   }
   ```
   Use `get_json_encoder(py)?.call1((obj,))?.extract::<String>()` for `PyDict`, `PyList`, and other JSON-bound containers instead of calling `py.import("json")` per value.
2. Add `pub(crate) struct SqliteRowsWireEncoder<'a> { columns: &'a [String], rows: &'a [Vec<SqliteValue>], json_col_flags: Vec<bool> }` implementing `vertebra_db::wire_encode::RowWireEncoder`:
   - `Null` -> `WireCell::Null`
   - `Integer(v)` -> `WireCell::I64(*v)`
   - `Real(v)` -> `WireCell::F64(*v)`
   - `Text(s)` -> `WireCell::RawJson(s.as_bytes())` when `json_col_flags[col_idx]` is true (column declared type contains `JSON` or expression is `json_object`/`json_array`/`json_group_array`/`json(` and value trims to `{` or `[`), otherwise `WireCell::Str(s)`
   - `Blob(b)` -> `WireCell::Bytes(b)`
3. Add `SqliteValue::to_py_with_raw_json(py, raw_json_col: bool)` so when `json_decode_mode == "raw"` and a text column carries JSON (declared type contains `JSON` or column alias/expression starts with `json_`), it returns `msgspec.Raw(s.as_bytes())` verbatim instead of `str` or decoded dict.

### `src/rs/vertebra-sqlite/src/client.rs`

Add on both `SyncSQLiteClient` and `AsyncSQLiteClient`:
- `fetch_rows(sql, params=None, *, json_decode_mode="decode")`
- `fetch_json_bytes(sql, params=None, *, status=200) -> RawJsonResponse` (runs query + `encode_rows_to_json` inside `py.detach` for sync or on the SQLite worker thread for async, returns zero-copy `RawJsonResponse` via `vec_to_raw_response`)
- `fetch_msgpack_bytes(sql, params=None, *, status=200) -> RawMsgPackResponse`
- `fetch_raw_json_value(sql, params=None, *, status=200) -> RawJsonResponse | None` (returns `None` on 0 rows, `RawJsonResponse(b"null")` on SQL NULL, or `RawJsonResponse(raw_bytes)` verbatim for JSON text scalar; raises `ValueError` when row count exceeds 1 or column count differs from 1)
- `fetch_structs(sql, params, schema_type, *, json_decode_mode="decode") -> list[Any]` (delegates directly to `vertebra_db::py_cursor::rows_to_structs` from `ch03:t05`, enforcing `is_msgspec_struct && !kw_only`, contiguous prefix `0..n`, duplicate/unknown column handling, and `PyObject_Vectorcall` with keyword fallback instead of duplicating `__struct_fields__` logic or per-row `PyTuple` calls)

### `src/py/vertebra/_sqlite.pyi`

Declare all new methods and keyword parameters on `SyncSQLiteClient` and `AsyncSQLiteClient` matching `#[pyo3(signature = ...)]`.

## Edge Cases & Error Semantics

- **Non-JSON text column in `json_decode_mode="raw"`**: Plain `TEXT` columns (such as `name TEXT`) stay normal Python `str`; only columns with `JSON` in declared type or valid JSON object/array outputs from `json_*` functions wrap in `msgspec.Raw`.
- **Reordered SQL columns, middle-omitted defaults, and `kw_only=True` in `fetch_structs`**: Delegating to `vertebra_db::py_cursor::rows_to_structs` permutes contiguous prefixes (`SELECT name, id` for `Item(id, name)`) positionally via `PyObject_Vectorcall`, while middle-omitted defaults (`SELECT c, a` for `Struct(a, b=0, c=0)`), `kw_only=True` structs, and duplicate/unknown columns automatically fall back to keyword vectorcall.
- **Invalid `json_decode_mode` or `status`**: Raise `ValueError` before locking the SQLite connection or dispatching to the worker thread.
- **Free-threaded Python 3.14t/3.15t**: `PyOnceLock` initialization is thread-safe and lock-free on subsequent reads.

## Public-Seam Test Blueprint

- `src/py/tests/unit/db/adapters/sqlite/test_driver.py`:
  - `test_sqlite_cached_json_bind_encoder_dict_and_list`: bind dicts and lists into a SQLite table repeatedly and verify valid stored JSON without invoking `json.dumps` import per call.
  - `test_sqlite_fetch_json_bytes_and_msgpack_bytes_sync_and_async`: run against `:memory:`, verify `RawJsonResponse` and `RawMsgPackResponse` return exact bytes matching `msgspec.json.decode` / `msgspec.msgpack.decode`, including `json_object(...)` verbatim splicing and `BLOB` handling.
  - `test_sqlite_fetch_raw_json_value_and_raw_mode`: verify `SELECT json_object('a', 1)` returns `RawJsonResponse(b'{"a":1}')`, empty query returns `None`, `SELECT NULL` returns `RawJsonResponse(b'null')`, and `json_decode_mode="raw"` yields `msgspec.Raw`.
  - `test_sqlite_fetch_structs_reordered_columns`: hydrate `msgspec.Struct` with reordered columns, middle-omitted default (`SELECT c, a` on `Struct(a, b=0, c=0)` leaving `b == 0`), and `kw_only=True` structs in sync and async clients.

The shared row and capsule APIs come from `ch03:t05`. Native code can compile independently of ArrowCursor. Serialize extension installs with the core rebuild.

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-sqlite --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sqlite -q
make dev-ext EXT=sqlite
uv run --no-sync python -m mypy.stubtest vertebra._sqlite
uv run --no-sync pytest src/py/tests/unit/db/adapters/sqlite/test_driver.py -q --tb=short
```

## Acceptance Criteria

- [x] `vertebra-sqlite/src/value.rs` caches its JSON bind encoder in `PyOnceLock` with zero per-bind `py.import("json")` calls.
- [x] `SyncSQLiteClient` and `AsyncSQLiteClient` expose `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, `fetch_structs`, and `json_decode_mode="raw"`.
- [x] `_sqlite.pyi` passes `stubtest` and all Rust and Python SQLite unit tests pass.

## Notes & Discoveries

- Inspect `rusqlite::Statement::column_decltype(idx)` when building `json_col_flags`: SQLite returns `None` for computed expressions like `json_object(...)`, so check both declared type (case-insensitive substring `"JSON"`) and value/expression heuristic for computed JSON columns.
