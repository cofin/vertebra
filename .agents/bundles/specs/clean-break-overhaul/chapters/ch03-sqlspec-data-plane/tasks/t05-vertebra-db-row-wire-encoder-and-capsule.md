---
type: Task
id: "ch03:t05"
chapter_id: ch03-sqlspec-data-plane
title: "Add shared RowWireEncoder trait, JSON and MsgPack sinks, RawBytesCapsule, and PyObject_Vectorcall rows_to_structs in vertebra-db"
description: "Implement the shared RowWireEncoder trait, JsonRowSink, MsgPackRowSink, zero-copy RawBytesCapsule PyCapsule producer, and centralized #[cfg(feature = 'pyo3')] rows_to_structs vectorcall hydration helper in vertebra-db with workspace serde_json and base64 dependencies."
worksheet_format: full
status: stable
state: completed
priority: P0
verification_strategy: behavior_tdd
depends_on:
  - "ch03:t03"
read_set:
  - "src/rs/Cargo.toml:44-105"
  - "src/rs/vertebra-db/Cargo.toml:1-121"
  - "src/rs/vertebra-db/src/lib.rs:1-105"
  - "src/rs/vertebra-db/src/py_async.rs:45-135"
  - "src/rs/vertebra-db/src/py_cursor.rs:350-405"
  - "src/rs/vertebra-py/src/msgspec_bridge.rs:109-134"
files:
  - src/rs/vertebra-db/src/broker_capsule.rs
  - src/rs/vertebra-db/Cargo.toml
  - src/rs/vertebra-db/src/wire_encode.rs
  - src/rs/vertebra-db/src/py_async.rs
  - src/rs/vertebra-db/src/py_cursor.rs
  - src/rs/vertebra-db/src/lib.rs
tests:
  - src/rs/vertebra-py/src/response.rs
  - src/rs/vertebra-db/src/wire_encode.rs
  - src/rs/vertebra-db/src/py_cursor.rs
estimated_loc: 295
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: e29ef401
sources:
  - id: vertebra-db-lib
    resource: "repo:src/rs/vertebra-db/src/lib.rs"
    title: "Shared database wire codec, Arrow SHM, and PyCapsule crate"
  - id: db-py-async
    resource: "repo:src/rs/vertebra-db/src/py_async.rs::ShmCapsule"
    title: "Shared PyCapsule zero-copy handoff helpers"
  - id: db-py-cursor
    resource: "repo:src/rs/vertebra-db/src/py_cursor.rs::rows_to_tuples"
    title: "Shared PyO3 SQL cursor and row materialization helpers"
tags:
  - rust
  - vertebra-db
  - serialization
  - json
  - msgpack
  - vectorcall
  - zero-copy
---

# Task ch03:t05: Add shared `RowWireEncoder` trait, JSON and MsgPack sinks, `RawBytesCapsule`, and `PyObject_Vectorcall` `rows_to_structs` in `vertebra-db`

## Objective & Scope Boundary

Create the shared row wire-encoding layer and centralized PyO3 struct hydration helper in `vertebra-db` so `vertebra-postgres`, `vertebra-sqlite`, `vertebra-duckdb`, and `ArrowCursor` share one wire serializer (`RowWireEncoder`), one cross-extension `RawBytesCapsule` handoff, and one `PyObject_Vectorcall` struct hydrator (`rows_to_structs`) enforcing the exact `ch02:t09` `msgspec.Struct` invariants[^vertebra-db-lib][^db-py-async][^db-py-cursor].

In scope:
- Declaring existing workspace dependencies `base64 = { workspace = true }` and `serde_json = { workspace = true }` in `src/rs/vertebra-db/Cargo.toml` (both already pinned in `src/rs/Cargo.toml:51,89`).
- New `src/rs/vertebra-db/src/wire_encode.rs` containing `WireOutputFormat`, `WireCell<'a>`, `WireCellSink`, `RowWireEncoder`, `JsonRowSink`, `MsgPackRowSink`, `encode_rows_to_json`, `encode_rows_to_msgpack`, and Rust unit tests.
- `RAW_BYTES_CAPSULE_NAME`, `RawBytesCapsule`, `wrap_vec_as_raw_bytes_capsule`, and `vec_to_raw_response` in `src/rs/vertebra-db/src/py_async.rs` (gated behind `#[cfg(feature = "pyo3")]` matching `ShmCapsule` in `src/rs/vertebra-db/src/lib.rs:42`).
- Centralized `StructHydrationPlan` and `pub fn rows_to_structs` in `src/rs/vertebra-db/src/py_cursor.rs` (gated behind `#[cfg(feature = "pyo3")]`) enforcing `is_msgspec_struct && !kw_only`, contiguous prefix `0..n`, duplicate/unknown column handling, and `ffi::PyObject_Vectorcall` with keyword fallback for companion driver crates (`vertebra-postgres`, `vertebra-sqlite`, `vertebra-duckdb`).
- Module export `pub mod wire_encode;` in `src/rs/vertebra-db/src/lib.rs`.

Out of scope:
- Driver-specific `RowWireEncoder` implementations (`ch03:t06`, `ch03:t10`, `ch03:t13`, `ch03:t15`).
- Adding new external Cargo crates outside `src/rs/Cargo.toml` `[workspace.dependencies]`.

## Bounded Read Manifest

- `src/rs/Cargo.toml:44-105`: workspace dependencies confirming `base64` and `serde_json` are declared at workspace level.
- `src/rs/vertebra-db/Cargo.toml:1-121`: crate dependencies and `pyo3` feature flag (`line 83`).
- `src/rs/vertebra-db/src/lib.rs:1-105`: module tree (`#[cfg(feature = "pyo3")] pub mod py_async;`, `pub mod py_cursor;`) and public re-exports.
- `src/rs/vertebra-db/src/py_async.rs:45-135`: `ShmCapsule` `#[repr(C)]` layout, atomic drop function, and `PyCapsule_New` helper.
- `src/rs/vertebra-py/src/msgspec_bridge.rs:109-134` shows how to detect keyword-only fields.
- `src/rs/vertebra-db/src/py_cursor.rs:350-405`: `rows_to_tuples` pattern and `#[cfg(test)]` harness.

## Symbol & Signature Contracts

### `src/rs/vertebra-db/Cargo.toml`

Add under `[dependencies]`:
- `base64 = { workspace = true }`
- `serde_json = { workspace = true }`

### `src/rs/vertebra-db/src/wire_encode.rs`

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireOutputFormat {
    JsonBytes,
    MsgPackBytes,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum WireCell<'a> {
    Null,
    Bool(bool),
    I64(i64),
    U64(u64),
    F64(f64),
    Str(&'a str),
    Bytes(&'a [u8]),
    RawJson(&'a [u8]),
    Uuid([u8; 16]),
    DateIso(&'a str),
    DecimalStr(&'a str),
}

pub trait WireCellSink {
    fn write_cell(&mut self, col_idx: usize, cell: WireCell<'_>) -> Result<(), String>;
}

pub trait RowWireEncoder {
    fn column_names(&self) -> &[String];
    fn row_count(&self) -> usize;
    fn encode_row(&self, row_idx: usize, sink: &mut dyn WireCellSink) -> Result<(), String>;
}

pub fn encode_rows_to_json(encoder: &dyn RowWireEncoder) -> Result<Vec<u8>, String>;
pub fn encode_rows_to_msgpack(encoder: &dyn RowWireEncoder) -> Result<Vec<u8>, String>;
pub fn encode_rows(encoder: &dyn RowWireEncoder, format: WireOutputFormat) -> Result<Vec<u8>, String>;
```

Key implementation contracts:
1. **Column-key prefix caching**:
   - `JsonRowSink` pre-encodes each column name once into `Vec<Vec<u8>>`: column `0` prefix is `"\"col0\":"` and column `i > 0` prefix is `",\"colI\":"` (with full JSON string escaping). Each row writes `{`, copies cached prefix byte spans plus cell values, and writes `}`.
   - `MsgPackRowSink` pre-encodes each column name once as a MessagePack `str` header plus UTF-8 bytes into `Vec<Vec<u8>>`. Each row writes a MessagePack `map` header for `column_names.len()`, then copies cached key bytes plus encoded cell value.
2. **Exact cell encoding semantics**:
   - `Null`: JSON `null`; MsgPack `0xc0`.
   - `Bool(b)`: JSON `true`/`false`; MsgPack `0xc3`/`0xc2`.
   - `I64(v)` / `U64(v)`: JSON integer via `std::io::Write` (`write!`) or a stack decimal formatter (no external integer-formatting crate); MsgPack compact fixint/int8/16/32/64 or uint8/16/32/64.
   - `F64(v)`: Reject non-finite values (`!v.is_finite()`) in JSON with `Err("Non-finite float cannot be encoded as JSON")` (RFC 8259); format finite floats via `serde_json::to_writer(&mut buf, &v)` (or `serde_json::Number::from_f64`); MsgPack `0xcb` IEEE-754 big-endian `f64`.
   - `Str(s)` / `DateIso(s)` / `DecimalStr(s)`: JSON-escaped string (`\"`, `\\`, `\b`, `\f`, `\n`, `\r`, `\t`, `\u00XX` for control bytes `< 0x20`, verbatim UTF-8 otherwise); MsgPack `fixstr`/`str8`/`str16`/`str32`.
   - `Bytes(b)`: JSON base64-encoded quoted string via `base64::engine::general_purpose::STANDARD` (standard RFC 4648 with padding, matching `msgspec`); MsgPack `bin8`/`bin16`/`bin32` raw binary.
   - `Uuid(bytes)`: lowercase hyphenated 36-char ASCII UUID string written on stack buffer (zero heap allocation) for both JSON and MsgPack `str`.
   - `RawJson(raw)`:
     - In `JsonRowSink`: trim surrounding ASCII whitespace; if empty write `null`, else splice verbatim bytes without parsing or re-escaping.
     - In `MsgPackRowSink`: parse via `serde_json::from_slice::<serde_json::Value>(raw)` and emit native MessagePack scalars/arrays/maps so downstream MessagePack clients receive structured objects rather than JSON strings.
3. **Capacity pre-allocation**: Pre-size `Vec<u8>` to `2 + row_count * (key_bytes_per_row + 8 * col_count)` capped reasonably to avoid repeated reallocations.

### `src/rs/vertebra-db/src/py_async.rs` (under `#[cfg(feature = "pyo3")]`)

1. Reuse `RAW_BYTES_CAPSULE_NAME` from `ch03:t03`.
2. Use the same `RawBytesCapsule` definition from `ch03:t03` for production and destruction.
3. Provide:
   - `pub fn wrap_vec_as_raw_bytes_capsule<'py>(py: Python<'py>, data: Vec<u8>) -> PyResult<Bound<'py, PyAny>>`: boxes `Vec<u8>`, constructs `RawBytesCapsule` with `drop_fn` that reconstructs and drops `Box<Vec<u8>>`, and installs a `PyCapsule` destructor via `ffi::PyCapsule_New` that atomically swaps `ctx` to null and frees unconsumed buffers.
   - `pub fn vec_to_raw_response<'py>(py: Python<'py>, data: Vec<u8>, format: WireOutputFormat, status: u16) -> PyResult<Bound<'py, PyAny>>`: caches `PyOnceLock<Py<PyAny>>` references to `vertebra._vertebra.RawJsonResponse._from_bytes_capsule` and `RawMsgPackResponse._from_bytes_capsule`, creates the capsule, and calls `_from_bytes_capsule(capsule, status)` zero-copy.

### `src/rs/vertebra-db/src/py_cursor.rs` (under `#[cfg(feature = "pyo3")]`)

Add centralized struct hydration matching `ch02:t09` `ColumnPermutationPlan` invariants so companion driver crates never duplicate `__struct_fields__` logic or allocate per-row `PyTuple` via `.call1(...)`:
```rust
pub fn rows_to_structs<'py, T, F>(
    py: Python<'py>,
    columns: &[String],
    rows: &[Vec<T>],
    schema_type: &Bound<'py, PyAny>,
    convert_cell: F,
) -> PyResult<Bound<'py, PyList>>
where
    F: FnMut(Python<'py>, usize, &T) -> PyResult<Py<PyAny>>;
```
Key invariants enforced by `rows_to_structs`:
1. Inspect `schema_type` ONCE before iterating rows:
   - Use `msgspec.inspect.is_struct_type` and compare `__match_args__` to `__struct_fields__` as in `msgspec_bridge.rs`. Use the keyword path when positional binding is uncertain or any field is keyword-only.
   - Reject duplicate column names with `TypeError` before constructing `kwnames`. Vectorcall requires unique argument names.
   - Build `enum StructHydrationPlan { Identity(usize), Permuted(Vec<usize>), Keywords }`:
     - If `!is_msgspec_struct || kw_only || columns.is_empty()` or `columns.len() > struct_fields.len()`: choose `Keywords`.
     - Map each `col_idx` in `0..columns.len()` to its destination index `dst` in `struct_fields[..columns.len()]` (the **contiguous prefix `0..n`**). Track `perm = vec![usize::MAX; columns.len()]`. If any column is absent from `struct_fields[..columns.len()]` (such as `SELECT c, a` on `Struct(a, b=0, c=0)`), choose `Keywords`.
     - If every `dst` satisfies `perm[dst] == dst`: choose `Identity(columns.len())`; otherwise choose `Permuted(perm)` (`perm[dst] = src_col_idx`).
2. Hydrate every row via `ffi::PyObject_Vectorcall` (stack buffer `[ptr::null_mut(); 33]` for `<= 32` columns, heap `Vec` for `> 32` columns, zero per-row `PyTuple` or `PyDict` allocation):
   - `Identity(n)` / `Permuted(perm)`: populate `args[dst + 1] = cells[src].as_ptr()` and invoke `ffi::PyObject_Vectorcall(schema_type.as_ptr(), args.as_ptr().add(1), n | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET, ptr::null_mut())`.
   - `Keywords`: build `kwnames: Bound<PyTuple>` ONCE from `columns` before the row loop and invoke `ffi::PyObject_Vectorcall(schema_type.as_ptr(), args.as_ptr().add(1), ffi::PY_VECTORCALL_ARGUMENTS_OFFSET, kwnames.as_ptr())` (so `kw_only=True`, middle-omitted defaults, unknown columns / `forbid_unknown_fields`, dataclasses, and Pydantic/custom callables all retain exact Python error and keyword semantics).
3. Wrap all `unsafe` `PyObject_Vectorcall` calls with explicit `// SAFETY:` comments documenting pointer lifetimes (`cells` Vec stays alive across the call) and free-threaded safety.

Reuse the broker’s MessagePack writers with the same byte representation. Validate untrusted JSON text at the engine boundary, including SQLite, before splicing. Native JSON columns may use the trusted path.

## Edge Cases & Error Semantics

- **Zero rows**: `encode_rows_to_json` emits `b"[]"`; `encode_rows_to_msgpack` emits `[0x90]` (empty fixarray); `rows_to_structs` returns an empty `PyList`.
- **Large arrays/maps/strings/bins in MsgPack**: Correctly handle `> 15` elements (`array16`/`array32`, `map16`/`map32`), `> 31` bytes strings (`str8`/`str16`/`str32`), and `> 255` bytes binary (`bin16`/`bin32`).
- **Control chars and quotes in column names and string values**: Properly escaped in JSON; valid UTF-8 preserved without ASCII-escaping non-ASCII characters.
- **Non-finite floats (`f64::NAN`, `f64::INFINITY`)**: Return `Err("Non-finite float cannot be encoded as JSON")` for JSON; encode as IEEE-754 `0xcb` for MessagePack.
- **Invalid `RawJson` bytes in MsgPack sink**: Return `Err` describing parse failure rather than panicking.
- **`rows_to_structs` edge cases**:
  - `SELECT c, a` for `class S(msgspec.Struct): a: int; b: int = 0; c: int = 0` selects `Keywords` so `b` stays `0` and `c` is not misassigned to `b`.
  - `class K(msgspec.Struct, kw_only=True): a: int; b: str` selects `Keywords` and never raises positional `TypeError`.
  - Duplicate names such as `["a", "a"]` raise `TypeError` before invoking the constructor. Unknown names use `Keywords` and retain the constructor's behavior.
  - Wide rows (`> 32` columns) spill cleanly onto a heap `Vec<*mut ffi::PyObject>`.

## Public-Seam Test Blueprint

- Rust unit tests in `src/rs/vertebra-db/src/wire_encode.rs`:
  - `test_json_empty_and_all_cell_types`: verify empty result `[]`, all `WireCell` variants including `Uuid`, `Bytes` base64, `RawJson` verbatim splicing, and control-char escaping parse identically via `serde_json::from_slice`.
  - `test_json_rejects_nan_and_infinity`: verify `Err` on `f64::NAN` and `f64::INFINITY`.
  - `test_msgpack_all_cell_types_and_sizes`: verify fixarray/array16, fixmap/map16, negative fixint/i64 boundaries, `Bytes` as `bin`, `RawJson` converted to native MsgPack map/array, and `Uuid` string framing.
  - `test_column_name_escaping_in_cached_prefixes`: verify column names containing `"` and `\` encode into valid JSON and MsgPack keys across multiple rows.
- Rust unit tests in `src/rs/vertebra-db/src/py_cursor.rs` (under `#[cfg(feature = "pyo3")]`):
  - `test_rows_to_structs_identity_permuted_and_wide`: verify identity order, permuted order (`("b", "a")`), and `> 32` columns hydrate `msgspec.Struct` via `PyObject_Vectorcall`.
  - `test_rows_to_structs_middle_default_kw_only_duplicate_and_unknown`: verify `("c", "a")` on `Struct(a, b=0, c=0)` leaves `b == 0`, `kw_only=True` succeeds via `Keywords`, and duplicate names fail before any constructor call and unknown names retain keyword semantics.

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db --features pyo3 --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db --features pyo3 wire_encode -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db --features pyo3 rows_to_structs -q
```

## Acceptance Criteria

- [ ] `src/rs/vertebra-db/Cargo.toml` opts into workspace `base64` and `serde_json` without adding any non-workspace crate.
- [ ] `vertebra_db::wire_encode` exports `WireOutputFormat`, `WireCell`, `WireCellSink`, `RowWireEncoder`, `encode_rows_to_json`, `encode_rows_to_msgpack`, and `encode_rows`.
- [ ] `vertebra_db::py_async` (`#[cfg(feature = "pyo3")]`) exports `RAW_BYTES_CAPSULE_NAME`, `RawBytesCapsule`, `wrap_vec_as_raw_bytes_capsule`, and `vec_to_raw_response` matching `vertebra-py`'s ABI layout.
- [ ] `vertebra_db::py_cursor::rows_to_structs` (`#[cfg(feature = "pyo3")]`) enforces `is_msgspec_struct && !kw_only`, contiguous prefix `0..n`, duplicate/unknown handling, and `PyObject_Vectorcall` with `Keywords` fallback.
- [ ] `cargo fmt --check`, `cargo clippy --features pyo3 -D warnings`, and `cargo test -p vertebra-db --features pyo3` pass.

## Notes & Discoveries

- `vertebra-db` guards its PyO3 modules behind `#[cfg(feature = "pyo3")]` (already enabled by `vertebra-postgres`, `vertebra-sqlite`, `vertebra-duckdb`, and `vertebra-py`).
- Depending on `ch03:t04` ensures `vertebra._vertebra.RawJsonResponse` and `RawMsgPackResponse` are compiled and declared in `_vertebra.pyi` before downstream driver tasks build and run `stubtest`.
