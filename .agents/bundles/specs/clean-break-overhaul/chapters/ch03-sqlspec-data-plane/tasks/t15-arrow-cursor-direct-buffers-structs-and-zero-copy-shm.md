---
type: Task
id: "ch03:t15"
chapter_id: ch03-sqlspec-data-plane
title: "Add ArrowCursor.to_json_buffer(), to_msgpack_buffer(), to_structs(), and zero-copy PEP 3118 write_ipc_to_shm"
description: "Implement direct Rust Arrow IPC encoding into RawJsonResponse and RawMsgPackResponse, delegate ArrowCursor::to_structs to crate::msgspec_bridge::hydrate_rows_vectorcall, and add mutability-safe PEP 3118 buffer ingestion in write_ipc_to_shm on Rust and Python ArrowCursor plus _vertebra.pyi."
worksheet_format: full
status: stable
state: completed
priority: P0
verification_strategy: behavior_tdd
depends_on:
  - "ch03:t04"
  - "ch03:t05"
  - "ch03:t12"
read_set:
  - "src/rs/vertebra-py/src/db/cursor.rs:360-520"
  - "src/rs/vertebra-py/src/db/cursor.rs:620-820"
  - "src/rs/vertebra-py/src/msgspec_bridge.rs:1207-1295"
  - "src/rs/vertebra-py/src/msgspec_bridge.rs:1764-1859"
  - "src/py/vertebra/db/arrow.py:105-260"
  - "src/py/vertebra/db/arrow.py:420-580"
  - "src/py/vertebra/_vertebra.pyi:1588-1623"
  - "src/py/tests/unit/db/test_arrow.py:1-160"
files:
  - src/rs/vertebra-db/src/py_async.rs
  - src/rs/vertebra-db/src/py_cursor.rs
  - src/rs/vertebra-duckdb/src/values.rs
  - src/rs/vertebra-py/src/response.rs
  - src/rs/vertebra-py/src/db/arrow_wire.rs
  - src/rs/vertebra-py/src/db/arrow_py.rs
  - src/rs/vertebra-py/src/db/mod.rs
  - src/rs/vertebra-py/Cargo.toml
  - src/rs/Cargo.toml
  - src/rs/Cargo.lock
  - src/rs/vertebra-py/src/db/cursor.rs
  - src/py/vertebra/db/arrow.py
  - src/py/vertebra/_vertebra.pyi
tests:
  - src/py/tests/unit/db/test_arrow.py
estimated_loc: 250
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: afb80ad4
sources:
  - id: arrow-cursor-rs
    resource: "repo:src/rs/vertebra-py/src/db/cursor.rs::ArrowCursor"
    title: "Rust ArrowCursor SHM IPC reader and PEP 3118 buffer exporter"
  - id: msgspec-bridge
    resource: "repo:src/rs/vertebra-py/src/msgspec_bridge.rs::hydrate_rows_vectorcall"
    title: "In-crate vectorcall Struct hydration with ColumnPermutationPlan"
  - id: arrow-py
    resource: "repo:src/py/vertebra/db/arrow.py::ArrowCursor"
    title: "Python ArrowCursor wrapper and IPC materialization"
  - id: vertebra-pyi
    resource: "repo:src/py/vertebra/_vertebra.pyi::ArrowCursor"
    title: "Stub declarations for vertebra._vertebra ArrowCursor"
tags:
  - rust
  - arrow
  - zero-copy
  - wire-encode
  - structs
---

# Task ch03:t15: Add `ArrowCursor.to_json_buffer()`, `to_msgpack_buffer()`, `to_structs()`, and zero-copy PEP 3118 `write_ipc_to_shm`

## Objective & Scope Boundary

Serialize analytical and spilled `ArrowCursor` results straight from Arrow IPC buffers into `RawJsonResponse` and `RawMsgPackResponse` in Rust under `py.detach`[^arrow-cursor-rs][^arrow-py][^vertebra-pyi]. Delegate `ArrowCursor::to_structs` directly to `crate::msgspec_bridge::hydrate_rows_vectorcall`[^msgspec-bridge], and accept contiguous PEP 3118 buffers in `write_ipc_to_shm` with free-threaded mutability safety (`FFI-02`, `FFI-03`) without `.to_pybytes()` copies on read-only buffers.

In scope:
- Adding `to_json_buffer(status=200)`, `to_msgpack_buffer(status=200)`, and `to_structs(schema_type)` on Rust `ArrowCursor` (`src/rs/vertebra-py/src/db/cursor.rs`) using `vertebra_db::wire_encode::RowWireEncoder`, direct `RawJsonResponse`/`RawMsgPackResponse` construction (`Bytes::from(vec)` in-crate without a capsule round-trip), and `crate::msgspec_bridge::hydrate_rows_vectorcall`.
- Upgrading `ArrowCursor::write_ipc_to_shm(shm_name, payload, row_count=0)` in `src/rs/vertebra-py/src/db/cursor.rs` to accept `&Bound<'_, PyAny>` with explicit read-only vs. writable `PyBuffer<u8>` handling before `py.detach`.
- Exposing `to_json_buffer(status=200)`, `to_msgpack_buffer(status=200)`, and `to_structs(schema_type)` on Python `ArrowCursor` (`src/py/vertebra/db/arrow.py`), delegating to the native Rust cursor when IPC bytes are backed natively and falling back to `vertebra.utils.serializers` / `hydrate_rows_vectorcall` for in-memory row cursors.
- Updating `ArrowCursor` declarations in `src/py/vertebra/_vertebra.pyi`.
- Unit tests in `src/py/tests/unit/db/test_arrow.py`.

Out of scope:
- Provider `_write_vtbarrow_cursor` refactor (owned by `ch03:t33`).
- `BaseSyncDriver` / `BaseAsyncDriver` integration (owned by `ch03:t16`).

## Bounded Read Manifest

- `src/rs/vertebra-py/src/db/cursor.rs:360-520`: `ArrowCursor::write_ipc_to_shm`, `columns`, `buffer_view`, and `resolve_arrow_backing`.
- `src/rs/vertebra-py/src/db/cursor.rs:620-820`: existing Arrow IPC decoding into Python rows/tuples (`to_pylist`, `to_tuples`).
- `src/rs/vertebra-py/src/msgspec_bridge.rs:1207-1295` and `:1764-1859` cover `ColumnPermutationPlan` and `hydrate_rows_vectorcall`.
- `src/py/vertebra/db/arrow.py:105-260`: `ArrowCursor` properties, `_native_ipc_cursor`, `buffer_view()`, `to_pylist()`, `to_tuples()`.
- `src/py/vertebra/db/arrow.py:420-580`: `_hydrate_rows_with_schema` and row conversion helpers.
- `src/py/vertebra/_vertebra.pyi:1588-1623`: `ArrowCursor` stub methods.
- `src/py/tests/unit/db/test_arrow.py:1-160`: existing `ArrowCursor` unit tests.

## Symbol & Signature Contracts

Share `raw_status(i64)` and `encode_json_param` in `vertebra-db` so native drivers and the core extension use identical status validation and bind encoders.

### `src/rs/vertebra-py/src/db/cursor.rs`

1. Upgrade `write_ipc_to_shm` with free-threaded mutability safety (`FFI-02`, `FFI-03`):
   ```rust
   #[staticmethod]
   #[pyo3(signature = (shm_name, payload, row_count=0))]
   pub fn write_ipc_to_shm(
       py: Python<'_>,
       shm_name: &str,
       payload: &Bound<'_, PyAny>,
       row_count: usize,
   ) -> PyResult<Self>
   ```
   - Acquire `let buf = PyBuffer::<u8>::get(payload)?;` (raises `TypeError` for non-buffers).
   - Reject non-C-contiguous buffers (`!buf.is_c_contiguous()`) with `PyBufferError`.
   - **Mutable buffer branch (`!buf.readonly()`, e.g., `bytearray`, writable `memoryview`)**: snapshot bytes into an owned `Vec<u8>` while holding the GIL (matching `ch01` `submit_batch_raw`), then drop `buf` under the GIL. Next run `py.detach(|| write_shm_arrow_region(shm_name, &owned))` so no raw pointer to a mutable Python buffer is read outside the GIL under Python 3.14t/3.15t (`FFI-03`) and no SHM syscall runs under the GIL (`FFI-02`).
   - A read-only view may still reference a mutable exporter. Borrow immutable bytes or native cursor buffers with a pinned owner across the detached write. Snapshot unknown exporters before detaching.
2. Implement `ArrowRecordBatchesWireEncoder` over decoded Arrow `RecordBatch` sequences implementing `vertebra_db::wire_encode::RowWireEncoder`, supporting Arrow primitive types (`Boolean`, `Int8..64`, `UInt8..64`, `Float32`/`Float64`, `Utf8`/`LargeUtf8`/`Utf8View`, `Binary`/`LargeBinary`/`FixedSizeBinary`, `Date32`/`Date64`, `Timestamp`, `Decimal128`/`Decimal256`, `Null`, and nested `List`/`Struct` fallback).
3. Add three methods on Rust `ArrowCursor`:
   - `#[pyo3(signature = (status=200))] pub fn to_json_buffer(&self, py: Python<'_>, status: u16) -> PyResult<RawJsonResponse>`: validates `100 <= status <= 599` and non-released cursor, decodes IPC batches and runs `encode_rows_to_json` inside `py.detach`, and returns `RawJsonResponse::from_bytes(Bytes::from(buf), status, Vec::new())`.
   - `#[pyo3(signature = (status=200))] pub fn to_msgpack_buffer(&self, py: Python<'_>, status: u16) -> PyResult<RawMsgPackResponse>`: same inside `py.detach` using `encode_rows_to_msgpack`.
   - `pub fn to_structs<'py>(&self, py: Python<'py>, schema_type: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyList>>`: decodes IPC batches under `py.detach`, materializes column names (`PyTuple`) and positional Python row tuples, and rejects duplicate column names before delegating to `crate::msgspec_bridge::hydrate_rows_vectorcall` inside `vertebra-py` so `ColumnPermutationPlan`, `kw_only=True`, contiguous prefix `0..n`, unknown columns, and cached Pydantic validators execute through one shared bridge path.

### `src/py/vertebra/db/arrow.py` (`ArrowCursor`)

Add three public methods on Python `ArrowCursor`:
```python
def to_json_buffer(self, *, status: int = 200) -> RawJsonResponse: ...
def to_msgpack_buffer(self, *, status: int = 200) -> RawMsgPackResponse: ...
def to_structs[T](self, schema_type: type[T]) -> list[T]: ...
```
- When `self._shm_cursor is not None` or `self._native_ipc_cursor is not None` (or IPC bytes are present in `self._buffer`), delegate straight to the Rust `NativeArrowCursor` methods.
- When backed purely by in-memory Python `self._rows` (without IPC buffer), encode via `encode_json_bytes` / `encode_msgpack_bytes` into `RawJsonResponse` / `RawMsgPackResponse` and hydrate via `vertebra._vertebra.hydrate_rows_vectorcall` (or `_hydrate_rows_with_schema`).

### `src/py/vertebra/_vertebra.pyi`

Update `ArrowCursor.write_ipc_to_shm` parameter `payload: Buffer` and declare `to_json_buffer`, `to_msgpack_buffer`, and `to_structs`.

## Edge Cases & Error Semantics

- **Released cursor**: Calling `to_json_buffer`, `to_msgpack_buffer`, or `to_structs` after `release()` raises `ValueError("ArrowCursor has been released")`.
- **Empty Arrow IPC stream (0 rows)**: `to_json_buffer()` returns `RawJsonResponse(b"[]")`, `to_msgpack_buffer()` returns `RawMsgPackResponse(b"\x90")`, and `to_structs(Model)` returns `[]`.
- **Non-contiguous `memoryview` passed to `write_ipc_to_shm`**: E.g., `memoryview(b"abcdef")[::2]` raises `BufferError` / `ValueError`.
- **Writable `bytearray` / writable `memoryview` vs. read-only buffers in `write_ipc_to_shm`**: Writable buffers snapshot cleanly under the GIL before `py.detach`; read-only `bytes`, `pa.Buffer`, and `ArrowCursor.buffer_view()` write directly under `py.detach` with zero `.to_pybytes()` copy.
- **Middle-omitted defaults and `kw_only=True` in `to_structs`**: Handled identically to `ch02:t09` via `crate::msgspec_bridge::hydrate_rows_vectorcall`.

## Public-Seam Test Blueprint

- `src/py/tests/unit/db/test_arrow.py`:
  - `test_write_ipc_to_shm_accepts_readonly_and_writable_buffers`: write from `memoryview(sink.getvalue())`, `cursor.buffer_view()`, and mutable `bytearray(ipc_bytes)` verifying exact bytes and row count; verify a strided non-contiguous view raises `BufferError`.
  - `test_arrow_cursor_to_json_and_msgpack_buffers`: round-trip ints, floats, strings, booleans, nulls, binary, dates, and timestamps through `to_json_buffer(status=201)` and `to_msgpack_buffer()`, verifying `RawJsonResponse` / `RawMsgPackResponse` payloads and `memoryview` access.
  - `test_arrow_cursor_to_structs_reordered_middle_default_kw_only_and_empty`: hydrate `msgspec.Struct` with reordered columns, middle-omitted default (`SELECT c, a` on `Struct(a, b=0, c=0)`), `kw_only=True` struct, and empty cursor. Check that duplicate column names raise `TypeError` before calling a constructor.
  - `test_arrow_cursor_released_raises_on_new_methods`: verify `ValueError` after `cursor.release()`.

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-py --all-targets -- -D warnings
make dev-ext EXT=core
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync ruff check src/py/vertebra/db/arrow.py src/py/vertebra/_vertebra.pyi src/py/tests/unit/db/test_arrow.py
uv run --no-sync mypy src/py/vertebra/db/arrow.py
uv run --no-sync pytest src/py/tests/unit/db/test_arrow.py -q --tb=short
```

## Acceptance Criteria

- [ ] Rust and Python `ArrowCursor` expose `to_json_buffer(status=200)`, `to_msgpack_buffer(status=200)`, and `to_structs(schema_type)` (delegating to `crate::msgspec_bridge::hydrate_rows_vectorcall`).
- [ ] `NativeArrowCursor.write_ipc_to_shm` snapshots writable buffers under the GIL and writes read-only contiguous PEP 3118 buffers directly under `py.detach` with documented `// SAFETY:` invariants.
- [ ] `python -m mypy.stubtest vertebra._vertebra`, `cargo clippy -D warnings`, `ruff check`, `mypy`, and `test_arrow.py` pass.

## Notes & Discoveries

- `RawJsonResponse`, `RawMsgPackResponse`, and `msgspec_bridge::hydrate_rows_vectorcall` all live inside `vertebra-py` alongside `db/cursor.rs`, eliminating both `PyCapsule` overhead and duplicated struct-hydration logic.
