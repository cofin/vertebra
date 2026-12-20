---
type: Task
id: "ch02:t08"
chapter_id: ch02-rust-ipc-http-pyo3
title: "Accelerate Arrow Python hydration (PyDateTime C-API) and monomorphize arrow_wire.rs"
description: "Replace 35-branch per-cell Arrow downcasts and Python datetime calls in arrow_py.rs and cursor.rs with column-dispatched CPython PyDateTime C-API hydration (3-8x faster), and monomorphize arrow_wire.rs."
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch03:t01"
read_set:
  - .agents/bundles/specs/repo-wide-performance-and-debloat/chapters/ch02-rust-ipc-http-pyo3/spec.md
  - src/rs/vertebra-py/src/db/arrow_py.rs
  - src/rs/vertebra-py/src/db/arrow_wire.rs
  - src/rs/vertebra-py/src/db/cursor.rs
files:
  - src/rs/vertebra-py/src/db/arrow_py.rs
  - src/rs/vertebra-py/src/db/arrow_wire.rs
  - src/rs/vertebra-py/src/db/cursor.rs
tests:
  - src/py/tests/unit/db/test_arrow.py
  - src/py/tests/unit/extensions/sqlspec/test_arrow.py
estimated_loc: 520
plan_revision: 3
plan_commit: f9db7db3
commit: d7edeaad
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch-spec
    resource: ../spec.md
    title: "Chapter 02 specification and R2.8 Arrow hydration/wire requirements"
  - id: rs-py-arrow
    resource: repo:src/rs/vertebra-py/src/db/arrow_py.rs
    title: "PyArrowDecodeHelpers and per-cell arrow_array_value_to_py downcasts"
  - id: rs-py-arrow-wire
    resource: repo:src/rs/vertebra-py/src/db/arrow_wire.rs
    title: "ArrowRows dyn WireCellSink and per-cell downcast/String formatting"
  - id: rs-py-cursor
    resource: repo:src/rs/vertebra-py/src/db/cursor.rs
    title: "ArrowCursor::to_pylist and ArrowCursor::to_structs"
tags:
  - performance
  - rust
  - pyo3
  - arrow
  - datetime
---

# Task ch02:t08 — Accelerate Arrow Python hydration (PyDateTime C-API) and monomorphize arrow_wire.rs

## Objective & Scope Boundary

Speed up `ArrowCursor.to_pylist` and `ArrowCursor.to_structs` by 3–8x using column-dispatched readers and CPython's `PyDateTime` C-API, and eliminate virtual dispatch, per-cell downcasts, and per-row `String` allocations in `arrow_wire.rs`[^ch-spec].

Scope covers only `src/rs/vertebra-py/src/db/{arrow_py.rs, arrow_wire.rs, cursor.rs}`. Do not modify `vertebra-db` (`ch03`) or `msgspec_bridge.rs` (`ch02:t09`).

## Bounded Read Manifest

- `../spec.md` — R2.8 requirements[^ch-spec].
- `src/rs/vertebra-py/src/db/arrow_py.rs` — Inspect `PyArrowDecodeHelpers`, `arrow_array_value_to_py`, and `append_record_batch_to_pylist`[^rs-py-arrow].
- `src/rs/vertebra-py/src/db/arrow_wire.rs` — Inspect `ArrowRows`, `encode`, and `emit`[^rs-py-arrow-wire].
- `src/rs/vertebra-py/src/db/cursor.rs` — Inspect `ArrowCursor::to_pylist` and `ArrowCursor::to_structs`[^rs-py-cursor].

## Contracts & Edge Cases

- **Column-dispatched Arrow hydration (`src/rs/vertebra-py/src/db/arrow_py.rs`, `src/rs/vertebra-py/src/db/cursor.rs`)**:
  - Introduce `enum ColumnReader<'a>` downcast ONCE per column per `RecordBatch` (covering Boolean, Int8..64, UInt8..64, Float16/32/64, Utf8/LargeUtf8/Utf8View, Binary/LargeBinary/BinaryView/FixedSizeBinary, Decimal128/256, Date32/64, Time32/64, Timestamp s/ms/us/ns with pre-resolved `Option<Bound<'py, PyAny>>` `tzinfo`, Duration s/ms/us/ns, Intervals, Lists, Struct, Map, Dictionary, Null).
  - Preserve `arrow_array_value_to_py` only as recursive fallback for nested elements (or recursively build child `ColumnReader`s for List/Struct/Map).
  - Pre-allocate batch `PyList` capacity via `ffi::PyList_New` + `PyList_SET_ITEM` (or pre-allocated `Vec<Bound<'py, PyDict>>`) in `append_record_batch_to_pylist` and `ArrowCursor::to_structs`, eliminating per-row `PyList::append` growth and `out.call_method1("extend", ...)` in `src/rs/vertebra-py/src/db/cursor.rs`[^rs-py-arrow][^rs-py-cursor].
- **CPython `PyDateTime` C-API + cached `tzinfo` (`src/rs/vertebra-py/src/db/arrow_py.rs`)**:
  - Convert epoch days to `(year: i32, month: u8, day: u8)` in pure Rust (civil-from-days arithmetic with Python `1..=9999` year bounds check raising `ValueError` on overflow).
  - Construct `date`, `time`, naive/UTC `datetime`, and `timedelta` directly via `pyo3::types::{PyDate, PyTime, PyDateTime, PyDelta, PyTzInfo}` (backed by CPython `PyDateTimeAPI` C-API) instead of importing Python classes and calling `epoch.__add__(delta)`[^rs-py-arrow].
  - Cache resolved `tzinfo` objects per `PyArrowDecodeHelpers` session in `HashMap<String, Bound<'py, PyAny>>` (handling UTC/`Z`/`+00:00`, fixed `±HH:MM` offsets via `PyTzInfo::fixed_offset`, and IANA names via `zoneinfo.ZoneInfo`) so a 10,000-row timestamp column resolves `ZoneInfo` ONCE instead of 10,000 times. For non-UTC aware timestamps, build UTC `PyDateTime` via C-API and call `.astimezone(tz_obj)` once per row.
- **Monomorphized `src/rs/vertebra-py/src/db/arrow_wire.rs::ArrowRows`**:
  - Pre-downcast each `RecordBatch`'s columns into a typed `enum WireColumn<'a>` once per batch, pre-parsing any column timezone once per batch instead of per cell (`zone.parse()`).
  - Format `Date32`/`Date64` and `Timestamp` values into a stack `[u8; 64]` buffer (`YYYY-MM-DD` / RFC 3339 / ISO-8601) without heap `String` allocations.
  - Implement `vertebra_db::wire_encode::RowWireEncoder::encode_row_into<S: WireCellSink>` directly on `ArrowRows` against `ch03:t01`'s monomorphized trait (replacing `&mut Emit<'_>` `dyn FnMut` with a generic `fn write_wire_cell<S: WireCellSink>(...)` monomorphized for JSON and MsgPack sinks) so zero virtual calls happen per cell[^rs-py-arrow-wire].

## Test Matrix

| Case | Verification Target | Assertion |
|---|---|---|
| All Arrow scalar, temporal (naive, UTC, fixed offset, IANA `ZoneInfo`), decimal, binary, nested list/struct/map, and dictionary types | `unit/db/test_arrow.py` | `to_pylist()` and `to_structs()` produce exact Python types, null handling, timezone offsets, and negative pre-1970 epoch dates |
| Out-of-range dates/timestamps, corrupted batches, and `KeyboardInterrupt` signal checks | `unit/db/test_arrow.py` | Preserves `ValueError` / `NotImplementedError` semantics and 4096-row signal checks |
| `to_json_buffer()` & `to_msgpack_buffer()` across all types and multi-batch IPC | `unit/extensions/sqlspec/test_arrow.py` | Monomorphized `arrow_wire.rs` produces byte-identical JSON and MsgPack output for scalars, dates, TZ timestamps, lists, and structs |

## Verification

```bash
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-py --lib --tests -- -D warnings && \
make dev-ext EXT=core && \
uv run --no-sync pytest src/py/tests/unit/db/test_arrow.py src/py/tests/unit/extensions/sqlspec/test_arrow.py -q --tb=short
```

## Acceptance Criteria

- [ ] `src/rs/vertebra-py/src/db/arrow_py.rs` downcasts columns once per `RecordBatch` and uses CPython `PyDateTime` C-API with cached `tzinfo` resolution.
- [ ] `src/rs/vertebra-py/src/db/cursor.rs::ArrowCursor::to_pylist` and `ArrowCursor::to_structs` eliminate per-cell `Any::downcast_ref` and Python `extend` calls.
- [ ] `src/rs/vertebra-py/src/db/arrow_wire.rs::ArrowRows` pre-downcasts columns and pre-parses timezones per batch, formats temporal cells on stack, and implements `RowWireEncoder::encode_row_into<S: WireCellSink>`.
- [ ] Scoped `cargo clippy`, `make dev-ext EXT=core`, and Arrow `pytest` suites exit 0.

[^ch-spec]: `../spec.md`
[^rs-py-arrow]: `src/rs/vertebra-py/src/db/arrow_py.rs`
[^rs-py-arrow-wire]: `src/rs/vertebra-py/src/db/arrow_wire.rs`
[^rs-py-cursor]: `src/rs/vertebra-py/src/db/cursor.rs`
