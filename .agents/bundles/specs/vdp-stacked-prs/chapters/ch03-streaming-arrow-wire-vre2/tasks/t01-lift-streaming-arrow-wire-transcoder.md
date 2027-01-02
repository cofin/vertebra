---
type: Task
id: "ch03:t01"
chapter_id: ch03-streaming-arrow-wire-vre2
title: "Lift streaming ArrowWireTranscoder into vertebra-db"
description: "Move Arrow wire encoding from vertebra-py into pure-Rust vertebra-db with bounded streaming chunk output across five wire formats."
status: stable
state: completed
priority: P0
verification_strategy: behavior_tdd
worksheet_format: full
depends_on:
  - "ch02:t02"
read_set:
  - crates/vertebra-py/src/db/arrow_wire.rs
  - crates/vertebra-db/src/wire_encode.rs
  - crates/vertebra-db/src/lib.rs
  - crates/vertebra-db/Cargo.toml
  - crates/vertebra-db/tests/it/main.rs
files:
  - crates/vertebra-db/src/arrow_wire.rs
  - crates/vertebra-db/src/lib.rs
  - crates/vertebra-py/src/db/arrow_wire.rs
tests:
  - crates/vertebra-db/tests/it/arrow_wire.rs
  - crates/vertebra-db/tests/it/main.rs
estimated_loc: 620
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: "agent:executor"
claimed_at: "2027-01-02T03:00:00Z"
commit: "4f63977c1"
last_verified_at: "2027-01-02T04:29:00Z"
last_verified_commit: "4f63977c1"
verification_evidence: "Lifted streaming ArrowWireTranscoder into pure-Rust vertebra-db::arrow_wire with row-error rollback and scratch shrinking; verified via cargo check --no-default-features --features arrow-ffi, clippy, 8/8 arrow_wire unit+integration tests, and vertebra-py delegation tests."
sources:
  - id: py-arrow-wire
    resource: repo:crates/vertebra-py/src/db/arrow_wire.rs::parse_fixed_offset_secs
    title: "Existing buffered Arrow wire encoder and timezone parser"
  - id: db-wire-encode
    resource: repo:crates/vertebra-db/src/wire_encode.rs::RowWireEncoder
    title: "Shared JSON and MessagePack row encoding primitives"
  - id: db-lib
    resource: repo:crates/vertebra-db/src/lib.rs
    title: "vertebra-db feature-gated module exports"
  - id: db-cargo
    resource: repo:crates/vertebra-db/Cargo.toml
    title: "vertebra-db Cargo feature definitions"
tags:
  - arrow
  - streaming
  - wire-encoding
  - pure-rust
---

# `ch03:t01` — Lift streaming `ArrowWireTranscoder` into `vertebra-db`

## Objective & Scope Boundary

Move Arrow-to-wire encoding from `crates/vertebra-py/src/db/arrow_wire.rs` into pure-Rust `crates/vertebra-db/src/arrow_wire.rs` (`#[cfg(feature = "arrow-ffi")]`) as a streaming `ArrowWireTranscoder` (`write_head`, `write_batch`, `write_tail`) with bounded chunk buffers across JSON array, NDJSON, enveloped JSON, MessagePack, and Arrow IPC stream formats [^py-arrow-wire][^db-wire-encode]. Keep `crates/vertebra-py/src/db/arrow_wire.rs` as a thin delegating shim so `ArrowCursor.to_json_buffer()`, `to_msgpack_buffer()`, and `arrow_py.rs` remain compatible without touching `cursor.rs` or `arrow_py.rs`.

Out of scope: `ArrowCursor` zero-copy response sharing (`ch03:t02`) and `VRE2` transport framing (`ch03:t03`).

## Bounded Read Manifest

- `crates/vertebra-py/src/db/arrow_wire.rs` — Existing `WireColumn`, timestamp/date/decimal/nested formatting, and unit tests [^py-arrow-wire].
- `crates/vertebra-db/src/wire_encode.rs` — `WireCell`, `WireCellSink`, `WireOutputFormat`, `write_json_cell`, and MessagePack helpers [^db-wire-encode].
- `crates/vertebra-db/src/lib.rs` and `crates/vertebra-db/Cargo.toml` — Feature gates (`arrow-ffi`) and re-exports [^db-lib][^db-cargo].
- `crates/vertebra-db/tests/it/main.rs` — Consolidated `vertebra-db` integration test harness.

## Symbol & Signature Contracts

Implement the contracts defined in `chapters/ch03-streaming-arrow-wire-vre2/spec.md` Section 2:

- `crates/vertebra-db/src/arrow_wire.rs` (gated on `#[cfg(feature = "arrow-ffi")]`, zero `pyo3` usage):
  - `DEFAULT_WIRE_CHUNK_BYTES`, `JsonEnvelope`, `ArrowWireFormat`, `ArrowWireTranscoder`, `encode_reader_to_wire`, and `parse_fixed_offset_secs`.
  - Precompute JSON and MessagePack encoded column keys once in `ArrowWireTranscoder::new` from `schema` instead of per batch.
  - For `ArrowIpcStream`, hold `arrow_ipc::writer::StreamWriter<Vec<u8>>`, draining its internal `Vec<u8>` in `<= chunk_limit` slices after schema creation (`write_head`), each `write_batch`, and `finish()` (`write_tail`).
  - Define `ArrowWireTranscoder::transcode_stream` (consuming `crate::arrow_stream::ArrowStreamSource` from `ch02`) directly under `#[cfg(feature = "arrow-ffi")]` with zero `transport` gate, since `ch02:t01` lifted `ArrowStreamSource`, `CancelHandle`, and `TransportError` out of `feature = "transport"` into `arrow-ffi`.
- `crates/vertebra-db/src/lib.rs`:
  - Export `#[cfg(feature = "arrow-ffi")] pub mod arrow_wire;` and re-export `ArrowWireFormat`, `ArrowWireTranscoder`, `DEFAULT_WIRE_CHUNK_BYTES`, `JsonEnvelope`, `encode_reader_to_wire`, and `parse_fixed_offset_secs`.
- `crates/vertebra-py/src/db/arrow_wire.rs`:
  - Re-export `pub(super) use vertebra_db::arrow_wire::parse_fixed_offset_secs;`.
  - Implement `pub(super) fn encode(reader: GuardedIpcReader, format: WireOutputFormat) -> Result<Vec<u8>, String>` by delegating directly to `vertebra_db::arrow_wire::encode_reader_to_wire(reader, format)`.

## Edge Cases & Error Semantics

- **Zero-row streams**:
  - `JsonArray` emits `[]`.
  - `NdJson` emits empty output (zero lines).
  - `EnvelopedJson` emits `<prefix>[]<suffix>` (plus `,"<count_field>":0` before `<suffix>` when `count_field` is set).
  - `MsgPackArray { expected_rows: 0 }` emits `[0x90]`; `MsgPackStream` emits empty output.
  - `ArrowIpcStream` emits a valid Schema frame followed by the 8-byte EOS marker.
- **Invalid lifecycle calls**: Reject `chunk_limit == 0`, calling `write_batch` before `write_head` or after `write_tail`, duplicate `write_head` or `write_tail`, and `MsgPackArray` row count mismatch (`rows_written != expected_rows`) with descriptive `Err(String)`.
- **Schema & value validation**: Reject batches whose column count or field data types disagree with the transcoder's `schema`; reject non-finite floats in JSON formats, out-of-range dates/timestamps, invalid timezone strings, and unsupported Arrow types with `Err(String)` (matching existing `arrow_wire.rs` semantics).
- **Empty intermediate batches**: Skip zero-row `RecordBatch`es in row-oriented formats without emitting stray commas; preserve valid framing in `ArrowIpcStream`.
- **Bounded scratch memory**: Flush `self.buf` whenever `self.buf.len() >= self.chunk_limit`, and shrink `self.buf` back toward `self.chunk_limit` if a single huge row temporarily expanded capacity beyond `4 * self.chunk_limit`.

## Public-Seam Test Blueprint

Create `crates/vertebra-db/tests/it/arrow_wire.rs` (registered in `crates/vertebra-db/tests/it/main.rs` under `#[cfg(feature = "arrow-ffi")]`):

1. **Five-format fidelity matrix**: Transcode multi-batch Arrow streams containing all supported scalar, decimal, date, timezone-aware timestamp, binary, list, and nested struct columns across `JsonArray`, `NdJson`, `EnvelopedJson` (with and without `count_field`), `MsgPackArray`, `MsgPackStream`, and `ArrowIpcStream`; decode each output back and assert exact value parity.
2. **Bounded chunk streaming**: Feed 200+ batches (multi-MiB total) through `ArrowWireTranscoder` with `chunk_limit = 4096`; assert multiple chunks are emitted progressively during `write_batch` (before `write_tail`), peak buffered chunk size stays bounded, and reassembled output parses cleanly.
3. **Zero-row and error paths**: Verify all five formats on 0-row streams, verify `chunk_limit == 0`, out-of-order `write_batch`/`write_tail`, `MsgPackArray` count mismatch, NaN/Inf rejection, invalid timezone rejection, and batch schema mismatch.
4. **Async `ArrowStreamSource` test (`#[cfg(feature = "arrow-ffi")]`)**: Stream batches through `transcode_stream` from a multi-batch `ArrowStreamSource` implementation under `--no-default-features --features arrow-ffi` and verify exact parity and error propagation.
5. **PyO3 delegation**: Retain unit test coverage in `crates/vertebra-py` verifying `ArrowCursor.to_json_buffer()` and `to_msgpack_buffer()` preserve identical outputs.

## Verification

```bash
cargo test -p vertebra-db --no-default-features --features arrow-ffi arrow_wire --quiet \
  && cargo test -p vertebra-py --lib db::arrow_wire --quiet
```

## Acceptance Criteria

- `cargo check -p vertebra-db --no-default-features --features arrow-ffi` succeeds with zero `pyo3` linkage.
- `ArrowWireTranscoder` streams all five formats via `write_head`, `write_batch`, and `write_tail` using bounded chunk buffers.
- `crates/vertebra-py/src/db/arrow_wire.rs` delegates to `vertebra_db::arrow_wire` with zero duplicated column formatting logic.
- All unit and integration tests for `vertebra-db` and `vertebra-py` pass.

## Notes & Discoveries

- `crates/vertebra-py/src/db/arrow_py.rs` imports `parse_fixed_offset_secs` from `super::arrow_wire`; re-exporting it from `vertebra_db::arrow_wire` preserves compilation without altering `arrow_py.rs`.
- `ch02:t01` lifted `BoxFuture`, `CancelHandle`, and `TransportError` into unconditional `cancel.rs` and placed `ArrowStreamSource` directly under `feature = "arrow-ffi"`, so `transcode_stream` compiles cleanly under `--no-default-features --features arrow-ffi` and inside `vertebra-py` without enabling `transport`.

[^py-arrow-wire]: `crates/vertebra-py/src/db/arrow_wire.rs::parse_fixed_offset_secs` — Existing buffered Arrow wire encoder and timezone parser.
[^db-wire-encode]: `crates/vertebra-db/src/wire_encode.rs::RowWireEncoder` — Shared JSON and MessagePack row encoding primitives.
[^db-lib]: `crates/vertebra-db/src/lib.rs` — `vertebra-db` feature-gated module exports.
[^db-cargo]: `crates/vertebra-db/Cargo.toml` — `vertebra-db` Cargo feature definitions.
