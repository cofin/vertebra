---
type: Task
id: "ch10:t01"
chapter_id: ch10-bigquery-streaming-jobs-cancel
title: "Enable arrow-ipc lz4/zstd features and validate BodyCompression in arrow_ffi"
description: "Enable arrow-ipc lz4 and zstd decompression features on vertebra-db and vertebra-bigquery and update validate_ipc_record_batch to validate and accept LZ4_FRAME and ZSTD BodyCompression frames."
status: stable
state: completed
priority: P0
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - Cargo.toml
  - crates/vertebra-db/Cargo.toml
  - crates/vertebra-db/src/arrow_ffi.rs
  - crates/vertebra-db/src/arrow_shm.rs
  - crates/vertebra-bigquery/Cargo.toml
  - crates/vertebra-bigquery/src/arrow_ipc.rs
files:
  - crates/vertebra-db/Cargo.toml
  - crates/vertebra-db/src/arrow_ffi.rs
  - crates/vertebra-bigquery/Cargo.toml
tests:
  - crates/vertebra-db/src/arrow_ffi.rs
estimated_loc: 150
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: null
claimed_at: null
commit: "182b1beef"
sources:
  - id: db-cargo
    resource: repo:crates/vertebra-db/Cargo.toml
    title: "vertebra-db arrow-ffi feature and arrow-ipc dependency"
  - id: db-arrow-ffi
    resource: repo:crates/vertebra-db/src/arrow_ffi.rs::validate_ipc_record_batch
    title: "Arrow IPC RecordBatch validator and guarded stream decoder"
  - id: db-arrow-shm
    resource: repo:crates/vertebra-db/src/arrow_shm.rs::parse_ipc_stream_frames
    title: "Uncompressed raw IPC frame slicer for Storage Write pass-through"
  - id: bq-cargo
    resource: repo:crates/vertebra-bigquery/Cargo.toml
    title: "vertebra-bigquery arrow-ipc dependency declaration"
tags:
  - arrow-ipc
  - lz4
  - zstd
  - bigquery
---

# `ch10:t01` — Enable `arrow-ipc` `lz4`/`zstd` Features and Validate `BodyCompression` in `arrow_ffi`

## Objective & Scope Boundary

Fix the LZ4/ZSTD compression mismatch between BigQuery Storage Read API v1 (which negotiates `LZ4_FRAME` by default and supports `ZSTD`) and `vertebra-db::arrow_ffi`[^db-arrow-ffi] by enabling `arrow-ipc`'s `lz4` and `zstd` features on `vertebra-db`[^db-cargo] and `vertebra-bigquery`[^bq-cargo], and updating `validate_ipc_record_batch` to validate supported `BodyCompression` frames instead of rejecting `batch.compression().is_some()`.

Out of scope: changing `parse_ipc_stream_frames`[^db-arrow-shm] (used for uncompressed zero-copy Storage Write `AppendRows` framing), streaming Storage Read (`ch10:t02`), and query job submission or cancellation (`ch10:t03`).

## Bounded Read Manifest

- `Cargo.toml` — verify workspace `arrow-ipc` pin upgraded by `ch01:t01`.
- `crates/vertebra-db/Cargo.toml` — `arrow-ffi` feature list and optional `arrow-ipc` dependency.
- `crates/vertebra-db/src/arrow_ffi.rs` — `validate_ipc_record_batch`, `scan_arrow_ipc_stream`, `validate_arrow_ipc_file`, `decode_arrow_ipc_stream_guarded`, `decode_arrow_ipc`.
- `crates/vertebra-db/src/arrow_shm.rs` — inspect `parse_ipc_stream_frames` to confirm it stays isolated to uncompressed raw frame slicing.
- `crates/vertebra-bigquery/Cargo.toml` and `crates/vertebra-bigquery/src/arrow_ipc.rs` — verify `arrow-ipc` feature activation under `--no-default-features` and default features.

## Contracts & Edge Cases

- **Cargo feature wiring**:
  - In `crates/vertebra-db/Cargo.toml`, add `arrow-ipc/lz4` and `arrow-ipc/zstd` to `arrow-ffi` (using `arrow-ipc?/lz4`, `arrow-ipc?/zstd` alongside `dep:arrow-ipc`, or crate-scoped `arrow-ipc = { workspace = true, features = ["lz4", "zstd"], optional = true }`), and enable `features = ["lz4", "zstd"]` on `arrow-ipc` in `crates/vertebra-bigquery/Cargo.toml`. Both `lz4_flex` and `zstd` are already in the workspace dependency graph.
- **`validate_ipc_record_batch(batch, body_len)` (`crates/vertebra-db/src/arrow_ffi.rs`)**:
  - Inspect `batch.compression()`. When `Some(comp)`:
    - Reject any `comp.method() != arrow_ipc::BodyCompressionMethod::BUFFER` with a clear error message.
    - Accept `arrow_ipc::CompressionType::LZ4_FRAME` and `arrow_ipc::CompressionType::ZSTD`; reject any unrecognized/unsupported `CompressionType` value.
  - Keep all existing invariants intact: non-negative `batch.length()`, `ipc_range_within_body(buffer.offset(), buffer.length(), body_len)` for every buffer descriptor, and `node.null_count() <= node.length()` for every field node.
  - Update doc comments on `validate_ipc_record_batch`, `scan_arrow_ipc_stream`, `validate_arrow_ipc_file`, and `decode_arrow_ipc_stream_guarded` to accurately describe validated `LZ4_FRAME`/`ZSTD` `BodyCompression` support.
- **Decompression bomb protection**: `decode_arrow_ipc_stream_guarded(bytes, max_batch_bytes)` continues enforcing `record_batch_logical_memory_size(&batch) <= limit` after decompression and wraps `StreamReader` in `catch_unwind`.
- **DictionaryBatch support**: Both `RecordBatch` and `DictionaryBatch` headers route through `validate_ipc_record_batch`, so compressed dictionary batches validate under the exact same rules.

## Test Matrix

| Scenario | Layer | Target File | Expected Assertion |
| --- | --- | --- | --- |
| Round-trip `LZ4_FRAME` and `ZSTD` compressed Arrow IPC streams via `StreamWriter` + `IpcWriteOptions::try_with_compression` | Rust unit | `crates/vertebra-db/src/arrow_ffi.rs` | `scan_arrow_ipc_stream` and `decode_arrow_ipc_stream_guarded` succeed and recover exact column values. |
| Round-trip `LZ4_FRAME` and `ZSTD` compressed Arrow IPC files (`ARROW1`) via `FileWriter` | Rust unit | `crates/vertebra-db/src/arrow_ffi.rs` | `validate_arrow_ipc_file` and `decode_arrow_ipc` succeed and recover exact column values. |
| `max_batch_bytes` enforcement on decompressed `ZSTD` batch | Rust unit | `crates/vertebra-db/src/arrow_ffi.rs` | `decode_arrow_ipc_stream_guarded` rejects decompressed batch exceeding logical memory limit. |
| Corrupted/unknown `BodyCompression` codec ID or non-`BUFFER` method or out-of-bounds buffer slice | Rust unit | `crates/vertebra-db/src/arrow_ffi.rs` | `validate_ipc_record_batch` returns `Err(...)` without panicking. |
| Pure-Rust compilation without `pyo3` | Cargo check | `crates/vertebra-db`, `crates/vertebra-bigquery` | `cargo check -p vertebra-db --no-default-features --features arrow-ffi` and `cargo check -p vertebra-bigquery --no-default-features` succeed. |

## Verification

```bash
cargo test -p vertebra-db --features arrow-ffi --lib arrow_ffi && cargo check -p vertebra-db --no-default-features --features arrow-ffi && cargo check -p vertebra-bigquery --no-default-features && cargo clippy -p vertebra-db --features arrow-ffi --all-targets -- -D warnings
```

## Acceptance Criteria

- [x] `arrow-ipc` `lz4` and `zstd` features are enabled for `vertebra-db` (`arrow-ffi`) and `vertebra-bigquery`.
- [x] `validate_ipc_record_batch` accepts `BodyCompressionMethod::BUFFER` with `LZ4_FRAME` and `ZSTD` while rejecting unsupported codecs, unsupported methods, and out-of-bounds buffers.
- [x] `decode_arrow_ipc_stream_guarded` and `decode_arrow_ipc` decode both `LZ4_FRAME` and `ZSTD` streams/files and enforce `max_batch_bytes` post-decompression.
- [x] Unit tests in `crates/vertebra-db/src/arrow_ffi.rs` cover valid LZ4/ZSTD round-trips, memory limits, and negative codec/bounds cases, and pure-Rust checks pass.

[^db-cargo]: `crates/vertebra-db/Cargo.toml`
[^db-arrow-ffi]: `crates/vertebra-db/src/arrow_ffi.rs::validate_ipc_record_batch`
[^db-arrow-shm]: `crates/vertebra-db/src/arrow_shm.rs::parse_ipc_stream_frames`
[^bq-cargo]: `crates/vertebra-bigquery/Cargo.toml`
