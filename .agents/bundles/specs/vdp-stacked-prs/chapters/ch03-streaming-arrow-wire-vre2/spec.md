---
type: Spec
flow_id: vdp-stacked-prs
parent_flow: vdp-stacked-prs
chapter_id: ch03-streaming-arrow-wire-vre2
title: "Streaming Arrow Wire Transcoder and Generalized VRE2"
description: "Lift pure-Rust streaming Arrow wire transcoding into vertebra-db, share ArrowCursor payloads zero-copy in response construction, and stream >64 MiB responses across VRE2 via SHM handoff or chunked fallback."
status: stable
state: completed
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
depends_on_chapters:
  - ch02-arrow-stream-and-c-abi
replan_trigger: null
plan_revision: 2
plan_commit: "9e85026a8"
current_task: null
last_verified_checkpoint: "4f63977c1"
last_reviewed_commit: 4f63977c1
generated:
  by: "flow/0.30.1"
  at: "2027-01-01T22:30:00Z"
verified:
  - by: "agent:code-reviewer"
    at: "2027-01-02T04:29:00Z"
    commit: "4f63977c1"
  - by: "agent:spec-reviewer"
    at: "2027-01-01T23:21:01Z"
    commit: "9e85026a8"
sources:
  - id: py-arrow-wire
    resource: repo:crates/vertebra-py/src/db/arrow_wire.rs::parse_fixed_offset_secs
    title: "Existing buffered Arrow wire encoder and timezone parser in vertebra-py"
  - id: db-wire-encode
    resource: repo:crates/vertebra-db/src/wire_encode.rs::RowWireEncoder
    title: "Shared JSON and MessagePack row encoding primitives"
  - id: db-arrow-shm
    resource: repo:crates/vertebra-db/src/arrow_shm.rs::ShmArrowFrameHeader
    title: "16-byte VTBARROW shared-memory Arrow IPC frame header"
  - id: py-cursor
    resource: repo:crates/vertebra-py/src/db/cursor.rs::ArrowCursor
    title: "ArrowCursor backing variants, release guard, and PEP 3118 buffer export"
  - id: py-response
    resource: repo:crates/vertebra-py/src/response.rs::snapshot_or_share
    title: "Zero-copy response body sharing seam for Python buffers"
  - id: core-ipc
    resource: repo:crates/vertebra-core/src/ipc.rs::FLAG_STREAMING
    title: "VRE2 response frame flag bits and pub/sub overflow codec"
  - id: core-shm
    resource: repo:crates/vertebra-core/src/shm.rs::ShmCapsule
    title: "ShmRegion and C-ABI ShmCapsule ownership handle"
  - id: core-shm-unix
    resource: repo:crates/vertebra-core/src/shm/unix.rs::create_overflow_region
    title: "Unix ShmRegion disarm_unlink and overflow region allocation"
  - id: core-shm-win
    resource: repo:crates/vertebra-core/src/shm/windows.rs
    title: "Windows ShmRegion disarm_unlink and cleanup lifecycle"
  - id: core-tiered
    resource: repo:crates/vertebra-core/src/transport/ring_pair/tiered.rs::TieredRingSet
    title: "Tiered VRE2 response rings and 64 MiB overflow response cap"
  - id: py-asgi-finalize
    resource: repo:crates/vertebra-py/src/asgi/finalize.rs::PreparedRawBody
    title: "PreparedRawBody response payload carrier across ASGI/WSGI/batch submission"
  - id: py-submit
    resource: repo:crates/vertebra-py/src/transport/submit.rs::ResponseSubmitter
    title: "Worker response submission path for SHM and embedded transports"
  - id: py-stream
    resource: repo:crates/vertebra-py/src/transport/stream.rs::StreamFramePart
    title: "Chunked VRE2 streaming submission and credit backpressure control"
  - id: http-shm-reader
    resource: repo:crates/vertebra-http/src/dispatcher/shm_reader.rs::ResponseReaderRegistry
    title: "Supervisor SHM response ring drainer and per-stream pump table"
  - id: http-streams
    resource: repo:crates/vertebra-http/src/dispatcher/streams.rs::ResponseStreamRegistry
    title: "Bounded response stream channels and disconnect reporting"
  - id: okf-adr010
    resource: repo:.agents/bundles/knowledge/decisions/adr-010-direct-db-to-http-data-plane.md
    title: "ADR-010 direct DB-to-HTTP data plane architecture record"
tags:
  - data-plane
  - arrow
  - streaming
  - vre2
  - shm
  - zero-copy
---

# Streaming Arrow Wire Transcoder and Generalized VRE2 (`#720`)

<!-- truth: start -->
- Resolves issue `#720` (`R05`) on top of `ch02-arrow-stream-and-c-abi` across `vertebra-db`, `vertebra-core`, `vertebra-py`, and `vertebra-http`.
- `vertebra_db::arrow_wire::ArrowWireTranscoder` runs in pure Rust (`--no-default-features --features arrow-ffi`) with `write_head`, `write_batch`, and `write_tail` over bounded chunk buffers for JSON array, NDJSON, enveloped JSON, MessagePack, and Arrow IPC stream formats [^py-arrow-wire][^db-wire-encode].
- `crates/vertebra-py/src/db/arrow_wire.rs` delegates to `vertebra_db::arrow_wire` so `ArrowCursor.to_json_buffer()`, `to_msgpack_buffer()`, and `arrow_py` share one encoder.
- `crates/vertebra-py/src/response.rs::snapshot_or_share` shares `ArrowCursor` (`ArrowBacking::{Region, Capsule, Bytes}`) zero-copy via `Bytes::from_owner`, slicing past the 16-byte `VTBARROW` prefix while carrying optional `ArrowShmHandoff` metadata (`shm_name`, `payload_offset`, `payload_len`, disarm handle) on `Response`, `PreparedRawBody`, and `ShmBatchBytes` [^py-cursor][^py-response][^py-asgi-finalize].
- `ShmRegion::disarm_unlink(&self)` uses interior mutability (`AtomicBool`) across Unix and Windows, and `ShmCapsule`, `CapsuleBacking`, and `ArrowCursorReleaseGuard` track named status and expose `disarm_unlink` for safe `FLAG_ARROW_SHM_REF` ownership transfer [^core-shm][^core-shm-unix][^core-shm-win].
- `VRE2` adds `FLAG_ARROW_SHM_REF` (`1 << 8`) with a `VASR` descriptor in `vertebra_core::ipc` for zero-copy named SHM handoff, plus deadlock-free progressive `FLAG_STREAMING` chunked fallback (pre-routing `> MAX_OVERFLOW_RESPONSE_SIZE` and flushing/dropping `SHM_RESPONSE_LOCK` before fallback) under >64 MiB payloads and `/dev/shm` `EPERM` sandboxes [^core-ipc][^core-tiered].
- End-to-end `Topology::Shm` tests verify >100 MiB streaming under both `FLAG_ARROW_SHM_REF` and progressive chunked fallback with bounded memory, and `ADR-010` records the updated data plane [^http-shm-reader][^okf-adr010].
<!-- truth: end -->

## 1. Specification, Context & Provenance

### Problem Statement & Objectives

Today, `crates/vertebra-py/src/db/arrow_wire.rs` collects every Arrow `RecordBatch` in memory before encoding JSON or MessagePack inside the Python extension crate [^py-arrow-wire]. Passing an `ArrowCursor` to `Response` copies the entire shared-memory payload in `snapshot_or_share` [^py-response]. Across `Topology::Shm`, responses above the 64 MiB `MAX_OVERFLOW_RESPONSE_SIZE` ceiling fail with `ResponseTooLarge`, and `/dev/shm` permission failures break overflow delivery [^core-tiered].

This chapter removes all three bottlenecks so multi-hundred-MiB Arrow and HTTP responses stream end-to-end with bounded memory across pure Rust and `Topology::Shm`.

### Codebase Anchors

- `crates/vertebra-py/src/db/arrow_wire.rs` encodes Arrow arrays via `vertebra_db::wire_encode::RowWireEncoder` and exports `parse_fixed_offset_secs` for `arrow_py.rs` [^py-arrow-wire][^db-wire-encode].
- `crates/vertebra-py/src/db/cursor.rs` manages `ArrowBacking::{Region, Capsule, Bytes}` behind `Arc<ArrowCursorReleaseGuard>` with Unix immediate unlink and Windows post-unmap temp-file cleanup [^py-cursor][^db-arrow-shm].
- `crates/vertebra-core/src/ipc.rs`, `tiered.rs`, `crates/vertebra-py/src/transport/{submit.rs,stream.rs}`, and `crates/vertebra-http/src/dispatcher/{shm_reader.rs,streams.rs}` implement the 24-byte `VRE2` header, credit-controlled `FLAG_STREAMING` frames, and one-shot `VROV` overflow regions [^core-ipc][^core-tiered][^py-submit][^py-stream][^http-shm-reader][^http-streams].

## 2. Requirements, Concrete Contracts & Architecture

### Functional Requirements

- **CH03-R1 (Pure-Rust Streaming Transcoder)**: Lift `arrow_wire.rs` into `crates/vertebra-db/src/arrow_wire.rs` under `feature = "arrow-ffi"` with zero `pyo3` dependency. Support `JsonArray`, `NdJson`, `EnvelopedJson`, `MsgPack` (both known-length array and streaming map sequence), and `ArrowIpcStream` via `write_head`, `write_batch`, and `write_tail` over bounded chunk buffers. Consume `RecordBatch`, `RecordBatchReader`, and `ArrowStreamSource` from `ch02` directly under `feature = "arrow-ffi"`. Keep `crates/vertebra-py/src/db/arrow_wire.rs` delegating to `vertebra-db`.
- **CH03-R2 (Zero-Copy `ArrowCursor` Sharing & Handoff Metadata)**: Extend `crates/vertebra-py/src/response.rs::snapshot_or_share` to recognize `ArrowCursor` (direct or via `memoryview`, full or subslice) and share `ArrowBacking::{Region, Capsule, Bytes}` zero-copy via `Bytes::from_owner`. Slice past the 16-byte `VTBARROW` `ShmArrowFrameHeader` for `Region`/`Capsule` backings, return `Bytes::new()` for zero-length slices, and pin `Arc<ArrowCursorReleaseGuard>` so Windows temp-file cleanup runs only after views unmap. Change `ShmRegion::disarm_unlink(&self)` to interior mutability (`AtomicBool`) on Unix and Windows, extend `ShmCapsule`, `CapsuleBacking`, and `ArrowCursorReleaseGuard` to track named status and support `disarm_unlink`, and carry optional `ArrowShmHandoff` metadata (`shm_name`, `payload_offset`, `payload_len`, disarm handle) on `Response`, `PreparedRawBody`, and `ShmBatchBytes`.
- **CH03-R3 (Generalized `VRE2` Handoff & Fallback)**: Add `FLAG_ARROW_SHM_REF = 1 << 8` and the `ArrowShmRefFrame` (`VASR`) descriptor codec in `crates/vertebra-core/src/ipc.rs`. Enable workers to publish named `VTBARROW` segments zero-copy via `FLAG_ARROW_SHM_REF` (disarming worker-side unlink on send success) and ingress `shm_reader.rs` to validate `payload_offset.checked_add(payload_len)` plus `payload_len == 0` before `ShmRegion::open_named`, unlink (on Unix immediately, on Windows on drop), and stream zero-copy `Bytes::from_owner` chunks directly from the mapping (with bounded streaming pump for `FrameReceiver::into_inner` and accurate `is_end_stream`/`size_hint`). Pre-route `> MAX_OVERFLOW_RESPONSE_SIZE` and flush + explicitly drop `SHM_RESPONSE_LOCK` before falling back to credit-controlled progressive `FLAG_STREAMING` frames on `ResponseTooLarge`, `ShmPermissionDenied` (testable via an injectable/env fault hook in `create_overflow_region`), or anonymous cursors.
- **CH03-R4 (Documentation & Verification)**: Verify >100 MiB end-to-end streaming in `Topology::Shm` with constant bounded memory for both `FLAG_ARROW_SHM_REF` and chunked fallback, and update `ADR-010` in present tense [^okf-adr010].

### Concrete Contracts

#### `crates/vertebra-db/src/arrow_wire.rs` (`#[cfg(feature = "arrow-ffi")]`)

- `pub const DEFAULT_WIRE_CHUNK_BYTES: usize = 64 * 1024;`
- `pub struct JsonEnvelope { pub prefix: Cow<'static, str>, pub suffix: Cow<'static, str>, pub count_field: Option<Cow<'static, str>> }`
- `pub enum ArrowWireFormat { JsonArray, NdJson, EnvelopedJson(JsonEnvelope), MsgPackArray { expected_rows: u32 }, MsgPackStream, ArrowIpcStream }`
- `pub struct ArrowWireTranscoder` with:
  - `pub fn new(schema: SchemaRef, format: ArrowWireFormat, chunk_limit: usize) -> Result<Self, String>`
  - `pub fn write_head<F>(&mut self, on_chunk: &mut F) -> Result<(), String> where F: FnMut(&[u8]) -> Result<(), String>`
  - `pub fn write_batch<F>(&mut self, batch: &RecordBatch, on_chunk: &mut F) -> Result<(), String> where F: FnMut(&[u8]) -> Result<(), String>`
  - `pub fn write_tail<F>(&mut self, on_chunk: &mut F) -> Result<(), String> where F: FnMut(&[u8]) -> Result<(), String>`
  - `pub fn rows_written(&self) -> u64`
  - `pub fn transcode_reader<R, F>(&mut self, reader: R, on_chunk: &mut F) -> Result<u64, String> where R: RecordBatchReader, F: FnMut(&[u8]) -> Result<(), String>`
  - `pub async fn transcode_stream<S, F>(&mut self, stream: &mut S, on_chunk: &mut F) -> Result<u64, String> where S: ArrowStreamSource + Unpin, F: FnMut(&[u8]) -> Result<(), String>` (gated directly on `arrow-ffi`, zero `transport` requirement)
- `pub fn encode_reader_to_wire<R: RecordBatchReader>(reader: R, format: WireOutputFormat) -> Result<Vec<u8>, String>` (preserves existing `WireOutputFormat::{JsonBytes, MsgPackBytes}` array semantics for `vertebra-py`).
- `pub fn parse_fixed_offset_secs(tz: &str) -> Option<i32>` (re-exported by `crates/vertebra-py/src/db/arrow_wire.rs` for `arrow_py.rs`).

#### `crates/vertebra-core/src/shm.rs`, `crates/vertebra-py/src/db/cursor.rs` & `crates/vertebra-py/src/response.rs`

- `ShmRegion::disarm_unlink(&self)` in `crates/vertebra-core/src/shm/{unix,windows}.rs`: interior-mutable via `AtomicBool` (`unlink_disarmed`) paired with the unlink mutex so `Arc<ShmRegion>` holders can disarm automatic drop cleanup without `&mut self` [^core-shm-unix][^core-shm-win].
- `ShmCapsule` (`crates/vertebra-core/src/shm.rs`), `CapsuleBacking`, and `ArrowCursorReleaseGuard` (`crates/vertebra-py/src/db/cursor.rs`): track named status (`is_named: bool`) and expose `disarm_unlink(&self)` (`disarm_unlink_fn` callback on `ShmCapsule`) so named `Region` and `Capsule` backings can transfer unlink responsibility atomically to ingress while anonymous backings stay on the streaming fallback path [^core-shm].
- `ArrowShmHandoff { pub shm_name: String, pub payload_offset: u64, pub payload_len: u64, disarm: Arc<ArrowCursorReleaseGuard> }`: optional metadata field carried on `Response` (`crates/vertebra-py/src/response.rs`), `PreparedRawBody` (`crates/vertebra-py/src/asgi/finalize.rs`), and `ShmBatchBytes` (`crates/vertebra-py/src/transport/submit.rs`).
- `ArrowCursor::share_buffer_slice(&self, buf_ptr: *const u8, buf_len: usize) -> Option<Bytes>` and `ArrowCursor::shm_handoff(&self, buf_ptr: *const u8, buf_len: usize) -> Option<ArrowShmHandoff>`:
  - Returns `Some(Bytes::new())` when `buf_len == 0` and the cursor is active.
  - Rejects released cursors or out-of-range pointers with `None`.
  - Constructs `OwnedArrowBytes { backing: ArrowBacking, _guard: Arc<ArrowCursorReleaseGuard>, start: usize, end: usize }` with `backing` declared before `_guard` so `MapViewOfFile` unmaps before `ArrowCursorReleaseGuard::drop` unlinks Windows temp files.
- `snapshot_or_share` checks `exporter.cast_exact::<crate::db::ArrowCursor>()` after `RawResponse` and returns zero-copy `Bytes` (plus optional `ArrowShmHandoff` when constructing `Response`, `PreparedRawBody`, or `ShmBatchBytes`) when `share_buffer_slice` matches.

#### `crates/vertebra-core/src/ipc.rs` & `VRE2` Wire Contract

- `pub const FLAG_ARROW_SHM_REF: u16 = 1 << 8;`
- `pub const ARROW_SHM_REF_MAGIC: [u8; 4] = *b"VASR";`
- `pub const ARROW_SHM_REF_VERSION: u16 = 1;`
- `pub const ARROW_SHM_REF_FLAG_UNLINK_ON_OPEN: u16 = 1 << 0;`
- `pub struct ArrowShmRefFrame { pub payload_offset: u64, pub payload_len: u64, pub unlink_on_open: bool, pub shm_name: String }`
- Wire layout (26-byte fixed header + UTF-8 `shm_name`, little-endian): `[magic: 4][version: u16][flags: u16][payload_offset: u64][payload_len: u64][name_len: u16][shm_name]`.
- `encode_arrow_shm_ref(&ArrowShmRefFrame) -> Result<Vec<u8>, ArrowShmRefError>` and `decode_arrow_shm_ref(&[u8]) -> Result<ArrowShmRefFrame, ArrowShmRefError>`.
- `TransportError::ShmPermissionDenied` in `crates/vertebra-core/src/transport/mod.rs` maps `RingPairError::Shm(err)` when `err.is_permission_error()` so `submit.rs` falls back cleanly to progressive `FLAG_STREAMING` frames. `crates/vertebra-core/src/shm/unix.rs::create_overflow_region` provides an explicit injectable/env fault hook (`VERTEBRA_SHM_FORCE_EPERM=1` and a test-injectable helper) that returns `EPERM` for deterministic `ShmPermissionDenied` testing.
- `submit_raw_inner` and `send_shm_batch` pre-route `headers_raw.len() + body.len() > MAX_OVERFLOW_RESPONSE_SIZE` and flush + explicitly drop `SHM_RESPONSE_LOCK` before invoking `submit_shm_stream_frames_on_transport` (which acquires `SHM_RESPONSE_LOCK` per chunk), re-acquiring `SHM_RESPONSE_LOCK` for remaining items in `send_shm_batch`.
- `shm_reader.rs` computes `payload_offset.checked_add(payload_len)` (plus `usize::try_from`) and handles `payload_len == 0` explicitly before calling `ShmRegion::open_named`. `FrameSource::ShmChunkSource` implements a bounded streaming pump in `FrameReceiver::into_inner` plus accurate `is_end_stream` and `size_hint`.
- `python/vertebra/_vertebra.pyi` and `crates/vertebra-py/src/lib.rs` export `STREAM_FLAG_ARROW_SHM_REF` in lockstep for `stubtest`.

### Non-Goals / Out-of-Scope

- Do not implement `ArrowSlabRing` or cross-UID `PeerAuthPolicy` in this chapter (owned by `ch04-ipc-cross-uid-slab-dbrpc`).
- Do not modify `ArrowStreamSource` or Arrow C ABI traits defined in `ch02-arrow-stream-and-c-abi`.
- Do not add `vertebra-db` as a Cargo dependency of `vertebra-http`; keep the `VASR` codec in `vertebra-core`.
- Do not change the default `MAX_OVERFLOW_RESPONSE_SIZE` constant (64 MiB) for one-shot `VROV` frames; responses past 64 MiB stream progressively or use `FLAG_ARROW_SHM_REF`.

### Failure Modes & Invariants

- **Bounded transcode buffers**: `ArrowWireTranscoder` flushes whenever its scratch buffer reaches `chunk_limit` and shrinks oversized scratch capacity after unusually wide rows so steady-state memory stays `O(chunk_limit)`.
- **Schema & row-count validation**: `write_batch` rejects column count/type mismatches against the schema passed to `new`; `MsgPackArray` rejects overflow beyond `expected_rows` and fails `write_tail` if fewer rows were written.
- **Safe SHM drop order**: `OwnedArrowBytes` drops `ArrowBacking` before `Arc<ArrowCursorReleaseGuard>` so Windows temp-file cleanup succeeds after views unmap and Unix mappings stay valid after `cursor.release()`.
- **Fail-closed SHM refs**: `shm_reader.rs` rejects malformed `VASR` descriptors, invalid names, or out-of-bounds `payload_offset + payload_len` without panicking, returning a 500 error (or `FLAG_ERROR` stream abort) and unlinking owned segments.
- **Bounded stream backpressure**: Progressive `FLAG_STREAMING` fallback consumes one credit per non-empty chunk via `StreamCreditRing` and aborts promptly when `ClosedStreamRing` reports client disconnect.

## 3. Documentation & OKF Knowledge Plan

Status: [1/1 files documented]

| Target File | Kind | Task | Summary of Update |
| --- | --- | --- | --- |
| `.agents/bundles/knowledge/decisions/adr-010-direct-db-to-http-data-plane.md` | OKF | `ch03:t03` | Update ADR-010 in present tense for `vertebra_db::arrow_wire::ArrowWireTranscoder`, zero-copy `ArrowCursor` sharing in `snapshot_or_share`, and `VRE2` `FLAG_ARROW_SHM_REF` + >64 MiB streaming fallback. |

## 4. Requirement-to-Task Traceability Matrix

| Req ID | Task ID | Target Files | Verification |
| --- | --- | --- | --- |
| `CH03-R1` | `ch03:t01` | `crates/vertebra-db/src/arrow_wire.rs`, `crates/vertebra-db/src/lib.rs`, `crates/vertebra-py/src/db/arrow_wire.rs` | `cargo test -p vertebra-db --no-default-features --features arrow-ffi arrow_wire --quiet` format, `ArrowStreamSource`, and bounded-chunk tests |
| `CH03-R2` | `ch03:t02` | `crates/vertebra-core/src/shm.rs`, `crates/vertebra-core/src/shm/{unix,windows}.rs`, `crates/vertebra-py/src/db/cursor.rs`, `crates/vertebra-py/src/response.rs` | `cargo test -p vertebra-core --lib shm --quiet` + `cargo test -p vertebra-py --lib response --quiet` pointer-identity zero-copy, `disarm_unlink(&self)`, `ArrowShmHandoff`, and post-release lifetime tests |
| `CH03-R3`, `CH03-R4` | `ch03:t03` | `crates/vertebra-core/src/{ipc.rs,shm.rs,shm/{unix,windows}.rs,bridge/mod.rs,transport/mod.rs,transport/ring_pair/tiered.rs}`, `crates/vertebra-py/src/{response.rs,db/cursor.rs,asgi/finalize.rs,transport/{submit.rs,stream.rs}}`, `crates/vertebra-http/src/{body.rs,dispatcher/shm_reader.rs,dispatcher/streams.rs}`, `adr-010-direct-db-to-http-data-plane.md` | `cargo test -p vertebra-core --lib ipc --quiet`, `cargo test -p vertebra-py --lib transport::submit --quiet` (real `RingPair` `FLAG_ARROW_SHM_REF` + lock-safe `EPERM`/`>64 MiB` fallback), `cargo test -p vertebra-http --test it arrow_vre2_streaming --quiet` (>100 MiB SHM ref + EPERM chunked fallback), `flow okf validate --strict` |

## 5. Implementation Plan

- [x] [4f63977] `ch03:t01` — Lift streaming `ArrowWireTranscoder` into `vertebra-db` and delegate from `vertebra-py` (`tasks/t01-lift-streaming-arrow-wire-transcoder.md`)
- [x] [4f63977] `ch03:t02` — Share `ArrowCursor` buffers zero-copy in `response.rs::snapshot_or_share` (`tasks/t02-zero-copy-arrow-cursor-response-sharing.md`)
- [x] [4f63977] `ch03:t03` — Generalize `VRE2` with `FLAG_ARROW_SHM_REF`, chunked fallback, >100 MiB SHM test, and ADR-010 sync (`tasks/t03-vre2-arrow-shm-ref-and-streaming-fallback.md`)

### Fast Chapter Check (< 60s)

```bash
cargo fmt --all -- --check \
  && cargo test -p vertebra-db --no-default-features --features arrow-ffi arrow_wire --quiet \
  && cargo test -p vertebra-core --lib ipc --quiet \
  && cargo test -p vertebra-py --lib response --quiet \
  && cargo test -p vertebra-py --lib transport::submit --quiet \
  && cargo test -p vertebra-http --test it arrow_vre2_streaming --quiet \
  && flow okf validate --strict --json \
  && make review-check
```

## 6. Current State & Remaining Plan Snapshot

- **State**: `completed` (`plan_revision: 2`, `last_verified_checkpoint: "4f63977c1"`, `last_reviewed_commit: "4f63977c1"`).
- **Completed**: `3/3` tasks (`ch03:t01`, `ch03:t02`, `ch03:t03`; `#720` resolved).
- **Next Action**: None (chapter completed and verified).

[^py-arrow-wire]: `crates/vertebra-py/src/db/arrow_wire.rs::parse_fixed_offset_secs` — Existing buffered Arrow wire encoder and timezone parser in `vertebra-py`.
[^db-wire-encode]: `crates/vertebra-db/src/wire_encode.rs::RowWireEncoder` — Shared JSON and MessagePack row encoding primitives.
[^db-arrow-shm]: `crates/vertebra-db/src/arrow_shm.rs::ShmArrowFrameHeader` — 16-byte `VTBARROW` shared-memory Arrow IPC frame header.
[^py-cursor]: `crates/vertebra-py/src/db/cursor.rs::ArrowCursor` — `ArrowCursor` backing variants, release guard, and PEP 3118 buffer export.
[^py-response]: `crates/vertebra-py/src/response.rs::snapshot_or_share` — Zero-copy response body sharing seam for Python buffers.
[^core-ipc]: `crates/vertebra-core/src/ipc.rs::FLAG_STREAMING` — `VRE2` response frame flag bits and pub/sub overflow codec.
[^core-shm]: `crates/vertebra-core/src/shm.rs::ShmCapsule` — `ShmRegion` and C-ABI `ShmCapsule` ownership handle.
[^core-shm-unix]: `crates/vertebra-core/src/shm/unix.rs::create_overflow_region` — Unix `ShmRegion::disarm_unlink` and overflow region allocation.
[^core-shm-win]: `crates/vertebra-core/src/shm/windows.rs` — Windows `ShmRegion::disarm_unlink` and cleanup lifecycle.
[^core-tiered]: `crates/vertebra-core/src/transport/ring_pair/tiered.rs::TieredRingSet` — Tiered `VRE2` response rings and 64 MiB overflow response cap.
[^py-asgi-finalize]: `crates/vertebra-py/src/asgi/finalize.rs::PreparedRawBody` — `PreparedRawBody` response payload carrier across ASGI/WSGI/batch submission.
[^py-submit]: `crates/vertebra-py/src/transport/submit.rs::ResponseSubmitter` — Worker response submission path for SHM and embedded transports.
[^py-stream]: `crates/vertebra-py/src/transport/stream.rs::StreamFramePart` — Chunked `VRE2` streaming submission and credit backpressure control.
[^http-shm-reader]: `crates/vertebra-http/src/dispatcher/shm_reader.rs::ResponseReaderRegistry` — Supervisor SHM response ring drainer and per-stream pump table.
[^http-streams]: `crates/vertebra-http/src/dispatcher/streams.rs::ResponseStreamRegistry` — Bounded response stream channels and disconnect reporting.
[^okf-adr010]: `.agents/bundles/knowledge/decisions/adr-010-direct-db-to-http-data-plane.md` — ADR-010 direct DB-to-HTTP data plane architecture record.
