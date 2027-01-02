---
type: Task
id: "ch03:t03"
chapter_id: ch03-streaming-arrow-wire-vre2
title: "Generalize VRE2 with FLAG_ARROW_SHM_REF, chunked fallback, and ADR-010"
description: "Add zero-copy FLAG_ARROW_SHM_REF handoff and automatic >64 MiB / EPERM progressive FLAG_STREAMING fallback across VRE2, verified by a >100 MiB SHM test."
status: stable
state: completed
priority: P0
verification_strategy: integration_acceptance
worksheet_format: full
depends_on:
  - "ch03:t01"
  - "ch03:t02"
read_set:
  - crates/vertebra-core/src/ipc.rs
  - crates/vertebra-core/src/shm.rs
  - crates/vertebra-core/src/shm/unix.rs
  - crates/vertebra-core/src/shm/windows.rs
  - crates/vertebra-core/src/bridge/mod.rs
  - crates/vertebra-core/src/transport/mod.rs
  - crates/vertebra-core/src/transport/ring_pair.rs
  - crates/vertebra-core/src/transport/ring_pair/tiered.rs
  - crates/vertebra-py/src/lib.rs
  - crates/vertebra-py/src/response.rs
  - crates/vertebra-py/src/db/cursor.rs
  - crates/vertebra-py/src/asgi/finalize.rs
  - crates/vertebra-py/src/transport/submit.rs
  - crates/vertebra-py/src/transport/stream.rs
  - crates/vertebra-http/src/body.rs
  - crates/vertebra-http/src/dispatcher/shm_reader.rs
  - crates/vertebra-http/src/dispatcher/streams.rs
  - crates/vertebra-http/tests/it/main.rs
  - crates/vertebra-http/tests/it/streaming_body.rs
  - python/vertebra/_vertebra.pyi
  - .agents/bundles/knowledge/decisions/adr-010-direct-db-to-http-data-plane.md
files:
  - crates/vertebra-core/src/ipc.rs
  - crates/vertebra-core/src/shm.rs
  - crates/vertebra-core/src/shm/unix.rs
  - crates/vertebra-core/src/shm/windows.rs
  - crates/vertebra-core/src/bridge/mod.rs
  - crates/vertebra-core/src/transport/mod.rs
  - crates/vertebra-core/src/transport/ring_pair/tiered.rs
  - crates/vertebra-py/src/lib.rs
  - crates/vertebra-py/src/response.rs
  - crates/vertebra-py/src/db/cursor.rs
  - crates/vertebra-py/src/asgi/finalize.rs
  - crates/vertebra-py/src/transport/submit.rs
  - crates/vertebra-py/src/transport/stream.rs
  - crates/vertebra-http/src/body.rs
  - crates/vertebra-http/src/dispatcher/shm_reader.rs
  - crates/vertebra-http/src/dispatcher/streams.rs
  - python/vertebra/_vertebra.pyi
  - .agents/bundles/knowledge/decisions/adr-010-direct-db-to-http-data-plane.md
tests:
  - crates/vertebra-core/src/ipc.rs
  - crates/vertebra-py/src/transport/submit.rs
  - crates/vertebra-http/tests/it/arrow_vre2_streaming.rs
  - crates/vertebra-http/tests/it/main.rs
estimated_loc: 780
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: "agent:executor"
claimed_at: "2027-01-02T03:10:00Z"
commit: "4f63977c1"
last_verified_at: "2027-01-02T04:29:00Z"
last_verified_commit: "4f63977c1"
verification_evidence: "Generalized VRE2 with FLAG_ARROW_SHM_REF (VASR) strict name validation, open-before-unlink VTBARROW verification, dropped-frame cleanup, claim-before-send/commit/abort handoff, >64 MiB and EPERM progressive FLAG_STREAMING fallback, HEAD Content-Length preservation, and ADR-010 sync; verified via 6/6 unsandboxed arrow_vre2_streaming tests (including 104 MiB SHM ref and 104 MiB progressive streaming), 8/8 ipc, 30/30 vertebra-py, stubtest vertebra._vertebra, flow okf validate, and make review-check."
sources:
  - id: core-ipc
    resource: repo:crates/vertebra-core/src/ipc.rs::FLAG_STREAMING
    title: "VRE2 frame flags and overflow frame codec"
  - id: core-shm
    resource: repo:crates/vertebra-core/src/shm.rs::ShmCapsule
    title: "ShmRegion and ShmCapsule ownership abstractions"
  - id: core-shm-unix
    resource: repo:crates/vertebra-core/src/shm/unix.rs::create_overflow_region
    title: "Unix overflow SHM creation and fault injection seam"
  - id: core-shm-win
    resource: repo:crates/vertebra-core/src/shm/windows.rs
    title: "Windows SHM cleanup and disarm_unlink implementation"
  - id: core-bridge
    resource: repo:crates/vertebra-core/src/bridge/mod.rs::ResponseStreamFrame
    title: "ResponseStreamFrame flag predicates"
  - id: core-transport
    resource: repo:crates/vertebra-core/src/transport/mod.rs::Transport
    title: "Transport error mapping and SHM send wrappers"
  - id: core-tiered
    resource: repo:crates/vertebra-core/src/transport/ring_pair/tiered.rs::TieredRingSet
    title: "Tiered VRE2 response rings and 64 MiB overflow cap"
  - id: py-response
    resource: repo:crates/vertebra-py/src/response.rs::Response
    title: "Response struct carrying optional ArrowShmHandoff metadata"
  - id: py-cursor
    resource: repo:crates/vertebra-py/src/db/cursor.rs::ArrowCursor
    title: "ArrowCursor named backing status and disarm_unlink guard"
  - id: py-asgi-finalize
    resource: repo:crates/vertebra-py/src/asgi/finalize.rs::PreparedRawBody
    title: "PreparedRawBody payload container across ASGI/WSGI/batch submission"
  - id: py-submit
    resource: repo:crates/vertebra-py/src/transport/submit.rs::ResponseSubmitter
    title: "Worker SHM response submission seam"
  - id: py-stream
    resource: repo:crates/vertebra-py/src/transport/stream.rs::StreamFramePart
    title: "Worker SHM streaming chunker and flow-control credits"
  - id: http-body
    resource: repo:crates/vertebra-http/src/body.rs::FrameReceiver
    title: "HTTP progressive FrameReceiver and PendingResponse types"
  - id: http-shm-reader
    resource: repo:crates/vertebra-http/src/dispatcher/shm_reader.rs::ResponseReaderRegistry
    title: "SHM response ring drainer and per-stream pump"
  - id: http-streams
    resource: repo:crates/vertebra-http/src/dispatcher/streams.rs::ResponseStreamRegistry
    title: "ResponseStreamRegistry channel management"
  - id: okf-adr010
    resource: repo:.agents/bundles/knowledge/decisions/adr-010-direct-db-to-http-data-plane.md
    title: "ADR-010 direct DB-to-HTTP data plane architecture record"
tags:
  - vre2
  - shm
  - streaming
  - backpressure
  - docs
---

# `ch03:t03` — Generalize `VRE2` with `FLAG_ARROW_SHM_REF`, chunked fallback, and ADR-010

## Objective & Scope Boundary

Generalize `VRE2` across `vertebra-core`, `vertebra-py`, and `vertebra-http` to support:
1. Zero-copy named SHM handoff via `FLAG_ARROW_SHM_REF` (`VASR` descriptor) so large `VTBARROW` Arrow payloads bypass ring copies and the 64 MiB overflow cap [^core-ipc][^core-tiered].
2. Automatic progressive `FLAG_STREAMING` chunked fallback for responses exceeding `MAX_OVERFLOW_RESPONSE_SIZE` (64 MiB) or when `/dev/shm` overflow creation fails with permission errors (`EPERM`/`EACCES`/`EROFS`/`ENOSYS`) [^py-submit][^py-stream].
3. End-to-end >100 MiB streaming verification in `Topology::Shm` with constant bounded memory, plus present-tense OKF sync of `ADR-010` [^http-shm-reader][^okf-adr010].

Out of scope: `ArrowSlabRing` (`ch04:t02`), `PeerAuthPolicy` (`ch04:t01`), and cross-process DBRPC (`ch04:t03`).

## Bounded Read Manifest

- `crates/vertebra-core/src/ipc.rs`, `shm.rs`, `shm/{unix.rs,windows.rs}`, and `bridge/mod.rs` — `VRE2` flag bits, `ShmRegion::disarm_unlink(&self)`, `create_overflow_region`, and `ResponseStreamFrame` [^core-ipc][^core-shm][^core-shm-unix][^core-shm-win][^core-bridge].
- `crates/vertebra-core/src/transport/{mod.rs,ring_pair.rs,ring_pair/tiered.rs}` — `TransportError`, `TieredRingSet`, and `MAX_OVERFLOW_RESPONSE_SIZE` [^core-transport][^core-tiered].
- `crates/vertebra-py/src/{lib.rs,response.rs,db/cursor.rs,asgi/finalize.rs,transport/submit.rs,transport/stream.rs}` and `python/vertebra/_vertebra.pyi` — `Response`/`PreparedRawBody`/`ShmBatchBytes` handoff metadata, worker submission, `SHM_RESPONSE_LOCK`, chunking, credit flow control, and module exports [^py-response][^py-cursor][^py-asgi-finalize][^py-submit][^py-stream].
- `crates/vertebra-http/src/{body.rs,dispatcher/shm_reader.rs,dispatcher/streams.rs}` — `FrameReceiver`, `PendingResponse`, `drain_worker`, and `ResponseStreamRegistry` [^http-body][^http-shm-reader][^http-streams].
- `crates/vertebra-http/tests/it/{main.rs,streaming_body.rs}` — Existing HTTP streaming test harness.
- `.agents/bundles/knowledge/decisions/adr-010-direct-db-to-http-data-plane.md` — ADR-010 documentation target [^okf-adr010].

## Symbol & Signature Contracts

Implement the contracts defined in `chapters/ch03-streaming-arrow-wire-vre2/spec.md` Section 2:

- **`vertebra-core/src/ipc.rs`**:
  - Define `FLAG_ARROW_SHM_REF: u16 = 1 << 8`, `ARROW_SHM_REF_MAGIC`, `ARROW_SHM_REF_VERSION`, `ARROW_SHM_REF_FLAG_UNLINK_ON_OPEN`, `ArrowShmRefFrame`, `ArrowShmRefError`, `encode_arrow_shm_ref`, and `decode_arrow_shm_ref`.
- **`vertebra-core/src/bridge/mod.rs`**:
  - Add `ResponseStreamFrame::is_arrow_shm_ref(&self) -> bool`.
- **`crates/vertebra-core/src/shm/{unix.rs,windows.rs}` & `shm.rs`**:
  - Add an explicit injectable/env fault hook in `crates/vertebra-core/src/shm/unix.rs::create_overflow_region` (checking `VERTEBRA_SHM_FORCE_EPERM=1` plus an injectable test hook `set_force_overflow_eperm` / `create_overflow_region_with_options`) returning `Err(ShmError::Sys(io::Error::from_raw_os_error(libc::EPERM)))` so `ShmPermissionDenied` fallback paths are deterministically testable.
  - Reuse the interior-mutable `ShmRegion::disarm_unlink(&self)` (`AtomicBool`) and `ShmCapsule`/`CapsuleBacking`/`ArrowCursorReleaseGuard` named-status + `disarm_unlink` seam established in `ch03:t02`.
- **`vertebra-core/src/transport/{mod.rs,ring_pair/tiered.rs}`**:
  - Add `TransportError::ShmPermissionDenied` and map `RingPairError::Shm(err)` with `err.is_permission_error()` to it in `map_ring_pair_error`.
  - Add `Transport::send_arrow_shm_ref(&self, correlation_id: u64, status: u16, headers_raw: &[u8], shm_ref: &ArrowShmRefFrame) -> Result<(), TransportError>` sending `FLAG_FINAL | FLAG_ARROW_SHM_REF` through `TieredRingSet::send_response_with_flags_blocking`.
- **`crates/vertebra-py/src/{lib.rs,response.rs,db/cursor.rs,asgi/finalize.rs,transport/submit.rs,transport/stream.rs}` & `python/vertebra/_vertebra.pyi`**:
  - Export `STREAM_FLAG_ARROW_SHM_REF` on `_vertebra` and declare it in `_vertebra.pyi`.
  - Carry optional `ArrowShmHandoff` metadata (`shm_name`, `payload_offset`, `payload_len`, disarm handle) on `Response`, `PreparedRawBody`, and `ShmBatchBytes` (preserving it through `prepare_raw_body`, `submit_raw_inner`, `submit_flushed`, `submit_batch_flushed`, and `submit_batch_raw_shm`).
  - When a submitted body carries a named `ArrowShmHandoff` (`ArrowBacking::Region` or `ArrowBacking::Capsule` with `is_named() == true`), send it zero-copy via `Transport::send_arrow_shm_ref` (`payload_offset`, `payload_len`, `unlink_on_open = true`) and call `handoff.disarm_unlink()` strictly after `send_arrow_shm_ref` succeeds; fall back transparently to progressive `FLAG_STREAMING` chunks when the cursor is anonymous (`EPERM` fallback) or `Bytes`-backed.
  - **Deadlock-free `SHM_RESPONSE_LOCK` fallback discipline** in `submit_raw_inner` and `send_shm_batch`:
    - Pre-route responses whose `headers_raw.len().saturating_add(body.len()) > MAX_OVERFLOW_RESPONSE_SIZE` BEFORE acquiring `SHM_RESPONSE_LOCK` directly into `submit_shm_stream_frames_on_transport` with `FLAG_STREAMING | FLAG_HEADERS_SENT | FLAG_FINAL`.
    - Whenever `send_shm_response_inline_or_detached`, `send_shm_response_detached`, or `send_shm_batch` encounters `TransportError::ResponseTooLarge` or `TransportError::ShmPermissionDenied` (or encounters a `> MAX_OVERFLOW_RESPONSE_SIZE` item mid-batch), flush any pending notification (`flush_shm_response_notification`), **explicitly `drop(shm_guard)` releasing `SHM_RESPONSE_LOCK`** before calling `submit_shm_stream_frames_on_transport` (which acquires `SHM_RESPONSE_LOCK` per chunk), and in `send_shm_batch` re-acquire `SHM_RESPONSE_LOCK` before continuing with remaining batch items.
- **`crates/vertebra-http/src/{body.rs,dispatcher/shm_reader.rs,dispatcher/streams.rs}`**:
  - Add a zero-copy `ShmChunkSource` variant in `body.rs::FrameSource` (yielding bounded 256 KiB `Bytes::from_owner` slices over `Arc<ShmRegion>` with Windows unlink-on-drop guard when `unlink_on_open` is set) so `FrameReceiver` streams >100 MiB directly from `mmap` with zero heap copy.
  - In `body.rs::FrameReceiver`: implement a bounded streaming pump for `FrameReceiver::into_inner` when `self.source` is `FrameSource::ShmChunkSource` (spawning a bounded `mpsc::channel` producer feeding `<= 256 KiB` zero-copy slices with backpressure instead of eagerly buffering the full region), and implement `Body::is_end_stream(&self)` (`offset >= end`) and `Body::size_hint(&self)` (`SizeHint::with_exact((end - offset) as u64)`) for `FrameSource::ShmChunkSource`.
  - In `shm_reader.rs::drain_worker`, detect `FLAG_ARROW_SHM_REF` frames (both unary `FLAG_FINAL | FLAG_ARROW_SHM_REF` and streaming `FLAG_STREAMING | FLAG_ARROW_SHM_REF`), decode `ArrowShmRefFrame`, compute `payload_offset.checked_add(payload_len)` (plus `usize::try_from` validation) and handle `payload_len == 0` explicitly BEFORE calling `ShmRegion::open_named` (avoiding `ShmError::InvalidSize` on zero-length open by validating via `open_named_full`, unlinking if `unlink_on_open`, and emitting an empty `Bytes::new()` body), validate `payload_end <= region.len()` (and `VTBARROW` magic when `payload_offset == 16`), unlink immediately on Unix if `unlink_on_open` is set, and emit the zero-copy `FrameReceiver` into `PendingResponse` or the active `ResponseStreamRegistry` pump.
- **`.agents/bundles/knowledge/decisions/adr-010-direct-db-to-http-data-plane.md`**:
  - Update truth block, decision body, consequences, and `sources`/footnotes in present tense to reflect `vertebra_db::arrow_wire::ArrowWireTranscoder`, zero-copy `ArrowCursor` sharing, and `VRE2` `FLAG_ARROW_SHM_REF` / >64 MiB progressive streaming.

## Edge Cases & Error Semantics

- **Corrupt, overflow, or zero-length `VASR` frame**: Truncated header, bad magic, unsupported version, empty/invalid `shm_name`, `payload_offset.checked_add(payload_len)` overflow, `usize` narrowing overflow, or missing SHM segment fails closed with a `500` unary response (or `FLAG_ERROR` stream termination) without panicking. `payload_len == 0` is handled explicitly before `ShmRegion::open_named` so zero-length slices never trigger `ShmError::InvalidSize`.
- **Unix vs Windows unlink timing**: On Unix, unlink the named segment immediately after `open_named` succeeds while the `mmap` stays readable until `ShmChunkSource` drops. On Windows, defer `shm_unlink_named` to `Drop` after `ShmRegion` unmaps.
- **`SHM_RESPONSE_LOCK` non-reentrancy**: Because `submit_shm_stream_frames_on_transport` acquires `SHM_RESPONSE_LOCK` per chunk, callers in `submit_raw_inner` and `send_shm_batch` must never call it while holding `SHM_RESPONSE_LOCK` — pre-routing `> MAX_OVERFLOW_RESPONSE_SIZE` before locking and flushing + explicitly dropping the guard before fallback (re-acquiring for remaining batch items in `send_shm_batch`).
- **`/dev/shm` `EPERM` sandbox fallback**: Under simulated `EPERM` via the explicit fault hook in `create_overflow_region` (`VERTEBRA_SHM_FORCE_EPERM=1` or test toggle), overflow region creation returns `ShmPermissionDenied` and workers seamlessly emit progressive `FLAG_STREAMING` frames without dropping the response or deadlocking on `SHM_RESPONSE_LOCK`.
- **Client disconnect mid-stream**: Dropping the HTTP response body triggers `ResponseStreamRegistry::close_stream_on_disconnect`, pushing `request_id` into `ClosedStreamRing`; the worker stops sending chunks promptly and frees in-flight state.
- **Header size limit on fallback**: Preserve `validate_stream_headers` check so oversized compact headers (> `max_stream_frame_payload`) still fail cleanly rather than looping infinitely.

## Public-Seam Test Blueprint

1. **`crates/vertebra-core/src/ipc.rs` unit tests**: Round-trip `ArrowShmRefFrame` encoding/decoding and reject truncated frames, bad magic, bad version, zero-length name, trailing garbage, and invalid UTF-8.
2. **Worker-side `crates/vertebra-py/src/transport/submit.rs` tests driving a real `RingPair`**:
   - **Named `Region` & `Capsule` `FLAG_ARROW_SHM_REF` + unlink disarm**: Submit `Response` / `PreparedRawBody` / `ShmBatchBytes` carrying named `ArrowBacking::Region` and `ArrowBacking::Capsule` over a real `RingPair`, assert `FLAG_ARROW_SHM_REF` frame receipt with exact `VASR` descriptor, drop worker cursor/response, and assert the named segment remains openable on ingress (proving unlink was disarmed). Verify anonymous `Region` and `Bytes` cursors do not emit `FLAG_ARROW_SHM_REF`.
   - **Lock-safe `EPERM` and `> 64 MiB` fallback without `SHM_RESPONSE_LOCK` deadlock**: Trigger `create_overflow_region` `EPERM` fault hook AND submit `> MAX_OVERFLOW_RESPONSE_SIZE` responses through both `submit_raw_inner` and `send_shm_batch` (with normal items before and after the fallback item in the same batch) over a real `RingPair` with a draining reader thread granting credits; assert complete receipt of every item without deadlock.
3. **`crates/vertebra-http/tests/it/arrow_vre2_streaming.rs`** (registered in `crates/vertebra-http/tests/it/main.rs`):
   - **>100 MiB `FLAG_ARROW_SHM_REF` E2E test in `Topology::Shm`**: Write a 104 MiB `VTBARROW` Arrow IPC segment, send `FLAG_FINAL | FLAG_ARROW_SHM_REF` over `RingPair` -> `ShmDispatcher` + `spawn_response_readers`, verify `size_hint()` exact length and `is_end_stream()`, drain the HTTP `ResponseBody` frame-by-frame (and test `FrameReceiver::into_inner` bounded streaming pump), verify exact 104 MiB byte count and deterministic checksum, verify chunk size is bounded (`<= 256 KiB`), and verify the named SHM segment is unlinked after delivery.
   - **Zero-length `FLAG_ARROW_SHM_REF` & checked-overflow negative tests**: Send `payload_len == 0` (assert clean empty 200 response + unlink) and `payload_offset = u64::MAX, payload_len = 16` (assert fail-closed 500 without panic).
   - **>100 MiB progressive `FLAG_STREAMING` fallback E2E test in `Topology::Shm`**: Stream 104 MiB (> 64 MiB `MAX_OVERFLOW_RESPONSE_SIZE`) across `RingPair` with credit backpressure (`stream_queue_depth = 16`), verify bounded in-flight frame count (`<= 16`), exact 104 MiB checksum, and prompt abort when the client drops the receiver early.
   - **Simulated `EPERM` fallback test**: Force overflow `EPERM` via the `create_overflow_region` fault hook and verify automatic progressive `FLAG_STREAMING` delivery succeeds.
   - **Malformed `VASR` negative tests**: Send truncated/corrupt/out-of-bounds `FLAG_ARROW_SHM_REF` frames and assert fail-closed 500 response without crashing the reader task.

## Verification

```bash
cargo fmt --all -- --check \
  && cargo test -p vertebra-core --lib ipc --quiet \
  && cargo test -p vertebra-py --lib transport::submit --quiet \
  && cargo test -p vertebra-http --test it arrow_vre2_streaming --quiet \
  && flow okf validate --strict --json \
  && make review-check
```

## Acceptance Criteria

- `FLAG_ARROW_SHM_REF` hands off >100 MiB `VTBARROW` segments across `Topology::Shm` zero-copy and unlinks segments cleanly.
- Responses exceeding 64 MiB or hitting `/dev/shm` `EPERM` automatically stream via credit-controlled `FLAG_STREAMING` chunks with bounded memory.
- Malformed `VASR` descriptors fail closed without crashing `ResponseReaderRegistry`.
- `python/vertebra/_vertebra.pyi` matches `_vertebra` exports (`STREAM_FLAG_ARROW_SHM_REF`).
- `ADR-010` is updated in present tense and passes `flow okf validate --strict --json`.

## Notes & Discoveries

- `vertebra-http` depends on `vertebra-core` rather than `vertebra-db`; placing `ArrowShmRefFrame` in `vertebra_core::ipc` keeps crate layering intact.
- `ResponseStreamRegistry` + `StreamPump` already enforce `stream_queue_depth` credits over `StreamCreditRing`, bounding peak buffered frames during >100 MiB fallback streams.

[^core-ipc]: `crates/vertebra-core/src/ipc.rs::FLAG_STREAMING` — `VRE2` frame flags and overflow frame codec.
[^core-shm]: `crates/vertebra-core/src/shm.rs::ShmCapsule` — `ShmRegion` and `ShmCapsule` ownership abstractions.
[^core-shm-unix]: `crates/vertebra-core/src/shm/unix.rs::create_overflow_region` — Unix overflow SHM creation and fault injection seam.
[^core-shm-win]: `crates/vertebra-core/src/shm/windows.rs` — Windows SHM cleanup and `disarm_unlink` implementation.
[^core-bridge]: `crates/vertebra-core/src/bridge/mod.rs::ResponseStreamFrame` — `ResponseStreamFrame` flag predicates.
[^core-transport]: `crates/vertebra-core/src/transport/mod.rs::Transport` — Transport error mapping and SHM send wrappers.
[^core-tiered]: `crates/vertebra-core/src/transport/ring_pair/tiered.rs::TieredRingSet` — Tiered `VRE2` response rings and 64 MiB overflow cap.
[^py-response]: `crates/vertebra-py/src/response.rs::Response` — `Response` struct carrying optional `ArrowShmHandoff` metadata.
[^py-cursor]: `crates/vertebra-py/src/db/cursor.rs::ArrowCursor` — `ArrowCursor` named backing status and `disarm_unlink` guard.
[^py-asgi-finalize]: `crates/vertebra-py/src/asgi/finalize.rs::PreparedRawBody` — `PreparedRawBody` payload container across ASGI/WSGI/batch submission.
[^py-submit]: `crates/vertebra-py/src/transport/submit.rs::ResponseSubmitter` — Worker SHM response submission seam.
[^py-stream]: `crates/vertebra-py/src/transport/stream.rs::StreamFramePart` — Worker SHM streaming chunker and flow-control credits.
[^http-body]: `crates/vertebra-http/src/body.rs::FrameReceiver` — HTTP progressive `FrameReceiver` and `PendingResponse` types.
[^http-shm-reader]: `crates/vertebra-http/src/dispatcher/shm_reader.rs::ResponseReaderRegistry` — SHM response ring drainer and per-stream pump.
[^http-streams]: `crates/vertebra-http/src/dispatcher/streams.rs::ResponseStreamRegistry` — `ResponseStreamRegistry` channel management.
[^okf-adr010]: `.agents/bundles/knowledge/decisions/adr-010-direct-db-to-http-data-plane.md` — ADR-010 direct DB-to-HTTP data plane architecture record.
