---
type: Task
id: "ch03:t02"
chapter_id: ch03-streaming-arrow-wire-vre2
title: "Share ArrowCursor buffers zero-copy in response snapshot_or_share"
description: "Extend response.rs::snapshot_or_share to share ArrowCursor payloads zero-copy past the 16-byte VTBARROW header, make ShmRegion::disarm_unlink(&self) interior-mutable, extend ShmCapsule/CapsuleBacking/ArrowCursorReleaseGuard with named tracking and disarm_unlink, and carry optional ArrowShmHandoff on Response."
status: stable
state: completed
priority: P0
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - crates/vertebra-core/src/shm.rs
  - crates/vertebra-core/src/shm/unix.rs
  - crates/vertebra-core/src/shm/windows.rs
  - crates/vertebra-py/src/response.rs
  - crates/vertebra-py/src/db/cursor.rs
  - crates/vertebra-py/src/db/arrow_ipc.rs
  - crates/vertebra-db/src/arrow_shm.rs
files:
  - crates/vertebra-core/src/shm.rs
  - crates/vertebra-core/src/shm/unix.rs
  - crates/vertebra-core/src/shm/windows.rs
  - crates/vertebra-py/src/db/cursor.rs
  - crates/vertebra-py/src/response.rs
tests:
  - crates/vertebra-core/src/shm/unix.rs
  - crates/vertebra-py/src/response.rs
  - crates/vertebra-py/src/db/cursor.rs
estimated_loc: 260
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: "agent:executor"
claimed_at: "2027-01-02T03:05:00Z"
commit: "4f63977c1"
last_verified_at: "2027-01-02T04:29:00Z"
last_verified_commit: "4f63977c1"
verification_evidence: "Mutex-serialized ShmRegion::{disarm_unlink,rearm_unlink,unlink_now}, ShmCapsule.v2 C-ABI, linearizable AtomicU8 ArrowCursorReleaseGuard/ArrowShmHandoff, and zero-copy snapshot_or_share/PyMemoryView verified via 24/24 vertebra-core shm tests and 30/30 vertebra-py response/cursor/finalize/submit tests."
sources:
  - id: core-shm
    resource: repo:crates/vertebra-core/src/shm.rs::ShmCapsule
    title: "ShmRegion and C-ABI ShmCapsule ownership struct"
  - id: core-shm-unix
    resource: repo:crates/vertebra-core/src/shm/unix.rs
    title: "Unix ShmRegion disarm_unlink and drop cleanup"
  - id: core-shm-win
    resource: repo:crates/vertebra-core/src/shm/windows.rs
    title: "Windows ShmRegion disarm_unlink and cleanup target"
  - id: py-response
    resource: repo:crates/vertebra-py/src/response.rs::snapshot_or_share
    title: "Response buffer snapshot_or_share zero-copy sharing seam"
  - id: py-cursor
    resource: repo:crates/vertebra-py/src/db/cursor.rs::ArrowCursor
    title: "ArrowCursor backing enum and release guard lifecycle"
  - id: py-arrow-ipc
    resource: repo:crates/vertebra-py/src/db/arrow_ipc.rs::OwnedArrowIpcSlice
    title: "Existing zero-copy ArrowBacking slice carrier"
  - id: db-arrow-shm
    resource: repo:crates/vertebra-db/src/arrow_shm.rs::ShmArrowFrameHeader
    title: "16-byte VTBARROW frame header size"
tags:
  - arrow
  - zero-copy
  - pyo3
  - response
---

# `ch03:t02` — Share `ArrowCursor` buffers zero-copy in `response.rs::snapshot_or_share`

## Objective & Scope Boundary

Eliminate the full-payload `copy_pybuffer_to_vec` copy when `ArrowCursor` (or a `memoryview` over it) is passed to `Response`, `RawJsonResponse`, `RawMsgPackResponse`, or `submit_batch_raw` [^py-response]. Share `ArrowBacking::{Region, Capsule, Bytes}` zero-copy via `Bytes::from_owner`, slicing past the 16-byte `VTBARROW` header for SHM/capsule backings while preserving Unix and Windows release/drop cleanup semantics [^py-cursor][^db-arrow-shm]. Make `ShmRegion::disarm_unlink(&self)` interior-mutable via `AtomicBool`, extend `ShmCapsule`, `CapsuleBacking`, and `ArrowCursorReleaseGuard` to track named status and support `disarm_unlink(&self)`, and attach optional `ArrowShmHandoff` metadata (`shm_name`, `payload_offset`, `payload_len`, disarm handle) to `Response` for zero-copy `VRE2` handoff in `ch03:t03` [^core-shm][^core-shm-unix][^core-shm-win].

Out of scope: `ArrowWireTranscoder` (`ch03:t01`) and `VRE2` transport framing (`ch03:t03`).

## Bounded Read Manifest

- `crates/vertebra-core/src/shm.rs` and `crates/vertebra-core/src/shm/{unix.rs,windows.rs}` — `ShmRegion::disarm_unlink`, `ShmRegion::unlink_now`, and `ShmCapsule` [^core-shm][^core-shm-unix][^core-shm-win].
- `crates/vertebra-py/src/response.rs` — `Response`, `snapshot_or_share`, and `extract_buffer_bytes` [^py-response].
- `crates/vertebra-py/src/db/cursor.rs` — `ArrowBacking`, `CapsuleBacking`, `ArrowCursorReleaseGuard`, and `ArrowCursor::__getbuffer__` [^py-cursor].
- `crates/vertebra-py/src/db/arrow_ipc.rs` — `OwnedArrowIpcSlice` safety invariants [^py-arrow-ipc].
- `crates/vertebra-db/src/arrow_shm.rs` — `ShmArrowFrameHeader::SIZE` (`16`) [^db-arrow-shm].

## Contracts & Edge Cases

- Change `ShmRegion::disarm_unlink(&self)` in `crates/vertebra-core/src/shm/{unix,windows}.rs` from `&mut self` to interior-mutable `&self` using an `AtomicBool` (`unlink_disarmed`) alongside the existing unlink mutex so `Arc<ShmRegion>` holders can disarm automatic drop cleanup and unregister from `crate::cleanup::unregister_owned` without exclusive `&mut` access.
- Extend `ShmCapsule` (`crates/vertebra-core/src/shm.rs`) with named-region tracking (`is_named: bool`) and `disarm_unlink_fn: Option<unsafe extern "C" fn(*mut c_void) -> bool>`, and extend `CapsuleBacking` and `ArrowCursorReleaseGuard` (`crates/vertebra-py/src/db/cursor.rs`) to track named status (`is_named()`) and implement `disarm_unlink(&self)` (disarming both guard-level cleanup and the underlying `ShmRegion` / `CapsuleBacking` unlink callback).
- Define `pub(crate) struct ArrowShmHandoff { pub shm_name: String, pub payload_offset: u64, pub payload_len: u64, guard: Arc<ArrowCursorReleaseGuard> }` with `pub(crate) fn disarm_unlink(&self)` and carry `pub(crate) arrow_shm_handoff: Option<ArrowShmHandoff>` on `Response` (`crates/vertebra-py/src/response.rs`).
- Add `OwnedArrowBytes`, `ArrowCursor::share_buffer_slice(&self, buf_ptr: *const u8, buf_len: usize) -> Option<Bytes>`, and `ArrowCursor::shm_handoff(&self, buf_ptr: *const u8, buf_len: usize) -> Option<ArrowShmHandoff>` in `crates/vertebra-py/src/db/cursor.rs` per `chapters/ch03-streaming-arrow-wire-vre2/spec.md` Section 2.
- Declare `backing: ArrowBacking` BEFORE `_guard: Arc<ArrowCursorReleaseGuard>` inside `OwnedArrowBytes` so `ShmRegion` / `CapsuleBacking` unmaps before `ArrowCursorReleaseGuard::drop` runs Windows `shm_unlink_named`.
- For `Region` and `Capsule`, offset `start` by `ShmArrowFrameHeader::SIZE` (`16`) plus the verified subslice offset from `base_ptr.add(16)`. For `Bytes`, offset `start` from `0` plus the subslice offset. Populate `ArrowShmHandoff` only when the backing is named (`Region` or `Capsule` with `is_named() == true` and non-empty `shm_name`), returning `None` for anonymous `Region` or `Bytes` backings.
- Return `Some(Bytes::new())` when `buf_len == 0` so empty slices never pin a shared-memory mapping.
- Return `None` (falling back safely) if `self.is_released()`, `self.backing()` is `None`, `buf_ptr` is outside `[payload_start, payload_start + self.byte_len]`, or `rel_start + buf_len > self.byte_len`.
- Update `crates/vertebra-py/src/response.rs::snapshot_or_share` (and a companion `snapshot_or_share_with_handoff`) to check `exporter.cast_exact::<crate::db::ArrowCursor>()` (handling both direct `ArrowCursor` and `PyMemoryView` wrappers).

## Test Matrix

| Case | Backing / Input | Assertion |
| --- | --- | --- |
| Direct SHM cursor | Named `ArrowBacking::Region` via `Response(200, cursor)` | `resp.body.as_ptr() == payload_ptr` (zero-copy), exact byte match past 16-byte `VTBARROW` header, and `resp.arrow_shm_handoff` carries `(shm_name, 16, payload_len)` |
| Capsule cursor | Named `ArrowBacking::Capsule` via `Response(200, cursor)` | `resp.body.as_ptr() == capsule_payload_ptr`, `is_named() == true`, `arrow_shm_handoff` populated, and bytes remain readable after `cursor.release()` |
| Anonymous / bytes cursor | Anonymous `Region` or `ArrowBacking::Bytes` via `Response(200, cursor)` | Zero-copy `Bytes` pointer identity preserved and `resp.arrow_shm_handoff.is_none()` |
| Interior-mutable `disarm_unlink(&self)` | `Arc<ShmRegion>` & `CapsuleBacking` | Calling `disarm_unlink(&self)` via shared reference prevents unlink on `Drop` and `ArrowCursorReleaseGuard::release()` |
| Sliced `memoryview` | `memoryview(cursor)[8:24]` | `resp.body.as_ptr() == payload_ptr.add(8)`, length `16`, and handoff `payload_offset == 24`, `payload_len == 16` |
| Empty slice | `memoryview(cursor)[0:0]` | Returns empty `Bytes` without pinning `ArrowCursorReleaseGuard` |
| Post-release & drop lifecycle | Call `cursor.release()`, drop `cursor`, read `resp.body`, then drop `resp` | `resp.body` stays readable until drop; backing `ShmRegion` / capsule `Arc` refcount reaches 0 on `resp` drop |

## Verification

```bash
cargo test -p vertebra-core --lib shm --quiet \
  && cargo test -p vertebra-py --lib response --quiet \
  && cargo test -p vertebra-py --lib db::cursor --quiet
```

## Acceptance Criteria

- `ShmRegion::disarm_unlink(&self)` uses interior mutability (`AtomicBool`) on Unix and Windows; `ShmCapsule`, `CapsuleBacking`, and `ArrowCursorReleaseGuard` track named status and support `disarm_unlink(&self)`.
- `snapshot_or_share` shares `ArrowCursor` (`Region`, `Capsule`, and `Bytes`) and read-only C-contiguous `memoryview` slices over it without copying bytes, and `Response` preserves optional `ArrowShmHandoff` metadata for named `Region`/`Capsule` cursors.
- Dropping or releasing the `ArrowCursor` after `Response` construction keeps `Response.body` valid until the last `Bytes` clone drops, then releases the underlying SHM region/capsule cleanly on Unix and Windows.
- All `vertebra-core` SHM and `vertebra-py` unit tests pass with zero `unsafe_op_in_unsafe_fn` or Clippy warnings.

[^core-shm]: `crates/vertebra-core/src/shm.rs::ShmCapsule` — `ShmRegion` and C-ABI `ShmCapsule` ownership struct.
[^core-shm-unix]: `crates/vertebra-core/src/shm/unix.rs` — Unix `ShmRegion::disarm_unlink` and drop cleanup.
[^core-shm-win]: `crates/vertebra-core/src/shm/windows.rs` — Windows `ShmRegion::disarm_unlink` and cleanup target.
[^py-response]: `crates/vertebra-py/src/response.rs::snapshot_or_share` — Response buffer `snapshot_or_share` zero-copy sharing seam.
[^py-cursor]: `crates/vertebra-py/src/db/cursor.rs::ArrowCursor` — `ArrowCursor` backing enum and release guard lifecycle.
[^py-arrow-ipc]: `crates/vertebra-py/src/db/arrow_ipc.rs::OwnedArrowIpcSlice` — Existing zero-copy `ArrowBacking` slice carrier.
[^db-arrow-shm]: `crates/vertebra-db/src/arrow_shm.rs::ShmArrowFrameHeader` — 16-byte `VTBARROW` frame header size.
