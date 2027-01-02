---
type: Task
id: "ch04:t02"
chapter_id: ch04-ipc-cross-uid-slab-dbrpc
title: "Implement bounded ArrowSlabRing with /dev/shm headroom spill fallback"
description: "Add ShmRegion::create_anonymous_or_spill and fixed-memory ArrowSlabRing over SCM_RIGHTS memfd/unlinked shm_open with automatic file-backed spill."
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on:
  - "ch04:t01"
  - "ch02:t02"
read_set:
  - crates/vertebra-core/src/buffer.rs
  - crates/vertebra-core/src/shm.rs
  - crates/vertebra-core/src/shm/unix.rs
  - crates/vertebra-core/src/shm/windows.rs
  - crates/vertebra-db/src/arrow_shm.rs
  - crates/vertebra-db/src/lib.rs
  - crates/vertebra-db/tests/it/arrow_shm_stream.rs
  - crates/vertebra-db/tests/it/main.rs
files:
  - crates/vertebra-core/src/shm.rs
  - crates/vertebra-core/src/shm/unix.rs
  - crates/vertebra-core/src/shm/windows.rs
  - crates/vertebra-db/src/arrow_shm.rs
  - crates/vertebra-db/src/lib.rs
tests:
  - crates/vertebra-core/src/shm/unix.rs
  - crates/vertebra-db/tests/it/arrow_slab_ring.rs
  - crates/vertebra-db/tests/it/main.rs
estimated_loc: 660
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: "agent:executor"
claimed_at: "2027-01-02T02:44:00Z"
commit: "48de80298"
last_verified_commit: "48de80298"
last_verified_at: "2027-01-02T03:31:40Z"
verification_evidence: "cargo test -p vertebra-db --no-default-features --features arrow-shm,arrow-ffi --test it arrow_slab_ring (5/5, 256 MiB bounded + spill)"
sources:
  - id: core-buffer
    resource: repo:crates/vertebra-core/src/buffer.rs::CacheLine
    title: "CacheLine<T> alignment wrapper for RT-07 isolation"
  - id: core-shm
    resource: repo:crates/vertebra-core/src/shm.rs::dev_shm_has_headroom
    title: "ShmRegion and Linux /dev/shm headroom check"
  - id: core-shm-unix
    resource: repo:crates/vertebra-core/src/shm/unix.rs::create_shm_open_region
    title: "Unix memfd, unlinked <=30-byte shm_open, and file-backed mmap helpers"
  - id: core-shm-win
    resource: repo:crates/vertebra-core/src/shm/windows.rs
    title: "Windows anonymous section ShmBackingKind::WindowsSection implementation"
  - id: db-arrow-shm
    resource: repo:crates/vertebra-db/src/arrow_shm.rs::ShmArrowStreamWriter
    title: "Existing VTBARROW Arrow shared-memory stream writer"
  - id: db-lib
    resource: repo:crates/vertebra-db/src/lib.rs
    title: "vertebra-db arrow-shm re-exports"
  - id: db-it-shm
    resource: repo:crates/vertebra-db/tests/it/arrow_shm_stream.rs
    title: "Existing Arrow SHM stream integration tests"
tags:
  - arrow
  - shm
  - ring-buffer
  - spill
  - backpressure
---

# `ch04:t02` — Implement bounded `ArrowSlabRing` with `/dev/shm` headroom spill fallback

## Objective & Scope Boundary

Eliminate `ShmArrowStreamWriter` full-segment resize+copy (`ensure_capacity`) by implementing a fixed-memory bounded `ArrowSlabRing` in `crates/vertebra-db/src/arrow_shm.rs` backed by `ShmRegion::create_anonymous_or_spill` in `crates/vertebra-core/src/shm/unix.rs` [^core-shm-unix][^db-arrow-shm]. Use sealed `memfd` (Linux) or unlinked `<= 30`-byte `shm_open` (macOS) when `dev_shm_has_headroom` succeeds, and automatically spill to an immediately unlinked file-backed mmap when `/dev/shm` headroom is constrained [^core-shm].

Out of scope: `PeerAuthPolicy` (`ch04:t01`) and the cross-process UDS DBRPC server/client (`ch04:t03`).

## Bounded Read Manifest

- `crates/vertebra-core/src/buffer.rs`, `shm.rs`, and `shm/{unix.rs,windows.rs}` — `CacheLine<T>`, `ShmRegion`, `dev_shm_has_headroom`, `create_memfd_region`, `create_shm_open_region`, `create_file_backed`, and Windows anonymous sections [^core-buffer][^core-shm][^core-shm-unix][^core-shm-win].
- `crates/vertebra-db/src/arrow_shm.rs` and `crates/vertebra-db/src/lib.rs` — `ShmArrowStreamWriter`, `ShmArrowBatchWriter`, and feature-gated exports [^db-arrow-shm][^db-lib].
- `crates/vertebra-db/tests/it/{main.rs,arrow_shm_stream.rs}` — Existing Arrow SHM integration test patterns [^db-it-shm].

## Symbol & Signature Contracts

Implement the `ShmBackingKind`, `create_anonymous_or_spill`, and `ArrowSlabRing` contracts from `chapters/ch04-ipc-cross-uid-slab-dbrpc/spec.md` Section 2:

- **`crates/vertebra-core/src/shm.rs` & `shm/{unix.rs,windows.rs}`**:
  - Export `ShmBackingKind::{Memfd, PosixShm, SpillFile, WindowsSection}`.
  - Add `ShmRegion::create_anonymous_or_spill(size: usize, headroom_margin: usize) -> Result<(Self, ShmBackingKind), ShmError>`:
    - On Unix, check `dev_shm_has_headroom(size.saturating_add(headroom_margin))` and `VERTEBRA_OVERFLOW_BACKEND != "tmp"`.
    - When headroom is sufficient: on Linux try `create_memfd_region` (`Memfd`) then `create_shm_open_region` (`PosixShm`, `<= 30`-byte name, immediately unlinked with `unlink_name = None`); on macOS/other Unix try `create_shm_open_region` (`PosixShm`, immediately unlinked with `unlink_name = None`).
    - When headroom is insufficient or SHM creation fails with `ENOSPC`, `ENOMEM`, or a permission error: allocate an unlinked `/tmp/vtb-slab-<pid>-<seq>-<nonce>` (or `$TMPDIR` fallback if `/tmp` is unavailable) file with `O_CREAT | O_EXCL | O_RDWR | O_NOFOLLOW | O_CLOEXEC`, `0o600`, `ftruncate`, `mmap`, immediately `libc::unlink`, and construct `ShmRegion` with `unlink_name = Mutex::new(None)` (`unlink_name = None`) so `Drop` never attempts to unlink a deleted or reused path while the FD remains transferable over `SCM_RIGHTS` (`SpillFile`).
    - On Windows (`crates/vertebra-core/src/shm/windows.rs`), delegate `create_anonymous_or_spill` to `create_windows_region` returning `ShmBackingKind::WindowsSection`.
    - Provide `create_anonymous_or_spill_with_headroom(size, has_headroom: bool)` (or `force_spill: bool` on `ArrowSlabRingConfig`) so tests deterministically exercise both SHM and spill paths on macOS and Linux.
- **`crates/vertebra-db/src/arrow_shm.rs` & `lib.rs`**:
  - Gate `ArrowSlabRingConfig`, `ArrowSlabRing`, `ArrowSlabProducer`, `ArrowSlabConsumer` under `#[cfg(all(feature = "arrow-shm", feature = "arrow-ffi"))]`.
  - Fixed-size `#[repr(C)] ArrowSlabRingHeader` (`magic = *b"VTBSLAB1"`, `version = 1`) with compile-time size/alignment assertions, wrapping `write_seq`, `read_seq`, `state`, `wait_read` (`WaitWord`), `wait_write` (`WaitWord`), `send_waiters`, and `recv_waiters` in `vertebra_core::buffer::CacheLine<T>` (`RT-07`) to prevent false sharing.
  - **Exact `RT-03` Memory Ordering**:
    - Cursor publication (`write_seq`, `read_seq`) and terminal `state` publication (`EOS`, `ERROR`, `CANCELLED`) store with `Ordering::Release` + `std::sync::atomic::fence(Ordering::SeqCst)` on `x86_64`, and `Ordering::SeqCst` on non-`x86_64` (matching `SpscRing::publish_cursor`).
    - Wake path checks `send_waiters` / `recv_waiters` with `Ordering::SeqCst`, bumps `WaitWord::fetch_add_seqcst(1)`, and wakes futex/ulock waiters (terminal transitions bump both `wait_read` and `wait_write` via `fetch_add_seqcst(1)` and wake all waiters).
    - Wait path samples `WaitWord::load_seqcst()`, increments waiter count with `Ordering::SeqCst`, and re-checks both cursor and terminal `state` before sleeping on `WaitWord`, eliminating lost wakeups on both cursors and terminal transitions.
  - Per-slot `#[repr(C)] ArrowSlabSlotHeader { payload_len: u32, kind: u32, row_count: u64 }` with `kind` discriminants: `Schema = 0`, `RecordBatch = 1`, `DictionaryBatch = 2`, `FramePart = 3`, `FrameEnd = 4`, `Error = 5`.
  - In `ArrowSlabProducer::write_batch`: encode one `RecordBatch` into a reusable scratch `Vec<u8>` via `arrow_ipc::writer::StreamWriter`; if the encoded frame fits `<= slot_capacity`, publish directly into the next slot; if larger, split across consecutive `FramePart`..`FrameEnd` slots (or slice multi-row batches zero-copy via `RecordBatch::slice`) so the backing `ShmRegion` NEVER resizes or copies previously written data.
  - `ArrowSlabConsumer::attach(region: Arc<ShmRegion>)` validates magic, version, power-of-two `slot_count`, checked layout bounds `<= region.len()`, and header alignment before reading.
  - Implement `RecordBatchReader` AND `ArrowStreamSource` on `ArrowSlabConsumer` directly under `#[cfg(all(feature = "arrow-shm", feature = "arrow-ffi"))]` (zero `transport` gate) so downstream consumers and `ch03`'s `ArrowWireTranscoder` stream directly from `ArrowSlabConsumer`.
  - Re-export `ArrowSlabConsumer`, `ArrowSlabProducer`, `ArrowSlabRing`, and `ArrowSlabRingConfig` in `crates/vertebra-db/src/lib.rs`.

## Edge Cases & Error Semantics

- **Invalid config / corrupted region**: Reject non-power-of-two or `< 2` `slot_count`, `slot_capacity < 4096`, checked arithmetic overflow, truncated `ShmRegion`, bad magic/version, or slot `payload_len > slot_capacity` with explicit `Err(ArrowShmError)`.
- **Oversized single batch**: A single `RecordBatch` larger than `slot_capacity` (e.g., 4 MiB batch on a 1 MiB slot ring) streams cleanly across `FramePart` / `FrameEnd` slots without failing or growing the ring.
- **Consumer cancel & producer error**: `ArrowSlabConsumer::cancel()` publishes `STATE_CANCELLED` using `RT-03` ordering (`Release` + `fence(SeqCst)` on `x86_64`, `SeqCst` elsewhere), increments `WaitWord::fetch_add_seqcst(1)`, and wakes parked producers so `write_batch` returns `Err` promptly without lost wakeups. `ArrowSlabProducer::fail(msg)` writes an `Error` slot (or publishes `STATE_ERROR` with `RT-03` ordering) and wakes the consumer so `next_batch` surfaces the producer error.
- **Unlinked spill cleanup**: Immediately unlinked spill regions set `unlink_name = None` so `Drop` never attempts to unlink a deleted or reused path. Verify no `/tmp/vtb-slab-*` path exists even while the ring is open (unlinked immediately after `mmap`), and the FD returned by `region.handle()` remains valid for `fstat`/`mmap`/`SCM_RIGHTS`.
- **macOS `<= 30`-byte SHM name budget**: Verify `PosixShm` allocation uses names `<= 30` bytes including the leading `/`.

## Public-Seam Test Blueprint

Create `crates/vertebra-db/tests/it/arrow_slab_ring.rs` (registered in `crates/vertebra-db/tests/it/main.rs` under `#[cfg(all(feature = "arrow-shm", feature = "arrow-ffi"))]`):

1. **Multi-hundred-MiB bounded streaming test**: Stream 256 MiB (256 × 1 MiB Arrow `RecordBatch`es) through a fixed 8 MiB `ArrowSlabRing` (`slot_count = 8`, `slot_capacity = 1 MiB`) across producer/consumer threads; assert `region_size()` stays constant (`<= 10 MiB`), zero batches lost, exact row count and checksum verified.
2. **Constrained `/dev/shm` headroom spill test**: Force constrained headroom (`force_spill = true` / `has_headroom = false`), assert `backing_kind() == ShmBackingKind::SpillFile`, stream 256 MiB end-to-end, assert zero `/tmp/vtb-slab-*` files remain on disk, and verify the FD is transferable via `ShmRegion::from_fd` (`dup`).
3. **Oversized batch spanning multiple slots**: Write a 3 MiB single `RecordBatch` through a ring with `slot_capacity = 512 KiB` and verify exact `RecordBatch` equality on the consumer.
4. **Cancellation, error propagation, and corruption rejection**: Verify `cancel()` unblocks a full-ring producer promptly, `fail("boom")` surfaces `"boom"` on `next_batch()`, and corrupted magic/version/`payload_len` fail cleanly on `attach` / `next_batch`.

## Verification

```bash
cargo test -p vertebra-core --lib shm --quiet \
  && cargo test -p vertebra-db --no-default-features --features arrow-shm,arrow-ffi arrow_slab_ring --quiet
```

## Acceptance Criteria

- `ShmRegion::create_anonymous_or_spill` uses `memfd` (Linux) / unlinked `<= 30`-byte `shm_open` (macOS) when headroom allows and unlinked file-backed mmap spill when constrained.
- `ArrowSlabRing` streams 256 MiB across a fixed 8 MiB ring with zero reallocation/copy and passes both normal and constrained-headroom spill tests.
- Cancellation, producer errors, oversized batches, and corrupted headers behave fail-closed without deadlocks or panics.

## Notes & Discoveries

- `ShmRegion::create_overflow_region` already uses `dev_shm_has_headroom(size + 8 MiB)` and `VERTEBRA_OVERFLOW_BACKEND=tmp`; `create_anonymous_or_spill` follows the same convention while unlinking immediately so `SCM_RIGHTS` transfers leave zero filesystem cleanup risk on crashes.

[^core-buffer]: `crates/vertebra-core/src/buffer.rs::CacheLine` — `CacheLine<T>` alignment wrapper for `RT-07` isolation.
[^core-shm]: `crates/vertebra-core/src/shm.rs::dev_shm_has_headroom` — `ShmRegion` and Linux `/dev/shm` headroom check.
[^core-shm-unix]: `crates/vertebra-core/src/shm/unix.rs::create_shm_open_region` — Unix `memfd`, unlinked `<= 30`-byte `shm_open`, and file-backed mmap helpers.
[^core-shm-win]: `crates/vertebra-core/src/shm/windows.rs` — Windows anonymous section `ShmBackingKind::WindowsSection` implementation.
[^db-arrow-shm]: `crates/vertebra-db/src/arrow_shm.rs::ShmArrowStreamWriter` — Existing `VTBARROW` Arrow shared-memory stream writer.
[^db-lib]: `crates/vertebra-db/src/lib.rs` — `vertebra-db` `arrow-shm` re-exports.
[^db-it-shm]: `crates/vertebra-db/tests/it/arrow_shm_stream.rs` — Existing Arrow SHM stream integration tests.
