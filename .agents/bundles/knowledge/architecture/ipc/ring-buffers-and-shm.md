---
type: Guide
title: "Lock-Free Ring Buffers & Shared Memory"
description: "ShmRegion allocation, the ShmHeader layout, SpscRing and MpmcRing slot protocols, blocking waits, and platform wake primitives in vertebra-core."
status: stable
tags:
  - architecture
  - ipc
  - shared-memory
  - ring-buffer
  - rust
generated:
  by: flow/0.26.0
  at: "2026-11-04T04:33:00Z"
verified:
  - by: agent:flow-docs
    at: '2026-12-13T15:48:03Z'
    commit: c39a5785
  - by: agent:flow-setup
    at: "2026-11-27T22:10:00Z"
    commit: f3b624a2
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
  - by: agent:flow-setup
    at: "2026-11-04T04:33:00Z"
    commit: f741701
sources:
  - id: wire-frame
    resource: repo:crates/vertebra-core/src/transport/ring_pair/tiered.rs::RESPONSE_FRAME_MAGIC
    title: Response encoding and overflow handling
  - id: wire-node
    resource: repo:crates/vertebra-core/src/transport/node.rs::TransportNode
    title: Request descriptor and method tags
  - id: wire-events
    resource: repo:crates/vertebra-core/src/bridge/mod.rs::BatchBridge
    title: Embedded sinks and SHM discovery events
  - id: src-vertebra-core-src-shm-rs
    resource: repo:crates/vertebra-core/src/shm.rs
    title: "Rust implementation module (crates/vertebra-core/src/shm.rs)"
  - id: src-vertebra-core-src-buffer-rs
    resource: repo:crates/vertebra-core/src/buffer.rs
    title: "Rust implementation module (crates/vertebra-core/src/buffer.rs)"
  - id: src-vertebra-core-src-channel-rs
    resource: repo:crates/vertebra-core/src/channel/mod.rs
    title: "Rust implementation module (crates/vertebra-core/src/channel/mod.rs)"
  - id: src-vertebra-core-src-notify-rs
    resource: repo:crates/vertebra-core/src/notify.rs
    title: "Rust implementation module (crates/vertebra-core/src/notify.rs)"
  - id: src-vertebra-core-src-sync-rs
    resource: repo:crates/vertebra-core/src/sync.rs
    title: "Rust implementation module (crates/vertebra-core/src/sync.rs)"
  - id: src-vertebra-core-src-platform-linux-rs
    resource: repo:crates/vertebra-core/src/platform/linux.rs
    title: "Rust implementation module (crates/vertebra-core/src/platform/linux.rs)"
  - id: src-vertebra-core-src-platform-macos-rs
    resource: repo:crates/vertebra-core/src/platform/macos.rs
    title: "Rust implementation module (crates/vertebra-core/src/platform/macos.rs)"
  - id: src-vertebra-core-src-platform-windows-rs
    resource: repo:crates/vertebra-core/src/platform/windows.rs
    title: "Rust implementation module (crates/vertebra-core/src/platform/windows.rs)"
  - id: src-vertebra-core-src-broker-rs
    resource: repo:crates/vertebra-core/src/broker/mod.rs
    title: "Rust implementation module (crates/vertebra-core/src/broker/mod.rs)"
  - id: src-vertebra-core-src-broker-statement-cache-rs
    resource: repo:crates/vertebra-core/src/broker/statement_cache.rs
    title: "Rust implementation module (crates/vertebra-core/src/broker/statement_cache.rs)"
  - id: src-vertebra-core-src-dbrpc-endpoint-rs
    resource: repo:crates/vertebra-core/src/dbrpc/endpoint.rs::DbRpcEndpointServer
    title: "Cross-process UDS SCM_RIGHTS DBRPC endpoint server and client"
  - id: src-vertebra-db-src-arrow-slab-ring
    resource: repo:crates/vertebra-db/src/arrow_shm.rs::ArrowSlabRing
    title: "Fixed-memory bounded shared-memory Arrow IPC slab ring"
---

# Lock-Free Ring Buffers & Shared Memory

<!-- truth: start -->
- `ShmRegion` maps page-aligned shared memory via sealed `memfd_create` on Linux, `shm_open` on POSIX fallbacks, and pagefile-backed sections on Windows, initialized with `ShmHeader` (`ABI_VERSION = 3`). `ShmRegion::create_anonymous_or_spill` selects `ShmBackingKind::{Memfd, PosixShm, SpillFile, WindowsSection}`, spilling to an immediately unlinked `/tmp/vtb-slab-*` file-backed mmap when `/dev/shm` headroom is constrained [^src-vertebra-core-src-shm-rs].
- Unix named SHM (`create_named_with_policy` / `open_named_with_policy`) enforces opt-in `PeerAuthPolicy::{SameUid, AllowGid, AllowUids}` ownership and mode predicates, keeping `SameUid` (`0o600`) as the default and rejecting `AllowUids` on named `/dev/shm` creation in favor of `SCM_RIGHTS` FD transfer [^src-vertebra-core-src-shm-rs].
- `SpscRing` and `MpmcRing` exchange frames via cache-line-padded sequence cursors, zero-copy `SlotView` borrows, and Dekker `Ordering::SeqCst` sleep/wake handshakes over `futex`, `ulock`, or pipes.
- `ArrowSlabRing` (`ArrowSlabProducer` / `ArrowSlabConsumer`) streams bounded fixed-memory Arrow IPC batches over `VTBSLAB1` shared-memory rings with `CacheLine<T>`-isolated header atomics, `RT-03` wait/wake ordering, multi-slot `FramePart`/`FrameEnd` framing, and `ArrowStreamSource` + `RecordBatchReader` support [^src-vertebra-db-src-arrow-slab-ring].
- `DbRpcEndpointServer` and `DbRpcEndpointClient` authenticate peers via `PeerAuthPolicy` + constant-time shared secret over Unix domain sockets and transfer per-session command and stream `SpscRing` FDs atomically over `SCM_RIGHTS` [^src-vertebra-core-src-dbrpc-endpoint-rs].
- Unary and streaming responses share a 24-byte `VRE2` header. The little-endian fields are magic (`u32`), correlation ID (`u64`), status and flags (`u16` each), then header and body lengths (`u32` each) [^wire-frame].
- A 64-byte `TransportNode` uses `METHOD_TAG_CUSTOM = 255` for extension methods. The slab stores path parameters, the compact peer address and finally `custom_method_len: u8` bytes of method data after the body. A method can occupy up to 64 bytes [^wire-node].
- On `__vtb_discovery__` the opcode selects withdrawal (`0x01`), inline publication (`0x02`) or publication via overflow storage (`0x03`). A one-byte path length precedes the path [^wire-events].
<!-- truth: end -->

[`vertebra-core`](../../../../../crates/vertebra-core/src/lib.rs) maps fixed-slot ring buffers into shared memory. Each ring region is one mapping: a `ShmHeader`, an optional sequence array (MPMC only), then the slot area.

## Region Allocation (`shm.rs`)

`ShmRegion::create(size)` ([`shm.rs`](../../../../../crates/vertebra-core/src/shm.rs)[^src-vertebra-core-src-shm-rs]) page-aligns the size and tries, in order:

1. **Linux**: `memfd_create` with `MFD_CLOEXEC | MFD_ALLOW_SEALING`, then `F_SEAL_SHRINK | F_SEAL_GROW | F_SEAL_SEAL`.
2. **Unix fallback** (macOS, or Linux when memfd fails): `shm_open` with a generated name `/vtb-{pid:x}-{seq:x}-{attempt:x}` from a process-wide `AtomicU64` counter.
3. **Windows**: a pagefile-backed section.

`ShmRegion::map(handle, size)` and `from_fd(handle, size)` attach to an inherited FD. `create_named`, `open_named`, and `open_or_create_named` (backed by a trailer `ShmOwnerHeader` for owner-PID liveness and `NamedAttach::{Created, Attached}` handoff) manage explicit POSIX names under strict `PeerAuthPolicy::SameUid`, while `create_named_with_policy`, `open_named_with_policy`, and `open_named_full_with_policy` support opt-in Unix `PeerAuthPolicy`: `SameUid` enforces `0o600` and `st_uid == euid`; `AllowGid(gid)` creates `0o660` (applying `fchmod`/`fchown` and verifying `fstat` fail-closed if macOS returns `EINVAL`/`ENOTSUP`), rejects world bits (`mode & 0o007 != 0`), and requires `st_gid == gid`; `AllowUids(uids)` validates non-empty allowlists on open and fails closed on `create_named_with_policy` with `ShmError::UnsupportedPolicy` so `/dev/shm` names are never created world-writable. `ShmCapsule` transfers `Arc<ShmRegion>` ownership across C-ABI extension boundaries.

`ShmRegion::create_anonymous_or_spill(size, headroom_margin)` (and `create_anonymous_or_spill_with_headroom`) allocates an anonymous, `SCM_RIGHTS`-transferable region and returns `(ShmRegion, ShmBackingKind)`:

- **Headroom available** (`dev_shm_has_headroom(size + headroom_margin)` and `VERTEBRA_OVERFLOW_BACKEND != "tmp"`): uses sealed `memfd_create` (`ShmBackingKind::Memfd`) on Linux, falling back to an immediately unlinked `<= 30`-byte `shm_open` segment (`ShmBackingKind::PosixShm`) on macOS or when `memfd` is unavailable.
- **Constrained `/dev/shm` headroom or SHM allocation error (`ENOSPC`/`ENOMEM`/permission)**: creates an exclusive `0o600` `/tmp/vtb-slab-*` (or `$TMPDIR` fallback) spill file with `O_CREAT | O_EXCL | O_RDWR | O_NOFOLLOW | O_CLOEXEC`, maps it, and calls `unlink` immediately with `unlink_name = None` (`ShmBackingKind::SpillFile`) so the open FD transfers over `SCM_RIGHTS` with zero leaked temp files on drop or crash.
- **Windows**: allocates an anonymous pagefile-backed section (`ShmBackingKind::WindowsSection`).

## `ShmHeader` Layout (`buffer.rs`)

[`ShmHeader`](../../../../../crates/vertebra-core/src/buffer.rs)[^src-vertebra-core-src-buffer-rs] is `#[repr(C)]`. Hot atomics are wrapped in `CacheLine<T>`, which is `repr(align(64))`, or `repr(align(128))` on aarch64 macOS (`CACHELINE_BYTES`).

| Group | Fields |
|---|---|
| Metadata | `magic: u64` (`MAGIC = u64::from_le_bytes(*b"VERTEBRA")`), `abi_version: u32` (`ABI_VERSION = 3`), `flags`, `total_size`, `ring_offset`, `ring_size`, `generation: AtomicU32`, `state: AtomicU32` (`RegionState::Ready = 1`), `creator_pid`, `creator_epoch: u64`, reserved bytes |
| Cursors | `read_head: CacheLine<AtomicU64>`, `write_head: CacheLine<AtomicU64>` |
| Wait words | `wait_read`, `wait_write`, `send_waiters`, `recv_waiters` (each `CacheLine<AtomicU32>`) |
| Dekker & tier state | `consumer_sleeping: CacheLine<AtomicU32>`, `active_flags: CacheLine<AtomicU32>` |

`RingLayout::try_new(slot_size, slots, ChannelMode)` uses `checked_mul` and `checked_add` (`Option<Self>`, unwrapped by `RingLayout::new`) to compute `seq_offset()` (header end), `ring_offset()` (after the cache-line-padded MPMC sequence array), and `total_size`. `ShmHeader` enforces compile-time size (`1152` bytes on 128-byte-cacheline targets such as aarch64 macOS, `640` bytes elsewhere) and alignment (`align_of::<ShmHeader>() == align_of::<CacheLine<AtomicU64>>()`) assertions. `initialize` writes the header and sets `state = RegionState::Ready`; `attach` rejects a region whose `magic`, `abi_version` (`3`), or `state` do not match. `SpscRing`, `MpmcRing`, and `TieredRingSet` expose `prepare_sleep` (`consumer_sleeping.store(1, SeqCst)`), `cancel_sleep` (`store(0, SeqCst)`), and `should_notify_and_clear` (`SeqCst` fence, `load(SeqCst) == 0` fast path, then `swap(0, SeqCst) != 0`) over `ShmHeader::consumer_sleeping` so producers skip `eventfd`/`pipe` `write()` syscalls whenever the consumer is actively polling, while `active_flags` records non-empty response tiers. Each slot starts with an 8-byte `SlotHeader { len: u32, flags: u32 }`, so `payload_capacity()` is `slot_size - 8`.

## `SpscRing` & `SlotView` (`channel/mod.rs`)

[`SpscRing`](../../../../../crates/vertebra-core/src/channel/mod.rs)[^src-vertebra-core-src-channel-rs] uses masked cursors (`index & mask`), so one slot always stays empty and usable capacity is `slots - 1`, and caches remote cursors (`cached_read_head` / `cached_write_head` as generation-synchronized `CacheLine<AtomicU64>` snapshots) so producers only reload `read_head` (`Acquire`) when `next == cached_read_head` and consumers reuse `cached_write_head`. `SpscRing::attach`, `SpscRing::from_region`, `MpmcRing::attach`, and `MpmcRing::from_region` run `validate_region_for_layout`, rejecting regions shorter than `layout.total_size`, overflowing layout arithmetic, or misaligned for `ShmHeader` or the MPMC sequence array with `ChannelError::InvalidLayout` or `ChannelError::CorruptedSegment(&'static str)`.

- **Send** (`try_send`, `try_send_with(len, flags, writer)`): rejects `len > payload_capacity()` with `PayloadTooLarge`; checks cached `read_head` before reloading `header.read_head` (`Acquire`); returns `Full` when `(write_head + 1) & mask == read_head`. `try_send_with` lets the closure write directly into the slot, publishes `write_head` through `SpscRing::publish_cursor` (`Release` store plus `fence(SeqCst)` on `x86_64` to avoid `xchg` on the cursor during bursts, `SeqCst` store on other architectures), and only executes the `wait_write` `SeqCst` `fetch_add` + futex wake when `recv_waiters > 0`. Blocking `send_with` spins up to 32 `Backoff` steps before entering `park_send`.
- **Zero-copy receive** (`try_recv_view`, `drain_with`): `try_recv_view` checks `head == tail` **before** attempting `slot_borrowed.compare_exchange`, avoiding RMW cache-line dirties on empty tiers, validates `header.len <= payload_capacity()` (returning `ChannelError::CorruptedSlot`), and returns a `SlotView` holding `Arc<SpscRing>`, the slot index, and a bounds-checked slice. `SlotView::release()` (also run on `Drop`) advances `read_head` through `SpscRing::publish_cursor`, increments `wait_read` (`SeqCst`) and wakes a parked sender when `send_waiters > 0`, and then clears the borrow flag. `drain_with(max_items, f)` visits up to `max_items` slots zero-copy and advances `read_head` once per drained batch through `SpscRing::publish_cursor`.
- **Copying receive** (`read_slot_to_vec`, `try_recv`, `recv`, `recv_timeout`, `try_recv_batch`): `read_slot_to_vec` returns `Result<(Vec<u8>, u32), ChannelError>` and rejects `header.len > payload_capacity()` with `ChannelError::CorruptedSlot` without advancing `read_head` (`try_recv_batch` propagates the error); `try_recv` copies into a caller buffer and returns `BufferTooSmall` if it does not fit or `CorruptedSlot` on invalid lengths.

## `MpmcRing` & `MpmcSlotView` (`channel/mod.rs`)

[`MpmcRing`](../../../../../crates/vertebra-core/src/channel/mod.rs) is Vyukov's bounded queue. A `CacheLine<AtomicU64>` sequence array (one cache line per slot to prevent false sharing, seeded with `i`) precedes the slot area. `head()` is `read_head` and `tail()` is `write_head`.

- **Producers** (`try_send`, `try_send_with(flags, f)`): CAS `tail` when `seq - tail == 0`, write the slot, then store `seq = tail + 1` (`Release`). `has_capacity()` checks `(seq as i64 - tail as i64) >= 0`.
- **Consumers** (`try_recv`, `try_recv_with_flags`, `try_recv_view`): CAS `head` when `seq - (head + 1) == 0`, validate slot length against `payload_capacity()` (`ChannelError::CorruptedSlot`), read or borrow the slot (`MpmcSlotView` releases `seq = head + slots` on `Drop`), and expose zero-copy slices directly to `BatchSnapshot` without heap copying.

## Broker Segment & Seqlock Bounds (`broker/mod.rs`, `broker/statement_cache.rs`)

[`broker/mod.rs`](../../../../../crates/vertebra-core/src/broker/mod.rs)[^src-vertebra-core-src-broker-rs] guards shared lease-table and statement-cache mappings via `checked_aligned_section<T>`, returning `BrokerError::RegionTooSmall` on overflow/short regions and `BrokerError::MisalignedRegion { offset, align }` when either section offset or base-plus-offset fails `align_of::<T>()`. `ShmStatementCache::insert` in [`broker/statement_cache.rs`](../../../../../crates/vertebra-core/src/broker/statement_cache.rs)[^src-vertebra-core-src-broker-statement-cache-rs] bounds odd-seqlock recovery spins at `MAX_STUCK_SPINS` (`2048`) before taking over a crashed writer's slot with a CAS to `cur.saturating_add(2)`.

## Blocking Waits (`sync.rs`, `platform/`)

`SpscRing` blocking paths (`send`, `send_with`, `send_timeout`, `recv`, `recv_timeout`) increment `send_waiters` / `recv_waiters`, re-check the cursor, and sleep on the matching wait word through [`sync.rs`](../../../../../crates/vertebra-core/src/sync.rs)[^src-vertebra-core-src-sync-rs]: `wait_on_address`, `wait_on_address_timeout`, `wake_one`, `wake_all`. `MpmcRing` blocking paths (`send`, `recv`, `recv_timeout`) spin with `crossbeam_utils::Backoff::snooze` instead and never touch the wait words.

| Platform | Implementation |
|---|---|
| Linux ([`linux.rs`](../../../../../crates/vertebra-core/src/platform/linux.rs)[^src-vertebra-core-src-platform-linux-rs]) | `SYS_futex` `FUTEX_WAIT` / `FUTEX_WAKE`; also `pidfd_open(pid)` (flags `0`) |
| macOS ([`macos.rs`](../../../../../crates/vertebra-core/src/platform/macos.rs)[^src-vertebra-core-src-platform-macos-rs]) | unconditional `__ulock_wait` / `__ulock_wake` using `UL_COMPARE_AND_WAIT_SHARED | ULF_NO_ERRNO` (plus `ULF_WAKE_ALL` for `wake_all`), so a wake reaches waiters in other processes |
| Windows ([`windows.rs`](../../../../../crates/vertebra-core/src/platform/windows.rs)[^src-vertebra-core-src-platform-windows-rs]) | `WaitOnAddress`, `WakeByAddressSingle`, `WakeByAddressAll` |

`sync.rs` also defines `WaitWord` (`#[repr(transparent)]` over `AtomicU32`) and falls back to bounded thread sleeps when platform wait syscalls return `Unsupported` / `ENOSYS`.

## Bounded `ArrowSlabRing` & Cross-Process DBRPC Endpoint

[`ArrowSlabRing`](../../../../../crates/vertebra-db/src/arrow_shm.rs)[^src-vertebra-db-src-arrow-slab-ring] (`ArrowSlabProducer` / `ArrowSlabConsumer`) streams arbitrarily large Arrow IPC datasets through a fixed-memory `ShmRegion` allocated once via `ShmRegion::create_anonymous_or_spill`, without resizing or copying previously written data:

- **Header & Slot Layout**: `#[repr(C)] ArrowSlabRingHeader` (`magic = *b"VTBSLAB1"`, `version = 1`) isolates `write_seq`, `read_seq`, `state` (`OPEN = 0`, `EOS = 1`, `ERROR = 2`, `CANCELLED = 3`), `wait_read` / `wait_write` (`WaitWord`), and `send_waiters` / `recv_waiters` in `CacheLine<T>` (`RT-07`). Each 64-byte-strided slot carries a 16-byte `ArrowSlabSlotHeader { payload_len, kind, row_count }` supporting `Schema`, `RecordBatch`, `DictionaryBatch`, multi-slot `FramePart`/`FrameEnd` spanning for batches larger than `slot_capacity`, and `Error` frames.
- **Ordering & Traits**: Cursor updates and terminal state transitions follow `RT-03` (`Release` + `fence(SeqCst)` on `x86_64`, `SeqCst` elsewhere), and terminal transitions wake both `wait_read` and `wait_write` via `WaitWord::fetch_add_seqcst(1)` + `wake_all()`. `ArrowSlabConsumer` implements `RecordBatchReader` and `ArrowStreamSource` (including an out-of-band `CancelHandle`) directly under `all(feature = "arrow-shm", feature = "arrow-ffi")`.

[`DbRpcEndpointServer` and `DbRpcEndpointClient`](../../../../../crates/vertebra-core/src/dbrpc/endpoint.rs)[^src-vertebra-core-src-dbrpc-endpoint-rs] run a cross-process `VTDR` v1 UDS handshake over `PeerAuthPolicy` (`SO_PEERCRED` / `getpeereid`) and constant-time secret verification before provisioning per-session `(cmd_ring, stream_ring)` `SpscRing` pairs via `ShmRegion::create_anonymous_or_spill` and transferring both FDs atomically in one `SCM_RIGHTS` `sendmsg` (`MSG_CMSG_CLOEXEC` / `FD_CLOEXEC`). `DbRpcServerSession` and `DbRpcClientSession` exchange 23-byte `DbRpcHeader` commands and 24-byte little-endian `DbRpcStreamFrameHeader` (`request_id`, `seq`, `flags`, `payload_len`) Arrow IPC stream frames with futex/ulock backpressure; non-Unix targets return `DbRpcEndpointError::UnsupportedPlatform`.

## Cross-Process Wakeup FDs (`notify.rs`)

[`Notifier`](../../../../../crates/vertebra-core/src/notify.rs)[^src-vertebra-core-src-notify-rs] is the wakeup primitive that asyncio watches with `add_reader` on Unix. On Linux it is `eventfd(0, EFD_NONBLOCK)`, on non-Linux Unix a non-blocking `pipe(2)`, and on Windows an inheritable manual-reset Win32 Event (`CreateEventW`). Unix descriptors omit `CLOEXEC` so children inherit them. API: `new`, `notify`, `clear`, `wait`, `as_raw_fd`, `from_raw_fd` (Linux), `from_raw_fds(read, write)` and `write_fd` (Unix). `notify.rs` also provides `AsyncCompletionQueue` and `SyncCompletionQueue` for coalesced completion wakeups.

Batch-level LZ4/Zstd compression is applied by `BatchBridge`, not by the rings; see [Tiered Rings & Batch Bridge](tiered-rings-and-batch-bridge.md).

[^src-vertebra-core-src-shm-rs]: `crates/vertebra-core/src/shm.rs` — Rust implementation module (crates/vertebra-core/src/shm.rs).
[^src-vertebra-core-src-buffer-rs]: `crates/vertebra-core/src/buffer.rs` — Rust implementation module (crates/vertebra-core/src/buffer.rs).
[^src-vertebra-core-src-channel-rs]: `crates/vertebra-core/src/channel/mod.rs` — Rust implementation module (crates/vertebra-core/src/channel/mod.rs).
[^src-vertebra-core-src-notify-rs]: `crates/vertebra-core/src/notify.rs` — Rust implementation module (crates/vertebra-core/src/notify.rs).
[^src-vertebra-core-src-sync-rs]: `crates/vertebra-core/src/sync.rs` — Rust implementation module (crates/vertebra-core/src/sync.rs).
[^src-vertebra-core-src-platform-linux-rs]: `crates/vertebra-core/src/platform/linux.rs` — Rust implementation module (crates/vertebra-core/src/platform/linux.rs).
[^src-vertebra-core-src-platform-macos-rs]: `crates/vertebra-core/src/platform/macos.rs` — Rust implementation module (crates/vertebra-core/src/platform/macos.rs).
[^src-vertebra-core-src-platform-windows-rs]: `crates/vertebra-core/src/platform/windows.rs` — Rust implementation module (crates/vertebra-core/src/platform/windows.rs).
[^src-vertebra-core-src-broker-rs]: `crates/vertebra-core/src/broker/mod.rs` — Rust implementation module (crates/vertebra-core/src/broker/mod.rs).
[^src-vertebra-core-src-broker-statement-cache-rs]: `crates/vertebra-core/src/broker/statement_cache.rs` — Rust implementation module (crates/vertebra-core/src/broker/statement_cache.rs).
[^wire-frame]: `crates/vertebra-core/src/transport/ring_pair/tiered.rs::RESPONSE_FRAME_MAGIC` — Response encoding and overflow handling.
[^wire-node]: `crates/vertebra-core/src/transport/node.rs::TransportNode` — Request descriptor and method tags.
[^wire-events]: `crates/vertebra-core/src/bridge/mod.rs::BatchBridge` — Embedded sinks and SHM discovery events.
[^src-vertebra-core-src-dbrpc-endpoint-rs]: `crates/vertebra-core/src/dbrpc/endpoint.rs::DbRpcEndpointServer` — Cross-process UDS `SCM_RIGHTS` DBRPC endpoint server and client.
[^src-vertebra-db-src-arrow-slab-ring]: `crates/vertebra-db/src/arrow_shm.rs::ArrowSlabRing` — Fixed-memory bounded shared-memory Arrow IPC slab ring.
