---
type: Spec
flow_id: vdp-stacked-prs
parent_flow: vdp-stacked-prs
chapter_id: ch04-ipc-cross-uid-slab-dbrpc
title: "Cross-UID Broker Attach, ArrowSlabRing, and Cross-Process DBRPC"
description: "Add opt-in Unix PeerAuthPolicy for cross-UID broker attach and SHM, bounded ArrowSlabRing with /dev/shm headroom spill fallback, and a cross-process UDS SCM_RIGHTS DBRPC endpoint."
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
last_verified_checkpoint: "48de80298"
last_reviewed_commit: 48de80298
generated:
  by: "flow/0.30.1"
  at: "2027-01-01T22:30:00Z"
verified:
  - by: "agent:code-reviewer"
    at: "2027-01-02T03:32:00Z"
    commit: "48de80298"
  - by: "agent:spec-reviewer"
    at: "2027-01-01T23:21:01Z"
    commit: "9e85026a8"
sources:
  - id: core-broker-attach
    resource: repo:crates/vertebra-core/src/broker_attach.rs::BrokerAttachServer
    title: "Cross-platform broker attachment server, client, and secret verification"
  - id: core-attach-unix
    resource: repo:crates/vertebra-core/src/broker_attach/unix.rs::verify_peer_uid
    title: "Unix UDS permission checks, SO_PEERCRED/getpeereid, and SCM_RIGHTS"
  - id: core-attach-win
    resource: repo:crates/vertebra-core/src/broker_attach/windows.rs::derive_pipe_name
    title: "Windows current-user-SID Named Pipe broker attachment"
  - id: core-shm
    resource: repo:crates/vertebra-core/src/shm.rs::dev_shm_has_headroom
    title: "ShmRegion abstraction and Linux /dev/shm headroom check"
  - id: core-shm-unix
    resource: repo:crates/vertebra-core/src/shm/unix.rs::create_shm_open_region
    title: "Unix memfd, unlinked shm_open, file-backed SHM, and UID validation"
  - id: core-shm-win
    resource: repo:crates/vertebra-core/src/shm/windows.rs
    title: "Windows anonymous section SHM backing implementation"
  - id: core-buffer
    resource: repo:crates/vertebra-core/src/buffer.rs::CacheLine
    title: "CacheLine<T> alignment wrapper for RT-07 false-sharing isolation"
  - id: core-dbrpc
    resource: repo:crates/vertebra-core/src/dbrpc/mod.rs::DbRpcHeader
    title: "Versioned 23-byte DBRPC frame header and operation codec"
  - id: db-arrow-shm
    resource: repo:crates/vertebra-db/src/arrow_shm.rs::ShmArrowStreamWriter
    title: "Current resizing VTBARROW shared-memory Arrow stream writer"
  - id: okf-broker
    resource: repo:.agents/bundles/knowledge/domains/data/broker-and-shm-leases.md
    title: "OKF knowledge chapter for SHM broker leases and attachment"
  - id: okf-rings
    resource: repo:.agents/bundles/knowledge/architecture/ipc/ring-buffers-and-shm.md
    title: "OKF knowledge chapter for lock-free ring buffers and shared memory"
tags:
  - ipc
  - shm
  - broker
  - arrow
  - dbrpc
  - security
---

# Cross-UID Broker Attach, `ArrowSlabRing`, and Cross-Process DBRPC (`#725`)

<!-- truth: start -->
- Resolves issue `#725` (`R06`) on top of `ch02-arrow-stream-and-c-abi` across `vertebra-core` and `vertebra-db`.
- Opt-in Unix `PeerAuthPolicy` (`SameUid` strict default `0o700`/`0o600`, `AllowGid(gid)` `0o750`/`0o660`, `AllowUids(Vec<u32>)` UID-allowlisted via `SO_PEERCRED`/`getpeereid` + constant-time shared secret) extends `BrokerAttachServer`, `BrokerAttachClient`, and `shm/unix.rs` while keeping Windows Named Pipe behavior intact [^core-attach-unix][^core-attach-win].
- `ShmRegion::create_anonymous_or_spill` pairs sealed `memfd` (Linux) / unlinked `<= 30`-byte `shm_open` (macOS) with `dev_shm_has_headroom` and unlinked file-backed mmap spill under constrained `/dev/shm` [^core-shm][^core-shm-unix].
- Fixed-memory bounded `ArrowSlabRing` (`ArrowSlabProducer` / `ArrowSlabConsumer`) in `crates/vertebra-db/src/arrow_shm.rs` eliminates `ShmArrowStreamWriter` full-segment realloc+copy and streams multi-hundred-MiB Arrow datasets over `SCM_RIGHTS` FDs [^db-arrow-shm].
- Cross-process DBRPC / Arrow-stream SPSC ring endpoint over UDS + `SCM_RIGHTS` in `crates/vertebra-core/src/dbrpc/` streams multi-batch Arrow IPC frames between separate OS processes [^core-dbrpc].
- Updates OKF chapters `broker-and-shm-leases.md` and `ring-buffers-and-shm.md` in present tense [^okf-broker][^okf-rings].
<!-- truth: end -->

## 1. Specification, Context & Provenance

### Problem Statement & Objectives

Today, `BrokerAttachServer` and `ShmRegion::open_named` enforce strict same-UID ownership with no opt-in multi-user local IPC policy, blocking sidecar or service-account deployments under distinct Unix UIDs [^core-attach-unix][^core-shm-unix]. `ShmArrowStreamWriter::ensure_capacity` doubles and copies the entire backing segment on every growth step, spiking RAM to 3x dataset size and failing under Docker's default 64 MiB `/dev/shm` [^db-arrow-shm]. `crates/vertebra-core/src/dbrpc/mod.rs` defines the 23-byte `DbRpcHeader` codec but lacks a cross-process UDS + `SCM_RIGHTS` SPSC ring endpoint [^core-dbrpc].

This chapter adds opt-in Unix `PeerAuthPolicy`, fixed-memory `ArrowSlabRing` with automatic file-backed spill, and a cross-process UDS + `SCM_RIGHTS` DBRPC streaming endpoint.

### Codebase Anchors

- `crates/vertebra-core/src/broker_attach.rs` and `broker_attach/{unix.rs,windows.rs}` implement authenticated `VTBA` handshakes with `RedactedSecret::matches_constant_time` [^core-broker-attach][^core-attach-unix][^core-attach-win].
- `crates/vertebra-core/src/shm.rs` and `shm/{unix.rs,windows.rs}` provide `ShmRegion`, `dev_shm_has_headroom`, `create_memfd_region`, `create_shm_open_region`, `create_file_backed`, and Windows anonymous sections [^core-shm][^core-shm-unix][^core-shm-win].
- `crates/vertebra-core/src/buffer.rs` defines `CacheLine<T>` (`128`-byte aligned on Apple ARM64, `64`-byte elsewhere) used to isolate hot lock-free ring fields (`RT-07`) [^core-buffer].
- `crates/vertebra-core/src/dbrpc/mod.rs` defines `DBRPC_VERSION = 2`, `DBRPC_HEADER_SIZE = 23`, `DbRpcOp`, and `DbRpcHeader` [^core-dbrpc].
- `crates/vertebra-db/src/arrow_shm.rs` owns `VTBARROW` framing and `ShmArrowStreamWriter` [^db-arrow-shm].

## 2. Requirements, Concrete Contracts & Architecture

### Functional Requirements

- **CH04-R1 (Opt-In Unix `PeerAuthPolicy`)**: Define `PeerAuthPolicy::{SameUid, AllowGid(u32), AllowUids(Vec<u32>)}` defaulting to `SameUid`. Enforce separate server-bind vs client-attach ownership/mode predicates (`0o700`/`0o600` for `SameUid`; `0o750`/`0o660` + primary effective GID match for `AllowGid(gid)`; non-group/world-writable parent directory + `SO_PEERCRED`/`getpeereid` UID allowlist + constant-time shared secret for `AllowUids(uids)`). Apply `PeerAuthPolicy` in both `broker_attach/unix.rs` and `shm/unix.rs` (handling macOS `EINVAL`/`ENOTSUP` from `fchmod`/`fchown` on `shm_open` FDs via `fstat` verification). Keep Windows Named Pipe current-user-SID behavior intact and return `UnsupportedPlatform` on Windows for Unix-only `AllowGid`/`AllowUids`.
- **CH04-R2 (Fixed-Memory `ArrowSlabRing` & Spill Fallback)**: Add `ShmBackingKind` and `ShmRegion::create_anonymous_or_spill` in `crates/vertebra-core/src/shm/{unix.rs,windows.rs}` using `memfd_create` (Linux) or unlinked `<= 30`-byte `shm_open` (macOS) when `dev_shm_has_headroom` passes, falling back to an immediately unlinked `/tmp/vtb-slab-*` file-backed mmap (`unlink_name = None`) when headroom is constrained, and returning `ShmBackingKind::WindowsSection` on Windows. Implement fixed-memory bounded `ArrowSlabRing` (`ArrowSlabRingConfig`, `ArrowSlabProducer`, `ArrowSlabConsumer`) in `crates/vertebra-db/src/arrow_shm.rs` with `CacheLine<T>`-isolated header fields (`RT-07`), `RT-03` futex/ulock memory ordering, cancellation, `ArrowStreamSource` directly under `all(feature = "arrow-shm", feature = "arrow-ffi")`, and zero full-segment realloc+copy.
- **CH04-R3 (Cross-Process DBRPC UDS + `SCM_RIGHTS` Endpoint)**: Add `DbRpcEndpointServer`, `DbRpcEndpointClient`, `DbRpcServerSession`, and `DbRpcClientSession` in `crates/vertebra-core/src/dbrpc/endpoint.rs` (re-exported from `dbrpc/mod.rs`). Authenticate peers via `PeerAuthPolicy` + constant-time secret over UDS, transfer per-session command and stream `SpscRing` FDs via `SCM_RIGHTS`, and verify real cross-process Arrow batch streaming between two separate OS processes.
- **CH04-R4 (OKF Documentation Sync)**: Update `broker-and-shm-leases.md` and `ring-buffers-and-shm.md` in present tense to reflect `PeerAuthPolicy`, `ArrowSlabRing`, spill fallback, and the cross-process DBRPC endpoint [^okf-broker][^okf-rings].

### Concrete Contracts

#### `PeerAuthPolicy` (`crates/vertebra-core/src/shm.rs`, re-exported by `broker_attach` & crate root)

- `#[derive(Debug, Clone, PartialEq, Eq, Default)] pub enum PeerAuthPolicy { #[default] SameUid, AllowGid(u32), AllowUids(Vec<u32>) }`
- `BrokerAttachServer::bind_with_policy(socket_path, secret, shm_handle, shm_size, policy: PeerAuthPolicy) -> Result<Self, AttachError>` (existing `bind` calls `bind_with_policy(..., PeerAuthPolicy::SameUid)`) and `BrokerAttachClient::attach_with_policy(socket_path, secret, policy: PeerAuthPolicy, timeout: Duration) -> Result<(AttachOwnedHandle, usize), AttachError>` (existing `attach` calls `attach_with_policy(..., PeerAuthPolicy::SameUid, timeout)`):
  - `check_parent_dir_security_with_policy` and `check_socket_security_with_policy` enforce distinct **server-bind** vs **client-attach** ownership/mode predicates (server-bind requires `meta.uid() == euid`; client-attach accepts `meta.uid() == euid || meta.gid() == gid` under `AllowGid(gid)` and `meta.uid() == euid || uids.contains(&meta.uid())` under `AllowUids(uids)` while still rejecting symlinks and disallowed write/world bits).
  - `AllowGid(gid)` matches the peer's **primary effective GID** (`peer_gid == gid`) reported by `SO_PEERCRED` / `getpeereid` (supplementary groups are not queried).
- `ShmRegion::create_named_with_policy(name, size, policy: &PeerAuthPolicy) -> Result<Self, ShmError>` and `ShmRegion::open_named_with_policy(name, size, policy: &PeerAuthPolicy) -> Result<Self, ShmError>` on Unix:
  - `SameUid`: `0o600`, requires `st.st_uid == euid`.
  - `AllowGid(gid)`: `0o660` (`fchmod` after `shm_open` to neutralize `umask`, `fchown` gid if needed; on macOS, if `fchmod`/`fchown` returns `EINVAL` or `ENOTSUP` on a `shm_open` FD, verify the resulting mode/group via `fstat` and fail closed if world bits are set, `0o060` is absent under a restrictive `umask`, or `st.st_gid != gid`), rejects world bits (`mode & 0o007 != 0`), accepts `st.st_uid == euid || st.st_gid == gid`.
  - `AllowUids(uids)`: `open_named_with_policy` validates non-empty allowlist and `st.st_uid == euid || uids.contains(&st.st_uid)`; `create_named_with_policy` refuses `AllowUids` fail-closed with `ShmError::UnsupportedPolicy` so `/dev/shm` names are never created world-writable (`0o666`) — cross-UID SHM uses `SCM_RIGHTS` FD transfer.

#### `ShmBackingKind` & `ArrowSlabRing` (`vertebra-core/src/shm.rs`, `shm/{unix,windows}.rs`, `vertebra-db/src/arrow_shm.rs`)

- `#[derive(Debug, Clone, Copy, PartialEq, Eq)] pub enum ShmBackingKind { Memfd, PosixShm, SpillFile, WindowsSection }`
- `ShmRegion::create_anonymous_or_spill(size: usize, headroom_margin: usize) -> Result<(Self, ShmBackingKind), ShmError>` (with internal `create_anonymous_or_spill_with_probe` for deterministic constrained-headroom testing; immediately unlinked spill regions set `unlink_name = None`; Windows returns `ShmBackingKind::WindowsSection`).
- `ArrowSlabRingConfig { pub slot_count: u32, pub slot_capacity: usize, pub headroom_margin: usize }` (validates power-of-two `slot_count >= 2`, page-aligned or 8-byte-aligned `slot_capacity >= 4096`).
- `#[repr(C)] ArrowSlabRingHeader`: magic `*b"VTBSLAB1"`, version `1`, `slot_count`, `slot_capacity`, `vertebra_core::buffer::CacheLine<T>`-wrapped (`RT-07`) `write_seq`, `read_seq`, `state` (`OPEN = 0`, `EOS = 1`, `ERROR = 2`, `CANCELLED = 3`), `wait_read` / `wait_write` (`WaitWord`), and `send_waiters` / `recv_waiters`, plus `total_rows` / `total_batches` / `total_bytes`.
- **Exact `RT-03` Memory Ordering**: Cursor publication (`write_seq` / `read_seq`) and terminal `state` transitions (`EOS`/`ERROR`/`CANCELLED`) store with `Ordering::Release` + `fence(Ordering::SeqCst)` on `x86_64` and `Ordering::SeqCst` on non-`x86_64`; wake paths load `send_waiters` / `recv_waiters` with `Ordering::SeqCst` and call `WaitWord::fetch_add_seqcst(1)` before waking; wait paths sample `WaitWord::load_seqcst()`, increment waiter count with `Ordering::SeqCst`, and re-check both cursors and terminal `state` before parking.
- `ArrowSlabRing::create(config) -> Result<(ArrowSlabProducer, ArrowSlabConsumer), ArrowShmError>`, `ArrowSlabRing::create_producer(config) -> Result<ArrowSlabProducer, ArrowShmError>` (exposing `region_handle()`, `region_size()`, `backing_kind()`), and `ArrowSlabConsumer::attach(region: Arc<ShmRegion>) -> Result<Self, ArrowShmError>`.
- `ArrowSlabProducer`: `write_schema(&mut self, schema: &Schema)`, `write_batch(&mut self, batch: &RecordBatch)` (slices multi-row oversized batches zero-copy or spans sequential slots via `FramePart`/`FrameEnd` without reallocating the ring), `is_cancelled(&self) -> bool`, `finish(self)`, and `fail(self, message: &str)`.
- `ArrowSlabConsumer`: `schema(&mut self) -> Result<SchemaRef, ArrowShmError>`, `next_batch(&mut self) -> Result<Option<RecordBatch>, ArrowShmError>`, `cancel(&self)`, `impl RecordBatchReader`, and `impl ArrowStreamSource` directly under `#[cfg(all(feature = "arrow-shm", feature = "arrow-ffi"))]`.

#### Cross-Process DBRPC Endpoint (`crates/vertebra-core/src/dbrpc/endpoint.rs`)

- Handshake magic `*b"VTDR"`, version `1`; reuses `PeerAuthPolicy` + constant-time shared secret + Unix socket security validation.
- Transfers 2 `SCM_RIGHTS` FDs (`[cmd_ring_fd, stream_ring_fd]`) created with `ShmRegion::create_anonymous_or_spill` plus layout metadata (`cmd_slot_size`, `cmd_slots`, `stream_slot_size`, `stream_slots`) in one atomic `sendmsg`.
- `DbRpcStreamFrameHeader` (`#[repr(C)]`, 24 bytes LE): `[request_id: u64][seq: u64][flags: u32][payload_len: u32]` with flags `DBRPC_FRAME_SCHEMA`, `DBRPC_FRAME_ARROW_BATCH`, `DBRPC_FRAME_INLINE`, `DBRPC_FRAME_EOS`, `DBRPC_FRAME_ERROR`.
- `DbRpcEndpointConfig`, `DbRpcEndpointServer`, `DbRpcEndpointClient`, `DbRpcServerSession`, `DbRpcClientSession`, and `DbRpcEndpointError`.
- Non-Unix targets compile cleanly and return `Err(DbRpcEndpointError::UnsupportedPlatform)`.

### Non-Goals / Out-of-Scope

- Do not modify `VRE2` HTTP response framing or `ArrowWireTranscoder` (owned by `ch03-streaming-arrow-wire-vre2`).
- Do not change Windows Named Pipe SDDL DACL semantics beyond keeping `PeerAuthPolicy::SameUid` working and rejecting Unix-only `AllowGid`/`AllowUids` with `UnsupportedPlatform`.
- Do not add `arrow-*` dependencies to `crates/vertebra-core/Cargo.toml`; keep `vertebra-core`'s DBRPC endpoint Arrow-bytes-agnostic while `vertebra-db` tests actual Arrow `RecordBatch` streaming over it.

### Failure Modes & Invariants

- **Strict default fail-closed**: `PeerAuthPolicy::default()` is `SameUid` (`0o700`/`0o600`). Empty `AllowUids(vec![])`, world-accessible modes on `SameUid`/`AllowGid`, group/world-writable parent directories on `AllowUids`, mismatched `SO_PEERCRED`/`getpeereid` credentials, or bad secrets always fail before FD transfer.
- **Zero leaked spill files or `/dev/shm` entries**: `create_anonymous_or_spill` unlinks both POSIX `shm_open` names and `/tmp/vtb-slab-*` spill files immediately after `mmap` while keeping the open FD transferable over `SCM_RIGHTS`.
- **Constant fixed slab memory**: `ArrowSlabRing` allocates its `ShmRegion` once at creation and never calls `ensure_capacity` realloc+copy regardless of total streamed bytes.
- **Deadlock-free cancellation & crash safety**: `ArrowSlabConsumer::cancel` and `ArrowSlabProducer::fail` publish terminal state using `RT-03` ordering (`Release` + `fence(SeqCst)` on `x86_64`, `SeqCst` elsewhere), increment wait words via `WaitWord::fetch_add_seqcst(1)`, and wake all futex/ulock waiters; `DbRpcEndpointServer` enforces handshake deadlines and closes received FDs on any `SCM_RIGHTS` error.

## 3. Documentation & OKF Knowledge Plan

Status: [2/2 files documented]

| Target File | Kind | Task | Summary of Update |
| --- | --- | --- | --- |
| `.agents/bundles/knowledge/domains/data/broker-and-shm-leases.md` | OKF | `ch04:t03` | Document `PeerAuthPolicy` (`SameUid`, `AllowGid`, `AllowUids`), `ArrowSlabRing` fixed-memory streaming with spill fallback, and UDS + `SCM_RIGHTS` cross-process DBRPC endpoint. |
| `.agents/bundles/knowledge/architecture/ipc/ring-buffers-and-shm.md` | OKF | `ch04:t03` | Document `ShmRegion::create_anonymous_or_spill`, `ShmBackingKind`, Unix SHM `PeerAuthPolicy` checks, `ArrowSlabRing` header/slot layout, and `dbrpc` UDS SPSC endpoint. |

## 4. Requirement-to-Task Traceability Matrix

| Req ID | Task ID | Target Files | Verification |
| --- | --- | --- | --- |
| `CH04-R1` | `ch04:t01` | `crates/vertebra-core/src/{lib.rs,shm.rs,shm/unix.rs,broker_attach.rs,broker_attach/unix.rs,broker_attach/windows.rs,broker_attach/tests.rs}` | `cargo test -p vertebra-core broker_attach` + `cargo test -p vertebra-core --test it shm` (allow/deny UID, GID, secret, permissions) |
| `CH04-R2` | `ch04:t02` | `crates/vertebra-core/src/{shm.rs,shm/unix.rs,shm/windows.rs}`, `crates/vertebra-db/src/{lib.rs,arrow_shm.rs}` | `cargo test -p vertebra-db --no-default-features --features arrow-shm,arrow-ffi arrow_slab_ring --quiet` (256 MiB fixed-ring + constrained headroom spill) |
| `CH04-R3`, `CH04-R4` | `ch04:t03` | `crates/vertebra-core/src/dbrpc/{mod.rs,endpoint.rs}`, `crates/vertebra-core/tests/it/dbrpc_endpoint.rs`, `broker-and-shm-leases.md`, `ring-buffers-and-shm.md` | `cargo test -p vertebra-core --test it dbrpc_endpoint` + `cargo test -p vertebra-db --no-default-features --features arrow-shm,arrow-ffi arrow_slab_ring` (multi-process) + `flow okf validate --strict` |

## 5. Implementation Plan

- [x] [48de802] `ch04:t01` — Add opt-in Unix `PeerAuthPolicy` to `broker_attach` and `shm` with negative rejection tests (`tasks/t01-unix-peer-auth-policy.md`)
- [x] [48de802] `ch04:t02` — Implement fixed-memory `ArrowSlabRing` with `memfd`/`shm_open` and `/dev/shm` headroom spill fallback (`tasks/t02-bounded-arrow-slab-ring-with-spill.md`)
- [x] [48de802] `ch04:t03` — Implement cross-process UDS + `SCM_RIGHTS` DBRPC endpoint, multi-process Arrow tests, and OKF sync (`tasks/t03-cross-process-dbrpc-uds-endpoint.md`)

### Fast Chapter Check (< 60s)

```bash
cargo fmt --all -- --check \
  && cargo test -p vertebra-core --lib broker_attach --quiet \
  && cargo test -p vertebra-core --test it dbrpc_endpoint --quiet \
  && cargo test -p vertebra-db --no-default-features --features arrow-shm,arrow-ffi arrow_slab_ring --quiet \
  && flow okf validate --strict --json \
  && make review-check
```

## 6. Current State & Remaining Plan Snapshot

- **State**: `completed` (`status: stable`, `plan_revision: 2`, `plan_commit: "9e85026a8"`, `last_verified_checkpoint: "48de80298"`, `last_reviewed_commit: "48de80298"`).
- **Progress**: `3/3` tasks completed, verified (`6/6` `broker_attach`, `52/52` `shm`, `31/31` `it::shm`, `4/4` `dbrpc_endpoint`, `5/5` `arrow_slab_ring` including 256 MiB bounded/spill and cross-process `SCM_RIGHTS`), and approved across 2 independent XHigh reviews (`ch04:t01`..`ch04:t03`).
- **Next Task**: None (chapter closed).

[^core-broker-attach]: `crates/vertebra-core/src/broker_attach.rs::BrokerAttachServer` — Cross-platform broker attachment server, client, and secret verification.
[^core-attach-unix]: `crates/vertebra-core/src/broker_attach/unix.rs::verify_peer_uid` — Unix UDS permission checks, `SO_PEERCRED`/`getpeereid`, and `SCM_RIGHTS`.
[^core-attach-win]: `crates/vertebra-core/src/broker_attach/windows.rs::derive_pipe_name` — Windows current-user-SID Named Pipe broker attachment.
[^core-shm]: `crates/vertebra-core/src/shm.rs::dev_shm_has_headroom` — `ShmRegion` abstraction and Linux `/dev/shm` headroom check.
[^core-shm-unix]: `crates/vertebra-core/src/shm/unix.rs::create_shm_open_region` — Unix `memfd`, unlinked `shm_open`, file-backed SHM, and UID validation.
[^core-shm-win]: `crates/vertebra-core/src/shm/windows.rs` — Windows anonymous section SHM backing implementation.
[^core-buffer]: `crates/vertebra-core/src/buffer.rs::CacheLine` — `CacheLine<T>` alignment wrapper for `RT-07` false-sharing isolation.
[^core-dbrpc]: `crates/vertebra-core/src/dbrpc/mod.rs::DbRpcHeader` — Versioned 23-byte DBRPC frame header and operation codec.
[^db-arrow-shm]: `crates/vertebra-db/src/arrow_shm.rs::ShmArrowStreamWriter` — Current resizing `VTBARROW` shared-memory Arrow stream writer.
[^okf-broker]: `.agents/bundles/knowledge/domains/data/broker-and-shm-leases.md` — OKF knowledge chapter for SHM broker leases and attachment.
[^okf-rings]: `.agents/bundles/knowledge/architecture/ipc/ring-buffers-and-shm.md` — OKF knowledge chapter for lock-free ring buffers and shared memory.
