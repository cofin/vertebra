---
type: Task
id: "ch04:t03"
chapter_id: ch04-ipc-cross-uid-slab-dbrpc
title: "Implement cross-process DBRPC UDS SCM_RIGHTS endpoint and OKF sync"
description: "Build cross-process DBRPC / Arrow-stream SPSC ring endpoint over UDS + SCM_RIGHTS, verify multi-process Arrow batch streaming, and update OKF docs."
status: stable
state: completed
priority: P1
verification_strategy: integration_acceptance
worksheet_format: full
depends_on:
  - "ch04:t01"
  - "ch04:t02"
  - "ch02:t04"
read_set:
  - crates/vertebra-core/src/dbrpc/mod.rs
  - crates/vertebra-core/src/broker_attach/unix.rs
  - crates/vertebra-core/src/shm.rs
  - crates/vertebra-core/tests/it/main.rs
  - crates/vertebra-db/tests/it/main.rs
  - .agents/bundles/knowledge/domains/data/broker-and-shm-leases.md
  - .agents/bundles/knowledge/architecture/ipc/ring-buffers-and-shm.md
files:
  - crates/vertebra-core/src/dbrpc/mod.rs
  - crates/vertebra-core/src/dbrpc/endpoint.rs
  - .agents/bundles/knowledge/domains/data/broker-and-shm-leases.md
  - .agents/bundles/knowledge/architecture/ipc/ring-buffers-and-shm.md
tests:
  - crates/vertebra-core/tests/it/dbrpc_endpoint.rs
  - crates/vertebra-core/tests/it/main.rs
  - crates/vertebra-db/tests/it/arrow_slab_ring.rs
estimated_loc: 620
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: "agent:executor"
claimed_at: "2027-01-02T02:44:00Z"
commit: "48de80298"
last_verified_commit: "48de80298"
last_verified_at: "2027-01-02T03:31:40Z"
verification_evidence: "cargo test -p vertebra-core --test it dbrpc_endpoint (4/4), arrow_slab_ring cross-process PASS, okf + review-check PASS"
sources:
  - id: core-dbrpc
    resource: repo:crates/vertebra-core/src/dbrpc/mod.rs::DbRpcHeader
    title: "Existing 23-byte DBRPC header and op codec"
  - id: core-attach-unix
    resource: repo:crates/vertebra-core/src/broker_attach/unix.rs::verify_peer_uid
    title: "Unix UDS permission checks, peer credential helpers, and SCM_RIGHTS"
  - id: core-shm
    resource: repo:crates/vertebra-core/src/shm.rs::ShmRegion
    title: "ShmRegion anonymous/spill allocation and FD mapping"
  - id: core-it-main
    resource: repo:crates/vertebra-core/tests/it/main.rs
    title: "Consolidated vertebra-core integration test harness"
  - id: okf-broker
    resource: repo:.agents/bundles/knowledge/domains/data/broker-and-shm-leases.md
    title: "OKF knowledge chapter for SHM broker leases and attachment"
  - id: okf-rings
    resource: repo:.agents/bundles/knowledge/architecture/ipc/ring-buffers-and-shm.md
    title: "OKF knowledge chapter for lock-free ring buffers and shared memory"
tags:
  - dbrpc
  - ipc
  - arrow
  - uds
  - docs
---

# `ch04:t03` — Implement cross-process DBRPC UDS `SCM_RIGHTS` endpoint and OKF sync

## Objective & Scope Boundary

Implement a cross-process DBRPC / Arrow-stream SPSC ring endpoint over UDS + `SCM_RIGHTS` in `crates/vertebra-core/src/dbrpc/endpoint.rs` (re-exported from `crates/vertebra-core/src/dbrpc/mod.rs`), reusing `PeerAuthPolicy` (`ch04:t01`) and `ShmRegion::create_anonymous_or_spill` (`ch04:t02`) [^core-dbrpc][^core-attach-unix][^core-shm]. Verify real cross-process Arrow batch streaming between separate OS processes (both raw Arrow IPC frames over the `vertebra-core` DBRPC endpoint and typed `RecordBatch` streaming over `ArrowSlabRing` + `SCM_RIGHTS` in `vertebra-db`), and synchronize OKF chapters `broker-and-shm-leases.md` and `ring-buffers-and-shm.md` [^okf-broker][^okf-rings].

Out of scope: SQL engine protocol servers (`ch07`, `ch08`) and Python broker transport rewrites.

## Bounded Read Manifest

- `crates/vertebra-core/src/dbrpc/mod.rs` — Existing `DbRpcHeader`, `DbRpcOp`, and `DbRpcError` [^core-dbrpc].
- `crates/vertebra-core/src/broker_attach/unix.rs` — `PeerAuthPolicy` security helpers (`query_peer_creds`, `authorize_peer_creds`, `check_*_security_with_policy`) and `SCM_RIGHTS` patterns [^core-attach-unix].
- `crates/vertebra-core/src/shm.rs` — `ShmRegion::create_anonymous_or_spill` and `ShmRegion::map` [^core-shm].
- `crates/vertebra-core/tests/it/main.rs` and `crates/vertebra-db/tests/it/main.rs` — Integration test entry points [^core-it-main].
- `.agents/bundles/knowledge/domains/data/broker-and-shm-leases.md` and `.agents/bundles/knowledge/architecture/ipc/ring-buffers-and-shm.md` — OKF chapters to update [^okf-broker][^okf-rings].

## Symbol & Signature Contracts

Implement the DBRPC endpoint contracts from `chapters/ch04-ipc-cross-uid-slab-dbrpc/spec.md` Section 2:

- **`crates/vertebra-core/src/dbrpc/endpoint.rs`** (re-exported by `crates/vertebra-core/src/dbrpc/mod.rs`):
  - `DBRPC_ENDPOINT_MAGIC: [u8; 4] = *b"VTDR"`, `DBRPC_ENDPOINT_VERSION: u16 = 1`.
  - Stream frame flags: `DBRPC_FRAME_SCHEMA: u32 = 1 << 0`, `DBRPC_FRAME_ARROW_BATCH: u32 = 1 << 1`, `DBRPC_FRAME_INLINE: u32 = 1 << 2`, `DBRPC_FRAME_EOS: u32 = 1 << 3`, `DBRPC_FRAME_ERROR: u32 = 1 << 4`.
  - `DbRpcStreamFrameHeader` (`request_id: u64`, `seq: u64`, `flags: u32`, `payload_len: u32`, fixed 24-byte LE codec `encode` / `decode`).
  - `DbRpcEndpointConfig { pub cmd_slot_size: usize, pub cmd_slots: usize, pub stream_slot_size: usize, pub stream_slots: usize, pub policy: PeerAuthPolicy, pub headroom_margin: usize }` with safe `Default`.
  - `DbRpcEndpointError` (`Attach(AttachError)`, `Shm(ShmError)`, `Channel(ChannelError)`, `Header(DbRpcError)`, `Protocol(String)`, `Timeout`, `UnsupportedPlatform`).
  - `DbRpcEndpointServer`:
    - `bind(socket_path: impl AsRef<Path>, secret: &[u8], config: DbRpcEndpointConfig) -> Result<Self, DbRpcEndpointError>`
    - `accept_session(&self, timeout: Duration) -> Result<DbRpcServerSession, DbRpcEndpointError>` (validates peer creds via `PeerAuthPolicy`, verifies constant-time secret, creates `(cmd_ring, stream_ring)` via `ShmRegion::create_anonymous_or_spill` + `SpscRing::initialize`, sends 2 FDs `[cmd_fd, stream_fd]` + layout ack over `SCM_RIGHTS`).
    - `socket_path(&self) -> &Path` and `Drop` removes the socket file.
  - `DbRpcEndpointClient`:
    - `connect(socket_path: impl AsRef<Path>, secret: &[u8], policy: PeerAuthPolicy, timeout: Duration) -> Result<DbRpcClientSession, DbRpcEndpointError>` (validates socket security + server peer creds, sends `VTDR` handshake + secret, receives `[cmd_fd, stream_fd]` with `MSG_CMSG_CLOEXEC`/`FD_CLOEXEC`, validates layout bounds, maps and attaches `(cmd_ring, stream_ring)`).
  - `DbRpcServerSession`: `recv_request(&self, timeout: Duration) -> Result<Option<(DbRpcHeader, Vec<u8>)>, DbRpcEndpointError>`, `send_stream_frame(&self, header: &DbRpcStreamFrameHeader, payload: &[u8]) -> Result<(), DbRpcEndpointError>`, `send_eos(&self, request_id: u64, seq: u64)`, `send_error(&self, request_id: u64, seq: u64, message: &str)`.
  - `DbRpcClientSession`: `send_request(&self, header: &DbRpcHeader, payload: &[u8]) -> Result<(), DbRpcEndpointError>`, `recv_stream_frame(&self, timeout: Duration) -> Result<Option<(DbRpcStreamFrameHeader, Vec<u8>)>, DbRpcEndpointError>`.
  - Non-Unix targets return `Err(DbRpcEndpointError::UnsupportedPlatform)`.
- **OKF Knowledge Updates**:
  - Update `.agents/bundles/knowledge/domains/data/broker-and-shm-leases.md` in present tense (truth block, body, sources/footnotes) to document `PeerAuthPolicy`, `ArrowSlabRing` + headroom spill, and `dbrpc` UDS + `SCM_RIGHTS` cross-process endpoint.
  - Update `.agents/bundles/knowledge/architecture/ipc/ring-buffers-and-shm.md` in present tense (truth block, body, sources/footnotes) to document `create_anonymous_or_spill`, `ShmBackingKind`, Unix SHM policy checks, `ArrowSlabRing`, and `dbrpc/endpoint.rs`.

## Edge Cases & Error Semantics

- **`SCM_RIGHTS` descriptor hygiene**: Set `MSG_CMSG_CLOEXEC` / `FD_CLOEXEC` on every received FD; reject `MSG_CTRUNC` or `fd_count != 2` and immediately close all received FDs on any error so FDs never leak.
- **Unauthenticated peers**: Reject wrong secret, disallowed UID (`AllowUids`), or disallowed GID (`AllowGid`) BEFORE allocating rings or sending `SCM_RIGHTS` FDs.
- **Ring backpressure & wrap-around**: When the server sends more frames than `stream_slots` across processes, `SpscRing::send_with` blocks cleanly via futex/ulock until the child process drains slots, with zero dropped or reordered frames.
- **Frame length & version validation**: Reject frames shorter than `DBRPC_HEADER_SIZE` / `DBRPC_STREAM_FRAME_HEADER_SIZE`, unsupported versions, or `payload_len` mismatching the received slot slice.

## Public-Seam Test Blueprint

1. **`crates/vertebra-core/tests/it/dbrpc_endpoint.rs`** (registered in `crates/vertebra-core/tests/it/main.rs`):
   - **Real cross-process Arrow IPC streaming test**: Spawn a child process (`Command::new(std::env::current_exe()?)` with env sentinel). Parent binds `DbRpcEndpointServer`, accepts session, reads `DbRpcOp::Execute` request from child, and streams 1 schema frame + 32 Arrow-IPC-framed batch payloads (`> stream_slots` to force cross-process ring wrap-around and futex/ulock wakeups) + EOS frame. Child connects via `DbRpcEndpointClient`, verifies sequential `seq` numbers, exact payloads, and EOS, and exits `0`.
   - **Cross-process negative auth tests**: Child with wrong secret fails with `AuthFailed`; server configured with `AllowUids(vec![current_uid().wrapping_add(1)])` rejects child before any FD transfer.
   - **Handshake protocol fuzz/truncation tests**: Truncated `VTDR` header, bad magic, bad version, and `timeout = Duration::ZERO` fail cleanly without hanging.
2. **Cross-process `ArrowSlabRing` + `BrokerAttachServer` test in `crates/vertebra-db/tests/it/arrow_slab_ring.rs`**:
   - Spawn a child process that attaches to parent's `ArrowSlabRing` FD delivered over `BrokerAttachServer` + `SCM_RIGHTS` and decodes multi-batch Arrow `RecordBatch`es end-to-end across two separate OS processes, asserting exact Arrow schema, column values, and row totals.

## Verification

```bash
cargo fmt --all -- --check \
  && cargo test -p vertebra-core --test it dbrpc_endpoint --quiet \
  && cargo test -p vertebra-db --no-default-features --features arrow-shm,arrow-ffi arrow_slab_ring --quiet \
  && flow okf validate --strict --json \
  && make review-check
```

## Acceptance Criteria

- Two separate OS processes authenticate over UDS + `SCM_RIGHTS` and stream multi-batch Arrow IPC frames across bounded SPSC rings with wrap-around backpressure and zero dropped frames.
- Two separate OS processes stream Arrow `RecordBatch`es across `ArrowSlabRing` via `SCM_RIGHTS` FD handoff with exact schema and row fidelity.
- Unauthorized UID/secret attempts fail closed with zero leaked FDs.
- `broker-and-shm-leases.md` and `ring-buffers-and-shm.md` are updated in present tense and pass `flow okf validate --strict --json`.

## Notes & Discoveries

- Keeping `dbrpc/endpoint.rs` in `vertebra-core` Arrow-bytes-agnostic avoids pulling `arrow-*` into `vertebra-core` while letting `vertebra-db` and drivers stream full Arrow IPC frames over the exact same cross-process SPSC transport.

[^core-dbrpc]: `crates/vertebra-core/src/dbrpc/mod.rs::DbRpcHeader` — Existing 23-byte DBRPC header and op codec.
[^core-attach-unix]: `crates/vertebra-core/src/broker_attach/unix.rs::verify_peer_uid` — Unix UDS permission checks, peer credential helpers, and `SCM_RIGHTS`.
[^core-shm]: `crates/vertebra-core/src/shm.rs::ShmRegion` — `ShmRegion` anonymous/spill allocation and FD mapping.
[^core-it-main]: `crates/vertebra-core/tests/it/main.rs` — Consolidated `vertebra-core` integration test harness.
[^okf-broker]: `.agents/bundles/knowledge/domains/data/broker-and-shm-leases.md` — OKF knowledge chapter for SHM broker leases and attachment.
[^okf-rings]: `.agents/bundles/knowledge/architecture/ipc/ring-buffers-and-shm.md` — OKF knowledge chapter for lock-free ring buffers and shared memory.
