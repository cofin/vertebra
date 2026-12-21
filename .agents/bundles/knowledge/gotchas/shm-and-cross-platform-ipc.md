---
type: Guide
title: "Shared-Memory Rings & Cross-Platform IPC Gotchas"
description: "Critical shared-memory ring, futex/ulock memory ordering, macOS XNU shm_open/pipe FD, Windows Named Pipe/SHM IPC, response framing, and matchit 0.9 routing gotchas."
status: stable
tags:
  - gotchas
  - shared-memory
  - ipc
  - macos
  - windows
  - routing
generated:
  by: flow/0.26.0
  at: "2026-12-12T01:56:52Z"
verified:
  - by: agent:flow-executor
    at: "2026-12-17T23:15:00Z"
    commit: cd553e2a4
  - by: agent:flow-archive
    at: "2026-12-13T16:44:29Z"
    commit: 4e918cc9
  - by: agent:flow-learn
    at: "2026-12-12T01:56:52Z"
    commit: 565e5a797
  - by: agent:flow-archive
    at: "2026-11-29T00:00:00Z"
    commit: ba0cc261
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
  - id: py-router
    resource: repo:src/rs/vertebra-py/src/router.rs::PyRouter
    title: Python binding to the shared Rust router
  - id: handler-id
    resource: repo:src/py/vertebra/server/routing/paths.py::make_handler_id
    title: FNV-1a handler identity
  - id: src-vertebra-core-src-bridge-rs
    resource: repo:src/rs/vertebra-core/src/bridge/mod.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/bridge/mod.rs)"
  - id: src-vertebra-core-src-channel-rs
    resource: repo:src/rs/vertebra-core/src/channel/mod.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/channel/mod.rs)"
  - id: src-vertebra-core-src-ipc-rs
    resource: repo:src/rs/vertebra-core/src/ipc.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/ipc.rs)"
  - id: src-vertebra-core-src-shm-rs
    resource: repo:src/rs/vertebra-core/src/shm.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/shm.rs)"
  - id: src-vertebra-core-src-broker-attach-rs
    resource: repo:src/rs/vertebra-core/src/broker_attach.rs
    title: "Rust broker attachment module (UDS SCM_RIGHTS and Windows Named Pipes)"
  - id: src-vertebra-core-src-notify-rs
    resource: repo:src/rs/vertebra-core/src/notify.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/notify.rs)"
  - id: src-vertebra-core-src-buffer-rs
    resource: repo:src/rs/vertebra-core/src/buffer.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/buffer.rs)"
  - id: src-vertebra-core-src-platform-macos-rs
    resource: repo:src/rs/vertebra-core/src/platform/macos.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/platform/macos.rs)"
  - id: src-vertebra-core-src-tiered-ring-rs
    resource: repo:src/rs/vertebra-core/src/tiered_ring.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/tiered_ring.rs)"
  - id: src-vertebra-core-src-transport-ring-pair-rs
    resource: repo:src/rs/vertebra-core/src/transport/ring_pair.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/transport/ring_pair.rs)"
  - id: src-vertebra-core-src-protocol-mod-rs
    resource: repo:src/rs/vertebra-core/src/protocol/mod.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/protocol/mod.rs)"
  - id: src-vertebra-core-src-protocol-codec-rs
    resource: repo:src/rs/vertebra-core/src/protocol/codec.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/protocol/codec.rs)"
  - id: src-vertebra-core-src-router-rs
    resource: repo:src/rs/vertebra-core/src/router.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/router.rs)"
  - id: src-vertebra-http-src-backpressure-rs
    resource: repo:src/rs/vertebra-http/src/backpressure.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/backpressure.rs)"
  - id: src-vertebra-http-src-server-rs
    resource: repo:src/rs/vertebra-http/src/server.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/server.rs)"
  - id: src-vertebra-http-src-routing-rs
    resource: repo:src/rs/vertebra-http/src/routing.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/routing.rs)"
  - id: src-vertebra-http-src-dispatcher-shm-rs
    resource: repo:src/rs/vertebra-http/src/dispatcher/shm.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/dispatcher/shm.rs)"
---

# Shared-Memory Rings & Cross-Platform IPC Gotchas

<!-- truth: start -->
- Never block Tokio worker threads on bounded `BatchBridge` channels, release `SlotView` borrows before polling again, and maintain `Ordering::SeqCst` barriers across Dekker sleep/wake handshakes.
- Keep `shm_open` names within macOS's 31-byte `PSHMNAMLEN` limit, use `UL_COMPARE_AND_WAIT_SHARED` for every macOS `__ulock` wait and wake, and clear `FD_CLOEXEC` on inherited worker ring and pipe descriptors.
- Windows SHM uses `CreateFileMappingW`/`OpenFileMappingW` (`Local\...`) and `MapViewOfFile`, `%TEMP%\vtb-*` file-backed overflow (`SharedQueue`, `create_overflow_region`), current-user-SID Named Pipes (`\\.\pipe\vtb-attach-*`) with `DuplicateHandle`/`BrokerAttachClient.close_handle`, Win32 Event `Notifier`, and `Topology::Shm` multi-worker supervision (`EmbeddedSupervisor` `SO_REUSEPORT` stays POSIX-only); live Windows runtime execution is gated to `windows-latest` CI (`ci-full.yml` `test-windows`) [^src-vertebra-core-src-shm-rs][^src-vertebra-core-src-notify-rs][^src-vertebra-core-src-broker-attach-rs].
- Unary and streaming responses share the 24-byte `VRE2` header. Upgrade workers and ingress together [^src-vertebra-core-src-transport-ring-pair-rs].
- Both ingress and the Python `Router` binding use Rust path matching. Typed mount prefixes capture single segments [^src-vertebra-core-src-router-rs][^py-router].
<!-- truth: end -->

## 1. `BatchBridge` Deadlock Prevention, `SlotView` Borrow Flag & Dekker `SeqCst` Barriers

- **Never Block Tokio Worker Threads on Bounded `BatchBridge` Channels**: In [`bridge.rs`](../../../../src/rs/vertebra-core/src/bridge/mod.rs)[^src-vertebra-core-src-bridge-rs], `batch_tx` and fallback `resp_tx` must remain **unbounded** (`crossbeam_channel::unbounded` / `tokio::sync::mpsc::unbounded_channel`), with unary completions delivered inline through `BatchResponseSink` / `ResponseSink` and concurrency bounded at ingress by [`BackpressureController`](../../../../src/rs/vertebra-http/src/backpressure.rs)[^src-vertebra-http-src-backpressure-rs]. Bounding `batch_tx` and `resp_tx` causes an ABBA deadlock whenever Tokio worker threads block in `batch_tx.send` while Python blocks in `resp_tx.blocking_send`.
- **Single Active `SlotView` Borrow & Fast-Empty Check**: [`SpscRing::try_recv_view()`](../../../../src/rs/vertebra-core/src/channel/mod.rs)[^src-vertebra-core-src-channel-rs] borrows the SHM slot in place (`slot_borrowed` flag; `try_recv_view` checks `read_head == write_head` *before* the `slot_borrowed` CAS so empty tier polls never dirty cache lines). Never hold a `SlotView` or `MpmcSlotView` across `await` points or long Python calls.
- **Store-Load `SeqCst` Barriers (`send_waiters`, `consumer_sleeping`, `active_flags`, `BackpressureController`)**:
  - In `SpscRing` (`SlotView::release()`, `publish_write()`, `publish_read()`, `try_recv_batch()`, and `DrainCommitGuard::drop()`), publish the cursor through `SpscRing::publish_cursor()` before loading `send_waiters()`/`recv_waiters()` with `Ordering::SeqCst`, and run `wait_read_ptr()`/`wait_write_ptr().fetch_add(..., Ordering::SeqCst)` plus the wake only when the waiter count is positive. On `x86_64`, `publish_cursor()` issues an `Ordering::Release` store followed by `std::sync::atomic::fence(Ordering::SeqCst)` so consecutive same-side reloads do not stall on `xchg` during bursts; other architectures use `store(..., Ordering::SeqCst)`. Waiters in `park_send()` and `park_recv()` load the wait word (`SeqCst`), increment the waiter counter (`SeqCst`), and re-check both cursors (`SeqCst`) before parking.
  - In [`TieredRingSet`](../../../../src/rs/vertebra-core/src/transport/ring_pair.rs)[^src-vertebra-core-src-transport-ring-pair-rs], the producer must publish `write_head` in `try_send_with`/`send_with` *before* calling `mark_tier_active(bit)` (`fetch_or(bit, SeqCst)`, including on `Err(ChannelError::Sync(_))`) so `clear_tier_if_empty()` cannot clear the bit and miss a newly published frame, and then test-and-clear `TieredRingSet::should_notify_and_clear()` (`ShmHeader::consumer_sleeping`) with `SeqCst` *after* both are visible; otherwise a waking consumer can miss a medium/large/xlarge response when `has_non_small_data()` reads `0`.
  - In [`BackpressureController`](../../../../src/rs/vertebra-http/src/backpressure.rs), `in_flight` and `queue_depth` updates require `Ordering::SeqCst` so concurrent admission checks cannot observe stale zero depths across threads.
  - In [`Transport::poll_batch`](../../../../src/rs/vertebra-core/src/transport/mod.rs), always `drop(_guard)` (`cancel_request_sleep()`, setting `consumer_sleeping = 0`) *before* calling `request_notifier.clear()`. If `clear()` runs while `consumer_sleeping == 1`, a concurrent producer calling `notify_request_if_sleeping()` can clear `consumer_sleeping` and write to `eventfd` right before `request_notifier.clear()` drains that `eventfd`, losing the wakeup for the newly arrived batch.
- **Tokio LIFO Slot Preemption in `RequestBatcher` (`batcher.rs`)**: When `response::handle_with_peer_shard` sends the first `PendingRequest` on an `mpsc` channel, Tokio places the woken `RequestBatcher` task into its thread-local LIFO slot and can preempt the sender before sibling connection tasks enqueue. Calling `tokio::task::yield_now().await` once after the initial `try_recv()` loop allows sibling connection tasks from the same `epoll_wait` readiness batch to enqueue, but must be gated on `dispatcher.in_flight() > 0 || !rx.is_empty()` so single-connection (`c=1`) requests flush immediately with zero yield latency.

## 2. `MpmcRing::has_capacity()` Sequence Check & Padded Sequence Array (`channel.rs`)

- Never use SPSC capacity arithmetic (`write_head - read_head < capacity`) on [`MpmcRing`](../../../../src/rs/vertebra-core/src/channel/mod.rs). In Vyukov's bounded MPMC queue, a slot at `tail = write_head` is available for writing if and only if `(slot.sequence.load(Acquire) as i64) - (tail as i64) >= 0`, and each sequence slot is `CacheLine<AtomicU64>`-padded to eliminate false sharing.

## 3. macOS XNU `shm_open`, `pipe` FDs, `__ulock_wait`, Cache Lines & gVisor `SO_REUSEPORT`

1. **31-Byte `PSHMNAMLEN` Limit**: macOS XNU (and the Linux fallback when `memfd_create` fails) rejects `shm_open` names longer than 31 bytes (including `/`) with `EINVAL`. [`shm.rs`](../../../../src/rs/vertebra-core/src/shm.rs)[^src-vertebra-core-src-shm-rs] formats names as `/vtb-{pid:x}-{seq:x}-{attempt:x}` and enforces `validate_shm_name` / `validate_name`. Orphaned `/dev/shm/vtb-*` segments from interrupted server runs can be removed with `rm -f /dev/shm/vtb-*`.
2. **Inherited Notifier & memfd Descriptors**: On non-Linux Unix (`pipe(2)`), child workers must inherit **both** `read_fd` (`VERTEBRA_REQ_NOTIFY_FD`) and `write_fd` (`VERTEBRA_REQ_NOTIFY_WRITE_FD`) via [`Notifier::from_raw_fds`](../../../../src/rs/vertebra-core/src/notify.rs)[^src-vertebra-core-src-notify-rs]. On Linux, `eventfd` (`EFD_NONBLOCK`, no `EFD_CLOEXEC`) and `memfd` (`MFD_CLOEXEC`, cleared via `make_inheritable` right before spawning workers) remain open across `exec`. On Windows, [`Notifier`](../../../../src/rs/vertebra-core/src/notify.rs) creates an inheritable manual-reset Win32 Event handle (`CreateEventW`), reconstructed in child workers via `Notifier::from_raw_handle`.
3. **`__ulock_wait` with `UL_COMPARE_AND_WAIT_SHARED` and `ULF_NO_ERRNO` (`0x0100_0000`)**: On macOS ([`macos.rs`](../../../../src/rs/vertebra-core/src/platform/macos.rs)[^src-vertebra-core-src-platform-macos-rs]), unconditional `__ulock_wait` returns `rc >= 0` on success and `-errno` on failure (`-ETIMEDOUT` $\to$ timeout; `-EINTR`/`-EAGAIN`/`-EFAULT` $\to$ retry; `-ENOENT` on `__ulock_wake` $\to$ no waiters). Every wait, timed wait, and wake uses `UL_COMPARE_AND_WAIT_SHARED` (3), which keys the wait on the physical page. The private `UL_COMPARE_AND_WAIT` (1) keys it on the calling process's address space, so a wake from the ingress never reaches a worker parked on a shared ring and streamed responses hang; the cross-process wake test in `sync.rs` guards it.
4. **Apple Silicon 128-Byte Cache Lines**: [`CacheLine<T>`](../../../../src/rs/vertebra-core/src/buffer.rs)[^src-vertebra-core-src-buffer-rs] uses 128-byte alignment on `aarch64` macOS and 64-byte alignment elsewhere.
5. **gVisor Sandbox & POSIX-Only `SO_REUSEPORT` Constraint**: [`server::bind_listener`](../../../../src/rs/vertebra-http/src/server.rs)[^src-vertebra-http-src-server-rs] sets `SO_REUSEADDR`, `SO_REUSEPORT`, and `TCP_NODELAY` so multi-worker `EmbeddedSupervisor` processes bind independent accept loops on the same port. `EmbeddedSupervisor` `SO_REUSEPORT` remains POSIX-only (Windows multi-worker servers run under `Topology::Shm`), and container sandboxes (such as gVisor) that reject a second `listen()` on a `SO_REUSEPORT` socket with `EADDRINUSE` require running multi-worker `SO_REUSEPORT` benchmarks on a native host kernel.
6. **Windows Named SHM, `%TEMP%\vtb-*` Overflow, and Named Pipe Attachment**: On Windows, [`shm.rs`](../../../../src/rs/vertebra-core/src/shm.rs)[^src-vertebra-core-src-shm-rs] backs named segments with `CreateFileMappingW` / `OpenFileMappingW` (`Local\...`) and `MapViewOfFile`, and backs `create_overflow_region` and `SharedQueue` overflow payloads with `%TEMP%\vtb-*` files. [`broker_attach.rs`](../../../../src/rs/vertebra-core/src/broker_attach.rs)[^src-vertebra-core-src-broker-attach-rs] exposes Named Pipes (`\\.\pipe\vtb-attach-*`) with a current-user-SID DACL, constant-time secret check, `DuplicateHandle` transfer, and `BrokerAttachClient.close_handle` cleanup. `x86_64-pc-windows-msvc` cross-compiles cleanly with `-D warnings`, while live Windows runtime SHM execution is verified on `windows-latest` CI (`ci-full.yml` `test-windows`) rather than Linux workstations.

## 4. Container `/dev/shm` Sizing, `memfd_create` Primary Rings & `/tmp/vtb-*` Overflow Fallback (`shm.rs`, `tiered_ring.rs`, `ring_pair.rs`, `codec.rs`)

- **Container `/dev/shm` (`64 MiB` Default) vs `memfd_create` and `/tmp/vtb-*` Overflow**: Docker and Kubernetes default `/dev/shm` to `64 MiB`, whereas Cloud Run and AWS Lambda size in-memory filesystems proportionally to instance memory. On Linux, primary `RingPair` rings use `memfd_create` (`ShmRegion::create`, backed by general cgroup anonymous RAM rather than `/dev/shm`), and [`RingPairConfig::for_environment(worker_count)`](../../../../src/rs/vertebra-core/src/transport/ring_pair.rs) automatically selects `RingPairConfig::default()` (`46 MiB/worker`: `16 MiB` request ring + `30 MiB` `TieredRingConfig::default()`) or `RingPairConfig::compact()` (`12 MiB/worker`: `4 MiB` request ring + `8 MiB` `TieredRingConfig::compact()`) based on `VERTEBRA_SHM_PROFILE`, cgroup `memory.max`, or `/dev/shm` capacity. For oversized single requests (`> 64 KiB`, `VQOV`) and responses (`> 2 MiB`, `VROV`), [`ShmRegion::create_overflow_region`](../../../../src/rs/vertebra-core/src/shm.rs) probes `/dev/shm` free capacity (`statvfs` >= `2 × size + 8 MiB` headroom) and automatically falls back to `/tmp/vtb-*` (`create_file_backed`, or immediately when `VERTEBRA_OVERFLOW_BACKEND=tmp`).
- **Right-Sized Default Tiers (`>= BatchLimit`) & Dynamic `from_env` Slot Calculation**: [`TieredRingConfig::default()`](../../../../src/rs/vertebra-core/src/tiered_ring.rs)[^src-vertebra-core-src-tiered-ring-rs] allocates `small` `4 KiB × 512` (`511` usable slots, well above `BatchLimit = 64` so a full 64-response batch never parks mid-flush), `medium` `32 KiB × 128`, `large` `256 KiB × 32`, and `xlarge` `2 MiB × 8` (`30 MiB` per direction). `RingPair::from_env` reconstructs `request_slots` and each response tier's `slot_count` from `VERTEBRA_REQ_RING_SIZE` and `VERTEBRA_RESP_RING_{SMALL,MEDIUM,LARGE,XLARGE}_SIZE` via `RingLayout::slots_from_total_size` so child workers attach to both `default` and `compact` ring geometries.
- A `VRE2` frame stores its `u16` flags at byte offset 14. The same 24-byte header travels on every response tier and inside the region named by a `VROV` overflow descriptor. `ResponseData::parse_frame` rejects legacy `VRES` and `VRSF` frames [^src-vertebra-core-src-transport-ring-pair-rs].
- Decode response flags with `ipc::FLAG_*`. Bits 6 and 7 denote `FLAG_SSE_PUBLISH` and `FLAG_SSE_ATTACH` [^src-vertebra-core-src-ipc-rs]. In the separate `u32` request batch flags, `CompressionCodec::from_flags` reads those bits only when `flags::COMPRESSED` is set [^src-vertebra-core-src-protocol-mod-rs][^src-vertebra-core-src-protocol-codec-rs].

## 5. Route matching and mount precedence

- Ingress re-exports the core router and `PyRouter.resolve` calls `Router::resolve_str`. `normalize_request_path` collapses repeated slashes and folds trailing slashes for lookup. `make_handler_id` uses FNV-1a for handler identity [^src-vertebra-http-src-routing-rs][^py-router][^handler-id].
- `normalize_typed_path` converts `:name`, `*name`, `{name:type}` and `{name:path}` into `matchit` segment or catch-all syntax. Mount prefixes have separate rules. `/tenants/{tenant_id:int}` captures an integer segment. `compile_mount` rejects catch-alls such as `{rest:path}` and `{*rest}`. `sort_mounts` prioritizes static segment count, depth, static prefixes and static byte length, then registration order [^src-vertebra-core-src-router-rs].

Provenance sources: [^src-vertebra-http-src-dispatcher-shm-rs].

[^src-vertebra-core-src-bridge-rs]: `src/rs/vertebra-core/src/bridge/mod.rs` — Rust implementation module (src/rs/vertebra-core/src/bridge/mod.rs).
[^src-vertebra-core-src-channel-rs]: `src/rs/vertebra-core/src/channel/mod.rs` — Rust implementation module (src/rs/vertebra-core/src/channel/mod.rs).
[^src-vertebra-core-src-ipc-rs]: `src/rs/vertebra-core/src/ipc.rs` — Rust implementation module (src/rs/vertebra-core/src/ipc.rs).
[^src-vertebra-core-src-shm-rs]: `src/rs/vertebra-core/src/shm.rs` — Rust implementation module (src/rs/vertebra-core/src/shm.rs).
[^src-vertebra-core-src-broker-attach-rs]: `src/rs/vertebra-core/src/broker_attach.rs` — Rust broker attachment module (UDS `SCM_RIGHTS` and Windows Named Pipes).
[^src-vertebra-core-src-notify-rs]: `src/rs/vertebra-core/src/notify.rs` — Rust implementation module (src/rs/vertebra-core/src/notify.rs).
[^src-vertebra-core-src-buffer-rs]: `src/rs/vertebra-core/src/buffer.rs` — Rust implementation module (src/rs/vertebra-core/src/buffer.rs).
[^src-vertebra-core-src-platform-macos-rs]: `src/rs/vertebra-core/src/platform/macos.rs` — Rust implementation module (src/rs/vertebra-core/src/platform/macos.rs).
[^src-vertebra-core-src-tiered-ring-rs]: `src/rs/vertebra-core/src/tiered_ring.rs` — Rust implementation module (src/rs/vertebra-core/src/tiered_ring.rs).
[^src-vertebra-core-src-transport-ring-pair-rs]: `src/rs/vertebra-core/src/transport/ring_pair.rs` — Rust implementation module (src/rs/vertebra-core/src/transport/ring_pair.rs).
[^src-vertebra-core-src-protocol-mod-rs]: `src/rs/vertebra-core/src/protocol/mod.rs` — Rust implementation module (src/rs/vertebra-core/src/protocol/mod.rs).
[^src-vertebra-core-src-protocol-codec-rs]: `src/rs/vertebra-core/src/protocol/codec.rs` — Rust implementation module (src/rs/vertebra-core/src/protocol/codec.rs).
[^src-vertebra-core-src-router-rs]: `src/rs/vertebra-core/src/router.rs` — Rust implementation module (src/rs/vertebra-core/src/router.rs).
[^src-vertebra-http-src-backpressure-rs]: `src/rs/vertebra-http/src/backpressure.rs` — Rust implementation module (src/rs/vertebra-http/src/backpressure.rs).
[^src-vertebra-http-src-server-rs]: `src/rs/vertebra-http/src/server.rs` — Rust implementation module (src/rs/vertebra-http/src/server.rs).
[^src-vertebra-http-src-routing-rs]: `src/rs/vertebra-http/src/routing.rs` — Rust implementation module (src/rs/vertebra-http/src/routing.rs).
[^src-vertebra-http-src-dispatcher-shm-rs]: `src/rs/vertebra-http/src/dispatcher/shm.rs` — Rust implementation module (src/rs/vertebra-http/src/dispatcher/shm.rs).
[^py-router]: `src/rs/vertebra-py/src/router.rs::PyRouter` — Python binding to the shared Rust router.
[^handler-id]: `src/py/vertebra/server/routing/paths.py::make_handler_id` — FNV-1a handler identity.
