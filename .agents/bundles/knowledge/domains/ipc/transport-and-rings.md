---
type: Guide
title: "Rust IPC, Shared Memory & Ring Transport Domain"
description: "Symbol map of the vertebra-core and vertebra-py types that make up the shared-memory regions, rings, batch transport, and PyO3 transport API."
status: stable
tags:
  - domains
  - ipc
  - shared-memory
  - ring-buffer
  - rust
generated:
  by: flow/0.26.0
  at: "2026-11-04T04:33:00Z"
verified:
  - by: agent:bb-learn
    at: "2026-12-27T17:45:00Z"
    commit: "e75b06428"
  - by: agent:bb-executor
    at: "2026-12-23T17:12:00Z"
    commit: "8bfee76b0"
  - by: agent:flow-executor
    at: "2026-12-13T16:59:04Z"
    commit: d64def3b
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
  - id: submit-policy
    resource: repo:src/rs/vertebra-py/src/transport/submit.rs::submit_bridge_responses
    title: Inline submission threshold and blocking ring fallback
  - id: src-vertebra-core-src-lib-rs
    resource: repo:src/rs/vertebra-core/src/lib.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/lib.rs)"
  - id: src-vertebra-core-src-shm-rs
    resource: repo:src/rs/vertebra-core/src/shm.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/shm.rs)"
  - id: src-vertebra-core-src-buffer-rs
    resource: repo:src/rs/vertebra-core/src/buffer.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/buffer.rs)"
  - id: src-vertebra-core-src-channel-rs
    resource: repo:src/rs/vertebra-core/src/channel/mod.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/channel/mod.rs)"
  - id: src-vertebra-core-src-notify-rs
    resource: repo:src/rs/vertebra-core/src/notify.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/notify.rs)"
  - id: src-vertebra-core-src-sync-rs
    resource: repo:src/rs/vertebra-core/src/sync.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/sync.rs)"
  - id: src-vertebra-core-src-ipc-rs
    resource: repo:src/rs/vertebra-core/src/ipc.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/ipc.rs)"
  - id: src-vertebra-core-src-protocol-mod-rs
    resource: repo:src/rs/vertebra-core/src/protocol/mod.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/protocol/mod.rs)"
  - id: src-vertebra-core-src-protocol-codec-rs
    resource: repo:src/rs/vertebra-core/src/protocol/codec.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/protocol/codec.rs)"
  - id: src-vertebra-core-src-transport-mod-rs
    resource: repo:src/rs/vertebra-core/src/transport/mod.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/transport/mod.rs)"
  - id: src-vertebra-core-src-transport-ring-pair-rs
    resource: repo:src/rs/vertebra-core/src/transport/ring_pair.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/transport/ring_pair.rs)"
  - id: src-vertebra-core-src-tiered-ring-rs
    resource: repo:src/rs/vertebra-core/src/tiered_ring.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/tiered_ring.rs)"
  - id: src-vertebra-core-src-bridge-rs
    resource: repo:src/rs/vertebra-core/src/bridge/mod.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/bridge/mod.rs)"
  - id: src-vertebra-py-src-transport-rs
    resource: repo:src/rs/vertebra-py/src/transport/mod.rs
    title: "Rust implementation module (src/rs/vertebra-py/src/transport/mod.rs)"
  - id: src-vertebra-py-src-request-rs
    resource: repo:src/rs/vertebra-py/src/request.rs
    title: "Rust implementation module (src/rs/vertebra-py/src/request.rs)"
  - id: src-vertebra-core-src-broker-rs
    resource: repo:src/rs/vertebra-core/src/broker/mod.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/broker/mod.rs)"
  - id: src-vertebra-py-src-broker-rs
    resource: repo:src/rs/vertebra-py/src/broker.rs
    title: "Rust implementation module (src/rs/vertebra-py/src/broker.rs)"
  - id: src-vertebra-py-src-webtransport-rs
    resource: repo:src/rs/vertebra-py/src/webtransport.rs
    title: "Rust implementation module (src/rs/vertebra-py/src/webtransport.rs)"
---

# Rust IPC, Shared Memory & Ring Transport Domain

<!-- truth: start -->
- `vertebra-core` owns shared-memory regions (`ShmRegion`), ring layouts (`ShmHeader`, `SpscRing`, `MpmcRing`), `RingPair` / `TieredRingSet`, `BatchBridge`, and cross-platform `Notifier` / `WaitWord` primitives.
- `vertebra-py` (`transport/mod.rs`) binds workers to `BatchBridge` (`inprocess`) or `RingPair::from_env` (`shm`) [^src-vertebra-py-src-transport-rs].
- `get_batch` detaches while waiting. `submit_batch_raw` handles small responses inline. It detaches for larger payloads and when a full SHM ring requires a blocking send [^submit-policy].
<!-- truth: end -->

Where each IPC type lives and what it owns. Behavior, Dekker sleep/wake handshakes, and memory orderings are detailed in [Ring Buffers & Shared Memory](../../architecture/ipc/ring-buffers-and-shm.md) and [Tiered Rings & Batch Bridge](../../architecture/ipc/tiered-rings-and-batch-bridge.md).

## Regions & Rings (`vertebra-core`)

| Symbol | Module | Responsibility |
|---|---|---|
| [`ShmRegion`](../../../../../src/rs/vertebra-core/src/shm.rs)[^src-vertebra-core-src-shm-rs], `ShmHandle`, `ShmError`, `ShmOwnerHeader`, `ShmCapsule`, `NamedAttach` | `shm` | Mapped region from `memfd_create` (Linux), `shm_open` (`/vtb-*`, Unix fallback), `/tmp/vtb-*` file-backed overflow (`create_file_backed`), or a Windows section; `create`, `map`, `from_fd`, `create_named`, `open_named`, `open_or_create_named`, `create_overflow_region`. |
| [`ShmHeader`](../../../../../src/rs/vertebra-core/src/buffer.rs)[^src-vertebra-core-src-buffer-rs], `CacheLine<T>`, `RegionState`, `MAGIC`, `ABI_VERSION` (`3`) | `buffer` | `#[repr(C)]` region header with compile-time size (`1152`/`640`) and alignment assertions: metadata, `generation`, `state` (`RegionState::Ready`), cache-line-wrapped `read_head`/`write_head`, wait words, Dekker `consumer_sleeping`, and `active_flags`. |
| `RingLayout`, `ChannelMode`, `SlotHeader` | `buffer` | Checked header/sequence/slot offsets (`RingLayout::try_new` via `checked_mul`/`checked_add`, `RingLayout::new`, `slots_from_total_size` inverse layout calculation, and `CacheLine<AtomicU64>`-padded MPMC sequence words); 8-byte per-slot `{ len, flags }`. |
| [`SpscRing`](../../../../../src/rs/vertebra-core/src/channel/mod.rs)[^src-vertebra-core-src-channel-rs], `SlotView`, `RingStats` | `channel` | Single-producer ring with checked `attach`/`from_region` layout validation, slot-length bounds checks on `read_slot_to_vec` and views, generation-synchronized cached remote heads, fast-empty `try_recv_view`, zero-copy `try_send_with` / `drain_with`, Dekker sleep helpers (`prepare_sleep`, `cancel_sleep`, `should_notify_and_clear`), bounded `Backoff` spin before `park_send`, and futex-style waits. |
| `MpmcRing`, `MpmcSlotView`, `ChannelError` | `channel` | Vyukov bounded MPMC ring with checked `attach`/`from_region` alignment/bounds validation and cache-line-padded sequence slots; zero-copy `try_send_with`, borrowed `MpmcSlotView` reads (`try_recv_view`), and error variants (`Full`, `Empty`, `PayloadTooLarge`, `BufferTooSmall`, `CorruptedSlot`, `CorruptedSegment`, `SlotBorrowed`, `NotReady`, `InvalidLayout`, `Shm`, `Sync`). Used as the SHM request ring. |
| [`ShmLeaseTable`](../../../../../src/rs/vertebra-core/src/broker/lease/mod.rs), [`ShmStatementCache`](../../../../../src/rs/vertebra-core/src/broker/statement_cache.rs), [`BrokerError`](../../../../../src/rs/vertebra-core/src/broker/mod.rs)[^src-vertebra-core-src-broker-rs] | `broker` | Shared-memory connection lease table (`SHM_PUBSUB_CHANNEL` channel support) and 4-way statement cache (`insert` bounded at `MAX_STUCK_SPINS = 2048` for crashed-writer odd seqlock recovery); `checked_aligned_section` returns `BrokerError::MisalignedRegion { offset, align }` or `RegionTooSmall`. |
| [`Notifier`](../../../../../src/rs/vertebra-core/src/notify.rs)[^src-vertebra-core-src-notify-rs], `AsyncCompletionQueue`, `SyncCompletionQueue` | `notify` | Inheritable wakeup primitive (`eventfd(0, EFD_NONBLOCK)` on Linux, non-blocking pipe on other Unix, `WaitOnAddress` atomic word on Windows) plus coalesced completion queues. |
| [`sync`](../../../../../src/rs/vertebra-core/src/sync.rs)[^src-vertebra-core-src-sync-rs] functions and types | `sync` | `wait_on_address`, `wait_on_address_timeout`, `wake_one`, `wake_all`, `WaitWord`, `SyncError`. |

## Frames & Flags

| Symbol | Module | Responsibility |
|---|---|---|
| [`FLAG_*` (`u16`), `PUBSUB_STREAM_ID`, `encode_pubsub_message`, `decode_pubsub_message`](../../../../../src/rs/vertebra-core/src/ipc.rs)[^src-vertebra-core-src-ipc-rs] | `ipc` | Stream frame flags (`FLAG_STREAMING`, `FLAG_FINAL`, `FLAG_ERROR`, `FLAG_HEADERS_SENT`, `FLAG_TRAILERS`, `FLAG_SSE_PUBLISH`, `FLAG_SSE_ATTACH`) and pub/sub message codec. |
| [`flags`](../../../../../src/rs/vertebra-core/src/protocol/mod.rs)[^src-vertebra-core-src-protocol-mod-rs] | `protocol` | `u32` protocol flags (`NONE`, `PRIORITY`, `COMPRESSED`, `FIRE_AND_FORGET`, `BATCH`, `OK`, `ERROR`, `SHM_OVERFLOW`, `TLS`); bits 6-7 belong to `CompressionCodec` when `COMPRESSED` is set, and bits 8-9 are retired. |
| [`CompressionCodec`](../../../../../src/rs/vertebra-core/src/protocol/codec.rs)[^src-vertebra-core-src-protocol-codec-rs] | `protocol::codec` | `None`/`Lz4`/`Zstd`, encoded as `flags::COMPRESSED` plus bits 6-7; applied per sealed batch slab. |
| `RESPONSE_FRAME_MAGIC`, `RESPONSE_HEADER_SIZE`, `ResponseData`, `ResponseFrameView` | `transport::ring_pair` | `ResponseData::parse_frame` reads the 24-byte `VRE2` header for unary and streaming responses. `drain_frames_with` exposes the flags and borrowed headers and body. |

## Composite Transports

| Symbol | Module | Responsibility |
|---|---|---|
| [`Transport`, `Backend`, `InProcessRequest`, `TransportError`](../../../../../src/rs/vertebra-core/src/transport/mod.rs)[^src-vertebra-core-src-transport-mod-rs] | `transport` | Unified API over `Backend::InProcess` (`BatchBridge`) and `Backend::SharedMemory(Arc<RingPair>)`: `poll_batch`, `poll_batch_async`, `send_response`, `send_response_blocking`, `send_stream_frame`, `send_stream_frame_blocking`, Dekker sleep/wake helpers, and `TransportError` (`ArenaFull`, `SlabFull`, `EmptyBatch`, `Disconnected`, `RingFull`, `ResponseTooLarge`, `DeserializeFailed`, `CorruptSegment`). |
| `TransportNode`, `BatchSnapshot`, `ShmSlotHolder`, `ShmBatchWriter`, `REQUEST_OVERFLOW_MAGIC` (`VQOV`) | `transport` | Request descriptors, zero-copy `BatchSnapshot` backings (`Slab`, `InProcess(Vec<InProcessRequest>)`, `ShmSlot(ShmSlotHolder::Mpmc(MpmcSlotView) \| Spsc(SlotView) \| Overflow)` with depth-1 overflow cap and eager `decompress_slab`), compact binary header codec (`encode_headers_compact`, `iter_raw_headers`), and SHM batch/overflow serializer. |
| [`RingPair`, `RingPairConfig`, `RingPairFds`, `RingPairError`, `TieredRingSet`, `RESPONSE_OVERFLOW_MAGIC` (`VROV`)](../../../../../src/rs/vertebra-core/src/transport/ring_pair.rs)[^src-vertebra-core-src-transport-ring-pair-rs] | `transport::ring_pair` | Per-worker request `MpmcRing` + four-tier response `SpscRing`s + notifiers (`RingPairConfig::default` `46 MiB/worker`, `compact` `12 MiB/worker`, `for_environment(worker_count)`); active-tier bitmask ordering (`mark_tier_active` after `write_head` + `has_non_small_data()`), Dekker `prepare_request_sleep`/`prepare_response_sleep`, `VROV` overflow region transfer, and zero-copy `drain_with` / `drain_frames_with`. |
| [`TieredRingConfig`, `RingTier`](../../../../../src/rs/vertebra-core/src/tiered_ring.rs)[^src-vertebra-core-src-tiered-ring-rs] | `tiered_ring` | Default tier geometry (`small` 4 KiB×512, `medium` 32 KiB×128, `large` 256 KiB×32, `xlarge` 2 MiB×8; ~30 MiB total), `compact()` geometry (`8 MiB` total), and `select_tier`. |
| [`BatchBridge`, `ConsumerSlotGuard`, `BridgeResponse`, `ResponseSink`, `BatchResponseSink`, `StreamSink`, `ResponseStreamFrame`, `StreamDelivery`, `PubSubSink`, `WebTransportSink`, `WebTransportSessionOps`, `WebTransportStreamOps`, `WebTransportRecvStreamOps`, `WebTransportSendStreamOps`, `WebTransportBridgeError`](../../../../../src/rs/vertebra-core/src/bridge/mod.rs)[^src-vertebra-core-src-bridge-rs] | `bridge` | Lock-free unbounded in-process transport for `Topology::Embedded` with zero-copy `submit_inprocess_batch`, `BridgeResponse { request_id, status, headers_raw, body }`, direct `BatchResponseSink`/`ResponseSink`/`StreamSink`/`PubSubSink`/`WebTransportSink` callbacks, `SHM_PUBSUB_CHANNEL` (framed by `ipc::encode_pubsub_message` with `CHAN_MAX_PAYLOAD_BYTES`), and per-consumer Dekker request `Notifier` entries with `sleeping_count` and `notify_all_sleeping`. |

[`lib.rs`](../../../../../src/rs/vertebra-core/src/lib.rs)[^src-vertebra-core-src-lib-rs] re-exports `BatchBridge`, `BridgeResponse`, `ResponseSink`, `ResponseStreamFrame`, `StreamDelivery`, `StreamSink`, `WriteRequest`, `MpmcSlotView`, `SlotView`, `CacheLine`, `Notifier`, `AsyncCompletionQueue`, `SyncCompletionQueue`, `RingPair`, `TieredRingSet`, `BatchSnapshot`, `InProcessRequest`, `TransportError`, `TransportNode`, and the `broker` / `broker_attach` types at the crate root.

## PyO3 Transport API (`vertebra._vertebra`)

| Symbol | Source | Responsibility |
|---|---|---|
| [`RequestBatch`, `RequestBatchIterator`](../../../../../src/rs/vertebra-py/src/request.rs)[^src-vertebra-py-src-request-rs] | `request.rs` | Sequence view over `Arc<BatchSnapshot>` yielding lazy `Request` proxies (implementing PEP 688 `__buffer__` / anchored `body_view`). |
| [`init_transport`](../../../../../src/rs/vertebra-py/src/transport/mod.rs)[^src-vertebra-py-src-transport-rs] | `transport/mod.rs` | `mode="inprocess"` (default) attaches `BatchBridge`; `mode="shm"` attaches `RingPair::from_env`. |
| `get_batch`, `try_get_batch` | `transport/mod.rs` | Blocking poll with the GIL released, or non-blocking SHM / `BatchBridge` poll. |
| `submit_batch_raw` | `transport/submit.rs` | Accepts `Response` objects and three- or four-element response tuples in the same batch. The embedded bridge can transfer owned buffers. SHM writes a frame to the ring. |
| `submit_stream_frame`, `max_stream_frame_payload` | `transport/stream.rs` | Split a stream into bounded frames. All SHM chunks use the xlarge tier to preserve ordering. |
| `get_request_notify_fd`, `clear_request_notification`, `prepare_request_sleep`, `cancel_request_sleep` | `transport/mod.rs` | Expose the per-thread request notifier FD and Dekker `SeqCst` sleep/wake handshake for `loop.add_reader` polling across SHM and per-consumer Embedded workers (returning `-1` when entries are exhausted, during TLS teardown, or on non-Unix). |
| [`pubsub_publish`](../../../../../src/rs/vertebra-py/src/broker.rs)[^src-vertebra-py-src-broker-rs] | `broker.rs` | Publishes `(topic, payload, idempotency_key)` through `BatchBridge::publish_pubsub` (`Embedded`) or `SHM_PUBSUB_CHANNEL` on `ShmLeaseTable` (`Shm`). |
| [`WebTransportSession`, `WebTransportStream`, `WebTransportRecvStream`, `WebTransportSendStream`, `register_webtransport_handler`](../../../../../src/rs/vertebra-py/src/webtransport.rs)[^src-vertebra-py-src-webtransport-rs] | `webtransport.rs` & `webtransport_shm.rs` | Async Python session, bidirectional stream, and unidirectional stream wrappers bridging both `BatchBridge` (`Embedded`) and `WEBTRANSPORT_HANDLER_ID` SHM worker streams (`Shm`). |

[^src-vertebra-core-src-lib-rs]: `src/rs/vertebra-core/src/lib.rs` — Rust implementation module (src/rs/vertebra-core/src/lib.rs).
[^src-vertebra-core-src-shm-rs]: `src/rs/vertebra-core/src/shm.rs` — Rust implementation module (src/rs/vertebra-core/src/shm.rs).
[^src-vertebra-core-src-buffer-rs]: `src/rs/vertebra-core/src/buffer.rs` — Rust implementation module (src/rs/vertebra-core/src/buffer.rs).
[^src-vertebra-core-src-channel-rs]: `src/rs/vertebra-core/src/channel/mod.rs` — Rust implementation module (src/rs/vertebra-core/src/channel/mod.rs).
[^src-vertebra-core-src-notify-rs]: `src/rs/vertebra-core/src/notify.rs` — Rust implementation module (src/rs/vertebra-core/src/notify.rs).
[^src-vertebra-core-src-sync-rs]: `src/rs/vertebra-core/src/sync.rs` — Rust implementation module (src/rs/vertebra-core/src/sync.rs).
[^src-vertebra-core-src-ipc-rs]: `src/rs/vertebra-core/src/ipc.rs` — Rust implementation module (src/rs/vertebra-core/src/ipc.rs).
[^src-vertebra-core-src-protocol-mod-rs]: `src/rs/vertebra-core/src/protocol/mod.rs` — Rust implementation module (src/rs/vertebra-core/src/protocol/mod.rs).
[^src-vertebra-core-src-protocol-codec-rs]: `src/rs/vertebra-core/src/protocol/codec.rs` — Rust implementation module (src/rs/vertebra-core/src/protocol/codec.rs).
[^src-vertebra-core-src-transport-mod-rs]: `src/rs/vertebra-core/src/transport/mod.rs` — Rust implementation module (src/rs/vertebra-core/src/transport/mod.rs).
[^src-vertebra-core-src-transport-ring-pair-rs]: `src/rs/vertebra-core/src/transport/ring_pair.rs` — Rust implementation module (src/rs/vertebra-core/src/transport/ring_pair.rs).
[^src-vertebra-core-src-tiered-ring-rs]: `src/rs/vertebra-core/src/tiered_ring.rs` — Rust implementation module (src/rs/vertebra-core/src/tiered_ring.rs).
[^src-vertebra-core-src-bridge-rs]: `src/rs/vertebra-core/src/bridge/mod.rs` — Rust implementation module (src/rs/vertebra-core/src/bridge/mod.rs).
[^src-vertebra-py-src-transport-rs]: `src/rs/vertebra-py/src/transport/mod.rs` — Rust implementation module (src/rs/vertebra-py/src/transport/mod.rs).
[^src-vertebra-py-src-request-rs]: `src/rs/vertebra-py/src/request.rs` — Rust implementation module (src/rs/vertebra-py/src/request.rs).
[^src-vertebra-core-src-broker-rs]: `src/rs/vertebra-core/src/broker/mod.rs` — Rust implementation module (src/rs/vertebra-core/src/broker/mod.rs).
[^src-vertebra-py-src-broker-rs]: `src/rs/vertebra-py/src/broker.rs` — Rust implementation module (src/rs/vertebra-py/src/broker.rs).
[^src-vertebra-py-src-webtransport-rs]: `src/rs/vertebra-py/src/webtransport.rs` — Rust implementation module (src/rs/vertebra-py/src/webtransport.rs).
[^submit-policy]: `src/rs/vertebra-py/src/transport/submit.rs` — Inline and detached response submission.
