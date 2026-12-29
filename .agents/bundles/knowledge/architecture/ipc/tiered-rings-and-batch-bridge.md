---
type: Guide
title: "Tiered Rings & In-Process Batch Bridge"
description: "RingPair unary and ordered stream framing, TieredRingSet size classes, and bounded in-process and SHM response delivery."
status: stable
tags:
  - architecture
  - ipc
  - tiered-rings
  - batch-bridge
  - rust
generated:
  by: flow/0.26.0
  at: "2026-12-12T01:56:52Z"
verified:
  - by: agent:bb-learn
    at: "2026-12-27T17:45:00Z"
    commit: "e75b06428"
  - by: agent:flow-docs
    at: '2026-12-13T15:48:03Z'
    commit: 30416beb
  - by: agent:flow-learn
    at: "2026-12-12T01:56:52Z"
    commit: 565e5a797
  - by: agent:flow-setup
    at: "2026-11-27T22:10:00Z"
    commit: f3b624a2
  - by: agent:flow-executor
    at: "2026-11-13T06:06:00Z"
    commit: 05d88d00
  - by: agent:flow-setup
    at: "2026-11-12T23:30:00Z"
    commit: 18baadcd
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
  - by: agent:flow-setup
    at: "2026-11-04T04:33:00Z"
    commit: f741701
sources:
  - id: wire-node
    resource: repo:src/rs/vertebra-core/src/transport/node.rs::TransportNode
    title: Request descriptor and method tags
  - id: wire-frame
    resource: repo:src/rs/vertebra-core/src/transport/ring_pair/tiered.rs::RESPONSE_FRAME_MAGIC
    title: Response encoding and overflow handling
  - id: wire-events
    resource: repo:src/rs/vertebra-core/src/bridge/mod.rs::BatchBridge
    title: Embedded sinks and SHM discovery events
  - id: router-core
    resource: repo:src/rs/vertebra-core/src/router.rs::Router
    title: Request path and mount matching
  - id: wire-streams
    resource: repo:src/rs/vertebra-py/src/transport/stream.rs::submit_stream_frame
    title: Stream delivery
  - id: src-vertebra-http-src-dispatcher-streams-rs
    resource: repo:src/rs/vertebra-http/src/dispatcher/streams.rs
    title: Bounded response stream registry and worker lifecycle cleanup
  - id: src-vertebra-core-src-transport-mod-rs
    resource: repo:src/rs/vertebra-core/src/transport/mod.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/transport/mod.rs)"
  - id: src-vertebra-http-src-routing-rs
    resource: repo:src/rs/vertebra-core/src/router.rs
    title: "Native router and RouteMatch::encoded_params (src/rs/vertebra-core/src/router.rs)"
  - id: src-vertebra-core-src-transport-ring-pair-rs
    resource: repo:src/rs/vertebra-core/src/transport/ring_pair.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/transport/ring_pair.rs)"
  - id: src-vertebra-core-src-tiered-ring-rs
    resource: repo:src/rs/vertebra-core/src/tiered_ring.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/tiered_ring.rs)"
  - id: src-vertebra-core-src-bridge-rs
    resource: repo:src/rs/vertebra-core/src/bridge/mod.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/bridge/mod.rs)"
  - id: src-vertebra-core-src-protocol-codec-rs
    resource: repo:src/rs/vertebra-core/src/protocol/codec.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/protocol/codec.rs)"
  - id: src-vertebra-py-src-transport-rs
    resource: repo:src/rs/vertebra-py/src/transport/mod.rs
    title: "Rust implementation module (src/rs/vertebra-py/src/transport/mod.rs)"
  - id: src-vertebra-http-src-dispatcher-shm-reader-rs
    resource: repo:src/rs/vertebra-http/src/dispatcher/shm_reader.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/dispatcher/shm_reader.rs)"
  - id: src-vertebra-core-src-channel-mpmc-rs
    resource: repo:src/rs/vertebra-core/src/channel/mpmc.rs::MpmcRing
    title: "Waiter-gated MPMC futex counters and zero-alloc try_recv_batch"
  - id: src-vertebra-core-src-transport-control-rs
    resource: repo:src/rs/vertebra-core/src/transport/ring_pair/control.rs::ClosedStreamRing
    title: "Mutex-serialized SPSC control ring for closed-stream notices"
  - id: src-vertebra-py-src-webtransport-rs
    resource: repo:src/rs/vertebra-py/src/webtransport.rs
    title: "Rust implementation module (src/rs/vertebra-py/src/webtransport.rs)"
---

# Tiered Rings & In-Process Batch Bridge

<!-- truth: start -->
- `BatchSnapshot` backs zero-copy requests across `Vec<InProcessRequest>` (carrying `http::uri::PathAndQuery` directly), borrowed SHM slots (`MpmcSlotView`/`SlotView`), and depth-1 `VQOV`/`VROV` overflow segments, decompressing `flags::COMPRESSED` slabs eagerly (`TransportError::CorruptSegment` on corrupt or nested segments).
- `TieredRingSet` routes unary responses by size; all `VRE2` stream frames share the `xlarge` `SpscRing` so mixed chunk sizes cannot reorder a stream [^src-vertebra-core-src-transport-ring-pair-rs].
- `BatchBridge` delivers batched unary replies through `BatchResponseSink` (with owned `Vec<u8>` handoff via `ResponseSubmitter::submit_batch_flushed`), single replies through `ResponseSink`, `ResponseStreamFrame`s through `StreamSink`, pub/sub events through `PubSubSink`, and embedded WebTransport sessions through `WebTransportSink` [^src-vertebra-core-src-bridge-rs] [^src-vertebra-http-src-dispatcher-streams-rs] [^src-vertebra-py-src-transport-rs].
- Python exposes `submit_stream_frame` and `max_stream_frame_payload` for chunked `VRE2` delivery across ASGI, RSGI, and native streaming handlers [^src-vertebra-py-src-transport-rs].
- Unary and streaming responses share a 24-byte `VRE2` header. The little-endian fields are magic (`u32`), correlation ID (`u64`), status and flags (`u16` each), then header and body lengths (`u32` each) [^wire-frame].
- The consumer always polls `small` and reads `active_tier_mask` under a post-write `SeqCst` handshake for larger tiers [^wire-frame].
- SPSC and MPMC rings gate futex wakeups behind waiter counters, `MpmcRing::try_recv_batch` returns an empty `Vec` without allocating when idle, and `ClosedStreamRing` serializes control-ring drains under a mutex [^src-vertebra-core-src-channel-mpmc-rs][^src-vertebra-core-src-transport-control-rs].
<!-- truth: end -->

Both runtime topologies move requests as `BatchSnapshot` values. Embedded mode passes `InProcessRequest` snapshots through [`BatchBridge`](../../../../../src/rs/vertebra-core/src/bridge/mod.rs)[^src-vertebra-core-src-bridge-rs]; SHM mode serializes batches into per-worker [`RingPair`](../../../../../src/rs/vertebra-core/src/transport/ring_pair.rs)[^src-vertebra-core-src-transport-ring-pair-rs] slots borrowed zero-copy on the Python side. [`Transport`](../../../../../src/rs/vertebra-core/src/transport/mod.rs)[^src-vertebra-core-src-transport-mod-rs] wraps both backends.

## Request Batches (`transport/mod.rs`)

- A 64-byte `TransportNode` uses `METHOD_TAG_CUSTOM = 255` for extension methods. The slab stores path parameters, the compact peer address and finally `custom_method_len: u8` bytes of method data after the body. A method can occupy up to 64 bytes [^wire-node].
- Path parameters begin at `body_offset + body_len`. Each pair encodes a one-byte name length, name, little-endian two-byte value length and value. `BatchSnapshot::path_params_raw` returns the same format for embedded requests [^src-vertebra-core-src-transport-mod-rs].
- Parameterized mounts carry matched captures into `Request.path_params`. Static mount prefixes contribute no captures [^router-core].
- **`BatchSnapshot` Backings**: Holds either `Vec<InProcessRequest>`, a borrowed SHM slot (released on `Drop`), a one-shot `VQOV` overflow segment (unlinked immediately on open), or pooled `(slab, nodes)`. Compressed slots (`flags::COMPRESSED`) decompress eagerly and validate every node against slab bounds, returning `TransportError::CorruptSegment` on invalid data.
- **SHM Framing & Overflow**: Batches serialize a 16-byte header, `TransportNode` array, and byte slab via `try_send_with`. Requests exceeding the 64 KiB slot spill to a named `ShmRegion` (`/vtb-rq-...`) with a compact `VQOV` envelope in the ring. `from_shm_slot_holder_with_depth` rejects nested overflow (`depth >= 1`), invalid path prefixes (must be `/vtb-` or `/tmp/vtb-`, 5–128 B), and truncated segments.

## In-Process `BatchBridge` (`bridge/mod.rs`)

`BatchBridge::init(max_workers)` registers embedded worker queues. Workers share request snapshots directly, avoiding about 17 MiB of startup allocations for a staging pool. SHM uses a separate `ShmBatchWriter` [^wire-events].

- **Request Queue & Per-Consumer Dekker Notifiers**: `submit_inprocess_batch` pushes `Arc<BatchSnapshot>` onto an unbounded `crossbeam_channel` (bounded at ingress by `BackpressureController` to avoid ABBA deadlocks). Each embedded worker thread claims one `ConsumerSlotGuard<'static>` entry on Unix (stored in TLS via `try_with` / `try_borrow`) with a lazily created `Mutex<Option<Arc<Notifier>>>` so transient `EMFILE` does not poison entry `0`. `notify_consumer_if_sleeping` checks `sleeping_count` in O(1) on the busy path and rotates `wake_cursor` to wake at most one sleeping consumer per batch; `notify_all_sleeping` wakes every initialized notifier unconditionally on shutdown. Workers fall back to blocking `get_batch` when entries are exhausted or on non-Unix platforms.
- **Batched & Direct Response Completion (`BatchResponseSink` / `ResponseSink`)**: `BatchBridge` registers a lock-free `OnceLock<BatchResponseSink>` (with `RwLock` test override) alongside `ResponseSink`. [`ResponseSubmitter::submit_batch_flushed`](../../../../../src/rs/vertebra-py/src/transport/mod.rs)[^src-vertebra-py-src-transport-rs] hands owned `Vec<u8>` header and body buffers into `BridgeResponse` (`Bytes::from(Vec<u8>)`, zero extra memcpy) and flushes the whole batch through `BatchResponseSink`, allowing `BridgeCorrelation::complete_many` to pop `oneshot::Sender`s per shard in a single lock acquisition and wake Hyper outside shard locks.
- **Streaming, Pub/Sub & WebTransport Sinks**: `StreamSink` delivers `ResponseStreamFrame`s via `ResponseStreamRegistry::deliver_blocking` on a detached producer thread (returning `Closed` if mistakenly called inside Tokio) [^src-vertebra-http-src-dispatcher-streams-rs]. `PubSubSink` delivers `pubsub_publish` straight to `PubSubBroker` (SHM workers use `SHM_PUBSUB_CHANNEL`). `WebTransportSink` forwards `WebTransportSessionHandle` / `WebTransportStreamHandle` to embedded Python handlers ([`webtransport.rs`](../../../../../src/rs/vertebra-py/src/webtransport.rs)[^src-vertebra-py-src-webtransport-rs]).

## Per-Worker `RingPair` & Response Tiers (`ring_pair.rs`, `tiered_ring.rs`)

- **Container-Aware Sizing & Futex Waiter Gating**: `RingPairConfig::default()` allocates 256 x 64 KiB request slots (16 MiB) + 30 MiB response tiers (46 MiB/worker). `compact()` allocates 64 request slots (4 MiB) + 8 MiB response tiers (12 MiB/worker). `RingPairConfig::for_environment` auto-selects `compact()` when `VERTEBRA_SHM_PROFILE=compact`, cgroup `memory.max <= 1 GiB`, or `/dev/shm` headroom is below `max(128 MiB, workers * 48 MiB)`. Waiter-gated SPSC and MPMC futex counters (`consumer_sleeping` / waiter counts in `ShmHeader` ABI v3) avoid wake syscalls when no consumer is parked; [`MpmcRing::try_recv_batch`](../../../../../src/rs/vertebra-core/src/channel/mpmc.rs)[^src-vertebra-core-src-channel-mpmc-rs] allocates zero buffers on an empty ring, and [`ClosedStreamRing`](../../../../../src/rs/vertebra-core/src/transport/ring_pair/control.rs)[^src-vertebra-core-src-transport-control-rs] serializes SPSC control-ring access under a mutex. Overflow segments fall back to `/tmp/vtb-*` when `/dev/shm` is tight or `VERTEBRA_OVERFLOW_BACKEND=tmp`.
- **Response Tiers (`TieredRingSet` in [`tiered_ring.rs`](../../../../../src/rs/vertebra-core/src/tiered_ring.rs)[^src-vertebra-core-src-tiered-ring-rs])**:

| Tier | Slot size | Slots |
|---|---|---|
| `small` | 4 KiB | 512 |
| `medium` | 32 KiB | 128 |
| `large` | 256 KiB | 32 |
| `xlarge` | 2 MiB | 8 |

- **Tier Routing, `active_tier_mask` & `VROV` Overflow**: `select_ring_with_bit` chooses the smallest fitting tier. The reader always polls `small`, so sending or draining a small frame leaves the activity mask untouched. Non-small sends set bits 1..3 in `ShmHeader.active_flags` after the slot write with `SeqCst` ordering; readers inspect `active_tier_mask()` before scanning larger tiers and recheck ring cursors before sleeping. Unary responses between 2 MiB and 64 MiB (`MAX_OVERFLOW_RESPONSE_SIZE`) spill to a one-shot named segment (`/vtb-rs-...`) with a `VROV` envelope in `small` (unlinked on drain); `> 64 MiB` returns `ResponseTooLarge`.
- **Unary and streaming frames** use a 24-byte header (`RESPONSE_FRAME_MAGIC`, `correlation_id`, `status`, `flags`, `headers_len`, `body_len`) followed by compact headers and body, parsed zero-copy in `drain_with` / `drain_frames_with`.

## Native `VRE2` Stream Frames & Bounded Delivery

- `submit_stream_frame` checks the `max_stream_frame_payload` budget. Stream frames stay on the `xlarge` ring and never use `VROV` [^wire-streams].
- **Frame Draining**: `drain_frames_with` yields borrowed `ResponseFrameView`s for both unary and stream frames; the HTTP reader ([`shm_reader.rs`](../../../../../src/rs/vertebra-http/src/dispatcher/shm_reader.rs)[^src-vertebra-http-src-dispatcher-shm-reader-rs]) copies stream chunks into `Bytes` before releasing ring slots. Python uses `submit_stream_frame` and `max_stream_frame_payload` to chunk progressive ASGI, RSGI, and native responses [^src-vertebra-py-src-transport-rs].
- **Stream Lifecycle (`streams.rs`)**: `ResponseStreamRegistry` defaults to 64 queued frames per response. The first nonterminal frame converts the correlation to `PendingResponse::streaming` and exits the 30 s pending-request timeout slab. Final data and valid trailers flush before close; error frames terminate the body cleanly. Worker crashes sweep and close that worker's streams to unblock backpressured senders [^src-vertebra-http-src-dispatcher-streams-rs].

Provenance sources: [^src-vertebra-core-src-protocol-codec-rs].

[^src-vertebra-core-src-transport-mod-rs]: `src/rs/vertebra-core/src/transport/mod.rs` — Rust implementation module (src/rs/vertebra-core/src/transport/mod.rs).
[^src-vertebra-core-src-transport-ring-pair-rs]: `src/rs/vertebra-core/src/transport/ring_pair.rs` — Rust implementation module (src/rs/vertebra-core/src/transport/ring_pair.rs).
[^src-vertebra-http-src-routing-rs]: `src/rs/vertebra-core/src/router.rs` — `RouteMatch::encoded_params` and the method-tag-indexed matchit router (re-exported as `vertebra_http::routing`).
[^src-vertebra-core-src-tiered-ring-rs]: `src/rs/vertebra-core/src/tiered_ring.rs` — Rust implementation module (src/rs/vertebra-core/src/tiered_ring.rs).
[^src-vertebra-core-src-bridge-rs]: `src/rs/vertebra-core/src/bridge/mod.rs` — Rust implementation module (src/rs/vertebra-core/src/bridge/mod.rs).
[^src-vertebra-core-src-protocol-codec-rs]: `src/rs/vertebra-core/src/protocol/codec.rs` — Rust implementation module (src/rs/vertebra-core/src/protocol/codec.rs).
[^src-vertebra-py-src-transport-rs]: `src/rs/vertebra-py/src/transport/mod.rs` — Rust implementation module (src/rs/vertebra-py/src/transport/mod.rs).
[^src-vertebra-http-src-dispatcher-shm-reader-rs]: `src/rs/vertebra-http/src/dispatcher/shm_reader.rs` — Rust implementation module (src/rs/vertebra-http/src/dispatcher/shm_reader.rs).
[^src-vertebra-core-src-channel-mpmc-rs]: `src/rs/vertebra-core/src/channel/mpmc.rs::MpmcRing` — Waiter-gated MPMC futex counters and zero-alloc `try_recv_batch`.
[^src-vertebra-core-src-transport-control-rs]: `src/rs/vertebra-core/src/transport/ring_pair/control.rs::ClosedStreamRing` — Mutex-serialized SPSC control ring for closed-stream notices.
[^src-vertebra-py-src-webtransport-rs]: `src/rs/vertebra-py/src/webtransport.rs` — Rust implementation module (src/rs/vertebra-py/src/webtransport.rs).
[^src-vertebra-http-src-dispatcher-streams-rs]: `src/rs/vertebra-http/src/dispatcher/streams.rs` — Bounded native response delivery and worker lifecycle cleanup.
[^wire-node]: `src/rs/vertebra-core/src/transport/node.rs::TransportNode` — Request descriptor and method tags.
[^wire-frame]: `src/rs/vertebra-core/src/transport/ring_pair/tiered.rs::RESPONSE_FRAME_MAGIC` — Response encoding and overflow handling.
[^wire-events]: `src/rs/vertebra-core/src/bridge/mod.rs::BatchBridge` — Embedded sinks and SHM discovery events.
[^router-core]: `src/rs/vertebra-core/src/router.rs::Router` — Request path and mount matching.
[^wire-streams]: `src/rs/vertebra-py/src/transport/stream.rs::submit_stream_frame` — Stream delivery.
