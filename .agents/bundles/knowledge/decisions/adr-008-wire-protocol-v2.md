---
type: Decision
title: 'ADR-008: Wire Protocol v2'
description: Carry response flags and custom HTTP methods across shared memory.
status: stable
tags:
- decisions
- adr
- wire-protocol
- ipc
- shm
generated:
  by: flow/0.40.0
  at: '2026-12-13T15:48:03Z'
verified:
- by: agent:flow-docs
  at: '2026-12-13T15:48:03Z'
  commit: c39a5785
sources:
- id: wire-node
  resource: repo:src/rs/vertebra-core/src/transport/node.rs::TransportNode
  title: Request descriptor and method tags
- id: wire-frame
  resource: repo:src/rs/vertebra-core/src/transport/ring_pair.rs::RESPONSE_FRAME_MAGIC
  title: Response encoding and overflow handling
- id: wire-events
  resource: repo:src/rs/vertebra-core/src/bridge/mod.rs::BatchBridge
  title: Embedded sinks and SHM discovery events
- id: wire-submit
  resource: repo:src/rs/vertebra-py/src/transport/submit.rs::submit_batch_raw
  title: Batch response handoff
- id: wire-streams
  resource: repo:src/rs/vertebra-py/src/transport/stream.rs::submit_stream_frame
  title: Stream delivery
---

# ADR-008: Wire Protocol v2

<!-- truth: start -->
- Every unary or streaming response has a 24-byte `VRE2` header. Both inline and `VROV` overflow responses preserve all 16 flag bits [^wire-frame].
- The 64-byte `#[repr(C)]` request descriptor uses `METHOD_TAG_CUSTOM = 255` for extension methods. Its `custom_method_len: u8` counts up to 64 method bytes after the peer address [^wire-node].
- Python submits batches through `submit_batch_raw` and ordered stream chunks through `submit_stream_frame` [^wire-submit][^wire-streams].
<!-- truth: end -->

## Context

A response must arrive with the same flags regardless of the ring tier chosen by its size. A worker must also see the original HTTP method when it falls outside the nine standard tags.

## Decision

Use one little-endian header for every tier. The overflow descriptor names a region containing a complete frame [^wire-frame].

| Byte offset | Field | Type |
| --- | --- | --- |
| 0 | `RESPONSE_FRAME_MAGIC` (`0x5652_4532`) | `u32` |
| 4 | Correlation ID | `u64` |
| 12 | Status | `u16` |
| 14 | Flags | `u16` |
| 16 | Header bytes | `u32` |
| 20 | Body bytes | `u32` |

Compact headers and the body follow the fixed fields. Stream chunks share the largest ring to preserve order. Unary replies use the smallest fitting ring, then a one-shot overflow region up to 64 MiB [^wire-frame].

For requests, `TransportNode` places the custom method length at offset 56 and reserves the final seven bytes. The slab stores the body, path parameters, peer address and optional method consecutively [^wire-node].

## Alternatives Rejected

Separate 20-byte `VRES` and 22-byte `VRSF` headers made flag handling depend on the delivery path. A second control ring for method strings would require correlation and backpressure across two queues.

## Consequences

Upgrade ingress and workers together. `init_transport(mode)` attaches to the transport selected at startup. `BatchBridge::init(max_workers)` propagates initialization errors. Embedded requests use owned buffers, avoiding the unused `BatchWriter` slab pool and its roughly 17 MiB startup allocation. The small ring is always polled and needs no `TIER_BIT_SMALL` activity bit [^wire-events][^wire-frame].

[^wire-node]: `src/rs/vertebra-core/src/transport/node.rs::TransportNode` — Request descriptor and method tags.
[^wire-frame]: `src/rs/vertebra-core/src/transport/ring_pair.rs::RESPONSE_FRAME_MAGIC` — Response encoding and overflow handling.
[^wire-events]: `src/rs/vertebra-core/src/bridge/mod.rs::BatchBridge` — Embedded sinks and SHM discovery events.
[^wire-submit]: `src/rs/vertebra-py/src/transport/submit.rs::submit_batch_raw` — Batch response handoff.
[^wire-streams]: `src/rs/vertebra-py/src/transport/stream.rs::submit_stream_frame` — Stream delivery.
