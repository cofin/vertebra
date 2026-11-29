---
type: Task
id: native-hot-paths:ch06:t01
chapter_id: ch06-native-sse-hub
title: Control frame wire and detach queue
description: Add the two SSE stream-frame flags, the control block codec, and the embedded detach queue in vertebra-core.
status: draft
state: pending
priority: high
verification_strategy: unit
worksheet_format: full
depends_on: []
read_set:
  - src/rs/vertebra-core/src/ipc.rs
  - src/rs/vertebra-core/src/bridge.rs
  - src/rs/vertebra-core/src/lib.rs
  - src/rs/vertebra-core/src/transport/ring_pair.rs
  - src/rs/vertebra-core/src/broker.rs
files:
  - src/rs/vertebra-core/src/ipc.rs
  - src/rs/vertebra-core/src/sse_control.rs
  - src/rs/vertebra-core/src/lib.rs
  - src/rs/vertebra-core/src/bridge.rs
tests:
  - src/rs/vertebra-core/src/sse_control.rs
  - src/rs/vertebra-core/src/bridge.rs
estimated_loc: 300
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: chapter
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch06-native-sse-hub/spec.md
    title: Chapter spec, sections 2.2 and 2.3
tags: [sse, ipc, rust-boundary]
---
# Control frame wire and detach queue

## Objective & Scope Boundary

Define how a hub publish and a hub attach are encoded inside a `VRSF` stream frame. Add the in-process queue that carries detach notices to embedded workers. This task changes `vertebra-core` only and wires nothing to the hub.

## Bounded Read Manifest

- `ipc.rs` — existing `FLAG_*` bits 0 through 5.
- `bridge.rs` — `ResponseStreamFrame` helpers, `BatchBridge` fields and its three constructors, `encode_shm_pubsub_frame` as the codec style to follow.
- `ring_pair.rs` — `ResponseData.parse_frame` and `write_stream_frame`, to confirm flags pass through as a `u16`.
- `broker.rs` — `CHAN_MAX_NAME_BYTES` and `CHAN_MAX_PAYLOAD_BYTES`, which bound the detach channel name and topic length.

## Symbol & Signature Contracts

`ipc.rs`:

```rust
pub const FLAG_SSE_PUBLISH: u16 = 1 << 6;
pub const FLAG_SSE_ATTACH: u16 = 1 << 7;
```

`sse_control.rs` holds `TopicOpKind`, `TopicOp`, `ReplayMode`, `AttachRequest`, `SSE_TOPIC_MAX_BYTES`, and the four codec functions exactly as chapter spec section 2.2 lists them. [^chapter] Add:

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SseControlError { TopicTooLong(usize), FieldTooLong(&'static str, usize), EmptyTopic }

pub const SSE_CONTROL_VERSION: u8 = 1;
pub const SSE_DETACH_CHANNEL_PREFIX: &str = "__vtb_sse_detach__";
pub const SSE_DETACH_EMBEDDED: &str = "__vtb_sse_detach__embedded";
```

Layouts, all integers little-endian:

- `TopicOp`: `version u8, kind u8, flags u8, topic_len u16, id_len u16, event_len u16, owner_len u16, seq u64, replay_capacity u32, idle_ttl_ms u32`, then `topic, id, event, owner`. Flag bit 0 is `pause`.
- `AttachRequest`: `version u8, replay u8, flags u8, detach_len u8, topic_len u16, cursor_len u16, owner_len u16, max_owner_streams u16, reject_status u16, resume_seq u64, reject_len u32, exceeded_len u32, prefix_len u32, suffix_len u32, prelude_len u32`, then the fields in that order with `prelude` last. Flag bit 0 is `evict_on_detach` and bit 1 is `end_on_pause`.

`bridge.rs`:

```rust
impl ResponseStreamFrame {
    pub fn is_sse_publish(&self) -> bool;
    pub fn is_sse_attach(&self) -> bool;
}

impl BatchBridge {
    pub fn push_sse_detached(&self, topic: &str);
    pub fn drain_sse_detached(&self) -> Vec<String>;
    pub fn has_stream_sink(&self) -> bool;
}
```

The queue is a `SegQueue<String>` from `crossbeam_queue` when the crate is already a workspace dependency, otherwise a `Mutex<VecDeque<String>>`. It is capped at 65,536 entries; a push beyond the cap drops the oldest. Initialize it in all three `BatchBridge` constructors.

Export `pub mod sse_control;` from `lib.rs`.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| Empty topic | `EmptyTopic` |
| Topic over `SSE_TOPIC_MAX_BYTES` | `TopicTooLong` |
| `id`, `event`, `owner`, or `cursor` over 65,535 bytes | `FieldTooLong` |
| Detach channel over `CHAN_MAX_NAME_BYTES` | `FieldTooLong` |
| Decode with wrong version, short buffer, length overflow, or invalid UTF-8 | `None` |
| Unknown `kind` or `replay` byte | `None` |
| `is_first()` on a publish frame | `false`, because publish frames never set `FLAG_HEADERS_SENT` |

`SSE_TOPIC_MAX_BYTES` stays below `CHAN_MAX_PAYLOAD_BYTES` so a topic fits one lease-table slot.

## Public-Seam Test Blueprint

Unit tests in `sse_control.rs`:

- Round-trip every `TopicOpKind` with empty and non-empty optional fields.
- Round-trip `AttachRequest` with a 64 KiB prelude, an envelope, and each `ReplayMode`.
- Each error case in the table.
- Truncate an encoded block at every byte offset and assert `None` without a panic.

Unit tests in `bridge.rs`:

- `push_sse_detached` then `drain_sse_detached` returns notices in order and leaves the queue empty.
- Flag helpers on frames built with the existing `stream_frame` test helper.
- `ResponseData.parse_frame` returns the new flag bits unchanged for a frame written by `send_stream_frame`.

## Verification

```bash
cd src/rs && cargo test -p vertebra-core sse_control
cd src/rs && cargo test -p vertebra-core bridge::tests
cd src/rs && cargo clippy -p vertebra-core --all-targets -- -D warnings
```

## Acceptance Criteria

- Both flags and the codec exist with the layouts above, and every test listed passes.
- No existing `FLAG_*` value or `VRSF` header size changes.
- `cargo clippy` is clean for `vertebra-core`.

## Notes & Discoveries

The lease-table channel behind `pubsub_publish` caps payloads at 256 bytes, so frames cannot use it. `VRSF` frames carry up to the xlarge slot size and keep per-worker order.

[^chapter]: [Chapter spec](../spec.md), sections 2.2 and 2.3.
