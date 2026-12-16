---
type: Task
id: "ch08:t31"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Support SHM pub/sub channel overflow framing above 256 bytes in vertebra-core and vertebra-http (#498)"
description: "Add compact overflow-region SHM pubsub pointer framing in ipc.rs and decode/unlink it in PubSubBroker.spawn_shm_channel_forwarder while preserving inline <= 256B fast path."
worksheet_format: full
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-core/src/ipc.rs:15-90"
  - "src/rs/vertebra-core/src/shm.rs:924-955"
  - "src/rs/vertebra-http/src/pubsub.rs:613-648"
  - "src/rs/vertebra-http/tests/it/pubsub_broker.rs:148-216"
files:
  - src/rs/vertebra-core/src/ipc.rs
  - src/rs/vertebra-http/src/pubsub.rs
tests:
  - src/rs/vertebra-core/src/ipc.rs
  - src/rs/vertebra-http/tests/it/pubsub_broker.rs
estimated_loc: 155
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6b7e9f984
sources:
  - id: rust-ipc
    resource: "repo:src/rs/vertebra-core/src/ipc.rs::encode_pubsub_message"
    title: "Pub/sub message codec and MAX_PUBSUB_MESSAGE_BYTES"
  - id: rust-shm
    resource: "repo:src/rs/vertebra-core/src/shm.rs::ShmRegion::create_overflow_region"
    title: "One-shot SHM overflow region helper"
  - id: http-pubsub
    resource: "repo:src/rs/vertebra-http/src/pubsub.rs::PubSubBroker"
    title: "PubSubBroker SHM channel forwarder"
tags:
  - pubsub
  - shm
  - rust
  - ipc
  - issue-498
completed_at: 2026-12-16T21:20:04Z
blocked_reason: null
---

## Objective & Scope Boundary

Implement the Rust core and HTTP server half of GitHub issue `#498`: encode SHM pub/sub channel frames larger than `CHAN_MAX_PAYLOAD_BYTES` (`256` B) up to `MAX_PUBSUB_MESSAGE_BYTES` (`16` MiB) via one-shot `ShmRegion::create_overflow_region` pointer frames in `vertebra-core`. Decode and unlink them in `PubSubBroker.spawn_shm_channel_forwarder` (`vertebra-http`) while keeping `<= 256`-byte frames on the zero-allocation inline path[^rust-ipc][^rust-shm][^http-pubsub].

Scope boundaries:
- PyO3 `pubsub_publish_bytes` and `test_pubsub_bridge.py` updates live in `ch08:t32`.

## Bounded Read Manifest

- `src/rs/vertebra-core/src/ipc.rs:15-90` — `encode_pubsub_message` and `decode_pubsub_message`[^rust-ipc]
- `src/rs/vertebra-core/src/shm.rs:924-955` — `ShmRegion::create_overflow_region` and `shm_unlink_named`[^rust-shm]
- `src/rs/vertebra-http/src/pubsub.rs:613-648` — `PubSubBroker::spawn_shm_channel_forwarder`[^http-pubsub]
- `src/rs/vertebra-http/tests/it/pubsub_broker.rs:148-216` — SHM lease-table forwarder integration test

## Symbol & Signature Contracts

1. **`src/rs/vertebra-core/src/ipc.rs`**:
   - Keep `encode_pubsub_message` and `decode_pubsub_message` untouched for existing inline/stream callers.
   - Add `encode_shm_pubsub_channel_frame(topic: &str, payload: &[u8], idempotency_key: Option<&str>) -> Result<Vec<u8>, PubSubMessageError>`:
     - First check `encode_pubsub_message(topic, payload, idempotency_key, MAX_PUBSUB_MESSAGE_BYTES)`.
     - If encoded length `<= crate::broker::CHAN_MAX_PAYLOAD_BYTES` (`256`), return the inline bytes directly (zero overflow region allocation).
     - Otherwise on `#[cfg(unix)]`, create a one-shot overflow segment via `ShmRegion::create_overflow_region("ps", encoded.len())`, copy `encoded` into the mapping, and return a compact overflow pointer frame (`<= 256` bytes, tagged with `const SHM_PUBSUB_OVERFLOW_MAGIC: &[u8] = b"\xff\xffVPSO"` followed by `len: u32 LE` + `name_len: u16 LE` + `region_name_bytes`; `[0xFF, 0xFF]` implies `topic_len == u16::MAX`, which is impossible in `<= 256`-byte inline frames).
   - Add `decode_shm_pubsub_channel_frame(raw: &[u8]) -> Option<(String, Vec<u8>, Option<String>)>` that handles both inline `decode_pubsub_message(raw)` frames and overflow pointer frames (opening the overflow region, reading `len` bytes, calling `shm_unlink_named`, and decoding via `decode_pubsub_message`).
   - Add `unlink_shm_pubsub_overflow_frame(raw: &[u8])` so callers that fail to publish an encoded overflow frame onto a full channel ring can unlink the one-shot overflow SHM segment immediately.
2. **`src/rs/vertebra-http/src/pubsub.rs`**:
   - Update `spawn_shm_channel_forwarder` to call `decode_shm_pubsub_channel_frame(&frame.payload)` so both inline `<= 256`-byte frames and large overflow frames publish cleanly to local subscribers and SSE streams.

## Edge Cases & Error Semantics

- **Inline `topic=""` edge case**: Because `decode_pubsub_message` treats `[0x00, 0x00, ...]` as a valid empty-topic inline frame, overflow frames must use `SHM_PUBSUB_OVERFLOW_MAGIC = b"\xff\xffVPSO"` (where `topic_len == u16::MAX` cannot fit in a `<= 256`-byte inline frame).
- **Overflow cleanup on read/error**: Unlink the overflow region immediately after copying its bytes in `decode_shm_pubsub_channel_frame`, and expose `unlink_shm_pubsub_overflow_frame` for failed publish rollback.

## Public-Seam Test Blueprint

- **`src/rs/vertebra-core/src/ipc.rs`**: Unit tests verifying inline `<= 256`-byte path produces identical inline bytes and `> 256`-byte payloads (`1 KiB`, `64 KiB`) round-trip via overflow frame and unlink the temporary SHM/tmp segment.
- **`src/rs/vertebra-http/tests/it/pubsub_broker.rs`**: Extend `pubsub_broker_forwards_shm_lease_table_channel_frames_to_subscribers` (or add sibling test) verifying a `4 KiB` JSON payload encoded with `encode_shm_pubsub_channel_frame` forwards through `ShmLeaseTable` and `spawn_shm_channel_forwarder` to subscribers and SSE.

## Verification

- `(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-core -p vertebra-http --all-targets -- -D warnings)`
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-http`

## Acceptance Criteria

- SHM channel pub/sub frames above `256` bytes up to `MAX_PUBSUB_MESSAGE_BYTES` round-trip across `vertebra-core` and `vertebra-http` while `<= 256`-byte frames stay inline.
- `cargo fmt`, `cargo clippy`, and `cargo test` pass.

## Notes & Discoveries

- Note for `ch12` `#529`: `.agents/bundles/knowledge/domains/server/server-runtime-limitations.md` or `shm-broker-limitations.md` may mention the old 256-byte limit and will be updated in `ch12`.
