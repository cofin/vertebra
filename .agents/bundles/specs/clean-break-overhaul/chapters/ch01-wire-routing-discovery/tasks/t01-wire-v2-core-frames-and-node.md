---
type: Task
id: "ch01:t01"
chapter_id: ch01-wire-routing-discovery
title: "Wire Protocol v2 core frames (24B VRE2, 64B TransportNode, SHM discovery codec)"
description: "Unify SHM response framing onto a 24-byte VRE2 header preserving flags on small and overflow responses (#359), expand TransportNode to 64 bytes with custom HTTP method slab bytes preserving 7 => TRACE and 8 => CONNECT (#346), and extend BatchBridge and SHM discovery channel codecs for publish and withdraw events (#347, #348)."
worksheet_format: full
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch01:t02"
  - "ch01:t04"
read_set:
  - "src/rs/vertebra-core/src/transport/ring_pair.rs:30-190"
  - "src/rs/vertebra-core/src/transport/ring_pair.rs:215-228"
  - "src/rs/vertebra-core/src/transport/ring_pair.rs:355-605"
  - "src/rs/vertebra-core/src/transport/ring_pair.rs:1620-1650"
  - "src/rs/vertebra-core/src/transport/mod.rs:354-526"
  - "src/rs/vertebra-core/src/transport/mod.rs:789-920"
  - "src/rs/vertebra-core/src/transport/mod.rs:1105-1120"
  - "src/rs/vertebra-core/src/transport/mod.rs:1290-1355"
  - "src/rs/vertebra-core/src/transport/mod.rs:1640-1755"
  - "src/rs/vertebra-core/src/transport/mod.rs:2045-2085"
  - "src/rs/vertebra-core/src/bridge.rs:90-255"
  - "src/rs/vertebra-core/src/bridge.rs:545-595"
  - "src/rs/vertebra-core/src/bridge.rs:690-750"
files:
  - src/rs/vertebra-core/src/transport/ring_pair.rs
  - src/rs/vertebra-core/src/transport/mod.rs
  - src/rs/vertebra-core/src/bridge.rs
tests:
  - src/rs/vertebra-core/tests/it/shm.rs
  - src/rs/vertebra-core/benches/shm_transport.rs
estimated_loc: 245
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: ea60b4a6
sources:
  - id: ring-pair
    resource: "repo:src/rs/vertebra-core/src/transport/ring_pair.rs::ResponseFrameView"
    title: "SHM response framing"
  - id: transport-node
    resource: "repo:src/rs/vertebra-core/src/transport/mod.rs::TransportNode"
    title: "Compact request descriptor"
  - id: core-bridge
    resource: "repo:src/rs/vertebra-core/src/bridge.rs::BatchBridge"
    title: "In-process BatchBridge and SHM discovery channel codec"
tags:
  - wire-protocol
  - shm
  - rust
  - core
completed_at: 2026-12-12T22:16:41Z
blocked_reason: null
---

# Task ch01:t01 — Wire Protocol v2 core frames (24B VRE2, 64B TransportNode, SHM discovery codec)

## Objective & Scope Boundary

Implement the three Wire Protocol v2 core changes inside `vertebra-core` (running in Step 2 after `ch01:t02` and `ch01:t04` finish their `vertebra-http` checks):

1. Replace the dual `VRES` (20B) and `VRSF` (22B) SHM response magics with one 24-byte `VRE2` (`0x56_52_45_32`) layout that keeps `flags: u16` on every frame size including `VROV` overflow (`#359`)[^ring-pair].
2. Expand `TransportNode` from 56 bytes to 64 bytes (`#[repr(C)]`, align 8) carrying `custom_method_len: u8` and custom HTTP method bytes in the data slab after `peer_addr`, preserving existing tags `7 => TRACE` and `8 => CONNECT` (`#346`)[^transport-node].
3. Extend `BatchBridge` with `DiscoveryEvent::{Publish, Withdraw}` and add opcode-framed SHM discovery channel codecs (`SHM_DISCOVERY_OP_WITHDRAW`, `SHM_DISCOVERY_OP_PUBLISH`, `SHM_DISCOVERY_OP_PUBLISH_OVERFLOW`) (`#347`, `#348`)[^core-bridge].

Stay strictly inside `vertebra-core`. Downstream `vertebra-http` and `vertebra-py` `TransportNode` literal updates land immediately in Step 3 (`ch01:t07` and `ch01:t08`). Do not drop `TIER_BIT_SMALL` (owned by `ch04`).

## Bounded Read Manifest

- `src/rs/vertebra-core/src/transport/ring_pair.rs:30-190`, `215-228`, `355-605`, `1620-1650` — `RESPONSE_MAGIC`, `RESPONSE_STREAM_MAGIC`, `ResponseData`, `ResponseFrameView`, `parse_frame`, `parse_slice`, `with_overflow_frame`, `write_response_to_slot`, `max_stream_frame_payload`, `send_stream_frame`, `send_response`, `send_overflow_response`, and test `TransportNode` literal.
- `src/rs/vertebra-core/src/transport/mod.rs:354-526` — `TransportError`, `TransportNode`, `TransportNode::method_name` (`7 => "TRACE"`, `8 => "CONNECT"`), `peer_addr_offset`.
- `src/rs/vertebra-core/src/transport/mod.rs:789-920`, `1105-1120`, `1290-1355`, `1640-1755`, `2045-2085` — `InProcessRequest`, `BatchSnapshot::from_inprocess`, `BatchSnapshot::validate_nodes`, `serialized_size`/`serialize_into`, compile-time `TransportNode` size assertions and layout tests.
- `src/rs/vertebra-core/src/bridge.rs:90-255`, `545-595`, `690-750` — `DiscoveryUpdate`, `DiscoverySink`, `SHM_DISCOVERY_CHANNEL`, `encode_shm_discovery_frame`, `decode_shm_discovery_frame`, `WriteRequest`, `DiscoveryState`, `publish_discovery`, `push_request_locked`.

## Symbol & Signature Contracts

### `src/rs/vertebra-core/src/transport/ring_pair.rs`

- Remove `RESPONSE_MAGIC` (`"VRES"`), `RESPONSE_STREAM_MAGIC` (`"VRSF"`), and `RESPONSE_STREAM_HEADER_SIZE`.
- Export:
  - `pub const RESPONSE_FRAME_MAGIC: u32 = 0x56_52_45_32;` (`"VRE2"`).
  - `pub const RESPONSE_HEADER_SIZE: usize = 24;`
  - Keep `pub const RESPONSE_OVERFLOW_MAGIC: u32 = 0x56_52_4F_56;` (`"VROV"`).
- Wire byte layout of `VRE2`:
  - `[0..4]`: `RESPONSE_FRAME_MAGIC` (`u32` LE)
  - `[4..12]`: `correlation_id` (`u64` LE)
  - `[12..14]`: `status` (`u16` LE)
  - `[14..16]`: `flags` (`u16` LE)
  - `[16..20]`: `headers_len` (`u32` LE)
  - `[20..24]`: `body_len` (`u32` LE)
  - `[24..24 + headers_len]`: `headers_raw` (compact `[name_len: u8][name][value_len: u16 LE][value]` pairs)
  - `[24 + headers_len..24 + headers_len + body_len]`: `body`
- Add `pub flags: u16` to `ResponseData`.
- Update `ResponseData::parse_frame(data: &[u8]) -> Result<ResponseFrameView<'_>, RingPairError>` to validate `data.len() >= RESPONSE_HEADER_SIZE`, check `magic == RESPONSE_FRAME_MAGIC`, read `u32` `headers_len` and `u32` `body_len` with checked addition, and return `ResponseFrameView` with `flags`.
- Update `ResponseData::parse_slice` to delegate to `Self::parse_frame` and project `(frame.correlation_id, frame.status, frame.headers_raw, frame.body)`.
- Replace separate `VRES` and `VRSF` writers with one `write_response_frame(buf: &mut [u8], correlation_id: u64, status: u16, flags: u16, headers_raw: &[u8], body: &[u8])`.
- Add `send_response_with_flags(&self, correlation_id: u64, status: u16, flags: u16, headers_raw: &[u8], body: &[u8]) -> Result<(), RingPairError>` and `send_response_with_flags_blocking(...)`; route `send_response` through `flags = crate::ipc::FLAG_FINAL`.
- Update `send_stream_frame`, `send_stream_frame_blocking`, and `max_stream_frame_payload()` to use `RESPONSE_HEADER_SIZE` (24) and `write_response_frame`, and update the `TransportNode` test literal at line 1632.

### `src/rs/vertebra-core/src/transport/mod.rs`

- Export `pub const METHOD_TAG_CUSTOM: u8 = 255;` and `pub const MAX_CUSTOM_METHOD_LEN: usize = 64;`.
- Export `pub fn method_tag_from_str(method: &str) -> u8` preserving the live wire mapping:
  - `0` => `GET`, `1` => `POST`, `2` => `PUT`, `3` => `DELETE`, `4` => `PATCH`, `5` => `HEAD`, `6` => `OPTIONS`, `7` => `TRACE`, `8` => `CONNECT` (case-insensitive ASCII match)
  - any other non-empty ASCII HTTP token => `METHOD_TAG_CUSTOM` (`255`).
- Add `#[error("invalid request: {0}")] InvalidRequest(&'static str)` to `TransportError`.
- Append two fields to `#[repr(C)] pub struct TransportNode`:
  - `pub custom_method_len: u8,`
  - `pub _reserved: [u8; 7],`
- Update the compile-time size assertion and unit test transmute (`[u8; 64]`) to `std::mem::size_of::<TransportNode>() == 64` and align 8.
- Add `pub const fn custom_method_offset(&self) -> u32 { self.peer_addr_offset().wrapping_add(self.peer_addr_len as u32) }`.
- Add `pub custom_method: bytes::Bytes` to `InProcessRequest` (initialized empty in `InProcessRequest::from_uri` and `InProcessRequest::new`), plus:
  - `pub fn try_with_custom_method(mut self, method: bytes::Bytes) -> Result<Self, TransportError>`: rejects `method.len() > MAX_CUSTOM_METHOD_LEN` with `Err(TransportError::InvalidRequest("custom method exceeds max length"))`, otherwise sets `self.node.custom_method_len = method.len() as u8` and `self.custom_method = method`.
  - `pub fn with_custom_method(mut self, method: bytes::Bytes) -> Self`: clamps to `MAX_CUSTOM_METHOD_LEN` for infallible builder ergonomics.
- Update `BatchSnapshot::serialized_size` (`+ r.custom_method.len()`) and `BatchSnapshot::serialize_into` (writing `node.custom_method_len` and appending `&req.custom_method` right after `peer_bytes` into `ShmBatchWriter`).
- Add `pub fn method(&self, index: usize) -> &str` on `BatchSnapshot` handling all three `SnapshotBacking` variants (`InProcess`, `Slab`, `ShmSlot`): returns static `node.method_name()` when `node.method_tag != METHOD_TAG_CUSTOM`, otherwise borrows the `custom_method` span (`InProcess`: `&req.custom_method`, `Slab`/`ShmSlot`: `slice_range(slab, node.custom_method_offset(), u32::from(node.custom_method_len))`) as UTF-8, falling back to `"UNKNOWN"` when empty or invalid UTF-8.
- Add `pub fn method_cow(&self, index: usize) -> std::borrow::Cow<'static, str>` on `BatchSnapshot`: returns `Cow::Borrowed(node.method_name())` when `node.method_tag != METHOD_TAG_CUSTOM` (zero heap allocation for standard HTTP verbs) and `Cow::Owned(self.method(index).to_owned())` when `node.method_tag == METHOD_TAG_CUSTOM` (so `src/rs/vertebra-py/src/asgi/batch.rs:588` eliminates `node.method_name()` completely).
- Update `BatchSnapshot::validate_nodes` to reject `usize::from(node.custom_method_len) > MAX_CUSTOM_METHOD_LEN` with `TransportError::CorruptSegment("custom method exceeds max length")` and verify `peer_addr_end.checked_add(usize::from(node.custom_method_len)) <= slab_len` with `TransportError::CorruptSegment("custom method out of bounds")`.
- Update all `TransportNode` struct literals in `transport/mod.rs` tests.

### `src/rs/vertebra-core/src/bridge.rs`

- Export:
  - `pub const SHM_DISCOVERY_OP_WITHDRAW: u8 = 0x01;`
  - `pub const SHM_DISCOVERY_OP_PUBLISH: u8 = 0x02;`
  - `pub const SHM_DISCOVERY_OP_PUBLISH_OVERFLOW: u8 = 0x03;`
  - `#[derive(Debug, Clone, PartialEq, Eq)] pub enum DiscoveryEvent { Publish(DiscoveryUpdate), Withdraw { path: String, etag: String } }`
  - `pub type DiscoveryEventSink = Arc<dyn Fn(DiscoveryEvent) -> bool + Send + Sync>;`
  - `#[derive(Debug, Clone, PartialEq, Eq)] pub enum ShmDiscoveryFrame { Withdraw { path: String, etag: String }, Publish(DiscoveryUpdate), PublishOverflow { shm_name: String, total_len: usize } }`
- Add `BatchBridge::set_discovery_event_sink(&self, sink: DiscoveryEventSink)`, `BatchBridge::withdraw_discovery(&self, path: String, etag: String) -> bool`, and preserve `BatchBridge::publish_discovery`.
- Add `encode_shm_discovery_withdraw(path: &str, etag: &str) -> Result<Vec<u8>, usize>`, `encode_shm_discovery_publish(update: &DiscoveryUpdate) -> Result<Vec<u8>, usize>` (wire format `[op: u8][path_len: u16 LE][ct_len: u16 LE][etag_len: u16 LE][headers_count: u16 LE][preflight_count: u16 LE][body_len: u32 LE][fields...]`), `encode_shm_discovery_publish_overflow(shm_name: &str, total_len: usize) -> Result<Vec<u8>, usize>`, `decode_shm_discovery_event(raw: &[u8]) -> Option<ShmDiscoveryFrame>`, and `decode_shm_discovery_publish_payload(raw: &[u8]) -> Option<DiscoveryUpdate>` (shared between inline `0x02` and overflow `"ds"` payload decoding).
- Keep `DiscoverySink`, `BatchBridge::set_discovery_sink`, `encode_shm_discovery_frame`, and `decode_shm_discovery_frame` ONLY as temporary transition shims so `vertebra-http` and `vertebra-py` compile during Steps 3–4; `ch01:t09` deletes all four once `t06`, `t11`, and `t09` finish migrating all callers.
- Update `WriteRequest` / `push_request_locked` with `custom_method_len: 0` and `_reserved: [0; 7]` on `TransportNode`.

## Edge Cases & Error Semantics

- Legacy `VRES` or `VRSF` magic bytes passed to `ResponseData::parse_frame` must return `Err(RingPairError::InvalidResponse("bad magic"))`.
- Truncated frames (`data.len() < 24` or `24 + headers_len + body_len > data.len()`) and integer overflows on `headers_len + body_len` must return `Err(RingPairError::InvalidResponse(...))`.
- Small flagged frames (for example `status = 200`, `flags = FLAG_STREAMING | FLAG_FINAL`, `body = b"ok"`) written to the small response ring must round-trip with exact `flags` preserved.
- Overflow responses (`VROV`) must round-trip `flags` intact through `with_overflow_frame`.
- `method_tag_from_str("TRACE") == 7`, `method_tag_from_str("CONNECT") == 8`, and `BatchSnapshot::method()` returns `"TRACE"` for tag 7 and `"CONNECT"` for tag 8.
- Custom method names longer than `MAX_CUSTOM_METHOD_LEN` (64 bytes) return `Err(TransportError::InvalidRequest(...))` from `try_with_custom_method` and `Err(TransportError::CorruptSegment(...))` from `validate_nodes`.
- `DiscoveryState.pending` deduplicates by `path` across both `Publish` and `Withdraw` events so a withdraw supersedes an earlier pending publish for the same path.
- `decode_shm_discovery_event` rejects empty buffers, unknown opcodes, truncated headers, and invalid UTF-8 by returning `None`.

## Public-Seam Test Blueprint

- Update `src/rs/vertebra-core/tests/it/shm.rs` and inline `ring_pair.rs` / `transport/mod.rs` / `bridge.rs` tests to cover:
  - 24-byte `VRE2` round-trip on small, medium, large, xlarge, and `VROV` overflow frames preserving custom `flags` bits.
  - Rejection of truncated frames and legacy `VRES`/`VRSF` magics.
  - 64-byte `TransportNode` round-trip for standard methods (`GET`, `POST`, `TRACE` tag 7, `CONNECT` tag 8) and custom methods (`PROPFIND`, `MKCOL`, `PURGE`) through `BatchSnapshot::from_inprocess`, `serialize_into`, and `deserialize_from` / SHM ring views, asserting `BatchSnapshot::method()` and `BatchSnapshot::method_cow()` (`Cow::Borrowed` for standard methods, `Cow::Owned` for custom methods), plus bounds rejection when `custom_method_len > 64` or offset overflows slab.
  - `BatchBridge::publish_discovery` and `BatchBridge::withdraw_discovery` pending deduplication and sink flush ordering.
  - Round-trip of `encode_shm_discovery_withdraw`, `encode_shm_discovery_publish`, and `encode_shm_discovery_publish_overflow` through `decode_shm_discovery_event`.
- Update `TransportNode` literals in `src/rs/vertebra-core/benches/shm_transport.rs`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --features compression -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --benches --no-run
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core --all-targets --features compression -- -D warnings
```

## Acceptance Criteria

- `size_of::<TransportNode>() == 64` compiles and passes with `7 => "TRACE"` and `8 => "CONNECT"` preserved.
- `RESPONSE_FRAME_MAGIC == 0x56_52_45_32` (`VRE2`) and `RESPONSE_HEADER_SIZE == 24` replace `VRES`/`VRSF` everywhere in `vertebra-core`, preserving `flags` on small and overflow responses.
- `BatchSnapshot::method()` and `BatchSnapshot::method_cow()` return exact custom HTTP method names across `InProcess`, `Slab`, and `ShmSlot` without heap allocation on standard HTTP verbs.
- `BatchBridge` and SHM discovery channel encode and decode publish (inline and overflow) and withdraw frames.
- All `vertebra-core` unit, integration, and bench compilation checks pass with zero Clippy warnings.

## Notes & Discoveries

- `vertebra-http` and `vertebra-py` construct `TransportNode` literals directly; running `ch01:t02` and `ch01:t04` in Step 1 before `ch01:t01` and restoring `vertebra-http`/`vertebra-py` in Step 3 (`ch01:t07` and `ch01:t08`) ensures every task's crate-scoped checks compile cleanly. Workspace-wide `make lint` is therefore deferred until `ch01:t07` and `ch01:t08` complete.
- Exported `encode_shm_discovery_publish_payload` alongside `decode_shm_discovery_publish_payload` in `src/rs/vertebra-core/src/bridge.rs` so `ch01:t11` can write `"ds"` overflow region payloads using the shared wire codec.
- `RESPONSE_FRAME_MAGIC` is written as `0x5652_4532` (equal to `0x56_52_45_32`) to satisfy `clippy::mistyped_literal_suffixes` under `-D warnings`.
- `ShmBatchWriter::serialize_into` now advances `slab_offset` by `node.custom_method_len as usize` after `peer_addr_len` so multi-node batches with custom HTTP methods preserve exact per-node slab offsets.
