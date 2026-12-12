---
type: Task
id: "ch01:t07"
chapter_id: ch01-wire-routing-discovery
title: "Wire 64B TransportNode and PendingRequest.custom_method across vertebra-http dispatchers"
description: "Add custom_method to PendingRequest, wire 64-byte TransportNode custom HTTP method bytes through batcher, bridge dispatcher, SHM dispatcher, ASGI WS (updating hardcoded 56 to size_of::<TransportNode>()), realtime, and response struct literals in vertebra-http (#346)."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch01:t01"
read_set:
  - "src/rs/vertebra-http/src/batcher.rs:1-95"
  - "src/rs/vertebra-http/src/dispatcher/types.rs:1-59"
  - "src/rs/vertebra-http/src/dispatcher/bridge.rs:165-190"
  - "src/rs/vertebra-http/src/dispatcher/bridge.rs:455-485"
  - "src/rs/vertebra-http/src/dispatcher/bridge.rs:530-600"
  - "src/rs/vertebra-http/src/dispatcher/shm.rs:235-335"
  - "src/rs/vertebra-http/src/dispatcher/shm.rs:600-720"
  - "src/rs/vertebra-http/src/dispatcher/shm.rs:1110-1155"
  - "src/rs/vertebra-http/src/asgi_ws.rs:200-235"
  - "src/rs/vertebra-http/src/asgi_ws.rs:372-390"
  - "src/rs/vertebra-http/src/realtime.rs:475-505"
  - "src/rs/vertebra-http/src/response.rs:1070-1110"
  - "src/rs/vertebra-http/src/response.rs:1745-1765"
files:
  - src/rs/vertebra-http/src/batcher.rs
  - src/rs/vertebra-http/src/dispatcher/bridge.rs
  - src/rs/vertebra-http/src/dispatcher/shm.rs
  - src/rs/vertebra-http/src/dispatcher/types.rs
  - src/rs/vertebra-http/src/asgi_ws.rs
  - src/rs/vertebra-http/src/realtime.rs
  - src/rs/vertebra-http/src/response.rs
tests:
  - src/rs/vertebra-http/src/dispatcher/tests.rs
  - src/rs/vertebra-http/tests/it/dispatcher.rs
  - src/rs/vertebra-http/tests/it/collector.rs
  - src/rs/vertebra-http/tests/it/ingress_fastpath.rs
  - src/rs/vertebra-http/tests/it/spsc_violation.rs
estimated_loc: 135
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: ea60b4a6
sources:
  - id: transport-node
    resource: "repo:src/rs/vertebra-core/src/transport/mod.rs::TransportNode"
    title: "64-byte TransportNode descriptor"
  - id: http-response
    resource: "repo:src/rs/vertebra-http/src/response.rs::dispatch_request"
    title: "HTTP request dispatch constructing PendingRequest"
tags:
  - wire-protocol
  - custom-methods
  - dispatcher
  - http
  - rust
completed_at: 2026-12-12T22:22:55Z
blocked_reason: null
---

# Task ch01:t07 — Wire 64B TransportNode and PendingRequest.custom_method across vertebra-http dispatchers

## Objective & Scope Boundary

Complete the atomic `vertebra-http` struct update for 64-byte `TransportNode` and custom HTTP methods (`#346`), restoring full `vertebra-http` compilation after `ch01:t01`[^transport-node]:

1. Add `pub custom_method: bytes::Bytes` to `PendingRequest` in `src/rs/vertebra-http/src/batcher.rs` (updating all crate-internal struct literals in `asgi_ws.rs`, `realtime.rs`, `dispatcher/bridge.rs`, `dispatcher/shm.rs`, `response.rs`, and tests so `vertebra-http` compiles as one atomic unit).
2. Wire `PendingRequest.custom_method` into `InProcessRequest::with_custom_method` in `dispatcher/bridge.rs` and into the 64-byte `TransportNode` + data slab layout in `dispatcher/shm.rs`.
3. Update `src/rs/vertebra-http/src/asgi_ws.rs:382-383` (`client_chunk_limit`) from hardcoded `56` to `std::mem::size_of::<vertebra_core::transport::TransportNode>()` (64 bytes).
4. Keep `response.rs` edits strictly limited to populating `method_tag` via `method_tag_from_str` and `custom_method` (returning HTTP `501 Not Implemented` if a custom HTTP method exceeds `MAX_CUSTOM_METHOD_LEN = 64`) on its `PendingRequest` struct literals; full TLS/WS/discovery wiring in `response.rs` and `server.rs` belongs to `ch01:t09`.

Note on file count and Step 3 feature isolation: this task touches 7 files in `vertebra-http` because Rust requires all struct literals of `PendingRequest` and `TransportNode` in the same crate to update in one compilation unit. Verification passes `--no-default-features --features tls,http3,compression,mimalloc` so `vertebra-http`'s default `python` feature does not pull in `vertebra-py` while `ch01:t08` updates `vertebra-py`'s `TransportNode` literals in parallel during Step 3.

## Bounded Read Manifest

- `src/rs/vertebra-http/src/batcher.rs:1-95` — `PendingRequest` definition and `method_tag`.
- `src/rs/vertebra-http/src/dispatcher/types.rs:1-59` — dispatcher request types and batch-length calculation.
- `src/rs/vertebra-http/src/dispatcher/bridge.rs:165-190`, `455-485`, `530-600` — `PendingRequest` -> `InProcessRequest` conversion.
- `src/rs/vertebra-http/src/dispatcher/shm.rs:235-335`, `600-720`, `1110-1155` — SHM request slab encoding and `TransportNode` literals at lines 303 and 687.
- `src/rs/vertebra-http/src/asgi_ws.rs:200-235`, `372-390` — internal `PendingRequest` literal (`custom_method: Bytes::new()`) and `client_chunk_limit` hardcoded `56` at line 383.
- `src/rs/vertebra-http/src/realtime.rs:475-505` — internal `PendingRequest` literal (`custom_method: Bytes::new()`).
- `src/rs/vertebra-http/src/response.rs:1070-1110` and `1745-1765` — `PendingRequest` construction in `dispatch_routed_request` and `build_zpage_pending`[^http-response].

## Contracts & Edge Cases

- `PendingRequest` adds `pub custom_method: bytes::Bytes` (empty for standard methods `0..=8`; populated with UTF-8 method bytes when `method_tag == METHOD_TAG_CUSTOM`).
- In `dispatcher/shm.rs`:
  - Include `req.custom_method.len()` in slab size reservation calculations before writing each batch.
  - Append `req.custom_method.as_ref()` to the slab immediately after `peer_addr`, set `custom_method_len: req.custom_method.len() as u8` and `_reserved: [0; 7]` on `TransportNode` at lines 303 and 687.
- In `dispatcher/bridge.rs`:
  - Forward `custom_method` onto `InProcessRequest` via `.with_custom_method(req.custom_method)` when `method_tag == METHOD_TAG_CUSTOM`.
- In `response.rs` (at lines 1074–1101 and 1748–1759):
  - Compute `req_method_tag = vertebra_core::transport::method_tag_from_str(parts.method.as_str())`.
  - If `req_method_tag == METHOD_TAG_CUSTOM && parts.method.as_str().len() > MAX_CUSTOM_METHOD_LEN`, return HTTP `501 Not Implemented` before queuing.
  - Set `custom_method = if req_method_tag == METHOD_TAG_CUSTOM { Bytes::copy_from_slice(parts.method.as_str().as_bytes()) } else { Bytes::new() }`.
- In `asgi_ws.rs`:
  - Set `custom_method: Bytes::new()` on the internal `PendingRequest` literal at line 211.
  - Replace hardcoded `56` in `client_chunk_limit` (line 383) with `std::mem::size_of::<vertebra_core::transport::TransportNode>()`.
- In `realtime.rs`: set `custom_method: Bytes::new()` on the internal `PendingRequest` literal at line 484.

## Test Matrix

- Update `PendingRequest` literals in `src/rs/vertebra-http/src/dispatcher/tests.rs` and `src/rs/vertebra-http/tests/it/{dispatcher,collector,ingress_fastpath,spsc_violation}.rs`.
- Add dispatcher round-trip tests in `src/rs/vertebra-http/src/dispatcher/tests.rs` and `tests/it/dispatcher.rs`:
  - Custom method `PROPFIND` passes through `BridgeDispatcher` into `BatchSnapshot::method(0) == "PROPFIND"`.
  - Custom method `PURGE` passes through `ShmDispatcher` into `BatchSnapshot::method(0) == "PURGE"` with `node.method_tag == METHOD_TAG_CUSTOM` and `node.custom_method_len == 5`.
  - Standard methods `GET`, `TRACE` (tag 7), and `CONNECT` (tag 8) keep `custom_method_len == 0` with zero extra slab bytes.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --no-default-features --features tls,http3,compression,mimalloc --lib dispatcher -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --no-default-features --features tls,http3,compression,mimalloc --test it dispatcher collector ingress_fastpath spsc_violation -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets --no-default-features --features tls,http3,compression,mimalloc -- -D warnings
```

## Acceptance Criteria

- `vertebra-http` compiles cleanly against 64-byte `TransportNode` and 24-byte `VRE2`.
- `src/rs/vertebra-http/src/asgi_ws.rs:383` uses `std::mem::size_of::<TransportNode>()` instead of hardcoded `56`.
- Custom HTTP methods round-trip accurately across both `BridgeDispatcher` and `ShmDispatcher` into `BatchSnapshot::method()`.
- All targeted `vertebra-http` tests and Clippy checks pass with zero warnings.
