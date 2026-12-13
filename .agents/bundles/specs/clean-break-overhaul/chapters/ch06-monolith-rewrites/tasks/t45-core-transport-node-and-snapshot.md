---
type: Task
id: "ch06:t45"
chapter_id: ch06-monolith-rewrites
title: "Extract vertebra-core/src/transport/{node,snapshot}.rs from transport/mod.rs"
description: "Extract TransportNode, peer address codecs, and InProcessRequest into transport/node.rs and BatchSnapshot plus ShmBatchWriter into transport/snapshot.rs."
worksheet_format: compact
status: stable
state: in_progress
priority: high
verification_strategy: characterization
depends_on:
  - "ch06:t44"
read_set:
  - "src/rs/vertebra-core/src/transport/mod.rs::TransportNode"
  - "src/rs/vertebra-core/src/transport/mod.rs::BatchSnapshot"
files:
  - src/rs/vertebra-core/src/transport/mod.rs
  - src/rs/vertebra-core/src/transport/node.rs
  - src/rs/vertebra-core/src/transport/snapshot.rs
tests:
  - src/rs/vertebra-core/src/transport/tests.rs
estimated_loc: 200
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: core-transport
    resource: "repo:src/rs/vertebra-core/src/transport/mod.rs::TransportNode"
    title: "TransportNode descriptor and BatchSnapshot wire layout"
tags:
  - refactoring
  - rust
  - ipc
  - modularity
---

# Task ch06:t45 — Extract vertebra-core/src/transport/{node,snapshot}.rs from transport/mod.rs

## Objective & Scope Boundary

Complete the `src/rs/vertebra-core/src/transport/` decomposition by moving `TransportNode`, peer address helpers, and `InProcessRequest` into `transport/node.rs` and `BatchSnapshot` plus `ShmBatchWriter` into `transport/snapshot.rs`, leaving `Backend`, `Transport`, `TransportError`, `pub mod ring_pair;`, and `pub use` re-exports in `transport/mod.rs`[^core-transport].

## Bounded Read Manifest

- `src/rs/vertebra-core/src/transport/mod.rs::TransportNode` — 64-byte `#[repr(C)]` `TransportNode`, `NODE_FLAG_TLS`, `node_request_flags`, `PEER_ADDR_V4_LEN`, `PEER_ADDR_V6_LEN`, `encode_peer_addr`, `decode_peer_addr`, `InProcessPathQuery`, `InProcessRequest`, and compile-time `size_of::<TransportNode>() == 64` assertion.
- `src/rs/vertebra-core/src/transport/mod.rs::BatchSnapshot` — `ShmSlotHolder`, `SnapshotBacking`, `BatchSnapshot`, `BATCH_HEADER_SIZE`, `REQUEST_OVERFLOW_MAGIC`, `ShmBatchWriter`, `write_overflow_envelope_with`.

## Contracts & Edge Cases

- `src/rs/vertebra-core/src/transport/node.rs`:
  - Own `TransportNode`, peer-address constants/codecs, `InProcessPathQuery`, `InProcessRequest`, and the compile-time layout size assertion.
- `src/rs/vertebra-core/src/transport/snapshot.rs`:
  - Own `ShmSlotHolder`, `SnapshotBacking`, `BatchSnapshot`, `BATCH_HEADER_SIZE`, `REQUEST_OVERFLOW_MAGIC`, `ShmBatchWriter`, and `write_overflow_envelope_with`.
- `src/rs/vertebra-core/src/transport/mod.rs`:
  - Keep `pub mod ring_pair;`, `Backend`, `Transport`, `TransportError`, `map_ring_pair_error`, and `pub use` re-exports from `node`, `snapshot`, and `headers`.
  - Keep `ch05` removals absent (do not restore deleted `DataSlab`, `TransportArena`, or `BufferPool`).

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Full `transport` tests | Run `cargo test -p vertebra-core transport` | All `transport::tests` and `ring_pair` tests pass |
| Clippy and formatting | Run file-scoped `rustfmt --edition 2024 --check` and `cargo clippy -p vertebra-core --all-targets -- -D warnings` | Zero warnings |

## Verification

```bash
rustfmt --edition 2024 --check src/rs/vertebra-core/src/transport/mod.rs src/rs/vertebra-core/src/transport/node.rs src/rs/vertebra-core/src/transport/snapshot.rs
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core transport -q
```

## Acceptance Criteria

- `vertebra-core/src/transport/` contains `mod.rs`, `ring_pair.rs`, `node.rs`, `snapshot.rs`, `headers.rs`, and `tests.rs`.
- Compile-time `TransportNode` size assertion and all public exports stay intact.
- All checks pass with zero warnings.
