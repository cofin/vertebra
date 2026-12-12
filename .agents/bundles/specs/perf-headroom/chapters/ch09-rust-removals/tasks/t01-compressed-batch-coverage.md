---
type: Task
id: "perf-headroom:ch09:t01"
chapter_id: ch09-rust-removals
title: Test compressed batches at the snapshot; the bridge stops compressing
description: Add a snapshot test that decodes LZ4 and zstd slabs through new_with_flags, deserialize_from, and from_mpmc_slot, then remove the bridge's unused compression path and the tests that only covered it.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/rs/vertebra-core/src/transport/mod.rs
  - src/rs/vertebra-core/src/protocol/codec.rs
  - src/rs/vertebra-core/src/channel.rs
  - src/rs/vertebra-core/src/bridge.rs
files:
  - src/rs/vertebra-core/src/transport/mod.rs
  - src/rs/vertebra-core/src/bridge.rs
tests:
  - src/rs/vertebra-core/src/transport/mod.rs
  - src/rs/vertebra-core/src/bridge.rs
estimated_loc: 225
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: core-transport
    resource: repo:src/rs/vertebra-core/src/transport/mod.rs::BatchSnapshot
    title: "Snapshot constructors, serialization, and decompress_slab"
  - id: core-codec
    resource: repo:src/rs/vertebra-core/src/protocol/codec.rs
    title: "compress, CompressionCodec, and to_flags"
  - id: core-channel
    resource: repo:src/rs/vertebra-core/src/channel.rs::MpmcRing
    title: "In-memory MPMC ring used by the shared-memory request path"
  - id: core-bridge
    resource: repo:src/rs/vertebra-core/src/bridge.rs::BatchBridge
    title: "init_with_codec, try_compress_slab, and compression_tests"
tags: [cleanup, ipc, compression, tests]
---

# ch09:t01 — Test Compressed Batches at the Snapshot; the Bridge Stops Compressing

## Objective & Scope Boundary

Shared-memory batches decode compressed slabs through `BatchSnapshot::decompress_slab`, reached from `deserialize_from` and `from_shm_slot_holder_with_depth`, and slab snapshots decode through `new_with_flags`.[^core-transport] Today only the bridge's `compression_tests` build compressed snapshots, and they reach them through `init_with_codec`, which nothing outside `bridge.rs` tests calls.[^core-bridge]

This task first adds a snapshot test that proves every decode path still works (R9.2), then removes the bridge's compression path and `compression_tests` (R9.1).

Out of scope: the slab writer itself, `BufferPool`, and `init`'s four parameters stay until ch09:t03 and ch09:t04.

## Bounded Read Manifest

- `transport/mod.rs`: `BatchSnapshot::{new, new_with_flags, try_decompress_slab_opt, decompress_slab, from_mpmc_slot, serialized_size, serialize_into, deserialize_from, flags, path, query, headers_raw, body, node, len}` and the `mod tests` imports.
- `protocol/codec.rs`: `CompressionCodec`, `compress`, `CompressionCodec::to_flags`.[^core-codec]
- `channel.rs`: `MpmcRing::new`, `MpmcRing::try_send`, `MpmcRing::try_recv_view`.[^core-channel]
- `bridge.rs`: the `use` block, `BatchBridge` field `compression_codec`, `init`, `init_with_codec`, `seal_batch_locked`, `try_compress_slab`, and in `mod tests` the helpers `make_bridge`, `make_bridge_with_codec`, the struct literal inside `batch_writer_auto_seals_on_slab_or_arena_full`, and `mod compression_tests`.

## Contracts & Edge Cases

Step 1, before any bridge edit. Add `compressed_slab_snapshot_reads_every_field` to `transport/mod.rs` `mod tests`, gated `#[cfg(feature = "compression")]`. It passes on the base commit, because it tests kept code.

- Build one slab holding path `/echo`, query `q=1`, headers `hdr`, and body `"repeating data for compression ".repeat(50)`, plus one `TransportNode` with matching offsets and lengths, `method_tag` 1, `http_version_tag` 1, `handler_id` 7, `correlation_id` 9.
- A local helper `assert_echo(snap: &BatchSnapshot, compressed: bool)` asserts `len() == 1`, `path(0) == "/echo"`, `query(0) == Some("q=1")`, `headers_raw(0) == b"hdr"`, `body(0)` equals the body, `node(0).handler_id == 7`, `node(0).correlation_id == 9`, and `(flags() & flags::COMPRESSED != 0) == compressed`.
- For each of `CompressionCodec::Lz4` and `CompressionCodec::Zstd`: assert `compress(&slab, codec).len() < slab.len()`, then check three snapshots with `assert_echo(.., true)`:
  1. `BatchSnapshot::new_with_flags(compressed, nodes, codec.to_flags())`.
  2. That snapshot written with `serialize_into` into a buffer of `serialized_size()` bytes, then read back with `BatchSnapshot::deserialize_from`.
  3. The same bytes sent through `Arc::new(MpmcRing::new(4096, 4).unwrap())` with `try_send(&buf[..n], 0)`, received with `try_recv_view()`, and opened with `BatchSnapshot::from_mpmc_slot`.
- Uncompressed arm: `BatchSnapshot::new(slab, nodes)` through the same three paths, each with `assert_echo(.., false)`.

Step 2. Remove the bridge's compression path from `bridge.rs`:

| Remove | Note |
| --- | --- |
| `BatchBridge::init_with_codec` | Its body becomes `init`'s body without the codec. `init` keeps its four parameters. |
| Field `compression_codec` and its doc line | Also drop `compression_codec: ...` from every struct literal, including the one in `batch_writer_auto_seals_on_slab_or_arena_full`. |
| `BatchBridge::try_compress_slab` | `seal_batch_locked` always builds `BatchSnapshot::new_pooled`. |
| `make_bridge_with_codec` | Its body becomes `make_bridge`'s body. |
| `mod compression_tests` | Replaced by the step 1 test. |
| `use crate::protocol::codec::CompressionCodec;` | Last use goes. |

Removal search, per the chapter spec pattern, for `init_with_codec`, `try_compress_slab`, `compression_codec`, and `make_bridge_with_codec`. Before the edit, every hit is in `bridge.rs`. After the edit, none remains.

Edge cases:

- `cargo check --no-default-features` compiles `bridge.rs` without the `compression` feature, so no `#[cfg(feature = "compression")]` block may remain there.
- The `codec` bench still compresses and decompresses through `protocol::codec`; it is untouched.

## Test Matrix

| Test | Assertion |
| --- | --- |
| `transport::tests::compressed_slab_snapshot_reads_every_field` | Every field, and the compressed flag, read back through `new_with_flags`, `deserialize_from`, and `from_mpmc_slot` for LZ4, zstd, and no compression. |
| `bridge::tests::compression_tests::*` | Deleted; the test above covers decoding, and nothing compresses a batch after this task. |
| All other `bridge::` and `transport::` tests | Pass unchanged. |

## Verification

```bash
source .tmp/bench-env.sh
(cd src/rs && cargo test -q -p vertebra-core --lib -- transport::tests::compressed_slab_snapshot_reads_every_field)
(cd src/rs && cargo clippy -q -p vertebra-core --all-targets --features compression -- -D warnings \
  && cargo check -q -p vertebra-core --no-default-features \
  && cargo test -q -p vertebra-core --lib -- transport:: bridge:: \
  && cargo bench -p vertebra-core --features compression --bench codec -- --test)
```

Run the first command after step 1 and before step 2. The `vertebra-core` library tests do not link Python, so no interpreter variables are needed. No artifact is rebuilt.

## Acceptance Criteria

- The new test passes before and after step 2.
- Every Verification command passes.
- The removal search finds no hit after the edit.

[^core-transport]: repo:src/rs/vertebra-core/src/transport/mod.rs::BatchSnapshot
[^core-codec]: repo:src/rs/vertebra-core/src/protocol/codec.rs
[^core-channel]: repo:src/rs/vertebra-core/src/channel.rs::MpmcRing
[^core-bridge]: repo:src/rs/vertebra-core/src/bridge.rs::BatchBridge
