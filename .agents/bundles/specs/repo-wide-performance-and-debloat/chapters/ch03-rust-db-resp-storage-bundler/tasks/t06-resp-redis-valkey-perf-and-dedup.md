---
type: Task
id: "ch03:t06"
chapter_id: ch03-rust-db-resp-storage-bundler
title: "Optimize vertebra-resp hot paths and consolidate redis/valkey PyO3 layer"
description: "Wrap 256 KiB ClusterTopology in Arc, stop draining idle sockets on L1 cache hits, eliminate codec format!/scalar find_crlf/write_buf allocs, and share PyO3 client/pipeline/pubsub macros across vertebra-redis and vertebra-valkey."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/rs/vertebra-db/build.rs
  - src/rs/vertebra-resp/Cargo.toml
  - src/rs/vertebra-resp/src/client.rs
  - src/rs/vertebra-resp/src/cluster.rs
  - src/rs/vertebra-resp/src/codec.rs
  - src/rs/vertebra-resp/src/transport.rs
  - src/rs/vertebra-resp/src/tracking.rs
  - src/rs/vertebra-resp/src/py_commands.rs
  - src/rs/vertebra-redis/src/lib.rs
  - src/rs/vertebra-redis/src/py_client.rs
  - src/rs/vertebra-redis/src/pubsub.rs
  - src/rs/vertebra-valkey/src/lib.rs
  - src/rs/vertebra-valkey/src/client.rs
  - src/rs/vertebra-valkey/src/pubsub.rs
files:
  - src/rs/vertebra-resp/Cargo.toml
  - src/rs/vertebra-resp/build.rs
  - src/rs/vertebra-resp/src/client.rs
  - src/rs/vertebra-resp/src/cluster.rs
  - src/rs/vertebra-resp/src/codec.rs
  - src/rs/vertebra-resp/src/transport.rs
  - src/rs/vertebra-resp/src/tracking.rs
  - src/rs/vertebra-resp/src/py_commands.rs
  - src/rs/vertebra-redis/src/lib.rs
  - src/rs/vertebra-redis/src/py_client.rs
  - src/rs/vertebra-redis/src/pubsub.rs
  - src/rs/vertebra-valkey/src/lib.rs
  - src/rs/vertebra-valkey/src/client.rs
  - src/rs/vertebra-valkey/src/pubsub.rs
tests:
  - src/rs/vertebra-redis/tests/redis_client.rs
  - src/rs/vertebra-valkey/tests/valkey_client.rs
  - src/rs/vertebra-valkey/tests/valkey_cluster_sentinel.rs
estimated_loc: 2600
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:55:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: repo-audit
    resource: ../../../research/repo-wide-performance-and-debloat_20261219.md
    title: "RESP3 hot-path and Redis/Valkey consolidation audit"
  - id: rs-resp-client
    resource: repo:src/rs/vertebra-resp/src/client.rs
    title: "RESP3 ClusterTopology clone and drain_pooled_tracking_pushes"
  - id: rs-resp-codec
    resource: repo:src/rs/vertebra-resp/src/codec.rs
    title: "RESP command encoding format! and scalar find_crlf"
  - id: rs-resp-transport
    resource: repo:src/rs/vertebra-resp/src/transport.rs
    title: "RespConnection write_buf split/freeze reallocation"
  - id: rs-redis-client
    resource: repo:src/rs/vertebra-redis/src/py_client.rs
    title: "Redis PyO3 client and pipeline bindings"
  - id: rs-valkey-client
    resource: repo:src/rs/vertebra-valkey/src/client.rs
    title: "Valkey PyO3 client and pipeline bindings"
tags:
  - rust
  - resp
  - redis
  - valkey
  - performance
  - debloat
---

# Optimize vertebra-resp hot paths and consolidate redis/valkey PyO3 layer

## Objective & Scope Boundary

1. **Arc-shared cluster topology (`src/rs/vertebra-resp/src/client.rs::RespEngine::{refresh_cluster_topology, ensure_cluster_topology}`, `src/rs/vertebra-resp/src/cluster.rs`)**[^rs-resp-client]: Store `topology: parking_lot::RwLock<Arc<ClusterTopology>>` in `RespEngine` and return `Arc<ClusterTopology>` from `ensure_cluster_topology` and `refresh_cluster_topology`, eliminating the 256 KiB per-command `Vec<Option<usize>>` clone (`3–20x` cluster hot-path gain)[^repo-audit].
2. **Eliminate L1 cache-hit pool drain (`src/rs/vertebra-resp/src/client.rs::RespEngine::drain_pooled_tracking_pushes`, `src/rs/vertebra-resp/src/tracking.rs`)**[^rs-resp-client]: Stop popping and non-blocking draining every idle socket from `self.pools` on every L1 client-side cache hit; apply invalidations on push receipt (RESP3 push callback or RESP2 redirect task) and clear cached entries when a tracked connection disconnects or resets.
3. **Zero-alloc RESP codec & transport (`codec.rs`, `transport.rs`, `Cargo.toml`)**[^rs-resp-codec][^rs-resp-transport]: Add already-locked `itoa = "1"` and `memchr = "2"` to `vertebra-resp/Cargo.toml`; replace `format!("*{}\r\n")` / `format!("${}\r\n")` in `encode_owned_command` with direct `itoa::Buffer` writes into `BytesMut`; replace scalar `find_crlf` with `memchr::memchr(b'\r', ...)`; write `&self.write_buf` directly in `execute_single`/`execute_batch` and call `self.write_buf.clear()` without `.split().freeze()` reallocations.
4. **Shared Redis/Valkey PyO3 macros & macOS PyO3 test linking (`py_commands.rs`, `vertebra-resp/build.rs`, `vertebra-redis`, `vertebra-valkey`)**[^rs-redis-client][^rs-valkey-client]: Extract shared declarative client, pipeline, and pubsub `#[pymethods]` delegation macros into `vertebra-resp/src/py_commands.rs` and collapse duplicate wrappers in `vertebra-redis` and `vertebra-valkey` (`-1,950` to `-2,900` prod LOC)[^repo-audit]. Add `[build-dependencies] pyo3-build-config = { workspace = true }`, `[dev-dependencies] pyo3 = { workspace = true, features = ["auto-initialize"] }`, and `src/rs/vertebra-resp/build.rs` (mirroring `src/rs/vertebra-db/build.rs`'s `use_pyo3_cfgs()` + `-Wl,-rpath,{lib_dir}` when `CARGO_FEATURE_PYO3` is enabled, or running via `Makefile`'s `rust_test_env` / crate-linked test harness) so `cargo test -p vertebra-resp --all-features --lib` links reliably against `libpython` on macOS.

Out of scope: changing exported Python class names, method signatures, `.pyi` paths, or `module-name` values.

## Bounded Read Manifest

- `src/rs/vertebra-resp/Cargo.toml` — crate dependencies and `pyo3` feature flag.
- `src/rs/vertebra-resp/src/{client,cluster,codec,transport,tracking,py_commands}.rs` — topology storage, tracking drain, RESP codec, connection framing, and shared command executors.
- `src/rs/vertebra-redis/src/{lib,py_client,pubsub}.rs` and `src/rs/vertebra-valkey/src/{lib,client,pubsub}.rs` — sync/async client, pipeline, and listener classes.

## Contracts & Edge Cases

- `ClusterTopology` updates replace the `Arc` pointer atomically under the write lock while readers clone only the `Arc` reference count; `replica_rr: AtomicUsize` continues round-robin selection across shared `Arc` readers.
- L1 invalidation semantics must remain strict: server `invalidate` pushes (including `null` flush-all pushes) still evict L1 keys promptly, and disabling/closing/reconnecting a tracking connection clears stale cache state without draining unrelated idle sockets on read hits.
- `RespConnection::write_buf` must be cleared on both success and write timeout/error paths so partial frames never leak into the next command; cap retained buffer capacity (for example, shrink if capacity exceeds 64 KiB after a huge payload).
- Shared PyO3 macros must preserve every Redis-specific method (such as `spublish`, `zrangebyscore`) and Valkey-specific method (such as Valkey 9.0 hash-field TTL `hexpire`/`httl`, token refresh hooks) with exact `stubtest` parity.

## Test Matrix

| Case | Target | Assertion |
|---|---|---|
| `Arc<ClusterTopology>` pointer stability | `vertebra-resp` `client`/`cluster` tests, `valkey_cluster_sentinel.rs` | Repeated `ensure_cluster_topology` returns `Arc::ptr_eq` handle; `MOVED`/`ASK` updates swap the `Arc` cleanly |
| L1 hit without idle-pool sweep | `vertebra-resp` `tracking`/`client` unit tests | L1 cache hit does not lock/drain idle pool buckets; server `invalidate` push and reconnect still invalidate cached keys |
| Zero-alloc codec & `memchr` CRLF | `vertebra-resp` `codec` unit tests | `encode_owned_command` and `try_decode_frame` match exact RESP2/RESP3 wire framing across split frames, embedded `\r` without `\n`, and large bulk strings |
| Redis & Valkey PyO3 parity | `redis_client.rs`, `valkey_client.rs` | All sync/async client, pipeline, and pubsub tests pass after macro deduplication (`-1.95k–2.9k` prod LOC) |

## Verification

```bash
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-resp -p vertebra-redis -p vertebra-valkey --all-features --lib -- -D warnings && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-resp --all-features --lib -- --quiet && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-redis --test redis_client -- --quiet && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-valkey --test valkey_client -- --quiet
```

## Acceptance Criteria

1. `RespEngine` stores `Arc<ClusterTopology>` with zero 256 KiB per-command topology clones and zero idle-pool sweep on L1 cache hits.
2. `vertebra-resp` codec and transport eliminate `format!` allocations, scalar `find_crlf`, and `write_buf.split().freeze()` reallocations.
3. `vertebra-redis` and `vertebra-valkey` share PyO3 client/pipeline/pubsub macros removing 1,950–2,900 prod LOC with all tests passing.

[^repo-audit]: `../../../research/repo-wide-performance-and-debloat_20261219.md`
[^rs-resp-client]: `src/rs/vertebra-resp/src/client.rs`
[^rs-resp-codec]: `src/rs/vertebra-resp/src/codec.rs`
[^rs-resp-transport]: `src/rs/vertebra-resp/src/transport.rs`
[^rs-redis-client]: `src/rs/vertebra-redis/src/py_client.rs`
[^rs-valkey-client]: `src/rs/vertebra-valkey/src/client.rs`
