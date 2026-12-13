---
type: Task
id: "ch05:t01"
chapter_id: ch05-dead-code-and-dedup
title: "Delete the unused slab BatchWriter path from BatchBridge and simplify BatchBridge::init"
description: "Remove WriteRequest, BatchWriter, and the slab, arena, write-lock, buffer-pool, and codec fields from vertebra-core BatchBridge (~17 MiB startup RAM), leaving BatchBridge::init(max_workers) and submit_inprocess_batch as the only request path."
worksheet_format: full
status: stable
state: in_progress
priority: P0
verification_strategy: characterization
depends_on: []
read_set:
  - "src/rs/vertebra-core/src/bridge.rs:1-23"
  - "src/rs/vertebra-core/src/bridge.rs:468-522"
  - "src/rs/vertebra-core/src/bridge.rs:524-582"
  - "src/rs/vertebra-core/src/bridge.rs:909-970"
  - "src/rs/vertebra-core/src/bridge.rs:970-1026"
  - "src/rs/vertebra-core/src/bridge.rs:1148-1230"
  - "src/rs/vertebra-core/src/bridge.rs:1389-1440"
  - "src/rs/vertebra-core/src/lib.rs:45-49"
files:
  - src/rs/vertebra-core/src/bridge.rs
  - src/rs/vertebra-core/src/lib.rs
tests:
  - src/rs/vertebra-core/src/bridge.rs
estimated_loc: 230
plan_revision: 4
plan_commit: ea74084
state_revision: 1
claimed_by: codex:clean-break-ch05
claimed_at: 2026-12-13T05:21:00Z
commit: null
sources:
  - id: core-bridge
    resource: "repo:src/rs/vertebra-core/src/bridge.rs::BatchBridge"
    title: "In-process BatchBridge and unused slab BatchWriter"
  - id: core-transport
    resource: "repo:src/rs/vertebra-core/src/transport/mod.rs::InProcessRequest"
    title: "Zero-copy in-process request used by every embedded caller"
  - id: core-lib
    resource: "repo:src/rs/vertebra-core/src/lib.rs"
    title: "vertebra-core crate re-exports"
tags:
  - rust-core
  - dead-code
  - memory
---

# ch05:t01 — Delete the Unused Slab `BatchWriter` Path from `BatchBridge`

## Objective & Scope Boundary

`BatchBridge::init` allocates a 1 MiB `DataSlab`, a `TransportArena`, and a `BufferPool` of `channel_depth.max(16) + max_workers.max(1)` buffer pairs at startup (~17 MiB). Every production caller submits requests through `BatchBridge::submit_inprocess_batch(Vec<InProcessRequest>)`, so nothing outside the `bridge.rs` unit tests reaches the slab path[^core-bridge][^core-transport].

This task removes the slab path from `src/rs/vertebra-core/src/bridge.rs` and the `WriteRequest` re-export from `src/rs/vertebra-core/src/lib.rs`, and leaves `BatchBridge::init(max_workers: usize)` allocating nothing but channels[^core-lib].

Out of scope:

- `src/rs/vertebra-core/src/transport/mod.rs`. The slab types stay there until `ch05:t37` deletes them.
- `vertebra-http` and `vertebra-py` call sites. `ch05:t02` updates them. Those two crates do not compile between this task and `ch05:t02`, so this task verifies `vertebra-core` only.

## Bounded Read Manifest

- `src/rs/vertebra-core/src/bridge.rs:1-23` — module doc and imports.
- `src/rs/vertebra-core/src/bridge.rs:468-522` — `WriteRequest`, the `BatchBridge` fields, and `BatchWriter`.
- `src/rs/vertebra-core/src/bridge.rs:524-582` — `BatchBridge::init` and `BatchBridge::init_with_codec`.
- `src/rs/vertebra-core/src/bridge.rs:909-970` — `submit_inprocess_batch`, `batch_writer`, `push_request`, and `push_request_locked`.
- `src/rs/vertebra-core/src/bridge.rs:970-1026` — `seal_batch`, `seal_batch_locked`, and `try_compress_slab`.
- `src/rs/vertebra-core/src/bridge.rs:1148-1230` — `impl BatchWriter` and the test helpers `make_bridge`, `make_bridge_with_codec`, and `wr`.
- `src/rs/vertebra-core/src/bridge.rs:1389-1440` — the first slab-path unit tests.
- `src/rs/vertebra-core/src/lib.rs:45-49` — `pub use bridge::{..., WriteRequest}`.

## Symbol & Signature Contracts

**`src/rs/vertebra-core/src/bridge.rs` production code**

- Delete `pub struct WriteRequest<'a>` and `pub struct BatchWriter<'a>`.
- Delete the `BatchBridge` fields `arena`, `slab`, `write_lock`, `buffer_pool`, and `compression_codec`. Every other field stays.
- Replace `init` and `init_with_codec` with one function:

  ```rust
  /// Initialize the global bridge. Call once at startup.
  pub fn init(max_workers: usize) -> Result<(), &'static str>
  ```

  It builds the two channels, sets `consumer_count` to `max_workers.max(1)`, and returns `Err("bridge already initialized")` when `BRIDGE` is already set.
- Delete `batch_writer`, `push_request`, `push_request_locked`, `seal_batch`, `seal_batch_locked`, `try_compress_slab`, and the whole `impl BatchWriter<'_>` block.
- Keep `submit_inprocess_batch`, `poll_batch`, `try_poll_batch`, every response, stream, pubsub, discovery, realtime, and webtransport sink, and the notifier helpers.
- Imports: remove `use crate::protocol::codec::CompressionCodec;` and remove `BufferPool`, `DataSlab`, `TransportArena`, and `TransportNode` from the `crate::transport` import. Keep `Mutex`, `MutexGuard`, and `PoisonError` (used by `sse_detached`, `discovery`, and `lock_discovery`).
- Docs: the module doc reads `//! Zero-copy in-process batch bridge between the HTTP server and Python workers.` followed by one paragraph stating that embedded requests are submitted as `InProcessRequest` batches. The `submit_inprocess_batch` doc reads `/// Submit a zero-copy in-process request batch.`

**`src/rs/vertebra-core/src/lib.rs`**

- Remove `WriteRequest` from `pub use bridge::{...}`.

## Edge Cases & Error Semantics

- `BatchBridge::init(0)` stores a consumer count of `1`.
- A second `BatchBridge::init` call returns `Err("bridge already initialized")`.
- `submit_inprocess_batch(Vec::new())` returns `Err(TransportError::EmptyBatch)`.
- `TransportError::ArenaFull` and `TransportError::SlabFull` have no remaining match arm in `bridge.rs`. The variants themselves stay until `ch05:t37`.
- After the edit, remove any `use` the compiler reports as unused in `bridge.rs` and its test module. Do not add `#[allow]` attributes.

## Public-Seam Test Blueprint

All tests live in the existing `#[cfg(test)] mod tests` of `src/rs/vertebra-core/src/bridge.rs`.

Helpers:

- `make_bridge()` builds the `BatchBridge` literal directly with the remaining fields. Delete `make_bridge_with_codec`.
- Replace `wr` with:

  ```rust
  fn inproc(
      method_tag: u8,
      handler_id: u64,
      correlation_id: u64,
      path: &[u8],
      query: Option<&[u8]>,
      headers_raw: &[u8],
      body: &[u8],
  ) -> InProcessRequest
  ```

  It calls `InProcessRequest::new(method_tag, 1, handler_id, correlation_id, ...)` with `bytes::Bytes::copy_from_slice` for each buffer, an empty `Bytes` when `query` is `None`, and an empty `path_params_raw`.

Rewrite these tests so each group of `push_request` calls followed by `seal_batch` becomes one `submit_inprocess_batch(vec![inproc(...), ...])` call. Keep every snapshot assertion.

| Test at HEAD | Name after the task |
| --- | --- |
| `seal_empty_batch_returns_error` | `empty_inprocess_batch_returns_error` (asserts `EmptyBatch` from `submit_inprocess_batch(Vec::new())`) |
| `push_seal_poll_roundtrip` | `submit_poll_roundtrip` |
| `arena_resets_after_poll` | `consecutive_batches_stay_independent` |
| `multiple_batch_cycles` | `multiple_batch_cycles` |
| `push_with_all_fields` | `submit_with_all_fields` (builds `InProcessRequest::new(1, 2, 999, 42, ...)` directly) |
| `multi_consumer_poll_batch` | `multi_consumer_poll_batch` |
| `queue_64_batches_single_thread_without_deadlock` | `queue_64_batches_single_thread_without_deadlock` |

Delete these tests. Each one exercises only the removed slab path:

- `push_request_and_seal`
- `poll_batch_excludes_unsealed_next_batch`
- `batch_writer_serializes_competing_batches`
- `batch_writer_auto_seals_on_slab_or_arena_full`
- the whole `#[cfg(feature = "compression")] mod compression_tests` module
- `bridge_recovers_after_poisoned_write_lock`

Every other test in the module stays unchanged.

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml -p vertebra-core -- --check
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --all-features --locked -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --no-default-features --locked -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core --all-targets --all-features --locked -- -D warnings
```

## Acceptance Criteria

- [ ] `rg -n "WriteRequest|BatchWriter|init_with_codec|push_request|seal_batch|try_compress_slab|write_lock|buffer_pool|compression_codec" src/rs/vertebra-core/src/bridge.rs src/rs/vertebra-core/src/lib.rs` prints nothing.
- [ ] `BatchBridge::init(max_workers: usize)` is the only initializer and allocates no slab, arena, or buffer pool.
- [ ] The seven rewritten tests and every untouched `bridge.rs` test pass under `--all-features` and `--no-default-features`.
- [ ] Clippy passes for `vertebra-core` with `-D warnings`.

## Notes & Discoveries

- Run order for the Rust tasks: `ch05:t01`, `ch05:t37`, `ch05:t02`. Only `ch05:t02` restores a compiling `vertebra-http` and `vertebra-py`.
- `src/rs/vertebra-http/src/dispatcher/shm.rs` and `src/rs/vertebra-py/src/rsgi/http.rs` use `ShmBatchWriter`, which is a different type and is not touched.
