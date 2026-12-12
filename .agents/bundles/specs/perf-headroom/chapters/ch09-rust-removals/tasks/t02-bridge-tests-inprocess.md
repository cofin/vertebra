---
type: Task
id: "perf-headroom:ch09:t02"
chapter_id: ch09-rust-removals
title: Bridge tests submit in-process batches
description: Port the bridge tests that cover live behaviour from the slab writer to submit_inprocess_batch with the same assertions, and delete the tests that cover only the writer.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch09:t01"]
read_set:
  - src/rs/vertebra-core/src/bridge.rs
  - src/rs/vertebra-core/src/transport/mod.rs
files:
  - src/rs/vertebra-core/src/bridge.rs
tests:
  - src/rs/vertebra-core/src/bridge.rs
estimated_loc: 245
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: core-bridge
    resource: repo:src/rs/vertebra-core/src/bridge.rs::BatchBridge
    title: "Bridge tests and submit_inprocess_batch"
  - id: core-transport
    resource: repo:src/rs/vertebra-core/src/transport/mod.rs::InProcessRequest
    title: "Zero-copy request entry used by the ported tests"
tags: [cleanup, ipc, bridge, tests]
---

# ch09:t02 — Bridge Tests Submit In-Process Batches

## Objective & Scope Boundary

Embedded ingress reaches the bridge only through `submit_inprocess_batch`.[^core-bridge] Six bridge tests exercise polling, multi-consumer delivery, and response draining through the slab writer instead. This task moves them to `submit_inprocess_batch` with the same assertions and deletes the tests that cover only the writer (R9.1), so ch09:t03 can delete the writer with no live coverage attached.

Only `bridge.rs` `mod tests` changes. Production code is untouched.

## Bounded Read Manifest

- `bridge.rs` `mod tests`: helpers `make_bridge` and `wr`, and the tests named in the table below.
- `transport/mod.rs`: `InProcessRequest::new` and `InProcessRequest::query_str`, which returns `None` for an empty query.[^core-transport]

## Contracts & Edge Cases

Add one helper and remove `wr`, whose last caller goes here:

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

It returns `InProcessRequest::new(method_tag, 1, handler_id, correlation_id, Bytes::copy_from_slice(path), Bytes::copy_from_slice(query.unwrap_or(b"")), Bytes::copy_from_slice(headers_raw), Bytes::copy_from_slice(body), Bytes::new())`. Each `push_request` and `seal_batch` pair becomes one `bridge.submit_inprocess_batch(vec![...]).unwrap()` holding the same requests in the same order.

| Test today | Action | Assertions kept |
| --- | --- | --- |
| `seal_empty_batch_returns_error` | Rename to `submit_empty_batch_returns_error`; call `submit_inprocess_batch(vec![])` | `TransportError::EmptyBatch`. |
| `push_seal_poll_roundtrip` | Rename to `submit_poll_roundtrip` | Every field assertion, including `query(0) == None` and the empty body. |
| `multiple_batch_cycles` | Port | Five cycles of three requests; every path. |
| `push_with_all_fields` | Rename to `submit_with_all_fields`; build `InProcessRequest::new(1, 2, 999, 42, ...)` directly, because `inproc` fixes `http_version_tag` at 1 | `method_tag` 1, handler, correlation, path, query, body, decoded header; add `node(0).http_version_tag == 2`. |
| `multi_consumer_poll_batch` | Port; the comment before the producer loop becomes "Submit N batches while the consumers drain them." | Ten batches reach three consumers. |
| `queue_64_batches_single_thread_without_deadlock` | Port | 64 polls, 64 drained responses, 500 ms bound. |
| `push_request_and_seal` | Delete | Writer only. |
| `arena_resets_after_poll` | Delete | Arena reset only; `multiple_batch_cycles` covers repeated batches. |
| `poll_batch_excludes_unsealed_next_batch` | Delete | Unsealed state exists only in the writer. |
| `batch_writer_serializes_competing_batches` | Delete | Writer lock only. |
| `batch_writer_auto_seals_on_slab_or_arena_full` | Delete | Writer only. |
| `bridge_recovers_after_poisoned_write_lock` | Unchanged here | ch09:t03 deletes it with the lock. |

Edge cases:

- An in-process request with an empty query reads back as `None`, so the ported round trip keeps `query(0) == None`.
- `make_bridge` still builds the writer fields in this task; ch09:t03 trims it.

## Test Matrix

| Test | Assertion |
| --- | --- |
| The six ported tests | As listed above. |
| All other `bridge::` tests | Pass unchanged. |

## Verification

```bash
source .tmp/bench-env.sh
(cd src/rs && cargo clippy -q -p vertebra-core --all-targets --features compression -- -D warnings \
  && cargo test -q -p vertebra-core --lib -- bridge::)
```

The `vertebra-core` library tests do not link Python. No artifact is rebuilt.

## Acceptance Criteria

- Every Verification command passes.
- `grep -n 'push_request\|seal_batch\|batch_writer' src/rs/vertebra-core/src/bridge.rs` matches inside `mod tests` only in `bridge_recovers_after_poisoned_write_lock`.

[^core-bridge]: repo:src/rs/vertebra-core/src/bridge.rs::BatchBridge
[^core-transport]: repo:src/rs/vertebra-core/src/transport/mod.rs::InProcessRequest
