---
type: Task
id: "perf-headroom:ch09:t07"
chapter_id: ch09-rust-removals
title: Remove uncalled vertebra-core methods
description: Delete Transport::notify_request, BatchSnapshot::from_spsc_slot, BatchSnapshot::body_bytes_owned, and BatchBridge::submit_responses_async, port their test callers to production methods, and keep try_recv_responses.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch09:t04", "perf-headroom:ch09:t06"]
read_set:
  - src/rs/vertebra-core/src/transport/mod.rs
  - src/rs/vertebra-core/src/bridge.rs
  - src/rs/vertebra-core/src/channel.rs
  - src/rs/vertebra-http/tests/it/server.rs
files:
  - src/rs/vertebra-core/src/transport/mod.rs
  - src/rs/vertebra-core/src/bridge.rs
  - src/rs/vertebra-http/tests/it/server.rs
tests:
  - src/rs/vertebra-core/src/transport/mod.rs
  - src/rs/vertebra-core/src/bridge.rs
  - src/rs/vertebra-http/tests/it/server.rs
estimated_loc: 90
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: core-transport
    resource: repo:src/rs/vertebra-core/src/transport/mod.rs::Transport
    title: "Transport, Backend, and BatchSnapshot constructors and accessors"
  - id: core-bridge
    resource: repo:src/rs/vertebra-core/src/bridge.rs::BatchBridge
    title: "Bridge response submission"
  - id: core-channel
    resource: repo:src/rs/vertebra-core/src/channel.rs::MpmcRing
    title: "In-memory MPMC ring for the ported corrupt-slot test"
tags: [cleanup, ipc, transport]
---

# ch09:t07 — Remove Uncalled vertebra-core Methods

## Objective & Scope Boundary

Remove four `pub` methods that no production path calls (R9.3), plus the private items that only they reach.[^core-transport][^core-bridge] Port each test caller to the production method that does the same work.

`BatchBridge::try_recv_responses` stays: `vertebra-http` `tests/it/server.rs` and `tests/it/dispatcher.rs` drain the fallback channel with it, and no non-blocking production receive exists.

This task follows ch09:t04, which edits `bridge.rs` and `tests/it/server.rs`, and ch09:t06, the last edit to `transport/mod.rs`.

## Bounded Read Manifest

- `transport/mod.rs`: `Backend::notify_request`, `Transport::notify_request`, `ShmSlotHolder`, `BatchSnapshot::from_spsc_slot`, `from_mpmc_slot`, `body_bytes_owned`, the `use crate::channel::{...}` line, and test `batch_snapshot_rejects_corrupt_compressed_slab_and_oversized_node`.
- `bridge.rs`: `submit_responses`, `submit_responses_async`, and test `inprocess_batch_exceeding_1mib_and_direct_response_sink`.
- `channel.rs`: `MpmcRing::new`, `MpmcRing::try_send`, `MpmcRing::try_recv_view`.[^core-channel]
- `vertebra-http/tests/it/server.rs`: every `body_bytes_owned` and `submit_responses_async` call.

## Contracts & Edge Cases

| Remove | Also remove | Port |
| --- | --- | --- |
| `Transport::notify_request` | `Backend::notify_request`, whose only caller it is | None; no test calls either. |
| `BatchSnapshot::from_spsc_slot` | `ShmSlotHolder::Spsc` and its `as_slice` arm; `SlotView` from the `use crate::channel` line if unused | The SPSC block of `batch_snapshot_rejects_corrupt_compressed_slab_and_oversized_node` builds `Arc::new(MpmcRing::new(4096, 4).unwrap())`, sends `corrupt_buf` with `try_send(&corrupt_buf, 0)`, and asserts `BatchSnapshot::from_mpmc_slot(view)` fails with `TransportError::CorruptSegment(_)`. |
| `BatchSnapshot::body_bytes_owned` | None | `bridge.rs` test: replace `assert_eq!(snap.body_bytes_owned(0), payload)` with `assert_eq!(snap.body(0), payload.as_ref())`. `tests/it/server.rs`: `body: bytes::Bytes::copy_from_slice(batch.body(i))`, two sites. |
| `BatchBridge::submit_responses_async` | None | `tests/it/server.rs`: `let _ = bridge.submit_responses(responses);` in place of the awaited call, four sites. |

Removal search, per the chapter spec pattern, for `notify_request`, `from_spsc_slot`, `body_bytes_owned`, and `submit_responses_async`, plus `grep -rn 'Spsc(' src/rs .agents/bundles/knowledge .agents/bundles/product` for the holder variant. `-w notify_request` does not match `notify_request_if_sleeping`. Before the edit, every hit is in `transport/mod.rs`, `bridge.rs`, `tests/it/server.rs`, or the `Spsc(SlotView)` text in `knowledge/domains/ipc/transport-and-rings.md`. After the edit, only that knowledge text remains, and ch09:t19 rewrites it.

Edge cases:

- `body_bytes_owned` cloned an in-process body without a copy. The ported `tests/it/server.rs` workers copy instead; they echo small test bodies, so no assertion depends on pointer identity.
- `submit_responses` returns the same `Result` type as the async wrapper.

## Test Matrix

| Test | Assertion |
| --- | --- |
| `transport::tests::batch_snapshot_rejects_corrupt_compressed_slab_and_oversized_node` | Both `deserialize_from` cases and the MPMC slot case fail with `CorruptSegment`. |
| `bridge::tests::inprocess_batch_exceeding_1mib_and_direct_response_sink` | Every other assertion unchanged; body equality via `body(0)`. |
| `vertebra-http` integration tests in `tests/it/server.rs` that use the bridge worker loop | Pass unchanged. |

## Verification

```bash
source .tmp/bench-env.sh
(cd src/rs && cargo clippy -q -p vertebra-core -p vertebra-http --all-targets --features tls,compression -- -D warnings \
  && cargo test -q -p vertebra-core --lib -- transport:: bridge::)
(
  py_home="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
  py_site="$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
  py_lib="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')"
  export PYTHONHOME="$py_home" PYTHONPATH="$PWD/src/py:$py_site" LD_LIBRARY_PATH="$py_lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
  cd src/rs && cargo test -q -p vertebra-http --features tls,compression --test it -- server::
)
```

No artifact is rebuilt.

## Acceptance Criteria

- Every Verification command passes.
- `try_recv_responses` still exists and its two `vertebra-http` drain helpers compile unchanged.

[^core-transport]: repo:src/rs/vertebra-core/src/transport/mod.rs::Transport
[^core-bridge]: repo:src/rs/vertebra-core/src/bridge.rs::BatchBridge
[^core-channel]: repo:src/rs/vertebra-core/src/channel.rs::MpmcRing
