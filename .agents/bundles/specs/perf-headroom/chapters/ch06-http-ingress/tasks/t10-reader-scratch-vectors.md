---
type: Task
id: "perf-headroom:ch06:t10"
chapter_id: ch06-http-ingress
title: Reused shared-memory reader vectors
description: The shared-memory response reader keeps its completion, stream-frame, and publication vectors across wakes, completes batches through drain variants of complete_many that leave the caller's vector empty with its capacity, and clears leftover stream frames on the shutdown early return.
status: stable
state: pending
priority: P3
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch06:t01"]
read_set:
  - src/rs/vertebra-http/src/dispatcher/shm_reader.rs
  - src/rs/vertebra-http/src/dispatcher/mod.rs
  - src/rs/vertebra-http/src/dispatcher/shm.rs
  - src/rs/vertebra-http/src/dispatcher/bridge.rs
  - src/rs/vertebra-http/src/dispatcher/tests.rs
  - src/rs/vertebra-http/tests/it/dispatcher.rs
files:
  - src/rs/vertebra-http/src/dispatcher/shm_reader.rs
  - src/rs/vertebra-http/src/dispatcher/mod.rs
  - src/rs/vertebra-http/src/dispatcher/shm.rs
tests:
  - src/rs/vertebra-http/src/dispatcher/shm.rs
  - src/rs/vertebra-http/src/dispatcher/shm_reader.rs
  - src/rs/vertebra-http/tests/it/dispatcher.rs
estimated_loc: 190
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: drain
    resource: repo:src/rs/vertebra-http/src/dispatcher/shm_reader.rs::drain_worker
    title: "Per-wake vectors"
  - id: shm-complete
    resource: repo:src/rs/vertebra-http/src/dispatcher/shm.rs::ShmDispatcher
    title: "complete_many on the shared-memory dispatcher"
  - id: dispatcher
    resource: repo:src/rs/vertebra-http/src/dispatcher/mod.rs::Dispatcher
    title: "complete_many backend switch"
  - id: it-dispatcher
    resource: repo:src/rs/vertebra-http/tests/it/dispatcher.rs::test_shm_complete_many_unblocks_multiple_waiters
    title: "Batch completion coverage"
tags: [ipc, shm, allocation, performance]
---

# ch06:t10 — Reused Shared-Memory Reader Vectors

## Objective & Scope Boundary

`drain_worker` starts every call with three empty vectors, `completions`, `stream_frames`, and `messages` (R6.8).[^drain]
`Vec::new()` does not allocate; each vector allocates when its first frame of a wake arrives and frees its buffer at the end of the call, so a busy reader pays one allocation and one free per non-empty vector per call.
Move the three vectors into a scratch value owned by the reader loop, and complete batches without consuming the vector, so their capacity carries across wakes.
`ready` in `ShmDispatcher::complete_many` and `allocated_ids` in `dispatch_bridge_vec` are out of scope: neither has one owner.

## Bounded Read Manifest

- `shm_reader.rs` — `deliver_publications`, `drain_worker`, `run_worker_reader_async`, `run_worker_reader_polling`.
- `mod.rs` — `Dispatcher::complete_many`; its `Direct` arm drops the responses.[^dispatcher]
- `shm.rs` — `ShmDispatcher::new`, `complete_many`, `complete_one`, `flush_completed_ready`, and its tests.[^shm-complete]
- `bridge.rs` — `BridgeCorrelation::complete_many` (read only; not changed).
- `dispatcher/tests.rs::PubSubReaderHarness::start` — how a test builds a `RingPair` and an SHM `Dispatcher`.
- `vertebra-core` `RingPair::send_stream_frame_blocking` and `send_response_blocking` write test frames into the response ring.

## Contracts & Edge Cases

- New private `struct DrainScratch { completions: Vec<(u64, PendingResponse)>, stream_frames: Vec<ResponseStreamFrame>, messages: Vec<Bytes> }` in `shm_reader.rs`, with `Default`. Each reader loop (`run_worker_reader_async` and `run_worker_reader_polling`) owns one and passes `&mut` to every `drain_worker` call, including the final drains after shutdown.
- `drain_worker` gains a `scratch: &mut DrainScratch` parameter and clears nothing at entry. Every return path leaves all three vectors empty.
- `deliver_publications(dispatcher: &Dispatcher, messages: &mut Vec<Bytes>)` replaces `deliver_publications(dispatcher, Vec<Bytes>)`. It iterates `messages.drain(..)`; the no-sink branch logs the count and then calls `messages.clear()`.
- New `ShmDispatcher::complete_many_drain(&self, responses: &mut Vec<(u64, PendingResponse)>)` holds today's `complete_many` body, iterating `responses.drain(..)` and using `responses.pop()` in its single-item branch. `complete_many(Vec)` keeps its signature and calls it, so its tests do not change.
- New `Dispatcher::complete_many_drain(&self, responses: &mut Vec<(u64, PendingResponse)>)` matches today's `complete_many` switch:
  - `Shm` arm: `shm.complete_many_drain(responses)`.
  - `Bridge` arm: `bridge.complete_many(std::mem::take(responses))`, because no production path reaches it from the shared-memory reader.
  - `Direct` arm: `responses.clear()`, so the vector is empty on return, as every arm guarantees.
- The single-completion fast path in `drain_worker` stays: `pop` and `dispatcher.complete`.
- Shutdown early return: today `if shutdown.is_cancelled() { return (had_completions || publication_chunks) && stream_frames.is_empty(); }` drops the leftover `stream_frames` with the local vector. With a reused vector the code computes that boolean into a local first, then calls `scratch.stream_frames.clear()`, then returns the local. Without the clear, the next call (the final drain loop) still sees the stale frames, returns `false` even when it drained completions, and stops the final drain early.
- On the normal path, stream frames are dispatched with `for frame in scratch.stream_frames.drain(..)`.
- The boolean `drain_worker` returns does not change for any input.

## Test Matrix

| Test | Assertion |
| --- | --- |
| New `complete_many_drain_empties_and_keeps_capacity` in `shm.rs` | After draining a three-item batch across two shards, the vector is empty, its capacity is unchanged, and all three receivers resolve |
| New `drain_worker_after_cancel_clears_leftover_stream_frames` in a new `#[cfg(test)] mod tests` in `shm_reader.rs` | Build a `RingPair` with `RingPairConfig::default()`, `ShmDispatcher::new(vec![pair], 128, DEFAULT_STREAM_QUEUE_DEPTH)`, and `Dispatcher::from_shm`. Write one stream frame with `send_stream_frame_blocking(7, 200, FLAG_STREAMING, b"", b"x")` and cancel the token. The first `drain_worker` call returns `false` and leaves all three scratch vectors empty. Then write one unary frame with `send_response_blocking(9, 200, b"", b"ok")`; the second call returns `true`. |
| `test_shm_complete_many_unblocks_multiple_waiters`, `shm_reader_and_sweeper_exit_on_cancellation`, `shm_reader_stops_and_joins_before_reclaim_and_drains_after_respawn` in `tests/it/dispatcher.rs` | Pass unchanged[^it-dispatcher] |
| `dispatcher::tests` pub/sub reader tests, including `pubsub_stream_without_sink_drops_messages_and_keeps_reading` | Pass unchanged |

The cancel test is written with the change, because it calls the new signature; it fails if the early return skips the clear.

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
(cd src/rs && cargo clippy -q -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings)
(cd src/rs && cargo test -q -p vertebra-http --features tls,http3,compression --lib -- dispatcher::)
(cd src/rs && cargo test -q -p vertebra-http --features tls,http3,compression --test it -- dispatcher)
```

Measure end to end with the chapter's bracketed protocol, rebuilding the server binary for each side:

```bash
VERTEBRA_SERVER_BINARY="$SIDE/vertebra-server" TARGETS=vtb-shm-native-1w,vtb-shm-native-4w \
  SCENARIOS=hello,json make bench-run
```

Keep the change if `hello` on either target improves by more than its spread and no target and scenario regresses by more than its spread. Otherwise revert the change together with its two new tests, which exercise only the reverted code, and record the numbers.

## Acceptance Criteria

- Both new tests and the listed suites pass.
- Every `drain_worker` return path, including the shutdown early return, leaves the three scratch vectors empty.
- The commit body lists before and after values per target and scenario and the keep decision.

[^drain]: repo:src/rs/vertebra-http/src/dispatcher/shm_reader.rs::drain_worker
[^shm-complete]: repo:src/rs/vertebra-http/src/dispatcher/shm.rs::ShmDispatcher
[^dispatcher]: repo:src/rs/vertebra-http/src/dispatcher/mod.rs::Dispatcher
[^it-dispatcher]: repo:src/rs/vertebra-http/tests/it/dispatcher.rs::test_shm_complete_many_unblocks_multiple_waiters
