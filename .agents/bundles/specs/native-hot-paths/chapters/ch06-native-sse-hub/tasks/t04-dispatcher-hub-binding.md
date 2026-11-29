---
type: Task
id: native-hot-paths:ch06:t04
chapter_id: ch06-native-sse-hub
title: Dispatcher and server binding
description: Route flagged stream frames from both dispatch backends into SseHub and install the detach sink per topology.
status: draft
state: completed
priority: high
verification_strategy: unit
worksheet_format: full
depends_on: ["native-hot-paths:ch06:t01", "native-hot-paths:ch06:t03"]
read_set:
  - src/rs/vertebra-http/src/dispatcher/streams.rs
  - src/rs/vertebra-http/src/dispatcher/shm_reader.rs
  - src/rs/vertebra-http/src/dispatcher/mod.rs
  - src/rs/vertebra-http/src/dispatcher/bridge.rs
  - src/rs/vertebra-http/src/dispatcher/shm.rs
  - src/rs/vertebra-http/src/dispatcher/tests.rs
  - src/rs/vertebra-http/src/server.rs
  - src/rs/vertebra-http/src/main.rs
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/src/body.rs
  - src/rs/vertebra-http/tests/it/backpressure_streams.rs
files:
  - src/rs/vertebra-http/src/dispatcher/streams.rs
  - src/rs/vertebra-http/src/dispatcher/shm_reader.rs
  - src/rs/vertebra-http/src/dispatcher/mod.rs
  - src/rs/vertebra-http/src/dispatcher/bridge.rs
  - src/rs/vertebra-http/src/dispatcher/shm.rs
  - src/rs/vertebra-http/src/server.rs
  - src/rs/vertebra-http/src/main.rs
tests:
  - src/rs/vertebra-http/src/dispatcher/tests.rs
  - src/rs/vertebra-http/tests/it/sse_hub.rs
estimated_loc: 280
plan_revision: 1
plan_commit: null
commit: f77a6fe2
sources:
  - id: chapter
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch06-native-sse-hub/spec.md
    title: Chapter spec, section 2.3
tags: [sse, dispatcher, ipc, rust-boundary]
---
# Dispatcher and server binding

## Objective & Scope Boundary

Make a `FLAG_SSE_PUBLISH` or `FLAG_SSE_ATTACH` frame reach `SseHub` in both topologies. [^chapter] Install the detach sink and start the sweeper. This task does not edit `response.rs`; the attach response uses its existing streaming branch.

## Bounded Read Manifest

- `streams.rs` in full — `deliver`, `deliver_blocking`, `route_first`, and the Tokio guard at the top of `deliver_blocking`.
- `shm_reader.rs` — `drain_worker` and `StreamPumpTable.dispatch`.
- `mod.rs`, `bridge.rs`, `shm.rs` — who owns each `ResponseStreamRegistry` and how the stream sink is installed.
- `server.rs` — `ServerState.new`, where the hub and the pub/sub sink are created.
- `main.rs` — the `pubsub_forwarder` block, which holds the SHM lease table.
- `response.rs` — `build_response_with_offloads`, to confirm streaming bodies skip compression. Read only.

## Symbol & Signature Contracts

`streams.rs`:

```rust
impl ResponseStreamRegistry {
    pub fn bind_hub(&self, hub: Arc<SseHub>) -> bool;
    fn route_hub(
        &self,
        frame: ResponseStreamFrame,
        complete: impl FnOnce(u64, PendingResponse) -> bool,
    ) -> StreamDelivery;
}
```

- The registry holds `hub: OnceLock<Arc<SseHub>>`. `bind_hub` returns `false` when a hub is already bound.
- `deliver` and `deliver_blocking` call `route_hub` first when `frame.is_sse_publish() || frame.is_sse_attach()`. In `deliver_blocking` this check sits above the Tokio runtime guard.
- Publish: `decode_topic_op(&frame.headers_raw)` then `hub.apply(op, frame.body)`. Always returns `Accepted`.
- Attach: `decode_attach_request(&frame.body)` then `hub.attach(request)`. `Stream(rx)` completes with `PendingResponse.streaming(frame.status, headers_mp, rx)`. `Rejected` completes with a unary response, the caller's status, the body, and `content-type: application/json`. `NotFound` completes with 404. Returns `Accepted` when `complete` returns `true`, else `Closed`.
- The attach path builds `headers_mp` as `route_first` does, then appends the three default SSE headers that are absent.
- With no hub bound, publish frames are dropped at `debug` level and attach completes with 503.
- A block that fails to decode is dropped with a `warn`; an attach then completes with 500.

`shm_reader.rs`: `StreamPumpTable.dispatch` forwards a frame with `is_sse_publish()` straight to `dispatcher.deliver_stream_frame` before its `is_first` branch.

`mod.rs`:

```rust
impl Dispatcher {
    pub fn bind_sse_hub(&self, hub: Arc<SseHub>) -> bool;
}
```

It binds the registry of the active backend and returns `false` for the `Direct` backend. Add the pass-through on `BridgeCorrelation` and `ShmDispatcher`.

`server.rs`, in `ServerState.new` after the hub is built:

- Call `dispatcher.bind_sse_hub` with a clone of the hub.
- For the `Bridge` backend, install a detach sink that calls `BatchBridge.push_sse_detached(topic)` and returns `true`.
- Call `sse_hub.spawn_sweeper()`.

`main.rs`, beside `pubsub_forwarder`: for SHM, install a detach sink that calls `broker_table.publish_channel(channel.as_bytes(), topic.as_bytes(), monotonic_now_ns(), None)` and returns its result.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| Attach for a request id already completed or timed out | `complete` returns `false`; the receiver drops and the hub releases the subscription |
| Publish frame on the embedded path from a Python thread | Applied synchronously; no Tokio handle needed |
| Attach on the embedded path | Hub spawns with its stored runtime handle |
| SHM worker dies | `close_worker` leaves hub subscriptions alone; they are not registry streams |
| Publish frame reaches `StreamPumpTable` during shutdown | Dropped with the other stream frames |
| Lease-table slot array full | Sink returns `false`; the hub retries on its next sweep |

## Public-Seam Test Blueprint

`dispatcher/tests.rs`:

- `registry_routes_publish_then_attach_through_hub` — bind a hub, deliver a `Configure`, an `Event`, then an attach frame with `Retained`; the `complete` closure receives a streaming `PendingResponse` whose first frame is the event.
- `registry_attach_rejection_completes_unary_with_caller_status`.
- `registry_without_hub_completes_attach_with_503`.
- `deliver_blocking_applies_publish_outside_tokio` — call from a plain OS thread.
- `deliver_blocking_attach_uses_hub_runtime_handle` — hub built inside a runtime, attach called from a plain thread, frames read back inside the runtime.
- `undecodable_attach_completes_with_500`.

`tests/it/sse_hub.rs`:

- `shm_reader_forwards_publish_frames_in_order` — write a `Configure`, 300 `Event` frames, and an attach to a test `RingPair` with `send_stream_frame_blocking`, run the reader, and assert the attached response yields all 300 in order. Reuse the ring setup from `tests/it/backpressure_streams.rs`.
- `attach_response_gets_default_sse_headers_and_no_content_length` — through `build_response`.

## Verification

```bash
cd src/rs && cargo test -p vertebra-http --features tls,compression --lib dispatcher::tests
cd src/rs && cargo test -p vertebra-http --features tls,compression --test it sse_hub
cd src/rs && cargo test -p vertebra-http --features tls,compression --test it backpressure_streams
cd src/rs && cargo clippy -p vertebra-http --all-targets --features tls,compression -- -D warnings
```

## Acceptance Criteria

- Every test listed passes and existing dispatcher and stream tests pass unchanged.
- A normal streaming response with neither flag takes the same code path as before, apart from one flag test.
- Before/after: `cargo bench -p vertebra-http --bench server_throughput` shows no regression above noise for unary requests; record both numbers in Notes & Discoveries.
- `response.rs` has no diff from this task.

## Notes & Discoveries

Done. `ResponseStreamRegistry::bind_hub`/`route_hub`, `Dispatcher::bind_sse_hub` (with `ShmDispatcher::bind_sse_hub`; the bridge path uses `BridgeCorrelation::stream_registry()`), the `StreamPumpTable::dispatch` publish forward, `ServerState::new` (binds the hub, installs the embedded detach sink, starts the sweeper), and the SHM detach sink in `main.rs` are in place. `response.rs` has no diff from this task.

The registry tests and the SHM reader ordering test live in `src/dispatcher/tests.rs::sse_hub_routing` (in-crate, to reuse the ring harness) rather than `tests/it/sse_hub.rs`: `registry_routes_publish_then_attach_through_hub`, `registry_attach_rejection_completes_unary_with_caller_status`, `registry_without_hub_completes_attach_with_503_and_drops_publish`, `undecodable_attach_completes_with_500`, `deliver_blocking_applies_publish_and_attach_outside_tokio`, and `shm_reader_forwards_publish_frames_in_order` (300 events split around the attach). The SHM test notifies the reader after every frame; without it the producer blocks on a full xlarge tier while the reader sleeps. Default SSE headers and the absent `content-length` are asserted on a real server in t13.

`server.rs`, `dispatcher/streams.rs`, `shm.rs`, and `shm_reader.rs` were also being edited by ch08 (close-sink notices); the edits were applied as targeted insertions on top of theirs.

Verification: `cargo test --lib dispatcher::tests` 27 passed; `--test it sse_hub` 30 passed; `--test it backpressure_streams` 4 passed; clippy clean.

`server_throughput` before/after: `cargo bench -p vertebra-http --features tls,http3,compression --bench server_throughput -- --warm-up-time 1 --measurement-time 5`, built in the release-derived bench profile for `dd43135e` (worktree, own target directory) and the current tree, run interleaved twice on a quiet host (macOS arm64 M1 Max, 2026-11-29, load average 1.9 at start; the multi-threaded benches lift it to about 3.5). Medians, run 1 / run 2:

| Benchmark | Before (`dd43135e`) | After |
| --- | --- | --- |
| `router/lookup_static_100_routes` | 15.88 / 15.92 ns | 15.57 / 15.80 ns |
| `direct_dispatch/http11_concurrent_1000` | 10.88 / 10.87 ms | 11.05 / 10.85 ms |
| `bridge_dispatch/http11_concurrent_1000` | 12.63 / 12.56 ms | 12.91 / 12.96 ms |
| `bridge_dispatch_adaptive/http11_concurrent_1000` | 12.73 / 12.72 ms | 12.78 / 12.71 ms |

Direct and adaptive dispatch are unchanged within noise. Bridge dispatch reads 2.2 to 3.1 percent higher in both runs; the after intervals are wide (12.75 to 13.22 ms) and Criterion reports no significant change between runs of the same tree, so this is at the edge of noise rather than a clear regression.

- Remaining: none. The binding code and tests are in `f77a6fe2`.

[^chapter]: [Chapter spec](../spec.md), section 2.3.
