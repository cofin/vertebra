---
type: Task
id: native-hot-paths:ch12:t03
chapter_id: ch12-a2a-native-grpc
title: Report client close to stream producers
description: Tell the worker that owns a response stream when the client closes it, in embedded and SHM topologies, and expose it through GrpcResponseStream.closed.
status: draft
state: completed
priority: high
verification_strategy: rust-registry-tests-and-live-topology-test
worksheet_format: full
depends_on: ["native-hot-paths:ch12:t02"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch12-a2a-native-grpc/spec.md
  - .agents/bundles/knowledge/patterns/rust/lock-free-shm-and-sharding.md
  - .agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md
  - src/rs/vertebra-http/src/dispatcher/streams.rs
  - src/rs/vertebra-http/src/dispatcher/shm.rs
  - src/rs/vertebra-http/src/dispatcher/shm_reader.rs
  - src/rs/vertebra-core/src/transport/mod.rs
  - src/rs/vertebra-core/src/transport/ring_pair.rs
  - src/rs/vertebra-core/src/bridge.rs
  - src/rs/vertebra-py/src/transport.rs
  - src/rs/vertebra-py/src/grpc.rs
files:
  - src/rs/vertebra-http/src/dispatcher/streams.rs
  - src/rs/vertebra-http/src/dispatcher/shm.rs
  - src/rs/vertebra-core/src/transport/ring_pair.rs
  - src/rs/vertebra-core/src/transport/mod.rs
  - src/rs/vertebra-py/src/transport.rs
  - src/rs/vertebra-py/src/grpc.rs
tests:
  - src/rs/vertebra-http/tests/it/streaming_body.rs
  - src/rs/vertebra-core/tests/it/shm_streaming.rs
  - src/py/tests/unit/ffi/test_ffi.py
estimated_loc: 280
plan_revision: 1
plan_commit: null
commit: f77a6fe2
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch12-a2a-native-grpc/spec.md
    title: Chapter spec sections 1.2 and 2.3
tags: [grpc, cancellation, shm, runtime-ipc]
---
# Report client close to stream producers

## Objective & Scope Boundary

A gRPC client that cancels a call resets its HTTP/2 stream. The grpcio binding cancels the handler at once. On the ingress, an embedded worker finds out on its next submit and an SHM worker never does. This task closes that gap for response streams. It does not cancel unary handlers that have not started a stream, and it does not change SSE or WebSocket behavior. Contracts are fixed in the chapter spec. [^chapter-spec]

## Bounded Read Manifest

- `streams.rs` — `StreamEntry.worker`, `set_worker`, `take_sender`, `finish`, `sweep_closed`, `remove`, `close_worker`.
- `shm.rs` — where `sweep_expired` calls `sweep_closed`, and how a worker id maps to its `RingPair`.
- `shm_reader.rs` — the loop that calls `deliver_stream_frame` and sees `StreamDelivery::Closed`.
- `ring_pair.rs` — `send_stream_frame`, `send_stream_frame_blocking`, ring layout and notifier construction. Read this in full before writing the closed-stream ring.
- `vertebra-py/src/transport.rs` — `SHM_TRANSPORT`, `submit_shm_stream_frames`, `submit_stream_frame_inner`.

## Symbol & Signature Contracts

Supervisor side, in `streams.rs`:

```rust
pub type StreamCloseSink = Arc<dyn Fn(u32, u64) + Send + Sync>;

impl ResponseStreamRegistry {
    pub fn set_close_sink(&self, sink: StreamCloseSink);
}
```

The registry calls the sink with `(worker, request_id)` when it removes an entry whose receiver dropped and whose `worker` is `Some`. That covers `take_sender` on a closed sender, `finish` on a failed delivery, and `sweep_closed`. It does not call the sink for `close_worker` or for a normal terminal frame.

SHM side, in `ring_pair.rs`:

```rust
impl RingPair {
    pub fn push_closed_stream(&self, request_id: u64) -> bool;
    pub fn drain_closed_streams(&self, into: &mut Vec<u64>);
}
```

A fixed-capacity single-producer single-consumer ring of `u64` ids lives in the request ring's shared region, after the request ring layout. It is built with the same layout primitives as the response rings. Capacity is 1,024 ids. `push_closed_stream` returns `false` when full; `shm.rs` keeps the id in a pending list and retries on the next `sweep_expired` pass. `shm.rs` installs the sink at dispatcher construction.

Worker side, in `vertebra-py/src/transport.rs`:

```rust
pub(crate) fn stream_closed(request_id: u64) -> bool;
pub(crate) fn forget_stream(request_id: u64);
```

- SHM: `stream_closed` drains the ring into a process-local `Mutex<HashSet<u64>>` and tests membership. `submit_shm_stream_frames` consults the set before writing and returns `ConnectionResetError` for a closed id.
- Embedded: `stream_closed` submits a zero-body `FLAG_STREAMING` frame through the bridge and returns true on `StreamDelivery::Closed`. `deliver_blocking` already answers `Closed` when `sender.is_closed()` and writes nothing for an empty body.
- `GrpcResponseStream.closed` calls `stream_closed` once headers are sent and caches a true result. `finish` calls `forget_stream`.

No new name is added to `_vertebra.pyi`; `closed` is declared in t02.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| Close before the first frame | The pending response is dropped by the existing correlation path; `closed` stays false until headers are sent, then the first `send` fails |
| Ring full | Id stays in a backlog of at most `CLOSED_STREAM_PENDING_LIMIT` (4,096, oldest dropped) and is retried every sweep; no healthy stream is marked closed |
| Worker restarts | `close_worker` clears its entries; the new worker starts with an empty set |
| Request id reuse | `forget_stream` on `finish` and on a closed `send` removes the id from the set |
| Free-threaded build | The set is behind a `Mutex`; the ring has one consumer because the drain holds that mutex |
| Stream never polled | Ids for streams that already ended are dropped on drain when no producer registered them |

To support the last row, `GrpcResponseStream` registers its request id in a process-local live set on first `send` and removes it on `finish`. Drained ids not in the live set are discarded.

## Public-Seam Test Blueprint

| Test | Location | Asserts |
| --- | --- | --- |
| `close_sink_fires_when_receiver_drops` | `vertebra-http/tests/it/streaming_body.rs` | Dropping the response body then delivering a frame calls the sink with the stream's worker and id |
| `close_sink_silent_on_normal_finish` | same | A terminal frame does not call the sink |
| `closed_stream_ring_round_trip_and_overflow` | `vertebra-core/tests/it/shm_streaming.rs` | Push then drain returns ids in order; push number 1,025 returns false |
| `test_grpc_response_stream_closed_after_sink_reports_close` | `src/py/tests/unit/ffi/test_ffi.py` | With the embedded stream sink returning `False`, `closed` is true without a `send` |

The live check in both topologies is in t07: a cancelled `SubscribeToTask` releases its subscription within two seconds.

## Verification

```bash
cargo test -p vertebra-http streaming_body
cargo test -p vertebra-core shm_streaming
make dev-ext EXT=core
uv run --no-sync pytest src/py/tests/unit/ffi/test_ffi.py -q -k grpc
cargo clippy -p vertebra-core -p vertebra-http -p vertebra-py --features tls,http3,compression,gcp -- -D warnings
```

Run targeted `cargo test -p` only. `make rs-test` unlinks SHM segments that parallel work may hold.

## Acceptance Criteria

- All four tests pass.
- `GrpcResponseStream.closed` adds no syscall and no frame when called before headers are sent.
- Measurement: time 1,000,000 `closed` calls on an open stream in SHM mode and in embedded mode with a no-op sink. Record both in Notes. The SHM call must stay under 200 ns on a release build.
- No ring or lock is touched on the request path of a route that never creates a `GrpcResponseStream`.

## Notes & Discoveries

Done.

- Ring placement: `ClosedStreamRing` lives in the request ring's shared region, after the request ring layout rounded up to 128 bytes. The head counter sits at offset `0`, the tail counter at `64`, and `1,024` `u64` ids follow at `128`. `RingPair::create` sizes the region for both; `from_inherited` maps the same size from the inherited request fd, so no descriptor, environment variable, or spawn change is needed. `reclaim` resets the ring. `RingPair::push_closed_stream` and `drain_closed_streams` are the API; pushes are serialized by the caller.
- Supervisor: `ResponseStreamRegistry::set_close_sink` reports `(worker, request_id)` from the closed-sender branch of `deliver` and `deliver_blocking`, a failed delivery in `finish`, and `sweep_closed`; never from `close_worker` or a terminal frame. `ShmDispatcher` installs the sink at construction and `sweep_expired` retries the backlog every second.
- Pending-list bound: `CLOSED_STREAM_PENDING_LIMIT = 4096`, oldest dropped. The worksheet's "no id is lost" cannot hold with a bound: the sink fires for every worker-owned stream (SSE included), and a worker drains its ring only while a gRPC producer polls, so an unbounded backlog grows without limit on servers with no gRPC streams. Dropping the oldest only affects streams nobody is polling for.
- Worker: `transport.rs::closed_streams` keeps `live`, `closed`, and a drain buffer under one `LazyLock<Mutex<_>>`, plus an atomic live counter that keeps routes without a `GrpcResponseStream` off the lock. SHM `stream_closed` drains the ring and keeps only live ids; embedded `stream_closed` submits a zero-body `STREAMING` frame. `submit_stream_frames_inner` refuses a reported id in SHM mode. `GrpcResponseStream` registers on its first `send` (SHM only) and forgets on `finish`, `reply`, and a closed delivery.

Verification: `cargo test -p vertebra-http --test it streaming_body` (31 pass, including `close_sink_fires_when_receiver_drops`, `close_sink_silent_on_normal_finish`, and `shm_dispatcher_reports_closed_stream_to_its_worker_ring`), `cargo test -p vertebra-core --test it shm_streaming` (5 pass, including `closed_stream_ring_round_trip_and_overflow` and an inherited-view test), `cargo test -p vertebra-py --lib transport` (7 pass), `pytest test_ffi.py -k grpc` (includes `test_grpc_response_stream_closed_after_sink_reports_close`), clippy clean. Live: `test_native_route_deadline_and_client_cancel` in `src/py/tests/integration/server/test_a2a_grpc_ingress.py` cancels a held native stream and sees its source released within two seconds in both topologies.

Measured on release builds (release `vertebra-server` and `_vertebra`, macOS arm64 M1 Max, CPython 3.12.13, 2026-11-29, load average 1.9 to 2.5, no other work running). A live `vtb run --workers 1` app serves a `POST` route that creates `GrpcResponseStream(request.request_id, "application/grpc")`, sends one message (which registers the stream in SHM mode), times 1,000,000 `stream.closed` reads with `time.perf_counter_ns`, then times 1,000,000 reads on a second stream that has sent nothing, and finishes. The SHM topology inherits its ring descriptors from the supervisor, so the SHM figure reads the real closed-stream ring. Five requests per topology:

| Topology | `closed` after headers | `closed` before headers |
| --- | --- | --- |
| SHM | 30.8 to 31.0 ns | 22.9 to 23.0 ns |
| Embedded (probe frame to the real ingress) | 116.2 to 116.6 ns | 22.5 to 22.6 ns |

The SHM call is 31 ns, under the 200 ns bound.

- Remaining: none. The close-notice code is in `f77a6fe2`.

[^chapter-spec]: [Chapter spec](../spec.md).
