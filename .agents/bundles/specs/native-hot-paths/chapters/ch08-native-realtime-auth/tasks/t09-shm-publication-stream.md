---
type: Task
id: native-hot-paths:ch08:t09
chapter_id: ch08-native-realtime-auth
title: SHM publications above one slot
description: Carry pubsub_publish payloads from SHM workers to the ingress as ordered stream frames on a reserved request id, removing the 256-byte limit.
status: draft
state: pending
priority: high
verification_strategy: integration
worksheet_format: full
depends_on: []
read_set:
  - src/rs/vertebra-py/src/broker.rs
  - src/rs/vertebra-py/src/transport.rs
  - src/rs/vertebra-core/src/ipc.rs
  - src/rs/vertebra-core/src/bridge.rs
  - src/rs/vertebra-http/src/dispatcher/shm_reader.rs
  - src/rs/vertebra-http/src/dispatcher/streams.rs
  - src/rs/vertebra-http/src/dispatcher/shm.rs
  - src/rs/vertebra-http/src/dispatcher/tests.rs
  - src/rs/vertebra-http/src/pubsub.rs
  - src/rs/vertebra-http/src/main.rs
  - .agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md
files:
  - src/rs/vertebra-core/src/ipc.rs
  - src/rs/vertebra-py/src/broker.rs
  - src/rs/vertebra-http/src/dispatcher/shm_reader.rs
  - src/rs/vertebra-http/src/dispatcher/shm.rs
  - src/rs/vertebra-http/src/main.rs
tests:
  - src/rs/vertebra-http/src/dispatcher/tests.rs
  - src/rs/vertebra-core/src/ipc.rs
estimated_loc: 240
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch08-native-realtime-auth/spec.md
    title: Chapter spec, section 2.9
tags: [realtime, shared-memory, pubsub, rust, ipc]
---
# SHM publications above one slot

## Objective & Scope Boundary

`pubsub_publish` from an SHM worker delivers a payload of any size the stream transport accepts, in publish order per worker. [^chapter-spec] Today `pubsub_publish_bytes` raises `ValueError` when topic, key, and payload exceed 256 bytes, which rules out LiveState snapshots and most deltas.

In scope: the reserved stream id and message codec in `vertebra-core/src/ipc.rs`; the SHM branch of `pubsub_publish_bytes`; interception in `shm_reader.rs`; a pub/sub sink on `ShmDispatcher`; its registration in `main.rs`. Out of scope: the lease-table channel path for processes without a ring transport, which keeps its limit; embedded mode, which already publishes through the bridge sink.

## Bounded Read Manifest

- `vertebra-py/src/broker.rs`: `pubsub_publish`, `pubsub_publish_bytes`, `resolve_env_lease_table`.
- `vertebra-py/src/transport.rs`: `SHM_TRANSPORT`, `submit_stream_frame_inner`, `submit_shm_stream_frames`, `for_each_stream_chunk`, `lock_shm_response`, `transport_max_stream_frame_payload`. Confirm which of these takes the response lock and how the final chunk is flagged.
- `vertebra-core/src/ipc.rs`: `FLAG_STREAMING`, `FLAG_FINAL`.
- `shm_reader.rs`: `drain_worker` and the reader task that owns `StreamPumpTable`.
- `streams.rs`: `StreamPumpTable::dispatch`, to confirm an unknown request id is otherwise dropped or logged.
- `main.rs`: where `spawn_shm_channel_forwarder` is started, the place to register the sink.
- `pubsub.rs`: `PubSubBroker::pubsub_publish`.

## Symbol & Signature Contracts

`vertebra-core/src/ipc.rs`:

```rust
pub const PUBSUB_STREAM_ID: u64 = u64::MAX - 1;
pub fn encode_pubsub_message(topic: &str, payload: &[u8], idempotency_key: Option<&str>)
    -> Result<Vec<u8>, usize>;
pub fn decode_pubsub_message(raw: &[u8]) -> Option<(&str, &[u8], Option<&str>)>;
```

The layout is `[topic_len u16][key_len u16][topic][key][payload]`, the layout of `encode_shm_pubsub_frame` without the slot limit. `encode_pubsub_message` fails only when the topic or key exceeds `u16::MAX`.

`vertebra-py/src/broker.rs`: `pubsub_publish_bytes` gains a `py: Python<'_>` argument. In SHM mode, when `SHM_TRANSPORT` is initialized, it encodes one message and submits it as stream frames on `PUBSUB_STREAM_ID` with status 0 and flags `FLAG_STREAMING | FLAG_FINAL`, so the last chunk alone carries `FLAG_FINAL`. The SHM response lock is held from the first chunk to the last so two publishing threads cannot interleave chunks. It returns `Ok(None)`, as the SHM branch does today. The submit detaches the GIL where `submit_shm_stream_frames` already does. When `SHM_TRANSPORT` is not initialized the function keeps the lease-table channel path unchanged.

`vertebra-http/src/dispatcher/shm.rs`:

```rust
pub type PubSubMessageSink = Arc<dyn Fn(&str, Bytes, Option<&str>) + Send + Sync>;
impl ShmDispatcher {
    pub fn set_pubsub_sink(&self, sink: PubSubMessageSink);
    pub(crate) fn pubsub_sink(&self) -> Option<PubSubMessageSink>;
}
```

`shm_reader.rs`: in `drain_worker`, a frame with `FLAG_STREAMING` and `correlation_id == PUBSUB_STREAM_ID` is appended to a per-reader `Vec<u8>` instead of `stream_frames`. On `FLAG_FINAL` the buffer is decoded and handed to the sink as one `Bytes`, then cleared. A buffer above 16 MiB is dropped with a warning and the reader skips chunks until the next `FLAG_FINAL`. The reader task owns the buffer; no lock is added.

`main.rs` registers the sink next to `spawn_shm_channel_forwarder`, after `ServerState::new` in the SHM branch, with a closure over a `Weak<PubSubBroker>` that calls `pubsub_publish`. t05 also edits `main.rs` and runs after this task.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| 5 KB payload | Delivered once, byte-identical |
| Payload larger than one stream frame | Reassembled from several chunks |
| Mixed 100-byte and 100 KB payloads from one worker | Delivered in publish order |
| Two Python threads publish at once | Messages do not interleave |
| Worker dies mid-message | The partial buffer is discarded when the reader exits |
| No sink registered | Message dropped with a debug log |
| Malformed message body | Dropped with a warning |
| Idempotency key present | Passed to `pubsub_publish`; duplicates are suppressed by the broker |

## Public-Seam Test Blueprint

`vertebra-core/src/ipc.rs` unit test: `pubsub_message_codec_round_trips_large_payloads`.

`vertebra-http/src/dispatcher/tests.rs`, using the ring-pair helpers the existing SHM dispatcher tests use (see `make_shm_state` in `response.rs` tests for the pattern):

- `pubsub_stream_frames_reassemble_and_reach_sink` — write three chunks for `PUBSUB_STREAM_ID` to a worker's response ring, the last with `FLAG_FINAL`; the sink receives one message.
- `pubsub_stream_preserves_order_across_sizes` — 200 messages alternating 64 bytes and 64 KB.
- `pubsub_stream_does_not_reach_stream_pumps` — no stream pump is created for the reserved id, and a normal streaming response on another id still completes.
- `oversized_pubsub_message_is_dropped_and_reader_recovers`

The Python-to-ingress path is covered through a real SHM server in t10.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core pubsub_message
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --lib pubsub_stream
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http -p vertebra-py -p vertebra-core --all-targets -- -D warnings
make dev
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
```

Run targeted `cargo test` commands only; `make rs-test` unlinks shared segments that parallel work may hold.

## Acceptance Criteria

- Every blueprint test passes and the existing `shm_pubsub_frame_codec_enforces_256_byte_limit` test passes unchanged.
- `_vertebra.pubsub_publish` keeps its Python signature; `stubtest` reports no difference.
- Before and after, recorded in this worksheet: before, a 5 KB publish from an SHM worker raises `ValueError`; after, the t10 real-server test receives it. The per-publish cost on the worker is measured in t10.

## Notes & Discoveries

Response rings are tiered by size, so two unary frames of different sizes can be read out of order. Stream frames are the ordered path, which is why publications use them. If reading `submit_shm_stream_frames` shows that stream chunks of different sizes also use different tiers, cap each chunk at one tier's capacity inside this task and record it here.

Stream frames all use the `xlarge` response tier (`ResponseRings::write_stream_frame`), so chunks of different sizes stay ordered and no per-tier cap is needed. `submit_shm_stream_frames` holds the SHM response lock across every chunk of one call and detaches the GIL, so `pubsub_publish_bytes` calls `ResponseSubmitter::submit_stream_frame_inner` once per message.

`SHM_TRANSPORT` is private to `vertebra-py/src/transport.rs`, so that file gains `pub(crate) fn shm_transport_initialized()`. It is outside this worksheet's `files:` list.

`PubSubMessageSink` lives in the private module `dispatcher::shm`; `dispatcher/mod.rs` does not re-export it. `main.rs` registers the sink with an annotated closure and does not name the type.

`resolve_env_lease_table` caches the lease table only when `fstat` reports a non-zero `st_ino`. Darwin reports `0, 0` for shared-memory descriptors, so there each call attaches the region the descriptor names. The function body is the same at `origin/main` apart from visibility, so the stale-table failure of `test_pubsub_bridge.py` on macOS exists there too (read from the diff, not run at `origin/main`). A cached macOS path needs a per-region identity in `ShmLeaseHeader` (`vertebra-core/src/broker.rs`).

State at stop:

- Done and passing: `cargo test -p vertebra-core pubsub_message` (2 passed), `cargo test -p vertebra-http --lib pubsub` (5 passed), `cargo test -p vertebra-http --lib dispatcher` (35 passed), `shm_pubsub_frame_codec_enforces_256_byte_limit` (passed).
- `cargo clippy -p vertebra-http -p vertebra-py -p vertebra-core --all-targets --keep-going -- -D warnings` reports one error, in `vertebra-http/tests/it/server.rs:713` (ch09); every other target, including `vertebra-py`, checks clean.
- Not verified: `make dev-ext EXT=core`, `stubtest`, and `test_pubsub_bridge.py` after the fix have not run, so the macOS cache fix is untested at runtime. Before the fix that test fails on macOS at its second parameter (`assert 0 == 1` on drained frames).
- `cargo clippy --all-targets` and `cargo test -p vertebra-http --test it` stop on `vertebra-http/tests/it/server.rs:713` (`discovery` expects `Vec<DiscoveryDocumentConfig>`), which belongs to ch09.
- Next step: `cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http -p vertebra-py -p vertebra-core --all-targets --keep-going -- -D warnings`, then `make dev-ext EXT=core`, `uv run --no-sync python -m mypy.stubtest vertebra._vertebra`, and `uv run --no-sync pytest src/py/tests/unit/server/test_pubsub_bridge.py -q`. Record the 5 KB before/after once t10 runs.

[^chapter-spec]: [Chapter spec](../spec.md), section 2.9.
