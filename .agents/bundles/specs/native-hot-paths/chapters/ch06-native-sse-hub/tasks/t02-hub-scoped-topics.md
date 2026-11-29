---
type: Task
id: native-hot-paths:ch06:t02
chapter_id: ch06-native-sse-hub
title: Scoped topics, byte framing, and replay
description: Add the scoped topic map, byte frame encoder, replay modes, replay-window signal, lag recovery, and terminal close to SseHub.
status: draft
state: completed
priority: high
verification_strategy: unit
worksheet_format: full
depends_on: ["native-hot-paths:ch06:t01"]
read_set:
  - src/rs/vertebra-http/src/sse.rs
  - src/rs/vertebra-http/src/body.rs
  - src/rs/vertebra-http/src/pubsub.rs
  - src/rs/vertebra-http/tests/it/sse_hub.rs
  - src/rs/vertebra-http/tests/it/pubsub_broker.rs
  - src/rs/vertebra-core/src/sse_control.rs
  - src/py/vertebra/agent/core/sse.py
files:
  - src/rs/vertebra-http/src/sse.rs
  - src/rs/vertebra-http/benches/sse_hub.rs
  - src/rs/vertebra-http/Cargo.toml
tests:
  - src/rs/vertebra-http/tests/it/sse_hub.rs
estimated_loc: 420
plan_revision: 1
plan_commit: null
commit: f77a6fe2
sources:
  - id: chapter
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch06-native-sse-hub/spec.md
    title: Chapter spec, section 2.4
tags: [sse, http-ingress, rust-boundary]
---
# Scoped topics, byte framing, and replay

## Objective & Scope Boundary

Give `SseHub` a scoped topic map driven by `TopicOp` and `AttachRequest`. This task covers framing, the ring, replay, the exceeded signal, lag recovery, and terminal close. Owner limits, eviction, and detach notices belong to t03. The public map API keeps its signatures.

## Bounded Read Manifest

- `sse.rs` in full — `SseTopicChannel`, `subscribe_response`, the broadcast and `mpsc` pairing, `shutdown_tx`.
- `body.rs` — `FrameReceiver` and `PendingResponse.streaming`, which fix the channel item type.
- `pubsub.rs` — `publish_internal` calls `SseHub.publish`; that call must keep working.
- `agent/core/sse.py` — `SseFrame.encode` as ch02 leaves it; `encode_frame` must match it byte for byte.

## Symbol & Signature Contracts

Add `SseHubConfig`, `AttachOutcome`, `SseHub.with_config`, `SseHub.apply`, `SseHub.attach`, `SseHub.scoped_topic_count`, and `encode_frame` as chapter spec section 2.4 lists them. [^chapter] `SseHub.new(replay_capacity, heartbeat_interval)` stays and delegates to `with_config`.

Internal types:

```rust
struct ScopedEntry { seq: u64, id: Box<str>, event: Box<str>, data: Bytes, frame: Bytes, terminal: bool, pause: bool }

#[derive(Clone)]
enum HubSignal { Entry(Arc<ScopedEntry>), End, Close }

struct ScopedTopic {
    owner: Box<str>,
    ring: RwLock<VecDeque<Arc<ScopedEntry>>>,
    capacity: usize,
    next_seq: AtomicU64,
    evicted: AtomicBool,
    closed: AtomicBool,
    tx: broadcast::Sender<HubSignal>,
    last_activity_ms: AtomicU64,
    idle_ttl_ms: AtomicU64,
}
```

- `SseHub` gains `scoped: DashMap<String, Arc<ScopedTopic>>`, `config: SseHubConfig`, and `runtime`, an optional Tokio runtime handle captured with `try_current` at construction.
- `attach` spawns its subscriber task with the stored handle. With no handle it returns `NotFound`.
- `apply(Event | Terminal)` encodes once with `encode_frame`, pushes under the ring write lock, sets `evicted` when it pops, then broadcasts. `Terminal` also sets `closed`.
- `apply(End)` sets `closed` and broadcasts `End`. `apply(Close)` broadcasts `Close` and removes the map entry. `apply(Configure)` creates the topic or updates its TTL; capacity is fixed at creation.
- `apply` on a missing topic with `Event` or `Terminal` creates it with an empty owner and config defaults.
- `attach` subscribes to the broadcast before it reads the ring, then skips live entries at or below the last replayed sequence.
- The subscriber task sends `prelude` first, then replay, then live frames and heartbeats. It ends after a terminal entry, `End`, `Close`, shutdown, or a closed client.
- `encode_frame(id, event, data, dst)` writes `id: <id>\n` when `id` is non-empty, `event: <event>\n` when `event` is non-empty and not `message`, one `data: <line>\n` per line of the concatenated `data` parts, and a final `\n`. Empty data writes the same bytes ch02 writes. It strips CR, LF, and NUL from `id` and `event`.
- The heartbeat for scoped subscribers matches the Python broker's keepalive bytes after ch02.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| `Cursor` replay, id found | Entries after the last match |
| `Cursor` replay, id missing, ring non-empty or `evicted` | Exceeded signal, then end |
| `Cursor` replay, id missing, ring empty and never evicted | No replay; stream goes live |
| `Retained` replay with `evicted` set | Exceeded signal, then end |
| `resume_seq > 0` and oldest retained `seq > resume_seq + 1` while the ring holds newer entries | Exceeded signal, then end |
| `resume_seq > 0` and all entries at or below it | No replay; stream goes live |
| Broadcast `Lagged` | Re-read the retained entries the subscriber has not sent; a gap above the newest sent `seq` sends the exceeded signal and ends |
| Entry with caller `seq` already applied, or more than 64 below the newest applied `seq` | Dropped |
| Entry with an unseen caller `seq` below the newest applied `seq` | Inserted in `seq` order and delivered once to live subscribers |
| Attach to a closed topic | Prelude and replay, then end |
| Entry with `pause` set | Subscribers with `end_on_pause` end after it, in replay and live; others continue |
| `data_prefix` or `data_suffix` set | Frame built per subscriber from `prefix, data, suffix`; the exceeded frame and prelude pass through unchanged |
| Attach owner differs from topic owner | `NotFound` |
| Topic has an empty recorded owner | The first attach with a non-empty owner claims it |
| Data contains U+2028, U+0085, or a lone CR | Split only on LF, CR, and CRLF |

## Public-Seam Test Blueprint

Add to `tests/it/sse_hub.rs`, each as an async Tokio test, reading the returned receiver:

- `scoped_publish_fans_out_shared_frame_bytes` — two subscribers receive pointer-equal `Bytes`.
- `encode_frame_matches_python_broker_bytes` — table of id, event, and data cases with expected bytes taken from ch02's `SseFrame.encode` tests, including U+2028 and empty data.
- `cursor_replay_sends_entries_after_cursor`.
- `missing_cursor_sends_exceeded_frame_and_ends` — with a custom frame and with the default `event: resync`.
- `retained_replay_after_eviction_signals_exceeded`.
- `lagged_subscriber_recovers_from_ring` — publish more than the broadcast capacity while the receiver is idle, with ring capacity above the burst.
- `lagged_subscriber_past_ring_gets_exceeded_and_ends`.
- `terminal_event_ends_subscribers_and_keeps_replay`.
- `pause_event_ends_only_end_on_pause_subscribers`.
- `end_keeps_ring_and_close_drops_topic`.
- `envelope_wraps_data_per_subscriber`.
- `prelude_precedes_replay_and_live`.
- `duplicate_external_seq_is_dropped`.
- `public_route_cannot_reach_scoped_topic` — `subscribe_response` on a scoped name sees nothing.
- `attach_without_runtime_handle_returns_not_found` — construct the hub on a plain thread.

Add `benches/sse_hub.rs` (Criterion, `harness = false`, registered in `Cargo.toml`) with `scoped_publish_1_subscriber`, `scoped_publish_100_subscribers`, and `public_publish_1_subscriber`, each on a 200-byte and a 20 KiB payload.

## Verification

```bash
cd src/rs && cargo test -p vertebra-http --features tls,compression --test it sse_hub
cd src/rs && cargo test -p vertebra-http --features tls,compression --test it pubsub_broker
cd src/rs && cargo bench -p vertebra-http --bench sse_hub -- --test
cd src/rs && cargo clippy -p vertebra-http --all-targets --features tls,compression -- -D warnings
```

## Acceptance Criteria

- Every test listed passes and the existing `sse_hub` and `pubsub_broker` tests pass unchanged.
- No frame is lost without the exceeded signal in any lag or replay case.
- Before/after: record `scoped_publish_100_subscribers` in Notes & Discoveries against the Python baseline that t05 records. Target is at least 10 times less CPU per event at 100 subscribers.
- `cargo clippy` is clean for `vertebra-http`.

## Notes & Discoveries

Done. `SseHub` keeps the scoped map in `ScopedState` behind an `Arc` so subscriber tasks and guards outlive the call; `SseHub::new` delegates to `with_config`. `encode_frame` splits lines with `memchr::memchr2_iter` (new `memchr = "2.8"` dependency, already in `Cargo.lock` transitively). The ring stores `last_seq` beside the entries; `End` and `Close` broadcast `HubSignal::End` and `Close` marks the topic `dropped`. The public subscriber task now also ends when its client closes (`tx.closed()`), which the public sweep test needs.

Tests live in `tests/it/sse_hub.rs::scoped` (30 hub tests including t03's). `public_route_cannot_reach_scoped_topic`, Python byte parity (taken from `SseFrame.encode` output), lag recovery, and exceeded cases pass. Bench ids are `sse_hub/scoped_publish_{1,100}_subscriber/{200B,20KiB}` and `sse_hub/public_publish_1_subscriber/*`.

Measurements (`cargo bench -p vertebra-http --bench sse_hub -- --warm-up-time 1 --measurement-time 3`, load average 5–17 (shared machine)): scoped publish 188 ns at 200 B and 1.03 µs at 20 KiB, the same at 1 and 100 subscribers; public publish 546 ns and 12.1 µs. Before `memchr` the scoped figures were 295 ns and 10.7 µs. The Python broker, publish plus one encode per subscriber (scratch script `bench_publish.py`), costs 1.87 µs at 1 subscriber and 117.7 µs at 100 subscribers for 200 B (3.21 µs and 244.2 µs at 20 KiB): the publishing thread's cost at 100 subscribers drops by over 600×. The bench measures the publishing thread; subscriber tasks clone shared `Bytes` on runtime workers.

Verification: `cargo test --test it sse_hub` 30 passed; `--test it pubsub_broker` 6 passed; `cargo bench --bench sse_hub -- --test` passes; clippy clean.

[^chapter]: [Chapter spec](../spec.md), section 2.4.
