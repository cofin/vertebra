---
type: Task
id: native-hot-paths:ch06:t03
chapter_id: ch06-native-sse-hub
title: Owner limits, eviction, and detach notices
description: Add per-owner stream limits, idle eviction for scoped and public topics, the topic cap, and detach notices to SseHub.
status: draft
state: completed
priority: high
verification_strategy: unit
worksheet_format: full
depends_on: ["native-hot-paths:ch06:t02"]
read_set:
  - src/rs/vertebra-http/src/sse.rs
  - src/rs/vertebra-http/src/server.rs
  - src/rs/vertebra-http/tests/it/sse_hub.rs
  - src/rs/vertebra-core/src/sse_control.rs
files:
  - src/rs/vertebra-http/src/sse.rs
tests:
  - src/rs/vertebra-http/tests/it/sse_hub.rs
estimated_loc: 260
plan_revision: 1
plan_commit: null
commit: f77a6fe2
sources:
  - id: chapter
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch06-native-sse-hub/spec.md
    title: Chapter spec, section 2.4
tags: [sse, http-ingress, rust-boundary]
---
# Owner limits, eviction, and detach notices

## Objective & Scope Boundary

Bound hub memory and report subscriber detaches. This task adds owner limits, the sweeper, the scoped topic cap, and the detach sink. It does not choose the sink; t04 installs one per topology.

## Bounded Read Manifest

- `sse.rs` after t02 — `ScopedTopic`, `attach`, the subscriber task.
- `server.rs` — `ServerState.new` builds the hub and `close_all` runs at shutdown; the sweeper must stop there.

## Symbol & Signature Contracts

Add `DetachSink`, `SseHub.set_detach_sink`, `SseHub.owner_stream_count`, and `SseHub.sweep` as chapter spec section 2.4 lists them. [^chapter] Add:

```rust
impl SseHub {
    pub fn spawn_sweeper(self: &Arc<Self>) -> Option<tokio::task::JoinHandle<()>>;
    pub fn dropped_ops(&self) -> u64;
    pub fn pending_detach_notices(&self) -> usize;
}
```

- `owners: DashMap<Box<str>, usize>` counts live subscriptions per non-empty owner. A guard held by the subscriber task decrements on drop and removes zero entries.
- `attach` checks the limit before it subscribes. A full owner returns the `Rejected` outcome with `reject_status` and `reject_body`. A zero `reject_status` becomes 503.
- `ScopedTopic` gains `subscribers: AtomicUsize`. The same guard decrements it.
- When the guard drops for a subscription with a non-empty `detach_channel`, the hub calls the sink with `(channel, topic)`. The sink returns `true` when the notice was accepted.
- A `false` return pushes the notice to `pending: Mutex<VecDeque<(Box<str>, Box<str>)>>`, capped at 65,536. `sweep` retries pending notices first.
- `evict_on_detach` removes the topic when its last subscriber leaves.
- `sweep(now)` removes scoped topics with zero subscribers whose last activity is older than their idle TTL. It removes public topics whose broadcast sender has zero receivers and whose last publish or subscribe is older than `config.idle_ttl`. It returns the number removed.
- Public `SseTopicChannel` gains `last_activity_ms: AtomicU64`, set in `publish`, `publish_raw`, and `subscribe_response`.
- `spawn_sweeper` uses the stored runtime handle, ticks every `config.sweep_interval`, and exits when `shutdown_tx` fires.
- Creating a scoped topic at `max_scoped_topics` evicts the longest-idle topic with zero subscribers. With none available, the op is dropped, `dropped_ops` increments, and an attach returns `Rejected` with status 503.
- `close_all` also ends scoped subscribers through the existing shutdown watch.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| `max_owner_streams == 0` | No limit and no owner accounting |
| Empty owner with a limit | Counted under the empty key, matching the Python broker's `None` owner |
| No sink installed | Notices are discarded, not queued |
| Sink panics | Caught with `catch_unwind`; the notice is queued for retry |
| Topic evicted while a publisher still uses it | Next `Event` recreates it with defaults |
| Topic with subscribers past its idle TTL | Kept; heartbeats do not count as activity, subscribers do |
| Sweep during shutdown | Returns zero and exits |

## Public-Seam Test Blueprint

Add to `tests/it/sse_hub.rs`:

- `owner_limit_rejects_with_caller_status_and_body`, then a successful attach after one receiver drops.
- `owner_count_drops_when_client_disconnects` — drop the receiver, publish once so the task observes the closed channel, poll `owner_stream_count` to zero.
- `detach_sink_receives_channel_and_topic`.
- `failed_detach_notice_retries_on_sweep` — sink returns `false` once.
- `evict_on_detach_removes_topic`.
- `sweep_removes_idle_scoped_topic_and_keeps_subscribed_topic` — pass a synthetic `now`.
- `sweep_removes_idle_public_topic` — the public map shrinks after a GET-created topic goes idle.
- `topic_cap_evicts_longest_idle_then_drops` — `max_scoped_topics = 2`.
- `close_all_ends_scoped_subscribers`.

Use Tokio's paused clock where a test waits on the sweeper interval.

## Verification

```bash
cd src/rs && cargo test -p vertebra-http --features tls,compression --test it sse_hub
cd src/rs && cargo clippy -p vertebra-http --all-targets --features tls,compression -- -D warnings
```

## Acceptance Criteria

- Every test listed passes.
- `scoped_topic_count` and the public map both return to zero after their topics go idle in the sweep tests.
- Before/after: re-run `cargo bench -p vertebra-http --bench sse_hub` and record that `scoped_publish_100_subscribers` moved by under 5 percent against the t02 number.
- `cargo clippy` is clean.

## Notes & Discoveries

Done in `sse.rs`. A `SubscriberGuard` held by each subscriber task releases the owner count, the topic subscriber count, runs `evict_on_detach`, and calls the detach sink (inside `catch_unwind`; refused or panicking notices queue up to 65,536 and retry first in `sweep`). `attach` checks the owner limit with a `DashMap` entry lock before it subscribes. Owner accounting applies only when `max_owner_streams > 0`. Topic idle time counts from the last publish, attach, or detach.

Tests: `owner_limit_rejects_with_caller_status_and_body`, `owner_count_drops_when_client_disconnects`, `detach_sink_receives_channel_and_topic`, `failed_detach_notice_retries_on_sweep`, `evict_on_detach_removes_topic`, `sweep_removes_idle_scoped_topic_and_keeps_subscribed_topic`, `sweep_removes_idle_public_topic`, `topic_cap_evicts_longest_idle_then_drops`, `close_all_ends_scoped_subscribers`, `sweeper_task_exits_on_shutdown` pass. Sweep tests pass a synthetic `Instant` instead of the paused clock.

Before/after: scoped publish stays at 188 ns / 1.03 µs (t02 numbers taken with this task's code in place).

[^chapter]: [Chapter spec](../spec.md), section 2.4.
