---
type: Task
id: native-hot-paths:ch06:t09
chapter_id: ch06-native-sse-hub
title: Shared mode for multi-ingress
description: Let HubStreamBroker mirror events to a Redis or Valkey capped log and relay them between ingress processes with exact sequence-based resume.
status: draft
state: blocked
priority: high
verification_strategy: unit
worksheet_format: full
depends_on: ["native-hot-paths:ch06:t06", "native-hot-paths:ch06:t08"]
read_set:
  - src/py/vertebra/agent/core/sse_hub.py
  - src/py/vertebra/agent/core/sse.py
  - src/py/vertebra/cache/_async.py
  - src/py/vertebra/cache/_sync.py
  - src/py/vertebra/db/adapters/redis/_async.py
  - src/py/vertebra/db/adapters/valkey/_async.py
  - src/py/vertebra/db/adapters/redis/notify.py
  - src/py/vertebra/db/adapters/valkey/notify.py
  - src/py/vertebra/_redis.pyi
  - src/py/vertebra/_valkey.pyi
  - .agents/bundles/knowledge/architecture/runtime/topologies-and-embedding.md
files:
  - src/py/vertebra/agent/core/sse_hub.py
  - src/py/vertebra/cache/_async.py
tests:
  - src/py/tests/unit/agent/test_core_and_observability.py
  - src/py/tests/unit/framework/test_cache_store.py
estimated_loc: 320
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: chapter
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch06-native-sse-hub/spec.md
    title: Chapter spec, section 2.9
  - id: topologies
    resource: .agents/bundles/knowledge/architecture/runtime/topologies-and-embedding.md
    title: Runtime topologies and Python embedding
tags: [sse, broker, redis, valkey, multi-worker]
---
# Shared mode for multi-ingress

## Objective & Scope Boundary

Embedded mode with `workers > 1` runs one hub per `SO_REUSEPORT` child, and each node of a cluster runs its own hub. [^topologies] This task makes streams correct across those hubs when a Redis or Valkey cache is configured. A single ingress keeps the t08 path and pays nothing. [^chapter]

## Bounded Read Manifest

- `sse_hub.py` after t08.
- `cache/_async.py` after t06 — `append_capped`, `read_capped`, and how the async store reaches its driver.
- Redis and Valkey `notify.py` and `_async.py` — the listener classes, `psubscribe`, `next_message`, `notifier_fd`, and how existing code awaits messages without a thread hop.

## Symbol & Signature Contracts

`HubStreamBroker.__init__` gains `shared_store: AsyncCacheStore | None = None` and `key_prefix: str = "vtb:sse:"`. `resolve_stream_broker` passes a store built from `cache_store` when its scheme is Redis or Valkey, and `None` otherwise.

`AsyncCacheStore` gains:

```python
def relay_listener(self, pattern: str) -> AsyncIterator[tuple[str, bytes]]: ...
```

It yields `(channel, payload)` from one pattern subscription on the store's driver and raises `ValueError` for other schemes. It awaits through the driver's existing notifier, not a polling sleep.

Shared-mode behavior, active only when `shared_store` is set:

- Channel name: `f"{key_prefix}relay:{topic}"`. Log key: `f"{key_prefix}log:{topic}"`.
- Log entry layout: `id_len u16 LE`, id, `event_len u16 LE`, event, `flags u8` (bit 0 terminal, bit 1 pause, bit 2 end, bit 3 close), data bytes.
- `publish` appends `(topic, entry)` to a `collections.deque` outbox and wakes the writer. It returns `True` for a registered stream.
- The writer task drains the outbox in order. For each entry it awaits `shared_store.append_capped(log_key, entry, maxlen=replay_capacity, ttl=ttl_seconds, channel=channel)`, then calls `sse_publish(topic, id, event, data, terminal=..., pause=..., seq=returned_seq)`. It gathers up to 64 pending appends per loop turn while preserving per-topic order.
- The relay task iterates `relay_listener(f"{key_prefix}relay:*")`, splits the payload at the first LF into `seq` and entry, and calls `sse_publish(..., seq=seq)`. The hub drops the origin's echo because its sequence is not newer.
- The relay opens a topic it has not seen with `sse_open_topic(topic)` and an empty owner. The hub lets the first attach claim a topic with an empty owner (t02).
- `HubStreamBroker.attach_async` overrides the base method from t07. In shared mode it awaits `read_capped`, resolves the cursor, and returns a marker with `prelude` set to the caller's prelude plus the missed frames encoded with `SseFrame`, `replay="live"`, and `resume_seq=last_seq`.
- A cursor outside the shared log returns a marker for a fresh `evict_on_detach` topic whose prelude is the exceeded frame and which is ended at once. The client receives the exceeded frame and a closed stream, as on one ingress.
- `disconnect` and `close_session` enqueue `End` and `Close` control entries (`flags` bits 2 and 3, empty data) so every hub applies them in order; `close_session` also awaits `delete_capped` in the writer.
- `start()` creates the writer and relay tasks on first use from the running loop. `aclose()` cancels both, flushes the outbox with a 2-second bound, and closes an owned store.
- Each event loop that publishes owns its own outbox and writer; the relay runs once per process, guarded by a lock.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| `append_capped` fails | Log at `warning`, publish locally with `seq=0`, keep the stream live on this process |
| Relay connection drops | Reconnect with backoff from 50 ms to 5 s; frames missed meanwhile are recovered at the next attach through `read_capped` |
| Cursor not in the shared log and log non-empty | Exceeded frame, then a closed stream |
| Empty cursor with `retained` and `last_seq > len(entries)` | Exceeded frame, then a closed stream |
| Hub ring gap after `resume_seq` | Hub sends the exceeded frame and ends |
| `memory://`, `shm://`, or object store configured | Shared mode off; streams are process-local |
| `VERTEBRA_EMBEDDED_WORKER=1` with shared mode off | Log one `warning` at first broker use that streams are process-local |
| Loop closes with entries in the outbox | `aclose` flushes; entries left after the bound are dropped and counted |

Repository rules: no inline `#` comments, Google-style docstrings, PEP 585/604/695 types, frozen `msgspec.Struct` value objects with `gc=False`.

## Public-Seam Test Blueprint

`test_cache_store.py`:

- `test_relay_listener_rejects_non_driver_schemes`.
- `test_relay_listener_yields_published_payloads` with a stub driver listener.

`test_core_and_observability.py`, with a fake async store that implements `append_capped`, `read_capped`, `delete_capped`, and `relay_listener` in memory and fans relay payloads to every broker sharing it:

- `test_shared_publish_appends_then_publishes_with_store_sequence`.
- `test_shared_relay_delivers_remote_events_with_same_sequence` — two brokers, two captured sinks.
- `test_shared_origin_echo_carries_same_sequence` — the origin's sink receives the event twice with equal `seq`; hub-side dedup is covered by t02.
- `test_shared_attach_builds_prelude_and_resume_seq_from_log`.
- `test_shared_attach_cursor_outside_log_yields_exceeded_marker`.
- `test_shared_publish_order_is_preserved_per_topic_under_batching`.
- `test_shared_append_failure_keeps_local_stream_live`.
- `test_shared_mode_off_for_memory_store`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_core_and_observability.py src/py/tests/unit/framework/test_cache_store.py -q
uv run --no-sync ruff check src/py/vertebra/agent/core src/py/vertebra/cache
uv run --no-sync mypy src/py/vertebra/agent/core/sse_hub.py src/py/vertebra/cache/_async.py
```

## Acceptance Criteria

- Every test listed passes.
- `publish` performs no I/O and no await in shared mode.
- Before/after: with the fake store adding a 100 µs delay per append, time 1,000 `publish` calls. Record the per-call cost on the caller; it must stay under 2 µs while the writer drains in the background.
- Single-ingress `HubStreamBroker` starts no tasks and opens no connections.

## Notes & Discoveries

blocked: needs a running Docker/OrbStack for the live Redis/Valkey run.

`AsyncCacheStore.relay_listener(pattern)` yields `(channel, payload)` from one Redis or Valkey pattern subscription through the driver's notification source, and raises `ValueError` for other schemes. `HubStreamBroker(shared_store=..., key_prefix=...)` turns on shared mode; a non-Redis/Valkey store raises `ValueError`. `publish`, `publish_event`, `disconnect`, and `close_session` queue a log entry (`id_len u16`, id, `event_len u16`, event, `flags u8`: terminal, pause, end, close, assign_id; data) and do no I/O. A writer task per broker drains up to 64 entries per turn, appends them in order per topic and concurrently across topics, then applies each locally with the store's sequence; an append failure logs a warning and applies with `seq=0`. One relay task per process and key prefix applies other processes' entries with the relayed sequence and reconnects with 50 ms–5 s backoff; the hub drops echoes because it already applied their sequence. `attach_async` reads `read_capped`, passes the frames after the cursor as prelude, and sets `resume_seq` to the log's last sequence; a cursor outside the log returns a fresh topic whose prelude is the exceeded frame and which is ended at once. `aclose` flushes for up to 2 s and counts what it drops. `resolve_stream_broker` passes `AsyncCacheStore.from_sync(cache_store)` when the store is Redis or Valkey.

Concurrent publishers on one topic keep every event: the hub records applied sequences in a 64-wide window rather than a high-water mark, so a local event whose store sequence is lower than a relayed one that arrived first is still retained in sequence order and delivered once to live subscribers. An event more than 64 sequences behind the newest applied one is dropped.

Tests (fake Redis-like store in `test_core_and_observability.py`): store-sequence publish without I/O on the caller, relay delivery with the same sequence, prelude and `resume_seq` from the log, exceeded stream for a missing cursor, per-topic order under batching, append failure staying live, memory store refused; `test_relay_listener_rejects_non_driver_schemes`. No live Redis or Valkey run exists: Docker is not running on this host.

- Measured (release `_vertebra`, macOS arm64 M1 Max, CPython 3.12.13, 2026-11-29, load average 1.9 to 2.5, no other work running): 1,000 `HubStreamBroker.publish` calls in shared mode against a fake Redis-like store whose `append_capped` awaits `asyncio.sleep(100e-6)`, timed on the caller with the embedded transport capturing hub frames, seven fresh brokers. Caller cost 0.65 µs per `publish` (median and minimum), under the 2 µs bound. The writer drains the 1,000 appends in the background in a median 149.6 ms. For reference, awaiting the same append on the caller costs 146.2 µs per call (asyncio sleep granularity), which is what a publish that waited on the store would pay.

- Remaining: a live Redis and Valkey run of shared mode. The shared-mode code is in `fa1fc070`, with the relayed-event fix in `01537719`.

[^chapter]: [Chapter spec](../spec.md), section 2.9.
[^topologies]: [Runtime topologies and Python embedding](../../../../../knowledge/architecture/runtime/topologies-and-embedding.md).
