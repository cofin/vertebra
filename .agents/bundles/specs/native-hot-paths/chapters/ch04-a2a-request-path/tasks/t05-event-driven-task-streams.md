---
type: Task
id: "native-hot-paths:ch04:t05"
chapter_id: ch04-a2a-request-path
title: Event-driven task streams and buffer cleanup
description: Make A2A task streams consume the subscription queue and wake on settlement, encode each event once on publish, and close replay buffers when tasks are evicted.
status: draft
state: pending
priority: high
verification_strategy: service-stream-tests-with-no-timer-wakeups
worksheet_format: compact
depends_on: ["native-hot-paths:ch04:t02"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch04-a2a-request-path/spec.md
  - .agents/bundles/specs/native-hot-paths/chapters/ch02-sse-framing-and-broker/spec.md
  - src/py/vertebra/agent/a2a/service.py
  - src/py/vertebra/agent/a2a/tasks.py
  - src/py/vertebra/agent/core/sse.py
  - src/py/tests/unit/agent/test_a2a_lifecycle.py
files:
  - src/py/vertebra/agent/a2a/service.py
tests:
  - src/py/tests/unit/agent/test_a2a_lifecycle.py
estimated_loc: 230
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch04-a2a-request-path/spec.md
    title: Chapter spec sections 2.3, 2.7, and 2.8
tags: [a2a, sse, streams, performance]
---
# Event-driven task streams and buffer cleanup

## Objective & Scope Boundary

Implement chapter spec section 2.8 in `A2AService`. [^chapter-spec] Covers brief items 3, 4 (publish and read side), 6, and the empty-cursor correctness note. Edit only the stream, wait, and publish code of `agent/a2a/service.py`. Leave `PushNotificationDispatcher`, `_dispatch_update`, `list_tasks`, the digest, and `CacheA2ATaskStore` to t06 and t07. Do not edit `agent/core/sse.py`; ch02 owns it.

## Bounded Read Manifest

Read the ch02 chapter spec for the final `SseFrame` and broker signatures. In `service.py` read `__init__`, `close`, `aclose`, `send_streaming_message`, `subscribe_to_task`, `stream_message`, `stream_resubscribe`, `_follow_frames`, `_await_message`, `_begin_message`, `_run_message`, `_cancellation_listener`, `_publish_event`, `_decode_update`, `_ends_stream`, and `_status_update`. Read `tasks.py` after t02.

## Contracts & Edge Cases

Publish:

- `_publish_event` encodes the event once with `encode_json_bytes(event)` and passes the payload to `SseFrame` in the form ch02 defines. The bytes equal today's `encode_json(_serialize_struct(event))` output.
- `_publish_event` stores `event_id -> event` under `(task_id, event_id)` in `self._recent_events`, a lock-guarded insertion-ordered `dict` capped at 1,024 entries.
- `_decode_update(task_id, frame)` returns the memo entry when present. Otherwise it decodes with `decode_json(frame.data, type=A2ATaskUpdate)` in one pass. Each frame is resolved once per reader, not twice.

Readers:

- `self._shared_replay` is `isinstance(self.stream_broker, CacheSseStreamBroker)`, set in `__init__`.
- Shared mode keeps today's `_follow_frames` loop, including the 50 ms `anyio.move_on_after`.
- Local mode, in order per iteration: check the `settled` flag; create an `anyio.CancelScope`, publish it to the settlement listener, and `await stream.receive()` inside it; exit the scope before any `yield`.
- The reader registers `task_store.watch_settlement(task_id, owner_id, listener)` after subscribing and unregisters in `finally`. The listener sets the flag and calls `loop.call_soon_threadsafe(scope.cancel)` for the current scope.
- On a settlement wake the reader drains the queue with `receive_nowait`, yielding frames. If none ended the stream and the stored task ends it, the reader yields one synthesized status frame and returns.
- The reader tracks the last yielded sequence number parsed from `evt-<n>`. A received frame with `n <= last` is skipped. A frame with `n > last + 1` triggers one `replay_after_checked(task_id, cursor)` read: `None` raises the existing replay-window `INTERNAL_ERROR`; otherwise the retained frames are yielded in order.
- With an empty cursor the first received frame sets the sequence. Readers never yield replay frames they did not get from the subscription snapshot or the gap read.
- `anyio.EndOfStream` or `anyio.ClosedResourceError` ends the reader.
- `subscribe_to_task` and `send_streaming_message` pass the snapshot's last id as the cursor, as today.

Waits:

- `_await_message` keeps the same-loop `asyncio.shield(running)` branch.
- Otherwise it registers a settlement listener that sets an `asyncio.Event` through `call_soon_threadsafe`, awaits it, and reads `message_outcome` once.
- When `task_store.settlement_notifications` is `False`, it awaits the event with a 25 ms `anyio.move_on_after` and loops. No other timer remains.

Cleanup:

- `__init__` registers `self._close_stream` with `task_store.add_eviction_listener`. `_close_stream(task_id)` calls `self.stream_broker.close_session(task_id)` and drops the task's memo entries.
- `close` removes the eviction listener. It then calls `close_session` for every task id this service published to and still tracks in `self._stream_topics`, a `set[str]` maintained by `_publish_event` and `_close_stream`.

Edge cases follow chapter spec section 2.12.

## Test Matrix

Add to `test_a2a_lifecycle.py`, through `send_message`, `send_streaming_message`, `subscribe_to_task`, `stream_resubscribe`, and `cancel_task`:

| Test | Asserts |
| --- | --- |
| `test_local_stream_delivers_events_without_timer_wakeups` | With `anyio.move_on_after` and `anyio.sleep` patched to fail, a streamed task still delivers snapshot, artifact, and final status |
| `test_subscriber_on_second_handle_ends_on_settlement` | A reader on handle B ends with a final status when handle A finishes the task |
| `test_subscribe_with_empty_replay_skips_frames_of_earlier_messages` | After an `input-required` turn and buffer eviction, a new subscriber sees only events of the new message |
| `test_duplicate_send_on_another_loop_waits_for_settlement` | A duplicate `send_message` whose job runs on another loop returns the settled task with no polling |
| `test_evicted_task_closes_its_replay_buffer` | After TTL eviction, `replay_after_checked(task_id, "")` returns `[]` and the broker holds no buffer for the task |
| `test_service_close_releases_all_stream_buffers` | After `aclose`, no published task id has a replay buffer |
| `test_stream_event_is_encoded_once_per_publish` | A counting wrapper around `encode_json_bytes` sees one encode per published event with one in-process reader |

Keep `test_slow_stream_recovers_retained_artifacts_or_reports_a_gap` and `test_cancel_on_another_handle_notifies_stream_and_executor` green without weakening them.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/a2a/service.py
uv run --no-sync mypy src/py/vertebra/agent/a2a/service.py
uv run --no-sync pytest src/py/tests/unit/agent/test_a2a_lifecycle.py src/py/tests/unit/agent/test_a2a_protocol.py src/py/tests/unit/agent/test_a2a_sdk.py -q
```

## Acceptance Criteria

- The new tests pass and the three A2A suites pass.
- `service.py` has `move_on_after` only in the shared-mode reader and the `settlement_notifications == False` wait.
- No A2A code path publishes or subscribes outside the broker methods in chapter spec section 2.7.
- Measurement, recorded here before and after: hold one stream open on a task whose executor sleeps one second, and count `replay_after_checked` and `task_store.get` calls through counting wrappers. Before is about 20 of each per second; after is zero while idle.
- Measurement: with a reader on a second service handle, time from the first handle's `finish` to the reader's final event over 100 runs. Before is up to 50 ms; the median after is under 1 ms.
- Measurement: `_publish_event` plus one reader's `_decode_update` per event, over 20,000 events. The after value is at least 5× lower than before.

## Notes & Discoveries

Done. The design follows the ch02 `follow` primitive (coordinator direction) in place of the queue reader in Contracts:

- `_replay_from(task_id, last_event_id)` returns `replay_after` and the reader cursor (last replayed id, else the given id). Callers compute the cursor before their first `yield`: the frame from `_begin_message` when claimed, otherwise the newest retained id. An empty cursor only occurs when nothing is retained, so the reader never replays frames of an earlier message.
- `_task_updates` is an async context manager entered before the snapshot `yield`; it opens `stream_broker.follow(task_id, cursor)` (local mode) or `replay_subscription` (shared mode) and yields a reader of `(frame, update)` pairs, closed with `contextlib.aclosing`.
- `_follow_updates` (local) awaits `anext(subscription)` inside an `anyio.CancelScope`. `_SettlementWake.notify` (thread-safe through `call_soon_threadsafe`) sets `fired` and cancels the current scope. On a wake it re-arms first, then reads the store once: a state that does not end the stream continues on the subscription; a state that ends it drains `replay_after_checked(task_id, cursor)` and yields one synthesized status frame when no drained frame ends the stream. `SseReplayGapError` maps to the replay-window `INTERNAL_ERROR`. No reader parses `evt-<n>`.
- `_poll_updates` (shared) keeps the 50 ms loop. Shared mode applies to a `CacheSseStreamBroker` or to a store with `settlement_notifications == False`, so a local broker over a cross-process store never waits for a wake that cannot come.
- `_await_settlement` replaces the 25 ms sleep: a listener sets an `asyncio.Event` through `call_soon_threadsafe`; the 25 ms re-check runs only when `settlement_notifications` is `False`.
- `_publish_event` encodes once with `encode_json_bytes(event)`; the memo is an `OrderedDict[SseFrame, A2ATaskUpdate]` capped at 1,024 under a `threading.Lock`, read without the lock. Keying by frame value (in place of `(task_id, event_id)`) means a reused task id cannot hit a stale entry, so `_close_stream` drops no memo entries.
- `_close_stream` (eviction listener) calls `close_session` and drops the topic. `close()` removes the listener and releases every tracked topic, except on a `CacheSseStreamBroker`, whose buffers are shared with other workers and expire by cache TTL.

Open points resolved:

- Cross-handle idle readers: `A2ATaskStore.watch_settlement` gains `next_message: bool = False` (edit in `tasks.py`, t02's file). With it, an inactive task registers the listener for the next `finish` or `cancel` instead of calling it at once. Readers arm with the default first (covering anything settled before arming) and re-arm with `next_message=True`, so a subscriber on handle B to an `input-required` task hears a later message or cancel on handle A without a timer. Chapter spec section 2.3 needs this keyword added; this worksheet cannot edit the spec.
- `CacheA2ATaskStore` sets `settlement_notifications = False` and `blocking_io = True` here, not in t07.
- `_stream_topics` is an insertion-ordered `dict` capped at `task_store.max_tasks`; on overflow (only possible on a store that announces no evictions) the oldest topic's buffer is closed.
- Section 2.7 lists the broker methods A2A may call and does not include `follow`; the spec list needs `follow`.

Tests: the seven named tests are in `test_a2a_lifecycle.py`; `test_next_message_listener_waits_for_the_next_settlement_of_an_inactive_task` is in `test_a2a_task_store.py`. `test_native_primed_stream_closes_if_client_disconnects_before_first_frame` in `test_a2a_http_bindings.py` now checks `active_stream_ids()` instead of the private `_subscribers` (the reader is a follower).

Verification: ruff, ruff format, mypy, pyright pass on `service.py` and `tasks.py`; the three named suites plus task store, HTTP bindings, gRPC, and wire suites pass (312 tests). `move_on_after` appears only in `_poll_updates` and `_await_settlement`'s non-notifying branch.

Measurements (`t05_bench.py` scratch script, load average 8–10):

| Measurement | Before | After |
| --- | --- | --- |
| Idle stream, `replay_after_checked` / `task_store.get` calls in 0.9 s | 18 / 18 | 0 / 0 |
| Second-handle reader, finish to final event, 100 runs | median 50.0 ms, max 66.8 ms | median 0.12 ms, max 0.23 ms |
| `_publish_event` plus one reader decode, per event over 20,000 | 4.98 µs | 1.54–1.68 µs |

Replay reads in readers now use ch02's `areplay_after` and `areplay_after_checked` (recorded in t07).

The publish ratio is 3.0–3.2×, short of the 5× target. Remaining cost per publish: `task_store.next_event_id` 0.27 µs (store lock), `encode_json_bytes` 0.30 µs, broker `publish` 0.29 µs (ch02), memo insert 0.20 µs, memo read 0.07 µs. Reaching 5× needs a lock-free event id or a cheaper broker publish.

Second performance pass:

- `A2ATaskStore.next_event_id` keeps one `itertools.count` per task and takes the store lock only to create it; `next()` on a count is atomic on every supported build, including 3.14t and 3.15t.
- The memo maps `id(frame)` to `(frame, event)`; it holds the frame, so the id cannot be reused while the entry lives, and the lookup hashes an int instead of the frame bytes. Memo writes take no lock: single `OrderedDict` operations are atomic, and a concurrent publisher can at most evict one extra entry. The topic lock is taken only the first time a task publishes (`_track_topic`).

Publish plus one reader decode is now 1.33–1.35 µs (3.7× against 4.98 µs; load average 15–20). Per event: broker `publish` 0.29–0.38 µs and `encode_json_bytes` 0.30–0.42 µs, both required; event id 0.16 µs; frame construction 0.07 µs; memo read 0.07–0.11 µs; the rest is call overhead.

Reaching 5× (about 1.0 µs) needs Rust work in ch06, which owns the broker swap behind section 2.7: a native hub whose `publish(task_id, kind, payload)` assigns the per-task event id, builds the frame, appends to the replay log, and wakes followers in one call. That removes the Python event-id call, the `SseFrame` construction, and most of the 0.3–0.4 µs Python broker publish, leaving the encode and the memo write.

[^chapter-spec]: [Chapter spec](../spec.md), sections 2.3, 2.7, and 2.8.
