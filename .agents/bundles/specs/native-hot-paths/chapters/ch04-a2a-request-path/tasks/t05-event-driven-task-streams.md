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

No code or test is edited for this task. The read set, the ch02 spec, and the current `agent/core/sse.py` are read; no measurement is taken. The next step is to take the three "before" measurements against the unedited `service.py`, then apply the design below.

Design that fits the ch02 `follow` primitive (the coordinator directs `follow` in place of the queue reader this worksheet describes):

- Callers (`send_streaming_message`, `subscribe_to_task`, `stream_message`, `stream_resubscribe`) compute the cursor before the first `yield`: the frame returned by `_begin_message` when the message is claimed, otherwise the last id of `stream_broker.replay_after(task_id, "")`. Local mode opens `stream_broker.follow(task_id, cursor or None)` at that point and closes it in `finally`. `follow(None)` starts after the newest frame, which is the empty-cursor fix.
- Local reader: await `anext(subscription)` inside an `anyio.CancelScope`; the settlement listener calls `loop.call_soon_threadsafe(wake)`, and `wake` sets the flag and cancels the current scope on the reader's loop. On a wake, read `replay_after_checked(task_id, cursor)` once (`None` raises the replay-window error), yield those frames, read the store once, and synthesize the final status frame when the stored task ends the stream. When the stream continues after a drain, close the subscription and re-open `follow(task_id, cursor)`, so no `evt-<n>` parsing is needed. `SseReplayGapError` maps to the replay-window `INTERNAL_ERROR`.
- No reader parses `evt-<n>`. ch02 planner notes item 5 moves ids to `SseEventIdSequence`, which would break that parse.
- Shared mode opens `replay_subscription` inside the reader and keeps the 50 ms poll.
- The reader yields `(frame, update)` pairs so each frame is resolved once; `_decode_update` becomes a method reading the memo, an `OrderedDict` under a `threading.Lock` (front pops on a plain `dict` scan dead slots, as t02 records).
- Only `service.py` references `_decode_update`, `_follow_frames`, and `_publish_event`. `routes.py` consumes `stream_message` and `stream_resubscribe` frames, which then carry `bytes` data.

Open points for the coordinator:

- `watch_settlement` fires at once for a task with no active message and cannot be re-armed without spinning. A `subscribe_to_task` reader on handle B, attached to an `input-required` task, does not hear a later message or cancel made on handle A with a separate broker. The 50 ms poll covers this today. Closing it needs a store hook for the next reservation, in `tasks.py`.
- `CacheA2ATaskStore` inherits `settlement_notifications = True` until t07. Between t05 and t07 a duplicate `send_message` whose job settles in another process waits without the 25 ms re-check.
- `_stream_topics` never shrinks on `CacheA2ATaskStore`, because that store fires no eviction listener.
- Chapter spec section 2.7 lists the broker methods A2A may call and does not include `follow`.

[^chapter-spec]: [Chapter spec](../spec.md), sections 2.3, 2.7, and 2.8.
