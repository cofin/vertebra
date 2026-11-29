---
type: Task
id: native-hot-paths:ch02:t04
chapter_id: ch02-sse-framing-and-broker
title: Lock and loop-affine wake
description: Guard broker state with one lock and deliver every wake and queue send on the loop that owns the subscriber.
status: draft
state: completed
priority: high
verification_strategy: unit
worksheet_format: compact
depends_on: ["native-hot-paths:ch02:t03"]
read_set:
  - src/py/vertebra/agent/core/sse.py
  - src/py/vertebra/server/_loops.py
  - .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
  - src/py/tests/unit/agent/test_core_and_observability.py
files:
  - src/py/vertebra/agent/core/sse.py
tests:
  - src/py/tests/unit/agent/test_core_and_observability.py
estimated_loc: 230
plan_revision: 1
plan_commit: null
commit: a0ec13b2
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Review brief section 3, finding on unlocked broker state
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch02-sse-framing-and-broker/spec.md
    title: Chapter spec sections 2.4 and 2.5
tags: [sse, broker, free-threaded, concurrency]
---
# Lock and loop-affine wake

## Objective & Scope Boundary

A frame published from one `EventLoopPool` shard or thread reaches a subscriber on another without touching that subscriber's loop state from the wrong thread. Covers finding F4, which the brief marks SUSPECTED. [^research] The task first reproduces the hazard in a test, then fixes it.

In scope: `SseStreamBroker` and `SseReplayBuffer` access, follower wake, queue-subscriber delivery, owner quota. Out of scope: the cache broker's store calls (t06, t07).

## Bounded Read Manifest

- `src/py/vertebra/agent/core/sse.py` — every method that reads or writes `_buffers`, `_subscribers`, `_followers`, `_owner_stream_counts`.
- `src/py/vertebra/server/_loops.py` — `EventLoopPool`, to confirm each shard is an `asyncio` loop on its own thread.
- `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` — the free-threaded gate.

## Contracts & Edge Cases

- Add `self._lock = threading.Lock()` to `SseStreamBroker`. Every read or write of `_buffers`, `_subscribers`, `_followers`, `_owner_stream_counts`, and every `SseReplayBuffer` call made through the broker, holds it.
- The quota check and increment in `open_stream` happen in one critical section.
- No `await`, no `send_nowait`, no `Event.set`, and no store call runs while the lock is held. `publish` appends and snapshots the subscriber lists under the lock, then releases it, then wakes.
- Each queue subscriber is stored as a private slotted record `_QueueSubscriber(send_stream, loop)`. `loop` is the running loop at subscribe time, or `None` when `subscribe` is called outside a loop.
- Wake rule for followers and queue subscribers: read the publisher's running loop once per `publish` with `asyncio.get_running_loop()` inside `try/except RuntimeError`. When the subscriber's loop is `None` or is the publisher's loop, act directly. Otherwise call `loop.call_soon_threadsafe`.
- `call_soon_threadsafe` raising `RuntimeError` means the loop is closed. Remove that subscriber under the lock.
- Queue delivery through `call_soon_threadsafe` runs a broker method that calls `send_nowait` and handles `WouldBlock`, `ClosedResourceError`, and `BrokenResourceError` on the subscriber's loop. A closed or broken stream is removed under the lock.
- `disconnect` and `close_session` close queue send streams and wake followers through the same rule.
- Follower read loop order stays `event.clear()`, then read under the lock, then `await event.wait()`. A publish that lands after the read schedules `set` after the `clear`, so no wake is lost.
- `publish` keeps its return meaning: true when the session had a follower or a live queue subscriber at snapshot time.
- `_ManagedSseStream` state from t03 (`SseByteStream`, `SseSubscription`) is touched only by its own loop, apart from `ended`, `closed`, and `gap`, which are written under the lock.
- Repository rules: no inline `#` comments, Google-style docstrings, PEP 585 and 604 types.

## Test Matrix

Add to `test_core_and_observability.py`.

| Test | Steps | Expected |
| --- | --- | --- |
| `test_sse_follow_receives_frames_published_from_another_thread` | Follower on the test loop; a `threading.Thread` publishes 500 frames | 500 frames in order; the follower's `Event.set` ran on the follower loop (assert via `threading.get_ident()` recorded in a wrapped `call_soon_threadsafe`) |
| `test_sse_follow_receives_frames_published_from_another_loop` | Second `asyncio` loop on its own thread publishes through `asyncio.run_coroutine_threadsafe` | All frames in order |
| `test_sse_queue_subscriber_delivery_runs_on_owner_loop` | `replay_subscription` on the test loop; publish from a thread | Frames arrive; no `send_nowait` call happens on the publisher thread |
| `test_sse_publish_from_threads_keeps_every_frame` | 8 threads × 500 publishes to one session, capacity 8192 | `last_seq == 4000`, 4000 distinct ids retained |
| `test_sse_owner_quota_is_atomic_across_threads` | 32 threads call `open_stream` with `max_streams_per_owner=4` | Exactly 4 succeed, 28 raise `StreamLimitExceededError`, `owner_stream_count == 4` |
| `test_sse_publish_drops_subscriber_whose_loop_closed` | Follower bound to a loop that is then closed; publish from the main thread | No exception; `active_stream_ids()` no longer lists the session |

Write the first test before the fix and confirm it fails or raises on the current code. Record the observed failure in the commit body.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/core/sse.py src/py/tests/unit/agent/test_core_and_observability.py
uv run --no-sync ruff format --check src/py/vertebra/agent/core/sse.py src/py/tests/unit/agent/test_core_and_observability.py
uv run --no-sync mypy src/py/vertebra/agent src/py/tests/unit/agent/test_core_and_observability.py
uv run --no-sync pytest src/py/tests/unit/agent/test_core_and_observability.py src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py src/py/tests/unit/agent/test_a2a_lifecycle.py -q
```

When a free-threaded interpreter is installed, also run:

```bash
UV_PROJECT_ENVIRONMENT=.venv-ft uv run --no-sync pytest src/py/tests/unit/agent/test_core_and_observability.py -q -k "sse"
```

Measurement, before and after:

```bash
uv run --no-sync python -c "
import timeit
from vertebra.agent.core.sse import SseFrame, SseStreamBroker
broker = SseStreamBroker(replay_capacity=1024)
frame = SseFrame(id='1', data=b'{}')
print(round(min(timeit.repeat(lambda: broker.publish('s', frame), number=100000, repeat=5)) / 100000 * 1e9), 'ns/publish')
"
```

## Acceptance Criteria

- Every row of the test matrix passes on CPython 3.12, and on 3.14t or 3.15t when `.venv-ft` exists.
- Uncontended `publish` costs no more than 150 ns over the value measured before the change.
- `sse.py` has no access to the four state dicts outside a `with self._lock` block.
- The MCP and A2A test files in the verification command pass unchanged.

## Notes & Discoveries

- No production or test file is edited for this task. Preflight is complete: every anchor in the worksheet matches `sse.py` as t03 leaves it.
- The working tree before this task runs `pytest test_core_and_observability.py test_mcp_protocol_sessions_and_sse.py test_a2a_lifecycle.py` at 281 passed, 9 failed. The 9 failures are `test_classify_jsonrpc_frame_rejects_invalid_envelopes[...]` (7) and two `test_schema_digest_cache_*` native tests, owned by other chapters. Every SSE test passes.
- `test_a2a_http_bindings.py` reads `len(service.stream_broker._subscribers)` and its truthiness, so `_subscribers` stays a dict of non-empty lists when it holds `_QueueSubscriber` records.
- `_subscribe_raw` prefills missed frames with `send_nowait`. To keep that outside the lock without losing a frame published in between, prefill first, then take the lock, read `buffer.read_after(seen_seq)`, and register only when that delta is empty; otherwise release, send the delta, and repeat.
- A follower dropped because its loop is closed never runs `_release`, so its owner slot leaks unless `_Follower` carries `owner_id` and a counted flag that `_detach_follower` releases once. That also removes the `SseByteStream._release` override.
- The wake helper returns false on `RuntimeError` from `call_soon_threadsafe` and the caller detaches; `_detach_follower` must not wake through the same path again for a closed loop.
- Implemented. The six matrix tests are in `test_core_and_observability.py`. The cross-thread test spies on `asyncio.Event.set` rather than `call_soon_threadsafe`, which states the property directly: every wake runs on the follower's loop thread.
- Observed failure before the fix (script `scratchpad/ch02/pre_t04_thread_check.py` against `sse_pre_t04_current.py`): all 500 frames arrive under the GIL, but all 500 `asyncio.Event.set` calls run on the publisher thread. After the fix, 0 of 498 run there.
- Every session-map mutation is copy-on-write, so `publish` reads the follower and subscriber lists it snapshots under the lock without copying them.
- Base `publish` and `CacheSseStreamBroker.publish` both append through `_append_locked` under the lock.
- Measurement (release `_vertebra`, macOS arm64 M1 Max, CPython 3.12.13, 2026-11-29, load average 1.9 to 2.5, no other work running; uncontended `SseStreamBroker(replay_capacity=1024).publish("s", frame)`, best of 7 x 100,000 calls, interleaved in one process): 152 ns with the pre-t04 copy and 419 to 420 ns with the current `sse.py`, +267 ns, over the 150 ns bound. The `dd43135e` worktree reads 214 ns against 408 ns for the current tree in separate processes.
- Where the current 420 ns goes (each piece timed alone, 200,000 calls): `with self._lock` about 100 ns over an empty call, `_append_locked` about 200 ns (method call, buffer lookup, `SseReplayBuffer.append` at 60 ns, `_frame_flags` at 35 ns, the `_ended` check), `_mark` about 50 ns, and the keyword-argument call itself. Inlining the append into the base `publish` and skipping `_mark`/`_frame_flags` when neither mark is set are the two available cuts.
- The free-threaded matrix run applies once `.venv-ft` exists; this host has none.
- `test_a2a_http_bindings.py::test_native_primed_stream_closes_if_client_disconnects_before_first_frame` checks `active_stream_ids()` (ch04 t05), because `A2AService` reads through `follow`, which registers in `_followers`.
- Base `publish` appends inline on the unmarked path: it takes `self._lock` with `acquire`/`release` in `try`/`finally` (about 70 ns cheaper than `with` here), appends to the buffer deque and bumps `last_seq` directly, discards from `_ended` only when that set is non-empty, and snapshots followers and subscribers. A call with `terminal`, `pause`, or an already marked `_MarkedFrame` takes the `_mark` + `_append_locked` path, so mark handling runs only when a mark is set. `CacheSseStreamBroker.publish` still appends through `_append_locked`.
- Measurement after the inline path (debug `_vertebra` installed, which `publish` does not call into; macOS arm64 M1 Max, CPython 3.12.13, 2026-11-29, load average 2.7 to 3.4; best of 7 x 100,000 calls, interleaved with the pre-t04 copy in one process, `scratchpad/ch02/publish_bench.py`): pre-t04 151 to 161 ns, before this change 403 to 404 ns, after 239 ns. The worksheet command alone prints 239 ns. The increase over pre-t04 is 78 to 88 ns, inside the 150 ns bound. `pytest test_core_and_observability.py -k sse` passes 91 of 91 on five consecutive runs.
- A copy of the pre-t04 module for interleaved before/after `publish` timing is at `/private/tmp/claude-501/-Users-cody-Code-calderous-vertebra/6c09d0af-3245-4a3b-a96f-06a4ee324751/scratchpad/ch02/sse_pre_t04.py`.

[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 3.
[^chapter-spec]: [Chapter spec](../spec.md), sections 2.4 and 2.5.
