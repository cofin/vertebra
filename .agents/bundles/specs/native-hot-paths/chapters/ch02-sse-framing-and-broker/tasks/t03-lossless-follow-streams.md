---
type: Task
id: native-hot-paths:ch02:t03
chapter_id: ch02-sse-framing-and-broker
title: Lossless follow and open_stream
description: Add a cursor-based follow subscription with a typed gap error and rebuild open_stream on it with an explicit resync frame.
status: draft
state: pending
priority: high
verification_strategy: unit
worksheet_format: full
depends_on: ["native-hot-paths:ch02:t02"]
read_set:
  - src/py/vertebra/agent/core/sse.py
  - src/py/vertebra/agent/mcp/service.py
  - src/py/tests/unit/agent/test_core_and_observability.py
  - src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py
files:
  - src/py/vertebra/agent/core/sse.py
  - src/py/vertebra/agent/core/__init__.py
tests:
  - src/py/tests/unit/agent/test_core_and_observability.py
estimated_loc: 340
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Review brief section 3, finding on dropped live frames and silent truncation
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch02-sse-framing-and-broker/spec.md
    title: Chapter spec sections 2.2 to 2.5
tags: [sse, replay, broker, streaming]
---
# Lossless follow and open_stream

## Objective & Scope Boundary

A subscriber can no longer lose a live frame because its queue is full, and a subscriber that cannot be served from the retained window is told so. This completes finding F3. [^research]

In scope: `SseSubscription`, `SseByteStream`, `SseReplayGapError`, `SSE_RESYNC_EVENT`, `SseStreamBroker.follow`, `open_stream`, `disconnect`, `close_session`, `active_stream_ids`. Out of scope: the lock and cross-loop wake (t04), and the cache broker's resume path (t06). This task may assume one event loop.

## Bounded Read Manifest

- `src/py/vertebra/agent/core/sse.py` — `SseStreamBroker`, `_ManagedSseStream`, `CacheSseStreamBroker._subscribe_raw`.
- `src/py/vertebra/agent/mcp/service.py` — the two `open_stream` call sites and the `MCPHttpResponse(stream=...)` hand-off.
- `src/py/tests/unit/agent/test_core_and_observability.py` — `test_sse_broker_open_stream_replay_keepalive_limits_and_cleanup`.
- `src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py` — `test_mcp_get_sse_session_replay_keepalive_and_owner_limit` and the mount tests that wrap `open_stream`.

## Symbol & Signature Contracts

```python
SSE_RESYNC_EVENT: Final = "resync"


class SseReplayGapError(VertebraError):
    def __init__(self, session_id: str, last_event_id: str) -> None: ...
    session_id: str
    last_event_id: str


class SseSubscription(AsyncIterator[SseFrame]):
    session_id: str
    def __aiter__(self) -> Self: ...
    async def __anext__(self) -> SseFrame: ...
    async def aclose(self) -> None: ...
    async def __aenter__(self) -> Self: ...
    async def __aexit__(self, *exc_info: object) -> None: ...


class SseByteStream(AsyncIterator[bytes]):
    session_id: str
    owner_id: str | None
    last_event_id: str | None
    def __aiter__(self) -> Self: ...
    async def __anext__(self) -> bytes: ...
    async def aclose(self) -> None: ...


class SseStreamBroker:
    def follow(self, session_id: str, last_event_id: str | None = None) -> SseSubscription: ...
    def open_stream(
        self,
        session_id: str,
        *,
        owner_id: str | None = None,
        last_event_id: str | None = None,
        heartbeat_seconds: float = 15.0,
        max_streams_per_owner: int = 8,
    ) -> SseByteStream: ...
```

`SseByteStream` replaces `_ManagedSseStream`. Export the five new names from `sse.py` and `agent/core/__init__.py`.

Internals:

- The broker keeps `_followers: dict[str, list[_Follower]]` beside `_subscribers`. `_Follower` is a private slotted class with `buffer: SseReplayBuffer`, `cursor: int`, `gap: bool`, `ended: bool`, `closed: bool`, `loop: asyncio.AbstractEventLoop | None`, `event: asyncio.Event | None`, and `prefix_loader: Callable[[], list[SseFrame] | None] | None`.
- `follow` and `open_stream` are synchronous. They create the session buffer when missing, resolve the cursor per chapter spec section 2.3, and register the follower. [^chapter-spec]
- Cursor resolution: `None` sets `cursor = buffer.last_seq`. `""` sets `cursor = buffer.first_seq - 1` and `gap = buffer.first_seq > 1`. An id sets `cursor = buffer.seq_of(id)`; a miss sets `gap = True` and `cursor = buffer.first_seq - 1`.
- `prefix_loader` is `None` in the base broker. t06 uses it for the shared log.
- The first `__anext__` binds `loop = asyncio.get_running_loop()` and creates `event`.
- Read loop: `event.clear()`, then `frames = buffer.read_after(cursor)`. `None` sets `gap`. A non-empty list is held in the subscription and yielded one frame per `__anext__`, advancing `cursor`. An empty list awaits `event.wait()`.
- `publish` appends to the buffer and then calls `event.set()` on each follower of the session that has an event. It keeps delivering to the queue subscribers from `_subscribers` as it does today.
- `publish` returns true when the session has a follower or a queue subscriber. `active_stream_ids` lists sessions that have either.
- `disconnect(session_id)` sets `ended` on each follower and wakes it. An ended follower yields the frames still after its cursor, then stops.
- `close_session(session_id)` sets `closed`, wakes the followers, and drops the buffer. A closed follower stops at once.
- Unsubscribing the last follower or queue subscriber of an `anon-` session drops its buffer, as today.
- `SseByteStream.__anext__` waits with `asyncio.timeout(heartbeat_seconds)` and returns `b": keepalive\n\n"` on timeout. It returns `frame.encode()` otherwise.
- Owner quota accounting and `StreamLimitExceededError` behave as today. `aclose`, exhaustion, and any exception out of `__anext__` release the quota exactly once.

## Edge Cases & Error Semantics

| Case | `follow` | `open_stream` |
| --- | --- | --- |
| Gap at subscribe or while following | Next `__anext__` raises `SseReplayGapError`, then the subscription is closed | Emits one resync frame, sets `cursor = buffer.first_seq - 1`, clears `gap`, continues |
| `disconnect` with unread frames | Yields them, then `StopAsyncIteration` | Same, as bytes |
| `close_session` | `StopAsyncIteration` | `StopAsyncIteration` |
| `aclose` twice | No error | No error; quota released once |
| `heartbeat_seconds <= 0` or `max_streams_per_owner < 0` | n/a | `ValueError`, as today |
| Subscribe, then publish before the first `__anext__` | Frames are read from the log on the first call | Same |
| Session id never published | Waits for the first frame | Waits; keepalive on timeout |

The resync frame is `SseFrame(event=SSE_RESYNC_EVENT, data=b'{"reason":"replay_window_exceeded"}')` with no id, so it never moves the client's `Last-Event-ID`.

Repository rules: no inline `#` comments, Google-style docstrings, PEP 585, 604, and 695 types, JSON through `vertebra.utils.serializers` when not a literal.

## Public-Seam Test Blueprint

Add to `test_core_and_observability.py`, all `@pytest.mark.anyio`.

| Test | Steps | Expected |
| --- | --- | --- |
| `test_sse_follow_delivers_every_frame_to_a_slow_subscriber` | `follow("s")`, publish 1000 frames with capacity 1024 before the first read, then drain | 1000 frames in order |
| `test_sse_follow_resumes_after_cursor_without_slot_limit` | publish 499, `follow("s", first_id)` | 498 frames in order |
| `test_sse_follow_raises_gap_for_unknown_and_evicted_cursor` | capacity 4; unknown id; evicted id; `""` after eviction | `SseReplayGapError` carrying the session id and cursor |
| `test_sse_follow_raises_gap_when_subscriber_falls_behind` | capacity 4; follow; read 1; publish 10 | `SseReplayGapError` on the next read |
| `test_sse_follow_live_only_when_cursor_is_none` | publish 3, `follow("s")`, publish 1 | Only the fourth frame |
| `test_sse_follow_ends_after_disconnect_and_close_session` | unread frames then `disconnect`; separate case `close_session` | Drains then stops; stops at once |
| `test_sse_open_stream_emits_resync_then_continues` | capacity 4; publish 6; `open_stream("s", last_event_id="1", heartbeat_seconds=1.0)` | First chunk is `event: resync\ndata: {"reason":"replay_window_exceeded"}\n\n`, then 4 frames |
| `test_sse_open_stream_exposes_cursor_attributes` | open with owner and cursor | `session_id`, `owner_id`, `last_event_id` match |

The existing `test_sse_broker_open_stream_replay_keepalive_limits_and_cleanup` passes unchanged, including its `broker._buffers` assertions.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/core src/py/tests/unit/agent/test_core_and_observability.py
uv run --no-sync ruff format --check src/py/vertebra/agent/core/sse.py src/py/tests/unit/agent/test_core_and_observability.py
uv run --no-sync mypy src/py/vertebra/agent src/py/tests/unit/agent/test_core_and_observability.py
uv run --no-sync pytest src/py/tests/unit/agent/test_core_and_observability.py src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py -q
```

Measurement, run before and after with `N=100` for timing and `N=2000` for delivery:

```bash
N=2000 uv run --no-sync python -c "
import asyncio, os, time
from vertebra.agent.core.sse import SseFrame, SseStreamBroker
async def main():
    total = int(os.environ['N'])
    broker = SseStreamBroker(replay_capacity=4096)
    stream = broker.open_stream('s', heartbeat_seconds=0.2)
    frames = [SseFrame(id=str(n), data=b'{\"n\":1}') for n in range(total)]
    start = time.perf_counter()
    for frame in frames:
        broker.publish('s', frame)
    got = 0
    while got < total:
        chunk = await anext(stream)
        if chunk.startswith(b':'):
            break
        got += 1
    print('delivered', got, 'of', total, round((time.perf_counter() - start) * 1e6 / total, 2), 'us/frame')
asyncio.run(main())
"
```

## Acceptance Criteria

- With `N=2000` the script prints `delivered 128 of 2000` before the change and `delivered 2000 of 2000` after it.
- With `N=100` the per-frame time after the change is no more than 1.25 times the time before it.
- Every blueprint test passes and the MCP SSE test file passes unchanged.
- `open_stream` contains no `create_memory_object_stream` call.
- `mypy src/py/vertebra/agent` passes with no edits outside `agent/core`.

## Notes & Discoveries

- `A2AService._follow_frames` reads frames through `replay_after_checked` and uses the queue only to wake. It consumes one queue item per idle pass, so its queue fills on any task longer than 128 frames. Closing or signalling in-band on a full queue would break it, which is why the queue helpers stay wake-only.
- `AgentController.get_turn_stream` calls `int(frame.id)` on every frame it receives. An in-band control frame on the queue path would raise there.
- ch06 can map `SseByteStream.session_id`, `owner_id`, and `last_event_id` to a native topic-subscription marker without a caller change.

- Measurement: with `N=2000` the worksheet script prints `delivered 128 of 2000` before the change and `delivered 2000 of 2000` after it. With `N=100` (best of 200 runs) the per-frame time is 17.75 µs before and 0.73 µs after.
- Contradiction: this worksheet says a follower stops at once after `close_session`. `MCPCore.aclose` and `_ListenStreamWrapper` publish the final `resultType: complete` frame and then call `close_session`, and `test_stateless_subscription_acknowledges_requested_notifications_and_closes_with_result` reads that frame afterwards. The queue implementation delivered frames queued before the close. The code therefore keeps that behavior for `open_stream`: a byte stream delivers the frames published before `close_session` and then stops. A `follow` subscription stops at once, as specified. This needs a decision in `/flow:revise`.
- `CacheSseStreamBroker` resume across workers went through its `_subscribe_raw` override, which `open_stream` no longer calls. `test_mcp_distributed_cache_stores_cross_worker_and_aclose` needs that resume before t06 lands, so the base broker has a `_replay_seed(session_id)` hook that the cache broker answers from the shared cache. A seed replaces the local buffer only while the session has no follower, because followers hold their buffer. t06 replaces the hook with `prefix_loader`.
- `SseSubscription.__anext__` does not release the subscription when it is cancelled, so a caller can wrap it in a timeout and retry. Callers release it with `aclose` or `async with`. `SseByteStream.__anext__` releases on any exception, as `_ManagedSseStream` did.
- `SseReplayGapError.last_event_id` carries the id of the last delivered frame when the gap appears while following, and the subscribe cursor otherwise.

[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 3.
[^chapter-spec]: [Chapter spec](../spec.md), sections 2.2 to 2.5.
