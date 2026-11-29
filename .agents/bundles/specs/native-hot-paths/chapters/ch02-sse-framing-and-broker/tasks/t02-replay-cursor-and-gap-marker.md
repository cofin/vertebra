---
type: Task
id: native-hot-paths:ch02:t02
chapter_id: ch02-sse-framing-and-broker
title: Sequence cursors and the replay gap marker
description: Give the replay buffer sequence cursors, mark list replays that could not honor a cursor, and stop truncating queue replay at 128 frames.
status: draft
state: pending
priority: high
verification_strategy: unit
worksheet_format: compact
depends_on: ["native-hot-paths:ch02:t01"]
read_set:
  - src/py/vertebra/agent/core/sse.py
  - src/py/vertebra/agent/controller.py
  - src/py/vertebra/agent/a2a/service.py
  - src/py/tests/unit/agent/test_core_and_observability.py
files:
  - src/py/vertebra/agent/core/sse.py
  - src/py/vertebra/agent/core/__init__.py
tests:
  - src/py/tests/unit/agent/test_core_and_observability.py
estimated_loc: 190
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Review brief section 3, finding on 128-slot replay truncation
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch02-sse-framing-and-broker/spec.md
    title: Chapter spec sections 2.2 and 2.3
tags: [sse, replay, broker]
---
# Sequence cursors and the replay gap marker

## Objective & Scope Boundary

A resumed queue subscription receives every retained frame, and list replays say when the cursor was not honored. This is the first half of finding F3. [^research] The task also adds the sequence API that t03 builds `follow` on.

In scope: `SseReplayBuffer`, `SseReplay`, `SseStreamBroker.replay_subscription`, `replay_after`, and `_subscribe_raw`. Out of scope: `follow`, `open_stream`, locking, and the cache broker.

## Bounded Read Manifest

- `src/py/vertebra/agent/core/sse.py` — `SseReplayBuffer`, `SseStreamBroker._subscribe_raw`, `replay_subscription`, `replay_after`.
- `src/py/vertebra/agent/controller.py` — `get_turn_stream`, to confirm it reads the replay as a plain list.
- `src/py/vertebra/agent/a2a/service.py` — the four `replay_subscription` call sites, to confirm the same.

## Contracts & Edge Cases

`SseReplayBuffer` additions:

- `last_seq: int` — sequence of the newest frame, `0` when nothing was ever appended. `append` increments it.
- `first_seq: int` — sequence of the oldest retained frame, `last_seq + 1` when empty.
- `seq_of(event_id: str) -> int | None` — sequence of the retained frame with that id, scanning newest first.
- `read_after(seq: int) -> list[SseFrame] | None` — frames with sequence greater than `seq`. Returns `None` when `seq < first_seq - 1`. Returns `[]` when `seq >= last_seq`.
- `read_after` copies only the `last_seq - seq` newest frames by walking `reversed(self._buffer)`. It never iterates from the left of the deque. One new frame costs one step.
- `replay_since`, `replay_since_checked`, and `all_frames` keep their results.

`SseReplay` (public, exported from `sse.py` and `agent/core/__init__.py`):

- `class SseReplay(list[SseFrame])` with `__slots__ = ("gap",)` and `__init__(self, frames: Iterable[SseFrame] = (), *, gap: bool = False)`.
- `replay_subscription` yields `(recv_stream, SseReplay)` and `replay_after` returns `SseReplay`.
- `gap` is true when `replay_since_checked` returned `None`. The list then holds every retained frame, as today.
- A session with no buffer and an empty cursor gives an empty list with `gap` false. A session with no buffer and a non-empty cursor gives an empty list with `gap` true.

Queue replay in `_subscribe_raw`:

- Compute the missed frames first, then create the memory stream with buffer size `max(128, len(missed) + 128)`.
- Push all missed frames with `send_nowait`. Remove the `except anyio.WouldBlock: break` branch.
- The queue returned by `subscribe` and `replay_subscription` is a wake channel for live frames. Its docstring states that a full queue skips the enqueue and that the frame stays readable through `replay_after_checked` and `follow`.

Repository rules: no inline `#` comments, Google-style docstrings, PEP 585 and 604 types.

## Test Matrix

Add to `test_core_and_observability.py`.

| Test | Setup | Expected |
| --- | --- | --- |
| `test_sse_replay_buffer_sequence_cursor_reads` | capacity 4, append 6 frames | `first_seq == 3`, `last_seq == 6`, `read_after(4)` gives ids 5 and 6, `read_after(6) == []`, `read_after(1) is None`, `seq_of` of an evicted id is `None` |
| `test_sse_subscribe_replays_all_retained_frames` | capacity 1024, publish 499 frames, `subscribe(session, last_event_id=<first id>)` | Draining with `receive_nowait` gives 498 frames in order |
| `test_sse_replay_marks_gap_for_unknown_or_evicted_cursor` | capacity 4, publish 6; `replay_after` with an evicted id, with a retained id, and `replay_subscription` with an unknown id | `gap` true with 4 frames; `gap` false with the tail; `gap` true |
| `test_sse_replay_is_a_list` | any replay | `isinstance(replay, list)` and equality with a plain list of the same frames |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/core src/py/tests/unit/agent/test_core_and_observability.py
uv run --no-sync ruff format --check src/py/vertebra/agent/core/sse.py src/py/tests/unit/agent/test_core_and_observability.py
uv run --no-sync mypy src/py/vertebra/agent src/py/tests/unit/agent/test_core_and_observability.py
uv run --no-sync pytest src/py/tests/unit/agent/test_core_and_observability.py src/py/tests/unit/agent/test_a2a_lifecycle.py -q
```

Measurement, before and after:

```bash
uv run --no-sync python -c "
import anyio
from vertebra.agent.core.sse import SseFrame, SseStreamBroker
broker = SseStreamBroker(replay_capacity=1024)
for n in range(499):
    broker.publish('s', SseFrame(id=str(n), data=b'x'))
recv, _ = broker.subscribe('s', last_event_id='0')
count = 0
while True:
    try:
        recv.receive_nowait()
    except anyio.WouldBlock:
        break
    count += 1
print('replayed', count, 'of 498')
"
```

## Acceptance Criteria

- The measurement prints `replayed 128 of 498` before the change and `replayed 498 of 498` after it.
- Every row of the test matrix passes.
- `mypy src/py/vertebra/agent` passes with no edits to `controller.py` or `a2a/service.py`.
- `SseReplay` is exported from `vertebra.agent.core.sse` and `vertebra.agent.core`.

## Notes & Discoveries

- Measurement: the worksheet script prints `replayed 128 of 498` before the change and `replayed 498 of 498` after it.
- `SseReplayBuffer` drops its `_evicted` flag. `first_seq > 1` carries the same fact.
- `seq_of` scans newest first, so a duplicated event id resolves to its latest frame. The previous scan resolved it to the oldest.
- `mypy src/py/vertebra/agent` reports errors only in files other chapters are editing in the shared working tree: `a2a/service.py:170` (a `_store` method added to `A2ATaskStore` in `a2a/tasks.py` collides with the `CacheA2ATaskStore._store` attribute) and the untracked `a2a/wire.py`. `mypy src/py/vertebra/agent/core` passes.

[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 3.
[^chapter-spec]: [Chapter spec](../spec.md), sections 2.2 and 2.3.
