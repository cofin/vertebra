---
type: Task
id: native-hot-paths:ch02:t05
chapter_id: ch02-sse-framing-and-broker
title: Worker-unique event ids
description: Add an event id sequence whose ids never collide across workers or restarts that share one replay cache.
status: draft
state: completed
priority: medium
verification_strategy: unit
worksheet_format: full
depends_on: ["native-hot-paths:ch02:t04"]
read_set:
  - src/py/vertebra/agent/core/sse.py
  - src/py/vertebra/agent/mcp/service.py
  - src/py/vertebra/agent/a2a/tasks.py
  - src/py/vertebra/agent/controller.py
files:
  - src/py/vertebra/agent/core/sse.py
  - src/py/vertebra/agent/core/__init__.py
tests:
  - src/py/tests/unit/agent/test_core_and_observability.py
estimated_loc: 90
plan_revision: 1
plan_commit: null
commit: a0ec13b2
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Review brief section 3, finding on per-process event counters
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch02-sse-framing-and-broker/spec.md
    title: Chapter spec section 2.2
tags: [sse, replay, event-ids]
---
# Worker-unique event ids

## Objective & Scope Boundary

Two workers, or one worker before and after a restart, can no longer write the same event id into a shared replay log. Covers finding F5, which the brief marks SUSPECTED. [^research] The collision follows from the code: both counters start at `1` in every process and the replay lookup matches ids by equality.

In scope: `SseEventIdSequence` in `sse.py` and its export. Out of scope: replacing the counters in `mcp/service.py` and `a2a/tasks.py`, which ch03 and ch04 own. `planner-notes.md` lists those edits.

## Bounded Read Manifest

- `src/py/vertebra/agent/mcp/service.py` — `MCPCore._next_event_id` and `_make_sse_frame`.
- `src/py/vertebra/agent/a2a/tasks.py` — `A2ATaskStore.next_event_id`.
- `src/py/vertebra/agent/controller.py` — `_stream_turn`, which numbers frames per turn and parses them with `int`. Those ids are scoped to one turn and one producer and stay as they are.

## Symbol & Signature Contracts

```python
class SseEventIdSequence:
    """Allocate event ids that stay unique across workers and restarts."""

    __slots__ = ("_count", "_lock", "_stem")

    def __init__(self, prefix: str) -> None: ...
    def next(self) -> str: ...
```

- `__init__` builds `_stem = f"{prefix}-{secrets.token_hex(4)}-"` once. The token is per instance, so a restarted worker gets a new one.
- `next` increments `_count` under a `threading.Lock` and returns `_stem + str(count)`. Counts start at `1`.
- The id contains no CR, LF, or NUL. `__init__` raises `ValueError` when `prefix` is empty or contains one of those characters.
- Export `SseEventIdSequence` from `sse.py` and `agent/core/__init__.py`. [^chapter-spec]

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| Two instances with the same prefix | Disjoint id sets |
| 8 threads × 10,000 calls on one instance | 80,000 distinct ids, on GIL and free-threaded builds |
| Invalid prefix | `ValueError` at construction |
| Replay lookup | Ids are opaque; `SseReplayBuffer.seq_of` compares by equality only |

Repository rules: no inline `#` comments, Google-style docstring on the class and both methods, PEP 585 and 604 types.

## Public-Seam Test Blueprint

Add to `test_core_and_observability.py`.

| Test | Steps | Expected |
| --- | --- | --- |
| `test_sse_event_ids_from_two_sequences_never_collide` | Two `SseEventIdSequence("mcp-evt")`, 1000 ids each | 2000 distinct ids, each starting with `mcp-evt-` |
| `test_sse_event_ids_are_unique_under_threads` | 8 threads × 10,000 `next()` | 80,000 distinct ids |
| `test_sse_event_id_sequence_rejects_invalid_prefix` | `""`, `"a\nb"` | `ValueError` |
| `test_sse_shared_replay_resolves_ids_from_two_workers` | Two `CacheSseStreamBroker` on one `SyncCacheStore("memory://")`, each with its own sequence, interleave 3 publishes each to one session; `replay_after_checked` with the second published id | The four later frames in publish order |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/core src/py/tests/unit/agent/test_core_and_observability.py
uv run --no-sync ruff format --check src/py/vertebra/agent/core/sse.py src/py/tests/unit/agent/test_core_and_observability.py
uv run --no-sync mypy src/py/vertebra/agent src/py/tests/unit/agent/test_core_and_observability.py
uv run --no-sync pytest src/py/tests/unit/agent/test_core_and_observability.py -q -k "sse"
```

Measurement:

```bash
uv run --no-sync python -c "
import timeit
from vertebra.agent.core.sse import SseEventIdSequence
seq = SseEventIdSequence('mcp-evt')
print(round(min(timeit.repeat(seq.next, number=200000, repeat=5)) / 200000 * 1e9), 'ns/id')
"
```

## Acceptance Criteria

- Every blueprint test passes.
- `next()` costs under 400 ns on the debug build. The counter it replaces costs about 120 ns for the increment and f-string.
- `planner-notes.md` call-site entries for ch03 and ch04 match the shipped class name and method name.

## Notes & Discoveries

- `A2ATaskStore.next_event_id` returns `evt-{n}` from a per-store counter under a lock. It has the same cross-worker collision as the MCP counter when the cache-backed task store is shared.
- The finding is closed for MCP and A2A only when ch03 and ch04 adopt the class.
- Implemented as specified. `SseEventIdSequence` is exported from `sse.py` and `agent/core/__init__.py`, and the four blueprint tests pass; the invalid-prefix test is parametrized over empty, LF, CR, and NUL.
- Measurement (load average 5.6, debug build): 215 ns per `next()`, against 111 ns for an increment plus f-string counter.
- The class and method names match the `planner-notes.md` call-site entries for ch03 and ch04.

[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 3.
[^chapter-spec]: [Chapter spec](../spec.md), section 2.2.
