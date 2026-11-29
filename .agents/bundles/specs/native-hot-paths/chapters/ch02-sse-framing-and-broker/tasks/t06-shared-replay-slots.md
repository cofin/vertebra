---
type: Task
id: native-hot-paths:ch02:t06
chapter_id: ch02-sse-framing-and-broker
title: Per-frame shared replay slots
description: Replace the cache broker's whole-list rewrite with one atomically claimed cache slot per frame and resolve resume cursors from the shared log.
status: draft
state: completed
priority: high
verification_strategy: unit
worksheet_format: full
depends_on: ["native-hot-paths:ch02:t05"]
read_set:
  - src/py/vertebra/agent/core/sse.py
  - src/py/vertebra/cache/_sync.py
  - src/py/vertebra/utils/serializers/_msgpack.py
  - src/py/tests/unit/agent/test_core_and_observability.py
  - src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py
  - src/py/tests/unit/agent/test_a2a_protocol.py
files:
  - src/py/vertebra/agent/core/sse.py
tests:
  - src/py/tests/unit/agent/test_core_and_observability.py
estimated_loc: 420
plan_revision: 1
plan_commit: null
commit: c1bf5e7c
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Review brief section 3, finding on CacheSseStreamBroker.publish
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch02-sse-framing-and-broker/spec.md
    title: Chapter spec sections 2.4 and 2.5
  - id: cache-store
    resource: src/py/vertebra/cache/_sync.py::SyncCacheStore
    title: Store methods get, set, add, delete, delete_many, has
tags: [sse, replay, cache, performance]
---
# Per-frame shared replay slots

## Objective & Scope Boundary

Publishing to `CacheSseStreamBroker` costs four small store calls whatever the replay length, and two workers appending at once both keep their frames. Covers the list rewrite and the non-atomic read-modify-write in finding F6. [^research]

In scope: `CacheSseStreamBroker` storage layout, `publish`, `replay_after_checked`, `replay_after`, `replay_subscription`, resume for `follow` and `open_stream`, `broadcast`, `close_session`. All store calls stay on the calling thread in this task. Out of scope: the writer thread (t07) and any change to `SyncCacheStore`.

## Bounded Read Manifest

- `src/py/vertebra/agent/core/sse.py` — `CacheSseStreamBroker`, `_StoredFrame`, `_Follower.prefix_loader`.
- `src/py/vertebra/cache/_sync.py` — `SyncCacheStore.get`, `set`, `add`, `delete`, `delete_many`, `has`, `_MemoryState.add`, `_add_l2`. `add` is atomic for `memory`, `shm`, `redis`, and `valkey`. [^cache-store]
- `src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py` — `test_mcp_distributed_cache_stores_cross_worker_and_aclose`.
- `src/py/tests/unit/agent/test_a2a_protocol.py` — the cross-worker test that builds two `CacheSseStreamBroker(shared_sync)`.

## Symbol & Signature Contracts

```python
class CacheSseStreamBroker(SseStreamBroker):
    def __init__(
        self,
        store: SyncCacheStore | None = None,
        *,
        cache_url: str = "memory://",
        key_prefix: str = "vtb:sse:",
        replay_capacity: int = 1024,
        ttl_seconds: float | None = 3600.0,
        store_capacity: int | None = None,
    ) -> None: ...
    def publish(self, session_id: str, frame: SseFrame) -> bool: ...
    def replay_after_checked(self, session_id: str, last_event_id: str) -> list[SseFrame] | None: ...
    def broadcast(self, frame: SseFrame, session_ids: Sequence[str] | None = None) -> int: ...
    def close_session(self, session_id: str) -> None: ...
    def close(self) -> None: ...
```

- `store_capacity` applies only when the broker creates its own store. The default is `max(2048, replay_capacity * 16)`.
- Keys and the `_StoredFrame` record are defined in chapter spec section 2.4. [^chapter-spec] The `replay:{session_id}` and `sessions` keys are no longer written or read.
- The broker holds `_origin = secrets.token_hex(4)` and `_origin_seq`, a counter incremented under the base lock for every `publish`.

Private helpers, all synchronous:

```python
def _read_head(self, session_id: str) -> tuple[str, int] | None: ...
def _open_head(self, session_id: str) -> tuple[str, int]: ...
def _append_shared(self, session_id: str, frame: SseFrame, origin_seq: int) -> None: ...
def _read_shared_after(self, session_id: str, last_event_id: str) -> list[_StoredFrame] | None: ...
def _delete_shared(self, session_id: str) -> None: ...
```

Append algorithm in `_append_shared`:

1. `_open_head`: `get` the head key. When it is missing, create `epoch = secrets.token_hex(4)` and `add` the head as `"{epoch}:0"`. When that `add` loses, `get` again.
2. `seq = head_seq + 1`. Encode the record with `encode_msgpack_bytes`.
3. Up to 64 times: `add(slot(seq), record, ttl=ttl_seconds)`. On success, stop. On failure, call `has(slot(seq))`. A present slot means another worker claimed it, so `seq += 1` and retry.
4. A failed `add` on an absent slot means the store refused the value. `add` the tombstone `b"\x00"` in that slot, log one warning per session, and stop.
5. `set` the head to `"{epoch}:{seq}"` with `ttl=ttl_seconds`.
6. When `seq > replay_capacity`, `delete(slot(seq - replay_capacity))`.
7. Exhausting the 64 probes logs an error and skips the shared append for that frame. Local fan-out still happens.

`publish` calls `_append_shared` and then the base `publish`. Steady-state cost is `get`, `add`, `set`, `delete`.

Read algorithm in `_read_shared_after`:

1. `_read_head`. A missing head returns `[]` for an empty cursor and `None` otherwise.
2. Probe forward from the head with `get(slot(top + 1))` until a miss. Writers may store heads out of order, so the head is a lower bound.
3. `floor = max(0, top - replay_capacity)`.
4. Empty cursor: return `None` when `floor > 0`. Otherwise read slots `1..top`.
5. Non-empty cursor: use the per-session hint `(event_id, epoch, seq)` when it matches. Otherwise read slots from `top` down to `floor + 1` until a record's `id` equals the cursor. No match returns `None`.
6. Any missing slot or tombstone inside the range returns `None`.
7. Store the hint for the last returned record that has an id. Hints live in a dict guarded by the base lock and are dropped in `close_session`.

A resume that is `k` frames behind costs `k + 3` `get` calls. An idle poll with a matching hint costs two.

Public methods:

- `replay_after_checked` returns the decoded shared frames, with `data` as `bytes`. When the head is missing it returns the base class result, so frames published before any shared write stay readable.
- `replay_after` and the replay half of `replay_subscription` return `SseReplay(frames, gap=False)`, or `SseReplay(<all readable frames>, gap=True)` when the checked read is `None`.
- `_subscribe_raw` no longer replaces `self._buffers[session_id]` with cache contents.
- `follow` and `open_stream` with a cursor that is not `None`: under the base lock, set `cursor = buffer.last_seq` and capture `mark = self._origin_seq`. Set `prefix_loader` to a closure that calls `_read_shared_after` and drops records with `origin == self._origin and origin_seq > mark`. Those frames arrive through the local log.
- The follower runs `prefix_loader` on its first `__anext__`, yields the prefix, then follows the local log. A `None` prefix is a gap: `follow` raises, `open_stream` emits the resync frame and then every readable shared frame.
- `broadcast(frame, None)` targets the sessions in this worker's `_buffers`. The shared session list is gone.
- `close_session` calls the base method, then `_delete_shared`: one `delete_many` with the head key and the slots `floor + 1..top`.
- `ttl_seconds` and `close` keep their meaning.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| Two brokers append to one session at once | Both frames get distinct slots; replay returns both |
| Head regresses after out-of-order `set` | Readers and writers probe forward and find the true top |
| Head expired or evicted by the store | Next append starts a new epoch; old cursors return `None` |
| Slot expired at the low end | Cursor before it returns `None` |
| Record over the SHM value limit | Tombstone; a read across it returns `None` |
| `ttl_seconds=None` | Slots never expire; eviction and `close_session` delete them |
| Frame with empty id | Stored and replayed; never usable as a cursor |
| Store raises on a call | The exception propagates from `publish`, as today |

Repository rules: no inline `#` comments, Google-style docstrings, PEP 585 and 604 types, MessagePack through `vertebra.utils.serializers`, `msgspec.Struct(frozen=True, gc=False)` for `_StoredFrame`.

## Public-Seam Test Blueprint

Add to `test_core_and_observability.py`. Use `SyncCacheStore("memory://", capacity=65536)` shared by two brokers unless stated.

| Test | Steps | Expected |
| --- | --- | --- |
| `test_cache_sse_publish_uses_constant_store_calls` | Wrap the store in a counting double; publish 2000 frames with capacity 1024 | At most 4 store calls per publish after the first; no value written is longer than one record |
| `test_cache_sse_two_workers_keep_every_frame` | Brokers A and B alternate 50 publishes each; then 4 threads per broker publish 200 each | `replay_after_checked(session, "")` on a third broker returns every frame; per-broker order is preserved |
| `test_cache_sse_resume_across_workers_is_complete` | A publishes 499; B calls `follow(session, first_id)` and `open_stream(session, last_event_id=first_id)` | 498 frames each |
| `test_cache_sse_gap_when_cursor_evicted_or_unknown` | Capacity 4, publish 10; unknown id; evicted id; `""` | `replay_after_checked` is `None`; `follow` raises `SseReplayGapError`; `replay_after(...).gap` is true |
| `test_cache_sse_tombstone_signals_gap` | Store double whose `add` returns false for values over 64 bytes; publish small, large, small | A read from the first id returns `None`; a read from the third id returns `[]` |
| `test_cache_sse_new_epoch_after_head_loss` | Publish 3, delete the head key through the store, publish 2 | A cursor from the first batch returns `None`; `""` returns the 2 new frames |
| `test_cache_sse_follow_merges_shared_prefix_and_local_frames` | B follows with a cursor, A publishes 2 before B's first read, B publishes 2 | B yields A's frames and its own, each once |
| `test_cache_sse_close_session_removes_shared_slots` | Publish 5, `close_session`, inspect the store through `get` | Head and slots absent |
| `test_cache_sse_broadcast_targets_local_sessions` | A publishes to `s1`; B `broadcast(frame)` | Returns 0 and writes nothing for `s1` |

`test_mcp_distributed_cache_stores_cross_worker_and_aclose` and the A2A cross-worker test pass unchanged.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/core/sse.py src/py/tests/unit/agent/test_core_and_observability.py
uv run --no-sync ruff format --check src/py/vertebra/agent/core/sse.py src/py/tests/unit/agent/test_core_and_observability.py
uv run --no-sync mypy src/py/vertebra/agent src/py/tests/unit/agent/test_core_and_observability.py
uv run --no-sync pytest src/py/tests/unit/agent/test_core_and_observability.py src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py src/py/tests/unit/agent/test_a2a_protocol.py -q
```

Measurement, before and after:

```bash
uv run --no-sync python -c "
import timeit
from vertebra.agent.core.sse import CacheSseStreamBroker, SseFrame
from vertebra.cache import SyncCacheStore
for capacity in (10, 1024):
    broker = CacheSseStreamBroker(SyncCacheStore('memory://', capacity=65536), replay_capacity=capacity)
    frame = SseFrame(id='e', data=b'{\"jsonrpc\":\"2.0\",\"method\":\"notifications/progress\"}')
    for _ in range(capacity):
        broker.publish('s', frame)
    print(capacity, round(min(timeit.repeat(lambda: broker.publish('s', frame), number=2000, repeat=5)) / 2000 * 1e6, 1), 'us/publish')
"
```

## Acceptance Criteria

- Publish time at replay capacity 1024 is within 1.5 times the time at capacity 10. The brief's baseline is 114 µs and 684 µs.
- Publish time at capacity 1024 is at least 10 times lower than the value measured before the change.
- Every blueprint test passes, and the MCP and A2A cross-worker tests pass unchanged.
- `sse.py` has no `_load_frames`, `_save_frames`, `_load_sessions`, `_save_sessions`, or `_register_session`.

## Notes & Discoveries

- `SyncCacheStore("memory://")` keeps its own LRU state per instance, with 2048 entries by default. One slot per frame uses that budget. `MCPCore` and `A2AService` pass the store they also use for task records, so `planner-notes.md` asks ch03 and ch04 to give the broker its own store.
- `shm` stores cap a value at 856 bytes. The list layout dropped the whole replay once the list passed that size. The slot layout keeps every frame under the cap and marks larger ones with a tombstone.
- Object-store schemes implement `add` as a read followed by a write. Two workers can claim one slot there. ch06 replaces this layout with a capped append in the cache driver.
- No production call passes `session_ids=None` to `broadcast`. Both MCP call sites pass explicit lists.
- Implemented. All nine blueprint tests pass, and so do `test_mcp_distributed_cache_stores_cross_worker_and_aclose` and the A2A cross-worker test, unchanged.
- `CacheSseStreamBroker.publish` appends locally and fans out before it writes the shared slot. Each frame sits in `_pending[session_id]` keyed by `origin_seq` from the local append until its slot is stored, in both inline and write-behind modes. Reads merge pending frames, so a reader never misses this broker's own frame between the local append and the shared write. `origin_seq` and the local append share one critical section, so `mark` splits a follower's frames exactly between the prefix and the local log.
- The private read helper is `_read_shared(session_id, last_event_id) -> tuple[bool, list[_StoredFrame] | None]`, where the flag reports whether a head exists. `replay_after_checked` returns the base result when it is false. `_read_window` returns every readable record for gap replays.
- A gap with an empty cursor stays a gap even when pending frames exist; pending frames are consulted only for a non-empty cursor.
- Measurement (release `_vertebra`, macOS arm64 M1 Max, CPython 3.12.13, 2026-11-29, load average 1.9 to 2.5, no other work running; `CacheSseStreamBroker(cache_url="memory://")` filled to capacity, then 2,000 publishes at capacity 10 and 300 at 1024, five fresh brokers, best): before (`dd43135e` worktree) 8.9 µs at capacity 10 and 542.0 µs at 1024; after 5.0 µs and 5.1 µs. Capacity 1024 is 106 times faster, and the 1024 to 10 ratio is 1.02.
- Security review of a0ec13b2: a stale or unknown `Last-Event-ID` made `_scan_for` walk from `top` to `floor` with one blocking `get` per slot, up to `replay_capacity` round trips per request. Cursor resolution is now bounded:
  - A stored record with an id also writes `i:{session_id}:{epoch}:{event_id}` holding its sequence, with the slot's TTL. `close_session` deletes these keys, and with `ttl_seconds=None` the eviction step reads the evicted slot and deletes its index key.
  - `_locate` tries the in-memory hint, then the index key (one `get`). Only an index miss scans, and the scan reads at most `_SCAN_LIMIT = 64` of the newest slots in one `get_many`. A cursor not found there is a gap.
  - `_find_top` probes forward at most `_SLOT_PROBES` slots. Slot ranges are read with `get_many` in batches of `_FETCH_BATCH = 128`.
  - An unknown cursor at capacity 1024 now costs at most 4 store calls: head, forward probe, index, and one batched scan. `test_cache_sse_cursor_resolution_costs_bounded_store_calls` covers four cases: unknown, index miss beyond the scan, an indexed deep cursor, and an index miss near the top.
- Steady-state publish is 5 store calls (`get`, `add`, index `set`, head `set`, `delete`); with `ttl_seconds=None` it is 6. The figures above include all five.
- `SyncCacheStore.get_many` on a Valkey or Redis store without L1 sends all its `GET`s in one `execute_pipeline` round trip. `test_get_many_pipelines_gets_on_resp_store` checks the wire result against the in-repo RESP fake server. It cannot observe that the `GET`s share one round trip.

[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 3.
[^chapter-spec]: [Chapter spec](../spec.md), sections 2.4 and 2.5.
[^cache-store]: `src/py/vertebra/cache/_sync.py::SyncCacheStore` — `add` maps to `SET NX` on Redis and Valkey and to a locked insert in memory.
