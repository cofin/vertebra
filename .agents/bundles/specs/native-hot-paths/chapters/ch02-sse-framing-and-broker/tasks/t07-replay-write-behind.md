---
type: Task
id: native-hot-paths:ch02:t07
chapter_id: ch02-sse-framing-and-broker
title: Replay write-behind for I/O stores
description: Move shared replay writes and resume reads off the event loop for cache stores that do network or object I/O, and sync the knowledge chapters.
status: draft
state: completed
priority: high
verification_strategy: unit
worksheet_format: full
depends_on: ["native-hot-paths:ch02:t06"]
read_set:
  - src/py/vertebra/agent/core/sse.py
  - src/py/vertebra/cache/_sync.py
  - src/py/vertebra/cache/_async.py
  - src/py/tests/unit/agent/test_core_and_observability.py
  - src/py/tests/unit/framework/test_cache_store.py
  - .agents/bundles/knowledge/domains/agent/mcp-limitations.md
  - .agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
files:
  - src/py/vertebra/agent/core/sse.py
  - src/py/vertebra/cache/_sync.py
  - .agents/bundles/knowledge/domains/agent/mcp-limitations.md
  - .agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
tests:
  - src/py/tests/unit/agent/test_core_and_observability.py
  - src/py/tests/unit/framework/test_cache_store.py
estimated_loc: 380
plan_revision: 1
plan_commit: null
commit: c1bf5e7c
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Review brief section 3, finding on synchronous cache I/O on the event loop
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch02-sse-framing-and-broker/spec.md
    title: Chapter spec sections 2.2, 2.4, and 3
  - id: cache-store
    resource: src/py/vertebra/cache/_sync.py::_BaseCacheStore
    title: Cache store base class holding the backend scheme
tags: [sse, replay, cache, event-loop, concurrency]
---
# Replay write-behind for I/O stores

## Objective & Scope Boundary

`CacheSseStreamBroker.publish` returns without waiting on Redis, Valkey, or object storage, and a resuming follower reads the shared log from a worker thread. Covers the event-loop blocking half of finding F6. [^research]

In scope: the writer thread, the pending-frame merge, offloaded resume reads, `flush`, `close`, the `scheme` property on the cache store, and the two knowledge chapters. Out of scope: an async variant of `replay_after_checked`. That method stays synchronous and does a bounded number of `get` calls; ch04 moves its poller to `follow`.

## Bounded Read Manifest

- `src/py/vertebra/agent/core/sse.py` — `CacheSseStreamBroker` after t06, `_Follower`, `SseSubscription.__anext__`.
- `src/py/vertebra/cache/_sync.py` — `_BaseCacheStore._init_common`, `_scheme`, the scheme sets at the top of the module. [^cache-store]
- `src/py/vertebra/cache/_async.py` — `AsyncCacheStore`, which inherits the base class and gains the same property.
- `src/py/tests/unit/framework/test_cache_store.py` — fixture style for store tests.

## Symbol & Signature Contracts

Cache store, on `_BaseCacheStore`:

```python
@property
def scheme(self) -> str:
    """Return the URL scheme of the backing tier, such as ``memory`` or ``redis``."""
```

It returns `self._scheme`. `SyncCacheStore` and `AsyncCacheStore` both expose it.

Broker:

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
        max_pending_writes: int = 4096,
    ) -> None: ...
    def flush(self, timeout: float = 5.0) -> bool: ...
    def close(self) -> None: ...
```

- `_write_behind = self._store.scheme not in {"memory", "shm"}`, fixed at construction.
- With `_write_behind` false, behavior is exactly t06 and no thread is ever started. `flush` returns `True`.

Write path with `_write_behind` true:

- `publish`, under the base lock: take `origin_seq`, append `(origin_seq, frame)` to `_pending[session_id]`, and put an append operation on a `queue.SimpleQueue`. Then run the base `publish`. No store call happens on the calling thread.
- The writer is one daemon thread named `vtb-sse-replay-writer`. It starts on the first queued operation. The broker records `os.getpid()` and starts a new thread and queue when the pid differs, so a forked worker never waits on a parent's thread.
- The writer runs `_append_shared` for each operation in queue order, then removes that entry from `_pending` under the lock.
- When the total queued count reaches `max_pending_writes`, `publish` does not queue the frame. It adds the session to `_torn` and logs one warning per session.
- A store exception in the writer is logged once per burst, and the session is added to `_torn`.
- Before the next append for a session in `_torn`, the writer claims one tombstone slot and removes the session from `_torn`. Readers that cross the tombstone get the gap signal.
- `close_session` queues a close operation, so `_delete_shared` runs after that session's pending appends. It clears `_pending[session_id]` when it runs.

Read path with `_write_behind` true:

- `replay_after_checked`: copy `_pending[session_id]` under the lock, then call `_read_shared_after`. Return the shared frames followed by the pending frames whose `origin_seq` is not among the shared records from this broker.
- When the shared read returns `None` and the cursor is the id of a pending frame, return the pending frames after it.
- The `prefix_loader` from t06 applies the same merge, limited to pending frames with `origin_seq <= mark`.
- `_Follower` gains `prefix_blocking: bool`. When true, the first `__anext__` runs the loader with `await asyncio.to_thread(loader)`.

Lifecycle:

- `flush(timeout)` blocks until the queue is empty and the writer is idle, or the timeout passes. It returns whether the queue drained.
- `close()` calls `flush`, stops the writer with a sentinel, joins it for up to the same timeout, then closes an owned store.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| Publish then immediate `replay_after_checked` on the same broker | Returns the frame from `_pending` |
| Publish on worker A, resume on worker B before A's writer runs | B does not see the frame yet; it arrives on B's next resume or poll |
| Store down | `publish` still fans out locally; warning logged; tombstone on recovery |
| Queue at `max_pending_writes` | Frame fans out locally; shared log gets a tombstone |
| `close()` with queued frames | Frames are written before the store closes, within the timeout |
| Fork after first publish | Child starts its own writer |
| Free-threaded build | `_pending`, `_torn`, and the queue count change only under the base lock |

Repository rules: no inline `#` comments, Google-style docstrings, PEP 585 and 604 types, no `fallback` or `legacy` in names.

## Public-Seam Test Blueprint

`test_cache_store.py`:

| Test | Expected |
| --- | --- |
| `test_cache_store_exposes_scheme` | `SyncCacheStore("memory://").scheme == "memory"`; an `AsyncCacheStore` reports the same; a `file://` store under `tmp_path` reports `"file"` |

`test_core_and_observability.py`, using a `SyncCacheStore` subclass over `memory://` whose `scheme` returns `"redis"` and whose calls sleep 2 ms and record `threading.get_ident()`:

| Test | Steps | Expected |
| --- | --- | --- |
| `test_cache_sse_publish_does_not_call_slow_store_on_caller_thread` | Publish 20 frames from the test loop | No store call recorded on the loop thread; total publish time under 20 ms |
| `test_cache_sse_flush_persists_queued_frames_in_order` | Publish 50, `flush()`, read through a second broker | 50 frames in publish order |
| `test_cache_sse_replay_reads_own_pending_frames` | Block the store with an event, publish 3, call `replay_after_checked` with the first id | The 2 later frames, before any slot is written |
| `test_cache_sse_follow_resume_runs_shared_read_off_loop` | `follow(session, cursor)` on a broker over the slow store | Store `get` calls recorded only on non-loop threads; frames complete and unique |
| `test_cache_sse_pending_limit_marks_gap` | `max_pending_writes=4`, block the store, publish 10, release, `flush()` | Local follower got 10 frames; a second broker's read from the first id returns `None` |
| `test_cache_sse_writer_recovers_after_store_error` | Store raises for 3 calls, then works | Later frames persist; a read across the failure returns `None`; a read from a later id succeeds |
| `test_cache_sse_close_drains_and_stops_writer` | Publish 10, `close()` | Frames present in the store; no thread named `vtb-sse-replay-writer` alive |
| `test_cache_sse_memory_store_writes_inline` | Plain `memory://` store | No writer thread; `flush()` is `True` |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/core/sse.py src/py/vertebra/cache/_sync.py src/py/tests/unit/agent/test_core_and_observability.py src/py/tests/unit/framework/test_cache_store.py
uv run --no-sync ruff format --check src/py/vertebra/agent/core/sse.py src/py/vertebra/cache/_sync.py src/py/tests/unit/agent/test_core_and_observability.py
uv run --no-sync mypy src/py/vertebra/agent src/py/vertebra/cache src/py/tests/unit/agent/test_core_and_observability.py src/py/tests/unit/framework/test_cache_store.py
uv run --no-sync pytest src/py/tests/unit/agent/test_core_and_observability.py src/py/tests/unit/framework/test_cache_store.py src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py src/py/tests/unit/agent/test_a2a_protocol.py -q
```

Measurement, before and after, with the slow-store double from the tests saved as a short script:

```bash
uv run --no-sync python -c "
import time
from vertebra.agent.core.sse import CacheSseStreamBroker, SseFrame
from vertebra.cache import SyncCacheStore
class SlowStore(SyncCacheStore):
    __slots__ = ()
    scheme = property(lambda self: 'redis')
    def get(self, key):
        time.sleep(0.002); return super().get(key)
    def set(self, key, value, *, ttl=None):
        time.sleep(0.002); super().set(key, value, ttl=ttl)
    def add(self, key, value, *, ttl=None):
        time.sleep(0.002); return super().add(key, value, ttl=ttl)
    def delete(self, key):
        time.sleep(0.002); return super().delete(key)
broker = CacheSseStreamBroker(SlowStore('memory://', capacity=65536))
frame = SseFrame(id='e', data=b'{}')
start = time.perf_counter()
for _ in range(50):
    broker.publish('s', frame)
print(round((time.perf_counter() - start) / 50 * 1e6), 'us/publish on the caller thread')
broker.close()
"
```

Before this task the script needs the `scheme` line removed.

## Acceptance Criteria

- The measurement shows at least 6,000 µs per publish before the change and under 200 µs after it.
- Every blueprint test passes, and the MCP and A2A cross-worker tests pass unchanged.
- No store method is called from `publish`, `follow`, or `open_stream` on the calling thread when `scheme` is outside `memory` and `shm`.
- `mcp-limitations.md` states the slot layout, the gap signal, and that live fan-out is local to a worker. `mcp-and-a2a-protocol-harness.md` updates the `mcp-sse` source title. Both keep their `verified` lists and gain one entry for this commit.

## Notes & Discoveries

- `SyncCacheStore` has no public way to tell an in-process tier from a network tier. The `scheme` property is the smallest addition that answers it.
- The cross-worker tests in `test_mcp_skills_and_ui_extensions.py` and `test_a2a_protocol.py` share one `memory://` store and read right after a publish. They rely on inline writes for in-process stores.
- `replay_after_checked` on an I/O store still does its `get` calls on the caller's thread. `A2AService._follow_frames` calls it every 50 ms until ch04 replaces the poll with `follow`.
- Implemented. All eight broker tests and the parametrized `test_cache_store_exposes_scheme` pass. The scheme test covers `memory`, `shm`, `file`, and `memory` with an `shm` L1, for both store classes.
- `_torn` maps a session to the `origin_seq` of its first lost frame. The writer writes the tombstone before the first later frame, or when its queue goes empty, so a queue overflow while earlier frames are still queued marks the slot after them and not before.
- A store error inside `_persist` marks the session in both modes; an inline `publish` still raises it.
- A close operation leaves `_pending` alone: each append operation removes its own entry, so the close never hides a frame published after it.
- `close` takes an optional `timeout: float = 5.0`.
- The two knowledge chapters are updated. Their `verified` lists gain the entry for this work when the coordinator commits it, because this worker does not commit.
- Measurement (release `_vertebra`, macOS arm64 M1 Max, CPython 3.12.13, 2026-11-29, load average 1.9 to 2.5, no other work running; `CacheSseStreamBroker` over `SyncCacheStore("file://<tmpdir>")` with `replay_capacity=1024`, 1,024 frames published first, then the caller time of 20 publishes before and 1,000 after, three fresh stores): before (`dd43135e` worktree) 1,662 to 1,704 µs per publish on the caller thread; after 2.3 to 4.6 µs. After is under the 200 µs bound. The 6,000 µs before figure in the acceptance criteria does not reproduce on a quiet host with a local `file://` store; the before cost scales with the store's per-call latency, so a network store sits well above it.
- `SseStreamBroker.areplay_after_checked` and `areplay_after` are async forms of the sync reads. `CacheSseStreamBroker` runs them through `asyncio.to_thread` when the store is not `memory` or `shm`. Follower and byte-stream resume already load their prefix with `asyncio.to_thread` for those stores. `test_cache_sse_async_replay_reads_network_store_off_loop` checks that no store call lands on the loop thread.
- The sync `replay_after_checked`, `replay_after`, and `replay_subscription` keep their signatures (contract C8), so a caller on an event loop still blocks for their bounded store calls. Moving the A2A shared-broker poll (`A2AService._poll_updates`, `stream_resubscribe`) and `AgentController.get_turn_stream` to the async forms is a ch04 edit.

[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 3.
[^chapter-spec]: [Chapter spec](../spec.md), sections 2.2, 2.4, and 3.
[^cache-store]: `src/py/vertebra/cache/_sync.py::_BaseCacheStore` — `_scheme` is set in `_init_common` from the store URL.
