---
type: Task
id: native-hot-paths:ch03:t08
chapter_id: ch03-mcp-request-path
title: Move the cache task store to atomic awaited calls
description: Back CacheMCPTaskStore with AsyncCacheStore, CacheSlotIndex, and revision claims, and replace its 20 ms poll with local wake-ups and a backoff.
status: draft
state: completed
priority: high
verification_strategy: tdd
worksheet_format: compact
depends_on: ["native-hot-paths:ch03:t05", "native-hot-paths:ch03:t07"]
read_set:
  - src/py/vertebra/agent/mcp/tasks.py
  - src/py/vertebra/agent/mcp/_cache_index.py
  - src/py/vertebra/agent/mcp/service.py
  - src/py/vertebra/cache/_async.py
  - src/py/tests/unit/agent/test_mcp_tasks_wire.py
files:
  - src/py/vertebra/agent/mcp/tasks.py
  - src/py/vertebra/agent/mcp/service.py
tests:
  - src/py/tests/unit/agent/test_mcp_tasks_wire.py
estimated_loc: 240
plan_revision: 1
plan_commit: null
commit: 11dfa042
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Section 4 item 6
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch03-mcp-request-path/spec.md
    title: Sections 2.5 and 2.7
tags: [mcp, tasks, cache, atomicity]
---
# t08 — Move the cache task store to atomic awaited calls

## Objective & Scope Boundary

`CacheMCPTaskStore` reads, edits, and rewrites two JSON id lists on every store, blocks the event loop on cache I/O, scans all tasks to prune, and polls every 20 ms while waiting. [^research] After this task it awaits an `AsyncCacheStore`, indexes owners with `CacheSlotIndex`, commits transitions through revision claims, and wakes local waiters at once.

Out of scope: the in-memory store (t07) and the SSE broker's cache use (ch02, ch06).

## Bounded Read Manifest

- `tasks.py` — `CacheMCPTaskStore` and the base-class waiter code.
- `_cache_index.py` — `CacheSlotIndex`, `claim_revision`.
- `service.py` — `MCPCore.__init__` store wiring, `_ensure_owned_sync_cache`, `aclose`.

## Contracts & Edge Cases

Follow chapter spec sections 2.5 and 2.7. [^chapter-spec]

- Constructor: `CacheMCPTaskStore(store: AsyncCacheStore | None = None, *, cache_url: str = "memory://", key_prefix: str = "vtb:mcp:task:", config=None, queue_service=None, telemetry=None, stream_broker=None, _clock=None)`. `close()` becomes `async def aclose()`.
- Item key `item:{task_id}` holds `encode_json_bytes({"task": task, "created_at_ms": n})` with `ttl` equal to the remaining lifetime. Decode with `decode_json(raw, type=_StoredTask)` where `_StoredTask` is a private `msgspec.Struct(frozen=True, gc=False)`.
- Owner index: `CacheSlotIndex(store, f"owner:{sha256(owner or '__anonymous__').hexdigest()[:32]}", horizon_s=config.max_ttl_ms / 1000)`. `create` appends once. Transitions do not touch the index.
- `list_for_owner`: read index members newest first with `after` and `limit`, load each item, skip missing or expired ones, and encode the last `SlotPosition` as the cursor through the helpers in `agent/core/cursor.py`.
- Transition: load the current record; apply the state rule; claim `current.revision + 1` with `claim_revision` and follow its four lease steps (claim, reload and compare the revision, write within `CLAIM_WRITE_WINDOW_S`, confirm the write returned within `CLAIM_LEASE_S`); on any failed step reload and re-apply, at most three attempts, then raise `TaskStateError`.
- Remove the `all` list, `_prune_expired` scanning, `_load_id_list`, and `_save_id_list`. `prune_expired` returns 0; key TTL removes records.
- Remove the reads of `SyncCacheStore._state` and `_l1`. `atomic_transitions` is `False` when the cache URL scheme is an object store (`s3`, `gs`, `az`, `r2`, `oci`, `file`) and `True` otherwise.
- `_wait_for_change`: register the base-class waiter, then wait for it with `anyio.move_on_after(delay)`. `delay` starts at 0.02 s and doubles up to `poll_interval_ms / 1000`. A transition in this process calls `_wake_waiters`, so a local waiter returns without waiting for the delay.
- `service.py`: build the owned task store from an `AsyncCacheStore(self.config.cache_url, key_prefix="vtb:mcp:task:")` and close it in `aclose` with `await`. Keep `_ensure_owned_sync_cache` for the stream broker only.
- Rules: no inline `#` comments, JSON through `vertebra.utils.serializers`, no synchronous cache call in any `async def`.

## Test Matrix

Tests use `AsyncCacheStore("memory://")` shared by two store instances to model two workers.

| Test | Assertion |
| --- | --- |
| Two instances create tasks for one owner concurrently | `list_for_owner` on either returns both |
| One instance completes while the other cancels | Both calls return the same terminal record |
| Two instances submit different input responses concurrently | Both responses are present in `inputs_received` |
| `get` after TTL with injected clock | `TaskLookupError` |
| `list_for_owner` paging over 120 tasks | Each task once, newest first |
| `wait_for_result`, local `complete` | Returns within 10 ms |
| `wait_for_result`, `complete` on the other instance | Returns within `poll_interval_ms` plus 50 ms |
| `TasksBinding(store)` with a `memory://` URL | Accepted |
| `TasksBinding(store)` with a `file://` URL | `ValueError` |
| `MCPCore(config=MCPConfig(cache_url="memory://"))` task flow | Promoted tool completes; `aclose` leaves no open store |

## Verification

```bash
make lint-py
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_tasks_wire.py -q
```

## Acceptance Criteria

- A transition issues the four lease-step cache calls (get, add, get, set) and `create` at most five. Assert with a counting wrapper around the store.
- `tasks.py` contains no `SyncCacheStore` import and no `anyio.sleep(0.02)` fixed poll.
- Record before and after for `create` and for `complete` against `memory://` with 5000 existing tasks, timed over 2000 awaited calls.
- Record the count of timer wake-ups during a 1 s `wait_for_result` before and after.


## Notes & Discoveries

- A transition costs four cache calls (get, add, get, set), not three: the lease steps in `claim_revision` require the reload after the claim. `create` costs four (set, incr, touch, set). The counting test asserts both.
- `_commit` computes the claim lifetime from `created_at_iso` of the record it read, so no extra read precedes the claim.
- `list_for_owner` encodes the last `SlotPosition` as `encode_cursor((bucket << 32) | slot)`.
- `MCPCore` builds the owned store with `CacheMCPTaskStore(cache_url=..., key_prefix="vtb:mcp:task:")`, which owns its cache, and closes it with `await task_store.aclose()`.
- Timer wake-ups during a 1 s `wait_for_result` with the default 1000 ms poll interval, from the delay schedule: 50 before (fixed 20 ms), 6 after (20, 40, 80, 160, 320, 640 ms).
- Measurement against `memory://` with 5000 existing tasks (load average 5–28 during the run): `create` 13531 µs before, 8.4 µs after; `list_for_owner` 12339 µs before, 40.7 µs after; `complete` 292 µs before, 11.6 µs after.
- Verified: `test_mcp_tasks_wire.py` passes (21 tests); ruff, mypy, pyright clean.

[^research]: [Review brief](../../../../../research/native-hot-paths_20261128.md), section 4 item 6.
[^chapter-spec]: [Chapter spec](../spec.md), sections 2.5 and 2.7.
