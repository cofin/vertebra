---
type: Task
id: "native-hot-paths:ch04:t07"
chapter_id: ch04-a2a-request-path
title: Digest, task listing, and 0.3 store costs
description: Compute the idempotency digest with one sorted encode, list tasks from the store index, accept a decoded 0.3 body, and bound and offload the cache task store.
status: draft
state: completed
priority: high
verification_strategy: service-public-api-tests-plus-timing
worksheet_format: compact
depends_on: ["native-hot-paths:ch04:t01", "native-hot-paths:ch04:t02", "native-hot-paths:ch04:t06"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch04-a2a-request-path/spec.md
  - src/py/vertebra/agent/a2a/service.py
  - src/py/vertebra/agent/a2a/tasks.py
  - src/py/vertebra/cache/_sync.py
  - src/py/tests/unit/agent/test_a2a_lifecycle.py
  - src/py/tests/unit/agent/test_a2a_protocol.py
files:
  - src/py/vertebra/agent/a2a/service.py
tests:
  - src/py/tests/unit/agent/test_a2a_lifecycle.py
  - src/py/tests/unit/agent/test_a2a_protocol.py
estimated_loc: 210
plan_revision: 1
plan_commit: null
commit: 60b84ac5
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch04-a2a-request-path/spec.md
    title: Chapter spec sections 2.2 and 2.3
tags: [a2a, task-store, idempotency, performance]
---
# Digest, task listing, and 0.3 store costs

## Objective & Scope Boundary

Finish the per-request costs left in `agent/a2a/service.py`. [^chapter-spec] Covers brief items 9, 10, and the service half of item 12. Edit `_begin_message`, `list_tasks` and its helpers, `handle_payload`, `CacheA2ATaskStore`, and the store call sites in async methods. Do not edit `routes.py`; t09 calls the new entry point.

## Bounded Read Manifest

In `service.py` read `CacheA2ATaskStore`, `handle_payload`, `list_tasks`, `_begin_message`, `_run_message`, `_cancel_task`, `_await_message`, every `handle_*` method, `stream_message`, `stream_resubscribe`, `_ordered_json`, `_task_order`, `_task_page_token`, and `_parse_task_page_token`. Read `tasks.py` after t02 and `SyncCacheStore` in `cache/_sync.py`.

## Contracts & Edge Cases

Digest (item 10):

- `_begin_message` computes `hashlib.sha256(encode_json_sorted(inputs)).digest()`. Delete `_ordered_json`.
- Digests live only in process memory, so the changed byte form needs no migration.

Listing (item 9):

- `list_tasks` calls `task_store.task_page(owner_id, context_id=…, status=…, not_before=cutoff, before=boundary, limit=page_size + 1)`.
- It returns the first `page_size` tasks, `total_size` from the store, and a next token when the store returned `page_size + 1` tasks.
- Page tokens keep their format. `_task_order` runs once per call, for the last task of the page, to build the next token.
- `CacheA2ATaskStore.task_page` is implemented from its `owned_tasks` with one sort, since that store has no in-memory index.

Decoded 0.3 body (item 12):

```python
async def handle_decoded(self, payload: Any, context: AgentContext | None = None) -> bytes:
    """Dispatch an already decoded 0.3 JSON-RPC object or batch and return response bytes."""
```

- `handle_payload(body, context)` decodes once and calls `handle_decoded`. Its parse-error response is unchanged.

Cache task store (item 12):

- `CacheA2ATaskStore.blocking_io` is `True` unless the cache URL scheme is `memory`. `settlement_notifications` stays `True`; its reservations are process-local.
- `save` keeps a process-local `set` of `(owner_id, task_id)` already indexed and skips the owner-list read and write for known ids.
- `_save_id_list` keeps at most `max_tasks` ids, dropping the oldest.
- `owned_tasks` drops ids whose item is absent and writes the pruned list back when it shrank.
- `A2AService._store(fn, *args)` is a private coroutine. It calls `fn` inline when `task_store.blocking_io` is `False` and through `anyio.to_thread.run_sync` otherwise.
- Async methods on the 0.3 path and the shared lifecycle use `_store` for `get`, `reserve`, `finish`, `cancel`, `message_outcome`, and `list`: `handle_tasks_get`, `handle_tasks_list`, `handle_tasks_cancel`, `handle_tasks_resubscribe`, `handle_push_*`, `stream_resubscribe`, `_begin_message`, `_run_message`, `_cancel_task`, and `_await_message`.
- Synchronous public methods (`get_task`, `list_tasks`, and the push config getters) stay synchronous.

| Case | Behavior |
| --- | --- |
| Same message id, same input, key order differs in `metadata` | Same digest; treated as a duplicate |
| Same message id, different input | `INVALID_PARAMS`, "Message ID was used with different input" |
| Page token from another filter scope | `INVALID_PARAMS`, "Invalid task page token" |
| Tasks sharing one status timestamp | Ordered by task id; pagination skips none |
| Owner list longer than `max_tasks` | Oldest ids dropped on the next save |
| Cancellation listener invoked from a worker thread | Still hops to the loop with `call_soon_threadsafe` |

## Test Matrix

| Test | File | Asserts |
| --- | --- | --- |
| `test_duplicate_detection_ignores_metadata_key_order` | `test_a2a_lifecycle.py` | Two sends with reordered metadata keys share one task |
| `test_list_tasks_pages_through_equal_timestamps_without_loss` | `test_a2a_lifecycle.py` | Walking pages of size 2 over 7 tasks returns each once, newest first |
| `test_list_tasks_total_counts_filtered_tasks` | `test_a2a_lifecycle.py` | `total_size` matches the filter, not the page |
| `test_handle_decoded_matches_handle_payload` | `test_a2a_protocol.py` | Same bytes for a single request and a batch |
| `test_cache_task_store_owner_index_is_bounded_and_written_once` | `test_a2a_protocol.py` | A counting `SyncCacheStore` double sees one owner-list write per new task and at most `max_tasks` ids |
| `test_blocking_task_store_runs_off_the_event_loop` | `test_a2a_protocol.py` | A store with `blocking_io = True` records a non-loop thread id for `get` during `handle_tasks_get` |

Keep `test_task_cursor_remains_ordered_when_a_newer_task_is_created` green.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/a2a/service.py
uv run --no-sync mypy src/py/vertebra/agent/a2a/service.py
uv run --no-sync pytest src/py/tests/unit/agent/test_a2a_lifecycle.py src/py/tests/unit/agent/test_a2a_protocol.py src/py/tests/unit/agent/test_a2a_task_store.py -q
```

## Acceptance Criteria

- The new tests pass and the three suites pass.
- `git grep -n "_ordered_json" src/py` returns nothing, and `list_tasks` contains no `sorted(` call.
- Measurement, recorded here before and after: `service.list_tasks(context, page_size=50)` at 10,000 tasks for one owner. The brief measured 10 ms; after is under 0.5 ms.
- Measurement: the digest line alone on a one-part message. The brief measured 5.3 µs; after is under 2 µs.
- Measurement: `send_message` end to end with a no-op executor at 10,000 stored tasks. The brief measured 11.6 ms; record the value after t02, t05, t06, and this task.

## Notes & Discoveries

Done:

- `_begin_message` hashes `encode_json_sorted(inputs)`; `_ordered_json` is deleted.
- `list_tasks` calls `task_store.task_page(..., limit=page_size + 1)` and builds the next token from the last task of the page; it has no `sorted(` call. `CacheA2ATaskStore.task_page` sorts its `owned_tasks` once.
- `handle_decoded(payload, context)` dispatches a decoded object or batch; `handle_payload` decodes once and delegates.
- `CacheA2ATaskStore`: `blocking_io` is `self._store.scheme != "memory"` (instance attribute); it overrides `_store_task` as its own cache writer and inherits `save` from `A2ATaskStore`, so the `_write` indirection in `tasks.py` is removed and `reserve`, `finish`, and `cancel` call `_store_task` directly. A process-local `_indexed` set (cleared when it reaches `max_tasks`) skips the owner-list read and write for known ids; `_save_id_list` keeps the newest `max_tasks` ids; `owned_tasks` writes back a pruned list when records expired.
- `A2AService._store(operation, *args)` (PEP 695 generic coroutine) runs store calls inline or through `anyio.to_thread.run_sync` when `blocking_io` is set. It wraps `reserve`, `finish`, `cancel`, `message_outcome`, `list`, and `get` in `_begin_message`, `_run_message`, `_cancel_task`, `_await_message`, `_poll_updates`, `subscribe_to_task`, `stream_resubscribe`, `create_push_notification_config`, and every async `handle_*` method. Keyword arguments go through `functools.partial`.

Deviation: `CacheA2ATaskStore.settlement_notifications` is `False`, not `True` as Contracts states (set in t05). Its reservations are process-local, so a settlement made by the worker that runs the job never reaches a listener on another worker; with `True`, a cross-worker reader would wait forever. `False` also routes its readers to the polling reader.

Async replay reads (coordinator direction after ch02 added `areplay_after` and `areplay_after_checked`): `_replay_from` is a coroutine over `areplay_after`; `_poll_updates` and the drain in `_follow_updates` call `areplay_after_checked`; the shared-mode reader subscribes with `subscribe(task_id)` (local queue only) and closes the queue on exit instead of `replay_subscription`, whose snapshot read the shared store synchronously. `AgentChatController.get_turn_stream` (`controller.py`, t04's file) gets the same change: `subscribe` plus `await areplay_after` for the snapshot and gap reads.

Tests: the six named tests pass (the totals test is parametrized over three filters).

Verification: ruff, mypy, pyright pass on `service.py`, `tasks.py`, and `controller.py`; lifecycle, protocol, and task store suites pass, and the SDK, HTTP binding, and gRPC suites pass with them (95 tests). `git grep -n "_ordered_json" src/py` returns nothing.

Measurements (`t07_bench.py` scratch script; before is the tree after t02, t05, and t06; load average 13–22):

| Measurement | Before | After |
| --- | --- | --- |
| Digest line, one-part message | 3.23 µs | 0.78 µs |
| `list_tasks(page_size=50)` at 10,000 tasks for one owner | 3.28 ms | 0.015 ms |
| `send_message` end to end, no-op executor, 10,000 stored tasks (median of 200) | 0.123 ms | 0.121 ms (brief: 11.6 ms at HEAD) |

[^chapter-spec]: [Chapter spec](../spec.md), sections 2.2 and 2.3.
