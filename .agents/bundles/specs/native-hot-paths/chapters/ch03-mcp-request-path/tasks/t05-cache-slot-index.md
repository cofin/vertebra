---
type: Task
id: native-hot-paths:ch03:t05
chapter_id: ch03-mcp-request-path
title: Add the cache slot index
description: Add CacheSlotIndex, SlotPosition, and claim_revision in agent/mcp/_cache_index.py so cache-backed stores index members with atomic incr and add calls.
status: draft
state: pending
priority: high
verification_strategy: tdd
worksheet_format: full
depends_on: []
read_set:
  - src/py/vertebra/cache/_async.py
  - src/py/vertebra/cache/_sync.py
  - src/py/vertebra/agent/mcp/sessions.py
  - src/py/vertebra/agent/mcp/tasks.py
files:
  - src/py/vertebra/agent/mcp/_cache_index.py
tests:
  - src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py
estimated_loc: 150
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Section 4 item 6
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch03-mcp-request-path/spec.md
    title: Section 2.5
  - id: cache-store
    resource: src/py/vertebra/cache/_async.py::AsyncCacheStore
    title: Asynchronous cache store API
tags: [mcp, cache, atomicity]
---
# t05 — Add the cache slot index

## Objective & Scope Boundary

Cache-backed MCP stores keep id lists as one JSON value that each writer reads, edits, and writes back. Two workers lose each other's writes. [^research] This task adds one index primitive built only on `AsyncCacheStore.incr`, `add`, `set`, `get`, and `touch`, which are atomic per call. [^cache-store]

Out of scope: adopting the index in `sessions.py` (t06) and `tasks.py` (t08), and any change under `src/py/vertebra/cache/`.

## Bounded Read Manifest

- `src/py/vertebra/cache/_async.py` — `AsyncCacheStore.get`, `set`, `add`, `touch`, `incr`, `get_many`, `_incr_driver`. Note that `incr` creates a missing key with the store's `default_ttl`, and that `get_many` loops over `get`.
- `src/py/vertebra/cache/_sync.py` — `_MemoryState.incr` and `add` for memory-store semantics.
- `sessions.py` and `tasks.py` — the `_load_id_list` and `_save_id_list` helpers this index replaces.

## Symbol & Signature Contracts

Signatures as in chapter spec section 2.5. [^chapter-spec] Module: `src/py/vertebra/agent/mcp/_cache_index.py`, with `__all__ = ["CacheSlotIndex", "SlotPosition", "claim_revision"]`.

Key layout, relative to the store's own `key_prefix`:

| Key | Value | TTL |
| --- | --- | --- |
| `{name}:{bucket}:n` | ASCII integer, number of slots appended in the bucket | `horizon_s + 2 * width` |
| `{name}:{bucket}:x` | ASCII integer, number of members marked removed | `horizon_s + 2 * width` |
| `{name}:{bucket}:{slot}` | member id as UTF-8 | `horizon_s + 2 * width` |

`width = horizon_s / buckets`. `bucket = int(clock() // width)`.

- `append(member)`: `slot = await store.incr(counter)`. When `slot == 1`, `await store.touch(counter, ttl=...)`. Then `await store.set(slot_key, member, ttl=...)`. Return `SlotPosition(bucket, slot)`.
- `members(after=None, limit=None)`: walk buckets from the current one down to `current - buckets - 1`. For each bucket read the counter, then read slot keys from the highest slot down. Skip positions at or after `after` in newest-first order. Stop when `limit` members are collected.
- `count()`: for each bucket in the horizon read `n` and `x`; return `max(0, sum(n) - sum(x))`.
- `mark_removed(position)`: `await store.incr(f"{name}:{position.bucket}:x")`, then `touch` when the result is 1.
- `claim_revision(store, key, revision, *, ttl)`: `return await store.add(f"{key}:rev:{revision}", b"1", ttl=ttl)`.

Validation in `__init__`: `horizon_s > 0`, `1 <= buckets <= 64`, `name` non-empty and free of `*`, `?`, `[`.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| Two workers append in the same bucket | `incr` gives distinct slots; both members are listed |
| Reader runs between `incr` and `set` | The empty slot is skipped; the member appears on the next read |
| Member key expired | Skipped |
| Counter value is not an integer | Treat the bucket as empty; `incr` raises `ValueError`, which propagates |
| Clock moves into a new bucket | New counter starts at 1 |
| `limit=0` | Empty list, no cache reads |
| `count` after expiry of a whole bucket | That bucket contributes zero because its counter expired |
| `claim_revision` called twice for one revision | First returns `True`, second `False` |

Callers treat members as hints and confirm each against the item record.

## Public-Seam Test Blueprint

Tests use `AsyncCacheStore("memory://", key_prefix=...)` with an injected clock and call the index directly. Add them to `test_mcp_protocol_sessions_and_sse.py` under a `CacheSlotIndex` section.

- Append three members, read newest first.
- Append across two buckets by advancing the clock; order holds across the boundary.
- `members(after=position, limit=2)` pages without gaps or repeats.
- Twenty concurrent `append` calls through `anyio.create_task_group` yield twenty distinct positions and twenty members.
- Advance the clock past the horizon; `members()` and `count()` return empty and zero.
- `mark_removed` lowers `count` by one.
- `claim_revision` grants one of two concurrent claims.
- Invalid constructor arguments raise `ValueError`.

## Verification

```bash
make lint-py
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py -q
```

## Acceptance Criteria

- The module contains no `get` followed by `set` of the same key.
- `append` issues at most three cache calls; `count` issues at most `2 * (buckets + 2)` reads. Assert both with a counting wrapper around the store in the tests.
- Record the time of `append` and of `members(limit=50)` against `memory://` with `timeit` over 5000 calls.
- No inline `#` comments; Google-style docstrings; `SlotPosition` is `msgspec.Struct(frozen=True, gc=False, array_like=True)`.

## Notes & Discoveries

- `AsyncCacheStore.get_many` issues one `GET` per key on remote drivers. A page of 50 members costs about 50 reads. A batched read in the cache driver would cut this to one round trip; see planner notes.
- Object-store URLs do not give atomic `incr` or `add`. Stores that use this index report `atomic_transitions = False` for those URLs (t08).
- Timing against `memory://`, debug extension, CPython 3.12, mean of 5000 calls, 16 buckets, 5000 members in one bucket: `append` 2.1–3.1 µs, `members(limit=50)` 53–61 µs, `count()` 21–23 µs. The index is new, so there is no earlier figure.
- `members` reads slot keys through `get_many` in chunks of at most 128 keys, or the remaining `limit` when that is smaller, so a batched driver read lands without a change here. `count` reads all `2 * (buckets + 2)` counters in one `get_many` call.
- `append` and `mark_removed` set the counter TTL with `touch` after the first `incr`. A worker that stops between those two calls leaves the counter with the store's `default_ttl`, which is unbounded when the store has none. The counter is read only while its bucket is inside the horizon, so listing and counting stay correct; the key itself lingers.
- A non-integer counter makes `incr` raise `ValueError` with the backend's own message. The memory backend's text is `invalid literal for int() ...`, so callers match on the exception type.
- The tests pass the same clock to the store's `_clock` argument and to the index, because member expiry is decided by the store.
- `claim_revision` is a lease. The signature and `bool` return are unchanged; the claim key lives `min(ttl, CLAIM_LEASE_S)` seconds (`CLAIM_LEASE_S = 5.0`, `CLAIM_WRITE_WINDOW_S = 2.5`, both exported). Chapter spec section 2.5 still describes the claim as living `ttl`; it needs this contract.
- The store has no conditional write, so the holder fences itself with these steps, stated in the `claim_revision` docstring: read a clock, then claim; on success read the record again and write nothing when its revision is not `revision - 1` (an earlier holder wrote this revision and its claim lapsed); issue the write only within `CLAIM_WRITE_WINDOW_S` of the clock reading; treat a write that returns `CLAIM_LEASE_S` or later after the reading as unconfirmed and apply the change again to the stored record. Each of those cases starts over from a reload.
- Remaining window: two holders can store the same revision only when one write call stays in flight longer than `CLAIM_LEASE_S - CLAIM_WRITE_WINDOW_S` (2.5 s). `add`, `incr`, and TTLs cannot close it; a compare-and-set on the record would.
- t08 must follow the same four steps in `CacheMCPTaskStore`; `CacheMCPSessionStore.update` is the worked example.
- Lease change verified: mypy and pyright clean on `_cache_index.py`, `sessions.py`, and the test file; the whole test file passes (138 passed before the removal fix below, 152 after). Chapter spec section 2.5 states the lease and the four steps.
- Removal is counted exactly once (security review finding). `CacheMCPSessionStore.delete` first claims a per-session removal marker with `store.add(f"{key_prefix}removed:{id}", ttl=max(remaining lifetime, 1 s))`; only the caller that wins the `add` deletes the record and calls `mark_removed`, so concurrent or repeated deletes return `None` and free no extra capacity place. `update` reads the marker before its `set` and again after it; a write that landed after a delete is deleted again and `update` returns `None`, so an update racing a delete cannot resurrect the session. The marker key carries no `item:` segment so it does not shift the stall counts of `_StallingCacheStore`. A reader can see the resurrected record only between the late `set` and its removal. Test: `test_cache_session_store_delete_racing_update_removes_once_and_stays_deleted`, parametrized over 14 interleavings; at the previous `sessions.py` one interleaving fails.

[^research]: [Review brief](../../../../../research/native-hot-paths_20261128.md), section 4 item 6.
[^chapter-spec]: [Chapter spec](../spec.md), section 2.5.
[^cache-store]: `src/py/vertebra/cache/_async.py` — `AsyncCacheStore`.
