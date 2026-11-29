---
type: Task
id: native-hot-paths:ch03:t06
chapter_id: ch03-mcp-request-path
title: Expire sessions lazily and index them atomically
description: Replace the per-request session prune scan with front-of-queue expiry, drop the store-wide anyio locks, add log_levels, and move the cache session store onto CacheSlotIndex.
status: draft
state: pending
priority: high
verification_strategy: tdd
worksheet_format: compact
depends_on: ["native-hot-paths:ch03:t05"]
read_set:
  - src/py/vertebra/agent/mcp/sessions.py
  - src/py/vertebra/agent/mcp/_cache_index.py
  - src/py/vertebra/cache/_async.py
  - src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py
files:
  - src/py/vertebra/agent/mcp/sessions.py
tests:
  - src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py
estimated_loc: 240
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Section 4 item 8
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch03-mcp-request-path/spec.md
    title: Sections 2.5 and 2.6
tags: [mcp, sessions, expiry, cache]
---
# t06 — Expire sessions lazily and index them atomically

## Objective & Scope Boundary

`MCPSessionStore` prunes every session under an `anyio.Lock` on each call. [^research] `CacheMCPSessionStore` serializes all remote I/O behind one lock and rewrites JSON id lists. This task removes both costs and adds the lookup that `MCPCore.log` needs.

Out of scope: `MCPCore.log` itself (t11).

## Bounded Read Manifest

- `sessions.py` — whole file.
- `_cache_index.py` — `CacheSlotIndex`, `claim_revision`.

## Contracts & Edge Cases

Follow chapter spec section 2.6. [^chapter-spec] Public method names, parameters, and return types stay. `MCPSession` gains `revision: int = 0`.

`MCPSessionStore`:

- Replace `anyio.Lock` with `threading.Lock`. Every method body takes it across synchronous work only; no `await` runs while it is held.
- `_sessions` stays an insertion-ordered `dict`. `update` replaces the value in place and keeps the position and deadline.
- `_expire_front(now)` pops entries from the front while `now >= deadline` and removes their subscription index entries. Every public method calls it. Cost is proportional to the number of expired sessions.
- `get` also checks the found entry's own deadline, so an injected non-monotonic clock cannot return an expired session.
- `log_levels(session_ids)` returns the level for each id that is live.

`CacheMCPSessionStore`:

- Remove `self._lock`.
- `create`: `count = await self._active.count()`; raise `SessionLimitExceededError` at capacity; write the item with `ttl=default_ttl`; `await self._active.append(session_id)`. `self._active` is `CacheSlotIndex(store, "active", horizon_s=default_ttl)`.
- `get`: one `store.get`, decode with `decode_json(raw, type=MCPSession)`, compare owner.
- `update`: load, build the record with `revision + 1`, `claim_revision(store, item_key, revision + 1, ttl=remaining)`, write on success, reload and retry on failure, at most three attempts, then raise `VertebraError`.
- New subscriptions append the session id to `CacheSlotIndex(store, f"sub:{sha256(uri).hexdigest()[:32]}", horizon_s=default_ttl)`. Removed subscriptions write nothing to the index.
- `subscribed_session_ids(uri)`: read index members, drop duplicates, load each session, keep those whose `subscriptions` contains the URI.
- `delete`: delete the item, then `mark_removed` on the active index for the bucket derived from `created_at_unix_ms`.
- `active_session_ids` and `active_sessions`: read index members and keep those whose item exists.
- `log_levels(session_ids)`: `store.get_many` on the item keys.
- `max_sessions` can refuse up to one bucket early, which is one sixteenth of the session lifetime. State this in the class docstring.
- Rules: no inline `#` comments, JSON through `vertebra.utils.serializers`, PEP 604 types.

## Test Matrix

Both stores run the same behavioral tests through a parametrized fixture.

| Test | Assertion |
| --- | --- |
| Create, get, wrong owner | Session returned for its owner only |
| Expiry with injected clock | `get` returns `None` after the lifetime; later sessions stay |
| 10,000 live sessions, one `get` | Memory store inspects at most one entry beyond the lookup; assert with a counting clock or by timing bound |
| `update` log level | Deadline unchanged; `log_levels` reflects it |
| Subscribe, unsubscribe, resubscribe | `subscribed_session_ids` matches the current subscriptions with no duplicates |
| `max_sessions` reached | `SessionLimitExceededError` |
| Delete then create at capacity | Create succeeds |
| Two concurrent `update` calls on the cache store | Both changes are present after both finish |
| Two concurrent `create` calls on the cache store | Both sessions are listed by `active_session_ids` |
| Memory store used from two threads | No exception and consistent counts; run 4 threads × 500 operations |
| `log_levels` with unknown ids | Unknown ids are absent from the result |

## Verification

```bash
make lint-py
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py -q
```

## Acceptance Criteria

- `MCPSessionStore.get` with 10,000 live sessions takes under 5 µs. Record before and after with `timeit` over 20000 calls driven by one event loop.
- `sessions.py` has no `anyio.Lock`, no `_load_id_list`, and no `_save_id_list`.
- A session `initialize`, request, and `DELETE` sequence through `MCPCore.handle` behaves as before for both stores.

## Notes & Discoveries

- `MCPSessionStore.get` with 10,000 live sessions, debug extension, CPython 3.12, one event loop, minimum of 7 runs of 20,000 calls on a loaded machine: 301 µs before, 0.40 µs after.
- `MCPSessionStore._sessions` is a `collections.OrderedDict`. A plain `dict` leaves a tombstone for each entry removed from the front, and `next(iter(d))` walks those tombstones until the next resize, so front expiry on a plain `dict` costs time proportional to the sessions already expired. `OrderedDict` reads and removes its first entry in constant time and keeps an updated entry in place.
- The deadline comparisons read `now >= deadline` with the clock reading on the left. The 10,000-session test counts comparisons through a `float` subclass returned by the injected clock, and it allows the expired entries, the first live entry, and the entry returned.
- `CacheMCPSessionStore` names its indexes `{key_prefix}active` and `{key_prefix}sub:{sha256(uri)[:32]}`, not bare `active` and `sub:...`. `MCPCore` and the distributed test pass one cache store to several stores, and the item keys already carry `key_prefix`; a bare name would collide with any other index on the same cache store. A `key_prefix` containing `*`, `?`, or `[` now raises `ValueError` from `CacheSlotIndex`.
- `CacheMCPSessionStore` uses its `clock` argument for `created_at_unix_ms`, `expires_at_unix_ms`, the remaining lifetime in `update`, and the index buckets. The default is `time.time`. A cache store passed in must expire entries on the same clock, as the t05 tests already require.
- Capacity on the cache store is looser than "one bucket early". `CacheSlotIndex.count` sums `buckets + 2` buckets, so an expired session keeps counting for between one and two bucket widths after it expires (one eighth of the lifetime at most). The class docstring states the measured bound, and a test asserts that capacity is free two bucket widths after expiry. Two workers that call `create` at the same moment can also both pass the capacity check for the last place.
- `delete` derives the bucket from `created_at_unix_ms`, while `append` reads the clock again after the item write. A create that straddles a bucket boundary records its removal one bucket early; the total stays correct except for one bucket width at the edge of the window. `delete` marks the removal only when `store.delete` reports that it removed the item, so two concurrent deletes count once and the second returns `None`.
- `update` waits 2 ms times the attempt number before the second and third attempts, so the worker that won the claim can finish its write before the reload. `update` returns the stored session without a claim or a write when neither the log level nor the subscriptions change.
- A worker that stops between `claim_revision` and the item write leaves that revision claimed and unwritten. Every later `update` of that session raises `VertebraError` until the session expires. `get`, `delete`, and listing keep working. A claim key with a short lease would bound this; it needs a decision in t05's contract.
- Revision claim keys (`item:{id}:rev:{n}`) outlive `delete` until the session's original expiry.
- `subscribed_session_ids`, `active_session_ids`, `active_sessions`, and `log_levels` on the cache store read items through `get_many`, which is one `GET` per key on remote drivers (same driver gap as t05).
- `test_stateless_subscription_acknowledges_requested_notifications_and_closes_with_result` in the same test file fails at `agent/core/sse.py::SseByteStream.__anext__` after `core.aclose()`. The path is stateless and reads no session; `agent/core/sse.py` is being edited by another task.
- `CacheMCPSessionStore.update` follows the lease steps of `claim_revision` (t05 notes): claim, reload and compare the revision, write within `CLAIM_WRITE_WINDOW_S`, confirm the write returned within `CLAIM_LEASE_S`. An update costs two reads, one `add`, and one `set`. A claim abandoned by a stopped worker makes later updates of that session raise `VertebraError` for at most `CLAIM_LEASE_S` (5 s), after which they succeed; the two notes above on permanent blocking and on claim keys outliving `delete` no longer hold. The 2 ms back-off is unchanged, so `update` does not wait out a lease.
- Leases are measured on the injected `clock` when one is given and on `time.monotonic` otherwise. A writer that stalls past its write window with no competitor fails its retries against its own live claim and raises `VertebraError`.
- New subscription index entries are appended before the late-write check, so a write that returns after the lease is still indexed; a retry can append a duplicate, which readers drop.
- `create` no longer admits past `max_sessions`. It counts (a full store refuses here and writes nothing), appends to the active index to reserve a place, counts again, and on overflow calls `mark_removed` on its place and raises. The session record is now written after the index entry. Workers racing for the last place can all be refused; with the yielding test store every racer is refused and the places are given back. An admitted create costs two `count` calls (72 reads on remote drivers); dropping the first count would halve that but lets refusals at capacity grow the index. A worker that stops between the reservation and the record write leaves a place counted until its bucket leaves the index.
- Tests added at the end of the test file: lease lapse and single winner on `claim_revision`, recovery after an abandoned claim, lapsed-lease writers at three stall points, late-write indexing, and the capacity race. Last run: `pytest -k "cache_ or session_store"` 66 passed; ruff check and format pass on both modules and the test file.

- Verified: mypy and pyright clean on `_cache_index.py`, `sessions.py`, and the test file; the whole test file passes (157 tests after the chapter's later additions), including the stateless subscription test that failed earlier.
- `delete` claims a removal marker before it removes the record, and `update` checks that marker around its write; see t05 notes. The capacity place of a session is given back exactly once.

[^research]: [Review brief](../../../../../research/native-hot-paths_20261128.md), section 4 item 8.
[^chapter-spec]: [Chapter spec](../spec.md), sections 2.5 and 2.6.
