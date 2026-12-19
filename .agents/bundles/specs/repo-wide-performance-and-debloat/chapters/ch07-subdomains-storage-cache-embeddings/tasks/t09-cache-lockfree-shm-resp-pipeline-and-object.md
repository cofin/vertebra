---
type: Task
id: "ch07:t09"
chapter_id: ch07-subdomains-storage-cache-embeddings
title: "Make SHM L1 lock-free, pipeline async RESP cache, fix write order, and optimize ObjectBackend"
description: "Avoid _SHM_FANOUT_LOCK on empty SHM L1 invalidation reads, pipeline _AsyncRespBackend.get_many and 1-RTT get_with_ttl, fix SyncCacheStore L1/L2 write order, optimize ObjectBackend delete and if_match CAS incr, and trim -940 LOC (17.4%)."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch01:t07"
read_set:
  - src/py/vertebra/cache/_sync.py
  - src/py/vertebra/cache/_async.py
  - src/py/vertebra/cache/backends.py
  - src/py/vertebra/cache/_memory.py
  - src/py/vertebra/cache/_sql.py
  - src/py/vertebra/cache/keys.py
files:
  - src/py/vertebra/cache/_sync.py
  - src/py/vertebra/cache/_async.py
  - src/py/vertebra/cache/backends.py
  - src/py/vertebra/cache/_memory.py
  - src/py/vertebra/cache/_sql.py
tests:
  - src/py/tests/unit/cache/test_cache.py
  - src/py/tests/unit/cache/test_sql_cache.py
estimated_loc: -940
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T21:00:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: cache-sync
    resource: repo:src/py/vertebra/cache/_sync.py::_BaseCacheStore
    title: "Global _SHM_FANOUT_LOCK on every SHM L1 read and L1-before-L2 write order"
  - id: cache-async
    resource: repo:src/py/vertebra/cache/_async.py::AsyncCacheStore
    title: "Duplicated async tier coordination matching SyncCacheStore"
  - id: cache-backends
    resource: repo:src/py/vertebra/cache/backends.py::_AsyncRespBackend
    title: "Serial async get_many, 2-RTT get_with_ttl, and ObjectBackend full-body delete/non-atomic incr"
tags:
  - cache
  - shm
  - resp
  - object-storage
  - debloat
---

# ch07:t09 — Make SHM L1 lock-free, pipeline async RESP cache, fix write order, and optimize ObjectBackend

## Objective & Scope Boundary

Accelerate L1 SHM reads, async RESP batch/TTL fetches, and object-storage cache operations while fixing `SyncCacheStore` L1/L2 write ordering and trimming `-940` LOC (~17.4%) of sync/async duplication across `cache/`.

- **Lock-free SHM L1 fast path (`_sync.py`, `backends.py`)**[^cache-sync]:
  - Avoid acquiring the process-global `_SHM_FANOUT_LOCK` inside `_sync_shm_invalidations()` on the common zero-invalidation read path: check whether `self._pending_shm_invalidations` is empty and whether the SHM invalidation ring/counter indicates pending frames (non-locking peek / empty check) before taking `_SHM_FANOUT_LOCK`.
- **Pipelined `_AsyncRespBackend.get_many` & 1-RTT `get_with_ttl` (`backends.py`)**[^cache-backends]:
  - Pipeline `_AsyncRespBackend.get_many(keys)` via `await self._driver.execute_pipeline([("GET", dkey), ...])` reusing `_decode_pipeline_gets()` (matching `_SyncRespBackend.get_many()`), with graceful fallback only when a test mock lacks `execute_pipeline`.
  - Collapse `get_with_ttl(key)` on `_SyncRespBackend` and `_AsyncRespBackend` to a single pipelined `execute_pipeline([("GET", dkey), ("PTTL", dkey)])` round trip (when `execute_pipeline` is available), preserving `ch01:t07`'s `-2` TTL expiry fix (`pttl == -2` treats the key as expired/missing rather than immortal!).
- **Fix `SyncCacheStore` L1/L2 write order (`_sync.py`)**[^cache-sync]:
  - Align `SyncCacheStore.set()`, `touch()`, `delete()`, `delete_prefix()`, and `clear()` to mutate L2 (`self._backend`) BEFORE updating L1 (`self._l1`), matching `AsyncCacheStore` so an L2 error never leaves phantom or stale entries in L1.
- **`ObjectBackend` `delete` & `if_match` CAS `incr` (`backends.py`)**[^cache-backends]:
  - In `_SyncObjectBackend.delete()` and `_AsyncObjectBackend.delete()`, avoid downloading full multi-megabyte object bodies just to check liveness: use `head()` / `get_range(key, 0, ENVELOPE_HEADER_BYTES)` to read only the fixed-size TTL header bytes before calling `self._store.delete(...)` (falling back to `get()` only if a minimal test double lacks `get_range`).
  - In `_SyncObjectBackend.incr()` and `_AsyncObjectBackend.incr()`, use optimistic CAS via `if_not_exists=True` (on creation) and `if_match=etag` (on update) with bounded retry on `PreconditionError` / `FileExistsError` so concurrent increments do not silently lose updates.
- **Non-breaking cache debloat (`_sync.py`, `_async.py`, `backends.py`, `_memory.py`, `_sql.py`)**[^cache-async]:
  - Share common initialization, L1 gating, RESP pipeline decoding, SQL dialect/envelope helpers, and stats tracking between sync and async stores/backends (`~-940` LOC = ~17.4%).

Out of scope: `ch01:t07`'s `-2` TTL bug fix (`src/py/vertebra/cache/backends.py::_SyncRespBackend.get_with_ttl` and `_BaseRespBackend._remaining_pttl`), which this task preserves verbatim.

## Bounded Read Manifest

- `src/py/vertebra/cache/_sync.py`
- `src/py/vertebra/cache/_async.py`
- `src/py/vertebra/cache/backends.py`
- `src/py/vertebra/cache/_memory.py`
- `src/py/vertebra/cache/_sql.py`
- `src/py/vertebra/cache/keys.py`

## Contracts & Edge Cases

- **`ch01:t07` `-2` TTL invariant**: In both `_SyncRespBackend.get_with_ttl` and `_AsyncRespBackend.get_with_ttl` (pipelined or fallback), if `PTTL` returns `-2` (key expired/missing), return `None` (and never populate L1 with `ttl=None`).
- **SHM invalidation visibility**: Lock-free fast path MUST still observe cross-process and cross-handle invalidations immediately whenever an invalidation frame exists in `_pending_shm_invalidations` or the SHM ring.
- **L2-before-L1 failure atomicity**: If `self._backend.set(...)` or `self._backend.touch(...)` raises in `SyncCacheStore`, `self._l1` is not mutated with uncommitted values; if `self._backend.touch(...)` returns `False`, delete stale key from `self._l1`.
- **ObjectBackend `delete()` expired accuracy**: Reading only the envelope header (`get_range(0, header_len)`) still accurately checks `deadline <= now` so deleting an expired object returns `False` and removes/ignores it identically to before.
- **ObjectBackend `incr()` CAS contention**: Retries on `PreconditionError`/`FileExistsError` up to a bounded retry count (e.g., 16 attempts) before raising; non-integer payloads still raise `ValueError` immediately without retrying.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
|---|---|---|
| Lock-free SHM L1 reads | 2 handles on same `shm://` segment with L1 `memory://`; steady-state reads + invalidation write | Steady-state reads bypass `_SHM_FANOUT_LOCK`; write on handle B still invalidates handle A's L1 |
| Pipelined async `get_many` & 1-RTT `get_with_ttl` | Mock async RESP driver counting `execute_pipeline` vs `get`/`pttl` calls | `get_many(10 keys)` issues 1 pipeline call; `get_with_ttl` issues 1 pipeline call and returns `None` on `-2` |
| `SyncCacheStore` L2-first write order | Inject L2 `set`/`touch` failure on `SyncCacheStore` with L1 | L1 remains clean/unchanged after L2 error; `touch` miss evicts stale L1 |
| `ObjectBackend.delete` header-only & CAS `incr` | 1 MiB cached object deleted; 2 concurrent `incr` calls with injected `PreconditionError` | `delete()` calls `get_range` (never full `get()`); `incr()` retries CAS via `if_match` without lost updates |
| Cache adapter benchmark sanity | `test_cache.py` and `test_sql_cache.py` | All tests pass with ~`-940` LOC reduction |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/cache
uv run --no-sync mypy src/py/vertebra/cache
uv run --no-sync pytest src/py/tests/unit/cache/test_cache.py src/py/tests/unit/cache/test_sql_cache.py -q --tb=short
```

## Acceptance Criteria

- [ ] SHM L1 steady-state reads avoid `_SHM_FANOUT_LOCK` while preserving cross-handle invalidation delivery.
- [ ] `_AsyncRespBackend.get_many()` pipelines in 1 RTT and `get_with_ttl()` collapses to 1 pipelined RTT while preserving `ch01:t07`'s `-2` expiry fix.
- [ ] `SyncCacheStore` updates L2 before L1 across `set`, `touch`, `delete`, `delete_prefix`, and `clear`.
- [ ] `ObjectBackend.delete()` avoids downloading full object bodies and `ObjectBackend.incr()` uses `if_match` CAS retries.
- [ ] Net LOC across `cache/` drops by ~`-940` lines (~17.4%) and Ruff, Mypy, `test_cache.py`, and `test_sql_cache.py` pass.

[^cache-sync]: `repo:src/py/vertebra/cache/_sync.py::_BaseCacheStore`
[^cache-async]: `repo:src/py/vertebra/cache/_async.py::AsyncCacheStore`
[^cache-backends]: `repo:src/py/vertebra/cache/backends.py::_AsyncRespBackend`
