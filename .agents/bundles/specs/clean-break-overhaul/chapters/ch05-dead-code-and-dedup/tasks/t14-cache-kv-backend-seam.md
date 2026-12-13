---
type: Task
id: "ch05:t14"
chapter_id: ch05-dead-code-and-dedup
title: "Expose public AsyncCacheStore KV seam and capacity == 0 support on cache/{_memory,_backends,_async}.py"
description: "Allow _MemoryState capacity == 0 in cache/_memory.py, add remaining_ttl and ttl_milliseconds in cache/_backends.py, and expose public from_driver, driver, remaining_ttl, get_and_renew, set_if_absent, invalidate_l1, and l1_snapshot APIs on AsyncCacheStore in cache/_async.py without breaking __init__ parity, shm://, or ADR-005 ObjectKVStore."
worksheet_format: full
status: stable
state: in_progress
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/cache/_memory.py:43-165"
  - "src/py/vertebra/cache/_backends.py:121-210"
  - "src/py/vertebra/cache/_backends.py:357-440"
  - "src/py/vertebra/cache/_backends.py:909-1088"
  - "src/py/vertebra/cache/_async.py:40-185"
  - "src/py/vertebra/cache/_async.py:290-375"
  - "src/py/vertebra/framework/stores.py:99-250"
  - "src/py/vertebra/extensions/litestar/store.py:133-332"
files:
  - src/py/vertebra/cache/_sync.py
  - src/py/vertebra/cache/_memory.py
  - src/py/vertebra/cache/_backends.py
  - src/py/vertebra/cache/_async.py
tests:
  - src/py/tests/unit/cache/test_cache.py
estimated_loc: 200
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch05
claimed_at: 2026-12-13T05:21:00Z
commit: null
sources:
  - id: cache-memory
    resource: "repo:src/py/vertebra/cache/_memory.py::_MemoryState"
    title: "Thread-safe bounded LRU state"
  - id: cache-backends
    resource: "repo:src/py/vertebra/cache/_backends.py::_AsyncCacheBackend"
    title: "Async cache backend hierarchy (memory, SHM, RESP, object)"
  - id: cache-async
    resource: "repo:src/py/vertebra/cache/_async.py::AsyncCacheStore"
    title: "Framework-neutral AsyncCacheStore"
  - id: framework-stores
    resource: "repo:src/py/vertebra/framework/stores.py::BaseKeyValueStore"
    title: "Framework KV store semantics to unify"
tags:
  - cache
  - kv-stores
  - deduplication
---

# ch05:t14 — Expose Public `AsyncCacheStore` KV Seam and `capacity == 0` Support on `cache/{_memory,_backends,_async}.py`

## Objective & Scope Boundary

Expose a public injected-driver, `capacity == 0`, TTL-inspection, renewal, atomic-insert, and L1-invalidation seam directly on `AsyncCacheStore` (`src/py/vertebra/cache/_async.py`), backed by `capacity == 0` + `snapshot_entries` on `_MemoryState` (`cache/_memory.py`) and `remaining_ttl` + `ttl_milliseconds` on `cache/_backends.py`[^cache-memory][^cache-backends][^cache-async][^framework-stores]. This gives `framework/stores.py` (`ch05:t15`) and `src/py/vertebra/extensions/litestar/store.py::_AsyncCacheStoreAdapter` (`ch05:t16`) one authoritative backend seam for L1 memory LRU, `shm://` / `l1_url` response caching, and Valkey/Redis read-through + RESP3 invalidation + `SCAN/UNLINK` without introducing a parallel backend class or poking private `AsyncCacheStore` attributes (`_state`, `_driver`, `_l1`, `_scheme`).

Do not alter `_AsyncObjectBackend`'s key layout or float-second envelope format (`src/py/vertebra/extensions/litestar/store.py::_ObjectKVStoreImpl` keeps its ADR-005 `vertebra-store/~{hex}` + integer-ms implementation intact), and keep `AsyncCacheStore.__init__` signature and `capacity < 1 -> ValueError` validation identical to `SyncCacheStore.__init__` so `src/py/tests/unit/cache/test_cache.py:75-106` passes unchanged.

## Bounded Read Manifest

- `src/py/vertebra/cache/_memory.py:43-165` — `_MemoryState` initialization, `get_with_expiry`, `set`, and `add`.
- `src/py/vertebra/cache/_backends.py:121-210`, `357-440`, and `909-1088` — `_AsyncCacheBackend`, `_AsyncMemoryBackend`, and `_AsyncRespBackend`.
- `src/py/vertebra/cache/_async.py:40-185` and `290-375` — `AsyncCacheStore` `__init__`, `get`, `set`, `add`, `_driver` property, and `_initialize`.
- `src/py/vertebra/framework/stores.py:99-250` — Required L1/driver read-through, `renew_for`, `set_if_absent`, and invalidation listener semantics.
- `src/py/vertebra/extensions/litestar/store.py:133-332` — Required `url`/`l1_url`/`shm://`, injected `driver`, `renew_for` (`renew_only_expiring=True`), `with_namespace`, and `remaining_ttl` semantics.

## Symbol & Signature Contracts

- **`src/py/vertebra/cache/_memory.py`**:
  - Allow `capacity == 0` in `_MemoryState`: `set` pops any existing entry and skips insertion when `self.capacity == 0`; `add` checks/evicts expired entries and returns `True` without retaining an entry when `self.capacity == 0`; `get_with_expiry` returns `None`.
  - Add `snapshot_entries(self, *, key_prefix: str = "") -> dict[str, tuple[bytes, float | None]]` returning an insertion-ordered copy `{f"{key_prefix}{k}": (entry.value, entry.expires_at)}` of live (non-expired) entries under `self.lock`.
- **`src/py/vertebra/cache/_backends.py`**:
  - Export `ttl_milliseconds(expires_in: int | timedelta | None) -> int | None` (raises `ValueError("expires_in must be a positive duration")` when `<= 0`; rounds up via `math.ceil(seconds * 1000)` — used only by positive-TTL KV stores, never by immediate-expiry `ObjectKVStore`).
  - Add `async def remaining_ttl(self, key: str) -> float | None` to `_AsyncCacheBackend` and concrete backends: `_AsyncMemoryBackend` reads `self._state.get_with_expiry(key, record_stats=False)` and returns positive remaining seconds or `None`; `_AsyncRespBackend` calls `pttl` when `hasattr(self._driver, "pttl")` returning `None` for `-2`/`-1` and `max(0.0, pttl_ms / 1000.0)` otherwise; `_AsyncSharedBackend` and `_AsyncObjectBackend` return `None`.
  - In `_AsyncRespBackend.add`, call `execute_command("SET", dkey, value, ...)` when `getattr(self._driver, "execute_command", None)` exists, falling back to `await self._driver.set(dkey, value, px=px_ms, nx=True)` for drivers exposing only `set(..., nx=True)`.
- **`src/py/vertebra/cache/_async.py`**:
  - Keep `AsyncCacheStore.__init__` signature and `capacity < 1 -> ValueError` validation completely unchanged (preserving `SyncCacheStore`/`AsyncCacheStore` signature parity and `src/py/tests/unit/cache/test_cache.py:75-106`).
  - Add `@classmethod def from_driver(cls, driver: AsyncValkeyDriver | AsyncRedisDriver | None = None, *, key_prefix: str = "vertebra:", capacity: int = 2048, client_tracking: bool = True, is_valkey: bool = False, default_ttl: float | None = None, _clock: Callable[[], float] | None = None) -> Self`:
    - Validates `not isinstance(capacity, bool) and capacity >= 0` (raising `ValueError(f"capacity must be >= 0, got {capacity}")`) and validates `key_prefix` via `_keys._validate_key_prefix`.
    - When `driver is None`, constructs a memory-backed `AsyncCacheStore` with `_MemoryState(capacity=capacity, clock=...)` (supporting `capacity == 0` disabled L1).
    - When `driver is not None`, binds `_AsyncRespBackend(driver, ...)` with `_scheme = "valkey" if is_valkey else "redis"`, attaches a memory L1 `AsyncCacheStore` via `cls.from_driver(None, ...)` whenever `capacity > 0` (`_l1 = None` when `capacity == 0`), and registers `driver.add_invalidation_listener(instance.invalidate_l1)` when `client_tracking` is `True` and `hasattr(driver, "add_invalidation_listener")`.
  - Expose public KV seam methods and properties on `AsyncCacheStore`:
    - `@property def driver(self) -> AsyncValkeyDriver | AsyncRedisDriver | None`
    - `async def remaining_ttl(self, key: str) -> float | None` (checks L1 memory state if present without mutating stats, else `await self._backend.remaining_ttl(key)`)
    - `async def get_and_renew(self, key: str, *, renew_for: float | None = None, renew_only_expiring: bool = False) -> bytes | None`
    - `async def set_if_absent(self, key: str, value: bytes, *, ttl: float | None = None) -> bool` (delegates to `self.add(key, value, ttl=ttl)`)
    - `def invalidate_l1(self, keys: Iterable[str | bytes]) -> None` (strips `self._key_prefix` when present and deletes from `_l1._state` or `_state`)
    - `def l1_snapshot(self) -> dict[str, tuple[bytes, float | None]]` (returns insertion-ordered snapshot keyed by `f"{self._key_prefix}{short_key}"` from `_l1._state` or `_state`, else `{}`)

## Edge Cases & Error Semantics

- `AsyncCacheStore("memory://", capacity=0)` and `SyncCacheStore("memory://", capacity=0)` continue raising `ValueError("capacity must be >= 1")` per `src/py/tests/unit/cache/test_cache.py:86`; only `AsyncCacheStore.from_driver(..., capacity=0)` permits disabled L1 (`capacity == 0`).
- With `from_driver(driver, capacity=0)`, `self._l1` is `None` so reads and writes go directly to `_AsyncRespBackend`; with `from_driver(None, capacity=0)`, `_MemoryState(capacity=0)` drops writes, returns `None` on `get`, returns `True` on `set_if_absent`, and yields `{}` from `l1_snapshot()`.
- `get_and_renew` with `renew_only_expiring=False` (framework `BaseKeyValueStore` contract) fetches from L1 or L2 (`self._backend.get(key)` without a redundant `pttl` call on miss) and refreshes both L1 and L2 via `self.set(key, value, ttl=renew_for)` even when the entry previously had no TTL; with `renew_only_expiring=True` (Litestar `Store` contract), it calls `await self.touch(key, ttl=renew_for)` only when `await self.remaining_ttl(key) is not None`.
- `invalidate_l1` safely handles both `bytes` and `str` keys, with or without `self._key_prefix`.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/cache/test_cache.py` with tests covering:
  - `_MemoryState(capacity=0, ...)` no-op retention and `snapshot_entries(key_prefix="p:")` insertion order.
  - `AsyncCacheStore.from_driver(None, capacity=0)` disabled L1 and `from_driver(None, capacity=4)` LRU eviction, `set_if_absent`, `remaining_ttl`, and `get_and_renew` with both `renew_only_expiring=False` and `True`.
  - `AsyncCacheStore.from_driver(fake_resp_driver, capacity=4, client_tracking=True)` verifying read-through `pttl`, `invalidate_l1` eviction, `SET PX NX` / `set(..., nx=True)` fallback, `l1_snapshot()`, and `delete_prefix`.
  - Verifying `SyncCacheStore.__init__` / `AsyncCacheStore.__init__` signature parity and `capacity=0` rejection in `__init__` remain green.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/cache/_memory.py src/py/vertebra/cache/_backends.py src/py/vertebra/cache/_async.py src/py/tests/unit/cache/test_cache.py
uv run --no-sync mypy src/py/vertebra/cache/_memory.py src/py/vertebra/cache/_backends.py src/py/vertebra/cache/_async.py src/py/tests/unit/cache/test_cache.py
uv run --no-sync pytest src/py/tests/unit/cache/test_cache.py -q --tb=short
```

## Acceptance Criteria

- [ ] `_MemoryState` supports `capacity == 0` and `snapshot_entries(key_prefix=...)`.
- [ ] `ttl_milliseconds` and `remaining_ttl` live in `cache/_backends.py`, and `AsyncCacheStore` (`cache/_async.py`) exports `from_driver`, `driver`, `remaining_ttl`, `get_and_renew`, `set_if_absent`, `invalidate_l1`, and `l1_snapshot` with zero changes to `__init__` parity or `_AsyncObjectBackend`.
- [ ] All existing and new tests in `test_cache.py`, plus `ruff` and `mypy`, pass cleanly.

## Notes & Discoveries

Pass the minimum capacity to the shared initializer in _sync.py. URL stores require at least one slot. Do not populate L1 on a failed write or cache a missing remote key when PTTL reports expiration. Remove the private async driver setter and inject the recording driver through from_driver.
