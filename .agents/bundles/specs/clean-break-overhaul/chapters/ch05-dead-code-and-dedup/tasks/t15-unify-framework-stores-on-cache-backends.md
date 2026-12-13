---
type: Task
id: "ch05:t15"
chapter_id: ch05-dead-code-and-dedup
title: "Delegate framework/stores.py onto AsyncCacheStore"
description: "Refactor BaseKeyValueStore in src/py/vertebra/framework/stores.py to delegate L1 LRU caching, monotonic TTL math, RESP3 invalidation, and SCAN/UNLINK cleanup to AsyncCacheStore.from_driver and ttl_milliseconds."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch05:t14"
read_set:
  - "src/py/vertebra/cache/_async.py:90-240"
  - "src/py/vertebra/framework/stores.py:95-430"
  - "src/py/vertebra/framework/stores.py:525-670"
  - "src/py/tests/unit/framework/test_stores.py:39-115"
  - "src/py/tests/unit/framework/test_stores.py:164-195"
  - "src/py/tests/unit/framework/test_stores.py:435-450"
  - "src/py/tests/unit/framework/security/test_refresh_tokens.py:155-175"
files:
  - src/py/vertebra/framework/stores.py
tests:
  - src/py/tests/unit/framework/test_stores.py
  - src/py/tests/unit/framework/test_kv_stores.py
  - src/py/tests/unit/framework/security/test_refresh_tokens.py
estimated_loc: 190
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: c99a7e6c
sources:
  - id: framework-stores
    resource: "repo:src/py/vertebra/framework/stores.py::BaseKeyValueStore"
    title: "Framework key-value store foundation"
  - id: cache-async
    resource: "repo:src/py/vertebra/cache/_async.py::AsyncCacheStore"
    title: "Framework-neutral AsyncCacheStore public KV seam"
tags:
  - kv-stores
  - framework
  - deduplication
---

# ch05:t15 — Delegate `framework/stores.py` onto `AsyncCacheStore`

## Objective & Scope Boundary

Replace `BaseKeyValueStore`'s duplicated `OrderedDict` L1 LRU, `threading.Lock`, `SCAN+UNLINK`, `SET PX NX`, `PTTL`, and TTL math in `src/py/vertebra/framework/stores.py` with direct delegation to `AsyncCacheStore.from_driver` (`vertebra.cache._async`) and `ttl_milliseconds` (`vertebra.cache._backends`)[^framework-stores][^cache-async].

Preserve every public export in `__all__` (`AtomicKeyValueStoreProtocol`, `BaseKeyValueStore`, `ExpirableStoreProtocol`, `KeyValueStore`, `KeyValueStoreProtocol`, `MemoryStore`, `NamespacedStore`, `RedisStore`, `SQLAlchemyStore`, `SQLSpecStore`, `StoresPlugin`, `ValkeyStore`) and all constructor/method signatures.

## Bounded Read Manifest

- `src/py/vertebra/cache/_async.py:90-240` — `AsyncCacheStore.from_driver`, `get_and_renew`, `set_if_absent`, `remaining_ttl`, `invalidate_l1`, and `l1_snapshot` added in `ch05:t14`.
- `src/py/vertebra/framework/stores.py:95-430` and `525-670` — `BaseKeyValueStore`, `MemoryStore`, `KeyValueStore`, `NamespacedStore`.
- `src/py/tests/unit/framework/test_stores.py:39-115`, `164-195`, and `435-450` — L1 cache, LRU eviction, thread-safety capacity assertion (`line 188`), `max_l1_entries=0`, invalidation, and `driver_store._entries` tests.
- `src/py/tests/unit/framework/security/test_refresh_tokens.py:155-175` — Test inspecting `backing._entries` payload bytes on `MemoryStore`.

## Contracts & Edge Cases

- Validate `max_l1_entries >= 0` (`raise ValueError(f"max_l1_entries must be >= 0, got {max_l1_entries}")`) to preserve `src/py/tests/unit/framework/test_stores.py:80`.
- Replace `BaseKeyValueStore.__slots__` (`_client_tracking`, `_driver`, `_key_prefix`, `_l1_cache`, `_lock`, `_max_l1_entries`) with `("_cache", "_key_prefix", "_max_l1_entries")` holding `AsyncCacheStore.from_driver(driver, key_prefix=f"{self._key_prefix}:", capacity=max_l1_entries, client_tracking=client_tracking)`.
- Delegate `driver` (`self._cache.driver`), `get` (`self._cache.get_and_renew(key, renew_for=ttl_s, renew_only_expiring=False)`), `set` (`self._cache.set`), `set_if_absent` (`self._cache.set_if_absent`), `delete` (`self._cache.delete`), `delete_all` (`self._cache.clear`), `exists` (`(await self.get(key)) is not None`), `expires_in` (`self._cache.remaining_ttl` truncated via `int(...)`), `set_many`, `get_many`, `close` (`self._cache.aclose` when `self._cache.driver is not None`), `_delete_prefix` (`self._cache.delete_prefix`), and `_on_driver_invalidate` (`self._cache.invalidate_l1`) directly to `self._cache`. Use `ttl_milliseconds` from `vertebra.cache._backends`.
- Commit to one unambiguous snapshot contract: expose `@property def _entries(self) -> dict[str, tuple[bytes, float | None]]` returning `self._cache.l1_snapshot()` (an insertion-ordered snapshot keyed by full prefixed key `f"{self._key_prefix}:{key}"`), and remove `_l1_cache` and `_lock` completely.
- Update `src/py/tests/unit/framework/test_stores.py` lines `93-109` and `188` to inspect `store._entries` instead of deleted `store._l1_cache` (preserving exact LRU key order assertions, `len(store._entries) <= 64`, and `len(disabled._entries) == 0`). Keep `src/py/tests/unit/framework/test_stores.py:48-57`, `441-443`, and `src/py/tests/unit/framework/security/test_refresh_tokens.py:164-165` passing unchanged against `_entries`.
- Keep `ValkeyStore`, `RedisStore`, `MemoryStore`, `KeyValueStore`, `NamespacedStore`, `StoresPlugin`, and `_register_stores` behavior identical.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| L1 LRU eviction, thread safety, invalidation, `max_l1_entries=0`, read-through `pttl`, TTL renewal | `src/py/tests/unit/framework/test_stores.py` | All store and `StoresPlugin` tests pass against `AsyncCacheStore` via `_entries` and observable `get`/`driver` assertions. |
| Protocol compliance & `NamespacedStore` | `src/py/tests/unit/framework/test_kv_stores.py` | `KeyValueStoreProtocol`, `AtomicKeyValueStoreProtocol`, and `NamespacedStore` isolation pass unchanged. |
| Refresh token storage inspection | `src/py/tests/unit/framework/security/test_refresh_tokens.py` | Stored refresh token payloads remain opaque hashed entries under `MemoryStore._entries`. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/stores.py src/py/tests/unit/framework/test_stores.py src/py/tests/unit/framework/security/test_refresh_tokens.py
uv run --no-sync mypy src/py/vertebra/framework/stores.py src/py/tests/unit/framework/test_stores.py
uv run --no-sync pytest src/py/tests/unit/framework/test_stores.py src/py/tests/unit/framework/test_kv_stores.py src/py/tests/unit/framework/security/test_refresh_tokens.py -q --tb=short
```

## Acceptance Criteria

- [ ] `framework/stores.py` delegates all L1 LRU, TTL, RESP3 invalidation, and `SCAN`/`UNLINK` work to `AsyncCacheStore` (`cache/_async.py`) and `ttl_milliseconds` (`cache/_backends.py`).
- [ ] `BaseKeyValueStore._entries` returns `self._cache.l1_snapshot()`, `_l1_cache` and `_lock` are removed, and all `test_stores.py` assertions (including line 188) pass against `_entries`.
- [ ] Zero duplicated `OrderedDict`, `threading.Lock`, or raw `SCAN`/`UNLINK` loops remain in `framework/stores.py`.
- [ ] `ruff`, `mypy`, `test_stores.py`, `test_kv_stores.py`, and `test_refresh_tokens.py` pass cleanly.
