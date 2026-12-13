---
type: Task
id: "ch05:t16"
chapter_id: ch05-dead-code-and-dedup
title: "Delegate Litestar _AsyncCacheStoreAdapter onto public AsyncCacheStore APIs"
description: "Refactor _AsyncCacheStoreAdapter in src/py/vertebra/extensions/litestar/store.py to use public AsyncCacheStore APIs (from_driver, driver, remaining_ttl, get_and_renew, invalidate_l1) and shared ttl_milliseconds, removing all private AsyncCacheStore attribute pokes while preserving url/l1_url/shm:// and ADR-005 _ObjectKVStoreImpl."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch05:t14"
read_set:
  - "src/py/vertebra/cache/_async.py:90-240"
  - "src/py/vertebra/extensions/litestar/store.py:130-385"
  - "src/py/vertebra/extensions/litestar/store.py:455-555"
  - "src/py/tests/unit/extensions/litestar/test_plugin.py:585-740"
  - "src/py/tests/unit/extensions/litestar/test_plugin.py:825-860"
files:
  - src/py/vertebra/extensions/litestar/store.py
tests:
  - src/py/tests/unit/extensions/litestar/test_plugin.py
estimated_loc: 110
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: c99a7e6c
sources:
  - id: litestar-store
    resource: "repo:src/py/vertebra/extensions/litestar/store.py::_AsyncCacheStoreAdapter"
    title: "Litestar store adapters and ObjectKVStore"
  - id: cache-async
    resource: "repo:src/py/vertebra/cache/_async.py::AsyncCacheStore"
    title: "Framework-neutral AsyncCacheStore public KV seam"
tags:
  - kv-stores
  - litestar
  - deduplication
---

# ch05:t16 — Delegate `src/py/vertebra/extensions/litestar/store.py::_AsyncCacheStoreAdapter` onto Public `AsyncCacheStore` APIs

## Objective & Scope Boundary

Eliminate every private-attribute poke into `AsyncCacheStore` (`_state`, `_driver`, `_l1`, `_scheme`) and duplicated TTL/invalidation helpers inside `_AsyncCacheStoreAdapter` in `src/py/vertebra/extensions/litestar/store.py` by delegating onto the public `AsyncCacheStore` seam (`from_driver`, `driver`, `remaining_ttl`, `get_and_renew`, `invalidate_l1`) and shared `ttl_milliseconds` added in `ch05:t14`[^litestar-store][^cache-async].

Preserve `url` and `l1_url` (`shm://`) support for `_AsyncCacheStoreAdapter` and `_ResponseCacheStoreImpl`, keep `_ObjectKVStoreImpl`'s ~84-LOC ADR-005 implementation completely intact (key layout `vertebra-store/~{hex}`, integer-ms `VTBSTORE\x01` envelope + `vertebra-expires-at-ms`, nonpositive-TTL immediate expiry, and module `time.time` clock), and preserve every public export in `__all__` (`MemoryStore`, `ObjectKVStore`, `ObjectStoreFileSystemAdapter`, `RedisStore`, `ResponseCacheStore`, `ValkeyStore`, `swap_response_cache_store`), Litestar `Store` host binding via `make_host_binder`, and `with_namespace` child isolation.

## Bounded Read Manifest

- `src/py/vertebra/cache/_async.py:90-240` — Public `AsyncCacheStore.from_driver`, `driver`, `remaining_ttl`, `get_and_renew`, and `invalidate_l1` added in `ch05:t14`.
- `src/py/vertebra/extensions/litestar/store.py:130-385` and `455-555` — `_AsyncCacheStoreAdapter`, `_MemoryStoreImpl`, `_ResponseCacheStoreImpl`, `_ObjectKVStoreImpl`, and `_resolve_object_store`.
- `src/py/tests/unit/extensions/litestar/test_plugin.py:585-740` and `825-860` — `ObjectKVStore` ADR-005 tests, `MemoryStore`, `ValkeyStore`, `RedisStore`, `ResponseCacheStore`, and `%25`/`~` key preservation tests.

## Contracts & Edge Cases

- **`_AsyncCacheStoreAdapter`**:
  - When `driver is not None`: initialize `self._cache = AsyncCacheStore.from_driver(driver, key_prefix=f"{self._key_prefix}:", capacity=capacity, client_tracking=client_tracking)` (which attaches L1 memory and invalidation listeners without poking private attributes).
  - When `driver is None`: initialize `self._cache = AsyncCacheStore(url, l1_url=l1_url, capacity=capacity, key_prefix=f"{self._key_prefix}:")` (preserving `memory://`, `shm://`, `valkey(s)://`, `redis(s)://`, and `l1_url` for `_ResponseCacheStoreImpl` and callers) and if `self._client_tracking and self._cache.driver is not None and hasattr(self._cache.driver, "add_invalidation_listener")`, register `self._cache.driver.add_invalidation_listener(self._cache.invalidate_l1)`.
  - Expose `@property def driver(self) -> Any: return self._cache.driver`.
  - Delegate `get(key, renew_for=renew_for)` to `self._cache.get_and_renew(key, renew_for=ttl_s, renew_only_expiring=True)` (preserving Litestar's contract that non-expiring keys are not given an expiry on `get(..., renew_for=...)`).
  - Delegate `expires_in(key)` to `remaining = await self._cache.remaining_ttl(key)` (`None if remaining is None else max(0, int(remaining))`), reuse `ttl_milliseconds` from `vertebra.cache._backends`, and delegate `set`, `delete`, `delete_all`, `exists`, `set_many`, `get_many`, and `close` directly to `self._cache`.
  - Delete `_remaining_ttl_seconds`, `_ttl_milliseconds`, `_on_driver_invalidate`, and ALL private `self._cache._state`, `_driver`, `_l1`, and `_scheme` accesses.
  - `with_namespace(namespace)` preserves `url` and `l1_url` when `driver is None` (or shares `self.driver` via `from_driver` when `driver is not None`) with prefix `f"{self._key_prefix}:{clean_ns}"`.
- **`_ObjectKVStoreImpl` & `_ResponseCacheStoreImpl`**:
  - Keep `_ObjectKVStoreImpl` (lines 461-545) intact so ADR-005 object keys (`"vertebra-store/~74746c"`), integer-millisecond deadlines (`b"VTBSTORE\x01" + encode_msgpack_bytes((1002000, b"payload"))`), `vertebra-expires-at-ms`, immediate expiry for `expires_in <= 0` (`0`, `-1`, `timedelta(microseconds=-1)`), and `monkeypatch.setattr("vertebra.extensions.litestar.store.time.time", ...)` pass unchanged in `src/py/tests/unit/extensions/litestar/test_plugin.py:661-729`.
  - Keep `_ResponseCacheStoreImpl`, `ObjectStoreFileSystemAdapter`, and `swap_response_cache_store` intact.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Litestar `MemoryStore`, `ValkeyStore`, `RedisStore`, `ResponseCacheStore`, `ObjectKVStore` | `src/py/tests/unit/extensions/litestar/test_plugin.py` | All store TTL, `renew_for`, `with_namespace`, `delete_all`, `shm://` response cache, ADR-005 `ObjectKVStore` envelope/immediate-expiry/clock tests, and `%25`/`~` literal key tests pass unchanged. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/litestar/store.py
uv run --no-sync mypy src/py/vertebra/extensions/litestar/store.py
uv run --no-sync pytest src/py/tests/unit/extensions/litestar/test_plugin.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero accesses to private `self._cache._state`, `_driver`, `_l1`, or `_scheme` remain in `extensions/litestar/store.py`.
- [ ] `_AsyncCacheStoreAdapter` preserves `url` and `l1_url` (`shm://`) and delegates injected drivers, `remaining_ttl`, `get_and_renew`, and invalidation to public `AsyncCacheStore` methods.
- [ ] `_ObjectKVStoreImpl` ADR-005 tests (`src/py/tests/unit/extensions/litestar/test_plugin.py:661-729`), `ruff`, and `mypy` pass unchanged.

## Notes & Discoveries

Expose url and l1_url on the Litestar memory and response cache constructors to make the existing adapter options usable, including in child namespaces.
