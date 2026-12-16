---
type: Task
id: "ch08:t29"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Follow Rust SHM invalidation ring in SyncCacheStore and AsyncCacheStore L1 caches (#497)"
description: "Attach LeaseBroker invalidation transport and drain SharedCache.drain_invalidations on L1 lookups so cross-handle writes, deletes, prefix deletes, and clears evict stale L1 entries."
worksheet_format: full
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch08:t28"
read_set:
  - "src/rs/vertebra-core/src/broker/cache/ops.rs:10-35"
  - "src/rs/vertebra-core/src/broker/cache/ops.rs:885-935"
  - "src/py/vertebra/cache/_sync.py:125-170"
  - "src/py/vertebra/cache/_sync.py:299-425"
  - "src/py/vertebra/cache/_async.py:190-210"
  - "src/py/vertebra/cache/backends.py:504-565"
  - "src/py/tests/unit/cache/test_cache.py:470-530"
files:
  - src/rs/vertebra-core/src/broker/cache/ops.rs
  - src/py/vertebra/cache/_sync.py
  - src/py/vertebra/cache/_async.py
  - src/py/vertebra/cache/backends.py
tests:
  - src/py/tests/unit/cache/test_cache.py
estimated_loc: 185
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6b7e9f984
sources:
  - id: cache-sync
    resource: "repo:src/py/vertebra/cache/_sync.py::SyncCacheStore"
    title: "Synchronous cache store L1/L2 routing"
  - id: cache-async
    resource: "repo:src/py/vertebra/cache/_async.py::AsyncCacheStore"
    title: "Asynchronous cache store L1/L2 routing"
  - id: cache-backends
    resource: "repo:src/py/vertebra/cache/backends.py::_BaseSharedBackend"
    title: "SharedCache SHM backend operations"
tags:
  - cache
  - shm
  - invalidation
  - issue-497
completed_at: 2026-12-16T22:59:27Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve GitHub issue `#497` by wiring `SyncCacheStore` and `AsyncCacheStore` L1 caches layered over `shm://` (or using `shm://` L1) to subscribe to and drain `SharedCache.drain_invalidations()` so mutations (`set`, `add`, `delete`, `incr`, `delete_prefix`, `clear`) in one `shm://` handle evict stale local L1 entries in sibling handles[^cache-sync][^cache-async][^cache-backends].

Scope boundaries:
- Rebuild `_vertebra` via `make dev-ext EXT=core` after editing `src/rs/vertebra-core/src/broker/cache/ops.rs` before running `pytest`.
- Respect package layer ordering in `test_import_boundaries.py`: `vertebra.cache` (rank 4) may import `vertebra.db.registry` (rank 3) and `vertebra._vertebra` (rank 0), and must never import `framework`, `server`, or `extensions`.
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/rs/vertebra-core/src/broker/cache/ops.rs:10-35` — `SharedCache::publish_invalidation` and `drain_invalidations`
- `src/rs/vertebra-core/src/broker/cache/ops.rs:885-935` — `SharedCache::invalidate_prefix` and `clear`
- `src/py/vertebra/cache/_sync.py:125-170` — `_BaseCacheStore._init_common` `SharedCache` construction[^cache-sync]
- `src/py/vertebra/cache/_sync.py:299-425` — `SyncCacheStore` `get`, `set`, `delete`, `has`, `get_many`, `delete_prefix`[^cache-sync]
- `src/py/vertebra/cache/_async.py:190-210` — `AsyncCacheStore.invalidate_l1`[^cache-async]
- `src/py/vertebra/cache/backends.py:504-565` — `_BaseSharedBackend` SHM operations[^cache-backends]
- `src/py/tests/unit/cache/test_cache.py:470-530` — SHM cache L1/L2 tests

## Symbol & Signature Contracts

1. **`src/rs/vertebra-core/src/broker/cache/ops.rs`**:
   - Keep exact-key invalidations (`set`, `add`, `delete`, `incr`) publishing raw key bytes on `vtb:cache:inv`, and keep `SharedCache::clear()` publishing `b""`.
   - In `SharedCache::invalidate_prefix(prefix)`, tag prefix invalidation frames with a leading `0xFF` sentinel byte (`[0xFF, ..prefix]`, capped to `CHAN_MAX_PAYLOAD_BYTES`, impossible in valid UTF-8 cache keys) so `set("user:")` and `invalidate_prefix("user:")` emit distinct wire frames on `vtb:cache:inv`.
2. **`src/py/vertebra/cache/_sync.py` & `src/py/vertebra/cache/_async.py`**:
   - Accept optional `broker: LeaseBroker | None = None` on `SyncCacheStore` and `AsyncCacheStore` (and when `scheme == "shm"` with `l1_url is not None` — or whenever `self._shm is not None` — attach `broker or DatabaseRegistry.default_broker()` via `self._shm.attach_lease_table(...)`).
   - Add `_sync_shm_invalidations(self) -> None` (called before `self._l1` reads in `get`, `has`, `get_many` and exposed on `SyncCacheStore`/`AsyncCacheStore`):
     - Drain frames from `self._shm.drain_invalidations()` (handling both cross-process SHM invalidation frames and an in-process weakref sibling fanout per `(shm_name, key_prefix)` so a handle in the same process never starves sibling handles when draining the destructive SHM channel ring).
     - Handle frame types unambiguously: `b""` calls `self._l1.clear()`; a frame starting with `b"\xff"` strips the leading sentinel to `raw_prefix` and calls `self._l1.clear()` when `raw_prefix == self._shm_ns_prefix` (emitted by `_BaseSharedBackend._clear_sync` calling `invalidate_prefix(self._ns_prefix)`), or strips `self._shm_ns_prefix` and calls `self._l1.delete_prefix(logical_prefix)` when `raw_prefix.startswith(self._shm_ns_prefix)`; any other frame starting with `self._shm_ns_prefix` strips the namespace prefix and evicts the exact key via `self._l1.delete(logical_key)`.
   - Add `invalidate_l1` on `SyncCacheStore` (matching `AsyncCacheStore.invalidate_l1`) and close/unregister weakref listeners in `close()` / `aclose()`.
3. **`src/py/vertebra/cache/backends.py`**:
   - Expose `drain_invalidations(self, max_frames: int = 64) -> list[bytes]` and `attach_lease_table(self, broker: LeaseBroker) -> None` helpers on `_BaseSharedBackend` so stores invoke the shared backend cleanly.

## Edge Cases & Error Semantics

- **Cross-process and in-process sibling handles**: A write or delete in handle A must evict handle B's L1 cache even if handle A reads its own cache first. Keep an in-process weakref fanout so sibling handles in the same process do not consume each other's SHM frames, while cross-process handles read from `self._shm.drain_invalidations()`.
- **Prefix isolation**: `ns-a:` writes must not evict `ns-b:` L1 keys sharing the same SHM segment.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/cache/test_cache.py`**:
  - Add `@pytest.mark.parametrize("mode", ["sync", "async"])` tests verifying that when two `SyncCacheStore`/`AsyncCacheStore` handles open the same `shm://` segment with `l1_url="memory://"`, `set`, `delete`, `delete_prefix`, and `clear` in handle A automatically evict stale L1 entries in handle B on lookup (`get`, `has`, `get_many`), while leaving other namespaces untouched.

## Verification

- `(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-core --all-targets -- -D warnings)`
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core`
- `make dev-ext EXT=core`
- `uv run --no-sync ruff check src/py/vertebra/cache/_sync.py src/py/vertebra/cache/_async.py src/py/vertebra/cache/backends.py src/py/tests/unit/cache/test_cache.py`
- `uv run --no-sync mypy src/py/vertebra/cache/_sync.py src/py/vertebra/cache/_async.py src/py/vertebra/cache/backends.py`
- `uv run --no-sync pytest src/py/tests/unit/cache/test_cache.py src/py/tests/unit/test_import_boundaries.py -q --tb=short`

## Acceptance Criteria

- `SyncCacheStore` and `AsyncCacheStore` L1 caches observe SHM invalidations from sibling handles across `set`, `delete`, `delete_prefix`, and `clear`.
- Import boundaries, Ruff, Mypy, and `test_cache.py` pass.

## Notes & Discoveries

- Keeping `vertebra.cache` imports below `framework` (`db.registry` is rank 3, `cache` is rank 4) preserves `test_import_boundaries.py`.
- `DatabaseRegistry.default_broker()` can be monkeypatched to `None` in isolated unit tests, so `_init_common` guards `attach_lease_table` on `self._broker is not None`.
- Because `vtb:cache:inv` is a single destructive channel on the `LeaseBroker` table, `_fanout_shm_frames_locked` forwards drained frames to any live sibling handle sharing `self._broker` or `self._shm_name` (not only matching `(shm_name, key_prefix)`), preventing a sibling in another namespace from starving same-segment handles when draining.
- `test_import_boundaries.py::test_underscore_modules_private_to_directory` currently reports a pre-existing violation in `src/py/vertebra/extensions/alchemy/cache.py:28` (outside `ch08:t29` scope); all cache and layer-ordering boundary tests pass.
