---
type: Task
id: "ch10:t01"
chapter_id: ch10-framework-server-security-storage
title: "Support shared vertebra.cache URLs for default rate-limit buckets (#513)"
description: "Add RateLimitConfig.store_url, CacheRateLimitStore backed by AsyncCacheStore, and SecurityPlugin resolution so default rate-limit buckets share quotas across workers."
worksheet_format: full
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/framework/security/config.py:108-167"
  - "src/py/vertebra/framework/security/rate_limit.py:227-350"
  - "src/py/vertebra/framework/security/plugin/core.py:208-217"
  - "src/py/vertebra/framework/security/plugin/core.py:467-499"
  - "src/py/vertebra/cache/_async.py:45-98"
  - "src/py/vertebra/cache/_async.py:333-348"
files:
  - src/py/vertebra/framework/security/config.py
  - src/py/vertebra/framework/security/rate_limit.py
  - src/py/vertebra/framework/security/plugin/core.py
tests:
  - src/py/tests/unit/framework/security/test_rate_limit.py
  - src/py/tests/unit/framework/security/test_config.py
estimated_loc: 145
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ca739c62e
sources:
  - id: rl-config
    resource: "repo:src/py/vertebra/framework/security/config.py::RateLimitConfig"
    title: "RateLimitConfig struct and validation"
  - id: rl-store
    resource: "repo:src/py/vertebra/framework/security/rate_limit.py::RateLimitStore"
    title: "RateLimitStore protocol and store implementations"
  - id: sec-plugin
    resource: "repo:src/py/vertebra/framework/security/plugin/core.py::SecurityPlugin"
    title: "SecurityPlugin rate-limit guard wiring"
tags:
  - security
  - rate-limit
  - cache
  - issue-513
completed_at: 2026-12-17T00:54:30Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve GitHub issue `#513` by supporting `vertebra.cache` URLs (`shm://`, `redis://`, `valkey://`, `memory://`) as shared default rate-limit buckets across multi-worker deployments[^rl-config][^rl-store].

Scope boundaries:
- Do not modify `CsrfConfig`, `CsrfMiddleware`, or CSRF guards (owned by `ch10:t02`).
- Do not edit `plugin-limitations.md` (`ch12` owns shared knowledge chapters; record the resolved limitation note for `ch12`).
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/framework/security/config.py:108-167` — `RateLimitConfig` fields and `__post_init__`[^rl-config]
- `src/py/vertebra/framework/security/rate_limit.py:227-350` — `RateLimitStore`, `MemoryRateLimitStore`, `KVRateLimitStore`[^rl-store]
- `src/py/vertebra/framework/security/plugin/core.py:208-217`, `467-499` — `SecurityPlugin.__init__` rate-limiter construction and `SecurityPlugin.on_app_init` rate-limit branch[^sec-plugin]
- `src/py/vertebra/cache/_async.py:45-98`, `333-348` — `AsyncCacheStore` URL initialization and atomic `incr`

## Symbol & Signature Contracts

1. **`RateLimitConfig` (`src/py/vertebra/framework/security/config.py`)**:
   - Add `store_url: str | None = None` and `store_key_prefix: str = "vertebra:rate_limit"`.
   - In `__post_init__`, reject setting both `store is not None` and `store_url is not None` with `ImproperConfigurationError`, and reject empty/whitespace `store_url` or `store_key_prefix`.
2. **`CacheRateLimitStore` (`src/py/vertebra/framework/security/rate_limit.py`)**:
   - Implement `CacheRateLimitStore(url: str | AsyncCacheStore = "memory://", *, key_prefix: str = "vertebra:rate_limit", clock: Callable[[], float] | None = None)` conforming to `RateLimitStore` (`hit(key, *, limit, window_seconds, cost=1) -> RateLimitDecision`) plus `aclose()`.
   - Use fixed-window hashed bucket keys (`_hashed_bucket_key(prefix, slot, key)`) and `AsyncCacheStore.incr(bucket_key, cost)` combined with `touch(bucket_key, ttl=ttl)` when initialized (`count == cost`) so `shm://`, `redis://`, `valkey://`, and `memory://` share atomic per-window counters across workers without lost increments.
   - Add helper `resolve_rate_limit_store(config: RateLimitConfig) -> tuple[RateLimitStore | None, bool]` returning `(store, owns_store)`.
3. **`SecurityPlugin` (`src/py/vertebra/framework/security/plugin/core.py`)**:
   - In `__init__` / `on_app_init`, resolve `rl_cfg.store` or `CacheRateLimitStore(rl_cfg.store_url, key_prefix=rl_cfg.store_key_prefix)` when `store_url` is set, register `RateLimitStore` in `app_config.state["rate_limit_store"]` and DI, and close owned `CacheRateLimitStore` instances on `app_config.on_shutdown`.

## Edge Cases & Error Semantics

- **Mutual exclusion**: Providing both `RateLimitConfig(store=..., store_url=...)` raises `ImproperConfigurationError`.
- **Window rollover**: When `incr` returns `count == cost` (new bucket) or `remaining_ttl(bucket_key) is None`, apply `touch(bucket_key, ttl=ttl)` so stale buckets never linger indefinitely without expiry.
- **Shutdown cleanup**: Two `SecurityPlugin` instances pointing at the same `shm://` URL share the underlying SHM segment via `AsyncCacheStore` without unlinking sibling workers' active segment on close.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/framework/security/test_config.py`**:
  - Verify `RateLimitConfig(store_url="shm://default")` validation and `ImproperConfigurationError` when both `store` and `store_url` or blank `store_url` are passed.
- **`src/py/tests/unit/framework/security/test_rate_limit.py`**:
  - Add `@pytest.mark.parametrize` tests over `"memory://"` and `"shm://..."` URLs verifying two separate `CacheRateLimitStore` / `SecurityPlugin` instances sharing the same URL enforce combined quotas accurately, reset after window expiration, and clean up via `aclose()`.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/framework/security/config.py src/py/vertebra/framework/security/rate_limit.py src/py/vertebra/framework/security/plugin/core.py src/py/tests/unit/framework/security/test_rate_limit.py src/py/tests/unit/framework/security/test_config.py`
- `uv run --no-sync mypy src/py/vertebra/framework/security/config.py src/py/vertebra/framework/security/rate_limit.py src/py/vertebra/framework/security/plugin/core.py`
- `uv run --no-sync pytest src/py/tests/unit/framework/security/test_rate_limit.py src/py/tests/unit/framework/security/test_config.py -q --tb=short`

## Acceptance Criteria

- Two rate-limiter instances sharing a `vertebra.cache` URL (`memory://` or `shm://`) enforce combined quotas atomically.
- `RateLimitConfig` validates `store_url` and `store` mutual exclusion cleanly.
- Owned cache stores close cleanly during application shutdown.

## Notes & Discoveries

- Note for `ch12` (`#529`): Update `.agents/bundles/knowledge/domains/framework/plugin-limitations.md` to document `RateLimitConfig.store_url` shared default buckets alongside `RateLimitStore`.
- Verified `CacheRateLimitStore` and `SecurityPlugin` `store_url` paths over `memory://` and `shm://`; live `redis://` and `valkey://` servers were not exercised in unit tests (per chapter non-goals).
- Note: `test_plugin.py::test_security_plugin_token_cookies_properties_di_and_lazy_config_imports` currently fails on `sessions.py` importing `vertebra.framework.stores` (`ch10:t03` scope); `rate_limit.py` itself does not import `vertebra.framework.stores`.
