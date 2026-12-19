---
type: Task
id: "ch07:t05"
chapter_id: ch07-subdomains-storage-cache-embeddings
title: "Stripe KV security locks, bound Memory*Store pruning, and cache AESGCM"
description: "Cache AESGCM ciphers in AESGCMSecretProtector, replace global asyncio.Lock held across remote RTTs in KVRateLimitStore/KVRefreshTokenStore/FixedWindowOperationRateLimiter, eliminate O(N) full-table pruning in five Memory*Stores, and trim security boilerplate."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch05:t04"
read_set:
  - src/py/vertebra/framework/security/crypto.py
  - src/py/vertebra/framework/security/sessions.py
  - src/py/vertebra/framework/security/rate_limit.py
  - src/py/vertebra/framework/security/operations.py
  - src/py/vertebra/framework/security/_refresh_stores.py
  - src/py/vertebra/framework/security/revocation.py
  - src/py/vertebra/framework/security/step_up.py
files:
  - src/py/vertebra/framework/security/crypto.py
  - src/py/vertebra/framework/security/sessions.py
  - src/py/vertebra/framework/security/rate_limit.py
  - src/py/vertebra/framework/security/operations.py
  - src/py/vertebra/framework/security/_refresh_stores.py
  - src/py/vertebra/framework/security/revocation.py
  - src/py/vertebra/framework/security/step_up.py
tests:
  - src/py/tests/unit/framework/security/test_rate_limit.py
  - src/py/tests/unit/framework/security/test_refresh_tokens.py
  - src/py/tests/unit/framework/security/test_crypto_events_revocation_operations.py
  - src/py/tests/unit/framework/test_server_side_sessions.py
estimated_loc: -670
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
  - id: sec-crypto
    resource: repo:src/py/vertebra/framework/security/crypto.py::AESGCMSecretProtector
    title: "Per-call AESGCM cipher instantiation on protect and unprotect"
  - id: sec-rate-limit
    resource: repo:src/py/vertebra/framework/security/rate_limit.py::KVRateLimitStore
    title: "Single global asyncio.Lock held across remote store RTTs and O(N) memory eviction"
  - id: sec-ops
    resource: repo:src/py/vertebra/framework/security/operations.py::FixedWindowOperationRateLimiter
    title: "Global asyncio.Lock serializing all client and subject operation buckets"
  - id: sec-refresh
    resource: repo:src/py/vertebra/framework/security/_refresh_stores.py::KVRefreshTokenStore
    title: "Global asyncio.Lock held across 2-10 remote KV RTTs on create/rotate"
  - id: sec-sessions
    resource: repo:src/py/vertebra/framework/security/sessions.py::MemorySessionStore
    title: "O(N) full-table _prune_locked scans on every store mutation"
  - id: sec-revocation
    resource: repo:src/py/vertebra/framework/security/revocation.py::MemoryAccessTokenRevocationStore
    title: "O(N) full-table _prune_locked scan on every revoke call"
  - id: sec-stepup
    resource: repo:src/py/vertebra/framework/security/step_up.py::MemoryStepUpStore
    title: "O(N) full-table _prune_locked scan on every issue call"
tags:
  - security
  - rate-limit
  - sessions
  - crypto
  - concurrency
---

# ch07:t05 — Stripe KV security locks, bound Memory*Store pruning, and cache AESGCM

## Objective & Scope Boundary

Remove process-wide async lock bottlenecks across remote KV security stores, replace O(N) full-table scans under lock in five in-memory security stores, cache `AESGCM` cipher instances, and trim repeated validation/store plumbing (`~-670` LOC, completing the `-1,090` LOC `framework/security/` reduction with `t04`).

- **`AESGCMSecretProtector`** (`crypto.py`)[^sec-crypto]:
  - Pre-instantiate and cache `AESGCM(entry.key)` per `key_version` inside `__init__` (stored in `_ciphers: dict[str, Any]` plus `_active_cipher`) instead of allocating a new `AESGCM` object on every `protect()` and `unprotect()`.
- **Eliminate single global `asyncio.Lock` held across remote RTTs** (`rate_limit.py`, `operations.py`, `_refresh_stores.py`, `sessions.py`)[^sec-rate-limit][^sec-ops][^sec-refresh]:
  - Replace the single instance-wide `self._lock = asyncio.Lock()` in `KVRateLimitStore`, `FixedWindowOperationRateLimiter`, `KVRefreshTokenStore`, and `KVSessionStore` helpers with a loop-safe striped/per-key async lock pool (for example, 64–256 striped locks per `AbstractEventLoop` via `WeakKeyDictionary` or reference-counted per-key locks keyed by `storage_key` / `family_id` / `subject`, taking care to acquire locks in deterministic canonical order when locking multiple keys such as client + subject buckets or subject + family).
  - In `KVRefreshTokenStore.rotate()`, when `self._store` implements `AtomicKeyValueStoreProtocol` with atomic `set_if_absent`, lock only by `family_id` (not globally across all users) so concurrent users rotate in parallel without head-of-line blocking.
  - In `FixedWindowOperationRateLimiter.acquire()`, charge client and subject buckets under their respective per-key/striped locks (sorted deterministically to prevent deadlock) rather than one global lock.
- **Eliminate O(N) full-table pruning under lock in 5 `Memory*Store`s** (`sessions.py`, `revocation.py`, `rate_limit.py`, `step_up.py`, `_refresh_stores.py`)[^sec-sessions][^sec-revocation][^sec-stepup]:
  - `MemorySessionStore`, `MemoryAccessTokenRevocationStore`, `MemoryRateLimitStore`, `MemoryStepUpStore`, and `MemoryRefreshTokenStore`: maintain a min-heap (`heapq`) of `(expires_at, key)` entries (or lazy-expiration on read plus bounded amortized pop of expired heap heads, capped per write, plus full drain only when `max_entries`/`max_keys` is hit or explicit `purge_expired()` is called).
  - Never scan the entire dictionary under `self._lock` on routine `create()`/`revoke()`/`issue()`/`hit()` writes.
- **Non-breaking security store consolidation**: Deduplicate repeated `_is_strict_text`, `_aware_utc`, `_utc_now`, and SQLSpec table-store factory lookup helpers across `sessions.py`, `rate_limit.py`, `operations.py`, `_refresh_stores.py`, `revocation.py`, and `step_up.py`.

Out of scope: `plugin/{core,mechanisms}.py`, `principal.py`, `jwt.py`, `headers.py`, `csrf.py`, `surface.py`, `policy.py` (`t04`), and `SQLSpecRateLimitStore` in `src/py/vertebra/framework/security/rate_limit.py` (owned by `ch05:t04`). This task declares `"ch05:t04"` in `depends_on` to serialize edits on `rate_limit.py` and modifies only `KVRateLimitStore`, `MemoryRateLimitStore`, and shared non-SQLSpec helpers while preserving `SQLSpecRateLimitStore`'s pre-formatted SQL and `select_value` changes intact.

## Bounded Read Manifest

- `src/py/vertebra/framework/security/crypto.py`
- `src/py/vertebra/framework/security/sessions.py`
- `src/py/vertebra/framework/security/rate_limit.py`
- `src/py/vertebra/framework/security/operations.py`
- `src/py/vertebra/framework/security/_refresh_stores.py`
- `src/py/vertebra/framework/security/revocation.py`
- `src/py/vertebra/framework/security/step_up.py`

## Contracts & Edge Cases

- **Atomicity preserved per key/family**: Concurrent `hit()` calls for the same key in `KVRateLimitStore`, concurrent `acquire()` calls for the same `(operation, bucket)` in `FixedWindowOperationRateLimiter`, and concurrent `rotate()` / `revoke_family()` calls for the same `family_id` in `KVRefreshTokenStore` remain strictly serialized, while disjoint keys/families run concurrently across remote RTTs.
- **Multi-loop safety**: Striped/per-key locks live in a `WeakKeyDictionary[asyncio.AbstractEventLoop, ...]` so reusing a store across multiple `asyncio.run()` calls never raises loop-mismatch errors.
- **Strict capacity semantics**: In `MemoryAccessTokenRevocationStore` (when `max_entries` is set) and `MemoryRateLimitStore` (`max_keys`), when capacity is reached, drain all currently expired heap entries before raising `RuntimeError` or evicting the earliest-expiring live bucket, matching existing capacity test contracts.
- **Stale heap entry tolerance**: When a key's expiry is extended or the key is deleted early, stale `(old_expiry, key)` heap entries are skipped lazily when popped and compacted if heap length exceeds `2 * len(entries) + 64`.
- **`AESGCMSecretProtector` thread safety**: `cryptography`'s `AESGCM` instance is stateless across `encrypt`/`decrypt` calls with fresh nonces; caching one instance per key version is safe under free-threaded `3.14t`/`3.15t`.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
|---|---|---|
| Concurrent disjoint KV rate limits | Two concurrent `KVRateLimitStore.hit("k1")` and `hit("k2")` on an async store with barrier/delay | Both execute concurrently rather than serializing behind one global lock; same-key calls still serialize accurately |
| Concurrent disjoint refresh rotations | Two concurrent `KVRefreshTokenStore.rotate()` on distinct `family_id`s with delayed store | Rotations overlap in flight; replay on same token still triggers `REPLAY_DETECTED` and revokes family |
| Concurrent `FixedWindowOperationRateLimiter` | Disjoint client/subject pairs vs identical client/subject pair | Disjoint pairs run concurrently; identical pair enforces exact fixed-window limit |
| Bounded O(log N) memory store pruning | Insert 5,000 entries into each of the 5 `Memory*Store` classes and mutate | Routine mutations pop only expired heap heads instead of scanning all 5,000 items; `purge_expired()` still returns exact pruned count |
| Cached `AESGCM` cipher | `protect()` and `unprotect()` 100 times with spied `AESGCM` constructor | `AESGCM` constructed once per key version at `__init__`; AAD tampering still raises `InvalidTag` |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/security/crypto.py src/py/vertebra/framework/security/sessions.py src/py/vertebra/framework/security/rate_limit.py src/py/vertebra/framework/security/operations.py src/py/vertebra/framework/security/_refresh_stores.py src/py/vertebra/framework/security/revocation.py src/py/vertebra/framework/security/step_up.py
uv run --no-sync mypy src/py/vertebra/framework/security/crypto.py src/py/vertebra/framework/security/sessions.py src/py/vertebra/framework/security/rate_limit.py src/py/vertebra/framework/security/operations.py src/py/vertebra/framework/security/_refresh_stores.py src/py/vertebra/framework/security/revocation.py src/py/vertebra/framework/security/step_up.py
uv run --no-sync pytest src/py/tests/unit/framework/security/test_rate_limit.py src/py/tests/unit/framework/security/test_refresh_tokens.py src/py/tests/unit/framework/security/test_crypto_events_revocation_operations.py src/py/tests/unit/framework/test_server_side_sessions.py -q --tb=short
```

## Acceptance Criteria

- [ ] `AESGCMSecretProtector` caches `AESGCM` cipher objects per key version in `__init__`.
- [ ] `KVRateLimitStore`, `KVRefreshTokenStore`, and `FixedWindowOperationRateLimiter` no longer hold a single global `asyncio.Lock` across remote RTTs and work across multiple event loops.
- [ ] All five `Memory*Store` classes eliminate per-write O(N) full-table scans under lock while preserving exact capacity and `purge_expired()` semantics.
- [ ] Combined with `t04`, `framework/security/` achieves ~`-1,090` non-breaking LOC reduction.
- [ ] Ruff, Mypy, and all 4 security store test suites pass.

[^sec-crypto]: `repo:src/py/vertebra/framework/security/crypto.py::AESGCMSecretProtector`
[^sec-rate-limit]: `repo:src/py/vertebra/framework/security/rate_limit.py::KVRateLimitStore`
[^sec-ops]: `repo:src/py/vertebra/framework/security/operations.py::FixedWindowOperationRateLimiter`
[^sec-refresh]: `repo:src/py/vertebra/framework/security/_refresh_stores.py::KVRefreshTokenStore`
[^sec-sessions]: `repo:src/py/vertebra/framework/security/sessions.py::MemorySessionStore`
[^sec-revocation]: `repo:src/py/vertebra/framework/security/revocation.py::MemoryAccessTokenRevocationStore`
[^sec-stepup]: `repo:src/py/vertebra/framework/security/step_up.py::MemoryStepUpStore`
