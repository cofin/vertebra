---
type: Task
id: "ch03-data-plane:t14"
chapter_id: ch03-data-plane
title: "Replace sync cache backend chains with classes"
description: "Move SyncCacheStore per-backend branches into memory, SHM, RESP, and object-store backend classes in cache/_backends.py, removing 35 dispatch chains and 8 narrowing asserts."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch03-data-plane:t13"
read_set:
  - "src/py/vertebra/cache/_sync.py::_BaseCacheStore"
  - "src/py/vertebra/cache/_sync.py::SyncCacheStore"
  - "src/py/vertebra/cache/_memory.py"
  - "src/py/vertebra/cache/_keys.py"
files:
  - src/py/vertebra/cache/_sync.py
  - src/py/vertebra/cache/_backends.py
tests:
  - src/py/tests/unit/framework/test_cache_store.py
  - src/py/tests/unit/extensions/test_alchemy_cache_backend.py
estimated_loc: 700
plan_revision: 1
plan_commit: 83450587
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md
    title: "Scout audit: Broker, Drivers, Dialers, Cache, and Storage"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements R1-R9 and Owner Approval Register"
  - id: cache-sync
    resource: src/py/vertebra/cache/_sync.py
    title: "Sync cache store"
tags:
  - cache
  - duplication
  - hot-path
---

# Replace sync cache backend chains with classes

## Objective & Scope Boundary

`SyncCacheStore` routes four backends through 35 `if self._shm/_driver/_store is not None` chains[^scout][^cache-sync]. Give each backend its own class. Class: `equivalent`. Cache reads may sit on request paths, so run `make bench-micro` before and after.

## Bounded Read Manifest

- `_BaseCacheStore.__init__` and its backend selection, including the seven function-local imports (the only ones in this chapter's scope).
- Every `SyncCacheStore` public method and its backend branches.
- `cache/_sync.py` asserts (8).

## Contracts & Edge Cases

- `cache/_backends.py` defines `_SyncMemoryBackend`, `_SyncShmBackend`, `_SyncRespBackend`, and `_SyncObjectBackend`. Each implements the same private method set that `SyncCacheStore` needs (`get`, `set`, `delete`, `incr`, `append_capped`, `read_capped`, `clear`, `stats`, and the rest present today).
- `SyncCacheStore` holds `self._backend` and each public method delegates in one line. Key-prefix handling and argument validation stay in `SyncCacheStore`; they are the public boundary.
- The narrowing asserts go, because each backend holds a non-optional handle.
- Keep backend selection function-local imports only where the import is an optional third-party or companion module; move others to module top.
- Do not merge with the async twin; `t15` builds async backends separately.
- If `make bench-micro` shows a cache regression beyond threshold, keep the extra frame out of `get`/`set` by binding `self._get = backend.get` in `__init__`.

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| `memory://` set, get, TTL expiry | Existing tests | Unchanged. |
| `shm://` with query params | Existing tests | Unchanged validation errors. |
| `redis://`/`valkey://` capped append | Existing doubles | Unchanged Lua calls. |
| `file://` object cache | Temp dir | Unchanged. |

## Verification

```bash
make bench-micro
uv run --no-sync pytest src/py/tests/unit/framework/test_cache_store.py src/py/tests/unit/extensions/test_alchemy_cache_backend.py -q --tb=short
make lint-py
make bench-micro
```

## Acceptance Criteria

- `grep -c "is not None" src/py/vertebra/cache/_sync.py` drops by at least 30.
- `grep -c "assert " src/py/vertebra/cache/_sync.py` returns `0`.
- `make bench-micro` shows no cache regression.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^cache-sync]: `src/py/vertebra/cache/_sync.py` — Sync cache store.
