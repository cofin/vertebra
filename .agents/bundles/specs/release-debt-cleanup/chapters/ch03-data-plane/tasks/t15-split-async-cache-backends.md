---
type: Task
id: "ch03-data-plane:t15"
chapter_id: ch03-data-plane
title: "Replace async cache backend chains with classes"
description: "Add async backend classes to cache/_backends.py, sharing non-I/O helpers with the sync backends, and remove 33 dispatch chains and 7 asserts from AsyncCacheStore."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch03-data-plane:t14"
read_set:
  - "src/py/vertebra/cache/_async.py::AsyncCacheStore"
  - "src/py/vertebra/cache/_backends.py"
files:
  - src/py/vertebra/cache/_async.py
  - src/py/vertebra/cache/_backends.py
tests:
  - src/py/tests/unit/framework/test_cache_store.py
  - src/py/tests/unit/extensions/test_alchemy_cache_backend.py
estimated_loc: 500
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T16:20:00Z"
last_verified_commit: a83adbf4
last_reviewed_commit: null
verification_evidence: "AsyncCacheStore backend classes (-303 LOC), 0 asserts, cache_memory_get_set 931.8k ops/s, 120 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T16:20:00Z"
commit: a83adbf4
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md
    title: "Scout audit: Broker, Drivers, Dialers, Cache, and Storage"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements R1-R9 and Owner Approval Register"
  - id: cache-async
    resource: src/py/vertebra/cache/_async.py
    title: "Async cache store"
tags:
  - cache
  - duplication
  - hot-path
---

# Replace async cache backend chains with classes

## Objective & Scope Boundary

Apply the `t14` backend split to `AsyncCacheStore`[^scout][^cache-async]. Class: `equivalent`. Share non-I/O members with the sync backends through a common base, per the root twin rule[^root-spec].

## Bounded Read Manifest

- `cache/_async.py::AsyncCacheStore`: every method and its backend branches; 7 asserts.
- `cache/_backends.py`: the sync backend classes from `t14`.

## Contracts & Edge Cases

- Add `_AsyncMemoryBackend`, `_AsyncShmBackend`, `_AsyncRespBackend`, `_AsyncObjectBackend`.
- Move members that do no I/O (key building, envelope handling, stats) into per-backend base classes shared by the sync and async variants.
- No thread offload and no code generation.
- Same bench rule as `t14`.

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| Async memory, SHM, RESP, object suites | Existing tests | Unchanged. |

## Verification

```bash
make bench-micro
uv run --no-sync pytest src/py/tests/unit/framework/test_cache_store.py src/py/tests/unit/extensions/test_alchemy_cache_backend.py -q --tb=short
make lint-py
make bench-micro
```

## Acceptance Criteria

- `grep -c "assert " src/py/vertebra/cache/_async.py` returns `0`.
- `cache/_async.py` is at least 300 lines shorter.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^cache-async]: `src/py/vertebra/cache/_async.py` — Async cache store.
