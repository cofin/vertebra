---
type: Task
id: "ch02:t07"
chapter_id: ch02-agent-protocols
title: "Verify atomic object-store claims and document #448 closure"
description: "Confirm CacheSseStreamBroker and ObjectStoreCacheBackend already enforce conditional put (if_not_exists=True), add concurrent conflict-advancing test coverage, and note closing issue #448."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/cache/backends.py:1263-1268"
  - "src/py/vertebra/cache/backends.py:1416-1439"
  - "src/py/vertebra/agent/core/sse_cache.py:399-461"
  - "src/py/tests/unit/agent/core/test_sse_cache.py::test_object_store_cache_broker_claims_each_slot_once"
files: []
tests:
  - src/py/tests/unit/agent/core/test_sse_cache.py
estimated_loc: 45
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: object-backend
    resource: repo:src/py/vertebra/cache/backends.py::_SyncObjectBackend
    title: "Object-store cache backend conditional create implementation"
  - id: sse-claim
    resource: repo:src/py/vertebra/agent/core/sse_cache.py::CacheSseStreamBroker._claim
    title: "CacheSseStreamBroker sequence claim loop"
tags:
  - mcp
  - sse
  - object-store
completed_at: 2026-12-16T00:49:23Z
blocked_reason: null
---

# Task ch02:t07 — Verify atomic object-store claims and document #448 closure

## Objective & Scope Boundary

Verify that GitHub issue `#448` is already implemented in `ObjectStoreCacheBackend` (`_SyncObjectBackend._create` and `_AsyncObjectBackend._create` already pass `if_not_exists=True` and `if_match=etag`)[^object-backend] and `CacheSseStreamBroker._claim`[^sse-claim]. Add parameterized concurrent conflict-advancing tests in `test_sse_cache.py` without modifying `cache/` (`ch08` owns `cache/`), and record a note to close issue `#448`.

## Bounded Read Manifest

- `src/py/vertebra/cache/backends.py:1263-1268` (`_SyncObjectBackend.add`)
- `src/py/vertebra/cache/backends.py:1416-1439` (`_SyncObjectBackend._create` conditional `if_not_exists=True` and `if_match=etag`)
- `src/py/vertebra/agent/core/sse_cache.py:399-461` (`_claim`)
- `src/py/tests/unit/agent/core/test_sse_cache.py::test_object_store_cache_broker_claims_each_slot_once`

## Contracts & Edge Cases

- `_SyncObjectBackend._create` issues `self._store.put(store_key, envelope, if_not_exists=True)`, catches `FileExistsError`, checks expired entry reclamation with `if_match=etag` catching `(PreconditionError, FileNotFoundError, FileExistsError)`, and returns `False` to losing writers.
- `CacheSseStreamBroker._claim` observes `store.add(...) == False` alongside `store.has(key) == True`, marks `collided = True`, reads the latest head, and advances `seq` to claim the next free entry.
- No production code change is required; record a close note for issue `#448` referencing `src/py/vertebra/cache/backends.py::_SyncObjectBackend._create` and `src/py/tests/unit/agent/core/test_sse_cache.py`.

## Test Matrix

- Extend `src/py/tests/unit/agent/core/test_sse_cache.py` with a `@pytest.mark.parametrize` test using an injected racing `SyncObjectStore` double that triggers `FileExistsError` / `PreconditionError` on contending writers and verifies:
  - At most one writer succeeds on a contested key.
  - Concurrent `CacheSseStreamBroker.publish` calls advance cleanly to distinct ordered sequences with zero lost frames.

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/agent/core/test_sse_cache.py && uv run --no-sync mypy src/py/tests/unit/agent/core/test_sse_cache.py && uv run --no-sync pytest src/py/tests/unit/agent/core/test_sse_cache.py -q --tb=short
```

## Acceptance Criteria

- Concurrent conflict tests pass in `test_sse_cache.py` alongside `test_object_store_cache_broker_claims_each_slot_once`.
- PR notes document that `#448` is already satisfied by `_SyncObjectBackend._create` / `_AsyncObjectBackend._create` and recommend closing `#448`.

## Notes & Discoveries

- **Issue `#448` close note**: Verified already implemented without production code changes. `src/py/vertebra/cache/backends.py::_SyncObjectBackend._create` and `_AsyncObjectBackend._create` issue conditional `put(..., if_not_exists=True)` (catching `FileExistsError`) and conditional expired-entry reclamation `put(..., if_match=etag)` (catching `(PreconditionError, FileNotFoundError, FileExistsError)`), returning `False` to losing writers. `src/py/vertebra/agent/core/sse_cache.py::CacheSseStreamBroker._claim` observes `store.add(...) == False` alongside `store.has(key) == True`, marks `collided = True`, reads the latest head, and advances `seq` to claim the next free slot. Recommend closing `#448`, referencing `src/py/vertebra/cache/backends.py::_SyncObjectBackend._create` and `src/py/tests/unit/agent/core/test_sse_cache.py`.
- **Caveat observed (`LocalFileSystem` `if_match`)**: Under simultaneous `put(..., if_match=etag)` contention on `file://` (`LocalFileSystem`), both concurrent `if_match` writers succeeded because upstream local-filesystem `if_match` is not atomic across temp-file rename, whereas `if_not_exists=True` (`FileExistsError`) on `file://` and `if_match=etag` (`PreconditionError`) on `memory://` enforce single-winner atomicity. Accordingly, `test_sse_cache.py` exercises `file_exists` against `file://` and `precondition` against `memory://` `SyncObjectStore` doubles.
- **Sandbox `uv` note**: `uv run --no-sync` required `UV_CACHE_DIR=/tmp/uv-cache` because `~/.cache/uv` is read-only in this sandbox. `make lint` was not run globally to avoid touching parallel workers' in-flight files; targeted `ruff check`, `ruff format --check`, `mypy`, and `pytest` on `src/py/tests/unit/agent/core/test_sse_cache.py` all passed.
