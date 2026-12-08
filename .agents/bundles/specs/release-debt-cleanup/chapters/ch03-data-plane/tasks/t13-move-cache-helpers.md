---
type: Task
id: "ch03-data-plane:t13"
chapter_id: ch03-data-plane
title: "Move cache key and memory helpers out"
description: "Move cache/_sync.py module helpers into cache/_keys.py and memory backend state into cache/_memory.py, hoisting hot-path msgpack imports and removing the double bytes copy in _encode_envelope."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/cache/_sync.py"
  - "src/py/vertebra/cache/_async.py"
  - "src/py/vertebra/cache/__init__.py"
  - "src/py/vertebra/agent/a2a/service.py::_parse_url_scheme"
  - "src/py/vertebra/agent/mcp/models.py::_parse_url_scheme"
files:
  - src/py/vertebra/cache/_sync.py
  - src/py/vertebra/cache/_async.py
  - src/py/vertebra/cache/_keys.py
  - src/py/vertebra/cache/_memory.py
  - src/py/vertebra/agent/a2a/service.py
  - src/py/vertebra/agent/mcp/models.py
tests:
  - src/py/tests/unit/framework/test_cache_store.py
  - src/py/tests/unit/extensions/test_alchemy_cache_backend.py
estimated_loc: 600
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T16:20:00Z"
last_verified_commit: a30b04b3
last_reviewed_commit: null
verification_evidence: "cache/_keys.py + _memory.py split (-514 LOC), hoisted msgpack, cache_memory_get_set 695.9k ops/s, 120 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T16:20:00Z"
commit: a30b04b3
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
  - id: cache-async
    resource: src/py/vertebra/cache/_async.py
    title: "Async cache store"
tags:
  - cache
  - file-split
---

# Move cache key and memory helpers out

## Objective & Scope Boundary

Move shared cache helpers to their own modules (scout section 3)[^scout][^cache-sync]. Alongside the move, apply two targeted hot-path cleanups in `cache/_keys.py` (hoisting function-local msgpack imports and removing a redundant `bytes(...)` copy) and rename `_parse_url_scheme` to `parse_url_scheme`, because the agent package imports it across packages; the root ordering table assigns that rename and the two agent import updates to this task under R10[^root-spec].

## Bounded Read Manifest

- `cache/_sync.py`: module constants, functions from `_parse_url_scheme` through `_decode_capped_reply` (including `_encode_envelope` and the function-local `encode_msgpack_bytes`/`decode_msgpack` imports at `cache/_sync.py:251-267`), and classes `_CappedLog`, `_MemoryEntry`, `_MemoryState`.
- `cache/_async.py`: the import block from `vertebra.cache._sync`[^cache-async].
- `agent/a2a/service.py` and `agent/mcp/models.py`: the `from vertebra.cache._sync import _parse_url_scheme` import and its single call site in each.

## Contracts & Edge Cases

- `cache/_keys.py` takes the constants and every module-level function (URL parsing, SHM key encoding, object-store keys, envelopes, capped-log keys, Lua scripts).
- Hoist the function-local `encode_msgpack_bytes` and `decode_msgpack` imports (`cache/_sync.py:251-267`) to module top in `cache/_keys.py` so every envelope encode/decode avoids per-call import lookup overhead.
- Eliminate the redundant double `bytes(...)` copy in `_encode_envelope` in `cache/_keys.py`, returning a single `bytes` object with identical wire layout.
- `cache/_keys.py::parse_url_scheme` is the moved `_parse_url_scheme`, renamed without the underscore. `_keys.py` is private, so the function adds no `vertebra.cache` export.
- Update `agent/a2a/service.py` and `agent/mcp/models.py` to `from vertebra.cache._keys import parse_url_scheme` and rename their call sites. Chapter 7 leaves these two lines alone (R10).
- `cache/_memory.py` takes `_CappedLog`, `_MemoryEntry`, and `_MemoryState`.
- `_BaseCacheStore` stays in `_sync.py` for now; `t14` reworks it.
- `_sync.py` and `_async.py` import from `_keys` and `_memory`. `_async.py` imports only `SyncCacheStore` and `_BaseCacheStore` from `_sync`.
- `vertebra.cache.__all__` and its lazy map stay unchanged.

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| Memory, SHM, Redis, object cache suites | Existing tests | Pass with import path updates only. |
| Agent cache URL validation | A2A service and MCP models with a `cache_url` | Same scheme check and errors as before. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_cache_store.py src/py/tests/unit/extensions/test_alchemy_cache_backend.py -q --tb=short
uv run --no-sync python -c "import vertebra.agent.a2a.service, vertebra.agent.mcp.models"
make lint-py
```

## Acceptance Criteria

- `cache/_async.py` imports at most two names from `vertebra.cache._sync`.
- `cache/_sync.py` is at least 500 lines shorter.
- `cache/_keys.py` imports `encode_msgpack_bytes` and `decode_msgpack` at module top and `_encode_envelope` performs no redundant double `bytes(...)` copy.
- `grep -rn "_parse_url_scheme" src/py` returns nothing.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^cache-sync]: `src/py/vertebra/cache/_sync.py` — Sync cache store.
[^cache-async]: `src/py/vertebra/cache/_async.py` — Async cache store.
