---
type: Task
id: "ch02:t02"
chapter_id: ch02-shm-and-windows-ipc
title: "Add Python SharedCache and SyncCacheStore/AsyncCacheStore tests for TTL-aware large-value eviction (#419)"
description: "Rebuild _vertebra and add Python tests verifying TTL-first and CLOCK-aware arena eviction order and eviction counter accuracy across SharedCache, SyncCacheStore, and AsyncCacheStore."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch02:t01"
read_set:
  - "src/py/tests/unit/cache/test_cache.py:541-620"
  - "src/rs/vertebra-py/src/broker.rs:1504-1600"
files: []
tests:
  - src/py/tests/unit/cache/test_cache.py
estimated_loc: 85
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: cdb3f5bce
sources:
  - id: test-cache
    resource: "repo:src/py/tests/unit/cache/test_cache.py"
    title: "Python shared-memory cache unit tests"
  - id: pyo3-shared-cache
    resource: "repo:src/rs/vertebra-py/src/broker.rs::SharedCache"
    title: "PyO3 SharedCache bindings"
tags:
  - cache
  - shm
  - eviction
  - python
  - issue-419
completed_at: 2026-12-17T15:56:41Z
blocked_reason: null
---

## Objective & Scope Boundary

Complete GitHub issue `#419` by rebuilding `_vertebra` after `ch02:t01` and adding Python tests in `src/py/tests/unit/cache/test_cache.py` covering TTL-first reclamation, soonest-expiry / CLOCK victim order, and accurate `stats().evictions` for large values (`> 856` bytes) across `SharedCache`, `SyncCacheStore`, and `AsyncCacheStore` [^test-cache] [^pyo3-shared-cache].

Scope boundaries:
- Do not modify `.agents/bundles/knowledge/domains/data/shm-broker-limitations.md` here (`ch07-live-cloud-and-db-tests` owns final OKF doc updates).
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/tests/unit/cache/test_cache.py:541-620` — `shm://` large-payload and query-param tests [^test-cache]
- `src/rs/vertebra-py/src/broker.rs:1504-1600` — `SharedCache` Python bindings and `SharedCacheStats` [^pyo3-shared-cache]

## Contracts & Edge Cases

1. **`src/py/tests/unit/cache/test_cache.py`**:
   - Add tests configuring a small overflow arena (for example `shm://<seg>?max_value_bytes=8192&arena_bytes=16384&capacity=32`) and writing multiple large payloads (`> 856` bytes):
     - Write a long-TTL (or immortal) large entry `"keep"`, fill remaining arena capacity with short-TTL large entries that expire (`time.sleep`), then insert new large entries wrapping the arena budget. Assert `"keep"` survives (`get("keep") == payload`), expired entries are absent, and `stats().evictions == 0`.
     - Fill a full arena with live large entries of varying TTLs (`ttl=5.0` vs `ttl=60.0` vs `ttl=None`) and verify inserting another large entry evicts the unreferenced soonest-expiring live entry before recently read (`get`/`has`) or longer-TTL entries while incrementing `stats().evictions`.
     - Verify behavior for both `SharedCache` directly and `SyncCacheStore` / `AsyncCacheStore`.

## Test Matrix

- `src/py/tests/unit/cache/test_cache.py`: Parametrized `SharedCache`, `SyncCacheStore`, and `AsyncCacheStore` tests for expired large-value reclamation and live soonest-TTL / CLOCK eviction ordering.

## Verification

- `make dev-ext EXT=core`
- `uv run --no-sync ruff check src/py/tests/unit/cache/test_cache.py`
- `uv run --no-sync mypy src/py/tests/unit/cache/test_cache.py`
- `uv run --no-sync pytest src/py/tests/unit/cache/test_cache.py -q --tb=short`

## Acceptance Criteria

- Python `SharedCache`, `SyncCacheStore`, and `AsyncCacheStore` tests verify TTL-aware large-value eviction order and `evictions` accounting.
- Ruff, Mypy, and `test_cache.py` pass.
