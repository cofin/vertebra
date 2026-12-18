---
type: Task
id: "ch02:t05"
chapter_id: ch02-agent-protocols
title: "Wire shared MRTR continuation by default and support layered cache (#446)"
description: "Allow layered L1+L2 AsyncCacheStore in CacheMRTRStore with atomic L2 claims and auto-wire CacheMRTRStore when MCPConfig.cache_url is configured."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/agent/mcp/mrtr.py:240-290"
  - "src/py/vertebra/agent/mcp/models.py:206-235"
  - "src/py/vertebra/agent/mcp/_core/base.py:98-140"
  - "src/py/vertebra/agent/mcp/_core/tools.py:880-895"
  - "src/py/vertebra/agent/mcp/service.py:194-240"
  - "src/py/vertebra/agent/mcp/service.py:385-403"
  - "src/py/tests/unit/agent/mcp/test_mrtr.py::test_mrtr_one_use_under_concurrency_and_expiration"
files:
  - src/py/vertebra/agent/mcp/mrtr.py
  - src/py/vertebra/agent/mcp/models.py
  - src/py/vertebra/agent/mcp/_core/base.py
  - src/py/vertebra/agent/mcp/_core/tools.py
  - src/py/vertebra/agent/mcp/service.py
tests:
  - src/py/tests/unit/agent/mcp/test_mrtr.py
estimated_loc: 140
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: cache-mrtr
    resource: repo:src/py/vertebra/agent/mcp/mrtr.py::CacheMRTRStore
    title: "Cache-backed MCP MRTR continuation store"
  - id: mcp-config
    resource: repo:src/py/vertebra/agent/mcp/models.py::MCPConfig
    title: "MCPConfig continuation and cache settings"
  - id: mcp-tools
    resource: repo:src/py/vertebra/agent/mcp/_core/tools.py::_CoreToolsMixin._get_continuation_manager
    title: "MCPCore continuation manager resolution"
tags:
  - mcp
  - mrtr
  - cache
completed_at: 2026-12-16T00:47:19Z
blocked_reason: null
---

# Task ch02:t05 — Wire shared MRTR continuation by default and support layered cache (#446)

## Objective & Scope Boundary

Remove the L1+L2 rejection in `CacheMRTRStore`[^cache-mrtr] by enforcing atomic L2 issuance/consumption and L1 invalidation, and auto-wire a shared `CacheMRTRStore`-backed `MRTRManager` in `MCPCore._get_continuation_manager`[^mcp-tools] when `MCPConfig.cache_url`[^mcp-config] is set and `MCPConfig.continuation` is `None`. Covers GitHub issue `#446` only.

## Bounded Read Manifest

- `src/py/vertebra/agent/mcp/mrtr.py:240-290` (`CacheMRTRStore.__init__`, `issue`, `consume`)
- `src/py/vertebra/agent/mcp/models.py:206-235` (`MCPConfig.continuation`, `cache_url`)
- `src/py/vertebra/agent/mcp/_core/base.py:98-140` (`CoreBase` attribute declarations)
- `src/py/vertebra/agent/mcp/_core/tools.py:880-895` (`_get_continuation_manager`)
- `src/py/vertebra/agent/mcp/service.py:194-240,385-403` (`MCPCore.__init__`, `MCPCore.aclose`)
- `src/py/tests/unit/agent/mcp/test_mrtr.py::test_mrtr_one_use_under_concurrency_and_expiration`

## Contracts & Edge Cases

- In `CacheMRTRStore` (`mrtr.py`):
  - Remove the `ImproperConfigurationError` check on `getattr(store, "_l1", None) is not None`, and remove all `getattr` probing on `self._store` (no `_l2`, no `getdel`/`pop`).
  - Resolve keys with `resolve_relative_key_prefix(self._store, key_prefix, owns_store=False)` so passing an already-prefixed `AsyncCacheStore(..., key_prefix="vtb:mcp:mrtr:")` never double-prefixes keys.
  - In `issue()`: insert via `await maybe_await(self._store.add(record_key, payload, ttl=ttl_seconds))`. Because `SyncCacheStore.add` and `AsyncCacheStore.add` write to `_backend` (L2) first and populate `_l1` only when inserted, conditional creation is atomic across workers on both single-level and layered L1+L2 stores.
  - In `consume()`: read `raw = await maybe_await(self._store.get(record_key))`; if `raw is None`, return `None`. Decode `record`, verify `record.expires_at > self._clock()`, and claim single-use consumption atomically via `claimed = bool(await maybe_await(self._store.add(f"{record_key}:consumed", b"1", ttl=max(1.0, record.expires_at - self._clock()))))` (which targets `_backend` on L2 directly even when L1 holds a cached copy of `record_key`). If `not claimed`, return `None`; otherwise delete `record_key` best-effort (`await maybe_await(self._store.delete(record_key))`, clearing both `_l1` and `_backend`) and return `record`.
- In `MCPConfig` (`models.py`), add optional `continuation_signing_key: bytes | None = None` next to `cache_url` (validating `len >= 32` when provided).
- In `CoreBase` (`mcp/_core/base.py`) and `MCPCore` (`mcp/service.py`):
  - Declare `_owned_continuation_cache: "AsyncCacheStore | None"` on `CoreBase`, initialize `self._owned_continuation_cache = None` in `MCPCore.__init__`, and close it (`await self._owned_continuation_cache.aclose()`) in `MCPCore.aclose()`.
- In `_CoreToolsMixin._get_continuation_manager` (`mcp/_core/tools.py`):
  - When `self.config.continuation is None` and `self.config.cache_url is not None`: lazily instantiate `self._owned_continuation_cache = AsyncCacheStore(self.config.cache_url, key_prefix="vtb:mcp:mrtr:")` independently of `session_store` (so custom `session_store` configurations still auto-wire shared continuations). Resolve `signing_key = self.config.continuation_signing_key`; when `None`, log one warning and fall back to a generated key for single-worker use. Wire `MRTRManager(store=CacheMRTRStore(self._owned_continuation_cache, key_prefix="vtb:mcp:mrtr:"), signing_key=signing_key, ttl_seconds=self.config.confirmation_timeout_seconds)`.

## Test Matrix

- Extend `src/py/tests/unit/agent/mcp/test_mrtr.py` with tests covering:
  - Two `MCPCore` instances configured with `MCPConfig(cache_url=..., continuation_signing_key=...)` and no manual `continuation` share MRTR `requestState` issuance and single-use consumption across instances.
  - `CacheMRTRStore` over a layered L1+L2 `AsyncCacheStore` allows exactly one consumer across two separate layered instances sharing L2 and rejects replay.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/mcp/mrtr.py src/py/vertebra/agent/mcp/models.py src/py/vertebra/agent/mcp/_core/base.py src/py/vertebra/agent/mcp/_core/tools.py src/py/vertebra/agent/mcp/service.py src/py/tests/unit/agent/mcp/test_mrtr.py && uv run --no-sync mypy src/py/vertebra/agent/mcp/mrtr.py src/py/vertebra/agent/mcp/models.py src/py/vertebra/agent/mcp/_core/base.py src/py/vertebra/agent/mcp/_core/tools.py src/py/vertebra/agent/mcp/service.py src/py/tests/unit/agent/mcp/test_mrtr.py && uv run --no-sync pytest src/py/tests/unit/agent/mcp/test_mrtr.py -q --tb=short
```

## Acceptance Criteria

- Issue `#446` criteria pass: multi-worker `MCPCore` with `cache_url` shares MRTR continuations by default without manual wiring, and layered L1+L2 cache stores execute atomic single-use claims safely.
- `ruff`, `mypy`, and `test_mrtr.py` pass with zero errors.
