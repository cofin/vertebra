---
type: Task
id: "ch05:t15"
chapter_id: ch05-duckdb-sqlite-bigquery-spanner-databricks
title: "Remove thread-pool wrapping for native async SQLSpec Spanner driver (#470)"
description: "Route SpannerAsyncConfig and SpannerAsyncDriver directly through AsyncSpannerDriver and native async cursors/snapshots without _SyncSpannerAsyncProxy or _ThreadedAsyncCursor."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch05:t14"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/config.py:736-816"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/config.py:844-1060"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py:755-785"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/_typing.py:484-552"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/config.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/_typing.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py
estimated_loc: 165
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 09acc1c10
sources:
  - id: sqlspec-spanner-cfg
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/spanner/config.py::SpannerAsyncConfig
    title: "SQLSpec Spanner async config and connection adaptation"
  - id: sqlspec-spanner-drv
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py::SpannerAsyncDriver
    title: "SQLSpec Spanner async driver cursor acquisition"
  - id: sqlspec-spanner-typing
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/spanner/_typing.py::SpannerAsyncSessionContext
    title: "SQLSpec Spanner async session and connection contexts"
tags:
  - spanner
  - sqlspec
  - async
completed_at: 2026-12-16T14:46:12Z
blocked_reason: null
---

# Task ch05:t15 — Remove thread-pool wrapping for native async SQLSpec Spanner driver (#470)

## Objective & Scope Boundary

Wire `SpannerAsyncConfig`, `SpannerAsyncDriver`, and `SpannerAsyncSessionContext` directly to native `AsyncSpannerDriver` and native async cursors/snapshots (`config.py`, `driver.py`, `_typing.py`)[^sqlspec-spanner-cfg][^sqlspec-spanner-drv][^sqlspec-spanner-typing], eliminating `_SyncSpannerAsyncProxy` / `_ThreadedAsyncCursor` thread-pool indirection on native async execution. Completes GitHub issue `#470`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/spanner/config.py:736-816` (`SpannerAsyncConfig._resolve_core_driver`, `_adapt_async_connection`) and `844-1060` (`_SyncSnapshotAsyncProxy`, `_SyncSpannerAsyncProxy`)
- `src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py:755-785` (`SpannerAsyncDriver.with_cursor`)
- `src/py/vertebra/extensions/sqlspec/adapters/spanner/_typing.py:484-552` (`SpannerAsyncSessionContext.__aenter__`)

## Contracts & Edge Cases

- Ensure `SpannerAsyncConfig` resolves `AsyncSpannerDriver` natively in `_resolve_core_driver()` and `SpannerAsyncConnectionContext`. Reject `SyncSpannerDriver` or `SpannerConnection` on async configs with `ImproperConfigurationError` / `NotSupportedError` (or bridge via `to_async()` when `AsyncSpannerClient` is exposed) instead of routing through `asyncio.to_thread` proxies (`_SyncSpannerAsyncProxy` / `_ThreadedAsyncCursor`).
- Update `SpannerAsyncDriver.with_cursor` to require native async `cursor()` directly (including passing `lazy_begin=True` when in a lazy transaction context) and remove `_ThreadedAsyncCursor` indirection.
- Update `SpannerAsyncSessionContext.__aenter__` (`_typing.py`) to await native `async with connection.snapshot(...)` / `await connection.begin(...)` directly without sync `__enter__` thread fallback branches for native async connections.

## Test Matrix

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py` verifying:
  - `SpannerAsyncConfig` and `SpangresAsyncConfig` execute queries, transactions, snapshots, and `execute_batch_dml` directly on `AsyncSpannerDriver` without `asyncio.to_thread` wrapping.
  - Injecting a sync-only driver into `SpannerAsyncConfig` fails explicitly rather than wrapping with `_SyncSpannerAsyncProxy` (updating any existing test that relied on the old proxy).

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/spanner/ src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/spanner/ && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py -q --tb=short
```

## Acceptance Criteria

- Issue `#470` acceptance criteria pass: native async SQLSpec Spanner execution runs directly on `AsyncSpannerDriver` with zero thread-pool wrapping, and `lazy_begin` works cleanly.
- `ruff`, `mypy`, and `test_spanner.py` pass with zero errors.

## Notes & Discoveries

- `UV_CACHE_DIR=/tmp/uv-cache` was used for `uv` commands inside the sandbox, and lint/typecheck verification was scoped to Spanner files (`ruff`, `mypy`, `pyright`, `pytest`) alongside read-only `make lint-py` (where `ruff` and `mypy` passed workspace-wide across 1653/1642 files, and `pyright` had 0 errors in `spanner/` with 1 pre-existing error in `src/py/vertebra/db/adapters/oracle/driver.py:98:10`).
- `src/py/tests/unit/extensions/sqlspec/adapters/test_spanner_adk_events.py` (outside `ch05:t15` file ownership) still passes `SyncSpannerDriver` into `SpannerAsyncConfig` / `SpangresAsyncConfig` at lines 227, 351, 664, and 873 (6 async test cases fail with `ImproperConfigurationError` until updated to construct `AsyncSpannerDriver` with an async client double).
