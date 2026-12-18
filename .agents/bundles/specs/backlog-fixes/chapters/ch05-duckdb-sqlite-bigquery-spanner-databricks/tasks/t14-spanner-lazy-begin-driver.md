---
type: Task
id: "ch05:t14"
chapter_id: ch05-duckdb-sqlite-bigquery-spanner-databricks
title: "Expose lazy_begin on Spanner drivers, transactions, and _spanner.pyi (#470)"
description: "Allow lazy_begin=True on SyncSpannerDriver.cursor, AsyncSpannerDriver.cursor, and Spanner transaction handles, and update _spanner.pyi stubs."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch05:t13"
read_set:
  - "src/py/vertebra/_spanner.pyi:193-250"
  - "src/py/vertebra/_spanner.pyi:371-405"
  - "src/py/vertebra/_spanner.pyi:500-525"
  - "src/py/vertebra/db/adapters/spanner/driver.py:440-526"
  - "src/py/vertebra/db/adapters/spanner/driver.py:1400-1480"
  - "src/py/vertebra/db/adapters/spanner/transactions.py:323-355"
  - "src/py/vertebra/db/adapters/spanner/transactions.py:706-740"
files:
  - src/py/vertebra/_spanner.pyi
  - src/py/vertebra/db/adapters/spanner/driver.py
  - src/py/vertebra/db/adapters/spanner/transactions.py
tests:
  - src/py/tests/unit/db/adapters/spanner/test_driver.py
  - src/py/tests/unit/db/adapters/spanner/test_transactions.py
estimated_loc: 135
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: spanner-driver
    resource: repo:src/py/vertebra/db/adapters/spanner/driver.py::SyncSpannerDriver.cursor
    title: "Spanner Python driver cursor factory"
  - id: spanner-tx
    resource: repo:src/py/vertebra/db/adapters/spanner/transactions.py::SyncSpannerTransaction
    title: "Spanner interactive transaction context wrappers"
tags:
  - spanner
  - lazy-begin
  - drivers
  - stub
completed_at: 2026-12-16T02:14:47Z
blocked_reason: null
---

# Task ch05:t14 — Expose lazy_begin on Spanner drivers, transactions, and _spanner.pyi (#470)

## Objective & Scope Boundary

Wire `lazy_begin: bool = False` through `SyncSpannerDriver.cursor()`, `AsyncSpannerDriver.cursor()` (`driver.py`)[^spanner-driver], and `SyncSpannerTransaction`/`AsyncSpannerTransaction` (`transactions.py`)[^spanner-tx], and sync `src/py/vertebra/_spanner.pyi` signatures with `ch05:t13`. Covers the Python driver layer of `#470` (SQLSpec native async wiring is `ch05:t15`).

## Bounded Read Manifest

- `src/py/vertebra/_spanner.pyi:193-250`, `371-405`, and `500-525` (`cursor` and lazy-begin TX stubs)
- `src/py/vertebra/db/adapters/spanner/driver.py:440-526` (`SyncSpannerDriver.begin`, `commit`, `rollback`, `transaction`, `cursor`) and `1400-1480` (`AsyncSpannerDriver.commit`, `rollback`, `transaction`, `cursor`)
- `src/py/vertebra/db/adapters/spanner/transactions.py:323-355` (`SyncSpannerTransaction.cursor`) and `706-740` (`AsyncSpannerTransaction.cursor`)

## Contracts & Edge Cases

- Update `SyncSpannerDriver.cursor` (`src/py/vertebra/db/adapters/spanner/driver.py:512-525`) and `AsyncSpannerDriver.cursor` (`src/py/vertebra/db/adapters/spanner/driver.py:1464-1477`):
  - Remove the `if lazy_begin: raise NotSupportedError(...)` guard inside the `if self._active_transaction is not None and staleness is None:` branch (`src/py/vertebra/db/adapters/spanner/driver.py:512-516` and `src/py/vertebra/db/adapters/spanner/driver.py:1464-1468`) so repeated `cursor(lazy_begin=True)` calls reuse `self._active_transaction.cursor(request_tag=request_tag)`.
  - When `self._active_transaction is None` and `lazy_begin=True`:
    - Reject non-strong `staleness` (`staleness is not None and staleness.mode != "strong"`) with `NotSupportedError`.
    - Open a lazy native `ReadWrite` transaction (`client.begin_read_write_transaction(..., lazy_begin=True)` for sync; synchronous `client.lazy_read_write_transaction(...)` for async from `ch05:t13`), wrap it in `SyncSpannerTransaction` / `AsyncSpannerTransaction`, register it on `self._active_transaction`, and return `self._active_transaction.cursor(request_tag=request_tag)`. Because `self._active_transaction` owns the lazy transaction handle, `driver.commit()` and `driver.rollback()` (`src/py/vertebra/db/adapters/spanner/driver.py:446-460`, `src/py/vertebra/db/adapters/spanner/driver.py:1400-1413`) and `ch05:t07` DB-API transactions drive the deferred transaction instead of returning early as no-ops.
- Support `lazy_begin: bool = False` on `SyncSpannerDriver.begin` / `transaction`, `AsyncSpannerDriver.begin` / `transaction`, and `SyncSpannerTransaction` / `AsyncSpannerTransaction` so callers using `driver.cursor(lazy_begin=True)` or `driver.transaction(lazy_begin=True)` commit and roll back without an upfront `BeginTransaction` RPC.
- Keep `src/py/vertebra/_spanner.pyi` synchronized with all Rust extensions (`lazy_begin` on `begin_read_write_transaction` and `AsyncSpannerClient.lazy_read_write_transaction`) so `stubtest` passes.

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/spanner/test_driver.py` and `test_transactions.py` with `@pytest.mark.parametrize("mode", ["sync", "async"])` tests verifying:
  - `driver.cursor(lazy_begin=True)` avoids `BeginTransaction`, sends inline begin on first statement, and commits/rolls back cleanly.
  - Non-strong staleness combined with `lazy_begin=True` raises `NotSupportedError` / `ImproperConfigurationError`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/_spanner.pyi src/py/vertebra/db/adapters/spanner/ src/py/tests/unit/db/adapters/spanner/ && uv run --no-sync mypy src/py/vertebra/_spanner.pyi src/py/vertebra/db/adapters/spanner/ && uv run --no-sync pytest src/py/tests/unit/db/adapters/spanner/test_driver.py src/py/tests/unit/db/adapters/spanner/test_transactions.py -q --tb=short
```

## Acceptance Criteria

- `SyncSpannerDriver`, `AsyncSpannerDriver`, and Spanner transaction wrappers support `lazy_begin=True` end-to-end.
- `ruff`, `mypy`, `test_driver.py`, and `test_transactions.py` pass with zero errors.

## Notes & Discoveries

- `UV_CACHE_DIR=/tmp/uv-cache` was used for `uv` commands inside the sandbox, and checks were scoped to Spanner files rather than mutating workspace-wide `make lint` while sibling `ch05` tasks are in flight.
- `SyncSpannerClientProtocol` and `AsyncSpannerClientProtocol` keep their existing `begin_read_write_transaction` signature without requiring `lazy_begin` / `lazy_read_write_transaction` so existing test doubles (`FakeSpannerClient`, `FakeAsyncSpannerClient`, `test_queue.py`, `test_tools.py`) remain structurally compatible under strict `mypy`; internal lazy helpers cast to private `_LazySyncSpannerClientProtocol` / `_LazyAsyncSpannerClientProtocol` protocols.
- `src/py/tests/unit/db/adapters/spanner/test_cursor.py:523-524` (outside `ch05:t14` file ownership) still asserts `with pytest.raises(NotSupportedError): driver.cursor(lazy_begin=True)` inside an active `driver.transaction()` and will need updating when `test_cursor.py` is reconciled with `ch05:t14`.
