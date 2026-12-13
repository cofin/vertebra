---
type: Task
id: "ch03:t21"
chapter_id: ch03-sqlspec-data-plane
title: "Bind direct execute_with_description and execute_dml cache-hit executors on Spanner SQLSpec drivers"
description: "Update SpannerSyncDriver and SpannerAsyncDriver _cache_hit_callables() to invoke native execute_with_description and direct DML execution without per-call Python cursors while preserving read-only snapshot guards and request/transaction tags."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch03:t18"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py:112-160"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py:625-660"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py:1200-1255"
  - "src/py/vertebra/db/adapters/spanner/_sync.py:400-530"
  - "src/py/vertebra/db/adapters/spanner/_async.py:405-535"
  - "src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py:1-140"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py
estimated_loc: 90
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: aefe2960
sources:
  - id: spanner-sqlspec-driver
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py::SpannerSyncDriver"
    title: "Cloud Spanner SQLSpec sync and async driver bindings"
  - id: spanner-native-sync
    resource: "repo:src/py/vertebra/db/adapters/spanner/_sync.py::SyncSpannerDriver"
    title: "Native Cloud Spanner synchronous driver"
tags:
  - python
  - spanner
  - sqlspec
  - cached-executor
---

# Task ch03:t21: Bind direct `execute_with_description` and `execute_dml` cache-hit executors on Spanner SQLSpec drivers

## Objective & Scope Boundary

Wire `SpannerSyncDriver` and `SpannerAsyncDriver` cached-statement execution to call the native Spanner driver's single-call `execute_with_description` and `execute_dml` (or `execute` DML) bindings directly when no per-cursor snapshot/tag kwargs require cursor checkout, avoiding per-query Python cursor construction[^spanner-sqlspec-driver][^spanner-native-sync].

In scope:
- Updating `_SpannerDriverMixin._cache_hit_callables`, `SpannerSyncDriver._cached_fetch_rows`/`_cached_run_dml`, and `SpannerAsyncDriver._cached_fetch_rows`/`_cached_run_dml` in `src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py`.
- Unit tests in `src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py`.

Out of scope:
- Spanner `core.py`, `events.py`, and ADK codec migration (owned by `ch03:t25`, `ch03:t27`, `ch03:t32`).

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py:112-160`: `_SpannerDriverMixin._cache_hit_callables`, `_cursor_kwargs`, and `_require_writable`.
- `src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py:625-660`: `SpannerSyncDriver._cache_hit_owner`, `_cached_fetch_rows`, `_cached_run_dml`.
- `src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py:1200-1255`: `SpannerAsyncDriver._cache_hit_owner`, `_cached_fetch_rows`, `_cached_run_dml`.
- `src/py/vertebra/db/adapters/spanner/_sync.py:400-530`: `SyncSpannerDriver.execute` and `execute_with_description`.
- `src/py/vertebra/db/adapters/spanner/_async.py:405-535`: `AsyncSpannerDriver.execute` and `execute_with_description`.
- `src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py:1-140`: Spanner SQLSpec adapter tests.

## Contracts & Edge Cases

1. **Direct binding dispatch**:
   - Resolve `native_fetch = getattr(self.native_driver, "execute_with_description", None)` and `native_dml = getattr(self.native_driver, "execute_dml", None) or getattr(self.native_driver, "execute", None)`.
   - Inside `_cached_fetch_rows(sql, params=())`:
     - Enforce `if self._read_only and not _is_read_sql(sql): self._require_writable("DML/DDL")`.
     - When `callable(native_fetch)` and `not self._cursor_kwargs()`: call `native_fetch(sql, params)` directly (awaiting on async driver) without opening a `cursor()`.
     - Otherwise fall back to `self.connection.cursor(**kwargs)` so `staleness`, `request_tag`, and `transaction_tag` remain honored.
   - Inside `_cached_run_dml(sql, params=())`:
     - Enforce `if self._read_only and not _is_read_sql(sql): self._require_writable("DML/DDL")`.
     - When `callable(native_dml)` and `not self._cursor_kwargs()`: invoke `native_dml(sql, params)` directly and normalize `(rowcount, None)` (handling both `(rowcount, last_id)` tuple returns from `execute_dml` and scalar int returns from `execute`).
     - Otherwise fall back to `self.connection.cursor(**kwargs)`.
2. Edge cases:
   - Read-only Spanner snapshot sessions must still raise `ImproperConfigurationError` when attempting cached DML/DDL.
   - Active `staleness`, `request_tag`, or `transaction_tag` options must still pass through cursor kwargs without dropping tags.

## Test Matrix

- `src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py`:
  - Verify `SpannerSyncDriver` and `SpannerAsyncDriver` call `execute_with_description` and `execute_dml`/`execute` directly without calling `cursor()` when no cursor kwargs are configured.
  - Verify `request_tag` / `staleness` falls back to `cursor(**kwargs)`.
  - Verify read-only session rejects cached DML with `ImproperConfigurationError`.

Direct DML and cached executor bindings depend on the existing executor interface. Verify together with the base driver projections before chapter completion.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py -q --tb=short
```

## Acceptance Criteria

- [x] `SpannerSyncDriver` and `SpannerAsyncDriver` invoke native single-call `execute_with_description` and `execute_dml`/`execute` directly on cached hits when no cursor kwargs are active.
- [x] Read-only snapshot enforcement and `staleness`/`request_tag`/`transaction_tag` cursor options remain intact.
- [x] `ruff check`, `mypy`, and `test_spanner.py` pass.
