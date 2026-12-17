---
type: Task
id: "ch09:t03"
chapter_id: ch09-sqlspec-sqlalchemy-host-extensions
title: "Enforce proxy vs native driver parity and add side-by-side tests (#501 part 2)"
description: "Update ProxySyncDriver, ProxyAsyncDriver, and proxy/_common.py to match native SQLSpec driver row shapes, metadata, Arrow results, rowcounts, and exceptions, with side-by-side parity tests."
worksheet_format: full
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch09:t02"
read_set:
  - "src/py/vertebra/extensions/sqlspec/proxy/_common.py:72-145"
  - "src/py/vertebra/extensions/sqlspec/proxy/_common.py:275-410"
  - "src/py/vertebra/extensions/sqlspec/proxy/_sync.py:250-346"
  - "src/py/vertebra/extensions/sqlspec/proxy/_async.py:268-364"
  - "src/py/vertebra/extensions/sqlspec/provider/rpc.py:32-57"
  - "src/py/tests/unit/extensions/sqlspec/test_proxy.py:1524-1729"
files:
  - src/py/vertebra/extensions/sqlspec/proxy/_common.py
  - src/py/vertebra/extensions/sqlspec/proxy/_sync.py
  - src/py/vertebra/extensions/sqlspec/proxy/_async.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_proxy.py
estimated_loc: 210
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: e6d18d3b0
sources:
  - id: sqlspec-proxy
    resource: "repo:src/py/vertebra/extensions/sqlspec/proxy/_sync.py::ProxySyncDriver"
    title: "SQLSpec proxy sync/async driver execution and exception mapping"
tags:
  - sqlspec
  - proxy
  - parity
completed_at: 2026-12-17T00:23:50Z
blocked_reason: null
---

# Task ch09:t03 — Enforce proxy vs native driver parity and add side-by-side tests (#501 part 2)

## Objective & Scope Boundary

Update `proxy/_common.py`, `proxy/_sync.py`, and `proxy/_async.py` so `ProxySyncDriver` and `ProxyAsyncDriver` return identical row shapes, column metadata, empty result sets, `ArrowResult` objects, `rows_affected`, and exception classes as native SQLSpec drivers[^sqlspec-proxy], and add side-by-side parity tests in `test_proxy.py`. Covers part 2 of GitHub issue `#501`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/proxy/_common.py:72-145,275-410` (`_Projection`, `_coerce_inline_arrow_table`, `_wrap_arrow_result`, `_SQLSPEC_ERROR_MAP`, `_raise_for_error`)
- `src/py/vertebra/extensions/sqlspec/proxy/_sync.py:250-346` (`dispatch_execute`, `dispatch_execute_many`, `collect_rows`, `resolve_rowcount`)
- `src/py/vertebra/extensions/sqlspec/proxy/_async.py:268-364` (async counterparts)
- `src/py/vertebra/extensions/sqlspec/provider/rpc.py:32-57` (`BrokerRPCResponse` read-only wire schema)
- `src/py/tests/unit/extensions/sqlspec/test_proxy.py:1524-1729`

## Symbol & Signature Contracts

1. **`_Projection`, `_SQLSPEC_ERROR_MAP`, and `_raise_for_error` (`src/py/vertebra/extensions/sqlspec/proxy/_common.py`)**:
   - Ensure `_Projection.inline` and `_Projection.arrow` preserve `columns` on empty `rows=[]` results and preserve `row_format` (`tuple` vs `dict`) without dropping column order.
   - Ensure `_coerce_inline_arrow_table` preserves `columns` on empty `dict_rows=[]` when PyArrow is present so `table.schema.names == list(columns)`.
   - Ensure `_raise_for_error` maps every `sqlspec.exceptions.SQLSpecError` subclass (including `IntegrityError` subclasses, `ImproperConfigurationError`, and `ValueError`/`TypeError` when raised by statement validation). For `response.error_type == "StackExecutionError"`, decode the JSON payload from `response.error_message` (`operation_index`, `sql`, `cause_type`, `cause_message`, falling back to `(0, "", SQLSpecError(msg))` for plain-text messages), reconstruct the inner error via `_SQLSPEC_ERROR_MAP.get(cause_type, SQLSpecError)(cause_message)`, and raise `StackExecutionError(operation_index, sql, cause)`.
2. **`dispatch_execute` and `dispatch_execute_many` (`proxy/_sync.py`, `proxy/_async.py`)**:
   - In `dispatch_execute`, handle DML statements that return rows (`resp.rows` or `resp.columns` present even when `prepared.returns_rows()` is False, e.g., `INSERT ... RETURNING` / `UPDATE ... RETURNING`) by populating `selected_data`, `column_names`, `data_row_count`, and `is_select_result=True`.
   - Ensure `dispatch_execute_many` preserves `resp.rowcount` including `0` for zero-row batches, matching native drivers.
   - Ensure `select_one`, `select_one_or_none`, `select_value`, `select_value_or_none`, and `select_to_arrow` match native driver return types and exceptions (`NotFoundError`, `MultipleResultsFoundError`, empty `ArrowResult`).

## Edge Cases & Error Semantics

- Running identical sequences of `SELECT`, empty `SELECT`, `INSERT`/`UPDATE`/`DELETE`, `INSERT ... RETURNING`, `execute_many` (0 rows and N rows), `select_one`/`select_one_or_none`/`select_value`/`select_value_or_none`, `select_to_arrow` (empty and non-empty), `StatementStack`, and failing constraint/syntax SQL through native `SQLiteSyncDriver`/`SQLiteAsyncDriver` and `ProxySyncDriver`/`ProxyAsyncDriver` must yield identical results, column names, `rows_affected`, and exception types.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/sqlspec/test_proxy.py` with a `@pytest.mark.parametrize("mode", ["sync", "async"])` side-by-side parity test matrix running the same statements through both native (`SQLiteSyncConfig` / `SQLiteAsyncConfig`) and proxied (`ProxySyncConfig` / `ProxyAsyncConfig` over `SQLSpecSyncProvider` / `SQLSpecAsyncProvider`):
  - Multi-row select, empty select with column names, `INSERT ... RETURNING`, `execute_many` with 0 and >0 rows, `select_one`/`select_one_or_none` (0, 1, >1 rows), `select_value`/`select_value_or_none`, `select_to_arrow` (empty and non-empty), and `UniqueViolationError`/`NotNullViolationError`/`SQLParsingError`/`NotFoundError`/`MultipleResultsFoundError`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/proxy/_common.py src/py/vertebra/extensions/sqlspec/proxy/_sync.py src/py/vertebra/extensions/sqlspec/proxy/_async.py src/py/tests/unit/extensions/sqlspec/test_proxy.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/proxy/_common.py src/py/vertebra/extensions/sqlspec/proxy/_sync.py src/py/vertebra/extensions/sqlspec/proxy/_async.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_proxy.py -q --tb=short
```

## Acceptance Criteria

- Issue `#501` criteria pass: side-by-side parity tests confirm identical row shapes, column metadata, Arrow tables, row counts, and exception types across native and proxy paths.
- `ruff`, `mypy`, and `test_proxy.py` pass with zero errors.

## Notes & Discoveries

- Depends on `ch09:t02` so provider response metadata and exception payloads are normalized before proxy validation.
- `_SQLSPEC_ERROR_MAP` dynamically registers every `SQLSpecError` subclass in `sqlspec.exceptions` (except `StackExecutionError`, which decodes JSON payloads and falls back to plain-text), and `_build_mapped_error` falls back to `SQLSpecError.__init__` via `__new__` for multi-argument subclasses (`SQLFileParseError`, `SQLFragmentNotFoundError`, `SQLSlotError`, `SQLStatementNotFoundError`) plus `ValueError`/`TypeError`.
- `make lint` was skipped in favor of scoped `ruff format --check`, `ruff check`, `mypy`, `pyright`, `test_import_boundaries.py`, and `test_proxy.py` so sibling uncommitted `ch09` worker edits in the shared workspace remain untouched.
