---
type: Task
id: "ch09:t02"
chapter_id: ch09-sqlspec-sqlalchemy-host-extensions
title: "Align SQLSpec provider results, empty Arrow schemas, and exception payloads (#501 part 1)"
description: "Fix _BaseSQLSpecProvider, SQLSpecSyncProvider, and SQLSpecAsyncProvider so RETURNING rows, select_one* column names, empty ArrowResult tables, execute_many rowcounts, and SQLSpec exceptions serialize faithfully."
worksheet_format: full
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/sqlspec/provider/_common.py:422-540"
  - "src/py/vertebra/extensions/sqlspec/provider/_sync.py:205-290"
  - "src/py/vertebra/extensions/sqlspec/provider/_async.py:208-290"
  - "src/py/vertebra/extensions/sqlspec/provider/rpc.py:32-57"
  - "src/py/vertebra/extensions/sqlspec/provider/arrow.py:113-169"
  - "src/py/tests/unit/extensions/sqlspec/test_proxy.py:1524-1635"
files:
  - src/py/vertebra/extensions/sqlspec/provider/_common.py
  - src/py/vertebra/extensions/sqlspec/provider/_sync.py
  - src/py/vertebra/extensions/sqlspec/provider/_async.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_proxy.py
estimated_loc: 160
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: e6d18d3b0
sources:
  - id: sqlspec-provider
    resource: "repo:src/py/vertebra/extensions/sqlspec/provider/_common.py::_BaseSQLSpecProvider"
    title: "SQLSpec SHM host provider base and result normalization"
tags:
  - sqlspec
  - broker
  - provider
  - parity
completed_at: 2026-12-17T00:13:33Z
blocked_reason: null
---

# Task ch09:t02 — Align SQLSpec provider results, empty Arrow schemas, and exception payloads (#501 part 1)

## Objective & Scope Boundary

Fix `_BaseSQLSpecProvider`, `SQLSpecSyncProvider`, and `SQLSpecAsyncProvider` so result row shapes, empty result column metadata, `RETURNING` DML rows, `execute_many` row counts, `ArrowResult` empty schemas, and exception class/metadata payloads preserve native SQLSpec driver fidelity[^sqlspec-provider]. Covers part 1 of GitHub issue `#501` (upstream provider side); `ch09:t03` completes the proxy driver side and side-by-side tests.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/provider/_common.py:422-540` (`_format_error_message`, `_ok_select_one_response`, `_error_response`, `_extract_sql_result`)
- `src/py/vertebra/extensions/sqlspec/provider/_sync.py:205-290` (`_op_execute`, `_op_execute_many`, `_op_select_one`, `_op_select_to_arrow`)
- `src/py/vertebra/extensions/sqlspec/provider/_async.py:208-290` (async counterparts)
- `src/py/vertebra/extensions/sqlspec/provider/rpc.py:32-57` (`BrokerRPCResponse` read-only wire schema)
- `src/py/vertebra/extensions/sqlspec/provider/arrow.py:113-169` (`_coerce_pyarrow_table`, `_write_vtbarrow_cursor` read-only schema check)
- `src/py/tests/unit/extensions/sqlspec/test_proxy.py:1524-1635`

## Symbol & Signature Contracts

1. **`_extract_sql_result` and `_ok_select_one_response` (`src/py/vertebra/extensions/sqlspec/provider/_common.py`)**:
   - In `_extract_sql_result(result)`, return `(rows, list(result.column_names or ()), rowcount)` preserving `result.column_names` even when `rows` is empty (`[]`), and preserve `result.rows_affected` (using `len(raw_rows)` for selects or `max(0, result.rows_affected)` for DML).
   - Ensure `_ok_select_one_response` preserves explicit column names when supplied and normalizes dict/tuple/Row objects consistently.
   - Extend `_error_response` (keeping `BrokerRPCResponse` in `provider/rpc.py` unchanged) to encode `StackExecutionError` metadata as JSON inside `error_message`: `msgspec.json.encode({"operation_index": exc.operation_index, "sql": exc.sql, "cause_type": type(exc.original_error).__name__, "cause_message": self._format_error_message(exc.original_error)}).decode("utf-8")` with `error_type="StackExecutionError"`, while preserving exact `sqlspec.exceptions` / native exception names for all other exceptions without collapsing subclass distinctions.
2. **`_op_execute`, `_op_execute_many`, and `_op_select_to_arrow` (`provider/_sync.py`, `provider/_async.py`)**:
   - In `_op_execute`, return `columns` and `rowcount` accurately for both empty `SELECT` (`is_select_result` / `columns` non-empty) and `DML ... RETURNING` statements.
   - In `_op_execute_many`, preserve exact `res.rows_affected` when `>= 0` (including `0` for zero-row updates) and only fall back to `len(request.many_params)` when `res.rows_affected < 0`.
   - In `_op_select_to_arrow`, pass `arrow_res.get_data()` (or `arrow_res.to_arrow()` when present) alongside `columns=arrow_res.column_names` to `_write_vtbarrow_cursor` (verified against `src/py/vertebra/extensions/sqlspec/provider/arrow.py:113-169`, where `_coerce_pyarrow_table` preserves `table.schema` on `pyarrow.Table` and empty `columns` fallback) so empty tables (`rowcount == 0`) retain PyArrow column names and field types across `VTBARROW` SHM cursors.

## Edge Cases & Error Semantics

- Sync and async providers (`SQLSpecSyncProvider` and `SQLSpecAsyncProvider`) must emit identical `BrokerRPCResponse` fields (`rows`, `columns`, `rowcount`, `error_type`, `error_message`, `is_arrow_shm`) for the same input statements.
- Empty result sets with known columns (`SELECT id, name FROM items WHERE 0`) must return `rows=[]`, `columns=["id", "name"]`, `rowcount=0`.
- `execute_many` with `[]` or `0` matched rows must return `rowcount=0` when the underlying driver reports `0`, matching native `SQLiteSyncDriver`/`SQLiteAsyncDriver`.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/sqlspec/test_proxy.py` with `@pytest.mark.parametrize("mode", ["sync", "async"])` provider unit tests verifying:
  - `_op_execute` on `SELECT ... WHERE 0` and `INSERT ... RETURNING` preserves `columns`, `rows`, and `rowcount`.
  - `_op_execute_many` preserves `0` rowcount on unmatched `UPDATE` batches.
  - `_op_select_to_arrow` preserves empty PyArrow schema field types and column names across SHM.
  - `_error_response` preserves specific SQLSpec exception subclass names (`UniqueViolationError`, `NotNullViolationError`, `ForeignKeyViolationError`, `CheckViolationError`, `SQLParsingError`, `StackExecutionError`).

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/provider/_common.py src/py/vertebra/extensions/sqlspec/provider/_sync.py src/py/vertebra/extensions/sqlspec/provider/_async.py src/py/tests/unit/extensions/sqlspec/test_proxy.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/provider/_common.py src/py/vertebra/extensions/sqlspec/provider/_sync.py src/py/vertebra/extensions/sqlspec/provider/_async.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_proxy.py -q --tb=short
```

## Acceptance Criteria

- `SQLSpecSyncProvider` and `SQLSpecAsyncProvider` preserve result metadata, empty Arrow schemas, zero rowcounts, `RETURNING` rows, and full exception class details.
- `ruff`, `mypy`, and `test_proxy.py` pass with zero errors.

## Notes & Discoveries

- Split from `#501` so provider (`provider/*`) and proxy (`proxy/*`) changes each stay at 3 `files:` and <= 160 / <= 210 LOC.
