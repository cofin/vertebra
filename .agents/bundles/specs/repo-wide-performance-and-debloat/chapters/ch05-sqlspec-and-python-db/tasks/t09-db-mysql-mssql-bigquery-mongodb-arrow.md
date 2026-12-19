---
type: Task
id: "ch05:t09"
chapter_id: ch05-sqlspec-and-python-db
title: "Optimize MySQL, MSSQL, BigQuery, MongoDB drivers and ArrowCursor memory and 3.14t safety"
description: "Eliminate MySQL/MSSQL throwaway cursor closures, streaming list() buffering, AsyncMySQLDriver._get_client_sync leak, and double release_lease; strip BigQuery identity cache; zero-copy MongoDB BSON check; fix ArrowCursor triple-buffering and 3.14t lock (net ~-750 LOC)."
status: stable
state: pending
priority: P1
verification_strategy: regression_tdd
worksheet_format: compact
depends_on:
  - "ch02:t08"
  - "ch05:t08"
read_set:
  - .agents/bundles/specs/repo-wide-performance-and-debloat/chapters/ch05-sqlspec-and-python-db/spec.md
  - src/py/vertebra/db/adapters/mysql/driver.py
  - src/py/vertebra/db/adapters/mssql/driver.py
  - src/py/vertebra/db/adapters/bigquery/driver.py
  - src/py/vertebra/db/adapters/mongodb/driver.py
  - src/py/vertebra/db/arrow.py
files:
  - src/py/vertebra/db/adapters/mysql/driver.py
  - src/py/vertebra/db/adapters/mssql/driver.py
  - src/py/vertebra/db/adapters/bigquery/driver.py
  - src/py/vertebra/db/adapters/mongodb/driver.py
  - src/py/vertebra/db/arrow.py
tests:
  - src/py/tests/unit/db/adapters/mysql/test_driver.py
  - src/py/tests/unit/db/adapters/mssql/test_driver.py
  - src/py/tests/unit/db/adapters/bigquery/test_driver.py
  - src/py/tests/unit/db/adapters/mongodb/test_driver.py
  - src/py/tests/unit/db/test_arrow.py
estimated_loc: 850
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:58:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch-spec
    resource: ../spec.md
    title: "Chapter 05 specification and Requirement R5.9"
  - id: repo-audit
    resource: ../../../research/repo-wide-performance-and-debloat_20261219.md
    title: "Python db layer audit"
  - id: db-mysql
    resource: repo:src/py/vertebra/db/adapters/mysql/driver.py
    title: "MySQL driver cursor closures, _get_client_sync leak, and double release_lease"
  - id: db-mssql
    resource: repo:src/py/vertebra/db/adapters/mssql/driver.py
    title: "MSSQL driver cursor closures, list() buffering, and lease release"
  - id: db-bq
    resource: repo:src/py/vertebra/db/adapters/bigquery/driver.py::_BigQueryDriverBase
    title: "BigQuery identity _prepare_sql_and_params cache and inspect.signature"
  - id: db-mongo
    resource: repo:src/py/vertebra/db/adapters/mongodb/driver.py::_MongoDBDriverBase
    title: "MongoDB 16 MiB bytes(command) copy in _validate_raw_command"
  - id: db-arrow
    resource: repo:src/py/vertebra/db/arrow.py::ArrowCursor
    title: "ArrowCursor triple-buffering in from_rows and unlocked lazy caches"
tags:
  - performance
  - database
  - mysql
  - mssql
  - arrow
  - mongodb
---

# Optimize MySQL, MSSQL, BigQuery, MongoDB, and ArrowCursor

## Objective & Scope Boundary

Fix verified allocation, buffering, memory-copy, leak, and free-threaded `3.14t` defects across MySQL, MSSQL, BigQuery, MongoDB drivers and `ArrowCursor` while trimming duplicated driver boilerplate[^ch-spec][^repo-audit].

Changes stay strictly inside the five listed production files. Do not modify `pipeline.py`, `change_stream.py`, `queue.py`, or `extensions/sqlspec/`.

## Bounded Read Manifest

- `../spec.md` — Requirement R5.9 and 3.14t invariants[^ch-spec].
- `src/py/vertebra/db/adapters/mysql/driver.py` — Inspect `SyncMySQLDriver.{_execute_cursor,_refresh_client_after_auth_error,stream_arrow_batches}` and `AsyncMySQLDriver.{_execute_cursor,_refresh_client_after_auth_error,_get_client_sync,stream_arrow_batches}`[^db-mysql].
- `src/py/vertebra/db/adapters/mssql/driver.py` — Inspect `SyncMSSQLDriver.{close,execute_many,stream_arrow_batches,_execute_cursor}` and `AsyncMSSQLDriver.{close,execute_many,stream_arrow_batches,_execute_cursor}`[^db-mssql].
- `src/py/vertebra/db/adapters/bigquery/driver.py` — Inspect `_BigQueryDriverBase._prepare_sql_and_params` and `_BigQueryDriverBase._build_cursor_kwargs`[^db-bq].
- `src/py/vertebra/db/adapters/mongodb/driver.py` — Inspect `_MongoDBDriverBase._validate_raw_command`[^db-mongo].
- `src/py/vertebra/db/arrow.py` — Inspect `ArrowCursor` lazy cache slots, `ArrowCursor.from_rows`, `ArrowCursor._ensure_native_ipc_cursor`, and `ArrowCursor._ipc_table`[^db-arrow].

## Contracts & Edge Cases

- **MySQL & MSSQL direct fast paths, leak fixes & idempotent lease release**:
  - Avoid throwaway `lambda client: client.cursor().execute(...)` closures on hot paths when `self.config.token_provider is None` (call direct client method or bound helper without creating a fresh closure per query)[^db-mysql][^db-mssql].
  - Eliminate eager `list()` buffering in streaming/batch paths (`execute_many` / `stream_arrow_batches` yielding chunks lazily without materializing entire result streams or copying `Sequence` inputs unnecessarily).
  - Fix `src/py/vertebra/db/adapters/mysql/driver.py::AsyncMySQLDriver._get_client_sync`: never call `close_coro()` on an unawaited `stale.close()` coroutine (which leaks the native client and socket); reject sync IAM rotation on an async client when a refresh would require async close, or schedule/drain cleanup safely via a tracked close task / sync teardown handle[^db-mysql].
  - Eliminate double `release_lease()`: in `src/py/vertebra/db/adapters/mysql/driver.py::SyncMySQLDriver._refresh_client_after_auth_error` and `AsyncMySQLDriver._refresh_client_after_auth_error`, remove the redundant `client.release_lease()` right before `_get_client(force_refresh=True)` / `_get_client_async(force_refresh=True)` (which already calls `_close_owned_client()` -> `release_lease()`); track `_lease_released` or clear `self._client = None` in `src/py/vertebra/db/adapters/mssql/driver.py::SyncMSSQLDriver.close` and `AsyncMSSQLDriver.close` so repeated `close()` calls never double-release a broker lease[^db-mysql][^db-mssql].
- **BigQuery identity cache removal (`src/py/vertebra/db/adapters/bigquery/driver.py::_BigQueryDriverBase._prepare_sql_and_params`)**: Strip the identity `_statement_cache` lookup/insert in `_prepare_sql_and_params` that UTF-8-encodes SQL, stores `raw_bytes -> raw_bytes` unchanged, and decodes it back on every query; keep `_statement_cache` attribute accepted on `__init__` for API compatibility while avoiding redundant encode/decode work. Cache `cursor` `create_session` capability check in `_BigQueryDriverBase._build_cursor_kwargs` instead of per-call `inspect.signature(cursor_fn)`[^db-bq].
- **MongoDB zero-copy BSON validation (`src/py/vertebra/db/adapters/mongodb/driver.py::_MongoDBDriverBase._validate_raw_command`)**: Validate `command` via `view = memoryview(command)` (`view.nbytes` bounds, `int.from_bytes(view[:4], "little", signed=True) == view.nbytes`, `view[-1] == 0`) instead of copying up to 16 MiB with `bytes(command)`[^db-mongo]. Handle non-1D/non-byte memoryviews cleanly via `view.cast("B")`.
- **`ArrowCursor` triple-buffering & 3.14t cache lock (`src/py/vertebra/db/arrow.py::ArrowCursor`)**:
  - In `ArrowCursor.from_rows`, avoid keeping three full copies (`ipc_bytes`, `rows=tuple_rows`, AND `shm_cursor`) simultaneously: when `use_shm=True`, pass `buffer=b""` and `rows=()` (with `row_count=len(tuple_rows)`, `columns=cols`, `shm_cursor=shm_cursor_obj`, `used_shm=True`) and write `memoryview(sink.getvalue())` directly without `.to_pybytes()` copy; when `use_shm=False`, retain only `ipc_bytes` + `row_count` + `columns` without duplicating `tuple_rows` (while preserving `to_pylist()`, `to_arrow_table()`, `len()`, and `buffer_view()` semantics)[^db-arrow].
  - Guard lazy `_ipc_table_cache`, `_native_ipc_cursor`, and `release()` transitions with a per-cursor `threading.Lock` so concurrent reads on free-threaded Python `3.14t`/`3.15t` never race initialization or double-release native cursors.

## Test Matrix

| Case | Verification Target | Assertion |
|---|---|---|
| MySQL auth refresh & `AsyncMySQLDriver._get_client_sync` | `mysql/test_driver.py` | Auth retry calls `release_lease()` exactly once (never twice); stale client close never drops an unawaited coroutine |
| MSSQL repeated `close()`, direct execution & streaming | `mssql/test_driver.py` | Repeated `close()` calls `release_lease()` at most once; `stream_arrow_batches` yields incrementally without buffering |
| BigQuery `_prepare_sql_and_params` & `create_session` | `bigquery/test_driver.py` | Preserves SQL/params output without identity UTF-8 round-trips or per-call `inspect.signature()` |
| MongoDB `_validate_raw_command` with `memoryview`/`bytearray` | `mongodb/test_driver.py` | Validates valid/malformed/oversized BSON frames without copying payload bytes |
| `ArrowCursor.from_rows` single-copy & concurrent 3.14t reads | `unit/db/test_arrow.py` | `from_rows` retains no duplicate `_rows`/`_buffer` alongside `shm_cursor`; concurrent threads reading `to_arrow_table`/`to_pylist`/`columns` never race |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/mysql/driver.py src/py/vertebra/db/adapters/mssql/driver.py src/py/vertebra/db/adapters/bigquery/driver.py src/py/vertebra/db/adapters/mongodb/driver.py src/py/vertebra/db/arrow.py && \
uv run --no-sync mypy src/py/vertebra/db/adapters/mysql/driver.py src/py/vertebra/db/adapters/mssql/driver.py src/py/vertebra/db/adapters/bigquery/driver.py src/py/vertebra/db/adapters/mongodb/driver.py src/py/vertebra/db/arrow.py && \
uv run --no-sync pytest src/py/tests/unit/db/adapters/mysql/test_driver.py src/py/tests/unit/db/adapters/mssql/test_driver.py src/py/tests/unit/db/adapters/bigquery/test_driver.py src/py/tests/unit/db/adapters/mongodb/test_driver.py src/py/tests/unit/db/test_arrow.py -q --tb=short
```

## Acceptance Criteria

- [ ] MySQL and MSSQL drivers eliminate per-query throwaway cursor closures, streaming list buffering, `AsyncMySQLDriver._get_client_sync` coroutine leak, and double `release_lease()`.
- [ ] BigQuery `_prepare_sql_and_params` skips identity `_statement_cache` encode/decode round-trips.
- [ ] MongoDB `_validate_raw_command` validates raw BSON frames via zero-copy `memoryview`.
- [ ] `ArrowCursor.from_rows` eliminates triple-buffering and protects lazy cache initialization/release with a lock for 3.14t/3.15t.
- [ ] Scoped `ruff`, `mypy`, and `pytest` exit 0.

[^ch-spec]: `../spec.md`
[^repo-audit]: `../../../research/repo-wide-performance-and-debloat_20261219.md`
[^db-mysql]: `src/py/vertebra/db/adapters/mysql/driver.py`
[^db-mssql]: `src/py/vertebra/db/adapters/mssql/driver.py`
[^db-bq]: `src/py/vertebra/db/adapters/bigquery/driver.py::_BigQueryDriverBase`
[^db-mongo]: `src/py/vertebra/db/adapters/mongodb/driver.py::_MongoDBDriverBase`
[^db-arrow]: `src/py/vertebra/db/arrow.py::ArrowCursor`
