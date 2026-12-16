---
type: Task
id: "ch05:t01"
chapter_id: ch05-duckdb-sqlite-bigquery-spanner-databricks
title: "Fix DuckDB TIMESTAMP/UUID result types and httpfs 401/403 retry (#464)"
description: "Decode DuckDB TIMESTAMP unit variants and UUID columns to exact datetime and uuid.UUID values and retry httpfs calls once after 401/403 dynamic-secret refresh."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-duckdb/src/values.rs:353-456"
  - "src/rs/vertebra-duckdb/src/exec.rs:164-220"
  - "src/rs/vertebra-duckdb/src/inner.rs:60-135"
  - "src/rs/vertebra-duckdb/src/cursor.rs:130-290"
  - "src/rs/vertebra-duckdb/src/wire_encode.rs:1-70"
  - "src/rs/vertebra-duckdb/src/client.rs:55-70"
  - "src/py/vertebra/db/adapters/duckdb/driver.py:711-735"
  - "src/py/vertebra/db/adapters/duckdb/driver.py:1203-1227"
files:
  - src/rs/vertebra-duckdb/src/values.rs
  - src/rs/vertebra-duckdb/src/exec.rs
  - src/rs/vertebra-duckdb/src/inner.rs
  - src/rs/vertebra-duckdb/src/cursor.rs
  - src/rs/vertebra-duckdb/src/wire_encode.rs
  - src/rs/vertebra-duckdb/src/client.rs
  - src/py/vertebra/db/adapters/duckdb/driver.py
tests:
  - src/py/tests/unit/db/adapters/duckdb/test_driver.py
  - src/py/tests/unit/db/adapters/duckdb/test_cursor.py
  - src/py/tests/unit/db/adapters/duckdb/test_gcs_auth.py
estimated_loc: 260
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 09acc1c10
sources:
  - id: duck-values
    resource: repo:src/rs/vertebra-duckdb/src/values.rs::duck_value_to_py
    title: "DuckDB Rust-to-Python value conversion"
  - id: duck-exec
    resource: repo:src/rs/vertebra-duckdb/src/exec.rs::collect_rows
    title: "DuckDB query row collection and logical types"
  - id: duck-driver
    resource: repo:src/py/vertebra/db/adapters/duckdb/driver.py::_wrap_secret_call
    title: "DuckDB sync/async dynamic secret wrapper"
tags:
  - duckdb
  - timestamp
  - uuid
  - httpfs
completed_at: 2026-12-16T14:43:45Z
blocked_reason: null
---

# Task ch05:t01 — Fix DuckDB TIMESTAMP/UUID result types and httpfs 401/403 retry (#464)

## Objective & Scope Boundary

Fix `TIMESTAMP` (all unit variants and timezone-aware `TIMESTAMPTZ` vs naive `TIMESTAMP`) and `UUID` column decoding in `vertebra-duckdb` (`values.rs`, `exec.rs`)[^duck-values][^duck-exec], and retry once when `httpfs` dynamic-secret calls fail with HTTP 401/403 (`duckdb/driver.py`)[^duck-driver]. Covers GitHub issue `#464` only.

## Bounded Read Manifest

- `src/rs/vertebra-duckdb/src/values.rs:353-456` (`duck_value_to_py`)
- `src/rs/vertebra-duckdb/src/exec.rs:164-220` (`collect_rows`)
- `src/py/vertebra/db/adapters/duckdb/driver.py:711-735` (`SyncDuckDBDriver._wrap_secret_call`, `_on_native_error`)
- `src/py/vertebra/db/adapters/duckdb/driver.py:1203-1227` (`AsyncDuckDBDriver._wrap_secret_call`, `_on_native_error`)

## Contracts & Edge Cases

- Replace `json_col_flags: Vec<bool>` on `QueryResultSet` (`inner.rs`) and `StatementOutcome` (`inner.rs`, `exec.rs`, `cursor.rs`, `wire_encode.rs`, `client.rs`) with a per-column hint vector `column_hints: Vec<ColumnHint>` (`ColumnHint::{Plain, Json, Uuid, TimestampTz}`), keeping an empty vector as the "all plain" fast path in `cursor.rs`. Populate `column_hints` in `collect_rows` (`exec.rs`) from `stmt.column_logical_type(idx)`. Update `cursor.rs` to decode `ColumnHint::Uuid` text values into `uuid.UUID` and pass a timezone-aware flag into `duck_value_to_py` (`values.rs`) so plain `TIMESTAMP`/`TIMESTAMP_S`/`TIMESTAMP_MS`/`TIMESTAMP_NS` decode to naive `datetime` and `TIMESTAMPTZ` stays UTC-aware, while keeping `wire_encode.rs` and `client.rs` compiling with unchanged wire text representation (no `DuckCell` type and no `broker.rs` change).
- Decode `UUID` values into Python `uuid.UUID` instances and decode `TIMESTAMP` variants cleanly (including negative pre-1970 timestamps via `div_euclid`/`rem_euclid` without truncation drift, naive `datetime` for `TIMESTAMP`, UTC-aware `datetime` for `TIMESTAMPTZ`).
- Update `_on_native_error` in `SyncDuckDBDriver` and `AsyncDuckDBDriver` to return `bool` indicating whether a 401/403 credential invalidation and refresh succeeded. Update `_wrap_secret_call` (sync and async) to retry the native call at most once when `_on_native_error` refreshed credentials, propagating any error on the second attempt without infinite loops.

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/duckdb/test_cursor.py` and `test_driver.py` with `@pytest.mark.parametrize`:
  - `TIMESTAMP`, `TIMESTAMP_S`, `TIMESTAMP_MS`, `TIMESTAMP_NS`, `TIMESTAMPTZ`, pre-1970 timestamps, and `UUID` columns round-trip to exact `datetime.datetime` and `uuid.UUID` types (`isinstance(val, uuid.UUID)`).
  - Transient HTTP 401/403 failures refresh dynamic secrets and succeed on the single automatic retry in both sync and async modes, while persistent 401/403 errors refresh once and raise on the retry.
- Update `src/py/tests/unit/db/adapters/duckdb/test_gcs_auth.py` to assert transient 401/403 recovery on retry alongside persistent error propagation.

## Verification

```bash
make dev-ext EXT=duckdb && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-duckdb && uv run --no-sync ruff check src/py/vertebra/db/adapters/duckdb/driver.py src/py/tests/unit/db/adapters/duckdb/ && uv run --no-sync mypy src/py/vertebra/db/adapters/duckdb/driver.py src/py/tests/unit/db/adapters/duckdb/ && uv run --no-sync pytest src/py/tests/unit/db/adapters/duckdb/test_cursor.py src/py/tests/unit/db/adapters/duckdb/test_driver.py src/py/tests/unit/db/adapters/duckdb/test_gcs_auth.py -q --tb=short
```

## Acceptance Criteria

- DuckDB `TIMESTAMP` unit variants and `UUID` columns decode to exact Python `datetime` and `uuid.UUID` instances.
- HTTP 401/403 `httpfs` rejections refresh dynamic secrets and retry once in both `SyncDuckDBDriver` and `AsyncDuckDBDriver`.
- `make dev-ext EXT=duckdb`, `cargo test`, `ruff`, `mypy`, and DuckDB unit tests pass with zero errors.

## Notes & Discoveries

- Out-of-scope test impact: `src/py/tests/unit/extensions/sqlspec/adapters/test_duckdb.py:170,179` (`test_duckdb_uuid_decimal_and_datetime_parameters_round_trip`) asserts `session.select_value("select ?::timestamp", sample_dt) == sample_dt` with `sample_dt = datetime(2026, 4, 15, 10, 30, 45, tzinfo=UTC)`. Because `TIMESTAMP` now decodes to naive `datetime` (while `TIMESTAMPTZ` decodes to UTC-aware `datetime`), those two assertions fail until updated to `?::timestamptz` or naive `sample_dt`.
- Live GCS/S3 `httpfs` endpoints were not contacted; 401/403 retry recovery was verified using `_SyncTransientClient`/`_AsyncTransientClient` and `_SyncClientFaultProxy`/`_AsyncClientFaultProxy` against real `SyncDuckDBClient`/`AsyncDuckDBClient` and local mock GCS token server.
- Shared `.agents/bundles/knowledge/**` limitation chapters were left untouched per `ch05/spec.md` Non-Goals (owned by `ch12-packaging-and-docs`).
