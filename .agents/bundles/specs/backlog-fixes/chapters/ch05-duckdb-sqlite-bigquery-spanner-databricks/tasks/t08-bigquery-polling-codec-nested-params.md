---
type: Task
id: "ch05:t08"
chapter_id: ch05-duckdb-sqlite-bigquery-spanner-databricks
title: "Add BigQuery polling backoff, strict codec decoding, BEGIN TRANSACTION promotion, and nested params (#541)"
description: "Bound BigQuery jobComplete=false polling with backoff/timeout, return typed errors instead of lossy codec fallbacks, promote BEGIN TRANSACTION scripts, and parse nested ARRAY/STRUCT/RANGE descriptors."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-bigquery/src/client.rs:915-990"
  - "src/rs/vertebra-bigquery/src/codec.rs:445-499"
  - "src/rs/vertebra-bigquery/src/codec.rs:631-645"
  - "src/rs/vertebra-bigquery/src/codec.rs:924-953"
  - "src/rs/vertebra-bigquery/src/codec.rs:1006-1054"
  - "src/rs/vertebra-bigquery/src/lib.rs:490-498"
  - "src/rs/vertebra-bigquery/src/lib.rs:658-666"
files:
  - src/rs/vertebra-bigquery/src/client.rs
  - src/rs/vertebra-bigquery/src/codec.rs
  - src/rs/vertebra-bigquery/src/lib.rs
tests:
  - src/py/tests/unit/db/adapters/bigquery/test_cursor.py
estimated_loc: 210
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: bq-client
    resource: repo:src/rs/vertebra-bigquery/src/client.rs::BigQueryClient.collect_query_response_pages
    title: "BigQuery REST polling loop"
  - id: bq-codec
    resource: repo:src/rs/vertebra-bigquery/src/codec.rs::parse_query_parameters_json
    title: "BigQuery parameter parsing, cell decoding, and jobs.insert promotion"
tags:
  - bigquery
  - polling
  - codec
  - rust
completed_at: 2026-12-16T01:52:51Z
blocked_reason: null
---

# Task ch05:t08 — Add BigQuery polling backoff, strict codec decoding, BEGIN TRANSACTION promotion, and nested params (#541)

## Objective & Scope Boundary

Fix the BigQuery bugs in GitHub issue `#541` (`vertebra-bigquery/src/client.rs`, `codec.rs`, and `lib.rs`)[^bq-client][^bq-codec]: bounded exponential backoff on `jobComplete=false` polling, strict typed decoding errors in `codec.rs` (with Python error mapping at `lib.rs` callers), `BEGIN TRANSACTION` promotion in `requires_jobs_insert_sql`, and nested `ARRAY`/`STRUCT`/`RANGE` `{parameterType, parameterValue}` parsing. Spanner `#541` fixes live in `ch05:t12`.

## Bounded Read Manifest

- `src/rs/vertebra-bigquery/src/client.rs:915-990` (`collect_query_response_pages`)
- `src/rs/vertebra-bigquery/src/codec.rs:445-499` (`parse_query_parameters_json`)
- `src/rs/vertebra-bigquery/src/codec.rs:631-645` (`BigQueryArrowCompression::from_str_opt`)
- `src/rs/vertebra-bigquery/src/codec.rs:924-953` (`decode_cell_value` for `BOOL`, `INT64`, `FLOAT64`, `BYTES`)
- `src/rs/vertebra-bigquery/src/codec.rs:1006-1054` (`requires_jobs_insert_sql` and unit tests)
- `src/rs/vertebra-bigquery/src/lib.rs:490-498` and `658-666` (`BigQueryArrowCompression::from_str_opt` callers in `SyncBigQueryClient` and `AsyncBigQueryClient`)

## Contracts & Edge Cases

- Add bounded exponential backoff (`tokio::time::sleep` starting e.g. at `50ms`, doubling up to `2s`) plus max poll iteration / timeout deadline check in `collect_query_response_pages`, returning `BigQueryError::Timeout` / `BigQueryError::Api` when exceeded rather than tight-looping indefinitely.
- Replace silent lossy fallbacks in `codec.rs`:
  - `decode_cell_value` (or `try_decode_cell_value` returning `Result<BigQueryCellValue, BigQueryError>`) fails with `BigQueryError::InvalidArgument` / `Protocol` on invalid base64 `BYTES`, invalid `BOOL` strings/types, and unparseable `INT64` / `FLOAT64` strings rather than silently returning `false`, `0`, `0.0`, or raw UTF-8 bytes.
  - `BigQueryArrowCompression::from_str_opt` returns `Result<BigQueryArrowCompression, BigQueryError>` rejecting unknown codec names instead of defaulting silently to `Lz4Frame`; update both callers in `src/rs/vertebra-bigquery/src/lib.rs:494` and `662` to map the `Result` via `.map_err(|e| bigquery_error_to_py(py, e))?`.
- Update `requires_jobs_insert_sql` to promote `BEGIN TRANSACTION` multi-statement scripts (and standalone `BEGIN TRANSACTION` if required per REST contract; update the unit test at `src/rs/vertebra-bigquery/src/codec.rs:1052` accordingly).
- Update `parse_query_parameters_json` `{parameterType, parameterValue}` handling to preserve nested `arrayType`/`arrayValues`, `structTypes`/`structValues`, and `rangeElementType`/`rangeValue` instead of only top-level `type`/`value`.

## Test Matrix

- Add Rust `#[cfg(test)]` tests in `client.rs` and `codec.rs` verifying:
  - Polling `jobComplete=false` respects backoff and errors cleanly when poll budget is exhausted.
  - Invalid `BYTES` base64, `BOOL`, `INT64`, `FLOAT64`, and unknown compression codecs return typed errors.
  - `BEGIN TRANSACTION` promotion and nested `ARRAY`/`STRUCT`/`RANGE` `{parameterType, parameterValue}` parsing round-trip cleanly.
- Extend `src/py/tests/unit/db/adapters/bigquery/test_cursor.py` to cover strict decode errors and nested parameter descriptors through Python bindings.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-bigquery && make dev-ext EXT=bigquery && uv run --no-sync pytest src/py/tests/unit/db/adapters/bigquery/test_cursor.py -q --tb=short
```

## Acceptance Criteria

- All BigQuery items in issue `#541` pass Rust and Python unit tests with zero silent lossy fallbacks or tight-loop polling.
- `cargo test -p vertebra-bigquery`, `make dev-ext EXT=bigquery`, and `test_cursor.py` pass cleanly.
