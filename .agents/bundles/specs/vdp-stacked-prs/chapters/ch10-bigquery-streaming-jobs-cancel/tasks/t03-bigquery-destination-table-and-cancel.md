---
type: Task
id: "ch10:t03"
chapter_id: ch10-bigquery-streaming-jobs-cancel
title: "Add DestinationTableRef, submit_query_job_and_wait, cancel_job & OKF sync"
description: "Extract DestinationTableRef from configuration.query.destinationTable, add non-draining submit_query_job_and_wait and cancel_job in pure Rust, PyO3, and Python drivers, add mock/unit tests, and update OKF gcp-bigquery-and-spanner-drivers.md."
status: stable
state: completed
priority: P0
verification_strategy: behavior_tdd
worksheet_format: full
depends_on:
  - "ch10:t02"
read_set:
  - crates/vertebra-bigquery/src/codec.rs
  - crates/vertebra-bigquery/src/client.rs
  - crates/vertebra-bigquery/src/lib.rs
  - crates/vertebra-bigquery/tests/bigquery_wire_tests.rs
  - python/vertebra/db/adapters/bigquery/_native.pyi
  - python/vertebra/db/adapters/bigquery/config.py
  - python/vertebra/db/adapters/bigquery/core.py
  - python/vertebra/db/adapters/bigquery/driver.py
  - tests/unit/db/adapters/bigquery/test_driver.py
  - .agents/bundles/knowledge/domains/data/gcp-bigquery-and-spanner-drivers.md
  - .agents/bundles/knowledge/domains/data/database-driver-limitations.md
files:
  - crates/vertebra-bigquery/src/codec.rs
  - crates/vertebra-bigquery/src/client.rs
  - crates/vertebra-bigquery/src/lib.rs
  - python/vertebra/db/adapters/bigquery/_native.pyi
  - python/vertebra/db/adapters/bigquery/driver.py
  - .agents/bundles/knowledge/domains/data/gcp-bigquery-and-spanner-drivers.md
  - .agents/bundles/knowledge/domains/data/database-driver-limitations.md
tests:
  - crates/vertebra-bigquery/src/codec.rs
  - crates/vertebra-bigquery/tests/bigquery_wire_tests.rs
  - tests/unit/db/adapters/bigquery/test_driver.py
estimated_loc: 360
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: null
claimed_at: null
commit: "182b1beef"
sources:
  - id: bq-codec
    resource: repo:crates/vertebra-bigquery/src/codec.rs::BigQueryQueryOptions
    title: "BigQuery REST v2 codec types and check_rest_error helper"
  - id: bq-client
    resource: repo:crates/vertebra-bigquery/src/client.rs::BigQueryClient
    title: "BigQuery REST v2 jobs.insert and polling implementation"
  - id: bq-lib
    resource: repo:crates/vertebra-bigquery/src/lib.rs::SyncBigQueryClient
    title: "PyO3 sync and async BigQuery client bindings"
  - id: bq-pyi
    resource: repo:python/vertebra/db/adapters/bigquery/_native.pyi
    title: "BigQuery native extension type stubs"
  - id: bq-driver
    resource: repo:python/vertebra/db/adapters/bigquery/driver.py::SyncBigQueryDriver
    title: "Python sync and async BigQuery drivers and protocols"
  - id: bq-wire-tests
    resource: repo:crates/vertebra-bigquery/tests/bigquery_wire_tests.rs
    title: "BigQuery mock HTTP and wire integration tests"
  - id: okf-gcp-bq
    resource: repo:.agents/bundles/knowledge/domains/data/gcp-bigquery-and-spanner-drivers.md
    title: "OKF GCP BigQuery and Spanner architecture chapter"
tags:
  - bigquery
  - jobs-api
  - cancellation
  - pyo3
  - okf
---

# `ch10:t03` — Add `DestinationTableRef`, `submit_query_job_and_wait`, `cancel_job` & OKF Sync

## Objective & Scope Boundary

Complete `#721` by adding `DestinationTableRef` extraction from `configuration.query.destinationTable` (`codec.rs`), non-draining `submit_query_job_and_wait(...) -> DestinationTableRef` (polling `jobs.get` until `status.state == "DONE"` without fetching REST JSON rows), and `cancel_job(project_id, location, job_id)` (`POST .../jobs/{jobId}/cancel`) in pure Rust (`--no-default-features`), PyO3 (`SyncBigQueryClient` / `AsyncBigQueryClient`), and Python (`SyncBigQueryDriver` / `AsyncBigQueryDriver`), plus explicit `snapshot_time_unix_micros: int | None = None` on `Sync/AsyncBigQueryClientProtocol.read_table_arrow` and `Sync/AsyncBigQueryDriver.select_to_arrow` (with fail-closed or explicit `FOR SYSTEM_TIME AS OF TIMESTAMP_MICROS(...)` REST fallback) and OKF documentation sync.

Out of scope: `arrow-ipc` compression (`ch10:t01`), `read_table_stream` internals (`ch10:t02`), and DataFusion `TableProvider` integration (`ch16`).

## Bounded Read Manifest

- `crates/vertebra-bigquery/src/codec.rs` — `BigQueryQueryOptions`, `check_rest_error`, `decode_single_query_response`.
- `crates/vertebra-bigquery/src/client.rs` — `build_jobs_insert_payload`, `build_get_query_results_url`, `collect_query_response_pages_with_policy`, `send_rest_json`.
- `crates/vertebra-bigquery/src/lib.rs` — `impl_bigquery_client_pymethods!`, `SyncBigQueryClient`, `AsyncBigQueryClient`, `#[cfg(feature = "pyo3")]` boundaries.
- `crates/vertebra-bigquery/tests/bigquery_wire_tests.rs` — mock HTTP server patterns for BigQuery REST v2.
- `python/vertebra/db/adapters/bigquery/{_native.pyi,config.py,core.py,driver.py}` — native stubs, protocols, and sync/async drivers.
- `tests/unit/db/adapters/bigquery/test_driver.py` — BigQuery driver mock/unit test patterns.
- `.agents/bundles/knowledge/domains/data/{gcp-bigquery-and-spanner-drivers.md,database-driver-limitations.md}` — OKF chapters to update.

## Symbol & Signature Contracts

1. **Codec Types & Extraction (`crates/vertebra-bigquery/src/codec.rs`)**:
   - `#[derive(Debug, Clone, PartialEq, Eq)] pub struct DestinationTableRef { pub project_id: String, pub dataset_id: String, pub table_id: String, pub job_id: Option<String>, pub location: Option<String> }` in `codec.rs`[^bq-codec] provides:
     - `pub fn table_resource(&self) -> String` returning `format!("projects/{}/datasets/{}/tables/{}", self.project_id, self.dataset_id, self.table_id)`.
   - `#[derive(Debug, Clone, PartialEq, Eq)] pub struct BigQueryCancelJobResult { pub project_id: String, pub job_id: String, pub location: Option<String>, pub state: String }`.
   - `pub fn extract_destination_table_ref(resp: &Value) -> Result<DestinationTableRef, BigQueryError>`: reads `resp["configuration"]["query"]["destinationTable"]` (`projectId`, `datasetId`, `tableId`) plus `resp["jobReference"]` (`jobId`, `location`); rejects missing or empty `projectId`/`datasetId`/`tableId` with `BigQueryError::InvalidArgument`.
2. **Rust Client Methods (`crates/vertebra-bigquery/src/client.rs`)**:
   - `pub async fn submit_query_job_and_wait(&self, sql: &str, params: &[BigQueryQueryParameter], options: &BigQueryQueryOptions) -> Result<DestinationTableRef, BigQueryError>` on `BigQueryClient`[^bq-client] performs:
     - Rejects closed client (`ensure_open()`) and `options.dry_run == true` (`BigQueryError::InvalidArgument`).
     - Submits `POST {rest_endpoint}/bigquery/v2/projects/{project_id}/jobs` via `build_jobs_insert_payload` and calls `check_rest_error(&resp)?`.
     - Loops while `status.state != "DONE"` polling `GET .../projects/{project_id}/jobs/{job_id}?location={location}` (URL-encoded via `url::Url`, reusing exponential backoff, `max_polls`, and `job_timeout_ms` deadline enforcement, calling `check_rest_error` on each poll). Never calls `jobs.getQueryResults`.
     - Returns `extract_destination_table_ref(&current)`.
   - `pub async fn cancel_job(&self, project_id: &str, location: Option<&str>, job_id: &str) -> Result<BigQueryCancelJobResult, BigQueryError>`:
     - Rejects closed client, empty `job_id`, and empty effective `project_id` (falling back to `&self.config.project_id` when `project_id.trim().is_empty()`).
     - Sends `POST .../bigquery/v2/projects/{eff_project}/jobs/{job_id}/cancel` with optional `?location={loc}` encoded via `url::Url::path_segments_mut` and `query_pairs_mut`.
     - Checks `check_rest_error(&resp)?` and returns `BigQueryCancelJobResult` extracted from `resp["job"]` (or top-level `jobReference`/`status`).
3. **PyO3 Bindings (`crates/vertebra-bigquery/src/lib.rs`)**:
   - Expose these PyO3 methods in `lib.rs`[^bq-lib] on both `SyncBigQueryClient` (blocking via `py.detach`) and `AsyncBigQueryClient` (returning `TaskAwaitable`):
     - `submit_query_job_and_wait(sql, params_json=None, session_id=None, create_session=False, destination_table=None, write_disposition=None, maximum_bytes_billed=None, job_timeout_ms=None, priority=None, labels=None)` -> `dict` (`BigQueryDestinationTableRef` TypedDict: `project_id`, `dataset_id`, `table_id`, `job_id`, `location`, `table_resource`).
     - `cancel_job(job_id, *, project_id=None, location=None)` -> `dict` (`BigQueryCancelJobResult` TypedDict: `project_id`, `job_id`, `location`, `state`).
     - Optional `snapshot_time_unix_micros: int | None = None` trailing keyword parameter on `read_table_arrow` (preserving full backwards compatibility with positional callers).
4. **Python Stubs & Drivers (`_native.pyi`, `driver.py`)**:
   - Add `BigQueryDestinationTableRef` and `BigQueryCancelJobResult` `TypedDict` definitions plus method signatures on `SyncBigQueryClient` and `AsyncBigQueryClient` (including trailing `snapshot_time_unix_micros: int | None = None` on `read_table_arrow`) in `_native.pyi`[^bq-pyi] (must pass `stubtest` and `mypy`/`pyright`).
   - Update `SyncBigQueryClientProtocol` and `AsyncBigQueryClientProtocol` in `driver.py` to declare `submit_query_job_and_wait(...)`, `cancel_job(...)`, and trailing `snapshot_time_unix_micros: int | None = None` on `read_table_arrow`.
   - Update `SyncBigQueryDriver` and `AsyncBigQueryDriver`[^bq-driver] to expose:
     - `submit_query_job_and_wait(...)` and `cancel_job(job_id: str, *, project_id: str | None = None, location: str | None = None)`, defaulting `project_id` to `self.project_id` and `location` to `self.config.location` and annotating SQL with `SqlTracePropagator`.
     - `snapshot_time_unix_micros: int | None = None` keyword parameter on `select_to_arrow(...)`, forwarding it to `client.read_table_arrow(...)` on the Storage Read path. When `snapshot_time_unix_micros` is set (`is not None`) and execution takes or falls back to the REST SQL path: either fail closed with `ValueError` (always fail closed when `sql` is an arbitrary SQL query rather than a bare table reference) or emit explicit `FOR SYSTEM_TIME AS OF TIMESTAMP_MICROS(<int>)` for validated bare table references — never silently drop `snapshot_time_unix_micros` and return current-head data.
5. **OKF Sync**:
   - Update `.agents/bundles/knowledge/domains/data/gcp-bigquery-and-spanner-drivers.md`[^okf-gcp-bq] (and `database-driver-limitations.md` if needed) in present tense covering LZ4/ZSTD IPC validation, `read_table_stream` (`ArrowStreamSource`), `snapshot_time`, `offset` resume, gRPC `ca_pem`, `submit_query_job_and_wait`, and `cancel_job`.

## Edge Cases & Error Semantics

| Case | Behavior | Expected Result |
| --- | --- | --- |
| `jobs.insert` returns `status.state == "DONE"` immediately with anonymous `_anon_table` | Skips `jobs.get` polling | Returns `DestinationTableRef` immediately with zero extra HTTP calls |
| `jobs.insert` returns `RUNNING`, then two `jobs.get` calls return `RUNNING` and `DONE` | Polls `GET .../jobs/{jobId}?location={loc}` only | Never requests `/queries/{jobId}` (`getQueryResults`); returns `DestinationTableRef` |
| `jobs.get` returns `status.state == "DONE"` with `status.errorResult` | `check_rest_error` catches job failure | Raises `BigQueryError::Api` with server error reason |
| `jobs.get` never reaches `DONE` before `job_timeout_ms` or poll budget | Stops polling on deadline | Raises `BigQueryError::Api` (`status: 504`, `canonical_status: "DEADLINE_EXCEEDED"`) |
| Completed job has no `configuration.query.destinationTable` (e.g., DDL) | `extract_destination_table_ref` validates required fields | Returns `BigQueryError::InvalidArgument` |
| `cancel_job` called with empty `job_id` or closed client | Validated before HTTP dispatch | Returns `BigQueryError::InvalidArgument` |
| `cancel_job` with special characters in `job_id` or `location` | Encoded via `url::Url::path_segments_mut` and `query_pairs_mut` | Safe path/query encoding; zero path-traversal injection |
| `submit_query_job_and_wait` called with `dry_run = true` | Rejected locally | Returns `BigQueryError::InvalidArgument` |
| `select_to_arrow(..., snapshot_time_unix_micros=...)` falls back to REST or receives raw SQL query | Fails closed (`ValueError`) on arbitrary queries or when REST fallback cannot apply snapshot time, or emits explicit `FOR SYSTEM_TIME AS OF TIMESTAMP_MICROS(<int>)` on validated bare table references | Never silently drops `snapshot_time_unix_micros` to read latest head data |

## Public-Seam Test Blueprint

1. **Codec unit tests (`crates/vertebra-bigquery/src/codec.rs`)**: Verify `extract_destination_table_ref` extracts explicit and anonymous `destinationTable` payloads, formats `table_resource()`, and rejects missing `projectId`/`datasetId`/`tableId`.
2. **Rust mock HTTP wire tests (`crates/vertebra-bigquery/tests/bigquery_wire_tests.rs`)**:
   - In `bigquery_wire_tests.rs`[^bq-wire-tests], `submit_query_job_and_wait` asserts `POST /bigquery/v2/projects/proj/jobs` -> `GET /bigquery/v2/projects/proj/jobs/{id}?location=US` polling sequence, explicitly asserting zero requests hit `/queries/`, and verifies `DestinationTableRef` fields, `errorResult` failure, and timeout handling.
   - `cancel_job` asserts `POST /bigquery/v2/projects/proj/jobs/{job_id}/cancel?location=EU`, verifies parsed `BigQueryCancelJobResult`, and verifies error propagation on HTTP 404 / closed client / empty `job_id`.
3. **Python driver unit tests (`tests/unit/db/adapters/bigquery/test_driver.py`)**: Test `SyncBigQueryDriver` and `AsyncBigQueryDriver` `submit_query_job_and_wait(...)`, `cancel_job(...)`, and `select_to_arrow(..., snapshot_time_unix_micros=...)` against both stub clients and native `SyncBigQueryClient`/`AsyncBigQueryClient` (verifying default `project_id`/`location` inheritance, trace propagation, `snapshot_time_unix_micros` forwarding to `read_table_arrow`, fail-closed rejection or `FOR SYSTEM_TIME AS OF TIMESTAMP_MICROS(...)` on REST fallback when `snapshot_time_unix_micros` is set, and error propagation).

## Verification

```bash
cargo fmt --all -- --check && cargo check -p vertebra-bigquery --no-default-features && cargo test -p vertebra-bigquery && cargo clippy -p vertebra-bigquery --all-targets -- -D warnings && uv run --no-sync pytest tests/unit/db/adapters/bigquery/ -q --tb=short && uv run --no-sync ruff check python/vertebra/db/adapters/bigquery/ tests/unit/db/adapters/bigquery/ && uv run --no-sync mypy python/vertebra/db/adapters/bigquery/ && flow okf validate --strict --json
```

## Acceptance Criteria

- [x] `DestinationTableRef` extracts `configuration.query.destinationTable` and formats `projects/{p}/datasets/{d}/tables/{t}`.
- [x] `submit_query_job_and_wait` submits via `jobs.insert`, polls `jobs.get` until `DONE` without calling `jobs.getQueryResults`, and handles `errorResult` and deadline timeouts cleanly.
- [x] `cancel_job` invokes `POST .../jobs/{jobId}/cancel` with URL-encoded path/query parameters and returns structured cancel status.
- [x] Both methods compile cleanly in pure Rust (`--no-default-features`), are bound in PyO3 (`SyncBigQueryClient`, `AsyncBigQueryClient`), typed in `_native.pyi`, and exposed on `SyncBigQueryDriver` / `AsyncBigQueryDriver`, alongside `snapshot_time_unix_micros: int | None = None` on `Sync/AsyncBigQueryClientProtocol.read_table_arrow` and `Sync/AsyncBigQueryDriver.select_to_arrow` with fail-closed or `FOR SYSTEM_TIME AS OF TIMESTAMP_MICROS(...)` REST fallback semantics.
- [x] Unit/mock tests pass in Rust and Python (`tests/unit/db/adapters/bigquery/test_driver.py` covering `submit_query_job_and_wait`, `cancel_job`, and `snapshot_time_unix_micros` forwarding + REST fallback), and `.agents/bundles/knowledge/domains/data/gcp-bigquery-and-spanner-drivers.md` passes `flow okf validate --strict --json`.

## Notes & Discoveries

- `BigQueryClient::jobs_url` already exists on `BigQueryClient`; add a pre-parsed `jobs_base_url: Option<url::Url>` mirror of `queries_base_url` so `jobs.get` and `jobs.cancel` construct safe URLs without string interpolation.
- Coordinate `_native.pyi` stubs with `stubtest` (matching exact PyO3 default values and parameter names on `SyncBigQueryClient` and `AsyncBigQueryClient`).

[^bq-codec]: `crates/vertebra-bigquery/src/codec.rs::BigQueryQueryOptions`
[^bq-client]: `crates/vertebra-bigquery/src/client.rs::BigQueryClient`
[^bq-lib]: `crates/vertebra-bigquery/src/lib.rs::SyncBigQueryClient`
[^bq-pyi]: `python/vertebra/db/adapters/bigquery/_native.pyi`
[^bq-driver]: `python/vertebra/db/adapters/bigquery/driver.py::SyncBigQueryDriver`
[^bq-wire-tests]: `crates/vertebra-bigquery/tests/bigquery_wire_tests.rs`
[^okf-gcp-bq]: `.agents/bundles/knowledge/domains/data/gcp-bigquery-and-spanner-drivers.md`
