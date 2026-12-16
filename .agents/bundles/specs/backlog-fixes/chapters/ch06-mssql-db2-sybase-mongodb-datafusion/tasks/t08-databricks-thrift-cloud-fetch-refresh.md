---
type: Task
id: "ch06:t08"
chapter_id: ch06-mssql-db2-sybase-mongodb-datafusion
title: "Databricks Thrift Cloud Fetch URL refresh and timeout transience (#542)"
description: "Refresh expired presigned Cloud Fetch URLs in thrift_fetch.rs on 403/404 and classify Thrift network timeouts as transient DatabricksError::Timeout."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch06:t07"
read_set:
  - "src/rs/vertebra-databricks/src/thrift_fetch.rs:150-285"
  - "src/rs/vertebra-databricks/src/thrift_fetch.rs:400-440"
  - "src/rs/vertebra-databricks/src/thrift_client.rs:155-215"
  - "src/rs/vertebra-databricks/src/thrift_client.rs:555-575"
  - "src/rs/vertebra-databricks/src/errors.rs:234-286"
files:
  - src/rs/vertebra-databricks/src/thrift_fetch.rs
  - src/rs/vertebra-databricks/src/thrift_client.rs
  - src/rs/vertebra-databricks/src/errors.rs
tests:
  - src/rs/vertebra-databricks/tests/databricks_thrift_fetch_tests.rs
estimated_loc: 190
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: b663cba5b
sources:
  - id: dbx-thrift-fetch
    resource: "repo:src/rs/vertebra-databricks/src/thrift_fetch.rs::fetch_all_inner"
    title: "Databricks Thrift FetchResults and Cloud Fetch downloader"
tags:
  - databricks
  - thrift
  - cloud-fetch
  - rust
completed_at: 2026-12-16T15:43:19Z
blocked_reason: null
---

# Task ch06:t08 — Databricks Thrift Cloud Fetch URL refresh and timeout transience (#542)

## Objective & Scope Boundary

Refresh expired presigned Cloud Fetch URLs (`403`/`404`) during Thrift result fetching and ensure Thrift HTTP/operation timeouts classify as transient `DatabricksError::Timeout`[^dbx-thrift-fetch]. Completes the Databricks portion of GitHub issue `#542`.

## Bounded Read Manifest

- `src/rs/vertebra-databricks/src/thrift_fetch.rs:150-285` and `400-440` (`fetch_next_page`, `fetch_all_inner`, `fetch_all_to_shm_inner`)
- `src/rs/vertebra-databricks/src/thrift_client.rs:155-215` and `555-575` (`call_with_timeout`, `TOperationState::TimedOut`)
- `src/rs/vertebra-databricks/src/errors.rs:234-286` (`databricks_error_with` HTTP/Thrift/Timeout mapping)

## Contracts & Edge Cases

- In `src/rs/vertebra-databricks/src/thrift_fetch.rs`:
  - Track the `start_row_offset` (or page chunk batch) per `ThriftResultLink` downloaded from `TRowSetData::ResultLinks`.
  - When `client.downloader().download(&link.file_link, ...)` returns `Err(DownloadError::Expired { .. })`, re-fetch the link batch once via `FetchResults` (`FetchOrientation::First` / `FetchOrientation::Prior` or re-scanning pages for the matching `start_row_offset`), locate the refreshed `ThriftResultLink`, and retry the download once; if the retry also returns `Expired`, propagate `DownloadError::into_databricks_error()`.
  - Apply the same refresh helper to both `fetch_all_inner` and `fetch_all_to_shm_inner`.
- In `src/rs/vertebra-databricks/src/thrift_client.rs` and `errors.rs`:
  - Map `reqwest::Error::is_timeout()` (or `is_connect()`) in `call_with_timeout` to `DatabricksError::Timeout(...)` (so `is_transient=True`, `sqlstate="57014"` or `connection_failure` transient `True`) and map `TOperationState::TimedOut` to `DatabricksError::Timeout(...)` rather than non-transient `DatabricksError::Thrift`.
  - Ensure `DatabricksError::Thrift` with timeout SQLSTATE (`57014` / `HYT00` / `HYT01`) classifies as transient in `classify_sqlstate`.

## Test Matrix

- Extend `src/rs/vertebra-databricks/tests/databricks_thrift_fetch_tests.rs` with loopback HTTP + Thrift mock server tests verifying:
  - An expired (`403`/`404`) Cloud Fetch presigned link triggers a `FetchResults` refresh and succeeds on retry for both `fetch_all` and `fetch_all_to_shm`.
  - A doubly-expired Cloud Fetch link fails cleanly with `PRESIGNED_LINK_EXPIRED` without infinite retry.
  - Thrift network timeouts (`reqwest` timeout / `TOperationState::TimedOut`) map to transient Python exceptions (`is_transient is True`).

## Verification

```bash
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-databricks --all-targets -- -D warnings) && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks && make dev-ext EXT=databricks
```

## Acceptance Criteria

- Expired Thrift Cloud Fetch presigned URLs refresh automatically once via `FetchResults` and fail cleanly if still expired.
- Thrift network timeouts map to transient exceptions.
- `cargo test -p vertebra-databricks` and `cargo clippy` pass with zero warnings.

## Notes & Discoveries

- Serialized `FetchResults(FetchOrientation::First)` -> `FetchResults(FetchOrientation::Next)` link-refresh scans behind a per-fetch `tokio::sync::Mutex` so concurrent `PRESIGNED_PREFETCH_CONCURRENCY` link expirations do not interleave the stateful HiveServer2 operation cursor; when `closed_by_server` is true, expired links propagate `PRESIGNED_LINK_EXPIRED` without issuing a failing `FetchResults` RPC.
- `call_with_timeout` in `src/rs/vertebra-databricks/src/thrift_client.rs` was made `pub` (within `_databricks` crate) so integration tests can verify `reqwest::Error::is_timeout()` directly alongside `TOperationState::TimedOut`.
- `make lint` was not run across the full polyglot workspace because sibling `ch06` tasks are being edited concurrently in other crates; scoped `cargo fmt --all -- --check`, `cargo clippy -p vertebra-databricks --all-targets -- -D warnings`, `cargo test -p vertebra-databricks`, `make dev-ext EXT=databricks`, `mypy.stubtest vertebra._databricks`, and `pytest src/py/tests/unit/db/adapters/databricks/` all passed.
