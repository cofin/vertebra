---
type: Task
id: "ch06:t07"
chapter_id: ch06-mssql-db2-sybase-mongodb-datafusion
title: "Databricks Thrift i32 overflow error handling and orientation encoding (#542)"
description: "Replace i32::try_from(...).expect(...) panics in BinaryWriter with Result<(), DatabricksError> and add FetchOrientation support to encode_fetch_results_req."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-databricks/src/thrift_proto.rs:115-195"
  - "src/rs/vertebra-databricks/src/thrift_types.rs:35-60"
  - "src/rs/vertebra-databricks/src/thrift_types.rs:145-170"
  - "src/rs/vertebra-databricks/src/thrift_types.rs:505-665"
  - "src/rs/vertebra-databricks/src/thrift_decode.rs:880-1155"
  - "src/rs/vertebra-databricks/src/thrift_client.rs:230-265"
  - "src/rs/vertebra-databricks/src/thrift_client.rs:315-335"
  - "src/rs/vertebra-databricks/src/thrift_client.rs:445-610"
  - "src/rs/vertebra-databricks/src/thrift_fetch.rs:145-165"
  - "src/rs/vertebra-databricks/tests/databricks_client_tests.rs:39-170"
  - "src/rs/vertebra-databricks/tests/databricks_thrift_fetch_tests.rs:45-585"
files:
  - src/rs/vertebra-databricks/src/thrift_proto.rs
  - src/rs/vertebra-databricks/src/thrift_types.rs
  - src/rs/vertebra-databricks/src/thrift_decode.rs
  - src/rs/vertebra-databricks/src/thrift_client.rs
  - src/rs/vertebra-databricks/src/thrift_fetch.rs
tests:
  - src/rs/vertebra-databricks/tests/databricks_thrift_tests.rs
  - src/rs/vertebra-databricks/tests/databricks_client_tests.rs
  - src/rs/vertebra-databricks/tests/databricks_thrift_fetch_tests.rs
estimated_loc: 200
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: b663cba5b
sources:
  - id: dbx-thrift-proto
    resource: "repo:src/rs/vertebra-databricks/src/thrift_proto.rs::BinaryWriter"
    title: "Databricks Thrift binary writer"
tags:
  - databricks
  - thrift
  - rust
  - protocol
completed_at: 2026-12-16T15:32:36Z
blocked_reason: null
---

# Task ch06:t07 — Databricks Thrift i32 overflow error handling and orientation encoding (#542)

## Objective & Scope Boundary

Eliminate panicking `i32::try_from(...).expect(...)` length casts in `BinaryWriter` (`thrift_proto.rs`) by returning `Result<(), DatabricksError>`, update all callers in `thrift_types.rs`, `thrift_decode.rs`, `thrift_client.rs`, `thrift_fetch.rs`, and the Databricks integration tests, and support `FetchOrientation` (`FETCH_NEXT`, `FETCH_FIRST`, `FETCH_PRIOR`) in `encode_fetch_results_req_with_orientation`[^dbx-thrift-proto]. Covers the Thrift protocol encoding portion of GitHub issue `#542`.

## Bounded Read Manifest

- `src/rs/vertebra-databricks/src/thrift_proto.rs:115-195` (`write_message_begin`, `write_bytes`, `write_string`, `write_list_begin`, `write_map_begin`)
- `src/rs/vertebra-databricks/src/thrift_types.rs:35-60`, `145-170`, `505-665` (`BinaryWriter` callers and `encode_*_req` encoders)
- `src/rs/vertebra-databricks/src/thrift_decode.rs:880-1155` (test helpers calling `BinaryWriter`)
- `src/rs/vertebra-databricks/src/thrift_client.rs:230-265`, `315-335`, `445-610` (`encode_*_req` callers)
- `src/rs/vertebra-databricks/src/thrift_fetch.rs:145-165` (`encode_fetch_results_req` caller)
- `src/rs/vertebra-databricks/tests/databricks_client_tests.rs:39-170` and `src/rs/vertebra-databricks/tests/databricks_thrift_fetch_tests.rs:45-585` (`BinaryWriter` test helpers)

## Contracts & Edge Cases

- In `src/rs/vertebra-databricks/src/thrift_proto.rs`:
  - Add a fallible helper `checked_i32_len(len: usize, kind: &str) -> Result<i32, DatabricksError>` returning `DatabricksError::Codec(format!("Thrift {kind} length {len} exceeds i32::MAX"))`.
  - Update `write_message_begin`, `write_bytes`, `write_string`, `write_list_begin`, and `write_map_begin` to return `Result<(), DatabricksError>`.
- In `src/rs/vertebra-databricks/src/thrift_types.rs`:
  - Propagate `?` from `BinaryWriter` fallible calls through `write` helpers and `encode_*_req` functions so they return `Result<Vec<u8>, DatabricksError>`.
  - Expose `pub enum FetchOrientation { Next = 0, Prior = 1, Relative = 2, Absolute = 3, First = 4 }` and `pub fn encode_fetch_results_req_with_orientation(seq_id: i32, op: &TOperationHandle, orientation: FetchOrientation, max_rows: i64) -> Result<Vec<u8>, DatabricksError>` (keeping `encode_fetch_results_req` delegating with `FetchOrientation::Next`).
- In `src/rs/vertebra-databricks/src/thrift_client.rs` (lines 237, 249, 259, 322, 451, 502, 579, 587, 600) and `src/rs/vertebra-databricks/src/thrift_fetch.rs` (line 154):
  - Propagate `?` from all fallible `encode_*_req` calls.
- Update `BinaryWriter` test fixtures in `src/rs/vertebra-databricks/src/thrift_decode.rs`, `src/rs/vertebra-databricks/tests/databricks_thrift_tests.rs`, `src/rs/vertebra-databricks/tests/databricks_client_tests.rs`, and `src/rs/vertebra-databricks/tests/databricks_thrift_fetch_tests.rs` for the fallible encoder signatures.

## Test Matrix

- Add unit tests in `thrift_proto.rs` and `src/rs/vertebra-databricks/tests/databricks_thrift_tests.rs` verifying `checked_i32_len` returns `DatabricksError::Codec` (never panicking) on lengths `> i32::MAX as usize`, and `FetchOrientation::First` / `FetchOrientation::Prior` / `FetchOrientation::Next` encode the expected Thrift field values.

## Verification

```bash
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-databricks --all-targets -- -D warnings) && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --test databricks_thrift_tests
```

## Acceptance Criteria

- Zero `.expect(...)` calls remain on `i32::try_from` in `thrift_proto.rs`.
- `FetchOrientation` encoding supports re-fetching Cloud Fetch pages cleanly.
- `cargo clippy` and `databricks_thrift_tests` pass with zero warnings.
