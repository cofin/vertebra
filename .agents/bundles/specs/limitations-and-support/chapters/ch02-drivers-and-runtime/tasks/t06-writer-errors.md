---
type: Task
id: "t06"
chapter_id: ch02-drivers-and-runtime
title: "Report every rejected BigQuery stream"
description: "Report every rejected BigQuery stream."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set: ["src/rs/vertebra-bigquery/src/client.rs::map_commit_error"]
files: ["src/rs/vertebra-bigquery/src/client.rs"]
tests: ["src/rs/vertebra-bigquery/src/client.rs"]
estimated_loc: 90
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 2e5df178
sources:
  - id: writer-errors
    resource: "repo:src/rs/vertebra-bigquery/src/client.rs::map_commit_error"
    title: "Report every rejected BigQuery stream"
tags: [compatibility]
---
# Report every rejected BigQuery stream

## Objective & Scope Boundary

Report every rejected BigQuery stream.[^writer-errors] Preserve unrelated driver defaults.

## Bounded Read Manifest

- `src/rs/vertebra-bigquery/src/client.rs::map_commit_error`

## Contracts & Edge Cases

Keep AppendVerification and the empty transaction message. Join all entity and error message pairs with newlines in service order under the existing rejection prefix. Preserve duplicates and independent RowErrors index, code and message fields. Keep RPC errors typed and do not retry commits.

Attach `WriteRetryableErrors.with_attempt_limit(3)` on `DefaultStream` (`open_default_stream` in `client.rs`) and fail loud on invalid `TIMESTAMP` / untyped numbers (`codec.rs:1262-1349`, rejecting `micros >= i64::MAX as f64` because `i64::MAX as f64` rounds up to `2^63`). Upstream `google-cloud-bigquery 0.19.0` restricts `WriterBuilder::with_retry_policy` strictly to `WriterBuilder<DefaultStream>` (`writer_builder.rs:45-216`) and marks `ClientBuilder::with_retry_policy` `pub(crate)` pending upstream `googleapis/google-cloud-rust#6851`; `CommittedStream`, `PendingStream`, and `BufferedStream` (`create_stream` / `ApplicationCreatedStream`) cannot attach a writer retry policy until upstream exposes it. Carry this upstream SDK restriction accurately into `ch09`.

## Test Matrix

Check two distinct stream failures and a repeat appear in order in one exception. Verify empty and single errors, RPC mapping and multiple append row errors.

## Verification

```sh
cargo test -q --manifest-path src/rs/Cargo.toml -p vertebra-bigquery
```

## Acceptance Criteria

- [x] Check two distinct stream failures and a repeat appear in order in one exception.
- [x] Run the listed checks and identify any skipped live cases.
