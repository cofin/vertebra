---
type: Task
id: "t12"
chapter_id: ch03-shm-broker
title: "Page native row results without replaying SQL"
description: "Page native row results without replaying SQL for the shared-memory broker."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: regression_tdd
depends_on: ["ch03-shm-broker:t04"]
read_set:
  - "src/rs/vertebra-postgres/src/lib.rs:815-980"
  - "src/rs/vertebra-db/src/broker_capsule.rs::DbRpcEncodedResponse"
  - "src/rs/vertebra-postgres/tests/broker_pinning_tests.rs:302-347"
files: ["src/rs/vertebra-postgres/src/lib.rs"]
tests: ["src/rs/vertebra-postgres/tests/broker_pinning_tests.rs"]
estimated_loc: 235
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam
    resource: "repo:src/rs/vertebra-postgres/src/lib.rs::PostgresBrokerBackend"
    title: "Page native row results without replaying SQL"
tags: [broker, databases]
---
# Page native row results without replaying SQL

## Objective & Scope Boundary

Page native row results without replaying SQL. Keep changes within the listed implementation and regression paths.[^seam]

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/lib.rs:815-980`
- `src/rs/vertebra-db/src/broker_capsule.rs::DbRpcEncodedResponse`
- `src/rs/vertebra-postgres/tests/broker_pinning_tests.rs:302-347`

## Contracts & Edge Cases

For PostgreSQL EXECUTE with positive chunk_rows retain remaining rows and columns in backend-owned storage keyed by (pool_id, lease_slot, lease_generation, request_id). FETCH_CHUNK with that key consumes the next page. Emit has_more only while rows remain. Zero requests a single response. Remove state at exhaustion, cancellation, close, generation retirement or pool shutdown. Reject unknown fetches with DataError.

## Test Matrix

Return five distinct rows in pages 2,2,1 and four in 2,2. Assert one query, final false, no duplicate rows, independent cursors, and no fetch after cancel or close.

## Verification

Run the focused checks from the repository root.

```sh
cargo test -q --manifest-path src/rs/Cargo.toml -p vertebra-postgres --test broker_pinning_tests
```

## Acceptance Criteria

- [ ] Return five distinct rows in pages 2,2,1 and four in 2,2.
- [ ] The listed checks pass without skipping the changed behavior.
