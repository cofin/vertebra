---
type: Task
id: "t13"
chapter_id: ch03-shm-broker
title: "Keep Arrow pages alive until the next fetch"
description: "Keep Arrow pages alive until the next fetch for the shared-memory broker."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: regression_tdd
depends_on: ["ch03-shm-broker:t06"]
read_set:
  - "src/rs/vertebra-sqlite/src/broker.rs:624-668"
  - "src/rs/vertebra-sqlite/src/broker.rs:1023-1066"
  - "src/rs/vertebra-sqlite/src/broker.rs:1101-1170"
  - "src/rs/vertebra-sqlite/tests/broker_pinning_tests.rs:80-125"
files: ["src/rs/vertebra-sqlite/src/broker.rs"]
tests: ["src/rs/vertebra-sqlite/tests/broker_pinning_tests.rs"]
estimated_loc: 245
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam
    resource: "repo:src/rs/vertebra-sqlite/src/broker.rs::SqliteBrokerBackend"
    title: "Keep Arrow pages alive until the next fetch"
tags: [broker, databases]
---
# Keep Arrow pages alive until the next fetch

## Objective & Scope Boundary

Keep Arrow pages alive until the next fetch. Keep changes within the listed implementation and regression paths.[^seam]

## Bounded Read Manifest

- `src/rs/vertebra-sqlite/src/broker.rs:624-668`
- `src/rs/vertebra-sqlite/src/broker.rs:1023-1066`
- `src/rs/vertebra-sqlite/src/broker.rs:1101-1170`
- `src/rs/vertebra-sqlite/tests/broker_pinning_tests.rs:80-125`

## Contracts & Edge Cases

For SQLite chunk_rows > 0 split one query result into independently readable Arrow IPC regions with the original schema and at most chunk_rows rows each. Retain the region and remaining batches by (pool_id, lease_slot, lease_generation, request_id). FETCH_CHUNK retires the previous region and emits the next. Keep the last region until CLOSE. Cancel, generation retirement and pool shutdown drop retained regions. Reject foreign or exhausted fetches with DataError. Preserve the zero-size single-result path.

## Test Matrix

Read actual values and nulls across 2,2,1 and 2,2 pages. Verify continuation flags, schema, no query replay, cleanup on early close, and no effect on a second cursor.

## Verification

Run the focused checks from the repository root.

```sh
cargo test -q --manifest-path src/rs/Cargo.toml -p vertebra-sqlite --lib --test broker_pinning_tests
```

## Acceptance Criteria

- [ ] Read actual values and nulls across 2,2,1 and 2,2 pages.
- [ ] The listed checks pass without skipping the changed behavior.
