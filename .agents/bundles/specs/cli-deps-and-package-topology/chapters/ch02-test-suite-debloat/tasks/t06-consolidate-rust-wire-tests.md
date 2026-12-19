---
type: Task
id: "t06"
chapter_id: ch02-test-suite-debloat
title: "Consolidate Rust PostgreSQL, GCP auth, and Spanner wire test builders"
description: "Extract reusable declarative mock wire/HTTP builders to cut boilerplate across postgres_replication_wire_tests.rs, postgres_arrow_tests.rs, postgres_pgoutput_tests.rs, gcp_auth.rs, and spanner_wire_tests.rs."
status: stable
state: completed
priority: 1
depends_on: []
worksheet_format: compact
verification_strategy: regression_tdd
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
commit: e053680c
claimed_by: null
claimed_at: null
estimated_loc: 240
read_set:
  - "src/rs/vertebra-postgres/tests/postgres_replication_wire_tests.rs:1-120"
  - "src/rs/vertebra-core/tests/it/gcp_auth.rs:1-120"
  - "src/rs/vertebra-spanner/tests/spanner_wire_tests.rs:1-120"
files:
  - "src/rs/vertebra-postgres/tests/postgres_replication_wire_tests.rs"
  - "src/rs/vertebra-postgres/tests/postgres_arrow_tests.rs"
  - "src/rs/vertebra-postgres/tests/postgres_pgoutput_tests.rs"
  - "src/rs/vertebra-core/tests/it/gcp_auth.rs"
  - "src/rs/vertebra-spanner/tests/spanner_wire_tests.rs"
tests:
  - "src/rs/vertebra-postgres/tests/postgres_replication_wire_tests.rs"
  - "src/rs/vertebra-core/tests/it/gcp_auth.rs"
  - "src/rs/vertebra-spanner/tests/spanner_wire_tests.rs"
---
# Consolidate Rust PostgreSQL, GCP auth, and Spanner wire test builders

## Objective & Scope Boundary

Extract compact declarative mock server/frame builders to deduplicate 500-900 LOC copy-pasted test bodies in `vertebra-postgres`, `vertebra-core`, and `vertebra-spanner` integration test files (disjoint from Lanes 1 and 2!).

## Bounded Read Manifest

- `src/rs/vertebra-postgres/tests/postgres_replication_wire_tests.rs:1-120`
- `src/rs/vertebra-core/tests/it/gcp_auth.rs:1-120`
- `src/rs/vertebra-spanner/tests/spanner_wire_tests.rs:1-120`

## Contracts & Edge Cases

Preserve every wire protocol, error SQLSTATE, Arrow type, and auth edge case.

## Test Matrix

Run targeted `cargo test` for each modified integration test binary.

## Verification

```sh
cargo test -q --manifest-path src/rs/Cargo.toml -p vertebra-postgres --test postgres_replication_wire_tests --test postgres_arrow_tests --test postgres_pgoutput_tests && cargo test -q --manifest-path src/rs/Cargo.toml -p vertebra-core --test it gcp_auth && cargo test -q --manifest-path src/rs/Cargo.toml -p vertebra-spanner --test spanner_wire_tests
```

## Acceptance Criteria

- [x] ~5,000-6,000 LOC cut across Rust integration tests with all wire tests passing.
