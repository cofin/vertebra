---
type: Task
id: "t14"
chapter_id: ch02-drivers-and-runtime
title: "Distinguish transient Thrift failures"
description: "Distinguish transient Thrift failures."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: regression_tdd
depends_on: ["t10"]
read_set: ["src/rs/vertebra-databricks/src/errors.rs::databricks_error_to_py","src/rs/vertebra-databricks/src/thrift_client.rs::ThriftHttpClient"]
files: ["src/rs/vertebra-databricks/src/errors.rs","src/rs/vertebra-databricks/src/thrift_client.rs"]
tests: ["src/rs/vertebra-databricks/src/errors.rs"]
estimated_loc: 100
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: thrift-errors
    resource: "repo:src/rs/vertebra-databricks/src/errors.rs::databricks_error_to_py"
    title: "Distinguish transient Thrift failures"
tags: [compatibility]
---
# Distinguish transient Thrift failures

## Objective & Scope Boundary

Distinguish transient Thrift failures.[^thrift-errors] Preserve unrelated driver defaults.

## Bounded Read Manifest

- `src/rs/vertebra-databricks/src/errors.rs::databricks_error_to_py`
- `src/rs/vertebra-databricks/src/thrift_client.rs::ThriftHttpClient`

## Contracts & Edge Cases

Preserve recognized SQLSTATE precedence and numeric attributes. Map class 08 to transient connection failure. For absent state only, match case-insensitive timeout or timed out as transient operational and connection reset, broken pipe or unexpected EOF as transient connection failure. Keep unknowns generic, explicit cancellation nontransient and REST mapping intact. Sanitize diagnostics. Never replay a statement.

## Test Matrix

Check type, transient flag, state, vendor code and redaction for timeouts and disconnects. Verify syntax state beats timeout text and unrelated errors remain nontransient.

## Verification

```sh
cargo test -q --manifest-path src/rs/Cargo.toml -p vertebra-databricks
```

## Acceptance Criteria

- [ ] Check type, transient flag, state, vendor code and redaction for timeouts and disconnects.
- [ ] Run the listed checks and identify any skipped live cases.
