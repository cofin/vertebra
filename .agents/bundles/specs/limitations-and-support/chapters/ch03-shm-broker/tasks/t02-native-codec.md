---
type: Task
id: "t02"
chapter_id: ch03-shm-broker
title: "Validate native request arrays and encode complete responses"
description: "Validate native request arrays and encode complete responses for the shared-memory broker."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: regression_tdd
depends_on: ["ch03-shm-broker:t01"]
read_set:
  - "src/rs/vertebra-db/src/broker_capsule.rs:613-717"
  - "src/rs/vertebra-db/src/broker_capsule.rs:875-1021"
  - "src/rs/vertebra-db/src/dbrpc_test_codec.rs:48-81"
  - "src/rs/vertebra-db/src/dbrpc_test_codec.rs:283-348"
  - "src/rs/vertebra-db/tests/broker_engine_capsule_tests.rs:154-198"
files: ["src/rs/vertebra-db/src/broker_capsule.rs","src/rs/vertebra-db/src/dbrpc_test_codec.rs"]
tests: ["src/rs/vertebra-db/tests/broker_engine_capsule_tests.rs"]
estimated_loc: 230
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam
    resource: "repo:src/rs/vertebra-db/src/broker_capsule.rs::decode_dbrpc_request_frame"
    title: "Validate native request arrays and encode complete responses"
tags: [broker, databases]
---
# Validate native request arrays and encode complete responses

## Objective & Scope Boundary

Validate native request arrays and encode complete responses. Keep changes within the listed implementation and regression paths.[^seam]

## Bounded Read Manifest

- `src/rs/vertebra-db/src/broker_capsule.rs:613-717`
- `src/rs/vertebra-db/src/broker_capsule.rs:875-1021`
- `src/rs/vertebra-db/src/dbrpc_test_codec.rs:48-81`
- `src/rs/vertebra-db/src/dbrpc_test_codec.rs:283-348`
- `src/rs/vertebra-db/tests/broker_engine_capsule_tests.rs:154-198`

## Contracts & Edge Cases

Require exactly ten fields and no trailing bytes. Compare all five header fields before calling any backend, including through ForeignEngineCapsule::execute. Keep the capsule ABI version independent from the wire version. Append named_params: Option<std::collections::BTreeMap<String, DbRpcScalar>> after chunk_rows. Preserve nil versus empty while decoding params. Reject both non-nil, duplicate or non-string keys, and lengths exceeding remaining bytes. Append version: u16, has_more: bool, sqlstate: Option<String> after error_message in every response constructor with defaults 2, false, None. Emit twelve fields. Use nil for missing or malformed SQLSTATE outside [A-Z0-9]{5}. Update test encoders and all readers including row helpers. Keep the capsule function table unchanged.

## Test Matrix

Use EXECUTE with ID 42, lease (0,1), SQL SELECT ?, params [7], nil savepoint, zero chunk_rows and nil named_params. Expect header hex 0200012a00000000000000000000000100000000000000 and body 9a02012a0001a853454c454354203f9107c000c0. Count success 1 encodes as 9c2a0001c0c0c0c0c0c002c2c0. Mutate each repeated field and assert zero backend calls. Exercise truncated, trailing, legacy, mixed-bind and named-only frames. Check SQLSTATE and true continuation.

## Verification

Run the focused checks from the repository root.

```sh
cargo test -q --manifest-path src/rs/Cargo.toml -p vertebra-db --features broker,test-support
```

## Acceptance Criteria

- [ ] Use EXECUTE with ID 42, lease (0,1), SQL SELECT ?, params [7], nil savepoint, zero chunk_rows and nil named_params.
- [ ] The listed checks pass without skipping the changed behavior.
