---
type: Task
id: "t11"
chapter_id: ch03-shm-broker
title: "Sybase capsule transaction controls"
description: "Sybase capsule transaction controls for the shared-memory broker."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t02"]
read_set:
  - "src/rs/vertebra-sybase/src/broker.rs:875-906"
  - "src/rs/vertebra-sybase/src/broker.rs::SybaseBrokerBackend"
  - "src/rs/vertebra-db/src/dbrpc_test_codec.rs::encode_request_frame"
  - "src/rs/vertebra-sybase/tests/broker_pinning_tests.rs:351-396"
files: ["src/rs/vertebra-sybase/src/broker.rs"]
tests: ["src/rs/vertebra-sybase/tests/broker_pinning_tests.rs"]
estimated_loc: 150
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: f5f4aec0
sources:
  - id: seam
    resource: "repo:src/rs/vertebra-sybase/src/broker.rs::SybaseBrokerBackend"
    title: "Sybase capsule transaction controls"
tags: [broker, databases]
---
# Sybase capsule transaction controls

## Objective & Scope Boundary

Sybase capsule transaction controls. Keep changes within the listed implementation and regression paths.[^seam]

## Bounded Read Manifest

- `src/rs/vertebra-sybase/src/broker.rs:875-906`
- `src/rs/vertebra-sybase/src/broker.rs::SybaseBrokerBackend`
- `src/rs/vertebra-db/src/dbrpc_test_codec.rs::encode_request_frame`
- `src/rs/vertebra-sybase/tests/broker_pinning_tests.rs:351-396`

## Contracts & Edge Cases

Decode v2 before pool work. Preserve SAVEPOINT=6. Move named rollback from op 5 to op 11. Reject names on full rollback. For 6, 10 and 11 require an active matching generation and an ASCII identifier matching [A-Za-z_][A-Za-z0-9_]*. Retain the pin. Use SAVE TRANSACTION and ROLLBACK TRANSACTION name. Return NotSupportedError for release. Reject non-null named_params with NotSupportedError before SQL. Return correlated errors with vendor SQLSTATE when available. CLOSE releases cursor resources only. Use close_pool for shutdown. Convert local frame builders to ten fields and response readers to twelve.

Emit canonical PEP 249 `error_class` names + `sqlstate` (no vendor names like `PostgresError`/`DuckDBError`), use shared `validate_broker_savepoint_name`, and migrate `broker_pinning_tests.rs` to the shared `vertebra-db` contract harness. Delete duplicate MsgPack test codec at `vertebra-sybase/src/broker.rs:1276-1326` and reuse `vertebra-db::dbrpc_test_codec`.

## Test Matrix

Drive the backend through BEGIN, creation, rollback-to, release and final commit. Assert retained session identity or the specified unsupported status without SQL. Reject stale leases, malformed names and v1 before writes. Check named input never runs positionally. Execute again after cursor close.

## Verification

Run the focused checks from the repository root.

```sh
cargo test -q --manifest-path src/rs/Cargo.toml -p vertebra-sybase --test broker_pinning_tests --lib
```

## Acceptance Criteria

- [x] Drive the backend through BEGIN, creation, rollback-to, release and final commit.
- [x] The listed checks pass without skipping the changed behavior.
