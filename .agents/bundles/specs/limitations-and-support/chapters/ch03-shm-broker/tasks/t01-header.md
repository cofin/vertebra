---
type: Task
id: "t01"
chapter_id: ch03-shm-broker
title: "Reject incompatible native headers"
description: "Reject incompatible native headers for the shared-memory broker."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-core/src/dbrpc/mod.rs:4-43"
  - "src/rs/vertebra-core/src/dbrpc/mod.rs:99-172"
files:
  - "src/rs/vertebra-core/src/dbrpc/mod.rs"
  - "src/rs/vertebra-core/src/broker/mod.rs"
tests: ["src/rs/vertebra-core/src/dbrpc/mod.rs"]
estimated_loc: 55
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: d503bf43
sources:
  - id: seam
    resource: "repo:src/rs/vertebra-core/src/dbrpc/mod.rs::DbRpcOp"
    title: "Reject incompatible native headers"
tags: [broker, databases]
---
# Reject incompatible native headers

## Objective & Scope Boundary

Reject incompatible native headers. Keep changes within the listed implementation and regression paths.[^seam]

## Bounded Read Manifest

- `src/rs/vertebra-core/src/dbrpc/mod.rs:4-43`
- `src/rs/vertebra-core/src/dbrpc/mod.rs:99-172`

## Contracts & Edge Cases

Set DBRPC_VERSION to 2. Keep DbRpcHeader::encode and decode at 23 little-endian bytes: u16 version, u8 op, u64 request_id, u32 lease_slot, u64 lease_generation. Preserve codes 1–9 including Savepoint 6. Add ReleaseSavepoint 10 and RollbackToSavepoint 11 to DbRpcOp and from_u8.

Centralize `DIALECT_TAG_DB2 = 15` and `DIALECT_TAG_SYBASE = 16` into `vertebra-core/src/broker/mod.rs` and fix `monotonic_now_ns()` (`broker/mod.rs:272-277`) to use a real monotonic clock instead of `SystemTime::now()`.

## Test Matrix

Round-trip every operation and maximum integer values. Reject 22 bytes, versions 1 and 3, and operations 0 and 12.

## Verification

Run the focused checks from the repository root.

```sh
cargo test -q --manifest-path src/rs/Cargo.toml -p vertebra-core dbrpc
```

## Acceptance Criteria

- [x] Round-trip every operation and maximum integer values.
- [x] The listed checks pass without skipping the changed behavior.
