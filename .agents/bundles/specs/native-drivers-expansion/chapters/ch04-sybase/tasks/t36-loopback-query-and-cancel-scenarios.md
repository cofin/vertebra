---
type: Task
id: "ch04-sybase:t36"
chapter_id: ch04-sybase
title: "Add loopback query, dynamic SQL, Arrow, and cancel scenarios"
description: "Create loopback_wire/query_cancel.rs covering the golden multi-type SELECT, zero-row Arrow, dynamic statement caching, transactions, Sybase error 2762, and ATTENTION cancel."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch04-sybase:t34"
  - "ch04-sybase:t35"
read_set:
  - "src/rs/vertebra-sybase/tests/loopback_wire/server.rs::LoopbackServer"
files:
  - src/rs/vertebra-sybase/tests/loopback_wire/query_cancel.rs
  - src/rs/vertebra-sybase/tests/loopback_wire/main.rs
tests:
  - src/rs/vertebra-sybase/tests/loopback_wire/query_cancel.rs
estimated_loc: 280
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-05T22:30:00Z"
commit: null
sources:
  - id: mysql-loopback
    resource: src/rs/vertebra-mysql/src/loopback.rs
    title: "Reference in-process loopback wire server pattern"
  - id: research-dossier
    resource: .agents/bundles/specs/native-drivers-expansion/research/native-drivers-for-remaining-engines_20261205.md
    title: "Feasibility dossier for pure-Rust companion driver wheels"
tags:
  - sybase
  - rust
  - testing
  - cancel
---

# Add loopback query, dynamic SQL, Arrow, and cancel scenarios

## Objective & Scope Boundary

Exercise query execution end to end. Add `mod query_cancel;` to `main.rs`. [^mysql-loopback] [^research-dossier]

## Bounded Read Manifest

- `src/rs/vertebra-sybase/tests/loopback_wire/server.rs::LoopbackServer`

## Contracts & Edge Cases

- The golden SELECT through `SybaseClient::execute_statement` returns the nine values listed in `t15`.
- Zero-row `select_to_arrow` and `stream_arrow_batches` return IPC streams with the explicit schema.
- Parameterized statements prepare once, reuse the id, send `TDS_DYN_DEALLOC` on eviction, and reset after `use_database`.
- `begin`, `commit`, `rollback`, and `savepoint` send the explicit transaction statements; a chained DDL reply maps Sybase error 2762 to `OperationalError`.
- `ATTENTION` interrupts a delayed query, returns `QueryCancelledError` (SQLSTATE `57014`), and the next `SELECT 1` succeeds.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Golden SELECT | Replayed `select_types_server.bin` | Nine decoded values |
| Zero-row Arrow | Empty result | IPC stream with fields and 0 rows |
| Dynamic LRU | Capacity 1, two queries | `PREPARE`, `EXEC`, `DEALLOC`, `PREPARE`, `EXEC` |
| Cancel | `delay_query_ms = 5000`, cancel | `QueryCancelled`; next query succeeds |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --test loopback_wire --quiet
```

## Acceptance Criteria

- [ ] Query, Arrow, transaction, and cancel scenarios pass over real sockets.
- [ ] `cargo test --test loopback_wire` passes.

[^mysql-loopback]: `src/rs/vertebra-mysql/src/loopback.rs` — Reference in-process loopback wire server pattern.
[^research-dossier]: `.agents/bundles/specs/native-drivers-expansion/research/native-drivers-for-remaining-engines_20261205.md` — Feasibility dossier for pure-Rust companion driver wheels.
