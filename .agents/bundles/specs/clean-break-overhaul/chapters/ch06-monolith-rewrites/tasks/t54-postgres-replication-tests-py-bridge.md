---
type: Task
id: "ch06:t54"
chapter_id: ch06-monolith-rewrites
title: "Extract vertebra-postgres/src/replication/{tests,py_bridge}.rs from replication/mod.rs"
description: "Extract the inline #[cfg(test)] suite into replication/tests.rs and Python conversion plus AsyncPostgresReplication PyO3 bridge code into replication/py_bridge.rs."
worksheet_format: compact
status: stable
state: in_progress
priority: medium
verification_strategy: characterization
depends_on:
  - "ch06:t53"
read_set:
  - "src/rs/vertebra-postgres/src/replication/mod.rs:70-95"
  - "src/rs/vertebra-postgres/src/replication/mod.rs:610-665"
  - "src/rs/vertebra-postgres/src/replication/mod.rs:1000-1348"
  - "src/rs/vertebra-postgres/src/replication/mod.rs:2640-2675"
files:
  - src/rs/vertebra-postgres/src/replication/mod.rs
  - src/rs/vertebra-postgres/src/replication/tests.rs
  - src/rs/vertebra-postgres/src/replication/py_bridge.rs
tests:
  - src/rs/vertebra-postgres/src/replication/tests.rs
estimated_loc: 185
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: pg-replication
    resource: "repo:src/rs/vertebra-postgres/src/replication/mod.rs::AsyncPostgresReplication"
    title: "PostgreSQL logical replication PyO3 bridge and inline tests"
tags:
  - refactoring
  - rust
  - postgres
  - pyo3
  - modularity
---

# Task ch06:t54 — Extract vertebra-postgres/src/replication/{tests,py_bridge}.rs from replication/mod.rs

## Objective & Scope Boundary

Extract `src/rs/vertebra-postgres/src/replication/tests.rs` and `src/rs/vertebra-postgres/src/replication/py_bridge.rs` from `src/rs/vertebra-postgres/src/replication/mod.rs` while leaving existing sibling modules (`feedback.rs`, `pgoutput.rs`, `stream.rs`, `supervisor.rs`) untouched[^pg-replication].

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/replication/mod.rs:70-95` — `CachedReplicationPyTypes` and `REPLICATION_PY_TYPES`.
- `src/rs/vertebra-postgres/src/replication/mod.rs:610-1348` — `pgoutput_tuple_value_to_python`, `pgoutput_tuple_to_python_dict`, `verified_identity_to_python`, `replication_stream_event_to_python`, `extract_strict_lsn`, `ReplicationNextState`, `ReplicationNextControl`, `ReplicationInFlightGuard`, `PendingReplicationOutcome`, `PendingReplicationError`, `AsyncPostgresReplication`, `register_pymodule`, `PendingOpenReplicationGuard`, `extract_opt_lsn`, `extract_replication_queue_capacity`, `validate_replication_client_and_identifiers`, `spawn_replication_identity`, `spawn_open_replication`, `resolve_replication_py_types`.
- `src/rs/vertebra-postgres/src/replication/mod.rs:2640-2675` — start of `#[cfg(test)] mod tests`.

## Contracts & Edge Cases

- `src/rs/vertebra-postgres/src/replication/tests.rs`:
  - Own the full extracted `#[cfg(test)] mod tests` body with `use super::*;`.
- `src/rs/vertebra-postgres/src/replication/py_bridge.rs`:
  - Own `CachedReplicationPyTypes`, `REPLICATION_PY_TYPES`, Python value/event converters, `AsyncPostgresReplication` (`#[pyclass(module = "vertebra._postgres", ...)]`), `register_pymodule`, `spawn_replication_identity`, `spawn_open_replication`, and all Python argument extraction/guard helpers.
- `src/rs/vertebra-postgres/src/replication/mod.rs`:
  - Declare `mod py_bridge;` and `#[cfg(test)] mod tests;`, re-exporting `pub use py_bridge::{AsyncPostgresReplication, pgoutput_tuple_to_python_dict, pgoutput_tuple_value_to_python, replication_stream_event_to_python, verified_identity_to_python};` and `pub(crate) use py_bridge::{extract_opt_lsn, extract_replication_queue_capacity, extract_strict_lsn, register_pymodule, spawn_open_replication, spawn_replication_identity};`.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| All `replication::tests` | Run `cargo test -p vertebra-postgres replication` | All replication, pgoutput, stream, supervisor, and feedback tests pass |
| Clippy and formatting | Run file-scoped `rustfmt --edition 2024 --check` and `cargo clippy -p vertebra-postgres --all-targets -- -D warnings` | Zero warnings |

## Verification

```bash
rustfmt --edition 2024 --check src/rs/vertebra-postgres/src/replication/mod.rs src/rs/vertebra-postgres/src/replication/tests.rs src/rs/vertebra-postgres/src/replication/py_bridge.rs
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-postgres --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres replication -q
```

## Acceptance Criteria

- `replication/tests.rs` and `replication/py_bridge.rs` are cleanly extracted from `replication/mod.rs`.
- `crate::replication::*` exports stay identical and all checks pass.
