---
type: Task
id: "ch03:t02"
chapter_id: ch03-rust-db-resp-storage-bundler
title: "Migrate 8 SQL crate broker engines to GenericBrokerEngine (R1)"
description: "Replace 8 copy-pasted pinned-slot broker state machines across sqlite, duckdb, mssql, db2, sybase, postgres, mysql, and oracle with vertebra_db::broker_state::GenericBrokerEngine<D: BrokerDialect>, saving 5.2k-6.4k prod LOC."
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch03:t01"
read_set:
  - src/rs/vertebra-sqlite/src/broker.rs
  - src/rs/vertebra-duckdb/src/broker.rs
  - src/rs/vertebra-mssql/src/broker.rs
  - src/rs/vertebra-db2/src/broker.rs
  - src/rs/vertebra-sybase/src/broker.rs
  - src/rs/vertebra-postgres/src/lib.rs
  - src/rs/vertebra-mysql/src/lib.rs
  - src/rs/vertebra-oracle/src/lib.rs
files:
  - src/rs/vertebra-sqlite/src/broker.rs
  - src/rs/vertebra-duckdb/src/broker.rs
  - src/rs/vertebra-mssql/src/broker.rs
  - src/rs/vertebra-db2/src/broker.rs
  - src/rs/vertebra-sybase/src/broker.rs
  - src/rs/vertebra-postgres/src/lib.rs
  - src/rs/vertebra-mysql/src/lib.rs
  - src/rs/vertebra-oracle/src/lib.rs
tests:
  - src/rs/vertebra-sqlite/tests/broker_pinning_tests.rs
  - src/rs/vertebra-duckdb/tests/broker_pinning_tests.rs
  - src/rs/vertebra-mssql/tests/broker_pinning_tests.rs
  - src/rs/vertebra-db2/tests/broker_pinning_tests.rs
  - src/rs/vertebra-sybase/tests/broker_pinning_tests.rs
  - src/rs/vertebra-postgres/tests/broker_pinning_tests.rs
  - src/rs/vertebra-mysql/tests/broker_pinning_tests.rs
  - src/rs/vertebra-oracle/tests/broker_pinning_tests.rs
estimated_loc: 5800
plan_revision: 3
plan_commit: f9db7db3
commit: 9c98c036
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:55:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: sqlspec-audit
    resource: ../../../research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md
    title: "R1 8-crate broker state machine consolidation audit"
  - id: rs-sqlite-broker
    resource: repo:src/rs/vertebra-sqlite/src/broker.rs
    title: "SQLite pinned-slot broker backend"
  - id: rs-pg-lib
    resource: repo:src/rs/vertebra-postgres/src/lib.rs
    title: "PostgreSQL PyO3 entrypoint and inline broker engine"
  - id: rs-mysql-lib
    resource: repo:src/rs/vertebra-mysql/src/lib.rs
    title: "MySQL PyO3 entrypoint and inline broker engine"
  - id: rs-oracle-lib
    resource: repo:src/rs/vertebra-oracle/src/lib.rs
    title: "Oracle PyO3 entrypoint and inline broker engine"
tags:
  - rust
  - database
  - broker
  - debloat
---

# Migrate 8 SQL crate broker engines to GenericBrokerEngine (R1)

## Objective & Scope Boundary

Replace the 8 duplicated pinned-slot broker implementations (`10,254` prod LOC)[^sqlspec-audit] with dialect adapters over `vertebra_db::broker_state::GenericBrokerEngine<D: BrokerDialect>` introduced in `ch03:t01`:

- Separate `broker.rs` crates: `vertebra-sqlite`[^rs-sqlite-broker], `vertebra-duckdb`, `vertebra-mssql`, `vertebra-db2`, `vertebra-sybase`.
- Inline `lib.rs` broker crates: `vertebra-postgres`[^rs-pg-lib], `vertebra-mysql`[^rs-mysql-lib], `vertebra-oracle`[^rs-oracle-lib].

Preserve every exported PyO3 broker capsule constructor, `DIALECT_TAG_*` constant, module registration in `#[pymodule]`, and wire behavior. Do not touch companion `.pyi` paths or `module-name` settings.

## Bounded Read Manifest

- `src/rs/vertebra-sqlite/src/broker.rs`, `src/rs/vertebra-duckdb/src/broker.rs`, `src/rs/vertebra-mssql/src/broker.rs`, `src/rs/vertebra-db2/src/broker.rs`, `src/rs/vertebra-sybase/src/broker.rs` — existing dialect execution, transaction, and Arrow paging hooks.
- `src/rs/vertebra-postgres/src/lib.rs`, `src/rs/vertebra-mysql/src/lib.rs`, `src/rs/vertebra-oracle/src/lib.rs` — inline broker implementations and PyO3 module init functions.

## Contracts & Edge Cases

- Implement `BrokerDialect` for each of the 8 engines, delegating slot pinning, lease generation fencing, savepoint validation, DBRPC dispatch, and Arrow IPC paging to `GenericBrokerEngine<D>`.
- Keep dialect-specific parameter binding (`scalar_to_*`), transaction syntax (`BEGIN IMMEDIATE`, `SAVEPOINT`, `ROLLBACK TO`), error class mapping, and cancel handles exact.
- Preserve synchronous worker dispatch for `sqlite`, `duckdb`, and `oracle` versus async pool checkout for `postgres`, `mysql`, `mssql`, `db2`, and `sybase` without introducing deadlocks under concurrent cancellation.
- Keep `broker_pinning_tests.rs` passing across all 8 crates with zero relaxed assertions.

## Test Matrix

| Case | Target | Assertion |
|---|---|---|
| Embedded broker pinning | `vertebra-{sqlite,duckdb}/tests/broker_pinning_tests.rs` | Pin/unpin, stale generation rejection, savepoint rollback, Arrow page streaming |
| Wire-protocol broker pinning | `vertebra-{postgres,mysql,mssql,oracle,db2,sybase}/tests/broker_pinning_tests.rs` | Pin lifecycle, cancel handle propagation, error classification, transaction reset on release |
| Net LOC reduction | `git diff --stat` | Saves 5,200–6,400 production Rust LOC across the 8 broker files |

## Verification

```bash
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-sqlite -p vertebra-duckdb -p vertebra-postgres -p vertebra-mysql -p vertebra-mssql -p vertebra-oracle -p vertebra-db2 -p vertebra-sybase --tests -- -D warnings && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sqlite -p vertebra-duckdb --test broker_pinning_tests -- --quiet
```

## Acceptance Criteria

1. All 8 crates delegate broker state management to `GenericBrokerEngine<D: BrokerDialect>` with zero duplicate slot-table or DBRPC framing code.
2. Every `broker_pinning_tests` integration target compiles cleanly with Clippy `-D warnings` and passes.
3. Net production LOC reduction across the 8 files falls within the 5,200–6,400 target band without changing any PyO3 exports.

[^sqlspec-audit]: `../../../research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md`
[^rs-sqlite-broker]: `src/rs/vertebra-sqlite/src/broker.rs`
[^rs-pg-lib]: `src/rs/vertebra-postgres/src/lib.rs`
[^rs-mysql-lib]: `src/rs/vertebra-mysql/src/lib.rs`
[^rs-oracle-lib]: `src/rs/vertebra-oracle/src/lib.rs`
