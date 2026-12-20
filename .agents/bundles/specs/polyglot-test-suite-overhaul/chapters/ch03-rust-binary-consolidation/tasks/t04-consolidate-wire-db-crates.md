---
type: Task
id: "ch03:t04"
chapter_id: ch03-rust-binary-consolidation
title: "Consolidate wire-database crates (db2, mssql, mysql, sybase) and broker pinning"
description: "Merge vertebra-db2, vertebra-mssql, vertebra-mysql (keeping test-server feature gate), and vertebra-sybase from 8 integration binaries to 4 and adopt broker_pinning_suite!."
status: stable
state: completed
priority: high
verification_strategy: characterization
worksheet_format: compact
depends_on:
  - "ch03:t01"
read_set:
  - src/rs/vertebra-db2/Cargo.toml
  - src/rs/vertebra-db2/tests/broker_pinning_tests.rs
  - src/rs/vertebra-db2/tests/drda_replay.rs
  - src/rs/vertebra-mssql/Cargo.toml
  - src/rs/vertebra-mssql/tests/broker_pinning_tests.rs
  - src/rs/vertebra-mssql/tests/tds_wire_loopback.rs
  - src/rs/vertebra-mysql/Cargo.toml
  - src/rs/vertebra-mysql/tests/broker_pinning_tests.rs
  - src/rs/vertebra-mysql/tests/wire_conformance.rs
  - src/rs/vertebra-sybase/Cargo.toml
  - src/rs/vertebra-sybase/tests/broker_pinning_tests.rs
  - src/rs/vertebra-sybase/tests/loopback_wire/main.rs
files:
  - src/rs/vertebra-db2/Cargo.toml
  - src/rs/vertebra-mssql/Cargo.toml
  - src/rs/vertebra-mysql/Cargo.toml
  - src/rs/vertebra-sybase/Cargo.toml
tests:
  - src/rs/vertebra-db2/tests/it/main.rs
  - src/rs/vertebra-db2/tests/it/broker_pinning.rs
  - src/rs/vertebra-db2/tests/it/drda_replay.rs
  - src/rs/vertebra-mssql/tests/it/main.rs
  - src/rs/vertebra-mssql/tests/it/broker_pinning.rs
  - src/rs/vertebra-mssql/tests/it/tds_wire_loopback.rs
  - src/rs/vertebra-mysql/tests/it/main.rs
  - src/rs/vertebra-mysql/tests/it/broker_pinning.rs
  - src/rs/vertebra-mysql/tests/it/wire_conformance.rs
  - src/rs/vertebra-sybase/tests/it/main.rs
  - src/rs/vertebra-sybase/tests/it/broker_pinning.rs
  - src/rs/vertebra-sybase/tests/it/loopback_wire/mod.rs
  - src/rs/vertebra-sybase/tests/it/loopback_wire/auth_tls.rs
  - src/rs/vertebra-sybase/tests/it/loopback_wire/query_cancel.rs
  - src/rs/vertebra-sybase/tests/it/loopback_wire/server.rs
estimated_loc: 520
plan_revision: 3
plan_commit: f9db7db3
commit: 6f4823bf
last_verified_at: "2026-12-20T01:44:00Z"
last_verified_commit: 6f4823bf
verification_evidence: "1 binary (it) each for db2/mssql/mysql/sybase, clippy -D warnings clean, all unit+it tests passed, -1007 LOC"
claimed_by: null
claimed_at: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:35:00Z"
    commit: f9db7db3
sources:
  - id: db2-broker
    resource: repo:src/rs/vertebra-db2/tests/broker_pinning_tests.rs
    title: "Db2 DRDA broker pinning suite (683 LOC)"
  - id: mssql-broker
    resource: repo:src/rs/vertebra-mssql/tests/broker_pinning_tests.rs
    title: "MSSQL TDS 7.x broker pinning suite (859 LOC)"
  - id: mysql-cargo
    resource: repo:src/rs/vertebra-mysql/Cargo.toml
    title: "MySQL manifest with test-server feature-gated wire_conformance test"
  - id: mysql-wire
    resource: repo:src/rs/vertebra-mysql/tests/wire_conformance.rs
    title: "MySQL wire conformance suite requiring test-server feature"
  - id: sybase-loopback
    resource: repo:src/rs/vertebra-sybase/tests/loopback_wire/main.rs
    title: "Sybase TDS 5.0 loopback wire test binary entrypoint"
  - id: sybase-broker
    resource: repo:src/rs/vertebra-sybase/tests/broker_pinning_tests.rs
    title: "Sybase TDS 5.0 broker pinning suite (933 LOC)"
tags:
  - rust
  - consolidation
  - broker-pinning
  - wire-protocol
  - database
---

# Task ch03:t04: Consolidate wire-database crates (db2, mssql, mysql, sybase) and broker pinning

## Objective & Scope Boundary

Consolidate 4 two-binary wire-protocol database crates (`vertebra-db2`, `vertebra-mssql`, `vertebra-mysql`, `vertebra-sybase`) from 8 Cargo integration binaries into 4 (`tests/it/main.rs` each, `-4` link steps), add `vertebra-test-support` to each crate's `[dev-dependencies]`, and collapse their 4 duplicated broker-pinning suites (`3,181 LOC` combined across `db2`[^db2-broker], `mssql`[^mssql-broker], `mysql`, and `sybase`[^sybase-broker]) onto `vertebra_test_support::{loopback, tls, wire, broker_pinning_suite!}`.

Out of scope: modifying driver production code under `src/rs/vertebra-*/src/` or updating `src/rs/Cargo.lock` (`t06`).

## Bounded Read Manifest

- `src/rs/vertebra-db2/Cargo.toml`, `tests/broker_pinning_tests.rs`, `tests/drda_replay.rs` — DRDA mock server and broker tests[^db2-broker].
- `src/rs/vertebra-mssql/Cargo.toml`, `tests/broker_pinning_tests.rs`, `tests/tds_wire_loopback.rs` — TDS 7.x packet framing, TLS loopback, and concurrent unpinned cancel tests[^mssql-broker].
- `src/rs/vertebra-mysql/Cargo.toml`, `tests/broker_pinning_tests.rs`, `tests/wire_conformance.rs` — `[[test]] required-features = ["test-server"]` entry and MySQL loopback server[^mysql-cargo][^mysql-wire].
- `src/rs/vertebra-sybase/Cargo.toml`, `tests/broker_pinning_tests.rs`, `tests/loopback_wire/` — TDS 5.0 loopback directory layout (`crate::server::` paths and `tests/fixtures` via `CARGO_MANIFEST_DIR`)[^sybase-loopback][^sybase-broker].

## Contracts & Edge Cases

- **`vertebra-mysql` `test-server` feature gate**: Remove the `[[test]] name = "wire_conformance"` block from `src/rs/vertebra-mysql/Cargo.toml`[^mysql-cargo] and declare `#[cfg(feature = "test-server")] mod wire_conformance;` in `src/rs/vertebra-mysql/tests/it/main.rs`[^mysql-wire]. Compiling `cargo test -p vertebra-mysql` without `--features test-server` must succeed with zero unused-import warnings.
- **`vertebra-sybase` `loopback_wire` submodule**: Rename `tests/loopback_wire/main.rs`[^sybase-loopback] to `tests/it/loopback_wire/mod.rs` and move sibling `auth_tls.rs`, `query_cancel.rs`, and `server.rs` beside it. Update internal `crate::server::` imports inside `loopback_wire` to `crate::loopback_wire::server::` (or `super::server::`). Keep `env!("CARGO_MANIFEST_DIR")` resolution of `tests/fixtures` intact.
- **Broker-pinning macro adoption**: Add `vertebra-test-support` in `[dev-dependencies]` (`features = ["broker", "loopback"]` for `db2`/`mysql`, adding `"tls"` for `mssql`/`sybase`). Replace repeated loopback thread/runtime/shutdown, v2 wire, tx pinning, eviction, dirty-conn discard, and per-lease cancel code with `broker_pinning_suite!` while preserving engine-specific checks (`db2_broker_live_conformance_pinned_transaction_atomicity`, `mssql_concurrent_unpinned_slot_cancels_do_not_overwrite`, `sybase_broker_rejects_invalid_savepoint_before_evicting_active_pin`).
- **Delete old root test files**: Remove all 8 old `tests/*.rs` / `tests/loopback_wire/` top-level targets so each crate compiles strictly 1 integration binary (`it`).

## Test Matrix

| Crate | Binary Count | Preserved Engine-Specific & Shared Coverage |
|---|---:|---|
| `vertebra-db2` | 1 (`it`) | `broker_pinning_suite!` (DRDA mock) + live opt-in conformance + `drda_replay` |
| `vertebra-mssql` | 1 (`it`) | `broker_pinning_suite!` (TDS 7.x mock) + concurrent unpinned cancel + `tds_wire_loopback` |
| `vertebra-mysql` | 1 (`it`) | `broker_pinning_suite!` (MySQL mock) + `#[cfg(feature = "test-server")] wire_conformance` |
| `vertebra-sybase` | 1 (`it`) | `broker_pinning_suite!` (TDS 5.0 mock) + invalid savepoint pin preservation + `loopback_wire` |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 -p vertebra-mssql -p vertebra-sybase --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mysql --no-run
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mysql --features test-server --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db2 -p vertebra-mssql -p vertebra-mysql -p vertebra-sybase --all-targets --features vertebra-mysql/test-server -- -D warnings
```

## Acceptance Criteria

- Each of `vertebra-db2`, `vertebra-mssql`, `vertebra-mysql`, and `vertebra-sybase` compiles exactly 1 integration test binary (`it`).
- `vertebra-mysql` compiles both with and without `--features test-server`.
- Combined LOC across the 4 `broker_pinning.rs` modules drops by `>= 2,100 LOC` while all wire, dirty-conn, cancel, and replay tests pass.
- `cargo clippy` passes with `-D warnings` across all 4 crates.

[^db2-broker]: `src/rs/vertebra-db2/tests/broker_pinning_tests.rs`
[^mssql-broker]: `src/rs/vertebra-mssql/tests/broker_pinning_tests.rs`
[^mysql-cargo]: `src/rs/vertebra-mysql/Cargo.toml`
[^mysql-wire]: `src/rs/vertebra-mysql/tests/wire_conformance.rs`
[^sybase-loopback]: `src/rs/vertebra-sybase/tests/loopback_wire/main.rs`
[^sybase-broker]: `src/rs/vertebra-sybase/tests/broker_pinning_tests.rs`
