---
type: Task
id: "ch03:t05"
chapter_id: ch03-rust-binary-consolidation
title: "Consolidate sqlite and valkey binaries and migrate embedded/oracle broker suites"
description: "Merge vertebra-sqlite (2->1) and vertebra-valkey (2->1) into tests/it/main.rs and migrate sqlite, duckdb, and oracle broker pinning suites onto vertebra-test-support."
status: stable
state: completed
priority: high
verification_strategy: characterization
worksheet_format: compact
depends_on:
  - "ch03:t01"
read_set:
  - src/rs/vertebra-sqlite/Cargo.toml
  - src/rs/vertebra-sqlite/tests/broker_pinning_tests.rs
  - src/rs/vertebra-sqlite/tests/sqlite_client.rs
  - src/rs/vertebra-valkey/tests/valkey_client.rs
  - src/rs/vertebra-valkey/tests/valkey_cluster_sentinel.rs
  - src/rs/vertebra-duckdb/Cargo.toml
  - src/rs/vertebra-duckdb/tests/broker_pinning_tests.rs
  - src/rs/vertebra-oracle/Cargo.toml
  - src/rs/vertebra-oracle/tests/broker_pinning_tests.rs
files:
  - src/rs/vertebra-sqlite/Cargo.toml
  - src/rs/vertebra-duckdb/Cargo.toml
  - src/rs/vertebra-oracle/Cargo.toml
tests:
  - src/rs/vertebra-sqlite/tests/it/main.rs
  - src/rs/vertebra-sqlite/tests/it/broker_pinning.rs
  - src/rs/vertebra-sqlite/tests/it/sqlite_client.rs
  - src/rs/vertebra-valkey/tests/it/main.rs
  - src/rs/vertebra-valkey/tests/it/valkey_client.rs
  - src/rs/vertebra-valkey/tests/it/valkey_cluster_sentinel.rs
  - src/rs/vertebra-duckdb/tests/broker_pinning_tests.rs
  - src/rs/vertebra-oracle/tests/broker_pinning_tests.rs
estimated_loc: 420
plan_revision: 3
plan_commit: f9db7db3
commit: 7e69539e
last_verified_at: "2026-12-20T01:53:00Z"
last_verified_commit: 7e69539e
verification_evidence: "1 binary each (sqlite/valkey/duckdb/oracle), clippy -D warnings clean, 225 passed, -1855 LOC"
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
  - id: sqlite-broker
    resource: repo:src/rs/vertebra-sqlite/tests/broker_pinning_tests.rs
    title: "SQLite WAL/memory/shared-cache broker pinning suite (1,747 LOC)"
  - id: valkey-client
    resource: repo:src/rs/vertebra-valkey/tests/valkey_client.rs
    title: "Valkey loopback RESP3 client integration tests"
  - id: valkey-cluster
    resource: repo:src/rs/vertebra-valkey/tests/valkey_cluster_sentinel.rs
    title: "Valkey Cluster and Sentinel integration tests"
  - id: duckdb-broker
    resource: repo:src/rs/vertebra-duckdb/tests/broker_pinning_tests.rs
    title: "DuckDB memory/file broker pinning suite (994 LOC)"
  - id: oracle-broker
    resource: repo:src/rs/vertebra-oracle/tests/broker_pinning_tests.rs
    title: "Oracle offline and live broker pinning suite (230 LOC)"
tags:
  - rust
  - consolidation
  - broker-pinning
  - sqlite
  - valkey
---

# Task ch03:t05: Consolidate sqlite and valkey binaries and migrate embedded/oracle broker suites

## Objective & Scope Boundary

Consolidate the final 2 two-binary crates (`vertebra-sqlite` `2 -> 1`, `vertebra-valkey` `2 -> 1`, `-2` link steps) into `tests/it/main.rs` each, and migrate the remaining 3 broker-pinning suites (`vertebra-sqlite`[^sqlite-broker], `vertebra-duckdb`[^duckdb-broker], `vertebra-oracle`[^oracle-broker], totaling `2,971 LOC`) onto `vertebra-test-support`'s `broker_pinning_suite!` and offline fencing harness so all 8 workspace broker-pinning suites share one conformance implementation.

Out of scope: modifying `vertebra-valkey/Cargo.toml`, production crate `src/` files, or `src/rs/Cargo.lock` (`t06`).

## Bounded Read Manifest

- `src/rs/vertebra-sqlite/Cargo.toml`, `tests/broker_pinning_tests.rs`, `tests/sqlite_client.rs` — WAL, plain-memory, shared-cache URI, named params, Arrow paging, and same-gen begin/rollback race tests[^sqlite-broker].
- `src/rs/vertebra-valkey/tests/valkey_client.rs` and `tests/valkey_cluster_sentinel.rs` — Standalone RESP3 and cluster/sentinel tests sharing `vertebra_resp::test_support`[^valkey-client][^valkey-cluster].
- `src/rs/vertebra-duckdb/Cargo.toml` and `tests/broker_pinning_tests.rs` — Memory vs file DSN lifecycle, single-writer fallback, unpinned cancel isolation, and Arrow spill tests[^duckdb-broker].
- `src/rs/vertebra-oracle/Cargo.toml` and `tests/broker_pinning_tests.rs` — Offline v2 wire/idle/generation fencing and env-gated live Oracle broker contract[^oracle-broker].

## Contracts & Edge Cases

- **`vertebra-sqlite` consolidation & macro adoption**: Move `sqlite_client.rs` and refactored `broker_pinning.rs` into `tests/it/main.rs` and delete both old top-level `tests/*.rs` files. Add `vertebra-test-support = { path = "../vertebra-test-support", features = ["broker", "proptest"] }` to `[dev-dependencies]`. Invoke `broker_pinning_suite!` for the WAL fixture and keep SQLite-specific tests (plain-memory writer fencing, shared-cache URI dedicated pinning, deferred FK rollback, `BEGIN` SQL variants, Arrow SHM paging, named params, and same-gen begin-vs-rollback race).
- **`vertebra-valkey` consolidation**: Move `valkey_client.rs`[^valkey-client] and `valkey_cluster_sentinel.rs`[^valkey-cluster] into `tests/it/` behind `tests/it/main.rs` and delete both old root test files. Verify neither submodule defines conflicting process-wide statics or collides on temp socket paths.
- **`vertebra-duckdb` macro adoption**: Keep single integration binary `tests/broker_pinning_tests.rs` (already 1 binary). Add `vertebra-test-support = { path = "../vertebra-test-support", features = ["broker"] }` to `[dev-dependencies]`. Delegate repeated v2 wire, tx pinning, eviction, concurrent slot race, and per-lease cancel checks across memory and file fixtures to `broker_pinning_suite!` while preserving journal savepoint, single-writer fallback, unpinned cancel isolation, and Arrow spill tests.
- **`vertebra-oracle` macro adoption**: Keep single integration binary `tests/broker_pinning_tests.rs` (already 1 binary). Add `vertebra-test-support = { path = "../vertebra-test-support", features = ["broker", "loopback"] }` to `[dev-dependencies]`. Delegate offline v1/trailing/savepoint/idle/fencing assertions to `vertebra_test_support::broker::assert_broker_offline_fencing` and preserve the env-gated `oracle_broker_live_v2_contract` test.

## Test Matrix

| Crate | Binary Count | Preserved Engine-Specific & Shared Coverage |
|---|---:|---|
| `vertebra-sqlite` | 1 (`it`) | `broker_pinning_suite!` + WAL/memory/shared-cache/Arrow/named-param suites + `sqlite_client` |
| `vertebra-valkey` | 1 (`it`) | `valkey_client` + `valkey_cluster_sentinel` pass in one `it` binary |
| `vertebra-duckdb` | 1 (`broker_pinning_tests`) | `broker_pinning_suite!` (memory + file) + single-writer fallback + Arrow spill |
| `vertebra-oracle` | 1 (`broker_pinning_tests`) | `assert_broker_offline_fencing` + env-gated live contract |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sqlite -p vertebra-valkey -p vertebra-duckdb -p vertebra-oracle --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-sqlite -p vertebra-valkey -p vertebra-duckdb -p vertebra-oracle --all-targets -- -D warnings
```

## Acceptance Criteria

- `vertebra-sqlite` and `vertebra-valkey` each compile exactly 1 integration binary (`it`); `vertebra-duckdb` and `vertebra-oracle` remain at 1 each.
- Combined LOC across `sqlite`, `duckdb`, and `oracle` broker-pinning suites drops by `>= 1,850 LOC` (bringing total reduction across all 8 suites in `t03`–`t05` into the `4,500–5,500 LOC` target band).
- All tests and `cargo clippy --all-targets -- -D warnings` pass across all 4 crates.

[^sqlite-broker]: `src/rs/vertebra-sqlite/tests/broker_pinning_tests.rs`
[^valkey-client]: `src/rs/vertebra-valkey/tests/valkey_client.rs`
[^valkey-cluster]: `src/rs/vertebra-valkey/tests/valkey_cluster_sentinel.rs`
[^duckdb-broker]: `src/rs/vertebra-duckdb/tests/broker_pinning_tests.rs`
[^oracle-broker]: `src/rs/vertebra-oracle/tests/broker_pinning_tests.rs`
