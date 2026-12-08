---
type: Task
id: "ch09-rust-drivers:t21"
chapter_id: ch09-rust-drivers
title: "Cut driver clones, argument allows, and Spanner/BigQuery twin duplication"
description: "Group Oracle pool arguments into structs, deduplicate Spanner/BigQuery sync/async client wrappers, and eliminate hot-path value clones in SQLite and DuckDB."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch09-rust-drivers:t01"
  - "ch09-rust-drivers:t03"
  - "ch09-rust-drivers:t05"
  - "ch09-rust-drivers:t07"
  - "ch09-rust-drivers:t08"
  - "ch09-rust-drivers:t14"
  - "ch09-rust-drivers:t16"
  - "ch09-rust-drivers:t17"
  - "ch09-rust-drivers:t19"
  - "ch09-rust-drivers:t20"
read_set:
  - "src/rs/vertebra-oracle/src/pool.rs"
  - "src/rs/vertebra-spanner/src/lib.rs"
  - "src/rs/vertebra-bigquery/src/lib.rs"
  - "src/rs/vertebra-sqlite/src/value.rs"
  - "src/rs/vertebra-duckdb/src/lib.rs"
files:
  - "src/rs/vertebra-oracle/src/pool.rs"
  - "src/rs/vertebra-spanner/src/lib.rs"
  - "src/rs/vertebra-bigquery/src/lib.rs"
  - "src/rs/vertebra-sqlite/src/value.rs"
  - "src/rs/vertebra-duckdb/src/lib.rs"
tests: []
estimated_loc: 280
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: 699993c1
last_verified_commit: 19dc7258
verification_evidence: "Oracle pool request + Spanner/BQ macros + SQLite/DuckDB clone cuts + 71 tests"
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Parent cleanup specification and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md
    title: "Scout audit: Rust Driver Crates"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md
    title: "Chapter contracts, keep list, and invariants"
tags:
  - audit
  - rust
  - readability
---

# Cut driver clones, argument allows, and Spanner/BigQuery twin duplication

## Objective & Scope Boundary

Apply concrete `equivalent` cuts for `clippy::too_many_arguments`, hot-path clones, and Spanner/BigQuery twin wrapper duplication across `vertebra-oracle`, `vertebra-spanner`, `vertebra-bigquery`, `vertebra-sqlite`, and `vertebra-duckdb` [^scout]. The history-words sweep confirmed 0 dead shims.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-oracle/src/pool.rs:249-271,290-300,372-382,428-494,745-780,1226-1261`
- `src/rs/vertebra-spanner/src/lib.rs`
- `src/rs/vertebra-bigquery/src/lib.rs`
- `src/rs/vertebra-sqlite/src/value.rs:373-382,400`
- `src/rs/vertebra-duckdb/src/lib.rs:2734-2750`

## Contracts & Edge Cases

- `vertebra-oracle/src/pool.rs:249-271,290-300,372-382,428-494,745-780,1226-1261`: introduce `OracleCheckoutRequest` (removing 3 `clippy::too_many_arguments` allows and 5×/6× `Option<String>::clone()`), merge `sweep_and_try_checkout_locked`, and extract `PoolSingleCallArgs` + `prepare_pool_single_call`.
- `vertebra-spanner/src/lib.rs` and `vertebra-bigquery/src/lib.rs`: deduplicate ~130L / ~140L of `PySync*`/`PyAsync*` (or `Sync*`/`Async*` after `t17`) getters, `new`, `close`, and `cursor` options via shared crate-local macro/helpers, and drop `too_many_arguments` on `build_spanner_config` / `build_bigquery_config`. Keep allows on `#[pyfunction]`, `#[pymethods]`, and `#[new]` where Python signatures fix the parameter count.
- `vertebra-sqlite/src/value.rs:373-382,400`: take `self` by value in `QueryResult::to_py_dicts` to eliminate cloning every `SqlValue` in every row.
- `vertebra-duckdb/src/lib.rs:2734-2750`: change `duck_value_to_py(py, val: &DuckValue)` to borrow `&DuckValue`, eliminating 3 hot-path clones on nested `Struct`/`Map` values.
- Keep all Python signatures, `#[pyclass(name = ...)]` exports, and stubtest parity intact.
- Run `cargo clippy -p <crate> --all-targets -- -D warnings` on all five touched crates.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Clippy clean | All five touched crates | Zero warnings. |
| Driver unit tests | `cargo test` on sqlite, duckdb, oracle, spanner, bigquery | Pass unchanged. |

## Verification

```bash
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-oracle -p vertebra-spanner -p vertebra-bigquery -p vertebra-sqlite -p vertebra-duckdb --all-targets --quiet -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sqlite -p vertebra-duckdb --lib --quiet
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- `OracleCheckoutRequest`, `sweep_and_try_checkout_locked`, `PoolSingleCallArgs`, and `prepare_pool_single_call` land in `oracle/src/pool.rs`.
- `build_spanner_config` and `build_bigquery_config` drop `too_many_arguments`, and sync/async option boilerplate is deduplicated.
- `QueryResult::to_py_dicts` takes `self` by value and `duck_value_to_py` borrows `&DuckValue`.
- All five crates pass Clippy with `-D warnings` and stubtest.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
