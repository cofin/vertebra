---
type: Task
id: "ch09-rust-drivers:t21"
chapter_id: ch09-rust-drivers
title: "Audit clones, argument allows, and stale doc wording"
description: "Sweep the driver crates for unneeded clone calls, too_many_arguments allows on private functions, and stale history wording in doc comments."
worksheet_format: compact
status: stable
state: pending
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
files:
  - "src/rs/vertebra-oracle/src/pool.rs"
  - "src/rs/vertebra-spanner/src/lib.rs"
  - "src/rs/vertebra-bigquery/src/lib.rs"
tests: []
estimated_loc: 250
plan_revision: 1
plan_commit: 83450587
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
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

# Audit clones, argument allows, and stale doc wording

## Objective & Scope Boundary

The scout counted 921 `.clone()` calls, 89 `clippy::too_many_arguments` allows, and 6 history-word hits without reading them [^scout]. Cut what is clearly unneeded. The `files:` list names the largest allow sites; add any driver file with a confirmed cut.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-oracle/src/pool.rs`
- `src/rs/vertebra-spanner/src/lib.rs`
- `src/rs/vertebra-bigquery/src/lib.rs`

## Contracts & Edge Cases

- Clones: remove a `.clone()` only where the value is not used afterwards and the borrow checker accepts the move. Skip `Arc`/`Py` clones needed across `await` or threads.
- Allows: on private functions with 8 or more arguments that always travel together, group them in a private struct. Keep allows on `#[pyfunction]`, `#[pymethods]`, and `#[new]` methods, whose arguments are the Python signature.
- Doc wording: rewrite doc comments that describe history (`previously`, `now`, `legacy`, `no longer`) in present tense.
- Hot paths: skip changes inside the Postgres row-decode loop and Arrow builders.
- Run `cargo clippy -p <crate> --all-targets -- -D warnings` on each touched crate.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Clippy clean | each touched crate | No warnings. |
| History words | `git grep -n -i -E 'previously|no longer|legacy' -- src/rs/vertebra-{postgres,oracle,mysql,spanner,db,resp,mssql,bigquery,sqlite,duckdb,valkey,redis}/src` | Zero doc-comment hits. |

## Verification

```bash
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-oracle -p vertebra-spanner -p vertebra-bigquery --all-targets --quiet -- -D warnings
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- Each removed clone and grouped argument list compiles and passes clippy.
- No history wording remains in driver doc comments.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
