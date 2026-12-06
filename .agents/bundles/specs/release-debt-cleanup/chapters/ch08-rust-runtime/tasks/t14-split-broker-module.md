---
type: Task
id: "ch08-rust-runtime:t14"
chapter_id: ch08-rust-runtime
title: "Split broker.rs into a module directory"
description: "Pure move of vertebra-core broker.rs (6,190 lines) into broker/mod.rs, lease.rs, statement_cache.rs, and cache.rs with unchanged public paths."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch08-rust-runtime:t03"
read_set:
  - src/rs/vertebra-core/src/broker.rs
  - src/rs/vertebra-core/src/lib.rs
files:
  - src/rs/vertebra-core/src/broker.rs
  - src/rs/vertebra-core/src/broker/mod.rs
  - src/rs/vertebra-core/src/broker/lease.rs
  - src/rs/vertebra-core/src/broker/statement_cache.rs
  - src/rs/vertebra-core/src/broker/cache.rs
tests:
  - src/rs/vertebra-core/tests/it/broker.rs
estimated_loc: 6200
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
last_verified_at: "2026-12-06T09:25:00Z"
last_verified_commit: 6b9947e0
verification_evidence: "broker.rs split into 4 submodules <2000 prod LOC, 34/34 lib + 13/13 IT + workspace check pass"
updated_at: "2026-12-06T09:25:00Z"
commit: 6b9947e0
sources:
  - id: scout-rust-runtime
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md
    title: "Scout audit: Rust Runtime Crates (file organization)"
tags:
  - rust
  - file-split
  - vertebra-core
  - shared-memory
---

# Split broker.rs into a module directory

## Objective & Scope Boundary

Move `vertebra-core/src/broker.rs` into a `broker/` directory along the scout seams [^scout-rust-runtime]. Pure move: no logic, name, or visibility change beyond `pub(super)` where a moved private item is now used across sibling files. Runs after `t03`.

## Bounded Read Manifest

- `broker.rs` section boundaries: constants, `BrokerError`, and shared helpers at the top; `ShmLeaseTable` section; the `ShmStatementCache` section; the `ShmCache` section; the in-file `mod tests`.
- `lib.rs` `pub mod broker;` and the `pub use broker::{..}` list.

## Contracts & Edge Cases

- `broker/mod.rs`: constants, `BrokerError`, shared helpers, `mod lease; mod statement_cache; mod cache;`, and `pub use` of each moved public type so `vertebra_core::broker::ShmLeaseTable` and the other paths resolve unchanged.
- `lease.rs`: `ShmLeaseTable` and its private types. `statement_cache.rs`: `ShmStatementCache`. `cache.rs`: `ShmCache`, `ShmCacheHeader`, and `validate_header_layout`.
- Move each section's in-file tests into a `#[cfg(test)] mod tests` at the bottom of the file that owns the code. Shared test helpers go in `broker/mod.rs` under `#[cfg(test)]`.
- `const _: () = assert!(..)` layout asserts move with their struct, byte-identical. All `SAFETY` comments move unchanged.
- No `use super::*` in production code; import names explicitly.
- `git diff -M --stat` must show the bulk as moves.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Lib tests | `cargo test -p vertebra-core --lib broker` | Same test count as before the move. |
| Integration | `cargo test -p vertebra-core --test it broker` | Pass. |
| Downstream crates | `cargo check --workspace` (http, py, storage, and the db, mssql, mysql, oracle, postgres, duckdb, sqlite drivers import `broker`) | Exit `0` with no import edits. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core broker --quiet
cargo check --manifest-path src/rs/Cargo.toml --workspace --quiet
```

Record the `broker` test count before and after the move in the commit message.

## Acceptance Criteria

- `broker.rs` no longer exists; each new file is under 2,000 production lines.
- Downstream crates compile without import changes, and the test count is unchanged.

[^scout-rust-runtime]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md` — Scout audit: Rust Runtime Crates (file organization).
