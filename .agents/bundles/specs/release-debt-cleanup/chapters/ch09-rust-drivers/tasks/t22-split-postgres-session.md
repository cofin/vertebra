---
type: Task
id: "ch09-rust-drivers:t22"
chapter_id: ch09-rust-drivers
title: "Split Postgres session.rs into session/"
description: "Move session.rs into a session/ directory along the scout seams as a pure move."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch09-rust-drivers:t21"
read_set:
  - "src/rs/vertebra-postgres/src/session.rs"
files:
  - "src/rs/vertebra-postgres/src/session.rs"
  - "src/rs/vertebra-postgres/src/session/mod.rs"
  - "src/rs/vertebra-postgres/src/session/deadline.rs"
  - "src/rs/vertebra-postgres/src/session/connection.rs"
  - "src/rs/vertebra-postgres/src/session/connection_tx.rs"
  - "src/rs/vertebra-postgres/src/session/connection_query.rs"
  - "src/rs/vertebra-postgres/src/session/connection_copy.rs"
  - "src/rs/vertebra-postgres/src/session/state.rs"
  - "src/rs/vertebra-postgres/src/session/handle.rs"
  - "src/rs/vertebra-postgres/src/session/connect.rs"
  - "src/rs/vertebra-postgres/src/session/copy_sql.rs"
tests:
  - "src/rs/vertebra-postgres/tests/query_protocol.rs"
  - "src/rs/vertebra-postgres/tests/transaction_state.rs"
estimated_loc: 7300
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: 780ed7ca
last_verified_commit: 19dc7258
verification_evidence: "session/ 10 submodules (max 2412L) + clippy/protocol tests"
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
  - postgres
  - file-split
---

# Split Postgres session.rs into session/

## Objective & Scope Boundary

`session.rs` holds about 7,400 lines (scout section 3) [^scout]. Split it into `session/` along its type seams.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/session.rs`

## Contracts & Edge Cases

- Pure move: no logic, signature, or doc-comment change. Visibility widens only to `pub(super)` or `pub(crate)`.
- The old module path keeps its public items through `pub use` in the new `mod.rs` so crate-external paths compile unchanged.
- Inline `#[cfg(test)]` modules move with the code they test.
- Commit with `git mv` for the largest piece so history follows it.
- `deadline.rs`: command-deadline types. `connection.rs`: `PostgresConnection` state and accessors. `connection_tx.rs`: transaction methods. `connection_query.rs`: query methods including the shared loop from `t06`. `connection_copy.rs`: COPY methods.
- `state.rs`: `SessionInner`, guards, and leases. `handle.rs`: `SessionHandle`. `connect.rs`: connect and startup. `copy_sql.rs`: the COPY SQL scanner.
- `run_cancellable_operation` moves whole into `handle.rs`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| All targets | `cargo check --all-targets` | Exit `0`. |
| Protocol tests | two test files | Pass unchanged. |
| Size | `wc -l session/*.rs` | No file above 2,600 lines. |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-postgres --all-targets --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres --test query_protocol --test transaction_state --quiet
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- `session.rs` is gone and `session/` holds the listed files.
- The diff is moves only (`git diff --stat -M` shows renames and moved blocks).

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
