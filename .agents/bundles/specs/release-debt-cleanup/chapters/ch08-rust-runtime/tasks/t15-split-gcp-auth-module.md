---
type: Task
id: "ch08-rust-runtime:t15"
chapter_id: ch08-rust-runtime
title: "Split gcp_auth.rs into a module directory"
description: "Pure move of vertebra-core gcp_auth.rs (4,180 lines) into gcp_auth/mod.rs, source.rs, aws_subject_token.rs, cache.rs, http.rs, and capsule.rs with unchanged public paths."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch08-rust-runtime:t08"
read_set:
  - src/rs/vertebra-core/src/gcp_auth.rs
  - src/rs/vertebra-core/src/lib.rs
files:
  - src/rs/vertebra-core/src/gcp_auth.rs
  - src/rs/vertebra-core/src/gcp_auth/mod.rs
  - src/rs/vertebra-core/src/gcp_auth/source.rs
  - src/rs/vertebra-core/src/gcp_auth/aws_subject_token.rs
  - src/rs/vertebra-core/src/gcp_auth/cache.rs
  - src/rs/vertebra-core/src/gcp_auth/http.rs
  - src/rs/vertebra-core/src/gcp_auth/capsule.rs
tests:
  - src/rs/vertebra-core/tests/it/gcp_auth.rs
estimated_loc: 4200
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
last_verified_at: "2026-12-06T09:25:00Z"
last_verified_commit: ac3d133d
verification_evidence: "gcp_auth.rs split into 6 submodules <1500 prod LOC, 4/4 lib + 16/16 IT + workspace check pass"
updated_at: "2026-12-06T09:25:00Z"
commit: ac3d133d
sources:
  - id: scout-rust-runtime
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md
    title: "Scout audit: Rust Runtime Crates (file organization)"
tags:
  - rust
  - file-split
  - gcp
  - vertebra-core
---

# Split gcp_auth.rs into a module directory

## Objective & Scope Boundary

Move `vertebra-core/src/gcp_auth.rs` into a `gcp_auth/` directory along the scout seams [^scout-rust-runtime]. Pure move. Runs after `t07` and `t08` removed the duplicated helpers, so the AWS section is small.

## Bounded Read Manifest

- Sections: `GcpAuthSource` types and parsers; the AWS subject-token builder (now calling `crate::sigv4`); `GcpTokenCache`; the HTTP fetch helpers; the capsule FFI section; in-file `mod tests`.
- `lib.rs` `#[cfg(feature = "gcp-auth")] pub mod gcp_auth;`.

## Contracts & Edge Cases

- `gcp_auth/mod.rs` declares the submodules and re-exports every currently public item, so `vertebra_core::gcp_auth::<Name>` paths stay valid for vertebra-py, vertebra-storage, and driver crates.
- File names: `source.rs`, `aws_subject_token.rs`, `cache.rs`, `http.rs`, `capsule.rs`.
- The capsule section keeps its `SAFETY` comments and `extern "C"` signatures byte-identical.
- Tests move with the code they test. Visibility widens to `pub(super)` only where a sibling needs an item.
- Driver crates that import `gcp_auth` items must compile unchanged; `cargo check --workspace` covers them.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Lib tests | `cargo test -p vertebra-core --lib gcp_auth` | Same count as before. |
| Integration | `cargo test -p vertebra-core --test it gcp_auth` | Pass. |
| Dependents | `cargo check --workspace` (py, storage, and the bigquery, spanner, db, postgres, mysql, oracle, resp, valkey drivers import `gcp_auth`) | Exit `0` with no import edits. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core gcp_auth --quiet
cargo check --manifest-path src/rs/Cargo.toml --workspace --quiet
```

## Acceptance Criteria

- `gcp_auth.rs` no longer exists; each new file is under 1,500 production lines.
- Dependents compile unchanged and the test count is unchanged.

[^scout-rust-runtime]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md` — Scout audit: Rust Runtime Crates (file organization).
