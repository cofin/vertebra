---
type: Task
id: "ch01-databricks:t01"
chapter_id: ch01-databricks
title: "Fix stale TLS doc comment in vertebra-db"
description: "Update the line-36 doc comment on install_rustls_provider in connection.rs from ring to aws-lc-rs."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: documentation_validation
depends_on: []
read_set:
  - "src/rs/vertebra-db/src/connection.rs:34-40"
  - "src/rs/vertebra-db/src/lib.rs:48-54"
files:
  - src/rs/vertebra-db/src/connection.rs
tests: []
estimated_loc: 5
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: db-connection
    resource: src/rs/vertebra-db/src/connection.rs
    title: "Stale ring comment on line 36"
  - id: db-lib
    resource: src/rs/vertebra-db/src/lib.rs
    title: "Canonical aws-lc-rs install_rustls_provider implementation"
tags:
  - tls
  - docs
  - rust
---

# Fix stale TLS doc comment in vertebra-db

## Objective & Scope Boundary

Correct the stale doc comment on `pub use crate::install_rustls_provider;` in `src/rs/vertebra-db/src/connection.rs` so it matches the actual `aws-lc-rs` crypto provider installed in `src/rs/vertebra-db/src/lib.rs` (`REQ-16`).

Edit only line 36 of `src/rs/vertebra-db/src/connection.rs`. Leave all transport logic untouched.

## Bounded Read Manifest

- `src/rs/vertebra-db/src/connection.rs:34-40` — Re-export of `install_rustls_provider` with stale `ring` wording.
- `src/rs/vertebra-db/src/lib.rs:48-54` — Canonical doc comment referencing `aws-lc-rs`.

## Contracts & Edge Cases

- Replace ``/// Install `rustls`' `ring` `CryptoProvider` as the process default if none is installed yet.`` with ``/// Install `rustls`' `aws-lc-rs` `CryptoProvider` as the process default if none is installed yet.``
- Do not modify any code outside line 36 or reformat unrelated lines.

## Test Matrix

| Check | Expected Result |
| --- | --- |
| Comment inspection on line 36 | References `aws-lc-rs`, zero `ring` reference on `install_rustls_provider` |
| `cargo test -p vertebra-db` | Existing `vertebra-db` tests compile and pass |

## Verification

Confirm the updated wording matches `src/rs/vertebra-db/src/lib.rs` and the crate still compiles and passes tests.

```bash
grep -n "aws-lc-rs" src/rs/vertebra-db/src/connection.rs
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db --features transport --quiet
```

## Acceptance Criteria

- Line 36 of `src/rs/vertebra-db/src/connection.rs` names `aws-lc-rs` instead of `ring`.
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db --features transport --quiet` exits `0`.
- `git diff -- src/rs/vertebra-db/src/connection.rs` touches only the single doc comment line.

[^db-connection]: `src/rs/vertebra-db/src/connection.rs` — Stale line-36 doc comment.
[^db-lib]: `src/rs/vertebra-db/src/lib.rs` — Canonical `install_rustls_provider` implementation.
