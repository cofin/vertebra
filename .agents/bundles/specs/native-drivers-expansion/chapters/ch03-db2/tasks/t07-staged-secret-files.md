---
type: Task
id: "ch03-db2:t07"
chapter_id: ch03-db2
title: "Implement staged 0600 secret files wrapper for CA and tokens"
description: "Add Db2StagedSecrets reusing vertebra_db::temp_secret::TempSecretFile so CA bundles and static GSSAPI tokens outlive every connection, reconnect, and interrupt handle."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t03"
  - "ch03-db2:t06"
read_set:
  - "src/rs/vertebra-db/src/temp_secret.rs::TempSecretFile"
  - "src/rs/vertebra-db/src/lib.rs:1-60"
files:
  - src/rs/vertebra-db2/src/secrets.rs
  - src/rs/vertebra-db2/src/lib.rs
tests: []
estimated_loc: 90
plan_revision: 4
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: crate-justybase-db2
    resource: https://crates.io/crates/justybase-db2/0.1.0-alpha.3
    title: "Upstream reads ssl_root_ca_path and gssapi_token_file from disk"
  - id: ch02-t08
    resource: .agents/bundles/specs/native-drivers-expansion/chapters/ch02-mongodb/tasks/t08-rust-tls-ca-and-oidc.md
    title: "Hoisted vertebra_db::temp_secret::TempSecretFile contract"
  - id: db-lib
    resource: src/rs/vertebra-db/src/lib.rs
    title: "Shared vertebra-db crate exports"
tags:
  - db2
  - rust
  - security
---

# Implement staged `0600` secret files wrapper for CA and tokens

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/secrets.rs` and add `pub mod secrets;` to `src/lib.rs`. Reuse the hoisted `vertebra_db::temp_secret::TempSecretFile` (`0600` `create_new` + zeroize + unlink on `Drop`, hoisted in `ch02:t08`) [^ch02-t08] [^db-lib] rather than re-implementing temp-file creation or cleanup in `vertebra-db2`. Upstream reads `Config.ssl_root_ca_path` on every TLS connect, including each `Db2InterruptHandle::interrupt` call and each reconnect, and reads `Config.gssapi_token_file` during authentication [^crate-justybase-db2]. Staged files therefore live as long as the owning client or pool.

## Bounded Read Manifest

- `src/rs/vertebra-db/src/temp_secret.rs::TempSecretFile`
- `src/rs/vertebra-db/src/lib.rs:1-60`

## Contracts & Edge Cases

- Import `vertebra_db::temp_secret::TempSecretFile` directly (do not duplicate `TempSecretFile` locally).
- `pub struct Db2StagedSecrets { ca: Option<TempSecretFile>, static_token: Option<TempSecretFile> }` with `stage(cfg: &Db2ClientConfig) -> Result<Arc<Self>, Db2Error>`, `ca_path() -> Option<&Path>`, and `static_token_path() -> Option<&Path>`.
- `stage` writes `cfg.ca_pem` when present and the token for `Db2TokenSource::Static` via `TempSecretFile::write_bytes` / `TempSecretFile::new`, mapping I/O errors to `Db2Error`. `Provider` tokens are staged per connect by `t08` using `vertebra_db::temp_secret::TempSecretFile`.
- The client, the pool, every `Db2Connection`, and every `Db2CancelHandle` hold an `Arc<Db2StagedSecrets>` clone, so files disappear only after the last holder drops.
- Empty input bytes return `Db2Error::auth` (tokens) or `Db2Error::config` (CA) before any file is created.
- `Debug` prints paths only.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| File mode | Staged CA or token | Unix mode is `0o600` via `TempSecretFile`. |
| Shared lifetime | Clone `Arc<Db2StagedSecrets>`, drop one | File remains until the last clone drops, then is zeroed and unlinked. |
| Static token staged | `Db2TokenSource::Static` | `static_token_path()` is set; `Provider` leaves it `None`. |
| Empty token | `Static(b"")` | `Db2Error::auth`, no file created. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --lib secrets:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db2 --quiet -- -D warnings
```

## Acceptance Criteria

- `vertebra-db2` reuses `vertebra_db::temp_secret::TempSecretFile` with no local duplicate struct.
- CA and static token files outlive all connections and cancel handles that need them.

[^crate-justybase-db2]: https://crates.io/crates/justybase-db2/0.1.0-alpha.3 — Upstream reads ssl_root_ca_path and gssapi_token_file from disk.
[^ch02-t08]: `.agents/bundles/specs/native-drivers-expansion/chapters/ch02-mongodb/tasks/t08-rust-tls-ca-and-oidc.md` — Hoisted `vertebra_db::temp_secret::TempSecretFile` contract.
[^db-lib]: `src/rs/vertebra-db/src/lib.rs` — Shared vertebra-db crate exports.
