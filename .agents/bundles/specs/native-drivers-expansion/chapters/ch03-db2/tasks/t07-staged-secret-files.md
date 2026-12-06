---
type: Task
id: "ch03-db2:t07"
chapter_id: ch03-db2
title: "Implement staged 0600 secret files for CA and tokens"
description: "Add TempSecretFile and Db2StagedSecrets so CA bundles and static GSSAPI tokens outlive every connection, reconnect, and interrupt handle."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t03"
  - "ch03-db2:t06"
read_set:
  - "src/rs/vertebra-mssql/src/transport.rs:1-80"
files:
  - src/rs/vertebra-db2/src/secrets.rs
  - src/rs/vertebra-db2/src/lib.rs
tests: []
estimated_loc: 150
plan_revision: 3
plan_commit: ca4b96e4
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
updated_at: "2026-12-05T23:30:00Z"
commit: null
sources:
  - id: crate-justybase-db2
    resource: https://crates.io/crates/justybase-db2/0.1.0-alpha.3
    title: "Upstream reads ssl_root_ca_path and gssapi_token_file from disk"
  - id: mssql-transport
    resource: src/rs/vertebra-mssql/src/transport.rs
    title: "Reference transport module layout"
tags:
  - db2
  - rust
  - security
---

# Implement staged `0600` secret files for CA and tokens

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/secrets.rs` and add `pub mod secrets;` to `src/lib.rs`. Upstream reads `Config.ssl_root_ca_path` on every TLS connect, including each `Db2InterruptHandle::interrupt` call and each reconnect, and reads `Config.gssapi_token_file` during authentication [^crate-justybase-db2]. The staged files therefore live as long as the client or pool that owns them, not just the handshake.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/transport.rs:1-80`

## Contracts & Edge Cases

- `pub struct TempSecretFile` writes bytes to a new file in `std::env::temp_dir()` opened with `create_new(true)` and mode `0o600` (`OpenOptionsExt` on Unix). `path(&self) -> &Path`. `Drop` overwrites the bytes with zeros, syncs, and unlinks; errors in `Drop` are ignored.
- `pub struct Db2StagedSecrets { ca: Option<TempSecretFile>, static_token: Option<TempSecretFile> }` with `stage(cfg: &Db2ClientConfig) -> Result<Arc<Self>, Db2Error>`, `ca_path() -> Option<&Path>`, and `static_token_path() -> Option<&Path>`.
- `stage` writes `cfg.ca_pem` when present and the token for `Db2TokenSource::Static`. `Provider` tokens are staged per connect by `t08` with `TempSecretFile::new`.
- The client, the pool, every `Db2Connection`, and every `Db2CancelHandle` hold an `Arc<Db2StagedSecrets>` clone, so files disappear only after the last holder drops.
- Empty input bytes return `Db2Error::auth` (tokens) or `Db2Error::config` (CA) before any file is created.
- `Debug` prints paths only.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| File mode | Any bytes | Unix mode is `0o600`. |
| Zeroize and unlink | Drop a guard | File is gone after drop. |
| Shared lifetime | Clone `Arc`, drop one | File remains until the last clone drops. |
| Static token staged | `Db2TokenSource::Static` | `static_token_path()` is set; `Provider` leaves it `None`. |
| Empty token | `Static(b"")` | `Db2Error::auth`, no file created. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --lib secrets:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db2 --quiet -- -D warnings
```

## Acceptance Criteria

- CA and static token files outlive all connections and cancel handles that need them.
- Files are created `0600` and zeroed before unlink.

[^crate-justybase-db2]: https://crates.io/crates/justybase-db2/0.1.0-alpha.3 — Upstream reads ssl_root_ca_path and gssapi_token_file from disk.
[^mssql-transport]: `src/rs/vertebra-mssql/src/transport.rs` — Reference transport module layout.
