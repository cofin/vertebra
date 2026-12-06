---
type: Task
id: "ch04-sybase:t07"
chapter_id: ch04-sybase
title: "Build the rustls client config from TlsProfile"
description: "Create tls.rs building an aws-lc-rs rustls ClientConfig from TlsProfile, custom CA or webpki roots, optional mTLS, and server name resolution."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t06"
read_set:
  - "src/rs/vertebra-core/src/tls.rs:50-110"
  - "src/rs/vertebra-db/src/lib.rs:47-52"
files:
  - src/rs/vertebra-sybase/src/tls.rs
  - src/rs/vertebra-sybase/src/lib.rs
tests:
  - src/rs/vertebra-sybase/src/tls.rs
estimated_loc: 200
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: core-tls
    resource: src/rs/vertebra-core/src/tls.rs::TlsProfile
    title: "TlsProfile crypto provider and protocol versions"
  - id: db-lib
    resource: src/rs/vertebra-db/src/lib.rs
    title: "Feature-gated vertebra-db modules and install_rustls_provider"
tags:
  - sybase
  - rust
  - tls
---

# Build the rustls client config from TlsProfile

## Objective & Scope Boundary

Build TLS client settings without `vertebra-db/transport`. Add `mod tls;` to `lib.rs`. [^core-tls] [^db-lib]

## Bounded Read Manifest

- `src/rs/vertebra-core/src/tls.rs:50-110`
- `src/rs/vertebra-db/src/lib.rs:47-52`

## Contracts & Edge Cases

- `pub fn build_rustls_client_config(config: &SybaseClientConfig) -> Result<Option<Arc<rustls::ClientConfig>>, SybaseError>`:
  - Returns `Ok(None)` for `SybaseTlsMode::Disable`.
  - Calls `vertebra_db::install_rustls_provider()` first.
  - Uses `config.tls_profile.crypto_provider()` and `protocol_versions()` (`Strict` offers TLS 1.3 with `X25519MLKEM768` then `SECP384R1`).
  - Loads roots from `ca_pem` through `rustls-pemfile`, else from `webpki-root-certs`.
  - Adds the client certificate and key when both are present.
  - `Prefer` and `Require` skip certificate verification through a local verifier; `VerifyCa` verifies the chain but not the host name; `VerifyFull` verifies both.
- `pub fn server_name(config: &SybaseClientConfig) -> Result<rustls::pki_types::ServerName<'static>, SybaseError>` uses `server_name` when set, else `host`.
- PEM parse failures return `SybaseError::config`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Disable | `SybaseTlsMode::Disable` | `Ok(None)` |
| Strict versions | `TlsProfile::Strict`, `VerifyFull` | Config offers only TLS 1.3 |
| Custom CA | `rcgen` CA PEM | Root store contains one certificate |
| Bad PEM | `b"not-a-cert"` | `Err(Interface)` |
| SNI override | `server_name = Some("db.internal")` | `ServerName` is `db.internal` |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib tls:: --quiet
! cargo tree --manifest-path src/rs/Cargo.toml -p vertebra-sybase -e normal -i ring 2>/dev/null | grep -q '^ring v'
```

## Acceptance Criteria

- [ ] TLS settings come from `TlsProfile` with the `aws-lc-rs` provider and no `vertebra_db::connection` import.
- [ ] `cargo test --lib tls::` passes with all five matrix rows and `cargo tree -e normal -i ring` prints no `ring v` line.

[^core-tls]: `src/rs/vertebra-core/src/tls.rs::TlsProfile` — TlsProfile crypto provider and protocol versions.
[^db-lib]: `src/rs/vertebra-db/src/lib.rs` — Feature-gated vertebra-db modules and install_rustls_provider.
