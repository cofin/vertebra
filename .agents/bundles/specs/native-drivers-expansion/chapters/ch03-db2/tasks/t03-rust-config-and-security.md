---
type: Task
id: "ch03-db2:t03"
chapter_id: ch03-db2
title: "Implement Db2 config, URL parser, and IBM security mapping"
description: "Add Db2ClientConfig, db2/db2s URL parsing, IBM security mapping, TLS validation, and GSSAPI token sources with the static-token pool rule."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t02"
read_set:
  - "src/rs/vertebra-oracle/src/lib.rs:45-140"
  - "src/rs/vertebra-mssql/src/config.rs:1-90"
files:
  - src/rs/vertebra-db2/src/config.rs
  - src/rs/vertebra-db2/src/lib.rs
tests: []
estimated_loc: 290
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
  - id: oracle-dsn
    resource: src/rs/vertebra-oracle/src/lib.rs
    title: "Reference DSN parser rejecting :memory: and NUL bytes"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "Parent spec REQ-30 and REQ-31 contracts"
  - id: crate-justybase-db2
    resource: https://crates.io/crates/justybase-db2/0.1.0-alpha.3
    title: "Pure-Rust DRDA client crate for IBM Db2 LUW"
tags:
  - db2
  - rust
  - config
  - tls
---

# Implement Db2 config, URL parser, and IBM security mapping

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/config.rs` and add `pub mod config;` to `src/lib.rs`. Parse `db2://` and `db2s://`, map IBM `security` options, and validate TLS and GSSAPI invariants before any socket opens [^root-spec]. Inline `#[cfg(test)] mod tests`.

## Bounded Read Manifest

- `src/rs/vertebra-oracle/src/lib.rs:45-140`
- `src/rs/vertebra-mssql/src/config.rs:1-90`

## Symbol & Signature Contracts

```rust
pub const DEFAULT_DB2_PORT: u16 = 50_000;
pub const DEFAULT_CONNECT_TIMEOUT_MS: u64 = 10_000;
pub const DEFAULT_QUERY_TIMEOUT_MS: u64 = 30_000;
pub const DEFAULT_FETCH_BATCH_SIZE: usize = 1_024;
pub const DEFAULT_LOB_CHUNK_SIZE: usize = 65_536;

pub enum Db2SecurityMode { None, Ssl, Kerberos, KerberosSsl }
pub enum Db2SecmecMode { Auto, PlaintextPassword, EncryptedPassword, EncryptedUserAndPassword }
pub enum Db2TlsProfile { Compatible, Strict }

pub type Db2TokenProvider = Arc<dyn Fn() -> Result<Vec<u8>, Db2Error> + Send + Sync>;

#[derive(Clone)]
pub enum Db2TokenSource { Static(Arc<[u8]>), Provider(Db2TokenProvider) }

#[derive(Clone)]
pub enum Db2AuthMethod {
    Password { user: String, password: String, secmec: Db2SecmecMode },
    Gssapi { token: Db2TokenSource, principal: Option<String> },
}

#[derive(Clone)]
pub struct Db2ClientConfig {
    pub dsn: String, pub host: String, pub port: u16, pub database: String,
    pub application_name: String, pub current_schema: Option<String>,
    pub security: Db2SecurityMode, pub tls_enabled: bool, pub tls_profile: Db2TlsProfile,
    pub trust_server_certificate: bool, pub ca_pem: Option<Vec<u8>>, pub server_name: Option<String>,
    pub auth: Db2AuthMethod, pub connect_timeout_ms: u64, pub query_timeout_ms: u64,
    pub pool_min_size: u32, pub pool_max_size: u32, pub statement_cache_capacity: usize,
    pub fetch_batch_size: usize, pub lob_chunk_size: usize,
}
```

The three small enums derive `Clone, Copy, Debug, PartialEq, Eq`.

- `parse_security_option(raw: Option<&str>) -> Result<Db2SecurityMode, Db2Error>`: case-insensitive; `""`/`none`/`tcp`/`tcpip` -> `None`; `ssl`/`tls` -> `Ssl`; `kerberos`/`gssapi` -> `Kerberos`; `kerberos+ssl`/`ssl+kerberos`/`gssapi+ssl` -> `KerberosSsl`.
- `parse_secmec_mode(raw: Option<&str>) -> Result<Db2SecmecMode, Db2Error>`: `auto`; `3`/`usridpwd`/`server`; `7`/`usrencpwd`; `9`/`eusridpwd`/`server_encrypt` (matching upstream `src/config.rs` mode names) [^crate-justybase-db2].
- `parse_db2_dsn(dsn: &str) -> Result<Db2ClientConfig, Db2Error>` with query keys `security`, `ssl`, `tls`, `secmec`, `tls_profile`, `trust_server_certificate`, `server_name`, `current_schema`, `application_name`, `connect_timeout_ms`, `query_timeout_ms`.
- `Db2ClientConfig::validate(self) -> Result<Self, Db2Error>` enforces the rules below.
- Manual `Debug` for `Db2AuthMethod`, `Db2TokenSource`, and `Db2ClientConfig` prints `[REDACTED]` for passwords and tokens and `<provider>` for callbacks.

## Edge Cases & Error Semantics

- Reject empty input, NUL bytes, `:memory:`, `memory`, and `memory://` with `Db2Error::config` [^oracle-dsn]; reject unknown schemes by name.
- `db2s://` forces TLS; `db2s://...?tls=false` or `security=TCP` on `db2s://` fails.
- TLS without an explicit port defaults to `50001`. Upstream `Db2Session::connect` rewrites port `50000` to `50001` whenever `use_ssl` is set, so TLS with an explicit port `50000` fails with `Db2Error::config` naming that rewrite.
- Reject `tls_profile = Strict`, `trust_server_certificate = true`, and any `server_name`, because upstream `connect_tls` builds `ClientConfig` itself with `ServerName::try_from(config.host)`.
- A supplied `ca_pem` must parse at least one certificate via `rustls_pemfile::certs`.
- Kerberos security or a supplied token selects `Db2AuthMethod::Gssapi`, which holds no password. Kerberos security without a token source fails with `Db2Error::auth`; an empty static token fails the same way.
- A static token can authenticate only one physical connection, so `validate()` sets `pool_max_size = 1` and `pool_min_size = min(pool_min_size, 1)` for `Db2TokenSource::Static`. A `Provider` source keeps the configured sizes because `t08` calls it on every connect.
- Reject `port == 0`, empty database, `pool_max_size == 0`, `pool_min_size > pool_max_size`, `fetch_batch_size == 0`, and `lob_chunk_size == 0`.

## Public-Seam Test Blueprint

- `test_parse_db2_and_db2s_urls`.
- `test_reject_memory_and_nul_bytes`.
- `test_security_option_mapping`.
- `test_db2s_refuses_tls_downgrade`.
- `test_tls_default_port_and_explicit_50000_rejected`.
- `test_strict_tls_trust_cert_and_sni_override_rejected`.
- `test_ca_pem_validation_rejects_garbage` (accepts a PEM fixture string embedded in the test).
- `test_kerberos_requires_token_and_holds_no_password`.
- `test_static_token_forces_single_connection_pool`.
- `test_provider_token_keeps_pool_size`.
- `test_debug_redacts_password_and_token`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --lib config:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db2 --quiet -- -D warnings
```

## Acceptance Criteria

- `db2://` and `db2s://` parse with IBM `security` mapping, and downgrade combinations fail in `validate()`.
- Static GSSAPI tokens force a one-connection pool; providers do not.
- `Debug` output never shows passwords or token bytes.

## Notes & Discoveries

- `Db2ClientConfig::validate` caps `pool_max_size` at `1` for `Db2TokenSource::Static` so `Db2PoolCore` (`t10`) enforces single-connection reuse without duplicating token rules.

[^oracle-dsn]: `src/rs/vertebra-oracle/src/lib.rs` — Reference DSN parser rejecting :memory: and NUL bytes.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — Parent spec REQ-30 and REQ-31 contracts.
[^crate-justybase-db2]: https://crates.io/crates/justybase-db2/0.1.0-alpha.3 — Pure-Rust DRDA client crate for IBM Db2 LUW.
