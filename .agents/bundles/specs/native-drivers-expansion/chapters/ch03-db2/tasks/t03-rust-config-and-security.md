---
type: Task
id: "ch03-db2:t03"
chapter_id: ch03-db2
title: "Implement Db2 config, URL parser, and IBM security mapping"
description: "Add Db2ClientConfig, db2/db2s URL parsing, IBM security option mapping, TLS validation, and fail-closed Kerberos config rules."
worksheet_format: full
status: draft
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
tests: []
estimated_loc: 235
plan_revision: 2
plan_commit: 1e737c47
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
updated_at: "2026-12-05T19:45:00Z"
commit: null
sources:
  - id: oracle-dsn
    resource: src/rs/vertebra-oracle/src/lib.rs
    title: "Reference DSN parser rejecting :memory: and NUL bytes"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "Parent spec REQ-30 and REQ-31 contracts"
tags:
  - db2
  - rust
  - config
  - tls
---

# Implement Db2 config, URL parser, and IBM security mapping

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/config.rs` with `Db2ClientConfig`, `Db2SecurityMode`, `Db2SecmecMode`, `Db2TlsProfile`, and `Db2AuthMethod` [^root-spec]. Parse `db2://` and `db2s://` URLs plus IBM-style `security` options (`SSL`, `TCP`, `TCPIP`, `KERBEROS`, `GSSAPI`) and validate TLS and Kerberos token invariants before any socket opens. Include inline `#[cfg(test)] mod tests`.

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Db2SecurityMode {
    None,
    Ssl,
    Kerberos,
    KerberosSsl,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Db2SecmecMode {
    Auto,
    PlaintextPassword,        // SECMEC 3 (USRIDPWD)
    EncryptedPassword,        // SECMEC 7 (USRENCPWD)
    EncryptedUserAndPassword, // SECMEC 9 (EUSRIDPWD)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Db2TlsProfile {
    Compatible,
    Strict,
}

#[derive(Clone, PartialEq, Eq)]
pub enum Db2AuthMethod {
    Password { user: String, password: String, secmec: Db2SecmecMode },
    GssapiToken { token: Vec<u8>, principal: Option<String> },
}

#[derive(Clone)]
pub struct Db2ClientConfig {
    pub dsn: String,
    pub host: String,
    pub port: u16,
    pub database: String,
    pub application_name: String,
    pub current_schema: Option<String>,
    pub security: Db2SecurityMode,
    pub tls_enabled: bool,
    pub tls_profile: Db2TlsProfile,
    pub trust_server_certificate: bool,
    pub ca_pem: Option<Vec<u8>>,
    pub server_name: Option<String>,
    pub auth: Db2AuthMethod,
    pub connect_timeout_ms: u64,
    pub query_timeout_ms: u64,
    pub pool_min_size: u32,
    pub pool_max_size: u32,
    pub statement_cache_capacity: usize,
    pub fetch_batch_size: usize,
    pub lob_chunk_size: usize,
}
```

- `pub fn parse_security_option(raw: Option<&str>) -> Result<Db2SecurityMode, Db2Error>`: case-insensitive mapping (`""`/`"none"`/`"tcp"`/`"tcpip"` -> `None`; `"ssl"`/`"tls"` -> `Ssl`; `"kerberos"`/`"gssapi"` -> `Kerberos`; `"kerberos+ssl"`/`"ssl+kerberos"`/`"gssapi+ssl"` -> `KerberosSsl`).
- `pub fn parse_secmec_mode(raw: Option<&str>) -> Result<Db2SecmecMode, Db2Error>`: maps `"auto"`, `"3"`/`"usridpwd"`/`"server"`, `"7"`/`"usrencpwd"`, `"9"`/`"eusridpwd"`/`"server_encrypt"` (matching verified `justybase-db2` `0.1.0-alpha.3` `src/config.rs:393-396`; SECMEC `11` selects `kerberos`/`gssapi`/`gssplugin`).
- `pub fn parse_db2_dsn(dsn: &str) -> Result<Db2ClientConfig, Db2Error>`: parses `db2://` and `db2s://`, supports query keys `security`, `ssl`, `tls`, `secmec`, `tls_profile`, `trust_server_certificate`, `server_name`, `current_schema`, `application_name`, `connect_timeout_ms`, `query_timeout_ms`.
- `Db2ClientConfig::validate(self) -> Result<Self, Db2Error>`: enforces all invariants below.
- Custom `std::fmt::Debug` for `Db2AuthMethod` and `Db2ClientConfig` that redacts `password` and `token` as `"[REDACTED]"`.

## Edge Cases & Error Semantics

- Reject empty strings, NUL bytes (`\0`), `:memory:`, `memory`, and `memory://` with `Db2Error::config` [^oracle-dsn].
- Reject unsupported URL schemes with a message naming the rejected scheme.
- `db2s://` forces `tls_enabled = true`; reject contradictory `db2s://...?tls=false` or `security=TCP` on `db2s://` to prevent silent TLS downgrade.
- Reject `tls_profile = Strict` unconditionally with `Db2Error::config` (mapped to `ImproperConfigurationError`), matching `vertebra-mysql` and `vertebra-oracle`, because `justybase-db2` `0.1.0-alpha.3` constructs `ClientConfig::builder()` internally without protocol-version or key-exchange hooks.
- Reject `trust_server_certificate == true` and non-empty `server_name` SNI overrides with `Db2Error::config`, because `justybase-db2` `0.1.0-alpha.3` always verifies certificates via `RootCertStore` and hardcodes `ServerName::try_from(config.host.clone())`.
- When `ca_pem` is supplied, verify it parses at least one X.509 certificate via `rustls_pemfile::certs` during `validate()`.
- When `security` is `Kerberos` or `KerberosSsl`, OR when `krb_token` is supplied, construct `Db2AuthMethod::GssapiToken` and reject empty token bytes with `Db2Error::auth`. Never mix or store a fallback password inside `GssapiToken`.
- Clamp or reject `port == 0`, `database.is_empty()`, `pool_max_size == 0`, `pool_min_size > pool_max_size`, `fetch_batch_size == 0`, and `lob_chunk_size == 0`.

## Public-Seam Test Blueprint

Add inline `#[cfg(test)] mod tests`:
- `test_parse_db2_and_db2s_urls`: checks default port `50000`, percent-decoded user/password, database path, and `tls_enabled` flag.
- `test_reject_memory_and_nul_bytes`: checks `:memory:`, `memory://`, empty DSN, and embedded `\0`.
- `test_security_option_mapping`: verifies `SSL`, `TCPIP`, `KERBEROS`, `KERBEROS+SSL`, and invalid values.
- `test_db2s_refuses_tls_downgrade`: asserts `db2s://host/db?tls=false` fails with `Db2ErrorKind::Interface`.
- `test_strict_tls_trust_cert_and_sni_override_rejected`.
- `test_ca_pem_validation_rejects_garbage_and_accepts_rcgen_cert`.
- `test_kerberos_rejects_empty_token_and_drops_password`.
- `test_debug_redacts_password_and_krb_token`.

## Verification

Run targeted Rust tests once `t13` wires `src/lib.rs`:

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 config::tests --quiet
```

## Acceptance Criteria

- `db2://` and `db2s://` parse cleanly with IBM-style `security` option mapping.
- Invalid TLS downgrade combinations, empty Kerberos tokens, `:memory:`, and malformed PEM bundles fail during `validate()`.
- `Debug` output never reveals passwords or Kerberos tokens.

## Notes & Discoveries

- `Db2AuthMethod` is a mutually exclusive enum so password fallback is unrepresentable once Kerberos token auth is selected.

[^oracle-dsn]: `src/rs/vertebra-oracle/src/lib.rs` — Reference DSN parsing and `:memory:` rejection.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-30 and REQ-31 requirements.
