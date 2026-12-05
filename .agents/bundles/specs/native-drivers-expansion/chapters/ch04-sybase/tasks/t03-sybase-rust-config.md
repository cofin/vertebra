---
type: Task
id: "ch04-sybase:t03"
chapter_id: ch04-sybase
title: "Implement SybaseClientConfig and sybase:// / sybases:// DSN parser"
description: "Create config.rs with SAP ASE connection fields, TLS mode and strict profile validation, password encryption modes, and with_database helper."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t02"
read_set:
  - "src/rs/vertebra-mssql/src/config.rs:1-120"
  - "src/rs/vertebra-db/src/connection.rs:215-260"
files:
  - src/rs/vertebra-sybase/src/config.rs
tests:
  - src/rs/vertebra-sybase/src/config.rs
estimated_loc: 230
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
  - id: mssql-config
    resource: src/rs/vertebra-mssql/src/config.rs
    title: "Reference native client config parser"
  - id: db-connection
    resource: src/rs/vertebra-db/src/connection.rs
    title: "Shared TlsMode, TlsProfile, and validate_tls_profile_mode"
tags:
  - sybase
  - rust
  - config
  - tls
---

# Implement `SybaseClientConfig` and `sybase://` / `sybases://` DSN parser

## Objective & Scope Boundary

Implement `src/rs/vertebra-sybase/src/config.rs` defining connection parameters, URL parsing for `sybase://` and `sybases://`, TLS profile validation, password encryption policy, and `with_database`. Include inline `#[cfg(test)] mod tests`.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/config.rs:1-120`
- `src/rs/vertebra-db/src/connection.rs:215-260`

## Contracts & Edge Cases

- Constants: `DEFAULT_SYBASE_PORT: u16 = 5000`, `DEFAULT_SYBASE_PACKET_SIZE: u16 = 4096`, `MIN_SYBASE_PACKET_SIZE: u16 = 512`, `DEFAULT_CONNECT_TIMEOUT_MS: u64 = 10_000`, `DEFAULT_QUERY_TIMEOUT_MS: u64 = 30_000`.
- `pub enum SybasePasswordEncryption { Auto, Required, Disabled }` with `parse(raw: &str) -> Result<Self, SybaseError>` and `as_str(&self) -> &'static str`. Default is `Auto`.
- `pub enum SybaseIsolationLevel { ReadUncommitted, ReadCommitted, RepeatableRead, Serializable }` with `parse(raw: &str)` returning ASE `SET TRANSACTION ISOLATION LEVEL <0|1|2|3>` SQL string (`0`..`3`).
- `pub enum SybaseTlsMode { Disable, Prefer, Require, VerifyCa, VerifyFull }` with `parse(raw: &str)` and `requires_immediate_tls(&self) -> bool` (defined locally so `vertebra-sybase` does not pull `vertebra-db/transport` -> `rcgen` -> `ring`). Reuse `vertebra_core::tls::TlsProfile` directly for `tls_profile`.
- `pub struct SybaseClientConfig`: `dsn`, `host` (`"127.0.0.1"`), `port` (`5000`), `database` (`"master"`), `user` (`"sa"`), `password` (`""`), `application_name` (`"vertebra-sybase"`), `charset` (`"utf8"`), `packet_size` (`4096`), `tls_mode: SybaseTlsMode`, `tls_profile: TlsProfile`, `password_encryption: SybasePasswordEncryption`, `ca_pem: Option<Vec<u8>>`, `client_cert_pem: Option<Vec<u8>>`, `client_key_pem: Option<Vec<u8>>`, `server_name: Option<String>`, `connect_timeout: Duration`, `query_timeout: Duration`, `pool_size: u32` (`5`), `max_overflow: u32` (`10`), `statement_cache_capacity: u32` (`128`).
- `from_dsn(dsn: &str) -> Result<Self, SybaseError>`:
  - Accept only `sybase` and `sybases` schemes; reject `memory://` or unknown schemes with `SybaseError::config`.
  - Default `tls_mode` to `TlsMode::Disable` for `sybase://` and `TlsMode::VerifyFull` for `sybases://`.
  - Parse percent-decoded user, password, path database, and query parameters (`tls_mode`, `sslmode`, `tls_profile`, `password_encryption`, `charset`, `packet_size`, `application_name`, `connect_timeout_ms`, `query_timeout_ms`).
- `validate(&self) -> Result<(), SybaseError>`:
  - Reject empty `host`, `port == 0`, `packet_size < 512`, or packet sizes that are not multiples of `512` (round check).
  - Reject `TlsProfile::Strict` whenever `!self.tls_mode.requires_immediate_tls()` (`Disable` or `Prefer`) with the same error semantics as `vertebra_db::validate_tls_profile_mode`.
  - Reject partial mTLS pair (only one of `client_cert_pem` / `client_key_pem` supplied).
  - Reject database names containing control characters or `NUL`.
- `build_rustls_client_config(&self) -> Result<Option<Arc<rustls::ClientConfig>>, SybaseError>` builds a `rustls::ClientConfig` from `self.tls_profile.crypto_provider()` (`aws_lc_rs`, offering `X25519MLKEM768` then `SECP384R1` for `Strict`) and `self.tls_profile.protocol_versions()`, loading `ca_pem` via `rustls_pemfile` or `webpki-root-certs` plus optional mTLS client cert/key.
- `with_database(&self, database: impl Into<String>) -> Result<Self, SybaseError>` clones config, updates `database` and `dsn`, and validates.
- Custom `Debug` implementation masks `password` as `"[REDACTED]"`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Default `sybase://` | `sybase://sa:pw@db.local/appdb` | `port = 5000`, `tls_mode = Disable`, `database = "appdb"` |
| Secure `sybases://` | `sybases://sa:pw@db.local:5001/appdb` | `port = 5001`, `tls_mode = VerifyFull` |
| Strict profile + disable | `sybase://host/db?tls_profile=strict` | `Err(Interface)` from `validate_tls_profile_mode` |
| Reject `memory://` | `memory://sybase` | `Err(Interface)` |
| Invalid packet size | `packet_size = 256` or `1000` | `Err(Interface)` |
| `with_database` | `cfg.with_database("reporting")` | New config with updated database and DSN |
| Redacted `Debug` | `format!("{cfg:?}")` | Contains `"[REDACTED]"`, omits raw password |

## Verification

Check Rust 2024 formatting now. Compiled unit tests run in `t15`.

```bash
rustfmt --edition 2024 --check src/rs/vertebra-sybase/src/config.rs
```

## Acceptance Criteria

- [ ] `sybase://` and `sybases://` parse cleanly with default port `5000` and distinct TLS defaults.
- [ ] `memory://`, invalid packet sizes, partial mTLS certs, and incompatible strict TLS modes fail with `InterfaceError`.
- [ ] `Debug` never prints raw password text.
- [ ] Inline `#[cfg(test)] mod tests` covers all seven matrix rows.
