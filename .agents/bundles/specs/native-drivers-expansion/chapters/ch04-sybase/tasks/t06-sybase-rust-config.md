---
type: Task
id: "ch04-sybase:t06"
chapter_id: ch04-sybase
title: "Implement SybaseClientConfig and sybase/sybases DSN parser"
description: "Create config.rs with connection fields, local SybaseTlsMode, password encryption policy, validation, and with_database."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t05"
read_set:
  - "src/rs/vertebra-mssql/src/config.rs:150-300"
  - "src/rs/vertebra-core/src/tls.rs:1-60"
files:
  - src/rs/vertebra-sybase/src/config.rs
  - src/rs/vertebra-sybase/src/lib.rs
tests:
  - src/rs/vertebra-sybase/src/config.rs
estimated_loc: 290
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
  - id: mssql-config
    resource: src/rs/vertebra-mssql/src/config.rs
    title: "Reference native client config parser"
  - id: core-tls
    resource: src/rs/vertebra-core/src/tls.rs::TlsProfile
    title: "TlsProfile crypto provider and protocol versions"
tags:
  - sybase
  - rust
  - config
---

# Implement SybaseClientConfig and sybase/sybases DSN parser

## Objective & Scope Boundary

Implement connection parameters, `sybase://` and `sybases://` parsing, validation, and `with_database`, with inline tests. TLS client construction lands in `t07`. Add `mod config;` to `lib.rs`. [^mssql-config] [^core-tls]

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/config.rs:150-300`
- `src/rs/vertebra-core/src/tls.rs:1-60`

## Contracts & Edge Cases

- Constants: `DEFAULT_SYBASE_PORT: u16 = 5000`, `DEFAULT_SYBASE_PACKET_SIZE: u16 = 4096`, `MIN_SYBASE_PACKET_SIZE: u16 = 512`, `DEFAULT_CONNECT_TIMEOUT_MS: u64 = 10_000`, `DEFAULT_QUERY_TIMEOUT_MS: u64 = 30_000`.
- `pub enum SybaseTlsMode { Disable, Prefer, Require, VerifyCa, VerifyFull }` with `parse`, `as_str`, and `requires_immediate_tls()` (`true` for `Require`, `VerifyCa`, `VerifyFull`). This local enum is the only TLS mode type in the crate.
- `pub enum SybasePasswordEncryption { Auto, Required, Disabled }` with `parse` and `as_str`; default `Auto`.
- `pub enum SybaseIsolationLevel { ReadUncommitted, ReadCommitted, RepeatableRead, Serializable }` with `parse` and `set_sql()` returning `SET TRANSACTION ISOLATION LEVEL 0`..`3`.
- `pub struct SybaseClientConfig`: `dsn`, `host` (`"127.0.0.1"`), `port` (`5000`), `database` (`"master"`), `user` (`"sa"`), `password` (`""`), `application_name` (`"vertebra-sybase"`), `charset` (`"utf8"`), `packet_size` (`4096`), `tls_mode: SybaseTlsMode`, `tls_profile: vertebra_core::tls::TlsProfile`, `password_encryption`, `ca_pem`, `client_cert_pem`, `client_key_pem` (`Option<Vec<u8>>`), `server_name: Option<String>`, `connect_timeout`, `query_timeout` (`Duration`), `statement_cache_capacity` (`128`). Omit unused `pool_size` and `max_overflow` fields because `SybaseClient` manages a single session (`SybaseBrokerBackend::new` takes pool bounds directly).
- `from_dsn(dsn) -> Result<Self, SybaseError>`: accepts only `sybase` and `sybases`; `sybase://` defaults to `SybaseTlsMode::Disable`, `sybases://` to `SybaseTlsMode::VerifyFull`. Parses percent-decoded user, password, path database, and query keys `tls_mode`, `sslmode`, `tls_profile`, `password_encryption`, `charset`, `packet_size`, `application_name`, `connect_timeout_ms`, `query_timeout_ms`.
- `validate()` rejects with `SybaseError::config` (`InterfaceError`): empty host, `port == 0`, `packet_size` below `512` or not a multiple of `512`, a partial mTLS pair, database names with control characters, `NUL`, or `]`, and `TlsProfile::Strict` with a mode where `requires_immediate_tls()` is `false`. The strict check is local and uses the message wording of the shared strict-profile rule (`use require, verify-ca, or verify-full`).
- `with_database(database) -> Result<Self, SybaseError>` clones, updates `database` and `dsn`, and validates.
- `Debug` prints `password` as `"[REDACTED]"`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Default `sybase://` | `sybase://sa:pw@db.local/appdb` | `port = 5000`, `Disable`, `database = "appdb"` |
| Secure `sybases://` | `sybases://sa:pw@db.local:5001/appdb` | `port = 5001`, `VerifyFull` |
| Strict with disable | `sybase://h/db?tls_profile=strict` | `Err(Interface)` |
| Strict with verify-full | `sybases://h/db?tls_profile=strict` | `Ok` |
| Unknown scheme | `memory://sybase` | `Err(Interface)` |
| Bad packet size | `256` or `1000` | `Err(Interface)` |
| `with_database` | `"reporting"` | New config with updated database and DSN |
| Redacted `Debug` | `format!("{cfg:?}")` | Contains `[REDACTED]`, omits password |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib config:: --quiet
```

## Acceptance Criteria

- [ ] `sybase://` and `sybases://` parse with port `5000` and distinct TLS defaults.
- [ ] No `vertebra_db::TlsMode` or `vertebra_db::validate_tls_profile_mode` reference exists; strict profile checks use `SybaseTlsMode`.
- [ ] `cargo test --lib config::` passes with all eight matrix rows.

[^mssql-config]: `src/rs/vertebra-mssql/src/config.rs` — Reference native client config parser.
[^core-tls]: `src/rs/vertebra-core/src/tls.rs::TlsProfile` — TlsProfile crypto provider and protocol versions.
