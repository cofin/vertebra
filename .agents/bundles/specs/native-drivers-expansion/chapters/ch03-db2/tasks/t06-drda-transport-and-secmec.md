---
type: Task
id: "ch03-db2:t06"
chapter_id: ch03-db2
title: "Implement DRDA transport, TLS, SECMEC, and fail-closed GSSAPI"
description: "Wrap justybase-db2 DRDA TCP/TLS 1.2-1.3 transport, custom CA roots, SECMEC 3/7/9 negotiation, fail-closed GSSAPI, and SQL interrupt cancel."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t03"
read_set:
  - "src/rs/vertebra-mssql/src/transport.rs:1-80"
  - "src/rs/vertebra-db/src/connection.rs:1-60"
files:
  - src/rs/vertebra-db2/src/transport.rs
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
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "Parent spec REQ-30, REQ-31, and REQ-33"
  - id: crate-justybase-db2
    resource: https://crates.io/crates/justybase-db2/0.1.0-alpha.3
    title: "Pure-Rust DRDA/DDM transport crate"
tags:
  - db2
  - rust
  - drda
  - tls
  - auth
---

# Implement DRDA transport, TLS, SECMEC, and fail-closed GSSAPI

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/transport.rs` as the thin, well-isolated wrapper over `justybase-db2 = "=0.1.0-alpha.3"` DRDA connection opening, TLS `1.2`/`1.3` custom CA setup, SECMEC `3`/`7`/`9` negotiation policy, caller-supplied GSSAPI/Kerberos token pass-through, and DRDA SQL interrupt cancel handle [^root-spec] [^crate-justybase-db2]. Include inline `#[cfg(test)] mod tests`. Connection pooling belongs in `t07`.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/transport.rs:1-80`
- `src/rs/vertebra-db/src/connection.rs:1-60`

## Symbol & Signature Contracts

```rust
pub const SECMEC_USRIDPWD: u16 = 3;
pub const SECMEC_USRENCPWD: u16 = 7;
pub const SECMEC_EUSRIDPWD: u16 = 9;
pub const SECMEC_KERBEROS: u16 = 11;

/// Mode-0600 temporary file guard backing `ssl_root_ca_path` and `gssapi_token_file`.
/// Overwrites file bytes with zeros before unlinking on `Drop`.
pub struct TempSecretFile { /* path: PathBuf, len: usize */ }

pub struct Db2CancelHandle { /* wraps justybase_db2::Db2InterruptHandle + atomic closed flag */ }

impl Db2CancelHandle {
    pub fn cancel(&self) -> Result<(), Db2Error>;
    pub fn is_closed(&self) -> bool;
}

pub fn build_upstream_config(
    cfg: &Db2ClientConfig,
) -> Result<(justybase_db2::Config, Vec<TempSecretFile>), Db2Error>;
pub async fn open_drda_connection(
    cfg: &Db2ClientConfig,
) -> Result<(justybase_db2::Db2Session, Db2CancelHandle, Vec<TempSecretFile>), Db2Error>;
pub fn map_upstream_error(err: justybase_db2::Db2Error) -> Db2Error;
```

- `build_upstream_config`:
  - Populate `justybase_db2::Config` (`host`, `port`, `database`, `use_ssl`, `timeout_ms`, `protocol_limits`, `security_mechanism`, `client_appl_name`).
  - `Db2AuthMethod::GssapiToken` -> reject empty bytes, write token bytes into a mode-`0600` `create_new(true)` `TempSecretFile`, set `config.security_mechanism = SECMEC_KERBEROS` (`11`) and `config.gssapi_token_file`, and leave `config.password` empty (verified in `justybase-db2/src/network/session.rs:4646` and `docs/KERBEROS-STATUS.md`: upstream reads token bytes from `gssapi_token_file` and never falls back to password auth).
  - `Db2AuthMethod::Password { secmec, .. }` -> map `Auto` -> `0` (upstream auto-negotiation across `3`/`7`/`9`), `PlaintextPassword` -> `3` (`USRIDPWD`), `EncryptedPassword` -> `7` (`USRENCPWD`), `EncryptedUserAndPassword` -> `9` (`EUSRIDPWD`).
  - When `cfg.ca_pem` is supplied, stage PEM bytes to a mode-`0600` `TempSecretFile` and set `config.ssl_root_ca_path` (upstream reads PEM certificates from disk in `build_root_store`).
  - Reject `cfg.tls_profile == Db2TlsProfile::Strict`, `cfg.trust_server_certificate`, and `cfg.server_name.is_some()` with `Db2Error::config` because upstream `connect_tls` hardcodes `ClientConfig::builder()` and `ServerName::try_from(config.host.clone())`.
  - Keep `TempSecretFile` guards owned alongside `Db2Session` until after connection handshake / drop; never leak temp files on error.
- `open_drda_connection`: enforces `cfg.connect_timeout_ms` via `tokio::time::timeout`, calls `justybase_db2::Db2Session::connect(upstream_cfg).await`, extracts `session.interrupt_handle()?` (`Db2InterruptHandle`), and maps `justybase_db2::Db2Error` via `kind` (`Db2ErrorKind`), `sql_code`, `sql_state`, and `outcome` (`Db2OperationOutcome`).

## Edge Cases & Error Semantics

- **Fail-closed Kerberos:** If the server does not offer the Kerberos SECMEC or rejects the caller's token, return `Db2Error::auth` (`sqlstate = "28000"`, `is_transient = false`). Never retry with username/password.
- **No common SECMEC:** Return `Db2Error::auth` listing numeric offered codes without printing credentials.
- **Invalid SNI override:** Map invalid `ServerName` to `Db2Error::config` before connecting.
- **Idempotent cancel:** Calling `Db2CancelHandle::cancel()` after close is an idempotent `Ok(())` no-op.
- **TLS provider isolation:** Keep `ring` usage scoped strictly to `justybase-db2` TLS config without touching `CryptoProvider::install_default`.

## Public-Seam Test Blueprint

Add inline `#[cfg(test)] mod tests`:
- `test_temp_secret_file_mode_0600_zeroizes_and_unlinks_on_drop`.
- `test_build_upstream_config_maps_secmec_3_7_9_and_11`.
- `test_build_upstream_config_gssapi_clears_password_and_stages_token_file`.
- `test_gssapi_empty_token_rejected_before_io`.
- `test_build_upstream_config_rejects_strict_tls_and_sni_override`.
- `test_cancel_handle_noop_after_close`.

## Verification

Run targeted Rust tests once `t13` wires `src/lib.rs`:

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 transport::tests --quiet
```

## Acceptance Criteria

- All `justybase-db2` connection setup, TLS root loading, SECMEC selection, and interrupt wiring live behind `transport.rs`.
- GSSAPI token auth fails closed with zero password fallback path.
- `Db2CancelHandle::cancel()` is safe to call from any thread and idempotent after connection close.

## Notes & Discoveries

- Verified in `justybase-db2` `0.1.0-alpha.3`: `SECMEC 3` = `USRIDPWD`, `7` = `USRENCPWD`, `9` = `EUSRIDPWD`, `11` = `KERBEROS`/`GSSAPI`. Upstream reads CA PEM from `ssl_root_ca_path` and GSSAPI token bytes from `gssapi_token_file`.

[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-30, REQ-31, and REQ-33 requirements.
[^crate-justybase-db2]: https://crates.io/crates/justybase-db2/0.1.0-alpha.3
