---
type: Task
id: "ch03-db2:t08"
chapter_id: ch03-db2
title: "Implement DRDA transport, provider install, and cancel handle"
description: "Open justybase-db2 sessions with the aws-lc-rs rustls provider installed, map SECMEC and GSSAPI sources, and expose an optional async interrupt handle."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t07"
read_set:
  - "src/rs/vertebra-mssql/src/transport.rs:90-110"
  - "src/rs/vertebra-db/src/lib.rs:48-53"
  - "src/rs/vertebra-mssql/src/lib.rs:51-67"
files:
  - src/rs/vertebra-db2/src/transport.rs
  - src/rs/vertebra-db2/src/lib.rs
tests: []
estimated_loc: 280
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
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "Parent spec REQ-06, REQ-30, REQ-31, and REQ-33"
  - id: db-lib
    resource: src/rs/vertebra-db/src/lib.rs
    title: "install_rustls_provider installs aws-lc-rs as process default"
  - id: mssql-transport
    resource: src/rs/vertebra-mssql/src/transport.rs
    title: "Provider install before connect precedent"
  - id: crate-justybase-db2
    resource: https://crates.io/crates/justybase-db2/0.1.0-alpha.3
    title: "Pure-Rust DRDA client crate for IBM Db2 LUW"
tags:
  - db2
  - rust
  - drda
  - tls
  - auth
---

# Implement DRDA transport, provider install, and cancel handle

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/transport.rs` and add `pub mod transport;` to `src/lib.rs`. This module implements the DRDA transport, rustls provider install, GSSAPI fail-closed auth, and interrupt contracts from the parent spec [^root-spec] and is the only caller of `justybase_db2::Db2Session::connect` and `Db2InterruptHandle::interrupt` [^crate-justybase-db2]. Pooling belongs to `t10`.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/transport.rs:90-110` (`install_rustls_provider()` before connect) [^mssql-transport]
- `src/rs/vertebra-db/src/lib.rs:48-53` [^db-lib]
- `src/rs/vertebra-mssql/src/lib.rs:51-67` (`db_runtime_handle().spawn`)

## Symbol & Signature Contracts

```rust
pub const SECMEC_AUTO: u16 = 0;
pub const SECMEC_USRIDPWD: u16 = 3;
pub const SECMEC_USRENCPWD: u16 = 7;
pub const SECMEC_EUSRIDPWD: u16 = 9;
pub const SECMEC_KERBEROS: u16 = 11;

pub struct Db2OpenedSession {
    pub session: justybase_db2::Db2Session,
    pub cancel: Db2CancelHandle,
    pub token_file: Option<TempSecretFile>,
}

#[derive(Clone)]
pub struct Db2CancelHandle { /* Option<Db2InterruptHandle>, Duration, Arc<Db2StagedSecrets>, Arc<AtomicBool> */ }

impl Db2CancelHandle {
    pub fn is_supported(&self) -> bool;
    pub fn cancel(&self) -> Result<(), Db2Error>;
    pub async fn interrupt(&self) -> Result<(), Db2Error>;
    pub fn mark_closed(&self);
}

pub fn build_upstream_config(cfg: &Db2ClientConfig, secrets: &Db2StagedSecrets, token_file: Option<&Path>) -> justybase_db2::Config;
pub async fn open_drda_connection(cfg: &Db2ClientConfig, secrets: &Arc<Db2StagedSecrets>) -> Result<Db2OpenedSession, Db2Error>;
```

- **Crypto provider:** Upstream enables `tokio-rustls/ring` and calls `ClientConfig::builder()` with no provider (`connect_tls`, `session.rs:6761`), while the workspace `rustls` enables `aws_lc_rs`. With both providers compiled, rustls panics unless a process default exists. `open_drda_connection` and `Db2CancelHandle::interrupt` call `vertebra_db::install_rustls_provider()` first, so aws-lc-rs is the active provider [^db-lib]. `ring` stays linked only because upstream EUSRIDPWD uses `ring::rand` (`security/mod.rs:17`).
- `build_upstream_config` fills `host`, `port`, `database`, `use_ssl`, `timeout_ms` (`connect_timeout_ms`), `client_appl_name`, `ssl_root_ca_path` (from `secrets.ca_path()`), and auth. `Password` maps `Auto`/`Plaintext`/`Encrypted`/`EncryptedUserAndPassword` to `0`/`3`/`7`/`9`. `Gssapi` sets `security_mechanism = 11`, `gssapi_token_file` (static path or the per-connect `token_file`), and an empty `password`.
- `open_drda_connection` resolves a `Provider` token on `tokio::task::spawn_blocking`, stages it with `vertebra_db::temp_secret::TempSecretFile`, then runs `Db2Session::connect` under `tokio::time::timeout(connect_timeout_ms)`. Upstream errors convert through `From<justybase_db2::Db2Error>` (`t02`).
- The interrupt handle is optional. `session.interrupt_handle()` errors when the server sent no RDB interrupt token (`session.rs:2084-2090`), so the transport stores `.ok()` and never fails the connect on it.
- `Db2CancelHandle::cancel` returns `Ok(())` when closed and `Db2Error::not_supported` when no handle exists. Otherwise it spawns `self.interrupt()` on `db_runtime_handle()` and returns. `interrupt` installs the provider and awaits `Db2InterruptHandle::interrupt` under `tokio::time::timeout(query_timeout_ms)`. Upstream opens a new TCP or TLS connection for each interrupt, so the handle keeps its `Arc<Db2StagedSecrets>` clone.
- The interrupted operation completes with SQLCODE `-952` (mapped to `QueryCancelled`) or finishes normally if it won the race; callers await the original operation for the outcome.

## Edge Cases & Error Semantics

- GSSAPI fails closed: an empty provider result returns `Db2Error::auth` before any socket opens, and no code path sets a password for `Db2AuthMethod::Gssapi`.
- Connect timeout returns `Db2Error::connection_failure`; the per-connect token file drops with the error.
- `cancel()` from any thread never blocks the caller.

## Public-Seam Test Blueprint

- `test_provider_install_allows_client_config_builder`: calls `install_rustls_provider()` and builds `rustls::ClientConfig::builder().with_root_certificates(RootCertStore::empty()).with_no_client_auth()`, asserting `CryptoProvider::get_default().is_some()`.
- `test_tls_connect_to_closing_listener_errors_without_panic`: a `127.0.0.1:0` listener accepts and drops; `open_drda_connection` with `tls_enabled = true` returns `ConnectionFailure` instead of panicking in `connect_tls`.
- `test_build_upstream_config_maps_secmec_0_3_7_9_and_11`.
- `test_gssapi_config_clears_password_and_sets_token_file`.
- `test_provider_empty_token_fails_before_io` (listener sees zero accepts).
- `test_cancel_without_interrupt_token_returns_not_supported`.
- `test_cancel_after_close_is_noop`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --lib transport:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db2 --quiet -- -D warnings
```

## Acceptance Criteria

- Every connect and interrupt installs the aws-lc-rs provider first; TLS connect never panics on provider selection.
- Missing interrupt tokens degrade to `NotSupported` cancel instead of failed connects.
- Cancel runs on the DB runtime bounded by `query_timeout_ms` and keeps staged secrets alive.

## Notes & Discoveries

- `Db2OpenedSession.token_file` uses `vertebra_db::temp_secret::TempSecretFile` so per-connect provider tokens zeroize and unlink automatically when the connection closes or connect times out.

[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — Parent spec REQ-06, REQ-30, REQ-31, and REQ-33.
[^db-lib]: `src/rs/vertebra-db/src/lib.rs` — install_rustls_provider installs aws-lc-rs as process default.
[^mssql-transport]: `src/rs/vertebra-mssql/src/transport.rs` — Provider install before connect precedent.
[^crate-justybase-db2]: https://crates.io/crates/justybase-db2/0.1.0-alpha.3 — Pure-Rust DRDA client crate for IBM Db2 LUW.
