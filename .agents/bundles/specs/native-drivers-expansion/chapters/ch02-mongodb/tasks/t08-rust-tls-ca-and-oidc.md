---
type: Task
id: "ch02-mongodb:t08"
chapter_id: ch02-mongodb
title: "Implement TempCaFile, bundled AWS RDS CA resolver, and OIDC callback bridge"
description: "Create tls_ca.rs (0600 temp CA files with drop cleanup and runtime RDS CA lookup) and oidc.rs (Python callback bridge to mongodb 3.10.2 Callback::machine)."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t07"
read_set:
  - "src/rs/vertebra-db/src/dialer.rs:33-37"
  - "src/rs/vertebra-py/src/db.rs:455-470"
files:
  - src/rs/vertebra-mongodb/src/tls_ca.rs
  - src/rs/vertebra-mongodb/src/oidc.rs
  - src/rs/vertebra-mongodb/src/lib.rs
tests:
  - src/rs/vertebra-mongodb/src/tls_ca.rs
  - src/rs/vertebra-mongodb/src/oidc.rs
estimated_loc: 280
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T22:00:00Z"
sources:
  - id: db-dialer
    resource: src/rs/vertebra-db/src/dialer.rs
    title: "Bundled AWS RDS Global Root CA PEM helper"
  - id: py-db
    resource: src/rs/vertebra-py/src/db.rs
    title: "aws_rds_root_ca_pem exposed from vertebra._vertebra"
  - id: crate-mongodb
    resource: https://crates.io/crates/mongodb/3.10.2
    title: "mongodb::options::oidc Callback, CallbackContext, and IdpServerResponse"
tags:
  - rust
  - mongodb
  - tls
  - oidc
---

# t08 — Implement `TempCaFile`, bundled AWS RDS CA resolver, and OIDC callback bridge

## Objective & Scope Boundary

Create `src/rs/vertebra-mongodb/src/tls_ca.rs` and `src/rs/vertebra-mongodb/src/oidc.rs`, and add `pub mod tls_ca;` and `pub mod oidc;` to `lib.rs`. `t09` consumes both when building `ClientOptions`.

## Bounded Read Manifest

- `src/rs/vertebra-db/src/dialer.rs:33-37` — `aws_rds_root_ca_pem()` [^db-dialer].
- `src/rs/vertebra-py/src/db.rs:455-470` — Python export of `aws_rds_root_ca_pem` in `vertebra._vertebra` [^py-db].

## Symbol & Signature Contracts

In `tls_ca.rs`:

```rust
pub struct TempCaFile { path: std::path::PathBuf }

impl TempCaFile {
    pub fn write_pem(pem: &str) -> Result<Self, MongoError>;
    pub fn path(&self) -> &std::path::Path;
}
impl Drop for TempCaFile { /* best-effort std::fs::remove_file */ }

pub fn resolve_bundled_aws_rds_ca_pem(py: Python<'_>) -> Result<String, MongoError>;
```

`resolve_bundled_aws_rds_ca_pem` imports `vertebra._vertebra.aws_rds_root_ca_pem` at runtime, so the crate never enables `vertebra-db/dialer` or `ring`.

In `oidc.rs` (`mongodb::options::oidc` in `3.10.2`; `CallbackContext` and `IdpServerResponse` are `#[non_exhaustive]`) [^crate-mongodb]:

- `pub fn build_machine_callback(callback: std::sync::Arc<Py<PyAny>>) -> oidc::Callback` using `oidc::Callback::machine(F)`, where `F: Fn(CallbackContext) -> BoxFuture<'static, mongodb::error::Result<IdpServerResponse>> + Send + Sync + 'static`.
- `pub(crate) fn callback_context_to_py<'py>(py: Python<'py>, ctx: &CallbackContext) -> PyResult<Bound<'py, PyDict>>` producing `{"version": int, "timeout_ms": int | None, "idp_info": dict | None}` from public fields.
- `pub(crate) fn py_return_to_idp_response(obj: &Bound<'_, PyAny>) -> Result<IdpServerResponse, MongoError>` building through `IdpServerResponse::builder().access_token(..).expires(..).refresh_token(..).build()`.

## Edge Cases & Error Semantics

- `write_pem` rejects empty input or input without `BEGIN CERTIFICATE` with `ImproperConfiguration`.
- `write_pem` creates a unique file in `std::env::temp_dir()` with `OpenOptions::new().write(true).create_new(true)` and Unix mode `0o600`.
- `resolve_bundled_aws_rds_ca_pem` raises `ImproperConfiguration` naming `vertebra-core` when `vertebra._vertebra` cannot be imported.
- The callback future runs `tokio::task::spawn_blocking(move || Python::attach(...))`, so Tokio workers never wait on the GIL.
- Accepted callback returns: `str` (token), `tuple[str, float | None]` (token, `expires_in_seconds`), or `dict` with `access_token` plus optional `expires_in_seconds` and `refresh_token`. `expires` is `Instant::now() + Duration::from_secs_f64(expires_in_seconds)`.
- Other return types, negative expiry, or a raised Python exception map to `mongodb::error::Error::custom(...)`, which `t03` classifies as `OperationalError`.

## Public-Seam Test Blueprint

`tls_ca::tests`:

1. `test_temp_ca_file_permissions_and_drop_cleanup` — mode `0o600` on Unix, content matches, file unlinked after drop.
2. `test_temp_ca_file_rejects_non_pem` — empty and non-PEM input raise `ImproperConfiguration`.
3. `test_resolve_bundled_aws_rds_ca_pem` — returns text containing `BEGIN CERTIFICATE`; skips with an early `return` when `py.import("vertebra._vertebra")` fails.

`oidc::tests`:

4. `test_py_return_to_idp_response_variants` — `"t"`, `("t", 300.0)`, `("t", None)`, and `{"access_token": "t", "expires_in_seconds": 60, "refresh_token": "r"}` produce matching fields.
5. `test_py_return_to_idp_response_rejects_invalid` — `123`, `("t", -1.0)`, and `{}` return errors.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --lib tls_ca:: --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --lib oidc:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --all-targets --quiet -- -D warnings
```

## Acceptance Criteria

- [ ] `TempCaFile` writes mode `0600` files and unlinks on `Drop`.
- [ ] The RDS CA resolver loads PEM text from `vertebra._vertebra` at runtime.
- [ ] OIDC responses use the `IdpServerResponse` builder and the callback runs inside `spawn_blocking`.
- [ ] `tls_ca::` and `oidc::` tests and `cargo clippy` pass.

## Notes & Discoveries

None.

[^db-dialer]: `src/rs/vertebra-db/src/dialer.rs` — Bundled AWS RDS root CA PEM accessor.
[^py-db]: `src/rs/vertebra-py/src/db.rs` — `aws_rds_root_ca_pem` Python export.
[^crate-mongodb]: https://crates.io/crates/mongodb/3.10.2
