---
type: Task
id: "ch02-mongodb:t08"
chapter_id: ch02-mongodb
title: "Hoist shared TempSecretFile into vertebra-db and implement MongoDB CA resolver and OIDC bridge"
description: "Create vertebra-db/src/temp_secret.rs (0600 create-new, zeroize, unlink on Drop), wrap it in tls_ca.rs with runtime RDS CA lookup, and implement oidc.rs Callback::machine bridge."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t07"
read_set:
  - "src/rs/vertebra-db/src/lib.rs:18-55"
  - "src/rs/vertebra-db/src/dialer.rs:33-37"
  - "src/rs/vertebra-py/src/db.rs:455-470"
files:
  - src/rs/vertebra-db/src/temp_secret.rs
  - src/rs/vertebra-db/src/lib.rs
  - src/rs/vertebra-mongodb/src/tls_ca.rs
  - src/rs/vertebra-mongodb/src/oidc.rs
  - src/rs/vertebra-mongodb/src/lib.rs
tests:
  - src/rs/vertebra-db/src/temp_secret.rs
  - src/rs/vertebra-mongodb/src/tls_ca.rs
  - src/rs/vertebra-mongodb/src/oidc.rs
estimated_loc: 300
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-06T03:45:00Z"
sources:
  - id: db-lib
    resource: src/rs/vertebra-db/src/lib.rs
    title: "Shared database crate module exports"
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

# t08 — Hoist shared `TempSecretFile` into `vertebra-db` and implement MongoDB CA resolver and OIDC bridge

## Objective & Scope Boundary

Create `src/rs/vertebra-db/src/temp_secret.rs` and export `pub mod temp_secret; pub use temp_secret::TempSecretFile;` unconditionally (std-only, zero Arrow or `ring` dependencies) from `src/rs/vertebra-db/src/lib.rs` so `ch02-mongodb` and `ch03-db2:t07` share one `0600` zeroizing temp-file helper (R3) [^db-lib]. Create `src/rs/vertebra-mongodb/src/tls_ca.rs` (wrapping `vertebra_db::TempSecretFile` plus runtime AWS RDS CA resolution) and `src/rs/vertebra-mongodb/src/oidc.rs`, and add `pub mod tls_ca;` and `pub mod oidc;` to `src/rs/vertebra-mongodb/src/lib.rs`. `t09` consumes both when building `ClientOptions`.

## Bounded Read Manifest

- `src/rs/vertebra-db/src/lib.rs:18-55` — Unconditional vs feature-gated module exports [^db-lib].
- `src/rs/vertebra-db/src/dialer.rs:33-37` — `aws_rds_root_ca_pem()` [^db-dialer].
- `src/rs/vertebra-py/src/db.rs:455-470` — Python export of `aws_rds_root_ca_pem` in `vertebra._vertebra` [^py-db].

## Symbol & Signature Contracts

In `src/rs/vertebra-db/src/temp_secret.rs` (std-only, no extra crate dependencies):

```rust
pub struct TempSecretFile {
    path: std::path::PathBuf,
    len: usize,
}

impl TempSecretFile {
    pub fn new(prefix: &str, suffix: &str, bytes: &[u8]) -> std::io::Result<Self>;
    pub fn path(&self) -> &std::path::Path;
}
```

- `TempSecretFile::new` creates a unique file in `std::env::temp_dir()` using `OpenOptions::new().write(true).create_new(true)` with Unix mode `0o600` (`OpenOptionsExt`), writes `bytes`, and flushes.
- `Debug` prints only the path, never file contents.
- `Drop` overwrites the file's `len` bytes with zeros, calls `sync_all()`, and unlinks the path; errors in `Drop` are ignored.

In `src/rs/vertebra-mongodb/src/tls_ca.rs`:

```rust
pub struct TempCaFile(vertebra_db::TempSecretFile);

impl TempCaFile {
    pub fn write_pem(pem: &str) -> Result<Self, MongoError>;
    pub fn path(&self) -> &std::path::Path;
}

pub fn resolve_bundled_aws_rds_ca_pem(py: Python<'_>) -> Result<String, MongoError>;
```

`resolve_bundled_aws_rds_ca_pem` imports `vertebra._vertebra.aws_rds_root_ca_pem` at runtime, so the crate never enables `vertebra-db/dialer` or `ring`.

In `oidc.rs` (`mongodb::options::oidc` in `3.10.2`; `CallbackContext` and `IdpServerResponse` are `#[non_exhaustive]`) [^crate-mongodb]:

- `pub fn build_machine_callback(callback: std::sync::Arc<Py<PyAny>>) -> oidc::Callback` using `oidc::Callback::machine(F)`, where `F: Fn(CallbackContext) -> BoxFuture<'static, mongodb::error::Result<IdpServerResponse>> + Send + Sync + 'static`.
- `pub(crate) fn callback_context_to_py<'py>(py: Python<'py>, ctx: &CallbackContext) -> PyResult<Bound<'py, PyDict>>` producing `{"version": int, "timeout_ms": int | None, "idp_info": dict | None}` from public fields.
- `pub(crate) fn py_return_to_idp_response(obj: &Bound<'_, PyAny>) -> Result<IdpServerResponse, MongoError>` building through `IdpServerResponse::builder().access_token(..).expires(..).refresh_token(..).build()`.

## Edge Cases & Error Semantics

- `write_pem` rejects empty input or input without `BEGIN CERTIFICATE` with `ImproperConfiguration`, then delegates to `vertebra_db::TempSecretFile::new("vtb-mg-ca-", ".pem", pem.as_bytes())`.
- `TempSecretFile` uses only `std` so `vertebra-db` stays isolated (no Arrow, `rcgen`, or `ring` pulled into `vertebra-redis`, `vertebra-valkey`, or `vertebra-mongodb`).
- `resolve_bundled_aws_rds_ca_pem` raises `ImproperConfiguration` naming `vertebra-core` when `vertebra._vertebra` cannot be imported.
- The callback future runs `tokio::task::spawn_blocking(move || Python::attach(...))`, so Tokio workers never wait on the GIL.
- Accepted callback returns: `str` (token), `tuple[str, float | None]` (token, `expires_in_seconds`), or `dict` with `access_token` plus optional `expires_in_seconds` and `refresh_token`. `expires` is `Instant::now() + Duration::from_secs_f64(expires_in_seconds)`.
- Other return types, negative expiry, or a raised Python exception map to `mongodb::error::Error::custom(...)`, which `t03` classifies as `OperationalError`.

## Public-Seam Test Blueprint

`vertebra_db::temp_secret::tests`:

1. `test_temp_secret_file_mode_zeroize_and_unlink` — Unix mode is `0o600`, content matches, `Debug` omits secret bytes, and drop overwrites and unlinks the file.

`tls_ca::tests`:

2. `test_temp_ca_file_permissions_and_drop_cleanup` — mode `0o600` on Unix, content matches, file unlinked after drop.
3. `test_temp_ca_file_rejects_non_pem` — empty and non-PEM input raise `ImproperConfiguration` without creating a file.
4. `test_resolve_bundled_aws_rds_ca_pem` — returns text containing `BEGIN CERTIFICATE`; skips with an early `return` when `py.import("vertebra._vertebra")` fails.

`oidc::tests`:

5. `test_py_return_to_idp_response_variants` — `"t"`, `("t", 300.0)`, `("t", None)`, and `{"access_token": "t", "expires_in_seconds": 60, "refresh_token": "r"}` produce matching fields.
6. `test_py_return_to_idp_response_rejects_invalid` — `123`, `("t", -1.0)`, and `{}` return errors.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db --lib temp_secret:: --quiet
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-redis --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --lib tls_ca:: --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --lib oidc:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db -p vertebra-mongodb --all-targets --quiet -- -D warnings
```

## Acceptance Criteria

- [ ] `vertebra_db::TempSecretFile` creates `0600` files with `create_new(true)` and zeroizes + unlinks on `Drop` without adding any dependency to `vertebra-db`.
- [ ] `TempCaFile` delegates to `vertebra_db::TempSecretFile`, and the RDS CA resolver loads PEM text from `vertebra._vertebra` at runtime.
- [ ] OIDC responses use the `IdpServerResponse` builder and the callback runs inside `spawn_blocking`.
- [ ] `temp_secret::`, `tls_ca::`, and `oidc::` tests and `cargo clippy` pass.

## Notes & Discoveries

None.

[^db-lib]: `src/rs/vertebra-db/src/lib.rs` — Shared database crate module exports.
[^db-dialer]: `src/rs/vertebra-db/src/dialer.rs` — Bundled AWS RDS root CA PEM accessor.
[^py-db]: `src/rs/vertebra-py/src/db.rs` — `aws_rds_root_ca_pem` Python export.
[^crate-mongodb]: https://crates.io/crates/mongodb/3.10.2
