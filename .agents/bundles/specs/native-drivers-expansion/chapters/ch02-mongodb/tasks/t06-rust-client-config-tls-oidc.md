---
type: Task
id: "ch02-mongodb:t06"
chapter_id: ch02-mongodb
title: "Implement MongoClientConfig, TempCaFile, AWS RDS CA loading, and OIDC callback bridge"
description: "Create src/rs/vertebra-mongodb/src/config.rs parsing client options, writing 0600 temp CA files with drop cleanup, and bridging Python OIDC callbacks."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t05"
read_set:
  - "src/rs/vertebra-db/src/dialer.rs:19-37"
  - "src/rs/vertebra-redis/src/py_client.rs:36-86"
files:
  - src/rs/vertebra-mongodb/src/config.rs
  - src/rs/vertebra-mongodb/src/lib.rs
tests:
  - src/rs/vertebra-mongodb/src/config.rs
estimated_loc: 240
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T19:41:06Z"
sources:
  - id: db-dialer
    resource: src/rs/vertebra-db/src/dialer.rs
    title: "Bundled AWS RDS Global Root CA PEM helper"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "REQ-20 and REQ-23 auth, TLS, DocumentDB, and timeout contracts"
  - id: crate-mongodb
    resource: https://crates.io/crates/mongodb/3.10.2
    title: "mongodb::options ClientOptions, TlsOptions, Credential, and oidc::Callback"
tags:
  - rust
  - mongodb
  - tls
  - auth
  - oidc
---

# t06 — Implement `MongoClientConfig`, `TempCaFile`, AWS RDS CA loading, and OIDC callback bridge

## Objective & Scope Boundary

Implement `MongoClientConfig`, `TempCaFile`, URI redaction, AWS RDS CA resolution, and `mongodb::options::ClientOptions` construction in `src/rs/vertebra-mongodb/src/config.rs`, exporting `pub mod config;` from `lib.rs`. Support SCRAM, X.509, PLAIN, caller-supplied OIDC callbacks, optional `MONGODB-AWS` behind `aws-auth`, bundled AWS RDS CA roots for Amazon DocumentDB TLS, `retry_writes=false`, `load_balanced=true`, and a 5000 ms default server selection timeout [^root-spec] [^crate-mongodb].

## Bounded Read Manifest

- `src/rs/vertebra-db/src/dialer.rs:19-37` — Bundled AWS RDS CA PEM string exported by `vertebra._vertebra.aws_rds_root_ca_pem()`.
- `src/rs/vertebra-redis/src/py_client.rs:36-86` — Pattern for constructing validated Rust engine config from PyO3 arguments.

## Symbol & Signature Contracts

Define in `src/rs/vertebra-mongodb/src/config.rs`:

```rust
pub const DEFAULT_SERVER_SELECTION_TIMEOUT_MS: u64 = 5_000;
pub const DEFAULT_CONNECT_TIMEOUT_MS: u64 = 10_000;

pub struct TempCaFile {
    path: std::path::PathBuf,
}

impl TempCaFile {
    pub fn write_pem(pem: &str) -> Result<Self, MongoError>;
    pub fn path(&self) -> &std::path::Path;
}
impl Drop for TempCaFile { /* best-effort std::fs::remove_file(&self.path) */ }

pub struct MongoClientConfig {
    pub uri: String,
    pub default_database: Option<String>,
    pub app_name: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub auth_source: Option<String>,
    pub auth_mechanism: Option<String>,
    pub oidc_callback: Option<std::sync::Arc<Py<PyAny>>>,
    pub server_selection_timeout_ms: u64,
    pub connect_timeout_ms: Option<u64>,
    pub socket_timeout_ms: Option<u64>,
    pub max_pool_size: Option<u32>,
    pub min_pool_size: Option<u32>,
    pub max_idle_time_ms: Option<u64>,
    pub retry_writes: Option<bool>,
    pub retry_reads: Option<bool>,
    pub direct_connection: Option<bool>,
    pub load_balanced: Option<bool>,
    pub tls: Option<bool>,
    pub tls_profile: String,
    pub tls_ca_file: Option<String>,
    pub tls_ca_pem: Option<String>,
    pub tls_cert_key_file: Option<String>,
    pub tls_allow_invalid_certificates: bool,
    pub tls_allow_invalid_hostnames: bool,
    pub use_aws_rds_ca: bool,
    pub decode_options: crate::bson_codec::DecodeOptions,
}
```

Required public functions:

- `pub fn redact_uri(uri: &str) -> String`
- `pub fn is_documentdb_host(uri: &str) -> bool`
- `pub fn resolve_bundled_aws_rds_ca_pem(py: Python<'_>) -> Result<String, MongoError>` (imports `vertebra._vertebra.aws_rds_root_ca_pem` at runtime so `vertebra-mongodb` never pulls `vertebra-db/dialer` or `ring`) [^db-dialer].
- `impl MongoClientConfig`:
  - `pub fn validate(&self) -> Result<(), MongoError>`
  - `pub async fn build_client_options(&self) -> Result<(mongodb::options::ClientOptions, Option<std::sync::Arc<TempCaFile>>), MongoError>`

## Edge Cases & Error Semantics

- Accept only `mongodb://` and `mongodb+srv://` URI schemes; any other scheme returns `MongoError::ImproperConfiguration`.
- Reject `server_selection_timeout_ms == 0`, `connect_timeout_ms == Some(0)`, or `socket_timeout_ms == Some(0)` with `ImproperConfiguration`.
- Reject specifying both `tls_ca_file` and `tls_ca_pem` with `ImproperConfiguration`.
- Validate `tls_profile` (default `"compatible"`): reject unknown values or `"strict"` with `ImproperConfiguration`, because `mongodb` `3.10.2` builds `rustls::ClientConfig` internally in `tls_rustls.rs` without protocol version or key exchange group hooks (matching `vertebra-mysql` and `vertebra-oracle`).
- Reject `tls_allow_invalid_hostnames == true` with `MongoError::NotSupported`, because `TlsOptions::allow_invalid_hostnames` is compiled only under `#[cfg(feature = "openssl-tls")]` in `mongodb` `3.10.2` (`rustls-tls-aws-lc` always enforces hostname verification unless `allow_invalid_certificates` is enabled).
- Reject `auth_mechanism = "GSSAPI"` (case-insensitive) with `MongoError::NotSupported` explaining that system Kerberos is excluded from default wheels.
- For `auth_mechanism = "MONGODB-AWS"`: when compiled with `feature = "aws-auth"`, set `AuthMechanism::MongoDbAws`; otherwise return `MongoError::NotSupported` noting the optional `aws-auth` Cargo feature.
- Supported built-in `auth_mechanism` strings: `"SCRAM-SHA-256"`, `"SCRAM-SHA-1"`, `"MONGODB-X509"`, `"PLAIN"`, `"MONGODB-OIDC"` (case-insensitive); unknown values return `ImproperConfiguration`.
- When `oidc_callback` is set, require mechanism `None` or `"MONGODB-OIDC"`, setting `AuthMechanism::MongoDbOidc` and `oidc::Callback::machine(...)` (`CallbackContext { version: u32, timeout: Option<Instant>, refresh_token: Option<String>, idp_info }` -> `IdpServerResponse { access_token: String, expires: Option<Instant>, refresh_token: Option<String> }`) [^crate-mongodb].
- Inside the OIDC callback closure, execute `tokio::task::spawn_blocking` and attach to Python via `Python::attach` so Tokio worker threads never block waiting for the GIL.
- Python OIDC callback accepts a single `context: dict[str, Any]` (`{"version": 1, "timeout_ms": int | None, "idp_info": dict | None}`) and returns either:
  - `str` (`access_token`),
  - `tuple[str, float | None]` (`access_token`, optional `expires_in_seconds`), or
  - `dict[str, Any]` (`access_token`, optional `expires_in_seconds`, optional `refresh_token`).
- Map `TempCaFile::write_pem` to a unique filename in `std::env::temp_dir()` using `OpenOptions::new().write(true).create_new(true)` and Unix mode `0o600` via `std::os::unix::fs::OpenOptionsExt`.
- Reject empty or whitespace-only `tls_ca_pem` containing no `BEGIN CERTIFICATE` header with `ImproperConfiguration`.
- `is_documentdb_host` matches hostnames ending in `.docdb.amazonaws.com`, `.docdb.amazonaws.com.cn`, or `.docdb-elastic.amazonaws.com` (case-insensitive).
- `redact_uri` masks only the password portion of `user:password@host` while preserving scheme, username, host, path, and query parameters.
- Applying explicit fields (`retry_writes`, `retry_reads`, `direct_connection`, `load_balanced`, `app_name`, pool bounds, timeouts, TLS options) overrides values parsed from `ClientOptions::parse(&self.uri).await`.

## Public-Seam Test Blueprint

Inline `#[cfg(test)] mod tests` in `src/rs/vertebra-mongodb/src/config.rs`:

1. `test_validate_schemes_and_timeouts` — accept `mongodb://` and `mongodb+srv://`; reject `http://`, `postgres://`, and zero timeouts.
2. `test_auth_mechanism_routing_and_rejections` — verify `GSSAPI` returns `NotSupported`, `MONGODB-AWS` returns `NotSupported` without `aws-auth`, and unknown mechanism returns `ImproperConfiguration`.
3. `test_temp_ca_file_permissions_and_drop_cleanup` — write PEM block, assert mode `0o600` on Unix, assert content matches, drop guard, and verify file is unlinked.
4. `test_redact_uri_masks_password_only` — test embedded credentials, credentials without password, SRV URIs, and plain URIs.
5. `test_documentdb_host_detection` — verify standard, China, and Elastic DocumentDB host suffixes return `true`, while `cluster.mongodb.net` and `localhost` return `false`.
6. `test_build_client_options_applies_retry_writes_false_and_defaults` — parse `mongodb://127.0.0.1:27017/app`, apply `retry_writes = Some(false)`, `load_balanced = Some(true)`, and verify resulting `ClientOptions` fields and `5000` ms `server_selection_timeout`.
7. `test_oidc_callback_response_parsing` — test Python callables returning `str`, `(token, 300.0)`, `{"access_token": "t", "expires_in_seconds": 60}`, and an invalid return type producing an auth error.

## Verification

```bash
# Run config, TLS temp-file, and OIDC callback unit tests
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb config::tests --quiet

# Check clippy with warnings denied
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --all-targets -- -D warnings
```

## Acceptance Criteria

- [ ] Default `server_selection_timeout_ms` is `5000`.
- [ ] `TempCaFile` writes mode `0600` files on Unix and unlinks on `Drop`.
- [ ] `GSSAPI` and uncompiled `MONGODB-AWS` fail cleanly with `NotSupportedError`.
- [ ] OIDC callbacks run via `spawn_blocking` and accept `str`, tuple, or dict responses.
- [ ] All `config::tests` pass and `cargo clippy` exits `0`.

## Notes & Discoveries

Use `mongodb::options::Tls::Enabled(TlsOptions::builder().ca_file_path(...).build())` whenever `tls == Some(true)` or a CA file/PEM or cert key file is supplied.

[^db-dialer]: `src/rs/vertebra-db/src/dialer.rs` — Bundled AWS RDS root CA PEM accessor.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-20 and REQ-23 requirements.
[^crate-mongodb]: https://crates.io/crates/mongodb/3.10.2
