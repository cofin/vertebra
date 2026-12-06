---
type: Task
id: "ch02-mongodb:t09"
chapter_id: ch02-mongodb
title: "Implement MongoClientConfig validation and ClientOptions construction"
description: "Create src/rs/vertebra-mongodb/src/config.rs validating client options, redacting URIs, applying DocumentDB defaults, and building mongodb::options::ClientOptions."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t08"
read_set:
  - "src/rs/vertebra-redis/src/py_client.rs:36-86"
files:
  - src/rs/vertebra-mongodb/src/config.rs
  - src/rs/vertebra-mongodb/src/lib.rs
tests:
  - src/rs/vertebra-mongodb/src/config.rs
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
  - id: redis-py-client
    resource: src/rs/vertebra-redis/src/py_client.rs
    title: "Validated engine config from PyO3 arguments"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "REQ-20 and REQ-23 auth, TLS, DocumentDB, and timeout contracts"
  - id: crate-mongodb
    resource: https://crates.io/crates/mongodb/3.10.2
    title: "mongodb::options ClientOptions, TlsOptions, and Credential"
tags:
  - rust
  - mongodb
  - tls
  - auth
---

# t09 — Implement `MongoClientConfig` validation and `ClientOptions` construction

## Objective & Scope Boundary

Implement `MongoClientConfig` in `src/rs/vertebra-mongodb/src/config.rs` and add `pub mod config;` to `lib.rs`. It validates options and builds `mongodb::options::ClientOptions` for SCRAM, X.509, PLAIN, OIDC, optional `MONGODB-AWS`, TLS, and DocumentDB defaults [^root-spec] [^crate-mongodb].

## Bounded Read Manifest

- `src/rs/vertebra-redis/src/py_client.rs:36-86` — Validated engine config built from PyO3 arguments [^redis-py-client].

## Symbol & Signature Contracts

```rust
pub const DEFAULT_SERVER_SELECTION_TIMEOUT_MS: u64 = 5_000;
pub const DEFAULT_CONNECT_TIMEOUT_MS: u64 = 10_000;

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
    pub decode_options: crate::bson_decode::DecodeOptions,
}
```

- `pub fn redact_uri(uri: &str) -> String`
- `pub fn is_documentdb_host(uri: &str) -> bool`
- `impl MongoClientConfig`:
  - `pub fn validate(&self) -> Result<(), MongoError>`
  - `pub async fn build_client_options(&self) -> Result<(ClientOptions, Option<Arc<TempCaFile>>), MongoError>`

## Edge Cases & Error Semantics

- Only `mongodb://` and `mongodb+srv://` are valid; others raise `ImproperConfiguration`.
- `server_selection_timeout_ms == 0`, `connect_timeout_ms == Some(0)`, or `socket_timeout_ms == Some(0)` raise `ImproperConfiguration`.
- Setting both `tls_ca_file` and `tls_ca_pem` raises `ImproperConfiguration`.
- `tls_profile` defaults to `"compatible"`. `"strict"` and unknown values raise `ImproperConfiguration`, because `mongodb` `3.10.2` builds `rustls::ClientConfig` internally with no protocol or key exchange hooks.
- `tls_allow_invalid_hostnames == true` raises `NotSupported`; `TlsOptions::allow_invalid_hostnames` exists only under `openssl-tls`.
- `auth_mechanism = "GSSAPI"` (any case) raises `NotSupported`.
- `"MONGODB-AWS"` sets `AuthMechanism::MongoDbAws` with `aws-auth`, else raises `NotSupported` naming the feature.
- Built-in mechanisms: `SCRAM-SHA-256`, `SCRAM-SHA-1`, `MONGODB-X509`, `PLAIN`, `MONGODB-OIDC` (any case); unknown values raise `ImproperConfiguration`.
- An `oidc_callback` requires mechanism `None` or `MONGODB-OIDC`, and sets `AuthMechanism::MongoDbOidc` with `crate::oidc::build_machine_callback`.
- `tls_ca_pem` goes through `TempCaFile::write_pem` (backed by `vertebra_db::TempSecretFile`); the returned `Arc<TempCaFile>` keeps the file alive until the engine drops.
- `is_documentdb_host` matches hosts ending in `.docdb.amazonaws.com` or `.docdb.amazonaws.com.cn` (any case). Elastic clusters (`.docdb-elastic.amazonaws.com`) do not match; callers pass `tls_ca_file` themselves.
- On DocumentDB hosts, when both `self.retry_writes` and the parsed URI `retryWrites` are unset, `retry_writes` becomes `Some(false)`.
- Explicit fields override values from `ClientOptions::parse(&self.uri).await`.
- `redact_uri` masks only the password in `user:password@host`.

## Public-Seam Test Blueprint

Inline `#[cfg(test)] mod tests` in `config.rs`:

1. `test_validate_schemes_and_timeouts` — accept both schemes; reject `http://`, `postgres://`, and zero timeouts.
2. `test_auth_mechanism_routing_and_rejections` — `GSSAPI` and `MONGODB-AWS` (without `aws-auth`) raise `NotSupported`; unknown mechanisms raise `ImproperConfiguration`.
3. `test_tls_profile_strict_and_invalid_hostnames_rejected` — `tls_profile="strict"` and `"bogus"` raise `ImproperConfiguration`; `tls_allow_invalid_hostnames=true` raises `NotSupported`.
4. `test_redact_uri_masks_password_only` — embedded credentials, user without password, SRV, and plain URIs.
5. `test_documentdb_host_detection` — standard and China suffixes match; `.docdb-elastic.amazonaws.com`, `cluster.mongodb.net`, and `localhost` do not.
6. `test_documentdb_defaults_retry_writes_false_unless_explicit` — DocumentDB URI yields `retry_writes == Some(false)`; `retryWrites=true` in the URI or `retry_writes = Some(true)` stays `true`; non-DocumentDB hosts stay `None`.
7. `test_build_client_options_applies_overrides_and_defaults` — `retry_writes = Some(false)`, `load_balanced = Some(true)`, and the `5000` ms selection timeout reach `ClientOptions`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --lib config:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --all-targets --quiet -- -D warnings
```

## Acceptance Criteria

- [ ] Default `server_selection_timeout_ms` is `5000`.
- [ ] `tls_profile="strict"` raises `ImproperConfiguration`; `GSSAPI`, invalid hostnames, and uncompiled `MONGODB-AWS` raise `NotSupported`.
- [ ] DocumentDB hosts default to `retry_writes=false` unless set explicitly; Elastic hosts get no automatic defaults.
- [ ] `config::` tests and `cargo clippy` pass.

## Notes & Discoveries

Use `Tls::Enabled(TlsOptions::builder().ca_file_path(...).build())` when `tls == Some(true)` or any CA or cert key file is set.

[^redis-py-client]: `src/rs/vertebra-redis/src/py_client.rs` — Validated engine config pattern.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-20 and REQ-23 requirements.
[^crate-mongodb]: https://crates.io/crates/mongodb/3.10.2
