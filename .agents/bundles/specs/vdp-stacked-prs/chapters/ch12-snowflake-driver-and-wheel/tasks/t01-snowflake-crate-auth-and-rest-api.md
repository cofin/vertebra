---
type: Task
id: "ch12:t01"
chapter_id: ch12-snowflake-driver-and-wheel
title: "Scaffold vertebra-snowflake crate, auth, and SQL REST API v2"
description: "Create crates/vertebra-snowflake modeled on vertebra-databricks with optional pyo3, pure-Rust key-pair JWT, OAuth2/external-token/workload-identity, password/MFA login, SQL REST API v2 async submit/poll/cancel, and session context."
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: []
read_set:
  - .agents/bundles/specs/vdp-stacked-prs/chapters/ch12-snowflake-driver-and-wheel/spec.md
  - Cargo.toml
  - crates/vertebra-databricks/Cargo.toml
  - crates/vertebra-databricks/build.rs
  - crates/vertebra-databricks/pyproject.toml
  - crates/vertebra-databricks/src/lib.rs
  - crates/vertebra-databricks/src/token.rs
  - crates/vertebra-databricks/src/rest_client.rs
  - crates/vertebra-db/src/connection.rs
  - crates/vertebra-core/src/broker/mod.rs
files:
  - Cargo.toml
  - crates/vertebra-core/src/broker/mod.rs
  - crates/vertebra-snowflake/Cargo.toml
  - crates/vertebra-snowflake/build.rs
  - crates/vertebra-snowflake/pyproject.toml
  - crates/vertebra-snowflake/README.md
  - crates/vertebra-snowflake/src/lib.rs
  - crates/vertebra-snowflake/src/config.rs
  - crates/vertebra-snowflake/src/errors.rs
  - crates/vertebra-snowflake/src/auth.rs
  - crates/vertebra-snowflake/src/token.rs
  - crates/vertebra-snowflake/src/rest_models.rs
  - crates/vertebra-snowflake/src/rest_client.rs
  - crates/vertebra-snowflake/src/codec.rs
tests:
  - crates/vertebra-core/src/broker/mod.rs
  - crates/vertebra-snowflake/src/auth.rs
  - crates/vertebra-snowflake/src/rest_client.rs
  - crates/vertebra-snowflake/src/codec.rs
estimated_loc: 1150
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: "agent:executor"
claimed_at: "2027-01-02T04:55:00Z"
commit: "6f2a8d320"
last_verified_commit: "6f2a8d320"
last_verified_at: "2027-01-02T05:14:00Z"
verification_evidence: "cargo check --no-default-features, cargo clippy -D warnings, 22/22 unit + 9/9 integration tests, broker tag tests, 2/2 XHigh APPROVE"
sources:
  - id: root-cargo
    resource: repo:Cargo.toml
    title: "Workspace members, jsonwebtoken, aws-lc-rs, flate2, zstd, and reqwest pins"
  - id: dbx-cargo
    resource: repo:crates/vertebra-databricks/Cargo.toml
    title: "Databricks companion crate dependency and target layout"
  - id: dbx-pyproject
    resource: repo:crates/vertebra-databricks/pyproject.toml
    title: "Companion maturin pyproject.toml layout and PEP 639 metadata"
  - id: dbx-token
    resource: repo:crates/vertebra-databricks/src/token.rs::TokenSource
    title: "TTL-cached bearer token source with callback refresh and secret redaction"
  - id: dbx-rest
    resource: repo:crates/vertebra-databricks/src/rest_client.rs::RestStatementClient
    title: "REST v2 submit, poll, cancel, TLS policy, and 401 refresh pattern"
  - id: db-connection
    resource: repo:crates/vertebra-db/src/connection.rs::CancelHandle
    title: "Shared CancelHandle and TransportError contracts"
  - id: core-broker
    resource: repo:crates/vertebra-core/src/broker/mod.rs::DIALECT_TAG_SYBASE
    title: "Rust shared-memory broker dialect tag registry"
tags:
  - snowflake
  - rust
  - auth
  - jwt
  - rest-api
---

# `ch12:t01` — Scaffold `vertebra-snowflake` Crate, Auth, and SQL REST API v2

## Objective & Scope Boundary

Scaffold `crates/vertebra-snowflake/` modeled directly on `crates/vertebra-databricks/` (automatically picked up by workspace glob `members = ["crates/*"]` in `Cargo.toml`) [^root-cargo] [^dbx-cargo]. Implement pure-Rust Snowflake authentication (key-pair JWT, OAuth2 / external-token / workload-identity bearer tokens, password/MFA login), SQL REST API v2 async statement submission, polling, cancellation, and session context (`warehouse`, `role`, `database`, `schema`).

Leave `PresignedDownloader`, Arrow IPC chunk decompression/`ArrowStreamSource`/`ShmArrowStreamWriter`, PyO3 client/cursor classes, and end-to-end mock HTTP/Arrow integration tests to `ch12:t02`.

## Bounded Read Manifest

- `Cargo.toml` — workspace `jsonwebtoken` (`aws_lc_rs`), `aws-lc-rs`, `base64`, `sha2`, `flate2`, `zstd`, `reqwest`, `arrow-*`, and `pyo3` dependencies [^root-cargo].
- `crates/vertebra-databricks/{Cargo.toml,build.rs,pyproject.toml,src/lib.rs}` — companion crate structure and PEP 639 manifest [^dbx-cargo] [^dbx-pyproject].
- `crates/vertebra-databricks/src/token.rs` — `TokenSource` caching, validation, and secret redaction [^dbx-token].
- `crates/vertebra-databricks/src/rest_client.rs` — `RestStatementClient` HTTP client, `WorkspaceTls`, retry/401 refresh, polling, and cancel hooks [^dbx-rest].
- `crates/vertebra-db/src/connection.rs` — `CancelHandle` and `TransportError` (lifted to `crates/vertebra-db/src/cancel.rs` in `ch02`) [^db-connection].
- `crates/vertebra-core/src/broker/mod.rs` — `DIALECT_TAG_*` constants and unit tests [^core-broker].

## Symbol & Signature Contracts

Refer to chapter [spec.md](../spec.md) for high-level invariants. Implement these crate interfaces:

- **Crate & Manifest (`Cargo.toml`, `build.rs`, `pyproject.toml`, `README.md`)**:
  - `Cargo.toml`: `name = "vertebra-snowflake"`, `[lib] name = "_snowflake"`, `crate-type = ["cdylib", "rlib"]`.
  - Features: `default = ["pyo3"]`, `pyo3 = ["dep:pyo3", "vertebra-db/pyo3"]`, `extension-module = ["pyo3", "pyo3/extension-module"]`.
  - Dependencies: workspace `arrow-array`, `arrow-ipc`, `arrow-schema`, `aws-lc-rs`, `base64`, `bytes`, `chrono`, `flate2`, `futures-util`, `jsonwebtoken`, `pkcs8 = { version = "0.10", features = ["encryption", "pem", "pkcs5"] }` (declared in root `Cargo.toml` `[workspace.dependencies]`, or verified workspace equivalent, for passphrase-encrypted PKCS#8 PEM keys), `reqwest`, `serde`, `serde_json`, `sha2`, `thiserror`, `tokio`, `url`, `zstd`, optional `pyo3`, `vertebra-core` (`features = ["runtime", "tls-client"]`), and `vertebra-db` (`features = ["arrow-ffi", "arrow-shm", "rustls-provider", "transport"]`).
  - `build.rs`: mandate `std::env::var_os("CARGO_FEATURE_PYO3").is_some()` and `std::env::var_os("CARGO_CFG_UNIX").is_some()` guards around `pyo3_build_config` and Unix rpath emission so `--no-default-features` links zero `libpython` symbols across native and cross-compiled targets.
  - `crates/vertebra-core/src/broker/mod.rs`[^core-broker]: add `pub const DIALECT_TAG_SNOWFLAKE: u16 = 17;` alongside existing `DIALECT_TAG_*` constants and assert `DIALECT_TAG_SNOWFLAKE == 17` in broker unit tests.
  - `pyproject.toml`: PEP 639 metadata (`name = "vertebra-snowflake"`, `dependencies = ["vertebra-core==<workspace-version>"]`, `module-name = "vertebra.db.adapters.snowflake._native"`, `python-packages = []`, includes `vertebra/db/adapters/snowflake/_native.pyi`, excludes sibling adapters) [^dbx-pyproject].
- **Configuration & Session Context (`config.rs`)**:
  - `SnowflakeSessionContext`: `warehouse: Option<String>`, `role: Option<String>`, `database: Option<String>`, `schema: Option<String>`, `session_parameters: BTreeMap<String, String>`.
  - `SnowflakeClientConfig`: `account: String`, `base_url: Url` (derived from `https://<account>.snowflakecomputing.com` or explicit loopback/endpoint override), `user: Option<String>`, `session: SnowflakeSessionContext`, `auth: SnowflakeAuthConfig`, `wait_timeout_secs: u64`, `query_timeout: Option<Duration>`, `ca_pem: Option<Vec<u8>>`, `tls_profile: TlsProfile`, `user_agent: String`, `max_decompressed_chunk_bytes: usize`, `prefetch_concurrency: usize`.
  - Implement custom `Debug` redacting private keys, passphrases, passwords, passcodes, and bearer tokens as `[REDACTED]`.
- **Authentication (`auth.rs`, `token.rs`)**:
  - `KeyPairJwtSigner`: parses PKCS#8 RSA private key PEM (supporting unencrypted PKCS#8 and PBES2 passphrase-decrypted PKCS#8 via `pkcs8` `encryption`/`pem`/`pkcs5`), derives SPKI DER public key via `aws-lc-rs`, computes `SHA256:<standard-base64>` fingerprint, builds `qualified_user = format!("{}.{}", normalize_account(account), user.to_ascii_uppercase())`, signs RS256 JWT (`iss = "{qualified_user}.SHA256:{fp}"`, `sub = qualified_user`, `iat`, `exp = iat + 3540`) with workspace `jsonwebtoken`, and caches generated JWTs until 60s before `exp`.
  - `SnowflakeTokenType`: `KeyPairJwt`, `OAuth`, `ProgrammaticAccessToken`, `SnowflakeSession`.
  - `SnowflakeTokenSource`: supports `KeyPairJwt(Arc<KeyPairJwtSigner>)`, `StaticBearer { token, token_type }`, `CallbackBearer` (gated `#[cfg(feature = "pyo3")]` with TTL cache matching `databricks::token::TokenSource` [^dbx-token]), `CustomBearer` (pure-Rust `Arc<dyn Fn(bool) -> Result<String, SnowflakeError> + Send + Sync>` for workload identity), and `PasswordMfa(Arc<PasswordSessionAuthenticator>)` (`/session/v1/login-request` + `/session/token-request` renewal + logout).
- **SQL REST API v2 Client (`rest_models.rs`, `rest_client.rs`, `codec.rs`)**:
  - `SnowflakeStatementRequest`: `statement`, `timeout`, `database`, `schema`, `warehouse`, `role`, `bindings: Option<BTreeMap<String, SnowflakeBinding>>` (`FIXED`, `REAL`, `TEXT`, `BOOLEAN`, `BINARY`, `DATE`, `TIME`, `TIMESTAMP_NTZ`, `TIMESTAMP_LTZ`, `TIMESTAMP_TZ`), `parameters`, `nullable: true`.
  - `SnowflakeStatementResponse`: `code`, `sql_state`, `message`, `statement_handle`, `statement_status_url`, `result_set_meta_data` (`num_rows`, `format`, `partition_info`, `row_type`), `data` (inline JSON rows or Arrow base64 payload), `stats`.
  - `SnowflakeRestClient`:
    - `submit_statement(&self, sql: &str, bindings: Option<...>, context_override: Option<&SnowflakeSessionContext>, cancel_slot: Option<&Arc<Mutex<Option<String>>>>) -> Result<SnowflakeExecutionOutcome, SnowflakeError>`: sends `POST /api/v2/statements?async=true` (setting `Accept: application/json`), polls `GET /api/v2/statements/{handle}` on HTTP `202` with exponential backoff (`100ms`..`2000ms`), respects `query_timeout`, and propagates `SnowflakeCancelHandle` (`CancelHandle` trait calling `POST /api/v2/statements/{handle}/cancel`) [^dbx-rest] [^db-connection].
    - `fetch_partition(&self, statement_handle: &str, partition_index: usize) -> Result<SnowflakeStatementResponse, SnowflakeError>`: fetches `GET /api/v2/statements/{handle}?partition={partition_index}` (handling both inline payloads and external chunk URLs for `ch12:t02`).
    - `cancel_statement(&self, statement_handle: &str) -> Result<(), SnowflakeError>`: sends `POST /api/v2/statements/{handle}/cancel`.
    - Updates active `SnowflakeSessionContext` when Snowflake returns updated `database`/`schema`/`warehouse`/`role` metadata.
- **Errors (`errors.rs`)**:
  - `SnowflakeError` (`Config`, `Auth`, `InvalidArgument`, `Http`, `Api { status, code, sqlstate, message, statement_handle }`, `Cancelled`, `Codec`, `Closed`) with `sanitize_secret_text` stripping `Bearer ...`, `Snowflake Token="..."`, and PEM blocks.
  - `#[cfg(feature = "pyo3")]` mapping onto canonical `vertebra._vertebra` exceptions (`OperationalError`, `ProgrammingError`, `IntegrityError`, `DataError`, `SerializationFailure`, `QueryCancelledError`, `InterfaceError`).

## Edge Cases & Error Semantics

- **Account locator normalization**: Strip `.snowflakecomputing.com` suffix and region qualifiers cleanly when building JWT `iss`/`sub` (Snowflake requires uppercase account locator before first `.` for legacy locator or hyphen-preserved org-account identifier without host suffix); reject blank accounts or CR/LF-tainted identifiers.
- **Encrypted private key errors**: Missing or wrong passphrase on an encrypted PKCS#8 PEM fails fast with `SnowflakeError::Auth` without printing key material.
- **401 / 390112 token refresh**: On HTTP `401` (OAuth/JWT) or Snowflake code `390112` (expired session token), perform at most one `force_refresh = true` retry before returning `SnowflakeError::Auth`.
- **Redirect refusal**: `api_http` disables redirects (`reqwest::redirect::Policy::none()`) so `Authorization` headers never follow 3xx redirects to foreign hosts.
- **Strict TLS validation**: `tls_profile="strict"` rejects `http://` base URLs and restricts the workspace `reqwest::Client` to TLS 1.3 via `vertebra_core::tls::TlsProfile::Strict`.
- **Cancel-before-handle race**: If cancellation fires while `POST /api/v2/statements` is returning a handle, store the handle and immediately dispatch `/cancel` before returning `SnowflakeError::Cancelled`.

## Public-Seam Test Blueprint

Add focused unit tests inside `crates/vertebra-snowflake/src/`:
1. `auth.rs`: generate ephemeral RSA key pair (`aws-lc-rs`), verify `KeyPairJwtSigner` computes exact `SHA256:<base64>` SPKI fingerprint, produces a valid RS256 JWT verifiable against the public key with expected `iss`/`sub`/`iat`/`exp`, caches across repeated calls, and rotates on `force_refresh`.
2. `auth.rs`: verify `PasswordSessionAuthenticator` login payload, MFA `passcode`, session renewal on `390112`, and `Debug` secret redaction across all auth variants.
3. `codec.rs`: verify typed Snowflake SQL REST API v2 binding serialization (`FIXED`, `REAL`, `TEXT`, `BOOLEAN`, `BINARY`, `DATE`, `TIME`, `TIMESTAMP_NTZ`, `TIMESTAMP_TZ`, `NULL`) and positional `?` -> `:1` rewriting (skipping string literals, quoted identifiers, and comments).
4. `rest_client.rs`: spin up a local `hyper` mock server verifying `POST /api/v2/statements?async=true` -> `202` poll -> `200` completion, `401` single-retry token refresh, session context headers/body propagation, and `cancel_statement` dispatch.

## Verification

```bash
cargo fmt --all -- --check && cargo clippy -p vertebra-snowflake -p vertebra-core --all-targets -- -D warnings && cargo check -p vertebra-snowflake --no-default-features && cargo test -p vertebra-snowflake --lib && cargo test -p vertebra-core broker
```

## Acceptance Criteria

- `crates/vertebra-snowflake` compiles cleanly with both default features (`pyo3`) and `--no-default-features` (zero `libpython` symbols) using `CARGO_FEATURE_PYO3` + `CARGO_CFG_UNIX` guards in `build.rs`.
- `Cargo.toml` wires `pkcs8 = { version = "0.10", features = ["encryption", "pem", "pkcs5"] }` (or verified workspace equivalent) for passphrase-encrypted PKCS#8 PEM keys, and `crates/vertebra-core/src/broker/mod.rs` defines `pub const DIALECT_TAG_SNOWFLAKE: u16 = 17;`.
- Key-pair JWT (unencrypted and passphrase-encrypted PKCS#8 PEM), OAuth/external-token, and password/MFA auth paths, SQL REST API v2 async submit/poll/cancel, session context propagation, and secret redaction all pass unit tests.
- Runtime thread-name label is `"snowflake"` (`vtb-snowflake`, 13 bytes <= 15 bytes).

## Notes & Discoveries

- `Cargo.toml` workspace uses `members = ["crates/*"]`, so placing `crates/vertebra-snowflake/Cargo.toml` registers the crate automatically in the Cargo workspace.

[^root-cargo]: `Cargo.toml` — Workspace members, jsonwebtoken, aws-lc-rs, flate2, zstd, and reqwest pins.
[^dbx-cargo]: `crates/vertebra-databricks/Cargo.toml` — Databricks companion crate dependency and target layout.
[^dbx-pyproject]: `crates/vertebra-databricks/pyproject.toml` — Companion maturin pyproject.toml layout and PEP 639 metadata.
[^dbx-token]: `crates/vertebra-databricks/src/token.rs::TokenSource` — TTL-cached bearer token source with callback refresh and secret redaction.
[^dbx-rest]: `crates/vertebra-databricks/src/rest_client.rs::RestStatementClient` — REST v2 submit, poll, cancel, TLS policy, and 401 refresh pattern.
[^db-connection]: `crates/vertebra-db/src/connection.rs::CancelHandle` — Shared CancelHandle and TransportError contracts.
[^core-broker]: `crates/vertebra-core/src/broker/mod.rs::DIALECT_TAG_SYBASE` — Rust shared-memory broker dialect tag registry.
