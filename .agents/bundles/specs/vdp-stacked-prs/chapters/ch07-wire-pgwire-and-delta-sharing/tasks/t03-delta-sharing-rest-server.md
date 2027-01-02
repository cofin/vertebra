---
type: Task
id: "ch07:t03"
chapter_id: ch07-wire-pgwire-and-delta-sharing
title: "Implement Feature-Gated Delta Sharing REST Server"
description: "Add vertebra_wire::delta_sharing behind Cargo feature delta-sharing implementing all Delta Sharing REST endpoints, NDJSON query responses with predicate/limit/version/timestamp hints, ShareTableProvider, JWKS/Bearer/.share auth, and vertebra-storage presigned URLs."
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on:
  - "ch07:t02"
read_set:
  - Cargo.toml
  - crates/vertebra-http/src/jwks.rs
  - crates/vertebra-http/src/tls.rs
  - crates/vertebra-http/src/body.rs
  - crates/vertebra-storage/Cargo.toml
  - crates/vertebra-storage/src/signing.rs
  - crates/vertebra-storage/src/oci.rs
files:
  - crates/vertebra-wire/Cargo.toml
  - crates/vertebra-wire/src/lib.rs
  - crates/vertebra-wire/src/delta_sharing/mod.rs
  - crates/vertebra-wire/src/delta_sharing/protocol.rs
  - crates/vertebra-wire/src/delta_sharing/traits.rs
  - crates/vertebra-wire/src/delta_sharing/auth.rs
  - crates/vertebra-wire/src/delta_sharing/presign.rs
  - crates/vertebra-wire/src/delta_sharing/server.rs
tests:
  - crates/vertebra-wire/tests/delta_sharing_integration.rs
  - crates/vertebra-wire/src/delta_sharing/auth.rs
  - crates/vertebra-wire/src/delta_sharing/presign.rs
estimated_loc: 1150
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: "agent:executor"
claimed_at: "2027-01-02T03:45:00Z"
commit: "3d2bd9b15"
last_verified_at: "2027-01-02T04:50:00Z"
last_verified_commit: "3d2bd9b15"
verification_evidence: "Implemented feature-gated Delta Sharing REST server (all 8 endpoints, fallible progressive NDJSON /query streaming, JWKS/StaticTokens/.share auth, strict control-char path checks, Slowloris timeouts + TokioTimer, and S3 STS/GCS/Azure UDK/OCI static+dynamic/HMAC presigners); verified via 13/13 unsandboxed unit tests and 3/3 unsandboxed delta_sharing_integration tests (incl. loopback HTTPS)."
sources:
  - id: http-jwks
    resource: repo:crates/vertebra-http/src/jwks.rs::JwksVerifier
    title: "Bearer JWT JWKS verifier reused for Delta Sharing auth"
  - id: http-tls
    resource: repo:crates/vertebra-http/src/tls.rs::TlsAcceptor
    title: "TLS acceptor reused for HTTPS Delta Sharing endpoints"
  - id: http-body
    resource: repo:crates/vertebra-http/src/body.rs::FrameReceiver
    title: "Progressive streaming HTTP response body helper"
  - id: storage-cargo
    resource: repo:crates/vertebra-storage/Cargo.toml
    title: "vertebra-storage crate manifest (optional pyo3 from ch01)"
  - id: storage-signing
    resource: repo:crates/vertebra-storage/src/signing.rs::S3SignConfig
    title: "S3 SigV4, GCS V4, Azure SAS, and HmacSigner presigners"
  - id: storage-oci
    resource: repo:crates/vertebra-storage/src/oci.rs::OciParConfig
    title: "OCI PAR signing and dynamic PAR creation (ch06)"
tags:
  - vertebra-wire
  - delta-sharing
  - presigning
  - jwks
  - ndjson
---

# `ch07:t03` — Implement Feature-Gated Delta Sharing REST Server

## Objective & Scope Boundary

Implement `vertebra_wire::delta_sharing` behind Cargo feature `delta-sharing` inside `crates/vertebra-wire`, serving the complete Delta Sharing REST Protocol over Hyper HTTP/1.1 + HTTP/2 with optional TLS via `vertebra-http`.

Wire pluggable async `ShareTableProvider`, `JwksVerifier` / static Bearer / `.share` profile authentication, and `vertebra-storage` presigned URLs (`S3`, `GCS`, `Azure`, `OCI`, and `HmacSigner`, inheriting `ch06` enterprise signing capabilities).

Out of scope: Iceberg/DuckLake metadata catalogs (`ch13`), PyO3 bindings and Python facades (`ch07:t04`), and Arrow Flight (`ch08`).

## Bounded Read Manifest

- `Cargo.toml`
- `crates/vertebra-http/src/{jwks.rs,tls.rs,body.rs}` [^http-jwks][^http-tls][^http-body]
- `crates/vertebra-storage/Cargo.toml` [^storage-cargo], `crates/vertebra-storage/src/{signing.rs,oci.rs}` [^storage-signing][^storage-oci]

## Symbol & Signature Contracts

Reference chapter [`spec.md`](../spec.md) §2.2 for `ShareTableProvider`, `DeltaSharingAuth`, `PresignBackend`, and `DeltaSharingServer`.

- `crates/vertebra-wire/src/delta_sharing/protocol.rs`:
  - `Share { name: String, id: Option<String> }`, `Schema { name: String, share: String }`, `Table { name: String, share: String, schema: String, share_id: Option<String>, id: Option<String> }`.
  - `PageRequest { max_results: Option<u32>, page_token: Option<String> }`, `PageResponse<T> { items: Vec<T>, next_page_token: Option<String> }`.
  - `TableQueryRequest` (`#[serde(rename_all = "camelCase")]`): `predicate_hints: Vec<String>`, `json_predicate_hints: Option<String>`, `limit_hint: Option<u64>`, `version: Option<u64>`, `timestamp: Option<String>`, `starting_version: Option<u64>`, `ending_version: Option<u64>`.
  - `ProtocolAction { min_reader_version: u32 }`, `MetadataAction { id, name, description, format, schema_string, partition_columns, configuration, version, size, num_files }`, `FileAction { url, id, partition_values, size, stats, timestamp, version, expiration_timestamp }`.
  - `TableFileDescriptor { object_path: String, id: String, partition_values: BTreeMap<String, String>, size: u64, stats: Option<String>, version: Option<u64>, timestamp: Option<i64> }` returned by `ShareTableProvider::query_table` before URL presigning.
  - `DeltaSharingError` variants (`BadRequest`, `Unauthenticated`, `Forbidden`, `NotFound`, `PreconditionFailed`, `Internal`) serialized to `{ "errorCode": "...", "message": "..." }` with canonical HTTP status codes.
- `crates/vertebra-wire/src/delta_sharing/auth.rs`:
  - `ShareProfile { share_credentials_version: u32, endpoint: String, bearer_token: String, expiration_time: Option<String> }` with `ShareProfile::from_json(&str)` validating `shareCredentialsVersion == 1`, non-empty `bearerToken`, and RFC 3339 `expirationTime` expiry.
  - `DeltaSharingPrincipal { subject: Option<String>, claims_json: Option<String>, token_id: Option<String> }`.
  - `DeltaSharingAuth::authenticate(&self, headers: &HeaderMap) -> Result<DeltaSharingPrincipal, DeltaSharingError>`: validates `Authorization: Bearer <token>` via `JwksVerifier::verify_headers_for_ingress` (explicitly matching `Ok(Some(verified))` -> decode base64url no-pad `verified.claims_header_value` into UTF-8 JSON for `claims_json`, `Ok(None) => Err(DeltaSharingError::Unauthenticated)` so missing Bearer tokens fail closed, and `Err(_) => Err(DeltaSharingError::Unauthenticated)`), constant-time `subtle::ConstantTimeEq` token list (enforcing optional `expiration_time`), or custom async authenticator.
- `crates/vertebra-wire/src/delta_sharing/presign.rs`:
  - Explicitly define `pub enum OciPresignConfig { Static(OciParConfig), Dynamic(Arc<OciObjectStore>) }` so callers choose either zero-I/O static PAR URL formatting (`build_oci_par_url`) or dynamic object-scoped PAR creation (`OciObjectStore::create_par` from `ch06:t03`).
  - Define `PresignBackend` variants:
    - `S3(S3SignConfig)` (supports `ch06:t01` `session_token`)
    - `Gcs(GcsSignConfig)`
    - `Azure(AzureSasConfig)`
    - `AzureUserDelegation(Arc<AzureUserDelegationCache>)` (uses `ch06:t02` Entra ID UDK cache + `sv=2022-11-02` SAS)
    - `Oci(OciPresignConfig)`
    - `Hmac { signer: HmacSigner, base_url: String }`
  - Expose `async fn presign_get(&self, object_path: &str, expires_in_secs: u64) -> Result<(String, i64), DeltaSharingError>` returning `(presigned_url, expiration_timestamp_ms)`.
- `crates/vertebra-wire/src/delta_sharing/server.rs`:
  - `DeltaSharingConfig { bind: SocketAddr, tls: Option<TlsAcceptor>, path_prefix: String, presign_ttl_secs: u64, max_request_body_bytes: usize, max_connections: usize }`.
  - Route table (all under optional `path_prefix`, default `""`):
    - `GET /shares` (`maxResults`, `pageToken`)
    - `GET /shares/{share}`
    - `GET /shares/{share}/schemas` (`maxResults`, `pageToken`)
    - `GET /shares/{share}/schemas/{schema}/tables` (`maxResults`, `pageToken`)
    - `GET /shares/{share}/all-tables` (`maxResults`, `pageToken`)
    - `GET /shares/{share}/schemas/{schema}/tables/{table}/version` (optional `startingTimestamp` query param; responds `200 OK` with `Delta-Table-Version: <u64>` header)
    - `GET /shares/{share}/schemas/{schema}/tables/{table}/metadata` (responds `200 OK`, `Content-Type: application/x-ndjson; charset=utf-8`, `Delta-Table-Version`, 2 NDJSON lines: `{"protocol":...}\n{"metaData":...}\n`)
    - `POST /shares/{share}/schemas/{schema}/tables/{table}/query` (responds `200 OK`, `Content-Type: application/x-ndjson; charset=utf-8`, `Delta-Table-Version`, progressive NDJSON stream: protocol line, metadata line, and presigned `{"file":...}\n` lines via bounded `FrameReceiver` channel)

## Edge Cases & Error Semantics

- Mutually exclusive time-travel parameters: reject `/query` requests specifying more than one of `version`, `timestamp`, or `startingVersion` with HTTP `400 Bad Request` (`INVALID_PARAMETER_VALUE`).
- Request body ceiling: enforce `max_request_body_bytes` (default `1 MiB`) while collecting `/query` JSON bodies; reject oversized payloads with `413 Payload Too Large` or `400` without unbounded buffering.
- Path segment safety: percent-decode `{share}`, `{schema}`, and `{table}` strictly; reject empty segments, embedded NULs, or path separators (`/` / `\`) with `400`.
- Auth enforcement: reject missing, malformed, unknown, or expired Bearer tokens with `401 Unauthorized` and `WWW-Authenticate: Bearer`; return `403 Forbidden` when `ShareTableProvider` denies principal access; never leak raw tokens, signing keys, or presigned query strings in error logs or messages.
- Presign TTL bounds: validate `presign_ttl_secs` within `1..=604_800` at config construction (`vertebra-storage` contract) and stamp accurate `expirationTimestamp` (UTC epoch milliseconds) on every emitted `FileAction`.
- Empty query results: when a table has zero matching files (or `limitHint == Some(0)`), `/query` still emits valid 2-line NDJSON (`protocol` + `metaData`) and `Delta-Table-Version`.

## Public-Seam Test Blueprint

- Unit tests in `crates/vertebra-wire/src/delta_sharing/auth.rs`:
  - `.share` profile JSON parsing, version mismatch rejection, expired `expirationTime` rejection, static Bearer constant-time check, and `JwksVerifier` RS256/ES256 accept, invalid-token reject, and missing-header `Ok(None) => Err(DeltaSharingError::Unauthenticated)` rejection.
- Unit tests in `crates/vertebra-wire/src/delta_sharing/presign.rs`:
  - Presign URL generation and `expirationTimestamp` stamping for `S3SignConfig` (including `session_token`), `AzureSasConfig`, `GcsSignConfig`, `OciPresignConfig::Static(OciParConfig)`, and `HmacSigner` (verifying HMAC signature round-trip).
  - Local mock HTTP server unit tests for `PresignBackend::AzureUserDelegation(Arc<AzureUserDelegationCache>)` (verifying Entra token + Blob UDK fetch, `sv=2022-11-02` `skoid`/`sktid`/`skt`/`ske`/`sks`/`skv` SAS URL, and `expirationTimestamp`) and `PresignBackend::Oci(OciPresignConfig::Dynamic(Arc<OciObjectStore>))` (verifying Cavage-signed `POST /n/{ns}/b/{bucket}/p/`, returned `/p/...` URL, and `expirationTimestamp`).
- Loopback integration tests in `crates/vertebra-wire/tests/delta_sharing_integration.rs`:
  - Stand up `DeltaSharingServer` backed by an in-memory `ShareTableProvider` and `HmacSigner` presign backend (plus HTTPS `TlsAcceptor` test).
  - Exercise every endpoint (`/shares`, `/shares/{share}`, `/schemas`, `/tables`, `/all-tables`, `/version`, `/metadata`, `/query`), pagination (`maxResults`/`pageToken`), `Delta-Table-Version` header, NDJSON line-by-line parsing, `predicateHints` + `jsonPredicateHints` + `limitHint` + `version` + `timestamp` forwarding, mutually exclusive param rejection (`400`), unauthenticated (`401`) and missing resource (`404`) errors.
  - Verify `cargo check -p vertebra-wire --no-default-features --features delta-sharing` compiles cleanly with zero `pyo3` or `pgwire` crates.

## Verification

```bash
cargo check -p vertebra-wire --no-default-features --features delta-sharing && cargo test -p vertebra-wire --no-default-features --features delta-sharing
```

## Acceptance Criteria

- `crates/vertebra-wire` compiles cleanly under `--no-default-features --features delta-sharing` with zero `libpython` or `pgwire` dependencies.
- All 8 Delta Sharing REST endpoints respond with spec-compliant JSON/NDJSON payloads, `Delta-Table-Version` headers, and pagination.
- `/query` forwards `predicateHints`, `jsonPredicateHints`, `limitHint`, `version`, and `timestamp` to `ShareTableProvider`, enforces mutual exclusion, and streams presigned `FileAction` NDJSON lines.
- `JwksVerifier` (with fail-closed `Ok(None) => Err(DeltaSharingError::Unauthenticated)`), Bearer token, and `.share` profile authentication plus all `PresignBackend` variants (`S3`, `Gcs`, `Azure`, `AzureUserDelegation`, `Oci::{Static, Dynamic}`, `Hmac`, including local mock HTTP tests for Azure UDK and OCI dynamic PAR) pass unit and loopback integration tests.

## Notes & Discoveries

- `vertebra-storage` is compiled with `default-features = false` (enabled by `ch01`) so `delta-sharing` pulls zero `pyo3` linkage even in pure-Rust builds.
- Presigned URLs returned by `HmacSigner` allow fully offline, deterministic end-to-end integration tests without cloud credentials, while S3 STS / Azure UDK / OCI PAR backends reuse `ch06` directly.

[^http-jwks]: `crates/vertebra-http/src/jwks.rs::JwksVerifier` — Bearer JWT JWKS verifier reused for Delta Sharing auth.
[^http-tls]: `crates/vertebra-http/src/tls.rs::TlsAcceptor` — TLS acceptor reused for HTTPS Delta Sharing endpoints.
[^http-body]: `crates/vertebra-http/src/body.rs::FrameReceiver` — Progressive streaming HTTP response body helper.
[^storage-cargo]: `crates/vertebra-storage/Cargo.toml` — `vertebra-storage` crate manifest (optional `pyo3` from `ch01`).
[^storage-signing]: `crates/vertebra-storage/src/signing.rs::S3SignConfig` — S3 SigV4, GCS V4, Azure SAS, and `HmacSigner` presigners.
[^storage-oci]: `crates/vertebra-storage/src/oci.rs::OciParConfig` — OCI PAR signing and dynamic PAR creation (`ch06`).
