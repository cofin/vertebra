---
type: Task
id: "ch06:t02"
chapter_id: ch06-storage-enterprise-signing
title: "Add Azure Entra ID User Delegation Key cache and User Delegation SAS"
description: "Implement pure-Rust Azure Entra ID User Delegation Key fetch (POST /?restype=service&comp=userdelegationkey), expiry-aware caching, sv=2022-11-02 User Delegation SAS signing and verification, and Python AzureConfig/SigningConfig/ObjectStoreSigner wiring."
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on:
  - "ch06:t01"
read_set:
  - crates/vertebra-storage/src/signing.rs
  - crates/vertebra-storage/src/store/engine.rs
  - crates/vertebra-storage/src/store/config.rs
  - crates/vertebra-storage/src/lib.rs
  - crates/vertebra-storage/tests/it/signing.rs
  - python/vertebra/storage/config.py
  - python/vertebra/storage/signing.py
  - python/vertebra/storage/_common.py
  - python/vertebra/storage/_native.pyi
  - tests/unit/storage/test_signing.py
files:
  - crates/vertebra-storage/src/signing.rs
  - crates/vertebra-storage/src/store/engine.rs
  - crates/vertebra-storage/src/store/config.rs
  - crates/vertebra-storage/src/lib.rs
  - python/vertebra/storage/config.py
  - python/vertebra/storage/signing.py
  - python/vertebra/storage/_common.py
  - python/vertebra/storage/_native.pyi
tests:
  - crates/vertebra-storage/tests/it/signing.rs
  - tests/unit/storage/test_signing.py
estimated_loc: 560
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: null
claimed_at: null
commit: "d979a1354"
sources:
  - id: ch06-spec
    resource: repo:.agents/bundles/specs/vdp-stacked-prs/chapters/ch06-storage-enterprise-signing/spec.md
    title: "Chapter 06 specification"
  - id: storage-signing
    resource: repo:crates/vertebra-storage/src/signing.rs::AzureSasConfig
    title: "Existing Azure Shared Key SAS signer and verifier"
  - id: storage-engine
    resource: repo:crates/vertebra-storage/src/store/engine.rs::ObjectStoreEngine
    title: "Azure backend construction and Entra ID validation in ObjectStoreEngine"
  - id: storage-config
    resource: repo:crates/vertebra-storage/src/store/config.rs
    title: "BackendConfig::Azure and HTTP client timeout/TLS helpers"
  - id: storage-lib
    resource: repo:crates/vertebra-storage/src/lib.rs
    title: "PyO3 SyncObjectStore, AsyncObjectStore, and Azure signing exports"
  - id: py-config
    resource: repo:python/vertebra/storage/config.py::AzureConfig
    title: "Python AzureConfig struct and option serialization"
  - id: py-signing
    resource: repo:python/vertebra/storage/signing.py::ObjectStoreSigner
    title: "Python SigningConfig, derive_signing_from_config, and ObjectStoreSigner"
  - id: py-common
    resource: repo:python/vertebra/storage/_common.py::_SIGNING_BACKFILL_RULES
    title: "Azure signing backfill rules on BaseObjectStore"
tags:
  - storage
  - azure-sas
  - entra-id
  - signing
  - rust
  - python
---

# Add Azure Entra ID User Delegation Key Cache and User Delegation SAS

## Objective & Scope Boundary

Implement pure-Rust Azure Entra ID User Delegation Key acquisition, expiry-aware caching, and `sv=2022-11-02` Blob User Delegation SAS signing and verification in `crates/vertebra-storage`, and wire it cleanly through `ObjectStoreEngine` and Python `AzureConfig` / `SigningConfig` / `ObjectStoreSigner` per [`spec.md`](../spec.md) (`R08.2`) [^ch06-spec]. Do not alter OCI PAR handling (`ch06:t03`) or add external XML crate dependencies.

## Bounded Read Manifest

- `crates/vertebra-storage/src/signing.rs` — `AzureSasConfig`, `verify_azure_sas_url`, pooled `reqwest` client helpers [^storage-signing].
- `crates/vertebra-storage/src/store/engine.rs` — `ObjectStoreEngine` struct and `BackendConfig::Azure` / `from_url_with_cache` `"az"` arms [^storage-engine].
- `crates/vertebra-storage/src/store/config.rs` — `BackendConfig::Azure`, `select_http_client`, `HttpTimeoutConfig` [^storage-config].
- `crates/vertebra-storage/src/lib.rs` — `SyncObjectStore`, `AsyncObjectStore`, `sign_azure_sas_url`, `verify_azure_sas_url` [^storage-lib].
- `python/vertebra/storage/{config.py,signing.py,_common.py,_native.pyi}` — `AzureConfig`, `SigningConfig`, `derive_signing_from_config`, `ObjectStoreSigner`, `_SIGNING_BACKFILL_RULES`, type stubs [^py-config][^py-signing][^py-common].
- `crates/vertebra-storage/tests/it/signing.rs` and `tests/unit/storage/test_signing.py` — existing Azure SAS tests.

## Symbol & Signature Contracts

Reference `spec.md` §2.2 for protocol details [^ch06-spec]. Implement the exact contracts below:

- **Rust Pure-Rust Signing (`crates/vertebra-storage/src/signing.rs`)**:
  - `pub const AZURE_USER_DELEGATION_VERSION: &str = "2022-11-02";`
  - `pub const AZURE_UDK_MAX_LIFETIME_SECS: u64 = 604_800;`
  - `pub struct AzureUserDelegationKey { pub signed_oid: String, pub signed_tid: String, pub signed_start: String, pub signed_expiry: String, pub signed_service: String, pub signed_version: String, pub value_b64: String }` (custom `Debug` redacting `value_b64`).
  - `pub struct AzureEntraUdkConfig { pub account: String, pub container: String, pub tenant_id: Option<String>, pub client_id: Option<String>, pub client_secret: Option<String>, pub access_token: Option<String>, pub endpoint: Option<String>, pub token_endpoint: Option<String>, pub allow_http: bool, pub tls_profile: TlsProfile, pub timeouts: HttpTimeoutConfig }` (custom `Debug` redacting `client_secret` and `access_token`).
  - `pub struct AzureUserDelegationCache` holding `AzureEntraUdkConfig`, pooled `reqwest::Client`, `tokio::sync::Mutex<Option<CachedBearerToken>>`, and `tokio::sync::Mutex<Option<CachedUdk>>`:
    - `pub fn new(config: AzureEntraUdkConfig) -> Result<Self, SigningError>`: validates both `endpoint` and `token_endpoint` using `validate_tls_profile_endpoint(config.tls_profile, config.allow_http, ...)` plus non-loopback plaintext checks (`!config.allow_http && !url_is_local_endpoint(url)` fails closed on non-loopback `http://` URLs) and rejects non-`http`/`https` schemes.
    - `pub async fn get_or_refresh_key(&self, min_valid_until_unix: i64, now_unix: i64) -> Result<AzureUserDelegationKey, SigningError>`
    - `pub async fn sign_sas_url(&self, method: &str, blob_path: &str, expires_in_secs: u64, now_unix: i64) -> Result<String, SigningError>`
  - `pub async fn fetch_azure_user_delegation_key(client: &reqwest::Client, endpoint: &str, bearer_token: &str, start_unix: i64, expiry_unix: i64) -> Result<AzureUserDelegationKey, SigningError>`:
    - Sends `POST {endpoint}/?restype=service&comp=userdelegationkey` with `Authorization: Bearer {bearer_token}`, `x-ms-version: 2022-11-02`, `x-ms-date` (RFC 1123 UTC), `content-type: application/xml`, and XML `<KeyInfo><Start>{ISO8601Z}</Start><Expiry>{ISO8601Z}</Expiry></KeyInfo>`.
    - Parses `<SignedOid>`, `<SignedTid>`, `<SignedStart>`, `<SignedExpiry>`, `<SignedService>`, `<SignedVersion>`, and `<Value>` strictly with pure-Rust tag matching (rejecting missing/empty tags and non-base64 `Value`).
  - `impl AzureUserDelegationKey`:
    - `pub fn sign_sas_url(&self, account: &str, container: &str, endpoint: Option<&str>, method: &str, blob_path: &str, expires_in_secs: u64, now_unix: i64) -> Result<String, SigningError>` constructing the 24-line Azure `sv=2022-11-02` Blob User Delegation SAS string-to-sign (`sp`, `st`, `se`, `/blob/{account}/{container}/{blob}`, `skoid`, `sktid`, `skt`, `ske`, `sks`, `skv`, empty `saoid`/`suoid`/`scid`/`sip`, `spr=https`, `sv=2022-11-02`, `sr=b`, empty snapshot/`ses`/`rscc`/`rscd`/`rsce`/`rscl`/`rsct`) and emitting query parameters `sv`, `st`, `se`, `sr`, `sp`, `spr`, `skoid`, `sktid`, `skt`, `ske`, `sks`, `skv`, `sig`.
  - `pub fn verify_azure_user_delegation_sas_url(account: &str, container: &str, delegation_key: &AzureUserDelegationKey, method: &str, signed_url: &str, now_unix: i64, endpoint: Option<&str>) -> Result<bool, SigningError>`.
- **Rust Engine (`crates/vertebra-storage/src/store/{config.rs,engine.rs}`)**:
  - Add optional `token_endpoint: Option<String>` to `BackendConfig::Azure` (read from `opts.get("azure_token_endpoint")` in `from_url_with_cache`), validating `token_endpoint` with `validate_tls_profile_endpoint(tls_profile, allow_http, token_endpoint.as_deref())` and rejecting non-loopback `http://` `token_endpoint` when `!allow_http`.
  - Retain `azure_udk: Option<Arc<AzureUserDelegationCache>>` on `ObjectStoreEngine` when `account` + `(tenant_id, client_id, client_secret)` are present.
  - Expose `pub async fn get_azure_user_delegation_key(&self, expires_in_secs: u64, now_unix: i64) -> Result<AzureUserDelegationKey, StorageError>` and `pub async fn sign_azure_user_delegation_sas(&self, method: &str, blob_path: &str, expires_in_secs: u64, now_unix: i64) -> Result<String, StorageError>` on `ObjectStoreEngine`.
- **PyO3 & Python (`crates/vertebra-storage/src/lib.rs`, `python/vertebra/storage/{config.py,signing.py,_common.py,_native.pyi}`)**:
  - Gate all PyO3 `#[pymethods]`, `#[pyfunction]` exports, `From<SigningError> for PyErr` conversions, and `#[pymodule]` registrations strictly under `#[cfg(feature = "pyo3")]` so `--no-default-features` compiles with zero `pyo3` symbols.
  - Pin exact positional/keyword PyO3 `#[pyo3(signature = ...)]` matching `python/vertebra/storage/_native.pyi` 1:1 (and register all standalone functions in `_native.pyi::__all__`):
    - `SyncObjectStore.sign_azure_user_delegation_sas(self, method: str, blob_path: str, expires_in_secs: int = 3600, timestamp: int | None = None) -> str`
    - `AsyncObjectStore.sign_azure_user_delegation_sas(self, method: str, blob_path: str, expires_in_secs: int = 3600, timestamp: int | None = None) -> TaskAwaitable`
    - `sign_azure_user_delegation_sas_url(account: str, container: str, method: str, blob_path: str, expires_in_secs: int = 3600, timestamp: int | None = None, *, tenant_id: str | None = None, client_id: str | None = None, client_secret: str | None = None, access_token: str | None = None, endpoint: str | None = None, token_endpoint: str | None = None, allow_http: bool = False, tls_profile: str = "compatible") -> str`
    - `sign_azure_user_delegation_sas_url_async(account: str, container: str, method: str, blob_path: str, expires_in_secs: int = 3600, timestamp: int | None = None, *, tenant_id: str | None = None, client_id: str | None = None, client_secret: str | None = None, access_token: str | None = None, endpoint: str | None = None, token_endpoint: str | None = None, allow_http: bool = False, tls_profile: str = "compatible") -> TaskAwaitable`
    - `verify_azure_user_delegation_sas_url(account: str, container: str, signed_oid: str, signed_tid: str, signed_start: str, signed_expiry: str, signed_service: str, signed_version: str, value_b64: str, method: str, signed_url: str, timestamp: int | None = None, endpoint: str | None = None) -> bool`
  - Add `token_endpoint: str | None = None` to `AzureConfig` (validated in `AzureConfig.__post_init__` via `_normalize_tls_profile` + non-loopback `http://` rejection, and serialized as `azure_token_endpoint` in `to_url_and_options`) and add `token_endpoint: str | None = None` to `BaseObjectStore.from_azure` in `python/vertebra/storage/_common.py`.
  - Add `tenant_id`, `client_id`, `client_secret`, `azure_token_endpoint` to `SigningConfig`, derive Entra ID `SigningConfig` in `derive_signing_from_config(AzureConfig)` when `access_key` is absent, backfill in `_SIGNING_BACKFILL_RULES`, and route `ObjectStoreSigner.presign` / `presign_async` to `SyncObjectStore`/`AsyncObjectStore.sign_azure_user_delegation_sas` (falling back to standalone `sign_azure_user_delegation_sas_url` / `sign_azure_user_delegation_sas_url_async` when `SigningConfig` was supplied explicitly without store Entra credentials).
  - On `ObjectStoreSigner.verify_presigned_url` (and `BaseObjectStore.verify_presigned_url`, adding optional `delegation_key: tuple[str, str, str, str, str, str, str] | None = None`): when `provider == "azure"` and `azure_access_key` is empty, delegate directly to `verify_azure_user_delegation_sas_url(cfg.account, cfg.container, *delegation_key, method, signed_url, now_ts, cfg.endpoint)` when `delegation_key` is supplied, and fail closed with `ValueError` otherwise (never calling `verify_azure_sas_url` with an empty `azure_access_key`).

## Edge Cases & Error Semantics

| Edge Case | Expected Behavior |
| --- | --- |
| Cached UDK valid for 2h, caller requests 4h SAS (`se > ske`) | Cache detects `min_valid_until_unix > cached.expiry_unix`, fetches fresh UDK covering requested expiry (capped at `604_800` s), and signs with the new key. |
| Cached OAuth2 token rejected by Blob endpoint with HTTP `401` | Cache invalidates bearer token and retries the UDK `POST` once; a second `401` fails closed with `SigningError`. |
| Both `access_key` and Entra credentials supplied on `AzureConfig` | Existing Shared Key SAS path (`sv=2020-12-06`) remains preferred when `access_key` is non-empty; Entra UDK activates when `access_key` is absent. |
| Requested `expires_in_secs` is `0` or `> 604_800` | Rejected immediately via `validate_expires_in_secs` before any network request. |
| Malformed UDK XML (missing `<SignedOid>` or invalid base64 `<Value>`) | Fails closed with `SigningError::InvalidInput` / `InvalidKey` without panicking. |
| Tampered `skoid`, `sktid`, `ske`, `sp`, expired `se`, expired `ske`, or unknown/duplicate query param in `verify_azure_user_delegation_sas_url` | Returns `Ok(false)`; constant-time HMAC comparison prevents timing leaks. |
| `ObjectStoreEngine::sign_azure_user_delegation_sas` called on non-Entra store | Fails closed with `StorageError::InvalidInput` explaining Entra ID credentials are required. |
| `ObjectStoreSigner.presign_async` on Azure Entra store | Awaits `AsyncObjectStore.sign_azure_user_delegation_sas` / `sign_azure_user_delegation_sas_url_async` off the event loop (never calls sync `presign`). |
| `token_endpoint` uses `http://` on a non-loopback host (`allow_http=false`) or any `http://` under `tls_profile="strict"` | Fails closed in both Rust (`validate_tls_profile_endpoint` + `url_is_local_endpoint`) and Python (`AzureConfig.__post_init__`) before any network request. |
| `ObjectStoreSigner.verify_presigned_url` called on an Entra Azure store (`azure_access_key == ""`) | Delegates to `verify_azure_user_delegation_sas_url` when `delegation_key` is supplied; otherwise fails closed with `ValueError` instead of passing empty `azure_access_key` to `verify_azure_sas_url`. |

## Public-Seam Test Blueprint

1. **Rust Pure-Rust Integration Tests (`crates/vertebra-storage/tests/it/signing.rs`, `--no-default-features`)**:
   - Local mock HTTP server serving both Entra `/oauth2/v2.0/token` (asserting `grant_type=client_credentials`, `client_id`, `client_secret`, `scope=https://storage.azure.com/.default`) and Blob `POST /?restype=service&comp=userdelegationkey` (asserting `Authorization: Bearer ...`, `x-ms-version: 2022-11-02`, and XML `<KeyInfo><Start>...</Start><Expiry>...</Expiry></KeyInfo>`).
   - Verify first `ObjectStoreEngine::sign_azure_user_delegation_sas` fetches token + UDK once, second call reuses cached UDK (request counter stays `1`), longer expiry or elapsed time triggers refresh (`counter == 2`), and simulated `401` invalidates token and retries once.
   - Verify generated URL contains `sv=2022-11-02`, `skoid`, `sktid`, `skt`, `ske`, `sks=b`, `skv=2022-11-02`, passes `verify_azure_user_delegation_sas_url`, matches an independently constructed 24-line Azure `2022-11-02` HMAC-SHA256 signature, and fails verification on tampered `skoid`/`sp`/`se`/expired `ske`/duplicate query param.
   - Verify `Debug` output of `AzureUserDelegationKey` and `AzureEntraUdkConfig` redacts `value_b64`, `client_secret`, and `access_token`.
2. **Python Unit Tests (`tests/unit/storage/test_signing.py`)**:
   - Local mock HTTP server testing `SyncObjectStore.from_azure(..., tenant_id=..., client_id=..., client_secret=..., endpoint=..., token_endpoint=...).presign_get(...)` and `await AsyncObjectStore(...).presign_put(...)`.
   - Assert `derive_signing_from_config(AzureConfig)` derives Entra signing when `access_key` is omitted and keeps Shared Key signing when `access_key` is set.
   - Assert `AzureConfig` rejects `http://` `token_endpoint` under `tls_profile="strict"` and non-loopback `http://` `token_endpoint`.
   - Assert `ObjectStoreSigner.verify_presigned_url` fails closed with `ValueError` on Entra Azure when `delegation_key` is omitted and verifies/rejects properly when `delegation_key` is supplied, alongside direct `verify_azure_user_delegation_sas_url` tests.

## Verification

Build the native extension once after Rust edits (`uv run --no-sync maturin develop --uv -m crates/vertebra-storage/Cargo.toml`), then run:

```bash
cargo test -p vertebra-storage --no-default-features --test it -- azure_user_delegation && uv run --no-sync python -m mypy.stubtest vertebra.storage._native && uv run --no-sync pytest tests/unit/storage/test_signing.py -k "azure" -q --tb=short && uv run --no-sync ruff check python/vertebra/storage tests/unit/storage/test_signing.py
```

## Acceptance Criteria

- Pure-Rust `vertebra-storage` (`--no-default-features`) fetches, caches, refreshes, and retries (`401`) Azure Entra ID User Delegation Keys, validates `token_endpoint` via `validate_tls_profile_endpoint` + non-loopback `allow_http` checks, and signs/verifies `sv=2022-11-02` User Delegation SAS URLs with zero new XML crate dependencies and zero `pyo3` symbols.
- `ObjectStoreEngine` retains `Option<Arc<AzureUserDelegationCache>>` for Entra ID Azure stores and exposes `get_azure_user_delegation_key` and `sign_azure_user_delegation_sas`.
- All new PyO3 exports are gated under `#[cfg(feature = "pyo3")]` with exact signature parity against `python/vertebra/storage/_native.pyi` verified by `mypy.stubtest`.
- Python `AzureConfig`, `BaseObjectStore.from_azure`, `SigningConfig`, `derive_signing_from_config`, `_SIGNING_BACKFILL_RULES`, and `ObjectStoreSigner` (sync, non-blocking async, and fail-closed / UDK-delegated `verify_presigned_url`) wire User Delegation SAS seamlessly without breaking Shared Key SAS.
- All secrets (`value_b64`, `client_secret`, bearer tokens) are redacted in `Debug` and errors.

## Notes & Discoveries

- `crates/vertebra-storage/src/signing.rs::verify_azure_sas_url` already implements the `sv=2022-11-02` Shared Key layout; keep `verify_azure_sas_url` unchanged for Shared Key URLs and provide `verify_azure_user_delegation_sas_url` for UDK SAS URLs carrying `skoid`/`sktid`/`skt`/`ske`/`sks`/`skv`.

[^ch06-spec]: `.agents/bundles/specs/vdp-stacked-prs/chapters/ch06-storage-enterprise-signing/spec.md` — Chapter 06 specification.
[^storage-signing]: `crates/vertebra-storage/src/signing.rs::AzureSasConfig` — Existing Azure Shared Key SAS signer and verifier.
[^storage-engine]: `crates/vertebra-storage/src/store/engine.rs::ObjectStoreEngine` — Azure backend construction and Entra ID validation in `ObjectStoreEngine`.
[^storage-config]: `crates/vertebra-storage/src/store/config.rs` — `BackendConfig::Azure` and HTTP client timeout/TLS helpers.
[^storage-lib]: `crates/vertebra-storage/src/lib.rs` — PyO3 `SyncObjectStore`, `AsyncObjectStore`, and Azure signing exports.
[^py-config]: `python/vertebra/storage/config.py::AzureConfig` — Python `AzureConfig` struct and option serialization.
[^py-signing]: `python/vertebra/storage/signing.py::ObjectStoreSigner` — Python `SigningConfig`, `derive_signing_from_config`, and `ObjectStoreSigner`.
[^py-common]: `python/vertebra/storage/_common.py::_SIGNING_BACKFILL_RULES` — Azure signing backfill rules on `BaseObjectStore`.
