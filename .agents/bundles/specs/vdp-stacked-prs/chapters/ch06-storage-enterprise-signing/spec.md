---
type: Spec
flow_id: vdp-stacked-prs
parent_flow: vdp-stacked-prs
chapter_id: ch06-storage-enterprise-signing
title: "Enterprise Cloud Storage Presigning (S3 STS, Azure UDK SAS, OCI PAR)"
description: "Add S3 STS session-token SigV4 presigning, Azure Entra ID User Delegation Key fetch/caching and User Delegation SAS signing, and dynamic object-scoped OCI PAR creation in pure Rust and Python."
status: stable
state: completed
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
depends_on_chapters:
  - ch01-optional-pyo3-and-upgrades
replan_trigger: null
plan_revision: 2
plan_commit: "9e85026a8"
current_task: null
last_verified_checkpoint: "d979a1354"
last_reviewed_commit: d979a1354
generated:
  by: "flow/0.30.1"
  at: "2027-01-01T22:30:00Z"
verified:
  - by: "agent:code-reviewer"
    at: "2027-01-02T03:48:00Z"
    commit: "d979a1354"
  - by: "agent:spec-reviewer"
    at: "2027-01-01T23:21:01Z"
    commit: "9e85026a8"
sources:
  - id: root-spec
    resource: repo:.agents/bundles/specs/vdp-stacked-prs/spec.md
    title: "Master stacked-PR roadmap specification for vdp-stacked-prs"
  - id: storage-cargo
    resource: repo:crates/vertebra-storage/Cargo.toml
    title: "vertebra-storage manifest and dependencies"
  - id: storage-signing
    resource: repo:crates/vertebra-storage/src/signing.rs::S3SignConfig
    title: "Multicloud S3 SigV4, GCS V4, Azure SAS, and HMAC URL signers"
  - id: storage-oci
    resource: repo:crates/vertebra-storage/src/oci.rs::OciObjectStore
    title: "Native OCI Object Storage REST v2 client and Cavage HTTP signer"
  - id: storage-engine
    resource: repo:crates/vertebra-storage/src/store/engine.rs::ObjectStoreEngine
    title: "Native object store engine and backend construction"
  - id: storage-lib
    resource: repo:crates/vertebra-storage/src/lib.rs
    title: "PyO3 bindings for vertebra.storage._native"
  - id: py-signing
    resource: repo:python/vertebra/storage/signing.py::SigningConfig
    title: "Python SigningConfig, derive_signing_from_config, and ObjectStoreSigner"
  - id: py-config
    resource: repo:python/vertebra/storage/config.py::AzureConfig
    title: "Python S3Config, AzureConfig, and OCIConfig structs"
  - id: py-common
    resource: repo:python/vertebra/storage/_common.py::_SIGNING_BACKFILL_RULES
    title: "BaseObjectStore signing option backfill and verification"
  - id: py-native-pyi
    resource: repo:python/vertebra/storage/_native.pyi
    title: "Type stubs for vertebra.storage._native"
  - id: okf-storage
    resource: repo:.agents/bundles/knowledge/domains/storage/object-storage.md
    title: "OKF object storage, streaming, and presigning chapter"
tags:
  - storage
  - signing
  - aws-sts
  - azure-sas
  - oci-par
  - rust
  - python
---

# Enterprise Cloud Storage Presigning (S3 STS, Azure UDK SAS, OCI PAR)

<!-- truth: start -->
- Resolves GitHub issue `#724` (`R08`) across `crates/vertebra-storage` and `python/vertebra/storage` after `ch01-optional-pyo3-and-upgrades`, unblocking `ch07` (Delta Sharing presigned URLs), `ch13` (`vertebra-lake`), and `ch14` (durable CDC checkpoints).
- All three Rust signing capabilities compile and pass tests under both pure-Rust (`--no-default-features`) and Python (`--features pyo3`) builds.
- `S3SignConfig` gains `session_token: Option<String>` emitting sorted `X-Amz-Security-Token` in `sign_v4_url` and enforcing strict token parity in `verify_v4_url`, wired through Python `SigningConfig`, `derive_signing_from_config`, `_SIGNING_BACKFILL_RULES`, and `_native.pyi`.
- Azure Entra ID signing fetches User Delegation Keys via `POST /?restype=service&comp=userdelegationkey` (`x-ms-version: 2022-11-02`), caches tokens and keys with expiry-aware refresh and single `401` retry, and signs/verifies `sv=2022-11-02` Blob User Delegation SAS URLs (`skoid`, `sktid`, `skt`, `ske`, `sks`, `skv`).
- `ObjectStoreEngine` retains `Option<Arc<OciObjectStore>>` and exposes `create_oci_par` (`POST /n/{ns}/b/{bucket}/p/` over existing Cavage RSA-SHA256 signing) producing dynamic object-scoped, time-bounded PAR URLs in Rust and Python.
- `ObjectStoreSigner.presign_async` awaits async native Azure UDK and OCI dynamic PAR calls without blocking the asyncio event loop.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Scope

Production workloads on AWS, Azure, and OCI avoid static long-lived storage keys, yet three enterprise presigning gaps remain in `vertebra-storage` and `vertebra.storage` [^root-spec]:

1. `S3SignConfig` lacks `session_token` (`X-Amz-Security-Token`), breaking SigV4 presigned URLs for STS, IRSA, IAM Roles Anywhere, and SSO temporary credentials even though `S3Config` and `AwsSigV4HeaderConfig` already accept `session_token` [^storage-signing][^py-config].
2. `AzureSasConfig` signs only Shared Key SAS URLs (`sv=2020-12-06`), leaving Entra ID (`tenant_id`, `client_id`, `client_secret`) deployments unable to generate User Delegation SAS URLs (`sv=2022-11-02`) [^storage-signing][^storage-engine].
3. `ObjectStoreEngine` discards its concrete `Arc<OciObjectStore>` after boxing it as `Arc<dyn ObjectStore>`, and `vertebra-storage` only formats static pre-created PAR prefixes instead of creating dynamic object-scoped, time-bounded PARs via `POST /n/{ns}/b/{bucket}/p/` [^storage-oci][^storage-engine][^py-signing].

This chapter implements all three enterprise presigning flows in pure Rust (`--no-default-features`) and Python while keeping existing static S3, Azure Shared Key, and static OCI PAR behavior intact.

### 1.2 Upstream Dependencies & Downstream Consumers

- **Depends on**: `ch01-optional-pyo3-and-upgrades` (makes `pyo3` optional on `crates/vertebra-storage` so pure-Rust `--no-default-features` signing works without `libpython`).
- **Unblocks**: `ch07-wire-pgwire-and-delta-sharing` (Delta Sharing presigned file URLs), `ch13-lake-iceberg-and-ducklake`, and `ch14-cdc-durable-checkpoints`.

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 S3 STS Session Token Presigning (`ch06:t01`)

- **Rust (`crates/vertebra-storage/src/signing.rs`, `src/lib.rs`)**:
  - Add `pub session_token: Option<String>` to `S3SignConfig`, redacting it as `<redacted>` in `fmt::Debug` [^storage-signing].
  - In `S3SignConfig::sign_v4_url`, when `session_token` is `Some` and non-blank after trimming, append `("X-Amz-Security-Token", trimmed)` to `query_params` before `encode_sorted_query(&mut query_params)` so `X-Amz-Security-Token` appears in strict alphabetical order between `X-Amz-Expires` and `X-Amz-SignedHeaders` in both the canonical query string and emitted URL.
  - In `S3SignConfig::verify_v4_url`, enforce exact `X-Amz-Security-Token` parity (configured token must match URL query value; `None` rejects URLs carrying `X-Amz-Security-Token`) and reject duplicate `X-Amz-Security-Token` query keys before regenerating and constant-time comparing `X-Amz-Signature`.
  - Add optional `session_token=None` keyword parameter to PyO3 `sign_s3_v4_url` and `verify_s3_v4_url` [^storage-lib].
- **Python (`python/vertebra/storage/{signing.py,_common.py,_native.pyi}`)**:
  - Add `session_token: str | None = None` to `SigningConfig` [^py-signing].
  - Forward `session_token=config.session_token` in `derive_signing_from_config(S3Config)`.
  - Add `("session_token", "session_token")` to the S3 entry of `_SIGNING_BACKFILL_RULES` [^py-common].
  - Forward `session_token=cfg.session_token` in `ObjectStoreSigner.presign` and `ObjectStoreSigner.verify_presigned_url`, and update `_native.pyi` signatures [^py-native-pyi].

### 2.2 Azure Entra ID User Delegation SAS (`ch06:t02`)

- **Rust (`crates/vertebra-storage/src/signing.rs`, `src/store/engine.rs`, `src/lib.rs`)**:
  - Define `AzureUserDelegationKey { pub signed_oid: String, pub signed_tid: String, pub signed_start: String, pub signed_expiry: String, pub signed_service: String, pub signed_version: String, pub value_b64: String }` (redacting `value_b64` in `Debug`) and `AzureEntraUdkConfig { account, container, tenant_id, client_id, client_secret, access_token, endpoint, token_endpoint, allow_http, tls_profile, timeouts }`.
  - Implement OAuth2 client-credentials bearer acquisition (`POST {token_endpoint}`, default `https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token`, `scope=https://storage.azure.com/.default`) and User Delegation Key fetch (`POST {endpoint}/?restype=service&comp=userdelegationkey`, headers `Authorization: Bearer <tok>`, `x-ms-version: 2022-11-02`, `x-ms-date`, `content-type: application/xml`, XML `<KeyInfo><Start>...</Start><Expiry>...</Expiry></KeyInfo>`).
  - Parse `<UserDelegationKey>` XML strictly in pure Rust (zero extra XML crate dependency), validating all 7 required tags and base64-decoding `<Value>`.
  - Implement `AzureUserDelegationCache` holding a pooled `reqwest::Client` (`select_http_client`, honoring `TlsProfile` and `HttpTimeoutConfig`), expiry-aware OAuth2 bearer token cache, and expiry-aware UDK cache (default 5-minute refresh skew, max 7-day / `604_800` s Azure UDK expiry, automatic refetch when requested SAS expiry exceeds cached `signed_expiry`, and one invalidate-and-retry on HTTP `401`).
  - Implement `AzureUserDelegationKey::sign_sas_url(account, container, endpoint, method, blob_path, expires_in_secs, now_unix)` computing the official Azure `sv=2022-11-02` Blob User Delegation SAS string-to-sign (`sp`, `st`, `se`, `/blob/{account}/{container}/{blob}`, `skoid`, `sktid`, `skt`, `ske`, `sks`, `skv`, empty `saoid`/`suoid`/`scid`/`sip`, `spr=https`, `sv=2022-11-02`, `sr=b`, empty snapshot/encryption-scope/`rscc`/`rscd`/`rsce`/`rscl`/`rsct`) signed with `HMAC-SHA256(BASE64_DECODE(value_b64), string_to_sign)`.
  - Implement `verify_azure_user_delegation_sas_url(account, container, delegation_key, method, signed_url, now_unix, endpoint)` verifying origin, path, method permission, allowed query keys with duplicate rejection, `skt <= now <= ske`, `st <= now <= se`, `se <= ske`, matching `skoid`/`sktid`/`skt`/`ske`/`sks`/`skv`, and constant-time HMAC equality.
  - Validate both `endpoint` and `token_endpoint` with `validate_tls_profile_endpoint(tls_profile, allow_http, ...)` and non-loopback `allow_http` checks (`!allow_http && !url_is_local_endpoint(...)`) in Rust (`AzureUserDelegationCache::new` and `ObjectStoreEngine` Azure construction) and Python (`AzureConfig.__post_init__`), rejecting non-`http`/`https` schemes and unpermitted plaintext endpoints.
  - Retain `azure_udk: Option<Arc<AzureUserDelegationCache>>` on `ObjectStoreEngine` when constructed with Entra ID credentials (`BackendConfig::Azure` and `from_url_with_cache`), exposing pure-Rust `ObjectStoreEngine::get_azure_user_delegation_key` and `ObjectStoreEngine::sign_azure_user_delegation_sas`.
  - Gate all PyO3 methods, standalone functions, `From<SigningError> for PyErr` impls, and `#[pymodule]` registrations under `#[cfg(feature = "pyo3")]`; expose pinned signatures matching `_native.pyi` for `SyncObjectStore.sign_azure_user_delegation_sas`, `AsyncObjectStore.sign_azure_user_delegation_sas`, `sign_azure_user_delegation_sas_url`, `sign_azure_user_delegation_sas_url_async`, and `verify_azure_user_delegation_sas_url`.
- **Python (`python/vertebra/storage/{config.py,signing.py,_common.py,_native.pyi}`)**:
  - Add optional `token_endpoint: str | None = None` to `AzureConfig` (validated in `__post_init__` for `tls_profile="strict"` and non-loopback `http://` rejection, and forwarded as `azure_token_endpoint` in `to_url_and_options`) and to `BaseObjectStore.from_azure` in `_common.py`.
  - Add `tenant_id`, `client_id`, `client_secret`, and `azure_token_endpoint` to `SigningConfig`, derive Entra ID `SigningConfig` in `derive_signing_from_config(AzureConfig)` when `access_key` is unset, and backfill those fields in `_SIGNING_BACKFILL_RULES`.
  - Route `ObjectStoreSigner.presign` and `presign_async` (awaiting native async UDK signing without blocking the event loop) to User Delegation SAS when `provider == "azure"` and `azure_access_key` is empty.
  - On `ObjectStoreSigner.verify_presigned_url` (and `BaseObjectStore.verify_presigned_url`), when `provider == "azure"` and `azure_access_key` is empty, delegate to `verify_azure_user_delegation_sas_url` when an explicit `delegation_key` 7-tuple is supplied and fail closed with `ValueError` otherwise (never invoking `verify_azure_sas_url` with an empty `azure_access_key`).

### 2.3 Dynamic Object-Scoped OCI PAR Creation (`ch06:t03`)

- **Rust (`crates/vertebra-storage/src/oci.rs`, `src/store/engine.rs`, `src/lib.rs`)**:
  - Add `OciParAccessType::{ObjectRead, ObjectWrite, ObjectReadWrite}` (`from_http_method` mapping `GET`/`HEAD` -> `ObjectRead`, `PUT`/`POST` -> `ObjectWrite`, rejecting unsupported methods) and `OciParResult { pub id: String, pub name: String, pub access_uri: String, pub url: String, pub object_name: String, pub access_type: String, pub time_created: Option<String>, pub time_expires: String }`.
  - Add `OciObjectStore::create_par(&self, object_path: &str, access_type: OciParAccessType, expires_in_secs: u64, now_unix: i64, name: Option<&str>) -> Result<OciParResult, StorageError>` sending `POST {endpoint}/n/{namespace}/b/{bucket}/p/` signed via existing `apply_signing` (Cavage RSA-SHA256) with JSON payload `{"name", "objectName", "accessType", "timeExpires"}`.
  - Fail closed if `self.credentials` is `None`, if `expires_in_secs` violates `1..=604_800`, if `object_path` is empty, or if the OCI response `accessUri` does not start with `/p/` (preventing off-origin URL injection).
  - Add standalone `pub async fn create_oci_par(...) -> Result<OciParResult, StorageError>` for pure-Rust callers without an `ObjectStoreEngine`.
  - Retain `oci_store: Option<Arc<OciObjectStore>>` on `ObjectStoreEngine` in both `BackendConfig::Oci` and `from_url_with_cache` `"oci"`, exposing `ObjectStoreEngine::create_oci_par`.
  - Gate all PyO3 methods, standalone functions, and `#[pymodule]` registrations under `#[cfg(feature = "pyo3")]`; expose pinned signatures matching `_native.pyi` for `SyncObjectStore.create_oci_par`, `AsyncObjectStore.create_oci_par`, and standalone `create_oci_par` / `create_oci_par_async`, each returning the 8-tuple `(url, id, name, access_uri, object_name, access_type, time_created, time_expires)` (`tuple[str, str, str, str, str, str, str | None, str]`).
- **Python (`python/vertebra/storage/{signing.py,_sync.py,_async.py,_native.pyi,__init__.py}`)**:
  - Add frozen `OciParResult` `msgspec.Struct` (including `time_created: str | None = None`) in `signing.py` (re-exported by `vertebra.storage`) and `oci_dynamic_par: bool = False` on `SigningConfig`.
  - Update `derive_signing_from_config(OCIConfig)` to return `SigningConfig(provider="oci", ..., oci_dynamic_par=True)` when Cavage credentials are present without static `par_token`/`par_url_prefix`.
  - Expose `SyncObjectStore.create_oci_par` / `AsyncObjectStore.create_oci_par` returning `OciParResult`, and wire `ObjectStoreSigner.presign` / `presign_async` to call dynamic PAR creation when `provider == "oci"` and no static PAR token/prefix is configured.

### Non-Goals / Out-of-Scope

- Do not implement Azure Managed Identity (IMDS) metadata discovery in this chapter (explicit Entra ID service principal credentials and pre-fetched bearer tokens cover workload identity and test flows; IMDS can layer onto `AzureUserDelegationCache` later).
- Do not implement OCI PAR deletion/listing (`DELETE /p/{parId}`), bucket-wide (`AnyObject*`) PARs, or static PAR deprecation; dynamic PARs in `ch06` are strictly object-scoped and time-bounded.
- Do not add external XML parsing crates (`quick-xml`, `roxmltree`) to `crates/vertebra-storage/Cargo.toml` [^storage-cargo].

### Failure Modes & Invariants

- **Zero Secret Leakage**: `session_token`, `client_secret`, OAuth2 bearer tokens, `value_b64`, and OCI `private_key_pem` must never appear in `Debug` output or error messages.
- **Fail-Closed Validation**: Blank/partial Entra credentials, unauthenticated OCI `create_oci_par`, out-of-range expiry (`0` or `> 604_800` s), malformed UDK XML, and non-`/p/` OCI `accessUri` responses must return explicit errors rather than emitting weak or invalid URLs.
- **Pure-Rust Parity**: All Rust unit and integration tests for S3 STS, Azure UDK SAS, and OCI dynamic PAR must pass with `--no-default-features` (zero `pyo3` symbols).
- **Non-Blocking Async Python**: `AsyncObjectStore.presign_get` / `presign_put` and `create_oci_par` must never run blocking HTTP I/O on the asyncio event loop.
- **Stub Parity**: Every added or updated PyO3 function signature in `crates/vertebra-storage/src/lib.rs` must match `python/vertebra/storage/_native.pyi` identically for `stubtest`.

## 3. Documentation & OKF Knowledge Plan

Status: `[3/3 files documented]`

| Target File | Kind | Task | Update Summary |
| --- | --- | --- | --- |
| `.agents/bundles/knowledge/domains/storage/object-storage.md` | OKF | `ch06:t03` | Document S3 STS `session_token`, Azure Entra ID UDK caching & User Delegation SAS (`sv=2022-11-02`), and dynamic object-scoped OCI PAR creation (`OciObjectStore::create_par`, `ObjectStoreEngine.oci_store`) [^okf-storage]. |
| `docs/usage/storage.md` | User Docs | `ch06:t03` | Add concise usage references for STS presigning, Entra ID User Delegation SAS, and dynamic OCI PARs. |
| `docs/usage/storage-auth-and-signing.md` | User Docs | `ch06:t03` | Document configuration fields, expiry bounds, and sync/async presigning recipes for all three enterprise signing modes. |

## 4. Requirement-to-Task Traceability Matrix

| Req ID | Capability | Task | Verification |
| --- | --- | --- | --- |
| `R08.1` | S3 STS `session_token` (`X-Amz-Security-Token`) in Rust `S3SignConfig` + Python `SigningConfig`/`_SIGNING_BACKFILL_RULES`/`_native.pyi` | `ch06:t01` | AWS SigV4 STS test vectors and negative tamper tests in `crates/vertebra-storage/tests/it/signing.rs` and `tests/unit/storage/test_signing.py` |
| `R08.2` | Azure Entra ID UDK fetch/cache + `sv=2022-11-02` User Delegation SAS sign/verify in Rust (`--no-default-features`) and Python | `ch06:t02` | Local mock Entra + Blob UDK HTTP tests (cache reuse, expiry refetch, `401` retry, signature verification) in Rust and Python |
| `R08.3` | `ObjectStoreEngine` `Option<Arc<OciObjectStore>>` retention + `create_oci_par` over Cavage signing in Rust and Python + OKF/docs sync | `ch06:t03` | Local mock OCI `/n/{ns}/b/{bucket}/p/` Cavage-verified HTTP tests in `crates/vertebra-storage/tests/it/oci.rs` and `tests/unit/storage/test_signing.py` |

## 5. Implementation Plan

- [x] [d979a13] `ch06:t01` — Add S3 STS `session_token` (`X-Amz-Security-Token`) presigning and verification across Rust and Python (`tasks/t01-s3-sts-session-token.md`)
- [x] [d979a13] `ch06:t02` — Add Azure Entra ID User Delegation Key fetch/cache and User Delegation SAS signing across Rust and Python (`tasks/t02-azure-user-delegation-sas.md`)
- [x] [d979a13] `ch06:t03` — Retain `OciObjectStore` on `ObjectStoreEngine`, add dynamic `create_oci_par`, and sync OKF/usage docs (`tasks/t03-oci-dynamic-par-and-docs.md`)

### Build Pre-Step (After Rust Changes)

```bash
uv run --no-sync maturin develop --uv -m crates/vertebra-storage/Cargo.toml
```

### Fast Chapter Check (`< 60s`)

```bash
cargo fmt --all -- --check && cargo clippy -p vertebra-storage --no-default-features --all-targets -- -D warnings && cargo test -p vertebra-storage --no-default-features --test it -- s3_sts azure_user_delegation oci_dynamic_par && uv run --no-sync python -m mypy.stubtest vertebra.storage._native && uv run --no-sync pytest tests/unit/storage/test_signing.py -q --tb=short && uv run --no-sync ruff check python/vertebra/storage tests/unit/storage/test_signing.py && make review-check
```

## 6. Current State & Remaining Plan Snapshot

- **State**: `completed` (`status: stable`, `plan_revision: 2`, `plan_commit: "9e85026a8"`, `last_verified_checkpoint: "d979a1354"`, `last_reviewed_commit: "d979a1354"`).
- **Progress**: `3/3` tasks completed (`d979a1354`); independently audited (2/2 `APPROVE`), `vertebra-storage` wheel rebuilt + `stubtest` passing, 65/65 Rust integration tests and 65/65 Python signing unit tests passing.

[^root-spec]: `.agents/bundles/specs/vdp-stacked-prs/spec.md` — Master stacked-PR roadmap specification for `vdp-stacked-prs`.
[^storage-cargo]: `crates/vertebra-storage/Cargo.toml` — `vertebra-storage` manifest and dependencies.
[^storage-signing]: `crates/vertebra-storage/src/signing.rs::S3SignConfig` — Multicloud S3 SigV4, GCS V4, Azure SAS, and HMAC URL signers.
[^storage-oci]: `crates/vertebra-storage/src/oci.rs::OciObjectStore` — Native OCI Object Storage REST v2 client and Cavage HTTP signer.
[^storage-engine]: `crates/vertebra-storage/src/store/engine.rs::ObjectStoreEngine` — Native object store engine and backend construction.
[^storage-lib]: `crates/vertebra-storage/src/lib.rs` — PyO3 bindings for `vertebra.storage._native`.
[^py-signing]: `python/vertebra/storage/signing.py::SigningConfig` — Python `SigningConfig`, `derive_signing_from_config`, and `ObjectStoreSigner`.
[^py-config]: `python/vertebra/storage/config.py::AzureConfig` — Python `S3Config`, `AzureConfig`, and `OCIConfig` structs.
[^py-common]: `python/vertebra/storage/_common.py::_SIGNING_BACKFILL_RULES` — `BaseObjectStore` signing option backfill and verification.
[^py-native-pyi]: `python/vertebra/storage/_native.pyi` — Type stubs for `vertebra.storage._native`.
[^okf-storage]: `.agents/bundles/knowledge/domains/storage/object-storage.md` — OKF object storage, streaming, and presigning chapter.
