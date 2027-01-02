---
type: Task
id: "ch06:t03"
chapter_id: ch06-storage-enterprise-signing
title: "Retain OciObjectStore, add dynamic create_oci_par, and sync docs"
description: "Retain Option<Arc<OciObjectStore>> on ObjectStoreEngine, implement create_oci_par over Cavage RSA-SHA256 signing in Rust and Python vertebra.storage, verify with mock HTTP tests, and update OKF and usage docs."
status: stable
state: completed
priority: P1
verification_strategy: integration_acceptance
worksheet_format: full
depends_on:
  - "ch06:t01"
  - "ch06:t02"
read_set:
  - crates/vertebra-storage/src/oci.rs
  - crates/vertebra-storage/src/store/engine.rs
  - crates/vertebra-storage/src/lib.rs
  - crates/vertebra-storage/tests/it/oci.rs
  - python/vertebra/storage/__init__.py
  - python/vertebra/storage/signing.py
  - python/vertebra/storage/config.py
  - python/vertebra/storage/_sync.py
  - python/vertebra/storage/_async.py
  - python/vertebra/storage/_native.pyi
  - tests/unit/storage/test_signing.py
  - .agents/bundles/knowledge/domains/storage/object-storage.md
  - docs/usage/storage.md
  - docs/usage/storage-auth-and-signing.md
files:
  - crates/vertebra-storage/src/oci.rs
  - crates/vertebra-storage/src/store/engine.rs
  - crates/vertebra-storage/src/lib.rs
  - python/vertebra/storage/__init__.py
  - python/vertebra/storage/signing.py
  - python/vertebra/storage/_sync.py
  - python/vertebra/storage/_async.py
  - python/vertebra/storage/_native.pyi
  - .agents/bundles/knowledge/domains/storage/object-storage.md
  - docs/usage/storage.md
  - docs/usage/storage-auth-and-signing.md
tests:
  - crates/vertebra-storage/tests/it/oci.rs
  - tests/unit/storage/test_signing.py
estimated_loc: 420
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: null
claimed_at: null
commit: "d979a1354"
sources:
  - id: ch06-spec
    resource: repo:.agents/bundles/specs/vdp-stacked-prs/chapters/ch06-storage-enterprise-signing/spec.md
    title: "Chapter 06 specification"
  - id: storage-oci
    resource: repo:crates/vertebra-storage/src/oci.rs::OciObjectStore
    title: "OciObjectStore send_json_post and apply_signing Cavage signer"
  - id: storage-engine
    resource: repo:crates/vertebra-storage/src/store/engine.rs::ObjectStoreEngine
    title: "ObjectStoreEngine OCI backend construction"
  - id: storage-lib
    resource: repo:crates/vertebra-storage/src/lib.rs
    title: "PyO3 SyncObjectStore, AsyncObjectStore, and OCI PAR bindings"
  - id: py-signing
    resource: repo:python/vertebra/storage/signing.py::ObjectStoreSigner
    title: "Python SigningConfig, derive_signing_from_config, and ObjectStoreSigner"
  - id: py-sync
    resource: repo:python/vertebra/storage/_sync.py
    title: "SyncObjectStore facade methods"
  - id: py-async
    resource: repo:python/vertebra/storage/_async.py
    title: "AsyncObjectStore facade methods"
  - id: okf-storage
    resource: repo:.agents/bundles/knowledge/domains/storage/object-storage.md
    title: "OKF object storage, streaming, and presigning chapter"
  - id: docs-storage
    resource: repo:docs/usage/storage.md
    title: "User guide for vertebra.storage"
  - id: docs-storage-signing
    resource: repo:docs/usage/storage-auth-and-signing.md
    title: "User guide for storage auth and presigned URLs"
tags:
  - storage
  - oci-par
  - signing
  - docs
  - rust
  - python
---

# Retain `OciObjectStore`, Add Dynamic `create_oci_par`, and Sync Docs

## Objective & Scope Boundary

Retain `Option<Arc<OciObjectStore>>` on `ObjectStoreEngine`, implement dynamic object-scoped, time-bounded OCI PAR creation (`POST /n/{ns}/b/{bucket}/p/`) over the existing Cavage RSA-SHA256 signer in both pure Rust and Python `vertebra.storage`, verify against mock HTTP servers, and synchronize OKF and user docs for all of `ch06` (`R08.3`) [^ch06-spec].

## Bounded Read Manifest

- `crates/vertebra-storage/src/oci.rs` — `OciObjectStore`, `send_json_post`, `apply_signing`, `build_oci_par_url` [^storage-oci].
- `crates/vertebra-storage/src/store/engine.rs` — `ObjectStoreEngine` fields, `BackendConfig::Oci`, and `from_url_with_cache` `"oci"` arm [^storage-engine].
- `crates/vertebra-storage/src/lib.rs` — `SyncObjectStore`, `AsyncObjectStore`, `sign_oci_par_url` [^storage-lib].
- `python/vertebra/storage/{__init__.py,signing.py,config.py,_sync.py,_async.py,_native.pyi}` — `OCIConfig`, `SigningConfig`, `derive_signing_from_config`, `ObjectStoreSigner`, `SyncObjectStore`, `AsyncObjectStore`, stubs [^py-signing][^py-sync][^py-async].
- `crates/vertebra-storage/tests/it/oci.rs` and `tests/unit/storage/test_signing.py` — existing OCI and signing tests.
- `.agents/bundles/knowledge/domains/storage/object-storage.md`, `docs/usage/storage.md`, and `docs/usage/storage-auth-and-signing.md` [^okf-storage][^docs-storage][^docs-storage-signing].

## Symbol & Signature Contracts

Reference `spec.md` §2.3 for protocol details [^ch06-spec]. Implement the exact contracts below:

- **Rust OCI Dynamic PAR (`crates/vertebra-storage/src/oci.rs`)**:
  - `#[derive(Debug, Clone, Copy, PartialEq, Eq)] pub enum OciParAccessType { ObjectRead, ObjectWrite, ObjectReadWrite }` with `pub const fn as_oci_str(self) -> &'static str`, `pub fn parse(raw: &str) -> Result<Self, StorageError>`, and `pub fn from_http_method(method: &str) -> Result<Self, StorageError>` (`GET`/`HEAD` -> `ObjectRead`, `PUT`/`POST` -> `ObjectWrite`).
  - `#[derive(Debug, Clone, PartialEq, Eq)] pub struct OciParResult { pub id: String, pub name: String, pub access_uri: String, pub url: String, pub object_name: String, pub access_type: String, pub time_created: Option<String>, pub time_expires: String }`.
  - `impl OciObjectStore`:
    - `pub fn par_create_url(&self) -> String` returning `format!("{}/n/{}/b/{}/p/", self.endpoint, rfc3986_encode(&self.namespace, true), rfc3986_encode(&self.bucket, true))`.
    - `pub async fn create_par(&self, object_path: &str, access_type: OciParAccessType, expires_in_secs: u64, now_unix: i64, name: Option<&str>) -> Result<OciParResult, StorageError>`:
      1. Validate `self.credentials.is_some()` (fail closed with `StorageError::InvalidInput` if no Cavage credentials).
      2. Validate `validate_expires_in_secs(expires_in_secs)` (`1..=604_800`) and non-empty normalized `object_path` (rejecting `..` segments via existing path normalization).
      3. Format `timeExpires` as RFC 3339 UTC (`YYYY-MM-DDTHH:MM:SSZ`) for `now_unix + expires_in_secs`, default `name` to `format!("vtb-par-{now_unix}-{seq}")`.
      4. Issue `self.send_json_post(&url, &payload, None, &[]).await` with `{"name", "objectName", "accessType", "timeExpires"}` signed with existing Cavage RSA-SHA256 `apply_signing`.
      5. Require HTTP `200`/`201`, parse JSON response (`id`, `name`, `accessUri`, `objectName`, `accessType`, optional `timeCreated`, `timeExpires`), verify `accessUri.starts_with("/p/")` and contains no whitespace/control characters, and construct `url = format!("{}{}", self.endpoint, access_uri)`.
  - Standalone helper `pub async fn create_oci_par(namespace: &str, bucket: &str, region: &str, endpoint: Option<&str>, credentials: &OciCavageCredentials, object_path: &str, access_type: OciParAccessType, expires_in_secs: u64, now_unix: i64, name: Option<&str>, allow_http: bool, tls_profile: TlsProfile, timeouts: HttpTimeoutConfig) -> Result<OciParResult, StorageError>`.
- **Rust Engine (`crates/vertebra-storage/src/store/engine.rs`)**:
  - Add `oci_store: Option<Arc<OciObjectStore>>` to `ObjectStoreEngine` (initialized `None` in `from_store` / `with_store` and populated with `Some(Arc::clone(&store))` in both `BackendConfig::Oci` and `from_url_with_cache` `"oci"`).
  - Add `pub async fn create_oci_par(&self, object_path: &str, access_type: OciParAccessType, expires_in_secs: u64, now_unix: i64, name: Option<&str>) -> Result<OciParResult, StorageError>` delegating to `self.oci_store`.
- **PyO3 & Python (`crates/vertebra-storage/src/lib.rs`, `python/vertebra/storage/{__init__.py,signing.py,_sync.py,_async.py,_native.pyi}`)**:
  - Gate all PyO3 `#[pymethods]`, `#[pyfunction]` exports, and `#[pymodule]` registrations strictly under `#[cfg(feature = "pyo3")]` so `--no-default-features` compiles with zero `pyo3` symbols.
  - Pin exact PyO3 `#[pyo3(signature = ...)]` matching `python/vertebra/storage/_native.pyi` 1:1 (returning the 8-tuple `(url, id, name, access_uri, object_name, access_type, time_created, time_expires)` of type `tuple[str, str, str, str, str, str, str | None, str]`, and registering `create_oci_par` / `create_oci_par_async` in `_native.pyi::__all__`):
    - `SyncObjectStore.create_oci_par(self, object_path: str, *, access_type: str = "ObjectRead", expires_in_secs: int = 3600, timestamp: int | None = None, name: str | None = None) -> tuple[str, str, str, str, str, str, str | None, str]`
    - `AsyncObjectStore.create_oci_par(self, object_path: str, *, access_type: str = "ObjectRead", expires_in_secs: int = 3600, timestamp: int | None = None, name: str | None = None) -> TaskAwaitable`
    - `create_oci_par(namespace: str, bucket: str, region: str, tenancy_ocid: str, user_ocid: str, fingerprint: str, private_key_pem: str, object_path: str, *, access_type: str = "ObjectRead", expires_in_secs: int = 3600, timestamp: int | None = None, name: str | None = None, endpoint: str | None = None, allow_http: bool = False, tls_profile: str = "compatible") -> tuple[str, str, str, str, str, str, str | None, str]`
    - `create_oci_par_async(namespace: str, bucket: str, region: str, tenancy_ocid: str, user_ocid: str, fingerprint: str, private_key_pem: str, object_path: str, *, access_type: str = "ObjectRead", expires_in_secs: int = 3600, timestamp: int | None = None, name: str | None = None, endpoint: str | None = None, allow_http: bool = False, tls_profile: str = "compatible") -> TaskAwaitable`
  - Define frozen `OciParResult(msgspec.Struct, frozen=True, gc=False, kw_only=True)` in `python/vertebra/storage/signing.py` (with fields `url`, `id`, `name`, `access_uri`, `object_name`, `access_type`, `time_created: str | None = None`, `time_expires`, re-exported in `__init__.py`).
  - Add `oci_dynamic_par: bool = False` to `SigningConfig`, derive it in `derive_signing_from_config(OCIConfig)` whenever Cavage credentials (`tenancy_ocid`, `user_ocid`, `fingerprint`, and `private_key_pem`/`private_key_path`) are set without static `par_token`/`par_url_prefix`.
  - Add `SyncObjectStore.create_oci_par(path, *, access_type="ObjectRead", expires_in_secs=3600, timestamp=None, name=None) -> OciParResult` (`_sync.py`) and `async def create_oci_par(...) -> OciParResult` (`_async.py`).
  - Update `ObjectStoreSigner.presign` and `presign_async` so `provider == "oci"` uses existing zero-I/O `sign_oci_par_url` when `par_token`/`par_url_prefix` is configured, and otherwise calls `self._store._require_native().create_oci_par(...)` (awaiting it in `presign_async`) mapping `GET`/`HEAD` -> `"ObjectRead"` and `PUT`/`POST` -> `"ObjectWrite"`.
- **Documentation Sync**:
  - Update `.agents/bundles/knowledge/domains/storage/object-storage.md` (truth block + Rust Engine & Signing + Python Facade sections), `docs/usage/storage.md`, and `docs/usage/storage-auth-and-signing.md` in present tense covering S3 STS `session_token`, Azure Entra ID User Delegation SAS, and OCI dynamic PARs.

## Edge Cases & Error Semantics

| Edge Case | Expected Behavior |
| --- | --- |
| `create_oci_par` called on non-OCI store (`s3://`, `memory://`) | Fails closed with `StorageError::InvalidInput` (`ValueError` in Python). |
| `create_oci_par` called on OCI store without Cavage credentials | Fails closed before sending HTTP request (`OCI Cavage credentials are required to create dynamic PARs`). |
| `expires_in_secs == 0` or `> 604_800` | Fails closed via `validate_expires_in_secs` before any HTTP request. |
| OCI API returns `401`/`403`/`404`/`500` | Maps cleanly to `StorageError` including HTTP status without leaking `private_key_pem`. |
| Mock/server returns malicious `accessUri` (`"https://evil.example/..."` or `"/n/..."`) | Rejected because `accessUri` must start with `"/p/"` and contain no scheme/host or control chars. |
| `OCIConfig` has BOTH static `par_token` AND Cavage credentials | Static `par_token` remains zero-I/O for `presign_get`/`presign_put`, while explicit `store.create_oci_par(...)` still issues a dynamic object-scoped PAR via the retained `OciObjectStore`. |
| Unsupported HTTP method (for example `DELETE`) on dynamic OCI PAR presign | Fails closed with `ValueError` (`OciParAccessType::from_http_method` supports `GET`/`HEAD`/`PUT`/`POST`). |

## Public-Seam Test Blueprint

1. **Rust Pure-Rust Integration Tests (`crates/vertebra-storage/tests/it/oci.rs`, `--no-default-features`)**:
   - Local mock OCI HTTP server verifying `POST /n/{ns}/b/{bucket}/p/` carries valid `Authorization: Signature version="1",...`, `date`, `host`, `x-content-sha256`, `content-type: application/json`, `content-length`, and exact JSON fields (`name`, `objectName`, `accessType`, `timeExpires`).
   - Verify `ObjectStoreEngine::from_url` (`oci://...`) and `ObjectStoreEngine::new(BackendConfig::Oci { ... })` both retain `oci_store` and return `OciParResult` with full `{endpoint}/p/{tok}/n/{ns}/b/{bucket}/o/{key}` URL.
   - Verify negative cases: unauthenticated OCI store, non-OCI store, out-of-bounds expiry (`0`, `604_801`), non-`/p/` `accessUri` injection, and HTTP `403` error mapping.
2. **Python Unit Tests (`tests/unit/storage/test_signing.py`)**:
   - Local mock OCI server verifying `SyncObjectStore(OCIConfig(tenancy_ocid=..., user_ocid=..., fingerprint=..., private_key_pem=..., endpoint=...)).presign_get(...)`, `await AsyncObjectStore(...).presign_put(...)`, and explicit `create_oci_par(...) -> OciParResult`.
   - Assert `derive_signing_from_config(OCIConfig)` derives dynamic PAR signing when Cavage credentials are present and preserves static PAR behavior when `par_token`/`par_url_prefix` is present.

## Verification

Build the native extension once as a pre-step after Rust edits:

```bash
uv run --no-sync maturin develop --uv -m crates/vertebra-storage/Cargo.toml
```

Then run verification including `mypy.stubtest`:

```bash
cargo test -p vertebra-storage --no-default-features --test it -- oci_dynamic_par && uv run --no-sync python -m mypy.stubtest vertebra.storage._native && uv run --no-sync pytest tests/unit/storage/test_signing.py -k "oci" -q --tb=short && uv run --no-sync ruff check python/vertebra/storage tests/unit/storage/test_signing.py && make review-check
```

## Acceptance Criteria

- `ObjectStoreEngine` retains `Option<Arc<OciObjectStore>>` across both `new(BackendConfig::Oci)` and `from_url` (`oci://`) construction paths.
- `OciObjectStore::create_par` and `ObjectStoreEngine::create_oci_par` create object-scoped, time-bounded PARs over Cavage RSA-SHA256 signing and compile/pass tests under `--no-default-features`.
- All new PyO3 exports are gated under `#[cfg(feature = "pyo3")]`, return the 8-tuple including `time_created: str | None`, and pass `mypy.stubtest vertebra.storage._native` after `maturin develop`.
- Python `SyncObjectStore.create_oci_par`, `AsyncObjectStore.create_oci_par`, `OciParResult`, `SigningConfig`, `derive_signing_from_config`, `ObjectStoreSigner`, and `_native.pyi` support dynamic OCI PARs synchronously and asynchronously without blocking the event loop.
- OKF `object-storage.md`, `docs/usage/storage.md`, and `docs/usage/storage-auth-and-signing.md` document all `ch06` signing capabilities in present tense and pass validation.

## Notes & Discoveries

- `OciObjectStore::send_json_post` already serializes JSON, computes `x-content-sha256` and `content-length`, and signs with the cached RSA key via `apply_signing`; `create_par` reuses it directly with zero duplicated crypto code.

[^ch06-spec]: `.agents/bundles/specs/vdp-stacked-prs/chapters/ch06-storage-enterprise-signing/spec.md` — Chapter 06 specification.
[^storage-oci]: `crates/vertebra-storage/src/oci.rs::OciObjectStore` — `OciObjectStore` `send_json_post` and `apply_signing` Cavage signer.
[^storage-engine]: `crates/vertebra-storage/src/store/engine.rs::ObjectStoreEngine` — `ObjectStoreEngine` OCI backend construction.
[^storage-lib]: `crates/vertebra-storage/src/lib.rs` — PyO3 `SyncObjectStore`, `AsyncObjectStore`, and OCI PAR bindings.
[^py-signing]: `python/vertebra/storage/signing.py::ObjectStoreSigner` — Python `SigningConfig`, `derive_signing_from_config`, and `ObjectStoreSigner`.
[^py-sync]: `python/vertebra/storage/_sync.py` — `SyncObjectStore` facade methods.
[^py-async]: `python/vertebra/storage/_async.py` — `AsyncObjectStore` facade methods.
[^okf-storage]: `.agents/bundles/knowledge/domains/storage/object-storage.md` — OKF object storage, streaming, and presigning chapter.
[^docs-storage]: `docs/usage/storage.md` — User guide for `vertebra.storage`.
[^docs-storage-signing]: `docs/usage/storage-auth-and-signing.md` — User guide for storage auth and presigned URLs.
