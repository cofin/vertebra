---
type: Task
id: "ch07:t08"
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Wire tls_profile into vertebra-storage configs and HTTP connector (#486)"
description: "Accept tls_profile across remote Python storage configs and apply TlsProfile rustls ClientConfig in object_store HttpConnector builders."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch07:t04"
read_set:
  - "src/rs/vertebra-storage/Cargo.toml:18-40"
  - "src/rs/vertebra-storage/src/store/config.rs:82-128"
  - "src/rs/vertebra-storage/src/store/config.rs:345-410"
  - "src/rs/vertebra-storage/src/store/engine.rs:150-260"
  - "src/rs/vertebra-storage/src/store/engine.rs:323-780"
  - "src/py/vertebra/storage/config.py:62-180"
  - "src/py/vertebra/storage/config.py:181-575"
files:
  - src/rs/vertebra-storage/Cargo.toml
  - src/rs/vertebra-storage/src/store/config.rs
  - src/rs/vertebra-storage/src/store/engine.rs
  - src/py/vertebra/storage/config.py
tests:
  - src/rs/vertebra-storage/tests/it/engine.rs
  - src/py/tests/unit/storage/test_multicloud_storage.py
estimated_loc: 180
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 376eb7ec5
sources:
  - id: storage-config-rs
    resource: repo:src/rs/vertebra-storage/src/store/config.rs::build_http_client_options
    title: "Object storage HTTP client options and connector"
  - id: core-tls-rs
    resource: repo:src/rs/vertebra-core/src/tls.rs::TlsProfile
    title: "Shared TlsProfile rustls builder"
tags:
  - storage
  - tls
  - object-store
completed_at: 2026-12-16T20:14:18Z
blocked_reason: null
---

# Task ch07:t08 — Wire tls_profile into vertebra-storage configs and HTTP connector (#486)

## Objective & Scope Boundary

Add `tls_profile` (`"compatible"` | `"strict"`) across remote Python storage config classes (`S3Config`, `GCSConfig`, `AzureConfig`, `R2Config`, `OCIConfig`, `HTTPConfig`) and apply `TlsProfile` inside `vertebra-storage` (`store/config.rs`[^storage-config-rs] and `store/engine.rs`). Covers the `vertebra-storage` portion of GitHub issue `#486`.

## Bounded Read Manifest

- `src/rs/vertebra-storage/Cargo.toml:18-40` (`[dependencies]`, `vertebra-core` features)
- `src/rs/vertebra-storage/src/store/config.rs:82-128` (`GcsKmsHttpConnector`)
- `src/rs/vertebra-storage/src/store/config.rs:345-410` (`build_http_client_options`, `BackendConfig`)
- `src/rs/vertebra-storage/src/store/engine.rs:150-260` (`ObjectStoreEngine::new` S3/GCS match arms)
- `src/rs/vertebra-storage/src/store/engine.rs:323-780` (Azure/OCI/R2/HTTP match arms and `ObjectStoreEngine::from_url_with_cache`)
- `src/py/vertebra/storage/config.py:62-180` (`S3Config`, `GCSConfig`)
- `src/py/vertebra/storage/config.py:181-575` (`AzureConfig`, `OCIConfig`, `R2Config`, `HTTPConfig`)

## Contracts & Edge Cases

- **Manifest (`src/rs/vertebra-storage/Cargo.toml`)**: Enable `"rustls-provider"` on `vertebra-core` and add `rustls = { workspace = true }`, `rustls-pemfile = { workspace = true }`, and `webpki-root-certs = { workspace = true }` under `[dependencies]`.
- Add `tls_profile: Literal["compatible", "strict"] = "compatible"` to `S3Config`, `GCSConfig`, `AzureConfig`, `R2Config`, `OCIConfig`, and `HTTPConfig` in `src/py/vertebra/storage/config.py`, normalizing/validating in `__post_init__` (rejecting `tls_profile="strict"` with `allow_http=True` or `http://` endpoints) and emitting `opts["tls_profile"] = self.tls_profile` in `to_url_and_options()`.
- In `ObjectStoreEngine::from_url_with_cache` (`src/rs/vertebra-storage/src/store/engine.rs:489-780`), parse `opts.get("tls_profile")` via `vertebra_core::TlsProfile::parse` (defaulting to `Compatible`), store `tls_profile: TlsProfile` on remote `BackendConfig` variants in `store/config.rs` (updating `BackendConfig` test struct literals accordingly), and reject `Strict` when `allow_http` is enabled or the endpoint uses `http://`.
- Build a custom `object_store::client::HttpConnector` (`TlsProfileConnector`, wrapped around or combined with `GcsKmsHttpConnector`) that builds a `reqwest::Client` using `TlsProfile::Strict` `rustls::ClientConfig` with `webpki-root-certs` (preserving `ClientOptions` proxy, timeouts, and headers) and attach it to S3, GCS, Azure, R2, OCI, and HTTP store builders in `store/engine.rs`.

## Test Matrix

- Extend `src/rs/vertebra-storage/tests/it/engine.rs` and `src/py/tests/unit/storage/test_multicloud_storage.py` with `@pytest.mark.parametrize`:
  - Valid `"compatible"` and `"strict"` normalization across remote storage configs.
  - Rejection of `tls_profile="strict"` paired with `allow_http=True` or `http://` URLs and invalid `tls_profile` strings.
  - `TlsProfile::Strict` connector construction and TLS 1.2 rejection against a local test endpoint.

## Verification

```bash
make dev-ext EXT=storage && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-storage && uv run --no-sync ruff check src/py/vertebra/storage/config.py src/py/tests/unit/storage/test_multicloud_storage.py && uv run --no-sync mypy src/py/vertebra/storage/config.py src/py/tests/unit/storage/test_multicloud_storage.py && uv run --no-sync pytest src/py/tests/unit/storage/test_multicloud_storage.py -q --tb=short
```

## Acceptance Criteria

- All remote storage backends validate and apply `tls_profile` (`Refs #486`).

## Notes & Discoveries

- `OciObjectStore` (`src/rs/vertebra-storage/src/oci.rs`), GCS JSON `objects.compose` (`src/rs/vertebra-storage/src/store/gcs_compose.rs`), and IAM `signBlob` (`src/rs/vertebra-storage/src/signing.rs`) use static `reqwest::Client` pools directly rather than `object_store::client::HttpConnector` (`TlsProfileConnector`) and were outside `ch07:t08` declared `files:`. `BackendConfig::Oci` still stores `tls_profile` and rejects `Strict` with `http://` endpoints, and this boundary is recorded in `.agents/bundles/knowledge/domains/storage/object-storage-limitations.md`.
- `object_store 0.13.2` depends on `reqwest 0.12` while `vertebra-storage` uses workspace `reqwest 0.13`, so `TlsProfileConnector` wraps the `TlsProfile::Strict` `reqwest::Client` in a `StrictReqwestService` adapter implementing `object_store::client::HttpService` (adding workspace `http-body-util` and `hyper` to `src/rs/vertebra-storage/Cargo.toml`).
- Emitting `opts["tls_profile"] = self.tls_profile` unconditionally in `HTTPConfig.to_url_and_options()` causes `src/py/tests/unit/storage/test_storage_core_and_ranges.py::test_http_config_encodes_headers_under_json_headers_option` (lines 543 and 550, outside `ch07:t08` declared `tests:`) to fail on `assert empty_opts == {}` and `assert list(opts) == ["headers"]`.

