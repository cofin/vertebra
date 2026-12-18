---
type: Task
id: "ch10:t16"
chapter_id: ch10-framework-server-security-storage
title: "Add configurable request_timeout_seconds and connect_timeout_seconds on object stores (#525)"
description: "Expose request_timeout_seconds and connect_timeout_seconds on Rust BackendConfig/build_http_client_options and Python remote storage configs while preserving 300s and 10s defaults."
worksheet_format: full
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-storage/src/store/config.rs:345-440"
  - "src/rs/vertebra-storage/src/store/engine.rs:600-775"
  - "src/py/vertebra/storage/config.py:62-220"
  - "src/rs/vertebra-storage/tests/it/engine.rs:1-120"
  - "src/py/tests/unit/storage/test_multicloud_storage.py:1-140"
files:
  - src/rs/vertebra-storage/src/store/config.rs
  - src/rs/vertebra-storage/src/store/engine.rs
  - src/py/vertebra/storage/config.py
tests:
  - src/rs/vertebra-storage/tests/it/engine.rs
  - src/py/tests/unit/storage/test_multicloud_storage.py
estimated_loc: 155
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ca739c62e
sources:
  - id: storage-config-rs
    resource: "repo:src/rs/vertebra-storage/src/store/config.rs::build_http_client_options"
    title: "Object storage ClientOptions timeout configuration"
  - id: storage-engine-rs
    resource: "repo:src/rs/vertebra-storage/src/store/engine.rs::ObjectStoreEngine"
    title: "ObjectStoreEngine from_url option parsing"
  - id: storage-config-py
    resource: "repo:src/py/vertebra/storage/config.py::S3Config"
    title: "Python remote storage config structs"
tags:
  - storage
  - rust
  - python
  - timeouts
  - issue-525
completed_at: 2026-12-17T00:56:37Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve GitHub issue `#525` by exposing configurable `request_timeout_seconds` and `connect_timeout_seconds` on Rust `ObjectStoreEngine` (`store/config.rs`, `store/engine.rs`) and Python remote storage configs (`S3Config`, `GCSConfig`, `AzureConfig`, `R2Config`, `OCIConfig`, `HTTPConfig` in `storage/config.py`), preserving the `300s` request and `10s` connect defaults when omitted[^storage-config-rs][^storage-engine-rs][^storage-config-py].

Scope boundaries:
- Do not modify `rename_with_options` or `create_multipart` (owned by `ch10:t17`).
- Do not edit `object-storage-limitations.md` (`ch12` owns shared knowledge chapters; record the update note for `ch12`).
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/rs/vertebra-storage/src/store/config.rs:345-440` — `build_http_client_options` and `BackendConfig`[^storage-config-rs]
- `src/rs/vertebra-storage/src/store/engine.rs:600-775` — `ObjectStoreEngine::from_url` and `new`[^storage-engine-rs]
- `src/py/vertebra/storage/config.py:62-220` — `S3Config`, `GCSConfig`, and sibling remote configs[^storage-config-py]
- `src/rs/vertebra-storage/tests/it/engine.rs:1-120` — Rust engine integration tests
- `src/py/tests/unit/storage/test_multicloud_storage.py:1-140` — Python storage config tests

## Symbol & Signature Contracts

1. **`src/rs/vertebra-storage/src/store/config.rs`**:
   - Define `pub const DEFAULT_REQUEST_TIMEOUT_SECONDS: f64 = 300.0;` and `pub const DEFAULT_CONNECT_TIMEOUT_SECONDS: f64 = 10.0;`.
   - Define `#[derive(Clone, Copy, Debug, Default)] pub struct HttpTimeoutConfig { pub request_timeout: Option<Duration>, pub connect_timeout: Option<Duration> }`.
   - Update `build_http_client_options` to accept `timeouts: HttpTimeoutConfig` (or equivalent parameter), applying `timeouts.connect_timeout.unwrap_or(Duration::from_secs(10))` and `timeouts.request_timeout.unwrap_or(Duration::from_secs(300))`.
   - Add `parse_timeout_options(opts: &HashMap<String, String>) -> Result<HttpTimeoutConfig, StorageError>` rejecting non-finite, `<= 0.0`, or unparseable `request_timeout_seconds` / `connect_timeout_seconds` values with `StorageError::InvalidInput`.
2. **`src/rs/vertebra-storage/src/store/engine.rs`**:
   - Thread `HttpTimeoutConfig` from `from_url` options (`request_timeout_seconds`, `connect_timeout_seconds`) through `BackendConfig` / `ObjectStoreEngine::new` into `build_http_client_options` for `S3`, `Gcs`, `Azure`, `Http`, `Oci` (`OciObjectStore` / `gcs_compose` client where applicable).
3. **`src/py/vertebra/storage/config.py`**:
   - Add `request_timeout_seconds: float | None = None` and `connect_timeout_seconds: float | None = None` to `S3Config`, `GCSConfig`, `AzureConfig`, `R2Config`, `OCIConfig`, and `HTTPConfig`.
   - Validate positive finite numbers when set (`ValueError` on `bool`, `<= 0`, `nan`, `inf`) and emit `"request_timeout_seconds"` / `"connect_timeout_seconds"` strings in `to_url_and_options()`.

## Edge Cases & Error Semantics

- **Invalid timeouts**: Negative, zero, `NaN`, `inf`, or boolean timeout values must fail eagerly in both Python config construction and Rust `ObjectStoreEngine::from_url` with `ValueError` / `StorageError::InvalidInput`.
- **Slow-server enforcement**: Against a local loopback HTTP server that stalls beyond `request_timeout_seconds=0.1`, `HttpStore` / `S3` / `GCS` requests time out within ~100ms instead of hanging for 300s.

## Public-Seam Test Blueprint

- **`src/rs/vertebra-storage/tests/it/engine.rs`**:
  - Verify `parse_timeout_options` / `build_http_client_options` defaults (`300s` / `10s`), custom values, invalid input rejection, and a real loopback stalling HTTP server timing out promptly with `request_timeout_seconds=0.1`.
- **`src/py/tests/unit/storage/test_multicloud_storage.py`**:
  - `@pytest.mark.parametrize` test across `S3Config`, `GCSConfig`, `AzureConfig`, `R2Config`, `OCIConfig`, and `HTTPConfig` verifying `request_timeout_seconds` / `connect_timeout_seconds` serialization, validation, and runtime propagation to `SyncObjectStore` / `AsyncObjectStore`.

## Verification

- `(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-storage --all-targets -- -D warnings)`
- `make dev-ext EXT=storage`
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-storage`
- `uv run --no-sync ruff check src/py/vertebra/storage/config.py src/py/tests/unit/storage/test_multicloud_storage.py && uv run --no-sync mypy src/py/vertebra/storage/config.py`
- `uv run --no-sync pytest src/py/tests/unit/storage/test_multicloud_storage.py -q --tb=short`

## Acceptance Criteria

- Custom `request_timeout_seconds` and `connect_timeout_seconds` propagate from Python configs and store URL options into the underlying `object_store` HTTP client.
- Omitting either option preserves `300s` request and `10s` connect defaults.
- Rust Clippy, `cargo test -p vertebra-storage`, Ruff, Mypy, and `test_multicloud_storage.py` pass.

## Notes & Discoveries

- Note for `ch12` (`#529`): Update `.agents/bundles/knowledge/domains/storage/object-storage-limitations.md` line 77 (`Pooled storage HTTP clients apply a 300 s total request timeout`) once this task lands.
- `build_retry_config` in `src/rs/vertebra-storage/src/store/config.rs` caps `object_store::RetryConfig::retry_timeout` at `0.8 * request_timeout` when `request_timeout_seconds` is explicitly configured so timed-out idempotent requests fail promptly instead of retrying for up to 180s.
- Caveat: `OciObjectStore` (`src/rs/vertebra-storage/src/oci.rs`) and `GcsComposeContext` (`src/rs/vertebra-storage/src/store/gcs_compose.rs`) use process-wide static `LazyLock<reqwest::Client>` pools with fixed `300s`/`10s` timeouts and were left untouched (outside `ch10:t16` owned files). Timeout options on `oci://` and `gs://` URLs are still validated eagerly in `ObjectStoreEngine::from_url`, and `gs://` applies custom timeouts to all `object_store` operations.
- Caveat: `src/rs/vertebra-storage/src/store/mod.rs` was left untouched (outside `ch10:t16` owned files); `HttpTimeoutConfig` is `pub` in `store/config.rs` and external callers constructing `BackendConfig` variants directly use `timeouts: Default::default()`.
