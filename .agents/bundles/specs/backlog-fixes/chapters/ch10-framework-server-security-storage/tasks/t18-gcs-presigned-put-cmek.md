---
type: Task
id: "ch10:t18"
chapter_id: ch10-framework-server-security-storage
title: "Include and sign CMEK header on presigned GCS PUT URLs (#527)"
description: "Include x-goog-encryption-kms-key-name in canonical headers and X-Goog-SignedHeaders when signing presigned GCS PUT URLs with kms_key_name configured."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-storage/src/signing.rs:494-688"
  - "src/rs/vertebra-storage/src/lib.rs:1529-1571"
  - "src/py/vertebra/_storage.pyi:350-465"
  - "src/py/vertebra/storage/signing.py:130-185"
  - "src/py/vertebra/storage/signing.py:512-582"
  - "src/rs/vertebra-storage/tests/it/signing.rs:1-140"
  - "src/py/tests/unit/storage/test_signing.py:1-140"
files:
  - src/rs/vertebra-storage/src/signing.rs
  - src/rs/vertebra-storage/src/lib.rs
  - src/py/vertebra/_storage.pyi
  - src/py/vertebra/storage/signing.py
tests:
  - src/rs/vertebra-storage/tests/it/signing.rs
  - src/py/tests/unit/storage/test_signing.py
estimated_loc: 155
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ca739c62e
sources:
  - id: signing-rs
    resource: "repo:src/rs/vertebra-storage/src/signing.rs::build_gcs_v4_canonical_request"
    title: "GCS V4 canonical request and URL assembly"
  - id: storage-lib-rs
    resource: "repo:src/rs/vertebra-storage/src/lib.rs::sign_gcs_v4_iam_url"
    title: "PyO3 GCS V4 signing entry points"
  - id: signing-py
    resource: "repo:src/py/vertebra/storage/signing.py::_ObjectStoreSigner"
    title: "Python SigningConfig and GCS presign driver"
tags:
  - storage
  - gcs
  - signing
  - cmek
  - issue-527
completed_at: 2026-12-17T00:55:13Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve GitHub issue `#527` so presigned GCS `PUT` URLs include and sign `x-goog-encryption-kms-key-name` in V4 canonical headers and `X-Goog-SignedHeaders` whenever `kms_key_name` is configured[^signing-rs][^storage-lib-rs][^signing-py].

Scope boundaries:
- Do not modify `get_range` or `engine.rs` (owned by `ch10:t16`, `ch10:t17`, `ch10:t19`).
- Do not edit `object-storage-limitations.md` (`ch12` owns shared knowledge chapters; record the update note for `ch12`).
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/rs/vertebra-storage/src/signing.rs:494-688` — `GcsSignConfig`, `build_gcs_v4_canonical_request`, `sign_gcs_v4_url`, and `verify_gcs_v4_url`[^signing-rs]
- `src/rs/vertebra-storage/src/lib.rs:1529-1571` — `sign_gcs_v4_iam_url`, `sign_gcs_v4_iam_url_async`, `build_gcs_v4_canonical_request`[^storage-lib-rs]
- `src/py/vertebra/_storage.pyi:350-465` — type stubs for `sign_gcs_v4_iam_url`, `sign_gcs_v4_iam_url_async`, `verify_gcs_v4_url`, and `build_gcs_v4_canonical_request`
- `src/py/vertebra/storage/signing.py:130-185`, `512-582` — `SigningConfig`, `_derive_signing_from_config`, `_sign_gcs_v4_iam*`[^signing-py]
- `src/rs/vertebra-storage/tests/it/signing.rs:1-140` — Rust presigned URL signing tests
- `src/py/tests/unit/storage/test_signing.py:1-140` — Python presigned URL signing tests

## Symbol & Signature Contracts

1. **`src/rs/vertebra-storage/src/signing.rs`**:
   - Add `pub kms_key_name: Option<String>` to `GcsSignConfig` (and optional `kms_key_name: Option<&str>` on `build_gcs_v4_canonical_request_with_headers` or `build_gcs_v4_canonical_request`, keeping existing 7-arg signature or optional parameter cleanly for internal callers).
   - Validate `kms_key_name` via `crate::store::validate_kms_key_name` when present.
   - When `method.trim().eq_ignore_ascii_case("PUT")` and `kms_key_name` is `Some(key)`:
     - Sort canonical headers lexicographically (`host:<host>\nx-goog-encryption-kms-key-name:<key>\n`) and set `X-Goog-SignedHeaders=host;x-goog-encryption-kms-key-name` (using `;` separator in query param and canonical request signed-headers line).
   - Update `verify_gcs_v4_url` / `GcsVerifyConfig` (optional `kms_key_name: Option<String>`) so offline verification validates signatures carrying `host;x-goog-encryption-kms-key-name`.
2. **`src/rs/vertebra-storage/src/lib.rs` & `src/py/vertebra/_storage.pyi`**:
   - Add optional `kms_key_name=None` keyword parameter to `sign_gcs_v4_iam_url`, `sign_gcs_v4_iam_url_async`, `build_gcs_v4_canonical_request`, and `verify_gcs_v4_url` in `lib.rs`, and update all four matching signatures in `src/py/vertebra/_storage.pyi` (lines 350, 363, 397, and 453) with `kms_key_name: str | None = None`.
3. **`src/py/vertebra/storage/signing.py`**:
   - Add `kms_key_name: str | None = None` on `SigningConfig`, populate it from `GCSConfig.kms_key_name` in `_derive_signing_from_config`, and forward it to `sign_gcs_v4_iam_url`, `sign_gcs_v4_iam_url_async`, and `verify_gcs_v4_url`.

## Edge Cases & Error Semantics

- **Method scoping**: Only `PUT` (not `GET`/`DELETE`/`HEAD`) binds `x-goog-encryption-kms-key-name` into canonical headers unless explicitly requested, keeping presigned `GET` URLs signed with `X-Goog-SignedHeaders=host`.
- **Invalid KMS key**: Malformed `kms_key_name` values fail validation eagerly with `InvalidInput` / `ValueError` instead of producing invalid canonical requests.

## Public-Seam Test Blueprint

- **`src/rs/vertebra-storage/tests/it/signing.rs`**:
  - Verify presigned GCS `PUT` URL with `kms_key_name` sets `X-Goog-SignedHeaders=host%3Bx-goog-encryption-kms-key-name`, computes matching `string_to_sign` with `x-goog-encryption-kms-key-name:<key>`, and passes `verify_gcs_v4_url`, while `GET` stays `X-Goog-SignedHeaders=host`.
- **`src/py/tests/unit/storage/test_signing.py`**:
  - Verify `SyncObjectStore` / `AsyncObjectStore` built from `GCSConfig(..., kms_key_name=...)` generates presigned `PUT` URLs signing `x-goog-encryption-kms-key-name` and passes `verify_presigned_url`.

## Verification

- `(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-storage --all-targets -- -D warnings)`
- `make dev-ext EXT=storage`
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-storage`
- `uv run --no-sync python -m mypy.stubtest vertebra._storage`
- `uv run --no-sync ruff check src/py/vertebra/storage/signing.py src/py/tests/unit/storage/test_signing.py && uv run --no-sync mypy src/py/vertebra/storage/signing.py`
- `uv run --no-sync pytest src/py/tests/unit/storage/test_signing.py -q --tb=short`

## Acceptance Criteria

- Presigned GCS `PUT` URLs include `x-goog-encryption-kms-key-name` in `X-Goog-SignedHeaders` and canonical signature calculation when `kms_key_name` is configured.
- Offline GCS V4 signature verification succeeds for signed CMEK `PUT` URLs and rejects tampered/missing key names.
- Rust Clippy, `cargo test -p vertebra-storage`, `_storage` `stubtest`, Ruff, Mypy, and `test_signing.py` pass.

## Notes & Discoveries

- Note for `ch12` (`#529`): Update `.agents/bundles/knowledge/domains/storage/object-storage-limitations.md` line 85 (`presigned PUT URLs do not embed x-goog-encryption-kms-key-name`) once this task lands.
- `crate::store::config::validate_kms_key_name` is `pub(super)` inside `store/config.rs` (owned by `ch10:t16`), so `src/rs/vertebra-storage/src/signing.rs` implements matching `validate_kms_key_name` validation locally to preserve disjoint write sets.
- `cargo fmt --all -- --check` was scoped to owned files (`rustfmt --edition 2024 --check src/rs/vertebra-storage/src/signing.rs src/rs/vertebra-storage/src/lib.rs src/rs/vertebra-storage/tests/it/signing.rs`) because `store/config.rs` had concurrent in-flight edits from `ch10:t16`.
