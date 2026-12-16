---
type: Task
id: "ch10:t17"
chapter_id: ch10-framework-server-security-storage
title: "Verify and harden rename_if_not_exists and create-only multipart behavior (#526)"
description: "Verify and harden existing LocalCreateOnlyUpload, MemoryCreateOnlyUpload (PutMode::Create), and rename_with_options conditional contracts across supported object_store backends and record exact provider parity for ch12."
worksheet_format: full
status: draft
state: pending
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch10:t16"
read_set:
  - "src/rs/vertebra-storage/src/store/engine.rs:1251-1355"
  - "src/rs/vertebra-storage/src/store/engine.rs:1605-1656"
  - "src/rs/vertebra-storage/src/store/multipart.rs:213-475"
  - "src/rs/vertebra-storage/tests/it/multipart.rs:1-120"
  - "src/py/tests/unit/storage/test_storage_bulk_checksums_and_backends.py:1-140"
files:
  - src/rs/vertebra-storage/src/store/engine.rs
  - src/rs/vertebra-storage/src/store/multipart.rs
tests:
  - src/rs/vertebra-storage/tests/it/multipart.rs
  - src/py/tests/unit/storage/test_storage_bulk_checksums_and_backends.py
estimated_loc: 140
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: storage-engine-rs
    resource: "repo:src/rs/vertebra-storage/src/store/engine.rs::ObjectStoreEngine"
    title: "rename_with_options and create_multipart"
  - id: storage-multipart-rs
    resource: "repo:src/rs/vertebra-storage/src/store/multipart.rs::LocalCreateOnlyUpload"
    title: "LocalCreateOnlyUpload and MemoryCreateOnlyUpload"
tags:
  - storage
  - rust
  - multipart
  - issue-526
---

## Objective & Scope Boundary

Resolve GitHub issue `#526` by verifying and hardening existing atomic `rename_with_options` (`rename(..., overwrite=False)`) and create-only multipart upload completion (`LocalCreateOnlyUpload`, `MemoryCreateOnlyUpload` with `object_store::PutMode::Create`) contracts in `store/engine.rs` and `store/multipart.rs`[^storage-engine-rs][^storage-multipart-rs].

Scope boundaries:
- Do not modify `signing.rs` or `lib.rs` (owned by `ch10:t18` and `ch10:t19`).
- Do not edit `object-storage-limitations.md` (`ch12` owns shared knowledge chapters; record exact provider parity notes for `ch12`).

## Bounded Read Manifest

- `src/rs/vertebra-storage/src/store/engine.rs:1251-1355`, `1605-1656` — `create_multipart` and `rename_with_options`[^storage-engine-rs]
- `src/rs/vertebra-storage/src/store/multipart.rs:213-475` — `LocalCreateOnlyUpload` and `MemoryCreateOnlyUpload` (`PutMode::Create`)[^storage-multipart-rs]
- `src/rs/vertebra-storage/tests/it/multipart.rs:1-120` — multipart upload integration tests
- `src/py/tests/unit/storage/test_storage_bulk_checksums_and_backends.py:1-140` — Python backend & conditional write tests

## Symbol & Signature Contracts

1. **`src/rs/vertebra-storage/src/store/engine.rs` & `multipart.rs`**:
   - Verify and harden `rename_with_options(from, to, if_not_exists=true, atomic_only)`:
     - On `file://`, `memory://`, and `oci://` (`supports_atomic_rename == true`), ensure `self.inner.rename_if_not_exists(&from_path, &to_path)` maps `AlreadyExists` / `Precondition` to `StorageError::AlreadyExists` while preserving both source and existing destination bytes.
     - On `s3://`, `r2://`, `gs://`, `az://`, `http://` (`supports_atomic_rename == false`), reject `atomic_only=true` cleanly with `StorageError::InvalidInput` and preserve destination on `if_not_exists=true` conflict without deleting source.
   - Verify and harden `create_multipart(..., if_not_exists=true)` on `file://` (`LocalCreateOnlyUpload`), `memory://` (`MemoryCreateOnlyUpload` using `object_store::PutMode::Create`), and remote stores: keep upfront `exists()` fail-closed conflict plus clean abort where `object_store 0.13.2` `PutMultipartOptions` carries no `PutMode`, and confirm exact provider parity notes for `ch12`.

## Edge Cases & Error Semantics

- **Concurrent create-only multipart race**: Two concurrent `create_multipart(..., if_not_exists=True)` uploads targeting the same new key on `file://` and `memory://` must allow exactly one `complete()` to succeed and fail the second with `AlreadyExists` (`FileExistsError`), leaving the winner's payload intact.
- **Conditional rename conflict**: `rename(src, existing_dst, overwrite=False)` must raise `FileExistsError` and preserve both `src` and `existing_dst`.

## Public-Seam Test Blueprint

- **`src/rs/vertebra-storage/tests/it/multipart.rs`**:
  - Verify `LocalCreateOnlyUpload` and `MemoryCreateOnlyUpload` single-winner atomic race (`tokio::join!` of two concurrent multipart completions) and `rename_with_options` `if_not_exists` conflict preservation.
- **`src/py/tests/unit/storage/test_storage_bulk_checksums_and_backends.py`**:
  - `@pytest.mark.parametrize` test across `memory://` and `file://` verifying `rename(..., overwrite=False)` conflict handling, `atomic_only=True` rejection on non-atomic schemes, and concurrent `open_writer(..., if_not_exists=True)` single-winner semantics.

## Verification

- `(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-storage --all-targets -- -D warnings)`
- `make dev-ext EXT=storage`
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-storage`
- `uv run --no-sync pytest src/py/tests/unit/storage/test_storage_bulk_checksums_and_backends.py -q --tb=short`

## Acceptance Criteria

- Atomic `rename(..., overwrite=False)` and create-only multipart (`if_not_exists=True`) enforce conflict handling and preserve existing objects across Rust and Python storage tests.
- Exact provider behavior parity is documented for `ch12` limitation sync.
- Clippy, `cargo test -p vertebra-storage`, and Python storage tests pass.

## Notes & Discoveries

- Note for `ch12` (`#529`): Sync `.agents/bundles/knowledge/domains/storage/object-storage-limitations.md` lines 75–76 and 84 with the verified `object_store 0.13.2` provider matrix for `rename_if_not_exists` and create-only multipart completion (`LocalCreateOnlyUpload` / `MemoryCreateOnlyUpload` with `PutMode::Create`).
