---
type: Task
id: "ch10:t19"
chapter_id: ch10-framework-server-security-storage
title: "Verify expected_sha256 on get_range in Rust ObjectStoreEngine and PyO3 _storage (#528)"
description: "Add expected_sha256 validation to ObjectStoreEngine::get_range_verified, expose expected_sha256 on PyO3 SyncObjectStore/AsyncObjectStore get_range, and update _storage.pyi."
worksheet_format: full
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch10:t17"
  - "ch10:t18"
read_set:
  - "src/rs/vertebra-storage/src/store/engine.rs:1379-1445"
  - "src/rs/vertebra-storage/src/lib.rs:940-965"
  - "src/rs/vertebra-storage/src/lib.rs:1334-1350"
  - "src/py/vertebra/_storage.pyi:185-192"
  - "src/py/vertebra/_storage.pyi:285-292"
  - "src/rs/vertebra-storage/tests/it/engine.rs:1-140"
files:
  - src/rs/vertebra-storage/src/store/engine.rs
  - src/rs/vertebra-storage/src/lib.rs
  - src/py/vertebra/_storage.pyi
tests:
  - src/rs/vertebra-storage/tests/it/engine.rs
estimated_loc: 115
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ca739c62e
sources:
  - id: storage-engine-rs
    resource: "repo:src/rs/vertebra-storage/src/store/engine.rs::ObjectStoreEngine.get_range"
    title: "ObjectStoreEngine range read and digest verification"
  - id: storage-lib-rs
    resource: "repo:src/rs/vertebra-storage/src/lib.rs"
    title: "PyO3 SyncObjectStore and AsyncObjectStore get_range bindings"
  - id: storage-stub
    resource: "repo:src/py/vertebra/_storage.pyi"
    title: "Type stub for vertebra._storage"
tags:
  - storage
  - rust
  - pyo3
  - checksums
  - issue-528
completed_at: 2026-12-17T01:08:47Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve the Rust and PyO3 FFI portion of GitHub issue `#528` by validating optional `expected_sha256` digests on `get_range` in `ObjectStoreEngine`, exposing `expected_sha256=None` on PyO3 `SyncObjectStore.get_range` and `AsyncObjectStore.get_range`, and updating `src/py/vertebra/_storage.pyi`[^storage-engine-rs][^storage-lib-rs][^storage-stub].

Scope boundaries:
- Do not modify Python wrapper facades `_sync.py` / `_async.py` (owned by `ch10:t20`).

## Bounded Read Manifest

- `src/rs/vertebra-storage/src/store/engine.rs:1379-1445` — `get_verified` and `get_range`[^storage-engine-rs]
- `src/rs/vertebra-storage/src/lib.rs:940-965`, `1334-1350` — PyO3 `SyncObjectStore::get_range` and `AsyncObjectStore::get_range`[^storage-lib-rs]
- `src/py/vertebra/_storage.pyi:185-192`, `285-292` — `SyncObjectStore.get_range` and `AsyncObjectStore.get_range` stub signatures[^storage-stub]
- `src/rs/vertebra-storage/tests/it/engine.rs:1-140` — Rust engine tests

## Symbol & Signature Contracts

1. **`src/rs/vertebra-storage/src/store/engine.rs`**:
   - Add `pub async fn get_range_verified(&self, path: &str, offset: u64, length: u64, expected_sha256: &str) -> Result<Bytes, StorageError>`:
     - Validate `expected_sha256` eagerly via `validate_expected_hex("expected_sha256", expected_sha256, 64)?` before issuing I/O.
     - Read range bytes via `self.get_range(path, offset, length).await?` (also supporting `length == 0`, verifying SHA-256 of empty `b""`).
     - Compute `hex::encode(Sha256::digest(&bytes))`; on mismatch, return `Err(StorageError::Integrity { path, algorithm: "sha256", expected, actual })`.
2. **`src/rs/vertebra-storage/src/lib.rs` & `src/py/vertebra/_storage.pyi`**:
   - Update `#[pyo3(signature = (path, offset, length, *, expected_sha256=None))]` on both `SyncObjectStore::get_range` and `AsyncObjectStore::get_range`.
   - When `expected_sha256` is `Some(expected)`, validate hex eagerly and call `get_range_verified`; otherwise call `get_range` (zero hashing overhead).
   - Update `get_range(self, path: str, offset: int, length: int, *, expected_sha256: str | None = None)` in `src/py/vertebra/_storage.pyi` for both `SyncObjectStore` and `AsyncObjectStore`.

## Edge Cases & Error Semantics

- **Malformed hex**: Non-64-char or non-hex `expected_sha256` fails immediately with `StorageError::InvalidInput` (`ValueError`) before touching the store.
- **Mismatch**: Digest mismatch maps through `to_py_err` to `vertebra.typing.IntegrityError`.
- **Zero-length range**: `get_range(..., offset, 0, expected_sha256=SHA256_EMPTY)` checks the object exists and validates against the SHA-256 of `b""`.

## Public-Seam Test Blueprint

- **`src/rs/vertebra-storage/tests/it/engine.rs`**:
  - Verify `get_range_verified` succeeds on matching byte-range SHA-256 (including zero-length range), fails with `StorageError::Integrity` on mismatch, and fails with `StorageError::InvalidInput` on malformed hex.

## Verification

- `(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-storage --all-targets -- -D warnings)`
- `make dev-ext EXT=storage`
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-storage`
- `uv run --no-sync python -m mypy.stubtest vertebra._storage`

## Acceptance Criteria

- Rust `get_range_verified` and PyO3 `get_range(..., expected_sha256=...)` verify byte-range SHA-256 digests and fail cleanly with `IntegrityError` / `ValueError`.
- `make dev-ext EXT=storage`, Clippy, `cargo test -p vertebra-storage`, and `_storage` `stubtest` pass.

## Notes & Discoveries

- Keep Python wrapper facades `_sync.py` and `_async.py` untouched (`ch10:t20`).
