---
type: Task
id: "ch04:t11"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "Unify ObjectStoreEngine runtime and add local/memory sync fast paths"
description: "Delete STORAGE_RUNTIME to share vertebra_core::py_async runtime, execute sync file:// reads GIL-released on the calling thread, and run default memory:// puts in one native pass."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04:t06"
  - "ch04:t10"
  - "ch04:t09"
read_set:
  - "src/rs/vertebra-storage/src/store/engine.rs:35-95"
  - "src/rs/vertebra-storage/src/store/engine.rs:125-175"
  - "src/rs/vertebra-storage/src/store/engine.rs:825-935"
  - "src/rs/vertebra-storage/src/store/error.rs:1-65"
  - "src/rs/vertebra-storage/src/lib.rs:55-95"
  - "src/rs/vertebra-storage/src/lib.rs:775-820"
  - "src/rs/vertebra-storage/src/lib.rs:930-990"
  - "src/py/tests/unit/storage/test_storage_bulk_checksums_and_backends.py:1-140"
files:
  - src/rs/vertebra-storage/src/store/engine.rs
  - src/rs/vertebra-storage/src/lib.rs
tests:
  - src/py/tests/unit/storage/test_storage_bulk_checksums_and_backends.py
estimated_loc: 215
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: storage-engine
    resource: "repo:src/rs/vertebra-storage/src/store/engine.rs::ObjectStoreEngine"
    title: "Rust object storage runtime and local/memory backends"
  - id: storage-lib
    resource: "repo:src/rs/vertebra-storage/src/lib.rs::PySyncObjectStore"
    title: "PyO3 sync and async object store bindings"
tags:
  - storage
  - tokio
  - performance
---

# ch04:t11 — Unify `ObjectStoreEngine` Runtime and Add Local/Memory Sync Fast Paths

## Objective & Scope Boundary

Remove the duplicate `STORAGE_RUNTIME` Tokio thread pool in `vertebra-storage/src/store/engine.rs` by delegating to `vertebra_core::py_async`[^storage-engine][^storage-lib]. Add calling-thread GIL-released local filesystem reads (`try_get_local_sync`, `try_get_range_local_sync`) matching `try_get_memory_sync`/`try_get_range_memory_sync` signatures, fast-path default `memory://` puts in `PySyncObjectStore::put` guarded across all ten conditional/metadata/integrity options so checksums and preconditions are never skipped, and execute the serialized `make dev-ext EXT=storage` rebuild checkpoint.

## Bounded Read Manifest

- `src/rs/vertebra-storage/src/store/engine.rs:35-95` — `STORAGE_RUNTIME`, `runtime_handle()`, `block_on_storage()`.
- `src/rs/vertebra-storage/src/store/engine.rs:125-175` — `ObjectStoreEngine` struct fields (`inner`, `local_fs: Option<Arc<LocalFileSystem>>`, `scheme`).
- `src/rs/vertebra-storage/src/store/engine.rs:825-935` — `try_put_memory_sync`, `try_get_range_memory_sync`, `try_get_memory_sync`.
- `src/rs/vertebra-storage/src/store/error.rs:1-65` — `StorageError` variants (`ObjectStore(object_store::Error::NotFound { .. })`, `Io`, `InvalidInput`).
- `src/rs/vertebra-storage/src/lib.rs:55-95` — `to_py_err` error mapping.
- `src/rs/vertebra-storage/src/lib.rs:775-820` — `PySyncObjectStore::put` arguments and `PutConditionalOptions`.
- `src/rs/vertebra-storage/src/lib.rs:930-990` — `PySyncObjectStore::get` and `get_range`.
- `src/py/tests/unit/storage/test_storage_bulk_checksums_and_backends.py:1-140` — sync/async local, memory, and checksum backend tests.

## Contracts & Edge Cases

- **Single Tokio runtime (`engine.rs`)**:
  - Delete `static STORAGE_RUNTIME: LazyLock<tokio::runtime::Runtime>` and its builder.
  - Delegate `pub fn runtime_handle() -> &'static tokio::runtime::Handle` directly to `vertebra_core::py_async::runtime_handle()` and `pub fn block_on_storage<F>(future: F) -> F::Output` to `vertebra_core::py_async::block_on_runtime(future)`.
- **Calling-thread GIL-released local reads (`engine.rs`, `lib.rs`)**:
  - Add `pub fn try_get_local_sync(&self, path: &str) -> Option<Result<Bytes, StorageError>>`: return `None` when `self.local_fs` is `None`; otherwise validate `let location = match validate_object_path(path) { Ok(loc) => loc, Err(err) => return Some(Err(err)) };`, resolve `local_fs.path_to_filesystem(&location)`, and run `std::fs::read(&fs_path)` mapping `std::io::ErrorKind::NotFound` to `StorageError::ObjectStore(object_store::Error::NotFound { path: location.to_string(), source: err.into() })` and other errors to `StorageError::Io(err)`.
  - Add `pub fn try_get_range_local_sync(&self, path: &str, offset: u64, length: u64) -> Option<Result<Bytes, StorageError>>`: return `None` when `self.local_fs` is `None` or `length == 0`; compute `let end = offset.checked_add(length)?;`, validate `validate_object_path(path)`, resolve `local_fs.path_to_filesystem(&location)`, open `std::fs::File`, check file length (`offset > file_len` returning the `InvalidRange` / `object_store::Error::Generic` matching `LocalFileSystem::get_range`), clamp `end` to `file_len`, seek to `offset`, and read exact bytes into `Bytes`.
  - In `PySyncObjectStore::get` (`src/rs/vertebra-storage/src/lib.rs:931`), when `expected_sha256.is_none()`, try `self.engine.try_get_memory_sync(path)` first, then `py.detach(|| self.engine.try_get_local_sync(path))`, before falling back to `run_sync(py, fetch_bytes(...))`.
  - In `PySyncObjectStore::get_range` (`src/rs/vertebra-storage/src/lib.rs:975`), try `self.engine.try_get_range_memory_sync(path, offset, length)` first, then `py.detach(|| self.engine.try_get_range_local_sync(path, offset, length))`, before falling back to `run_sync(py, self.engine.get_range(path, offset, length))`.
- **Single native `memory://` put (`engine.rs`, `lib.rs`)**:
  - Add `pub fn is_memory(&self) -> bool { self.scheme == "memory" }` on `ObjectStoreEngine` (or return `Result<Result<StoredObjectMeta, StorageError>, Bytes>` from `try_put_memory_sync` so `payload` is returned without cloning on fallback).
  - In `PySyncObjectStore::put` (`src/rs/vertebra-storage/src/lib.rs:778-814`), check ALL TEN conditional, metadata, and integrity arguments BEFORE allocating `PutConditionalOptions` or cloning `payload`:
    ```rust
    let is_default_put = !if_not_exists
        && if_match.is_none()
        && if_none_match.is_none()
        && content_type.is_none()
        && attributes.as_ref().is_none_or(HashMap::is_empty)
        && !checksum
        && expected_sha256.is_none()
        && expected_crc32c.is_none()
        && expected_md5.is_none()
        && kms_key_name.is_none();
    ```
    Only when `is_default_put && self.engine.is_memory()` holds, pass owned `payload` directly into `self.engine.try_put_memory_sync(path, payload)` in one pass with zero `payload.clone()` and zero `PutConditionalOptions` construction.
- **Edge cases**:
  - Missing local file raises `FileNotFoundError` matching the async `LocalFileSystem` error contract.
  - `get_range` with `offset > file_len` or `offset.checked_add(length)` overflow matches `LocalFileSystem::get_range`; `offset + length > file_len` clamps to EOF.
  - `memory://` puts with ANY of `if_not_exists=True`, `if_match`, `if_none_match`, `content_type`, non-empty `attributes`, `checksum=True`, `expected_sha256`, `expected_crc32c`, `expected_md5`, or `kms_key_name` take the full `put_opts` path so checksums and preconditions are always enforced.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Single runtime sharing | `src/rs/vertebra-storage/src/store/engine.rs` | `std::ptr::eq(runtime_handle(), vertebra_core::py_async::runtime_handle())` is `true`. |
| Calling-thread local `get` and `get_range` | `test_storage_bulk_checksums_and_backends.py` | Full read, partial `(offset, length)` range, EOF-clamped range, invalid range, and missing-file `FileNotFoundError` match async results. |
| Single native `memory://` put vs conditional/integrity put | `test_storage_bulk_checksums_and_backends.py` | Default `put` writes and returns valid metadata/ETag; `checksum=True`, `expected_sha256`, `expected_crc32c`, `expected_md5`, `kms_key_name`, `content_type`, `attributes`, `if_not_exists=True`, `if_match`, and `if_none_match` all execute full verification/preconditions. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-storage --locked -q
make dev-ext EXT=storage
uv run --no-sync python -m mypy.stubtest vertebra._storage
uv run --no-sync pytest src/py/tests/unit/storage/test_storage_core_and_ranges.py src/py/tests/unit/storage/test_storage_bulk_checksums_and_backends.py -q --tb=short
```

## Acceptance Criteria

- [ ] `STORAGE_RUNTIME` is removed and `vertebra-storage` runs exclusively on `vertebra_core::py_async`'s Tokio runtime.
- [ ] `try_get_local_sync(path: &str)` and `try_get_range_local_sync(path: &str, offset: u64, length: u64)` return `Option<Result<Bytes, StorageError>>` and run GIL-released on the calling thread without Tokio dispatch.
- [ ] Unconditional `memory://` `put` checks all ten option/integrity arguments (`if_not_exists`, `if_match`, `if_none_match`, `content_type`, `attributes`, `checksum`, `expected_sha256`, `expected_crc32c`, `expected_md5`, `kms_key_name`) before taking the single-pass zero-clone path.
- [ ] `make dev-ext EXT=storage`, Cargo tests, `mypy.stubtest vertebra._storage`, and storage backend tests pass.
