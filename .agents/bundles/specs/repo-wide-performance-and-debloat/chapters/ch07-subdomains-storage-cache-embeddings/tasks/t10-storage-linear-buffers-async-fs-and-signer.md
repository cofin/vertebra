---
type: Task
id: "ch07:t10"
chapter_id: ch07-subdomains-storage-cache-embeddings
title: "Fix storage quadratic buffers, async FS blocking, local realpath, and signer lock"
description: "Fix O(N^2) bytes concat and bytearray memmove in storage/files.py, offload blocking local FS calls in AsyncObjectStore, avoid per-op realpath in _BaseObjectStore._resolve_local, lock _ObjectStoreSigner token cache init, and trim -750 LOC."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/storage/files.py
  - src/py/vertebra/storage/_sync.py
  - src/py/vertebra/storage/_async.py
  - src/py/vertebra/storage/_common.py
  - src/py/vertebra/storage/signing.py
files:
  - src/py/vertebra/storage/files.py
  - src/py/vertebra/storage/_sync.py
  - src/py/vertebra/storage/_async.py
  - src/py/vertebra/storage/_common.py
  - src/py/vertebra/storage/signing.py
tests:
  - src/py/tests/unit/storage/test_storage_core_and_ranges.py
  - src/py/tests/unit/storage/test_storage_bulk_checksums_and_backends.py
  - src/py/tests/unit/storage/test_signing.py
  - src/py/tests/unit/storage/test_storage_arrow_and_streaming.py
estimated_loc: -750
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T21:00:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: storage-files
    resource: repo:src/py/vertebra/storage/files.py::SyncWritableFile
    title: "Quadratic bytes concat in _read_verified and del buffer[:size] memmove in _take_part"
  - id: storage-async
    resource: repo:src/py/vertebra/storage/_async.py::AsyncObjectStore
    title: "Blocking local mkdir, mkdtemp, exists, and rmtree calls on event loop"
  - id: storage-common
    resource: repo:src/py/vertebra/storage/_common.py::_BaseObjectStore
    title: "Per-operation os.path.realpath syscall on local storage keys"
  - id: storage-signing
    resource: repo:src/py/vertebra/storage/signing.py::_ObjectStoreSigner
    title: "Unlocked lazy _gcp_token_cache initialization on store instance"
tags:
  - storage
  - streaming
  - signing
  - concurrency
  - debloat
---

# ch07:t10 — Fix storage quadratic buffers, async FS blocking, local realpath, and signer lock

## Objective & Scope Boundary

Eliminate O(N²) streaming buffer allocations, remove blocking filesystem calls from the async event loop, eliminate redundant `os.path.realpath()` syscalls on local object keys, synchronize lazy GCP token-cache creation in `_ObjectStoreSigner`, and trim `-750` LOC of sync/async wrapper duplication across `storage/`.

- **Linear-time file buffers (`files.py`)**[^storage-files]:
  - Replace `self._stream_buf += bytes(extra)` in `SyncReadableFile._read_verified` and `AsyncReadableFile._read_verified` with a `collections.deque[bytes]` (or `bytearray` + read offset cursor) so verified streaming reads never perform O(N²) immutable `bytes` copies.
  - Replace `self._buffer += view` + `del buffer[:size]` in `_WritableFileMixin` / `_take_part()` with a `collections.deque[bytes]` (plus `_buffered_bytes: int` counter) or offset-tracked buffer so emitting full `part_size` slices from large multi-part writes never runs O(N²) `memmove` shifts on `bytearray`.
- **Async local FS offloading (`_async.py`)**[^storage-async]:
  - Offload blocking filesystem operations in `AsyncObjectStore.download_many()` (`root.mkdir`), `staged_download()` (`tempfile.mkdtemp`, pre-existing `path.exists`, and `self._discard_staged` cleanup), and any local staging directory helpers to `asyncio.to_thread()` (removing the `# noqa: ASYNC240` suppression).
- **Fast local path confinement without per-op `realpath` (`_common.py`)**[^storage-common]:
  - Avoid calling `os.path.realpath()` unconditionally on every local storage operation in `_resolve_local()`: fast-path normalized clean keys without symlinks (checking `os.lstat` / cached verified parent directories with bounded LRU/dict cache and verifying leaf symlink confinement on `is_symlink()` or `O_NOFOLLOW`/target check) while strictly rejecting any symlink escaping `_local_root_resolved`.
- **Thread-safe `_ObjectStoreSigner` token cache (`signing.py`, `_common.py`)**[^storage-signing]:
  - Add a `threading.Lock` on `_BaseObjectStore` (or `_ObjectStoreSigner`) guarding `_ensure_sync_gcs_token_cache()` and `_ensure_async_gcs_token_cache()` with double-checked locking so concurrent threads under `3.14t`/`3.15t` never race creating duplicate `SyncGcpTokenCache` / `AsyncGcpTokenCache` instances.
- **Non-breaking storage debloat (`files.py`, `_sync.py`, `_async.py`, `_common.py`, `signing.py`)**:
  - Factor shared multipart/range/signing option builders, `from_*` factory plumbing, and common readable/writable stream state transitions (`~-750` LOC) without altering public classes or method signatures.

Out of scope: Rust `vertebra-storage` (`ch03`), `storage/arrow.py`, `storage/config.py`, and `storage/streaming.py`.

## Bounded Read Manifest

- `src/py/vertebra/storage/files.py`
- `src/py/vertebra/storage/_sync.py`
- `src/py/vertebra/storage/_async.py`
- `src/py/vertebra/storage/_common.py`
- `src/py/vertebra/storage/signing.py`

## Contracts & Edge Cases

- **Symlink escape security invariant**: If a directory or leaf file inside a local storage root is replaced by a symlink pointing outside `_local_root_resolved`, `_resolve_local()` MUST still reject it with `ValueError("Path traversal outside storage root rejected: ...")`. Cache parent directories only when verifying `lstat`/symlink absence, or verify leaf `lstat` on access so newly planted symlinks are always caught.
- **Verified stream EOF & `expected_sha256` parity**: `SyncReadableFile` and `AsyncReadableFile` with `expected_sha256` must still consume trailing chunks to trigger Rust SHA-256 verification before returning the final read slice, and `seek(0)` must cleanly clear the chunk deque/cursor.
- **Multipart write error & abort safety**: If `write_part()` fails mid-stream in `SyncWritableFile` or `AsyncWritableFile`, `abort()` clears all buffered chunks and aborts the native upload cleanly.
- **`staged_download` cancellation safety**: Cleanup via `asyncio.to_thread(self._discard_staged, ...)` in `finally` must be shielded with `shield_cleanup` / `asyncio.shield` so task cancellation does not leak `/dev/shm` staging directories.
- **Signer `SyncGcpTokenCache` vs `AsyncGcpTokenCache` separation**: Keep separate slots or typed check under lock so calling sync presign followed by async presign never overwrites or races the other cache handle.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
|---|---|---|
| Linear `WritableFile` large chunked write | Write 64 MiB as 4 KiB chunks with `part_size=5 MiB` (sync & async) | Completes in linear time with exact byte-for-byte payload and `PutResult` |
| Linear `_read_verified` streaming | Read 16 MiB object with `expected_sha256` in 1 KiB increments (sync & async) | Exact bytes returned, SHA-256 verified, mismatch raises checksum error |
| Async FS offloading | Spy `asyncio.to_thread` during `AsyncObjectStore.download_many()` and `staged_download()` | `mkdir`, `mkdtemp`, and `_discard_staged` execute off the event loop; cancellation cleans up staging dir |
| Local path symlink rejection | Plant symlink inside local root pointing to `/etc` or parent dir | Rejected with `ValueError` even after warm operations on sibling keys |
| Concurrent `_ObjectStoreSigner` init | 8 threads calling `presign()` concurrently on GCS keyless store | Exactly one `SyncGcpTokenCache` instantiated under lock |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/storage/files.py src/py/vertebra/storage/_sync.py src/py/vertebra/storage/_async.py src/py/vertebra/storage/_common.py src/py/vertebra/storage/signing.py
uv run --no-sync mypy src/py/vertebra/storage/files.py src/py/vertebra/storage/_sync.py src/py/vertebra/storage/_async.py src/py/vertebra/storage/_common.py src/py/vertebra/storage/signing.py
uv run --no-sync pytest src/py/tests/unit/storage/test_storage_core_and_ranges.py src/py/tests/unit/storage/test_storage_bulk_checksums_and_backends.py src/py/tests/unit/storage/test_signing.py src/py/tests/unit/storage/test_storage_arrow_and_streaming.py -q --tb=short
```

## Acceptance Criteria

- [ ] `storage/files.py` eliminates O(N²) `bytes` concatenation in `_read_verified` and O(N²) `del buffer[:size]` `memmove` in `_take_part`.
- [ ] `AsyncObjectStore` offloads blocking `mkdir`, `mkdtemp`, `exists`, and staging cleanup off the event loop without leaking directories on cancellation.
- [ ] `_BaseObjectStore._resolve_local()` eliminates per-operation `os.path.realpath()` overhead on clean keys while rejecting all symlink escapes.
- [ ] `_ObjectStoreSigner` synchronizes lazy GCS token-cache initialization under a `threading.Lock`.
- [ ] Net LOC drops by ~`-750` lines and Ruff, Mypy, and all 4 storage test suites pass.

[^storage-files]: `repo:src/py/vertebra/storage/files.py::SyncWritableFile`
[^storage-async]: `repo:src/py/vertebra/storage/_async.py::AsyncObjectStore`
[^storage-common]: `repo:src/py/vertebra/storage/_common.py::_BaseObjectStore`
[^storage-signing]: `repo:src/py/vertebra/storage/signing.py::_ObjectStoreSigner`
