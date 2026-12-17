---
type: Task
id: "ch02:t10"
chapter_id: ch02-shm-and-windows-ipc
title: "Enable PyO3 SharedQueue on Windows using persistent temp-backed mappings (#418)"
description: "Remove Unix-only NotImplementedError guards on SharedQueue in queue_ring.rs by backing Windows rings with persistent %TEMP%\\vtbq_<digest>.shm file mappings while keeping spill_dir and WaitOnAddress intact."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch02:t03"
read_set:
  - "src/rs/vertebra-py/src/queue_ring.rs:130-235"
  - "src/rs/vertebra-py/src/queue_ring.rs:336-516"
  - "src/rs/vertebra-py/src/queue_ring.rs:518-971"
  - "src/rs/vertebra-py/src/queue_ring.rs:973-1088"
files:
  - src/rs/vertebra-py/src/queue_ring.rs
tests:
  - src/rs/vertebra-py/src/queue_ring.rs
estimated_loc: 195
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: cdb3f5bce
sources:
  - id: pyo3-queue
    resource: "repo:src/rs/vertebra-py/src/queue_ring.rs::SharedQueue"
    title: "PyO3 SharedQueue SHM ring and record store"
tags:
  - windows
  - queues
  - shm
  - pyo3
  - issue-418
completed_at: 2026-12-17T16:09:21Z
blocked_reason: null
---

## Objective & Scope Boundary

Enable PyO3 `SharedQueue` on Windows for GitHub issue `#418` by lifting `#[cfg(unix)]` and `PyNotImplementedError` guards in `src/rs/vertebra-py/src/queue_ring.rs` and backing Windows rings with persistent file-backed shared-memory mappings under `%TEMP%\vtbq_<digest>.shm` [^pyo3-queue].

Scope boundaries:
- Build atop `backlog-fixes` `ch08:t20` `spill_dir` and oversized payload spill support in `queue_ring.rs`.
- `QueueBackendSettings` default kind and Python queue tests live in `ch02:t14`.

## Bounded Read Manifest

- `src/rs/vertebra-py/src/queue_ring.rs:130-235` — `os_page_size`, `derive_shm_path`, `ShmMutex`, and `MappedRing` [^pyo3-queue]
- `src/rs/vertebra-py/src/queue_ring.rs:336-516` — `open_or_create_ring` [^pyo3-queue]
- `src/rs/vertebra-py/src/queue_ring.rs:518-971` — `SharedQueue` methods and `unlink` [^pyo3-queue]
- `src/rs/vertebra-py/src/queue_ring.rs:973-1088` — `queue_ring` Rust unit tests

## Symbol & Signature Contracts

1. **`src/rs/vertebra-py/src/queue_ring.rs`**:
   - Replace local `os_page_size()` with `vertebra_core::shm::os_page_size().unwrap_or(4096)` so page alignment works on both Unix and Windows.
   - Replace `MappedRing` raw `libc::munmap` ownership with `ShmRegion` (or keep `#[cfg(unix)]` `shm_open`/`mmap` and add `#[cfg(windows)]` `ShmRegion::from_fd`/file-backed mapping) so `SharedQueue` persists across `close()` / `drop` until `SharedQueue::unlink(name)`:
     - On Windows (`#[cfg(windows)]`): derive `std::env::temp_dir().join(format!("vtbq_{digest:016x}.shm"))` from `derive_shm_path` (keeping `derive_shm_path` returning `/vtbq_<digest>` for `shm_path_is_bounded_and_deterministic` compatibility). Mirror the Unix `O_CREAT | O_EXCL` retry/attach loop (`src/rs/vertebra-py/src/queue_ring.rs:344-429`): attempt `OpenOptions::new().read(true).write(true).create_new(true).share_mode(7)` (`FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE`) so a single creator wins exclusive creation, extends the file via `set_len(req_layout.total_bytes as u64)`, maps with `CreateFileMappingW` + `MapViewOfFile`, initializes `RingHeader` (`INIT_PENDING` -> fields -> `RING_MAGIC` Release -> `INIT_READY` Release), and stores the mapping for clean unmap in `Drop`. On `ErrorKind::AlreadyExists`, open the existing file with `OpenOptions::new().read(true).write(true).share_mode(7)` (retrying `ErrorKind::NotFound` up to `ATTACH_TIMEOUT_MS`), wait until file length `>= size_of::<RingHeader>()` and `hdr.init_state.load(Ordering::Acquire) == INIT_READY` within `ATTACH_TIMEOUT_MS`, validate `RingLayout`, and return `MappedRing`.
     - In `SharedQueue::unlink(name)` on Windows: remove `%TEMP%\vtbq_<digest>.shm` via `std::fs::remove_file`, ignoring `ErrorKind::NotFound`.
   - Remove every `#[cfg(unix)]` and `#[cfg(not(unix))] PyNotImplementedError` branch from `SharedQueue::{new, push, pop, put_record, cas_record, get_record, delete_record, list_records, wait, wake, pending_len, close, unlink}` (`ShmMutex` and `wait_inner`/`wake` already call cross-platform `vertebra_core::sync::{wait_on_address_timeout, wake_one, wake_all}`).
   - Enable `ring_persists_across_drop_and_supports_push_pop_records_and_wait_wake` and `ring_cas_overflow_and_futex_wait_wake` unit tests on `#[cfg(any(unix, windows))]`.

## Edge Cases & Error Semantics

- **Drop persistence on Windows**: Pure pagefile-backed `CreateFileMappingW(INVALID_HANDLE_VALUE, ...)` disappears once the last handle closes; backing Windows `SharedQueue` with `%TEMP%\vtbq_<digest>.shm` preserves queued items and records across process exit and `close()` until `SharedQueue.unlink(name)`.
- **Unlink while mapped on Windows**: Opening the backing file with `share_mode(7)` (`FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE`) allows `SharedQueue.unlink(name)` to delete the path even while another handle holds the mapping open.
- **Concurrent first initialization**: Two processes racing to open a new `%TEMP%\vtbq_*.shm` file coordinate via `OpenOptions::create_new(true)` (`ERROR_ALREADY_EXISTS` retry/attach loop) and `RingHeader.init_state` (`INIT_PENDING` -> `INIT_READY`) so only one creator initializes `RingHeader` and attachers wait for `INIT_READY` before validating `RingLayout`.

## Public-Seam Test Blueprint

- **`src/rs/vertebra-py/src/queue_ring.rs`**:
  - Run `shm_path_is_bounded_and_deterministic`, `ring_persists_across_drop_and_supports_push_pop_records_and_wait_wake`, `ring_cas_overflow_and_futex_wait_wake`, and spill tests on both Unix and Windows.

## Verification

- `(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-py --all-targets -- -D warnings)`
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py queue_ring`

## Acceptance Criteria

- `SharedQueue` works on Windows with zero `NotImplementedError` paths and persists across handle close until `unlink`.
- `cargo fmt`, `cargo clippy`, and `queue_ring` unit tests pass.

## Notes & Discoveries

- `vertebra_core::sync` already uses `WaitOnAddress` / `WakeByAddressSingle` / `WakeByAddressAll` on Windows, so `ShmMutex` and `wait` / `wake` work across Windows processes once the mapped ring is shared.
- `vertebra-py/Cargo.toml` does not depend on `windows-sys`, so `queue_ring.rs` declares `CreateFileMappingW` and `CloseHandle` via `#[link(name = "kernel32")] unsafe extern "system"` on Windows and delegates `MapViewOfFile` / `UnmapViewOfFile` / handle ownership to `vertebra_core::shm::ShmRegion::from_fd` without touching `Cargo.toml`.
- On Windows, `ShmRegion::create_overflow_region("q", ...)` returns full `%TEMP%\vtb-q-*` paths (~50-75 bytes), which exceed `slot_bytes = 64` once prefixed by the 16-byte `SpillPointer` header; `ring_spill_shm_and_file_roundtrip_and_cleanup` and `unlink_cleans_spills_without_touching_sibling_queues_in_shared_spill_dir` use `slot_bytes = 256` for SHM-spilled queues while keeping `SPILL_MIN_SLOT_BYTES = 64` for file spills and short-path rings.
- Cross-checking `--target x86_64-pc-windows-msvc` on this Linux host fails in `zstd-sys` / `aws-lc-sys` build scripts due to missing MSVC `lib.exe` / compiler; Windows compilation and runtime behavior of `#[cfg(windows)]` `queue_ring` code are verified by inspection only on Linux and require Windows CI execution.
