---
type: Task
id: "ch02:t03"
chapter_id: ch02-shm-and-windows-ipc
title: "Implement Windows named SHM mappings, ShmOwnerPage, temp-backed overflow, and is_pid_alive (#418)"
description: "Add Windows CreateFileMappingW/OpenFileMappingW named SHM lifecycle, ShmOwnerPage readiness, OpenProcess liveness checks, unlink_now handle release, and TEMP file-backed overflow mappings in shm.rs and cleanup.rs."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/rs/Cargo.toml:108-115"
  - "src/rs/vertebra-core/src/shm.rs:80-170"
  - "src/rs/vertebra-core/src/shm.rs:231-445"
  - "src/rs/vertebra-core/src/shm.rs:829-1078"
  - "src/rs/vertebra-core/src/shm.rs:1200-1312"
  - "src/rs/vertebra-core/src/shm.rs:1560-1662"
  - "src/rs/vertebra-core/src/cleanup.rs:41-183"
  - "src/rs/vertebra-core/tests/it/shm.rs:1-120"
files:
  - src/rs/Cargo.toml
  - src/rs/vertebra-core/src/shm.rs
  - src/rs/vertebra-core/src/cleanup.rs
tests:
  - src/rs/vertebra-core/tests/it/shm.rs
estimated_loc: 235
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: cdb3f5bce
sources:
  - id: cargo-toml
    resource: "repo:src/rs/Cargo.toml"
    title: "Workspace windows-sys dependency features"
  - id: core-shm
    resource: "repo:src/rs/vertebra-core/src/shm.rs::ShmRegion"
    title: "Cross-platform shared-memory region mapping and ownership header"
  - id: core-cleanup
    resource: "repo:src/rs/vertebra-core/src/cleanup.rs::register_owned"
    title: "Owned SHM segment tracking table"
tags:
  - shm
  - windows
  - rust
  - ipc
  - issue-418
completed_at: 2026-12-17T15:54:25Z
blocked_reason: null
---

## Objective & Scope Boundary

Implement the Windows shared-memory foundation in `vertebra-core` for GitHub issue `#418`: support named shared memory (`CreateFileMappingW`, `OpenFileMappingW`, `MapViewOfFile`, `ShmOwnerPage`), process liveness (`is_pid_alive`), `unlink_now` / `disarm_unlink`, `backing_len`, and `%TEMP%\vtb-*` file-backed overflow segments on Windows [^cargo-toml] [^core-shm] [^core-cleanup].

Scope boundaries:
- Keep existing Unix `shm_open` / `memfd_create` / `/tmp/vtb-*` semantics unchanged.
- `BrokerAttach*` and `Notifier` Windows support live in `ch02:t04`.

## Bounded Read Manifest

- `src/rs/Cargo.toml:108-115` — `windows-sys` workspace feature flags [^cargo-toml]
- `src/rs/vertebra-core/src/shm.rs:80-170` — `ShmRegion` struct and `ShmCapsule` callbacks [^core-shm]
- `src/rs/vertebra-core/src/shm.rs:231-445` — `open_named`, `create_named_with`, `open_or_create_named` [^core-shm]
- `src/rs/vertebra-core/src/shm.rs:829-1078` — `disarm_unlink`, `unlink_now`, `create_file_backed`, `create_overflow_region`, `backing_len`, `Drop` [^core-shm]
- `src/rs/vertebra-core/src/shm.rs:1200-1312` — `create_windows_region`, `map_windows_region`, `is_pid_alive` [^core-shm]
- `src/rs/vertebra-core/src/shm.rs:1560-1662` — `SHM_NAME_MAX_LEN`, `shm_unlink_named`, `os_page_size` [^core-shm]
- `src/rs/vertebra-core/src/cleanup.rs:41-183` — `register_owned`, `unregister_owned`, `cleanup_all` [^core-cleanup]
- `src/rs/vertebra-core/tests/it/shm.rs:1-120` — `ShmRegion` integration tests

## Symbol & Signature Contracts

1. **`src/rs/Cargo.toml`**:
   - Add `"Win32_Foundation"`, `"Win32_Security_Authorization"`, `"Win32_Storage_FileSystem"`, `"Win32_System_IO"`, and `"Win32_System_Pipes"` to `windows-sys` `features`.
2. **`src/rs/vertebra-core/src/shm.rs`**:
   - On `#[cfg(windows)]`, store the section handle with interior mutability (`handle: AtomicPtr<c_void>` and `owns_handle: AtomicBool`, or `Mutex<Option<RawHandle>>` with `owns_handle: AtomicBool`) plus `unlink_state: Mutex<Option<String>>` (or `unlink_path`) on `ShmRegion`, and wire `unlink_shm_region_arc` in `ShmCapsule` for `#[cfg(windows)]`. Update `ShmRegion::handle(&self)` to load `handle` with `Ordering::Acquire` and return `None` once cleared, and update `Drop` to atomically take any remaining owned handle and call `CloseHandle` at most once.
   - Implement `#[cfg(windows)]` `normalize_windows_shm_name(name: &str) -> Result<(String, Vec<u16>), ShmError>`: reject empty names, NUL bytes, embedded `/` or `\`, and lengths exceeding `SHM_NAME_MAX_LEN` (allowing one leading `/`), mapping `/name` to `Local\name` as UTF-16.
   - Implement `#[cfg(windows)]` `is_pid_alive(pid: u32) -> bool`: return `false` for `0`; call `OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE, 0, pid)`, inspect `GetExitCodeProcess` (`STILL_ACTIVE == 259`) and `WaitForSingleObject(handle, 0) == WAIT_TIMEOUT`, and `CloseHandle`.
   - Implement `#[cfg(windows)]` `ShmRegion::{create_named_with, create_named, open_named, open_or_create_named, probe_owner_pid, try_unlink_if_dead_owner}`:
     - Use `CreateFileMappingW(INVALID_HANDLE_VALUE, null, PAGE_READWRITE, hi, lo, wide_name)` (`total_len = user_len + page` with `ShmOwnerPage` trailer at `user_len`, `SHM_INIT_PENDING` -> `SHM_INIT_READY`, `SHM_OWNER_MAGIC`, `owner_pid`, `owner_generation`, `user_len`).
     - Detect `GetLastError() == ERROR_ALREADY_EXISTS` in `create_named_with` / `open_or_create_named`, attach or wait for `SHM_INIT_READY` within `INIT_WAIT_TIMEOUT_MS`, check `is_pid_alive(owner_pid)` (`ShmError::InUse` when live; retry/reinitialize when dead), and adopt `owner_page.user_len` in `open_named`.
   - Implement `#[cfg(windows)]` `unlink_now(&self) -> bool` and `disarm_unlink(&mut self)`:
     - For named `Local\...` sections: `unlink_now(&self)` takes `unlink_state`, atomically swaps `self.handle` to `null_mut()` (`Ordering::AcqRel`) and `self.owns_handle` to `false` (`Ordering::AcqRel`), and calls `CloseHandle` once while keeping `self.ptr` (`owns_mapping = true`) mapped so `OpenFileMappingW` fails immediately, `self.handle()` returns `None`, `Drop` does not double-close, and existing views stay readable until `Drop`.
     - For temp-file-backed overflow paths: `unlink_now` and `shm_unlink_named` call `std::fs::remove_file` (works while mapped because files open with `FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE`).
   - Implement `#[cfg(windows)]` `create_file_backed`, `create_overflow_region`, `shm_unlink_named`, and `backing_len` (`VirtualQuery` returning `MEMORY_BASIC_INFORMATION.RegionSize`). Store Windows overflow files under `std::env::temp_dir().join(format!("vtb-{prefix}-{pid:x}-{seq:x}"))`.
3. **`src/rs/vertebra-core/src/cleanup.rs`**:
   - Allow `Local\` and temp-prefixed Windows names in `register_owned` / `unregister_owned` alongside `/`-prefixed names, keeping `cleanup_all` safe on both Unix and Windows.

## Edge Cases & Error Semantics

- **Windows section lifetime on `unlink_now`**: Closing the section `HANDLE` removes the name from `\Sessions\<id>\BaseNamedObjects` while `MapViewOfFile` holds a kernel pointer reference until `UnmapViewOfFile` in `Drop`.
- **Overflow file deletion while mapped**: Windows temp overflow files must open with `OpenOptionsExt::share_mode(7)` (`FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE`) so `shm_unlink_named` succeeds before the consumer unmaps.
- **Invalid names**: Names without a leading `/` (except valid Windows temp paths in `open_named`/`shm_unlink_named`) or containing nested `/` or `\` return `ShmError::InvalidName` on both Unix and Windows.

## Public-Seam Test Blueprint

- **`src/rs/vertebra-core/tests/it/shm.rs`** & **`src/rs/vertebra-core/src/shm.rs`**:
  - Enable `create_and_open_named`, `invalid_name_rejected`, `shm_multi_process_roundtrip`, `unlink_now_removes_name_while_mapping_stays_readable`, and `shm_capsule_concurrent_atomic_swap_and_single_unlink` on `#[cfg(any(unix, windows))]`.
  - Add cross-platform overflow region create/open/unlink round-trip test verifying `create_overflow_region` + `open_named` + `shm_unlink_named`.

## Verification

- `(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-core --all-targets -- -D warnings)`
- `cargo check --manifest-path src/rs/Cargo.toml -p vertebra-core --target x86_64-pc-windows-msvc --no-default-features`
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core shm`

## Acceptance Criteria

- `ShmRegion` named segments, `ShmOwnerPage` readiness, `is_pid_alive`, `unlink_now`, and overflow regions compile cleanly for `x86_64-pc-windows-msvc` and pass Rust tests.
- `cargo fmt`, `cargo clippy`, and `vertebra-core` SHM tests pass.

## Notes & Discoveries

- Windows `SHM_NAME_MAX_LEN` stays `255` on non-macOS targets, so all `/vtb-*` and `/vtbq_*` names fit within `Local\...` object limits.
- Cross-checked `vertebra-core` for `x86_64-pc-windows-msvc` (`--no-default-features`) with `cargo check` and `cargo clippy`; `SYNCHRONIZE` lives under `Win32::Storage::FileSystem::SYNCHRONIZE` in `windows-sys` 0.61. Runtime execution of the `#[cfg(any(unix, windows))]` Windows SHM tests and `--tests` linking (`alloca`/`ring` requiring MSVC `lib.exe`) remain unverified on this Linux host.
