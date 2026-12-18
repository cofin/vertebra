---
type: Task
id: "ch02:t04"
chapter_id: ch02-shm-and-windows-ipc
title: "Implement Windows Named Pipe BrokerAttach and inheritable Win32 Event Notifier (#418)"
description: "Implement current-user-SID Named Pipe BrokerAttachServer and BrokerAttachClient with DuplicateHandle in broker_attach.rs, back Windows Notifier with inheritable CreateEventW handles in notify.rs, and add Windows handle inheritance in process.rs."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch02:t03"
read_set:
  - "src/rs/vertebra-core/src/broker_attach.rs:49-106"
  - "src/rs/vertebra-core/src/broker_attach.rs:647-752"
  - "src/rs/vertebra-core/src/broker_attach.rs:792-944"
  - "src/rs/vertebra-core/src/notify.rs:55-88"
  - "src/rs/vertebra-core/src/notify.rs:217-395"
  - "src/rs/vertebra-core/src/process.rs:1-43"
files:
  - src/rs/vertebra-core/src/broker_attach.rs
  - src/rs/vertebra-core/src/notify.rs
  - src/rs/vertebra-core/src/process.rs
tests:
  - src/rs/vertebra-core/src/broker_attach.rs
estimated_loc: 240
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: cdb3f5bce
sources:
  - id: core-attach
    resource: "repo:src/rs/vertebra-core/src/broker_attach.rs::BrokerAttachServer"
    title: "Authenticated broker attachment server and client handshake"
  - id: core-notify
    resource: "repo:src/rs/vertebra-core/src/notify.rs::Notifier"
    title: "Cross-platform async notification primitive"
  - id: core-process
    resource: "repo:src/rs/vertebra-core/src/process.rs::make_inheritable"
    title: "Child process handle inheritance helpers"
tags:
  - windows
  - named-pipe
  - notifier
  - broker
  - ipc
  - issue-418
completed_at: 2026-12-17T16:03:16Z
blocked_reason: null
---

## Objective & Scope Boundary

Implement Windows authenticated broker attachment and cross-process signaling in `vertebra-core` for GitHub issue `#418` [^core-attach] [^core-notify] [^core-process]:
- `BrokerAttachServer` and `BrokerAttachClient` over Windows Named Pipes (`\\.\pipe\vtb-attach-*`) with current-user-SID DACL, `GetNamedPipeClientProcessId`, constant-time `VTBA` secret verification, and `DuplicateHandle`.
- `Notifier` backed by inheritable Win32 manual-reset Event handles (`CreateEventW`, `SetEvent`, `ResetEvent`, `WaitForSingleObject`) on Windows.
- `process::make_inheritable` setting `HANDLE_FLAG_INHERIT` on Windows.

Scope boundaries:
- Keep Unix `SCM_RIGHTS` UDS attach and `eventfd`/pipe `Notifier` behavior unchanged.

## Bounded Read Manifest

- `src/rs/vertebra-core/src/broker_attach.rs:49-106` — `AttachError` and `RedactedSecret` [^core-attach]
- `src/rs/vertebra-core/src/broker_attach.rs:647-752` — `BrokerAttachServer::bind` and `serve_one` [^core-attach]
- `src/rs/vertebra-core/src/broker_attach.rs:792-944` — `start_background`, `AttachServerHandle`, and `BrokerAttachClient` [^core-attach]
- `src/rs/vertebra-core/src/notify.rs:55-88` — `Notifier` representation and `new()` [^core-notify]
- `src/rs/vertebra-core/src/notify.rs:217-395` — `notify`, `clear`, `has_pending`, and `wait` [^core-notify]
- `src/rs/vertebra-core/src/process.rs:1-43` — `make_inheritable` [^core-process]

## Symbol & Signature Contracts

1. **`src/rs/vertebra-core/src/broker_attach.rs`**:
   - Define platform type aliases `pub type AttachRawHandle = RawFd` (`#[cfg(unix)]`) / `RawHandle` (`#[cfg(windows)]`) and `pub type AttachOwnedHandle = OwnedFd` (`#[cfg(unix)]`) / `OwnedHandle` (`#[cfg(windows)]`).
   - Implement `#[cfg(windows)]` `derive_pipe_name(socket_path: &Path) -> Vec<u16>`: accept `\\.\pipe\...` verbatim or map any path via `\\.\pipe\vtb-attach-{:016x}` (`crate::broker::stable_hash64` over UTF-8 path bytes).
   - Enable `RedactedSecret` and `validate_timeout` on `#[cfg(any(unix, windows))]`.
   - Implement `#[cfg(windows)]` `BrokerAttachServer::bind(socket_path, secret, shm_handle: RawHandle, shm_size: usize)`:
     - Query current process token user SID (`OpenProcessToken` + `GetTokenInformation(TokenUser)` + `ConvertSidToStringSidW`), build `SECURITY_DESCRIPTOR` via `ConvertStringSecurityDescriptorToSecurityDescriptorW` (`D:(A;;GA;;;<user-sid>)`), duplicate `shm_handle` via `DuplicateHandle`, resolve `effective_size` via `shm_size` or `VirtualQuery` (`MEMORY_BASIC_INFORMATION.RegionSize`), and create pipe via `CreateNamedPipeW` (`PIPE_ACCESS_DUPLEX | FILE_FLAG_OVERLAPPED`, `PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS`) plus a manual-reset `stop_event` (`CreateEventW`).
   - Implement `#[cfg(windows)]` `serve_one`, `start_background`, and `AttachServerHandle::stop`:
     - Use overlapped `ConnectNamedPipe` waiting on `[connect_event, stop_event]` so `stop()` signals `stop_event` and joins cleanly without stalling.
     - On client connect: read `VTBA` v1 header + secret (with `timeout`), check `RedactedSecret::matches_constant_time`, query `GetNamedPipeClientProcessId`, open `OpenProcess(PROCESS_DUP_HANDLE, FALSE, client_pid)`, duplicate `shm_handle` into the client process (`DuplicateHandle`), and write `[ACK_STATUS_OK, 0, shm_size_le_u64, dup_handle_u64_le]` (or `[ACK_STATUS_REJECTED]` on auth mismatch).
   - Implement `#[cfg(windows)]` `BrokerAttachClient::attach(socket_path, secret, timeout) -> Result<(OwnedHandle, usize), AttachError>` and `into_raw_handle(owned: OwnedHandle) -> RawHandle`:
     - Connect via `CreateFileW` (retrying `ERROR_PIPE_BUSY` with `WaitNamedPipeW` up to `timeout`), write `VTBA` frame, read 18-byte ACK payload (`status`, `pad`, `shm_size`, `dup_handle`), and wrap `dup_handle` in `OwnedHandle::from_raw_handle`.
2. **`src/rs/vertebra-core/src/notify.rs`**:
   - Replace `#[cfg(windows)] state: AtomicU32` on `Notifier` with `#[cfg(windows)] handle: std::os::windows::io::OwnedHandle` (matching `OwnedFd` on Unix and `AttachOwnedHandle` in `broker_attach.rs`, so `Notifier` remains `Send + Sync` inside `Arc<RingPair>` and closes automatically on drop).
   - In `Notifier::new()` on Windows: create an inheritable manual-reset Event via `CreateEventW` (`SECURITY_ATTRIBUTES { bInheritHandle: TRUE }`) and wrap it with `OwnedHandle::from_raw_handle`.
   - Add `#[cfg(windows)] pub unsafe fn from_raw_handle(handle: RawHandle) -> Self` (wrapping via `OwnedHandle::from_raw_handle`) and `#[cfg(windows)] pub fn as_raw_handle(&self) -> RawHandle` (delegating to `self.handle.as_raw_handle()`).
   - Implement `notify` (`SetEvent`), `clear` (`ResetEvent`), `has_pending` (`WaitForSingleObject(handle, 0) == WAIT_OBJECT_0`), and `wait(timeout_ms)` (`WaitForSingleObject(handle, timeout_ms_u32)`) using `self.handle.as_raw_handle()`.
3. **`src/rs/vertebra-core/src/process.rs`**:
   - Add `#[cfg(windows)] pub fn make_inheritable(handles: &[std::os::windows::io::RawHandle])` calling `SetHandleInformation(handle, HANDLE_FLAG_INHERIT, HANDLE_FLAG_INHERIT)`.

## Edge Cases & Error Semantics

- **Cross-user isolation on Windows**: Named Pipe DACL (`D:(A;;GA;;;<current-user-sid>)`) + `PIPE_REJECT_REMOTE_CLIENTS` prevents remote or different-user local processes from attaching.
- **Zero timeout and stalled client shutdown**: `BrokerAttachClient::attach` with `Duration::ZERO` returns `AttachError::Timeout`; `AttachServerHandle::stop` signals `stop_event` so `start_background` exits within 500 ms.
- **Event handle leak prevention**: `OwnedHandle` closes the Win32 Event `HANDLE` automatically when `Notifier` drops on `#[cfg(windows)]`, while keeping `Notifier: Send + Sync`.

## Public-Seam Test Blueprint

- **`src/rs/vertebra-core/src/broker_attach.rs`**: Add `#[cfg(all(test, windows))]` unit tests verifying Named Pipe attach round-trip (`ShmRegion::from_fd`), wrong-secret rejection without secret leakage, and prompt `stop()` with a connected idle client.
- **`src/rs/vertebra-core/src/notify.rs`**: Add `#[cfg(all(test, windows))]` cross-process Event `Notifier` test spawning a child process inheriting `as_raw_handle()` and verifying `notify` wakes `wait`.

## Verification

- `(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-core --all-targets -- -D warnings)`
- `cargo check --manifest-path src/rs/Cargo.toml -p vertebra-core --target x86_64-pc-windows-msvc --no-default-features`
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core broker_attach`
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core notify`

## Acceptance Criteria

- Windows `BrokerAttachServer`/`BrokerAttachClient` and `Notifier` compile cleanly for `x86_64-pc-windows-msvc`.
- `cargo fmt`, `cargo clippy`, and `vertebra-core` attach/notify tests pass.

## Notes & Discoveries

- Server-side `DuplicateHandle` over `GetNamedPipeClientProcessId` transfers both anonymous pagefile-backed mappings and named mappings without exposing segment names over the wire.
- Cross-check caveat: `cargo check --manifest-path src/rs/Cargo.toml -p vertebra-core --target x86_64-pc-windows-msvc --no-default-features` (`--lib`) and `cargo clippy --lib --target x86_64-pc-windows-msvc` pass on Linux, whereas `--tests` on `x86_64-pc-windows-msvc` fails in `dev-dependencies` (`alloca`/`aws-lc-sys` require MSVC `lib.exe`), so the `#[cfg(all(test, windows))]` unit tests in `broker_attach.rs` and `notify.rs` remain unverified at runtime on a Windows host.
- `src/rs/vertebra-py/src/broker.rs` was left untouched (outside `ch02:t04` scope); its `#[cfg(not(unix))]` `BrokerAttachServer::bind` / `BrokerAttachClient::attach` wrapper currently assumes `(i32, usize)` rather than Windows `RawHandle`/`OwnedHandle`.
- `UV_CACHE_DIR=/tmp/uv-cache make lint` passed TS (`biome`, `tsc`), Python (`ruff`, `mypy`, `pyright`), and Rust (`fmt`, workspace `clippy`), and `make review-check` passed, while `stubtest` exited `1` with 22 pre-existing mismatches in stale `.venv` native DB extensions (`_bigquery`, `_mssql`, `_duckdb`, `_oracle`, `_postgres`, `_sqlite`); `mypy.stubtest vertebra._vertebra` passed (`1 module`).
