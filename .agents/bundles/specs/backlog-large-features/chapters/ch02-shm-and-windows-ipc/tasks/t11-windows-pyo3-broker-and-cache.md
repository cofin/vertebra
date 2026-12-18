---
type: Task
id: "ch02:t11"
chapter_id: ch02-shm-and-windows-ipc
title: "Enable PyO3 BrokerAttach, LeaseBroker, StatementCache, and SharedCache on Windows (#418)"
description: "Remove Unix-only NotImplementedError guards across broker.rs, add BrokerAttachClient.close_handle in broker.rs and _vertebra.pyi, and make shm_test_support.py and test_lease_broker.py portable across Windows."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch02:t04"
  - "ch02:t05"
  - "ch02:t06"
read_set:
  - "src/rs/vertebra-py/src/broker.rs:59-250"
  - "src/rs/vertebra-py/src/broker.rs:508-660"
  - "src/rs/vertebra-py/src/broker.rs:675-896"
  - "src/rs/vertebra-py/src/broker.rs:1203-1396"
  - "src/rs/vertebra-py/src/broker.rs:1504-1555"
  - "src/py/vertebra/_vertebra.pyi:1317-1385"
  - "src/py/tests/unit/shm_test_support.py:1-84"
  - "src/py/tests/unit/extensions/broker/test_lease_broker.py:120-175"
files:
  - src/rs/vertebra-py/src/broker.rs
  - src/py/vertebra/_vertebra.pyi
  - src/py/tests/unit/shm_test_support.py
tests:
  - src/py/tests/unit/extensions/broker/test_lease_broker.py
estimated_loc: 225
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: cdb3f5bce
sources:
  - id: pyo3-broker
    resource: "repo:src/rs/vertebra-py/src/broker.rs::LeaseBroker"
    title: "PyO3 LeaseBroker, StatementCache, SharedCache, and attach bindings"
  - id: pyi-stub
    resource: "repo:src/py/vertebra/_vertebra.pyi::BrokerAttachClient"
    title: "BrokerAttachClient and LeaseBroker type stubs"
  - id: shm-support
    resource: "repo:src/py/tests/unit/shm_test_support.py::shm_exists"
    title: "Portable SHM unit test helpers"
tags:
  - windows
  - broker
  - pyo3
  - shm
  - issue-418
completed_at: 2026-12-17T16:13:30Z
blocked_reason: null
---

## Objective & Scope Boundary

Enable all PyO3 broker, statement cache, shared cache, and broker attach bindings on Windows for GitHub issue `#418` (`src/rs/vertebra-py/src/broker.rs`), expose `BrokerAttachClient.close_handle` in `broker.rs` and `_vertebra.pyi`, and make `shm_test_support.py` and `test_lease_broker.py` portable across POSIX and Windows [^pyo3-broker] [^pyi-stub] [^shm-support].

Scope boundaries:
- Build atop `backlog-fixes` `ch08:t26` (`max_partitions`, `max_tracked_segments`) and `ch08:t32` (`pubsub_publish_bytes`).
- `init_transport(mode="shm")`, `discovery`, and `sse` PyO3 bindings live in `ch02:t12`.

## Bounded Read Manifest

- `src/rs/vertebra-py/src/broker.rs:59-250` — `CachedShmPubSubTable`, `resolve_env_lease_table`, `peek_lease_region_id`, and `pubsub_publish_bytes` [^pyo3-broker]
- `src/rs/vertebra-py/src/broker.rs:508-660` — `BrokerAttachServer`, `BrokerAttachClient`, `attach_err_to_py` [^pyo3-broker]
- `src/rs/vertebra-py/src/broker.rs:675-896` — `LeaseBroker` named constructors, `probe_owner_pid`, `from_fd`, `from_env` [^pyo3-broker]
- `src/rs/vertebra-py/src/broker.rs:1203-1396` — `LeaseBroker::shm_fd`, `StatementCache` named methods [^pyo3-broker]
- `src/rs/vertebra-py/src/broker.rs:1504-1555` — `SharedCache::new` [^pyo3-broker]
- `src/py/vertebra/_vertebra.pyi:1317-1385` — `BrokerAttachServer`, `BrokerAttachClient`, `LeaseBroker` stubs [^pyi-stub]
- `src/py/tests/unit/shm_test_support.py:1-84` — `_posixshmem` test helper [^shm-support]
- `src/py/tests/unit/extensions/broker/test_lease_broker.py:120-175` — `SIGKILL` and `open_or_create_named` tests

## Symbol & Signature Contracts

1. **`src/rs/vertebra-py/src/broker.rs` & `src/py/vertebra/_vertebra.pyi`**:
   - Accept/return `isize` handles on `BrokerAttachServer::new(..., shm_fd: isize, ...)`, `BrokerAttachClient::attach(...) -> PyResult<(isize, usize)>`, `LeaseBroker::from_fd(fd: isize, size: usize)`, and `LeaseBroker::shm_fd(&self) -> Option<isize>` (mapping `RawFd` on Unix and `RawHandle as isize` on Windows).
   - Add `#[staticmethod] pub fn close_handle(handle: isize) -> PyResult<()>` on `BrokerAttachClient` (closing `handle as RawFd` via `libc::close` on Unix and `handle as RawHandle` via `CloseHandle` on Windows; add matching `def close_handle(handle: int) -> None: ...` in `src/py/vertebra/_vertebra.pyi`).
   - In `LeaseBroker::from_fd(fd, size)` on Windows (`#[cfg(windows)]`): duplicate the Win32 `RawHandle` via `DuplicateHandle`, resolve `size == 0` via `MapViewOfFile` + `VirtualQuery` (`MEMORY_BASIC_INFORMATION.RegionSize`), and pass to `ShmRegion::from_fd` + `ShmLeaseTable::attach_region`.
   - Remove `#[cfg(unix)]` / `#[cfg(not(unix))] PyNotImplementedError` guards from `LeaseBroker::{create_named, open_named, open_or_create_named, probe_owner_pid, from_fd, from_env, shm_fd}`, `StatementCache::{create_named, open_named, open_or_create_named}`, `SharedCache::new`, and `pubsub_publish_bytes` (lines 234-246).
   - Enable `CachedShmPubSubTable`, `SHM_PUBSUB_TABLE_CACHE`, `peek_lease_region_id`, and `resolve_env_lease_table` (lines 59-185) on `#[cfg(any(unix, windows))]`:
     - Store `fd: isize` on `CachedShmPubSubTable` (with `dev: u64` and `ino: u64` gated `#[cfg(unix)]`).
     - On `#[cfg(windows)]`, implement `peek_lease_region_id(handle: isize) -> u64` using `MapViewOfFile(handle as HANDLE, FILE_MAP_READ, 0, 0, 0)` + `VirtualQuery` (`RegionSize >= size_of::<ShmLeaseHeader>()`), volatile-reading `ShmLeaseHeader.{magic, region_id}`, unmapping via `UnmapViewOfFile`, and returning `region_id` when `magic == BROKER_MAGIC` (else `0`).
     - On `#[cfg(windows)]`, implement `resolve_env_lease_table()` to parse `VERTEBRA_BROKER_SHM_FD` as `isize` (Win32 `HANDLE`) and `VERTEBRA_BROKER_SHM_SIZE` as `usize`, read `region_id = peek_lease_region_id(handle)`, reuse the cached `SHM_PUBSUB_TABLE_CACHE` entry when `cached.fd == handle && cached.size == size && region_id != 0 && cached.region_id == region_id`, and otherwise attach via `LeaseBroker::from_fd(handle, size)` and update the cache.
2. **`src/py/tests/unit/shm_test_support.py`**:
   - Guard `_posixshmem` import to `sys.platform != "win32"`.
   - Implement Windows branches in `shm_exists`, `read_shm_bytes`, and `write_shm_bytes` using `LeaseBroker.probe_owner_pid` / `OpenFileMappingW` (`ctypes.windll.kernel32` or `mmap.mmap(-1, size, tagname=f"Local\\{name.lstrip('/')}")`) so importing `shm_test_support` never fails on `win32`.
3. **`src/py/tests/unit/extensions/broker/test_lease_broker.py`**:
   - Replace `os.kill(proc.pid, signal.SIGKILL)` (line 127) with `proc.kill()` so the crash reclamation test runs cleanly on both POSIX and Windows.
   - Add test coverage confirming `BrokerAttachClient.close_handle` closes duplicated handles cleanly and `LeaseBroker.from_fd` works via `shm_fd`.

## Edge Cases & Error Semantics

- **Invalid Windows handle in `from_fd` / `close_handle`**: Handle values `<= 0` or failing `DuplicateHandle` / `CloseHandle` raise `OSError` cleanly without panicking.
- **Stub parity**: `mypy.stubtest vertebra._vertebra` must match `BrokerAttachClient.close_handle` and existing signatures without errors.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/extensions/broker/test_lease_broker.py`**:
  - Verify `LeaseBroker.open_or_create_named`, `StatementCache.open_or_create_named`, `LeaseBroker.from_fd(broker.shm_fd, broker.shm_size)`, and `proc.kill()` crash recovery pass across platforms.

## Verification

- `(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-py --all-targets -- -D warnings)`
- `make dev-ext EXT=core`
- `uv run --no-sync mypy.stubtest vertebra._vertebra`
- `uv run --no-sync ruff check src/py/vertebra/_vertebra.pyi src/py/tests/unit/shm_test_support.py src/py/tests/unit/extensions/broker/test_lease_broker.py`
- `uv run --no-sync mypy src/py/tests/unit/shm_test_support.py src/py/tests/unit/extensions/broker/test_lease_broker.py`
- `uv run --no-sync pytest src/py/tests/unit/extensions/broker/test_lease_broker.py -q --tb=short`

## Acceptance Criteria

- PyO3 `BrokerAttachServer`, `BrokerAttachClient`, `LeaseBroker`, `StatementCache`, and `SharedCache` run on Windows without `NotImplementedError`.
- `stubtest`, Clippy, Ruff, Mypy, and `test_lease_broker.py` pass.

## Notes & Discoveries

- Note for `ch07` OKF limitations: `shm_test_support.py` previously hard-imported `_posixshmem` at module import time; guarding it lets `test_cache.py`, `test_lease_broker.py`, and `test_shm_broker.py` run on Windows.
- `src/rs/vertebra-py/Cargo.toml` omits `windows-sys`, so `src/rs/vertebra-py/src/broker.rs` declares a local `#[cfg(windows)] mod win32` `#[link(name = "kernel32")] unsafe extern "system"` FFI surface (`CloseHandle`, `DuplicateHandle`, `GetCurrentProcess`, `MapViewOfFile`, `UnmapViewOfFile`, `VirtualQuery`) rather than adding a new dependency outside owned files.
- Cross-checking `vertebra-py` for `x86_64-pc-windows-msvc` on Linux fails in transitive `ring` / `aws-lc-sys` build scripts (`lib.exe` not found), so Windows compilation and runtime execution of the `#[cfg(windows)]` branches in `broker.rs` and `shm_test_support.py` remain unverified until `ch02:t15` (`windows-latest` CI).
