---
type: Task
id: "ch02:t08"
chapter_id: ch02-shm-and-windows-ipc
title: "Enable Windows RingFactory worker spawning, respawn, and shutdown in vertebra-http (#418)"
description: "Remove Unix-only guards on RingFactory worker spawning, respawn, handle inheritance, and Supervisor respawn loops so multi-process Python workers run on Windows."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch02:t05"
  - "ch02:t07"
read_set:
  - "src/rs/vertebra-http/src/workers/factory.rs:32-96"
  - "src/rs/vertebra-http/src/workers/factory.rs:200-340"
  - "src/rs/vertebra-http/src/workers/factory.rs:384-570"
  - "src/rs/vertebra-http/src/workers/supervisor.rs:135-185"
files:
  - src/rs/vertebra-http/src/workers/factory.rs
  - src/rs/vertebra-http/src/workers/supervisor.rs
tests:
  - src/rs/vertebra-http/src/workers/factory.rs
estimated_loc: 165
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: cdb3f5bce
sources:
  - id: http-factory
    resource: "repo:src/rs/vertebra-http/src/workers/factory.rs::RingFactory"
    title: "Multi-process SHM ring factory and worker lifecycle"
  - id: http-supervisor
    resource: "repo:src/rs/vertebra-http/src/workers/supervisor.rs::Supervisor"
    title: "Worker crash monitor and respawn loop"
tags:
  - windows
  - workers
  - supervisor
  - shm
  - issue-418
completed_at: 2026-12-17T16:16:36Z
blocked_reason: null
---

## Objective & Scope Boundary

Enable `RingFactory` worker spawning, broker handle inheritance, crash respawn, and shutdown on Windows in `vertebra-http` for GitHub issue `#418`, updating `factory.rs` and `supervisor.rs` after `ch02:t05` and `ch02:t07` [^http-factory] [^http-supervisor].

Scope boundaries:
- Keep `EmbeddedSupervisor` (`SO_REUSEPORT`) `#[cfg(unix)]`.
- `config/mod.rs` and `main.rs` `Topology::Shm` wiring live in `ch02:t09`.

## Bounded Read Manifest

- `src/rs/vertebra-http/src/workers/factory.rs:32-96` — `WorkerLifecycle` fields and constructor [^http-factory]
- `src/rs/vertebra-http/src/workers/factory.rs:200-340` — `WorkerLifecycle::respawn` and `RingFactory::with_broker_config` [^http-factory]
- `src/rs/vertebra-http/src/workers/factory.rs:384-570` — `spawn_worker`, `spawn_all`, `attach_children`, `shutdown_workers` [^http-factory]
- `src/rs/vertebra-http/src/workers/supervisor.rs:135-185` — `Supervisor::poll_workers_with_readers` respawn branch [^http-supervisor]

## Symbol & Signature Contracts

1. **`src/rs/vertebra-http/src/workers/factory.rs`**:
   - Replace `#[cfg(unix)] broker_shm_fd: RawFd` on `WorkerLifecycle` and `RingFactory` with cross-platform `#[cfg(unix)] broker_shm_fd: RawFd` plus `#[cfg(windows)] broker_shm_handle: usize` (or unified `broker_shm_handle_value: Option<usize>` / `isize` formatting `VERTEBRA_BROKER_SHM_FD` on both platforms), and pass `REALTIME_GRANTS_ENV` (`vertebra_core::realtime::REALTIME_GRANTS_ENV`) on `#[cfg(any(unix, windows))]`.
   - In `RingFactory::with_broker_config`, call `process::make_inheritable(&pair.all_fds())` and `process::make_inheritable(&[broker_handle])` on both Unix and Windows (`ch02:t04`, `ch02:t07`).
   - Enable `WorkerLifecycle::respawn`, `RingFactory::spawn_worker`, `RingFactory::spawn_all`, and `RingFactory::shutdown_workers` on `#[cfg(any(unix, windows))]`:
     - In `spawn_worker` and `respawn`, export `VERTEBRA_BROKER_SHM_FD`, `VERTEBRA_BROKER_SHM_SIZE`, `VERTEBRA_BROKER_POOL_SIZE`, `VERTEBRA_BROKER_MAX_OVERFLOW`, and `VERTEBRA_BROKER_STMT_CAPACITY` on Windows as well as Unix (`#[cfg(target_os = "linux")]` keeps `set_parent_death_signal`).
     - In `shutdown_workers(children, timeout)`: on Unix send `SIGTERM`, wait up to `timeout`, then `child.kill()`; on Windows (`#[cfg(windows)]`) poll `try_wait` briefly and call `child.kill()` + `child.wait()` for any live child.
   - Update `#[cfg(test)]` tests (`worker_lifecycle_respawn_delay`, `circuit_breaker_tripped`, `factory_broker_colocates_statement_cache_and_reclaims_leases`) to spawn a cross-platform dummy child (for example `cmd /C exit 0` on Windows, `true` on Unix) so `cargo test -p vertebra-http` passes on Windows.
2. **`src/rs/vertebra-http/src/workers/supervisor.rs`**:
   - Remove `#[cfg(unix)]` around `lifecycle.respawn()` in `poll_workers_with_readers` so crashed workers respawn on Windows too.

## Edge Cases & Error Semantics

- **Windows test child process**: Tests that previously invoked `Command::new("true")` fail on Windows (`ENOENT`); guard dummy command selection with `#[cfg(windows)] Command::new("cmd").args(["/C", "exit", "0"])` vs `#[cfg(unix)] Command::new("true")`.
- **Null handle check**: Skip exporting `VERTEBRA_BROKER_SHM_FD` when `broker_shm_handle == 0` on Windows (or `< 0` on Unix).

## Public-Seam Test Blueprint

- **`src/rs/vertebra-http/src/workers/factory.rs`**:
  - Verify `RingFactory::with_broker_config` sets inheritable handles (`GetHandleInformation` `HANDLE_FLAG_INHERIT` on Windows, `FD_CLOEXEC == 0` on Unix) and `shutdown_workers` terminates live children cleanly.

## Verification

- `(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-http --all-targets -- -D warnings)`
- `cargo check --manifest-path src/rs/Cargo.toml -p vertebra-http --target x86_64-pc-windows-msvc --no-default-features`
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http workers`

## Acceptance Criteria

- `RingFactory` and `Supervisor` compile cleanly for `x86_64-pc-windows-msvc` and pass `vertebra-http` worker tests.
- `cargo fmt` and `cargo clippy` pass.

## Notes & Discoveries

- `cargo fmt --all -- --check`, `cargo clippy -p vertebra-http --all-targets -- -D warnings`, and `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http workers` pass on Linux (`x86_64-unknown-linux-gnu`) with `LD_LIBRARY_PATH` including `libpython3.12`.
- Cross-checking `cargo check --manifest-path src/rs/Cargo.toml -p vertebra-http --target x86_64-pc-windows-msvc --no-default-features` on this Linux host fails in `zstd-sys` and `aws-lc-sys` build scripts due to missing MSVC `lib.exe` and Windows SDK headers (`cc-rs` errors); Windows compilation and runtime execution of the `#[cfg(windows)]` branches and tests in `factory.rs` and `supervisor.rs` are verified by inspection only on Linux and await Windows CI (`ch02:t15`).
