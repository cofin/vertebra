---
type: Task
id: "ch02:t09"
chapter_id: ch02-shm-and-windows-ipc
title: "Enable Topology::Shm and multi-worker SHM orchestration on Windows in vertebra-http (#418)"
description: "Select Topology::Shm for workers > 1 on Windows in ServerConfig::from_env and run RingFactory, ShmDispatcher, ResponseReaderRegistry, and Supervisor on Windows in main.rs."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch02:t06"
  - "ch02:t08"
read_set:
  - "src/rs/vertebra-http/src/config/mod.rs:524-548"
  - "src/rs/vertebra-http/src/main.rs:924-1025"
  - "src/rs/vertebra-http/src/main.rs:1129-1185"
  - "src/rs/vertebra-http/src/main.rs:1213-1287"
  - "src/rs/vertebra-http/src/config/tests.rs:700-753"
files:
  - src/rs/vertebra-http/src/config/mod.rs
  - src/rs/vertebra-http/src/main.rs
tests:
  - src/rs/vertebra-http/src/config/tests.rs
estimated_loc: 105
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: http-config
    resource: "repo:src/rs/vertebra-http/src/config/mod.rs::ServerConfig::from_env"
    title: "Server topology and worker count resolution"
  - id: http-main
    resource: "repo:src/rs/vertebra-http/src/main.rs::run_server"
    title: "Server SHM topology startup and worker shutdown"
tags:
  - windows
  - shm
  - server
  - config
  - issue-418
---

## Objective & Scope Boundary

Enable `Topology::Shm` selection and multi-worker SHM server orchestration on Windows in `vertebra-http` for GitHub issue `#418`, removing the `#[cfg(unix)]` blocks that previously forced Windows `Topology::Shm` back onto `BatchBridge` [^http-config] [^http-main].

Scope boundaries:
- Keep `EmbeddedSupervisor` (`SO_REUSEPORT` multi-process embedded) `#[cfg(unix)]`.

## Bounded Read Manifest

- `src/rs/vertebra-http/src/config/mod.rs:524-548` — `VERTEBRA_TOPOLOGY` and `VERTEBRA_WORKERS` resolution [^http-config]
- `src/rs/vertebra-http/src/main.rs:924-1025` — `Topology::Shm` `RingFactory` / `ShmDispatcher` setup [^http-main]
- `src/rs/vertebra-http/src/main.rs:1129-1185` — `shm.set_pubsub_sink`, `state.sse_hub.set_detach_sink`, `pubsub_forwarder`, and `discovery_forwarder` [^http-main]
- `src/rs/vertebra-http/src/main.rs:1213-1287` — SHM reader join and worker shutdown [^http-main]
- `src/rs/vertebra-http/src/config/tests.rs:700-753` — `ServerConfig` topology/worker unit tests

## Contracts & Edge Cases

1. **`src/rs/vertebra-http/src/config/mod.rs`**:
   - Change `#[cfg(all(unix, not(Py_GIL_DISABLED)))]` (line 539) to `#[cfg(not(Py_GIL_DISABLED))]` so `VERTEBRA_WORKERS > 1` selects `Topology::Shm` on Windows unless `VERTEBRA_TOPOLOGY=embedded` is explicit; keep `#[cfg(unix)]` on `config.reuse_port = true`.
2. **`src/rs/vertebra-http/src/main.rs`**:
   - Change `#[cfg(all(feature = "python", unix))]` and `#[cfg(unix)]` around `shm_factory`, `shm_readers`, `shm_supervisor`, `Topology::Shm` initialization (including `SharedGrantTable::create` and `factory.spawn_all`), the four SHM bridge/forwarder blocks at lines 1129-1185 (`shm.set_pubsub_sink`, `state.sse_hub.set_detach_sink`, `pubsub_forwarder`, and `discovery_forwarder`), and SHM shutdown (lines 1213-1287) to `#[cfg(all(feature = "python", any(unix, windows)))]` / `#[cfg(any(unix, windows))]`. Keep `#[cfg(not(any(unix, windows)))]` as the fallback branch.
   - Keep `EmbeddedSupervisor` (`config.topology == Topology::Embedded && config.workers.count > 1`) guarded by `#[cfg(all(feature = "python", unix))]`.
3. **`src/rs/vertebra-http/src/config/tests.rs`**:
   - Add a unit test verifying `VERTEBRA_WORKERS=2` resolves `Topology::Shm` (when not free-threaded) and explicit `VERTEBRA_TOPOLOGY=shm` stays `Topology::Shm` on all platforms.

## Test Matrix

- `src/rs/vertebra-http/src/config/tests.rs`: `ServerConfig` `Topology::Shm` selection with `VERTEBRA_WORKERS=2` and explicit `VERTEBRA_TOPOLOGY=shm`.

## Verification

- `(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-http --all-targets -- -D warnings)`
- `cargo check --manifest-path src/rs/Cargo.toml -p vertebra-http --target x86_64-pc-windows-msvc --no-default-features`
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http config`

## Acceptance Criteria

- `vertebra-http` selects and runs `Topology::Shm` multi-process workers on Windows and compiles cleanly for `x86_64-pc-windows-msvc`.
- `cargo fmt`, `cargo clippy`, and `vertebra-http` config tests pass.
