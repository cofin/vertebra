---
type: Task
id: "ch02:t07"
chapter_id: ch02-shm-and-windows-ipc
title: "Enable Windows RingPair handle inheritance and overflow responses (#418)"
description: "Expose region_handle on MpmcRing and SpscRing for Windows, generalize RingPairFds/from_inherited/from_env/to_env_vars for Windows handles and Event notifiers, and enable overflow response frames on Windows."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch02:t04"
  - "ch02:t06"
read_set:
  - "src/rs/vertebra-core/src/channel/mpmc.rs:251-265"
  - "src/rs/vertebra-core/src/channel/spsc.rs:242-255"
  - "src/rs/vertebra-core/src/transport/ring_pair.rs:145-189"
  - "src/rs/vertebra-core/src/transport/ring_pair.rs:286-340"
  - "src/rs/vertebra-core/src/transport/ring_pair.rs:445-560"
  - "src/rs/vertebra-core/src/transport/ring_pair.rs:1160-1415"
  - "src/rs/vertebra-core/src/transport/ring_pair.rs:1613-1739"
  - "src/rs/vertebra-core/src/transport/tests.rs:415-465"
files:
  - src/rs/vertebra-core/src/channel/mpmc.rs
  - src/rs/vertebra-core/src/channel/spsc.rs
  - src/rs/vertebra-core/src/transport/ring_pair.rs
tests:
  - src/rs/vertebra-core/src/transport/tests.rs
estimated_loc: 175
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: cdb3f5bce
sources:
  - id: core-mpmc
    resource: "repo:src/rs/vertebra-core/src/channel/mpmc.rs::MpmcRing::region_handle"
    title: "MPMC request ring handle accessor"
  - id: core-spsc
    resource: "repo:src/rs/vertebra-core/src/channel/spsc.rs::SpscRing::region_handle"
    title: "SPSC response ring handle accessor"
  - id: core-ring-pair
    resource: "repo:src/rs/vertebra-core/src/transport/ring_pair.rs::RingPair"
    title: "RingPair inherited handle descriptors and overflow responses"
tags:
  - windows
  - shm
  - transport
  - ring-pair
  - issue-418
completed_at: 2026-12-17T16:09:20Z
blocked_reason: null
---

## Objective & Scope Boundary

Enable `RingPair` handle inheritance (`RingPairFds`, `from_env`, `from_inherited`, `to_env_vars`) and `ResponseData` overflow regions on Windows for GitHub issue `#418`, connecting `MpmcRing`, `SpscRing`, `ShmRegion`, and Win32 Event `Notifier` across supervisor and worker processes [^core-mpmc] [^core-spsc] [^core-ring-pair].

Scope boundaries:
- `vertebra-http` `RingFactory` and `Supervisor` worker spawning live in `ch02:t08`.

## Bounded Read Manifest

- `src/rs/vertebra-core/src/channel/mpmc.rs:251-265` — `MpmcRing::region_handle` [^core-mpmc]
- `src/rs/vertebra-core/src/channel/spsc.rs:242-255` — `SpscRing::region_handle` [^core-spsc]
- `src/rs/vertebra-core/src/transport/ring_pair.rs:145-189` — `ResponseData::with_overflow_frame` and `deserialize` [^core-ring-pair]
- `src/rs/vertebra-core/src/transport/ring_pair.rs:286-340` — `TieredRingSet::from_inherited` and `attach_tier_ring` [^core-ring-pair]
- `src/rs/vertebra-core/src/transport/ring_pair.rs:445-560` — `send_response_inner`, `send_response_bytes`, `send_overflow_response` [^core-ring-pair]
- `src/rs/vertebra-core/src/transport/ring_pair.rs:1160-1415` — `RingPair::from_inherited`, `fd_set`, `from_env`, `all_fds` [^core-ring-pair]
- `src/rs/vertebra-core/src/transport/ring_pair.rs:1613-1739` — `RingPairFds` and `to_env_vars` [^core-ring-pair]
- `src/rs/vertebra-core/src/transport/tests.rs:415-465` — overflow envelope transport tests

## Symbol & Signature Contracts

1. **`src/rs/vertebra-core/src/channel/mpmc.rs` & `spsc.rs`**:
   - Expose `region_handle(&self) -> Option<crate::shm::ShmHandle>` on `#[cfg(any(unix, windows))]` (returning `Option<RawFd>` on Unix and `Option<RawHandle>` on Windows).
2. **`src/rs/vertebra-core/src/transport/ring_pair.rs`**:
   - Define `pub type RingHandle = crate::shm::ShmHandle;` (`RawFd` on Unix, `RawHandle` on Windows).
   - Enable `ResponseData::with_overflow_frame`, `TieredRingSet::{from_inherited, attach_tier_ring}`, `send_overflow_response`, `RingPair::{request_ring_handle, fd_set, from_env, from_inherited, all_fds}`, and `RingPairFds::{to_env_vars, all_fds}` on `#[cfg(any(unix, windows))]`.
   - On Windows:
     - Store `RawHandle` (`*mut c_void`) in `RingPairFds` fields and serialize handles in `to_env_vars` as `(handle as usize).to_string()` into `VERTEBRA_REQ_RING_FD`, `VERTEBRA_RESP_RING_{SMALL,MEDIUM,LARGE,XLARGE}_FD`, `VERTEBRA_REQ_NOTIFY_FD`, `VERTEBRA_RESP_NOTIFY_FD`, `VERTEBRA_CTRL_NOTIFY_FD` (no pipe `*_WRITE_FD` needed on Windows since Win32 Events are bidirectional handles).
     - In `RingPair::from_env`, parse each handle env var as `usize` and convert to `RawHandle` (`val as RawHandle`), rejecting `0` (`null`) handles with `RingPairError::EnvVar`, then construct `Notifier::from_raw_handle` and `ShmRegion::map`.
     - In `RingPair::all_fds(&self) -> Vec<RingHandle>`, return all 5 SHM mapping handles plus all 3 Win32 Event handles (`request_notifier`, `response_notifier`, `control_notifier`) so `process::make_inheritable` marks every handle inheritable on Windows.

## Edge Cases & Error Semantics

- **Windows handle validation in `from_env`**: Null (`0`) or unparseable `usize` handle strings return `RingPairError::EnvVar` cleanly instead of passing null handles into `MapViewOfFile` or `WaitForSingleObject`.
- **Overflow response temp cleanup**: `ResponseData::with_overflow_frame` unlinks the `"rs"` temp overflow region on Windows immediately after `open_named` so overflow payloads leave no leftover `%TEMP%\vtb-rs-*` files.

## Public-Seam Test Blueprint

- **`src/rs/vertebra-core/src/transport/tests.rs` & `ring_pair.rs`**:
  - Enable `tiered_ring_set_response_too_large` overflow assertion and `BatchSnapshot` overflow tests on `#[cfg(any(unix, windows))]`.
  - Add unit test verifying `RingPair::create` -> `fd_set()` -> `to_env_vars()` round-trips non-null handle strings on Windows and `RingPair::from_env` rejects missing/zero handles.

## Verification

- `(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-core --all-targets -- -D warnings)`
- `cargo check --manifest-path src/rs/Cargo.toml -p vertebra-core --target x86_64-pc-windows-msvc --no-default-features`
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core transport`

## Acceptance Criteria

- `RingPair` handle inheritance and overflow response framing compile cleanly for `x86_64-pc-windows-msvc` and pass `vertebra-core` transport tests.
- `cargo fmt` and `cargo clippy` pass.

## Notes & Discoveries

- Encoding Windows `RawHandle` as decimal `usize` preserves the exact `VERTEBRA_*_FD` environment contract used by `RingFactory` and `init_transport(mode="shm")`.
- Replaced `#[cfg(not(target_os = "linux"))]` with `#[cfg(all(unix, not(target_os = "linux")))]` on pipe `*_WRITE_FD` fields and branches so Windows uses only the 3 bidirectional Event handle env vars (`VERTEBRA_{REQ,RESP,CTRL}_NOTIFY_FD`).
- `cargo check --manifest-path src/rs/Cargo.toml -p vertebra-core --target x86_64-pc-windows-msvc --no-default-features` passed on Linux; `--tests` for `x86_64-pc-windows-msvc` requires MSVC `lib.exe` for dev-dependencies (`alloca`, `aws-lc-sys`, `ring`), so Windows test compilation and runtime execution of Windows `RingPair` handle inheritance and `%TEMP%\vtb-rs-*` overflow framing await the `windows-latest` CI job (`ch02:t15`).
- Workspace-wide `make lint` was skipped to avoid touching concurrent `ch02:t10`/`ch02:t11` files (`vertebra-py`, `_vertebra.pyi`); Rust formatting, `vertebra-core` Clippy, and `vertebra-core transport` tests passed.
