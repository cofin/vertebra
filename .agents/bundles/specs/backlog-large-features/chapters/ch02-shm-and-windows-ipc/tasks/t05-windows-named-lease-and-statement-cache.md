---
type: Task
id: "ch02:t05"
chapter_id: ch02-shm-and-windows-ipc
title: "Enable named ShmLeaseTable and ShmStatementCache on Windows (#418)"
description: "Remove Unix-only guards on map_shm_error, ShmLeaseTable named create/open/open_or_create constructors, and ShmStatementCache::open_or_create_named/unlink so named broker segments work on Windows."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch02:t03"
read_set:
  - "src/rs/vertebra-core/src/broker/mod.rs:189-225"
  - "src/rs/vertebra-core/src/broker/lease/mod.rs:279-435"
  - "src/rs/vertebra-core/src/broker/statement_cache.rs:159-212"
  - "src/rs/vertebra-core/src/broker/lease/tests.rs:1-40"
files:
  - src/rs/vertebra-core/src/broker/mod.rs
  - src/rs/vertebra-core/src/broker/lease/mod.rs
  - src/rs/vertebra-core/src/broker/statement_cache.rs
tests:
  - src/rs/vertebra-core/src/broker/lease/tests.rs
estimated_loc: 85
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: cdb3f5bce
sources:
  - id: broker-mod
    resource: "repo:src/rs/vertebra-core/src/broker/mod.rs::map_shm_error"
    title: "SHM to BrokerError mapping"
  - id: lease-mod
    resource: "repo:src/rs/vertebra-core/src/broker/lease/mod.rs::ShmLeaseTable"
    title: "Named ShmLeaseTable constructors"
  - id: stmt-cache
    resource: "repo:src/rs/vertebra-core/src/broker/statement_cache.rs::ShmStatementCache"
    title: "Named ShmStatementCache constructors"
tags:
  - broker
  - windows
  - shm
  - rust
  - issue-418
completed_at: 2026-12-17T16:00:28Z
blocked_reason: null
---

## Objective & Scope Boundary

Enable named `ShmLeaseTable` and `ShmStatementCache` creation, attachment, and unlinking on Windows for GitHub issue `#418` by lifting `#[cfg(unix)]` guards in `broker/mod.rs`, `broker/lease/mod.rs`, and `broker/statement_cache.rs` atop `ch02:t03` [^broker-mod] [^lease-mod] [^stmt-cache].

Scope boundaries:
- Build atop `backlog-fixes` `ch08:t25` configurable `max_partitions` constructors (`*_with_partitions` / `*_with_config`).
- Leave `DIALECT_TAG_*` additions to `ch03-broker-and-change-streams`.

## Bounded Read Manifest

- `src/rs/vertebra-core/src/broker/mod.rs:189-225` — `map_shm_error` and `libc_errno` [^broker-mod]
- `src/rs/vertebra-core/src/broker/lease/mod.rs:279-435` — `create_with_statements`, `open_with_statements`, and `open_or_create_with_statements` [^lease-mod]
- `src/rs/vertebra-core/src/broker/statement_cache.rs:159-212` — `open_or_create_named` and `unlink` [^stmt-cache]
- `src/rs/vertebra-core/src/broker/lease/tests.rs:1-40` — lease table unit tests

## Contracts & Edge Cases

1. **`src/rs/vertebra-core/src/broker/mod.rs`**:
   - Enable `use crate::shm::ShmError` and `map_shm_error(err: ShmError, name: &str) -> BrokerError` on `#[cfg(any(unix, windows))]`, replacing `libc_errno` with cross-platform `io_err.raw_os_error().unwrap_or(5)`.
2. **`src/rs/vertebra-core/src/broker/lease/mod.rs`**:
   - Change `#[cfg(unix)]` to `#[cfg(any(unix, windows))]` on `use super::map_shm_error`, `use crate::shm::{NamedAttach, ShmError}`, `create_with_statements`, `open_with_statements`, `open_or_create_with_statements` (and their `*_with_partitions` variants from `backlog-fixes` `ch08:t25`), and `ShmLeaseTable::unlink` / `region_handle` (`#[cfg(windows)]` returning `Option<RawHandle>`).
3. **`src/rs/vertebra-core/src/broker/statement_cache.rs`**:
   - Change `#[cfg(unix)]` to `#[cfg(any(unix, windows))]` on `open_or_create_named` and `unlink` (`self._region.as_ref().is_some_and(|r| r.unlink_now())`).
4. **`src/rs/vertebra-core/src/broker/lease/tests.rs`**:
   - Enable `from_fd` and named `ShmLeaseTable` tests on `#[cfg(any(unix, windows))]`.

## Test Matrix

- `src/rs/vertebra-core/src/broker/lease/tests.rs`: Run existing and cross-platform named/from_fd `ShmLeaseTable` tests under `#[cfg(any(unix, windows))]`.

## Verification

- `(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-core --all-targets -- -D warnings)`
- `cargo check --manifest-path src/rs/Cargo.toml -p vertebra-core --target x86_64-pc-windows-msvc --no-default-features`
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core broker::lease`

## Acceptance Criteria

- Named `ShmLeaseTable` and `ShmStatementCache` paths compile cleanly for `x86_64-pc-windows-msvc` and pass `broker::lease` tests.
- `cargo fmt` and `cargo clippy` pass.

## Notes & Discoveries

- `ShmLeaseTable::region_handle` already returns `Option<crate::shm::ShmHandle>` (`RawHandle` on Windows, `RawFd` on Unix), so no signature change was required.
- `test_publish_channel_evicting_ready_slot_unlinks_overflow_frame` in `src/rs/vertebra-core/src/broker/lease/tests.rs` remains `#[cfg(unix)]` because `crate::ipc::encode_shm_pubsub_channel_frame` overflow creation is still `#[cfg(unix)]` outside `ch02:t05` scope.
- `cargo check --manifest-path src/rs/Cargo.toml -p vertebra-core --target x86_64-pc-windows-msvc --no-default-features` passes for the library target; `cargo check --tests` for `x86_64-pc-windows-msvc` fails on Linux in dev-dependencies (`alloca`/`aws-lc-sys` requiring `lib.exe`), and live Windows host execution of `broker::lease` tests remains unverified.
- `make lint` (with `UV_CACHE_DIR=/tmp/uv-cache` due to sandbox read-only cache dir) passes TS (Biome + tsc), Python (Ruff + Mypy + Pyright + extras/metadata), and Rust (rustfmt + clippy), but fails at `stubtest` with 22 pre-existing runtime/stub mismatches on `_bigquery`, `_mssql`, `_duckdb`, `_oracle`, `_postgres`, and `_sqlite` because native Python extension `.so` binaries were not rebuilt (`make dev` not run).
