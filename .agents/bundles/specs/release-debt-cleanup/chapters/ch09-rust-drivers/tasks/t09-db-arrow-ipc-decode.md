---
type: Task
id: "ch09-rust-drivers:t09"
chapter_id: ch09-rust-drivers
title: "Hoist Arrow IPC and VTBARROW decode into vertebra-db"
description: "Add decode_arrow_ipc and decode_arrow_ipc_or_vtbarrow to vertebra-db under arrow-ffi and replace the five driver copies."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch09-rust-drivers:t03"
read_set:
  - "src/rs/vertebra-db/Cargo.toml"
  - "src/rs/vertebra-db/src/lib.rs"
  - "src/rs/vertebra-db/src/arrow_ffi.rs"
  - "src/rs/vertebra-db/src/arrow_shm.rs::ShmArrowFrameHeader"
  - "src/rs/vertebra-oracle/src/arrow.rs::decode_arrow_ipc_or_vtbarrow"
  - "src/rs/vertebra-sqlite/src/arrow_bridge.rs::decode_arrow_ipc_or_vtbarrow"
  - "src/rs/vertebra-mysql/src/arrow_ipc.rs::decode_arrow_ipc_to_ffi_input"
  - "src/rs/vertebra-spanner/src/arrow_ipc.rs::decode_arrow_ipc_to_ffi_input"
  - "src/rs/vertebra-mssql/src/bulk_load.rs::decode_arrow_ipc_input"
files:
  - "src/rs/vertebra-db/Cargo.toml"
  - "src/rs/vertebra-db/src/arrow_ffi.rs"
  - "src/rs/vertebra-db/src/lib.rs"
  - "src/rs/vertebra-oracle/src/arrow.rs"
  - "src/rs/vertebra-sqlite/src/arrow_bridge.rs"
  - "src/rs/vertebra-mysql/src/arrow_ipc.rs"
  - "src/rs/vertebra-spanner/src/arrow_ipc.rs"
  - "src/rs/vertebra-mssql/src/bulk_load.rs"
  - "src/rs/Cargo.lock"
  - "src/rs/vertebra-db/tests/arrow_ffi_tests.rs"
tests:
  - "src/rs/vertebra-db/tests/arrow_ffi_tests.rs"
  - "src/rs/vertebra-sqlite/tests/sqlite_client.rs"
estimated_loc: 260
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: fbcbbc75
last_verified_commit: 19dc7258
verification_evidence: "vertebra-db::arrow_ffi decode + 6 arrow_ffi_tests + 0 redis/valkey arrow deps"
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Parent cleanup specification and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md
    title: "Scout audit: Rust Driver Crates"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md
    title: "Chapter contracts, keep list, and invariants"
tags:
  - arrow
  - vertebra-db
  - duplication
---

# Hoist Arrow IPC and VTBARROW decode into vertebra-db

## Objective & Scope Boundary

Five drivers decode Arrow IPC stream, file, or `VTBARROW` frames with the same body and a different error type (finding 8) [^scout]. Move the body into `vertebra-db` and keep each driver's error type and empty-input behavior at its call site. Class `equivalent`.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-db/Cargo.toml`
- `src/rs/vertebra-db/src/lib.rs`
- `src/rs/vertebra-db/src/arrow_ffi.rs`
- `src/rs/vertebra-db/src/arrow_shm.rs::ShmArrowFrameHeader`
- `src/rs/vertebra-oracle/src/arrow.rs::decode_arrow_ipc_or_vtbarrow`
- `src/rs/vertebra-sqlite/src/arrow_bridge.rs::decode_arrow_ipc_or_vtbarrow`
- `src/rs/vertebra-mysql/src/arrow_ipc.rs::decode_arrow_ipc_to_ffi_input`
- `src/rs/vertebra-spanner/src/arrow_ipc.rs::decode_arrow_ipc_to_ffi_input`
- `src/rs/vertebra-mssql/src/bulk_load.rs::decode_arrow_ipc_input`

## Contracts & Edge Cases

- Add `pub fn decode_arrow_ipc(bytes: &[u8]) -> Result<ArrowFfiInput, String>` (stream or file) and `pub fn decode_arrow_ipc_or_vtbarrow(bytes: &[u8]) -> Result<ArrowFfiInput, String>` to `vertebra-db/src/arrow_ffi.rs`. Re-export both from `lib.rs` under `#[cfg(feature = "arrow-ffi")]`.
- Empty input returns `ArrowFfiInput::from_batches(Arc::new(Schema::empty()), Vec::new())`.
- `vertebra-db/Cargo.toml`: add `arrow-ipc = { workspace = true, optional = true }` to `[dependencies]` and `"dep:arrow-ipc"` to the `arrow-ffi` feature. The dev-dependency stays.
- `VTBARROW` framing uses `ShmArrowFrameHeader`; if that type lives behind `arrow-shm`, gate `decode_arrow_ipc_or_vtbarrow` on `all(feature = "arrow-ffi", feature = "arrow-shm")`.
- Oracle keeps its empty-payload error with an `is_empty()` check before calling the shared function.
- MSSQL calls `decode_arrow_ipc` (no `VTBARROW`), matching today's accepted input.
- Each driver maps `String` errors into its own data error. Keep the existing message prefixes.
- Redis and Valkey do not enable `arrow-ffi`; confirm with `cargo tree -p vertebra-redis -e normal | grep -c arrow` returning `0`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Stream, file, VTBARROW, empty, truncated frame | new cases in `arrow_ffi_tests.rs` | Decode or `Err` as today. |
| Oracle empty payload | `b""` | Still an error. |
| Redis wheel isolation | `cargo tree -p vertebra-redis -e normal` | No `arrow-*` crate. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db --features arrow-ffi,arrow-shm --test arrow_ffi_tests --quiet
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-oracle -p vertebra-sqlite -p vertebra-mysql -p vertebra-spanner -p vertebra-mssql --all-targets --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sqlite --test sqlite_client --quiet
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- One decode body remains, in `vertebra-db`.
- `vertebra-redis` and `vertebra-valkey` dependency trees hold no Arrow crate.
- Stubtest passes for the five touched extensions.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
