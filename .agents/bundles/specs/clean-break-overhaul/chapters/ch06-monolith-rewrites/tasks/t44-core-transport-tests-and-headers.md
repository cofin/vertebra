---
type: Task
id: "ch06:t44"
chapter_id: ch06-monolith-rewrites
title: "Extract vertebra-core/src/transport/{tests,headers}.rs from transport/mod.rs"
description: "Extract the inline #[cfg(test)] suite into transport/tests.rs and compact header/path-parameter wire codecs into transport/headers.rs from transport/mod.rs."
worksheet_format: compact
status: stable
state: in_progress
priority: high
verification_strategy: characterization
depends_on:
  - "ch06:t42"
read_set:
  - "src/rs/vertebra-core/src/transport/mod.rs:1950-2075"
files:
  - src/rs/vertebra-core/src/transport/mod.rs
  - src/rs/vertebra-core/src/transport/tests.rs
  - src/rs/vertebra-core/src/transport/headers.rs
tests:
  - src/rs/vertebra-core/src/transport/tests.rs
estimated_loc: 110
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: core-transport
    resource: "repo:src/rs/vertebra-core/src/transport/mod.rs::BatchSnapshot"
    title: "Transport header codecs and inline test suite"
tags:
  - refactoring
  - rust
  - ipc
  - modularity
---

# Task ch06:t44 — Extract vertebra-core/src/transport/{tests,headers}.rs from transport/mod.rs

## Objective & Scope Boundary

Extract `src/rs/vertebra-core/src/transport/tests.rs` and `src/rs/vertebra-core/src/transport/headers.rs` from `src/rs/vertebra-core/src/transport/mod.rs`[^core-transport]. Preserve all upstream `ch01` Wire Protocol v2 (`TransportNode` 64B, `VRE2`), `ch04` exact-size header/path-param buffers, and `ch05` `DataSlab`/`TransportArena`/`BufferPool` removals.

## Bounded Read Manifest

- `src/rs/vertebra-core/src/transport/mod.rs:1950-2075` — `iter_raw_headers`, `push_compact_pair`, `encode_headers_compact`, `encode_path_params`, `decode_headers_raw`, and `#[cfg(test)] mod tests`.

## Contracts & Edge Cases

- `src/rs/vertebra-core/src/transport/headers.rs`:
  - Own `iter_raw_headers`, `push_compact_pair`, `encode_headers_compact`, `encode_path_params`, and `decode_headers_raw`.
- `src/rs/vertebra-core/src/transport/tests.rs`:
  - Own the full extracted `#[cfg(test)] mod tests` suite with `use super::*;`.
- `src/rs/vertebra-core/src/transport/mod.rs`:
  - Declare `mod headers;` and `#[cfg(test)] mod tests;`, re-exporting `pub use headers::{decode_headers_raw, encode_headers_compact, encode_path_params, iter_raw_headers, push_compact_pair};`.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| All `transport::tests` | Run `cargo test -p vertebra-core transport::tests` | All node, snapshot, overflow, and header codec tests pass |
| Clippy and formatting | Run file-scoped `rustfmt --edition 2024 --check` and `cargo clippy -p vertebra-core --all-targets -- -D warnings` | Zero warnings |

## Verification

```bash
rustfmt --edition 2024 --check src/rs/vertebra-core/src/transport/mod.rs src/rs/vertebra-core/src/transport/tests.rs src/rs/vertebra-core/src/transport/headers.rs
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core transport::tests -q
```

## Acceptance Criteria

- `transport/tests.rs` and `transport/headers.rs` are extracted from `transport/mod.rs`.
- Public exports `vertebra_core::transport::*` remain unchanged and all checks pass.
