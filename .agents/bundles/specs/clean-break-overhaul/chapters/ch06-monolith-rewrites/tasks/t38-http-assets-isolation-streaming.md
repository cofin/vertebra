---
type: Task
id: "ch06:t38"
chapter_id: ch06-monolith-rewrites
title: "Extract vertebra-http/src/assets/{isolation,streaming}.rs"
description: "Extract cross-origin isolation policy types into assets/isolation.rs and pooled file streaming and byte-range reading into assets/streaming.rs."
worksheet_format: compact
status: stable
state: in_progress
priority: medium
verification_strategy: characterization
depends_on:
  - "ch06:t37"
read_set:
  - "src/rs/vertebra-http/src/assets/mod.rs::CrossOriginIsolationPolicy"
  - "src/rs/vertebra-http/src/assets/mod.rs::stream_file"
files:
  - src/rs/vertebra-http/src/assets/mod.rs
  - src/rs/vertebra-http/src/assets/isolation.rs
  - src/rs/vertebra-http/src/assets/streaming.rs
tests:
  - src/rs/vertebra-http/src/assets/tests.rs
estimated_loc: 180
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: http-assets
    resource: "repo:src/rs/vertebra-http/src/assets.rs::CrossOriginIsolationPolicy"
    title: "Cross-origin isolation policy and pooled file streaming"
tags:
  - refactoring
  - rust
  - http
  - modularity
---

# Task ch06:t38 — Extract vertebra-http/src/assets/{isolation,streaming}.rs

## Objective & Scope Boundary

Extract cross-origin isolation headers/policy into `src/rs/vertebra-http/src/assets/isolation.rs` and file streaming/byte-range helpers into `src/rs/vertebra-http/src/assets/streaming.rs` from `assets/mod.rs`[^http-assets].

## Bounded Read Manifest

- `src/rs/vertebra-http/src/assets/mod.rs::CrossOriginIsolationPolicy` — `CROSS_ORIGIN_*` header constants, `CrossOriginIsolationMode`, `CrossOriginIsolationPolicy`, `valid_isolation_path`, `relative_to_prefix`, `varies_on_fetch_destination`.
- `src/rs/vertebra-http/src/assets/mod.rs::stream_file` — `AssetBody`, `StaticAssetResponse`, `STREAM_*` constants, `FRAME_POOL`, `PooledFrame`, `FileCursor`, `FileStream`, `RangePlan`, `OpenedFile`, `open_and_read`, `parse_byte_range`.

## Contracts & Edge Cases

- `src/rs/vertebra-http/src/assets/isolation.rs`:
  - Own `CrossOriginIsolationMode`, `CrossOriginIsolationPolicy`, and its path/header helpers; re-exported via `pub use isolation::{CrossOriginIsolationMode, CrossOriginIsolationPolicy};` in `assets/mod.rs`.
- `src/rs/vertebra-http/src/assets/streaming.rs`:
  - Own `AssetBody`, `StaticAssetResponse`, `STREAM_THRESHOLD_BYTES`, `STREAM_FRAME_BYTES`, `stream_file`, `PooledFrame`, `FileCursor`, `FileStream`, `RangePlan`, `OpenedFile`, `open_and_read`, and `parse_byte_range`; re-export `pub(crate)` items in `assets/mod.rs`.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| All `assets::tests` | Run `cargo test -p vertebra-http --features tls,http3,compression assets::tests` | All isolation, streaming, and byte-range tests pass |
| Clippy and formatting | Run `rustfmt --edition 2024 --check` on touched files and `cargo clippy -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings` | Zero warnings |

## Verification

```bash
rustfmt --edition 2024 --check src/rs/vertebra-http/src/assets/mod.rs src/rs/vertebra-http/src/assets/isolation.rs src/rs/vertebra-http/src/assets/streaming.rs
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression assets::tests -q
```

## Acceptance Criteria

- `assets/isolation.rs` and `assets/streaming.rs` are cleanly extracted with identical `vertebra_http::assets::*` exports.
- All static checks and `assets::tests` pass.
