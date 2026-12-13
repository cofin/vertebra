---
type: Task
id: "ch06:t37"
chapter_id: ch06-monolith-rewrites
title: "Move vertebra-http/src/assets.rs to assets/mod.rs and extract assets/tests.rs"
description: "Convert vertebra-http/src/assets.rs into assets/mod.rs and extract the 1,036-line #[cfg(test)] suite into assets/tests.rs while preserving #[cfg(test)] hooks on AssetManager."
worksheet_format: compact
status: stable
state: in_progress
priority: medium
verification_strategy: characterization
depends_on:
  - "ch06:t36"
read_set:
  - "src/rs/vertebra-http/src/assets.rs:265-285"
  - "src/rs/vertebra-http/src/assets.rs:840-935"
  - "src/rs/vertebra-http/src/assets.rs:1680-1715"
files:
  - src/rs/vertebra-http/src/assets.rs
  - src/rs/vertebra-http/src/assets/mod.rs
  - src/rs/vertebra-http/src/assets/tests.rs
tests:
  - src/rs/vertebra-http/src/assets/tests.rs
estimated_loc: 80
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: http-assets
    resource: "repo:src/rs/vertebra-http/src/assets.rs::AssetManager"
    title: "Static asset serving and isolation monolith"
tags:
  - refactoring
  - rust
  - http
  - modularity
---

# Task ch06:t37 — Move vertebra-http/src/assets.rs to assets/mod.rs and extract assets/tests.rs

## Objective & Scope Boundary

Convert `src/rs/vertebra-http/src/assets.rs` into `src/rs/vertebra-http/src/assets/mod.rs` and extract the inline `#[cfg(test)] mod tests` suite into `src/rs/vertebra-http/src/assets/tests.rs`[^http-assets].

## Bounded Read Manifest

- `src/rs/vertebra-http/src/assets.rs:265-285` — `AssetManager` struct including `#[cfg(test)] manifest` field.
- `src/rs/vertebra-http/src/assets.rs:840-935` — `#[cfg(test)]` `new`, `resolve_entry`, and `pub(crate) is_indexed` methods on `AssetManager`.
- `src/rs/vertebra-http/src/assets.rs:1680-1715` — start of `#[cfg(test)] mod tests`.

## Contracts & Edge Cases

- Delete `src/rs/vertebra-http/src/assets.rs`, move runtime code into `assets/mod.rs`, and move `#[cfg(test)] mod tests` contents into `assets/tests.rs` with `use super::*;`.
- Keep `#[cfg(test)]` fields and methods on `AssetManager` inside `assets/mod.rs` so `assets/tests.rs` (as child module `#[cfg(test)] mod tests;`) retains direct access without changing visibility outside the crate.
- Keep `pub(crate) fn is_indexed(&self) -> bool` intact for cross-module tests.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| All `assets::tests` | Run `cargo test -p vertebra-http --features tls,http3,compression assets::tests` | All static asset, range, sidecar, and COOP/COEP tests pass |
| Clippy and formatting | Run `rustfmt --edition 2024 --check` on touched files and `cargo clippy -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings` | Zero warnings |

## Verification

```bash
rustfmt --edition 2024 --check src/rs/vertebra-http/src/assets/mod.rs src/rs/vertebra-http/src/assets/tests.rs
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression assets::tests -q
```

## Acceptance Criteria

- `assets.rs` is replaced by `assets/mod.rs` and `assets/tests.rs`.
- `rustfmt`, `cargo clippy`, and all `assets::tests` pass.
