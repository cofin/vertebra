---
type: Task
id: "ch01:t04"
chapter_id: ch01-optional-pyo3-and-upgrades
title: "Verify zero-libpython pure-Rust linkage and update tech-stack.md"
description: "Add a pure-Rust integration test linking vertebra-storage and all 14 driver crates with default-features = false, assert zero libpython symbols via otool -L / ldd, exercise set_embedded_runtime_handle without pyo3, and update OKF tech-stack.md."
status: stable
state: completed
priority: P0
verification_strategy: integration_acceptance
worksheet_format: compact
depends_on:
  - "ch01:t03"
read_set:
  - crates/vertebra-test-support/Cargo.toml
  - crates/vertebra-core/Cargo.toml
  - crates/vertebra-http/Cargo.toml
  - .agents/bundles/product/tech-stack.md
files:
  - Cargo.lock
  - crates/vertebra-test-support/Cargo.toml
  - crates/vertebra-test-support/src/lib.rs
  - crates/vertebra-test-support/src/pure_rust_verify.rs
  - .agents/bundles/product/tech-stack.md
tests:
  - crates/vertebra-test-support/tests/pure_rust_link.rs
estimated_loc: 180
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: null
claimed_at: null
commit: "5bbd4fffe"
last_verified_at: "2027-01-02T00:20:00Z"
last_verified_commit: "5bbd4fffe"
verification_evidence: "cargo tree confirms 0 pyo3 in pure-rust-verify; PYO3_PYTHON=/nonexistent/python pure_rust_link 3/3 passed (zero libpython/Python.framework via otool -L, set_embedded_runtime_handle + ObjectStoreEngine roundtrip, all 15 crates linked); clippy --all-features -D warnings and workspace check exit 0; tech-stack.md synced"
sources:
  - id: test-support-cargo
    resource: repo:crates/vertebra-test-support/Cargo.toml
    title: "Dev-only test-support crate excluded from shipped wheels"
  - id: core-cargo
    resource: repo:crates/vertebra-core/Cargo.toml
    title: "vertebra-core feature definitions"
  - id: http-cargo
    resource: repo:crates/vertebra-http/Cargo.toml
    title: "vertebra-http crate manifest with optional python feature"
  - id: tech-stack
    resource: repo:.agents/bundles/product/tech-stack.md
    title: "OKF technology stack documentation"
tags:
  - pure-rust
  - verification
  - libpython
  - okf-docs
---

# `ch01:t04` — Pure-Rust Zero-`libpython` Link Verification & `tech-stack.md` Sync

## Objective & Scope Boundary

Prove with an executable integration binary that linking `vertebra-storage` and all 14 database driver crates together with `default-features = false` produces zero `libpython` dynamic links and zero `PyInit__native` symbol collisions, verify `set_embedded_runtime_handle` works without `pyo3`, and update `.agents/bundles/product/tech-stack.md`.

- **In scope**: Adding an opt-in `pure-rust-verify` feature and `tests/pure_rust_link.rs` (`required-features = ["pure-rust-verify"]`) in `crates/vertebra-test-support`, checking `otool -L` / `ldd` against `std::env::current_exe()`, verifying `vertebra-http --no-default-features`, and syncing `.agents/bundles/product/tech-stack.md` in present tense.
- **Out of scope**: Adding a new workspace crate under `crates/`, modifying CI workflow YAML, or modifying production Python wheels.

## Bounded Read Manifest

- `crates/vertebra-test-support/Cargo.toml`[^test-support-cargo]
- `crates/vertebra-core/Cargo.toml`[^core-cargo]
- `crates/vertebra-http/Cargo.toml`[^http-cargo]
- `.agents/bundles/product/tech-stack.md`[^tech-stack]

## Contracts & Edge Cases

- **Opt-In Verification Feature**: In `crates/vertebra-test-support/Cargo.toml` (`publish = false`, already excluded from production builds and coverage thresholds), declare optional `default-features = false` dependencies on `vertebra-storage` and all 14 driver crates plus `vertebra-core` (`features = ["runtime"]`) and `vertebra-db` (`features = ["runtime", "arrow-shm"]`), activated only by `pure-rust-verify` (not in `default = []`). Register `[[test]] name = "pure_rust_link" required-features = ["pure-rust-verify"]`.
- **Runtime Handle Without PyO3**: Inside `pure_rust_link.rs`, construct a multi-thread `tokio::runtime::Runtime`, call `vertebra_core::runtime::set_embedded_runtime_handle(rt.handle().clone())`, assert `vertebra_core::runtime::runtime_handle().id() == rt.handle().id()`, and run `vertebra_db::runtime::block_on_db` against an async closure and an in-memory `vertebra_storage` `ObjectStoreEngine` (`memory://`) put/get round-trip.
- **All-Crate Linking & Zero `libpython` Assertion**: Reference concrete pure-Rust symbols (config/error/client types) from `vertebra-storage` and all 14 driver crates inside `pure_rust_link.rs` so the linker links every rlib (catching duplicate `PyInit__native` symbols immediately). Inspect `std::env::current_exe()` via `otool -L` (macOS) or `ldd` (Linux) and fail if output mentions `libpython` or `Python.framework` (case-insensitive).
- **OKF Sync (`tech-stack.md`)**: Update `.agents/bundles/product/tech-stack.md` in present tense with the upgraded package/driver versions from `ch01:t01`, `vertebra-core`/`vertebra-db` `runtime` features, and `default = ["pyo3"]` optional PyO3 support across all 15 crates while keeping the `<!-- truth: start -->` block `<= 40` lines and `sources` matched 1:1 with footnotes.

## Test Matrix

| Test | Target | Assertion |
| --- | --- | --- |
| `pure_rust_binary_has_zero_libpython_links` | `vertebra-test-support --no-default-features --features pure-rust-verify` | `otool -L` / `ldd` on `current_exe()` contains zero `libpython` / `Python.framework` entries |
| `embedded_runtime_handle_works_without_pyo3` | `vertebra-test-support --no-default-features --features pure-rust-verify` | `set_embedded_runtime_handle` registers handle and `block_on_db` executes `ObjectStoreEngine` `memory://` round-trip |
| `links_all_fifteen_pure_rust_crates` | `vertebra-test-support --no-default-features --features pure-rust-verify` | Links `vertebra-storage` + all 14 driver rlibs simultaneously with zero `PyInit__native` collision |
| `okf_and_review_check` | `.agents/bundles/product/tech-stack.md` | `flow okf validate --strict --json` and `make review-check` exit 0 |

## Verification

```bash
cargo test -p vertebra-test-support --no-default-features --features pure-rust-verify --test pure_rust_link --quiet && cargo check -p vertebra-http --no-default-features && flow okf validate --strict --json && make review-check
```

## Acceptance Criteria

- `pure_rust_link` links `vertebra-storage` and all 14 driver crates with `default-features = false` and passes `otool -L` / `ldd` zero-`libpython` verification.
- `set_embedded_runtime_handle`, `runtime_handle`, and `block_on_db` execute cleanly with zero `pyo3` in the dependency graph.
- `.agents/bundles/product/tech-stack.md` reflects upgraded dependency versions and optional `pyo3` features and passes strict OKF validation.

[^test-support-cargo]: `crates/vertebra-test-support/Cargo.toml` — Dev-only `test-support` crate excluded from shipped wheels.
[^core-cargo]: `crates/vertebra-core/Cargo.toml` — `vertebra-core` feature definitions.
[^http-cargo]: `crates/vertebra-http/Cargo.toml` — `vertebra-http` crate manifest with optional `python` feature.
[^tech-stack]: `.agents/bundles/product/tech-stack.md` — OKF technology stack documentation.
