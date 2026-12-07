---
type: Task
id: "ch12-tooling-enforcement:t27"
chapter_id: ch12-tooling-enforcement
title: "Add Clippy workspace lints"
description: "Add a [workspace.lints] block, opt every member crate in, allow too_many_arguments once instead of 135 times, and require reasons on remaining allows."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/rs/Cargo.toml"
  - "src/rs/vertebra-bundler/src/lib.rs"
files:
  - "src/rs/Cargo.toml"
  - "src/rs/vertebra-*/Cargo.toml"
  - "src/rs/vertebra-*/src/**/*.rs"
tests: []
estimated_loc: 320
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T11:30:14Z"
last_verified_commit: 193402c0
last_reviewed_commit: null
verification_evidence: "17/17 crates inherit [workspace.lints]; 0 bare allows; 0 too_many_arguments; cargo clippy --workspace --all-targets -D warnings passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T11:30:14Z"
commit: 193402c0
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md
    title: "Scout audit: TypeScript Client, Tools, and Lint Enforcement"
  - id: cargo
    resource: src/rs/Cargo.toml
    title: "Rust workspace manifest"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec, requirements, and Owner Approval Register"
tags:
  - rust
  - clippy
  - enforcement
---

# Add Clippy workspace lints

## Objective & Scope Boundary

The Rust workspace has no `[workspace.lints]`, `clippy.toml`, or `rustfmt.toml` [^scout] [^cargo]. Source carries 135 `#[allow(clippy::too_many_arguments)]` attributes and about 45 other allows without reasons. This task adds workspace lints and makes every remaining allow explain itself.

## Bounded Read Manifest

- `src/rs/Cargo.toml` [^cargo]
- `git grep -n -E "#!?\[allow\(" -- 'src/rs/*.rs'`
- `vertebra-bundler/src/lib.rs` crate-level `#![allow(clippy::useless_conversion)]`

## Contracts & Edge Cases

- `[workspace.lints.rust]`: `unsafe_op_in_unsafe_fn = "deny"`.
- `[workspace.lints.clippy]`: `too_many_arguments = "allow"` (PyO3 signatures mirror Python keyword arguments), `allow_attributes_without_reason = "warn"`, `redundant_clone = "warn"`, `dbg_macro = "warn"`, `todo = "warn"`. `lint-rs` runs with `-D warnings`, so warnings fail CI.
- Add `[lints] workspace = true` to all 17 member `Cargo.toml` files.
- Delete every `#[allow(clippy::too_many_arguments)]`.
- Convert remaining `#[allow(x)]` to `#[allow(x, reason = "...")]`. Keep list: `dead_code` on Arc or runtime keep-alive fields and compile-time `Send`/`Sync` assertions, `mut_from_ref` in `queue_ring.rs`, cfg-gated `unreachable_code`/`unused_mut` in `shm.rs` and `ring_pair.rs`, and `deprecated` on the BigQuery SDK call.
- `#![allow(clippy::useless_conversion)]` in `vertebra-bundler`: narrow it to the PyO3 items that need it, with a reason.
- Fix residual `redundant_clone` hits. Leave SHM layout asserts, `SAFETY` comments, and ring orderings untouched [^root-spec].
- Non-goals: `unwrap_used` and `expect_used` (about 2,400 hits, mostly tests) and `needless_pass_by_value` (PyO3 takes owned arguments).

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Members opted in | Each `src/rs/vertebra-*/Cargo.toml` | Has `[lints]` with `workspace = true` |
| Small crate clippy | `cargo clippy -p vertebra-resp --all-targets -- -D warnings` | Exit 0 |
| No bare allows | `git grep -n -E "#!?\[allow\([^)]*\)\]" -- 'src/rs/*.rs'` without `reason` | No match |

## Verification

```bash
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-resp -p vertebra-bundler --all-targets -- -D warnings && test -z "$(git grep -n -E '#!?\[allow\([^)]*\)\]' -- 'src/rs/*.rs' | grep -v reason)"
```

## Acceptance Criteria

- All 17 members inherit workspace lints.
- No `too_many_arguments` allow remains and every other allow has a reason.
- Full `make lint-rs` passes at `/flow:finish`.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^cargo]: `src/rs/Cargo.toml` — Rust workspace manifest.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec, requirements, and Owner Approval Register.
