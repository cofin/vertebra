---
type: Task
id: "ch08-rust-runtime:t19"
chapter_id: ch08-rust-runtime
title: "Split storage_engine_tests.rs by subject"
description: "Pure move of the 5,970-line vertebra-storage integration test file into a tests/it/ binary with one file per subject: engine, multipart, signing, oci, gcs, and checksums."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch08-rust-runtime:t06"
  - "ch08-rust-runtime:t07"
  - "ch08-rust-runtime:t08"
  - "ch08-rust-runtime:t18"
read_set:
  - src/rs/vertebra-storage/tests/storage_engine_tests.rs
  - src/rs/vertebra-storage/Cargo.toml
  - src/rs/vertebra-core/tests/it/main.rs
files:
  - src/rs/vertebra-storage/tests/storage_engine_tests.rs
  - src/rs/vertebra-storage/tests/it/main.rs
  - src/rs/vertebra-storage/tests/it/engine.rs
  - src/rs/vertebra-storage/tests/it/multipart.rs
  - src/rs/vertebra-storage/tests/it/signing.rs
  - src/rs/vertebra-storage/tests/it/oci.rs
  - src/rs/vertebra-storage/tests/it/gcs.rs
  - src/rs/vertebra-storage/tests/it/checksums.rs
tests:
  - src/rs/vertebra-storage/tests/it/main.rs
estimated_loc: 6000
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
last_verified_at: "2026-12-06T09:25:00Z"
last_verified_commit: e42ded59
verification_evidence: "storage_engine_tests.rs split into 7 tests/it/ files <1500 LOC, 49/49 IT pass, 0 storage_engine_tests hits"
updated_at: "2026-12-06T09:25:00Z"
commit: e42ded59
sources:
  - id: scout-rust-runtime
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md
    title: "Scout audit: Rust Runtime Crates (not-audited list)"
tags:
  - rust
  - tests
  - file-split
  - storage
---

# Split storage_engine_tests.rs by subject

## Objective & Scope Boundary

`vertebra-storage/tests/storage_engine_tests.rs` (5,970 lines) is a catch-all [^scout-rust-runtime]. Move it into a single `tests/it/` integration binary, matching the `vertebra-core/tests/it/main.rs` layout. Pure move; test bodies stay unchanged.

## Bounded Read Manifest

- `storage_engine_tests.rs` test groups and shared helpers.
- `vertebra-core/tests/it/main.rs` for the `mod` layout.
- `vertebra-storage/Cargo.toml` for any `[[test]]` entry.

## Contracts & Edge Cases

- `tests/it/main.rs` holds shared helpers and `mod engine; mod multipart; mod signing; mod oci; mod gcs; mod checksums;`.
- Assign each test by the production module it exercises. A test that spans modules goes to the file of its first assertion's subject.
- Update or remove any `[[test]] name = "storage_engine_tests"` entry in `Cargo.toml`.
- Update every `--test storage_engine_tests` reference in `Makefile`, `.github/workflows/`, and chapter worksheets to `--test it`; list any edit outside this chapter's scope in the commit message.
- Test count stays identical.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Count | `cargo test -p vertebra-storage --test it -- --list \| grep -c ': test'` | Equals the pre-move count from `--test storage_engine_tests -- --list`. |
| Run | `cargo test -p vertebra-storage --test it` | Pass. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-storage --test it --quiet
git grep -n 'storage_engine_tests' -- Makefile .github src
```

## Acceptance Criteria

- `storage_engine_tests.rs` no longer exists, and no file in `tests/it/` exceeds 1,500 lines.
- The test count is unchanged, and no reference to the old target remains.

[^scout-rust-runtime]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md` — Scout audit: Rust Runtime Crates (not-audited list).
