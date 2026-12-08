---
type: Task
id: "ch08-rust-runtime:t18"
chapter_id: ch08-rust-runtime
title: "Split storage store.rs into a module directory"
description: "Pure move of vertebra-storage store.rs (4,413 lines) into store/mod.rs, error.rs, digest.rs, multipart.rs, config.rs, engine.rs, and gcs_compose.rs with unchanged public paths."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch08-rust-runtime:t07"
read_set:
  - src/rs/vertebra-storage/src/store.rs
  - src/rs/vertebra-storage/src/lib.rs
files:
  - src/rs/vertebra-storage/src/store.rs
  - src/rs/vertebra-storage/src/store/mod.rs
  - src/rs/vertebra-storage/src/store/error.rs
  - src/rs/vertebra-storage/src/store/digest.rs
  - src/rs/vertebra-storage/src/store/multipart.rs
  - src/rs/vertebra-storage/src/store/config.rs
  - src/rs/vertebra-storage/src/store/engine.rs
  - src/rs/vertebra-storage/src/store/gcs_compose.rs
tests:
  - src/rs/vertebra-storage/tests/storage_engine_tests.rs
estimated_loc: 4450
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
last_verified_at: "2026-12-06T09:25:00Z"
last_verified_commit: 21d481c6
verification_evidence: "vertebra-storage/src/store.rs split into 7 submodules, 16/16 lib parity + clippy -D warnings + _storage stubtest pass"
updated_at: "2026-12-06T09:25:00Z"
commit: 21d481c6
sources:
  - id: scout-rust-runtime
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md
    title: "Scout audit: Rust Runtime Crates (file organization)"
tags:
  - rust
  - file-split
  - storage
---

# Split storage store.rs into a module directory

## Objective & Scope Boundary

Move `vertebra-storage/src/store.rs` into a `store/` directory along the scout seams [^scout-rust-runtime]. Pure move. Decomposing `ObjectStoreEngine::new` (354 lines) and `from_url_with_cache` (287 lines) is a chapter non-goal.

## Bounded Read Manifest

- Sections: `StorageError`; digest and checksum helpers; multipart upload; store config parsing; `ObjectStoreEngine`; GCS compose; `block_on_storage`; in-file `mod tests`.
- `lib.rs` `pub mod store;` and its `use store::..` lines.

## Contracts & Edge Cases

- `store/mod.rs` re-exports every public item so `crate::store::<Name>` and `vertebra_storage::store::<Name>` stay valid.
- `block_on_storage` and the runtime singleton live in `engine.rs`.
- Tests move with their code. Visibility widens to `pub(super)` only where a sibling needs it.
- vertebra-storage is a PyO3 crate: run `make dev-ext EXT=storage` and the `_storage` stubtest.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Lib tests | `cargo test -p vertebra-storage --lib` | Same count as before. |
| Engine tests | `cargo test -p vertebra-storage --test storage_engine_tests` | Pass. |
| Stub | `mypy.stubtest vertebra._storage` | Pass. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-storage --lib --quiet
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-storage --all-targets --quiet
make dev-ext EXT=storage && uv run --no-sync python -m mypy.stubtest vertebra._storage
```

## Acceptance Criteria

- `store.rs` no longer exists; each new file is under 1,200 production lines except `engine.rs`, which holds the two oversize constructors.
- `_storage.pyi` is unchanged and the lib test count is unchanged.

[^scout-rust-runtime]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md` — Scout audit: Rust Runtime Crates (file organization).
