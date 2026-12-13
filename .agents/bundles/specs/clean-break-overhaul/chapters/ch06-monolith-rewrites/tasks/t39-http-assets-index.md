---
type: Task
id: "ch06:t39"
chapter_id: ch06-monolith-rewrites
title: "Extract vertebra-http/src/assets/index.rs"
description: "Extract startup asset indexing, cache policies, live resolution, precompressed sidecar selection, and MIME lookup out of assets/mod.rs into assets/index.rs."
worksheet_format: compact
status: stable
state: in_progress
priority: medium
verification_strategy: characterization
depends_on:
  - "ch06:t38"
read_set:
  - "src/rs/vertebra-http/src/assets/mod.rs::AssetManager"
  - "src/rs/vertebra-http/src/assets/mod.rs::is_protected_build_metadata"
files:
  - src/rs/vertebra-http/src/assets/mod.rs
  - src/rs/vertebra-http/src/assets/index.rs
tests:
  - src/rs/vertebra-http/src/assets/tests.rs
estimated_loc: 170
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: http-assets
    resource: "repo:src/rs/vertebra-http/src/assets.rs::AssetManager"
    title: "Static asset index, sidecars, and MIME lookup"
tags:
  - refactoring
  - rust
  - http
  - modularity
---

# Task ch06:t39 — Extract vertebra-http/src/assets/index.rs

## Objective & Scope Boundary

Finish decomposing `src/rs/vertebra-http/src/assets/` by moving directory indexing, cache policies, live path resolution, precompressed sidecar negotiation, build-metadata protection, and MIME detection out of `assets/mod.rs` into `assets/index.rs`[^http-assets].

## Bounded Read Manifest

- `src/rs/vertebra-http/src/assets/mod.rs::AssetManager` — `CachePolicy`, `IndexedMeta`, `IndexedSidecar`, `IndexedAsset`, `AssetIndex`, `walk_regular_files`, `relative_key`, `mtime_secs`, `weak_etag`, `ResolvedAsset`, `Target`.
- `src/rs/vertebra-http/src/assets/mod.rs::is_protected_build_metadata` — `resolve_live`, `is_windows_reserved_device_name`, `strip_compression_suffixes`, `is_protected_build_metadata`, `accepts_encoding`, `resolve_precompressed_sidecar`, `is_fingerprinted_filename`, `mime_for_path`.

## Contracts & Edge Cases

- `src/rs/vertebra-http/src/assets/index.rs`:
  - Own `CachePolicy`, `IndexedMeta`, `IndexedSidecar`, `IndexedAsset`, `AssetIndex`, `ResolvedAsset`, `Target`, `walk_regular_files`, `relative_key`, `mtime_secs`, `weak_etag`, `resolve_live`, `is_windows_reserved_device_name`, `strip_compression_suffixes`, `is_protected_build_metadata`, `accepts_encoding`, `resolve_precompressed_sidecar`, `is_fingerprinted_filename`, and `mime_for_path`.
- `src/rs/vertebra-http/src/assets/mod.rs`:
  - Re-export `pub(crate) use index::is_protected_build_metadata;` and keep `AssetDirectoryMode`, `StaticAssetServeConfig`, `ManifestEntry`, `Manifest`, and `AssetManager` concise.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| All `assets::tests` | Run `cargo test -p vertebra-http --features tls,http3,compression assets::tests` | Every test passes |
| Clippy and formatting | Run `rustfmt --edition 2024 --check` on touched files and `cargo clippy -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings` | Zero warnings |

## Verification

```bash
rustfmt --edition 2024 --check src/rs/vertebra-http/src/assets/mod.rs src/rs/vertebra-http/src/assets/index.rs
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression assets::tests -q
```

## Acceptance Criteria

- `vertebra-http/src/assets/` contains `mod.rs`, `isolation.rs`, `streaming.rs`, `index.rs`, and `tests.rs`.
- All public and `pub(crate)` exports stay identical and all checks pass.
