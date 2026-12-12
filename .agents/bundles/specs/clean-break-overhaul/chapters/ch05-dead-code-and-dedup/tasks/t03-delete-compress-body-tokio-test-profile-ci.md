---
type: Task
id: "ch05:t03"
chapter_id: ch05-dead-code-and-dedup
title: "Delete duplicate compress_response_body, unused tokio-test dev-dep, and [profile.ci]"
description: "Remove duplicate compress_response_body/CompressionConfig/negotiate_response_codec from vertebra-http/src/compression.rs, migrate assets_and_observability tests to CompressionOffloadConfig::compress_if_eligible, drop tokio-test dev-dep, and delete unused [profile.ci]."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: characterization
depends_on:
  - "ch05:t06"
read_set:
  - "src/rs/vertebra-http/src/compression.rs:1-195"
  - "src/rs/vertebra-http/tests/it/assets_and_observability.rs:1-20"
  - "src/rs/vertebra-http/tests/it/assets_and_observability.rs:235-265"
  - "src/rs/vertebra-http/Cargo.toml:80-95"
  - "src/rs/Cargo.toml:115-132"
files:
  - src/rs/vertebra-http/src/compression.rs
  - src/rs/vertebra-http/Cargo.toml
  - src/rs/Cargo.toml
  - src/rs/Cargo.lock
tests:
  - src/rs/vertebra-http/tests/it/assets_and_observability.rs
estimated_loc: 95
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: http-compression
    resource: "repo:src/rs/vertebra-http/src/compression.rs::compress_response_body"
    title: "Duplicate compress_response_body helper"
  - id: http-cargo
    resource: "repo:src/rs/vertebra-http/Cargo.toml"
    title: "Unused tokio-test dev-dependency"
  - id: workspace-cargo
    resource: "repo:src/rs/Cargo.toml"
    title: "Workspace Cargo manifest with unused [profile.ci]"
tags:
  - rust-http
  - compression
  - dead-code
  - build
---

# ch05:t03 — Delete Duplicate `compress_response_body`, Unused `tokio-test`, and `[profile.ci]`

## Objective & Scope Boundary

Remove the duplicate standalone compression path (`compress_response_body`, `CompressionConfig`, `negotiate_response_codec`) from `src/rs/vertebra-http/src/compression.rs`, drop the unused `tokio-test = "0.4"` dev-dependency from `src/rs/vertebra-http/Cargo.toml`, and remove the unused `[profile.ci]` section from `src/rs/Cargo.toml`[^http-compression][^http-cargo][^workspace-cargo].

Preserve `CompressionOffloadConfig::compress_if_eligible` (including `ch04:t12`'s thread-local zstd and gzip compressor reuse), `CompressionBackend`, `negotiate_response_codec_for`, `is_compressible_content_type`, and `weaken_strong_etag`. Do not touch `tls.rs` client-identity/XFCC parsers or `server.rs`/`ws_mount.rs` WS-mount fields wired in `ch01`.

## Bounded Read Manifest

- `src/rs/vertebra-http/src/compression.rs:1-195` — `ResponseCodec`, `CompressionConfig`, `negotiate_response_codec`, and `compress_response_body`.
- `src/rs/vertebra-http/tests/it/assets_and_observability.rs:1-20` and `235-265` — Integration test importing and calling `compress_response_body`.
- `src/rs/vertebra-http/Cargo.toml:80-95` — `[dev-dependencies]` containing `tokio-test = "0.4"`.
- `src/rs/Cargo.toml:115-132` — `[profile.ci]` section.

## Contracts & Edge Cases

- **`src/rs/vertebra-http/src/compression.rs`**:
  - Delete `pub struct CompressionConfig`, `impl Default for CompressionConfig`, `pub fn negotiate_response_codec`, and `pub fn compress_response_body`.
  - Narrow `enum ResponseCodec` visibility from `pub` to `pub(crate)` (used only internally by `CompressionOffloadConfig::compress_if_eligible` and `negotiate_response_codec_for`).
- **`src/rs/vertebra-http/tests/it/assets_and_observability.rs`**:
  - Replace the `CompressionConfig` / `ResponseCodec` / `compress_response_body` import with `CompressionBackend` and `CompressionOffloadConfig`.
  - Rewrite `response_compression_negotiation_and_threshold` to verify `CompressionOffloadConfig { backend: CompressionBackend::Zstd, minimum_size: 16, ..Default::default() }.compress_if_eligible(...)`: payloads below `minimum_size` return unchanged without `Content-Encoding`, and compressible JSON payloads return valid zstd bytes with `Content-Encoding: zstd` and `Vary: Accept-Encoding`.
- **`src/rs/vertebra-http/Cargo.toml`, `src/rs/Cargo.toml`, & `src/rs/Cargo.lock`**:
  - Remove `tokio-test = "0.4"` from `[dev-dependencies]`.
  - Remove `[profile.ci]` (lines 119-126) from `src/rs/Cargo.toml`.
  - Refresh tracked `src/rs/Cargo.lock` via `cargo check --manifest-path src/rs/Cargo.toml -p vertebra-http --tests` (safe because all `--locked` Rust tasks `ch05:t04`–`ch05:t07` complete before `ch05:t03` starts) so subsequent `--locked` commands pass.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Compression threshold and round-trip | `src/rs/vertebra-http/tests/it/assets_and_observability.rs` | Small body stays uncompressed; eligible JSON payload compresses with zstd, sets `Content-Encoding: zstd`, and decompresses identically. |
| HTTP compression unit tests | `src/rs/vertebra-http/src/compression.rs` | All zstd, gzip, and brotli offload unit tests pass. |
| Manifest hygiene | `src/rs/Cargo.toml`, `src/rs/vertebra-http/Cargo.toml` | Workspace builds and passes tests without `tokio-test` or `[profile.ci]`. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --test it assets_and_observability -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --lib compression::tests -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings
```

## Acceptance Criteria

- [ ] `compress_response_body`, `CompressionConfig`, and `negotiate_response_codec` are deleted from `compression.rs`.
- [ ] `assets_and_observability.rs` exercises production `CompressionOffloadConfig::compress_if_eligible`.
- [ ] `tokio-test` is removed from `vertebra-http/Cargo.toml` and `[profile.ci]` is removed from `src/rs/Cargo.toml`.
- [ ] TLS XFCC/DER parsers (`tls.rs`) and WS-mount fields (`server.rs`, `ws_mount.rs`) remain completely intact.
