---
type: Task
id: "ch05:t03"
chapter_id: ch05-dead-code-and-dedup
title: "Delete duplicate compress_response_body, unused tokio-test dev-dep, and [profile.ci]"
description: "Remove the unused standalone response compressor (compress_response_body, CompressionConfig, negotiate_response_codec) from vertebra-http, drop the unused tokio-test dev-dependency, and remove the unused workspace [profile.ci]."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch05:t06"
read_set:
  - "src/rs/vertebra-http/src/compression.rs::ResponseCodec"
  - "src/rs/vertebra-http/src/compression.rs::compress_response_body"
  - "src/rs/vertebra-http/src/compression.rs::compress_if_eligible"
  - "src/rs/vertebra-http/tests/it/assets_and_observability.rs:1-10"
  - "src/rs/vertebra-http/tests/it/assets_and_observability.rs:238-260"
  - "src/rs/vertebra-http/Cargo.toml:83-91"
  - "src/rs/Cargo.toml::inherits"
files:
  - src/rs/vertebra-http/src/compression.rs
  - src/rs/vertebra-http/Cargo.toml
  - src/rs/Cargo.toml
  - src/rs/Cargo.lock
tests:
  - src/rs/vertebra-http/tests/it/assets_and_observability.rs
estimated_loc: 95
plan_revision: 4
plan_commit: ea74084
state_revision: 1
claimed_by: null
claimed_at: null
commit: b25f8745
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

`vertebra-http` carries two response compressors. Ingress uses `CompressionOffloadConfig::compress_if_eligible`. The standalone `compress_response_body` (with `CompressionConfig` and `negotiate_response_codec`) is called only by one integration test[^http-compression]. `tokio-test` is declared in `[dev-dependencies]` and imported nowhere, and no Makefile, CI workflow, or tool selects `[profile.ci]`[^http-cargo][^workspace-cargo].

This task deletes the standalone compressor, moves its integration test onto `compress_if_eligible`, removes `tokio-test`, removes `[profile.ci]`, and refreshes `src/rs/Cargo.lock`.

Keep `CompressionOffloadConfig`, `CompressionBackend`, `compress_if_eligible`, `negotiate_response_codec_for`, `ResponseCodec::priority`, `is_compressible_content_type`, `weaken_strong_etag`, and whatever compressor reuse `ch04:t12` adds to this file. Do not touch `tls.rs`, `server.rs`, or `ws_mount.rs`.

## Bounded Read Manifest

`ch04:t12` edits `compression.rs` and `ch04:t26` edits `src/rs/Cargo.toml` before this task runs, so those anchors are symbols.

- `src/rs/vertebra-http/src/compression.rs::ResponseCodec` — the enum, `CompressionConfig`, and `negotiate_response_codec`.
- `src/rs/vertebra-http/src/compression.rs::compress_response_body` — the function to delete.
- `src/rs/vertebra-http/src/compression.rs::compress_if_eligible` — the production entry point the test moves to.
- `src/rs/vertebra-http/tests/it/assets_and_observability.rs:1-10` and `238-260` — the import line and `response_compression_negotiation_and_threshold`.
- `src/rs/vertebra-http/Cargo.toml:83-91` — `[dev-dependencies]` with `tokio-test = "0.4"`.
- `src/rs/Cargo.toml::inherits` — the `[profile.ci]` table (`inherits = "release"` is its first key).

## Contracts & Edge Cases

**`src/rs/vertebra-http/src/compression.rs`**

- Delete `pub struct CompressionConfig`, `impl Default for CompressionConfig`, `pub fn negotiate_response_codec`, and `pub fn compress_response_body`.
- Change `pub enum ResponseCodec` to `pub(crate) enum ResponseCodec`. Its only users are `negotiate_response_codec_for` and `compress_if_eligible` in the same file.
- Delete any private item or `use` that Clippy then reports as unused. Do not add `#[allow]` attributes.

**`src/rs/vertebra-http/tests/it/assets_and_observability.rs`**

- Replace the import with `use vertebra_http::compression::{CompressionBackend, CompressionOffloadConfig};` and add `header` to the existing `http` import.
- Rewrite `response_compression_negotiation_and_threshold` in place:
  - Build `CompressionOffloadConfig { backend: CompressionBackend::Zstd, minimum_size: 16, ..CompressionOffloadConfig::default() }`.
  - Small body: headers carry `content-type: text/plain`; call `compress_if_eligible("/small", Some("zstd, br, gzip"), &mut headers, Bytes::from_static(b"tiny"))`. Assert the returned bytes equal `b"tiny"` and `content-encoding` is absent.
  - Eligible body: headers carry `content-type: application/json`; call `compress_if_eligible("/payload", Some("gzip, zstd;q=1.0, br;q=0.9"), &mut headers, payload)` with the existing 73-byte payload. Assert `content-encoding` equals `zstd`, `vary` contains `Accept-Encoding`, and `zstd::stream::decode_all` of the result equals the payload.
- Import `bytes::Bytes` at the top of the file when it is not already imported.

**Manifests**

- `src/rs/vertebra-http/Cargo.toml`: remove the `tokio-test = "0.4"` line.
- `src/rs/Cargo.toml`: remove the whole `[profile.ci]` table (header plus its keys `inherits`, `opt-level`, `lto`, `codegen-units`, `debug`, `strip`, `incremental`) and one of the blank lines around it. Leave `[profile.release]` and every table `ch04:t26` adds untouched.
- `src/rs/Cargo.lock`: run `cargo check --manifest-path src/rs/Cargo.toml -p vertebra-http --tests` once without `--locked` so the lockfile drops `tokio-test` and any package only it pulled in. Commit the resulting lockfile. Every later Rust command in the chapter uses `--locked`.

Edge cases:

- This task is the only one in the chapter that changes `Cargo.lock`. It runs after `ch05:t04`, `ch05:t05`, `ch05:t06`, and `ch05:t07`, which all use `--locked`.
- `docs/changelog/index.md` mentions `[profile.ci]` in a released entry. Leave it; `ch08` owns changelog and knowledge updates.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Threshold and round trip | `src/rs/vertebra-http/tests/it/assets_and_observability.rs` | A 4-byte body stays uncompressed; the JSON payload compresses with zstd, sets `Content-Encoding: zstd`, and decompresses to the original bytes. |
| Offload unit tests | `src/rs/vertebra-http/src/compression.rs` | Every existing zstd, gzip, and brotli test passes unchanged. |
| Manifest hygiene | `src/rs/Cargo.toml`, `src/rs/vertebra-http/Cargo.toml`, `src/rs/Cargo.lock` | `rg -n "tokio-test|profile\.ci" src/rs --glob '*.toml' --glob '*.lock'` prints nothing, and `cargo metadata --locked` succeeds. |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-http --tests
cargo metadata --manifest-path src/rs/Cargo.toml --locked --format-version 1 > /dev/null
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --locked --test it assets_and_observability -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --locked --lib compression::tests -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets --features tls,http3,compression --locked -- -D warnings
```

## Acceptance Criteria

- [x] `compress_response_body`, `CompressionConfig`, and `negotiate_response_codec` are deleted, and `ResponseCodec` is `pub(crate)`.
- [x] `response_compression_negotiation_and_threshold` exercises `CompressionOffloadConfig::compress_if_eligible`.
- [x] `tokio-test` and `[profile.ci]` are absent from the manifests and `src/rs/Cargo.lock`.
- [x] `vertebra-http` tests and Clippy pass with `--locked`.

## Notes & Discoveries

Paused-time tests require the Tokio test-util feature. Declare it on Tokio as a dev dependency instead of depending on tokio-test.
