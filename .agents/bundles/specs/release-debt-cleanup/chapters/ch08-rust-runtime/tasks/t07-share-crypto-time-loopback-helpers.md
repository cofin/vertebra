---
type: Task
id: "ch08-rust-runtime:t07"
chapter_id: ch08-rust-runtime
title: "Share HMAC, SHA-256, clock, and loopback helpers"
description: "Replace three hmac_sha256 copies, the second sha256_hex, the two Unix-millisecond clocks, and four loopback-URL checks with helpers in vertebra-core util.rs."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch08-rust-runtime:t03"
  - "ch08-rust-runtime:t06"
read_set:
  - src/rs/vertebra-core/src/util.rs
  - "src/rs/vertebra-core/src/gcp_auth.rs::hmac_sha256"
  - "src/rs/vertebra-core/src/gcp_auth.rs::sha256_hex"
  - "src/rs/vertebra-core/src/gcp_auth.rs::current_unix_ms"
  - "src/rs/vertebra-core/src/gcp_auth.rs::url_is_loopback"
  - "src/rs/vertebra-core/src/realtime.rs::unix_now_ms"
  - "src/rs/vertebra-core/src/outbound/sigv4.rs::hmac_sha256"
  - "src/rs/vertebra-storage/src/signing.rs::hmac_sha256"
  - "src/rs/vertebra-storage/src/signing.rs::is_loopback_iam_endpoint"
  - "src/rs/vertebra-storage/src/store.rs::is_loopback_endpoint"
  - "src/rs/vertebra-storage/src/oci.rs::is_oci_loopback_endpoint"
files:
  - src/rs/vertebra-core/src/util.rs
  - src/rs/vertebra-core/src/gcp_auth.rs
  - src/rs/vertebra-core/src/gcp_identity.rs
  - src/rs/vertebra-core/src/realtime.rs
  - src/rs/vertebra-core/src/outbound/sigv4.rs
  - src/rs/vertebra-http/src/main.rs
  - src/rs/vertebra-http/src/realtime.rs
  - src/rs/vertebra-py/src/gcp_auth.rs
  - src/rs/vertebra-py/src/gcp_identity.rs
  - src/rs/vertebra-py/src/realtime.rs
  - src/rs/vertebra-storage/src/signing.rs
  - src/rs/vertebra-storage/src/store.rs
  - src/rs/vertebra-storage/src/oci.rs
  - src/rs/vertebra-postgres/src/cloud/material.rs
  - src/rs/vertebra-core/tests/it/gcp_auth.rs
tests:
  - src/rs/vertebra-core/src/util.rs
  - src/rs/vertebra-core/tests/it/gcp_auth.rs
  - src/rs/vertebra-storage/tests/storage_engine_tests.rs
estimated_loc: 200
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
last_verified_at: "2026-12-06T09:25:00Z"
last_verified_commit: 4a7c7394
verification_evidence: "cargo test util/sigv4/gcp_auth/storage 64 passed, --no-default-features pass, single util:: helpers"
updated_at: "2026-12-06T09:25:00Z"
commit: 4a7c7394
sources:
  - id: scout-rust-runtime
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md
    title: "Scout audit: Rust Runtime Crates (finding 5)"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch08-rust-runtime/spec.md
    title: "Shared Contracts table"
tags:
  - rust
  - duplication
  - crypto
  - vertebra-core
---

# Share HMAC, SHA-256, clock, and loopback helpers

## Objective & Scope Boundary

Collapse re-implemented crypto, clock, and loopback helpers into `vertebra-core/src/util.rs` using the signatures in the chapter Shared Contracts table [^chapter-spec] [^scout-rust-runtime]. Class: `equivalent`. SigV4 sharing belongs to `t08`. Both `fnv1a_64` copies stay (chapter non-goal).

## Bounded Read Manifest

- `util.rs` (`constant_time_eq`, `sha256_hex`).
- HMAC copies: `gcp_auth.rs::hmac_sha256`, `outbound/sigv4.rs::hmac_sha256`, `signing.rs::hmac_sha256`.
- Clocks: `gcp_auth.rs::current_unix_ms` and `realtime.rs::unix_now_ms` (identical bodies), with callers in core, http, and py.
- Loopback: `gcp_auth.rs::url_is_loopback` and `signing.rs::is_loopback_iam_endpoint` accept the four literal hosts; `store.rs::is_loopback_endpoint` and `oci.rs::is_oci_loopback_endpoint` also accept `*.localhost`.

## Contracts & Edge Cases

- `util::hmac_sha256(key, message) -> [u8; 32]`. `Hmac::<Sha256>::new_from_slice` never fails for any key length, so the old `Result` error branches are unreachable; delete them and the `map_err` text at each call site.
- Delete `gcp_auth.rs::sha256_hex`; callers use `util::sha256_hex`.
- Keep `realtime.rs::unix_now_ms` as the one clock, move it to `util.rs`, delete `gcp_auth.rs::current_unix_ms`, and update every caller in core, http, and py. The two calls in `vertebra-core/tests/it/gcp_auth.rs` become `vertebra_core::util::unix_now_ms()`.
- `vertebra-postgres/src/cloud/material.rs` imports `vertebra_core::gcp_auth::current_unix_ms`; switch it to `vertebra_core::util::unix_now_ms`. This one-line edit sits in `ch09-rust-drivers` scope; coordinate before committing if a ch09 worker holds that file.
- Add `util::url_is_loopback(raw_url: &str) -> bool` (hosts `127.0.0.1`, `localhost`, `::1`, `[::1]`) and `util::url_is_local_endpoint(raw_url: &str) -> bool` (`url_is_loopback` or a `.localhost` suffix). Gate both on `any(feature = "gcp-auth", feature = "outbound-http")` because they use `url`.
- `gcp_auth.rs::url_host_is_loopback` parses IP ranges and has different semantics; it stays.
- Percent-decode copies (`outbound/sigv4.rs::percent_decode`, `gcp_auth.rs::percent_decode_path_segment`, `signing.rs::percent_decode_utf8`, `vertebra-py/src/headers.rs`, `grpc.rs::percent_decode_grpc_message`) differ in return type and error handling. Merge only pairs whose tests prove identical output; leave `headers.rs` (borrowing hot path) and `grpc.rs` (gRPC rules) alone.
- Storage and py edits need `make dev-ext EXT=storage` and `make dev-ext EXT=core` before Python tests.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| HMAC vector | RFC 4231 test case 2 (`key = "Jefe"`) in `util.rs` tests | Known digest. |
| Loopback | `http://127.0.0.1:1/`, `http://a.localhost/`, `https://example.com/` | `url_is_loopback`: true, false, false; `url_is_local_endpoint`: true, true, false. |
| GCP auth | `cargo test -p vertebra-core --test it gcp_auth` | Pass. |
| Storage engine | `cargo test -p vertebra-storage --test storage_engine_tests` filtered to `sign` and `oci` | Pass. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --features outbound-http --lib --quiet -- util:: sigv4
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --test it gcp_auth --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-storage --lib --quiet
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-http -p vertebra-py -p vertebra-postgres --quiet
```

## Acceptance Criteria

- `git grep -n 'fn hmac_sha256\|fn current_unix_ms\|fn sha256_hex'` under `src/rs/vertebra-{core,storage}` returns only `util.rs`.
- Four loopback checks become calls to two util helpers; `url_host_is_loopback` remains.

[^scout-rust-runtime]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md` — Scout audit: Rust Runtime Crates (finding 5).
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch08-rust-runtime/spec.md` — Shared Contracts table.
