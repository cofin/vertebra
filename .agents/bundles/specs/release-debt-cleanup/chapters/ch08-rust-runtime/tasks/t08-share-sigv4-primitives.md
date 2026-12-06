---
type: Task
id: "ch08-rust-runtime:t08"
chapter_id: ch08-rust-runtime
title: "Share SigV4 primitives across three signers"
description: "Move SigV4 signing-key derivation, RFC 3986 encoding, canonical URI and query, and string-to-sign into one ungated vertebra-core module used by outbound header signing, storage presigning, and the GCP AWS subject token."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch08-rust-runtime:t01"
  - "ch08-rust-runtime:t07"
read_set:
  - src/rs/vertebra-core/src/outbound/sigv4.rs
  - src/rs/vertebra-core/src/outbound/mod.rs
  - "src/rs/vertebra-core/src/gcp_auth.rs::aws_sigv4_encode_component"
  - "src/rs/vertebra-core/src/gcp_auth.rs::build_aws_sigv4_subject_token"
  - "src/rs/vertebra-storage/src/signing.rs::sign_aws_sigv4_headers"
  - src/rs/vertebra-storage/src/signing.rs
  - src/rs/vertebra-core/src/lib.rs
files:
  - src/rs/vertebra-core/src/sigv4.rs
  - src/rs/vertebra-core/src/lib.rs
  - src/rs/vertebra-core/src/outbound/sigv4.rs
  - src/rs/vertebra-core/src/outbound/mod.rs
  - src/rs/vertebra-core/src/gcp_auth.rs
  - src/rs/vertebra-storage/src/signing.rs
tests:
  - src/rs/vertebra-core/src/outbound/sigv4.rs
  - src/rs/vertebra-core/tests/it/gcp_auth.rs
  - src/rs/vertebra-storage/tests/storage_engine_tests.rs
  - src/py/tests/unit/storage/test_signing.py
estimated_loc: 260
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
last_verified_at: "2026-12-06T09:25:00Z"
last_verified_commit: b401077d
verification_evidence: "cargo check --no-default-features pass, 49 SigV4/GCP/signing tests passed, clippy -D warnings pass"
updated_at: "2026-12-06T09:25:00Z"
commit: b401077d
sources:
  - id: scout-rust-runtime
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md
    title: "Scout audit: Rust Runtime Crates (finding 5, AWS SigV4 x3)"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch08-rust-runtime/spec.md
    title: "Shared Contracts table"
tags:
  - rust
  - duplication
  - sigv4
  - crypto
---

# Share SigV4 primitives across three signers

## Objective & Scope Boundary

Three SigV4 signers each derive keys and build canonical requests [^scout-rust-runtime]. Move the shared steps into a new ungated `vertebra-core/src/sigv4.rs` [^chapter-spec]. Class: `equivalent`; signatures stay byte-identical.

## Bounded Read Manifest

- `outbound/sigv4.rs`: `SigV4Credentials`, `encode_rfc3986`, `percent_decode`, `canonical_uri`, `canonical_query`, `sign_headers` (gated on `outbound-http`).
- `gcp_auth.rs`: `aws_sigv4_encode_component`, `build_aws_sigv4_subject_token` (gated on `gcp-auth`, which does not enable `outbound-http`).
- `signing.rs`: the S3 presign path that writes `X-Amz-Algorithm` and builds the `AWS4-HMAC-SHA256` string-to-sign, and `sign_aws_sigv4_headers` (already calls `vertebra_core::outbound::sign_headers`).

## Contracts & Edge Cases

- `vertebra-core/src/sigv4.rs` is compiled without feature gates and depends only on `sha2`, `hmac`, and `util`. It takes preformatted `amz_date` and `date_stamp` strings so it needs no `chrono`.
- It exposes `SigV4Credentials`, `derive_signing_key`, `encode_rfc3986`, `canonical_uri`, `canonical_query`, and `string_to_sign`. Names are final; no aliases.
- `outbound/sigv4.rs::sign_headers` keeps its signature and date formatting and calls the new module. `outbound/mod.rs` re-exports `SigV4Credentials` from the new path; update `signing.rs` imports to `vertebra_core::sigv4`.
- `gcp_auth.rs::build_aws_sigv4_subject_token` uses the shared primitives; delete `aws_sigv4_encode_component`.
- The storage presign path uses `derive_signing_key`, `canonical_uri`, and `string_to_sign`; query-string assembly stays in `signing.rs`.
- Existing AWS test vectors in `outbound/sigv4.rs` tests, GCP subject-token tests, and storage presign tests must produce identical output. Do not edit expected values.
- Storage edits need `make dev-ext EXT=storage` and the `_storage` stubtest before Python tests.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Header signing vectors | `cargo test -p vertebra-core --features outbound-http --lib sigv4` | Pass with unchanged expectations. |
| Ungated build | `cargo check -p vertebra-core --no-default-features` | Exits `0`; `sigv4` compiles. |
| GCP subject token | `cargo test -p vertebra-core --test it gcp_auth` | Pass. |
| S3 presign | `pytest src/py/tests/unit/storage/test_signing.py` | Pass. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --features outbound-http --lib --quiet -- sigv4
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-core --no-default-features --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --test it gcp_auth --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-storage --test storage_engine_tests sign --quiet
make dev-ext EXT=storage && uv run --no-sync pytest src/py/tests/unit/storage/test_signing.py -q --tb=short
```

## Acceptance Criteria

- One signing-key derivation exists in `src/rs`.
- All existing SigV4 expectations pass unchanged.

[^scout-rust-runtime]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md` — Scout audit: Rust Runtime Crates (finding 5, AWS SigV4 x3).
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch08-rust-runtime/spec.md` — Shared Contracts table.
