---
type: Task
id: "ch06:t01"
chapter_id: ch06-storage-enterprise-signing
title: "Add S3 STS session_token to SigV4 presigning and verification"
description: "Add optional session_token (X-Amz-Security-Token) to Rust S3SignConfig::sign_v4_url and verify_v4_url, PyO3 bindings, Python SigningConfig, derive_signing_from_config, _SIGNING_BACKFILL_RULES, and _native.pyi."
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - crates/vertebra-storage/src/signing.rs
  - crates/vertebra-storage/src/lib.rs
  - crates/vertebra-storage/tests/it/signing.rs
  - python/vertebra/storage/signing.py
  - python/vertebra/storage/config.py
  - python/vertebra/storage/_common.py
  - python/vertebra/storage/_native.pyi
  - tests/unit/storage/test_signing.py
files:
  - crates/vertebra-storage/src/signing.rs
  - crates/vertebra-storage/src/lib.rs
  - python/vertebra/storage/signing.py
  - python/vertebra/storage/_common.py
  - python/vertebra/storage/_native.pyi
tests:
  - crates/vertebra-storage/tests/it/signing.rs
  - tests/unit/storage/test_signing.py
estimated_loc: 210
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: null
claimed_at: null
commit: "d979a1354"
sources:
  - id: ch06-spec
    resource: repo:.agents/bundles/specs/vdp-stacked-prs/chapters/ch06-storage-enterprise-signing/spec.md
    title: "Chapter 06 specification"
  - id: storage-signing
    resource: repo:crates/vertebra-storage/src/signing.rs::S3SignConfig
    title: "S3SignConfig::sign_v4_url and verify_v4_url"
  - id: storage-lib
    resource: repo:crates/vertebra-storage/src/lib.rs
    title: "PyO3 sign_s3_v4_url and verify_s3_v4_url bindings"
  - id: py-signing
    resource: repo:python/vertebra/storage/signing.py::SigningConfig
    title: "Python SigningConfig, derive_signing_from_config, and ObjectStoreSigner"
  - id: py-common
    resource: repo:python/vertebra/storage/_common.py::_SIGNING_BACKFILL_RULES
    title: "S3 signing backfill rules on BaseObjectStore"
  - id: py-native-pyi
    resource: repo:python/vertebra/storage/_native.pyi
    title: "Type stubs for sign_s3_v4_url and verify_s3_v4_url"
tags:
  - storage
  - aws-sts
  - sigv4
  - signing
  - rust
  - python
---

# Add S3 STS `session_token` to SigV4 Presigning and Verification

## Objective & Scope Boundary

Add optional AWS STS `session_token` (`X-Amz-Security-Token`) support to S3 SigV4 presigned URL generation and verification across Rust (`vertebra-storage`) and Python (`vertebra.storage`) per [`spec.md`](../spec.md) (`R08.1`) [^ch06-spec]. Do not alter Azure SAS (`ch06:t02`) or OCI PAR (`ch06:t03`).

## Bounded Read Manifest

- `crates/vertebra-storage/src/signing.rs` — `S3SignConfig`, `sign_v4_url`, `verify_v4_url`, `encode_sorted_query` [^storage-signing].
- `crates/vertebra-storage/src/lib.rs` — `sign_s3_v4_url`, `verify_s3_v4_url` PyO3 signatures [^storage-lib].
- `python/vertebra/storage/signing.py` — `SigningConfig`, `derive_signing_from_config`, `ObjectStoreSigner.{presign,verify_presigned_url}` [^py-signing].
- `python/vertebra/storage/config.py` — `S3Config.session_token`.
- `python/vertebra/storage/_common.py` — `_SIGNING_BACKFILL_RULES` [^py-common].
- `python/vertebra/storage/_native.pyi` — `sign_s3_v4_url` and `verify_s3_v4_url` stubs [^py-native-pyi].
- `crates/vertebra-storage/tests/it/signing.rs` and `tests/unit/storage/test_signing.py` — existing S3 signing tests.

## Contracts & Edge Cases

- **`S3SignConfig` (`crates/vertebra-storage/src/signing.rs`)**:
  - Add `pub session_token: Option<String>` to `S3SignConfig`; update `fmt::Debug` to emit `self.session_token.as_ref().map(|_| "<redacted>")` (never log raw token bytes).
  - In `sign_v4_url`: switch `query_params` from a fixed array to a `Vec<(&str, String)>` (`with_capacity(6)`); when `self.session_token.as_deref().map(str::trim).filter(|s| !s.is_empty())` is `Some(token)`, push `("X-Amz-Security-Token", token.to_string())` before calling `encode_sorted_query(&mut query_params)` so `X-Amz-Security-Token` is RFC 3986 percent-encoded (`+`, `/`, `=` encoded as `%2B`, `%2F`, `%3D`) and sorted alphabetically between `X-Amz-Expires` and `X-Amz-SignedHeaders`.
  - In `verify_v4_url`: reject duplicate `X-Amz-Security-Token` query pairs; require URL `X-Amz-Security-Token` to match `self.session_token.as_deref().map(str::trim).filter(|s| !s.is_empty())` (`Some(expected)` must match `Some(actual)` in constant time; `None` must reject any URL containing `X-Amz-Security-Token`) before signature comparison.
  - Ensure all existing `S3SignConfig { ... }` literals in `signing.rs`, `lib.rs`, and `tests/it/signing.rs` set `session_token: None` (or explicit value).
- **PyO3 & Stubs (`crates/vertebra-storage/src/lib.rs`, `python/vertebra/storage/_native.pyi`)**:
  - Keep all PyO3 edits in `lib.rs` gated under `#[cfg(feature = "pyo3")]` so `--no-default-features` remains free of `pyo3`.
  - Extend `sign_s3_v4_url` and `verify_s3_v4_url` with trailing optional `session_token=None` (`Option<String>` in Rust, `session_token: str | None = None` in `_native.pyi`) so existing positional and keyword callers remain backward-compatible.
- **Python Facade (`python/vertebra/storage/{signing.py,_common.py}`)**:
  - Add `session_token: str | None = None` to `SigningConfig`.
  - Forward `session_token=config.session_token` from `S3Config` in `derive_signing_from_config`.
  - Add `("session_token", "session_token")` to the S3 tuple in `_SIGNING_BACKFILL_RULES`.
  - Pass `session_token=cfg.session_token` in `ObjectStoreSigner.presign` and `ObjectStoreSigner.verify_presigned_url`.
- **Edge Cases**:
  - Blank/whitespace-only `session_token` (`Some("   ")`) is treated identically to `None` (no empty `X-Amz-Security-Token=` emitted).
  - Virtual-hosted-style S3 URLs (`virtual_hosted_style=True`) and custom endpoints with path prefixes preserve identical `X-Amz-Security-Token` sorting and encoding.
  - Special characters in STS tokens (`+`, `/`, `=`) round-trip through RFC 3986 encoding and `verify_v4_url` without mangling.

## Test Matrix

| Case | Location | Assertion |
| --- | --- | --- |
| AWS SigV4 STS deterministic test vector (known key, secret, STS token with `+`/`/`/`=`, timestamp, bucket, key) | `crates/vertebra-storage/tests/it/signing.rs` | Exact canonical query ordering (`X-Amz-Expires` < `X-Amz-Security-Token` < `X-Amz-SignedHeaders`), exact precomputed `X-Amz-Signature`, and `verify_v4_url == Ok(true)` |
| Virtual-hosted-style STS presign + verify and `Debug` redaction | `crates/vertebra-storage/tests/it/signing.rs` | Bucket subdomain host + encoded token verified; `format!("{cfg:?}")` does not contain raw token |
| Negative STS verification cases (wrong token, stripped token, unexpected token when config has `None`, duplicate `X-Amz-Security-Token`) | `crates/vertebra-storage/tests/it/signing.rs` | `verify_v4_url` returns `Ok(false)` on every tampered variant |
| Python `S3Config(session_token=...)` auto-derivation, `_SIGNING_BACKFILL_RULES`, sync/async presign & verify | `tests/unit/storage/test_signing.py` | Derived `SigningConfig.session_token` propagates to signed URL, `_options["session_token"]`, and `verify_presigned_url` (`True` for matching token, `False` for mismatched/stripped token) |

## Verification

Build the native extension once after Rust edits (`uv run --no-sync maturin develop --uv -m crates/vertebra-storage/Cargo.toml`), then run:

```bash
cargo test -p vertebra-storage --no-default-features --test it -- s3_sts && uv run --no-sync python -m mypy.stubtest vertebra.storage._native && uv run --no-sync pytest tests/unit/storage/test_signing.py -k "s3 or sts" -q --tb=short && uv run --no-sync ruff check python/vertebra/storage tests/unit/storage/test_signing.py
```

## Acceptance Criteria

- `S3SignConfig` signs and verifies STS presigned URLs with sorted RFC 3986 `X-Amz-Security-Token`, verified against a deterministic AWS SigV4 STS test vector under `--no-default-features`.
- `S3SignConfig` `Debug` output redacts `session_token`.
- Python `S3Config`, `SigningConfig`, `derive_signing_from_config`, `_SIGNING_BACKFILL_RULES`, `ObjectStoreSigner`, and `_native.pyi` carry `session_token` end-to-end with full `stubtest` parity.
- Tampered, missing, duplicate, or unexpected `X-Amz-Security-Token` parameters fail verification cleanly.

[^ch06-spec]: `.agents/bundles/specs/vdp-stacked-prs/chapters/ch06-storage-enterprise-signing/spec.md` — Chapter 06 specification.
[^storage-signing]: `crates/vertebra-storage/src/signing.rs::S3SignConfig` — `S3SignConfig::sign_v4_url` and `verify_v4_url`.
[^storage-lib]: `crates/vertebra-storage/src/lib.rs` — PyO3 `sign_s3_v4_url` and `verify_s3_v4_url` bindings.
[^py-signing]: `python/vertebra/storage/signing.py::SigningConfig` — Python `SigningConfig`, `derive_signing_from_config`, and `ObjectStoreSigner`.
[^py-common]: `python/vertebra/storage/_common.py::_SIGNING_BACKFILL_RULES` — S3 signing backfill rules on `BaseObjectStore`.
[^py-native-pyi]: `python/vertebra/storage/_native.pyi` — Type stubs for `sign_s3_v4_url` and `verify_s3_v4_url`.
