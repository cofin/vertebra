---
type: Task
id: "ch08-rust-runtime:t06"
chapter_id: ch08-rust-runtime
title: "Collapse storage signing wrapper ladders"
description: "Fold the HmacSigner sign/verify pairs and the sign_gcs_v4 option, cache, and IAM-endpoint ladders in vertebra-storage signing.rs into one function per behavior."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/rs/vertebra-storage/src/signing.rs::HmacSigner::sign_url"
  - "src/rs/vertebra-storage/src/signing.rs::HmacSigner::sign_url_checked"
  - "src/rs/vertebra-storage/src/signing.rs::HmacSigner::verify_url"
  - "src/rs/vertebra-storage/src/signing.rs::HmacSigner::verify_url_checked"
  - "src/rs/vertebra-storage/src/signing.rs::sign_gcs_v4_hmac_url"
  - "src/rs/vertebra-storage/src/signing.rs::sign_gcs_v4_with_options_and_cache"
  - "src/rs/vertebra-storage/src/signing.rs::sign_gcs_v4_with_iam_endpoint"
  - "src/rs/vertebra-storage/src/signing.rs::sign_gcs_v4_with_iam_endpoint_and_cache"
  - src/rs/vertebra-storage/src/lib.rs
files:
  - src/rs/vertebra-storage/src/signing.rs
  - src/rs/vertebra-storage/src/lib.rs
  - src/rs/vertebra-storage/tests/storage_engine_tests.rs
tests:
  - src/rs/vertebra-storage/tests/storage_engine_tests.rs
  - src/py/tests/unit/storage/test_signing.py
estimated_loc: 220
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
last_verified_at: "2026-12-06T09:25:00Z"
last_verified_commit: 3226a2c4
verification_evidence: "cargo clippy -D warnings pass, vertebra-storage 16 lib + 13 IT passed, _storage stubtest pass"
updated_at: "2026-12-06T09:25:00Z"
commit: 3226a2c4
sources:
  - id: scout-rust-runtime
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md
    title: "Scout audit: Rust Runtime Crates (findings 3, 4)"
tags:
  - rust
  - indirection
  - storage
  - pyo3
---

# Collapse storage signing wrapper ladders

## Objective & Scope Boundary

Reduce `vertebra-storage/src/signing.rs` to one function per signing behavior [^scout-rust-runtime]. Class: `equivalent`. Helper deduplication (`hmac_sha256`, loopback, percent-decode) belongs to `t07`; SigV4 sharing to `t08`.

## Bounded Read Manifest

- `HmacSigner`: `sign_url` forwards to `sign_url_checked`; `verify_url` forwards to `verify_url_checked`.
- GCS V4: `sign_gcs_v4_with_options_and_cache` -> `sign_gcs_v4_with_options_and_cache_checked`; `sign_gcs_v4_with_iam_endpoint` -> `sign_gcs_v4_with_iam_endpoint_and_cache` -> `sign_gcs_v4_with_options_and_handle_checked`; `sign_gcs_v4_hmac_url`.
- `lib.rs` pyfunctions and pymethods that call these.
- `storage_engine_tests.rs` callers.

## Contracts & Edge Cases

- Keep the `_checked` form (it returns the error) and rename it to the short name, or keep the short name and delete the unchecked form; pick whichever leaves production callers unchanged. Never keep both.
- `sign_gcs_v4_with_iam_endpoint` and `sign_gcs_v4_with_options_and_cache` are reached only from tests: delete them and point tests at the remaining function.
- `sign_gcs_v4_hmac_url` has no production caller: delete it unless a pyfunction in `lib.rs` exports it.
- Python-visible names in `_storage.pyi` stay unchanged. vertebra-storage is a PyO3 crate: run `make dev-ext EXT=storage` and the `_storage` stubtest before Python tests.
- Error text that Python tests match stays identical.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Signing engine tests | `cargo test -p vertebra-storage --test storage_engine_tests sign` | Pass. |
| Python signing | `pytest src/py/tests/unit/storage/test_signing.py` | Pass after `make dev-ext EXT=storage`. |
| Stub | `mypy.stubtest vertebra._storage` | Pass. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-storage --lib --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-storage --test storage_engine_tests sign --quiet
make dev-ext EXT=storage && uv run --no-sync python -m mypy.stubtest vertebra._storage
uv run --no-sync pytest src/py/tests/unit/storage/test_signing.py -q --tb=short
```

## Acceptance Criteria

- No signing function only forwards to another.
- `_storage.pyi` is unchanged and stubtest passes.

[^scout-rust-runtime]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md` — Scout audit: Rust Runtime Crates (findings 3, 4).
