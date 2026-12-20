---
type: Task
id: "ch03:t07"
chapter_id: ch03-rust-db-resp-storage-bundler
title: "Accelerate vertebra-storage signing, parallel I/O, CRC32C and fix TOCTOU"
description: "Cache parsed RSA SigningKey for OCI and GCS V4, parallelize get_ranges and write_chunk, add hardware-accelerated CRC32C, close conditional multipart TOCTOU, and deduplicate 550-850 prod LOC in vertebra-storage."
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/rs/vertebra-storage/src/lib.rs
  - src/rs/vertebra-storage/src/oci.rs
  - src/rs/vertebra-storage/src/signing.rs
  - src/rs/vertebra-storage/src/r2.rs
  - src/rs/vertebra-storage/src/gcp_auth.rs
  - src/rs/vertebra-storage/src/store/config.rs
  - src/rs/vertebra-storage/src/store/digest.rs
  - src/rs/vertebra-storage/src/store/engine.rs
  - src/rs/vertebra-storage/src/store/error.rs
  - src/rs/vertebra-storage/src/store/gcs_compose.rs
  - src/rs/vertebra-storage/src/store/multipart.rs
files:
  - src/rs/vertebra-storage/src/lib.rs
  - src/rs/vertebra-storage/src/oci.rs
  - src/rs/vertebra-storage/src/signing.rs
  - src/rs/vertebra-storage/src/r2.rs
  - src/rs/vertebra-storage/src/gcp_auth.rs
  - src/rs/vertebra-storage/src/store/config.rs
  - src/rs/vertebra-storage/src/store/digest.rs
  - src/rs/vertebra-storage/src/store/engine.rs
  - src/rs/vertebra-storage/src/store/error.rs
  - src/rs/vertebra-storage/src/store/gcs_compose.rs
  - src/rs/vertebra-storage/src/store/multipart.rs
tests:
  - src/rs/vertebra-storage/tests/it/checksums.rs
  - src/rs/vertebra-storage/tests/it/engine.rs
  - src/rs/vertebra-storage/tests/it/multipart.rs
  - src/rs/vertebra-storage/tests/it/oci.rs
  - src/rs/vertebra-storage/tests/it/signing.rs
estimated_loc: 900
plan_revision: 3
plan_commit: f9db7db3
commit: 4869118f
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:55:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: repo-audit
    resource: ../../../research/repo-wide-performance-and-debloat_20261219.md
    title: "Storage RSA signing cache, parallel I/O, CRC32C, and TOCTOU audit"
  - id: rs-storage-oci
    resource: repo:src/rs/vertebra-storage/src/oci.rs
    title: "OCI per-request RSA PEM parsing and sequential get_ranges"
  - id: rs-storage-signing
    resource: repo:src/rs/vertebra-storage/src/signing.rs
    title: "GCS V4 and OCI RSA PEM parsing helpers"
  - id: rs-storage-digest
    resource: repo:src/rs/vertebra-storage/src/store/digest.rs
    title: "Software slice-by-8 Crc32cHasher"
  - id: rs-storage-engine
    resource: repo:src/rs/vertebra-storage/src/store/engine.rs
    title: "Conditional multipart pre-flight HEAD check TOCTOU"
  - id: rs-storage-multipart
    resource: repo:src/rs/vertebra-storage/src/store/multipart.rs
    title: "Sequential MultipartUploadSession::write_chunk uploads"
tags:
  - rust
  - storage
  - security
  - performance
  - debloat
---

# Accelerate vertebra-storage signing, parallel I/O, CRC32C and fix TOCTOU

## Objective & Scope Boundary

1. **Cached RSA `SigningKey`/`VerifyingKey` (`signing.rs`, `oci.rs`)**[^rs-storage-signing][^rs-storage-oci]: Cache parsed `Arc<SigningKey<Sha256>>` and `Arc<VerifyingKey<Sha256>>` in a bounded `RwLock` map keyed by `[u8; 32]` SHA-256 of trimmed PEM, and pre-parse credentials once in `OciObjectStore::new` (`3–10x` OCI/GCS signing throughput)[^repo-audit].
2. **Parallel `get_ranges` and `write_chunk` (`src/rs/vertebra-storage/src/oci.rs::OciObjectStore::get_ranges`, `src/rs/vertebra-storage/src/store/multipart.rs::MultipartUploadSession::write_chunk`)**[^rs-storage-oci][^rs-storage-multipart]: Execute `OciObjectStore::get_ranges` concurrently via bounded `futures::stream::iter(...).buffered(concurrency)` preserving range order, and pipeline multi-part uploads emitted by `MultipartUploadSession::write_chunk` with bounded concurrency while preserving part order and fail-closed `had_error` state.
3. **Hardware-accelerated CRC32C (`src/rs/vertebra-storage/src/store/digest.rs`)**[^rs-storage-digest]: Add runtime-dispatched hardware CRC32C (`std::arch::x86_64::_mm_crc32_u64`/`_mm_crc32_u8` under `is_x86_feature_detected!("sse4.2")` and `std::arch::aarch64::__crc32cd`/`__crc32cb` under `is_aarch64_feature_detected!("crc")`) falling back to existing `CRC32C_TABLES` slice-by-8 with zero new Cargo dependencies.
4. **Close conditional multipart TOCTOU (`src/rs/vertebra-storage/src/store/engine.rs::ObjectStoreEngine::create_multipart`, `src/rs/vertebra-storage/src/store/multipart.rs`, `src/rs/vertebra-storage/src/oci.rs`, `src/rs/vertebra-storage/src/lib.rs::to_py_err`)**[^rs-storage-engine]: Enforce `if_not_exists`, `if_match`, and `if_none_match` atomically at multipart completion (local FS, memory, OCI commit headers, S3/GCS conditional complete where supported), fail closed with `StorageError::NotSupported` when a backend cannot guarantee atomic conditional multipart commit instead of relying only on a racy pre-upload `HEAD`, and map `StorageError::NotSupported` -> `PyNotImplementedError` in `src/rs/vertebra-storage/src/lib.rs::to_py_err`.
5. **Deduplicate `-550` to `-850` prod LOC** across `oci.rs`, `signing.rs`, `r2.rs`, `gcp_auth.rs`, and `store/*.rs` via shared HTTP client pool selection, error conversion, and header-mapping helpers.

Out of scope: adding new crates outside `Cargo.lock` or modifying Python `storage/` wrappers (`ch07`).

## Bounded Read Manifest

- `src/rs/vertebra-storage/src/lib.rs` — `to_py_err` PyO3 exception mapping (`StorageError::NotSupported` -> `PyNotImplementedError`).
- `src/rs/vertebra-storage/src/{oci,signing,r2,gcp_auth}.rs` — RSA PEM parsing, OCI REST client, R2 uniform accumulator, and GCP auth helpers.
- `src/rs/vertebra-storage/src/store/{config,digest,engine,error,gcs_compose,multipart}.rs` — `Crc32cHasher`, `create_multipart`, `MultipartUploadSession`, and error/config helpers.

## Contracts & Edge Cases

- The bounded RSA key cache must key by full SHA-256 digest of trimmed PEM (never raw unhashed secrets in logs/errors, bounded eviction at e.g. 64 entries) and reject invalid PEMs with identical `SigningError::InvalidKey`.
- Hardware CRC32C must match the slice-by-8 Castagnoli polynomial (`0x82F6_3B78`) byte-for-byte across empty slices, unaligned slices, arbitrary chunk splits, and large payloads (>1 MiB).
- `MultipartUploadSession::write_chunk` must wait for or drain any in-flight part uploads before `complete()`/`abort()`, record `flushed_part_sizes` in logical part order, and mark `had_error = true` if any concurrent part upload fails.
- Concurrent `create_multipart(..., if_not_exists=true)` races on the same key must allow at most one completion to succeed and return `StorageError::AlreadyExists` for the loser.

## Test Matrix

| Case | Target | Assertion |
|---|---|---|
| RSA signing cache hit & invalid PEM | `tests/it/signing.rs`, `tests/it/oci.rs` | Repeated OCI and GCS V4 signs produce identical verified signatures; invalid PEM returns `InvalidKey` |
| Hardware vs software CRC32C parity | `tests/it/checksums.rs`, `digest` unit tests | Hardware path matches slice-by-8 across 0..64 KiB, unaligned offsets, and split updates |
| Parallel `get_ranges` & `write_chunk` | `tests/it/oci.rs`, `tests/it/multipart.rs` | Out-of-order range completions return in input order; multi-part failure sets `had_error` and blocks `complete()` |
| Conditional multipart race (TOCTOU) | `tests/it/multipart.rs`, `tests/it/engine.rs` | Two concurrent `create_only` multipart uploads on the same key yield one `Ok` and one `AlreadyExists`; unsupported remote conditional multipart fails closed |

## Verification

```bash
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-storage --all-targets -- -D warnings && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-storage --test it -- --quiet
```

## Acceptance Criteria

1. OCI and GCS V4 signing reuse cached RSA `SigningKey`/`VerifyingKey` instances without re-parsing PEM per request.
2. `get_ranges` and `write_chunk` run concurrently with preserved ordering, hardware CRC32C passes bit-exact parity tests, and conditional multipart uploads close the pre-flight `HEAD` TOCTOU race.
3. `vertebra-storage` removes 550–850 prod LOC and passes Clippy and all `tests/it` integration suites.

[^repo-audit]: `../../../research/repo-wide-performance-and-debloat_20261219.md`
[^rs-storage-oci]: `src/rs/vertebra-storage/src/oci.rs`
[^rs-storage-signing]: `src/rs/vertebra-storage/src/signing.rs`
[^rs-storage-digest]: `src/rs/vertebra-storage/src/store/digest.rs`
[^rs-storage-engine]: `src/rs/vertebra-storage/src/store/engine.rs`
[^rs-storage-multipart]: `src/rs/vertebra-storage/src/store/multipart.rs`
