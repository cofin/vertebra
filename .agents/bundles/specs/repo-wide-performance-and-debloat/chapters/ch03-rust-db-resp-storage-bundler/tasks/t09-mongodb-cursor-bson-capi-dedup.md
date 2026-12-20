---
type: Task
id: "ch03:t09"
chapter_id: ch03-rust-db-resp-storage-bundler
title: "Accelerate vertebra-mongodb cursor, BSON encoding, and deduplicate wrappers"
description: "Remove per-document tokio::time::timeout in cursor.rs, add direct BSON buffer encoding with PyO3 0.30.1 PyDateTime types, and deduplicate sync/async client, cursor, and BSON decode wrappers (-850 to -1,200 prod LOC)."
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/rs/vertebra-mongodb/src/arrow_export.rs
  - src/rs/vertebra-mongodb/src/bson_decode.rs
  - src/rs/vertebra-mongodb/src/bson_encode.rs
  - src/rs/vertebra-mongodb/src/cursor.rs
  - src/rs/vertebra-mongodb/src/py_async_client.rs
  - src/rs/vertebra-mongodb/src/py_client_args.rs
  - src/rs/vertebra-mongodb/src/py_cursor.rs
  - src/rs/vertebra-mongodb/src/py_raw_cursor.rs
  - src/rs/vertebra-mongodb/src/py_sync_client.rs
files:
  - src/rs/vertebra-mongodb/src/arrow_export.rs
  - src/rs/vertebra-mongodb/src/bson_decode.rs
  - src/rs/vertebra-mongodb/src/bson_encode.rs
  - src/rs/vertebra-mongodb/src/cursor.rs
  - src/rs/vertebra-mongodb/src/py_async_client.rs
  - src/rs/vertebra-mongodb/src/py_client_args.rs
  - src/rs/vertebra-mongodb/src/py_cursor.rs
  - src/rs/vertebra-mongodb/src/py_raw_cursor.rs
  - src/rs/vertebra-mongodb/src/py_sync_client.rs
tests:
  - src/py/tests/unit/db/adapters/mongodb/test_bson.py
  - src/py/tests/unit/db/adapters/mongodb/test_driver.py
estimated_loc: 1100
plan_revision: 3
plan_commit: f9db7db3
commit: f002fe9d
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
    title: "MongoDB cursor timeout, BSON encoding, and wrapper deduplication audit"
  - id: rs-mongo-cursor
    resource: repo:src/rs/vertebra-mongodb/src/cursor.rs
    title: "MongoCursorHandle per-document tokio::time::timeout advance"
  - id: rs-mongo-encode
    resource: repo:src/rs/vertebra-mongodb/src/bson_encode.rs
    title: "Python-to-BSON encoding and Python datetime type lookups"
  - id: rs-mongo-decode
    resource: repo:src/rs/vertebra-mongodb/src/bson_decode.rs
    title: "BSON-to-Python decoding and Arrow export paths"
  - id: rs-mongo-sync
    resource: repo:src/rs/vertebra-mongodb/src/py_sync_client.rs
    title: "Sync MongoDB PyO3 client wrapper"
  - id: rs-mongo-async
    resource: repo:src/rs/vertebra-mongodb/src/py_async_client.rs
    title: "Async MongoDB PyO3 client wrapper"
tags:
  - rust
  - mongodb
  - bson
  - pyo3
  - performance
  - debloat
---

# Accelerate vertebra-mongodb cursor, BSON encoding, and deduplicate wrappers

## Objective & Scope Boundary

1. **Eliminate per-document Tokio timeout (`cursor.rs`)**[^rs-mongo-cursor]: Apply `socket_timeout_ms` once around batch/RPC fetch operations (`fetch_batch`, `next_batch`, `getMore` boundary) instead of registering a `tokio::time::timeout` timer wheel entry for every buffered document in `advance_cursor`.
2. **Direct BSON serialization & PyO3 `PyDateTime` wrappers (`src/rs/vertebra-mongodb/src/bson_encode.rs`, `src/rs/vertebra-mongodb/src/bson_decode.rs`)**[^rs-mongo-encode][^rs-mongo-decode]: Encode Python mappings, lists, and scalars directly into raw BSON byte buffers (`Vec<u8>` / `RawDocumentBuf`) avoiding intermediate `bson::Document` heap trees, and use PyO3 0.30.1 `pyo3::types::{PyDateTime, PyDateAccess, PyTimeAccess, PyTzInfoAccess, PyTzInfo}` (`cast::<PyDateTime>`, accessor traits, and `PyDateTime::new` / `PyDateTime::from_timestamp`) instead of Python attribute/method lookups or raw `PyDateTime_IMPORT` FFI macros.
3. **Deduplicate sync/async & BSON wrappers (`py_sync_client.rs`[^rs-mongo-sync], `py_async_client.rs`[^rs-mongo-async], `py_cursor.rs`, `py_raw_cursor.rs`, `py_client_args.rs`, `bson_decode.rs`, `arrow_export.rs`)**: Factor shared declarative PyO3 delegation macros and unified raw/typed BSON decoders to remove `-850` to `-1,200` prod LOC[^repo-audit] while preserving every public PyO3 signature.

Out of scope: modifying `.pyi` paths or `module-name` values owned by `refactor/relocate-native-extensions-and-pyprojects`.

## Bounded Read Manifest

- `src/rs/vertebra-mongodb/src/{cursor,bson_encode,bson_decode,arrow_export}.rs` — cursor batching, BSON serialization/deserialization, and Arrow projection.
- `src/rs/vertebra-mongodb/src/{py_sync_client,py_async_client,py_cursor,py_raw_cursor,py_client_args}.rs` — duplicated sync/async client and cursor PyO3 wrappers.

## Contracts & Edge Cases

- Batch-level timeout enforcement must still raise `MongoError::Operational` (`is_transient = true`) when a server batch fetch exceeds `socket_timeout_ms`, without slowing buffered document iteration when documents are already in memory.
- Direct raw BSON serialization must continue enforcing `MAX_BSON_OBJECT_SIZE` (16 MiB), `MAX_BSON_NESTING_DEPTH` (128), NUL-byte key rejection, and full fidelity for custom markers (`ObjectId`, `Decimal128`, `Int32`, `Int64`, `BsonBinary`, `BsonRegex`, `BsonTimestamp`, `MinKey`, `MaxKey`, `UUID`, aware/naive `datetime`).
- PyO3 0.30.1 `pyo3::types::{PyDateTime, PyDateAccess, PyTimeAccess, PyTzInfoAccess, PyTzInfo}` handles CPython datetime capsule initialization safely under Python 3.12–3.15 and free-threaded 3.14t/3.15t without raw `PyDateTime_IMPORT`, preserves UTC timezone handling (and `tz_aware` / `datetime` subtype behavior), and handles pre-1970 negative timestamps and sub-second millisecond truncation identically to existing tests.
- All exported sync and async MongoDB client/cursor classes keep identical names, argument defaults, and exception semantics.

## Test Matrix

| Case | Target | Assertion |
|---|---|---|
| Direct BSON encode/decode & PyO3 `PyDateTime` types | `vertebra-mongodb` `--lib` unit tests, `test_bson.py` | Round-trip parity for all BSON types, negative/UTC datetimes, depth limit (128), 16 MiB limit, and NUL-key rejection |
| Batch-scoped socket timeout | `vertebra-mongodb` `cursor` unit tests | Single batch deadline triggers `Operational` transient error without per-doc timer registration on buffered docs |
| Sync/async client & cursor parity | `vertebra-mongodb` `--lib` tests, `test_driver.py` | All sync/async client, typed cursor, and raw cursor operations pass after `-850–1,200` prod LOC deduplication |

## Verification

```bash
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --all-targets -- -D warnings && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --lib -- --quiet
```

## Acceptance Criteria

1. `MongoCursorHandle` applies `socket_timeout_ms` at batch/RPC boundaries rather than per document.
2. Direct BSON encoding and PyO3 0.30.1 `pyo3::types::{PyDateTime, PyDateAccess, PyTimeAccess, PyTzInfoAccess, PyTzInfo}` pass all Rust unit tests and `test_bson.py` with byte-accurate BSON output.
3. Deduplicated sync/async client, cursor, and BSON decode wrappers remove 850–1,200 prod LOC with zero Clippy warnings.

[^repo-audit]: `../../../research/repo-wide-performance-and-debloat_20261219.md`
[^rs-mongo-cursor]: `src/rs/vertebra-mongodb/src/cursor.rs`
[^rs-mongo-encode]: `src/rs/vertebra-mongodb/src/bson_encode.rs`
[^rs-mongo-decode]: `src/rs/vertebra-mongodb/src/bson_decode.rs`
[^rs-mongo-sync]: `src/rs/vertebra-mongodb/src/py_sync_client.rs`
[^rs-mongo-async]: `src/rs/vertebra-mongodb/src/py_async_client.rs`
