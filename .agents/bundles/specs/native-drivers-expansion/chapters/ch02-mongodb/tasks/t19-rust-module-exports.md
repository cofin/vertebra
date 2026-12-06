---
type: Task
id: "ch02-mongodb:t19"
chapter_id: ch02-mongodb
title: "Finalize vertebra._mongodb module exports and __all__"
description: "Set the sorted __all__ in src/rs/vertebra-mongodb/src/lib.rs, confirm every register call, and verify the full crate test, fmt, clippy, and ring checks."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t18"
read_set:
  - "src/rs/vertebra-redis/src/lib.rs:63-105"
files:
  - src/rs/vertebra-mongodb/src/lib.rs
tests:
  - src/rs/vertebra-mongodb/src/lib.rs
estimated_loc: 90
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-06T03:45:00Z"
sources:
  - id: redis-lib
    resource: src/rs/vertebra-redis/src/lib.rs
    title: "Complete pymodule export registration"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "REQ-02 and REQ-22 module surface"
tags:
  - rust
  - mongodb
  - pyo3
---

# t19 — Finalize `vertebra._mongodb` module exports and `__all__`

## Objective & Scope Boundary

Set a sorted `__all__` in `src/rs/vertebra-mongodb/src/lib.rs` and confirm `_mongodb` calls every register function from `t04`–`t18` [^redis-lib]. A fixed `__all__` keeps `mypy.stubtest` stable for `t20` [^root-spec].

## Bounded Read Manifest

- `src/rs/vertebra-redis/src/lib.rs:63-105` — Complete `#[pymodule(gil_used = false)]` registration.

## Contracts & Edge Cases

- `_mongodb` calls `register_bson_types`, `register_bson_markers`, `register_bson_encode`, `register_bson_decode`, `register_py_cursors`, `register_py_raw_cursors`, `register_py_sync_client`, and `register_py_async_client`.
- `__all__` lists, sorted: `AWS_AUTH_COMPILED`, `AsyncMongoDBClient`, `AsyncMongoDBCursor`, `AsyncMongoDBRawCursor`, `BsonBinary`, `BsonJavaScript`, `BsonRegex`, `BsonSymbol`, `BsonTimestamp`, `BsonUndefined`, `Decimal128`, `FREE_THREADED`, `GIL_USED`, `Int32`, `Int64`, `MaxKey`, `MinKey`, `ObjectId`, `SyncMongoDBClient`, `SyncMongoDBCursor`, `SyncMongoDBRawCursor`, `__version__`, `bson_size`, `bson_type_name`, `decode_bson`, `encode_bson`.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| Module exports | Build `_mongodb` in a Rust test via `PyModule::new` and the module init | Every `__all__` name resolves; `GIL_USED` is `false` |
| Sorted `__all__` | Read `__all__` | Equals its sorted copy |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --quiet
cargo fmt --manifest-path src/rs/Cargo.toml -p vertebra-mongodb -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --all-targets --quiet -- -D warnings
! cargo tree --manifest-path src/rs/Cargo.toml -p vertebra-mongodb -e normal -i ring 2>/dev/null | grep -q '^ring v'
```

## Acceptance Criteria

- [ ] `__all__` is sorted and every name resolves.
- [ ] Full crate tests, `cargo fmt --check`, and `cargo clippy` pass.
- [ ] No `ring` edge in normal dependencies.

[^redis-lib]: `src/rs/vertebra-redis/src/lib.rs` — Complete module registration.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-02 and REQ-22 module surface.
