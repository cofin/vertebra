---
type: Task
id: "ch09-rust-drivers:t31"
chapter_id: ch09-rust-drivers
title: "Share RESP command bodies and move Redis onto them"
description: "Add shared RESP command argument builders and reply converters in vertebra-resp, then rewrite the Redis sync and async clients as thin wrappers."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch09-rust-drivers:t01"
  - "ch09-rust-drivers:t21"
  - "ch09-rust-drivers:t30"
read_set:
  - "src/rs/vertebra-resp/src/client.rs::py_helpers"
  - "src/rs/vertebra-redis/src/py_client.rs::SyncRedisClient"
  - "src/rs/vertebra-redis/src/py_client.rs::AsyncRedisClient"
  - "src/rs/vertebra-redis/src/lib.rs"
  - "src/py/vertebra/_redis.pyi"
files:
  - "src/rs/vertebra-resp/src/client.rs"
  - "src/rs/vertebra-resp/src/py_commands.rs"
  - "src/rs/vertebra-resp/src/lib.rs"
  - "src/rs/vertebra-redis/src/py_client.rs"
  - "src/rs/vertebra-redis/src/lib.rs"
  - "CHANGELOG.md"
tests:
  - "src/rs/vertebra-redis/tests/redis_client.rs"
  - "src/py/tests/unit/db/test_redis_valkey_driver.py"
  - "src/py/tests/unit/db/test_redis_valkey_resp3.py"
estimated_loc: 600
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: 1cd0d2d7
last_verified_commit: 19dc7258
verification_evidence: "vertebra_resp::py_commands + Redis thin wrappers + 20 tests + 0 arrow deps"
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Parent cleanup specification and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md
    title: "Scout audit: Rust Driver Crates"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md
    title: "Chapter contracts, keep list, and invariants"
tags:
  - redis
  - resp
  - public-change
---

# Share RESP command bodies and move Redis onto them

## Objective & Scope Boundary

Redis and Valkey bind 25 shared commands twice over one `RespEngine`, and each crate repeats sync and async method bodies (findings 11 and 12) [^scout]. PA-24 approves sharing the bodies while each Python signature stays [^root-spec]. This task builds the shared layer and moves Redis onto it.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-resp/src/client.rs::py_helpers`
- `src/rs/vertebra-redis/src/py_client.rs::SyncRedisClient`
- `src/rs/vertebra-redis/src/py_client.rs::AsyncRedisClient`
- `src/rs/vertebra-redis/src/lib.rs`
- `src/py/vertebra/_redis.pyi`

## Contracts & Edge Cases

- New `vertebra-resp/src/py_commands.rs` under `#[cfg(feature = "pyo3")]`. One function per shared command builds its argument vector from already-extracted Rust values, and one converts its reply to Python.
- `SyncRedisClient` and `AsyncRedisClient` methods extract Python arguments, call the shared builder, run on the engine (blocking or as `TaskAwaitable`), and call the shared converter.
- Keep Redis signatures: `delete(keys)`, `set` options, `py_to_redis_arg` argument coercion, and `validate_set_options`.
- `redis_hash_slot` keeps its Python signature and calls the shared RESP slot function.
- `REDIS_COMPLETION_DRAINER_ATTR` stays in the Redis crate.
- Add a `CHANGELOG.md` entry under internal changes.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Redis Rust tests | `--test redis_client` | Pass. |
| Python RESP tests | two test files | Pass unchanged. |
| Stub | `stubtest vertebra._redis` | Pass. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-resp -p vertebra-redis --lib --quiet
PYTHONPATH="src/py:." uv run --no-sync python -m mypy.stubtest vertebra._redis
uv run --no-sync pytest src/py/tests/unit/db/test_redis_valkey_driver.py src/py/tests/unit/db/test_redis_valkey_resp3.py -q --tb=short
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- Each shared command has one argument builder and one reply converter.
- `_redis.pyi` is unchanged and stubtest passes.
- `cargo tree -p vertebra-redis -e normal` shows no Arrow crate.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
