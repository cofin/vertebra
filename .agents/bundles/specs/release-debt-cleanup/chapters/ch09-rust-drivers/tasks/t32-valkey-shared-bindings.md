---
type: Task
id: "ch09-rust-drivers:t32"
chapter_id: ch09-rust-drivers
title: "Move Valkey onto the shared RESP bodies"
description: "Rewrite the Valkey sync and async client command methods to call the shared vertebra-resp builders and converters, keeping Valkey signatures."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch09-rust-drivers:t31"
read_set:
  - "src/rs/vertebra-resp/src/py_commands.rs"
  - "src/rs/vertebra-valkey/src/client.rs::SyncValkeyClient"
  - "src/rs/vertebra-valkey/src/client.rs::AsyncValkeyClient"
  - "src/rs/vertebra-valkey/src/lib.rs"
  - "src/py/vertebra/_valkey.pyi"
files:
  - "src/rs/vertebra-valkey/src/client.rs"
  - "src/rs/vertebra-valkey/src/lib.rs"
  - "src/rs/vertebra-resp/src/py_commands.rs"
tests:
  - "src/rs/vertebra-valkey/tests/valkey_client.rs"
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
commit: 19dc7258
last_verified_commit: 19dc7258
verification_evidence: "Valkey thin wrappers over py_commands + 24 tests + 0 arrow deps"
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
  - valkey
  - resp
  - public-change
---

# Move Valkey onto the shared RESP bodies

## Objective & Scope Boundary

Second half of PA-24 [^root-spec]: Valkey uses the `t31` shared layer (finding 12) [^scout].

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-resp/src/py_commands.rs`
- `src/rs/vertebra-valkey/src/client.rs::SyncValkeyClient`
- `src/rs/vertebra-valkey/src/client.rs::AsyncValkeyClient`
- `src/rs/vertebra-valkey/src/lib.rs`
- `src/py/vertebra/_valkey.pyi`

## Contracts & Edge Cases

- Keep Valkey signatures: `delete(*keys)`, keyword-only `set` options, and `extract_bytes_arg` coercion.
- Do not add `validate_set_options` to Valkey (non-goal).
- `valkey_hash_slot(key: &[u8])` keeps its signature and calls the shared slot function.
- Add builders to `py_commands.rs` only for Valkey-only commands that Redis also lacks a copy of; otherwise reuse.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Valkey Rust tests | `--lib` and `--test valkey_client` | Pass. |
| Python RESP tests | two test files | Pass unchanged. |
| Stub | `stubtest vertebra._valkey` | Pass. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-valkey --lib --quiet
PYTHONPATH="src/py:." uv run --no-sync python -m mypy.stubtest vertebra._valkey
uv run --no-sync pytest src/py/tests/unit/db/test_redis_valkey_driver.py src/py/tests/unit/db/test_redis_valkey_resp3.py -q --tb=short
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- Valkey command methods hold no command-building logic of their own.
- `_valkey.pyi` is unchanged and stubtest passes.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
