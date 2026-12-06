---
type: Task
id: "ch08-rust-runtime:t22"
chapter_id: ch08-rust-runtime
title: "Remove header-v1 branch and rename batch loop callback"
description: "PA-23: delete the ShmCache header-version-1 detection branch so old headers fail with InvalidMagic, and rename the _NativeBatchLoopCallback pyclass and its Rust struct."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: regression_tdd
depends_on:
  - "ch08-rust-runtime:t14"
  - "ch08-rust-runtime:t17"
  - "ch08-rust-runtime:t21"
read_set:
  - "src/rs/vertebra-core/src/broker/cache.rs::ShmCache::validate_header_layout"
  - "src/rs/vertebra-core/src/broker/cache.rs::test_shm_cache_attach_rejects_corrupted_arena_header_fields"
  - "src/rs/vertebra-py/src/asgi/batch.rs::NativeBatchLoopCallback"
  - "src/rs/vertebra-py/src/broker.rs"
files:
  - src/rs/vertebra-core/src/broker/cache.rs
  - src/rs/vertebra-py/src/asgi/batch.rs
  - CHANGELOG.md
tests:
  - src/rs/vertebra-core/src/broker/cache.rs
  - src/py/tests/unit/server/test_asgi.py
estimated_loc: 40
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
last_verified_at: "2026-12-06T09:25:00Z"
last_verified_commit: 31f7ebc5
verification_evidence: "PA-23 header-v1 branch removed + BatchLoopCallback renamed, 2/2 shm_cache_attach pass, 0 UnsupportedAbi(1)/NativeBatchLoopCallback hits"
updated_at: "2026-12-06T09:25:00Z"
commit: 31f7ebc5
sources:
  - id: scout-rust-runtime
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md
    title: "Scout audit: Rust Runtime Crates (finding 10)"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Owner Approval Register row PA-23"
tags:
  - rust
  - shared-memory
  - naming
  - public-change
---

# Remove header-v1 branch and rename batch loop callback

## Objective & Scope Boundary

Delete the stale header-version-1 detection in `ShmCache::validate_header_layout` and rename the `_NativeBatchLoopCallback` pyclass [^scout-rust-runtime]. Class: `behavior_change`, public; implements PA-23 [^root-spec]. Paths assume the `t14` and `t17` splits.

## Bounded Read Manifest

- Paths name the files `t14` and `t17` create. Today the code lives in `vertebra-core/src/broker.rs` and `vertebra-py/src/asgi.rs`.
- `validate_header_layout`: when `hdr_magic != SHM_CACHE_MAGIC` and the value is a power of two in `16..=MAX_SHM_CACHE_CAPACITY`, it returns `UnsupportedAbi(1)`.
- `test_shm_cache_attach_rejects_corrupted_arena_header_fields` sets `header().magic = 16` and expects `UnsupportedAbi(1)`.
- `#[pyclass(name = "_NativeBatchLoopCallback", frozen, immutable_type)]` on `NativeBatchLoopCallback`; no Python file or `.pyi` names it.
- vertebra-py `broker.rs` maps `BrokerError::UnsupportedAbi(_)` to a Python error; it stays.

## Contracts & Edge Cases

- Delete the inner `if` and its comment; a wrong magic always returns `BrokerError::InvalidMagic(u64::from(hdr_magic))`.
- `UnsupportedAbi` stays for real version mismatches (`hdr_version != SHM_CACHE_HEADER_VERSION`).
- Update the test: `magic = 16` now expects `InvalidMagic(16)`.
- Rename the struct to `BatchLoopCallback` and the pyclass name to `_BatchLoopCallback`. Confirm with `git grep -n NativeBatchLoopCallback -- src` that no Python code or stub references it.
- Run `make dev-ext EXT=core` and the `_vertebra` stubtest.
- Add a `CHANGELOG.md` entry: attaching to a pre-v2 SHM cache header now reports invalid magic.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Old v1 header | `magic = 16` | `InvalidMagic(16)`. |
| Bad version | `header_version = 0` | `UnsupportedAbi(0)` (unchanged). |
| Rename | `git grep -n NativeBatchLoopCallback -- src` | No hits. |
| ASGI batch loop | `pytest src/py/tests/unit/server/test_asgi.py` | Pass. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --lib --quiet -- shm_cache_attach
make dev-ext EXT=core && uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync pytest src/py/tests/unit/server/test_asgi.py -q --tb=short
```

## Acceptance Criteria

- No `UnsupportedAbi(1)` literal remains in `src/rs`.
- No `Native` prefix remains in the five runtime crates, and the CHANGELOG entry exists.

[^scout-rust-runtime]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md` — Scout audit: Rust Runtime Crates (finding 10).
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Owner Approval Register row PA-23.
