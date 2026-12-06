---
type: Task
id: "ch08-rust-runtime:t11"
chapter_id: ch08-rust-runtime
title: "Rename internal Native identifiers and drop task banners"
description: "Rename Rust-internal Native* types, constants, and import aliases in vertebra-py and vertebra-core to plain domain names, leaving the _NativeBatchLoopCallback pyclass for PA-23."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch08-rust-runtime:t07"
read_set:
  - "src/rs/vertebra-py/src/asgi.rs::NativeSpecialOutcome"
  - "src/rs/vertebra-py/src/asgi.rs::NativeStream"
  - "src/rs/vertebra-py/src/asgi.rs::NATIVE_ERROR_403_BODY"
  - "src/rs/vertebra-py/src/asgi.rs::NATIVE_ERROR_500_BODY"
  - src/rs/vertebra-py/src/gcp_auth.rs
  - src/rs/vertebra-py/src/gcp_identity.rs
  - "src/rs/vertebra-core/src/outbound/provider/ollama.rs::NativeCall"
files:
  - src/rs/vertebra-py/src/asgi.rs
  - src/rs/vertebra-py/src/gcp_auth.rs
  - src/rs/vertebra-py/src/gcp_identity.rs
  - src/rs/vertebra-core/src/outbound/provider/ollama.rs
tests:
  - src/py/tests/unit/server/test_asgi.py
  - src/py/tests/unit/storage/test_gcs_token_refresh.py
estimated_loc: 80
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
last_verified_at: "2026-12-06T09:25:00Z"
last_verified_commit: 69a937b0
verification_evidence: "cargo check vertebra-py + ollama 5/5 pass, only BatchLoopCallback remained for t22"
updated_at: "2026-12-06T09:25:00Z"
commit: 69a937b0
sources:
  - id: scout-rust-runtime
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md
    title: "Scout audit: Rust Runtime Crates (finding 10)"
  - id: product-guidelines
    resource: .agents/bundles/product/product-guidelines.md
    title: "Clean-break naming rules"
tags:
  - rust
  - naming
  - pyo3
---

# Rename internal Native identifiers and drop task banners

## Objective & Scope Boundary

Rename Rust-internal `Native*` names that break the clean-break naming rule [^product-guidelines] [^scout-rust-runtime]. Class: `equivalent`; no Python-visible name changes. The `_NativeBatchLoopCallback` pyclass and its Rust struct `NativeBatchLoopCallback` belong to `t22` (PA-23). Broker `Task 2.1` banners belong to `t03`.

## Bounded Read Manifest

- vertebra-py `asgi.rs`: `NativeSpecialOutcome` (14 uses), `NativeStream`, `NATIVE_ERROR_403_BODY`, `NATIVE_ERROR_500_BODY`.
- vertebra-py `gcp_auth.rs`: `use` aliases `GcpTokenCache as NativeGcpTokenCache`, `NativeGcpTokenSnapshot`.
- vertebra-py `gcp_identity.rs`: `NativeGcpIdTokenCache`, `NativeGcpIdTokenSnapshot` aliases.
- vertebra-core `ollama.rs`: `NativeCall`, the Ollama tool-call wire shape.

## Contracts & Edge Cases

- `NativeSpecialOutcome` -> `SpecialOutcome`; `NativeStream` -> `ResponseStream` unless that name collides in scope, then `AsgiStream`; `NATIVE_ERROR_*_BODY` -> `ERROR_*_BODY`.
- Drop the `as Native*` aliases. Where the core name collides with the Py wrapper, alias the core type as `CoreGcpTokenCache` or refer to it by path.
- `NativeCall` -> `OllamaToolCall`.
- Do not touch `#[pyclass(name = ..)]` strings or anything in `_vertebra.pyi`.
- vertebra-py is a PyO3 crate: run `make dev-ext EXT=core` and the `_vertebra` stubtest before Python tests.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| No stray names | `git grep -nE '\bNative[A-Z]\|\bNATIVE_' -- src/rs/vertebra-{core,http,py,bundler,storage}` | Only `NativeBatchLoopCallback` and `_NativeBatchLoopCallback` remain. |
| Stub | `mypy.stubtest vertebra._vertebra` | Pass. |
| ASGI | `pytest src/py/tests/unit/server/test_asgi.py` | Pass. |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-py --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --features outbound-http --lib --quiet -- ollama
make dev-ext EXT=core && uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync pytest src/py/tests/unit/server/test_asgi.py src/py/tests/unit/storage/test_gcs_token_refresh.py -q --tb=short
```

## Acceptance Criteria

- Only the PA-23 callback still carries a `Native` prefix in the five crates.
- Stubtest and the listed Python tests pass.

[^scout-rust-runtime]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md` — Scout audit: Rust Runtime Crates (finding 10).
[^product-guidelines]: `.agents/bundles/product/product-guidelines.md` — Clean-break naming rules.
