---
type: Task
id: "ch08-rust-runtime:t25"
chapter_id: ch08-rust-runtime
title: "Expose remaining and reset_after on native RateLimiter"
description: "Add remaining(key) -> int and reset_after(key, tokens=1) -> float methods to Rust RateLimiter in vertebra-py/src/telemetry.rs and _vertebra.pyi, matching RateLimitGuard refill semantics and PA-22 poison recovery."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: regression_tdd
depends_on:
  - "ch08-rust-runtime:t21"
read_set:
  - "src/rs/vertebra-py/src/telemetry.rs::RateLimiter"
  - "src/py/vertebra/_vertebra.pyi::RateLimiter"
files:
  - src/rs/vertebra-py/src/telemetry.rs
  - src/py/vertebra/_vertebra.pyi
tests:
  - src/rs/vertebra-py/src/telemetry.rs
  - src/py/tests/unit/framework/test_framework_subdomains.py
estimated_loc: 70
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T03:45:00Z"
last_verified_at: "2026-12-06T09:25:00Z"
last_verified_commit: fce9b48d
verification_evidence: "RateLimiter.remaining/reset_after with PA-22 recovery, 8/8 telemetry tests + _vertebra stubtest pass"
updated_at: "2026-12-06T09:25:00Z"
commit: fce9b48d
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Parent cleanup spec and PA-22 poison recovery policy"
  - id: telemetry-rs
    resource: src/rs/vertebra-py/src/telemetry.rs
    title: "Native RateLimiter pyclass implementation and unit tests"
  - id: vertebra-pyi
    resource: src/py/vertebra/_vertebra.pyi
    title: "Public stub declarations for vertebra._vertebra.RateLimiter"
tags:
  - rust
  - pyo3
  - rate-limit
  - hot-path
---

# Expose remaining and reset_after on native RateLimiter

## Objective & Scope Boundary

Expose `remaining(&self, key: &str) -> u64` and `reset_after(&self, key: &str, tokens: u64) -> f64` (`#[pyo3(signature = (key, tokens=1))]`) on Rust `RateLimiter` in `src/rs/vertebra-py/src/telemetry.rs:356-435` and `src/py/vertebra/_vertebra.pyi` [^telemetry-rs] [^vertebra-pyi]. This unblocks `ch02:t11` to delete the Python `OrderedDict`+`Lock` shadow bucket without losing rate-limit header introspection. Class: `equivalent` (additive internal native surface) [^root-spec].

## Bounded Read Manifest

- `src/rs/vertebra-py/src/telemetry.rs:356-435` (`RateLimiter` struct, refill calculation, and `#[pymethods]`) and `:615-690` (existing `RateLimiter` Rust unit tests)
- `src/py/vertebra/_vertebra.pyi` (`class RateLimiter`)

## Contracts & Edge Cases

- Add `remaining(&self, key: &str) -> u64` on `RateLimiter`: computes the refilled token count for `key` (or full `capacity` when `key` has no bucket entry) without consuming tokens, returning the floor as `u64`.
- Add `#[pyo3(signature = (key, tokens=1))] pub fn reset_after(&self, key: &str, tokens: u64) -> f64` on `RateLimiter`: returns `0.0` when `tokens == 0` or the refilled bucket already has at least `tokens`, else `(deficit / refill_rate)` matching `RateLimitGuard`'s refill semantics (`0.0` or non-negative finite seconds; handle `refill_rate <= 0.0` cleanly without NaN).
- Acquire the internal mutex with `.lock().unwrap_or_else(std::sync::PoisonError::into_inner)` per PA-22.
- Declare both methods in `src/py/vertebra/_vertebra.pyi` on `RateLimiter`:
  - `def remaining(self, key: str) -> int: ...`
  - `def reset_after(self, key: str, tokens: int = 1) -> float: ...`
- Add Rust unit tests in `src/rs/vertebra-py/src/telemetry.rs` covering unknown keys, partially depleted keys, post-refill recovery, `tokens=0`, and zero-refill-rate buckets.
- Rebuild with `make dev-ext EXT=core` and confirm `mypy.stubtest vertebra._vertebra` passes.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Unknown key | `remaining("new")`, `reset_after("new", 1)` | Full capacity; `0.0` seconds. |
| Depleted bucket | Consume all tokens, query `remaining` and `reset_after(k, 1)` | `0` remaining; positive seconds matching `1.0 / refill_rate`. |
| Zero tokens requested | `reset_after(k, 0)` on depleted bucket | `0.0`. |
| Stub parity | `mypy.stubtest vertebra._vertebra` | Pass. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py --lib --quiet -- telemetry::tests
make dev-ext EXT=core && uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync pytest src/py/tests/unit/framework/test_framework_subdomains.py -q --tb=short
```

## Acceptance Criteria

- `RateLimiter.remaining` and `RateLimiter.reset_after` are implemented with PA-22 poison recovery, declared in `_vertebra.pyi`, and covered by Rust unit tests.
- `mypy.stubtest vertebra._vertebra` and the listed unit tests pass.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup spec and PA-22 poison recovery policy.
[^telemetry-rs]: `src/rs/vertebra-py/src/telemetry.rs` — Native RateLimiter pyclass implementation and unit tests.
[^vertebra-pyi]: `src/py/vertebra/_vertebra.pyi` — Public stub declarations for vertebra._vertebra.RateLimiter.
