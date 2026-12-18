---
type: Task
id: "ch10:t14"
chapter_id: ch10-framework-server-security-storage
title: "Accept custom path parameter converter tags in Rust router (#523)"
description: "Allow validated custom converter type names in vertebra-core/src/router.rs normalize_typed_path and parse_mount_prefix, and update PyO3 router tests in vertebra-py/src/router.rs."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-core/src/router.rs:156-242"
  - "src/rs/vertebra-core/src/router.rs:595-615"
  - "src/rs/vertebra-core/src/router.rs:1217-1245"
  - "src/rs/vertebra-py/src/router.rs:135-155"
  - "src/rs/vertebra-py/src/router.rs:265-290"
files:
  - src/rs/vertebra-core/src/router.rs
  - src/rs/vertebra-py/src/router.rs
tests:
  - src/rs/vertebra-core/src/router.rs
  - src/rs/vertebra-py/src/router.rs
estimated_loc: 95
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ca739c62e
sources:
  - id: core-router
    resource: "repo:src/rs/vertebra-core/src/router.rs::normalize_typed_path"
    title: "Rust matchit router typed path segment normalization"
  - id: pyo3-router
    resource: "repo:src/rs/vertebra-py/src/router.rs::PyRouter"
    title: "PyO3 Router wrapper"
tags:
  - routing
  - rust
  - pyo3
  - issue-523
completed_at: 2026-12-17T00:56:36Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve the Rust native router portion of GitHub issue `#523` so `vertebra-core::router::normalize_typed_path` and `PyRouter` accept custom converter names (such as `{slug:slug}`, `{item:ulid}`, `{code:alnum}`) instead of rejecting non-builtin converter tags with `InvalidParamType`[^core-router][^pyo3-router].

Scope boundaries:
- Do not modify Python `Router`, `Vertebra`, `compiled.py`, or `openapi.py` (owned by `ch10:t15`).

## Bounded Read Manifest

- `src/rs/vertebra-core/src/router.rs:156-242`, `595-615`, `1217-1245` — `normalize_typed_path`, `is_supported_type`, `parse_mount_prefix`, and unit tests[^core-router]
- `src/rs/vertebra-py/src/router.rs:135-155`, `265-290` — `PyRouter::add_route` and unit tests[^pyo3-router]

## Contracts & Edge Cases

- **Valid custom converter identifier syntax (`src/rs/vertebra-core/src/router.rs`)**:
  - Update `normalize_typed_segment` (`src/rs/vertebra-core/src/router.rs:206-217`) so `{name:custom_type}` accepts built-in types AND valid custom converter identifiers (`!param_type.is_empty()` and every byte is ASCII alphanumeric, `'_'`, or `'-'`, matching identifier conventions), normalizing them to `"{name}"` for matchit while reserving `"path"` as `"{*name}"`.
  - Reject malformed converter tags (empty after `:`, whitespace, slashes, nested braces, or punctuation such as `{id:}` or `{id:bad type}`) with `PathSyntaxError::InvalidParamType` / `InvalidParam`.
  - Update existing tests in `src/rs/vertebra-core/src/router.rs:1231` and `src/rs/vertebra-py/src/router.rs:278` (replacing `:bogus` invalid-syntax check with `:bad type` or `:`, and asserting valid custom tags such as `{id:ulid}` normalize to `/{id}` and match routes cleanly).

## Test Matrix

- **`src/rs/vertebra-core/src/router.rs`**:
  - Verify `normalize_typed_path("/items/{slug:slug}") == Ok("/items/{slug}")` and invalid syntax (`"/bad/{id:}"`, `"/bad/{id:bad type}"`) returns `Err(PathSyntaxError::InvalidParamType { .. })`.
- **`src/rs/vertebra-py/src/router.rs`**:
  - Verify `PyRouter.add_route("GET", "/items/{id:ulid}", 10)` registers and resolves `/items/01ARZ3NDEKTSV4RRFFQ69G5FAV` with `params == [("id", "01ARZ3NDEKTSV4RRFFQ69G5FAV")]`.

## Verification

- `(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-core -p vertebra-py --all-targets -- -D warnings)`
- `make dev-ext EXT=core`
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-py`

## Acceptance Criteria

- Rust `Router` and `PyRouter` accept well-formed custom converter tags while still rejecting malformed path parameter syntax.
- `make dev-ext EXT=core`, `cargo clippy`, and Rust unit tests pass.

## Notes & Discoveries

- `cargo fmt --all -- --check` failed solely on unrelated pre-existing formatting in `src/rs/vertebra-storage/src/signing.rs:697` (owned by parallel task `ch10:t18`); `rustfmt --edition 2024 --check src/rs/vertebra-core/src/router.rs src/rs/vertebra-py/src/router.rs` passed.
- Full `make lint` was not run to avoid auto-formatting unrelated files touched by parallel workers; `cargo clippy -p vertebra-core -p vertebra-py --all-targets -- -D warnings`, `make dev-ext EXT=core`, `mypy.stubtest vertebra._vertebra`, and `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-py` all passed.
- Python `test_route_matcher.py::test_router_rejects_invalid_route_and_mount_syntax` still tests `/items/{id:bogus}` and belongs to `ch10:t15`.
