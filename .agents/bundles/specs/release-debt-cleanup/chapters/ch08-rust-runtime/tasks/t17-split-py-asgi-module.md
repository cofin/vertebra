---
type: Task
id: "ch08-rust-runtime:t17"
chapter_id: ch08-rust-runtime
title: "Split vertebra-py asgi.rs into a module directory"
description: "Pure move of vertebra-py asgi.rs (3,430 lines) into asgi/mod.rs, scope.rs, awaitables.rs, protocol.rs, finalize.rs, stepped.rs, and batch.rs with unchanged pyclass names."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch08-rust-runtime:t11"
read_set:
  - src/rs/vertebra-py/src/asgi.rs
  - src/rs/vertebra-py/src/lib.rs
files:
  - src/rs/vertebra-py/src/asgi.rs
  - src/rs/vertebra-py/src/asgi/mod.rs
  - src/rs/vertebra-py/src/asgi/scope.rs
  - src/rs/vertebra-py/src/asgi/awaitables.rs
  - src/rs/vertebra-py/src/asgi/protocol.rs
  - src/rs/vertebra-py/src/asgi/finalize.rs
  - src/rs/vertebra-py/src/asgi/stepped.rs
  - src/rs/vertebra-py/src/asgi/batch.rs
tests:
  - src/py/tests/unit/server/test_asgi.py
  - src/py/tests/unit/server/test_asgi_scope_and_extensions.py
estimated_loc: 3450
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
last_verified_at: "2026-12-06T09:25:00Z"
last_verified_commit: c03cd7c3
verification_evidence: "vertebra-py/src/asgi.rs split into 7 submodules <1300 prod LOC, clippy -D warnings + _vertebra stubtest pass"
updated_at: "2026-12-06T09:25:00Z"
commit: c03cd7c3
sources:
  - id: scout-rust-runtime
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md
    title: "Scout audit: Rust Runtime Crates (file organization)"
tags:
  - rust
  - file-split
  - pyo3
  - asgi
---

# Split vertebra-py asgi.rs into a module directory

## Objective & Scope Boundary

Move `vertebra-py/src/asgi.rs` into an `asgi/` directory along the scout seams [^scout-rust-runtime]. Pure move after the `t11` renames. Decomposing the 348-line `send` method is a chapter non-goal.

## Bounded Read Manifest

- Sections: scope building; awaitable wrappers; the ASGI protocol object with `send`; response finalization (including `SpecialOutcome` after `t11`); stepped coroutine driver; batch loop and `NativeBatchLoopCallback`.
- `lib.rs` registrations that call into `asgi::`.

## Contracts & Edge Cases

- `asgi/mod.rs` declares the submodules and re-exports items used by `lib.rs`, `rsgi`, `wsgi`, and `transport.rs`.
- `#[pyclass(name = ..)]` strings stay byte-identical, including `_NativeBatchLoopCallback` (renamed only by `t22`).
- `is_instance_of` and `hasattr` checks on ASGI app objects stay (keep list).
- Run `make dev-ext EXT=core` and the `_vertebra` stubtest before Python tests.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Build | `cargo check -p vertebra-py --all-targets` | Exit `0`. |
| Stub | `mypy.stubtest vertebra._vertebra` | Pass. |
| ASGI | `pytest test_asgi.py test_asgi_scope_and_extensions.py` | Pass. |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-py --all-targets --quiet
make dev-ext EXT=core && uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync pytest src/py/tests/unit/server/test_asgi.py src/py/tests/unit/server/test_asgi_scope_and_extensions.py -q --tb=short
```

## Acceptance Criteria

- `asgi.rs` no longer exists; each new file is under 1,300 production lines.
- `_vertebra.pyi` is unchanged and stubtest passes.

[^scout-rust-runtime]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md` — Scout audit: Rust Runtime Crates (file organization).
