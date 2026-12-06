---
type: Task
id: "ch04-sybase:t31"
chapter_id: ch04-sybase
title: "Assemble the vertebra._sybase module (gil_used = false)"
description: "Complete lib.rs with the free-threaded pymodule, module globals, broker_engine_capsule, and rewrite_sybase_placeholders, and run the full crate unit suite."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t30"
read_set:
  - "src/rs/vertebra-mssql/src/lib.rs:1220-1241"
files:
  - src/rs/vertebra-sybase/src/lib.rs
tests:
  - src/rs/vertebra-sybase/src/lib.rs
estimated_loc: 120
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: mssql-lib
    resource: src/rs/vertebra-mssql/src/lib.rs
    title: "Reference PyO3 clients, completion queue helper, and pymodule"
tags:
  - sybase
  - rust
  - pyo3
  - free-threaded
---

# Assemble the vertebra._sybase module (gil_used = false)

## Objective & Scope Boundary

Register every class and function in `#[pymodule(gil_used = false)] pub fn _sybase` and run all inline unit tests. [^mssql-lib]

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/lib.rs:1220-1241`

## Contracts & Edge Cases

- Module globals: `__version__`, `FREE_THREADED` (re-exported from `vertebra_db::py_broker`), `GIL_USED = False`.
- Functions: `broker_engine_capsule()` wrapping `SybaseBrokerBackend::new_capsule_backend()` and `rewrite_sybase_placeholders(sql) -> tuple[str, int]`.
- Classes: `SyncSybaseClient`, `AsyncSybaseClient`, `SyncSybaseCursor`, `AsyncSybaseCursor`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| GIL flag | Module `GIL_USED` | `False` |
| Exports | Module attributes | Four classes and two functions present |
| Rewrite function | `rewrite_sybase_placeholders("SELECT :a")` | `("SELECT ?", 1)` |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib --quiet
uv run --no-sync maturin develop --uv -m src/rs/vertebra-sybase/Cargo.toml
uv run --no-sync python -c "import vertebra._sybase as s; assert s.GIL_USED is False and s.rewrite_sybase_placeholders('SELECT :a') == ('SELECT ?', 1)"
```

## Acceptance Criteria

- [ ] `vertebra._sybase` imports with `GIL_USED is False`.
- [ ] `cargo test -p vertebra-sybase --lib` passes.

[^mssql-lib]: `src/rs/vertebra-mssql/src/lib.rs` — Reference PyO3 clients, completion queue helper, and pymodule.
