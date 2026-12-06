---
type: Task
id: "ch04-sybase:t32"
chapter_id: ch04-sybase
title: "Author the fail-loud vertebra/_sybase.pyi stub"
description: "Create the PEP 561 stub for vertebra._sybase matching every PyO3 class, method, default, and keyword boundary, verified with mypy.stubtest."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch04-sybase:t31"
read_set:
  - "src/py/vertebra/_mssql.pyi:1-125"
  - "src/py/vertebra/_mssql.pyi:205-267"
  - "src/rs/vertebra-sybase/src/py_sync.rs::SyncSybaseClient"
files:
  - src/py/vertebra/_sybase.pyi
tests: []
estimated_loc: 220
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
  - id: mssql-pyi
    resource: src/py/vertebra/_mssql.pyi
    title: "Reference fail-loud PEP 561 extension stub"
tags:
  - sybase
  - typing
  - stubs
---

# Author the fail-loud vertebra/_sybase.pyi stub

## Objective & Scope Boundary

Declare the exact runtime surface so `mypy.stubtest` reports zero mismatches. [^mssql-pyi]

## Bounded Read Manifest

- `src/py/vertebra/_mssql.pyi:1-125`
- `src/py/vertebra/_mssql.pyi:205-267`
- `src/rs/vertebra-sybase/src/py_sync.rs::SyncSybaseClient`

## Contracts & Edge Cases

- Module docstring, PEP 585/604 types, no inline `#` comments, R5 module layout with `__all__` sorted per `RUF022`.
- `__all__`: `AsyncSybaseClient`, `AsyncSybaseCursor`, `FREE_THREADED`, `GIL_USED`, `SyncSybaseClient`, `SyncSybaseCursor`, `__version__`, `broker_engine_capsule`, `rewrite_sybase_placeholders`.
- All four classes are `@final` (`SyncSybaseClient`, `AsyncSybaseClient`, `SyncSybaseCursor`, `AsyncSybaseCursor`, matching the unprefixed Rust struct names); parameter names, `*` boundaries, and defaults match the `#[pyo3(signature = ...)]` attributes (omitting unused `pool_size`/`max_overflow` kwargs on the single-session clients).
- Async methods return `Awaitable[...]`; cursors declare context manager and iterator protocols.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Ruff | `_sybase.pyi` | Exits `0` |
| Stubtest | `mypy.stubtest vertebra._sybase` | Zero errors |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/_sybase.pyi
uv run --no-sync maturin develop --uv -m src/rs/vertebra-sybase/Cargo.toml
uv run --no-sync python -m mypy.stubtest vertebra._sybase
```

## Acceptance Criteria

- [ ] The stub mirrors every runtime symbol and signature.
- [ ] `mypy.stubtest vertebra._sybase` passes.

[^mssql-pyi]: `src/py/vertebra/_mssql.pyi` — Reference fail-loud PEP 561 extension stub.
