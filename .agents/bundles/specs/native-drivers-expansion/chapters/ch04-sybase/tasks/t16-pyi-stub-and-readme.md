---
type: Task
id: "ch04-sybase:t16"
chapter_id: ch04-sybase
title: "Author fail-loud vertebra/_sybase.pyi stub and crate README.md"
description: "Create the PEP 561 type stub for vertebra._sybase matching every Rust PyO3 symbol plus the PyPI README for vertebra-sybase."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch04-sybase:t15"
read_set:
  - "src/py/vertebra/_mssql.pyi:1-125"
  - "src/py/vertebra/_mssql.pyi:205-267"
  - "src/rs/vertebra-mssql/README.md:1-50"
  - "src/rs/vertebra-sybase/src/lib.rs:1-120"
files:
  - src/py/vertebra/_sybase.pyi
  - src/rs/vertebra-sybase/README.md
tests: []
estimated_loc: 190
plan_revision: 2
plan_commit: 1e737c47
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
updated_at: "2026-12-05T19:45:00Z"
commit: null
sources:
  - id: mssql-pyi
    resource: src/py/vertebra/_mssql.pyi
    title: "Reference fail-loud PEP 561 extension stub"
  - id: mssql-readme
    resource: src/rs/vertebra-mssql/README.md
    title: "Reference companion package README"
  - id: check-metadata
    resource: tools/scripts/check_package_metadata.py
    title: "Package README and URL metadata checker"
tags:
  - sybase
  - typing
  - stubs
  - docs
---

# Author fail-loud `vertebra/_sybase.pyi` stub and crate `README.md`

## Objective & Scope Boundary

Create `src/py/vertebra/_sybase.pyi` declaring exact `mypy.stubtest`-verified signatures for every export in `vertebra._sybase`, and create `src/rs/vertebra-sybase/README.md` satisfying `check_package_metadata.py`.

## Bounded Read Manifest

- `src/py/vertebra/_mssql.pyi:1-125`
- `src/py/vertebra/_mssql.pyi:205-267`
- `src/rs/vertebra-mssql/README.md:1-50`
- `src/rs/vertebra-sybase/src/lib.rs:1-120`

## Contracts & Edge Cases

- `src/py/vertebra/_sybase.pyi`:
  - Module docstring, PEP 585/604 types, zero inline `#` comments.
  - `__all__` matches `lib.rs` exports exactly: `FREE_THREADED`, `GIL_USED`, `AsyncSybaseClient`, `AsyncSybaseCursor`, `SyncSybaseClient`, `SyncSybaseCursor`, `__version__`, `broker_engine_capsule`, `rewrite_sybase_placeholders`.
  - Annotate all four classes with `@final`.
  - Match exact parameter names, positional/keyword-only boundaries (`*`), and default values against `#[pyo3(signature = ...)]` in `lib.rs` and `cursor.rs` so `mypy.stubtest` reports zero mismatches.
  - Declare `fetch_rows`, `fetch_dicts`, `fetch_value`, `execute_dml`, `use_database`, `select_to_arrow`, `stream_arrow_batches`, `attach_lease`, `release_lease`, `cursor`, `cancel`, `execute`, `execute_many`, `begin`, `commit`, `rollback`, `savepoint`, `rollback_to_savepoint`, `lease_stats`, `statement_cache_stats`.
  - Async methods return `Awaitable[...]`.
  - Cursor methods include context manager (`__enter__`/`__exit__`, `__aenter__`/`__aexit__`) and iterator (`__iter__`/`__next__`, `__aiter__`/`__anext__`) protocols matching `cursor.rs`.
- `src/rs/vertebra-sybase/README.md`:
  - Plain, concise package description matching `vertebra-mssql/README.md`: install command `pip install "vertebra-core[sybase]"`, clean-room pure-Rust TDS `5.0`, free-threaded support, Arrow IPC output, MIT license. No exclamation marks or retired words.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Ruff check on stub | `src/py/vertebra/_sybase.pyi` | Exits `0` with zero style/import errors |
| Metadata parity | `check_package_metadata.py` | Accepts `src/rs/vertebra-sybase/pyproject.toml` and `README.md` |
| Stub completeness | Compare `__all__` to `lib.rs` | Exact symbol match (`mypy.stubtest` runs in `t27`) |

## Verification

Run Ruff on the stub and run the package metadata checker.

```bash
uv run --no-sync ruff check src/py/vertebra/_sybase.pyi
uv run --no-sync python tools/scripts/check_package_metadata.py
```

## Acceptance Criteria

- [ ] `src/py/vertebra/_sybase.pyi` mirrors every class, property, method, default, and keyword boundary in `lib.rs` and `cursor.rs`.
- [ ] `src/rs/vertebra-sybase/README.md` is non-empty and passes `tools/scripts/check_package_metadata.py`.
- [ ] Zero inline `#` comments or legacy `typing` aliases appear in the stub.
