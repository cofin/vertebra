---
type: Task
id: "ch03-db2:t14"
chapter_id: ch03-db2
title: "Author fail-loud vertebra._db2.pyi type stub"
description: "Write the complete PEP 561 .pyi stub matching every runtime export of vertebra._db2 for mypy.stubtest and pyright."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch03-db2:t13"
read_set:
  - "src/py/vertebra/_mssql.pyi:1-150"
  - "src/py/vertebra/_oracle.pyi:1-80"
files:
  - src/py/vertebra/_db2.pyi
tests: []
estimated_loc: 215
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
  - id: mssql-stub
    resource: src/py/vertebra/_mssql.pyi
    title: "Reference fail-loud extension stub style"
  - id: oracle-stub
    resource: src/py/vertebra/_oracle.pyi
    title: "Reference pool and single-call stub signatures"
tags:
  - db2
  - typing
  - stubs
---

# Author fail-loud `vertebra._db2.pyi` type stub

## Objective & Scope Boundary

Create `src/py/vertebra/_db2.pyi` declaring exact PEP 585/604 signatures for every constant, function, `@final` class, property, and method exported by `vertebra._db2` [^mssql-stub] [^oracle-stub]. Include zero inline `#` comments, zero extra unimplemented names, and exact `__all__` parity so `mypy.stubtest vertebra._db2` passes with zero allowlist entries.

## Bounded Read Manifest

- `src/py/vertebra/_mssql.pyi:1-150`
- `src/py/vertebra/_oracle.pyi:1-80`

## Contracts & Edge Cases

- Module exports (`__all__`):
  - `"FREE_THREADED"`, `"GIL_USED"`, `"__version__"`
  - `"AsyncDb2Client"`, `"AsyncDb2Cursor"`, `"AsyncDb2LobReader"`, `"AsyncDb2Pool"`
  - `"SyncDb2Client"`, `"SyncDb2Cursor"`, `"SyncDb2LobReader"`, `"SyncDb2Pool"`
  - `"broker_engine_capsule"`
- Annotate every extension class with `@final` to match PyO3's non-subclassable `#[pyclass]` behavior.
- Import `ArrowCursor` from `vertebra._vertebra` (never redefine it locally).
- Match exact default values, keyword-only markers (`*`), and parameter names across `__new__`, `cursor`, `fetch_rows`, `fetch_dicts`, `fetch_value`, `execute_dml`, `execute`, `execute_many`, `begin`, `commit`, `rollback`, `savepoint`, `rollback_to_savepoint`, `release_savepoint`, `select_to_arrow`, `stream_arrow_batches`, `stream_lob`, `attach_lease`, `release_lease`, `lease_stats`, and `statement_cache_stats`.
- Use `Awaitable[...]` return annotations on all `AsyncDb2*` methods returning `TaskAwaitable`.
- Cursor `description` returns `tuple[tuple[str, str | None, int | None, None, int | None, int | None, bool], ...] | None`.
- Use `TracebackType | None` (from `types`) or `Any` matching PyO3 `__exit__` / `__aexit__` signatures accepted by `stubtest`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Ruff format and lint | `src/py/vertebra/_db2.pyi` | Exits `0` with zero style or import violations. |
| Mypy & Pyright | `src/py/vertebra/_db2.pyi` | Zero type errors in strict mode. |
| Fail-loud stubtest | `mypy.stubtest vertebra._db2` (after `t22` build) | Exits `0` with zero missing or mismatched signatures. |

## Verification

Run lint and stub checks (run `mypy.stubtest` once `make dev-ext EXT=db2` runs after `t22`):

```bash
uv run --no-sync ruff check src/py/vertebra/_db2.pyi
PYTHONPATH="src/py:." uv run --no-sync python -m mypy.stubtest vertebra._db2
```

## Acceptance Criteria

- `src/py/vertebra/_db2.pyi` passes `ruff check`, `mypy`, `pyright`, and `mypy.stubtest vertebra._db2` without allowlist entries.
- Every class matches `#[pymodule] _db2` parameter names, defaults, and return types verbatim.

[^mssql-stub]: `src/py/vertebra/_mssql.pyi` — Reference PEP 561 stub layout.
[^oracle-stub]: `src/py/vertebra/_oracle.pyi` — Reference pool and single-call typing conventions.
