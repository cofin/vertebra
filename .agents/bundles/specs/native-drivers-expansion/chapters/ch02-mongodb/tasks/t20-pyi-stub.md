---
type: Task
id: "ch02-mongodb:t20"
chapter_id: ch02-mongodb
title: "Author fail-loud vertebra/_mongodb.pyi stub"
description: "Create src/py/vertebra/_mongodb.pyi matching every _mongodb export, build the debug extension, and verify with mypy.stubtest."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch02-mongodb:t19"
read_set:
  - "src/py/vertebra/_redis.pyi:1-100"
  - "src/py/vertebra/_mssql.pyi:1-12"
files:
  - src/py/vertebra/_mongodb.pyi
tests: []
estimated_loc: 290
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-06T03:45:00Z"
sources:
  - id: redis-stub
    resource: src/py/vertebra/_redis.pyi
    title: "PEP 561 fail-loud native stub template"
  - id: mssql-stub
    resource: src/py/vertebra/_mssql.pyi
    title: "ArrowCursor import from vertebra._vertebra"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "REQ-05 stubtest parity and REQ-22 BSON surface"
tags:
  - python
  - typing
  - stubs
  - mongodb
---

# t20 — Author fail-loud `vertebra/_mongodb.pyi` stub

## Objective & Scope Boundary

Create `src/py/vertebra/_mongodb.pyi` covering every name in the `t19` `__all__`, build the debug extension, and pass `mypy.stubtest` [^redis-stub] [^root-spec]. Python runtime tests live in `t21`.

## Bounded Read Manifest

- `src/py/vertebra/_redis.pyi:1-100` — `@final`, `__all__`, and `Awaitable[...]` conventions.
- `src/py/vertebra/_mssql.pyi:1-12` — `from vertebra._vertebra import ArrowCursor` (line `6`) [^mssql-stub].

## Contracts & Edge Cases

- Import `ArrowCursor` with `from vertebra._vertebra import ArrowCursor`.
- Module constants: `__version__: str`, `FREE_THREADED: bool`, `GIL_USED: bool`, `AWS_AUTH_COMPILED: bool`.
- `__all__` matches the `t19` list exactly and stays sorted (`RUF022`).
- Declare `encode_bson`, `decode_bson`, `bson_size`, and `bson_type_name` with PEP 604 unions and built-in generics.
- Mark all eighteen classes `@final`.
- Use `@overload` with `raw: Literal[True]` and `raw: Literal[False] = ...` on `run_cursor_command`, `aggregate`, and `find` so checkers narrow cursor types; omit docstrings on `@overload` stubs (`D418`).
- Async methods return `Awaitable[...]`; async cursors declare `__aiter__` and `__anext__`.
- Parameter names and defaults match the Rust signatures from `t14`–`t18`.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| Stub parity | `mypy.stubtest vertebra._mongodb` | Exit `0`, no allowlist |
| Static checks | `ruff check` and `mypy` on the stub | Exit `0` |

## Verification

```bash
uv run --no-sync maturin develop --uv -m src/rs/vertebra-mongodb/Cargo.toml
uv run --no-sync python -m mypy.stubtest vertebra._mongodb
uv run --no-sync ruff check src/py/vertebra/_mongodb.pyi
uv run --no-sync mypy src/py/vertebra/_mongodb.pyi
```

## Acceptance Criteria

- [ ] `mypy.stubtest vertebra._mongodb` passes with no allowlist.
- [ ] `ArrowCursor` comes from `vertebra._vertebra`.
- [ ] `ruff check` and `mypy` pass.

[^redis-stub]: `src/py/vertebra/_redis.pyi` — PEP 561 fail-loud stub template.
[^mssql-stub]: `src/py/vertebra/_mssql.pyi` — `ArrowCursor` import precedent.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-05 and REQ-22 requirements.
