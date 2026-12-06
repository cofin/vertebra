---
type: Task
id: "ch03-db2:t21"
chapter_id: ch03-db2
title: "Author fail-loud vertebra._db2.pyi type stub"
description: "Write the PEP 561 stub matching every runtime export of vertebra._db2 for mypy.stubtest and pyright."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch03-db2:t19"
read_set:
  - "src/py/vertebra/_mssql.pyi:1-150"
  - "src/py/vertebra/_oracle.pyi:1-80"
files:
  - src/py/vertebra/_db2.pyi
tests: []
estimated_loc: 230
plan_revision: 4
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-06T03:45:00Z"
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

Create `src/py/vertebra/_db2.pyi` with PEP 585/604 signatures for every export of `vertebra._db2` [^mssql-stub] [^oracle-stub]. No inline `#` comments, no extra names, no stubtest allowlist entries.

## Bounded Read Manifest

- `src/py/vertebra/_mssql.pyi:1-150`
- `src/py/vertebra/_oracle.pyi:1-80`

## Contracts & Edge Cases

- `__all__` (sorted per `RUF022`): `FREE_THREADED`, `GIL_USED`, `__version__`, `AsyncDb2ArrowStream`, `AsyncDb2Client`, `AsyncDb2Cursor`, `AsyncDb2LobReader`, `AsyncDb2Pool`, `SyncDb2ArrowStream`, `SyncDb2Client`, `SyncDb2Cursor`, `SyncDb2LobReader`, `SyncDb2Pool`, `broker_engine_capsule`.
- Every class is `@final`; `ArrowCursor` comes from `vertebra._vertebra`.
- Constructor kwargs match `build_config_from_kwargs` (`t15`), including `krb_token: bytes | bytearray | None` and `token_provider: Callable[[], bytes] | None`.
- `cancel_supported: bool` property on clients; `cancel() -> None` on both clients.
- `SyncDb2Client.stream_arrow_batches(...) -> SyncDb2ArrowStream` (`Iterator[ArrowCursor]`) and `AsyncDb2Client.stream_arrow_batches(...) -> Awaitable[AsyncDb2ArrowStream]` (`AsyncIterator[ArrowCursor]`), matching pool signatures.
- Async methods return `Awaitable[...]`.
- Cursor `description` returns `tuple[tuple[str, str | None, int | None, None, int | None, int | None, bool], ...] | None`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Lint | `ruff check` | Exits `0`. |
| Stubtest | `mypy.stubtest vertebra._db2` | Exits `0` with no mismatches. |

## Verification

Run after `t19` and `make dev-ext EXT=db2`:

```bash
make dev-ext EXT=db2
uv run --no-sync ruff check src/py/vertebra/_db2.pyi
uv run --no-sync python -m mypy.stubtest vertebra._db2
```

## Acceptance Criteria

- `mypy.stubtest vertebra._db2` passes with no allowlist.
- Names, defaults, and return types match the runtime module.

[^mssql-stub]: `src/py/vertebra/_mssql.pyi` — Reference fail-loud extension stub style.
[^oracle-stub]: `src/py/vertebra/_oracle.pyi` — Reference pool and single-call stub signatures.
