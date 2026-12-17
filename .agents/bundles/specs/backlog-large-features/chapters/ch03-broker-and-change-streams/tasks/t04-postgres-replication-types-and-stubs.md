---
type: Task
id: "ch03:t04"
chapter_id: ch03-broker-and-change-streams
title: "Add stream_* record kinds to PostgresReplicationRecord and update _postgres.pyi (#400)"
description: "Extend PostgresReplicationRecord.kind Literal and _REPLICATION_RECORD_KINDS in types.py and update AsyncPostgresClient.open_replication and AsyncPostgresReplication stubs in _postgres.pyi."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch03:t03"
read_set:
  - "src/py/vertebra/db/adapters/postgres/types.py:566-590"
  - "src/py/vertebra/db/adapters/postgres/types.py:660-710"
  - "src/py/vertebra/_postgres.pyi:640-650"
  - "src/py/vertebra/_postgres.pyi:1347-1380"
  - "src/py/tests/unit/db/adapters/postgres/test_types.py:250-353"
files:
  - src/py/vertebra/db/adapters/postgres/types.py
  - src/py/vertebra/_postgres.pyi
tests:
  - src/py/tests/unit/db/adapters/postgres/test_types.py
estimated_loc: 75
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: deeff846a
sources:
  - id: pg-types
    resource: "repo:src/py/vertebra/db/adapters/postgres/types.py::PostgresReplicationRecord"
    title: "PostgresReplicationRecord msgspec model"
  - id: pg-pyi
    resource: "repo:src/py/vertebra/_postgres.pyi::AsyncPostgresReplication"
    title: "PostgreSQL native extension stub declarations"
tags:
  - postgres
  - pgoutput
  - stubs
  - issue-400
completed_at: 2026-12-17T19:34:31Z
blocked_reason: null
---

# Task ch03:t04 — Add stream_* record kinds to PostgresReplicationRecord and update _postgres.pyi (#400)

## Objective & Scope Boundary

Extend `PostgresReplicationRecord` [^pg-types] and `src/py/vertebra/_postgres.pyi` [^pg-pyi] to represent `pgoutput` v2 streaming events (`stream_start`, `stream_stop`, `stream_commit`, `stream_abort`) and `open_replication(..., proto_version=..., streaming=...)` for GitHub issue `#400`.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/postgres/types.py:566-590` (`PostgresReplicationRecord`)
- `src/py/vertebra/db/adapters/postgres/types.py:660-710` (`_REPLICATION_RECORD_KINDS`)
- `src/py/vertebra/_postgres.pyi:640-650` (`AsyncPostgresClient.open_replication` stub)
- `src/py/vertebra/_postgres.pyi:1347-1380` (`AsyncPostgresReplication` stub)
- `src/py/tests/unit/db/adapters/postgres/test_types.py:250-353`

## Contracts & Edge Cases

1. **`src/py/vertebra/db/adapters/postgres/types.py`**:
   - Update `PostgresReplicationRecord.kind` annotation to `Literal["control", "begin", "insert", "update", "delete", "truncate", "message", "commit", "stream_start", "stream_stop", "stream_commit", "stream_abort"]`.
   - Add `"stream_start"`, `"stream_stop"`, `"stream_commit"`, and `"stream_abort"` to `_REPLICATION_RECORD_KINDS`.
   - Preserve existing `commit_end_lsn` (`0` to `u64::MAX`, or `None`) and `generation` (`>= 0`) validation.
2. **`src/py/vertebra/_postgres.pyi`**:
   - Update `AsyncPostgresClient.open_replication` signature to include `proto_version: Literal[1, 2] = 1, streaming: bool = False` (or `int = 1`) matching Rust PyO3 `#[pyo3(signature = ...)]` for `mypy.stubtest`.
   - Update `AsyncPostgresReplication.next` docstring to list the `stream_*` kinds.
   - Omit `from __future__ import annotations` and inline `#` comments in Python files.

## Test Matrix

- `src/py/tests/unit/db/adapters/postgres/test_types.py`: Add `@pytest.mark.parametrize` test validating `PostgresReplicationRecord` construction for `"stream_start"`, `"stream_stop"`, `"stream_commit"` (with `commit_end_lsn`), and `"stream_abort"`, plus rejection of unknown kinds.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/postgres/types.py src/py/vertebra/_postgres.pyi src/py/tests/unit/db/adapters/postgres/test_types.py && uv run --no-sync mypy src/py/vertebra/db/adapters/postgres/types.py src/py/vertebra/_postgres.pyi src/py/tests/unit/db/adapters/postgres/test_types.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/postgres/test_types.py -q --tb=short
```

## Acceptance Criteria

- `PostgresReplicationRecord` accepts all 4 `stream_*` kinds and `stubtest` signature parity for `AsyncPostgresClient.open_replication` holds.
- Ruff, Mypy, and `test_types.py` pass with zero errors.
