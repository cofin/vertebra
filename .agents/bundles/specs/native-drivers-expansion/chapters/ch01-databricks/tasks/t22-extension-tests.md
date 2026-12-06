---
type: Task
id: "ch01-databricks:t22"
chapter_id: ch01-databricks
title: "Add compiled extension tests"
description: "Exercise the built vertebra._databricks extension against a Python loopback REST server under unit/db/adapters/databricks/test_extension.py."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t21"
read_set:
  - "src/py/vertebra/_databricks.pyi:1-200"
  - "src/py/tests/unit/db/test_optional_driver_wheels.py:212-236"
files: []
tests:
  - src/py/tests/unit/db/adapters/databricks/test_extension.py
estimated_loc: 280
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: adr-004
    resource: .agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md
    title: "ShmCapsule ArrowCursor handoff"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Cursor and lease rules"
  - id: cleanup-tests
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
    title: "Mirrored unit/db/adapters/<engine>/ test layout"
tags:
  - databricks
  - testing
  - python
---

# Add compiled extension tests

## Objective & Scope Boundary

Add `src/py/tests/unit/db/adapters/databricks/test_extension.py` [^cleanup-tests], which drives the compiled extension through a stdlib `http.server` loopback that speaks REST v2.0 (`REQ-02`, `REQ-03`, `REQ-14`) [^adr-004] [^adr-006].

The module calls `pytest.importorskip("vertebra._databricks")`. Do not create `__init__.py` here (`t23` owns `src/py/tests/unit/db/adapters/databricks/__init__.py`) and make no production edits.

## Bounded Read Manifest

- `src/py/vertebra/_databricks.pyi:1-200` — Public surface under test.
- `src/py/tests/unit/db/test_optional_driver_wheels.py:212-236` — Runtime module surface test style.

## Contracts & Edge Cases

- The loopback fixture serves `POST /api/2.0/sql/statements`, `GET .../{id}`, and one presigned storage path, and records request headers.
- `ExternalLinks` responses serve an uncompressed Arrow IPC stream with no `result_compression` in the manifest.
- Async tests use `@pytest.mark.anyio`.
- Follow R5 Python rules: Google-style docstrings, PEP 585/604 types, no inline `#` comments, no function-scoped imports (`PLC0415`), and no broad `except Exception` (`BLE001`).

## Test Matrix

| Case | Expected Result |
| --- | --- |
| Module surface and `immutable_type` | `GIL_USED is False`; every `__all__` name exists; setting an attribute on `SyncDatabricksClient`, `AsyncDatabricksClient`, `SyncDatabricksCursor`, or `AsyncDatabricksCursor` raises `TypeError` |
| Neither token, both tokens | `InterfaceError` |
| Non-callable `token_provider` | `TypeError` |
| Cluster path with `protocol="rest"` | `InterfaceError` |
| Sync `query`, `fetch_rows`, `fetch_dicts`, `fetch_value`, `execute_dml` | Expected Python values |
| Async counterparts | Same values via `await` |
| `query_arrow` non-empty and zero-row | `ArrowCursor` rows and kept schema; region released on drop [^adr-004] |
| Sync and async `cursor()` | `execute`, `fetchall`, `description` 7-tuples with `None` precision and scale [^adr-006] |
| `attach_lease` | Release callable runs once on `close()` and once on garbage collection without `close()` |
| `401` from loopback | `token_provider(True)` called once; works from a `ThreadPoolExecutor` without deadlock |
| `FAILED` with `sql_state = "42P01"` | `ProgrammingError` from `vertebra._vertebra`; message has no bearer token |
| Presigned download | Storage request has no `Authorization` header |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/adapters/databricks/test_extension.py -q --tb=short
uv run --no-sync ruff check src/py/tests/unit/db/adapters/databricks/test_extension.py
```

## Acceptance Criteria

- Every matrix row passes against the debug build.
- `ruff check` exits `0`.

[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — `ShmCapsule` rules.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Cursor and lease rules.
[^cleanup-tests]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Mirrored `unit/db/adapters/<engine>/` test layout.
