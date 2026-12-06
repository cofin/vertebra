---
type: Task
id: "ch02-mongodb:t26"
chapter_id: ch02-mongodb
title: "Implement SyncMongoDBDriver find, aggregate, and Arrow methods"
description: "Add find, aggregate, find_arrow, and aggregate_arrow with raw-cursor overloads to SyncMongoDBDriver, plus unit tests."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t25"
read_set:
  - "src/py/vertebra/db/adapters/mongodb/_base.py::_MongoDBDriverBase"
  - "src/py/vertebra/db/adapters/mongodb/_sync.py::SyncMongoDBDriver"
files:
  - src/py/vertebra/db/adapters/mongodb/_sync.py
tests:
  - src/py/tests/unit/db/adapters/mongodb/test_driver.py
estimated_loc: 230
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
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "REQ-21 and REQ-22 query and Arrow API"
tags:
  - python
  - mongodb
  - driver
  - arrow
---

# t26 — Implement `SyncMongoDBDriver` find, aggregate, and Arrow methods

## Objective & Scope Boundary

Add the query methods to `SyncMongoDBDriver` in `_sync.py` from `t25`, with `mode`-parametrized query tests appended to `src/py/tests/unit/db/adapters/mongodb/test_driver.py` [^root-spec].

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/mongodb/_base.py::_MongoDBDriverBase` — Shared non-I/O base class from `t25`.
- `src/py/vertebra/db/adapters/mongodb/_sync.py::SyncMongoDBDriver` — Driver class from `t25`.

## Contracts & Edge Cases

Signatures (keyword-only after the positional arguments shown):

- `find(collection, filter=None, *, database=None, projection=None, sort=None, limit=None, skip=None, max_time_ms=None, batch_size=None, raw=False)` with `@overload` on `raw: Literal[False]` -> `SyncMongoDBCursor` and `raw: Literal[True]` -> `SyncMongoDBRawCursor`.
- `aggregate(collection, pipeline, *, database=None, max_time_ms=None, allow_disk_use=None, batch_size=None, raw=False)` with the same overload pair; `collection=None` runs a database-level pipeline.
- `find_arrow(collection, filter=None, *, database=None, projection=None, schema=None, sort=None, limit=None, skip=None, max_time_ms=None, batch_size=None) -> ArrowCursor`.
- `aggregate_arrow(collection, pipeline, *, database=None, schema=None, max_time_ms=None, allow_disk_use=None, batch_size=None) -> ArrowCursor`.
- `schema` accepts `Mapping[str, str] | Sequence[tuple[str, str]] | None` and passes through `normalize_arrow_schema`.
- `find("")` raises `ImproperConfigurationError`; calls after `close()` raise `InterfaceError`.
- Omit docstrings on `@overload` stubs (`D418`) and keep the file clean under R5 ordering and Pyright unnecessary rules.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| Empty collection | `find("")` | `ImproperConfigurationError` |
| Closed driver | `find`, `aggregate`, `find_arrow` after `close()` | `InterfaceError` |
| Bad schema | `find_arrow("c", schema=[("a", 1)])` | `ImproperConfigurationError` |
| Overload narrowing | `typing.assert_type` in an uncalled helper in the test file, checked by `mypy` | `raw=True` gives `SyncMongoDBRawCursor` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/adapters/mongodb/test_driver.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/mongodb/_sync.py src/py/tests/unit/db/adapters/mongodb/test_driver.py
uv run --no-sync mypy src/py/vertebra/db/adapters/mongodb/_sync.py src/py/tests/unit/db/adapters/mongodb/test_driver.py
uv run --no-sync pyright src/py/vertebra/db/adapters/mongodb/_sync.py
```

## Acceptance Criteria

- [ ] `find`, `aggregate`, `find_arrow`, and `aggregate_arrow` exist with raw overloads.
- [ ] Offline error paths raise the expected canonical exceptions.
- [ ] Tests, `ruff check`, and `mypy` pass.

[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-21 and REQ-22 contracts.
