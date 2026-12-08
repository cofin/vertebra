---
type: Task
id: "ch02-mongodb:t28"
chapter_id: ch02-mongodb
title: "Implement AsyncMongoDBDriver find, aggregate, and Arrow methods"
description: "Add awaitable find, aggregate, find_arrow, and aggregate_arrow with raw-cursor overloads to AsyncMongoDBDriver, plus unit tests."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t27"
read_set:
  - "src/py/vertebra/db/adapters/mongodb/_base.py::_MongoDBDriverBase"
  - "src/py/vertebra/db/adapters/mongodb/_async.py::AsyncMongoDBDriver"
files:
  - src/py/vertebra/db/adapters/mongodb/_async.py
tests:
  - src/py/tests/unit/db/adapters/mongodb/test_driver.py
estimated_loc: 200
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
    title: "REQ-21 and REQ-22 async query and Arrow API"
tags:
  - python
  - mongodb
  - driver
  - async
---

# t28 — Implement `AsyncMongoDBDriver` find, aggregate, and Arrow methods

## Objective & Scope Boundary

Add awaitable query methods to `AsyncMongoDBDriver` in `_async.py` from `t27`, and expand the query tests in `src/py/tests/unit/db/adapters/mongodb/test_driver.py` to `@pytest.mark.parametrize("mode", ["sync", "async"])` [^root-spec].

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/mongodb/_base.py::_MongoDBDriverBase` — Shared non-I/O base class from `t25`.
- `src/py/vertebra/db/adapters/mongodb/_async.py::AsyncMongoDBDriver` — Driver class from `t27`.

## Contracts & Edge Cases

- `async def find(...)`, `async def aggregate(...)`, `async def find_arrow(...)`, `async def aggregate_arrow(...)` with the same keywords as `t26`.
- `find` and `aggregate` overloads return `AsyncMongoDBCursor` for `raw: Literal[False]` and `AsyncMongoDBRawCursor` for `raw: Literal[True]`.
- `schema` passes through `normalize_arrow_schema`.
- `await find("")` raises `ImproperConfigurationError`; calls after `await close()` raise `InterfaceError`.
- Omit docstrings on `@overload` stubs (`D418`) and keep the file clean under R5 ordering and Pyright unnecessary rules.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| Empty collection (`anyio`) | `await find("")` | `ImproperConfigurationError` |
| Closed driver (`anyio`) | `find`, `aggregate`, `aggregate_arrow` after `aclose()` | `InterfaceError` |
| Bad schema (`anyio`) | `await find_arrow("c", schema=[("a", 1)])` | `ImproperConfigurationError` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/adapters/mongodb/test_driver.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/mongodb/_async.py src/py/tests/unit/db/adapters/mongodb/test_driver.py
uv run --no-sync mypy src/py/vertebra/db/adapters/mongodb/_async.py src/py/tests/unit/db/adapters/mongodb/test_driver.py
uv run --no-sync pyright src/py/vertebra/db/adapters/mongodb/_async.py
```

## Acceptance Criteria

- [ ] Async query and Arrow methods mirror `SyncMongoDBDriver`.
- [ ] Offline error paths raise the expected canonical exceptions.
- [ ] Tests, `ruff check`, and `mypy` pass.

[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-21 and REQ-22 contracts.
