---
type: Task
id: "ch03-data-plane:t05"
chapter_id: ch03-data-plane
title: "Pin DBAPI caller-driver ownership with regression tests"
description: "Write regression tests that decide whether SyncDBAPIConnection and AsyncDBAPIConnection close a caller-supplied driver, then make code and docstrings match."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch03-data-plane:t04"
read_set:
  - "src/py/vertebra/db/dbapi/_sync.py::_BaseDBAPIConnection"
  - "src/py/vertebra/db/dbapi/_sync.py::SyncDBAPIConnection"
  - "src/py/vertebra/db/dbapi/_async.py::AsyncDBAPIConnection"
  - "src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py"
  - "src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py"
  - "src/py/tests/unit/db/test_dbapi_standalone.py"
files:
  - src/py/vertebra/db/dbapi/_sync.py
  - src/py/vertebra/db/dbapi/_async.py
  - src/py/tests/unit/db/test_dbapi_standalone.py
tests:
  - src/py/tests/unit/db/test_dbapi_standalone.py
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
  - src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py
estimated_loc: 90
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T16:20:00Z"
last_verified_commit: 739afedd
last_reviewed_commit: null
verification_evidence: "caller-driver ownership transfer confirmed & pinned with 4 regression cases, 164 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T16:20:00Z"
commit: 739afedd
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md
    title: "Scout audit: Broker, Drivers, Dialers, Cache, and Storage"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements R1-R9 and Owner Approval Register"
  - id: dbapi-sync
    resource: src/py/vertebra/db/dbapi/_sync.py
    title: "Sync PEP 249 connection"
  - id: dbapi-async
    resource: src/py/vertebra/db/dbapi/_async.py
    title: "Async PEP 249 connection"
tags:
  - dbapi
  - ownership
  - regression
---

# Pin DBAPI caller-driver ownership with regression tests

## Objective & Scope Boundary

`_BaseDBAPIConnection._init_connection` sets `self._owns_driver = driver is not None`, so `close()` closes a driver the caller passed in[^dbapi-sync]. The scout flagged this as a possible bug[^scout]. Confirm the intended ownership with tests before changing anything.

## Bounded Read Manifest

- `_BaseDBAPIConnection._init_connection`: the `_owns_driver` assignment and the `driver_builder` branch that overwrites it.
- `SyncDBAPIConnection.close` and `AsyncDBAPIConnection.close`: the `self._owns_driver` gate.
- SQLAlchemy `creator=lambda: SyncDBAPIConnection(..., driver=...)` call sites in `test_sqlalchemy_and_sqlspec_broker_proxy.py` and `test_sqlalchemy_vtb_dialects_and_dbapi.py`. These build a fresh driver per pooled connection.
- `git log -S "_owns_driver: bool = driver is not None" -- src/py/vertebra/db/dbapi` for the commit that introduced the line.

## Contracts & Edge Cases

- Step 1: add `test_dbapi_close_ownership_of_supplied_driver` to `test_dbapi_standalone.py`, parametrized over sync and async. It passes a real `SyncSQLiteDriver`/`AsyncSQLiteDriver`, closes the connection, and asserts `driver.closed`.
- Step 2: add a case for the built-driver path. A URL connection with `share_pool=True` must not close the shared registry driver; with `share_pool=False` it must close its own driver.
- Step 3: decide intent from evidence. The `creator=` pattern hands each DBAPI connection a fresh driver and relies on `close()` to release it. If no caller expects to keep using its driver after `close()`, ownership transfer is the contract.
- Ownership transfer confirmed: keep the behavior. Document in the `driver` argument docstring of both connection classes that the connection closes a supplied driver.
- Caller ownership confirmed instead: stop. Do not change `close()`. Mark this task `blocked` with `blocked_reason: "Owner approval pending for new register row: DBAPI stops closing caller-supplied drivers"` and report it.

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| Supplied sync driver | `SyncDBAPIConnection(driver=SyncSQLiteDriver(), share_pool=False)` then `close()` | Matches the decided contract and the docstring. |
| Supplied async driver | `AsyncDBAPIConnection(driver=AsyncSQLiteDriver(), share_pool=False)` | Same. |
| Shared registry driver | `sqlite://` URL, `share_pool=True` | Registry driver stays open after `close()`. |
| Private built driver | `sqlite://` URL, `share_pool=False` | Driver closed by `close()`. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_dbapi_standalone.py src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py -q --tb=short
make lint-py
```

## Acceptance Criteria

- Four ownership cases exist and pass.
- Both `driver` docstrings state the ownership rule the tests pin.
- `planner-notes.md` or the commit message records the evidence for the decision.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^dbapi-sync]: `src/py/vertebra/db/dbapi/_sync.py` — Sync PEP 249 connection.
[^dbapi-async]: `src/py/vertebra/db/dbapi/_async.py` — Async PEP 249 connection.
