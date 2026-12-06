---
type: Task
id: "ch03-data-plane:t04"
chapter_id: ch03-data-plane
title: "Type DBAPI drivers by their protocol"
description: "Declare cursor() on the DBAPI driver protocols, type self._driver by them, and delete the protocol casts; keep boundary checks on driver= and config."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/dbapi/_sync.py::SyncSQLDriverProtocol"
  - "src/py/vertebra/db/dbapi/_sync.py::_BaseDBAPIConnection"
  - "src/py/vertebra/db/dbapi/_sync.py::SyncDBAPIConnection"
  - "src/py/vertebra/db/dbapi/_sync.py::_build_driver"
  - "src/py/vertebra/db/dbapi/_async.py::AsyncSQLDriverProtocol"
  - "src/py/vertebra/db/dbapi/_async.py::AsyncDBAPIConnection"
files:
  - src/py/vertebra/db/dbapi/_sync.py
  - src/py/vertebra/db/dbapi/_async.py
tests:
  - src/py/tests/unit/db/test_dbapi_standalone.py
  - src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py
estimated_loc: 40
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T16:20:00Z"
last_verified_commit: 25484349
last_reviewed_commit: null
verification_evidence: "cursor() declared on DBAPI protocols + generic _BaseDBAPIConnection[TDriver], 244 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T16:20:00Z"
commit: 25484349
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
  - typing
  - over-checking
---

# Type DBAPI drivers by their protocol

## Objective & Scope Boundary

Declare `cursor()` on the driver protocols, type `self._driver` by them, and delete the casts back to those protocols (scout finding 6)[^scout][^dbapi-sync][^dbapi-async]. Class: `equivalent`.

Both `InterfaceError` checks stay. The `callable(getattr(self._driver, "cursor", None))` check in `_init_connection` and the `build_sync_driver` check in `_build_driver` validate input at the public connect boundary: `DataFusionConfig.build_sync_driver` returns a `DataFusionEngine` with no `cursor()`, and users get a PEP 249 `InterfaceError` for it today.

The `hasattr(self._driver, "begin" | "commit" | "rollback" | "close")` probes and `getattr(self._driver, "begin", None)` in `_session_routed_cursor` also stay. `driver=` on the exported `SyncDBAPIConnection.__init__` and `AsyncDBAPIConnection.__init__` is a public argument typed `Any`; the boundary check validates only `cursor`, so these probes guard caller objects that lack the other methods.

## Bounded Read Manifest

- `_sync.py::SyncSQLDriverProtocol` and `_async.py::AsyncSQLDriverProtocol`: the declared methods; neither declares `cursor`.
- `_BaseDBAPIConnection._init_connection`: `driver: Any`, `self._driver`, and the `cursor` boundary check.
- `_build_driver` in both files: `cast("SyncSQLDriverProtocol", driver)` and `cast("AsyncSQLDriverProtocol", driver)`.
- `SyncDBAPIConnection.driver` and `AsyncDBAPIConnection.driver`: `cast("... | None", self._driver)`.
- Native driver `cursor` signatures, for example `SyncSQLiteDriver.cursor`, to write the protocol member.

## Contracts & Edge Cases

- Add `def cursor(self, *, lazy_begin: bool = False) -> Any` to both protocols, matching `SyncSQLiteDriver.cursor` and the other built-in drivers (`_session_routed_cursor` calls `factory(lazy_begin=True)`).
- Annotate `self._driver` as `SyncSQLDriverProtocol | None` (sync) and `AsyncSQLDriverProtocol | None` (async). Leave the public `driver=` parameter annotation as it is.
- Delete the protocol casts in `_build_driver` and in the `driver` properties.
- Keep the `cursor` `InterfaceError`, the `build_sync_driver` `InterfaceError`, the `except Exception` mapping to PEP 249 errors in `_build_driver`, and every `hasattr`/`getattr` on `self._driver`.
- Leave `_owns_driver` logic unchanged; `t05` owns it.

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| SQLite URL | `SyncDBAPIModule().connect("sqlite://")` | Connect, execute, commit, close as before. |
| Async SQLite | `AsyncDBAPIModule` | Same as before. |
| Driver without `cursor` | `driver=` object lacking `cursor()`, or a DataFusion config | `InterfaceError` with the current message. |
| Partial `driver=` double | Object with `cursor()` only | `commit`, `rollback`, `close` behave as before. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_dbapi_standalone.py src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py -q --tb=short
make lint-py
```

## Acceptance Criteria

- `grep -n 'cast("SyncSQLDriverProtocol' src/py/vertebra/db/dbapi/_sync.py` returns nothing.
- `grep -n 'cast("AsyncSQLDriverProtocol' src/py/vertebra/db/dbapi/_async.py` returns nothing.
- Both protocols declare `cursor`, and Mypy and Pyright pass with `self._driver` typed by them.
- The `does not provide cursor()` and `does not support synchronous DBAPI connections` `InterfaceError` raises remain.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^dbapi-sync]: `src/py/vertebra/db/dbapi/_sync.py` — Sync PEP 249 connection.
[^dbapi-async]: `src/py/vertebra/db/dbapi/_async.py` — Async PEP 249 connection.
