---
type: Task
id: "ch06-host-frameworks:t10"
chapter_id: ch06-host-frameworks
title: "Move Django wrapper ping into the mixin"
description: "Pin each Django engine's is_usable ping with a test, then move the five copies of is_usable and _set_autocommit into DatabaseWrapperMixin with a per-engine ping_sql attribute."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/extensions/django/db/backends/__init__.py::DatabaseWrapperMixin"
  - "src/py/vertebra/extensions/django/db/backends/oracle/base.py::DatabaseWrapper.is_usable"
  - "src/py/vertebra/extensions/django/db/backends/postgresql/base.py::DatabaseWrapper.is_usable"
  - "src/py/vertebra/db/dbapi/_sync.py::SyncDBAPIConnection"
files:
  - src/py/vertebra/extensions/django/db/backends/__init__.py
  - src/py/vertebra/extensions/django/db/backends/postgresql/base.py
  - src/py/vertebra/extensions/django/db/backends/oracle/base.py
  - src/py/vertebra/extensions/django/db/backends/mysql/base.py
  - src/py/vertebra/extensions/django/db/backends/sqlite3/base.py
  - src/py/vertebra/extensions/django/db/backends/spanner/base.py
  - src/py/tests/unit/extensions/test_django_plugin.py
tests:
  - src/py/tests/unit/extensions/test_django_plugin.py
estimated_loc: 110
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T12:00:00Z"
last_verified_commit: f00c8803
last_reviewed_commit: null
verification_evidence: "is_usable/_set_autocommit on DatabaseWrapperMixin, Oracle SELECT 1 FROM DUAL pinned before/after, 157 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T12:00:00Z"
commit: f00c8803
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md
    title: "Scout audit: Host-Framework Extensions"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec requirements R1-R9 and Owner Approval Register"
tags:
  - cleanup
  - duplication
  - django
  - oracle
---

# Move Django wrapper ping into the mixin

## Objective & Scope Boundary

Five engine wrappers copy `is_usable` and `_set_autocommit` verbatim (scout finding 10, class `equivalent`) [^scout].

Step 1, confirm before changing. The scout reported that Oracle pings with `SELECT 1` and no `FROM DUAL`. The current `oracle/base.py::DatabaseWrapper.is_usable` already runs `SELECT 1 FROM DUAL`. Write the test below first and run it against the unchanged code. If it shows `SELECT 1` without `FROM DUAL` for Oracle, fix the Oracle SQL in this task and record that in `verification_evidence`. If it passes, the scout risk is closed.

Step 2, dedupe. Move `_set_autocommit` and `is_usable` onto `DatabaseWrapperMixin`. Add a class attribute `ping_sql: str = "SELECT 1"` and set `ping_sql = "SELECT 1 FROM DUAL"` on the Oracle wrapper. Replace `getattr(self.connection, "closed", True)` with `self.connection.closed`, because `get_new_connection` returns `SyncDBAPIConnection` on every engine and it declares `closed`.

## Bounded Read Manifest

- `django/db/backends/__init__.py::DatabaseWrapperMixin`.
- `is_usable` and `_set_autocommit` in each of the five `base.py` files, plus each `get_new_connection`.
- `src/py/vertebra/db/dbapi/_sync.py::SyncDBAPIConnection` (`closed` slot).
- `test_django_plugin.py` existing wrapper construction tests (search `OracleDatabaseWrapper(`).

## Contracts & Edge Cases

- `sqlite3/base.py::DatabaseWrapper` lists `DatabaseWrapperMixin` before `DjangoSQLiteDatabaseWrapper`, so the mixin methods take precedence. Keep that base order.
- The mixin does not inherit `BaseDatabaseWrapper`. Declare `connection: SyncDBAPIConnection | None` and `wrap_database_errors` on the mixin under `TYPE_CHECKING` so Mypy and Pyright accept the moved methods.
- `is_usable` keeps `except Exception: return False`. Django calls it as a liveness probe and expects `False` for any driver error; this is a host-callback boundary under R2.
- `_set_autocommit` is a Django hook and stays (chapter keep list).

## Test Matrix

| Case | Test file | Expectation |
| --- | --- | --- |
| `is_usable` executes the engine ping, parametrized over the five wrappers | `test_django_plugin.py` (new test) | Oracle runs `SELECT 1 FROM DUAL`; the other four run `SELECT 1` |
| `connection is None` or `connection.closed` | same test | Returns `False` without a cursor call |
| Cursor `execute` raises | same test | Returns `False` |
| `_set_autocommit(False)` | same test | Sets `connection.autocommit` |

Use a small fake connection with `closed`, `autocommit`, and a context-manager `cursor()` that records SQL. Do not open a real database.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_django_plugin.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions src/py/tests/unit/extensions src/py/tests/unit/server
```

A live check against Oracle 19c is slower than 60 seconds. Leave it to `/flow:finish` through `make db-conformance ENGINE=oracle` if the owner wants it.

## Acceptance Criteria

- The new parametrized test passes before and after the move.
- `is_usable` and `_set_autocommit` exist once, on `DatabaseWrapperMixin`.
- `git grep -n 'SELECT 1 FROM DUAL' -- src/py/vertebra/extensions/django` returns the Oracle `ping_sql` line.

Provenance: [^root-spec].

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec requirements R1-R9 and Owner Approval Register.
