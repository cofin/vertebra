---
type: Task
id: "ch09:t04"
chapter_id: ch09-sqlspec-sqlalchemy-host-extensions
title: "Support AUTOCOMMIT on SQLite dialect and preserve PgVector dimensions (#502)"
description: "Add AUTOCOMMIT isolation-level support on SyncSQLiteDialect/AsyncSQLiteDialect and implement adapt() on slotted PgVector (and sibling slotted vector types) so SQLAlchemy type adaptation preserves dimensions."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/sqlalchemy/dialects/sqlite.py:30-117"
  - "src/py/vertebra/extensions/sqlalchemy/dialects/postgresql.py:42-112"
  - "src/py/vertebra/extensions/sqlalchemy/types.py:268-435"
  - "src/py/tests/unit/extensions/sqlalchemy/test_dialects.py:138-180"
  - "src/py/tests/unit/extensions/sqlalchemy/test_types.py:155-220"
files:
  - src/py/vertebra/extensions/sqlalchemy/dialects/sqlite.py
  - src/py/vertebra/extensions/sqlalchemy/types.py
tests:
  - src/py/tests/unit/extensions/sqlalchemy/test_dialects.py
  - src/py/tests/unit/extensions/sqlalchemy/test_types.py
estimated_loc: 110
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: e6d18d3b0
sources:
  - id: sa-sqlite
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/dialects/sqlite.py::_SQLiteDialectMixin"
    title: "SQLAlchemy SQLite +vtb/+vtb_async dialect mixin"
  - id: sa-types
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/types.py::PgVector"
    title: "SQLAlchemy PgVector slotted UserDefinedType"
tags:
  - sqlalchemy
  - sqlite
  - pgvector
completed_at: 2026-12-17T00:13:46Z
blocked_reason: null
---

# Task ch09:t04 — Support AUTOCOMMIT on SQLite dialect and preserve PgVector dimensions (#502)

## Objective & Scope Boundary

Add `isolation_level="AUTOCOMMIT"` support to `SyncSQLiteDialect` and `AsyncSQLiteDialect` in `src/py/vertebra/extensions/sqlalchemy/dialects/sqlite.py`[^sa-sqlite], and preserve `dimensions` (and slotted attributes) during `UserDefinedType.adapt()` on `PgVector` (and sibling slotted vector types `Vector`, `HalfVector`, `SparseVector`, `OracleVector`, `SpannerVector`) in `src/py/vertebra/extensions/sqlalchemy/types.py`[^sa-types]. Covers GitHub issue `#502` only.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlalchemy/dialects/sqlite.py:30-117` (`_SQLiteDialectMixin`, `SyncSQLiteDialect`, `AsyncSQLiteDialect`)
- `src/py/vertebra/extensions/sqlalchemy/dialects/postgresql.py:42-112` (reference `AUTOCOMMIT` & `_PGVectorCast`)
- `src/py/vertebra/extensions/sqlalchemy/types.py:268-435` (`PgVector`, `HalfVector`, `SparseVector`)
- `src/py/tests/unit/extensions/sqlalchemy/test_dialects.py:138-180`
- `src/py/tests/unit/extensions/sqlalchemy/test_types.py:155-220`

## Contracts & Edge Cases

- In `_SQLiteDialectMixin` (`src/py/vertebra/extensions/sqlalchemy/dialects/sqlite.py`):
  - Override `get_isolation_level_values(self, dbapi_conn: Any) -> tuple[str, ...]` returning `("SERIALIZABLE", "READ UNCOMMITTED", "AUTOCOMMIT")`.
  - Override `set_isolation_level(self, dbapi_connection: Any, level: str) -> None`: when `level.upper() == "AUTOCOMMIT"`, set `dbapi_connection.autocommit = True`; for `"SERIALIZABLE"` / `"READ UNCOMMITTED"`, set `dbapi_connection.autocommit = False` and delegate `PRAGMA read_uncommitted` to `BaseSQLiteDialect.set_isolation_level` (or execute the PRAGMA directly); raise `sqlalchemy.exc.ArgumentError` on invalid levels.
  - Override `detect_autocommit_setting(self, dbapi_conn: Any) -> bool` returning `bool(getattr(dbapi_conn, "autocommit", False))`.
  - Ensure `get_isolation_level` handles `AUTOCOMMIT` cleanly when `dbapi_connection.autocommit` is `True`.
- In `src/py/vertebra/extensions/sqlalchemy/types.py`:
  - Override `adapt(self, cls: type[Any], **kw: Any) -> Any` on `PgVector` (and shared across slotted `Vector`, `HalfVector`, `SparseVector`, `OracleVector`, `SpannerVector`) so `cls` receives `dimensions=self.dimensions, column_name=self.column_name` (plus `precision`/`binary_format` where applicable) merged with `**kw`, rather than relying on `util.constructor_copy` reading empty `__dict__`.
  - Verify `SyncPostgreSQLDialect().type_descriptor(PgVector(1536))` returns a `_PGVectorCast` instance with `.dimensions == 1536` and `get_col_spec() == "VECTOR(1536)"`.

## Test Matrix

- Extend `src/py/tests/unit/extensions/sqlalchemy/test_dialects.py` with `@pytest.mark.parametrize("is_async", [False, True])` tests verifying `create_engine("sqlite+vtb:///:memory:", isolation_level="AUTOCOMMIT")` and `create_async_engine("sqlite+vtb_async:///:memory:", isolation_level="AUTOCOMMIT")` execute and persist writes without explicit `commit()`, and allow switching back to `"SERIALIZABLE"`.
- Extend `src/py/tests/unit/extensions/sqlalchemy/test_types.py` verifying `PgVector(1536).adapt(_PGVectorCast).dimensions == 1536`, `SyncPostgreSQLDialect().type_descriptor(PgVector(768)).get_col_spec() == "VECTOR(768)"`, and `HalfVector(512)` / `SparseVector(256)` / `Vector(384)` preserve `dimensions` on `adapt()`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlalchemy/dialects/sqlite.py src/py/vertebra/extensions/sqlalchemy/types.py src/py/tests/unit/extensions/sqlalchemy/test_dialects.py src/py/tests/unit/extensions/sqlalchemy/test_types.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlalchemy/dialects/sqlite.py src/py/vertebra/extensions/sqlalchemy/types.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/test_dialects.py src/py/tests/unit/extensions/sqlalchemy/test_types.py -q --tb=short
```

## Acceptance Criteria

- Issue `#502` criteria pass: SQLite `+vtb` / `+vtb_async` engines support `isolation_level="AUTOCOMMIT"`, and `PgVector(dim).adapt(...)` preserves `dimensions`.
- `ruff`, `mypy`, `test_dialects.py`, and `test_types.py` pass with zero errors.
