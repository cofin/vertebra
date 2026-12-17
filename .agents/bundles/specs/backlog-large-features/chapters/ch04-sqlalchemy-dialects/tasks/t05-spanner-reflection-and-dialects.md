---
type: Task
id: "ch04:t05"
chapter_id: ch04-sqlalchemy-dialects
title: "Complete Spanner reflection, dialect classes, and opt-in live test (#405 part 2)"
description: "Switch SyncSpannerDialect and AsyncSpannerDialect onto DefaultDialect, implement INFORMATION_SCHEMA reflection, remove google.cloud.sqlalchemy_spanner and _HAS_SQLALCHEMY_GCP guards in test_gcp_dialects.py, and add opt-in live test."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch04:t04"
read_set:
  - "src/py/vertebra/extensions/sqlalchemy/dialects/spanner.py:1-254"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/data_dictionary.py:90-140"
  - "src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py:52-125"
  - "src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py:198-318"
  - "src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py:636-827"
files:
  - src/py/vertebra/extensions/sqlalchemy/dialects/spanner.py
tests:
  - src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py
estimated_loc: 230
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ca1af8b78
sources:
  - id: sa-spanner
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/dialects/spanner.py::SyncSpannerDialect"
    title: "Spanner and Spangres SQLAlchemy dialect module"
  - id: sqlspec-spanner-dd
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/spanner/data_dictionary.py::SpannerSyncDataDictionary"
    title: "Reference Spanner INFORMATION_SCHEMA queries"
  - id: gcp-tests
    resource: "repo:src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py::test_spanner_and_spangres_sqlalchemy21_execution_and_pool"
    title: "Spanner and Spangres dialect tests"
tags:
  - sqlalchemy
  - spanner
  - reflection
  - issue-405
completed_at: 2026-12-17T20:53:15Z
blocked_reason: null
---

## Objective & Scope Boundary

Complete the self-contained Spanner GoogleSQL dialect in `src/py/vertebra/extensions/sqlalchemy/dialects/spanner.py` over `DefaultDialect`, eliminate `google.cloud.sqlalchemy_spanner`, remove all `_HAS_SQLALCHEMY_GCP` skip guards in `test_gcp_dialects.py`, and add an opt-in live Spanner integration test (`#405` part 2) [^sa-spanner] [^gcp-tests].

Scope boundaries:
- Keep `SyncSpangresDialect` and `AsyncSpangresDialect` intact on `PGDialect`.
- Do not modify `test_types.py`, `test_alembic.py`, or `test_contracts.py` here (handled in `ch04:t14` and `ch04:t15`).
- Link any live Spanner cloud verification via `Refs #405` and guard behind `VERTEBRA_LIVE_SPANNER=1`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlalchemy/dialects/spanner.py:1-254` — `_SpannerDialectMixin`, `SyncSpannerDialect`, `AsyncSpannerDialect`, Spangres classes [^sa-spanner]
- `src/py/vertebra/extensions/sqlspec/adapters/spanner/data_dictionary.py:90-140` — `INFORMATION_SCHEMA` catalog queries [^sqlspec-spanner-dd]
- `src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py:52-125`, `198-318`, `636-827` — `_HAS_SQLALCHEMY_GCP` guards and Spanner/Spangres tests [^gcp-tests]

## Symbol & Signature Contracts

1. **`_SpannerDialectMixin`, `SyncSpannerDialect`, `AsyncSpannerDialect` (`dialects/spanner.py`)**:
   - Remove `ensure_module("google.cloud.sqlalchemy_spanner", ...)` and inherit from `sqlalchemy.engine.default.DefaultDialect` (`SyncSpannerDialect(_SpannerDialectMixin, _SyncDialectMixin, DefaultDialect)`, `AsyncSpannerDialect(_SpannerDialectMixin, _AsyncDialectMixin, DefaultDialect)`).
   - Attach `preparer = SpannerIdentifierPreparer`, `statement_compiler = SpannerSQLCompiler`, `ddl_compiler = SpannerDDLCompiler`, `type_compiler_cls = SpannerTypeCompiler`, `execution_ctx_cls = SpannerExecutionContext`.
   - Set capabilities: `supports_alter = True`, `supports_sane_rowcount = False`, `supports_sane_multi_rowcount = False`, `supports_default_values = False`, `supports_sequences = True`, `sequences_optional = False`, `supports_identity_columns = True`, `supports_native_boolean = True`, `supports_native_decimal = True`, `supports_native_uuid = False`, `supports_statement_cache = True`, `supports_native_enum = False`, `postfetch_lastrowid = False`, `insert_returning = True`, `update_returning = True`, `delete_returning = True`, `supports_multivalues_insert = True`, `use_insertmanyvalues = False`, `paramstyle = "named"`, `default_paramstyle = "named"`, `positional = False`.
   - Define `ischema_names` (`INT64`, `FLOAT64`, `FLOAT32`, `BOOL`, `STRING`, `BYTES`, `NUMERIC`, `DATE`, `TIMESTAMP`, `JSON`) and `colspecs`.
   - Implement `INFORMATION_SCHEMA` reflection on `_SpannerDialectMixin`: `get_schema_names`, `get_table_names`, `get_view_names`, `get_view_definition`, `has_table`, `get_columns`, `get_pk_constraint`, `get_foreign_keys`, `get_indexes`, `get_unique_constraints`, `get_sequence_names`, `has_sequence`, plus `do_ping` (`SELECT 1`) and `_get_server_version_info` returning `None`.
   - Preserve `get_isolation_level_values` (`"AUTOCOMMIT"`, `"SERIALIZABLE"`, `"REPEATABLE READ"`), `detect_autocommit_setting`, `get_isolation_level`, and `set_isolation_level` on `_SpannerDialectMixin`.
2. **Tests (`src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py`)**:
   - Remove `_HAS_SQLALCHEMY_GCP` and every `@pytest.mark.skipif(not _HAS_SQLALCHEMY_GCP, ...)` guard; import all 6 BigQuery/Spanner/Spangres dialect classes unconditionally.
   - Replace `test_bigquery_and_spanner_missing_dependency_raises` with an isolation test proving both `bigquery` and `spanner` modules load and compile with `sys.modules["sqlalchemy_bigquery"] = None` and `sys.modules["google.cloud.sqlalchemy_spanner"] = None`.
   - Add Spanner `INFORMATION_SCHEMA` reflection tests via protocol-fake driver and an opt-in live Spanner test gated by `VERTEBRA_LIVE_SPANNER=1` (`Refs #405`).

## Edge Cases & Error Semantics

- `Spanner` default schema in `INFORMATION_SCHEMA` is `""` (empty string for default schema), whereas `Spangres` uses `"public"`; `_SpannerDialectMixin._get_default_schema_name` must return `""` without issuing a PostgreSQL `current_schema()` query.
- Both `SyncSpannerDialect` and `AsyncSpannerDialect` keep `_use_null_pool_when_unbrokered = True` and `is_disconnect` classification for gRPC `UNAVAILABLE` and `08*` SQLSTATEs.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py`**:
  - Verify `SyncSpannerDialect` / `AsyncSpannerDialect` load and compile with `google.cloud.sqlalchemy_spanner` blocked in `sys.modules`.
  - Exercise `inspect()` reflection (`get_schema_names`, `get_table_names`, `get_columns`, `get_pk_constraint`, `get_foreign_keys`, `get_indexes`, `get_sequence_names`) and isolation-level handling (`AUTOCOMMIT`, `SERIALIZABLE`, `REPEATABLE READ`, invalid level `ArgumentError`) on protocol-fake Spanner rows.
  - Keep all BigQuery, Spanner, Spangres, Alembic batching, two-phase rejection, and broker-pool tests running unconditionally.
  - Add `@pytest.mark.skipif(os.environ.get("VERTEBRA_LIVE_SPANNER") != "1", ...)` live Spanner test (`Refs #405`).

## Verification

- `uv run --no-sync ruff check src/py/vertebra/extensions/sqlalchemy/dialects/spanner.py src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py`
- `uv run --no-sync mypy src/py/vertebra/extensions/sqlalchemy/dialects/spanner.py src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py`
- `uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py -q --tb=short`

## Acceptance Criteria

- `spanner.py` has zero references to `google.cloud.sqlalchemy_spanner` and `test_gcp_dialects.py` runs all unit tests unconditionally without `_HAS_SQLALCHEMY_GCP`.
- Opt-in live Spanner test skips cleanly unless `VERTEBRA_LIVE_SPANNER=1`.

## Notes & Discoveries

- `ch04:t14` and `ch04:t15` clean up remaining `_HAS_SQLALCHEMY_GCP` guards in `test_alembic.py`, `test_types.py`, `test_dialects.py`, and `test_contracts.py`.
