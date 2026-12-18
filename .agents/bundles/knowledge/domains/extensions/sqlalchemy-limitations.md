---
type: Knowledge
title: SQLAlchemy Dialects, DB-API & Alembic Limitations
description: Operational boundaries for greenlet-required SQLAlchemy execution, DB-API transaction routing, SQLite AUTOCOMMIT isolation handling, disabled Spangres two-phase commit, self-contained 12-engine dialects, online Spanner DDL batching, and opt-in live server verification.
status: stable
tags:
  - domains
  - extensions
  - sqlalchemy
  - dbapi
  - alembic
  - limitations
generated:
  by: flow/0.30.1
  at: "2026-11-17T05:55:00Z"
x-last_reviewed_commit: cd553e2a
verified:
  - by: agent:bb-executor
    at: "2026-12-17T23:15:00Z"
    commit: cd553e2a
  - by: agent:bb-executor
    at: "2026-11-21T01:17:00Z"
    commit: 06e99fbf
  - by: agent:flow-executor
    at: "2026-11-17T05:55:00Z"
    commit: 5a833832
sources:
  - id: src-extensions-sqlalchemy-async-adapter
    resource: repo:src/py/vertebra/extensions/sqlalchemy/async_adapter.py
    title: SQLAlchemy asyncio DBAPI adapter with greenlet and termination support
  - id: src-extensions-sqlalchemy-dialects-base
    resource: repo:src/py/vertebra/extensions/sqlalchemy/dialects/_base.py
    title: Shared SQLAlchemy 2.1 dialect mixins and disconnect detection
  - id: src-extensions-sqlalchemy-pool
    resource: repo:src/py/vertebra/extensions/sqlalchemy/pool.py
    title: SyncBrokerPool and AsyncBrokerPool SQLAlchemy Pool implementations
  - id: src-extensions-sqlalchemy-dialects-init
    resource: repo:src/py/vertebra/extensions/sqlalchemy/dialects/__init__.py::register_sqlalchemy_dialects
    title: 48-scheme SQLAlchemy 2.1 dialect registry across 12 engines
  - id: src-extensions-sqlalchemy-duckdb
    resource: repo:src/py/vertebra/extensions/sqlalchemy/dialects/duckdb/__init__.py
    title: Self-contained DuckDB SQLAlchemy 2.1 dialect over PGDialect
  - id: src-extensions-sqlalchemy-bigquery
    resource: repo:src/py/vertebra/extensions/sqlalchemy/dialects/bigquery/__init__.py
    title: Self-contained BigQuery SQLAlchemy 2.1 dialect over DefaultDialect
  - id: src-extensions-sqlalchemy-spanner
    resource: repo:src/py/vertebra/extensions/sqlalchemy/dialects/spanner/__init__.py
    title: Self-contained Spanner and Spangres dialects and disabled two-phase commit
  - id: src-extensions-sqlalchemy-db2
    resource: repo:src/py/vertebra/extensions/sqlalchemy/dialects/db2/__init__.py
    title: Self-contained IBM Db2 LUW SQLAlchemy 2.1 dialect
  - id: src-extensions-sqlalchemy-sybase
    resource: repo:src/py/vertebra/extensions/sqlalchemy/dialects/sybase/__init__.py
    title: Self-contained SAP ASE / Sybase SQLAlchemy 2.1 dialect
  - id: src-extensions-sqlalchemy-databricks
    resource: repo:src/py/vertebra/extensions/sqlalchemy/dialects/databricks/__init__.py
    title: Self-contained Databricks SQLAlchemy 2.1 dialect
  - id: src-extensions-sqlalchemy-oracle
    resource: repo:src/py/vertebra/extensions/sqlalchemy/dialects/oracle.py
    title: Oracle dialect version lookup and cursor.var() RETURNING execution context
  - id: src-extensions-sqlalchemy-mssql
    resource: repo:src/py/vertebra/extensions/sqlalchemy/dialects/mssql.py
    title: SQL Server dialect version lookup and OUTPUT nextset() execution context
  - id: src-extensions-sqlalchemy-sqlite
    resource: repo:src/py/vertebra/extensions/sqlalchemy/dialects/sqlite.py
    title: SQLite StaticPool selection, AUTOCOMMIT isolation support, and transaction-free do_ping
  - id: src-extensions-sqlalchemy-postgresql
    resource: repo:src/py/vertebra/extensions/sqlalchemy/dialects/postgresql.py
    title: PostgreSQL dialect cast colspecs and base insert_executemany_returning
  - id: src-extensions-sqlalchemy-alembic-impl
    resource: repo:src/py/vertebra/extensions/sqlalchemy/alembic/impl.py
    title: Alembic DefaultImpl subclasses and Spanner online DDL batching
  - id: src-db-dbapi-sync
    resource: repo:src/py/vertebra/db/dbapi/_sync.py
    title: Synchronous PEP 249 module, native cursor handoff, transaction state, and native exception re-exports
  - id: src-db-dbapi-async
    resource: repo:src/py/vertebra/db/dbapi/_async.py
    title: Asynchronous PEP 249 module, native cursor handoff, and transaction control
  - id: src-db-bigquery-driver
    resource: repo:src/py/vertebra/db/adapters/bigquery/driver.py
    title: BigQuery session multi-statement transactions (BEGIN/COMMIT/ROLLBACK TRANSACTION)
  - id: src-db-spanner-driver
    resource: repo:src/py/vertebra/db/adapters/spanner/driver.py
    title: Spanner interactive ReadWrite transactions without nested scopes
  - id: src-db-databricks-driver
    resource: repo:src/py/vertebra/db/adapters/databricks/driver.py
    title: Databricks Thrift session transactions and stateless REST NotSupportedError guard
---

# SQLAlchemy Dialects, DB-API & Alembic Limitations

<!-- truth: start -->
- `SyncDBAPIModule` and `AsyncDBAPIModule` supply module globals, type objects, constructors, `connect`, and transaction control, while `connection.cursor()` returns the native cursor (or `_DeferredBeginAsyncCursor` for async begin-routed dialects); autocommit follows the connection's transaction state and no Python code scans SQL text [^src-db-dbapi-sync] [^src-db-dbapi-async].
- DB-API exception names are the `vertebra._vertebra` classes and the extension raises them with no translation; this deviates from PEP 249 because `InterfaceError` is a subclass of `DatabaseError` and `Error` is `DatabaseError` [^src-db-dbapi-sync].
- `SyncEngineAdapter` and `attach_serverless_disconnect_guard` were removed because SQLAlchemy 2.1 provides no greenlet-free async engine seam; async engines require `SQLAlchemyAsyncConnection` inside greenlets, and disconnect recovery uses `is_disconnect()` plus `pool_pre_ping` [^src-extensions-sqlalchemy-async-adapter] [^src-extensions-sqlalchemy-dialects-base].
- `BigQuery`, `Spanner`/`Spangres`, and `Databricks` set `requires_statement_autocommit = False` and support `autocommit=False` DB-API transactions (`bigquery` and `databricks` route via `_begin_routed_cursor` / `_DeferredBeginAsyncCursor`), while `Databricks` rejects transactions in stateless `protocol="rest"` mode with `NotSupportedError` (requiring Thrift), `Spanner`/`Databricks` reject nested transactions with `NotSupportedError`, and `Spangres` disables two-phase commit (`supports_twophase = False`) [^src-db-dbapi-sync] [^src-db-dbapi-async] [^src-db-bigquery-driver] [^src-db-spanner-driver] [^src-db-databricks-driver] [^src-extensions-sqlalchemy-spanner].
- All 48 SQLAlchemy 2.1 dialect schemes across 12 engines (`postgresql`, `oracle`, `mysql`, `sqlite`, `mssql`, `duckdb`, `bigquery`, `spanner`, `spangres`, `db2`, `sybase`, `databricks`) are self-contained with zero third-party dialect package dependencies [^src-extensions-sqlalchemy-dialects-init] [^src-extensions-sqlalchemy-duckdb] [^src-extensions-sqlalchemy-bigquery] [^src-extensions-sqlalchemy-spanner] [^src-extensions-sqlalchemy-db2] [^src-extensions-sqlalchemy-sybase] [^src-extensions-sqlalchemy-databricks].
- `SpannerAlembicImpl._exec` batches `DDLElement` statements into `update_ddl` only in online mode, whereas `--sql` offline mode (`as_sql=True`) emits unbatched SQL statements [^src-extensions-sqlalchemy-alembic-impl].
- `OracleExecutionContext` requires `cursor.var()` out-binds for `RETURNING ... INTO`, `MSSQLExecutionContext` caps `nextset()` buffering at 16 steps, and `_SQLiteDialectMixin` supports `AUTOCOMMIT`, `SERIALIZABLE`, and `READ UNCOMMITTED` isolation levels while running `do_ping` under temporary `autocommit=True` and rolling back reopened transactions on restore [^src-extensions-sqlalchemy-oracle] [^src-extensions-sqlalchemy-mssql] [^src-extensions-sqlalchemy-sqlite].
- PostgreSQL `insert_executemany_returning`, `do_begin`, `DELETE ... USING`, built-in Alembic `DefaultImpl` classes (PostgreSQL, MySQL, SQLite, Oracle, MSSQL), and `SyncBrokerPool.reset_on_return` delegate directly to SQLAlchemy 2.1 and Alembic 1.18+, while 7 custom Alembic `DefaultImpl` subclasses cover DuckDB, BigQuery, Spanner, Spangres, Db2, Sybase, and Databricks [^src-extensions-sqlalchemy-postgresql] [^src-extensions-sqlalchemy-pool] [^src-extensions-sqlalchemy-alembic-impl].
- DuckDB runs live in-process (`:memory:`), whereas live cloud and vendor server SQLAlchemy tests for BigQuery (`VERTEBRA_LIVE_BIGQUERY=1`), Spanner/Spangres (`VERTEBRA_LIVE_SPANNER=1`), Db2 (`VERTEBRA_LIVE_DB2=1`), Sybase (`VERTEBRA_LIVE_SYBASE=1`), and Databricks (`VERTEBRA_LIVE_DATABRICKS=1`) are opt-in and unverified against live servers in default offline CI [^src-extensions-sqlalchemy-duckdb] [^src-extensions-sqlalchemy-bigquery] [^src-extensions-sqlalchemy-spanner] [^src-extensions-sqlalchemy-db2] [^src-extensions-sqlalchemy-sybase] [^src-extensions-sqlalchemy-databricks].
<!-- truth: end -->

## Operational Boundaries

- **DB-API Native Cursor Seam, Autocommit & Exception Hierarchy**: [`SyncDBAPIModule`](../../../../../src/py/vertebra/db/dbapi/_sync.py)[^src-db-dbapi-sync] and [`AsyncDBAPIModule`](../../../../../src/py/vertebra/db/dbapi/_async.py)[^src-db-dbapi-async] supply module globals, type objects, constructors, `connect`, and transaction control, while `connection.cursor()` returns the native cursor directly (or `_DeferredBeginAsyncCursor` for async begin-routed dialects, `_session_routed_cursor` for `postgres`, and `lazy_begin=True` for other transactional backends). Autocommit follows the connection's transaction state (only configs with `requires_statement_autocommit = True` reject `autocommit=False` with `NotSupportedError`) and no Python code scans SQL text. DB-API exception names are the `vertebra._vertebra` classes, which the extension raises with no translation; this deviates from PEP 249 because `InterfaceError` is a subclass of `DatabaseError` and `Error` is `DatabaseError`.
- **Greenlet Requirement and Disconnect Recovery**: SQLAlchemy 2.1 async execution always enters through `SQLAlchemyAsyncConnection` (`AsyncAdapt_terminate`) and SQLAlchemy's greenlet bridge (`in_greenlet()`). `SyncEngineAdapter` and `attach_serverless_disconnect_guard` (`engine.py`) were deleted; configure `pool_pre_ping=True` on engines so `is_disconnect()` checks SQLSTATE (`08*`, `57P01`–`57P03`, MSSQL `08S01`/`HYT00`/`HY010`) and vendor error codes (`1927`, `2006`, `2013`, `ORA-03113`, `ORA-03114`, `ORA-01012`, gRPC `UNAVAILABLE`) before message text [^src-extensions-sqlalchemy-async-adapter] [^src-extensions-sqlalchemy-dialects-base].
- **BigQuery, Spanner & Databricks Transactions and Spangres Two-Phase Commit**: `BigQueryConfig`, `SpannerConfig`, and `DatabricksConfig` declare `requires_statement_autocommit = False` and support `autocommit=False` DB-API transactions in [`vertebra.db.dbapi`](../../../../../src/py/vertebra/db/dbapi/_sync.py)[^src-db-dbapi-sync] [^src-db-dbapi-async]. [`SyncBigQueryDriver` / `AsyncBigQueryDriver`](../../../../../src/py/vertebra/db/adapters/bigquery/driver.py)[^src-db-bigquery-driver] execute multi-statement session transactions (`BEGIN TRANSACTION`, `COMMIT TRANSACTION`, `ROLLBACK TRANSACTION`), [`SyncSpannerDriver` / `AsyncSpannerDriver`](../../../../../src/py/vertebra/db/adapters/spanner/driver.py)[^src-db-spanner-driver] open non-nested interactive `ReadWrite` transactions, and [`SyncDatabricksDriver` / `AsyncDatabricksDriver`](../../../../../src/py/vertebra/db/adapters/databricks/driver.py)[^src-db-databricks-driver] run non-nested session transactions over `protocol="thrift"` while raising `NotSupportedError` in stateless `protocol="rest"` mode. [`SyncSpangresDialect`](../../../../../src/py/vertebra/extensions/sqlalchemy/dialects/spanner/__init__.py)[^src-extensions-sqlalchemy-spanner] and `AsyncSpangresDialect` set `supports_twophase = False` and raise `sqlalchemy.exc.NotSupportedError` on `do_begin_twophase`, `do_prepare_twophase`, `do_commit_twophase`, `do_rollback_twophase`, and `do_recover_twophase`.
- **Self-Contained Dialects & Opt-In Live Verification**: [`register_sqlalchemy_dialects`](../../../../../src/py/vertebra/extensions/sqlalchemy/dialects/__init__.py)[^src-extensions-sqlalchemy-dialects-init] registers 48 sync and async dialect schemes across 12 engines (`postgresql`, `oracle`, `mysql`, `sqlite`, `mssql`, `duckdb`, `bigquery`, `spanner`, `spangres`, `db2`, `sybase`, `databricks`). [`duckdb/`](../../../../../src/py/vertebra/extensions/sqlalchemy/dialects/duckdb/__init__.py)[^src-extensions-sqlalchemy-duckdb] subclasses SQLAlchemy's `PGDialect` with self-contained catalog reflection, while [`bigquery/`](../../../../../src/py/vertebra/extensions/sqlalchemy/dialects/bigquery/__init__.py)[^src-extensions-sqlalchemy-bigquery], [`spanner/`](../../../../../src/py/vertebra/extensions/sqlalchemy/dialects/spanner/__init__.py)[^src-extensions-sqlalchemy-spanner], [`db2/`](../../../../../src/py/vertebra/extensions/sqlalchemy/dialects/db2/__init__.py)[^src-extensions-sqlalchemy-db2], [`sybase/`](../../../../../src/py/vertebra/extensions/sqlalchemy/dialects/sybase/__init__.py)[^src-extensions-sqlalchemy-sybase], and [`databricks/`](../../../../../src/py/vertebra/extensions/sqlalchemy/dialects/databricks/__init__.py)[^src-extensions-sqlalchemy-databricks] subclass `DefaultDialect` (`Spangres` subclasses `PGDialect`) with self-contained compilers, preparers, and reflection and zero third-party dialect packages. DuckDB runs live in-process (`:memory:`), while live server tests for BigQuery (`VERTEBRA_LIVE_BIGQUERY=1`), Spanner/Spangres (`VERTEBRA_LIVE_SPANNER=1`), Db2 (`VERTEBRA_LIVE_DB2=1`), Sybase (`VERTEBRA_LIVE_SYBASE=1`), and Databricks (`VERTEBRA_LIVE_DATABRICKS=1`) are opt-in and unverified against live cloud or vendor servers in default offline CI.
- **Online Spanner DDL Batching vs. Offline `--sql` Output**: [`SpannerAlembicImpl._exec`](../../../../../src/py/vertebra/extensions/sqlalchemy/alembic/impl.py)[^src-extensions-sqlalchemy-alembic-impl] and `SpangresAlembicImpl._exec` buffer `schema.DDLElement` instances in online mode (`as_sql=False`) and flush them through `update_ddl` on `emit_commit()` or before non-DDL execution. When Alembic runs with `--sql` (`as_sql=True`), statements emit immediately through `DefaultImpl._exec` without batching.
- **Oracle Out-Binds, MSSQL `nextset()` Buffering, and SQLite Pool/Ping/`AUTOCOMMIT`**: [`OracleExecutionContext`](../../../../../src/py/vertebra/extensions/sqlalchemy/dialects/oracle.py)[^src-extensions-sqlalchemy-oracle] binds `INSERT ... RETURNING ... INTO` parameters via `cursor.var()` and queries `product_component_version` when connection metadata lacks `server_version_info`. [`MSSQLExecutionContext`](../../../../../src/py/vertebra/extensions/sqlalchemy/dialects/mssql.py)[^src-extensions-sqlalchemy-mssql] advances up to 16 `nextset()` result sets to buffer `OUTPUT` rows. [`_SQLiteDialectMixin`](../../../../../src/py/vertebra/extensions/sqlalchemy/dialects/sqlite.py)[^src-extensions-sqlalchemy-sqlite] selects `StaticPool` for `:memory:` and `mode=memory` URLs, exposes `("SERIALIZABLE", "READ UNCOMMITTED", "AUTOCOMMIT")` isolation levels (`set_isolation_level` toggles `dbapi_connection.autocommit` and `get_isolation_level` returns `"AUTOCOMMIT"` when enabled), and toggles `autocommit=True` during `do_ping` before restoring `before_autocommit` and rolling back any open transaction.
- **Delegated Base Dialect, Custom Alembic Impls & Pool Behavior**: [`postgresql.py`](../../../../../src/py/vertebra/extensions/sqlalchemy/dialects/postgresql.py)[^src-extensions-sqlalchemy-postgresql] relies on SQLAlchemy `PGDialect` for `insert_executemany_returning` and `DELETE ... USING`, while PostgreSQL, MySQL, SQLite, Oracle, and MSSQL rely on Alembic's built-in `DefaultImpl` subclasses. [`alembic/impl.py`](../../../../../src/py/vertebra/extensions/sqlalchemy/alembic/impl.py)[^src-extensions-sqlalchemy-alembic-impl] registers 7 custom `DefaultImpl` subclasses: `DuckDBAlembicImpl`, `BigQueryAlembicImpl`, `SpannerAlembicImpl`, `SpangresAlembicImpl`, `DB2AlembicImpl`, `SybaseAlembicImpl`, and `DatabricksAlembicImpl` (`transactional_ddl = False` on BigQuery, Spanner, Spangres, and Databricks). [`SyncBrokerPool`](../../../../../src/py/vertebra/extensions/sqlalchemy/pool.py)[^src-extensions-sqlalchemy-pool] and `AsyncBrokerPool` leave `reset_on_return` handling to `sqlalchemy.pool.Pool` and guard async broker operations with `in_greenlet()`.

[^src-extensions-sqlalchemy-async-adapter]: `src/py/vertebra/extensions/sqlalchemy/async_adapter.py` — SQLAlchemy asyncio DBAPI adapter with greenlet and termination support.
[^src-extensions-sqlalchemy-dialects-base]: `src/py/vertebra/extensions/sqlalchemy/dialects/_base.py` — Shared SQLAlchemy 2.1 dialect mixins and disconnect detection.
[^src-extensions-sqlalchemy-dialects-init]: `src/py/vertebra/extensions/sqlalchemy/dialects/__init__.py::register_sqlalchemy_dialects` — 48-scheme SQLAlchemy 2.1 dialect registry across 12 engines.
[^src-extensions-sqlalchemy-pool]: `src/py/vertebra/extensions/sqlalchemy/pool.py` — `SyncBrokerPool` and `AsyncBrokerPool` SQLAlchemy `Pool` implementations.
[^src-extensions-sqlalchemy-duckdb]: `src/py/vertebra/extensions/sqlalchemy/dialects/duckdb/__init__.py` — Self-contained DuckDB SQLAlchemy 2.1 dialect over `PGDialect`.
[^src-extensions-sqlalchemy-bigquery]: `src/py/vertebra/extensions/sqlalchemy/dialects/bigquery/__init__.py` — Self-contained BigQuery SQLAlchemy 2.1 dialect over `DefaultDialect`.
[^src-extensions-sqlalchemy-spanner]: `src/py/vertebra/extensions/sqlalchemy/dialects/spanner/__init__.py` — Self-contained Spanner and Spangres dialects and disabled two-phase commit.
[^src-extensions-sqlalchemy-db2]: `src/py/vertebra/extensions/sqlalchemy/dialects/db2/__init__.py` — Self-contained IBM Db2 LUW SQLAlchemy 2.1 dialect.
[^src-extensions-sqlalchemy-sybase]: `src/py/vertebra/extensions/sqlalchemy/dialects/sybase/__init__.py` — Self-contained SAP ASE / Sybase SQLAlchemy 2.1 dialect.
[^src-extensions-sqlalchemy-databricks]: `src/py/vertebra/extensions/sqlalchemy/dialects/databricks/__init__.py` — Self-contained Databricks SQLAlchemy 2.1 dialect.
[^src-extensions-sqlalchemy-oracle]: `src/py/vertebra/extensions/sqlalchemy/dialects/oracle.py` — Oracle dialect version lookup and `cursor.var()` `RETURNING` execution context.
[^src-extensions-sqlalchemy-mssql]: `src/py/vertebra/extensions/sqlalchemy/dialects/mssql.py` — SQL Server dialect version lookup and `OUTPUT` `nextset()` execution context.
[^src-extensions-sqlalchemy-sqlite]: `src/py/vertebra/extensions/sqlalchemy/dialects/sqlite.py` — SQLite `StaticPool` selection, `AUTOCOMMIT` isolation support, and transaction-free `do_ping`.
[^src-extensions-sqlalchemy-postgresql]: `src/py/vertebra/extensions/sqlalchemy/dialects/postgresql.py` — PostgreSQL dialect cast colspecs and base `insert_executemany_returning`.
[^src-extensions-sqlalchemy-alembic-impl]: `src/py/vertebra/extensions/sqlalchemy/alembic/impl.py` — Alembic `DefaultImpl` subclasses and Spanner online DDL batching.
[^src-db-dbapi-sync]: `src/py/vertebra/db/dbapi/_sync.py` — Synchronous PEP 249 module, native cursor handoff, transaction state, and native exception re-exports.
[^src-db-dbapi-async]: `src/py/vertebra/db/dbapi/_async.py` — Asynchronous PEP 249 module, native cursor handoff, and transaction control.
[^src-db-bigquery-driver]: `src/py/vertebra/db/adapters/bigquery/driver.py` — BigQuery session multi-statement transactions (`BEGIN TRANSACTION`/`COMMIT TRANSACTION`/`ROLLBACK TRANSACTION`).
[^src-db-spanner-driver]: `src/py/vertebra/db/adapters/spanner/driver.py` — Spanner interactive `ReadWrite` transactions without nested scopes.
[^src-db-databricks-driver]: `src/py/vertebra/db/adapters/databricks/driver.py` — Databricks Thrift session transactions and stateless REST `NotSupportedError` guard.
