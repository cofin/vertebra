# Planner Notes: ch05-sqlspec

## Files Written

- `chapters/ch05-sqlspec/spec.md`
- `chapters/ch05-sqlspec/tasks/t01-share-adk-module-helpers.md`
- `chapters/ch05-sqlspec/tasks/t02-type-adk-template-hooks.md`
- `chapters/ch05-sqlspec/tasks/t03-hoist-session-orchestration-postgres-sqlite.md`
- `chapters/ch05-sqlspec/tasks/t04-hoist-session-orchestration-mysql-mssql-duckdb.md`
- `chapters/ch05-sqlspec/tasks/t05-hoist-session-orchestration-oracle-bigquery-spanner.md`
- `chapters/ch05-sqlspec/tasks/t06-share-adk-base-store-members.md`
- `chapters/ch05-sqlspec/tasks/t07-share-adk-twin-members-postgres-sqlite.md`
- `chapters/ch05-sqlspec/tasks/t08-share-adk-twin-members-mysql-mssql.md`
- `chapters/ch05-sqlspec/tasks/t09-share-adk-twin-members-duckdb-oracle.md`
- `chapters/ch05-sqlspec/tasks/t10-share-adk-twin-members-bigquery-spanner.md`
- `chapters/ch05-sqlspec/tasks/t11-adk-missing-table-helper.md`
- `chapters/ch05-sqlspec/tasks/t13-typed-connection-contexts.md`
- `chapters/ch05-sqlspec/tasks/t14-config-shared-members-sqlite-duckdb-mysql-mssql.md`
- `chapters/ch05-sqlspec/tasks/t15-config-shared-members-postgres-oracle-bigquery-spanner.md`
- `chapters/ch05-sqlspec/tasks/t16-shared-broker-lease-helpers.md`
- `chapters/ch05-sqlspec/tasks/t17-provider-sync-async-split.md`
- `chapters/ch05-sqlspec/tasks/t18-lazy-exports-plumbing.md`
- `chapters/ch05-sqlspec/tasks/t19-single-farmhash.md`
- `chapters/ch05-sqlspec/tasks/t20-audit-top-level-modules.md`
- `chapters/ch05-sqlspec/tasks/t21-audit-engine-modules-postgres-oracle-mysql-mssql.md`
- `chapters/ch05-sqlspec/tasks/t22-audit-engine-modules-sqlite-duckdb-bigquery-spanner.md`
- `chapters/ch05-sqlspec/tasks/t23-split-adk-base-package.md`
- `chapters/ch05-sqlspec/tasks/t24-split-engine-adk-postgres-sqlite-mysql-mssql.md`
- `chapters/ch05-sqlspec/tasks/t25-split-engine-adk-duckdb-oracle-bigquery-spanner.md`
- `chapters/ch05-sqlspec/tasks/t26-split-driver-package.md`
- `chapters/ch05-sqlspec/tasks/t27-split-provider-package.md`
- `chapters/ch05-sqlspec/tasks/t28-layout-top-level-modules.md`
- `chapters/ch05-sqlspec/tasks/t29-layout-adapter-modules.md`
- `chapters/ch05-sqlspec/tasks/t30-docs-and-changelog.md`
- `chapters/ch05-sqlspec/tasks/t31-narrow-provider-upstream.md`
- `chapters/ch05-sqlspec/tasks/t32-strict-cleanup-every-engine.md`
- `chapters/ch05-sqlspec/tasks/t33-drop-root-adapter-reexports.md`
- `chapters/ch05-sqlspec/tasks/t34-pa09-type-lease-helpers.md`

## Task Summaries

- t01: One ADK settings, codec, JSON-dict, embedding, UTC, and bind helper in `_adk.py`; delete per-engine copies (findings 3, 5).
- t02: Typed ADK hook methods replace `Any` declarations and casts; `_include_ref_cols_kwarg` removed (finding 4).
- t03: Session template operations in `_adk.py`; Postgres and SQLite move onto them; exception messages stay byte-identical (finding 2).
- t04: MySQL, MSSQL, DuckDB move onto the session template (finding 2).
- t05: Oracle, BigQuery, Spanner move onto the session template where hooks fit; keep reasons recorded otherwise (finding 2).
- t06: Per-kind core bases in `_adk.py` hold no-I/O members of the Adapter and Cloud twins (finding 1).
- t07-t10: Per-engine ADK twins keep only I/O methods, two engines per task (finding 1).
- t11: One sync and one async missing-table decorator for ADK stores; `_litestar.py` stays inline (finding 15).
- t13: Delete the never-set `_prefer_row_arrow_fallback` flag in `_driver.py` (finding 10), make the four context bases generic, delete pass-through overrides, and merge the MySQL/MSSQL rollback and reset helpers while keeping custom `connection_type` probes and fallbacks (finding 7). Hot path.
- t14-t15: Per-engine config mixins hold no-I/O members; Spanner long function split (finding 8, section 3).
- t16: `_leases.py` shared by `provider.py` and `proxy.py`, keeping every probe (finding 11).
- t17: Provider I/O methods move to `SQLSpecSyncProvider` and `SQLSpecAsyncProvider`; request handlers split per operation (finding 12, equivalent part).
- t18: `lazy_exports` in ten `__init__.py` files with every name kept (finding 13, PA-14 declined).
- t19: SQLSpec Spanner core imports `farm_fingerprint64` from `vertebra.db.adapters.spanner._farmhash`; copy deleted; `farmhash_fingerprint64` stays in `core.py::__all__` as that import (finding 14).
- t20: Targeted R1/R2/R4 cuts in `plugin.py` and `events.py` (`storage.py` and `_reconcile.py` audited clean).
- t21: Targeted R1-R5 cuts in `mssql/core.py` (split 174L `build_connection_config`), `postgres/events.py`, and `oracle/events.py` (remaining 13 Postgres/Oracle/MySQL/MSSQL engine modules audited clean).
- t22: Targeted R1-R5 cuts in `bigquery/{core,driver}.py`, `spanner/{driver,events,core}.py`, `duckdb/{driver,core}.py`, and `_driver.py` (`_arrow_cursor_to_pyarrow` hoisted; remaining 9 SQLite/DuckDB/BigQuery/Spanner modules audited clean).
- t23-t27: Pure-move package splits of `_adk.py`, engine `adk.py` files, `_driver.py`, and `provider.py`.
- t28-t29: Layout pass on top-level and adapter modules (finding 16); `t29` runs after `t18` to avoid `adapters/<engine>/__init__.py` overlap.
- t30: Docs reference paths, knowledge chapter, and CHANGELOG.
- t31 (pending, PA-12 approved): Narrow provider `upstream=` to SQLSpec configs and drivers.
- t32 (pending, PA-13 approved): Strict cleanup on every engine; `_strict_cleanup` removed (finding 9).
- t33 (deferred, PA-14 declined): Drop root adapter re-exports. Deferred by user decision; root adapter re-exports stay.
- t34 (pending, PA-09 approved): Type `_leases.py` with the ch03 lease protocols and delete the broker probes; depends on ch03 `t26`.

## Root Spec Issues

- PA-09 lists only ch03 as its owner. ch05 `t34` also applies it to `extensions/sqlspec/_leases.py`; the register row's chapter column could name ch05 too.
- PA-14's "Decline" outcome turns t33 into `deferred` with `deferred_by: "user"`. The plumbing work (t18) does not depend on the row.
- At `83450587`, 18 of 1,814 chapter tests fail. The cause is stale native extensions (`token_cache`, `tls_profile`, `kms_key_name` keyword arguments). Run `make dev` before recording baselines.

## Kept Engine Session Methods (t05)

- `SpannerSyncADKStore.get_session` and `SpannerAsyncADKStore.get_session`: Spanner requires a `ReadWrite` transaction (`provide_session(transaction=True)`) for the renewal `UPDATE` followed by a lock-free `ReadOnly` snapshot (`_provide_replica_session(primary=renew_for is not None, transaction=False, read_only=True)`) for the `SELECT`. Running the renewal `UPDATE` on a read-only session raises `ImproperConfigurationError`, and opening two separate session modes would require a Spanner-only branch or flag in `_adk/session.py`.
- `SpannerSyncADKStore.append_event_and_update_state` and `SpannerAsyncADKStore.append_event_and_update_state`: Spanner's `ReadWrite` transaction executes `SELECT` first to confirm session existence and read `create_time` before issuing DML writes (`UPDATE` session state, `INSERT` event, scoped state upserts), then synthesizes the returned `StoredSession` from `existing_row["create_time"]` and client UTC `now` instead of running a post-write re-select or `RETURNING` clause. Hoisting this select-before-write plus synthesize sequence would require a Spanner-only plan variant or conditional branch in `_adk/session.py`.
- Oracle and BigQuery hoisted all five session operations (`create_session`, `get_session`, `append_event_and_update_state`, `get_app_state`, `get_user_state`) onto the shared `_adk/session.py` template methods without flags.
- Non-t05 engine-specific session-store methods remain explicit for protocol/SQL reasons: `Oracle*ADKStore.create_tables` (single storage-mode probe across all 5 DDL statements), `BigQuery*ADKStore.create_tables` / `Spanner*ADKStore.create_tables` (per-statement `driver.execute(ddl)`; Spanner requires `transaction=False`), `Spanner*ADKStore.append_event` (direct `INSERT` in ReadWrite transaction without rollback/rows_affected check), and `BigQuery*ADKStore.get_events` / `Spanner*ADKStore.get_events` (`limit` validation and `ORDER BY timestamp ASC LIMIT @limit`).
