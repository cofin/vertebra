# Planner Notes: ch04-db-adapters

## Files Written

- `chapters/ch04-db-adapters/spec.md`
- `chapters/ch04-db-adapters/tasks/t01-shared-tls-and-dialer-builder.md`
- `chapters/ch04-db-adapters/tasks/t02-mysql-driver-base.md`
- `chapters/ch04-db-adapters/tasks/t04-mysql-config-post-init-steps.md`
- `chapters/ch04-db-adapters/tasks/t05-mssql-driver-base-and-typed-client.md`
- `chapters/ch04-db-adapters/tasks/t06-postgres-driver-base.md`
- `chapters/ch04-db-adapters/tasks/t08-postgres-options-steps.md`
- `chapters/ch04-db-adapters/tasks/t09-postgres-dsn-move.md`
- `chapters/ch04-db-adapters/tasks/t10-oracle-driver-and-pool-base.md`
- `chapters/ch04-db-adapters/tasks/t12-gcp-shared-helpers.md`
- `chapters/ch04-db-adapters/tasks/t13-bigquery-driver-base.md`
- `chapters/ch04-db-adapters/tasks/t14-spanner-driver-base-and-typed-transactions.md`
- `chapters/ch04-db-adapters/tasks/t15-shared-sql-queue-rows.md`
- `chapters/ch04-db-adapters/tasks/t16-farmhash-module.md`
- `chapters/ch04-db-adapters/tasks/t17-spanner-queue-split.md`
- `chapters/ch04-db-adapters/tasks/t18-duckdb-secret-bound-calls.md`
- `chapters/ch04-db-adapters/tasks/t20-sqlite-driver-base.md`
- `chapters/ch04-db-adapters/tasks/t21-resp-sync-driver-base.md`
- `chapters/ch04-db-adapters/tasks/t23-resp-shared-notify.md`
- `chapters/ch04-db-adapters/tasks/t24-pipeline-twin-members.md`
- `chapters/ch04-db-adapters/tasks/t25-audit-postgres-pipeline-events-notify.md`
- `chapters/ch04-db-adapters/tasks/t26-audit-postgres-arrow-change-stream-types.md`
- `chapters/ch04-db-adapters/tasks/t27-audit-spanner-transactions-change-stream.md`
- `chapters/ch04-db-adapters/tasks/t28-audit-oracle-bigquery-datafusion.md`
- `chapters/ch04-db-adapters/tasks/t29-error-audit-sql-engines.md`
- `chapters/ch04-db-adapters/tasks/t30-error-audit-other-engines.md`
- `chapters/ch04-db-adapters/tasks/t31-layout-postgres-oracle.md`
- `chapters/ch04-db-adapters/tasks/t32-layout-mysql-mssql-resp.md`
- `chapters/ch04-db-adapters/tasks/t33-layout-cloud-embedded.md`
- `chapters/ch04-db-adapters/tasks/t34-pa10-delete-native-fallbacks.md`
- `chapters/ch04-db-adapters/tasks/t35-pa11-remove-aliases.md`
- `chapters/ch04-db-adapters/tasks/t36-pa11-rename-mixed-suffix.md`
- `chapters/ch04-db-adapters/tasks/t37-hydration-errors-raise.md`
- `chapters/ch04-db-adapters/tasks/t38-remove-hash-slot-aliases.md`
- `chapters/ch04-db-adapters/tasks/t39-docs-and-changelog.md`

## Task Summaries

- `t01`: One `normalize_tls_profile` and one dialer-aware `build_dialer_driver` in `db/adapters/_config.py`.
- `t02`: `_MySQLDriverBase` for identical no-I/O members plus typed `SyncMySQLClient`/`AsyncMySQLClient`, probe removal, and `_ = kwargs` cleanup.
- `t04`: Split `MySQLConfig.__post_init__` into named steps; config coercion stays.
- `t05`: `_MSSQLDriverBase`, typed MSSQL client, probes and `_ = kwargs` gone.
- `t06`: `_PostgresDriverBase`, deduplication of `SyncPostgreSQLDriver._open_direct_async_client` (`_sync.py:929-1062` vs `_async.py:980-1060`), typed Postgres native objects (keeping `in_transaction` probe); bench before and after.
- `t08`: Break `build_native_client_options` and `_resolve_targets` into per-concern steps.
- `t09`: Pure move of DSN parsers to `postgres/_dsn.py`.
- `t10`: `_OracleDriverBase` and `_OraclePoolBase`, typed Oracle native objects, always-None TNS encoder probes dropped in `oracle/core.py`, `oracle_test_doubles.py` updated (depends on `t01`).
- `t12`: `db/adapters/_gcp.py` for shared BigQuery and Spanner hydration, embedding, and tool helpers.
- `t13`: `_BigQueryDriverBase`.
- `t14`: `_SpannerDriverBase`, generic `run_in_transaction[T]`, 20 casts gone.
- `t15`: `db/adapters/_queue_rows.py` for SQL queue row helpers.
- `t16`: Pure move of FarmHash to `spanner/_farmhash.py`, the single copy ch05 imports.
- `t17`: Pure move splitting `spanner/queue.py` into `_queue_schema.py`, `_queue_sql.py`, and stores.
- `t18`: DuckDB secret-aware wrappers bound once in `_bind_client` plus `_DuckDBDriverBase`; bench before and after.
- `t20`: `_SQLiteDriverBase`; config coercion stays; bench before and after.
- `t21`: `db/adapters/_resp_driver.py` with `_RESPDriverBase`, `_SyncRESPDriverBase`, and `_AsyncRESPDriverBase` across all four Redis and Valkey drivers.
- `t23`: `db/adapters/_resp_notify.py` and one channel-type guard helper.
- `t24`: Private bases for pipeline twins in mysql, mssql, oracle, duckdb, sqlite.
- `t25`–`t28`: Concrete `file:line` cuts across Postgres pipeline/events/notify/arrow/change_stream/types, Spanner transactions/change_stream/mutations, Oracle notify/embeddings, and DataFusion (`bigquery/object_tables.py` audited clean and excluded).
- `t29`–`t30`: Concrete R2 exception narrowings across SQL and other engines (`postgres/options.py`, `oracle/{config,core}.py`, `mysql/_{sync,async}.py`, `bigquery/_{sync,async}.py`, `duckdb/_async.py`, `_resp_notify.py`) plus keep-list verification.
- `t31`–`t33`: Layout passes and collision-free private method naming (`_ensure_pool` -> `_ensure_pool_sync`, `_get_client` -> `_get_client_sync`, keeping `_publish_notification_sync` on mixed `SyncPostgreSQLDriver`, dropping suffixes on 14 pure sync-only/async-only private methods).
- `t34` (approved, PA-10): Delete native codec fallbacks in oracle, mssql, postgres, mysql, duckdb.
- `t35` (approved, PA-11): Remove `pgbouncer_mode` (including `db/dbapi/_sync.py:78`) and `to_redis_config`.
- `t36` (approved, PA-11): Rename `MySQLConfig.parse_dsn_params` -> `parse_dsn_params_sync` and `AsyncOracleDriver.exec_returning_async` -> `exec_returning`; keep already-compliant mixed methods and `PostgreSQL*` spelling.
- `t37` (approved, PA-31): Let row and notification hydration errors raise.
- `t38` (approved, PA-32): Remove `redis_hash_slot` and `valkey_hash_slot` aliases from `db/adapters/{redis,valkey}` and `docs/` (native extensions and `db/driver/_resp.py` keep them).
- `t39`: Final docs, knowledge chapters, `CHANGELOG.md` reconciliation, and removed-symbol grep gate after `t31`–`t38` (serialized `t34 -> t35 -> t36 -> t37 -> t38 -> t39`).

## Root Spec Issues

- `valkey/core.py::Resp3Parser` stays as a public utility; no register row is needed.
- New shared RESP and queue modules live under `db/adapters/` (`_config.py`, `_queue_rows.py`, `_gcp.py`, `_resp_driver.py`, `_resp_notify.py`) because `db/driver/` belongs to ch03 and `framework/` belongs to ch02.
- All `34` tasks are `pending` (`0` blocked, `0` deferred) at `plan_revision: 2` (`plan_commit: a75234db`).

## Open Questions

- Rust FarmHash: FarmHash runs on every Spanner enqueue, and no Rust counterpart exists in `src/rs`. A port adds a function to a native stub (ch09 scope); track as a follow-up spec via `/flow:plan`.
- `ch05` imports `farm_fingerprint64` from `vertebra.db.adapters.spanner._farmhash` (or `vertebra.db.adapters.spanner.queue` if a public path is preferred).
- `make bench-micro` is run before and after on `t06`, `t18`, and `t20`, outside the `< 60s` fast check.
