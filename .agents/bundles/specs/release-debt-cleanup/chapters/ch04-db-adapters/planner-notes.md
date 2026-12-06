# Planner Notes: ch04-db-adapters

## Files Written

- `chapters/ch04-db-adapters/spec.md`
- `chapters/ch04-db-adapters/tasks/t01-shared-tls-and-dialer-builder.md`
- `chapters/ch04-db-adapters/tasks/t02-mysql-driver-base.md`
- `chapters/ch04-db-adapters/tasks/t03-mysql-typed-native-client.md`
- `chapters/ch04-db-adapters/tasks/t04-mysql-config-post-init-steps.md`
- `chapters/ch04-db-adapters/tasks/t05-mssql-driver-base-and-typed-client.md`
- `chapters/ch04-db-adapters/tasks/t06-postgres-driver-base.md`
- `chapters/ch04-db-adapters/tasks/t07-postgres-typed-native-client.md`
- `chapters/ch04-db-adapters/tasks/t08-postgres-options-steps.md`
- `chapters/ch04-db-adapters/tasks/t09-postgres-dsn-move.md`
- `chapters/ch04-db-adapters/tasks/t10-oracle-driver-and-pool-base.md`
- `chapters/ch04-db-adapters/tasks/t11-oracle-typed-native-client.md`
- `chapters/ch04-db-adapters/tasks/t12-gcp-shared-helpers.md`
- `chapters/ch04-db-adapters/tasks/t13-bigquery-driver-base.md`
- `chapters/ch04-db-adapters/tasks/t14-spanner-driver-base-and-typed-transactions.md`
- `chapters/ch04-db-adapters/tasks/t15-shared-sql-queue-rows.md`
- `chapters/ch04-db-adapters/tasks/t16-farmhash-module.md`
- `chapters/ch04-db-adapters/tasks/t17-spanner-queue-split.md`
- `chapters/ch04-db-adapters/tasks/t18-duckdb-secret-bound-calls.md`
- `chapters/ch04-db-adapters/tasks/t19-duckdb-driver-base.md`
- `chapters/ch04-db-adapters/tasks/t20-sqlite-driver-base.md`
- `chapters/ch04-db-adapters/tasks/t21-resp-sync-driver-base.md`
- `chapters/ch04-db-adapters/tasks/t22-resp-async-driver-base.md`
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

- t01: One `normalize_tls_profile` and one dialer-aware `build_dialer_driver` in `db/adapters/_config.py`.
- t02: `_MySQLDriverBase` for identical no-I/O MySQL driver members.
- t03: Type the MySQL native client; delete probes and `_ = kwargs`.
- t04: Split `MySQLConfig.__post_init__` into named steps; config coercion stays.
- t05: `_MSSQLDriverBase`, typed MSSQL client, probes and `_ = kwargs` gone.
- t06: `_PostgresDriverBase`; bench before and after.
- t07: Type Postgres native objects; keep only the `in_transaction` probe.
- t08: Break `build_native_client_options` and `_resolve_targets` into per-concern steps.
- t09: Pure move of DSN parsers to `postgres/_dsn.py`.
- t10: `_OracleDriverBase` and `_OraclePoolBase`.
- t11: Type Oracle native objects; drop the always-None TNS encoder probes; extend `oracle_test_doubles.py`.
- t12: `db/adapters/_gcp.py` for shared BigQuery and Spanner hydration, embedding, and tool helpers.
- t13: `_BigQueryDriverBase`.
- t14: `_SpannerDriverBase`, generic `run_in_transaction[T]`, 20 casts gone.
- t15: `db/adapters/_queue_rows.py` for SQL queue row helpers.
- t16: Pure move of FarmHash to `spanner/_farmhash.py`, the single copy ch05 imports.
- t17: Pure move splitting `spanner/queue.py` into `_queue_schema.py`, `_queue_sql.py`, and stores.
- t18: DuckDB secret-aware wrappers bound once in `_bind_client`; bench before and after.
- t19: `_DuckDBDriverBase`.
- t20: `_SQLiteDriverBase`; config coercion stays; bench before and after.
- t21: `db/adapters/_resp_driver.py` base and shared sync bodies for Redis and Valkey.
- t22: Shared async RESP driver bodies.
- t23: `db/adapters/_resp_notify.py` and one channel-type guard helper.
- t24: Private bases for pipeline twins in mysql, mssql, oracle, duckdb, sqlite.
- t25-t28: Audit-and-cut tasks for modules the scout did not reach.
- t29-t30: Swallowed-error, internal `ValueError`/`TypeError`, and docstring audits after logic cuts.
- t31-t33: Layout passes and private mixed-suffix renames.
- t34 (blocked, PA-10): Delete native codec fallbacks in oracle, mssql, postgres, mysql, duckdb.
- t35 (blocked, PA-11): Remove `pgbouncer_mode` and `to_redis_config`.
- t36 (blocked, PA-11): Rename public mixed-suffix methods; the `PostgreSQL*` spelling stays.
- t37 (blocked, PA-31): Let row and notification hydration errors raise.
- t38 (blocked, PA-32): Remove `redis_hash_slot` and `valkey_hash_slot`.
- t39: CHANGELOG, docs, and knowledge chapters.

## Root Spec Issues

- Suggested register row: `valkey/core.py::Resp3Parser` is a public pure-Python parser with no production caller. The chapter lists it as a non-goal until a row exists.
- The scout proposed new shared RESP and queue modules under `db/driver/` and `framework/queues/_sql.py`. Those paths belong to ch03 and ch02, so this chapter places them under `db/adapters/`.
- Root spec section 3 has no ch04 row. The chapter spec section 3 lists ch04's targets, owned by `t39`.

## Open Questions

- Typed-client tasks (`t03`, `t05`, `t07`, `t11`) delete probes on clients passed as `client=` or built by `client_factory=`, because each driver's class docstring names the native client as its backing type. Probes on injected `pool=`/`native_pool=` objects, `token_provider`, user callbacks, and user data stay. If the owner treats `client=` and `client_factory=` as accepting arbitrary objects, those deletes need a register row.
- PA-11 rename targets. `t36` proposes moving token-resolution pairs onto the split drivers, renaming `exec_returning_async` to `exec_returning`, and keeping `load_arrow_*`, and `object_tables` functions. The owner decides.
- Rust FarmHash. FarmHash runs on every Spanner enqueue, and no Rust counterpart exists in `src/rs`. A port would add a function to a native stub (ch09 scope). Recommend a follow-up spec via `/flow:plan`.
- ch05 should import `farm_fingerprint64` from `vertebra.db.adapters.spanner._farmhash`, a private module in another package. If ch05 prefers a public path, it can import from `vertebra.db.adapters.spanner.queue`, which loads the queue store module.
- `make bench-micro` may exceed 60 seconds. It is an extra before-and-after step on `t06`, `t18`, `t19`, and `t20`, outside the fast check.
