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
- `chapters/ch05-sqlspec/tasks/t12-direct-native-transaction-calls.md`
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
- t12: Delete the never-set `_prefer_row_arrow_fallback` flag (finding 10). Connection probes stay because documented adapter configs accept custom `connection_type` classes. Hot path.
- t13: Generic connection contexts; delete pass-through overrides; one MySQL/MSSQL rollback and reset helper pair that keeps today's probes and fallbacks (finding 7).
- t14-t15: Per-engine config mixins hold no-I/O members; Spanner long function split (finding 8, section 3).
- t16: `_leases.py` shared by `provider.py` and `proxy.py`, keeping every probe (finding 11).
- t17: Provider I/O methods move to `SQLSpecSyncProvider` and `SQLSpecAsyncProvider`; request handlers split per operation (finding 12, equivalent part).
- t18: `lazy_exports` in ten `__init__.py` files with every name kept (finding 13, PA-14 decline path).
- t19: SQLSpec Spanner core imports `farm_fingerprint64` from `vertebra.db.adapters.spanner._farmhash`; copy deleted; `farmhash_fingerprint64` stays in `core.py::__all__` as that import (finding 14).
- t20-t22: Line-by-line R1-R4 audits of modules the scout covered only by counts; MSSQL core long function split.
- t23-t27: Pure-move package splits of `_adk.py`, engine `adk.py` files, `_driver.py`, and `provider.py`.
- t28-t29: Layout pass on top-level and adapter modules (finding 16).
- t30: Docs reference paths, knowledge chapter, and CHANGELOG.
- t31 (blocked, PA-12): Narrow provider `upstream=` to SQLSpec configs and drivers.
- t32 (blocked, PA-13): Strict cleanup on every engine; `_strict_cleanup` removed (finding 9).
- t33 (blocked, PA-14): Drop root adapter re-exports. Recommendation is decline, which turns it `deferred`.
- t34 (blocked, PA-09): Type `_leases.py` with the ch03 lease protocols and delete the broker probes; depends on ch03 `t26`.

## Root Spec Issues

- PA-09 lists only ch03 as its owner. ch05 `t34` also applies it to `extensions/sqlspec/_leases.py`; the register row's chapter column could name ch05 too.
- PA-14's "Decline" outcome turns t33 into `deferred` with `deferred_by: "user"`. The plumbing work (t18) does not depend on the row.
- At `83450587`, 18 of 1,814 chapter tests fail. The cause is stale native extensions (`token_cache`, `tls_profile`, `kms_key_name` keyword arguments). Run `make dev` before recording baselines.

## Open Questions

- t05 may leave BigQuery and Spanner session methods explicit if their mutation model needs flags. Keep reasons go in this file under t05.
