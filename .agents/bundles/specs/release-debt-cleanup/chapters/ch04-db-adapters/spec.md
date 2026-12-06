---
type: Chapter
flow_id: release-debt-cleanup
chapter_id: ch04-db-adapters
parent_flow: release-debt-cleanup
title: "Database Adapters"
description: "Share sync and async driver members, merge Redis and Valkey and per-engine helper copies, drop duck probes on native clients, split oversize queue and options modules, and reorder adapter files."
status: stable
state: completed
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
depends_on_chapters:
  - ch03-data-plane
replan_trigger: null
plan_revision: 2
plan_commit: a75234db
current_task: null
last_verified_checkpoint: 5f5ca22b
last_reviewed_commit: 5f5ca22b
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
generated: { by: flow/0.36.0, at: "2026-12-06T02:10:00Z" }
verified: []
tags:
  - cleanup
  - database
  - adapters
  - python
  - deduplication
  - readability
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Parent cleanup spec with R1-R9 and the Owner Approval Register"
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: product-guidelines
    resource: .agents/bundles/product/product-guidelines.md
    title: "Sync and async split naming convention and hot-path rules"
  - id: layout-pattern
    resource: .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
    title: "Python module and class layout rules"
  - id: workflow
    resource: .agents/bundles/knowledge/workflow.md
    title: "Fast Chapter Gate and Makefile targets"
  - id: driver-common
    resource: src/py/vertebra/db/driver/_common.py::CommonDriverMixin
    title: "Shared driver slots, broker lease plan, and default build_*_driver"
  - id: resp-queue
    resource: src/py/vertebra/db/driver/_resp_queue.py::RESPQueueStoreBase
    title: "Existing shared RESP queue store base used by Redis and Valkey"
  - id: vertebra-stub
    resource: src/py/vertebra/_vertebra.pyi
    title: "Core extension stub that declares the probed codec functions"
  - id: spanner-queue
    resource: src/py/vertebra/db/adapters/spanner/queue.py::farm_fingerprint64
    title: "Pure-Python FarmHash and Spanner queue stores"
  - id: sqlspec-spanner-core
    resource: src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py::farmhash_fingerprint64
    title: "Second FarmHash copy consumed by ch05"
---

# Database Adapters (`ch04-db-adapters`)

<!-- truth: start -->
- Scope is `src/py/vertebra/db/adapters/`: 96 files, about 41K lines, 11 engine packages [^scout-db-adapters].
- Each engine gets one private `_base.py` class that holds members with no I/O. `Sync*` and `Async*` drivers inherit it first. No code generation and no thread offload [^root-spec].
- Redis and Valkey share driver and notify bodies through `db/driver/_resp_driver.py` and `db/driver/_resp_notify.py` [^resp-queue].
- Shared cross-engine private helpers live under `db/driver/` (`_gcp.py`, `_queue_rows.py`, `_resp_driver.py`, `_resp_notify.py`, plus `normalize_tls_profile` and `build_dialer_driver` in `_common.py`), keeping `db/adapters/` strictly engine packages; `spanner/_farmhash.py` lives under `db/adapters/spanner/` [^driver-common].
- `spanner/_farmhash.py::farm_fingerprint64` is the single FarmHash implementation. `spanner/queue.py` keeps exporting the name, and ch05 replaces its sqlspec copy with an import [^spanner-queue] [^sqlspec-spanner-core].
- Native clients are typed with their stub classes. Each typed-client task lists its delete sites by symbol; probes on `token_provider`, injected pools, user callbacks, and user data stay. Postgres `in_transaction` keeps its probe because the stub lacks it.
- DuckDB binds secret-aware call wrappers once in `_bind_client`, so the plain path keeps direct native method calls with no added frame.
- All `34` tasks (`t01`–`t39`, including approved PA-10, PA-11, PA-31, and PA-32) are `completed` and reviewed at `5f5ca22b` (`0` blocked, `0` deferred); `postgres/options.py` (1,127 LOC) and `spanner/queue.py` (1,679 LOC) keep explicit pure-move size records in `t09`/`t17` [^root-spec].
- Every task ends with a check under 60 seconds. DuckDB, SQLite, and Postgres driver tasks also run `make bench-micro` before and after.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Adapter code is the largest single block of copied Python in the repository. Sync and async drivers repeat about 935 lines of identical members with no I/O. Redis and Valkey repeat about 400 lines verbatim, and SQL queue helpers, TLS profile checks, and GCP helpers exist in two to four copies [^scout-db-adapters]. This chapter removes those copies, deletes duck probes on our own native clients, splits `spanner/queue.py` and `postgres/options.py`, and reorders every adapter module [^layout-pattern].

The chapter depends on `ch03-data-plane`, which types the broker lease seam and owns `db/driver/` [^root-spec]. `ch05-sqlspec` depends on this chapter for the shared FarmHash module.

### 1.1 Chapter Scope & Deliverables

- Seven new private modules: `db/driver/{_queue_rows,_gcp,_resp_driver,_resp_notify}.py` and `db/adapters/spanner/{_farmhash,_queue_schema,_queue_sql}.py`.
- One `_base.py` per engine for mysql, mssql, postgres, oracle, bigquery, spanner, duckdb, and sqlite.
- `postgres/_dsn.py`, holding the DSN parsers moved out of `postgres/options.py`.
- Concrete `file:line` cuts across Postgres, Spanner, Oracle, and DataFusion modules (`t25`–`t28`), followed by concrete R2 narrowings (`t29`–`t30`).
- Approved public-surface tasks (`t34`–`t38`) serialized on `CHANGELOG.md` ahead of final docs sync (`t39`).

### 1.2 Code Analysis & Seam Summary

| Seam | Today | After this chapter |
| --- | --- | --- |
| Driver twins | `Sync<Engine>Driver` and `Async<Engine>Driver` each copy `__init__`, properties, planners | `_<Engine>DriverBase(CommonDriverMixin[<Engine>Config])` with `__slots__ = ()`, listed first in both bases |
| Redis and Valkey | Parallel `_sync.py`, `_async.py`, `notify.py` | `_resp_driver.py` and `_resp_notify.py` bases; engine modules keep only engine-specific members |
| SQL queue rows | `_parse_headers`, `_to_optional_bytes`, `_to_optional_int`, `_serialize_headers`, `_row_to_reservation`, `_parse_table_identifier` per engine | One copy in `_queue_rows.py` |
| TLS and dialer build | `normalize_tls_profile` x4, dialer-aware `build_*_driver` x3 | `_common.py::normalize_tls_profile` and `_common.py::build_dialer_driver` |
| GCP helpers | `hydrate_query_rows`, embedding `_select`/`_extract_vector`, tool `_leading_verb` copied | One copy in `_gcp.py` |
| Spanner transactions | `run_in_transaction` returns `Any`, 20 `cast()` calls in `spanner/queue.py` | Generic `run_in_transaction[T]`; casts gone |
| Native codec fallbacks | `getattr(_vertebra_mod, "fn", None)` then a Python body | Direct native call (PA-10) [^vertebra-stub] |

### 1.3 Open Decisions

- A Rust FarmHash. It is out of scope here; see Non-Goals and planner notes. PA-11 rename targets are settled in `t36` (`MySQLConfig.parse_dsn_params` -> `parse_dsn_params_sync`, `AsyncOracleDriver.exec_returning_async` -> `exec_returning`; already-compliant mixed methods and `PostgreSQL*` spelling stay).

## 2. Requirements, Concrete Contracts & Architecture

| Req | Chapter rule |
| --- | --- |
| R1 | Delete probes on native clients and stub-declared functions; type `client`, `_client`, and pool fields with stub classes. |
| R2 | Remove or narrow swallowed errors around our own code unless the keep list covers them; public hydration cuts live in `t37` (PA-31). |
| R3 | One copy for twins, Redis and Valkey, queue rows, TLS, dialer build, GCP helpers, and FarmHash. |
| R4 | Delete `_ = kwargs` silencers (no `ARG` rule is enabled) and dead private helpers found by audits. |
| R5 | Public-then-private order in every module and class; pure sync-only/async-only classes use regular unsuffixed names, while mixed classes use `_sync`/`_async` on both variants and remove the unsuffixed name [^product-guidelines]. |
| R6 | Split `spanner/queue.py` and `postgres/options.py`; break up functions over 80 lines the scout lists. |
| R9 | CHANGELOG, `docs/**`, and knowledge chapters follow every moved path and approved removal. |

### 2.1 Shared Base Contract

- Base class: `class _<Engine>DriverBase(CommonDriverMixin[<Engine>Config])` with `__slots__ = ()` in `<engine>/_base.py`.
- Drivers: `class Sync<Engine>Driver(_<Engine>DriverBase, SyncDatabaseDriver[<Engine>Config])` and the async equivalent. MRO resolves members without an extra call frame.
- Only members whose bodies are identical with no `await` and no client call move. Members that differ only by `await` stay in both classes.
- `_resp_driver.py` holds `_RESPDriverBase[ConfigT: BaseRESPConfig]` plus `_SyncRESPDriverBase` and `_AsyncRESPDriverBase` for bodies shared across Redis and Valkey in one mode.

### 2.2 Chapter Keep List

- `suppress(Exception)` inside `except BaseException:` cleanup, as in `postgres/_sync.py::SyncPostgreSQLDriver` close paths.
- `except BaseException` blocks that roll back or evict, then re-raise.
- `isinstance(channels, (str, bytes))` guards in Redis and Valkey notify; deduplicate into one helper and keep the check.
- `postgres/types.py` and `postgres/binds.py` checks on user bind values.
- `datafusion/core.py` `getattr` calls on the third-party `datafusion` module.
- `inspect.isawaitable` on user callbacks and token providers.
- `getattr(<cfg>.token_provider, "invalidate")` in every engine: `token_provider` is a user-supplied config object.
- Probes on injected `pool=` and `native_pool=` objects, including the Postgres `acquire` `ImproperConfigurationError` check and Oracle `acquire_from_pool`/`release_to_pool`.
- Probes on user session callbacks, their results, and user bulk-load data.
- `postgres/core.py::PostgreSQLCore.encode_pgcopy_rows` Python body for `flags != 0` or extension bytes.
- `<engine>/driver.py` re-export modules, the targets of `driver_module`.
- `Sync*`/`Async*` class pairs and `<Engine>Core` static namespaces.
- Exact-type fast paths such as `type(x) is bytes`.
- `int()`, `bool()`, and `str()` coercion of config fields in drivers and `__post_init__`: msgspec does not type-check `Struct` constructor arguments.

### 2.3 Non-Goals / Out-of-Scope

- Sharing members that differ only by `await` (about 3,500 lines). The root spec rejects code generation and thread offload.
- Dropping `**kwargs` from driver methods. `SyncDatabaseDriver.execute` and peers declare it, so removal breaks the interface.
- Merging the identical `release` methods of `postgres/queue.py::SyncPostgresQueueStore` and `oracle/queue.py::SyncOracleQueueStore`. It needs a new base across two store hierarchies.
- `valkey/core.py::Resp3Parser` and its 125-line `_parse_view` stay as a public utility.
- `valkey/config.py::is_valkey_auth_rejection`. It is a public one-line name; keeping it costs nothing.
- A Rust FarmHash. It adds `.pyi` surface in ch09's crates and counts as performance work.
- Editing unrelated pre-existing `db/driver/**` modules beyond adding `normalize_tls_profile`/`build_dialer_driver` to `_common.py`, `framework/**` (ch02), or `extensions/sqlspec/**` (ch05).
- Test layout moves; ch10 owns test files except the edits each task makes to its own tests.

### 2.4 Failure Modes / Invariants

- A twin-base move must not add a call frame on a per-query path. If it would, keep the inline form and record it in the worksheet.
- `farm_fingerprint64` output matches the Google reference vectors in `test_spanner_queue_and_cdc.py`.
- Moves keep every name in each module's `__all__` importable from its current path.
- A new import cycle is solved with a `TYPE_CHECKING` import, never a function-local import.
- `make bench-check` thresholds hold for DuckDB, SQLite, and Postgres tasks; a regression reverts the task and marks it `blocked`.
- The 13-extension stubtest gate stays green; this chapter changes no `.pyi` file.

## 3. Documentation & OKF Knowledge Plan

`[6/6 files documented]`

| Target | Task | Change |
| --- | --- | --- |
| `CHANGELOG.md` | `t34`–`t39` | Serialized PA-10, PA-11, PA-31, and PA-32 entries in `t34`–`t38`; final reconciliation in `t39`. |
| `docs/reference/db.md` | `t39` | Update mkdocstrings paths for renamed or removed names. |
| `docs/usage/databases.md`, `docs/usage/cloud-dialers.md` | `t39` | Follow PA-11 outcomes. |
| `.agents/bundles/knowledge/domains/data/gcp-bigquery-and-spanner-drivers.md` | `t39` | Point at `_gcp.py`, `_farmhash.py`, and the split queue modules. |
| `.agents/bundles/knowledge/domains/data/postgres-native-driver.md` | `t39` | Point at `postgres/_dsn.py` and the option steps. |
| `.agents/bundles/knowledge/domains/data/database-driver-limitations.md` | `t39` | Record mandatory native codecs (PA-10) and the per-engine base. |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| R1 | `t02`, `t05`, `t06`, `t10`, `t18`, `t20`, `t25`–`t30`, `t34` |
| R2 | `t29`, `t30`, `t37` |
| R3 | `t01`, `t02`, `t05`, `t06`, `t10`, `t12`–`t16`, `t18`, `t20`, `t21`, `t23`–`t25`, `t27`, `t28` |
| R4 | `t02`, `t04`–`t06`, `t08`–`t10`, `t12`–`t18`, `t20`, `t21`, `t23`–`t30`, `t35`, `t38` |
| R5 | `t31`, `t32`, `t33`, `t36` |
| R6 | `t04`, `t08`, `t09`, `t16`, `t17` |
| R9 | `t34`–`t39` |

## 5. Implementation Plan

Logic cuts come first, grouped by engine (merging same-engine base and typed-client pairs into single worksheets). Pure moves (`t09`, `t16`, `t17`) follow the logic cuts on the same file. The two R2 error passes (`t29`, `t30`) run after every logic task on their files, then three layout tasks reorder modules and apply private method naming rules (`t31`–`t33`). Approved public-surface tasks (`t34`–`t38`) serialize `CHANGELOG.md` edits into `t39`.

Ready at start: `t01`, `t02`, `t05`, `t06`, `t12`, `t13`, `t14`, `t18`, `t20`, `t21`, `t23`, `t24`, `t25`, `t26`, `t27`.

| Task | Title | Est. LOC | Depends On |
| --- | --- | --- | --- |
| `t01` | Shared TLS profile and dialer driver builder | 160 | — |
| `t02` | MySQL driver base and typed native client | 420 | — |
| `t04` | MySQL config post-init steps | 200 | `t01` |
| `t05` | MSSQL driver base and typed client | 260 | — |
| `t06` | Postgres driver base and typed native client | 440 | — |
| `t08` | Postgres client options steps | 300 | `t01` |
| `t09` | Move Postgres DSN parsers | 420 | `t08` |
| `t10` | Oracle driver and pool base and typed native client | 480 | `t01` |
| `t12` | Shared GCP hydration, embeddings, tools | 200 | — |
| `t13` | BigQuery driver base | 240 | — |
| `t14` | Spanner driver base and typed transactions | 260 | — |
| `t15` | Shared SQL queue row helpers | 220 | `t14` |
| `t16` | Move FarmHash to one module | 200 | `t15` |
| `t17` | Split Spanner queue module | 900 | `t16` |
| `t18` | DuckDB secret-aware bound calls and driver base | 420 | — |
| `t20` | SQLite driver base | 220 | — |
| `t21` | Shared RESP sync and async driver bases | 560 | — |
| `t23` | Shared RESP notify base | 320 | — |
| `t24` | Pipeline twin members | 200 | — |
| `t25` | Cut duplication and probes in Postgres pipeline, events, and notify | 220 | — |
| `t26` | Cut probes, dead helpers, and typing gaps in Postgres arrow, change stream, and types | 140 | — |
| `t27` | Cut twin duplication and broad catch in Spanner transactions, change stream, and mutations | 180 | — |
| `t28` | Cut probes, swallows, and dead helpers in Oracle notify/embeddings and DataFusion | 160 | `t10` |
| `t29` | Narrow exception catches and verify R2 across SQL engines | 90 | `t01`, `t02`, `t04`, `t05`, `t06`, `t09`, `t10`, `t15`, `t24`, `t25`, `t26`, `t28` |
| `t30` | Narrow exception catches and verify R2 across cloud, embedded, and RESP engines | 70 | `t12`, `t13`, `t17`, `t18`, `t20`, `t21`, `t23`, `t24`, `t27`, `t28` |
| `t31` | Layout pass: Postgres, Oracle, shared SQL modules | 180 | `t29` |
| `t32` | Layout pass: MySQL, MSSQL, Redis, Valkey | 200 | `t29`, `t30` |
| `t33` | Layout pass: BigQuery, Spanner, DuckDB, SQLite, DataFusion | 150 | `t30` |
| `t34` | Delete native codec fallbacks (PA-10) | 420 | `t31`, `t32`, `t33` |
| `t35` | Remove `pgbouncer_mode` and `to_redis_config` (PA-11) | 60 | `t34` |
| `t36` | Rename public mixed-suffix methods (PA-11) | 90 | `t35` |
| `t37` | Hydration errors raise (PA-31) | 80 | `t36` |
| `t38` | Remove hash-slot aliases (PA-32) | 40 | `t37` |
| `t39` | Docs, knowledge, and CHANGELOG | 120 | `t31`, `t32`, `t33`, `t38` |

### Shared Helpers and SQL Engines

- [x] [c195d9f9] t01 — Shared TLS profile check and dialer-aware driver builder (tasks/t01-shared-tls-and-dialer-builder.md)
- [x] [355654ea] t02 — MySQL driver base and typed native client (tasks/t02-mysql-driver-base.md)
- [x] [6b4a015f] t04 — Split `MySQLConfig.__post_init__` into named steps (tasks/t04-mysql-config-post-init-steps.md)
- [x] [914c4e34] t05 — MSSQL driver base and typed native client (tasks/t05-mssql-driver-base-and-typed-client.md)
- [x] [251fd6c4] t06 — Postgres driver base and typed native client (tasks/t06-postgres-driver-base.md)
- [x] [36d9e440] t08 — Break `build_native_client_options` into per-concern steps (tasks/t08-postgres-options-steps.md)
- [x] [f33b4366] t09 — Move Postgres DSN parsers to `postgres/_dsn.py` (tasks/t09-postgres-dsn-move.md)
- [x] [320d701c] t10 — Oracle driver and pool base and typed native client (tasks/t10-oracle-driver-and-pool-base.md)

### Cloud Engines and Queues

- [x] [b7e52049] t12 — Shared GCP row hydration, embedding, and tool helpers (tasks/t12-gcp-shared-helpers.md)
- [x] [780a77cf] t13 — BigQuery driver base for members with no I/O (tasks/t13-bigquery-driver-base.md)
- [x] [a79ad71c] t14 — Spanner driver base and generic `run_in_transaction` (tasks/t14-spanner-driver-base-and-typed-transactions.md)
- [x] [54aa8024] t15 — Shared SQL queue row helpers (tasks/t15-shared-sql-queue-rows.md)
- [x] [67a75ed7] t16 — Move FarmHash to `spanner/_farmhash.py` (tasks/t16-farmhash-module.md)
- [x] [e0af6437] t17 — Split `spanner/queue.py` into schema, SQL, and stores (tasks/t17-spanner-queue-split.md)

### Embedded Engines and RESP

- [x] [27332b29] t18 — DuckDB secret-aware bound calls and driver base (tasks/t18-duckdb-secret-bound-calls.md)
- [x] [e5919b2f] t20 — SQLite driver base (tasks/t20-sqlite-driver-base.md)
- [x] [cef19343] t21 — Shared RESP sync and async driver bases (tasks/t21-resp-sync-driver-base.md)
- [x] [3e97c856] t23 — Shared RESP notify base (tasks/t23-resp-shared-notify.md)
- [x] [dc62276f] t24 — Share members with no I/O in pipeline twins (tasks/t24-pipeline-twin-members.md)

### Concrete Cuts, Layout, and Public Changes

- [x] [cca0214d] t25 — Cut duplication and probes in Postgres pipeline, events, and notify (tasks/t25-audit-postgres-pipeline-events-notify.md)
- [x] [061a3bfe] t26 — Cut probes, dead helpers, and typing gaps in Postgres arrow, change stream, and types (tasks/t26-audit-postgres-arrow-change-stream-types.md)
- [x] [f891b9f3] t27 — Cut twin duplication and broad catch in Spanner transactions, change stream, and mutations (tasks/t27-audit-spanner-transactions-change-stream.md)
- [x] [22e46526] t28 — Cut probes, swallows, and dead helpers in Oracle notify/embeddings and DataFusion (tasks/t28-audit-oracle-bigquery-datafusion.md)
- [x] [4d3ea0d7] t29 — Narrow exception catches and verify R2 across SQL engines (tasks/t29-error-audit-sql-engines.md)
- [x] [6925e5fc] t30 — Narrow exception catches and verify R2 across cloud, embedded, and RESP engines (tasks/t30-error-audit-other-engines.md)
- [x] [04f54a41] t31 — Layout pass for Postgres, Oracle, and shared SQL modules (tasks/t31-layout-postgres-oracle.md)
- [x] [94b08b96] t32 — Layout pass for MySQL, MSSQL, Redis, and Valkey (tasks/t32-layout-mysql-mssql-resp.md)
- [x] [78e7e1b1] t33 — Layout pass for BigQuery, Spanner, DuckDB, SQLite, and DataFusion (tasks/t33-layout-cloud-embedded.md)
- [x] [45e6e825] t34 — Delete native codec fallbacks behind `_vertebra` probes (tasks/t34-pa10-delete-native-fallbacks.md)
- [x] [a39ac86d] t35 — Remove `pgbouncer_mode` and `to_redis_config` aliases (tasks/t35-pa11-remove-aliases.md)
- [x] [a3bd13d3] t36 — Rename public mixed-suffix methods (tasks/t36-pa11-rename-mixed-suffix.md)
- [x] [b54ed2dc] t37 — Let row and notification hydration errors raise (tasks/t37-hydration-errors-raise.md)
- [x] [1bb519ad] t38 — Remove `redis_hash_slot` and `valkey_hash_slot` aliases (tasks/t38-remove-hash-slot-aliases.md)
- [x] [d1f19e7e] t39 — Update docs, knowledge chapters, and CHANGELOG (tasks/t39-docs-and-changelog.md)

### Fast Chapter Gate (`< 60s`)

```bash
make lint-py
uv run --no-sync pytest src/py/tests/unit/db/test_db_unified_driver_contracts.py src/py/tests/unit/db/test_mysql_driver.py src/py/tests/unit/db/test_mssql_driver.py src/py/tests/unit/db/test_duckdb_driver.py src/py/tests/unit/db/test_sqlite_driver.py src/py/tests/unit/db/test_redis_valkey_driver.py src/py/tests/unit/db/test_spanner_queue_and_cdc.py -q --tb=short
```

Each worksheet names its own narrower check. Full suites run at `/flow:finish` [^workflow].

## 6. Current State & Remaining Plan Snapshot

- **Status / State:** `stable` / `completed` (`planning_status: complete`, `plan_revision: 2`, `plan_commit: a75234db`).
- **Depends On:** `ch03-data-plane`.
- **Completed Tasks:** `34` of `34` (`0` blocked, `0` deferred).
- **Current Task:** none.
- **Last Reviewed Commit:** `5f5ca22b` (dual correctness and quality review remediated).

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup spec with R1-R9 and the Owner Approval Register.
[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^product-guidelines]: `.agents/bundles/product/product-guidelines.md` — Sync and async split naming convention and hot-path rules.
[^layout-pattern]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Python module and class layout rules.
[^workflow]: `.agents/bundles/knowledge/workflow.md` — Fast Chapter Gate and Makefile targets.
[^driver-common]: `src/py/vertebra/db/driver/_common.py::CommonDriverMixin` — Shared driver slots, broker lease plan, and default build_*_driver.
[^resp-queue]: `src/py/vertebra/db/driver/_resp_queue.py::RESPQueueStoreBase` — Existing shared RESP queue store base used by Redis and Valkey.
[^vertebra-stub]: `src/py/vertebra/_vertebra.pyi` — Core extension stub that declares the probed codec functions.
[^spanner-queue]: `src/py/vertebra/db/adapters/spanner/queue.py::farm_fingerprint64` — Pure-Python FarmHash and Spanner queue stores.
[^sqlspec-spanner-core]: `src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py::farmhash_fingerprint64` — Second FarmHash copy consumed by ch05.
