---
type: Chapter
flow_id: release-debt-cleanup
chapter_id: ch05-sqlspec
parent_flow: release-debt-cleanup
title: "SQLSpec Extension"
description: "Remove ADK and config twin duplication, per-engine session copies, native-driver probing, hand-rolled lazy exports, and a duplicate FarmHash from src/py/vertebra/extensions/sqlspec/, then split and reorder its largest files."
status: stable
state: completed
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
depends_on_chapters:
  - ch03-data-plane
  - ch04-db-adapters
replan_trigger: null
plan_revision: 2
plan_commit: a75234db
state_revision: 3
current_task: null
last_verified_checkpoint: 234bd468
last_reviewed_commit: 234bd468
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T23:05:00Z"
generated: { by: flow/0.36.0, at: "2026-12-06T02:10:00Z" }
verified:
  - by: agent:flow-completion
    at: "2026-12-06T23:05:00Z"
    commit: 234bd468
tags:
  - sqlspec
  - adk
  - cleanup
  - duplication
  - sync-async
  - layout
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification, and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md
    title: "Scout audit: SQLSpec Extension"
  - id: adk-base
    resource: src/py/vertebra/extensions/sqlspec/_adk/__init__.py
    title: "Shared ADK store bases and helpers"
  - id: driver-base
    resource: src/py/vertebra/extensions/sqlspec/_driver/__init__.py
    title: "Driver bases, connection contexts, and adapter configs"
  - id: provider
    resource: src/py/vertebra/extensions/sqlspec/provider/__init__.py
    title: "Broker-side SQLSpec provider"
  - id: proxy
    resource: src/py/vertebra/extensions/sqlspec/proxy.py
    title: "Worker-side proxy drivers and chunk row sources"
  - id: module-loader
    resource: src/py/vertebra/utils/module_loader.py
    title: "lazy_exports helper"
  - id: spanner-queue
    resource: src/py/vertebra/db/adapters/spanner/_farmhash.py
    title: "Spanner queue store holding the FarmHash implementation ch04 keeps"
  - id: broker-transport
    resource: src/py/vertebra/extensions/broker/transport.py
    title: "Broker lease source protocols typed by ch03"
  - id: layout-pattern
    resource: .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
    title: "Python module and class layout rules"
  - id: ext-docs
    resource: docs/reference/extensions.md
    title: "Extensions API reference"
  - id: sqlspec-knowledge
    resource: .agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md
    title: "SQLSpec, Alchemy, and dialects knowledge chapter"
---

# SQLSpec Extension (`ch05-sqlspec`)

<!-- truth: start -->
- Scope is `src/py/vertebra/extensions/sqlspec/` across eight engines (BigQuery, DuckDB, MSSQL, MySQL, Oracle, Postgres, Spanner, SQLite) [^scout].
- Sync/Async ADK and config twins share no-I/O cores (`_ADK*Core`, per-engine SQL and config mixins); Sync and Async classes hold only I/O methods [^root-spec].
- The five ADK session operations live once in `_adk/session.py` (`AdapterSyncADKStore`/`AdapterAsyncADKStore`), with engine SQL hooks and missing-table decorators in `_adk/_exec.py`; Spanner keeps `get_session` and `append_event_and_update_state` explicit for ReadWrite/ReadOnly split and select-before-write mutation semantics [^adk-base].
- Engine SQL and DDL text stays engine-specific; `adapters/<engine>/litestar.py` and `reconcile.py` stay thin [^scout].
- `self.connection` in `_driver/` keeps probes guarding custom `connection_type` classes on documented adapter configs, while strict rollback/reset/release cleanup propagates across all eight engines [^driver-base].
- Broker lease handling lives once in `_leases.py` typed to `SyncBrokerLeaseSource`/`AsyncBrokerLeaseSource`, validated at `Proxy*Config` and `SQLSpec*Provider` construction (PA-09), and `provider/` accepts only SQLSpec configs and drivers (PA-12) [^broker-transport].
- All ten SQLSpec `__init__.py` packages use `lazy_exports` with literal `__all__`; root adapter re-exports remain intact (`t33`, PA-14 deferred) [^module-loader].
- SQLSpec Spanner core imports `farm_fingerprint64` from `vertebra.db.adapters.spanner._farmhash` and keeps `farmhash_fingerprint64` in `__all__` [^spanner-queue].
- `_adk/`, engine `adapters/*/adk/`, `_driver/`, and `provider/` (`_base.py`, `_sync.py`, `_async.py`, `arrow.py`, `rpc.py`) are split packages with all documented `docs/reference/extensions.md` paths preserved [^ext-docs].
- All 32 active tasks (including PA-09, PA-12, PA-13) are `completed` and reviewed at `234bd468`; `t33` (PA-14) is `deferred` by user decision [^root-spec].
<!-- truth: end -->

## 1. Specification, Context & Provenance

The SQLSpec extension adapts eight engines (BigQuery, DuckDB, MSSQL, MySQL, Oracle, Postgres, Spanner, SQLite) to SQLSpec drivers, ADK stores, Litestar stores, and the broker proxy. Agents added each engine by copying the last one. The result is twin classes, eight copies of the same helper, and five 2,000-line files [^scout].

This chapter depends on `ch03-data-plane`, which types the broker lease seam, and on `ch04-db-adapters`, which leaves one FarmHash and the adapter drivers that SQLSpec wraps [^root-spec].

### 1.1 Chapter Scope & Deliverables

- One ADK helper set, typed hooks, and template session operations in `_adk.py`.
- ADK and config twins reduced to I/O-only Sync and Async classes.
- Generic connection contexts and one cleanup helper pair; the dead Arrow fallback flag removed.
- `_leases.py` shared by `provider.py` and `proxy.py`; provider I/O on the Sync and Async classes.
- `lazy_exports` in ten packages; one FarmHash.
- Package splits for `_adk.py`, eight engine `adk.py` files, `_driver.py`, and `provider.py`, then a layout pass.

### 1.2 Code Analysis & Seam Summary

| Area | Seam | Finding |
| --- | --- | --- |
| ADK helpers | `_adk.py::adk_settings`, `::resolve_json_codecs`, `::exec_adk_sync` | 7 settings copies under four names, 5 codec copies, 8 near-identical exec/select wrappers |
| ADK hooks | `_adk.py::AdapterSyncADKArtifactStore` | 80 `Any` hook declarations, `_include_ref_cols_kwarg` flag |
| ADK sessions | `_adk.py::AdapterSyncADKStore` | 16 hand-written copies of each session operation, 2,142 lines |
| ADK twins | `adapters/<engine>/adk.py` | 3,188 identical lines across 28 class pairs |
| Connection probes | `_driver.py::BaseSyncDriver.begin`, `adapters/mysql/_typing.py` | 198 `getattr`/`hasattr` probes on `connection_type` instances, which may be user classes |
| Cleanup regimes | `_driver.py::_AdapterSyncConnectionContext` | `_strict_cleanup` true on three engines only |
| Dead flag | `_driver.py::BaseSyncDriver` | `_prefer_row_arrow_fallback` never set |
| Config twins | `adapters/<engine>/config.py` | 8 pairs, about 1,227 identical lines |
| Broker leases | `provider.py`, `proxy.py` | 4 copies of acquire, quarantine, release |
| Provider | `provider.py::_BaseSQLSpecProvider` | 1,912-line class with 49 sync/async method pairs and `upstream: Any` |
| Exports | ten `__init__.py` files | Hand-rolled `__getattr__`, 2,625 lines |
| FarmHash | `adapters/spanner/core.py::farmhash_fingerprint64` | Copy of `vertebra/db/adapters/spanner/queue.py::farm_fingerprint64` |

### 1.3 Baseline Test State

The chapter test set runs in about 25 seconds. At `83450587` it reports 18 failures, all `TypeError` from stale native extensions (`token_cache`, `tls_profile`, `kms_key_name` keyword arguments). Run `make dev` before the first task so the baseline is green.

## 2. Requirements, Concrete Contracts & Architecture

This chapter applies root requirements R1 to R6 and R9 [^root-spec]. The table maps scout findings to tasks.

| Scout finding | Class | Tasks |
| --- | --- | --- |
| 1 ADK twins | `equivalent` | t06-t10 |
| 2 Session orchestration copies | `equivalent` (messages byte-identical) | t03-t05 |
| 3 ADK settings and codec copies | `equivalent` | t01 |
| 4 `Any` hooks and casts | `equivalent` | t02 |
| 5 Exec/select wrappers | `equivalent` | t01 |
| 6 Connection probes | Kept: they guard custom `connection_type` classes on documented adapter configs | none |
| 7 Context pass-throughs and helper quartets | `equivalent` | t13 |
| 8 Config twins | `equivalent` | t14, t15 |
| 9 Two cleanup regimes | `behavior_change`, public (PA-13) | t32 |
| 10 Dead `_prefer_row_arrow_fallback` | `equivalent` | t13 |
| 11 Lease copies | `equivalent` consolidation; probe removal is PA-09 | t16, t34 |
| 12 Provider class and `upstream: Any` | `equivalent` split; narrowing is PA-12 | t17, t31 |
| 13 Hand-rolled lazy exports | `equivalent`; dropping root names is PA-14 (deferred) | t18, t33 |
| 14 FarmHash copy | `equivalent` | t19 |
| 15 Missing-table handler copies | `equivalent` | t11 |
| 16 Layout | `equivalent` | t28, t29 |
| Section 3 splits and long functions | `equivalent` | t15, t17, t21, t22, t23-t27 |
| Evidence limits (concrete R1-R5 cuts) | `equivalent` | t20-t22 |

### 2.1 Shared Contracts

- **Twin rule.** Statement plans, DDL builders, row decoders, settings, and argument checks go on a shared base. Methods that open sessions, execute, commit, or await stay on the Sync or Async class.
- **ADK session template.** `AdapterSyncADKStore` and `AdapterAsyncADKStore` own `create_session`, `get_session`, `append_event_and_update_state`, `get_app_state`, and `get_user_state`. Engines override a begin-write hook, a statement hook, and a timestamp hook. Exception types stay.
- **Connection calls.** SQLSpec driver and context code keeps its probes on `self.connection`, because `connection_type` on a documented adapter config may be a user class.
- **Lease seam.** `_leases.py` keeps today's broker probes until PA-09; `t34` then types it with the ch03 `SyncBrokerLeaseSource` and `AsyncBrokerLeaseSource` protocols [^broker-transport].
- **Exports.** Literal `__all__` plus `lazy_exports` in every package. Names stay at root, `adapters`, and engine levels [^module-loader].
- **Public paths.** `vertebra.extensions.sqlspec._driver.SyncAdapterConfig`, `._driver.AsyncAdapterConfig`, `.provider.SQLSpecSyncProvider`, `.provider.SQLSpecAsyncProvider`, `.storage.ObjectStoreBackend`, `.plugin.ProxySyncConfig`, and `.plugin.ProxyAsyncConfig` stay importable for the docs [^ext-docs].

### 2.2 Keep List

- Engine SQL and DDL text.
- `adapters/<engine>/litestar.py` and `reconcile.py`.
- The `ensure_module(..., package="google-adk")` block in `_adk.py`.
- `_adk.py::_ADKAdapterHooksMixin._row_field`: driver row shapes differ.
- `except BaseException` blocks that roll back and re-raise.
- `_driver.py::_build_companion_index`: optional litestar import.
- `Sync*` and `Async*` class names.
- `_litestar.py` missing-table handlers: its session `get` runs per request.
- `plugin.py` check that tells a provider from a broker transport: a public boundary.
- `_is_unopened_native_driver` in the MySQL helpers until ch04 changes the attribute it reads.
- Probes on `self.connection` in `_driver.py` and the MySQL and MSSQL rollback and reset helpers, including the `execute("ROLLBACK")` fallback: custom `connection_type` classes on documented adapter configs.
- Broker and lease probes in `_leases.py` until PA-09 (`t34`).
- ADK store exception messages: byte-identical after the session hoist.

### 2.3 Non-Goals / Out-of-Scope

- Generating sync code from async code, or offloading sync work to threads.
- Dropping root adapter re-exports (PA-14 declined; `t33` deferred).
- SQL text unification across engines; cross-engine line similarity is under 0.5 for most hooks [^scout].
- Restructuring test files beyond rewriting tests that cover removed branches; `ch10-tests-data` owns test layout.
- Changes to `vertebra/db/adapters/**` (ch04) and `extensions/broker/**` (ch03).

### 2.4 Failure Modes / Invariants

- A hoisted session operation must keep each engine's transaction boundaries. If a hook cannot express them, the engine keeps its method and `planner-notes.md` records why.
- Every `__all__` name at every level resolves to the same object before and after t18.
- Package splits keep `vertebra.extensions.sqlspec.adapters.<engine>.adk.<Name>` and the documented paths in section 2.1.
- No split adds a function-local import. Cycles go under `TYPE_CHECKING`.
- Per-query paths get no new call frame. A hot-path regression beyond `make bench-check` reverts the task and marks it blocked with the measurement.
- `farm_fingerprint_shard` returns the same shard for every key.

## 3. Documentation & OKF Knowledge Plan

`[3/3 files documented]`

| Target | Task | Change |
| --- | --- | --- |
| `docs/reference/extensions.md` | t26, t30 | Every SQLSpec `:::` path resolves after the package splits [^ext-docs]. |
| `.agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md` | t30 | ADK template, twin rule, `_leases.py`, `lazy_exports`, single FarmHash source [^sqlspec-knowledge]. |
| `CHANGELOG.md` | t30, t31-t32 | One internal-restructure entry; one entry per approved register row (PA-12, PA-13). |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| R1 Boundary-only checks | t01, t02, t20-t22, t31, t34 |
| R2 No swallowed errors | t20-t22, t32 |
| R3 One implementation | t01, t03-t11, t13-t19, t22, t33 |
| R4 Dead code removal | t13, t20-t22 |
| R5 Readable files | t15, t17, t21, t22, t28, t29 |
| R6 File size | t23-t27 |
| R9 Docs in step | t26, t30, t31-t32 |
| PA-09 | t34 |
| PA-12 | t31 |
| PA-13 | t32 |
| PA-14 | t18 (decline path), t33 (deferred) |

## 5. Implementation Plan

- [x] [12d1501a] ch05-sqlspec:t01 — Share ADK settings, codec, decode, and bind helpers across engines (tasks/t01-share-adk-module-helpers.md)
- [x] [246c0e90] ch05-sqlspec:t02 — Type ADK template hooks and drop `_include_ref_cols_kwarg` (tasks/t02-type-adk-template-hooks.md)
- [x] [9a2c894e] ch05-sqlspec:t03 — Hoist ADK session operations into `_adk.py`; move Postgres and SQLite (tasks/t03-hoist-session-orchestration-postgres-sqlite.md)
- [x] [ce7a090d] ch05-sqlspec:t04 — Move MySQL, MSSQL, DuckDB onto the session template (tasks/t04-hoist-session-orchestration-mysql-mssql-duckdb.md)
- [x] [f1e67512] ch05-sqlspec:t05 — Move Oracle, BigQuery, Spanner onto the session template where it fits (tasks/t05-hoist-session-orchestration-oracle-bigquery-spanner.md)
- [x] [3e25fbb6] ch05-sqlspec:t06 — Share no-I/O members of the `_adk.py` base twins (tasks/t06-share-adk-base-store-members.md)
- [x] [e9c9db95] ch05-sqlspec:t07 — Share ADK twin members for Postgres and SQLite (tasks/t07-share-adk-twin-members-postgres-sqlite.md)
- [x] [864764a2] ch05-sqlspec:t08 — Share ADK twin members for MySQL and MSSQL (tasks/t08-share-adk-twin-members-mysql-mssql.md)
- [x] [94ec5971] ch05-sqlspec:t09 — Share ADK twin members for DuckDB and Oracle (tasks/t09-share-adk-twin-members-duckdb-oracle.md)
- [x] [101bbbe9] ch05-sqlspec:t10 — Share ADK twin members for BigQuery and Spanner (tasks/t10-share-adk-twin-members-bigquery-spanner.md)
- [x] [be62a3d9] ch05-sqlspec:t11 — Fold ADK missing-table handlers into one decorator pair (tasks/t11-adk-missing-table-helper.md)
- [x] [6915bb69] ch05-sqlspec:t13 — Generic connection contexts, one cleanup helper pair, and dead Arrow flag removal (tasks/t13-typed-connection-contexts.md)
- [x] [1360a5fa] ch05-sqlspec:t14 — Share config twin members for SQLite, DuckDB, MySQL, MSSQL (tasks/t14-config-shared-members-sqlite-duckdb-mysql-mssql.md)
- [x] [d8c4d440] ch05-sqlspec:t15 — Share config twin members for Postgres, Oracle, BigQuery, Spanner (tasks/t15-config-shared-members-postgres-oracle-bigquery-spanner.md)
- [x] [c708aa6e] ch05-sqlspec:t16 — One broker lease module for provider and proxy (tasks/t16-shared-broker-lease-helpers.md)
- [x] [7e1c81fb] ch05-sqlspec:t17 — Move provider I/O onto the Sync and Async classes (tasks/t17-provider-sync-async-split.md)
- [x] [f71234b9] ch05-sqlspec:t18 — Switch ten packages to `lazy_exports` (tasks/t18-lazy-exports-plumbing.md)
- [x] [5ae0c547] ch05-sqlspec:t19 — Use the single ch04 FarmHash (tasks/t19-single-farmhash.md)
- [x] [1a9a569f] ch05-sqlspec:t20 — Clean up `plugin.py` and `events.py` (tasks/t20-audit-top-level-modules.md)
- [x] [636daada] ch05-sqlspec:t21 — Clean up MSSQL core, Postgres events, and Oracle events (tasks/t21-audit-engine-modules-postgres-oracle-mysql-mssql.md)
- [x] [2956b3c4] ch05-sqlspec:t22 — Clean up DuckDB, BigQuery, and Spanner engine modules (tasks/t22-audit-engine-modules-sqlite-duckdb-bigquery-spanner.md)
- [x] [9d506b2a] ch05-sqlspec:t23 — Split `_adk.py` into a package (tasks/t23-split-adk-base-package.md)
- [x] [87ce09e5] ch05-sqlspec:t24 — Split engine `adk.py` for Postgres, SQLite, MySQL, MSSQL (tasks/t24-split-engine-adk-postgres-sqlite-mysql-mssql.md)
- [x] [a41b5563] ch05-sqlspec:t25 — Split engine `adk.py` for DuckDB, Oracle, BigQuery, Spanner (tasks/t25-split-engine-adk-duckdb-oracle-bigquery-spanner.md)
- [x] [8ee41fef] ch05-sqlspec:t26 — Split `_driver.py` into a package (tasks/t26-split-driver-package.md)
- [x] [c2a62db4] ch05-sqlspec:t27 — Split `provider.py` into a package (tasks/t27-split-provider-package.md)
- [x] [93af5c90] ch05-sqlspec:t28 — Reorder top-level modules (tasks/t28-layout-top-level-modules.md)
- [x] [47234316] ch05-sqlspec:t29 — Reorder adapter modules (tasks/t29-layout-adapter-modules.md)
- [x] [70f559e2] ch05-sqlspec:t30 — Sync docs, knowledge chapter, and CHANGELOG (tasks/t30-docs-and-changelog.md)
- [x] [205d2c96] ch05-sqlspec:t31 — Narrow provider `upstream=` to SQLSpec configs, PA-12 (tasks/t31-narrow-provider-upstream.md)
- [x] [b656d182] ch05-sqlspec:t32 — Strict cleanup on every engine, PA-13 (tasks/t32-strict-cleanup-every-engine.md)
- [-] ch05-sqlspec:t33 — Drop duplicate root adapter re-exports, PA-14 (tasks/t33-drop-root-adapter-reexports.md)
- [x] [10772768] ch05-sqlspec:t34 — Type the SQLSpec lease helpers to broker protocols, PA-09 (tasks/t34-pa09-type-lease-helpers.md)

Independent starting points: t01, t13, t16, t18, t20. Same-file tasks chain through `depends_on` (`t13 -> t14 -> t22 -> t26` on `_driver.py`, `t18 -> t29` on `adapters/<engine>/__init__.py`, and `t30 -> t31 -> t32 -> t33` on `CHANGELOG.md`). Approved PA tasks (`t31`, `t32`, `t34`) follow the layout and doc tasks for their files.

### Fast Chapter Gate

Run `make dev` once first if native extensions are stale. Measured at `83450587`: ruff under 1 second, Pyright 6 seconds, Mypy 5 seconds, tests 25 seconds.

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec src/py/tests/unit/extensions
uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec
uv run --no-sync pyright src/py/vertebra/extensions/sqlspec
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec
uv run --no-sync pytest \
  src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py \
  src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py \
  src/py/tests/unit/extensions/test_sqlspec_spanner.py \
  src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py \
  src/py/tests/unit/extensions/test_sqlspec_bigquery.py \
  src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py \
  src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py \
  src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py \
  src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py \
  src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py \
  src/py/tests/unit/extensions/test_drop_in_names_and_generics.py \
  src/py/tests/unit/db/test_spanner_queue_and_cdc.py \
  -q --tb=short
```

Hot-path tasks (t13, t21, t22, t26, t28, t29, t32) also run `make bench-micro` before and after, outside the gate.

## 6. Current State & Remaining Plan Snapshot

Completed and dual-reviewed at `234bd468` (`32` completed, `1` deferred `t33`; `1,965 passed`, `ruff`/`mypy`/`pyright` 0 errors across 136 files).

Provenance: [^provider], [^proxy], [^layout-pattern].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^adk-base]: `src/py/vertebra/extensions/sqlspec/_adk/__init__.py` — Shared ADK store bases and helpers.
[^driver-base]: `src/py/vertebra/extensions/sqlspec/_driver/__init__.py` — Driver bases, connection contexts, and adapter configs.
[^provider]: `src/py/vertebra/extensions/sqlspec/provider/__init__.py` — Broker-side SQLSpec provider.
[^proxy]: `src/py/vertebra/extensions/sqlspec/proxy.py` — Worker-side proxy drivers and chunk row sources.
[^module-loader]: `src/py/vertebra/utils/module_loader.py` — lazy_exports helper.
[^spanner-queue]: `src/py/vertebra/db/adapters/spanner/_farmhash.py` — Spanner queue store holding the FarmHash implementation ch04 keeps.
[^broker-transport]: `src/py/vertebra/extensions/broker/transport.py` — Broker lease source protocols typed by ch03.
[^layout-pattern]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Python module and class layout rules.
[^ext-docs]: `docs/reference/extensions.md` — Extensions API reference.
[^sqlspec-knowledge]: `.agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md` — SQLSpec, Alchemy, and dialects knowledge chapter.
