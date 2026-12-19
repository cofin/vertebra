---
type: Spec
parent_flow: repo-wide-performance-and-debloat
chapter_id: ch05-sqlspec-and-python-db
title: "SQLSpec and Python DB Layer Optimization and Debloat"
description: "Accelerate SQLSpec hot paths (+30-65%+) and restore zero-middleware inline dispatch, execute the 8-stream non-breaking SQLSpec debloat (-8,520 to -11,100 LOC), and optimize/consolidate the Python db/ layer (-10,570 to -13,370 LOC)."
status: stable
state: planned
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
depends_on_chapters:
  - ch03-rust-db-resp-storage-bundler
replan_trigger: null
plan_revision: 3
plan_commit: f9db7db3
current_task: null
last_verified_checkpoint: null
last_reviewed_commit: null
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:58:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: root-spec
    resource: ../../spec.md
    title: "Root multi-chapter performance and debloat specification"
  - id: sqlspec-audit
    resource: ../../research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md
    title: "SQLSpec performance, non-breaking debloat, and polyglot surface audit"
  - id: repo-audit
    resource: ../../research/repo-wide-performance-and-debloat_20261219.md
    title: "Repo-wide performance, correctness, and non-breaking debloat audit"
  - id: sqlspec-cfg
    resource: repo:src/py/vertebra/extensions/sqlspec/driver/config.py::SyncAdapterConfig
    title: "SQLSpec adapter config pass-through replica methods and lifecycle"
  - id: sqlspec-base
    resource: repo:src/py/vertebra/extensions/sqlspec/driver/base.py::BaseSyncDriver
    title: "SQLSpec base drivers, projections, and raw-select setup"
  - id: sqlspec-ctx
    resource: repo:src/py/vertebra/extensions/sqlspec/driver/contexts.py::InitializedConnections
    title: "SQLSpec session and connection context managers"
  - id: sqlspec-proj
    resource: repo:src/py/vertebra/extensions/sqlspec/driver/projection.py
    title: "SQLSpec projection helpers and raw-select cache preparation"
  - id: sqlspec-native
    resource: repo:src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin
    title: "Native SQLSpecPlugin routing middleware and active session handle"
  - id: sqlspec-leases
    resource: repo:src/py/vertebra/extensions/sqlspec/leases.py
    title: "SQLSpec broker lease acquisition, quarantine, and release"
  - id: sqlspec-stmt
    resource: repo:src/py/vertebra/extensions/sqlspec/statement.py
    title: "Cached statement config builder and global RLock"
  - id: sqlspec-reconcile
    resource: repo:src/py/vertebra/extensions/sqlspec/reconcile.py
    title: "SQLSpec extension migration reconciliation resolver"
  - id: sqlspec-storage
    resource: repo:src/py/vertebra/extensions/sqlspec/storage.py
    title: "SQLSpec ObjectStore storage bridge"
  - id: sqlspec-arrow
    resource: repo:src/py/vertebra/extensions/sqlspec/provider/arrow.py::_unlink_arrow_shm
    title: "SQLSpec provider VTBARROW SHM writer and unlink helper"
  - id: sec-ratelimit
    resource: repo:src/py/vertebra/framework/security/rate_limit.py::SQLSpecRateLimitStore
    title: "SQLSpec-backed security rate limit store"
  - id: cli-sqlspec
    resource: repo:src/py/vertebra/cli/sqlspec.py::_resolve_config_paths
    title: "SQLSpec CLI config path resolution and sys.path cleanup"
  - id: db-common
    resource: repo:src/py/vertebra/db/driver/_common.py::CommonDriverMixin
    title: "Shared DB driver mixin, SQL annotation, and async broker lease acquisition"
  - id: db-pg
    resource: repo:src/py/vertebra/db/adapters/postgres/driver.py
    title: "PostgreSQL driver single-call execution, traceparent annotation, and select"
  - id: db-resp
    resource: repo:src/py/vertebra/db/driver/resp.py
    title: "Shared RESP3 driver base, token refresh, and broker attachment"
  - id: db-cloud-common
    resource: repo:src/py/vertebra/db/cloud/_common.py
    title: "Shared cloud dialer TLS context and HTTP transport"
  - id: db-cloud-gcp
    resource: repo:src/py/vertebra/db/cloud/gcp.py
    title: "AlloyDB and Cloud SQL dialers and MetadataExchange handshake"
  - id: db-cdc
    resource: repo:src/py/vertebra/db/cdc.py::ChangeFeed
    title: "ChangeFeed publish lock and spill storage"
  - id: db-dbapi-sync
    resource: repo:src/py/vertebra/db/dbapi/_sync.py
    title: "DB-API connect argument validation table"
tags:
  - performance
  - debloat
  - python
  - sqlspec
  - database
  - arrow
  - resp
  - cloud-dialers
---

# SQLSpec and Python DB Layer Optimization and Debloat

<!-- truth: start -->
- **Chapter ID**: `ch05-sqlspec-and-python-db` (parent: `repo-wide-performance-and-debloat`, depends on `ch03-rust-db-resp-storage-bundler`, `plan_commit: f9db7db3`).
- **SQLSpec hot-path gains (+30-65%+)**: Remove pass-through replica methods on `SyncAdapterConfig`/`AsyncAdapterConfig` restoring zero-middleware inline dispatch across all 12 adapters; add guarded `_stmt_cache` fast paths to all projection/wire/Arrow/proxy methods; fuse 12-engine `provide_session()` (`6.6 us` -> `~2 us`); broaden `_enable_raw_select_executor` to 8 more engines plus guarded `_execute_many_hit_executor`.
- **SQLSpec 8-stream debloat (`-8,520` to `-11,100` LOC)**: Declarative `derive_pool`/replicas (keeping typed `__init__` DX), shared `driver/_helpers.py` (3 duplicate `map_native_database_exception` copies), pure sync/async driver/context/`_typing.py` mixins (preserving `_arrow_cursor_to_pyarrow`), declarative `AdapterLitestarStore`/`_DialectSpec`, shared `AdapterEventQueueStore`, `proxy`/`provider` `_common.py`, `data_dictionary.py` twins, grouped `lazy_exports_from_submodules`, and removing 10 stale `__pycache__`-only dirs.
- **Python `db/` gains & consolidation (`-10,570` to `-13,370` LOC)**: Stop default OTel `traceparent` SQL mutation busting PG prepared statements; wire `select(schema_type=T)` to native `fetch_structs` on PG/SQLite/DuckDB (+30-50%); hydrate single row in `select_one`/`select_one_or_none`; fix MySQL/MSSQL closures/buffering/leaks/double `release_lease`, RESP closures/`@runtime_checkable`/`attach_broker`/`_apply_token`, BigQuery identity cache, `ArrowCursor` triple-buffering/3.14t lock, MongoDB 16 MiB copy, GCP/AWS dialer caching & security bugs, `ChangeFeed` lock I/O, and `_acquire_broker_lease_async` loop block.
- **Packaging, stacking & `ch01:t06` preservation**: Preserves `vertebra-core` vs `vertebra-server` boundaries, all public APIs, typed `__init__` signatures, `ch01:t06`'s `_resolve_share_pool` `:memory:` `share_pool=False` default (`ch05:t01`) and `ContextVar`-backed `_PGSessionState` accessors on `SyncPostgreSQLDriver`/`AsyncPostgreSQLDriver` (`ch05:t08`), and zero companion `module-name`/`.pyi` edits owned by `refactor/relocate-native-extensions-and-pyprojects`.
- **Concurrency**: 13 strictly disjoint tasks (`ch05:t01`..`ch05:t13`) in a 2-wave DAG (`7` tasks run immediately in Wave 1; `6` run in parallel in Wave 2); `ch05:t06` and `ch05:t09` serialize behind `ch02:t08` on shared Arrow unit tests.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Reader Impact & Chapter Goal

Applications using Vertebra's SQLSpec extension and native Python `db/` drivers gain +30–65%+ faster query/session execution, zero-middleware inline sync dispatch without replicas, and ~19k–24.5k fewer duplicated production lines[^root-spec][^sqlspec-audit][^repo-audit].

Every public Python class, method signature, `TypedDict`, re-export, CLI option, and wheel boundary stays strictly backward compatible[^root-spec].

### 1.2 Verified Bottlenecks, Correctness Defects & Debloat Targets

| Subsystem | Verified Hot-Path Overhead & Bugs | Target Outcome |
|---|---|---|
| SQLSpec core (`driver/`, `native.py`) | Pass-through replica methods force `_SQLSpecRoutingMiddleware` on all 12 adapters[^sqlspec-cfg][^sqlspec-native]; `_projection_query` skips `_stmt_cache` (+38–69% overhead)[^sqlspec-base][^sqlspec-proj]; `provide_session()` takes 62 calls (`6.6 us`)[^sqlspec-ctx] | Zero-middleware inline dispatch; guarded `_stmt_cache` projections; `~2 us` fused `provide_session()` |
| SQLSpec 12 adapters & stores | `_enable_raw_select_executor` off on 8 engines[^sqlspec-base]; repeated SQL/table-ref formatting in `store.py`, `litestar.py`, `rate_limit.py`[^sec-ratelimit]; 8 copy-pasted adapter/store/events/proxy/provider streams[^sqlspec-audit] | 8 more engines on raw-select; pre-formatted SQL; `-8,520` to `-11,100` LOC |
| SQLSpec utilities & CLI | `leases.py` per-call `iscoroutinefunction` & 4 `@runtime_checkable` checks + missing `release_sync`[^sqlspec-leases]; `statement.py` global `RLock`[^sqlspec-stmt]; `src/py/vertebra/extensions/sqlspec/reconcile.py::_resolve_extension_targets` nested `ctx_ext` drop[^sqlspec-reconcile]; `storage.py` O(N) list[^sqlspec-storage]; `provider/arrow.py` macOS SHM leak[^sqlspec-arrow]; `cli/sqlspec.py` `sys.path` leak[^cli-sqlspec] | Lock-free `statement.py`, O(1) `list_page`, fixed macOS SHM unlink, fixed reconcile & CLI `sys.path` |
| Python `db/` core, SQL, RESP & Arrow | Default OTel `traceparent` SQL mutation busts PG prepared statements[^db-pg][^db-common]; `select(schema_type=T)` skips native `fetch_structs`; `select_one` hydrates all rows; MySQL/MSSQL closures, coroutine leak & double `release_lease`; RESP closures, `@runtime_checkable`, `attach_broker` `_broker_kind` bug & unlocked `_apply_token`[^db-resp]; BigQuery identity cache; `ArrowCursor` triple-buffering & 3.14t lock; MongoDB 16 MiB copy | +30–50% struct queries; cache-safe OTel tracing; zero-closure RESP; zero leaks/copies |
| Python `db/` cloud, CDC, pipelines, queues & DB-API | Per-connect `SSLContext` disk PEM writes & redirect/DoS/short-read/loop-lock bugs[^db-cloud-common][^db-cloud-gcp]; uncached AWS SigV4 credentials; `ChangeFeed.publish_event` I/O under lock[^db-cdc]; `_acquire_broker_lease_async` loop block[^db-common]; hardcoded MySQL pipeline savepoints; 9 `pipeline.py` & 6 `change_stream.py` clones, `spanner`/`mongodb` queues, 320-LOC `_SUPPORTED_CONNECT_ARGS_BY_DIALECT`[^db-dbapi-sync] | Cached TLS & AWS creds; hardened GCP dialers; lock-free spill I/O; `-10,570` to `-13,370` LOC |

## 2. Requirements, Concrete Contracts & Architecture

### Requirements

- **R5.1 — SQLSpec Zero-Middleware Config, `_stmt_cache` Projections & Fused `provide_session()` (`ch05:t01`)**: Delete runtime pass-through `provide_replica_session`, `provide_routing_session`, and `provide_replica_connection` on `src/py/vertebra/extensions/sqlspec/driver/config.py::SyncAdapterConfig` and `AsyncAdapterConfig` (preserving `ch01:t06`'s `_resolve_share_pool` `:memory:` `share_pool=False` default) and add all-adapter assertions to `test_routing_off_registers_no_middleware_hooks_or_routing_provider`[^sqlspec-cfg][^sqlspec-native]. Add guarded `_stmt_cache` fast paths across `select_structs`, `select_raw_json_value`, `return_format`, `select_to_arrow`, and `stream_arrow_batches` with `_CLOSED_CONNECTION` identity checks, `_mark_closed()` invalidation, and `self.connection is self._bound_connection` verification; update `SyncProjection._try_raw_select_hit` and `AsyncProjection._try_raw_select_hit` to pass `expected_execute=driver._cache_hit_owner().execute`; consume the opt-in `list_names=True` / `fetch_rows_list_names` native method from `ch03:t04`/`ch03:t05` (preserving non-breaking `tuple[str, ...]` on default `fetch_rows`)[^sqlspec-base][^sqlspec-proj]. Fuse 12-engine `provide_session()` via `conn_ctx_cls.__enter__` identity, lock-free copy-on-write `InitializedConnections`, skipped `dict(driver_features)` copy, lazy `_exception_handler`, removed duplicate `_raw_select_state`, sync/async `_ActiveSessionHandle` binding, and no-tx `commit()` short-circuit inside `BaseSyncDriver.commit()`/`BaseAsyncDriver.commit()` guarded strictly on `getattr(self.connection, "in_transaction", None) is False`[^sqlspec-ctx][^sqlspec-native]. Add guarded `_execute_many_hit_executor`, extend `_callable_accepts_param` with `allow_var_keyword: bool = False` and `on_error: bool = False`, create `driver/_helpers.py`, delegate `_arrow_cursor_to_pyarrow` to `_coerce_arrow_payload(..., require_pyarrow=True)` preserving `ensure_pyarrow()`, `to_arrow_ipc()`, `from_pylist()`, and empty-batch return behavior without deleting it, and drop the redundant `InterfaceError`/`InternalError`/`DatabaseError` branch in `src/py/vertebra/extensions/sqlspec/driver/base.py::BaseSyncDriver._map_native_database_exception`[^sqlspec-base].
- **R5.2 — SQLSpec 12-Adapter Config, Core & Data-Dictionary Debloat (`ch05:t02`)**: Migrate all 12 adapters' `config.py`, `core.py`, and `data_dictionary.py` to declarative `derive_pool`/replica specs (preserving typed `__init__` DX), 1-line `driver/_helpers.py` re-exports (deduplicating 3 `map_native_database_exception` copies in `postgres`/`oracle`/`spanner`), and deduplicated sync/async data-dictionary twins (Streams 1, 2, 7)[^sqlspec-audit].
- **R5.3 — SQLSpec 12-Adapter Raw-Select Acceleration & Driver/Typing Mixins (`ch05:t03`)**: Enable `_enable_raw_select_executor = True` on `Postgres`, `MySQL`, `MSSQL`, `DB2`, `Sybase`, `Databricks`, `DataFusion`, and `Oracle` (with `Oracle*Driver` hitting `_raw_select_executor` via `ch05:t01`'s `expected_execute=driver._cache_hit_owner().execute` while keeping its public `execute(..., suspend_on_success=...)`), replace uncached `inspect.signature()` calls in Spanner (`allow_var_keyword=True`) and BigQuery (`allow_var_keyword=True, on_error=True`) with cached `_callable_accepts_param` (and optionally delegate already-`@lru_cache`d `src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py::_fn_has_suspend_on_success`), and consolidate pure sync/async driver mixins and shared `TypedDict` bases across 12 `driver.py` and `_typing.py` files (Stream 3)[^sqlspec-audit][^sqlspec-base].
- **R5.4 — SQLSpec Pre-Formatted Store, Litestar & Rate-Limit SQL (`ch05:t04`)**: Pre-format static SQL in `__init__` across `store.py`, `litestar.py`, all 12 `adapters/*/litestar.py`, and `src/py/vertebra/framework/security/rate_limit.py::SQLSpecRateLimitStore` (switching to `select_value`), optionally delegating already-`@lru_cache`d `src/py/vertebra/extensions/sqlspec/store.py::_fn_accepts_session_kwargs` to the shared helper, and consolidating declarative `AdapterLitestarStore` and `_DialectSpec` (Stream 4)[^sqlspec-audit][^sec-ratelimit].
- **R5.5 — SQLSpec Shared Events Queue Consolidation (`ch05:t05`)**: Extract shared `AdapterEventQueueStore` and backend helpers in `events.py` across all 12 `adapters/*/events.py` (Stream 5)[^sqlspec-audit].
- **R5.6 — SQLSpec Proxy/Provider Consolidation, `_stmt_cache` & Arrow SHM Fix (`ch05:t06`)**: Consolidate pure helpers into `proxy/_common.py` and `provider/_common.py` (Stream 6), add guarded `_stmt_cache` fast paths to `Proxy*Driver`, skip `[tuple(row) for row in rows]` copy in `src/py/vertebra/extensions/sqlspec/proxy/_common.py::_Projection._materialize`, fix macOS POSIX SHM unlink leak by removing the `/dev/shm` existence gate in `src/py/vertebra/extensions/sqlspec/provider/arrow.py::_unlink_arrow_shm`, precompile `_is_arrow_segment_name`, and wire end-to-end `EPERM` inline fallback across both `NativeArrowCursor.write_ipc_to_shm` call sites in `src/py/vertebra/extensions/sqlspec/provider/arrow.py::_write_vtbarrow_cursor`, `_op_select_to_arrow`/`_build_select_response` in `provider/{_sync,_async}.py` (emitting inline `BrokerRPCResponse(is_arrow_shm=False, ...)` without `_track_arrow_cursor`), and `proxy/_common.py`[^sqlspec-audit][^sqlspec-arrow].
- **R5.7 — SQLSpec Leases, Statement Cache, Reconcile, Storage, CLI & Grouped Exports (`ch05:t07`)**: Drop 4 `@runtime_checkable` Protocols and per-call `iscoroutinefunction` in `leases.py` while adding `release_sync()` handling in `release_lease_async`[^sqlspec-leases]; remove outer `_STATEMENT_CONFIG_LOCK` in `statement.py`[^sqlspec-stmt]; fix nested `ctx_ext[runner_ext]` drop in `src/py/vertebra/extensions/sqlspec/reconcile.py::_resolve_extension_targets`[^sqlspec-reconcile]; switch `src/py/vertebra/extensions/sqlspec/storage.py::is_path_sync`, `delete_sync`, and `delete_async` to O(1) `list_page(..., limit=1)`[^sqlspec-storage]; deduplicate `Proxy*Config` in `plugin.py`; replace `_EXPORT_MAP` across 14 `__init__.py` files with grouped `lazy_exports_from_submodules`; fix `src/py/vertebra/cli/sqlspec.py::_resolve_config_paths` `sys.path` leak[^cli-sqlspec]; and conditionally remove any of the 10 local untracked `__pycache__`-only directories present in the working tree (Stream 8)[^sqlspec-audit].
- **R5.8 — Python `db/` Core Tracing, `fetch_structs`, Single-Row Hydration & Async Lease Offload (`ch05:t08`)**: Stop mutating SQL strings with `/*traceparent=...*/` by default in `src/py/vertebra/db/driver/_common.py::CommonDriverMixin._annotate_sql` and `src/py/vertebra/db/adapters/postgres/driver.py::SyncPostgreSQLDriver._single_call` (and async equivalent), keeping explicit `propagate_trace=True` opt-in while preserving `ch01:t06`'s `ContextVar`-backed `_PGSessionState` accessors on `SyncPostgreSQLDriver`/`AsyncPostgreSQLDriver`[^db-common][^db-pg]; offload sync broker lease acquisition via `run_sync` in `_acquire_broker_lease_async`[^db-common]; wire `select(..., schema_type=T)` to native `fetch_structs` on PG, SQLite, and DuckDB; and hydrate only the first row in `select_one`/`select_one_or_none`[^repo-audit].
- **R5.9 — MySQL, MSSQL, BigQuery, MongoDB & `ArrowCursor` Hot Paths (`ch05:t09`)**: Eliminate throwaway cursor closures, streaming `list()` buffering, `AsyncMySQLDriver._get_client_sync` unawaited-coroutine leak, and double `release_lease()` across MySQL and MSSQL drivers; strip BigQuery's identity `_prepare_sql_and_params` `_statement_cache` round-trip; switch MongoDB `_validate_raw_command` to zero-copy `memoryview`; and eliminate `ArrowCursor.from_rows` triple-buffering while locking lazy cache fields for `3.14t`/`3.15t`[^repo-audit].
- **R5.10 — RESP (`Redis`/`Valkey`) Fast Paths, Broker Classification & Token Locking (`ch05:t10`)**: Cache `_token_provider` on RESP drivers to eliminate per-command `lambda` closures and `@runtime_checkable` `DatabaseTokenProvider` checks; cache `_resolve_resp_native`; update `self._broker_kind` in `attach_broker`; and lock `_apply_token` for concurrent/3.14t token refresh[^db-resp].
- **R5.11 — Cloud Dialer TLS/AWS Caching & GCP Hardening (`ch05:t11`)**: Cache Cloud SQL/AlloyDB `ssl.SSLContext` by cert bundle identity and cache resolved AWS SigV4 credentials; harden `_post_urllib` against redirects and unbounded reads; fix `SyncAlloyDBDialer.connect` short-read `recv(4)`, cap `body_len` against DoS allocation, replace eager `asyncio.Lock()` with lazy per-loop locks, and consolidate cloud dialer boilerplate[^db-cloud-common][^db-cloud-gcp].
- **R5.12 — `ChangeFeed` Lock-Free Spill I/O, Savepoint Uniqueness & Pipeline/Change-Stream Consolidation (`ch05:t12`)**: Move `ChangeFeed.publish_event` `self._store.put()` outside `self._id_lock`[^db-cdc]; replace hardcoded `"_vtb_mysql_pipe"` savepoints with monotonic unique names; and consolidate 9 SQL `pipeline.py` clones and 6 `change_stream.py` implementations into shared bases[^repo-audit].
- **R5.13 — DB-API Dynamic Connect Args, Queue Consolidation & Adapter Boilerplate (`ch05:t13`)**: Replace the 320-LOC `src/py/vertebra/db/dbapi/_sync.py::_SUPPORTED_CONNECT_ARGS_BY_DIALECT` table via `msgspec.structs.fields`[^db-dbapi-sync]; consolidate `spanner`/`mongodb` queues onto shared queue scaffolding; and trim remaining driver boilerplate across `spanner`, `oracle`, `db2`, `sybase`, and `databricks`.

### Shared Contracts & Interfaces

- **Guarded `_stmt_cache` Projection Fast Path (`extensions/sqlspec/driver/projection.py` & `base.py`)**: Fast path fires only when `type(statement) is str`, `statement_config` matches, `kwargs` is empty, `seq_params` are passthrough, `cached.simple_wire_fast_path` holds, `param_count == len(seq_params)`, observability is idle, and `self.connection is not _CLOSED_CONNECTION`. Require `returns_rows=True` for `select_structs` and `json_decode_mode="raw"`, but NOT for `return_format="json_bytes"|"msgpack_bytes"` (ADR-010 writes return `[]` with `_row_count`). Pre-bound native callables clear in `_mark_closed()` and check `self.connection is self._bound_connection`.
- **Guarded `_execute_many_hit_executor` (`extensions/sqlspec/driver/base.py`)**: Must verify `type(self).dispatch_execute_many is BaseSyncDriver.dispatch_execute_many` (or async base) AND `self.connection is not _CLOSED_CONNECTION` before invoking native bulk execution.
- **Fused Session/Connection Context (`extensions/sqlspec/driver/contexts.py`)**: Fuse session and connection context managers whenever `conn_ctx_cls.__enter__ is _AdapterSyncConnectionContext.__enter__` (or async `__aenter__` equivalent). `InitializedConnections.__contains__` reads an immutable dict snapshot replaced atomically on `add`/`clear`/`_discard` under `self._lock`.
- **SQLSpec Shared Helpers (`extensions/sqlspec/driver/_helpers.py`)**: Exports `map_native_database_exception` plus unified UTC, row-shaping, identifier, table-ref, JSON, statement-config, and URL helpers; `adapters/{postgres,oracle,spanner}/core.py` keep public `map_native_database_exception` as 1-line re-exports. `_arrow_cursor_to_pyarrow` stays exported from `driver/base.py` and `driver/__init__.py` (delegating to `_coerce_arrow_payload(..., require_pyarrow=True)` while preserving `ensure_pyarrow()`, `to_arrow_ipc()`, `from_pylist()`, and empty-batch return behavior) because BigQuery and Spanner import it.
- **OTel SQL Trace Annotation Opt-In (`db/driver/_common.py`)**: `CommonDriverMixin._annotate_sql(sql: str, *, propagate_trace: bool = False) -> str` leaves `sql` unmodified by default so PostgreSQL prepared statements remain cacheable; callers passing `propagate_trace=True` continue receiving `/*traceparent='...'*/`.
- **Native Struct Selection (`db/driver/{_sync,_async}.py`, PG/SQLite/DuckDB drivers)**: When `schema_type` is a `msgspec.Struct` subclass (`isinstance(schema_type, type) and issubclass(schema_type, msgspec.Struct)`) and no incompatible kwargs are passed, `select(..., schema_type=T)` delegates directly to native `fetch_structs`.
- **Shared SQL Pipeline & Change-Stream Bases (`db/driver/pipeline.py`, `db/driver/change_stream.py`)**: Parameterized sync/async base classes preserving every existing `Sync<Engine>Pipeline`, `Async<Engine>Pipeline`, and change-stream class name and public method signature.

### Non-Goals / Out-of-Scope

- **No `agent/` SQLSpec consumers**: `agent/sessions/sql.py` and `agent/acp/sessions.py` belong exclusively to `ch08-agent-mcp-wasm-typescript`.
- **No non-SQLSpec extensions or non-SQLSpec rate-limit stores**: `AlchemyPlugin`, `BrokerTransport`, `SQLAlchemy` dialects, and `MemoryRateLimitStore`/`RespRateLimitStore` belong to `ch06` and `ch07`.
- **No companion extension relocation or `pyproject.toml` edits**: Relocating `.so`/`.pyi` companion paths remains owned by `refactor/relocate-native-extensions-and-pyprojects`.
- **No breaking public API or typing DX regressions**: Never remove typed `__init__` signatures on the 12 adapter configs, drop `__all__` / `TYPE_CHECKING` blocks, delete `_arrow_cursor_to_pyarrow`, or weaken `mypy`/`pyright` strictness.

### Failure Modes / Invariants

- **Closed-session & custom-hook safety**: Calling any projection, wire, or `execute_many` method on a closed SQLSpec driver must raise `ImproperConfigurationError`, and subclass overrides of `execute` / `dispatch_execute_many` must never be bypassed by fast paths.
- **Transaction commit parity**: `_ActiveSessionHandle` continues calling `session.commit()` on clean transactional exit (required by plugin tests), while `BaseSyncDriver.commit()` / `BaseAsyncDriver.commit()` short-circuit no-op FFI calls strictly when `getattr(self.connection, "in_transaction", None) is False` (never short-circuiting when `in_transaction` is absent).
- **`ch01:t06` preservation**: Preserve `_AdapterLifecycleMixin._resolve_share_pool`'s `:memory:` `share_pool=False` default (`ch05:t01`) and `ContextVar`-backed `_PGSessionState` accessors on `SyncPostgreSQLDriver`/`AsyncPostgreSQLDriver` (`ch05:t08`).
- **Free-threaded `3.14t`/`3.15t` & multi-loop safety**: Zero global `RLock` contention in `statement.py`, copy-on-write lock-free reads in `InitializedConnections`, locked lazy caches in `ArrowCursor`, locked `_apply_token` in RESP drivers, lazy per-loop `asyncio.Lock` in async GCP dialers, and `run_sync` offload in `_acquire_broker_lease_async`.
- **Security & resource invariants**: GCP dialer HTTP posts disable redirects and cap body reads; AlloyDB handshakes loop until all 4 header bytes arrive and reject frames exceeding the size cap; `ChangeFeed.publish_event` never holds `self._id_lock` across `ObjectStore.put()`; `cli/sqlspec.py` always restores `sys.path`.

### Cross-Task Dependency Graph

```mermaid
flowchart LR
  t01["ch05:t01 SQLSpec core hotpaths"]
  t02["ch05:t02 Adapters config/core/dict"]
  t03["ch05:t03 Adapters driver/typing"]
  t04["ch05:t04 Stores/Litestar/RateLimit"]
  t05["ch05:t05 SQLSpec events"]
  t06["ch05:t06 Proxy/Provider/Arrow"]
  t07["ch05:t07 Leases/Stmt/Rec/Stor/CLI"]
  t08["ch05:t08 DB core/PG/SQLite/DuckDB"]
  t09["ch05:t09 MySQL/MSSQL/BQ/Mongo/Arrow"]
  t10["ch05:t10 RESP drivers"]
  t11["ch05:t11 Cloud dialers"]
  t12["ch05:t12 Pipelines/CDC/Streams"]
  t13["ch05:t13 Queues/DB-API/Adapters"]

  t01 --> t02
  t01 --> t03
  t01 --> t04
  t01 --> t06
  t08 --> t09
  t08 --> t13
```

## 3. Documentation & OKF Knowledge Plan

Tracking `[0/3 files documented]` — every OKF knowledge chapter below is owned by `ch08:t09` (cross-chapter present-tense OKF knowledge sync); `ch05` tasks do not edit `.agents/bundles/knowledge/`:

- [ ] `.agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md` (`ch08:t09`) — Document zero-middleware replica config, guarded `_stmt_cache` projections, fused 12-engine `provide_session()`, `_enable_raw_select_executor`, and `driver/_helpers.py`.
- [ ] `.agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md` (`ch08:t09`) — Retire resolved SQLSpec replica routing, Arrow SHM macOS unlink, and reconcile limitations.
- [ ] `.agents/bundles/knowledge/domains/data/broker-and-shm-leases.md` (`ch08:t09`) — Document opt-in OTel SQL comment propagation, native `fetch_structs` routing, `ArrowCursor` memory/3.14t discipline, and cloud dialer TLS/credential caching.

## 4. Requirement-to-Task Traceability Matrix

| Req | Task ID | Verification Strategy | Primary Evidence / Benchmarks |
|---|---|---|---|
| R5.1 | `ch05:t01` | `behavior_tdd` | `test_native_sqlspec_plugin.py`, `test_cache_hit.py`, `test_driver.py`, `test_config_generics.py`, `tools.benchmarks.adapters.sql` |
| R5.2 | `ch05:t02` | `behavior_tdd` | `test_adapter_contract.py`, `test_data_dictionary.py`, `test_postgres_compiler.py` |
| R5.3 | `ch05:t03` | `behavior_tdd` | All 12 `adapters/test_<engine>.py` suites |
| R5.4 | `ch05:t04` | `behavior_tdd` | `test_stacks.py`, `test_rate_limit.py` |
| R5.5 | `ch05:t05` | `behavior_tdd` | `test_events.py` + 6 `adapters/test_*_events.py` suites |
| R5.6 | `ch05:t06` | `regression_tdd` | `test_proxy.py`, `test_provider.py`, `test_arrow.py` |
| R5.7 | `ch05:t07` | `regression_tdd` | `test_reconcile.py`, `test_storage.py`, `test_leases_and_statement.py` (new) |
| R5.8 | `ch05:t08` | `behavior_tdd` | `db/driver/{test_contracts,test_lease}.py`, PG/SQLite/DuckDB `test_driver.py`, `test_adapters.py`, `test_single_call.py` |
| R5.9 | `ch05:t09` | `regression_tdd` | MySQL/MSSQL/BigQuery/MongoDB `test_driver.py`, `unit/db/test_arrow.py` |
| R5.10 | `ch05:t10` | `regression_tdd` | `redis_valkey/test_driver.py`, `redis_valkey/test_resp3.py` |
| R5.11 | `ch05:t11` | `regression_tdd` | `db/dialer/test_{cloudsql_alloydb,aws,azure,retry}.py`, `db/driver/test_cloud_auth.py` |
| R5.12 | `ch05:t12` | `regression_tdd` | `test_cdc_and_pipelines.py` (new), 3 `test_pipeline.py`, 6 `test_change_stream.py` |
| R5.13 | `ch05:t13` | `behavior_tdd` | `dbapi/test_dbapi.py`, `test_sql_queue_base.py`, Spanner/MongoDB `test_queue.py`, 5 adapter `test_driver.py` |

## 5. Implementation Plan

- [ ] `ch05:t01` — Remove pass-through replica methods, add guarded `_stmt_cache` projections, fuse 12-engine `provide_session()`, guard `_execute_many_hit_executor`, and create `driver/_helpers.py` (`tasks/t01-sqlspec-core-hotpaths-and-helpers.md`)
- [ ] `ch05:t02` — Debloat 12 SQLSpec adapters' `config.py`, `core.py`, and `data_dictionary.py` via declarative `derive_pool`/replicas, `driver/_helpers.py`, and twins (`tasks/t02-sqlspec-adapters-config-core-datadict.md`)
- [ ] `ch05:t03` — Enable `_enable_raw_select_executor` on 8 SQLSpec adapters (aligning Oracle `execute`), replace `inspect.signature()`, and consolidate 12 `driver.py`/`_typing.py` mixins (`tasks/t03-sqlspec-adapters-driver-typing-rawselect.md`)
- [ ] `ch05:t04` — Pre-format static SQL and consolidate `store.py`, `litestar.py`, 12 `adapters/*/litestar.py`, and `SQLSpecRateLimitStore` (`tasks/t04-sqlspec-stores-litestar-ratelimit-sql.md`)
- [ ] `ch05:t05` — Consolidate SQLSpec events backends and `AdapterEventQueueStore` across `events.py` and 12 `adapters/*/events.py` (`tasks/t05-sqlspec-events-consolidation.md`)
- [ ] `ch05:t06` — Consolidate SQLSpec `proxy/` and `provider/`, add `Proxy*Driver` `_stmt_cache` fast paths, skip tuple copy, and fix `provider/arrow.py` macOS SHM unlink & `EPERM` fallback (`tasks/t06-sqlspec-proxy-provider-arrow-shm.md`)
- [ ] `ch05:t07` — Optimize `leases.py`, `statement.py`, `reconcile.py`, `storage.py`, `plugin.py`, 14 `__init__.py` grouped exports, `cli/sqlspec.py` `sys.path`, and remove 10 stale `__pycache__` dirs (`tasks/t07-sqlspec-leases-statement-reconcile-storage-cli.md`)
- [ ] `ch05:t08` — Stop default OTel `traceparent` SQL mutation, wire `select(schema_type=T)` to native `fetch_structs` on PG/SQLite/DuckDB, optimize single-row hydration, and offload sync broker lease async (`tasks/t08-db-core-traceparent-fetchstructs-and-single-row.md`)
- [ ] `ch05:t09` — Fix MySQL/MSSQL closures/streams/coroutine-leak/double-`release_lease`, strip BigQuery identity cache, zero-copy MongoDB BSON check, and fix `ArrowCursor` triple-buffering & 3.14t lock (`tasks/t09-db-mysql-mssql-bigquery-mongodb-arrow.md`)
- [ ] `ch05:t10` — Eliminate RESP per-command closures & `@runtime_checkable` checks, cache `_resolve_resp_native`, fix `attach_broker` `_broker_kind`, and lock `_apply_token` (`tasks/t10-db-resp-drivers-fastpath-and-locking.md`)
- [ ] `ch05:t11` — Cache Cloud SQL/AlloyDB `SSLContext` & AWS SigV4 credentials, harden GCP dialer short-read/DoS/redirect/loop-lock defects, and trim cloud boilerplate (`tasks/t11-db-cloud-dialers-caching-and-hardening.md`)
- [ ] `ch05:t12` — Move `ChangeFeed.publish_event` spill I/O out of lock, fix pipeline savepoint collisions, and consolidate 9 `pipeline.py` clones & 6 `change_stream.py` modules (`tasks/t12-db-pipelines-cdc-and-change-streams.md`)
- [ ] `ch05:t13` — Replace `_SUPPORTED_CONNECT_ARGS_BY_DIALECT` via `msgspec.structs.fields`, consolidate `spanner`/`mongodb` queues, and trim remaining DB adapter driver boilerplate (`tasks/t13-db-queues-dbapi-and-adapter-debloat.md`)

### Fast Chapter Gate (`< 60s`)

Run once after all 13 chapter tasks complete (strictly `< 60s` lint + typecheck + pytest gate; optionally run `uv run --no-sync --group bench python -m tools.benchmarks.adapters.sql capture --engine sqlspec --sqlspec-engine sqlite --dsn :memory: --no-external --output /tmp/sqlspec-sqlite.json` outside the gate to compare against the `ch01` baseline):

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec src/py/vertebra/db src/py/vertebra/cli/sqlspec.py src/py/vertebra/framework/security/rate_limit.py && \
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/driver src/py/vertebra/extensions/sqlspec/native.py src/py/vertebra/db/driver src/py/vertebra/db/cloud src/py/vertebra/db/arrow.py src/py/vertebra/db/cdc.py && \
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py src/py/tests/unit/extensions/sqlspec/test_cache_hit.py src/py/tests/unit/extensions/sqlspec/test_driver.py src/py/tests/unit/extensions/sqlspec/test_reconcile.py src/py/tests/unit/extensions/sqlspec/test_storage.py src/py/tests/unit/db/test_arrow.py src/py/tests/unit/db/driver/test_contracts.py src/py/tests/unit/db/adapters/postgres/test_adapters.py src/py/tests/unit/db/adapters/redis_valkey/test_driver.py src/py/tests/unit/db/dialer/test_cloudsql_alloydb.py src/py/tests/unit/db/dbapi/test_dbapi.py -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

- **State**: `planned` (`status: stable`, `plan_revision: 3`, `plan_commit: f9db7db3`).
- **Critical path**: Two parallel waves (`Wave 1`: `t01`, `t05`, `t07`, `t08`, `t10`, `t11`, `t12`; `Wave 2`: `t02`, `t03`, `t04`, `t06` after `t01`, and `t09`, `t13` after `t08`; `t06` and `t09` also wait on `ch02:t08`).
- **Next step**: Begin execution after `ch03-rust-db-resp-storage-bundler` lands and sibling branch `refactor/relocate-native-extensions-and-pyprojects` is rebased; all 3 listed OKF knowledge chapters sync in `ch08:t09`.

[^root-spec]: `../../spec.md`
[^sqlspec-audit]: `../../research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md`
[^repo-audit]: `../../research/repo-wide-performance-and-debloat_20261219.md`
[^sqlspec-cfg]: `src/py/vertebra/extensions/sqlspec/driver/config.py::SyncAdapterConfig`
[^sqlspec-base]: `src/py/vertebra/extensions/sqlspec/driver/base.py::BaseSyncDriver`
[^sqlspec-ctx]: `src/py/vertebra/extensions/sqlspec/driver/contexts.py::InitializedConnections`
[^sqlspec-proj]: `src/py/vertebra/extensions/sqlspec/driver/projection.py`
[^sqlspec-native]: `src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin`
[^sqlspec-leases]: `src/py/vertebra/extensions/sqlspec/leases.py`
[^sqlspec-stmt]: `src/py/vertebra/extensions/sqlspec/statement.py`
[^sqlspec-reconcile]: `src/py/vertebra/extensions/sqlspec/reconcile.py`
[^sqlspec-storage]: `src/py/vertebra/extensions/sqlspec/storage.py`
[^sqlspec-arrow]: `src/py/vertebra/extensions/sqlspec/provider/arrow.py::_unlink_arrow_shm`
[^sec-ratelimit]: `src/py/vertebra/framework/security/rate_limit.py::SQLSpecRateLimitStore`
[^cli-sqlspec]: `src/py/vertebra/cli/sqlspec.py::_resolve_config_paths`
[^db-common]: `src/py/vertebra/db/driver/_common.py::CommonDriverMixin`
[^db-pg]: `src/py/vertebra/db/adapters/postgres/driver.py`
[^db-resp]: `src/py/vertebra/db/driver/resp.py`
[^db-cloud-common]: `src/py/vertebra/db/cloud/_common.py`
[^db-cloud-gcp]: `src/py/vertebra/db/cloud/gcp.py`
[^db-cdc]: `src/py/vertebra/db/cdc.py::ChangeFeed`
[^db-dbapi-sync]: `src/py/vertebra/db/dbapi/_sync.py`
