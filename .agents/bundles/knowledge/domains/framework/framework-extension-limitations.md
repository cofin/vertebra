---
type: Gotcha
title: Framework Extension Limitations
description: Operational boundaries across Django driver-free DatabaseWrapper backends, Flask-Caching extra requirements, Starlette/FastAPI init_app idempotency, SharedQueue macOS 31-byte POSIX SHM hashing, and optional host import gates.
status: stable
tags:
  - framework
  - extensions
  - django
  - flask
  - starlette
  - fastapi
  - shm
  - limitations
generated:
  by: flow/0.30.1
  at: "2026-11-17T05:50:00Z"
verified:
  - by: agent:executor
    at: "2026-12-20T20:55:00Z"
    commit: "712f80c60"
  - by: agent:executor
    at: "2026-12-19T18:35:00Z"
    commit: 48cc1425
  - by: agent:bb-executor
    at: "2026-12-17T23:30:00Z"
    commit: cd553e2a
  - by: agent:flow-executor
    at: "2026-11-17T05:50:00Z"
    commit: 5a833832
sources:
  - id: django-plugin
    resource: repo:python/vertebra/extensions/django/plugin.py::VertebraPlugin
    title: Django VertebraPlugin allowlisting all 8 Vertebra database backends
  - id: django-mysql-base
    resource: repo:python/vertebra/extensions/django/db/backends/mysql/base.py
    title: Driver-free Django MySQL BaseDatabaseWrapper subclass
  - id: django-oracle-base
    resource: repo:python/vertebra/extensions/django/db/backends/oracle/base.py
    title: Driver-free Django Oracle BaseDatabaseWrapper subclass
  - id: django-duckdb-base
    resource: repo:python/vertebra/extensions/django/db/backends/duckdb/base.py
    title: Self-contained Django DuckDB BaseDatabaseWrapper subclass
  - id: django-duckdb-ops
    resource: repo:python/vertebra/extensions/django/db/backends/duckdb/base.py::DuckDBOperations
    title: DuckDB Django sequence reset, ON DELETE rejection, and UTC-offset timezone shifts
  - id: django-bigquery-base
    resource: repo:python/vertebra/extensions/django/db/backends/bigquery/base.py
    title: Self-contained Django BigQuery BaseDatabaseWrapper subclass
  - id: django-spanner-base
    resource: repo:python/vertebra/extensions/django/db/backends/spanner/base.py
    title: Self-contained Django Cloud Spanner (GoogleSQL and Spangres) BaseDatabaseWrapper subclass
  - id: django-mssql-base
    resource: repo:python/vertebra/extensions/django/db/backends/mssql/base.py
    title: Self-contained Django SQL Server BaseDatabaseWrapper subclass
  - id: flask-cache-py
    resource: repo:python/vertebra/extensions/flask/cache.py
    title: Lazy FlaskCachingBackend subclassing flask_caching BaseCache
  - id: starlette-plugin-py
    resource: repo:python/vertebra/extensions/web/asgi_plugin.py::VertebraPlugin.init_app
    title: Starlette VertebraPlugin.init_app idempotency guard
  - id: fastapi-plugin-py
    resource: repo:python/vertebra/extensions/fastapi/plugin.py
    title: FastAPI VertebraPlugin.init_app idempotency guard
  - id: queue-ring-rs
    resource: repo:crates/vertebra-py/src/queue_ring.rs
    title: SharedQueue POSIX shared-memory path hashing and bounds
  - id: pyproject-toml
    resource: repo:pyproject.toml
    title: Companion-only extras declaration in pyproject.toml (no host framework extras)
  - id: litestar-vite-plugin-py
    resource: repo:python/vertebra/extensions/litestar/vite.py
    title: Slotted BundlerVitePlugin(VitePlugin) exposing client_aliases
  - id: litestar-direct-plan-py
    resource: repo:python/vertebra/extensions/litestar/fastpath.py::compile_direct_signature_plan
    title: Litestar direct signature plan body decoder and JSON encoding path
  - id: fastapi-fastpath-py
    resource: repo:python/vertebra/extensions/fastapi/fastpath.py
    title: FastAPI direct route response serializer and TypeAdapter fallback
  - id: router-generic-controller-py
    resource: repo:python/vertebra/framework/routing/router.py::Controller
    title: Generic Controller[T] TypeVar substitution and constructor factory wrapper
---

# Framework Extension Limitations

<!-- truth: start -->
- `VertebraPlugin` accepts all 8 self-contained Vertebra Django backends (`postgresql`, `mysql`, `oracle`, `sqlite3`, `duckdb`, `bigquery`, `spanner` GoogleSQL + Spangres, `mssql`) over `vertebra.db.dbapi` with zero `django-google-spanner`, `duckdb-engine`, `pyodbc`, `pymssql`, `MySQLdb`, `oracledb`, or `psycopg` dependencies and no `sys.modules` driver shims [^django-plugin] [^django-mysql-base] [^django-oracle-base] [^django-duckdb-base] [^django-bigquery-base] [^django-spanner-base] [^django-mssql-base].
- The Django DuckDB backend is verified live against `:memory:` DuckDB 2.0.1 with four engine constraints: inline FK DDL only (no `ALTER TABLE ... ADD CONSTRAINT FOREIGN KEY`), no `ON DELETE CASCADE`/`SET NULL`/`SET DEFAULT`, sequence reset detaches and reattaches the column default, and `_convert_field_to_tz` applies a constant UTC offset delta (`INTERVAL 1 SECOND * %s`) instead of `AT TIME ZONE` (which requires DuckDB's external `icu` extension) [^django-duckdb-base] [^django-duckdb-ops]. Live BigQuery, Spanner/Spangres, and SQL Server Django runs are verified offline with recording doubles and remain unverified against external servers in default CI [^django-bigquery-base] [^django-spanner-base] [^django-mssql-base].
- `vertebra.extensions.flask.cache.FlaskCachingBackend` subclasses `flask_caching.backends.base.BaseCache` lazily on attribute lookup and raises `MissingDependencyError` unless the app installs `flask-caching` [^flask-cache-py].
- `VertebraPlugin.init_app(app)` in Starlette and FastAPI tracks `app.state._vertebra_initialized` to avoid stacking duplicate lifespan wrappers or ASGI middleware; repeat calls in Starlette skip re-mounting health/docs/MCP routes while refreshing state and re-running `_finalize`, and FastAPI skips duplicate lifespan/middleware installation while re-applying `default_response_class` and `_finalize` (calling `ensure_finalized(app)` during lifespan when routes are added dynamically) [^starlette-plugin-py] [^fastapi-plugin-py].
- `SharedQueue` hashes logical ring names into 22-byte `/vtbq_<16-hex>` paths to stay under macOS's 31-byte POSIX `shm_open` limit (`#[cfg(unix)]`), defaults to `capacity=4096` and `slot_bytes=8192` (configurable via settings or `shm://` query parameters), caps record keys at `MAX_RECORD_KEY_BYTES` (`256`), and relies on 64-bit hash uniqueness across concurrent ring names; oversized payloads spill to `spill_dir` or auxiliary SHM segments only when `slot_bytes >= 64` (`SPILL_MIN_SLOT_BYTES`), raising on smaller slots [^queue-ring-rs].
- Framework extensions (`litestar`, `starlette`, `fastapi`, `flask`, `django`) keep host imports under `TYPE_CHECKING` and load them lazily via `ensure_module`, raising `MissingDependencyError` that names the host package when it is absent; Vertebra declares no extras for host frameworks [^pyproject-toml].
- `vertebra.extensions.litestar.vite.create_vite_plugin` binds the slotted `BundlerVitePlugin(VitePlugin)` subclass lazily via `ensure_module("litestar_vite", package="litestar-vite")` with no Vertebra `vite` extra, raising `MissingDependencyError` when `litestar-vite` is not installed [^litestar-vite-plugin-py].
- `python/vertebra/extensions/litestar/fastpath.py` builds cached `_PydanticBodyDecoder` request decoders and `_LitestarCompiledHandlerPlan.response_encoder` serializers (`_build_response_encoder` via `get_pydantic_serializer` or `get_pydantic_type_adapter(ret_hint).dump_json`) for `BaseModel`, Pydantic dataclasses, and custom `__get_pydantic_core_schema__` types, falling back to `encode_json_bytes` only when `ret_hint` is untyped or not a Pydantic schema type [^litestar-direct-plan-py].
- In `python/vertebra/extensions/fastapi/fastpath.py`, real `FastAPI` routes with return annotations populate `route.response_field` (`_build_response_serializer` uses `response_field._type_adapter`), so the `get_pydantic_type_adapter(return_annotation)` response serializer branch applies only when `response_field is None` and `response_model is None`; `is_bypass_eligible` now supports security dependencies and `SecurityScopes` while excluding routes with custom middleware, custom exception handlers, unsupported params, or unsupported response models [^fastapi-fastpath-py].
- Generic `Controller[T]` specialization in `python/vertebra/framework/routing/router.py` removes `__wrapped__` from specialized method wrappers and uses a factory wrapper (`_create_controller`) for specialized constructor DI (`Provider`), while `litestar/fastpath.py` substitutes resolved controller `TypeVar` bindings and falls back (`returns None`) whenever any parameter or return hint retains an unresolved `TypeVar` [^router-generic-controller-py] [^litestar-direct-plan-py].
<!-- truth: end -->

## Operational Boundaries

- **Driver-Free Django Database Backends**: [`VertebraPlugin`](../../../../../python/vertebra/extensions/django/plugin.py)[^django-plugin] accepts all 8 Vertebra Django backends (`postgresql`, `mysql`, `sqlite3`, `oracle`, `duckdb`, `bigquery`, `spanner`, `mssql`) with zero third-party driver packages (`django-google-spanner`, `duckdb-engine`, `pyodbc`, `pymssql`, `MySQLdb`, `oracledb`, `psycopg`) and no `sys.modules` shims. [`mysql`](../../../../../python/vertebra/extensions/django/db/backends/mysql/base.py)[^django-mysql-base], [`oracle`](../../../../../python/vertebra/extensions/django/db/backends/oracle/base.py)[^django-oracle-base], [`duckdb`](../../../../../python/vertebra/extensions/django/db/backends/duckdb/base.py)[^django-duckdb-base], [`bigquery`](../../../../../python/vertebra/extensions/django/db/backends/bigquery/base.py)[^django-bigquery-base], [`spanner`](../../../../../python/vertebra/extensions/django/db/backends/spanner/base.py)[^django-spanner-base] (GoogleSQL and Spangres dialects), and [`mssql`](../../../../../python/vertebra/extensions/django/db/backends/mssql/base.py)[^django-mssql-base] subclass Django's `BaseDatabaseWrapper` directly over `vertebra.db.dbapi`, while `postgresql` and `sqlite3` subclass Django's built-in wrappers.
  - **DuckDB 2.0.1 Live Caveats**: The DuckDB backend is verified live against `:memory:` DuckDB 2.0.1. Because DuckDB does not support `ALTER TABLE ... ADD CONSTRAINT FOREIGN KEY` or `ON DELETE CASCADE`/`SET NULL`/`SET DEFAULT`, `DuckDBSchemaEditor` emits inline foreign keys on `CREATE TABLE` and `DuckDBOperations.fk_on_delete_sql` raises `NotImplementedError` for non-empty clauses [^django-duckdb-ops]. `sequence_reset_by_name_sql` drops the column default, recreates the sequence at `1`, and reattaches `nextval(...)` [^django-duckdb-ops]. `_convert_field_to_tz` shifts timestamps by a constant UTC offset (`INTERVAL 1 SECOND * %s`) rather than `AT TIME ZONE` because `AT TIME ZONE` requires DuckDB's external `icu` extension [^django-duckdb-ops].
  - **Offline-Verified Cloud & Vendor Backends**: BigQuery, Spanner/Spangres, and SQL Server Django backends are verified offline with recording doubles; live cloud and vendor Django runs remain unverified in default CI.
- **`flask-caching` Requirement**: [`FlaskCachingBackend`](../../../../../python/vertebra/extensions/flask/cache.py)[^flask-cache-py] binds `flask_caching.backends.base.BaseCache` inside `__getattr__`. Installing `flask` alone without `flask-caching` allows importing `vertebra.extensions.flask.cache.CacheBackend`, but resolving `FlaskCachingBackend` raises `MissingDependencyError` naming `flask-caching`.
- **`init_app` Idempotency Scope**: In Starlette [`VertebraPlugin.init_app`](../../../../../python/vertebra/extensions/web/asgi_plugin.py)[^starlette-plugin-py], repeat calls skip re-mounting health, docs, and MCP routes once `app.state._vertebra_initialized` is set while refreshing state, lifespan/middleware attachment, and `_finalize(...)`. In FastAPI [`VertebraPlugin.init_app`](../../../../../python/vertebra/extensions/fastapi/plugin.py)[^fastapi-plugin-py], lifespan wrapping and `_install_asgi_middleware` run only once while `default_response_class` and `_finalize(...)` re-evaluate on subsequent calls (and `ensure_finalized(app)` tracks route signatures during lifespan).
- **`SharedQueue` Platform & Spill Limits**: [`queue_ring.rs`](../../../../../crates/vertebra-py/src/queue_ring.rs)[^queue-ring-rs] targets Unix `shm_open` (`#[cfg(unix)]`) and maps any ring name to `/vtbq_<digest:016x>` via `stable_hash64`. Names are bounded below macOS's 31-byte limit, record keys are capped at `256` bytes, oversized payloads spill to `spill_dir` files or auxiliary SHM segments when `slot_bytes >= 64` (raising on smaller slots or full rings), and hash collisions between unrelated logical names would alias the same segment. `SharedQueue::list_records_inner` releases `record_lock` between 32-spill batches, so a key deleted and re-inserted at a higher slot mid-scan can appear twice. `SharedQueue::wait()` returns `False` when woken by `close()`.
- **Django wrapper and channel-layer ordering**: In `python/vertebra/extensions/django/db/backends/__init__.py`, `settings_dict` and `pooler_config` are thread-local during `schema_editor()`, while `wrapper.connection` stays per-wrapper to match Django's single-thread-per-`BaseDatabaseWrapper` contract. In `python/vertebra/extensions/django/channels.py`, `_channels` relies on `OrderedDict` recency order maintained under `self._lock`. Direct external mutation of `last_active` without reordering can delay pruning.
- **Shared web cache adapter storage**: In `python/vertebra/extensions/web/cache_store.py`, `LockedCacheStoreAdapter` delegates directly to `SyncCacheStore` when neither `async_driver` nor `sync_driver` is set, without populating `_entries` or holding `self._lock`. The locked `_entries` LRU is used only for `async_driver` and `sync_driver`.
- **Optional Host Import Gates**: Every framework extension package isolates host imports behind `TYPE_CHECKING` and `ensure_module` without importing sibling framework extensions or `vertebra.extensions.alchemy`; calling an adapter without its host wheel installed fails with `MissingDependencyError`.
- **`BundlerVitePlugin` Lazy Binding**: [`create_vite_plugin`](../../../../../python/vertebra/extensions/litestar/vite.py)[^litestar-vite-plugin-py] loads `litestar_vite` via `ensure_module("litestar_vite", package="litestar-vite")` and dynamically subclasses `litestar_vite.VitePlugin` as `BundlerVitePlugin` with `__slots__ = ("client_aliases",)` so `isinstance(plugin, VitePlugin)` stays `True` without modifying `litestar_vite.ViteConfig`.

Current framework extension capabilities live in [Framework Extensions: Litestar, Starlette, FastAPI, Flask, and Django](../extensions/litestar.md) and [Distributed Queues, Cron Leader Election & Transactional Email](distributed-queues-and-email.md).

[^django-plugin]: `python/vertebra/extensions/django/plugin.py::VertebraPlugin` — Django `VertebraPlugin` allowlisting all 8 Vertebra database backends.
[^django-mysql-base]: `python/vertebra/extensions/django/db/backends/mysql/base.py` — Driver-free Django MySQL `BaseDatabaseWrapper` subclass.
[^django-oracle-base]: `python/vertebra/extensions/django/db/backends/oracle/base.py` — Driver-free Django Oracle `BaseDatabaseWrapper` subclass.
[^django-duckdb-base]: `python/vertebra/extensions/django/db/backends/duckdb/base.py` — Self-contained Django DuckDB `BaseDatabaseWrapper` subclass.
[^django-duckdb-ops]: `python/vertebra/extensions/django/db/backends/duckdb/base.py::DuckDBOperations` — DuckDB Django sequence reset, `ON DELETE` rejection, and UTC-offset timezone shifts.
[^django-bigquery-base]: `python/vertebra/extensions/django/db/backends/bigquery/base.py` — Self-contained Django BigQuery `BaseDatabaseWrapper` subclass.
[^django-spanner-base]: `python/vertebra/extensions/django/db/backends/spanner/base.py` — Self-contained Django Cloud Spanner (GoogleSQL and Spangres) `BaseDatabaseWrapper` subclass.
[^django-mssql-base]: `python/vertebra/extensions/django/db/backends/mssql/base.py` — Self-contained Django SQL Server `BaseDatabaseWrapper` subclass.
[^flask-cache-py]: `python/vertebra/extensions/flask/cache.py` — Lazy `FlaskCachingBackend` subclassing `flask_caching.backends.base.BaseCache`.
[^starlette-plugin-py]: `python/vertebra/extensions/web/asgi_plugin.py::VertebraPlugin.init_app` — Starlette `VertebraPlugin.init_app` idempotency guard.
[^fastapi-plugin-py]: `python/vertebra/extensions/fastapi/plugin.py` — FastAPI `VertebraPlugin.init_app` idempotency guard.
[^queue-ring-rs]: `crates/vertebra-py/src/queue_ring.rs` — `SharedQueue` POSIX shared-memory path hashing and capacity bounds.
[^pyproject-toml]: `pyproject.toml` — Companion-only extras declaration (no host framework extras).
[^litestar-vite-plugin-py]: `python/vertebra/extensions/litestar/vite.py` — Slotted `BundlerVitePlugin(VitePlugin)` exposing `client_aliases`.
[^litestar-direct-plan-py]: `python/vertebra/extensions/litestar/fastpath.py::compile_direct_signature_plan` — Litestar direct signature plan body decoder and JSON encoding path.
[^fastapi-fastpath-py]: `python/vertebra/extensions/fastapi/fastpath.py` — FastAPI direct route response serializer and TypeAdapter fallback.
[^router-generic-controller-py]: `python/vertebra/framework/routing/router.py::Controller` — Generic `Controller[T]` `TypeVar` substitution and constructor factory wrapper.
