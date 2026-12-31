---
type: Knowledge
title: Advanced Alchemy & Cache Limitations
description: Operational boundaries for SQLAlchemy query_cache_size, SharedCache 128-byte key and configurable overflow value limits, SHM LeaseBroker invalidation rings, and Advanced Alchemy 1.13.0b5+ integration caveats.
status: stable
tags:
  - domains
  - extensions
  - alchemy
  - cache
  - limitations
generated:
  by: flow/0.30.1
  at: "2026-11-17T02:30:00Z"
x-last_reviewed_commit: 8be11953
verified:
  - by: agent:executor
    at: "2026-12-20T20:55:00Z"
    commit: "712f80c60"
  - by: agent:executor
    at: "2026-12-19T18:45:00Z"
    commit: "48cc1425"
  - by: agent:bb-learn
    at: "2026-12-19T01:40:00Z"
    commit: "d8aee2ad7"
  - by: agent:coordinator
    at: "2026-12-08T02:15:00Z"
    commit: 8be11953
  - by: agent:flow-executor
    at: "2026-11-22T04:55:00Z"
    commit: 8f9a6a68
  - by: agent:flow-executor
    at: "2026-11-18T14:25:00Z"
    commit: 7ae5ae50
sources:
  - id: src-pyproject
    resource: repo:pyproject.toml
    title: Advanced Alchemy >=1.13.0b5 PyPI dependency floor without upstream git pins
  - id: src-rs-broker
    resource: repo:crates/vertebra-core/src/broker/cache/mod.rs
    title: Native SHM_CACHE_MAX_KEY_BYTES (128), inline 856-byte slots, and overflow ring arena bounds
  - id: src-cache-sync
    resource: repo:python/vertebra/cache/_sync.py
    title: SyncCacheStore facade over shared cache backends and SHM invalidation ring sync
  - id: src-cache-async
    resource: repo:python/vertebra/cache/_async.py
    title: AsyncCacheStore facade over shared cache backends and SHM invalidation ring sync
  - id: src-cache-keys
    resource: repo:python/vertebra/cache/keys.py
    title: BLAKE2b SHM key encoding, envelope codecs, and cache URL helpers
  - id: src-cache-backends
    resource: repo:python/vertebra/cache/backends.py
    title: Shared sync and async cache backends including SHM L1 eviction and LeaseBroker invalidation rings
  - id: src-extensions-alchemy-cache-py
    resource: repo:python/vertebra/extensions/alchemy/cache.py
    title: SyncCacheRegion, AsyncCacheRegion, and create_cache_config region factory
  - id: src-extensions-alchemy-plugin-py
    resource: repo:python/vertebra/extensions/alchemy/plugin.py
    title: Framework-aware Alchemy config factories and RoutingConfig passthrough
  - id: src-extensions-alchemy-init-py
    resource: repo:python/vertebra/extensions/alchemy/__init__.py
    title: Lazy exports for the Advanced Alchemy public surface
  - id: src-extensions-sqlalchemy-pg-py
    resource: repo:python/vertebra/extensions/sqlalchemy/dialects/postgresql.py
    title: PostgreSQL +vertebra dialect cast-rendering colspecs and BindTyping.RENDER_CASTS
  - id: src-extensions-sqlalchemy-types-py
    resource: repo:python/vertebra/extensions/sqlalchemy/types.py
    title: Custom PgVector and _SlottedVectorType.adapt() SQLAlchemy UserDefinedType definitions
  - id: src-extensions-sqlalchemy-duckdb-py
    resource: repo:python/vertebra/extensions/sqlalchemy/dialects/duckdb/dialect.py
    title: DuckDB +vertebra dialects built on SQLAlchemy PGDialect over the Vertebra DBAPI
  - id: src-extensions-sqlalchemy-mysql-py
    resource: repo:python/vertebra/extensions/sqlalchemy/dialects/mysql.py
    title: MySQL +vertebra dialect error extraction, charset detection, and disconnect checks
  - id: src-extensions-sqlalchemy-mssql-py
    resource: repo:python/vertebra/extensions/sqlalchemy/dialects/mssql.py
    title: SQL Server +vertebra dialect version lookup, OUTPUT nextset, and disconnect checks
  - id: src-extensions-alchemy-native-py
    resource: repo:python/vertebra/extensions/alchemy/native.py
    title: Native AlchemyPlugin same-thread sync before_send and after_exception hooks
  - id: src-extensions-sqlalchemy-alembic-impl
    resource: repo:python/vertebra/extensions/sqlalchemy/alembic/impl.py::BigQueryAlembicImpl
    title: Self-contained BigQueryAlembicImpl direct registration without third-party dialect imports
---

# Advanced Alchemy & Cache Limitations

<!-- truth: start -->
- SQLAlchemy compiled statement caching stays process-local via `query_cache_size` because SQLAlchemy provides no cross-process compiled-statement or result-cache hook [^src-extensions-alchemy-cache-py].
- `SharedCache` enforces `128`-byte keys (`SHM_CACHE_MAX_KEY_BYTES`), `856`-byte inline slots (`SHM_CACHE_INLINE_VALUE_BYTES`), and configurable `max_value_bytes` (default `64 KiB` backed by a `4 MiB` FIFO-by-overwrite overflow ring arena on `shm://` stores); `vertebra.cache` hashes oversized keys with `blake2b` in `keys.py` and evicts stale SHM L1 entries on writes above `max_value_bytes` in `backends.py` [^src-rs-broker] [^src-cache-keys] [^src-cache-backends].
- `SyncCacheStore` and `AsyncCacheStore` attach a `LeaseBroker` invalidation channel table (`attach_lease_table`) for `shm://` backends and drain `drain_invalidations()` frames (`_sync_shm_invalidations`) on reads/writes to evict matching local L1 entries; `SyncCacheRegion` / `AsyncCacheRegion` inherit this when backed by an SHM-enabled store, whereas `memory://` L1 paired with non-SHM L2 without invalidation listeners relies on TTL expiry or explicit `delete` / `clear` calls [^src-cache-sync] [^src-cache-async] [^src-cache-backends] [^src-extensions-alchemy-cache-py].
- `pyproject.toml` declares `"advanced-alchemy>=1.13.0b5"` from PyPI with zero `[tool.uv.sources]` upstream git pins [^src-pyproject].
- Encrypted `CursorFilter(..., encrypted=True)` pagination tokens in `advanced-alchemy>=1.13.0b5` use AES-256-GCM and require `cryptography` (`advanced-alchemy[cryptography]` or installing `cryptography`), raising `MissingDependencyError` when absent [^src-pyproject].
- SQLAlchemy's `util.get_cls_kwargs()` inspects positional-or-keyword `__init__` arguments only, so `SyncBrokerPool` and `AsyncBrokerPool` declare `pool_size` and `max_overflow` before `*`, while `BigQuery` and `Spanner` inherit `_resolve_broker_pool_class` from `dialects/_base.py` with `_use_null_pool_when_unbrokered = True` [^src-extensions-alchemy-plugin-py].
- `PgVector` (alongside `Vector`, `HalfVector`, `SparseVector`, `OracleVector`, and `SpannerVector`) inherits `_SlottedVectorType.adapt()` in `types.py`, preserving slotted attributes (`dimensions`, `column_name`, `precision`, `binary_format`) when SQLAlchemy adapts `PgVector(dim)` to `_PGVectorCast` [^src-extensions-sqlalchemy-pg-py] [^src-extensions-sqlalchemy-types-py].
- `SyncDuckDBDialect` and `AsyncDuckDBDialect` in `dialects/duckdb/dialect.py` build on SQLAlchemy `PGDialect` with no `duckdb_engine` dependency. `DuckDBDialectBase` leaves `do_begin()` to DBAPI execution, pings with `SELECT 1` instead of reading `.closed`, and restores `/:memory:` in `create_connect_args()` after SQLAlchemy `URL.render_as_string()` percent-encodes it as `/%3Amemory%3A`, so `:memory:` stays in-memory on `vertebra.db.adapters.duckdb._native` [^src-extensions-sqlalchemy-duckdb-py].
- `BaseMySQLDialect.initialize()` calls `_detect_charset()`, which raises `NotImplementedError` on SQLAlchemy's base MySQL dialect; `_MySQLDialectMixin` provides `_detect_charset()` alongside `_extract_error_code()` so `mysql+vertebra://` and `mysql+vertebra_async://` initialize cleanly without a `pymysql` driver [^src-extensions-sqlalchemy-mysql-py].
- `StructuredJSON` overrides `bind_processor()` and `result_processor()` to bypass `sqltypes.JSON`'s `json.dumps`/`json.loads` wrappers when delegating DDL and `jsonb()`/`json()` SQL expressions to `sqlite.JSONB()`, `postgresql.JSONB()`, and `oracle.JSON()` [^src-extensions-sqlalchemy-types-py].
- `alembic/impl.py` registers `BigQueryAlembicImpl` (`__dialect__ = "bigquery"`, `transactional_ddl = False`) directly as a self-contained `DefaultImpl` subclass with zero dependency on or import of `sqlalchemy_bigquery` [^src-extensions-sqlalchemy-alembic-impl].
- `vertebra.utils.type_guards.is_pydantic_model` returns `True` for both `pydantic.BaseModel` and `@pydantic.dataclasses.dataclass` because both expose `__pydantic_validator__`; `SchemaServiceMixin` filters with `is_pydantic_model(schema_type) and not is_dataclass(schema_type)` so `@pydantic.dataclasses.dataclass` continues delegating to `ResultConverter.to_schema` (`ResultConverter` rejects single `Row` for Pydantic dataclasses upstream because `Row` subclasses `Sequence`).
- SQLAlchemy 2.1 `Row` is `Generic[Unpack[_Ts]]` (`TypeVarTuple`) and subclasses `Sequence`, so `SchemaServiceMixin.to_schema` overloads type `Row[*tuple[Any, ...]]` for `schema_type`-typed and `Sequence[Row[...]]` calls while omitting a single-`Row` `schema_type=None` overload to avoid mypy `overload-overlap` against `Sequence[ModelOrRowMappingT]` (runtime `_is_batch_sequence` still excludes `Row` and returns single `Row` unchanged).
<!-- truth: end -->

## Operational Boundaries

- **Process-Local `query_cache_size`**: SQLAlchemy caches compiled SQL constructs per engine inside each Python worker process via `query_cache_size`. Vertebra does not serialize compiled SQLAlchemy statements or query results into shared memory.
- **`SharedCache` Key and Value Size Bounds**: Native [`broker/cache.rs`](../../../../../crates/vertebra-core/src/broker/cache/mod.rs)[^src-rs-broker] limits shared-memory keys to `128` bytes (`SHM_CACHE_MAX_KEY_BYTES`), stores values up to `856` bytes inline, and stores larger values up to the configured `max_value_bytes` (default `64 KiB`, `4 MiB` overflow ring arena on `shm://` stores) in a contiguous FIFO-by-overwrite ring. [`SyncCacheStore`](../../../../../python/vertebra/cache/_sync.py)[^src-cache-sync] and `AsyncCacheStore` delegate to [`keys.py`](../../../../../python/vertebra/cache/keys.py)[^src-cache-keys] (`_encode_shm_key`, hashing keys above `128` UTF-8 bytes with `hashlib.blake2b` while keeping a bounded namespace prefix) and [`backends.py`](../../../../../python/vertebra/cache/backends.py)[^src-cache-backends] (`_SyncSharedBackend` / `_AsyncSharedBackend`). When a payload exceeds the segment's `max_value_bytes`, SHM `set()` deletes any stale entry and `add()` returns `False`, while L1 `shm://` stores evict the key and serve from L2.
- **SHM `LeaseBroker` Cache Invalidation Rings**: [`SyncCacheStore`](../../../../../python/vertebra/cache/_sync.py)[^src-cache-sync] and [`AsyncCacheStore`](../../../../../python/vertebra/cache/_async.py)[^src-cache-async] attach a `LeaseBroker` channel table (`attach_lease_table`) via [`backends.py`](../../../../../python/vertebra/cache/backends.py)[^src-cache-backends] for `shm://` backends, drain `drain_invalidations()` frames in `_sync_shm_invalidations()`, and fan frames out across in-process listeners sharing `(shm_name, key_prefix)` to evict local L1 entries. `_sync_shm_invalidations()` holds `_SHM_FANOUT_LOCK` around `drain_fn()` because `SharedCache` and `LeaseBroker` do not expose a non-destructive invalidation peek counter. [`alchemy/cache.py`](../../../../../python/vertebra/extensions/alchemy/cache.py)[^src-extensions-alchemy-cache-py] delegates directly to those stores; only `memory://` L1 paired with non-SHM L2 without invalidation listeners relies on `default_ttl` or explicit `delete` / `clear` calls.
- **Cache `incr_existing` and `ObjectBackend.incr` atomicity**: SHM `incr_existing` delegates directly to native `SharedCache.incr_existing`, which updates live integer entries atomically under the entry's odd-sequence CAS and preserves `expiry_ns` [^src-cache-backends] [^src-rs-broker]. `ObjectBackend.incr` uses `head`, `get`, and `head` with `size`, `sha256`, `md5`, and `if_match` because no native `get_with_meta` exists. That leaves a theoretical same-size, same-mtime, no-checksum `v1 -> v2 -> v1` ABA window on content-hash ETags.
- **Alchemy broker async-handle detection**: In `python/vertebra/extensions/alchemy/broker.py`, a plain Python class with a sync `def rollback(self)` returning a `Future` and no `async def`, `__aenter__`, `__aiter__`, or `is_async=True` is offloaded like a blocking sync session. If that call returns an `Awaitable`, it closes any coroutine and raises `TypeError`. Callers must define `async def` or expose an async handle marker.
- **`advanced-alchemy>=1.13.0b5` PyPI Floor**: [`pyproject.toml`](../../../../../pyproject.toml)[^src-pyproject] declares `"advanced-alchemy>=1.13.0b5"` from PyPI without upstream git pins, exposing late-bound `sqlalchemy.create_engine` / `create_async_engine` factories for OpenTelemetry instrumentation, `ServiceGroup`, `FilterSet` (`advanced_alchemy.filters`), `RelationshipFilter`, `SchemaDumpConfig`, `SQLAlchemyStore.delete_expired`, `CursorPagination` overloads on `ResultConverter.to_schema`, public `advanced_alchemy.cache` exports (`NO_VALUE`, `SyncCacheRegionProtocol`, `AsyncCacheRegionProtocol`), `AuditColumnsIndexed`, `Bool`, AES-256-GCM encrypted `CursorFilter` tokens (requiring `cryptography` / `advanced-alchemy[cryptography]` when `encrypted=True`), single-pass UTF-8 `BLOB`-transport `ORA_JSONB` (`use_blob=True` for legacy `BLOB` columns), and Spanner/CockroachDB `IntegrityError` mapping.
- **`RoutingAsyncSession` Direct Instantiation**: Direct `RoutingAsyncSession` instantiation succeeds on SQLAlchemy `2.1+` with `session.bind is None` ([`plugin.py`](../../../../../python/vertebra/extensions/alchemy/plugin.py)[^src-extensions-alchemy-plugin-py], [`alchemy/__init__.py`](../../../../../python/vertebra/extensions/alchemy/__init__.py)[^src-extensions-alchemy-init-py]).
- **`_SlottedVectorType` Slotted `adapt()` Preservation**: [`PgVector`](../../../../../python/vertebra/extensions/sqlalchemy/types.py)[^src-extensions-sqlalchemy-types-py] (and `Vector`, `HalfVector`, `SparseVector`, `OracleVector`, `SpannerVector`) inherits `_SlottedVectorType.adapt()`, which preserves `("dimensions", "column_name", "precision", "binary_format")` across SQLAlchemy `adapt()` calls so adapting `PgVector(dim)` to [`_PGVectorCast`](../../../../../python/vertebra/extensions/sqlalchemy/dialects/postgresql.py)[^src-extensions-sqlalchemy-pg-py] retains `dimensions`.
- **DuckDB Dialect DBAPI & `:memory:` Adaptation**: [`dialect.py`](../../../../../python/vertebra/extensions/sqlalchemy/dialects/duckdb/dialect.py)[^src-extensions-sqlalchemy-duckdb-py] defines `DuckDBDialectBase` and `DuckDBExecutionContext` directly on SQLAlchemy `PGDialect` and `PGExecutionContext`, without `duckdb_engine`. It overrides `initialize()`, `do_begin()`, `do_rollback()`, `do_ping()`, the isolation-level hooks, and `DuckDBExecutionContext._log_notices()` because the Vertebra DBAPI adapters expose no `.begin()`, `.closed`, or psycopg2-style `notices`, and DuckDB does not answer PostgreSQL-only `SHOW` queries. `create_connect_args()` restores `/:memory:` after SQLAlchemy `URL.render_as_string()` percent-encodes it into `/%3Amemory%3A`, which would otherwise open an on-disk database file.
- **SQL Server & MySQL Dialect Hooks**: [`mssql.py`](../../../../../python/vertebra/extensions/sqlalchemy/dialects/mssql.py)[^src-extensions-sqlalchemy-mssql-py] bounds `nextset()` retries in `MSSQLExecutionContext.post_exec()` to 16 iterations and falls back from `SERVERPROPERTY('ProductVersion')` to `@@VERSION`; [`mysql.py`](../../../../../python/vertebra/extensions/sqlalchemy/dialects/mysql.py)[^src-extensions-sqlalchemy-mysql-py] implements `_detect_charset()` defaulting to `utf8mb4` when a driver does not expose `character_set_name()`.
- **Native `AlchemyPlugin` Sync Hook Thread Affinity**: [`native.py`](../../../../../python/vertebra/extensions/alchemy/native.py)[^src-extensions-alchemy-native-py] runs synchronous `before_send` and `after_exception` lifecycle hooks on the calling thread rather than hopping across worker threads so thread-affine SQLAlchemy sessions commit and roll back safely.
- **`SchemaServiceMixin` Pydantic Dataclass & SQLAlchemy 2.1 `Row` Typing Caveats**: [`alchemy/cache.py`](../../../../../python/vertebra/extensions/alchemy/cache.py)[^src-extensions-alchemy-cache-py] gates `BaseModel` fast-path batching with `is_pydantic_model(schema_type) and not is_dataclass(schema_type)` because `is_pydantic_model` matches `@pydantic.dataclasses.dataclass` (`__pydantic_validator__`), which rejects non-dict inputs even with `from_attributes=True`. Its `to_schema` overloads use `Row[*tuple[Any, ...]]` for variadic SQLAlchemy 2.1 `Row` tuples and rely on runtime `_is_batch_sequence` (rather than a separate `Row` `schema_type=None` overload that triggers mypy `overload-overlap` with `Sequence[ModelOrRowMappingT]`) to return single `Row` values unchanged.

[^src-pyproject]: `pyproject.toml` — Advanced Alchemy `>=1.13.0b5` PyPI dependency floor without upstream git pins.
[^src-rs-broker]: `crates/vertebra-core/src/broker/cache/mod.rs` — Native `SHM_CACHE_MAX_KEY_BYTES` (`128`), inline `856`-byte slots, and overflow ring arena bounds.
[^src-cache-sync]: `python/vertebra/cache/_sync.py` — `SyncCacheStore` facade over shared cache backends and SHM invalidation ring sync.
[^src-cache-async]: `python/vertebra/cache/_async.py` — `AsyncCacheStore` facade over shared cache backends and SHM invalidation ring sync.
[^src-cache-keys]: `python/vertebra/cache/keys.py` — BLAKE2b SHM key encoding, envelope codecs, and cache URL helpers.
[^src-cache-backends]: `python/vertebra/cache/backends.py` — Shared sync and async cache backends including SHM L1 eviction and `LeaseBroker` invalidation rings.
[^src-extensions-alchemy-cache-py]: `python/vertebra/extensions/alchemy/cache.py` — `SyncCacheRegion`, `AsyncCacheRegion`, and `create_cache_config` region factory.
[^src-extensions-alchemy-plugin-py]: `python/vertebra/extensions/alchemy/plugin.py` — Framework-aware Alchemy config factories and `RoutingConfig` passthrough.
[^src-extensions-alchemy-init-py]: `python/vertebra/extensions/alchemy/__init__.py` — Lazy exports for the Advanced Alchemy public surface.
[^src-extensions-sqlalchemy-pg-py]: `python/vertebra/extensions/sqlalchemy/dialects/postgresql.py` — PostgreSQL `+vertebra` dialect cast-rendering `colspecs` and `BindTyping.RENDER_CASTS`.
[^src-extensions-sqlalchemy-types-py]: `python/vertebra/extensions/sqlalchemy/types.py` — Custom `PgVector` and `_SlottedVectorType.adapt()` SQLAlchemy `UserDefinedType` definitions.
[^src-extensions-sqlalchemy-duckdb-py]: `python/vertebra/extensions/sqlalchemy/dialects/duckdb/dialect.py` — DuckDB `+vertebra` dialects built on SQLAlchemy `PGDialect` over the Vertebra DBAPI.
[^src-extensions-sqlalchemy-mysql-py]: `python/vertebra/extensions/sqlalchemy/dialects/mysql.py` — MySQL `+vertebra` dialect error extraction, charset detection, and disconnect checks.
[^src-extensions-sqlalchemy-mssql-py]: `python/vertebra/extensions/sqlalchemy/dialects/mssql.py` — SQL Server `+vertebra` dialect version lookup, `OUTPUT` `nextset`, and disconnect checks.
[^src-extensions-alchemy-native-py]: `python/vertebra/extensions/alchemy/native.py` — Native `AlchemyPlugin` same-thread sync `before_send` and `after_exception` hooks.
[^src-extensions-sqlalchemy-alembic-impl]: `python/vertebra/extensions/sqlalchemy/alembic/impl.py::BigQueryAlembicImpl` — Self-contained `BigQueryAlembicImpl` direct registration without third-party dialect imports.
