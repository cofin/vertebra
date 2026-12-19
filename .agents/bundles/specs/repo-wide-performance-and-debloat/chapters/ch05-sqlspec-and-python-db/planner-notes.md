## Files Written

- `chapters/ch05-sqlspec-and-python-db/spec.md`
- `chapters/ch05-sqlspec-and-python-db/tasks/t01-sqlspec-core-hotpaths-and-helpers.md`
- `chapters/ch05-sqlspec-and-python-db/tasks/t02-sqlspec-adapters-config-core-datadict.md`
- `chapters/ch05-sqlspec-and-python-db/tasks/t03-sqlspec-adapters-driver-typing-rawselect.md`
- `chapters/ch05-sqlspec-and-python-db/tasks/t04-sqlspec-stores-litestar-ratelimit-sql.md`
- `chapters/ch05-sqlspec-and-python-db/tasks/t05-sqlspec-events-consolidation.md`
- `chapters/ch05-sqlspec-and-python-db/tasks/t06-sqlspec-proxy-provider-arrow-shm.md`
- `chapters/ch05-sqlspec-and-python-db/tasks/t07-sqlspec-leases-statement-reconcile-storage-cli.md`
- `chapters/ch05-sqlspec-and-python-db/tasks/t08-db-core-traceparent-fetchstructs-and-single-row.md`
- `chapters/ch05-sqlspec-and-python-db/tasks/t09-db-mysql-mssql-bigquery-mongodb-arrow.md`
- `chapters/ch05-sqlspec-and-python-db/tasks/t10-db-resp-drivers-fastpath-and-locking.md`
- `chapters/ch05-sqlspec-and-python-db/tasks/t11-db-cloud-dialers-caching-and-hardening.md`
- `chapters/ch05-sqlspec-and-python-db/tasks/t12-db-pipelines-cdc-and-change-streams.md`
- `chapters/ch05-sqlspec-and-python-db/tasks/t13-db-queues-dbapi-and-adapter-debloat.md`

## Task Summaries

- `ch05:t01`: Delete pass-through replica methods on `SyncAdapterConfig`/`AsyncAdapterConfig`, add guarded `_stmt_cache` projection/wire fast paths with `_CLOSED_CONNECTION` and `_mark_closed()` guards, fuse 12-engine `provide_session()`, guard `_execute_many_hit_executor`, and introduce `driver/_helpers.py`.
- `ch05:t02`: Apply SQLSpec debloat Streams 1, 2, and 7 across all 12 adapters (`config.py`, `core.py`, `data_dictionary.py`) preserving typed `__init__` DX and 1-line `map_native_database_exception` re-exports.
- `ch05:t03`: Broaden `_enable_raw_select_executor` to 8 more SQLSpec engines (aligning Oracle `execute` identity), replace uncached `inspect.signature()` calls, and apply Stream 3 pure driver mixins and shared `TypedDict` bases.
- `ch05:t04`: Pre-format static SQL in `__init__` across `store.py`, `litestar.py`, 12 `adapters/*/litestar.py`, and `SQLSpecRateLimitStore` (`framework/security/rate_limit.py:522-677`, switching to `select_value`) with Stream 4 declarative consolidation.
- `ch05:t05`: Execute SQLSpec Stream 5 consolidating shared events backends and `AdapterEventQueueStore` across `events.py` and 12 `adapters/*/events.py`.
- `ch05:t06`: Execute SQLSpec Stream 6 across `proxy/` and `provider/`, add `Proxy*Driver` `_stmt_cache` fast paths, skip redundant tuple copy, fix macOS POSIX SHM unlink, precompile regex, and add `EPERM` inline fallback in `provider/arrow.py`.
- `ch05:t07`: Optimize `leases.py` (drop `@runtime_checkable` & per-call `iscoroutinefunction`, add `release_sync` in `release_lease_async`), remove outer `RLock` in `statement.py`, fix `reconcile.py:210-218` nested `ctx_ext` drop, O(1) `list_page` in `storage.py`, fix `cli/sqlspec.py` `sys.path` leak, apply Stream 8 grouped lazy exports across 14 `__init__.py` files, and remove 10 stale `__pycache__`-only dirs.
- `ch05:t08`: Change `CommonDriverMixin._annotate_sql` default to `propagate_trace=False` so OTel tracing stops busting PG prepared statements, wire `select(schema_type=T)` to native `fetch_structs` on PG/SQLite/DuckDB, hydrate a single row in `select_one`/`select_one_or_none`, and offload sync brokers in `_acquire_broker_lease_async`.
- `ch05:t09`: Eliminate MySQL/MSSQL throwaway cursor closures, streaming `list()` buffering, `AsyncMySQLDriver._get_client_sync` coroutine leak, and double `release_lease()`; strip BigQuery identity `_prepare_sql_and_params` cache; switch MongoDB raw BSON check to zero-copy `memoryview`; fix `ArrowCursor.from_rows` triple-buffering and 3.14t cache lock.
- `ch05:t10`: Cache `_token_provider` on RESP drivers to remove per-command closures and `@runtime_checkable` checks, cache `_resolve_resp_native`, fix `attach_broker` `_broker_kind` bug, and lock `_apply_token`.
- `ch05:t11`: Cache Cloud SQL/AlloyDB `ssl.SSLContext` and AWS SigV4 credentials, harden `_post_urllib` against redirects/DoS, fix AlloyDB short-read `recv(4)`/frame-length cap/lazy per-loop `asyncio.Lock`, and trim `db/cloud/` boilerplate.
- `ch05:t12`: Move `ChangeFeed.publish_event` spill `ObjectStore.put()` outside `_id_lock`, fix nested pipeline savepoint collisions, and consolidate 9 SQL `pipeline.py` clones and 6 `change_stream.py` modules into shared bases.
- `ch05:t13`: Replace the 320-LOC `_SUPPORTED_CONNECT_ARGS_BY_DIALECT` table via `msgspec.structs.fields`, consolidate `spanner`/`mongodb` queues onto shared scaffolding, and trim remaining driver boilerplate across `spanner`, `oracle`, `db2`, `sybase`, and `databricks`.

## Root Spec Issues

- Cross-chapter file ownership notes to verify during cross-chapter review:
  - **Cross-chapter file overlap (`ch05:t04` vs `ch07:t05`)**: Both `ch05:t04` (`SQLSpecRateLimitStore` `:522-677`) and `ch07:t05` (`KVRateLimitStore`/`MemoryRateLimitStore`) list `src/py/vertebra/framework/security/rate_limit.py` and `src/py/tests/unit/framework/security/test_rate_limit.py`, while `ch07` currently depends only on `ch03` and `ch04` (not `ch05`). Add `depends_on: ["ch05:t04"]` on `ch07:t05` (or serialize them during cross-chapter reconciliation) so they never execute concurrently.
  - `src/py/vertebra/cli/sqlspec.py` is owned by `ch05:t07` (fixing `_resolve_config_paths` `sys.path` leak); `ch06` owns lazy CLI registration in `cli/plugin_registry.py` and runs after `ch05`.
  - `src/py/vertebra/agent/sessions/sql.py` and `src/py/vertebra/agent/acp/sessions.py` remain exclusively in `ch08-agent-mcp-wasm-typescript` per root `spec.md` R8.
  - `src/py/tests/unit/db/adapters/postgres/test_adapters.py:858-886` currently asserts default `/*traceparent='...'*/` SQL mutation on `select_value`; `ch05:t08` updates that test to assert cache-preserving default SQL and explicit `propagate_trace=True` opt-in.

## Open Questions

None.
