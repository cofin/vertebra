# Chapter 06 Planner Notes

## Files Written

- `spec.md`
- `tasks/t01-shared-web-extension-primitives.md`
- `tasks/t02-litestar-fastpath-and-extension-debloat.md`
- `tasks/t03-fastapi-starlette-flask-fastpath-and-consolidation.md`
- `tasks/t04-django-fastpath-concurrency-and-backend-debloat.md`
- `tasks/t05-broker-l1-cache-locking-and-stream-dedup.md`
- `tasks/t06-alchemy-route-scoped-teardown-and-unification.md`
- `tasks/t07-sqlalchemy-store-types-pool-and-dialect-dedup.md`
- `tasks/t08-grpc-unary-fastpath-and-apex-concurrency.md`
- `tasks/t09-lazy-cli-startup-and-cli-safety.md`
- `tasks/t10-build-packaging-spa-batching-and-hmr-hardening.md`

## Task Summaries

- `ch06:t01` (`depends_on: []`): Cache `sniffio` cvar in `web/threadpool.py`, eliminate redundant `Request.from_parts`/body copies in `web/wsgi_fastpath.py`, and extract shared `web/{sync_bridge,cache_codec,cache_store,asgi_plugin,asgi_mcp,wsgi_offload}.py`.
- `ch06:t02` (`depends_on: []`): Cache `litestar.concurrency` lookup, skip unnecessary `AsyncExitStack`/`close_scope_upload_files`, prioritize plain JSON serialization, and trim `-1,000` to `-1,300` LOC across `extensions/litestar/`.
- `ch06:t03` (`depends_on: ["ch06:t01"]`): Optimize FastAPI/Starlette/Flask fastpaths, fix 3.14t `OrderedDict` race, Flask plain-WSGI crash, 10Hz channel busy-wait, and cache/queue threadpool/TOCTOU issues while adopting `extensions/web/` primitives (`-20-33%` LOC).
- `ch06:t04` (`depends_on: ["ch06:t01"]`): Add Django static-route fastpath, single coercion, cached `ensure_module`, fix channels/cache/ArrowManager/backend concurrency bugs, and replace 4 hand-rolled SQL scanners (`-1,800` to `-2,200` LOC; `oracle/base.py` excluded).
- `ch06:t05` (`depends_on: []`): Add broker L1 statement cache, zero-alloc lease counting, single-lock checkout with `cached_pid()`, non-blocking `AsyncBrokerTransport` calls, `pin_session`/`WeakKeyDictionary`/`_send_rollback` fixes, and `_BaseBrokerTransport`/`_BaseBrokerStream` dedup (`-650` to `-850` LOC).
- `ch06:t06` (`depends_on: ["ch01:t07", "ch06:t05"]`): Migrate `AlchemyPlugin` to ADR-011 route-scoped teardown with cached sessionmaker, offload blocking broker/storage I/O via `run_sync`, fast-path msgpack/model codecs, and unify Sync/Async pairs (`-1,100` to `-1,400` LOC).
- `ch06:t07` (`depends_on: []`): Pre-compile `SQLAlchemyStore` `bindparam` ASTs, hoist `Vector` processors and fast vector codec, fix `SyncBrokerPool` double lock, `SQLAlchemyAsyncCursor.close()` fallback, Spanner readonly check, Sybase N+1 index reflection, and cross-dialect dedup (`-1,500` to `-2,000` LOC).
- `ch06:t08` (`depends_on: []`): Eliminate 2-task unary gRPC wrapper and bound `GrpcHealthService` watch queue (`+35-60%`, `-300` to `-420` LOC); replace 20k-entry `OrderedDict` copy/race in `apex/bridge.py`, decode session directly, and lock `AsyncHttpClient` init (`+40-80%`, `-200` to `-300` LOC).
- `ch06:t09` (`depends_on: []`): Switch `cli/__init__.py` and `VertebraExtensionGroup` to lazy subcommand loading, defer `VertebraEnv.from_env()` (3-10x faster CLI startup), fix `plugin_registry.py`/`workers.py`/`theme.py` concurrency and atomic writes (`cli/ai/models.py` excluded).
- `ch06:t10` (`depends_on: []`): Fix `OnefileBuilder` 48-byte seek, streaming SHA-256, single-pass zstd tar, and atomic output replace; batch `export_static_spa` Bun runs; fix `HmrEventRouter._broadcast` task GC ref and lock; trim `build/` + `cli/` duplication (`-2,620` to `-3,415` LOC combined; `build/_vite.py` excluded).

## Root Spec Issues

None. Cross-chapter edit on `src/py/vertebra/extensions/alchemy/native.py` is serialized via `depends_on: ["ch01:t07", "ch06:t05"]` on `ch06:t06`; `cli/ai/models.py`, `build/_vite.py`, and `extensions/django/db/backends/oracle/base.py` remain strictly excluded.

## Open Questions

None.
