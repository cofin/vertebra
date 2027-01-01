# Routing, Dependency Injection, and Framework Extensions

## Route & Procedure Compilation (`vertebra/framework/app/core.py`, `vertebra/framework/routing/router.py`, `vertebra/server/dispatch/handlers.py`)

- **Declarative Routing**: `App`, `Router`, and `Controller` register HTTP routes (`@get`, `@post`, `@put`, `@patch`, `@delete`, `Route`) and typed RPC procedures (`@query`, `@mutation`, `@subscription`, `Procedure`, `ProcedureRouter`).
- **Startup Compilation**: At startup, routes compile into deterministic FNV-1a 64-bit handler IDs (`handler_id(method, path)`) synchronized with the Rust radix router (`vertebra-http::routing::RouteTable`), and `compile_handler_spec` pre-builds path/query/header/cookie extractors, `msgspec` decoders (`Request.decode_msgspec`), guards, and sync/async DI resolvers.

## Hierarchical Dependency Injection (`vertebra.di`)

- Primitives: `Provider`, `provide`, `Dependency`, `NamedDependency`, `TypeDependency`, `DIRegistry`, `DIContext`, `PreparedDIContext`, `ValueGraphDivergence`, and `check_divergence` (shipped in `vertebra-core` without `vertebra.framework` or `anyio`).
- Scopes: `"app"` (cached per application lifecycle), `"request"` (cached per HTTP/RPC request context with generator `yield` cleanup), and `"handler"` (cached per handler invocation).
- Non-class sync callables require explicit `sync_to_thread=True` or `sync_to_thread=False`; async functions, sync generators, and async generators omit `sync_to_thread`. Dependencies can be declared at the `Vertebra`, `Router`, `Controller`, or individual `Route`/`Procedure` level; inner scopes override outer scopes.

## Framework Extensions (`vertebra/extensions/`)

- **Litestar (`vertebra.extensions.litestar`)**: `VertebraPlugin` (`VertebraConfig`) compiles Litestar v2/v3 routes into the Rust router, overrides `litestar run` via `on_cli_init(cli)`, offloads CORS/compression/static assets, activates `DirectRouteDispatcher`, and remains decoupled from `vertebra.framework.*` with all Litestar ecosystem plugins (`queues`, `security`, `autowire`, `email`, `mcp`, `vite`, `htmx`, `asyncapi`) strictly optional.
- **Starlette & FastAPI (`vertebra.extensions.starlette`, `vertebra.extensions.fastapi`)**: `VertebraPlugin` (`VertebraConfig`), ASGI lifecycle integration, DAG `DependencyPlan`, typed state injection, and Rust ingress mounting.
- **Flask & Django (`vertebra.extensions.flask`, `vertebra.extensions.django`)**: `VertebraPlugin` (`VertebraConfig`, `VertebraAppConfig`), zero-copy PEP 3333 WSGI batch bridge (`drive_wsgi_batch`), and 8 native Django database engines (`vertebra.extensions.django.db.backends.{postgresql,mysql,sqlite3,oracle,mssql,duckdb,bigquery,spanner}`) with `DatabaseWrapperMixin` and `ArrowQuerySetMixin`.
- **SQLSpec, Advanced Alchemy & SQLAlchemy (`vertebra.extensions.{sqlspec,alchemy,sqlalchemy}`)**: Native Rust SHM database adapters (`{PostgreSQL,MySQL,SQLite,Oracle,MSSQL,DuckDB,BigQuery,Spanner}{Sync,Async}Config`), universal SHM broker proxies (`ProxySyncConfig`, `ProxyAsyncConfig`), `.vertebra`/`.vertebra_async` dialects, `ObjectStoreBackend`, and `SQLAlchemyCacheBackend`.
