# Framework Extensions

`vertebra.extensions` connects Vertebra's HTTP server, worker pools, database drivers, and object storage to Litestar, SQLSpec, SQLAlchemy, Advanced Alchemy, Django, gRPC, and Oracle ORDS/APEX.

Install the frameworks and libraries your app uses; Vertebra has no extras for them:

```bash
uv add vertebra-core sqlspec advanced-alchemy
```

## Litestar Integration

Use `VertebraPlugin` and `VertebraConfig` to run a Litestar app on Vertebra's native HTTP server while offloading CORS, response compression, and static files:

```python
from litestar import Litestar, get
from vertebra.extensions.litestar import VertebraConfig, VertebraPlugin


@get("/hello")
async def hello() -> dict[str, str]:
    return {"hello": "litestar"}


app = Litestar(
    route_handlers=[hello],
    plugins=[VertebraPlugin(VertebraConfig())],
)
```

Pass `swap_memory_response_cache=True` to replace Litestar's default response cache store with Vertebra's memory store. Attach `create_channels_plugin` for pub/sub channels.

### CLI Integration

- **Litestar CLI override**: When `VertebraPlugin` is registered on a Litestar app, running `litestar --app app:app run` launches Vertebra's server supervisor. Standard Litestar run flags work alongside Vertebra worker, topology, thread, and drain options.
- **Auto-integration**: Running an unmodified Litestar, FastAPI, Starlette, or Flask app with `vtb run app:app` attaches the matching integration automatically.
- **Custom CLI commands**: Plugins implementing `on_cli_init` can register subcommands on the `vtb` CLI. Callbacks declaring `app` or `env` parameters receive the resolved application and environment automatically.

### Routing, Channels, and Stores

- **Compiled routing and fast path**: Vertebra compiles Litestar routes into its native HTTP router and dispatches simple handlers directly when no custom guards or middleware transforms apply.
- **Realtime channels**: `create_channels_plugin` backs Litestar channels with Memory, Valkey, Redis, PostgreSQL, or Oracle pub/sub, including origin-node deduplication and clean shutdown.
- **Stores**: Valkey (with RESP3 client-tracking invalidation), Redis, Memory, and response cache stores implement Litestar's Store interface with prefix-scoped deletion.

### Litestar Ecosystem Plugins

Install the matching optional third-party packages directly alongside `vertebra.extensions.litestar` (Vertebra does not declare extras for them):

| Plugin | Module | Package | Purpose |
| --- | --- | --- | --- |
| **Queues** | `vertebra.extensions.litestar.queues` | `litestar-queues` | Background queue backends over database queue stores, shared memory, SQLSpec, and DI container providers. |
| **Security** | `vertebra.extensions.litestar.security` | `litestar-security` | Native JWT validation, trusted mTLS/XFCC ingress identity, and rate-limiting guards. |
| **Autowire** | `vertebra.extensions.litestar.autowire` | `litestar-autowire` | Controller discovery wired ahead of route compilation. |
| **Email** | `vertebra.extensions.litestar.email` | `litestar-email` | Amazon SES backend with native SigV4 signing and no botocore dependency. |
| **MCP** | `vertebra.extensions.litestar.mcp` | `litestar-mcp` (plus `a2a-sdk[signing]` for A2A) | Object-store skill loading, cached well-known agent cards, and accelerated JSON-RPC framing. |
| **Vite** | `vertebra.extensions.litestar.vite` | `litestar-vite` | Vite plugin integration resolving bundled TypeScript client assets. |
| **AsyncAPI** | `vertebra.extensions.litestar.asyncapi` | `litestar-asyncapi` | Schema documentation for background tasks and WebSocket channels. |
| **HTMX** | `vertebra.extensions.litestar.htmx` | `litestar-htmx` | HTMX response headers, partials, and push-URL helpers. |

Register `VertebraPlugin` alongside any of these optional plugins:

```python
from litestar import Litestar
from vertebra.extensions.litestar import (
    VertebraConfig,
    VertebraPlugin,
)

app = Litestar(
    plugins=[
        VertebraPlugin(VertebraConfig()),
    ],
)
```

## SQLSpec Integration

`vertebra.extensions.sqlspec` provides per-engine adapters for SQLSpec 0.77.0+, statement pipelining, shared-memory connection proxying, and Events and Litestar stores.

```bash
uv add sqlspec
```

- [SQLSpec sessions and responses](databases.md#sqlspec-sessions-and-responses) covers pool lifecycle, injected sessions, and transaction timing. Pass `*configs` (or a `SQLSpec` container), `store=`, `storage_alias=`, and typed options (or per-config `SQLSpecBindingOptions`) directly to `SQLSpecPlugin`. The plugin auto-discovers `BrokerPlugin` and `StoragePlugin` from application state and registers migrations under `vtb db`.
- **Type injection**: Each driver or connection type held by one `SQLSpecPlugin` config injects by bare type annotation (such as `db_session: PostgresAsyncDriver`) or `TypeDependency`. A type shared by several configs injects by type only for the default binding (`bind_key` of `None`, `""`, `"default"`, or `"primary"`, else the first config of that sync/async kind); the others inject by name.
- **Replica and routing sessions**: Configs with `replicas` configured register a request-scoped replica session under `replica_session_key` (default `db_replica_session`, or `<prefix>_replica_session` for a named binding), its connection under `replica_connection_key` (`<prefix>_replica_connection`), its pool under `replica_pool_key` (`<prefix>_replica_pool`), and a read/write routing session under `routing_session_key`. Single-primary configs without replicas skip replica key registration so custom bind keys do not collide.
- **Dependency key uniqueness**: Every session, connection, pool, replica, and routing key must be unique across all configs, including derived keys. A clash raises `ImproperConfigurationError` when the plugin is created. A config with `disable_di=True` registers no dependency keys, so only its `pool_key` is checked, and only when it also sets `manage_lifespan=True`.
- **Per-engine adapters**: Dedicated subpackages cover PostgreSQL, MySQL, SQLite, Oracle, SQL Server, DuckDB, BigQuery, Spanner and Spangres, IBM Db2, SAP ASE / Sybase, Databricks, and DataFusion, each paired with sync and async data dictionaries for schema introspection.
- **Events and Litestar stores**: Every engine config wires event-queue and Litestar session stores alongside schema reconciliation hooks.
- **Shared-memory proxy**: `ProxySyncConfig` and `ProxyAsyncConfig` lease pooled connections from the parent process over shared memory so multi-worker deployments keep a bounded connection count.
- **Pipelining**: `execute_stack` batches supported execute stacks through native pipelining and returns results in order. Other stacks run sequentially within a transaction.
- **Change feeds and events**: Event backends persist durable checkpoints and spill payloads over 8,000 bytes to object storage or an event queue, using LISTEN/NOTIFY on PostgreSQL and TxEventQ/AQ on Oracle.
- **Object storage**: `SQLSpecObjectStoreBackend` integrates with SQLSpec's storage registry for streaming Arrow/Parquet I/O, copies, moves, and presigned URLs.
- **Standalone key-value store**: `SQLSpecStore(config, table_name="vertebra_kv_store")` implements `KeyValueStoreProtocol` and `ExpirableStoreProtocol` over any sync or async SQLSpec config with dialect-aware DDL and upserts and zero `litestar` import. Wire it directly into `StoresPlugin` or `SessionPlugin`.

```python
from typing import Any

from sqlspec import AsyncRoutingSession

from vertebra import NamedDependency, Vertebra, get, post
from vertebra.extensions.sqlspec import (
    PostgresAsyncConfig,
    PostgresAsyncDriver,
    SQLSpecBindingOptions,
    SQLSpecPlugin,
    SQLSpecStore,
    SQLiteSyncConfig,
    create_sqlspec_plugin,
)

sqlite_cfg = SQLiteSyncConfig(path=":memory:", bind_key="cache")
pg_cfg = PostgresAsyncConfig(
    dsn="postgresql://app_user:secret@localhost:5432/app",
    replicas=["postgresql://app_user:secret@replica:5432/app"],
)


@get("/health/db")
async def db_health(db_session: PostgresAsyncDriver) -> dict[str, Any]:
    row = await db_session.select_one("SELECT 1 AS ok")
    return dict(row)


@get("/orders/count")
async def order_count(
    db_replica_session: NamedDependency[PostgresAsyncDriver],
) -> dict[str, int]:
    total = await db_replica_session.select_value("SELECT COUNT(*) FROM orders")
    return {"total": int(total)}


@post("/orders/{order_id:int}/ship")
async def ship_order(
    order_id: int,
    db_routing: NamedDependency[AsyncRoutingSession[PostgresAsyncDriver]],
) -> dict[str, str]:
    await db_routing.execute(
        "UPDATE orders SET status = 'shipped' WHERE id = $1", order_id
    )
    return {"status": "shipped"}


app = Vertebra(
    route_handlers=[db_health, order_count, ship_order],
    plugins=[
        SQLSpecPlugin(
            pg_cfg,
            sqlite_cfg,
            config_options={
                "default": SQLSpecBindingOptions(routing_session_key="db_routing"),
                "cache": SQLSpecBindingOptions(commit_mode="autocommit"),
            },
        )
    ],
)
kv_store = SQLSpecStore(sqlite_cfg, table_name="app_kv_store")

litestar_plugin = create_sqlspec_plugin(sqlite_cfg, pg_cfg, framework="litestar")
```

Run migrations against the registered `SQLSpecPlugin` (or pass `--config` / `SQLSPEC_CONFIG` standalone) through `vtb db`:

```bash
vtb --app app:app db show-current-revision
vtb --app app:app db upgrade
```

## SQLAlchemy and Advanced Alchemy

`vertebra.extensions.alchemy` and `vertebra.extensions.sqlalchemy` support SQLAlchemy 2.1+, Alembic 1.18+, and Advanced Alchemy 1.13.0b5+ on top of Vertebra's native drivers and caching backends.

For SQLAlchemy, Alembic, or Advanced Alchemy integration, install the framework packages alongside the corresponding Vertebra native database driver packages. No third-party SQLAlchemy dialect packages are required.

- **URL schemes and pooling**: Registers sync (`+vertebra`) and async (`+vertebra_async`) dialect schemes across PostgreSQL, MySQL, SQLite, Oracle, SQL Server, DuckDB, BigQuery, Spanner, Spangres, Db2, Sybase, and Databricks over [`vertebra.db.dbapi`](../reference/db/core.md).
  - Relational file and TCP URLs default to queue pooling; in-memory SQLite uses static pooling; BigQuery, Spanner, and Spangres default to null pooling.
  - Append `?broker=true` to use the default registered shared-memory broker (raises `ImproperConfigurationError` if unregistered), or `?shm_broker=true` for null pooling.
- **Caching**: `create_cache_config` wires Advanced Alchemy and SQLAlchemy compiled/result caches over shared memory, Valkey, Redis, cloud or local object storage, or in-memory backends with no extra dependencies.
- **Column types**: `Vector` columns (with engine-specific variants for PostgreSQL, Oracle, and Spanner) support cosine, L2, L1, and inner-product distance queries. `StructuredJSON` maps to JSONB on PostgreSQL, CockroachDB, Spangres, and SQLite, NVARCHAR(MAX) on SQL Server, and JSON on Oracle.
- **File attachments**: `AlchemyObjectStoreBackend` integrates with Advanced Alchemy file attachment model fields.
- **Alembic migrations**: Registers DuckDB, BigQuery, Spanner, Spangres, Db2, Sybase, and Databricks migration implementations, batches online Spanner and Spangres DDL via update-DDL calls (emitting per-statement SQL in offline mode), supports autogenerate for vector and JSON columns, and adds vector index and view operations.

BigQuery supports multi-statement session transactions, and Spanner and Spangres support read-write transactions when `autocommit` is disabled (ordinary `commit()` and `rollback()` work as expected). Spangres rejects two-phase (XA) commit operations with `NotSupportedError`. Databricks transactions require the Thrift protocol (`protocol='thrift'` or a Thrift cluster `http_path`) and raise `NotSupportedError` in stateless REST mode.

```python
from vertebra.extensions.alchemy import (
    AlchemyObjectStoreBackend,
    create_alchemy_plugin,
    create_async_alchemy_config,
    create_cache_config,
)
from vertebra.storage import SyncObjectStore

cache_cfg = create_cache_config("shm:///vtb-app-cache")
alchemy_config = create_async_alchemy_config(
    connection_string="sqlite+vertebra_async:///:memory:",
    cache_config=cache_cfg,
)
alchemy_plugin = create_alchemy_plugin(alchemy_config)

store = SyncObjectStore("memory://")
backend = AlchemyObjectStoreBackend(store=store, prefix="uploads")
```

### Native `AlchemyPlugin`, DI Providers & RFC 9457 Errors

For native `Vertebra` applications (with zero `litestar` import), register `AlchemyPlugin` directly on `Vertebra(plugins=[...])` with one or more `AsyncAlchemyConfig` or `SyncAlchemyConfig` instances (or upstream `SQLAlchemyAsyncConfig` / `SQLAlchemySyncConfig` configs). `AlchemyPlugin` implements `InitPlugin`, `CLIPlugin`, and `OpenAPISchemaPlugin`:

- **Dual session lifecycle**: HTTP requests create a request-scoped session and finalize it via `before_send` and `after_exception` hooks (honoring `commit_mode` such as `"autocommit"` or `"manual"`). Non-HTTP callers (queue tasks and procedures) resolve sessions through generator-backed DI scopes.
- **Service and filter providers**: Use `create_service_provider`, `create_service_dependencies`, and `create_filter_dependencies(FilterConfig(...))` (or a `FilterSet` subclass) to wire Advanced Alchemy services, repositories, and typed query/pagination/search filters into Vertebra's DI container. `OpenAPISpecBuilder` emits transitive DI query parameters and parameterized generic pagination schemas (`OffsetPagination[T]`, `CursorPagination[T]`).
- **RFC 9457 error responses**: When `set_default_exception_handler=True` (the default), `AlchemyPlugin` maps Advanced Alchemy `RepositoryError` subclasses to `application/problem+json` responses (`NotFoundError` -> 404, `InvalidCursorError` -> 400, `DuplicateKeyError` and `IntegrityError` -> 409, `ForeignKeyError` -> configurable `foreign_key_error_status_code`).

```python
from collections.abc import Sequence
from typing import Any

from advanced_alchemy.filters import FilterTypes
from advanced_alchemy.service import SQLAlchemyAsyncRepositoryService
from vertebra import NamedDependency, Vertebra, get
from vertebra.extensions.alchemy import (
    AlchemyPlugin,
    AsyncAlchemyConfig,
    FilterConfig,
    create_filter_dependencies,
    create_service_dependencies,
    create_service_provider,
)


class ItemService(SQLAlchemyAsyncRepositoryService[Any]):
    pass


item_provider = create_service_provider(ItemService)
item_deps = create_service_dependencies(
    ItemService,
    filters=FilterConfig(pagination_type="limit_offset", search="name"),
)
filter_deps = create_filter_dependencies(
    FilterConfig(pagination_type="limit_offset", sort_field="id"),
)


@get("/items", dependencies=item_deps)
async def list_items(
    filters: NamedDependency[Sequence[FilterTypes]],
) -> dict[str, int]:
    return {"filter_count": len(filters)}


app = Vertebra(
    route_handlers=[list_items],
    plugins=[
        AlchemyPlugin(
            AsyncAlchemyConfig(
                connection_string="sqlite+vertebra_async:///:memory:",
                create_all=True,
            )
        ),
    ],
)
```

### `vtb db` CLI & `SQLAlchemyStore`

`AlchemyPlugin` registers the `vtb db` Click command group (also registered under the `vertebra.cli.plugins` entry-point group and mounted when an app loads `AlchemyPlugin`), exposing all 19 Advanced Alchemy database commands (`branches`, `check`, `downgrade`, `drop-all`, `dump-data`, `edit`, `ensure-version`, `heads`, `history`, `init`, `list-templates`, `make-migrations`, `merge`, `shell`, `show`, `show-config`, `show-current-revision`, `stamp`, and `upgrade`) against the app's configured `AlchemyPlugin` or `--config` / `ALCHEMY_CONFIG`:

```bash
vtb --app app:app db upgrade
vtb --app app:app db make-migrations -m "add orders"
vtb --app app:app db shell
```

`SQLAlchemyStore` (from `vertebra.extensions.sqlalchemy`) provides a standalone `KeyValueStoreProtocol` and `ExpirableStoreProtocol` store over any sync or async SQLAlchemy engine or sessionmaker with Alembic `MetaData` integration and zero `advanced_alchemy` or `litestar` import:

```python
from sqlalchemy import create_engine
from vertebra import Vertebra
from vertebra.extensions.sqlalchemy import SQLAlchemyStore
from vertebra.framework.stores import StoresPlugin

engine = create_engine("sqlite+vertebra:///:memory:")
kv_store = SQLAlchemyStore(
    engine,
    table_name="vertebra_kv_store",
    create_table_if_not_exists=True,
)
app = Vertebra(plugins=[StoresPlugin({"default": kv_store})])
```

## Django Integration

With Django 6.0+ installed in your project, Vertebra integrates across databases, caching, background tasks, and channels:

- **Databases**: Self-contained native backends under `vertebra.extensions.django.db.backends.*` for `postgresql`, `mysql`, `sqlite3`, `oracle`, `duckdb`, `bigquery`, `spanner`, and `mssql` (no third-party Django database packages required; Spangres uses the `spanner` backend).
- **Caching**: `CacheBackend` supports shared memory, Valkey, Redis, object storage, and in-memory stores.
- **Background tasks**: `TaskBackend` backs Django tasks over Vertebra queue stores and runs workers via `python manage.py vertebra_worker` with scoped dependency injection.
- **Channels**: `ChannelLayer` backs Django Channels over Memory, Valkey, Redis, PostgreSQL, or Oracle.

```python
DATABASES = {
    "default": {
        "ENGINE": "vertebra.extensions.django.db.backends.postgresql",
        "OPTIONS": {"dsn": "postgresql://app_user:secret@localhost:5432/app"},
    }
}

CACHES = {
    "default": {
        "BACKEND": "vertebra.extensions.django.cache.CacheBackend",
        "LOCATION": "shm:///vtb-django-cache",
    }
}

TASKS = {
    "default": {
        "BACKEND": "vertebra.extensions.django.tasks.TaskBackend",
        "OPTIONS": {
            "BACKEND_URL": "postgresql://app_user:secret@localhost:5432/app"
        },
    }
}

CHANNEL_LAYERS = {
    "default": {
        "BACKEND": "vertebra.extensions.django.channels.ChannelLayer",
        "CONFIG": {"url": "valkey://localhost:6379/0"},
    }
}
```

## gRPC Services

Register `GrpcPlugin` on `Vertebra(plugins=[...])` to wire `@grpc_method` handlers into `GrpcServiceRegistry`, inject `TypeDependency[GrpcServiceRegistry]`, and optionally mount the ASGI gRPC dispatcher under a prefix. `ProtobufSchemaGenerator` generates `.proto` definitions from your msgspec models:

```python
import msgspec
from vertebra.di import TypeDependency
from vertebra import Vertebra, get
from vertebra.extensions.grpc import (
    GrpcContext,
    GrpcPlugin,
    GrpcServiceRegistry,
    ProtobufSchemaGenerator,
    grpc_method,
)


class LookupRequest(msgspec.Struct):
    sku: str


class LookupReply(msgspec.Struct):
    sku: str
    available: int


@grpc_method(service="Inventory", package="inventory", name="Lookup")
async def lookup(request: LookupRequest, ctx: GrpcContext) -> LookupReply:
    _ = ctx
    return LookupReply(sku=request.sku, available=42)


@get("/proto")
def export_proto(
    registry: TypeDependency[GrpcServiceRegistry],
) -> dict[str, str]:
    schema_gen = ProtobufSchemaGenerator(package="inventory")
    return {"proto": schema_gen.generate_from_registry(registry)}


app = Vertebra(
    route_handlers=[export_proto],
    plugins=[GrpcPlugin(handlers=[lookup])],
)
```

`max_message_bytes`, `jwks`, and `auth_required` configure the registry that `GrpcPlugin` builds. When you pass your own `GrpcServiceRegistry`, set those options on the registry; the plugin refuses them alongside it.

### Native gRPC routes

`grpc_unary_route` and `grpc_stream_route` serve protobuf methods from native routes. The endpoint decodes one
Length-Prefixed request message with the protobuf class's `FromString`, calls your coroutine or async iterator,
and returns a `GrpcResponseStream`. The server frames each reply message and sends the response headers and the
`grpc-status` trailers, so Python handles only serialized bytes. Pass native gRPC routes directly to `GrpcPlugin(routes=[...])`:

```python
from collections.abc import AsyncIterator

from google.protobuf.wrappers_pb2 import StringValue

from vertebra import Request, Vertebra
from vertebra.extensions.grpc import GrpcError, GrpcPlugin, GrpcStatus
from vertebra.extensions.grpc.routes import grpc_stream_route, grpc_unary_route


async def echo(message: StringValue, request: Request) -> bytes:
    _ = request
    if not message.value:
        raise GrpcError(GrpcStatus.INVALID_ARGUMENT, "value is required")
    return StringValue(value=message.value.upper()).SerializeToString()


async def count(
    message: StringValue,
    request: Request,
) -> AsyncIterator[bytes]:
    _ = request
    for index in range(3):
        yield StringValue(value=f"{message.value}-{index}").SerializeToString()


app = Vertebra(
    plugins=[
        GrpcPlugin(
            routes=[
                grpc_unary_route("/echo.Echo/Say", StringValue, echo),
                grpc_stream_route("/echo.Echo/Count", StringValue, count),
            ]
        ),
    ],
)
```

| Outcome | Trailers |
| --- | --- |
| Call returns or the stream ends | `grpc-status: 0` |
| `GrpcError(status, details, status_details=...)` | `status`, the percent-encoded message, and `grpc-status-details-bin` |
| `grpc-timeout` elapses | `4`; the source iterator is closed |
| Request carries no single decodable message | `3` |
| A reply message exceeds `max_message_bytes` | `8` |
| Any other exception | `2` with the exception type name; the exception is logged |

A client that closes a streaming call stops the source iterator within `close_poll_seconds` in both runtime
topologies, and no trailers are written. Serve the routes over HTTP/2 through TLS or `VERTEBRA_H2C=1`.

## Oracle ORDS & APEX Integration

Build Oracle ORDS services, 26ai JSON Relational Duality View tools, and opt-in Oracle APEX bridges with `vertebra.extensions.ords`, `@vertebra/client/ords`, and `@vertebra/client/ords/apex`:

- **Session and security**: Scope Oracle sessions over `AsyncOraclePool` (`lease()` or `acquire()`/`release(discard=...)`) with `set_session_attrs(...)`, verify HMAC-SHA256 handoff tokens or asymmetric `RS256`/`ES256` JWKS JWTs via `ORDSSessionAuth` / `ApexSessionAuth`, and opt into `APEX_SESSION.ATTACH`/`DETACH` with `ApexSessionManager`.
- **ORDS server API**: Expose ORDS-compatible REST Data Source collections via `ORDSCollectionHandler` and `build_ords_router` with strict allowlisted QBE (`?q={...}`) SQL compilation, `limit`/`offset`/`orderBy` pagination envelopes, and `Accept: application/vnd.apache.arrow.stream` Arrow IPC negotiation.
- **Client, Duality Views, and APEX**: Authenticate outbound ORDS and canonical `/ords/<schema>/<view>/` Duality View CRUD calls with `ORDSOAuth2ClientCredentialsAuth`, `ORDSBearerAuth`, or `ORDSCustomHeaderAuth`; persist offline APEX HLC sync state in `AsyncCacheStore` or `SQLSpecStore`; and execute multi-verb (`GET`/`POST`/`PUT`/`PATCH`/`DELETE`) ORDS actions through `ApexGateway`.

## Shared-Memory Session Broker

`BrokerPlugin` coordinates database connection limits across multiple Python worker processes through a shared-memory lease table. Each worker keeps its own database connections and takes a lease at checkout so total active connections stay capped.

![Shared-memory connection broker](../assets/diagrams/shm-broker-light.svg#only-light)
![Shared-memory connection broker](../assets/diagrams/shm-broker-dark.svg#only-dark)

- **Attaching workers**: Register `BrokerPlugin(BrokerConfig(...))` on `Vertebra(plugins=[...])` (alongside `ZPagesPlugin` when exposing `/brokerz` metrics); workers attach by shared-memory name or over an authenticated Unix domain socket using `BrokerConfig.attach_secret` (Vertebra does not read this secret from an environment variable automatically).
- **Supervision and recovery**: `vtb run` creates the shared-memory lease table, hands it to each worker, and reclaims leases when a worker exits. For transaction rollback, dirty-connection disposal, and slot quarantine on worker exit, use `BrokerHost.on_worker_exit`. Inspect broker metrics on `/brokerz`.
- **SQLAlchemy and Advanced Alchemy**: Pass `SyncBrokerPool` (or its async variant) and `broker_creator` to engine creation, or pass a transport to your Advanced Alchemy config factory.

```python
from sqlalchemy import create_engine, text
from vertebra.extensions.broker import (
    BrokerConfig,
    BrokerHost,
    SyncBrokerTransport,
)
from vertebra.extensions.sqlalchemy import SyncBrokerPool, broker_creator

config = BrokerConfig(pool_size=4, shm_name="/vtb-app-broker", role="owner")
with BrokerHost(config) as host:
    worker_cfg = BrokerConfig(
        pool_size=4,
        shm_name="/vtb-app-broker",
        role="worker",
    )
    transport = SyncBrokerTransport(worker_cfg)
    pool_cls = SyncBrokerPool.bind_class(
        broker=transport,
        url="sqlite+vertebra:///app.db",
    )
    engine = create_engine(
        "sqlite+vertebra:///app.db",
        poolclass=pool_cls,
        creator=broker_creator("sqlite+vertebra:///app.db", broker=transport),
    )
    with engine.connect() as conn:
        value = conn.execute(text("SELECT 1")).scalar_one()
    engine.dispose()
    transport.close()
```
