# Databases & Native Drivers

Vertebra pairs native database drivers in `vertebra.db` with SQLSpec adapters in `vertebra.extensions.sqlspec`. Each engine lives in its own subpackage, so importing the database package stays fast until you request a specific driver.

See the focused guides for [Cloud SQL & AlloyDB Dialers](cloud-dialers.md), [RLS, CDC & Arrow Analytics](analytics-and-cdc.md), and [SQLSpec & SQLAlchemy Extensions](extensions.md).

## Optional Engine Extras

Core database configuration contracts ship in `vertebra-core`. Install only the engine extras you need:

=== "uv"

    ```bash
    uv add "vertebra-core[postgres]"
    ```

=== "pip"

    ```bash
    pip install "vertebra-core[postgres]"
    ```

=== "pdm"

    ```bash
    pdm add "vertebra-core[postgres]"
    ```

=== "poetry"

    ```bash
    poetry add "vertebra-core[postgres]"
    ```

Available extras cover PostgreSQL (`postgres`), MySQL (`mysql`), SQL Server (`mssql`), Oracle (`oracle`), SQLite (`sqlite`), DuckDB (`duckdb`), BigQuery (`bigquery`), Spanner (`spanner`), Databricks (`databricks`), MongoDB (`mongodb`), IBM Db2 (`db2`), Sybase (`sybase`), Redis (`redis`), and Valkey (`valkey`).

Each driver is also its own package, named `vertebra-` plus the extra name. For example, `uv add vertebra-postgres` installs the driver, `vertebra-core`, and `msgspec`, with no web server.

All native drivers work on standard and free-threaded Python without external C client libraries like libpq or Oracle Instant Client. SQLite bundles SQLite 3.45+. Requesting a driver whose extra is not installed raises `MissingDependencyError`.

## Driver interface

Choose the read method that matches how your handler uses the rows. Avoiding intermediate Python dicts saves most of the CPU cost on read-heavy endpoints.

| Method | Return type | When to use |
| --- | --- | --- |
| `select(sql, params, schema_type=Row)` | `list[Row]` | You need Python objects to inspect, transform, or render templates. Supported native drivers (PostgreSQL, SQLite, and DuckDB) construct flat `msgspec.Struct` rows directly in Rust without building dicts. |
| `fetch_json_bytes(sql, params)` | `RawJsonResponse` | You return rows straight to an HTTP client as a JSON array. The native driver encodes JSON in Rust and hands the bytes directly to the HTTP server without creating Python row objects. |
| `fetch_raw_json_value(sql, params)` | `RawJsonResponse \| None` | Your SQL query already builds one JSON document (such as a `json_build_object` envelope). |
| `select(sql, params)` | `list[dict[str, Any]]` | Column shapes vary at runtime or ad-hoc scripting needs plain dicts. |

Pass a flat `msgspec.Struct` to `select` when you work with rows in Python:

```python
import msgspec
from vertebra.di import TypeDependency
from vertebra import get
from vertebra.db.adapters.postgres import AsyncPostgreSQLDriver


class ItemRow(msgspec.Struct):
    id: int
    name: str
    price: int


@get("/items")
async def list_items(db: TypeDependency[AsyncPostgreSQLDriver]) -> list[ItemRow]:
    return await db.select(
        "SELECT id, name, price FROM items WHERE price <= $1 ORDER BY id LIMIT $2",
        (50, 50),
        schema_type=ItemRow,
    )
```

Return `fetch_json_bytes` directly from a route handler when you only forward JSON to the client:

```python
from vertebra._vertebra import RawJsonResponse
from vertebra.di import TypeDependency
from vertebra import get
from vertebra.db.adapters.postgres import AsyncPostgreSQLDriver


@get("/items.json")
async def list_items_json(db: TypeDependency[AsyncPostgreSQLDriver]) -> RawJsonResponse:
    return await db.fetch_json_bytes(
        "SELECT id, name, price FROM items WHERE price <= $1 ORDER BY id LIMIT $2",
        (50, 50),
    )
```

All SQL and analytical drivers pair a configuration struct with sync and async drivers that share one execution interface:

- **Statements and tuples**: Execute DML statements, batch parameter sets, or fetch raw tuple rows with optional column metadata.
- **PEP 249 cursors**: Calling `driver.cursor()` returns a standard database cursor returning tuple rows; async drivers expose awaitable cursor methods.
- **Typed rows and scalars**: Query methods decode rows directly into a target `schema_type` model and propagate schema or payload decode errors directly. Single-row queries raise `NotFoundError` when zero rows match; scalar queries return None for a single SQL NULL.
- **Transactions, cancellation, and Arrow**: Use `driver.transaction()` as a context manager, cancel running queries with `cancel()`, and move bulk data with Arrow streaming methods.
- **Capability protocols**: Use `isinstance` with runtime-checkable protocols on `vertebra.db` (such as `SyncPipelineCapable` and `AsyncPipelineCapable`) to detect optional features like pipelining, notifications, change streams, queue stores, and embedding pushdown.
- **TLS profile**: PostgreSQL, SQL Server, Sybase, Redis, and Valkey connections accept `tls_profile="strict"` (TLS 1.3 with `X25519MLKEM768`, `SECP384R1MLKEM1024`, or `secp384r1`). BigQuery, Spanner, and Databricks have partial `strict` support, and MySQL/MariaDB, Oracle, IBM Db2, and MongoDB reject `strict`. See [Database and Cache Clients](../getting-started/configuration.md#database-and-cache-clients).

```python
from vertebra.db import (
    DatabaseRegistry,
    SyncPipelineCapable,
    provide_driver,
)

registry = DatabaseRegistry()
registry.register("warehouse", "sqlite:///:memory:")
db = provide_driver("warehouse", sync=True, registry=registry)

with db.transaction():
    db.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
    db.execute("INSERT INTO items (id, name) VALUES (?, ?)", (1, "bolt"))

row = db.select_one("SELECT id, name FROM items WHERE id = ?", (1,))
supports_pipelining = isinstance(db, SyncPipelineCapable)
db.close()
```

### Sharing pools across processes

Drivers resolved through a registry, whether `DatabaseRegistry.default()`, `provide_driver`, or a framework plugin, take a connection lease from one shared-memory broker at checkout. Every process attached to that broker draws on one connection budget and one compiled statement cache, and leases held by a crashed process are reclaimed.

- **`vtb run`**: the supervisor creates the broker and hands it to every worker.
- **Standalone scripts**: the first process to resolve the default broker creates a segment named `/vtb-pool-<pid>-<random>`, exports it as `VERTEBRA_BROKER_SHM_NAME`, and removes it at exit. Processes it starts with `multiprocessing` or `subprocess` inherit the name and attach. Unrelated processes share a budget by setting the same `VERTEBRA_BROKER_SHM_NAME`.
- **Sizing**: `VERTEBRA_BROKER_POOL_SIZE` and `VERTEBRA_BROKER_MAX_OVERFLOW` set the budget (32 and 16 by default).
- **Windows**: named shared memory is unavailable, so each process keeps its own broker.

When every slot is taken, a checkout waits for one to free, up to the driver's `acquire_timeout` (30 seconds by default). An async driver awaits the broker's wake signal, so the event loop keeps running the tasks that hold leases. If no slot frees in time, the checkout raises `PoolExhaustedError`, a transient `OperationalError`, and opens no connection; retry it, shed load, or raise the budget. A query never runs outside the budget.

```python
import asyncio
import multiprocessing

from vertebra.db import DatabaseRegistry, provide_driver

DSN = "postgresql://app:secret@db.internal:5432/app"


def worker(batch: int) -> None:
    registry = DatabaseRegistry.default()
    registry.register("app", DSN)

    async def run() -> None:
        db = provide_driver("app", registry=registry)
        await db.execute("UPDATE jobs SET done = true WHERE batch = $1", (batch,))

    asyncio.run(run())


if __name__ == "__main__":
    DatabaseRegistry.default_broker()
    with multiprocessing.Pool(8) as pool:
        pool.map(worker, range(100))
```

A driver constructed directly, such as `AsyncPostgreSQLDriver(config)`, keeps its own per-process pool unless you pass `broker=DatabaseRegistry.default_broker()`.

### DB-API 2.0

`vertebra.db.dbapi` exposes PEP 249 sync and async connections backed by Vertebra's native drivers without importing SQLAlchemy or extension modules. Calling `cursor()` returns the engine's native cursor, where a None description indicates the statement returned no rows.

DB-API exception names alias the driver exception classes directly, so specific errors such as `QueryCancelledError` propagate unchanged. Note one PEP 249 difference: `InterfaceError` subclasses `DatabaseError`.

BigQuery, Spanner, and Spangres connections accept `autocommit=True` and `autocommit=False`. With `autocommit=False`, which is the default, end each transaction with `commit()` or `rollback()`. Databricks SQL warehouses use stateless REST calls without transactions, so pass `autocommit=True` for them. Otherwise the first statement raises `NotSupportedError`.

## Native `DatabasePlugin` & SQLSpec Integration

On a `Vertebra` application, register `DatabasePlugin` to configure named driver aliases in `DatabaseRegistry`, inject `TypeDependency[DatabaseRegistry]`, the async `"db_driver"`, or the sync `"db_sync_driver"` into route handlers, and close all pooled drivers on `Vertebra.shutdown()`:

```python
from typing import Any

from vertebra import NamedDependency, Vertebra, get
from vertebra.di import TypeDependency
from vertebra.db import DatabaseRegistry
from vertebra.db.adapters.sqlite import SQLiteConfig
from vertebra.framework.database import DatabasePlugin


@get("/items/{item_id:int}")
async def get_item(
    item_id: int,
    registry: TypeDependency[DatabaseRegistry],
    db_driver: NamedDependency[Any],
) -> dict[str, Any]:
    _ = registry
    row = await db_driver.select_one(
        "SELECT id, name FROM items WHERE id = ?",
        (item_id,),
    )
    return dict(row)


app = Vertebra(
    route_handlers=[get_item],
    plugins=[
        DatabasePlugin({"default": SQLiteConfig(path=":memory:")}),
    ],
)
```

A sync handler declares `db_sync_driver: NamedDependency[Any]` and calls `db_sync_driver.select_one(...)` without `await`.

### SQLSpec sessions and responses

Register `SQLSpecPlugin` to manage pools and inject a session into a guard or handler. The session opens on first use. A handler can return query rows directly as JSON or MessagePack.

```python
from vertebra._vertebra import RawJsonResponse
from vertebra.di import TypeDependency
from vertebra import Vertebra, get
from vertebra.extensions.sqlspec import (
    PostgresAsyncConfig,
    PostgresAsyncDriver,
    SQLSpecPlugin,
)

db_config = PostgresAsyncConfig(dsn="postgresql://localhost/orders")


@get("/customers/{customer_id:int}/orders")
async def list_orders(
    customer_id: int,
    db_session: TypeDependency[PostgresAsyncDriver],
) -> RawJsonResponse:
    return await db_session.execute(
        "SELECT id, total_cents FROM orders WHERE customer_id = :id ORDER BY id",
        {"id": customer_id},
        return_format="json_bytes",
    )


app = Vertebra(route_handlers=[list_orders], plugins=[SQLSpecPlugin(db_config)])
```

| Query | Result |
| --- | --- |
| `execute(sql)` | A SQLSpec result. Bind `:status` and `:response_status` as ordinary parameters. |
| `execute(sql, return_format="json_bytes")` | A `RawJsonResponse` containing an array of row objects. An empty result produces `[]`. |
| `execute(sql, return_format="msgpack_bytes")` | A `RawMsgPackResponse` with media type `application/x-msgpack`. |
| `select_raw_json_value(sql)` | One JSON document. SQL `NULL` becomes JSON `null`. No rows raises SQLSpec's `NotFoundError`. |
| `execute(sql, json_decode_mode="raw")` | A result with `msgspec.Raw` for JSON cells. Drivers without JSON type metadata can only recognize JSON objects and arrays in text. |

Use `response_status` on wire responses to select a non-default HTTP status. Pass a mapping for a SQL parameter of the same name. PostgreSQL, SQLite, and DuckDB can encode rows in the native driver. Other adapters encode the SQLSpec result in Python.

Use `select(sql, schema_type=Order)` with a `msgspec.Struct` when you need Python objects. Direct construction assumes trusted column values. Validate external input separately. A struct constructor does not enforce field annotations.

**Transaction timing**. The request scope releases sessions in reverse order as the handler exits. By default, a 2xx result commits. Redirects commit only with `autocommit_include_redirect` or an explicit status override. Exceptions in a guard or handler roll back even if an exception handler later returns 200. In `manual` mode, commit explicitly before returning. A later change in middleware, serialization failure or interrupted stream cannot undo the transaction. Open a separate session for work that outlives the handler.

With multiple configurations, use `TypeDependency` for a unique driver type or the default binding. Use a named dependency such as `reporting_session` for another binding of the same type.

`create_sqlspec_plugin(db_config)` creates the native plugin. Litestar applications can pass `framework="litestar"` to use SQLSpec's Litestar plugin. Options such as `pagination_cursor_secret` go to the selected constructor.

## Supported Engines

<!-- logos:databases -->
<div class="vtb-logo-grid">
  <a class="vtb-logo-card" href="#postgresql"><img src="../assets/logos/databases/postgresql.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">PostgreSQL</span><span class="vtb-logo-card__meta">postgres</span></span></a>
  <a class="vtb-logo-card" href="#supported-engines"><img src="../assets/logos/databases/mysql.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">MySQL</span><span class="vtb-logo-card__meta">mysql</span></span></a>
  <a class="vtb-logo-card" href="#supported-engines"><img src="../assets/logos/databases/mariadb.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">MariaDB</span><span class="vtb-logo-card__meta">mysql</span></span></a>
  <a class="vtb-logo-card" href="#sqlite"><img src="../assets/logos/databases/sqlite.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">SQLite</span><span class="vtb-logo-card__meta">sqlite</span></span></a>
  <a class="vtb-logo-card" href="#oracle-26ai"><img src="../assets/logos/databases/oracle.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Oracle</span><span class="vtb-logo-card__meta">oracle</span></span></a>
  <a class="vtb-logo-card" href="#supported-engines"><img src="../assets/logos/databases/mssql.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">SQL Server</span><span class="vtb-logo-card__meta">mssql</span></span></a>
  <a class="vtb-logo-card" href="#supported-engines"><img src="../assets/logos/databases/duckdb.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">DuckDB</span><span class="vtb-logo-card__meta">duckdb</span></span></a>
  <a class="vtb-logo-card" href="#spanner-and-bigquery"><img src="../assets/logos/databases/bigquery.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">BigQuery</span><span class="vtb-logo-card__meta">bigquery</span></span></a>
  <a class="vtb-logo-card" href="#spanner-and-bigquery"><img src="../assets/logos/databases/spanner.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Spanner</span><span class="vtb-logo-card__meta">spanner</span></span></a>
  <a class="vtb-logo-card" href="#supported-engines"><img src="../assets/logos/databases/databricks.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Databricks</span><span class="vtb-logo-card__meta">databricks</span></span></a>
  <a class="vtb-logo-card" href="#supported-engines"><img src="../assets/logos/databases/mongodb.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">MongoDB</span><span class="vtb-logo-card__meta">mongodb</span></span></a>
  <a class="vtb-logo-card" href="#supported-engines"><img src="../assets/logos/databases/db2.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">IBM Db2</span><span class="vtb-logo-card__meta">db2</span></span></a>
  <a class="vtb-logo-card" href="#supported-engines"><img src="../assets/logos/databases/sybase.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Sybase</span><span class="vtb-logo-card__meta">sybase</span></span></a>
  <a class="vtb-logo-card" href="#redis-and-valkey"><img src="../assets/logos/databases/redis.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Redis</span><span class="vtb-logo-card__meta">redis</span></span></a>
  <a class="vtb-logo-card" href="#redis-and-valkey"><img src="../assets/logos/databases/valkey.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Valkey</span><span class="vtb-logo-card__meta">valkey</span></span></a>
</div>
<!-- /logos:databases -->


| Engine | Extra | Native Config | Key Capabilities |
| --- | --- | --- | --- |
| **PostgreSQL** | `postgres` | `PostgreSQLConfig` | Pipelining, binary COPY, pgvector, JSONB, logical replication CDC, embedding pushdown, PgBouncer modes, IAM and Cloud SQL / AlloyDB dialers |
| **MySQL / MariaDB** | `mysql` | `MySQLConfig` | Binary prepared statements, statement batches in a transaction, Arrow streaming, out-of-band query cancellation, IAM and Cloud SQL mTLS dialers |
| **SQLite / libSQL** | `sqlite` | `SQLiteConfig` | Bundled SQLite 3.45+, WAL reader pool, binary JSONB, delayed-commit pipelines, online backup/restore, Arrow streaming |
| **Oracle 26ai** | `oracle` | `OracleConfig` | Thin driver (no Instant Client), native pooling with DRCP, Cloud Wallet mTLS and IAM auth, 26ai VECTOR and OSON, VPD tenancy, TxEventQ notifications, Arrow streaming |
| **SQL Server** | `mssql` | `MSSQLConfig` | TDS 7.4, automatic parameter rewriting, bulk load, query cancellation, statement batches in a transaction, Arrow streaming, Cloud SQL mTLS |
| **DuckDB** | `duckdb` | `DuckDBConfig` | Single-writer/multi-reader OLAP, savepoints, pipelining, rotating GCS httpfs secrets, Arrow streaming and Appender |
| **Google BigQuery** | `bigquery` | `BigQueryConfig` | Storage Read/Write API with Arrow streaming, Object Tables, dry-run cost ceilings, Events and Litestar stores |
| **Spanner** | `spanner` | `SpannerConfig` | GoogleSQL and Spangres, multiplexed sessions, automatic Aborted retry, BatchWrite, Data Boost partitioned Arrow reads, change streams |
| **Databricks** | `databricks` | `DatabricksConfig` | Databricks SQL warehouses, token providers, zero-copy Arrow cursors |
| **MongoDB** | `mongodb` | `MongoDBConfig` | Document driver, BSON codecs, Amazon DocumentDB helpers, OIDC auth, streaming BSON-to-Arrow export |
| **IBM Db2** | `db2` | `DB2Config` | Db2 LUW over DRDA, connection pools, TLS and Kerberos, LOB readers, streaming Arrow, query cancellation |
| **Sybase** | `sybase` | `SybaseConfig` | SAP Sybase over TDS 5.0 without FreeTDS or ODBC, TLS, placeholder rewriting, prepared statement cache, streaming Arrow |
| **Redis** | `redis` | `RedisConfig` | RESP3, atomic pipelines, client-side tracking cache invalidation, Sentinel, Cluster |
| **Valkey** | `valkey` | `ValkeyConfig` | RESP3 client-side caching, Valkey 9.0 hash-field expiration, redirect capability, Sentinel, Cluster, Memorystore IAM auth |
| **DataFusion** | — | `DataFusionConfig` | Federated SQL across SQL engines and Parquet/CSV object storage |

Note that `memory://` is not a database engine URL:

- MySQL configs and `PostgreSQLConfig.from_url("memory://")` raise `ImproperConfigurationError` immediately.
- Direct DSN construction on PostgreSQL, Redis, and Valkey accepts the string, then raises `ImproperConfigurationError` when initializing a driver or store factory.
- Parsing it through `DatabaseRegistry.parse_url` raises `ValueError`.
- In-process components (queues, object storage, and cache backends) continue to accept `memory://`.

### Spanner and BigQuery

The Spanner and BigQuery drivers support native Arrow streaming and local emulator workflows:

- **Partitioned Arrow reads and writes**: Spanner executes Data Boost partitioned queries in `select_to_arrow` and falls back to a single stream when a query is not root-partitionable. BigQuery streams Arrow reads and writes through the Storage Read and Write APIs.
- **Spanner DDL endpoint**: Admin DDL runs over REST. When `admin_endpoint` is omitted, Vertebra targets the standard Google endpoint for Google hosts and automatically maps the emulator port 9010 to REST port 9020. Other custom endpoints must set `admin_endpoint` explicitly.
- **Custom CA certificates**: `SpannerConfig.ca_pem` is for Spanner Omni or private HTTPS endpoints only; passing it with a Google or plain HTTP endpoint raises an error. `BigQueryConfig.ca_pem` applies to REST API calls only, while Storage Read and Write gRPC streams use system and Mozilla trust roots.
- **GoogleSQL placeholders**: In GoogleSQL mode, positional `$1..$N` placeholders outside strings, identifiers, and comments are rewritten to `@p1..@pN`.

```python
from vertebra.db.adapters.spanner import SpannerConfig, SyncSpannerDriver

emulator_config = SpannerConfig(
    project_id="local-project",
    instance_id="test-instance",
    database_id="app-db",
    endpoint="http://localhost:9010",
)
driver = SyncSpannerDriver(emulator_config)
```

### PostgreSQL

Install the `postgres` extra for native PostgreSQL support, including pipelining, typed positional parameter wrappers, logical replication CDC, and vector embedding pushdown:

```python
import msgspec
from vertebra.db.adapters.postgres import (
    AsyncPostgreSQLDriver,
    PgJSON,
    PgParameter,
    PgVector,
    PostgreSQLConfig,
)
from vertebra.db.adapters.postgres.embeddings import PostgresEmbeddingPushdown
from vertebra.embeddings import DatabaseEmbedder


class ArticleRow(msgspec.Struct):
    id: int
    metadata: dict[str, str]


config = PostgreSQLConfig(
    dsn="postgresql://app_user:secret@localhost:5432/app",
    pooler_mode="transaction",
    min_size=2,
    max_size=16,
)
async with AsyncPostgreSQLDriver(config) as driver:
    async with driver.pipeline() as pipe:
        pipe.execute(
            "INSERT INTO articles (id, metadata, embedding) VALUES ($1, $2, $3)",
            (
                1,
                PgJSON({"tier": "prod"}),
                PgVector((0.12, 0.48, 0.87), kind="vector"),
            ),
        )
        pipe.select(
            "SELECT id, metadata FROM articles WHERE id = $1",
            (PgParameter(1, type_oid=23),),
        )
        _, piped_rows = await pipe.results()

    articles = await driver.select(
        "SELECT id, metadata FROM articles WHERE id = $1",
        (1,),
        schema_type=ArticleRow,
    )
    embedder = DatabaseEmbedder(
        PostgresEmbeddingPushdown(driver, dimensions=768),
        dimensions=768,
    )
```

### Oracle 26ai

Install the `oracle` extra to connect to Oracle without Instant Client:

- **Target resolution and auth**: `OracleConfig` checks explicit connect descriptors, Cloud Wallet aliases, RAC/Data Guard topology, explicit DSNs, and host/port/service settings in order. Wallet zip archives extract in memory without temporary files. Set `auth_mode="token"` for IAM or OAuth2 bearer authentication.
- **Reset relay**: Enabled by default (`enable_reset_relay=True`) as a break fallback path. Set it to False to connect directly to the resolved address.
- **Pooling and DRCP**: Native pools run each physical connection on a dedicated worker thread, support out-of-band cancellation (`QueryCancelledError`), configure DRCP pooling, and piggyback client identifier, module, action, and ECID session metadata without extra round trips.
- **26ai types and Arrow**: Decodes binary OSON JSON and VECTOR embeddings (FLOAT32, FLOAT64, INT8, BINARY), supports single-round-trip DML RETURNING out-binds (`AsyncOracleDriver.exec_returning`), and streams Arrow batches directly.
- **Pipelines, VPD tenancy, and notifications**: Pipelines hold an ambient transaction or nested savepoint and commit only when the block exits cleanly. Tenant scopes apply trusted VPD procedures or client identifiers and evict the pooled session if reset fails. Notification sources stream TxEventQ and AQ events with reconnect backoff and liveness probes.

```python
import msgspec
from vertebra.db.adapters.oracle import AsyncOraclePool, OracleConfig
from vertebra.db.adapters.oracle.config import OracleDRCPConfig
from vertebra.db.adapters.oracle.notify import OracleNotifyConfig
from vertebra.db.rls import AsyncTenantConnectionScope, TenantScopeConfig


class DocumentChunk(msgspec.Struct):
    id: int
    title: str
    metadata: dict[str, str]


async with AsyncOraclePool(
    OracleConfig(
        wallet_zip=wallet_bytes,
        tns_alias="appdb_high",
        user="app_user",
        password="secret",
        drcp=OracleDRCPConfig(cclass="APP_POOL", purity="SELF"),
        context_namespace="APP_CTX",
        context_package_proc="APP_SEC.CTX_PKG.SET_TENANT",
        context_clear_proc="APP_SEC.CTX_PKG.CLEAR_TENANT",
    ),
    min_size=2,
    max_size=16,
) as pool:
    async with (
        pool.lease() as driver,
        AsyncTenantConnectionScope(
            driver,
            "tenant-acme",
            TenantScopeConfig(setting_name="tenant_id"),
        ),
    ):
        async with driver.pipeline() as pipe:
            pipe.execute(
                "INSERT INTO doc_chunks (id, title, metadata, embedding) "
                "VALUES (:id, :title, :meta, :vec)",
                {
                    "id": 1,
                    "title": "Vector Guide",
                    "meta": {"tier": "prod"},
                    "vec": [0.12, 0.48, 0.87],
                },
            )
            pipe.select("SELECT COUNT(*) AS total FROM doc_chunks")
            _, totals = await pipe.results()

        top_chunks = await driver.select(
            "SELECT id, title, metadata FROM doc_chunks "
            "ORDER BY VECTOR_DISTANCE(embedding, :query_vec, COSINE) "
            "FETCH FIRST 5 ROWS ONLY",
            {"query_vec": [0.10, 0.50, 0.85]},
            schema_type=DocumentChunk,
        )
        notifications = driver.notification_source(
            OracleNotifyConfig(queue_prefix="VTB_AQ_", wait_timeout_seconds=5),
        )
        await notifications.subscribe(["doc_events"])
        await notifications.publish("doc_events", b'{"doc_id": 1}')
        await notifications.close()
```

### SQLite

Install the `sqlite` extra for a bundled SQLite 3.45+ engine safe on free-threaded Python:

- **WAL reader pool**: Runs in WAL mode by default with one dedicated writer thread and configurable concurrent readers. Write transactions and in-memory databases always run on the writer thread.
- **Pipelines**: `driver.pipeline()` queues operations and executes them in one batch inside an ambient transaction or nested savepoint.
- **Online backup and restore**: `backup_to` and `restore_from` step through pages (256 pages per step by default) without blocking concurrent readers.
- **Arrow streaming**: `select_to_arrow()` writes query results straight to a shared-memory Arrow cursor.

```python
import msgspec
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SQLiteConfig


class UserRow(msgspec.Struct):
    id: int
    name: str


config = SQLiteConfig(
    path="app.db",
    wal_mode=True,
    busy_timeout_ms=5000,
    max_readers=4,
)
async with AsyncSQLiteDriver(config) as driver:
    async with driver.pipeline() as pipe:
        pipe.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
        pipe.execute("INSERT INTO users (id, name) VALUES (?, ?)", (1, "Ada"))
        pipe.select("SELECT id, name FROM users WHERE id = ?", (1,))
        _, _, rows = await pipe.results()

    user = await driver.select_one(
        "SELECT id, name FROM users WHERE id = ?",
        (1,),
        schema_type=UserRow,
    )
    await driver.backup_to("backup.db")
```

### Redis and Valkey

Install the `redis` or `valkey` extra for native RESP3 drivers with pipelining, client-side cache tracking invalidation, Sentinel, and Cluster routing (using `hash_slot` for CRC16 slot calculation).

Redis example:

```python
from vertebra.db.adapters.redis import AsyncRedisDriver, RedisConfig

config = RedisConfig.from_url("redis://localhost:6379/0")
async with AsyncRedisDriver(config) as driver:
    await driver.set("vtb:user:1", b'{"name": "Alice"}', ex=300)
    user_bytes = await driver.get("vtb:user:1")
    notifications = driver.notification_source()
    await notifications.subscribe(["user_events"])
```

Valkey adds support for Valkey 9.0 hash-field expiration, client redirect capability, and Google Cloud Memorystore IAM auth:

```python
from vertebra.db.adapters.valkey import AsyncValkeyDriver, ValkeyConfig

config = ValkeyConfig.from_url("valkey://localhost:6379/0")
async with AsyncValkeyDriver(config) as driver:
    await driver.set("vtb:user:1", b'{"name": "Alice"}', ex=300)
    user_bytes = await driver.get("vtb:user:1")
    await driver.execute_command(
        "HSET", "vtb:session:1", "token", "xyz", "ip", "127.0.0.1"
    )
    await driver.hexpire("vtb:session:1", 3600, "token")
    notifications = driver.notification_source()
    await notifications.subscribe(["user_events"])
```

### Errors and Cancellation

All database drivers raise exceptions rooted at `DatabaseError`, carrying SQLSTATE, vendor code, and an `is_transient` retry flag:

- **SQL errors**: Common subclasses include `NotFoundError`, `IntegrityError`, `OperationalError`, `ConnectionFailure`, `PoolExhaustedError`, `QueryCancelledError`, and `SerializationFailure`. See the [database API reference](../reference/db/core.md) for the full hierarchy.
- **Google Cloud errors**: `GoogleCloudError` and `GoogleCloudAuthError` expose gRPC status codes, HTTP status, and server retry delays.
- **Cloud DB dual inheritance**: `SpannerError` and `BigQueryError` inherit from both `GoogleCloudError` and `DatabaseError`. `SpannerAbortedError` also subclasses `SerializationFailure`, and `BigQueryRowError` subclasses `DataError` with per-row failure details on streaming writes.

```python
from vertebra._vertebra import SpannerAbortedError, SpannerError
from vertebra.db import DatabaseError, NotFoundError

try:
    driver.execute(
        "UPDATE singers SET active = TRUE WHERE singer_id = @id",
        {"id": 1},
    )
except SpannerAbortedError as exc:
    retry_ms = exc.retry_delay_ms or 10
except (SpannerError, NotFoundError, DatabaseError) as exc:
    is_retryable = exc.is_transient
```

Cancelling an awaited async driver call aborts its background task at the next suspension point. Requests already sent on the wire may still finish on the server.

## Statement Pipelining

Drivers that implement pipelining expose `driver.pipeline()`:

```python
with driver.pipeline() as pipe:
    pipe.select("SELECT id FROM orders WHERE account_id = $1", (account_id,))
    pipe.select(
        "SELECT COUNT(*) AS total FROM orders WHERE account_id = $1", (account_id,)
    )
    order_rows, total_rows = pipe.results()
```

Async drivers use an async context manager and await `pipe.results()`. Results come back in queue order, one entry per statement.

MySQL, MariaDB, and SQL Server do not pipeline on the wire. Their `pipeline()` sends the queued statements one at a time, in order, inside one transaction.

SQLSpec `execute_stack` automatically uses native pipelining when a stack has multiple execute operations and `continue_on_error=False`. Other stacks run sequentially inside a transaction. When `continue_on_error=True`, each operation commits or rolls back independently so later operations still run. Spanner keeps native batch DML for all-DML stacks, and BigQuery keeps its session transaction behavior.
