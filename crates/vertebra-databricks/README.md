# vertebra-databricks

Standalone Databricks SQL client for Python combining Statement Execution REST v2.0 and HiveServer2 Thrift transports with GIL-free sync and async execution, Arrow Cloud Fetch streaming, PEP 249 DB-API 2.0, SQLAlchemy 2.1, and SQLSpec without ODBC or `databricks-sql-connector`.

## Installation

Install `vertebra-databricks` directly for standalone lakehouse jobs, analytics scripts, and data services:

```bash
uv add vertebra-databricks
```

```bash
pip install vertebra-databricks
```

Installing `vertebra-databricks` pulls in only three packages: `vertebra-databricks`, its pinned `vertebra-core` runtime, and `msgspec`. It installs no web framework, HTTP server, `click`, ODBC drivers, or vendor Python SDKs.

`uv add "vertebra-core[databricks]"` installs the same three packages.

### Add the server later

To add the Vertebra web server to the same project, run:

```bash
uv add vertebra-server
```

`uv add "vertebra-core[server]"` does the same.

The web framework, the `vtb` command, and the Litestar, FastAPI, Flask, Django, and Starlette integrations need `vertebra-server`. So do `AlchemyPlugin`, `SQLSpecPlugin`, `BrokerPlugin`, `SQLAlchemyStore`, and `SQLSpecStore`.

### Optional libraries

For optional integrations, install third-party libraries directly alongside `vertebra-databricks`: `pyarrow` for Arrow table conversion, `sqlalchemy` and `alembic` for SQLAlchemy 2.1 and migrations, `sqlspec` (0.77.0 or later) for SQLSpec sessions, or `advanced-alchemy` for repository layers.

Install `vertebra-storage` and `pyarrow` to stage Parquet files with `load_from_arrow(..., staging_uri=...)`.

## Features

- **Hybrid REST v2.0 and HiveServer2 Thrift**: Routes SQL warehouses through Statement Execution REST API v2.0 (`EXTERNAL_LINKS` with `ARROW_STREAM` + `LZ4_FRAME`, plus `INLINE` `JSON_ARRAY`) and interactive clusters through a clean-room HiveServer2 Thrift (`TBinaryProtocol`) HTTP client supporting `TSparkParameter` bindings and Cloud Fetch links.
- **Flexible authentication**: Set `auth_type`, or leave the default `auto` to use the first credentials found. Supports personal access tokens (`pat`), OAuth 2.0 M2M service principal client credentials (`oauth-m2m` via `/oidc/v1/token`), environment variables (`env`), `.databrickscfg` INI profiles (`config-file`), explicit CLI token providers (`cli`: Databricks CLI U2M, `az`, `gcloud`), and custom token callbacks (`callback`, with `token_provider`).
- **Transactions over Thrift**: SQL warehouse paths use REST, which is stateless and has no transactions. `begin()` raises `NotSupportedError` there. Set `protocol="thrift"` or use a cluster `http_path` for transactions.
- **Workspace mTLS, strict TLS 1.3, and origin-isolated downloads**: Accepts mutual-TLS client identities (`client_cert_pem` and `client_key_pem`), custom CA bundles (`ca_pem`), and `tls_profile="strict"` (TLS 1.3 over `https://`), while fetching S3/ADLS/GCS presigned result chunks through a separate unauthenticated 4-way concurrent downloader that never forwards workspace `Authorization` headers or client TLS identities to storage origins or redirect targets.
- **Zero-copy Arrow streaming and bulk ingestion**: Streams `EXTERNAL_LINKS` and Cloud Fetch chunks into shared-memory `ArrowCursor` handles via `select_to_arrow()`, and bulk-loads Arrow tables via `load_from_arrow()` (staged Parquet `COPY INTO` or batched parameterized `INSERT INTO`).
- **PEP 249 DB-API 2.0, SQLAlchemy 2.1, Alembic, and SQLSpec**: Provides `vertebra.db.dbapi.connect()`, registers `databricks+vertebra://` and `databricks+vertebra_async://`, and ships `DatabricksSyncConfig` / `DatabricksAsyncConfig`. For migrations, add `import vertebra.extensions.sqlalchemy.alembic` to your Alembic `env.py`; that import registers `DatabricksAlembicImpl`.

## Quickstart

### Synchronous Native Driver

```python
from vertebra.db.adapters.databricks import DatabricksConfig, SyncDatabricksDriver

config = DatabricksConfig(
    host="https://dbc-1234.cloud.databricks.com",
    http_path="/sql/1.0/warehouses/abc123",
    token="dapi-example-token",
    catalog="main",
    schema="analytics",
    tls_profile="strict",
)

with SyncDatabricksDriver(config) as db:
    rows = db.fetch_dicts("SELECT region, COUNT(*) AS orders FROM sales GROUP BY region")
    with db.select_to_arrow("SELECT order_id, amount FROM sales LIMIT 1000") as arrow_cursor:
        orders = arrow_cursor.to_pylist()
```

### Asynchronous Native Driver (OAuth M2M)

```python
import asyncio
from vertebra.db.adapters.databricks import AsyncDatabricksDriver, DatabricksConfig


async def main() -> None:
    config = DatabricksConfig(
        host="https://dbc-1234.cloud.databricks.com",
        warehouse_id="abc123",
        catalog="main",
        schema="analytics",
        auth_type="oauth-m2m",
        client_id="sp-client-id",
        client_secret="sp-client-secret",
    )
    async with AsyncDatabricksDriver(config) as db:
        rows = await db.fetch_dicts("SELECT current_catalog() AS catalog, current_schema() AS schema")
        with await db.select_to_arrow("SELECT * FROM sales LIMIT 500") as arrow_cursor:
            sales = arrow_cursor.to_pylist()


asyncio.run(main())
```

### PEP 249 DB-API 2.0

Pass `autocommit=True` for SQL warehouses. The default mode opens a transaction, which REST connections reject. The SQLAlchemy dialect sets this option for you.

```python
from vertebra.db import dbapi

conn = dbapi.connect(
    "databricks://token:dapi-example-token@dbc-1234.cloud.databricks.com/main/analytics"
    "?http_path=/sql/1.0/warehouses/abc123",
    autocommit=True,
)
try:
    cur = conn.cursor()
    cur.execute("SELECT 1 AS ok")
    row = cur.fetchone()
    cur.close()
finally:
    conn.close()
```

By default, `conn.close()` keeps the shared driver pool open (`share_pool=True`). Pass `share_pool=False` to close the driver too. For asynchronous code, use `AsyncDBAPIConnection` from `vertebra.db.dbapi`.

### SQLAlchemy 2.1

```python
from sqlalchemy import create_engine, text

engine = create_engine(
    "databricks+vertebra://token:dapi-example-token@dbc-1234.cloud.databricks.com/main/analytics"
    "?http_path=/sql/1.0/warehouses/abc123"
)
with engine.connect() as conn:
    rows = conn.execute(text("SELECT 1 AS ok")).fetchall()
engine.dispose()
```

For asynchronous engines, pass `databricks+vertebra_async://...` to `sqlalchemy.ext.asyncio.create_async_engine`.

### SQLSpec

```python
from sqlspec import SQLSpec
from vertebra.extensions.sqlspec import DatabricksSyncConfig

spec = SQLSpec()
dbx_config = spec.add_config(
    DatabricksSyncConfig(
        host="https://dbc-1234.cloud.databricks.com",
        http_path="/sql/1.0/warehouses/abc123",
        token="dapi-example-token",
        catalog="main",
        schema="analytics",
    )
)
try:
    with spec.provide_session(dbx_config) as session:
        rows = session.select("SELECT 1 AS ok")
finally:
    dbx_config.close()
```

Use `DatabricksAsyncConfig` with the same parameters for asynchronous SQLSpec sessions, and await its `close()`.

## Compatibility

- Python 3.12 to 3.15, including free-threaded 3.14t and 3.15t builds.
- Prebuilt wheels for Linux x86_64 and aarch64 (glibc 2.28+ or musl 1.2+), macOS x86_64 and arm64, and Windows x64 and ARM64.

## Links

- [Documentation](https://cofin.github.io/vertebra/)
- [Databases guide](https://cofin.github.io/vertebra/usage/databases/)
- [SQLSpec and SQLAlchemy guide](https://cofin.github.io/vertebra/usage/extensions/)
- [Source](https://github.com/cofin/vertebra/tree/main/crates/vertebra-databricks)
- [Issues](https://github.com/cofin/vertebra/issues)
- [Changelog](https://cofin.github.io/vertebra/changelog/)
