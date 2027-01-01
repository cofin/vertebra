# vertebra-mssql

Standalone Microsoft SQL Server (TDS 7.4) driver, PEP 249 DB-API 2.0, SQLAlchemy, and SQLSpec client for Python, requiring zero ODBC Driver Manager or FreeTDS libraries and no web server.

## Installation

Install `vertebra-mssql` directly for standalone database access:

```bash
uv add vertebra-mssql
```

Or with pip:

```bash
pip install vertebra-mssql
```

Installing `vertebra-mssql` pulls only `vertebra-mssql`, its matching `vertebra-core`, and `msgspec` (3 packages total) with no web framework, HTTP server, `click`, or ODBC / FreeTDS C libraries.

`uv add "vertebra-core[mssql]"` installs the same three packages.

### Add the server later

To add the Vertebra web server to the same project, run:

```bash
uv add vertebra-server
```

`uv add "vertebra-core[server]"` does the same.

The web framework, the `vtb` command, and the Litestar, FastAPI, Flask, Django, and Starlette integrations need `vertebra-server`. So do `AlchemyPlugin`, `SQLSpecPlugin`, `BrokerPlugin`, `SQLAlchemyStore`, and `SQLSpecStore`.

### Optional libraries

For optional integrations, install the packages you use directly alongside `vertebra-mssql`:

- Third-party libraries: install `sqlalchemy`, `sqlspec`, `advanced-alchemy`, or `pyarrow` directly (for example, `uv add vertebra-mssql sqlalchemy pyarrow`)
- Async SQLAlchemy engines: `uv add "sqlalchemy[asyncio]"`

## Features

- Native TDS 7.4 wire protocol for SQL Server 2012+ and Azure SQL with zero ODBC Driver Manager or FreeTDS dependency.
- Synchronous (`SyncMSSQLDriver`) and asynchronous (`AsyncMSSQLDriver`) drivers with `?` and `$1` placeholder rewriting to `sp_executesql` `@P1` parameters, SQL Server Browser named-instance resolution, and Always On `read_only_intent` / `ENVCHANGE` routing.
- Azure SQL and Microsoft Entra ID (`FEDAUTH`) token authentication (`AzureEntraTokenProvider`, `aad_token`), Google Cloud SQL for SQL Server `:3307` mTLS dialer, TLS-in-TDS or TLS-first `encryption="strict"`, `tls_profile="strict"`, custom CA verification via `ca_pem` / `ssl_ca`, and mTLS client certificates.
- Zero-copy `VTBARROW` shared-memory Arrow IPC streaming (`select_to_arrow`, `stream_arrow_batches`), TDS `BulkLoad` Arrow ingestion (`load_from_arrow`), out-of-band `ATTENTION` query cancellation, transactional pipelines, Change Tracking streams, and `DBRPC v2` cross-worker shared-memory broker leasing. Results with fewer than `threshold_rows` rows (256 by default) and less than 64 KiB of data stay in process memory.
- `MSSQLConfig` takes `ca_pem`. `ssl_ca` is a DB-API option.
- `stream_arrow_batches` reads the full result into memory before it yields the first batch.

## Quickstart

The driver verifies the server certificate by default. For a local server with a self-signed certificate, add `?trust_server_certificate=true` to the URL.

### Native Sync and Async Drivers

```python
from vertebra.db.adapters.mssql import MSSQLConfig, SyncMSSQLDriver

config = MSSQLConfig.from_url("mssql://sa:StrongPass1!@localhost:1433/master")

with SyncMSSQLDriver(config) as driver:
    row = driver.select_one("SELECT ? AS id", (1,))
    print(row)
```

```python
import asyncio

from vertebra.db.adapters.mssql import AsyncMSSQLDriver, MSSQLConfig


async def main() -> None:
    config = MSSQLConfig.from_url("mssql://sa:StrongPass1!@localhost:1433/master")
    async with AsyncMSSQLDriver(config) as driver:
        row = await driver.select_one("SELECT ? AS id", (1,))
        print(row)


asyncio.run(main())
```

### PEP 249 DB-API 2.0

By default, `conn.close()` keeps the shared driver pool open (`share_pool=True`). Pass `share_pool=False` to close the driver too.

```python
from vertebra.db.dbapi import connect

conn = connect("mssql://sa:StrongPass1!@localhost:1433/master")
try:
    with conn.cursor() as cur:
        cur.execute("SELECT ? AS id", (1,))
        row = cur.fetchone()
        print(row)
finally:
    conn.close()
```

```python
import asyncio

from vertebra.db.dbapi import AsyncDBAPIConnection


async def main() -> None:
    conn = AsyncDBAPIConnection("mssql://sa:StrongPass1!@localhost:1433/master")
    try:
        async with conn.cursor() as cur:
            await cur.execute("SELECT ? AS id", (1,))
            row = await cur.fetchone()
            print(row)
    finally:
        await conn.close()


asyncio.run(main())
```

### SQLAlchemy

Install `sqlalchemy` directly; the `mssql+vertebra://` and `mssql+vertebra_async://` dialects register automatically via entry points.

```python
from sqlalchemy import create_engine, text

engine = create_engine("mssql+vertebra://sa:StrongPass1!@localhost:1433/master")
with engine.connect() as conn:
    value = conn.execute(text("SELECT :id"), {"id": 1}).scalar_one()
    print(value)
engine.dispose()
```

```python
import asyncio

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine


async def main() -> None:
    engine = create_async_engine(
        "mssql+vertebra_async://sa:StrongPass1!@localhost:1433/master"
    )
    async with engine.connect() as conn:
        result = await conn.execute(text("SELECT :id"), {"id": 1})
        print(result.scalar_one())
    await engine.dispose()


asyncio.run(main())
```

### SQLSpec

Install `sqlspec` directly to use `MSSQLSyncConfig` and `MSSQLAsyncConfig`.

```python
from vertebra.extensions.sqlspec import MSSQLSyncConfig

config = MSSQLSyncConfig("mssql://sa:StrongPass1!@localhost:1433/master")
with config.provide_session() as session:
    row = session.select_one("SELECT ? AS id", (1,))
    print(row)
config.close()
```

```python
import asyncio

from vertebra.extensions.sqlspec import MSSQLAsyncConfig


async def main() -> None:
    config = MSSQLAsyncConfig("mssql://sa:StrongPass1!@localhost:1433/master")
    async with config.provide_session() as session:
        row = await session.select_one("SELECT ? AS id", (1,))
        print(row)
    await config.close()


asyncio.run(main())
```

## Compatibility

- Python 3.12 to 3.15, including free-threaded 3.14t and 3.15t builds.
- Microsoft SQL Server 2012+ and Azure SQL Database.
- Prebuilt wheels for Linux x86_64 and aarch64 (glibc 2.28+ or musl 1.2+), macOS x86_64 and arm64, and Windows x64 and ARM64.

## Links

- [Documentation](https://cofin.github.io/vertebra/)
- [Databases guide](https://cofin.github.io/vertebra/usage/databases/)
- [Source](https://github.com/cofin/vertebra/tree/main/crates/vertebra-mssql)
- [Issues](https://github.com/cofin/vertebra/issues)
- [Changelog](https://cofin.github.io/vertebra/changelog/)
