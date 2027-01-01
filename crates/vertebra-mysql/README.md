# vertebra-mysql

Standalone MySQL 8.4/9 and MariaDB driver for Python with GIL-free sync and async execution, Arrow IPC streaming, PEP 249 DB-API 2.0, SQLAlchemy dialects, and SQLSpec adapters, with no `libmysqlclient` or web server required.

## Installation

Install `vertebra-mysql` directly for standalone database access:

```bash
uv add vertebra-mysql
```

Or with pip:

```bash
pip install vertebra-mysql
```

Installing `vertebra-mysql` pulls only `vertebra-mysql`, its matching `vertebra-core`, and `msgspec` (3 packages total) with no web framework, HTTP server, `click`, or `libmysqlclient` system library.

`uv add "vertebra-core[mysql]"` installs the same three packages.

### Add the server later

To add the Vertebra web server to the same project, run:

```bash
uv add vertebra-server
```

`uv add "vertebra-core[server]"` does the same.

The web framework, the `vtb` command, and the Litestar, FastAPI, Flask, Django, and Starlette integrations need `vertebra-server`. So do `AlchemyPlugin`, `SQLSpecPlugin`, `BrokerPlugin`, `SQLAlchemyStore`, and `SQLSpecStore`.

### Optional libraries

For optional integrations, install the packages you use directly alongside `vertebra-mysql`:

- Third-party libraries: install `sqlalchemy`, `sqlspec`, `advanced-alchemy`, or `pyarrow` directly (for example, `uv add vertebra-mysql sqlalchemy pyarrow`)
- Async SQLAlchemy engines: `uv add "sqlalchemy[asyncio]"`

## Features

- Native MySQL 8.4/9 and MariaDB binary wire protocol client with server-side prepared statements and zero `libmysqlclient` dependency.
- GIL-free synchronous (`SyncMySQLDriver`) and asynchronous (`AsyncMySQLDriver`) drivers safe on free-threaded Python 3.14t/3.15t.
- Batched statements (`driver.pipeline()`) that run in order inside one transaction, out-of-band `KILL QUERY` cancellation, and change stream support (`SyncMySQLChangeStreamSource`, `AsyncMySQLChangeStreamSource`).
- Cloud IAM token authentication via `AWSRDSIAMTokenProvider`, `AzureEntraTokenProvider`, and Google Cloud SQL (IAM on `:3306` or zero-sidecar `:3307` mTLS dialer), with lazy `effective_ssl_ca` resolution (auto-supplying the AWS RDS root CA bundle for remote AWS RDS IAM targets) and custom root CA support via `ssl_ca` on `MySQLConfig` or `ca_pem`/`ssl_ca` in DB-API `connect_args`.
- Zero-copy Arrow IPC streaming (`select_to_arrow`, `load_from_arrow`) and DBRPC v2 shared-memory broker connection leasing across worker processes. Results with fewer than `threshold_rows` rows (256 by default) and less than 64 KiB of data stay in process memory.
- Built-in PEP 249 DB-API 2.0 (`vertebra.db.dbapi`), SQLAlchemy 2.1 sync/async dialects (`mysql+vertebra://` and `mysql+vertebra_async://`), and SQLSpec configs (`MySQLSyncConfig`, `MySQLAsyncConfig`).
- TLS uses `tls_profile="compatible"`. The config rejects `tls_profile="strict"`.
- `mariadb://` URLs work with the native drivers, DB-API, and SQLSpec. SQLAlchemy has only the `mysql+vertebra://` and `mysql+vertebra_async://` names.

## Quickstart

### Native Sync Driver

```python
from vertebra.db.adapters.mysql import MySQLConfig, SyncMySQLDriver

config = MySQLConfig(dsn="mysql://user:password@localhost:3306/app")
with SyncMySQLDriver(config) as db:
    rows = db.select("SELECT id, name FROM users WHERE active = ?", (True,))
```

### Native Async Driver

```python
import asyncio

from vertebra.db.adapters.mysql import AsyncMySQLDriver, MySQLConfig


async def main() -> None:
    config = MySQLConfig(dsn="mysql://user:password@localhost:3306/app")
    async with AsyncMySQLDriver(config) as db:
        rows = await db.select("SELECT id, name FROM users WHERE active = ?", (True,))


asyncio.run(main())
```

### PEP 249 DB-API 2.0

By default, `conn.close()` keeps the shared driver pool open (`share_pool=True`). Pass `share_pool=False` to close the driver too.

Sync:

```python
from vertebra.db.dbapi import connect

conn = connect("mysql://user:password@localhost:3306/app")
with conn:
    cursor = conn.cursor()
    cursor.execute("SELECT id, name FROM users WHERE id = ?", (1,))
    row = cursor.fetchone()
conn.close()
```

Async:

```python
import asyncio

from vertebra.db.dbapi import AsyncDBAPIConnection


async def main() -> None:
    conn = AsyncDBAPIConnection("mysql://user:password@localhost:3306/app")
    async with conn:
        cursor = conn.cursor()
        await cursor.execute("SELECT id, name FROM users WHERE id = ?", (1,))
        row = await cursor.fetchone()
    await conn.close()


asyncio.run(main())
```

### SQLAlchemy

Sync (`mysql+vertebra://`):

```python
from sqlalchemy import create_engine, text

engine = create_engine("mysql+vertebra://user:password@localhost:3306/app")
with engine.connect() as conn:
    value = conn.execute(text("SELECT 1")).scalar_one()
engine.dispose()
```

Async (`mysql+vertebra_async://`):

```python
import asyncio

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine


async def main() -> None:
    engine = create_async_engine("mysql+vertebra_async://user:password@localhost:3306/app")
    async with engine.connect() as conn:
        value = (await conn.execute(text("SELECT 1"))).scalar_one()
    await engine.dispose()


asyncio.run(main())
```

### SQLSpec

Sync:

```python
from vertebra.extensions.sqlspec import MySQLSyncConfig

config = MySQLSyncConfig(dsn="mysql://user:password@localhost:3306/app")
with config.provide_session() as session:
    rows = session.select("SELECT 1 AS ok")
config.close()
```

Async:

```python
import asyncio

from vertebra.extensions.sqlspec import MySQLAsyncConfig


async def main() -> None:
    config = MySQLAsyncConfig(dsn="mysql://user:password@localhost:3306/app")
    async with config.provide_session() as session:
        rows = await session.select("SELECT 1 AS ok")
    await config.close()


asyncio.run(main())
```

## Compatibility

- Python 3.12 to 3.15, including free-threaded 3.14t and 3.15t builds.
- Prebuilt wheels for Linux x86_64 and aarch64 (glibc 2.28+ or musl 1.2+), macOS x86_64 and arm64, and Windows x64 and ARM64.

## Links

- [Documentation](https://cofin.github.io/vertebra/)
- [Databases guide](https://cofin.github.io/vertebra/usage/databases/)
- [Source](https://github.com/cofin/vertebra/tree/main/crates/vertebra-mysql)
- [Issues](https://github.com/cofin/vertebra/issues)
- [Changelog](https://cofin.github.io/vertebra/changelog/)
