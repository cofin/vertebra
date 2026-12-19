# vertebra-mysql

Standalone native Rust MySQL 8.4/9 and MariaDB driver for Python with GIL-free sync and async execution, Arrow IPC streaming, PEP 249 DB-API 2.0, SQLAlchemy dialects, and SQLSpec adapters — with no `libmysqlclient` or web server required.

## Installation

```bash
uv add vertebra-mysql
```

Or with pip:

```bash
pip install vertebra-mysql
```

`vertebra-mysql` works completely standalone and pulls only its matching `vertebra-core` and `msgspec` packages (3 packages total — no web framework, no HTTP server, no `click`/`rich`/`anyio`/`pyyaml`, and no `libmysqlclient` system library).

If you also use the Vertebra HTTP server, install the paired extra:

```bash
uv add "vertebra-server[mysql]"
```

Install optional third-party integrations directly as needed (`uv add sqlalchemy`, `uv add sqlspec`, `uv add pyarrow`, or `uv add advanced-alchemy`).

## Features

- Native Rust MySQL 8.4/9 and MariaDB binary wire protocol client with server-side prepared statements and zero `libmysqlclient` dependency.
- GIL-free synchronous (`SyncMySQLDriver`) and asynchronous (`AsyncMySQLDriver`) drivers safe on free-threaded Python 3.14t/3.15t.
- Statement pipelining (`driver.pipeline()`), out-of-band `KILL QUERY` cancellation, and change stream support (`SyncMySQLChangeStreamSource`, `AsyncMySQLChangeStreamSource`).
- Cloud IAM token authentication via `AWSRDSIAMTokenProvider`, `AzureEntraTokenProvider`, and Google Cloud SQL (IAM on `:3306` or zero-sidecar `:3307` mTLS dialer), with lazy `effective_ssl_ca` resolution (auto-supplying the AWS RDS root CA bundle for remote AWS RDS IAM targets) and custom root CA support via `ssl_ca` on `MySQLConfig` or `ca_pem`/`ssl_ca` in DB-API `connect_args`.
- Zero-copy Arrow IPC streaming (`select_to_arrow`, `load_from_arrow`) and DBRPC v2 shared-memory broker connection leasing across worker processes.
- Built-in PEP 249 DB-API 2.0 (`vertebra.db.dbapi`), SQLAlchemy 2.1 sync/async dialects (`mysql+vertebra://`, `mysql+vertebra_async://`, and `+vtb`/`+vtb_async` aliases), and SQLSpec configs (`MySQLSyncConfig`, `MySQLAsyncConfig`).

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

Sync (`mysql+vertebra://` or `mysql+vtb://`):

```python
from sqlalchemy import create_engine, text

engine = create_engine("mysql+vertebra://user:password@localhost:3306/app")
with engine.connect() as conn:
    value = conn.execute(text("SELECT 1")).scalar_one()
engine.dispose()
```

Async (`mysql+vertebra_async://` or `mysql+vtb_async://`):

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
```

Async:

```python
import asyncio

from vertebra.extensions.sqlspec import MySQLAsyncConfig


async def main() -> None:
    config = MySQLAsyncConfig(dsn="mysql://user:password@localhost:3306/app")
    async with config.provide_session() as session:
        rows = await session.select("SELECT 1 AS ok")


asyncio.run(main())
```

## Compatibility

- Python 3.12 to 3.15, including free-threaded 3.14t and 3.15t builds.
- Prebuilt wheels for Linux (x86_64, aarch64; glibc 2.28+), macOS (x86_64, arm64), and Windows (x64).

## Links

- [Documentation](https://cofin.github.io/vertebra/)
- [Databases guide](https://cofin.github.io/vertebra/usage/databases/)
- [Source](https://github.com/cofin/vertebra/tree/main/src/rs/vertebra-mysql)
- [Issues](https://github.com/cofin/vertebra/issues)
- [Changelog](https://cofin.github.io/vertebra/changelog/)
