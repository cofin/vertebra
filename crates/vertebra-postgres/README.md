# vertebra-postgres

Standalone PostgreSQL Protocol 3.0 driver for Python with GIL-free sync and async execution, Arrow IPC streaming, PEP 249 DB-API 2.0, SQLAlchemy dialects, and SQLSpec adapters, with no `libpq` or web server required.

## Installation

Install `vertebra-postgres` directly for standalone database access:

```bash
uv add vertebra-postgres
```

Or with pip:

```bash
pip install vertebra-postgres
```

Installing `vertebra-postgres` pulls only `vertebra-postgres`, its matching `vertebra-core`, and `msgspec` (3 packages total) with no web framework, HTTP server, `click`, or `libpq` system library.

`uv add "vertebra-core[postgres]"` installs the same three packages.

### Add the server later

To add the Vertebra web server to the same project, run:

```bash
uv add vertebra-server
```

`uv add "vertebra-core[server]"` does the same.

The web framework, the `vtb` command, and the Litestar, FastAPI, Flask, Django, and Starlette integrations need `vertebra-server`. So do `AlchemyPlugin`, `SQLSpecPlugin`, `BrokerPlugin`, `SQLAlchemyStore`, and `SQLSpecStore`.

### Optional libraries

For optional integrations, install the packages you use directly alongside `vertebra-postgres`:

- Third-party libraries: install `sqlalchemy`, `sqlspec`, `advanced-alchemy`, or `pyarrow` directly (for example, `uv add vertebra-postgres sqlalchemy pyarrow`)
- Async SQLAlchemy engines: `uv add "sqlalchemy[asyncio]"`

## Features

- Native PostgreSQL Protocol 3.0 client and connection pool with zero `libpq` dependency.
- GIL-free synchronous (`SyncPostgreSQLDriver`) and asynchronous (`AsyncPostgreSQLDriver`) drivers safe on free-threaded Python 3.14t/3.15t.
- Single round-trip statement `pipeline()`, binary `COPY` streaming, `pgvector`, `JSONB`, and `LISTEN/NOTIFY`.
- Logical replication change streams via `AsyncPostgresChangeStreamSource`.
- PgBouncer, PgCat, and pgdog pooler support (`pooler_mode="transaction"` / `"statement"`), zero-sidecar Google Cloud SQL (`:3307`) and AlloyDB (`:5433`) mTLS dialers, GCP/AWS RDS/Aurora DSQL/Azure Entra IAM token authentication, and `tls_profile="strict"`.
- Zero-copy Arrow IPC streaming (`select_to_arrow`, `load_from_arrow`) and DBRPC v2 shared-memory broker leasing with cross-process paged Arrow IPC cursors.
- Built-in PEP 249 DB-API 2.0 (`vertebra.db.dbapi`), SQLAlchemy 2.1 sync/async dialects (`postgresql+vertebra://` and `postgresql+vertebra_async://`), and SQLSpec configs (`PostgresSyncConfig`, `PostgresAsyncConfig`).

## Quickstart

### Native Sync Driver

```python
from vertebra.db.adapters.postgres import PostgreSQLConfig, SyncPostgreSQLDriver

config = PostgreSQLConfig(dsn="postgresql://user:password@localhost:5432/app")
with SyncPostgreSQLDriver(config) as db:
    rows = db.select("SELECT id, name FROM users WHERE active = $1", (True,))
```

### Native Async Driver

```python
import asyncio

from vertebra.db.adapters.postgres import AsyncPostgreSQLDriver, PostgreSQLConfig


async def main() -> None:
    config = PostgreSQLConfig(dsn="postgresql://user:password@localhost:5432/app")
    async with AsyncPostgreSQLDriver(config) as db:
        rows = await db.select("SELECT id, name FROM users WHERE active = $1", (True,))


asyncio.run(main())
```

### PEP 249 DB-API 2.0

By default, `conn.close()` keeps the shared driver pool open (`share_pool=True`). Pass `share_pool=False` to close the driver too. PostgreSQL statements take `$1`, `%s`, or `%(name)s` placeholders, not `?`, although `vertebra.db.dbapi.paramstyle` is `"qmark"`.

Sync:

```python
from vertebra.db.dbapi import connect

conn = connect("postgresql://user:password@localhost:5432/app")
with conn:
    cursor = conn.cursor()
    cursor.execute("SELECT id, name FROM users WHERE id = $1", (1,))
    row = cursor.fetchone()
conn.close()
```

Async:

```python
import asyncio

from vertebra.db.dbapi import AsyncDBAPIConnection


async def main() -> None:
    conn = AsyncDBAPIConnection("postgresql://user:password@localhost:5432/app")
    async with conn:
        cursor = conn.cursor()
        await cursor.execute("SELECT id, name FROM users WHERE id = $1", (1,))
        row = await cursor.fetchone()
    await conn.close()


asyncio.run(main())
```

### SQLAlchemy

Sync (`postgresql+vertebra://`):

```python
from sqlalchemy import create_engine, text

engine = create_engine("postgresql+vertebra://user:password@localhost:5432/app")
with engine.connect() as conn:
    value = conn.execute(text("SELECT 1")).scalar_one()
engine.dispose()
```

Async (`postgresql+vertebra_async://`):

```python
import asyncio

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine


async def main() -> None:
    engine = create_async_engine("postgresql+vertebra_async://user:password@localhost:5432/app")
    async with engine.connect() as conn:
        value = (await conn.execute(text("SELECT 1"))).scalar_one()
    await engine.dispose()


asyncio.run(main())
```

### SQLSpec

Sync:

```python
from vertebra.extensions.sqlspec import PostgresSyncConfig

config = PostgresSyncConfig(dsn="postgresql://user:password@localhost:5432/app")
with config.provide_session() as session:
    rows = session.select("SELECT 1 AS ok")
config.close()
```

Async:

```python
import asyncio

from vertebra.extensions.sqlspec import PostgresAsyncConfig


async def main() -> None:
    config = PostgresAsyncConfig(dsn="postgresql://user:password@localhost:5432/app")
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
- [Source](https://github.com/cofin/vertebra/tree/main/crates/vertebra-postgres)
- [Issues](https://github.com/cofin/vertebra/issues)
- [Changelog](https://cofin.github.io/vertebra/changelog/)
