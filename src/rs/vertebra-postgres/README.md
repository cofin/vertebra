# vertebra-postgres

Standalone native Rust PostgreSQL Protocol 3.0 driver for Python with GIL-free sync and async execution, Arrow IPC streaming, PEP 249 DB-API 2.0, SQLAlchemy dialects, and SQLSpec adapters — with no `libpq` or web server required.

## Installation

```bash
uv add vertebra-postgres
```

Or with pip:

```bash
pip install vertebra-postgres
```

`vertebra-postgres` works completely standalone and pulls only its matching `vertebra-core` and `msgspec` packages (3 packages total — no web framework, no HTTP server, no `click`/`rich`/`anyio`/`pyyaml`, and no `libpq` system library).

If you also use the Vertebra HTTP server, install the paired extra:

```bash
uv add "vertebra-server[postgres]"
```

Install optional third-party integrations directly as needed (`uv add sqlalchemy`, `uv add sqlspec`, `uv add pyarrow`, or `uv add advanced-alchemy`).

## Features

- Native Rust PostgreSQL Protocol 3.0 client and connection pool with zero `libpq` dependency.
- GIL-free synchronous (`SyncPostgreSQLDriver`) and asynchronous (`AsyncPostgreSQLDriver`) drivers safe on free-threaded Python 3.14t/3.15t.
- Single round-trip statement `pipeline()`, binary `COPY` streaming, `pgvector`, `JSONB`, and `LISTEN/NOTIFY`.
- Logical replication change streams via `AsyncPostgresChangeStreamSource`.
- PgBouncer, PgCat, and pgdog pooler support (`pooler_mode="transaction"` / `"statement"`), zero-sidecar Google Cloud SQL (`:3307`) and AlloyDB (`:5433`) mTLS dialers, GCP/AWS RDS/Aurora DSQL/Azure Entra IAM token authentication, and `tls_profile="strict"`.
- Zero-copy Arrow IPC streaming (`select_to_arrow`, `load_from_arrow`) and DBRPC v2 shared-memory broker leasing with cross-process paged row cursors.
- Built-in PEP 249 DB-API 2.0 (`vertebra.db.dbapi`), SQLAlchemy 2.1 sync/async dialects (`postgresql+vertebra://`, `postgresql+vertebra_async://`, and `+vtb`/`+vtb_async` aliases), and SQLSpec configs (`PostgresSyncConfig`, `PostgresAsyncConfig`).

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

Sync (`postgresql+vertebra://` or `postgresql+vtb://`):

```python
from sqlalchemy import create_engine, text

engine = create_engine("postgresql+vertebra://user:password@localhost:5432/app")
with engine.connect() as conn:
    value = conn.execute(text("SELECT 1")).scalar_one()
engine.dispose()
```

Async (`postgresql+vertebra_async://` or `postgresql+vtb_async://`):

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
```

Async:

```python
import asyncio

from vertebra.extensions.sqlspec import PostgresAsyncConfig


async def main() -> None:
    config = PostgresAsyncConfig(dsn="postgresql://user:password@localhost:5432/app")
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
- [Source](https://github.com/cofin/vertebra/tree/main/src/rs/vertebra-postgres)
- [Issues](https://github.com/cofin/vertebra/issues)
- [Changelog](https://cofin.github.io/vertebra/changelog/)
