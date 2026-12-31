# vertebra-duckdb

Standalone DuckDB 2.0 driver for Python with GIL-free sync and async execution, zero-copy Arrow IPC streaming, PEP 249 DB-API 2.0, built-in SQLAlchemy dialects, and SQLSpec adapters, with no external `duckdb` package, `duckdb_engine`, or web server required.

## Installation

Install `vertebra-duckdb` directly for standalone database access:

```bash
uv add vertebra-duckdb
```

Or with pip:

```bash
pip install vertebra-duckdb
```

Installing `vertebra-duckdb` pulls only `vertebra-duckdb`, its matching `vertebra-core`, and `msgspec` (3 packages total) with no web framework, HTTP server, `click`, or separate `duckdb` or `duckdb_engine` packages.

`uv add "vertebra-core[duckdb]"` installs the same three packages.

### Add the server later

To add the Vertebra web server to the same project, run:

```bash
uv add vertebra-server
```

`uv add "vertebra-core[server]"` does the same.

The web framework, the `vtb` command, and the Litestar, FastAPI, Flask, Django, and Starlette integrations need `vertebra-server`. So do `AlchemyPlugin`, `SQLSpecPlugin`, `BrokerPlugin`, `SQLAlchemyStore`, and `SQLSpecStore`.

### Optional libraries

For optional integrations, install the packages you use directly alongside `vertebra-duckdb`:

- Third-party libraries: install `sqlalchemy`, `sqlspec`, `advanced-alchemy`, or `pyarrow` directly (for example, `uv add vertebra-duckdb sqlalchemy pyarrow`)
- Async SQLAlchemy engines: `uv add "sqlalchemy[asyncio]"`

## Features

- Bundled embedded DuckDB 2.0 analytical engine compiled into the wheel with single-writer / multi-reader pooling and query `pipeline()` support.
- GIL-free synchronous (`SyncDuckDBDriver`) and asynchronous (`AsyncDuckDBDriver`) drivers safe on free-threaded Python 3.14t/3.15t.
- Process-local named in-memory databases (`:memory:<name>`) shared across connections in the same process without creating temporary files.
- Full nested type decoding including nested `TIMESTAMPTZ` values inside structs and lists, plus `DuckDBSecretConfig` with rotating credentials for S3, GCS, Azure, and HTTP.
- Zero-copy Arrow IPC streaming (`select_to_arrow`, `stream_arrow_batches`, `load_from_arrow` via DuckDB's `Appender`), plus DBRPC v2 shared-memory broker support with journal-replay savepoints (`savepoint`, `rollback_to_savepoint`, `release_savepoint`).
- Built-in PEP 249 DB-API 2.0 (`vertebra.db.dbapi`), self-contained SQLAlchemy 2.1 sync/async dialects (`duckdb+vertebra://` and `duckdb+vertebra_async://`) without `duckdb_engine`, and SQLSpec configs (`DuckDBSyncConfig`, `DuckDBAsyncConfig`).
- For rotating GCS credentials, pass `SyncGcsBearerSecretProvider` or `AsyncGcsBearerSecretProvider` from `vertebra.storage` as `value_provider`.
- The wheel does not include `httpfs` or `parquet`. `DuckDBConfig(extensions=("httpfs", "parquet"))` loads them and downloads them if needed.
- Queue stores: `SyncDuckDBQueueStore` and `AsyncDuckDBQueueStore`.

## Quickstart

### Native Sync Driver

```python
from vertebra.db.adapters.duckdb import DuckDBConfig, SyncDuckDBDriver

config = DuckDBConfig(path=":memory:analytics")
with SyncDuckDBDriver(config) as db:
    db.execute("CREATE TABLE metrics (id INTEGER, value DOUBLE)")
    db.execute("INSERT INTO metrics VALUES (?, ?)", (1, 99.5))
    rows = db.select("SELECT id, value FROM metrics WHERE id = ?", (1,))
```

### Native Async Driver

```python
import asyncio

from vertebra.db.adapters.duckdb import AsyncDuckDBDriver, DuckDBConfig


async def main() -> None:
    config = DuckDBConfig(path=":memory:")
    async with AsyncDuckDBDriver(config) as db:
        await db.execute("CREATE TABLE metrics (id INTEGER, value DOUBLE)")
        await db.execute("INSERT INTO metrics VALUES (?, ?)", (1, 99.5))
        rows = await db.select("SELECT id, value FROM metrics WHERE id = ?", (1,))


asyncio.run(main())
```

### PEP 249 DB-API 2.0

By default, `conn.close()` keeps the shared driver pool open (`share_pool=True`). Pass `share_pool=False` to close the driver too. Each `:memory:` connection has its own database.

Sync:

```python
from vertebra.db.dbapi import connect

conn = connect("duckdb:///:memory:")
with conn:
    cursor = conn.cursor()
    cursor.execute("SELECT 42 AS answer")
    row = cursor.fetchone()
conn.close()
```

Async:

```python
import asyncio

from vertebra.db.dbapi import AsyncDBAPIConnection


async def main() -> None:
    conn = AsyncDBAPIConnection("duckdb:///:memory:")
    async with conn:
        cursor = conn.cursor()
        await cursor.execute("SELECT 42 AS answer")
        row = await cursor.fetchone()
    await conn.close()


asyncio.run(main())
```

### SQLAlchemy

Sync (`duckdb+vertebra://`, no `duckdb_engine` required):

```python
from sqlalchemy import create_engine, text

engine = create_engine("duckdb+vertebra:///:memory:")
with engine.connect() as conn:
    value = conn.execute(text("SELECT 42")).scalar_one()
engine.dispose()
```

Async (`duckdb+vertebra_async://`):

```python
import asyncio

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine


async def main() -> None:
    engine = create_async_engine("duckdb+vertebra_async:///:memory:")
    async with engine.connect() as conn:
        value = (await conn.execute(text("SELECT 42"))).scalar_one()
    await engine.dispose()


asyncio.run(main())
```

### SQLSpec

Sync:

```python
from vertebra.extensions.sqlspec import DuckDBSyncConfig

config = DuckDBSyncConfig(path=":memory:")
with config.provide_session() as session:
    rows = session.select("SELECT 42 AS answer")
config.close()
```

Async:

```python
import asyncio

from vertebra.extensions.sqlspec import DuckDBAsyncConfig


async def main() -> None:
    config = DuckDBAsyncConfig(path=":memory:")
    async with config.provide_session() as session:
        rows = await session.select("SELECT 42 AS answer")
    await config.close()


asyncio.run(main())
```

## Compatibility

- Python 3.12 to 3.15, including free-threaded 3.14t and 3.15t builds.
- Prebuilt wheels for Linux x86_64 and aarch64 (glibc 2.28+), macOS x86_64 and arm64, and Windows x64.
- Alpine Linux and Windows ARM64 have no prebuilt wheels. Installing there builds from source and needs a Rust toolchain and a C++ compiler.

## Links

- [Documentation](https://cofin.github.io/vertebra/)
- [Databases guide](https://cofin.github.io/vertebra/usage/databases/)
- [Source](https://github.com/cofin/vertebra/tree/main/crates/vertebra-duckdb)
- [Issues](https://github.com/cofin/vertebra/issues)
- [Changelog](https://cofin.github.io/vertebra/changelog/)
