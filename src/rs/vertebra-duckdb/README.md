# vertebra-duckdb

Standalone native Rust DuckDB 2.0 driver for Python with GIL-free sync and async execution, zero-copy Arrow IPC and Parquet streaming, PEP 249 DB-API 2.0, built-in SQLAlchemy dialects, and SQLSpec adapters — with no external `duckdb` package, `duckdb_engine`, or web server required.

## Installation

```bash
uv add vertebra-duckdb
```

Or with pip:

```bash
pip install vertebra-duckdb
```

`vertebra-duckdb` works completely standalone and pulls only its matching `vertebra-core` and `msgspec` packages (3 packages total — no web framework, no HTTP server, no `click`/`rich`/`anyio`/`pyyaml`, and no separate `duckdb` or `duckdb_engine` packages).

If you also use the Vertebra HTTP server, install the paired extra:

```bash
uv add "vertebra-server[duckdb]"
```

Install optional third-party integrations directly as needed (`uv add sqlalchemy`, `uv add sqlspec`, `uv add pyarrow`, or `uv add advanced-alchemy`).

## Features

- Bundled embedded DuckDB 2.0 analytical engine compiled into the wheel with single-writer / multi-reader pooling and query `pipeline()` support.
- GIL-free synchronous (`SyncDuckDBDriver`) and asynchronous (`AsyncDuckDBDriver`) drivers safe on free-threaded Python 3.14t/3.15t.
- Process-local named in-memory databases (`:memory:<name>`) shared across connections in the same process without creating temporary files.
- Full nested type decoding including nested `TIMESTAMPTZ` values inside structs and lists, plus `DuckDBSecretConfig` with rotating credentials for S3, GCS, Azure, and `httpfs`.
- Zero-copy Arrow IPC and Parquet streaming (`select_to_arrow`, `stream_arrow_batches`, `load_from_arrow` via DuckDB's `Appender`), plus DBRPC v2 shared-memory broker support with journal-replay savepoints (`savepoint`, `rollback_to_savepoint`, `release_savepoint`).
- Built-in PEP 249 DB-API 2.0 (`vertebra.db.dbapi`), self-contained SQLAlchemy 2.1 sync/async dialects (`duckdb+vertebra://`, `duckdb+vertebra_async://`, and `+vtb`/`+vtb_async` aliases) without `duckdb_engine`, and SQLSpec configs (`DuckDBSyncConfig`, `DuckDBAsyncConfig`).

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

Sync (`duckdb+vertebra://` or `duckdb+vtb://`, no `duckdb_engine` required):

```python
from sqlalchemy import create_engine, text

engine = create_engine("duckdb+vertebra:///:memory:")
with engine.connect() as conn:
    value = conn.execute(text("SELECT 42")).scalar_one()
engine.dispose()
```

Async (`duckdb+vertebra_async://` or `duckdb+vtb_async://`):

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
```

Async:

```python
import asyncio

from vertebra.extensions.sqlspec import DuckDBAsyncConfig


async def main() -> None:
    config = DuckDBAsyncConfig(path=":memory:")
    async with config.provide_session() as session:
        rows = await session.select("SELECT 42 AS answer")


asyncio.run(main())
```

## Compatibility

- Python 3.12 to 3.15, including free-threaded 3.14t and 3.15t builds.
- Prebuilt wheels for Linux (x86_64, aarch64; glibc 2.28+), macOS (x86_64, arm64), and Windows (x64).

## Links

- [Documentation](https://cofin.github.io/vertebra/)
- [Databases guide](https://cofin.github.io/vertebra/usage/databases/)
- [Source](https://github.com/cofin/vertebra/tree/main/src/rs/vertebra-duckdb)
- [Issues](https://github.com/cofin/vertebra/issues)
- [Changelog](https://cofin.github.io/vertebra/changelog/)
