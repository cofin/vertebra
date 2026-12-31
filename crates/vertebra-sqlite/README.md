# vertebra-sqlite

Standalone SQLite driver for Python with bundled SQLite 3.45+, GIL-free sync and async execution, Arrow IPC streaming, PEP 249 DB-API 2.0, SQLAlchemy dialects, and SQLSpec adapters, with no system `libsqlite3` or web server required.

## Installation

Install `vertebra-sqlite` directly for standalone database access:

```bash
uv add vertebra-sqlite
```

Or with pip:

```bash
pip install vertebra-sqlite
```

Installing `vertebra-sqlite` pulls only `vertebra-sqlite`, its matching `vertebra-core`, and `msgspec` (3 packages total) with no web framework, HTTP server, `click`, or system SQLite shared library.

`uv add "vertebra-core[sqlite]"` installs the same three packages.

### Add the server later

To add the Vertebra web server to the same project, run:

```bash
uv add vertebra-server
```

`uv add "vertebra-core[server]"` does the same.

The web framework, the `vtb` command, and the Litestar, FastAPI, Flask, Django, and Starlette integrations need `vertebra-server`. So do `AlchemyPlugin`, `SQLSpecPlugin`, `BrokerPlugin`, `SQLAlchemyStore`, and `SQLSpecStore`.

### Optional libraries

For optional integrations, install the packages you use directly alongside `vertebra-sqlite`:

- Third-party libraries: install `sqlalchemy`, `sqlspec`, `advanced-alchemy`, or `pyarrow` directly (for example, `uv add vertebra-sqlite sqlalchemy pyarrow`)
- Async SQLAlchemy engines: `uv add "sqlalchemy[asyncio]"`

## Features

- Bundled SQLite 3.45+ compiled directly into the wheel with WAL mode, FTS5 full-text search, JSON1, binary `JSONB`, and configurable `mmap_size`.
- GIL-free synchronous (`SyncSQLiteDriver`) and asynchronous (`AsyncSQLiteDriver`) drivers with a dedicated writer and configurable concurrent WAL reader pool (`wal_mode=True`, `max_readers`).
- Positional (`?`) and named (`:name`) parameter binding, batched `driver.pipeline()` execution, and online `backup_to` / `restore_from`.
- Zero-copy Arrow IPC streaming (`select_to_arrow`, `load_from_arrow`) and DBRPC v2 shared-memory broker with cross-process Arrow page streaming.
- Built-in PEP 249 DB-API 2.0 (`vertebra.db.dbapi`), SQLAlchemy 2.1 sync/async dialects (`sqlite+vertebra://` and `sqlite+vertebra_async://`), and SQLSpec configs (`SQLiteSyncConfig`, `SQLiteAsyncConfig`).
- A plain `:memory:` database uses one connection, with no WAL mode or reader pool.
- `max_readers` defaults to `8` in `SQLiteConfig` and `0` in the SQLAlchemy dialects. To change it there, add `?max_readers=4` to the URL.
- Queue stores `SyncSQLiteQueueStore` and `AsyncSQLiteQueueStore`, imported from `vertebra.db.adapters.sqlite.queue`.

## Quickstart

### Native Sync Driver

```python
from vertebra.db.adapters.sqlite import SQLiteConfig, SyncSQLiteDriver

config = SQLiteConfig(path=":memory:")
with SyncSQLiteDriver(config) as db:
    db.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
    db.execute("INSERT INTO items (id, name) VALUES (:id, :name)", {"id": 1, "name": "bolt"})
    rows = db.select("SELECT id, name FROM items WHERE id = :id", {"id": 1})
```

### Native Async Driver

```python
import asyncio

from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SQLiteConfig


async def main() -> None:
    config = SQLiteConfig(path="app.db", wal_mode=True, max_readers=4)
    async with AsyncSQLiteDriver(config) as db:
        await db.execute("CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, name TEXT)")
        await db.execute("INSERT OR REPLACE INTO items (id, name) VALUES (?, ?)", (1, "bolt"))
        rows = await db.select("SELECT id, name FROM items WHERE id = ?", (1,))


asyncio.run(main())
```

### PEP 249 DB-API 2.0

By default, `conn.close()` keeps the shared driver pool open (`share_pool=True`). Pass `share_pool=False` to close the driver too. Each `:memory:` connection has its own database.

Sync:

```python
from vertebra.db.dbapi import connect

conn = connect("sqlite:///:memory:")
with conn:
    cursor = conn.cursor()
    cursor.execute("SELECT :a + :b", {"a": 20, "b": 22})
    row = cursor.fetchone()
conn.close()
```

Async:

```python
import asyncio

from vertebra.db.dbapi import AsyncDBAPIConnection


async def main() -> None:
    conn = AsyncDBAPIConnection("sqlite:///:memory:")
    async with conn:
        cursor = conn.cursor()
        await cursor.execute("SELECT ? + ?", (20, 22))
        row = await cursor.fetchone()
    await conn.close()


asyncio.run(main())
```

### SQLAlchemy

Sync (`sqlite+vertebra://`):

```python
from sqlalchemy import create_engine, text

engine = create_engine("sqlite+vertebra:///:memory:")
with engine.connect() as conn:
    value = conn.execute(text("SELECT 1")).scalar_one()
engine.dispose()
```

Async (`sqlite+vertebra_async://`):

```python
import asyncio

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine


async def main() -> None:
    engine = create_async_engine("sqlite+vertebra_async:///:memory:")
    async with engine.connect() as conn:
        value = (await conn.execute(text("SELECT 1"))).scalar_one()
    await engine.dispose()


asyncio.run(main())
```

### SQLSpec

Sync:

```python
from vertebra.extensions.sqlspec import SQLiteSyncConfig

config = SQLiteSyncConfig(path=":memory:")
with config.provide_session() as session:
    rows = session.select("SELECT 1 AS ok")
config.close()
```

Async:

```python
import asyncio

from vertebra.extensions.sqlspec import SQLiteAsyncConfig


async def main() -> None:
    config = SQLiteAsyncConfig(path=":memory:")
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
- [Source](https://github.com/cofin/vertebra/tree/main/crates/vertebra-sqlite)
- [Issues](https://github.com/cofin/vertebra/issues)
- [Changelog](https://cofin.github.io/vertebra/changelog/)
