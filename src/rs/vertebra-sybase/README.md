# vertebra-sybase

Standalone pure-Rust SAP ASE / Sybase (TDS 5.0) driver, PEP 249 DB-API 2.0, SQLAlchemy, and SQLSpec client for Python, requiring zero Open Client, FreeTDS, or ODBC libraries and no web server.

## Installation

Install `vertebra-sybase` directly for standalone database access:

```bash
uv add vertebra-sybase
pip install vertebra-sybase
```

Installing `vertebra-sybase` pulls only `vertebra-sybase`, its matching `vertebra-core`, and `msgspec` (3 packages total) with no web framework, HTTP server, `click`, `rich`, `anyio`, `pyyaml`, or Open Client / FreeTDS / ODBC C libraries.

For optional integrations, install the packages you use directly alongside `vertebra-sybase`:

- Vertebra web server and CLI: `uv add "vertebra-server[sybase]"` or `pip install "vertebra-server[sybase]"`
- Third-party libraries: install `sqlalchemy`, `sqlspec`, `advanced-alchemy`, or `pyarrow` directly (for example, `uv add vertebra-sybase sqlalchemy pyarrow`)

## Features

- Pure-Rust TDS 5.0 wire protocol for SAP ASE / Sybase with zero Open Client, FreeTDS, or ODBC native library dependency.
- Synchronous (`SyncSybaseDriver`) and asynchronous (`AsyncSybaseDriver`) drivers with `?`, `:name`, and `@name` placeholder rewriting for `TDS_DYNAMIC` execution while preserving `@@` system globals, `use_database` catalog switching, and transactional pipelines.
- Lossless exact decimal scaling (`Decimal128(p, s)`, including `MONEY` and `SMALLMONEY`) in zero-row schema-preserving `VTBARROW` shared-memory Arrow IPC export (`select_to_arrow`, `stream_arrow_batches`, `load_from_arrow`).
- Direct TLS (`sybases://`, `tls_mode`, `tls_profile="compatible"` or `"strict"`), custom CA bundles via `ca_pem` / `ssl_ca`, mTLS client certificates (`client_cert_pem`, `client_key_pem`), `ENCRYPT4` RSA-OAEP-SHA1 password encryption, out-of-band `ATTENTION` cancellation, and `DBRPC v2` cross-worker shared-memory broker leasing.

## Quickstart

### Native Sync and Async Drivers

```python
from vertebra.db.adapters.sybase import SybaseConfig, SyncSybaseDriver

config = SybaseConfig.from_url("sybase://sa:secret@localhost:5000/master")

with SyncSybaseDriver(config) as driver:
    row = driver.select_one("SELECT ? AS id", (1,))
    print(row)
```

```python
import asyncio

from vertebra.db.adapters.sybase import AsyncSybaseDriver, SybaseConfig


async def main() -> None:
    config = SybaseConfig.from_url("sybase://sa:secret@localhost:5000/master")
    async with AsyncSybaseDriver(config) as driver:
        row = await driver.select_one("SELECT ? AS id", (1,))
        print(row)


asyncio.run(main())
```

### PEP 249 DB-API 2.0

```python
from vertebra.db.dbapi import connect

conn = connect("sybase://sa:secret@localhost:5000/master")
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
    conn = AsyncDBAPIConnection("sybase://sa:secret@localhost:5000/master")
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

Install `sqlalchemy` directly; the `sybase+vertebra://` and `sybase+vertebra_async://` dialects (along with short aliases `sybase+vtb://` and `sybase+vtb_async://`) register automatically via entry points.

```python
from sqlalchemy import create_engine, text

engine = create_engine("sybase+vertebra://sa:secret@localhost:5000/master")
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
        "sybase+vertebra_async://sa:secret@localhost:5000/master"
    )
    async with engine.connect() as conn:
        result = await conn.execute(text("SELECT :id"), {"id": 1})
        print(result.scalar_one())
    await engine.dispose()


asyncio.run(main())
```

### SQLSpec

Install `sqlspec` directly to use `SybaseSyncConfig` and `SybaseAsyncConfig`.

```python
from vertebra.extensions.sqlspec import SybaseSyncConfig

config = SybaseSyncConfig("sybase://sa:secret@localhost:5000/master")
with config.provide_session() as session:
    row = session.select_one("SELECT ? AS id", (1,))
    print(row)
```

```python
import asyncio

from vertebra.extensions.sqlspec import SybaseAsyncConfig


async def main() -> None:
    config = SybaseAsyncConfig("sybase://sa:secret@localhost:5000/master")
    async with config.provide_session() as session:
        row = await session.select_one("SELECT ? AS id", (1,))
        print(row)


asyncio.run(main())
```

## Compatibility

- Python 3.12 to 3.15, including free-threaded CPython (`3.14t` and `3.15t`, `GIL_USED = False`).
- SAP Adaptive Server Enterprise (ASE) / Sybase over TDS 5.0.
- Prebuilt wheels for Linux (`x86_64`, `aarch64`; glibc 2.28+), macOS (`x86_64`, `arm64`), and Windows (`x64`).

## Links

- [Documentation](https://cofin.github.io/vertebra/)
- [Databases guide](https://cofin.github.io/vertebra/usage/databases/)
- [Source](https://github.com/cofin/vertebra/tree/main/src/rs/vertebra-sybase)
- [Issues](https://github.com/cofin/vertebra/issues)
- [Changelog](https://cofin.github.io/vertebra/changelog/)
