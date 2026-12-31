# vertebra-db2

Standalone IBM Db2 LUW (DRDA) driver, connection pool, PEP 249 DB-API 2.0, SQLAlchemy, and SQLSpec client for Python, requiring zero IBM CLI/ODBC (`libdb2` / `clidriver`) libraries and no web server.

## Installation

Install `vertebra-db2` directly for standalone database access:

```bash
uv add vertebra-db2
```

Or with pip:

```bash
pip install vertebra-db2
```

Installing `vertebra-db2` pulls only `vertebra-db2`, its matching `vertebra-core`, and `msgspec` (3 packages total) with no web framework, HTTP server, `click`, or IBM `clidriver` / `libdb2` C libraries.

`uv add "vertebra-core[db2]"` installs the same three packages.

### Add the server later

To add the Vertebra web server to the same project, run:

```bash
uv add vertebra-server
```

`uv add "vertebra-core[server]"` does the same.

The web framework, the `vtb` command, and the Litestar, FastAPI, Flask, Django, and Starlette integrations need `vertebra-server`. So do `AlchemyPlugin`, `SQLSpecPlugin`, `BrokerPlugin`, `SQLAlchemyStore`, and `SQLSpecStore`.

### Optional libraries

For optional integrations, install the packages you use directly alongside `vertebra-db2`:

- Third-party libraries: install `sqlalchemy`, `sqlspec`, `advanced-alchemy`, or `pyarrow` directly (for example, `uv add vertebra-db2 sqlalchemy pyarrow`)
- Async SQLAlchemy engines: `uv add "sqlalchemy[asyncio]"`

## Features

- Native DRDA wire protocol for IBM Db2 LUW 11.5 and 12.1 with zero IBM CLI/ODBC (`clidriver` / `libdb2`) native library dependency.
- Synchronous (`SyncDB2Driver`, `SyncDB2Pool`) and asynchronous (`AsyncDB2Driver`, `AsyncDB2Pool`) drivers, bounded connection pools, transactional pipelines, and out-of-band `INTRDBRQS` query cancellation.
- Exact Arrow `Decimal128(p, s)` preservation in zero-copy streaming `VTBARROW` shared-memory Arrow IPC export (`select_to_arrow`, `stream_arrow_batches`) and progressive LOB streaming (`stream_lob`). Results with fewer than `threshold_rows` rows (256 by default) and less than 64 KiB of data stay in process memory.
- TLS transport (`db2s://`, `tls_enabled=True`, `security="ssl"` / `"kerberos+ssl"`, `tls_profile="compatible"`) with mandatory server certificate verification and custom CA bundles via `ca_pem` / `ssl_ca`, DRDA password mechanisms (`USRIDPWD`, `USRENCPWD`, `EUSRIDPWD`), fail-closed Kerberos/GSSAPI token authentication (`krb_token` / `token_provider`), and `DBRPC v2` cross-worker shared-memory broker leasing.
- `load_from_arrow` loads Arrow data with batched `INSERT` statements.
- `DB2Config` takes `ca_pem`. `ssl_ca` is a DB-API option.

## Quickstart

The samples cast each select-list parameter so that Db2 knows its type.

### Native Sync and Async Drivers

```python
from vertebra.db.adapters.db2 import DB2Config, SyncDB2Driver

config = DB2Config.from_url("db2://db2inst1:secret@localhost:50000/testdb")

with SyncDB2Driver(config) as driver:
    row = driver.select_one("SELECT CAST(? AS INT) AS id FROM SYSIBM.SYSDUMMY1", (1,))
    print(row)
```

```python
import asyncio

from vertebra.db.adapters.db2 import AsyncDB2Driver, DB2Config


async def main() -> None:
    config = DB2Config.from_url("db2://db2inst1:secret@localhost:50000/testdb")
    async with AsyncDB2Driver(config) as driver:
        row = await driver.select_one(
            "SELECT CAST(? AS INT) AS id FROM SYSIBM.SYSDUMMY1",
            (1,),
        )
        print(row)


asyncio.run(main())
```

### PEP 249 DB-API 2.0

By default, `conn.close()` keeps the shared driver pool open (`share_pool=True`). Pass `share_pool=False` to close the driver too.

```python
from vertebra.db.dbapi import connect

conn = connect("db2://db2inst1:secret@localhost:50000/testdb")
try:
    with conn.cursor() as cur:
        cur.execute("SELECT CAST(? AS INT) AS id FROM SYSIBM.SYSDUMMY1", (1,))
        row = cur.fetchone()
        print(row)
finally:
    conn.close()
```

```python
import asyncio

from vertebra.db.dbapi import AsyncDBAPIConnection


async def main() -> None:
    conn = AsyncDBAPIConnection("db2://db2inst1:secret@localhost:50000/testdb")
    try:
        async with conn.cursor() as cur:
            await cur.execute("SELECT CAST(? AS INT) AS id FROM SYSIBM.SYSDUMMY1", (1,))
            row = await cur.fetchone()
            print(row)
    finally:
        await conn.close()


asyncio.run(main())
```

### SQLAlchemy

Install `sqlalchemy` directly; the `db2+vertebra://` and `db2+vertebra_async://` dialects register automatically via entry points. For TLS, use `db2+vertebra://user:password@host:50001/database?tls=true`. There is no `db2s` dialect.

```python
from sqlalchemy import create_engine, text

engine = create_engine("db2+vertebra://db2inst1:secret@localhost:50000/testdb")
with engine.connect() as conn:
    value = conn.execute(
        text("SELECT CAST(:id AS INT) FROM SYSIBM.SYSDUMMY1"),
        {"id": 1},
    ).scalar_one()
    print(value)
engine.dispose()
```

```python
import asyncio

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine


async def main() -> None:
    engine = create_async_engine(
        "db2+vertebra_async://db2inst1:secret@localhost:50000/testdb"
    )
    async with engine.connect() as conn:
        result = await conn.execute(
            text("SELECT CAST(:id AS INT) FROM SYSIBM.SYSDUMMY1"),
            {"id": 1},
        )
        print(result.scalar_one())
    await engine.dispose()


asyncio.run(main())
```

### SQLSpec

Install `sqlspec` directly to use `DB2SyncConfig` and `DB2AsyncConfig`.

```python
from vertebra.extensions.sqlspec import DB2SyncConfig

config = DB2SyncConfig("db2://db2inst1:secret@localhost:50000/testdb")
with config.provide_session() as session:
    row = session.select_one("SELECT CAST(? AS INT) AS id FROM SYSIBM.SYSDUMMY1", (1,))
    print(row)
config.close()
```

```python
import asyncio

from vertebra.extensions.sqlspec import DB2AsyncConfig


async def main() -> None:
    config = DB2AsyncConfig("db2://db2inst1:secret@localhost:50000/testdb")
    async with config.provide_session() as session:
        row = await session.select_one(
            "SELECT CAST(? AS INT) AS id FROM SYSIBM.SYSDUMMY1",
            (1,),
        )
        print(row)
    await config.close()


asyncio.run(main())
```

## Compatibility

- Python 3.12 to 3.15, including free-threaded 3.14t and 3.15t builds.
- IBM Db2 LUW `11.5` and `12.1`.
- Prebuilt wheels for Linux x86_64 and aarch64 (glibc 2.28+), macOS x86_64 and arm64, and Windows x64.
- Alpine Linux and Windows ARM64 have no prebuilt wheels. Installing there builds from source and needs a Rust toolchain.

## Links

- [Documentation](https://cofin.github.io/vertebra/)
- [Databases guide](https://cofin.github.io/vertebra/usage/databases/)
- [Source](https://github.com/cofin/vertebra/tree/main/crates/vertebra-db2)
- [Issues](https://github.com/cofin/vertebra/issues)
- [Changelog](https://cofin.github.io/vertebra/changelog/)
