# vertebra-oracle

Standalone Oracle 26ai Thin driver (TNS/TTC), connection pool, PEP 249 DB-API 2.0, SQLAlchemy, and SQLSpec client for Python, requiring zero Oracle Instant Client libraries and no web server.

## Installation

Install `vertebra-oracle` directly for standalone database access:

```bash
uv add vertebra-oracle
```

Or with pip:

```bash
pip install vertebra-oracle
```

Installing `vertebra-oracle` pulls only `vertebra-oracle`, its matching `vertebra-core`, and `msgspec` (3 packages total) with no web framework, HTTP server, `click`, or `libclntsh` / Oracle Instant Client C libraries.

`uv add "vertebra-core[oracle]"` installs the same three packages.

### Add the server later

To add the Vertebra web server to the same project, run:

```bash
uv add vertebra-server
```

`uv add "vertebra-core[server]"` does the same.

The web framework, the `vtb` command, and the Litestar, FastAPI, Flask, Django, and Starlette integrations need `vertebra-server`. So do `AlchemyPlugin`, `SQLSpecPlugin`, `BrokerPlugin`, `SQLAlchemyStore`, and `SQLSpecStore`.

### Optional libraries

For optional integrations, install the packages you use directly alongside `vertebra-oracle`:

- Third-party libraries: install `sqlalchemy`, `sqlspec`, `advanced-alchemy`, or `pyarrow` directly (for example, `uv add vertebra-oracle sqlalchemy pyarrow`)
- Async SQLAlchemy engines: `uv add "sqlalchemy[asyncio]"`

## Features

- Native Oracle Thin (TNS/TTC) wire protocol with zero Oracle Instant Client (`libclntsh`) dependency.
- Synchronous (`SyncOracleDriver`, `SyncOraclePool`) and asynchronous (`AsyncOracleDriver`, `AsyncOraclePool`) drivers with DRCP (`cclass`, `purity`, `connection_tag`), RAC/Data Guard `(ADDRESS_LIST=...)` topology (`OracleTopologyConfig`), and zero-RTT TTC session tracing (`client_identifier`, `module`, `action`, `ecid`).
- Autonomous Database Cloud Wallet mTLS (`.zip` bytes or directory via `wallet_zip` / `wallet_path`), Secure External Password Store (SEPS `cwallet.sso` / `ewallet.p12` with `externalauth=True`), and IAM/OAuth2 bearer token authentication (`auth_mode="token"`).
- Oracle 26ai `VECTOR` embeddings (`FLOAT32`, `FLOAT64`, `INT8`, `BINARY`), binary `OSON` JSON, `TxEventQ` and Advanced Queuing (AQ) notifications (`OracleNotifyConfig`), and zero-copy Arrow IPC streaming (`select_to_arrow`, `stream_arrow_batches`, `load_from_arrow`).
- PL/SQL and DML `RETURNING ... INTO` OUT binds (`cursor.var()`, `out_binds`, async-only `exec_returning`), delayed-commit pipelines, out-of-band cancellation, and `DBRPC v2` cross-worker shared-memory broker leasing.
- DRCP options go in `OracleConfig(drcp=OracleDRCPConfig(...))`. Import `OracleDRCPConfig` from `vertebra.db.adapters.oracle.config`.
- `stream_arrow_batches` loads all rows before it yields the first batch.
- TLS uses `tls_profile="compatible"`. The config rejects `tls_profile="strict"`.

## Quickstart

### Native Sync and Async Drivers

```python
from vertebra.db.adapters.oracle import OracleConfig, SyncOracleDriver

config = OracleConfig.from_url("oracle://app:secret@localhost:1521/FREEPDB1")

with SyncOracleDriver(config) as driver:
    row = driver.select_one("SELECT :id AS id FROM DUAL", {"id": 1})
    print(row)
```

```python
import asyncio

from vertebra.db.adapters.oracle import AsyncOracleDriver, OracleConfig


async def main() -> None:
    config = OracleConfig.from_url("oracle://app:secret@localhost:1521/FREEPDB1")
    async with AsyncOracleDriver(config) as driver:
        row = await driver.select_one("SELECT :id AS id FROM DUAL", {"id": 1})
        print(row)


asyncio.run(main())
```

### PEP 249 DB-API 2.0

By default, `conn.close()` keeps the shared driver pool open (`share_pool=True`). Pass `share_pool=False` to close the driver too.

```python
from vertebra.db.dbapi import connect

conn = connect("oracle://app:secret@localhost:1521/FREEPDB1")
try:
    with conn.cursor() as cur:
        cur.execute("SELECT :id AS id FROM DUAL", {"id": 1})
        row = cur.fetchone()
        print(row)
finally:
    conn.close()
```

```python
import asyncio

from vertebra.db.dbapi import AsyncDBAPIConnection


async def main() -> None:
    conn = AsyncDBAPIConnection("oracle://app:secret@localhost:1521/FREEPDB1")
    try:
        async with conn.cursor() as cur:
            await cur.execute("SELECT :id AS id FROM DUAL", {"id": 1})
            row = await cur.fetchone()
            print(row)
    finally:
        await conn.close()


asyncio.run(main())
```

### SQLAlchemy

Install `sqlalchemy` directly; the `oracle+vertebra://` and `oracle+vertebra_async://` dialects register automatically via entry points.

```python
from sqlalchemy import create_engine, text

engine = create_engine("oracle+vertebra://app:secret@localhost:1521/FREEPDB1")
with engine.connect() as conn:
    value = conn.execute(text("SELECT :id FROM DUAL"), {"id": 1}).scalar_one()
    print(value)
engine.dispose()
```

```python
import asyncio

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine


async def main() -> None:
    engine = create_async_engine(
        "oracle+vertebra_async://app:secret@localhost:1521/FREEPDB1"
    )
    async with engine.connect() as conn:
        result = await conn.execute(text("SELECT :id FROM DUAL"), {"id": 1})
        print(result.scalar_one())
    await engine.dispose()


asyncio.run(main())
```

### SQLSpec

Install `sqlspec` directly to use `OracleSyncConfig` and `OracleAsyncConfig`.

```python
from vertebra.extensions.sqlspec import OracleSyncConfig

config = OracleSyncConfig("oracle://app:secret@localhost:1521/FREEPDB1")
with config.provide_session() as session:
    row = session.select_one("SELECT :id AS id FROM DUAL", {"id": 1})
    print(row)
config.close()
```

```python
import asyncio

from vertebra.extensions.sqlspec import OracleAsyncConfig


async def main() -> None:
    config = OracleAsyncConfig("oracle://app:secret@localhost:1521/FREEPDB1")
    async with config.provide_session() as session:
        row = await session.select_one("SELECT :id AS id FROM DUAL", {"id": 1})
        print(row)
    await config.close()


asyncio.run(main())
```

## Compatibility

- Python 3.12 to 3.15, including free-threaded 3.14t and 3.15t builds.
- Oracle Database (including Oracle 26ai and Oracle Autonomous Database).
- Prebuilt wheels for Linux x86_64 and aarch64 (glibc 2.28+), macOS x86_64 and arm64, and Windows x64.
- Alpine Linux and Windows ARM64 have no prebuilt wheels. Installing there builds from source and needs a Rust toolchain.

## Links

- [Documentation](https://cofin.github.io/vertebra/)
- [Databases guide](https://cofin.github.io/vertebra/usage/databases/)
- [Source](https://github.com/cofin/vertebra/tree/main/crates/vertebra-oracle)
- [Issues](https://github.com/cofin/vertebra/issues)
- [Changelog](https://cofin.github.io/vertebra/changelog/)
