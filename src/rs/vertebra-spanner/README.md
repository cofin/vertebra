# vertebra-spanner

Standalone native Rust Google Cloud Spanner client for Python supporting both GoogleSQL and PostgreSQL-dialect (Spangres) databases with GIL-free sync and async execution, Data Boost Arrow reads, PEP 249 DB-API 2.0, SQLAlchemy 2.1, and SQLSpec without `google-cloud-spanner` or any web server runtime.

## Installation

Install `vertebra-spanner` directly for standalone services, workers, and analytical scripts:

```bash
uv add vertebra-spanner
```

```bash
pip install vertebra-spanner
```

Installing `vertebra-spanner` pulls in only three packages: `vertebra-spanner`, its pinned `vertebra-core` runtime, and `msgspec`. It installs no web framework, HTTP server, CLI dependencies (`click`, `rich`, `pyyaml`, `anyio`), or Google Python SDKs.

When pairing Cloud Spanner with the Vertebra HTTP/gRPC server runtime, install:

```bash
uv add "vertebra-server[spanner]"
```

For optional integrations, install third-party libraries directly alongside `vertebra-spanner`: `pyarrow` for Arrow table conversion, `sqlalchemy` and `alembic` for SQLAlchemy 2.1 and DDL-batched migrations, `sqlspec` for SQLSpec sessions, or `advanced-alchemy` for repository layers.

## Features

- **GoogleSQL and Spangres over native Rust gRPC**: Built on the official `google-cloud-spanner` Rust client with multiplexed sessions, pooled HTTP/2 channels, leader-aware routing (`route_to_leader_enabled`), fine-grained access control (`database_role`), and both `spanner://` (GoogleSQL) and `spangres://` (PostgreSQL dialect) URL schemes.
- **Snapshots and read-write transactions**: Supports lock-free `ReadOnly` snapshots (`snapshot()` with `StalenessBound.strong()`, `exact_staleness()`, `max_staleness()`, and `read_timestamp()`), interactive `ReadWrite` transactions (`transaction()`, `begin()`/`commit()`/`rollback()`), and `run_in_transaction()` with automatic wound-wait retry on `SpannerAbortedError`.
- **Mutations, BatchWrite, and DML**: Provides typed `Mutation` builders (`insert`, `update`, `insert_or_update`, `replace`, `delete`), atomic `apply_mutations()`, streaming `batch_write()` over `MutationGroup`, `execute_batch_dml()`, Partitioned DML (`execute_partitioned_dml()`), and schema DDL via `update_ddl()`.
- **Partitioned queries and Data Boost Arrow**: Streams parallel `PartitionQuery` results with Data Boost (`data_boost_enabled=True`) into shared-memory `ArrowCursor` handles via `select_to_arrow()`, and bulk-loads Arrow inputs into mutations with `load_from_arrow()`.
- **Spanner Emulator support**: Targets local emulators by setting `endpoint="http://localhost:9010"` (or `f"http://{os.environ['SPANNER_EMULATOR_HOST']}"`), automatically routing REST DDL calls to port `9020` and disabling ambient ADC credentials.
- **Strict explicit parameter type tags**: Validates typed parameter descriptors (`{"type": "INT64", "value": 42}`, `{"type": "ARRAY", "array_type": "INT64", "value": [1, 2]}`, and Spangres `PG_JSONB` / `PG_NUMERIC` annotations) and converts `Decimal`, `bytes`, `date`, and `datetime` values natively.
- **Change streams and durable queues**: Includes `SyncSpannerChangeStreamSource` / `AsyncSpannerChangeStreamSource` and `SyncSpannerQueueStore` / `AsyncSpannerQueueStore`.
- **Self-contained SQLAlchemy 2.1, Alembic, DB-API 2.0, and SQLSpec**: Registers `spanner+vertebra://`, `spanner+vertebra_async://`, `spangres+vertebra://`, and `spangres+vertebra_async://` (plus `+vtb` / `+vtb_async` aliases) and DDL-batching `SpannerAlembicImpl` / `SpangresAlembicImpl` with no `sqlalchemy-spanner` dependency, alongside `vertebra.db.dbapi` and SQLSpec configs (`SpannerSyncConfig`, `SpannerAsyncConfig`, `SpangresSyncConfig`, `SpangresAsyncConfig`).

## Quickstart

### Synchronous Native Driver

```python
import os
from vertebra.db.adapters.spanner import (
    Mutation,
    SpannerConfig,
    StalenessBound,
    SyncSpannerDriver,
)

emulator_host = os.environ.get("SPANNER_EMULATOR_HOST")
config = SpannerConfig(
    project_id="my-gcp-project",
    instance_id="app-instance",
    database_id="orders-db",
    endpoint=f"http://{emulator_host}" if emulator_host else "https://spanner.googleapis.com",
)

with SyncSpannerDriver(config) as db:
    db.apply_mutations(
        [
            Mutation.insert_or_update(
                "Orders",
                ["OrderId", "Region", "TotalCents"],
                [(101, "us-east", 2500)],
            )
        ]
    )

    with db.snapshot(StalenessBound.strong()) as snap:
        orders = snap.select(
            "SELECT OrderId, TotalCents FROM Orders WHERE Region = @region",
            {"region": "us-east"},
        )

    def credit_order(tx):
        return tx.execute(
            "UPDATE Orders SET TotalCents = TotalCents + @delta WHERE OrderId = @id",
            {"delta": 500, "id": {"type": "INT64", "value": 101}},
        )

    updated = db.run_in_transaction(credit_order)
```

### Asynchronous Native Driver (Spangres and Data Boost Arrow)

```python
import asyncio
from vertebra.db.adapters.spanner import AsyncSpannerDriver, SpannerConfig


async def main() -> None:
    config = SpannerConfig.from_dsn(
        "spangres://projects/my-gcp-project/instances/app-instance/databases/pg-orders"
    )
    async with AsyncSpannerDriver(config) as db:
        rows = await db.select(
            "SELECT order_id, total_cents FROM orders WHERE region = $1",
            ("us-east",),
        )
        arrow_cursor = await db.select_to_arrow(
            "SELECT order_id, total_cents FROM orders",
            data_boost_enabled=True,
            max_partitions=4,
        )


asyncio.run(main())
```

### PEP 249 DB-API 2.0

```python
from vertebra.db import dbapi

conn = dbapi.connect(
    "spanner://projects/my-gcp-project/instances/app-instance/databases/orders-db",
    autocommit=True,
)
try:
    cur = conn.cursor()
    cur.execute("SELECT 1 AS ok")
    row = cur.fetchone()
    cur.close()
finally:
    conn.close()
```

### SQLAlchemy 2.1

```python
from sqlalchemy import create_engine, text

googlesql_engine = create_engine(
    "spanner+vertebra://projects/my-gcp-project/instances/app-instance/databases/orders-db"
)
spangres_engine = create_engine(
    "spangres+vertebra://projects/my-gcp-project/instances/app-instance/databases/pg-orders"
)

with googlesql_engine.connect() as conn:
    rows = conn.execute(text("SELECT 1 AS ok")).fetchall()

googlesql_engine.dispose()
spangres_engine.dispose()
```

For asynchronous engines, pass `spanner+vertebra_async://...` or `spangres+vertebra_async://...` to `sqlalchemy.ext.asyncio.create_async_engine`.

### SQLSpec

```python
from sqlspec import SQLSpec
from vertebra.extensions.sqlspec import (
    SpangresAsyncConfig,
    SpangresSyncConfig,
    SpannerAsyncConfig,
    SpannerSyncConfig,
)

spec = SQLSpec()
googlesql_config = spec.add_config(
    SpannerSyncConfig(
        project_id="my-gcp-project",
        instance_id="app-instance",
        database_id="orders-db",
    )
)
spangres_config = spec.add_config(
    SpangresSyncConfig(
        project_id="my-gcp-project",
        instance_id="app-instance",
        database_id="pg-orders",
    )
)
```

Use `SpannerAsyncConfig` and `SpangresAsyncConfig` for asynchronous SQLSpec sessions.

## Compatibility

- Python 3.12 to 3.15, including free-threaded 3.14t and 3.15t builds.
- Prebuilt wheels for Linux (`x86_64`, `aarch64`; glibc 2.28+), macOS (`x86_64`, `arm64`), and Windows (`x64`).

## Links

- [Documentation](https://cofin.github.io/vertebra/)
- [Databases guide](https://cofin.github.io/vertebra/usage/databases/#spanner-and-bigquery)
- [SQLSpec and SQLAlchemy guide](https://cofin.github.io/vertebra/usage/extensions/)
- [Source](https://github.com/cofin/vertebra/tree/main/src/rs/vertebra-spanner)
- [Issues](https://github.com/cofin/vertebra/issues)
- [Changelog](https://cofin.github.io/vertebra/changelog/)
