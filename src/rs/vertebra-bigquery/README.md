# vertebra-bigquery

Standalone native Rust Google BigQuery client for Python with GIL-free sync and async execution, Arrow Storage Read/Write streams, PEP 249 DB-API 2.0, SQLAlchemy 2.1, and SQLSpec support without the `google-cloud-bigquery` SDK or any web server runtime.

## Installation

Install `vertebra-bigquery` directly for standalone scripts, data pipelines, and services:

```bash
uv add vertebra-bigquery
```

```bash
pip install vertebra-bigquery
```

Installing `vertebra-bigquery` pulls in only three packages: `vertebra-bigquery`, its pinned `vertebra-core` runtime, and `msgspec`. It installs no web framework, HTTP server, CLI dependencies (`click`, `rich`, `pyyaml`, `anyio`), or Google Python SDKs.

When pairing BigQuery with the Vertebra HTTP/gRPC server runtime, install:

```bash
uv add "vertebra-server[bigquery]"
```

For optional integrations, install third-party libraries directly alongside `vertebra-bigquery`: `pyarrow` for Arrow table conversion, `sqlalchemy` and `alembic` for SQLAlchemy 2.1 and migrations, `sqlspec` for SQLSpec sessions, or `advanced-alchemy` for repository layers.

## Features

- **Jobs API v2 and Storage Read/Write v1 in Rust**: Executes GoogleSQL queries over REST v2 (`jobs.query`, `jobs.insert` dry runs, multi-statement session transactions), streams parallel `ReadRows` batches (`LZ4_FRAME` / `ZSTD` Arrow IPC) into shared-memory `ArrowCursor` handles, and bulk-appends Arrow C Data Interface or IPC payloads through Storage Write API streams (`_default`, `COMMITTED`, `PENDING`, `BUFFERED`).
- **Native GCP authentication**: Resolves Application Default Credentials (ADC), GCE/GKE metadata tokens, service account JSON (`credentials_path` or `service_account_key`), keyless service account impersonation (`impersonate_service_account`), static access tokens, `gcloud` CLI fallback (`use_gcloud_cli=True`), and shared `SyncGcpTokenCache` / `AsyncGcpTokenCache` instances.
- **Strict typed decoding**: Validates `TIMESTAMP` bounds and rejects malformed scalar cells (booleans, integers, floats, base64 bytes, and out-of-range timestamps) instead of coercing silently.
- **FinOps controls and Object Tables**: Supports `dry_run()` byte and USD cost estimates (`BigQueryDryRunResult`), `maximum_bytes_billed` caps, `INTERACTIVE` and `BATCH` job priority, sanitized job labels, GCS `EXPORT DATA`, and Object Tables (`ObjectTableConfig`, `ObjectRef`).
- **Self-contained SQLAlchemy 2.1 and Alembic**: Registers `bigquery+vertebra://` and `bigquery+vertebra_async://` (plus `+vtb` / `+vtb_async` aliases) and `BigQueryAlembicImpl` automatically with no `sqlalchemy-bigquery` dependency.
- **PEP 249 DB-API 2.0 and SQLSpec**: Ships standalone sync/async DB-API connections (`vertebra.db.dbapi`) and SQLSpec configs (`BigQuerySyncConfig`, `BigQueryAsyncConfig`).

## Quickstart

### Synchronous Native Driver

```python
from vertebra.db.adapters.bigquery import BigQueryConfig, SyncBigQueryDriver

config = BigQueryConfig(
    project_id="my-gcp-project",
    dataset_id="analytics",
    location="US",
    maximum_bytes_billed=100_000_000,
)

with SyncBigQueryDriver(config) as db:
    estimate = db.dry_run("SELECT COUNT(*) AS total FROM events")
    rows = db.select(
        "SELECT user_id, total FROM events WHERE region = @region",
        {"region": "us-east"},
    )
    arrow_cursor = db.select_to_arrow(
        "my-gcp-project.analytics.events",
        selected_fields=["user_id", "total"],
    )
```

### Asynchronous Native Driver

```python
import asyncio
import pyarrow as pa
from vertebra.db.adapters.bigquery import AsyncBigQueryDriver, BigQueryConfig


async def main() -> None:
    config = BigQueryConfig.from_dsn("bigquery://my-gcp-project/analytics?location=US")
    batch = pa.table({"user_id": [1, 2], "total": [42, 99]})

    async with AsyncBigQueryDriver(config) as db:
        rows = await db.select("SELECT user_id, total FROM events LIMIT 10")
        appended = await db.load_from_arrow(
            "my-gcp-project.analytics.events",
            batch,
            mode="_default",
        )


asyncio.run(main())
```

### PEP 249 DB-API 2.0

```python
from vertebra.db import dbapi

conn = dbapi.connect("bigquery://my-gcp-project/analytics?location=US", autocommit=True)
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

engine = create_engine("bigquery+vertebra://my-gcp-project/analytics?location=US")
with engine.connect() as conn:
    rows = conn.execute(text("SELECT 1 AS ok")).fetchall()
engine.dispose()
```

For asynchronous engines, pass `bigquery+vertebra_async://my-gcp-project/analytics?location=US` to `sqlalchemy.ext.asyncio.create_async_engine`.

### SQLSpec

```python
from sqlspec import SQLSpec
from vertebra.extensions.sqlspec import BigQueryAsyncConfig, BigQuerySyncConfig

spec = SQLSpec()
bq_config = spec.add_config(
    BigQuerySyncConfig(
        project_id="my-gcp-project",
        dataset_id="analytics",
        location="US",
    )
)
```

Use `BigQueryAsyncConfig` with the same parameters for asynchronous SQLSpec sessions.

## Compatibility

- Python 3.12 to 3.15, including free-threaded 3.14t and 3.15t builds.
- Prebuilt wheels for Linux (`x86_64`, `aarch64`; glibc 2.28+), macOS (`x86_64`, `arm64`), and Windows (`x64`).

## Links

- [Documentation](https://cofin.github.io/vertebra/)
- [Databases guide](https://cofin.github.io/vertebra/usage/databases/#spanner-and-bigquery)
- [SQLSpec and SQLAlchemy guide](https://cofin.github.io/vertebra/usage/extensions/)
- [Source](https://github.com/cofin/vertebra/tree/main/src/rs/vertebra-bigquery)
- [Issues](https://github.com/cofin/vertebra/issues)
- [Changelog](https://cofin.github.io/vertebra/changelog/)
