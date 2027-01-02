# Lakehouse (Apache Iceberg & DuckLake)

Vertebra ships a pure-Rust lakehouse engine (`vertebra-lake`) under `vertebra.db.lake` supporting Apache Iceberg and DuckLake tables over `vertebra-storage` (S3, GCS, Azure, OCI, local filesystem, and in-memory stores) with zero JVM or C client dependencies.

## Installation

Install the optional `lake` companion wheel alongside `vertebra-core`:

```bash
uv add "vertebra-core[lake]"
```

The default `vertebra-lake` wheel contains no bundled SQL drivers or C++ `libduckdb`. Local DuckLake SQLite catalogs automatically route through `vertebra-sqlite` when installed or fall back to Python's standard-library `sqlite3` bridge; remote PostgreSQL, DuckDB, MySQL, or Oracle DuckLake catalogs accept any active Vertebra SQL driver directly.

## Apache Iceberg Catalogs

Use `IcebergCatalogConfig` in either object-store (`mode="storage"`) or REST (`mode="rest"`) mode for Polaris, Unity Catalog UniForm, BigLake Iceberg, and Tabular:

```python
import pyarrow as pa
from vertebra.db.lake import IcebergCatalogConfig, SyncLakeCatalog

catalog = SyncLakeCatalog(
    IcebergCatalogConfig(
        mode="storage",
        warehouse="s3://analytics-bucket/warehouse",
        storage_options={"region": "us-east-1"},
    )
)

catalog.create_namespace("events")
table = catalog.create_table(
    "events.clicks",
    [("id", "int64", False), ("region", "string", False), ("amount", "int64", True)],
)

batch = pa.table({"id": [1, 2, 3], "region": ["us-east", "us-east", "eu-west"], "amount": [10, 20, 30]})
s1 = table.append(batch)
```

For REST catalogs with OAuth2 client credentials, Bearer tokens, or AWS SigV4:

```python
rest_catalog = SyncLakeCatalog(
    IcebergCatalogConfig(
        mode="rest",
        uri="https://polaris.example.com/api/catalog",
        warehouse="prod_wh",
        oauth2_client_id="service-principal",
        oauth2_client_secret="...",
        oauth2_scope="PRINCIPAL_ROLE:ALL",
    )
)
```

## Streaming Arrow, Polars & SHM Scans with Time Travel

Every scan supports column projection, conservative min/max + null-count pruning, row limits, and snapshot time travel (`snapshot_id` or `as_of_timestamp_ms`). Output handles export the Arrow C Stream Interface (`__arrow_c_stream__`) and `VTBARROW` shared-memory cursors:

```python
scan = table.scan(
    columns=["id", "amount"],
    filter={"op": "ge", "column": "amount", "value": 20},
    snapshot_id=s1.snapshot_id,
)

arrow_table = scan.to_arrow_table()
```

To stream into `ArrowCursor` over `VTBARROW` shared memory or into Polars:

```python
cursor = table.scan(columns=["id", "amount"]).to_arrow_cursor()
df = table.scan(columns=["id", "amount"]).to_polars()
```

Use `AsyncLakeCatalog` and `AsyncLakeTable` in `asyncio` handlers so all object-store I/O runs off the event loop with the GIL detached.

## DuckLake SQL Catalogs & Data Inlining

DuckLake stores ACID table and snapshot metadata in standard SQL tables (`ducklake_metadata`, `ducklake_snapshot`, `ducklake_table`, `ducklake_data_file`, `ducklake_delete_file`, `ducklake_file_column_stats`, `ducklake_inlined_data_tables`) while storing Parquet data and delete files on `vertebra-storage`.

Set `data_inlining_row_limit` to write small batches directly into SQL inlined tables without creating tiny Parquet files, then call `flush_inlined_data()` to compact them transactionally into Parquet:

```python
import pyarrow as pa
from vertebra.db.lake import DuckLakeCatalogConfig, SyncLakeCatalog

dl_catalog = SyncLakeCatalog(
    DuckLakeCatalogConfig(
        data_path="file:///tmp/lakehouse-shared",
        metadata_url="sqlite:////tmp/ducklake-catalog.sqlite",
        data_inlining_row_limit=100,
    )
)

events = dl_catalog.create_table(
    "main.metrics",
    [("id", "int64", False), ("label", "string", True)],
)

events.append(pa.table({"id": [1, 2], "label": ["a", "b"]}))
flushed_snapshot = events.flush_inlined_data()
```

To store DuckLake metadata in PostgreSQL, DuckDB, MySQL, or Oracle, pass an existing Vertebra SQL driver via `DuckLakeCatalogConfig(driver=my_driver, data_path=...)`.

## Zero-Copy Iceberg <-> DuckLake Snapshot Projection

Project snapshots between Apache Iceberg and DuckLake without copying a single Parquet data or delete file (`bytes_copied == 0`) by pointing both catalogs at the same storage root:

```python
from vertebra.db.lake import (
    DuckLakeCatalogConfig,
    IcebergCatalogConfig,
    SyncLakeCatalog,
    project_ducklake_to_iceberg,
    project_iceberg_to_ducklake,
)

shared_root = "file:///tmp/lakehouse-shared"
ib_catalog = SyncLakeCatalog(IcebergCatalogConfig(mode="storage", warehouse=shared_root))
dl_catalog = SyncLakeCatalog(
    DuckLakeCatalogConfig(
        data_path=shared_root,
        metadata_url="sqlite:////tmp/ducklake-catalog.sqlite",
    )
)

to_dl = project_iceberg_to_ducklake(ib_catalog.load_table("events.clicks"), dl_catalog, "main.clicks_view")
assert to_dl.bytes_copied == 0

to_ib = project_ducklake_to_iceberg(
    dl_catalog.load_table("main.clicks_view"),
    ib_catalog,
    "events.clicks_roundtrip",
    flush_inlined=False,
)
assert to_ib.bytes_copied == 0
```

When projecting from DuckLake to Iceberg while un-flushed inlined SQL rows exist, `project_ducklake_to_iceberg` fails closed with `NotSupportedError` unless you pass `flush_inlined=True`.
