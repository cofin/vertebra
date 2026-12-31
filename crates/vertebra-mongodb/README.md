# vertebra-mongodb

Standalone MongoDB and wire-compatible document database client for Python with GIL-free sync and async drivers, lossless typed BSON codecs, streaming Arrow IPC export, and resumable change streams without `pymongo` or any web server runtime.

## Installation

Install `vertebra-mongodb` directly for standalone services, data pipelines, and scripts:

```bash
uv add vertebra-mongodb
```

```bash
pip install vertebra-mongodb
```

Installing `vertebra-mongodb` pulls in only three packages: `vertebra-mongodb`, its pinned `vertebra-core` runtime, and `msgspec`. It installs no web framework, HTTP server, `click`, C client libraries, or `pymongo`.

`uv add "vertebra-core[mongodb]"` installs the same three packages.

### Add the server later

To add the Vertebra web server to the same project, run:

```bash
uv add vertebra-server
```

`uv add "vertebra-core[server]"` does the same.

The web framework, the `vtb` command, and the Litestar, FastAPI, Flask, Django, and Starlette integrations need `vertebra-server`. So does `MongoDBQueueBackend` from `vertebra.framework.queues`. `SyncMongoDBQueueStore` and `AsyncMongoDBQueueStore` work without it.

### Optional libraries

Install `pyarrow` directly alongside `vertebra-mongodb` when converting `ArrowCursor` results from `find_arrow()` or `aggregate_arrow()` into PyArrow tables, or `polars` for `ArrowCursor.to_polars()`.

MongoDB is not a SQL engine, so there is no SQLSpec adapter, SQLAlchemy dialect, or DB-API connection for it.

## Features

- **Full wire compatibility**: Supports MongoDB, MongoDB Atlas (`mongodb+srv://`), Amazon DocumentDB, Azure Cosmos DB for MongoDB, Percona Server for MongoDB, and Oracle REST Data Services MongoDB endpoints.
- **Exact lossless BSON and Arrow conversion**: Exposes frozen free-threaded BSON types (`ObjectId`, `Decimal128`, `Int64`, `Int32`, `BsonBinary`, `BsonTimestamp`, `BsonRegex`, `BsonJavaScript`, `BsonSymbol`, `MinKey`, `MaxKey`, `BsonUndefined`; import them from `vertebra.db.adapters.mongodb._native`), optional `preserve_int_types=True` decoding, raw BSON command/cursor execution, and streaming `find_arrow()` / `aggregate_arrow()` export that rejects lossy `Int64`-to-`Float64` or `Int32` coercions.
- **Full multi-error bulk-write and command reporting**: Preserves every indexed write error and write concern error from `BulkWrite` and `InsertMany` failures, maps `TransientTransactionError` to `SerializationFailure`, and redacts embedded URI passwords across error messages and `repr()` output.
- **Resumable change streams, pipelines, and queues**: Ships `$changeStream` CDC sources (`SyncMongoDBChangeStreamSource`, `AsyncMongoDBChangeStreamSource`) with checkpoint stores (the `MongoDBCheckpointStore` protocol and `MemoryMongoDBCheckpointStore`), sequential command/query pipelines (`pipeline()`), and durable queue stores (`SyncMongoDBQueueStore`, `AsyncMongoDBQueueStore`).
- **TLS and cloud authentication**: Uses `rustls` with `aws-lc-rs`, accepts custom CA certificates (`tls_ca_pem`, `tls_ca_file`) and client certificates (`tls_cert_key_file`), automatically applies the bundled AWS RDS CA and `retry_writes=False` defaults for Amazon DocumentDB hosts (`*.docdb.amazonaws.com`), and supports `SCRAM-SHA-256`, `SCRAM-SHA-1`, `MONGODB-X509`, `PLAIN`, and `MONGODB-OIDC` (`oidc_callback` / `token_provider`). `MONGODB-AWS` and `GSSAPI` are not compiled into the prebuilt wheels, and `tls_profile="strict"` is rejected.

## Quickstart

### Synchronous Native Driver

```python
from vertebra.db.adapters.mongodb import (
    MongoDBConfig,
    SyncMongoDBDriver,
    decode_bson,
    encode_bson,
)

config = MongoDBConfig(
    url="mongodb://localhost:27017",
    database="app",
    preserve_int_types=True,
)

with SyncMongoDBDriver(config) as db:
    db.run_command(
        {
            "insert": "events",
            "documents": [{"kind": "signup", "user_id": 1001}],
        }
    )
    with db.find("events", {"kind": "signup"}, limit=10) as cursor:
        docs = cursor.fetch_all()
    with db.find_arrow("events", {"kind": "signup"}) as arrow_cursor:
        rows = arrow_cursor.to_pylist()

raw = encode_bson({"event_id": 1001, "kind": "signup"})
decoded = decode_bson(raw, preserve_int_types=True)
```

### Asynchronous Native Driver and Change Streams

Change streams need a replica set or sharded cluster.

```python
import asyncio
from vertebra.db.adapters.mongodb import (
    AsyncMongoDBDriver,
    MongoDBChangeConfig,
    MongoDBConfig,
)


async def main() -> None:
    config = MongoDBConfig.from_url("mongodb://localhost:27017/app")

    async with AsyncMongoDBDriver(config) as db:
        async with await db.aggregate(
            "events",
            [
                {"$match": {"kind": "signup"}},
                {"$group": {"_id": "$kind", "total": {"$sum": 1}}},
            ],
        ) as cursor:
            summary = await cursor.fetch_all()

        async with db.open_change_stream(
            MongoDBChangeConfig(collection="events", full_document="updateLookup")
        ) as source:
            async for event in source.stream():
                print(event.operation, event.payload)
                break


asyncio.run(main())
```

### TLS and Amazon DocumentDB

```python
from vertebra.db.adapters.mongodb import MongoDBConfig, SyncMongoDBDriver

config = MongoDBConfig.from_url(
    "mongodb://app:secret@cluster.us-east-1.docdb.amazonaws.com:27017/app",
)

with SyncMongoDBDriver(config) as db:
    ok = db.ping()
```

For private CAs on self-hosted clusters, pass either `tls_ca_pem=...` or `tls_ca_file="/path/to/ca.pem"` to `MongoDBConfig`. Either option turns TLS on.

## Compatibility

- Python 3.12 to 3.15, including free-threaded 3.14t and 3.15t builds.
- Prebuilt wheels for Linux x86_64 and aarch64 (glibc 2.28+ or musl 1.2+), macOS x86_64 and arm64, and Windows x64 and ARM64.

## Links

- [Documentation](https://cofin.github.io/vertebra/)
- [Databases guide](https://cofin.github.io/vertebra/usage/databases/)
- [CDC and Arrow analytics guide](https://cofin.github.io/vertebra/usage/analytics-and-cdc/)
- [Source](https://github.com/cofin/vertebra/tree/main/crates/vertebra-mongodb)
- [Issues](https://github.com/cofin/vertebra/issues)
- [Changelog](https://cofin.github.io/vertebra/changelog/)
