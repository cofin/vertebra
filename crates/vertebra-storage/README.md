# vertebra-storage

Standalone multi-cloud object storage client for Python. Supports Amazon S3, Google Cloud Storage, Azure Blob Storage, Cloudflare R2, Oracle Cloud Infrastructure (OCI), HTTP/WebDAV, local filesystems, and in-memory stores through one synchronous and asynchronous API.

`vertebra-storage` pulls only `vertebra-core` and `msgspec`, with no web server or web framework required.

## Installation

```bash
uv add vertebra-storage
```

Or with pip:

```bash
pip install vertebra-storage
```

`uv add "vertebra-core[storage]"` installs the same three packages.

### Add the server later

To add the Vertebra web server to the same project, run:

```bash
uv add vertebra-server
```

`uv add "vertebra-core[server]"` does the same.

The web framework, the `vtb` command, and the Litestar, FastAPI, Flask, Django, and Starlette integrations need `vertebra-server`. So does `StoragePlugin` from `vertebra.framework.storage`.

### Optional libraries

For Arrow IPC and Parquet streaming methods (`write_parquet`, `iter_parquet_batches`, `write_arrow`, `iter_arrow_batches`), install `pyarrow` directly alongside `vertebra-storage`:

```bash
uv add vertebra-storage pyarrow
```

Or with pip:

```bash
pip install vertebra-storage pyarrow
```

With `advanced-alchemy` or `sqlspec` installed, `vertebra.extensions.alchemy.storage` and `vertebra.extensions.sqlspec.storage` connect stores to those libraries.

## Features

- One typed client (`vertebra.storage`) across Amazon S3, GCS, Azure Blob / ADLS Gen2, Cloudflare R2, OCI Object Storage, HTTP/WebDAV, local files, and isolated in-memory stores.
- `SyncObjectStore` releases the GIL during all native I/O; `AsyncObjectStore` executes on Tokio and awaits directly on `asyncio`. Call `to_async()` or `to_sync()` to share the underlying native engine between handles.
- Streaming uploads (`put_stream`, `put_multipart`, `open_writer`) and zero-copy chunked reads (`get_stream`, `get_view`, `get_range`, `open_reader`), plus concurrent batch transfers (`upload_many`, `download_many`, `staged_download`, `delete_many`).
- Conditional writes (`if_not_exists`, `if_match`, `if_none_match`), rename and copy, and end-to-end SHA-256, CRC32C, and MD5 integrity receipts. Rename is atomic on local, in-memory, and OCI stores. Other backends copy the object and then delete the source; pass `atomic_only=True` to raise an error instead.
- Native presigned URL generation for S3/R2 SigV4, GCS V4 (local RSA key or keyless IAM `signBlob`), Azure SAS, OCI PAR, and HMAC-SHA256. Keyless GCS signing calls the IAM API; the other methods sign locally.
- Offline verification of the same URL types with `verify_presigned_url`. GCS needs a local key, such as `verify_key_pem`, and OCI checks that a URL matches the configured PAR.
- Optional `pyarrow` streaming bridges for Parquet, Arrow IPC, and CSV over native range reads and multipart uploads. The stores have Parquet and Arrow IPC methods. For CSV, call `write_batches_sync` or `iter_batches_sync` from `vertebra.storage.arrow` with `file_format="csv"` (or the `_async` versions).

## Backends

| Backend | Config class (`vertebra.storage`) | URI scheme |
| --- | --- | --- |
| Amazon S3 / S3-compatible | `S3Config(bucket="assets", region="us-east-1")` | `s3://assets` |
| Google Cloud Storage | `GCSConfig(bucket="assets")` | `gs://assets` |
| Azure Blob / ADLS Gen2 | `AzureConfig(account="acct", container="assets")` | `az://assets` |
| Cloudflare R2 | `R2Config(bucket="assets", account_id="...")` | `r2://assets` |
| Oracle Cloud Infrastructure | `OCIConfig(bucket="assets", namespace="tenancy")` | `oci://assets@tenancy` |
| HTTP / WebDAV | `HTTPConfig(url="https://objects.example.com")` | `https://objects.example.com` |
| Local filesystem | `LocalConfig(root="./objects")` | `file:///abs/path` |
| In-memory | `MemoryConfig(namespace="uploads")` | `memory://uploads` |

Each in-memory store is separate, even when two stores use the same `namespace`.

## Synchronous Usage

```python
from vertebra.storage import MemoryConfig, SyncObjectStore

with SyncObjectStore(MemoryConfig(namespace="uploads")) as store:
    receipt = store.put(
        "reports/summary.json",
        b'{"status": "draft"}',
        content_type="application/json",
        if_not_exists=True,
    )
    store.put(
        "reports/summary.json",
        b'{"status": "final"}',
        content_type="application/json",
        if_match=receipt.etag,
    )
    store.put_stream("reports/day.txt", [b"hello ", b"world"], if_not_exists=True)
    store.rename("reports/day.txt", "reports/latest.txt", overwrite=False)
    payload = store.get("reports/latest.txt")
```

## Asynchronous Usage and Presigned URLs

Cloud configurations with credentials derive signing parameters automatically; you can also attach a `SigningConfig` explicitly to sign and verify presigned URLs offline.

```python
import asyncio
from contextlib import aclosing
from vertebra.storage import AsyncObjectStore, MemoryConfig, SigningConfig


async def main() -> None:
    signing = SigningConfig(
        provider="s3",
        bucket="assets",
        region="us-east-1",
        access_key_id="AKIAEXAMPLE",
        secret_access_key="secret-example-key",
    )
    async with AsyncObjectStore(MemoryConfig(namespace="streams"), signing=signing) as store:
        await store.put_stream("exports/events.ndjson", [b'{"id":1}\n', b'{"id":2}\n'])
        chunks: list[bytes] = []
        async with aclosing(store.get_stream("exports/events.ndjson", chunk_size=10)) as stream:
            async for chunk in stream:
                chunks.append(bytes(chunk))
        download_url = await store.presign_get("exports/events.ndjson", expires_in_secs=900)
        upload_url = await store.presign_put("exports/next.ndjson", expires_in_secs=300)
        is_valid = store.verify_presigned_url(download_url, method="GET")
        assert is_valid and upload_url.startswith("https://")
        assert b"".join(chunks) == b'{"id":1}\n{"id":2}\n'


asyncio.run(main())
```

## Compatibility

- Python 3.12 to 3.15, including free-threaded builds (`3.14t`, `3.15t`).
- Prebuilt wheels for Linux x86_64 and aarch64 (glibc 2.28+ or musl 1.2+), macOS x86_64 and arm64, and Windows x64 and ARM64.

## Links

- [Documentation](https://cofin.github.io/vertebra/)
- [Object storage guide](https://cofin.github.io/vertebra/usage/storage/)
- [Authentication and signing](https://cofin.github.io/vertebra/usage/storage-auth-and-signing/)
- [Parquet and Arrow storage](https://cofin.github.io/vertebra/usage/storage-parquet-and-orm/)
- [Source](https://github.com/cofin/vertebra/tree/main/crates/vertebra-storage)
- [Issues](https://github.com/cofin/vertebra/issues)
- [Changelog](https://cofin.github.io/vertebra/changelog/)
