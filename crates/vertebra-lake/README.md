# vertebra-lake

Pure-Rust lakehouse engine extension (`vertebra.db.lake._native`) for Vertebra supporting Apache Iceberg and DuckLake tables over `vertebra-storage` and Apache Arrow.

## Features

- Streaming Parquet reads and writes over `vertebra-storage` (S3, GCS, Azure, OCI, local, memory) with column projection, row-group and file-level min/max pruning, write-time column statistics, and Iceberg Murmur3 transforms.
- Apache Iceberg v1/v2 REST Catalog (OAuth2, Bearer, SigV4, vended credentials) and object-store catalog with Avro manifest lists and manifests, position-delete filtering, time travel, and atomic append commits.
- DuckLake SQL catalog over Vertebra SQL drivers or stdlib `sqlite3` bridge with data inlining, transactional `flush_inlined_data()`, ACID SQL snapshot commits, and zero-data-copy Iceberg <-> DuckLake metadata projection.
- Free-threaded Python 3.12–3.15t support (`gil_used = false`), Arrow PyCapsule streams (`__arrow_c_stream__`), and `VTBARROW` shared-memory cursors.

## Installation

```bash
uv add "vertebra-core[lake]"
```
