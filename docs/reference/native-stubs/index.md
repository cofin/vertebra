# PyO3 Native Extension Stubs

Low-level Rust classes and functions declared in PEP 561 `.pyi` stub files across Vertebra's compiled extension modules. Each extension is built with `gil_used = false` for free-threaded Python. Most applications use these through the higher-level [`vertebra`](../vertebra/index.md), [`vertebra.server`](../server/index.md), [`vertebra.db`](../db/index.md), and [`vertebra.storage`](../storage/index.md) APIs.

| Page | Contents |
| --- | --- |
| **[Core Runtime & Protocol Views](core.md)** | `vertebra._vertebra` request and response views, protocol scopes, and the shared-memory cache. |
| **[Outbound HTTP & Provider Streams](http.md)** | `vertebra._vertebra` pooled HTTP clients, SigV4 signing, model provider streams, and the HTTP client exceptions. |
| **[Bundler & QuickJS SSR](bundler.md)** | `vertebra._bundler` asset bundling, the QuickJS SSR pool, and declaration generation. |
| **[Storage & Database Drivers](data.md)** | `vertebra._storage`, BigQuery, Spanner, Databricks, Db2, DuckDB, MongoDB, SQL, Redis, and Valkey clients. |

| Native Module | Backing Crate | Scope |
| --- | --- | --- |
| **`vertebra._vertebra`** | `vertebra-py`, `vertebra-core`, `vertebra-http`, `vertebra-db` | Request and response views, protocol scopes, shared-memory cache, outbound HTTP, and core IPC bridge. |
| **`vertebra._bundler`** | `vertebra-bundler` | Oxc and Rolldown asset bundling, QuickJS SSR pool, and `.d.ts` declaration generation. |
| **`vertebra._storage`** | `vertebra-storage` | Sync and async object storage backed by Rust `object_store` and Tokio. |
| **`vertebra._bigquery`** | `vertebra-bigquery` | BigQuery REST v2 queries and Storage Read/Write gRPC streams. |
| **`vertebra._databricks`** | `vertebra-databricks` | Databricks SQL Statement Execution REST v2.0 and HiveServer2 Thrift over HTTP client with Arrow SHM output. |
| **`vertebra._db2`** | `vertebra-db2` | Pure-Rust IBM Db2 LUW DRDA client, connection pools, native cursors, progressive LOB streams, and shared-memory Arrow export. |
| **`vertebra._duckdb`** | `vertebra-duckdb` | Bundled DuckDB 2.0 client with shared-memory Arrow output. |
| **`vertebra._mongodb`** | `vertebra-mongodb` | Pure-Rust MongoDB document and command client with typed BSON, raw batch cursors, and shared-memory Arrow export. |
| **`vertebra._mssql`** | `vertebra-mssql` | SQL Server TDS 7.4 client with bulk load and Arrow output. |
| **`vertebra._mysql`** | `vertebra-mysql` | MySQL binary protocol client with Arrow output. |
| **`vertebra._oracle`** | `vertebra-oracle` | Oracle 26ai Thin client, connection pools, and notification listeners. |
| **`vertebra._postgres`** | `vertebra-postgres` | PostgreSQL Protocol 3.0 client, pools, `COPY`, `pgoutput` replication, and Arrow output. |
| **`vertebra._spanner`** | `vertebra-spanner` | Cloud Spanner data and admin client. |
| **`vertebra._sqlite`** | `vertebra-sqlite` | Bundled SQLite 3.45+ client with WAL pooling and Arrow output. |
| **`vertebra._sybase`** | `vertebra-sybase` | Pure-Rust Sybase TDS 5.0 client with ENCRYPT4 login, dynamic SQL, and Arrow output. |
| **`vertebra._redis`** | `vertebra-redis` | RESP3 Redis client with client-side caching, Sentinel, and Cluster support. |
| **`vertebra._valkey`** | `vertebra-valkey` | RESP3 Valkey client with hash-field expiration, client-side caching, Sentinel, and Cluster support. |
