# Storage & Database Drivers

Object storage and database clients from `vertebra.storage._native` and the per-engine driver extensions. Applications reach
these through [`vertebra.storage`](../storage/index.md) and [`vertebra.db`](../db/index.md).

## Object Storage

::: vertebra.storage._native.StorageBuffer
    options:
      heading_level: 4
      members: false
      show_signature: false

::: vertebra.storage._native.ObjectMeta
    options:
      heading_level: 4
      members: false
      show_signature: false

::: vertebra.storage._native.SyncObjectStore
    options:
      heading_level: 4
      members: false
      show_signature: false

::: vertebra.storage._native.AsyncObjectStore
    options:
      heading_level: 3
      separate_signature: false
      members:
        - put
        - get
        - head
        - delete
        - list
        - copy

## BigQuery & Spanner

::: vertebra.db.adapters.bigquery._native.SyncBigQueryClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra.db.adapters.bigquery._native.AsyncBigQueryClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra.db.adapters.spanner._native.SyncSpannerClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra.db.adapters.spanner._native.AsyncSpannerClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

## Databricks SQL

`vertebra.db.adapters.databricks._native` exposes synchronous and asynchronous Databricks SQL clients and cursors over Statement Execution REST v2.0 and HiveServer2 Thrift over HTTP with shared-memory Arrow output.

::: vertebra.db.adapters.databricks._native.SyncDatabricksClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra.db.adapters.databricks._native.AsyncDatabricksClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra.db.adapters.databricks._native.SyncDatabricksCursor
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra.db.adapters.databricks._native.AsyncDatabricksCursor
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

## IBM Db2 LUW

`vertebra.db.adapters.db2._native` exposes synchronous and asynchronous IBM Db2 LUW DRDA clients, connection pools, native cursors, progressive LOB readers, and shared-memory Arrow batch streams.

::: vertebra.db.adapters.db2._native.SyncDB2Client
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra.db.adapters.db2._native.AsyncDB2Client
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra.db.adapters.db2._native.SyncDB2Pool
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra.db.adapters.db2._native.AsyncDB2Pool
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra.db.adapters.db2._native.SyncDB2Cursor
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra.db.adapters.db2._native.AsyncDB2Cursor
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

## DuckDB

::: vertebra.db.adapters.duckdb._native.SyncDuckDBClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra.db.adapters.duckdb._native.AsyncDuckDBClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

## MongoDB

`vertebra.db.adapters.mongodb._native` exposes synchronous and asynchronous MongoDB document and command clients, typed and raw cursors, BSON codecs, and shared-memory Arrow export.

::: vertebra.db.adapters.mongodb._native.SyncMongoDBClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra.db.adapters.mongodb._native.AsyncMongoDBClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra.db.adapters.mongodb._native.SyncMongoDBCursor
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra.db.adapters.mongodb._native.AsyncMongoDBCursor
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

## SQL Database Drivers

Each SQL database extension exports `GIL_USED = False` and `FREE_THREADED` alongside its sync and async clients, connection pools, listeners, and replication types.

::: vertebra.db.adapters.postgres._native.AsyncPostgresClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra.db.adapters.postgres._native.AsyncPostgresReplication
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra.db.adapters.oracle._native.SyncOracleClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra.db.adapters.mysql._native.SyncMySQLClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra.db.adapters.mssql._native.SyncMSSQLClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra.db.adapters.sqlite._native.SyncSQLiteClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra.db.adapters.sqlite._native.AsyncSQLiteClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra.db.adapters.sybase._native.SyncSybaseClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra.db.adapters.sybase._native.AsyncSybaseClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra.db.adapters.sybase._native.SyncSybaseCursor
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra.db.adapters.sybase._native.AsyncSybaseCursor
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

## Redis & Valkey Drivers

`vertebra.db.adapters.redis._native` and `vertebra.db.adapters.valkey._native` expose sync and async clients, pub/sub listeners, and pipelines with RESP3 framing, client-side caching invalidations, Sentinel, and Cluster routing. `vertebra.db.adapters.valkey._native` adds Valkey 9.0 hash-field expiration and `CLIENT CAPA redirect`.

::: vertebra.db.adapters.redis._native.AsyncRedisClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra.db.adapters.redis._native.SyncRedisClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra.db.adapters.valkey._native.AsyncValkeyClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra.db.adapters.valkey._native.SyncValkeyClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false
