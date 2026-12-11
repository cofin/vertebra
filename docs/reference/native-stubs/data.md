# Storage & Database Drivers

Object storage and database clients from `vertebra._storage` and the per-engine driver extensions. Applications reach
these through [`vertebra.storage`](../storage/index.md) and [`vertebra.db`](../db/index.md).

## Object Storage

::: vertebra._storage.StorageBuffer
    options:
      heading_level: 4
      members: false
      show_signature: false

::: vertebra._storage.ObjectMeta
    options:
      heading_level: 4
      members: false
      show_signature: false

::: vertebra._storage.SyncObjectStore
    options:
      heading_level: 4
      members: false
      show_signature: false

::: vertebra._storage.AsyncObjectStore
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

::: vertebra._bigquery.SyncBigQueryClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra._bigquery.AsyncBigQueryClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra._spanner.SyncSpannerClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra._spanner.AsyncSpannerClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

## Databricks SQL

`vertebra._databricks` exposes synchronous and asynchronous Databricks SQL clients and cursors over Statement Execution REST v2.0 and HiveServer2 Thrift over HTTP with shared-memory Arrow output.

::: vertebra._databricks.SyncDatabricksClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra._databricks.AsyncDatabricksClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra._databricks.SyncDatabricksCursor
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra._databricks.AsyncDatabricksCursor
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

## IBM Db2 LUW

`vertebra._db2` exposes synchronous and asynchronous IBM Db2 LUW DRDA clients, connection pools, native cursors, progressive LOB readers, and shared-memory Arrow batch streams.

::: vertebra._db2.SyncDB2Client
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra._db2.AsyncDB2Client
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra._db2.SyncDB2Pool
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra._db2.AsyncDB2Pool
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra._db2.SyncDB2Cursor
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra._db2.AsyncDB2Cursor
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

## DuckDB

::: vertebra._duckdb.SyncDuckDBClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra._duckdb.AsyncDuckDBClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

## MongoDB

`vertebra._mongodb` exposes synchronous and asynchronous MongoDB document and command clients, typed and raw cursors, BSON codecs, and shared-memory Arrow export.

::: vertebra._mongodb.SyncMongoDBClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra._mongodb.AsyncMongoDBClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra._mongodb.SyncMongoDBCursor
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra._mongodb.AsyncMongoDBCursor
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

## SQL Database Drivers

Each SQL database extension exports `GIL_USED = False` and `FREE_THREADED` alongside its sync and async clients, connection pools, listeners, and replication types.

::: vertebra._postgres.AsyncPostgresClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra._postgres.AsyncPostgresReplication
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra._oracle.SyncOracleClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra._mysql.SyncMySQLClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra._mssql.SyncMSSQLClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra._sqlite.SyncSQLiteClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra._sqlite.AsyncSQLiteClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra._sybase.SyncSybaseClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra._sybase.AsyncSybaseClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra._sybase.SyncSybaseCursor
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra._sybase.AsyncSybaseCursor
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

## Redis & Valkey Drivers

`vertebra._redis` and `vertebra._valkey` expose sync and async clients, pub/sub listeners, and pipelines with RESP3 framing, client-side caching invalidations, Sentinel, and Cluster routing. `vertebra._valkey` adds Valkey 9.0 hash-field expiration and `CLIENT CAPA redirect`.

::: vertebra._redis.AsyncRedisClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra._redis.SyncRedisClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra._valkey.AsyncValkeyClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false

::: vertebra._valkey.SyncValkeyClient
    options:
      heading_level: 4
      members: false
      summary: false
      show_signature: false
