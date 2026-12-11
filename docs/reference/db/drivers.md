# Drivers, Dialers, CDC & Row-Level Security

Per-engine configs for relational, cloud, analytical, and key-value databases, DataFusion federation, direct AlloyDB and Cloud SQL dialers, change feeds, and tenant predicates.

## Relational, Cloud & Analytical Drivers

::: vertebra.db.adapters.postgres.PostgreSQLConfig
    options:
      heading_level: 4
      members: false

::: vertebra.db.adapters.mysql.MySQLConfig
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.db.adapters.sqlite.SQLiteConfig
    options:
      heading_level: 4
      members: false

::: vertebra.db.adapters.oracle.OracleConfig
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.db.adapters.mssql.MSSQLConfig
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.db.adapters.duckdb.DuckDBConfig
    options:
      heading_level: 4
      members: false

::: vertebra.db.adapters.bigquery.BigQueryConfig
    options:
      heading_level: 4
      members: false

::: vertebra.db.adapters.spanner.SpannerConfig
    options:
      heading_level: 4
      members: false

## Key-Value Stores & DataFusion

::: vertebra.db.adapters.redis.RedisConfig
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.db.adapters.valkey.ValkeyConfig
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.db.adapters.datafusion.DataFusionConfig
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.db.adapters.datafusion.DataFusionEngine
    options:
      heading_level: 3
      members:
        - register_table
        - register_arrow_table
        - register_parquet_from_store
        - execute_arrow
        - execute_sql

## Cloud Dialers, CDC & Row-Level Security

::: vertebra.db.dialer.alloydb.AlloyDBConfig
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.db.dialer.cloudsql.CloudSQLConfig
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.db.cdc.ChangeFeed
    options:
      heading_level: 3
      members:
        - publish_event
        - replay_since
        - flush_to_parquet

::: vertebra.db.rls.TenantPredicate
    options:
      heading_level: 4
      members: false
      summary: false

`TenantScopeConfig.setting_name` is adapter-neutral. `TenantPredicate` renders ANSI placeholders with an optional `CAST`, while the PostgreSQL and Oracle adapters own session SQL. SQLSpec accepts the declared PostgreSQL and Oracle setters and rejects other engines. BigQuery and Spanner constructors reject a non-`None` `tenant_predicate` before initialization. Oracle VPD scopes support trusted context package procedures alongside `DBMS_SESSION.SET_IDENTIFIER` and reset or evict connections on pool release.

See [Database Capabilities](../database-capabilities.md) for notification, change-stream, tenant-scope, and tool-provider APIs.
