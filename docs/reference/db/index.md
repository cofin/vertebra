# Database Drivers, Analytics & Cloud Dialers

`vertebra.db` provides database configs, sync and async drivers, capability protocols, DB-API 2.0 adapters, Apache Arrow cursors, DataFusion SQL federation, change data capture, tenant scoping, and direct Cloud SQL and AlloyDB dialers. SQLSpec adapters live under [SQLSpec Integration](../extensions/sqlspec.md). See the [Databases & Native Drivers Usage Guide](../../usage/databases.md) for patterns and examples.

| Page | Responsibility |
| --- | --- |
| **[Registry, Driver Contracts & DB-API](core.md)** | Resolve drivers from URL schemes, implement the uniform sync and async driver contract, batch queries with pipelining, read zero-copy Arrow cursors, and use the PEP 249 DB-API adapters. |
| **[Drivers, Dialers, CDC & Row-Level Security](drivers.md)** | Configure PostgreSQL, MySQL, SQLite, Oracle 26ai, SQL Server, DuckDB, BigQuery, Spanner, Redis, and Valkey, federate queries with DataFusion, dial AlloyDB and Cloud SQL with IAM auth, and scope rows by tenant. |
