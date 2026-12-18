# Backlog Fixes Chapters

Chapter catalog for [`backlog-fixes`](../spec.md). Organizes 112 open backlog issues (`#436`–`#549` excluding `#524`, `#530`, `#531`, plus `#552`) into a 12-PR stacked sequence with explicit file-boundary dependencies.

| Chapter | Title | Depends on | Planning | State |
| --- | --- | --- | --- | --- |
| `ch01-cli-and-logging` | CLI and logging | — | planned | completed |
| `ch02-agent-protocols` | Agent protocols (ACP, MCP, A2A, providers, A2UI, workflows) | — | planned | completed |
| `ch03-build-codegen-grpc-apex` | Build, codegen, gRPC, APEX | — | planned | completed |
| `ch04-postgres-and-oracle` | Postgres and Oracle | — | planned | completed |
| `ch05-duckdb-sqlite-bigquery-spanner-databricks` | DuckDB, SQLite, BigQuery, Spanner, Databricks | — | planned | completed |
| `ch06-mssql-db2-sybase-mongodb-datafusion` | SQL Server, Db2, Sybase, MongoDB, DataFusion | `ch05-duckdb-sqlite-bigquery-spanner-databricks` | planned | completed |
| `ch07-redis-valkey-cloud-tls-driver-api` | Redis and Valkey, cloud credentials, TLS, driver API | `ch04-postgres-and-oracle`, `ch05-duckdb-sqlite-bigquery-spanner-databricks`, `ch06-mssql-db2-sybase-mongodb-datafusion` | planned | completed |
| `ch08-queues-broker-shm-cache-pubsub` | Queues, broker, shared-memory cache and pub/sub | `ch05-duckdb-sqlite-bigquery-spanner-databricks`, `ch06-mssql-db2-sybase-mongodb-datafusion`, `ch07-redis-valkey-cloud-tls-driver-api` | planned | completed |
| `ch09-sqlspec-sqlalchemy-host-extensions` | SQLSpec, SQLAlchemy, host extensions | `ch01-cli-and-logging`, `ch04-postgres-and-oracle`, `ch05-duckdb-sqlite-bigquery-spanner-databricks`, `ch08-queues-broker-shm-cache-pubsub` | planned | completed |
| `ch10-framework-server-security-storage` | Framework, server, security, storage | `ch07-redis-valkey-cloud-tls-driver-api`, `ch08-queues-broker-shm-cache-pubsub` | planned | planned |
| `ch11-typescript-client` | TypeScript client | — | planned | completed |
| `ch12-packaging-and-docs` | Packaging and docs | `ch01-cli-and-logging`, `ch02-agent-protocols`, `ch03-build-codegen-grpc-apex`, `ch04-postgres-and-oracle`, `ch05-duckdb-sqlite-bigquery-spanner-databricks`, `ch06-mssql-db2-sybase-mongodb-datafusion`, `ch07-redis-valkey-cloud-tls-driver-api`, `ch08-queues-broker-shm-cache-pubsub`, `ch09-sqlspec-sqlalchemy-host-extensions`, `ch10-framework-server-security-storage`, `ch11-typescript-client` | planned | planned |

## Execution Order Summary

1. **Independent roots (`ch01`, `ch02`, `ch03`, `ch04`, `ch05`, `ch11`)**: CLI/logging, agent protocols, build/codegen/gRPC/APEX, Postgres/Oracle, DuckDB/SQLite/BigQuery/Spanner/Databricks, and the TypeScript client have separate file ownership and can be planned and branched independently.
2. **Engine & driver stack (`ch06` -> `ch07` -> `ch08`)**: `ch06` follows `ch05` because `#542` touches Databricks alongside Db2 and Sybase; `ch07` follows `ch04`, `ch05`, and `ch06` because `#486`, `#538`, and `#539` touch `TlsProfile`, error transience, and driver defaults across Postgres, BigQuery, Spanner, and MongoDB (marking `#486` and `#538` as `Refs` rather than `Closes` because pinned upstream BigQuery/Spanner gRPC crates lack custom `rustls::ClientConfig` hooks); `ch08` follows `ch05`–`ch07` for DuckDB/MSSQL/MongoDB queue backends and Db2/Sybase broker capsules.
3. **Extensions & runtime (`ch09`, `ch10`)**: `ch09` follows `ch01` (`ch01:t08` -> `ch09:t09` on `docs/reference/cli.md`), `ch04` (`#458`, `#462`), `ch05` (`#470`), and `ch08` (`#501` broker proxy parity) to keep `extensions/sqlspec/` and `docs/reference/cli.md` single-writer; `ch10` follows `ch07` (`#486` `storage/` TLS) and `ch08` (shared cache/broker stores).
4. **Packaging & shared docs (`ch12`)**: Runs last across all code chapters so `#552` (`vertebra-core` vs `vertebra-server` data extension split, entry points, and `test_import_boundaries.py`) and `#529` (all deferred limitation chapters, `AGENTS.md`, `CHANGELOG.md`; `docs/reference/cli.md` is already handled by `ch01:t08` -> `ch09:t09`) land against final code.
