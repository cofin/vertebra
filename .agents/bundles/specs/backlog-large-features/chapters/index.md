# Backlog Large Features Chapters

Chapter catalog for [`backlog-large-features`](../spec.md). Organizes 23 open large-feature issues (`#396`–`#398`, `#400`–`#419`) into a 7-PR stacked sequence built on top of `backlog-fixes`. Enforces explicit file-boundary dependencies with zero cross-adapter shared helper modules or compatibility shims.

| Chapter | Title | Depends on | Planning | State |
| --- | --- | --- | --- | --- |
| `ch01-bundler-and-wasi` | Native Bundler Import Resolution and WASI 0.2 Linking | — | complete | completed |
| `ch02-shm-and-windows-ipc` | Windows SHM Transport and TTL-Aware SHM Cache Eviction | — | complete | completed |
| `ch03-broker-and-change-streams` | Postgres pgoutput v2, Change Streams, and Broker Capsules | `ch02-shm-and-windows-ipc` | complete | completed |
| `ch04-sqlalchemy-dialects` | SQLAlchemy Dialects for DuckDB, BigQuery, Spanner, Db2, Sybase, and Databricks | — | complete | completed |
| `ch05-django-backends` | Django Backends for DuckDB, BigQuery, Spanner, and SQL Server | — | complete | completed |
| `ch06-sqlspec-adapters` | SQLSpec Adapters for Db2, Sybase, Databricks, and DataFusion | `ch04-sqlalchemy-dialects` | complete | completed |
| `ch07-live-cloud-and-db-tests` | Live Google Cloud Embeddings and Cloud/Multi-Engine Database Runs | `ch01-bundler-and-wasi`, `ch02-shm-and-windows-ipc`, `ch03-broker-and-change-streams`, `ch04-sqlalchemy-dialects`, `ch05-django-backends`, `ch06-sqlspec-adapters` | complete | completed |

## Execution Order Summary

1. **Independent feature roots (`ch01`, `ch02`, `ch04`, `ch05`)**: Each chapter owns a separate module tree atop `backlog-fixes`. Bundler import resolution and WASI 0.2 linking (`ch01`), Windows SHM and TTL-aware cache eviction (`ch02`), SQLAlchemy dialects (`ch04`), and Django backends (`ch05`) can be planned and branched independently.
2. **Broker and CDC stack (`ch02` -> `ch03`)**: `ch03` follows `ch02` so `src/py/tests/unit/extensions/broker/test_shm_broker.py` and SHM broker transport contracts stay single-writer. It adds opt-in `pgoutput` v2 streaming (`#400`, keeping v1 default) and adapter-owned `change_stream.py` feeds (`#416`, no new Rust replication crates or cross-adapter helpers). It also implements per-lease pinned transactions across the 7 existing non-Postgres broker capsules (`#417`, no new capsules and no `DIALECT_TAG_*` edits in `vertebra-core`).
3. **SQLAlchemy dialects and SQLSpec adapters (`ch04` -> `ch06`)**: `ch06` follows `ch04` so `src/rs/vertebra-http/pyproject.toml` `[tool.maturin].exclude` updates for core data extensions under `#552` stay single-writer across stacked PRs.
4. **Live opt-in verification and OKF limitations (`ch07`)**: Runs last across all code chapters (`ch01`–`ch06`). Opt-in environment-gated suites cover live Google Cloud embeddings (`#396`) and CockroachDB container, cloud dialer, and named-instance database runs (`#415`) with `Refs` links, recording every unverified cloud or vendor path in `.agents/bundles/knowledge/` limitation chapters.
