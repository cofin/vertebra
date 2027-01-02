---
type: Guide
title: Vertebra Technology Stack
description: Language versions, Rust workspace crates, Python package configuration, TypeScript package exports, and build and verification toolchains.
status: stable
tags:
  - tech-stack
  - python
  - rust
  - typescript
  - maturin
generated:
  by: flow/0.30.1
  at: "2026-11-04T04:33:00Z"
verified:
  - by: agent:executor
    at: "2027-01-02T00:20:00Z"
    commit: "5bbd4fffe"
  - by: agent:flow-setup
    at: "2027-01-01T21:59:00Z"
    commit: "34d532ea0"
  - by: agent:executor
    at: "2026-12-20T20:55:00Z"
    commit: "712f80c60"
  - by: agent:flow-learn
    at: "2026-12-19T23:45:00Z"
    commit: "1a00d9f8"
  - by: agent:flow-learn
    at: "2026-12-19T17:35:00Z"
    commit: "309c17a5"
  - by: agent:bb-executor
    at: "2026-12-18T17:50:00Z"
    commit: "86a84d91b"
  - by: agent:bb-review
    at: "2026-12-18T01:15:00Z"
    commit: 59bad1dcc
  - by: agent:flow-docs
    at: '2026-12-13T15:48:03Z'
    commit: 6be10342
  - by: agent:flow-executor
    at: "2026-12-09T23:50:00Z"
    commit: ecf49a73
  - by: agent:coordinator
    at: "2026-12-08T02:36:00Z"
    commit: 8be11953
  - by: agent:flow-setup
    at: "2026-11-27T22:10:00Z"
    commit: f3b624a2
  - by: agent:flow-archive
    at: "2026-11-16T15:16:00Z"
    commit: 11020d84
  - by: agent:flow-archive
    at: "2026-11-14T22:49:00Z"
    commit: ff9f78cb
sources:
  - id: build-profile
    resource: repo:Cargo.toml
    title: Rust release profile
  - id: bundle-build
    resource: repo:js/vertebra-client/tsup.config.ts
    title: ESM build settings
  - id: bundle-entry
    resource: repo:js/vertebra-client/src/index.ts
    title: Public SDK exports
  - id: src-pyproject-toml
    resource: repo:pyproject.toml
    title: "Python package metadata, dependencies, and tool configuration"
  - id: src-server-pyproject-toml
    resource: repo:crates/vertebra-http/pyproject.toml
    title: "Server package metadata, click CLI dependency, and mirrored companion extras"
  - id: src-cargo-toml
    resource: repo:Cargo.toml
    title: "Rust crate manifest (Cargo.toml)"
  - id: src-vertebra-core-cargo-toml
    resource: repo:crates/vertebra-core/Cargo.toml
    title: "Rust crate manifest (crates/vertebra-core/Cargo.toml)"
  - id: src-vertebra-http-cargo-toml
    resource: repo:crates/vertebra-http/Cargo.toml
    title: "Rust crate manifest (crates/vertebra-http/Cargo.toml)"
  - id: src-vertebra-py-cargo-toml
    resource: repo:crates/vertebra-py/Cargo.toml
    title: "Rust crate manifest (crates/vertebra-py/Cargo.toml)"
  - id: src-vertebra-bundler-cargo-toml
    resource: repo:crates/vertebra-bundler/Cargo.toml
    title: "Rust crate manifest (crates/vertebra-bundler/Cargo.toml)"
  - id: src-vertebra-storage-cargo-toml
    resource: repo:crates/vertebra-storage/Cargo.toml
    title: "Rust crate manifest (crates/vertebra-storage/Cargo.toml)"
  - id: src-vertebra-wire-cargo-toml
    resource: repo:crates/vertebra-wire/Cargo.toml
    title: "Rust crate manifest (crates/vertebra-wire/Cargo.toml)"
  - id: src-vertebra-lake-cargo-toml
    resource: repo:crates/vertebra-lake/Cargo.toml
    title: "Rust crate manifest (crates/vertebra-lake/Cargo.toml)"
  - id: src-vertebra-db-cargo-toml
    resource: repo:crates/vertebra-db/Cargo.toml
    title: "Rust crate manifest (crates/vertebra-db/Cargo.toml)"
  - id: src-vertebra-mysql-cargo-toml
    resource: repo:crates/vertebra-mysql/Cargo.toml
    title: "Rust crate manifest (crates/vertebra-mysql/Cargo.toml)"
  - id: src-vertebra-bigquery-cargo-toml
    resource: repo:crates/vertebra-bigquery/Cargo.toml
    title: "Rust crate manifest (crates/vertebra-bigquery/Cargo.toml)"
  - id: src-vertebra-mssql-cargo-toml
    resource: repo:crates/vertebra-mssql/Cargo.toml
    title: "Rust crate manifest (crates/vertebra-mssql/Cargo.toml)"
  - id: src-vertebra-oracle-cargo-toml
    resource: repo:crates/vertebra-oracle/Cargo.toml
    title: "Rust crate manifest (crates/vertebra-oracle/Cargo.toml)"
  - id: src-vertebra-spanner-cargo-toml
    resource: repo:crates/vertebra-spanner/Cargo.toml
    title: "Rust crate manifest (crates/vertebra-spanner/Cargo.toml)"
  - id: src-vertebra-databricks-cargo-toml
    resource: repo:crates/vertebra-databricks/Cargo.toml
    title: "Rust crate manifest (crates/vertebra-databricks/Cargo.toml)"
  - id: src-vertebra-db2-cargo-toml
    resource: repo:crates/vertebra-db2/Cargo.toml
    title: "Rust crate manifest (crates/vertebra-db2/Cargo.toml)"
  - id: src-vertebra-duckdb-cargo-toml
    resource: repo:crates/vertebra-duckdb/Cargo.toml
    title: "Rust crate manifest (crates/vertebra-duckdb/Cargo.toml)"
  - id: src-vertebra-mongodb-cargo-toml
    resource: repo:crates/vertebra-mongodb/Cargo.toml
    title: "Rust crate manifest (crates/vertebra-mongodb/Cargo.toml)"
  - id: src-vertebra-postgres-cargo-toml
    resource: repo:crates/vertebra-postgres/Cargo.toml
    title: "Rust crate manifest (crates/vertebra-postgres/Cargo.toml)"
  - id: src-vertebra-snowflake-cargo-toml
    resource: repo:crates/vertebra-snowflake/Cargo.toml
    title: "Rust crate manifest (crates/vertebra-snowflake/Cargo.toml)"
  - id: src-vertebra-sqlite-cargo-toml
    resource: repo:crates/vertebra-sqlite/Cargo.toml
    title: "Rust crate manifest (crates/vertebra-sqlite/Cargo.toml)"
  - id: src-vertebra-redis-cargo-toml
    resource: repo:crates/vertebra-redis/Cargo.toml
    title: "Rust crate manifest (crates/vertebra-redis/Cargo.toml)"
  - id: src-vertebra-valkey-cargo-toml
    resource: repo:crates/vertebra-valkey/Cargo.toml
    title: "Rust crate manifest (crates/vertebra-valkey/Cargo.toml)"
  - id: src-vertebra-sybase-cargo-toml
    resource: repo:crates/vertebra-sybase/Cargo.toml
    title: "Rust crate manifest (crates/vertebra-sybase/Cargo.toml)"
  - id: src-vertebra-resp-cargo-toml
    resource: repo:crates/vertebra-resp/Cargo.toml
    title: "Rust crate manifest (crates/vertebra-resp/Cargo.toml)"
  - id: src-vertebra-test-support-cargo-toml
    resource: repo:crates/vertebra-test-support/Cargo.toml
    title: "Rust crate manifest (crates/vertebra-test-support/Cargo.toml)"
  - id: src-package-json
    resource: repo:js/vertebra-client/package.json
    title: "TypeScript package manifest (js/vertebra-client/package.json)"
  - id: src-tsup-config-ts
    resource: repo:js/vertebra-client/tsup.config.ts
    title: "TypeScript client module (js/vertebra-client/tsup.config.ts)"
  - id: src-cli-init-py
    resource: repo:python/vertebra/cli/__init__.py
    title: "Python implementation module (python/vertebra/cli/__init__.py)"
  - id: src-ci-yml
    resource: repo:.github/workflows/ci.yml
    title: "GitHub Actions workflow (ci.yml)"
  - id: src-makefile
    resource: repo:Makefile
    title: "Canonical polyglot build, test, lint, docs, and benchmark targets"
---

# Vertebra Technology Stack

<!-- truth: start -->
## Core Stack Invariants

- **Python (`>=3.12`; CI & wheel matrix `3.12`, `3.13`, `3.14`, `3.14t`, `3.15`, `3.15t`)**: Published on PyPI as `vertebra-core` (`0.14.0`, `import vertebra`), managed with `uv`, and built via `maturin` (`>=1.12,<2`) and `cibuildwheel` across `vertebra-core`, `vertebra-server`, and 19 companion wheels (`bundler`, `storage`, `wire`, `lake`, `mysql`, `bigquery`, `databricks`, `db2`, `mssql`, `snowflake`, `spanner`, `duckdb`, `mongodb`, `oracle`, `postgres`, `sqlite`, `redis`, `valkey`, `sybase`). All 21 package manifests emit PEP 639 Core Metadata 2.4 (`license = "MIT"`, `authors`, `Free Threading :: 3 - Stable`, no legacy `License ::` classifier). `vertebra-core` depends solely on `msgspec>=0.23.0` (no `anyio`, `pyyaml`, `rich`, or `rich-click`; concurrency runs on stdlib `asyncio` with automatic event-loop detection via `vertebra.utils.concurrency`). `vertebra-server` pins `vertebra-core==0.14.0`, adds only `click>=8.1` for the `vtb` CLI, and mirrors `pack` (`vacpack>=0.3.0`) and all 19 companion extras.
- **Rust (`edition = "2024"`, version `0.14.0`, stable toolchain `>=1.91.0`)**: 25 workspace crates under `crates/` (24 runtime/driver/wire/lakehouse crates plus 1 dev-only test-support crate):
  - **Runtime & HTTP**: `vertebra-core` (IPC rings, `BatchBridge`, SHM broker/cache, JWT, compression, `gcp-auth`, pure-Rust `runtime` feature, optional `pyo3`), `vertebra-http` (`vertebra-server` on `hyper 1`, `tokio 1.55`, `matchit 0.9`, `tokio-tungstenite 0.30`), and `vertebra-py` (`PyO3 0.30.1` `vertebra._vertebra`, `gil_used = false`).
  - **Frontend, Storage, Wire, Lakehouse & DB Core**: `vertebra-bundler` (`oxc_* 0.165`, `rquickjs 0.15`, `rolldown-notify 11.0`), `vertebra-storage` (`object_store 0.14.3`, native OCI/signing, optional `pyo3` with `default = ["pyo3"]`), `vertebra-wire` (modular PGWire v3.0, feature-gated Delta Sharing REST, and feature-gated Arrow Flight / Flight SQL servers with optional `pyo3`), `vertebra-lake` (`parquet =60.3.0`, `apache-avro 0.23`, Apache Iceberg REST/storage catalogs, DuckLake SQL catalogs, metadata-only snapshot projection, optional `pyo3` with SQL-driver-free default wheels), `vertebra-db` (shared streams, cloud dialers, Arrow SHM, wire codecs including shared PG codecs and `PgDataRowEncoder`, pure-Rust `runtime`/`plan_cache`/`sync_util`/`errors`, optional `pyo3`), and internal `vertebra-resp` `rlib` (linked by `_redis` and `_valkey`, no separate wheel).
  - **Standalone Driver Extensions (Optional `pyo3`, `default = ["pyo3"]`)**: `vertebra-mysql` (`mysql_async =0.37.1`), `vertebra-bigquery` (`google-cloud-bigquery =0.21.0`, `google-cloud-gax 1.16.0`), `vertebra-databricks`, `vertebra-db2` (`justybase-db2 =0.1.0-alpha.3`), `vertebra-mssql` (`tiberius =0.13.0`), `vertebra-mongodb` (`mongodb =3.11.0`, `bson =3.1.0`), `vertebra-oracle` (`oracledb =26.0.0-beta.7`), `vertebra-snowflake` (SQL REST API v2, key-pair JWT/OAuth/MFA, origin-isolated Arrow IPC), `vertebra-spanner` (`google-cloud-spanner =0.36.0`), `vertebra-duckdb` (bundled `duckdb =1.20001.0`), `vertebra-postgres` (`postgres-protocol =0.6.13`), `vertebra-sqlite` (bundled `rusqlite =0.44.0`), `vertebra-sybase`, `vertebra-redis`, and `vertebra-valkey`. All 15 driver crates, `vertebra-storage`, and `vertebra-lake` compile with `--no-default-features` and link together with zero `libpython` symbols.
  - **Dev-Only Test Support**: `vertebra-test-support` (`publish = false`, `rlib`, shared test harnesses, protocol wire builders, broker-pinning conformance macros, and opt-in `pure-rust-verify` zero-`libpython` link verification; excluded from production builds, wheels, and coverage thresholds).
- **TypeScript (`@vertebra/client` `0.14.0`)**: Managed by `bun`, bundled with `tsup ^9.0.0`, type-checked with `typescript ^7.1.2`, linted with Biome `^2.6.12`, tested with Vitest `^5.1.2`, and synced into `python/vertebra/server/_js/bundle/`. Optional peers: `react ^19`, `vue ^3.5` (lockfile `3.5.49`), `svelte ^5`, `@angular/core ^22`, `vite ^8`.
- **Upgraded Python Lockfile Baseline (`uv.lock`)**: `datafusion 56.0.0`, `pyarrow 26.0.1`, `sqlspec 0.78.0`, `advanced-alchemy 1.13.0rc1`, `msgspec 0.23.0`, `mypy 2.5.0`, `ruff 0.17.8`, `maturin 1.17.3`, `vacpack 0.3.0`.
- **Verification & Docs Toolchain**: `ruff` (`line-length = 120`, `py312`, `pyproject.toml` rule set including `C901 <= 35`, `TID251`, `BLE001`, `D`, `PLR`), `mypy` (`strict = true`) + 20-extension `mypy.stubtest` (plus `vertebra._testing`), `pyright --threads`, `pytest` + `pytest-cov`, `zensical` + `mkdocstrings-python`, `cargo fmt`, `cargo clippy --workspace --all-targets --features tls,http3,compression,gcp,vertebra-mysql/test-server,vertebra-http/otel-otlp,vertebra-wire/delta-sharing,vertebra-wire/flight -- -D warnings`, `cargo test`, `bunx biome check`, Criterion `0.8`, and `tools.benchmarks`.
- The measured Cargo `[profile.release]` enables full LTO (`lto = true`), one codegen unit, `opt-level = 3`, `panic = "unwind"`, and `strip = "symbols"` [^build-profile].
<!-- truth: end -->

## Rust Workspace Crates (`Cargo.toml`)

| Crate | Path | Targets | Features |
| --- | --- | --- | --- |
| `vertebra-core` | [`crates/vertebra-core`](../../../crates/vertebra-core/Cargo.toml)[^src-vertebra-core-cargo-toml] | `lib` + 4 Criterion benches (`spsc`, `ring_throughput`, `codec`, `shm_transport`) | `compression` + `gcp-auth` (default), `multipart`, `runtime`, `pyo3`, `rustls-provider`, `tls-client`, `outbound-http` |
| `vertebra-http` | [`crates/vertebra-http`](../../../crates/vertebra-http/Cargo.toml)[^src-vertebra-http-cargo-toml] | `lib` + `vertebra-server` binary + 3 Criterion benches (`server_throughput`, `static_serving`, `sse_hub`) | `python` + `mimalloc` (default), `tls`, `http3`, `compression`, `profiling` |
| `vertebra-py` | [`crates/vertebra-py`](../../../crates/vertebra-py/Cargo.toml)[^src-vertebra-py-cargo-toml] | `cdylib` + `rlib` (Cargo `_vertebra`, Python `vertebra._vertebra`) | `extension-module`, `gcp` (`vertebra-db/gcp`) |
| `vertebra-bundler` | [`crates/vertebra-bundler`](../../../crates/vertebra-bundler/Cargo.toml)[^src-vertebra-bundler-cargo-toml] | `cdylib` + `rlib` (Cargo `_bundler`, Python `vertebra.build._native`, `[bundler]`) + `ssr_render` bench | `extension-module` |
| `vertebra-storage` | [`crates/vertebra-storage`](../../../crates/vertebra-storage/Cargo.toml)[^src-vertebra-storage-cargo-toml] | `cdylib` + `rlib` (Cargo `_storage`, Python `vertebra.storage._native`, `[storage]`) | `pyo3` (default), `extension-module` |
| `vertebra-wire` | [`crates/vertebra-wire`](../../../crates/vertebra-wire/Cargo.toml)[^src-vertebra-wire-cargo-toml] | `cdylib` + `rlib` (Cargo `_wire`, Python `vertebra.extensions.wire._native`, `[wire]`) | `pyo3` + `pgwire` (default), `delta-sharing`, `flight`, `extension-module` |
| `vertebra-lake` | [`crates/vertebra-lake`](../../../crates/vertebra-lake/Cargo.toml)[^src-vertebra-lake-cargo-toml] | `cdylib` + `rlib` (Cargo `_lake`, Python `vertebra.db.lake._native`, `[lake]`) | `pyo3` + `iceberg` + `ducklake` (default), `catalog-{sqlite,duckdb,postgres,mysql,oracle}`, `extension-module` |
| `vertebra-db` | [`crates/vertebra-db`](../../../crates/vertebra-db/Cargo.toml)[^src-vertebra-db-cargo-toml] | `rlib` (`vertebra_db`) | `default = []`; opt-in `arrow-ffi`, `arrow-shm`, `broker`, `codecs-*`, `dialer`, `gcp`, `runtime`, `pyo3`, `rustls-provider`, `transport` |
| `vertebra-mysql` | [`crates/vertebra-mysql`](../../../crates/vertebra-mysql/Cargo.toml)[^src-vertebra-mysql-cargo-toml] | `cdylib` + `rlib` (Cargo `_mysql`, Python `vertebra.db.adapters.mysql._native`, `[mysql]`) | `pyo3` (default), `extension-module`, `test-server` |
| `vertebra-bigquery` | [`crates/vertebra-bigquery`](../../../crates/vertebra-bigquery/Cargo.toml)[^src-vertebra-bigquery-cargo-toml] | `cdylib` + `rlib` (Cargo `_bigquery`, Python `vertebra.db.adapters.bigquery._native`, `[bigquery]`) | `pyo3` (default), `extension-module` |
| `vertebra-mssql` | [`crates/vertebra-mssql`](../../../crates/vertebra-mssql/Cargo.toml)[^src-vertebra-mssql-cargo-toml] | `cdylib` + `rlib` (Cargo `_mssql`, Python `vertebra.db.adapters.mssql._native`, `[mssql]`) | `pyo3` (default), `extension-module` |
| `vertebra-oracle` | [`crates/vertebra-oracle`](../../../crates/vertebra-oracle/Cargo.toml)[^src-vertebra-oracle-cargo-toml] | `cdylib` + `rlib` (Cargo `_oracle`, Python `vertebra.db.adapters.oracle._native`, `[oracle]`) | `pyo3` (default), `extension-module` |
| `vertebra-spanner` | [`crates/vertebra-spanner`](../../../crates/vertebra-spanner/Cargo.toml)[^src-vertebra-spanner-cargo-toml] | `cdylib` + `rlib` (Cargo `_spanner`, Python `vertebra.db.adapters.spanner._native`, `[spanner]`) | `pyo3` (default), `extension-module` |
| `vertebra-databricks` | [`crates/vertebra-databricks`](../../../crates/vertebra-databricks/Cargo.toml)[^src-vertebra-databricks-cargo-toml] | `cdylib` + `rlib` (Cargo `_databricks`, Python `vertebra.db.adapters.databricks._native`, `[databricks]`) | `pyo3` (default), `extension-module` |
| `vertebra-db2` | [`crates/vertebra-db2`](../../../crates/vertebra-db2/Cargo.toml)[^src-vertebra-db2-cargo-toml] | `cdylib` + `rlib` (Cargo `_db2`, Python `vertebra.db.adapters.db2._native`, `[db2]`) | `pyo3` (default), `extension-module` |
| `vertebra-duckdb` | [`crates/vertebra-duckdb`](../../../crates/vertebra-duckdb/Cargo.toml)[^src-vertebra-duckdb-cargo-toml] | `cdylib` + `rlib` (Cargo `_duckdb`, Python `vertebra.db.adapters.duckdb._native`, `[duckdb]`) | `pyo3` (default), `extension-module` |
| `vertebra-mongodb` | [`crates/vertebra-mongodb`](../../../crates/vertebra-mongodb/Cargo.toml)[^src-vertebra-mongodb-cargo-toml] | `cdylib` + `rlib` (Cargo `_mongodb`, Python `vertebra.db.adapters.mongodb._native`, `[mongodb]`) | `pyo3` (default), `extension-module`, `aws-auth`, `gssapi-auth` |
| `vertebra-postgres` | [`crates/vertebra-postgres`](../../../crates/vertebra-postgres/Cargo.toml)[^src-vertebra-postgres-cargo-toml] | `cdylib` + `rlib` (Cargo `_postgres`, Python `vertebra.db.adapters.postgres._native`, `[postgres]`) | `pyo3` (default), `extension-module` |
| `vertebra-snowflake` | [`crates/vertebra-snowflake`](../../../crates/vertebra-snowflake/Cargo.toml)[^src-vertebra-snowflake-cargo-toml] | `cdylib` + `rlib` (Cargo `_snowflake`, Python `vertebra.db.adapters.snowflake._native`, `[snowflake]`) | `pyo3` (default), `extension-module` |
| `vertebra-sqlite` | [`crates/vertebra-sqlite`](../../../crates/vertebra-sqlite/Cargo.toml)[^src-vertebra-sqlite-cargo-toml] | `cdylib` + `rlib` (Cargo `_sqlite`, Python `vertebra.db.adapters.sqlite._native`, `[sqlite]`) | `pyo3` (default), `extension-module` |
| `vertebra-redis` | [`crates/vertebra-redis`](../../../crates/vertebra-redis/Cargo.toml)[^src-vertebra-redis-cargo-toml] | `cdylib` + `rlib` (Cargo `_redis`, Python `vertebra.db.adapters.redis._native`, `[redis]`) | `pyo3` (default), `extension-module` |
| `vertebra-valkey` | [`crates/vertebra-valkey`](../../../crates/vertebra-valkey/Cargo.toml)[^src-vertebra-valkey-cargo-toml] | `cdylib` + `rlib` (Cargo `_valkey`, Python `vertebra.db.adapters.valkey._native`, `[valkey]`) | `pyo3` (default), `extension-module` |
| `vertebra-sybase` | [`crates/vertebra-sybase`](../../../crates/vertebra-sybase/Cargo.toml)[^src-vertebra-sybase-cargo-toml] | `cdylib` + `rlib` (Cargo `_sybase`, Python `vertebra.db.adapters.sybase._native`, `[sybase]`) | `pyo3` (default), `extension-module` |
| `vertebra-resp` | [`crates/vertebra-resp`](../../../crates/vertebra-resp/Cargo.toml)[^src-vertebra-resp-cargo-toml] | `rlib` (`vertebra_resp`, linked into `_redis` and `_valkey`) | `pyo3`, `test-support` |
| `vertebra-test-support` | [`crates/vertebra-test-support`](../../../crates/vertebra-test-support/Cargo.toml)[^src-vertebra-test-support-cargo-toml] | `rlib` (`vertebra_test_support`, dev-only, `publish = false`) | `default = []`; opt-in `tls`, `loopback`, `broker`, `pure-rust-verify` |

## Python Package Configuration (`pyproject.toml`)

- **Distribution & Build Backend**: `[project] name = "vertebra-core"` publishes `vertebra_core-*.whl` (`msgspec>=0.23.0` only) while `[tool.maturin]` sets `python-source = "python"`, `python-packages = ["vertebra"]`, and `module-name = "vertebra._vertebra"`. [`crates/vertebra-http/pyproject.toml`](../../../crates/vertebra-http/pyproject.toml)[^src-server-pyproject-toml] publishes `vertebra-server` (`vertebra-core==0.14.0`, `click>=8.1`, `bindings = "bin"`). `make dev` and `make build` install `vertebra-core`, `vertebra-server`, and all 19 companion extensions via `maturin develop`; `make build-pgo` runs two-phase Rust PGO via `tools/pgo/rust_pgo.py`.
- **CLI & SQLAlchemy Entrypoints**: `vtb` ships from `vertebra-server` as a pure-`std` `[[bin]]` launcher (`crates/vertebra-http/src/bin/vtb.rs`) invoking `python -m vertebra` ([`cli/__init__.py`](../../../python/vertebra/cli/__init__.py)[^src-cli-init-py]). Thirteen database engines (`postgresql`, `oracle`, `mysql`, `sqlite`, `mssql`, `duckdb`, `bigquery`, `spanner`, `spangres`, `db2`, `sybase`, `databricks`, `snowflake`) each register `.vertebra` and `.vertebra_async` dialects (26 entry points) in `vertebra.extensions.sqlalchemy.dialects`.
- **Slim Optional Extras & Test Dependency Groups**: `[project.optional-dependencies]` on `vertebra-core` declares only `server` (`vertebra-server==0.14.0`), `pack` (`vacpack>=0.3.0`), and the 19 companion `vertebra-*==0.14.0` wheels (`bigquery`, `bundler`, `databricks`, `db2`, `duckdb`, `lake`, `mongodb`, `mssql`, `mysql`, `oracle`, `postgres`, `redis`, `snowflake`, `spanner`, `sqlite`, `storage`, `sybase`, `valkey`, `wire`); `vertebra-server` mirrors `pack` and all 19 companion extras. Third-party frameworks, ORMs, serialization, protocol, and event-loop libraries are app-provided rather than declared extras. `[dependency-groups]` keeps test/tool/benchmark specs unpinned except where a specific floor or exclusion is required (`advanced-alchemy>=1.13.0b5` and `sqlspec>=0.77.0` in `test-db`, `vacpack>=0.3.0` in `test-core`, `pyarrow!=27.0.0` in `test-data`, `a2a-sdk[signing]>=1.4.1` in `test-protocols`, `msgspec>=0.23.0` in `doc`), composing `test` from fine-grained subgroups: `test-core` (`click`, `hypothesis`, `pytest`, `pytest-cov`, `pytest-databases`, `pytest-xdist`, `pyyaml`, `vacpack>=0.3.0`), `test-frameworks` (`django`, `fastapi`, `flask`, `flask-caching`, `litestar`, `python-multipart`, `starlette`, `uvicorn`), `test-litestar-plugins` (`httpx2`, `litestar-asyncapi`, `litestar-autowire`, `litestar-email`, `litestar-htmx`, `litestar-mcp`, `litestar-queues`, `litestar-security`, `litestar-vite`), `test-db` (`advanced-alchemy>=1.13.0b5`, `aiosqlite`, `alembic`, `sqlalchemy`, `sqlspec>=0.77.0`), `test-data` (`attrs`, `pandas`, `pyarrow!=27.0.0`, `pydantic`), `test-protocols` (`a2a-sdk[signing]>=1.4.1`, `cryptography`, `grpcio`, `grpcio-health-checking`, `grpcio-reflection`, `opentelemetry-sdk`, `protobuf`, `pyjwt[crypto]`, `webauthn`, `websockets`), and `test-loops` (`uvloop` on non-Windows, `winloop` on Windows).
- **Dependency Groups**: `dev` (`test` + `test-integrations` + `lint` + `build`), `test-integrations` (opt-in heavy/non-free-threaded packages excluded from `3.14t`/`3.15t` `test`: `botocore`, `brotli`, `datafusion`, `fastembed` (`python_version < '3.15'`), `numpy`, `rloop`, `uuid-utils`, `wasmtime`, `zstandard`, `zuvloop`), `lint` (`django-stubs`, `mypy`, `pyright`, `ruff`), `build` (`maturin`), `doc` (`click`, `mkdocstrings-python`, `msgspec>=0.23.0`, `pymdown-extensions`, `ruff`, `zensical`), `polars`, `duckdb`, `bench-servers` (`granian`, `uvicorn[standard]`), `bench` (`duckdb` + `bench-servers` + `test-loops`), `postgres-bench` (`asyncpg`, `psycopg[binary,pool]`), `bench-db-comparators`, `bench-storage-comparators`, and `bench-comparators` (`bench-db-comparators` + `bench-storage-comparators` + `test-frameworks`). `make install` runs `uv sync --no-install-local --all-extras --dev --group doc --group polars`.
- **Mypy Rules**: `[tool.mypy]` sets `strict = true`, `python_version = "3.12"`, covering `conftest.py`, `python/vertebra`, `tests/{_support,unit,integration}`, `tools/{scripts,pgo,docs,benchmarks}`, and `docs/examples`. `ignore_missing_imports = true` is limited to untyped C or uninstalled optional modules, and `disallow_subclassing_any = false` is scoped to third-party SQLAlchemy/cache/Django adapter bases.

## TypeScript Package Configuration (`js/vertebra-client/`)

Subpath exports declared in `package.json` and [`tsup.config.ts`](../../../js/vertebra-client/tsup.config.ts)[^src-tsup-config-ts]: `@vertebra/client` (`src/index.ts`), `/vite`, `/react`, `/vue`, `/svelte`, `/angular`, `/htmx`, `/store`, `/hmr`, `/sse`, `/websocket`, `/live`, `/ords`, `/ords/apex`, `/telemetry`, `/wasm`, `/arrow`, `/csrf`, `/router`, `/webmcp`, `/agent`, `/agent/mcp`, `/agent/a2a`, `/agent/a2ui`, `/agent/stream`, `/agent/workflow`, and `/agent/acp`.

`bun run build` emits minified ESM and declarations. `scripts/sync-bundle.mjs` stages the browser assets in `python/vertebra/server/_js/bundle/`. Wheels omit source maps. The package declares 27 exports in total (the `.` root barrel plus 26 subpaths) [^bundle-build][^bundle-entry].

## Related Context

See [Product Definition](product.md), [Product Guidelines](product-guidelines.md), [Project Workflow](../knowledge/workflow.md), [Polyglot Test Matrix](../knowledge/testing/polyglot-test-matrix.md), and [Benchmark Suite & Free-Threaded Python](../knowledge/testing/benchmarks-and-free-threaded.md). Provenance: [^src-pyproject-toml], [^src-cargo-toml], [^src-package-json], [^src-ci-yml], [^src-makefile].

[^src-pyproject-toml]: `pyproject.toml` — Python package metadata, dependencies, and tool configuration.
[^src-server-pyproject-toml]: `crates/vertebra-http/pyproject.toml` — Server package metadata, `click>=8.1` CLI dependency, and 19 mirrored companion extras.
[^src-cargo-toml]: `Cargo.toml` — Rust crate manifest (Cargo.toml).
[^src-vertebra-core-cargo-toml]: `crates/vertebra-core/Cargo.toml` — Rust crate manifest (crates/vertebra-core/Cargo.toml).
[^src-vertebra-http-cargo-toml]: `crates/vertebra-http/Cargo.toml` — Rust crate manifest (crates/vertebra-http/Cargo.toml).
[^src-vertebra-py-cargo-toml]: `crates/vertebra-py/Cargo.toml` — Rust crate manifest (crates/vertebra-py/Cargo.toml).
[^src-vertebra-bundler-cargo-toml]: `crates/vertebra-bundler/Cargo.toml` — Rust crate manifest (crates/vertebra-bundler/Cargo.toml).
[^src-vertebra-storage-cargo-toml]: `crates/vertebra-storage/Cargo.toml` — Rust crate manifest (crates/vertebra-storage/Cargo.toml).
[^src-vertebra-wire-cargo-toml]: `crates/vertebra-wire/Cargo.toml` — Rust crate manifest (crates/vertebra-wire/Cargo.toml).
[^src-vertebra-lake-cargo-toml]: `crates/vertebra-lake/Cargo.toml` — Rust crate manifest (crates/vertebra-lake/Cargo.toml).
[^src-vertebra-db-cargo-toml]: `crates/vertebra-db/Cargo.toml` — Rust crate manifest (crates/vertebra-db/Cargo.toml).
[^src-vertebra-mysql-cargo-toml]: `crates/vertebra-mysql/Cargo.toml` — Rust crate manifest (crates/vertebra-mysql/Cargo.toml).
[^src-vertebra-bigquery-cargo-toml]: `crates/vertebra-bigquery/Cargo.toml` — Rust crate manifest (crates/vertebra-bigquery/Cargo.toml).
[^src-vertebra-mssql-cargo-toml]: `crates/vertebra-mssql/Cargo.toml` — Rust crate manifest (crates/vertebra-mssql/Cargo.toml).
[^src-vertebra-oracle-cargo-toml]: `crates/vertebra-oracle/Cargo.toml` — Rust crate manifest (crates/vertebra-oracle/Cargo.toml).
[^src-vertebra-spanner-cargo-toml]: `crates/vertebra-spanner/Cargo.toml` — Rust crate manifest (crates/vertebra-spanner/Cargo.toml).
[^src-vertebra-databricks-cargo-toml]: `crates/vertebra-databricks/Cargo.toml` — Rust crate manifest (crates/vertebra-databricks/Cargo.toml).
[^src-vertebra-db2-cargo-toml]: `crates/vertebra-db2/Cargo.toml` — Rust crate manifest (crates/vertebra-db2/Cargo.toml).
[^src-vertebra-duckdb-cargo-toml]: `crates/vertebra-duckdb/Cargo.toml` — Rust crate manifest (crates/vertebra-duckdb/Cargo.toml).
[^src-vertebra-mongodb-cargo-toml]: `crates/vertebra-mongodb/Cargo.toml` — Rust crate manifest (crates/vertebra-mongodb/Cargo.toml).
[^src-vertebra-postgres-cargo-toml]: `crates/vertebra-postgres/Cargo.toml` — Rust crate manifest (crates/vertebra-postgres/Cargo.toml).
[^src-vertebra-snowflake-cargo-toml]: `crates/vertebra-snowflake/Cargo.toml` — Rust crate manifest (crates/vertebra-snowflake/Cargo.toml).
[^src-vertebra-sqlite-cargo-toml]: `crates/vertebra-sqlite/Cargo.toml` — Rust crate manifest (crates/vertebra-sqlite/Cargo.toml).
[^src-vertebra-redis-cargo-toml]: `crates/vertebra-redis/Cargo.toml` — Rust crate manifest (crates/vertebra-redis/Cargo.toml).
[^src-vertebra-valkey-cargo-toml]: `crates/vertebra-valkey/Cargo.toml` — Rust crate manifest (crates/vertebra-valkey/Cargo.toml).
[^src-vertebra-sybase-cargo-toml]: `crates/vertebra-sybase/Cargo.toml` — Rust crate manifest (crates/vertebra-sybase/Cargo.toml).
[^src-vertebra-resp-cargo-toml]: `crates/vertebra-resp/Cargo.toml` — Rust crate manifest (crates/vertebra-resp/Cargo.toml).
[^src-vertebra-test-support-cargo-toml]: `crates/vertebra-test-support/Cargo.toml` — Rust crate manifest (crates/vertebra-test-support/Cargo.toml).
[^src-package-json]: `js/vertebra-client/package.json` — TypeScript package manifest (js/vertebra-client/package.json).
[^src-tsup-config-ts]: `js/vertebra-client/tsup.config.ts` — TypeScript client module (js/vertebra-client/tsup.config.ts).
[^src-cli-init-py]: `python/vertebra/cli/__init__.py` — Python implementation module (python/vertebra/cli/__init__.py).
[^src-ci-yml]: `.github/workflows/ci.yml` — GitHub Actions workflow (ci.yml).
[^src-makefile]: `Makefile` — Canonical polyglot build, test, lint, docs, and benchmark targets.
[^build-profile]: `Cargo.toml` — Rust release profile.
[^bundle-build]: `js/vertebra-client/tsup.config.ts` — ESM build settings.
[^bundle-entry]: `js/vertebra-client/src/index.ts` — Public SDK exports.
