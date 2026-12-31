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
    resource: repo:src/rs/Cargo.toml
    title: Rust release profile
  - id: bundle-build
    resource: repo:src/ts/vertebra-client/tsup.config.ts
    title: ESM build settings
  - id: bundle-entry
    resource: repo:src/ts/vertebra-client/src/index.ts
    title: Public SDK exports
  - id: src-pyproject-toml
    resource: repo:pyproject.toml
    title: "Python package metadata, dependencies, and tool configuration"
  - id: src-server-pyproject-toml
    resource: repo:src/rs/vertebra-http/pyproject.toml
    title: "Server package metadata, click CLI dependency, and mirrored companion extras"
  - id: src-cargo-toml
    resource: repo:src/rs/Cargo.toml
    title: "Rust crate manifest (src/rs/Cargo.toml)"
  - id: src-vertebra-core-cargo-toml
    resource: repo:src/rs/vertebra-core/Cargo.toml
    title: "Rust crate manifest (src/rs/vertebra-core/Cargo.toml)"
  - id: src-vertebra-http-cargo-toml
    resource: repo:src/rs/vertebra-http/Cargo.toml
    title: "Rust crate manifest (src/rs/vertebra-http/Cargo.toml)"
  - id: src-vertebra-py-cargo-toml
    resource: repo:src/rs/vertebra-py/Cargo.toml
    title: "Rust crate manifest (src/rs/vertebra-py/Cargo.toml)"
  - id: src-vertebra-bundler-cargo-toml
    resource: repo:src/rs/vertebra-bundler/Cargo.toml
    title: "Rust crate manifest (src/rs/vertebra-bundler/Cargo.toml)"
  - id: src-vertebra-storage-cargo-toml
    resource: repo:src/rs/vertebra-storage/Cargo.toml
    title: "Rust crate manifest (src/rs/vertebra-storage/Cargo.toml)"
  - id: src-vertebra-db-cargo-toml
    resource: repo:src/rs/vertebra-db/Cargo.toml
    title: "Rust crate manifest (src/rs/vertebra-db/Cargo.toml)"
  - id: src-vertebra-mysql-cargo-toml
    resource: repo:src/rs/vertebra-mysql/Cargo.toml
    title: "Rust crate manifest (src/rs/vertebra-mysql/Cargo.toml)"
  - id: src-vertebra-bigquery-cargo-toml
    resource: repo:src/rs/vertebra-bigquery/Cargo.toml
    title: "Rust crate manifest (src/rs/vertebra-bigquery/Cargo.toml)"
  - id: src-vertebra-mssql-cargo-toml
    resource: repo:src/rs/vertebra-mssql/Cargo.toml
    title: "Rust crate manifest (src/rs/vertebra-mssql/Cargo.toml)"
  - id: src-vertebra-oracle-cargo-toml
    resource: repo:src/rs/vertebra-oracle/Cargo.toml
    title: "Rust crate manifest (src/rs/vertebra-oracle/Cargo.toml)"
  - id: src-vertebra-spanner-cargo-toml
    resource: repo:src/rs/vertebra-spanner/Cargo.toml
    title: "Rust crate manifest (src/rs/vertebra-spanner/Cargo.toml)"
  - id: src-vertebra-databricks-cargo-toml
    resource: repo:src/rs/vertebra-databricks/Cargo.toml
    title: "Rust crate manifest (src/rs/vertebra-databricks/Cargo.toml)"
  - id: src-vertebra-db2-cargo-toml
    resource: repo:src/rs/vertebra-db2/Cargo.toml
    title: "Rust crate manifest (src/rs/vertebra-db2/Cargo.toml)"
  - id: src-vertebra-duckdb-cargo-toml
    resource: repo:src/rs/vertebra-duckdb/Cargo.toml
    title: "Rust crate manifest (src/rs/vertebra-duckdb/Cargo.toml)"
  - id: src-vertebra-mongodb-cargo-toml
    resource: repo:src/rs/vertebra-mongodb/Cargo.toml
    title: "Rust crate manifest (src/rs/vertebra-mongodb/Cargo.toml)"
  - id: src-vertebra-postgres-cargo-toml
    resource: repo:src/rs/vertebra-postgres/Cargo.toml
    title: "Rust crate manifest (src/rs/vertebra-postgres/Cargo.toml)"
  - id: src-vertebra-sqlite-cargo-toml
    resource: repo:src/rs/vertebra-sqlite/Cargo.toml
    title: "Rust crate manifest (src/rs/vertebra-sqlite/Cargo.toml)"
  - id: src-vertebra-redis-cargo-toml
    resource: repo:src/rs/vertebra-redis/Cargo.toml
    title: "Rust crate manifest (src/rs/vertebra-redis/Cargo.toml)"
  - id: src-vertebra-valkey-cargo-toml
    resource: repo:src/rs/vertebra-valkey/Cargo.toml
    title: "Rust crate manifest (src/rs/vertebra-valkey/Cargo.toml)"
  - id: src-vertebra-sybase-cargo-toml
    resource: repo:src/rs/vertebra-sybase/Cargo.toml
    title: "Rust crate manifest (src/rs/vertebra-sybase/Cargo.toml)"
  - id: src-vertebra-resp-cargo-toml
    resource: repo:src/rs/vertebra-resp/Cargo.toml
    title: "Rust crate manifest (src/rs/vertebra-resp/Cargo.toml)"
  - id: src-vertebra-test-support-cargo-toml
    resource: repo:src/rs/vertebra-test-support/Cargo.toml
    title: "Rust crate manifest (src/rs/vertebra-test-support/Cargo.toml)"
  - id: src-package-json
    resource: repo:src/ts/vertebra-client/package.json
    title: "TypeScript package manifest (src/ts/vertebra-client/package.json)"
  - id: src-tsup-config-ts
    resource: repo:src/ts/vertebra-client/tsup.config.ts
    title: "TypeScript client module (src/ts/vertebra-client/tsup.config.ts)"
  - id: src-cli-init-py
    resource: repo:src/py/vertebra/cli/__init__.py
    title: "Python implementation module (src/py/vertebra/cli/__init__.py)"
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

- **Python (`>=3.12`; CI & wheel matrix `3.12`, `3.13`, `3.14`, `3.14t`, `3.15`, `3.15t`)**: Published on PyPI as `vertebra-core` (`0.12.0`, `import vertebra`), managed with `uv`, and built via `maturin` (`>=1.12,<2`) and `cibuildwheel` across `vertebra-core`, `vertebra-server`, and 16 companion wheels (`bundler`, `storage`, `mysql`, `bigquery`, `databricks`, `db2`, `mssql`, `spanner`, `duckdb`, `mongodb`, `oracle`, `postgres`, `sqlite`, `redis`, `valkey`, `sybase`). All 18 package manifests emit PEP 639 Core Metadata 2.4 (`license = "MIT"`, `authors`, `Free Threading :: 3 - Stable`, no legacy `License ::` classifier). `vertebra-core` depends solely on `msgspec>=0.23.0` (no `anyio`, `pyyaml`, `rich`, or `rich-click`; concurrency runs on stdlib `asyncio` with automatic event-loop detection via `vertebra.utils.concurrency`). `vertebra-server` pins `vertebra-core==0.12.0`, adds only `click>=8.1` for the `vtb` CLI, and mirrors all 16 companion extras.
- **Rust (`edition = "2024"`, version `0.12.0`, stable toolchain `>=1.91.0`)**: 22 workspace crates under `src/rs/` (21 runtime/driver crates plus 1 dev-only test-support crate):
  - **Runtime & HTTP**: `vertebra-core` (IPC rings, `BatchBridge`, SHM broker/cache, JWT, compression, `gcp-auth`), `vertebra-http` (`vertebra-server` on `hyper 1`, `tokio 1.54`, `matchit 0.9`, `tokio-tungstenite 0.30`), and `vertebra-py` (`PyO3 0.30.1` `vertebra._vertebra`, `gil_used = false`).
  - **Frontend, Storage & DB Core**: `vertebra-bundler` (`oxc_* 0.155`, `rquickjs 0.14`, `rolldown-notify 11.0`), `vertebra-storage` (`object_store 0.13.2` + native OCI and signing), `vertebra-db` (shared streams, cloud dialers, Arrow SHM, wire codecs), and internal `vertebra-resp` `rlib` (linked by `_redis` and `_valkey`, no separate wheel).
  - **Standalone Driver Extensions**: `vertebra-mysql` (`mysql_async =0.37.1`), `vertebra-bigquery` (`google-cloud-bigquery =0.19.0`), `vertebra-databricks`, `vertebra-db2` (`justybase-db2 =0.1.0-alpha.3`), `vertebra-mssql` (`tiberius =0.13.0`), `vertebra-mongodb` (`mongodb =3.11.0`, `bson =3.1.0`), `vertebra-oracle` (`oracledb =26.0.0-beta.6`), `vertebra-spanner` (`google-cloud-spanner =0.34.8-preview`), `vertebra-duckdb` (bundled `duckdb =1.20000.2`), `vertebra-postgres` (`postgres-protocol =0.6.12`), `vertebra-sqlite` (bundled `rusqlite =0.41.1`), `vertebra-sybase`, `vertebra-redis`, and `vertebra-valkey`.
  - **Dev-Only Test Support**: `vertebra-test-support` (`publish = false`, `rlib`, shared test harnesses, protocol wire builders, and broker-pinning conformance macros; excluded from production builds, wheels, and coverage thresholds).
- **TypeScript (`@vertebra/client` `0.12.0`)**: Managed by `bun`, bundled with `tsup ^8.5.1`, type-checked with `typescript ^5.9.3`, linted with Biome `^2.6.10`, tested with Vitest `^5.1.2`, and synced into `src/py/vertebra/server/_js/bundle/`. Optional peers: `react ^19`, `vue ^3.5`, `@angular/core ^22`, `vite ^8`.
- **Verification & Docs Toolchain**: `ruff` (`line-length = 120`, `py312`, `E,F,I,UP,B,SIM,TID251,D418,S307,PLC0415,TC006,RET501,RET504,RET505,PIE790,PIE810,FURB110,RUF022,TRY203,TRY300,TRY301,PERF401,BLE001,S110,S112,C901,PLR0911,PLR0912,PLR0915`), `mypy` (`strict = true`) + 17-extension `mypy.stubtest`, `pyright --threads`, `pytest` + `pytest-cov`, `zensical` + `mkdocstrings-python`, `cargo fmt`, `cargo clippy --workspace --all-targets --features tls,http3,compression,gcp -- -D warnings`, `cargo test`, `bunx biome check`, Criterion `0.8`, and `tools.benchmarks`.
- The measured Cargo `[profile.release]` enables full LTO (`lto = true`), one codegen unit, `opt-level = 3` and `panic = "unwind"` [^build-profile].
<!-- truth: end -->

## Rust Workspace Crates (`src/rs/Cargo.toml`)

| Crate | Path | Targets | Features |
| --- | --- | --- | --- |
| `vertebra-core` | [`src/rs/vertebra-core`](../../../src/rs/vertebra-core/Cargo.toml)[^src-vertebra-core-cargo-toml] | `lib` + 4 Criterion benches (`spsc`, `ring_throughput`, `codec`, `shm_transport`) | `compression` + `gcp-auth` (default), `pyo3`, `rustls-provider`, `outbound-http` |
| `vertebra-http` | [`src/rs/vertebra-http`](../../../src/rs/vertebra-http/Cargo.toml)[^src-vertebra-http-cargo-toml] | `lib` + `vertebra-server` binary + 3 Criterion benches (`server_throughput`, `static_serving`, `sse_hub`) | `python` + `mimalloc` (default), `tls`, `http3`, `compression`, `profiling` |
| `vertebra-py` | [`src/rs/vertebra-py`](../../../src/rs/vertebra-py/Cargo.toml)[^src-vertebra-py-cargo-toml] | `cdylib` + `rlib` (Cargo `_vertebra`, Python `vertebra._vertebra`) | `extension-module`, `gcp` (`vertebra-db/gcp`) |
| `vertebra-bundler` | [`src/rs/vertebra-bundler`](../../../src/rs/vertebra-bundler/Cargo.toml)[^src-vertebra-bundler-cargo-toml] | `cdylib` + `rlib` (Cargo `_bundler`, Python `vertebra.build._native`, `[bundler]`) + `ssr_render` bench | `extension-module` |
| `vertebra-storage` | [`src/rs/vertebra-storage`](../../../src/rs/vertebra-storage/Cargo.toml)[^src-vertebra-storage-cargo-toml] | `cdylib` + `rlib` (Cargo `_storage`, Python `vertebra.storage._native`, `[storage]`) | `extension-module` |
| `vertebra-db` | [`src/rs/vertebra-db`](../../../src/rs/vertebra-db/Cargo.toml)[^src-vertebra-db-cargo-toml] | `rlib` (`vertebra_db`) | `default = []`; opt-in `arrow-shm`, `broker`, `codecs-*`, `dialer`, `gcp`, `pyo3`, `rustls-provider`, `transport` |
| `vertebra-mysql` | [`src/rs/vertebra-mysql`](../../../src/rs/vertebra-mysql/Cargo.toml)[^src-vertebra-mysql-cargo-toml] | `cdylib` + `rlib` (Cargo `_mysql`, Python `vertebra.db.adapters.mysql._native`, `[mysql]`) | `extension-module`, `test-server` |
| `vertebra-bigquery` | [`src/rs/vertebra-bigquery`](../../../src/rs/vertebra-bigquery/Cargo.toml)[^src-vertebra-bigquery-cargo-toml] | `cdylib` + `rlib` (Cargo `_bigquery`, Python `vertebra.db.adapters.bigquery._native`, `[bigquery]`) | `extension-module` |
| `vertebra-mssql` | [`src/rs/vertebra-mssql`](../../../src/rs/vertebra-mssql/Cargo.toml)[^src-vertebra-mssql-cargo-toml] | `cdylib` + `rlib` (Cargo `_mssql`, Python `vertebra.db.adapters.mssql._native`, `[mssql]`) | `extension-module` |
| `vertebra-oracle` | [`src/rs/vertebra-oracle`](../../../src/rs/vertebra-oracle/Cargo.toml)[^src-vertebra-oracle-cargo-toml] | `cdylib` + `rlib` (Cargo `_oracle`, Python `vertebra.db.adapters.oracle._native`, `[oracle]`) | `extension-module` |
| `vertebra-spanner` | [`src/rs/vertebra-spanner`](../../../src/rs/vertebra-spanner/Cargo.toml)[^src-vertebra-spanner-cargo-toml] | `cdylib` + `rlib` (Cargo `_spanner`, Python `vertebra.db.adapters.spanner._native`, `[spanner]`) | `extension-module` |
| `vertebra-databricks` | [`src/rs/vertebra-databricks`](../../../src/rs/vertebra-databricks/Cargo.toml)[^src-vertebra-databricks-cargo-toml] | `cdylib` + `rlib` (Cargo `_databricks`, Python `vertebra.db.adapters.databricks._native`, `[databricks]`) | `extension-module` |
| `vertebra-db2` | [`src/rs/vertebra-db2`](../../../src/rs/vertebra-db2/Cargo.toml)[^src-vertebra-db2-cargo-toml] | `cdylib` + `rlib` (Cargo `_db2`, Python `vertebra.db.adapters.db2._native`, `[db2]`) | `extension-module` |
| `vertebra-duckdb` | [`src/rs/vertebra-duckdb`](../../../src/rs/vertebra-duckdb/Cargo.toml)[^src-vertebra-duckdb-cargo-toml] | `cdylib` + `rlib` (Cargo `_duckdb`, Python `vertebra.db.adapters.duckdb._native`, `[duckdb]`) | `extension-module` |
| `vertebra-mongodb` | [`src/rs/vertebra-mongodb`](../../../src/rs/vertebra-mongodb/Cargo.toml)[^src-vertebra-mongodb-cargo-toml] | `cdylib` + `rlib` (Cargo `_mongodb`, Python `vertebra.db.adapters.mongodb._native`, `[mongodb]`) | `extension-module`, `aws-auth` |
| `vertebra-postgres` | [`src/rs/vertebra-postgres`](../../../src/rs/vertebra-postgres/Cargo.toml)[^src-vertebra-postgres-cargo-toml] | `cdylib` + `rlib` (Cargo `_postgres`, Python `vertebra.db.adapters.postgres._native`, `[postgres]`) | `extension-module` |
| `vertebra-sqlite` | [`src/rs/vertebra-sqlite`](../../../src/rs/vertebra-sqlite/Cargo.toml)[^src-vertebra-sqlite-cargo-toml] | `cdylib` + `rlib` (Cargo `_sqlite`, Python `vertebra.db.adapters.sqlite._native`, `[sqlite]`) | `extension-module` |
| `vertebra-redis` | [`src/rs/vertebra-redis`](../../../src/rs/vertebra-redis/Cargo.toml)[^src-vertebra-redis-cargo-toml] | `cdylib` + `rlib` (Cargo `_redis`, Python `vertebra.db.adapters.redis._native`, `[redis]`) | `extension-module` |
| `vertebra-valkey` | [`src/rs/vertebra-valkey`](../../../src/rs/vertebra-valkey/Cargo.toml)[^src-vertebra-valkey-cargo-toml] | `cdylib` + `rlib` (Cargo `_valkey`, Python `vertebra.db.adapters.valkey._native`, `[valkey]`) | `extension-module` |
| `vertebra-sybase` | [`src/rs/vertebra-sybase`](../../../src/rs/vertebra-sybase/Cargo.toml)[^src-vertebra-sybase-cargo-toml] | `cdylib` + `rlib` (Cargo `_sybase`, Python `vertebra.db.adapters.sybase._native`, `[sybase]`) | `extension-module` |
| `vertebra-resp` | [`src/rs/vertebra-resp`](../../../src/rs/vertebra-resp/Cargo.toml)[^src-vertebra-resp-cargo-toml] | `rlib` (`vertebra_resp`, linked into `_redis` and `_valkey`) | `pyo3` |
| `vertebra-test-support` | [`src/rs/vertebra-test-support`](../../../src/rs/vertebra-test-support/Cargo.toml)[^src-vertebra-test-support-cargo-toml] | `rlib` (`vertebra_test_support`, dev-only, `publish = false`) | `default = []`; opt-in `tls`, `loopback`, `broker` |

## Python Package Configuration (`pyproject.toml`)

- **Distribution & Build Backend**: `[project] name = "vertebra-core"` publishes `vertebra_core-*.whl` (`msgspec>=0.23.0` only) while `[tool.maturin]` sets `python-source = "src/py"`, `python-packages = ["vertebra"]`, and `module-name = "vertebra._vertebra"`. [`src/rs/vertebra-http/pyproject.toml`](../../../src/rs/vertebra-http/pyproject.toml)[^src-server-pyproject-toml] publishes `vertebra-server` (`vertebra-core==0.12.0`, `click>=8.1`, `bindings = "bin"`). `make dev` and `make build` install `vertebra-core`, `vertebra-server`, and all 16 companion extensions via `maturin develop`; `make build-pgo` runs two-phase Rust PGO via `tools/pgo/rust_pgo.py`.
- **CLI & SQLAlchemy Entrypoints**: `vtb` ships from `vertebra-server` as a pure-`std` `[[bin]]` launcher (`src/rs/vertebra-http/src/bin/vtb.rs`) invoking `python -m vertebra` ([`cli/__init__.py`](../../../src/py/vertebra/cli/__init__.py)[^src-cli-init-py]). Twelve database engines (`postgresql`, `oracle`, `mysql`, `sqlite`, `mssql`, `duckdb`, `bigquery`, `spanner`, `spangres`, `db2`, `sybase`, `databricks`) each register `.vertebra` and `.vertebra_async` dialects (24 entry points) in `vertebra.extensions.sqlalchemy.dialects`.
- **Slim Optional Extras & Test Dependency Groups**: `[project.optional-dependencies]` on `vertebra-core` declares only `server` (`vertebra-server==0.12.0`) and the 16 companion `vertebra-*==0.12.0` wheels (`bigquery`, `bundler`, `databricks`, `db2`, `duckdb`, `mongodb`, `mssql`, `mysql`, `oracle`, `postgres`, `redis`, `spanner`, `sqlite`, `storage`, `sybase`, `valkey`); `vertebra-server` mirrors all 16 companion extras. Third-party frameworks, ORMs, serialization, protocol, and event-loop libraries are app-provided rather than declared extras. `[dependency-groups]` keeps test/tool/benchmark specs unpinned except where a specific floor is required (`advanced-alchemy>=1.13.0b5` in `test-db`, `msgspec>=0.23.0` in `doc`), composing `test` from fine-grained subgroups: `test-core` (`click`, `pytest`, `pytest-cov`, `pytest-databases`, `pytest-xdist`, `pyyaml`), `test-frameworks` (`django`, `fastapi`, `flask`, `flask-caching`, `litestar`, `python-multipart`, `starlette`, `uvicorn`), `test-litestar-plugins` (`httpx2`, `litestar-asyncapi`, `litestar-autowire`, `litestar-email`, `litestar-htmx`, `litestar-mcp`, `litestar-queues`, `litestar-security`, `litestar-vite`), `test-db` (`advanced-alchemy>=1.13.0b5`, `aiosqlite`, `alembic`, `sqlalchemy`, `sqlspec`), `test-data` (`attrs`, `pandas`, `pyarrow`, `pydantic`), `test-protocols` (`a2a-sdk[signing]`, `cryptography`, `grpcio`, `grpcio-health-checking`, `grpcio-reflection`, `opentelemetry-sdk`, `protobuf`, `pyjwt[crypto]`, `webauthn`, `websockets`), and `test-loops` (`uvloop` on non-Windows, `winloop` on Windows).
- **Dependency Groups**: `dev` (`test` + `test-integrations` + `lint` + `build`), `test-integrations` (opt-in heavy/non-free-threaded packages excluded from `3.14t`/`3.15t` `test`: `botocore`, `brotli`, `datafusion`, `fastembed` (`python_version < '3.15'`), `numpy`, `rloop`, `uuid-utils`, `wasmtime`, `zstandard`, `zuvloop`), `lint` (`django-stubs`, `mypy`, `pyright`, `ruff`), `build` (`maturin`), `doc` (`click`, `mkdocstrings-python`, `msgspec>=0.23.0`, `pymdown-extensions`, `ruff`, `zensical`), `polars`, `duckdb`, `bench-servers` (`granian`, `uvicorn[standard]`), `bench` (`duckdb` + `bench-servers` + `test-loops`), `postgres-bench` (`asyncpg`, `psycopg[binary,pool]`), `bench-db-comparators`, `bench-storage-comparators`, and `bench-comparators` (`bench-db-comparators` + `bench-storage-comparators` + `test-frameworks`). `make install` runs `uv sync --all-extras --dev --group doc --group polars`.
- **Mypy Rules**: `[tool.mypy]` sets `strict = true`, `python_version = "3.12"`, covering `conftest.py`, `src/py/vertebra`, `src/py/tests/{_support,unit,integration}`, `tools/{scripts,pgo,docs,benchmarks}`, and `docs/examples`. `ignore_missing_imports = true` is limited to untyped C or uninstalled optional modules, and `disallow_subclassing_any = false` is scoped to third-party SQLAlchemy/cache/Django adapter bases.

## TypeScript Package Configuration (`src/ts/vertebra-client/`)

Subpath exports declared in `package.json` and [`tsup.config.ts`](../../../src/ts/vertebra-client/tsup.config.ts)[^src-tsup-config-ts]: `@vertebra/client` (`src/index.ts`), `/vite`, `/react`, `/vue`, `/svelte`, `/angular`, `/htmx`, `/store`, `/hmr`, `/sse`, `/websocket`, `/live`, `/apex`, `/telemetry`, `/wasm`, `/arrow`, `/csrf`, `/router`, `/webmcp`, `/agent`, `/agent/mcp`, `/agent/a2a`, `/agent/a2ui`, `/agent/stream`, `/agent/workflow`, and `/agent/acp`.

`bun run build` emits minified ESM and declarations. `scripts/sync-bundle.mjs` stages the browser assets in `src/py/vertebra/server/_js/bundle/`. Wheels omit source maps. The package declares 24 exports in total (the `.` root barrel plus 23 subpaths) [^bundle-build][^bundle-entry].

## Related Context

See [Product Definition](product.md), [Product Guidelines](product-guidelines.md), [Project Workflow](../knowledge/workflow.md), [Polyglot Test Matrix](../knowledge/testing/polyglot-test-matrix.md), and [Benchmark Suite & Free-Threaded Python](../knowledge/testing/benchmarks-and-free-threaded.md). Provenance: [^src-pyproject-toml], [^src-cargo-toml], [^src-package-json], [^src-ci-yml], [^src-makefile].

[^src-pyproject-toml]: `pyproject.toml` — Python package metadata, dependencies, and tool configuration.
[^src-server-pyproject-toml]: `src/rs/vertebra-http/pyproject.toml` — Server package metadata, `click>=8.1` CLI dependency, and 16 mirrored companion extras.
[^src-cargo-toml]: `src/rs/Cargo.toml` — Rust crate manifest (src/rs/Cargo.toml).
[^src-vertebra-core-cargo-toml]: `src/rs/vertebra-core/Cargo.toml` — Rust crate manifest (src/rs/vertebra-core/Cargo.toml).
[^src-vertebra-http-cargo-toml]: `src/rs/vertebra-http/Cargo.toml` — Rust crate manifest (src/rs/vertebra-http/Cargo.toml).
[^src-vertebra-py-cargo-toml]: `src/rs/vertebra-py/Cargo.toml` — Rust crate manifest (src/rs/vertebra-py/Cargo.toml).
[^src-vertebra-bundler-cargo-toml]: `src/rs/vertebra-bundler/Cargo.toml` — Rust crate manifest (src/rs/vertebra-bundler/Cargo.toml).
[^src-vertebra-storage-cargo-toml]: `src/rs/vertebra-storage/Cargo.toml` — Rust crate manifest (src/rs/vertebra-storage/Cargo.toml).
[^src-vertebra-db-cargo-toml]: `src/rs/vertebra-db/Cargo.toml` — Rust crate manifest (src/rs/vertebra-db/Cargo.toml).
[^src-vertebra-mysql-cargo-toml]: `src/rs/vertebra-mysql/Cargo.toml` — Rust crate manifest (src/rs/vertebra-mysql/Cargo.toml).
[^src-vertebra-bigquery-cargo-toml]: `src/rs/vertebra-bigquery/Cargo.toml` — Rust crate manifest (src/rs/vertebra-bigquery/Cargo.toml).
[^src-vertebra-mssql-cargo-toml]: `src/rs/vertebra-mssql/Cargo.toml` — Rust crate manifest (src/rs/vertebra-mssql/Cargo.toml).
[^src-vertebra-oracle-cargo-toml]: `src/rs/vertebra-oracle/Cargo.toml` — Rust crate manifest (src/rs/vertebra-oracle/Cargo.toml).
[^src-vertebra-spanner-cargo-toml]: `src/rs/vertebra-spanner/Cargo.toml` — Rust crate manifest (src/rs/vertebra-spanner/Cargo.toml).
[^src-vertebra-databricks-cargo-toml]: `src/rs/vertebra-databricks/Cargo.toml` — Rust crate manifest (src/rs/vertebra-databricks/Cargo.toml).
[^src-vertebra-db2-cargo-toml]: `src/rs/vertebra-db2/Cargo.toml` — Rust crate manifest (src/rs/vertebra-db2/Cargo.toml).
[^src-vertebra-duckdb-cargo-toml]: `src/rs/vertebra-duckdb/Cargo.toml` — Rust crate manifest (src/rs/vertebra-duckdb/Cargo.toml).
[^src-vertebra-mongodb-cargo-toml]: `src/rs/vertebra-mongodb/Cargo.toml` — Rust crate manifest (src/rs/vertebra-mongodb/Cargo.toml).
[^src-vertebra-postgres-cargo-toml]: `src/rs/vertebra-postgres/Cargo.toml` — Rust crate manifest (src/rs/vertebra-postgres/Cargo.toml).
[^src-vertebra-sqlite-cargo-toml]: `src/rs/vertebra-sqlite/Cargo.toml` — Rust crate manifest (src/rs/vertebra-sqlite/Cargo.toml).
[^src-vertebra-redis-cargo-toml]: `src/rs/vertebra-redis/Cargo.toml` — Rust crate manifest (src/rs/vertebra-redis/Cargo.toml).
[^src-vertebra-valkey-cargo-toml]: `src/rs/vertebra-valkey/Cargo.toml` — Rust crate manifest (src/rs/vertebra-valkey/Cargo.toml).
[^src-vertebra-sybase-cargo-toml]: `src/rs/vertebra-sybase/Cargo.toml` — Rust crate manifest (src/rs/vertebra-sybase/Cargo.toml).
[^src-vertebra-resp-cargo-toml]: `src/rs/vertebra-resp/Cargo.toml` — Rust crate manifest (src/rs/vertebra-resp/Cargo.toml).
[^src-vertebra-test-support-cargo-toml]: `src/rs/vertebra-test-support/Cargo.toml` — Rust crate manifest (src/rs/vertebra-test-support/Cargo.toml).
[^src-package-json]: `src/ts/vertebra-client/package.json` — TypeScript package manifest (src/ts/vertebra-client/package.json).
[^src-tsup-config-ts]: `src/ts/vertebra-client/tsup.config.ts` — TypeScript client module (src/ts/vertebra-client/tsup.config.ts).
[^src-cli-init-py]: `src/py/vertebra/cli/__init__.py` — Python implementation module (src/py/vertebra/cli/__init__.py).
[^src-ci-yml]: `.github/workflows/ci.yml` — GitHub Actions workflow (ci.yml).
[^src-makefile]: `Makefile` — Canonical polyglot build, test, lint, docs, and benchmark targets.
[^build-profile]: `src/rs/Cargo.toml` — Rust release profile.
[^bundle-build]: `src/ts/vertebra-client/tsup.config.ts` — ESM build settings.
[^bundle-entry]: `src/ts/vertebra-client/src/index.ts` — Public SDK exports.
