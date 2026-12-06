# Chapters: Pre-Release Debt Cleanup

Chapter catalog for [Pre-Release Debt Cleanup Across Python, Rust, and TypeScript](../spec.md).

* [ch01 — Server Dispatch, CLI, Build, and Utilities](ch01-server-runtime/spec.md) — [planned] Cleans `src/py/vertebra/{server,supervisor,cli,build,utils,telemetry,wasm}/` and root modules; depends on no chapter.
* [ch02 — Framework Package](ch02-framework/spec.md) — [planned] Cleans `src/py/vertebra/framework/`; depends on `ch01-server-runtime`.
* [ch03 — Broker, Drivers, Dialers, Cache, and Storage](ch03-data-plane/spec.md) — [planned] Cleans `src/py/vertebra/{cache,storage}/`, `db/{driver,dialer,dbapi}/`, `db/*.py`, `extensions/{broker,sqlalchemy,alchemy}/`; depends on no chapter.
* [ch04 — Database Adapters](ch04-db-adapters/spec.md) — [planned] Cleans `src/py/vertebra/db/adapters/`; depends on `ch03-data-plane`.
* [ch05 — SQLSpec Extension](ch05-sqlspec/spec.md) — [planned] Cleans `src/py/vertebra/extensions/sqlspec/`; depends on `ch03-data-plane`, `ch04-db-adapters`.
* [ch06 — Host-Framework Extensions](ch06-host-frameworks/spec.md) — [planned] Cleans `src/py/vertebra/extensions/{litestar,django,flask,fastapi,starlette,_web,grpc,apex}/`; depends on `ch01-server-runtime`, `ch02-framework`.
* [ch07 — Agent and Embeddings](ch07-agent/spec.md) — [planned] Cleans `src/py/vertebra/{agent,embeddings}/`; depends on no chapter.
* [ch08 — Rust Runtime Crates](ch08-rust-runtime/spec.md) — [planned] Cleans `src/rs/vertebra-{core,http,py,bundler,storage}/`; depends on no chapter.
* [ch09 — Rust Driver Crates](ch09-rust-drivers/spec.md) — [planned] Cleans `src/rs/vertebra-{postgres,oracle,mysql,spanner,db,resp,mssql,bigquery,sqlite,duckdb,valkey,redis}/`; depends on no chapter.
* [ch10 — Database and Extension Tests](ch10-tests-data/spec.md) — [planned] Cleans `src/py/tests/unit/{db,extensions}/`; depends on `ch03-data-plane`, `ch04-db-adapters`, `ch05-sqlspec`, `ch06-host-frameworks`.
* [ch11 — Core, Agent, and Integration Tests](ch11-tests-core/spec.md) — [planned] Cleans all other directories under `src/py/tests/`; depends on `ch01-server-runtime`, `ch02-framework`, `ch07-agent`, `ch08-rust-runtime`, `ch10-tests-data`.
* [ch12 — TypeScript Client, Tools, and Lint Enforcement](ch12-tooling-enforcement/spec.md) — [planned] Cleans `src/ts/vertebra-client/`, `tools/`, `Makefile`, `pyproject.toml`, `.github/workflows/`; depends on `ch01-server-runtime`, `ch02-framework`, `ch03-data-plane`, `ch04-db-adapters`, `ch05-sqlspec`, `ch06-host-frameworks`, `ch07-agent`, `ch08-rust-runtime`, `ch09-rust-drivers`, `ch10-tests-data`, `ch11-tests-core`.
