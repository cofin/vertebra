# Chapters: Pre-Release Debt Cleanup

Chapter catalog for [Pre-Release Debt Cleanup Across Python, Rust, and TypeScript](../spec.md).

* [ch01 — Server Dispatch, CLI, Build, and Utilities](ch01-server-runtime/spec.md) — [completed] Reviewed at `70fdff55` (`18` completed, `1` deferred `t14`); cleaned server dispatch/worker/adapters/utils/telemetry/CLI/build and split `_dispatch.py` into 5 modules.
* [ch02 — Framework Package](ch02-framework/spec.md) — [in_progress] All 18 tasks implemented (`b9e73c65`); awaiting independent chapter review stamp.
* [ch03 — Broker, Drivers, Dialers, Cache, and Storage](ch03-data-plane/spec.md) — [planned] Cleans `src/py/vertebra/{cache,storage}/`, `db/{driver,dialer,dbapi}/`, `db/*.py`, `extensions/{broker,sqlalchemy,alchemy}/` (28 tasks: 28 pending); runs after `ch01:t20` baseline; depends on no chapter.
* [ch04 — Database Adapters](ch04-db-adapters/spec.md) — [planned] Cleans `src/py/vertebra/db/adapters/` (34 tasks: 34 pending); depends on `ch03-data-plane`.
* [ch05 — SQLSpec Extension](ch05-sqlspec/spec.md) — [planned] Cleans `src/py/vertebra/extensions/sqlspec/` (33 tasks: 32 pending, 1 deferred); depends on `ch03-data-plane`, `ch04-db-adapters`.
* [ch06 — Host-Framework Extensions](ch06-host-frameworks/spec.md) — [planned] Cleans `src/py/vertebra/extensions/{litestar,django,flask,fastapi,starlette,_web,grpc,apex}/` (22 tasks: 21 pending, 1 deferred); depends on `ch01-server-runtime`, `ch02-framework`.
* [ch07 — Agent and Embeddings](ch07-agent/spec.md) — [planned] Cleans `src/py/vertebra/{agent,embeddings}/` (23 tasks: 21 pending, 2 deferred); runs after `ch01:t20` baseline; depends on no chapter.
* [ch08 — Rust Runtime Crates](ch08-rust-runtime/spec.md) — [completed] Reviewed at `998b311b` (`25` completed); cleaned dead pub items, collapsed wrappers, shared `util`/`sigv4`, decomposed `dispatch_request_inner`, split 6 oversize Rust files, applied PA-21/22/23/36, and exposed native `RateLimiter` introspection.
* [ch09 — Rust Driver Crates](ch09-rust-drivers/spec.md) — [planned] Cleans `src/rs/vertebra-{postgres,oracle,mysql,spanner,db,resp,mssql,bigquery,sqlite,duckdb,valkey,redis}/` (34 tasks: 34 pending); depends on `ch08-rust-runtime`.
* [ch10 — Database and Extension Tests](ch10-tests-data/spec.md) — [planned] Cleans `src/py/tests/unit/{db,extensions}/` (30 tasks: 30 pending); depends on `ch03-data-plane`, `ch04-db-adapters`, `ch05-sqlspec`, `ch06-host-frameworks`.
* [ch11 — Core, Agent, and Integration Tests](ch11-tests-core/spec.md) — [planned] Cleans all other directories under `src/py/tests/` (22 tasks: 22 pending); depends on `ch01-server-runtime`, `ch02-framework`, `ch07-agent`, `ch08-rust-runtime`, `ch10-tests-data`.
* [ch12 — TypeScript Client, Tools, and Lint Enforcement](ch12-tooling-enforcement/spec.md) — [planned] Cleans `src/ts/vertebra-client/`, `tools/`, `Makefile`, `pyproject.toml`, `.github/workflows/` (29 tasks: 28 pending, 1 deferred); depends on `ch01-server-runtime`, `ch02-framework`, `ch03-data-plane`, `ch04-db-adapters`, `ch05-sqlspec`, `ch06-host-frameworks`, `ch07-agent`, `ch08-rust-runtime`, `ch09-rust-drivers`, `ch10-tests-data`, `ch11-tests-core`.
