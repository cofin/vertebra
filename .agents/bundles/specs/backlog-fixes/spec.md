---
type: Spec
flow_id: backlog-fixes
kind: Spec
parent_prd: null
title: "Backlog Fixes Stacked PR Suite"
description: "Resolve 112 open backlog issues across 12 stacked chapter PRs covering CLI/logging, agent protocols, build/codegen/gRPC/APEX, database drivers, cloud credentials/TLS, queues/broker/cache/pubsub, SQLSpec/SQLAlchemy/host extensions, framework/server/security/storage, TypeScript client, and core/server wheel packaging plus OKF knowledge accuracy."
status: draft
state: active
has_chapters: true
chapters:
  - ch01-cli-and-logging
  - ch02-agent-protocols
  - ch03-build-codegen-grpc-apex
  - ch04-postgres-and-oracle
  - ch05-duckdb-sqlite-bigquery-spanner-databricks
  - ch06-mssql-db2-sybase-mongodb-datafusion
  - ch07-redis-valkey-cloud-tls-driver-api
  - ch08-queues-broker-shm-cache-pubsub
  - ch09-sqlspec-sqlalchemy-host-extensions
  - ch10-framework-server-security-storage
  - ch11-typescript-client
  - ch12-packaging-and-docs
current_chapter: ch10-framework-server-security-storage
current_task: ch10:t01
planning_quality: standard
planning_degraded_reason: null
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
last_reviewed_commit: null
created_at: "2026-12-15T21:55:51Z"
tags:
  - backlog
  - bugfix
  - drivers
  - protocols
  - packaging
  - okf-docs
sources:
  - id: workflow
    resource: repo:.agents/bundles/knowledge/workflow.md
    title: "Project Workflow, Verification Commands, and Polyglot Rules"
  - id: cli-logging
    resource: repo:src/py/vertebra/cli/logging_setup.py::StructuredFormatter
    title: "CLI logging setup and structured/JSON formatters"
  - id: telemetry-logger
    resource: repo:src/py/vertebra/telemetry/logger.py::LoggingConfig
    title: "Telemetry logging configuration and native handler sink"
  - id: agent-workflow
    resource: repo:src/py/vertebra/agent/workflow.py::WorkflowEngine
    title: "Agent workflow engine, plan runs, and checkpoint stores"
  - id: grpc-registry
    resource: repo:src/py/vertebra/extensions/grpc/registry.py::GrpcServiceRegistry
    title: "gRPC service registry, compression, and protobuf dispatch"
  - id: apex-bridge
    resource: repo:src/py/vertebra/extensions/apex/bridge.py::ApexIslandRegistry
    title: "Oracle APEX offline sync and ORDS island bridge"
  - id: pg-driver
    resource: repo:src/py/vertebra/db/adapters/postgres/driver.py::AsyncPostgreSQLDriver
    title: "Native PostgreSQL sync and async drivers"
  - id: spanner-driver
    resource: repo:src/py/vertebra/db/adapters/spanner/driver.py::AsyncSpannerDriver
    title: "Native Spanner driver and transaction seams"
  - id: mssql-driver
    resource: repo:src/py/vertebra/db/adapters/mssql/driver.py::AsyncMSSQLDriver
    title: "Native SQL Server driver and Entra token cursor"
  - id: db-common
    resource: repo:src/py/vertebra/db/driver/_common.py::CommonDriverMixin
    title: "Shared database driver mixin and configuration base"
  - id: rust-tls-profile
    resource: repo:src/rs/vertebra-db/src/connection.rs::TlsProfile
    title: "Shared Rust TLS profile and transport validation"
  - id: cloud-gcp
    resource: repo:src/py/vertebra/db/cloud/gcp.py::AsyncCloudSQLDialer
    title: "Google Cloud credential federation and Cloud SQL/AlloyDB dialers"
  - id: queues-base
    resource: repo:src/py/vertebra/framework/queues/base.py::QueueBackend
    title: "Queue backend protocol, task envelopes, and cancellation contracts"
  - id: broker-transport
    resource: repo:src/py/vertebra/extensions/broker/transport.py::AsyncBrokerTransport
    title: "SHM database broker transport and lease management"
  - id: sqlspec-proxy
    resource: repo:src/py/vertebra/extensions/sqlspec/plugin.py::ProxyAsyncConfig
    title: "SQLSpec SHM broker proxy configs and native plugin seams"
  - id: framework-plugins
    resource: repo:src/py/vertebra/framework/plugins.py::PluginRegistry
    title: "Framework plugin registry and multi-app lifecycle seams"
  - id: storage-async
    resource: repo:src/py/vertebra/storage/_async.py::AsyncObjectStore
    title: "Async object storage client and multipart/range operations"
  - id: ts-http-client
    resource: repo:src/ts/vertebra-client/src/client/client.ts::HttpClient
    title: "TypeScript SDK HttpClient, SSE, WebSocket, and framework adapters"
  - id: core-pyproject
    resource: repo:pyproject.toml
    title: "vertebra-core package metadata, entry points, and Maturin wheel rules"
  - id: server-pyproject
    resource: repo:src/rs/vertebra-http/pyproject.toml
    title: "vertebra-server package metadata, entry points, and Maturin wheel rules"
  - id: wheel-verify
    resource: repo:tools/scripts/_wheel_verify.py::verify_slim_core_wheel
    title: "Isolated core and server wheel payload and dependency verifier"
  - id: import-boundaries
    resource: repo:src/py/tests/unit/test_import_boundaries.py::test_top_level_packages_do_not_import_upward
    title: "Static and subprocess package layer import boundary tests"
---

# Backlog Fixes Stacked PR Suite

<!-- truth: start -->
- Resolves 112 open backlog issues (`#436`–`#549` excluding `#524`, `#530`, `#531`, plus `#552`) as a 12-PR stacked sequence, one PR per chapter (`ch01`–`ch12`).
- Every chapter creates one task per GitHub issue (splitting only when an issue exceeds ~300 LOC or spans distinct engines), anchored to verified code paths; issues already satisfied in source become a test task plus a note to close the issue.
- Chapters that share files or lower-layer contracts are ordered via `depends_on_chapters` (`ch05 -> ch06 -> ch07 -> ch08 -> ch09`, `ch01 -> ch09` for `docs/reference/cli.md`, `ch07+ch08 -> ch10`, and `ch01..ch11 -> ch12`) so parallel work never edits the same file.
- Shared documentation (`CHANGELOG.md`, `AGENTS.md`, and every OKF limitation chapter under `.agents/bundles/knowledge/`) is updated exclusively in `ch12-packaging-and-docs` (`#529`); `docs/reference/cli.md` is updated by `ch01:t08` -> `ch09:t09` and is not duplicated in `ch12`.
- Issue `#552` moves framework-free data extensions (`sqlalchemy`, `sqlspec`, `alchemy` core modules, and `broker` core modules) into `vertebra-core` while retaining framework-coupled modules (`extensions/alchemy/{native,providers,exceptions}.py`, `extensions/sqlspec/{native,store}.py`, `extensions/sqlalchemy/store.py`, `extensions/broker/plugin.py`, and host/protocol extensions) in `vertebra-server` with separate entry points and zero shared wheel files.
- Tests live in existing canonical test modules (`@pytest.mark.parametrize`, zero `test_*remediation*.py` files, zero inline `#` comments in Python). Paths needing live cloud services receive unit tests plus a limitations note, and `ch07` marks `#486` and `#538` as `Refs` because pinned BigQuery/Spanner gRPC crates lack custom TLS hooks.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Scope

`cofin/vertebra` tracks 112 open small and medium backlog issues across 12 areas (`#436`–`#549` excluding `#524`, `#530`, `#531`, plus `#552`). These span CLI/logging, agent protocols, build/codegen/gRPC/APEX, database drivers, cloud credentials/TLS, queues/broker/cache/pubsub, SQLSpec/SQLAlchemy/host extensions, framework/server/security/storage, the TypeScript client, and wheel packaging/docs.

Delivering all 112 issues in a single branch creates unreviewable diffs. Delivering 12 uncoordinated branches creates merge conflicts across `extensions/sqlspec/`, `db/adapters/`, `db/driver/`, `storage/`, `pyproject.toml`, and OKF limitation chapters. This specification coordinates 12 stacked chapters (`ch01` through `ch12`), each targeting one pull request with explicit file-boundary dependencies and per-issue traceability.

### 1.2 Chapter Planning & Verification Baseline

- Chapter planners read each GitHub issue via `gh issue view --repo cofin/vertebra <num>` and inspect live source before finalizing task worksheets; if current code already satisfies an issue, the task writes an observable test in the canonical test file and records a note to close the issue.
- Python code omits `from __future__ import annotations`, uses PEP 585/604/695 types, avoids inline `#` comments (using Google-style docstrings instead), and runs quiet verification (`uv run --no-sync ruff check ...`, `uv run --no-sync mypy ...`, `uv run --no-sync pytest ... -q --tb=short`)[^workflow].
- Rust edits rebuild touched PyO3 extensions (`make dev-ext EXT=<name>` or `make dev`) before running `pytest` or `stubtest`[^workflow].
- TypeScript edits under `src/ts/vertebra-client/` rebuild `src/py/vertebra/server/_js/bundle/` via `make ts-build` and verify via `make lint-ts && make ts-test`[^workflow].

### 1.3 Subsystem Seam Summary

| Chapter | Primary Subsystem Seams | Canonical Test & Verification Targets |
| --- | --- | --- |
| `ch01-cli-and-logging` | `cli/`, `telemetry/logger.py`[^cli-logging][^telemetry-logger] | `src/py/tests/unit/cli/`, `src/py/tests/unit/telemetry/` |
| `ch02-agent-protocols` | `agent/{acp,mcp,a2a,providers,ui,workflow.py}`[^agent-workflow] | `src/py/tests/unit/agent/` |
| `ch03-build-codegen-grpc-apex` | `build/`, `extensions/grpc/`, `extensions/apex/`[^grpc-registry][^apex-bridge] | `src/py/tests/unit/build/`, `src/py/tests/unit/codegen/`, `src/py/tests/unit/extensions/` |
| `ch04-postgres-and-oracle` | `db/adapters/{postgres,oracle}/`, `src/rs/vertebra-{postgres,oracle}/`, `extensions/sqlspec/{adapters/postgres,events.py}`[^pg-driver] | `make postgres-test`, `make oracle-test`, `src/py/tests/unit/db/` |
| `ch05-duckdb-sqlite-bigquery-spanner-databricks` | `db/adapters/{duckdb,sqlite,bigquery,spanner,databricks}/`, `db/dbapi/`, `src/rs/vertebra-{duckdb,sqlite,bigquery,spanner,databricks}/`, `extensions/sqlspec/adapters/spanner/`[^spanner-driver] | `make duckdb-test`, `make sqlite-test`, `make databricks-test`, `src/py/tests/unit/db/` |
| `ch06-mssql-db2-sybase-mongodb-datafusion` | `db/adapters/{mssql,db2,sybase,mongodb,datafusion}/`, `src/rs/vertebra-{mssql,db2,sybase,mongodb,databricks}/`[^mssql-driver] | `make mssql-test`, `make db2-test`, `make sybase-test`, `make mongodb-test` |
| `ch07-redis-valkey-cloud-tls-driver-api` | `db/cloud/`, `db/driver/`, `db/adapters/{redis,valkey}/`, `src/rs/vertebra-{db,redis,valkey,resp}/`, `storage/` TLS[^db-common][^rust-tls-profile][^cloud-gcp] | `make redis-test`, `make valkey-test`, `src/py/tests/unit/db/` |
| `ch08-queues-broker-shm-cache-pubsub` | `framework/queues/`, `extensions/broker/`, `cache/`, `src/rs/vertebra-core/` pubsub[^queues-base][^broker-transport] | `src/py/tests/unit/framework/`, `src/py/tests/unit/cache/`, `src/py/tests/unit/extensions/` |
| `ch09-sqlspec-sqlalchemy-host-extensions` | `extensions/{sqlspec,sqlalchemy,fastapi,starlette,flask,litestar,django}/`, `framework/email/`[^sqlspec-proxy] | `src/py/tests/unit/extensions/`, `src/py/tests/unit/framework/` |
| `ch10-framework-server-security-storage` | `framework/{security,plugins,stores,routing}/`, `server/`, `storage/`[^framework-plugins][^storage-async] | `src/py/tests/unit/framework/`, `src/py/tests/unit/server/`, `src/py/tests/unit/storage/` |
| `ch11-typescript-client` | `src/ts/vertebra-client/src/`, `src/py/vertebra/server/_js/bundle/`[^ts-http-client] | `make lint-ts && make ts-test` |
| `ch12-packaging-and-docs` | `pyproject.toml`, `src/rs/vertebra-http/pyproject.toml`, `tools/scripts/{_wheel_verify,verify_wheels}.py`, `test_import_boundaries.py`, `.agents/bundles/knowledge/**`, `AGENTS.md`, `CHANGELOG.md`[^core-pyproject][^server-pyproject][^wheel-verify][^import-boundaries] | `make core-wheel-check`, `make server-wheel-check`, `test_import_boundaries.py`, `bb validate --okf --strict` |

## 2. Requirements, Concrete Contracts & Architecture

### Requirements (`R1`..`R12`)

- **`R1` (`ch01-cli-and-logging`, issues `#436`–`#441`)**: Preserve user `extra=` fields in `StructuredFormatter` and `JsonFormatter`[^cli-logging]. Parse and validate logging settings from `pyproject.toml`, environment variables, and CLI flags, and honor `log_format`, existing handlers, and root logger level[^telemetry-logger]. Emit well-formed records from workers and native handlers, standardize startup summaries and exit codes, and close logging test/doc gaps.
- **`R2` (`ch02-agent-protocols`, issues `#442`–`#449`, `#543`–`#545`)**: Attach stdio MCP servers to ACP sessions and share Streamable HTTP ACP sessions across workers. Persist `OAuthProxy` clients, codes, and tokens in shared stores with client credentials grant support, default MRTR continuation to shared/layered cache stores, and enable SSE fan-out on ASGI-host mounts and non-Redis stores. Enforce atomic reservation claims on object-store backends and expose A2A `enable_rest`. Close provider clients in runtime while fixing GoogleGenAI/Bedrock auth, replay keys, and per-request controls. Unify A2UI catalog IDs and `html_fallback` JSON Pointer rendering, and enforce `WorkflowEngine` timeouts, concurrency, `cancel_plan`, durable confirmations, and SQLite checkpoint locking[^agent-workflow].
- **`R3` (`ch03-build-codegen-grpc-apex`, issues `#451`, `#452`, `#463`, `#546`–`#548`)**: Fix `tsgo` checksums and the `win32-arm64` entry, and set `NODE_PATH` for native assets, typecheck, and test. Add a built-in ORDS REST transport. Emit OpenAPI 3.1 numeric bounds, fix Zod regex escaping, lock `ProcedureRegistry` reads, and support nested Protobuf blocks. Wire gRPC LPM compression, `grpc-timeout` deadlines, `grpc-status-details-bin`, and `INTERNAL` redaction[^grpc-registry], and persist `ApexOfflineSyncEngine` mutations to Oracle with handoff roles/`workspace_id` and empty-token guards[^apex-bridge].
- **`R4` (`ch04-postgres-and-oracle`, issues `#453`–`#462`)**: Pass `timeout` and `parameter_oids` through PostgreSQL `execute_many`[^pg-driver], manage `replication slot` and publication DDL, and close Arrow/PGCOPY conversion gaps. Wire query cancellation for pooled queries without retiring sockets, fix LISTEN readiness, reset detection, cursor leases, and token cache clock issues, and add `DISCARD ALL` reset support for Postgres SQLSpec pools. Fix Oracle session ordering, out-binds, release rollback, and cancel flags, support 3DES PKCS#12 SEPS wallets, add sessionless transactions and priority, and implement transactional Oracle AQ `ack()`/`nack()`.
- **`R5` (`ch05-duckdb-sqlite-bigquery-spanner-databricks`, issues `#464`–`#472`, `#480`, `#541`)**: Fix DuckDB `TIMESTAMP`/`UUID` result types, `httpfs` auth retry, and bound point select performance; fix SQLite shared in-memory databases, Arrow schema hints, and rows from cancelled fetches. Add DB-API transactions on BigQuery, Spanner, and Databricks, plus BigQuery `create_session`, tenant settings in session mode, `pipeline()`, polling backoff, and lossy codec fixes. Add Spanner `lazy_begin` cursors, native async SQLSpec driver, Spangres `OPTIONS` rejection, `pipeline()`, and CTE DML classification[^spanner-driver], plus Databricks `pipeline()` and `load_from_arrow`.
- **`R6` (`ch06-mssql-db2-sybase-mongodb-datafusion`, issues `#473`, `#474`, `#478`, `#479`, `#481`–`#483`, `#542`)**: Fix MSSQL TDS reset flag, `nextset()` buffering, `ca_pem` input, Entra parameters, tenant enforcement, and vector distance[^mssql-driver]. Add Db2 `pipeline()`, cancel, and LOB wiring; add Sybase `pipeline()`, `load_from_arrow`, and pooling without plaintext retry. Refresh Databricks Thrift Cloud Fetch URLs without i32 cast panics (coordinating after `ch05`), add MongoDB `pipeline()` and GSSAPI authentication, and support remote and object-store sources in DataFusion.
- **`R7` (`ch07-redis-valkey-cloud-tls-driver-api`, issues `#450`, `#476`, `#477`, `#484`–`#487`, `#538`–`#540`; `#486` and `#538` marked `Refs`)**: Add Google Cloud federation certificate sources and non-`aws1` environments[^cloud-gcp], AWS `credential_process`/SSO/`source_profile` chains, and cloud credential fixes. Propagate `TlsProfile` (`SECP384R1MLKEM1024`, `ca_pem`, `tls_profile`) across BigQuery REST, Spanner REST/config, storage, HTTPS clients, and Postgres channel binding[^rust-tls-profile], recording the pinned upstream BigQuery (`=0.19.0`) and Spanner (`=0.34.8-preview` / `tonic 0.14`) gRPC TLS gaps in `ch12`. Support native cursors as sync/async context managers[^db-common], align `QueryCancelled`/Postgres `Protocol` transience, Postgres broker `sslmode` defaults, and MongoDB `socket_timeout_ms`, and wire Redis Sentinel credentials, shared RESP3 pub/sub socket, RESP2 tracking, and `RespConfig` limits/forwarding.
- **`R8` (`ch08-queues-broker-shm-cache-pubsub`, issues `#475`, `#488`–`#499`, `#511`, `#512`, `#549`)**: Add MySQL/MariaDB, SQL Server, DuckDB, and MongoDB queue backends, persist job `metadata`, and support cancel requests across every queue store. Fix sync enqueue on async-only backends and add `SharedQueue` capacity/spill[^queues-base]. Load Db2 and Sybase broker engine capsules, add configurable pool partitions, tracked segments, and multi-URL routing, and verify DBRPC lease index/generation, `DBRPCOp.CLOSE`, `BrokerPlugin` shutdown, and worker reclaim counters[^broker-transport]. Follow SHM invalidation rings in Python cache stores, extend cache codec types, support SHM `pubsub_publish` payloads above 256 bytes, and split the queue test doubles module.
- **`R9` (`ch09-sqlspec-sqlalchemy-host-extensions`, issues `#500`–`#510`)**: Add read routing and replica pool keys in the native SQLSpec plugin, and enforce proxy vs native result, metadata, and exception parity[^sqlspec-proxy]. Eliminate per-call config lambdas and Spanner session churn while bumping `sqlspec>=0.76.2`, and fix SQLAlchemy SQLite `AUTOCOMMIT` and `PgVector` dimensions. Add FastAPI fast paths, security dependencies, and custom handlers, re-finalize Starlette in `init_app`, and integrate Flask CLI. Support Litestar custom core-schema returns and generic controllers, add Django storage `path()`/file times and bound `_SHARED_RESULTS`, and add SES attachments/raw MIME plus missing email transports.
- **`R10` (`ch10-framework-server-security-storage`, issues `#513`–`#523`, `#525`–`#528`)**: Share default rate-limit buckets, fix CSRF token expiry and session binding, enforce atomic session index writes and WebSocket session rechecks, and isolate or refcount multi-app plugins and stores[^framework-plugins]. Support `Range` requests in the Python static fallback, fire `before_send` and telemetry spans across streaming, tuple, Arrow, and storage results, and stream cleanly through middleware. Fix mount/plugin registration, guard, error-path, and task-context edge cases, and add a heap profile endpoint plus custom path parameter types. Add configurable storage timeouts, atomic rename, create-only multipart, presigned GCS CMEK headers, and ranged reads with `expected_sha256`[^storage-async].
- **`R11` (`ch11-typescript-client`, issues `#532`–`#537`)**: Fix `HttpClient` header preservation, case-insensitive `GET`/`HEAD`, zero timeout, `Retry-After` cap, and lifecycle cleanup[^ts-http-client]. Fix SSE `id`/`retry` fields, fragment-safe URLs, and WebSocket error/close hooks, plus `ApexOfflineOutbox` float64 HLC precision overflow and `LiveStateClient` action/delete gaps. Fix `AgentStreamClient` error checks, A2UI protocol-relative URL sanitization, and WebMCP inline manifest header trust. Add `ACPClient` fs/terminal RPC handlers, `connectToken` origin guard, binary frames, and Streamable HTTP transport, and fix HTMX cleanup, Vite manifest recovery, Arrow streaming decode, and framework adapter reactivity/`AbortSignal`.
- **`R12` (`ch12-packaging-and-docs`, issues `#529`, `#552`)**:
  - **Wheel split (`#552`)**: Ship framework-free data modules (`vertebra.extensions.sqlalchemy` excluding `store.py`, `vertebra.extensions.sqlspec` excluding `native.py` and `store.py`, `vertebra.extensions.alchemy` excluding `native.py`, `providers.py`, and `exceptions.py`, and `vertebra.extensions.broker` excluding `plugin.py`) in `vertebra-core` (`pyproject.toml`)[^core-pyproject]. Keep `extensions/alchemy/{native,providers,exceptions}.py`, `extensions/sqlspec/{native,store}.py`, `extensions/sqlalchemy/store.py`, `extensions/broker/plugin.py`, and the host/protocol extensions in `vertebra-server` (`src/rs/vertebra-http/pyproject.toml`)[^server-pyproject].
  - **Entry points & isolation (`#552`)**: Move `sqlalchemy.dialects` entry points to `pyproject.toml` (`vertebra-core`), and keep `vertebra.cli.*`, `vertebra.agent.host_adapters`, and `vertebra.server.lifespan_hooks` in `src/rs/vertebra-http/pyproject.toml` (`vertebra-server`). Preserve all entry points in editable/dev installs, guarantee zero shared archive files between `vertebra-core` and `vertebra-server`, and verify `postgresql+vertebra://`, SQLSpec adapter configs, and `vertebra.extensions.broker` (without `BrokerPlugin`) import with only `vertebra-core` + driver wheel. Enforce zero `framework`/`server`/`cli`/`supervisor`/`agent`/`build`/`testing` imports in `vertebra-core` via `tools/scripts/_wheel_verify.py`, `tools/scripts/verify_wheels.py`, and `src/py/tests/unit/test_import_boundaries.py`[^wheel-verify][^import-boundaries].
  - **OKF & shared docs (`#529`)**: Update stale limitation claims under `.agents/bundles/knowledge/`, `AGENTS.md`, and `CHANGELOG.md`, and pass `bb validate --okf --strict`.

### Non-Goals

- Do not resolve `#524`, `#530`, or `#531` (already covered by open PRs).
- Do not create standalone `test_*remediation*.py` or `test_*audit*.py` files; all tests extend canonical existing test modules.
- Do not add runtime cloud credential mocks that bypass local unit contracts. Paths requiring live Google Cloud, AWS, Azure, Oracle, MSSQL, Db2, or Sybase servers receive offline unit tests and a limitations note in `ch12`.
- Do not edit shared docs (`CHANGELOG.md`, `AGENTS.md`, or `.agents/bundles/knowledge/**` limitation chapters) before `ch12`.

### Failure Modes & Invariants

- **Wheel file collisions or missing entry points (`#552`)**: Because `vertebra-core` and `vertebra-server` share the `vertebra.extensions` namespace, `include`/`exclude` globs in `pyproject.toml` and `src/rs/vertebra-http/pyproject.toml` must stay exact complements so `verify_server_wheel()` finds zero shared archive paths and `verify_slim_core_wheel()` rejects any import of `framework`/`server`/`cli`/`supervisor`/`agent`/`build`/`testing`[^core-pyproject][^server-pyproject][^wheel-verify].
- **Cross-PR merge conflicts**: Because `#458`, `#462`, `#470`, `#500`–`#503` all touch `extensions/sqlspec/`, `ch01:t08` and `ch09:t09` both update `docs/reference/cli.md`, `#542` touches Databricks alongside `ch05`, and `#486`/`#538`/`#539` touch Postgres/BigQuery/Spanner/MongoDB/storage alongside `ch04`–`ch06` and `ch10`, chapters enforce the `chapters/index.md` dependency edges.
- **Unverified live-service paths**: Cloud dialers, GSSAPI/Entra/SEPS auth, and external cloud DB features must degrade cleanly in unit suites using local fakes/protocol harnesses without requiring network access.

### Alternatives Considered

| Decision | Selected Shape | Alternatives Rejected | Trade-Off (Module Depth, Locality, Adapter Count) |
| --- | --- | --- | --- |
| PR & Chapter Structure | 12 stacked subsystem chapters with explicit file-boundary DAG (`ch05 -> ch06 -> ch07 -> ch08 -> ch09`, `ch01 -> ch09`, `ch07+ch08 -> ch10`, `ch01..ch11 -> ch12`) | (B) Single monolithic PR for all 112 issues; (C) 12 unlinked parallel PRs | **Depth:** high per-PR cohesion (`1` subsystem/PR); **Locality:** `0` cross-chapter merge conflicts across `extensions/sqlspec/`[^sqlspec-proxy], `docs/reference/cli.md`, `db/`, `storage/`, and `pyproject.toml`[^core-pyproject]; **Adapters:** `0` temporary shims, whereas (B) creates an unreviewable diff and (C) causes repeated rebase conflicts and stale docs. |
| Core vs Server Data Extension Split (`#552`) | Selective file-level `include`/`exclude` split in `pyproject.toml`[^core-pyproject] and `src/rs/vertebra-http/pyproject.toml`[^server-pyproject] with aligned `[project.entry-points]` | (B) Ship all `extensions/` in `vertebra-core` with lazy `ImportError` guards; (C) Add a 3rd `vertebra-data-extensions` wheel | **Depth:** high (`0` new wrapper packages); **Locality:** isolated to 2 wheel manifests plus `_wheel_verify.py`[^wheel-verify] and `test_import_boundaries.py`[^import-boundaries]; **Adapters:** `0` new wheels or runtime proxies, preserving editable dev installs and `_PACKAGE_LAYER_RANK`, whereas (B) leaks framework code into core and (C) adds a 19th package to release CI. |
| Cross-Driver Fixes (`ch04`–`ch09`) | Fix inside shared seams (`CommonDriverMixin`[^db-common], `TlsProfile`[^rust-tls-profile], `ProxyAsyncConfig`[^sqlspec-proxy]) before/alongside per-engine tasks | (B) Per-adapter duplicate TLS/cursor/proxy shims across 10+ engines; (C) Defer shared seam fixes until `ch09` | **Depth:** high (`1` canonical seam per cross-cutting invariant for `#486`, `#487`, `#501`, `#538`, `#539`); **Locality:** edits stay confined to the owning shared module; **Adapters:** `0` duplicated per-engine shims, preventing drift across drivers. |

## 3. Documentation & OKF Knowledge Plan

Checklist status: `[0/4 document groups planned]`

| Target | Planned Update | Owning Chapter |
| --- | --- | --- |
| `.agents/bundles/knowledge/domains/**` limitation chapters | Resolve stale claims (`#529`), record live-service-only test limits from `ch02`–`ch10`, and reflect `vertebra-core` data extension packaging (`#552`) | `ch12-packaging-and-docs` |
| `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` & `workflow.md` | Sync updated wheel checks and packaging boundaries (`#552`) | `ch12-packaging-and-docs` |
| `AGENTS.md` | Sync any updated verification commands or packaging invariants (`#529`, `#552`) | `ch12-packaging-and-docs` |
| `CHANGELOG.md` | Summarize resolved backlog issues across `ch01`–`ch12` | `ch12-packaging-and-docs` |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Chapter | Issue Coverage | Primary Verification |
| --- | --- | --- | --- |
| `R1` CLI & logging | `ch01-cli-and-logging` | `#436`–`#441` (6 issues) | `uv run --no-sync pytest src/py/tests/unit/cli/ src/py/tests/unit/telemetry/ -q --tb=short` |
| `R2` Agent protocols | `ch02-agent-protocols` | `#442`–`#449`, `#543`–`#545` (11 issues) | `uv run --no-sync pytest src/py/tests/unit/agent/ -q --tb=short` |
| `R3` Build, codegen, gRPC, APEX | `ch03-build-codegen-grpc-apex` | `#451`, `#452`, `#463`, `#546`–`#548` (6 issues) | `uv run --no-sync pytest src/py/tests/unit/build/ src/py/tests/unit/codegen/ src/py/tests/unit/extensions/ -k "grpc or apex" -q --tb=short` |
| `R4` Postgres & Oracle | `ch04-postgres-and-oracle` | `#453`–`#462` (10 issues) | `make postgres-test && make oracle-test` |
| `R5` DuckDB, SQLite, BigQuery, Spanner, Databricks | `ch05-duckdb-sqlite-bigquery-spanner-databricks` | `#464`–`#472`, `#480`, `#541` (11 issues) | `make duckdb-test && make sqlite-test && make databricks-test` |
| `R6` MSSQL, Db2, Sybase, MongoDB, DataFusion | `ch06-mssql-db2-sybase-mongodb-datafusion` | `#473`, `#474`, `#478`, `#479`, `#481`–`#483`, `#542` (8 issues) | `make mssql-test && make db2-test && make sybase-test && make mongodb-test` |
| `R7` Redis, Valkey, cloud credentials, TLS, driver API | `ch07-redis-valkey-cloud-tls-driver-api` | `#450`, `#476`, `#477`, `#484`–`#487`, `#538`–`#540` (10 issues; `#486` and `#538` `Refs`) | `make redis-test && make valkey-test && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db` |
| `R8` Queues, broker, SHM cache, pub/sub | `ch08-queues-broker-shm-cache-pubsub` | `#475`, `#488`–`#499`, `#511`, `#512`, `#549` (16 issues) | `uv run --no-sync pytest src/py/tests/unit/framework/queues/ src/py/tests/unit/cache/ src/py/tests/unit/extensions/test_broker*.py -q --tb=short` |
| `R9` SQLSpec, SQLAlchemy, host extensions | `ch09-sqlspec-sqlalchemy-host-extensions` | `#500`–`#510` (11 issues) | `uv run --no-sync pytest src/py/tests/unit/extensions/ -q --tb=short` |
| `R10` Framework, server, security, storage | `ch10-framework-server-security-storage` | `#513`–`#523`, `#525`–`#528` (15 issues) | `uv run --no-sync pytest src/py/tests/unit/framework/ src/py/tests/unit/server/ src/py/tests/unit/storage/ -q --tb=short` |
| `R11` TypeScript client | `ch11-typescript-client` | `#532`–`#537` (6 issues) | `make lint-ts && make ts-test` |
| `R12` Packaging (`#552`) & OKF/docs (`#529`) | `ch12-packaging-and-docs` | `#529`, `#552` (2 issues) | `make core-wheel-check && make server-wheel-check && uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py -q --tb=short && bb validate --okf --strict` |

## 5. Implementation Plan

### Chapters

- [x] [e6d18d3] `ch01-cli-and-logging` — CLI logging configuration, formatter `extra=` fields, worker/native records, exit codes, and logging tests/docs (`#436`–`#441`)
- [x] [e6d18d3] `ch02-agent-protocols` — ACP, MCP, A2A, providers, A2UI, and WorkflowEngine fixes and capabilities (`#442`–`#449`, `#543`–`#545`)
- [x] [e6d18d3] `ch03-build-codegen-grpc-apex` — Build tooling, codegen, gRPC compression/deadlines/errors, and Oracle APEX/ORDS fixes (`#451`, `#452`, `#463`, `#546`–`#548`)
- [x] [e6d18d3] `ch04-postgres-and-oracle` — PostgreSQL and Oracle native driver, pool reset, SEPS, sessionless TX, and AQ fixes (`#453`–`#462`)
- [x] [e6d18d3] `ch05-duckdb-sqlite-bigquery-spanner-databricks` — DuckDB, SQLite, BigQuery, Spanner, and Databricks driver/SQLSpec/DB-API features (`#464`–`#472`, `#480`, `#541`)
- [x] [e6d18d3] `ch06-mssql-db2-sybase-mongodb-datafusion` — SQL Server, Db2, Sybase, MongoDB, DataFusion, and Thrift Cloud Fetch fixes (`#473`, `#474`, `#478`, `#479`, `#481`–`#483`, `#542`)
- [x] [e6d18d3] `ch07-redis-valkey-cloud-tls-driver-api` — Redis, Valkey, Google Cloud/AWS credentials, `TlsProfile`, cursor context managers, and error transience (`#450`, `#476`, `#477`, `#484`–`#487`, `#538`–`#540`)
- [x] [e6d18d3] `ch08-queues-broker-shm-cache-pubsub` — Queue stores/backends, SHM broker capsules/routing/DBRPC, cache invalidation/codec, and SHM pub/sub (`#475`, `#488`–`#499`, `#511`, `#512`, `#549`)
- [x] [e6d18d3] `ch09-sqlspec-sqlalchemy-host-extensions` — SQLSpec routing/proxy parity/lambdas, SQLAlchemy dialects, FastAPI/Starlette/Flask/Litestar/Django extensions, and email (`#500`–`#510`)
- [ ] `ch10-framework-server-security-storage` — Security rate-limit/CSRF/session, multi-app plugins/stores, server streaming/middleware/guards/heap, routing, and storage (`#513`–`#523`, `#525`–`#528`)
- [x] [e6d18d3] `ch11-typescript-client` — `@vertebra/client` HTTP, SSE/WS, APEX/LiveState, AgentStream/A2UI/WebMCP, ACP, and HTMX/Vite/framework adapter fixes (`#532`–`#537`)
- [ ] `ch12-packaging-and-docs` — Move framework-free data extensions into `vertebra-core` (`#552`), update wheel/import boundary tests, sync limitation chapters (`#529`), and update shared docs

### Stacked PR & Verification Checkpoint

Each chapter lands as its own signed-commit PR stacked on its listed `depends_on_chapters`. Run the `< 60s` chapter-scoped Ruff/Mypy/Clippy/Vitest/pytest check after each chapter, and run `make lint-all`, `make core-wheel-check`, `make server-wheel-check`, and `bb validate --okf --strict` at `ch12`.

## 6. Current State & Remaining Plan Snapshot

Root specification `backlog-fixes`, the 12-chapter index, and all 12 chapter specifications and task worksheets (`ch01` through `ch12`) are planned (`status: draft`, `state: planned`, `plan_revision: 1`, `plan_commit: "468b320"`). Execution starts at `ch01-cli-and-logging` (`"ch01:t01"`).
