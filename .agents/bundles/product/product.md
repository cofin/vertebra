---
type: Guide
title: Vertebra Product Definition
description: Product purpose, runtime topologies, and the capabilities that exist in the Python, Rust, and TypeScript packages of the Vertebra application backbone.
status: stable
tags: [product, runtime, python, rust, typescript]
generated:
  by: flow/0.26.0
  at: "2026-11-04T04:33:00Z"
verified:
  - by: agent:bb-executor
    at: "2026-12-18T17:50:00Z"
    commit: "86a84d91b"
  - by: agent:bb-review
    at: "2026-12-18T01:15:00Z"
    commit: 59bad1dcc
  - by: agent:flow-docs
    at: '2026-12-13T15:48:03Z'
    commit: 30416beb
  - by: agent:flow-archive
    at: "2026-11-14T22:49:00Z"
    commit: ff9f78cb
  - by: agent:flow-executor
    at: "2026-11-14T01:18:00Z"
    commit: 7116ba13
  - by: agent:flow-executor
    at: "2026-11-13T06:06:00Z"
    commit: 05d88d00
sources:
  - id: src-vertebra-mysql-lib-rs
    resource: repo:src/rs/vertebra-mysql/src/lib.rs
    title: "Rust PyO3 extension module (vertebra.db.adapters.mysql._native)"
  - id: src-vertebra-bigquery-lib-rs
    resource: repo:src/rs/vertebra-bigquery/src/lib.rs
    title: "Rust PyO3 extension module (vertebra.db.adapters.bigquery._native)"
  - id: src-vertebra-mssql-lib-rs
    resource: repo:src/rs/vertebra-mssql/src/lib.rs
    title: "Rust PyO3 extension module (vertebra.db.adapters.mssql._native)"
  - id: src-vertebra-spanner-lib-rs
    resource: repo:src/rs/vertebra-spanner/src/lib.rs
    title: "Rust PyO3 extension module (vertebra.db.adapters.spanner._native)"
  - id: src-vertebra-duckdb-lib-rs
    resource: repo:src/rs/vertebra-duckdb/src/lib.rs
    title: "Rust PyO3 extension module (vertebra.db.adapters.duckdb._native)"
  - id: src-vertebra-oracle-lib-rs
    resource: repo:src/rs/vertebra-oracle/src/lib.rs
    title: "Rust PyO3 extension module (vertebra.db.adapters.oracle._native)"
  - id: src-vertebra-postgres-lib-rs
    resource: repo:src/rs/vertebra-postgres/src/lib.rs
    title: "Rust PyO3 extension module (vertebra.db.adapters.postgres._native)"
  - id: src-vertebra-sqlite-lib-rs
    resource: repo:src/rs/vertebra-sqlite/src/lib.rs
    title: "Rust PyO3 extension module (vertebra.db.adapters.sqlite._native)"
  - id: src-vertebra-redis-lib-rs
    resource: repo:src/rs/vertebra-redis/src/lib.rs
    title: "Rust PyO3 extension module (vertebra.db.adapters.redis._native)"
  - id: src-vertebra-databricks-lib-rs
    resource: repo:src/rs/vertebra-databricks/src/lib.rs
    title: "Rust PyO3 extension module (vertebra.db.adapters.databricks._native)"
  - id: src-vertebra-db2-lib-rs
    resource: repo:src/rs/vertebra-db2/src/lib.rs
    title: "Rust PyO3 extension module (vertebra.db.adapters.db2._native)"
  - id: src-vertebra-mongodb-lib-rs
    resource: repo:src/rs/vertebra-mongodb/src/lib.rs
    title: "Rust PyO3 extension module (vertebra.db.adapters.mongodb._native)"
  - id: src-vertebra-sybase-lib-rs
    resource: repo:src/rs/vertebra-sybase/src/lib.rs
    title: "Rust PyO3 extension module (vertebra.db.adapters.sybase._native)"
  - id: src-vertebra-valkey-lib-rs
    resource: repo:src/rs/vertebra-valkey/src/lib.rs
    title: "Rust PyO3 extension module (vertebra.db.adapters.valkey._native)"
  - id: src-tenant-rls-py
    resource: repo:src/py/vertebra/db/rls.py
    title: "Engine-neutral tenant configuration and ANSI predicates"
  - id: src-tenant-sqlspec-py
    resource: repo:src/py/vertebra/extensions/sqlspec/driver/base.py
    title: "Engine-owned session enforcement and unsupported-adapter refusal"
  - id: src-bigquery-tools-py
    resource: repo:src/py/vertebra/db/adapters/bigquery/tools.py
    title: "Adapter-owned BigQuery tool provider"
  - id: src-spanner-tools-py
    resource: repo:src/py/vertebra/db/adapters/spanner/tools.py
    title: "Adapter-owned Spanner tool provider"
  - id: src-agent-tools-py
    resource: repo:src/py/vertebra/agent/tools/__init__.py
    title: "Generic tool-provider bridge"
  - id: src-readme-md
    resource: repo:README.md
    title: "Repository overview and quickstart documentation"
  - id: src-pyproject-toml
    resource: repo:pyproject.toml
    title: "Python package metadata, dependencies, and tool configuration"
  - id: src-init-py
    resource: repo:src/py/vertebra/__init__.py
    title: "Python implementation module (src/py/vertebra/__init__.py)"
  - id: src-framework-init-py
    resource: repo:src/py/vertebra/framework/__init__.py
    title: "Python implementation module (src/py/vertebra/framework/__init__.py)"
  - id: src-storage-init-py
    resource: repo:src/py/vertebra/storage/__init__.py
    title: "Python implementation module (src/py/vertebra/storage/__init__.py)"
  - id: src-db-init-py
    resource: repo:src/py/vertebra/db/__init__.py
    title: "Python implementation module (src/py/vertebra/db/__init__.py)"
  - id: src-telemetry-init-py
    resource: repo:src/py/vertebra/telemetry/__init__.py
    title: "Python implementation module (src/py/vertebra/telemetry/__init__.py)"
  - id: src-server-platform-py
    resource: repo:src/py/vertebra/server/platform.py
    title: "Python implementation module (src/py/vertebra/server/platform.py)"
  - id: src-wasm-init-py
    resource: repo:src/py/vertebra/wasm/__init__.py
    title: "Python implementation module (src/py/vertebra/wasm/__init__.py)"
  - id: src-cli-init-py
    resource: repo:src/py/vertebra/cli/__init__.py
    title: "Python implementation module (src/py/vertebra/cli/__init__.py)"
  - id: src-cargo-toml
    resource: repo:src/rs/Cargo.toml
    title: "Rust crate manifest (src/rs/Cargo.toml)"
  - id: src-package-json
    resource: repo:src/ts/vertebra-client/package.json
    title: "TypeScript package manifest (src/ts/vertebra-client/package.json)"
  - id: src-src-index-ts
    resource: repo:src/ts/vertebra-client/src/index.ts
    title: "TypeScript client module (src/ts/vertebra-client/src/index.ts)"
---

# Vertebra Product Definition

## Project Purpose

Vertebra is a Rust-backed runtime and application framework for Python and TypeScript covering web APIs, gRPC, frontend bundling, background workers, and standalone binaries. Its Rust HTTP ingress and IPC core hosts Python handlers (native, ASGI, RSGI, and WSGI) either in-process or across shared-memory worker processes.

Around that runtime sit a Rust object-storage extension, database and cache drivers, telemetry, platform diagnostics, [live state synchronization](../knowledge/domains/framework/live-state.md), framework extensions, the `vtb` CLI, and the `@vertebra/client` TypeScript SDK.

[`vertebra/__init__.py`](../../../src/py/vertebra/__init__.py)[^src-init-py] and [`vertebra/framework/__init__.py`](../../../src/py/vertebra/framework/__init__.py)[^src-framework-init-py] declare PEP 810 `__lazy_modules__` alongside PEP 562 `__getattr__`, so `import vertebra` defers loading framework, server, and native extension modules until first attribute access across Python 3.12–3.15. CI targets Linux and macOS (with Windows SHM/IPC checks in `ci-full.yml`); `vertebra-core` carries a Windows named shared-memory, Named Pipe broker attach, and Win32 Event notifier module ([`platform/windows.rs`](../../../src/rs/vertebra-core/src/platform/windows.rs)).

## Core Product Capabilities

<!-- truth: start -->
- **Python Framework (`vertebra.framework`)**: [`Vertebra`](../../../src/py/vertebra/framework/app/core.py), [`Controller`](../../../src/py/vertebra/framework/routing/router.py), [`Router`](../../../src/py/vertebra/framework/routing/router.py), [`Procedure`](../../../src/py/vertebra/framework/routing/procedures.py), and hierarchical DI ([`di/`](../../../src/py/vertebra/framework/di/__init__.py)) with unified parameter compilation ([`params/`](../../../src/py/vertebra/framework/params/__init__.py)), opt-in `sync_to_thread` offloading, sub-app mounting, Inertia.js middleware ([`inertia/__init__.py`](../../../src/py/vertebra/framework/frontend/inertia/__init__.py)), SSR, OpenAPI/AsyncAPI portals, and 15 subdomain packages.
- **Agent Runtime, Workflows & Bots (`vertebra.agent`)**: [`AgentRuntime`](../../../src/py/vertebra/agent/runtime/core.py) with `RuntimeHook` pipelines, `FallbackModelProvider`, `BufferedSessionStore`, Decisions API classifiers (`GeminiDecisionsClassifier`, `OpenAIDecisionsClassifier`, `TypesafeDecisionsClassifier`, `LLMClassifier`), `ClassifierToolGate`, edges-first `Workflow` / `WorkflowEngine` graphs with `RequestInput` interrupts, `AgentArtifactService`, `LocalEnvironment`, Google Cloud hooks (`ModelArmorHook`, `GroundingHook`, `BigQueryAgentAnalytics`, `GCPAgentIdentityAuthProvider`), native chat bots (`SlackBotAdapter`, `DiscordBotAdapter`, `GoogleChatBotAdapter`, `BotRouter`), MCP 2026-07-28, A2A 1.0, ACP v1, A2UI v1.0, and `GeminiLiveBridge`.
- **Build, Codegen & Packaging (`vertebra.build`)**: [`BuildOrchestrator`](../../../src/py/vertebra/build/_orchestrator.py) and [`TypeExtractor`](../../../src/py/vertebra/build/codegen/_extractor.py) generate TypeScript, Zod, Valibot, OpenAPI, bidirectional Protobuf v3 ([`protobuf.py`](../../../src/py/vertebra/build/codegen/protobuf.py)), and typed procedure clients. `build/packaging/` produces standalone directories and self-extracting single-file executables (`vtb build --standalone|--onefile`), while `vertebra-server` wheels (`vertebra-core[server]`) bundle the relocatable `vertebra-server` binary, web framework, agent runtime, and CLI alongside the slim `vertebra-core` runtime/database base.
- **Multi-Protocol Execution**: Hosts native handlers (zero-copy `Request.body_view`, `decode_msgspec`, progressive streaming), ASGI 3.0 ([`AsgiRunner`](../../../src/py/vertebra/server/protocols/asgi/runner.py), [`asgi/`](../../../src/rs/vertebra-py/src/asgi/mod.rs)), RSGI 1.6 ([`RsgiAdapter`](../../../src/py/vertebra/server/protocols/rsgi/adapter.py), [`rsgi/scope.rs`](../../../src/rs/vertebra-py/src/rsgi/scope.rs)), and PEP 3333 WSGI ([`WsgiAdapter`](../../../src/py/vertebra/server/protocols/wsgi/adapter.py), [`wsgi/environ.rs`](../../../src/rs/vertebra-py/src/wsgi/environ.rs)) selected via `vtb run --interface`.
- **Runtime Topologies**: `vtb run --topology auto|embedded|shm` selects between in-process embedded execution and multi-process shared-memory workers:
  - **Embedded**: `vertebra-server` embeds CPython via `append_to_inittab!(pymodule_init)` in [`main.rs`](../../../src/rs/vertebra-http/src/main.rs), dispatches `InProcessRequest` batches over [`BatchBridge`](../../../src/rs/vertebra-core/src/bridge/mod.rs) to [`worker/runner.py`](../../../src/py/vertebra/server/worker/runner.py), and supervises `SO_REUSEPORT` worker processes on Unix when `workers > 1`.
  - **Shared Memory (`shm`)**: Auto-selected on GIL Python when `workers > 1` on POSIX and Windows (via POSIX `shm_open` or Windows named file mappings and Named Pipe broker attach); [`RingFactory`](../../../src/rs/vertebra-http/src/workers/factory.rs) spawns worker processes reading from [`MpmcRing`](../../../src/rs/vertebra-core/src/channel/mod.rs) and writing responses across [`TieredRingSet`](../../../src/rs/vertebra-core/src/transport/ring_pair.rs) buffers (`46 MiB/worker` default, `12 MiB/worker` compact) with temp-backed overflow fallback.
  - All 17 PyO3 extensions declare `#[pymodule(gil_used = false)]`. Embedded workers support multi-threaded pools on free-threaded Python 3.14t and 3.15t.
- **Native HTTP (`vertebra-http`)**: Hyper HTTP/1.1 and HTTP/2, opt-in h2c, `rustls` TLS/mTLS, optional HTTP/3 over QUIC, and lock-free [`BackpressureController`](../../../src/rs/vertebra-http/src/backpressure.rs). Rust offloads handle health, CORS, compression, static assets, OpenAPI cache, HMR WebSockets, gRPC framing, SSE/WebSocket pub/sub, `.well-known` discovery, and multipart parsing.
- **Bundling & SSR (`vertebra-bundler`)**: Oxc multi-module TypeScript/JSX import resolution and graph linking with source maps and hashed asset manifests ([`bundler.rs`](../../../src/rs/vertebra-bundler/src/bundler.rs), [`resolver/mod.rs`](../../../src/rs/vertebra-bundler/src/resolver/mod.rs), [`linker/mod.rs`](../../../src/rs/vertebra-bundler/src/linker/mod.rs)), `rolldown-notify` HMR file watching, and pooled QuickJS SSR ([`ssr.rs`](../../../src/rs/vertebra-bundler/src/ssr.rs)).
- **Object Storage (`vertebra-storage`, `vertebra.storage`)**: Wraps `object_store` (S3, GCS, Azure, HTTP) plus native OCI REST ([`oci.rs`](../../../src/rs/vertebra-storage/src/oci.rs)) and multicloud presigning ([`signing.rs`](../../../src/rs/vertebra-storage/src/signing.rs)) behind [`SyncObjectStore` and `AsyncObjectStore`](../../../src/py/vertebra/storage/_sync.py). Shares Google Cloud token caches via C-ABI capsule with conditional writes, bulk transfers, streaming files, Arrow/Parquet/CSV codecs, and HTTP Range responses.
- **Data Access (`vertebra.db`, `vertebra-db`)**: Shared-memory connection broker with pinned per-lease transactions and 14 standalone Rust driver wheels (PostgreSQL, MySQL, SQLite, Oracle, MSSQL, DuckDB, BigQuery, Spanner, Databricks, Db2, Sybase, MongoDB, Redis, Valkey). Includes Cloud SQL/AlloyDB/AWS/Azure dialers, zero-copy `ArrowCursor` transport, native pipelines, PostgreSQL `pgoutput` v1/v2 CDC, adapter-owned change streams, `TenantPredicate`, `DataFusionEngine`, and `DatabaseRegistry`.
- **Telemetry, Platform, Live State & WASM**: Async Rust logging ([`logger.rs`](../../../src/rs/vertebra-core/src/logger.rs)) and W3C tracing ([`telemetry.rs`](../../../src/rs/vertebra-core/src/telemetry.rs)); cgroup sizing, lame-duck drain, and ZPages ([`platform.py`](../../../src/py/vertebra/server/platform.py)[^src-server-platform-py]); MessagePack LWW live state ([`live.py`](../../../src/py/vertebra/framework/realtime/live.py)); and sandboxed WASM host validation plus WASI 0.2 Component Model linking (`wasi:cli`, `wasi:http`) in `vertebra.wasm`.
- **Framework Extensions (`vertebra.extensions`)**: Integrations for Litestar, Starlette, FastAPI, Flask, Django (8 self-contained backends), SQLSpec (12 adapters with Events and Litestar stores), and Advanced Alchemy. Includes SQLAlchemy `+vtb` dialects (12 engines, 48 entry points), Alembic hooks, SHM connection broker, gRPC, and Oracle APEX.
- **CLI (`vtb`) & TypeScript SDK (`@vertebra/client`)**: Pluggable Click/Rich CLI ([`cli/__init__.py`](../../../src/py/vertebra/cli/__init__.py)[^src-cli-init-py], [`plugin_registry.py`](../../../src/py/vertebra/cli/plugin_registry.py)) covering `run`, `dev`, `init`, `js`, `build`, `ai`, `workers`, and `broker`; multi-entry browser SDK ([`client.ts`](../../../src/ts/vertebra-client/src/client/client.ts), [`websocket.ts`](../../../src/ts/vertebra-client/src/websocket.ts), [`store/index.ts`](../../../src/ts/vertebra-client/src/store/index.ts), [`hmr/index.ts`](../../../src/ts/vertebra-client/src/hmr/index.ts)) with adapters for React, Vue, Svelte, Angular, HTMX, and Vite.
<!-- truth: end -->

## Tenancy & Agent Tools

Tenant configuration is engine-neutral (`setting_name`, optional parameter cast, caller-selected placeholder)[^src-tenant-rls-py]. PostgreSQL and Oracle cores own session SQL with reset-or-evict pooling on Oracle drivers; unsupported SQLSpec adapters refuse session enforcement[^src-tenant-sqlspec-py], and BigQuery and Spanner reject configured predicates before initialization.

Adapter-owned `BigQueryToolProvider`[^src-bigquery-tools-py] and `SpannerToolProvider`[^src-spanner-tools-py] expose typed operations adapted into `Tool` instances with shared confirmation gating by `vertebra.agent.tools.build_tools`[^src-agent-tools-py].

## Architectural Overview

| Layer | Package / Crate | Primary Responsibility |
| --- | --- | --- |
| Python Framework & Server | [`src/py/vertebra/`](../../../src/py/vertebra/__init__.py) | `Vertebra`, routing, DI, subdomains, codegen/packaging, ASGI/RSGI/WSGI runners, `EventLoopPool`, multi-lane workers, `vtb` CLI, and supervisor launcher |
| Python Data, Storage & Telemetry | [`storage/`](../../../src/py/vertebra/storage/__init__.py)[^src-storage-init-py], [`db/`](../../../src/py/vertebra/db/__init__.py)[^src-db-init-py], [`telemetry/`](../../../src/py/vertebra/telemetry/__init__.py)[^src-telemetry-init-py] | Object storage facades, database configs/dialers/drivers, `ArrowCursor`, pipelines, CDC, logging, and tracing |
| Python Extensions | [`src/py/vertebra/extensions/`](../../../src/py/vertebra/extensions/__init__.py) | Litestar, Starlette, FastAPI, Flask, Django, SQLSpec, Advanced Alchemy, SQLAlchemy `+vtb` dialects, broker, gRPC, and Oracle APEX |
| Rust Core IPC & Wire Protocol | [`src/rs/vertebra-core/`](../../../src/rs/vertebra-core/src/lib.rs) | Shared-memory regions, SPSC/MPMC rings, `BatchBridge`, `RingPair`/`TieredRingSet`, `ShmLeaseTable` + statement cache, compression, OS wakeups, `gcp_auth`, logging, tracing, JWT, and rate limiting |
| Rust HTTP Ingress & Dispatch | [`src/rs/vertebra-http/`](../../../src/rs/vertebra-http/src/lib.rs) | `vertebra-server` binary, accept loop (`ServerState`), `matchit` radix router, `RequestBatcher`, `Dispatcher`/`ShmDispatcher`, `BackpressureController`, and `RingFactory` |
| Rust Python FFI Extension | [`src/rs/vertebra-py/`](../../../src/rs/vertebra-py/src/lib.rs) | PyO3 `vertebra._vertebra`: zero-copy request/response/scope/environ types, C-API `msgspec_bridge`, batch drivers, `LeaseBroker`, cloud dialers, Google Cloud token caches, `ArrowCursor`, and `LogSink` |
| Rust Native Bundler & SSR | [`src/rs/vertebra-bundler/`](../../../src/rs/vertebra-bundler/src/lib.rs) | PyO3 `vertebra.build._native`: Oxc TS/JSX transforms, `SourceWatcher`, and QuickJS `SSRPool` |
| Rust Object Storage | [`src/rs/vertebra-storage/`](../../../src/rs/vertebra-storage/src/lib.rs) | PyO3 `vertebra.storage._native`: `object_store` backends, native OCI REST, GCS compose, streaming readers/writers, and presigning |
| Rust Database & Wire Core | [`src/rs/vertebra-db/`](../../../src/rs/vertebra-db/src/lib.rs) | Shared transport streams, cloud dialer URIs, pool budgets, wire codecs, and `VTBARROW` SHM framing |
| Rust Relational Driver Wheels | [`mysql`](../../../src/rs/vertebra-mysql/src/lib.rs)[^src-vertebra-mysql-lib-rs], [`mssql`](../../../src/rs/vertebra-mssql/src/lib.rs)[^src-vertebra-mssql-lib-rs], [`oracle`](../../../src/rs/vertebra-oracle/src/lib.rs)[^src-vertebra-oracle-lib-rs], [`postgres`](../../../src/rs/vertebra-postgres/src/lib.rs)[^src-vertebra-postgres-lib-rs], [`sqlite`](../../../src/rs/vertebra-sqlite/src/lib.rs)[^src-vertebra-sqlite-lib-rs], [`duckdb`](../../../src/rs/vertebra-duckdb/src/lib.rs)[^src-vertebra-duckdb-lib-rs], [`db2`](../../../src/rs/vertebra-db2/src/lib.rs)[^src-vertebra-db2-lib-rs], [`sybase`](../../../src/rs/vertebra-sybase/src/lib.rs)[^src-vertebra-sybase-lib-rs] | Standalone PyO3 extensions (`_mysql`, `_mssql`, `_oracle`, `_postgres`, `_duckdb`, `_sqlite`, `_db2`, `_sybase`) with native wire protocols, pools, pinned broker capsules, pipelines, and `VTBARROW` SHM transport |
| Rust Cloud, Document & Cache Driver Wheels | [`bigquery`](../../../src/rs/vertebra-bigquery/src/lib.rs)[^src-vertebra-bigquery-lib-rs], [`spanner`](../../../src/rs/vertebra-spanner/src/lib.rs)[^src-vertebra-spanner-lib-rs], [`databricks`](../../../src/rs/vertebra-databricks/src/lib.rs)[^src-vertebra-databricks-lib-rs], [`mongodb`](../../../src/rs/vertebra-mongodb/src/lib.rs)[^src-vertebra-mongodb-lib-rs], [`redis`](../../../src/rs/vertebra-redis/src/lib.rs)[^src-vertebra-redis-lib-rs], [`valkey`](../../../src/rs/vertebra-valkey/src/lib.rs)[^src-vertebra-valkey-lib-rs] | Standalone PyO3 extensions (`_bigquery`, `_spanner`, `_databricks`, `_mongodb`, `_redis`, `_valkey`) for Google Cloud/Databricks analytics, MongoDB, and RESP3 caching, Sentinel, Cluster, and Streams |
| TypeScript Client SDK | [`src/ts/vertebra-client/`](../../../src/ts/vertebra-client/src/index.ts)[^src-src-index-ts] | `@vertebra/client` multi-entry browser client and framework adapters |

## Related Context

- [Product Guidelines](product-guidelines.md)
- [Tech Stack](tech-stack.md)
- [Knowledge Index](../knowledge/index.md)

Provenance sources: [^src-readme-md], [^src-pyproject-toml], [^src-wasm-init-py], [^src-cargo-toml], [^src-package-json].

[^src-vertebra-mysql-lib-rs]: `src/rs/vertebra-mysql/src/lib.rs` — Rust PyO3 extension module (vertebra.db.adapters.mysql._native).
[^src-vertebra-bigquery-lib-rs]: `src/rs/vertebra-bigquery/src/lib.rs` — Rust PyO3 extension module (vertebra.db.adapters.bigquery._native).
[^src-vertebra-mssql-lib-rs]: `src/rs/vertebra-mssql/src/lib.rs` — Rust PyO3 extension module (vertebra.db.adapters.mssql._native).
[^src-vertebra-spanner-lib-rs]: `src/rs/vertebra-spanner/src/lib.rs` — Rust PyO3 extension module (vertebra.db.adapters.spanner._native).
[^src-vertebra-duckdb-lib-rs]: `src/rs/vertebra-duckdb/src/lib.rs` — Rust PyO3 extension module (vertebra.db.adapters.duckdb._native).
[^src-vertebra-oracle-lib-rs]: `src/rs/vertebra-oracle/src/lib.rs` — Rust PyO3 extension module (vertebra.db.adapters.oracle._native).
[^src-vertebra-postgres-lib-rs]: `src/rs/vertebra-postgres/src/lib.rs` — Rust PyO3 extension module (vertebra.db.adapters.postgres._native).
[^src-vertebra-sqlite-lib-rs]: `src/rs/vertebra-sqlite/src/lib.rs` — Rust PyO3 extension module (vertebra.db.adapters.sqlite._native).
[^src-vertebra-redis-lib-rs]: `src/rs/vertebra-redis/src/lib.rs` — Rust PyO3 extension module (vertebra.db.adapters.redis._native).
[^src-vertebra-databricks-lib-rs]: `src/rs/vertebra-databricks/src/lib.rs` — Rust PyO3 extension module (vertebra.db.adapters.databricks._native).
[^src-vertebra-db2-lib-rs]: `src/rs/vertebra-db2/src/lib.rs` — Rust PyO3 extension module (vertebra.db.adapters.db2._native).
[^src-vertebra-mongodb-lib-rs]: `src/rs/vertebra-mongodb/src/lib.rs` — Rust PyO3 extension module (vertebra.db.adapters.mongodb._native).
[^src-vertebra-sybase-lib-rs]: `src/rs/vertebra-sybase/src/lib.rs` — Rust PyO3 extension module (vertebra.db.adapters.sybase._native).
[^src-vertebra-valkey-lib-rs]: `src/rs/vertebra-valkey/src/lib.rs` — Rust PyO3 extension module (vertebra.db.adapters.valkey._native).
[^src-tenant-rls-py]: `src/py/vertebra/db/rls.py` — Engine-neutral tenant configuration and ANSI predicates.
[^src-tenant-sqlspec-py]: `src/py/vertebra/extensions/sqlspec/driver/base.py` — Engine-owned session enforcement and unsupported-adapter refusal.
[^src-bigquery-tools-py]: `src/py/vertebra/db/adapters/bigquery/tools.py` — Adapter-owned BigQuery tool provider.
[^src-spanner-tools-py]: `src/py/vertebra/db/adapters/spanner/tools.py` — Adapter-owned Spanner tool provider.
[^src-agent-tools-py]: `src/py/vertebra/agent/tools/__init__.py` — Generic tool-provider bridge.
[^src-readme-md]: `README.md` — Repository overview and quickstart documentation.
[^src-pyproject-toml]: `pyproject.toml` — Python package metadata, dependencies, and tool configuration.
[^src-init-py]: `src/py/vertebra/__init__.py` — Python implementation module (src/py/vertebra/__init__.py).
[^src-framework-init-py]: `src/py/vertebra/framework/__init__.py` — Python implementation module (src/py/vertebra/framework/__init__.py).
[^src-storage-init-py]: `src/py/vertebra/storage/__init__.py` — Python implementation module (src/py/vertebra/storage/__init__.py).
[^src-db-init-py]: `src/py/vertebra/db/__init__.py` — Python implementation module (src/py/vertebra/db/__init__.py).
[^src-telemetry-init-py]: `src/py/vertebra/telemetry/__init__.py` — Python implementation module (src/py/vertebra/telemetry/__init__.py).
[^src-server-platform-py]: `src/py/vertebra/server/platform.py` — Python implementation module (src/py/vertebra/server/platform.py).
[^src-wasm-init-py]: `src/py/vertebra/wasm/__init__.py` — Python implementation module (src/py/vertebra/wasm/__init__.py).
[^src-cli-init-py]: `src/py/vertebra/cli/__init__.py` — Python implementation module (src/py/vertebra/cli/__init__.py).
[^src-cargo-toml]: `src/rs/Cargo.toml` — Rust crate manifest (src/rs/Cargo.toml).
[^src-package-json]: `src/ts/vertebra-client/package.json` — TypeScript package manifest (src/ts/vertebra-client/package.json).
[^src-src-index-ts]: `src/ts/vertebra-client/src/index.ts` — TypeScript client module (src/ts/vertebra-client/src/index.ts).
