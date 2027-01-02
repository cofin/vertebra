# Domain Vocabulary Index

Vertebra names classes, structs, and functions directly after their domain role across Python, Rust, and TypeScript, without brand prefixes (except `VertebraError`, host-framework plugin classes, and CLI groups) or compatibility aliases.

## Framework (`framework/`)

- [Python Framework, Routing & Serialization Domain](framework/routing-and-app.md) — Core application, router, controller, request/response models, Inertia middleware, serializers, and optional dependency loading.
- [Framework Subdomains](framework/subdomains.md) — Dependency injection, security, autowire, typed procedures, HTMX, SSR, OpenAPI/AsyncAPI, channels, stores, caching, and host integrations.
- [Distributed Queues, Cron Leader Election & Transactional Email](framework/distributed-queues-and-email.md) — Pluggable queue backends, leader-elected cron scheduling, multi-lane workers, and transactional email transports.
- [Live State Synchronization](framework/live-state.md) — MessagePack state deltas, hybrid logical clocks, last-write-wins registers, and offline client synchronization.
- [Framework Extension Limitations](framework/framework-extension-limitations.md) — Operational boundaries for Django backends, Flask caching, Starlette/FastAPI initialization, and SHM queue naming.
- [Built-In Plugin Limitations](framework/plugin-limitations.md) — Operational boundaries of the security, telemetry, Z-Pages, Inertia, queue, and store plugins.
- [`vtb` Command-Line Interface](framework/cli.md) — Core `vtb` subcommands, plugin extension groups, entry-point discovery, console formatting, and dev TUI.

## Agent Protocols & Harness (`agent/`)

- [Decisions API, Dynamic Workflows, Runtime Hooks & Native Chat Bots](agent/decisions-workflows-and-bots.md) — Decisions API classifiers, edges-first `WorkflowEngine`, ten-callback `RuntimeHook` pipelines, `BufferedSessionStore`, native artifacts, `LocalEnvironment`, Google Cloud hooks, evaluation helpers, and Slack, Discord, and Google Chat bots.
- [Agentic Harness, MCP 2026-07-28 & A2A 1.0 Protocols](agent/mcp-and-a2a-protocol-harness.md) — Dual-mode MCP and A2A 1.0 protocol support, session/task/stream stores, identity verification, webhooks, and GenAI telemetry.
- [A2UI Surfaces, AI Studio Export & Gemini Live Bridge](agent/a2ui-aistudio-and-gemini-live.md) — A2UI v1.0 surfaces over MCP and A2A with SEP-1865 HTML fallback, Google AI Studio Build export, and the server-side Gemini Live WebSocket bridge.
- [MCP Implementation Limitations](agent/mcp-limitations.md) — Per-process default store bounds, live-stream push limits, client protocol scope, mTLS header constraints, and host shims.
- [Shared-Memory Vector Slabs, Cloud & SQL Embeddings, and Local Broker](agent/embeddings-and-vectors.md) — POSIX shared-memory vector slabs, zero-copy buffer views, cloud and SQL pushdown embedders, and the local embedding broker.
- [Embeddings Limitations](agent/embeddings-limitations.md) — ADC OIDC audience limits, rejected credential modes, inbound vs. outbound auth boundaries, and loopback test coverage.
- [Agent Providers, UI, and Workflow Limitations](agent/providers-ui-and-workflow-limitations.md) — Provider stream/tooling gaps, A2UI surface bounds, and workflow checkpoint durability limits.

## Server & Worker Runtime (`server/`)

- [Python Server, Worker Loop & Protocol Adapters Domain](server/worker-and-protocols.md) — Worker lifecycle, event-loop pools, dispatch planning, ASGI/RSGI/WSGI adapters, cgroup sizing, and ZPages diagnostics.
- [Mounted Vertebra Apps in the Worker](server/mounted-vertebra-apps.md) — Mount tree walk, `MountedAppRunner`, root middleware around mounts, discovery activation per joined prefix, WebSocket targets, and launch-time overrides.
- [Multi-Lane Worker Runner](server/worker-lanes.md) — Priority queue lane configuration, job resolution, oneshot execution, and `vtb run --worker-only` / `--oneshot-job`.
- [Server Runtime Limitations](server/server-runtime-limitations.md) — Mid-stream error termination, slow-client SHM backpressure, disconnect visibility, shared `libpython` checks, nested mount limits, and shared-memory root discovery traps.
- [Native Dispatch Guard and Exception Handling Limitations](server/dispatch-and-runtime-logging-limitations.md) — Guard binding, `before_send` coverage, exception policy routing, Rust access log, and startup exit-code caveats.

## IPC & HTTP (`ipc/`, `http/`)

- [Rust IPC, Shared Memory & Ring Transport Domain](ipc/transport-and-rings.md) — Shared-memory regions, SPSC/MPMC rings, tiered ring pairs, in-process bridge, transport arenas, and compression codecs.
- [Rust HTTP Ingress, Batching & Dispatch Domain](http/server-and-dispatch.md) — Server state, radix routing, request batching, SHM/bridge dispatchers, stream registries, and admission control.

## Frontend, Packaging & WASM (`frontend/`)

- [Frontend Bundler, Codegen & Client SDK Domain](frontend/bundler-and-client-sdk.md) — Oxc bundling, HMR watching, SSR pooling, client codegen, and the `@vertebra/client` browser SDK.
- [Standalone & Onefile Packaging and PGO Tooling](frontend/packaging-and-pgo.md) — Relocatable standalone staging, self-extracting onefile executables, wheel isolation, and contributor Rust PGO pipeline.
- [WASM Plugin Host & Browser Bridge](frontend/wasm.md) — WebAssembly module validation, sandbox fuel policies, and the browser WASM client bridge.
- [Client, Bundler, WASM, and Packaging Limitations](frontend/client-and-packaging-limitations.md) — Bundler entry and watch bounds, optional zstd compression, WASI network restrictions, WebMCP confirmation, and release manifest guards.
- [TypeScript Client SDK Limitations](frontend/typescript-client-limitations.md) — Core client, ACP, live state, offline HLC outbox, Arrow, HTMX, Vite, and framework adapter gaps in `@vertebra/client`.

## Storage, Data, Telemetry & Extensions (`storage/`, `data/`, `telemetry/`, `extensions/`)

- [Object Storage, Streaming & Presigning](storage/object-storage.md) — Multicloud Rust object-store bindings, shared GCP token caches, conditional writes, streaming readers/writers, presigning, and Arrow/Parquet codecs.
- [Object Storage Implementation Limitations](storage/object-storage-limitations.md) — Provider, multipart, compose, timestamp, and emulator boundaries across Rust and Python storage layers.
- [Shared-Memory Connection Broker & Statement Cache](data/broker-and-shm-leases.md) — Cross-process SHM connection lease tables, seqlock statement caches, crash quarantine, and Python broker transports.
- [Shared-Memory Broker & Cross-Process Limitations](data/shm-broker-limitations.md) — Native capsule exclusions, Unix attach preconditions, macOS SHM name length limits, and partition/cleanup caps.
- [Database Drivers & Cloud Dialers](data/database-drivers-and-dialers.md) — Per-engine adapter contracts, standalone driver wheels, Arrow SHM bridges, cloud IAM token providers, and cloud dialers.
- [PostgreSQL Native Extension (`vertebra-postgres`)](data/postgres-native-driver.md) — Standalone PostgreSQL wire driver covering authentication, cloud dialers, pooling, pipelines, binary COPY, Arrow SHM, and logical replication.
- [PostgreSQL Native Driver Limitations](data/postgres-limitations.md) — Operational boundaries across queue executors, external poolers, replication slots, Arrow conversion, and SQLSpec alignment.
- [SQLite Native Driver Limitations](data/sqlite-limitations.md) — Single-writer WAL serialization, in-memory worker affinity, dynamic Arrow schema inference, and extension loading rules.
- [Redis Native Driver Limitations](data/redis-limitations.md) — Dedicated pub/sub sockets, Cluster hash-tag rules, RESP3 client-tracking invalidations, and Unix socket constraints.
- [Valkey Native Driver Limitations](data/valkey-limitations.md) — Dedicated pub/sub sockets, Valkey 9.0 hash expiration, Cluster hash-tag rules, and Unix socket constraints.
- [Database Driver Limitations](data/database-driver-limitations.md) — Companion wheel loading, DuckDB benchmark packaging, queue store contracts, cloud IAM caveats, and Arrow IPC/adapter benchmarks.
- [Rust Database Driver Crate Limitations](data/rust-driver-crate-limitations.md) — Wire-protocol, pooling, TLS (`rustls` 0.23.49 `SECP384R1MLKEM1024`), codec, and error-mapping limits across the nine native Rust driver crates.
- [Google Cloud BigQuery & Spanner Native Drivers](data/gcp-bigquery-and-spanner-drivers.md) — Standalone free-threaded BigQuery and Spanner wheels, Arrow SHM framing, object-store staging, and agent tool providers.
- [Open Lakehouse Engine (`vertebra-lake`)](data/lakehouse.md) — Pure-Rust Apache Iceberg REST/storage catalogs, DuckLake SQL catalogs, Parquet I/O with pruning and Murmur3 transforms, DuckDB 2.0 interop, and metadata-only snapshot projection.
- [Native Pipelines, Change Feeds, Tenant Predicates & DataFusion](data/query-pipeline-cdc-and-tenancy.md) — Pipelined execution protocols, CDC change feeds, ANSI tenant predicates, and embedded DataFusion queries.
- [Logging, Trace Context, SQL Trace Propagation & GenAI Metrics](telemetry/logging-tracing-and-genai.md) — Async Rust log core, W3C trace context, span export, SQL trace comments, GenAI metrics, and client telemetry.
- [Logging Formatter and Telemetry Handler Limitations](telemetry/logging-limitations.md) — CLI formatter, root logger bootstrap, `[tool.vertebra.logging]` resolution, and `LogHandler` traceback caveats.
- [Framework Extensions: Litestar, Starlette, FastAPI, Flask, and Django](extensions/litestar.md) — Host-framework plugins, route compilers, middleware offloads, fastpaths, channels/stores, and native Django database backends.
- [SQLSpec, Advanced Alchemy & SQLAlchemy Dialect Extensions](extensions/sqlspec-alchemy-and-dialects.md) — Native SHM SQLSpec adapters, universal broker proxies, cache regions, SQLAlchemy `+vertebra` dialects, column types, and Alembic hooks.
- [SQLSpec Adapter, Proxy & Store Limitations](extensions/sqlspec-limitations.md) — Cached-statement executor rules, nested schema defaults, data dictionary bases, Oracle sessionless gaps, session resets, and storage caveats.
- [SQLAlchemy Dialects, DB-API & Alembic Limitations](extensions/sqlalchemy-limitations.md) — Sync adapter boundaries, non-transactional cloud DDL rejections, Spangres two-phase commit limits, and online DDL batching.
- [Advanced Alchemy & Cache Limitations](extensions/alchemy-limitations.md) — Process-local query caching, SHM cache key/value size bounds, missing invalidation rings, and Advanced Alchemy compatibility caveats.
- [Oracle ORDS, 26ai Duality View & Opt-In APEX Integration](extensions/oracle-ords.md) — First-class ORDS REST client, 26ai JSON Relational Duality Views, and opt-in APEX session auth, reactive islands, offline HLC sync, federated queries, and client integration.
- [gRPC Services & Wire Framing](extensions/grpc.md) — Rust gRPC wire framing, service registration, status codes, and Protobuf schema generation.
- [Wire Protocols: PGWire v3.0 and Delta Sharing REST](extensions/wire-protocols.md) — Native PostgreSQL Wire Protocol v3.0 (SCRAM-SHA-256, STARTTLS, cursor streaming, cancel routing) and Delta Sharing REST servers (`crates/vertebra-wire`, `vertebra.extensions.wire`).
- [Codegen, gRPC, Oracle ORDS/APEX, and Broker Limitations](extensions/codegen-grpc-apex-broker-limitations.md) — Operational limits and gaps across `build/codegen`, `extensions/grpc`, `extensions/ords`, and `extensions/broker`.

## Audit Coverage

- [Unreviewed Areas and Limitation Tracking](unreviewed-limitations.md) — Coverage index linking the completed limitation chapters across all previously unreviewed subsystems.
