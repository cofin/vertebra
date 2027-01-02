---
okf_version: "0.3"
title: "vertebra Knowledge Bundle"
description: "Open Knowledge Format (OKF v0.3) bundle for vertebra."
---

# Vertebra OKF Bundle (`v0.3`)

Root index for **Vertebra** — a Rust-backed Python and TypeScript web runtime and application framework.

## 1. Product Definition ([`product/`](product/index.md))

- **[Product Overview](product/product.md)** — Product purpose, runtime topologies, protocol gateways, storage, database drivers, telemetry, and framework integrations.
- **[Product & Engineering Guidelines](product/product-guidelines.md)** — Domain naming rules, deep-module seams, hot-path invariants, value-object conventions, Python module layout, and Git discipline.
- **[Technology Stack](product/tech-stack.md)** — Rust workspace crates, Python package layout, TypeScript client exports, and build/verification toolchains.

## 2. Engineering Knowledge Base ([`knowledge/`](knowledge/index.md))

- **[Knowledge Base Index](knowledge/index.md)** — Progressive-disclosure catalog of all nested knowledge chapters.
- **[Project Workflow & Commands](knowledge/workflow.md)** — Canonical Makefile targets, Fast Chapter Gate, polyglot rebuild rules, CI tiers, and Flow execution loop.
- **[Architecture](knowledge/architecture/index.md)**:
  - `runtime/`: [Runtime Topologies & Python Embedding](knowledge/architecture/runtime/topologies-and-embedding.md), [SHM Worker Spawn, Shutdown & Recovery Hooks](knowledge/architecture/runtime/shm-supervision-and-recovery.md), [Server Platform & Process Lifecycle](knowledge/architecture/runtime/platform-and-lifecycle.md)
  - `ipc/`: [Lock-Free Ring Buffers & Shared Memory](knowledge/architecture/ipc/ring-buffers-and-shm.md), [Tiered Rings & In-Process Batch Bridge](knowledge/architecture/ipc/tiered-rings-and-batch-bridge.md)
  - `http/`: [HTTP Ingress, Request Pipeline & Native Routing](knowledge/architecture/http/ingress-and-routing.md), [Request Batching, Dispatch & Backpressure](knowledge/architecture/http/batching-dispatch-and-backpressure.md), [Protocol and Offload Modules in vertebra-http](knowledge/architecture/http/protocol-and-offload-modules.md), [Native Outbound HTTP Client and Provider Streams](knowledge/architecture/http/outbound-http-client.md)
  - `worker/`: [PyO3 FFI & Vectorized Batch Dispatch](knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md), [ASGI, RSGI & WSGI Runners](knowledge/architecture/worker/asgi-and-wsgi-runners.md)
  - `frontend/`: [Oxc Bundler, HMR Watcher & QuickJS SSR Pool](knowledge/architecture/frontend/bundler-hmr-and-ssr.md), [Route Codegen Targets & Inertia v3 Middleware](knowledge/architecture/frontend/codegen-and-inertia.md)
- **[Domains](knowledge/domains/index.md)**:
  - `framework/`: [Python Framework, Routing & Serialization Domain](knowledge/domains/framework/routing-and-app.md), [Framework Subdomains](knowledge/domains/framework/subdomains.md), [Distributed Queues, Cron Leader Election & Transactional Email](knowledge/domains/framework/distributed-queues-and-email.md), [Live State Synchronization](knowledge/domains/framework/live-state.md), [Framework Extension Limitations](knowledge/domains/framework/framework-extension-limitations.md), [Built-In Plugin Limitations](knowledge/domains/framework/plugin-limitations.md), [`vtb` Command-Line Interface](knowledge/domains/framework/cli.md)
  - `agent/`: [Decisions API, Dynamic Workflows, Runtime Hooks & Native Chat Bots](knowledge/domains/agent/decisions-workflows-and-bots.md), [Agentic Harness, MCP 2026-07-28 & A2A 1.0 Protocols](knowledge/domains/agent/mcp-and-a2a-protocol-harness.md), [A2UI Surfaces, AI Studio Export & Gemini Live Bridge](knowledge/domains/agent/a2ui-aistudio-and-gemini-live.md), [MCP Implementation Limitations](knowledge/domains/agent/mcp-limitations.md), [Shared-Memory Vector Slabs, Cloud & SQL Embeddings, and Local Broker](knowledge/domains/agent/embeddings-and-vectors.md), [Embeddings Limitations](knowledge/domains/agent/embeddings-limitations.md), [Agent Providers, UI, and Workflow Limitations](knowledge/domains/agent/providers-ui-and-workflow-limitations.md)
  - `server/`: [Python Server, Worker Loop & Protocol Adapters Domain](knowledge/domains/server/worker-and-protocols.md), [Mounted Vertebra Apps in the Worker](knowledge/domains/server/mounted-vertebra-apps.md), [Multi-Lane Worker Runner](knowledge/domains/server/worker-lanes.md), [Server Runtime Limitations](knowledge/domains/server/server-runtime-limitations.md), [Native Dispatch Guard and Exception Handling Limitations](knowledge/domains/server/dispatch-and-runtime-logging-limitations.md)
  - `ipc/` & `http/`: [Rust IPC, Shared Memory & Ring Transport Domain](knowledge/domains/ipc/transport-and-rings.md), [Rust HTTP Ingress, Batching & Dispatch Domain](knowledge/domains/http/server-and-dispatch.md)
  - `frontend/`: [Frontend Bundler, Codegen & Client SDK Domain](knowledge/domains/frontend/bundler-and-client-sdk.md), [Standalone & Onefile Packaging and PGO Tooling](knowledge/domains/frontend/packaging-and-pgo.md), [WASM Plugin Host & Browser Bridge](knowledge/domains/frontend/wasm.md), [Client, Bundler, WASM, and Packaging Limitations](knowledge/domains/frontend/client-and-packaging-limitations.md), [TypeScript Client SDK Limitations](knowledge/domains/frontend/typescript-client-limitations.md)
  - `storage/`, `data/` & `telemetry/`: [Object Storage, Streaming & Presigning](knowledge/domains/storage/object-storage.md), [Object Storage Implementation Limitations](knowledge/domains/storage/object-storage-limitations.md), [Shared-Memory Connection Broker & Statement Cache](knowledge/domains/data/broker-and-shm-leases.md), [Shared-Memory Broker & Cross-Process Limitations](knowledge/domains/data/shm-broker-limitations.md), [Database Drivers & Cloud Dialers](knowledge/domains/data/database-drivers-and-dialers.md), [PostgreSQL Native Extension](knowledge/domains/data/postgres-native-driver.md), [PostgreSQL Native Driver Limitations](knowledge/domains/data/postgres-limitations.md), [SQLite Native Driver Limitations](knowledge/domains/data/sqlite-limitations.md), [Redis Native Driver Limitations](knowledge/domains/data/redis-limitations.md), [Valkey Native Driver Limitations](knowledge/domains/data/valkey-limitations.md), [Database Driver Limitations](knowledge/domains/data/database-driver-limitations.md), [Rust Database Driver Crate Limitations](knowledge/domains/data/rust-driver-crate-limitations.md), [Google Cloud BigQuery & Spanner Native Drivers](knowledge/domains/data/gcp-bigquery-and-spanner-drivers.md), [Open Lakehouse Engine (`vertebra-lake`)](knowledge/domains/data/lakehouse.md), [Native Pipelines, Change Feeds, Tenant Predicates & DataFusion](knowledge/domains/data/query-pipeline-cdc-and-tenancy.md), [Logging, Trace Context, SQL Trace Propagation & GenAI Metrics](knowledge/domains/telemetry/logging-tracing-and-genai.md), [Logging Formatter and Telemetry Handler Limitations](knowledge/domains/telemetry/logging-limitations.md)
  - `extensions/`: [Framework Extensions: Litestar, Starlette, FastAPI, Flask, and Django](knowledge/domains/extensions/litestar.md), [SQLSpec, Advanced Alchemy & SQLAlchemy Dialect Extensions](knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md), [SQLSpec Adapter, Proxy & Store Limitations](knowledge/domains/extensions/sqlspec-limitations.md), [SQLAlchemy Dialects, DB-API & Alembic Limitations](knowledge/domains/extensions/sqlalchemy-limitations.md), [Advanced Alchemy & Cache Limitations](knowledge/domains/extensions/alchemy-limitations.md), [Oracle ORDS, 26ai Duality View & Opt-In APEX Integration](knowledge/domains/extensions/oracle-ords.md), [gRPC Services & Wire Framing](knowledge/domains/extensions/grpc.md), [Wire Protocols: PGWire v3.0 and Delta Sharing REST](knowledge/domains/extensions/wire-protocols.md), [Codegen, gRPC, Oracle APEX, and Broker Limitations](knowledge/domains/extensions/codegen-grpc-apex-broker-limitations.md)
  - Audit coverage: [Unreviewed Limitations](knowledge/domains/unreviewed-limitations.md)
- **[Patterns](knowledge/patterns/index.md)**:
  - `python/`: [Python Module Structure, Class Layout & PEP 695 Typing](knowledge/patterns/python/module-and-class-layout.md), [Hot-Path Caching & Single-Wake Async Dispatch](knowledge/patterns/python/hot-path-and-async-dispatch.md), [Serialization & Python Utility Conventions](knowledge/patterns/python/serialization-and-utils.md)
  - `rust/`: [PyO3 0.30.1 FFI & GIL Discipline](knowledge/patterns/rust/ffi-and-gil-discipline.md), [Lock-Free Shared Memory & Sharded Concurrency](knowledge/patterns/rust/lock-free-shm-and-sharding.md)
  - `typescript/`: [Client SDK Root Exports, Subpaths & Build Entries](knowledge/patterns/typescript/client-and-adapter-subpaths.md)
- **[Testing](knowledge/testing/index.md)**:
  - [Polyglot Test Matrix & Environment Setup](knowledge/testing/polyglot-test-matrix.md), [Benchmark Suite & Free-Threaded Python](knowledge/testing/benchmarks-and-free-threaded.md), [Agentic Review & Benchmark Gates](knowledge/testing/agentic-review.md)
- **[Gotchas](knowledge/gotchas/index.md)**:
  - [PyO3 FFI, Embedded Globals & Python Runtime Gotchas](knowledge/gotchas/pyo3-and-python-runtime.md), [Shared-Memory Rings & Cross-Platform IPC Gotchas](knowledge/gotchas/shm-and-cross-platform-ipc.md)
- **[Decisions](knowledge/decisions/index.md)**:
  - [ADR-001: Dual-Topology Embedded and Shared-Memory Runtime](knowledge/decisions/adr-001-dual-topology-embedded-and-shm-runtime.md)
  - [ADR-002: Shared-Memory Database Broker and Arrow IPC Data Plane](knowledge/decisions/adr-002-two-tier-shm-database-and-arrow-data-plane.md)
  - [ADR-003: PyPI `vertebra-core` Distribution and Wheel-Bundled TypeScript Client](knowledge/decisions/adr-003-pypi-vertebra-core-distribution-and-wheel-bundled-client.md)
  - [ADR-004: Optional Driver Wheels and Shared-Memory Ownership](knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md)
  - [ADR-005: Persistent Object-Store TTL Envelopes](knowledge/decisions/adr-005-persistent-object-store-ttl-envelopes.md)
  - [ADR-006: Native Cursor and Connection-Scoped Leases](knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md)
  - [ADR-007: Agent Streams on the Ingress SSE Hub](knowledge/decisions/adr-007-agent-streams-on-the-ingress-sse-hub.md)
  - [ADR-008: Wire Protocol v2](knowledge/decisions/adr-008-wire-protocol-v2.md)
  - [ADR-009: Flattened Native Routing & Unified Discovery](knowledge/decisions/adr-009-flattened-native-routing.md)
  - [ADR-010: Direct DB-to-HTTP Data Plane](knowledge/decisions/adr-010-direct-db-to-http-data-plane.md)
  - [ADR-011: Route-Scoped SQLSpec Session Teardown](knowledge/decisions/adr-011-route-scoped-sqlspec-plugin.md)
  - [ADR-012: Keep External Asyncio Event Loops and Defer a Custom Loop](knowledge/decisions/adr-012-custom-event-loop-decision.md)
  - [ADR-013: Flat Repository Layout with One Shared Python Tree](knowledge/decisions/adr-013-flat-repository-layout.md)

## 3. Specifications, Research & Activity Log

- **[Active Specifications](specs/index.md)** — Active specs catalog, currently tracking [Vertebra Data Platform Stacked PRs (#718–#737)](specs/vdp-stacked-prs/spec.md).
- **[Custom Rust Event Loop vs Runtime Bridge Unification](research/custom_event_loop_20261223.md)** — Research dossier backing [ADR-012](knowledge/decisions/adr-012-custom-event-loop-decision.md) and `hot-path-debloat`.
- **[Bundle Activity Log](log.md)** — Chronological log of bundle initialization, syntheses, and archived flows. (`specs/` and `research/` are lazy and materialized only when active specifications or open research briefs exist.)
