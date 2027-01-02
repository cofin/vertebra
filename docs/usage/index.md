# Usage Guides

Practical guides for building, scaling, testing, and deploying applications with Vertebra.

## Framework and routing

| Guide | Topics covered |
| --- | --- |
| **[Routing, Controllers and Procedures](routing-and-handlers.md)** | Apps, controllers, routers, parameter extractors, msgspec models, RPC procedures, lifecycle hooks, and auto-wiring. |
| **[DI, Security and OpenAPI](framework-features.md)** | Scoped dependency injection, security guards, CSRF and rate limiting, OpenAPI 3.1 with Scalar UI, and AsyncAPI 3.1. |
| **[Passkeys and OAuth](native-webview-identity/index.md)** | WebAuthn, OAuth/OIDC, app-owned sessions, and Apple and Android associations. |
| **[Queues, LiveState, Email and Telemetry](queues-and-realtime.md)** | Background job queues, cron schedules, real-time state sync and pub/sub channels, key-value stores, email delivery, and OpenTelemetry metrics. |
| **[Migrating from Litestar](litestar-migration.md)** | Automated `vtb convert` codemod, API and plugin equivalence tables, testing fixtures, and behavioral differences. |

## Server and runtime

| Guide | Topics covered |
| --- | --- |
| **[Server and Workers](server-and-workers.md)** | Embedded and shared-memory topologies, worker lanes, CLI runner commands, ASGI 3.0, WSGI, and RSGI 2.0 adapters, and free-threaded Python execution. |
| **[Packaging and Deployment](packaging-and-deployment.md)** | Standalone and single-file builds, TypeScript/Zod/OpenAPI/Protobuf codegen, container cgroups, and WebAssembly sandboxes. |
| **[Testing](testing/index.md)** | In-process handler testing, dependency overrides, JSON/YAML fixture loaders, and in-memory object store, SQLite, and queue test backends. |

## Databases and analytics

| Guide | Topics covered |
| --- | --- |
| **[Overview and Drivers](databases.md)** | Native database drivers, SQLSpec and Litestar integration, pipelining, and error handling across relational, analytical, cloud, and cache engines. |
| **[Cloud Dialers](cloud-dialers.md)** | Direct mTLS and IAM authentication for Cloud SQL, AlloyDB, AWS RDS, Aurora DSQL, and Azure Entra ID without proxy sidecars. |
| **[RLS, CDC and Arrow Analytics](analytics-and-cdc.md)** | Multi-tenant row-level security, logical replication and change streams, shared-memory Arrow cursors, DuckDB secret rotation, and DataFusion queries. |
| **[SQLSpec, SQLAlchemy and Extensions](extensions.md)** | Integrations for Litestar, SQLSpec, SQLAlchemy, Advanced Alchemy, Django, gRPC, Oracle ORDS/APEX, and shared-memory session brokers. |
| **[Wire Protocols (PGWire & Delta Sharing)](wire-protocols.md)** | Native PostgreSQL Wire Protocol v3.0 and Delta Sharing REST servers backed by Arrow streams and multi-cloud presigned URLs. |
| **[Lakehouse (Iceberg & DuckLake)](lakehouse.md)** | Pure-Rust Apache Iceberg REST and object-store catalogs, DuckLake SQL catalogs, Parquet scans, time travel, inlining, and metadata-only snapshot projection. |

## Object storage

| Guide | Topics covered |
| --- | --- |
| **[Overview and Backends](storage.md)** | Sync and async object storage across local files, S3, GCS, Azure, R2, OCI, HTTP, and memory backends, plus streaming, checksums, and Arrow/Parquet I/O. |
| **[GCS, Active ADC and Presigning](storage-auth-and-signing.md)** | Shared GCP token caches, audience-bound ID tokens, keyless IAM signing, and presigned URLs across GCS, S3, R2, Azure, and OCI. |
| **[Range Reads, Parquet and Attachments](storage-parquet-and-orm.md)** | Seekable HTTP Range readers for PyArrow and Polars, Advanced Alchemy model attachments, and SQLSpec dataset exports. |

## AI, agents, and embeddings

| Guide | Topics covered |
| --- | --- |
| **[MCP, Skills and Stdio Bridge](agent-protocols.md)** | Model Context Protocol tools, prompts, and resources, skill bundles, async tasks, and the stdio MCP bridge. |
| **[A2A, WebMCP and Workflows](a2a-and-workflows.md)** | Agent-to-Agent discovery and services, browser WebMCP integration, workflow trees, and the agent runtime. |
| **[Vector Embeddings and Slabs](embeddings-and-vectors.md)** | Shared-memory vector slabs and caches, buffer views, local and remote embedders, and in-database embedding pushdown. |

## Frontend and client SDK

| Guide | Topics covered |
| --- | --- |
| **[Bundler, Inertia v3 and QuickJS SSR](frontend-and-ssr.md)** | Built-in JavaScript bundler, Inertia v3 deferred and merge props, embedded QuickJS server rendering, and HTMX helpers. |
| **[TypeScript SDK and Framework Adapters](typescript-sdk.md)** | Bundled TypeScript client distribution, CLI installation, and adapters for React, Vue, Svelte, Angular, HTMX, and Vite. |
| **[Static SPAs and Tauri sidecars](native-webview.md)** | Browser exports, offline target runtimes, and native Tauri packaging. |
