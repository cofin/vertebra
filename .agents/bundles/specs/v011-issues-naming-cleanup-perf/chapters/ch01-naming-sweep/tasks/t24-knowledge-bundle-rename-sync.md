---
type: Task
id: "ch01-naming-sweep:t24"
chapter_id: ch01-naming-sweep
title: "Synchronize affected .agents/bundles/knowledge/ chapters and .agents/skills/ files with clean-break domain names"
description: "Update all 35 .agents/bundles/knowledge/ chapters and 3 .agents/skills/ files referencing renamed Python, Rust, and TypeScript symbols so OKF knowledge and skills stay aligned."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: documentation_validation
depends_on:
  - "ch01-naming-sweep:t02"
  - "ch01-naming-sweep:t03"
  - "ch01-naming-sweep:t06"
  - "ch01-naming-sweep:t07"
  - "ch01-naming-sweep:t21"
read_set:
  - ".agents/bundles/knowledge/domains/extensions/litestar.md:1-60"
  - ".agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md:1-60"
  - ".agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md:1-60"
  - ".agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md:1-60"
  - ".agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md:1-60"
  - ".agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md:214-225"
  - ".agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md:172-180"
  - ".agents/skills/typescript-client/SKILL.md:1-15"
  - ".agents/skills/typescript-client/references/sdk-and-bundler.md:1-28"
  - ".agents/skills/python-framework/references/routing-di-and-extensions.md:14-19"
files:
  - .agents/bundles/knowledge/architecture/frontend/bundler-hmr-and-ssr.md
  - .agents/bundles/knowledge/architecture/http/outbound-http-client.md
  - .agents/bundles/knowledge/architecture/worker/asgi-and-wsgi-runners.md
  - .agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md
  - .agents/bundles/knowledge/decisions/adr-005-persistent-object-store-ttl-envelopes.md
  - .agents/bundles/knowledge/domains/agent/embeddings-and-vectors.md
  - .agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
  - .agents/bundles/knowledge/domains/agent/mcp-limitations.md
  - .agents/bundles/knowledge/domains/data/broker-and-shm-leases.md
  - .agents/bundles/knowledge/domains/data/database-driver-limitations.md
  - .agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md
  - .agents/bundles/knowledge/domains/data/postgres-limitations.md
  - .agents/bundles/knowledge/domains/data/postgres-native-driver.md
  - .agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md
  - .agents/bundles/knowledge/domains/data/redis-limitations.md
  - .agents/bundles/knowledge/domains/data/shm-broker-limitations.md
  - .agents/bundles/knowledge/domains/data/valkey-limitations.md
  - .agents/bundles/knowledge/domains/extensions/alchemy-limitations.md
  - .agents/bundles/knowledge/domains/extensions/litestar.md
  - .agents/bundles/knowledge/domains/extensions/oracle-apex.md
  - .agents/bundles/knowledge/domains/extensions/sqlalchemy-limitations.md
  - .agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md
  - .agents/bundles/knowledge/domains/framework/distributed-queues-and-email.md
  - .agents/bundles/knowledge/domains/framework/framework-extension-limitations.md
  - .agents/bundles/knowledge/domains/framework/subdomains.md
  - .agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md
  - .agents/bundles/knowledge/domains/server/server-runtime-limitations.md
  - .agents/bundles/knowledge/domains/server/worker-and-protocols.md
  - .agents/bundles/knowledge/domains/storage/object-storage.md
  - .agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md
  - .agents/bundles/knowledge/gotchas/pyo3-and-python-runtime.md
  - .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
  - .agents/bundles/knowledge/patterns/python/serialization-and-utils.md
  - .agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md
  - .agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md
  - .agents/skills/typescript-client/SKILL.md
  - .agents/skills/typescript-client/references/sdk-and-bundler.md
  - .agents/skills/python-framework/references/routing-di-and-extensions.md
tests: []
estimated_loc: 155
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-know-litestar
    resource: .agents/bundles/knowledge/domains/extensions/litestar.md
    title: "Litestar and host-framework extensions knowledge chapter"
  - id: src-know-sqlspec
    resource: .agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md
    title: "SQLSpec, Alchemy, and SQLAlchemy dialects knowledge chapter"
tags:
  - naming
  - okf
  - knowledge
completed_at: 2026-12-09T20:43:46Z
blocked_reason: null
---

# Task t24 — Synchronize affected .agents/bundles/knowledge/ chapters and .agents/skills/ files with clean-break domain names

## Objective & Scope Boundary

Update all 35 `.agents/bundles/knowledge/` chapters and 3 `.agents/skills/` files referencing legacy names [^src-know-litestar] [^src-know-sqlspec] so engineering knowledge and skills match the clean-break names landed by `t01` through `t21`. Preserve OKF v0.2 frontmatter, truth-block line budgets (`<= 40` lines), relative links, and zero standalone `---` rules. Do not edit `.agents/bundles/product/tech-stack.md` or `.agents/bundles/knowledge/workflow.md` metadata counts (owned by `ch05`).

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/extensions/litestar.md:1-60` — `DirectRouteDispatcher`, `AsgiDirectRouteBase`, `WsgiDirectRouteBase`, `RouteDispatchProvider`, `CompiledHandlerPlan`, `JSONRPCFrameClassifier`, `JSONResponse`, `StructuredView`, `ObjectKVStore`, `SharedQueueBackend*`, `SharedExecutionBackend`, `SharedQueue`.
- `.agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md:1-60` — `SQLAlchemyAsync*`, `AsyncSQLAlchemyDBAPI`, `SyncBrokerTransport`, `AsyncBrokerTransport`, `AsyncSessionBroker`, `StructuredJSON`, `TypeCodecRegistry`, `SchemaServiceMixin`.
- `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md:1-60` — `SyncAWS*`, `AsyncAWS*`, `AWS*IAMTokenProvider`, `RESP3Error`.
- `.agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md:1-60` — `CompiledHandlerPlan`, `DirectRouteDispatcher`, `RouteDispatchProvider`, `SharedCache`, `StaticTextEmbedder`.
- `.agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md:1-60` — direct route dispatcher base classes.
- `.agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md:214-225` — `_PySchemaDigestCache` -> `_FallbackSchemaDigestCache` (line `216`).
- `.agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md:172-180` — `_RustTaskCanceller` -> `_TaskCanceller` (line `177`).
- `.agents/skills/typescript-client/SKILL.md:1-15` and `.agents/skills/typescript-client/references/sdk-and-bundler.md:1-28` — `McpClient`/`A2aClient` -> `MCPClient`/`A2AClient` (line `8`, lines `7`, `23`).
- `.agents/skills/python-framework/references/routing-di-and-extensions.md:14-19` — `FastPath` -> `DirectRouteDispatcher` (line `16`).

## Contracts & Edge Cases

- Replace every legacy symbol reference across all 35 listed `.agents/bundles/knowledge/` files and all 3 `.agents/skills/` files using the exact parent `PY-14` Clean-Break Rename Register mapping.
- Update `.agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md:216` (`_PySchemaDigestCache` -> `_FallbackSchemaDigestCache`) and `.agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md:177` (`_RustTaskCanceller` -> `_TaskCanceller`).
- Update `.agents/skills/typescript-client/SKILL.md:8` and `.agents/skills/typescript-client/references/sdk-and-bundler.md:7,23` (`McpClient`/`A2aClient` -> `MCPClient`/`A2AClient`) and `.agents/skills/python-framework/references/routing-di-and-extensions.md:16` (`FastPath` -> `DirectRouteDispatcher`).
- Keep `SHMAllocationPolicy` and `ZeroCopySendResponse` unchanged wherever they appear in server knowledge chapters.
- Keep truth blocks under 40 lines, avoid standalone `---` body rules, and preserve all valid relative Markdown links and `sources:` entries.

## Test Matrix

- Bundle structural, link, truth-budget, and privacy checks via `make review-check`.

## Verification

```bash
make review-check
```

## Acceptance Criteria

- Zero stale references to renamed symbols from `ch01-naming-sweep` remain across the 35 `.agents/bundles/knowledge/` chapters and 3 `.agents/skills/` files.
- Every edited knowledge chapter and skill file maintains valid frontmatter, `<= 40`-line truth blocks, and working relative links (`DOC-02`, `DOC-04`).
- `make review-check` exits `0`.

[^src-know-litestar]: `.agents/bundles/knowledge/domains/extensions/litestar.md` — Litestar and host-framework extensions knowledge chapter.
[^src-know-sqlspec]: `.agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md` — SQLSpec, Alchemy, and SQLAlchemy dialects knowledge chapter.
