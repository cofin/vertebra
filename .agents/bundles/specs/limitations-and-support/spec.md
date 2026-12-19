---
type: Spec
flow_id: limitations-and-support
title: "Vertebra limitations and support"
description: "Correct support claims and close gaps in database drivers, broker reliability, agent integrations, generated APIs, and client adapters."
status: stable
state: in_progress
has_chapters: true
chapters:
  - ch01-public-guides
  - ch02-drivers-and-runtime
  - ch03-shm-broker
  - ch04-agent-and-apex
  - ch05-codegen
  - ch06-grpc-transport
  - ch07-ts-sdk-core
  - ch08-ts-framework-adapters
  - ch09-limitation-records-and-release
current_chapter: ch02-drivers-and-runtime
current_task: t01
planning_quality: standard
planning_degraded_reason: null
kind: Spec
parent_prd: null
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 2
last_reviewed_commit: null
created_at: 2026-12-19T01:44:02Z
tags: [compatibility, databases, agents, grpc, typescript]
sources:
  - id: dialect
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/alembic/impl.py::BigQueryAlembicImpl"
    title: "BigQuery registration"
  - id: keys
    resource: "repo:src/py/vertebra/storage/_common.py::_normalize_key"
    title: "Storage key rules"
  - id: download
    resource: "repo:src/rs/vertebra-databricks/src/download.rs::PresignedDownloader"
    title: "Anonymous download boundary"
  - id: ops
    resource: "repo:src/rs/vertebra-core/src/dbrpc/mod.rs::DbRpcOp"
    title: "Native operation numbers"
  - id: wire
    resource: "repo:src/py/vertebra/extensions/broker/dbrpc.py::DBRPCRequest"
    title: "Broker request layout"
  - id: provider
    resource: "repo:src/py/vertebra/agent/providers/_http.py::ProviderTransport"
    title: "Provider streaming"
  - id: config
    resource: "repo:src/py/vertebra/build/codegen/plugin.py::CodegenConfig"
    title: "Generation options"
  - id: grpc
    resource: "repo:src/py/vertebra/extensions/grpc/registry.py::GrpcServiceRegistry"
    title: "Service dispatch"
  - id: events
    resource: "repo:src/ts/vertebra-client/src/sse.ts::SseClient"
    title: "Event stream lifecycle"
  - id: cache
    resource: "repo:src/ts/vertebra-client/src/internal/query_cache.ts::QueryCache"
    title: "Query ownership and invalidation"
---
# Vertebra limitations and support

## 1. Specification, Context & Provenance

<!-- truth: start -->
Applications need support claims they can reproduce. Correct claims already disproved by the implementation first. Remove remaining limitations only when public behavior passes the corresponding check.

BigQuery registers its Alembic implementation directly. Storage rejects parent segments while collapsing redundant separators and dot segments.[^dialect][^keys]

The broker uses a fixed binary header and positional payloads. Its protocol change requires a coordinated restart.[^ops][^wire] Presigned downloads use a separate anonymous client.[^download]

The registry owns service dispatch. The React cache owns request state. Reuse their logic without sharing application state across requests.[^grpc][^cache]
<!-- truth: end -->

The [chapter catalog](chapters/index.md) orders the work by subsystem. The support baseline and final release check bookend the implementation.

## 2. Requirements, Concrete Contracts & Architecture

### R1. Match claims to behavior

Document self-contained dialects and Django backends, transaction support, Spangres two-phase limits, and key normalization. Keep the accurate DuckDB dialect description. Remove the obsolete claim that BigQuery registration imports `sqlalchemy_bigquery.base`.[^dialect] Verify runtime, dispatch, telemetry, agent, database, code generation, and client claims against their implementations before editing.

### R2. Preserve values and separate TLS identities

Reject lossy Sybase rescaling and unknown Spanner types. Preserve Db2 decimal precision, nested DuckDB UTC values, and all BigQuery writer errors. Reuse a named in-memory catalog within one process without opening a file. Test Spangres SEARCH and CYCLE classification locally and syntax acceptance on an opted-in Spangres database. Use the Spanner emulator separately for lazy transaction start, commit and rollback.

Databricks accepts paired `client_cert_pem` and `client_key_pem` values of type `bytes | str | None`. Default `tls_profile` to `compatible`, with `strict` available over HTTPS. Reject incomplete pairs and plaintext identity use. Only workspace REST and Thrift clients receive the identity. Disable authenticated redirects. Keep downloads and redirect hops free of workspace credentials.[^download] Partition pools by identity fingerprint and profile and redact secrets.

Classify transient Thrift failures, expose Redis replica and redirect options, and resolve cloud CAs from the final host. Check SQLSpec import isolation and resolve exception callback arity outside the error path.

### R3. Return complete results across the broker

Upgrade Python, Rust, and PostgreSQL, MySQL, SQLite, DuckDB, SQL Server, Oracle, Db2, and Sybase capsules together. DBRPC v2 keeps the 23-byte little-endian `<HBQIQ` header and operations 1 through 9, including savepoint 6. Release uses 10 and rollback-to uses 11.[^ops][^wire]

Keep positional MessagePack arrays. Append `named_params: dict[str, Any] | None` after `chunk_rows`, mutually exclusive with non-null `params`. Reject unsupported named binding before execution. Append `version: int`, `has_more: bool`, and `sqlstate: str | None` after `error_message`. Reject inconsistent header and body fields before dispatch. Reject unmatched response IDs or versions before consuming results. No v1 fallback.

Consume row and Arrow batches through the final `has_more=false` result. Restore typed database errors. Keep transactions local when both routing fields are absent and reject partial routing. Rebind sync and async sessions alike. Validate pool bounds, renew active leases, isolate partition wakeups, and invalidate only affected cached statements. Prefer explicit attachment settings. Fail host startup after five seconds. Count successful rollbacks only and return zero metrics for inactive partitions.

### R4. Keep agent and APEX operations accountable

Expose frame, buffer, and timeout limits and cap provider loops at `max_hops=16` by default.[^provider] Preserve keyless local use. Reject tool results without IDs. Report unknown usage when totals are incomplete. Cover Anthropic headers, Bedrock tool errors and caching, Google history and safety settings, and Responses instructions and continuation.

Reserve exact A2UI names, support custom catalog URIs, typed payloads, URI lists, and template resets. Validate workflow step schemas and timeouts. Preserve sanitized failure context. Require complete APEX bindings or explicit dry runs. Enforce mutation confirmation, ETags, handoff claims, and nonnegative amounts. Encode ORDS paths, resolve local schemas, propagate trace context, close owned clients, and clear session metadata on exit.

### R5. Preserve schemas and transport semantics

Honor `CodegenConfig` output flags, route filters, document metadata, and Protobuf package and service settings on initial generation and reload[^config]. Preserve aliases, defaults, constraints, recursion, distinct names, channel directions, and Protobuf map keys, enums, imports, streams, and oneof groups. Exclude injected parameters. Version procedure contracts by signature and exposure flags. Require explicit application registration for MCP and gRPC independently of stub generation.

Choose Web text or binary framing before matching the native gRPC prefix. Select Protobuf, MessagePack, or JSON separately.[^grpc] Limit decoded messages to 4 MiB unless explicitly disabled with `None`. Decode padded Base64 groups across arbitrary boundaries. End every Web response, including errors, with one `0x80` frame containing lowercase metadata names and CRLF lines. Preserve native trailers. Return `UNIMPLEMENTED` for Web client and bidirectional streams. Support repeated and binary metadata, gzip, interceptors, optional health and reflection, and disconnect cancellation before the first yield.

### R6. Respect client ownership and replay rules

Retry only replayable GET or HEAD requests or replayable requests with explicit opt-in or an idempotency key. Explicit false wins. Preserve fetch options and origin checks for CSRF. Require a base URL outside browsers. Copy WASM results before releasing memory under a declared ABI. Check six Arrow magic bytes separately from padding.

Validate SSE status and media type. Support abort, pause, JSON parsing, and reconnect reset. An inherited event ID does not identify a duplicate.[^events] Bound WebSocket connection time, handle acknowledgments and errors, reject ambiguous live updates, and refresh store misses. Isolate MCP negotiation from caller cancellation and close only owned transports. Cover session fallback, A2A errors, workflow subscriptions, ACP limits, A2UI validation, WebMCP registration, APEX mutations, trace headers, HMR, HTMX, and Vite cleanup.

### R7. Isolate query state across frameworks

Move `QueryCache` to `internal/query_cache.ts` and create instances with `createQueryCache` per provider, app, context, or injector.[^cache] Share implementation only. Support glob and predicate invalidation, deduplicated requests, refresh, and cancellation when the last subscriber leaves. Opt in to versioned SSR transfer of fulfilled, explicitly safe JSON data only. Reject unknown versions. Never transfer errors, promises, or credentials. Expose SSE and subscription lifecycles in React, Vue, Svelte, and Angular.

### Alternatives Considered

Scores range from 1 to 5. Higher depth hides more policy. Higher locality means fewer places to edit. Counts refer to framework bindings around `repo:src/ts/vertebra-client/src/internal/query_cache.ts::QueryCache`.[^cache]

| Interface | Depth | Locality | Adapters | Decision |
| --- | --- | --- | --- | --- |
| Shared factory with scoped instances | 5 | 5 | 4 | Choose. One invalidation rule and independent request lifetimes. |
| Four framework-owned implementations | 2 | 1 | 4 | Reject. Every cancellation fix needs four implementations. |
| Process-wide cache with a common accessor | 4 | 5 | 4 | Reject. Equal keys can return another request's data. |

### Non-Goals

Keep OS and vendor constraints, optional dependency isolation, and the workflow watchdog's checkpoint TTL role. Defer additional remote sandboxes and chat bots. Do not add a cache compatibility module or mixed-version broker operation.

### Failure Modes

Quarantine leases on failed cancellation and record sanitized diagnostics. Stop dispatch on incompatible frames. Drain work before upgrading the broker, workers, and capsules. Restart them together. If interoperability fails, drain again and restore the entire previous set. Never retry a mutation with an exhausted body or let a stale cache completion replace newer data.

## 3. Documentation & OKF Knowledge Plan

Chapter 1 updates `docs/usage/extensions.md`, `docs/usage/storage.md`, the TypeScript client skill, and affected records under `.agents/bundles/knowledge/domains/`. Chapters 2 through 6 supply regression evidence. Chapter 7 checks every remaining limitation against that evidence and records public changes and the coordinated DBRPC migration under Unreleased in `docs/changelog/index.md`.

## 4. Requirement-to-Task Traceability Matrix

Each row covers the indicated chapter's worksheets starting at `t01`. The chapter spec assigns individual checks to tasks.

| Requirement | Chapter task group | Observable acceptance |
| --- | --- | --- |
| R1 | `ch01-public-guides` | Guides match registration and normalized key examples. Remaining platform exceptions are explicit. |
| R2 | `ch02-drivers-and-runtime` | A second origin sees no identity or bearer. Two connections see the same named catalog and leave no file. Narrowing rejects lost digits. |
| R3 | `ch03-shm-broker` | Cross-language fixtures agree byte for byte. Wrong versions never execute. Both result formats return all rows. Failed recovery leaves the success counter unchanged. |
| R4 | `ch04-agent-and-apex` | Missing tool IDs and invalid steps fail before I/O. Partial usage stays unknown. Stale mutations fail and pooled sessions return clean. |
| R5 | `ch05-codegen, ch06-grpc-transport` | Generated clients compile. Web errors decode to one terminal status across split input. Native clients receive transport trailers. |
| R6 | `ch07-ts-sdk-core` | Retrying a consumed body sends nothing further. Two events sharing an inherited ID arrive. One abort leaves another MCP caller active. |
| R7 | `ch08-ts-framework-adapters, ch09-limitation-records-and-release` | Two SSR requests with equal keys stay isolated. All four adapters release subscriptions and timers on teardown. Published claims match passing checks. |

## 5. Implementation Plan

Run independent chapters concurrently across parallel APFS CoW worktree lanes (`ch01`–`ch07` in parallel, `ch08` after `ch07` realtime core, and `ch09` after all lanes merge). Pair each behavior with its public regression test. Rebuild native modules with `make dev` before Python integration checks.

- For R1 and R7, run strict OKF validation and `make docs`.
- For R2 and R3, run `make rs-test` in an isolated environment and the Databricks, DuckDB, Sybase, Db2, Redis, and Valkey `make <engine>-test` targets. Run emulator checks separately and report skipped live coverage.
- For R2 through R5, run `uv run --no-sync ruff check src/py/vertebra` and the focused suites below. Include `test_shm_broker.py` and `test_transport.py` for recovery and routing.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/{broker,apex,grpc} src/py/tests/unit/build/codegen src/py/tests/unit/agent src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py src/py/tests/unit/server
```

- For R6 and R7, run `make ts-test` including `src/ts/vertebra-client/tests/realtime.test.ts` and the React, Vue, Svelte, and Angular suites.
- Before release, run `make dev`, `make lint-all`, `make test`, `make docs`, and strict OKF validation on the same revision. Keep unresolved failures in the support records.

- [x] [53b0e2f2] [ch01-public-guides](chapters/ch01-public-guides/spec.md)
- [ ] [ch02-drivers-and-runtime](chapters/ch02-drivers-and-runtime/spec.md)
- [x] [fe81a128] [ch03-shm-broker](chapters/ch03-shm-broker/spec.md)
- [x] [b3da0c30] [ch04-agent-and-apex](chapters/ch04-agent-and-apex/spec.md)
- [x] [b3da0c30] [ch05-codegen](chapters/ch05-codegen/spec.md)
- [ ] [ch06-grpc-transport](chapters/ch06-grpc-transport/spec.md)
- [x] [e41538a8] [ch07-ts-sdk-core](chapters/ch07-ts-sdk-core/spec.md)
- [x] [e41538a8] [ch08-ts-framework-adapters](chapters/ch08-ts-framework-adapters/spec.md)
- [ ] [ch09-limitation-records-and-release](chapters/ch09-limitation-records-and-release/spec.md)

## 6. Current State & Remaining Plan Snapshot

Chapters `ch01`, `ch03`, `ch04`, `ch05`, `ch07`, and `ch08` are completed, reviewed, and merged. Lane 2 (`ch02` and `ch06`) is under final review before merge and `ch09` closeout.
