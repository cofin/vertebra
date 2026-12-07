---
okf_version: "0.2"
kind: spec
flow_id: native-http-and-data-ergonomics
title: Native HTTP Middleware, Request Logging, Stores & Sessions, Alchemy Plugin, and Ergonomic Queues
description: Native Vertebra middleware and Rust ingress offload (#274), structured RequestLoggingConfig (#276), KeyValueStoreProtocol with SQLSpecStore/SQLAlchemyStore and ServerSideSessionConfig (#273), native AlchemyPlugin with OpenAPI DI/generic pagination (#272 + AA 1.13.0b5), and ergonomic callable @task with DI-in-Tasks, introspection, events, SQLite backend, and vtb queues CLI (#275 + litestar-queues 0.16.0).
state: in_progress
has_chapters: false
branch: feat/native-http-and-data-ergonomics
base_commit: dae8a655
tags:
  - middleware
  - logging
  - alchemy
  - openapi
  - stores
  - sessions
  - queues
  - di
sources:
  - id: app
    path: ../../../../src/py/vertebra/framework/_app.py
  - id: openapi
    path: ../../../../src/py/vertebra/framework/openapi.py
  - id: stores
    path: ../../../../src/py/vertebra/framework/stores.py
  - id: queues
    path: ../../../../src/py/vertebra/framework/queues/service.py
  - id: http_response
    path: ../../../../src/rs/vertebra-http/src/response.rs
---

# Native HTTP Middleware, Request Logging, Stores & Sessions, Alchemy Plugin, and Ergonomic Queues

## Summary

Delivers five cohesive framework and data-layer capabilities on native `Vertebra` applications while preserving zero-overhead fast paths when optional features are unconfigured[^app][^http_response]:

1. **Native Middleware, Rust Ingress Offload, Peer IP & Allowed Hosts (`#274`)**: `Vertebra(middleware=...)`, `Router`/`Controller`/`Route` middleware chains, `CORSConfig`, `CompressionConfig`, `ProxyHeadersConfig`, `AllowedHostsConfig`, HTTP/3 peer socket IP plumbing, `Request.scheme`/`Request.host`/`Request.from_parts(..., client=...)`, `Response.append_header`, native `OffloadPlan` emission to `vertebra-http`, and Python fallback execution inside `TestClient`[^http_response].
2. **Structured Request Logging (`#276`)**: `RequestLoggingConfig` with selectable request/response fields, case-insensitive header/cookie/body redaction, precompiled `exclude_paths`, W3C `trace_id`/`span_id` and `x-request-id` injection in `vertebra-http` off-GIL and Python fallback.
3. **Key-Value Store Protocol, SQL Stores & Server-Side Sessions (`#273`)**: `@runtime_checkable KeyValueStoreProtocol`, standalone `SQLSpecStore` (zero `litestar` import) and `SQLAlchemyStore` (zero `advanced_alchemy`/`litestar` import), and `ServerSideSessionConfig` (`__Host-` default when `secure=True`, HMAC-SHA256 signed session cookies, sliding expiration, `rotate_id()`, DI `Session` provider)[^stores].
4. **Native `AlchemyPlugin` & OpenAPI DI/Generic Pagination Prerequisite (`#272` + AA `1.13.0b5`)**: `OpenAPISpecBuilder` query/path/header/cookie & transitive DI parameter emission plus parameterized generic schema support (`OffsetPagination[T]`, `CursorPagination[T]`, `list[T]`)[^openapi]; native `AlchemyPlugin(InitPlugin, CLIPlugin, OpenAPISchemaPlugin)` reusing `advanced_alchemy.utils.dependencies`, dual HTTP (`before_send`/`after_exception`) + non-HTTP (queue/procedure generator) request-scoped session lifecycle, `create_service_provider`, `create_filter_dependencies`, RFC 9457 exception handlers, and `vtb db` (all 19 `advanced_alchemy.cli` commands including `shell`).
5. **Ergonomic Callable `@task`, DI-in-Tasks, Introspection, Events, SQLite Queue Backend & `vtb queues` CLI (`#275` + `litestar-queues 0.16.0`)**: Callable `Task[P, T]` (`.enqueue`, `.aenqueue`, `.enqueue_sync`, `.using`, `.defer`, auto-registration, `discover_tasks`), first-class DI in `@task` and `QueueService` (fixing `run_next()` DI bypass, excluding DI params from payloads & `unique_by="arguments"`, rejecting caller DI overrides at enqueue time with `TypeError`), `TaskExecutionContext` / `get_current_task_context()`, `NonRetryableError`, `JobCancelledError`, task introspection/control/DLQ/events/SSE streaming, `BackgroundResponse` after-response enqueue, native `SQLiteQueueBackend`, and `vtb queues` CLI[^queues].

## Task Checklist

- [x] [45766734] [t01: Rust Ingress Peer IP, Proxy Headers, Allowed Hosts, Structured Access Log & PyO3 Request/Response](tasks/t01-rust-ingress-peer-proxy-hosts-logging.md)
- [x] [e2429ec4] [t02: OpenAPISpecBuilder Parameter Emission and Generic Pagination Schemas](tasks/t02-openapi-params-and-generic-pagination.md)
- [x] [38273b9b] [t03: KeyValueStoreProtocol, SQLSpecStore, and SQLAlchemyStore](tasks/t03-kv-store-protocol-and-sql-stores.md)
- [x] [1801c05d] [t04: Native SQLite Queue Store and SQLiteQueueBackend](tasks/t04-sqlite-queue-store-and-backend.md)
- [x] [8258a4d0] [t05: Native Middleware Pipeline, Offload Wiring, and RequestLoggingConfig](tasks/t05-native-middleware-offload-and-logging.md)
- [x] [2d8a55a0] [t06: Callable @task, DI-in-Tasks, Events, Introspection, and vtb queues CLI](tasks/t06-queues-task-di-events-introspection.md)
- [x] [2b3d486a] [t07: Native AlchemyPlugin, Service/Filter Providers, RFC 9457 Errors, and vtb db CLI](tasks/t07-native-alchemy-plugin-and-cli.md)
- [x] [c99477f8] [t08: ServerSideSessionConfig, Session Middleware, and SessionPlugin](tasks/t08-server-side-sessions.md)
- [x] [37dc9f55] [t09: BackgroundResponse After-Response Enqueue and Async Direct-Submit Hook Wiring](tasks/t09-background-response-and-direct-submit-wiring.md)
- [x] [c2cfa6da] [t10: User Guides, CLI Reference Sync, and Changelogs](tasks/t10-spec3-docs-and-changelog.md)

## Verification Gate

- `gmake dev` (rebuild `_vertebra` after `t01`), `gmake lint-py`, `gmake lint-rs`, `gmake stubtest` (13/13), `gmake lint-ts`, `gmake docs`
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http -p vertebra-py`
- Full Python unit suite (`uv run --no-sync pytest src/py/tests/unit -n auto --dist loadfile -q --tb=short`)
- Dual independent read-only review (`code-reviewer` + `quality-reviewer`) and remediation before archive.

[^app]: `src/py/vertebra/framework/_app.py`
[^openapi]: `src/py/vertebra/framework/openapi.py`
[^stores]: `src/py/vertebra/framework/stores.py`
[^queues]: `src/py/vertebra/framework/queues/service.py`
[^http_response]: `src/rs/vertebra-http/src/response.rs`
