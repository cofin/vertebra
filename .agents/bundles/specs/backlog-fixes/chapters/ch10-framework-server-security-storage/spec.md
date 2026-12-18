---
type: Spec
flow_id: backlog-fixes
parent_flow: backlog-fixes
chapter_id: ch10-framework-server-security-storage
title: "Framework, Server, Security, and Storage"
description: "Resolve backlog issues #513-#523 and #525-#528 across security rate limits/CSRF/sessions/WebSockets, multi-app plugin/store lifecycles, static Range responses, server streaming/middleware/mounts/guards/heap profiling, custom path parameter types, and object storage timeouts/create-only multipart/CMEK presigning/ranged SHA-256 verification."
status: draft
state: completed
planning_status: complete
depends_on_chapters:
  - ch07-redis-valkey-cloud-tls-driver-api
  - ch08-queues-broker-shm-cache-pubsub
replan_trigger: null
has_chapters: false
chapters: []
current_chapter: ch10-framework-server-security-storage
current_task: null
planning_quality: standard
planning_degraded_reason: null
kind: Spec
parent_prd: null
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
last_reviewed_commit: ca739c62e
created_at: "2026-12-15T22:45:00Z"
tags:
  - framework
  - server
  - security
  - storage
  - routing
sources:
  - id: root-spec
    resource: "repo:.agents/bundles/specs/backlog-fixes/spec.md"
    title: "Backlog Fixes Stacked PR Suite Root Specification"
  - id: security-config
    resource: "repo:src/py/vertebra/framework/security/config.py::RateLimitConfig"
    title: "Security, CSRF, and rate-limit configuration structs"
  - id: security-csrf
    resource: "repo:src/py/vertebra/framework/security/csrf.py::CsrfMiddleware"
    title: "Signed double-submit CSRF token issuance and verification"
  - id: security-sessions
    resource: "repo:src/py/vertebra/framework/security/sessions.py::KVSessionStore"
    title: "Server-side KV and SQLSpec session store and account index"
  - id: ws-bridge
    resource: "repo:src/py/vertebra/server/protocols/asgi/ws_bridge.py::AsgiWebSocketRegistry"
    title: "ASGI WebSocket connection registry and handshake security"
  - id: framework-stores
    resource: "repo:src/py/vertebra/framework/stores.py::StoresPlugin"
    title: "Application key-value stores and StoresPlugin"
  - id: static-fallback
    resource: "repo:src/py/vertebra/framework/frontend/static.py::_build_file_response"
    title: "Python fallback static file and SPA middleware"
  - id: server-coercion
    resource: "repo:src/py/vertebra/server/responses/coercion.py::_runs_before_send"
    title: "Response coercion, direct submission, and before_send dispatch"
  - id: server-batch
    resource: "repo:src/py/vertebra/server/dispatch/batch.py::_run_worker_middleware_request"
    title: "Worker middleware pipeline and batch dispatch"
  - id: app-routing
    resource: "repo:src/py/vertebra/framework/app/routing.py::mount_subapp"
    title: "Route registration, collision detection, and sub-app mounting"
  - id: http-profile
    resource: "repo:src/rs/vertebra-http/src/profile.rs::ProfileEndpoint"
    title: "Rust HTTP /debug/pprof diagnostic endpoint"
  - id: core-router
    resource: "repo:src/rs/vertebra-core/src/router.rs::normalize_typed_path"
    title: "Rust matchit router typed path segment normalization"
  - id: py-router
    resource: "repo:src/py/vertebra/framework/routing/router.py::_compile_path_template"
    title: "Python Router path parameter compilation and coercion"
  - id: storage-engine
    resource: "repo:src/rs/vertebra-storage/src/store/engine.rs::ObjectStoreEngine"
    title: "Rust object store engine, conditional writes, and range reads"
  - id: storage-signing
    resource: "repo:src/rs/vertebra-storage/src/signing.rs::build_gcs_v4_canonical_request"
    title: "GCS V4 presigned URL canonical request builder"
---

# Chapter 10: Framework, Server, Security, and Storage

<!-- truth: start -->
- Resolves issues `#513`–`#523` and `#525`–`#528` in one stacked PR after `ch07` and `ch08`, leaving shared `AGENTS.md`, `CHANGELOG.md`, and `.agents/bundles/knowledge/**` updates to `ch12`[^root-spec].
- Wires `vertebra.cache` URLs (`shm://`, `redis://`, `valkey://`, `memory://`) into default rate-limit buckets (`#513`), adds optional CSRF token TTL expiry and session-ID binding (`#514`), makes `KVSessionStore` account-index writes atomic and adds periodic WebSocket session rechecks (`#515`)[^security-config][^security-csrf][^security-sessions][^ws-bridge].
- Reference-counts shared stores across multiple `Vertebra` applications and isolates or rejects non-reentrant multi-app plugin reuse (`#516`), and adds streamed `Range` (`206`/`416`) handling to the Python static fallback (`#517`)[^framework-stores][^static-fallback].
- Runs `before_send` and telemetry spans consistently on streaming, tuple, Arrow, and storage responses (`#518`), and preserves streaming and async generator cleanup through Python middleware (`#519`)[^server-coercion][^server-batch]. Fixes mount/plugin registration order (`#520`), hardens guard/error/task-context dispatch (`#521`), enables opt-in auth-guarded `/debug/pprof/heap` (`#522`), and adds custom path parameter converters (`#523`)[^app-routing][^http-profile][^core-router][^py-router].
- Exposes configurable `request_timeout_seconds` and `connect_timeout_seconds` on object stores (`#525`), verifies and hardens `rename_if_not_exists` and create-only multipart (`LocalCreateOnlyUpload` / `MemoryCreateOnlyUpload`) behavior (`#526`), binds `x-goog-encryption-kms-key-name` into presigned GCS `PUT` signatures (`#527`), and validates `expected_sha256` on `get_range` (`#528`)[^storage-engine][^storage-signing].
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Scope & Issue Mapping

This chapter resolves 15 open backlog issues across `framework/`, `server/`, `routing/`, and `storage/`[^root-spec]:

- **`#513` (`ch10:t01`)**: Support `vertebra.cache` URL-backed default rate-limit buckets (`CacheRateLimitStore` + `RateLimitConfig.store_url`) across multi-worker deployments[^security-config].
- **`#514` (`ch10:t02`)**: Add optional TTL expiration (`ttl_seconds`) and session-ID binding (`bind_session`) to signed CSRF tokens in `CsrfMiddleware` and `SecurityPlugin`[^security-csrf][^security-config].
- **`#515` (`ch10:t03`, `ch10:t04`)**: Make `KVSessionStore` account-index updates atomic under concurrent mutations and run periodic session validity rechecks on active WebSocket connections in `AsgiWebSocketRegistry`[^security-sessions][^ws-bridge].
- **`#516` (`ch10:t05`, `ch10:t06`)**: Prevent premature store closure across apps via reference counting in `Vertebra.shutdown` / `StoresPlugin`, isolate per-app `InertiaPlugin` / `SecurityPlugin` state, and fail fast on non-reentrant `QueuePlugin` reuse[^framework-stores].
- **`#517` (`ch10:t07`)**: Add single-range HTTP `Range` (`206 Partial Content`, `416 Range Not Satisfiable`) chunked streaming to `StaticFilesPlugin` and `SPAPlugin` Python fallback[^static-fallback].
- **`#518` (`ch10:t08`)**: Ensure `before_send` hooks and `TelemetryPlugin` spans execute cleanly on streaming, tuple, Arrow, and `StreamingStorageResponse` results[^server-coercion].
- **`#519` (`ch10:t09`)**: Preserve streaming delivery when Python middleware inspects, mutates, or wraps a stream response and close dropped async generators cleanly[^server-batch].
- **`#520` (`ch10:t10`)**: Fix mount prefix normalization, conflict detection, lazy mount resolution, and `on_app_init` / `receive_route` ordering across mounted apps[^app-routing].
- **`#521` (`ch10:t11`)**: Route guard exceptions through configured exception handlers and `before_send`, guard nested exception fallback re-entry, and preserve `contextvars` across dispatched handlers and background tasks.
- **`#522` (`ch10:t12`, `ch10:t13`)**: Expose an opt-in, Bearer-guarded `/debug/pprof/heap` endpoint in `vertebra-http` and Python `ZPagesRegistry` (`tracemalloc` snapshot) with zero overhead when disabled[^http-profile].
- **`#523` (`ch10:t14`, `ch10:t15`)**: Support custom path parameter converters beyond built-in types across `vertebra-core` (`normalize_typed_path`), `vertebra-py`, Python `Router` / `Vertebra`, dispatch extraction, and OpenAPI schema generation[^core-router][^py-router].
- **`#525` (`ch10:t16`)**: Expose configurable `request_timeout_seconds` and `connect_timeout_seconds` (preserving `300s` / `10s` defaults) across Rust `ObjectStoreEngine` and Python storage configs[^storage-engine].
- **`#526` (`ch10:t17`)**: Verify and harden conditional `rename_if_not_exists` and create-only multipart (`LocalCreateOnlyUpload`, `MemoryCreateOnlyUpload` with `PutMode::Create`) behavior where supported by `object_store` and record provider parity notes for `ch12`[^storage-engine].
- **`#527` (`ch10:t18`)**: Include and sign `x-goog-encryption-kms-key-name` in canonical headers for presigned GCS `PUT` URLs when `kms_key_name` is configured[^storage-signing].
- **`#528` (`ch10:t19`, `ch10:t20`)**: Validate `expected_sha256` on `get_range` across Rust `ObjectStoreEngine`, PyO3 `_storage`, `_storage.pyi`, `SyncObjectStore`, and `AsyncObjectStore`[^storage-engine].

### 1.2 Coordination & File Ownership

- `ch10` executes after `ch07` (`storage/config.py`, `store/config.rs`, `store/engine.rs` TLS profile) and `ch08` (`cache/` invalidation and `queues/` stores).
- Tasks editing shared files (`security/config.py`, `security/plugin/core.py`, `framework/app/core.py`, `dispatch/batch.py`, `store/engine.rs`, `vertebra-storage/src/lib.rs`, `vertebra/_storage.pyi`) are sequenced via `depends_on` so no two ready tasks edit the same file.
- Shared documentation (`CHANGELOG.md`, `AGENTS.md`, and `.agents/bundles/knowledge/**` limitation chapters) stays untouched in `ch10`; tasks record limitation deltas in worksheet notes for `ch12`.

## 2. Requirements, Concrete Contracts & Architecture

### Requirements (`C10.R1`..`C10.R15`)

- **`C10.R1` (`#513` -> `ch10:t01`)**: Add `store_url: str | None = None` on `RateLimitConfig`[^security-config], implement `CacheRateLimitStore` wrapping `AsyncCacheStore` atomic `incr` / `touch` windows in `rate_limit.py`, and resolve `store_url` in `SecurityPlugin.on_app_init`.
- **`C10.R2` (`#514` -> `ch10:t02`)**: Add `ttl_seconds: float | None = None` and `bind_session: bool = False` on `CsrfConfig`[^security-config]; embed issued-at timestamps in `CsrfMiddleware.generate_token`, enforce expiration and `binding` in `verify_tokens`[^security-csrf], and pass the active session ID from `SecurityPlugin` when `bind_session=True`.
- **`C10.R3` (`#515` -> `ch10:t03`, `ch10:t04`)**: Guard `KVSessionStore` account-index mutations with atomic `set_if_absent` / per-account lock retry so concurrent updates do not drop sessions[^security-sessions]. Wire the existing `refresh_interval`, `current_security_epoch`, `revocation_source`, and `snapshot_refresher` fields on `WebSocketSecurityConfig` into `AsgiWebSocketRegistry` to close revoked or expired connections cleanly[^ws-bridge].
- **`C10.R4` (`#516` -> `ch10:t05`, `ch10:t06`)**: Track store acquisition reference counts across `Vertebra` instances so `shutdown()` closes shared stores only on the last app exit[^framework-stores]. Isolate per-app `InertiaPlugin` middleware/SSR bindings and `SecurityPlugin` per-app session-cookie state while failing fast when a non-reentrant `QueuePlugin` is bound to multiple apps.
- **`C10.R5` (`#517` -> `ch10:t07`)**: Parse single byte `Range` headers in `_build_file_response` (`static.py`)[^static-fallback], emit `Accept-Ranges: bytes`, `Content-Range`, and `206` (or `416` on unsatisfiable/malformed ranges), and stream byte ranges in bounded chunks through a `Response`-compatible middleware streaming carrier registered in `batch.py` instead of `read_bytes()`.
- **`C10.R6` (`#518` -> `ch10:t08`)**: Update `_runs_before_send`, `_submit_coerced`, `_await_async_item`, and `_dispatch_stream` in `coercion.py` and `streaming.py` so `before_send` hooks and `TelemetryPlugin` spans run before sending headers on streaming, tuple, Arrow, and `StreamingStorageResponse` results and record accurate completion status[^server-coercion].
- **`C10.R7` (`#519` -> `ch10:t09`)**: Preserve streaming delivery across `_compile_worker_middleware_pipeline` and `_run_worker_middleware_request` (`batch.py`) and `MountedAppRunner` (`nested.py`) when middleware modifies headers or wraps a stream response placeholder, and always close unconsumed async generators on replacement or cancellation[^server-batch].
- **`C10.R8` (`#520` -> `ch10:t10`)**: Enforce consistent mount prefix normalization, duplicate/overlapping mount conflict detection, and lazy mount spec validation in `app/routing.py` and `mounts/spec.py`[^app-routing], and preserve deterministic `on_app_init` / `receive_route` ordering in `app/plugins.py`.
- **`C10.R9` (`#521` -> `ch10:t11`)**: Route guard exceptions through configured exception handlers and `before_send` in `guards.py`, prevent infinite re-entry in `exceptions.py` fallback handling, and propagate `contextvars.copy_context()` into background tasks in `background.py`.
- **`C10.R10` (`#522` -> `ch10:t12`, `ch10:t13`)**: Serve opt-in, Bearer-authorized `/debug/pprof/heap` in `ProfileEndpoint` / `intercepts.rs` (`vertebra-http`)[^http-profile] and `ZPagesRegistry` (`platform.py`) capturing `tracemalloc` / process heap snapshots while keeping heap profiling disabled by default (`0` overhead).
- **`C10.R11` (`#523` -> `ch10:t14`, `ch10:t15`)**: Allow custom path parameter converter names in `vertebra-core/src/router.rs` and `vertebra-py/src/router.rs`[^core-router]; add `register_param_type` on `Router` and `Vertebra`, wire converter coercion in `router.py` and `compiled.py`, and emit OpenAPI parameter schemas in `openapi.py`[^py-router].
- **`C10.R12` (`#525` -> `ch10:t16`)**: Add `request_timeout_seconds` and `connect_timeout_seconds` options across `store/config.rs`, `store/engine.rs`, and `storage/config.py`, forwarding them to `build_http_client_options` while preserving `300s` / `10s` defaults[^storage-engine].
- **`C10.R13` (`#526` -> `ch10:t17`)**: Verify and harden conditional `rename_if_not_exists` (`rename_with_options`) and create-only multipart (`LocalCreateOnlyUpload`, `MemoryCreateOnlyUpload` with `PutMode::Create`) contracts in `store/engine.rs` and `store/multipart.rs`, testing single-winner races and provider error semantics[^storage-engine].
- **`C10.R14` (`#527` -> `ch10:t18`)**: Add `kms_key_name` to `GcsSignConfig` and `build_gcs_v4_canonical_request` (`signing.rs`), expose it via PyO3 (`lib.rs`) and `_storage.pyi`, and forward `GCSConfig.kms_key_name` in `storage/signing.py` so presigned GCS `PUT` URLs sign `x-goog-encryption-kms-key-name`[^storage-signing].
- **`C10.R15` (`#528` -> `ch10:t19`, `ch10:t20`)**: Accept `expected_sha256` on `get_range` in `store/engine.rs`, PyO3 `lib.rs`, `_storage.pyi`, `SyncObjectStore`, and `AsyncObjectStore`, raising `IntegrityError` on digest mismatch[^storage-engine].

### Non-Goals

- Do not edit `CHANGELOG.md`, `AGENTS.md`, or `.agents/bundles/knowledge/**` limitation files (`ch12` owns shared docs and limitation chapters).
- Do not add `test_*remediation*.py` or `test_*audit*.py` files; place every test in canonical existing test modules.
- Do not require live cloud object-storage, Redis, or Valkey servers in unit suites; test remote HTTP/GCS/S3 contracts with local loopback harnesses, `memory://`, `file://`, and `shm://` stores.

### Failure Modes

- **Breaking `TelemetryPlugin` address-reuse span safety (`#518`)**: Existing `test_plugin.py` tests guard against open spans leaking across request address reuse. Running `before_send` before header flush on streaming, tuple, Arrow, and storage responses must still guarantee span closure on both normal completion and error/cancellation paths.
- **Middleware stream leak (`#519`)**: When Python middleware replaces a stream response placeholder with an error or buffered response, failing to call `aclose()` on the abandoned async generator leaks resources (such as DB cursors or file handles).
- **Custom path parameter collisions (`#523`)**: Allowing arbitrary `{name:custom}` tokens in Rust `normalize_typed_path` must still reject empty names, empty types after `:`, or invalid `{...}` syntax so malformed route templates continue raising `ValueError`.
- **Unbounded `tracemalloc` overhead (`#522`)**: Heap profiling must stay disabled unless `ProfileConfig.enabled` is true; Python `tracemalloc` snapshots should start on demand or remain zero-cost when disabled.

### Alternatives Considered

| Decision | Selected Shape | Alternatives Rejected | Trade-Off (Module Depth, Locality, Adapter Count) |
| --- | --- | --- | --- |
| Cache-backed default rate limits (`#513`) | Add `CacheRateLimitStore` over `AsyncCacheStore` in `rate_limit.py` and `store_url` on `RateLimitConfig`[^security-config] | (B) Duplicate raw Redis/Valkey/SHM drivers inside `security/rate_limit.py`; (C) Require callers to construct `RedisRateLimitStore` manually | **Depth:** high (one `RateLimitStore` adapter covers `shm://`, `redis://`, `valkey://`, `memory://`); **Locality:** isolated to `rate_limit.py`, `config.py`, `plugin/core.py`; **Adapters:** `1` store class vs `4+` duplicated backend implementations. |
| Custom path parameter types (`#523`) | Validate syntax in Rust `normalize_typed_path`[^core-router] and run registered converters + OpenAPI schema lookup in Python `Router`/`compiled.py`[^py-router] | (B) Register Python regex/callables into Rust FFI `Router` on every route insert; (C) Bypass Rust router for routes with custom converters | **Depth:** high (matchit keeps static routing speed while Python performs zero-FFI typed coercion); **Locality:** `router.rs`, `router.py`, `compiled.py`, `openapi.py`; **Adapters:** `0` FFI callback bridges across GIL/3.14t boundaries. |
| `before_send` on streaming/special returns (`#518`) | Run `before_send` on initial metadata/response object before flushing headers in `coercion.py`/`streaming.py`[^server-coercion] | (B) Buffer entire streams and Arrow tables in memory before `before_send`; (C) Run `before_send` only after stream EOF (`_notify_direct_submit`) | **Depth:** high (preserves zero-buffer streaming while letting `before_send` mutate headers and close spans); **Locality:** `coercion.py`, `streaming.py`, `telemetry.py`; **Adapters:** `0` buffering wrappers, whereas (B) destroys streaming memory bounds and (C) drops `traceparent` headers from wire responses. |

## 3. Documentation & OKF Knowledge Plan

Checklist status: `[0/1 chapter doc note planned]`

| Target | Planned Update | Owning Task |
| --- | --- | --- |
| `ch12-packaging-and-docs` handoff notes | Record resolved plugin/security/server/storage limitations (`plugin-limitations.md`, `server-runtime-limitations.md`, `object-storage-limitations.md`) in task notes for `ch12` `#529` cleanup | `ch10:t01`, `ch10:t02`, `ch10:t03`, `ch10:t04`, `ch10:t06`, `ch10:t07`, `ch10:t08`, `ch10:t09`, `ch10:t12`, `ch10:t15`, `ch10:t16`, `ch10:t17`, `ch10:t18` |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Issue | Task ID | Target Files | Primary Verification |
| --- | --- | --- | --- | --- |
| `C10.R1` Shared cache rate-limit buckets | `#513` | `ch10:t01` | `security/{config,rate_limit,plugin/core}.py` | `uv run --no-sync pytest src/py/tests/unit/framework/security/test_rate_limit.py src/py/tests/unit/framework/security/test_config.py -q --tb=short` |
| `C10.R2` CSRF expiry & session binding | `#514` | `ch10:t02` | `security/{config,csrf,plugin/core}.py` | `uv run --no-sync pytest src/py/tests/unit/framework/security/test_csrf.py -q --tb=short` |
| `C10.R3` Atomic session account index | `#515` | `ch10:t03` | `security/sessions.py` | `uv run --no-sync pytest src/py/tests/unit/framework/test_server_side_sessions.py -q --tb=short` |
| `C10.R3` Periodic WebSocket session recheck | `#515` | `ch10:t04` | `security/websocket.py`, `server/protocols/asgi/ws_bridge.py` | `uv run --no-sync pytest src/py/tests/unit/framework/security/test_websocket_security.py src/py/tests/unit/server/test_websocket_route_security.py -q --tb=short` |
| `C10.R4` Refcount shared multi-app stores | `#516` | `ch10:t05` | `framework/{app/core,stores}.py` | `uv run --no-sync pytest src/py/tests/unit/framework/test_stores.py -q --tb=short` |
| `C10.R4` Multi-app plugin state isolation | `#516` | `ch10:t06` | `framework/{frontend/inertia/__init__,queues/plugin,security/plugin/core}.py` | `uv run --no-sync pytest src/py/tests/unit/framework/test_plugins.py -q --tb=short` |
| `C10.R5` Static fallback `Range` streaming | `#517` | `ch10:t07` | `framework/frontend/static.py`, `server/dispatch/batch.py` | `uv run --no-sync pytest src/py/tests/unit/framework/test_static_spa.py -q --tb=short` |
| `C10.R6` `before_send` & spans on special returns | `#518` | `ch10:t08` | `server/responses/{coercion,streaming}.py`, `framework/telemetry.py` | `uv run --no-sync pytest src/py/tests/unit/server/test_responses_fastpaths.py src/py/tests/unit/telemetry/test_plugin.py -q --tb=short` |
| `C10.R7` Streaming responses through middleware | `#519` | `ch10:t09` | `server/{dispatch/batch,mounts/nested}.py` | `uv run --no-sync pytest src/py/tests/unit/server/test_mount_pipeline.py src/py/tests/unit/server/test_stream_backpressure.py -q --tb=short` |
| `C10.R8` Mount & plugin registration edge cases | `#520` | `ch10:t10` | `framework/app/{routing,plugins}.py`, `server/mounts/spec.py` | `uv run --no-sync pytest src/py/tests/unit/server/test_lazy_mounts.py src/py/tests/unit/server/test_vertebra_mount.py -q --tb=short` |
| `C10.R9` Guard, error-path, task-context fixes | `#521` | `ch10:t11` | `server/dispatch/{guards,exceptions}.py`, `server/responses/background.py` | `uv run --no-sync pytest src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py -q --tb=short` |
| `C10.R10` Rust `/debug/pprof/heap` endpoint | `#522` | `ch10:t12` | `src/rs/vertebra-http/src/{profile.rs,response/intercepts.rs}` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http` |
| `C10.R10` Python `tracemalloc` heap snapshot | `#522` | `ch10:t13` | `server/{platform,dispatch/batch}.py` | `uv run --no-sync pytest src/py/tests/unit/server/test_platform.py -q --tb=short` |
| `C10.R11` Rust custom path param syntax | `#523` | `ch10:t14` | `src/rs/vertebra-{core,py}/src/router.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-py` |
| `C10.R11` Python custom path param converters | `#523` | `ch10:t15` | `framework/{routing/router,app/core,openapi}.py`, `server/routing/{paths,compiled}.py` | `uv run --no-sync pytest src/py/tests/unit/framework/test_params.py src/py/tests/unit/framework/test_openapi_params_and_generics.py -q --tb=short` |
| `C10.R12` Configurable storage timeouts | `#525` | `ch10:t16` | `src/rs/vertebra-storage/src/store/{config,engine}.rs`, `storage/config.py` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-storage && uv run --no-sync pytest src/py/tests/unit/storage/test_multicloud_storage.py -q --tb=short` |
| `C10.R13` Atomic rename & create-only multipart | `#526` | `ch10:t17` | `src/rs/vertebra-storage/src/store/{engine,multipart}.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-storage && uv run --no-sync pytest src/py/tests/unit/storage/test_storage_bulk_checksums_and_backends.py -q --tb=short` |
| `C10.R14` GCS presigned `PUT` CMEK header | `#527` | `ch10:t18` | `src/rs/vertebra-storage/src/{signing,lib}.rs`, `src/py/vertebra/_storage.pyi`, `storage/signing.py` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-storage && uv run --no-sync python -m mypy.stubtest vertebra._storage && uv run --no-sync pytest src/py/tests/unit/storage/test_signing.py -q --tb=short` |
| `C10.R15` Rust/PyO3 `get_range` `expected_sha256` | `#528` | `ch10:t19` | `src/rs/vertebra-storage/src/{store/engine,lib}.rs`, `src/py/vertebra/_storage.pyi` | `make dev-ext EXT=storage && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-storage` |
| `C10.R15` Python `get_range` `expected_sha256` | `#528` | `ch10:t20` | `storage/{_sync,_async}.py` | `uv run --no-sync pytest src/py/tests/unit/storage/test_storage_core_and_ranges.py -q --tb=short` |

## 5. Implementation Plan

### Tasks

- [x] [ca739c6] `ch10:t01` — Support shared `vertebra.cache` URLs for default rate-limit buckets (`#513`)
- [x] [ca739c6] `ch10:t02` — Add optional TTL expiry and session-ID binding to CSRF tokens (`#514`)
- [x] [ca739c6] `ch10:t03` — Make `KVSessionStore` account-index writes atomic (`#515`)
- [x] [ca739c6] `ch10:t04` — Add periodic WebSocket session recheck hooks in `AsgiWebSocketRegistry` (`#515`)
- [x] [ca739c6] `ch10:t05` — Reference-count shared stores across multiple `Vertebra` apps (`#516`)
- [x] [ca739c6] `ch10:t06` — Isolate multi-app plugin state and fail fast on non-reentrant plugin reuse (`#516`)
- [x] [ca739c6] `ch10:t07` — Support streamed `Range` (`206`/`416`) requests in Python static fallback (`#517`)
- [x] [ca739c6] `ch10:t08` — Run `before_send` and telemetry spans on streaming, tuple, Arrow, and storage results (`#518`)
- [x] [ca739c6] `ch10:t09` — Preserve streaming delivery and async generator cleanup through Python middleware (`#519`)
- [x] [ca739c6] `ch10:t10` — Fix mount prefix normalization, conflict detection, and plugin registration order (`#520`)
- [x] [ca739c6] `ch10:t11` — Fix guard exception routing, nested fallback handling, and `contextvars` task propagation (`#521`)
- [x] [ca739c6] `ch10:t12` — Expose opt-in, auth-guarded `/debug/pprof/heap` in `vertebra-http` (`#522`)
- [x] [ca739c6] `ch10:t13` — Wire `tracemalloc` heap snapshot payload in Python `ZPagesRegistry` and worker dispatch (`#522`)
- [x] [ca739c6] `ch10:t14` — Accept custom path parameter converter tags in Rust `vertebra-core` and PyO3 router (`#523`)
- [x] [ca739c6] `ch10:t15` — Register custom path parameter converters on `Router` / `Vertebra`, dispatch, and OpenAPI (`#523`)
- [x] [ca739c6] `ch10:t16` — Add configurable `request_timeout_seconds` and `connect_timeout_seconds` to object stores (`#525`)
- [x] [ca739c6] `ch10:t17` — Verify and harden `rename_if_not_exists` and create-only multipart behavior (`#526`)
- [x] [ca739c6] `ch10:t18` — Sign `x-goog-encryption-kms-key-name` CMEK header on presigned GCS `PUT` URLs (`#527`)
- [x] [ca739c6] `ch10:t19` — Verify `expected_sha256` on `get_range` in Rust `ObjectStoreEngine`, PyO3 `_storage`, and `_storage.pyi` (`#528`)
- [x] [ca739c6] `ch10:t20` — Expose `expected_sha256` on Python `SyncObjectStore.get_range` and `AsyncObjectStore.get_range` (`#528`)

### Chapter Verification Checkpoint

After `ch10:t20` lands, rebuild touched native extensions via `make dev-ext EXT=core && make dev-ext EXT=storage`, run `cargo fmt --all -- --check`, `cargo clippy -p vertebra-core -p vertebra-http -p vertebra-py -p vertebra-storage --all-targets -- -D warnings`, and `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-http -p vertebra-storage`, run Ruff and Mypy on touched Python files, run `make stubtest` for `_vertebra` and `_storage`, and run the chapter pytest suites under `src/py/tests/unit/framework/`, `src/py/tests/unit/server/`, `src/py/tests/unit/telemetry/test_plugin.py`, and `src/py/tests/unit/storage/`.

## 6. Current State & Remaining Plan Snapshot

Chapter `ch10-framework-server-security-storage` is fully planned (`status: draft`, `state: planned`, `planning_status: complete`) with 20 tasks covering all 15 assigned issues (`#513`–`#523`, `#525`–`#528`). Ready root tasks are `"ch10:t01"`, `"ch10:t03"`, `"ch10:t05"`, `"ch10:t08"`, `"ch10:t12"`, `"ch10:t14"`, `"ch10:t16"`, and `"ch10:t18"`.
