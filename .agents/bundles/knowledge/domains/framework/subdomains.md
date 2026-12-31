---
type: Concept
title: "Framework Subdomains"
description: "Built-in vertebra.framework capability subdomains (DI, security, autowire, procedures, HTMX, Inertia, SSR, OpenAPI, AsyncAPI, queues, channels, stores, email, and live state) alongside native vertebra.agent.{mcp,a2a} and Litestar MCP integration."
status: stable
tags:
  - domains
  - framework
  - subdomains
  - security
  - mcp
generated:
  by: flow/0.26.0
  at: "2026-11-04T04:33:00Z"
x-last_reviewed_commit: 07a8a2fc
verified:
  - by: agent:flow-executor
    at: "2026-12-11T04:45:14Z"
    commit: f4b34e016
  - by: agent:flow-learn
    at: "2026-12-10T22:36:00Z"
    commit: 045964f1
  - by: agent:flow-executor
    at: "2026-12-06T11:40:00Z"
    commit: 07a8a2fc
  - by: agent:docs-okf-specialist
    at: "2026-12-01T21:59:00Z"
    commit: ebe14eed
  - by: agent:flow-executor
    at: "2026-11-17T02:30:00Z"
    commit: 5a833832
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
sources:
  - id: src-framework-init-py
    resource: repo:src/py/vertebra/framework/__init__.py
    title: "Python implementation module (src/py/vertebra/framework/__init__.py)"
  - id: src-framework-plugins-py
    resource: repo:src/py/vertebra/framework/plugins.py
    title: "Python implementation module (src/py/vertebra/framework/plugins.py)"
  - id: src-framework-di-init-py
    resource: repo:src/py/vertebra/di/__init__.py
    title: "Python implementation module (src/py/vertebra/di/__init__.py)"
  - id: src-framework-params-init-py
    resource: repo:src/py/vertebra/framework/params/__init__.py
    title: "Python implementation module (src/py/vertebra/framework/params/__init__.py)"
  - id: src-framework-security-init-py
    resource: repo:src/py/vertebra/framework/security/__init__.py
    title: "Python implementation module (src/py/vertebra/framework/security/__init__.py)"
  - id: src-framework-security-plugin-py
    resource: repo:src/py/vertebra/framework/security/plugin/core.py
    title: "Python implementation module (src/py/vertebra/framework/security/plugin/core.py)"
  - id: src-framework-autowire-py
    resource: repo:src/py/vertebra/framework/autowire.py
    title: "Python implementation module (src/py/vertebra/framework/autowire.py)"
  - id: src-framework-htmx-py
    resource: repo:src/py/vertebra/framework/frontend/htmx.py
    title: "Python implementation module (src/py/vertebra/framework/frontend/htmx.py)"
  - id: src-framework-ssr-init-py
    resource: repo:src/py/vertebra/framework/frontend/ssr/__init__.py
    title: "Python implementation module (src/py/vertebra/framework/frontend/ssr/__init__.py)"
  - id: src-framework-openapi-py
    resource: repo:src/py/vertebra/framework/openapi.py
    title: "Python implementation module (src/py/vertebra/framework/openapi.py)"
  - id: src-framework-vite-py
    resource: repo:src/py/vertebra/framework/frontend/vite.py
    title: "Framework-neutral Vite asset manifest and HMR tag helpers (src/py/vertebra/framework/frontend/vite.py)"
  - id: src-framework-storage-py
    resource: repo:src/py/vertebra/framework/storage.py
    title: "Framework-neutral SyncStorageRegistry and AsyncStorageRegistry (src/py/vertebra/framework/storage.py)"
  - id: src-framework-queues-asgi-py
    resource: repo:src/py/vertebra/framework/queues/_asgi.py
    title: "Framework-neutral ASGI queue lifespan and service helpers (src/py/vertebra/framework/queues/_asgi.py)"
  - id: src-framework-asyncapi-py
    resource: repo:src/py/vertebra/framework/asyncapi.py
    title: "Python implementation module (src/py/vertebra/framework/asyncapi.py)"
  - id: src-framework-queues-init-py
    resource: repo:src/py/vertebra/framework/queues/__init__.py
    title: "Python implementation module (src/py/vertebra/framework/queues/__init__.py)"
  - id: src-framework-queues-plugin-py
    resource: repo:src/py/vertebra/framework/queues/plugin.py
    title: "Python implementation module (src/py/vertebra/framework/queues/plugin.py)"
  - id: src-framework-channels-py
    resource: repo:src/py/vertebra/framework/realtime/channels.py
    title: "Python implementation module (src/py/vertebra/framework/realtime/channels.py)"
  - id: src-framework-stores-py
    resource: repo:src/py/vertebra/framework/stores.py
    title: "Python implementation module (src/py/vertebra/framework/stores.py)"
  - id: src-cache-init-py
    resource: repo:src/py/vertebra/cache/__init__.py
    title: "Framework-neutral cache store package (src/py/vertebra/cache/__init__.py)"
  - id: src-framework-email-init-py
    resource: repo:src/py/vertebra/framework/email/__init__.py
    title: "Python implementation module (src/py/vertebra/framework/email/__init__.py)"
  - id: src-framework-email-plugin-py
    resource: repo:src/py/vertebra/framework/email/plugin.py
    title: "Python implementation module (src/py/vertebra/framework/email/plugin.py)"
  - id: src-framework-database-py
    resource: repo:src/py/vertebra/framework/database.py
    title: "Python implementation module (src/py/vertebra/framework/database.py)"
  - id: src-framework-procedures-py
    resource: repo:src/py/vertebra/framework/routing/procedures.py
    title: "Python implementation module (src/py/vertebra/framework/routing/procedures.py)"
  - id: src-agent-init-py
    resource: repo:src/py/vertebra/agent/__init__.py
    title: "Python implementation module (src/py/vertebra/agent/__init__.py)"
  - id: src-agent-plugin-py
    resource: repo:src/py/vertebra/agent/plugin.py
    title: "Python implementation module (src/py/vertebra/agent/plugin.py)"
  - id: src-build-codegen-plugin-py
    resource: repo:src/py/vertebra/build/codegen/plugin.py
    title: "Python implementation module (src/py/vertebra/build/codegen/plugin.py)"
  - id: src-extensions-broker-plugin-py
    resource: repo:src/py/vertebra/extensions/broker/plugin.py
    title: "Python implementation module (src/py/vertebra/extensions/broker/plugin.py)"
  - id: src-extensions-grpc-plugin-py
    resource: repo:src/py/vertebra/extensions/grpc/registry.py::GrpcPlugin
    title: "gRPC InitPlugin integration (src/py/vertebra/extensions/grpc/registry.py)"
  - id: src-extensions-web-state-py
    resource: repo:src/py/vertebra/extensions/web/state.py
    title: "Shared Starlette and FastAPI app.state, channels, and storage helpers (src/py/vertebra/extensions/web/state.py)"
  - id: src-extensions-web-offload-py
    resource: repo:src/py/vertebra/extensions/web/offload.py
    title: "Shared ASGI middleware, static mount, and OpenAPI offload helpers (src/py/vertebra/extensions/web/offload.py)"
  - id: src-extensions-web-vite-py
    resource: repo:src/py/vertebra/extensions/web/vite.py
    title: "Shared Vite and Inertia extension base for Starlette and FastAPI (src/py/vertebra/extensions/web/vite.py)"
  - id: src-extensions-web-docs-py
    resource: repo:src/py/vertebra/extensions/web/docs.py
    title: "Shared Starlette and FastAPI OpenAPI/AsyncAPI docs portal mounting (src/py/vertebra/extensions/web/docs.py)"
  - id: src-extensions-litestar-mcp-init-py
    resource: repo:src/py/vertebra/extensions/litestar/mcp.py
    title: "Python implementation module (src/py/vertebra/extensions/litestar/mcp.py)"
  - id: src-extensions-litestar-plugin-py
    resource: repo:src/py/vertebra/extensions/litestar/plugin.py
    title: "Python implementation module (src/py/vertebra/extensions/litestar/plugin.py)"
  - id: src-vertebra-http-src-discovery-rs
    resource: repo:src/rs/vertebra-http/src/discovery.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/discovery.rs)"
  - id: src-framework-expiry-py
    resource: repo:src/py/vertebra/framework/expiring_store.py
    title: "Heap-ordered bounded expiring store (src/py/vertebra/framework/expiring_store.py)"
  - id: test-framework-expiry-store
    resource: repo:src/py/tests/unit/framework/test_expiry_store.py
    title: "ExpiringStore expiry order, capacity, match, and thread tests"
  - id: src-framework-auth-oauth-py
    resource: repo:src/py/vertebra/framework/auth/oauth.py
    title: "OAuthClient issuer discovery, PKCE, and transaction store (src/py/vertebra/framework/auth/oauth.py)"
  - id: test-framework-oauth-pkce
    resource: repo:src/py/tests/unit/framework/test_oauth_pkce.py
    title: "OAuth discovery single-flight, backoff, stale-window, and event-loop tests"
  - id: passkeys
    resource: repo:src/py/vertebra/framework/auth/passkeys.py
    title: "PasskeyService WebAuthn registration and authentication (src/py/vertebra/framework/auth/passkeys.py)"
  - id: oauth
    resource: repo:src/py/vertebra/framework/auth/oauth.py
    title: "OAuth 2.1 / OIDC client and native handoff (src/py/vertebra/framework/auth/oauth.py)"
  - id: associations
    resource: repo:src/py/vertebra/framework/auth/associations.py
    title: "Apple and Android app association manifests (src/py/vertebra/framework/auth/associations.py)"
  - id: refresh-tokens
    resource: repo:src/py/vertebra/framework/security/refresh_tokens.py
    title: "RefreshTokenService rotation, TokenPairService delivery, and refresh-token stores"
  - id: token-cookies
    resource: repo:src/py/vertebra/framework/security/config.py::TokenCookieConfig
    title: "HttpOnly access and refresh token cookie configuration"
  - id: token-endpoints
    resource: repo:src/py/vertebra/framework/security/plugin/token_routes.py
    title: "Built-in refresh and logout endpoints and token-pair DI providers"
  - id: test-builtin-token-endpoints
    resource: repo:src/py/tests/unit/framework/security/test_security_platform_e2e.py::test_e2e_builtin_token_endpoints_browser_native_logout_and_cli
    title: "End-to-end test of the built-in refresh and logout endpoints for cookie and Bearer clients"
  - id: test-token-endpoints
    resource: repo:src/py/tests/unit/framework/security/test_token_endpoints.py
    title: "Outcome matrix, logout failure, and cross-subject tests for the built-in token endpoints"
  - id: identity-verification
    resource: repo:src/py/tests/integration/framework/test_passkey_browser.py
    title: "Browser passkey and OAuth identity verification tests (src/py/tests/integration/framework/test_passkey_browser.py)"
---

# Framework Subdomains

<!-- truth: start -->
- `vertebra.framework` lazily exposes 21 built-in capability subdomains (`asyncapi`, `auth`, `autowire`, `channels`, `database`, `di`, `email`, `htmx`, `inertia`, `live`, `openapi`, `params`, `problem_details`, `procedures`, `queues`, `realtime_auth` (`realtime.auth`), `security`, `ssr`, `storage`, `stores`, `vite`) without mandatory third-party dependencies.
- Built-in first-party plugins (`MsgspecDIPlugin`, `OpenAPIPlugin`, `AsyncAPIPlugin`, `ProblemDetailsPlugin`, `AutowirePlugin`, `SecurityPlugin`, `PasskeyPlugin`, `OAuthPlugin`, `AppAssociationsPlugin`, `DatabasePlugin`, `StoragePlugin`, `StoresPlugin`, `QueuePlugin`, `EmailPlugin`, `ChannelsPlugin`, `LiveStatePlugin`, `InertiaPlugin`, `SSRPlugin`, `HTMXPlugin`, `VitePlugin`, `ZPagesPlugin`, `TelemetryPlugin`, `GrpcPlugin`, `AgentPlugin`, `CodegenPlugin`, `BrokerPlugin`) implement the `AppConfig` / `ReceiveRoutePlugin` / DI / OpenAPI plugin protocols with `TypeDependency` registration on `Vertebra(plugins=[...])`.
- Native MCP (`2026-07-28`) and A2A (`1.0`) implementations live in `vertebra.agent.mcp` and `vertebra.agent.a2a`, with optional Litestar integration in `vertebra.extensions.litestar.mcp` (`litestar-mcp`).
- `KeyValueStore` backends enforce validated `key_prefix` namespaces with cursor-iterated `SCAN` + `UNLINK` on `delete_all()` and millisecond `px` expiries.
- `vertebra.cache` (`SyncCacheStore`, `AsyncCacheStore`, `CacheStats`) provides framework-neutral `bytes` caching across `memory://`, `shm://`, `valkey(s)://`, `redis(s)://`, and object-store URLs with zero ORM or extension imports.
- Passkey challenges, OAuth transactions, and realtime tickets held in memory expire through one heap-ordered `ExpiringStore`.
- OAuth issuer discovery fetches once per issuer per event loop, caches failures with backoff, and serves stale endpoints during a refresh.
<!-- truth: end -->

[`vertebra.framework`](../../../../../src/py/vertebra/framework/__init__.py)[^src-framework-init-py] exports 15 cohesive capability modules and subpackages (13 covered below; Inertia v3 is in [Python Framework, Routing & Serialization Domain](routing-and-app.md) and Live State is in [Live State Synchronization](live-state.md)), plus neutral host-extension helpers ([`frontend/vite.py`](../../../../../src/py/vertebra/framework/frontend/vite.py)[^src-framework-vite-py], [`storage.py`](../../../../../src/py/vertebra/framework/storage.py)[^src-framework-storage-py], [`queues/_asgi.py`](../../../../../src/py/vertebra/framework/queues/_asgi.py)[^src-framework-queues-asgi-py]). Shared internal ASGI/Starlette host-extension helpers live under `vertebra.extensions.web` ([`state.py`](../../../../../src/py/vertebra/extensions/web/state.py)[^src-extensions-web-state-py], [`offload.py`](../../../../../src/py/vertebra/extensions/web/offload.py)[^src-extensions-web-offload-py], [`vite.py`](../../../../../src/py/vertebra/extensions/web/vite.py)[^src-extensions-web-vite-py], [`docs.py`](../../../../../src/py/vertebra/extensions/web/docs.py)[^src-extensions-web-docs-py], alongside `host_bind.py`, `asgi_headers.py`, `fastpath_base.py`, and `wsgi_fastpath.py`). See [Framework Extension Limitations](framework-extension-limitations.md) for optional host and SHM caveats.

## 1. DI, Parameters, Security, Autowiring & Typed Procedures

| Subdomain | Key Symbols | Responsibility |
|---|---|---|
| [`vertebra/di/`](../../../../../src/py/vertebra/di/__init__.py)[^src-framework-di-init-py] | `Provider`, `provide`, `Dependency`, `NamedDependency`, `TypeDependency`, `DIRegistry`, `DIContext`, `ValueGraphDivergence`, `check_divergence` | Standalone core dependency injection (in `vertebra-core`, decoupled from `vertebra.framework.params` via registration hooks) with Litestar 3.0 signature parity across `app`, `request`, and `handler` scopes, immutable frozen `DIRegistry` plans, predecessor-keyed caching, captive-dependency and cycle checks, divergence validation, `DIContext.solve_sync_fast`, and dedicated single-thread sync-generator enter and teardown with bidirectional `ContextVar` propagation without `anyio`. |
| [`params/`](../../../../../src/py/vertebra/framework/params/__init__.py)[^src-framework-params-init-py] | `FromPath`, `FromQuery`, `FromHeader`, `FromCookie`, `FromBody`, `JSONBody`, `MsgPackBody`, `Parameter`, `Body`, `SkipValidation`, `RequestParams` | Unified parameter and body marker system with startup one-shot `msgspec.Struct` compilation (`compile_request_params`) shared by HTTP dispatch, OpenAPI generation, and codegen. |
| [`security/`](../../../../../src/py/vertebra/framework/security/__init__.py)[^src-framework-security-init-py] | `SecurityConfig`, `SecurityRuntimePlan`, `SecurityContext`, `Principal`, `AuthenticatedPrincipal`, `Guard`, `JWTAuthGuard`, `JWKSConfig`, `JWKSVerifier`, `CsrfConfig`, `RateLimitConfig`, `RateLimitGuard` | Precomputed per-route `SecurityRuntimePlan`, declarative guards (`requires_role`, `requires_scope`, `requires_tenant`, `requires_capability`), CSRF signing, striped per-key KV/rate-limit stores, cached AESGCM/CSP builders, HS256 JWT verification, and cached `JWKSVerifier` inbound Bearer verification with `kid` dictionary lookup and single-flight key rotation (`alg != "none"`, `iss`/`aud`/`exp`). |
| [`autowire.py`](../../../../../src/py/vertebra/framework/autowire.py)[^src-framework-autowire-py] | `AutowireConfig`, `AutowireLoader` | Convention-based package scanning (`discover_controllers`, `discover_services`, `register_all`) that discovers and registers controllers, routers, and services. |
| [`routing/procedures.py`](../../../../../src/py/vertebra/framework/routing/procedures.py)[^src-framework-procedures-py] | `ProcedureRouter`, `Procedure`, `ProcedureKind`, `query`, `mutation`, `subscription` | RPC-style typed procedures with DI and guards bridging directly into TypeScript client codegen (`build/codegen/procedures.py`). |

## 2. Frontend Rendering & API Specifications (`htmx`, `ssr`, `openapi`, `asyncapi`, `vite`)

- **[`frontend/htmx.py`](../../../../../src/py/vertebra/framework/frontend/htmx.py)[^src-framework-htmx-py]**: `HTMXRequest` header parser (`HX-Request`, `HX-Target`, `HX-Trigger`) and `HTMXResponse` / `HxSwap` response header builders.
- **[`frontend/ssr`](../../../../../src/py/vertebra/framework/frontend/ssr/__init__.py)[^src-framework-ssr-init-py]**: `SSRConfig`, `SSRFrame`, `SSRResult`, `SSRRenderTimeoutError`, `create_sync_ssr_client`, and `create_async_ssr_client` selecting between `SyncEmbeddedSSRClient` / `AsyncEmbeddedSSRClient` (`vertebra.build._native.SSRPool`) and `SyncSidecarSSRClient` / `AsyncSidecarSSRClient`, plus `render_page_shell`.
- **[`frontend/vite.py`](../../../../../src/py/vertebra/framework/frontend/vite.py)[^src-framework-vite-py] & [`storage.py`](../../../../../src/py/vertebra/framework/storage.py)[^src-framework-storage-py]**: `ViteConfig`, `ViteBridge` (propagating per-request early hints via `ContextVar`), `vite_asset`, `vite_hmr_client`, cached `AssetManifest`/Inertia manifest hash resolution, and `get_vertebra_client_vite_aliases` resolve Vite manifests and HMR tags across host frameworks; `SyncStorageRegistry` and `AsyncStorageRegistry` manage named object stores.
- **[`openapi.py`](../../../../../src/py/vertebra/framework/openapi.py)[^src-framework-openapi-py] & [`asyncapi.py`](../../../../../src/py/vertebra/framework/asyncapi.py)[^src-framework-asyncapi-py]**: `OpenAPIConfig`, `OpenAPISpecBuilder`, `ScalarDocsConfig`, `SwaggerDocsConfig`, `RedocDocsConfig`, `ElementsDocsConfig`, `RapiDocDocsConfig`, and `AsyncAPIDocsConfig` for OpenAPI 3.1.0 + multi-UI docs portals; `AsyncAPIConfig`, `AsyncAPISpecBuilder`, and `AsyncChannelDef` for AsyncAPI 3.0.0 WebSocket/SSE/channel schemas.

## 3. Agent Protocols (`vertebra.agent`, `litestar-mcp`) & Background Infrastructure (`queues`, `channels`, `stores`, `email`)

- **Native `vertebra.agent.{mcp,a2a}` & Optional Litestar Integration (`litestar-mcp`)**: `vertebra.framework` does not export `mcp` or `a2a` subdomains; native MCP (`2026-07-28`) and A2A (`1.0`) protocol harnesses live in [`vertebra.agent`](../../../../../src/py/vertebra/agent/__init__.py)[^src-agent-init-py] (`A2AService`, `AgentPlugin`) and `vertebra.agent.mcp` (`MCPCore`, `ToolRegistry`; see [MCP & A2A Protocol Harness](../agent/mcp-and-a2a-protocol-harness.md)). Litestar applications integrate optionally through [`vertebra.extensions.litestar.mcp`](../../../../../src/py/vertebra/extensions/litestar/mcp.py)[^src-extensions-litestar-mcp-init-py] (`create_mcp_plugin`, `JSONRPCFrameClassifier`, `ObjectStoreSkillSource`, `WellKnownAgentCardOffload` over `litestar-mcp` `LitestarMCP` / `LitestarA2A`), discovered by [`VertebraPlugin`](../../../../../src/py/vertebra/extensions/litestar/plugin.py)[^src-extensions-litestar-plugin-py] (`mcp_endpoint`, `a2a_endpoint`) and paired with Rust's [`WellKnownDiscoveryCache`](../../../../../src/rs/vertebra-http/src/discovery.rs)[^src-vertebra-http-src-discovery-rs] (`/.well-known/agent-card.json`, `/.well-known/mcp.json`, `/.well-known/oauth-protected-resource`).
- **[`queues`](../../../../../src/py/vertebra/framework/queues/__init__.py)[^src-framework-queues-init-py], [`realtime/channels.py`](../../../../../src/py/vertebra/framework/realtime/channels.py)[^src-framework-channels-py], [`stores.py`](../../../../../src/py/vertebra/framework/stores.py)[^src-framework-stores-py], [`email`](../../../../../src/py/vertebra/framework/email/__init__.py)[^src-framework-email-init-py]**: `QueueService`, `@task`, `TaskLane` (`CPU`/`IO`/`AGENT`), `TaskRetryPolicy`, and `CronSchedule`; `ChannelsBackend`; `KeyValueStore` and `NamespacedStore` (`key_prefix`-scoped `delete_all`, `PX` TTLs); `EmailService`, `EmailMessage`, and `EmailConfig` (`memory`, `smtp`, `resend`, `sendgrid`, `mailgun`, `ses`).
- **[`vertebra.cache`](../../../../../src/py/vertebra/cache/__init__.py)[^src-cache-init-py]**: Framework-neutral store package exporting `SyncCacheStore`, `AsyncCacheStore`, and `CacheStats` lazily with zero ORM or extension imports. Stores accept `bytes` values, return `None` on miss, isolate `clear()` and `delete_prefix()` by `key_prefix`, and support `memory://`, `shm://`, `valkey(s)://`, `redis(s)://`, `s3://`, `gs://`, `az://`, `r2://`, `oci://`, and `file://` URLs.

## 4. Built-In First-Party Plugins

| Plugin | Module | Protocols | Responsibility |
|---|---|---|---|
| `MsgspecDIPlugin` | [`framework/plugins.py`](../../../../../src/py/vertebra/framework/plugins.py)[^src-framework-plugins-py] | `DIPlugin`, `OpenAPISchemaPlugin`, `SerializationPlugin` | Auto-attached on `Vertebra`; synthesizes typed `inspect.Signature` initializers, OpenAPI JSON Schemas, and serialization DTOs for `msgspec.Struct` models. |
| `OpenAPIPlugin` | [`framework/openapi.py`](../../../../../src/py/vertebra/framework/openapi.py) | `InitPlugin`, `ReceiveRoutePlugin` | Sets `app_config.openapi_config`, stores `openapi_plugin`/`openapi_builder` in `state`, mounts schema and docs portal routes, and records routes via `receive_route`. |
| `AsyncAPIPlugin` | [`framework/asyncapi.py`](../../../../../src/py/vertebra/framework/asyncapi.py) | `InitPlugin`, `ReceiveRoutePlugin` | Stores `asyncapi_plugin`/`asyncapi_builder` in `state`, imports `ChannelBus` and explicit channels, observes routes, and mounts the AsyncAPI 3.0.0 schema route. |
| `AutowirePlugin` | [`framework/autowire.py`](../../../../../src/py/vertebra/framework/autowire.py) | `InitPlugin` | Scans `AutowireConfig.domain_packages`, registers discovered services as `Provider(svc_cls, key=svc_cls, kind="type", scope=service_scope)` dependencies, stores `autowire_loader`, and registers discovered controllers. |
| `QueuePlugin` | [`framework/queues/plugin.py`](../../../../../src/py/vertebra/framework/queues/plugin.py)[^src-framework-queues-plugin-py] | `InitPlugin` | Wires `QueueService` into `app_config.state`, registers `tasks=[...]`, binds `QueueService` to the app DI container (`on_app_ready`), registers `TypeDependency[QueueService]` + `queue_service`, and appends `service.close` to `on_shutdown`. One plugin instance serves one application; binding it to a second raises `ImproperConfigurationError`. |
| `ChannelsPlugin` | [`framework/realtime/channels.py`](../../../../../src/py/vertebra/framework/realtime/channels.py) | `InitPlugin` | Constructs `ChannelsBackend`, stores it in `app_config.state`, registers `TypeDependency[ChannelsBackend]` / `TypeDependency[ChannelBus]` + `channels`, and wires `aclose`/`close` on shutdown. |
| `SecurityPlugin` | [`framework/security/plugin/core.py`](../../../../../src/py/vertebra/framework/security/plugin/core.py)[^src-framework-security-plugin-py] | `InitPlugin` | Registers `SecurityConfig`, `JWTAuthGuard`, `JWKSConfig`/`JWKSVerifier`, Cloud Run IAP (`iap=IapConfig(...)`), `exclude_paths`-aware CSRF and rate-limit guards (`TooManyRequestsException` + `Retry-After`), and `SecurityContext` / `Principal` DI providers. `token_pairs=TokenPairService(...)` adds `TokenPairService`, `RefreshTokenService`, and `RefreshTokenStore` providers; `token_routes=TokenRouteConfig()` adds the built-in `POST /auth/refresh` and `POST /auth/logout` endpoints. [^token-endpoints] |
| `PasskeyPlugin` / `OAuthPlugin` / `AppAssociationsPlugin` | [`framework/auth/`](../../../../../src/py/vertebra/framework/auth/oauth.py)[^src-framework-auth-oauth-py] | `InitPlugin` | Registers `PasskeyService`, `OAuthClient`, and `AppAssociations` in `state` and DI and publishes Apple/Android well-known discovery manifests with ETags. `OAuthPlugin` appends `OAuthClient.aclose` to `on_shutdown`; `PasskeyPlugin` never closes its store. |
| `StoragePlugin` / `StoresPlugin` | [`framework/storage.py`](../../../../../src/py/vertebra/framework/storage.py)[^src-framework-storage-py] / [`framework/stores.py`](../../../../../src/py/vertebra/framework/stores.py)[^src-framework-stores-py] | `InitPlugin` | Registers named sync/async object stores (`SyncStorageRegistry`, `AsyncStorageRegistry`) and key-value stores (`BaseKeyValueStore`, `app.stores`) in DI and shutdown cleanup. `StoragePlugin` keys are `storage` / `sync_storage` for the default alias and `<alias>_storage` / `<alias>_sync_storage` for the others; `StoresPlugin` keys are `<name>_store`. |
| `InertiaPlugin` / `SSRPlugin` / `HTMXPlugin` / `VitePlugin` | [`framework/frontend/htmx.py`](../../../../../src/py/vertebra/framework/frontend/htmx.py)[^src-framework-htmx-py] / [`framework/frontend/ssr/`](../../../../../src/py/vertebra/framework/frontend/ssr/__init__.py)[^src-framework-ssr-init-py] / [`framework/frontend/vite.py`](../../../../../src/py/vertebra/framework/frontend/vite.py)[^src-framework-vite-py] | `InitPlugin` | Registers Inertia v3 native route negotiation, QuickJS/sidecar SSR pools, request-scoped `HTMXRequest` + native `HTMXResponse` dispatch, and `ViteBridge` helpers. |
| `EmailPlugin` | [`framework/email/plugin.py`](../../../../../src/py/vertebra/framework/email/plugin.py)[^src-framework-email-plugin-py] | `InitPlugin` | Constructs `EmailService` (picking up `QueueService` from `app_config.state` regardless of plugin order), registers `TypeDependency[EmailService]` + `email_service`, and appends `service.close` to `on_shutdown`. |
| `DatabasePlugin` | [`framework/database.py`](../../../../../src/py/vertebra/framework/database.py)[^src-framework-database-py] | `InitPlugin` | Manages `DatabaseRegistry` aliases, registers `TypeDependency[DatabaseRegistry]` and async/sync driver DI providers, and attaches lock-safe `DatabaseRegistry.aclose` shutdown cleanup. |
| `AgentPlugin` | [`agent/plugin.py`](../../../../../src/py/vertebra/agent/plugin.py)[^src-agent-plugin-py] | `InitPlugin`, `ReceiveRoutePlugin` | Configures `AppConfig` state and `TypeDependency` providers for `AgentRuntime`, plus `MCPCore` when `mcp` is configured and `A2AService` when `a2a` is configured, registers `tools=[...]` (`@tool`, `PromptEntry`, `ResourceEntry`, `ToolProvider`), and mounts native protocols through `on_app_ready`. |
| `CodegenPlugin` | [`build/codegen/plugin.py`](../../../../../src/py/vertebra/build/codegen/plugin.py)[^src-build-codegen-plugin-py] | `InitPlugin` | Installs `CodegenConfig` under `state["codegen"]` across Vertebra and Litestar `AppConfig` instances and runs `emit_all` for TypeScript, Zod, Valibot, OpenAPI, Protobuf, and procedure outputs. |
| `BrokerPlugin` | [`extensions/broker/plugin.py`](../../../../../src/py/vertebra/extensions/broker/plugin.py)[^src-extensions-broker-plugin-py] | `InitPlugin` | Wires `SyncBrokerTransport` / `AsyncBrokerTransport` and metrics state into Vertebra or Litestar `AppConfig`, composes order-independently with `ZPagesPlugin`, and records `DbPoolRecorder` telemetry. |
| `GrpcPlugin` | [`extensions/grpc/registry.py`](../../../../../src/py/vertebra/extensions/grpc/registry.py)[^src-extensions-grpc-plugin-py] | `InitPlugin` | Registers `GrpcServiceRegistry`, `@grpc_method` handlers, native protobuf routes, optional ASGI mounts, and `TypeDependency[GrpcServiceRegistry]` providers on `Vertebra`. |

## Passkeys and native OAuth

- `PasskeyService` uses the optional `webauthn` verifier for discoverable, user-verified registration and assertions. The relying party and allowed origins are explicit. Android native origins use the unpadded base64url SHA-256 signing-certificate fingerprint. Registration requires a trusted principal; passwordless signup uses `begin_signup` / `finish_signup` instead. Application storage atomically consumes a challenge bound to ceremony, relying party, tenant, account or login transaction, and the permitted origin. Credential IDs are unique per relying party. Authentication matches the stored user handle and applies the verifier's counter policy through a conditional credential update. Zero-counter authenticators are supported. [^passkeys]
- Passwordless signup issues a fresh random 32-byte user handle in `begin_signup` (which requires a non-empty `user_name`) and stores it on the `"signup"` challenge. `finish_signup` consumes the challenge once, verifies attestation, and rejects an already registered credential ID before calling the application's `create_account(user_handle, credential)`. It then calls `PasskeyStore.add_signup_credential` once, which binds the subject to that handle and inserts the credential atomically, and returns `PasskeySignupResult(principal, credential)`. The store writes nothing when the credential ID exists or the handle belongs to another subject, so a failed signup leaves no handle binding and a retry that yields the same subject succeeds. If principal validation or the store write fails after the account exists, the optional `discard_account(principal)` callback runs as compensation and the original error propagates. When account and passkey rows share one database, run account creation and the store write in one transaction instead. [^passkeys]
- Once `create_account` returns, `finish_signup` runs the store write and `discard_account` to completion in a separate task when the calling task is cancelled, then re-raises the cancellation. [^passkeys]
- That separate task gets a copy of the caller's context, so a shared transaction must reach the store as an object or through a context variable, not through state keyed on the current task such as `async_scoped_session(scopefunc=asyncio.current_task)`. [^passkeys]
- `PasskeyService` tracks each signup save task under a lock and exposes `pending_signup_count`. `PasskeyPlugin` registers `drain_signups` as an `on_shutdown` hook, which runs before the server's loop pool cancels every task. The drain groups saves by owning loop and waits on each loop, using `run_coroutine_threadsafe` for other loop shards. Saves still running after `PasskeyConfig.signup_drain_timeout_seconds` (default 10) are logged at WARNING and cancelled, and they get a one-second grace period for `discard_account` to run before shutdown closes databases. [^passkeys]
- A cancelled save, or one on a loop that is not running or does not respond, falls back to the store's atomicity. [^passkeys]
- `OAuthClient` uses explicit provider registrations, pinned HTTPS issuer discovery, cached Apple JWKS keys, S256 PKCE, and atomic expiring callback state bound to the exact redirect and trusted initiation context. OIDC verifies signature, issuer, audience, expiration, nonce, and applicable authorized party before returning a stable issuer and subject. Google, Apple, and custom OIDC use verified claims. GitHub and Discord read the authenticated provider user endpoint. Apps own account mapping and session issuance. [^oauth]
- Native login accepts registered claimed HTTPS links, explicit desktop loopback redirects, and reverse-domain app schemes. The app handoff carries an opaque one-use code bound to the native redirect, context, and separate S256 proof. Apple uses a confidential HTTPS `form_post` provider callback and the separate native handoff. [^oauth]
- App association routes are opt-in and serve deterministic Apple and Android association documents. OpenTelemetry auth counters use bounded ceremony and outcome labels. [^associations] [^passkeys] [^oauth]

## Refresh Tokens and Cookie Delivery

- `RefreshTokenService` issues opaque `vtb_rt_`-prefixed tokens (`RefreshTokenConfig`: whole-second lifetime from 60 s to 365 days, default 30 days) and stores only their SHA-256 digest in a `RefreshTokenStore` (`MemoryRefreshTokenStore`, `KVRefreshTokenStore`, `SQLSpecRefreshTokenStore`). Each record carries a `family_id`, subject, tenant, and `security_epoch`. [^refresh-tokens]
- `rotate` is single-use. It applies the `REFRESH_ROTATE` rate limit, then returns a `RefreshRotationResult` whose `outcome` is one of `ROTATED`, `INVALID`, `EXPIRED`, `REPLAY_DETECTED`, `REVOKED`, `EPOCH_MISMATCH`, `RATE_LIMITED`, or `UNAVAILABLE`. Presenting an already rotated token revokes the whole family and, with `bump_epoch_on_replay` (default `True`), bumps the subject's security epoch. A stale epoch also revokes the family. Backend errors fail closed as `UNAVAILABLE`. [^refresh-tokens]
- `TokenPairService` pairs an access token from `LocalAccessTokenIssuer` with a refresh token for both cookie and Bearer clients (`issue_pair`, `refresh_pair`, `logout`); `refresh_pair` revokes the rotated family when access-token issuance fails. `TokenPair.__repr__` redacts token material. [^refresh-tokens]
- `TokenPairService.deliver(pair, TokenDelivery.COOKIE | TokenDelivery.BEARER, request=...)` returns the full `TokenPair` for Bearer delivery, or attaches both HttpOnly cookies and returns a `CookieTokenResponse` holding only lifetimes. `TokenPairService.end_session(refresh_token=..., principal=...)` revokes only the presented family (never one owned by another subject) plus the principal's `jti` until its `exp`. [^refresh-tokens]
- `SecurityPlugin(token_pairs=..., token_routes=TokenRouteConfig())` registers the token-pair providers and `public()` refresh and logout endpoints from the `security/plugin/token_routes.py` module, loaded through `ensure_module` only when `token_pairs` is set, so `security/plugin/core.py` and `security/config.py` never import `refresh_tokens` at load. Construction rejects `token_routes` without `token_pairs`, a `cookie_config` that differs from `SecurityConfig.token_cookies` (in both directions when `token_routes` is set), `token_routes` with `token_cookies` but no `CsrfConfig`, a refresh cookie path that does not path-match (RFC 6265 section 5.1.4) both endpoint paths, an access cookie path that does not path-match the logout path, endpoints without an access-token verifier, a service revocation store other than the one each verifier consults (`SecurityConfig.revocation_store`, else the verifier's own `revocation`), and a refresh epoch store other than `SecurityConfig.epoch_store`. `SecurityPlugin.receive_route` rejects an application `POST` or `ANY` route at an endpoint path, whether it is registered during or after app construction. [^token-endpoints]
- The refresh endpoint takes the JSON `RefreshTokenRequest` body token first, then the refresh cookie, answers in cookie mode when the refresh cookie is present, and maps failures to `TokenErrorResponse`: `400 invalid_request`, `401 invalid_grant`, `429 rate_limited` with `Retry-After`, or `503 temporarily_unavailable`, all with `Cache-Control: no-store`. Cookies are cleared only when the failing token came from the refresh cookie and the result is `REPLAY_DETECTED`, `REVOKED`, `EXPIRED`, `EPOCH_MISMATCH`, or a post-rotation issuance failure; a failing body token, `INVALID`, `RATE_LIMITED`, `UNAVAILABLE`, and `400` keep them. One helper in `refresh_tokens.py` defines that outcome set for both the endpoint and `TokenPairService.refresh_pair(set_cookies=True)`. Refresh tokens are single-use with no grace window, so clients must refresh single-flight: two concurrent refreshes with one token trigger replay detection, which revokes the family and bumps the subject's security epoch. Logout verifies the access token in excluded mode, calls `end_session`, and returns `204`, or `503` with cookies kept on a store error. [^token-endpoints] [^test-builtin-token-endpoints] [^test-token-endpoints]
- Route opt `csrf_exempt_cookieless=True` sets `SecurityRuntimePlan.csrf_exempt_cookieless` when the route already requires CSRF. The CSRF guard then skips verification only when the request has at most one `Cookie` line and no access, refresh, CSRF, session, or binding cookie. `vtb routes --security` labels such routes `required (cookieless-exempt)`. [^token-endpoints]
- `SecurityConfig(token_cookies=TokenCookieConfig(...))` delivers both tokens as HttpOnly cookies (`__Host-vtb-access`, `__Host-vtb-refresh`; a `__Host-` name requires `secure=True`, `path="/"`, and no domain; `secure=False` requires `allow_insecure=True`). With a JWT or JWKS verifier configured, `SecurityPlugin` registers a session-capable `jwt_cookie` mechanism (OpenAPI scheme `CookieJWTAuth`), so CSRF planning covers cookie-authenticated routes while header Bearer clients stay exempt, and it installs its `before_send` hook to flush `Set-Cookie`. [^token-cookies]

## Expiring Stores and OAuth Discovery

[`ExpiringStore[K, V]`](../../../../../src/py/vertebra/framework/expiring_store.py)[^src-framework-expiry-py] is the bounded in-memory store for short-lived secrets. `MemoryPasskeyStore` keeps challenges in it, `MemoryOAuthTransactionStore` keeps callback and handoff transactions, and `MemoryWebSocketConnectTokenStore` keeps single-use `wsct.` WebSocket connect tokens.

- `put(key, value, *, expires_at, now)` first pops every heap record due at `now` and deletes its entry when the stored expiry still matches. It then returns `False` for a duplicate key, an entry already expired, or a full store, so a store at capacity rejects new entries instead of rebuilding itself.
- `take(key, *, now, match)` removes and returns a live entry. An expired entry is deleted and returns `None`. An entry that `match` rejects stays stored, which keeps a wrong binding from burning another caller's challenge.
- Heap records are `(expires_at, sequence, key)`, so equal expiries never compare keys. When stale records outnumber live entries two to one plus 16, the heap is rebuilt from the live entries.
- One `threading.Lock` guards `put` and `take`, so two threads cannot take the same entry. [^test-framework-expiry-store]

[`OAuthClient`](../../../../../src/py/vertebra/framework/auth/oauth.py)[^src-framework-auth-oauth-py] resolves issuer endpoints with these rules:

| Rule | Value |
| --- | --- |
| Fresh lifetime | 300 s (`_DISCOVERY_FRESH_SECONDS`) |
| Stale window after the fresh lifetime | 3600 s (`_DISCOVERY_STALE_SECONDS`) |
| Failure backoff | 1 s, doubling to 60 s, cleared by a successful fetch |
| Single flight | One fetch per issuer per event loop, tracked by an `asyncio.Event` |
| Cached read | One dictionary lookup with no lock and no await |
| Loop ownership | In-flight fetches and `JWKSVerifier`s live in a `_LoopState` per loop through `AsyncLoopShardedResource`; every loop shares one `AsyncHttpRequester` |

- The first caller after the fresh lifetime fetches inline. While that fetch runs, other callers on the loop receive the stale endpoints at once, or wait on the flight when no stale copy remains.
- A failed fetch records the backoff. Callers inside the backoff get the stale endpoints while the stale window lasts and `OAuthError` after it, with no network request.
- Fresh and retry deadlines are read from the monotonic clock after the fetch returns, so a slow issuer does not shorten them.
- A cancelled fetch removes its flight and releases its waiters with `OAuthError`. The next call starts a new fetch.
- A discovery document is accepted only when its `issuer` equals the configured issuer and `code_challenge_methods_supported` lists `S256`. [^test-framework-oauth-pkce]

The browser passkey integration fixture uses a Chromium virtual authenticator for registration and assertion. Provider transport fixtures exercise signed OIDC tokens, exact redirect and nonce binding, concurrent callback replay rejection, and Apple's separate handoff. Browser and native integrations issue application-defined sessions after verification. [^identity-verification]

[^passkeys]: `src/py/vertebra/framework/auth/passkeys.py` and `src/py/tests/unit/framework/test_passkeys.py`.
[^oauth]: `src/py/vertebra/framework/auth/oauth.py` and `src/py/tests/unit/framework/test_oauth_pkce.py`.
[^associations]: `src/py/vertebra/framework/auth/associations.py` and `docs/usage/native-webview-identity/native-apps.md`.
[^refresh-tokens]: `src/py/vertebra/framework/security/refresh_tokens.py` — `RefreshTokenService`, `TokenPairService`, and the refresh-token stores in `_refresh_stores.py`.
[^token-cookies]: `src/py/vertebra/framework/security/config.py::TokenCookieConfig` — HttpOnly access and refresh token cookies; `jwt_cookie` mechanism in `security/plugin/core.py`.
[^token-endpoints]: `src/py/vertebra/framework/security/plugin/token_routes.py` — `register_token_endpoints`, the refresh and logout handlers built from client-key and access-verification callables, and the outcome-to-status mapping; startup checks in `validate_token_pairs`.
[^test-builtin-token-endpoints]: `src/py/tests/unit/framework/security/test_security_platform_e2e.py::test_e2e_builtin_token_endpoints_browser_native_logout_and_cli` — browser cookie and native Bearer refresh, CSRF enforcement, device-scoped logout, and the CLI route report for the built-in endpoints.
[^test-token-endpoints]: `src/py/tests/unit/framework/security/test_token_endpoints.py` — every refresh failure in cookie and Bearer mode, body-token versus cookie clearing, logout store failure, cross-subject logout, route metadata, and late route collisions.
[^identity-verification]: `src/py/tests/integration/framework/test_passkey_browser.py`, `src/py/tests/unit/framework/test_oauth_pkce.py`, `docs/usage/native-webview-identity/passkeys.md`, and `docs/usage/native-webview-identity/oauth.md`.

[^src-framework-init-py]: `src/py/vertebra/framework/__init__.py` — Python implementation module (src/py/vertebra/framework/__init__.py).
[^src-framework-plugins-py]: `src/py/vertebra/framework/plugins.py` — Python implementation module (src/py/vertebra/framework/plugins.py).
[^src-framework-di-init-py]: `src/py/vertebra/di/__init__.py` — Python implementation module (src/py/vertebra/di/__init__.py).
[^src-framework-params-init-py]: `src/py/vertebra/framework/params/__init__.py` — Python implementation module (src/py/vertebra/framework/params/__init__.py).
[^src-framework-security-init-py]: `src/py/vertebra/framework/security/__init__.py` — Python implementation module (src/py/vertebra/framework/security/__init__.py).
[^src-framework-security-plugin-py]: `src/py/vertebra/framework/security/plugin/core.py` — Python implementation module (src/py/vertebra/framework/security/plugin/core.py).
[^src-framework-autowire-py]: `src/py/vertebra/framework/autowire.py` — Python implementation module (src/py/vertebra/framework/autowire.py).
[^src-framework-htmx-py]: `src/py/vertebra/framework/frontend/htmx.py` — Python implementation module (src/py/vertebra/framework/frontend/htmx.py).
[^src-framework-ssr-init-py]: `src/py/vertebra/framework/frontend/ssr/__init__.py` — Python implementation module (src/py/vertebra/framework/frontend/ssr/__init__.py).
[^src-framework-openapi-py]: `src/py/vertebra/framework/openapi.py` — Python implementation module (src/py/vertebra/framework/openapi.py).
[^src-framework-vite-py]: `src/py/vertebra/framework/frontend/vite.py` — Framework-neutral Vite asset manifest and HMR tag helpers.
[^src-framework-storage-py]: `src/py/vertebra/framework/storage.py` — Framework-neutral `SyncStorageRegistry` and `AsyncStorageRegistry`.
[^src-framework-queues-asgi-py]: `src/py/vertebra/framework/queues/_asgi.py` — Framework-neutral ASGI queue lifespan and service helpers.
[^src-framework-asyncapi-py]: `src/py/vertebra/framework/asyncapi.py` — Python implementation module (src/py/vertebra/framework/asyncapi.py).
[^src-framework-queues-init-py]: `src/py/vertebra/framework/queues/__init__.py` — Python implementation module (src/py/vertebra/framework/queues/__init__.py).
[^src-framework-queues-plugin-py]: `src/py/vertebra/framework/queues/plugin.py` — Python implementation module (src/py/vertebra/framework/queues/plugin.py).
[^src-framework-channels-py]: `src/py/vertebra/framework/realtime/channels.py` — Python implementation module (src/py/vertebra/framework/realtime/channels.py).
[^src-framework-stores-py]: `src/py/vertebra/framework/stores.py` — Python implementation module (src/py/vertebra/framework/stores.py).
[^src-cache-init-py]: `src/py/vertebra/cache/__init__.py` — Framework-neutral cache store package (`SyncCacheStore`, `AsyncCacheStore`, `CacheStats`).
[^src-framework-email-init-py]: `src/py/vertebra/framework/email/__init__.py` — Python implementation module (src/py/vertebra/framework/email/__init__.py).
[^src-framework-email-plugin-py]: `src/py/vertebra/framework/email/plugin.py` — Python implementation module (src/py/vertebra/framework/email/plugin.py).
[^src-framework-database-py]: `src/py/vertebra/framework/database.py` — Python implementation module (src/py/vertebra/framework/database.py).
[^src-framework-procedures-py]: `src/py/vertebra/framework/routing/procedures.py` — Python implementation module (src/py/vertebra/framework/routing/procedures.py).
[^src-agent-init-py]: `src/py/vertebra/agent/__init__.py` — Python implementation module (src/py/vertebra/agent/__init__.py).
[^src-agent-plugin-py]: `src/py/vertebra/agent/plugin.py` — Python implementation module (src/py/vertebra/agent/plugin.py).
[^src-build-codegen-plugin-py]: `src/py/vertebra/build/codegen/plugin.py` — Python implementation module (src/py/vertebra/build/codegen/plugin.py).
[^src-extensions-broker-plugin-py]: `src/py/vertebra/extensions/broker/plugin.py` — Python implementation module (src/py/vertebra/extensions/broker/plugin.py).
[^src-extensions-grpc-plugin-py]: `src/py/vertebra/extensions/grpc/registry.py::GrpcPlugin` — `GrpcPlugin` `InitPlugin` integration.
[^src-extensions-web-state-py]: `src/py/vertebra/extensions/web/state.py` — Shared Starlette and FastAPI `app.state`, channels, and storage helpers.
[^src-extensions-web-offload-py]: `src/py/vertebra/extensions/web/offload.py` — Shared ASGI middleware, static mount, and OpenAPI offload helpers.
[^src-extensions-web-vite-py]: `src/py/vertebra/extensions/web/vite.py` — Shared Vite and Inertia extension base for Starlette and FastAPI.
[^src-extensions-web-docs-py]: `src/py/vertebra/extensions/web/docs.py` — Shared Starlette and FastAPI OpenAPI/AsyncAPI docs portal mounting.
[^src-extensions-litestar-mcp-init-py]: `src/py/vertebra/extensions/litestar/mcp.py` — Python implementation module (src/py/vertebra/extensions/litestar/mcp.py).
[^src-extensions-litestar-plugin-py]: `src/py/vertebra/extensions/litestar/plugin.py` — Python implementation module (src/py/vertebra/extensions/litestar/plugin.py).
[^src-vertebra-http-src-discovery-rs]: `src/rs/vertebra-http/src/discovery.rs` — Rust implementation module (src/rs/vertebra-http/src/discovery.rs).
[^src-framework-expiry-py]: `src/py/vertebra/framework/expiring_store.py` — `ExpiringStore` with heap-ordered reclamation, capacity rejection, and matched `take`.
[^test-framework-expiry-store]: `src/py/tests/unit/framework/test_expiry_store.py` — expiry order, capacity, `match`, stale-record, equal-expiry, and concurrent `take` tests.
[^src-framework-auth-oauth-py]: `src/py/vertebra/framework/auth/oauth.py` — `OAuthClient._resolve_endpoints`, `_DiscoveryEntry`, `_DiscoveryFailure`, `_LoopState`, and `MemoryOAuthTransactionStore`.
[^test-framework-oauth-pkce]: `src/py/tests/unit/framework/test_oauth_pkce.py` — `test_discovery_is_fetched_once_for_concurrent_begins`, `test_slow_issuer_does_not_block_another_issuer`, `test_failed_discovery_is_cached_with_backoff`, `test_stale_endpoints_are_served_while_refresh_is_in_flight`, `test_stale_endpoints_survive_a_failed_refresh_until_the_stale_window_ends`, `test_cancelled_discovery_releases_waiters_and_allows_a_new_fetch`, `test_one_client_serves_every_event_loop`, and `test_discovery_rejects_unknown_or_downgraded_pkce`.
