---
type: Gotcha
title: Built-In Plugin Limitations
description: Operational boundaries of the built-in security, telemetry, Z-Pages, Inertia, queue, store, and static file plugins that applications and maintainers must account for.
status: stable
tags:
  - framework
  - plugins
  - security
  - telemetry
  - limitations
generated:
  by: agent:coordinator
  at: "2026-12-01T22:25:00Z"
verified:
  - by: agent:executor
    at: "2026-12-20T20:55:00Z"
    commit: "712f80c60"
  - by: agent:executor
    at: "2026-12-19T18:35:00Z"
    commit: 48cc1425
  - by: agent:bb-executor
    at: "2026-12-17T01:50:00Z"
    commit: 5adf4c459
  - by: agent:flow-docs
    at: '2026-12-13T15:48:03Z'
    commit: 30416beb
  - by: agent:coordinator
    at: "2026-12-08T02:15:00Z"
    commit: 8be11953
  - by: agent:flow-executor
    at: "2026-12-06T06:15:00Z"
    commit: c111e2ea
  - by: agent:coordinator
    at: "2026-12-01T22:25:00Z"
    commit: ebe14eed
sources:
  - id: limit-options
    resource: repo:src/py/vertebra/framework/security/config.py::RateLimitConfig
    title: Rate-limit key defaults and store policy
  - id: src-framework-security-plugin-py
    resource: repo:src/py/vertebra/framework/security/plugin/core.py
    title: SecurityPlugin guards, RateLimitGuard, CsrfMiddleware, JWTAuthGuard, and JWKSVerifier
  - id: src-telemetry-plugin-py
    resource: repo:src/py/vertebra/framework/telemetry.py
    title: TelemetryPlugin request span guard, before_send hook, and logging lifecycle
  - id: src-server-platform-py
    resource: repo:src/py/vertebra/server/platform.py
    title: ZPagesPlugin RPC tracker and adapter discovery
  - id: src-server-responses-py
    resource: repo:src/py/vertebra/server/responses/coercion.py
    title: Native dispatch before_send predicate (_runs_before_send)
  - id: src-server-handler-spec-py
    resource: repo:src/py/vertebra/server/dispatch/handlers.py
    title: Inertia handler wrapping in compile_handler_spec
  - id: src-framework-inertia-init-py
    resource: repo:src/py/vertebra/framework/frontend/inertia/__init__.py
    title: InertiaPlugin middleware pair and SSR client adoption
  - id: src-framework-queues-plugin-py
    resource: repo:src/py/vertebra/framework/queues/plugin.py
    title: QueuePlugin application binding
  - id: src-framework-stores-py
    resource: repo:src/py/vertebra/framework/stores.py
    title: StoresPlugin store registration
  - id: src-telemetry-logger-py
    resource: repo:src/py/vertebra/telemetry/logger.py
    title: LoggingConfig.configure_stdlib root logger setup
  - id: src-security-rate-limit-py
    resource: repo:src/py/vertebra/framework/security/rate_limit.py
    title: Trusted-proxy hop extraction and non-empty trusted_proxies validation
  - id: src-security-principal-py
    resource: repo:src/py/vertebra/framework/security/principal.py
    title: Evidence trait matching and CredentialRestrictions resolution
  - id: src-security-step-up-py
    resource: repo:src/py/vertebra/framework/security/step_up.py
    title: StepUpGrantState evidence_traits purpose prefix contract
  - id: src-security-sessions-py
    resource: repo:src/py/vertebra/framework/security/sessions.py
    title: KVSessionStore and SQLSpecSessionStore account index and rebind semantics
  - id: src-server-guards-py
    resource: repo:src/py/vertebra/server/dispatch/guards.py
    title: Guard AuthorizationSnapshot DI override restriction intersection
  - id: src-asgi-ws-bridge-py
    resource: repo:src/py/vertebra/server/protocols/asgi/ws_bridge.py
    title: AsgiWebSocketRegistry session tracking without periodic background recheck
  - id: src-auth-oauth-accounts-py
    resource: repo:src/py/vertebra/framework/auth/oauth_accounts/services.py
    title: OAuthAccountService account ID generation and ProviderTokenSet storage
  - id: src-auth-passkeys-py
    resource: repo:src/py/vertebra/framework/auth/passkeys.py::PasskeyConfig
    title: PasskeyConfig policy defaults and supported WebAuthn attestation statement formats
  - id: src-pyproject-toml
    resource: repo:pyproject.toml
    title: Companion-only extras declaration (cryptography and brotli are optional third-party dependencies, not extras)
  - id: src-framework-static-py
    resource: repo:src/py/vertebra/framework/frontend/static.py
    title: StaticFilesPlugin and SPAPlugin Python fallback middleware
  - id: src-framework-negotiation-py
    resource: repo:src/py/vertebra/framework/routing/negotiation.py
    title: Pure-stdlib RFC 9110 Accept and Accept-Encoding negotiation helpers
  - id: src-middleware-builtin-py
    resource: repo:src/py/vertebra/framework/middleware/builtin.py
    title: Python fallback CompressionMiddleware optional Brotli and Zstd codecs
  - id: src-security-csrf-py
    resource: repo:src/py/vertebra/framework/security/csrf.py
    title: CsrfMiddleware timestamp expiry and session-bound HMAC verification
  - id: src-server-streaming-py
    resource: repo:src/py/vertebra/server/responses/streaming.py
    title: Direct-submit header, error, and completion hook dispatch for special returns
  - id: src-security-websocket-py
    resource: repo:src/py/vertebra/framework/security/websocket.py::WebSocketSecurityConfig
    title: WebSocketSecurityConfig periodic active-session recheck verification
---

# Built-In Plugin Limitations

<!-- truth: start -->
- `RateLimitConfig` uses a custom `key_extractor` when supplied. Otherwise it reads the configured hop from `key_header`, falling back to `request.client[0]` and then a shared empty key `""`. Set `key_header=None` to key on `request.client[0]` directly, or pass `forwarded_client_key` with non-empty `trusted_proxies` to validate proxy peers [^limit-options][^src-framework-security-plugin-py][^src-security-rate-limit-py].
- Without `store` or `store_url`, `RateLimitGuard` uses process-local buckets shared across apps sharing the plugin instance. Setting `store` or `store_url` (`CacheRateLimitStore`) selects shared cross-worker enforcement with `fail_closed=True` (`503` on store failure) and refcounted shutdown of plugin-owned stores [^limit-options][^src-security-rate-limit-py][^src-framework-security-plugin-py].
- `CsrfMiddleware` signs `<nonce>.<issued_at>` tokens with `CsrfConfig.secret`; expiry (`ttl_seconds=None`) and session binding (`bind_session=False`) are opt-in defaults, and legacy `<nonce>.<signature>` tokens remain accepted while `ttl_seconds` is `None` [^src-security-csrf-py][^src-framework-security-plugin-py].
- `JWTAuthGuard` and `JWKSVerifier` reject a token that carries `aud` when no audience is expected, so identity-provider tokens need `JWKSConfig.audience`, `SecurityConfig.jwt_audience`, or a per-call `audience=` [^src-framework-security-plugin-py].
- An IAP source alone does not make the `SecurityContext` provider asynchronous. JWKS verification, async resolvers and other async mechanisms can select the async path [^src-framework-security-plugin-py].
- Direct `before_send` hooks and `TelemetryPlugin` spans cover streaming byte iterables, Arrow, `StreamingStorageResponse`, and unary tuple responses (propagating `traceparent`, closing spans with `500` on mid-stream errors, and invoking `/rpcz` on header carriers); `TopicSubscription` SSE and `GrpcResponseStream` returns still bypass header-stage `before_send` and `/rpcz` while closing `TelemetryPlugin` spans via `on_direct_submit`, and unmatched requests record zero-length method spans [^src-telemetry-plugin-py] [^src-server-platform-py] [^src-server-responses-py] [^src-server-streaming-py].
- `TelemetryPlugin` tags its `before_send` hook as observation-only (`mark_observation_before_send`), keeping native batch fast paths (`drive_native_batch` / `submit_batch_raw`) active alongside `ZPagesPlugin`. Spans awaiting a response are capped by `TelemetryConfig.open_span_capacity` and close deterministically across buffered and streaming replies [^src-telemetry-plugin-py] [^src-server-platform-py].
- `LoggingConfig.configure_stdlib()` sets the root logger level and shutdown detaches the `LogHandler` only after the last app using the plugin stops, without restoring the prior root logger level [^src-telemetry-logger-py] [^src-telemetry-plugin-py].
- Sharing one `InertiaPlugin` across multiple applications isolates each additional app with its own `_InertiaAppBinding` middleware pair, SSR client, circuit breaker, and CSP nonce state, and refcounts owned SSR client shutdown; a handler annotated with a return type that cannot be an `InertiaResponse` is not negotiated even if it returns one [^src-framework-inertia-init-py] [^src-server-handler-spec-py].
- One `QueuePlugin` instance is idempotent when re-initialized on the same `AppConfig` and fails fast with `ImproperConfigurationError` if attached to a second application [^src-framework-queues-plugin-py].
- `StoresPlugin.on_app_init` preserves existing `app_config.stores` entries without mutating plugin state, and `Vertebra` reference-counts shared stores (`acquire_shared_stores` / `release_shared_stores`) so a store shared across apps closes only when the last app shuts down [^src-framework-stores-py].
- `SecurityPlugin` compiles per-route `SecurityRuntimePlan` objects per app in `_routes_by_app`, caches AESGCM/CSP and `kid` lookup dicts, isolates per-app session cookie names for CSRF binding, and refcounts owned `JWKSVerifier`, `IapIdentitySource`, and `RateLimitStore` shutdown across shared apps; explicit `csrf_required=True` takes precedence over prefix exclusions on unsafe methods [^src-framework-security-plugin-py].
- Custom `AuthorizationSnapshot` DI overrides are narrowed through `resolve_authorization(snap, sec_ctx.restrictions)` so route/credential restrictions are never bypassed; `StepUpGrantState.evidence_traits()` retains `purpose:<x>` traits, while bare `req.purpose` values do not match `evidence.methods` or `amr` directly [^src-server-guards-py] [^src-security-principal-py] [^src-security-step-up-py].
- `cryptography>=42.0` is an optional third-party dependency (installed in the `test-protocols` dev group rather than as a core dependency or package extra); `KVSessionStore` and `SQLSpecSessionStore` serialize per-account index and `rebind` mutations with per-account `asyncio.Lock` and distributed `set_if_absent` leases on `AtomicKeyValueStoreProtocol` stores (per-process only on non-atomic stores), `AsgiWebSocketRegistry` spawns a periodic active-session recheck watcher only when `refresh_interval` and `verify_active_session` are configured, and OAuth handoff `ProviderTokenSet` encryption depends on a caller-configured secret protector [^src-pyproject-toml] [^src-security-sessions-py] [^src-asgi-ws-bridge-py] [^src-security-websocket-py] [^src-auth-oauth-accounts-py].
- The `StaticFilesPlugin` and `SPAPlugin` Python fallback streams single-range `bytes=` `Range` requests (`206`/`416`) through worker middleware (ignoring multi-range or non-`bytes` headers per RFC 9110 §14.1.2 and buffering only outside a worker middleware slot); under a plugin mounted at `/`, protected names shadow native routes in both runtimes [^src-framework-static-py].
- `CompressionMiddleware` delegates `Accept-Encoding` negotiation to `vertebra.framework.routing.negotiation.accepts_encoding`, while runtime Brotli compression requires optional `brotli` or `brotlicffi` (absent in the default test `.venv`, causing `test_compression_middleware_cache.py` Brotli cases to skip) [^src-framework-negotiation-py] [^src-middleware-builtin-py].
- `PasskeyConfig` defaults to `resident_key="required"`, `user_verification="required"`, `attestation="none"`, and `allow_self_attestation=True`. Non-`"none"` attestation (`"indirect"`, `"direct"`, `"enterprise"`) verifies `packed`, `fido-u2f`, and `apple` statements (rejecting `none`, `tpm`, `android-key`, `android-safetynet`, and ECDAA) and checks `x5c` chains against `trusted_attestation_roots_pem` only when caller-supplied roots are configured without bundling FIDO MDS roots [^src-auth-passkeys-py].
<!-- truth: end -->

## Operational Boundaries

- `trusted_proxy_hops` counts from the right, starting at one. The standalone `forwarded_client_key` extractor requires `trusted_proxies` when given a hop count. A hop count by itself in `RateLimitConfig` does not verify the network peer [^src-security-rate-limit-py][^limit-options].
- **Audience is always checked**: `JWTAuthGuard` and `JWKSVerifier` take the expected issuer and audience from their own configuration or from the verify call. `SecurityPlugin` passes `SecurityConfig.jwt_issuer` and `jwt_audience` where the guard or verifier has none. Callers that hold a verifier directly (the gRPC registry, agent identity sources, the Litestar and Starlette backends) set `JWKSConfig.audience`.
- **Spans and `before_send` on direct responses**: the [`TelemetryPlugin`](../../../../../src/py/vertebra/framework/telemetry.py)[^src-telemetry-plugin-py] guard opens a span for each matched route. Buffered responses run full `before_send`, while streaming byte iterables, Arrow, `StreamingStorageResponse`, and unary tuple returns run header-stage `before_send` (`on_direct_headers` for `traceparent`, plus plain hooks like `/rpcz`) before flushing and close the span via `on_direct_submit` (recording `500` via `on_direct_error` on mid-stream failure). `TopicSubscription` SSE and `GrpcResponseStream` returns still skip header-stage `before_send` while closing `TelemetryPlugin` spans on completion, and a request rejected before guards run matches an open span only when its request id agrees [^src-server-streaming-py].
- **Plugin and store sharing**: [`InertiaPlugin`](../../../../../src/py/vertebra/framework/frontend/inertia/__init__.py)[^src-framework-inertia-init-py], [`SecurityPlugin`](../../../../../src/py/vertebra/framework/security/plugin/core.py)[^src-framework-security-plugin-py], [`TelemetryPlugin`](../../../../../src/py/vertebra/framework/telemetry.py)[^src-telemetry-plugin-py], and [`StoresPlugin`](../../../../../src/py/vertebra/framework/stores.py)[^src-framework-stores-py] isolate per-app bindings and reference-count plugin-owned or shared store/client shutdown across attached apps, whereas [`QueuePlugin`](../../../../../src/py/vertebra/framework/queues/plugin.py)[^src-framework-queues-plugin-py] accepts only one application (`PasskeyPlugin` never closes a store, and `OAuthPlugin`, `SSRPlugin`, and `GrpcPlugin` close only the clients they built).
- **Security platform boundaries**: [`enforce_csrf`](../../../../../src/py/vertebra/framework/security/plugin/core.py)[^src-framework-security-plugin-py] applies `exclude_prefixes` only when a route carries no explicit plan (`plan is None`), preserving opted-in `csrf_required=True` under excluded prefixes while bypassing safe HTTP methods; [`CsrfMiddleware`](../../../../../src/py/vertebra/framework/security/csrf.py)[^src-security-csrf-py] enforces `ttl_seconds` and session binding only when configured. [`rate_limit.py`](../../../../../src/py/vertebra/framework/security/rate_limit.py)[^src-security-rate-limit-py] rejects `trusted_proxy_hops` when `trusted_proxies` is empty, and cross-worker atomic rate-limit increments require `RateLimitConfig.store` or `store_url` (`CacheRateLimitStore`) rather than per-process limiters. [`sessions.py`](../../../../../src/py/vertebra/framework/security/sessions.py)[^src-security-sessions-py] relies on backing-store `set_if_absent` leases for cross-worker atomic account index mutations (falling back to process-local `asyncio.Lock` on non-atomic stores), [`AsgiWebSocketRegistry`](../../../../../src/py/vertebra/server/protocols/asgi/ws_bridge.py)[^src-asgi-ws-bridge-py] runs periodic active-session rechecks only when `WebSocketSecurityConfig.refresh_interval`[^src-security-websocket-py] is set, and [`oauth_accounts/services.py`](../../../../../src/py/vertebra/framework/auth/oauth_accounts/services.py)[^src-auth-oauth-accounts-py] relies on a configured protector to encrypt persisted `ProviderTokenSet` payloads.

- **Static fallback scope**: the [`StaticFilesPlugin` and `SPAPlugin`](../../../../../src/py/vertebra/framework/frontend/static.py)[^src-framework-static-py] Python fallback, which in-process test clients and apps without Rust offload use, streams single-range `bytes=` requests (`206 Partial Content`, `416 Range Not Satisfiable`) through worker middleware and ignores multi-range or non-`bytes` headers per RFC 9110 §14.1.2 (answering with `200`). Python sends HTML as `text/html; charset=utf-8` and Rust as `text/html`, because cross-origin isolation compares the MIME string exactly. Extensions outside the [static extension table](routing-and-app.md#static-extension-table) are `application/octet-stream` in both runtimes, including `.csv` and `.zip`.
- **Root-mount route shadowing**: protected names (build metadata files, `.vertebra/`, and Windows device names such as `lpt1` or `aux`, with any extension) return `404` before routing in both runtimes. Under a static or SPA plugin mounted at `/`, a native route with such a segment, such as `/api/printers/lpt1`, never runs. List route prefixes such as `/api` in `exclude_prefixes`.
- **DI resolution, MFA eviction, and queue event shutdown**: In `src/py/vertebra/di/_context.py`, single-request `_resolve_plan_sync` does not hold `owner._lock` across `_instantiate_sync` because transitive sync dependencies resolve on the same scope while dynamic re-entrancy is rejected via `_CTX_RUNNING_PROVIDER_SLOT`. It rejects `_InFlightFuture` with `DIScopeError` and publishes resolved values through `setdefault` (with lazy `_lock`, `_values`, and `_attachments` initialization guarded by the 64-stripe `_LOCK_INIT_GUARDS` table). When `allow_lazy_seeds=True`, `DIContext` defers missing-seed checks across `self` and enclosing parents so callers such as `Vertebra` startup, MCP tools, queue workers, and procedures can nest contexts before optional parent-scope seeds are supplied; default `allow_lazy_seeds=False` remains strict. Sync generators resolved asynchronously enter and tear down on one dedicated single-thread `ThreadPoolExecutor` (preserving thread affinity and avoiding default-pool starvation) and propagate `ContextVar` updates and `reset()` removals back to the caller context; CPython restricts `Token.reset()` to its originating context, so deleting a previously unset `ContextVar` only takes effect when teardown runs in the same `contextvars.Context` as `solve()` (always true for `async with DIContext`), while overwritten values propagate regardless. In `src/py/vertebra/framework/auth/mfa.py`, the store keeps earliest-expiring live-entry eviction at `max_size`. In `src/py/vertebra/framework/queues/events.py`, `QueueEventLog.close()` stays synchronous, so async callers call `aclose()` (wired into `QueueService.close()`).
- **Retained Cargo dependencies and ABI alignment**: `src/rs/vertebra-core/src/buffer.rs::CacheLine` stays 64-byte aligned on Linux aarch64 and 128-byte aligned on macOS aarch64 to preserve `ShmHeader` ABI v3 (640 bytes on Linux aarch64, 1,152 bytes on macOS aarch64), while in-process padded counters (`BatchBridge` and `ShmDispatcher`) use `src/rs/vertebra-core/src/layout.rs::CacheLine`. `src/rs/vertebra-resp/Cargo.toml` keeps `gcp-auth` enabled for Memorystore IAM in `redis` and `valkey` wheels; `src/rs/vertebra-http/Cargo.toml` keeps `brotli`, `flate2`, `zstd`, and `jsonwebtoken` unconditional because `payload.rs` decompresses inbound bodies and `jwks.rs` verifies tokens; `src/rs/vertebra-py/Cargo.toml` keeps `jsonwebtoken` for `JWTGuard` and `vertebra-db` `codecs-*` for native adapters.

Current plugin capabilities live in [Framework Subdomains](subdomains.md).

[^src-framework-security-plugin-py]: `src/py/vertebra/framework/security/plugin/core.py` — `SecurityPlugin` guards, `RateLimitGuard`, `CsrfMiddleware`, `JWTAuthGuard`, and `JWKSVerifier`.
[^src-telemetry-plugin-py]: `src/py/vertebra/framework/telemetry.py` — `TelemetryPlugin` request span guard, `before_send` hook, and logging lifecycle.
[^src-server-platform-py]: `src/py/vertebra/server/platform.py` — `ZPagesPlugin` RPC tracker and adapter discovery.
[^src-server-responses-py]: `src/py/vertebra/server/responses/coercion.py` — Native dispatch `before_send` predicate (`_runs_before_send`).
[^src-server-handler-spec-py]: `src/py/vertebra/server/dispatch/handlers.py` — Inertia handler wrapping in `compile_handler_spec`.
[^src-framework-inertia-init-py]: `src/py/vertebra/framework/frontend/inertia/__init__.py` — `InertiaPlugin` middleware pair and SSR client adoption.
[^src-framework-queues-plugin-py]: `src/py/vertebra/framework/queues/plugin.py` — `QueuePlugin` application binding.
[^src-framework-stores-py]: `src/py/vertebra/framework/stores.py` — `StoresPlugin` store registration.
[^src-telemetry-logger-py]: `src/py/vertebra/telemetry/logger.py` — `LoggingConfig.configure_stdlib` root logger setup.
[^src-security-rate-limit-py]: `src/py/vertebra/framework/security/rate_limit.py` — Trusted-proxy hop extraction and non-empty `trusted_proxies` validation.
[^src-security-principal-py]: `src/py/vertebra/framework/security/principal.py` — Evidence trait matching and `CredentialRestrictions` resolution.
[^src-security-step-up-py]: `src/py/vertebra/framework/security/step_up.py` — `StepUpGrantState.evidence_traits()` `purpose:<x>` contract.
[^src-security-sessions-py]: `src/py/vertebra/framework/security/sessions.py` — `KVSessionStore` and `SQLSpecSessionStore` account index and `rebind` semantics.
[^src-server-guards-py]: `src/py/vertebra/server/dispatch/guards.py` — Guard `AuthorizationSnapshot` DI override restriction intersection.
[^src-asgi-ws-bridge-py]: `src/py/vertebra/server/protocols/asgi/ws_bridge.py` — `AsgiWebSocketRegistry` session tracking without periodic background recheck.
[^src-auth-oauth-accounts-py]: `src/py/vertebra/framework/auth/oauth_accounts/services.py` — `OAuthAccountService` account ID generation and `ProviderTokenSet` storage.
[^src-pyproject-toml]: `pyproject.toml` — Companion-only extras declaration (`cryptography` and `brotli` are optional third-party dependencies, not package extras).
[^src-framework-static-py]: `src/py/vertebra/framework/frontend/static.py` — `StaticFilesPlugin` and `SPAPlugin` Python fallback middleware.
[^src-framework-negotiation-py]: `src/py/vertebra/framework/routing/negotiation.py` — Pure-stdlib RFC 9110 `Accept` and `Accept-Encoding` negotiation helpers.
[^src-middleware-builtin-py]: `src/py/vertebra/framework/middleware/builtin.py` — Python fallback `CompressionMiddleware` optional Brotli and Zstd codecs.
[^src-auth-passkeys-py]: `src/py/vertebra/framework/auth/passkeys.py::PasskeyConfig` — Passkey policy defaults and supported WebAuthn attestation statement formats (`packed`, `fido-u2f`, `apple`, `none`).
[^limit-options]: `src/py/vertebra/framework/security/config.py::RateLimitConfig` — Rate-limit key defaults and store policy.
[^src-security-csrf-py]: `src/py/vertebra/framework/security/csrf.py` — `CsrfMiddleware` timestamp expiry and session-bound HMAC verification.
[^src-server-streaming-py]: `src/py/vertebra/server/responses/streaming.py` — Direct-submit header, error, and completion hook dispatch for special returns.
[^src-security-websocket-py]: `src/py/vertebra/framework/security/websocket.py::WebSocketSecurityConfig` — Periodic active-session recheck verification contract.
