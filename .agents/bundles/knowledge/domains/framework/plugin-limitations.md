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
    title: Optional cryptography dependency extra declaration
  - id: src-framework-static-py
    resource: repo:src/py/vertebra/framework/frontend/static.py
    title: StaticFilesPlugin and SPAPlugin Python fallback middleware
  - id: src-framework-negotiation-py
    resource: repo:src/py/vertebra/framework/routing/negotiation.py
    title: Pure-stdlib RFC 9110 Accept and Accept-Encoding negotiation helpers
  - id: src-middleware-builtin-py
    resource: repo:src/py/vertebra/framework/middleware/builtin.py
    title: Python fallback CompressionMiddleware optional Brotli and Zstd codecs
---

# Built-In Plugin Limitations

<!-- truth: start -->
- `RateLimitConfig` uses a custom `key_extractor` when supplied. Otherwise it reads the configured hop from `key_header`, falling back to `request.client[0]` and then a shared empty key. Set `key_header=None` to use the peer directly [^limit-options][^src-framework-security-plugin-py].
- The native `RateLimitGuard` has process-local buckets. A shared plugin instance also shares its limiter. Use a shared `RateLimitStore` for cross-process enforcement [^src-security-rate-limit-py].
- CSRF tokens are signed with `CsrfConfig.secret` but are not bound to a session and do not expire [^src-framework-security-plugin-py].
- `JWTAuthGuard` and `JWKSVerifier` reject a token that carries `aud` when no audience is expected, so identity-provider tokens need `JWKSConfig.audience`, `SecurityConfig.jwt_audience`, or a per-call `audience=` [^src-framework-security-plugin-py].
- An IAP source alone does not make the `SecurityContext` provider asynchronous. JWKS verification, async resolvers and other async mechanisms can select the async path [^src-framework-security-plugin-py].
- `TelemetryPlugin` spans and `/rpcz` counts come from `before_send`, which streaming, SSE, Arrow, storage, and tuple responses bypass; an unmatched request gets a zero-length span named by its method [^src-telemetry-plugin-py] [^src-server-platform-py] [^src-server-responses-py].
- `TelemetryPlugin` inserts a first application guard, so every route runs through the guarded invoker while spans or trace propagation are enabled, and spans awaiting a response are capped by `TelemetryConfig.open_span_capacity` [^src-telemetry-plugin-py].
- `LoggingConfig.configure_stdlib()` sets the root logger level and shutdown does not restore it [^src-telemetry-logger-py].
- One `InertiaPlugin` instance owns one middleware pair, so two live applications sharing it render through the SSR client of the application readied last; a handler annotated with a return type that cannot be an `InertiaResponse` is not negotiated even if it returns one [^src-framework-inertia-init-py] [^src-server-handler-spec-py].
- One `QueuePlugin` instance serves one application and refuses a second [^src-framework-queues-plugin-py].
- An application closes every store registered through `StoresPlugin` at shutdown, so a store shared by two applications is closed by each [^src-framework-stores-py].
- `SecurityPlugin` keeps compiled routes per app in `_routes_by_app`. Explicit `csrf_required=True` takes precedence over prefix exclusions on unsafe methods [^src-framework-security-plugin-py].
- Custom `AuthorizationSnapshot` DI overrides are narrowed through `resolve_authorization(snap, sec_ctx.restrictions)` so route/credential restrictions are never bypassed; `StepUpGrantState.evidence_traits()` retains `purpose:<x>` traits, while bare `req.purpose` values do not match `evidence.methods` or `amr` directly [^src-server-guards-py] [^src-security-principal-py] [^src-security-step-up-py].
- `cryptography>=42.0` is an optional extra (`vertebra-core[cryptography]`) rather than a core dependency; `KVSessionStore`/`SQLSpecSessionStore` multi-key account index and `rebind` updates are non-transactional across independent KV writes, `AsgiWebSocketRegistry` runs no background periodic recheck watcher, and OAuth handoff `ProviderTokenSet` encryption depends on a caller-configured secret protector [^src-pyproject-toml] [^src-security-sessions-py] [^src-asgi-ws-bridge-py] [^src-auth-oauth-accounts-py].
- The `StaticFilesPlugin` and `SPAPlugin` Python fallback reads whole files and ignores `Range`, and under a plugin mounted at `/` protected names shadow native routes in both runtimes [^src-framework-static-py].
- `CompressionMiddleware` delegates `Accept-Encoding` negotiation to `vertebra.framework.routing.negotiation.accepts_encoding`, while runtime Brotli compression requires optional `brotli` or `brotlicffi` (absent in the default test `.venv`, causing `test_compression_middleware_cache.py` Brotli cases to skip) [^src-framework-negotiation-py] [^src-middleware-builtin-py].
- `PasskeyConfig` defaults to `resident_key="required"`, `user_verification="required"`, `attestation="none"`, and `allow_self_attestation=True`. Non-`"none"` attestation (`"indirect"`, `"direct"`, `"enterprise"`) verifies `packed`, `fido-u2f`, and `apple` statements (rejecting `none`, `tpm`, `android-key`, `android-safetynet`, and ECDAA) and checks `x5c` chains against `trusted_attestation_roots_pem` only when caller-supplied roots are configured without bundling FIDO MDS roots [^src-auth-passkeys-py].
<!-- truth: end -->

## Operational Boundaries

- `trusted_proxy_hops` counts from the right, starting at one. The standalone `forwarded_client_key` extractor requires `trusted_proxies` when given a hop count. A hop count by itself in `RateLimitConfig` does not verify the network peer [^src-security-rate-limit-py][^limit-options].
- **Audience is always checked**: `JWTAuthGuard` and `JWKSVerifier` take the expected issuer and audience from their own configuration or from the verify call. `SecurityPlugin` passes `SecurityConfig.jwt_issuer` and `jwt_audience` where the guard or verifier has none. Callers that hold a verifier directly (the gRPC registry, agent identity sources, the Litestar and Starlette backends) set `JWKSConfig.audience`.
- **Spans follow `before_send`**: the [`TelemetryPlugin`](../../../../../src/py/vertebra/framework/telemetry.py)[^src-telemetry-plugin-py] guard opens a span for each matched route and the `before_send` hook closes it. A response that never reaches the hook leaves its entry in the open-span map until it is evicted, and a request rejected before guards run is matched to an open span only when its request id agrees.
- Give each application its own stateful plugin instances when their middleware, limiters or shutdown handlers own resources. A store registered with multiple applications may be closed by each one.
- **Store ownership**: [`StoresPlugin`](../../../../../src/py/vertebra/framework/stores.py)[^src-framework-stores-py] hands its stores to the application, which closes them at shutdown. `PasskeyPlugin` never closes a store, and `OAuthPlugin`, `SSRPlugin`, `GrpcPlugin`, and `SecurityPlugin` close only the clients they built.
- **Security platform boundaries**: [`enforce_csrf`](../../../../../src/py/vertebra/framework/security/plugin/core.py)[^src-framework-security-plugin-py] applies `exclude_prefixes` only when a route carries no explicit plan (`plan is None`), preserving opted-in `csrf_required=True` under excluded prefixes while bypassing safe HTTP methods. [`rate_limit.py`](../../../../../src/py/vertebra/framework/security/rate_limit.py)[^src-security-rate-limit-py] rejects `trusted_proxy_hops` when `trusted_proxies` is empty; cross-worker atomic rate-limit increments require a shared store rather than per-process limiters. [`sessions.py`](../../../../../src/py/vertebra/framework/security/sessions.py)[^src-security-sessions-py] leaves `KVSessionStore` / `SQLSpecSessionStore` account index maintenance non-atomic across concurrent multi-key mutations, [`AsgiWebSocketRegistry`](../../../../../src/py/vertebra/server/protocols/asgi/ws_bridge.py)[^src-asgi-ws-bridge-py] checks ticket/epoch validity at connect without a background periodic watcher, and [`oauth_accounts/services.py`](../../../../../src/py/vertebra/framework/auth/oauth_accounts/services.py)[^src-auth-oauth-accounts-py] relies on a configured protector to encrypt persisted `ProviderTokenSet` payloads.

- **Static fallback scope**: the [`StaticFilesPlugin` and `SPAPlugin`](../../../../../src/py/vertebra/framework/frontend/static.py)[^src-framework-static-py] Python fallback, which in-process test clients and apps without Rust offload use, reads each file whole and answers a `Range` request with `200` and the full body. Rust serves ranges in production. Python sends HTML as `text/html; charset=utf-8` and Rust as `text/html`, because cross-origin isolation compares the MIME string exactly. Extensions outside the [static extension table](routing-and-app.md#static-extension-table) are `application/octet-stream` in both runtimes, including `.csv` and `.zip`.
- **Root-mount route shadowing**: protected names (build metadata files, `.vertebra/`, and Windows device names such as `lpt1` or `aux`, with any extension) return `404` before routing in both runtimes. Under a static or SPA plugin mounted at `/`, a native route with such a segment, such as `/api/printers/lpt1`, never runs. List route prefixes such as `/api` in `exclude_prefixes`.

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
[^src-pyproject-toml]: `pyproject.toml` — Optional `cryptography` dependency extra declaration.
[^src-framework-static-py]: `src/py/vertebra/framework/frontend/static.py` — `StaticFilesPlugin` and `SPAPlugin` Python fallback middleware.
[^src-framework-negotiation-py]: `src/py/vertebra/framework/routing/negotiation.py` — Pure-stdlib RFC 9110 `Accept` and `Accept-Encoding` negotiation helpers.
[^src-middleware-builtin-py]: `src/py/vertebra/framework/middleware/builtin.py` — Python fallback `CompressionMiddleware` optional Brotli and Zstd codecs.
[^src-auth-passkeys-py]: `src/py/vertebra/framework/auth/passkeys.py::PasskeyConfig` — Passkey policy defaults and supported WebAuthn attestation statement formats (`packed`, `fido-u2f`, `apple`, `none`).
[^limit-options]: `src/py/vertebra/framework/security/config.py::RateLimitConfig` — Rate-limit key defaults and store policy.
