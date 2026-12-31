# Dependency Injection, Security & OpenAPI

Vertebra includes scoped dependency injection, native HTTP middleware with ingress offload, structured request logging, declarative route guards, CSRF protection, rate limiting, key-value stores, server-side sessions, and OpenAPI and AsyncAPI schema builders. See [Queues, LiveState, Email & Telemetry](queues-and-realtime.md) for background tasks, real-time state, email, and observability.

## Dependency Injection

Register dependencies on an app, router, controller, route, or procedure using `Provider` or the `@provide` decorator. The dependency injection module lives in `vertebra.di` inside `vertebra-core`, so you can also use `Provider`, `DIRegistry`, and `DIContext` in scripts and workers without `vertebra-server`. Providers can be plain functions, classes, or sync and async generators. Pass `sync_to_thread=True` or `sync_to_thread=False` explicitly on non-class synchronous callables, and omit it on classes, async functions, and generators. Declare injected handler parameters explicitly with `NamedDependency[T]` (matched by parameter name) or `TypeDependency[T]` (matched by type annotation):

```python
from vertebra import NamedDependency, Provider, Vertebra, get, provide
from vertebra.di import TypeDependency


class ServiceSettings:
    def __init__(self, region: str) -> None:
        self.region = region


class RegionFormatter:
    def format_region(self, region: str) -> str:
        return region.upper()


def provide_settings() -> ServiceSettings:
    return ServiceSettings(region="us-east")


@provide(scope="app", sync_to_thread=False)
def provide_formatter() -> RegionFormatter:
    return RegionFormatter()


@get("/status")
async def status(
    settings: NamedDependency[ServiceSettings],
    formatter: TypeDependency[RegionFormatter],
) -> dict[str, str]:
    return {"region": formatter.format_region(settings.region)}


app = Vertebra(
    route_handlers=[status],
    dependencies={
        "settings": Provider(provide_settings, scope="app", sync_to_thread=False),
        RegionFormatter: provide_formatter,
    },
)
```

Dependencies support `app`, `request`, and `handler` scopes. `DIRegistry` freezes
and validates the dependency graph at startup, rejecting missing providers,
cycles, and captive dependencies (such as an `app`-scoped provider depending on
a `request`-scoped provider). Request-scoped generators can yield a resource and
release it when the request ends. App-scoped generators release their resource
on `app.shutdown()`; a later `app.startup()` on the same app, such as a second
test client, builds fresh app-scoped instances. A provider declared on an inner layer overrides
a provider with the same key declared on an outer layer.

## HTTP Middleware, Ingress Offload & Request Logging

Attach custom middleware via `Vertebra(middleware=[...])` or per-layer `middleware=` on `Router`, `Controller`, and `Route`. Each middleware implements `MiddlewareProtocol` (`(request, call_next) -> Response | Awaitable[Response]`), runs in outermost-to-innermost order, and can add repeated headers (such as multiple `Set-Cookie` headers) with `Response.append_header(name, value)`.

Configure built-in HTTP policies directly on `Vertebra(...)`:

- **`CORSConfig`**: Cross-origin preflight and response header negotiation (`allow_origins`, `allow_origin_regex`, `allow_methods`, `allow_headers`, `allow_credentials`, `expose_headers`, `max_age`).
- **`CompressionConfig`**: Choose gzip, Brotli or zstd with `backend`. Set `minimum_size`, `exclude_content_types` and `exclude_paths` to skip responses. Python middleware uses the standard library for gzip. Install `brotli` for Brotli or `zstandard` for zstd on Python 3.12 and 3.13 (Python 3.14+ uses stdlib `compression.zstd`).
- **`ProxyHeadersConfig`**: Trusted reverse-proxy `X-Forwarded-For` / `X-Forwarded-Proto` / `X-Forwarded-Host` rewriting (`trusted_hosts`, `trusted_proxy_hops`, `strip_untrusted`) populating `Request.client`, `Request.scheme`, and `Request.host` (including HTTP/3 peer socket IPs).
- **`AllowedHostsConfig`**: Host header validation with optional `www.` redirect (`allowed_hosts`, `exclude_paths`, `www_redirect`, `redirect_domains`).
- **`RequestLoggingConfig`**: Structured JSON or text access logging with selectable `request_fields` and `response_fields`, case-insensitive redaction (`obfuscate_headers`, `obfuscate_cookies`, `obfuscate_body_fields`), precompiled `exclude_paths`, `x-request-id`, and W3C `trace_id` / `span_id` propagation.

When serving under `vtb run`, `vertebra-http` executes CORS, compression, proxy-header parsing, host validation, and access logging off the GIL. Under `SyncTestClient` or custom Python sinks, the matching Python middleware runs automatically with identical semantics.

```python
from vertebra import Request, Response, Vertebra, get
from vertebra.framework.middleware import (
    AllowedHostsConfig,
    CORSConfig,
    CompressionConfig,
    NextHandler,
    ProxyHeadersConfig,
)
from vertebra.telemetry.logger import RequestLoggingConfig


async def timing_header(request: Request, call_next: NextHandler) -> Response:
    response = await call_next(request)
    response.append_header("x-served-by", "vertebra")
    return response


@get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


app = Vertebra(
    route_handlers=[health],
    middleware=[timing_header],
    cors_config=CORSConfig(allow_origins=("https://app.example.com",)),
    compression_config=CompressionConfig(backend="gzip", minimum_size=512),
    proxy_headers_config=ProxyHeadersConfig(trusted_hosts=("10.0.0.0/8",)),
    allowed_hosts_config=AllowedHostsConfig(
        allowed_hosts=("api.example.com",),
        exclude_paths=("/health",),
    ),
    request_logging_config=RequestLoggingConfig(
        exclude_paths=("/health",),
        format="json",
    ),
)
```

## Key-Value Stores & Server-Side Sessions

`KeyValueStoreProtocol` and `ExpirableStoreProtocol` (in `vertebra.framework.stores`) define `@runtime_checkable` async store contracts (`get`, `set`, `delete`, `delete_all`, `exists`, `expires_in`, and `delete_expired`). Built-in implementations include `MemoryStore`, `KeyValueStore`, `RedisStore`, `ValkeyStore`, and `NamespacedStore`, while SQL-backed `SQLSpecStore` (`vertebra.extensions.sqlspec`, zero `litestar` import) and `SQLAlchemyStore` (`vertebra.extensions.sqlalchemy`, zero `advanced_alchemy` or `litestar` import) live in their respective extensions. See [Framework Extensions](extensions.md) for SQL-backed store setup.

Register `SessionPlugin(ServerSideSessionConfig(...))` alongside `StoresPlugin` to manage server-side HTTP sessions backed by any `KeyValueStoreProtocol`:

- Cookies default to `__Host-session` when `secure=True` (`session` otherwise), signed with HKDF-SHA256 derived keys (`use_hkdf=True` by default) and rotatable `fallback_secrets`.
- `renew_on_access=True` slides the TTL on active requests; `exclude_paths` skips session I/O on health or static endpoints.
- Inject `TypeDependency[Session]` in route handlers; call `session.rotate_id()` after login to prevent session fixation, and `session.clear()` on logout.

```python
import os

from vertebra.framework.sessions import ServerSideSessionConfig, Session, SessionPlugin
from vertebra.di import TypeDependency
from vertebra import Vertebra, post
from vertebra.framework.stores import MemoryStore, StoresPlugin


@post("/login")
async def login(session: TypeDependency[Session]) -> dict[str, bool]:
    session.rotate_id()
    session["user_id"] = "u-1"
    return {"authenticated": True}


app = Vertebra(
    route_handlers=[login],
    plugins=[
        StoresPlugin({"sessions": MemoryStore()}),
        SessionPlugin(
            ServerSideSessionConfig(
                secret=os.environ.get("SESSION_SECRET", "dev-session-secret"),
                store="sessions",
                max_age=86400,
                exclude_paths=("/health",),
            )
        ),
    ],
)
```

## Security, guards, and rate limiting

Configure `SecurityPlugin` on `Vertebra(plugins=[...])` to wire layered
authentication policies, Bearer JWT or asymmetric JWKS verification with
revocation checks, Cloud Run IAP header verification, first-party sessions,
policy-driven CSRF protection, hardened browser security headers with
per-request CSP nonces, token-bucket or shared-store rate limiting, and
request-scoped `Principal`, `CurrentUser[T]`, `AuthorizationSnapshot`, and
`SecurityContext` injection. See the
[guarded inventory example](../examples/index.md#controllers-routers-and-guards)
for a custom bearer-token provider, and
[Identity, Local Accounts, Passkeys & OAuth](native-webview-identity/index.md) for
first-party auth sessions, local accounts, MFA, API keys, passkeys, OAuth
account linking, and WebSocket connect tokens.

### Layered Auth Policies & DI-in-Guards

Declare route-level, controller-level, or router-level authentication policies
with `auth=`, or inherit from `SecureController` (defaults to `required()`) and
`PublicController` (defaults to `public()`). Set
`SecurityConfig(require_default=True)` to require authentication on every route
that does not declare `public(...)` or `exclude()`.

- **Policy helpers**: `public(issue_csrf_cookie=False)` permits unauthenticated
  access (and optionally issues a signed CSRF cookie on safe entry routes),
  `exclude()` bypasses security checks completely, `required(...)` mandates
  authentication, `optional(policy)` authenticates when credentials are
  present, and `any_of(...)`, `all_of(...)`, `at_least(n, ...)`, and
  `mechanism(name)` compose registered `AuthenticationMechanism` instances.
- **DI-in-Guards**: Guards participate in the same request-scoped `DIContext`
  as the route handler, with `Route` seeded automatically. Inject
  `Principal`, `CurrentUser[T]` (populated via
  `SecurityConfig(identity_resolver=...)`), `AuthorizationSnapshot` (populated
  via `SecurityConfig(authorization_resolver=...)`), or any app/request
  dependency directly into guard and handler signatures. App-only guard
  dependencies stay on the direct dispatch path.

```python
import os

import msgspec

from vertebra.di import TypeDependency
from vertebra import Vertebra, get, post
from vertebra.framework.security import (
    AuthorizationSnapshot,
    CsrfConfig,
    CurrentUser,
    JWTAuthGuard,
    MemorySessionStore,
    Principal,
    PublicController,
    SecureController,
    SecurityConfig,
    SecurityPlugin,
    SessionAuthMechanism,
    all_of,
    any_of,
    at_least,
    exclude,
    optional,
    public,
    required,
    requires_role,
    requires_scope,
)


class Account(msgspec.Struct, frozen=True):
    account_id: str
    email: str


def resolve_account(principal: Principal[Account]) -> Account:
    return Account(
        account_id=principal.subject,
        email=f"{principal.subject}@example.com",
    )


def resolve_authz(principal: Principal[Account]) -> AuthorizationSnapshot:
    return AuthorizationSnapshot(
        roles=frozenset(principal.roles),
        scopes=frozenset(principal.scopes),
    )


class StatusController(PublicController):
    path = "/public"

    @get("/bootstrap", auth=public(issue_csrf_cookie=True))
    async def bootstrap(self) -> dict[str, bool]:
        return {"ok": True}

    @get("/probe", auth=exclude())
    async def probe(self) -> dict[str, str]:
        return {"status": "alive"}


class OrdersController(SecureController):
    path = "/orders"

    @get("/", auth=optional(required()))
    async def list_orders(
        self,
        principal: TypeDependency[Principal[Account] | None],
    ) -> dict[str, str | None]:
        return {"viewer": principal.subject if principal else None}

    @post(
        "/",
        auth=any_of("bearer", "session"),
        guards=[requires_role("staff"), requires_scope("orders:write")],
    )
    async def create_order(
        self,
        user: CurrentUser[Account],
        authz: TypeDependency[AuthorizationSnapshot],
    ) -> dict[str, object]:
        return {"email": user.email, "roles": sorted(authz.roles)}

    @post("/approve", auth=all_of("bearer", "session"))
    async def approve(self, user: CurrentUser[Account]) -> dict[str, str]:
        return {"approved_by": user.account_id}

    @post("/audit", auth=at_least(1, "bearer", "session"))
    async def audit(self, user: CurrentUser[Account]) -> dict[str, str]:
        return {"audited_by": user.account_id}


app = Vertebra(
    route_handlers=[StatusController, OrdersController],
    plugins=[
        SecurityPlugin(
            SecurityConfig(
                require_default=True,
                csrf=CsrfConfig(
                    secret=os.environ.get("APP_CSRF_SECRET", "dev-secret"),
                ),
                mechanisms=(SessionAuthMechanism(MemorySessionStore()),),
                identity_resolver=resolve_account,
                authorization_resolver=resolve_authz,
            ),
            jwt_auth=JWTAuthGuard(
                os.environ.get("APP_JWT_SECRET", "dev-jwt-secret"),
                issuer="https://login.example.com",
                audience="orders-api",
            ),
        ),
    ],
)
```

- **Authentication sources**: Pass `jwt_auth=JWTAuthGuard(...)` for HMAC JWTs,
  `jwks=JWKSConfig(jwks_url=..., issuer=..., audience=...)` for OIDC / JWKS key
  rotation, `SecurityConfig(iap=IapConfig(audience=...))` for Google Cloud
  IAP, `SecurityConfig(mechanisms=(...,))` for custom or session mechanisms,
  or `security_context_provider=...` for application-managed sessions.
  `JWTAuthGuard` and `JWKSVerifier` check `iss` and `aud` against the expected
  issuer and audience, and reject a token that carries an `aud` claim when no
  audience is expected. `SecurityConfig.jwt_issuer` and `jwt_audience` supply
  the expected values where the guard or verifier has none of its own.

### CSRF, Security Headers & CSP Nonces

Configure `CsrfConfig` and `SecurityHeadersConfig` on `SecurityConfig`:

- **Policy-driven CSRF**: Issue tokens with `CsrfMiddleware.generate_token()`
  or automatically on safe public routes marked
  `auth=public(issue_csrf_cookie=True)`. Send the token in both the `vtb_csrf`
  cookie and the `x-csrf-token` header; state-changing methods (`POST`, `PUT`,
  `PATCH`, `DELETE`) outside `exclude_paths` reject missing, mismatched, or
  unsigned pairs with HTTP 403 (`PermissionDeniedError`). Set
  `SecurityConfig(csrf_exempt_header_credentials=True)` to exempt verified
  header-only credentials (such as Bearer JWTs or API keys) from CSRF when
  security cookies and sessions are absent.
- **Cookieless CSRF exemption**: Set route opts
  `{"csrf_required": True, "csrf_exempt_cookieless": True}` to require CSRF
  only when the request carries a security cookie (access, refresh, CSRF,
  session, or binding). Requests without such cookies, such as a native client
  posting a JSON body, skip the check, and requests with two `Cookie` header
  lines are always checked. The built-in `SecurityPlugin(token_routes=...)`
  refresh and logout endpoints use this option.
- **Hardened security headers & CSP nonces**: Use
  `SecurityHeadersConfig.hardened(csp=ContentSecurityPolicy(...))` to apply
  `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`,
  `Referrer-Policy: no-referrer`, and
  `Strict-Transport-Security: max-age=63072000; includeSubDomains`. When
  `nonce_directives` is configured, inject `CSPNonce` (`csp_nonce: CSPNonce`)
  into route handlers; the per-response nonce is written via zero-copy
  `Response.set_header` and propagates to Inertia and SSR responses.

```python
import os

from vertebra import Vertebra, get
from vertebra.framework.security import (
    ContentSecurityPolicy,
    CSPNonce,
    CsrfConfig,
    SecurityConfig,
    SecurityHeadersConfig,
    SecurityPlugin,
    public,
)

csp = ContentSecurityPolicy(
    directives={
        "default-src": ("'self'",),
        "script-src": ("'self'",),
    },
    nonce_directives=("script-src",),
)


@get("/page", auth=public(issue_csrf_cookie=True))
async def page(csp_nonce: CSPNonce) -> dict[str, str]:
    return {"nonce": csp_nonce}


app = Vertebra(
    route_handlers=[page],
    plugins=[
        SecurityPlugin(
            SecurityConfig(
                csrf=CsrfConfig(
                    secret=os.environ.get("APP_CSRF_SECRET", "dev-secret"),
                    exclude_paths=("/webhooks/*",),
                ),
                csrf_exempt_header_credentials=True,
                headers=SecurityHeadersConfig.hardened(csp=csp),
            ),
        ),
    ],
)
```

### Rate Limiting, Revocation & Step-Up

- **Process-local & shared rate limiting**: By default `RateLimitConfig` uses a
  process-local token bucket keyed from `trusted_proxy_hops` on
  `x-forwarded-for` (or `key_extractor` using `trusted_client_key`,
  `forwarded_client_key`, or `composite_rate_limit_key`), returning HTTP 429
  (`TooManyRequestsException`) with `Retry-After`. Supply `store=` with a
  shared async `RateLimitStore` (`MemoryRateLimitStore`, `RedisRateLimitStore`,
  `ValkeyRateLimitStore`, `SQLSpecRateLimitStore`, or `KVRateLimitStore`) to
  enforce limits across workers with `fail_closed=True` (HTTP 503 on store
  outages). Sensitive identity flows use `OperationRateLimitGuard` and the 19
  canonical `RATE_LIMITED_OPERATIONS` constants (`LOGIN`, `LOGIN_MFA`,
  `REGISTRATION`, `PASSWORD_RESET`, `PASSKEY_ASSERT`, and related defaults in
  `DEFAULT_RATE_LIMIT_POLICIES`).
- **Access-token revocation**: Wire `AccessTokenRevocationStore`
  (`MemoryAccessTokenRevocationStore`, `KVAccessTokenRevocationStore`, or
  `SQLSpecAccessTokenRevocationStore`) on `SecurityConfig(revocation_store=...)`
  or directly on `JWTAuthGuard(..., revocation=...)` / `JWKSVerifier`. Revoked
  `jti` claims fail closed with HTTP 401, and backend outages fail closed with
  HTTP 503 (`RevocationUnavailableError`).
- **Tenant roles, resource permissions & step-up**: Combine `requires_role`,
  `requires_scope`, `requires_tenant`, `requires_capability`,
  `requires_tenant_role`, `requires_resource_permission`, `requires_assurance`,
  and combinators (`requires_any_of`, `requires_all_of`, `requires_at_least`,
  `requires_one_of`). Issue and verify purpose-bound step-up credentials with
  `StepUpService` (`MemoryStepUpStore` or custom `StepUpStore`).

```python
import os
from datetime import timedelta

from vertebra.di import TypeDependency
from vertebra import Vertebra, post
from vertebra.framework.security import (
    AssuranceTrait,
    JWTAuthGuard,
    MemoryAccessTokenRevocationStore,
    MemoryRateLimitStore,
    MemoryStepUpStore,
    Principal,
    RateLimitConfig,
    SecurityConfig,
    SecurityPlugin,
    StepUpService,
    requires_assurance,
    requires_resource_permission,
    requires_tenant_role,
)

revocation = MemoryAccessTokenRevocationStore()
step_up = StepUpService(
    MemoryStepUpStore(),
    ttl=timedelta(minutes=5),
)


@post(
    "/tenants/{tenant_id}/billing",
    guards=[
        requires_tenant_role("admin", tenant_parameter="tenant_id"),
        requires_resource_permission("billing", "write"),
        requires_assurance(
            traits=(AssuranceTrait.PHISHING_RESISTANT,),
            max_age=timedelta(minutes=5),
            purpose="billing-update",
        ),
    ],
)
async def update_billing(
    tenant_id: str,
    principal: TypeDependency[Principal],
) -> dict[str, str]:
    return {"tenant": tenant_id, "actor": principal.subject}


app = Vertebra(
    route_handlers=[update_billing],
    plugins=[
        SecurityPlugin(
            SecurityConfig(
                rate_limit=RateLimitConfig(
                    requests_per_window=60,
                    window_seconds=60,
                    store=MemoryRateLimitStore(),
                    fail_closed=True,
                ),
                revocation_store=revocation,
            ),
            jwt_auth=JWTAuthGuard(
                os.environ.get("APP_JWT_SECRET", "dev-jwt-secret"),
                revocation=revocation,
                require_jti=True,
            ),
        ),
    ],
)
```

### Route Security Posture CLI

Audit the compiled authentication policy, mechanism requirements, CSRF status,
and guards of every registered route before deployment:

```bash
vtb routes --security --app app:app
vtb routes --security --app app:app --json
```

The CSRF column reads `issue-cookie`, `required`, `required (header-exempt)`
for routes exempting verified header credentials, `required (cookieless-exempt)`
for routes using `csrf_exempt_cookieless`, or `-` when CSRF does not apply.

## OpenAPI, Scalar UI & AsyncAPI

Attach `OpenAPIPlugin` and `AsyncAPIPlugin` on `Vertebra(plugins=[...])` to serve
`/openapi.json`, interactive `/docs` (Scalar, Swagger, Redoc, Elements, or
RapiDoc), and `/asyncapi.json` schemas:

```python
from vertebra import Vertebra, get
from vertebra.framework.asyncapi import AsyncAPIConfig, AsyncAPIPlugin
from vertebra.framework.openapi import (
    OpenAPIConfig,
    OpenAPIPlugin,
    ScalarDocsConfig,
)


@get("/orders")
async def list_orders() -> list[dict[str, int]]:
    return [{"id": 101}]


app = Vertebra(
    route_handlers=[list_orders],
    plugins=[
        OpenAPIPlugin(
            OpenAPIConfig(
                title="Orders API",
                version="1.0.0",
                scalar=ScalarDocsConfig(path="/docs"),
            )
        ),
        AsyncAPIPlugin(
            AsyncAPIConfig(title="Orders Events", version="1.0.0")
        ),
    ],
)
```

## Application Configuration & Plugins

`Vertebra(...)` builds a mutable `AppConfig`, appends default plugins such as
`MsgspecDIPlugin` (and `OpenAPIPlugin` when `openapi_config` is supplied), runs
`on_app_init` callbacks, and then invokes every `InitPlugin.on_app_init` hook
before freezing the application into an immutable `PluginRegistry`.

If an `InitPlugin` appends child plugins to `app_config.plugins`, Vertebra
initializes those newly added plugins in the same initialization pass without
re-running already initialized instances.

| Protocol | Hook(s) | Purpose |
| --- | --- | --- |
| `InitPlugin` | `on_app_init(app_config)` | Mutate routes, dependencies, hooks, stores, or append child plugins before freeze. |
| `CLIPlugin` | `on_cli_init(cli)`, `server_lifespan(app)` | Register `vtb` subcommands or wrap server lifespan; third-party packages can expose `CLIPlugin` objects via the `vertebra.cli` entry-point group. |
| `ReceiveRoutePlugin` | `receive_route(route)` | Observe each route registered on the application. |
| `SerializationPlugin` | `supports_type`, `create_dto_for_type` | Supply custom serialization DTOs or codecs for typed fields. |
| `DIPlugin` | `has_typed_init`, `get_typed_init` | Synthesize typed initializer signatures for dependency injection. |
| `OpenAPISchemaPlugin` | `is_plugin_supported_field`, `to_openapi_schema` | Emit custom OpenAPI JSON Schema fragments for field types. |

Inspect registered plugins on `app.plugins` (`PluginRegistry`). The registry
deduplicates plugins by identity, exposes protocol buckets (`init`, `cli`,
`receive_route`, `serialization`, `di`, `openapi`), and supports membership and
lookup by class or name (`plugin_cls in app.plugins`, `app.plugins.get(cls)`).

```python
from vertebra import AppConfig, Vertebra, get
from vertebra.framework.plugins import InitPlugin


class MetricsPlugin(InitPlugin):
    def on_app_init(self, app_config: AppConfig) -> AppConfig:
        app_config.state["metrics_enabled"] = True
        return app_config


@get("/ready")
async def ready() -> dict[str, bool]:
    return {"ready": True}


app = Vertebra(route_handlers=[ready], plugins=[MetricsPlugin()])
plugin = app.plugins.get(MetricsPlugin)
```

### Built-In Plugins

Pass built-in plugins directly to `Vertebra(plugins=[...])`:

| Plugin | Import Path | Responsibility |
| --- | --- | --- |
| `OpenAPIPlugin` | `vertebra.framework.openapi` | Mounts OpenAPI 3.1 schema and Scalar, Swagger, Redoc, Elements, or RapiDoc portals. |
| `AsyncAPIPlugin` | `vertebra.framework.asyncapi` | Registers AsyncAPI 3.1 schema builder and documentation endpoints. |
| `ProblemDetailsPlugin` | `vertebra.framework.problem_details` | Emits RFC 9457 `application/problem+json` error responses. |
| `AutowirePlugin` | `vertebra.framework.autowire` | Discovers controllers, routers, and services across domain packages. |
| `SecurityPlugin` | `vertebra.framework.security` | Wires layered auth policies, JWT/JWKS/IAP/session mechanisms, DI-in-Guards, CSRF, headers/CSP nonces, revocation, rate limits, and `vtb routes --security`. |
| `SessionPlugin` | `vertebra.framework.sessions` | Manages HKDF-signed server-side sessions backed by `KeyValueStoreProtocol` with `Session` DI and key rotation. |
| `LocalAuthPlugin` | `vertebra.framework.auth` | Registers `LocalAuthService` for local password accounts, purpose tokens, and lifecycle flows in DI. |
| `PasskeyPlugin` | `vertebra.framework.auth` | Registers `PasskeyService` WebAuthn ceremonies and DI providers. |
| `OAuthPlugin` | `vertebra.framework.auth` | Registers `OAuthClient` PKCE / OIDC flows, DI providers, and HTTP client cleanup. |
| `AppAssociationsPlugin` | `vertebra.framework.auth` | Publishes Apple and Android `/.well-known/*` association documents with ETags. |
| `DatabasePlugin` | `vertebra.framework.database` | Manages `DatabaseRegistry` aliases, driver DI providers, and shutdown hooks. |
| `AlchemyPlugin` | `vertebra.extensions.alchemy` | Wires Advanced Alchemy sessions, service/filter DI, RFC 9457 errors, OpenAPI generics, and `vtb db`. |
| `StoragePlugin` | `vertebra.framework.storage` | Registers named sync and async object stores and DI providers. |
| `StoresPlugin` | `vertebra.framework.stores` | Wires `MemoryStore`, `ValkeyStore`, and `RedisStore` caches into `app.stores` and DI. |
| `QueuePlugin` | `vertebra.framework.queues` | Configures `QueueService`, `@task` registration, DI binding, and worker CLI discovery. |
| `EmailPlugin` | `vertebra.framework.email` | Registers `EmailService` (composing `QueueService` when present) and shutdown cleanup. |
| `ChannelsPlugin` | `vertebra.framework.realtime.channels` | Wires pub/sub `ChannelsBackend` and `ChannelBus` dependencies and shutdown cleanup. |
| `LiveStatePlugin` | `vertebra.framework.realtime.auth` | Mounts `LiveStateTicketMount` WebSocket rooms and registers DI providers. |
| `InertiaPlugin` | `vertebra.framework.frontend.inertia` | Negotiates Inertia v3 HTML / SSR vs `X-Inertia` JSON responses on native routes. |
| `SSRPlugin` | `vertebra.framework.frontend.ssr` | Manages embedded QuickJS or sidecar SSR pools, DI providers, and pool shutdown. |
| `HTMXPlugin` | `vertebra.framework.frontend.htmx` | Provides request-scoped `HTMXRequest` injection alongside native `HTMXResponse` routes. |
| `VitePlugin` | `vertebra.framework.frontend.vite` | Registers `ViteBridge` manifest resolution and HMR tag helpers in DI. |
| `ZPagesPlugin` | `vertebra.server.platform` | Configures `ZPagesRegistry` (`/taskz`, `/statusz`, `/varz`, `/rpcz`, `/brokerz`) and `LameDuckController`. |
| `TelemetryPlugin` | `vertebra.framework.telemetry` | Configures structured logging, request `TraceContext` spans, `SpanExporter`, and `GenAiRecorder`. |
| `GrpcPlugin` | `vertebra.extensions.grpc` | Registers `@grpc_method` handlers, native protobuf routes, and optional ASGI mounts. |
| `AgentPlugin` | `vertebra.agent.plugin` | Mounts MCP, A2A, and SSE agent chat routes, tools, and discovery manifests. |
| `CodegenPlugin` | `vertebra.build.codegen` | Integrates TypeScript, Zod, Valibot, OpenAPI, and Protobuf codegen with app routes. |
| `BrokerPlugin` | `vertebra.extensions.broker` | Configures the shared-memory database connection broker and `/brokerz` diagnostics. |
