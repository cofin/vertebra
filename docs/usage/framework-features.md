# Dependency Injection, Security & OpenAPI

Vertebra includes scoped dependency injection, native HTTP middleware with Rust ingress offload, structured request logging, declarative route guards, CSRF protection, rate limiting, key-value stores, server-side sessions, and OpenAPI and AsyncAPI schema builders. See [Queues, LiveState, Email & Telemetry](queues-and-realtime.md) for background tasks, real-time state, email, and observability.

## Dependency Injection

Register dependencies on an app, router, controller, route, or procedure using `Provider` or the `@provide` decorator. Providers can be plain functions, classes, or sync and async generators. Declare injected handler parameters explicitly with `NamedDependency[T]` (matched by parameter name) or `TypeDependency[T]` (matched by type annotation):

```python
from vertebra import (
    NamedDependency,
    Provider,
    TypeDependency,
    Vertebra,
    get,
    provide,
)


class ServiceSettings:
    def __init__(self, region: str) -> None:
        self.region = region


class RegionFormatter:
    def format_region(self, region: str) -> str:
        return region.upper()


def provide_settings() -> ServiceSettings:
    return ServiceSettings(region="us-east")


@provide(scope="app")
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
        "settings": Provider(provide_settings, scope="app"),
        RegionFormatter: provide_formatter,
    },
)
```

Dependencies support `app`, `request`, and `handler` scopes. `DIRegistry` freezes
and validates the dependency graph at startup, rejecting missing providers,
cycles, and captive dependencies (such as an `app`-scoped provider depending on
a `request`-scoped provider). Request-scoped generators can yield a resource and
release it when the request ends. A provider declared on an inner layer overrides
a provider with the same key declared on an outer layer.

## HTTP Middleware, Ingress Offload & Request Logging

Attach custom middleware via `Vertebra(middleware=[...])` or per-layer `middleware=` on `Router`, `Controller`, and `Route`. Each middleware implements `MiddlewareProtocol` (`(request, call_next) -> Response | Awaitable[Response]`), runs in outermost-to-innermost order, and can add repeated headers (such as multiple `Set-Cookie` headers) with `Response.append_header(name, value)`.

Configure built-in HTTP policies directly on `Vertebra(...)`:

- **`CORSConfig`**: Cross-origin preflight and response header negotiation (`allow_origins`, `allow_origin_regex`, `allow_methods`, `allow_headers`, `allow_credentials`, `expose_headers`, `max_age`).
- **`CompressionConfig`**: Automatic gzip, Brotli, or zstd response compression (`backend`, `minimum_size`, `exclude_content_types`, `exclude_paths`).
- **`ProxyHeadersConfig`**: Trusted reverse-proxy `X-Forwarded-For` / `X-Forwarded-Proto` / `X-Forwarded-Host` rewriting (`trusted_hosts`, `trusted_proxy_hops`, `strip_untrusted`) populating `Request.client`, `Request.scheme`, and `Request.host` (including HTTP/3 peer socket IPs).
- **`AllowedHostsConfig`**: Host header validation with optional `www.` redirect (`allowed_hosts`, `exclude_paths`, `www_redirect`, `redirect_domains`).
- **`RequestLoggingConfig`**: Structured JSON or text access logging with selectable `request_fields` and `response_fields`, case-insensitive redaction (`obfuscate_headers`, `obfuscate_cookies`, `obfuscate_body_fields`), precompiled `exclude_paths`, `x-request-id`, and W3C `trace_id` / `span_id` propagation.

When serving under `vtb run`, `vertebra-http` executes CORS, compression, proxy-header parsing, host validation, and access logging off-GIL in Rust. Under `TestClient` or custom Python sinks, the matching Python middleware runs automatically with identical semantics.

```python
from vertebra import (
    AllowedHostsConfig,
    CORSConfig,
    CompressionConfig,
    NextHandler,
    ProxyHeadersConfig,
    RequestLoggingConfig,
    Vertebra,
    get,
)
from vertebra._vertebra import Request, Response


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

`KeyValueStoreProtocol` and `ExpirableStoreProtocol` (in `vertebra.framework.stores`) define `@runtime_checkable` async store contracts (`get`, `set`, `delete`, `delete_all`, `exists`, `expires_in`, and `delete_expired`). Built-in implementations include `MemoryStore`, `KeyValueStore`, `RedisStore`, `ValkeyStore`, `NamespacedStore`, standalone `SQLSpecStore` (zero `litestar` import), and standalone `SQLAlchemyStore` (zero `advanced_alchemy` or `litestar` import). See [Framework Extensions](extensions.md) for SQL-backed store setup.

Register `SessionPlugin(ServerSideSessionConfig(...))` alongside `StoresPlugin` to manage server-side HTTP sessions backed by any `KeyValueStoreProtocol`:

- Cookies default to `__Host-session` when `secure=True` (`session` otherwise), signed with HMAC-SHA256 using `secret`.
- `renew_on_access=True` slides the TTL on active requests; `exclude_paths` skips session I/O on health or static endpoints.
- Inject `TypeDependency[Session]` in route handlers; call `session.rotate_id()` after login to prevent session fixation, and `session.clear()` on logout.

```python
import os

from vertebra import (
    ServerSideSessionConfig,
    Session,
    SessionPlugin,
    TypeDependency,
    Vertebra,
    post,
)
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

Configure `SecurityPlugin` on `Vertebra(plugins=[...])` to wire Bearer JWT
verification (`JWTAuthGuard` or asymmetric `JWKSConfig`), Cloud Run IAP header
verification (`iap=IapConfig(...)`), double-submit CSRF
protection (`CsrfConfig`), token-bucket rate limiting (`RateLimitConfig`), and
request-scoped `Principal` and `SecurityContext` injection. See the
[guarded inventory example](../examples/index.md#controllers-routers-guards)
for a custom bearer-token provider, and
[Passkeys, OAuth & App Associations](native-webview-identity.md) for WebAuthn
and OAuth 2.1 ceremonies.

```python
import os

from vertebra import TypeDependency, Vertebra, get, post
from vertebra.framework.security import (
    CsrfConfig,
    CsrfMiddleware,
    JWTAuthGuard,
    Principal,
    RateLimitConfig,
    SecurityConfig,
    SecurityPlugin,
    requires_role,
    requires_scope,
)


@get("/csrf-token")
def issue_csrf_token(csrf: TypeDependency[CsrfMiddleware]) -> dict[str, str]:
    return {"csrf_token": csrf.generate_token()}


@post("/orders", guards=[requires_role("staff"), requires_scope("orders:write")])
async def create_order(
    principal: TypeDependency[Principal],
) -> dict[str, str]:
    return {"created_by": principal.subject}


app = Vertebra(
    route_handlers=[issue_csrf_token, create_order],
    plugins=[
        SecurityPlugin(
            SecurityConfig(
                csrf=CsrfConfig(
                    secret=os.environ.get("APP_CSRF_SECRET", "dev-csrf-secret"),
                    exclude_paths=("/webhooks/*",),
                ),
                rate_limit=RateLimitConfig(
                    requests_per_window=60,
                    window_seconds=60,
                    exclude_paths=("/healthz",),
                ),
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
  IAP, or `security_context_provider=...` for application-managed sessions.
  `JWTAuthGuard` and `JWKSVerifier` check `iss` and `aud` against the expected
  issuer and audience, and reject a token that carries an `aud` claim when no
  audience is expected. `SecurityConfig.jwt_issuer` and `jwt_audience` supply
  the expected values where the guard or verifier has none of its own.
  Without an authentication source, `SecurityContext` keeps its
  defaults: `headers` is empty and `client_ip` is `127.0.0.1`.
- **Guards**: Attach `requires_role`, `requires_scope`, `requires_tenant`, or
  `requires_capability` on routers, controllers, routes, or `SecurityPlugin(..., guards=[...])`.
  Optional `TypeDependency[Principal | None]` resolves to `None` on public routes.
- **CSRF**: Issue tokens with `CsrfMiddleware.generate_token()` and send the
  same token in the `vtb_csrf` cookie and the `x-csrf-token` header. Tokens are
  signed with `CsrfConfig.secret`. State-changing methods (`POST`, `PUT`,
  `PATCH`, `DELETE`) outside `exclude_paths` reject a missing, mismatched, or
  unsigned cookie/header pair with HTTP 403 (`PermissionDeniedError`).
- **Rate limits**: Each client draws from its own token bucket, keyed on the
  `x-forwarded-for` entry that the nearest trusted proxy recorded. Set
  `RateLimitConfig.trusted_proxy_hops` (default 1, counted from the right) to
  the number of trusted proxies in front of the application. Requests without
  a usable header share one bucket, and `max_keys` bounds the number of tracked
  clients. An exhausted bucket returns HTTP 429 (`TooManyRequestsException`)
  with a `Retry-After` header giving the seconds until the next token.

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
from vertebra import AppConfig, InitPlugin, Vertebra, get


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
| `AsyncAPIPlugin` | `vertebra.framework.asyncapi` | Registers AsyncAPI 3.0 schema builder and documentation endpoints. |
| `ProblemDetailsPlugin` | `vertebra.framework.problem_details` | Emits RFC 9457 `application/problem+json` error responses. |
| `AutowirePlugin` | `vertebra.framework.autowire` | Discovers controllers, routers, and services across domain packages. |
| `SecurityPlugin` | `vertebra.framework.security` | Wires JWT, JWKS, Cloud Run IAP, guards, CSRF, and rate-limiting policies. |
| `SessionPlugin` | `vertebra.framework.sessions` | Manages HMAC-signed server-side sessions backed by `KeyValueStoreProtocol` with `Session` DI. |
| `PasskeyPlugin` | `vertebra.framework.auth` | Registers `PasskeyService` WebAuthn ceremonies and DI providers. |
| `OAuthPlugin` | `vertebra.framework.auth` | Registers `OAuthClient` PKCE / OIDC flows, DI providers, and HTTP client cleanup. |
| `AppAssociationsPlugin` | `vertebra.framework.auth` | Publishes Apple and Android `/.well-known/*` association documents with ETags. |
| `DatabasePlugin` | `vertebra.framework.database` | Manages `DatabaseRegistry` aliases, driver DI providers, and shutdown hooks. |
| `AlchemyPlugin` | `vertebra.extensions.alchemy` | Wires Advanced Alchemy sessions, service/filter DI, RFC 9457 errors, OpenAPI generics, and `vtb db`. |
| `StoragePlugin` | `vertebra.framework.storage` | Registers named sync and async object stores and DI providers. |
| `StoresPlugin` | `vertebra.framework.stores` | Wires `MemoryStore`, `ValkeyStore`, and `RedisStore` caches into `app.stores` and DI. |
| `QueuePlugin` | `vertebra.framework.queues` | Configures `QueueService`, `@task` registration, DI binding, and worker CLI discovery. |
| `EmailPlugin` | `vertebra.framework.email` | Registers `EmailService` (composing `QueueService` when present) and shutdown cleanup. |
| `ChannelsPlugin` | `vertebra.framework.channels` | Wires pub/sub `ChannelsBackend` and `ChannelBus` dependencies and shutdown cleanup. |
| `LiveStatePlugin` | `vertebra.framework.realtime_auth` | Mounts `LiveStateTicketMount` WebSocket rooms and registers DI providers. |
| `InertiaPlugin` | `vertebra.framework.inertia` | Negotiates Inertia v3 HTML / SSR vs `X-Inertia` JSON responses on native routes. |
| `SSRPlugin` | `vertebra.framework.ssr` | Manages embedded QuickJS or sidecar SSR pools, DI providers, and pool shutdown. |
| `HTMXPlugin` | `vertebra.framework.htmx` | Provides request-scoped `HTMXRequest` injection alongside native `HTMXResponse` routes. |
| `VitePlugin` | `vertebra.framework.vite` | Registers `ViteBridge` manifest resolution and HMR tag helpers in DI. |
| `ZPagesPlugin` | `vertebra.server.platform` | Configures `ZPagesRegistry` (`/taskz`, `/statusz`, `/varz`, `/rpcz`, `/brokerz`) and `LameDuckController`. |
| `TelemetryPlugin` | `vertebra.telemetry` | Configures structured logging, request `TraceContext` spans, `SpanExporter`, and `GenAiRecorder`. |
| `GrpcPlugin` | `vertebra.extensions.grpc` | Registers `@grpc_method` handlers, native protobuf routes, and optional ASGI mounts. |
| `AgentPlugin` | `vertebra.agent.plugin` | Mounts MCP, A2A, and SSE agent chat routes, tools, and discovery manifests. |
| `CodegenPlugin` | `vertebra.build.codegen` | Integrates TypeScript, Zod, Valibot, OpenAPI, and Protobuf codegen with app routes. |
| `BrokerPlugin` | `vertebra.extensions.broker` | Configures the shared-memory database connection broker and `/brokerz` diagnostics. |
