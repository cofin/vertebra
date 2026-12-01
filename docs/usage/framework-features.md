# Dependency Injection, Security & OpenAPI

Vertebra includes scoped dependency injection, declarative route guards, CSRF protection, rate limiting, and OpenAPI and AsyncAPI schema builders. See [Queues, LiveState, Email & Telemetry](queues-and-realtime.md) for background tasks, real-time state, stores, and observability.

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

## Security, guards, and rate limiting

Use role and scope guards with a verified principal. The inventory application
shows a request-scoped provider and the behavior of authenticated and
unauthenticated requests. [Guarded inventory app](../examples/index.md#controllers-routers-guards)

Apply CSRF checks to state-changing requests that use browser cookies.
The example below checks a request using the parsed cookies supplied by its
authentication layer. A rate limiter uses the authenticated account ID as the
bucket key.

```python
from collections.abc import Mapping
from os import environ

from vertebra.framework.security import CsrfConfig, CsrfMiddleware, RateLimitGuard

csrf = CsrfMiddleware(CsrfConfig(secret=environ["APP_CSRF_SECRET"]))
rate_limit = RateLimitGuard(capacity=20, refill_rate_per_sec=2)


def check_write_request(
    method: str,
    headers: Mapping[str, str],
    cookies: Mapping[str, str],
    account_id: str,
) -> int:
    if not csrf.verify_request(method, headers, cookies):
        return 403
    if not rate_limit.allow(account_id):
        return 429
    return 200
```

Call this check from a write handler or its middleware before applying the
change. Issue a token with `csrf.generate_token()` when opening the browser
session, then send it in the configured cookie and request header.

## OpenAPI, Scalar UI & AsyncAPI

Call `app.enable_docs()` to serve `/openapi.json` and an interactive Scalar UI, or build OpenAPI 3.1 and AsyncAPI 3.0 schemas directly:

```python
from vertebra import Vertebra, get
from vertebra.framework.asyncapi import AsyncAPIConfig, AsyncAPISpecBuilder
from vertebra.framework.openapi import OpenAPIConfig, ScalarDocsConfig


@get("/orders")
async def list_orders() -> list[dict[str, int]]:
    return [{"id": 101}]


app = Vertebra(route_handlers=[list_orders])
openapi_config = OpenAPIConfig(
    title="Orders API",
    version="1.0.0",
    scalar=ScalarDocsConfig(path="/docs"),
)
app.enable_docs(openapi_config)

asyncapi_builder = AsyncAPISpecBuilder(
    AsyncAPIConfig(title="Orders Events", version="1.0.0")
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
| `OpenAPIPlugin` | `vertebra.framework.openapi` | Mounts OpenAPI 3.1 schema and Scalar UI routes via `AppConfig`. |
| `AsyncAPIPlugin` | `vertebra.framework.asyncapi` | Registers AsyncAPI 3.0 schema builder and documentation endpoints. |
| `AutowirePlugin` | `vertebra.framework.autowire` | Discovers controllers and routers across domain packages during `on_app_init`. |
| `ChannelsPlugin` | `vertebra.framework.channels` | Wires pub/sub channel backends, dependencies, and shutdown cleanup. |
| `SecurityPlugin` | `vertebra.framework.security` | Attaches authentication, guards, CSRF, and rate-limiting policies. |
| `QueuePlugin` | `vertebra.framework.queues` | Configures `QueueService`, task registration, and worker CLI integration. |
| `EmailPlugin` | `vertebra.framework.email` | Registers `EmailService` dependency and lifecycle hooks. |
| `DatabasePlugin` | `vertebra.framework.database` | Manages `DatabaseRegistry` connections and clean shutdown hooks. |
| `AgentPlugin` | `vertebra.agent.plugin` | Mounts MCP, A2A, and SSE agent chat routes and publishes discovery manifests. |
| `CodegenPlugin` | `vertebra.build.codegen` | Integrates TypeScript, Zod, Valibot, and schema codegen with app routes. |
| `BrokerPlugin` | `vertebra.extensions.broker` | Configures the shared-memory database connection broker across workers. |
