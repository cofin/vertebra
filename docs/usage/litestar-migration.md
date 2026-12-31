# Migrating from Litestar

Move an existing Litestar application onto Vertebra's native runtime,
dependency injection graph, and ecosystem plugins. Start with the automated
codemod (`vtb convert`), then review any reported behavioral differences
and plugin mappings below.

## Quick Automated Migration with vtb convert

`vtb convert` (`--from litestar` default) parses Python modules with the standard-library AST and
rewrites only matched spans, preserving formatting and comments outside edited
constructs. Preview changes first, then write in place or to a staging directory:

```bash
vtb convert src/app --dry-run --diff
vtb convert src/app --output migrated/app --diff
vtb convert src/app --in-place
vtb convert src/app --dry-run --json --strict
```

| Flag | Behavior |
| --- | --- |
| `--dry-run` | Preview conversions without modifying files (default mode). |
| `--diff` | Print unified diffs for each changed file. |
| `--in-place` / `-i` | Rewrite converted files in place. |
| `--output` / `-o` | Write converted output into a separate directory tree. |
| `--exclude` | Repeatable glob or path pattern to skip while scanning. |
| `--json` | Emit the structured `ConversionReport` payload as JSON. |
| `--strict` | Exit non-zero if any `unconvertible` diagnostic is emitted. |

Diagnostics fall into three severity tiers:

- **Info (`VTB101`–`VTB104`)**: Safe conversions with subtle runtime differences,
  such as `@post` (`201` -> `200`), `@delete` (`204` -> `200`), registering
  `SessionPlugin(config)` for `ServerSideSessionConfig`, and converting
  `after_response` to Vertebra middleware (which runs before socket flush rather
  than post-send).
- **Warning (`VTB201`–`VTB205`, `VTB207`–`VTB212`, `VTB301`, `VTB302`, `VTB304`, `VTB309`)**:
  Dynamic or partially convertible constructs requiring manual inspection or wiring,
  including non-literal `Provide(use_cache=...)`, ambiguous `Parameter(...)`,
  `lifespan=`, `static_files_config=`, `logging_config=`, `State` attribute access,
  unannotated reserved parameter names, `status_codes`, response subclasses,
  channel backends, unmapped or wildcard imports, custom or dynamic
  `dto=`/`return_dto=`, template engines, custom `request_class=`/`response_class=`,
  and `Template(background=...)` (`VTB309`).
- **Unconvertible (`VTB000`, `VTB001`, `VTB305`–`VTB309`)**: Constructs with no
  automatic rewrite or parse failures, including source syntax errors (`VTB000`),
  converted output failing syntax verification (`VTB001`), ASGI middleware classes,
  WebSocket decorators or handlers, Litestar security or JWT classes, `UploadFile`,
  and `litestar.background_tasks` imports (`VTB309`).

## Core Application and Routing Equivalence

| Litestar | Vertebra | Notes |
| --- | --- | --- |
| `Litestar(...)` | `Vertebra(...)` | Native HTTP ingress + Python workers |
| `Router(path=...)` | `Router(path=...)` | Layered `dependencies`, `guards`, `middleware`, `opt` |
| `Controller` | `Controller` | Class-based route grouping with `path` |
| `@get` / `@post` / `@put` / `@patch` / `@delete` / `@head` / `@options` / `@route` | Same decorators in `vertebra` | Pass `status_code=201` or `204` explicitly when needed |
| `name=` / `route_reverse` / `request.url_for` | `name=` / `app.route_reverse` / `request.url_for` | Duplicates raise `RouteNameCollisionError` |
| `Request` / `Response` | `vertebra._vertebra.Request` / `Response` | Final native classes; no subclassing |
| `request.app` | `request.app` | The app serving the request; a handler in a mounted `Vertebra` app sees the mounted app |
| `State` (`state.db`) | `State` (`state["db"]`) | Mapping subscripting only (`State` is not an attribute bag) |
| `@websocket` handler with `socket: WebSocket` | `@app.websocket` or module-level `websocket` with `socket: WebSocket` | Async handlers only; `vtb convert` flags these for a manual rewrite. Origin checks, guards, and connect tokens are covered in [WebSocket routes](routing-and-handlers.md#websocket-routes) |

Before (Litestar):

```py
from litestar import Controller, Litestar, Request, Response, Router, get
from litestar.datastructures import State


class ItemController(Controller):
    path = "/items"

    @get("/{item_id:int}", name="items.detail")
    async def detail(
        self, item_id: int, request: Request, state: State
    ) -> dict[str, object]:
        return {
            "id": item_id,
            "self": request.url_for("items.detail", item_id=item_id),
            "env": state.env,
        }


api = Router(path="/api", route_handlers=[ItemController])
app = Litestar(route_handlers=[api])
```

After (Vertebra):

```python
from vertebra import Controller, Request, Router, State, Vertebra, get


class ItemController(Controller):
    path = "/items"

    @get("/{item_id:int}", name="items.detail")
    async def detail(
        self, item_id: int, request: Request, state: State
    ) -> dict[str, object]:
        return {
            "id": item_id,
            "self": request.url_for("items.detail", item_id=item_id),
            "env": state["env"],
        }


api = Router(path="/api", route_handlers=[ItemController])
app = Vertebra(route_handlers=[api])
```

## Parameters, Request Bodies, and Dependency Injection

Replace `Provide(fn, use_cache=...)` with `Provider(fn, scope=..., sync_to_thread=...)`
(`"request"`, `"handler"`, or `"app"`). Non-class synchronous functions require an
explicit `sync_to_thread` boolean, matching Litestar 3.0; omit it for classes,
async functions, and generators. Never call `provide(fn, ...)` with a callable as its
first argument: `@provide(scope=...)` is a decorator factory that wraps a
provider function. Import `vertebra.di` directly when using dependency injection in
`vertebra-core` without `vertebra-server`.

| Litestar | Vertebra | Notes |
| --- | --- | --- |
| `Provide(fn)` / `Provide(fn, use_cache=False)` | `Provider(fn, scope="handler", sync_to_thread=False)` | Resolved per invocation (Litestar default) |
| `Provide(fn, use_cache=True)` | `Provider(fn, scope="request", sync_to_thread=False)` | Cached once per request; use `scope="app"` for singletons |
| Decorator provider | `@provide(scope="request", sync_to_thread=False)` | Returns a `Provider` wrapping the decorated callable |
| `Parameter(query="q")` | `QueryParameter` / `FromQuery[T]` | Explicit location-specific parameter extractor |
| `Parameter(header="x-id")` | `HeaderParameter` / `FromHeader[T]` | Reads request headers explicitly |
| `Parameter(cookie="sid")` | `CookieParameter` / `FromCookie[T]` | Reads request cookies explicitly |
| `Parameter(gt=0)` (path) | `PathParameter` / `FromPath[T]` | Validates typed path parameters |
| `Body()` | `RequestBody` / `JSONBody` (`RawBody` for bytes) | Decodes `msgspec.Struct` or JSON payloads |
| Implicit DI param name | `NamedDependency[T]` / `TypeDependency[T]` | Required explicit DI type annotations |

Before (Litestar):

```py
from typing import Annotated
from litestar import Litestar, get, post
from litestar.di import Provide
from litestar.params import Body, Parameter


def get_repo() -> dict[str, str]:
    return {"mode": "live"}


@get("/search", dependencies={"repo": Provide(get_repo, use_cache=True)})
async def search(
    repo: dict[str, str],
    q: Annotated[str, Parameter(query="q")] = "",
    req_id: Annotated[str, Parameter(header="x-request-id")] = "",
) -> dict[str, str]:
    return {"q": q, "req_id": req_id, "mode": repo["mode"]}


@post("/echo")
async def echo(data: Annotated[dict[str, str], Body()]) -> dict[str, str]:
    return data
```

After (Vertebra):

```python
from typing import Annotated
from vertebra.framework.params import HeaderParameter, JSONBody, QueryParameter
from vertebra import NamedDependency, Provider, Vertebra, get, post, provide


@provide(scope="request", sync_to_thread=False)
def get_repo() -> dict[str, str]:
    return {"mode": "live"}


@get(
    "/search",
    dependencies={"repo": Provider(lambda: {"mode": "live"}, scope="request", sync_to_thread=False)},
)
async def search(
    repo: NamedDependency[dict[str, str]],
    q: Annotated[str, QueryParameter("q")] = "",
    req_id: Annotated[str, HeaderParameter("x-request-id")] = "",
) -> dict[str, str]:
    return {"q": q, "req_id": req_id, "mode": repo["mode"]}


@post("/echo", status_code=201)
async def echo(data: JSONBody[dict[str, str]]) -> dict[str, str]:
    return data


app = Vertebra(route_handlers=[search, echo], dependencies={"repo": get_repo})
```

## Middleware, Sessions, Stores, and Telemetry

Vertebra runs built-in transport middleware natively (`vertebra-http`)
with Python `SyncTestClient` fallback, and supports native Python middleware chains
on `Vertebra`, `Router`, `Controller`, and individual routes via `middleware=`
and `MiddlewareProtocol`:

```python
from vertebra.framework.middleware import AllowedHostsConfig, CORSConfig, CompressionConfig, ProxyHeadersConfig
from vertebra.telemetry.logger import RequestLoggingConfig
from vertebra import Vertebra, get
from vertebra.framework.sessions import (
    ServerSideSessionConfig,
    Session,
    SessionPlugin,
)
from vertebra.framework.stores import MemoryStore, StoresPlugin
from vertebra.extensions.sqlalchemy import SQLAlchemyStore
from vertebra.extensions.sqlspec import SQLSpecStore

session_config = ServerSideSessionConfig(
    secret="replace-with-32-byte-secret-key!",
    secure=True,
)


@get("/session")
async def read_session(session: Session) -> dict[str, object]:
    session["visits"] = int(session.get("visits", 0)) + 1
    return {"visits": session["visits"]}


app = Vertebra(
    route_handlers=[read_session],
    cors_config=CORSConfig(allow_origins=("https://app.example.com",)),
    compression_config=CompressionConfig(backend="zstd", minimum_size=512),
    proxy_headers_config=ProxyHeadersConfig(trusted_hosts=("127.0.0.1",)),
    allowed_hosts_config=AllowedHostsConfig(allowed_hosts=("app.example.com",)),
    request_logging_config=RequestLoggingConfig(exclude_paths=("/health",)),
    plugins=[
        StoresPlugin({"sessions": MemoryStore()}),
        SessionPlugin(session_config),
    ],
)
```

For persistent key-value stores backing sessions, rate limits, or caches, replace
Litestar's `Store` adapters with standalone `SQLSpecStore` (from
`vertebra.extensions.sqlspec`) or `SQLAlchemyStore` (from
`vertebra.extensions.sqlalchemy`); neither imports `litestar` or `advanced_alchemy`.

## Security, Auth, Data, and Ecosystem Plugins

| Litestar Ecosystem | Native Vertebra Equivalent | Import Path |
| --- | --- | --- |
| `litestar-security` | `SecurityPlugin`, `SecureController`, `PublicController`, `CurrentUser[T]`, `Principal[T]`, `AuthorizationSnapshot` | `vertebra.framework.security` |
| `advanced-alchemy` | `AlchemyPlugin`, `AsyncAlchemyConfig`, `SyncAlchemyConfig`, `vtb db` CLI | `vertebra.extensions.alchemy` |
| `litestar-queues` / `litestar-saq` | `QueuePlugin`, `@task`, `BackgroundResponse`, `vtb queues` CLI | `vertebra.framework.queues` |
| `litestar-email` | `EmailPlugin` | `vertebra.framework.email` |
| `litestar-htmx` | `HTMXPlugin`, `HTMXRequest`, `HTMXResponse` | `vertebra.framework.frontend.htmx` |
| `litestar-vite` | `VitePlugin`, `InertiaPlugin`, `FragmentEngine`, `vite_fragment` | `vertebra.framework.frontend.{vite,inertia,fragments}` |
| `litestar-autowire` | `AutowirePlugin` | `vertebra.framework.autowire` |
| `litestar-mcp` / A2A | `AgentPlugin`, `MCPCore`, `A2AService`, `vtb ai` CLI | `vertebra.agent`, `vertebra.agent.mcp` |
| `litestar.channels` | `ChannelsPlugin` | `vertebra.framework.realtime.channels` |
| `litestar.plugins.problem_details` | `ProblemDetailsPlugin`, `ProblemDetailsConfig` | `vertebra.framework.problem_details` |

## Testing and Async JSON/YAML Fixtures

Replace `litestar.testing.TestClient` and `AsyncTestClient` with
`vertebra.testing.SyncTestClient` and `AsyncTestClient`, and replace Litestar or
Advanced Alchemy fixture helpers with `open_fixture_sync`, `open_fixture_async`,
`load_fixture`, and `load_fixture_async` from `vertebra.testing`:

```python
from pathlib import Path
import msgspec
from vertebra import Vertebra, get
from vertebra.testing import (
    AsyncTestClient,
    load_fixture_async,
    open_fixture_async,
)


class SeedUser(msgspec.Struct, frozen=True):
    email: str
    role: str


@get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


async def test_app_and_fixtures(fixtures_dir: Path) -> None:
    raw = await open_fixture_async(fixtures_dir, "users")
    users = await load_fixture_async(fixtures_dir, "users", type=list[SeedUser])
    assert isinstance(raw, list) and len(users) == len(raw)

    app = Vertebra(route_handlers=[health])
    async with AsyncTestClient(app) as client:
        response = await client.get("/health")
        assert response.status_code == 200
```

See [Testing](testing/index.md) for lifespan hooks, cookie jars, SSE streaming, and
synchronous `SyncTestClient` usage.

## Behavioral Differences and Remaining Gaps

Review these differences after running `vtb convert`:

| Area | Litestar | Vertebra | Migration Action |
| --- | --- | --- | --- |
| `@post` default status | `201 Created` | `200 OK` | Pass `status_code=201` on `@post(...)` (`VTB101`). |
| `@delete` default status | `204 No Content` | `200 OK` | Pass `status_code=204` on `@delete(...)` (`VTB102`). |
| `State` access | Attribute (`state.db`) or dict | Dict subscript (`state["db"]`) | Rewrite attribute reads/writes to subscripting (`VTB207`). |
| Reserved parameter injection | Implicit by name (`request`, `state`, `data`) | Explicit annotations required | Annotate `Request`, `State`, `JSONBody`, `NamedDependency`, `QueryParameter` (`VTB208`). |
| DTO layer | `dto=` / `return_dto=` (`DataclassDTO`, `SQLAlchemyDTO`) | No DTO layer | Define explicit `msgspec.Struct` input/output schemas (`VTB301`). |
| Template engines | `TemplateConfig` (Jinja2, Mako, MiniJinja) | No server template engine | Use `InertiaPlugin`, `FragmentEngine`, or `HTMXPlugin` (`VTB302`). |
| Middleware interface | ASGI `(scope, receive, send)` / `AbstractMiddleware` | Native `(request, call_next)` `MiddlewareProtocol` | Convert ASGI middleware to native callables or built-in configs (`VTB305`). |
| Application lifespan | ASGI `lifespan=[ctx_manager]` | `on_startup` / `on_shutdown` hooks | Split context managers into startup and shutdown callbacks (`VTB203`). |
| Custom `Request`/`Response` | `request_class=` / `response_class=` subclasses | Final native `Request` / `Response` | Use DI, helper functions, or response factories instead of subclassing (`VTB304`). |
