# Routing & Handlers

Vertebra routes incoming HTTP requests through its compiled router directly to typed Python functions, controllers, modular routers, or RPC procedures.

## Compose an application

Declare handlers with `get`, `post`, `put`, `patch`, and `delete`. Group related
handlers on a controller or nest routers to apply a common URL prefix. Save
the controller and its dependencies in a domain module such as `inventory.py`.

```python
from vertebra import Controller, NamedDependency, Provider, get


class InventoryService:
    def fetch(self, item_id: int) -> dict[str, int | str]:
        return {"id": item_id, "sku": "VTB-100"}


class ItemController(Controller):
    path = "/items"
    dependencies = {"inventory": Provider(InventoryService, scope="app")}

    @get("/{item_id:int}")
    async def read_item(
        self, item_id: int, inventory: NamedDependency[InventoryService]
    ) -> dict[str, int | str]:
        return inventory.fetch(item_id)
```

Import the controller where you assemble the app. Create routers in the factory
so each app gets fresh routing groups.

```python
from inventory import ItemController

from vertebra import Router, Vertebra, get


@get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


def create_app() -> Vertebra:
    version = Router(path="/v1", route_handlers=[ItemController])
    api = Router(path="/api", route_handlers=[version])
    return Vertebra(route_handlers=[health, api])


app = create_app()
```

With both files in the same directory, run `vtb run app:app` and request
`GET /api/v1/items/42`. The response is `{"id":42,"sku":"VTB-100"}`. A
trailing slash matches the same route, so `GET /api/v1/items/42/` returns the
same response without a redirect. For that request, `request.path` is
`"/api/v1/items/42"` and `request.raw_path` is `b"/api/v1/items/42/"`.
Repeated slashes also collapse in `request.path`.

Use `app.register(target)` to add handlers, controllers, and routers during
assembly. `@app.get` and the other app-bound decorators register immediately.
Each HTTP method and path belongs to one handler per app: registering a second
handler for `GET /items`, from any mix of handlers, controllers, routers, and
app-bound decorators, raises `ImproperConfigurationError` with
`Handler already registered for path '/items' and http method GET`, as in
Litestar. Paths compare after normalization, so `/items/` collides with
`/items`. One handler, controller, or router can still be registered on
several apps.

`app.mount(prefix, other_app)` also takes another `Vertebra` app, which serves
its own routes, middleware, and exception handlers under the prefix; see
[Mounted Vertebra apps](server-and-workers.md#mounted-vertebra-apps).

## Apply guards

Guards run before the handler in this order.

| Layer | Configuration |
| --- | --- |
| Application | `Vertebra(guards=[...])` |
| Routers, outer to inner | `Router(guards=[...])` |
| Controller | `Controller.guards` |
| Handler | `@get(..., guards=[...])` |

A guard returning `False` or raising `PermissionDeniedError` stops dispatch
and returns HTTP 403. `PermissionDeniedError` from `vertebra.framework.security`
subclasses `PermissionDeniedException`, so an exception handler registered for
`PermissionDeniedException` or for status `403` also formats a rejection that a
guard raises.

Vertebra binds guard arguments at startup. Declare `Request` and `Route` by
type, or accept them as the first two unannotated positional arguments.
Use explicit markers for other inputs. For example, a guard can require
a keyword-only header.

```python
from vertebra import FromHeader, Vertebra, get


def accepts_revision(*, x_revision: FromHeader[int]) -> bool:
    return x_revision >= 3


@get("/inventory", guards=[accepts_revision])
def inventory() -> list[str]:
    return ["VTB-100"]


app = Vertebra(route_handlers=[inventory])
```

Send `X-Revision: 3` to reach the handler. A value of `2` returns HTTP 403.
OpenAPI lists the header once, even if the handler or a guard dependency
also declares it.

Guards can use app-scoped and request-scoped providers. The guard and
handler share the same request-scoped instance. Asking for a provider in
another scope raises `DIScopeError` at startup.

Native role and scope guards evaluate the authenticated `Principal` supplied by
the request or by a dependency. The guarded inventory example registers a
request-scoped principal provider that verifies a bearer credential.
[Inventory app](../examples/index.md#controllers-routers-and-guards)

## Exception Handling & RFC 9457 Problem Details

Raise `HTTPException` or one of its subclasses to end a request with a specific
status. Each subclass fixes the status code, for example `NotFoundException`
(404), `PermissionDeniedException` (403), `ValidationException` (400), and
`ServiceUnavailableException` (503). All of them accept `detail`, `headers`, and
`extra`. Without a custom handler the response is JSON such as
`{"status_code":404,"detail":"Item 7 does not exist"}`. `WebSocketException`
carries a close `code` and `reason` instead of an HTTP status.

### Register exception handlers

An exception handler takes `(request, exc)` and returns a response, `bytes`,
`str`, or a JSON-serializable value. A plain value keeps the status code of the
exception. Register handlers by status code or by exception class on the
application, a router, a controller, or a single route.

```python
from typing import Any

from vertebra import HTTPException, NotFoundException, Router, Vertebra, get

ITEMS = {1: "VTB-100"}


@get("/items/{item_id:int}")
async def read_item(item_id: int) -> dict[str, int | str]:
    if item_id not in ITEMS:
        raise NotFoundException(detail=f"Item {item_id} does not exist")
    return {"id": item_id, "sku": ITEMS[item_id]}


def not_found(request: Any, exc: NotFoundException) -> dict[str, str]:
    return {"error": exc.detail}


def http_error(request: Any, exc: HTTPException) -> dict[str, str | int]:
    return {"error": exc.detail, "status": exc.status_code}


api = Router(
    path="/api",
    route_handlers=[read_item],
    exception_handlers={404: not_found},
)
app = Vertebra(
    route_handlers=[api],
    exception_handlers={HTTPException: http_error},
)
```

`GET /api/items/7` returns HTTP 404 with `{"error":"Item 7 does not exist"}`.
Vertebra merges the handler maps from the application down to the route, and an
inner layer replaces an outer entry that has the same key. Lookup on the merged
map checks the status code of an `HTTPException` first, then walks the exception
class hierarchy from the most specific class to `Exception`. A handler that
returns `None` falls back to the default response.

### Return RFC 9457 Problem Details

`ProblemDetailsPlugin` renders `ProblemDetailsException` as
`application/problem+json`. `ProblemDetailsConfig` extends that to every
`HTTPException` and to your own domain exceptions. The plugin never replaces a
handler you registered yourself.

```python
from vertebra.framework.problem_details import ProblemDetailsConfig, ProblemDetailsException, ProblemDetailsPlugin
from vertebra import Vertebra, get


class OutOfStockError(Exception):
    def __init__(self, sku: str) -> None:
        super().__init__(f"{sku} is out of stock")
        self.sku = sku


def out_of_stock(exc: OutOfStockError) -> ProblemDetailsException:
    return ProblemDetailsException(
        detail=str(exc),
        status_code=409,
        type_="https://example.com/problems/out-of-stock",
        title="Out of stock",
        extra={"sku": exc.sku},
    )


@get("/reserve/{sku}")
async def reserve(sku: str) -> dict[str, str]:
    raise OutOfStockError(sku)


app = Vertebra(
    route_handlers=[reserve],
    plugins=[
        ProblemDetailsPlugin(
            ProblemDetailsConfig(
                enable_for_all_http_exceptions=True,
                exception_to_problem_detail_map={OutOfStockError: out_of_stock},
            )
        )
    ],
)
```

`GET /reserve/VTB-100` returns HTTP 409 with this body.

```json
{
  "sku": "VTB-100",
  "type": "https://example.com/problems/out-of-stock",
  "title": "Out of stock",
  "status": 409,
  "detail": "VTB-100 is out of stock"
}
```

### Observe failures and adjust responses

`after_exception` hooks take `(exc, request)` and run after Vertebra builds the
error response. `before_send` hooks take `(response, request)` and run on
success and error responses. A `before_send` hook returns `None` to keep the
response or returns a replacement. `HTMXResponse` and Inertia responses pass
through `before_send`. Streaming responses skip it.
Set `debug=True` during development to return the traceback of an unhandled
exception as JSON, or as plain text when the client sends `Accept: text/plain`.
`HTTPException` responses stay the same in debug mode.

```python
import logging
from typing import Any

from vertebra import Vertebra, get

log = logging.getLogger("orders")


def record_failure(exc: Exception, request: Any) -> None:
    log.warning("%s %s raised %s", request.method, request.path, type(exc).__name__)


def record_status(response: Any, request: Any) -> None:
    log.info("%s %s -> %d", request.method, request.path, response.status)


@get("/orders/{order_id:int}")
async def read_order(order_id: int) -> dict[str, int]:
    return {"id": order_id, "total": 100 // (order_id - 1)}


app = Vertebra(
    route_handlers=[read_order],
    after_exception=[record_failure],
    before_send=[record_status],
    debug=True,
)
```

`GET /orders/1` raises `ZeroDivisionError`. The response is HTTP 500 with the
traceback, `record_failure` runs once, and `record_status` logs the 500.

### Automatic traceback logging

Vertebra logs each failed request at most once on the
`vertebra.server.exceptions` logger. You do not need to log inside exception
handlers.

| Failure | Response | Log output |
| --- | --- | --- |
| `HTTPException` below 500, with or without a handler | The exception status | None |
| Domain exception that a handler maps below 500 | The mapped status | None |
| `WebSocketException` | Close code and reason | None |
| Exception that a handler maps to 500 or above | The mapped status | One summary line, no traceback |
| `HTTPException` at 500 or above with no handler | The exception status | Traceback |
| Any other exception with no handler | HTTP 500 | Traceback |
| Exception raised inside an exception handler | HTTP 500 | Traceback |

To log the traceback for a mapped domain exception, add its class to
`ProblemDetailsConfig(log_traceback_for=frozenset({...}))`, or wrap your own
handler with `log_traceback_opt_in` from `vertebra.framework`. Summary and
traceback lines include the method, path, request ID, and the trace ID when one
is active.

## Construct a route directly

Use `Route` for a programmatically defined method, path, and handler.

```python
from vertebra import Route, Vertebra


async def ping() -> dict[str, str]:
    return {"ping": "pong"}


ping_route = Route(method="GET", path="/ping", handler=ping)
app = Vertebra(route_handlers=[ping_route])
```

## Path, Query, Header & Cookie Parameters

Extract path parameters from placeholders like `{name}` or typed variants (`int`, `float`, `uuid`, `path`), or annotate parameters explicitly with markers imported from `vertebra` (`Body`, `FromCookie`, `FromHeader`, `FromPath`, `FromQuery`) and `vertebra.framework.params` (`CookieParameter`, `HeaderParameter`, `JSONBody`, `MsgPackBody`, `PathParameter`, `QueryParameter`):

```python
from typing import Annotated

from vertebra import FromCookie, FromHeader, FromPath, FromQuery, Vertebra, get
from vertebra.framework.params import HeaderParameter, QueryParameter


@get("/catalog/{tenant_id}/search")
async def search_items(
    tenant_id: FromPath[str],
    q: FromQuery[str],
    limit: Annotated[int, QueryParameter("limit", ge=1, le=100, default=20)] = 20,
    request_id: Annotated[
        str, HeaderParameter("X-Request-Id", default="none")
    ] = "none",
    user_agent: FromHeader[str | None] = None,
    session_id: FromCookie[str | None] = None,
) -> dict[str, str | int | None]:
    return {
        "tenant_id": tenant_id,
        "q": q,
        "limit": limit,
        "request_id": request_id,
        "user_agent": user_agent,
        "session_id": session_id,
    }


app = Vertebra(route_handlers=[search_items])
```

At startup, Vertebra compiles all path, query, header, and cookie declarations for a route and its transitive DI providers into a single `msgspec.Struct` and validates incoming requests in one shot. Numeric and string constraints on `QueryParameter`, `HeaderParameter`, `CookieParameter`, and `PathParameter` (`ge`, `gt`, `le`, `lt`, `multiple_of`, `min_length`, `max_length`, `pattern`) are enforced directly by `msgspec.Meta` during that single validation pass.

Header parameter wire names are normalized to lowercase and matched case-insensitively (`X-Request-Id`, `x-request-id`, and `FromHeader[str]` all resolve to the same lowercase header key). If a route handler and one of its dependencies declare incompatible types, defaults, or constraints for the same `(location, wire_name)` parameter key, Vertebra rejects the route at startup with `ParamConflictError`.

## Request & Response Models

Use `msgspec.Struct` models with `JSONBody[T]`, `MsgPackBody[T]`, or `Annotated[T, Body(media_type=...)]` for fast JSON and MessagePack request validation and response serialization:

```python
from typing import Annotated

import msgspec

from vertebra import Body, Vertebra, post
from vertebra.framework.params import JSONBody, MsgPackBody


class CreateOrderInput(msgspec.Struct):
    sku: str
    quantity: int = 1


class OrderSummary(msgspec.Struct):
    order_id: int
    sku: str
    quantity: int


@post("/orders", status_code=201)
async def create_order(body: JSONBody[CreateOrderInput]) -> OrderSummary:
    return OrderSummary(order_id=101, sku=body.sku, quantity=body.quantity)


@post("/orders/msgpack", status_code=201)
async def create_order_msgpack(body: MsgPackBody[CreateOrderInput]) -> OrderSummary:
    return OrderSummary(order_id=102, sku=body.sku, quantity=body.quantity)


@post("/orders/custom", status_code=201)
async def create_order_custom(
    body: Annotated[CreateOrderInput, Body(media_type="application/json")],
) -> OrderSummary:
    return OrderSummary(order_id=103, sku=body.sku, quantity=body.quantity)


app = Vertebra(
    route_handlers=[create_order, create_order_msgpack, create_order_custom],
)
```

The return annotation picks the default response `content-type`, as in Litestar 2.x: `-> str` and `-> bytes` send `text/plain; charset=utf-8`, and every other annotation except `Response` sends `application/json`, including `Literal[...]`, whose raw string is the body. Pass `media_type=` to set the header and the body encoding (`text/*` types gain `; charset=utf-8`). Strings are sent UTF-8 encoded and bytes unchanged under any media type. Other results are encoded as JSON for `application/json` and `+json` types and as MessagePack for `application/x-msgpack`; under a `text/*` type an empty or falsy result sends an empty body. Any other result, such as a dict under `text/html`, is a configuration error that answers 500. A `content-type` from tuple headers or a returned `Response` always wins, and unannotated handlers send none.

```python
from vertebra import get


@get("/ping")
def ping() -> str:
    return "pong"


@get("/page", media_type="text/html")
def page() -> str:
    return "<h1>Orders</h1>"
```

## RPC Procedures

Declare query, mutation, and subscription endpoints on a `Controller` or `ProcedureRouter` to expose typed RPC APIs with automatic TypeScript client generation:

```python
from vertebra.framework.routing.procedures import ProcedureRouter
from vertebra import Vertebra

procedures = ProcedureRouter(prefix="/_rpc")


@procedures.query()
def server_time() -> dict[str, str]:
    return {"iso": "2026-10-31T00:00:00Z"}


@procedures.mutation()
def archive_order(order_id: int) -> dict[str, int | bool]:
    return {"order_id": order_id, "archived": True}


app = Vertebra(route_handlers=[procedures])
```

In tests or internal services, call registered procedures directly with `await app.call_procedure("archive_order", {"order_id": 42})`.

## WebSocket routes

Register an async handler with `@app.websocket(path)`, or with the module-level
`websocket(path)` decorator on a `Router` or `Controller`. A handler that
declares a `WebSocket` parameter receives the connection. Accept it, exchange
messages, and return; returning after `accept()` closes with code `1000`.

```python
import msgspec

from vertebra import Provider, Vertebra, WebSocket
from vertebra.di import TypeDependency
from vertebra.testing import SyncTestClient


class ChatMessage(msgspec.Struct):
    text: str


class Rooms:
    def label(self, room_id: int) -> str:
        return f"room-{room_id}"


app = Vertebra(dependencies={Rooms: Provider(Rooms, scope="app")})


@app.websocket(
    "/rooms/{room_id:int}", subprotocols=("chat.v1",), receives=ChatMessage
)
async def room(
    socket: WebSocket, room_id: int, rooms: TypeDependency[Rooms]
) -> None:
    await socket.accept()
    async for message in socket.iter_json():
        await socket.send_json(
            {"room": rooms.label(room_id), "echo": message["text"]}
        )


with SyncTestClient(app) as client:
    with client.websocket_connect("/rooms/7", subprotocols=("chat.v1",)) as ws:
        assert ws.accepted_subprotocol == "chat.v1"
        ws.send_json({"text": "hi"})
        assert ws.receive_json() == {"room": "room-7", "echo": "hi"}
```

The decorator takes the HTTP route keywords (`name`, `include_in_schema`,
`dependencies`, `guards`, `tags`, `opt`, `parameters`, `type_encoders`, `auth`)
plus:

| Keyword | Effect |
| --- | --- |
| `subprotocols` | Subprotocols the route supports, in preference order; `accept()` picks the first one the client offers |
| `allowed_origins` | Exact `Origin` values the route accepts instead of the same-origin check |
| `ws_security` | A `WebSocketSecurityConfig` that requires a single-use connect token |
| `receives` / `sends` | Message types for TypeScript route maps and AsyncAPI channels |

`WebSocket` exposes the handshake (`path`, `path_params`, `query_params`,
`headers`, `cookies`, `client`, `subprotocols`, `scope`, `request`) and the
connection (`accept`, `receive_text`, `receive_bytes`, `receive_json`,
`iter_text`, `iter_bytes`, `iter_json`, `send_text`, `send_bytes`, `send_json`,
`close`, `connection_state`, `accepted_subprotocol`). `receive_*` raises
`WebSocketDisconnect` with the client's close code when the client leaves, and
the `iter_*` helpers stop. A text frame where `receive_bytes` expects bytes, or
the reverse, closes with `1003`; invalid JSON in `receive_json` closes with
`1007`.

**Dependencies, guards, and security policies.** Handlers take `socket: WebSocket` and `auth: WebSocketConnectAuthorization |
None` by plain annotation. A provider reaches them with
`TypeDependency[WebSocket]`; a provider that declares a bare `WebSocket`
parameter fails with `MissingProviderError`. Either type on an HTTP route fails
when the worker starts or the test client opens. Generator dependencies stay
open for the whole connection and close after the handler returns.

Guards, including application and router guards, run before the handler.
`SecurityPlugin` authentication policies apply to the handshake as they do to
HTTP requests. Route-level `exception_handlers` and HTTP middleware do not
apply to WebSocket routes.

| Situation | Client supports HTTP denial | Client does not |
| --- | --- | --- |
| Guard or handler raises `HTTPException` before `accept()` | That HTTP status and headers | `4401` for 401, `4403` for 403, `1008` for other 4xx, `1011` for 5xx |
| Handler returns without accepting | HTTP 403 | close `1000` |
| Handler raises `WebSocketException(code)` before `accept()` | HTTP 403 | close `code` |
| Handler raises another exception before `accept()` | HTTP 500 | close `1011` |
| `WebSocketException(code, reason)` after `accept()` | close `code` with `reason` | same |
| `HTTPException` after `accept()` | close `1008` (4xx) or `1011` (5xx) | same |
| Another exception after `accept()` | close `1011` | same |
| Server shutdown | `receive_*` raises `WebSocketDisconnect(1001)` | same |

HTTP denials carry `cache-control: no-store`.

**Origin checks.** The route options select the origin rule:

| Route options | Rule |
| --- | --- |
| `ws_security` set | The connect-token check enforces its own `allowed_origins` and requires `Origin` |
| `allowed_origins` set | A present `Origin` must equal one entry exactly; a missing `Origin` passes |
| Neither | A present `Origin` must match the request host and port; a missing `Origin` passes |
| Any | Two or more `Origin` headers fail |

The same-origin check compares host and port, never the raw scheme. Default
ports (`80` for `http`/`ws`, `443` for `https`/`wss`) drop out on both sides,
and hosts compare case-insensitively. The check uses the `Host` header and
scheme after `proxy_headers_config` has been applied: for a peer in
`trusted_hosts`, the server takes `x-forwarded-host` and `x-forwarded-proto`
from the hop that `x-forwarded-for` resolves to, the same way it does for
HTTP requests, and the test clients do the same. When the public origin
differs from what your proxy forwards, set `allowed_origins`. A rejected origin
gets HTTP 403, or close `4403` without HTTP denial support.

**Connect tokens.** With `ws_security`, the handshake must present a single-use connect token,
either as the `connect_token` query parameter or as a `wsct.<id>.<secret>`
subprotocol. A token sent as a subprotocol needs a route subprotocol that the
client also offers. Every `ws_security` failure, a rejected origin included,
accepts the upgrade and then closes with the configured `close_codes`
(`4401` unauthenticated, `4403` unauthorized, `1013` verification
unavailable), because browsers cannot read HTTP denials.

A token binds to the route's full path, mount prefix included, so issue it with
that path as `route_name`. Two `ws_security` routes cannot share a full path.
The consumed token's claims become a `Principal` built like `Principal.from_jwt`,
so `requires_role` and other guards read its roles, scopes, and capabilities,
and its restrictions narrow `effective_authorization`. With a `SecurityPlugin`,
the token principal passes through `identity_resolver` and
`authorization_resolver`, or `security_context_provider`, before the handler
runs; a rejection closes with `close_codes.unauthorized`. Without a plugin, the
token claims are the identity.

```python
import asyncio

from vertebra import Vertebra, WebSocket
from vertebra.framework.security import (
    MemoryWebSocketConnectTokenStore,
    Principal,
    WebSocketConnectTokenIssuer,
    WebSocketSecurityConfig,
    requires_role,
)
from vertebra.testing import SyncTestClient

ORIGIN = "https://app.example.com"
ws_security = WebSocketSecurityConfig(
    allowed_origins=(ORIGIN,),
    connect_token_store=MemoryWebSocketConnectTokenStore(),
)
issuer = WebSocketConnectTokenIssuer(ws_security)
app = Vertebra()


@app.websocket("/feed", ws_security=ws_security, guards=[requires_role("member")])
async def feed(socket: WebSocket, principal: Principal) -> None:
    await socket.accept()
    await socket.send_text(f"hello {principal.subject}")


issued = asyncio.run(
    issuer.issue(
        "/feed", subject_id="user-1", origin=ORIGIN, claims={"roles": ["member"]}
    )
)

with SyncTestClient(app) as client:
    with client.websocket_connect(
        "/feed", params={"connect_token": issued.token}, headers={"origin": ORIGIN}
    ) as ws:
        assert ws.receive_text() == "hello user-1"
```

**Precedence and served paths.** Native WebSocket routes, including routes on `Vertebra` apps mounted under a
prefix, match before ASGI, RSGI, and WSGI mounts, so a native route at
`/live/ws` serves upgrades even when an ASGI app is mounted at `/live`. A direct
`Route(method="WEBSOCKET")` is served the same way when its async handler
declares Vertebra's `WebSocket`. Other `WEBSOCKET` routes, such as sync
message-shaped handlers, stay declarations for TypeScript route maps and
AsyncAPI.

WebSocket routes are listed in `app.websocket_routes`, not `app.routes`, so the
welcome page and HTTP routing ignore them and an HTTP request to their path gets
404. Upgrades under LiveState prefixes the ingress serves and under the reserved
`/__vertebra/ws/` prefix never reach Python, and a WebSocket route there fails
at registration or startup. Native WebSocket routes need the native server;
`VERTEBRA_NATIVE=0` does not serve them.

The server waits 10 seconds for the handshake, queues at most 64 messages in
each direction per connection, waits up to 30 seconds for the handler to take
each inbound message, and enforces its WebSocket message size limit (64 MiB by
default).

## Application setup

Pass plugins to `Vertebra(plugins=[...])` to attach OpenAPI documentation,
package autowiring, security, and background services before the application
configuration freezes. Use `on_startup` and `on_shutdown` to manage
process-local resources, and `Vertebra.mount` to mount another `Vertebra` app
or an ASGI, RSGI, or WSGI app under a URL prefix. Under `vtb run`, each worker
process runs the startup hooks once before it serves requests and the shutdown
hooks once after it drains; see
[Startup and shutdown](server-and-workers.md#startup-and-shutdown).

```python
from vertebra import Vertebra, get
from vertebra.framework.autowire import AutowireConfig, AutowirePlugin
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
                title="Orders Service",
                version="1.0.0",
                scalar=ScalarDocsConfig(path="/docs"),
            )
        ),
        AutowirePlugin(AutowireConfig(domain_packages=())),
    ],
)
```

`AutowirePlugin` discovers controllers, routers, and services across configured
`domain_packages`. See [DI, Security & OpenAPI](framework-features.md) for
provider scopes and plugin protocols.
