# Routing & Handlers

Vertebra routes incoming HTTP requests through its Rust router directly to typed Python functions, controllers, modular routers, or RPC procedures.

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
    version = Router(prefix="/v1", route_handlers=[ItemController])
    api = Router(prefix="/api", route_handlers=[version])
    return Vertebra(route_handlers=[health, api])


app = create_app()
```

With both files in the same directory, run `vtb run app:app` and request
`GET /api/v1/items/42`. The response is `{"id":42,"sku":"VTB-100"}`.

Use `app.register(target)` to add handlers, controllers, and routers during
assembly. `@app.get` and the other app-bound decorators register immediately.

## Apply guards

Guards run before the handler in this order.

| Layer | Configuration |
| --- | --- |
| Application | `Vertebra(guards=[...])` |
| Routers, outer to inner | `Router(guards=[...])` |
| Controller | `Controller.guards` |
| Handler | `@get(..., guards=[...])` |

A guard returning `False` or raising `PermissionDeniedError` stops dispatch
and returns HTTP 403. Native role and scope guards evaluate the authenticated
`Principal` supplied by the request or by a dependency. The guarded inventory
example registers a request-scoped principal provider that verifies a bearer
credential. [Inventory app](../examples/index.md#controllers-routers-guards)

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

Extract path parameters from placeholders like `{name}` or typed variants (`int`, `float`, `uuid`, `path`), or annotate parameters explicitly with markers imported directly from `vertebra` (`from vertebra import Body, FromCookie, FromHeader, FromPath, FromQuery, JSONBody, MsgPackBody, Parameter`):

```python
from typing import Annotated

from vertebra import (
    FromCookie,
    FromHeader,
    FromPath,
    FromQuery,
    Parameter,
    Vertebra,
    get,
)


@get("/catalog/{tenant_id}/search")
async def search_items(
    tenant_id: FromPath[str],
    q: FromQuery[str],
    limit: Annotated[int, Parameter(query="limit", ge=1, le=100, default=20)] = 20,
    request_id: Annotated[
        str, Parameter(header="X-Request-Id", default="none")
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

At startup, Vertebra compiles all path, query, header, and cookie declarations for a route and its transitive DI providers into a single `msgspec.Struct` and validates incoming requests in one shot. Numeric and string constraints on `Parameter(...)` (`ge`, `gt`, `le`, `lt`, `multiple_of`, `min_length`, `max_length`, `pattern`) are enforced directly by `msgspec.Meta` during that single validation pass.

Header parameter wire names are normalized to lowercase and matched case-insensitively (`X-Request-Id`, `x-request-id`, and `FromHeader[str]` all resolve to the same lowercase header key). If a route handler and one of its dependencies declare incompatible types, defaults, or constraints for the same `(location, wire_name)` parameter key, Vertebra rejects the route at startup with `ParamConflictError`.

## Request & Response Models

Use `msgspec.Struct` models with `JSONBody[T]`, `MsgPackBody[T]`, or `Annotated[T, Body(media_type=...)]` for fast JSON and MessagePack request validation and response serialization:

```python
from typing import Annotated

import msgspec

from vertebra import Body, JSONBody, MsgPackBody, Vertebra, post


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

## RPC Procedures

Declare query, mutation, and subscription endpoints on a `Controller` or `ProcedureRouter` to expose typed RPC APIs with automatic TypeScript client generation:

```python
from vertebra import ProcedureRouter, Vertebra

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

## Application setup

Configure OpenAPI after registering routes. Use `app.on_startup` and
`app.on_shutdown` to manage process-local resources. Use `Vertebra.mount` to add
an ASGI, RSGI, or WSGI app under a URL prefix.

```python
from vertebra import Vertebra, get
from vertebra.framework.openapi import OpenAPIConfig, ScalarDocsConfig


@get("/orders")
async def list_orders() -> list[dict[str, int]]:
    return [{"id": 101}]


app = Vertebra(route_handlers=[list_orders])
app.enable_docs(
    OpenAPIConfig(
        title="Orders Service",
        version="1.0.0",
        scalar=ScalarDocsConfig(path="/docs"),
    )
)
```

`AutowireLoader` can discover controllers and routers across domain packages.
See [DI, Security & OpenAPI](framework-features.md) for provider scopes and
policy configuration.
