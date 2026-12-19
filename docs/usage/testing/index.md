# Testing

Test Vertebra applications in `pytest` without opening network sockets.
`vertebra.testing` provides `SyncTestClient` and `AsyncTestClient`, driving the
compiled dispatch pipeline, dependency injection scopes, guards, exception
handlers, `before_send` hooks, cookies, streaming responses, mounted
sub-applications, ASGI WebSocket sessions, and app lifespan.

| Page | What it covers |
| --- | --- |
| **[Lifespan, Requests & Streaming](requests.md)** | Lifespan hooks, dependency overrides, cookies, headers, reverse URLs, server exceptions, streaming responses, and Server-Sent Events. |
| **[Mounted Sub-Applications](mounts.md)** | Requests dispatched into mounted `Vertebra`, ASGI, WSGI, and RSGI sub-applications. |
| **[WebSocket Endpoints](websockets.md)** | Native WebSocket routes and mounted ASGI and RSGI sockets. |
| **[LiveState Sockets](livestate.md)** | Ticket requests and `StateDeltaFrame` exchanges against `LiveStatePlugin`. |
| **[Fixtures & In-Memory Backends](fixtures.md)** | JSON and YAML fixture loaders, and in-memory object store, queue, and SQLite backends. |

## Synchronous Testing with SyncTestClient

Use `SyncTestClient` (or `create_test_client`) as a context manager to run
`app.startup()` on entry, dispatch requests through the real pipeline, and run
`app.shutdown()` on exit on one shared event loop:

```python
from vertebra import Controller, NamedDependency, Provider, Vertebra, get
from vertebra.testing import SyncTestClient


class OrderRepo:
    def fetch_status(self, order_id: int) -> str:
        return "paid"


class OrderController(Controller):
    path = "/orders"
    dependencies = {"repo": Provider(OrderRepo, scope="app")}

    @get("/{order_id:int}", name="orders.detail")
    def get_order(
        self, order_id: int, repo: NamedDependency[OrderRepo]
    ) -> dict[str, int | str]:
        return {"order_id": order_id, "status": repo.fetch_status(order_id)}


def test_order_endpoint() -> None:
    app = Vertebra(route_handlers=[OrderController])
    with SyncTestClient(app) as client:
        response = client.get("/orders/7")
        assert response.status_code == 200
        assert response.json() == {"order_id": 7, "status": "paid"}

        missing = client.get("/orders/not-an-int")
        assert missing.status_code == 404
```

One app can serve several clients in turn, and a client can be entered again
after it exits: each entry starts a new lifespan with fresh app-scoped
dependencies.

## Asynchronous Testing with AsyncTestClient

Use `AsyncTestClient` (or `create_async_test_client`) inside `asyncio` tests
so handlers, async DI providers, and lifespan hooks execute directly on your
test event loop (in external `pytest` suites, run `async def` tests with an
async runner such as `pytest-asyncio`, `unittest.IsolatedAsyncioTestCase`, or
`vertebra.utils.concurrency.run_async`):

```python
from vertebra import Vertebra, get
from vertebra.testing import AsyncTestClient


@get("/items/{item_id:int}")
async def get_item(item_id: int) -> dict[str, int]:
    return {"item_id": item_id}


async def test_async_client() -> None:
    app = Vertebra(route_handlers=[get_item])
    async with AsyncTestClient(app) as client:
        response = await client.get("/items/42")
        assert response.is_success
        assert response.json() == {"item_id": 42}
```
