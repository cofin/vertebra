# Testing

Test Vertebra applications in `pytest` without opening network sockets.
`vertebra.testing` provides `TestClient` and `AsyncTestClient`, driving the
compiled dispatch pipeline, dependency injection scopes, guards, exception
handlers, `before_send` hooks, cookies, streaming responses, and app lifespan.

## Synchronous Testing with TestClient

Use `TestClient` (or `create_test_client`) as a context manager to run
`app.startup()` on entry, dispatch requests through the real pipeline, and run
`app.shutdown()` on exit on one shared event loop:

```python
from vertebra import Controller, NamedDependency, Provider, Vertebra, get
from vertebra.testing import TestClient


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
    with TestClient(app) as client:
        response = client.get("/orders/7")
        assert response.status_code == 200
        assert response.json() == {"order_id": 7, "status": "paid"}

        missing = client.get("/orders/not-an-int")
        assert missing.status_code == 404
```

## Asynchronous Testing with AsyncTestClient

Use `AsyncTestClient` (or `create_async_test_client`) inside `pytest` async
tests with `anyio` so handlers, async DI providers, and lifespan hooks execute
directly on your test event loop:

```python
import pytest
from vertebra import Vertebra, get
from vertebra.testing import AsyncTestClient


@get("/items/{item_id:int}")
async def get_item(item_id: int) -> dict[str, int]:
    return {"item_id": item_id}


@pytest.mark.anyio
async def test_async_client() -> None:
    app = Vertebra(route_handlers=[get_item])
    async with AsyncTestClient(app) as client:
        response = await client.get("/items/42")
        assert response.is_success
        assert response.json() == {"item_id": 42}
```

## Lifespan and Dependency Overrides

Entering `TestClient` or `AsyncTestClient` runs `on_startup` hooks and closes
resources with `on_shutdown` on exit (`run_lifespan=False` disables this).
Pass test doubles through `Vertebra(dependencies=...)` to override providers:

```python
from vertebra import Provider, State, TypeDependency, Vertebra, get
from vertebra.testing import create_test_client


class Mailer:
    def send(self, recipient: str) -> str:
        return f"queued:{recipient}"


class StubMailer(Mailer):
    def send(self, recipient: str) -> str:
        return f"stub:{recipient}"


@get("/notify/{user}")
def notify(
    user: str, mailer: TypeDependency[Mailer], state: State
) -> dict[str, object]:
    return {"sent": mailer.send(user), "ready": state["ready"]}


def test_lifespan_and_di_override() -> None:
    app = Vertebra(
        route_handlers=[notify],
        dependencies={Mailer: Provider(StubMailer, scope="app")},
    )

    @app.on_startup
    def boot() -> None:
        app.state["ready"] = True

    with create_test_client(app) as client:
        res = client.get("/notify/ada")
        assert res.json() == {"sent": "stub:ada", "ready": True}
```

## Cookies, Headers, and Reverse URLs

Each client maintains a cookie jar updated automatically from `Set-Cookie`
headers (including `Max-Age=0` deletions), and binds the application to every
native `Request` so `request.url_for(...)` works inside handlers:

```python
from vertebra import FromCookie, Vertebra, get, post
from vertebra._vertebra import Request, Response
from vertebra.testing import TestClient


@post("/login")
def login() -> Response:
    return Response(
        200,
        b"ok",
        headers=[("set-cookie", "session=tok-1; Path=/")],
    )


@get("/me", name="users.me")
def me(
    request: Request,
    session: FromCookie[str] = "",
) -> dict[str, str]:
    return {"session": session, "self": request.url_for("users.me")}


def test_cookies_and_url_for() -> None:
    app = Vertebra(route_handlers=[login, me])
    with TestClient(app) as client:
        login_res = client.post("/login")
        assert login_res.cookies == {"session": "tok-1"}
        assert client.get("/me").json() == {
            "session": "tok-1",
            "self": "/me",
        }
```

## Error Handling and Server Exceptions

By default (`raise_server_exceptions=False`), exceptions route through custom
`exception_handlers`, `ProblemDetailsPlugin`, `after_exception`, and
`before_send` hooks. Set `raise_server_exceptions=True` to propagate unexpected
server exceptions directly to `pytest`:

```python
import pytest
from vertebra import ProblemDetailsConfig, ProblemDetailsPlugin, Vertebra, get
from vertebra.testing import TestClient


@get("/boom")
def boom() -> str:
    raise RuntimeError("boom")


def test_error_handling_modes() -> None:
    app = Vertebra(
        route_handlers=[boom],
        plugins=[
            ProblemDetailsPlugin(
                ProblemDetailsConfig(enable_for_all_http_exceptions=True)
            )
        ],
    )
    with TestClient(app) as client:
        assert client.get("/missing").status_code == 404
        assert client.get("/boom").status_code == 500

    with TestClient(app, raise_server_exceptions=True) as strict_client:
        with pytest.raises(RuntimeError, match="boom"):
            strict_client.get("/boom")
```

## Streaming and Server-Sent Events

Generator and async-generator handlers stream frames into `TestResponse`,
exposing `.content`, `.iter_bytes()`, `.iter_lines()`, and `.iter_sse()`:

```python
from collections.abc import AsyncIterator
import pytest
from vertebra import Vertebra, get
from vertebra.testing import AsyncTestClient


@get("/events")
async def events() -> tuple[int, list[tuple[str, str]], AsyncIterator[bytes]]:
    async def stream() -> AsyncIterator[bytes]:
        yield b"event: tick\ndata: 1\n\n"
        yield b"data: 2\n\n"

    return 200, [("content-type", "text/event-stream")], stream()


@pytest.mark.anyio
async def test_sse_stream() -> None:
    app = Vertebra(route_handlers=[events])
    async with AsyncTestClient(app) as client:
        response = await client.get("/events")
        assert list(response.iter_sse()) == [
            {"event": "tick", "data": "1"},
            {"event": "message", "data": "2"},
        ]
```

## Loading JSON and YAML Fixtures

Load test seed data from `.json`, `.jsonl`, `.yaml`, or `.yml` files with
`open_fixture_sync`, `open_fixture_async`, `load_fixture`, and
`load_fixture_async`. JSON files decode via `msgspec.json`; YAML requires
`PyYAML`. Pass `type=` to decode directly into typed `msgspec.Struct` models:

```python
from pathlib import Path
import msgspec
import pytest
from vertebra.testing import (
    load_fixture,
    load_fixture_async,
    open_fixture_async,
    open_fixture_sync,
)


class AccountFixture(msgspec.Struct, frozen=True):
    email: str
    active: bool


def test_sync_fixtures(fixtures_dir: Path) -> None:
    raw = open_fixture_sync(fixtures_dir, "accounts")
    accounts = load_fixture(
        fixtures_dir,
        "accounts",
        type=list[AccountFixture],
        strict=True,
    )
    assert len(accounts) == len(raw)


@pytest.mark.anyio
async def test_async_fixtures(fixtures_dir: Path) -> None:
    raw = await open_fixture_async(fixtures_dir, "accounts")
    accounts = await load_fixture_async(
        fixtures_dir,
        "accounts",
        type=list[AccountFixture],
    )
    assert len(accounts) == len(raw)
```

## In-Memory Backends for Fast Tests

- **Dependency overrides**: Pass test doubles via `Vertebra(dependencies=...)`
  or `DIRegistry.merge({...})`.
- **Object storage**: Call `SyncObjectStore.from_memory()` or
  `AsyncObjectStore.from_memory()` for zero-disk storage tests.
- **Queues**: Configure `QueuePlugin(QueueBackendSettings(kind="memory"))` for
  in-memory background job tests.
- **SQLite**: Use `SyncSQLiteDriver(SQLiteConfig(path=":memory:"))` for
  isolated SQL schema and query tests.
