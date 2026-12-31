# Lifespan, Requests & Streaming

Run app lifespan hooks, override dependencies, work with cookies, headers,
and reverse URLs, assert on server errors, and consume streaming responses in
tests.

## Lifespan and Dependency Overrides

Entering `SyncTestClient` or `AsyncTestClient` runs `on_startup` hooks and closes
resources with `on_shutdown` on exit (`run_lifespan=False` disables this).
Pass test doubles through `Vertebra(dependencies=...)` to override providers:

```python
from vertebra import Provider, State, Vertebra, get
from vertebra.di import TypeDependency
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
from vertebra import FromCookie, Request, Response, Vertebra, get, post
from vertebra.testing import SyncTestClient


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
    with SyncTestClient(app) as client:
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
from vertebra.framework.problem_details import ProblemDetailsConfig, ProblemDetailsPlugin
from vertebra import Vertebra, get
from vertebra.testing import SyncTestClient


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
    with SyncTestClient(app) as client:
        assert client.get("/missing").status_code == 404
        assert client.get("/boom").status_code == 500

    with SyncTestClient(app, raise_server_exceptions=True) as strict_client:
        with pytest.raises(RuntimeError, match="boom"):
            strict_client.get("/boom")
```

## Streaming and Server-Sent Events

Generator and async-generator handlers stream frames into `TestResponse`,
exposing `.content`, `.iter_bytes()`, `.iter_lines()`, and `.iter_sse()`:

```python
from collections.abc import AsyncIterator
from vertebra import Vertebra, get
from vertebra.testing import AsyncTestClient


@get("/events")
async def events() -> tuple[int, list[tuple[str, str]], AsyncIterator[bytes]]:
    async def stream() -> AsyncIterator[bytes]:
        yield b"event: tick\ndata: 1\n\n"
        yield b"data: 2\n\n"

    return 200, [("content-type", "text/event-stream")], stream()


async def test_sse_stream() -> None:
    app = Vertebra(route_handlers=[events])
    async with AsyncTestClient(app) as client:
        response = await client.get("/events")
        assert list(response.iter_sse()) == [
            {"event": "tick", "data": "1"},
            {"event": "message", "data": "2"},
        ]
```
