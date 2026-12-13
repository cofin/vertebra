# Testing Mounted Sub-Applications

`SyncTestClient` and `AsyncTestClient` dispatch requests into mounted `Vertebra`,
ASGI, WSGI, and RSGI sub-applications registered with `app.mount(...)` using the
same rules as the server.

A mount at `/admin` handles `/admin` and `/admin/users`, but skips `/admin2`.
Mounts with more literal segments win, then deeper mounts. A matching
parent route takes precedence for its
HTTP method, subject to the [catch-all rule](../server-and-workers.md#mounted-vertebra-apps).

Each nested app strips its own prefix. For a mount at `/tenants/{id:int}`,
a request to `/tenants//42//items/` gives the child a concrete root of
`/tenants/42`. These are the path values to assert in tests.

| Child app | Path |
| --- | --- |
| Vertebra | `request.path == "/items"` and `request.raw_path == b"//items/"` |
| ASGI | `scope["path"] == "//items/"` and `scope["raw_path"] == b"//items/"` |
| WSGI | `environ["PATH_INFO"] == "//items/"` |

Use the client as a context manager to start mounted Vertebra and ASGI
lifespans. The client keeps each app's lifespan state separate and shares
a cookie jar across requests. It resolves lazy imports once per client.

Proxy headers apply to mounted requests and WebSocket handshakes using
the same `trusted_hosts` rules as the server. Mounted streaming and SSE
responses are buffered. Use finite streams so the client can return a
`TestResponse` and `iter_sse()` can read the events.

```python
from vertebra import FromCookie, Vertebra, get, post
from vertebra._vertebra import Response
from vertebra.testing import SyncTestClient


@post("/session")
def start_admin_session() -> Response:
    return Response(
        200,
        b"ok",
        headers=[("set-cookie", "admin_tok=test-token-placeholder; Path=/")],
    )


@get("/status")
def admin_status(admin_tok: FromCookie[str] = "") -> dict[str, object]:
    return {"ready": admin_app.state.get("booted", False), "token": admin_tok}


admin_app = Vertebra(route_handlers=[start_admin_session, admin_status])


@admin_app.on_startup
def boot_admin() -> None:
    admin_app.state["booted"] = True


def test_mounted_vertebra_sub_app() -> None:
    root_app = Vertebra()
    root_app.mount("/admin", admin_app)

    with SyncTestClient(root_app) as client:
        assert client.get("/admin2/status").status_code == 404
        assert client.post("/admin/session").status_code == 200
        res = client.get("/admin/status")
        assert res.status_code == 200
        assert res.json() == {
            "ready": True,
            "token": "test-token-placeholder",
        }
```
