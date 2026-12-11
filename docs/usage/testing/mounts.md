# Testing Mounted Sub-Applications

`SyncTestClient` and `AsyncTestClient` dispatch requests into mounted `Vertebra`,
ASGI, WSGI, and RSGI sub-applications registered with `app.mount(...)` using the
same rules as the server runtime:

- **Segment-boundary prefix matching**: A mount at `/admin` matches `/admin`
  (dispatched as `/`) and `/admin/users` (dispatched as `/users`), never sibling
  paths such as `/admin2`. Longer prefixes win over shorter ones, and native
  routes registered on the parent app take precedence over mounts.
- **Lazy string mounts**: Import specs such as `"myapp.admin:create_app()"` or
  `"myapp.legacy:wsgi_app"` resolve once per client and are cached across
  subsequent requests.
- **Nested `Vertebra` apps**: Sub-applications can mount further sub-apps; each
  layer strips its own prefix and accumulates `root_path`.
- **Mount lifespans**: Entering `SyncTestClient` or `AsyncTestClient` with the
  default `run_lifespan=True` starts mounted `Vertebra` and ASGI lifespans
  (including nested mounts) before dispatching requests and shuts them down on
  exit, preserving each mount's lifespan state.
- **Shared cookie jar**: `Set-Cookie` headers returned by mounted
  sub-applications update the client cookie jar and are sent on follow-up
  requests to both native and mounted routes.
- **Proxy headers**: With `proxy_headers_config`, a client address (`client=`)
  in `trusted_hosts` gets the forwarded `Host`, scheme, and client address on
  every request and WebSocket handshake, mounted ones included, as it would
  behind the server. Other peers keep the raw values and lose forwarding
  headers when `strip_untrusted` is set.
- **Mounted streams and SSE**: Streamed and SSE responses from mounted ASGI
  apps and nested `Vertebra` apps are buffered into `TestResponse`, and
  `iter_sse()` reads every event. The client waits for the app to finish the
  response, so tests must use finite streams.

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
