# Server & Workers

Vertebra connects its HTTP server and transport layer to Python handlers, background queue workers, and ASGI, RSGI, and WSGI applications. See the [Server API Reference](../reference/server/index.md) for class and method signatures.

<!-- logos:protocols -->
<div class="vtb-logo-grid">
  <a class="vtb-logo-card" href="#multi-protocol-adapters"><img src="../assets/logos/protocols/http1.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">HTTP/1.1</span><span class="vtb-logo-card__meta">streaming responses</span></span></a>
  <a class="vtb-logo-card" href="#multi-protocol-adapters"><img src="../assets/logos/protocols/http2.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">HTTP/2</span><span class="vtb-logo-card__meta">streaming responses</span></span></a>
  <a class="vtb-logo-card" href="#multi-protocol-adapters"><img src="../assets/logos/protocols/http3.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">HTTP/3</span><span class="vtb-logo-card__meta">QUIC</span></span></a>
  <a class="vtb-logo-card" href="../getting-started/configuration.md#tls-profile"><img src="../assets/logos/protocols/tls.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">TLS</span><span class="vtb-logo-card__meta">TLS profiles</span></span></a>
  <a class="vtb-logo-card" href="queues-and-realtime.md#livestate-pubsub-channels"><img src="../assets/logos/protocols/websocket.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">WebSocket</span><span class="vtb-logo-card__meta">ASGI and RSGI</span></span></a>
  <a class="vtb-logo-card" href="agent-protocols.md#agent-streams-on-the-ingress-sse-hub"><img src="../assets/logos/protocols/sse.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">SSE</span><span class="vtb-logo-card__meta">server-sent events</span></span></a>
  <a class="vtb-logo-card" href="extensions.md#grpc-services"><img src="../assets/logos/protocols/grpc.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">gRPC</span><span class="vtb-logo-card__meta">native routes</span></span></a>
  <a class="vtb-logo-card" href="agent-protocols.md"><img src="../assets/logos/protocols/mcp.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">MCP</span><span class="vtb-logo-card__meta">tools and resources</span></span></a>
  <a class="vtb-logo-card" href="a2a-and-workflows.md#agent-to-agent-protocol"><img src="../assets/logos/protocols/a2a.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">A2A</span><span class="vtb-logo-card__meta">agent-to-agent</span></span></a>
  <a class="vtb-logo-card" href="agent-protocols.md#acp-a2ui-v10-ai-studio-build-export-gemini-live"><img src="../assets/logos/protocols/acp.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">ACP</span><span class="vtb-logo-card__meta">agent client protocol</span></span></a>
</div>
<!-- /logos:protocols -->

## Runtime Topologies

Choose between two execution topologies with `--topology` or `VERTEBRA_TOPOLOGY`:

| Topology | Flag | When Selected | Request Path |
| --- | --- | --- | --- |
| **Embedded** | `--topology embedded` | Default with `--workers 1` or on free-threaded Python | In-process calls inside a single OS process |
| **Shared Memory** | `--topology shm` | Default with `--workers > 1` on GIL-enabled Python | Lock-free POSIX shared-memory rings with futex/ulock wakeups |

Each ingress runs one SSE hub for agent streams. In the shared-memory
topology every worker publishes into the supervisor's hub, so a stream attached
through one worker receives events published by another. Embedded mode with
`--workers > 1` runs one hub per `SO_REUSEPORT` child, and those streams stay
in the child that attached them. With a Redis or Valkey `cache_url`, the hub
broker runs in shared mode and relays each event between hubs, so a stream on
any child or node receives it; see
[Agent streams on the ingress SSE hub](agent-protocols.md#agent-streams-on-the-ingress-sse-hub).

## Startup and shutdown

`vtb run` starts your app in every worker process before that process serves
requests, in both topologies:

1. It opens app-scoped dependencies and database pools, then runs your
   `on_startup` hooks.
2. It starts mounted apps: nested `Vertebra` apps run their own hooks, and
   ASGI apps get their lifespan `startup` event.
3. The worker reports ready and starts serving.

Worker threads that share one process start the app once. If a startup hook
raises, the server stops with exit code 78 after shutting down whatever had
already started.

On `SIGTERM` or Ctrl-C, the server stops accepting connections, finishes
in-flight requests, closes WebSocket connections, and then shuts everything
down in reverse order: mounted apps first, then your `on_shutdown` hooks,
database pools, and app-scoped dependencies. A second Ctrl-C exits at once
without waiting. A process manager that sends `SIGTERM` to the whole process
group gets the same drain, since repeated `SIGTERM`s are ignored while the
server drains.

For zero-downtime Kubernetes rollouts, configure `VERTEBRA_LAME_DUCK_DURATION_MS`
(default `0`) alongside `VERTEBRA_DRAIN_TIMEOUT_MS` (default `15000`):

```bash
VERTEBRA_LAME_DUCK_DURATION_MS=10000 \
VERTEBRA_DRAIN_TIMEOUT_MS=15000 \
vtb run app:app --host 0.0.0.0 --port 8000
```

When `SIGTERM` arrives with a non-zero lame-duck duration, the Rust ingress
flips `/readyz` to `503 Service Unavailable` while keeping `/healthz` at `200 OK`
and continuing to accept traffic while Kubernetes updates Service endpoints.
After the lame-duck window elapses (or immediately on `SIGINT` or worker crash),
the listener closes and active requests drain up to `VERTEBRA_DRAIN_TIMEOUT_MS`.

```python
from vertebra import Vertebra, get

app = Vertebra()


async def open_client() -> None:
    app.state["greeting"] = "hello"


async def close_client() -> None:
    app.state.pop("greeting", None)


app.on_startup(open_client)
app.on_shutdown(close_client)


@get("/greeting")
def greeting() -> str:
    return app.state["greeting"]


app.register(greeting)
```

### Pure-Rust OTLP Trace Export (`otel-otlp`)

Builds compiled with `--features otel-otlp` export `http.server.request` spans
directly from `vertebra-server` over OTLP gRPC (`grpc-tonic` with `aws-lc-rs`
TLS) and link spans to incoming W3C `traceparent` headers. Enable export at
runtime by setting standard OpenTelemetry environment variables:

```bash
OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4317 \
OTEL_SERVICE_NAME=orders-api \
OTEL_EXPORTER_OTLP_HEADERS="x-tenant=prod" \
OTEL_EXPORTER_OTLP_TIMEOUT=10000 \
vtb run app:app
```

Leaving `OTEL_EXPORTER_OTLP_ENDPOINT` and `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`
unset disables the OTLP layer with zero export overhead.

## Worker Lanes & Task Runners

For incoming HTTP batches, `partition_batch` routes each request into a dispatch group:

| Group | Purpose | How It Runs |
| --- | --- | --- |
| `sync_native` | Synchronous native handlers without thread offload | Inline on the worker thread |
| `sync_thread` | Synchronous native handlers with `sync_to_thread=True` | Worker thread pool |
| `async_native` | Asynchronous native coroutine handlers | Managed event-loop pool |
| `discovery` | Root app discovery documents (`GET`, `HEAD`, or preflight `OPTIONS`) | Served directly from registered discovery metadata |
| `mounts` | Mounted ASGI, RSGI, and WSGI sub-applications | Delegated per mount prefix to its protocol runner |
| `unmatched` | Requests matching no compiled route, discovery path, or mount | Handled as unmatched (`404`) |

For background queue workers, configure `QueuePlugin` on your `Vertebra` app (or pass a `QueueService` target directly). Workers process configured `io`, `cpu`, and `agent` lanes until shutdown:

```bash
vtb run app:app --worker-only --queues io,cpu,agent --concurrency 8 \
  --host 0.0.0.0 --port 8080
```

With `--worker-only`, Vertebra skips the HTTP ingress server and serves health probes (`/healthz`, `/readyz`) alongside the queue worker. If an app startup hook, ASGI lifespan, or RSGI init hook fails at startup, the worker exits with code 78 instead of serving broken mounts.

## Multi-Protocol Adapters

Alongside native `Vertebra` routes and streaming iterables, the server runs standard Python web applications directly:

- **ASGI 3.0**: Runs Litestar, FastAPI, and Starlette apps with startup/shutdown lifespans, SSE, WebSockets, file responses, and progressive HTTP/1.1 and HTTP/2 streaming. Live mounts flush response headers on the first non-final chunk and terminate cleanly if a stream raises mid-response.
- **RSGI 2.0**: Runs async (`--interface rsgi`) and blocking sync (`--interface rsgi-sync`) RSGI 2.0 HTTP and WebSocket apps directly. Scopes report `rsgi_version = "2.0"`, omit `root_path`, and leave `authority` empty before HTTP/2. Lifecycle hooks `__rsgi_init__()` and `__rsgi_del__()` take no arguments. HTTP protocols expose `read()`, `reader()`, `watch()`, `write`, `write_str`, `write_bytes`, `write_file`, `write_file_range`, `writer`, and `abort()`. A WebSocket upgrade on a path covered by an RSGI mount reaches the RSGI 2.0 WebSocket protocol where `accept()` returns `(reader, writer)`, `WebsocketMessageType.close` is `0`, `close(status)` before `accept()` rejects the upgrade (`403` by default), and `RSGIProtocolError`, `RSGIProtocolClosed`, and `RSGIReadError` subclass `RuntimeError`. Mount the app as ASGI when it needs subprotocol negotiation.
- **WSGI**: Runs synchronous Flask and Django applications inside the blocking thread pool. WSGI mounts never serve WebSockets: an upgrade on a path whose longest covering mount is WSGI gets `404` rather than reaching a shorter ASGI or RSGI mount.

<!-- logos:frameworks -->
<div class="vtb-logo-grid">
  <a class="vtb-logo-card" href="extensions.md#litestar-integration"><img src="../assets/logos/frameworks/litestar.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Litestar</span><span class="vtb-logo-card__meta">ASGI</span></span></a>
  <a class="vtb-logo-card" href="#multi-protocol-adapters"><img src="../assets/logos/frameworks/fastapi.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">FastAPI</span><span class="vtb-logo-card__meta">ASGI</span></span></a>
  <a class="vtb-logo-card" href="#multi-protocol-adapters"><img src="../assets/logos/frameworks/starlette.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Starlette</span><span class="vtb-logo-card__meta">ASGI</span></span></a>
  <a class="vtb-logo-card" href="#multi-protocol-adapters"><img src="../assets/logos/frameworks/flask.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Flask</span><span class="vtb-logo-card__meta">WSGI</span></span></a>
  <a class="vtb-logo-card" href="extensions.md#django-integration"><img src="../assets/logos/frameworks/django.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Django</span><span class="vtb-logo-card__meta">WSGI · ASGI</span></span></a>
</div>
<!-- /logos:frameworks -->

```python
from vertebra.server.protocols.asgi import AsgiLifespan, AsgiRunner
from vertebra.server.protocols.wsgi import WsgiAdapter

asgi_runner = AsgiRunner(app=my_asgi_app)
wsgi_adapter = WsgiAdapter(app=my_wsgi_app)
```

### Mounted Vertebra apps

`app.mount(prefix, other_app)` also takes another `Vertebra` app. Under
`vtb run`, a request under the prefix reaches the mounted app with the prefix
stripped from its path. The mounted app runs its own middleware, exception
handlers, `before_send` hooks, guards, and dependencies, and its own CORS,
compression, proxy headers, allowed hosts, and static files. A path under the
prefix that matches none of its routes gets the mounted app's `404`, and a
wrong method gets its `405` with an `Allow` header. Routes on the parent app
take precedence over the mount, except a catch-all route whose fixed part has
no more segments than the prefix.

```python
from vertebra import Request, Vertebra, get


@get("/users")
def list_users(request: Request) -> dict[str, str]:
    return {"path": request.path}


admin_app = Vertebra(route_handlers=[list_users])
app = Vertebra()
app.mount("/admin", admin_app)
```

Run `vtb run app:app` and request `GET /admin/users`. The `list_users` handler
of `admin_app` answers `{"path":"/users"}`.

- **Startup order**: Each mounted app starts after its parent and stops before
  it, as described in [Startup and shutdown](#startup-and-shutdown).
- **Request state**: The mounted app gets a fresh `request.state`. Values that
  root middleware stores in `request.state` are not visible to its handlers.
- **Request app**: `request.app` is the mounted app in its handlers, middleware,
  and exception handlers, and the root app in root middleware.
- **Nesting**: A mounted `Vertebra` app can mount more apps at any depth. ASGI,
  RSGI, and WSGI apps mounted inside a mounted `Vertebra` app receive the joined
  prefix as their root path and return buffered responses. RSGI file responses
  keep their bytes, range, and headers.
- **WebSockets**: Native WebSocket routes on a mounted app, including one
  mounted from an import string, answer upgrades under its prefix. ASGI and RSGI
  apps inside it serve WebSockets under their joined prefix. Any other upgrade
  under the prefix gets `404`.
- **Discovery documents**: Documents the mounted app publishes, at startup or
  later, are served under each of its mount paths and never at their bare path.
  A document the root app publishes at the same path wins.

Both embedded and shared-memory workers publish discovery documents to
the ingress, including documents added after startup. A shared-memory
update becomes visible when the ingress drains the publication queue.
See [Discovery documents on the ingress](agent-protocols.md#discovery-documents-on-the-ingress).

### Root middleware around mounts

When the root app has Python middleware, it runs around every request to a
mounted app, as it does in the test client. For a mounted `Vertebra` app, the
root middleware sees the full path and the mounted app's middleware sees the
stripped path. The root app's `before_send` hooks do not run on mounted
responses.

For ASGI, RSGI, and WSGI mounts, the middleware receives a `Response` and can
read and change its status and headers:

```python
from vertebra import Request, Response, Vertebra
from vertebra.framework.middleware import NextHandler


async def mark_mounts(request: Request, call_next: NextHandler) -> Response:
    response = await call_next(request)
    response.append_header("x-served-path", request.path)
    return response


app = Vertebra(middleware=[mark_mounts])
app.mount("/legacy", "legacy.wsgi:application", protocol="wsgi")
app.mount("/api", "service.asgi:app", protocol="asgi")
```

- **Streaming**: Streamed mount responses keep streaming. The server buffers a
  bounded number of chunks, and the mounted app waits while the buffer is full.
  ASGI trailers and server-sent events pass through.
- **Abandoned responses**: When middleware returns its own response instead of
  the mounted app's, or the client disconnects mid-stream, the server cancels
  the mounted app.
- **Built-ins**: The server applies the root app's CORS, compression, proxy
  headers, allowed hosts, and static files natively, so they do not count as
  Python middleware. A root app with only those settings serves its mounts on
  the native path. RSGI apps then receive the server's native protocol object;
  under root Python middleware they receive a Python object with the same
  methods.

The server can register a mounted app's routes directly in the native
router when the prefix is isolated. If a parent route can match under the
prefix, a sibling mount overlaps it, or a converter must validate a segment,
the mount dispatcher handles the request. For example, a mount at
`/tenants/{id:int}` accepts `/tenants/42` and skips `/tenants/abc`.

A parent route wins for the methods it serves. If the parent defines
`GET /admin`, a child mounted at `/admin` can still handle `POST /`.

### Override mounts at launch

`vtb run --mount PREFIX=MODULE:ATTR[@PROTOCOL]` and `[tool.vertebra.mounts]`
in `pyproject.toml` add mounts without code changes. An entry replaces the
app's own mount at the same prefix and keeps its position; an entry for a new
prefix is added after the app's mounts. A `--mount` flag replaces a
`pyproject.toml` entry at the same prefix.

```toml
[tool.vertebra.mounts]
"/legacy" = "legacy.wsgi:application@wsgi"
"/api" = { target = "service.asgi:app", protocol = "asgi" }
```

```bash
vtb run app:app --mount /api=service.asgi:app_v2@asgi
```

When two top-level mounts at `/` serve WebSockets, upgrades go to the last
one, as HTTP requests do. When an ASGI or RSGI app inside a mounted `Vertebra`
app also serves WebSockets at `/` beside another `/` mount, the server fails to
start with an error that names both apps.

### Streamed responses

A handler streams its response by returning `(status, headers, body)` with an
iterable or async iterable body. When an async iterable body has a non-empty
`trailers` attribute once iteration ends, the server sends those pairs as
trailer fields after the last chunk. Whether the client receives them depends
on the protocol:

- **HTTP/2 and HTTP/3**: Clients always receive them. Cleartext HTTP/2 (h2c)
  needs `VERTEBRA_H2C=1`; without it, cleartext connections speak HTTP/1.1.
- **HTTP/1.1**: Clients receive them only when the request carries
  `TE: trailers` and the response names each field in a `Trailer` header. The
  response must also stay chunked, so do not set `Content-Length`. Otherwise
  the response ends without trailers.

The same rules apply to trailers an ASGI app sends.

```python
import hashlib
from collections.abc import AsyncIterator

from vertebra import get


class Checksummed:
    def __init__(self, chunks: list[bytes]) -> None:
        self.chunks = chunks
        self.trailers: list[tuple[bytes, bytes]] = []

    async def __aiter__(self) -> AsyncIterator[bytes]:
        digest = hashlib.sha256()
        for chunk in self.chunks:
            digest.update(chunk)
            yield chunk
        self.trailers = [(b"x-checksum", digest.hexdigest().encode())]


@get("/export")
async def export() -> tuple[int, list[tuple[str, str]], Checksummed]:
    headers = [("content-type", "text/csv"), ("trailer", "x-checksum")]
    return 200, headers, Checksummed([b"a,", b"b"])
```

CORS and compression that run as Python middleware, such as a mounted app's
own settings, keep streamed responses streaming. Compression leaves streamed
bodies uncompressed.

## Diagnostic Z-Pages & Graceful Drain

Register `ZPagesPlugin` on `Vertebra(plugins=[...])` to configure `ZPagesRegistry` (`/healthz`, `/statusz`, `/varz`, `/rpcz`, `/brokerz`, `/taskz`) and `LameDuckController` for graceful connection draining during rollouts. HTTP workers and `vtb run --worker-only` automatically adopt the plugin's registry and lame-duck controller from `app.state`, track per-route RPC counts on `/rpcz`, and attach `BrokerPlugin` metrics on `/brokerz` regardless of plugin registration order:

```python
from vertebra.di import TypeDependency
from vertebra import Vertebra, get
from vertebra.server.platform import (
    LameDuckController,
    ZPagesConfig,
    ZPagesPlugin,
    ZPagesRegistry,
)


@get("/orders")
async def list_orders(
    zpages: TypeDependency[ZPagesRegistry],
    lame_duck: TypeDependency[LameDuckController],
) -> dict[str, bool | int]:
    zpages.set_var("orders_last_batch", 1)
    return {"draining": lame_duck.is_draining, "count": 1}


app = Vertebra(
    route_handlers=[list_orders],
    plugins=[
        ZPagesPlugin(
            ZPagesConfig(
                service_name="orders-api",
                drain_grace_seconds=10.0,
                vars={"version": "1.0.0"},
            )
        ),
    ],
)
```

`/rpcz` keys each entry by method and route template, such as `GET /users/{uid:int}`, so every URL of a route counts under one key. Requests that match no route share the `unmatched` key.

Calling `lame_duck.enter_lame_duck()` on `SIGTERM` makes `/healthz` return 503 immediately so load balancers stop sending new traffic while in-flight requests drain. Pass `ZPagesConfig(mount_routes=True)` when embedding diagnostic routes directly onto the application router for in-process testing or ASGI mounts.

### Enabling HTTP Z-Pages on vtb run

HTTP Z-Pages are disabled by default so user routes stay untouched. Enable them with `--zpages` or `VERTEBRA_ZPAGES_ENABLED=1`:

```bash
vtb run app:app --zpages
vtb run app:app --host 0.0.0.0 --zpages --zpages-token "<token>"
```

- **Configuration**: Enable with `--zpages` or `VERTEBRA_ZPAGES_ENABLED=1`. Set a Bearer token with `--zpages-token` or `VERTEBRA_ZPAGES_TOKEN`.
- **Paths and methods**: Serves `/taskz`, `/statusz`, `/varz`, `/rpcz`, `/brokerz`, and `/debug/zpages/{tasks,broker}` on GET and HEAD. Other methods return 405 Method Not Allowed. Health probes stay on `/healthz` and `/readyz`.
- **Authorization**: When a token is set, requests must send an `Authorization: Bearer <token>` header. Without a token, loopback binds (127.0.0.1, ::1) are allowed and non-loopback binds fail closed with 401 Unauthorized.
- **Topologies**: Embedded mode shares one registry across worker threads. Shared-memory mode accepts `?worker=<id>` to inspect a single worker or aggregates all healthy workers.

## Event Loops & Task Diagnostics

Pick the event-loop backend with `--loop` or `VERTEBRA_LOOP` (auto, uvloop, winloop, rloop, zuvloop, or asyncio). Eager task execution is enabled on every backend.

Register an `EventLoopPool` with `ZPagesRegistry` to list active tasks on `/taskz`:

```python
from vertebra.server.loops import EventLoopPool
from vertebra.server.platform import ZPagesRegistry

pool = EventLoopPool(size=2)
zpages = ZPagesRegistry(service_name="orders-api")
zpages.register_loop_pool("http", pool)

status, body = zpages.handle_zpage("/taskz")
```

Each task entry reports its name, shard, coroutine, and call graph (using `asyncio.capture_call_graph` on Python 3.14+ and stack frames on Python 3.12–3.13). Queue workers register their loop pool automatically, and `vtb run --worker-only` serves `/taskz` on its probe port.

Set `VERTEBRA_LOOP_TELEMETRY=1` to sample loop scheduling lag and active task counts. Configure the sampling period in seconds with `VERTEBRA_LOOP_TELEMETRY_INTERVAL` (default `1.0`). Samples appear under `loop_telemetry` in `/varz` and export to OpenTelemetry when `[opentelemetry]` is installed. See the [telemetry reference](../reference/telemetry.md).

## ASGI Mount Timeouts

Buffered ASGI mounts time out after 30 seconds by default. Set `VERTEBRA_ASGI_BATCH_TIMEOUT` to another number of seconds, or to 0 or none to disable the limit. Timed-out requests return 504 Gateway Timeout and cancel the handler task. Streaming responses use a separate path and are unaffected.

## Free-Threaded Python & GIL Auditing

On free-threaded Python builds, `--topology embedded` runs multiple worker threads in parallel inside a single process.

Use `GilAuditReport` or set `VERTEBRA_STRICT_FREE_THREADING=1` to verify that imported C extensions do not re-enable the GIL at runtime:

```python
from vertebra.server.gil_audit import GilAuditReport, is_free_threaded

report = GilAuditReport.capture()
print(f"Free-threaded interpreter: {is_free_threaded()}")
```
