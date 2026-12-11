# Server & Workers

Vertebra connects its HTTP server and transport layer to Python handlers, background queue workers, and ASGI, RSGI, and WSGI applications. See the [Server API Reference](../reference/server.md) for class and method signatures.

<!-- logos:protocols -->
<div class="vtb-logo-grid">
  <a class="vtb-logo-card" href="#multi-protocol-adapters"><img src="../../assets/logos/protocols/http1.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">HTTP/1.1</span><span class="vtb-logo-card__meta">streaming responses</span></span></a>
  <a class="vtb-logo-card" href="#multi-protocol-adapters"><img src="../../assets/logos/protocols/http2.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">HTTP/2</span><span class="vtb-logo-card__meta">streaming responses</span></span></a>
  <a class="vtb-logo-card" href="#multi-protocol-adapters"><img src="../../assets/logos/protocols/http3.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">HTTP/3</span><span class="vtb-logo-card__meta">QUIC</span></span></a>
  <a class="vtb-logo-card" href="../../getting-started/configuration/#tls-profile"><img src="../../assets/logos/protocols/tls.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">TLS</span><span class="vtb-logo-card__meta">TLS profiles</span></span></a>
  <a class="vtb-logo-card" href="../queues-and-realtime/#livestate-pubsub-channels"><img src="../../assets/logos/protocols/websocket.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">WebSocket</span><span class="vtb-logo-card__meta">ASGI and RSGI</span></span></a>
  <a class="vtb-logo-card" href="../agent-protocols/#agent-streams-on-the-ingress-sse-hub"><img src="../../assets/logos/protocols/sse.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">SSE</span><span class="vtb-logo-card__meta">server-sent events</span></span></a>
  <a class="vtb-logo-card" href="../extensions/#grpc-services"><img src="../../assets/logos/protocols/grpc.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">gRPC</span><span class="vtb-logo-card__meta">native routes</span></span></a>
  <a class="vtb-logo-card" href="../agent-protocols/"><img src="../../assets/logos/protocols/mcp.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">MCP</span><span class="vtb-logo-card__meta">tools and resources</span></span></a>
  <a class="vtb-logo-card" href="../a2a-and-workflows/#agent-to-agent-protocol"><img src="../../assets/logos/protocols/a2a.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">A2A</span><span class="vtb-logo-card__meta">agent-to-agent</span></span></a>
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

## Worker Lanes & Task Runners

To keep CPU-heavy or blocking I/O work from stalling fast routes, Vertebra isolates execution into four lanes:

| Lane | Purpose | How It Runs |
| --- | --- | --- |
| `fast` | Sync, non-blocking handlers such as cached lookups | Directly on the worker poll thread |
| `async` | Async handlers, SSE streams, and WebSockets | Managed event-loop pool |
| `cpu` | Compute-heavy handlers and background CPU tasks | Bounded CPU worker pool |
| `blocking` | Sync file or network I/O and WSGI apps | Dedicated thread pool |

For background queue workers, configure `QueuePlugin` on your `Vertebra` app (or pass a `QueueService` target directly). Workers process configured `io`, `cpu`, and `agent` lanes until shutdown:

```bash
vtb workers run app:app --queues io,cpu,agent --concurrency 8
vtb run app:app --worker-only --host 0.0.0.0 --port 8080
```

With `--worker-only`, Vertebra skips the HTTP ingress server and serves health probes (`/healthz`, `/readyz`, `/startupz`) alongside the queue worker. If an app startup hook, ASGI lifespan, or RSGI init hook fails at startup, the worker exits with code 78 instead of serving broken mounts.

## Multi-Protocol Adapters

Alongside native `Vertebra` routes and streaming iterables, the server runs standard Python web applications directly:

- **ASGI 3.0**: Runs Litestar, FastAPI, and Starlette apps with startup/shutdown lifespans, SSE, WebSockets, file responses, and progressive HTTP/1.1 and HTTP/2 streaming. Live mounts flush response headers on the first non-final chunk and terminate cleanly if a stream raises mid-response.
- **RSGI 1.6**: Runs RSGI HTTP (including streaming responses) and WebSocket apps directly. A WebSocket upgrade on a path covered by an RSGI mount reaches that mount's RSGI WebSocket protocol (`accept`, `receive`, `send_bytes`, `send_str`, `close`); `close(status)` before `accept()` rejects the upgrade with that HTTP status (`403` by default). RSGI's `accept()` has no subprotocol argument, so RSGI WebSocket apps cannot negotiate a subprotocol; mount the app as ASGI when it needs one.
- **WSGI**: Runs synchronous Flask and Django applications inside the blocking thread pool. WSGI mounts never serve WebSockets: an upgrade on a path whose longest covering mount is WSGI gets `404` rather than reaching a shorter ASGI or RSGI mount.

<!-- logos:frameworks -->
<div class="vtb-logo-grid">
  <a class="vtb-logo-card" href="../extensions/#litestar-integration"><img src="../../assets/logos/frameworks/litestar.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Litestar</span><span class="vtb-logo-card__meta">ASGI</span></span></a>
  <a class="vtb-logo-card" href="#multi-protocol-adapters"><img src="../../assets/logos/frameworks/fastapi.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">FastAPI</span><span class="vtb-logo-card__meta">ASGI</span></span></a>
  <a class="vtb-logo-card" href="#multi-protocol-adapters"><img src="../../assets/logos/frameworks/starlette.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Starlette</span><span class="vtb-logo-card__meta">ASGI</span></span></a>
  <a class="vtb-logo-card" href="#multi-protocol-adapters"><img src="../../assets/logos/frameworks/flask.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Flask</span><span class="vtb-logo-card__meta">WSGI</span></span></a>
  <a class="vtb-logo-card" href="../extensions/#django-integration"><img src="../../assets/logos/frameworks/django.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Django</span><span class="vtb-logo-card__meta">WSGI · ASGI</span></span></a>
</div>
<!-- /logos:frameworks -->

```python
from vertebra.server._asgi import AsgiLifespan, AsgiRunner
from vertebra.server._wsgi import WsgiAdapter

asgi_runner = AsgiRunner(app=my_asgi_app)
wsgi_adapter = WsgiAdapter(app=my_wsgi_app)
```

## Diagnostic Z-Pages & Graceful Drain

Register `ZPagesPlugin` on `Vertebra(plugins=[...])` to configure `ZPagesRegistry` (`/healthz`, `/statusz`, `/varz`, `/rpcz`, `/brokerz`, `/taskz`) and `LameDuckController` for graceful connection draining during rollouts. HTTP workers and `vtb workers run` automatically adopt the plugin's registry and lame-duck controller from `app.state`, track per-route RPC counts on `/rpcz`, and attach `BrokerPlugin` metrics on `/brokerz` regardless of plugin registration order:

```python
from vertebra import TypeDependency, Vertebra, get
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
from vertebra.server._loops import EventLoopPool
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
from vertebra.server._gil_audit import GilAuditReport, is_free_threaded

report = GilAuditReport.capture()
print(f"Free-threaded interpreter: {is_free_threaded()}")
```
