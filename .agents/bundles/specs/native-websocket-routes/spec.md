---
type: Spec
flow_id: native-websocket-routes
title: Native WebSocket Routes and In-Process Ingress Realtime Tests
description: Add first-class native WebSocket route handlers with DI, guards, origin and connect-token security, codegen, AsyncAPI, and test-client support, then let the test clients drive LiveState sockets through the ingress realtime path in process.
status: stable
state: active
planning_quality: standard
planning_degraded_reason: null
has_chapters: true
chapters: [ch01-native-routes, ch02-ingress-test-mode]
current_chapter: ch02-ingress-test-mode
last_reviewed_chapter: null
current_task: null
plan_revision: 3
plan_commit: fca54f3a7
last_verified_checkpoint: null
last_reviewed_commit: null
generated: { by: flow/0.40.0, at: 2026-12-11T00:00:00Z }
verified: []
sources:
  - id: ws-bridge
    resource: repo:src/py/vertebra/server/_asgi/_ws_bridge.py::AsgiWebSocketRegistry
    title: "Worker bridge from ingress WebSocket operations to ASGI targets"
  - id: worker
    resource: repo:src/py/vertebra/server/worker.py::Worker
    title: "Worker WebSocket registry construction, batch fast paths, and shutdown drain"
  - id: asgi-ws-ingress
    resource: repo:src/rs/vertebra-http/src/asgi_ws.rs
    title: "Rust forwarding of WebSocket upgrades to the worker"
  - id: upgrade-intercept
    resource: repo:src/rs/vertebra-http/src/response.rs
    title: "Upgrade interception order: realtime mounts, pub/sub sockets, blocked prefixes, worker bridge"
  - id: route-table
    resource: repo:src/rs/vertebra-http/src/main.rs
    title: "Rust route table built from Vertebra.handler_index"
  - id: router
    resource: repo:src/py/vertebra/framework/_router.py::Route
    title: "Route struct and module-level route decorators"
  - id: args
    resource: repo:src/py/vertebra/server/_args.py
    title: "Handler parameter plans and DI seed matching"
  - id: ws-security
    resource: repo:src/py/vertebra/framework/security/websocket.py
    title: "WebSocketSecurityConfig, connect-token service, handshake extraction"
  - id: security-plugin
    resource: repo:src/py/vertebra/framework/security/plugin.py::SecurityPlugin
    title: "Route security plans, route lookup fallback, and SecurityContext provider"
  - id: codegen
    resource: repo:src/py/vertebra/build/codegen/_metadata.py::RouteCollector
    title: "Route metadata collection for TypeScript and AsyncAPI codegen"
  - id: asyncapi
    resource: repo:src/py/vertebra/framework/asyncapi.py::AsyncAPIPlugin
    title: "AsyncAPI channel discovery from WS and WEBSOCKET routes"
  - id: test-client
    resource: repo:src/py/vertebra/testing/_client.py
    title: "In-process test clients and websocket_connect target resolution"
  - id: live-mount
    resource: repo:src/py/vertebra/framework/realtime_auth.py::LiveStateTicketMount
    title: "LiveState ticket mount, ingress grants, and room publication"
  - id: realtime-worker
    resource: repo:src/py/vertebra/server/_realtime.py::RealtimeConnections
    title: "Worker side of ingress realtime operations"
  - id: realtime-ingress
    resource: repo:src/rs/vertebra-http/src/realtime.rs
    title: "Ingress realtime admission, grant table, operations, and connection loop"
  - id: pubsub
    resource: repo:src/rs/vertebra-http/src/pubsub.rs
    title: "Broadcast capacity for room topics"
tags: [websocket, routing, security, testing, live-state, asyncapi]
---

<!-- truth: start -->
- The Rust ingress claims ingress LiveState prefixes, `/__vertebra/ws/`, and `ws_mounts` paths first; those upgrades never reach Python. Every other upgrade goes to the worker under the reserved WebSocket handler ID, before route matching. [^upgrade-intercept] [^asgi-ws-ingress]
- Native WebSocket dispatch therefore needs no Rust routing change. The worker bridge and the test client both call `WebSocketRouter.from_app(root).match(path)` before mount resolution. [^ws-bridge] [^test-client]
- The plan makes one behaviour-preserving Rust extraction: `admit_upgrade(...)` leaves `handle_realtime_upgrade`, so production and the shared-vector test call the same function. [^realtime-ingress]
- Rust builds its HTTP route table from `Vertebra.handler_index`. WebSocket routes live in `Vertebra.websocket_routes` and never enter `handler_index`, `_handlers`, or `routes`. [^route-table]
- A `Route` with method `WEBSOCKET` or `WS` carries `WebSocketRouteOptions`. Routes built without options get the defaults, and `WS` normalizes to `WEBSOCKET`. [^router]
- A route is served only when its handler is async and declares Vertebra's `WebSocket` (identity check, `X | None` unwrapped). Other `WEBSOCKET` routes stay declarations for codegen and AsyncAPI. [^codegen] [^asyncapi]
- `WebSocket` and `WebSocketConnectAuthorization` become seed types with providers registered once on the app registry. Handlers take them bare; providers take them through `TypeDependency`, because provider parameters match only seed providers. [^args]
- `SecurityPlugin.receive_route` stores each route's plan by handler ID, and `_route_for_request` falls back to that map. WebSocket routes get policies from the existing `receive_route` call. [^security-plugin]
- Origin and guard denials answer with an HTTP status before accept. Under `ws_security`, every handshake failure, origin included, accepts and then closes with `close_codes`, like the existing ASGI security close. [^ws-security] [^ws-bridge]
- The worker builds the router once at startup and compiles every handler then. A conflict raises `WorkerStartupError` and unwinds lifespans. All native sessions run on the primary loop. [^worker]
- ch02 adds `realtime_transport="ingress"` to the test clients. LiveState sockets then run the production worker half (`RealtimeConnections`, grant binding, operation replies) behind a Python port of the Rust admission rules. [^realtime-worker] [^live-mount]
- A socket's send queue holds 64 frames. While it is full the connection stops reading its room, and a subscriber that falls more than 1024 messages behind, the broadcast capacity, lags and closes `1013`. [^pubsub]
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

A WebSocket endpoint needs a mounted ASGI or RSGI app. That app loses Vertebra's DI, guards, `SecurityPlugin` policies, typed path parameters, codegen, and AsyncAPI discovery. LiveState app tests run the ASGI fallback, so they never exercise ingress grants, admission, or ingress close codes.

Objectives:

- **Native routes (ch01)**: `@app.websocket(path)`, module-level `websocket(path)` for `Router` and `Controller`, and a `WebSocket` connection object. Routes get DI, path params, guards, origin checks, connect tokens, codegen, AsyncAPI channels, and test-client support.
- **Ingress test mode (ch02)**: `SyncTestClient(app, realtime_transport="ingress")` and the async twin drive LiveState sockets through ingress grants, admission, operations, close codes, and room fan-out in process.

### 1.2 Upstream Execution Baseline

| Fact | Evidence |
| --- | --- |
| Upgrade interception runs before CORS, OpenAPI, and route dispatch | `try_intercept_upgrade` in `response.rs` |
| Order: realtime mount match, then `/__vertebra/ws/` and `ws_mounts` (served, or 404 for private or disabled topics), then the worker bridge | `try_intercept_upgrade`, `is_blocked_ws_mount_path` |
| The bridge, not Rust, answers 404 for paths whose longest covering mount is WSGI | `AsgiWebSocketRegistry` `blocked_prefixes` |
| The worker bridge exists on every worker | `Worker._build_asgi_websocket_registry` |
| The bridge advertises `websocket.http.response`; a pre-accept close becomes HTTP 403 | `AsgiWebSocketRegistry` |
| Connect-token failures under ASGI `ws_security` accept, then close with a code | `AsgiWebSocketRegistry._emit_security_close` |
| App raising before accept gives HTTP 500; after accept gives close `1011` | `AsgiWebSocketRegistry._drive_app` |
| Shutdown runs `close_all(1001)`, then cancels sessions after 2 s | `Worker` shutdown |
| Rust waits 10 s for accept (`OPEN_TIMEOUT`) and 30 s per forwarded frame (`FRAME_TIMEOUT`) | `asgi_ws.rs` |
| Each ingress WebSocket operation is dispatched as a one-request batch on every backend | `dispatch_ws_op` in `asgi_ws.rs` |
| `_match_seed_annotation` seeds only framework and registry seed types; per-request seeds hold `Request` and `Route` only | `_args.py` |
| `Route(method="WEBSOCKET"|"WS")` with message-shaped handlers feeds TypeScript codegen and AsyncAPI | `RouteCollector._from_websocket_handler`, `AsyncAPIPlugin._REALTIME_METHODS` |
| `SecurityPlugin._route_for_request` falls back to `_routes_by_handler_id`; native `Request` exposes no `app` attribute | `plugin.py`, `_vertebra.pyi` |
| The SecurityPlugin `SecurityContext` provider returns `request.state["_vertebra_security_context"]` when present | `SecurityPlugin._make_sync_context_provider` |
| `pubsub_publish` is a no-op without a bridge or SHM transport | `vertebra-py/src/broker.rs` |
| Room broadcast channels hold 1024 messages | `DEFAULT_BROADCAST_CAPACITY` in `pubsub.rs` |

### 1.3 Code Analysis & Interface Summary

| Area | Files | Chapter |
| --- | --- | --- |
| Connection object | new `framework/_websocket.py` | ch01 |
| Route model and registration | `framework/_router.py`, `framework/_app.py` | ch01 |
| DI request seeds | `server/_args.py` | ch01 |
| Router, adapter, origin, connect tokens | new `server/_websocket_routes.py`, `framework/security/websocket.py` | ch01 |
| Worker wiring | `server/_asgi/_ws_bridge.py`, `server/worker.py` | ch01 |
| Codegen, AsyncAPI, OpenAPI | `build/codegen/_metadata.py`, `framework/asyncapi.py`, `framework/openapi.py` | ch01 |
| Test client native routes | `testing/_client.py` | ch01 |
| Rust admission extraction | `vertebra-http/src/realtime.rs` | ch02 |
| LiveState sink seam | `framework/realtime_auth.py` | ch02 |
| Ingress harness and client mode | new `testing/_ingress_ops.py`, `testing/_ingress_admission.py`, `testing/_ingress.py`; `testing/_client.py` | ch02 |

### 1.4 Relevant OKF Knowledge Chapters & Skills

- `.agents/bundles/knowledge/domains/framework/routing-and-app.md`, `live-state.md`.
- `.agents/bundles/knowledge/domains/server/worker-and-protocols.md`.
- `.agents/bundles/knowledge/architecture/worker/asgi-and-wsgi-runners.md`.
- `.agents/bundles/knowledge/testing/polyglot-test-matrix.md`.
- `.agents/skills/python-framework/SKILL.md`, `.agents/skills/review-tests/SKILL.md`.

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Requirements

- **R1**: `Vertebra.websocket(path, ...)` and module-level `websocket(path, ...)` register async handlers as `Route(method="WEBSOCKET")`. `Router`, `Controller`, and `Vertebra(route_handlers=[...])` accept them.
- **R2**: WebSocket routes live in `Vertebra.websocket_routes`, never in `handler_index`, `_handlers`, or `routes`. `Route(method="WEBSOCKET"|"WS")` keeps working without options.
- **R3**: Handlers receive `WebSocket` and `WebSocketConnectAuthorization` by bare annotation, plus typed path, query, header, and cookie params and DI providers. App, router, controller, and route guards run before the handler.
- **R4**: Origin policy follows section 2.5.
- **R5**: Under `ws_security`, a consumed connect token seeds `SecurityContext` before guards run. The principal matches `Principal.from_jwt` and, with a `SecurityPlugin`, passes through its identity and authorization hooks. Tokens bind to the route's full mounted path.
- **R6**: `SecurityPlugin` policies apply to WebSocket handshakes, through `receive_route`.
- **R7**: The worker and the test client both call `WebSocketRouter.from_app(root).match(path)` before mount resolution, so a native route beats any covering mount.
- **R8**: A native route under an ingress-served LiveState prefix or `/__vertebra/ws/` fails at registration or startup.
- **R9**: The worker bridge serves native routes and drains them on shutdown. Reserved WebSocket IDs never reach batch fast paths.
- **R10**: `websocket_connect` on both test clients reaches native routes through the same adapter.
- **R11**: TypeScript codegen and AsyncAPI list WebSocket routes, using `receives`/`sends` when set. OpenAPI skips them.
- **R12**: `realtime_transport="ingress"` drives LiveState sockets through ported admission, real `RealtimeConnections` operations, ingress close codes, and room fan-out. `recheck_realtime_sockets()` runs one recheck pass.
- **R13**: Shared admission vectors pass against the Python port and the extracted Rust `admit_upgrade`.
- **R14**: Usage, reference, and knowledge docs describe both features.

### 2.2 Public API

The decorator. `Vertebra.websocket` and module-level `websocket` take the same keywords.

```python
def websocket(
    self,
    path: str,
    *,
    name: str | None = None,
    include_in_schema: bool = True,
    dependencies: DependencyInput = None,
    guards: Sequence[Callable[..., Any]] | None = None,
    tags: Sequence[str] = (),
    opt: Mapping[str, Any] | None = None,
    parameters: ParametersInput = None,
    type_encoders: TypeEncodersInput = None,
    auth: AuthenticationPolicy | None = None,
    subprotocols: Sequence[str] = (),
    allowed_origins: Sequence[str] | None = None,
    ws_security: WebSocketSecurityConfig | None = None,
    receives: Any = None,
    sends: Any = None,
) -> Callable[[Callable[..., Awaitable[None]]], Callable[..., Awaitable[None]]]:
    """Register an async WebSocket handler at ``path``."""
```

Route options, stored on the new `Route.websocket` field:

```python
class WebSocketRouteOptions(msgspec.Struct, frozen=True, kw_only=True):
    subprotocols: tuple[str, ...] = ()
    allowed_origins: tuple[str, ...] | None = None
    ws_security: WebSocketSecurityConfig | None = None
    receives: Any = None
    sends: Any = None
```

The connection object, exported from `vertebra.framework` and `vertebra`:

```python
class WebSocket:
    scope: Mapping[str, Any]
    request: Request
    path: str
    path_params: Mapping[str, Any]
    query_params: Mapping[str, str]
    headers: Headers
    cookies: Mapping[str, str]
    client: tuple[str, int] | None
    subprotocols: tuple[str, ...]
    accepted_subprotocol: str | None
    authorization: WebSocketConnectAuthorization | None
    state: dict[str, Any]
    connection_state: Literal["connecting", "connected", "closed"]

    async def accept(self, subprotocol: str | None = None, *, headers: Sequence[tuple[str, str]] = ()) -> None: ...
    async def receive_text(self) -> str: ...
    async def receive_bytes(self) -> bytes: ...
    async def receive_json(self) -> Any: ...
    def iter_text(self) -> AsyncIterator[str]: ...
    def iter_bytes(self) -> AsyncIterator[bytes]: ...
    def iter_json(self) -> AsyncIterator[Any]: ...
    async def send_text(self, data: str) -> None: ...
    async def send_bytes(self, data: bytes) -> None: ...
    async def send_json(self, data: Any) -> None: ...
    async def close(self, code: int = 1000, reason: str = "") -> None: ...
```

`subprotocols` omits both connect-token forms, `wsct.<id>.<secret>` and `<query_param>.wsct.<id>.<secret>`.

Example:

```python
app = Vertebra()


@app.websocket("/rooms/{room_id:int}", subprotocols=("chat.v1",), guards=[requires_role("member")])
async def room(socket: WebSocket, room_id: int, rooms: TypeDependency[RoomService]) -> None:
    await socket.accept()
    async for message in socket.iter_json():
        await socket.send_json(await rooms.handle(room_id, message))
```

Test-client additions from ch02 (both clients; the async method is awaitable):

```python
SyncTestClient(app, ..., realtime_transport: Literal["asgi", "ingress"] = "asgi")
SyncTestClient.recheck_realtime_sockets(self) -> int
```

### 2.3 Caller -> Interface -> Collaborator Map

| Caller | Interface | Collaborator |
| --- | --- | --- |
| Rust ingress | `WEBSOCKET_HANDLER_ID` open op | `Worker._handle_websocket_request` |
| `AsgiWebSocketRegistry._resolve_target` | `WebSocketRouter.match(path)` | Router built once by `Worker` |
| Test client `_prepare_websocket_target` | `WebSocketRouter.from_app(root).match(path)` | Then `resolve_websocket_mount` |
| Registry `_drive_app` and the test session | `WebSocketRouteApp(scope, receive, send)` | Precompiled `HandlerSpec.invoker` |
| `WebSocketRouteApp` | `extract_websocket_handshake(..., policy_fingerprint=...)` | `WebSocketSecurityConfig.connect_token_store` |
| `HandlerSpec` parameter plans | seed types `WebSocket`, `WebSocketConnectAuthorization` | Providers on the app registry reading `request.state` |
| `RouteCollector._collect_vertebra` | `(*app.routes, *app.websocket_routes)` | `_from_websocket_handler` |
| Test client, ingress mode | `IngressRealtimeApp` | `admit_upgrade` port, `RealtimeConnections.handle` |
| `LiveStateTicketMount` grants and `publish` | `IngressSink` | Native functions by default; harness in tests |

### 2.4 Handshake & Close Semantics

| Situation | Scope has `websocket.http.response` | Scope lacks it |
| --- | --- | --- |
| Origin rejected, no `ws_security` | HTTP 403 | close `4403` |
| Origin rejected under `ws_security` | accept, then close `close_codes.unauthorized` (default `4403`) | same |
| Guard or handler raises `HTTPException` before accept | HTTP status of the exception, with its headers | 401 -> `4401`, 403 -> `4403`, other 4xx -> `1008`, 5xx -> `1011` |
| Connect token missing or invalid | accept, then close `close_codes.unauthenticated` (default `4401`) | same |
| Token origin or route mismatch | accept, then close `close_codes.unauthorized` (default `4403`) | same |
| Token store, epoch, or revocation unavailable | accept, then close `close_codes.verification_unavailable` (default `1013`) | same |
| Handler returns without accepting | HTTP 403 | close `1000` |
| Handler raises `WebSocketException(code)` before accept | HTTP 403 | close `code` |
| Handler raises another exception before accept | HTTP 500, logged by the bridge | close `1011` |
| `WebSocketException(code, reason)` after accept | close `code`, `reason`; not logged | same |
| `HTTPException` after accept | close `1008` (4xx) or `1011` (5xx) | same |
| Another exception after accept | close `1011`, logged | same |
| Handler returns after accept without closing | close `1000` | same |
| Client closes | `receive_*` raises `WebSocketDisconnect(code, reason)` | same |
| `receive_text` gets bytes, or `receive_bytes` gets text | `WebSocketException(1003)` | same |
| `receive_json` gets invalid JSON | `WebSocketException(1007)` | same |
| Worker shutdown | `close_all(1001)`; `receive_*` raises `WebSocketDisconnect(1001)`; cancel after 2 s | same |

HTTP denials add `cache-control: no-store`. Route-level `exception_handlers` never apply to WebSocket routes.

`raise_server_exceptions` keeps its test-client meaning. With `True`, an unexpected handler exception propagates out of the test session. With `False`, the client reports what the server sends: HTTP 500 before accept, close `1011` after.

### 2.5 Origin Policy

| Route options | Rule |
| --- | --- |
| `ws_security` set | `extract_websocket_handshake` enforces its allowlists and requires `Origin` |
| `allowed_origins` set | A present `Origin` must equal one entry byte for byte; a missing `Origin` passes |
| Neither | A present `Origin` must match the request host and port; a missing `Origin` passes |
| Any | Two or more `Origin` headers fail |

Host and port comparison never compares the raw scheme:

- The origin normalizes to `host[:port]`, dropping the port when it is the default for the origin's scheme.
- The `Host` header drops `:80` or `:443` when that port is the default for the effective request scheme.
- The effective scheme is `scope["scheme"]`, and the effective host is the `Host` header, both after trusted proxy headers are applied. The ingress applies them (`CompiledProxyHeaders::apply`) before the upgrade reaches the worker, and the test clients apply the same hop-aware resolution in process; the origin check itself never reads forwarded headers.
- When the public origin differs from what the proxy forwards, set `allowed_origins`.
- Hosts compare case-insensitively.

### 2.6 Edge-Case & Failure-Mode Matrix

| Case | Expected behavior | Task |
| --- | --- | --- |
| `@app.websocket` with a sync handler or no `WebSocket` parameter | `TypeError` at registration | ch01:t02 |
| `Route(method="WS", handler=sync_fn)` without options | Accepted, normalized, declaration only | ch01:t02 |
| Same WebSocket path twice on one app | `ImproperConfigurationError` at registration | ch01:t03 |
| WebSocket route name equals an HTTP route name | `RouteNameCollisionError` | ch01:t03 |
| Path under `/__vertebra/ws/` | `ValueError` at registration | ch01:t02 |
| `ws_security.refresh_interval` or `snapshot_refresher` set | `ImproperConfigurationError` at registration | ch01:t02 |
| `ws_security` without `connect_token_store` | `ImproperConfigurationError` at registration | ch01:t02 |
| `socket: WebSocket` on an HTTP route | `DIRegistrationError` at compile time: worker start or test-client entry | ch01:t05 |
| Provider with a bare `WebSocket` parameter | `MissingProviderError`; use `TypeDependency[WebSocket]` | ch01:t05 |
| HTTP handler reaches `WebSocket` through a provider chain | `ImproperConfigurationError` at request time | ch01:t05 |
| App `dependency_scopes` without `"request"` | `ImproperConfigurationError` at the first WebSocket registration | ch01:t05 |
| Typed path param does not coerce | Not a native match; mounts resolve next, else 404 | ch01:t06 |
| Native route under an ingress-served LiveState prefix | `WorkerStartupError` (`phase="websocket"`) with lifespan unwind; `ImproperConfigurationError` at test-client entry | ch01:t06, t11, t13 |
| Handler fails to compile | Same as above | ch01:t06, t11 |
| `accept(subprotocol=x)` where the client did not offer `x` | `ValueError` | ch01:t01 |
| `accept()` with route `subprotocols` set | First server-order protocol the client offered, else none | ch01:t01 |
| Token rides in `Sec-WebSocket-Protocol` | Route needs an app subprotocol the client also offers; browsers fail a handshake that selects none | ch01:t09 docs |
| Native route and an ASGI mount at one path | Native route serves WebSockets; the mount keeps HTTP | ch01:t10, t11, t13 |
| Native route under a WSGI prefix | Native route serves; the bridge's WSGI block applies only after native matching | ch01:t10 |
| Native route on a `ws_mounts` path | Rust serves the pub/sub socket; the route is unreachable, and the docs say so | docs |
| Native route on a nested `Vertebra` mount | Served only if the ch01:t11 Worker probe passes; see ch01 spec | ch01:t06, t11 |
| `required()` default policy, no credentials | HTTP 401 before the handler runs | ch01:t09 |
| Reserved WebSocket or realtime operation | Arrives as a one-request batch; the `batch_len == 1` check routes it to `_handle_reserved_request` ahead of the single-root drivers | ch01:t12 |
| Handler slower than 10 s to accept | Rust answers 504; the handler's next receive raises `WebSocketDisconnect` | docs |
| Handler stops reading; client keeps sending | Bridge queues 64 frames; the next frame op waits; after 30 s Rust stops forwarding and ends the connection | docs |
| Handler sends faster than the client reads | `send_*` awaits once 64 messages are queued | ch01:t01 |
| Client message above `ws_config` max size | Rust closes `1009` | docs |
| Ingress mode, test stops reading: 64 unread frames, then 1025 buffered room messages | Queued frames, then close `1013` | ch02:t07 |
| Ingress mode, `extensions={}` | `ValueError` with `raise_server_exceptions=True`, otherwise close `1011`; ingress denies with HTTP status only | ch02:t06, ch02:t08 |

### 2.7 Decisions

| Decision | Choice |
| --- | --- |
| Denial style | Hybrid (section 2.4): HTTP status for origin and guards, accept-then-close for connect tokens |
| Default origin policy | Section 2.5 |
| Connect token and `SecurityPlugin` | A consumed token satisfies `required()` and feeds `requires_*` guards. The principal is built like `Principal.from_jwt`, then passes through the plugin's `identity_resolver` and `authorization_resolver`, or its `security_context_provider`, before it is cached; a rejection closes with `close_codes.unauthorized`. Restrictions are mapped and the plan's `policy_fingerprint` is passed |
| Connect-token route name | The full mounted path (mount prefix joined with the route template), unique across the application tree; `WebSocketRouter.from_app` rejects duplicates |
| `refresh_interval` and `snapshot_refresher` | Fail at registration on native routes |
| HTTP hooks | `middleware`, `exception_handlers`, `before_send`, and `after_exception` do not apply; docs say so |
| Ingress fidelity | Python port pinned by shared vectors, plus one behaviour-preserving Rust extraction |
| Default `realtime_transport` | `"asgi"` |
| Nested `Vertebra` mounts | Root-app routes are the guaranteed scope; nested support depends on the ch01:t11 probe |
| Delivery | Two stacked PRs on top of the test-client PR: ch01, then ch02 |
| Legacy `WEBSOCKET` routes | Default options. A direct `Route(...)` is served when its async handler declares Vertebra's `WebSocket`, compared by identity after unwrapping `X \| None`; Starlette and Litestar annotations stay declarations. Served routes take precedence over mounts |
| DI for the connection | Providers registered once on the app registry; WebSocket-only use enforced by `bound_route.method` at compile time; providers use `TypeDependency[WebSocket]` |
| Rust test command | `cargo test -p vertebra-http --no-default-features --lib` builds cold in about 40 s; the timed `realtime::tests` run takes 0.23 s, so ch02 runs it as written |

### 2.8 Alternatives Considered

| Option | Depth / locality / adapters | Decision |
| --- | --- | --- |
| **A1. `WebSocketRouteApp` ASGI adapter resolved first by the bridge and the test client** | One adapter in the RSGI pattern; reuses bridge queues, handshake futures, close mapping, and shutdown drain | Adopt |
| A2. Register WebSocket routes in the Rust route table | Rust intercepts upgrades before routing; a custom method leaks into `Allow` headers | Reject |
| A3. Run handlers outside `compile_handler_spec` | Duplicates guards, DI, and parameter compilation | Reject |
| **B1. Python port of admission plus extracted Rust `admit_upgrade`, one vector file** | Real worker half; the vectors run against the production Rust function | Adopt |
| B2. Move admission into `vertebra-core` and expose it through `vertebra-py` | About 350 to 450 Rust LOC across three crates and the stub; needs `make dev` | Reject |
| B3. Live-server fixture | Out of process, needs the built binary, about 1 s per module | Reject |

### 2.9 Non-Goals / Out-of-Scope

- Rust changes to routing, forwarding, or realtime behaviour.
- Periodic re-validation on native WebSocket routes.
- HTTP hooks and `SecurityPlugin` response hooks on WebSocket handshakes.
- Per-route message size limits.
- Litestar converter support for `@websocket` handlers.
- `vtb inspect routes` output for WebSocket routes.
- Ingress mode for non-LiveState WebSocket targets.
- Delivery of publications from code that calls `pubsub_publish` directly in ingress test mode.

### 2.10 Failure Modes / Invariants

- `handler_index`, `_handlers`, and `routes` never contain `WEBSOCKET` routes.
- One `WebSocketRouteApp` serves the worker and the test client.
- `WebSocketRouter.from_app` collects routes, checks conflicts, and compiles every handler; nothing compiles lazily.
- The adapter maps `HTTPException`, `WebSocketException`, and connect-token results; other exceptions propagate.
- Rust `admit_upgrade` changes no observable behaviour of `handle_realtime_upgrade`.
- Tests use `@pytest.mark.anyio`, no wall-clock sleeps, no mocks of the system under test, and no `__all__` or version snapshots.
- No inline `#` comments in Python, Google-style docstrings, PEP 604/695 types, and no `from __future__ import annotations` in new modules.

## 3. Documentation & OKF Knowledge Plan

[9/9 files documented]

- [x] `docs/usage/routing-and-handlers.md` — "WebSocket routes" (ch01:t16).
- [x] `docs/usage/testing.md` — native routes in "Testing WebSocket Endpoints" (ch01:t16); "Testing LiveState through the ingress path" (ch02:t09).
- [x] `docs/usage/litestar-migration.md` — porting WebSocket handlers (ch01:t16).
- [x] `docs/usage/queues-and-realtime.md` — link to the ingress test mode (ch02:t09).
- [x] `docs/reference/vertebra.md` — `WebSocket`, `WebSocketRouteOptions`, `websocket` (ch01:t17).
- [x] `.agents/bundles/knowledge/domains/framework/routing-and-app.md` (ch01:t18).
- [x] `.agents/bundles/knowledge/architecture/worker/asgi-and-wsgi-runners.md` (ch01:t18).
- [x] `.agents/bundles/knowledge/domains/server/worker-and-protocols.md` (ch01:t18).
- [x] `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` and `domains/framework/live-state.md` (ch02:t10).

Changelog text, for the changelog owner:

- Native WebSocket routes. `@app.websocket(path)` and the module-level `websocket` decorator register async handlers that receive a `WebSocket` connection, with path parameters, dependency injection, guards, origin checks, and single-use connect tokens. A native WebSocket route takes precedence over a mounted ASGI or RSGI app at the same path. This includes a `Route(method="WEBSOCKET")` whose async handler declares Vertebra's `WebSocket`.
- WebSocket routes are listed in `app.websocket_routes` instead of `app.routes`. The welcome page no longer lists them, the test router answers 404 instead of 405 for HTTP requests to WebSocket-only paths, and they are not served when `VERTEBRA_NATIVE=0`.
- WebSocket routes appear in generated TypeScript route maps and as AsyncAPI channels, with message types from `receives` and `sends`.
- `SecurityPlugin` authentication policies apply to WebSocket handshakes, and a consumed connect token satisfies them.
- `SyncTestClient` and `AsyncTestClient` open sessions on native WebSocket routes.
- `realtime_transport="ingress"` on the test clients runs LiveState sockets through the same ticket grants, admission checks, close codes, and room fan-out as the Vertebra server. `recheck_realtime_sockets()` triggers an authorization recheck on demand.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| R1 | `native-websocket-routes:ch01:t02`, `native-websocket-routes:ch01:t03`, `native-websocket-routes:ch01:t15` |
| R2 | `native-websocket-routes:ch01:t02`, `native-websocket-routes:ch01:t03` |
| R3 | `native-websocket-routes:ch01:t01`, `native-websocket-routes:ch01:t05`, `native-websocket-routes:ch01:t07` |
| R4 | `native-websocket-routes:ch01:t08` |
| R5 | `native-websocket-routes:ch01:t05`, `native-websocket-routes:ch01:t09` |
| R6 | `native-websocket-routes:ch01:t03`, `native-websocket-routes:ch01:t09`, `native-websocket-routes:ch01:t19` |
| R7 | `native-websocket-routes:ch01:t10`, `native-websocket-routes:ch01:t11`, `native-websocket-routes:ch01:t13` |
| R8 | `native-websocket-routes:ch01:t02`, `native-websocket-routes:ch01:t06` |
| R9 | `native-websocket-routes:ch01:t10`, `native-websocket-routes:ch01:t11`, `native-websocket-routes:ch01:t12` |
| R10 | `native-websocket-routes:ch01:t13` |
| R11 | `native-websocket-routes:ch01:t04`, `native-websocket-routes:ch01:t14` |
| R12 | `native-websocket-routes:ch02:t02` to `native-websocket-routes:ch02:t08` |
| R13 | `native-websocket-routes:ch02:t01`, `native-websocket-routes:ch02:t04`, `native-websocket-routes:ch02:t05` |
| R14 | `native-websocket-routes:ch01:t16` to `native-websocket-routes:ch01:t18`, `native-websocket-routes:ch02:t09`, `native-websocket-routes:ch02:t10` |

## 5. Implementation Plan

- [x] [ff02dbd7] ch01-native-routes — Native WebSocket routes and their docs (chapters/ch01-native-routes/spec.md)
  - [x] [43c1aa8f] native-websocket-routes:ch01:t01 — `WebSocket` connection object (chapters/ch01-native-routes/tasks/t01-websocket-connection.md)
  - [x] [8e450b4a] native-websocket-routes:ch01:t02 — Route model and module-level decorator (chapters/ch01-native-routes/tasks/t02-route-model.md)
  - [x] [15b488da] native-websocket-routes:ch01:t03 — App registration and plugin notification (chapters/ch01-native-routes/tasks/t03-app-registration.md)
  - [x] [b715b893] native-websocket-routes:ch01:t04 — Codegen collects WebSocket routes (chapters/ch01-native-routes/tasks/t04-codegen-collector.md)
  - [x] [b6df8b32] native-websocket-routes:ch01:t05 — Request seeds and WebSocket providers (chapters/ch01-native-routes/tasks/t05-request-seeds.md)
  - [x] [c8161173] native-websocket-routes:ch01:t06 — Native router with eager compilation (chapters/ch01-native-routes/tasks/t06-native-router.md)
  - [x] [c8161173] native-websocket-routes:ch01:t07 — Native adapter and close mapping (chapters/ch01-native-routes/tasks/t07-native-adapter.md)
  - [x] [a78a02da] native-websocket-routes:ch01:t08 — Origin policy (chapters/ch01-native-routes/tasks/t08-origin-policy.md)
  - [x] [8589acb8] native-websocket-routes:ch01:t09 — Connect tokens and SecurityPlugin handshakes (chapters/ch01-native-routes/tasks/t09-connect-tokens.md)
  - [x] [cee55c29] native-websocket-routes:ch01:t10 — Bridge resolves native routes first (chapters/ch01-native-routes/tasks/t10-bridge-native-first.md)
  - [x] [e19c9598] native-websocket-routes:ch01:t11 — Worker builds the router at startup (chapters/ch01-native-routes/tasks/t11-worker-startup.md)
  - [x] [004043d0] native-websocket-routes:ch01:t12 — Reserved operations bypass batch fast paths (chapters/ch01-native-routes/tasks/t12-reserved-batch-filter.md)
  - [x] [6a59ad2b] native-websocket-routes:ch01:t13 — Test client reaches native routes (chapters/ch01-native-routes/tasks/t13-test-client-native.md)
  - [x] [86f7cd8b] native-websocket-routes:ch01:t14 — AsyncAPI channels and OpenAPI exclusion (chapters/ch01-native-routes/tasks/t14-asyncapi-openapi.md)
  - [x] [346fab62] native-websocket-routes:ch01:t15 — Public exports (chapters/ch01-native-routes/tasks/t15-public-exports.md)
  - [x] [a78a02da] native-websocket-routes:ch01:t16 — Usage docs for native routes (chapters/ch01-native-routes/tasks/t16-usage-docs.md)
  - [x] [5f60d582] native-websocket-routes:ch01:t17 — Reference docs (chapters/ch01-native-routes/tasks/t17-reference-docs.md)
  - [x] [ff02dbd7] native-websocket-routes:ch01:t18 — Runtime knowledge chapters (chapters/ch01-native-routes/tasks/t18-runtime-knowledge.md)
  - [x] [5d35d839] native-websocket-routes:ch01:t19 — SecurityPlugin index includes WebSocket routes (chapters/ch01-native-routes/tasks/t19-security-index-guard.md)
- [x] [2081c51f] ch02-ingress-test-mode — Ingress realtime test mode and its docs (chapters/ch02-ingress-test-mode/spec.md)
  - [x] [a7a539df3] native-websocket-routes:ch02:t01 — Extract Rust `admit_upgrade` (chapters/ch02-ingress-test-mode/tasks/t01-rust-admit-upgrade.md)
  - [x] [be638aa6c] native-websocket-routes:ch02:t02 — LiveState ingress sink seam (chapters/ch02-ingress-test-mode/tasks/t02-ingress-sink-seam.md)
  - [x] [27c89ae56] native-websocket-routes:ch02:t03 — Grant table and operation codec (chapters/ch02-ingress-test-mode/tasks/t03-grant-table-and-ops.md)
  - [x] [c7ad9da38] native-websocket-routes:ch02:t04 — Admission port and shared vectors (chapters/ch02-ingress-test-mode/tasks/t04-admission-port.md)
  - [x] [e97686c14] native-websocket-routes:ch02:t05 — Rust test for shared vectors (chapters/ch02-ingress-test-mode/tasks/t05-rust-vector-test.md)
  - [x] [4dc45635e] native-websocket-routes:ch02:t06 — Ingress connection driver (chapters/ch02-ingress-test-mode/tasks/t06-connection-driver.md)
  - [x] [4dc45635e] native-websocket-routes:ch02:t07 — Fan-out, recheck, expiry, and lag (chapters/ch02-ingress-test-mode/tasks/t07-fanout-recheck.md)
  - [x] [814909c3c] native-websocket-routes:ch02:t08 — Test client ingress mode (chapters/ch02-ingress-test-mode/tasks/t08-client-ingress-mode.md)
  - [x] [8165d410c] native-websocket-routes:ch02:t09 — Usage docs for ingress mode (chapters/ch02-ingress-test-mode/tasks/t09-ingress-docs.md)
  - [x] [2081c51f7] native-websocket-routes:ch02:t10 — Testing and LiveState knowledge (chapters/ch02-ingress-test-mode/tasks/t10-testing-knowledge.md)

ch02 starts after ch01 closes, and each chapter ships as its own stacked PR.

**Chapter / Phase Recovery Checkpoint** (`< 60s`). Each chapter spec lists its exact commands. The shared form is:

```bash
uv run --no-sync ruff check <touched .py files> && uv run --no-sync mypy <touched modules> && uv run --no-sync pytest <targeted test modules> -q --tb=short
```

ch02 adds one targeted Rust test (`realtime::tests`), warmed with `--no-run` before timing.

## 6. Current State & Remaining Plan Snapshot

- State: active. ch01 and ch02 are complete; the spec awaits review and finish.
- Upgrades reach the worker bridge for every path that no Rust interceptor claims. The bridge serves native WebSocket routes first, including routes on nested `Vertebra` mounts, then ASGI and RSGI mounts; the test clients follow the same order.
- Remaining: none.
- Open questions live in each chapter's `planner-notes.md`.

[^ws-bridge]: repo:src/py/vertebra/server/_asgi/_ws_bridge.py::AsgiWebSocketRegistry
[^worker]: repo:src/py/vertebra/server/worker.py::Worker
[^asgi-ws-ingress]: repo:src/rs/vertebra-http/src/asgi_ws.rs
[^upgrade-intercept]: repo:src/rs/vertebra-http/src/response.rs
[^route-table]: repo:src/rs/vertebra-http/src/main.rs
[^router]: repo:src/py/vertebra/framework/_router.py::Route
[^args]: repo:src/py/vertebra/server/_args.py
[^ws-security]: repo:src/py/vertebra/framework/security/websocket.py
[^security-plugin]: repo:src/py/vertebra/framework/security/plugin.py::SecurityPlugin
[^codegen]: repo:src/py/vertebra/build/codegen/_metadata.py::RouteCollector
[^asyncapi]: repo:src/py/vertebra/framework/asyncapi.py::AsyncAPIPlugin
[^test-client]: repo:src/py/vertebra/testing/_client.py
[^live-mount]: repo:src/py/vertebra/framework/realtime_auth.py::LiveStateTicketMount
[^realtime-worker]: repo:src/py/vertebra/server/_realtime.py::RealtimeConnections
[^realtime-ingress]: repo:src/rs/vertebra-http/src/realtime.rs
[^pubsub]: repo:src/rs/vertebra-http/src/pubsub.rs
