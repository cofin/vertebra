# Migration guide (0.6 to 0.14)

This guide covers breaking changes from Vertebra `0.6` through `0.14`, with before-and-after updates and a verification checklist. For release-by-release details, see the [Changelog](../changelog/index.md).

## Upgrading from 0.6 to 0.8

### Application, Routing, and Explicit Parameters

`App` is renamed to `Vertebra` with no compatibility alias. Route handlers and providers no longer resolve parameters by reserved names (`request`, `req`, `body`, `headers`, `query`, `path`, `method`) or bare parameter names. Annotate framework types (`Request`, `State`, `SecurityContext`, `Principal`) or use explicit parameter and dependency markers (`FromPath`, `FromQuery`, `FromHeader`, `FromCookie`, `RequestBody`, `JSONBody`, `NamedDependency`, `TypeDependency`).

=== "Before (0.6)"
    ```py
    from vertebra import App, get, post

    app = App()
    app.state.region = "us-east"


    @app.get("/items/{item_id:int}")
    async def get_item(request, item_id: int, query) -> dict[str, object]:
        return {
            "id": item_id,
            "path": request.path,
            "limit": query.get("limit", "20"),
            "region": app.state.region,
        }


    @app.post("/items")
    async def create_item(body: dict[str, object]) -> dict[str, object]:
        return body
    ```
=== "After (0.10)"
    ```python
    from typing import Annotated

    import msgspec

    from vertebra import (
        FromHeader,
        FromPath,
        FromQuery,
        Request,
        State,
        Vertebra,
        get,
        post,
    )
    from vertebra.framework.params import HeaderParameter, JSONBody


    class CreateItem(msgspec.Struct):
        name: str


    @get("/items/{item_id:int}")
    async def get_item(
        request: Request,
        state: State,
        item_id: FromPath[int],
        limit: FromQuery[int] = 20,
        trace_id: Annotated[
            FromHeader[str | None],
            HeaderParameter("x-trace-id"),
        ] = None,
    ) -> dict[str, object]:
        return {
            "id": item_id,
            "path": request.path,
            "limit": limit,
            "region": state["region"],
            "trace_id": trace_id,
        }


    @post("/items")
    async def create_item(payload: JSONBody[CreateItem]) -> CreateItem:
        return payload


    app = Vertebra(
        route_handlers=[get_item, create_item],
        state={"region": "us-east"},
    )
    ```

Additional application and routing changes from `0.6` to `0.8`:

- **`State` is a `dict` subclass**: Access keys with mapping indexing (`state["region"]` or `state.get("region")`) rather than attribute access.
- **App associations**: `mount_app_associations` is removed. Register `AppAssociationsPlugin` from `vertebra.framework.auth.associations` in `Vertebra(plugins=[AppAssociationsPlugin(associations)])`.
- **Error handler signature**: Worker and custom `error_handler` callbacks now receive `(request, exc)`.

### Dependency Injection Primitives

`Provide`, `Inject`, and `Container` are replaced by `Provider(fn=..., scope=...)`, the `@provide(scope=...)` decorator, `DIRegistry`, and `DIContext`. Inspect the application's DI registry and app-scoped context via `app.dependency_registry` and `app.dependency_context`. Mapping-keyed anonymous lambdas bind directly to their dictionary key.

=== "Before (0.6)"
    ```py
    from vertebra import App, Container, Inject, Provide, get


    def build_store() -> dict[str, str]:
        return {"env": "prod"}


    container = Container()
    container.register("store", Provide(build_store))


    @get("/env")
    async def read_env(store: dict[str, str] = Inject("store")) -> dict[str, str]:
        return store


    app = App(route_handlers=[read_env], container=container)
    ```
=== "After (0.10)"
    ```python
    from vertebra import (
        NamedDependency,
        Provider,
        Vertebra,
        get,
        provide,
    )
    from vertebra.di import TypeDependency


    class Clock:
        def now(self) -> str:
            return "2026-01-01T00:00:00Z"


    store = {"env": "prod"}


    @provide(scope="app")
    def provide_clock() -> Clock:
        return Clock()


    @get("/env")
    async def read_env(
        store: NamedDependency[dict[str, str]],
        clock: TypeDependency[Clock],
    ) -> dict[str, str]:
        return {**store, "time": clock.now()}


    app = Vertebra(
        route_handlers=[read_env],
        dependencies={
            "store": Provider(fn=lambda: store, scope="app"),
            Clock: provide_clock,
        },
    )
    ```

### Security, Logging, Extras, and Agents

- **Signed CSRF tokens**: `CsrfConfig.secret` is required (an empty secret raises `ValueError`). Share the same secret across all workers and issue tokens through `CsrfMiddleware.generate_token()`.
- **Explicit JWKS audience**: `JWKSVerifier` rejects tokens containing an `aud` claim unless `JWKSConfig.audience` is configured or `audience=` is passed to `verify_token` / `verify_header`.
- **Access logs on `stderr`**: Access logging writes to `stderr` and defaults to on when `stderr` is a terminal. Disable it with `--no-access-log` or `VERTEBRA_ACCESS_LOG=0`. See [Logging](configuration.md#logging).
- **Trimmed framework extras**: Optional extras for host frameworks and ecosystem libraries (`litestar`, `starlette`, `fastapi`, `flask`, `django`, `sqlspec`, `alchemy`, `pydantic`, `polars`, `pandas`, and Litestar plugin extras such as `mcp` or `queues`) are removed. Install those packages directly (for example `uv add litestar-mcp sqlspec advanced-alchemy`).
- **Automatic shared-memory broker**: `vtb broker` is removed. `vtb run` creates and shares the broker with workers automatically, and standalone scripts coordinate through `VERTEBRA_BROKER_SHM_NAME`.
- **Async MCP task store**: `MCPTaskStore` and `CacheMCPTaskStore` state methods (`create`, `get`, `list_for_owner`, `cancel`, `complete`, `fail`, `prune_expired`) are coroutines; `CacheMCPTaskStore` takes an `AsyncCacheStore` and closes via `await store.aclose()`.
- **Native Gemini HTTP client**: `GoogleGenAIProvider` uses the native pooled `AsyncHttpClient` instead of a third-party SDK client. Pass `GoogleGenAIProvider(client=AsyncHttpClient())` or omit `client` to use the default native pool.
- **Zod 4 schema codegen**: Generated Zod schemas target Zod 4 (`z.int()`, `z.uuid()`, `z.iso.date()`, `z.iso.datetime()`, `z.enum()`, `z.record(z.string(), value)`). Upgrade frontend projects to `zod >= 4` or select Valibot via `vtb js generate-types --target valibot`.

## Upgrading from 0.9 to 0.10

### Storage, CLI, TLS, and driver validation

- `ObjectStoreBackend` URI path segments (such as `gs://bucket/prefix`) apply as object key prefixes (`prefix/x.parquet`) rather than bucket root. Drop the trailing path segment (`gs://bucket`) to keep bucket-root placement.
- `import_app()` and `vtb run` call zero-argument sync factories automatically; factories with optional parameters require explicit call syntax (`vtb run pkg.app:create_app()`).
- `--shutdown-timeout` defaults to `max(30000, drain_timeout + 5000)` and rejects values lower than `--drain-timeout`.
- Rust TLS uses `aws-lc-rs`, and `generate_ephemeral_keypair_pem()` generates ECDSA P-384 keys. `JWKSConfig.algorithms` prefers `ES384`/`ES512`/`RS384`/`RS512`/`PS384`/`PS512`, and `--tls-profile strict` fails startup without both a certificate and key.
- Oracle and MSSQL SQLSpec configs reject unknown pool and connection keys with `ImproperConfigurationError`, `MSSQLPoolParams` drops `pool_recycle`, and Oracle `callfunc` rejects unknown `return_type` values.

### Litestar 3.0 DI, Parameters, and Guards

Vertebra `0.10` aligns `vertebra.framework.di` and `vertebra.framework.params` with Litestar 3.0 conventions:

| Previous (0.8–0.9) | Current (0.10) |
| --- | --- |
| `Provider(dependency=fn)` | `Provider(fn=fn)` |
| `Provider(fn, use_cache=False)` | `Provider(fn, scope="handler")` |
| `app.di_registry` / `app.app_di_context` | `app.dependency_registry` / `app.dependency_context` |
| `Router(prefix="/v1", ...)` | `Router(path="/v1", ...)` |
| `FromBody[T]` | `RequestBody[T]` (or `JSONBody[T]` / `MsgPackBody[T]`) |
| `BodyMarker(...)` | `BodyKwarg(...)` (or `Body(...)`) |
| `Parameter(...)` / `ParameterMarker(...)` | `QueryParameter`, `HeaderParameter`, `CookieParameter`, `PathParameter`, `LayerParameters` |

=== "Before (0.9)"
    ```py
    from typing import Annotated

    import msgspec

    from vertebra import FromBody, Parameter, Provider, Router, Vertebra, post


    class Payload(msgspec.Struct):
        title: str


    def request_id_factory() -> str:
        return "req-1"


    @post("/items")
    async def create_item(
        payload: FromBody[Payload],
        page: Annotated[int, Parameter(query="page", ge=1)] = 1,
    ) -> dict[str, object]:
        return {"title": payload.title, "page": page}


    router = Router(
        prefix="/api",
        route_handlers=[create_item],
        dependencies={
            "req_id": Provider(dependency=request_id_factory, use_cache=False),
        },
    )
    app = Vertebra(route_handlers=[router])
    registry = app.di_registry
    ```
=== "After (0.10)"
    ```python
    from typing import Annotated

    import msgspec

    from vertebra import (
        Provider,
        Router,
        Vertebra,
        post,
    )
    from vertebra.framework.params import (
        HeaderParameter,
        LayerParameters,
        QueryParameter,
        RequestBody,
    )


    class Payload(msgspec.Struct):
        title: str


    def request_id_factory() -> str:
        return "req-1"


    @post("/items")
    async def create_item(
        payload: RequestBody[Payload],
        page: Annotated[int, QueryParameter("page", ge=1)] = 1,
    ) -> dict[str, object]:
        return {"title": payload.title, "page": page}


    router = Router(
        path="/api",
        route_handlers=[create_item],
        parameters=LayerParameters(
            [HeaderParameter("x-tenant", default="default")]
        ),
        dependencies={"req_id": Provider(fn=request_id_factory, scope="handler")},
    )
    app = Vertebra(route_handlers=[router])
    registry = app.dependency_registry
    ```

Route guards now execute before full handler parameter and body extraction using lazy DI seeds (`allow_lazy_seeds=True`). Unauthorized requests fail fast without decoding request bodies, and any multipart uploads are closed in `finally` blocks when guards reject or handlers raise.

### Stricter Ingress and Framework Defaults

Review these default behavior changes before deploying `0.10`:

- **Public realtime endpoints disabled by default**: `/__vertebra/sse/{topic}` and `/__vertebra/ws/{topic}` are gated behind `VERTEBRA_PUBLIC_REALTIME=false` (`ServerConfig::enable_public_realtime`). Set `VERTEBRA_PUBLIC_REALTIME=true` only when exposing those public topics intentionally.
- **WebSocket per-message deflate off by default**: Per-message compression defaults to `false` to avoid compressed-frame memory amplification and CRIME-style side channels.
- **Static mount confinement**: Static mounts default to `confine_to_root=true` (`follow_symlinks=false`), preventing path traversal outside the configured root directory.
- **Strict WebSocket `Origin` validation**: `validate_origin` rejects requests carrying an unmatched `Origin` header when `allowed_origins` is empty; configure `allowed_origins` explicitly for cross-origin browser clients.
- **Trusted proxy header normalization**: Forwarded identity headers from untrusted peers are stripped unless the peer IP or CIDR is listed in `VERTEBRA_TRUSTED_PROXIES`.
- **Opt-in Flask and Django fast paths**: Direct fast-path dispatch defaults to opt-in (`False` per view/route) so existing middleware and hooks run unchanged. Decorate views explicitly with `@vertebra_route` in Flask or `@vertebra_view` / `StructuredView` in Django to opt in.
- **PostgreSQL `SyncDBAPIConnection` transaction pinning**: `SyncDBAPIConnection` pins pooled PostgreSQL sessions via `begin()` instead of silently downgrading to autocommit. Ensure transactional blocks commit or roll back explicitly.

## Upgrading from 0.11 to 0.13

- Install `vertebra-server` for the web server, `Vertebra` framework, `vtb` CLI, and agent runtimes. `vertebra-core` now contains only `msgspec`, `vertebra.di`, drivers, storage, and framework-free data extensions.
- Companion native extensions moved from top-level `vertebra._<pkg>` into `vertebra.build._native`, `vertebra.storage._native`, and `vertebra.db.adapters.<engine>._native`.
- Dependency injection moved from `vertebra.framework.di` to `vertebra.di`. Non-class synchronous providers require an explicit `sync_to_thread` setting, and `anyio`, `rich`, `rich-click`, and `vertebra.cli.tui` were removed.
- Shared-memory database brokers upgraded to DBRPC v2 with no v1 fallback. Replace the broker host, workers, `_vertebra`, and all engine capsules together.
- Single-file and Tauri sidecar builds moved to `vacpack>=0.3.0`, renaming `--wheelhouse` / `OnefileConfig.wheelhouse` to repeatable `--wheels-dir` / `wheels_dir`.
- `@vertebra/client` removed the global `queryCache` singleton in favor of scoped `createQueryCache()` and explicit allowlisted SSR transfer (`dehydrate(cache, publicPaths)` / `hydrate(cache, payload, publicPaths)`).
- Consolidated CLI groups removed compatibility aliases: use `vtb ai inspect|call|send|bridge|install|export|models`, `vtb doctor --app`, `vtb routes --security`, `vtb queues list --dlq`, and `vtb convert <PATH>`.

## Upgrading to 0.14

### API surface, CLI, and extensions

| Previous | Current (`0.14`) |
| --- | --- |
| `from vertebra._vertebra import Request, Response` | `from vertebra import Request, Response` |
| Broad root exports in `vertebra`, `vertebra.framework`, `vertebra.agent` | Import trimmed root symbols from owning subpackages (`vertebra.di`, `vertebra.framework.exceptions`, `vertebra.framework.params`, `vertebra.framework.middleware`, `vertebra.framework.sessions`, `vertebra.agent.*`) |
| `vtb` console script in `vertebra-core` | `vtb` ships in `vertebra-server` (`uvx --from vertebra-server vtb --help`) |
| `sqlite+vtb://` and `sqlite+vtb_async://` SQLAlchemy URLs | Use `+vertebra` and `+vertebra_async` dialects (`sqlite+vertebra://`, `sqlite+vertebra_async://`) |
| `vtb sqlspec ...` | Merged into `vtb db ...` (`--backend sqlspec\|alchemy`) |
| `ObjectStoreBackend` (SQLSpec and Advanced Alchemy) | `SQLSpecObjectStoreBackend` and `AlchemyObjectStoreBackend` |
| `BaseAsgiVertebra*`, `StarletteVertebraConfig`, `FastAPIVertebraConfig` | `BaseAsgiConfig`, `BaseAsgiPlugin`, `StarletteConfig`, `FastAPIConfig` |
| `Session.regenerate()` | `Session.rotate_id()` |
| `@vertebra/client/acp` | `@vertebra/client/agent/acp` |

- `vertebra` now exports 32 core symbols (adding `Request` and `Response`), `vertebra.framework` exports 35 symbols, and `vertebra.agent` trims from 296 to 42 exports (28 core exports plus 14 lazy subpackages).
- `SQLSpecPlugin` accepts `*configs` (or a `SQLSpec` instance), `store=`, `storage_alias=`, and typed options (plus per-config `SQLSpecBindingOptions`) directly instead of relying on untyped `extension_config["vertebra"]` dicts. Replica dependency keys (`<prefix>_replica_{session,connection,pool}`) and `<prefix>_routing_session` are registered only when `has_replicas=True`, `AlchemyPlugin` and `create_*_alchemy_*` default `framework="vertebra"`, and uniquely registered non-scalar, non-`Struct` providers resolve via bare type annotations (for example `db: PostgresAsyncDriver`).
- `SQLSpecObjectStoreBackend.delete_many_sync` and `delete_many_async` now match SQLSpec `0.78.0` `ObjectStoreBase` (`paths`, `missing_ok=True`, `batch_size=1000`, returning `None`).
- `cache_codec` removes `pickle` support and accepts only `msgpack` and `json`, rejecting mismatched frame prefixes.

### RSGI 2.0, LiveState, and security defaults

- **RSGI 2.0 replaces RSGI 1.6**: Scopes report `rsgi_version = "2.0"`, remove `root_path`, report WebSocket `scheme` as `"http"` or `"https"`, and leave `authority` empty on HTTP/1.1. Lifecycle hooks `__rsgi_init__()` and `__rsgi_del__()` take no arguments. HTTP protocols expose `read()`, `reader()`, `watch()`, `write`, `write_str`, `write_bytes`, `write_file`, `write_file_range`, `writer`, and `abort()`. WebSocket `accept()` returns `(reader, writer)`, `WebsocketMessageType.close` is `0`, and `RSGIProtocolError`, `RSGIProtocolClosed`, and `RSGIReadError` subclass `RuntimeError`. Sync RSGI apps run with `--interface rsgi-sync`.
- **LiveState updates**: Connect tickets unify on `wsct.` tokens (removing `vertebra.ticket.` and `MemoryRealtimeTicketStore` in favor of `MemoryWebSocketConnectTokenStore`). Frames carry `sequence` and `last_sequence` for replay, multi-field `drain_deltas()` batches coalesce into `StateOpcode.BATCH_PATCH` (inspect or reject `BATCH_PATCH` inside `project_delta`), heartbeats use `PING`/`PONG` instead of full snapshots, `state_id` qualifies by module and optional `state_key`, and `@vertebra/client/live` ships `defaultLiveStateCodec` built in.
- **`HmacSigner` URL canonicalization**: `HmacSigner.sign_url` now binds the host and sorted encoded query parameters into the signature; regenerate any previously minted HMAC URLs.
- **Stricter runtime and crypto defaults**:
  - `CsrfConfig`, `JWTAuthGuard`, `ServerSideSessionConfig`, and `AgentCardSigner` require non-blank secrets of at least 32 bytes, and `CsrfConfig` sets a finite default TTL.
  - JWT verification sets `require_exp=True` by default and restricts JWKS checks to asymmetric algorithms.
  - `StdioServerConfig.inherit_env` defaults to `False`, and `StaticFilesConfig.allow_dotfiles` defaults to `False` across both the Rust static offload and the Python fallback (`.well-known` remains allowed).
  - `TlsProfile.Strict` rejects `sslmode=require` without `ca_pem` and rejects SQL Server `trust_server_certificate=True`.
  - HTTP/3 defaults `enable_webtransport=False`, and HTTP/2 defaults `h2_max_concurrent_streams=200`.

## Post-upgrade checklist

Run these checks after updating imports, DI declarations, and ingress configuration:

1. **Inspect app metadata and startup graph**: Verify plugins, routes, and `DIRegistry` validation succeed without missing providers, scope mismatches, or parameter conflicts:
   ```bash
   vtb --app app:app info
   vtb --app app:app routes
   ```
2. **Validate co-located workers and queues**: If your app uses `QueuePlugin`, verify queue wiring before binding the listener:
   ```bash
   vtb run app:app --with-workers
   ```
3. **Regenerate frontend schemas** (if using TypeScript codegen):
   ```bash
   vtb js generate-types
   ```
4. **Run your application test suite**: Exercise auth guards, CSRF token endpoints, WebSocket `Origin` checks, object storage prefixes, and PostgreSQL transaction paths in `pytest`.

For release-by-release details, see the [Changelog](../changelog/index.md).
