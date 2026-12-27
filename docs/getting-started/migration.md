# Migration Guide (0.6 to 0.10)

This guide covers the breaking changes between Vertebra `0.6` and `0.10`, organized by release window, with before-and-after code examples and a verification checklist. For `0.13` breaking changes (including moving DI to `vertebra.di` and requiring explicit `sync_to_thread` on non-class synchronous providers), see the [Changelog](../changelog/index.md#0130).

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
        HeaderParameter,
        JSONBody,
        State,
        Vertebra,
        get,
        post,
    )
    from vertebra._vertebra import Request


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
        TypeDependency,
        Vertebra,
        get,
        provide,
    )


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

### Storage, CLI, and App Factories

- **`ObjectStoreBackend` URI prefixes**: Path segments in cloud storage URIs (such as `gs://bucket/prefix`) are now applied as object key prefixes (`prefix/x.parquet`) rather than ignored. Drop the trailing path segment from the URI (`gs://bucket`) to preserve bucket-root placement.
- **Explicit app factory calls**: `import_app()` and `vtb run` invoke zero-argument synchronous factories automatically, but factories that accept optional parameters require explicit call syntax (`vtb run pkg.app:create_app()`).
- **Shutdown and drain timeout ordering**: `vtb run` and `run_supervisor` default `--shutdown-timeout` to `max(30000, drain_timeout + 5000)` when omitted and reject explicit `--shutdown-timeout` values lower than `--drain-timeout`.

### TLS, Cryptography, and Driver Validation

- **`aws-lc-rs` and P-384 ephemeral keys**: Rust TLS uses the `rustls` `aws-lc-rs` crypto provider, and `generate_ephemeral_keypair_pem()` generates ECDSA P-384 keys instead of P-256.
- **Stricter JWKS and TLS validation**: `JWKSConfig.algorithms` prioritizes `ES384`, `ES512`, `RS384`, `RS512`, `PS384`, and `PS512` ahead of `RS256`, `ES256`, and `EdDSA` by default. `ServerConfig` and `--tls-profile` validate TLS configuration strictly at startup (for example, `strict` without both certificate and key fails instead of falling back to `compatible`). See [TLS Profile](configuration.md#tls-profile).
- **Oracle and MSSQL config validation**: Oracle and MSSQL SQLSpec adapters reject unrecognized or unsupported pool and connection options with `ImproperConfigurationError`. `OracleConnectionParams` and `OraclePoolParams` match `OracleSyncConfig` / `OracleAsyncConfig` exactly, `MSSQLPoolParams` removes unsupported `pool_recycle`, and `SyncOracleCursor.callfunc` / `AsyncOracleCursor.callfunc` reject unknown `return_type` values with `ProgrammingError` or `TypeError`.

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
        HeaderParameter,
        LayerParameters,
        Provider,
        QueryParameter,
        RequestBody,
        Router,
        Vertebra,
        post,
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

## Verification Checklist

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
