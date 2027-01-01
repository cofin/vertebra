<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cofin/vertebra/main/docs/assets/banner-inline-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/cofin/vertebra/main/docs/assets/banner-inline-light.svg">
    <img alt="Vertebra" src="https://raw.githubusercontent.com/cofin/vertebra/main/docs/assets/banner-inline-light.svg" width="520">
  </picture>
  <p><strong>Modular Python and Rust building blocks for data-intensive applications.</strong></p>
  <p>
    <a href="https://cofin.github.io/vertebra/">Documentation</a> ·
    <a href="https://cofin.github.io/vertebra/getting-started/quickstart/">Quickstart</a> ·
    <a href="https://cofin.github.io/vertebra/architecture/benchmarks/">Benchmarks</a> ·
    <a href="https://cofin.github.io/vertebra/changelog/">Changelog</a>
  </p>
</div>

Vertebra is a monorepo of interconnected packages: database and cache drivers, multi-cloud object storage, an HTTP/3 and gRPC server for ASGI, WSGI, and RSGI apps, core runtime patterns, frontend tooling, and a web framework.

Everything is optional. Install only the packages you need with minimal dependencies, or combine them on one shared runtime.

Supports Python 3.12 through 3.15, including free-threaded builds (`3.14t` and `3.15t`), on Linux, macOS, and Windows.

## Packages

<details>
<summary><strong>Database and cache drivers</strong> (<code>uv add vertebra-postgres</code>, 15 engines)</summary>

Standalone sync and async drivers with Arrow, DB-API 2.0, SQLAlchemy, and SQLSpec support and no C client libraries.

```bash
uv add vertebra-sqlite
```

```python
from vertebra.db import dbapi

with dbapi.connect("sqlite:///:memory:") as conn:
    cursor = conn.cursor()
    cursor.execute("SELECT 1 + 1")
    total = cursor.fetchone()
```

Packages: `vertebra-postgres`, `vertebra-mysql` (MySQL and MariaDB), `vertebra-sqlite`, `vertebra-oracle`, `vertebra-mssql`, `vertebra-duckdb`, `vertebra-bigquery`, `vertebra-spanner`, `vertebra-databricks`, `vertebra-mongodb`, `vertebra-db2`, `vertebra-sybase`, `vertebra-redis`, and `vertebra-valkey`.

See [Database and cache drivers](https://cofin.github.io/vertebra/usage/databases/).

</details>

<details>
<summary><strong>Object storage</strong> (<code>uv add vertebra-storage</code>, 8 backends)</summary>

Sync and async client for S3, GCS, Azure Blob, Cloudflare R2, OCI, HTTP, local files, and in-memory stores with streaming, presigning, and Parquet range reads.

```bash
uv add vertebra-storage
```

```python
from vertebra.storage import MemoryConfig, SyncObjectStore

with SyncObjectStore(MemoryConfig(namespace="exports")) as store:
    store.put("summary.txt", b"ok\n")
    payload = store.get("summary.txt")
```

See [Object storage](https://cofin.github.io/vertebra/usage/storage/).

</details>

<details>
<summary><strong>HTTP and gRPC server</strong> (<code>uv add vertebra-server</code>, ASGI, WSGI, and RSGI)</summary>

Host Litestar, FastAPI, Starlette, Flask, or Django over HTTP/1.1, HTTP/2, HTTP/3, TLS, WebSocket, SSE, and gRPC, or mount multiple apps under one server. Also includes the `vtb` CLI and MCP, A2A, and ACP runtimes.

```bash
uv add vertebra-server
vtb run myapp:app --host 0.0.0.0 --port 8000 --workers 4
vtb run flask_app:app --interface wsgi --workers 4
vtb run litestar_app:app --mount /admin=django_app:application --workers 4
```

See [Server and workers](https://cofin.github.io/vertebra/usage/server-and-workers/) and [Benchmarks](https://cofin.github.io/vertebra/architecture/benchmarks/).

</details>

<details>
<summary><strong>Core runtime</strong> (<code>uv add vertebra-core</code>)</summary>

Shared IPC, cloud auth, HTTP client, dependency injection, caches, and base contracts. Depends only on `msgspec`, and is pulled in automatically by every other package.

```bash
uv add vertebra-core
```

See [Runtime and IPC](https://cofin.github.io/vertebra/architecture/runtime-and-ipc/) and [API Reference](https://cofin.github.io/vertebra/reference/).

</details>

<details>
<summary><strong>Frontend bundler and TypeScript SDK</strong> (<code>uv add vertebra-bundler</code>)</summary>

Oxc JavaScript, TypeScript, and JSX bundler, CSS minifier, and QuickJS SSR. `@vertebra/client` ships inside `vertebra-server` and is served directly without npm.

```bash
uv add vertebra-bundler
```

See [Frontend and SSR](https://cofin.github.io/vertebra/usage/frontend-and-ssr/) and [TypeScript SDK](https://cofin.github.io/vertebra/usage/typescript-sdk/).

</details>

<details>
<summary><strong>Web framework</strong> (included in <code>vertebra-server</code>)</summary>

Typed Python routing, controllers, dependency injection, OpenAPI, queues, and live state when you want to build directly on `vertebra-server`.

```python
from vertebra import Request, Response, Vertebra, get


@get("/hello/{name}")
async def hello(request: Request, name: str) -> Response:
    return Response(200, f"Hello, {name} ({request.path})\n".encode())


app = Vertebra(route_handlers=[hello])
```

```bash
vtb dev app:app --port 8000
```

See [Routing and handlers](https://cofin.github.io/vertebra/usage/routing-and-handlers/).

</details>

Every companion package is also available as an extra on `vertebra-server` and `vertebra-core` (for example `uv add "vertebra-server[postgres,storage]"`), and `[pack]` adds single-file executable builds with `vacpack`.

## Documentation

- [Database and cache drivers](https://cofin.github.io/vertebra/usage/databases/)
- [Object storage backends](https://cofin.github.io/vertebra/usage/storage/)
- [Server, protocols, and ASGI/WSGI/RSGI hosting](https://cofin.github.io/vertebra/usage/server-and-workers/)
- [Frontend bundler, SSR, and TypeScript SDK](https://cofin.github.io/vertebra/usage/frontend-and-ssr/)
- [MCP, A2A, ACP, and agent workflows](https://cofin.github.io/vertebra/usage/agent-protocols/)
- [Web framework and routing](https://cofin.github.io/vertebra/usage/routing-and-handlers/)
- [Architecture and benchmarks](https://cofin.github.io/vertebra/architecture/)

## License

MIT License. See [LICENSE](LICENSE).
