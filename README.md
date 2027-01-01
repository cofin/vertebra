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

Vertebra is a monorepo of interconnected Python and Rust packages: core runtime patterns, standalone database and cache drivers, multi-cloud object storage, an HTTP/3 and gRPC server, a web framework, and frontend tooling. Every package works on its own with minimal dependencies, and they share one runtime when you combine them.

Supports Python 3.12 through 3.15, including free-threaded builds (`3.14t` and `3.15t`), on Linux, macOS, and Windows.

## Packages

| Area | Package | Install | What it includes |
| --- | --- | --- | --- |
| Core runtime | `vertebra-core` | `uv add vertebra-core` | Shared IPC, cloud auth, HTTP client, DI, caches, and SQLAlchemy and SQLSpec dialects (`msgspec` only). |
| Server and framework | `vertebra-server` | `uv add vertebra-server` | HTTP/1.1, HTTP/2, HTTP/3, TLS, WebSocket, SSE, and gRPC server for ASGI, WSGI, and RSGI apps, `Vertebra` framework, MCP, A2A, and ACP runtimes, and `vtb` CLI. |
| Database and cache drivers | `vertebra-<engine>` | `uv add vertebra-postgres` | Standalone sync and async drivers for 15 engines with Arrow support and no C client libraries. |
| Object storage | `vertebra-storage` | `uv add vertebra-storage` | Sync and async client for S3, GCS, Azure Blob, Cloudflare R2, OCI, HTTP, local files, and in-memory stores with streaming, presigning, and Parquet range reads. |
| Frontend and client SDK | `vertebra-bundler` | `uv add vertebra-bundler` | Oxc JavaScript, TypeScript, and JSX bundler, CSS minifier, and QuickJS SSR. `@vertebra/client` ships inside `vertebra-server`. |

Every companion package is also available as an extra on `vertebra-server` and `vertebra-core` (for example `uv add "vertebra-server[postgres,storage]"`), and `[pack]` adds single-file executable builds with `vacpack`.

## Use a driver or storage alone

Install only the driver or storage package you need without `vertebra-server`:

```bash
uv add vertebra-sqlite vertebra-storage
```

```python
from vertebra.db import dbapi
from vertebra.storage import MemoryConfig, SyncObjectStore

with dbapi.connect("sqlite:///:memory:") as conn:
    cursor = conn.cursor()
    cursor.execute("SELECT 1 + 1")
    total = cursor.fetchone()

with SyncObjectStore(MemoryConfig(namespace="exports")) as store:
    store.put("summary.txt", f"total={total}\n".encode())
    payload = store.get("summary.txt")
```

Driver packages: `vertebra-postgres`, `vertebra-mysql` (MySQL and MariaDB), `vertebra-sqlite`, `vertebra-oracle`, `vertebra-mssql`, `vertebra-duckdb`, `vertebra-bigquery`, `vertebra-spanner`, `vertebra-databricks`, `vertebra-mongodb`, `vertebra-db2`, `vertebra-sybase`, `vertebra-redis`, and `vertebra-valkey`.

## Build or host a web app

```bash
uv add vertebra-server
```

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

Host existing Litestar, FastAPI, Starlette, Flask, or Django apps over ASGI, WSGI, or RSGI 2.0, or mount multiple apps under one server:

```bash
vtb run myapp:app --host 0.0.0.0 --port 8000 --workers 4
vtb run litestar_app:app --mount /admin=django_app:application --workers 4
```

See [Benchmarks](https://cofin.github.io/vertebra/architecture/benchmarks/) for throughput and latency measurements.

## Documentation

- [Server, protocols, and framework hosting](https://cofin.github.io/vertebra/usage/server-and-workers/)
- [Database and cache drivers](https://cofin.github.io/vertebra/usage/databases/)
- [Object storage backends](https://cofin.github.io/vertebra/usage/storage/)
- [Frontend bundler, SSR, and TypeScript SDK](https://cofin.github.io/vertebra/usage/frontend-and-ssr/)
- [MCP, A2A, ACP, and agent workflows](https://cofin.github.io/vertebra/usage/agent-protocols/)
- [Architecture and benchmarks](https://cofin.github.io/vertebra/architecture/)

## License

MIT License. See [LICENSE](LICENSE).
