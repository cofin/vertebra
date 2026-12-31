<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cofin/vertebra/main/docs/assets/banner-inline-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/cofin/vertebra/main/docs/assets/banner-inline-light.svg">
    <img alt="Vertebra" src="https://raw.githubusercontent.com/cofin/vertebra/main/docs/assets/banner-inline-light.svg" width="520">
  </picture>
  <p><strong>HTTP and gRPC server, standalone database drivers, object storage, and frontend bundler for Python.</strong></p>
  <p>
    <a href="https://cofin.github.io/vertebra/">Documentation</a> ·
    <a href="https://cofin.github.io/vertebra/getting-started/quickstart/">Quickstart</a> ·
    <a href="https://cofin.github.io/vertebra/usage/server-and-workers/">Server Guide</a> ·
    <a href="https://cofin.github.io/vertebra/changelog/">Changelog</a>
  </p>
</div>

Vertebra supports Python 3.12 to 3.15, including free-threaded builds (`3.14t` and `3.15t`).

## Pick a starting point

| Goal | Install | What you get |
| --- | --- | --- |
| Build a web or agent app | `uv add vertebra-server` | HTTP/1.1, HTTP/2, HTTP/3, TLS, WebSocket, SSE, and gRPC server, `Vertebra` framework, MCP/A2A/ACP runtimes, and `vtb` CLI. |
| Host an existing Python app | `uv add vertebra-server` | Serve Litestar, FastAPI, Starlette, Flask, or Django over ASGI, WSGI, or RSGI 2.0, and mount apps side by side. |
| Use a driver or storage alone | `uv add vertebra-postgres` or `uv add vertebra-storage` | Standalone drivers for 15 database and cache engines and object storage, depending only on `vertebra-core` (`msgspec`) with no C client libraries. |

## Build an app

```bash
uv add vertebra-server
```

Save this as `app.py`:

```python
from vertebra import Request, Response, Vertebra, get


@get("/hello/{name}")
async def hello(request: Request, name: str) -> Response:
    return Response(200, f"Hello, {name} ({request.path})\n".encode())


app = Vertebra(route_handlers=[hello])
```

Start the dev server:

```bash
vtb dev app:app --port 8000
```

## Serve an existing app

Run an ASGI, WSGI, or RSGI 2.0 application directly, or mount multiple apps under one server:

```bash
vtb run myapp:app --host 0.0.0.0 --port 8000 --workers 4
vtb run litestar_app:app --mount /admin=django_app:application --workers 4
```

On a 4-vCPU GitHub Actions runner (`AMD EPYC 9V74`, Python 3.12), one embedded worker handles over 79,000 req/s (3.79 ms p99) encoding JSON per request. See [Benchmarks](https://cofin.github.io/vertebra/architecture/benchmarks/) for the full route table, test conditions, and raw output.

## Use drivers or storage alone

Install any database driver or `vertebra-storage` on its own without `vertebra-server`:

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

All 16 companion packages (14 database and cache drivers, `storage`, and `bundler`) are also exposed as extras on `vertebra-server` and `vertebra-core` (for example `uv add "vertebra-server[postgres,storage]"`), and both packages declare `[pack]` (`vacpack`) for standalone single-file builds.

## Works with

Select a logo to open its guide.

### Protocols

<!-- logos:protocols -->
<table>
<tr>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/server-and-workers/#multi-protocol-adapters"><img src="https://cofin.github.io/vertebra/assets/logos/protocols/http1.svg" alt="" width="40" height="40"><br><sub>HTTP/1.1</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/server-and-workers/#multi-protocol-adapters"><img src="https://cofin.github.io/vertebra/assets/logos/protocols/http2.svg" alt="" width="40" height="40"><br><sub>HTTP/2</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/server-and-workers/#multi-protocol-adapters"><img src="https://cofin.github.io/vertebra/assets/logos/protocols/http3.svg" alt="" width="40" height="40"><br><sub>HTTP/3</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/getting-started/configuration/#tls-profile"><img src="https://cofin.github.io/vertebra/assets/logos/protocols/tls.svg" alt="" width="40" height="40"><br><sub>TLS</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/queues-and-realtime/#livestate-pubsub-channels"><img src="https://cofin.github.io/vertebra/assets/logos/protocols/websocket.svg" alt="" width="40" height="40"><br><sub>WebSocket</sub></a></td>
</tr>
<tr>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/agent-protocols/#agent-streams-on-the-ingress-sse-hub"><img src="https://cofin.github.io/vertebra/assets/logos/protocols/sse.svg" alt="" width="40" height="40"><br><sub>SSE</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/extensions/#grpc-services"><img src="https://cofin.github.io/vertebra/assets/logos/protocols/grpc.svg" alt="" width="40" height="40"><br><sub>gRPC</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/agent-protocols/"><img src="https://cofin.github.io/vertebra/assets/logos/protocols/mcp.svg" alt="" width="40" height="40"><br><sub>MCP</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/a2a-and-workflows/#agent-to-agent-protocol"><img src="https://cofin.github.io/vertebra/assets/logos/protocols/a2a.svg" alt="" width="40" height="40"><br><sub>A2A</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/agent-protocols/#acp-a2ui-v10-ai-studio-build-export-gemini-live"><img src="https://cofin.github.io/vertebra/assets/logos/protocols/acp.svg" alt="" width="40" height="40"><br><sub>ACP</sub></a></td>
</tr>
</table>
<!-- /logos:protocols -->

### Frameworks

<!-- logos:frameworks -->
<table>
<tr>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/extensions/#litestar-integration"><img src="https://cofin.github.io/vertebra/assets/logos/frameworks/litestar.svg" alt="" width="40" height="40"><br><sub>Litestar</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/server-and-workers/#multi-protocol-adapters"><img src="https://cofin.github.io/vertebra/assets/logos/frameworks/fastapi.svg" alt="" width="40" height="40"><br><sub>FastAPI</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/server-and-workers/#multi-protocol-adapters"><img src="https://cofin.github.io/vertebra/assets/logos/frameworks/starlette.svg" alt="" width="40" height="40"><br><sub>Starlette</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/server-and-workers/#multi-protocol-adapters"><img src="https://cofin.github.io/vertebra/assets/logos/frameworks/flask.svg" alt="" width="40" height="40"><br><sub>Flask</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/extensions/#django-integration"><img src="https://cofin.github.io/vertebra/assets/logos/frameworks/django.svg" alt="" width="40" height="40"><br><sub>Django</sub></a></td>
</tr>
</table>
<!-- /logos:frameworks -->

### Databases

<!-- logos:databases -->
<table>
<tr>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/databases/#postgresql"><img src="https://cofin.github.io/vertebra/assets/logos/databases/postgresql.svg" alt="" width="40" height="40"><br><sub>PostgreSQL</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/databases/#supported-engines"><img src="https://cofin.github.io/vertebra/assets/logos/databases/mysql.svg" alt="" width="40" height="40"><br><sub>MySQL</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/databases/#supported-engines"><img src="https://cofin.github.io/vertebra/assets/logos/databases/mariadb.svg" alt="" width="40" height="40"><br><sub>MariaDB</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/databases/#sqlite"><img src="https://cofin.github.io/vertebra/assets/logos/databases/sqlite.svg" alt="" width="40" height="40"><br><sub>SQLite</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/databases/#oracle-26ai"><img src="https://cofin.github.io/vertebra/assets/logos/databases/oracle.svg" alt="" width="40" height="40"><br><sub>Oracle</sub></a></td>
</tr>
<tr>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/databases/#supported-engines"><img src="https://cofin.github.io/vertebra/assets/logos/databases/mssql.svg" alt="" width="40" height="40"><br><sub>SQL Server</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/databases/#supported-engines"><img src="https://cofin.github.io/vertebra/assets/logos/databases/duckdb.svg" alt="" width="40" height="40"><br><sub>DuckDB</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/databases/#spanner-and-bigquery"><img src="https://cofin.github.io/vertebra/assets/logos/databases/bigquery.svg" alt="" width="40" height="40"><br><sub>BigQuery</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/databases/#spanner-and-bigquery"><img src="https://cofin.github.io/vertebra/assets/logos/databases/spanner.svg" alt="" width="40" height="40"><br><sub>Spanner</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/databases/#supported-engines"><img src="https://cofin.github.io/vertebra/assets/logos/databases/databricks.svg" alt="" width="40" height="40"><br><sub>Databricks</sub></a></td>
</tr>
<tr>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/databases/#supported-engines"><img src="https://cofin.github.io/vertebra/assets/logos/databases/mongodb.svg" alt="" width="40" height="40"><br><sub>MongoDB</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/databases/#supported-engines"><img src="https://cofin.github.io/vertebra/assets/logos/databases/db2.svg" alt="" width="40" height="40"><br><sub>IBM Db2</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/databases/#supported-engines"><img src="https://cofin.github.io/vertebra/assets/logos/databases/sybase.svg" alt="" width="40" height="40"><br><sub>Sybase</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/databases/#redis-and-valkey"><img src="https://cofin.github.io/vertebra/assets/logos/databases/redis.svg" alt="" width="40" height="40"><br><sub>Redis</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/databases/#redis-and-valkey"><img src="https://cofin.github.io/vertebra/assets/logos/databases/valkey.svg" alt="" width="40" height="40"><br><sub>Valkey</sub></a></td>
</tr>
</table>
<!-- /logos:databases -->

### Object storage

<!-- logos:storage -->
<table>
<tr>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/storage/#choose-an-explicit-backend"><img src="https://cofin.github.io/vertebra/assets/logos/storage/s3.svg" alt="" width="40" height="40"><br><sub>Amazon S3</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/storage/#choose-an-explicit-backend"><img src="https://cofin.github.io/vertebra/assets/logos/storage/gcs.svg" alt="" width="40" height="40"><br><sub>Google Cloud</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/storage/#choose-an-explicit-backend"><img src="https://cofin.github.io/vertebra/assets/logos/storage/azure.svg" alt="" width="40" height="40"><br><sub>Azure Blob</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/storage/#choose-an-explicit-backend"><img src="https://cofin.github.io/vertebra/assets/logos/storage/r2.svg" alt="" width="40" height="40"><br><sub>Cloudflare R2</sub></a></td>
</tr>
<tr>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/storage/#choose-an-explicit-backend"><img src="https://cofin.github.io/vertebra/assets/logos/storage/oci.svg" alt="" width="40" height="40"><br><sub>Oracle Cloud</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/storage/#choose-an-explicit-backend"><img src="https://cofin.github.io/vertebra/assets/logos/storage/http.svg" alt="" width="40" height="40"><br><sub>HTTP / WebDAV</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/storage/#choose-an-explicit-backend"><img src="https://cofin.github.io/vertebra/assets/logos/storage/local.svg" alt="" width="40" height="40"><br><sub>Local files</sub></a></td>
<td align="center" valign="top" width="112"><a href="https://cofin.github.io/vertebra/usage/storage/#choose-an-explicit-backend"><img src="https://cofin.github.io/vertebra/assets/logos/storage/memory.svg" alt="" width="40" height="40"><br><sub>In-memory</sub></a></td>
</tr>
</table>
<!-- /logos:storage -->

## Documentation

Guides, configuration, and API references are at [cofin.github.io/vertebra](https://cofin.github.io/vertebra/).

<sub>Logos come from <a href="https://simpleicons.org">Simple Icons</a> (CC0 1.0), <a href="https://devicon.dev">Devicon</a> (MIT), <a href="https://lucide.dev">Lucide</a> (ISC), and the <a href="https://github.com/valkey-io/valkey-io.github.io">Valkey</a> (BSD-3-Clause), <a href="https://github.com/litestar-org/branding">Litestar</a> (MIT), and <a href="https://github.com/Kludex/starlette">Starlette</a> (BSD-3-Clause) projects. All trademarks belong to their respective owners; their use does not imply endorsement.</sub>
