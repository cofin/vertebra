<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://cofin.github.io/vertebra/assets/banner-inline-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="https://cofin.github.io/vertebra/assets/banner-inline-light.svg">
    <img alt="Vertebra" src="https://cofin.github.io/vertebra/assets/banner-inline-light.svg" width="520">
  </picture>
  <p><strong>An ASGI, WSGI, and RSGI server for Python.</strong></p>
  <p>
    <a href="https://cofin.github.io/vertebra/">Documentation</a> ·
    <a href="https://cofin.github.io/vertebra/getting-started/quickstart/">Quickstart</a> ·
    <a href="https://cofin.github.io/vertebra/usage/server-and-workers/">Server Guide</a> ·
    <a href="https://cofin.github.io/vertebra/changelog/">Changelog</a>
  </p>
</div>

Vertebra serves existing ASGI, WSGI, and RSGI apps (Litestar, FastAPI, Starlette, Flask, Django). It speaks HTTP/1.1, HTTP/2, HTTP/3, TLS, WebSockets, and Server-Sent Events, and scales across threads on free-threaded Python or across shared-memory worker processes on standard Python.

## Install

```bash
uv add vertebra-server
```

For database drivers or storage only (without the HTTP server or `vtb` CLI), install `uv add "vertebra-core[postgres]"`.

## Run Your App

```bash
vtb run myapp:app --host 0.0.0.0 --port 8000 --workers 4
```

Use `vtb dev` for live reload during development:

```bash
vtb dev myapp:app --port 8000
```

Mount several apps on one server:

```bash
vtb run litestar_app:app --mount /admin=django_app:application --workers 4
```

## Works With

Select a logo to open its guide. Database drivers need no C client libraries; install only the extras you need, such as `uv add "vertebra-server[postgres]"` (or `uv add "vertebra-core[postgres]"` for data-only installs).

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
<td align="center" valign="top" width="112"></td>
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

### Object Storage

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
