---
title: Vertebra
hide:
  - navigation
  - toc
---

<h1 id="vertebra" class="vertebra-sr-only">Vertebra</h1>

<div class="vertebra-hero">
  <div class="vertebra-hero-lockup">
    <img class="vertebra-hero-logo" src="assets/logo.svg" alt="Vertebra Logo" width="72" height="72" />
    <div class="vertebra-hero-divider" aria-hidden="true"></div>
    <span class="vertebra-brand-text">Vertebra</span>
  </div>
  <p class="vertebra-hero-lead">
    HTTP and gRPC server, standalone database drivers, object storage, and frontend bundler for Python.
  </p>
  <div class="vertebra-hero-actions">
    <a class="vertebra-cta vertebra-cta--primary" href="getting-started/quickstart/">Get Started</a>
    <a class="vertebra-cta" href="architecture/">Architecture</a>
    <a class="vertebra-cta" href="reference/">API Reference</a>
  </div>
</div>

## Pick a starting point

| Goal | Package | What you get |
| --- | --- | --- |
| Build a web or agent app | `vertebra-server` | HTTP/1.1, HTTP/2, HTTP/3, TLS, WebSocket, SSE, and gRPC server, `Vertebra` framework, MCP/A2A/ACP runtimes, and `vtb` CLI. |
| Host an existing Python app | `vertebra-server` | Serve Litestar, FastAPI, Starlette, Flask, or Django over ASGI, WSGI, or RSGI 2.0, and mount apps side by side. |
| Use a driver or storage alone | `vertebra-postgres` or `vertebra-storage` | Standalone drivers for 15 database and cache engines and object storage, depending only on `vertebra-core` (`msgspec`) with no C client libraries. |

## Install

=== "uv"
    ```bash
    uv add vertebra-server
    ```
=== "pip"
    ```bash
    pip install vertebra-server
    ```
=== "pdm"
    ```bash
    pdm add vertebra-server
    ```
=== "poetry"
    ```bash
    poetry add vertebra-server
    ```

The `@vertebra/client` TypeScript SDK ships inside `vertebra-server` and is served directly by Vertebra, so you do not need npm to use it.

## Works with

Select a logo to open its guide.

<!-- logos:all -->
=== "Protocols"

    <div class="vtb-logo-grid">
      <a class="vtb-logo-card" href="usage/server-and-workers/#multi-protocol-adapters"><img src="assets/logos/protocols/http1.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">HTTP/1.1</span><span class="vtb-logo-card__meta">streaming responses</span></span></a>
      <a class="vtb-logo-card" href="usage/server-and-workers/#multi-protocol-adapters"><img src="assets/logos/protocols/http2.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">HTTP/2</span><span class="vtb-logo-card__meta">streaming responses</span></span></a>
      <a class="vtb-logo-card" href="usage/server-and-workers/#multi-protocol-adapters"><img src="assets/logos/protocols/http3.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">HTTP/3</span><span class="vtb-logo-card__meta">QUIC</span></span></a>
      <a class="vtb-logo-card" href="getting-started/configuration/#tls-profile"><img src="assets/logos/protocols/tls.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">TLS</span><span class="vtb-logo-card__meta">TLS profiles</span></span></a>
      <a class="vtb-logo-card" href="usage/queues-and-realtime/#livestate-pubsub-channels"><img src="assets/logos/protocols/websocket.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">WebSocket</span><span class="vtb-logo-card__meta">ASGI and RSGI</span></span></a>
      <a class="vtb-logo-card" href="usage/agent-protocols/#agent-streams-on-the-ingress-sse-hub"><img src="assets/logos/protocols/sse.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">SSE</span><span class="vtb-logo-card__meta">server-sent events</span></span></a>
      <a class="vtb-logo-card" href="usage/extensions/#grpc-services"><img src="assets/logos/protocols/grpc.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">gRPC</span><span class="vtb-logo-card__meta">native routes</span></span></a>
      <a class="vtb-logo-card" href="usage/agent-protocols/"><img src="assets/logos/protocols/mcp.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">MCP</span><span class="vtb-logo-card__meta">tools and resources</span></span></a>
      <a class="vtb-logo-card" href="usage/a2a-and-workflows/#agent-to-agent-protocol"><img src="assets/logos/protocols/a2a.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">A2A</span><span class="vtb-logo-card__meta">agent-to-agent</span></span></a>
      <a class="vtb-logo-card" href="usage/agent-protocols/#acp-a2ui-v10-ai-studio-build-export-gemini-live"><img src="assets/logos/protocols/acp.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">ACP</span><span class="vtb-logo-card__meta">agent client protocol</span></span></a>
    </div>

=== "Frameworks"

    <div class="vtb-logo-grid">
      <a class="vtb-logo-card" href="usage/extensions/#litestar-integration"><img src="assets/logos/frameworks/litestar.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Litestar</span><span class="vtb-logo-card__meta">ASGI</span></span></a>
      <a class="vtb-logo-card" href="usage/server-and-workers/#multi-protocol-adapters"><img src="assets/logos/frameworks/fastapi.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">FastAPI</span><span class="vtb-logo-card__meta">ASGI</span></span></a>
      <a class="vtb-logo-card" href="usage/server-and-workers/#multi-protocol-adapters"><img src="assets/logos/frameworks/starlette.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Starlette</span><span class="vtb-logo-card__meta">ASGI</span></span></a>
      <a class="vtb-logo-card" href="usage/server-and-workers/#multi-protocol-adapters"><img src="assets/logos/frameworks/flask.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Flask</span><span class="vtb-logo-card__meta">WSGI</span></span></a>
      <a class="vtb-logo-card" href="usage/extensions/#django-integration"><img src="assets/logos/frameworks/django.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Django</span><span class="vtb-logo-card__meta">WSGI · ASGI</span></span></a>
    </div>

=== "Databases"

    <div class="vtb-logo-grid">
      <a class="vtb-logo-card" href="usage/databases/#postgresql"><img src="assets/logos/databases/postgresql.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">PostgreSQL</span><span class="vtb-logo-card__meta">postgres</span></span></a>
      <a class="vtb-logo-card" href="usage/databases/#supported-engines"><img src="assets/logos/databases/mysql.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">MySQL</span><span class="vtb-logo-card__meta">mysql</span></span></a>
      <a class="vtb-logo-card" href="usage/databases/#supported-engines"><img src="assets/logos/databases/mariadb.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">MariaDB</span><span class="vtb-logo-card__meta">mysql</span></span></a>
      <a class="vtb-logo-card" href="usage/databases/#sqlite"><img src="assets/logos/databases/sqlite.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">SQLite</span><span class="vtb-logo-card__meta">sqlite</span></span></a>
      <a class="vtb-logo-card" href="usage/databases/#oracle-26ai"><img src="assets/logos/databases/oracle.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Oracle</span><span class="vtb-logo-card__meta">oracle</span></span></a>
      <a class="vtb-logo-card" href="usage/databases/#supported-engines"><img src="assets/logos/databases/mssql.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">SQL Server</span><span class="vtb-logo-card__meta">mssql</span></span></a>
      <a class="vtb-logo-card" href="usage/databases/#supported-engines"><img src="assets/logos/databases/duckdb.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">DuckDB</span><span class="vtb-logo-card__meta">duckdb</span></span></a>
      <a class="vtb-logo-card" href="usage/databases/#spanner-and-bigquery"><img src="assets/logos/databases/bigquery.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">BigQuery</span><span class="vtb-logo-card__meta">bigquery</span></span></a>
      <a class="vtb-logo-card" href="usage/databases/#spanner-and-bigquery"><img src="assets/logos/databases/spanner.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Spanner</span><span class="vtb-logo-card__meta">spanner</span></span></a>
      <a class="vtb-logo-card" href="usage/databases/#supported-engines"><img src="assets/logos/databases/databricks.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Databricks</span><span class="vtb-logo-card__meta">databricks</span></span></a>
      <a class="vtb-logo-card" href="usage/databases/#supported-engines"><img src="assets/logos/databases/mongodb.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">MongoDB</span><span class="vtb-logo-card__meta">mongodb</span></span></a>
      <a class="vtb-logo-card" href="usage/databases/#supported-engines"><img src="assets/logos/databases/db2.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">IBM Db2</span><span class="vtb-logo-card__meta">db2</span></span></a>
      <a class="vtb-logo-card" href="usage/databases/#supported-engines"><img src="assets/logos/databases/sybase.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Sybase</span><span class="vtb-logo-card__meta">sybase</span></span></a>
      <a class="vtb-logo-card" href="usage/databases/#redis-and-valkey"><img src="assets/logos/databases/redis.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Redis</span><span class="vtb-logo-card__meta">redis</span></span></a>
      <a class="vtb-logo-card" href="usage/databases/#redis-and-valkey"><img src="assets/logos/databases/valkey.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Valkey</span><span class="vtb-logo-card__meta">valkey</span></span></a>
    </div>

=== "Object Storage"

    <div class="vtb-logo-grid">
      <a class="vtb-logo-card" href="usage/storage/#choose-an-explicit-backend"><img src="assets/logos/storage/s3.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Amazon S3</span><span class="vtb-logo-card__meta">s3://</span></span></a>
      <a class="vtb-logo-card" href="usage/storage/#choose-an-explicit-backend"><img src="assets/logos/storage/gcs.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Google Cloud</span><span class="vtb-logo-card__meta">gs://</span></span></a>
      <a class="vtb-logo-card" href="usage/storage/#choose-an-explicit-backend"><img src="assets/logos/storage/azure.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Azure Blob</span><span class="vtb-logo-card__meta">az://</span></span></a>
      <a class="vtb-logo-card" href="usage/storage/#choose-an-explicit-backend"><img src="assets/logos/storage/r2.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Cloudflare R2</span><span class="vtb-logo-card__meta">r2://</span></span></a>
      <a class="vtb-logo-card" href="usage/storage/#choose-an-explicit-backend"><img src="assets/logos/storage/oci.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Oracle Cloud</span><span class="vtb-logo-card__meta">oci://</span></span></a>
      <a class="vtb-logo-card" href="usage/storage/#choose-an-explicit-backend"><img src="assets/logos/storage/http.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">HTTP / WebDAV</span><span class="vtb-logo-card__meta">https://</span></span></a>
      <a class="vtb-logo-card" href="usage/storage/#choose-an-explicit-backend"><img src="assets/logos/storage/local.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">Local files</span><span class="vtb-logo-card__meta">file://</span></span></a>
      <a class="vtb-logo-card" href="usage/storage/#choose-an-explicit-backend"><img src="assets/logos/storage/memory.svg" alt="" width="40" height="40" loading="lazy"><span class="vtb-logo-card__text"><span class="vtb-logo-card__name">In-memory</span><span class="vtb-logo-card__meta">memory://</span></span></a>
    </div>
<!-- /logos:all -->

## First application

Define handlers in `app.py` and pass them to `Vertebra`.

```python
from vertebra import Vertebra, get


@get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


app = Vertebra(route_handlers=[health])
```

Run the server:

```bash
vtb run app:app --host 127.0.0.1 --port 8000
```

## Explore Vertebra

| Section | What you will find |
| --- | --- |
| **[Getting Started](getting-started/index.md)** | Installation, quickstart, configuration, CLI workflows, and changelog. |
| **[Usage](usage/index.md)** | Guides for routing, workers, databases, object storage, frontend and SSR, and AI agents. |
| **[Architecture](architecture/index.md)** | How the HTTP server, shared-memory transport, worker lanes, and bundler work together. |
| **[Reference](reference/index.md)** | API documentation for Python packages, native extensions, the TypeScript client, and the CLI. |
| **[Examples](examples/index.md)** | Runnable Python examples covering routing, queues, live state, storage, databases, and agents. |

## Core capabilities

| Area | What is included |
| --- | --- |
| **HTTP server** | HTTP/1.1, HTTP/2, HTTP/3, gRPC, WebSockets, SSE, TLS, compression, and static files. |
| **Existing apps** | Run Litestar, FastAPI, Starlette, Flask, and Django apps over ASGI, WSGI, or RSGI 2.0 with `vtb run`, and mount apps side by side with `--mount`. |
| **Concurrency** | Runs in-process by default, scales across worker processes over shared memory on standard Python, and scales across threads on free-threaded Python. |
| **Databases** | Standalone sync and async drivers for 15 database and cache engines, with pipelining, cloud IAM dialers, change feeds, and Arrow support. |
| **Object storage** | Sync and async API for S3, GCS, Azure Blob, Cloudflare R2, OCI, HTTP, local files, and in-memory stores, with streaming and Parquet range reads. |
| **Frontend and SSR** | TypeScript/JSX bundler, QuickJS server-side rendering, Inertia, HTMX, and a bundled TypeScript client with schema codegen. |
| **AI and agents** | Built-in MCP, A2A, and ACP servers, a stdio bridge, tool workflows, and vector embeddings. |
