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
    Modular Python and Rust building blocks for data-intensive applications.
  </p>
  <div class="vertebra-hero-actions">
    <a class="vertebra-cta vertebra-cta--primary" href="getting-started/quickstart/">Get Started</a>
    <a class="vertebra-cta" href="usage/">Usage Guides</a>
    <a class="vertebra-cta" href="reference/">API Reference</a>
  </div>
</div>

Vertebra is a monorepo of interconnected packages: database and cache drivers, multi-cloud object storage, an HTTP/3 and gRPC server for ASGI, WSGI, and RSGI apps, core runtime patterns, frontend tooling, and a web framework.

Everything is optional. Install only the packages you need with minimal dependencies, or combine them on one shared runtime.

## Packages

=== "Databases"

    Standalone sync and async drivers for 15 database and cache engines with Arrow, DB-API 2.0, SQLAlchemy, and SQLSpec support and no C client libraries.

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

    Guides: [15 Engines](usage/databases.md) · [Cloud Dialers](usage/cloud-dialers.md) · [SQLSpec and SQLAlchemy](usage/extensions.md)

=== "Object storage"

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

    Guides: [8 Backends](usage/storage.md) · [Parquet and Arrow](usage/storage-parquet-and-orm.md)

=== "HTTP and gRPC server"

    Host Litestar, FastAPI, Starlette, Flask, or Django over HTTP/1.1, HTTP/2, HTTP/3, TLS, WebSocket, SSE, and gRPC (ASGI, WSGI, RSGI 2.0), or mount apps side by side. Also includes the `vtb` CLI and MCP, A2A, and ACP runtimes.

    ```bash
    uv add vertebra-server
    vtb run myapp:app --host 0.0.0.0 --port 8000 --workers 4
    vtb run flask_app:app --interface wsgi --workers 4
    vtb run litestar_app:app --mount /admin=django_app:application --workers 4
    ```

    Guides: [Server and Workers](usage/server-and-workers.md) · [MCP and ACP](usage/agent-protocols.md) · [A2A](usage/a2a-and-workflows.md) · [Benchmarks](architecture/benchmarks.md)

=== "Core runtime"

    Shared IPC, cloud auth, HTTP client, dependency injection, caches, and base contracts. Depends only on `msgspec`, and is pulled in automatically by every other package.

    ```bash
    uv add vertebra-core
    ```

    Guides: [Runtime and IPC](architecture/runtime-and-ipc.md) · [DI](reference/di.md) · [Caches](reference/cache.md)

=== "Frontend and SDK"

    Oxc JavaScript, TypeScript, and JSX bundler, CSS minifier, and QuickJS SSR. `@vertebra/client` ships inside `vertebra-server` and is served directly without npm.

    ```bash
    uv add vertebra-bundler
    ```

    Guides: [Bundler and QuickJS SSR](usage/frontend-and-ssr.md) · [TypeScript SDK](usage/typescript-sdk.md)

=== "Web framework"

    Typed Python routing, controllers, dependency injection, OpenAPI, queues, and live state included in `vertebra-server`.

    ```python
    from vertebra import Vertebra, get


    @get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}


    app = Vertebra(route_handlers=[health])
    ```

    ```bash
    vtb dev app:app --port 8000
    ```

    Guides: [Routing](usage/routing-and-handlers.md) · [DI and Security](usage/framework-features.md) · [Queues and LiveState](usage/queues-and-realtime.md)

Every companion package is also exposed as an extra on `vertebra-server` and `vertebra-core` (for example `uv add "vertebra-server[postgres,storage]"`).

## Documentation

- [Getting Started](getting-started/index.md): installation, quickstart, configuration, CLI, and migration guides.
- [Usage Guides](usage/index.md): routing, workers, databases, object storage, frontend and SSR, and agent protocols.
- [Architecture](architecture/index.md) and [Benchmarks](architecture/benchmarks.md): shared-memory transport, ingress, worker lanes, and measurements.
- [API Reference](reference/index.md): Python modules, native extension stubs, `@vertebra/client`, and `vtb` CLI.
- [Examples](examples/index.md): runnable scripts covering routing, queues, live state, storage, databases, and agents.
