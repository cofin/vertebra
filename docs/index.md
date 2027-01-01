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

Vertebra is a monorepo of interconnected Python and Rust packages: standalone database and cache drivers, multi-cloud object storage, an HTTP/3 and gRPC server for ASGI, WSGI, and RSGI apps, core runtime patterns, frontend tooling, and an optional web framework. Every package works on its own with minimal dependencies, and they share one runtime when you combine them.

## Packages

| Area | Package | Install | Guide |
| --- | --- | --- | --- |
| Database and cache drivers | `vertebra-<engine>` | `uv add vertebra-postgres` | [15 Engines](usage/databases.md) · [Cloud Dialers](usage/cloud-dialers.md) · [SQLSpec and SQLAlchemy](usage/extensions.md) |
| Object storage | `vertebra-storage` | `uv add vertebra-storage` | [8 Backends](usage/storage.md) · [Parquet and Arrow](usage/storage-parquet-and-orm.md) |
| HTTP and gRPC server | `vertebra-server` | `uv add vertebra-server` | [ASGI, WSGI, and RSGI Hosting](usage/server-and-workers.md) · [MCP and ACP](usage/agent-protocols.md) · [A2A](usage/a2a-and-workflows.md) |
| Core runtime | `vertebra-core` | `uv add vertebra-core` | [Architecture](architecture/runtime-and-ipc.md) · [DI](reference/di.md) · [Caches](reference/cache.md) |
| Frontend and client SDK | `vertebra-bundler` | `uv add vertebra-bundler` | [Bundler and QuickJS SSR](usage/frontend-and-ssr.md) · [TypeScript SDK](usage/typescript-sdk.md) |
| Optional web framework | `vertebra-server` | `uv add vertebra-server` | [Routing](usage/routing-and-handlers.md) · [DI and Security](usage/framework-features.md) · [Queues and LiveState](usage/queues-and-realtime.md) |

Every companion package is also exposed as an extra on `vertebra-server` and `vertebra-core` (for example `uv add "vertebra-server[postgres,storage]"`). `@vertebra/client` ships inside `vertebra-server` and is served directly without npm.

## Quick start

Use a driver or object store on its own:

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

Host an existing ASGI, WSGI, or RSGI 2.0 app (Litestar, FastAPI, Starlette, Flask, or Django), or mount apps side by side:

```bash
uv add vertebra-server
vtb run myapp:app --host 0.0.0.0 --port 8000 --workers 4
vtb run flask_app:app --interface wsgi --workers 4
vtb run litestar_app:app --mount /admin=django_app:application --workers 4
```

Or build directly with the optional `Vertebra` framework:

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

## Documentation

- [Getting Started](getting-started/index.md): installation, quickstart, configuration, CLI, and migration guides.
- [Usage Guides](usage/index.md): routing, workers, databases, object storage, frontend and SSR, and agent protocols.
- [Architecture](architecture/index.md) and [Benchmarks](architecture/benchmarks.md): shared-memory transport, ingress, worker lanes, and measurements.
- [API Reference](reference/index.md): Python modules, native extension stubs, `@vertebra/client`, and `vtb` CLI.
- [Examples](examples/index.md): runnable scripts covering routing, queues, live state, storage, databases, and agents.
