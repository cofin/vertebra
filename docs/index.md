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

Vertebra is a monorepo of interconnected Python and Rust packages: core runtime patterns, standalone database and cache drivers, multi-cloud object storage, an HTTP/3 and gRPC server, a web framework, and frontend tooling. Every package works on its own with minimal dependencies, and they share one runtime when you combine them.

## Packages

| Area | Package | Install | Guide |
| --- | --- | --- | --- |
| Core runtime | `vertebra-core` | `uv add vertebra-core` | [Architecture](architecture/runtime-and-ipc.md) · [DI](reference/di.md) · [Caches](reference/cache.md) |
| Server and framework | `vertebra-server` | `uv add vertebra-server` | [Server and Workers](usage/server-and-workers.md) · [Routing](usage/routing-and-handlers.md) |
| Database and cache drivers | `vertebra-<engine>` | `uv add vertebra-postgres` | [15 Engines](usage/databases.md) · [Cloud Dialers](usage/cloud-dialers.md) · [SQLSpec and SQLAlchemy](usage/extensions.md) |
| Object storage | `vertebra-storage` | `uv add vertebra-storage` | [8 Backends](usage/storage.md) · [Parquet and Arrow](usage/storage-parquet-and-orm.md) |
| Frontend and client SDK | `vertebra-bundler` | `uv add vertebra-bundler` | [Bundler and QuickJS SSR](usage/frontend-and-ssr.md) · [TypeScript SDK](usage/typescript-sdk.md) |
| AI and agents | `vertebra-server` | `uv add vertebra-server` | [MCP and ACP](usage/agent-protocols.md) · [A2A and Workflows](usage/a2a-and-workflows.md) |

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

Or build an application and host ASGI, WSGI, or RSGI apps on `vertebra-server`:

```bash
uv add vertebra-server
```

```python
from vertebra import Vertebra, get


@get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


app = Vertebra(route_handlers=[health])
```

```bash
vtb run app:app --host 127.0.0.1 --port 8000
```

## Documentation

- [Getting Started](getting-started/index.md): installation, quickstart, configuration, CLI, and migration guides.
- [Usage Guides](usage/index.md): routing, workers, databases, object storage, frontend and SSR, and agent protocols.
- [Architecture](architecture/index.md) and [Benchmarks](architecture/benchmarks.md): shared-memory transport, ingress, worker lanes, and measurements.
- [API Reference](reference/index.md): Python modules, native extension stubs, `@vertebra/client`, and `vtb` CLI.
- [Examples](examples/index.md): runnable scripts covering routing, queues, live state, storage, databases, and agents.
