# Server runtime, execution lanes, and protocol adapters

`vertebra.server` manages the worker lifecycle, pre-compiled batch dispatch, isolated execution lanes, sharded `asyncio` event loops, ASGI/RSGI/WSGI adapters, and container cgroup introspection. See the [Server and workers usage guide](../../usage/server-and-workers.md) for topology and tuning guidance.

| Page | Responsibility |
| --- | --- |
| **[Workers, lanes, and protocol runners](workers.md)** | Poll request batches from `vertebra-core`, partition them by handler lane, shard `asyncio` loops across worker threads, and run ASGI 3.0, RSGI 2.0, and WSGI applications. |
| **[Cgroups, z-pages, graceful drain, and GIL audit](operations.md)** | Read cgroup v2 CPU and shared-memory quotas, serve `/healthz` and `/statusz`, drain traffic on `SIGTERM`, and audit GIL state on free-threaded Python. |
