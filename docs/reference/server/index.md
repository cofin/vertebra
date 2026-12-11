# Server Runtime, Execution Lanes & Protocol Adapters

`vertebra.server` manages the worker lifecycle, pre-compiled batch dispatch, isolated execution lanes, sharded `asyncio` event loops, ASGI/RSGI/WSGI adapters, and container cgroup introspection. See the [Server & Workers Usage Guide](../../usage/server-and-workers.md) for topology and tuning guidance.

| Page | Responsibility |
| --- | --- |
| **[Workers, Lanes & Protocol Runners](workers.md)** | Poll request batches from `vertebra-core`, partition them by handler lane, shard `asyncio` loops across worker threads, and run ASGI 3.0, RSGI 1.6, and WSGI applications. |
| **[Cgroups, Z-Pages, Graceful Drain & GIL Audit](operations.md)** | Read cgroup v2 CPU and shared-memory quotas, serve `/healthz` and `/statusz`, drain traffic on `SIGTERM`, and audit GIL state on free-threaded Python. |
