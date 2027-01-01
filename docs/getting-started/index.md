# Getting started

Vertebra is a monorepo of Python and Rust packages covering core runtime patterns, standalone database and cache drivers, object storage, an HTTP/3 and gRPC server, a web framework, and a bundled TypeScript client.

| Guide | Summary |
| --- | --- |
| **[Installation](installation.md)** | Install `vertebra-server` or standalone companion packages, pick optional extras, set up free-threaded Python, and link the TypeScript client. |
| **[Quickstart](quickstart.md)** | Create your first app, run the dev and production servers, and test routes in `pytest`. |
| **[Configuration](configuration.md)** | Configure worker modes, thread counts, backpressure, TLS, and environment variables. |
| **[CLI](cli.md)** | Common `vtb` commands for development, servers, workers, frontend assets, MCP bridges, and standalone builds. |
| **[Migration guide](migration.md)** | Breaking changes and before-and-after updates from Vertebra 0.6 through 0.14. |
| **[Examples](../examples/index.md)** | Runnable Python scripts covering routing, queues, live state, storage, and agent tools. |
| **[Changelog](../changelog/index.md)** | Release history across Vertebra versions. |

## Worker modes

- **Embedded mode (`--topology embedded`)**: Runs the HTTP server and Python in one process. Used automatically for single-worker runs and on free-threaded Python.
- **Shared-memory mode (`--topology shm`)**: Spawns separate Python worker processes connected over shared memory. Used automatically when `--workers > 1` on standard Python.
