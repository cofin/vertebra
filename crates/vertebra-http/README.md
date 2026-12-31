# vertebra-server

HTTP/1.1, HTTP/2, HTTP/3, and gRPC/gRPC-Web server binary, Python web framework (`Vertebra`), agent runtime, and `vtb` CLI for [Vertebra](https://cofin.github.io/vertebra/).

`vertebra-server` depends only on `vertebra-core` (`msgspec`) and `click`. It bundles the compiled `vertebra-server` binary (Hyper, Quinn HTTP/3, Rustls) alongside `vertebra.framework`, `vertebra.server`, `vertebra.cli`, `vertebra.supervisor`, `vertebra.agent`, `vertebra.build`, `vertebra.testing`, and the framework extensions.

## Install

```bash
uv add vertebra-server
```

Or with pip:

```bash
pip install vertebra-server
```

Add any of the 16 mirrored native companion packages as extras:

```bash
uv add "vertebra-server[postgres,storage]"
```

Or with pip:

```bash
pip install "vertebra-server[postgres,storage]"
```

Available companion extras:

- **Databases and caches**: `postgres`, `mysql`, `sqlite`, `oracle`, `mssql`, `duckdb`, `databricks`, `db2`, `mongodb`, `sybase`, `bigquery`, `spanner`, `redis`, `valkey`.
- **Storage and frontend**: `storage`, `bundler`.
- **Packaging**: `pack` (`vacpack>=0.3.0`, for standalone single-file executables).

Install other third-party frameworks or libraries directly alongside `vertebra-server` (for example `uv add vertebra-server litestar sqlalchemy pyarrow uvloop`).

## Quickstart

Create an application in `app.py`:

```python
from vertebra import Vertebra, get


@get("/hello")
async def hello() -> dict[str, str]:
    return {"hello": "world"}


app = Vertebra(route_handlers=[hello])
```

Run in production or development mode with live reload:

```bash
vtb run app:app --host 0.0.0.0 --port 8000 --workers 4
vtb dev app:app --port 8000
```

## Serving Existing ASGI, WSGI, and RSGI Apps

`vertebra-server` runs unmodified Litestar, FastAPI, Starlette, Flask, and Django applications over HTTP/1.1, HTTP/2, HTTP/3, TLS, WebSockets, and SSE. On free-threaded Python (`3.14t`/`3.15t`) it scales across threads inside one process (`--topology embedded`); on standard GIL-enabled Python it scales across worker processes over lock-free POSIX shared memory (`--topology shm`).

```bash
vtb run fastapi_app:app --workers 4
vtb run flask_app:app --interface wsgi --workers 4
vtb run litestar_app:app --mount /admin=django_app:application --workers 4
```

## Native gRPC and gRPC-Web

`vertebra.extensions.grpc` supports typed `msgspec.Struct` and Protobuf v3 services over native HTTP/2 gRPC and gRPC-Web (unary, server-streaming, client-streaming, and bidirectional streaming), with built-in health checking, server reflection, JWKS bearer auth, and `.proto` schema generation.

```python
import msgspec
from vertebra import Vertebra
from vertebra.extensions.grpc import GrpcContext, GrpcPlugin, grpc_method


class EchoRequest(msgspec.Struct):
    message: str


class EchoReply(msgspec.Struct):
    reply: str


@grpc_method(service="Echo", package="demo", name="Say")
async def say(request: EchoRequest, ctx: GrpcContext) -> EchoReply:
    return EchoReply(reply=request.message)


app = Vertebra(
    plugins=[GrpcPlugin(handlers=[say], mount_prefix="/grpc", health=True)],
)
```

For zero-copy Protobuf routes over native ingress framing, register `grpc_unary_route` or `grpc_stream_route` (from `vertebra.extensions.grpc.routes`) on `GrpcPlugin(routes=[...])`.

## Features

- **HTTP/gRPC ingress**: HTTP/1.1 and HTTP/2, HTTP/3 (QUIC), TLS (`compatible` and strict TLS 1.3 profiles), WebSockets, SSE hub, precompressed static serving, and gRPC/gRPC-Web trailers.
- **Web framework (`Vertebra`)**: Typed routing, controllers, procedures, dependency injection, middleware, OpenAPI 3.1 / AsyncAPI, RFC 9457 problem details, server-side sessions, OAuth/OIDC/Passkey/JWT security, background queue workers (`vtb run --worker-only`), and realtime channels.
- **Agent runtime (`vertebra.agent`)**: MCP, A2A 1.0, ACP, multi-turn `AgentRuntime`, workflow DAGs, bot adapters, and `vtb run --stdio` / `vtb run --bots-only`.
- **CLI (`vtb`)**: `run`, `dev`, `build`, `js`, `ai`, `queues`, `init`, `info`, `routes`, `schema`, `shell`, `convert`, and `doctor`.

## Compatibility

- Python 3.12 to 3.15, including free-threaded builds (`3.14t`, `3.15t`).
- Prebuilt wheels for Linux x86_64 and aarch64 (glibc 2.28+ or musl 1.2+), macOS x86_64 and arm64, and Windows x64 and ARM64.
- On Linux and macOS, the packaged `vertebra-server` binary requires a shared `libpython` build (provided by `uv python install` and most system Python distributions).

## Links

- [Documentation](https://cofin.github.io/vertebra/)
- [Quickstart](https://cofin.github.io/vertebra/getting-started/quickstart/)
- [Server and workers guide](https://cofin.github.io/vertebra/usage/server-and-workers/)
- [Extensions and gRPC guide](https://cofin.github.io/vertebra/usage/extensions/)
- [CLI reference](https://cofin.github.io/vertebra/reference/cli/)
- [Source](https://github.com/cofin/vertebra/tree/main/crates/vertebra-http)
- [Issues](https://github.com/cofin/vertebra/issues)
- [Changelog](https://cofin.github.io/vertebra/changelog/)
