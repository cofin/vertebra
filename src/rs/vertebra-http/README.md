# vertebra-server

Native Rust HTTP/1.1, HTTP/2, HTTP/3, and gRPC server runtime, web framework, and CLI for [Vertebra](https://cofin.github.io/vertebra/).

This package provides the compiled `vertebra-server` binary, the `vtb` CLI, and the `vertebra.framework`, `vertebra.server`, `vertebra.cli`, `vertebra.supervisor`, `vertebra.agent`, `vertebra.build`, `vertebra.testing`, and `vertebra.extensions` Python packages. Install it directly or through the `vertebra-core[server]` / `vertebra-core[cli]` extras so both distributions stay on the same version:

```bash
pip install "vertebra-core[server]"
uv add "vertebra-core[server]"
```

## Features

- Native Hyper, Quinn (HTTP/3), and Rustls HTTP/1.1, HTTP/2, HTTP/3, and gRPC server binary (`vertebra-server`).
- `Vertebra` routing, DI, middleware, OpenAPI/AsyncAPI, sessions, security, and realtime SSE/WebSocket framework.
- `vtb` CLI (`vtb run`, `vtb dev`, `vtb js`, `vtb ai`, `vtb doctor`, `vtb build`, `vtb convert`) and framework integrations (Litestar, FastAPI, Starlette, Flask, Django, SQLAlchemy, Advanced Alchemy, SQLSpec).

## Usage

```python
from vertebra import Vertebra, get


@get("/hello")
async def hello() -> dict[str, str]:
    return {"hello": "world"}


app = Vertebra(route_handlers=[hello])
```

Start the server with:

```bash
vtb run app:app
```

## Compatibility

- Python 3.12 to 3.15, including free-threaded builds.
- Prebuilt wheels for Linux (x86_64, aarch64; glibc 2.28+), macOS (x86_64, arm64), and Windows (x64).

## Links

- [Documentation](https://cofin.github.io/vertebra/)
- [Source](https://github.com/cofin/vertebra/tree/main/src/rs/vertebra-http)
- [Issues](https://github.com/cofin/vertebra/issues)
- [Changelog](https://cofin.github.io/vertebra/changelog/)
