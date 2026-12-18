# Vertebra HttpArena Submissions

Self-contained benchmark packages under `tools/benchmarks/external/http_arena/frameworks/` matching the [HttpArena](https://github.com/http-arena/HttpArena) harness contract. Each subdirectory copies 1:1 into `http-arena/HttpArena/frameworks/<name>/` with zero `tools.*` or parent-directory imports.

## Entries

| Directory | Display Name | Type | Mode | Spec | Profiles |
| --- | --- | --- | --- | --- | --- |
| `frameworks/vertebra/` | `Vertebra` | `emerging` | `standard` | `h1`, `h2`, `h3`, `ws` | Full HTTP/1.1, TLS, h2c, HTTP/2, HTTP/3, WebSocket, `/async-db`, `/fortunes` (Jinja2) |
| `frameworks/vertebra-asgi/` | `Vertebra ASGI` | `engine` | omitted | `h1` | Raw ASGI 3.0 server mode (`vtb run --asgi`) |
| `frameworks/vertebra-grpc/` | `Vertebra gRPC` | `emerging` | `standard` | `h2` | Unary gRPC `/benchmark.BenchmarkService/GetSum` (`unary-grpc`, `unary-grpc-tls`) |

## Ports & Mounts

Containers run with `--network host` and optional read-only mounts:

- `/data/dataset.json` — 50-item JSON catalog for `GET /json/{count}?m=N`
- `/data/static/` — static assets and `.gz`/`.br` sidecars served at `/static/*` via Rust static offload (`precompressed=True`)
- `/certs/server.crt` and `/certs/server.key` — enables TLS listeners on `:8081` (HTTP/1.1) and `:8443` (HTTP/2 + HTTP/3 QUIC)

| Port | Protocol | Usage |
| --- | --- | --- |
| `8080` | HTTP/1.1 + WS (or h2c for `vertebra-grpc`) | Baseline, JSON, delay, WebSocket echo, PostgreSQL `/async-db` and `/fortunes` |
| `8081` | HTTPS HTTP/1.1 | `json-tls`, `static-tls`, `8gbit` (`POST /echo`) |
| `8082` | Cleartext HTTP/2 (`h2c`) | `baseline-h2c`, `json-h2c` (`VERTEBRA_H2C=1`) |
| `8443` | HTTPS HTTP/2 + HTTP/3 QUIC | `baseline-h2`, `static-h2`, `baseline-h3`, `static-h3`, `unary-grpc-tls` (`VERTEBRA_HTTP3=1`) |

## Docker Build (`INSTALL_SOURCE`)

Every `Dockerfile` defaults `ARG INSTALL_SOURCE=pypi` for upstream HttpArena CI and validates `INSTALL_SOURCE` (`pypi` or `source`) at build time:

```bash
# PyPI build (default, standalone build context)
docker build -t vertebra-http-arena tools/benchmarks/external/http_arena/frameworks/vertebra

# Source build from local repository checkout (from repo root)
docker build \
  --build-arg INSTALL_SOURCE=source \
  --build-context repo=. \
  -t vertebra-http-arena tools/benchmarks/external/http_arena/frameworks/vertebra

# Source build from inside frameworks/<entry>/ (6 levels up to repo root)
docker build \
  --build-arg INSTALL_SOURCE=source \
  --build-context repo=../../../../../.. \
  -t vertebra-http-arena .

# Source build from git reference (when no local repo context is bound)
docker build \
  --build-arg INSTALL_SOURCE=source \
  --build-arg VERTEBRA_SOURCE_REF=<branch-or-tag> \
  -t vertebra-http-arena tools/benchmarks/external/http_arena/frameworks/vertebra
```

## Runtime Environment

- `DATABASE_URL` — PostgreSQL connection URI (when absent, `/async-db` and `/fortunes` serve deterministic in-memory fallback datasets for offline validation)
- `DATABASE_MAX_CONN` — aggregate PostgreSQL pool cap shared across workers via `LeaseBroker` (default `256`)
- `WORKERS` / `VERTEBRA_WORKERS` — worker count per listener process (default derived from `os.cpu_count()`)
- `TLS_CERT_FILE` / `TLS_CERT_PATH` and `TLS_KEY_FILE` / `TLS_KEY_PATH` — optional TLS certificate and key paths (default `/certs/server.crt` and `/certs/server.key`)

## Offline Verification

```bash
uv run --no-sync pytest src/py/tests/unit/tools/test_external_benchmark_submissions.py -q --tb=short
```
