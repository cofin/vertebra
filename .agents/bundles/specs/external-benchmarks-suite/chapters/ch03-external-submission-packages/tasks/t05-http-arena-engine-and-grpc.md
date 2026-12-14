---
type: Task
id: "ch03:t05"
chapter_id: ch03-external-submission-packages
title: "Create HttpArena vertebra-asgi engine and vertebra-grpc protobuf entries"
description: "Author frameworks/vertebra-asgi/ (raw ASGI + asyncpg engine entry) and frameworks/vertebra-grpc/ (GrpcServiceRegistry benchmark.BenchmarkService/GetSum protobuf entry) with meta.json, launcher.py, and dual-mode Dockerfiles."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: []
read_set:
  - ".agents/bundles/specs/external-benchmarks-suite/research/techempower-benchmarks_20261213.md:116-150"
  - "tools/benchmarks/apps/data_asgi.py:1-140"
  - "src/py/vertebra/extensions/grpc/registry.py:400-460"
files:
  - tools/benchmarks/external/http_arena/frameworks/vertebra-asgi/meta.json
  - tools/benchmarks/external/http_arena/frameworks/vertebra-asgi/Dockerfile
  - tools/benchmarks/external/http_arena/frameworks/vertebra-asgi/launcher.py
  - tools/benchmarks/external/http_arena/frameworks/vertebra-asgi/app.py
  - tools/benchmarks/external/http_arena/frameworks/vertebra-grpc/meta.json
  - tools/benchmarks/external/http_arena/frameworks/vertebra-grpc/Dockerfile
  - tools/benchmarks/external/http_arena/frameworks/vertebra-grpc/launcher.py
  - tools/benchmarks/external/http_arena/frameworks/vertebra-grpc/app.py
tests: []
estimated_loc: 260
plan_revision: 4
plan_commit: 5a018240
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: ch03-spec
    resource: "repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch03-external-submission-packages/spec.md"
    title: "Chapter 03 concrete contracts"
  - id: grpc-registry
    resource: "repo:src/py/vertebra/extensions/grpc/registry.py::GrpcServiceRegistry"
    title: "Vertebra native protobuf gRPC registry"
tags:
  - http-arena
  - asgi
  - grpc
  - docker
---

# `ch03:t05` — Create HttpArena vertebra-asgi engine and vertebra-grpc protobuf entries

## Objective & Scope Boundary

Create the remaining two lean HttpArena entries under `tools/benchmarks/external/http_arena/frameworks/`: `vertebra-asgi` (raw ASGI engine comparator using `asyncpg`) and `vertebra-grpc` (unary protobuf gRPC entry using `GrpcServiceRegistry`[^grpc-registry]) per `ch03` spec[^ch03-spec].

## Bounded Read Manifest

- `.agents/bundles/specs/external-benchmarks-suite/research/techempower-benchmarks_20261213.md` — Engine `meta.json` rules and `requests/benchmark.proto` schema.
- `tools/benchmarks/apps/data_asgi.py` — Raw ASGI 3.0 response framing conventions.
- `src/py/vertebra/extensions/grpc/registry.py` — `GrpcServiceRegistry` protobuf service registration and wire helpers.

## Symbol & Signature Contracts

Reference `ch03-external-submission-packages/spec.md`[^ch03-spec]:

- `frameworks/vertebra-asgi/`:
  - `meta.json`: `display_name: "Vertebra ASGI"`, `language: "Python"`, `engine: "vertebra-http"`, `type: "engine"` (omits `mode` and `completeness`), `spec: ["h1"]`, `maintainers: ["cofin"]`, `tests: ["baseline", "limited-conn", "async", "latency-1m", "latency-10k", "json", "json-comp", "json-tls", "8gbit", "static-tls", "async-db", "fortunes"]`.
  - `app.py`: self-contained raw ASGI 3.0 callable (`async def app(scope, receive, send)`) loading `asyncpg` via `vertebra.utils.module_loader.import_optional("asyncpg")` so default dev-venv `pyright` passes cleanly. Implements `/baseline11`, `/pipeline`, `/delay/{ms}`, `/json/{count}?m=` (with gzip/br on `Accept-Encoding`), `POST /json?k=`, `POST /echo` (full `receive()` drain), `/static/*` live disk reads from `/data/static` (supporting `.gz`/`.br` sidecars), `/async-db?min=&max=&limit=` (with offline fallback), and `/fortunes` (200-row query + synthetic row + ordinal sort + HTML escaping).
  - `launcher.py` + `Dockerfile`: launches `vtb run app:app --asgi` on `:8080` and `:8081` (TLS when certs exist), pinning Python `3.12`/`3.13` (`<3.14` for `asyncpg`) with `ARG INSTALL_SOURCE=pypi|source`.
- `frameworks/vertebra-grpc/`:
  - `meta.json`: `display_name: "Vertebra gRPC"`, `language: "Python"`, `engine: "vertebra-http"`, `type: "emerging"`, `mode: "standard"` (omits `completeness`), `maintainers: ["cofin"]`, `tests: ["unary-grpc", "unary-grpc-tls"]`.
  - `app.py`: self-contained `Vertebra` app registering `benchmark.BenchmarkService` `GetSum` via `GrpcServiceRegistry`. `SumRequest` (`int32 a = 1; int32 b = 2;`) and `SumReply` (`int32 result = 1;`) implement `SerializeToString(self) -> bytes` and `@classmethod def FromString(cls, data: bytes) -> Self` (delegating to `encode_sum_*`/`decode_sum_*`) so `GrpcServiceRegistry._resolve_codec` recognizes `_is_protobuf_type` and resolves `content-type: application/grpc` to protobuf rather than msgpack.
  - `launcher.py` + `Dockerfile`: launches `:8080` with `VERTEBRA_H2C=1` and `:8443` with TLS certs when present (`ARG INSTALL_SOURCE=pypi|source`).

## Edge Cases & Error Semantics

- `vertebra-asgi` handles ASGI `lifespan` startup/shutdown cleanly to open and close the `asyncpg` pool without leaking sockets.
- `vertebra-grpc` handles negative `int32` values using standard protobuf two's-complement 64-bit varint encoding (`int32` in proto3) and wraps sum overflow to signed 32-bit range.
- Zero `tools.*` or `../../` runtime imports in either entry.

## Public-Seam Test Blueprint

Covered in `ch03:t04` (`test_external_benchmark_submissions.py`).

## Verification

```bash
uv run --no-sync ruff check tools/benchmarks/external/http_arena/frameworks/vertebra-asgi tools/benchmarks/external/http_arena/frameworks/vertebra-grpc && uv run --no-sync mypy tools/benchmarks/external/http_arena/frameworks/vertebra-asgi/app.py tools/benchmarks/external/http_arena/frameworks/vertebra-asgi/launcher.py && uv run --no-sync mypy tools/benchmarks/external/http_arena/frameworks/vertebra-grpc/app.py tools/benchmarks/external/http_arena/frameworks/vertebra-grpc/launcher.py
```

## Acceptance Criteria

- Both `meta.json` files omit disallowed keys (`mode`/`completeness` on `engine`, `completeness` on gRPC-only) and declare valid HttpArena profile names.
- Both apps pass offline ASGI and gRPC protobuf contract tests in `ch03:t04`.

## Notes & Discoveries

Splitting `vertebra-grpc` into its own entry avoids enabling `VERTEBRA_H2C=1` `MSG_PEEK` overhead on port `8080` for `vertebra`'s HTTP/1.1 profiles.
