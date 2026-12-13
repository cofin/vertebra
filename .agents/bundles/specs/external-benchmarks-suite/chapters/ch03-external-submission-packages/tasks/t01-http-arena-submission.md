---
type: Task
id: "ch03:t01"
chapter_id: ch03-external-submission-packages
title: "Create PR-ready HttpArena package (frameworks, free-threaded, engines, and ORM entries)"
description: "Author tools/benchmarks/external/http_arena/ shared app and 6 entry directories (vertebra, vertebra-ft, vertebra-asgi, vertebra-rsgi, vertebra-sqlspec, vertebra-alchemy) with meta.json, run.sh, and dual-mode Dockerfiles."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: []
read_set:
  - ".agents/bundles/specs/external-benchmarks-suite/research/techempower-benchmarks_20261213.md:125-215"
  - "tools/benchmarks/apps/_data_backend.py:1-175"
  - "tools/benchmarks/apps/data_native.py:1-99"
  - "tools/benchmarks/apps/data_asgi.py:1-120"
  - "tools/benchmarks/apps/data_rsgi.py:1-100"
files:
  - tools/benchmarks/external/http_arena/README.md
  - tools/benchmarks/external/http_arena/frameworks/vertebra/meta.json
  - tools/benchmarks/external/http_arena/frameworks/vertebra/Dockerfile
  - tools/benchmarks/external/http_arena/frameworks/vertebra/run.sh
  - tools/benchmarks/external/http_arena/frameworks/vertebra/app.py
  - tools/benchmarks/external/http_arena/frameworks/vertebra-ft/meta.json
  - tools/benchmarks/external/http_arena/frameworks/vertebra-ft/Dockerfile
  - tools/benchmarks/external/http_arena/frameworks/vertebra-ft/run.sh
  - tools/benchmarks/external/http_arena/frameworks/vertebra-ft/app.py
  - tools/benchmarks/external/http_arena/frameworks/vertebra-asgi/meta.json
  - tools/benchmarks/external/http_arena/frameworks/vertebra-asgi/Dockerfile
  - tools/benchmarks/external/http_arena/frameworks/vertebra-asgi/run.sh
  - tools/benchmarks/external/http_arena/frameworks/vertebra-asgi/app.py
  - tools/benchmarks/external/http_arena/frameworks/vertebra-rsgi/meta.json
  - tools/benchmarks/external/http_arena/frameworks/vertebra-rsgi/Dockerfile
  - tools/benchmarks/external/http_arena/frameworks/vertebra-rsgi/run.sh
  - tools/benchmarks/external/http_arena/frameworks/vertebra-rsgi/app.py
  - tools/benchmarks/external/http_arena/frameworks/vertebra-sqlspec/meta.json
  - tools/benchmarks/external/http_arena/frameworks/vertebra-sqlspec/Dockerfile
  - tools/benchmarks/external/http_arena/frameworks/vertebra-sqlspec/run.sh
  - tools/benchmarks/external/http_arena/frameworks/vertebra-sqlspec/app.py
  - tools/benchmarks/external/http_arena/frameworks/vertebra-alchemy/meta.json
  - tools/benchmarks/external/http_arena/frameworks/vertebra-alchemy/Dockerfile
  - tools/benchmarks/external/http_arena/frameworks/vertebra-alchemy/run.sh
  - tools/benchmarks/external/http_arena/frameworks/vertebra-alchemy/app.py
tests: []
estimated_loc: 520
plan_revision: 3
plan_commit: 78303f46
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: ch03-spec
    resource: "repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch03-external-submission-packages/spec.md"
    title: "Chapter 03 concrete contracts"
  - id: research-tfb
    resource: "repo:.agents/bundles/specs/external-benchmarks-suite/research/techempower-benchmarks_20261213.md"
    title: "HttpArena requirements and league breakdown"
tags:
  - http-arena
  - benchmarks
  - docker
  - postgres
---

# `ch03:t01` — Create PR-ready HttpArena package (frameworks, free-threaded, engines, and ORM entries)

## Objective & Scope Boundary

Create PR-ready HttpArena submission directories under `tools/benchmarks/external/http_arena/` matching the contracts in `ch03` spec[^ch03-spec] and verified HttpArena rules[^research-tfb].

## Bounded Read Manifest

- `.agents/bundles/specs/external-benchmarks-suite/research/techempower-benchmarks_20261213.md` — HttpArena ports, profiles, leagues, and anti-cheat rules.
- `tools/benchmarks/apps/_data_backend.py` — `DataBackend`, `render_fortunes_html`.
- `tools/benchmarks/apps/data_native.py`, `data_asgi.py`, `data_rsgi.py` — Shared route patterns.

## Symbol & Signature Contracts

Reference `ch03-external-submission-packages/spec.md`[^ch03-spec]:

- Each entry directory (`vertebra`, `vertebra-ft`, `vertebra-asgi`, `vertebra-rsgi`, `vertebra-sqlspec`, `vertebra-alchemy`) is self-contained (zero runtime `tools.*` or `../../` imports) with `meta.json`, `Dockerfile` (`ARG INSTALL_SOURCE=pypi|source`), executable `run.sh`, and `app.py`.
- Each `app.py` exports `load_dataset(path: str = "/data/dataset.json") -> list[dict[str, Any]]`, the target HTTP/ASGI/RSGI app, and unary gRPC `Procedure` handlers (`/vertebra.rpc.ProcedureService/get_json` and `/vertebra.rpc.ProcedureService/get_async_db` with `CountRequest` / `JsonMessageResponse` / `WorldListResponse` structs matching `data_grpc.py`).
- `run.sh` inspects `PROFILE` (`grpc` / `h2c` sets `VERTEBRA_H2C=1` on port `8082`; `tls` binds `8081`/`8443` with `--tls-cert`/`--tls-key`; default binds `0.0.0.0:8080`).

## Edge Cases & Error Semantics

- `/json` dynamically encodes dataset loaded at startup (`vertebra.utils.serializers.encode_json_bytes`)—never caches pre-encoded JSON bytes.
- `POST /upload` reads the entire request body (`RequestBody[bytes]` / full ASGI `receive()` loop) and returns `len(body)` without shortcutting on `Content-Length`.
- `/fortunes` appends the runtime row, sorts, and escapes HTML (`html.escape(..., quote=True)`).
- `vertebra-ft` Dockerfile targets free-threaded Python `3.14t`/`3.15t` (`vertebra-postgres` only); `vertebra-asgi`/`vertebra-rsgi` target `engines` league with `asyncpg`.

## Public-Seam Test Blueprint

Covered in `ch03:t04` (`test_external_benchmark_submissions.py`).

## Verification

```bash
uv run --no-sync ruff check tools/benchmarks/external/http_arena && uv run --no-sync mypy tools/benchmarks/external/http_arena/frameworks/vertebra/app.py tools/benchmarks/external/http_arena/frameworks/vertebra-asgi/app.py tools/benchmarks/external/http_arena/frameworks/vertebra-rsgi/app.py
```

## Acceptance Criteria

- All 6 `meta.json` files are valid JSON with required league, type, maintainers, and profile metadata.
- All 6 Dockerfiles support `INSTALL_SOURCE=pypi` and `INSTALL_SOURCE=source` and expose HttpArena ports cleanly.

[^ch03-spec]: repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch03-external-submission-packages/spec.md
[^research-tfb]: repo:.agents/bundles/specs/external-benchmarks-suite/research/techempower-benchmarks_20261213.md
