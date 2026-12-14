---
type: Task
id: "ch03:t01"
chapter_id: ch03-external-submission-packages
title: "Create HttpArena vertebra flagship entry and README"
description: "Author tools/benchmarks/external/http_arena/README.md and frameworks/vertebra/ (meta.json, Dockerfile, launcher.py, app.py, templates/fortunes.html) matching HttpArena Standard-mode contracts."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: []
read_set:
  - ".agents/bundles/specs/external-benchmarks-suite/research/techempower-benchmarks_20261213.md:116-150"
  - "pyproject.toml:458-495"
  - "tools/benchmarks/apps/_data_backend.py:1-175"
  - "tools/benchmarks/apps/data_native.py:1-99"
files:
  - pyproject.toml
  - tools/benchmarks/external/http_arena/README.md
  - tools/benchmarks/external/http_arena/frameworks/vertebra/meta.json
  - tools/benchmarks/external/http_arena/frameworks/vertebra/Dockerfile
  - tools/benchmarks/external/http_arena/frameworks/vertebra/launcher.py
  - tools/benchmarks/external/http_arena/frameworks/vertebra/app.py
  - tools/benchmarks/external/http_arena/frameworks/vertebra/templates/fortunes.html
tests: []
estimated_loc: 280
plan_revision: 4
plan_commit: 5a018240
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: ch03-spec
    resource: "repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch03-external-submission-packages/spec.md"
    title: "Chapter 03 concrete contracts"
  - id: research-tfb
    resource: "repo:.agents/bundles/specs/external-benchmarks-suite/research/techempower-benchmarks_20261213.md"
    title: "HttpArena requirements and profile contracts"
tags:
  - http-arena
  - benchmarks
  - docker
  - postgres
---

# `ch03:t01` — Create HttpArena vertebra flagship entry and README

## Objective & Scope Boundary

Create `tools/benchmarks/external/http_arena/README.md` and the flagship `frameworks/vertebra/` directory matching HttpArena's verified Standard-mode contract in `ch03` spec[^ch03-spec] and the primary-source audit[^research-tfb].

## Bounded Read Manifest

- `.agents/bundles/specs/external-benchmarks-suite/research/techempower-benchmarks_20261213.md` — Exact HttpArena `meta.json`, ports, profiles, 9-column `items`, and 200-row `fortune` contracts.
- `tools/benchmarks/apps/_data_backend.py` and `tools/benchmarks/apps/data_native.py` — Native `Vertebra` + `msgspec` serialization patterns.

## Symbol & Signature Contracts

Reference `ch03-external-submission-packages/spec.md`[^ch03-spec]:

- `pyproject.toml`: add `exclude = ["^tools/benchmarks/external/"]` under `[tool.mypy]` so bulk `make lint-all` (`mypy`) does not fail with duplicate-module `app.py`/`launcher.py` collisions across standalone external submission directories.
- Self-contained directory with zero `tools.*` or `../../` runtime imports. Load `jinja2` via `vertebra.utils.module_loader.import_optional("jinja2")` so default dev-venv `pyright` passes cleanly even when `jinja2` is optional.
- `meta.json`: `display_name: "Vertebra"`, `language: "Python"`, `engine: "vertebra-http"`, `type: "emerging"`, `mode: "standard"`, `completeness: {"routing": true, "middleware": true, "request": true, "response": true}`, `description`, `repo: "https://github.com/cofin/vertebra"`, `enabled: true`, `spec: ["h1", "h2", "h3", "ws"]`, `maintainers: ["cofin"]`, and exact `tests` profile keys (`baseline`, `limited-conn`, `async`, `latency-1m`, `latency-10k`, `json`, `json-comp`, `json-tls`, `8gbit`, `static-tls`, `async-db`, `fortunes`, `baseline-h2`, `static-h2`, `baseline-h2c`, `json-h2c`, `baseline-h3`, `static-h3`, `echo-ws`, `echo-ws-pipeline`, `echo-ws-limited`).
- `app.py`: exports `load_dataset(path: str = "/data/dataset.json")`, `transform_json_value(value: Any, k: int) -> Any`, `create_app(...) -> Vertebra`, and `app`:
  - `GET`/`POST /baseline11`: sum integer query params (+ integer POST body on `POST`), return `str(total)` as `text/plain`.
  - `GET /baseline2`: sum integer query params `a + b`, return `str(total)` as `text/plain`.
  - `GET /pipeline`: return `"ok"` as `text/plain`.
  - `GET /delay/{ms}`: `await asyncio.sleep(ms / 1000)` when `ms > 0`, return `str(ms)` as `text/plain`.
  - `GET /json/{count}` with query `m`: slice `DATASET[:count]`, compute `total = price * quantity * m` per item, return `{"items": [...], "count": len(items)}` via `encode_json_bytes` with `CompressionConfig` (gzip/br).
  - `POST /json` with query `k`: enforce `<= 1 MiB` body, decode via strict RFC 8259 `decode_json` (returning `400` on invalid JSON or invalid `k`), recursively reverse and rotate right every list by `k % len(arr)` preserving `int`/`float`/`bool`, and return JSON.
  - `POST /echo`: read complete request body (`Content-Length` or chunked, including 0-byte body) and echo exact bytes as `application/octet-stream`.
  - `/static/*`: mount `/data/static` via Vertebra's built-in Rust static directory mount (`precompressed=True`) when the directory exists.
  - `GET /ws`: echo text/binary WebSocket frames.
  - `GET /async-db`: query 9-column `items` (`min`, `max`, `limit` clamped `[1, 50]`) via `vertebra-postgres` (`AsyncPostgreSQLDriver` + SHM `LeaseBroker` when `DATABASE_URL` is set, or fixed fallback when absent in offline tests), returning `{"items": [...], "count": N}` with `tags` list and nested `rating: {"score": ..., "count": ...}`.
  - `GET /fortunes`: query `SELECT id, message FROM fortune`, append `{id: 0, message: "Additional fortune added at request time."}`, sort ordinally by `message`, and render `templates/fortunes.html` via Jinja2 (`autoescape=True`) as `text/html; charset=utf-8`.
- `launcher.py`: spawns `vtb run` workers for `:8080`, `:8082` (`VERTEBRA_H2C=1`), and when `/certs/server.crt` exists, `:8081` (TLS HTTP/1.1) and `:8443` (TLS HTTP/2 + `VERTEBRA_HTTP3=1`), forwarding signals cleanly.
- `Dockerfile`: defaults `ARG INSTALL_SOURCE=pypi` (installing `vertebra-core[postgres]` and `jinja2`), supports `source`, validates `INSTALL_SOURCE`, and runs `python launcher.py`.

## Edge Cases & Error Semantics

- `POST /json?k=K` returns `400` on RFC 8259 invalid payloads (trailing commas, `NaN`/`Infinity`, comments, malformed UTF-8) and preserves `bool` separately from `int`.
- `POST /echo` returns `200` with empty body on 0-byte requests.
- `GET /async-db` returns `{"items": [], "count": 0}` on out-of-range prices (`min=9999&max=9999`).
- `templates/fortunes.html` lives on disk next to `app.py` (never inline Python HTML concatenation).

## Public-Seam Test Blueprint

Covered in `ch03:t04` (`test_external_benchmark_submissions.py`).

## Verification

```bash
uv run --no-sync ruff check tools/benchmarks/external/http_arena/frameworks/vertebra && uv run --no-sync mypy tools/benchmarks/external/http_arena/frameworks/vertebra/app.py tools/benchmarks/external/http_arena/frameworks/vertebra/launcher.py
```

## Acceptance Criteria

- `meta.json` passes schema and profile key validation with zero obsolete keys.
- `app.py` passes offline route checks via `SyncTestClient` across every HTTP endpoint and Jinja2 `/fortunes` rendering.

## Notes & Discoveries

Vertebra's `IndexedWhenManifest` static mount serves `/data/static` live from disk when no Vite manifest is present, passing HttpArena's 2-second file-replacement staleness check.
