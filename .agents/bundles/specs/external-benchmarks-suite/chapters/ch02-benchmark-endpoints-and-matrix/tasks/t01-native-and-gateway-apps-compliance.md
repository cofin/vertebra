---
type: Task
id: "ch02:t01"
chapter_id: ch02-benchmark-endpoints-and-matrix
title: "Update native, ASGI, RSGI, WSGI, and framework data apps for compliant external endpoints"
description: "Switch /json to per-request encode_json_hello() across data_native, data_asgi, data_rsgi, data_wsgi, and data_frameworks, add /plaintext, /fortunes, and /async-db ({items, count}), and emit optional Server headers."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - "tools/benchmarks/apps/data_native.py:1-99"
  - "tools/benchmarks/apps/data_asgi.py:1-199"
  - "tools/benchmarks/apps/data_rsgi.py:1-143"
  - "tools/benchmarks/apps/data_wsgi.py:1-155"
  - "tools/benchmarks/apps/data_frameworks.py:60-130"
  - "tools/benchmarks/apps/data_frameworks.py:257-285"
  - "tools/benchmarks/apps/data_frameworks.py:397-485"
files:
  - tools/benchmarks/apps/data_native.py
  - tools/benchmarks/apps/data_asgi.py
  - tools/benchmarks/apps/data_rsgi.py
  - tools/benchmarks/apps/data_wsgi.py
  - tools/benchmarks/apps/data_frameworks.py
tests: []
estimated_loc: 220
plan_revision: 4
plan_commit: 5a018240
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: ch02-spec
    resource: "repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch02-benchmark-endpoints-and-matrix/spec.md"
    title: "Chapter 02 concrete contracts"
  - id: app-native
    resource: "repo:tools/benchmarks/apps/data_native.py::create_native_data_app"
    title: "Vertebra native data app"
tags:
  - benchmarks
  - endpoints
  - python
---

# `ch02:t01` — Update native, ASGI, RSGI, WSGI, and framework data apps for compliant external endpoints

## Objective & Scope Boundary

Update `data_native.py`[^app-native], `data_asgi.py`, `data_rsgi.py`, `data_wsgi.py`, and `data_frameworks.py` so `/json` encodes dynamically per request and the data/gateway apps implement `/plaintext`, `/fortunes`, `/async-db`, and optional `Server` headers per `ch02` spec[^ch02-spec].

## Bounded Read Manifest

- `tools/benchmarks/apps/data_native.py` — Native `Vertebra` routes.
- `tools/benchmarks/apps/data_asgi.py` — ASGI 3.0 callable and `Vertebra` mount.
- `tools/benchmarks/apps/data_rsgi.py` — RSGI v1.6 callable and `Vertebra` mount.
- `tools/benchmarks/apps/data_wsgi.py` — WSGI callable and `Vertebra` mount.
- `tools/benchmarks/apps/data_frameworks.py` — `_DataEndpointBundle`, `create_flask_app`, and `_create_django_interface_app` (ASGI and WSGI) `/json` handlers.

## Contracts & Edge Cases

- `/json`: call `encode_json_hello()` per request across all five modules, replacing static `JSON_HELLO_PAYLOAD` in `_DataEndpointBundle`, `create_flask_app`, and `_create_django_interface_app` (both ASGI and WSGI) inside `data_frameworks.py`.
- `/plaintext`: return `b"Hello, World!"` with `text/plain` on native, ASGI, RSGI, and WSGI apps.
- `/fortunes`: return `render_fortunes_html(...)` with `text/html; charset=utf-8`.
- `/async-db`: accept `min` and `max` (falling back to `min_price`/`max_price`; defaults `0` and `10000`) plus `limit` (clamped `[1, 50]`, default `50`) via `str | None = None` params on `data_native.py`, returning `encode_json_bytes(AsyncDbResponse(items=items, count=len(items)))`.
- Emit `("server", backend.config.server_header)` when `server_header` is non-empty.

## Test Matrix

Covered in `ch02:t03` (`test_data_apps_native.py` and `test_data_apps_gateways.py`).

## Verification

```bash
uv run --no-sync ruff check tools/benchmarks/apps/data_*.py && uv run --no-sync mypy tools/benchmarks/apps/data_native.py tools/benchmarks/apps/data_asgi.py tools/benchmarks/apps/data_rsgi.py tools/benchmarks/apps/data_wsgi.py tools/benchmarks/apps/data_frameworks.py
```

## Acceptance Criteria

- All five apps serialize `/json` dynamically via `encode_json_hello()`.
- Native, ASGI, RSGI, and WSGI apps expose identical `/plaintext`, `/fortunes`, and `/async-db` (`{"items": [...], "count": N}`) contracts.
- `ruff check` and `mypy` pass with zero errors.
