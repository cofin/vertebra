---
type: Task
id: "ch02:t01"
chapter_id: ch02-benchmark-endpoints-and-matrix
title: "Update native, ASGI, RSGI, and WSGI data apps for compliant external endpoints"
description: "Switch /json to per-request encode_json_hello(), add /plaintext, /fortunes, and /async-db, and emit optional Server header across data_native.py, data_asgi.py, data_rsgi.py, and data_wsgi.py."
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
files:
  - tools/benchmarks/apps/data_native.py
  - tools/benchmarks/apps/data_asgi.py
  - tools/benchmarks/apps/data_rsgi.py
  - tools/benchmarks/apps/data_wsgi.py
tests: []
estimated_loc: 210
plan_revision: 3
plan_commit: 78303f46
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

# `ch02:t01` — Update native, ASGI, RSGI, and WSGI data apps for compliant external endpoints

## Objective & Scope Boundary

Bring all four benchmark gateway apps (`data_native.py`[^app-native], `data_asgi.py`, `data_rsgi.py`, `data_wsgi.py`) into compliance with `ch02` spec[^ch02-spec] across `/json`, `/plaintext`, `/fortunes`, and `/async-db`.

## Bounded Read Manifest

- `tools/benchmarks/apps/data_native.py` — Native `Vertebra` routes.
- `tools/benchmarks/apps/data_asgi.py` — ASGI 3.0 callable and `Vertebra` mount.
- `tools/benchmarks/apps/data_rsgi.py` — RSGI v1.6 callable and `Vertebra` mount.
- `tools/benchmarks/apps/data_wsgi.py` — WSGI callable and `Vertebra` mount.

## Contracts & Edge Cases

- `/json`: call `encode_json_hello()` per request (remove direct use of static `JSON_HELLO_PAYLOAD` on `/json`).
- `/plaintext`: return `b"Hello, World!"` with `text/plain`.
- `/fortunes`: return `render_fortunes_html(...)` with `text/html; charset=utf-8`.
- `/async-db`: declare `min_price: str | None = None, max_price: str | None = None, limit: str | None = None` on `data_native.py`'s handler (matching `queries_endpoint`), parse with safe integer fallback (`0`, `10000`, `20`), call `query_items` / `query_items_sync`, and serialize via `encode_json_bytes`.
- Emit `("server", backend.config.server_header)` when `server_header` is non-empty.

## Test Matrix

Covered in `ch02:t03` (`test_data_apps_native.py` and `test_data_apps_gateways.py`).

## Verification

```bash
uv run --no-sync ruff check tools/benchmarks/apps/data_*.py && uv run --no-sync mypy tools/benchmarks/apps/data_native.py tools/benchmarks/apps/data_asgi.py tools/benchmarks/apps/data_rsgi.py tools/benchmarks/apps/data_wsgi.py
```

## Acceptance Criteria

- All four apps implement identical `/json`, `/plaintext`, `/fortunes`, and `/async-db` contracts.
- `ruff check` and `mypy` pass with zero errors.

[^ch02-spec]: repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch02-benchmark-endpoints-and-matrix/spec.md
[^app-native]: repo:tools/benchmarks/apps/data_native.py::create_native_data_app
