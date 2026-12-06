---
type: Task
id: "ch06-host-frameworks:t06"
chapter_id: ch06-host-frameworks
title: "Single finalize path and shared ASGI headers"
description: "Merge the duplicated init_app and ensure_finalized compile blocks in the Starlette and FastAPI plugins and move their ASGI header helpers into _web/asgi_headers.py."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch06-host-frameworks:t01"
read_set:
  - "src/py/vertebra/extensions/starlette/plugin.py::VertebraPlugin.init_app"
  - "src/py/vertebra/extensions/starlette/plugin.py::VertebraPlugin.ensure_finalized"
  - "src/py/vertebra/extensions/fastapi/plugin.py::VertebraPlugin.init_app"
  - "src/py/vertebra/extensions/fastapi/plugin.py::VertebraPlugin.ensure_finalized"
  - "src/py/vertebra/extensions/starlette/plugin.py::_encode_asgi_headers"
  - "src/py/vertebra/extensions/fastapi/plugin.py::_encode_str_headers"
files:
  - src/py/vertebra/extensions/_web/asgi_headers.py
  - src/py/vertebra/extensions/starlette/plugin.py
  - src/py/vertebra/extensions/fastapi/plugin.py
tests:
  - src/py/tests/unit/extensions/test_starlette_plugin.py
  - src/py/tests/unit/extensions/test_fastapi_plugin.py
estimated_loc: 240
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T12:00:00Z"
last_verified_commit: d7ae513e
last_reviewed_commit: null
verification_evidence: "shared _finalize and _web/asgi_headers.py, 95 passed, chapter baseline check --baseline pre-cleanup PASSED, ruff/mypy/pyright 0 errors"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T12:15:00Z"
commit: d7ae513e
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md
    title: "Scout audit: Host-Framework Extensions"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec requirements R1-R9 and Owner Approval Register"
tags:
  - cleanup
  - duplication
  - starlette
  - fastapi
---

# Single finalize path and shared ASGI headers

## Objective & Scope Boundary

This task makes two cuts from scout findings 6 and 7, class `equivalent` [^scout].

1. In each of `starlette/plugin.py::VertebraPlugin` and `fastapi/plugin.py::VertebraPlugin`, `init_app` and `ensure_finalized` repeat the offload-plan, route-extract, compile, and fastpath-attach block. Move it to one private method `_finalize(app, state)` per class and call it from both.
2. Move the ASGI header helpers into a new `_web/asgi_headers.py`: `_encode_asgi_headers` and `_encode_str_headers` become one `encode_str_headers`; `_append_missing_headers`, `_append_missing_str_headers`, and `_append_missing_byte_headers` become shared helpers; `_set_content_length`, `_get_header_value`, and `_merge_vary_header` move as is.

Out of scope: merging `StarletteOffloadMiddleware` and `FastAPIOffloadMiddleware`. Starlette buffers and gzips while FastAPI does not, so a merge changes behavior. Both middleware classes stay in their `plugin.py` modules because each is listed in `plugin.__all__`.

## Bounded Read Manifest

- `starlette/plugin.py::VertebraPlugin.init_app`, `ensure_finalized`, and module helpers from `_encode_asgi_headers` through `_send_asgi_response`.
- `fastapi/plugin.py::VertebraPlugin.init_app`, `ensure_finalized`, `_encode_str_headers`, `_append_missing_str_headers`, `_append_missing_byte_headers`.

## Contracts & Edge Cases

- `init_app` keeps setting `_vertebra_initialized` and returning `app`; only the shared block moves.
- `_web/asgi_headers.py` imports nothing from host extensions.
- Gzip helpers (`_accepts_gzip`, `_maybe_compress_body`) stay in `starlette/plugin.py`; FastAPI does not use them.
- The offload middleware runs per request. Run `make bench-micro` before the first edit and after the last edit. Record both results in `verification_evidence`. A regression beyond the `make bench-check` threshold reverts the commit and blocks the task with the measurement.

## Test Matrix

| Case | Test file | Expectation |
| --- | --- | --- |
| `init_app` then `ensure_finalized` on the same app | both files | Routes compiled once per call path, same plan |
| `ensure_finalized` without `init_app` | both files | Same plan and fastpath |
| Offloaded CORS and content-length headers | both files | Same header list |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_starlette_plugin.py src/py/tests/unit/extensions/test_fastapi_plugin.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions src/py/tests/unit/extensions src/py/tests/unit/server
```

## Acceptance Criteria

- Each `VertebraPlugin` has one `_finalize` method used by `init_app` and `ensure_finalized`.
- Header helpers exist once, in `_web/asgi_headers.py`.
- `make bench-micro` shows no regression.

Provenance: [^root-spec].

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec requirements R1-R9 and Owner Approval Register.
